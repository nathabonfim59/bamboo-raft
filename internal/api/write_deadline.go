package api

import (
	"errors"
	"net/http"
	"time"
)

const (
	// DefaultCommandAnswerTotalTimeout is the most time writing one synchronous
	// answer or one logs answer may take in all. The deadline per piece does not
	// bound a client that reads just enough: at 3.3 kB/s a full answer would hold
	// its memory for hours.
	DefaultCommandAnswerTotalTimeout = 10 * time.Minute

	// DefaultCommandFrameWriteTimeout is how long one frame of a streamed command
	// may take to be accepted by the client. A streamed command may be quiet for
	// hours, so the deadline is on each frame and is taken back after it.
	DefaultCommandFrameWriteTimeout = DefaultCommandAttachWriteTimeout

	// DefaultLogsMaxReads is how many logs reads run at once in one process.
	DefaultLogsMaxReads = 8
	// DefaultLogsMaxReadsPerAccount is how many of them one account may hold.
	DefaultLogsMaxReadsPerAccount = 4
	// DefaultLogsWait is how long a logs read waits for a place.
	DefaultLogsWait = 5 * time.Second
)

// errAnswerTotalDeadline ends an answer that took longer than its total deadline.
var errAnswerTotalDeadline = errors.New("api: the answer took longer than its total deadline")

// writeDeadlines is the one place the API sets write deadlines on a response: a
// deadline per piece (restarted before each write) that never passes a total
// deadline, for the synchronous command answer, the history answers, the frames
// of a stream and the frames of an attach. A writer that cannot take deadlines
// (a test recorder) is written without.
type writeDeadlines struct {
	control *http.ResponseController
	piece   time.Duration
	// until is the total deadline; zero for none.
	until time.Time
	// set: a deadline is on the connection; unsupported: the writer takes none.
	set, unsupported bool
}

// newWriteDeadlines returns the deadlines of w: piece for each write (none if it
// is not positive), and total from now for the whole answer (none if it is not
// positive).
func newWriteDeadlines(w http.ResponseWriter, piece, total time.Duration) *writeDeadlines {
	d := &writeDeadlines{control: http.NewResponseController(w), piece: piece}
	if total > 0 {
		d.until = time.Now().Add(total)
	}
	return d
}

// arm restarts the deadline of the next write: the piece deadline, or the total
// one if that comes first. It is [errAnswerTotalDeadline] once the total is over,
// and the connection's write deadline is then already in the past.
func (d *writeDeadlines) arm() error {
	if d.unsupported || (d.piece <= 0 && d.until.IsZero()) {
		return nil
	}
	now := time.Now()
	var at time.Time
	if d.piece > 0 {
		at = now.Add(d.piece)
	}
	if !d.until.IsZero() {
		if !now.Before(d.until) {
			// The connection's own deadline may not have fired yet (its timer is
			// late on a busy machine). Without this, no write would fail, the
			// handler would return normally and net/http would end the body: a cut
			// answer that looks complete. A deadline in the past fails every
			// later write, the end of the body included, and the connection is
			// not reused. The error is the total's whatever this returns.
			_ = d.control.SetWriteDeadline(time.Unix(1, 0))
			d.set = true
			return errAnswerTotalDeadline
		}
		if at.IsZero() || d.until.Before(at) {
			at = d.until
		}
	}
	switch err := d.control.SetWriteDeadline(at); {
	case err == nil:
		d.set = true
	case errors.Is(err, http.ErrNotSupported):
		d.unsupported = true
	default:
		return err
	}
	return nil
}

// clear takes the deadline back, for a response that waits for something else
// (the next frame of a stream) before it writes again.
func (d *writeDeadlines) clear() error {
	if !d.set {
		return nil
	}
	d.set = false
	if err := d.control.SetWriteDeadline(time.Time{}); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	return nil
}

// flush sends what the response writer holds, under the last deadline set.
func (d *writeDeadlines) flush() error {
	if err := d.control.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	return nil
}

// deadlineResponse is a ResponseWriter whose writes go out in pieces of
// commandEncodePiece, each under a fresh deadline. After a write fails or runs
// out of time it writes nothing more: the status line is out, so an error answer
// written next would land inside a half-sent body.
type deadlineResponse struct {
	http.ResponseWriter
	d *writeDeadlines
	// err is the first failed write.
	err error
}

// newDeadlineResponse wraps w with the deadlines of an answer.
func newDeadlineResponse(w http.ResponseWriter, piece, total time.Duration) *deadlineResponse {
	return &deadlineResponse{ResponseWriter: w, d: newWriteDeadlines(w, piece, total)}
}

// Unwrap lets http.ResponseController reach the connection.
func (r *deadlineResponse) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// WriteHeader sends the status line, unless a write already failed.
func (r *deadlineResponse) WriteHeader(code int) {
	if r.err != nil {
		return
	}
	r.ResponseWriter.WriteHeader(code)
}

// Write sends p in pieces. The error of the first failed piece is final.
func (r *deadlineResponse) Write(p []byte) (int, error) {
	if r.err != nil {
		return 0, r.err
	}
	written := 0
	for len(p) > 0 {
		n := min(len(p), commandEncodePiece)
		if err := r.d.arm(); err != nil {
			r.err = err
			return written, err
		}
		m, err := r.ResponseWriter.Write(p[:n])
		written += m
		if err != nil {
			r.err = err
			return written, err
		}
		p = p[n:]
	}
	return written, nil
}

// finish flushes under the last deadline, as the sync answer does.
func (r *deadlineResponse) finish() error {
	if r.err != nil || !r.d.set {
		return r.err
	}
	if err := r.d.flush(); err != nil {
		r.err = err
	}
	return r.err
}
