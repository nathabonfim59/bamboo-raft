package api

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"slices"
	"unicode/utf8"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog/reader"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// historyLogsQuery is the validated query of a logs read.
type historyLogsQuery struct {
	stream string
	offset int64
	limit  int
	base64 bool
}

// parseHistoryLogsQuery is strict like the list's.
func parseHistoryLogsQuery(r *http.Request) (historyLogsQuery, *apierr.Error) {
	q := historyLogsQuery{stream: "stdout", limit: HistoryLogsMaxLimit}
	values, apiErr := coreParseQuery(r)
	if apiErr != nil {
		return q, apiErr
	}
	if apiErr := historyCheckNames(values, "stream", "offset", "limit", "encoding"); apiErr != nil {
		return q, apiErr
	}
	if v, ok := values["stream"]; ok {
		if v[0] != "stdout" && v[0] != "stderr" {
			return q, coreInvalidQuery("stream", "must be stdout or stderr")
		}
		q.stream = v[0]
	}
	if v, ok := values["offset"]; ok {
		n, valid := parseStrictInt(v[0], 0, 1<<62)
		if !valid {
			return q, coreInvalidQuery("offset", "must be a nonnegative integer")
		}
		q.offset = n
	}
	if v, ok := values["limit"]; ok {
		n, valid := parseStrictInt(v[0], 1, HistoryLogsMaxLimit)
		if !valid {
			return q, coreInvalidQuery("limit", "must be an integer from 1 to 1048576")
		}
		q.limit = int(n)
	}
	if v, ok := values["encoding"]; ok {
		switch v[0] {
		case "utf8":
		case "base64":
			q.base64 = true
		default:
			return q, coreInvalidQuery("encoding", "must be utf8 or base64")
		}
	}
	return q, nil
}

func (h *historyHandler) logs(w http.ResponseWriter, r *http.Request) {
	owner, sandboxID, commandID, ok := h.begin(w, r, true)
	if !ok {
		return
	}
	q, apiErr := parseHistoryLogsQuery(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if !h.monitoring(w, r, owner, sandboxID) {
		return
	}
	if _, ok := h.record(w, r, owner, sandboxID, commandID); !ok {
		return
	}
	stream := db.StreamStdout
	if q.stream == "stderr" {
		stream = db.StreamStderr
	}
	page, err := h.readLogsPage(r, owner, sandboxID, commandID, stream, q)
	switch {
	case errors.Is(err, errLogsBusy):
		apierr.WriteError(w, r, logsBusy())
		return
	case errors.Is(err, reader.ErrNotFound):
		apierr.WriteError(w, r, commandNotFound())
		return
	case err != nil:
		h.fail(w, r, "logs", err)
		return
	}
	if !readsPrivate(r.Context()) {
		// The sandbox may have been made private during the read.
		if _, ok := h.record(w, r, owner, sandboxID, commandID); !ok {
			return
		}
	}
	encoding := "utf8"
	if q.base64 {
		encoding = "base64"
	}
	h.writeLogs(w, r, CommandLogsResponse{
		SuccessBase: success(TypeCommandLogs),
		CommandID:   commandID,
		Stream:      q.stream,
		Offset:      page.offset,
		NextOffset:  page.next,
		Size:        page.size,
		Encoding:    encoding,
		Done:        page.done,
	}, page.raw, q.base64)
}

// readLogsPage reads one page under a place of the logs cap. The place covers
// the reading and the decoding only: it is given back, whatever happens, before
// the page is written to the client.
func (h *historyHandler) readLogsPage(r *http.Request, owner uuid.UUID, sandboxID, commandID string, stream db.OutputStream, q historyLogsQuery) (logsPage, error) {
	release, err := h.logsLimit.acquire(r.Context(), owner)
	if err != nil {
		return logsPage{}, err
	}
	defer release()
	if q.base64 {
		return h.readExact(r, owner, sandboxID, commandID, stream, q)
	}
	return h.readText(r, owner, sandboxID, commandID, stream, q)
}

// writeLogs writes the answer. The page (at most 1 MiB, and up to three bytes
// to finish a rune) is the only thing held: the envelope is marshalled with
// empty data and split around it, and the data is converted, escaped and written
// a piece at a time under the write deadlines, as a synchronous command answer
// is, so a page of control characters (six bytes each in JSON) is never held a
// second, third or fourth time.
func (h *historyHandler) writeLogs(w http.ResponseWriter, r *http.Request, resp CommandLogsResponse, raw []byte, asBase64 bool) {
	envelope, err := json.Marshal(resp)
	if err == nil {
		head, tail, found := bytes.Cut(envelope, logsDataSplit)
		if !found || bytes.Contains(tail, logsDataSplit) {
			err = errors.New("api: logs answer has no single place for its data")
		} else {
			h.sendLogs(w, r, slices.Concat(head, logsDataOpen), slices.Concat([]byte{'"'}, tail), raw, asBase64)
			return
		}
	}
	h.logger.ErrorContext(r.Context(), "api: logs answer cannot be encoded", "error", commandErrorName(err))
	apierr.WriteError(w, r, commandInternal())
}

// logsDataSplit is the empty data member of the marshalled envelope; the page
// goes between its quotes. A quote inside a string value of the envelope is
// escaped, so it occurs once.
var (
	logsDataSplit = []byte(`"data":""`)
	logsDataOpen  = []byte(`"data":"`)
)

// sendLogs sends head, the data, then tail. Once the status line is out nothing
// more is told to the client: a failed or timed out write ends the answer.
func (h *historyHandler) sendLogs(w http.ResponseWriter, r *http.Request, head, tail, raw []byte, asBase64 bool) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	out := newCommandAnswerWriter(w, h.answerTimeout, h.answerTotal, commandEncodePiece)
	err := out.write(head)
	if err == nil {
		if asBase64 {
			err = out.base64Body(raw)
		} else {
			err = out.textBody(raw)
		}
	}
	if err == nil {
		err = out.write(tail)
	}
	if finishErr := out.finish(); err == nil {
		err = finishErr
	}
	if err != nil && r.Context().Err() == nil {
		h.logger.WarnContext(r.Context(), "api: logs answer write failed", "error", commandErrorName(err))
	}
}

// logsPage is one answer of a logs read.
type logsPage struct {
	// raw is the bytes of the page: base64 or utf8 text is made as it is written.
	raw          []byte
	offset, next int64
	size         int64
	done         bool
}

// readExact answers a base64 read: the bytes as stored.
func (h *historyHandler) readExact(r *http.Request, owner uuid.UUID, sandboxID, commandID string, stream db.OutputStream, q historyLogsQuery) (logsPage, error) {
	res, err := h.output.Read(r.Context(), owner, sandboxID, commandID, stream, q.offset, q.limit)
	if err != nil {
		return logsPage{}, err
	}
	return logsPage{
		raw:    res.Data,
		offset: res.Offset,
		next:   res.Next(),
		size:   res.Size,
		done:   res.Done,
	}, nil
}

// utf8Tail is how many bytes one read asks for to finish a cut rune.
const utf8Tail = utf8.UTFMax - 1

// readText answers a utf8 read. Invalid bytes become U+FFFD (a run of them
// one) and the offsets count raw bytes. A rune that the page (or the end of
// what has arrived) cut is not consumed until it is whole: the page grows by
// up to three bytes to finish it, so a reader that follows nextOffset
// advances even with limit=1 in front of a multi-byte character. A partial
// rune is turned into U+FFFD only when it can never be completed: the command
// ended inside it, a gap follows it, or the next byte does not continue it.
func (h *historyHandler) readText(r *http.Request, owner uuid.UUID, sandboxID, commandID string, stream db.OutputStream, q historyLogsQuery) (logsPage, error) {
	ctx := r.Context()
	res, err := h.output.Read(ctx, owner, sandboxID, commandID, stream, q.offset, q.limit)
	if err != nil {
		return logsPage{}, err
	}
	raw := res.Data
	page := logsPage{offset: res.Offset, done: res.Done}
	size := max(res.Size, res.Next())
	if cut := completeUTF8Prefix(raw); cut < len(raw) {
		raw, page.done, size, err = h.finishRune(ctx, owner, sandboxID, commandID, stream, raw, cut, res.Next(), size)
		if err != nil {
			return logsPage{}, err
		}
	}
	page.next = res.Offset + int64(len(raw))
	page.size = max(size, page.next)
	page.raw = raw
	return page, nil
}

// finishRune decides what to do with the partial rune raw[cut:], whose next
// byte is at offset at. It reads on, three bytes at a time, until the rune is
// whole or proves invalid, a gap follows, the command ended, or a read returns
// nothing (the rest is still arriving: then the partial rune is left for the
// next page). It returns the bytes to consume (raw[:cut] plus what was
// settled), whether that reaches the end of a finished stream, and the size.
func (h *historyHandler) finishRune(ctx context.Context, owner uuid.UUID, sandboxID, commandID string, stream db.OutputStream, raw []byte, cut int, at, size int64) (out []byte, done bool, newSize int64, err error) {
	head := raw[:cut:cut]
	pending := bytes.Clone(raw[cut:])
	for !utf8.FullRune(pending) {
		ext, err := h.output.Read(ctx, owner, sandboxID, commandID, stream, at, utf8Tail)
		if err != nil {
			return nil, false, 0, err
		}
		size = max(size, ext.Size, ext.Next())
		switch {
		case ext.Offset > at:
			// A gap follows: the rest of the rune was not kept.
			return append(head, pending...), false, size, nil
		case len(ext.Data) == 0 && ext.Done:
			// The command ended inside the rune.
			return append(head, pending...), true, size, nil
		case len(ext.Data) == 0:
			// Still arriving: leave the partial rune for the next page.
			return raw[:cut], false, size, nil
		}
		for i, b := range ext.Data {
			pending = append(pending, b)
			at++
			if !utf8.FullRune(pending) {
				continue
			}
			if _, width := utf8.DecodeRune(pending); width == 1 {
				// b does not continue the rune: what came before it is
				// invalid, b belongs to the next page.
				return append(head, pending[:len(pending)-1]...), false, size, nil
			}
			return append(head, pending...), ext.Done && i == len(ext.Data)-1, size, nil
		}
	}
	return append(head, pending...), false, size, nil
}
