package api

import (
	"bytes"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
	"unicode/utf8"
)

const (
	// DefaultCommandAnswerWriteTimeout is how long one piece of a synchronous
	// answer may take to be accepted by the client. The server has no write
	// timeout of its own (a streamed command may be quiet for hours), so
	// without this a client that stopped reading would hold the memory of its
	// answer for ever. The deadline restarts with every piece, so a client that
	// keeps reading is cut only when it is very slow: a piece is up to 16 KiB
	// of raw output, which is up to 96 KiB of JSON when every byte is escaped,
	// and has this one deadline, so in that worst case a client that takes less
	// than about 3.3 kB/s is cut (for plain text, about 0.55 kB/s).
	DefaultCommandAnswerWriteTimeout = 30 * time.Second

	// commandEncodePiece is the most raw output one piece of the answer
	// holds, and so the most one Write to the client carries of it.
	commandEncodePiece = 16 << 10
	// commandEncodeMinPiece is the smallest piece: a rune is up to four bytes.
	commandEncodeMinPiece = utf8.UTFMax
)

// commandAnswerSplit is where the two streams go in the marshalled envelope: the
// response is marshalled with both streams empty, and the output is written
// between the quotes. A quote inside any string value of the envelope is
// escaped, so this sequence of members occurs exactly once.
var commandAnswerSplit = []byte(`"stdout":"","stderr":""`)

// splitCommandAnswer cuts the marshalled envelope of an answer with empty
// streams into what goes before the stdout text, between the two texts and
// after the stderr text. The three parts joined with both texts are the JSON of
// the response with those streams.
func splitCommandAnswer(envelope []byte) (head, mid, tail []byte, err error) {
	if bytes.Count(envelope, commandAnswerSplit) != 1 {
		return nil, nil, nil, errors.New("api: command answer has no single place for its streams")
	}
	i := bytes.Index(envelope, commandAnswerSplit)
	const stdoutOpen = len(`"stdout":"`)
	const mids = len(`","stderr":"`)
	end := i + len(commandAnswerSplit)
	return envelope[:i+stdoutOpen],
		envelope[i+stdoutOpen : i+stdoutOpen+mids],
		envelope[end-1:], nil
}

// marshalCommandAnswer returns the three small parts of the answer, so that a
// failure is found before the status line goes out.
func marshalCommandAnswer(response CommandResponse) (head, mid, tail []byte, err error) {
	response.Stdout, response.Stderr = "", ""
	envelope, err := json.Marshal(response)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("api: marshal command answer: %w", err)
	}
	return splitCommandAnswer(envelope)
}

// commandAnswerWriter writes the streams of an answer as JSON string bodies in
// pieces, straight from the capped buffers, with a write deadline that restarts
// for every piece and a total deadline for the whole answer (writeDeadlines).
type commandAnswerWriter struct {
	w         io.Writer
	deadlines *writeDeadlines

	src    []byte // raw bytes of the piece being made, carry first
	quoted []byte // the piece after conversion and quoting
}

func newCommandAnswerWriter(w http.ResponseWriter, timeout, total time.Duration, piece int) *commandAnswerWriter {
	return &commandAnswerWriter{
		w:         w,
		deadlines: newWriteDeadlines(w, timeout, total),
		src:       make([]byte, max(piece, commandEncodeMinPiece)),
	}
}

// write sends p after restarting the deadline. An error is final.
func (a *commandAnswerWriter) write(p []byte) error {
	if len(p) == 0 {
		return nil
	}
	if err := a.deadlines.arm(); err != nil {
		return err
	}
	_, err := a.w.Write(p)
	return err
}

// finish flushes what the response writer still holds, under the last deadline.
// It does not clear the deadline: what net/http writes after the handler returns
// (the end of the chunked body) is then bounded too, and the server clears the
// deadline itself once the response is finished, so a kept-alive connection does
// not carry it into its next request (TestCommandSyncDeadlineKeepAlive guards
// that).
func (a *commandAnswerWriter) finish() error {
	if !a.deadlines.set {
		return nil
	}
	return a.deadlines.flush()
}

// body writes the JSON string body (no quotes) of the buffer, converted as
// strings.ToValidUTF8(string(kept), "�") would be, in pieces of at most
// len(src) raw bytes cut at rune boundaries. A piece's bytes that may start a
// rune completed by the next piece are carried (at most three) and copied, so
// no later step depends on the chunk they came from; chunks that were written
// out are given back to the budget as they go.
func (a *commandAnswerWriter) body(b *commandCappedBuffer) error {
	reader := b.reader()
	remaining := reader.left
	carry := 0
	// inInvalid: the last thing written was the replacement of a run of
	// invalid bytes, which absorbs invalid bytes at the start of the next piece.
	inInvalid := false
	for remaining > 0 {
		n := reader.read(a.src[carry:])
		remaining -= n
		fill := carry + n
		cut := fill
		if remaining > 0 {
			cut = completeUTF8Prefix(a.src[:fill])
		}
		if err := a.piece(a.src[:cut], &inInvalid); err != nil {
			return err
		}
		carry = copy(a.src, a.src[cut:fill])
		b.dropBefore(reader.next)
	}
	return nil
}

// textBody writes the JSON string body of raw converted as
// strings.ToValidUTF8(string(raw), "�") would be, in pieces, like body.
func (a *commandAnswerWriter) textBody(raw []byte) error {
	carry := 0
	inInvalid := false
	for len(raw) > 0 {
		n := copy(a.src[carry:], raw)
		raw = raw[n:]
		fill := carry + n
		cut := fill
		if len(raw) > 0 {
			cut = completeUTF8Prefix(a.src[:fill])
		}
		if err := a.piece(a.src[:cut], &inInvalid); err != nil {
			return err
		}
		carry = copy(a.src, a.src[cut:fill])
	}
	return nil
}

// base64Body writes raw as the body of a base64 string, in pieces whose raw
// size is a multiple of three, so the pieces join into the encoding of the whole.
func (a *commandAnswerWriter) base64Body(raw []byte) error {
	step := max(len(a.src)/3*3, 3)
	for len(raw) > 0 {
		n := min(step, len(raw))
		a.quoted = base64.StdEncoding.AppendEncode(a.quoted[:0], raw[:n])
		if err := a.write(a.quoted); err != nil {
			return err
		}
		raw = raw[n:]
	}
	return nil
}

// piece converts raw bytes whose end is a rune boundary (or the end of the
// output) and writes them with one Write.
func (a *commandAnswerWriter) piece(p []byte, inInvalid *bool) error {
	q := a.quoted[:0]
	seg := 0
	var err error
	for i := 0; i < len(p); {
		if p[i] < utf8.RuneSelf {
			*inInvalid = false
			i++
			continue
		}
		r, size := utf8.DecodeRune(p[i:])
		if r == utf8.RuneError && size == 1 {
			if q, err = appendQuotedBody(q, p[seg:i]); err != nil {
				return err
			}
			if !*inInvalid {
				q = append(q, "�"...)
				*inInvalid = true
			}
			i++
			seg = i
			continue
		}
		*inInvalid = false
		i += size
	}
	if q, err = appendQuotedBody(q, p[seg:]); err != nil {
		return err
	}
	a.quoted = q
	return a.write(q)
}

// appendQuotedBody appends the JSON string body of valid UTF-8 text, without
// its quotes.
func appendQuotedBody(dst, text []byte) ([]byte, error) {
	if len(text) == 0 {
		return dst, nil
	}
	start := len(dst)
	dst, err := jsontext.AppendQuote(dst, text)
	if err != nil {
		return dst, fmt.Errorf("api: quote command output: %w", err)
	}
	dst = append(dst[:start], dst[start+1:len(dst)-1]...)
	return dst, nil
}
