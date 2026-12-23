package llmmock

import (
	"bytes"
	"errors"
	"net/http"
)

// writeJSON answers status with v as a JSON body.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(marshal(v))
}

// sseWriter writes server-sent events and flushes after each. The first
// failed write sticks: later events are dropped and err says why, which is
// how a handler learns that the client went away.
type sseWriter struct {
	w   http.ResponseWriter
	rc  *http.ResponseController
	err error
}

// newSSE starts an event stream: status 200 and the stream headers.
func newSSE(w http.ResponseWriter) *sseWriter {
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	s := &sseWriter{w: w, rc: http.NewResponseController(w)}
	s.flush()
	return s
}

func (s *sseWriter) flush() {
	if err := s.rc.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
		s.err = err
	}
}

// event writes one event. An empty name writes a bare data line.
func (s *sseWriter) event(name string, v any) {
	s.raw(name, marshal(v))
}

// done writes the Chat stream's closing [DONE] line.
func (s *sseWriter) done() {
	s.raw("", []byte("[DONE]"))
}

func (s *sseWriter) raw(name string, data []byte) {
	if s.err != nil {
		return
	}
	var b bytes.Buffer
	if name != "" {
		b.WriteString("event: ")
		b.WriteString(name)
		b.WriteByte('\n')
	}
	b.WriteString("data: ")
	b.Write(data)
	b.WriteString("\n\n")
	if _, err := s.w.Write(b.Bytes()); err != nil {
		s.err = err
		return
	}
	s.flush()
}
