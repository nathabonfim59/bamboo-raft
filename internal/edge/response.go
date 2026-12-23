package edge

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"time"
)

// The pages the edge writes itself. They say nothing about what is behind it.
const (
	pageNotFound       = "Not found."
	pagePrivate        = "This port is private. Open it with its access link."
	pageCrossSite      = "Another site may not make this request to a private port."
	pageNotRunning     = "This sandbox is not running."
	pageTooMany        = "Too many connections to this sandbox. Try again shortly."
	pageRefused        = "Nothing answered on this port."
	pageTimeout        = "The service on this port did not answer in time."
	pageUnavailable    = "Temporarily unavailable. Try again shortly."
	pageAPIUnavailable = "The API is unavailable. Try again shortly."
)

// writePage writes one of the edge's own plain text pages.
func writePage(w http.ResponseWriter, status int, page string) {
	h := w.Header()
	h.Set("Content-Type", "text/plain; charset=utf-8")
	h.Set("Cache-Control", "no-store")
	h.Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	// A client that went away has nothing left to be told.
	_, _ = io.WriteString(w, page+"\n")
}

// recorder notes the status and size of a response for the access log. Flushing
// reaches the wrapped writer through Unwrap.
type recorder struct {
	http.ResponseWriter
	status int
	bytes  int64
}

// WriteHeader records the final status; informational ones may precede it.
func (r *recorder) WriteHeader(status int) {
	if r.status == 0 && (status >= 200 || status == http.StatusSwitchingProtocols) {
		r.status = status
	}
	r.ResponseWriter.WriteHeader(status)
}

// Write counts the body.
func (r *recorder) Write(p []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	n, err := r.ResponseWriter.Write(p)
	r.bytes += int64(n)
	return n, err
}

// Hijack is how a WebSocket upgrade takes over the connection; the proxy then
// writes the 101 answer itself.
func (r *recorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(r.ResponseWriter).Hijack()
	if err == nil {
		r.status = http.StatusSwitchingProtocols
	}
	return conn, rw, err
}

// Unwrap lets [http.ResponseController] reach the wrapped writer.
func (r *recorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// logRequest writes the access log line of one request. It never includes the
// query string or any header: both can carry credentials.
func (s *Server) logRequest(r *http.Request, record *recorder, kind routeKind, took time.Duration) {
	status := record.status
	if status == 0 {
		status = http.StatusOK
	}
	s.logger.Info("edge: request",
		"host", r.Host,
		"method", r.Method,
		"path", r.URL.EscapedPath(),
		"status", status,
		"bytes", record.bytes,
		"duration", took,
		"route", kind.String(),
	)
}
