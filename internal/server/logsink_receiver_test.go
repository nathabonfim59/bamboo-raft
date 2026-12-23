package server

import (
	"bytes"
	"compress/gzip"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// sinkRow is one entry a sinkReceiver accepted.
type sinkRow struct {
	labels map[string]string
	ts     time.Time
	line   string
	meta   map[string]string
}

// sinkReceiver is a fake Loki push endpoint: it decodes the gzip Loki JSON a
// logsink.Sink sends, keeps every decoded body (to search for planted text)
// and every row, and answers 503 while down is set.
type sinkReceiver struct {
	srv  *httptest.Server
	down atomic.Bool

	mu     sync.Mutex
	rows   []sinkRow
	bodies [][]byte
}

func newSinkReceiver(t *testing.T) *sinkReceiver {
	t.Helper()
	r := &sinkReceiver{}
	r.srv = httptest.NewServer(http.HandlerFunc(r.serve))
	t.Cleanup(r.srv.Close)
	return r
}

func (r *sinkReceiver) url() string { return r.srv.URL }

func (r *sinkReceiver) serve(w http.ResponseWriter, req *http.Request) {
	if r.down.Load() {
		http.Error(w, "down", http.StatusServiceUnavailable)
		return
	}
	if req.URL.Path != "/loki/api/v1/push" {
		http.Error(w, "path", http.StatusNotFound)
		return
	}
	var body io.Reader = req.Body
	if req.Header.Get("Content-Encoding") == "gzip" {
		gz, err := gzip.NewReader(req.Body)
		if err != nil {
			http.Error(w, "gzip", http.StatusBadRequest)
			return
		}
		body = gz
	}
	raw, err := io.ReadAll(body)
	if err != nil {
		http.Error(w, "read", http.StatusBadRequest)
		return
	}
	var p struct {
		Streams []struct {
			Stream map[string]string  `json:"stream"`
			Values [][]jsontext.Value `json:"values"`
		} `json:"streams"`
	}
	if err := json.Unmarshal(raw, &p); err != nil {
		http.Error(w, "decode", http.StatusBadRequest)
		return
	}
	var rows []sinkRow
	for _, s := range p.Streams {
		for _, v := range s.Values {
			if len(v) < 2 {
				http.Error(w, "shape", http.StatusBadRequest)
				return
			}
			var ts, line string
			row := sinkRow{labels: s.Stream}
			if json.Unmarshal(v[0], &ts) != nil || json.Unmarshal(v[1], &line) != nil {
				http.Error(w, "types", http.StatusBadRequest)
				return
			}
			ns, err := strconv.ParseInt(ts, 10, 64)
			if err != nil {
				http.Error(w, "ts", http.StatusBadRequest)
				return
			}
			row.ts, row.line = time.Unix(0, ns), line
			if len(v) == 3 && json.Unmarshal(v[2], &row.meta) != nil {
				http.Error(w, "meta", http.StatusBadRequest)
				return
			}
			rows = append(rows, row)
		}
	}
	r.mu.Lock()
	r.rows = append(r.rows, rows...)
	r.bodies = append(r.bodies, raw)
	r.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

// snapshot returns the rows received so far.
func (r *sinkReceiver) snapshot() []sinkRow {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]sinkRow(nil), r.rows...)
}

// saw reports whether any received body holds text.
func (r *sinkReceiver) saw(text string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, b := range r.bodies {
		if bytes.Contains(b, []byte(text)) {
			return true
		}
	}
	return false
}
