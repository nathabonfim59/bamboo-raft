package logsink

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"
)

// testClock is a fake clock: After timers fire only when Advance moves time.
type testClock struct {
	mu      sync.Mutex
	now     time.Time
	timers  []testTimer
	asked   []time.Duration
	changed chan struct{}
}

type testTimer struct {
	at time.Time
	ch chan time.Time
}

func newTestClock() *testClock {
	return &testClock{now: time.Unix(1_800_000_000, 0), changed: make(chan struct{})}
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) After(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := make(chan time.Time, 1)
	c.asked = append(c.asked, d)
	if d <= 0 {
		ch <- c.now
	} else {
		c.timers = append(c.timers, testTimer{c.now.Add(d), ch})
	}
	close(c.changed)
	c.changed = make(chan struct{})
	return ch
}

// Advance moves time forward and fires every timer that is due.
func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	keep := c.timers[:0]
	for _, tm := range c.timers {
		if !tm.at.After(c.now) {
			tm.ch <- c.now
		} else {
			keep = append(keep, tm)
		}
	}
	c.timers = keep
}

// waitTimers blocks until at least n timers are pending.
func (c *testClock) waitTimers(t *testing.T, n int) {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		c.mu.Lock()
		ok, ch := len(c.timers) >= n, c.changed
		c.mu.Unlock()
		if ok {
			return
		}
		select {
		case <-ch:
		case <-deadline:
			t.Fatalf("timed out waiting for %d pending timers", n)
		}
	}
}

// lastAsked is the duration of the most recent After call.
func (c *testClock) lastAsked() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.asked[len(c.asked)-1]
}

type testRow struct {
	ts     string
	labels map[string]string
	meta   map[string]string
	line   string
}

// key is what parkana's DISTINCT compares: time cut to microseconds, labels,
// metadata and line.
func (r testRow) key() string {
	ns, _ := strconv.ParseInt(r.ts, 10, 64)
	return fmt.Sprintf("%d|%v|%v|%q", ns/1000, r.labels, r.meta, r.line)
}

// testStore is a Loki push endpoint that decodes strictly and enforces
// parkana's limits (16 MiB body, 256 KiB line, name syntax, at least one
// label), and stores rows the way parkana counts them.
type testStore struct {
	t       *testing.T
	handler http.Handler
	addr    string
	srv     *httptest.Server

	mu       sync.Mutex
	rows     []testRow
	unique   map[string]struct{}
	bodies   [][]byte // compressed bodies as received
	requests int
	maxRaw   int
	last     http.Header
	changed  chan struct{}

	// behave, when set, may answer request n (1-based) itself; it returns true
	// when it did.
	behave func(n int, w http.ResponseWriter, r *http.Request) bool
	// refuseLine makes a push that holds a matching line answer 400.
	refuseLine func(line string) bool
}

var testNameRE = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

func newTestStore(t *testing.T) *testStore {
	t.Helper()
	st := &testStore{t: t, unique: map[string]struct{}{}, changed: make(chan struct{})}
	st.handler = http.HandlerFunc(st.serve)
	st.srv = httptest.NewServer(st.handler)
	st.addr = st.srv.Listener.Addr().String()
	t.Cleanup(func() { st.srv.Close() })
	return st
}

func (st *testStore) url() string { return "http://" + st.addr }

// stop closes the listener: connections are refused until restart.
func (st *testStore) stop() { st.srv.Close() }

// restart listens on the same address again.
func (st *testStore) restart() {
	st.t.Helper()
	var ln net.Listener
	var err error
	for range 50 {
		if ln, err = net.Listen("tcp", st.addr); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil {
		st.t.Fatalf("relisten: %v", err)
	}
	srv := httptest.NewUnstartedServer(st.handler)
	srv.Listener.Close()
	srv.Listener = ln
	srv.Start()
	st.srv = srv
	st.t.Cleanup(srv.Close)
}

func (st *testStore) serve(w http.ResponseWriter, r *http.Request) {
	st.mu.Lock()
	st.requests++
	n := st.requests
	st.last = r.Header.Clone()
	behave := st.behave
	close(st.changed)
	st.changed = make(chan struct{})
	st.mu.Unlock()
	if behave != nil && behave(n, w, r) {
		return
	}
	st.process(w, r)
}

// process validates and stores a push, answering like parkana.
func (st *testStore) process(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path == "" || !strings.HasSuffix(r.URL.Path, "/loki/api/v1/push") {
		http.Error(w, "wrong route", http.StatusNotFound)
		return
	}
	if r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Content-Encoding") != "gzip" {
		http.Error(w, "ingest: unsupported encoding", http.StatusBadRequest)
		return
	}
	comp, err := io.ReadAll(io.LimitReader(r.Body, 17<<20))
	if err != nil {
		http.Error(w, "ingest: reading request body", http.StatusBadRequest)
		return
	}
	zr, err := gzip.NewReader(bytes.NewReader(comp))
	if err != nil {
		http.Error(w, "ingest: bad gzip", http.StatusBadRequest)
		return
	}
	raw, err := io.ReadAll(io.LimitReader(zr, 16<<20+1))
	if err != nil || len(raw) > 16<<20 {
		http.Error(w, "ingest: request body exceeds the limit", http.StatusBadRequest)
		return
	}
	rows, perr := parsePush(raw)
	if perr != "" {
		http.Error(w, "ingest: "+perr, http.StatusBadRequest)
		return
	}
	if len(rows) == 0 {
		http.Error(w, "error at least one valid stream is required for ingestion", http.StatusUnprocessableEntity)
		return
	}
	st.mu.Lock()
	refuse := st.refuseLine
	st.mu.Unlock()
	if refuse != nil {
		for _, row := range rows {
			if refuse(row.line) {
				http.Error(w, "ingest: line refused", http.StatusBadRequest)
				return
			}
		}
	}
	st.mu.Lock()
	st.bodies = append(st.bodies, comp)
	st.maxRaw = max(st.maxRaw, len(raw))
	for _, row := range rows {
		st.rows = append(st.rows, row)
		st.unique[row.key()] = struct{}{}
	}
	close(st.changed)
	st.changed = make(chan struct{})
	st.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

type testPush struct {
	Streams []struct {
		Stream map[string]string  `json:"stream"`
		Values [][]jsontext.Value `json:"values"`
	} `json:"streams"`
}

// parsePush decodes strictly. It returns a message (without any content) on
// the first thing parkana would reject.
func parsePush(raw []byte) ([]testRow, string) {
	var p testPush
	if err := json.Unmarshal(raw, &p, json.RejectUnknownMembers(true)); err != nil {
		return nil, "decode"
	}
	var rows []testRow
	for _, s := range p.Streams {
		if len(s.Stream) == 0 {
			return nil, "stream without labels"
		}
		for k := range s.Stream {
			if !testNameRE.MatchString(k) {
				return nil, "label name"
			}
		}
		for _, v := range s.Values {
			if len(v) != 2 && len(v) != 3 {
				return nil, "value shape"
			}
			row := testRow{labels: s.Stream}
			if json.Unmarshal(v[0], &row.ts) != nil || json.Unmarshal(v[1], &row.line) != nil {
				return nil, "value types"
			}
			if _, err := strconv.ParseInt(row.ts, 10, 64); err != nil {
				return nil, "timestamp"
			}
			if len(row.line) > 256<<10 {
				return nil, "line exceeds 262144 bytes"
			}
			if !utf8.ValidString(row.line) {
				return nil, "utf8"
			}
			if len(v) == 3 {
				if json.Unmarshal(v[2], &row.meta) != nil {
					return nil, "metadata"
				}
				for k := range row.meta {
					if !testNameRE.MatchString(k) {
						return nil, "metadata name"
					}
				}
			}
			rows = append(rows, row)
		}
	}
	return rows, ""
}

func (st *testStore) stats() (requests, rows, unique int) {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.requests, len(st.rows), len(st.unique)
}

func (st *testStore) snapshot() []testRow {
	st.mu.Lock()
	defer st.mu.Unlock()
	return append([]testRow(nil), st.rows...)
}

func (st *testStore) lastHeader() http.Header {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.last
}

// waitRequests blocks until the store has seen n requests.
func (st *testStore) waitRequests(n int) {
	st.t.Helper()
	st.waitFor(func() bool { return st.st().requests >= n }, fmt.Sprintf("%d requests", n))
}

// waitRows blocks until the store holds n rows (duplicates included).
func (st *testStore) waitRows(n int) {
	st.t.Helper()
	st.waitFor(func() bool { return len(st.snapshot()) >= n }, fmt.Sprintf("%d rows", n))
}

type storeCounts struct{ requests int }

func (st *testStore) st() storeCounts {
	st.mu.Lock()
	defer st.mu.Unlock()
	return storeCounts{st.requests}
}

func (st *testStore) waitFor(cond func() bool, what string) {
	st.t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		st.mu.Lock()
		ch := st.changed
		st.mu.Unlock()
		if cond() {
			return
		}
		select {
		case <-ch:
		case <-deadline:
			st.t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// logBuffer collects slog text output.
type logBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func (l *logBuffer) logger() *slog.Logger {
	return slog.New(slog.NewTextHandler(l, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// startSink creates a sink against url with the fake clock and runs it until
// the test ends. cfg fields left empty get test defaults.
func startSink(t *testing.T, clock *testClock, cfg Config) (*Sink, func()) {
	t.Helper()
	cfg.Now, cfg.After = clock.Now, clock.After
	if cfg.Timeout == 0 {
		cfg.Timeout = 5 * time.Second
	}
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("Run: %v", err)
				}
			case <-time.After(15 * time.Second):
				t.Error("Run did not return")
			}
		})
	}
	t.Cleanup(stop)
	return s, stop
}

// flush runs Flush with a real timeout.
func flush(t *testing.T, s *Sink) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if err := s.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
}

// entry builds a small test entry.
func testEntry(line string) Entry {
	return Entry{Labels: map[string]string{"service_name": "test"}, Line: line}
}
