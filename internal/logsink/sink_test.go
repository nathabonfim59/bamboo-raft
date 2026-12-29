package logsink

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"
)

func TestBatchingBySize(t *testing.T) {
	st := newTestStore(t)
	clock := newTestClock()
	s, _ := startSink(t, clock, Config{URL: st.url()})

	big := strings.Repeat("x", 100<<10)
	for i := range 25 { // 2.5 MiB
		s.Push(testEntry(fmt.Sprintf("%02d %s", i, big)))
	}
	// Two full batches of ten leave at once, without the clock moving.
	st.waitRows(20)
	clock.waitTimers(t, 1)
	if req, rows, _ := st.stats(); req != 2 || rows != 20 {
		t.Fatalf("requests %d rows %d, want 2 and 20", req, rows)
	}
	// The rest leaves after one second.
	clock.Advance(time.Second)
	st.waitRows(25)
	rows := st.snapshot()
	for i, r := range rows {
		if !strings.HasPrefix(r.line, fmt.Sprintf("%02d ", i)) {
			t.Fatalf("row %d out of order: %.3s", i, r.line)
		}
	}
	if st.maxRaw > 12<<20 {
		t.Fatalf("body of %d bytes", st.maxRaw)
	}
}

func TestBatchingByTime(t *testing.T) {
	st := newTestStore(t)
	clock := newTestClock()
	s, _ := startSink(t, clock, Config{URL: st.url()})

	s.Push(testEntry("a"), testEntry("b"))
	clock.waitTimers(t, 1)
	clock.Advance(500 * time.Millisecond)
	s.Push(testEntry("c"))
	clock.Advance(499 * time.Millisecond) // 999 ms since the first entry
	if req, _, _ := st.stats(); req != 0 {
		t.Fatalf("sent early: %d requests", req)
	}
	clock.Advance(time.Millisecond)
	st.waitRows(3)
	if req, rows, _ := st.stats(); req != 1 || rows != 3 {
		t.Fatalf("requests %d rows %d, want 1 and 3", req, rows)
	}
	flush(t, s)
	if got := s.Stats(); got.Sent != 3 || got.QueuedEntries != 0 || got.QueuedBytes != 0 || got.LastSuccess.IsZero() || got.Failing {
		t.Fatalf("stats = %+v", got)
	}
}

func TestHeaders(t *testing.T) {
	st := newTestStore(t)
	clock := newTestClock()
	u := "http://reader:planted-pass@" + st.addr + "/prefix/"
	s, _ := startSink(t, clock, Config{URL: u, TenantID: "default"})
	s.Push(testEntry("hello"))
	flush(t, s)
	h := st.lastHeader()
	if h.Get("X-Scope-OrgID") != "default" || h.Get("Content-Encoding") != "gzip" || h.Get("Content-Type") != "application/json" {
		t.Fatalf("headers = %v", h)
	}
	if user, pass, ok := (&http.Request{Header: h}).BasicAuth(); !ok || user != "reader" || pass != "planted-pass" {
		t.Fatal("basic auth missing")
	}
}

// TestHostile pushes everything the store would refuse if it got through.
func TestHostile(t *testing.T) {
	st := newTestStore(t)
	clock := newTestClock()
	s, _ := startSink(t, clock, Config{URL: st.url()})

	ctrl := strings.Repeat("\x01", MaxLineBytes) // six bytes each in JSON
	euro := strings.Repeat("€", 100_000)
	var es []Entry
	for range 4 {
		es = append(es, testEntry(ctrl))
	}
	es = append(es,
		testEntry(euro),
		testEntry(strings.Repeat("\xff\xfe a", 5000)),
		testEntry(strings.Repeat("a", 1<<20)),
		testEntry("\x00\n\r\t  nul and friends"),
		Entry{Line: "no labels"},
		Entry{Labels: map[string]string{"9-bad name!": "v", "": "w"}, Meta: map[string]string{"also bad": "m", "0": "z"}, Line: "bad names"},
	)
	s.Push(es...)
	flush(t, s)

	rows := st.snapshot()
	if len(rows) != len(es) {
		t.Fatalf("%d rows, want %d", len(rows), len(es))
	}
	for i, r := range rows[:4] {
		if r.line != ctrl {
			t.Fatalf("control line %d changed", i)
		}
	}
	// Order within a stream is the push order; the two other label sets
	// come after it.
	if len(rows[4].line) > MaxLineBytes || !utf8.ValidString(rows[4].line) || !strings.Contains(rows[4].line, "€") {
		t.Fatalf("euro line %d bytes", len(rows[4].line))
	}
	if !strings.Contains(rows[5].line, "\uFFFD") {
		t.Fatal("invalid UTF-8 not replaced")
	}
	if len(rows[6].line) != MaxLineBytes {
		t.Fatalf("long line is %d bytes", len(rows[6].line))
	}
	if rows[7].line != "\x00\n\r\t\u2028 nul and friends" {
		t.Fatalf("control line = %q", rows[7].line)
	}
	if rows[8].labels["job"] != "bbraft" || rows[9].line != "bad names" || len(rows[9].labels) == 0 {
		t.Fatalf("labels: %v / %v", rows[8].labels, rows[9].labels)
	}
	if st.maxRaw > 12<<20 {
		t.Fatalf("largest body %d bytes", st.maxRaw)
	}
	if got := s.Stats(); got.Sent != uint64(len(es)) || got.Rejected != 0 {
		t.Fatalf("stats = %+v", got)
	}
}

// TestSinkDown: whatever way the store is down, Push stays fast, memory stays
// bounded, the drop count is exact and everything still queued arrives later.
func TestSinkDown(t *testing.T) {
	const (
		maxQueue = 256 << 10
		total    = 2500
	)
	tests := []struct {
		name string
		down func(st *testStore, release chan struct{})
		up   func(st *testStore, release chan struct{})
	}{
		{"refusing", func(st *testStore, _ chan struct{}) { st.stop() }, func(st *testStore, _ chan struct{}) { st.restart() }},
		{"hanging", func(st *testStore, release chan struct{}) {
			st.behave = func(_ int, _ http.ResponseWriter, r *http.Request) bool {
				_, _ = io.Copy(io.Discard, r.Body) // so a client that gives up is noticed
				select {
				case <-release:
				case <-r.Context().Done():
				}
				return true
			}
		}, func(st *testStore, release chan struct{}) {
			close(release)
			st.mu.Lock()
			st.behave = nil
			st.mu.Unlock()
		}},
		{"429", answering(http.StatusTooManyRequests, "1"), healthy},
		{"500", answering(http.StatusInternalServerError, ""), healthy},
		{"503", answering(http.StatusServiceUnavailable, ""), healthy},
		{"401", answering(http.StatusUnauthorized, ""), healthy},
		{"404", answering(http.StatusNotFound, ""), healthy},
		{"redirect", answering(http.StatusTemporaryRedirect, ""), healthy},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st := newTestStore(t)
			clock := newTestClock()
			release := make(chan struct{})
			tt.down(st, release)
			timeout := 5 * time.Second
			if tt.name == "hanging" {
				timeout = 30 * time.Millisecond // each hung attempt ends quickly
			}
			logs := &logBuffer{}
			s, _ := startSink(t, clock, Config{URL: st.url(), MaxQueueBytes: maxQueue, Log: logs.logger(), Timeout: timeout})

			line := func(i int) string { return fmt.Sprintf("%05d %s", i, strings.Repeat("p", 1000)) }
			durations := make([]time.Duration, 0, total)
			push := func(i int) {
				t0 := time.Now()
				s.Push(testEntry(line(i)))
				durations = append(durations, time.Since(t0))
				if q := s.Stats().QueuedBytes; q > maxQueue {
					t.Fatalf("queued %d bytes, bound %d", q, maxQueue)
				}
			}
			for i := range 100 { // a batch that goes out while the store is down
				push(i)
			}
			clock.waitTimers(t, 1)
			clock.Advance(time.Second)
			clock.waitTimers(t, 1) // the first backoff: the attempt failed
			for i := 100; i < total; i++ {
				push(i)
			}

			slices.Sort(durations)
			// Far above a push on a loaded CI machine (1.2 ms seen), below the 30 ms that a
			// hung attempt takes: a Push that waits for the store still fails.
			if p99 := durations[len(durations)*99/100]; p99 > 10*time.Millisecond {
				t.Errorf("Push p99 = %v, want under 10ms", p99)
			}
			if worst := durations[len(durations)-1]; worst > 50*time.Millisecond {
				t.Errorf("Push worst = %v", worst)
			}
			down := s.Stats()
			if !down.Failing || down.Sent != 0 {
				t.Fatalf("stats while down = %+v", down)
			}
			if got := down.Dropped + uint64(down.QueuedEntries); got != total {
				t.Fatalf("dropped %d + queued %d = %d, pushed %d", down.Dropped, down.QueuedEntries, got, total)
			}
			if down.Dropped == 0 {
				t.Fatal("nothing dropped: the bound was not exercised")
			}

			tt.up(st, release)
			// Wake the backoff, then the batches, until everything is out.
			for deadline := time.Now().Add(20 * time.Second); ; {
				clock.Advance(6 * time.Minute)
				fctx, fcancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
				err := s.Flush(fctx)
				fcancel()
				if err == nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("Flush: %v", err)
				}
			}
			final := s.Stats()
			_, rows, unique := st.stats()
			if final.Dropped != down.Dropped || final.Sent != total-down.Dropped || uint64(unique) != final.Sent || rows < unique {
				t.Fatalf("final %+v, rows %d unique %d, dropped before %d", final, rows, unique, down.Dropped)
			}
			if final.QueuedEntries != 0 || final.QueuedBytes != 0 || final.Failing || final.Rejected != 0 {
				t.Fatalf("final stats = %+v", final)
			}
			// What arrived is the oldest batch that was in flight plus the newest
			// entries. A request the store kept but the sender timed out on is
			// sent again with the same bytes; the store counts it once.
			var ids []int
			seen := map[int]bool{}
			for _, r := range st.snapshot() {
				n, _ := strconv.Atoi(r.line[:5])
				if !seen[n] {
					seen[n] = true
					ids = append(ids, n)
				}
			}
			if !slices.IsSorted(ids) || ids[0] != 0 || ids[len(ids)-1] != total-1 {
				t.Fatalf("arrival order or ends wrong: first %d last %d", ids[0], ids[len(ids)-1])
			}
		})
	}
}

func answering(status int, retryAfter string) func(*testStore, chan struct{}) {
	return func(st *testStore, _ chan struct{}) {
		st.behave = func(_ int, w http.ResponseWriter, _ *http.Request) bool {
			if retryAfter != "" {
				w.Header().Set("Retry-After", retryAfter)
			}
			if status == http.StatusTemporaryRedirect {
				w.Header().Set("Location", "http://127.0.0.1:1/elsewhere")
			}
			w.WriteHeader(status)
			return true
		}
	}
}

func healthy(st *testStore, _ chan struct{}) {
	st.mu.Lock()
	st.behave = nil
	st.mu.Unlock()
}

func TestRetryAfter(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	tests := []struct {
		name   string
		header func() string
		want   func(d time.Duration) bool
	}{
		{"seconds", func() string { return "120" }, func(d time.Duration) bool { return d == 120*time.Second }},
		{"date", func() string { return now.Add(90 * time.Second).UTC().Format(http.TimeFormat) },
			func(d time.Duration) bool { return d >= 89*time.Second && d <= 90*time.Second }},
		{"capped", func() string { return "99999" }, func(d time.Duration) bool { return d == 5*time.Minute }},
		{"absent falls back to backoff", func() string { return "" },
			func(d time.Duration) bool { return d >= 250*time.Millisecond && d <= 500*time.Millisecond }},
		{"invalid falls back to backoff", func() string { return "soon" },
			func(d time.Duration) bool { return d >= 250*time.Millisecond && d <= 500*time.Millisecond }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st := newTestStore(t)
			clock := newTestClock()
			clock.now = now
			st.behave = func(n int, w http.ResponseWriter, _ *http.Request) bool {
				if n > 1 {
					return false
				}
				if h := tt.header(); h != "" {
					w.Header().Set("Retry-After", h)
				}
				w.WriteHeader(http.StatusTooManyRequests)
				return true
			}
			s, _ := startSink(t, clock, Config{URL: st.url()})
			s.Push(testEntry("x"))
			clock.waitTimers(t, 1)
			clock.Advance(time.Second)
			st.waitRequests(1)
			clock.waitTimers(t, 1)
			d := clock.lastAsked()
			if !tt.want(d) {
				t.Fatalf("waits %v", d)
			}
			// One millisecond early nothing is sent; at the time it is.
			clock.Advance(d - time.Millisecond)
			if req, _, _ := st.stats(); req != 1 {
				t.Fatalf("retried early: %d requests", req)
			}
			clock.Advance(time.Millisecond)
			st.waitRows(1)
			if req, _, _ := st.stats(); req != 2 {
				t.Fatalf("requests = %d", req)
			}
		})
	}
}

// TestRetryKeepsBody: the store keeps a batch and then loses the answer. The
// retry carries the same bytes, so the store counts each entry once.
func TestRetryKeepsBody(t *testing.T) {
	st := newTestStore(t)
	clock := newTestClock()
	st.behave = func(n int, w http.ResponseWriter, r *http.Request) bool {
		if n != 1 {
			return false
		}
		st.process(httptest.NewRecorder(), r) // stored...
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			conn.Close() // ...but the answer never arrives
		}
		return true
	}
	s, _ := startSink(t, clock, Config{URL: st.url()})
	const n = 50
	for i := range n {
		s.Push(testEntry("line " + strconv.Itoa(i)))
	}
	clock.waitTimers(t, 1)
	clock.Advance(time.Second)
	st.waitRows(n)
	clock.waitTimers(t, 1)
	clock.Advance(time.Minute)
	st.waitRows(2 * n)
	flush(t, s)
	st.mu.Lock()
	defer st.mu.Unlock()
	if len(st.bodies) != 2 || string(st.bodies[0]) != string(st.bodies[1]) {
		t.Fatalf("%d bodies, equal: %v", len(st.bodies), len(st.bodies) == 2 && string(st.bodies[0]) == string(st.bodies[1]))
	}
	if len(st.rows) != 2*n || len(st.unique) != n {
		t.Fatalf("rows %d unique %d, want %d and %d", len(st.rows), len(st.unique), 2*n, n)
	}
}

func TestSplitOnRejection(t *testing.T) {
	st := newTestStore(t)
	clock := newTestClock()
	st.refuseLine = func(l string) bool { return strings.HasPrefix(l, "BAD") }
	s, _ := startSink(t, clock, Config{URL: st.url()})
	const n = 64
	for i := range n {
		line := "ok " + strconv.Itoa(i)
		if i == 10 || i == 40 {
			line = "BAD " + strconv.Itoa(i)
		}
		s.Push(testEntry(line))
	}
	flush(t, s)
	_, rows, unique := st.stats()
	got := s.Stats()
	if rows != n-2 || unique != n-2 || got.Sent != n-2 || got.Rejected != 2 || got.QueuedEntries != 0 {
		t.Fatalf("rows %d unique %d stats %+v", rows, unique, got)
	}
	for _, r := range st.snapshot() {
		if strings.HasPrefix(r.line, "BAD") {
			t.Fatal("a bad line was stored")
		}
	}
	if got.Failing {
		t.Fatal("a rejection is not an outage")
	}
}

// TestRejectEverything: a store that answers 400 to everything costs a bounded
// number of requests, not two per entry.
func TestRejectEverything(t *testing.T) {
	st := newTestStore(t)
	clock := newTestClock()
	st.behave = func(_ int, w http.ResponseWriter, _ *http.Request) bool {
		http.Error(w, "no", http.StatusBadRequest)
		return true
	}
	logs := &logBuffer{}
	s, _ := startSink(t, clock, Config{URL: st.url(), Log: logs.logger()})
	const n = 10000
	es := make([]Entry, n)
	for i := range es {
		es[i] = testEntry("line " + strconv.Itoa(i))
	}
	s.Push(es...)
	flush(t, s)
	req, rows, _ := st.stats()
	got := s.Stats()
	batches := 3 // 10000 short entries are three batches of up to 1 MiB
	if req > batches*maxSplitRequests || rows != 0 || got.Rejected != n || got.Sent != 0 || got.QueuedEntries != 0 || got.QueuedBytes != 0 {
		t.Fatalf("requests %d rows %d stats %+v", req, rows, got)
	}
	if c := strings.Count(logs.String(), "refused a batch repeatedly"); c < 1 || c > batches {
		t.Fatalf("budget log lines = %d\n%s", c, logs.String())
	}
}

// TestWrongSetupIsRetried: a 4xx other than 400, 413 and 422 and any redirect
// say the setup is wrong, not the entry: nothing is dropped, and the batch
// arrives once the operator fixes it.
func TestWrongSetupIsRetried(t *testing.T) {
	for _, status := range []int{401, 403, 404, 405, 408, 307} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			other := newTestStore(t) // a redirect target that must never be hit
			st := newTestStore(t)
			clock := newTestClock()
			st.behave = func(n int, w http.ResponseWriter, _ *http.Request) bool {
				if n > 2 {
					return false
				}
				w.Header().Set("Location", other.url()+"/loki/api/v1/push")
				w.WriteHeader(status)
				return true
			}
			logs := &logBuffer{}
			s, _ := startSink(t, clock, Config{URL: st.url(), Log: logs.logger()})
			s.Push(testEntry("a"), testEntry("b"))
			clock.waitTimers(t, 1)
			clock.Advance(time.Second)
			for want := 2; want <= 3; want++ {
				st.waitRequests(want - 1)
				clock.waitTimers(t, 1)
				clock.Advance(time.Minute)
			}
			st.waitRows(2)
			flush(t, s)
			got := s.Stats()
			if got.Rejected != 0 || got.Sent != 2 {
				t.Fatalf("stats = %+v", got)
			}
			if req, _, _ := other.stats(); req != 0 {
				t.Fatalf("redirect was followed: %d requests", req)
			}
			if !strings.Contains(logs.String(), "status="+strconv.Itoa(status)) {
				t.Fatalf("log does not name the status:\n%s", logs.String())
			}
		})
	}
}

func TestFlush(t *testing.T) {
	t.Run("skips the batch wait", func(t *testing.T) {
		st := newTestStore(t)
		clock := newTestClock()
		s, _ := startSink(t, clock, Config{URL: st.url()})
		s.Push(testEntry("a"))
		flush(t, s) // the fake clock never moves
		if _, rows, _ := st.stats(); rows != 1 {
			t.Fatalf("rows = %d", rows)
		}
	})
	t.Run("nothing queued returns at once", func(t *testing.T) {
		st := newTestStore(t)
		s, _ := startSink(t, newTestClock(), Config{URL: st.url()})
		flush(t, s)
	})
	t.Run("a down store ends with the context", func(t *testing.T) {
		st := newTestStore(t)
		st.behave = func(_ int, w http.ResponseWriter, _ *http.Request) bool {
			w.WriteHeader(http.StatusServiceUnavailable)
			return true
		}
		s, _ := startSink(t, newTestClock(), Config{URL: st.url()})
		s.Push(testEntry("a"))
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		if err := s.Flush(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Flush = %v", err)
		}
	})
	t.Run("only what was pushed before", func(t *testing.T) {
		st := newTestStore(t)
		clock := newTestClock()
		s, _ := startSink(t, clock, Config{URL: st.url()})
		s.Push(testEntry("a"))
		flush(t, s)
		s.Push(testEntry("b"))
		if _, rows, _ := st.stats(); rows != 1 {
			t.Fatalf("rows = %d", rows)
		}
	})
}

func TestShutdown(t *testing.T) {
	run := func(t *testing.T, cfg Config, setup func(*testStore)) (*Sink, *testStore, *testClock, context.CancelFunc, chan error) {
		st := newTestStore(t)
		if setup != nil {
			setup(st)
		}
		clock := newTestClock()
		cfg.URL, cfg.Now, cfg.After = st.url(), clock.Now, clock.After
		s, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- s.Run(ctx) }()
		return s, st, clock, cancel, done
	}
	wait := func(t *testing.T, done chan error) {
		t.Helper()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Run = %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("Run did not return")
		}
	}

	t.Run("sends what is queued", func(t *testing.T) {
		s, st, clock, cancel, done := run(t, Config{}, nil)
		s.Push(testEntry("a"), testEntry("b"), testEntry("c"))
		clock.waitTimers(t, 1) // idle, one second from sending
		cancel()
		wait(t, done)
		if req, rows, _ := st.stats(); req != 1 || rows != 3 {
			t.Fatalf("requests %d rows %d", req, rows)
		}
		if got := s.Stats(); got.Sent != 3 || got.QueuedEntries != 0 {
			t.Fatalf("stats = %+v", got)
		}
	})
	t.Run("tries once", func(t *testing.T) {
		s, st, clock, cancel, done := run(t, Config{}, func(st *testStore) {
			st.behave = func(_ int, w http.ResponseWriter, _ *http.Request) bool {
				w.WriteHeader(http.StatusServiceUnavailable)
				return true
			}
		})
		s.Push(testEntry("a"), testEntry("b"))
		clock.waitTimers(t, 1)
		cancel()
		wait(t, done)
		if req, _, _ := st.stats(); req != 1 {
			t.Fatalf("requests = %d, want one attempt", req)
		}
		if got := s.Stats(); got.QueuedEntries != 2 || got.Sent != 0 {
			t.Fatalf("entries must stay queued: %+v", got)
		}
	})
	t.Run("one more attempt during a backoff", func(t *testing.T) {
		s, st, clock, cancel, done := run(t, Config{}, func(st *testStore) {
			st.behave = func(n int, w http.ResponseWriter, _ *http.Request) bool {
				if n >= 2 {
					return false
				}
				w.WriteHeader(http.StatusServiceUnavailable)
				return true
			}
		})
		s.Push(testEntry("a"))
		clock.waitTimers(t, 1)
		clock.Advance(time.Second)
		st.waitRequests(1)
		clock.waitTimers(t, 1) // backing off
		cancel()
		wait(t, done)
		if _, rows, _ := st.stats(); rows != 1 {
			t.Fatalf("rows = %d: the batch in backoff must get its last attempt", rows)
		}
	})
	t.Run("bounded", func(t *testing.T) {
		s, _, clock, cancel, done := run(t, Config{ShutdownTimeout: 50 * time.Millisecond, Timeout: 30 * time.Second}, func(st *testStore) {
			st.behave = func(_ int, _ http.ResponseWriter, r *http.Request) bool {
				_, _ = io.Copy(io.Discard, r.Body) // so a client that gives up is noticed
				<-r.Context().Done()
				return true
			}
		})
		s.Push(testEntry("a"))
		clock.waitTimers(t, 1)
		t0 := time.Now()
		cancel()
		wait(t, done)
		if d := time.Since(t0); d > 5*time.Second {
			t.Fatalf("shutdown took %v", d)
		}
		if got := s.Stats(); got.QueuedEntries != 1 {
			t.Fatalf("stats = %+v", got)
		}
	})
}

func TestRunTwice(t *testing.T) {
	st := newTestStore(t)
	s, _ := startSink(t, newTestClock(), Config{URL: st.url()})
	deadline := time.Now().Add(10 * time.Second)
	for !s.running.Load() { // the first Run has started
		if time.Now().After(deadline) {
			t.Fatal("Run did not start")
		}
		runtime.Gosched()
	}
	if err := s.Run(t.Context()); err == nil {
		t.Fatal("a second Run returned nil while the first runs")
	}
}

// TestLogs: first failure, at most one line a minute, one on recovery; never a
// line's content, a password or more than 200 bytes of a response.
func TestLogs(t *testing.T) {
	const secretLine, secretPass = "TOPSECRET-LINE-CONTENT", "planted-pass"
	t.Run("503", func(t *testing.T) {
		st := newTestStore(t)
		clock := newTestClock()
		var healthy atomic.Bool
		st.behave = func(_ int, w http.ResponseWriter, _ *http.Request) bool {
			if healthy.Load() {
				return false
			}
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(strings.Repeat("z", 1000) + secretLine))
			return true
		}
		logs := &logBuffer{}
		s, _ := startSink(t, clock, Config{URL: "http://user:" + secretPass + "@" + st.addr, Log: logs.logger()})
		s.Push(Entry{Labels: map[string]string{"k": "v"}, Meta: map[string]string{"m": secretLine}, Line: secretLine})
		clock.waitTimers(t, 1)
		clock.Advance(time.Second)
		// Failures at 1 s, 32 s, 63 s and 94 s: lines at 1 s and 63 s only.
		for i := 1; i <= 4; i++ {
			st.waitRequests(i)
			clock.waitTimers(t, 1)
			if i < 4 {
				clock.Advance(31 * time.Second)
			}
		}
		healthy.Store(true)
		clock.Advance(31 * time.Second)
		flush(t, s)

		out := logs.String()
		if c := strings.Count(out, "log sink failing"); c != 1 {
			t.Fatalf("%d first-failure lines\n%s", c, out)
		}
		if c := strings.Count(out, "log sink still failing"); c != 1 {
			t.Fatalf("%d still-failing lines\n%s", c, out)
		}
		if c := strings.Count(out, "log sink recovered"); c != 1 {
			t.Fatalf("%d recovery lines\n%s", c, out)
		}
		if strings.Contains(out, secretLine) || strings.Contains(out, secretPass) {
			t.Fatalf("log leaks a secret:\n%s", out)
		}
		if n := strings.Count(out, "z"); n > 2*bodyExcerpt {
			t.Fatalf("response excerpt too long: %d", n)
		}
		if !strings.Contains(out, "status=503") || !strings.Contains(out, "failed_attempts=") {
			t.Fatalf("log lacks status or counts:\n%s", out)
		}
	})
	t.Run("refused", func(t *testing.T) {
		st := newTestStore(t)
		st.stop()
		clock := newTestClock()
		logs := &logBuffer{}
		s, _ := startSink(t, clock, Config{URL: "http://user:" + secretPass + "@" + st.addr, Log: logs.logger()})
		s.Push(Entry{Line: secretLine})
		clock.waitTimers(t, 1)
		clock.Advance(time.Second)
		clock.waitTimers(t, 1)
		for !strings.Contains(logs.String(), "failing") {
			time.Sleep(time.Millisecond)
		}
		if out := logs.String(); strings.Contains(out, secretLine) || strings.Contains(out, secretPass) || strings.Contains(out, "/loki/") {
			t.Fatalf("log leaks:\n%s", out)
		}
	})
	t.Run("rejected", func(t *testing.T) {
		st := newTestStore(t)
		clock := newTestClock()
		st.refuseLine = func(string) bool { return true }
		logs := &logBuffer{}
		s, _ := startSink(t, clock, Config{URL: "http://user:" + secretPass + "@" + st.addr, Log: logs.logger()})
		s.Push(Entry{Line: secretLine})
		flush(t, s)
		out := logs.String()
		if !strings.Contains(out, "rejected") || strings.Contains(out, secretLine) || strings.Contains(out, secretPass) {
			t.Fatalf("log:\n%s", out)
		}
	})
}

// TestStoreDedup shows why output entries carry command_id, stream and offset:
// the store counts equal rows once, so without them equal lines collapse.
func TestStoreDedup(t *testing.T) {
	st := newTestStore(t)
	clock := newTestClock()
	s, _ := startSink(t, clock, Config{URL: st.url()})
	at := time.Unix(1_800_000_000, 5000)

	same := make([]Entry, 100)
	for i := range same {
		same[i] = Entry{Time: at, Labels: map[string]string{"k": "v"}, Line: "same"}
	}
	s.Push(same...)
	flush(t, s)
	if _, rows, unique := st.stats(); rows != 100 || unique != 1 {
		t.Fatalf("plain equal entries: rows %d unique %d, want 100 and 1", rows, unique)
	}

	chunk := OutputChunk{Labels: map[string]string{"service_name": "bbraft"}, CommandID: "cmd_1", Stream: "stdout", Data: []byte(strings.Repeat("same\n", 100)), At: at}
	s.Push(OutputEntries(chunk)...)
	flush(t, s)
	if _, _, unique := st.stats(); unique != 1+100 {
		t.Fatalf("output entries: unique %d, want 101", unique)
	}
	s.Push(OutputEntries(chunk)...) // the same chunk again
	flush(t, s)
	if _, rows, unique := st.stats(); unique != 101 || rows != 300 {
		t.Fatalf("repeated chunk: rows %d unique %d, want 300 and 101", rows, unique)
	}
}

func TestConcurrentPush(t *testing.T) {
	st := newTestStore(t)
	s, err := New(Config{URL: st.url(), MaxQueueBytes: 64 << 10})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); _ = s.Run(ctx) }()
	defer func() { cancel(); <-done }()

	const workers, each = 8, 400
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			for i := range each {
				s.Push(testEntry(fmt.Sprintf("w%d-%d %s", w, i, strings.Repeat("c", 500))))
				_ = s.Stats()
			}
		})
	}
	wg.Wait()
	fctx, fcancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer fcancel()
	if err := s.Flush(fctx); err != nil {
		t.Fatal(err)
	}
	got := s.Stats()
	_, rows, unique := st.stats()
	if got.Sent+got.Dropped+got.Rejected != workers*each || uint64(rows) != got.Sent || rows != unique || got.QueuedEntries != 0 {
		t.Fatalf("stats %+v rows %d unique %d", got, rows, unique)
	}
}

// echoing answers every push with status and the start of the decoded request,
// as a store that quotes the line it refused would.
func echoing(status int) func(int, http.ResponseWriter, *http.Request) bool {
	return func(_ int, w http.ResponseWriter, r *http.Request) bool {
		body, _ := io.ReadAll(r.Body)
		raw := body
		if zr, err := gzip.NewReader(bytes.NewReader(body)); err == nil {
			raw, _ = io.ReadAll(io.LimitReader(zr, 1<<20))
		}
		w.WriteHeader(status)
		_, _ = w.Write(raw[:min(len(raw), 400)])
		return true
	}
}

// TestLogsNeverQuoteTheAnswerToData: the answer to a push of data (400, 413,
// 422, 429, 5xx) may quote the refused line, which can be command output. The
// log names the status and nothing else of it. A wrong-setup answer (401, 404)
// is quoted, because it says what is wrong.
func TestLogsNeverQuoteTheAnswerToData(t *testing.T) {
	const secret = "TOPSECRET-OUTPUT-LINE"
	for _, tt := range []struct {
		status int
		quoted bool
	}{
		{400, false}, {413, false}, {422, false}, {429, false}, {500, false}, {502, false}, {503, false},
		{401, true}, {404, true},
	} {
		t.Run(strconv.Itoa(tt.status), func(t *testing.T) {
			st := newTestStore(t)
			clock := newTestClock()
			st.behave = echoing(tt.status)
			logs := &logBuffer{}
			s, _ := startSink(t, clock, Config{URL: st.url(), Log: logs.logger()})
			s.Push(Entry{Labels: map[string]string{"k": "v"}, Line: secret})
			if tt.status == 400 || tt.status == 413 || tt.status == 422 {
				flush(t, s)
			} else {
				clock.waitTimers(t, 1)
				clock.Advance(time.Second)
				st.waitRequests(1)
				clock.waitTimers(t, 1)
			}
			out := logs.String()
			if !strings.Contains(out, "status="+strconv.Itoa(tt.status)) {
				t.Fatalf("log does not name the status:\n%s", out)
			}
			if got := strings.Contains(out, secret); got != tt.quoted {
				t.Fatalf("log quotes the answer = %v, want %v:\n%s", got, tt.quoted, out)
			}
		})
	}

	t.Run("a batch dropped after repeated refusals", func(t *testing.T) {
		st := newTestStore(t)
		clock := newTestClock()
		st.behave = echoing(http.StatusBadRequest)
		logs := &logBuffer{}
		s, _ := startSink(t, clock, Config{URL: st.url(), Log: logs.logger()})
		es := make([]Entry, 300)
		for i := range es {
			es[i] = testEntry(fmt.Sprintf("%s %d", secret, i))
		}
		s.Push(es...)
		flush(t, s)
		out := logs.String()
		if !strings.Contains(out, "refused a batch repeatedly") {
			t.Fatalf("budget not reached:\n%s", out)
		}
		if strings.Contains(out, secret) {
			t.Fatalf("log quotes the answer:\n%s", out)
		}
	})
}

// TestRejectedLogCounts: the line about dropped batches accounts for its
// entries, so the next rejection line does not count them again.
func TestRejectedLogCounts(t *testing.T) {
	st := newTestStore(t)
	clock := newTestClock()
	var refuseAll atomic.Bool
	refuseAll.Store(true)
	st.refuseLine = func(l string) bool { return refuseAll.Load() || l == "BAD" }
	logs := &logBuffer{}
	s, _ := startSink(t, clock, Config{URL: st.url(), Log: logs.logger()})
	es := make([]Entry, 300)
	for i := range es {
		es[i] = testEntry("x " + strconv.Itoa(i))
	}
	s.Push(es...)
	flush(t, s)
	refuseAll.Store(false)
	clock.Advance(2 * time.Minute)
	s.Push(testEntry("BAD"))
	flush(t, s)
	var last string
	for line := range strings.SplitSeq(logs.String(), "\n") {
		if strings.Contains(line, "log store rejected entries") {
			last = line
		}
	}
	if !strings.Contains(last, "since_last_log=1") {
		t.Fatalf("last rejection line = %q, want since_last_log=1", last)
	}
}

// bigLine builds a long string and drops every other reference to it.
func cutOf(n int) item {
	big := strings.Repeat("x", n)
	var lc labelCache
	return normalize(Entry{Labels: map[string]string{"k": "v"}, Line: big, Meta: map[string]string{"m": big[:5000]}}, time.Unix(1, 0), &lc)
}

// TestCutDoesNotKeepTheOriginal: a 50 MiB line cut to 200 KiB must cost
// 200 KiB, not 50 MiB.
func TestCutDoesNotKeepTheOriginal(t *testing.T) {
	var it item
	grown := heapGrowth(func() { it = cutOf(50 << 20) })
	runtime.KeepAlive(it)
	if len(it.line) != MaxLineBytes {
		t.Fatalf("line is %d bytes", len(it.line))
	}
	if grown > 4<<20 {
		t.Fatalf("a cut line keeps %d bytes of heap alive", grown)
	}
}

// heapGrowth returns the live heap that f leaves behind.
func heapGrowth(f func()) int64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	f()
	runtime.GC()
	runtime.ReadMemStats(&after)
	return int64(after.HeapAlloc) - int64(before.HeapAlloc)
}

func TestItemSize(t *testing.T) {
	if got := reflect.TypeFor[item]().Size(); got+48 > itemBytes {
		t.Fatalf("item is %d bytes but itemBytes is %d: update the constant", got, itemBytes)
	}
	if got := reflect.TypeFor[kv]().Size(); got != pairBytes {
		t.Fatalf("kv is %d bytes, pairBytes is %d", got, pairBytes)
	}
}

// TestQueueMemory: the heap held by a full queue of tiny entries stays within
// the bound plus a quarter, and an emptied queue gives its slice back.
func TestQueueMemory(t *testing.T) {
	const bound = 16 << 20
	s, err := New(Config{URL: "http://logs.example.test", MaxQueueBytes: bound})
	if err != nil {
		t.Fatal(err)
	}
	grown := heapGrowth(func() {
		for range 100_000 {
			s.Push(Entry{
				Labels: map[string]string{"service_name": "bbraft-server"},
				Meta:   map[string]string{"sandbox_id": "bx_abcdefgh", "kind": "event"},
				Line:   "0123456789",
			})
		}
	})
	st := s.Stats()
	if st.Dropped == 0 || st.QueuedBytes > bound {
		t.Fatalf("stats = %+v", st)
	}
	if grown > bound+bound/4 {
		t.Fatalf("heap grew by %d bytes for a bound of %d", grown, bound)
	}
	t.Logf("queued %d entries, %d accounted bytes, heap grew %d", st.QueuedEntries, st.QueuedBytes, grown)
}

// TestQueueReleased: an emptied queue gives its slice back.
func TestQueueReleased(t *testing.T) {
	s, err := New(Config{URL: "http://logs.example.test"})
	if err != nil {
		t.Fatal(err)
	}
	for range 5000 {
		s.Push(testEntry("x"))
	}
	for {
		if _, ok := s.takeNow(); !ok {
			break
		}
	}
	s.mu.Lock()
	c := s.q.slots()
	s.mu.Unlock()
	if c > 2*blockItems {
		t.Fatalf("an empty queue keeps room for %d entries", c)
	}
}
