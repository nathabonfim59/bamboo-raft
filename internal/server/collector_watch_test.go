package server

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
)

// fakeGaps is a collectorGapSource the test steers.
type fakeGaps struct {
	mu    sync.Mutex
	nodes []string
	err   error
	calls int
	// olderThan and freshWithin are what the last call asked.
	olderThan, freshWithin time.Duration
}

func (f *fakeGaps) set(err error, nodes ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nodes, f.err = nodes, err
}

func (f *fakeGaps) CollectorGaps(_ context.Context, olderThan, freshWithin time.Duration) ([]db.CollectorGap, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.olderThan, f.freshWithin = olderThan, freshWithin
	if f.err != nil {
		return nil, f.err
	}
	var out []db.CollectorGap
	for _, id := range f.nodes {
		out = append(out, db.CollectorGap{NodeID: id, Since: time.Unix(1_700_000_000, 0)})
	}
	return out, nil
}

// watchHarness drives a collectorWatch on a clock of its own.
type watchHarness struct {
	t     *testing.T
	src   *fakeGaps
	watch *collectorWatch
	logs  *lockedBuffer
	now   time.Time
}

func newWatchHarness(t *testing.T) *watchHarness {
	t.Helper()
	h := &watchHarness{t: t, src: &fakeGaps{}, logs: &lockedBuffer{}, now: time.Unix(1_800_000_000, 0)}
	h.watch = newCollectorWatch(h.src, slog.New(slog.NewTextHandler(h.logs, nil)), CollectorWarningTiming{})
	h.watch.now = func() time.Time { return h.now }
	return h
}

// check advances the clock by d and runs one check.
func (h *watchHarness) check(d time.Duration) (int, bool) {
	h.t.Helper()
	h.now = h.now.Add(d)
	return h.watch.check(h.t.Context())
}

func (h *watchHarness) lines(substr string) int {
	return strings.Count(h.logs.String(), substr)
}

// TestCollectorWatchNoLogsRole is an install whose logs role is missing: the
// node stays in the gap list at every check, and after five minutes of
// checks one line names it and the count is one.
func TestCollectorWatchNoLogsRole(t *testing.T) {
	h := newWatchHarness(t)
	h.src.set(nil, "node-a")
	for i := range 5 { // 0 to 4 minutes
		d := time.Minute
		if i == 0 {
			d = 0
		}
		if n, ok := h.check(d); n != 0 || !ok {
			t.Fatalf("check at %d min = %d, %v, want 0 before five minutes", i, n, ok)
		}
	}
	if h.lines("no collector follows") != 0 {
		t.Fatalf("a line before five minutes:\n%s", h.logs)
	}
	if n, _ := h.check(time.Minute); n != 1 {
		t.Fatalf("count after five minutes = %d, want 1", n)
	}
	if got := h.lines("no collector follows"); got != 1 || h.lines("node_id=node-a") != 1 {
		t.Fatalf("lines after five minutes: %d\n%s", got, h.logs)
	}
	if h.src.olderThan != collectorGapAge || h.src.freshWithin != scheduler.DefaultFreshWithin {
		t.Errorf("asked for %s / %s, want %s / %s", h.src.olderThan, h.src.freshWithin, collectorGapAge, scheduler.DefaultFreshWithin)
	}
}

// TestCollectorWatchRepeatsHourly: while it holds, the line comes back at most
// once an hour.
func TestCollectorWatchRepeatsHourly(t *testing.T) {
	h := newWatchHarness(t)
	h.src.set(nil, "node-a")
	h.check(0)
	h.check(5 * time.Minute) // the first line
	for range 58 {           // up to 63 minutes
		h.check(time.Minute)
	}
	if got := h.lines("no collector follows"); got != 1 {
		t.Fatalf("%d lines within the hour, want 1:\n%s", got, h.logs)
	}
	h.check(2 * time.Minute) // 65 minutes: the hour since the first line is over
	if got := h.lines("no collector follows"); got != 2 {
		t.Fatalf("%d lines after the hour, want 2:\n%s", got, h.logs)
	}
}

// TestCollectorWatchClears: when a collector follows the node again, one line
// says so and the count drops, and a node that never got a warning has no
// such line.
func TestCollectorWatchClears(t *testing.T) {
	h := newWatchHarness(t)
	h.src.set(nil, "node-a")
	h.check(0)
	h.check(5 * time.Minute)
	h.src.set(nil)
	if n, _ := h.check(time.Minute); n != 0 {
		t.Fatalf("count after the lease came back = %d, want 0", n)
	}
	if h.lines("follows the node again") != 1 {
		t.Fatalf("want one line when it clears:\n%s", h.logs)
	}
	h.check(time.Minute)
	if h.lines("follows the node again") != 1 {
		t.Fatalf("the clearing line was repeated:\n%s", h.logs)
	}
	// It may come back later, and then it counts from zero again.
	h.src.set(nil, "node-a")
	if n, _ := h.check(time.Minute); n != 0 {
		t.Fatalf("count when the gap returns = %d, want 0 (five minutes first)", n)
	}
}

// TestCollectorWatchReconnectingNodeIsFine: a node that was away for an hour
// reconnects with an old lease; the gap list has it for a check or two until a
// collector takes it, and nothing is reported.
func TestCollectorWatchReconnectingNodeIsFine(t *testing.T) {
	h := newWatchHarness(t)
	h.src.set(nil, "node-a")
	h.check(0)
	h.check(time.Minute)
	h.src.set(nil) // the collector acquired the lease
	for range 10 {
		if n, _ := h.check(time.Minute); n != 0 {
			t.Fatalf("count = %d, want 0", n)
		}
	}
	if h.lines("node_id") != 0 {
		t.Fatalf("a reconnecting node was logged:\n%s", h.logs)
	}
}

// TestCollectorWatchStoreFailure: a database that is away is no news. The count
// stays, the condition is not reset and the failure is logged at most hourly,
// without the text of the error.
func TestCollectorWatchStoreFailure(t *testing.T) {
	h := newWatchHarness(t)
	h.src.set(nil, "node-a")
	h.check(0)
	h.check(5 * time.Minute)
	h.src.set(errors.New(`dial tcp: token=PLANTED-LEAK-MARKER refused`))
	for range 3 {
		n, ok := h.check(time.Minute)
		if n != 1 || ok {
			t.Fatalf("during the failure = %d, %v, want the old count 1 and not ok", n, ok)
		}
	}
	if got := h.lines("check failed"); got != 1 {
		t.Fatalf("%d failure lines, want 1:\n%s", got, h.logs)
	}
	if strings.Contains(h.logs.String(), "PLANTED-LEAK-MARKER") {
		t.Fatalf("the error text reached the log:\n%s", h.logs)
	}
	h.src.set(nil, "node-a")
	if n, ok := h.check(time.Minute); n != 1 || !ok {
		t.Fatalf("after the store came back = %d, %v, want 1", n, ok)
	}
	if h.lines("follows the node again") != 0 {
		t.Fatalf("a failed check was taken for a clear:\n%s", h.logs)
	}
}

func getHealth(t *testing.T, handler http.HandlerFunc) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	handler(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, HealthPath, nil))
	return rec
}

// TestHealthWithWarning: 200 and the old body without a warning; with one, a
// fixed text and a count and nothing of the node.
func TestHealthWithWarning(t *testing.T) {
	var c collectorWarning
	handler := healthWithWarning(&c)
	rec := getHealth(t, handler)
	if rec.Code != http.StatusOK || rec.Body.String() != "ok\n" {
		t.Fatalf("no warning: %d %q", rec.Code, rec.Body)
	}
	c.count.Store(2)
	rec = getHealth(t, handler)
	body := rec.Body.String()
	if rec.Code != http.StatusOK || !strings.HasPrefix(body, "ok\n") || !strings.Contains(body, "warning:") || !strings.Contains(body, "2 node(s)") {
		t.Fatalf("with warning: %d %q", rec.Code, body)
	}
	if rec.Header().Get("Cache-Control") != "no-store" {
		t.Errorf("Cache-Control = %q", rec.Header().Get("Cache-Control"))
	}
}

// TestCollectorWarningRefresh: the api role's value follows the store, never
// carries a node id, and does not change while the store fails; the handler
// never calls the store.
func TestCollectorWarningRefresh(t *testing.T) {
	src := &fakeGaps{}
	src.set(nil, "node-secret-id")
	w := newCollectorWatch(src, nil, CollectorWarningTiming{})
	w.hold = 0
	var c collectorWarning
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { c.run(ctx, w, 5*time.Millisecond); close(done) }()
	defer func() { cancel(); <-done }()

	waitFor := func(what string, ok func() bool) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for !ok() {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s", what)
			}
			time.Sleep(time.Millisecond)
		}
	}
	waitFor("the warning", func() bool { return c.count.Load() == 1 })

	handler := healthWithWarning(&c)
	src.mu.Lock()
	before := src.calls
	src.mu.Unlock()
	for range 50 {
		rec := getHealth(t, handler)
		if strings.Contains(rec.Body.String(), "node-secret-id") {
			t.Fatalf("a node id in /healthz: %q", rec.Body)
		}
	}
	// The requests did not add calls beyond what the refresher itself made in
	// the meantime: a request-driven query would add about 50 at once.
	src.mu.Lock()
	after := src.calls
	src.mu.Unlock()
	if after-before > 40 {
		t.Fatalf("%d store calls during 50 requests: /healthz queries", after-before)
	}

	src.set(errors.New("database away"))
	time.Sleep(50 * time.Millisecond)
	if got := c.count.Load(); got != 1 {
		t.Fatalf("count while the store fails = %d, want it unchanged at 1", got)
	}
	rec := getHealth(t, handler)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "1 node(s)") {
		t.Fatalf("while the store fails: %d %q", rec.Code, rec.Body)
	}
	src.set(nil)
	waitFor("the warning to clear", func() bool { return c.count.Load() == 0 })
}

// blockedGaps never answers until its context ends.
type blockedGaps struct{ calls atomic.Int32 }

func (b *blockedGaps) CollectorGaps(ctx context.Context, _, _ time.Duration) ([]db.CollectorGap, error) {
	b.calls.Add(1)
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestHealthDoesNotWaitForTheStore: a store that hangs delays neither the
// answer nor its status.
func TestHealthDoesNotWaitForTheStore(t *testing.T) {
	src := &blockedGaps{}
	var c collectorWarning
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { c.run(ctx, newCollectorWatch(src, nil, CollectorWarningTiming{}), time.Hour); close(done) }()
	defer func() { cancel(); <-done }()

	handler := healthWithWarning(&c)
	start := time.Now()
	for range 20 {
		rec := getHealth(t, handler)
		if rec.Code != http.StatusOK || rec.Body.String() != "ok\n" {
			t.Fatalf("answer = %d %q", rec.Code, rec.Body)
		}
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("20 answers took %s with a hanging store", d)
	}
}
