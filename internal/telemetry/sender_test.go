package telemetry

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

type senderRig struct {
	clock  *clock
	store  *fakeStore
	poster *fakePoster
	logs   *bytes.Buffer
	sender Sender
}

func newSenderRig(t *testing.T, limits Limits) *senderRig {
	t.Helper()
	clk := newClock()
	logs := &bytes.Buffer{}
	r := &senderRig{clock: clk, store: newFakeStore(clk.Now), poster: &fakePoster{}, logs: logs}
	r.sender = Sender{
		Store: r.store, Poster: r.poster, Log: slog.New(slog.NewTextHandler(&syncWriter{w: logs}, nil)),
		Limits: limits, Now: clk.Now, LeaseOwner: "test-sender",
	}
	return r
}

// syncWriter makes a buffer safe for the logger of concurrent claims.
type syncWriter struct {
	mu sync.Mutex
	w  *bytes.Buffer
}

func (s *syncWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Write(p)
}

func (r *senderRig) once(t *testing.T) int {
	t.Helper()
	n, err := r.sender.RunOnce(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// TestSenderRetriesThenDelivers: the receiver answers 503 twice and then 200. Nothing
// is sent while the wait of the first failure runs; the waits are 5 s and 15 s; the
// events are delivered once and are gone; the try count rose with each failed batch; the
// failure counter starts over.
func TestSenderRetriesThenDelivers(t *testing.T) {
	r := newSenderRig(t, Limits{})
	r.store.addEvents(3)
	r.poster.script = []Result{{Class: ClassServer, Status: 503}, {Class: ClassServer, Status: 503}, {Class: ClassOK, Status: 200}}

	if r.once(t) != 1 || r.poster.count(PathLogs) != 1 {
		t.Fatal("the first round did not send")
	}
	if len(r.store.events) != 3 || r.store.events[0].attempt != 1 || r.store.eventsFailures != 1 {
		t.Fatalf("after the first 503: %d events, attempt %d, failures %d", len(r.store.events), r.store.events[0].attempt, r.store.eventsFailures)
	}
	if got := r.store.eventsNext.Sub(r.clock.Now()); got != 5*time.Second {
		t.Fatalf("first wait %v, want 5s", got)
	}
	r.clock.Advance(4 * time.Second)
	if r.once(t) != 0 || r.poster.count(PathLogs) != 1 {
		t.Fatal("a request was made before the wait was over")
	}
	r.clock.Advance(time.Second)
	r.once(t)
	if got := r.store.eventsNext.Sub(r.clock.Now()); got != 15*time.Second || r.store.events[0].attempt != 2 {
		t.Fatalf("second wait %v (want 15s), attempt %d", got, r.store.events[0].attempt)
	}
	if e := r.store.lastErr; e == nil || e.Kind != db.TelemetryEvents || e.Status == nil || *e.Status != 503 ||
		e.Message != "the receiver is not able to take requests now" {
		t.Fatalf("last error %+v", e)
	}
	r.clock.Advance(15 * time.Second)
	r.once(t)
	if len(r.store.events) != 0 || r.store.eventsFailures != 0 || r.store.dropped != 0 || r.store.lastErr != nil {
		t.Fatalf("after the 200: %d events, failures %d, dropped %d, last error %+v",
			len(r.store.events), r.store.eventsFailures, r.store.dropped, r.store.lastErr)
	}
	if r.poster.count(PathLogs) != 3 {
		t.Fatalf("%d requests, want 3", r.poster.count(PathLogs))
	}
	// Each request carried the three records.
	for i, req := range r.poster.requests {
		if strings.Count(string(req.body), `"timeUnixNano"`) != 3 {
			t.Errorf("request %d: %s", i, req.body)
		}
	}
}

// TestSenderRetryAfter: the wait is the receiver's Retry-After when it is longer than the
// backoff, never longer than the cap, and the backoff when it is shorter.
func TestSenderRetryAfter(t *testing.T) {
	for _, tt := range []struct {
		after time.Duration
		want  time.Duration
	}{
		{0, 5 * time.Second},
		{2 * time.Second, 5 * time.Second},
		{7 * time.Second, 7 * time.Second},
		{3 * time.Hour, RetryCap}, // Result.RetryAfter is capped by Post; the sender caps again
	} {
		r := newSenderRig(t, Limits{})
		r.store.addEvents(1)
		r.poster.script = []Result{{Class: ClassRateLimited, Status: 429, RetryAfter: tt.after}}
		r.once(t)
		if got := r.store.eventsNext.Sub(r.clock.Now()); got != tt.want {
			t.Errorf("Retry-After %v: wait %v, want %v", tt.after, got, tt.want)
		}
	}
}

// TestSenderDropsWhatWillNotChange: a refusal of the credentials or of the request is not
// retried: the events are removed and counted, the receiver is asked once, and the last
// error says why with the status.
func TestSenderDropsWhatWillNotChange(t *testing.T) {
	for _, tt := range []struct {
		res  Result
		text string
	}{
		{Result{Class: ClassAuth, Status: 401}, "the receiver refused the credentials"},
		{Result{Class: ClassAuth, Status: 403}, "the receiver refused the credentials"},
		{Result{Class: ClassClient, Status: 400}, "the receiver refused the request"},
		{Result{Class: ClassClient, Status: 413}, "the receiver refused the request"},
		{Result{Class: ClassServerError, Status: 500}, "the receiver failed to process the request"},
		{Result{Class: ClassRedirect, Status: 302}, "the receiver answered with a redirect"},
		{Result{Class: ClassTLS}, "the TLS handshake with the receiver failed"},
		{Result{Class: ClassAddress}, "the receiver's address is not allowed"},
	} {
		r := newSenderRig(t, Limits{})
		r.store.addEvents(4)
		r.poster.script = []Result{tt.res}
		r.once(t)
		if len(r.store.events) != 0 || r.store.dropped != 4 || r.poster.count(PathLogs) != 1 {
			t.Errorf("%v: %d events left, %d dropped, %d requests", tt.res.Class, len(r.store.events), r.store.dropped, r.poster.count(PathLogs))
		}
		e := r.store.lastErr
		if e == nil || e.Message != tt.text || (tt.res.Status == 0) != (e.Status == nil) || (e.Status != nil && *e.Status != tt.res.Status) {
			t.Errorf("%v: last error %+v", tt.res.Class, e)
		}
	}
}

// TestSenderEightTries: a receiver that never takes anything gets each event in 8 batches and
// then they are dropped and counted, the 8th failure included.
func TestSenderEightTries(t *testing.T) {
	r := newSenderRig(t, Limits{})
	r.store.addEvents(2)
	r.poster.script = []Result{{Class: ClassServer, Status: 503}}
	for i := range MaxAttempts {
		if len(r.store.events) != 2 {
			t.Fatalf("before try %d: %d events", i+1, len(r.store.events))
		}
		r.once(t)
		r.clock.Advance(RetryCap)
	}
	if len(r.store.events) != 0 || r.store.dropped != 2 || r.poster.count(PathLogs) != MaxAttempts {
		t.Fatalf("%d events, %d dropped, %d requests", len(r.store.events), r.store.dropped, r.poster.count(PathLogs))
	}
	r.once(t)
	if r.poster.count(PathLogs) != MaxAttempts {
		t.Fatal("a request was made with nothing queued")
	}
}

// TestSenderOneDay: an event older than a day is dropped without being sent.
func TestSenderOneDay(t *testing.T) {
	r := newSenderRig(t, Limits{})
	r.store.addEvents(1)
	r.clock.Advance(MaxEventAge + time.Second)
	r.once(t)
	if r.poster.count(PathLogs) != 0 || r.store.dropped != 1 || len(r.store.events) != 0 {
		t.Fatalf("%d requests, %d dropped", r.poster.count(PathLogs), r.store.dropped)
	}
}

// TestSenderRejectedRecords: a receiver that takes the request and says that N records
// were rejected has them removed (not retried), and the last error says how many, as a
// number and in the fixed text.
func TestSenderRejectedRecords(t *testing.T) {
	r := newSenderRig(t, Limits{})
	r.store.addEvents(5)
	r.poster.script = []Result{{Class: ClassRejected, Status: 200, Rejected: 2}}
	r.once(t)
	if len(r.store.events) != 0 || r.store.dropped != 0 {
		t.Fatalf("%d left, %d dropped", len(r.store.events), r.store.dropped)
	}
	if e := r.store.lastErr; e == nil || e.Message != "the receiver rejected 2 records" || e.Status != nil {
		t.Fatalf("last error %+v", e)
	}
}

// TestSenderUnreadableHeaders: headers that do not open mean nothing is sent, not even without
// them; the destination says so with a fixed text and waits, so that it is not claimed again
// at once.
func TestSenderUnreadableHeaders(t *testing.T) {
	r := newSenderRig(t, Limits{})
	r.store.unreadable = true
	r.store.metricsDue = r.clock.Now()
	r.store.addEvents(2)
	r.once(t)
	if len(r.poster.requests) != 0 {
		t.Fatalf("%d requests were made without headers", len(r.poster.requests))
	}
	if e := r.store.lastErr; e == nil || e.Message != "the headers cannot be read; enter them again" {
		t.Fatalf("last error %+v", e)
	}
	if r.store.eventsNext.Sub(r.clock.Now()) < time.Minute || r.store.metricsDue.Sub(r.clock.Now()) < time.Minute {
		t.Fatal("the destination is due again at once")
	}
	if r.once(t) != 0 {
		t.Fatal("claimed again at once")
	}
}

// TestSenderLostLease: when the lease is not the sender's any more (it expired, or the destination
// was replaced) the result writes nothing: the events stay with their count of tries.
func TestSenderLostLease(t *testing.T) {
	r := newSenderRig(t, Limits{})
	r.store.addEvents(2)
	r.poster.script = []Result{{Class: ClassOK, Status: 200}}
	r.poster.onPost = func(string, int) {
		r.store.mu.Lock()
		r.store.lease = "someone else"
		r.store.mu.Unlock()
	}
	r.once(t)
	if len(r.store.events) != 2 || r.store.events[0].attempt != 0 || r.store.eventsFailures != 0 {
		t.Fatalf("a lost lease wrote: %d events, attempt %d", len(r.store.events), r.store.events[0].attempt)
	}
}

// TestSenderShutdownKeepsTheEvents: a context that ends during the request leaves the events
// queued and writes no failure.
func TestSenderShutdownKeepsTheEvents(t *testing.T) {
	r := newSenderRig(t, Limits{})
	r.store.addEvents(2)
	r.poster.delay = time.Minute
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(50*time.Millisecond, cancel)
	if _, err := r.sender.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if len(r.store.events) != 2 || r.store.events[0].attempt != 0 || r.store.lastErr != nil || r.store.eventsFailures != 0 {
		t.Fatalf("%d events, attempt %d, last error %+v", len(r.store.events), r.store.events[0].attempt, r.store.lastErr)
	}
	if r.store.lease != "" {
		t.Fatal("the lease was not given back after the shutdown")
	}
}

// TestSenderBigRecords: a batch over the size of a request is cut in half until it fits.
func TestSenderBigRecords(t *testing.T) {
	r := newSenderRig(t, Limits{})
	for i := range 3 {
		r.store.events = append(r.store.events, &fakeEvent{
			id: int64(i + 1), created: r.clock.Now(),
			record: []byte(`{"timeUnixNano":"1","x":"` + strings.Repeat("a", 400<<10) + `"}`),
		})
	}
	r.once(t)
	if r.poster.count(PathLogs) != 1 || len(r.poster.requests[0].body) > MaxBody {
		t.Fatalf("%d requests, body %d", r.poster.count(PathLogs), len(r.poster.requests[0].body))
	}
	if len(r.store.events) != 2 {
		t.Fatalf("%d events left, want the two that did not fit in the first half", len(r.store.events))
	}
}

func manySandboxes(n int, now time.Time) db.TelemetrySnapshot {
	snap := db.TelemetrySnapshot{States: map[string]int{"ready": n}}
	for i := range n {
		snap.Sandboxes = append(snap.Sandboxes, sandbox(i, now))
	}
	return snap
}

// TestSenderMetrics: a tick reads the gauges of the last ten minutes, posts them to /v1/metrics, and on
// success the next one is due in a minute and the export time is set.
func TestSenderMetrics(t *testing.T) {
	r := newSenderRig(t, Limits{})
	r.store.metricsDue = r.clock.Now()
	r.store.eventsNext = r.clock.Now().Add(time.Hour)
	r.store.snapshot = manySandboxes(3, r.clock.Now())
	r.once(t)
	if r.poster.count(PathMetrics) != 1 || r.poster.count(PathLogs) != 0 {
		t.Fatalf("%d metrics and %d logs requests", r.poster.count(PathMetrics), r.poster.count(PathLogs))
	}
	if got := r.clock.Now().Sub(r.store.notBefore); got != MetricsMaxAge {
		t.Fatalf("samples read from %v ago, want %v", got, MetricsMaxAge)
	}
	if got := r.store.metricsDue.Sub(r.clock.Now()); got != time.Minute || !r.store.lastExport.Equal(r.clock.Now()) {
		t.Fatalf("next in %v, last export %v", got, r.store.lastExport)
	}
}

// TestSenderMetricsFailure: a failed export is not queued and not repeated: the next one is due
// after 1, 2, 4 and then 5 minutes at most; a Retry-After longer than that is honored up to 10
// minutes; the first request that fails ends the export; a success starts over.
func TestSenderMetricsFailure(t *testing.T) {
	r := newSenderRig(t, Limits{})
	r.store.metricsDue = r.clock.Now()
	r.store.eventsNext = r.clock.Now().Add(100 * time.Hour)
	r.store.snapshot = manySandboxes(MetricsPerRequest*3, r.clock.Now()) // three bodies
	r.poster.script = []Result{{Class: ClassOK, Status: 200}, {Class: ClassServer, Status: 503}}
	r.once(t)
	if r.poster.count(PathMetrics) != 2 {
		t.Fatalf("%d requests, want the second to be the last", r.poster.count(PathMetrics))
	}
	if got := r.store.metricsDue.Sub(r.clock.Now()); got != time.Minute || r.store.metricsFailures != 1 {
		t.Fatalf("next in %v after %d failures", got, r.store.metricsFailures)
	}
	if !r.store.lastExport.IsZero() {
		t.Fatal("a failed export set the export time")
	}
	r.poster.script = []Result{{Class: ClassServer, Status: 503}}
	for i, want := range []time.Duration{2 * time.Minute, 4 * time.Minute, 5 * time.Minute, 5 * time.Minute} {
		r.clock.Advance(10 * time.Minute)
		r.once(t)
		if got := r.store.metricsDue.Sub(r.clock.Now()); got != want {
			t.Errorf("failure %d: next in %v, want %v", i+2, got, want)
		}
	}
	r.poster.script = []Result{{Class: ClassRateLimited, Status: 429, RetryAfter: 8 * time.Minute}}
	r.clock.Advance(10 * time.Minute)
	r.once(t)
	if got := r.store.metricsDue.Sub(r.clock.Now()); got != 8*time.Minute {
		t.Errorf("Retry-After of 8 minutes: next in %v", got)
	}
	r.poster.script = []Result{{Class: ClassOK, Status: 200}}
	r.clock.Advance(10 * time.Minute)
	r.once(t)
	if r.store.metricsFailures != 0 || r.store.lastErr != nil || r.store.metricsDue.Sub(r.clock.Now()) != time.Minute {
		t.Fatalf("after a success: failures %d, last error %+v", r.store.metricsFailures, r.store.lastErr)
	}
}

// TestSenderOneDeadlinePerClaim: everything a claim sends is under one deadline shorter than the lease:
// with a receiver that takes 150 ms a request and a deadline of 500 ms, a claim that has five bodies
// makes only the requests that fit, sends none after the deadline, and no second sender starts while
// the first one still sends.
func TestSenderOneDeadlinePerClaim(t *testing.T) {
	lim := Limits{ClaimDeadline: 500 * time.Millisecond, Lease: 1500 * time.Millisecond, RequestTimeout: 200 * time.Millisecond}
	r := newSenderRig(t, lim)
	real := time.Now
	r.store.now = real
	r.sender.Now = real
	r.store.eventsNext = real().Add(time.Hour)
	r.store.metricsDue = real()
	r.store.snapshot = manySandboxes(MetricsPerRequest*5, real())
	r.poster.delay = 150 * time.Millisecond

	started := time.Now()
	var wg sync.WaitGroup
	var second int
	wg.Go(func() { r.once(t) })
	time.Sleep(100 * time.Millisecond) // the first claim is sending
	second, err := r.sender.RunOnce(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if second != 0 {
		t.Fatal("a second sender claimed the destination while the first one was sending")
	}
	wg.Wait()
	deadline := started.Add(lim.ClaimDeadline)
	n := r.poster.count(PathMetrics)
	if n < 1 || n > 4 {
		t.Fatalf("%d requests in a claim of 500 ms with 150 ms requests and five bodies", n)
	}
	for i, req := range r.poster.requests {
		if req.at.After(deadline) {
			t.Errorf("request %d started %v after the deadline", i, req.at.Sub(deadline))
		}
	}
	if r.store.lastErr == nil || r.store.lastErr.Message != "the receiver did not answer in time" {
		t.Fatalf("last error %+v: the cut export is a timeout", r.store.lastErr)
	}
	if r.store.lease != "" {
		t.Fatal("the lease was not given back")
	}
}

// TestSenderLogsStateChanges: a receiver that goes bad is logged once, and again when it recovers; the
// lines hold the account, the class and the status and nothing else of the answer.
func TestSenderLogsStateChanges(t *testing.T) {
	r := newSenderRig(t, Limits{})
	r.store.addEvents(1)
	r.poster.script = []Result{{Class: ClassServer, Status: 503}, {Class: ClassServer, Status: 503}, {Class: ClassOK, Status: 200}}
	ctx, cancel := context.WithCancel(t.Context())
	wake := make(chan struct{}, 1)
	r.sender.Wake = wake
	done := make(chan struct{})
	go func() { defer close(done); _ = r.sender.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	for i := range 3 {
		waitFor(t, func() bool { return r.poster.count(PathLogs) > i })
		time.Sleep(20 * time.Millisecond) // the result is written
		r.clock.Advance(RetryCap)
		wake <- struct{}{}
	}
	waitFor(t, func() bool { r.store.mu.Lock(); defer r.store.mu.Unlock(); return len(r.store.events) == 0 })
	time.Sleep(50 * time.Millisecond)
	logs := r.logs.String()
	if strings.Count(logs, "telemetry export failing") != 1 || strings.Count(logs, "works again") != 1 {
		t.Fatalf("logs:\n%s", logs)
	}
	if strings.Contains(logs, "otlp.example.com") {
		t.Fatalf("the log has the endpoint:\n%s", logs)
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestSenderKeepsNothingOfTheReceiver: a real exporter against a receiver that writes a planted
// text into the body and into the headers of every answer. Whatever the answer, the last error that
// is stored, and every log line, holds none of it, nor the receiver's address, nor a header value
// of the account.
func TestSenderKeepsNothingOfTheReceiver(t *testing.T) {
	const secret = "PLANTED-HEADER-VALUE-91c"
	var status atomicInt
	srv, exp := tlsReceiver(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Echo", r.Header.Get("X-Api-Key")+plant)
		w.Header().Set("Www-Authenticate", plant)
		w.WriteHeader(status.get())
		body := plant + " " + r.Header.Get("X-Api-Key")
		if status.get() == 200 {
			body = `{"partialSuccess":{"rejectedLogRecords":"2","errorMessage":"` + body + `"}}`
		}
		_, _ = w.Write([]byte(body))
	})
	for _, code := range []int{200, 400, 401, 403, 404, 413, 429, 500, 502, 503, 504, 301} {
		status.set(code)
		clk := newClock()
		store := newFakeStore(clk.Now)
		store.endpoint = srv.URL
		store.headers = auth("x-api-key", secret)
		store.addEvents(2)
		logs := &bytes.Buffer{}
		s := Sender{Store: store, Poster: exp, Log: slog.New(slog.NewTextHandler(logs, nil)), Now: clk.Now, LeaseOwner: "t"}
		if _, err := s.RunOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
		shown := logs.String()
		if e := store.lastErr; e != nil {
			shown += e.Message
		}
		for _, bad := range []string{plant, secret, srv.URL, strings.TrimPrefix(srv.URL, "https://")} {
			if strings.Contains(shown, bad) {
				t.Errorf("status %d: %q is in what was kept:\n%s", code, bad, shown)
			}
		}
		if code != 200 && store.lastErr == nil {
			t.Errorf("status %d: no last error", code)
		}
	}
}

type atomicInt struct {
	mu sync.Mutex
	n  int
}

func (a *atomicInt) get() int  { a.mu.Lock(); defer a.mu.Unlock(); return a.n }
func (a *atomicInt) set(n int) { a.mu.Lock(); defer a.mu.Unlock(); a.n = n }
