package telemetry

import (
	"context"
	"errors"
	"sync"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// fakeStore keeps one destination in memory with the semantics of the SQL in
// internal/db/telemetry.go (the PostgreSQL tests hold the real one to them): a lease
// that one sender holds, events that are due when their time has come, and results
// that are fenced by the lease.
type fakeStore struct {
	mu  sync.Mutex
	now func() time.Time

	owner      uuid.UUID
	generation int64
	endpoint   string
	headers    db.TelemetryAuth
	unreadable bool

	lease        string
	leaseExpires time.Time

	events          []*fakeEvent
	eventsNext      time.Time
	eventsFailures  int
	metricsDue      time.Time
	metricsFailures int
	dropped         int
	lastExport      time.Time
	lastErr         *db.TelemetryError

	snapshot      db.TelemetrySnapshot
	notBefore     time.Time
	metricsReads  int
	loseLeaseNext bool
}

type fakeEvent struct {
	id      int64
	record  []byte
	attempt int
	created time.Time
}

func newFakeStore(now func() time.Time) *fakeStore {
	return &fakeStore{
		now: now, owner: uuid.NewV7(), generation: 1, endpoint: "https://otlp.example.com",
		eventsNext: now(), metricsDue: now().Add(time.Hour),
	}
}

func (f *fakeStore) addEvents(n int) {
	for i := range n {
		f.events = append(f.events, &fakeEvent{id: int64(len(f.events) + 1), record: []byte(`{"timeUnixNano":"1","n":` + string(rune('0'+i%10)) + `}`), created: f.now()})
	}
}

func (f *fakeStore) ClaimTelemetry(_ context.Context, lease string, _ int, leaseFor time.Duration) ([]db.TelemetryClaim, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.now()
	if f.lease != "" && f.leaseExpires.After(now) {
		return nil, nil
	}
	eventsDue := len(f.events) > 0 && !f.eventsNext.After(now)
	metricsDue := !f.metricsDue.After(now)
	if !eventsDue && !metricsDue {
		return nil, nil
	}
	f.lease, f.leaseExpires = lease, now.Add(leaseFor)
	return []db.TelemetryClaim{{
		Owner: f.owner, Endpoint: f.endpoint, Generation: f.generation, Headers: f.headers, Unreadable: f.unreadable,
		MetricsDue: metricsDue, EventsDue: eventsDue, MetricsFailures: f.metricsFailures, EventsFailures: f.eventsFailures,
		Lease: lease,
	}}, nil
}

func (f *fakeStore) fence(c db.TelemetryClaim) error {
	if f.loseLeaseNext {
		f.lease = "someone else"
	}
	if c.Generation != f.generation || c.Lease != f.lease {
		return db.ErrTelemetryLeaseLost
	}
	return nil
}

func (f *fakeStore) prune(lim db.TelemetryQueueLimits) {
	kept := f.events[:0]
	for _, e := range f.events {
		if e.attempt >= lim.MaxAttempts || f.now().Sub(e.created) > lim.MaxAge {
			f.dropped++
			continue
		}
		kept = append(kept, e)
	}
	f.events = kept
}

func (f *fakeStore) LoadTelemetryEvents(_ context.Context, c db.TelemetryClaim, limit int, lim db.TelemetryQueueLimits) ([]db.TelemetryEvent, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.fence(c); err != nil {
		return nil, err
	}
	f.prune(lim)
	var out []db.TelemetryEvent
	for _, e := range f.events[:min(limit, len(f.events))] {
		out = append(out, db.TelemetryEvent{ID: e.id, Record: e.record, Attempt: e.attempt})
	}
	return out, nil
}

func (f *fakeStore) FinishTelemetryEvents(_ context.Context, c db.TelemetryClaim, r db.TelemetryEventsResult, lim db.TelemetryQueueLimits) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.fence(c); err != nil {
		return err
	}
	now := f.now()
	remove := func() {
		kept := f.events[:0]
		for _, e := range f.events {
			if !slicesContains(r.IDs, e.id) {
				kept = append(kept, e)
			}
		}
		f.events = kept
	}
	setErr := func(msg string, status *int) {
		f.lastErr = &db.TelemetryError{Kind: db.TelemetryEvents, Message: msg, Status: status, At: now}
	}
	switch {
	case r.Failure == nil:
		f.eventsFailures, f.eventsNext = 0, now
		if r.Rejected > 0 {
			setErr("the receiver rejected "+itoa(r.Rejected)+" records", nil)
		} else if f.lastErr != nil && f.lastErr.Kind == db.TelemetryEvents {
			f.lastErr = nil
		}
		remove()
	case r.Drop:
		f.dropped += len(r.IDs)
		f.eventsFailures, f.eventsNext = 0, now
		setErr(r.Failure.Message, r.Failure.Status)
		remove()
	default:
		f.eventsFailures++
		f.eventsNext = now.Add(r.Delay)
		setErr(r.Failure.Message, r.Failure.Status)
		for _, e := range f.events {
			if slicesContains(r.IDs, e.id) {
				e.attempt++
			}
		}
		f.prune(lim)
	}
	return nil
}

func (f *fakeStore) FinishTelemetryMetrics(_ context.Context, c db.TelemetryClaim, failure *db.TelemetryFailure, next time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.fence(c); err != nil {
		return err
	}
	now := f.now()
	f.metricsDue = now.Add(next)
	if failure == nil {
		f.lastExport, f.metricsFailures = now, 0
		if f.lastErr != nil && f.lastErr.Kind == db.TelemetryMetrics {
			f.lastErr = nil
		}
		return nil
	}
	f.metricsFailures++
	f.lastErr = &db.TelemetryError{Kind: db.TelemetryMetrics, Message: failure.Message, Status: failure.Status, At: now}
	return nil
}

func (f *fakeStore) ReleaseTelemetry(_ context.Context, c db.TelemetryClaim) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if c.Lease == f.lease && c.Generation == f.generation {
		f.lease = ""
	}
	return nil
}

func (f *fakeStore) TelemetryMetrics(_ context.Context, _ uuid.UUID, notBefore time.Time, _ int) (db.TelemetrySnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.notBefore = notBefore
	f.metricsReads++
	return f.snapshot, nil
}

var _ SenderStore = (*fakeStore)(nil)
var _ TesterStore = (*fakeStore)(nil)

// fakePoster answers from a script and records every request.
type fakePoster struct {
	mu       sync.Mutex
	script   []Result // answers in order; the last one repeats
	requests []postedRequest
	// onPost runs inside Post, before it answers.
	onPost func(path string, n int)
	// delay is how long one request takes (it ends early with its context).
	delay time.Duration
}

type postedRequest struct {
	path string
	body []byte
	auth db.TelemetryAuth
	at   time.Time
}

func (p *fakePoster) Post(ctx context.Context, _, path string, auth db.TelemetryAuth, body []byte) Result {
	p.mu.Lock()
	n := len(p.requests)
	p.requests = append(p.requests, postedRequest{path: path, body: body, auth: auth, at: time.Now()})
	res := Result{Class: ClassOK, Status: 200}
	if len(p.script) > 0 {
		res = p.script[min(n, len(p.script)-1)]
	}
	hook, delay := p.onPost, p.delay
	p.mu.Unlock()
	if hook != nil {
		hook(path, n)
	}
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return Result{Class: ClassTimeout}
			}
			return Result{Class: ClassCanceled}
		}
	}
	return res
}

func (p *fakePoster) count(path string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, r := range p.requests {
		if r.path == path {
			n++
		}
	}
	return n
}

var _ Poster = (*fakePoster)(nil)

func slicesContains(ids []int64, id int64) bool {
	for _, v := range ids {
		if v == id {
			return true
		}
	}
	return false
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for ; n > 0; n /= 10 {
		b = append([]byte{byte('0' + n%10)}, b...)
	}
	return string(b)
}

// clock is a clock that moves when a test says so.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *clock { return &clock{t: time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)} }

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}
