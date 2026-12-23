package telemetry

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// SenderStore is what the sender needs from the database; *db.Store is the real
// one.
type SenderStore interface {
	ClaimTelemetry(ctx context.Context, lease string, limit int, leaseFor time.Duration) ([]db.TelemetryClaim, error)
	LoadTelemetryEvents(ctx context.Context, c db.TelemetryClaim, limit int, lim db.TelemetryQueueLimits) ([]db.TelemetryEvent, error)
	FinishTelemetryEvents(ctx context.Context, c db.TelemetryClaim, r db.TelemetryEventsResult, lim db.TelemetryQueueLimits) error
	FinishTelemetryMetrics(ctx context.Context, c db.TelemetryClaim, failure *db.TelemetryFailure, next time.Duration) error
	ReleaseTelemetry(ctx context.Context, c db.TelemetryClaim) error
	TelemetryMetrics(ctx context.Context, owner uuid.UUID, notBefore time.Time, limit int) (db.TelemetrySnapshot, error)
}

// Sender sends what is due to the destinations: it claims a destination (a lease
// keeps any number of senders, in any number of processes, from sending for one
// at once), posts its queued events and its gauges under one deadline, and
// records the outcome. A request is never made after the deadline of its claim.
type Sender struct {
	Store  SenderStore
	Poster Poster
	Log    *slog.Logger
	Limits Limits
	// Version is the service.version of the exports.
	Version string
	// Wake, when not nil, makes the sender look for work now.
	Wake <-chan struct{}
	// LeaseOwner names this sender in its claims; empty means a fresh name.
	LeaseOwner string
	// Now is the clock for sample ages; nil means time.Now.
	Now func() time.Time
}

// health remembers which destinations are failing, so that a change of state is
// logged once and not on every attempt.
type health struct {
	mu      sync.Mutex
	failing map[uuid.UUID]Class
}

// note logs the change, if there is one. Fixed fields only: the account id and
// the class, never a URL, a header or anything the receiver wrote.
func (h *health) note(ctx context.Context, log *slog.Logger, owner uuid.UUID, res Result) {
	h.mu.Lock()
	defer h.mu.Unlock()
	was, wasFailing := h.failing[owner]
	if res.Accepted() {
		if wasFailing {
			delete(h.failing, owner)
			log.InfoContext(ctx, "telemetry receiver works again", "account", owner.String())
		}
		return
	}
	if !wasFailing || was != res.Class {
		h.failing[owner] = res.Class
		log.WarnContext(ctx, "telemetry export failing", "account", owner.String(), "class", string(res.Class), "status", res.Status)
	}
}

// Run sends until ctx ends, then waits for the claims in flight (each bounded by
// its deadline) and returns ctx's error.
func (s Sender) Run(ctx context.Context) error {
	lim := s.Limits.withDefaults()
	owner := s.LeaseOwner
	if owner == "" {
		owner = "telemetry-" + uuid.NewV7().String()
	}
	h := &health{failing: map[uuid.UUID]Class{}}
	slots := make(chan struct{}, lim.Concurrency)
	var wg sync.WaitGroup
	defer wg.Wait()
	poll := time.NewTicker(PollInterval)
	defer poll.Stop()
	for {
		if free := cap(slots) - len(slots); free > 0 && ctx.Err() == nil {
			claims, err := s.Store.ClaimTelemetry(ctx, owner, free, lim.Lease)
			if err != nil && ctx.Err() == nil {
				s.Log.WarnContext(ctx, "telemetry claim failed", "error", err)
			}
			for _, c := range claims {
				slots <- struct{}{}
				wg.Go(func() {
					defer func() { <-slots }()
					s.work(ctx, c, lim, h)
				})
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.Wake:
		case <-poll.C:
		}
	}
}

// RunOnce claims what is due and works it off, waiting for all of it; it returns
// how many destinations it worked on. Tests use it instead of the loop.
func (s Sender) RunOnce(ctx context.Context) (int, error) {
	lim := s.Limits.withDefaults()
	owner := s.LeaseOwner
	if owner == "" {
		owner = "telemetry-" + uuid.NewV7().String()
	}
	claims, err := s.Store.ClaimTelemetry(ctx, owner, lim.Concurrency, lim.Lease)
	if err != nil {
		return 0, err
	}
	h := &health{failing: map[uuid.UUID]Class{}}
	var wg sync.WaitGroup
	for _, c := range claims {
		wg.Go(func() { s.work(ctx, c, lim, h) })
	}
	wg.Wait()
	return len(claims), nil
}

// work sends what one claim has due, under the claim's deadline, and gives the
// lease back.
func (s Sender) work(ctx context.Context, c db.TelemetryClaim, lim Limits, h *health) {
	// The result is written on a context of its own: the deadline of the claim
	// and the end of the process must not lose what was sent.
	write := func(fn func(context.Context)) {
		wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ResultTimeout)
		defer cancel()
		fn(wctx)
	}
	defer write(func(wctx context.Context) {
		if err := s.Store.ReleaseTelemetry(wctx, c); err != nil {
			s.Log.WarnContext(wctx, "telemetry release failed", "account", c.Owner.String(), "error", err)
		}
	})
	if c.Unreadable {
		s.unreadable(ctx, c, lim, write)
		return
	}
	cctx, cancel := context.WithTimeout(ctx, lim.ClaimDeadline)
	defer cancel()
	if c.EventsDue {
		s.sendEvents(cctx, c, lim, h, write)
	}
	if c.MetricsDue && cctx.Err() == nil {
		s.sendMetrics(cctx, c, lim, h, write)
	}
}

// unreadable records that the headers do not open (the master key was replaced):
// nothing is sent, not even without headers, and the destination waits.
func (s Sender) unreadable(ctx context.Context, c db.TelemetryClaim, lim Limits, write func(func(context.Context))) {
	failure := &db.TelemetryFailure{Message: "the headers cannot be read; enter them again"}
	if c.EventsDue {
		write(func(wctx context.Context) {
			err := s.Store.FinishTelemetryEvents(wctx, c, db.TelemetryEventsResult{
				Failure: failure, Delay: lim.RetryCap,
			}, lim.queue())
			s.logWrite(wctx, c, err)
		})
	}
	if c.MetricsDue {
		write(func(wctx context.Context) {
			s.logWrite(wctx, c, s.Store.FinishTelemetryMetrics(wctx, c, failure, lim.MetricsBackoffMax))
		})
	}
	s.Log.WarnContext(ctx, "telemetry headers cannot be read", "account", c.Owner.String())
}

func (l Limits) queue() db.TelemetryQueueLimits {
	return db.TelemetryQueueLimits{MaxAttempts: l.MaxAttempts, MaxAge: MaxEventAge}
}

// logWrite logs a failed write of a result, unless the lease was lost (nothing
// was written, which is right).
func (s Sender) logWrite(ctx context.Context, c db.TelemetryClaim, err error) {
	if err != nil && !errors.Is(err, db.ErrTelemetryLeaseLost) {
		s.Log.WarnContext(ctx, "telemetry result not recorded", "account", c.Owner.String(), "error", err)
	}
}

// backoff is base × factor^(failures-1), at most max.
func backoff(base time.Duration, factor, failures int, limit time.Duration) time.Duration {
	d := base
	for i := 1; i < failures && d < limit; i++ {
		d *= time.Duration(factor)
	}
	return min(d, limit)
}

// sendEvents posts one batch of the queued events.
func (s Sender) sendEvents(ctx context.Context, c db.TelemetryClaim, lim Limits, h *health, write func(func(context.Context))) {
	events, err := s.Store.LoadTelemetryEvents(ctx, c, lim.EventBatch, lim.queue())
	if err != nil {
		if !errors.Is(err, db.ErrTelemetryLeaseLost) && ctx.Err() == nil {
			s.Log.WarnContext(ctx, "telemetry events not loaded", "account", c.Owner.String(), "error", err)
		}
		return
	}
	var body []byte
	for len(events) > 0 {
		records := make([][]byte, len(events))
		for i, e := range events {
			records[i] = e.Record
		}
		if body, err = LogsBody(records, s.Version); err != nil {
			s.Log.WarnContext(ctx, "telemetry events not encoded", "account", c.Owner.String())
			return
		}
		if len(body) <= MaxBody || len(events) == 1 {
			break
		}
		events = events[:len(events)/2]
	}
	if len(events) == 0 {
		return
	}
	res := s.Poster.Post(ctx, c.Endpoint, PathLogs, c.Headers, body)
	if res.Class == ClassCanceled {
		return // shut down: the events stay queued
	}
	h.note(ctx, s.Log, c.Owner, res)
	out := db.TelemetryEventsResult{IDs: make([]int64, len(events)), Rejected: res.Rejected, Failure: res.Failure()}
	for i, e := range events {
		out.IDs[i] = e.ID
	}
	if out.Failure != nil {
		if res.Retry() {
			out.Delay = max(backoff(lim.EventBackoffBase, EventBackoffFactor, c.EventsFailures+1, lim.RetryCap), res.RetryAfter)
			out.Delay = min(out.Delay, lim.RetryCap)
		} else {
			out.Drop = true
		}
	}
	write(func(wctx context.Context) {
		s.logWrite(wctx, c, s.Store.FinishTelemetryEvents(wctx, c, out, lim.queue()))
	})
}

// sendMetrics builds the gauges now and posts them; the first request that
// fails ends the export.
func (s Sender) sendMetrics(ctx context.Context, c db.TelemetryClaim, lim Limits, h *health, write func(func(context.Context))) {
	now := time.Now()
	if s.Now != nil {
		now = s.Now()
	}
	failure := func(res Result) {
		next := backoff(lim.MetricsInterval, 2, c.MetricsFailures+1, lim.MetricsBackoffMax)
		next = min(max(next, res.RetryAfter), lim.RetryCap)
		write(func(wctx context.Context) {
			s.logWrite(wctx, c, s.Store.FinishTelemetryMetrics(wctx, c, res.Failure(), next))
		})
	}
	snap, err := s.Store.TelemetryMetrics(ctx, c.Owner, now.Add(-lim.MetricsMaxAge), MetricsPerRequest*MetricsMaxRequests)
	if err != nil {
		if ctx.Err() == nil {
			s.Log.WarnContext(ctx, "telemetry gauges not read", "account", c.Owner.String(), "error", err)
			failure(Result{Class: ClassInternal})
		}
		return
	}
	bodies, skipped, err := MetricsBodies(snap, now, s.Version)
	if err != nil {
		s.Log.WarnContext(ctx, "telemetry gauges not encoded", "account", c.Owner.String())
		failure(Result{Class: ClassInternal})
		return
	}
	if skipped > 0 {
		s.Log.WarnContext(ctx, "telemetry gauges of some sandboxes are not exported", "account", c.Owner.String(), "skipped", skipped)
	}
	for _, body := range bodies {
		if len(body) > MaxBody {
			continue // cannot happen with the bounds of a request; never send it
		}
		if ctx.Err() != nil {
			if errors.Is(ctx.Err(), context.Canceled) {
				return
			}
			res := Result{Class: ClassTimeout}
			h.note(ctx, s.Log, c.Owner, res)
			failure(res)
			return
		}
		res := s.Poster.Post(ctx, c.Endpoint, PathMetrics, c.Headers, body)
		if res.Class == ClassCanceled {
			return
		}
		h.note(ctx, s.Log, c.Owner, res)
		if !res.Accepted() {
			failure(res)
			return
		}
	}
	write(func(wctx context.Context) {
		s.logWrite(wctx, c, s.Store.FinishTelemetryMetrics(wctx, c, nil, lim.MetricsInterval))
	})
}
