package telemetry

import (
	"context"
	"log/slog"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// FanoutStore is what the fan-out needs from the database.
type FanoutStore interface {
	FanOutTelemetryEvents(ctx context.Context, limit int, limits db.TelemetryFanOutLimits,
		record func(db.WebhookSourceEvent) (db.TelemetryRecord, bool)) (db.FanOutResult, error)
	ListenSandboxEvents(ctx context.Context, changed func()) error
}

// Fanout queues a log record for every new sandbox event of an account that has
// a destination. It has its own mark on the events (the webhooks' fan-out and this
// one never wait for each other). Any number of them can run against one database.
type Fanout struct {
	Store FanoutStore
	Log   *slog.Logger
	// Interval between polls; zero means [PollInterval].
	Interval time.Duration
	// Queued, when not nil, is called after a round that queued events, to wake the
	// sender of the same process. It must not block.
	Queued func()
}

// Run fans events out until ctx ends, and then returns its error. It wakes on
// the database's notification of new events and polls in case one was lost. A
// failed round is logged and tried again.
func (f Fanout) Run(ctx context.Context) error {
	interval := f.Interval
	if interval == 0 {
		interval = PollInterval
	}
	wake := make(chan struct{}, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.listen(ctx, interval, wake)
	}()
	defer func() { <-done }()
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		f.drain(ctx)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-wake:
		case <-tick.C:
		}
	}
}

// drain takes batches until one comes back short.
func (f Fanout) drain(ctx context.Context) {
	for ctx.Err() == nil {
		res, err := f.Store.FanOutTelemetryEvents(ctx, FanoutBatch, db.TelemetryFanOutLimits{MaxQueued: MaxQueued}, EventRecord)
		if err != nil {
			if ctx.Err() == nil {
				f.Log.WarnContext(ctx, "telemetry fan-out failed", "error", err)
			}
			return
		}
		if res.Deliveries > 0 && f.Queued != nil {
			f.Queued()
		}
		if res.Events < FanoutBatch {
			return
		}
	}
}

// listen turns notifications into wake-ups, reconnecting until ctx ends.
func (f Fanout) listen(ctx context.Context, retry time.Duration, wake chan<- struct{}) {
	for {
		err := f.Store.ListenSandboxEvents(ctx, func() {
			select {
			case wake <- struct{}{}:
			default:
			}
		})
		if ctx.Err() != nil {
			return
		}
		f.Log.WarnContext(ctx, "telemetry fan-out is not listening for events; polling", "error", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(retry):
		}
	}
}
