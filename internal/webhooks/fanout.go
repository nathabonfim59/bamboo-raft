package webhooks

import (
	"cmp"
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

const (
	// fanoutInterval is how often the fan-out looks for events nobody told it
	// about.
	fanoutInterval = time.Second
	// fanoutBatch is how many events one transaction claims.
	fanoutBatch = 100
)

// FanoutStore is what the fan-out worker needs from the database.
type FanoutStore interface {
	FanOutWebhookEvents(ctx context.Context, limit int, translate func(db.WebhookSourceEvent) (db.WebhookMessage, bool)) (db.FanOutResult, error)
	ListenSandboxEvents(ctx context.Context, changed func()) error
}

// Fanout queues a delivery for every webhook subscribed to each new sandbox
// event. Any number of them can run against one database.
type Fanout struct {
	Store FanoutStore
	Log   *slog.Logger
	// Interval between polls; zero means one second.
	Interval time.Duration
	// Queued, when not nil, is called after a round that queued deliveries,
	// to wake the dispatcher of the same process. It must not block.
	Queued func()
}

// Run fans events out until ctx ends, and then returns its error. It wakes on
// the database's notification of new events and polls in case one was lost. A
// failed round is logged and tried again.
func (f Fanout) Run(ctx context.Context) error {
	interval := cmp.Or(f.Interval, fanoutInterval)
	wake := make(chan struct{}, 1)
	var wg sync.WaitGroup
	defer wg.Wait()
	wg.Go(func() { f.listen(ctx, interval, wake) })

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

// drain claims batches until one comes back short.
func (f Fanout) drain(ctx context.Context) {
	for ctx.Err() == nil {
		res, err := f.Store.FanOutWebhookEvents(ctx, fanoutBatch, Translate)
		if err != nil {
			if ctx.Err() == nil {
				f.Log.Warn("webhook fan-out failed", "error", err)
			}
			return
		}
		if res.Deliveries > 0 {
			f.Log.Debug("webhook deliveries queued", "events", res.Events, "deliveries", res.Deliveries)
			if f.Queued != nil {
				f.Queued()
			}
		}
		if res.Events < fanoutBatch {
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
		f.Log.Warn("webhook fan-out is not listening for events; polling", "error", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(retry):
		}
	}
}
