package server

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// sinkFlusher is the part of *logsink.Sink the tracker uses: Flush returns
// once every entry pushed before the call was sent, rejected or dropped.
type sinkFlusher interface {
	Flush(ctx context.Context) error
}

// sinkBounds moves sandboxes' shipped-until bounds (db.Store.ExtendSinkOutput).
type sinkBounds interface {
	ExtendSinkOutput(ctx context.Context, sandboxIDs []string, until time.Time) error
}

var _ sinkBounds = (*db.Store)(nil)

// sinkTracker keeps the shipped-until bound of every sandbox whose output this
// process pushed ahead of the time that output can still reach the store.
//
// An append that ships output writes the bound ahead by the window. That
// covers the push right after its commit, but not the delivery: while the
// store is down, entries wait in the sink's queue for as long as it takes. So
// the tracker, every half window, writes now + window for every sandbox with a
// push that may not be delivered yet, and starts a Flush. A sandbox pushed to
// before cycle g is settled once a Flush started in cycle g (or later)
// returned: everything pushed before that Flush was sent, rejected or dropped.
// It then gets one more write, in the first cycle after the Flush returned, and
// leaves the set: every delivery is covered by a written bound at or after it.
//
// While the store is down the Flush does not return and the bounds keep
// moving; a deletion's sink step re-reads the bound, so it waits. When this
// process dies its queue dies with it, and the bounds stopping is correct.
type sinkTracker struct {
	flusher sinkFlusher
	bounds  sinkBounds
	window  time.Duration
	log     *slog.Logger
	now     func() time.Time

	wg sync.WaitGroup

	mu       sync.Mutex
	dirty    map[string]struct{} // pushed to since the last cycle began
	pending  map[string]uint64   // sandbox -> cycle of its last push
	gen      uint64              // cycles begun
	settled  uint64              // the newest cycle whose Flush returned
	flushing bool
	lastWarn time.Time
}

func newSinkTracker(flusher sinkFlusher, bounds sinkBounds, window time.Duration, log *slog.Logger) *sinkTracker {
	return &sinkTracker{
		flusher: flusher,
		bounds:  bounds,
		window:  window,
		log:     log,
		now:     time.Now,
		dirty:   map[string]struct{}{},
		pending: map[string]uint64{},
	}
}

// note records that output of the sandbox was pushed. Call it after Push.
func (t *sinkTracker) note(sandboxID string) {
	t.mu.Lock()
	t.dirty[sandboxID] = struct{}{}
	t.mu.Unlock()
}

// run does a cycle every half window until ctx ends, then waits for its Flush.
func (t *sinkTracker) run(ctx context.Context) {
	tick := time.NewTicker(t.window / 2)
	defer tick.Stop()
	defer t.wg.Wait()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			t.cycle(ctx)
		}
	}
}

// cycle moves the bounds of every sandbox with a delivery that may be
// pending and starts a Flush when none is running.
func (t *sinkTracker) cycle(ctx context.Context) {
	t.mu.Lock()
	t.gen++
	g := t.gen
	for id := range t.dirty {
		t.pending[id] = g
	}
	clear(t.dirty)
	ids := slices.Sorted(maps.Keys(t.pending))
	done := map[string]uint64{}
	open := false
	for id, at := range t.pending {
		if at <= t.settled {
			done[id] = at
		} else {
			open = true
		}
	}
	start := open && !t.flushing
	if start {
		t.flushing = true
	}
	now := t.now()
	t.mu.Unlock()

	if start {
		t.wg.Go(func() {
			err := t.flusher.Flush(ctx)
			t.mu.Lock()
			t.flushing = false
			if err == nil {
				t.settled = max(t.settled, g)
			}
			t.mu.Unlock()
		})
	}
	if len(ids) == 0 {
		return
	}
	if err := t.bounds.ExtendSinkOutput(ctx, ids, now.Add(t.window)); err != nil {
		// Nothing leaves the set: the next cycle writes again.
		t.mu.Lock()
		warn := now.Sub(t.lastWarn) >= time.Minute
		if warn {
			t.lastWarn = now
		}
		t.mu.Unlock()
		if warn && ctx.Err() == nil {
			t.log.WarnContext(ctx, "logs: the sink's shipped-until bound was not written; retried", "error", logsErrorKind(err))
		}
		return
	}
	t.mu.Lock()
	for id, at := range done {
		if t.pending[id] == at {
			delete(t.pending, id)
		}
	}
	t.mu.Unlock()
}

// tracked returns the sandboxes whose bound the tracker still moves.
func (t *sinkTracker) tracked() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	ids := slices.Collect(maps.Keys(t.pending))
	for id := range t.dirty {
		if _, ok := t.pending[id]; !ok {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}
