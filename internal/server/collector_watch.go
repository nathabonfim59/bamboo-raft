package server

// The warning for a node whose command output nobody collects. The logs role
// follows every fresh node that reports command_output; an install that runs
// no logs role (a split install that was upgraded without adding it) would
// leave the output on the nodes until their journals fill up and gaps follow.
// The lifecycle role, which every install runs, logs one line per such node;
// the api role puts a count into /healthz. Neither makes the server unready.

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
)

// Timing of the warning.
const (
	// collectorGapAge is how long a node's last collector lease must have
	// ended before the node counts as uncollected (db.CollectorGaps).
	collectorGapAge = 5 * time.Minute
	// collectorGapHold is how long the condition must hold in every check
	// before it is reported: a node that was away and reconnects has an old
	// lease for the few seconds until a collector takes it again.
	collectorGapHold = 5 * time.Minute
	// collectorWarnEvery is the most often one node's line is repeated.
	collectorWarnEvery = time.Hour
	// collectorWatchEvery is the lifecycle role's check interval.
	collectorWatchEvery = time.Minute
	// healthRefreshEvery is how often the api role looks again; /healthz never
	// queries.
	healthRefreshEvery = 30 * time.Second
	// collectorWatchTimeout bounds one check.
	collectorWatchTimeout = 10 * time.Second
)

// CollectorWarningTiming overrides the timing of the missing-collector warning.
// It is a test seam: production leaves it zero. A zero field keeps its default.
type CollectorWarningTiming struct {
	// GapAge is how long a node's last lease must have ended (5 min).
	GapAge time.Duration
	// Hold is how long the condition must hold in every check (5 min).
	Hold time.Duration
	// LifecycleEvery is the lifecycle role's check interval (1 min).
	LifecycleEvery time.Duration
	// HealthEvery is the api role's refresh interval (30 s).
	HealthEvery time.Duration
}

// collectorGapSource lists the nodes without a collector; *db.Store does.
type collectorGapSource interface {
	CollectorGaps(ctx context.Context, olderThan, freshWithin time.Duration) ([]db.CollectorGap, error)
}

// gapState is what the watch knows of one node that is in the gap list.
type gapState struct {
	first  time.Time // the first of the checks in a row that listed it
	warned time.Time // when its line was last logged; zero if never
}

// collectorWatch finds the nodes that have had no collector for a while. It
// is used by one goroutine at a time.
type collectorWatch struct {
	src  collectorGapSource
	log  *slog.Logger // nil: no lines
	now  func() time.Time
	age  time.Duration // collectorGapAge
	hold time.Duration // collectorGapHold
	seen map[string]*gapState

	lastErrLog time.Time
}

func newCollectorWatch(src collectorGapSource, log *slog.Logger, t CollectorWarningTiming) *collectorWatch {
	return &collectorWatch{
		src: src, log: log, now: time.Now,
		age:  cmp.Or(t.GapAge, collectorGapAge),
		hold: cmp.Or(t.Hold, collectorGapHold),
		seen: map[string]*gapState{},
	}
}

// check asks the store once and returns how many nodes have been without a
// collector in every check for [collectorGapHold]. When the store fails it
// changes nothing and returns the count it had, with ok false: a database
// that is away is no news about the collectors.
func (w *collectorWatch) check(ctx context.Context) (count int, ok bool) {
	gaps, err := w.src.CollectorGaps(ctx, w.age, scheduler.DefaultFreshWithin)
	now := w.now()
	if err != nil {
		if w.log != nil && ctx.Err() == nil && (w.lastErrLog.IsZero() || now.Sub(w.lastErrLog) >= collectorWarnEvery) {
			w.lastErrLog = now
			w.log.WarnContext(ctx, "output collector watch: check failed", "error", safeErrorName(err))
		}
		return w.held(now), false
	}
	listed := make(map[string]bool, len(gaps))
	for _, g := range gaps {
		listed[g.NodeID] = true
	}
	for id, st := range w.seen {
		if listed[id] {
			continue
		}
		if !st.warned.IsZero() && w.log != nil {
			w.log.InfoContext(ctx, "output collector watch: a collector follows the node again", "node_id", id)
		}
		delete(w.seen, id)
	}
	for _, g := range gaps {
		st := w.seen[g.NodeID]
		if st == nil {
			st = &gapState{first: now}
			w.seen[g.NodeID] = st
		}
		if now.Sub(st.first) < w.hold {
			continue
		}
		if w.log != nil && (st.warned.IsZero() || now.Sub(st.warned) >= collectorWarnEvery) {
			st.warned = now
			w.log.WarnContext(ctx, "output collector watch: no collector follows the node; its command output stays on the node (is the logs role running?)",
				"node_id", g.NodeID, "since", g.Since.UTC().Format(time.RFC3339))
		}
	}
	return w.held(now), true
}

// held counts the nodes whose condition has held for [collectorGapHold].
func (w *collectorWatch) held(now time.Time) int {
	n := 0
	for _, st := range w.seen {
		if now.Sub(st.first) >= w.hold {
			n++
		}
	}
	return n
}

// every calls fn now and then each interval until ctx ends.
func every(ctx context.Context, interval time.Duration, fn func(context.Context)) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		fn(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// runCollectorWatch is the lifecycle role's part: it logs the lines until ctx
// ends. interval is [collectorWatchEvery] outside tests.
func runCollectorWatch(ctx context.Context, w *collectorWatch, interval time.Duration) {
	every(ctx, interval, func(ctx context.Context) {
		ctx, cancel := context.WithTimeout(ctx, collectorWatchTimeout)
		defer cancel()
		w.check(ctx)
	})
}

// collectorWarning is the number /healthz reports, refreshed in the
// background. The zero value reports no warning.
type collectorWarning struct {
	count atomic.Int64
}

// run refreshes the count every interval until ctx ends. A check that fails
// leaves the count as it was. w should have no logger: the lifecycle role
// logs. interval is [healthRefreshEvery] outside tests.
func (c *collectorWarning) run(ctx context.Context, w *collectorWatch, interval time.Duration) {
	every(ctx, interval, func(ctx context.Context) {
		ctx, cancel := context.WithTimeout(ctx, collectorWatchTimeout)
		defer cancel()
		if n, ok := w.check(ctx); ok {
			c.count.Store(int64(n))
		}
	})
}

// healthWithWarning answers liveness like [health] and, when nodes have no
// collector, adds one fixed line with their number, never a node id. It reads
// a stored value and never touches the database, so it stays 200 and fast
// whatever the store is doing.
func healthWithWarning(c *collectorWarning) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		n := c.count.Load()
		if n <= 0 {
			health(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, "ok\nwarning: command output is not being collected on %d node(s)\n", n)
	}
}
