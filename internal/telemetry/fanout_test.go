package telemetry

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

type fakeFanoutStore struct {
	mu      sync.Mutex
	pending int // events waiting
	fail    atomic.Int32
	rounds  int
	notify  func()
}

func (f *fakeFanoutStore) FanOutTelemetryEvents(_ context.Context, limit int, lim db.TelemetryFanOutLimits,
	record func(db.WebhookSourceEvent) (db.TelemetryRecord, bool)) (db.FanOutResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if lim.MaxQueued != MaxQueued || record == nil {
		return db.FanOutResult{}, errors.New("wrong limits")
	}
	if f.fail.Add(-1) >= 0 {
		return db.FanOutResult{}, errors.New("database down: PLANTED-DB-ERROR")
	}
	f.rounds++
	n := min(limit, f.pending)
	f.pending -= n
	return db.FanOutResult{Events: n, Deliveries: n}, nil
}

func (f *fakeFanoutStore) ListenSandboxEvents(ctx context.Context, changed func()) error {
	f.mu.Lock()
	f.notify = changed
	f.mu.Unlock()
	<-ctx.Done()
	return ctx.Err()
}

// TestFanoutDrainsInBatchesAndWakesTheSender: a backlog is taken in batches of FanoutBatch until a
// short one comes back, the sender is woken after rounds that queued, and a failed round is
// logged and tried again at the next tick.
func TestFanoutDrainsInBatchesAndWakesTheSender(t *testing.T) {
	store := &fakeFanoutStore{pending: FanoutBatch*2 + 5}
	store.fail.Store(1)
	logs := &bytes.Buffer{}
	var wakes atomic.Int32
	f := Fanout{Store: store, Log: slog.New(slog.NewTextHandler(&syncWriter{w: logs}, nil)), Interval: 20 * time.Millisecond,
		Queued: func() { wakes.Add(1) }}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- f.Run(ctx) }()
	waitFor(t, func() bool { store.mu.Lock(); defer store.mu.Unlock(); return store.pending == 0 })
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v", err)
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.rounds != 3 || wakes.Load() != 3 {
		t.Fatalf("%d rounds, %d wakes, want 3 and 3", store.rounds, wakes.Load())
	}
	if got := logs.String(); strings.Count(got, "telemetry fan-out failed") != 1 {
		t.Fatalf("logs:\n%s", got)
	}
}
