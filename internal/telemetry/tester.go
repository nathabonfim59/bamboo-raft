package telemetry

import (
	"context"
	"sync"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TesterStore is what a test export reads: the gauges.
type TesterStore interface {
	TelemetryMetrics(ctx context.Context, owner uuid.UUID, notBefore time.Time, limit int) (db.TelemetrySnapshot, error)
}

// Tester makes the test export of a PUT: one real metrics request to the new
// destination. It is an outgoing request made on behalf of a caller, so it is
// bounded: one at a time per account and [TestConcurrency] in the process; over
// that it answers [ClassBusy] at once and waits for nothing.
type Tester struct {
	Store   TesterStore
	Poster  Poster
	Version string

	mu       sync.Mutex
	accounts map[uuid.UUID]bool
	running  int
	max      int
}

// NewTester returns a Tester. A max of zero means [TestConcurrency].
func NewTester(store TesterStore, poster Poster, version string, max int) *Tester {
	if max <= 0 {
		max = TestConcurrency
	}
	return &Tester{Store: store, Poster: poster, Version: version, accounts: map[uuid.UUID]bool{}, max: max}
}

// Test posts the account's gauges (the first request of an export) to the
// destination with the given headers. The headers are the ones just received; they
// are not read back from anywhere.
func (t *Tester) Test(ctx context.Context, owner uuid.UUID, endpoint string, auth db.TelemetryAuth) Result {
	t.mu.Lock()
	if t.accounts[owner] || t.running >= t.max {
		t.mu.Unlock()
		return Result{Class: ClassBusy}
	}
	t.accounts[owner], t.running = true, t.running+1
	t.mu.Unlock()
	defer func() {
		t.mu.Lock()
		delete(t.accounts, owner)
		t.running--
		t.mu.Unlock()
	}()

	ctx, cancel := context.WithTimeout(ctx, ClaimDeadline)
	defer cancel()
	now := time.Now()
	snap, err := t.Store.TelemetryMetrics(ctx, owner, now.Add(-MetricsMaxAge), MetricsPerRequest)
	if err != nil {
		return Result{Class: ClassInternal}
	}
	bodies, _, err := MetricsBodies(snap, now, t.Version)
	if err != nil || len(bodies) == 0 || len(bodies[0]) > MaxBody {
		return Result{Class: ClassInternal}
	}
	return t.Poster.Post(ctx, endpoint, PathMetrics, auth, bodies[0])
}
