package procsample_test

// The poller over a real database: two servers (two stores on one database) and
// one node, and a sandbox that moves to another node in the middle of a poll.
// They need BBRAFT_TEST_DATABASE_URL (dbtest.Open) and skip without it.

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/procsample"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// pgWorld is a database with two nodes and a monitored and an unmonitored
// sandbox on the first, and a second handle to it, as a second server has.
type pgWorld struct {
	a, b         *db.Store // two servers
	owner        db.Account
	on, off      string
	nodeA, nodeB string
}

func newPGWorld(t *testing.T) *pgWorld {
	t.Helper()
	a := dbtest.Open(t)
	b, err := db.OpenPool(t.Context(), a.Pool().Config().Copy(), db.Secrets{})
	if err != nil {
		t.Fatalf("second handle: %v", err)
	}
	t.Cleanup(b.Close)
	w := &pgWorld{a: a, b: b, nodeA: "node-a", nodeB: "node-b"}
	for _, node := range []string{w.nodeA, w.nodeB} {
		if err := a.UpsertNodeInfo(t.Context(), db.NodeInfo{
			ID: node, CPUModel: "cpu", QEMUVersion: "9.2", DefaultImage: "img",
			Capacity: db.Resources{VCPUs: 16, MemoryMiB: 16384}, DiskFreeGiB: 500, SeenAt: time.Now(),
			Features: []string{db.FeatureProcesses},
		}); err != nil {
			t.Fatal(err)
		}
	}
	w.owner, err = a.EnsureAccount(t.Context(), "acct-"+ids.Sandbox())
	if err != nil {
		t.Fatal(err)
	}
	newSandbox := func() string {
		res, err := a.CreateSandbox(t.Context(), db.CreateSandboxParams{
			ID: ids.Sandbox(), Owner: w.owner.ID, NodeID: w.nodeA, Reserve: db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 10},
		})
		if err != nil {
			t.Fatal(err)
		}
		return res.Sandbox.ID
	}
	w.on, w.off = newSandbox(), newSandbox()
	if _, err := a.Pool().Exec(t.Context(), `UPDATE sandboxes SET monitoring = false WHERE id = $1`, w.off); err != nil {
		t.Fatal(err)
	}
	return w
}

// pgPoller builds a poller of one server over the node factory.
func pgPoller(t *testing.T, store procsample.Store, n *fakeNodes, nodeIDs []string, interval time.Duration) *procsample.Poller {
	t.Helper()
	p, err := procsample.New(procsample.Options{
		Nodes:    func(context.Context) ([]string, error) { return nodeIDs, nil },
		Dial:     n.dial,
		Store:    store,
		Interval: interval,
		// Longer than a poll, so that only the poll's own deadline (two
		// intervals) ends a hung call.
		StatsTimeout: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// countingStore counts the claims of one server on a real database.
type countingStore struct {
	*db.Store
	tried, granted atomic.Int64
}

func (c *countingStore) ClaimProcessPoll(ctx context.Context, nodeID string, window time.Duration) (bool, error) {
	c.tried.Add(1)
	ok, err := c.Store.ClaimProcessPoll(ctx, nodeID, window)
	if ok {
		c.granted.Add(1)
	}
	return ok, err
}

func (w *pgWorld) lastNode(t *testing.T, id string) (string, bool) {
	t.Helper()
	var node string
	err := w.a.Pool().QueryRow(t.Context(), `SELECT node_id FROM process_samples WHERE sandbox_id = $1`, id).Scan(&node)
	return node, err == nil
}

// TestPollerTwoServersOneNodeOnADatabase: two servers poll one node on a real
// database. Both try the claim; the node is asked only as often as claims were
// granted; the sample of the monitored sandbox is stored and the one with
// monitoring off is not.
func TestPollerTwoServersOneNodeOnADatabase(t *testing.T) {
	w := newPGWorld(t)
	n := newFakeNodes()
	n.answer(w.nodeA, statsOf(w.on, w.off))
	const interval = 400 * time.Millisecond
	a, b := &countingStore{Store: w.a}, &countingStore{Store: w.b}
	run(t, pgPoller(t, a, n, []string{w.nodeA}, interval))
	run(t, pgPoller(t, b, n, []string{w.nodeA}, interval))

	waitFor(t, "four polls", func() bool { return n.callCount(w.nodeA) >= 4 })
	waitFor(t, "both servers to have tried", func() bool { return a.tried.Load() >= 2 && b.tried.Load() >= 2 })
	granted, calls := a.granted.Load()+b.granted.Load(), n.callCount(w.nodeA)
	if calls > granted {
		t.Fatalf("the node was asked %d times with %d claims granted: a server polled without the claim", calls, granted)
	}
	if tried := a.tried.Load() + b.tried.Load(); granted >= tried {
		t.Fatalf("%d of %d claims were granted: the claim refused nobody", granted, tried)
	}
	if node, ok := w.lastNode(t, w.on); !ok || node != w.nodeA {
		t.Fatalf("the monitored sandbox has no sample from node-a: %q %v", node, ok)
	}
	if _, ok := w.lastNode(t, w.off); ok {
		t.Fatal("a sample of the sandbox with monitoring off was stored")
	}
}

// TestPollerSandboxMovesMidPoll: node-a is polled, and while its answer is on
// the way the sandbox moves to node-b, whose poll stores a sample. The late
// answer of node-a finds the row naming node-b and is not stored; the sample of
// node-b stays, although its clock is behind.
func TestPollerSandboxMovesMidPoll(t *testing.T) {
	w := newPGWorld(t)
	n := newFakeNodes()
	late := make(chan struct{})
	var served atomic.Bool
	reached := make(chan struct{}, 1)
	n.set(w.nodeA, func(ctx context.Context) (*nodev1.SandboxStatsResponse, error) {
		select {
		case reached <- struct{}{}:
		default:
		}
		select {
		case <-late:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		resp := statsOf(w.on)
		resp.Samples[0].CpuPercent = 99
		served.Store(true)
		return resp, nil
	})
	behind := statsOf(w.on)
	behind.Samples[0].SampledAtUnixMs = time.Now().Add(-10 * time.Minute).UnixMilli()
	behind.Samples[0].CpuPercent = 5
	n.answer(w.nodeB, behind)

	const interval = 4 * time.Second
	run(t, pgPoller(t, w.a, n, []string{w.nodeA}, interval))
	select {
	case <-reached:
	case <-time.After(10 * time.Second):
		t.Fatal("node-a was not polled")
	}

	// The sandbox moves; node-b, polled by the other server, reports it.
	if _, err := w.a.Pool().Exec(t.Context(), `UPDATE sandboxes SET node_id = $2 WHERE id = $1`, w.on, w.nodeB); err != nil {
		t.Fatal(err)
	}
	run(t, pgPoller(t, w.b, n, []string{w.nodeB}, interval))
	waitFor(t, "the sample of node-b", func() bool { node, ok := w.lastNode(t, w.on); return ok && node == w.nodeB })

	close(late) // node-a's answer arrives, too late
	waitFor(t, "node-a's answer to be sent", served.Load)
	time.Sleep(300 * time.Millisecond)
	sample, err := w.a.LastProcessSample(t.Context(), w.owner.ID, w.on, time.Now().Add(-time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if sample.NodeID != w.nodeB || sample.CPUPercent != 5 {
		t.Fatalf("the late answer of the old node replaced the sample: node %s, cpu %v", sample.NodeID, sample.CPUPercent)
	}
}
