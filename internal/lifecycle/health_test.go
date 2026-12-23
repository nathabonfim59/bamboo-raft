package lifecycle

// Unit tests of the health watcher against fake nodes and an in-memory Store
// (no PostgreSQL). The database's side of the fence and its events are tested
// in internal/db and in health_integration_test.go.

import (
	"context"
	"errors"
	"io"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
)

// healthUnitRow is one running sandbox of healthUnitStore.
type healthUnitRow struct {
	id, node   string
	generation int64
	degraded   bool
}

// healthUnitWrite is one health write the store accepted.
type healthUnitWrite struct {
	event  string
	fence  db.HealthFence
	reason string
	since  time.Time
}

// healthUnitStore implements only the watcher's store calls, with the
// database's fence. The embedded nil Store makes any other call panic.
type healthUnitStore struct {
	Store

	nodes  []db.Node
	rows   []*healthUnitRow
	writes []healthUnitWrite
}

func (s *healthUnitStore) Nodes(context.Context) ([]db.Node, error) {
	return slices.Clone(s.nodes), nil
}

func (s *healthUnitStore) HealthTargets(_ context.Context, nodeID string) ([]db.HealthTarget, error) {
	var out []db.HealthTarget
	for _, r := range s.rows {
		if r.node == nodeID {
			out = append(out, db.HealthTarget{SandboxID: r.id, LifecycleGeneration: r.generation, Degraded: r.degraded})
		}
	}
	return out, nil
}

func (s *healthUnitStore) mark(f db.HealthFence, degraded bool, w healthUnitWrite) (bool, error) {
	for _, r := range s.rows {
		if r.id == f.SandboxID && r.node == f.NodeID && r.generation == f.LifecycleGeneration && r.degraded != degraded {
			r.degraded = degraded
			w.fence = f
			s.writes = append(s.writes, w)
			return true, nil
		}
	}
	return false, nil
}

func (s *healthUnitStore) MarkDegraded(_ context.Context, f db.HealthFence, reason string, since time.Time) (bool, error) {
	return s.mark(f, true, healthUnitWrite{event: db.EventSandboxDegraded, reason: reason, since: since})
}

func (s *healthUnitStore) MarkRecovered(_ context.Context, f db.HealthFence) (bool, error) {
	return s.mark(f, false, healthUnitWrite{event: db.EventSandboxRecovered})
}

// healthUnitNode is a client of a fake node that only lists VMs.
type healthUnitNode struct {
	nodev1.NodeClient

	fake  *nodefake.Node
	err   error
	asked func() // runs before each answer
	lists int
}

func (n *healthUnitNode) ListVMs(ctx context.Context, req *nodev1.ListVMsRequest, _ ...grpc.CallOption) (*nodev1.ListVMsResponse, error) {
	n.lists++
	if n.asked != nil {
		n.asked()
	}
	if n.err != nil {
		return nil, n.err
	}
	return n.fake.ListVMs(ctx, req)
}

// healthUnitFake is a fake node running the given sandboxes.
func healthUnitFake(t *testing.T, id string, sandboxes ...string) *healthUnitNode {
	t.Helper()
	fake := nodefake.New(id, t.TempDir())
	for _, sbx := range sandboxes {
		_, err := fake.CreateVM(t.Context(), &nodev1.CreateVMRequest{
			SandboxId: sbx,
			Resources: &nodev1.Resources{Vcpus: 1, MemoryMib: 512, DiskGib: 1},
		})
		if err != nil {
			t.Fatalf("create %s on %s: %v", sbx, id, err)
		}
	}
	return &healthUnitNode{fake: fake}
}

func healthUnitSetHealth(t *testing.T, n *healthUnitNode, sandbox string, state nodev1.HealthState, reason string) {
	t.Helper()
	if err := n.fake.SetHealth(sandbox, state, reason); err != nil {
		t.Fatal(err)
	}
}

// healthUnitRowFor is a node row that reports health and was just seen.
func healthUnitRowFor(id string) db.Node {
	return db.Node{ID: id, Features: []string{db.FeatureHealth}, LastSeenAt: time.Now()}
}

func healthUnitWorker(t *testing.T, store *healthUnitStore, nodes map[string]*healthUnitNode) *Worker {
	t.Helper()
	w, err := New(Options{
		Store:  store,
		Logger: hydrQuiet(),
		Dial: func(id string) (NodeClient, io.Closer, error) {
			n, ok := nodes[id]
			if !ok {
				return nil, nil, errors.New("unknown node")
			}
			return n, hydrNopCloser{}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func healthUnitRound(t *testing.T, w *Worker, want int) {
	t.Helper()
	got, err := w.WatchHealthOnce(t.Context())
	if err != nil || got != want {
		t.Fatalf("round changed %d (%v), want %d", got, err, want)
	}
}

func TestWatchHealthTransitions(t *testing.T) {
	const id = "bx_health"
	degraded := func(reason string) func(*testing.T, *healthUnitNode) {
		return func(t *testing.T, n *healthUnitNode) {
			healthUnitSetHealth(t, n, id, nodev1.HealthState_HEALTH_STATE_DEGRADED, reason)
		}
	}
	// A VM that is not READY is reported UNKNOWN.
	stopped := func(t *testing.T, n *healthUnitNode) {
		if _, err := n.fake.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id}); err != nil {
			t.Fatal(err)
		}
	}
	gone := func(t *testing.T, n *healthUnitNode) {
		if _, err := n.fake.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name       string
		degraded   bool // the row before the round
		node       func(*testing.T, *healthUnitNode)
		wantEvent  string // "": no write
		wantReason string
	}{
		{name: "ok to degraded", node: degraded("network_unreachable"),
			wantEvent: db.EventSandboxDegraded, wantReason: "network_unreachable"},
		{name: "guest agent unreachable", node: degraded("guest_agent_unreachable"),
			wantEvent: db.EventSandboxDegraded, wantReason: "guest_agent_unreachable"},
		{name: "text outside the contract is dropped", node: degraded("probe 203.0.113.7 failed"),
			wantEvent: db.EventSandboxDegraded},
		{name: "degraded to ok", degraded: true, wantEvent: db.EventSandboxRecovered},
		{name: "still ok"},
		{name: "still degraded", degraded: true, node: degraded("network_unreachable")},
		{name: "unknown keeps ok", node: stopped},
		{name: "unknown keeps degraded", degraded: true, node: stopped},
		{name: "missing VM keeps degraded", degraded: true, node: gone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := healthUnitFake(t, "node-a", id)
			if tc.node != nil {
				tc.node(t, node)
			}
			store := &healthUnitStore{
				nodes: []db.Node{healthUnitRowFor("node-a")},
				rows:  []*healthUnitRow{{id: id, node: "node-a", generation: 4, degraded: tc.degraded}},
			}
			w := healthUnitWorker(t, store, map[string]*healthUnitNode{"node-a": node})
			want := 0
			if tc.wantEvent != "" {
				want = 1
			}
			healthUnitRound(t, w, want)
			if len(store.writes) != want {
				t.Fatalf("writes = %+v, want %d", store.writes, want)
			}
			if want == 0 {
				return
			}
			got := store.writes[0]
			fence := db.HealthFence{SandboxID: id, NodeID: "node-a", LifecycleGeneration: 4}
			if got.event != tc.wantEvent || got.reason != tc.wantReason || got.fence != fence {
				t.Fatalf("write = %+v, want %s %q fenced %+v", got, tc.wantEvent, tc.wantReason, fence)
			}
			if got.event == db.EventSandboxDegraded && time.Since(got.since).Abs() > time.Minute {
				t.Fatalf("since = %v, want the node's time of the change", got.since)
			}
			// The next round has nothing left to record.
			healthUnitRound(t, w, 0)
		})
	}
}

// TestWatchHealthNodes: only fresh nodes with the health feature are asked,
// once each, and a node that does not answer does not stop the others.
func TestWatchHealthNodes(t *testing.T) {
	nodes := map[string]*healthUnitNode{}
	store := &healthUnitStore{}
	add := func(row db.Node, err error) {
		sbx := "bx_on_" + row.ID
		n := healthUnitFake(t, row.ID, sbx)
		healthUnitSetHealth(t, n, sbx, nodev1.HealthState_HEALTH_STATE_DEGRADED, "network_unreachable")
		n.err = err
		nodes[row.ID] = n
		store.nodes = append(store.nodes, row)
		store.rows = append(store.rows, &healthUnitRow{id: sbx, node: row.ID})
	}
	noFeature := healthUnitRowFor("node-b")
	noFeature.Features = []string{db.FeatureRawPorts}
	stale := healthUnitRowFor("node-c")
	stale.LastSeenAt = time.Now().Add(-2 * scheduler.DefaultFreshWithin)

	add(healthUnitRowFor("node-a"), errors.New("node away"))
	add(noFeature, nil)
	add(stale, nil)
	add(healthUnitRowFor("node-d"), nil)
	// Listed but not dialable.
	store.nodes = append([]db.Node{healthUnitRowFor("node-0")}, store.nodes...)
	store.rows = append(store.rows, &healthUnitRow{id: "bx_on_node-0", node: "node-0"})

	healthUnitRound(t, healthUnitWorker(t, store, nodes), 1)

	if len(store.writes) != 1 || store.writes[0].fence.SandboxID != "bx_on_node-d" {
		t.Fatalf("writes = %+v, want only the sandbox on node-d", store.writes)
	}
	for id, want := range map[string]int{"node-a": 1, "node-b": 0, "node-c": 0, "node-d": 1} {
		if got := nodes[id].lists; got != want {
			t.Errorf("%s: ListVMs calls = %d, want %d", id, got, want)
		}
	}
}

// TestWatchHealthMovedSandbox: the sandbox resumes while its node is being
// asked; the answer is about the earlier boot and changes nothing.
func TestWatchHealthMovedSandbox(t *testing.T) {
	const id = "bx_moved"
	node := healthUnitFake(t, "node-a", id)
	healthUnitSetHealth(t, node, id, nodev1.HealthState_HEALTH_STATE_DEGRADED, "network_unreachable")
	row := &healthUnitRow{id: id, node: "node-a", generation: 1}
	store := &healthUnitStore{nodes: []db.Node{healthUnitRowFor("node-a")}, rows: []*healthUnitRow{row}}
	node.asked = func() { row.generation = 2 }

	healthUnitRound(t, healthUnitWorker(t, store, map[string]*healthUnitNode{"node-a": node}), 0)
	if row.degraded || len(store.writes) != 0 {
		t.Fatalf("the newer boot was marked: %+v", store.writes)
	}
}

func TestNewRejectsNegativeHealthPoll(t *testing.T) {
	_, err := New(Options{
		Store:      &healthUnitStore{},
		Logger:     hydrQuiet(),
		Dial:       func(string) (NodeClient, io.Closer, error) { return nil, nil, errors.New("unused") },
		HealthPoll: -time.Second,
	})
	if err == nil {
		t.Fatal("a negative HealthPoll was accepted")
	}
}

// TestHealthLoopPolls: the loop runs a round at once and again on every tick,
// and ends with its context.
func TestHealthLoopPolls(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	const id = "bx_loop"
	node := healthUnitFake(t, "node-a", id)
	store := &healthUnitStore{
		nodes: []db.Node{healthUnitRowFor("node-a")},
		rows:  []*healthUnitRow{{id: id, node: "node-a"}},
	}
	node.asked = func() {
		if node.lists == 3 {
			cancel()
		}
	}
	w := healthUnitWorker(t, store, map[string]*healthUnitNode{"node-a": node})
	w.healthPoll = time.Millisecond

	done := make(chan struct{})
	go func() {
		defer close(done)
		w.healthLoop(ctx)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the health loop did not poll three times and stop")
	}
}
