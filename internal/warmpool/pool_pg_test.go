package warmpool

// The pool over PostgreSQL and nodefake nodes: the real store's counting,
// claiming and reservations. The tests skip unless BBRAFT_TEST_DATABASE_URL is
// set (dbtest.Open).

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
)

// poolPGPlacer places on the registered nodes that have room, like the
// scheduler does but without probing.
type poolPGPlacer struct {
	store *db.Store
	fakes map[string]*nodefake.Node
}

func (p *poolPGPlacer) Place(ctx context.Context, req scheduler.PlaceRequest) ([]scheduler.Candidate, error) {
	nodes, err := p.store.NodesWithCapacity(ctx, req.Reserve, time.Minute)
	if err != nil {
		return nil, err
	}
	var out []scheduler.Candidate
	for _, n := range nodes {
		info, _ := p.fakes[n.ID].Info(ctx, &nodev1.InfoRequest{})
		out = append(out, scheduler.Candidate{Node: n, Info: info})
	}
	if len(out) == 0 {
		return nil, scheduler.ErrNoCapacity
	}
	return out, nil
}

type poolPGRig struct {
	store *db.Store
	nodes map[string]*poolRecorder
	fakes map[string]*nodefake.Node
	pool  *Pool
}

// newPoolPGRig registers one node per id: with the features the node reports
// (assign and environment, or neither when a node is named in plain).
func newPoolPGRig(t *testing.T, size map[string]int, plain []string, nodeIDs ...string) *poolPGRig {
	t.Helper()
	store := dbtest.Open(t)
	r := &poolPGRig{store: store, nodes: map[string]*poolRecorder{}, fakes: map[string]*nodefake.Node{}}
	for _, id := range nodeIDs {
		r.fakes[id], r.nodes[id] = poolFakeNode(t, id)
		features := []string{db.FeatureAssign, db.FeatureEnvironment}
		if slicesContains(plain, id) {
			r.fakes[id].DisablePhase5 = true
			features = []string{db.FeatureEnvironment}
		}
		if err := store.UpsertNodeInfo(t.Context(), db.NodeInfo{
			ID: id, CPUModel: "fake", QEMUVersion: "none", DefaultImage: nodefake.Image,
			Capacity: db.Resources{VCPUs: 64, MemoryMiB: 256 << 10}, DiskFreeGiB: 1000,
			SeenAt: time.Now(), Features: features,
		}); err != nil {
			t.Fatal(err)
		}
	}
	var err error
	r.pool, err = New(Options{
		Store: store, Placer: &poolPGPlacer{store: store, fakes: r.fakes}, Logger: slog.New(slog.DiscardHandler),
		Size: size, CreateTimeout: 10 * time.Second,
		Dial: func(id string) (nodev1.NodeClient, io.Closer, error) { return r.nodes[id], io.NopCloser(nil), nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func slicesContains(s []string, v string) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

func (r *poolPGRig) rows(t *testing.T) map[string]db.PoolVM {
	t.Helper()
	list, err := r.store.PoolVMs(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]db.PoolVM{}
	for _, row := range list {
		out[row.ID] = row
	}
	return out
}

func (r *poolPGRig) creates() int {
	n := 0
	for _, c := range r.nodes {
		c.mu.Lock()
		n += len(c.creates)
		c.mu.Unlock()
	}
	return n
}

// invariant: nodes.reserved_* equals the sum of the live sandboxes' and the
// pool rows' reservations, on every node.
func (r *poolPGRig) invariant(t *testing.T) {
	t.Helper()
	rows, err := r.store.Pool().Query(t.Context(), `
		SELECT n.id, n.reserved_vcpus, n.reserved_memory_mib, n.reserved_disk_gib,
			COALESCE((SELECT sum(reserved_vcpus) FROM sandboxes WHERE node_id = n.id), 0)
			  + COALESCE((SELECT sum(reserved_vcpus) FROM pool_vms WHERE node_id = n.id AND state <> 'taken'), 0),
			COALESCE((SELECT sum(reserved_memory_mib) FROM sandboxes WHERE node_id = n.id), 0)
			  + COALESCE((SELECT sum(reserved_memory_mib) FROM pool_vms WHERE node_id = n.id AND state <> 'taken'), 0),
			COALESCE((SELECT sum(reserved_disk_gib) FROM sandboxes WHERE node_id = n.id), 0)
			  + COALESCE((SELECT sum(reserved_disk_gib) FROM pool_vms WHERE node_id = n.id AND state <> 'taken'), 0)
		FROM nodes n`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var v, m, d, sv, sm, sd int64
		if err := rows.Scan(&id, &v, &m, &d, &sv, &sm, &sd); err != nil {
			t.Fatal(err)
		}
		if v != sv || m != sm || d != sd {
			t.Errorf("node %s reserves %d/%d/%d, its sandboxes and pool rows sum to %d/%d/%d", id, v, m, d, sv, sm, sd)
		}
	}
}

func TestPoolPGFillsToTargetAndNoFurther(t *testing.T) {
	r := newPoolPGRig(t, map[string]int{"default": 3, "small": 1}, nil, "node-a", "node-b")
	for range 3 {
		r.pool.RunOnce(t.Context())
	}
	rows := r.rows(t)
	if len(rows) != 4 || r.creates() != 4 {
		t.Fatalf("rows = %d, CreateVM calls = %d, want 4 and 4", len(rows), r.creates())
	}
	for _, row := range rows {
		if row.State != db.PoolReady || row.Image != nodefake.Image || row.MachineID == "" {
			t.Fatalf("row = %+v, want ready with the node's image and a machine id", row)
		}
	}
	r.invariant(t)
}

func TestPoolPGSizeZeroDoesNothing(t *testing.T) {
	r := newPoolPGRig(t, map[string]int{"default": 0}, nil, "node-a")
	r.pool.RunOnce(t.Context())
	if len(r.rows(t)) != 0 || r.creates() != 0 {
		t.Fatalf("rows = %d, CreateVM calls = %d, want none", len(r.rows(t)), r.creates())
	}
	r.invariant(t)
}

// TestPoolPGTwoLoopsNeverExceedTarget: several rounds at once, as several
// lifecycle replicas would run them, make exactly the target.
func TestPoolPGTwoLoopsNeverExceedTarget(t *testing.T) {
	r := newPoolPGRig(t, map[string]int{"default": 4}, nil, "node-a", "node-b")
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { r.pool.RunOnce(t.Context()) })
	}
	wg.Wait()
	if rows := r.rows(t); len(rows) != 4 || r.creates() != 4 {
		t.Fatalf("rows = %d, CreateVM calls = %d, want exactly 4", len(rows), r.creates())
	}
	r.invariant(t)
}

func TestPoolPGNodeWithoutAssignGetsNone(t *testing.T) {
	r := newPoolPGRig(t, map[string]int{"default": 2}, []string{"node-plain"}, "node-plain")
	r.pool.RunOnce(t.Context())
	if len(r.rows(t)) != 0 || r.creates() != 0 {
		t.Fatalf("a node without assign got %d rows, %d CreateVM calls", len(r.rows(t)), r.creates())
	}
	r.invariant(t)
}

// TestPoolPGRecoversAfterACrash: a filler died between the insert and the
// answer. Once its lease ran out the VM that booted becomes ready; a VM that
// never booted is dropped with its reservation. The crashed row is the pool's
// one default VM: with a target of 0 the round's fill would trim the VM its
// recovery just made ready (TrimPoolVMs), and the row would be gone either way.
func TestPoolPGRecoversAfterACrash(t *testing.T) {
	for _, booted := range []bool{true, false} {
		name := "never booted"
		if booted {
			name = "booted"
		}
		t.Run(name, func(t *testing.T) {
			r := newPoolPGRig(t, map[string]int{"default": 1}, nil, "node-a")
			row, err := r.store.InsertPoolVM(t.Context(), db.InsertPoolVMParams{
				ID: "bx_crashed01", NodeID: "node-a", MachineType: "default", Target: 1, Fresh: time.Minute,
				Lease: time.Hour, Token: uuid.NewV7(), Reserve: db.Resources{VCPUs: 4, MemoryMiB: 8192, DiskGiB: 51},
			})
			if err != nil {
				t.Fatal(err)
			}
			if booted {
				if _, err := r.nodes["node-a"].CreateVM(t.Context(), &nodev1.CreateVMRequest{
					SandboxId: row.ID, Pool: true, HoldIngress: true, MachineId: row.MachineID,
					Resources: &nodev1.Resources{Vcpus: 4, MemoryMib: 8192, DiskGib: 51},
				}); err != nil {
					t.Fatal(err)
				}
			}
			// Within the lease nobody touches the row.
			r.pool.RunOnce(t.Context())
			if got := r.rows(t)[row.ID]; got.State != db.PoolCreating {
				t.Fatalf("row is %q inside its lease, want creating", got.State)
			}
			if _, err := r.store.Pool().Exec(t.Context(), `UPDATE pool_vms SET lease_until = now() - interval '1 second'`); err != nil {
				t.Fatal(err)
			}
			r.pool.RunOnce(t.Context())
			got, there := r.rows(t)[row.ID]
			switch {
			case booted && (!there || got.State != db.PoolReady || got.Image != nodefake.Image):
				t.Fatalf("row = %+v, want it ready", got)
			case !booted && there:
				t.Fatalf("row = %+v, want it dropped", got)
			}
			r.invariant(t)
		})
	}
}

// TestPoolPGReplacesStaleImageAndAge: a ready VM whose image is not the node's
// default, or that is older than the max age, is deleted and replaced.
func TestPoolPGReplacesStaleImageAndAge(t *testing.T) {
	for _, tt := range []struct{ name, sql string }{
		{"image", `UPDATE nodes SET default_image = 'newer-image'`},
		{"age", `UPDATE pool_vms SET ready_at = now() - interval '48 hours'`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := newPoolPGRig(t, map[string]int{"default": 1}, nil, "node-a")
			r.pool.RunOnce(t.Context())
			var old string
			for id := range r.rows(t) {
				old = id
			}
			if _, err := r.store.Pool().Exec(t.Context(), tt.sql); err != nil {
				t.Fatal(err)
			}
			r.pool.RunOnce(t.Context())
			if _, there := r.rows(t)[old]; there {
				t.Fatalf("the stale row %s survived", old)
			}
			if _, err := r.nodes["node-a"].GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: old}); err == nil {
				t.Fatal("the stale VM still exists on the node")
			}
			r.invariant(t)
		})
	}
}

// TestPoolPGAllSizesZeroDrains: the same over PostgreSQL, with the reservation
// released and nothing left.
func TestPoolPGAllSizesZeroDrains(t *testing.T) {
	r := newPoolPGRig(t, map[string]int{"default": 2}, nil, "node-a")
	r.pool.RunOnce(t.Context())
	if len(r.rows(t)) != 2 {
		t.Fatalf("rows = %d, want 2", len(r.rows(t)))
	}
	r.pool.size = map[string]int{}
	r.pool.RunOnce(t.Context())
	if rows := r.rows(t); len(rows) != 0 {
		t.Fatalf("rows left = %v", rows)
	}
	r.invariant(t)
}

// TestPoolPGReplacesVMsOfANodeThatLostAssign: a ready VM on a node whose
// features changed after it became ready is deleted, its reservation released.
func TestPoolPGReplacesVMsOfANodeThatLostAssign(t *testing.T) {
	r := newPoolPGRig(t, map[string]int{"default": 1}, nil, "node-a")
	r.pool.RunOnce(t.Context())
	var old string
	for id := range r.rows(t) {
		old = id
	}
	if _, err := r.store.Pool().Exec(t.Context(), `UPDATE nodes SET features = ARRAY['environment']`); err != nil {
		t.Fatal(err)
	}
	r.pool.RunOnce(t.Context())
	if _, there := r.rows(t)[old]; there {
		t.Fatal("the row of a node without assign survived")
	}
	if _, err := r.nodes["node-a"].GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: old}); err == nil {
		t.Fatal("its VM still exists on the node")
	}
	r.invariant(t)
}
