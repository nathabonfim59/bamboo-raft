package lifecycle

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const poolReconcileNode = "pool-node"

// poolReconcileStore serves reconciliation of one node: its pool rows and no
// sandboxes. The embedded nil Store makes any other call panic, failing the
// test.
type poolReconcileStore struct {
	Store

	mu       sync.Mutex
	rows     map[string]db.PoolVM
	dropped  []string
	deleting []string
}

func (s *poolReconcileStore) Nodes(context.Context) ([]db.Node, error) {
	return []db.Node{{ID: poolReconcileNode}}, nil
}

func (s *poolReconcileStore) OpenEvictions(context.Context, string) ([]db.Eviction, error) {
	return nil, nil
}

// KeptMemoryOnNode: these nodes hold no memory snapshots (reconcile reads the
// kept rows before the VM list since the memory erase rules).
func (s *poolReconcileStore) KeptMemoryOnNode(context.Context, string) ([]db.MemorySnapshot, error) {
	return nil, nil
}

// AccessDue: nobody lost the use of a sandbox here.
func (s *poolReconcileStore) AccessDue(context.Context, string, bool, bool, []string) ([]db.Sandbox, error) {
	return nil, nil
}

func (s *poolReconcileStore) SandboxesOnNode(context.Context, string) ([]db.Sandbox, error) {
	return nil, nil
}

func (s *poolReconcileStore) PoolVMsOnNode(context.Context, string) ([]db.PoolVM, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []db.PoolVM
	for _, r := range s.rows {
		out = append(out, r)
	}
	return out, nil
}

func (s *poolReconcileStore) PoolVM(_ context.Context, id string) (db.PoolVM, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row, ok := s.rows[id]
	if !ok {
		return db.PoolVM{}, db.ErrNotFound
	}
	return row, nil
}

func (s *poolReconcileStore) SandboxIDExists(context.Context, string) (bool, error) {
	return false, nil
}

func (s *poolReconcileStore) DropReadyPoolVM(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dropped = append(s.dropped, id)
	delete(s.rows, id)
	return nil
}

func (s *poolReconcileStore) MarkReadyPoolVMDeleting(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deleting = append(s.deleting, id)
	return nil
}

// poolReconcileRig is a worker over a nodefake with a pool-row store.
type poolReconcileRig struct {
	store  *poolReconcileStore
	fake   *nodefake.Node
	client nodev1.NodeClient
	logs   *bytes.Buffer
	worker *Worker
}

func newPoolReconcileRig(t *testing.T, rows ...db.PoolVM) *poolReconcileRig {
	t.Helper()
	fake := nodefake.New(poolReconcileNode, t.TempDir())
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	fake.Register(srv)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///pool",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	client := nodev1.NewNodeClient(conn)

	store := &poolReconcileStore{rows: map[string]db.PoolVM{}}
	for _, r := range rows {
		r.NodeID = poolReconcileNode
		store.rows[r.ID] = r
	}
	logs := &bytes.Buffer{}
	w, err := New(Options{
		Store:  store,
		Logger: slog.New(slog.NewTextHandler(logs, nil)),
		Dial:   func(string) (NodeClient, io.Closer, error) { return client, io.NopCloser(nil), nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	return &poolReconcileRig{store: store, fake: fake, client: client, logs: logs, worker: w}
}

func (r *poolReconcileRig) boot(t *testing.T, id string, pool bool) {
	t.Helper()
	if _, err := r.client.CreateVM(t.Context(), &nodev1.CreateVMRequest{
		SandboxId: id, Pool: pool, HoldIngress: pool,
		Resources: &nodev1.Resources{Vcpus: 1, MemoryMib: 512, DiskGib: 5},
	}); err != nil {
		t.Fatal(err)
	}
}

func (r *poolReconcileRig) exists(id string) bool {
	_, err := r.client.GetVM(context.Background(), &nodev1.GetVMRequest{SandboxId: id})
	return err == nil
}

func TestReconcilePoolVMs(t *testing.T) {
	for _, tt := range []struct {
		name  string
		rows  []db.PoolVM
		vms   map[string]bool // id → pool flag
		fail  string          // a VM to fail
		check func(t *testing.T, r *poolReconcileRig)
	}{
		{
			name: "a pool VM with a ready row is not unknown and is kept",
			rows: []db.PoolVM{{ID: "bx_ready0001", State: db.PoolReady}},
			vms:  map[string]bool{"bx_ready0001": true},
			check: func(t *testing.T, r *poolReconcileRig) {
				if !r.exists("bx_ready0001") || len(r.store.dropped)+len(r.store.deleting) != 0 {
					t.Fatalf("the ready VM was touched: dropped %v, deleting %v", r.store.dropped, r.store.deleting)
				}
			},
		},
		{
			name: "a pool VM whose row is taken is left alone",
			rows: []db.PoolVM{{ID: "bx_taken0001", State: db.PoolTaken}},
			vms:  map[string]bool{"bx_taken0001": true},
			check: func(t *testing.T, r *poolReconcileRig) {
				if !r.exists("bx_taken0001") || len(r.store.dropped)+len(r.store.deleting) != 0 || len(r.store.rows) != 1 {
					t.Fatalf("the taken VM or its row was touched: dropped %v, deleting %v", r.store.dropped, r.store.deleting)
				}
			},
		},
		{
			name: "a pool VM with a creating row is left to the pool",
			rows: []db.PoolVM{{ID: "bx_creat0001", State: db.PoolCreating}},
			vms:  map[string]bool{"bx_creat0001": true},
			check: func(t *testing.T, r *poolReconcileRig) {
				if !r.exists("bx_creat0001") {
					t.Fatal("the VM of a creating row was deleted")
				}
			},
		},
		{
			name: "a pool VM without a row is deleted",
			vms:  map[string]bool{"bx_orphan001": true},
			check: func(t *testing.T, r *poolReconcileRig) {
				if r.exists("bx_orphan001") {
					t.Fatal("the pool VM without a row is still there")
				}
			},
		},
		{
			name: "an ordinary unknown VM is still preserved",
			vms:  map[string]bool{"bx_stranger1": false},
			check: func(t *testing.T, r *poolReconcileRig) {
				if !r.exists("bx_stranger1") {
					t.Fatal("an unknown non-pool VM was deleted")
				}
				if !strings.Contains(r.logs.String(), "unknown VM preserved") {
					t.Fatal("no unknown-VM line for a VM that is not a pool VM")
				}
			},
		},
		{
			name: "a ready row whose VM is missing is dropped",
			rows: []db.PoolVM{{ID: "bx_missing01", State: db.PoolReady}},
			check: func(t *testing.T, r *poolReconcileRig) {
				if len(r.store.dropped) != 1 || r.store.dropped[0] != "bx_missing01" {
					t.Fatalf("dropped rows = %v, want bx_missing01", r.store.dropped)
				}
			},
		},
		{
			name: "a creating row without a VM is not dropped here",
			rows: []db.PoolVM{{ID: "bx_creat0002", State: db.PoolCreating}},
			check: func(t *testing.T, r *poolReconcileRig) {
				if len(r.store.dropped) != 0 {
					t.Fatalf("dropped rows = %v, want none: the pool's own loop decides", r.store.dropped)
				}
			},
		},
		{
			name: "a ready row whose VM failed is marked for deletion",
			rows: []db.PoolVM{{ID: "bx_failed001", State: db.PoolReady}},
			vms:  map[string]bool{"bx_failed001": true},
			fail: "bx_failed001",
			check: func(t *testing.T, r *poolReconcileRig) {
				if len(r.store.deleting) != 1 || r.store.deleting[0] != "bx_failed001" {
					t.Fatalf("marked deleting = %v, want bx_failed001", r.store.deleting)
				}
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := newPoolReconcileRig(t, tt.rows...)
			for id, pool := range tt.vms {
				r.boot(t, id, pool)
			}
			if tt.fail != "" && !r.fake.Fail(tt.fail, "boom") {
				t.Fatal("could not fail the VM")
			}
			r.worker.reconcileVMs(t.Context())
			tt.check(t, r)
		})
	}
}

// TestReconcilePoolVMWithRowNeverUnknown covers the line that matters: a pool
// VM with a row, in every state, never produces the "unknown VM" log.
func TestReconcilePoolVMWithRowNeverUnknown(t *testing.T) {
	for _, state := range []string{db.PoolCreating, db.PoolReady, db.PoolTaken, db.PoolDeleting} {
		t.Run(state, func(t *testing.T) {
			r := newPoolReconcileRig(t, db.PoolVM{ID: "bx_withrow01", State: state})
			r.boot(t, "bx_withrow01", true)
			r.worker.reconcileVMs(t.Context())
			if strings.Contains(r.logs.String(), "unknown VM") {
				t.Fatalf("log line for a pool VM with a row:\n%s", r.logs.String())
			}
			if !r.exists("bx_withrow01") {
				t.Fatal("the VM was deleted")
			}
		})
	}
}
