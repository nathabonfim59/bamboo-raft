package lifecycle

// The M1 review fixes of the warm pool's lifecycle side: reconciliation never
// deletes a VM a create has just taken (reconcile.go), and a create's yielded
// pool VMs are deleted even when their rows were dropped meanwhile
// (pool_take.go). Unit tests over nodefake and a store double; helpers carry
// the m1fix prefix.

import (
	"bytes"
	"context"
	"errors"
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

const m1fixNode = "m1fix-node"

// m1fixStore is a node's pool rows and sandbox rows. beforeSecondRead runs
// once, after the first of the two node reads (pool rows, sandboxes) and
// before the second, whichever order reconciliation reads them in: a take
// and its job commit there. onPoolVM runs at every PoolVM read. The embedded
// nil Store makes any other call panic, failing the test.
type m1fixStore struct {
	Store

	mu               sync.Mutex
	rows             map[string]db.PoolVM
	sandboxes        map[string]db.Sandbox
	nodeReads        int
	beforeSecondRead func()
	onPoolVM         func(id string)
	poolVMErr        error
	droppedYielded   []string
}

func (s *m1fixStore) nodeRead() {
	s.mu.Lock()
	s.nodeReads++
	n, hook := s.nodeReads, s.beforeSecondRead
	s.mu.Unlock()
	if n == 2 && hook != nil {
		hook()
	}
}

func (s *m1fixStore) Nodes(context.Context) ([]db.Node, error) {
	return []db.Node{{ID: m1fixNode}}, nil
}

func (s *m1fixStore) OpenEvictions(context.Context, string) ([]db.Eviction, error) {
	return nil, nil
}

// KeptMemoryOnNode: these nodes hold no memory snapshots (reconcile reads the
// kept rows before the VM list since the memory erase rules).
func (s *m1fixStore) KeptMemoryOnNode(context.Context, string) ([]db.MemorySnapshot, error) {
	return nil, nil
}

// AccessDue: nobody lost the use of a sandbox here.
func (s *m1fixStore) AccessDue(context.Context, string, bool, bool, []string) ([]db.Sandbox, error) {
	return nil, nil
}

func (s *m1fixStore) SandboxesOnNode(context.Context, string) ([]db.Sandbox, error) {
	s.nodeRead()
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []db.Sandbox
	for _, sbx := range s.sandboxes {
		out = append(out, sbx)
	}
	return out, nil
}

func (s *m1fixStore) PoolVMsOnNode(context.Context, string) ([]db.PoolVM, error) {
	s.nodeRead()
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []db.PoolVM
	for _, r := range s.rows {
		out = append(out, r)
	}
	return out, nil
}

func (s *m1fixStore) PoolVM(_ context.Context, id string) (db.PoolVM, error) {
	if s.onPoolVM != nil {
		s.onPoolVM(id)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.poolVMErr != nil {
		return db.PoolVM{}, s.poolVMErr
	}
	row, ok := s.rows[id]
	if !ok {
		return db.PoolVM{}, db.ErrNotFound
	}
	return row, nil
}

func (s *m1fixStore) SandboxIDExists(_ context.Context, id string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.sandboxes[id]
	return ok, nil
}

func (s *m1fixStore) DropYieldedPoolVM(_ context.Context, id, nodeID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if row, ok := s.rows[id]; ok && row.NodeID == nodeID && row.State == db.PoolDeleting {
		delete(s.rows, id)
	}
	s.droppedYielded = append(s.droppedYielded, id)
	return nil
}

// m1fixRig is a worker over a nodefake with an m1fixStore; deletes counts
// the worker's DeleteVM calls.
type m1fixRig struct {
	store   *m1fixStore
	fake    *nodefake.Node
	client  nodev1.NodeClient
	logs    *bytes.Buffer
	worker  *Worker
	mu      sync.Mutex
	deletes []string
}

// m1fixClient records the worker's DeleteVM calls.
type m1fixClient struct {
	nodev1.NodeClient
	rig *m1fixRig
}

func (c m1fixClient) DeleteVM(ctx context.Context, in *nodev1.DeleteVMRequest, opts ...grpc.CallOption) (*nodev1.DeleteVMResponse, error) {
	c.rig.mu.Lock()
	c.rig.deletes = append(c.rig.deletes, in.GetSandboxId())
	c.rig.mu.Unlock()
	return c.NodeClient.DeleteVM(ctx, in, opts...)
}

func newM1fixRig(t *testing.T) *m1fixRig {
	t.Helper()
	fake := nodefake.New(m1fixNode, t.TempDir())
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	fake.Register(srv)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///m1fix",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	r := &m1fixRig{
		store:  &m1fixStore{rows: map[string]db.PoolVM{}, sandboxes: map[string]db.Sandbox{}},
		fake:   fake,
		client: nodev1.NewNodeClient(conn),
		logs:   &bytes.Buffer{},
	}
	r.worker, err = New(Options{
		Store:  r.store,
		Logger: slog.New(slog.NewTextHandler(r.logs, nil)),
		Dial: func(string) (NodeClient, io.Closer, error) {
			return m1fixClient{NodeClient: r.client, rig: r}, io.NopCloser(nil), nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func (r *m1fixRig) boot(t *testing.T, id string, pool bool) {
	t.Helper()
	if _, err := r.client.CreateVM(context.Background(), &nodev1.CreateVMRequest{
		SandboxId: id, Pool: pool, HoldIngress: pool,
		Resources: &nodev1.Resources{Vcpus: 1, MemoryMib: 512, DiskGib: 5},
	}); err != nil {
		t.Fatal(err)
	}
}

func (r *m1fixRig) exists(id string) bool {
	_, err := r.client.GetVM(context.Background(), &nodev1.GetVMRequest{SandboxId: id})
	return err == nil
}

func (r *m1fixRig) deleted() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.deletes...)
}

// m1fixTake commits a take of the pool VM id (the sandbox row of the same id
// appears) and the end of its job: the row is dropped after AssignVM, or after
// the fallback deleted the VM and created the sandbox's own.
func (r *m1fixRig) m1fixTake(t *testing.T, id string, fallback bool) {
	t.Helper()
	r.store.mu.Lock()
	node := m1fixNode
	r.store.sandboxes[id] = db.Sandbox{ID: id, NodeID: &node, State: db.StateProvisioning}
	delete(r.store.rows, id)
	r.store.mu.Unlock()
	if fallback {
		if _, err := r.client.DeleteVM(context.Background(), &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
			t.Error(err)
		}
		r.boot(t, id, false)
		return
	}
	if _, err := r.client.AssignVM(context.Background(), &nodev1.AssignVMRequest{
		SandboxId: id, Hostname: strings.ReplaceAll(id, "_", "-"),
	}); err != nil {
		t.Error(err)
	}
}

// TestM1fixReconcileKeepsATakenPoolVM: a take that commits between
// reconciliation's two reads of the node's rows, and whose job then assigns
// the VM or falls back to a new one, leaves the VM alone: the pool VM the
// node listed is the new sandbox's.
func TestM1fixReconcileKeepsATakenPoolVM(t *testing.T) {
	for _, tc := range []struct {
		name     string
		fallback bool
	}{
		{"take then AssignVM", false},
		{"take then fallback", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newM1fixRig(t)
			const id = "bx_taken0001"
			r.store.rows[id] = db.PoolVM{ID: id, NodeID: m1fixNode, State: db.PoolReady}
			r.boot(t, id, true)
			r.store.beforeSecondRead = func() { r.m1fixTake(t, id, tc.fallback) }
			r.worker.reconcileVMs(t.Context())
			if !r.exists(id) {
				t.Fatalf("the taken VM was deleted (DeleteVM calls %v)", r.deleted())
			}
			if got := r.deleted(); len(got) != 0 {
				t.Fatalf("DeleteVM calls %v, want none", got)
			}
		})
	}
}

// TestM1fixOrphanPoolVMReChecked: a pool VM in neither list is deleted only
// when, right before DeleteVM, it still has no pool row, no sandbox row, and
// the node still calls it a pool VM. Any doubt keeps it.
func TestM1fixOrphanPoolVMReChecked(t *testing.T) {
	const id = "bx_orphan001"
	for _, tc := range []struct {
		name string
		// at runs at the re-check's PoolVM read.
		at       func(t *testing.T, r *m1fixRig)
		poolErr  error
		wantKept bool
	}{
		{name: "nothing changed: deleted"},
		{
			name: "a pool row appeared", wantKept: true,
			at: func(t *testing.T, r *m1fixRig) {
				r.store.mu.Lock()
				r.store.rows[id] = db.PoolVM{ID: id, NodeID: m1fixNode, State: db.PoolTaken}
				r.store.mu.Unlock()
			},
		},
		{
			name: "a sandbox row appeared", wantKept: true,
			at: func(t *testing.T, r *m1fixRig) {
				r.store.mu.Lock()
				r.store.sandboxes[id] = db.Sandbox{ID: id, State: db.StateProvisioning}
				r.store.mu.Unlock()
			},
		},
		{
			name: "the node assigned it", wantKept: true,
			at: func(t *testing.T, r *m1fixRig) {
				if _, err := r.client.AssignVM(context.Background(), &nodev1.AssignVMRequest{
					SandboxId: id, Hostname: "bx-orphan001",
				}); err != nil {
					t.Error(err)
				}
			},
		},
		{name: "the pool row read failed", poolErr: errors.New("db down"), wantKept: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newM1fixRig(t)
			r.boot(t, id, true)
			r.store.poolVMErr = tc.poolErr
			if tc.at != nil {
				var once sync.Once
				r.store.onPoolVM = func(string) { once.Do(func() { tc.at(t, r) }) }
			}
			r.worker.reconcileVMs(t.Context())
			if got := r.exists(id); got != tc.wantKept {
				t.Fatalf("VM kept = %v, want %v (DeleteVM calls %v)\n%s", got, tc.wantKept, r.deleted(), r.logs)
			}
		})
	}
}

// TestM1fixDeleteYielded: the create's yielded pool VMs are deleted whether
// their rows are still there or were dropped meanwhile (disk pressure drops a
// live node's deleting rows); an id that is a sandbox's is never deleted, and
// a row in another state or on another node is left alone.
func TestM1fixDeleteYielded(t *testing.T) {
	const id = "bx_yield0001"
	for _, tc := range []struct {
		name        string
		row         *db.PoolVM
		sandbox     bool
		wantDeleted bool
		wantDropped bool
	}{
		{name: "row deleting on this node", row: &db.PoolVM{ID: id, NodeID: m1fixNode, State: db.PoolDeleting},
			wantDeleted: true, wantDropped: true},
		{name: "row dropped meanwhile", wantDeleted: true},
		{name: "a sandbox's id", sandbox: true},
		{name: "row on another node", row: &db.PoolVM{ID: id, NodeID: "other", State: db.PoolDeleting}},
		{name: "row ready", row: &db.PoolVM{ID: id, NodeID: m1fixNode, State: db.PoolReady}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newM1fixRig(t)
			r.boot(t, id, true)
			if tc.row != nil {
				r.store.rows[id] = *tc.row
			}
			if tc.sandbox {
				r.store.sandboxes[id] = db.Sandbox{ID: id}
			}
			client := m1fixClient{NodeClient: r.client, rig: r}
			if err := r.worker.deleteYielded(t.Context(), client, m1fixNode, []string{id}); err != nil {
				t.Fatal(err)
			}
			if gone := !r.exists(id); gone != tc.wantDeleted {
				t.Fatalf("VM deleted = %v, want %v (DeleteVM calls %v)", gone, tc.wantDeleted, r.deleted())
			}
			if dropped := len(r.store.droppedYielded) == 1; dropped != tc.wantDropped {
				t.Fatalf("row dropped = %v, want %v", dropped, tc.wantDropped)
			}
		})
	}
}
