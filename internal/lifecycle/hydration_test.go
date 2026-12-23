package lifecycle

// Unit tests of the hydration watcher's matching and of the FAILED-VM
// reason, against an in-memory Store and node client (no PostgreSQL).

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// hydrUnitStore implements only the watcher's store calls. The embedded nil
// Store makes any other call panic, failing the test.
type hydrUnitStore struct {
	Store

	mu     sync.Mutex
	cands  []db.HydrationCandidate
	marks  []db.MarkHydratedParams
	result map[string]bool // sandbox id → MarkHydrated's answer (default true)
}

func (s *hydrUnitStore) HydrationCandidates(context.Context) ([]db.HydrationCandidate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.cands), nil
}

func (s *hydrUnitStore) MarkHydrated(_ context.Context, p db.MarkHydratedParams) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.marks = append(s.marks, p)
	if ok, set := s.result[p.SandboxID]; set {
		return ok, nil
	}
	return true, nil
}

// hydrUnitNode answers ListVMs from a fixed inventory and counts the calls.
// The embedded nil client makes any other call panic.
type hydrUnitNode struct {
	nodev1.NodeClient

	mu    sync.Mutex
	vms   []*nodev1.VM
	err   error
	lists int
}

func (n *hydrUnitNode) ListVMs(context.Context, *nodev1.ListVMsRequest, ...grpc.CallOption) (*nodev1.ListVMsResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.lists++
	if n.err != nil {
		return nil, n.err
	}
	return &nodev1.ListVMsResponse{Vms: n.vms}, nil
}

// hydrQuiet is a logger that drops everything.
func hydrQuiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

type hydrNopCloser struct{}

func (hydrNopCloser) Close() error { return nil }

func hydrVM(id, manifest string, hydrated bool, atMs int64) *nodev1.VM {
	return &nodev1.VM{
		SandboxId:    id,
		State:        nodev1.VMState_VM_STATE_READY,
		FromManifest: manifest,
		Hydration:    &nodev1.Hydration{Hydrated: hydrated, HydratedAtUnixMs: atMs},
	}
}

// TestWatchHydrationMatching: one ListVMs per node with candidates; only a
// hydrated VM of the same sandbox and the restore source's manifest is
// marked, with the candidate's node, generation, source and the VM's time; a
// node that does not answer is skipped; a mark the store declines is not
// counted.
func TestWatchHydrationMatching(t *testing.T) {
	own := uuid.NewV7()
	src := uuid.NewV7()
	at := time.UnixMilli(time.Now().UnixMilli())
	cand := func(id, node string, gen int64) db.HydrationCandidate {
		return db.HydrationCandidate{
			Owner: own, SandboxID: id, NodeID: node, LifecycleGeneration: gen,
			SourceGenerationID: src, ManifestKey: "chains/c/manifests/" + id,
		}
	}
	store := &hydrUnitStore{
		cands: []db.HydrationCandidate{
			cand("bx_hydrated", "node-1", 3),
			cand("bx_pending", "node-1", 1),
			cand("bx_othermanifest", "node-1", 1),
			cand("bx_absent", "node-1", 1),
			cand("bx_notime", "node-2", 1),
			cand("bx_declined", "node-2", 2),
			cand("bx_unreachable", "node-3", 1),
		},
		result: map[string]bool{"bx_declined": false},
	}
	nodes := map[string]*hydrUnitNode{
		"node-1": {vms: []*nodev1.VM{
			hydrVM("bx_hydrated", "chains/c/manifests/bx_hydrated", true, at.UnixMilli()),
			hydrVM("bx_pending", "chains/c/manifests/bx_pending", false, 0),
			hydrVM("bx_othermanifest", "chains/c/manifests/other", true, at.UnixMilli()),
			hydrVM("bx_unlisted", "chains/c/manifests/bx_unlisted", true, at.UnixMilli()),
		}},
		"node-2": {vms: []*nodev1.VM{
			hydrVM("bx_notime", "chains/c/manifests/bx_notime", true, 0),
			hydrVM("bx_declined", "chains/c/manifests/bx_declined", true, at.UnixMilli()),
		}},
		"node-3": {err: errors.New("node away")},
		"node-4": {}, // no candidates: never asked
	}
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
	marked, err := w.WatchHydrationOnce(t.Context())
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	if marked != 1 {
		t.Fatalf("marked = %d, want 1", marked)
	}
	for id, want := range map[string]int{"node-1": 1, "node-2": 1, "node-3": 1, "node-4": 0} {
		if got := nodes[id].lists; got != want {
			t.Errorf("%s ListVMs calls = %d, want %d", id, got, want)
		}
	}
	want := []db.MarkHydratedParams{
		{Owner: own, SandboxID: "bx_hydrated", NodeID: "node-1", LifecycleGeneration: 3, SourceGenerationID: src, HydratedAt: at},
		{Owner: own, SandboxID: "bx_declined", NodeID: "node-2", LifecycleGeneration: 2, SourceGenerationID: src, HydratedAt: at},
	}
	if len(store.marks) != len(want) {
		t.Fatalf("marks = %+v, want %+v", store.marks, want)
	}
	for i := range want {
		g, w := store.marks[i], want[i]
		if g.Owner != w.Owner || g.SandboxID != w.SandboxID || g.NodeID != w.NodeID ||
			g.LifecycleGeneration != w.LifecycleGeneration || g.SourceGenerationID != w.SourceGenerationID ||
			!g.HydratedAt.Equal(w.HydratedAt) {
			t.Errorf("mark %d = %+v, want %+v", i, g, w)
		}
	}

	// No candidates: no node is asked at all.
	store.mu.Lock()
	store.cands = nil
	store.mu.Unlock()
	if n, err := w.WatchHydrationOnce(t.Context()); err != nil || n != 0 {
		t.Fatalf("empty round = %d, %v", n, err)
	}
	if got := nodes["node-1"].lists; got != 1 {
		t.Fatalf("node-1 asked again without candidates: %d calls", got)
	}
}

// TestVMHydrated: a VM is hydrated only when its hydration says so; a
// missing hydration is not hydrated.
func TestVMHydrated(t *testing.T) {
	for _, tc := range []struct {
		name   string
		vm     *nodev1.VM
		want   bool
		wantMs int64
	}{
		{name: "nil vm", vm: nil},
		{name: "no hydration", vm: &nodev1.VM{}},
		{name: "lazy", vm: hydrVM("bx", "m", false, 0)},
		{name: "hydrated", vm: hydrVM("bx", "m", true, 1234), want: true, wantMs: 1234},
		{name: "hydrated without time", vm: hydrVM("bx", "m", true, 0), want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, at := vmHydrated(tc.vm)
			if got != tc.want {
				t.Fatalf("hydrated = %v, want %v", got, tc.want)
			}
			if tc.wantMs == 0 && !at.IsZero() || tc.wantMs != 0 && at.UnixMilli() != tc.wantMs {
				t.Fatalf("at = %v, want %d ms", at, tc.wantMs)
			}
		})
	}
}

// TestFailedVMReason: a pending restore's VM that failed naming hydration is
// hydration_failed; anything else stays vm_failed.
func TestFailedVMReason(t *testing.T) {
	for _, tc := range []struct {
		name    string
		pending bool
		err     string
		want    string
	}{
		{name: "pending hydration error", pending: true, err: "hydration: object store unreachable", want: "hydration_failed"},
		{name: "pending upper case", pending: true, err: "Hydration failed after 10m", want: "hydration_failed"},
		{name: "pending other error", pending: true, err: "qemu exited", want: "vm_failed"},
		{name: "hydrated sandbox", pending: false, err: "hydration: late failure", want: "vm_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := failedVMReason(db.Sandbox{HydrationPending: tc.pending},
				&nodev1.VM{State: nodev1.VMState_VM_STATE_FAILED, Error: tc.err})
			if got != tc.want {
				t.Fatalf("reason = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestKeptReason: an error row keeps its recorded reason whatever its VM does
// now; otherwise only a VM that is off is vm_stopped.
func TestKeptReason(t *testing.T) {
	failed := &nodev1.VM{State: nodev1.VMState_VM_STATE_FAILED, Error: "hydration: store unreachable"}
	stopped := &nodev1.VM{State: nodev1.VMState_VM_STATE_STOPPED}
	running := &nodev1.VM{State: nodev1.VMState_VM_STATE_READY}
	for _, tc := range []struct {
		name   string
		state  db.SandboxState
		reason string
		vm     *nodev1.VM
		want   string
	}{
		{"ready, VM failed", db.StateReady, "", failed, "hydration_failed"},
		{"ready, VM off", db.StateReady, "", stopped, "vm_stopped"},
		{"ready row with an old reason", db.StateReady, "boot_failed", stopped, "vm_stopped"},
		{"error, VM running", db.StateError, "vm_failed", running, "vm_failed"},
		{"error, VM off", db.StateError, "vm_failed", stopped, "vm_failed"},
		{"error, another reason", db.StateError, "node_lost", running, "node_lost"},
		{"error, VM failed since", db.StateError, "vm_missing", failed, "vm_missing"},
		{"error without a reason, VM off", db.StateError, "", stopped, "vm_stopped"},
		{"error without a reason, VM running", db.StateError, "", running, "vm_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sbx := db.Sandbox{State: tc.state, ErrorReason: tc.reason, HydrationPending: true}
			if got := keptReason(sbx, tc.vm); got != tc.want {
				t.Fatalf("reason = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestNewRejectsNegativeHydrationPoll: a negative poll is refused; zero
// selects the default.
func TestNewRejectsNegativeHydrationPoll(t *testing.T) {
	dial := func(string) (NodeClient, io.Closer, error) { return nil, nil, errors.New("not used") }
	if _, err := New(Options{Store: &hydrUnitStore{}, Dial: dial, Logger: hydrQuiet(), HydrationPoll: -time.Second}); err == nil {
		t.Fatal("negative hydration poll accepted")
	}
	w, err := New(Options{Store: &hydrUnitStore{}, Dial: dial, Logger: hydrQuiet()})
	if err != nil {
		t.Fatal(err)
	}
	if w.hydrationPoll != DefaultHydrationPoll {
		t.Fatalf("hydration poll = %s, want %s", w.hydrationPoll, DefaultHydrationPoll)
	}
}
