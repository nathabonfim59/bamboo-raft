package scheduler

// Rebalancing (-lifecycle.rebalance) against an in-memory store that models
// node disk reservations, safe stopped disks, the eviction row recheck and
// the per-sandbox guard. No PostgreSQL: the SQL itself (candidate safety,
// the eviction transaction) is covered by the db and integration tests.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// rbStore is an in-memory node inventory with stopped disks. A node's free
// disk is total - reserved; evicting a disk releases its reservation. It
// implements Store and RebalanceStore and counts every rebalancing call.
type rbStore struct {
	startNeeds
	mu      sync.Mutex
	nodes   map[string]*db.Node
	disks   map[string][]db.Sandbox // safe stopped disks by node, oldest stop first
	unsafe  map[string][]db.Sandbox // stopped disks the real candidate query never lists
	evicted []string                // "<node>/<sandbox>" in order
	created []db.CreateSandboxParams
	busy    map[string]bool  // sandbox id -> guard held elsewhere
	gone    map[string]error // sandbox id -> EvictSandboxDisk answer (a lost race)

	candidateCalls, computeCalls, guardCalls int
}

func newRBStore() *rbStore {
	return &rbStore{
		nodes: map[string]*db.Node{}, disks: map[string][]db.Sandbox{}, unsafe: map[string][]db.Sandbox{},
		busy: map[string]bool{}, gone: map[string]error{},
	}
}

// node adds a node with total resources whose disk is reserved by the given
// safe stopped disks (GiB each, oldest stop first) plus extraReserved GiB
// held by something else.
func (s *rbStore) node(id string, vcpus uint32, memMiB, diskGiB, extraReserved uint64, safe ...uint64) {
	n := &db.Node{
		ID: id, ObjectStoreOK: true,
		Total:    db.Resources{VCPUs: vcpus, MemoryMiB: memMiB, DiskGiB: diskGiB},
		Reserved: db.Resources{DiskGiB: extraReserved},
	}
	owner := uuid.NewV7()
	for i, g := range safe {
		sbx := rbDisk(owner, fmt.Sprintf("bx_%s_%d", id, i), id, g)
		s.disks[id] = append(s.disks[id], sbx)
		n.Reserved.DiskGiB += g
	}
	s.nodes[id] = n
}

// rbDisk is an archived sandbox keeping a disk of gib GiB on node.
func rbDisk(owner uuid.UUID, id, node string, gib uint64) db.Sandbox {
	return db.Sandbox{
		ID: id, OwnerID: owner, State: db.StateArchived, Version: 3,
		NodeID: new(node), DiskNodeID: new(node), Reserved: db.Resources{DiskGiB: gib},
	}
}

func (s *rbStore) freeMiB(id string) uint64 {
	n := s.nodes[id]
	return (n.Total.DiskGiB - min(n.Reserved.DiskGiB, n.Total.DiskGiB)) * 1024
}

func (s *rbStore) sorted() []db.Node {
	var out []db.Node
	for _, id := range slices.Sorted(maps.Keys(s.nodes)) {
		out = append(out, *s.nodes[id])
	}
	return out
}

func (s *rbStore) NodesWithCapacity(_ context.Context, need db.Resources, _ time.Duration) ([]db.Node, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []db.Node
	for _, n := range s.sorted() {
		if f := n.Free(); f.VCPUs >= need.VCPUs && f.MemoryMiB >= need.MemoryMiB && f.DiskGiB >= need.DiskGiB {
			out = append(out, n)
		}
	}
	return out, nil
}

func (s *rbStore) NodesWithComputeRoom(_ context.Context, need db.Resources, _ time.Duration) ([]db.Node, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.computeCalls++
	var out []db.Node
	for _, n := range s.sorted() {
		if f := n.Free(); f.VCPUs >= need.VCPUs && f.MemoryMiB >= need.MemoryMiB {
			out = append(out, n)
		}
	}
	return out, nil
}

func (s *rbStore) DiskPressureCandidates(_ context.Context, nodeID string, _ int) ([]db.Sandbox, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.candidateCalls++
	return slices.Clone(s.disks[nodeID]), nil
}

func (s *rbStore) AcquireEvictionGuard(_ context.Context, _ uuid.UUID, id string) (func(), error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.guardCalls++
	if s.busy[id] {
		return nil, context.DeadlineExceeded // the bounded wait ran out
	}
	return func() {}, nil
}

func (s *rbStore) SandboxAny(_ context.Context, _ uuid.UUID, id string) (db.Sandbox, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, list := range s.disks {
		for _, sbx := range list {
			if sbx.ID == id {
				return sbx, nil
			}
		}
	}
	return db.Sandbox{}, db.ErrNotFound
}

// EvictSandboxDisk rechecks the row like the store: a disk no longer on the
// node is ErrConflict. Reason must be rebalance here.
func (s *rbStore) EvictSandboxDisk(_ context.Context, p db.DiskPressureParams) (db.Sandbox, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p.Reason != db.RebalanceReason {
		return db.Sandbox{}, fmt.Errorf("reason %q, want %q", p.Reason, db.RebalanceReason)
	}
	if err := s.gone[p.SandboxID]; err != nil {
		return db.Sandbox{}, err
	}
	i := slices.IndexFunc(s.disks[p.Node], func(x db.Sandbox) bool { return x.ID == p.SandboxID })
	if i < 0 {
		return db.Sandbox{}, db.ErrConflict
	}
	sbx := s.disks[p.Node][i]
	s.disks[p.Node] = slices.Delete(s.disks[p.Node], i, i+1)
	n := s.nodes[p.Node]
	n.Reserved.DiskGiB -= sbx.Reserved.DiskGiB
	s.evicted = append(s.evicted, p.Node+"/"+p.SandboxID)
	return sbx, nil
}

func (s *rbStore) MarkEvictionDone(context.Context, string, string) error { return nil }

func (s *rbStore) CreateSandbox(_ context.Context, p db.CreateSandboxParams) (db.CreateSandboxResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := s.nodes[p.NodeID]
	if f := n.Free(); f.VCPUs < p.Reserve.VCPUs || f.MemoryMiB < p.Reserve.MemoryMiB || f.DiskGiB < p.Reserve.DiskGiB {
		return db.CreateSandboxResult{}, db.ErrNoCapacity
	}
	n.Reserved.VCPUs += p.Reserve.VCPUs
	n.Reserved.MemoryMiB += p.Reserve.MemoryMiB
	n.Reserved.DiskGiB += p.Reserve.DiskGiB
	s.created = append(s.created, p)
	return db.CreateSandboxResult{Sandbox: db.Sandbox{ID: p.ID, OwnerID: p.Owner, NodeID: new(p.NodeID)}}, nil
}

func (s *rbStore) CreateSandboxes(context.Context, []db.CreateSandboxParams) ([]db.CreateSandboxResult, error) {
	return nil, errors.New("rbStore: batch creates must not reach the store here")
}

func (s *rbStore) ReplayCreateSandbox(context.Context, uuid.UUID, string, []byte) (db.CreateSandboxResult, bool, error) {
	return db.CreateSandboxResult{}, false, nil
}

func (s *rbStore) ReplayCreateSandboxBatch(context.Context, uuid.UUID, string, []byte) ([]db.CreateSandboxResult, bool, error) {
	return nil, false, nil
}

func (s *rbStore) Sandbox(context.Context, uuid.UUID, string) (db.Sandbox, error) {
	return db.Sandbox{}, db.ErrNotFound
}

func (s *rbStore) AcceptSandboxResume(context.Context, db.ResumeParams) (db.ResumeAcceptance, error) {
	return db.ResumeAcceptance{}, db.ErrInvalidState
}

// rbNode answers Info from the store's live numbers: it offers the node's
// total vCPUs and memory less what is reserved, and its free disk.
type rbNode struct {
	s  *rbStore
	id string
}

func (n rbNode) Info(context.Context, *nodev1.InfoRequest, ...grpc.CallOption) (*nodev1.InfoResponse, error) {
	n.s.mu.Lock()
	defer n.s.mu.Unlock()
	node := n.s.nodes[n.id]
	f := node.Free()
	return &nodev1.InfoResponse{
		NodeId: n.id, Vcpus: f.VCPUs, MemoryMib: f.MemoryMiB, DiskFreeMib: n.s.freeMiB(n.id),
		Images: []*nodev1.Image{{Id: "img-1"}},
	}, nil
}

// rbEvictor records DeleteVM calls; failing ids answer an error.
type rbEvictor struct {
	mu    sync.Mutex
	calls []string
	fail  map[string]bool
}

func (e *rbEvictor) DeleteVM(_ context.Context, nodeID, sandboxID string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls = append(e.calls, nodeID+"/"+sandboxID)
	if e.fail[sandboxID] {
		return errors.New("node unreachable")
	}
	return nil
}

// rbScheduler wires a scheduler over store; rebalance turns the feature on
// (the store and the evictor), off by default as in the server.
func rbScheduler(t *testing.T, store *rbStore, evictor *rbEvictor, rebalance bool) (*Scheduler, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	opts := Options{
		Store: store,
		Dial: func(id string) (NodeClient, io.Closer, error) {
			return rbNode{s: store, id: id}, io.NopCloser(nil), nil
		},
		Log:          slog.New(slog.NewTextHandler(&buf, nil)),
		FreshWithin:  time.Minute,
		ProbeTimeout: time.Second,
	}
	if rebalance {
		opts.RebalanceStore = store
		opts.Evictor = evictor
	}
	s, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	return s, &buf
}

// rbNeed is the machine of the create under test: 10 GiB of disk.
var rbNeed = db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 10}

func rbAdmit(failFast bool) AdmitRequest {
	return AdmitRequest{ID: "bx_new", Owner: uuid.NewV7(), Reserve: rbNeed, FailFast: failFast}
}

// twoShortNodes: both nodes have vCPUs and memory free and are short on
// disk; node-b needs the fewest evicted GiB (one 4 GiB disk against 40 GiB).
func twoShortNodes() *rbStore {
	s := newRBStore()
	s.node("node-a", 8, 8192, 100, 0, 40, 30, 25) // free 5, lacks 5: evicts the 40
	s.node("node-b", 8, 8192, 100, 8, 4, 4, 76)   // free 8, lacks 2: evicts one 4
	return s
}

// TestRebalanceOffNeverTouchesTheStore (a): with the feature off a disk-short
// create answers out_of_capacity as before, with no rebalancing query, guard
// or DeleteVM.
func TestRebalanceOffNeverTouchesTheStore(t *testing.T) {
	store := twoShortNodes()
	ev := &rbEvictor{}
	s, _ := rbScheduler(t, store, ev, false)
	_, err := s.Admit(t.Context(), rbAdmit(false))
	if !errors.Is(err, ErrNoCapacity) {
		t.Fatalf("admit = %v, want ErrNoCapacity", err)
	}
	if store.candidateCalls+store.computeCalls+store.guardCalls != 0 || len(ev.calls) != 0 || len(store.evicted) != 0 {
		t.Fatalf("rebalancing ran with the flag off: candidates %d, compute %d, guards %d, deletes %v",
			store.candidateCalls, store.computeCalls, store.guardCalls, ev.calls)
	}
}

// TestRebalanceNeedsBothHalves: a store without an evictor (or the reverse)
// is a wiring error, not a silent half-feature.
func TestRebalanceNeedsBothHalves(t *testing.T) {
	store := newRBStore()
	base := Options{Store: store, Dial: func(string) (NodeClient, io.Closer, error) { return nil, nil, nil }, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	withStore, withEvictor := base, base
	withStore.RebalanceStore = store
	withEvictor.Evictor = &rbEvictor{}
	for name, opts := range map[string]Options{"store only": withStore, "evictor only": withEvictor} {
		if _, err := New(opts); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
}

// TestRebalanceMakesRoomOnTheCheapestNode (b): the create evicts the fewest
// GiB on one node, DeleteVM runs for exactly those sandboxes, and the create
// lands on that node.
func TestRebalanceMakesRoomOnTheCheapestNode(t *testing.T) {
	store := twoShortNodes()
	ev := &rbEvictor{}
	s, logs := rbScheduler(t, store, ev, true)
	if _, err := s.Admit(t.Context(), rbAdmit(false)); err != nil {
		t.Fatalf("admit = %v", err)
	}
	if want := []string{"node-b/bx_node-b_0"}; !slices.Equal(store.evicted, want) || !slices.Equal(ev.calls, want) {
		t.Fatalf("evicted %v, deleted %v; want %v", store.evicted, ev.calls, want)
	}
	if len(store.created) != 1 || store.created[0].NodeID != "node-b" {
		t.Fatalf("created = %+v, want one on node-b", store.created)
	}
	if n := len(store.disks["node-a"]); n != 3 {
		t.Fatalf("node-a lost disks: %d left, want 3", n)
	}
	line := logs.String()
	if !strings.Contains(line, `msg="rebalanced node for placement" node=node-b evicted=1 freed_gib=4`) {
		t.Fatalf("missing the rebalance log line in:\n%s", line)
	}
}

// TestRebalanceTiebreaks: equal GiB prefers fewer sandboxes, then the id.
func TestRebalanceTiebreaks(t *testing.T) {
	store := newRBStore()
	store.node("node-a", 8, 8192, 100, 0, 5, 5, 90) // lacks 10: evicts 5+5 (10 GiB, 2 sandboxes)
	store.node("node-b", 8, 8192, 100, 0, 10, 90)   // lacks 10: evicts the 10 (10 GiB, 1 sandbox)
	store.node("node-c", 8, 8192, 100, 0, 10, 90)   // same as b: the id decides
	ev := &rbEvictor{}
	s, _ := rbScheduler(t, store, ev, true)
	if _, err := s.Admit(t.Context(), rbAdmit(false)); err != nil {
		t.Fatalf("admit = %v", err)
	}
	if want := []string{"node-b/bx_node-b_0"}; !slices.Equal(ev.calls, want) {
		t.Fatalf("deleted %v, want %v", ev.calls, want)
	}
}

// TestRebalanceUnsafeDiskIsNeverEvicted (c): a stopped disk the candidate
// query does not list (its final generation failed, so the disk is the only
// copy) is never evicted, and the create answers out_of_capacity. The store's
// real query is exercised in the integration tests.
func TestRebalanceUnsafeDiskIsNeverEvicted(t *testing.T) {
	store := newRBStore()
	store.node("node-a", 8, 8192, 100, 95) // the 95 GiB are unsafe disks: no candidates
	store.unsafe["node-a"] = []db.Sandbox{rbDisk(uuid.NewV7(), "bx_unsafe", "node-a", 95)}
	ev := &rbEvictor{}
	s, _ := rbScheduler(t, store, ev, true)
	_, err := s.Admit(t.Context(), rbAdmit(false))
	if !errors.Is(err, ErrNoCapacity) {
		t.Fatalf("admit = %v, want ErrNoCapacity", err)
	}
	if len(store.evicted) != 0 || len(ev.calls) != 0 || len(store.created) != 0 {
		t.Fatalf("evicted %v, deleted %v, created %v; want none", store.evicted, ev.calls, store.created)
	}
	if store.candidateCalls == 0 {
		t.Fatal("candidates were never listed: the test does not reach the safety filter")
	}
}

// TestRebalanceNotEnoughSafeGiB: the safe disks together cannot free enough:
// nothing is evicted (no half-measures) and the answer is out_of_capacity.
func TestRebalanceNotEnoughSafeGiB(t *testing.T) {
	store := newRBStore()
	store.node("node-a", 8, 8192, 100, 90, 4, 4) // 98 GiB reserved, 8 of them safe: free 2
	ev := &rbEvictor{}
	s, _ := rbScheduler(t, store, ev, true)
	req := rbAdmit(false)
	req.Reserve.DiskGiB = 12 // lacks 10, the safe disks free only 8
	if _, err := s.Admit(t.Context(), req); !errors.Is(err, ErrNoCapacity) {
		t.Fatalf("admit = %v, want ErrNoCapacity", err)
	}
	if len(store.evicted) != 0 || len(ev.calls) != 0 {
		t.Fatalf("evicted %v, deleted %v; want none", store.evicted, ev.calls)
	}
}

// TestRebalanceComputeShortfallNeverEvicts (d): a node short on memory or
// vCPUs is not made room on, whatever its stopped disks hold.
func TestRebalanceComputeShortfallNeverEvicts(t *testing.T) {
	for _, tc := range []struct {
		name   string
		vcpus  uint32
		memMiB uint64
	}{
		{"memory short", 8, 256},
		{"vcpus short", 0, 8192},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newRBStore()
			store.node("node-a", tc.vcpus, tc.memMiB, 100, 0, 50, 45) // disk short too, with big safe disks
			ev := &rbEvictor{}
			s, _ := rbScheduler(t, store, ev, true)
			if _, err := s.Admit(t.Context(), rbAdmit(false)); !errors.Is(err, ErrNoCapacity) {
				t.Fatalf("admit = %v, want ErrNoCapacity", err)
			}
			if store.candidateCalls != 0 || len(store.evicted) != 0 || len(ev.calls) != 0 {
				t.Fatalf("listed candidates %d, evicted %v, deleted %v; want none", store.candidateCalls, store.evicted, ev.calls)
			}
		})
	}
}

// TestRebalanceNeverForFailFastOrBatches (e): failFast creates and count
// batches answer out_of_capacity without rebalancing.
func TestRebalanceNeverForFailFastOrBatches(t *testing.T) {
	store := twoShortNodes()
	ev := &rbEvictor{}
	s, _ := rbScheduler(t, store, ev, true)

	if _, err := s.Admit(t.Context(), rbAdmit(true)); !errors.Is(err, ErrNoCapacity) {
		t.Fatalf("failFast admit = %v, want ErrNoCapacity", err)
	}
	owner := uuid.NewV7()
	src := &GenerationSource{GenerationID: uuid.NewV7(), ManifestKey: "manifests/c/3.json.zst", Image: "img-1"}
	batch := []AdmitRequest{
		{ID: "bx_b1", Owner: owner, Reserve: rbNeed, Source: src},
		{ID: "bx_b2", Owner: owner, Reserve: rbNeed, Source: src},
	}
	if _, err := s.AdmitBatch(t.Context(), batch); !errors.Is(err, ErrNoCapacity) {
		t.Fatalf("batch = %v, want ErrNoCapacity", err)
	}
	if store.candidateCalls+store.computeCalls+store.guardCalls != 0 || len(ev.calls) != 0 || len(store.evicted) != 0 {
		t.Fatalf("rebalancing ran: candidates %d, compute %d, guards %d, deletes %v",
			store.candidateCalls, store.computeCalls, store.guardCalls, ev.calls)
	}
}

// TestRebalanceSingleSourceCreateAndFork: a single create from a generation
// and a fork-style Place with Rebalance set make room; the same Place without
// it (lifecycle moves) does not.
func TestRebalanceSingleSourceCreateAndFork(t *testing.T) {
	src := &GenerationSource{GenerationID: uuid.NewV7(), ManifestKey: "manifests/c/3.json.zst", Image: "img-1"}
	t.Run("create from a generation", func(t *testing.T) {
		store := twoShortNodes()
		s, _ := rbScheduler(t, store, &rbEvictor{}, true)
		req := rbAdmit(false)
		req.Source = src
		if _, err := s.Admit(t.Context(), req); err != nil {
			t.Fatalf("admit = %v", err)
		}
		if len(store.created) != 1 || store.created[0].NodeID != "node-b" {
			t.Fatalf("created = %+v, want one on node-b", store.created)
		}
	})
	t.Run("place with and without Rebalance", func(t *testing.T) {
		store := twoShortNodes()
		ev := &rbEvictor{}
		s, _ := rbScheduler(t, store, ev, true)
		place := PlaceRequest{Reserve: rbNeed, Image: "img-1", NeedObjectStore: true}
		if _, err := s.Place(t.Context(), place); !errors.Is(err, ErrNoCapacity) {
			t.Fatalf("place without Rebalance = %v, want ErrNoCapacity", err)
		}
		if len(ev.calls) != 0 {
			t.Fatalf("deleted %v without Rebalance", ev.calls)
		}
		place.Rebalance = true
		cands, err := s.Place(t.Context(), place)
		if err != nil || len(cands) != 1 || cands[0].Node.ID != "node-b" {
			t.Fatalf("place with Rebalance = %v, %v; want node-b", cands, err)
		}
	})
	t.Run("excluded and image-less nodes are skipped", func(t *testing.T) {
		store := twoShortNodes()
		s, _ := rbScheduler(t, store, &rbEvictor{}, true)
		cands, err := s.Place(t.Context(), PlaceRequest{
			Reserve: rbNeed, Exclude: []string{"node-b"}, Rebalance: true,
		})
		if err != nil || len(cands) != 1 || cands[0].Node.ID != "node-a" {
			t.Fatalf("place excluding node-b = %v, %v; want node-a", cands, err)
		}
		if _, err := s.Place(t.Context(), PlaceRequest{Reserve: rbNeed, Image: "img-missing", Rebalance: true}); err == nil {
			t.Fatal("a node without the image was made room on")
		}
		if len(store.evicted) != 1 {
			t.Fatalf("evicted %v, want only node-a's first disk", store.evicted)
		}
	})
}

// TestRebalanceResumeElsewhere: a resume that moves off its disk node makes
// room on another node for its restore.
func TestRebalanceResumeElsewhere(t *testing.T) {
	store := newRBStore()
	store.node("node-b", 8, 8192, 100, 0, 4, 4, 86) // 94 reserved: free 6, lacks 4 for the 10 GiB restore
	rsm := &rbResumeStore{rbStore: store, sbx: db.Sandbox{
		ID: "bx_resume", OwnerID: uuid.NewV7(), State: db.StateArchived, SnapshotsEnabled: true,
		Desired: db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1},
	}, gen: db.Generation{
		ID: uuid.NewV7(), ManifestKey: "manifests/c/3.json.zst", NodeID: "node-a", Image: "img-1",
		DiskBytes: 10 << 30,
	}}
	ev := &rbEvictor{}
	var buf bytes.Buffer
	s, err := New(Options{
		Store: rsm,
		Dial: func(id string) (NodeClient, io.Closer, error) {
			return rbNode{s: store, id: id}, io.NopCloser(nil), nil
		},
		Log:             slog.New(slog.NewTextHandler(&buf, nil)),
		FreshWithin:     time.Minute,
		ProbeTimeout:    time.Second,
		ResumeElsewhere: rsm,
		RebalanceStore:  store,
		Evictor:         ev,
	})
	if err != nil {
		t.Fatal(err)
	}
	acc, err := s.Resume(t.Context(), ResumeRequest{Owner: rsm.sbx.OwnerID, SandboxID: rsm.sbx.ID})
	if err != nil {
		t.Fatalf("resume = %v\n%s", err, buf.String())
	}
	if len(rsm.elseCalls) != 1 || rsm.elseCalls[0].ToNode != "node-b" || acc.Sandbox.ID != rsm.sbx.ID {
		t.Fatalf("resume elsewhere calls = %+v", rsm.elseCalls)
	}
	if want := []string{"node-b/bx_node-b_0"}; !slices.Equal(ev.calls, want) {
		t.Fatalf("deleted %v, want %v", ev.calls, want)
	}
}

// rbResumeStore adds the resume-elsewhere store to rbStore for an archived
// sandbox whose disk node (node-a) is not in the inventory.
type rbResumeStore struct {
	*rbStore
	sbx       db.Sandbox
	gen       db.Generation
	elseCalls []db.ResumeElsewhereParams
}

func (s *rbResumeStore) Sandbox(context.Context, uuid.UUID, string) (db.Sandbox, error) {
	return s.sbx, nil
}

func (s *rbResumeStore) LatestGeneration(context.Context, uuid.UUID, string) (db.Generation, bool, error) {
	return s.gen, true, nil
}

func (s *rbResumeStore) OpenEvictionNodes(context.Context, uuid.UUID, string) ([]string, error) {
	return nil, nil
}

func (s *rbResumeStore) AcceptSandboxResumeElsewhere(_ context.Context, p db.ResumeElsewhereParams) (db.ResumeAcceptance, error) {
	s.elseCalls = append(s.elseCalls, p)
	return db.ResumeAcceptance{Sandbox: db.Sandbox{ID: p.SandboxID, NodeID: new(p.ToNode)}}, nil
}

// TestRebalanceKeepsGoingWhenDeleteFails: a failed DeleteVM leaves the
// eviction committed (the open row is reconciliation's) and the create still
// proceeds when the inventory has the room.
func TestRebalanceKeepsGoingWhenDeleteFails(t *testing.T) {
	store := twoShortNodes()
	ev := &rbEvictor{fail: map[string]bool{"bx_node-b_0": true}}
	s, logs := rbScheduler(t, store, ev, true)
	if _, err := s.Admit(t.Context(), rbAdmit(false)); err != nil {
		t.Fatalf("admit = %v", err)
	}
	if !slices.Equal(store.evicted, []string{"node-b/bx_node-b_0"}) {
		t.Fatalf("evicted %v", store.evicted)
	}
	if strings.Contains(logs.String(), "node unreachable") {
		t.Fatalf("raw node error reached the log:\n%s", logs.String())
	}
}

// TestRebalanceRaceDoesNotEvictTwice (f): two creates racing for the same
// node evict each sandbox at most once; the loser's recheck answers
// ErrConflict and it moves on.
func TestRebalanceRaceDoesNotEvictTwice(t *testing.T) {
	store := newRBStore()
	store.node("node-a", 8, 8192, 100, 0, 10, 10, 10, 10, 10, 10, 10, 10) // free 20; each create takes 10
	ev := &rbEvictor{}
	s, _ := rbScheduler(t, store, ev, true)
	big := rbNeed
	big.DiskGiB = 35 // lacks 15: two 10 GiB disks per create
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			// The result is irrelevant here (one create may lose the race for
			// the freed room); the evictions are what is checked.
			_, _ = s.Place(t.Context(), PlaceRequest{Reserve: big, Rebalance: true})
		})
	}
	wg.Wait()
	seen := map[string]int{}
	for _, e := range store.evicted {
		seen[e]++
	}
	for e, n := range seen {
		if n != 1 {
			t.Fatalf("%s evicted %d times: %v", e, n, store.evicted)
		}
	}
	for _, c := range ev.calls {
		if !slices.Contains(store.evicted, c) {
			t.Fatalf("DeleteVM for %s, which was never evicted", c)
		}
	}
}

// TestRebalanceLoserMovesToTheNextCandidate (f): a candidate another request
// took (ErrConflict) is skipped and the plan continues with the next one.
func TestRebalanceLoserMovesToTheNextCandidate(t *testing.T) {
	store := newRBStore()
	store.node("node-a", 8, 8192, 100, 0, 10, 10, 80) // free 0, lacks 10: the first is taken elsewhere
	store.gone["bx_node-a_0"] = db.ErrConflict
	ev := &rbEvictor{}
	s, _ := rbScheduler(t, store, ev, true)
	if _, err := s.Admit(t.Context(), rbAdmit(false)); err != nil {
		t.Fatalf("admit = %v", err)
	}
	if want := []string{"node-a/bx_node-a_1"}; !slices.Equal(store.evicted, want) || !slices.Equal(ev.calls, want) {
		t.Fatalf("evicted %v, deleted %v; want %v", store.evicted, ev.calls, want)
	}
}

// TestRebalanceBusyGuardIsSkipped (h): a candidate whose guard another job
// holds is not evicted and not waited on; the plan takes the next one.
func TestRebalanceBusyGuardIsSkipped(t *testing.T) {
	store := newRBStore()
	store.node("node-a", 8, 8192, 100, 0, 10, 10, 80)
	store.busy["bx_node-a_0"] = true
	ev := &rbEvictor{}
	s, _ := rbScheduler(t, store, ev, true)
	if _, err := s.Admit(t.Context(), rbAdmit(false)); err != nil {
		t.Fatalf("admit = %v", err)
	}
	if want := []string{"node-a/bx_node-a_1"}; !slices.Equal(store.evicted, want) || !slices.Equal(ev.calls, want) {
		t.Fatalf("evicted %v, deleted %v; want only the unguarded %v", store.evicted, ev.calls, want)
	}
	if store.guardCalls != 2 {
		t.Fatalf("guard attempts = %d, want 2 (busy, then free)", store.guardCalls)
	}

	// Every candidate busy: nothing is evicted and the create is refused.
	store = newRBStore()
	store.node("node-a", 8, 8192, 100, 0, 10, 90)
	store.busy["bx_node-a_0"] = true
	store.busy["bx_node-a_1"] = true
	ev = &rbEvictor{}
	s, _ = rbScheduler(t, store, ev, true)
	if _, err := s.Admit(t.Context(), rbAdmit(false)); !errors.Is(err, ErrNoCapacity) {
		t.Fatalf("admit with every guard held = %v, want ErrNoCapacity", err)
	}
	if len(store.evicted) != 0 || len(ev.calls) != 0 {
		t.Fatalf("evicted %v, deleted %v under a held guard", store.evicted, ev.calls)
	}
}

// TestRebalanceRecheckSkipsChangedRows: the row re-read under the guard
// decides: a sandbox no longer archived on the node is skipped without an
// eviction attempt.
func TestRebalanceRecheckSkipsChangedRows(t *testing.T) {
	store := newRBStore()
	store.node("node-a", 8, 8192, 100, 0, 10, 10, 80)
	store.disks["node-a"][0].State = db.StateRunning // resumed since it was listed
	ev := &rbEvictor{}
	s, _ := rbScheduler(t, store, ev, true)
	if _, err := s.Admit(t.Context(), rbAdmit(false)); err != nil {
		t.Fatalf("admit = %v", err)
	}
	if want := []string{"node-a/bx_node-a_1"}; !slices.Equal(store.evicted, want) {
		t.Fatalf("evicted %v, want %v", store.evicted, want)
	}
}

// TestPlanEviction covers the plan arithmetic.
func TestPlanEviction(t *testing.T) {
	disks := func(gibs ...uint64) []db.Sandbox {
		var out []db.Sandbox
		for i, g := range gibs {
			out = append(out, db.Sandbox{ID: fmt.Sprint(i), Reserved: db.Resources{DiskGiB: g}})
		}
		return out
	}
	for _, tc := range []struct {
		name      string
		lack      uint64
		gibs      []uint64
		wantOK    bool
		wantGiB   uint64
		wantCount int
	}{
		{"first is enough", 5, []uint64{40, 30}, true, 40, 1},
		{"takes a prefix", 12, []uint64{5, 5, 5}, true, 15, 3},
		{"exact", 10, []uint64{5, 5}, true, 10, 2},
		{"not enough", 11, []uint64{5, 5}, false, 10, 2},
		{"no disks", 1, nil, false, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, ok := planEviction("n", tc.lack, disks(tc.gibs...))
			if ok != tc.wantOK || plan.planGiB != tc.wantGiB || plan.planCount != tc.wantCount {
				t.Fatalf("plan = %d GiB/%d sandboxes ok=%v; want %d/%d ok=%v",
					plan.planGiB, plan.planCount, ok, tc.wantGiB, tc.wantCount, tc.wantOK)
			}
		})
	}
}

// TestDiskLackGiB: the larger of the inventory row's and the live offer's
// shortfall, rounded up.
func TestDiskLackGiB(t *testing.T) {
	node := db.Node{Total: db.Resources{DiskGiB: 100}, Reserved: db.Resources{DiskGiB: 95}} // row free 5
	for _, tc := range []struct {
		name   string
		liveMi uint64
		need   uint64
		want   uint64
	}{
		{"row shortfall", 100 << 10, 10, 5},
		{"live shortfall is larger", 2 << 10, 10, 8},
		{"live rounds up", 2<<10 + 1, 10, 8},
		{"fits", 100 << 10, 4, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := &nodev1.InfoResponse{DiskFreeMib: tc.liveMi}
			if got := diskLackGiB(node, info, db.Resources{DiskGiB: tc.need}); got != tc.want {
				t.Fatalf("lack = %d, want %d", got, tc.want)
			}
		})
	}
}
