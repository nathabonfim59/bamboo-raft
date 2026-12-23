package lifecycle

// Unit tests of the prefetch on restore, without PostgreSQL: the stored list
// is filtered against the manifest being restored, a manifest that cannot be
// read sends nothing, a node's INVALID_ARGUMENT on a list is retried once
// without it, and the hydration hook learns a final read order. A real
// nodefake restores a manifest cut from a real nodefake disk, so the contract's
// own checks (an index that is not an entry of the manifest, a repeat) are the
// ones the filter has to satisfy.

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// pfStore implements only the prefetch store calls; the embedded nil Store
// makes any other call panic.
type pfStore struct {
	Store

	mu       sync.Mutex
	order    []uint32
	listErr  error
	lists    int
	learn    []db.LearnReadOrderParams
	learnErr error
	learned  bool
}

func (s *pfStore) PrefetchFor(context.Context, uuid.UUID, string, uuid.UUID) ([]uint32, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lists++
	return slices.Clone(s.order), s.listErr
}

func (s *pfStore) LearnReadOrder(_ context.Context, p db.LearnReadOrderParams) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.learn = append(s.learn, p)
	return s.learned, s.learnErr
}

// pfLogs collects log lines.
type pfLogs struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *pfLogs) Write(b []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(b)
}

func (l *pfLogs) count(sub string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Count(l.buf.String(), sub)
}

// pfCountingStore counts Get calls per key.
type pfCountingStore struct {
	objstore.Store
	mu   sync.Mutex
	gets map[string]int
}

func (s *pfCountingStore) Get(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	s.mu.Lock()
	if s.gets == nil {
		s.gets = map[string]int{}
	}
	s.gets[key]++
	s.mu.Unlock()
	return s.Store.Get(ctx, key, off, n)
}

// pfNode is a NodeClient over an in-process nodefake that records the
// prefetch list of every CreateVM. The embedded nil client makes any other
// call panic.
type pfNode struct {
	nodev1.NodeClient
	fake *nodefake.Node

	mu    sync.Mutex
	lists [][]uint32 // prefetch_chunks of each CreateVM call
}

func (n *pfNode) CreateVM(ctx context.Context, req *nodev1.CreateVMRequest, _ ...grpc.CallOption) (*nodev1.VM, error) {
	n.mu.Lock()
	n.lists = append(n.lists, slices.Clone(req.GetPrefetchChunks()))
	n.mu.Unlock()
	return n.fake.CreateVM(ctx, req)
}

func (n *pfNode) calls() [][]uint32 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.lists)
}

// pfRefuser answers every CreateVM with err and counts the calls and their
// lists.
type pfRefuser struct {
	nodev1.NodeClient
	err error

	mu    sync.Mutex
	lists [][]uint32
}

func (n *pfRefuser) CreateVM(_ context.Context, req *nodev1.CreateVMRequest, _ ...grpc.CallOption) (*nodev1.VM, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.lists = append(n.lists, slices.Clone(req.GetPrefetchChunks()))
	return nil, n.err
}

// pfFill returns n bytes that are never all zero in any chunk.
func pfFill(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i%251) + 1
	}
	return b
}

// pfSource boots a nodefake VM whose disk holds a 1 MiB file, nine MiB of
// zeroes and a 5 MiB file, cuts generation 0 of it into mem and returns the
// manifest key and the manifest's data and zero entries. The tar of that disk
// covers chunks 0..3 where chunk 1 reads as zeroes.
func pfSource(t *testing.T, mem *memstore.Store) (key string, data, zero []uint32) {
	t.Helper()
	root := t.TempDir()
	fake := nodefake.New("pf-src", root)
	fake.Store = mem
	res := &nodev1.Resources{Vcpus: 1, MemoryMib: 512, DiskGib: 1}
	if _, err := fake.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: "bx_pfsrc", Resources: res}); err != nil {
		t.Fatalf("create source VM: %v", err)
	}
	dir := filepath.Join(root, "vms", "bx_pfsrc", "home", "user")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, content := range map[string][]byte{
		"a.bin": pfFill(1 << 20),
		"b.bin": make([]byte, 9<<20),
		"c.bin": pfFill(5 << 20),
	} {
		if err := os.WriteFile(filepath.Join(dir, name), content, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	gen, err := fake.SnapshotVM(t.Context(), &nodev1.SnapshotVMRequest{
		SandboxId: "bx_pfsrc", ChainId: uuid.NewV7().String(), Generation: 0,
	})
	if err != nil {
		t.Fatalf("snapshot source VM: %v", err)
	}
	rc, err := mem.Get(t.Context(), gen.GetManifestKey(), 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	raw, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	m, err := snapformat.DecodeManifest(raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range m.Chunks {
		if e.Zero {
			zero = append(zero, uint32(e.Index))
		} else {
			data = append(data, uint32(e.Index))
		}
	}
	return gen.GetManifestKey(), data, zero
}

func pfWorker(t *testing.T, store Store, mem objstore.Store, logs io.Writer) *Worker {
	t.Helper()
	w, err := New(Options{
		Store:       store,
		Logger:      slog.New(slog.NewTextHandler(logs, nil)),
		ObjectStore: mem,
		Dial: func(string) (NodeClient, io.Closer, error) {
			return nil, nil, errors.New("pf: no node")
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return w
}

// pfRestoreTarget is a lazily restoring nodefake on the same object store.
func pfRestoreTarget(t *testing.T, mem *memstore.Store) *pfNode {
	t.Helper()
	fake := nodefake.New("pf-dst", t.TempDir())
	fake.Store = mem
	fake.LazyRestore = true
	return &pfNode{fake: fake}
}

func pfCreate(id, key string) *nodev1.CreateVMRequest {
	return &nodev1.CreateVMRequest{
		SandboxId:    id,
		Resources:    &nodev1.Resources{Vcpus: 1, MemoryMib: 512, DiskGib: 1},
		FromManifest: key,
	}
}

// TestRestorePrefetchFiltersToDataEntries: the stored list is cut to the
// manifest's data entries, in order and without repeats; zero entries, an
// index past the manifest and a repeat are dropped; the restore logs the
// count it sends; an empty result sends nothing.
func TestRestorePrefetchFiltersToDataEntries(t *testing.T) {
	mem := memstore.New()
	key, data, zero := pfSource(t, mem)
	if !slices.Equal(data, []uint32{0, 2, 3}) || !slices.Equal(zero, []uint32{1}) {
		t.Fatalf("source manifest data=%v zero=%v, want data [0 2 3] and zero [1]", data, zero)
	}
	gen := uuid.NewV7()
	for _, tc := range []struct {
		name   string
		stored []uint32
		want   []uint32
	}{
		{"kept in order", []uint32{3, 0, 2}, []uint32{3, 0, 2}},
		{"zero entry dropped", []uint32{3, 1, 0}, []uint32{3, 0}},
		{"not an entry dropped", []uint32{99, 2, 4}, []uint32{2}},
		{"repeat dropped", []uint32{2, 2, 0, 2}, []uint32{2, 0}},
		{"nothing left sends nothing", []uint32{1, 7}, nil},
		{"no stored list", nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &pfStore{order: tc.stored}
			logs := &pfLogs{}
			w := pfWorker(t, store, mem, logs)
			got := w.restorePrefetch(t.Context(), uuid.NewV7(), "bx_pf", key, &gen)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("list = %v, want %v", got, tc.want)
			}
			wantLogs := 0
			if len(tc.want) > 0 {
				wantLogs = 1
			}
			if n := logs.count(`msg="restore prefetch"`); n != wantLogs {
				t.Fatalf("%d 'restore prefetch' lines, want %d: %s", n, wantLogs, logs.buf.String())
			}
			if len(tc.want) > 0 && !strings.Contains(logs.buf.String(), "entries=") {
				t.Fatalf("the line has no entries count: %s", logs.buf.String())
			}
		})
	}
}

// TestRestorePrefetchSkips: no generation, no manifest key and no object
// store ask nothing and send nothing; a store error sends nothing.
func TestRestorePrefetchSkips(t *testing.T) {
	mem := memstore.New()
	key, _, _ := pfSource(t, mem)
	gen := uuid.NewV7()
	store := &pfStore{order: []uint32{0}}
	w := pfWorker(t, store, mem, &pfLogs{})
	if got := w.restorePrefetch(t.Context(), uuid.NewV7(), "bx_pf", key, nil); got != nil {
		t.Fatalf("without a generation: %v", got)
	}
	if got := w.restorePrefetch(t.Context(), uuid.NewV7(), "bx_pf", "", &gen); got != nil {
		t.Fatalf("without a manifest: %v", got)
	}
	noStore := pfWorker(t, store, nil, &pfLogs{})
	if got := noStore.restorePrefetch(t.Context(), uuid.NewV7(), "bx_pf", key, &gen); got != nil {
		t.Fatalf("without an object store: %v", got)
	}
	if store.lists != 0 {
		t.Fatalf("%d list lookups for skipped restores, want 0", store.lists)
	}
	failing := &pfStore{order: []uint32{0}, listErr: errors.New("db away")}
	if got := pfWorker(t, failing, mem, &pfLogs{}).restorePrefetch(t.Context(), uuid.NewV7(), "bx_pf", key, &gen); got != nil {
		t.Fatalf("with a store error: %v", got)
	}
}

// TestRestorePrefetchManifestReadFailure: a manifest that is missing or
// corrupt gives a restore without prefetch (nil, not an error) and one
// warning per manifest key; it is not cached, so a manifest that appears
// later is used.
func TestRestorePrefetchManifestReadFailure(t *testing.T) {
	mem := memstore.New()
	key, _, _ := pfSource(t, mem)
	gen := uuid.NewV7()
	store := &pfStore{order: []uint32{0, 2}}
	logs := &pfLogs{}
	w := pfWorker(t, store, mem, logs)

	missing := snapformat.ManifestKey(uuid.NewV7().String(), 3)
	for range 3 {
		if got := w.restorePrefetch(t.Context(), uuid.NewV7(), "bx_pf", missing, &gen); got != nil {
			t.Fatalf("list for a missing manifest = %v, want none", got)
		}
	}
	if n := logs.count("manifest unreadable"); n != 1 {
		t.Fatalf("%d warnings for one manifest key, want 1: %s", n, logs.buf.String())
	}
	if n := logs.count(`msg="restore prefetch"`); n != 0 {
		t.Fatalf("a 'restore prefetch' line for an unreadable manifest")
	}

	corrupt := snapformat.ManifestKey(uuid.NewV7().String(), 0)
	if err := mem.PutIfAbsent(t.Context(), corrupt, strings.NewReader("not a manifest"), 14); err != nil {
		t.Fatal(err)
	}
	if got := w.restorePrefetch(t.Context(), uuid.NewV7(), "bx_pf", corrupt, &gen); got != nil {
		t.Fatalf("list for a corrupt manifest = %v, want none", got)
	}
	if n := logs.count("manifest unreadable"); n != 2 {
		t.Fatalf("%d warnings for two keys, want 2", n)
	}

	// The failure was not cached: the same worker uses the manifest once it
	// reads.
	if got := w.restorePrefetch(t.Context(), uuid.NewV7(), "bx_pf", key, &gen); !slices.Equal(got, []uint32{0, 2}) {
		t.Fatalf("list after a failure = %v, want [0 2]", got)
	}
}

// TestRestorePrefetchCachesManifests: a manifest is read once per worker, and
// the cache keeps at most prefetchCacheManifests of them, evicting the oldest.
func TestRestorePrefetchCachesManifests(t *testing.T) {
	mem := memstore.New()
	key, _, _ := pfSource(t, mem)
	counting := &pfCountingStore{Store: mem}
	gen := uuid.NewV7()
	w := pfWorker(t, &pfStore{order: []uint32{0}}, counting, &pfLogs{})
	for range 3 {
		if got := w.restorePrefetch(t.Context(), uuid.NewV7(), "bx_pf", key, &gen); !slices.Equal(got, []uint32{0}) {
			t.Fatalf("list = %v", got)
		}
	}
	if n := counting.gets[key]; n != 1 {
		t.Fatalf("manifest read %d times, want 1", n)
	}

	var c prefetchCache
	for i := range prefetchCacheManifests + 10 {
		c.put(string(rune('a'+i%26))+strings.Repeat("x", i), []uint32{uint32(i)})
	}
	if len(c.sets) != prefetchCacheManifests || len(c.fifo) != prefetchCacheManifests {
		t.Fatalf("cache holds %d sets and %d keys, want %d", len(c.sets), len(c.fifo), prefetchCacheManifests)
	}
	if _, ok := c.get("a"); ok {
		t.Fatal("the oldest manifest survived the bound")
	}
	if _, ok := c.get(string(rune('a'+(prefetchCacheManifests+9)%26)) + strings.Repeat("x", prefetchCacheManifests+9)); !ok {
		t.Fatal("the newest manifest was evicted")
	}
}

// TestFilterPrefetchBound: at most 65536 entries are sent.
func TestFilterPrefetchBound(t *testing.T) {
	set := make([]uint32, 70000)
	for i := range set {
		set[i] = uint32(i)
	}
	if got := filterPrefetch(set, set); len(got) != maxPrefetchChunks {
		t.Fatalf("%d entries, want the %d bound", len(got), maxPrefetchChunks)
	}
}

// TestForgedPrefetchNeverFailsRestore is the fail-first test of the filter. A
// stored list holding an index that is not an entry of the target manifest
// (here a zero entry and an index past the manifest, as a re-saved or later
// generation produces) is refused by the node with INVALID_ARGUMENT: the
// control call shows the restore that sending the unfiltered list would fail.
// With the filter the restore is READY on the first call and the node's read
// order starts with the filtered list; without it, the one retry still
// restores, without a list.
func TestForgedPrefetchNeverFailsRestore(t *testing.T) {
	mem := memstore.New()
	key, _, _ := pfSource(t, mem)
	gen := uuid.NewV7()
	forged := []uint32{3, 1, 99, 0}

	// Control: the node refuses the unfiltered list, so a restore that sent
	// it would fail.
	control := pfRestoreTarget(t, mem)
	req := pfCreate("bx_control", key)
	req.PrefetchChunks = forged
	if _, err := control.CreateVM(t.Context(), req); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("node answered %v to a forged list, want INVALID_ARGUMENT", err)
	}

	// With the filter: ready at once, the node reads the filtered list first.
	w := pfWorker(t, &pfStore{order: forged}, mem, &pfLogs{})
	node := pfRestoreTarget(t, mem)
	list := w.restorePrefetch(t.Context(), uuid.NewV7(), "bx_filtered", key, &gen)
	if !slices.Equal(list, []uint32{3, 0}) {
		t.Fatalf("filtered list = %v, want [3 0]", list)
	}
	vm, err := w.createVMPrefetch(t.Context(), node, pfCreate("bx_filtered", key), list)
	if err != nil {
		t.Fatalf("restore with the filtered list failed: %v", err)
	}
	if got := vm.GetHydration().GetReadOrder(); len(got) < 2 || got[0] != 3 || got[1] != 0 {
		t.Fatalf("read order %v does not start with the sent list [3 0]", got)
	}
	if calls := node.calls(); len(calls) != 1 || !slices.Equal(calls[0], []uint32{3, 0}) {
		t.Fatalf("CreateVM calls = %v, want one with [3 0]", calls)
	}

	// Without the filter: the node refuses, the single retry restores.
	node2 := pfRestoreTarget(t, mem)
	vm, err = w.createVMPrefetch(t.Context(), node2, pfCreate("bx_retry", key), forged)
	if err != nil || vm.GetState() != nodev1.VMState_VM_STATE_READY {
		t.Fatalf("restore with a refused list = %v, %v; want READY through the retry", vm.GetState(), err)
	}
	if calls := node2.calls(); len(calls) != 2 || !slices.Equal(calls[0], forged) || len(calls[1]) != 0 {
		t.Fatalf("CreateVM calls = %v, want the list once, then none", calls)
	}
}

// TestCreateVMPrefetchRetriesOnce: INVALID_ARGUMENT on a request that carried
// a list gives exactly one more call without it, and whatever that call
// answers is returned; no retry without a list, for another code, or when the
// first call succeeds.
func TestCreateVMPrefetchRetriesOnce(t *testing.T) {
	list := []uint32{4, 5}
	for _, tc := range []struct {
		name      string
		err       error
		prefetch  []uint32
		wantCalls int
		wantCode  codes.Code
	}{
		{"invalid argument with a list retries once", status.Error(codes.InvalidArgument, "bad"), list, 2, codes.InvalidArgument},
		{"invalid argument without a list does not", status.Error(codes.InvalidArgument, "bad"), nil, 1, codes.InvalidArgument},
		{"another code does not", status.Error(codes.FailedPrecondition, "no store"), list, 1, codes.FailedPrecondition},
		{"unavailable does not", status.Error(codes.Unavailable, "away"), list, 1, codes.Unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := &pfRefuser{err: tc.err}
			w := pfWorker(t, &pfStore{}, nil, &pfLogs{})
			_, err := w.createVMPrefetch(t.Context(), node, pfCreate("bx_x", "chains/c/manifests/1"), tc.prefetch)
			if status.Code(err) != tc.wantCode {
				t.Fatalf("error = %v, want code %v", err, tc.wantCode)
			}
			if len(node.lists) != tc.wantCalls {
				t.Fatalf("%d CreateVM calls, want %d", len(node.lists), tc.wantCalls)
			}
			if tc.wantCalls == 2 && (!slices.Equal(node.lists[0], list) || len(node.lists[1]) != 0) {
				t.Fatalf("calls carried %v, want the list, then none", node.lists)
			}
		})
	}

	// A refusal that the retry turns into success is a success.
	mem := memstore.New()
	key, _, _ := pfSource(t, mem)
	node := pfRestoreTarget(t, mem)
	w := pfWorker(t, &pfStore{}, mem, &pfLogs{})
	if vm, err := w.createVMPrefetch(t.Context(), node, pfCreate("bx_ok", key), []uint32{99}); err != nil || vm.GetSandboxId() != "bx_ok" {
		t.Fatalf("retried restore = %v, %v", vm, err)
	}
	if calls := node.calls(); len(calls) != 2 {
		t.Fatalf("%d calls, want 2", len(calls))
	}
}

// TestLearnReadOrderHook: only a final, non-empty read order is learned, with
// the candidate's identity; a refusal or an invalid order is logged once and
// never panics or stops the caller.
func TestLearnReadOrderHook(t *testing.T) {
	own, src := uuid.NewV7(), uuid.NewV7()
	cand := db.HydrationCandidate{
		Owner: own, SandboxID: "bx_l", NodeID: "node-1", LifecycleGeneration: 4,
		SourceGenerationID: src, ManifestKey: "chains/c/manifests/1",
	}
	vm := func(final bool, order ...uint32) *nodev1.VM {
		return &nodev1.VM{SandboxId: "bx_l", Hydration: &nodev1.Hydration{ReadOrder: order, ReadOrderFinal: final}}
	}
	store := &pfStore{learned: true}
	logs := &pfLogs{}
	w := pfWorker(t, store, nil, logs)

	w.learnReadOrder(t.Context(), cand, vm(false, 1, 2))
	w.learnReadOrder(t.Context(), cand, vm(true))
	w.learnReadOrder(t.Context(), cand, &nodev1.VM{})
	if len(store.learn) != 0 {
		t.Fatalf("learned %v from a partial, empty or missing order", store.learn)
	}

	w.learnReadOrder(t.Context(), cand, vm(true, 7, 3, 9))
	want := db.LearnReadOrderParams{
		Owner: own, SandboxID: "bx_l", NodeID: "node-1", LifecycleGeneration: 4,
		SourceGenerationID: src, ReadOrder: []uint32{7, 3, 9},
	}
	if len(store.learn) != 1 || store.learn[0].Owner != want.Owner || store.learn[0].SandboxID != want.SandboxID ||
		store.learn[0].NodeID != want.NodeID || store.learn[0].LifecycleGeneration != want.LifecycleGeneration ||
		store.learn[0].SourceGenerationID != want.SourceGenerationID || !slices.Equal(store.learn[0].ReadOrder, want.ReadOrder) {
		t.Fatalf("learned %+v, want %+v", store.learn, want)
	}

	store.learnErr = errors.New("db away")
	for range 3 {
		w.learnReadOrder(t.Context(), cand, vm(true, 1))
	}
	if n := logs.count("read order not learned"); n != 1 {
		t.Fatalf("%d warnings for a repeated failure, want 1: %s", n, logs.buf.String())
	}

	store.learnErr = db.ErrBadReadOrder
	other := cand
	other.SandboxID = "bx_other"
	w.learnReadOrder(t.Context(), other, vm(true, 1, 1))
	w.learnReadOrder(t.Context(), other, vm(true, 1, 1))
	if n := logs.count("invalid read order"); n != 1 {
		t.Fatalf("%d warnings for an invalid order, want 1: %s", n, logs.buf.String())
	}
}
