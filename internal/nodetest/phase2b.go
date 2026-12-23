package nodetest

// Phase 2b cases: lazy restore and hydration, prefetch, eager restores and
// recent manifests. They need Phase2.Snapshots (the store and SnapshotVM).

import (
	"crypto/rand"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// Limits of the Phase 2b contract (node.proto).
const (
	maxReadOrder       = 4096
	maxRecentManifests = 64
)

func (s *suite) runPhase2b(t *testing.T) {
	if !s.opts.Phase2.Lazy {
		return
	}
	if !s.opts.Phase2.Snapshots || s.opts.Phase2.Store == nil {
		t.Fatal("nodetest: Phase2.Lazy needs Phase2.Snapshots and Phase2.Store")
	}
	t.Run("LazyRestore", s.testLazyRestore)
	t.Run("LazyEager", s.testLazyEager)
	t.Run("LazyPrefetch", s.testLazyPrefetch)
	t.Run("LazyPrefetchErrors", s.testLazyPrefetchErrors)
	if s.opts.Phase1.Stop {
		t.Run("LazyLifecycle", s.testLazyLifecycle)
	}
}

// lazySource creates a VM with data over several chunks, snapshots it and
// returns its id, the big file's checksum and the generation.
func (s *suite) lazySource(t *testing.T) (string, string, *nodev1.Generation) {
	t.Helper()
	id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	big := make([]byte, 13<<20) // spans several chunks
	rand.Read(big)
	s.putBytes(t, id, "p2b/big.bin", big)
	s.putBytes(t, id, "p2b/note.txt", []byte("lazy source\n"))
	return id, s.sha(t, id, "p2b/big.bin"), s.snapshot(t, id, newChain(), 0)
}

// checkHydration checks the Hydration invariants of one observation, and
// that hydrated never goes back from the previous one (nil: none).
func checkHydration(t *testing.T, m *snapformat.Manifest, prev, h *nodev1.Hydration) {
	t.Helper()
	if h == nil {
		t.Fatal("VM.hydration is unset")
	}
	if h.ChunksDone > h.ChunksTotal {
		t.Errorf("chunks_done %d > chunks_total %d", h.ChunksDone, h.ChunksTotal)
	}
	if h.Hydrated && (h.ChunksDone != h.ChunksTotal || h.HydratedAtUnixMs == 0) {
		t.Errorf("hydrated with %+v; want chunks_done == chunks_total and hydrated_at set", h)
	}
	if !h.Hydrated && h.HydratedAtUnixMs != 0 {
		t.Errorf("not hydrated but hydrated_at = %d", h.HydratedAtUnixMs)
	}
	if prev != nil && prev.Hydrated && !h.Hydrated {
		t.Errorf("hydrated went back to false: %+v after %+v", h, prev)
	}
	if prev != nil && prev.ReadOrderFinal && !slices.Equal(prev.ReadOrder, h.ReadOrder) {
		t.Errorf("read_order changed after it was final: %v then %v", prev.ReadOrder, h.ReadOrder)
	}
	if len(h.ReadOrder) > maxReadOrder {
		t.Errorf("read_order has %d entries, at most %d", len(h.ReadOrder), maxReadOrder)
	}
	if m == nil {
		return
	}
	data := map[uint32]bool{}
	var total uint64
	for _, e := range m.Chunks {
		if !e.Zero {
			data[uint32(e.Index)] = true
			total++
		}
	}
	if h.ChunksTotal != total {
		t.Errorf("chunks_total %d, the manifest has %d data entries", h.ChunksTotal, total)
	}
	seen := map[uint32]bool{}
	for _, i := range h.ReadOrder {
		if !data[i] {
			t.Errorf("read_order names %d, not a data entry of the manifest", i)
		}
		if seen[i] {
			t.Errorf("read_order repeats %d", i)
		}
		seen[i] = true
	}
}

// waitHydrated polls GetVM until the VM is hydrated with a final read
// order, checking the invariants on every observation.
func (s *suite) waitHydrated(t *testing.T, id string, m *snapformat.Manifest) *nodev1.VM {
	t.Helper()
	deadline := time.Now().Add(s.opts.Phase2.HydrateTimeout)
	var prev *nodev1.Hydration
	for {
		vm, err := s.c.GetVM(s.ctx(t), &nodev1.GetVMRequest{SandboxId: id})
		if err != nil {
			t.Fatalf("GetVM(%s): %v", id, err)
		}
		checkHydration(t, m, prev, vm.Hydration)
		if vm.Hydration.GetHydrated() && vm.Hydration.GetReadOrderFinal() {
			return vm
		}
		prev = vm.Hydration
		if time.Now().After(deadline) {
			t.Fatalf("%s not hydrated with a final read order after %s: %+v", id, s.opts.Phase2.HydrateTimeout, vm.Hydration)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (s *suite) testLazyRestore(t *testing.T) {
	ctx := s.ctx(t)
	info, err := s.c.Info(ctx, &nodev1.InfoRequest{})
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	if !info.LazyRestore {
		t.Fatal("Info.lazy_restore is false on a node under the Lazy cases")
	}
	_, wantBig, g := s.lazySource(t)
	m := s.manifest(t, g.ManifestKey)

	vm := s.create(t, &nodev1.CreateVMRequest{FromManifest: g.ManifestKey})
	checkHydration(t, m, nil, vm.Hydration)
	// Every read is correct at READY, hydrated or not.
	if got := s.sha(t, vm.SandboxId, "p2b/big.bin"); got != wantBig {
		t.Errorf("big.bin read during hydration: sha %s, want %s", got, wantBig)
	}
	if got := s.exec(t, vm.SandboxId, "cat p2b/note.txt").Stdout; got != "lazy source\n" {
		t.Errorf("note.txt during hydration = %q", got)
	}
	done := s.waitHydrated(t, vm.SandboxId, m)
	if got := s.sha(t, done.SandboxId, "p2b/big.bin"); got != wantBig {
		t.Errorf("big.bin after hydration: sha %s, want %s", got, wantBig)
	}

	// Both the written manifest and the restored one are recent here.
	info, err = s.c.Info(ctx, &nodev1.InfoRequest{})
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	if len(info.RecentManifests) > maxRecentManifests {
		t.Errorf("recent_manifests has %d entries, at most %d", len(info.RecentManifests), maxRecentManifests)
	}
	if !slices.Contains(info.RecentManifests, g.ManifestKey) {
		t.Errorf("recent_manifests %v lacks the restored %s", info.RecentManifests, g.ManifestKey)
	}
	seen := map[string]bool{}
	for _, k := range info.RecentManifests {
		if seen[k] {
			t.Errorf("recent_manifests repeats %s", k)
		}
		seen[k] = true
		if _, _, err := snapformat.ParseManifestKey(k); err != nil {
			t.Errorf("recent_manifests holds %q: %v", k, err)
		}
	}
}

func (s *suite) testLazyEager(t *testing.T) {
	_, wantBig, g := s.lazySource(t)
	m := s.manifest(t, g.ManifestKey)
	vm := s.create(t, &nodev1.CreateVMRequest{FromManifest: g.ManifestKey, Eager: true})
	h := vm.Hydration
	checkHydration(t, m, nil, h)
	if !h.GetHydrated() || !h.GetReadOrderFinal() || len(h.GetReadOrder()) != 0 {
		t.Errorf("eager restore at READY: hydration %+v; want hydrated, final, empty read order", h)
	}
	if got := s.sha(t, vm.SandboxId, "p2b/big.bin"); got != wantBig {
		t.Errorf("eager big.bin sha %s, want %s", got, wantBig)
	}
}

func (s *suite) testLazyPrefetch(t *testing.T) {
	_, wantBig, g := s.lazySource(t)
	m := s.manifest(t, g.ManifestKey)
	var pf []uint32
	for _, e := range slices.Backward(m.Chunks) { // any order of data entries is valid
		if !e.Zero {
			pf = append(pf, uint32(e.Index))
		}
	}
	vm := s.create(t, &nodev1.CreateVMRequest{FromManifest: g.ManifestKey, PrefetchChunks: pf})
	if got := s.sha(t, vm.SandboxId, "p2b/big.bin"); got != wantBig {
		t.Errorf("prefetched restore big.bin sha %s, want %s", got, wantBig)
	}
	s.waitHydrated(t, vm.SandboxId, m)
}

func (s *suite) testLazyPrefetchErrors(t *testing.T) {
	ctx := s.ctx(t)
	_, _, g := s.lazySource(t)
	m := s.manifest(t, g.ManifestKey)
	var data []uint32
	listed := map[uint64]bool{}
	for _, e := range m.Chunks {
		listed[e.Index] = true
		if !e.Zero {
			data = append(data, uint32(e.Index))
		}
	}
	if len(data) == 0 {
		t.Fatal("the source manifest has no data entries")
	}
	var unlisted uint32
	for listed[uint64(unlisted)] {
		unlisted++
	}
	for _, tc := range []struct {
		name string
		req  *nodev1.CreateVMRequest
	}{
		{"prefetch without from_manifest", &nodev1.CreateVMRequest{PrefetchChunks: []uint32{0}}},
		{"eager without from_manifest", &nodev1.CreateVMRequest{Eager: true}},
		{"index not in the manifest", &nodev1.CreateVMRequest{FromManifest: g.ManifestKey, PrefetchChunks: []uint32{unlisted}}},
		{"repeated index", &nodev1.CreateVMRequest{FromManifest: g.ManifestKey, PrefetchChunks: []uint32{data[0], data[0]}}},
		{"too many entries", &nodev1.CreateVMRequest{FromManifest: g.ManifestKey, PrefetchChunks: make([]uint32, 65537)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.req.SandboxId = newSandboxID()
			tc.req.Resources = s.opts.Resources
			vm, err := s.c.CreateVM(ctx, tc.req)
			if codeOf(err) != codes.InvalidArgument {
				if err == nil {
					s.c.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: vm.SandboxId})
				}
				t.Fatalf("CreateVM = %v; want INVALID_ARGUMENT", err)
			}
			if _, err := s.c.GetVM(ctx, &nodev1.GetVMRequest{SandboxId: tc.req.SandboxId}); codeOf(err) != codes.NotFound {
				t.Errorf("a refused CreateVM left a VM behind: GetVM = %v", err)
			}
		})
	}
}

func (s *suite) testLazyLifecycle(t *testing.T) {
	ctx := s.ctx(t)
	_, wantBig, g := s.lazySource(t)
	m := s.manifest(t, g.ManifestKey)
	vm := s.create(t, &nodev1.CreateVMRequest{FromManifest: g.ManifestKey})
	id := vm.SandboxId
	s.putBytes(t, id, "p2b/after.txt", []byte("written on the restored VM\n"))

	// A snapshot while (possibly) not hydrated is complete.
	g2 := s.snapshot(t, id, newChain(), 0)
	copied := s.create(t, &nodev1.CreateVMRequest{FromManifest: g2.ManifestKey, Eager: true})
	if got := s.sha(t, copied.SandboxId, "p2b/big.bin"); got != wantBig {
		t.Errorf("snapshot during hydration: big.bin sha %s, want %s", got, wantBig)
	}
	if got := s.exec(t, copied.SandboxId, "cat p2b/after.txt").Stdout; got != "written on the restored VM\n" {
		t.Errorf("snapshot during hydration: after.txt = %q", got)
	}

	// Stop and start keep the data and the hydration going.
	stopped, err := s.c.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 10})
	if err != nil {
		t.Fatalf("StopVM during hydration: %v", err)
	}
	checkHydration(t, m, vm.Hydration, stopped.Hydration)
	if _, err := s.c.StartVM(ctx, &nodev1.StartVMRequest{SandboxId: id}); err != nil {
		t.Fatalf("StartVM: %v", err)
	}
	if got := s.sha(t, id, "p2b/big.bin"); got != wantBig {
		t.Errorf("after stop/start: big.bin sha %s, want %s", got, wantBig)
	}
	s.waitHydrated(t, id, m)
	if got := s.exec(t, id, "cat p2b/after.txt").Stdout; got != "written on the restored VM\n" {
		t.Errorf("after hydration: after.txt = %q", got)
	}
}
