package node

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/node/nbd"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// TestEagerRestoreHydrationCounts: an eager restore of a manifest with data
// and zero entries reports chunks_total = data entries only (the contract's
// Hydration rule), every one done, and a final, empty read order at READY;
// GetVM agrees. Zero entries need nothing and are not chunks to hydrate.
func TestEagerRestoreHydrationCounts(t *testing.T) {
	env := restoreSetup(t, nil)
	data := map[uint64][]byte{0: restoreChunkData(1), 5: restoreChunkData(2), 9: restoreChunkData(3)}
	key, _ := env.manifest(t, 1, data, []uint64{3, 200}, nil)

	vm, err := env.restore(t.Context(), maintTestID, key, 1)
	if err != nil {
		t.Fatalf("CreateVM from_manifest: %v", err)
	}
	got, err := env.h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: maintTestID})
	if err != nil {
		t.Fatal(err)
	}
	for name, h := range map[string]*nodev1.Hydration{"CreateVM": vm.GetHydration(), "GetVM": got.GetHydration()} {
		if h.GetChunksTotal() != uint64(len(data)) || h.GetChunksDone() != uint64(len(data)) {
			t.Errorf("%s: chunks %d/%d; want %d/%d (data entries only)", name, h.GetChunksDone(), h.GetChunksTotal(), len(data), len(data))
		}
		if !h.GetHydrated() || !h.GetReadOrderFinal() || len(h.GetReadOrder()) != 0 {
			t.Errorf("%s: hydration %+v; want hydrated, read order final and empty", name, h)
		}
	}
}

// TestHydrationOfNonRestoredVMIsFinal: a VM not restored from a manifest is
// hydrated from the start, so its (empty) read order is final.
func TestHydrationOfNonRestoredVMIsFinal(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	vm, err := h.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{
		SandboxId: maintTestID,
		Resources: &nodev1.Resources{Vcpus: 1, MemoryMib: 512, DiskGib: defaultTestBaseGiB},
	})
	if err != nil {
		t.Fatal(err)
	}
	if hy := vm.GetHydration(); !hy.GetHydrated() || !hy.GetReadOrderFinal() {
		t.Errorf("fresh VM hydration %+v; want hydrated with a final read order", hy)
	}
}

// lazySetup is restoreSetup on a node that restores lazily: a 1 GiB chunk
// cache and a QEMU known to pass the Phase 2 and lazy gates. The fake
// processes have no QMP, so nothing streams unless cfg.lazyQMP is set.
func lazySetup(t *testing.T, configure func(*Config)) *restoreEnv {
	t.Helper()
	return restoreSetup(t, func(cfg *Config) {
		cfg.ChunkCacheBytes = MinLazyChunkCacheBytes
		cfg.Phase2 = &qemu.Phase2Support{QEMUVersion: "test"}
		if configure != nil {
			configure(cfg)
		}
	})
}

// lazyLaunchSeen is what a launch saw of the VM directory when it started.
type lazyLaunchSeen struct {
	cfg                                qemu.Config
	lazyState, lazyManifest, lastManif bool
	sockMode                           fs.FileMode
}

// lazyWatchLaunches records every launch's config and the lazy files
// present at that moment.
func lazyWatchLaunches(t *testing.T, env *restoreEnv) func() []lazyLaunchSeen {
	var mu sync.Mutex
	var seen []lazyLaunchSeen
	l := env.launch.inner
	l.mu.Lock()
	orig := l.onStart
	l.onStart = func(cfg qemu.Config) {
		dir := cfg.WorkDir
		exists := func(name string) bool { _, err := os.Lstat(filepath.Join(dir, name)); return err == nil }
		s := lazyLaunchSeen{cfg: cfg, lazyState: exists("lazy.json"), lazyManifest: exists("lazy-manifest"), lastManif: exists("last-manifest")}
		if info, err := os.Lstat(filepath.Join(dir, storage.LazySocketName)); err == nil {
			s.sockMode = info.Mode()
		}
		mu.Lock()
		seen = append(seen, s)
		mu.Unlock()
		orig(cfg)
	}
	l.mu.Unlock()
	return func() []lazyLaunchSeen {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(seen)
	}
}

func lazyVM(t *testing.T, m *Manager, id string) *vm {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	v := m.vms[id]
	if v == nil {
		t.Fatalf("no vm %s", id)
	}
	return v
}

// lazyReadChunk reads data chunk idx through the VM's export like QEMU.
func lazyReadChunk(ctx context.Context, sock string, lz *vmLazy, man *snapformat.Manifest, idx uint64) ([]byte, error) {
	c, err := nbd.Dial(ctx, sock, nbd.Options{Export: lazyExportName})
	if err != nil {
		return nil, err
	}
	defer c.Close()
	p := make([]byte, man.ChunkLen(idx))
	return p, c.Read(ctx, lz.img.DataStart()+idx*snapformat.ChunkSize, p)
}

func lazyWait(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestLazyCreateServesExport: a lazy create writes lazy-manifest, lazy.json
// and last-manifest before the launch, launches with the lazy layer over a
// 0600 socket, is READY without being hydrated, trusts its fresh bitmap,
// and serves the manifest's chunks over the export; Info says lazy.
func TestLazyCreateServesExport(t *testing.T) {
	env := lazySetup(t, nil)
	launches := lazyWatchLaunches(t, env)
	data := map[uint64][]byte{0: restoreChunkData(1), 5: restoreChunkData(2), 9: restoreChunkData(3)}
	key, man := env.manifest(t, 1, data, []uint64{3}, nil)

	vm, err := env.restore(t.Context(), maintTestID, key, 1)
	if err != nil {
		t.Fatalf("CreateVM from_manifest: %v", err)
	}
	h := vm.GetHydration()
	if vm.State != nodev1.VMState_VM_STATE_READY || h.Hydrated || h.HydratedAtUnixMs != 0 || h.ChunksTotal != 3 || h.ChunksDone > 3 {
		t.Fatalf("lazy VM at READY: state %s hydration %+v; want READY, not hydrated, 3 chunks", vm.State, h)
	}
	if env.launch.maintenanceStarts() != 0 {
		t.Errorf("a lazy restore ran %d maintenance sessions", env.launch.maintenanceStarts())
	}
	seen := launches()
	if len(seen) != 1 {
		t.Fatalf("launches = %d, want 1", len(seen))
	}
	s := seen[0]
	sock := filepath.Join(env.h.mg.store.VMDir(maintTestID), storage.LazySocketName)
	if s.cfg.Lazy == nil || s.cfg.Lazy.SocketPath != sock || s.cfg.Lazy.ReconnectSeconds != DefaultLazyReconnectSeconds ||
		s.cfg.BasePath != env.h.mg.store.OverlayBackingName(testImageID) {
		t.Errorf("launch config lazy %+v base %q; want socket %s, reconnect %d, the image base", s.cfg.Lazy, s.cfg.BasePath, sock, DefaultLazyReconnectSeconds)
	}
	if !s.lazyState || !s.lazyManifest || !s.lastManif {
		t.Errorf("at launch: lazy.json %t lazy-manifest %t last-manifest %t; want all written", s.lazyState, s.lazyManifest, s.lastManif)
	}
	if s.sockMode.Type() != fs.ModeSocket || s.sockMode.Perm() != 0o600 {
		t.Errorf("socket at launch has mode %v, want a 0600 socket", s.sockMode)
	}
	if k, _, ok, err := env.h.mg.store.LastManifest(maintTestID); err != nil || !ok || k != key {
		t.Errorf("LastManifest = %q, %t, %v; want %s", k, ok, err, key)
	}
	if st, err := env.h.mg.store.ReadPhase2(maintTestID); err != nil || st.FullScanNext {
		t.Errorf("phase 2 state %+v, %v; want no full scan next", st, err)
	}
	if meta, err := env.h.mg.store.ReadVM(maintTestID); err != nil || meta.HydratedAtUnixMs != 0 || meta.RestoreChunks != 3 {
		t.Errorf("vm.json hydrated at %d restore chunks %d (%v); want 0 and 3", meta.HydratedAtUnixMs, meta.RestoreChunks, err)
	}
	st, ok, err := env.h.mg.store.ReadLazyState(maintTestID)
	if err != nil || !ok || st.ManifestKey != key || st.Check(man) != nil {
		t.Errorf("lazy.json = %+v, %t, %v", st, ok, err)
	}

	lz := lazyVM(t, env.h.mg, maintTestID).lazy
	got, err := lazyReadChunk(t.Context(), sock, lz, man, 5)
	if err != nil || !bytes.Equal(got, data[5]) {
		t.Fatalf("export read of chunk 5: %v (equal %t)", err, bytes.Equal(got, data[5]))
	}
	after, err := env.h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: maintTestID})
	if err != nil || after.GetHydration().GetChunksDone() < 1 {
		t.Errorf("GetVM after a read: %+v, %v; want chunks_done >= 1", after.GetHydration(), err)
	}
	info, err := env.h.mg.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil || !info.LazyRestore {
		t.Errorf("Info.lazy_restore = %t, %v; want true", info.GetLazyRestore(), err)
	}
}

// TestLazyHydrationCompletes: with the stream job concluding, the VM is
// hydrated (every observation keeps the Hydration rules), the export closes
// and its socket goes, lazy.json and vm.json record it, and block-stream
// named the overlay's stored backing file.
func TestLazyHydrationCompletes(t *testing.T) {
	q := &lazyFakeQMP{script: func(_, poll int) (streamJob, bool) {
		if poll < 2 {
			return streamJob{Status: "running", Offset: 4 << 20}, true
		}
		return streamJob{Status: "concluded", Offset: 1 << 30}, true
	}}
	env := lazySetup(t, func(cfg *Config) { cfg.lazyQMP = func(VMProcess) lazyQMP { return q } })
	data := map[uint64][]byte{1: restoreChunkData(4), 2: restoreChunkData(5)}
	key, _ := env.manifest(t, 1, data, nil, nil)
	vm, err := env.restore(t.Context(), maintTestID, key, 1)
	if err != nil {
		t.Fatal(err)
	}
	prev := vm.GetHydration()
	var h *nodev1.Hydration
	lazyWait(t, "hydration", func() bool {
		got, err := env.h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: maintTestID})
		if err != nil {
			t.Fatal(err)
		}
		h = got.GetHydration()
		if prev.Hydrated && !h.Hydrated || h.ChunksDone > h.ChunksTotal || h.Hydrated != (h.HydratedAtUnixMs != 0) {
			t.Fatalf("hydration rules broken: %+v after %+v", h, prev)
		}
		prev = h
		return h.Hydrated
	})
	if h.ChunksDone != 2 || h.ChunksTotal != 2 || !h.ReadOrderFinal {
		t.Errorf("hydrated %+v; want 2/2 and a final order", h)
	}
	sock := filepath.Join(env.h.mg.store.VMDir(maintTestID), storage.LazySocketName)
	if _, err := os.Lstat(sock); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("socket after hydration: %v; want it removed", err)
	}
	if st, _, err := env.h.mg.store.ReadLazyState(maintTestID); err != nil || !st.Hydrated || st.HydratedAtUnixMs != h.HydratedAtUnixMs {
		t.Errorf("lazy.json %+v, %v; want hydrated at %d", st, err, h.HydratedAtUnixMs)
	}
	if meta, err := env.h.mg.store.ReadVM(maintTestID); err != nil || meta.HydratedAtUnixMs != h.HydratedAtUnixMs {
		t.Errorf("vm.json hydrated at %d (%v), want %d", meta.HydratedAtUnixMs, err, h.HydratedAtUnixMs)
	}
	_, args := q.starts()
	if len(args) != 1 || args[0].(map[string]any)["backing-file"] != env.h.mg.store.OverlayBackingName(testImageID) {
		t.Errorf("block-stream args %v; want one with the overlay's backing name", args)
	}
	// Hydrated: the guards are gone.
	if _, err := env.h.mg.ResetVM(t.Context(), &nodev1.ResetVMRequest{SandboxId: maintTestID}); status.Code(err) == codes.FailedPrecondition && strings.Contains(err.Error(), "hydrating") {
		t.Errorf("ResetVM after hydration still refused: %v", err)
	}
}

// TestLazyHydratedAroundReady: a hydration that has written lazy.json and
// waits for the VM's lock while a boot commits READY leaves the one time it
// reports in vm.json, so a node restart does not change hydrated_at.
func TestLazyHydratedAroundReady(t *testing.T) {
	var concluded atomic.Bool
	q := &lazyFakeQMP{script: func(_, _ int) (streamJob, bool) {
		if concluded.Load() {
			return streamJob{Status: "concluded", Offset: 1 << 30}, true
		}
		return streamJob{Status: "running", Offset: 4 << 20}, true
	}}
	env := lazySetup(t, func(cfg *Config) { cfg.lazyQMP = func(VMProcess) lazyQMP { return q } })
	key, _ := env.manifest(t, 1, map[uint64][]byte{1: restoreChunkData(4)}, nil, nil)
	if _, err := env.restore(t.Context(), maintTestID, key, 1); err != nil {
		t.Fatal(err)
	}
	m := env.h.mg
	v := lazyVM(t, m, maintTestID)

	// The READY commit of a boot, with the hydration between its two records.
	var readyAt int64
	func() {
		v.mu.Lock()
		defer v.mu.Unlock()
		concluded.Store(true)
		lazyWait(t, "lazy.json hydrated", func() bool {
			st, _, err := m.store.ReadLazyState(maintTestID)
			return err == nil && st.Hydrated
		})
		readyAt = v.meta.StartedAtUnixMs + 60_000
		hydratedAt, err := m.store.CommitReady(v.id, readyAt)
		if err != nil {
			t.Fatal(err)
		}
		v.readyCommitted(readyAt, hydratedAt)
	}()
	lazyWait(t, "hydration", func() bool { return v.lazy.isHydrated() })

	at := v.lazy.hydration().HydratedAtUnixMs
	meta, err := m.store.ReadVM(maintTestID)
	if err != nil || meta.StartedAtUnixMs != readyAt || meta.HydratedAtUnixMs != at {
		t.Errorf("vm.json started %d hydrated %d, %v; want %d and the reported %d", meta.StartedAtUnixMs, meta.HydratedAtUnixMs, err, readyAt, at)
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.meta.HydratedAtUnixMs != meta.HydratedAtUnixMs {
		t.Errorf("record hydrated at %d, vm.json at %d; want the same", v.meta.HydratedAtUnixMs, meta.HydratedAtUnixMs)
	}
}

// TestLazyFetchFailureFailsVM: a chunk the store cannot deliver within the
// fetch timeout makes the VM FAILED with "hydration: chunk <i>: ...", its
// QEMU is stopped, the disk kept, and the failing read is answered only
// after QEMU is gone.
func TestLazyFetchFailureFailsVM(t *testing.T) {
	env := lazySetup(t, func(cfg *Config) { cfg.LazyFetchTimeout = 200 * time.Millisecond })
	data := map[uint64][]byte{5: restoreChunkData(6)}
	key, man := env.manifest(t, 1, data, nil, nil)
	// The store loses every chunk before the background copy can fetch one.
	env.store.mu.Lock()
	env.store.failPrefix = "chunks/"
	env.store.mu.Unlock()
	if _, err := env.restore(t.Context(), maintTestID, key, 1); err != nil {
		t.Fatal(err)
	}
	proc := env.launch.inner.lastProcess()
	lz := lazyVM(t, env.h.mg, maintTestID).lazy
	sock := filepath.Join(env.h.mg.store.VMDir(maintTestID), storage.LazySocketName)
	type result struct {
		err  error
		gone bool
	}
	done := make(chan result, 1)
	go func() {
		_, err := lazyReadChunk(context.Background(), sock, lz, man, 5)
		done <- result{err, procDone(proc)}
	}()
	var r result
	select {
	case r = <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the failing read never returned")
	}
	if r.err == nil || !r.gone {
		t.Errorf("failing read: err %v, QEMU gone when it returned %t; want an error after QEMU is gone", r.err, r.gone)
	}
	var got *nodev1.VM
	lazyWait(t, "FAILED", func() bool {
		var err error
		got, err = env.h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: maintTestID})
		return err == nil && got.State == nodev1.VMState_VM_STATE_FAILED
	})
	if !strings.HasPrefix(got.Error, "hydration: chunk 5: ") || !strings.Contains(got.Error, "connection refused") {
		t.Errorf("FAILED error = %q; want hydration: chunk 5: ...", got.Error)
	}
	if _, err := os.Stat(env.h.mg.store.DiskPath(maintTestID)); err != nil {
		t.Errorf("disk after the failure: %v; want kept", err)
	}
	lazyWait(t, "socket removed", func() bool { _, err := os.Lstat(sock); return errors.Is(err, fs.ErrNotExist) })
	if meta, err := env.h.mg.store.ReadVM(maintTestID); err != nil || !strings.HasPrefix(meta.LastError, "hydration: chunk 5") {
		t.Errorf("persisted error %q, %v", meta.LastError, err)
	}
}

// TestLazyDeleteDuringHydration: DeleteVM while the stream runs succeeds,
// ends the lazy restore after QEMU is gone and removes everything.
func TestLazyDeleteDuringHydration(t *testing.T) {
	q := &lazyFakeQMP{script: lazyRunning}
	env := lazySetup(t, func(cfg *Config) { cfg.lazyQMP = func(VMProcess) lazyQMP { return q } })
	key, _ := env.manifest(t, 1, map[uint64][]byte{2: restoreChunkData(7)}, nil, nil)
	if _, err := env.restore(t.Context(), maintTestID, key, 1); err != nil {
		t.Fatal(err)
	}
	lazyWait(t, "the stream to start", func() bool { at, _ := q.starts(); return len(at) == 1 })
	lz := lazyVM(t, env.h.mg, maintTestID).lazy
	proc := env.launch.inner.lastProcess()
	if _, err := env.h.mg.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: maintTestID}); err != nil {
		t.Fatalf("DeleteVM during hydration: %v", err)
	}
	if !procDone(proc) {
		t.Error("QEMU still runs after DeleteVM")
	}
	if lz.ctx.Err() == nil {
		t.Error("the lazy restore is still live after DeleteVM")
	}
	if _, err := env.h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: maintTestID}); status.Code(err) != codes.NotFound {
		t.Errorf("GetVM after delete = %v, want NOT_FOUND", err)
	}
	if _, err := os.Stat(env.h.mg.store.VMDir(maintTestID)); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("vm dir after delete: %v", err)
	}
}

// TestLazyCreateValidation: prefetch_chunks and eager are refused exactly as
// nodefake does, before anything exists: GetVM is NOT_FOUND and nothing
// launched.
func TestLazyCreateValidation(t *testing.T) {
	env := lazySetup(t, nil)
	key, _ := env.manifest(t, 1, map[uint64][]byte{2: restoreChunkData(7), 4: restoreChunkData(8)}, []uint64{6}, nil)
	res := &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 1}
	for _, tc := range []struct {
		name, msg string
		req       *nodev1.CreateVMRequest
	}{
		{"prefetch without from_manifest", "prefetch_chunks needs from_manifest", &nodev1.CreateVMRequest{PrefetchChunks: []uint32{0}}},
		{"eager without from_manifest", "eager needs from_manifest", &nodev1.CreateVMRequest{Eager: true}},
		{"index not in the manifest", "prefetch_chunks: 3 is not an entry of the manifest", &nodev1.CreateVMRequest{FromManifest: key, PrefetchChunks: []uint32{2, 3}}},
		{"repeated index", "prefetch_chunks: 2 repeats", &nodev1.CreateVMRequest{FromManifest: key, PrefetchChunks: []uint32{2, 6, 2}}},
		{"too many entries", "prefetch_chunks has 65537 entries, at most 65536", &nodev1.CreateVMRequest{FromManifest: key, PrefetchChunks: make([]uint32, 65537)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.req.SandboxId, tc.req.Resources = maintTestID, res
			_, err := env.h.mg.CreateVM(t.Context(), tc.req)
			if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), tc.msg) {
				t.Fatalf("CreateVM = %v; want INVALID_ARGUMENT %q", err, tc.msg)
			}
			if _, err := env.h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: maintTestID}); status.Code(err) != codes.NotFound {
				t.Errorf("a refused CreateVM left a VM: %v", err)
			}
		})
	}
	if env.launch.inner.count() != 0 {
		t.Errorf("launches after refusals = %d, want 0", env.launch.inner.count())
	}
	// A valid prefetch list (any order of entries, zero ones included) is
	// accepted and kept in lazy.json.
	if _, err := env.h.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: maintTestID, Resources: res, FromManifest: key, PrefetchChunks: []uint32{6, 4, 2}}); err != nil {
		t.Fatalf("CreateVM with a valid prefetch list: %v", err)
	}
	if st, _, err := env.h.mg.store.ReadLazyState(maintTestID); err != nil || !slices.Equal(st.Prefetch, []uint32{6, 4, 2}) {
		t.Errorf("lazy.json %+v, %v; want prefetch [6 4 2]", st, err)
	}
}

// TestLazyDecision: a restore is lazy only with a store, a cache of at least
// 1 GiB and both gates known and passed, and not eager; Info.lazy_restore
// says the same. Otherwise it is eager and hydrated at READY with a final,
// empty read order.
func TestLazyDecision(t *testing.T) {
	tests := []struct {
		name      string
		configure func(*Config)
		eager     bool
		wantLazy  bool
	}{
		{name: "lazy", wantLazy: true},
		{name: "eager flag", eager: true},
		{name: "cache below 1 GiB", configure: func(c *Config) { c.ChunkCacheBytes = MinLazyChunkCacheBytes - 1 }},
		{name: "gate unknown", configure: func(c *Config) { c.Phase2 = nil }},
		{name: "phase 2 missing", configure: func(c *Config) { c.Phase2 = &qemu.Phase2Support{Missing: []string{"x"}} }},
		{name: "lazy missing", configure: func(c *Config) { c.Phase2 = &qemu.Phase2Support{LazyMissing: []string{"block-stream backing-file"}} }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := lazySetup(t, tc.configure)
			wantInfo := tc.wantLazy || tc.eager
			if info, err := env.h.mg.Info(t.Context(), &nodev1.InfoRequest{}); err != nil || info.LazyRestore != wantInfo {
				t.Errorf("Info.lazy_restore = %t, %v; want %t", info.GetLazyRestore(), err, wantInfo)
			}
			key, _ := env.manifest(t, 1, map[uint64][]byte{2: restoreChunkData(7)}, []uint64{3}, nil)
			vm, err := env.h.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{
				SandboxId: maintTestID, FromManifest: key, Eager: tc.eager,
				Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 1},
			})
			if tc.name == "phase 2 missing" {
				if status.Code(err) != codes.FailedPrecondition {
					t.Fatalf("CreateVM without Phase 2 = %v; want FAILED_PRECONDITION", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			isLazy := lazyVM(t, env.h.mg, maintTestID).lazy != nil
			if isLazy != tc.wantLazy {
				t.Fatalf("lazy = %t, want %t", isLazy, tc.wantLazy)
			}
			h := vm.GetHydration()
			if tc.wantLazy {
				if h.Hydrated {
					t.Errorf("lazy restore hydrated at READY: %+v", h)
				}
				return
			}
			if !h.Hydrated || !h.ReadOrderFinal || len(h.ReadOrder) != 0 || h.ChunksDone != 1 || h.ChunksTotal != 1 {
				t.Errorf("eager restore at READY: %+v; want hydrated, 1/1, final and empty", h)
			}
			if env.launch.maintenanceStarts() != 1 {
				t.Errorf("eager restore maintenance sessions = %d, want 1", env.launch.maintenanceStarts())
			}
		})
	}
	// No object store: no lazy restore (and no from_manifest at all).
	h := newHarness(t, harnessOptions{})
	if h.mg.lazyAvailable() {
		t.Error("lazyAvailable without an object store")
	}
}
