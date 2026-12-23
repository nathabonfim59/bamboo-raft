package node

import (
	"bytes"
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

	"github.com/nathabonfim59/bamboo-raft/internal/node/qmp"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// lifeQMPs hands every launched process its own lazyFakeQMP, as each QEMU
// has its own block jobs: a stream job never survives a stop. Each job
// runs until done is set, then concludes.
type lifeQMPs struct {
	done atomic.Bool
	mu   sync.Mutex
	of   map[VMProcess]*lazyFakeQMP
	list []*lazyFakeQMP
}

func (l *lifeQMPs) qmp(p VMProcess) lazyQMP {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.of == nil {
		l.of = map[VMProcess]*lazyFakeQMP{}
	}
	q, ok := l.of[p]
	if !ok {
		q = &lazyFakeQMP{script: func(int, int) (streamJob, bool) {
			if l.done.Load() {
				return streamJob{Status: "concluded", Offset: 1 << 30}, true
			}
			return streamJob{Status: "running"}, true
		}}
		l.of[p] = q
		l.list = append(l.list, q)
	}
	return q
}

// nth returns the fake of the i-th process that asked for one.
func (l *lifeQMPs) nth(t *testing.T, i int) *lazyFakeQMP {
	t.Helper()
	var q *lazyFakeQMP
	lazyWait(t, "a QMP fake for launch "+string(rune('0'+i)), func() bool {
		l.mu.Lock()
		defer l.mu.Unlock()
		if len(l.list) > i {
			q = l.list[i]
			return true
		}
		return false
	})
	return q
}

// lifeEnv is a lazy node whose read-order window outlasts every test (a
// stream that starts proves no new window was opened) and whose processes
// each get their own stream fake.
type lifeEnv struct {
	*restoreEnv
	qmps     *lifeQMPs
	launches func() []lazyLaunchSeen
	key      string
	man      *snapformat.Manifest
	data     map[uint64][]byte
	sock     string
}

func lifeSetup(t *testing.T, configure func(*Config)) *lifeEnv {
	t.Helper()
	qmps := &lifeQMPs{}
	env := lazySetup(t, func(cfg *Config) {
		cfg.ReadOrderWindow = MaxReadOrderWindow
		cfg.lazyQMP = qmps.qmp
		if configure != nil {
			configure(cfg)
		}
	})
	e := &lifeEnv{restoreEnv: env, qmps: qmps, launches: lazyWatchLaunches(t, env)}
	e.data = map[uint64][]byte{0: restoreChunkData(1), 5: restoreChunkData(2), 9: restoreChunkData(3)}
	e.key, e.man = env.manifest(t, 1, e.data, nil, nil)
	e.sock = filepath.Join(env.h.mg.store.VMDir(maintTestID), storage.LazySocketName)
	return e
}

// createAndRead restores the VM and reads chunk 5 through its export inside
// the read-order window.
func (e *lifeEnv) createAndRead(t *testing.T) *vmLazy {
	t.Helper()
	if _, err := e.restore(t.Context(), maintTestID, e.key, 1); err != nil {
		t.Fatalf("lazy CreateVM: %v", err)
	}
	lz := lazyVM(t, e.h.mg, maintTestID).lazy
	got, err := lazyReadChunk(t.Context(), e.sock, lz, e.man, 5)
	if err != nil || !bytes.Equal(got, e.data[5]) {
		t.Fatalf("export read of chunk 5: %v", err)
	}
	if order, final := lz.rec.Order(); final || !slices.Equal(order, []uint32{5}) {
		t.Fatalf("read order before the stop = %v final %t; want [5] still recording", order, final)
	}
	return lz
}

// checkPaused asserts a paused (stopped or fenced) hydration: not hydrated,
// recording ended with the order kept, the export closed and its socket
// gone, lazy.json saying the same with the fetched set.
func (e *lifeEnv) checkPaused(t *testing.T, vm *nodev1.VM, lz *vmLazy) *nodev1.Hydration {
	t.Helper()
	h := vm.GetHydration()
	if vm.State != nodev1.VMState_VM_STATE_STOPPED || h.Hydrated || h.HydratedAtUnixMs != 0 || !h.ReadOrderFinal ||
		!slices.Equal(h.ReadOrder, []uint32{5}) || h.ChunksDone < 1 || h.ChunksTotal != 3 {
		t.Fatalf("paused VM: state %s hydration %+v; want STOPPED, not hydrated, final order [5], chunks done >= 1 of 3", vm.State, h)
	}
	if lz.ctx.Err() == nil {
		t.Error("the paused vmLazy still runs")
	}
	if _, err := os.Lstat(e.sock); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("socket of a paused hydration: %v; want removed", err)
	}
	st, ok, err := e.h.mg.store.ReadLazyState(maintTestID)
	if err != nil || !ok || st.Hydrated || !st.ReadOrderFinal || !slices.Equal(st.ReadOrder, []uint32{5}) ||
		!st.Fetched.Has(5) || st.Fetched.Count() != h.ChunksDone || st.Check(e.man) != nil {
		t.Fatalf("lazy.json of a paused hydration = %+v, %t, %v", st, ok, err)
	}
	return h
}

// startContinues starts the paused VM and asserts the hydration continues:
// a fresh vmLazy from the stored state (fetched set kept, order final and
// unchanged), a launch with the lazy layer over a fresh 0600 socket, the
// stream started at once on the new QEMU (no second window), then hydrated.
func (e *lifeEnv) startContinues(t *testing.T, old *vmLazy, paused *nodev1.Hydration) {
	t.Helper()
	vm, err := e.h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: maintTestID})
	if err != nil {
		t.Fatalf("StartVM of a paused hydration: %v", err)
	}
	if vm.State != nodev1.VMState_VM_STATE_READY || vm.FencedAtUnixMs != 0 {
		t.Fatalf("started: state %s fenced %d", vm.State, vm.FencedAtUnixMs)
	}
	h := vm.GetHydration()
	if h.Hydrated || !h.ReadOrderFinal || !slices.Equal(h.ReadOrder, paused.ReadOrder) || h.ChunksDone < paused.ChunksDone {
		t.Fatalf("started hydration %+v after %+v; want the stored progress, final order", h, paused)
	}
	lz := lazyVM(t, e.h.mg, maintTestID).lazy
	if lz == old || lz.ctx.Err() != nil {
		t.Fatal("StartVM did not continue on a fresh vmLazy")
	}
	seen := e.launches()
	if len(seen) != 2 || seen[1].cfg.Lazy == nil || seen[1].sockMode.Type() != fs.ModeSocket || seen[1].sockMode.Perm() != 0o600 {
		t.Fatalf("launches %d; the start's lazy layer %+v over socket mode %v", len(seen), seen[len(seen)-1].cfg.Lazy, seen[len(seen)-1].sockMode)
	}
	if got, err := lazyReadChunk(t.Context(), e.sock, lz, e.man, 9); err != nil || !bytes.Equal(got, e.data[9]) {
		t.Fatalf("export read after the start: %v", err)
	}
	if order, _ := lz.rec.Order(); !slices.Equal(order, []uint32{5}) {
		t.Errorf("a read after the start changed the final order: %v", order)
	}
	q := e.qmps.nth(t, 1)
	lazyWait(t, "the stream on the started QEMU", func() bool { at, _ := q.starts(); return len(at) == 1 })
	e.qmps.done.Store(true)
	lazyWait(t, "hydration after the start", func() bool { return lz.isHydrated() })
	got, err := e.h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: maintTestID})
	if err != nil || !got.GetHydration().GetHydrated() || got.GetHydration().GetChunksDone() != 3 {
		t.Fatalf("GetVM after hydration: %+v, %v", got.GetHydration(), err)
	}
	// The in-memory hydrated flag comes before the Hydrated callback writes
	// vm.json: wait for the record.
	lazyWait(t, "vm.json hydration time", func() bool {
		meta, err := e.h.mg.store.ReadVM(maintTestID)
		return err == nil && meta.HydratedAtUnixMs != 0
	})
	if meta, err := e.h.mg.store.ReadVM(maintTestID); err != nil || meta.HydratedAtUnixMs == 0 {
		t.Errorf("vm.json hydrated at %d, %v", meta.HydratedAtUnixMs, err)
	}
}

// TestLazyStopStartContinues: StopVM during hydration ends the recording,
// closes the export once QEMU is gone and leaves a STOPPED VM not hydrated;
// StartVM continues from the stored state and hydrates. The start keeps the
// 2a bitmap rule (a pending full scan stays) instead of the create's.
func TestLazyStopStartContinues(t *testing.T) {
	e := lifeSetup(t, nil)
	lz := e.createAndRead(t)
	proc := e.launch.inner.lastProcess()
	vm, err := e.h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: maintTestID, GraceSeconds: 1})
	if err != nil {
		t.Fatalf("StopVM during hydration: %v", err)
	}
	if !procDone(proc) {
		t.Fatal("StopVM returned with QEMU alive")
	}
	if at, _ := e.qmps.nth(t, 0).starts(); len(at) != 0 {
		t.Fatalf("the create streamed inside its read-order window: %d", len(at))
	}
	paused := e.checkPaused(t, vm, lz)
	if err := e.h.mg.store.SetFullScanNext(maintTestID); err != nil {
		t.Fatal(err)
	}
	e.startContinues(t, lz, paused)
	if st, err := e.h.mg.store.ReadPhase2(maintTestID); err != nil || !st.FullScanNext {
		t.Errorf("phase 2 state after the start %+v, %v; want the pending full scan kept", st, err)
	}
}

// TestLazyFenceThenStartContinues: a self-fence pauses the hydration like a
// stop; StartVM clears the fence and continues it.
func TestLazyFenceThenStartContinues(t *testing.T) {
	e := lifeSetup(t, nil)
	lz := e.createAndRead(t)
	e.h.mg.Fence(t.Context(), 75)
	vm, err := e.h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: maintTestID})
	if err != nil || vm.FencedAtUnixMs == 0 {
		t.Fatalf("after the fence: %+v, %v", vm, err)
	}
	e.startContinues(t, lz, e.checkPaused(t, vm, lz))
}

// TestLazyStartRestartsAfterManagerRestart: a VM stopped mid-hydration is
// stopped again after a node restart, reports its stored progress, and
// StartVM continues it.
func TestLazyStoppedSurvivesRestart(t *testing.T) {
	e := lifeSetup(t, nil)
	e.createAndRead(t)
	vm, err := e.h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: maintTestID, GraceSeconds: 1})
	if err != nil {
		t.Fatal(err)
	}
	paused := vm.GetHydration()
	h2 := stopStartReopen(t, e.h, "", func(cfg *Config) {
		cfg.Store = e.store
		cfg.ChunkCacheBytes = MinLazyChunkCacheBytes
		cfg.Phase2 = e.h.mg.cfg.Phase2
		cfg.ReadOrderWindow = MaxReadOrderWindow
		cfg.lazyQMP = e.qmps.qmp
	}, nil)
	got, err := h2.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: maintTestID})
	if err != nil {
		t.Fatal(err)
	}
	h := got.GetHydration()
	if got.State != nodev1.VMState_VM_STATE_STOPPED || h.Hydrated || h.ChunksDone != paused.ChunksDone || !slices.Equal(h.ReadOrder, paused.ReadOrder) || !h.ReadOrderFinal {
		t.Fatalf("stopped hydration after a restart: %s %+v; want STOPPED with %+v", got.State, h, paused)
	}
	if _, err := h2.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: maintTestID}); err != nil {
		t.Fatalf("StartVM after the restart: %v", err)
	}
	q := e.qmps.nth(t, 1)
	lazyWait(t, "the stream after the restart", func() bool { at, _ := q.starts(); return len(at) == 1 })
	e.qmps.done.Store(true)
	lz := lazyVM(t, h2.mg, maintTestID).lazy
	lazyWait(t, "hydration after the restart", func() bool { return lz.isHydrated() })
}

// TestLazyDeleteWhileStopped: DeleteVM of a VM stopped mid-hydration ends
// it and removes everything.
func TestLazyDeleteWhileStopped(t *testing.T) {
	e := lifeSetup(t, nil)
	lz := e.createAndRead(t)
	if _, err := e.h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: maintTestID, GraceSeconds: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.h.mg.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: maintTestID}); err != nil {
		t.Fatalf("DeleteVM of a stopped hydration: %v", err)
	}
	if lz.ctx.Err() == nil {
		t.Error("the lazy restore is live after DeleteVM")
	}
	if _, err := e.h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: maintTestID}); status.Code(err) != codes.NotFound {
		t.Errorf("GetVM after delete = %v, want NOT_FOUND", err)
	}
	if _, err := os.Stat(e.h.mg.store.VMDir(maintTestID)); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("vm dir after delete: %v", err)
	}
}

// TestLazyStoreFailureAfterStart: a chunk the store cannot deliver after a
// StartVM fails the VM exactly like at the create (D11).
func TestLazyStoreFailureAfterStart(t *testing.T) {
	e := lifeSetup(t, func(cfg *Config) { cfg.LazyFetchTimeout = 200 * time.Millisecond })
	// The store loses every chunk before anything is fetched.
	e.store.mu.Lock()
	e.store.failPrefix = "chunks/"
	e.store.mu.Unlock()
	if _, err := e.restore(t.Context(), maintTestID, e.key, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := e.h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: maintTestID, GraceSeconds: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: maintTestID}); err != nil {
		t.Fatalf("StartVM: %v", err)
	}
	proc := e.launch.inner.lastProcess()
	lz := lazyVM(t, e.h.mg, maintTestID).lazy
	if _, err := lazyReadChunk(t.Context(), e.sock, lz, e.man, 5); err == nil {
		t.Fatal("a read the store cannot serve succeeded")
	}
	if !procDone(proc) {
		t.Error("the failing read returned while QEMU still ran")
	}
	var got *nodev1.VM
	lazyWait(t, "FAILED", func() bool {
		var err error
		got, err = e.h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: maintTestID})
		return err == nil && got.State == nodev1.VMState_VM_STATE_FAILED
	})
	if !strings.HasPrefix(got.Error, "hydration: chunk 5: ") {
		t.Errorf("FAILED error = %q; want hydration: chunk 5: ...", got.Error)
	}
	if _, err := os.Stat(e.h.mg.store.DiskPath(maintTestID)); err != nil {
		t.Errorf("disk after the failure: %v; want kept", err)
	}
}

// TestLazyResetKeepsStream: ResetVM during hydration resets only the guest:
// the same QEMU, export and bbraft-stream job go on (no cancel, no second
// block-stream, the socket untouched) and the VM still hydrates.
func TestLazyResetKeepsStream(t *testing.T) {
	q := &lazyFakeQMP{}
	var done atomic.Bool
	q.script = func(int, int) (streamJob, bool) {
		if done.Load() {
			return streamJob{Status: "concluded", Offset: 1 << 30}, true
		}
		return streamJob{Status: "running"}, true
	}
	srv := bitmapFakeQMP(t, "guest")
	env := lazySetup(t, func(cfg *Config) {
		cfg.ReadOrderWindow = 0
		cfg.lazyQMP = func(VMProcess) lazyQMP { return q }
	})
	env.launch.inner.wrapProcess = func(p VMProcess) VMProcess {
		client, err := qmp.Dial(t.Context(), srv.path, quietLog())
		if err != nil {
			t.Errorf("qmp dial: %v", err)
			return p
		}
		return &qmpFakeProcess{fakeProcess: p.(*fakeProcess), client: client}
	}
	key, _ := env.manifest(t, 1, map[uint64][]byte{2: restoreChunkData(7)}, nil, nil)
	if _, err := env.restore(t.Context(), maintTestID, key, 1); err != nil {
		t.Fatal(err)
	}
	lazyWait(t, "the stream", func() bool { at, _ := q.starts(); return len(at) == 1 })
	lz := lazyVM(t, env.h.mg, maintTestID).lazy
	sock := filepath.Join(env.h.mg.store.VMDir(maintTestID), storage.LazySocketName)
	before, _ := lazySockID(t, sock)
	proc := env.launch.inner.lastProcess()
	vm, err := env.h.mg.ResetVM(t.Context(), &nodev1.ResetVMRequest{SandboxId: maintTestID})
	if err != nil {
		t.Fatalf("ResetVM during hydration: %v", err)
	}
	if vm.State != nodev1.VMState_VM_STATE_READY || vm.GetHydration().GetHydrated() {
		t.Fatalf("after the reset: %s %+v", vm.State, vm.GetHydration())
	}
	if srv.resetCount() != 1 || env.launch.inner.count() != 1 || procDone(proc) {
		t.Fatalf("resets %d launches %d QEMU gone %t; want one reset of the same QEMU", srv.resetCount(), env.launch.inner.count(), procDone(proc))
	}
	if after, _ := lazySockID(t, sock); after != before || lzOf(env.h.mg) != lz || lz.ctx.Err() != nil {
		t.Fatal("the reset replaced the export or the lazy restore")
	}
	if at, _ := q.starts(); len(at) != 1 || q.count("block-job-cancel") != 0 || q.count("job-cancel") != 0 {
		t.Fatalf("block-stream calls %d after the reset; want the job kept", len(at))
	}
	done.Store(true)
	lazyWait(t, "hydration after the reset", func() bool { return lz.isHydrated() })
}

// lzOf is the VM's current vmLazy.
func lzOf(m *Manager) *vmLazy {
	m.mu.Lock()
	v := m.vms[maintTestID]
	m.mu.Unlock()
	return lazyOf(v)
}
