package node

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// fenceTestLog is a concurrency-safe writer for a slog text handler.
type fenceTestLog struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (w *fenceTestLog) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.b.Write(p)
}

func (w *fenceTestLog) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.b.String()
}

// fenceLogLine returns the one self-fence line in logs, minus its time
// attribute, or "" when there is none.
func fenceLogLine(t *testing.T, logs *fenceTestLog) string {
	t.Helper()
	var found string
	for line := range strings.SplitSeq(strings.TrimSuffix(logs.String(), "\n"), "\n") {
		if !strings.Contains(line, `msg="self-fence stopped VM"`) {
			continue
		}
		if found != "" {
			t.Fatalf("more than one self-fence line:\n%s", logs.String())
		}
		_, rest, ok := strings.Cut(line, " ")
		if !ok {
			t.Fatalf("malformed log line %q", line)
		}
		found = rest
	}
	return found
}

// fenceState returns the durable and RPC state of one sandbox.
func fenceState(t *testing.T, m *Manager, id string) (*nodev1.VM, storage.VMMeta) {
	t.Helper()
	vm, err := m.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id})
	if err != nil {
		t.Fatalf("GetVM(%s): %v", id, err)
	}
	meta, err := m.store.ReadVM(id)
	if err != nil {
		t.Fatalf("ReadVM(%s): %v", id, err)
	}
	return vm, meta
}

// TestFenceStopsReadyVM covers the READY path: QEMU is stopped, the record is
// STOPPED with fenced_at_unix_ms, its disk is kept, its compute is released,
// and STOPPED and FAILED VMs are left alone.
func TestFenceStopsReadyVM(t *testing.T) {
	logs := &fenceTestLog{}
	h := newHarness(t, harnessOptions{configure: func(cfg *Config) {
		cfg.Log = slog.New(slog.NewTextHandler(logs, nil))
	}})
	h.mg.now = func() time.Time { return time.UnixMilli(1_700_000_000_000) }

	ready := ids.Sandbox()
	h.create(ready, nil)
	stopped := ids.Sandbox()
	h.create(stopped, nil)
	if _, err := h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: stopped, GraceSeconds: 1}); err != nil {
		t.Fatalf("StopVM: %v", err)
	}
	failed := ids.Sandbox()
	h.create(failed, nil)
	h.launcher.lastProcess().exit(errors.New("injected qemu exit"))
	waitFor(t, "the failed VM", func() bool {
		vm, err := h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: failed})
		return err == nil && vm.GetState() == nodev1.VMState_VM_STATE_FAILED
	})

	h.mg.Fence(t.Context(), 60)

	vm, meta := fenceState(t, h.mg, ready)
	if vm.GetState() != nodev1.VMState_VM_STATE_STOPPED || vm.GetError() != "" {
		t.Fatalf("fenced VM = state %s error %q; want STOPPED", vm.GetState(), vm.GetError())
	}
	if want := int64(1_700_000_000_000); vm.GetFencedAtUnixMs() != want || meta.FencedAtUnixMs != want {
		t.Fatalf("fenced at %d (vm.json %d); want %d", vm.GetFencedAtUnixMs(), meta.FencedAtUnixMs, want)
	}
	if !meta.Stopped() || meta.StoppedAtUnixMs != meta.FencedAtUnixMs {
		t.Fatalf("durable record after the fence = %+v; want stopped at the fence time", meta)
	}
	if meta.QEMU != nil {
		t.Fatalf("fenced record still holds a QEMU record: %+v", meta.QEMU)
	}
	disk := filepath.Join(h.dataDir, "vms", ready, "disk.qcow2")
	if _, err := os.Stat(disk); err != nil {
		t.Fatalf("fenced VM lost its disk: %v", err)
	}
	// The stopped VM keeps no fence mark, and the failed VM is untouched.
	if vm, _ := fenceState(t, h.mg, stopped); vm.GetFencedAtUnixMs() != 0 || vm.GetState() != nodev1.VMState_VM_STATE_STOPPED {
		t.Fatalf("stopped VM after the fence = %s fenced %d; want STOPPED, 0", vm.GetState(), vm.GetFencedAtUnixMs())
	}
	if vm, _ := fenceState(t, h.mg, failed); vm.GetState() != nodev1.VMState_VM_STATE_FAILED {
		t.Fatalf("failed VM after the fence = %s; want FAILED", vm.GetState())
	}

	list, err := h.mg.ListVMs(t.Context(), &nodev1.ListVMsRequest{})
	if err != nil {
		t.Fatalf("ListVMs: %v", err)
	}
	var listed *nodev1.VM
	for _, entry := range list.GetVms() {
		if entry.GetSandboxId() == ready {
			listed = entry
		}
	}
	if listed == nil || listed.GetFencedAtUnixMs() != 1_700_000_000_000 {
		t.Fatalf("ListVMs entry = %+v; want the fenced VM", listed)
	}

	want := `level=WARN msg="self-fence stopped VM" sandbox_id=` + ready +
		` fenced_at_unix_ms=1700000000000 silent_seconds=60`
	if got := fenceLogLine(t, logs); got != want {
		t.Fatalf("self-fence log line:\n got %q\nwant %q", got, want)
	}
}

// TestFenceStopsBootingCreateAndKeepsDisk: a create whose boot is still in
// flight when the fence fires is canceled, killed and left STOPPED with its
// disk, not FAILED and not deleted.
func TestFenceStopsBootingCreateAndKeepsDisk(t *testing.T) {
	gate := make(chan struct{})
	h := newHarness(t, harnessOptions{launcher: &fakeLauncher{gate: gate}})
	id := ids.Sandbox()
	done := make(chan error, 1)
	go func() {
		_, err := h.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{
			SandboxId: id,
			Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: defaultTestBaseGiB},
		})
		done <- err
	}()
	waitFor(t, "the launcher to block in Start", func() bool { return h.launcher.count() == 1 })

	h.mg.Fence(t.Context(), 60)
	close(gate)
	<-done // the caller may observe the aborted start as an error or as STOPPED

	vm, meta := fenceState(t, h.mg, id)
	if vm.GetState() != nodev1.VMState_VM_STATE_STOPPED {
		t.Fatalf("fenced booting create = %s (%q); want STOPPED", vm.GetState(), vm.GetError())
	}
	if vm.GetFencedAtUnixMs() == 0 || meta.FencedAtUnixMs == 0 {
		t.Fatalf("fenced booting create lost its fence mark: VM %d, vm.json %d", vm.GetFencedAtUnixMs(), meta.FencedAtUnixMs)
	}
	if _, err := os.Stat(filepath.Join(h.dataDir, "vms", id, "disk.qcow2")); err != nil {
		t.Fatalf("fenced booting create lost its disk: %v", err)
	}
}

// TestFenceStartVMClearsMark: StartVM resumes a fenced VM and clears the
// fence mark in memory and in vm.json.
func TestFenceStartVMClearsMark(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	id := ids.Sandbox()
	h.create(id, nil)
	h.mg.Fence(t.Context(), 60)

	started, err := h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: id})
	if err != nil {
		t.Fatalf("StartVM of a fenced VM: %v", err)
	}
	if started.GetState() != nodev1.VMState_VM_STATE_READY || started.GetFencedAtUnixMs() != 0 {
		t.Fatalf("started VM = %s fenced %d; want READY, 0", started.GetState(), started.GetFencedAtUnixMs())
	}
	if _, meta := fenceState(t, h.mg, id); meta.FencedAtUnixMs != 0 {
		t.Fatalf("vm.json kept the fence mark after StartVM: %+v", meta)
	}
}

// TestFenceAbortedCreateBeforeDiskIsRemoved: a create whose disk phase has not
// succeeded when the fence fires is not a kept disk. Its record and directory
// must go, exactly like any canceled create, and the caller gets an error.
func TestFenceAbortedCreateBeforeDiskIsRemoved(t *testing.T) {
	logs := &fenceTestLog{}
	env := restoreSetup(t, func(cfg *Config) { cfg.Log = slog.New(slog.NewTextHandler(logs, nil)) })
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	open := env.h.mg.openRestoreDisk
	env.h.mg.openRestoreDisk = func(ctx context.Context, opts restoreDiskOptions) (restoreDisk, error) {
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-release:
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		}
		return open(ctx, opts)
	}
	data := map[uint64][]byte{0: restoreChunkData(1)}
	key, _ := env.manifest(t, 1, data, nil, nil)
	id := maintTestID
	done := make(chan error, 1)
	go func() {
		_, err := env.restore(t.Context(), id, key, 1)
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the eager restore never reached its disk")
	}

	env.h.mg.Fence(t.Context(), 60)
	close(release)
	if err := <-done; err == nil {
		t.Fatal("CreateVM of a fenced create without its disk returned no error")
	}
	if _, err := env.h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetVM after the fenced aborted create = %v; want NOT_FOUND", err)
	}
	if _, err := os.Stat(filepath.Join(env.h.dataDir, "vms", id)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the fenced aborted create left its directory: %v", err)
	}
	if !strings.Contains(logs.String(), `msg="self-fence aborted create" sandbox_id=`+id) {
		t.Fatalf("no aborted-create line in:\n%s", logs.String())
	}
	if got := fenceLogLine(t, logs); got != "" {
		t.Fatalf("the aborted create logged the contract line: %q", got)
	}
}

// TestFenceStopsResetInFlight: a hardware reset in flight is already BOOTING.
// The fence must end it STOPPED with its disk, not FAILED.
func TestFenceStopsResetInFlight(t *testing.T) {
	guest := &resetvmGuest{entered: make(chan struct{}, 4), release: make(chan struct{})}
	logs := &fenceTestLog{}
	env := resetvmSetup(t, resetvmOptions{
		wrapGuest: func(s guestv1.GuestServer) guestv1.GuestServer {
			guest.GuestServer = s
			return guest
		},
		log: slog.New(slog.NewTextHandler(logs, nil)),
	})
	env.create()
	env.armWith(guest)
	done := make(chan error, 1)
	go func() {
		_, err := env.h.mg.ResetVM(t.Context(), &nodev1.ResetVMRequest{SandboxId: env.id})
		done <- err
	}()
	select {
	case <-guest.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the reset never reached its guest Ping")
	}

	env.h.mg.Fence(t.Context(), 60)
	close(guest.release)
	<-done
	vm := resetvmState(t, env.h.mg, env.id)
	if vm.GetState() != nodev1.VMState_VM_STATE_STOPPED || vm.GetFencedAtUnixMs() == 0 {
		t.Fatalf("fenced reset = %s fenced %d; want STOPPED with a fence mark", vm.GetState(), vm.GetFencedAtUnixMs())
	}
	if _, err := os.Stat(filepath.Join(env.h.dataDir, "vms", env.id, "disk.qcow2")); err != nil {
		t.Fatalf("the fenced reset lost its disk: %v", err)
	}
	want := `level=WARN msg="self-fence stopped VM" sandbox_id=` + env.id +
		` fenced_at_unix_ms=` + strconv.FormatInt(vm.GetFencedAtUnixMs(), 10) + ` silent_seconds=60`
	if got := fenceLogLine(t, logs); got != want {
		t.Fatalf("self-fence log line:\n got %q\nwant %q", got, want)
	}
}

// TestFencedVMSurvivesRestart: the fence mark is durable, so a node restart
// still reports the VM STOPPED with its fence time.
func TestFencedVMSurvivesRestart(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	id := ids.Sandbox()
	h.create(id, nil)
	h.mg.Fence(t.Context(), 60)
	vm, _ := fenceState(t, h.mg, id)
	fencedAt := vm.GetFencedAtUnixMs()
	if fencedAt == 0 {
		t.Fatal("fence did not mark the VM")
	}

	h2 := stopStartReopen(t, h, "", nil, nil)
	recovered, meta := fenceState(t, h2.mg, id)
	if recovered.GetState() != nodev1.VMState_VM_STATE_STOPPED || recovered.GetFencedAtUnixMs() != fencedAt {
		t.Fatalf("after restart = %s fenced %d; want STOPPED, %d", recovered.GetState(), recovered.GetFencedAtUnixMs(), fencedAt)
	}
	if meta.FencedAtUnixMs != fencedAt {
		t.Fatalf("vm.json after restart = fenced %d; want %d", meta.FencedAtUnixMs, fencedAt)
	}
}

// TestFencePausesHydratingLazyRestore: a fenced lazy restore that is still
// hydrating pauses (lazy.json is kept for the next launch, which binds a
// fresh socket; the export stops serving and its socket goes) instead of
// ending.
func TestFencePausesHydratingLazyRestore(t *testing.T) {
	env := lazySetup(t, nil)
	data := map[uint64][]byte{0: restoreChunkData(1), 5: restoreChunkData(2), 9: restoreChunkData(3)}
	key, man := env.manifest(t, 1, data, []uint64{3}, nil)
	if _, err := env.restore(t.Context(), maintTestID, key, 1); err != nil {
		t.Fatalf("CreateVM from_manifest: %v", err)
	}
	sock := filepath.Join(env.h.mg.store.VMDir(maintTestID), storage.LazySocketName)
	if _, err := os.Lstat(sock); err != nil {
		t.Fatalf("export socket before the fence: %v", err)
	}
	before, ok, err := env.h.mg.store.ReadLazyState(maintTestID)
	if err != nil || !ok || before.ManifestKey != key || before.Hydrated {
		t.Fatalf("lazy.json before the fence = %+v, %t, %v; want key %s, not hydrated", before, ok, err, key)
	}

	env.h.mg.Fence(t.Context(), 60)

	vm, _ := fenceState(t, env.h.mg, maintTestID)
	if vm.GetState() != nodev1.VMState_VM_STATE_STOPPED || vm.GetFencedAtUnixMs() == 0 {
		t.Fatalf("fenced lazy VM = %s fenced %d; want STOPPED with a fence mark", vm.GetState(), vm.GetFencedAtUnixMs())
	}
	if vm.GetHydration().GetHydrated() {
		t.Fatal("a fenced hydrating VM reports hydrated")
	}
	after, ok, err := env.h.mg.store.ReadLazyState(maintTestID)
	if err != nil || !ok || after.Hydrated || after.ManifestKey != key {
		t.Fatalf("lazy.json after the fence = %+v, %t, %v; want kept, not hydrated, key %s", after, ok, err, key)
	}
	if _, err := os.Lstat(sock); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("export socket after the fence: %v; want removed", err)
	}
	if _, err := lazyReadChunk(t.Context(), sock, lazyVM(t, env.h.mg, maintTestID).lazy, man, 5); err == nil {
		t.Fatal("the paused export still serves reads")
	}
}

// TestFenceDuringShutdownIsSkipped: after Shutdown the fence leaves VMs for
// the next node process, exactly like Shutdown itself.
func TestFenceDuringShutdownIsSkipped(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	id := ids.Sandbox()
	h.create(id, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	shutdownDone := make(chan struct{})
	go func() {
		_ = h.mg.Shutdown(ctx)
		close(shutdownDone)
	}()
	waitFor(t, "shutdown to close the node", func() bool {
		h.mg.mu.Lock()
		defer h.mg.mu.Unlock()
		return h.mg.closed
	})
	h.mg.Fence(t.Context(), 60)
	<-shutdownDone

	v := lazyVM(t, h.mg, id)
	v.mu.Lock()
	fenced := v.meta.FencedAtUnixMs
	v.mu.Unlock()
	if fenced != 0 {
		t.Fatalf("the fence ran after Shutdown: fenced %d", fenced)
	}
}
