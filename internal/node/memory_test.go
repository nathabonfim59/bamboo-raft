package node

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/memkey"
	"github.com/nathabonfim59/bamboo-raft/internal/memsnap"
	"github.com/nathabonfim59/bamboo-raft/internal/node/memhelper"
	"github.com/nathabonfim59/bamboo-raft/internal/node/outjournal"
	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestSuspendVMKeepsMemory: a suspend pauses QEMU, streams its RAM through the
// helper into a sealed file and stops the VM with the record; the file opens
// with the key and holds QEMU's stream exactly, its header the VM's facts. A
// repeated SuspendVM returns the STOPPED VM at once.
func TestSuspendVMKeepsMemory(t *testing.T) {
	logs := &lazyKVMLog{}
	e := memSetup(t, func(cfg *Config) { cfg.Log = slog.New(slog.NewTextHandler(logs, nil)) })
	mk, raw := e.key(e.id)
	vm := e.suspend(e.id, mk)
	if vm.State != nodev1.VMState_VM_STATE_STOPPED || vm.Memory.GetMemoryId() != mk.MemoryId || vm.MemoryRefused != "" {
		t.Fatalf("SuspendVM = %s memory %v refused %q", vm.State, vm.Memory, vm.MemoryRefused)
	}
	if vm.RestoredFrom != nodev1.RestoredFrom_RESTORED_FROM_DISK {
		t.Errorf("restored_from %s, want DISK", vm.RestoredFrom)
	}
	files := e.memoryFiles(e.id)
	if len(files) != 1 || filepath.Base(files[0]) != mk.MemoryId+".bbmem" {
		t.Fatalf("memory files %q", files)
	}
	fi, err := os.Stat(files[0])
	if err != nil || fi.Mode().Perm() != 0o600 || uint64(fi.Size()) != vm.Memory.SizeBytes {
		t.Fatalf("file %v, %v; want 0600 of %d bytes", fi, err, vm.Memory.SizeBytes)
	}
	h, data := memOpenFile(t, files[0], raw)
	if !bytes.Equal(data, e.q.payload) {
		t.Fatalf("the snapshot holds %d bytes, QEMU streamed %d", len(data), len(e.q.payload))
	}
	meta, err := e.h.mg.store.ReadVM(e.id)
	if err != nil {
		t.Fatal(err)
	}
	if h.SandboxID != e.id || h.MemoryID != mk.MemoryId || h.DiskEpoch != meta.DiskEpoch || h.DiskEpoch == 0 ||
		h.VCPUs != 2 || h.MemoryMiB != 2048 || h.KeyID != e.helper.keyID || h.QEMUVersion != "test" || h.CPUModel == "" {
		t.Fatalf("header %+v, vm.json epoch %d", h, meta.DiskEpoch)
	}
	if meta.Memory == nil || meta.Memory.MemoryID != mk.MemoryId || meta.Memory.DiskEpoch != h.DiskEpoch || meta.Memory.SizeBytes != vm.Memory.SizeBytes {
		t.Fatalf("vm.json memory %+v", meta.Memory)
	}
	// The rate limit goes before the migration starts, and far above the
	// stream's ~1 GiB/s.
	if got := e.q.commands(); !slices.Equal(got[:4], []string{"stop", "getfd", "migrate-set-parameters", "migrate"}) || slices.Contains(got, "cont") {
		t.Fatalf("QMP commands %q", got)
	}
	if e.q.bandwidth < 16<<30 {
		t.Fatalf("max-bandwidth %d, want the limit lifted", e.q.bandwidth)
	}
	line := ""
	for l := range strings.Lines(logs.tail(1 << 20)) {
		if strings.Contains(l, `msg="node: vm suspended"`) {
			line = l
		}
	}
	for _, key := range []string{"save_ms=", "stream_bytes_per_second=", "file_bytes_per_second=", "bytes=" + strconv.FormatUint(vm.Memory.SizeBytes, 10)} {
		if !strings.Contains(line, key) {
			t.Errorf("the 'vm suspended' log line lacks %s: %q", key, line)
		}
	}
	prepares, thaws := e.guest.counts()
	if prepares != 1 || thaws != 0 {
		t.Fatalf("PrepareSuspend %d, Thaw %d; want 1, 0", prepares, thaws)
	}
	if req := e.guest.prepares[0]; !req.DropCaches || req.LeaseMs != uint32(suspendLease/time.Millisecond) {
		t.Fatalf("PrepareSuspend %v", req)
	}
	again := e.suspend(e.id, func() *nodev1.MemoryKey { k, _ := e.key(e.id); return k }())
	if again.Memory.GetMemoryId() != mk.MemoryId || e.helper.saveCount() != 1 {
		t.Fatalf("a second SuspendVM: memory %v, %d saves", again.Memory, e.helper.saveCount())
	}
	info, err := e.h.mg.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !info.MemorySnapshots || info.MemorySnapshotBytes != vm.Memory.SizeBytes ||
		!bytes.Equal(info.MemoryKeyPublic, e.helper.public) || info.MemoryKeyId != e.helper.keyID {
		t.Fatalf("Info memory: %v %d %x %q", info.MemorySnapshots, info.MemorySnapshotBytes, info.MemoryKeyPublic, info.MemoryKeyId)
	}
}

// TestSuspendVMRefused: every way the RAM can't be kept ends in a plain stop
// with its reason, no file and no record.
func TestSuspendVMRefused(t *testing.T) {
	cases := []struct {
		name   string
		reason string
		// setup prepares the env and returns the key to suspend with.
		setup func(e *memEnv) *nodev1.MemoryKey
		// thawed: the guest prepared and must have been thawed.
		thawed bool
	}{
		{"Failed", refusedFailed, func(e *memEnv) *nodev1.MemoryKey {
			e.q.proc.exit(errors.New("died"))
			resetvmWaitState(e.t, e.h.mg, e.id, nodev1.VMState_VM_STATE_FAILED)
			mk, _ := e.key(e.id)
			return mk
		}, false},
		{"OtherKeyPair", refusedNoKey, func(e *memEnv) *nodev1.MemoryKey {
			mk, _ := e.key(e.id)
			mk.KeyId = "0000000000000000"
			return mk
		}, false},
		{"SealedForAnotherSandbox", refusedNoKey, func(e *memEnv) *nodev1.MemoryKey {
			mk, _ := e.key(ids.Sandbox())
			return mk
		}, true},
		{"NoSpaceBudget", refusedNoSpace, func(e *memEnv) *nodev1.MemoryKey {
			e.h.mg.cfg.MemorySnapshotsMax = 1 << 30 // below 2 GiB of RAM
			mk, _ := e.key(e.id)
			return mk
		}, false},
		{"NoSpaceDisk", refusedNoSpace, func(e *memEnv) *nodev1.MemoryKey {
			e.h.mg.diskFree = func() (uint64, error) { return 3 << 30, nil }
			mk, _ := e.key(e.id)
			return mk
		}, false},
		{"GuestError", refusedGuest, func(e *memEnv) *nodev1.MemoryKey {
			e.guest.err = status.Error(codes.Internal, "freeze failed")
			mk, _ := e.key(e.id)
			return mk
		}, false},
		{"GuestTooOld", refusedGuest, func(e *memEnv) *nodev1.MemoryKey {
			e.guest.err = status.Error(codes.Unimplemented, "unknown method")
			mk, _ := e.key(e.id)
			return mk
		}, false},
		{"NestedKVM", refusedNestedKVM, func(e *memEnv) *nodev1.MemoryKey {
			e.guest.kvm = true
			mk, _ := e.key(e.id)
			return mk
		}, true},
		{"FaultPrepare", refusedGuest, func(e *memEnv) *nodev1.MemoryKey {
			e.faults.set(e.id, MemoryStepPrepare, refusedGuest)
			mk, _ := e.key(e.id)
			return mk
		}, true},
		{"FaultSave", refusedSaveFailed, func(e *memEnv) *nodev1.MemoryKey {
			e.faults.set(e.id, MemoryStepSave, refusedSaveFailed)
			mk, _ := e.key(e.id)
			return mk
		}, true},
		{"MigrationFailed", refusedSaveFailed, func(e *memEnv) *nodev1.MemoryKey {
			e.q.setMode(memMigrateFailed)
			mk, _ := e.key(e.id)
			return mk
		}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := memSetup(t, nil)
			mk := tc.setup(e)
			vm := e.suspend(e.id, mk)
			e.wantRefused(vm, e.id, tc.reason)
			// The saving mark, written before the guest prepares, goes with
			// every refusal's STOPPED commit.
			if meta, err := e.h.mg.store.ReadVM(e.id); err != nil || meta.Saving != nil {
				t.Errorf("vm.json saving mark %+v after a %s refusal, %v", meta.Saving, tc.reason, err)
			}
			_, thaws := e.guest.counts()
			if tc.thawed != (thaws == 1) {
				t.Errorf("Thaw called %d times, want thawed %v", thaws, tc.thawed)
			}
			if tc.thawed && e.guest.thaws[0] != "memtest-token" {
				t.Errorf("Thaw with %q", e.guest.thaws[0])
			}
			cmds := e.q.commands()
			if slices.Contains(cmds, "migrate") && !slices.Contains(cmds, "cont") {
				t.Errorf("a failed save left QEMU paused: %q", cmds)
			}
		})
	}
}

// TestSuspendVMQEMUKilledMidSave: QEMU dies during the save; the helper seals
// what it got and reports OK, but the migration never completed: no record,
// no file, save_failed, and nothing is asked of the dead QEMU or its guest.
func TestSuspendVMQEMUKilledMidSave(t *testing.T) {
	for _, mode := range []string{memMigrateKilled, memMigrateDead} {
		t.Run(mode, func(t *testing.T) {
			e := memSetup(t, nil)
			e.q.setMode(mode)
			mk, _ := e.key(e.id)
			vm := e.suspend(e.id, mk)
			e.wantRefused(vm, e.id, refusedSaveFailed)
			if e.helper.saveCount() != 1 {
				t.Fatalf("%d saves", e.helper.saveCount())
			}
			if cmds := e.q.commands(); slices.Contains(cmds, "cont") {
				t.Errorf("cont sent to a dead QEMU: %q", cmds)
			}
			if _, thaws := e.guest.counts(); thaws != 0 {
				t.Errorf("Thaw sent to a dead guest %d times", thaws)
			}
		})
	}
}

// TestSuspendVMInvalid: malformed memory keys are INVALID_ARGUMENT, change
// nothing, and no error quotes the sealed key.
func TestSuspendVMInvalid(t *testing.T) {
	e := memSetup(t, nil)
	good, _ := e.key(e.id)
	secret := bytes.Repeat([]byte("SEALEDKEYBYTES"), 30) // 420 bytes: too long
	short := []byte("SEALEDKEYBYTES")
	cases := map[string]*nodev1.MemoryKey{
		"no memory":       nil,
		"bad memory_id":   {MemoryId: "a/b", SealedKey: short, KeyId: good.KeyId},
		"long memory_id":  {MemoryId: strings.Repeat("a", 65), SealedKey: short, KeyId: good.KeyId},
		"no key_id":       {MemoryId: good.MemoryId, SealedKey: short},
		"no sealed_key":   {MemoryId: good.MemoryId, KeyId: good.KeyId},
		"long sealed_key": {MemoryId: good.MemoryId, SealedKey: secret, KeyId: good.KeyId},
	}
	for name, mk := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := e.h.mg.SuspendVM(t.Context(), &nodev1.SuspendVMRequest{SandboxId: e.id, Memory: mk})
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("SuspendVM: %v, want INVALID_ARGUMENT", err)
			}
			for _, form := range []string{string(short), hex.EncodeToString(short), base64.StdEncoding.EncodeToString(short)[:12]} {
				if strings.Contains(err.Error(), form) {
					t.Fatalf("the error quotes the sealed key: %v", err)
				}
			}
		})
	}
	if _, err := e.h.mg.SuspendVM(t.Context(), &nodev1.SuspendVMRequest{SandboxId: ids.Sandbox(), Memory: good}); status.Code(err) != codes.NotFound {
		t.Fatalf("unknown VM: %v, want NOT_FOUND", err)
	}
	vm, err := e.h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: e.id})
	if err != nil || vm.State != nodev1.VMState_VM_STATE_READY {
		t.Fatalf("after bad requests: %v, %v; want READY", vm, err)
	}
}

// TestSuspendVMBooting: a BOOTING VM is FAILED_PRECONDITION.
func TestSuspendVMBooting(t *testing.T) {
	e := memSetup(t, nil)
	gate := make(chan struct{})
	e.h.launcher.setGate(gate)
	defer close(gate)
	id := ids.Sandbox()
	go func() {
		_, _ = e.h.mg.CreateVM(context.Background(), &nodev1.CreateVMRequest{SandboxId: id, Resources: &nodev1.Resources{Vcpus: 1, MemoryMib: 1024, DiskGib: 1}})
	}()
	waitFor(t, "the boot", func() bool {
		vm, err := e.h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id})
		return err == nil && vm.State == nodev1.VMState_VM_STATE_BOOTING
	})
	mk, _ := e.key(id)
	if _, err := e.h.mg.SuspendVM(t.Context(), &nodev1.SuspendVMRequest{SandboxId: id, Memory: mk}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("SuspendVM of a BOOTING VM: %v", err)
	}
}

// TestSuspendVMConcurrentStop: a StopVM that arrives during a suspend waits
// for the same stop and sees its outcome; so does a second SuspendVM.
func TestSuspendVMConcurrentStop(t *testing.T) {
	e := memSetup(t, nil)
	e.helper.gate, e.helper.entered = make(chan struct{}), make(chan struct{}, 1)
	mk, _ := e.key(e.id)
	var wg sync.WaitGroup
	var first *nodev1.VM
	wg.Go(func() { first = e.suspend(e.id, mk) })
	<-e.helper.entered
	var stopped, second *nodev1.VM
	var stopErr, secondErr error
	wg.Go(func() {
		stopped, stopErr = e.h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: e.id, GraceSeconds: 1})
	})
	other, _ := e.key(e.id)
	wg.Go(func() {
		second, secondErr = e.h.mg.SuspendVM(t.Context(), &nodev1.SuspendVMRequest{SandboxId: e.id, Memory: other})
	})
	time.Sleep(20 * time.Millisecond) // let them reach the stop's wait
	close(e.helper.gate)
	wg.Wait()
	if stopErr != nil || secondErr != nil {
		t.Fatalf("StopVM %v, SuspendVM %v", stopErr, secondErr)
	}
	for name, vm := range map[string]*nodev1.VM{"suspend": first, "stop": stopped, "second suspend": second} {
		if vm.State != nodev1.VMState_VM_STATE_STOPPED || vm.Memory.GetMemoryId() != mk.MemoryId {
			t.Errorf("%s: %s with memory %v, want STOPPED with %s", name, vm.State, vm.Memory, mk.MemoryId)
		}
	}
	if e.helper.saveCount() != 1 {
		t.Errorf("%d saves", e.helper.saveCount())
	}
}

// TestSuspendVMCallerGivesUp: the suspend belongs to the node once begun: a
// caller that cancels finds the VM STOPPED with its memory.
func TestSuspendVMCallerGivesUp(t *testing.T) {
	e := memSetup(t, nil)
	e.helper.gate, e.helper.entered = make(chan struct{}), make(chan struct{}, 1)
	mk, _ := e.key(e.id)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := e.h.mg.SuspendVM(ctx, &nodev1.SuspendVMRequest{SandboxId: e.id, Memory: mk})
		done <- err
	}()
	<-e.helper.entered
	cancel()
	close(e.helper.gate)
	<-done
	waitFor(t, "the suspend", func() bool {
		vm, err := e.h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: e.id})
		return err == nil && vm.State == nodev1.VMState_VM_STATE_STOPPED && vm.Memory.GetMemoryId() == mk.MemoryId
	})
}

// TestSuspendVMCommandOutput: an Exec in flight ends LOST; a captured detached
// process is drained and its journal stays open and suspended (no end, its
// output kept); DropMemory then ends it LOST, truncated.
func TestSuspendVMCommandOutput(t *testing.T) {
	e := memSetup(t, nil)
	c := &capVM{t: t, h: e.h, id: e.id}
	x := c.execUp("exec")
	c.start(c.startReq(1, "proc", "echo up; "+capWait("go")+"echo down"))
	c.waitSize("proc", 3)
	mk, _ := e.key(e.id)
	vm := e.suspend(e.id, mk)
	if vm.Memory == nil {
		t.Fatalf("no memory kept: refused %q", vm.MemoryRefused)
	}
	if err := x.wait(t); err == nil {
		t.Error("the Exec returned OK")
	}
	c.wantEnd("exec", capLost, true)
	proc := c.journal("proc")
	if proc.Ended() || !proc.Suspended() {
		t.Fatalf("the detached process's journal: ended %v suspended %v; want open, suspended", proc.Ended(), proc.Suspended())
	}
	c.wantOutput("proc", outjournal.Stdout, "up\n")

	res, err := e.h.mg.DropMemory(t.Context(), &nodev1.DropMemoryRequest{SandboxId: e.id, MemoryId: mk.MemoryId})
	if err != nil || !res.Dropped {
		t.Fatalf("DropMemory = %v, %v", res, err)
	}
	c.wantEnd("proc", capLost, true)
}

// TestDeleteVMEndsSuspendedLost: DeleteVM erases the snapshot with the VM, and
// the commands it kept running end LOST, not STOPPED.
func TestDeleteVMEndsSuspendedLost(t *testing.T) {
	e := memSetup(t, nil)
	c := &capVM{t: t, h: e.h, id: e.id}
	c.start(c.startReq(1, "proc", "echo up; "+capWait("go")+"echo down"))
	c.waitSize("proc", 3)
	mk, _ := e.key(e.id)
	if vm := e.suspend(e.id, mk); vm.Memory == nil {
		t.Fatalf("no memory kept: %q", vm.MemoryRefused)
	}
	e.h.delete(e.id)
	c.wantEnd("proc", capLost, true) // not STOPPED: the snapshot's commands are lost
	if _, err := os.Stat(filepath.Join(e.h.dataDir, "vms", e.id)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the VM directory (and its memory file) is still there: %v", err)
	}
	info, err := e.h.mg.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil || info.MemorySnapshotBytes != 0 {
		t.Fatalf("memory_snapshot_bytes %d after DeleteVM, %v", info.GetMemorySnapshotBytes(), err)
	}
}

// TestDropMemory: unknown sandbox or memory id drops nothing; the right id or
// an empty one erases the file and the record; again is OK and false.
func TestDropMemory(t *testing.T) {
	e := memSetup(t, nil)
	drop := func(req *nodev1.DropMemoryRequest, want bool) {
		t.Helper()
		res, err := e.h.mg.DropMemory(t.Context(), req)
		if err != nil || res.Dropped != want {
			t.Fatalf("DropMemory(%s, %q) = %v, %v; want dropped %v", req.SandboxId, req.MemoryId, res, err, want)
		}
	}
	for name, req := range map[string]*nodev1.DropMemoryRequest{
		"no sandbox_id":  {},
		"bad sandbox_id": {SandboxId: "../" + e.id},
		"bad memory_id":  {SandboxId: e.id, MemoryId: "a/b"},
	} {
		if _, err := e.h.mg.DropMemory(t.Context(), req); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("DropMemory with %s: %v", name, err)
		}
	}
	drop(&nodev1.DropMemoryRequest{SandboxId: e.id}, false) // READY: nothing held
	mk, _ := e.key(e.id)
	e.suspend(e.id, mk)
	drop(&nodev1.DropMemoryRequest{SandboxId: ids.Sandbox(), MemoryId: mk.MemoryId}, false)
	drop(&nodev1.DropMemoryRequest{SandboxId: e.id, MemoryId: "mem_other"}, false)
	if len(e.memoryFiles(e.id)) != 1 {
		t.Fatal("a DropMemory of another snapshot removed the file")
	}
	drop(&nodev1.DropMemoryRequest{SandboxId: e.id, MemoryId: mk.MemoryId}, true)
	drop(&nodev1.DropMemoryRequest{SandboxId: e.id, MemoryId: mk.MemoryId}, false)
	if files := e.memoryFiles(e.id); len(files) != 0 {
		t.Fatalf("files after DropMemory: %q", files)
	}
	vm, err := e.h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: e.id})
	if err != nil || vm.Memory != nil || vm.State != nodev1.VMState_VM_STATE_STOPPED {
		t.Fatalf("after DropMemory: %v, %v", vm, err)
	}
	meta, err := e.h.mg.store.ReadVM(e.id)
	if err != nil || meta.Memory != nil {
		t.Fatalf("vm.json memory %+v, %v", meta.Memory, err)
	}

	// An empty memory_id drops whatever the VM holds.
	if _, err := e.h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: e.id}); err != nil {
		t.Fatal(err)
	}
	mk, _ = e.key(e.id)
	e.suspend(e.id, mk)
	drop(&nodev1.DropMemoryRequest{SandboxId: e.id}, true)
	if files := e.memoryFiles(e.id); len(files) != 0 {
		t.Fatalf("files after DropMemory: %q", files)
	}
}

// TestDropMemoryWaitsForSuspend: a DropMemory during a suspend waits for it and
// then erases what it kept.
func TestDropMemoryWaitsForSuspend(t *testing.T) {
	e := memSetup(t, nil)
	e.helper.gate, e.helper.entered = make(chan struct{}), make(chan struct{}, 1)
	mk, _ := e.key(e.id)
	var wg sync.WaitGroup
	wg.Go(func() { e.suspend(e.id, mk) })
	<-e.helper.entered
	var res *nodev1.DropMemoryResponse
	var err error
	wg.Go(func() {
		res, err = e.h.mg.DropMemory(t.Context(), &nodev1.DropMemoryRequest{SandboxId: e.id, MemoryId: mk.MemoryId})
	})
	time.Sleep(20 * time.Millisecond)
	close(e.helper.gate)
	wg.Wait()
	if err != nil || !res.Dropped {
		t.Fatalf("DropMemory = %v, %v; want dropped after the suspend", res, err)
	}
	if files := e.memoryFiles(e.id); len(files) != 0 {
		t.Fatalf("files %q", files)
	}
}

// TestSuspendVMRestart: a node restart on the same data directory reads the
// snapshot back: the VM is STOPPED with its memory, the record and file are
// there, and Info counts it.
func TestSuspendVMRestart(t *testing.T) {
	e := memSetup(t, nil)
	mk, _ := e.key(e.id)
	vm := e.suspend(e.id, mk)
	h2 := stopStartReopen(t, e.h, "", e.memConfigure, nil)
	got, err := h2.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: e.id})
	if err != nil {
		t.Fatal(err)
	}
	if got.State != nodev1.VMState_VM_STATE_STOPPED || got.Memory.GetMemoryId() != mk.MemoryId ||
		got.Memory.SizeBytes != vm.Memory.SizeBytes || got.RestoredFrom != nodev1.RestoredFrom_RESTORED_FROM_DISK {
		t.Fatalf("after restart: %v", got)
	}
	if len(e.memoryFiles(e.id)) != 1 {
		t.Fatal("the file is gone after a restart")
	}
	info, err := h2.mg.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil || info.MemorySnapshotBytes != vm.Memory.SizeBytes || info.MemoryKeyId != e.helper.keyID {
		t.Fatalf("Info after restart: %v, %v", info, err)
	}
}

// TestMemoryOff: a node without the capability (no MemorySnapshotsMax, or a
// keygen that failed) reports none and answers UNIMPLEMENTED; VM views carry
// no Phase 5 memory fields.
func TestMemoryOff(t *testing.T) {
	e := &memEnv{t: t, helper: newMemTestHelper(t), q: &memTestQMP{}, guest: &memGuestState{}, faults: &memTestFaults{}}
	for name, configure := range map[string]func(*Config){
		"NotConfigured": func(cfg *Config) { e.memConfigure(cfg); cfg.MemorySnapshotsMax = 0 },
		"KeygenFailed": func(cfg *Config) {
			e.memConfigure(cfg)
			cfg.memoryRun = func(context.Context, memhelper.Spec) (memhelper.Result, error) {
				return memhelper.Result{}, &memhelper.HelperError{Code: memhelper.CodeHarden}
			}
		},
	} {
		t.Run(name+"/Answers", func(t *testing.T) {
			h := newHarness(t, harnessOptions{configure: configure})
			id := ids.Sandbox()
			vm := h.create(id, nil)
			if vm.RestoredFrom != nodev1.RestoredFrom_RESTORED_FROM_UNSPECIFIED {
				t.Errorf("restored_from %s without the capability", vm.RestoredFrom)
			}
			info, err := h.mg.Info(t.Context(), &nodev1.InfoRequest{})
			if err != nil || info.MemorySnapshots || info.MemoryKeyPublic != nil || info.MemoryKeyId != "" {
				t.Fatalf("Info: %v, %v", info, err)
			}
			mk, _ := e.key(id)
			if _, err := h.mg.SuspendVM(t.Context(), &nodev1.SuspendVMRequest{SandboxId: id, Memory: mk}); status.Code(err) != codes.Unimplemented {
				t.Fatalf("SuspendVM: %v", err)
			}
			if _, err := h.mg.DropMemory(t.Context(), &nodev1.DropMemoryRequest{SandboxId: id}); status.Code(err) != codes.Unimplemented {
				t.Fatalf("DropMemory: %v", err)
			}
		})
	}
}

// TestMemoryProductionSeams: a config as cmd/bbraft-node builds it (no test
// seam) uses the real memory helper, no faults, the real QMP and /proc.
func TestMemoryProductionSeams(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	m := h.mg
	if reflect.ValueOf(m.memRun).Pointer() != reflect.ValueOf(memhelper.Run).Pointer() {
		t.Error("the memory helper is not memhelper.Run")
	}
	if m.memFaults != nil || m.memQMP != nil {
		t.Errorf("faults %v, QMP seam set: %v", m.memFaults, m.memQMP != nil)
	}
	if _, ok := m.memRSS.(procRSS); !ok || m.memSettle != rssSettleDefault {
		t.Errorf("RSS reader %T, settle %+v", m.memRSS, m.memSettle)
	}
	if m.memoryEnabled() {
		t.Error("memory snapshots on without MemorySnapshotsMax")
	}
}

// TestMemoryStepsMatchNodetest: the steps MemoryFaults names are nodetest's,
// so its BreakMemoryFunc drives the real node unchanged.
func TestMemoryStepsMatchNodetest(t *testing.T) {
	if string(MemoryStepPrepare) != nodetest.MemoryStepPrepare || string(MemoryStepSave) != nodetest.MemoryStepSave {
		t.Fatalf("steps %q %q, nodetest's %q %q", MemoryStepPrepare, MemoryStepSave, nodetest.MemoryStepPrepare, nodetest.MemoryStepSave)
	}
	e := memSetup(t, nil)
	if err := e.faults.breakMemory(t.Context(), t, e.id, nodetest.MemoryStepSave, refusedSaveFailed); err != nil {
		t.Fatal(err)
	}
	mk, _ := e.key(e.id)
	e.wantRefused(e.suspend(e.id, mk), e.id, refusedSaveFailed)
}

// TestSuspendPrecheck: the checks before the guest, in the contract's order.
func TestSuspendPrecheck(t *testing.T) {
	yes, no := func() bool { return true }, func() bool { return false }
	ok := suspendFacts{hydrated: true, keyID: true, space: yes, guest: true}
	cases := []struct {
		name   string
		mutate func(*suspendFacts)
		want   string
	}{
		{"ok", func(*suspendFacts) {}, ""},
		{"failed", func(f *suspendFacts) { f.failed, f.hydrated = true, false }, refusedFailed},
		{"hydrating", func(f *suspendFacts) { f.hydrated, f.keyID = false, false }, refusedHydrating},
		{"no_key", func(f *suspendFacts) { f.keyID, f.space = false, no }, refusedNoKey},
		{"no_space", func(f *suspendFacts) { f.space, f.guest = no, false }, refusedNoSpace},
		{"guest", func(f *suspendFacts) { f.guest = false }, refusedGuest},
	}
	for _, tc := range cases {
		f := ok
		tc.mutate(&f)
		if got := suspendPrecheck(f); got != tc.want {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
	}
}

// TestEraseLookCountsMemoryFile: a memory snapshot file of the sandbox left
// anywhere in the data directory is counted by the erase's look; another
// sandbox's is not.
func TestEraseLookCountsMemoryFile(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	id, other := ids.Sandbox(), ids.Sandbox()
	plant := func(sandbox, name string) {
		t.Helper()
		dir := filepath.Join(h.dataDir, "stray")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		f, err := os.Create(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		key := make([]byte, memkey.KeySize)
		w, err := memsnap.NewWriter(f, key, memsnap.Header{Format: memsnap.FormatVersion, SandboxID: sandbox, MemoryID: "mem_x",
			VCPUs: 1, MemoryMiB: 64}, 1)
		if err != nil {
			t.Fatal(err)
		}
		// Larger than the look reads whole: only the header names it.
		junk := make([]byte, 2*eraseLookSmall)
		rand := uint64(1)
		for i := range junk {
			rand = rand*6364136223846793005 + 1442695040888963407
			junk[i] = byte(rand >> 56)
		}
		if _, err := w.Write(junk); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}
	plant(other, "b"+".bbmem")
	left, err := h.mg.eraseLook(t.Context(), id)
	if err != nil || len(left) != 0 {
		t.Fatalf("another sandbox's file counted: %v, %v", left, err)
	}
	plant(id, "a"+".bbmem")
	left, err = h.mg.eraseLook(t.Context(), id)
	if err != nil || left["memory snapshot"] != 1 {
		t.Fatalf("eraseLook = %v, %v; want one memory snapshot", left, err)
	}
}

// memDrainGuest answers GetProcess for one process with a fixed record and
// logs, or an error.
type memDrainGuest struct {
	guestv1.GuestClient
	p        *nodev1.Process
	out, err string
	fail     error
}

func (g *memDrainGuest) GetProcess(_ context.Context, req *guestv1.GetProcessRequest, _ ...grpc.CallOption) (*nodev1.ProcessOutput, error) {
	if g.fail != nil {
		return nil, g.fail
	}
	res := &nodev1.ProcessOutput{Process: g.p}
	window := func(log string, at *int64) ([]byte, int64) {
		if at == nil || *at < 0 {
			return nil, 0
		}
		from := min(*at, int64(len(log)))
		end := min(from+int64(req.GetLimitBytes()), int64(len(log)))
		return []byte(log[from:end]), from
	}
	res.Stdout, res.StdoutOffset = window(g.out, req.StdoutOffset)
	res.Stderr, res.StderrOffset = window(g.err, req.StderrOffset)
	return res, nil
}

// TestDrainSuspended: the drain of a frozen detached process at a suspend.
// A running process has its output taken and its journal marked, still open;
// one that ended before the freeze gets its end and no mark; one the guest
// does not know (it is gone) ends LOST and is not marked; a look that fails
// leaves the output in the guest's log and marks the journal all the same.
func TestDrainSuspended(t *testing.T) {
	exit := &nodev1.ExecEvent_Exit{ExitCode: new(int32(3))}
	cases := []struct {
		name   string
		guest  *memDrainGuest
		marked bool
		end    *nodev1.CommandStatus // nil: still open
		stdout string
	}{
		{"running", &memDrainGuest{
			p:   &nodev1.Process{ProcessId: 7, State: nodev1.ProcessState_PROCESS_STATE_RUNNING, StdoutSize: 6, StderrSize: 4},
			out: "hello\n", err: "oops",
		}, true, nil, "hello\n"},
		{"ended before the freeze", &memDrainGuest{
			p:   &nodev1.Process{ProcessId: 7, State: nodev1.ProcessState_PROCESS_STATE_EXITED, Exit: exit, StdoutSize: 4},
			out: "bye\n",
		}, false, new(nodev1.CommandStatus_COMMAND_STATUS_EXITED), "bye\n"},
		{"gone", &memDrainGuest{fail: status.Error(codes.NotFound, "no such process")},
			false, new(nodev1.CommandStatus_COMMAND_STATUS_LOST), ""},
		{"look error", &memDrainGuest{fail: status.Error(codes.Unavailable, "agent restarting")},
			true, nil, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, harnessOptions{})
			id := ids.Sandbox()
			j, err := h.mg.output.store.Create(outjournal.Spec{Sandbox: id, Command: "cmd", ProcessID: 7})
			if err != nil {
				t.Fatal(err)
			}
			j.Start(time.Now()) // its start was confirmed before the suspend
			marked, err := h.mg.drainSuspended(t.Context(), tc.guest, j)
			if err != nil || marked != tc.marked {
				t.Fatalf("drainSuspended = %v, %v; want marked %v", marked, err, tc.marked)
			}
			if j.Suspended() != tc.marked {
				t.Errorf("Suspended() = %v, want %v", j.Suspended(), tc.marked)
			}
			if tc.end == nil {
				if j.Ended() {
					t.Errorf("the journal ended %v; want it open", j.Status().End)
				}
			} else if j.Ended() {
				// Status shows an end once the journal synced it.
				waitFor(t, "the synced end", func() bool { return j.Status().End != nil })
			}
			end := j.Status().End
			switch {
			case tc.end == nil:
			case tc.end != nil && (end == nil || end.Status != *tc.end):
				t.Errorf("the journal's end %v; want %s", end, *tc.end)
			case tc.end != nil && *tc.end == nodev1.CommandStatus_COMMAND_STATUS_EXITED && end.GetExit().GetExitCode() != 3:
				t.Errorf("exit %v, want 3", end)
			}
			got, err := h.mg.output.store.Read(id, "cmd", outjournal.Stdout, 0, 1<<10)
			if err != nil || string(got.Data) != tc.stdout {
				t.Errorf("stdout %q, %v; want %q", got.Data, err, tc.stdout)
			}
		})
	}
}
