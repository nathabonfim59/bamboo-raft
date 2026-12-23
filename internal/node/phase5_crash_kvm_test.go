package node

// The crash sweep of memory snapshots (Phase 5, milestone 4, package D2):
// the node is SIGKILLed in every gap between two steps of a SuspendVM and of
// a memory resume (memory_probe.go names them), then started again on the
// same data dir.
//
// TestKVMMemoryCrashSweep needs what the other memory kill tests need
// (BBRAFT_TEST_KVM=1, BBRAFT_TEST_IMAGE_DIR, the real memory helper, sudo-less
// guest exec) and qemu-img, e2fsck and debugfs on PATH. It skips without its
// variables:
//
//	BBRAFT_TEST_KVM=1 BBRAFT_TEST_IMAGE_DIR=<image collection> \
//	go test ./internal/node -run '^TestKVMMemoryCrashSweep$' -v -timeout 90m
//
// BBRAFT_TEST_CRASH_POINTS picks the points: empty runs memoryCrashDefault
// plus resume-ready, "all" every probe point plus first-byte and
// resume-ready, a comma list exactly those. Each point is a subtest, so a run
// can also go on from one point with -run 'TestKVMMemoryCrashSweep/<point>'.
//
// The points share one VM: a point brings it into the state it needs (READY
// for a suspend point, STOPPED holding a snapshot for a resume point) from
// whatever the last point left, and a fresh VM is created only when it is
// gone or FAILED. Rough cost on an 8-vCPU test machine with nested KVM: 40 s for a
// point that ends READY or holding its snapshot, 90 s for one that ends
// STOPPED without memory (disk checks and a disk boot follow); the default
// run (16 points) about 20 min, "all" (28) about 35 min, setup and the final
// checks about 3 min more.
//
// After every kill and restart the sweep requires:
//   - the VM's outcome (crashWantFor): READY with the very QEMU that ran at the
//     kill (adopted only when no save or load was in flight), STOPPED holding
//     the snapshot, or STOPPED without memory refused save_failed or
//     interrupted with that QEMU gone; never FAILED;
//   - no RAM runs twice: a detached loop in the guest raises a counter on
//     tmpfs and appends "<boot_id> <n>" to an fsynced file on the disk; a
//     RAM that ran twice appends a pair twice. Every boot's values must rise;
//   - no memory file but the one a STOPPED VM holds, no memory helper of the
//     killed node, no QEMU of the sandbox but the adopted one (by pid and by
//     the sandbox id on its command line; the sweep runs unjailed, so there
//     is no jail uid to look for);
//   - after a crash that leaves the VM STOPPED without memory, and at the end:
//     e2fsck -fn of the disk is clean and the next generation of the
//     snapshot chain (incremental, from the dirty bitmap, over a base taken
//     before the first point) equals a full read of the disk; then a StartVM
//     with the old snapshot key boots the disk, refused "missing".

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"uuid"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/node/memhelper"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/objstoretest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

const (
	// crashPointsEnv picks the sweep's points (see the file comment).
	crashPointsEnv = "BBRAFT_TEST_CRASH_POINTS"
	// crashPointReady: the test SIGKILLs the node right after a memory
	// resume answered READY (no probe).
	crashPointReady = "resume-ready"
	// crashPointFirstByte: the node dies right after the first byte of the
	// load reached QEMU (the node helper's memoryRun wrapper).
	crashPointFirstByte = "first-byte"
	// crashDiskFile is the VM's disk under its directory
	// (storage.Store.DiskPath).
	crashDiskFile = "disk.qcow2"
	// crashCounter and crashLog are the guest's no-repeat counter (tmpfs)
	// and its log on the disk.
	crashCounter = "/dev/shm/bbcrash"
	crashLog     = "/home/user/crash.log"
	// crashLoopScript raises the counter, then logs the new value with this
	// boot's id and fsyncs the log, five times a second. The value is raised
	// before it is logged: a snapshot taken between the two logs it once,
	// after the resume.
	crashLoopScript = `f=` + crashCounter + `; log=` + crashLog + `; b=$(cat /proc/sys/kernel/random/boot_id)
while :; do
  n=$(( $(cat $f 2>/dev/null || echo 0) + 1 ))
  echo $n > $f
  echo "$b $n" >> $log
  sync $log
  sleep 0.2
done`
	// crashLogCheck prints every log line whose value does not rise over the
	// last one of its boot, then the line count.
	crashLogCheck = `awk '{ if (($1 in last) && $2 + 0 <= last[$1] + 0) print "BAD " NR ": " $0 " after " last[$1]; last[$1] = $2 } END { print "lines=" NR }' ` + crashLog
)

// crashOutcome is the state a restarted node must leave the VM in.
type crashOutcome int

const (
	// crashAdopted: READY, the QEMU of the kill adopted.
	crashAdopted crashOutcome = iota
	// crashKept: STOPPED holding the snapshot.
	crashKept
	// crashSaveFailed: STOPPED without memory, refused save_failed.
	crashSaveFailed
	// crashInterrupted: STOPPED without memory, refused interrupted.
	crashInterrupted
)

// crashWant is what a point must leave.
type crashWant struct {
	outcome crashOutcome
	// qemuAtKill: a QEMU of the VM runs when the node dies (else the kill
	// would prove nothing about it).
	qemuAtKill bool
	// fromMemory: the adopted VM came from a memory resume.
	fromMemory bool
}

// crashWantFor is the expected outcome of a kill at point p.
func crashWantFor(p string) crashWant {
	switch memoryPoint(p) {
	case pointSuspendReserved:
		// No mark yet: the VM is still READY in vm.json, its guest untouched.
		return crashWant{outcome: crashAdopted, qemuAtKill: true}
	case pointSuspendQuit, pointSuspendReleased:
		return crashWant{outcome: crashSaveFailed}
	case pointSuspendCommitted:
		return crashWant{outcome: crashKept}
	case pointResumeChecked:
		// Nothing durable yet: the snapshot is still held, for a later resume.
		return crashWant{outcome: crashKept}
	case pointResumeIntent:
		return crashWant{outcome: crashInterrupted}
	case pointResumeCommitted:
		// The loading mark is gone: the guest finished Resumed.
		return crashWant{outcome: crashAdopted, qemuAtKill: true, fromMemory: true}
	}
	switch {
	case p == crashPointReady:
		return crashWant{outcome: crashAdopted, qemuAtKill: true, fromMemory: true}
	case crashIsSuspend(p):
		return crashWant{outcome: crashSaveFailed, qemuAtKill: true}
	}
	return crashWant{outcome: crashInterrupted, qemuAtKill: true}
}

// crashIsSuspend reports a point of SuspendVM (else of a memory resume).
func crashIsSuspend(p string) bool { return strings.HasPrefix(p, "suspend-") }

// crashPoints are the points this run kills at, in order.
func crashPoints(t *testing.T) []string {
	t.Helper()
	var all []string
	for _, p := range memorySuspendPoints {
		all = append(all, string(p))
	}
	for _, p := range memoryResumePoints {
		all = append(all, string(p))
		if p == pointResumeLoading {
			all = append(all, crashPointFirstByte)
		}
	}
	all = append(all, crashPointReady)
	switch v := strings.TrimSpace(os.Getenv(crashPointsEnv)); v {
	case "":
		var out []string
		for _, p := range memoryCrashDefault {
			out = append(out, string(p))
		}
		return append(out, crashPointReady)
	case "all":
		return all
	default:
		var out []string
		for p := range strings.SplitSeq(v, ",") {
			p = strings.TrimSpace(p)
			if !slices.Contains(all, p) {
				t.Fatalf("%s: unknown point %q; want one of %q", crashPointsEnv, p, all)
			}
			out = append(out, p)
		}
		return out
	}
}

// TestKVMMemoryCrashSweep: see the file comment.
func TestKVMMemoryCrashSweep(t *testing.T) {
	imageDir := requireKVM(t)
	for _, tool := range []string{"qemu-img", "e2fsck", "debugfs"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Fatalf("TestKVMMemoryCrashSweep needs %s on PATH", tool)
		}
	}
	points := crashPoints(t)
	t.Logf("crash points: %q", points)
	work := t.TempDir()
	s := &crashSweep{
		imageDir: imageDir,
		dataDir:  filepath.Join(work, "data"),
		storeDir: filepath.Join(work, "store"),
		armFile:  filepath.Join(work, "arm"),
		nextPID:  100,
		loops:    map[string]bool{},
	}
	for _, d := range []string{s.dataDir, s.storeDir} {
		if err := os.Mkdir(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	store, err := newCrashDirStore(s.storeDir)
	if err != nil {
		t.Fatal(err)
	}
	s.store = store
	// The sweep's VM lives across the subtests: reap at the end of the
	// whole sweep, not of a subtest.
	kvmReapAtEnd(t, s.dataDir)

	n := s.startNode(t)
	s.create(t, n)
	n.stop(t)

	for _, p := range points {
		t.Run(p, func(t *testing.T) { s.point(t, p) })
	}

	t.Run("final", func(t *testing.T) { s.final(t) })
}

// crashSweep is the state the points share.
type crashSweep struct {
	imageDir, dataDir, storeDir, armFile string
	store                                *crashDirStore

	id string
	// mk is the snapshot the VM holds while it is STOPPED with memory, and
	// after a crash that cut it the key whose second use must say
	// "missing".
	mk *nodev1.MemoryKey
	// chain and gen: the VM's snapshot chain and its next generation.
	chain string
	gen   uint32
	// nextPID is the next detached process id; loops are the boot ids that
	// run the counter loop.
	nextPID uint32
	loops   map[string]bool
}

// startNode starts a node helper on the sweep's data dir, armed by its file.
func (s *crashSweep) startNode(t *testing.T) *resumekvmNode {
	t.Helper()
	s.disarm(t)
	return resumekvmStartNodeWith(t, resumekvmNodeConfig{
		DataDir: s.dataDir, ImageDir: s.imageDir, ArmFile: s.armFile, StoreDir: s.storeDir,
	})
}

// arm makes the running node die at p.
func (s *crashSweep) arm(t *testing.T, p string) {
	t.Helper()
	if err := os.WriteFile(s.armFile, []byte(p), 0o600); err != nil {
		t.Fatal(err)
	}
}

// disarm makes no node die anywhere.
func (s *crashSweep) disarm(t *testing.T) {
	t.Helper()
	if err := os.Remove(s.armFile); err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
}

// create makes a fresh VM, starts its counter loop and takes the chain's base
// generation.
func (s *crashSweep) create(t *testing.T, n *resumekvmNode) {
	t.Helper()
	s.id = ids.Sandbox()
	s.mk = nil
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	if _, err := n.client.CreateVM(ctx, &nodev1.CreateVMRequest{
		SandboxId: s.id, Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 1024, DiskGib: 10},
	}); err != nil {
		t.Fatalf("CreateVM: %v", err)
	}
	t.Logf("sandbox %s", s.id)
	s.checkLoop(t, n, true)
	s.chain = uuid.NewV7().String()
	s.gen = 0
	s.snapshot(t, n)
}

// point runs one kill point: the VM is brought to what p needs, the node is
// armed and dies at p, and a new node is checked.
func (s *crashSweep) point(t *testing.T, p string) {
	want := crashWantFor(p)
	n := s.startNode(t)
	if crashIsSuspend(p) {
		s.ensureReady(t, n)
	} else {
		s.ensureKept(t, n)
	}
	before := s.meta(t)
	nodePID := n.cmd.Process.Pid
	started := time.Now()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	switch {
	case p == crashPointReady:
		s.start(t, n, s.mk, nodev1.RestoredFrom_RESTORED_FROM_MEMORY)
		if err := syscall.Kill(nodePID, syscall.SIGKILL); err != nil {
			t.Fatal(err)
		}
		select {
		case <-n.exited:
		case <-time.After(time.Minute):
			t.Fatal("the node did not die of SIGKILL")
		}
		_ = n.conn.Close()
	case crashIsSuspend(p):
		mk := resumekvmKey(t, n.client, s.id)
		s.arm(t, p)
		if _, err := n.client.SuspendVM(ctx, &nodev1.SuspendVMRequest{SandboxId: s.id, Memory: mk}); err == nil {
			t.Fatalf("SuspendVM returned although the node was to die at %s:\n%s", p, n.tail())
		}
		n.waitKilled(t)
		s.mk = mk
	default:
		s.arm(t, p)
		if _, err := n.client.StartVM(ctx, &nodev1.StartVMRequest{SandboxId: s.id, Memory: s.mk}); err == nil {
			t.Fatalf("StartVM returned although the node was to die at %s:\n%s", p, n.tail())
		}
		n.waitKilled(t)
	}
	s.disarm(t)
	t.Logf("%s: the node died %v after the request", p, time.Since(started).Round(time.Millisecond))

	at := s.meta(t)
	qemuPID := 0
	if at.QEMU != nil {
		qemuPID = at.QEMU.PID
	}
	alive := qemuPID != 0 && syscall.Kill(qemuPID, 0) == nil
	if alive != want.qemuAtKill {
		t.Fatalf("%s: QEMU (pid %d) alive at the kill: %v, want %v; vm.json %+v", p, qemuPID, alive, want.qemuAtKill, at)
	}
	if want.outcome == crashAdopted && p == string(pointSuspendReserved) && (before.QEMU == nil || before.QEMU.PID != qemuPID) {
		t.Fatalf("%s: QEMU changed from %+v to pid %d before any save", p, before.QEMU, qemuPID)
	}

	n = s.startNode(t)
	if want.outcome != crashAdopted && qemuPID != 0 {
		deadline := time.Now().Add(time.Minute)
		for syscall.Kill(qemuPID, 0) == nil {
			if time.Now().After(deadline) {
				t.Fatalf("%s: the restarted node left QEMU %d running", p, qemuPID)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	vm, err := n.client.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: s.id})
	if err != nil {
		t.Fatalf("%s: GetVM after the restart: %v", p, err)
	}
	t.Logf("%s: after the restart %s, memory %v, refused %q, from %s", p, vm.State, vm.Memory, vm.MemoryRefused, vm.RestoredFrom)
	after := s.meta(t)
	if after.Loading != nil || after.Saving != nil {
		t.Fatalf("%s: vm.json keeps a mark after the restart: loading %+v saving %+v", p, after.Loading, after.Saving)
	}
	keep := 0
	switch want.outcome {
	case crashAdopted:
		if vm.State != nodev1.VMState_VM_STATE_READY {
			t.Fatalf("%s: %s (%s), want READY adopted", p, vm.State, vm.Error)
		}
		if after.QEMU == nil || after.QEMU.PID != qemuPID || syscall.Kill(qemuPID, 0) != nil {
			t.Fatalf("%s: QEMU after the restart %+v, want the adopted pid %d alive", p, after.QEMU, qemuPID)
		}
		if want.fromMemory && vm.RestoredFrom != nodev1.RestoredFrom_RESTORED_FROM_MEMORY {
			t.Fatalf("%s: restored from %s, want memory", p, vm.RestoredFrom)
		}
		keep = qemuPID
		s.mk = nil
	case crashKept:
		if vm.State != nodev1.VMState_VM_STATE_STOPPED || vm.Memory.GetMemoryId() != s.mk.GetMemoryId() {
			t.Fatalf("%s: %s holding %v, want STOPPED holding %s", p, vm.State, vm.Memory, s.mk.GetMemoryId())
		}
	case crashSaveFailed, crashInterrupted:
		reason := refusedSaveFailed
		if want.outcome == crashInterrupted {
			reason = refusedInterrupted
		}
		if vm.State != nodev1.VMState_VM_STATE_STOPPED || vm.Memory != nil || vm.MemoryRefused != reason {
			t.Fatalf("%s: %s memory %v refused %q (%s), want STOPPED, no memory, %s", p, vm.State, vm.Memory, vm.MemoryRefused, vm.Error, reason)
		}
	}
	s.leftovers(t, nodePID, keep, want.outcome == crashKept)

	switch want.outcome {
	case crashAdopted:
		s.checkLoop(t, n, false)
	case crashSaveFailed, crashInterrupted:
		s.diskCheck(t, n)
		// The snapshot was single use, or never was one: the key boots the
		// disk.
		again := s.start(t, n, s.mk, nodev1.RestoredFrom_RESTORED_FROM_DISK)
		if again.MemoryRefused != refusedMissing {
			t.Fatalf("%s: a resume with the cut snapshot's key refused %q, want missing", p, again.MemoryRefused)
		}
		s.mk = nil
		s.checkLoop(t, n, true)
	}
	t.Logf("%s: done in %v", p, time.Since(started).Round(time.Second))
}

// final runs a whole suspend and resume on the swept VM, stops it, checks its
// disk and deletes it.
func (s *crashSweep) final(t *testing.T) {
	n := s.startNode(t)
	s.ensureKept(t, n)
	s.start(t, n, s.mk, nodev1.RestoredFrom_RESTORED_FROM_MEMORY)
	s.mk = nil
	s.checkLoop(t, n, false)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	if _, err := n.client.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: s.id}); err != nil {
		t.Fatalf("StopVM: %v", err)
	}
	s.diskCheck(t, n)
	if _, err := n.client.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: s.id}); err != nil {
		t.Fatalf("DeleteVM: %v", err)
	}
	if pids := crashProcsNaming(t, s.id); len(pids) != 0 {
		t.Fatalf("processes naming %s after its delete: %v", s.id, pids)
	}
}

// ensureReady brings the VM to READY, creating a fresh one if it is gone or
// FAILED.
func (s *crashSweep) ensureReady(t *testing.T, n *resumekvmNode) {
	t.Helper()
	vm := s.getOrCreate(t, n)
	switch {
	case vm.State == nodev1.VMState_VM_STATE_READY:
	case vm.Memory != nil && s.mk != nil && vm.Memory.MemoryId == s.mk.MemoryId:
		s.start(t, n, s.mk, nodev1.RestoredFrom_RESTORED_FROM_MEMORY)
		s.mk = nil
		s.checkLoop(t, n, false)
	default:
		s.start(t, n, nil, nodev1.RestoredFrom_RESTORED_FROM_DISK)
		s.mk = nil
		s.checkLoop(t, n, true)
	}
}

// ensureKept brings the VM to STOPPED holding a snapshot (s.mk).
func (s *crashSweep) ensureKept(t *testing.T, n *resumekvmNode) {
	t.Helper()
	vm := s.getOrCreate(t, n)
	if vm.State == nodev1.VMState_VM_STATE_STOPPED && vm.Memory != nil && s.mk != nil && vm.Memory.MemoryId == s.mk.MemoryId {
		return
	}
	s.ensureReady(t, n)
	mk := resumekvmKey(t, n.client, s.id)
	resumekvmSuspend(t, n.client, s.id, mk)
	s.mk = mk
}

// getOrCreate returns the VM, after a fresh create when it is gone or FAILED.
func (s *crashSweep) getOrCreate(t *testing.T, n *resumekvmNode) *nodev1.VM {
	t.Helper()
	vm, err := n.client.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: s.id})
	switch {
	case status.Code(err) == codes.NotFound:
		t.Logf("sandbox %s is gone; a fresh VM", s.id)
	case err != nil:
		t.Fatalf("GetVM: %v", err)
	case vm.State == nodev1.VMState_VM_STATE_FAILED:
		t.Logf("sandbox %s is FAILED (%s); a fresh VM", s.id, vm.Error)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		if _, err := n.client.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: s.id}); err != nil {
			t.Fatalf("DeleteVM of the FAILED VM: %v", err)
		}
	default:
		return vm
	}
	s.create(t, n)
	vm, err = n.client.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: s.id})
	if err != nil {
		t.Fatal(err)
	}
	return vm
}

// start runs StartVM with mk (nil: none) and requires READY from want.
func (s *crashSweep) start(t *testing.T, n *resumekvmNode, mk *nodev1.MemoryKey, want nodev1.RestoredFrom) *nodev1.VM {
	t.Helper()
	return resumekvmStart(t, n.client, s.id, mk, want)
}

// meta reads the VM's vm.json.
func (s *crashSweep) meta(t *testing.T) storage.VMMeta {
	t.Helper()
	var meta storage.VMMeta
	raw, err := os.ReadFile(filepath.Join(s.dataDir, "vms", s.id, "vm.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &meta); err != nil {
		t.Fatalf("vm.json: %v", err)
	}
	return meta
}

// checkLoop requires the counter loop to run in the guest's RAM, starting it
// first on a fresh boot, and the log to hold no repeated or falling value.
func (s *crashSweep) checkLoop(t *testing.T, n *resumekvmNode, fresh bool) {
	t.Helper()
	boot := strings.TrimSpace(resumekvmExec(t, n.client, s.id, "cat /proc/sys/kernel/random/boot_id"))
	switch {
	case fresh && s.loops[boot]:
		t.Fatalf("a fresh boot has the boot id %s of an earlier one", boot)
	case fresh:
		pid := s.nextPID
		s.nextPID++
		resumekvmStartProcess(t, n.client, s.id, pid, fmt.Sprintf("crashloop-%d", pid), crashLoopScript)
		s.loops[boot] = true
	case !s.loops[boot]:
		t.Fatalf("boot %s runs no counter loop: the guest's RAM is not the one that was saved", boot)
	}
	const probe = `n0=$(cat ` + crashCounter + ` 2>/dev/null); sleep 1; n1=$(cat ` + crashCounter + ` 2>/dev/null); echo "n0=$n0"; echo "n1=$n1"`
	deadline := time.Now().Add(30 * time.Second)
	for {
		out := resumekvmExec(t, n.client, s.id, probe)
		n0, err0 := strconv.Atoi(resumekvmField(t, out, "n0"))
		n1, err1 := strconv.Atoi(resumekvmField(t, out, "n1"))
		if err0 == nil && err1 == nil && n1 > n0 {
			break
		}
		if !fresh && err0 != nil {
			t.Fatalf("the counter of boot %s is gone after a resume (%q): the RAM was not kept", boot, out)
		}
		if time.Now().After(deadline) {
			t.Fatalf("the counter loop of boot %s does not count: %q", boot, out)
		}
	}
	out := resumekvmExec(t, n.client, s.id, crashLogCheck)
	if strings.Contains(out, "BAD ") {
		t.Fatalf("a RAM ran twice (or went back): the no-repeat log has\n%s", out)
	}
	t.Logf("no-repeat log: %s", strings.TrimSpace(out))
}

// diskCheck checks the STOPPED VM's disk: e2fsck clean, and the next
// generation of its chain equals a full read.
func (s *crashSweep) diskCheck(t *testing.T, n *resumekvmNode) {
	t.Helper()
	full := filepath.Join(t.TempDir(), "full.raw")
	disk := filepath.Join(s.dataDir, "vms", s.id, crashDiskFile)
	if out, err := exec.CommandContext(t.Context(), "qemu-img", "convert", "-f", "qcow2", "-O", "raw", disk, full).CombinedOutput(); err != nil {
		t.Fatalf("qemu-img convert: %v: %s", err, out)
	}
	if out, err := exec.CommandContext(t.Context(), "e2fsck", "-fn", full).CombinedOutput(); err != nil {
		t.Fatalf("e2fsck of the disk: %v\n%s", err, out)
	}
	g := s.snapshot(t, n)
	asm := crashAssemble(t, s.store, s.imageDir, g.GetManifestKey())
	if !resumekvmSameFile(t, asm, full) {
		t.Fatalf("generation %d (%d chunks, %d uploaded) differs from a full read of the disk", s.gen-1, g.GetChunks(), g.GetChunksUploaded())
	}
	t.Logf("disk clean; generation %d equals a full read (%d chunks, %d uploaded)", s.gen-1, g.GetChunks(), g.GetChunksUploaded())
	_ = os.Remove(full)
	_ = os.Remove(asm)
}

// snapshot takes the chain's next generation.
func (s *crashSweep) snapshot(t *testing.T, n *resumekvmNode) *nodev1.Generation {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	g, err := n.client.SnapshotVM(ctx, &nodev1.SnapshotVMRequest{SandboxId: s.id, ChainId: s.chain, Generation: s.gen})
	if err != nil {
		t.Fatalf("SnapshotVM gen %d: %v", s.gen, err)
	}
	s.gen++
	return g
}

// leftovers requires that nothing of the killed node stays: no memory helper
// it started, no QEMU of the sandbox but keep (0: none), and no memory file
// unless the VM holds its snapshot (kept: exactly that one).
func (s *crashSweep) leftovers(t *testing.T, deadNode, keep int, kept bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		helpers := crashHelpersOf(t, deadNode)
		if len(helpers) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("memory helpers %v of the killed node %d are still running", helpers, deadNode)
		}
		time.Sleep(200 * time.Millisecond)
	}
	for _, pid := range crashProcsNaming(t, s.id) {
		if pid != keep {
			t.Fatalf("process %d names %s after the restart (adopted QEMU: %d)", pid, s.id, keep)
		}
	}
	files := resumekvmMemoryFiles(t, s.dataDir, s.id)
	switch {
	case kept && (len(files) != 1 || filepath.Base(files[0]) != s.mk.GetMemoryId()+storage.MemoryFileExt):
		t.Fatalf("memory files %q, want only %s's", files, s.mk.GetMemoryId())
	case !kept && len(files) != 0:
		t.Fatalf("memory files left: %q", files)
	}
}

// crashCmdlines yields every process's pid and argv. A process that ends
// while it is read is left out.
func crashCmdlines(t *testing.T) iter.Seq2[int, []string] {
	t.Helper()
	entries, err := os.ReadDir("/proc")
	if err != nil {
		t.Fatal(err)
	}
	return func(yield func(int, []string) bool) {
		for _, e := range entries {
			pid, err := strconv.Atoi(e.Name())
			if err != nil {
				continue
			}
			raw, err := os.ReadFile(filepath.Join("/proc", e.Name(), "cmdline"))
			if err != nil || len(raw) == 0 {
				continue
			}
			if !yield(pid, strings.Split(strings.TrimSuffix(string(raw), "\x00"), "\x00")) {
				return
			}
		}
	}
}

// crashHelpersOf lists the memory helpers node started (memhelper.Run's argv:
// executable, HelperArg, the parent's pid).
func crashHelpersOf(t *testing.T, node int) []int {
	t.Helper()
	var out []int
	for pid, argv := range crashCmdlines(t) {
		if len(argv) >= 3 && argv[1] == memhelper.HelperArg && argv[2] == strconv.Itoa(node) {
			out = append(out, pid)
		}
	}
	return out
}

// crashProcsNaming lists the processes whose command line names sandbox id.
func crashProcsNaming(t *testing.T, id string) []int {
	t.Helper()
	var out []int
	self := os.Getpid()
	for pid, argv := range crashCmdlines(t) {
		if pid != self && slices.ContainsFunc(argv, func(a string) bool { return strings.Contains(a, id) }) {
			out = append(out, pid)
		}
	}
	return out
}

// crashAssemble builds the raw disk a manifest describes, as
// snapvmKVM.assemble does, from store and the image under imageDir.
func crashAssemble(t *testing.T, store objstore.Store, imageDir, key string) string {
	t.Helper()
	get := func(key string) []byte {
		rc, err := store.Get(t.Context(), key, 0, -1)
		if err != nil {
			t.Fatalf("get %s: %v", key, err)
		}
		defer rc.Close()
		b, err := io.ReadAll(rc)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	man, err := snapformat.DecodeManifest(get(key))
	if err != nil {
		t.Fatalf("decode %s: %v", key, err)
	}
	raw := filepath.Join(t.TempDir(), "gen.raw")
	base := filepath.Join(imageDir, man.Image, "root.qcow2")
	if out, err := exec.CommandContext(t.Context(), "qemu-img", "convert", "-f", "qcow2", "-O", "raw", base, raw).CombinedOutput(); err != nil {
		t.Fatalf("qemu-img convert base: %v: %s", err, out)
	}
	f, err := os.OpenFile(raw, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := f.Truncate(int64(man.DiskBytes)); err != nil {
		t.Fatal(err)
	}
	zero := make([]byte, snapformat.ChunkSize)
	for _, e := range man.Chunks {
		off := int64(e.Index * snapformat.ChunkSize)
		n := man.ChunkLen(e.Index)
		if e.Zero {
			if _, err := f.WriteAt(zero[:n], off); err != nil {
				t.Fatal(err)
			}
			continue
		}
		data, err := snapformat.DecodeChunk(e.Hash, get(snapformat.ChunkKey(e.Hash)), nil)
		if err != nil {
			t.Fatalf("chunk %d: %v", e.Index, err)
		}
		if uint64(len(data)) != n {
			t.Fatalf("chunk %d is %d bytes, want %d", e.Index, len(data), n)
		}
		if _, err := f.WriteAt(data, off); err != nil {
			t.Fatal(err)
		}
	}
	return raw
}

// crashDirStore is an objstore.Store in a directory, so that the node helpers
// the sweep kills and starts again share one store with the test: objects
// under objects/<key>, each written under tmp/ and renamed into place.
type crashDirStore struct {
	root *os.Root
}

// newCrashDirStore opens (and lays out) the store in dir.
func newCrashDirStore(dir string) (*crashDirStore, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	for _, d := range []string{"objects", "tmp"} {
		if err := root.MkdirAll(d, 0o700); err != nil {
			root.Close()
			return nil, err
		}
	}
	return &crashDirStore{root: root}, nil
}

// name is the object's path under the root.
func (s *crashDirStore) name(key string) (string, error) {
	if err := objstore.CheckKey(key); err != nil {
		return "", err
	}
	return path.Join("objects", key), nil
}

// PutIfAbsent implements objstore.Store.
func (s *crashDirStore) PutIfAbsent(ctx context.Context, key string, r io.Reader, size int64) error {
	name, err := s.name(key)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, err := s.root.Stat(name); err == nil {
		return objstore.ErrExists
	}
	tmp := path.Join("tmp", ids.New("put_", 16))
	f, err := s.root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer s.root.Remove(tmp) // gone after the rename; else the put failed
	n, err := io.Copy(f, io.LimitReader(r, size+1))
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	switch {
	case err != nil:
		return err
	case n != size:
		return fmt.Errorf("crash store: %s: read %d bytes, want %d", key, n, size)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.root.MkdirAll(path.Dir(name), 0o700); err != nil {
		return err
	}
	if _, err := s.root.Stat(name); err == nil {
		return objstore.ErrExists
	}
	return s.root.Rename(tmp, name)
}

// Get implements objstore.Store.
func (s *crashDirStore) Get(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	name, err := s.name(key)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := s.root.Open(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, objstore.ErrNotFound
	} else if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	if info.Size() > 0 && offset >= info.Size() {
		f.Close()
		return nil, objstore.ErrInvalidRange
	}
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		f.Close()
		return nil, err
	}
	if length < 0 {
		return f, nil
	}
	return struct {
		io.Reader
		io.Closer
	}{io.LimitReader(f, length), f}, nil
}

// Head implements objstore.Store.
func (s *crashDirStore) Head(ctx context.Context, key string) (objstore.Info, error) {
	name, err := s.name(key)
	if err != nil {
		return objstore.Info{}, err
	}
	if err := ctx.Err(); err != nil {
		return objstore.Info{}, err
	}
	info, err := s.root.Stat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return objstore.Info{}, objstore.ErrNotFound
	} else if err != nil {
		return objstore.Info{}, err
	}
	return objstore.Info{Key: key, Size: info.Size(), Modified: info.ModTime()}, nil
}

// Delete implements objstore.Store.
func (s *crashDirStore) Delete(ctx context.Context, key string) error {
	name, err := s.name(key)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.root.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// List implements objstore.Store.
func (s *crashDirStore) List(ctx context.Context, prefix string) iter.Seq2[objstore.Info, error] {
	return func(yield func(objstore.Info, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(objstore.Info{}, err)
			return
		}
		var found []objstore.Info
		err := fs.WalkDir(s.root.FS(), "objects", func(p string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return err
			}
			key := strings.TrimPrefix(p, "objects/")
			if !strings.HasPrefix(key, prefix) {
				return nil
			}
			info, err := d.Info()
			if errors.Is(err, fs.ErrNotExist) {
				return nil // deleted meanwhile
			} else if err != nil {
				return err
			}
			found = append(found, objstore.Info{Key: key, Size: info.Size(), Modified: info.ModTime()})
			return nil
		})
		if err != nil {
			yield(objstore.Info{}, err)
			return
		}
		slices.SortFunc(found, func(a, b objstore.Info) int { return strings.Compare(a.Key, b.Key) })
		for _, info := range found {
			if !yield(info, nil) {
				return
			}
		}
	}
}

// Presign implements objstore.Store: a directory signs nothing.
func (s *crashDirStore) Presign(context.Context, string, string, time.Duration) (string, error) {
	return "", objstore.ErrPresignUnsupported
}

// TestCrashDirStore: the crash sweep's directory store keeps the object store
// contract.
func TestCrashDirStore(t *testing.T) {
	store, err := newCrashDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.root.Close() })
	objstoretest.Run(t, store, objstoretest.Options{})
	// Another opening of the same directory (a node started again) sees
	// what the first wrote.
	if err := store.PutIfAbsent(t.Context(), "chunks/x", bytes.NewReader([]byte("abc")), 3); err != nil {
		t.Fatal(err)
	}
	again, err := newCrashDirStore(store.root.Name())
	if err != nil {
		t.Fatal(err)
	}
	defer again.root.Close()
	if info, err := again.Head(t.Context(), "chunks/x"); err != nil || info.Size != 3 {
		t.Fatalf("Head from a second opening: %+v, %v", info, err)
	}
}

// TestCrashPoints: the sweep's point choice and kill names, without a VM.
func TestCrashPoints(t *testing.T) {
	for _, tc := range []struct {
		env  string
		want int
	}{
		{"", len(memoryCrashDefault) + 1},
		{"all", len(memorySuspendPoints) + len(memoryResumePoints) + 2},
		{"suspend-file, resume-ready", 2},
	} {
		t.Run(cmp.Or(tc.env, "default"), func(t *testing.T) {
			t.Setenv(crashPointsEnv, tc.env)
			got := crashPoints(t)
			if len(got) != tc.want {
				t.Fatalf("%s=%q: %d points %q, want %d", crashPointsEnv, tc.env, len(got), got, tc.want)
			}
			seen := map[string]bool{}
			for _, p := range got {
				if seen[p] {
					t.Fatalf("point %q twice", p)
				}
				seen[p] = true
			}
		})
	}
	// Every point a suspend passes before the STOPPED commit, and every
	// point a resume passes before Resumed, ends without memory.
	for _, p := range memorySuspendPoints[1 : len(memorySuspendPoints)-1] {
		if w := crashWantFor(string(p)); w.outcome != crashSaveFailed {
			t.Errorf("%s: outcome %d, want save_failed", p, w.outcome)
		}
	}
	for _, p := range memoryResumePoints[1 : len(memoryResumePoints)-1] {
		if w := crashWantFor(string(p)); w.outcome != crashInterrupted {
			t.Errorf("%s: outcome %d, want interrupted", p, w.outcome)
		}
	}
	for at, want := range map[string]string{
		"prepared":   string(pointSuspendJournals),
		"loaded":     string(pointResumeLoaded),
		"first-byte": "first-byte",
		"":           "",
	} {
		if got := (resumekvmNodeConfig{KillAt: at}).killPoint(); got != want {
			t.Errorf("KillAt %q kills at %q, want %q", at, got, want)
		}
	}
	arm := filepath.Join(t.TempDir(), "arm")
	cfg := resumekvmNodeConfig{KillAt: "loaded", ArmFile: arm}
	if got := cfg.killPoint(); got != "" {
		t.Errorf("an absent arm file kills at %q, want nowhere", got)
	}
	if err := os.WriteFile(arm, []byte("resume-running\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := cfg.killPoint(); got != string(pointResumeRunning) {
		t.Errorf("the arm file kills at %q, want resume-running", got)
	}
}
