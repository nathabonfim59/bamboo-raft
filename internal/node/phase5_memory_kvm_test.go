package node

// Memory snapshots on real VMs (Phase 5, milestone 2, package B4a).
//
// TestKVMMemoryFileSize and TestKVMFreePageReporting need BBRAFT_TEST_KVM=1
// and BBRAFT_TEST_IMAGE_DIR like the other in-process KVM tests (requireKVM),
// sudo in the guest without a password (the image's `user` has it), and the
// guest agent's PrepareSuspend (package B3). The memory helper is the real
// one: TestMain dispatches its re-execution (memhelper.RunIfSelected), so the
// host must allow it to mlockall and drop to its hardened form as bbraft-node
// does. Both skip without their variables:
//
//	BBRAFT_TEST_KVM=1 BBRAFT_TEST_IMAGE_DIR=<image collection> \
//	go test ./internal/node -run '^TestKVM(MemoryFileSize|FreePageReporting)$' -v -timeout 40m
//
// Each test has a red control in the same run: the same workload with the
// balloon's free-page-reporting=off (a qemu-system-x86_64 shim first on PATH
// rewrites the one argument). A control that does not show the large number
// fails the test as too weak to prove anything.

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"uuid"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/memkey"
	"github.com/nathabonfim59/bamboo-raft/internal/node/jailer"
	"github.com/nathabonfim59/bamboo-raft/internal/node/memhelper"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qmp"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	// memkvmFileMax is design §8's acceptance bound for the snapshot of an
	// 8 GiB VM after the workload and drop_caches, with reporting on.
	memkvmFileMax = 250 << 20
	// memkvmRSSOver is TestKVMFreePageReporting's bound over the idle RSS.
	// QEMU's RSS holds more than the guest's pages: after the workload it
	// keeps about 300 MiB of its own over idle even when reporting is done
	// (an 8 GiB guest on a nested KVM test machine: RSS 1013-1044 MiB against 709 idle, while a
	// snapshot taken at that point held 165 MiB of guest RAM). So the RSS
	// bound is 512 MiB, still GiBs below what reporting off leaves
	// (memkvmControlMin), and the guest side is bounded by memkvmFileMax.
	memkvmRSSOver = 512 << 20
	// memkvmControlMin is what the red control must show (file size, or RSS
	// over idle) with reporting off; less means the workload proves nothing.
	memkvmControlMin = 2 << 30
	// memkvmWorkload fills the guest's memory, then frees it: pack /usr
	// (page cache of every file read and of the archive written), 3 GiB of
	// random data in a tmpfs that is then removed, and the archive removed.
	// Random data does not compress: freed pages that still hold it show
	// in the snapshot and in QEMU's RSS unless the guest reported them.
	memkvmWorkload = `set -e
sudo -n mkdir -p /var/tmp/memkvm/shm
sudo -n tar -C / -cf /var/tmp/memkvm/usr.tar usr || [ $? -eq 1 ]
sudo -n mount -t tmpfs -o size=4G memkvm /var/tmp/memkvm/shm
sudo -n sh -c 'head -c 3G /dev/urandom > /var/tmp/memkvm/shm/fill'
sudo -n umount /var/tmp/memkvm/shm
sudo -n rm -f /var/tmp/memkvm/usr.tar
sync`
	// memkvmDropCaches is what PrepareSuspend's drop_caches does, for the
	// test without a suspend.
	memkvmDropCaches = `sync; echo 3 | sudo -n tee /proc/sys/vm/drop_caches >/dev/null`
)

// memkvmShimReportingOff puts a qemu-system-x86_64 first on PATH that execs
// the real one with free-page-reporting=off; the unjailed launcher resolves
// QEMU by name, and exec keeps QEMU's pid the launcher's child.
func memkvmShimReportingOff(t *testing.T) {
	t.Helper()
	real, err := exec.LookPath("qemu-system-x86_64")
	if err != nil {
		t.Fatalf("qemu-system-x86_64: %v", err)
	}
	dir := t.TempDir()
	script := fmt.Sprintf(`#!/bin/sh
for a in "$@"; do
	shift
	case "$a" in
	virtio-balloon-pci,free-page-reporting=on) set -- "$@" virtio-balloon-pci,free-page-reporting=off ;;
	*) set -- "$@" "$a" ;;
	esac
done
exec %q "$@"
`, real)
	if err := os.WriteFile(filepath.Join(dir, "qemu-system-x86_64"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

// memkvmVM boots an 8 GiB, 4 vCPU VM on a node with memory snapshots on.
func memkvmVM(t *testing.T, imageDir string) (*Manager, nodev1.NodeClient, string) {
	t.Helper()
	m := newKVMManagerWith(t, imageDir, func(cfg *Config) { cfg.MemorySnapshotsMax = 64 << 30 })
	client := startNodeClient(t, &harness{mg: m})
	id := ids.Sandbox()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	if _, err := client.CreateVM(ctx, &nodev1.CreateVMRequest{
		SandboxId: id, Resources: &nodev1.Resources{Vcpus: 4, MemoryMib: 8 << 10, DiskGib: 10},
	}); err != nil {
		t.Fatalf("CreateVM: %v", err)
	}
	t.Cleanup(func() {
		dctx, dcancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer dcancel()
		if _, err := client.DeleteVM(dctx, &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
			t.Errorf("DeleteVM: %v", err)
		}
	})
	return m, client, id
}

// memkvmExec runs command in the guest and fails on a nonzero exit.
func memkvmExec(t *testing.T, client nodev1.NodeClient, id, command string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	res, err := nodetest.Exec(ctx, client, &nodev1.ExecRequest{SandboxId: id, Command: command})
	if err != nil {
		t.Fatalf("Exec(%q): %v", command, err)
	}
	if code := res.Exit.GetExitCode(); code != 0 {
		t.Fatalf("Exec(%q): exit %d\nstderr: %s", command, code, res.Stderr)
	}
}

// memkvmSuspend suspends id with a fresh key sealed to the node's key pair
// and returns the size of the snapshot it kept.
func memkvmSuspend(t *testing.T, client nodev1.NodeClient, id string) uint64 {
	t.Helper()
	info, err := client.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil || !info.MemorySnapshots {
		t.Fatalf("Info: memory_snapshots %v, %v", info.GetMemorySnapshots(), err)
	}
	key := make([]byte, memkey.KeySize)
	rand.Read(key)
	mid := ids.New("mem_", 12)
	sealed, err := memkey.Seal(info.MemoryKeyPublic, id, mid, key)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	start := time.Now()
	vm, err := client.SuspendVM(ctx, &nodev1.SuspendVMRequest{
		SandboxId: id, Memory: &nodev1.MemoryKey{MemoryId: mid, SealedKey: sealed, KeyId: info.MemoryKeyId},
	})
	if err != nil {
		t.Fatalf("SuspendVM: %v", err)
	}
	if vm.GetMemory() == nil {
		t.Fatalf("SuspendVM kept no memory: refused %q", vm.GetMemoryRefused())
	}
	t.Logf("SuspendVM: %d MiB in %v", vm.Memory.SizeBytes>>20, time.Since(start).Round(time.Millisecond))
	return vm.Memory.SizeBytes
}

// memkvmSettledRSS is QEMU's RSS once it holds still (waitRSSSettled with
// the node's own bounds), for VM id on m.
func memkvmSettledRSS(t *testing.T, m *Manager, id string) uint64 {
	t.Helper()
	pid := lazyKVMPID(m, id)
	if pid == 0 {
		t.Fatal("the VM has no QEMU")
	}
	settled, err := waitRSSSettled(t.Context(), procRSS{}, pid, rssSettleDefault)
	if err != nil {
		t.Fatalf("QEMU RSS: %v", err)
	}
	rss, err := procRSS{}.RSS(pid)
	if err != nil {
		t.Fatalf("QEMU RSS: %v", err)
	}
	if !settled {
		t.Logf("QEMU RSS did not settle within %v; read %d MiB", rssSettleDefault.max, rss>>20)
	}
	return rss
}

// TestKVMMemoryFileSize: after the workload, a suspend (drop_caches, free
// page reporting, the RSS wait) keeps an 8 GiB VM's RAM in at most 250 MiB;
// with reporting off the same workload leaves at least 2 GiB.
func TestKVMMemoryFileSize(t *testing.T) {
	imageDir := requireKVM(t)
	t.Run("ReportingOn", func(t *testing.T) {
		_, client, id := memkvmVM(t, imageDir)
		memkvmExec(t, client, id, memkvmWorkload)
		if size := memkvmSuspend(t, client, id); size > memkvmFileMax {
			t.Errorf("the snapshot is %d MiB, bound %d MiB", size>>20, memkvmFileMax>>20)
		}
	})
	t.Run("RedControlReportingOff", func(t *testing.T) {
		memkvmShimReportingOff(t)
		_, client, id := memkvmVM(t, imageDir)
		memkvmExec(t, client, id, memkvmWorkload)
		if size := memkvmSuspend(t, client, id); size < memkvmControlMin {
			t.Errorf("with reporting off the snapshot is only %d MiB (want at least %d MiB): the control is too weak", size>>20, memkvmControlMin>>20)
		}
	})
}

// TestKVMFreePageReporting (package A4's QEMU-RSS form, no suspend): after
// the workload and drop_caches, QEMU's RSS comes back to within 512 MiB
// (memkvmRSSOver: QEMU's own memory included) of the idle VM's; with
// reporting off it stays at least 2 GiB above.
func TestKVMFreePageReporting(t *testing.T) {
	imageDir := requireKVM(t)
	run := func(t *testing.T) (idle, after uint64) {
		m, client, id := memkvmVM(t, imageDir)
		idle = memkvmSettledRSS(t, m, id)
		memkvmExec(t, client, id, memkvmWorkload)
		memkvmExec(t, client, id, memkvmDropCaches)
		after = memkvmSettledRSS(t, m, id)
		t.Logf("QEMU RSS: idle %d MiB, after the workload and drop_caches %d MiB", idle>>20, after>>20)
		return idle, after
	}
	t.Run("ReportingOn", func(t *testing.T) {
		if idle, after := run(t); after > idle+memkvmRSSOver {
			t.Errorf("QEMU RSS %d MiB, bound idle %d MiB + %d MiB", after>>20, idle>>20, memkvmRSSOver>>20)
		}
	})
	t.Run("RedControlReportingOff", func(t *testing.T) {
		memkvmShimReportingOff(t)
		if idle, after := run(t); after < idle+memkvmControlMin {
			t.Errorf("with reporting off QEMU RSS is only %d MiB over idle (want at least %d MiB): the control is too weak", (after-min(after, idle))>>20, memkvmControlMin>>20)
		}
	})
}

// memkvmTimedRSS is an rssReader that records when the suspend's RSS wait
// read first and last: how long the wait took.
type memkvmTimedRSS struct {
	mu          sync.Mutex
	inner       rssReader
	first, last time.Time
	reads       int
}

// RSS implements rssReader.
func (r *memkvmTimedRSS) RSS(pid int) (uint64, error) {
	r.mu.Lock()
	now := time.Now()
	if r.first.IsZero() {
		r.first = now
	}
	r.last, r.reads = now, r.reads+1
	r.mu.Unlock()
	return r.inner.RSS(pid)
}

// take returns the wait's span and reads since the last take, and resets.
func (r *memkvmTimedRSS) take() (time.Duration, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	d, n := r.last.Sub(r.first), r.reads
	r.first, r.last, r.reads = time.Time{}, time.Time{}, 0
	return d, n
}

// TestKVMMemorySettleWindow (G1): the RSS settle's window, old (2 s) against
// new (rssSettleDefault, 5 s), on the same 8 GiB guest and the same workload
// (memkvmWorkload; PrepareSuspend drops the caches): the workload, a suspend
// with the new window, a resume from memory, the workload again, a suspend
// with the old window. Each suspend's snapshot size, the settle wait's span
// and the whole SuspendVM time are logged as FPR-SETTLE lines. The test
// requires only that the first snapshot, design §8's scenario, is within its
// bound (memkvmFileMax); the second is evidence. The two are not compared:
// the second suspend follows a resume, which makes it 65-70 MiB bigger
// whichever the window, and whether a 2 s window ends inside a reporting
// pause is timing luck on a given host
// (TestWaitRSSSettledOutlastsReportingPasses proves the window).
// Needs what TestKVMMemoryFileSize needs:
//
//	BBRAFT_TEST_KVM=1 BBRAFT_TEST_IMAGE_DIR=<image collection> \
//	go test ./internal/node -run '^TestKVMMemorySettleWindow$' -v -timeout 30m
func TestKVMMemorySettleWindow(t *testing.T) {
	imageDir := requireKVM(t)
	m, client, id := memkvmVM(t, imageDir)
	timed := &memkvmTimedRSS{inner: m.memRSS}
	// Set between calls made from this goroutine (SuspendVM is called on m
	// directly, not through the client), so the suspend sees them.
	m.memRSS = timed
	// The production window takes the first suspend, design §8's scenario (a
	// fresh guest, the workload, the caches dropped), and is held to its
	// bound. The old window takes the second, after a memory resume and the
	// workload again, and is only logged: a suspend after a resume comes out
	// 65-70 MiB bigger whichever the window (docs/node.md).
	for i, w := range []struct {
		name    string
		p       rssSettle
		bounded bool
	}{
		{"new window (rssSettleDefault)", rssSettleDefault, true},
		{"old 2 s window", memkvmSettleOld, false},
	} {
		m.memSettle = w.p
		memkvmExec(t, client, id, memkvmWorkload)
		mk := resumekvmKey(t, client, id)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
		start := time.Now()
		vm, err := m.SuspendVM(ctx, &nodev1.SuspendVMRequest{SandboxId: id, Memory: mk})
		took := time.Since(start)
		cancel()
		if err != nil {
			t.Fatalf("%s: SuspendVM: %v", w.name, err)
		}
		if vm.GetMemory() == nil {
			t.Fatalf("%s: SuspendVM kept no memory: refused %q", w.name, vm.GetMemoryRefused())
		}
		wait, reads := timed.take()
		if w.bounded && vm.Memory.SizeBytes > memkvmFileMax {
			t.Errorf("%s: snapshot %d MiB, bound %d MiB (design §8)", w.name, vm.Memory.SizeBytes>>20, memkvmFileMax>>20)
		}
		t.Logf("FPR-SETTLE window %s (window %v, max %v): snapshot %d MiB; settle wait %v (%d reads; %v means it timed out); SuspendVM %v",
			w.name, w.p.window, w.p.max, vm.Memory.SizeBytes>>20, wait.Round(10*time.Millisecond), reads, w.p.max, took.Round(10*time.Millisecond))
		if i == 0 {
			resumekvmStart(t, client, id, mk, nodev1.RestoredFrom_RESTORED_FROM_MEMORY)
		}
	}
}

// memkvmDiagGuest runs command in the guest and logs its output whatever the
// exit status: a diagnostic never fails on what it reads.
func memkvmDiagGuest(t *testing.T, client nodev1.NodeClient, id, command string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	res, err := nodetest.Exec(ctx, client, &nodev1.ExecRequest{SandboxId: id, Command: command})
	if err != nil {
		t.Logf("FPR-DIAG guest %q: %v", command, err)
		return
	}
	t.Logf("FPR-DIAG guest %q: exit %d\n%s%s", command, res.Exit.GetExitCode(), res.Stdout, res.Stderr)
}

// memkvmDiagHost logs QEMU's RSS and its balloon (query-balloon) at a point.
func memkvmDiagHost(t *testing.T, m *Manager, id, point string) {
	t.Helper()
	pid := lazyKVMPID(m, id)
	if pid == 0 {
		t.Logf("FPR-DIAG host %s: the VM has no QEMU", point)
		return
	}
	rss, err := procRSS{}.RSS(pid)
	t.Logf("FPR-DIAG host %s: QEMU pid %d RSS %d MiB (err %v)", point, pid, rss>>20, err)
	m.mu.Lock()
	v := m.vms[id]
	m.mu.Unlock()
	if v == nil {
		return
	}
	v.mu.Lock()
	proc := v.process
	v.mu.Unlock()
	src, ok := proc.(interface{ QMP() *qmp.Client })
	if !ok || src.QMP() == nil {
		t.Logf("FPR-DIAG host %s: no QMP client on this process", point)
		return
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var out map[string]any
	if err := src.QMP().Execute(ctx, "query-balloon", nil, &out); err != nil {
		t.Logf("FPR-DIAG host %s: query-balloon: %v", point, err)
		return
	}
	t.Logf("FPR-DIAG host %s: query-balloon %v", point, out)
}

// TestKVMFreePageDiag is a diagnostic, never a verdict (it fails only when
// the VM cannot boot): it boots one 8 GiB VM and logs, as FPR-DIAG lines,
// what decides whether free page reporting works: the balloon device on
// QEMU's command line, query-balloon, the guest's virtio_balloon module and
// features, page_reporting_order, dmesg, free -m and QEMU's RSS before and
// after a 2 GiB tmpfs write, its removal and drop_caches, and the host's
// THP setting; then TestKVMFreePageReporting's own workload with QEMU's RSS
// each second for 90 s and the RSS settle's verdicts on it
// (memkvmDiagSettle). Needs BBRAFT_TEST_KVM=1 and BBRAFT_TEST_IMAGE_DIR.
func TestKVMFreePageDiag(t *testing.T) {
	imageDir := requireKVM(t)
	m, client, id := memkvmVM(t, imageDir)
	for _, f := range []string{
		"/sys/kernel/mm/transparent_hugepage/enabled",
		"/sys/kernel/mm/transparent_hugepage/defrag",
		"/sys/kernel/mm/transparent_hugepage/shmem_enabled",
	} {
		b, err := os.ReadFile(f)
		t.Logf("FPR-DIAG host %s: %s (err %v)", f, strings.TrimSpace(string(b)), err)
	}
	if pid := lazyKVMPID(m, id); pid != 0 {
		b, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
		if err != nil {
			t.Logf("FPR-DIAG host cmdline: %v", err)
		}
		for _, a := range strings.Split(string(b), "\x00") {
			if strings.Contains(a, "balloon") || strings.Contains(a, "-machine") || strings.HasPrefix(a, "q35") || strings.HasPrefix(a, "memory") {
				t.Logf("FPR-DIAG host QEMU argument: %s", a)
			}
		}
	}
	memkvmDiagHost(t, m, id, "idle")
	memkvmDiagGuest(t, client, id, `uname -r; lsmod | grep -i virtio_balloon; ls -d /sys/bus/virtio/drivers/virtio_balloon/*/ ; for f in /sys/bus/virtio/drivers/virtio_balloon/*/features; do echo "$f: $(cat $f)"; done; for f in /sys/module/page_reporting/parameters/*; do echo "$f: $(cat $f)"; done; dmesg | grep -i -E 'balloon|report'; free -m`)
	memkvmDiagGuest(t, client, id, `sudo -n mkdir -p /var/tmp/memkvm/shm && sudo -n mount -t tmpfs -o size=3G memkvm /var/tmp/memkvm/shm && sudo -n sh -c 'head -c 2G /dev/urandom > /var/tmp/memkvm/shm/fill'; free -m`)
	memkvmDiagHost(t, m, id, "after the 2 GiB write")
	memkvmDiagGuest(t, client, id, `sudo -n rm -f /var/tmp/memkvm/shm/fill; sudo -n umount /var/tmp/memkvm/shm; free -m`)
	memkvmDiagHost(t, m, id, "after rm and umount")
	memkvmDiagGuest(t, client, id, memkvmDropCaches+`; free -m`)
	for _, wait := range []time.Duration{0, 20 * time.Second, 20 * time.Second, 20 * time.Second, 60 * time.Second} {
		time.Sleep(wait)
		memkvmDiagHost(t, m, id, fmt.Sprintf("after drop_caches (+%v since the last)", wait))
	}
	memkvmDiagGuest(t, client, id, `free -m; dmesg | grep -i -E 'balloon|report'; grep -E 'MemFree|MemAvailable|AnonHugePages|Hugepagesize' /proc/meminfo`)
	memkvmDiagSettle(t, m, client, id)
}

// memkvmDiagSettleFor is how long memkvmDiagSettle samples QEMU's RSS.
const memkvmDiagSettleFor = 90 * time.Second

// memkvmSettleOld is the RSS settle as production had it before G1: a 2 s
// window, which fits into a pause of free page reporting.
var memkvmSettleOld = rssSettle{max: rssSettleMax, window: 2 * time.Second, every: rssSettleEvery}

// memkvmDiagSettle (G1) runs TestKVMFreePageReporting's workload and
// drop_caches on the diagnostic VM, then logs, as FPR-SETTLE lines, QEMU's RSS
// every second for 90 s and, from the same moment, what waitRSSSettled decides
// on the live process: with the node's own bounds (what memkvmSettledRSS and
// the suspend use), the old 2 s window, and 2, 4 and 5 s windows with a
// 90 s bound. Free page reporting runs in
// passes PAGE_REPORTING_DELAY (2 s) apart, each reporting a part of the free
// list; a 2 s window can fit between two passes and call the RSS settled while
// most of the freed memory is still unreported. The lines say whether it does.
// Never a failure.
func memkvmDiagSettle(t *testing.T, m *Manager, client nodev1.NodeClient, id string) {
	t.Helper()
	memkvmDiagGuest(t, client, id, memkvmWorkload+`; free -m`)
	memkvmDiagHost(t, m, id, "after the workload")
	memkvmDiagGuest(t, client, id, memkvmDropCaches+`; free -m`)
	pid := lazyKVMPID(m, id)
	if pid == 0 {
		t.Logf("FPR-SETTLE: the VM has no QEMU")
		return
	}
	start := time.Now()
	type verdict struct {
		name    string
		p       rssSettle
		settled bool
		err     error
		after   time.Duration
		rss     uint64
	}
	verdicts := []verdict{
		{name: "production (memkvmSettledRSS, the suspend)", p: rssSettleDefault},
		{name: "2 s window, 30 s max (production before G1)", p: memkvmSettleOld},
		{name: "2 s window, 90 s max", p: rssSettle{max: memkvmDiagSettleFor, window: 2 * time.Second, every: rssSettleEvery}},
		{name: "4 s window, 90 s max", p: rssSettle{max: memkvmDiagSettleFor, window: 4 * time.Second, every: rssSettleEvery}},
		{name: "5 s window, 90 s max", p: rssSettle{max: memkvmDiagSettleFor, window: 5 * time.Second, every: rssSettleEvery}},
	}
	var wg sync.WaitGroup
	for i := range verdicts {
		v := &verdicts[i]
		wg.Go(func() {
			v.settled, v.err = waitRSSSettled(t.Context(), procRSS{}, pid, v.p)
			v.after = time.Since(start)
			v.rss, _ = procRSS{}.RSS(pid) // a failed read shows as 0 MiB next to v.err
		})
	}
	for s := range int(memkvmDiagSettleFor/time.Second) + 1 {
		time.Sleep(time.Until(start.Add(time.Duration(s) * time.Second)))
		rss, err := procRSS{}.RSS(pid)
		t.Logf("FPR-SETTLE +%02ds QEMU RSS %d MiB (err %v)", s, rss>>20, err)
	}
	wg.Wait()
	for _, v := range verdicts {
		t.Logf("FPR-SETTLE verdict %s (window %v, every %v, max %v): settled %v after %v, RSS then %d MiB (err %v)",
			v.name, v.p.window, v.p.every, v.p.max, v.settled, v.after.Round(10*time.Millisecond), v.rss>>20, v.err)
	}
}

// ---- Package B4b: memory resume on real VMs ----
//
// These need what B4a's tests need (BBRAFT_TEST_KVM=1, BBRAFT_TEST_IMAGE_DIR,
// the guest agent's PrepareSuspend and Resumed from package B3, a host that
// lets the memory helper mlockall), and run as the node's unprivileged user:
//
//	TestKVMMemoryIdentity, TestKVMMemoryBitmap, TestKVMMemoryNestedKVM
//	(nested KVM: the guest needs /dev/kvm), TestKVMMemoryConformance
//	(nodetest Phase5/Memory, unjailed in-process), TestKVMMemoryUnlinkBeforeLoad
//	and TestKVMMemoryRestartRule (a node re-executed from the test binary,
//	SIGKILLed at a point of the load, then restarted on the same data dir).
//
// TestKVMMemoryTap (nodetest Phase5/Memory and the network identity on real
// TAP) is a TAP/SSH acceptance test instead: root, kvmNetGateEnv=1 and the
// network acceptance image variables (kvmNetRequireAcceptance). The jailed
// Phase5/Memory run is M3's (the binary gets its memory flag in C3).
//
// Each kill test re-runs with its D1 rule removed by setting
// BBRAFT_TEST_MEMORY_MUTATION (resumekvmMutationEnv) to unlink-before-load or
// restart-rule; read only here, in the test binary, it sets
// Config.memoryMutations, which production can't set. With its rule removed
// the matching test must fail.

// resumekvmMutationEnv names the D1 rule a kill test's re-run removes.
const resumekvmMutationEnv = "BBRAFT_TEST_MEMORY_MUTATION"

// resumekvmMutation is the mutation resumekvmMutationEnv asks for.
func resumekvmMutation(t *testing.T) memoryMutations {
	t.Helper()
	switch v := os.Getenv(resumekvmMutationEnv); v {
	case "":
		return memoryMutations{}
	case "unlink-before-load":
		t.Log("MUTATION: the file is unlinked only after Resumed (unlink-before-load removed)")
		return memoryMutations{keepFileUntilReady: true}
	case "restart-rule":
		t.Log("MUTATION: a restarted node adopts a loading QEMU (restart rule removed)")
		return memoryMutations{adoptLoading: true}
	default:
		t.Fatalf("%s=%q: want unlink-before-load or restart-rule", resumekvmMutationEnv, v)
		return memoryMutations{}
	}
}

// resumekvmFileFaults is MemoryFaults across processes: a file
// <dir>/<sandbox>.<step> holding the refusal fails that step once.
type resumekvmFileFaults string

func (d resumekvmFileFaults) MemoryFault(id string, step MemoryStep) string {
	p := filepath.Join(string(d), id+"."+string(step))
	b, err := os.ReadFile(p)
	if err != nil {
		return ""
	}
	_ = os.Remove(p)
	return strings.TrimSpace(string(b))
}

// resumekvmFaultsFor is the MemoryFaults of a node helper: nil without dir.
func resumekvmFaultsFor(dir string) MemoryFaults {
	if dir == "" {
		return nil
	}
	return resumekvmFileFaults(dir)
}

// resumekvmKey seals a fresh snapshot key for id to the node's key pair.
func resumekvmKey(t *testing.T, client nodev1.NodeClient, id string) *nodev1.MemoryKey {
	t.Helper()
	info, err := client.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil || !info.MemorySnapshots {
		t.Fatalf("Info: memory_snapshots %v, %v", info.GetMemorySnapshots(), err)
	}
	key := make([]byte, memkey.KeySize)
	rand.Read(key)
	mid := ids.New("mem_", 12)
	sealed, err := memkey.Seal(info.MemoryKeyPublic, id, mid, key)
	if err != nil {
		t.Fatal(err)
	}
	return &nodev1.MemoryKey{MemoryId: mid, SealedKey: sealed, KeyId: info.MemoryKeyId}
}

// resumekvmSuspend suspends id with mk and requires a kept snapshot.
func resumekvmSuspend(t *testing.T, client nodev1.NodeClient, id string, mk *nodev1.MemoryKey) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	start := time.Now()
	vm, err := client.SuspendVM(ctx, &nodev1.SuspendVMRequest{SandboxId: id, Memory: mk})
	if err != nil {
		t.Fatalf("SuspendVM: %v", err)
	}
	if vm.GetMemory() == nil || vm.State != nodev1.VMState_VM_STATE_STOPPED {
		t.Fatalf("SuspendVM: %s, no memory kept: refused %q", vm.State, vm.GetMemoryRefused())
	}
	t.Logf("SuspendVM: %d MiB in %v", vm.Memory.SizeBytes>>20, time.Since(start).Round(time.Millisecond))
}

// resumekvmStart starts id with mk (nil: no memory) and requires READY from
// want; it returns the VM.
func resumekvmStart(t *testing.T, client nodev1.NodeClient, id string, mk *nodev1.MemoryKey, want nodev1.RestoredFrom) *nodev1.VM {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	start := time.Now()
	vm, err := client.StartVM(ctx, &nodev1.StartVMRequest{SandboxId: id, Memory: mk})
	if err != nil {
		t.Fatalf("StartVM: %v", err)
	}
	if vm.State != nodev1.VMState_VM_STATE_READY || vm.RestoredFrom != want {
		t.Fatalf("StartVM: %s from %s (refused %q, error %q), want READY from %s", vm.State, vm.RestoredFrom, vm.MemoryRefused, vm.Error, want)
	}
	t.Logf("StartVM from %s in %v", vm.RestoredFrom, time.Since(start).Round(time.Millisecond))
	return vm
}

// resumekvmExec runs command in the guest, fails on a nonzero exit and
// returns its stdout.
func resumekvmExec(t *testing.T, client nodev1.NodeClient, id, command string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	res, err := nodetest.Exec(ctx, client, &nodev1.ExecRequest{SandboxId: id, Command: command})
	if err != nil {
		t.Fatalf("Exec(%q): %v", command, err)
	}
	if code := res.Exit.GetExitCode(); code != 0 {
		t.Fatalf("Exec(%q): exit %d\nstdout: %s\nstderr: %s", command, code, res.Stdout, res.Stderr)
	}
	return res.Stdout
}

// resumekvmCreate creates a 2 vCPU, 2 GiB VM on client and deletes it at the
// end of the test.
func resumekvmCreate(t *testing.T, client nodev1.NodeClient) string {
	t.Helper()
	id := ids.Sandbox()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	if _, err := client.CreateVM(ctx, &nodev1.CreateVMRequest{
		SandboxId: id, Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 10},
	}); err != nil {
		t.Fatalf("CreateVM: %v", err)
	}
	t.Cleanup(func() {
		dctx, dcancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer dcancel()
		if _, err := client.DeleteVM(dctx, &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
			t.Errorf("DeleteVM(%s): %v", id, err)
		}
	})
	return id
}

// resumekvmOutput is what the node's journal holds of a captured command's
// stdout.
func resumekvmOutput(t *testing.T, client nodev1.NodeClient, id, cmd string) (string, bool) {
	t.Helper()
	var out strings.Builder
	var offset int64
	for {
		res, err := client.ReadCommandOutput(t.Context(), &nodev1.ReadCommandOutputRequest{
			SandboxId: id, CommandId: cmd, Stream: nodev1.OutputStream_OUTPUT_STREAM_STDOUT, Offset: offset,
		})
		if err != nil {
			t.Fatalf("ReadCommandOutput(%s): %v", cmd, err)
		}
		out.Write(res.Data)
		offset = res.Offset + int64(len(res.Data))
		if len(res.Data) == 0 || offset >= res.Size {
			return out.String(), res.Done
		}
	}
}

// resumekvmWaitOutput waits until the journal of cmd holds want.
func resumekvmWaitOutput(t *testing.T, client nodev1.NodeClient, id, cmd, want string, within time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		out, _ := resumekvmOutput(t, client, id, cmd)
		if strings.Contains(out, want) {
			return out
		}
		if time.Now().After(deadline) {
			t.Fatalf("the journal of %s holds %q, still no %q after %v", cmd, out, want, within)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// resumekvmStartProcess starts a detached, captured command.
func resumekvmStartProcess(t *testing.T, client nodev1.NodeClient, id string, pid uint32, cmd, text string) {
	t.Helper()
	if _, err := client.StartProcess(t.Context(), &nodev1.StartProcessRequest{
		SandboxId: id, ProcessId: pid, CommandId: cmd, Command: text, Capture: &nodev1.Capture{Enabled: true},
	}); err != nil {
		t.Fatalf("StartProcess(%s): %v", cmd, err)
	}
}

// resumekvmField returns the value of "name=value" in out.
func resumekvmField(t *testing.T, out, name string) string {
	t.Helper()
	for line := range strings.Lines(out) {
		if v, ok := strings.CutPrefix(strings.TrimSpace(line), name+"="); ok {
			return v
		}
	}
	t.Fatalf("no %s= in %q", name, out)
	return ""
}

// resumekvmManager is an unjailed in-process node with memory snapshots on
// and the mutation of resumekvmMutationEnv.
func resumekvmManager(t *testing.T, imageDir string, configure func(*Config)) (*Manager, nodev1.NodeClient) {
	t.Helper()
	m := newKVMManagerWith(t, imageDir, func(cfg *Config) {
		cfg.MemorySnapshotsMax = 64 << 30
		cfg.memoryMutations = resumekvmMutation(t)
		if configure != nil {
			configure(cfg)
		}
	})
	return m, startNodeClient(t, &harness{mg: m})
}

// resumekvmIdentityScript prints what a resume must keep or change, one
// name=value a line.
const resumekvmIdentityScript = `echo "boot_id=$(cat /proc/sys/kernel/random/boot_id)"
echo "now_ns=$(date +%s%N)"
echo "hostname=$(hostname)"
echo "etc_hostname=$(cat /etc/hostname)"
echo "ssh_key=$(cat /etc/ssh/ssh_host_ed25519_key.pub | cut -d' ' -f2)"
echo "exec_cgroup=$(cat /proc/self/cgroup)"`

// TestKVMMemoryIdentity: a memory resume keeps the guest's RAM and gives it
// the node's time: the same boot (boot_id), the same detached process (pid,
// cgroup bbraft-guest.service/commands) whose output after the resume goes on
// in the same journal; units in machine.slice and user.slice frozen by
// PrepareSuspend run again (same pid, cgroup.freeze 0); the clock within 1 s
// of the host's; SSH host key and /etc/hostname unchanged; the guest agent
// logged the finished resume (it reseeds the CRNG with the node's seed before
// that line; the kernel itself logs no reseed). The resumed VM's argv, built
// for the jailed launcher, passes the jailer's resume validation (the jailed
// run itself is M3's). The network part is TestKVMMemoryTap's.
func TestKVMMemoryIdentity(t *testing.T) {
	imageDir := requireKVM(t)
	m, client := resumekvmManager(t, imageDir, nil)
	id := resumekvmCreate(t, client)

	resumekvmStartProcess(t, client, id, 1, "proc",
		`echo "pid=$$"; echo "cgroup=$(cat /proc/self/cgroup)"; i=0; while [ ! -e /tmp/resumekvm-stop ]; do i=$((i+1)); echo "tick=$i"; sleep 0.2; done; echo after-resume-end`)
	first := resumekvmWaitOutput(t, client, id, "proc", "tick=3", time.Minute)
	pid := resumekvmField(t, first, "pid")
	if cg := resumekvmField(t, first, "cgroup"); !strings.Contains(cg, "bbraft-guest.service/commands") {
		t.Fatalf("the detached process runs in %q, want bbraft-guest.service/commands", cg)
	}
	resumekvmExec(t, client, id, `sudo -n systemd-run --quiet --unit=resumekvm-machine --slice=machine.slice sleep 3600 &&
sudo -n systemd-run --quiet --unit=resumekvm-user --slice=user.slice --uid=user sleep 3600`)
	units := `for u in resumekvm-machine resumekvm-user; do echo "$u=$(systemctl show -p MainPID --value $u.service)"; done
echo "machine_freeze=$(cat /sys/fs/cgroup/machine.slice/cgroup.freeze 2>/dev/null || echo none)"
echo "user_freeze=$(cat /sys/fs/cgroup/user.slice/cgroup.freeze 2>/dev/null || echo none)"`
	beforeUnits := resumekvmExec(t, client, id, units)
	before := resumekvmExec(t, client, id, resumekvmIdentityScript)
	if cg := resumekvmField(t, before, "exec_cgroup"); !strings.Contains(cg, "bbraft-guest.service/commands") {
		t.Fatalf("an Exec runs in %q, want bbraft-guest.service/commands", cg)
	}

	due := resumekvmArmTimer(t, client, id)
	mk := resumekvmKey(t, client, id)
	resumekvmSuspend(t, client, id, mk)
	// The guest's wall clock stood still from the save on: the timer is due
	// only once Resumed steps the clock past due.
	if now := time.Now(); !now.Before(due) {
		t.Fatalf("the suspend ended at %v, after the timer's due time %v: the guest may have run it before the save", now, due)
	}
	time.Sleep(time.Until(due) + 2*time.Second)
	resumedAt := time.Now()
	vm := resumekvmStart(t, client, id, mk, nodev1.RestoredFrom_RESTORED_FROM_MEMORY)
	if vm.MemoryRefused != "" {
		t.Fatalf("resumed with refused %q", vm.MemoryRefused)
	}
	resumekvmCheckTimer(t, client, id, resumedAt)
	sent := time.Now()
	after := resumekvmExec(t, client, id, resumekvmIdentityScript)
	back := time.Now()

	for _, name := range []string{"boot_id", "hostname", "etc_hostname", "ssh_key"} {
		if b, a := resumekvmField(t, before, name), resumekvmField(t, after, name); a != b {
			t.Errorf("%s changed across the resume: %q, then %q", name, b, a)
		}
	}
	ns, err := strconv.ParseInt(resumekvmField(t, after, "now_ns"), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	if guest := time.Unix(0, ns); guest.Before(sent.Add(-time.Second)) || guest.After(back.Add(time.Second)) {
		t.Errorf("the guest clock reads %v, the host's was %v to %v", guest, sent, back)
	}
	afterUnits := resumekvmExec(t, client, id, units)
	for _, name := range []string{"resumekvm-machine", "resumekvm-user"} {
		if b, a := resumekvmField(t, beforeUnits, name), resumekvmField(t, afterUnits, name); a != b || a == "0" {
			t.Errorf("%s: main pid %q before, %q after the resume", name, b, a)
		}
	}
	for _, name := range []string{"machine_freeze", "user_freeze"} {
		if v := resumekvmField(t, afterUnits, name); v != "0" {
			t.Errorf("%s after the resume: %q, want 0 (thawed)", name, v)
		}
	}
	if out := resumekvmExec(t, client, id, "kill -0 "+pid+" && echo alive"); strings.TrimSpace(out) != "alive" {
		t.Fatalf("the detached process %s is gone after the resume", pid)
	}
	resumekvmExec(t, client, id, "sudo -n journalctl -u bbraft-guest --no-pager -o cat | grep -q 'memory resume finished'")
	// Output after the resume goes on in the same journal: more ticks, the
	// same pid line once, then the end.
	resumekvmExec(t, client, id, "touch /tmp/resumekvm-stop")
	out := resumekvmWaitOutput(t, client, id, "proc", "after-resume-end", time.Minute)
	if n := strings.Count(out, "pid="); n != 1 {
		t.Fatalf("the journal holds %d pid lines: %q", n, out)
	}
	ticks := strings.Count(out, "tick=")
	if !strings.HasPrefix(out, first) || ticks <= strings.Count(first, "tick=") {
		t.Fatalf("the journal after the resume does not continue the one before: %q, then %q", first, out)
	}
	for i := 1; i <= ticks; i++ {
		if !strings.Contains(out, "tick="+strconv.Itoa(i)+"\n") {
			t.Fatalf("tick %d missing from the journal: a gap across the resume", i)
		}
	}

	// The jailed launcher's argv for this VM's resume passes the jailer.
	meta, err := m.store.ReadVM(id)
	if err != nil {
		t.Fatal(err)
	}
	// A jailed launch always has TAP networking (JailedArgs refuses one
	// without); this VM runs on user networking, so a stand-in NIC on
	// /dev/null descriptors, as TestJailedArgvIdentityMachine uses.
	tapFile, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	defer tapFile.Close()
	vhostFile, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	defer vhostFile.Close()
	cfg := m.jailLaunchConfig(meta, &qemu.Network{
		GuestIP: netip.MustParseAddr("10.42.0.2"), PrefixLen: 16, Gateway: netip.MustParseAddr("10.42.0.1"),
		MAC: "52:54:00:aa:bb:cc", Resolvers: []netip.Addr{netip.MustParseAddr("1.1.1.1")},
		Tap: tapFile, Vhost: vhostFile,
	})
	// A jailed node injects the host's CPU facts (Config.HostCPU); this
	// in-process node has none, so the test reads this host's.
	if cfg.HostCPU == nil {
		host, err := qemu.DetectHostCPU("")
		if err != nil {
			t.Fatal(err)
		}
		cfg.HostCPU = &host
	}
	cfg.Incoming = true
	args, err := cfg.JailedArgs()
	if err != nil {
		t.Fatalf("JailedArgs for a resume: %v", err)
	}
	machine := meta.Machine
	if machine == qemu.DefaultMachine {
		machine = ""
	}
	if err := jailer.ValidateResumeArgvMachine(id, args, jailDisks(), machine); err != nil {
		t.Fatalf("the jailer refuses the resume argv: %v", err)
	}
	if err := jailer.ValidateArgvMachine(id, args, jailDisks(), machine); err == nil {
		t.Fatal("the jailer accepts the resume argv for a plain launch")
	}
}

// resumekvmTimerDelay is how far ahead resumekvmArmTimer's timer is due: past
// the suspend's end (at most the RSS wait's 30 s plus the save), so it fires
// only at the resume's clock step.
const resumekvmTimerDelay = 50 * time.Second

// resumekvmTimerScript is the unit resumekvmArmTimer's timer starts: it
// writes the guest's addresses and clock.
const resumekvmTimerScript = `#!/bin/sh
{
echo "timer_addrs=$(ip -o -4 addr show scope global | awk '{print $4}' | sort | tr '\n' ' ')"
echo "timer_ns=$(date +%s%N)"
} > /var/tmp/resumekvm-timer.out
`

// resumekvmArmTimer starts a systemd timer (OnCalendar, wall clock) in the
// guest whose unit runs resumekvmTimerScript; it returns when the timer is
// due.
func resumekvmArmTimer(t *testing.T, client nodev1.NodeClient, id string) time.Time {
	t.Helper()
	due := time.Now().Add(resumekvmTimerDelay).Truncate(time.Second)
	resumekvmExec(t, client, id, `set -e
sudo -n tee /usr/local/bin/resumekvm-timer >/dev/null <<'RESUMEKVM_TIMER'
`+resumekvmTimerScript+`RESUMEKVM_TIMER
sudo -n chmod 755 /usr/local/bin/resumekvm-timer
sudo -n rm -f /var/tmp/resumekvm-timer.out
sudo -n systemd-run --quiet --unit=resumekvm-timer --timer-property=AccuracySec=1s \
	--on-calendar="$(date -u -d @`+strconv.FormatInt(due.Unix(), 10)+` '+%Y-%m-%d %H:%M:%S') UTC" /usr/local/bin/resumekvm-timer`)
	return due
}

// resumekvmCheckTimer waits for the timer's unit to have run and requires
// that it ran after the resume and saw the addresses the guest holds now: a
// unit the clock step starts stays frozen until the network moved.
func resumekvmCheckTimer(t *testing.T, client nodev1.NodeClient, id string, resumedAt time.Time) {
	t.Helper()
	out := resumekvmExec(t, client, id, `for i in $(seq 150); do [ -s /var/tmp/resumekvm-timer.out ] && break; sleep 0.2; done
cat /var/tmp/resumekvm-timer.out
echo "now_addrs=$(ip -o -4 addr show scope global | awk '{print $4}' | sort | tr '\n' ' ')"`)
	ns, err := strconv.ParseInt(resumekvmField(t, out, "timer_ns"), 10, 64)
	if err != nil {
		t.Fatalf("timer_ns: %v (%q)", err, out)
	}
	if ran := time.Unix(0, ns); ran.Before(resumedAt.Add(-time.Second)) {
		t.Errorf("the timer's unit ran at %v, before the resume began at %v", ran, resumedAt)
	}
	if got, want := resumekvmField(t, out, "timer_addrs"), resumekvmField(t, out, "now_addrs"); got != want || want == "" {
		t.Errorf("the timer's unit saw addresses %q, the guest holds %q after the resume", got, want)
	}
}

// TestKVMMemoryBitmap (M0 question 1 again): across 10 save/load rounds,
// files written before each suspend and after each resume are all there,
// the dirty bitmap is healthy after every load without a full scan, the
// offline generation after the last round (incremental, from the bitmap)
// equals a full read of the disk and e2fsck finds it clean. Control: a write
// hidden from the bitmap makes the same comparison differ.
func TestKVMMemoryBitmap(t *testing.T) {
	imageDir := requireKVM(t)
	for _, tool := range []string{"qemu-img", "qemu-io", "e2fsck", "debugfs"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Fatalf("TestKVMMemoryBitmap needs %s on PATH", tool)
		}
	}
	store := &snapvmKVMStore{Store: memstore.New()}
	m, client := resumekvmManager(t, imageDir, func(cfg *Config) { cfg.Store = store })
	k := &snapvmKVM{m: m, store: store, client: client}
	id := k.create(t)
	chain := uuid.NewV7().String()
	k.snapshot(t, id, chain, 0, nil)
	shas := map[string]string{}
	const rounds = 10
	for round := range rounds {
		shas[fmt.Sprintf("r%d", round)] = k.writeFile(t, id, fmt.Sprintf("r%d", round), 4)
		mk := resumekvmKey(t, client, id)
		resumekvmSuspend(t, client, id, mk)
		resumekvmStart(t, client, id, mk, nodev1.RestoredFrom_RESTORED_FROM_MEMORY)
		bitmapKVMHealthy(t, fmt.Sprintf("round %d after the load", round), bitmapKVMRead(t, m, id))
		if bitmapKVMFullScan(t, m, id) {
			t.Fatalf("round %d: the load forced a full scan; the generation would not prove the bitmap", round)
		}
		shas[fmt.Sprintf("s%d", round)] = k.writeFile(t, id, fmt.Sprintf("s%d", round), 4)
		if round%3 == 2 {
			g := k.snapshot(t, id, chain, uint32(round+1), nil)
			t.Logf("round %d: generation of %d chunks, %d uploaded", round, g.GetChunks(), g.GetChunksUploaded())
		}
	}
	for name, want := range shas {
		if got := strings.Fields(k.exec(t, id, "sha256sum /home/user/"+name))[0]; got != want {
			t.Fatalf("%s in the guest: sha %s, want %s", name, got, want)
		}
	}
	bitmapKVMStop(t, m, id)
	full := filepath.Join(t.TempDir(), "full.raw")
	convert := func() {
		t.Helper()
		if out, err := exec.CommandContext(t.Context(), "qemu-img", "convert", "-f", "qcow2", "-O", "raw", m.store.DiskPath(id), full).CombinedOutput(); err != nil {
			t.Fatalf("qemu-img convert: %v: %s", err, out)
		}
	}
	convert()
	g := k.snapshot(t, id, chain, rounds+1, nil)
	raw := k.assemble(t, g.GetManifestKey())
	if !resumekvmSameFile(t, raw, full) {
		t.Fatal("the incremental generation after 10 loads differs from a full read of the disk")
	}
	for name, want := range shas {
		if got := snapvmKVMSHA(snapvmKVMReadFile(t, raw, "/home/user/"+name)); got != want {
			t.Fatalf("%s in the generation: sha %s, want %s", name, got, want)
		}
	}
	if out, err := exec.CommandContext(t.Context(), "e2fsck", "-fn", raw).CombinedOutput(); err != nil {
		t.Fatalf("e2fsck of the generation: %v\n%s", err, out)
	}

	// Control: the same comparison sees a write the bitmap does not.
	disk := m.store.DiskPath(id)
	for _, args := range [][]string{
		{"qemu-img", "bitmap", "--disable", "-f", "qcow2", disk, qemu.DirtyBitmap},
		{"qemu-io", "-f", "qcow2", "-c", "write -P 0x5a 64M 64k", disk},
		{"qemu-img", "bitmap", "--enable", "-f", "qcow2", disk, qemu.DirtyBitmap},
	} {
		if out, err := exec.CommandContext(t.Context(), args[0], args[1:]...).CombinedOutput(); err != nil {
			t.Fatalf("%q: %v: %s", args, err, out)
		}
	}
	if err := m.store.ClearFullScanNext(id); err != nil {
		t.Fatal(err)
	}
	convert()
	g = k.snapshot(t, id, chain, rounds+2, nil)
	if resumekvmSameFile(t, k.assemble(t, g.GetManifestKey()), full) {
		t.Fatal("control: a write hidden from the bitmap left the generation equal to a full read; the comparison proves nothing")
	}
}

// resumekvmSameFile compares two files by sha256.
func resumekvmSameFile(t *testing.T, a, b string) bool {
	t.Helper()
	sum := func(p string) string {
		f, err := os.Open(p)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		h := sha256.New()
		if _, err := io.Copy(h, f); err != nil {
			t.Fatal(err)
		}
		return hex.EncodeToString(h.Sum(nil))
	}
	return sum(a) == sum(b)
}

// TestKVMMemoryNestedKVM: a guest process holding /dev/kvm makes SuspendVM
// keep no memory, refused "nested_kvm", and stop the VM plainly; the next
// StartVM boots the disk.
func TestKVMMemoryNestedKVM(t *testing.T) {
	imageDir := requireKVM(t)
	m, client := resumekvmManager(t, imageDir, nil)
	id := resumekvmCreate(t, client)
	if out := resumekvmExec(t, client, id, "test -c /dev/kvm && echo yes || echo no"); strings.TrimSpace(out) != "yes" {
		t.Fatal("the guest has no /dev/kvm: this test needs nested KVM (and a CPU model with vmx or svm)")
	}
	resumekvmExec(t, client, id, "sudo -n chmod 0666 /dev/kvm")
	resumekvmStartProcess(t, client, id, 1, "kvm", `exec 3<>/dev/kvm && echo holding && exec sleep 3600`)
	resumekvmWaitOutput(t, client, id, "kvm", "holding", time.Minute)

	mk := resumekvmKey(t, client, id)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	vm, err := client.SuspendVM(ctx, &nodev1.SuspendVMRequest{SandboxId: id, Memory: mk})
	if err != nil {
		t.Fatalf("SuspendVM: %v", err)
	}
	if vm.State != nodev1.VMState_VM_STATE_STOPPED || vm.Memory != nil || vm.MemoryRefused != refusedNestedKVM {
		t.Fatalf("SuspendVM with /dev/kvm held: %s memory %v refused %q, want STOPPED without memory, nested_kvm", vm.State, vm.Memory, vm.MemoryRefused)
	}
	if files, _ := filepath.Glob(filepath.Join(m.store.VMDir(id), "memory", "*"+storage.MemoryFileExt)); len(files) != 0 {
		t.Fatalf("memory files after a refused suspend: %q", files)
	}
	resumekvmStart(t, client, id, mk, nodev1.RestoredFrom_RESTORED_FROM_DISK)
}

// TestKVMMemoryConformance runs nodetest's Phase5/Memory group (all but
// KeyReplaced: no ReplaceMemoryKey) against the unjailed in-process node,
// with BreakMemory driving MemoryFaults.
func TestKVMMemoryConformance(t *testing.T) {
	imageDir := requireKVM(t)
	faults := &memTestFaults{}
	_, client := resumekvmManager(t, imageDir, func(cfg *Config) { cfg.memoryFaults = faults })
	nodetest.Run(t, client, nodetest.Options{
		Resources:   &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 10},
		BootTimeout: 3 * time.Minute,
		Phase5:      nodetest.Phase5{Memory: true},
		BreakMemory: func(_ context.Context, _ *testing.T, id, step, refused string) error {
			faults.set(id, MemoryStep(step), refused)
			return nil
		},
	})
}

// TestKVMMemoryTap runs on real TAP networking (TAP/SSH acceptance
// variables, root; the node runs nonroot in its own namespace): the network
// identity of a resume, then nodetest's Phase5/Memory group with
// BreakMemory through files (resumekvmFileFaults).
//
// Network identity: VM A suspends; VM B, created then, takes A's address
// (the lowest free) so A resumes with a new address and MAC (derived from the
// address). After the resume A's NIC holds the new address and MAC and no
// old one, the default route goes via B's gateway, resolvectl shows B's
// resolvers, 10-bbraft-static.network names the new address and the address
// survives a restart of systemd-networkd; a TCP connection on the old address
// ended at once (ss -K) while a loopback connection and a 0.0.0.0 listener
// live; and with systemd-udevd frozen the resume's networkctl reconfigure
// finished (the agent logged the finished resume).
func TestKVMMemoryTap(t *testing.T) {
	imageDir, imageID := kvmNetRequireAcceptance(t)
	tp := kvmNetNewTopology(t, "m")
	tp.createNamespaces(t, true)
	cfg := tp.nodeConfig(imageDir, imageID, false)
	cfg.MemorySnapshotsMax = 64 << 30
	cfg.MemoryFaultDir = kvmNetMkdirTemp(t, tp.dataDir, "faults-", tp.uid, tp.gid)
	tp.startNodeHelper(t, cfg)
	// The node logs why a step failed (a resume that fell back, a refusal) to
	// its own file, which the round does not keep: a failed test prints its
	// WARN and ERROR lines.
	t.Cleanup(func() {
		if !t.Failed() || tp.helper == nil {
			return
		}
		raw, err := os.ReadFile(tp.helper.logPath)
		if err != nil {
			t.Logf("the node's log: %v", err)
			return
		}
		var lines []string
		for line := range strings.Lines(string(raw)) {
			if strings.Contains(line, "level=WARN") || strings.Contains(line, "level=ERROR") {
				lines = append(lines, line)
			}
		}
		t.Logf("the node's WARN and ERROR lines:\n%s", strings.Join(lines, ""))
	})
	client := tp.dialDirect(t, cfg.DirectSocket)
	tp.client = client
	// The node logs why its memory snapshots are off (initMemory); without
	// them nothing below can run, so stop here with the node's own lines.
	if info, err := client.Info(t.Context(), &nodev1.InfoRequest{}); err != nil || !info.MemorySnapshots {
		var lines []string
		for line := range strings.Lines(tp.helperTail()) {
			if strings.Contains(line, "memory") {
				lines = append(lines, line)
			}
		}
		t.Fatalf("Info: memory_snapshots %v, %v; the node's memory log lines:\n%s", info.GetMemorySnapshots(), err, strings.Join(lines, ""))
	}

	t.Run("Identity", func(t *testing.T) { resumekvmTapIdentity(t, tp, client) })
	t.Run("Conformance", func(t *testing.T) {
		nodetest.Run(t, client, nodetest.Options{
			Resources:   &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 10},
			BootTimeout: 3 * time.Minute,
			Phase5:      nodetest.Phase5{Memory: true},
			BreakMemory: func(_ context.Context, t *testing.T, id, step, refused string) error {
				return os.WriteFile(filepath.Join(cfg.MemoryFaultDir, id+"."+step), []byte(refused), 0o644)
			},
		})
	})
	tp.assertNoSandboxResources(t, cfg.StateDir)
}

// resumekvmNetScript prints the guest's network, one name=value a line.
const resumekvmNetScript = `dev=$(ip -o route show default | awk '{print $5; exit}')
echo "dev=$dev"
echo "addrs=$(ip -o -4 addr show dev "$dev" scope global | awk '{print $4}' | sort | tr '\n' ' ')"
echo "mac=$(cat /sys/class/net/$dev/address)"
echo "gateway=$(ip -o route show default | awk '{print $3; exit}')"
echo "resolvers=$(resolvectl dns "$dev" | cut -d: -f2- | xargs)"
echo "static=$(grep -h '^Address=' /run/systemd/network/10-bbraft-static.network 2>/dev/null | tr '\n' ' ')"`

func resumekvmTapIdentity(t *testing.T, tp *kvmNetTopology, client nodev1.NodeClient) {
	a := resumekvmCreate(t, client)
	tp.track(a)
	before := resumekvmExec(t, client, a, resumekvmNetScript)
	oldAddr, _, _ := strings.Cut(strings.TrimSpace(resumekvmField(t, before, "addrs")), "/")
	// The sockets: a 0.0.0.0 listener, a loopback connection, and a
	// connection on the old address (to the listener, through the address),
	// each writing a line a second; a done file when one ends.
	resumekvmStartProcess(t, client, a, 1, "socks", `set -u
mkdir -p /tmp/rk && cd /tmp/rk
socat TCP-LISTEN:7102,reuseaddr,fork EXEC:cat &
socat TCP-LISTEN:7101,bind=127.0.0.1,reuseaddr,fork EXEC:cat &
sleep 1
(while sleep 1; do echo tick; done | socat - TCP:`+oldAddr+`:7102 > old.out 2>&1; echo "$?" > old.done) &
(while sleep 1; do echo tick; done | socat - TCP:127.0.0.1:7101 > lo.out 2>&1; echo "$?" > lo.done) &
echo started
wait`)
	resumekvmWaitOutput(t, client, a, "socks", "started", time.Minute)
	resumekvmExec(t, client, a, "for i in $(seq 50); do [ -s /tmp/rk/old.out ] && [ -s /tmp/rk/lo.out ] && exit 0; sleep 0.2; done; exit 1")

	mk := resumekvmKey(t, client, a)
	resumekvmSuspend(t, client, a, mk)
	b := resumekvmCreate(t, client)
	tp.track(b)
	other := resumekvmExec(t, client, b, resumekvmNetScript)
	if bAddr, _, _ := strings.Cut(strings.TrimSpace(resumekvmField(t, other, "addrs")), "/"); bAddr != oldAddr {
		t.Fatalf("B got %s, not A's old %s: the node did not free A's address at the suspend, so the resume can't be shown to move", bAddr, oldAddr)
	}
	resumed := time.Now()
	resumekvmTapStart(t, tp, client, a, mk)
	after := resumekvmExec(t, client, a, resumekvmNetScript+`
sleep 2
echo "old_done=$(cat /tmp/rk/old.done 2>/dev/null || echo running)"
echo "lo_done=$(cat /tmp/rk/lo.done 2>/dev/null || echo running)"
n=$(wc -l < /tmp/rk/lo.out); sleep 3; echo "lo_grew=$(( $(wc -l < /tmp/rk/lo.out) > n ))"
echo "listener=$(echo ping | timeout 5 socat - TCP:127.0.0.1:7102 2>&1)"`)
	t.Logf("before %q\nafter %q\nB %q", before, after, other)
	newAddrs := strings.TrimSpace(resumekvmField(t, after, "addrs"))
	newAddr, _, _ := strings.Cut(newAddrs, "/")
	switch {
	case strings.Contains(newAddrs, " "):
		t.Errorf("A holds several addresses after the resume: %q", newAddrs)
	case newAddr == oldAddr:
		t.Errorf("A kept its old address %s (B holds it)", oldAddr)
	}
	if m := resumekvmField(t, after, "mac"); m == resumekvmField(t, before, "mac") || m == resumekvmField(t, other, "mac") {
		t.Errorf("A's MAC after the resume is %s (before %s, B's %s)", m, resumekvmField(t, before, "mac"), resumekvmField(t, other, "mac"))
	}
	for _, name := range []string{"gateway", "resolvers"} {
		if got, want := resumekvmField(t, after, name), resumekvmField(t, other, name); got != want || got == "" {
			t.Errorf("%s after the resume %q, a fresh boot's %q", name, got, want)
		}
	}
	if s := resumekvmField(t, after, "static"); !strings.Contains(s, newAddrs) || strings.Contains(s, oldAddr+"/") {
		t.Errorf("10-bbraft-static.network names %q, want %s only", s, newAddrs)
	}
	if v := resumekvmField(t, after, "old_done"); v == "running" {
		t.Errorf("the connection on the old address still runs %v after the resume", time.Since(resumed))
	}
	if v := resumekvmField(t, after, "lo_done"); v != "running" {
		t.Errorf("the loopback connection ended (%s)", v)
	}
	if v := resumekvmField(t, after, "lo_grew"); v != "1" {
		t.Error("the loopback connection no longer moves data")
	}
	if v := resumekvmField(t, after, "listener"); v != "ping" {
		t.Errorf("the 0.0.0.0 listener answered %q", v)
	}
	resumekvmExec(t, client, a, "sudo -n journalctl -u bbraft-guest --no-pager -o cat | grep -q 'memory resume finished'")
	resumekvmExec(t, client, a, "sudo -n systemctl restart systemd-networkd && sleep 3")
	if again := strings.TrimSpace(resumekvmField(t, resumekvmExec(t, client, a, resumekvmNetScript), "addrs")); again != newAddrs {
		t.Errorf("after a restart of systemd-networkd A holds %q, want %q", again, newAddrs)
	}
}

// resumekvmTapStart is resumekvmStart for the contained tap node: a resume
// that is not from memory fails with the node's resume, WARN and ERROR log
// lines, since the node logs why (the guest's Resumed error, a dial or a
// ping that failed) to a file the round does not keep.
func resumekvmTapStart(t *testing.T, tp *kvmNetTopology, client nodev1.NodeClient, id string, mk *nodev1.MemoryKey) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	start := time.Now()
	vm, err := client.StartVM(ctx, &nodev1.StartVMRequest{SandboxId: id, Memory: mk})
	if err == nil && vm.State == nodev1.VMState_VM_STATE_READY && vm.RestoredFrom == nodev1.RestoredFrom_RESTORED_FROM_MEMORY {
		t.Logf("StartVM from memory in %v", time.Since(start).Round(time.Millisecond))
		return
	}
	var lines []string
	for line := range strings.Lines(tp.helperTail()) {
		if strings.Contains(line, "resume") || strings.Contains(line, "level=WARN") || strings.Contains(line, "level=ERROR") {
			lines = append(lines, line)
		}
	}
	t.Fatalf("StartVM: %v, %s from %s (refused %q, error %q), want READY from memory; the node's lines:\n%s",
		err, vm.GetState(), vm.GetRestoredFrom(), vm.GetMemoryRefused(), vm.GetError(), strings.Join(lines, ""))
}

// resumekvmNodeEnv carries a resumekvmNodeConfig to TestKVMMemoryNodeHelper.
const resumekvmNodeEnv = "BBRAFT_TEST_MEMKVM_NODE"

// resumekvmNodeConfig is the JSON a re-executed node helper gets.
type resumekvmNodeConfig struct {
	DataDir  string `json:"dataDir"`
	ImageDir string `json:"imageDir"`
	Socket   string `json:"socket"`
	Ready    string `json:"ready"`
	// KillAt SIGKILLs the helper where a suspend or a memory resume reaches
	// it: a memoryPoint name (memory_probe.go); "first-byte", right after the
	// first byte of a load reached QEMU; or the older names "prepared" (the
	// guest prepared and the journals marked: suspend-journals) and "loaded"
	// (resume-loaded). "" never.
	KillAt string `json:"killAt,omitzero"`
	// ArmFile, when set, names a file whose content (trimmed) is the kill
	// point, read at each point instead of KillAt: the crash sweep arms one
	// running node for its next point. A missing or empty file is "".
	ArmFile string `json:"armFile,omitzero"`
	// StoreDir, when set, is the node's object store: a directory that
	// outlives the helper (crashDirStore).
	StoreDir string `json:"storeDir,omitzero"`
}

// resumekvmKillAliases are KillAt's older names for probe points.
var resumekvmKillAliases = map[string]memoryPoint{
	"prepared": pointSuspendJournals,
	"loaded":   pointResumeLoaded,
}

// killPoint is the point the helper dies at now.
func (cfg resumekvmNodeConfig) killPoint() string {
	at := cfg.KillAt
	if cfg.ArmFile != "" {
		b, err := os.ReadFile(cfg.ArmFile)
		if err != nil {
			return ""
		}
		at = strings.TrimSpace(string(b))
	}
	if p, ok := resumekvmKillAliases[at]; ok {
		return string(p)
	}
	return at
}

// TestKVMMemoryNodeHelper is a node the kill tests start, kill and start
// again; it runs only when re-executed by them. QEMU outlives it (its own
// process group, no parent-death signal), as it outlives bbraft-node.
func TestKVMMemoryNodeHelper(t *testing.T) {
	raw := os.Getenv(resumekvmNodeEnv)
	if raw == "" {
		t.Skip("re-executed node helper; only run by the memory kill tests")
	}
	var cfg resumekvmNodeConfig
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		t.Fatalf("decode helper config: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_, _ = io.Copy(io.Discard, os.Stdin)
		cancel()
	}()
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	var once sync.Once
	die := func(at string) {
		once.Do(func() {
			log.Info("memkvm helper: SIGKILL", "at", at)
			_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
			select {} // the signal ends the process
		})
	}
	run := func(ctx context.Context, spec memhelper.Spec) (memhelper.Result, error) {
		if spec.Mode != memhelper.ModeLoad || cfg.killPoint() != "first-byte" {
			return memhelper.Run(ctx, spec)
		}
		r, w, err := os.Pipe()
		if err != nil {
			return memhelper.Result{}, err
		}
		toQEMU := spec.Sink
		spec.Sink = w
		go func() {
			var b [1]byte
			if _, err := io.ReadFull(r, b[:]); err == nil {
				if _, err := toQEMU.Write(b[:]); err == nil {
					die("first-byte")
				}
			}
		}()
		return memhelper.Run(ctx, spec)
	}
	probe := func(id string, p memoryPoint) {
		if cfg.killPoint() == string(p) {
			die(string(p))
		}
	}
	var store objstore.Store
	if cfg.StoreDir != "" {
		var err error
		if store, err = newCrashDirStore(cfg.StoreDir); err != nil {
			t.Fatalf("object store: %v", err)
		}
	}
	cpuModel, allowHostCPU := kvmCPUOverride()
	mgr, err := New(ctx, Config{
		NodeID:              "kvm-memory",
		DataDir:             cfg.DataDir,
		ImageDir:            cfg.ImageDir,
		CPUModel:            cpuModel,
		AllowHostCPU:        allowHostCPU,
		Capacity:            &nodev1.Resources{Vcpus: 16, MemoryMib: 32 << 10, DiskGib: 200},
		BootTimeout:         2 * time.Minute,
		AllowUserNetworking: true,
		MemorySnapshotsMax:  64 << 30,
		Log:                 log,
		Store:               store,
		memoryRun:           run,
		memoryProbe:         probe,
		memoryMutations:     resumekvmMutation(t),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() {
		sctx, scancel := context.WithTimeout(context.Background(), time.Minute)
		defer scancel()
		if err := mgr.Shutdown(sctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	}()
	srv := grpc.NewServer(nodelink.ServerOptions()...)
	mgr.Register(srv)
	lis, err := net.Listen("unix", cfg.Socket)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()
	if err := os.WriteFile(cfg.Ready, []byte("ready"), 0o600); err != nil {
		t.Fatal(err)
	}
	<-ctx.Done()
}

// resumekvmNode is a running node helper.
type resumekvmNode struct {
	cmd    *exec.Cmd
	stdin  io.Closer
	conn   *grpc.ClientConn
	client nodev1.NodeClient
	exited chan struct{}
	log    string
}

// resumekvmStartNode starts a node helper on dataDir and dials it.
func resumekvmStartNode(t *testing.T, imageDir, dataDir, killAt string) *resumekvmNode {
	t.Helper()
	return resumekvmStartNodeWith(t, resumekvmNodeConfig{DataDir: dataDir, ImageDir: imageDir, KillAt: killAt})
}

// resumekvmStartNodeWith starts a node helper with cfg (its Socket and Ready
// are chosen here) and dials it.
func resumekvmStartNodeWith(t *testing.T, cfg resumekvmNodeConfig) *resumekvmNode {
	t.Helper()
	sockDir, err := os.MkdirTemp("", "memkvm")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	cfg.Socket, cfg.Ready = filepath.Join(sockDir, "node.sock"), filepath.Join(sockDir, "ready")
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	logPath := filepath.Join(t.TempDir(), "node.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()
	cmd := exec.Command(exe, "-test.run=^TestKVMMemoryNodeHelper$", "-test.v", "-test.timeout=0")
	cmd.Env = append(os.Environ(), resumekvmNodeEnv+"="+string(raw))
	cmd.Stdout, cmd.Stderr = logFile, logFile
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start the node helper: %v", err)
	}
	n := &resumekvmNode{cmd: cmd, stdin: stdin, exited: make(chan struct{}), log: logPath}
	go func() {
		_ = cmd.Wait() // a killed helper's status is the test's to read from its log
		close(n.exited)
	}()
	t.Cleanup(func() { n.stop(t) })
	deadline := time.Now().Add(2 * time.Minute)
	for {
		if _, err := os.Stat(cfg.Ready); err == nil {
			break
		}
		select {
		case <-n.exited:
			t.Fatalf("the node helper exited before it was ready:\n%s", n.tail())
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("the node helper is not ready after 2m:\n%s", n.tail())
		}
		time.Sleep(100 * time.Millisecond)
	}
	// The helper logs its mutation (resumekvmMutation) into its own log, not
	// the test's output: require it there, so a run that asks for a mutation
	// cannot pass unmutated. Ready is written after New, so the line is in
	// (-test.v prints t.Log at once).
	if os.Getenv(resumekvmMutationEnv) != "" && !resumekvmLogHasMutation(n.log) {
		t.Fatalf("%s=%q but the node helper did not apply it (no MUTATION: line in its log):\n%s",
			resumekvmMutationEnv, os.Getenv(resumekvmMutationEnv), n.tail())
	}
	n.conn, err = grpc.NewClient("passthrough:///node",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", cfg.Socket)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(nodelink.MaxResponseBytes)),
	)
	if err != nil {
		t.Fatal(err)
	}
	n.client = nodev1.NewNodeClient(n.conn)
	return n
}

// resumekvmLogHasMutation reports whether the helper log at path holds a
// MUTATION: line.
func resumekvmLogHasMutation(path string) bool {
	b, err := os.ReadFile(path)
	return err == nil && strings.Contains(string(b), "MUTATION: ")
}

// resumekvmAnnounceMutation logs, once in the test's own output, the
// mutation resumekvmMutationEnv asks for (the round requires the line; the
// helpers' copies go to their own logs). It fails on an unknown value.
func resumekvmAnnounceMutation(t *testing.T) {
	t.Helper()
	resumekvmMutation(t)
}

// tail is the end of the helper's log.
func (n *resumekvmNode) tail() string {
	b, _ := os.ReadFile(n.log)
	if len(b) > 8<<10 {
		b = b[len(b)-8<<10:]
	}
	return string(b)
}

// waitKilled waits for the helper to die at its kill point.
func (n *resumekvmNode) waitKilled(t *testing.T) {
	t.Helper()
	select {
	case <-n.exited:
	case <-time.After(5 * time.Minute):
		t.Fatalf("the node helper did not die at its kill point:\n%s", n.tail())
	}
	if !strings.Contains(n.tail(), "memkvm helper: SIGKILL") {
		t.Fatalf("the node helper exited without reaching its kill point:\n%s", n.tail())
	}
	_ = n.conn.Close()
}

// stop ends a live helper (stdin EOF) and waits for it.
func (n *resumekvmNode) stop(t *testing.T) {
	_ = n.stdin.Close()
	if n.conn != nil {
		_ = n.conn.Close()
	}
	select {
	case <-n.exited:
	case <-time.After(2 * time.Minute):
		_ = n.cmd.Process.Kill()
		<-n.exited
		t.Errorf("the node helper did not stop on stdin EOF")
	}
}

// resumekvmKill runs the common part of a kill test: a VM on a helper that
// dies at killAt during its memory resume. It returns the data dir, the VM,
// its key, and QEMU's pid as vm.json recorded it at the kill.
func resumekvmKill(t *testing.T, imageDir, killAt string) (dataDir, id string, mk *nodev1.MemoryKey, qemuPID int) {
	t.Helper()
	dataDir = t.TempDir()
	kvmReapAtEnd(t, dataDir) // QEMUs outlive the node helpers by design
	n := resumekvmStartNode(t, imageDir, dataDir, killAt)
	id = ids.Sandbox()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	if _, err := n.client.CreateVM(ctx, &nodev1.CreateVMRequest{
		SandboxId: id, Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 10},
	}); err != nil {
		t.Fatalf("CreateVM: %v", err)
	}
	mk = resumekvmKey(t, n.client, id)
	resumekvmSuspend(t, n.client, id, mk)
	if _, err := n.client.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: id, Memory: mk}); err == nil {
		t.Fatalf("StartVM returned although the node died at %s:\n%s", killAt, n.tail())
	}
	n.waitKilled(t)
	var meta storage.VMMeta
	if raw, err := os.ReadFile(filepath.Join(dataDir, "vms", id, "vm.json")); err != nil {
		t.Fatal(err)
	} else if err := json.Unmarshal(raw, &meta); err != nil {
		t.Fatalf("vm.json: %v", err)
	}
	if meta.QEMU != nil {
		qemuPID = meta.QEMU.PID
	}
	if meta.Loading == nil {
		t.Fatalf("vm.json has no loading mark at the kill: %+v", meta)
	}
	if qemuPID == 0 || syscall.Kill(qemuPID, 0) != nil {
		t.Fatalf("no QEMU alive after the node died at %s (pid %d): the kill test proves nothing", killAt, qemuPID)
	}
	return dataDir, id, mk, qemuPID
}

// resumekvmMemoryFiles lists the snapshot files of id under dataDir.
func resumekvmMemoryFiles(t *testing.T, dataDir, id string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dataDir, "vms", id, "memory", "*"+storage.MemoryFileExt))
	if err != nil {
		t.Fatal(err)
	}
	return files
}

// resumekvmAfterRestart starts a node again on dataDir and requires the
// restart rule's outcome for id: QEMU qemuPID gone, STOPPED without memory,
// "interrupted"; then a StartVM with mk boots the disk ("missing": the
// snapshot was single use).
func resumekvmAfterRestart(t *testing.T, imageDir, dataDir, id string, mk *nodev1.MemoryKey, qemuPID int) {
	t.Helper()
	n := resumekvmStartNode(t, imageDir, dataDir, "")
	deadline := time.Now().Add(time.Minute)
	for syscall.Kill(qemuPID, 0) == nil {
		if time.Now().After(deadline) {
			t.Fatalf("the restarted node left the loading QEMU %d running", qemuPID)
		}
		time.Sleep(200 * time.Millisecond)
	}
	vm, err := n.client.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id})
	if err != nil {
		t.Fatal(err)
	}
	if vm.State != nodev1.VMState_VM_STATE_STOPPED || vm.Memory != nil || vm.MemoryRefused != refusedInterrupted {
		t.Fatalf("after the restart: %s memory %v refused %q (%s), want STOPPED, no memory, interrupted", vm.State, vm.Memory, vm.MemoryRefused, vm.Error)
	}
	if files := resumekvmMemoryFiles(t, dataDir, id); len(files) != 0 {
		t.Fatalf("memory files after the restart: %q", files)
	}
	again := resumekvmStart(t, n.client, id, mk, nodev1.RestoredFrom_RESTORED_FROM_DISK)
	if again.MemoryRefused != refusedMissing {
		t.Fatalf("a second resume of the snapshot refused %q, want missing", again.MemoryRefused)
	}
	resumekvmExec(t, n.client, id, "true")
	dctx, dcancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer dcancel()
	if _, err := n.client.DeleteVM(dctx, &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
		t.Errorf("DeleteVM: %v", err)
	}
}

// TestKVMMemoryUnlinkBeforeLoad (D1): the node dies right after the first
// byte of the snapshot reached QEMU. The file is already gone then, so no
// restart can load it twice: the restarted node finds no file, and the next
// StartVM boots the disk. Re-run with unlink-before-load removed, the file is
// still there at the kill and the test fails.
func TestKVMMemoryUnlinkBeforeLoad(t *testing.T) {
	imageDir := requireKVM(t)
	resumekvmAnnounceMutation(t)
	dataDir, id, mk, qemuPID := resumekvmKill(t, imageDir, "first-byte")
	if files := resumekvmMemoryFiles(t, dataDir, id); len(files) != 0 {
		t.Fatalf("the snapshot file is still there after its first byte was loaded: %q", files)
	}
	resumekvmAfterRestart(t, imageDir, dataDir, id, mk, qemuPID)
}

// TestKVMMemoryRestartRule (D1): Loaded: the node dies after the load,
// before cont. The restarted node kills the paused QEMU instead of adopting
// it, leaves the VM STOPPED without memory, "interrupted", and the next
// StartVM boots the disk. Re-run with the restart rule removed, the node
// adopts and continues that QEMU and the subtest fails.
//
// PreparedBeforeSave: the node dies during a suspend after the guest's
// PrepareSuspend (its cgroups frozen, the detached command's journal marked
// suspended) and before the save. The saving mark is in vm.json already, so
// the restarted node kills that QEMU instead of adopting a READY VM with a
// frozen guest: STOPPED without memory, "save_failed", the journal ended,
// and the next StartVM boots the disk.
func TestKVMMemoryRestartRule(t *testing.T) {
	imageDir := requireKVM(t)
	resumekvmAnnounceMutation(t)
	t.Run("Loaded", func(t *testing.T) {
		dataDir, id, mk, qemuPID := resumekvmKill(t, imageDir, "loaded")
		resumekvmAfterRestart(t, imageDir, dataDir, id, mk, qemuPID)
	})
	t.Run("PreparedBeforeSave", func(t *testing.T) { resumekvmKillPrepared(t, imageDir) })
}

// resumekvmKillPrepared is TestKVMMemoryRestartRule/PreparedBeforeSave.
func resumekvmKillPrepared(t *testing.T, imageDir string) {
	dataDir := t.TempDir()
	kvmReapAtEnd(t, dataDir) // QEMUs outlive the node helpers by design
	n := resumekvmStartNode(t, imageDir, dataDir, "prepared")
	id := ids.Sandbox()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	if _, err := n.client.CreateVM(ctx, &nodev1.CreateVMRequest{
		SandboxId: id, Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 10},
	}); err != nil {
		t.Fatalf("CreateVM: %v", err)
	}
	resumekvmStartProcess(t, n.client, id, 1, "proc", `i=0; while :; do i=$((i+1)); echo "tick=$i"; sleep 0.2; done`)
	resumekvmWaitOutput(t, n.client, id, "proc", "tick=3", time.Minute)
	mk := resumekvmKey(t, n.client, id)
	if _, err := n.client.SuspendVM(ctx, &nodev1.SuspendVMRequest{SandboxId: id, Memory: mk}); err == nil {
		t.Fatalf("SuspendVM returned although the node died after the preparation:\n%s", n.tail())
	}
	n.waitKilled(t)
	var meta storage.VMMeta
	if raw, err := os.ReadFile(filepath.Join(dataDir, "vms", id, "vm.json")); err != nil {
		t.Fatal(err)
	} else if err := json.Unmarshal(raw, &meta); err != nil {
		t.Fatalf("vm.json: %v", err)
	}
	if meta.Saving == nil || meta.Saving.MemoryID != mk.MemoryId {
		t.Fatalf("vm.json has saving mark %+v at the kill, want %s", meta.Saving, mk.MemoryId)
	}
	qemuPID := 0
	if meta.QEMU != nil {
		qemuPID = meta.QEMU.PID
	}
	if qemuPID == 0 || syscall.Kill(qemuPID, 0) != nil {
		t.Fatalf("no QEMU alive after the node died (pid %d): the kill test proves nothing", qemuPID)
	}

	n2 := resumekvmStartNode(t, imageDir, dataDir, "")
	deadline := time.Now().Add(time.Minute)
	for syscall.Kill(qemuPID, 0) == nil {
		if time.Now().After(deadline) {
			t.Fatalf("the restarted node left the prepared QEMU %d running", qemuPID)
		}
		time.Sleep(200 * time.Millisecond)
	}
	vm, err := n2.client.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id})
	if err != nil {
		t.Fatal(err)
	}
	if vm.State != nodev1.VMState_VM_STATE_STOPPED || vm.Memory != nil || vm.MemoryRefused != refusedSaveFailed {
		t.Fatalf("after the restart: %s memory %v refused %q (%s), want STOPPED, no memory, save_failed", vm.State, vm.Memory, vm.MemoryRefused, vm.Error)
	}
	if files := resumekvmMemoryFiles(t, dataDir, id); len(files) != 0 {
		t.Fatalf("memory files after the restart: %q", files)
	}
	if out, done := resumekvmOutput(t, n2.client, id, "proc"); !done || !strings.Contains(out, "tick=3") {
		t.Fatalf("the suspended journal after the restart: done %v, output %q; want ended, its output kept", done, out)
	}
	again := resumekvmStart(t, n2.client, id, mk, nodev1.RestoredFrom_RESTORED_FROM_DISK)
	if again.MemoryRefused != refusedMissing {
		t.Fatalf("a resume after the cut suspend refused %q, want missing", again.MemoryRefused)
	}
	resumekvmExec(t, n2.client, id, "true")
	dctx, dcancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer dcancel()
	if _, err := n2.client.DeleteVM(dctx, &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
		t.Errorf("DeleteVM: %v", err)
	}
}

// TestKVMMemoryRestart (M3 C2): a suspended command's journal survives a node
// restart while its snapshot exists. A detached command counts to 39 once every
// half second; the VM is suspended while it counts, the node is stopped and a
// new one started on the same data dir (the journal must still be open, the
// snapshot held), then the VM is resumed from the memory snapshot: the command
// goes on in the same journal and the output is the whole count, byte for byte,
// without a gap or a repeat. Needs what TestKVMMemoryIdentity needs.
func TestKVMMemoryRestart(t *testing.T) {
	imageDir := requireKVM(t)
	dataDir := t.TempDir()
	kvmReapAtEnd(t, dataDir) // QEMUs outlive the node helpers by design
	n := resumekvmStartNode(t, imageDir, dataDir, "")
	id := ids.Sandbox()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	if _, err := n.client.CreateVM(ctx, &nodev1.CreateVMRequest{
		SandboxId: id, Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 10},
	}); err != nil {
		t.Fatalf("CreateVM: %v", err)
	}
	const cmd = "count"
	resumekvmStartProcess(t, n.client, id, 1, cmd, "for i in $(seq 0 39); do echo $i; sleep 0.5; done")
	resumekvmWaitOutput(t, n.client, id, cmd, "5\n", time.Minute)
	mk := resumekvmKey(t, n.client, id)
	resumekvmSuspend(t, n.client, id, mk)
	n.stop(t)

	n = resumekvmStartNode(t, imageDir, dataDir, "")
	vm, err := n.client.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id})
	if err != nil || vm.Memory == nil || vm.State != nodev1.VMState_VM_STATE_STOPPED {
		t.Fatalf("after the restart: %v, %v; want STOPPED holding its snapshot", vm, err)
	}
	if out, done := resumekvmOutput(t, n.client, id, cmd); done {
		t.Fatalf("after the restart the journal of the suspended command is ended (%q)", out)
	}
	resumekvmStart(t, n.client, id, mk, nodev1.RestoredFrom_RESTORED_FROM_MEMORY)
	var want strings.Builder
	for i := range 40 {
		fmt.Fprintf(&want, "%d\n", i)
	}
	got := resumekvmWaitOutput(t, n.client, id, cmd, "39\n", 2*time.Minute)
	if got != want.String() {
		t.Fatalf("the output across the restart and the resume:\n%q\nwant\n%q", got, want.String())
	}
	dctx, dcancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer dcancel()
	if _, err := n.client.DeleteVM(dctx, &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
		t.Errorf("DeleteVM: %v", err)
	}
}
