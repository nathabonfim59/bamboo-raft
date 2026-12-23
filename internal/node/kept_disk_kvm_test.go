package node

import (
	"context"
	"fmt"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Real-KVM test of a FAILED VM's kept disk, same gate as kvm_test.go:
//
//	BBRAFT_TEST_KVM=1 BBRAFT_TEST_IMAGE_DIR=/path/to/images/out \
//	  go test ./internal/node -run TestKVMFailedVMKeepsDisk -v -timeout 30m

// keptKVMPID is the pid of VM id's running QEMU.
func keptKVMPID(t *testing.T, m *Manager, id string) int {
	t.Helper()
	pid := lazyKVMPID(m, id)
	if pid <= 0 {
		t.Fatalf("VM %s has no QEMU", id)
	}
	return pid
}

// keptKVMKill kills QEMU pid and waits until it is gone.
func keptKVMKill(t *testing.T, pid int) {
	t.Helper()
	if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
		t.Fatalf("kill QEMU %d: %v", pid, err)
	}
	keptKVMGone(t, pid)
}

// keptKVMGone waits until the kernel has no trace of QEMU pid (this test started
// it and reaps it).
func keptKVMGone(t *testing.T, pid int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Minute)
	for {
		if _, err := os.Stat(fmt.Sprintf("/proc/%d", pid)); err != nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("QEMU %d still exists: %s", pid, lazyKVMProcState(pid))
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestKVMFailedVMKeepsDisk: a real VM whose QEMU is killed, whose guest powers
// itself off, or whose QEMU dies while the node is away is FAILED with only its
// disk reserved. StopVM and StartVM boot that disk again, and every file the
// guest flushed before a failure is still there.
func TestKVMFailedVMKeepsDisk(t *testing.T) {
	imageDir := requireKVM(t)
	dataDir := t.TempDir()
	kvmReapAtEnd(t, dataDir) // the managers share dataDir: newKVMManagerWith leaves it to us
	open := func() *Manager {
		return newKVMManagerWith(t, imageDir, func(c *Config) { c.DataDir = dataDir })
	}
	m := open()
	id := bitmapKVMCreate(t, m)
	// The manager that owns the VM at the end deletes it; the cleanup of
	// bitmapKVMCreate only knows the first one.
	reopened := func() *Manager {
		next := open()
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			if _, err := next.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
				t.Errorf("cleanup: DeleteVM: %v", err)
			}
		})
		return next
	}

	sums := map[string]string{}
	for _, failure := range []struct {
		name string
		fail func(t *testing.T)
	}{
		{"killed", func(t *testing.T) { keptKVMKill(t, keptKVMPID(t, m, id)) }},
		{"poweroff", func(t *testing.T) {
			pid := keptKVMPID(t, m, id)
			// Delayed, so the exec answers before the guest goes.
			lazyKVMExec(t, startNodeClient(t, &harness{mg: m}), id, "sudo -n systemd-run --on-active=2 systemctl poweroff")
			keptKVMGone(t, pid)
		}},
		{"killed while the node is away", func(t *testing.T) {
			pid := keptKVMPID(t, m, id)
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			if err := m.Shutdown(ctx); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
			keptKVMKill(t, pid)
			m = reopened()
		}},
	} {
		full, disk := resources{vcpus: 2, memoryMib: 2048, diskGiB: 10}, resources{diskGiB: 10}
		file := fmt.Sprintf("/home/user/kept-%d", len(sums))
		client := startNodeClient(t, &harness{mg: m})
		keptWantReserved(t, &harness{mg: m}, full)
		out := lazyKVMExec(t, client, id, "dd if=/dev/urandom of="+file+" bs=1M count=16 conv=fsync status=none && sync && sha256sum "+file)
		sums[file] = strings.Fields(out)[0]

		failure.fail(t)
		h := &harness{mg: m}
		keptWaitFailed(t, h, id)
		keptWantReserved(t, h, disk)
		if _, err := m.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id}); err != nil {
			t.Fatalf("StopVM: %v", err)
		}
		keptWantReserved(t, h, disk)
		keptRestart(t, m, id)
		keptWantReserved(t, h, full)
		client = startNodeClient(t, h)
		for name, want := range sums {
			if got := strings.Fields(lazyKVMExec(t, client, id, "sha256sum "+name))[0]; got != want {
				t.Errorf("after %q: %s has sha %s, want %s", failure.name, name, got, want)
			}
		}
		t.Logf("%s: the disk came back; reserved %+v before, %+v while FAILED and STOPPED, %+v after the start",
			failure.name, full, disk, full)
	}
}
