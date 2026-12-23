package node

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qmp"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// A FAILED VM whose disk is kept (it was READY once, or a start of a kept disk
// failed) stays on the node with that disk reserved, so StopVM and StartVM can
// bring it back.

// keptRes is the size of the VM that fails; keptOther of one that stays up.
var (
	keptRes   = resources{vcpus: 2, memoryMib: 2048, diskGiB: 3}
	keptOther = resources{vcpus: 1, memoryMib: 1024, diskGiB: 2}
)

// keptWaitFailed waits until the VM is FAILED and its exit watcher settled.
func keptWaitFailed(t *testing.T, h *harness, id string) {
	t.Helper()
	waitFor(t, "FAILED", func() bool {
		state, _ := stopStartVMState(t, h.mg, id)
		return state == nodev1.VMState_VM_STATE_FAILED
	})
	h.mg.mu.Lock()
	v := h.mg.vms[id]
	h.mg.mu.Unlock()
	joinGate(t, v)
}

// keptWantReserved fails the test unless exactly want is reserved.
func keptWantReserved(t *testing.T, h *harness, want resources) {
	t.Helper()
	if got := stopStartReserved(t, h.mg); got != want {
		t.Fatalf("reserved = %+v, want %+v", got, want)
	}
}

// keptFailNextLaunch makes the next QEMU launch fail.
func keptFailNextLaunch(h *harness) {
	h.launcher.mu.Lock()
	h.launcher.failOnce = errors.New("qemu did not start")
	h.launcher.mu.Unlock()
}

// keptRestart stops the FAILED VM and starts its disk again.
func keptRestart(t *testing.T, m *Manager, id string) {
	t.Helper()
	if _, err := m.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id}); err != nil {
		t.Fatalf("StopVM: %v", err)
	}
	vm, err := m.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: id})
	if err != nil || vm.GetState() != nodev1.VMState_VM_STATE_READY {
		t.Fatalf("StartVM = %v, %v; want READY", vm, err)
	}
}

// keptReboot restarts the node as after a reboot of the host: no VM process of
// the recorded boot exists.
func keptReboot(t *testing.T, h *harness, id string, configure func(*Config)) *harness {
	t.Helper()
	stopStartEditManifest(t, h, id, func(m *storage.VMMeta) { m.QEMU.BootID = "an-old-host-boot" })
	return stopStartReopen(t, h, "/nonexistent/qemu-system-x86_64", configure, nil)
}

// TestRecordWithoutQEMUKeepsReadyDisk: a record that names no QEMU and no stop
// is removed only if its VM was never READY. One that was READY once recovers
// as FAILED with its disk and can be stopped and started.
func TestRecordWithoutQEMUKeepsReadyDisk(t *testing.T) {
	id := ids.Sandbox()
	for _, ready := range []bool{true, false} {
		name := map[bool]string{true: "ready once", false: "never ready (control)"}[ready]
		check := func(t *testing.T, m *Manager, dataDir string) {
			t.Helper()
			_, derr := os.Stat(filepath.Join(dataDir, "vms", id, "disk.qcow2"))
			vm, err := m.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id})
			if !ready {
				if status.Code(err) != codes.NotFound || !errors.Is(derr, os.ErrNotExist) {
					t.Fatalf("VM = %v, %v, disk %v; want both gone", vm, err, derr)
				}
				return
			}
			if err != nil || vm.GetState() != nodev1.VMState_VM_STATE_FAILED || derr != nil {
				t.Fatalf("VM = %v, %v, disk %v; want FAILED with its disk", vm, err, derr)
			}
			keptRestart(t, m, id)
		}
		t.Run("no jail "+name, func(t *testing.T) {
			h := newHarness(t, harnessOptions{})
			h.create(id, nil)
			stopStartEditManifest(t, h, id, func(m *storage.VMMeta) {
				m.QEMU = nil
				if !ready {
					m.StartedAtUnixMs = 0
				}
			})
			check(t, stopStartReopen(t, h, "", nil, nil).mg, h.dataDir)
		})
		t.Run("jailed "+name, func(t *testing.T) {
			j := newJailedHarness(t, jailedOptions{prepare: func(t *testing.T, dataDir, imageDir string) {
				jailPrepare(t, dataDir, imageDir, id, func(s *storage.Store) {
					if !ready {
						return
					}
					if _, err := s.CommitReady(id, time.Now().UnixMilli()); err != nil {
						t.Fatal(err)
					}
				})
			}})
			check(t, j.mg, j.dataDir)
		})
	}
}

// TestFailedVMKeepsOnlyItsDiskReserved has one case per place that settles the
// reservation of a FAILED VM.
func TestFailedVMKeepsOnlyItsDiskReserved(t *testing.T) {
	disk := resources{diskGiB: keptRes.diskGiB}
	both, _ := disk.add(keptOther)

	t.Run("exit watcher", func(t *testing.T) {
		h := newHarness(t, harnessOptions{})
		id := ids.Sandbox()
		h.create(ids.Sandbox(), keptOther.proto())
		h.create(id, keptRes.proto())
		h.launcher.lastProcess().exit(errors.New("qemu killed"))
		keptWaitFailed(t, h, id)
		keptWantReserved(t, h, both)
	})
	t.Run("failed start", func(t *testing.T) {
		h := newHarness(t, harnessOptions{})
		id := ids.Sandbox()
		h.create(ids.Sandbox(), keptOther.proto())
		h.create(id, keptRes.proto())
		if _, err := h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id}); err != nil {
			t.Fatal(err)
		}
		keptFailNextLaunch(h)
		if _, err := h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: id}); err == nil {
			t.Fatal("the start did not fail")
		}
		keptWaitFailed(t, h, id)
		keptWantReserved(t, h, both)
	})
	t.Run("failed start, never ready", func(t *testing.T) {
		h := newHarness(t, harnessOptions{})
		id := ids.Sandbox()
		h.create(ids.Sandbox(), keptOther.proto())
		keptFailNextLaunch(h)
		if _, err := h.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: id, Resources: keptRes.proto()}); err == nil {
			t.Fatal("the create did not fail")
		}
		if _, err := h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id}); err != nil {
			t.Fatal(err)
		}
		keptFailNextLaunch(h)
		if _, err := h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: id}); err == nil {
			t.Fatal("the start did not fail")
		}
		keptWaitFailed(t, h, id)
		keptWantReserved(t, h, both)
	})
	t.Run("recovered start, never ready", func(t *testing.T) {
		h := newHarness(t, harnessOptions{})
		id := ids.Sandbox()
		h.create(id, keptRes.proto())
		stopStartEditManifest(t, h, id, func(m *storage.VMMeta) {
			m.StartedAtUnixMs, m.StoppedAtUnixMs = 0, time.Now().UnixMilli()
			m.Image = "not-installed"
		})
		h2 := keptReboot(t, h, id, nil)
		h2.create(ids.Sandbox(), keptOther.proto())
		keptWaitFailed(t, h2, id)
		keptWantReserved(t, h2, both)
	})
	t.Run("failed create (control)", func(t *testing.T) {
		h := newHarness(t, harnessOptions{})
		id := ids.Sandbox()
		h.create(ids.Sandbox(), keptOther.proto())
		keptFailNextLaunch(h)
		if _, err := h.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: id, Resources: keptRes.proto()}); err == nil {
			t.Fatal("the create did not fail")
		}
		keptWaitFailed(t, h, id)
		keptWantReserved(t, h, keptOther)
	})
	t.Run("recovered as failed", func(t *testing.T) {
		h := newHarness(t, harnessOptions{})
		id := ids.Sandbox()
		h.create(id, keptRes.proto())
		h2 := keptReboot(t, h, id, nil)
		h2.create(ids.Sandbox(), keptOther.proto())
		keptWaitFailed(t, h2, id)
		keptWantReserved(t, h2, both)
	})
	t.Run("adopted, then silent", func(t *testing.T) {
		sleep := helperSleep(t)
		h := newHarness(t, harnessOptions{})
		id := ids.Sandbox()
		h.create(id, keptRes.proto())
		ticks, err := storage.ProcStartTicks(sleep.Process.Pid)
		if err != nil {
			t.Fatal(err)
		}
		stopStartEditManifest(t, h, id, func(m *storage.VMMeta) {
			m.QEMU.PID, m.QEMU.StartTicks = sleep.Process.Pid, ticks
		})
		server := startFakeQMP(t, id)
		quit := make(chan struct{})
		server.mu.Lock()
		server.quit = quit
		server.mu.Unlock()
		go func() {
			select {
			case <-quit:
				_ = sleep.Process.Kill()
			case <-t.Context().Done():
			}
		}()
		h2 := stopStartReopen(t, h, "", func(c *Config) {
			c.BootTimeout = 500 * time.Millisecond
			c.findProcess = func(storage.VMMeta) (*pinnedProc, error) { return pinProc(sleep.Process.Pid) }
			c.verifyProc = func(ctx context.Context, _ *pinnedProc, _ storage.VMMeta) (*qmp.Client, error) {
				return qmp.Dial(ctx, server.path, slog.New(slog.DiscardHandler))
			}
		}, nil)
		h2.create(ids.Sandbox(), keptOther.proto())
		keptWaitFailed(t, h2, id)
		keptWantReserved(t, h2, both)
	})
}

// TestFailedVMDeleteReleasesDiskOnce: however a FAILED VM is deleted, its disk
// is given back once. The other VM's disk is larger than the failed one's, so a
// second release shows in the counters instead of being clamped at zero.
func TestFailedVMDeleteReleasesDiskOnce(t *testing.T) {
	for _, tc := range []struct {
		name    string
		stop    bool
		deletes int
	}{
		{"delete", false, 1},
		{"stop, delete", true, 1},
		{"two deletes", false, 2},
		{"stop, two deletes", true, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, harnessOptions{})
			id := ids.Sandbox()
			other := resources{vcpus: 4, memoryMib: 4096, diskGiB: 2 * keptRes.diskGiB}
			h.create(ids.Sandbox(), other.proto())
			h.create(id, keptRes.proto())
			h.launcher.lastProcess().exit(errors.New("qemu killed"))
			keptWaitFailed(t, h, id)
			if tc.stop {
				if _, err := h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id}); err != nil {
					t.Fatal(err)
				}
			}
			for range tc.deletes {
				h.delete(id)
			}
			keptWantReserved(t, h, other)
		})
	}
}

// TestFullNodeKeepsRoomForFailedVM: on a nearly full node a new VM cannot take
// the room of a FAILED VM's disk, so the node that has the only copy of that
// disk can still start it.
func TestFullNodeKeepsRoomForFailedVM(t *testing.T) {
	capacity := &nodev1.Resources{Vcpus: 4, MemoryMib: 4096, DiskGib: keptRes.diskGiB + keptOther.diskGiB - 1}
	for _, reboot := range []bool{false, true} {
		t.Run(map[bool]string{false: "qemu killed", true: "host rebooted"}[reboot], func(t *testing.T) {
			h := newHarness(t, harnessOptions{capacity: capacity})
			id := ids.Sandbox()
			h.create(id, keptRes.proto())
			if reboot {
				h = keptReboot(t, h, id, func(c *Config) { c.Capacity = capacity })
			} else {
				h.launcher.lastProcess().exit(errors.New("qemu killed"))
			}
			keptWaitFailed(t, h, id)
			_, err := h.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: ids.Sandbox(), Resources: keptOther.proto()})
			if status.Code(err) != codes.ResourceExhausted {
				t.Fatalf("CreateVM over the kept disk = %v, want RESOURCE_EXHAUSTED", err)
			}
			keptRestart(t, h.mg, id)
			keptWantReserved(t, h, keptRes)
		})
	}
}

// TestFailedSettlementAfterDelete: the settlement of an adopted VM that failed
// can run after a DeleteVM gave everything back. It must not count the deleted
// disk again.
func TestFailedSettlementAfterDelete(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	id := ids.Sandbox()
	h.create(ids.Sandbox(), keptOther.proto())
	h.create(id, keptRes.proto())
	h.mg.mu.Lock()
	v := h.mg.vms[id]
	h.mg.mu.Unlock()
	h.delete(id)
	h.mg.mu.Lock()
	v.mu.Lock()
	h.mg.releaseFailedLocked(v)
	v.mu.Unlock()
	h.mg.mu.Unlock()
	keptWantReserved(t, h, keptOther)
}

// TestUnreadableRecordKeepsDisk: a VM whose record cannot be read is unknown to
// the node, so the server may follow GetVM's NOT_FOUND with a DeleteVM. That
// erases nothing, nor does another restart: the disk file stays, byte for byte,
// also when the directory could not be set aside.
func TestUnreadableRecordKeepsDisk(t *testing.T) {
	const content = "the only copy"
	for _, setAside := range []bool{true, false} {
		t.Run(map[bool]string{true: "set aside", false: "left in place"}[setAside], func(t *testing.T) {
			h := newHarness(t, harnessOptions{})
			id := ids.Sandbox()
			h.create(id, nil)
			dir := filepath.Join(h.dataDir, "vms", id)
			for name, body := range map[string]string{"vm.json": "{not json", "disk.qcow2": content} {
				if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if !setAside {
				orphans := filepath.Join(h.dataDir, "orphans")
				if err := os.Chmod(orphans, 0o500); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { os.Chmod(orphans, 0o700) })
			}
			for range 2 {
				h = stopStartReopen(t, h, "/nonexistent/qemu-system-x86_64", nil, nil)
				if _, err := h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id}); status.Code(err) != codes.NotFound {
					t.Fatalf("GetVM = %v, want NOT_FOUND", err)
				}
				h.delete(id)
			}
			var disks []string
			err := filepath.WalkDir(h.dataDir, func(path string, d fs.DirEntry, err error) error {
				if err == nil && d.Name() == "disk.qcow2" {
					disks = append(disks, path)
				}
				return err
			})
			if err != nil || len(disks) != 1 {
				t.Fatalf("disks after DeleteVM = %v, %v; want the one disk", disks, err)
			}
			if inPlace := filepath.Dir(disks[0]) == dir; inPlace == setAside {
				t.Fatalf("disk at %s, set aside = %v", disks[0], setAside)
			}
			if b, err := os.ReadFile(disks[0]); err != nil || string(b) != content {
				t.Fatalf("disk = %q, %v; want it unchanged", b, err)
			}
		})
	}
}
