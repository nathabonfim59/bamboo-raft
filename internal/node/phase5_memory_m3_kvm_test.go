package node

// The two M3 exit lines that need a real node restart on real VMs
// (Phase 5, milestone 4, package D1): a changed QEMU version erases the
// snapshots at the node's start, and a budget below a VM's RAM refuses a
// suspend before the guest is touched. Both need what TestKVMMemoryIdentity
// needs (BBRAFT_TEST_KVM=1, BBRAFT_TEST_IMAGE_DIR, the real memory helper) and
// skip without it:
//
//	BBRAFT_TEST_KVM=1 BBRAFT_TEST_IMAGE_DIR=<image collection> \
//	go test ./internal/node -run '^TestKVMMemory(VersionChange|BudgetRefused)$' -v -timeout 30m

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// vbkvmVM is a VM of a vbkvm test, deleted when the test ends by the node
// that serves it then.
type vbkvmVM struct {
	id     string
	client nodev1.NodeClient
	gen    int // the deleteAtEnd registration that deletes; older ones skip
}

// vbkvmCreate creates a 2 vCPU, 2 GiB VM on client and deletes it at the end
// of the test (deleteAtEnd).
func vbkvmCreate(t *testing.T, client nodev1.NodeClient) *vbkvmVM {
	t.Helper()
	v := &vbkvmVM{id: ids.Sandbox(), client: client}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	// Registered before the create: a create that fails after QEMU started
	// still gets its delete.
	v.deleteAtEnd(t)
	if _, err := client.CreateVM(ctx, &nodev1.CreateVMRequest{
		SandboxId: v.id, Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 10},
	}); err != nil {
		t.Fatalf("CreateVM: %v", err)
	}
	return v
}

// deleteAtEnd registers the VM's DeleteVM as a cleanup and retires the
// earlier registration, so the VM is deleted once. The node's end is
// memstartNodeStart's cleanup, registered before any of these, so the delete
// always meets a live node, the one serving after the last restart
// (vbkvmRestart registers again after each restart).
func (v *vbkvmVM) deleteAtEnd(t *testing.T) {
	t.Helper()
	v.gen++
	gen := v.gen
	t.Cleanup(func() {
		if gen != v.gen {
			return // a later registration deleted it already
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if _, err := v.client.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: v.id}); err != nil {
			t.Errorf("DeleteVM(%s): %v", v.id, err)
		}
	})
}

// vbkvmRestart stops the node n serves and serves a new one, built with
// build, on the same data directory; vms are deleted at the end of the test
// by the new node.
func vbkvmRestart(t *testing.T, n *memstartNode, build func(dataDir string) *Manager, vms ...*vbkvmVM) {
	t.Helper()
	n.mu.Lock()
	mg, srv := n.mg, n.srv
	n.mu.Unlock()
	srv.Stop()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	if err := mg.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	n.build = build
	n.serve()
	for _, v := range vms {
		v.deleteAtEnd(t)
	}
}

// vbkvmMemoryFiles lists id's snapshot files on the current node of n.
func vbkvmMemoryFiles(t *testing.T, n *memstartNode, id string) []string {
	t.Helper()
	n.mu.Lock()
	mg := n.mg
	n.mu.Unlock()
	files, err := filepath.Glob(filepath.Join(mg.store.VMDir(id), "memory", "*"+storage.MemoryFileExt))
	if err != nil {
		t.Fatal(err)
	}
	return files
}

// vbkvmInfoBytes is Info's memory_snapshot_bytes.
func vbkvmInfoBytes(t *testing.T, client nodev1.NodeClient) uint64 {
	t.Helper()
	info, err := client.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	return info.MemorySnapshotBytes
}

// TestKVMMemoryVersionChange: a VM is suspended with its RAM kept; the node
// restarts on the same data directory reporting another QEMU version
// (Config.QemuVersion, which is how the node learns its version anyway). At
// its start the node erases the snapshot: the VM is STOPPED without memory,
// refused "version", the file is gone and Info holds no snapshot bytes. The
// old key then starts the VM from disk (the memory is not there to load), and
// the guest answers, and finds on its disk what was written before the
// suspend: a file synced by the user and one written just before SuspendVM
// without a sync (PrepareSuspend's freeze of the file systems must flush it).
// Both are in the agent's home: a disk boot is a boot, and Ubuntu's
// systemd-tmpfiles empties /tmp at every boot (tmp.conf "D /tmp"), so a file
// in /tmp is only logged, as the evidence of that cause.
func TestKVMMemoryVersionChange(t *testing.T) {
	imageDir := requireKVM(t)
	build := func(version string) func(string) *Manager {
		return func(dataDir string) *Manager {
			return newKVMManagerUnowned(t, imageDir, func(cfg *Config) {
				cfg.DataDir = dataDir
				cfg.MemorySnapshotsMax = 64 << 30
				cfg.memoryMutations = resumekvmMutation(t)
				if version != "" {
					cfg.QemuVersion = version
				}
			})
		}
	}
	n, client := memstartNodeStart(t, build(""))
	v := vbkvmCreate(t, client)
	id := v.id
	resumekvmExec(t, client, id, `echo synced > "$HOME/vc-synced" && echo tmp > /tmp/vc && sync`)
	mk := resumekvmKey(t, client, id)
	// No sync: the suspend's freeze is all that flushes it.
	resumekvmExec(t, client, id, `echo unsynced > "$HOME/vc-unsynced"`)
	resumekvmSuspend(t, client, id, mk)
	if files := vbkvmMemoryFiles(t, n, id); len(files) != 1 {
		t.Fatalf("snapshot files after the suspend: %q, want one", files)
	}
	if vbkvmInfoBytes(t, client) == 0 {
		t.Fatal("Info holds no snapshot bytes after the suspend")
	}

	vbkvmRestart(t, n, build("99.0.0-version-change-test"), v)

	vm, err := client.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id})
	if err != nil {
		t.Fatalf("GetVM: %v", err)
	}
	if vm.State != nodev1.VMState_VM_STATE_STOPPED || vm.Memory != nil || vm.MemoryRefused != "version" {
		t.Fatalf("after the restart: %s, memory %v, refused %q; want STOPPED, none, version", vm.State, vm.Memory, vm.MemoryRefused)
	}
	if files := vbkvmMemoryFiles(t, n, id); len(files) != 0 {
		t.Errorf("snapshot files after the restart: %q, want none", files)
	}
	if b := vbkvmInfoBytes(t, client); b != 0 {
		t.Errorf("Info memory_snapshot_bytes %d after the restart, want 0", b)
	}
	resumekvmStart(t, client, id, mk, nodev1.RestoredFrom_RESTORED_FROM_DISK)
	for _, f := range []struct{ name, want string }{
		{"vc-synced", "synced\n"},
		{"vc-unsynced", "unsynced\n"},
	} {
		if out := resumekvmExec(t, client, id, `cat "$HOME/`+f.name+`" 2>&1 || true`); out != f.want {
			t.Errorf("$HOME/%s after the disk boot holds %q, want %q: a write made before the suspend is lost", f.name, out, f.want)
		}
	}
	// Evidence only, never a failure: /tmp is emptied by the boot itself.
	t.Logf("/tmp after the disk boot (cleared by systemd-tmpfiles at boot, not by the suspend):\n%s",
		resumekvmExec(t, client, id, `cat /tmp/vc 2>&1; findmnt -n /tmp 2>&1 || echo "/tmp is not a mount"; grep -h '/tmp ' /usr/lib/tmpfiles.d/tmp.conf /etc/tmpfiles.d/*.conf 2>&1; true`))
}

// vbkvmProbe records the memory points a node passes.
type vbkvmProbe struct {
	mu  sync.Mutex
	got []memoryPoint
}

func (p *vbkvmProbe) at(_ string, pt memoryPoint) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.got = append(p.got, pt)
}

func (p *vbkvmProbe) points() []memoryPoint {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]memoryPoint(nil), p.got...)
}

// TestKVMMemoryBudgetRefused: a node restarted with a memory snapshot budget
// below the VM's RAM (1 GiB for a 2 GiB VM) answers SuspendVM with the VM
// STOPPED, no snapshot and the refusal "no_space". The refusal comes from the
// prechecks, before the guest is asked to prepare: the suspend passes none
// of the probe's points (not even the first, suspend-reserved), so the
// guest was never frozen, and no file or snapshot byte exists. The VM starts
// from disk and its guest runs commands.
func TestKVMMemoryBudgetRefused(t *testing.T) {
	imageDir := requireKVM(t)
	probe := &vbkvmProbe{}
	build := func(budget uint64, probe *vbkvmProbe) func(string) *Manager {
		return func(dataDir string) *Manager {
			return newKVMManagerUnowned(t, imageDir, func(cfg *Config) {
				cfg.DataDir = dataDir
				cfg.MemorySnapshotsMax = budget
				cfg.memoryMutations = resumekvmMutation(t)
				if probe != nil {
					cfg.memoryProbe = probe.at
				}
			})
		}
	}
	n, client := memstartNodeStart(t, build(64<<30, nil))
	v := vbkvmCreate(t, client) // 2 GiB of RAM
	id := v.id
	resumekvmExec(t, client, id, "true")

	vbkvmRestart(t, n, build(1<<30, probe), v)

	mk := resumekvmKey(t, client, id)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	vm, err := client.SuspendVM(ctx, &nodev1.SuspendVMRequest{SandboxId: id, Memory: mk})
	if err != nil {
		t.Fatalf("SuspendVM: %v", err)
	}
	if vm.State != nodev1.VMState_VM_STATE_STOPPED || vm.Memory != nil || vm.MemoryRefused != refusedNoSpace {
		t.Fatalf("SuspendVM: %s, memory %v, refused %q; want STOPPED, none, %s", vm.State, vm.Memory, vm.MemoryRefused, refusedNoSpace)
	}
	if got := probe.points(); len(got) != 0 {
		t.Errorf("the refused suspend passed the points %v: it went past the prechecks, so the guest may have been frozen", got)
	}
	if files := vbkvmMemoryFiles(t, n, id); len(files) != 0 {
		t.Errorf("snapshot files after the refused suspend: %q", files)
	}
	if b := vbkvmInfoBytes(t, client); b != 0 {
		t.Errorf("Info memory_snapshot_bytes %d, want 0", b)
	}
	resumekvmStart(t, client, id, nil, nodev1.RestoredFrom_RESTORED_FROM_DISK)
	resumekvmExec(t, client, id, "true")
}
