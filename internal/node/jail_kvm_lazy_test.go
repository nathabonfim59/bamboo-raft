package node

import (
	"context"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/s3/s3test"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// jailKVMLazySocket stats a VM's control/lazy.sock without following links.
func jailKVMLazySocket(t *testing.T, controlDir string) syscall.Stat_t {
	t.Helper()
	var st syscall.Stat_t
	if err := syscall.Lstat(filepath.Join(controlDir, storage.LazySocketName), &st); err != nil {
		t.Fatalf("stat %s: %v", storage.LazySocketName, err)
	}
	return st
}

// TestKVMJailLazyRestart restarts the production unit while a lazily
// restored jailed VM is hydrating (D17): the running QEMU is adopted
// unchanged, its export is served again on a fresh control/lazy.sock
// (another inode, mode 0600) owned by the adopted attempt's uid (the
// node's chown on the O_PATH descriptor, root-only), the guest still reads
// its data and the hydration completes. The new node still names the snapshot
// in its recent manifests. Same requirements as
// TestKVMJailAcceptance (root, KVM, the garage binary,
// BBRAFT_TEST_S3_GARAGE=1).
func TestKVMJailLazyRestart(t *testing.T) {
	env := jailKVMRequire(t)
	s3cfg := s3test.StartGarage(t)
	upstream, err := jailKVMGarageUpstream(s3cfg)
	if err != nil {
		t.Fatal(err)
	}
	tp := kvmNetNewTopology(t, "jl")
	tp.createNamespaces(t, true)
	a := env.attempt(t, "lazy", tp)
	a.stage(t)
	a.startS3Forwarder(t, upstream)
	a.writeS3(t, s3cfg)
	hub := a.startHub(t)
	a.install(t, nil)
	inv1 := a.start(t)
	a.assertStartupLog(t, inv1)
	link1 := a.waitLink(t, hub)
	c1 := link1.Client

	const src, id = "bx_7srcaaaa", "bx_7azyaaaa"
	jailKVMCreate(t, c1, src, 10)
	jailKVMExec(t, c1, src, "head -c 256M /dev/urandom > big.bin && sync")
	want := strings.Fields(jailKVMExec(t, c1, src, "sha256sum big.bin"))[0]
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	g, err := c1.SnapshotVM(ctx, &nodev1.SnapshotVMRequest{SandboxId: src, ChainId: uuid.NewV7().String()})
	if err != nil {
		t.Fatalf("SnapshotVM: %v", err)
	}
	if _, err := c1.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: src}); err != nil {
		t.Fatalf("DeleteVM %s: %v", src, err)
	}
	vm, err := c1.CreateVM(ctx, &nodev1.CreateVMRequest{SandboxId: id, FromManifest: g.GetManifestKey(), Resources: &nodev1.Resources{Vcpus: 1, MemoryMib: 2048, DiskGib: 10}})
	if err != nil {
		t.Fatalf("lazy CreateVM: %v", err)
	}
	client := c1 // the current node's client, for the cleanup
	t.Cleanup(func() {
		dctx, dcancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer dcancel()
		_, _ = client.DeleteVM(dctx, &nodev1.DeleteVMRequest{SandboxId: id})
	})
	if vm.GetHydration().GetHydrated() {
		t.Skip("the restore hydrated before the restart; nothing to adopt mid-hydration")
	}
	before := a.qemu(t, id)
	sockBefore := jailKVMLazySocket(t, before.ControlDir)
	// Hold the launch socket's inode so the adoption's fresh bind cannot get
	// its number back (ext4 reuses an unlinked inode's number at once).
	lazyPinInode(t, filepath.Join(before.ControlDir, storage.LazySocketName))
	if sockBefore.Uid != before.UID {
		t.Fatalf("lazy.sock at launch owned by %d, want the attempt's uid %d", sockBefore.Uid, before.UID)
	}

	inv2 := a.restart(t)
	a.assertStartupLog(t, inv2)
	link2 := a.waitLink(t, hub)
	if err := jailKVMCheckNewLink(link1.Done, inv1, inv2); err != nil {
		t.Fatal(err)
	}
	c2 := link2.Client
	client = c2
	// The new process read the list from its file: only a snapshot or a restore
	// adds to it, and there was none since the start.
	if info, err := c2.Info(t.Context(), &nodev1.InfoRequest{}); err != nil || !slices.Contains(info.GetRecentManifests(), g.GetManifestKey()) {
		t.Errorf("recent_manifests after the restart = %q, %v; want %s in it", info.GetRecentManifests(), err, g.GetManifestKey())
	}
	after := a.qemu(t, id)
	if err := jailKVMCheckAdopted(before, after); err != nil {
		t.Fatal(err)
	}
	got, err := c2.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id})
	if err != nil || got.GetState() != nodev1.VMState_VM_STATE_READY {
		t.Fatalf("adopted lazy VM = %+v, %v", got, err)
	}
	if !got.GetHydration().GetHydrated() {
		sock := jailKVMLazySocket(t, after.ControlDir)
		if sock.Ino == sockBefore.Ino && sock.Dev == sockBefore.Dev {
			t.Error("the adopted export reuses the previous node's socket inode")
		}
		if sock.Uid != after.UID || sock.Mode&0o7777 != 0o600 || sock.Mode&syscall.S_IFMT != syscall.S_IFSOCK {
			t.Errorf("adopted lazy.sock uid %d mode %#o; want a 0600 socket of the attempt's uid %d", sock.Uid, sock.Mode, after.UID)
		}
	}
	if sum := strings.Fields(jailKVMExec(t, c2, id, "sha256sum big.bin"))[0]; sum != want {
		t.Fatalf("big.bin after the restart: sha %s, want %s", sum, want)
	}
	deadline := time.Now().Add(10 * time.Minute)
	for {
		got, err := c2.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id})
		if err != nil {
			t.Fatal(err)
		}
		if got.GetHydration().GetHydrated() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("not hydrated after the restart: %+v", got.GetHydration())
		}
		time.Sleep(2 * time.Second)
	}
	if _, err := c2.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
		t.Fatalf("DeleteVM: %v", err)
	}
}
