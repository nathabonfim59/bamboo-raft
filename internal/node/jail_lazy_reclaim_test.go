package node

import (
	"maps"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/node/jailer"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
)

// jailLazyMknod creates a socket-typed control entry (mknod S_IFSOCK needs no
// privilege) with mode 0600.
func jailLazyMknod(t *testing.T, control, name string) string {
	t.Helper()
	p := filepath.Join(control, name)
	if err := syscall.Mknod(p, syscall.S_IFSOCK|0o600, 0); err != nil {
		t.Fatal(err)
	}
	return p
}

// TestReclaimVMLazySocket: reclaim removes lazy.sock with the attempt's
// other sockets, whoever bound it: the node binds a fresh one for every
// launch, so neither an impostor the VM bound there nor a later VM given the
// same uid can reach anything through it. Afterwards no control entry is
// owned by the attempt's uid. An attempt-owned socket needs root; without it
// the test uses a node-owned lazy.sock (a Start that failed before its
// chown) and a record uid distinct from the node's.
func TestReclaimVMLazySocket(t *testing.T) {
	recorder := &jailSyncRecorder{}
	f, rec := jailReclaimFixtureWith(t, recorder)
	control := filepath.Join(f.m.store.VMDir(jailTestID), storage.ControlDirName)
	jailLazyMknod(t, control, qemu.QMPFilename)
	jailLazyMknod(t, control, jailer.LazySocketName)
	if os.Geteuid() == 0 {
		// The VM's QEMU replaced lazy.sock with its own socket (owned by
		// the attempt uid) next to its QMP socket.
		rec.UID = 200000
		for _, name := range []string{qemu.QMPFilename, jailer.LazySocketName} {
			if err := os.Chown(filepath.Join(control, name), int(rec.UID), int(rec.UID)); err != nil {
				t.Fatal(err)
			}
		}
	} else {
		rec.UID = uint32(os.Geteuid()) + 1
		// An attempt-owned qmp.sock cannot be made unprivileged.
		if err := os.Remove(filepath.Join(control, qemu.QMPFilename)); err != nil {
			t.Fatal(err)
		}
	}
	if err := jailNodeReclaimer(t, f, recorder.sync).Reclaim(t.Context(), rec); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(control)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("control entries after reclaim = %v, want none (lazy.sock removed too)", entries)
	}
}

// TestReclaimVMLazySocketMustBeASocket: a lazy.sock that is not a socket is
// refused and nothing changes.
func TestReclaimVMLazySocketMustBeASocket(t *testing.T) {
	recorder := &jailSyncRecorder{}
	f, rec := jailReclaimFixtureWith(t, recorder)
	control := filepath.Join(f.m.store.VMDir(jailTestID), storage.ControlDirName)
	if err := os.WriteFile(filepath.Join(control, jailer.LazySocketName), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	before := jailTree(t, f.m.store.VMDir(jailTestID))
	recorder.reset(0)
	if err := jailNodeReclaimer(t, f, recorder.sync).Reclaim(t.Context(), rec); err == nil {
		t.Fatal("reclaim accepted a regular file as lazy.sock")
	}
	if after := jailTree(t, f.m.store.VMDir(jailTestID)); !maps.Equal(before, after) {
		t.Fatal("a refused reclaim changed files")
	}
	if got := recorder.synced(); len(got) != 0 {
		t.Fatalf("a refused reclaim ran barriers %v", got)
	}
}

// TestReclaimVMLazySocketSymlinkRefused: a symlink named lazy.sock is not a
// socket entry and is preserved.
func TestReclaimVMLazySocketSymlinkRefused(t *testing.T) {
	recorder := &jailSyncRecorder{}
	f, rec := jailReclaimFixtureWith(t, recorder)
	control := filepath.Join(f.m.store.VMDir(jailTestID), storage.ControlDirName)
	if err := os.Symlink("/etc/passwd", filepath.Join(control, jailer.LazySocketName)); err != nil {
		t.Fatal(err)
	}
	if err := jailNodeReclaimer(t, f, recorder.sync).Reclaim(t.Context(), rec); err == nil {
		t.Fatal("reclaim accepted a symlink as lazy.sock")
	}
}
