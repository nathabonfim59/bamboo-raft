package node

import (
	"errors"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/nathabonfim59/bamboo-raft/internal/node/jailer"
	"github.com/nathabonfim59/bamboo-raft/internal/node/lazy"
	"github.com/nathabonfim59/bamboo-raft/internal/node/nbd"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// lazyExportDir is a short directory for sockets and its open descriptor.
func lazyExportDir(t *testing.T) (string, *os.File) {
	t.Helper()
	dir := jailShortDir(t)
	f, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	return dir, f
}

// lazySockID stats the socket at path.
func lazySockID(t *testing.T, path string) (jailer.LazySocketID, fs.FileMode) {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	return jailer.LazySocketID{Dev: uint64(st.Dev), Ino: st.Ino}, info.Mode()
}

func lazyAllowAll(unix.Ucred) error { return nil }

// TestLazyExportRefusesNilAllow: an export without a peer check is refused
// and binds nothing.
func TestLazyExportRefusesNilAllow(t *testing.T) {
	env := lazyUnit(t, lazyUnitOptions{readahead: 1})
	dir, f := lazyExportDir(t)
	if _, err := env.lz.listen(f, nil); err == nil || !strings.Contains(err.Error(), "peer credential check") {
		t.Fatalf("listen with a nil Allow = %v; want refused", err)
	}
	if _, err := os.Lstat(filepath.Join(dir, storage.LazySocketName)); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a refused export left %s: %v", storage.LazySocketName, err)
	}
}

// lazyPinInode keeps path's inode allocated (an O_PATH descriptor) until the
// test ends, so its number cannot be reused by a later bind.
func lazyPinInode(t *testing.T, path string) {
	t.Helper()
	fd, err := unix.Open(path, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("pin %s: %v", path, err)
	}
	t.Cleanup(func() { unix.Close(fd) })
}

// TestLazyExportSocket: every listen binds a fresh 0600 socket through the
// directory descriptor and returns its inode; the previous listener is
// closed and its socket gone; a refusing Allow keeps a peer out; close
// removes the socket.
func TestLazyExportSocket(t *testing.T) {
	env := lazyUnit(t, lazyUnitOptions{readahead: 1})
	dir, f := lazyExportDir(t)
	sock := filepath.Join(dir, storage.LazySocketName)

	first, err := env.lz.listen(f, lazyAllowAll)
	if err != nil {
		t.Fatal(err)
	}
	id, mode := lazySockID(t, sock)
	if id != first || mode.Type() != fs.ModeSocket || mode.Perm() != 0o600 {
		t.Fatalf("socket %v mode %v; want the returned %v, a 0600 socket", id, mode, first)
	}
	c, err := nbd.Dial(t.Context(), sock, nbd.Options{Export: lazyExportName})
	if err != nil {
		t.Fatalf("dial the export: %v", err)
	}
	if c.Size() != env.lz.img.Size() || !c.ReadOnly() {
		t.Errorf("export size %d read-only %t; want %d, read-only", c.Size(), c.ReadOnly(), env.lz.img.Size())
	}
	c.Close()

	// Hold the first socket's inode: a filesystem may hand an unlinked
	// inode's number to the next bind at once (ext4 does), and a fresh
	// socket is what this compares.
	lazyPinInode(t, sock)
	refused := errors.New("wrong uid")
	second, err := env.lz.listen(f, func(unix.Ucred) error { return refused })
	if err != nil {
		t.Fatal(err)
	}
	if second == first {
		t.Fatalf("second listen reused inode %v; want a fresh socket", first)
	}
	if id, _ := lazySockID(t, sock); id != second {
		t.Errorf("socket at the name is %v, want the second listener's %v", id, second)
	}
	if _, err := nbd.Dial(t.Context(), sock, nbd.Options{Export: lazyExportName}); err == nil {
		t.Error("a peer the Allow refused completed the handshake")
	}

	env.lz.close(false)
	if _, err := os.Lstat(sock); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("socket after close: %v; want removed", err)
	}
}

// TestLazyExportSocketIgnoresUmask: with umask 0 a bind alone leaves the
// socket 0777; the export's chmod on the O_PATH inode (classic fchmodat on
// /proc/self/fd, any kernel) still makes it 0600. Not parallel: the umask is
// process-wide.
func TestLazyExportSocketIgnoresUmask(t *testing.T) {
	env := lazyUnit(t, lazyUnitOptions{readahead: 1})
	dir, f := lazyExportDir(t)
	old := unix.Umask(0)
	id, err := env.lz.listen(f, lazyAllowAll)
	unix.Umask(old)
	if err != nil {
		t.Fatal(err)
	}
	got, mode := lazySockID(t, filepath.Join(dir, storage.LazySocketName))
	if got != id || mode.Perm() != 0o600 {
		t.Fatalf("socket %v mode %v under umask 0; want %v, 0600", got, mode.Perm(), id)
	}
}

// TestLazyExportStaleEntries: a stale socket at the name is replaced; a
// non-socket entry, or one that cannot be removed, fails and nothing is
// served.
func TestLazyExportStaleEntries(t *testing.T) {
	t.Run("stale socket", func(t *testing.T) {
		env := lazyUnit(t, lazyUnitOptions{readahead: 1})
		dir, f := lazyExportDir(t)
		sock := filepath.Join(dir, storage.LazySocketName)
		ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: sock, Net: "unix"})
		if err != nil {
			t.Fatal(err)
		}
		ln.SetUnlinkOnClose(false)
		ln.Close()
		stale, _ := lazySockID(t, sock)
		lazyPinInode(t, sock)
		id, err := env.lz.listen(f, lazyAllowAll)
		if err != nil || id == stale {
			t.Fatalf("listen over a stale socket = %v, %v; want a fresh inode", id, err)
		}
	})
	t.Run("not a socket", func(t *testing.T) {
		env := lazyUnit(t, lazyUnitOptions{readahead: 1})
		dir, f := lazyExportDir(t)
		if err := os.WriteFile(filepath.Join(dir, storage.LazySocketName), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := env.lz.listen(f, lazyAllowAll); err == nil || !strings.Contains(err.Error(), "not a socket") {
			t.Fatalf("listen over a regular file = %v; want refused", err)
		}
		if b, err := os.ReadFile(filepath.Join(dir, storage.LazySocketName)); err != nil || string(b) != "x" {
			t.Errorf("the refused entry was touched: %q, %v", b, err)
		}
	})
	t.Run("unremovable", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root removes entries of a read-only directory")
		}
		env := lazyUnit(t, lazyUnitOptions{readahead: 1})
		dir, f := lazyExportDir(t)
		sock := filepath.Join(dir, storage.LazySocketName)
		ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: sock, Net: "unix"})
		if err != nil {
			t.Fatal(err)
		}
		ln.SetUnlinkOnClose(false)
		ln.Close()
		stale, _ := lazySockID(t, sock)
		if err := os.Chmod(dir, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.Chmod(dir, 0o700) })
		if _, err := env.lz.listen(f, lazyAllowAll); err == nil || !strings.Contains(err.Error(), "remove stale") {
			t.Fatalf("listen over an unremovable socket = %v; want refused", err)
		}
		if id, _ := lazySockID(t, sock); id != stale {
			t.Error("the unremovable entry changed")
		}
		env.lz.mu.Lock()
		served := env.lz.exp != nil
		env.lz.mu.Unlock()
		if served {
			t.Error("an export is served after the refusal")
		}
	})
}

// TestLazyAllow: unjailed, only the node's uid; jailed, only the uid of the
// attempt this VM holds: another VM's attempt uid, an older attempt of this
// VM and a VM without a record are refused.
func TestLazyAllow(t *testing.T) {
	user := (&Manager{}).lazyAllow(&vm{id: maintTestID})
	if err := user(unix.Ucred{Uid: uint32(os.Getuid())}); err != nil {
		t.Errorf("user mode refused the node's uid: %v", err)
	}
	if err := user(unix.Ucred{Uid: uint32(os.Getuid()) + 1}); err == nil {
		t.Error("user mode allowed another uid")
	}

	fj := newFakeJail(t)
	const other = "bx_qtherqne"
	fj.records[maintTestID] = jailer.Record{SandboxID: maintTestID, Attempt: "a2", UID: 61002}
	fj.records[other] = jailer.Record{SandboxID: other, Attempt: "b1", UID: 61009}
	m := &Manager{jail: fj}
	v := &vm{id: maintTestID, jail: jailer.Ref{SandboxID: maintTestID, Attempt: "a2"}}
	allow := m.lazyAllow(v)
	for _, tc := range []struct {
		name string
		uid  uint32
		ref  jailer.Ref
		ok   bool
	}{
		{"this attempt's uid", 61002, v.jail, true},
		{"another VM's attempt uid", 61009, v.jail, false},
		{"the node's uid", uint32(os.Getuid()), v.jail, false},
		{"an older attempt", 61002, jailer.Ref{SandboxID: maintTestID, Attempt: "a1"}, false},
		{"no attempt held", 61002, jailer.Ref{}, false},
	} {
		v.mu.Lock()
		v.jail = tc.ref
		v.mu.Unlock()
		if err := allow(unix.Ucred{Uid: tc.uid}); (err == nil) != tc.ok {
			t.Errorf("%s: Allow = %v, want ok %t", tc.name, err, tc.ok)
		}
	}
	delete(fj.records, maintTestID)
	v.jail = jailer.Ref{SandboxID: maintTestID, Attempt: "a2"}
	if err := allow(unix.Ucred{Uid: 61002}); err == nil {
		t.Error("Allow passed without a jail record")
	}
}

// TestLazyJailedLaunch: a jailed lazy create binds control/lazy.sock (a
// 0600 socket of the node) before the jailer starts, sets LaunchSpec.Lazy
// and hands the jailer exactly that socket's inode; the argv carries the
// lazy layer at the jail path.
func TestLazyJailedLaunch(t *testing.T) {
	store := &restoreTestStore{Store: memstore.New()}
	fj := newFakeJail(t)
	type seen struct {
		id   jailer.LazySocketID
		mode fs.FileMode
	}
	var at []seen
	j := newJailedHarness(t, jailedOptions{jail: fj, configure: func(cfg *Config) {
		cfg.Store = store
		cfg.ChunkCacheBytes = MinLazyChunkCacheBytes
		cfg.Phase2 = &qemu.Phase2Support{QEMUVersion: "test"}
	}})
	fj.beforeStart = func(spec jailer.LaunchSpec) {
		id, mode := lazySockID(t, filepath.Join(j.mg.store.VMDir(spec.SandboxID), storage.ControlDirName, storage.LazySocketName))
		at = append(at, seen{id, mode})
	}
	env := &restoreEnv{h: j.harness, store: store}
	key, _ := env.manifest(t, 1, map[uint64][]byte{2: restoreChunkData(7)}, nil, nil)
	const id = "bx_jjazy222"
	vm, err := j.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: id, FromManifest: key, Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 1}})
	if err != nil {
		t.Fatalf("jailed lazy CreateVM: %v", err)
	}
	if vm.GetHydration().GetHydrated() {
		t.Errorf("jailed lazy VM hydrated at READY: %+v", vm.GetHydration())
	}
	fj.mu.Lock()
	specs := append([]jailer.LaunchSpec(nil), fj.specs...)
	fj.mu.Unlock()
	if len(specs) != 1 || len(at) != 1 {
		t.Fatalf("jail starts = %d (seen %d), want 1", len(specs), len(at))
	}
	spec := specs[0]
	if !spec.Lazy || spec.LazySocket != at[0].id || spec.LazySocket == (jailer.LazySocketID{}) {
		t.Errorf("spec Lazy %t LazySocket %v; want true and the bound socket %v", spec.Lazy, spec.LazySocket, at[0].id)
	}
	if at[0].mode.Type() != fs.ModeSocket || at[0].mode.Perm() != 0o600 {
		t.Errorf("control/lazy.sock at jail start: mode %v, want a 0600 socket", at[0].mode)
	}
	if !strings.Contains(strings.Join(spec.Args, " "), "file.server.path="+qemu.JailLazyPath) {
		t.Errorf("jailed argv lacks the lazy layer at %s: %v", qemu.JailLazyPath, spec.Args)
	}
	if err := jailer.ValidateLazyArgv(id, spec.Args, spec.Disks); err != nil {
		t.Errorf("the jailer's lazy grammar refuses the argv: %v", err)
	}
}

// TestLazyHydratedOnlyAfterRecorded: nobody reads the VM as hydrated before
// lazy.json and vm.json say so. A node that died in between would come back
// hydrating, and hydrated never goes back to false (node.proto, Hydration).
func TestLazyHydratedOnlyAfterRecorded(t *testing.T) {
	var lz *vmLazy
	type observed struct {
		where    string
		hydrated bool
	}
	seen := make(chan observed, 8)
	env := lazyUnit(t, lazyUnitOptions{
		readahead: 1,
		onPersist: func(st *lazy.State) {
			if st.Hydrated {
				seen <- observed{"lazy.json", lz.hydration().Hydrated}
			}
		},
		onHydrated: func() { seen <- observed{"vm.json", lz.hydration().Hydrated} },
	})
	lz = env.lz
	lz.complete()
	for _, want := range []string{"lazy.json", "vm.json"} {
		select {
		case got := <-seen:
			if got.where != want || got.hydrated {
				t.Errorf("recording %s: reads hydrated %t; want %s recorded next, not hydrated yet", got.where, got.hydrated, want)
			}
		default:
			t.Fatalf("%s was never recorded as hydrated", want)
		}
	}
	h := lz.hydration()
	env.mu.Lock()
	at := env.hydratedAt
	env.mu.Unlock()
	if st := env.lastPersisted(); !h.Hydrated || h.HydratedAtUnixMs == 0 || h.HydratedAtUnixMs != at || st.HydratedAtUnixMs != at {
		t.Errorf("after the hydration: %+v, lazy.json at %d, vm.json at %d; want hydrated at one time", h, st.HydratedAtUnixMs, at)
	}
}

// TestLazyHydratedOnlyAfterExportGone: when the hydration is recorded (the
// Hydrated callback, GetVM reading hydrated) the export's socket is already
// gone, so no observer sees a hydrated VM that still serves its lazy layer.
func TestLazyHydratedOnlyAfterExportGone(t *testing.T) {
	var sock string
	seen := make(chan error, 1)
	env := lazyUnit(t, lazyUnitOptions{readahead: 1, onHydrated: func() {
		_, err := os.Lstat(sock)
		seen <- err
	}})
	dir, f := lazyExportDir(t)
	sock = filepath.Join(dir, storage.LazySocketName)
	if _, err := env.lz.listen(f, lazyAllowAll); err != nil {
		t.Fatal(err)
	}
	q := &lazyFakeQMP{script: func(int, int) (streamJob, bool) {
		return streamJob{Status: "concluded", Offset: 1 << 30}, true
	}}
	env.lz.started(q)
	select {
	case err := <-seen:
		if !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("socket when the hydration was recorded: %v; want it removed", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("never hydrated")
	}
	env.lz.close(false)
}
