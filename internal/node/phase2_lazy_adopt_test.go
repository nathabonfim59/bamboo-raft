package node

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/node/jailer"
	"github.com/nathabonfim59/bamboo-raft/internal/node/lazy"
	"github.com/nathabonfim59/bamboo-raft/internal/node/nbd"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qmp"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// lazyAdoptUserArgv renders the user-mode argv of a VM launched over the
// lazy layer (base, lazy, rootdisk: the base is the first -blockdev).
func lazyAdoptUserArgv(t *testing.T) (qemu.Config, []string) {
	t.Helper()
	id := ids.Sandbox()
	cfg := qemu.Config{
		SandboxID: id,
		WorkDir:   "/var/lib/bbraft/vms/" + id,
		ImageDir:  "/srv/images/" + testImageID,
		DiskPath:  "/var/lib/bbraft/vms/" + id + "/disk.qcow2",
		BasePath:  "/srv/images/" + testImageID + "/root.qcow2",
		Lazy:      &qemu.LazyBacking{SocketPath: "/var/lib/bbraft/vms/" + id + "/lazy.sock", ReconnectSeconds: 60},
		VCPUs:     2,
		MemoryMiB: 2048,
		VsockCID:  7,
		HostCPU:   &qemu.HostCPU{Vendor: "GenuineIntel", Vmx: true, CPUs: 1},
	}
	argv, err := cfg.Args()
	if err != nil {
		t.Fatal(err)
	}
	return cfg, argv
}

// TestOwnedByLazyUserArgv: a live user-mode lazy QEMU is owned (its first
// -blockdev is the base, not the disk), and a disk path that only prefixes
// or suffixes the rendered filename is not.
func TestOwnedByLazyUserArgv(t *testing.T) {
	cfg, argv := lazyAdoptUserArgv(t)
	meta := storage.VMMeta{SandboxID: cfg.SandboxID, Image: testImageID}
	info := procInfo{pid: 1, exe: "/usr/bin/qemu-system-x86_64", argv: argv}
	if !ownedBy(info, meta, "/srv/images", cfg.WorkDir, cfg.DiskPath, info.exe) {
		t.Fatal("the user-mode lazy argv of a live VM is not owned")
	}
	for _, disk := range []string{
		strings.TrimSuffix(cfg.DiskPath, ".qcow2"), // a prefix of the filename
		"/disk.qcow2",              // a suffix
		cfg.DiskPath + ".old",      // longer
		cfg.WorkDir + "/lazy.sock", // another path option of the argv
		"/srv/images/" + testImageID + "/root.qcow2" + "x",
	} {
		if ownedBy(info, meta, "/srv/images", cfg.WorkDir, disk, info.exe) {
			t.Errorf("disk %q matched the argv of %q", disk, cfg.DiskPath)
		}
	}
}

func TestBlockdevHasFile(t *testing.T) {
	const disk = "/data/vms/bx_1/disk.qcow2"
	tests := []struct {
		name string
		argv []string
		want bool
	}{
		{"only blockdev", []string{"-blockdev", "driver=qcow2,file.driver=file,file.filename=" + disk + ",file.cache.direct=off"}, true},
		{"last option", []string{"-blockdev", "driver=qcow2,file.filename=" + disk}, true},
		{"second blockdev", []string{"-blockdev", "driver=qcow2,file.filename=/base.qcow2", "-blockdev", "driver=qcow2,file.filename=" + disk}, true},
		{"prefix", []string{"-blockdev", "driver=qcow2,file.filename=" + disk + "x"}, false},
		{"suffix", []string{"-blockdev", "driver=qcow2,file.filename=/x" + disk}, false},
		{"other key", []string{"-blockdev", "driver=qcow2,file.server.path=" + disk}, false},
		{"not a blockdev", []string{"-drive", "file.filename=" + disk}, false},
		{"flag without value", []string{"-blockdev"}, false},
		{"escaped comma is part of the value", []string{"-blockdev", "driver=qcow2,file.filename=" + disk + ",,x"}, false},
		{"escaped comma is not a separator", []string{"-blockdev", "driver=qcow2,x=a,,file.filename=" + disk}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := blockdevHasFile(tt.argv, disk); got != tt.want {
				t.Errorf("blockdevHasFile = %t, want %t", got, tt.want)
			}
		})
	}
	if !blockdevHasFile([]string{"-blockdev", "driver=qcow2,file.filename=/a,,b.qcow2"}, "/a,b.qcow2") {
		t.Error("a doubled comma in the value does not decode to one comma")
	}
}

// lazyAdoptWriteState stores a lazy.json for id (hydrated or not); the
// verification only reads whether it exists and says hydrated.
func lazyAdoptWriteState(t *testing.T, h *harness, id string, hydrated bool) {
	t.Helper()
	st := &lazy.State{Version: lazy.StateVersion, ManifestKey: snapformat.ManifestKey(uuid.NewV7().String(), 1), Fetched: lazy.NewBitset(4)}
	if hydrated {
		st.Hydrated, st.HydratedAtUnixMs, st.ReadOrderFinal = true, 1, true
	}
	if err := h.mg.store.WriteLazyState(id, st); err != nil {
		t.Fatal(err)
	}
}

// TestAdoptionAcceptsIOErrorOnlyWhileHydrating: a QEMU that rerror=stop
// paused (query-status io-error) is verified for adoption only when its VM
// is a lazy restore that is not hydrated, and verification does not cont
// it (adoptLazy does, after serving the export). Any other VM keeps the
// refusal.
func TestAdoptionAcceptsIOErrorOnlyWhileHydrating(t *testing.T) {
	tests := []struct {
		name   string
		state  string // "", "hydrating", "hydrated"
		accept bool
	}{
		{"not a lazy restore", "", false},
		{"hydrated lazy restore", "hydrated", false},
		{"hydrating lazy restore", "hydrating", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t, harnessOptions{})
			pinned, rec := bitmapPinSelf(t)
			meta := bitmapAdoptMeta(t, h, rec)
			if tt.state != "" {
				lazyAdoptWriteState(t, h, meta.SandboxID, tt.state == "hydrated")
			}
			srv := bitmapFakeQMP(t, meta.SandboxID)
			srv.p2.bitmaps = []qemu.BlockDirtyBitmap{bitmapHealthy()}
			srv.ioError = true
			client, err := h.mg.verifyQMPAt(t.Context(), pinned, meta, srv.path, true)
			if client != nil {
				client.Close()
			}
			if (err == nil) != tt.accept {
				t.Fatalf("verifyQMPAt err = %v, want accepted %t", err, tt.accept)
			}
			if srv.contCount() != 0 {
				t.Fatal("verification sent cont to an io-error paused QEMU")
			}
		})
	}
}

// lazyAdoptJailedArgv is jailStrictArgv launched over the lazy layer: the
// lazy -blockdev sits between the base and the overlay, which backs on it.
func lazyAdoptJailedArgv() []string {
	var out []string
	for _, a := range jailStrictArgv() {
		if strings.HasPrefix(a, "driver=qcow2,node-name=rootdisk,") {
			out = append(out, "driver=qcow2,node-name=lazy,read-only=on,backing=base,file.driver=nbd,file.node-name=lazyfile,"+
				"file.server.type=unix,file.server.path=/control/lazy.sock,file.export=lazy,file.reconnect-delay=60", "-blockdev")
			a = strings.Replace(a, ",backing=base,", ",backing=lazy,", 1)
		}
		out = append(out, a)
	}
	return out
}

// TestJailedArgvIdentityLazy: a VM with lazy.json is recovered with either
// grammar (the argv was fixed at its launch, which may predate the
// hydration); a VM without one only with the 2a grammar, as before.
func TestJailedArgvIdentityLazy(t *testing.T) {
	meta := storage.VMMeta{SandboxID: jailStrictID}
	const binary = "/usr/bin/qemu-system-x86_64"
	tests := []struct {
		name        string
		argv        []string
		lazyRestore bool
		ok          bool
	}{
		{"lazy argv of a lazy restore", lazyAdoptJailedArgv(), true, true},
		{"2a argv of a lazy restore", jailStrictArgv(), true, true},
		{"lazy argv without lazy.json", lazyAdoptJailedArgv(), false, false},
		{"2a argv without lazy.json", jailStrictArgv(), false, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := jailedArgvIdentity(tt.argv, meta, binary, tt.lazyRestore)
			if (err == nil) != tt.ok {
				t.Fatalf("jailedArgvIdentity = %v, want ok %t", err, tt.ok)
			}
		})
	}
}

// adoptFakeQMP is the adopted QEMU's QMP for hydration: lazyFakeQMP plus
// query-status and cont. A cont records whether the export's socket was
// bound at that moment (the order D17 requires). With nbd, it models a QEMU
// past its reconnect-delay: a cont from io-error retries the failed read,
// which fails again at once (status stays io-error) until nbdUp, set once
// its NBD client has opened the export again.
type adoptFakeQMP struct {
	*lazyFakeQMP
	sock  string
	nbd   bool
	nbdUp atomic.Bool

	smu        sync.Mutex
	status     string
	conts      int
	sockAtCont bool
}

func (q *adoptFakeQMP) Execute(ctx context.Context, cmd string, args, result any) error {
	switch cmd {
	case "query-status":
		q.smu.Lock()
		st := map[string]any{"running": q.status == "running", "status": q.status}
		q.smu.Unlock()
		raw, err := json.Marshal(st)
		if err != nil {
			return err
		}
		return json.Unmarshal(raw, result)
	case "cont":
		_, err := os.Lstat(q.sock)
		q.smu.Lock()
		q.conts++
		q.sockAtCont = err == nil
		if !q.nbd || q.nbdUp.Load() {
			q.status = "running"
		}
		q.smu.Unlock()
		return nil
	}
	return q.lazyFakeQMP.Execute(ctx, cmd, args, result)
}

// adoptEnv is a lazy VM created by one manager and left running (a pinned
// helper stands in for its QEMU) when that manager shut down, plus a plain
// VM in the same state, ready to be adopted by a reopened manager.
type adoptEnv struct {
	*lifeEnv
	q        *adoptFakeQMP
	helper   *exec.Cmd
	watch    *pinnedProc // a pin of the lazy VM's helper, for the test only
	plainID  string
	fetched  uint64
	oldInode jailer.LazySocketID
	// reopenWait is the reopened manager's lazyReopenWait (zero: default).
	reopenWait time.Duration
}

func adoptSetup(t *testing.T) *adoptEnv {
	t.Helper()
	e := &adoptEnv{lifeEnv: lifeSetup(t, nil), plainID: ids.Sandbox()}
	e.createAndRead(t)
	e.oldInode, _ = lazySockID(t, e.sock)
	// Hold it: ext4 hands an unlinked inode's number to the next bind.
	lazyPinInode(t, e.sock)
	e.h.create(e.plainID, nil)
	st, _, err := e.h.mg.store.ReadLazyState(maintTestID)
	if err != nil {
		t.Fatal(err)
	}
	e.fetched = st.Fetched.Count()
	e.q = &adoptFakeQMP{lazyFakeQMP: &lazyFakeQMP{script: lazyRunning}, sock: e.sock, status: "running"}
	return e
}

// reopen shuts the first manager down (its VMs keep running) and opens a
// new one over the same data that finds both VMs' processes alive.
func (e *adoptEnv) reopen(t *testing.T, afterShutdown func()) *harness {
	t.Helper()
	if err := e.h.mg.Shutdown(t.Context()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if afterShutdown != nil {
		afterShutdown()
	}
	lazyPinned, cmd := pinnedHelper(t)
	plainPinned, _ := pinnedHelper(t)
	watch, err := pinProc(cmd.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = watch.close() })
	e.helper, e.watch = cmd, watch
	servers := map[string]*fakeQMPServer{maintTestID: startFakeQMP(t, maintTestID), e.plainID: startFakeQMP(t, e.plainID)}
	return stopStartReopen(t, e.h, "", func(cfg *Config) {
		cfg.Store = e.store
		cfg.ChunkCacheBytes = MinLazyChunkCacheBytes
		cfg.Phase2 = e.h.mg.cfg.Phase2
		cfg.ReadOrderWindow = MaxReadOrderWindow
		cfg.findProcess = func(meta storage.VMMeta) (*pinnedProc, error) {
			switch meta.SandboxID {
			case maintTestID:
				return lazyPinned, nil
			case e.plainID:
				return plainPinned, nil
			}
			return nil, nil
		}
		cfg.verifyProc = func(ctx context.Context, _ *pinnedProc, meta storage.VMMeta) (*qmp.Client, error) {
			return qmp.Dial(ctx, servers[meta.SandboxID].path, quietLog())
		}
		cfg.lazyQMP = func(VMProcess) lazyQMP { return e.q }
		cfg.lazyReopenWait = e.reopenWait
	}, pingOnlyGuest{})
}

func adoptGet(t *testing.T, h *harness, id string) *nodev1.VM {
	t.Helper()
	vm, err := h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id})
	if err != nil {
		t.Fatalf("GetVM(%s): %v", id, err)
	}
	return vm
}

// reopenExportLater plays the adopted QEMU's NBD client past its
// reconnect-delay: once the export is bound again on a fresh inode, it waits
// out a backoff of delay, opens the export (the handshake) and keeps it
// open, then lets a cont succeed (adoptFakeQMP.nbdUp).
func (e *adoptEnv) reopenExportLater(t *testing.T, delay time.Duration) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	t.Cleanup(func() { cancel(); <-done })
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			if info, err := os.Lstat(e.sock); err == nil {
				if st, ok := info.Sys().(*syscall.Stat_t); ok && (jailer.LazySocketID{Dev: uint64(st.Dev), Ino: st.Ino}) != e.oldInode {
					break
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		c, err := nbd.Dial(ctx, e.sock, nbd.Options{Export: lazyExportName})
		if err != nil {
			t.Errorf("the QEMU stand-in could not open the export: %v", err)
			return
		}
		e.q.nbdUp.Store(true)
		<-ctx.Done()
		c.Close()
	}()
}

// TestLazyAdoption: after a node restart a running lazy VM is adopted with
// its export served again from the stored state on a fresh socket inode
// (a stale socket is replaced; Allow is the node's uid in user mode); a
// running stream job is followed, a gone one restarted; an io-error pause is
// continued only once QEMU has opened the export again; a VM that hydrated while the node
// was away is marked hydrated without an export.
func TestLazyAdoption(t *testing.T) {
	tests := []struct {
		name       string
		jobRunning bool
		ioError    bool
		away       bool
		staleSock  bool
	}{
		{name: "running job kept", jobRunning: true},
		{name: "gone job restarted"},
		{name: "io-error cont after reopen", jobRunning: true, ioError: true},
		{name: "stale socket replaced", jobRunning: true, staleSock: true},
		{name: "hydrated while away", away: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := adoptSetup(t)
			if tt.jobRunning {
				e.q.attempt = 1 // the previous node started it
			}
			if tt.ioError {
				e.q.status = "io-error"
				e.q.nbd = true
				// Past reconnect-delay QEMU's NBD client retries on its own
				// backoff: it is back only a while after the export.
				e.reopenExportLater(t, time.Second)
			}
			if tt.away {
				e.q.streamed = true
			}
			var stale func()
			if tt.staleSock {
				// A crashed node leaves its socket behind.
				stale = func() {
					ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: e.sock, Net: "unix"})
					if err != nil {
						t.Fatal(err)
					}
					ln.SetUnlinkOnClose(false)
					ln.Close()
					e.oldInode, _ = lazySockID(t, e.sock)
					lazyPinInode(t, e.sock)
				}
			}
			h2 := e.reopen(t, stale)
			vm := adoptGet(t, h2, maintTestID)
			if vm.State != nodev1.VMState_VM_STATE_READY {
				t.Fatalf("adopted lazy VM: %s %q", vm.State, vm.Error)
			}
			if plain := adoptGet(t, h2, e.plainID); plain.State != nodev1.VMState_VM_STATE_READY {
				t.Fatalf("adopted plain VM: %s %q", plain.State, plain.Error)
			}
			lz := lazyVM(t, h2.mg, maintTestID).lazy
			if lz == nil {
				t.Fatal("the adopted VM has no lazy restore")
			}
			if tt.away {
				if !lz.isHydrated() || !vm.GetHydration().GetHydrated() {
					t.Fatalf("hydrated-while-away VM reports %+v", vm.GetHydration())
				}
				if _, err := os.Lstat(e.sock); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("a hydrated VM's export was served: %v", err)
				}
				if at, _ := e.q.starts(); len(at) != 0 {
					t.Errorf("a hydrated VM streamed again")
				}
				if st, _, err := h2.mg.store.ReadLazyState(maintTestID); err != nil || !st.Hydrated {
					t.Errorf("lazy.json after adoption: %+v, %v", st, err)
				}
				if meta, err := h2.mg.store.ReadVM(maintTestID); err != nil || meta.HydratedAtUnixMs == 0 {
					t.Errorf("vm.json hydrated at %d, %v", meta.HydratedAtUnixMs, err)
				}
				return
			}
			if h := vm.GetHydration(); h.Hydrated || h.ChunksDone < e.fetched || !slices.Equal(h.ReadOrder, []uint32{5}) || !h.ReadOrderFinal {
				t.Fatalf("adopted hydration %+v; want the stored progress (%d fetched, order [5] final)", h, e.fetched)
			}
			id, mode := lazySockID(t, e.sock)
			if id == e.oldInode || mode.Perm() != 0o600 {
				t.Errorf("adopted socket %v mode %v; want a fresh 0600 inode (old %v)", id, mode, e.oldInode)
			}
			if got, err := lazyReadChunk(t.Context(), e.sock, lz, e.man, 9); err != nil || !bytes.Equal(got, e.data[9]) {
				t.Fatalf("export read after adoption: %v", err)
			}
			at, _ := e.q.starts()
			switch {
			case tt.jobRunning && len(at) != 0:
				t.Errorf("block-stream called %d times; want the running job followed", len(at))
			case !tt.jobRunning:
				lazyWait(t, "the restarted stream", func() bool { at, _ := e.q.starts(); return len(at) == 1 })
			}
			e.q.smu.Lock()
			conts, sockAtCont := e.q.conts, e.q.sockAtCont
			e.q.smu.Unlock()
			// A cont may race QEMU's client taking the connection and be sent
			// again; never before the export is bound.
			if tt.ioError != (conts >= 1) || (tt.ioError && !sockAtCont) {
				t.Errorf("cont %d times (socket bound then %t); want cont %t after the export", conts, sockAtCont, tt.ioError)
			}
			if !e.watch.alive() {
				t.Error("the adopted QEMU was stopped")
			}
		})
	}
}

// TestLazyAdoptionIOErrorNotReopened: a QEMU paused on io-error that does
// not resume within the wait (its NBD client never opens the export again,
// so every cont pauses it again) fails with "lazy export: ..." and its QEMU
// is killed; the other VM is adopted.
func TestLazyAdoptionIOErrorNotReopened(t *testing.T) {
	e := adoptSetup(t)
	e.q.attempt = 1
	e.q.status = "io-error"
	e.q.nbd = true
	e.reopenWait = 300 * time.Millisecond
	h2 := e.reopen(t, nil)
	vm := adoptGet(t, h2, maintTestID)
	if vm.State != nodev1.VMState_VM_STATE_FAILED || !strings.HasPrefix(vm.Error, "lazy export: ") || !strings.Contains(vm.Error, "did not resume") || !strings.Contains(vm.Error, "export reopened false") {
		t.Fatalf("lazy VM whose QEMU never reopened the export: %s %q; want FAILED lazy export: ... did not resume ... export reopened false", vm.State, vm.Error)
	}
	exited := make(chan struct{})
	go func() { _ = e.helper.Wait(); close(exited) }()
	select {
	case <-exited:
	case <-time.After(5 * time.Second):
		t.Error("the QEMU of the failed adoption still runs")
	}
	if plain := adoptGet(t, h2, e.plainID); plain.State != nodev1.VMState_VM_STATE_READY {
		t.Fatalf("the other VM: %s %q; want adopted READY", plain.State, plain.Error)
	}
}

// TestLazyAdoptionStaleEntryFailsThatVM: a non-socket at the socket's name
// fails the adoption of that VM only: FAILED "lazy export: ...", its QEMU
// killed, the entry untouched and nothing served; the other VM is adopted.
func TestLazyAdoptionStaleEntryFailsThatVM(t *testing.T) {
	e := adoptSetup(t)
	e.q.attempt = 1
	// The shutdown removes the socket; the "QEMU" then plants a file.
	h2 := e.reopen(t, func() {
		if err := os.WriteFile(e.sock, []byte("not a socket"), 0o600); err != nil {
			t.Fatal(err)
		}
	})
	vm := adoptGet(t, h2, maintTestID)
	if vm.State != nodev1.VMState_VM_STATE_FAILED || !strings.HasPrefix(vm.Error, "lazy export: ") || !strings.Contains(vm.Error, "not a socket") {
		t.Fatalf("lazy VM with a planted entry: %s %q; want FAILED lazy export: ... not a socket", vm.State, vm.Error)
	}
	// The helper is this test's child: its exit shows as a reapable zombie.
	exited := make(chan struct{})
	go func() { _ = e.helper.Wait(); close(exited) }()
	select {
	case <-exited:
	case <-time.After(5 * time.Second):
		t.Error("the QEMU of the failed adoption still runs")
	}
	if b, err := os.ReadFile(e.sock); err != nil || string(b) != "not a socket" {
		t.Errorf("the planted entry was touched: %q, %v", b, err)
	}
	if meta, err := h2.mg.store.ReadVM(maintTestID); err != nil || !strings.HasPrefix(meta.LastError, "lazy export: ") {
		t.Errorf("persisted error %q, %v", meta.LastError, err)
	}
	if plain := adoptGet(t, h2, e.plainID); plain.State != nodev1.VMState_VM_STATE_READY {
		t.Fatalf("the other VM: %s %q; want adopted READY", plain.State, plain.Error)
	}
}

// lazyAdoptJailed creates a jailed lazy VM (fake jail) whose vmLazy is then
// closed, as a node restart leaves it, and leaves a stale socket behind in
// the control directory. The attempt's record keeps the node's uid, so a
// peer from this test passes Allow once the socket is handed over.
func lazyAdoptJailed(t *testing.T) (*jailedHarness, *vm, string, *snapformat.Manifest) {
	t.Helper()
	store := &restoreTestStore{Store: memstore.New()}
	fj := newFakeJail(t)
	j := newJailedHarness(t, jailedOptions{jail: fj, configure: func(cfg *Config) {
		cfg.Store = store
		cfg.ChunkCacheBytes = MinLazyChunkCacheBytes
		cfg.Phase2 = &qemu.Phase2Support{QEMUVersion: "test"}
		cfg.ReadOrderWindow = MaxReadOrderWindow
	}})
	env := &restoreEnv{h: j.harness, store: store}
	key, man := env.manifest(t, 1, map[uint64][]byte{2: restoreChunkData(7)}, nil, nil)
	const id = "bx_jjazy333"
	if _, err := j.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: id, FromManifest: key, Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 1}}); err != nil {
		t.Fatalf("jailed lazy CreateVM: %v", err)
	}
	v := lazyVM(t, j.mg, id)
	j.mg.closeLazy(v, true)
	sock := filepath.Join(j.mg.store.VMDir(id), storage.ControlDirName, storage.LazySocketName)
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: sock, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	ln.SetUnlinkOnClose(false)
	ln.Close()
	if err := j.mg.resumeLazy(v); err != nil {
		t.Fatal(err)
	}
	return j, v, sock, man
}

// TestLazyAdoptionJailedOrder: the adopted jailed export unlinks the stale
// socket, binds a fresh one, hands exactly that O_PATH-validated inode to
// the attempt's recorded uid, and admits peers only after that handover
// returned: a peer connecting during it is refused.
func TestLazyAdoptionJailedOrder(t *testing.T) {
	j, v, sock, man := lazyAdoptJailed(t)
	stale, _ := lazySockID(t, sock)
	lazyPinInode(t, sock)
	rec, _ := j.mg.jail.Record(v.id)
	type call struct {
		id        jailer.LazySocketID
		uid       uint32
		refused   bool
		boundThen jailer.LazySocketID
	}
	var calls []call
	j.mg.lazyChown = func(s *jailer.LazySocket, uid uint32) error {
		bound, _ := lazySockID(t, sock)
		_, err := lazyReadChunk(t.Context(), sock, lazyOf(v), man, 2)
		calls = append(calls, call{jailer.LazySocketID{Dev: s.Dev(), Ino: s.Ino()}, uid, err != nil, bound})
		return nil
	}
	if err := j.mg.serveAdoptedLazy(t.Context(), v); err != nil {
		t.Fatalf("serveAdoptedLazy: %v", err)
	}
	if len(calls) != 1 {
		t.Fatalf("chown calls = %d, want 1", len(calls))
	}
	c := calls[0]
	if c.id == stale || c.id != c.boundThen || c.uid != rec.UID {
		t.Errorf("chown of %v (bound %v, stale %v) to uid %d; want the fresh socket to the attempt's uid %d", c.id, c.boundThen, stale, c.uid, rec.UID)
	}
	if !c.refused {
		t.Error("a peer was admitted before the socket was handed to the attempt")
	}
	if got, err := lazyReadChunk(t.Context(), sock, lazyOf(v), man, 2); err != nil || !bytes.Equal(got, restoreChunkData(7)) {
		t.Errorf("read after the handover: %v", err)
	}
}

// TestLazyAdoptionJailedChownFails: a failed handover fails the adoption
// with a "lazy export: " error and admits nobody.
func TestLazyAdoptionJailedChownFails(t *testing.T) {
	j, v, sock, man := lazyAdoptJailed(t)
	j.mg.lazyChown = func(*jailer.LazySocket, uint32) error { return errors.New("operation not permitted") }
	q := &adoptFakeQMP{lazyFakeQMP: &lazyFakeQMP{script: lazyRunning}, sock: sock, status: "running"}
	j.mg.lazyQMP = func(VMProcess) lazyQMP { return q }
	v.mu.Lock()
	proc := v.process
	v.mu.Unlock()
	err := j.mg.adoptLazy(t.Context(), v, proc)
	if err == nil || !strings.HasPrefix(err.Error(), "lazy export: ") || !strings.Contains(err.Error(), "operation not permitted") {
		t.Fatalf("adoptLazy with a failing handover = %v; want lazy export: ... operation not permitted", err)
	}
	if _, err := lazyReadChunk(t.Context(), sock, lazyOf(v), man, 2); err == nil {
		t.Error("a peer was admitted after a failed handover")
	}
	if at, _ := q.starts(); len(at) != 0 || q.conts != 0 {
		t.Error("the hydration went on after a failed handover")
	}
}

// TestLazyAdoptionKeepsHydrationTime: a node that died after lazy.json
// recorded the hydration and before vm.json did adopts the VM with the time
// of the hydration, not the VM's start, in the record and in vm.json.
func TestLazyAdoptionKeepsHydrationTime(t *testing.T) {
	e := adoptSetup(t)
	meta, err := e.h.mg.store.ReadVM(maintTestID)
	if err != nil || meta.HydratedAtUnixMs != 0 {
		t.Fatalf("vm.json before the restart: %+v, %v; want not hydrated", meta, err)
	}
	st, _, err := e.h.mg.store.ReadLazyState(maintTestID)
	if err != nil {
		t.Fatal(err)
	}
	started, at := meta.StartedAtUnixMs, meta.StartedAtUnixMs+5000
	st.Hydrated, st.HydratedAtUnixMs, st.ReadOrderFinal = true, at, true
	raw, err := lazy.MarshalState(st)
	if err != nil {
		t.Fatal(err)
	}
	h2 := e.reopen(t, func() {
		// After the shutdown, whose own last write says hydrating.
		if err := os.WriteFile(filepath.Join(e.h.mg.store.VMDir(maintTestID), "lazy.json"), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	})
	vm := adoptGet(t, h2, maintTestID)
	if h := vm.GetHydration(); vm.State != nodev1.VMState_VM_STATE_READY || vm.StartedAtUnixMs != started || !h.GetHydrated() || h.GetHydratedAtUnixMs() != at {
		t.Errorf("adopted: %s started %d hydration %+v; want READY, started %d, hydrated at %d", vm.State, vm.StartedAtUnixMs, h, started, at)
	}
	if meta, err := h2.mg.store.ReadVM(maintTestID); err != nil || meta.HydratedAtUnixMs != at {
		t.Errorf("vm.json hydrated at %d, %v; want %d", meta.HydratedAtUnixMs, err, at)
	}
}
