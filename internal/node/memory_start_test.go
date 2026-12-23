package node

import (
	"context"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/nathabonfim59/bamboo-raft/internal/node/memhelper"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// memstartEnv is a node with one suspended VM, ready to be restarted.
type memstartEnv struct {
	*memEnv
	mk   *nodev1.MemoryKey
	size uint64
	logs *lazyKVMLog
}

// memstartSetup suspends one VM with memory snapshots on.
func memstartSetup(t *testing.T) *memstartEnv {
	t.Helper()
	e := memSetup(t, nil)
	mk, _ := e.key(e.id)
	vm := e.suspend(e.id, mk)
	if vm.Memory == nil {
		t.Fatalf("SuspendVM kept no memory: refused %q", vm.MemoryRefused)
	}
	return &memstartEnv{memEnv: e, mk: mk, size: vm.Memory.SizeBytes, logs: &lazyKVMLog{}}
}

// restart reopens the node on the same data directory; adjust runs after the
// env's memory fakes are configured.
func (e *memstartEnv) restart(adjust func(*Config)) *harness {
	e.t.Helper()
	h := stopStartReopen(e.t, e.h, "", func(cfg *Config) {
		e.memConfigure(cfg)
		cfg.Log = slog.New(slog.NewTextHandler(e.logs, nil))
		if adjust != nil {
			adjust(cfg)
		}
	}, nil)
	e.h = h
	return h
}

// edit rewrites the snapshot's record in vm.json while the node is down.
func (e *memstartEnv) edit(edit func(*storage.MemoryRecord)) {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := e.h.mg.Shutdown(ctx); err != nil {
		e.t.Fatal(err)
	}
	stopStartEditManifest(e.t, e.h, e.id, func(m *storage.VMMeta) { edit(m.Memory) })
}

// touchKeyFile makes a file where the helper keeps the private key.
func (e *memstartEnv) touchKeyFile() {
	e.t.Helper()
	p := filepath.Join(e.h.dataDir, memhelper.KeyFile)
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		e.t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte("not a key"), 0o600); err != nil {
		e.t.Fatal(err)
	}
}

func memstartKeygenFails(cfg *Config) {
	cfg.memoryRun = func(context.Context, memhelper.Spec) (memhelper.Result, error) {
		return memhelper.Result{}, &memhelper.HelperError{Code: memhelper.CodeHarden}
	}
}

// wantErased requires the VM to hold no snapshot, refused "version", no file
// and Info counting nothing.
func (e *memstartEnv) wantErased(h *harness) {
	e.t.Helper()
	got, err := h.mg.GetVM(e.t.Context(), &nodev1.GetVMRequest{SandboxId: e.id})
	if err != nil {
		e.t.Fatal(err)
	}
	// A node without the capability shows no Phase 5 field: vm.json has it.
	wantRefused := refusedVersion
	if !h.mg.memoryEnabled() {
		wantRefused = ""
	}
	if got.State != nodev1.VMState_VM_STATE_STOPPED || got.Memory != nil || got.MemoryRefused != wantRefused {
		e.t.Errorf("VM %s memory %v refused %q; want STOPPED, none, %q", got.State, got.Memory, got.MemoryRefused, refusedVersion)
	}
	if files := e.memoryFiles(e.id); len(files) != 0 {
		e.t.Errorf("memory files left: %q", files)
	}
	meta, err := h.mg.store.ReadVM(e.id)
	if err != nil || meta.Memory != nil || meta.MemoryRefused != refusedVersion {
		e.t.Errorf("vm.json: %+v, %v", meta, err)
	}
	info, err := h.mg.Info(e.t.Context(), &nodev1.InfoRequest{})
	if err != nil || info.MemorySnapshotBytes != 0 {
		e.t.Errorf("Info memory_snapshot_bytes %d, %v; want 0", info.GetMemorySnapshotBytes(), err)
	}
}

// TestMemoryStartVersionCheck: a restart erases the snapshot whose recorded
// QEMU version, machine type, CPU model or key id differs from the node's, and
// leaves one that matches untouched.
func TestMemoryStartVersionCheck(t *testing.T) {
	cases := []struct {
		name string
		edit func(*storage.MemoryRecord)
		// changed is the log field of the erase; "" means nothing changes.
		changed string
	}{
		{"Nothing", func(*storage.MemoryRecord) {}, ""},
		{"QEMUVersion", func(r *storage.MemoryRecord) { r.QEMUVersion = "other" }, changedQEMU},
		{"Machine", func(r *storage.MemoryRecord) { r.Machine = "pc-q35-0.1" }, changedMachine},
		{"CPUModel", func(r *storage.MemoryRecord) { r.CPUModel = "Other-Model" }, changedCPUModel},
		{"KeyID", func(r *storage.MemoryRecord) { r.KeyID = "0000000000000000" }, changedKeyID},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := memstartSetup(t)
			e.edit(tc.edit)
			h := e.restart(nil)
			if tc.changed == "" {
				got, err := h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: e.id})
				if err != nil || got.Memory.GetMemoryId() != e.mk.MemoryId || got.MemoryRefused != "" {
					t.Fatalf("an unchanged snapshot: %v, %v", got, err)
				}
				if len(e.memoryFiles(e.id)) != 1 {
					t.Fatal("the unchanged snapshot's file is gone")
				}
				info, err := h.mg.Info(t.Context(), &nodev1.InfoRequest{})
				if err != nil || info.MemorySnapshotBytes != e.size {
					t.Fatalf("Info bytes %d, %v; want %d", info.GetMemorySnapshotBytes(), err, e.size)
				}
				return
			}
			e.wantErased(h)
			log := e.logs.tail(1 << 20)
			if !strings.Contains(log, "changed="+tc.changed) {
				t.Errorf("no log line naming %s: %s", tc.changed, log)
			}
			if strings.Contains(log, string(e.mk.SealedKey)) {
				t.Error("the log holds the sealed key")
			}
		})
	}
}

// TestMemoryStartKeyReplaced: a node whose key pair is new (another public
// key, so another id) erases every snapshot it holds.
func TestMemoryStartKeyReplaced(t *testing.T) {
	e := memstartSetup(t)
	second := e.create()
	mk2, _ := e.key(second)
	e.suspend(second, mk2)
	fresh := newMemTestHelper(t)
	if fresh.keyID == e.helper.keyID {
		t.Fatal("two helpers made the same key id")
	}
	h := e.restart(func(cfg *Config) { cfg.memoryRun = fresh.run })
	e.wantErased(h)
	got, err := h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: second})
	if err != nil || got.Memory != nil || got.MemoryRefused != refusedVersion {
		t.Fatalf("the second VM: %v, %v", got, err)
	}
	info, err := h.mg.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil || info.MemoryKeyId != fresh.keyID || info.MemorySnapshotBytes != 0 {
		t.Fatalf("Info: %v, %v", info, err)
	}
	// The erased VM's next StartVM finds no snapshot.
	vm, err := h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: e.id, Memory: e.mk})
	if err != nil || vm.RestoredFrom != nodev1.RestoredFrom_RESTORED_FROM_DISK {
		t.Fatalf("StartVM: %v, %v", vm, err)
	}
}

// TestMemoryStartBudgetZero: a node restarted with the budget at 0 erases
// every snapshot.
func TestMemoryStartBudgetZero(t *testing.T) {
	e := memstartSetup(t)
	h := e.restart(func(cfg *Config) { cfg.MemorySnapshotsMax = 0 })
	e.wantErased(h)
	if !strings.Contains(e.logs.tail(1<<20), "changed="+changedBudget) {
		t.Error("no log line naming the budget")
	}
}

// TestMemoryStartKeygenFailed: the helper fails and the key file is still
// there: the snapshots stay, Info counts their bytes though the capability is
// off, one warning names the cause, DropMemory is UNIMPLEMENTED; the next
// start with a working helper drops the snapshot and its file is gone. With
// the key file missing the same failure erases them.
func TestMemoryStartKeygenFailed(t *testing.T) {
	t.Run("KeyFilePresent", func(t *testing.T) {
		e := memstartSetup(t)
		e.touchKeyFile()
		h := e.restart(memstartKeygenFails)
		got, err := h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: e.id})
		if err != nil || got.State != nodev1.VMState_VM_STATE_STOPPED || got.MemoryRefused != "" {
			t.Fatalf("GetVM: %v, %v", got, err)
		}
		if len(e.memoryFiles(e.id)) != 1 {
			t.Fatal("the snapshot's file was erased")
		}
		meta, err := h.mg.store.ReadVM(e.id)
		if err != nil || meta.Memory == nil || meta.Memory.MemoryID != e.mk.MemoryId || meta.MemoryRefused != "" {
			t.Fatalf("vm.json: %+v, %v", meta, err)
		}
		info, err := h.mg.Info(t.Context(), &nodev1.InfoRequest{})
		if err != nil || info.MemorySnapshots || info.MemorySnapshotBytes != e.size || info.MemoryKeyId != "" {
			t.Fatalf("Info: %v, %v; want off with %d bytes", info, err, e.size)
		}
		if n := strings.Count(e.logs.tail(1<<20), "level=WARN msg=\"node: memory snapshots are off because the memory key pair is unavailable"); n != 1 {
			t.Errorf("%d warnings, want 1", n)
		}
		_, err = h.mg.DropMemory(t.Context(), &nodev1.DropMemoryRequest{SandboxId: e.id})
		if status.Code(err) != codes.Unimplemented {
			t.Fatalf("DropMemory without the capability: %v", err)
		}
		if len(e.memoryFiles(e.id)) != 1 {
			t.Fatal("the file went with an UNIMPLEMENTED DropMemory")
		}

		// The helper works again: the snapshot is the node's again.
		h = e.restart(nil)
		info, err = h.mg.Info(t.Context(), &nodev1.InfoRequest{})
		if err != nil || !info.MemorySnapshots || info.MemorySnapshotBytes != e.size {
			t.Fatalf("Info after the helper came back: %v, %v", info, err)
		}
		res, err := h.mg.DropMemory(t.Context(), &nodev1.DropMemoryRequest{SandboxId: e.id})
		if err != nil || !res.Dropped {
			t.Fatalf("DropMemory: %v, %v", res, err)
		}
		if files := e.memoryFiles(e.id); len(files) != 0 {
			t.Fatalf("files after DropMemory: %q", files)
		}
	})
	t.Run("KeyFileMissing", func(t *testing.T) {
		e := memstartSetup(t)
		h := e.restart(memstartKeygenFails)
		e.wantErased(h)
		if !strings.Contains(e.logs.tail(1<<20), "changed="+changedKeyFile) {
			t.Error("no log line naming the key file")
		}
	})
}

// TestMemoryStartFinishesInterruptedErase: a crash after the file went and
// before the record did leaves a record without a file. With nothing else
// changed the record stays and a StartVM says "missing"; when a field also
// changed, the next start finishes the erase (record gone, "version").
func TestMemoryStartFinishesInterruptedErase(t *testing.T) {
	cut := func(e *memstartEnv) {
		e.edit(func(*storage.MemoryRecord) {})
		for _, f := range e.memoryFiles(e.id) {
			if err := os.Remove(f); err != nil {
				t.Fatal(err)
			}
		}
	}
	t.Run("StartSaysMissing", func(t *testing.T) {
		e := memstartSetup(t)
		cut(e)
		h := e.restart(nil)
		meta, err := h.mg.store.ReadVM(e.id)
		if err != nil || meta.Memory == nil {
			t.Fatalf("the record of a cut erase: %+v, %v", meta, err)
		}
		vm, err := h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: e.id, Memory: e.mk})
		if err != nil || vm.RestoredFrom != nodev1.RestoredFrom_RESTORED_FROM_DISK || vm.MemoryRefused != refusedMissing {
			t.Fatalf("StartVM with the file gone: %v, %v; want a disk boot refused %q", vm, err, refusedMissing)
		}
	})
	t.Run("NextStartFinishes", func(t *testing.T) {
		e := memstartSetup(t)
		cut(e)
		h := e.restart(func(cfg *Config) { cfg.QemuVersion = "newer" })
		e.wantErased(h)
	})
}

// memstartNode is a real node (KVM tests) that can restart on its data
// directory behind one client: the gRPC server is swapped under a client whose
// dialer follows it. It is nodetest's ReplaceMemoryKey for the real node.
type memstartNode struct {
	t     *testing.T
	build func(dataDir string) *Manager
	dir   string

	mu  sync.Mutex
	mg  *Manager
	srv *grpc.Server
	lis *bufconn.Listener
}

// memstartNodeStart builds the node and returns it with its client. build
// must not shut its node down at the end of the test (newKVMManagerUnowned):
// memstartNodeStart shuts down the node serving then, after the test's own
// cleanups, and a restart shuts the old node down itself.
func memstartNodeStart(t *testing.T, build func(dataDir string) *Manager) (*memstartNode, nodev1.NodeClient) {
	t.Helper()
	n := &memstartNode{t: t, build: build, dir: t.TempDir()}
	// Before the first node: it runs after every node's Shutdown and the
	// test's deletions (newKVMManagerWith leaves a set DataDir to us).
	kvmReapAtEnd(t, n.dir)
	// The end of whichever node serves last, registered before anything the
	// test registers (nodetest's and vbkvm's deletions), so those run first,
	// on a live node, even when the node was replaced meanwhile.
	t.Cleanup(func() {
		n.mu.Lock()
		mg, srv := n.mg, n.srv
		n.mu.Unlock()
		if srv != nil {
			srv.Stop()
		}
		if mg == nil {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := mg.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	n.serve()
	conn, err := grpc.NewClient("passthrough:///node",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			n.mu.Lock()
			lis := n.lis
			n.mu.Unlock()
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(nodelink.MaxResponseBytes)),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return n, nodev1.NewNodeClient(conn)
}

// serve builds a manager and serves it on a new listener.
func (n *memstartNode) serve() {
	n.t.Helper()
	mg := n.build(n.dir)
	lis := bufconn.Listen(4 << 20)
	srv := grpc.NewServer(grpc.MaxRecvMsgSize(4<<20), grpc.MaxSendMsgSize(nodelink.MaxResponseBytes))
	mg.Register(srv)
	go func() { _ = srv.Serve(lis) }()
	n.mu.Lock()
	n.mg, n.srv, n.lis = mg, srv, lis
	n.mu.Unlock()
}

// replaceKey restarts the node with its memory key file removed.
func (n *memstartNode) replaceKey(ctx context.Context) error {
	n.mu.Lock()
	mg, srv := n.mg, n.srv
	n.mu.Unlock()
	srv.Stop()
	if err := mg.Shutdown(ctx); err != nil {
		return err
	}
	if err := os.Remove(filepath.Join(n.dir, memhelper.KeyFile)); err != nil {
		return err
	}
	n.serve()
	return nil
}

// TestKVMMemoryKeyReplaced runs nodetest's Phase5/Memory group, KeyReplaced
// included, against the real node: ReplaceMemoryKey restarts it with the key
// file removed, so its helper makes a new pair. Needs the KVM variables
// (requireKVM).
func TestKVMMemoryKeyReplaced(t *testing.T) {
	imageDir := requireKVM(t)
	faults := &memTestFaults{}
	n, client := memstartNodeStart(t, func(dataDir string) *Manager {
		return newKVMManagerUnowned(t, imageDir, func(cfg *Config) {
			cfg.DataDir = dataDir
			cfg.MemorySnapshotsMax = 64 << 30
			cfg.memoryFaults = faults
		})
	})
	nodetest.Run(t, client, nodetest.Options{
		Resources:   &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 10},
		BootTimeout: 3 * time.Minute,
		Phase5:      nodetest.Phase5{Memory: true},
		BreakMemory: func(_ context.Context, _ *testing.T, id, step, refused string) error {
			faults.set(id, MemoryStep(step), refused)
			return nil
		},
		ReplaceMemoryKey: func(ctx context.Context, _ *testing.T, _ nodev1.NodeClient) error {
			return n.replaceKey(ctx)
		},
	})
}
