package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Real-KVM lazy restore lifecycle tests (P8), non-jailed launcher, memstore
// as the object store. Same gate as kvm_test.go:
//
//	BBRAFT_TEST_KVM=1 BBRAFT_TEST_IMAGE_DIR=/path/to/images/out \
//	  go test ./internal/node -run 'TestKVMLazy' -timeout 30m
//
// The source VM runs on its own manager (its own chunk cache), so the lazy
// node fetches every chunk from the store.
//
// Not under -race on a 16 GB machine: these tests hold about 2.3 GB of live
// Go heap (the memstore keeps the whole snapshot), and the race runtime adds
// about 9 GB outside the Go heap, which GOMEMLIMIT does not bound. The test
// process then reaches 13.5-14 GB RSS and the kernel's OOM killer ends it
// with no FAIL, panic or race line (exit 137). Without -race it peaks at
// about 4.5 GB. Run them without -race, as the KVM round scripts build
// node.test, or on a machine with well over 16 GB.

// lazyKVMStore wraps memstore: down fails every chunk read, delay slows
// each one (so the background copy does not finish before a test acts).
type lazyKVMStore struct {
	objstore.Store
	down  atomic.Bool
	delay atomic.Int64 // nanoseconds per chunk Get
}

func (s *lazyKVMStore) Get(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if strings.HasPrefix(key, "chunks/") {
		if d := time.Duration(s.delay.Load()); d > 0 {
			select {
			case <-time.After(d):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if s.down.Load() {
			return nil, errors.New("injected object store outage")
		}
	}
	return s.Store.Get(ctx, key, offset, length)
}

// lazyKVMEnv is a lazily restored VM whose source wrote big.bin (sum).
type lazyKVMEnv struct {
	imageDir string
	store    *lazyKVMStore
	dataDir  string
	cfg      func(*Config)
	log      *lazyKVMLog
	m        *Manager
	client   nodev1.NodeClient
	id       string
	sum      string
}

// lazyKVMSetup snapshots a source VM with a mib MiB random big.bin and
// restores it lazily on a second manager configured by cfg.
func lazyKVMSetup(t *testing.T, mib int, cfg func(*Config)) *lazyKVMEnv {
	t.Helper()
	imageDir := requireKVM(t)
	e := &lazyKVMEnv{imageDir: imageDir, store: &lazyKVMStore{Store: memstore.New()}, dataDir: t.TempDir(), cfg: cfg}
	src := newKVMManagerWith(t, imageDir, func(c *Config) { c.Store = e.store })
	srcClient := startNodeClient(t, &harness{mg: src})
	srcID := bitmapKVMCreate(t, src)
	e.sum = lazyKVMExec(t, srcClient, srcID, fmt.Sprintf("dd if=/dev/urandom of=/home/user/big.bin bs=1M count=%d conv=fsync status=none && sync && sha256sum /home/user/big.bin", mib))
	e.sum = strings.Fields(e.sum)[0]
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	g, err := src.SnapshotVM(ctx, &nodev1.SnapshotVMRequest{SandboxId: srcID, ChainId: uuid.NewV7().String()})
	if err != nil {
		t.Fatalf("SnapshotVM: %v", err)
	}
	if _, err := src.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: srcID}); err != nil {
		t.Fatalf("DeleteVM source: %v", err)
	}
	e.open(t)
	vm, err := e.m.CreateVM(ctx, &nodev1.CreateVMRequest{SandboxId: ids.Sandbox(), FromManifest: g.GetManifestKey(), Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 10}})
	if err != nil {
		t.Fatalf("lazy CreateVM: %v", err)
	}
	// open's cleanup deletes it.
	e.id = vm.GetSandboxId()
	if vm.GetHydration().GetHydrated() {
		t.Fatalf("lazy VM %s is hydrated at READY (%+v): nothing left to test mid-hydration", e.id, vm.GetHydration())
	}
	t.Logf("lazy VM %s at READY: hydration %+v", e.id, vm.GetHydration())
	return e
}

// open starts a manager over the lazy node's data directory (the first
// time, or again after a Shutdown: a node restart that adopts the VM).
func (e *lazyKVMEnv) open(t *testing.T) {
	t.Helper()
	cpuModel, allowHostCPU := kvmCPUOverride()
	c := Config{
		NodeID:              "kvm-lazy",
		DataDir:             e.dataDir,
		ImageDir:            e.imageDir,
		CPUModel:            cpuModel,
		AllowHostCPU:        allowHostCPU,
		Capacity:            &nodev1.Resources{Vcpus: 16, MemoryMib: 32 << 10, DiskGib: 200},
		BootTimeout:         2 * time.Minute,
		AllowUserNetworking: true,
		Store:               e.store,
		ChunkCacheBytes:     MinLazyChunkCacheBytes,
		// The command's default: the stream waits for the window, so at READY
		// only the boot reads and the readahead are local and big.bin is not.
		// (Zero would stream at once and a memstore restore hydrates during
		// boot, leaving nothing to restart, stop or cut off.)
		ReadOrderWindow: DefaultReadOrderWindow,
	}
	if e.log == nil {
		e.log = &lazyKVMLog{}
	}
	c.Log = slog.New(slog.NewTextHandler(e.log, &slog.HandlerOptions{Level: slog.LevelDebug}))
	if e.cfg != nil {
		e.cfg(&c)
	}
	m, err := New(t.Context(), c)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		// The newest manager owns the VM: delete it before Shutdown, which
		// leaves QEMU running for the next node to adopt. Cleanups run last
		// first, so after a reopen this one runs before the older manager's.
		if e.m == m && e.id != "" {
			pid := lazyKVMPID(m, e.id)
			start := time.Now()
			if _, err := m.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: e.id}); err != nil {
				// Z: exited but not reaped by its parent (in these tests the
				// test process itself, which started it as the first node);
				// D: QEMU stuck in the kernel.
				t.Errorf("cleanup: DeleteVM %s after %s: %v (its QEMU may outlive the test); QEMU pid %d %s, test pid %d\nnode log (tail):\n%s",
					e.id, time.Since(start).Round(time.Millisecond), err, pid, lazyKVMProcState(pid), os.Getpid(), e.log.tail(32<<10))
			} else {
				t.Logf("cleanup: DeleteVM %s took %s", e.id, time.Since(start).Round(time.Millisecond))
			}
		}
		_ = m.Shutdown(ctx)
	})
	if e.m == nil {
		// The first open: the node restores lazily only once it knows its
		// QEMU passes the gate. A reopen adopts the running lazy VM, which
		// needs no gate.
		lazyKVMWarmGate(t, m)
	}
	e.m, e.client = m, startNodeClient(t, &harness{mg: m})
}

// lazyKVMWarmGate makes m learn its QEMU's capabilities: an unjailed node
// knows the Phase 2 and lazy gates only after its first VM ran QEMU, and
// restores eagerly until then. It boots and deletes one plain VM, then
// requires Info.lazy_restore.
func lazyKVMWarmGate(t *testing.T, m *Manager) {
	t.Helper()
	if !m.lazyAvailable() {
		id := ids.Sandbox()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
		defer cancel()
		if _, err := m.CreateVM(ctx, &nodev1.CreateVMRequest{
			SandboxId: id, Resources: &nodev1.Resources{Vcpus: 1, MemoryMib: 1024, DiskGib: 10},
		}); err != nil {
			t.Fatalf("CreateVM to learn the QEMU gate: %v", err)
		}
		if _, err := m.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
			t.Fatalf("DeleteVM of the gate VM: %v", err)
		}
	}
	if !m.lazyAvailable() {
		t.Fatal("this node does not restore lazily (QEMU lazy gate or chunk cache)")
	}
}

// lazyKVMLog collects the lazy node's text log, across its restarts.
type lazyKVMLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *lazyKVMLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

// tail is the last n bytes of the log.
func (l *lazyKVMLog) tail(n int) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	b := l.buf.Bytes()
	return string(b[max(0, len(b)-n):])
}

// lazyKVMPID is the pid of VM id's QEMU on m, 0 if it has none.
func lazyKVMPID(m *Manager, id string) int {
	m.mu.Lock()
	v := m.vms[id]
	m.mu.Unlock()
	if v == nil {
		return 0
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.process == nil {
		return 0
	}
	return v.process.PID()
}

// lazyKVMProcState is "state S ppid P" from /proc/<pid>/stat, or why not.
func lazyKVMProcState(pid int) string {
	if pid <= 0 {
		return "(unknown)"
	}
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return fmt.Sprintf("(stat: %v)", err)
	}
	// The command name may hold spaces: the fields follow its last ')'.
	i := strings.LastIndex(string(b), ") ")
	if i < 0 {
		return fmt.Sprintf("(stat %q)", b)
	}
	f := strings.Fields(string(b)[i+2:])
	if len(f) < 2 {
		return fmt.Sprintf("(stat %q)", b)
	}
	return fmt.Sprintf("state %s ppid %s", f[0], f[1])
}

// restart shuts the manager down (QEMU keeps running), waits, and opens a
// new one that adopts the VM.
func (e *lazyKVMEnv) restart(t *testing.T, away time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	if err := e.m.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	time.Sleep(away)
	e.open(t)
}

func lazyKVMExec(t *testing.T, c nodev1.NodeClient, id, cmd string) string {
	t.Helper()
	res, err := nodetest.Exec(t.Context(), c, &nodev1.ExecRequest{SandboxId: id, Command: cmd, TimeoutSeconds: 600})
	if err != nil || res.Exit.GetExitCode() != 0 {
		t.Fatalf("guest %q: %+v, %v", cmd, res, err)
	}
	return res.Stdout
}

func (e *lazyKVMEnv) get(t *testing.T) *nodev1.VM {
	t.Helper()
	vm, err := e.m.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: e.id})
	if err != nil {
		t.Fatal(err)
	}
	return vm
}

func (e *lazyKVMEnv) waitHydrated(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Minute)
	for !e.get(t).GetHydration().GetHydrated() {
		if time.Now().After(deadline) {
			t.Fatalf("not hydrated: %+v", e.get(t).GetHydration())
		}
		time.Sleep(time.Second)
	}
}

// startReader starts a guest process that reads big.bin into its sum file.
func (e *lazyKVMEnv) startReader(t *testing.T) {
	t.Helper()
	if _, err := e.client.StartProcess(t.Context(), &nodev1.StartProcessRequest{
		SandboxId: e.id, ProcessId: 7, Command: "sha256sum /home/user/big.bin > /home/user/read.sum",
	}); err != nil {
		t.Fatalf("StartProcess: %v", err)
	}
}

// readerSum waits for the reader and returns the sum it wrote.
func (e *lazyKVMEnv) readerSum(t *testing.T) string {
	t.Helper()
	deadline := time.Now().Add(10 * time.Minute)
	for {
		p, err := e.client.GetProcess(t.Context(), &nodev1.GetProcessRequest{SandboxId: e.id, ProcessId: 7})
		if err != nil {
			t.Fatalf("GetProcess: %v", err)
		}
		if st := p.GetProcess().GetState(); st != nodev1.ProcessState_PROCESS_STATE_RUNNING {
			if ex := p.GetProcess().GetExit(); st != nodev1.ProcessState_PROCESS_STATE_EXITED || ex.ExitCode == nil || ex.GetExitCode() != 0 {
				t.Fatalf("guest reader ended %v with %+v", st, ex)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the guest reader never finished")
		}
		time.Sleep(time.Second)
	}
	return strings.Fields(lazyKVMExec(t, e.client, e.id, "cat /home/user/read.sum"))[0]
}

// TestKVMLazyRestartDuringHydration: the node restarts while the guest
// reads a file that is not local yet. Within reconnect-delay QEMU's NBD
// client reconnects to the re-served export and the read just waits; past
// it the reads fail, rerror=stop pauses the VM (io-error) and the adoption
// conts it once the export is back. Either way the data is right and the VM
// hydrates.
func TestKVMLazyRestartDuringHydration(t *testing.T) {
	for _, tc := range []struct {
		name      string
		reconnect uint32
		away      time.Duration
	}{
		{"within reconnect-delay", 60, 3 * time.Second},
		{"past reconnect-delay", 2, 10 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := lazyKVMSetup(t, 1024, func(c *Config) {
				c.LazyReconnectSeconds = tc.reconnect
				c.LazyFetchParallel = 1
			})
			e.store.delay.Store(int64(50 * time.Millisecond))
			e.startReader(t)
			time.Sleep(2 * time.Second)
			e.restart(t, tc.away)
			vm := e.get(t)
			if vm.GetState() != nodev1.VMState_VM_STATE_READY {
				t.Fatalf("adopted lazy VM: %s %q", vm.GetState(), vm.GetError())
			}
			e.store.delay.Store(0)
			if got := e.readerSum(t); got != e.sum {
				t.Fatalf("guest read across the restart: sha %s, want %s", got, e.sum)
			}
			e.waitHydrated(t)
		})
	}
}

// TestKVMLazyStoreOutage: a store outage shorter than -node.lazy-fetch-
// timeout only delays the guest's reads; a longer one fails the VM with
// "hydration: chunk <i>: ..." and keeps its disk.
func TestKVMLazyStoreOutage(t *testing.T) {
	const bound = 10 * time.Second
	t.Run("shorter", func(t *testing.T) {
		e := lazyKVMSetup(t, 1024, func(c *Config) {
			c.LazyFetchTimeout = bound
			c.LazyFetchParallel = 1
		})
		e.store.delay.Store(int64(50 * time.Millisecond))
		e.store.down.Store(true)
		e.startReader(t)
		time.Sleep(bound / 2)
		e.store.down.Store(false)
		e.store.delay.Store(0)
		if got := e.readerSum(t); got != e.sum {
			t.Fatalf("guest read across the outage: sha %s, want %s", got, e.sum)
		}
		if vm := e.get(t); vm.GetState() != nodev1.VMState_VM_STATE_READY {
			t.Fatalf("after a short outage: %s %q", vm.GetState(), vm.GetError())
		}
		e.waitHydrated(t)
	})
	t.Run("longer", func(t *testing.T) {
		e := lazyKVMSetup(t, 1024, func(c *Config) {
			c.LazyFetchTimeout = bound
			c.LazyFetchParallel = 1
		})
		e.store.delay.Store(int64(50 * time.Millisecond))
		e.store.down.Store(true)
		e.startReader(t)
		deadline := time.Now().Add(bound + 2*time.Minute)
		var vm *nodev1.VM
		for {
			vm = e.get(t)
			if vm.GetState() == nodev1.VMState_VM_STATE_FAILED {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("still %s after a long outage", vm.GetState())
			}
			time.Sleep(time.Second)
		}
		if !strings.HasPrefix(vm.GetError(), "hydration: chunk ") {
			t.Errorf("FAILED error %q; want hydration: chunk <i>: ...", vm.GetError())
		}
		e.store.down.Store(false)
		e.store.delay.Store(0)
		// The disk is kept: a stop and start continue the hydration.
		if _, err := e.m.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: e.id, GraceSeconds: 5}); err != nil {
			t.Fatalf("StopVM of the failed VM: %v", err)
		}
		if _, err := e.m.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: e.id}); err != nil {
			t.Fatalf("StartVM after the outage: %v", err)
		}
		if got := strings.Fields(lazyKVMExec(t, e.client, e.id, "sha256sum /home/user/big.bin"))[0]; got != e.sum {
			t.Fatalf("big.bin after the outage: sha %s, want %s", got, e.sum)
		}
		e.waitHydrated(t)
	})
}

// TestKVMLazyStopStartGrowth: StopVM mid-hydration, then StartVM with a
// larger disk: the overlay grows above the lazy layer's source size, QEMU
// accepts the graph, the data reads back and the VM hydrates.
func TestKVMLazyStopStartGrowth(t *testing.T) {
	e := lazyKVMSetup(t, 512, func(c *Config) { c.LazyFetchParallel = 1 })
	e.store.delay.Store(int64(50 * time.Millisecond))
	stopped, err := e.m.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: e.id, GraceSeconds: 10})
	if err != nil {
		t.Fatalf("StopVM during hydration: %v", err)
	}
	if stopped.GetHydration().GetHydrated() {
		t.Skip("hydrated before the stop")
	}
	e.store.delay.Store(0)
	vm, err := e.m.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: e.id, Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 12}})
	if err != nil {
		t.Fatalf("StartVM with a larger disk during hydration: %v", err)
	}
	if vm.GetResources().GetDiskGib() != 12 {
		t.Errorf("disk %d GiB, want 12", vm.GetResources().GetDiskGib())
	}
	if got := strings.Fields(lazyKVMExec(t, e.client, e.id, "sha256sum /home/user/big.bin"))[0]; got != e.sum {
		t.Fatalf("big.bin after the grown start: sha %s, want %s", got, e.sum)
	}
	e.waitHydrated(t)
	if got := strings.Fields(lazyKVMExec(t, e.client, e.id, "sha256sum /home/user/big.bin"))[0]; got != e.sum {
		t.Fatalf("big.bin after hydration: sha %s, want %s", got, e.sum)
	}
}
