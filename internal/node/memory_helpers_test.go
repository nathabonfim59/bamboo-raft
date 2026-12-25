package node

import (
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/memkey"
	"github.com/nathabonfim59/bamboo-raft/internal/memsnap"
	"github.com/nathabonfim59/bamboo-raft/internal/node/memhelper"
	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// memTestHelper is an in-process memory helper: keygen returns a test key
// pair, save opens the sealed key with it and seals the stream with memsnap,
// as the real helper does (which can't mlockall on every test host). Like
// memhelper.Run it takes and closes Source and Sink.
type memTestHelper struct {
	private, public []byte
	keyID           string

	mu    sync.Mutex
	saves int
	// keygenErr fails keygen; gate holds a save before it reads the stream.
	keygenErr error
	gate      chan struct{}
	entered   chan struct{}
	// loads counts load runs; onLoad runs first in each, before the helper
	// reads a byte (the resume tests' call record).
	loads  int
	onLoad func(spec memhelper.Spec)
}

func newMemTestHelper(t *testing.T) *memTestHelper {
	t.Helper()
	private, public, err := memkey.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	return &memTestHelper{private: private, public: public, keyID: memkey.KeyID(public)}
}

func (h *memTestHelper) run(ctx context.Context, spec memhelper.Spec) (memhelper.Result, error) {
	defer func() {
		if spec.Source != nil {
			spec.Source.Close()
		}
		if spec.Sink != nil {
			spec.Sink.Close()
		}
	}()
	switch spec.Mode {
	case memhelper.ModeKeygen:
		if h.keygenErr != nil {
			return memhelper.Result{}, h.keygenErr
		}
		return memhelper.Result{PublicKey: slices.Clone(h.public), KeyID: h.keyID}, nil
	case memhelper.ModeSave:
	case memhelper.ModeLoad:
		return h.load(ctx, spec)
	default:
		return memhelper.Result{}, &memhelper.HelperError{Code: memhelper.CodeInternal, Message: "mode"}
	}
	h.mu.Lock()
	h.saves++
	gate, entered := h.gate, h.entered
	h.mu.Unlock()
	if entered != nil {
		entered <- struct{}{}
	}
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return memhelper.Result{}, ctx.Err()
		}
	}
	// A cancelled run ends its read, as killing the real helper does.
	defer context.AfterFunc(ctx, func() { spec.Source.Close() })()
	if spec.KeyID != h.keyID {
		return memhelper.Result{}, &memhelper.HelperError{Code: memhelper.CodeNoKey, Message: "another key pair"}
	}
	key, err := memkey.Open(h.private, spec.SandboxID, spec.MemoryID, spec.SealedKey)
	if err != nil {
		return memhelper.Result{}, &memhelper.HelperError{Code: memhelper.CodeNoKey, Message: "the sealed key does not open"}
	}
	w, err := memsnap.NewWriter(spec.Sink, key, spec.Header, spec.Workers)
	if err != nil {
		return memhelper.Result{}, &memhelper.HelperError{Code: memhelper.CodeInternal, Message: err.Error()}
	}
	_, cerr := io.Copy(w, spec.Source)
	if err := errors.Join(w.Close(), cerr, spec.Sink.Sync()); err != nil {
		return memhelper.Result{}, &memhelper.HelperError{Code: memhelper.CodeIO, Message: err.Error()}
	}
	if ctx.Err() != nil {
		return memhelper.Result{}, ctx.Err()
	}
	return memhelper.Result{Size: w.Size()}, nil
}

// load is the helper's load: it opens the sealed key and writes the plain
// stream into the sink, refusing a key or a file that does not open as the
// real one does (CodeCorrupt).
func (h *memTestHelper) load(ctx context.Context, spec memhelper.Spec) (memhelper.Result, error) {
	h.mu.Lock()
	h.loads++
	onLoad := h.onLoad
	h.mu.Unlock()
	if onLoad != nil {
		onLoad(spec)
	}
	defer context.AfterFunc(ctx, func() { spec.Source.Close(); spec.Sink.Close() })()
	if spec.KeyID != h.keyID {
		return memhelper.Result{}, &memhelper.HelperError{Code: memhelper.CodeNoKey, Message: "another key pair"}
	}
	key, err := memkey.Open(h.private, spec.SandboxID, spec.MemoryID, spec.SealedKey)
	if err != nil {
		return memhelper.Result{}, &memhelper.HelperError{Code: memhelper.CodeCorrupt, Message: "the sealed key does not open"}
	}
	r, hdr, err := memsnap.NewReader(spec.Source, key, max(1, spec.Workers))
	if err != nil {
		return memhelper.Result{}, &memhelper.HelperError{Code: memhelper.CodeCorrupt, Message: "header"}
	}
	defer r.Close()
	if hdr.SandboxID != spec.SandboxID || hdr.MemoryID != spec.MemoryID {
		return memhelper.Result{}, &memhelper.HelperError{Code: memhelper.CodeCorrupt, Message: "another snapshot"}
	}
	n, err := io.Copy(spec.Sink, r)
	if err != nil {
		if errors.Is(err, memsnap.ErrCorrupt) {
			return memhelper.Result{}, &memhelper.HelperError{Code: memhelper.CodeCorrupt, Message: "authentication"}
		}
		return memhelper.Result{}, &memhelper.HelperError{Code: memhelper.CodeIO, Message: err.Error()}
	}
	return memhelper.Result{Size: uint64(n)}, nil
}

// loadCount is how many loads ran.
func (h *memTestHelper) loadCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.loads
}

func (h *memTestHelper) saveCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.saves
}

// The ways memTestQMP's migration ends.
const (
	memMigrateOK     = "ok"     // the whole payload, completed
	memMigrateFailed = "failed" // part of it, failed; QEMU lives
	memMigrateKilled = "killed" // part of it, failed, and QEMU dies
	memMigrateDead   = "dead"   // part of it, then QMP dies with QEMU
)

// memTestQMP is a scripted QEMU for the save: getfd keeps a copy of the
// descriptor, migrate writes the payload into it in the background, and
// query-migrate reports how that went.
type memTestQMP struct {
	payload []byte
	proc    *fakeProcess

	mu     sync.Mutex
	mode   string
	cmds   []string
	fd     *os.File
	status string
	dead   bool
	// bandwidth is the max-bandwidth migrate-set-parameters set, 0 if none.
	bandwidth int64
	// gate holds the migration stream until closed.
	gate chan struct{}
	// loaded is what the last incoming migration read; inMode makes it fail
	// (memMigrateFailed) even after a whole stream.
	loaded []byte
	inMode string
}

func (q *memTestQMP) Execute(_ context.Context, command string, args, result any) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.cmds = append(q.cmds, command)
	if q.dead {
		return errors.New("qmp: connection closed")
	}
	switch command {
	case "migrate-set-parameters":
		p, _ := args.(map[string]any)
		bw, ok := p["max-bandwidth"].(int)
		if !ok || len(p) != 1 {
			return fmt.Errorf("migrate-set-parameters %v", args)
		}
		q.bandwidth = int64(bw)
	case "migrate":
		if q.fd == nil {
			return errors.New("no fd")
		}
		q.status = "active"
		fd, mode, gate := q.fd, q.mode, q.gate
		q.fd = nil
		go q.stream(fd, mode, gate)
	case "migrate-incoming":
		p, _ := args.(map[string]any)
		if q.fd == nil || p["uri"] != "fd:"+loadFDName {
			return fmt.Errorf("migrate-incoming %v", args)
		}
		q.status = "active"
		fd, mode := q.fd, q.inMode
		q.fd = nil
		go q.receive(fd, mode)
	case "query-migrate":
		raw, _ := json.Marshal(map[string]any{"status": q.status})
		return json.Unmarshal(raw, result)
	case "closefd":
		if q.fd != nil {
			q.fd.Close()
			q.fd = nil
		}
	}
	return nil
}

func (q *memTestQMP) stream(fd *os.File, mode string, gate chan struct{}) {
	if gate != nil {
		<-gate
	}
	data := q.payload
	if mode != memMigrateOK {
		data = data[:len(data)/3]
	}
	_, _ = fd.Write(data) // a reader that went away ends the write
	fd.Close()
	q.mu.Lock()
	defer q.mu.Unlock()
	switch mode {
	case memMigrateOK:
		q.status = "completed"
	case memMigrateFailed:
		q.status = "failed"
	case memMigrateKilled:
		q.status = "failed"
		q.proc.exit(errors.New("killed"))
	case memMigrateDead:
		q.dead = true
		q.proc.exit(errors.New("killed"))
	}
}

// receive is QEMU's incoming migration: it reads the stream to its end and
// completes when it is QEMU's whole payload, as a real load would.
func (q *memTestQMP) receive(fd *os.File, mode string) {
	data, err := io.ReadAll(fd)
	fd.Close()
	q.mu.Lock()
	defer q.mu.Unlock()
	q.loaded = data
	switch {
	case err != nil, mode == memMigrateFailed, !slices.Equal(data, q.payload):
		q.status = "failed"
	default:
		q.status = "completed"
	}
}

func (q *memTestQMP) ExecuteWithFiles(_ context.Context, command string, _, _ any, files ...*os.File) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.cmds = append(q.cmds, command)
	if q.dead {
		return errors.New("qmp: connection closed")
	}
	if command != "getfd" || len(files) != 1 {
		return errors.New("unexpected command")
	}
	fd, err := unix.Dup(int(files[0].Fd()))
	if err != nil {
		return err
	}
	q.fd = os.NewFile(uintptr(fd), "qemu-migration")
	return nil
}

func (q *memTestQMP) commands() []string {
	q.mu.Lock()
	defer q.mu.Unlock()
	return slices.Clone(q.cmds)
}

func (q *memTestQMP) setMode(mode string) {
	q.mu.Lock()
	q.mode = mode
	q.mu.Unlock()
}

// memGuestState scripts the guest's PrepareSuspend and records Thaw.
type memGuestState struct {
	mu       sync.Mutex
	prepares []*guestv1.PrepareSuspendRequest
	thaws    []string
	err      error
	kvm      bool
	// resumed records each Resumed (the seed's length in place of the seed,
	// which the test checks apart); resumedErr fails it.
	resumed    []*guestv1.ResumedRequest
	seeds      [][]byte
	resumedErr error
	// resumedHang makes Resumed never answer; resumedCalls counts those calls.
	resumedHang  bool
	resumedCalls int
	// onResumed, if set, runs first in Resumed and fails it with its error.
	onResumed func(context.Context) error
	// pingErr fails Ping.
	pingErr error
}

func (s *memGuestState) wrap(real guestv1.GuestServer) guestv1.GuestServer {
	return &memTestGuest{GuestServer: real, st: s}
}

func (s *memGuestState) counts() (prepares, thaws int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.prepares), len(s.thaws)
}

// memTestGuest is a guest agent with a scripted PrepareSuspend.
type memTestGuest struct {
	guestv1.GuestServer
	st *memGuestState
}

func (g *memTestGuest) PrepareSuspend(_ context.Context, req *guestv1.PrepareSuspendRequest) (*guestv1.PrepareSuspendResponse, error) {
	g.st.mu.Lock()
	defer g.st.mu.Unlock()
	g.st.prepares = append(g.st.prepares, req)
	if g.st.err != nil {
		return nil, g.st.err
	}
	return &guestv1.PrepareSuspendResponse{LeaseToken: "memtest-token", KvmInUse: g.st.kvm, LeaseRemainingMs: uint64(req.GetLeaseMs())}, nil
}

func (g *memTestGuest) Ping(ctx context.Context, req *guestv1.PingRequest) (*guestv1.PingResponse, error) {
	g.st.mu.Lock()
	err := g.st.pingErr
	g.st.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return g.GuestServer.Ping(ctx, req)
}

func (g *memTestGuest) Resumed(ctx context.Context, req *guestv1.ResumedRequest) (*guestv1.ResumedResponse, error) {
	g.st.mu.Lock()
	onResumed := g.st.onResumed
	g.st.mu.Unlock()
	if onResumed != nil {
		if err := onResumed(ctx); err != nil {
			return nil, err
		}
	}
	g.st.mu.Lock()
	defer g.st.mu.Unlock()
	if g.st.resumedHang {
		// A guest that never answers: only the caller's bound ends the call.
		g.st.resumedCalls++
		g.st.mu.Unlock()
		<-ctx.Done()
		g.st.mu.Lock()
		return nil, ctx.Err()
	}
	g.st.seeds = append(g.st.seeds, slices.Clone(req.GetRandomSeed()))
	rec := &guestv1.ResumedRequest{LeaseToken: req.GetLeaseToken(), NowUnixNs: req.GetNowUnixNs(), Network: req.GetNetwork(), Hostname: req.GetHostname()}
	g.st.resumed = append(g.st.resumed, rec)
	if g.st.resumedErr != nil {
		return nil, g.st.resumedErr
	}
	return &guestv1.ResumedResponse{EnvironmentRevision: 7}, nil
}

func (g *memTestGuest) Thaw(_ context.Context, req *guestv1.ThawRequest) (*guestv1.ThawResponse, error) {
	g.st.mu.Lock()
	defer g.st.mu.Unlock()
	g.st.thaws = append(g.st.thaws, req.GetLeaseToken())
	return &guestv1.ThawResponse{}, nil
}

// memTestFaults is MemoryFaults over a table, each entry used once.
type memTestFaults struct {
	mu     sync.Mutex
	breaks map[string]string
}

func (f *memTestFaults) MemoryFault(id string, step MemoryStep) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := id + "/" + string(step)
	r := f.breaks[k]
	delete(f.breaks, k)
	return r
}

func (f *memTestFaults) set(id string, step MemoryStep, refused string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.breaks == nil {
		f.breaks = map[string]string{}
	}
	f.breaks[id+"/"+string(step)] = refused
}

// memConstRSS is a QEMU whose RSS has settled.
type memConstRSS struct{}

func (memConstRSS) RSS(int) (uint64, error) { return 1 << 30, nil }

// memEnv is one manager with memory snapshots on, its fakes, and a READY VM.
type memEnv struct {
	t      *testing.T
	h      *harness
	helper *memTestHelper
	q      *memTestQMP
	guest  *memGuestState
	faults *memTestFaults
	id     string
}

// memConfigure turns memory snapshots on with the env's fakes.
func (e *memEnv) memConfigure(cfg *Config) {
	cfg.MemorySnapshotsMax = 1 << 40
	cfg.memoryRun = e.helper.run
	cfg.memoryQMP = func(VMProcess) memoryQMP { return e.q }
	cfg.memoryRSS = memConstRSS{}
	cfg.memorySettle = rssSettle{max: time.Second, window: 10 * time.Millisecond, every: 2 * time.Millisecond}
	cfg.memoryFaults = e.faults
}

// memSetup builds a memEnv; configure runs after memConfigure.
func memSetup(t *testing.T, configure func(*Config)) *memEnv {
	t.Helper()
	payload := make([]byte, 3<<20+17)
	rand.Read(payload)
	e := &memEnv{
		t:      t,
		helper: newMemTestHelper(t),
		q:      &memTestQMP{payload: payload, mode: memMigrateOK},
		guest:  &memGuestState{},
		faults: &memTestFaults{},
	}
	e.h = newHarness(t, harnessOptions{
		wrapGuest: e.guest.wrap,
		configure: func(cfg *Config) {
			e.memConfigure(cfg)
			if configure != nil {
				configure(cfg)
			}
		},
	})
	e.id = e.create()
	return e
}

// create boots a VM and points the scripted QEMU at its process.
func (e *memEnv) create() string {
	e.t.Helper()
	id := ids.Sandbox()
	e.h.create(id, nil)
	e.q.mu.Lock()
	e.q.proc = e.h.launcher.lastProcess()
	e.q.mu.Unlock()
	return id
}

// key seals a fresh snapshot key for sandbox id to the test key pair.
func (e *memEnv) key(id string) (*nodev1.MemoryKey, []byte) {
	e.t.Helper()
	raw := make([]byte, memkey.KeySize)
	rand.Read(raw)
	mid := ids.New("mem_", 12)
	sealed, err := memkey.Seal(e.helper.public, id, mid, raw)
	if err != nil {
		e.t.Fatal(err)
	}
	return &nodev1.MemoryKey{MemoryId: mid, SealedKey: sealed, KeyId: e.helper.keyID}, raw
}

func (e *memEnv) suspend(id string, mk *nodev1.MemoryKey) *nodev1.VM {
	e.t.Helper()
	vm, err := e.h.mg.SuspendVM(e.t.Context(), &nodev1.SuspendVMRequest{SandboxId: id, Memory: mk, GraceSeconds: 1})
	if err != nil {
		e.t.Fatalf("SuspendVM: %v", err)
	}
	return vm
}

// memoryFiles lists the memory snapshot files of a VM.
func (e *memEnv) memoryFiles(id string) []string {
	e.t.Helper()
	files, err := filepath.Glob(filepath.Join(e.h.dataDir, "vms", id, "memory", "*.bbmem"))
	if err != nil {
		e.t.Fatal(err)
	}
	return files
}

// wantRefused requires a plain stop with reason and no file.
func (e *memEnv) wantRefused(vm *nodev1.VM, id, reason string) {
	e.t.Helper()
	if vm.State != nodev1.VMState_VM_STATE_STOPPED || vm.Memory != nil || vm.MemoryRefused != reason {
		e.t.Fatalf("SuspendVM = %s memory %v refused %q; want STOPPED without memory, refused %q", vm.State, vm.Memory, vm.MemoryRefused, reason)
	}
	if files := e.memoryFiles(id); len(files) != 0 {
		e.t.Fatalf("a refused suspend left %q", files)
	}
	meta, err := e.h.mg.store.ReadVM(id)
	if err != nil {
		e.t.Fatal(err)
	}
	if meta.Memory != nil || meta.MemoryRefused != reason || !meta.Stopped() {
		e.t.Fatalf("vm.json: memory %+v refused %q stopped %v", meta.Memory, meta.MemoryRefused, meta.Stopped())
	}
}

// openFile reads a memory snapshot file back with the plain key.
func memOpenFile(t *testing.T, path string, key []byte) (memsnap.Header, []byte) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	r, h, err := memsnap.NewReader(f, key, 1)
	if err != nil {
		t.Fatalf("memsnap.NewReader: %v", err)
	}
	defer r.Close()
	data, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read the snapshot: %v", err)
	}
	return h, data
}

// breakMemory is nodetest's BreakMemoryFunc over the table: the conformance
// run of the real node (Options.BreakMemory) passes it with the Manager's
// memoryFaults set to f.
func (f *memTestFaults) breakMemory(_ context.Context, _ *testing.T, sandboxID, step, refused string) error {
	f.set(sandboxID, MemoryStep(step), refused)
	return nil
}

var _ nodetest.BreakMemoryFunc = (&memTestFaults{}).breakMemory
