package node

// Helpers of the output KVM tests (output_kvm_test.go), prefix outk.
//
// A node process of its own: the test binary starts itself again with
// BBRAFT_TEST_NODE_CHILD set (TestMain dispatches to outkChildMain before
// flags are parsed), the child runs a Manager and serves nodev1.Node over
// nodelink to a hub in the test. The test kills that one pid with SIGKILL;
// QEMU has its own process group and keeps running, as it does for the
// real bbraft-node. A host crash kills the node and this test's own QEMUs by
// the pids their manifests record, cuts every journal to its synced position
// and starts the node with another boot id, bound over
// /proc/sys/kernel/random/boot_id in a private mount namespace of that
// process alone (no seam in production code).

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json/v2"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"log/slog"
	"math"
	mrand "math/rand/v2"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/node/outjournal"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	// outkChildEnv names the config file of a node child process.
	outkChildEnv = "BBRAFT_TEST_NODE_CHILD"
	outkNodeID   = "kvm-output"
	// outkToken is a fake link token: a test hub on the loopback only.
	outkToken = "outk-test-link-token"
)

// outkChildConfig is what the test hands to a node child process.
type outkChildConfig struct {
	DataDir  string `json:"dataDir"`
	ImageDir string `json:"imageDir"`
	Hub      string `json:"hub"`
}

// outkChildMain is the node child process: TestMain calls it when
// outkChildEnv is set. It returns the exit code.
func outkChildMain(cfgPath string) int {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	raw, err := os.ReadFile(cfgPath)
	if err != nil {
		log.Error("child config", "error", err)
		return 2
	}
	var cc outkChildConfig
	if err := json.Unmarshal(raw, &cc); err != nil {
		log.Error("child config", "error", err)
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	cpuModel, allowHost := kvmCPUOverride()
	m, err := New(ctx, Config{
		NodeID:              outkNodeID,
		DataDir:             cc.DataDir,
		ImageDir:            cc.ImageDir,
		CPUModel:            cpuModel,
		AllowHostCPU:        allowHost,
		Capacity:            &nodev1.Resources{Vcpus: 16, MemoryMib: 32 << 10, DiskGib: 200},
		BootTimeout:         2 * time.Minute,
		AllowUserNetworking: true, // the dev/test mode, as newKVMManagerWith
		Log:                 log,
	})
	if err != nil {
		log.Error("node", "error", err)
		return 1
	}
	srv := grpc.NewServer(nodelink.ServerOptions()...)
	m.Register(srv)
	serveErr := nodelink.Serve(ctx, nodelink.DialConfig{
		Addr: cc.Hub, NodeID: outkNodeID, Token: outkToken, Log: log,
		MinBackoff: 50 * time.Millisecond, MaxBackoff: 200 * time.Millisecond,
	}, srv)
	sctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := errors.Join(serveErr, m.Shutdown(sctx)); err != nil && !errors.Is(err, context.Canceled) {
		log.Error("node stop", "error", err)
		return 1
	}
	return 0
}

// outkLinkWait is how long a call of an outkFollow waits for a link.
const outkLinkWait = 2 * time.Minute

// outkFollow is a nodev1.NodeClient that calls the node over the hub's
// current link, so one client survives restarts of the node. A call made
// while the node is down waits for the next link, at most linkWait: a call
// without a deadline of its own would else wait until the test binary's limit,
// which hides what the tests before it found. An Exec without a deadline gets
// one (kvmBoundExec).
type outkFollow struct {
	hub    *nodelink.Hub
	nodeID string

	linkWait  time.Duration // 0: outkLinkWait
	execGrace time.Duration // 0: kvmExecGrace
}

// current returns the client of the node's link. Only the wait for it is
// bounded here: the call itself has the caller's ctx.
func (f *outkFollow) current(ctx context.Context) (nodev1.NodeClient, error) {
	bound := cmp.Or(f.linkWait, outkLinkWait)
	ctx, cancel := context.WithTimeoutCause(ctx, bound,
		fmt.Errorf("outk: %s: node %s had no link for %v", outkCallerOfCurrent(), f.nodeID, bound))
	defer cancel()
	for {
		link, err := f.hub.Wait(ctx, f.nodeID)
		if err != nil {
			return nil, err
		}
		select {
		case <-link.Done():
			// The hub has not noticed yet that this link is gone.
			select {
			case <-time.After(20 * time.Millisecond):
			case <-ctx.Done():
				return nil, context.Cause(ctx)
			}
		default:
			return link.Client, nil
		}
	}
}

// outkCallerOfCurrent names the NodeClient method that called current.
func outkCallerOfCurrent() string {
	pcs := make([]uintptr, 1)
	if runtime.Callers(3, pcs) == 0 { // Callers, this function, current
		return "unknown call"
	}
	frame, _ := runtime.CallersFrames(pcs).Next()
	_, name, _ := strings.CutLast(frame.Function, ".")
	return name
}

// outkNode is a node child process under test.
type outkNode struct {
	t        *testing.T
	hub      *nodelink.Hub
	hubAddr  string
	dataDir  string
	imageDir string
	tmp      string
	client   *outkFollow

	// bootFile is the boot id the child sees when nsErr is nil.
	bootFile string
	nsErr    error // why the child cannot run in a namespace of its own

	mu     sync.Mutex
	cmd    *exec.Cmd
	exited chan struct{}
	runs   int
	// sealed is set once the node runs in the namespace of a new boot id:
	// it can no longer be restarted with adoption.
	sealed bool
}

// newOutkNode starts a hub and the first node process, and registers the
// cleanup that deletes the VMs and ends every process of the test.
func newOutkNode(t *testing.T, imageDir string) *outkNode {
	t.Helper()
	n := &outkNode{t: t, imageDir: imageDir, tmp: t.TempDir(), dataDir: filepath.Join(t.TempDir(), "data")}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	n.hubAddr = ln.Addr().String()
	n.hub = nodelink.NewHub(func(_ context.Context, h nodelink.Hello) error {
		if h.NodeID != outkNodeID || h.Token != outkToken {
			return errors.New("unknown node or token")
		}
		return nil
	}, slog.New(slog.DiscardHandler))
	hubCtx, hubCancel := context.WithCancel(context.Background())
	hubDone := make(chan struct{})
	go func() {
		_ = n.hub.Serve(hubCtx, ln)
		close(hubDone)
	}()
	t.Cleanup(func() {
		hubCancel()
		<-hubDone
	})
	n.client = &outkFollow{hub: n.hub, nodeID: outkNodeID}
	n.bootFile = filepath.Join(n.tmp, "boot_id")
	n.nsErr = n.probeNamespace()
	if n.nsErr == nil {
		if err := os.WriteFile(n.bootFile, []byte(outkBootID()+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// Registered before the first start: whatever happens next, every process
	// of this test ends with it.
	t.Cleanup(n.cleanup)
	n.start()
	return n
}

// outkBootID returns a fresh boot id.
func outkBootID() string { return ids.Sandbox()[3:] + "-0000-0000-0000-000000000000" }

// probeNamespace checks that a child can run with a boot id of its own: a
// user and mount namespace, the boot id bound over the kernel's, and a
// process that is not root inside. It returns why not.
func (n *outkNode) probeNamespace() error {
	probe := filepath.Join(n.tmp, "probe_boot_id")
	const want = "11111111-2222-3333-4444-555555555555"
	if err := os.WriteFile(probe, []byte(want+"\n"), 0o600); err != nil {
		return err
	}
	out, err := exec.Command("unshare", outkNamespaceArgs(probe, "cat", "/proc/sys/kernel/random/boot_id")...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("unshare: %w: %s", err, strings.TrimSpace(string(out)))
	}
	if strings.TrimSpace(string(out)) != want {
		return fmt.Errorf("the bound boot id reads %q", strings.TrimSpace(string(out)))
	}
	return nil
}

// outkNamespaceArgs are the arguments of unshare that run argv in a private
// mount namespace with bootFile bound over the kernel's boot id, as the
// caller's uid and gid (the node refuses to run as root).
func outkNamespaceArgs(bootFile string, argv ...string) []string {
	script := `mount --bind "$1" /proc/sys/kernel/random/boot_id && shift && ` +
		`exec unshare -U --map-user="$1" --map-group="$2" -- "${@:3}"`
	return append([]string{"-Urm", "bash", "-c", script, "bash", bootFile, strconv.Itoa(os.Getuid()), strconv.Itoa(os.Getgid())}, argv...)
}

// outkLaunch builds the command that runs argv, in a user and mount namespace
// with the boot id of bootFile when inNS, otherwise as a plain child.
func outkLaunch(inNS bool, bootFile string, argv ...string) *exec.Cmd {
	if inNS {
		return exec.Command("unshare", outkNamespaceArgs(bootFile, argv...)...)
	}
	return exec.Command(argv[0], argv[1:]...)
}

// start runs a node child process in the test's own namespace and waits for
// its link.
func (n *outkNode) start() { n.startIn(false) }

// startIn is start, in a namespace of its own when inNS.
func (n *outkNode) startIn(inNS bool) {
	n.t.Helper()
	n.mu.Lock()
	n.runs++
	run := n.runs
	n.mu.Unlock()
	cfg, err := json.Marshal(outkChildConfig{DataDir: n.dataDir, ImageDir: n.imageDir, Hub: n.hubAddr})
	if err != nil {
		n.t.Fatal(err)
	}
	cfgPath := filepath.Join(n.tmp, "child.json")
	if err := os.WriteFile(cfgPath, cfg, 0o600); err != nil {
		n.t.Fatal(err)
	}
	self, err := os.Executable()
	if err != nil {
		n.t.Fatal(err)
	}
	// Only the start after a host crash runs in a namespace (for its boot id),
	// and then no QEMU is left to adopt: from a namespace that is a sibling of
	// the QEMU's creator the kernel refuses readlink of /proc/<pid>/exe, which
	// adoption needs. So every other start stays in the test's own namespace.
	cmd := outkLaunch(inNS, n.bootFile, self)
	cmd.Env = append(os.Environ(), outkChildEnv+"="+cfgPath)
	logf, err := os.Create(filepath.Join(n.tmp, fmt.Sprintf("node-%d.log", run)))
	if err != nil {
		n.t.Fatal(err)
	}
	cmd.Stderr, cmd.Stdout = logf, logf
	// Its own process group, so that nothing aimed at the test reaches it.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		logf.Close()
		n.t.Fatalf("node child: %v", err)
	}
	exited := make(chan struct{})
	n.mu.Lock()
	n.cmd, n.exited = cmd, exited
	n.mu.Unlock()
	go func() {
		_ = cmd.Wait()
		logf.Close()
		close(exited)
	}()
	outkWaitLink(n.t, n.client, exited, func() string { return n.logTail(run) })
}

// outkWaitLink waits for a node to answer Info through the link, retrying
// while an old link dies or the new one is not up. A closed exited means the
// node ended; tail says what it logged.
func outkWaitLink(t *testing.T, c nodev1.NodeClient, exited <-chan struct{}, tail func() string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	for {
		ictx, icancel := context.WithTimeout(ctx, time.Second)
		_, err := c.Info(ictx, &nodev1.InfoRequest{})
		icancel()
		if err == nil {
			return
		}
		select {
		case <-exited:
			t.Fatalf("the node process ended before its link came up:\n%s", tail())
		case <-ctx.Done():
			t.Fatalf("the node never connected (%v):\n%s", err, tail())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (n *outkNode) logTail(run int) string {
	b, _ := os.ReadFile(filepath.Join(n.tmp, fmt.Sprintf("node-%d.log", run)))
	return string(b[max(0, len(b)-4000):])
}

// kill sends SIGKILL to the node process, and only to it, and waits for it.
func (n *outkNode) kill() {
	n.t.Helper()
	n.mu.Lock()
	cmd, exited := n.cmd, n.exited
	n.mu.Unlock()
	if cmd == nil {
		return
	}
	_ = cmd.Process.Signal(syscall.SIGKILL)
	select {
	case <-exited:
	case <-time.After(30 * time.Second):
		n.t.Fatal("the killed node process did not end")
	}
}

// restart is nodetest.Options.RestartNode: the node process dies and a new one
// adopts the VMs.
func (n *outkNode) restart(_ context.Context, t *testing.T, _ nodev1.NodeClient) error {
	t.Helper()
	if n.sealed {
		t.Fatal("the node already runs in the namespace of its boot id, from which it cannot adopt a QEMU of a former process; HostCrash must be the last case of the group")
	}
	n.kill()
	n.start()
	return nil
}

// outkNamespaceRefusal decides what a host that refuses the namespace of the
// node's boot id means for HostCrash: with BBRAFT_TEST_REQUIRE_ALL=1 it is a
// failure, otherwise a skip that says why. It returns "" when err is nil.
func outkNamespaceRefusal(err error, requireAll bool) (fail bool, msg string) {
	if err == nil {
		return false, ""
	}
	return requireAll, fmt.Sprintf("a host crash needs a user and mount namespace for the node's boot id, which this host refuses: %v", err)
}

// crashHost is nodetest.Options.CrashHost: what a power loss leaves.
func (n *outkNode) crashHost(_ context.Context, t *testing.T, _ nodev1.NodeClient) error {
	t.Helper()
	if fail, msg := outkNamespaceRefusal(n.nsErr, os.Getenv("BBRAFT_TEST_REQUIRE_ALL") == "1"); msg != "" {
		if fail {
			t.Fatal(msg)
		}
		t.Skip(msg)
	}
	n.kill()
	outkKillQEMUs(t, n.dataDir)
	outkCutJournals(t, n.dataDir)
	if err := os.WriteFile(n.bootFile, []byte(outkBootID()+"\n"), 0o600); err != nil {
		return err
	}
	n.sealed = true
	n.startIn(true)
	return nil
}

// cleanup deletes the VMs through the API, then ends the node process and any
// QEMU of this test.
func (n *outkNode) cleanup() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	n.mu.Lock()
	running := n.cmd != nil && func() bool {
		select {
		case <-n.exited:
			return false
		default:
			return true
		}
	}()
	n.mu.Unlock()
	if running {
		if list, err := n.client.ListVMs(ctx, &nodev1.ListVMsRequest{}); err == nil {
			for _, vm := range list.GetVms() {
				_, _ = n.client.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: vm.GetSandboxId()})
			}
		}
	}
	n.kill()
	outkKillQEMUs(n.t, n.dataDir)
}

// outkQEMUPids returns the QEMU processes that the manifests of dataDir
// record and that are still the recorded ones (same start time). It never
// looks at names: a pid of another test is not in these manifests.
func outkQEMUPids(t testing.TB, dataDir string) []int {
	t.Helper()
	dirs, err := filepath.Glob(filepath.Join(dataDir, "vms", "*", "vm.json"))
	if err != nil {
		t.Fatal(err)
	}
	var pids []int
	for _, path := range dirs {
		raw, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		var meta storage.VMMeta
		if err := json.Unmarshal(raw, &meta); err != nil || meta.QEMU == nil || meta.QEMU.PID <= 1 {
			continue
		}
		if ticks, err := storage.ProcStartTicks(meta.QEMU.PID); err == nil && ticks == meta.QEMU.StartTicks {
			pids = append(pids, meta.QEMU.PID)
		}
	}
	return pids
}

// outkKillQEMUs kills the QEMUs of dataDir (outkQEMUPids) and waits for them.
func outkKillQEMUs(t testing.TB, dataDir string) {
	t.Helper()
	pids := outkQEMUPids(t, dataDir)
	for _, pid := range pids {
		_ = syscall.Kill(pid, syscall.SIGKILL)
	}
	deadline := time.Now().Add(30 * time.Second)
	for _, pid := range pids {
		for time.Now().Before(deadline) {
			if err := syscall.Kill(pid, 0); err != nil {
				break
			}
			// A zombie of ours counts as dead: it can't write any more.
			if b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat"); err == nil && bytes.Contains(b, []byte(") Z ")) {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

// outkCutJournals leaves every journal under dataDir as a host crash may:
// everything past the synced position is garbage. The position is the one the
// journal's state file holds, which the journal writes right after a sync
// completes and under the lock that also publishes the synced offsets to its
// collector (outjournal sync.go, saveLocked before notifyLocked), so no byte
// that a collector was sent lies past it. A journal with no state has nothing
// synced and every segment of it turns to garbage.
func outkCutJournals(t testing.TB, dataDir string) {
	t.Helper()
	root := filepath.Join(dataDir, outputDir)
	sandboxes, err := os.ReadDir(root)
	if errors.Is(err, fs.ErrNotExist) {
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	rng := mrand.New(mrand.NewPCG(1, 2))
	for _, sb := range sandboxes {
		cmds, err := os.ReadDir(filepath.Join(root, sb.Name()))
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range cmds {
			if err := outkCutJournal(filepath.Join(root, sb.Name(), c.Name()), sb.Name(), c.Name(), rng); err != nil {
				t.Fatalf("host crash of journal %s/%s: %v", sb.Name(), c.Name(), err)
			}
		}
	}
}

// outkSyncPosition reads the newest valid state slot of a journal: the
// segment number and the position in it up to which everything is synced.
// The layout is outjournal's state.go: two slots of 72 bytes, a sector apart,
// a CRC-32C seeded with the journal's ids.
func outkSyncPosition(dir, sandbox, command string) (seg uint32, pos int64, ok bool) {
	f, err := os.Open(filepath.Join(dir, "state"))
	if err != nil {
		return 0, 0, false
	}
	defer f.Close()
	castagnoli := crc32.MakeTable(crc32.Castagnoli)
	seed := crc32.Checksum([]byte(sandbox+"/"+command), castagnoli)
	var bestGen uint64
	for slot := range int64(2) {
		b := make([]byte, 72)
		if n, _ := f.ReadAt(b, slot*512); n != len(b) {
			continue
		}
		le := binary.LittleEndian
		if crc32.Update(seed, castagnoli, b[4:]) != le.Uint32(b) {
			continue
		}
		gen := le.Uint64(b[8:])
		sseg, spos := le.Uint64(b[32:]), le.Uint64(b[40:])
		if gen == 0 || gen <= bestGen || sseg > math.MaxUint32 || spos > math.MaxInt64 {
			continue
		}
		bestGen, seg, pos, ok = gen, uint32(sseg), int64(spos), sseg != 0
	}
	return seg, pos, ok
}

func outkCutJournal(dir, sandbox, command string, rng *mrand.Rand) error {
	syncSeg, syncPos, _ := outkSyncPosition(dir, sandbox, command)
	segs, err := filepath.Glob(filepath.Join(dir, "*.seg"))
	if err != nil {
		return err
	}
	for _, path := range segs {
		num, err := strconv.ParseUint(strings.TrimSuffix(filepath.Base(path), ".seg"), 10, 32)
		if err != nil {
			return fmt.Errorf("segment %s: %w", filepath.Base(path), err)
		}
		from := int64(0) // everything is lost
		switch {
		case uint32(num) < syncSeg:
			continue // synced as a whole
		case uint32(num) == syncSeg:
			from = syncPos
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if from >= int64(len(b)) {
			continue
		}
		for i := from; i < int64(len(b)); i++ {
			b[i] = byte(rng.UintN(255) + 1) // garbage, never zero
		}
		if err := os.WriteFile(path, b, 0o600); err != nil {
			return err
		}
	}
	return nil
}

// The NodeClient methods: each calls the current link.

func (f *outkFollow) Info(ctx context.Context, in *nodev1.InfoRequest, opts ...grpc.CallOption) (*nodev1.InfoResponse, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.Info(ctx, in, opts...)
}

func (f *outkFollow) CreateVM(ctx context.Context, in *nodev1.CreateVMRequest, opts ...grpc.CallOption) (*nodev1.VM, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.CreateVM(ctx, in, opts...)
}

func (f *outkFollow) GetVM(ctx context.Context, in *nodev1.GetVMRequest, opts ...grpc.CallOption) (*nodev1.VM, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.GetVM(ctx, in, opts...)
}

func (f *outkFollow) ListVMs(ctx context.Context, in *nodev1.ListVMsRequest, opts ...grpc.CallOption) (*nodev1.ListVMsResponse, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.ListVMs(ctx, in, opts...)
}

func (f *outkFollow) DeleteVM(ctx context.Context, in *nodev1.DeleteVMRequest, opts ...grpc.CallOption) (*nodev1.DeleteVMResponse, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.DeleteVM(ctx, in, opts...)
}

func (f *outkFollow) Exec(ctx context.Context, in *nodev1.ExecRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[nodev1.ExecEvent], error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return kvmBoundExec(ctx, in, cmp.Or(f.execGrace, kvmExecGrace), func(ctx context.Context) (grpc.ServerStreamingClient[nodev1.ExecEvent], error) {
		return c.Exec(ctx, in, opts...)
	})
}

func (f *outkFollow) PutFile(ctx context.Context, opts ...grpc.CallOption) (grpc.ClientStreamingClient[nodev1.PutFileRequest, nodev1.PutFileResponse], error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.PutFile(ctx, opts...)
}

func (f *outkFollow) SaveSnapshot(ctx context.Context, in *nodev1.SaveSnapshotRequest, opts ...grpc.CallOption) (*nodev1.Snapshot, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.SaveSnapshot(ctx, in, opts...)
}

func (f *outkFollow) DeleteSnapshot(ctx context.Context, in *nodev1.DeleteSnapshotRequest, opts ...grpc.CallOption) (*nodev1.DeleteSnapshotResponse, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.DeleteSnapshot(ctx, in, opts...)
}

func (f *outkFollow) StopVM(ctx context.Context, in *nodev1.StopVMRequest, opts ...grpc.CallOption) (*nodev1.VM, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.StopVM(ctx, in, opts...)
}

func (f *outkFollow) StartVM(ctx context.Context, in *nodev1.StartVMRequest, opts ...grpc.CallOption) (*nodev1.VM, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.StartVM(ctx, in, opts...)
}

func (f *outkFollow) StartProcess(ctx context.Context, in *nodev1.StartProcessRequest, opts ...grpc.CallOption) (*nodev1.Process, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.StartProcess(ctx, in, opts...)
}

func (f *outkFollow) GetProcess(ctx context.Context, in *nodev1.GetProcessRequest, opts ...grpc.CallOption) (*nodev1.ProcessOutput, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.GetProcess(ctx, in, opts...)
}

func (f *outkFollow) AttachProcess(ctx context.Context, in *nodev1.AttachProcessRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[nodev1.ProcessEvent], error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.AttachProcess(ctx, in, opts...)
}

func (f *outkFollow) KillProcess(ctx context.Context, in *nodev1.KillProcessRequest, opts ...grpc.CallOption) (*nodev1.KillProcessResponse, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.KillProcess(ctx, in, opts...)
}

func (f *outkFollow) ReadFile(ctx context.Context, in *nodev1.ReadFileRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[nodev1.ReadFileResponse], error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.ReadFile(ctx, in, opts...)
}

func (f *outkFollow) StatFile(ctx context.Context, in *nodev1.StatFileRequest, opts ...grpc.CallOption) (*nodev1.FileInfo, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.StatFile(ctx, in, opts...)
}

func (f *outkFollow) ListFiles(ctx context.Context, in *nodev1.ListFilesRequest, opts ...grpc.CallOption) (*nodev1.ListFilesResponse, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.ListFiles(ctx, in, opts...)
}

func (f *outkFollow) DeleteFile(ctx context.Context, in *nodev1.DeleteFileRequest, opts ...grpc.CallOption) (*nodev1.DeleteFileResponse, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.DeleteFile(ctx, in, opts...)
}

func (f *outkFollow) MakeDir(ctx context.Context, in *nodev1.MakeDirRequest, opts ...grpc.CallOption) (*nodev1.FileInfo, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.MakeDir(ctx, in, opts...)
}

func (f *outkFollow) MoveFile(ctx context.Context, in *nodev1.MoveFileRequest, opts ...grpc.CallOption) (*nodev1.MoveFileResponse, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.MoveFile(ctx, in, opts...)
}

func (f *outkFollow) ChmodFile(ctx context.Context, in *nodev1.ChmodFileRequest, opts ...grpc.CallOption) (*nodev1.FileInfo, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.ChmodFile(ctx, in, opts...)
}

func (f *outkFollow) AddSSHKey(ctx context.Context, in *nodev1.AddSSHKeyRequest, opts ...grpc.CallOption) (*nodev1.SSHAccess, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.AddSSHKey(ctx, in, opts...)
}

func (f *outkFollow) SnapshotVM(ctx context.Context, in *nodev1.SnapshotVMRequest, opts ...grpc.CallOption) (*nodev1.Generation, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.SnapshotVM(ctx, in, opts...)
}

func (f *outkFollow) ResetVM(ctx context.Context, in *nodev1.ResetVMRequest, opts ...grpc.CallOption) (*nodev1.VM, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.ResetVM(ctx, in, opts...)
}

func (f *outkFollow) OpenPort(ctx context.Context, opts ...grpc.CallOption) (grpc.BidiStreamingClient[nodev1.PortFrame, nodev1.PortFrame], error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.OpenPort(ctx, opts...)
}

func (f *outkFollow) GuestCalls(ctx context.Context, opts ...grpc.CallOption) (grpc.BidiStreamingClient[nodev1.GuestCallResult, nodev1.GuestCall], error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.GuestCalls(ctx, opts...)
}

func (f *outkFollow) PublishPort(ctx context.Context, in *nodev1.PublishPortRequest, opts ...grpc.CallOption) (*nodev1.PublishedPort, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.PublishPort(ctx, in, opts...)
}

func (f *outkFollow) UnpublishPort(ctx context.Context, in *nodev1.UnpublishPortRequest, opts ...grpc.CallOption) (*nodev1.UnpublishPortResponse, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.UnpublishPort(ctx, in, opts...)
}

func (f *outkFollow) EnsureDesktop(ctx context.Context, in *nodev1.EnsureDesktopRequest, opts ...grpc.CallOption) (*nodev1.Desktop, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.EnsureDesktop(ctx, in, opts...)
}

func (f *outkFollow) CollectOutput(ctx context.Context, opts ...grpc.CallOption) (grpc.BidiStreamingClient[nodev1.OutputAck, nodev1.OutputEvent], error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.CollectOutput(ctx, opts...)
}

func (f *outkFollow) ReadCommandOutput(ctx context.Context, in *nodev1.ReadCommandOutputRequest, opts ...grpc.CallOption) (*nodev1.ReadCommandOutputResponse, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.ReadCommandOutput(ctx, in, opts...)
}

func (f *outkFollow) ApplyEnvironment(ctx context.Context, in *nodev1.ApplyEnvironmentRequest, opts ...grpc.CallOption) (*nodev1.ApplyEnvironmentResponse, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.ApplyEnvironment(ctx, in, opts...)
}

func (f *outkFollow) ListProcesses(ctx context.Context, in *nodev1.ListProcessesRequest, opts ...grpc.CallOption) (*nodev1.ProcessList, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.ListProcesses(ctx, in, opts...)
}

func (f *outkFollow) SandboxStats(ctx context.Context, in *nodev1.SandboxStatsRequest, opts ...grpc.CallOption) (*nodev1.SandboxStatsResponse, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.SandboxStats(ctx, in, opts...)
}

func (f *outkFollow) EraseSandbox(ctx context.Context, in *nodev1.EraseSandboxRequest, opts ...grpc.CallOption) (*nodev1.EraseSandboxResponse, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.EraseSandbox(ctx, in, opts...)
}

func (f *outkFollow) DropChunks(ctx context.Context, in *nodev1.DropChunksRequest, opts ...grpc.CallOption) (*nodev1.DropChunksResponse, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.DropChunks(ctx, in, opts...)
}

func (f *outkFollow) SuspendVM(ctx context.Context, in *nodev1.SuspendVMRequest, opts ...grpc.CallOption) (*nodev1.VM, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.SuspendVM(ctx, in, opts...)
}

func (f *outkFollow) DropMemory(ctx context.Context, in *nodev1.DropMemoryRequest, opts ...grpc.CallOption) (*nodev1.DropMemoryResponse, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.DropMemory(ctx, in, opts...)
}

func (f *outkFollow) AssignVM(ctx context.Context, in *nodev1.AssignVMRequest, opts ...grpc.CallOption) (*nodev1.VM, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.AssignVM(ctx, in, opts...)
}

func (f *outkFollow) OpenInspector(ctx context.Context, in *nodev1.OpenInspectorRequest, opts ...grpc.CallOption) (*nodev1.Inspector, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.OpenInspector(ctx, in, opts...)
}

func (f *outkFollow) CloseInspector(ctx context.Context, in *nodev1.CloseInspectorRequest, opts ...grpc.CallOption) (*nodev1.CloseInspectorResponse, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.CloseInspector(ctx, in, opts...)
}

func (f *outkFollow) InspectTree(ctx context.Context, in *nodev1.InspectTreeRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[nodev1.InspectTreeResponse], error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.InspectTree(ctx, in, opts...)
}

func (f *outkFollow) InspectRead(ctx context.Context, in *nodev1.InspectReadRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[nodev1.InspectReadResponse], error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.InspectRead(ctx, in, opts...)
}

func (f *outkFollow) SearchFiles(ctx context.Context, in *nodev1.SearchFilesRequest, opts ...grpc.CallOption) (*nodev1.SearchFilesResponse, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.SearchFiles(ctx, in, opts...)
}

func (f *outkFollow) FindInFiles(ctx context.Context, in *nodev1.FindInFilesRequest, opts ...grpc.CallOption) (*nodev1.FindInFilesResponse, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.FindInFiles(ctx, in, opts...)
}

func (f *outkFollow) ReplaceInFiles(ctx context.Context, in *nodev1.ReplaceInFilesRequest, opts ...grpc.CallOption) (*nodev1.ReplaceInFilesResponse, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.ReplaceInFiles(ctx, in, opts...)
}

func (f *outkFollow) RemoveSSHKeys(ctx context.Context, in *nodev1.RemoveSSHKeysRequest, opts ...grpc.CallOption) (*nodev1.RemoveSSHKeysResponse, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.RemoveSSHKeys(ctx, in, opts...)
}

func (f *outkFollow) SetSSHIngress(ctx context.Context, in *nodev1.SetSSHIngressRequest, opts ...grpc.CallOption) (*nodev1.VM, error) {
	c, err := f.current(ctx)
	if err != nil {
		return nil, err
	}
	return c.SetSSHIngress(ctx, in, opts...)
}

// TestOutkCutJournals: the cut of a host crash never goes below what the
// journal had synced, which is all a collector is sent, and what is left after
// it recovers as a correct prefix that ends LOST.
func TestOutkCutJournals(t *testing.T) {
	boot := restartBoot(t)
	dataDir := t.TempDir()
	sandbox := ids.Sandbox()
	store, err := outjournal.Open(outjournal.Options{
		Dir: filepath.Join(dataDir, outputDir), MaxBytes: 1 << 30, MaxSandboxBytes: 1 << 28, BootID: boot, Log: quietLog(),
	})
	if err != nil {
		t.Fatal(err)
	}
	j, err := store.Create(outjournal.Spec{Sandbox: sandbox, Command: "cmd"})
	if err != nil {
		t.Fatal(err)
	}
	j.Start(time.Now())
	data := make([]byte, 300<<10)
	rng := mrand.New(mrand.NewPCG(3, 4))
	for i := range data {
		data[i] = byte(rng.UintN(256))
	}
	j.Append(outjournal.Stdout, data[:100<<10])
	waitFor(t, "the first part to be synced", func() bool { return j.Status().Synced[outjournal.Stdout] == 100<<10 })
	synced := j.Status().Synced[outjournal.Stdout]
	j.Append(outjournal.Stdout, data[100<<10:])
	crash := t.TempDir()
	if err := os.CopyFS(crash, os.DirFS(dataDir)); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	outkCutJournals(t, crash)

	after, err := outjournal.Open(outjournal.Options{
		Dir: filepath.Join(crash, outputDir), MaxBytes: 1 << 30, MaxSandboxBytes: 1 << 28, BootID: "the-next-boot", Log: quietLog(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer after.Close()
	r, ok := after.Get(sandbox, "cmd")
	if !ok {
		t.Fatal("the journal is gone")
	}
	end := r.End(outjournal.Stdout)
	if end < synced || end >= int64(len(data)) {
		t.Fatalf("the journal ends at %d after the crash; want %d up to %d, exclusive: the unsynced tail is gone", end, synced, len(data))
	}
	got, err := after.Read(sandbox, "cmd", outjournal.Stdout, 0, 1<<20)
	if err != nil || !bytes.Equal(got.Data, data[:len(got.Data)]) || int64(len(got.Data)) < synced {
		t.Fatalf("read after the crash: %d bytes, %v; want a prefix of %d bytes at least", len(got.Data), err, synced)
	}
	waitFor(t, "the end", func() bool { return r.Status().End != nil })
	if f := r.Status().End; f.GetStatus() != nodev1.CommandStatus_COMMAND_STATUS_LOST || !f.GetTruncated() {
		t.Errorf("end = %v, want LOST, truncated", f)
	}
}

// --- an in-process node that restarts ----------------------------------------

// outkInProc is a node in the test process that can be shut down and started
// again on the same data directory (QEMU keeps running, as at a restart), and
// serves over nodelink to a hub in the test.
type outkInProc struct {
	t         *testing.T
	imageDir  string
	dataDir   string
	configure func(*Config)
	hubAddr   string
	hub       *nodelink.Hub
	client    *outkFollow

	mu   sync.Mutex
	stop func()
}

// newOutkInProc starts the hub and the node.
func newOutkInProc(t *testing.T, imageDir string, configure func(*Config)) *outkInProc {
	t.Helper()
	n := &outkInProc{t: t, imageDir: imageDir, dataDir: t.TempDir(), configure: configure}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	n.hubAddr = ln.Addr().String()
	n.hub = nodelink.NewHub(func(_ context.Context, h nodelink.Hello) error {
		if h.NodeID != outkNodeID || h.Token != outkToken {
			return errors.New("unknown node or token")
		}
		return nil
	}, slog.New(slog.DiscardHandler))
	hubCtx, hubCancel := context.WithCancel(context.Background())
	hubDone := make(chan struct{})
	go func() {
		_ = n.hub.Serve(hubCtx, ln)
		close(hubDone)
	}()
	t.Cleanup(func() {
		hubCancel()
		<-hubDone
	})
	n.client = &outkFollow{hub: n.hub, nodeID: outkNodeID}
	t.Cleanup(n.shutdown)
	n.start()
	return n
}

func (n *outkInProc) start() {
	n.t.Helper()
	cpuModel, allowHost := kvmCPUOverride()
	cfg := Config{
		NodeID: outkNodeID, DataDir: n.dataDir, ImageDir: n.imageDir,
		CPUModel: cpuModel, AllowHostCPU: allowHost,
		Capacity:            &nodev1.Resources{Vcpus: 16, MemoryMib: 32 << 10, DiskGib: 200},
		BootTimeout:         2 * time.Minute,
		AllowUserNetworking: true,
		Log:                 slog.New(slog.DiscardHandler),
	}
	if n.configure != nil {
		n.configure(&cfg)
	}
	ctx, cancel := context.WithCancel(context.Background())
	m, err := New(ctx, cfg)
	if err != nil {
		cancel()
		n.t.Fatalf("New: %v", err)
	}
	srv := grpc.NewServer(nodelink.ServerOptions()...)
	m.Register(srv)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = nodelink.Serve(ctx, nodelink.DialConfig{
			Addr: n.hubAddr, NodeID: outkNodeID, Token: outkToken, Log: slog.New(slog.DiscardHandler),
			MinBackoff: 50 * time.Millisecond, MaxBackoff: 200 * time.Millisecond,
		}, srv)
	}()
	n.mu.Lock()
	n.stop = func() {
		cancel()
		<-done
		sctx, scancel := context.WithTimeout(context.Background(), time.Minute)
		defer scancel()
		if err := m.Shutdown(sctx); err != nil {
			n.t.Errorf("Shutdown: %v", err)
		}
	}
	n.mu.Unlock()
	outkWaitLink(n.t, n.client, nil, func() string { return "" })
}

func (n *outkInProc) shutdown() {
	n.mu.Lock()
	stop := n.stop
	n.stop = nil
	n.mu.Unlock()
	if stop != nil {
		stop()
	}
}

// restart is nodetest.Options.RestartNode: Shutdown, then New on the same data
// directory, which adopts the VMs.
func (n *outkInProc) restart(_ context.Context, t *testing.T, _ nodev1.NodeClient) error {
	t.Helper()
	n.shutdown()
	n.start()
	return nil
}

// --- what commands write, and what a server stores of it -----------------------

// outkBlock is 256 bytes that hold every byte value in an order of their own:
// zero bytes and bytes that are not UTF-8 among them.
func outkBlock(kind int) []byte {
	b := make([]byte, 256)
	for i := range b {
		switch kind {
		case 0:
			b[i] = byte(i)
		default:
			b[i] = byte(i*7 + 3)
		}
	}
	return b
}

// outkPattern is n bytes of the repeated block of a kind: what outkEmit makes
// a command write. It is the test's own generator, never the node's.
func outkPattern(kind, n int) []byte {
	blk := outkBlock(kind)
	out := make([]byte, 0, n)
	for len(out) < n {
		out = append(out, blk[:min(len(blk), n-len(out))]...)
	}
	return out
}

// outkEmit is shell text that writes outkPattern(kind, n) to stdout, or with
// redirect (">&2") elsewhere.
func outkEmit(kind, n int, redirect string) string {
	var esc strings.Builder
	for _, c := range outkBlock(kind) {
		fmt.Fprintf(&esc, `\%03o`, c)
	}
	return fmt.Sprintf(`b=$(mktemp); printf '%s' > "$b"; `+
		`for i in 1 2 3 4 5 6 7 8; do cat "$b" "$b" > "$b.2"; mv "$b.2" "$b"; done; `+
		`q=%d; r=%d; i=0; while [ $i -lt $q ]; do cat "$b"; i=$((i+1)); done %s; head -c $r "$b" %s; rm -f "$b"`,
		esc.String(), n/65536, n%65536, redirect, redirect)
}

// outkBoth writes n0 bytes of kind 0 to stdout and n1 of kind 1 to stderr at
// the same time.
func outkBoth(n0, n1 int) string {
	return "( " + outkEmit(0, n0, "") + " ) & ( " + outkEmit(1, n1, ">&2") + " ) & wait"
}

func outkCommandID() string { return ids.New("cmd_", 12) }

// outkCreate boots a VM and deletes it when the test ends.
func outkCreate(t *testing.T, c nodev1.NodeClient) string {
	t.Helper()
	id := ids.Sandbox()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	if _, err := c.CreateVM(ctx, &nodev1.CreateVMRequest{SandboxId: id, Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 10}}); err != nil {
		t.Fatalf("CreateVM: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if _, err := c.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
			t.Errorf("DeleteVM %s: %v", id, err)
		}
	})
	return id
}

// outkReadAll reads one stream of a command with ReadCommandOutput from offset
// 0 to its end. It fails on a gap.
func outkReadAll(t *testing.T, c nodev1.NodeClient, sandbox, command string, stream nodev1.OutputStream) (data []byte, size int64, done bool) {
	return outkReadAllAt(t, c, sandbox, command, stream)
}

// outkPages are the page sizes TestKVMOutputExact reads with: one byte per
// call on the first 64 KiB, 4095 bytes and the largest page (1 MiB) on
// everything.
var outkPages = []struct {
	limit uint32
	upTo  int // 0: the whole stream
}{{1, 64 << 10}, {4095, 0}, {1 << 20, 0}}

// outkReadPages reads a stream of a command from offset 0 in each page size
// of outkPages and wants exactly want (its first upTo bytes, for a bounded
// page size). Every page must start at the offset asked for, hold at least
// one byte and at most its limit. ended says whether the command has ended:
// then done comes with the page that reaches the end of want; while it runs,
// no page is done.
func outkReadPages(t *testing.T, c nodev1.NodeClient, sandbox, command string, stream nodev1.OutputStream, want []byte, ended bool, what string) {
	t.Helper()
	for _, p := range outkPages {
		end := len(want)
		if p.upTo > 0 {
			end = min(end, p.upTo)
		}
		var got []byte
		done := false
		for len(got) < end {
			off := int64(len(got))
			r, err := c.ReadCommandOutput(t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: sandbox, CommandId: command, Stream: stream, Offset: off, Limit: p.limit})
			if err != nil {
				t.Fatalf("%s: page %d at %d: %v", what, p.limit, off, err)
			}
			if r.GetOffset() != off || len(r.GetData()) == 0 || len(r.GetData()) > int(p.limit) {
				t.Fatalf("%s: page %d at %d answers %d bytes from %d", what, p.limit, off, len(r.GetData()), r.GetOffset())
			}
			if r.GetDone() && (!ended || off+int64(len(r.GetData())) != int64(len(want))) {
				t.Fatalf("%s: page %d at %d is done (ended %v, %d of %d bytes)", what, p.limit, off, ended, off+int64(len(r.GetData())), len(want))
			}
			got = append(got, r.GetData()...)
			done = r.GetDone()
		}
		outkWantBytes(t, fmt.Sprintf("%s in pages of %d", what, p.limit), got, want[:end])
		if ended && end == len(want) && !done {
			t.Errorf("%s: the last page of %d is not done", what, p.limit)
		}
	}
}

// outkReadAllAt is outkReadAll: the default page (1 MiB) from offset 0.
func outkReadAllAt(t *testing.T, c nodev1.NodeClient, sandbox, command string, stream nodev1.OutputStream) (data []byte, size int64, done bool) {
	t.Helper()
	for off := int64(0); ; {
		r, err := c.ReadCommandOutput(t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: sandbox, CommandId: command, Stream: stream, Offset: off})
		if err != nil {
			t.Fatalf("ReadCommandOutput %s %v at %d: %v", command, stream, off, err)
		}
		if r.GetOffset() != off {
			t.Fatalf("ReadCommandOutput %s %v at %d answers from %d: a gap", command, stream, off, r.GetOffset())
		}
		data = append(data, r.GetData()...)
		off += int64(len(r.GetData()))
		size, done = r.GetSize(), r.GetDone()
		if len(r.GetData()) == 0 {
			return data, size, done
		}
	}
}

func outkPoll(t *testing.T, limit time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// outkCmd is what a server stored of one command.
type outkCmd struct {
	started  bool
	data     [2][]byte // the bytes kept, per stream, in order
	end      [2]int64  // where each stream ends, gaps included
	gaps     [2][][2]int64
	finished *nodev1.OutputFinished
}

// outkServer is a model of the server's side of CollectOutput: it stores what
// arrives by offset, refuses a hole, and acknowledges what it holds. It
// survives the sessions: a command keeps its bytes from one stream to the
// next, as the server's database would.
type outkServer struct {
	mu     sync.Mutex
	cmds   map[string]*outkCmd
	drop   map[string]bool // acknowledge the end of these once they ended
	errors []string
}

func newOutkServer() *outkServer {
	return &outkServer{cmds: map[string]*outkCmd{}, drop: map[string]bool{}}
}

func outkKey(sandbox, command string) string { return sandbox + "/" + command }

// dropWhenDone makes the server acknowledge the end of a command, so that the
// node drops its journal.
func (s *outkServer) dropWhenDone(sandbox, command string) {
	s.mu.Lock()
	s.drop[outkKey(sandbox, command)] = true
	s.mu.Unlock()
}

// get returns a copy of what is stored of a command.
func (s *outkServer) get(sandbox, command string) (outkCmd, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.cmds[outkKey(sandbox, command)]
	if c == nil {
		return outkCmd{}, false
	}
	cp := *c
	for i := range cp.data {
		cp.data[i] = bytes.Clone(c.data[i])
		cp.gaps[i] = slices.Clone(c.gaps[i])
	}
	return cp, true
}

// failures returns what the model found wrong with the stream.
func (s *outkServer) failures() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.errors)
}

// waitFinished waits until the end of a command is stored.
func (s *outkServer) waitFinished(t *testing.T, sandbox, command string, limit time.Duration) outkCmd {
	t.Helper()
	var out outkCmd
	outkPoll(t, limit, "the end of "+command+" at the server", func() bool {
		c, ok := s.get(sandbox, command)
		out = c
		return ok && c.finished != nil
	})
	return out
}

func (s *outkServer) failLocked(format string, args ...any) {
	s.errors = append(s.errors, fmt.Sprintf(format, args...))
}

// apply stores one event and returns the acknowledgement for it.
func (s *outkServer) apply(ev *nodev1.OutputEvent) *nodev1.OutputAck {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := outkKey(ev.GetSandboxId(), ev.GetCommandId())
	c := s.cmds[key]
	if c == nil {
		c = &outkCmd{}
		s.cmds[key] = c
	}
	stream := func(st nodev1.OutputStream) int { return int(st) - 1 }
	switch e := ev.GetEvent().(type) {
	case *nodev1.OutputEvent_Started:
		c.started = true
		if e.Started.GetStdoutOffset() > c.end[0] || e.Started.GetStderrOffset() > c.end[1] {
			s.failLocked("%s starts at %d/%d, above what the server holds (%d/%d)", key,
				e.Started.GetStdoutOffset(), e.Started.GetStderrOffset(), c.end[0], c.end[1])
		}
	case *nodev1.OutputEvent_Chunk:
		i := stream(e.Chunk.GetStream())
		off, data := e.Chunk.GetOffset(), e.Chunk.GetData()
		switch {
		case i < 0 || i > 1:
			s.failLocked("%s: a chunk of stream %v", key, e.Chunk.GetStream())
		case off > c.end[i]:
			s.failLocked("%s stream %d: a chunk at %d after the server's %d: a hole", key, i, off, c.end[i])
		default:
			if skip := c.end[i] - off; skip > 0 {
				if skip > int64(len(data)) {
					skip = int64(len(data))
				}
				back := c.end[i] - off
				if back > int64(len(c.data[i])) {
					back = int64(len(c.data[i])) // across a gap: nothing to compare
				}
				tail := c.data[i][int64(len(c.data[i]))-back:]
				if int64(len(tail)) >= skip && !bytes.Equal(tail[:skip], data[:skip]) {
					s.failLocked("%s stream %d: bytes at %d repeated differently", key, i, off)
				}
				data = data[skip:]
			}
			c.data[i] = append(c.data[i], data...)
			c.end[i] += int64(len(data))
		}
	case *nodev1.OutputEvent_Gap:
		i := stream(e.Gap.GetStream())
		switch {
		case i < 0 || i > 1:
			s.failLocked("%s: a gap of stream %v", key, e.Gap.GetStream())
		case e.Gap.GetFrom() != c.end[i]:
			s.failLocked("%s stream %d: a gap from %d, the server holds %d", key, i, e.Gap.GetFrom(), c.end[i])
		default:
			c.gaps[i] = append(c.gaps[i], [2]int64{e.Gap.GetFrom(), e.Gap.GetTo()})
			c.end[i] = e.Gap.GetTo()
		}
	case *nodev1.OutputEvent_Finished:
		c.finished = e.Finished
		if e.Finished.GetStdoutBytes() != c.end[0] || e.Finished.GetStderrBytes() != c.end[1] {
			s.failLocked("%s ends at %d/%d, the server holds %d/%d", key,
				e.Finished.GetStdoutBytes(), e.Finished.GetStderrBytes(), c.end[0], c.end[1])
		}
	}
	return &nodev1.OutputAck{
		SandboxId: ev.GetSandboxId(), CommandId: ev.GetCommandId(),
		StdoutOffset: c.end[0], StderrOffset: c.end[1],
		Finished: c.finished != nil && s.drop[key],
	}
}

// outkSession is one CollectOutput stream of a server model.
type outkSession struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// collect opens CollectOutput and stores and acknowledges every event until
// stop, or until the node ends the stream.
func (s *outkServer) collect(t *testing.T, c nodev1.NodeClient) *outkSession {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	sess := &outkSession{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(sess.done)
		st, err := c.CollectOutput(ctx)
		if err != nil {
			return
		}
		for {
			ev, err := st.Recv()
			if err != nil {
				return
			}
			if err := st.Send(s.apply(ev)); err != nil {
				return
			}
		}
	}()
	return sess
}

// stop ends the stream and waits for its goroutine.
func (s *outkSession) stop() {
	s.cancel()
	<-s.done
}

// TestOutkNamespaceRefusal: a refused namespace fails HostCrash under
// BBRAFT_TEST_REQUIRE_ALL=1 and is a visible skip with the reason without it.
func TestOutkNamespaceRefusal(t *testing.T) {
	refused := errors.New("write failed /proc/self/uid_map")
	for _, tc := range []struct {
		name       string
		err        error
		requireAll bool
		fail       bool
		msg        bool
	}{
		{"allowed", nil, true, false, false},
		{"refused, all required", refused, true, true, true},
		{"refused", refused, false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fail, msg := outkNamespaceRefusal(tc.err, tc.requireAll)
			if fail != tc.fail || (msg != "") != tc.msg {
				t.Fatalf("fail %v msg %q", fail, msg)
			}
			if tc.msg && !strings.Contains(msg, "uid_map") {
				t.Errorf("the reason is missing from %q", msg)
			}
		})
	}
	// With the probe forced to fail, the hook itself skips (and so does not
	// pass) without the variable.
	t.Run("hook skips", func(t *testing.T) {
		t.Setenv("BBRAFT_TEST_REQUIRE_ALL", "")
		n := &outkNode{nsErr: refused}
		var skipped bool
		t.Run("inner", func(t *testing.T) {
			defer func() { skipped = t.Skipped() }()
			_ = n.crashHost(t.Context(), t, nil)
			t.Error("crashHost went on")
		})
		if !skipped {
			t.Error("crashHost did not skip")
		}
	})
}

// TestOutkChildAdoptsAcrossRestart: what the node child needs of a process a
// former child started, to adopt it, is readlink of /proc/<pid>/exe. From a
// plain restart it works; from a child in a namespace of its own, as every
// restart made before, the kernel refuses it. Needs no KVM.
func TestOutkChildAdoptsAcrossRestart(t *testing.T) {
	tmp := t.TempDir()
	bootFile := filepath.Join(tmp, "boot_id")
	if err := os.WriteFile(bootFile, []byte(outkBootID()+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	// run runs script as a child launched the given way.
	run := func(inNS bool, script string, args ...string) (string, error) {
		argv := append([]string{"bash", "-c", script, "bash"}, args...)
		out, err := outkLaunch(inNS, bootFile, argv...).CombinedOutput()
		return strings.TrimSpace(string(out)), err
	}
	// first starts a stand-in the first child leaves behind when it ends, in
	// a session of its own as QEMU is.
	first := func(inNS bool) int {
		t.Helper()
		out, err := run(inNS, `setsid sleep 120 </dev/null >/dev/null 2>&1 & p=$!; `+
			// setsid may fork first: wait until the process is the sleep.
			`until [[ $(readlink "/proc/$p/exe") == */sleep ]]; do sleep 0.02; done; echo $p`)
		if err != nil {
			t.Fatalf("first child: %v: %s", err, out)
		}
		pid, err := strconv.Atoi(out)
		if err != nil {
			t.Fatalf("first child printed %q", out)
		}
		t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
		return pid
	}
	t.Run("plain restart", func(t *testing.T) {
		pid := first(false)
		out, err := run(false, `readlink "/proc/$1/exe"`, strconv.Itoa(pid))
		if err != nil || !strings.HasSuffix(out, "sleep") {
			t.Fatalf("the second child reads the exe as %q, %v", out, err)
		}
	})
	t.Run("namespace of its own", func(t *testing.T) {
		if err := (&outkNode{tmp: tmp, bootFile: bootFile}).probeNamespace(); err != nil {
			t.Skipf("no namespace here: %v", err)
		}
		pid := first(true)
		out, err := run(true, `readlink "/proc/$1/exe"`, strconv.Itoa(pid))
		if err == nil {
			t.Fatalf("a second child in a namespace of its own reads the exe (%q): the way of starting it needs no change", out)
		}
	})
}
