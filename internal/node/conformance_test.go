package node

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qmp"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
)

// The conformance tests run the frozen nodetest suite against the real
// Manager with a fake launcher and the real internal/guest Service on the
// host. The fake qcow2 disk is not connected to the guest HOME used by those
// host commands, so a Snapshot child would see an empty HOME rather than the
// saved data. Keep this host harness on the non-Snapshot subset:
//
//	BBRAFT_TEST_FAKE_NODETEST=1 go test ./internal/node \
//	  -run 'TestConformance(Direct|Link)/(Info|Lifecycle|UnknownSandbox|DeleteFences.*|Exec.*|PutFile.*|Output)$'
//
// The Environment group runs in a second invocation, without its
// NotInSnapshot case (it saves a snapshot and reads the copy's disk, which the
// fake does not back):
//
//	BBRAFT_TEST_FAKE_NODETEST=1 go test ./internal/node \
//	  -run 'TestConformance(Direct|Link)/Environment/(Apply|Revisions|Paths|Scrub|Largest|Errors|EndsWithStop|EndsWithReset|HoldIngress)$'
//
// The real full Snapshot conformance gate is KVM (BBRAFT_TEST_KVM=1 with a
// built image). Free space is injected here, so no large temporary filesystem
// is needed. The fence cases are part of the host non-Snapshot suite and must
// not be filtered out.
//
// Phase1.Stop and Phase2.Reset are set for the Output group's cases of them;
// their own groups stay with the KVM gate. Output/NodeRestart and
// Output/HostCrash are skipped by the suite: the fake QEMU lives in the test
// process and ends with it, so no VM is left for a next node process.
func requireFakeConformance(t *testing.T) {
	t.Helper()
	if os.Getenv("BBRAFT_TEST_FAKE_NODETEST") != "1" {
		t.Skip("host fake harness excludes Snapshot (fake disk does not back guest HOME); set BBRAFT_TEST_FAKE_NODETEST=1 and -run 'TestConformance(Direct|Link)/(Info|Lifecycle|UnknownSandbox|DeleteFences.*|Exec.*|PutFile.*|Output)$'; real Snapshot gate is KVM")
	}
}

// conformanceOptions is what both host runs select, for the node whose data
// directory is dataDir.
func conformanceOptions(dataDir string) nodetest.Options {
	return nodetest.Options{
		Phase1:      nodetest.Phase1{Stop: true},
		Phase2:      nodetest.Phase2{Reset: true},
		Phase4:      nodetest.Phase4{Output: true, Environment: true, Erase: true},
		Phase5:      nodetest.Phase5{Assign: true},
		PlantOrphan: erasePlantOrphan(dataDir),
		Traces:      eraseTracesOf(dataDir),
	}
}

// conformanceHarness is a node whose fake VMs have a power button and a reset
// line, and whose processes end with their VM's power-off or reset, as they do
// in a real one: the suite leaves some running, one of them writing without an
// end.
func conformanceHarness(t *testing.T) *harness {
	t.Helper()
	testTemp := filepath.Dir(t.TempDir())
	var reapers sync.WaitGroup
	t.Cleanup(reapers.Wait) // after the harness ended every fake QEMU
	var mu sync.Mutex
	var dataDir string      // the harness's, set before any VM exists
	var harnessRef *harness // likewise
	servers := map[*fakeProcess]*fakeQMPServer{}
	launcher := &fakeLauncher{}
	launcher.newProcess = func(cfg qemu.Config) (*fakeProcess, error) {
		p, srv := newFakeProcess(), startFakeQMP(t, "guest")
		mu.Lock()
		servers[p] = srv
		root := dataDir
		mu.Unlock()
		reap := func() {
			if err := conformanceReap(testTemp, root, cfg.WorkDir, syscall.Kill); err != nil {
				t.Errorf("processes of a fake VM: %v", err)
			}
		}
		srv.mu.Lock()
		srv.onPowerdown = func() { p.exit(nil) }
		srv.onReset = func() {
			reap()
			// The machine reset lost its RAM: the guest agent starts again,
			// with no environment.
			mu.Lock()
			h := harnessRef
			mu.Unlock()
			h.bootGuest(cfg)
		}
		srv.mu.Unlock()
		reapers.Go(func() {
			<-p.Done()
			reap()
		})
		return p, nil
	}
	launcher.wrapProcess = func(vp VMProcess) VMProcess {
		p := vp.(*fakeProcess)
		mu.Lock()
		srv := servers[p]
		mu.Unlock()
		client, err := qmp.Dial(t.Context(), srv.path, quietLog())
		if err != nil {
			t.Errorf("qmp dial: %v", err)
			return p
		}
		return &qmpFakeProcess{fakeProcess: p, client: client}
	}
	// The harness's guest is the real service, which has no SetHostname in
	// this tree's guest package yet: a stand-in answers it.
	h := newHarness(t, harnessOptions{baseGiB: 10, bootTimeout: 2 * time.Minute, launcher: launcher, wrapGuest: (&assignTestGuest{}).wrap})
	mu.Lock()
	dataDir = h.dataDir
	harnessRef = h
	mu.Unlock()
	return h
}

// conformanceBelow returns an error unless path is absolute and strictly below
// the absolute directory root.
func conformanceBelow(root, path string) error {
	if !filepath.IsAbs(root) || !filepath.IsAbs(path) {
		return fmt.Errorf("%q or %q is not absolute", root, path)
	}
	rel, err := filepath.Rel(root, path)
	if err != nil || rel == "." || !filepath.IsLocal(rel) {
		return fmt.Errorf("%q is not below %q", path, root)
	}
	return nil
}

// conformanceReap kills the processes that run in a fake VM's directory, also
// when it was removed under them. It picks them by their working directory, so
// a wrong workDir would reach processes that are not the test's: unless the
// node's dataDir is below the test's own temporary directory and workDir below
// dataDir, it kills nothing and returns an error.
func conformanceReap(testTemp, dataDir, workDir string, kill func(pid int, sig syscall.Signal) error) error {
	if err := conformanceBelow(os.TempDir(), testTemp); err != nil {
		return fmt.Errorf("refused to kill: test directory: %w", err)
	}
	if err := conformanceBelow(testTemp, dataDir); err != nil {
		return fmt.Errorf("refused to kill: data directory: %w", err)
	}
	if err := conformanceBelow(dataDir, workDir); err != nil {
		return fmt.Errorf("refused to kill: VM directory: %w", err)
	}
	prefix := filepath.Clean(workDir) + "/"
	for range 100 {
		found := false
		dirs, err := filepath.Glob("/proc/[0-9]*")
		if err != nil {
			return err
		}
		for _, dir := range dirs {
			cwd, err := os.Readlink(filepath.Join(dir, "cwd"))
			if err != nil || !strings.HasPrefix(cwd, prefix) {
				continue
			}
			if pid, err := strconv.Atoi(filepath.Base(dir)); err == nil && pid > 1 && pid != os.Getpid() {
				found = true
				_ = kill(pid, syscall.SIGKILL)
			}
		}
		if !found {
			return nil
		}
		time.Sleep(5 * time.Millisecond)
	}
	return fmt.Errorf("processes still run in %s", workDir)
}

// TestConformanceReap: only a VM's directory below the data directory below
// the test's own temporary directory is ever reaped. The kill that the test
// passes reaches its own process alone, so a broken check fails the test and
// harms nothing else.
func TestConformanceReap(t *testing.T) {
	dataDir := t.TempDir()
	testTemp := filepath.Dir(dataDir)
	outside := t.TempDir() // beside the data directory
	vmDir := filepath.Join(dataDir, "vms", "bx_test")
	for _, tc := range []struct {
		name                       string
		testTemp, dataDir, workDir string
		cwd                        string // where the live process runs
		reaped                     bool
	}{
		{"empty", testTemp, dataDir, "", vmDir, false},
		{"root", testTemp, dataDir, "/", vmDir, false},
		{"outside", testTemp, dataDir, outside, filepath.Join(outside, "home"), false},
		{"outside by dots", testTemp, dataDir, dataDir + "/../" + filepath.Base(outside), filepath.Join(outside, "home"), false},
		{"relative", testTemp, dataDir, "vms/bx_test", vmDir, false},
		{"data directory itself", testTemp, dataDir, dataDir, vmDir, false},
		{"name with the same start", testTemp, dataDir, dataDir + "x", filepath.Join(dataDir+"x", "home"), false},
		{"no data directory", testTemp, "", vmDir, filepath.Join(vmDir, "home"), false},
		{"root as data directory", testTemp, "/", vmDir, filepath.Join(vmDir, "home"), false},
		{"data directory outside the test", filepath.Join(testTemp, "other"), dataDir, vmDir, filepath.Join(vmDir, "home"), false},
		{"root as test directory", "/", dataDir, vmDir, filepath.Join(vmDir, "home"), false},
		{"VM directory", testTemp, dataDir, vmDir, filepath.Join(vmDir, "home"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.MkdirAll(tc.cwd, 0o755); err != nil {
				t.Fatal(err)
			}
			live := exec.Command("sleep", "60")
			live.Dir = tc.cwd
			if err := live.Start(); err != nil {
				t.Fatal(err)
			}
			exited := make(chan struct{})
			go func() { defer close(exited); _ = live.Wait() }()
			t.Cleanup(func() { _ = live.Process.Kill(); <-exited })

			var others int
			err := conformanceReap(tc.testTemp, tc.dataDir, tc.workDir, func(pid int, sig syscall.Signal) error {
				if pid != live.Process.Pid {
					others++
					return nil
				}
				return live.Process.Signal(sig)
			})
			if others > 0 {
				t.Errorf("it would have killed %d times processes that are not the test's", others)
			}
			if tc.reaped {
				if err != nil {
					t.Errorf("not reaped: %v", err)
				}
				select {
				case <-exited:
				case <-time.After(5 * time.Second):
					t.Error("the process in the VM's directory lives")
				}
				return
			}
			if err == nil {
				t.Error("not refused")
			}
			select {
			case <-exited:
				t.Error("the process was killed")
			case <-time.After(50 * time.Millisecond):
			}
		})
	}
}

func TestConformanceDirect(t *testing.T) {
	requireFakeConformance(t)
	h := conformanceHarness(t)
	client := startNodeClient(t, h)
	opts := conformanceOptions(h.dataDir)
	opts.FenceWatch = time.Second
	nodetest.Run(t, client, opts)
}

func TestConformanceLink(t *testing.T) {
	requireFakeConformance(t)
	h := conformanceHarness(t)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.DiscardHandler)
	hub := nodelink.NewHub(func(context.Context, nodelink.Hello) error { return nil }, log)
	hubCtx, hubCancel := context.WithCancel(context.Background())
	hubDone := make(chan struct{})
	go func() {
		_ = hub.Serve(hubCtx, ln)
		close(hubDone)
	}()
	t.Cleanup(func() {
		hubCancel()
		<-hubDone
	})

	srv := grpc.NewServer(nodelink.ServerOptions()...)
	h.mg.Register(srv)
	nodeCtx, nodeCancel := context.WithCancel(context.Background())
	nodeDone := make(chan struct{})
	go func() {
		_ = nodelink.Serve(nodeCtx, nodelink.DialConfig{
			Addr:       ln.Addr().String(),
			NodeID:     "node-test",
			Token:      "test-token",
			Log:        log,
			MinBackoff: 20 * time.Millisecond,
			MaxBackoff: 50 * time.Millisecond,
		}, srv)
		close(nodeDone)
	}()
	t.Cleanup(func() {
		nodeCancel()
		<-nodeDone
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	link, err := hub.Wait(ctx, "node-test")
	if err != nil {
		t.Fatalf("node never connected: %v", err)
	}
	nodetest.Run(t, link.Client, conformanceOptions(h.dataDir))
}
