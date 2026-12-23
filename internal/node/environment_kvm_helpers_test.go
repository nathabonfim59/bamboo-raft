package node

// Helpers of the environment KVM tests (environment_kvm_test.go): a node on the
// real tap network of network_kvm_test.go that can restart in its own process,
// the SSH commands a client outside the node would run, the scanners that look
// for a value in everything the node and the guest may have written, and the
// https git server the guests clone from. Prefix: envk.
//
// The node is a re-executed copy of this test binary (TestKVMEnvNodeHelper) in
// the topology's node namespace, as TestKVMNetworkNodeHelper is, with three
// differences: its object store is a memstore that mirrors every object to a
// directory the test reads, its log is at debug level, and a file in the
// control directory makes it shut its Manager down and start another one on
// the same data directory in the same process (a node restart under running
// VMs; killing the process would kill QEMU with the namespace).

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/hex"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"math/big"
	"net"
	"net/http"
	"net/http/cgi"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	nodenet "github.com/nathabonfim59/bamboo-raft/internal/node/net"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

const (
	// envkHelperEnv selects the re-executed node helper.
	envkHelperEnv = "BBRAFT_TEST_KVM_ENV_HELPER"
	// envkGitEnv selects the re-executed git server.
	envkGitEnv = "BBRAFT_TEST_KVM_ENV_GIT"
	// envkGitAddr is where the git server listens, in the client namespace,
	// which is the "internet" of the guests (203.0.113.0/24 is no blocked range).
	envkGitAddr = kvmNetClientText + ":8443"
)

// envkNodeConfig is the JSON passed to the node helper.
type envkNodeConfig struct {
	kvmNetNodeConfig
	// StoreDir receives a copy of every object of the object store.
	StoreDir string `json:"storeDir"`
	// ControlDir holds the files that restart the node (restart) and that say
	// it did (restarted).
	ControlDir string `json:"controlDir"`
}

// envkMirrorStore is a memstore that writes each object it takes to a file
// below dir, named by its key, and keeps the file after a delete: what the
// tests scan is everything that ever reached the store.
type envkMirrorStore struct {
	objstore.Store
	dir string
}

func (s *envkMirrorStore) PutIfAbsent(ctx context.Context, key string, r io.Reader, size int64) error {
	data, err := io.ReadAll(io.LimitReader(r, size+1))
	if err != nil {
		return fmt.Errorf("mirror store: read %s: %w", key, err)
	}
	if int64(len(data)) != size {
		return fmt.Errorf("mirror store: %s is %d bytes, want %d", key, len(data), size)
	}
	if err := s.Store.PutIfAbsent(ctx, key, bytes.NewReader(data), size); err != nil {
		return err
	}
	path := filepath.Join(s.dir, filepath.FromSlash(key))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("mirror store: %w", err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return fmt.Errorf("mirror store: %w", err)
	}
	return nil
}

// envkStartNode starts a network manager, a node Manager and the direct gRPC
// socket on cfg's data directory, as bbraft-node does at its start. The
// returned stop ends them in the opposite order and leaves the VMs running.
func envkStartNode(ctx context.Context, cfg envkNodeConfig, store objstore.Store, log *slog.Logger) (stop func(), err error) {
	netMgr, err := nodenet.New(nodenet.Config{
		Bridge:       kvmNetBridge,
		Prefix:       netip.MustParsePrefix(kvmNetPrefixText),
		Gateway:      netip.MustParseAddr(kvmNetGatewayText),
		Resolvers:    []netip.Addr{netip.MustParseAddr("1.1.1.1")},
		IngressAddr:  netip.MustParseAddr(kvmNetNodeAddrText),
		IngressIface: kvmNetIngressIface,
		SSHPorts:     nodenet.PortRange{Min: kvmNetSSHPortMin, Max: kvmNetSSHPortMax},
		RawPorts:     nodenet.PortRange{Min: 31000, Max: 31010},
		StateDir:     cfg.StateDir,
		PortMark:     DefaultPortMark,
	}, nodenet.Deps{Logger: log})
	if err != nil {
		return nil, fmt.Errorf("nodenet.New: %w", err)
	}
	if err := qemu.CheckHost(ctx, log); err != nil {
		netMgr.Close()
		return nil, fmt.Errorf("qemu.CheckHost: %w", err)
	}
	if err := netMgr.CheckHost(ctx); err != nil {
		netMgr.Close()
		return nil, fmt.Errorf("nodenet.CheckHost: %w", err)
	}
	cpuModel, allowHostCPU := kvmCPUOverride()
	instCtx, instCancel := context.WithCancel(ctx)
	mgr, err := New(instCtx, Config{
		NodeID:          cfg.NodeID,
		DataDir:         cfg.DataDir,
		ImageDir:        cfg.ImageDir,
		DefaultImage:    cfg.ImageID,
		CPUModel:        cpuModel,
		AllowHostCPU:    allowHostCPU,
		Capacity:        &nodev1.Resources{Vcpus: 16, MemoryMib: 32 << 10, DiskGib: 200},
		BootTimeout:     3 * time.Minute,
		Network:         netMgr,
		Store:           store,
		ChunkCacheBytes: 1 << 30,
		Log:             log,
	})
	if err != nil {
		instCancel()
		netMgr.Close()
		return nil, fmt.Errorf("New: %w", err)
	}
	srv := grpc.NewServer(nodelink.ServerOptions()...)
	mgr.Register(srv)
	_ = os.Remove(cfg.DirectSocket)
	lis, err := net.Listen("unix", cfg.DirectSocket)
	if err != nil {
		sctx, scancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer scancel()
		_ = mgr.Shutdown(sctx)
		instCancel()
		netMgr.Close()
		return nil, fmt.Errorf("listen: %w", err)
	}
	go func() { _ = srv.Serve(lis) }()
	return func() {
		srv.Stop()
		sctx, scancel := context.WithTimeout(context.Background(), time.Minute)
		defer scancel()
		if err := mgr.Shutdown(sctx); err != nil {
			log.Error("envk: Manager.Shutdown", "err", err)
		}
		instCancel()
		if err := netMgr.Close(); err != nil {
			log.Error("envk: nodenet.Close", "err", err)
		}
	}, nil
}

// TestKVMEnvNodeHelper is inert unless the root supervisor starts it in the
// node namespace (envkNewNode). It serves the node until its stdin ends and
// restarts it in process on request.
func TestKVMEnvNodeHelper(t *testing.T) {
	raw := os.Getenv(envkHelperEnv)
	if raw == "" {
		t.Skip("re-executed node helper; only run by the environment KVM tests")
	}
	var cfg envkNodeConfig
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		t.Fatalf("decode helper config: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_, _ = io.Copy(io.Discard, os.Stdin)
		cancel()
	}()
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	store := &envkMirrorStore{Store: memstore.New(), dir: cfg.StoreDir}
	stop, err := envkStartNode(ctx, cfg, store, log)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	restartFile := filepath.Join(cfg.ControlDir, "restart")
	restartedFile := filepath.Join(cfg.ControlDir, "restarted")
	kvmNetWriteReady(t, cfg.ReadyFile, kvmNetSelfReady(t))
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			stop()
			return
		case <-tick.C:
			if _, err := os.Stat(restartFile); err != nil {
				continue
			}
			if err := os.Remove(restartFile); err != nil {
				t.Fatalf("remove %s: %v", restartFile, err)
			}
			stop()
			if stop, err = envkStartNode(ctx, cfg, store, log); err != nil {
				t.Fatalf("restart: %v", err)
			}
			if err := os.WriteFile(restartedFile, nil, 0o600); err != nil {
				t.Fatalf("write %s: %v", restartedFile, err)
			}
		}
	}
}

// envkNode is a node on the real tap network, in a topology of its own.
type envkNode struct {
	tp     *kvmNetTopology
	cfg    envkNodeConfig
	client nodev1.NodeClient
	// key is the client's SSH identity (a private key file and its public half).
	keyPath, publicKey string
}

// envkRequire gates the environment KVM tests like the network acceptance
// (root, BBRAFT_TEST_KVM_NET=1, the image collection) and returns the image
// collection and the image the tests use.
func envkRequire(t *testing.T) (imageDir, imageID string) {
	t.Helper()
	return kvmNetRequireAcceptance(t)
}

// envkColdReadyWait is the readiness wait of a node helper whose images are
// read from a cold disk: before it is ready the node verifies every image of
// its collection (hashes every artifact, runs qemu-img), and the older image
// of TestKVMOldGuest, first read on a fresh test machine, took more than
// kvmNetReadyWait for that.
const envkColdReadyWait = 6 * time.Minute

// envkNewNode starts a node on imageID of imageDir in a topology of its own and
// connects to it. name is a short unique label of the topology.
func envkNewNode(t *testing.T, imageDir, imageID, name string) *envkNode {
	t.Helper()
	return envkNewNodeWithin(t, imageDir, imageID, name, kvmNetReadyWait)
}

// envkNewNodeWithin is envkNewNode with a readiness wait of its own. It logs
// the time the helper took to be ready and the node's "image verified" lines.
func envkNewNodeWithin(t *testing.T, imageDir, imageID, name string, readyWait time.Duration) *envkNode {
	t.Helper()
	tp := kvmNetNewTopology(t, name)
	tp.createNamespaces(t, true)
	base := tp.nodeConfig(imageDir, imageID, false)
	cfg := envkNodeConfig{
		kvmNetNodeConfig: base,
		StoreDir:         filepath.Join(tp.baseDir, "store"),
		ControlDir:       kvmNetMkdirTemp(t, "/tmp", "bbnet-ctl-"+name+"-", tp.uid, tp.gid),
	}
	t.Cleanup(func() { _ = os.RemoveAll(cfg.ControlDir) })
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("encode helper config: %v", err)
	}
	started := time.Now()
	p := tp.startContained(t, "TestKVMEnvNodeHelper", envkHelperEnv, string(raw), cfg.ReadyFile)
	ready := p.waitReadyWithin(t, cfg.ReadyFile, readyWait)
	t.Logf("node helper on image %s ready after %v (wait %v)", imageID, time.Since(started).Round(time.Millisecond), readyWait)
	envkLogVerified(t, p.logTail())
	tp.assertHelperIdentity(t, ready)
	n := &envkNode{tp: tp, cfg: cfg}
	n.client = tp.dialDirect(t, cfg.DirectSocket)
	tp.client = n.client
	n.keyPath, n.publicKey = kvmNetSSHKey(t, tp.workDir, tp.uid, tp.gid)
	return n
}

// envkLogVerified logs the node's "image verified" lines of log (what each
// image's check took) without their timestamps, so the round's log has them.
func envkLogVerified(t *testing.T, log string) {
	t.Helper()
	for line := range strings.Lines(log) {
		if _, rest, ok := strings.Cut(line, ` msg="image verified" `); ok {
			t.Logf("image verified: %s", strings.TrimSpace(rest))
		}
	}
}

// logPath is the node's log: debug level, from its first start.
func (n *envkNode) logPath() string {
	return filepath.Join(n.tp.baseDir, "TestKVMEnvNodeHelper.log")
}

// restart restarts the node in its process and waits until it answers again;
// it is a nodetest.RestartFunc.
func (n *envkNode) restart(ctx context.Context, t *testing.T, c nodev1.NodeClient) error {
	t.Helper()
	restarted := filepath.Join(n.cfg.ControlDir, "restarted")
	_ = os.Remove(restarted)
	if err := os.WriteFile(filepath.Join(n.cfg.ControlDir, "restart"), nil, 0o600); err != nil {
		return err
	}
	if err := envkWait(ctx, 3*time.Minute, "the node to restart", func() bool {
		_, err := os.Stat(restarted)
		return err == nil
	}); err != nil {
		return fmt.Errorf("%w\n%s", err, n.tp.helperTail())
	}
	return envkWait(ctx, 2*time.Minute, "the restarted node to answer", func() bool {
		cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		_, err := c.Info(cctx, &nodev1.InfoRequest{})
		return err == nil
	})
}

// envkWait polls cond every 200 ms until it holds, ctx ends or limit passes.
func envkWait(ctx context.Context, limit time.Duration, what string, cond func() bool) error {
	deadline := time.Now().Add(limit)
	for !cond() {
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out after %v waiting for %s", limit, what)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for %s: %w", what, context.Cause(ctx))
		case <-time.After(200 * time.Millisecond):
		}
	}
	return nil
}

// create boots a VM, tracks it for the topology's checks and deletes it when
// the test ends. hold makes it a VM with hold_ingress.
func (n *envkNode) create(t *testing.T, hold bool, env map[string]string) string {
	t.Helper()
	id := ids.Sandbox()
	n.tp.track(id)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	vm, err := n.client.CreateVM(ctx, &nodev1.CreateVMRequest{
		SandboxId: id, HoldIngress: hold, Env: env,
		Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 10},
	})
	if err != nil {
		t.Fatalf("CreateVM: %v\n%s", err, n.tp.helperTail())
	}
	if vm.GetState() != nodev1.VMState_VM_STATE_READY {
		t.Fatalf("CreateVM returned %s, want READY", vm.GetState())
	}
	t.Cleanup(func() { n.deleteVM(t, id) })
	return id
}

// deleteVM deletes id, once; a VM the test already deleted is not an error.
func (n *envkNode) deleteVM(t *testing.T, id string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if _, err := n.client.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
		t.Errorf("DeleteVM %s: %v", id, err)
		return
	}
	n.tp.untrack(id)
}

// envkAccess is how a client outside the node reaches one VM.
type envkAccess struct {
	ssh        *nodev1.SSHAccess
	knownHosts string
	port       string
}

// access adds the client's key to the VM and pins its host key.
func (n *envkNode) access(ctx context.Context, t *testing.T, id string) *envkAccess {
	t.Helper()
	a := kvmNetAddSSHKey(ctx, t, n.client, id, n.publicKey)
	known, _ := kvmNetWriteKnownHosts(t, n.tp.workDir, n.tp.uid, n.tp.gid, "envk-"+id, a.GetHost(), a.GetPort(), a.GetHostKey())
	return &envkAccess{ssh: a, knownHosts: known, port: strconv.Itoa(int(a.GetPort()))}
}

// envkSSHOptions are the options of every client command: the pinned host key,
// the one key, no prompt.
func (n *envkNode) sshOptions(a *envkAccess, portFlag string) []string {
	return []string{
		"-F", "/dev/null",
		"-i", n.keyPath,
		"-o", "IdentitiesOnly=yes",
		"-o", "BatchMode=yes",
		"-o", "StrictHostKeyChecking=yes",
		"-o", "UserKnownHostsFile=" + a.knownHosts,
		"-o", "GlobalKnownHostsFile=/dev/null",
		"-o", "ConnectTimeout=10",
		"-o", "UpdateHostKeys=no",
		portFlag, a.port,
	}
}

// envkResult is what a client command ended with.
type envkResult struct {
	Stdout, Stderr string
	Exit           int
}

// run runs name with args in the client namespace as the client user and
// returns what it printed and how it ended; only a failure to run it at all
// (not a non-zero exit) is an error.
func (n *envkNode) run(t *testing.T, name string, args []string, stdin []byte) envkResult {
	t.Helper()
	stdout, stderr, err := n.tp.runAsNode(t, name, args, stdin)
	res := envkResult{Stdout: stdout, Stderr: stderr}
	if err != nil {
		exitErr, ok := errors.AsType[*exec.ExitError](err)
		if !ok {
			t.Fatalf("%s: %v\n%s", name, err, stderr)
		}
		res.Exit = exitErr.ExitCode()
	}
	return res
}

// sshCommand is `ssh user@host command`; tty forces a terminal (-tt) and stdin
// is what the command reads.
func (n *envkNode) sshCommand(t *testing.T, a *envkAccess, tty bool, command string, stdin string) envkResult {
	t.Helper()
	args := n.sshOptions(a, "-p")
	args = append(args, "-o", "PasswordAuthentication=no", "-o", "KbdInteractiveAuthentication=no")
	if tty {
		args = append(args, "-tt")
	}
	args = append(args, a.ssh.GetUser()+"@"+a.ssh.GetHost())
	if command != "" {
		args = append(args, command)
	}
	var in []byte
	if stdin != "" || tty {
		in = []byte(stdin)
	}
	return n.run(t, "ssh", args, in)
}

// scpGet copies remote to the local path, in sftp mode or (legacy) with -O.
func (n *envkNode) scpGet(t *testing.T, a *envkAccess, legacy bool, remote, local string) {
	t.Helper()
	args := []string{}
	if legacy {
		args = append(args, "-O")
	}
	args = append(args, n.sshOptions(a, "-P")...)
	args = append(args, a.ssh.GetUser()+"@"+a.ssh.GetHost()+":"+remote, local)
	if res := n.run(t, "scp", args, nil); res.Exit != 0 {
		t.Fatalf("scp (legacy %v) of %s: exit %d: %s", legacy, remote, res.Exit, res.Stderr)
	}
}

// sftpGet copies remote to the local path with sftp.
func (n *envkNode) sftpGet(t *testing.T, a *envkAccess, remote, local string) {
	t.Helper()
	args := n.sshOptions(a, "-P")
	args = append(args, "-b", "-", a.ssh.GetUser()+"@"+a.ssh.GetHost())
	if res := n.run(t, "sftp", args, fmt.Appendf(nil, "get %s %s\n", remote, local)); res.Exit != 0 {
		t.Fatalf("sftp get of %s: exit %d: %s", remote, res.Exit, res.Stderr)
	}
}

// dialSSH is the nodetest.DialSSHFunc of this network (kvmNetTopology.dialSSH).
func (n *envkNode) dialSSH(ctx context.Context, t *testing.T, access *nodev1.SSHAccess) error {
	return n.tp.dialSSH(ctx, t, access)
}

// dialSSH is the nodetest.DialSSHFunc of a real tap network: one TCP
// connection to the endpoint from the client namespace, through the node's
// real ingress, that must be answered with the sshd's identification string
// within 5 s. The unjailed environment tests, the network acceptance and the
// jailed acceptance share it.
func (tp *kvmNetTopology) dialSSH(_ context.Context, t *testing.T, access *nodev1.SSHAccess) error {
	t.Helper()
	script := `exec 3<>"/dev/tcp/$1/$2" || exit 3; IFS= read -r -t 5 line <&3 || exit 4; printf '%s' "$line"`
	stdout, stderr, err := tp.runAsNode(t, "timeout", []string{"8", "bash", "-c", script, "dial",
		access.GetHost(), strconv.Itoa(int(access.GetPort()))}, nil)
	if err != nil {
		return fmt.Errorf("no identification from %s:%d: %w (%s)", access.GetHost(), access.GetPort(), err, strings.TrimSpace(stderr))
	}
	if !strings.HasPrefix(stdout, "SSH-") {
		return fmt.Errorf("%s:%d answered %q, not an identification", access.GetHost(), access.GetPort(), stdout)
	}
	return nil
}

// envkSession is a login shell over SSH that stays open: lines go to its
// stdin, output comes back through a reader. It ends with the test.
type envkSession struct {
	cmd   *exec.Cmd
	stdin io.WriteCloser
	mu    sync.Mutex
	out   bytes.Buffer
	done  chan struct{}
}

// session opens `ssh -tt` to the VM, as a developer's terminal does.
func (n *envkNode) session(t *testing.T, a *envkAccess) *envkSession {
	t.Helper()
	args := []string{"netns", "exec", n.tp.clientNS, "setpriv",
		"--reuid=" + strconv.Itoa(n.tp.uid), "--regid=" + strconv.Itoa(n.tp.gid), "--init-groups", "--", "ssh"}
	args = append(args, n.sshOptions(a, "-p")...)
	args = append(args, "-tt", a.ssh.GetUser()+"@"+a.ssh.GetHost())
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	cmd := exec.CommandContext(ctx, "ip", args...)
	cmd.Env = kvmNetEnvWith(os.Environ(), "HOME", n.tp.workDir)
	s := &envkSession{cmd: cmd, done: make(chan struct{})}
	in, err := cmd.StdinPipe()
	if err != nil {
		cancel()
		t.Fatalf("session stdin: %v", err)
	}
	s.stdin = in
	cmd.Stdout = envkLocked{s}
	cmd.Stderr = envkLocked{s}
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatalf("start the SSH session: %v", err)
	}
	go func() {
		_ = cmd.Wait()
		close(s.done)
	}()
	t.Cleanup(func() {
		_ = s.stdin.Close()
		select {
		case <-s.done:
		case <-time.After(10 * time.Second):
			cancel()
			<-s.done
		}
		cancel()
	})
	return s
}

// envkLocked lets the session's output be written while the test reads it.
type envkLocked struct{ s *envkSession }

func (w envkLocked) Write(p []byte) (int, error) {
	w.s.mu.Lock()
	defer w.s.mu.Unlock()
	return w.s.out.Write(p)
}

// run writes line to the shell, followed by a command that prints a marker, and
// returns what the shell printed up to the marker. The marker is split in the
// echoed line so that only the output holds it whole.
func (s *envkSession) run(t *testing.T, line string, limit time.Duration) string {
	t.Helper()
	token := "envk-end-" + ids.New("m_", 8)
	s.mu.Lock()
	s.out.Reset()
	s.mu.Unlock()
	if _, err := fmt.Fprintf(s.stdin, "%s; echo %s''%s\n", line, token[:8], token[8:]); err != nil {
		t.Fatalf("write to the SSH session: %v", err)
	}
	deadline := time.Now().Add(limit)
	for {
		s.mu.Lock()
		got := s.out.String()
		s.mu.Unlock()
		if i := strings.Index(got, token+"\r"); i >= 0 {
			return got[:i]
		}
		select {
		case <-s.done:
			t.Fatalf("the SSH session ended; it printed %q", got)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("the SSH session did not answer in %v; it printed %q", limit, got)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// --- values -----------------------------------------------------------------

// envkShowScript prints, for each argument, NAME=<sha256 of the variable NAME>
// or NAME=unset, and for each @PATH argument @PATH=<sha256 of the file> or
// =missing. Output carries hashes only, never a value: captured output is
// stored by design.
const envkShowScript = `for n in "$@"; do
	case $n in
	@*)
		f=${n#@}
		if [ -e "$f" ]; then
			printf '%s=%s\n' "$n" "$(sha256sum < "$f" | cut -c1-64)"
		else
			printf '%s=missing\n' "$n"
		fi
		;;
	*)
		if [ "${!n+x}" = x ]; then
			printf '%s=%s\n' "$n" "$(printf %s "${!n}" | sha256sum | cut -c1-64)"
		else
			printf '%s=unset\n' "$n"
		fi
		;;
	esac
done
`

// envkShowPath is where the script lives in the guest, relative to /home/user.
const envkShowPath = "envk-show.sh"

// envkSum is the line envkShowScript prints for a value.
func envkSum(value []byte) string {
	sum := sha256.Sum256(value)
	return hex.EncodeToString(sum[:])
}

var envkShowLine = regexp.MustCompile(`^(@?[A-Za-z0-9_./-]+)=([0-9a-f]{64}|unset|missing)$`)

// envkEscape matches the escape sequences a terminal session may print around
// its output: control sequences such as bracketed paste (ESC [ ? 2004 h) and
// operating system commands (ESC ] ... BEL or ESC \).
var envkEscape = regexp.MustCompile(`\x1b\[[0-9;?<=>]*[ -/]*[@-~]|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)|\x1b[@-Z\\-_]`)

// envkParseShow reads the lines of envkShowScript out of terminal output,
// which may carry escape sequences before or after a line.
func envkParseShow(out string) map[string]string {
	got := map[string]string{}
	for line := range strings.SplitSeq(envkEscape.ReplaceAllString(out, ""), "\n") {
		// A carriage return inside a line returns to its start: what follows
		// it is what the screen shows.
		line = strings.TrimRight(line, "\r")
		if i := strings.LastIndex(line, "\r"); i >= 0 {
			line = line[i+1:]
		}
		if m := envkShowLine.FindStringSubmatch(line); m != nil {
			got[m[1]] = m[2]
		}
	}
	return got
}

// envkWantShow fails the test unless got (envkParseShow) has exactly want for
// each of its names.
func envkWantShow(t *testing.T, how string, got, want map[string]string) {
	t.Helper()
	for name, w := range want {
		if got[name] != w {
			t.Errorf("%s: %s is %q, want %q", how, name, got[name], w)
		}
	}
}

// envkRandom returns n random bytes as hex text: a planted value is made in the
// test, so no constant of the repository can be it.
func envkRandom(t testing.TB, n int) string {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("random: %v", err)
	}
	return hex.EncodeToString(b)
}

// --- scanning ---------------------------------------------------------------

// envkNeedles are the byte strings that give a value away: the value and the
// base64 text of it as it would appear at any of the three alignments of a
// base64 stream (only whole groups of the value, so neighbors and padding do
// not matter). A value too short for a whole group is only searched plainly.
func envkNeedles(value string) [][]byte {
	needles := [][]byte{[]byte(value)}
	for skip := range 3 {
		if skip >= len(value) {
			continue
		}
		rest := []byte(value[skip:])
		rest = rest[:len(rest)/3*3]
		if len(rest) < 6 {
			continue
		}
		needles = append(needles, []byte(base64.StdEncoding.EncodeToString(rest)))
	}
	return needles
}

// envkScanner looks for needles in streams. found says which needle (by index)
// it saw, and where (a label of the stream).
type envkScanner struct {
	needles [][]byte
	names   []string // what each needle is, for messages
	maxLen  int
	mu      sync.Mutex
	found   map[string][]string // needle name -> places
}

// newEnvkScanner builds a scanner of the values by name.
func newEnvkScanner(values map[string]string) *envkScanner {
	s := &envkScanner{found: map[string][]string{}}
	for _, name := range slices.Sorted(maps.Keys(values)) {
		for i, n := range envkNeedles(values[name]) {
			label := name
			if i > 0 {
				label += " (base64)"
			}
			s.needles = append(s.needles, n)
			s.names = append(s.names, label)
			s.maxLen = max(s.maxLen, len(n))
		}
	}
	return s
}

// scanStream reads r in blocks that overlap by one needle less than the longest
// one, so that a value across a block border is found, and records where each
// needle was seen under place.
func (s *envkScanner) scanStream(r io.Reader, place string) error {
	const block = 8 << 20
	keep := s.maxLen - 1
	buf := make([]byte, 0, block+keep)
	for {
		start := len(buf)
		buf = buf[:start+block]
		n, err := io.ReadFull(r, buf[start:])
		buf = buf[:start+n]
		s.scanBytes(buf, place)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil
			}
			return err
		}
		tail := min(keep, len(buf))
		copy(buf, buf[len(buf)-tail:])
		buf = buf[:tail]
	}
}

// scanBytes records the needles in b.
func (s *envkScanner) scanBytes(b []byte, place string) {
	for i, n := range s.needles {
		if bytes.Contains(b, n) {
			s.mu.Lock()
			if !slices.Contains(s.found[s.names[i]], place) {
				s.found[s.names[i]] = append(s.found[s.names[i]], place)
			}
			s.mu.Unlock()
		}
	}
}

// scanFile scans a file, jumping over the holes of a sparse one (a raw copy of
// a 10 GiB disk is mostly hole).
func (s *envkScanner) scanFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	const seekData = 3 // SEEK_DATA
	size := info.Size()
	var off int64
	for off < size {
		next, err := f.Seek(off, seekData)
		if err != nil {
			if errors.Is(err, syscall.ENXIO) {
				return nil // nothing but hole to the end
			}
			// No SEEK_DATA: read it all.
			if _, err := f.Seek(off, io.SeekStart); err != nil {
				return err
			}
			return s.scanStream(f, path)
		}
		// The data region ends at the next hole, or at the end.
		end := size
		if hole, err := f.Seek(next, 4); err == nil { // SEEK_HOLE
			end = hole
		}
		if _, err := f.Seek(next, io.SeekStart); err != nil {
			return err
		}
		if err := s.scanStream(io.LimitReader(f, end-next), path); err != nil {
			return err
		}
		off = end
	}
	return nil
}

// scanTree scans every regular file below root, and says how many it read.
func (s *envkScanner) scanTree(root string) (files int, err error) {
	return s.scanTreeExcept(root, nil)
}

// scanTreeExcept is scanTree without the directories skip names (a fake guest
// keeps in the data directory what a real one keeps in its RAM).
func (s *envkScanner) scanTreeExcept(root string, skip func(path string) bool) (files int, err error) {
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && skip != nil && skip(path) {
			return filepath.SkipDir
		}
		if !d.Type().IsRegular() {
			return nil
		}
		files++
		return s.scanFile(path)
	})
	return files, err
}

// scanStore decodes every chunk below dir/chunks and scans it, and then every
// manifest's chunks in disk order as one stream (so that a value across the
// border of two chunks is found too). It says how many chunks it decoded.
func (s *envkScanner) scanStore(dir string) (chunks int, err error) {
	seen := map[snapformat.Hash][]byte{}
	entries, err := os.ReadDir(filepath.Join(dir, "chunks"))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return 0, err
	}
	for _, e := range entries {
		h, err := snapformat.ParseHash(e.Name())
		if err != nil {
			return chunks, fmt.Errorf("object %s: %w", e.Name(), err)
		}
		obj, err := os.ReadFile(filepath.Join(dir, "chunks", e.Name()))
		if err != nil {
			return chunks, err
		}
		s.scanBytes(obj, "store/chunks/"+e.Name()+" (stored form)")
		data, err := snapformat.DecodeChunk(h, obj, nil)
		if err != nil {
			return chunks, err
		}
		seen[h] = data
		chunks++
		s.scanBytes(data, "store/chunks/"+e.Name())
	}
	manifests, err := filepath.Glob(filepath.Join(dir, "manifests", "*", "*"))
	if err != nil {
		return chunks, err
	}
	for _, path := range manifests {
		obj, err := os.ReadFile(path)
		if err != nil {
			return chunks, err
		}
		m, err := snapformat.DecodeManifest(obj)
		if err != nil {
			return chunks, fmt.Errorf("manifest %s: %w", path, err)
		}
		pr, pw := io.Pipe()
		go func() {
			for i := range m.NumChunks() {
				length := m.ChunkLen(i)
				data := make([]byte, length) // a zero chunk, and a chunk the manifest leaves to the base image
				if e, ok := m.Lookup(i); ok && !e.Zero {
					data = seen[e.Hash]
				}
				if _, err := pw.Write(data); err != nil {
					return
				}
			}
			pw.Close()
		}()
		err = s.scanStream(pr, "store/"+filepath.Base(filepath.Dir(path))+"/"+filepath.Base(path)+" (disk order)")
		pr.Close()
		if err != nil {
			return chunks, err
		}
	}
	return chunks, nil
}

// want fails the test unless every needle name in must was seen somewhere.
func (s *envkScanner) want(t *testing.T, what string, must ...string) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, name := range must {
		if len(s.found[name]) == 0 {
			t.Errorf("%s: the control value %q was not found: the search cannot find what it looks for", what, name)
		}
	}
}

// wantNot fails the test if any value other than the controls was seen.
func (s *envkScanner) wantNot(t *testing.T, what string, controls ...string) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	for name, places := range s.found {
		name = strings.TrimSuffix(name, " (base64)")
		if slices.Contains(controls, name) {
			continue
		}
		t.Errorf("%s: %s is in %v", what, name, places)
	}
}

// rawDisk converts the disk of a stopped VM to a raw file in the topology's
// work directory and returns its path. The raw file is sparse.
func (n *envkNode) rawDisk(t *testing.T, id string) string {
	t.Helper()
	src := filepath.Join(n.tp.dataDir, "vms", id, "disk.qcow2")
	dst := filepath.Join(n.tp.workDir, id+".raw")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	out, err := kvmNetCommandOutput(ctx, "qemu-img", "convert", "-f", "qcow2", "-O", "raw", src, dst)
	if err != nil {
		t.Fatalf("qemu-img convert %s: %v: %s", src, err, out)
	}
	t.Cleanup(func() { _ = os.Remove(dst) })
	return dst
}

// --- the git server ---------------------------------------------------------

// envkGitConfig is the JSON passed to the git server helper. The token is not
// in it: it is the env of the helper process.
type envkGitConfig struct {
	Addr      string `json:"addr"`
	CertFile  string `json:"certFile"`
	KeyFile   string `json:"keyFile"`
	Root      string `json:"root"`
	Backend   string `json:"backend"`
	ReadyFile string `json:"readyFile"`
}

// envkGitTokenEnv carries the token the server accepts as a password.
const envkGitTokenEnv = "BBRAFT_TEST_KVM_ENV_GIT_TOKEN"

// TestKVMEnvGitServerHelper is inert unless envkNode.gitServer starts it in the
// client namespace: `git http-backend` behind TLS and basic auth. It ends when
// its stdin does.
func TestKVMEnvGitServerHelper(t *testing.T) {
	raw := os.Getenv(envkGitEnv)
	if raw == "" {
		t.Skip("re-executed git server; only run by the environment KVM tests")
	}
	var cfg envkGitConfig
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		t.Fatalf("decode config: %v", err)
	}
	token := os.Getenv(envkGitTokenEnv)
	if token == "" {
		t.Fatal("no token")
	}
	backend := &cgi.Handler{
		Path: cfg.Backend, Root: "/",
		Env:        []string{"GIT_PROJECT_ROOT=" + cfg.Root, "GIT_HTTP_EXPORT_ALL=1"},
		InheritEnv: []string{"PATH", "HOME"},
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, password, ok := r.BasicAuth()
		if !ok || subtle.ConstantTimeCompare([]byte(password), []byte(token)) != 1 {
			w.Header().Set("WWW-Authenticate", `Basic realm="git"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		backend.ServeHTTP(w, r)
	})}
	cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
	if err != nil {
		t.Fatalf("load the certificate: %v", err)
	}
	lis, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() {
		_ = srv.Serve(tls.NewListener(lis, &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}))
	}()
	if err := os.WriteFile(cfg.ReadyFile, nil, 0o600); err != nil {
		t.Fatalf("ready file: %v", err)
	}
	_, _ = io.Copy(io.Discard, os.Stdin)
	_ = srv.Close()
}

// envkGit is a git server in the client namespace with one repository.
type envkGit struct {
	CA   []byte // PEM of the CA the guest must trust
	URL  string // https URL of the repository
	Head string // the commit a clone must have
}

// gitServer starts the server for token with a repository of one commit, and a
// CA of its own that only this server's certificate chains to.
func (n *envkNode) gitServer(t *testing.T, token string) *envkGit {
	t.Helper()
	tp := n.tp
	// A CA and a leaf for the server's address.
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "bbraft envk test CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: kvmNetClientText},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses: []net.IP{net.ParseIP(kvmNetClientText)},
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	leafKeyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(tp.workDir, "git")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chown(dir, tp.uid, tp.gid); err != nil {
		t.Fatal(err)
	}
	certFile, keyFile := filepath.Join(dir, "leaf.pem"), filepath.Join(dir, "leaf.key")
	kvmNetWriteClientFile(t, certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}), tp.uid, tp.gid)
	kvmNetWriteClientFile(t, keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: leafKeyDER}), tp.uid, tp.gid)

	// The repository: a bare one the server serves, filled from a work tree.
	root := filepath.Join(dir, "repos")
	bare, work := filepath.Join(root, "r.git"), filepath.Join(dir, "work")
	for _, d := range []string{root, work} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chown(d, tp.uid, tp.gid); err != nil {
			t.Fatal(err)
		}
	}
	gitAs := func(dir string, args ...string) string {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		full := append([]string{"--reuid=" + strconv.Itoa(tp.uid), "--regid=" + strconv.Itoa(tp.gid), "--init-groups", "--", "git", "-C", dir,
			"-c", "user.name=envk", "-c", "user.email=envk@example.test", "-c", "init.defaultBranch=main"}, args...)
		cmd := exec.CommandContext(ctx, "setpriv", full...)
		cmd.Env = kvmNetEnvWith(os.Environ(), "HOME", tp.workDir)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	gitAs(work, "init")
	if err := os.WriteFile(filepath.Join(work, "README"), []byte("envk repository\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chown(filepath.Join(work, "README"), tp.uid, tp.gid); err != nil {
		t.Fatal(err)
	}
	gitAs(work, "add", "README")
	gitAs(work, "commit", "-m", "one")
	gitAs(root, "init", "--bare", "r.git")
	gitAs(work, "push", bare, "main")
	head := gitAs(work, "rev-parse", "HEAD")
	exec1, err := kvmNetCommandOutput(t.Context(), "git", "--exec-path")
	if err != nil {
		t.Fatalf("git --exec-path: %v", err)
	}
	cfg := envkGitConfig{
		Addr: envkGitAddr, CertFile: certFile, KeyFile: keyFile, Root: root,
		Backend:   filepath.Join(strings.TrimSpace(string(exec1)), "git-http-backend"),
		ReadyFile: filepath.Join(dir, "ready"),
	}
	rawCfg, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cmd := exec.CommandContext(ctx, "ip", "netns", "exec", tp.clientNS, "setpriv",
		"--reuid="+strconv.Itoa(tp.uid), "--regid="+strconv.Itoa(tp.gid), "--init-groups", "--",
		tp.helperExecutable(t), "-test.run=^TestKVMEnvGitServerHelper$", "-test.v")
	cmd.Env = kvmNetEnvWith(kvmNetEnvWith(os.Environ(), envkGitEnv, string(rawCfg)), envkGitTokenEnv, token)
	cmd.Dir = tp.baseDir
	logFile, err := os.Create(filepath.Join(tp.baseDir, "git-server.log"))
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	cmd.Stdout, cmd.Stderr = logFile, logFile
	stdin, err := cmd.StdinPipe()
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatalf("start the git server: %v", err)
	}
	done := make(chan struct{})
	go func() { _ = cmd.Wait(); close(done) }()
	t.Cleanup(func() {
		_ = stdin.Close()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			cancel()
			<-done
		}
		cancel()
		_ = logFile.Close()
	})
	if err := envkWait(t.Context(), time.Minute, "the git server", func() bool {
		_, err := os.Stat(cfg.ReadyFile)
		return err == nil
	}); err != nil {
		tail, _ := os.ReadFile(filepath.Join(tp.baseDir, "git-server.log"))
		t.Fatalf("%v\n%s", err, tail)
	}
	return &envkGit{
		CA:   pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}),
		URL:  "https://" + envkGitAddr + "/r.git",
		Head: head,
	}
}
