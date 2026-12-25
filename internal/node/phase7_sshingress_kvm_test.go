package node

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// sshIngressKVMCut bounds how long a session open across a close may take to
// end once it sends.
const sshIngressKVMCut = 10 * time.Second

// TestKVMSSHIngress: SetSSHIngress on a real VM, a real tap network and the
// real sshd. It needs what the environment tests need (environment_kvm_test.go)
// and runs in the sshingress stage of phase5-kvm-round.sh.
func TestKVMSSHIngress(t *testing.T) {
	imageDir, imageID := envkRequire(t)
	n := envkNewNode(t, imageDir, imageID, "si")
	t.Run("Cut", func(t *testing.T) { sshIngressKVMCutTest(t, n) })
	t.Run("Kept", func(t *testing.T) { sshIngressKVMKept(t, n) })
}

// sshIngressKVMSet calls SetSSHIngress and checks the VM it returns.
func sshIngressKVMSet(ctx context.Context, t *testing.T, n *envkNode, id string, open bool) {
	t.Helper()
	vm, err := n.client.SetSSHIngress(ctx, &nodev1.SetSSHIngressRequest{SandboxId: id, Open: open})
	if err != nil {
		t.Fatalf("SetSSHIngress(open %t): %v\n%s", open, err, n.tp.helperTail())
	}
	if vm.GetSshIngressClosed() == open {
		t.Fatalf("SetSSHIngress(open %t) returned closed %t", open, vm.GetSshIngressClosed())
	}
}

// sshIngressKVMLogin runs one SSH login and wants it to work, or to be
// refused by the closed ingress (a reset to the SYN: "Connection refused").
func sshIngressKVMLogin(t *testing.T, n *envkNode, a *envkAccess, when string, want bool) {
	t.Helper()
	res := n.sshCommand(t, a, false, "echo logged-$((6*7))", "")
	if got := res.Exit == 0 && strings.Contains(res.Stdout, "logged-42"); got != want {
		t.Errorf("%s: login %v, want %v (exit %d: %s)", when, got, want, res.Exit, res.Stderr)
	}
	if !want && !strings.Contains(res.Stderr, "Connection refused") {
		t.Errorf("%s: refused with %q, want Connection refused", when, res.Stderr)
	}
}

// sshIngressKVMEnds sends a line through s and wants the session to end
// within sshIngressKVMCut, without the line's command having run.
func sshIngressKVMEnds(t *testing.T, s *envkSession, when string) {
	t.Helper()
	// The command prints 77 only if it ran; the echoed line holds "$((7*11))".
	fmt.Fprintf(s.stdin, "echo ran-$((7*11))\n") // the error, once ssh is gone, is the point
	select {
	case <-s.done:
	case <-time.After(sshIngressKVMCut):
		t.Errorf("%s: the session still runs %v after it sent", when, sshIngressKVMCut)
		return
	}
	s.mu.Lock()
	out := s.out.String()
	s.mu.Unlock()
	if strings.Contains(out, "ran-77") {
		t.Errorf("%s: the VM ran the line: %q", when, out)
	}
}

// sshIngressKVMCutTest: a close ends a session at its next packet and refuses
// new logins; an open admits logins again, and a session that stayed idle
// while closed never reaches the VM again.
func sshIngressKVMCutTest(t *testing.T, n *envkNode) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	id := n.create(t, false, nil)
	a := n.access(ctx, t, id)
	addr := net.JoinHostPort(a.ssh.GetHost(), a.port)
	n.tp.waitReachable(t, addr, true, 2*time.Minute)
	sshIngressKVMLogin(t, n, a, "before the close", true)
	active := n.session(t, a)
	if out := active.run(t, "echo ready-$((6*7))", time.Minute); !strings.Contains(out, "ready-42") {
		t.Fatalf("the active session says %q", out)
	}
	idle := sshIngressKVMIdleSession(t, n, a)
	if out := idle.run(t, "echo ready-$((6*7))", time.Minute); !strings.Contains(out, "ready-42") {
		t.Fatalf("the idle session says %q", out)
	}
	// The prompt after the marker and its ACK must be through before the
	// close: a packet of the idle flow meeting the closed rules would reset
	// it there, and the open would then prove nothing.
	sshIngressKVMQuiet(t, idle)
	sshIngressKVMAlive(t, idle, "the idle session ended before the close")

	sshIngressKVMSet(ctx, t, n, id, false)
	sshIngressKVMEnds(t, active, "the session used across the close")
	sshIngressKVMLogin(t, n, a, "while closed", false)
	n.tp.waitReachable(t, addr, false, 5*time.Second)
	// Exec and the guest are not the ingress: they still work.
	if got := envkExec(t, n.client, id, "echo exec-$((6*7))", nil).Stdout; got != "exec-42\n" {
		t.Errorf("Exec while closed: %q", got)
	}

	sshIngressKVMAlive(t, idle, "the idle session ended while closed: it was not idle")
	sshIngressKVMSet(ctx, t, n, id, true)
	sshIngressKVMLogin(t, n, a, "after the open", true)
	sshIngressKVMEnds(t, idle, "the session idle across the close, after the open")
}

// sshIngressKVMQuietFor is how long the idle session's output must stay the
// same before it counts as quiet; sshIngressKVMQuietBound bounds the wait.
const (
	sshIngressKVMQuietFor   = 2 * time.Second
	sshIngressKVMQuietBound = 30 * time.Second
)

// sshIngressKVMIdleSession is envkNode.session for a session that must send
// nothing while it is idle: the client's keystroke timing chaff (OpenSSH 9.5
// and later, on by default with a terminal) is turned off when the client
// knows the option. An older client sends no chaff; sshIngressKVMQuiet and
// sshIngressKVMAlive then cover the rest.
func sshIngressKVMIdleSession(t *testing.T, n *envkNode, a *envkAccess) *envkSession {
	t.Helper()
	opts := n.sshOptions(a, "-p")
	probe := n.run(t, "ssh", []string{"-G", "-F", "/dev/null", "-o", "ObscureKeystrokeTiming=no", "probe.invalid"}, nil)
	if probe.Exit == 0 {
		opts = append(opts, "-o", "ObscureKeystrokeTiming=no")
	} else {
		t.Logf("the SSH client refuses ObscureKeystrokeTiming (exit %d: %s); the idle session keeps its default",
			probe.Exit, strings.TrimSpace(probe.Stderr))
	}
	args := []string{"netns", "exec", n.tp.clientNS, "setpriv",
		"--reuid=" + strconv.Itoa(n.tp.uid), "--regid=" + strconv.Itoa(n.tp.gid), "--init-groups", "--", "ssh"}
	args = append(args, opts...)
	args = append(args, "-tt", a.ssh.GetUser()+"@"+a.ssh.GetHost())
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	cmd := exec.CommandContext(ctx, "ip", args...)
	cmd.Env = kvmNetEnvWith(os.Environ(), "HOME", n.tp.workDir)
	s := &envkSession{cmd: cmd, done: make(chan struct{})}
	in, err := cmd.StdinPipe()
	if err != nil {
		cancel()
		t.Fatalf("idle session stdin: %v", err)
	}
	s.stdin = in
	cmd.Stdout = envkLocked{s}
	cmd.Stderr = envkLocked{s}
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatalf("start the idle SSH session: %v", err)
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

// sshIngressKVMQuiet waits until s has printed nothing new for
// sshIngressKVMQuietFor, and fails if that does not happen within
// sshIngressKVMQuietBound or s ends first.
func sshIngressKVMQuiet(t *testing.T, s *envkSession) {
	t.Helper()
	read := func() string {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.out.String()
	}
	deadline := time.Now().Add(sshIngressKVMQuietBound)
	last, since := read(), time.Now()
	for time.Since(since) < sshIngressKVMQuietFor {
		select {
		case <-s.done:
			t.Fatalf("the idle session ended before it got quiet: %q", read())
		case <-time.After(100 * time.Millisecond):
		}
		if now := read(); now != last {
			last, since = now, time.Now()
		}
		if time.Now().After(deadline) {
			t.Fatalf("the idle session never got quiet in %v: %q", sshIngressKVMQuietBound, last)
		}
	}
}

// sshIngressKVMAlive fails with msg if s has ended.
func sshIngressKVMAlive(t *testing.T, s *envkSession, msg string) {
	t.Helper()
	select {
	case <-s.done:
		s.mu.Lock()
		out := s.out.String()
		s.mu.Unlock()
		t.Fatalf("%s; it printed %q", msg, out)
	default:
	}
}

// sshIngressKVMKept: a closed ingress outlives a stop, a start with a hold
// and the open_ingress that ends the hold, and a node restart; only an open
// admits logins again.
func sshIngressKVMKept(t *testing.T, n *envkNode) {
	ctx, cancel := context.WithTimeout(t.Context(), 9*time.Minute)
	defer cancel()
	id := n.create(t, false, nil)
	a := n.access(ctx, t, id)
	n.tp.waitReachable(t, net.JoinHostPort(a.ssh.GetHost(), a.port), true, 2*time.Minute)
	sshIngressKVMSet(ctx, t, n, id, false)
	if _, err := n.client.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: id}); err != nil {
		t.Fatalf("StopVM: %v", err)
	}
	if _, err := n.client.StartVM(ctx, &nodev1.StartVMRequest{SandboxId: id, HoldIngress: true}); err != nil {
		t.Fatalf("StartVM: %v\n%s", err, n.tp.helperTail())
	}
	// The start may move the endpoint: ask again.
	a = n.access(ctx, t, id)
	if _, err := n.client.ApplyEnvironment(ctx, &nodev1.ApplyEnvironmentRequest{SandboxId: id, OpenIngress: true}); err != nil {
		t.Fatalf("ApplyEnvironment: %v", err)
	}
	vm, err := n.client.GetVM(ctx, &nodev1.GetVMRequest{SandboxId: id})
	if err != nil {
		t.Fatal(err)
	}
	if vm.GetIngressHeld() || !vm.GetSshIngressClosed() {
		t.Fatalf("after open_ingress: held %t, closed %t; want the hold gone and closed", vm.GetIngressHeld(), vm.GetSshIngressClosed())
	}
	sshIngressKVMLogin(t, n, a, "after a stop, a held start and open_ingress", false)

	if err := n.restart(ctx, t, n.client); err != nil {
		t.Fatalf("restart: %v", err)
	}
	vm, err = n.client.GetVM(ctx, &nodev1.GetVMRequest{SandboxId: id})
	if err != nil {
		t.Fatal(err)
	}
	if !vm.GetSshIngressClosed() {
		t.Error("a node restart opened the ingress")
	}
	sshIngressKVMLogin(t, n, a, "after a node restart", false)

	sshIngressKVMSet(ctx, t, n, id, true)
	sshIngressKVMLogin(t, n, a, "after the open", true)
}
