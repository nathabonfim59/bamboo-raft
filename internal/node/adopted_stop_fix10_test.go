package node

import (
	"context"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/node/jailer"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qmp"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// The tests in this file cover an adopted QEMU (adoptedProcess) that is
// stopped while no watcher closes its Done: the watcher was abandoned because
// the manager's context was canceled (node shutdown, or t.Context() in a
// test's cleanup), or it never started (adoptRef on a closed manager). Stop
// must then decide "exited" from the process itself. A process that is
// already gone must not cost the 20 s wait (grace + 10 s) that ends in
// "did not exit after SIGKILL".

// adoptStopBound is how long a stop of an adopted process may take once the
// process is gone. Stop's own grace is qemu.DefaultStopGrace (10 s), so a
// return inside this bound proves Stop saw the exit without waiting it out.
const adoptStopBound = 5 * time.Second

// adoptStopChild is a child process of the test standing in for a QEMU that
// an earlier node started: a reaper goroutine waits for it, like the first
// node's exec.Cmd, and the pidfd pin is what a later node adopts.
type adoptStopChild struct {
	cmd    *exec.Cmd
	pinned *pinnedProc
	reaped chan struct{}
}

// adoptStopStartChild starts and pins one idle child. The cleanup kills it,
// waits for its reaper and closes the pin.
func adoptStopStartChild(t *testing.T) *adoptStopChild {
	t.Helper()
	cmd := exec.Command("sleep", "60")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	c := &adoptStopChild{cmd: cmd, reaped: make(chan struct{})}
	go func() {
		_ = cmd.Wait()
		close(c.reaped)
	}()
	pinned, err := pinProc(cmd.Process.Pid)
	if err != nil {
		_ = cmd.Process.Kill()
		<-c.reaped
		t.Fatal(err)
	}
	c.pinned = pinned
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-c.reaped
		_ = pinned.close()
	})
	return c
}

// kill kills the child; its reaper collects it.
func (c *adoptStopChild) kill() { _ = c.cmd.Process.Kill() }

// waitReaped fails the test unless the reaper collected the child within d.
func (c *adoptStopChild) waitReaped(t *testing.T, d time.Duration) {
	t.Helper()
	select {
	case <-c.reaped:
	case <-time.After(d):
		t.Fatalf("child %d was not reaped within %s", c.cmd.Process.Pid, d)
	}
}

// adoptStopQMP serves a fake QMP socket for name whose quit kills child, as
// QEMU exits on quit. It returns the socket path.
func adoptStopQMP(t *testing.T, name string, child *adoptStopChild) string {
	t.Helper()
	// Unix socket paths are limited to 107 bytes; a short /tmp directory
	// keeps the test independent of a long TMPDIR.
	dir, err := os.MkdirTemp("/tmp", "bbraft-fix10-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	path := filepath.Join(dir, qemu.QMPFilename)
	lis, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { lis.Close() })
	// quit is set before serve starts, so no handler reads it unsynchronized.
	s := &fakeQMPServer{path: path, lis: lis, name: name, quit: make(chan struct{})}
	go s.serve()
	stop := make(chan struct{})
	t.Cleanup(func() { close(stop) })
	go func() {
		select {
		case <-s.quit:
			child.kill()
		case <-stop:
		}
	}()
	return path
}

// adoptStopDial connects a QMP client to path; the cleanup closes it.
func adoptStopDial(t *testing.T, path string) *qmp.Client {
	t.Helper()
	client, err := qmp.Dial(t.Context(), path, quietLog())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	return client
}

// adoptStopAbandonWatcher runs proc's watcher with a context it then
// cancels, as the manager's context is canceled at node shutdown, and waits
// until the watcher has returned. Done must still be open: the process lives.
func adoptStopAbandonWatcher(t *testing.T, proc *adoptedProcess) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	watched := make(chan struct{})
	go func() {
		proc.watch(ctx)
		close(watched)
	}()
	// Let the watcher reach its first poll before the cancel.
	time.Sleep(100 * time.Millisecond)
	cancel()
	select {
	case <-watched:
	case <-time.After(3 * time.Second):
		t.Fatal("watcher did not return after its context was canceled")
	}
	if procDone(proc) {
		t.Fatal("Done closed for a live process")
	}
}

// adoptStopAwait waits for the result of a stop running in the background. A
// stop still running after adoptStopBound fails the test at once; the wait
// then goes on (Stop's 20 s waitCtx ends it on the current code) so no
// goroutine outlives the test, and its result is returned.
func adoptStopAwait(t *testing.T, what string, start time.Time, errc <-chan error) error {
	t.Helper()
	select {
	case err := <-errc:
		return err
	case <-time.After(adoptStopBound):
		t.Errorf("%s still running %s after it started, with the process already gone: it waits only for Done, which no watcher closes, until its 20 s wait (grace + 10 s) ends", what, adoptStopBound)
	}
	select {
	case err := <-errc:
		t.Logf("%s returned after %s: %v", what, time.Since(start).Round(time.Millisecond), err)
		return err
	case <-time.After(time.Minute):
		t.Fatalf("%s never returned", what)
		return nil
	}
}

// TestAdoptedStopAfterWatcherCanceled is the cleanup of
// TestKVMLazyRestartDuringHydration: the manager's context, which ran the
// adopted process's watcher, is canceled before DeleteVM stops the process.
// QEMU exits on quit and its parent reaps it; Stop must return nil at once,
// not "did not exit after SIGKILL" after 20 s.
func TestAdoptedStopAfterWatcherCanceled(t *testing.T) {
	id := ids.Sandbox()
	child := adoptStopStartChild(t)
	client := adoptStopDial(t, adoptStopQMP(t, id, child))
	proc := newAdoptedProcess(id, child.pinned, client)
	adoptStopAbandonWatcher(t, proc)

	start := time.Now()
	errc := make(chan error, 1)
	go func() { errc <- proc.Stop(context.Background()) }()
	err := adoptStopAwait(t, "Stop", start, errc)
	if err != nil {
		t.Errorf("Stop of an adopted process that exited on quit (watcher canceled) = %v after %s, want nil", err, time.Since(start).Round(time.Millisecond))
	}
	child.waitReaped(t, 5*time.Second)
}

// TestAdoptedStopWithoutWatcher is adoptRef's closed-manager branch: the
// process is stopped before any watcher started. Same expectation as with an
// abandoned watcher.
func TestAdoptedStopWithoutWatcher(t *testing.T) {
	id := ids.Sandbox()
	child := adoptStopStartChild(t)
	client := adoptStopDial(t, adoptStopQMP(t, id, child))
	proc := newAdoptedProcess(id, child.pinned, client)

	start := time.Now()
	errc := make(chan error, 1)
	go func() { errc <- proc.Stop(context.Background()) }()
	err := adoptStopAwait(t, "Stop", start, errc)
	if err != nil {
		t.Errorf("Stop of an adopted process that exited on quit (no watcher) = %v after %s, want nil", err, time.Since(start).Round(time.Millisecond))
	}
	child.waitReaped(t, 5*time.Second)
}

// TestAdoptedWatchSeesExitReapedElsewhere is a control that passes on the
// current code: a watcher that runs sees the exit of a process that another
// goroutine (its parent's reaper) has already reaped. A pidfd of a reaped
// process still polls readable, so the reaper is not what keeps Done open.
func TestAdoptedWatchSeesExitReapedElsewhere(t *testing.T) {
	// reapFirst kills and reaps the child before the watcher starts;
	// otherwise the child dies while the watcher polls.
	cases := []struct {
		name      string
		reapFirst bool
	}{
		{name: "reaped before watch", reapFirst: true},
		{name: "reaped while watching"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			child := adoptStopStartChild(t)
			proc := newAdoptedProcess(ids.Sandbox(), child.pinned, nil)
			if tc.reapFirst {
				child.kill()
				child.waitReaped(t, 5*time.Second)
				if alive, err := child.pinned.state(); alive || err != nil {
					t.Fatalf("pidfd state of a reaped child = %t, %v; want false, nil", alive, err)
				}
			}
			watched := make(chan struct{})
			go func() {
				proc.watch(t.Context())
				close(watched)
			}()
			if !tc.reapFirst {
				time.Sleep(100 * time.Millisecond)
				child.kill()
				child.waitReaped(t, 5*time.Second)
			}
			select {
			case <-proc.Done():
			case <-time.After(2 * time.Second):
				t.Errorf("watcher did not close Done within 2s for a child reaped by its parent")
			}
			select {
			case <-watched:
			case <-time.After(3 * time.Second):
				t.Fatal("watcher did not return")
			}
		})
	}
}

// TestKillAdoptedAfterWatcherCanceled is killAdopted (a canceled context:
// SIGKILL through the pidfd at once) on an adopted process whose watcher was
// canceled first. The kill works and the parent reaps the child; killAdopted
// must then return nil, not wait for Stop's 20 s waitCtx and fail.
func TestKillAdoptedAfterWatcherCanceled(t *testing.T) {
	id := ids.Sandbox()
	child := adoptStopStartChild(t)
	client := adoptStopDial(t, adoptStopQMP(t, id, child))
	proc := newAdoptedProcess(id, child.pinned, client)
	adoptStopAbandonWatcher(t, proc)

	start := time.Now()
	errc := make(chan error, 1)
	go func() { errc <- killAdopted(proc) }()
	err := adoptStopAwait(t, "killAdopted", start, errc)
	if err != nil {
		t.Errorf("killAdopted after the watcher was canceled = %v after %s, want nil", err, time.Since(start).Round(time.Millisecond))
	}
	child.waitReaped(t, 5*time.Second)
}

// TestDeleteAdoptedVMAfterManagerCanceled is the manager-level form of
// TestAdoptedStopAfterWatcherCanceled: a VM adopted at startup is deleted
// while the manager's context is canceled (SIGTERM cancels bbraft-node's
// context while a DeleteVM RPC runs; t.Context() before a test's cleanup).
// The adopted QEMU exits on quit; DeleteVM must succeed promptly.
func TestDeleteAdoptedVMAfterManagerCanceled(t *testing.T) {
	id := ids.Sandbox()
	child := adoptStopStartChild(t)
	qmpPath := adoptStopQMP(t, id, child)
	h := newHarness(t, harnessOptions{
		fallback: pingOnlyGuest{},
		prepare: func(t *testing.T, dataDir, imageDir string) {
			prepareVM(t, dataDir, imageDir, id, 7, 0)
		},
		findProcess: func(meta storage.VMMeta) (*pinnedProc, error) {
			if meta.SandboxID == id {
				return child.pinned, nil
			}
			return nil, nil
		},
		verifyProc: func(ctx context.Context, _ *pinnedProc, _ storage.VMMeta) (*qmp.Client, error) {
			return qmp.Dial(ctx, qmpPath, quietLog())
		},
	})
	vm, err := h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id})
	if err != nil {
		t.Fatal(err)
	}
	if vm.GetState() != nodev1.VMState_VM_STATE_READY {
		t.Fatalf("adopted VM state %s: %v", vm.GetState(), vm.GetError())
	}
	// Node shutdown begins: the context New derived m.ctx from is canceled.
	// The adopted process's watcher returns after its current poll (at most
	// 500 ms).
	h.mg.cancel()
	time.Sleep(1500 * time.Millisecond)

	start := time.Now()
	errc := make(chan error, 1)
	go func() {
		_, err := h.mg.DeleteVM(context.Background(), &nodev1.DeleteVMRequest{SandboxId: id})
		errc <- err
	}()
	err = adoptStopAwait(t, "DeleteVM", start, errc)
	if err != nil {
		t.Errorf("DeleteVM of an adopted VM after the manager's context was canceled = %v after %s, want nil", err, time.Since(start).Round(time.Millisecond))
	}
	child.waitReaped(t, 5*time.Second)
}

// TestAdoptRefOnClosedManagerStopsPromptly is adoptRef's m.closed branch: a
// recovery adoption that loses the race with Shutdown stops the process
// before any watcher started. The QEMU exits on quit; adoptRef must return
// promptly, not after Stop's 20 s wait.
func TestAdoptRefOnClosedManagerStopsPromptly(t *testing.T) {
	id := ids.Sandbox()
	child := adoptStopStartChild(t)
	client := adoptStopDial(t, adoptStopQMP(t, id, child))
	h := newHarness(t, harnessOptions{})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := h.mg.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	start := time.Now()
	errc := make(chan error, 1)
	go func() {
		h.mg.adoptRef(t.Context(), storage.VMMeta{SandboxID: id}, child.pinned, client, jailer.Ref{})
		errc <- nil
	}()
	_ = adoptStopAwait(t, "adoptRef on a closed manager", start, errc)
	child.waitReaped(t, 5*time.Second)
}

// TestAdoptedStopRacesWatcher runs Stop's own exit check against a live
// watcher: QEMU exits on quit while both poll the pidfd. Whichever proves
// the exit first, Done closes exactly once (a second close would panic), Err
// is the "exited" error and never "poll ... unknown" (the loser's poll may
// find the pidfd closed by the winner), and Stop returns nil at once.
func TestAdoptedStopRacesWatcher(t *testing.T) {
	id := ids.Sandbox()
	child := adoptStopStartChild(t)
	client := adoptStopDial(t, adoptStopQMP(t, id, child))
	proc := newAdoptedProcess(id, child.pinned, client)
	watched := make(chan struct{})
	go func() {
		proc.watch(t.Context())
		close(watched)
	}()
	// Let the watcher reach its first poll before Stop starts its own.
	time.Sleep(100 * time.Millisecond)

	start := time.Now()
	errc := make(chan error, 1)
	go func() { errc <- proc.Stop(context.Background()) }()
	if err := adoptStopAwait(t, "Stop", start, errc); err != nil {
		t.Errorf("Stop racing a live watcher = %v, want nil", err)
	}
	select {
	case <-watched:
	case <-time.After(3 * time.Second):
		t.Fatal("watcher did not return after the process exited")
	}
	if !procDone(proc) {
		t.Fatal("Done is open after the process exited")
	}
	err := proc.Err()
	if err == nil || !strings.Contains(err.Error(), "exited") || strings.Contains(err.Error(), "unknown") {
		t.Errorf("Err after the race = %v, want the exited error", err)
	}
	child.waitReaped(t, 5*time.Second)
}

// TestAdoptedStopSignalAfterExitedNoError proves the exit between Stop's
// first wait and its SIGKILL (the watcher's markExited, run here through the
// test-only beforeKill hook), so the signal meets a pidfd markExited closed.
// That is the proven exit, not an error: Stop returns its caller's cause
// (the context is canceled, as killAdopted's is, which makes the first wait
// end at once without a poll), never the "pidfd ... is closed" error the old
// signal check returned because alive() reads a closed pidfd as alive.
func TestAdoptedStopSignalAfterExitedNoError(t *testing.T) {
	id := ids.Sandbox()
	child := adoptStopStartChild(t)
	client := adoptStopDial(t, adoptStopQMP(t, id, child))
	proc := newAdoptedProcess(id, child.pinned, client)
	child.kill()
	child.waitReaped(t, 5*time.Second)
	proc.beforeKill = proc.markExited

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	start := time.Now()
	errc := make(chan error, 1)
	go func() { errc <- proc.Stop(ctx) }()
	err := adoptStopAwait(t, "Stop", start, errc)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Stop with the exit proven before its SIGKILL = %v, want the caller's context.Canceled", err)
	}
	if !procDone(proc) {
		t.Error("Done is open after markExited")
	}
}
