package node

import (
	"context"
	"crypto/sha256"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/node/outjournal"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// The tests in this file make the moment one guard of the capture is for,
// instead of racing for it.

// admit registers a command as Exec (pid 0) and StartProcess do, and nothing
// more.
func (e *capVM) admit(pid uint32, cmd, text string) (*capture, guestv1.GuestClient) {
	e.t.Helper()
	v, err := e.h.mg.lookup(e.id)
	if err != nil {
		e.t.Fatal(err)
	}
	c := &capture{v: v, commandID: cmd, processID: pid, textSum: sha256.Sum256([]byte(text)), done: make(chan struct{})}
	c.ctx, c.cancel = context.WithCancelCause(e.h.mg.ctx)
	e.t.Cleanup(func() { c.cancel(nil) })
	leave, err := e.h.mg.work.enter(e.id, "admit", c.cancel)
	if err != nil {
		e.t.Fatal(err)
	}
	c.leave = leave
	e.t.Cleanup(leave)
	v.mu.Lock()
	client, _, err := c.admitLocked()
	v.mu.Unlock()
	if err != nil {
		e.t.Fatal(err)
	}
	return c, client
}

// holdStarts makes the guest's StartProcess wait for release. entered gets one
// value per call.
func (g *capGuest) holdStarts() (entered chan struct{}, release func()) {
	entered, gate := make(chan struct{}, 8), make(chan struct{})
	g.set(func() {
		g.start = func(ctx context.Context, real func(context.Context) (*nodev1.Process, error)) (*nodev1.Process, error) {
			entered <- struct{}{}
			select {
			case <-gate:
			case <-ctx.Done():
				return nil, status.FromContextError(ctx.Err()).Err()
			}
			return real(ctx)
		}
	})
	return entered, func() { close(gate) }
}

// TestCaptureGuardSessionLeavesStart: a session that begins while a start is
// in flight leaves its journal alone. The guest doesn't know the process yet,
// so a follower would take it for one that never started.
func TestCaptureGuardSessionLeavesStart(t *testing.T) {
	g := &capGuest{}
	e := capSetup(t, harnessOptions{wrapGuest: g.wrap})
	entered, release := g.holdStarts()
	started := make(chan error, 1)
	go func() {
		p, err := e.h.mg.StartProcess(t.Context(), e.startReq(1, "cmd", "echo up"))
		if err == nil {
			e.reap(p)
		}
		started <- err
	}()
	<-entered
	asked := make(chan struct{}, 1)
	g.set(func() {
		g.get = func(_ context.Context, _ *guestv1.GetProcessRequest, real func() (*nodev1.ProcessOutput, error)) (*nodev1.ProcessOutput, error) {
			out, err := real()
			select {
			case asked <- struct{}{}:
			default:
			}
			return out, err
		}
	})
	e.h.mg.followSession(sessionLive(t, e.h.mg, e.id))
	select {
	case <-asked:
		t.Error("the session followed a process whose start is in flight")
	case <-time.After(500 * time.Millisecond):
	}
	if e.journal("cmd").Ended() {
		t.Error("the journal was given up before its process ran")
	}
	release()
	if err := <-started; err != nil {
		t.Fatal(err)
	}
	e.wantEnd("cmd", capExited, false)
	e.wantOutput("cmd", outjournal.Stdout, "up\n")
}

// TestCaptureGuardNewerVM: what still holds an old record of a sandbox ends
// nothing of the VM that has its id now.
func TestCaptureGuardNewerVM(t *testing.T) {
	e := capSetup(t, harnessOptions{})
	old, err := e.h.mg.lookup(e.id)
	if err != nil {
		t.Fatal(err)
	}
	e.h.delete(e.id)
	e.h.create(e.id, nil)
	e.start(e.startReq(1, "cmd", "echo up; "+capWait("go")))
	e.waitSize("cmd", 3)

	set := e.h.mg.commandsOf(old)
	if len(set.captures) != 0 || len(set.journals) != 0 {
		t.Errorf("the old record has %d commands and %d processes", len(set.captures), len(set.journals))
	}
	e.h.mg.endCommands(set, capLost)
	if e.journal("cmd").Ended() {
		t.Error("the old record ended a process of the new VM")
	}
	e.touch("go")
	e.wantEnd("cmd", capExited, false)
}

// TestCaptureGuardSession: once the ready session ended no command is
// captured, though the record still reads READY and has its guest: the
// shutdown has taken the commands it ends, and no follower would come.
func TestCaptureGuardSession(t *testing.T) {
	for name, end := range map[string]func(v *vm){
		"Left":  func(v *vm) { v.leaveReadyLocked(errSessionShutdown) },
		"Ended": func(v *vm) { v.session.cancel(errSessionReset) },
	} {
		t.Run(name, func(t *testing.T) {
			g := &capGuest{}
			e := capSetup(t, harnessOptions{wrapGuest: g.wrap})
			v, err := e.h.mg.lookup(e.id)
			if err != nil {
				t.Fatal(err)
			}
			v.mu.Lock()
			end(v)
			ready := v.state == nodev1.VMState_VM_STATE_READY && v.client != nil
			v.mu.Unlock()
			if !ready {
				t.Fatal("the VM is not READY any more: this tests nothing")
			}
			if err := e.exec(e.execReq("exec", "touch ran"), nil).wait(t); status.Code(err) != codes.FailedPrecondition {
				t.Errorf("Exec = %v, want FAILED_PRECONDITION", err)
			}
			if _, err := e.h.mg.StartProcess(t.Context(), e.startReq(1, "proc", "touch ran")); status.Code(err) != codes.FailedPrecondition {
				t.Errorf("StartProcess = %v, want FAILED_PRECONDITION", err)
			}
			e.noJournal("exec")
			e.noJournal("proc")
			if _, err := os.Stat(e.home("ran")); err == nil || g.count() != 0 {
				t.Error("a refused command ran")
			}
			if n := len(v.captured()); n != 0 {
				t.Errorf("%d commands registered", n)
			}
		})
	}
}

// TestCaptureGuardCutBeforeJournal: a command that is cut before it has a
// journal leaves none behind and is not started.
func TestCaptureGuardCutBeforeJournal(t *testing.T) {
	e := capSetup(t, harnessOptions{})
	for cmd, pid := range map[string]uint32{"exec": 0, "proc": 1} {
		c, _ := e.admit(pid, cmd, "true")
		want := status.Error(codes.Unavailable, "cut")
		c.end(capStopped, want)
		if err := e.h.mg.createJournal(c); err != want {
			t.Errorf("createJournal of a cut %s = %v, want %v", cmd, err, want)
		}
		c.forget()
		e.noJournal(cmd)
	}
	if left := e.h.mg.output.store.Unfinished(e.id); len(left) != 0 {
		t.Errorf("%d journals without an end", len(left))
	}
}

// TestCaptureGuardFrameAfterCut: the caller gets no frame that came after the
// journal was closed, not even the exit.
func TestCaptureGuardFrameAfterCut(t *testing.T) {
	for name, late := range map[string]*nodev1.ExecEvent{"Output": execOut("late"), "Exit": execExit(new(int32(0)), false)} {
		t.Run(name, func(t *testing.T) {
			g := &capGuest{}
			gate := make(chan struct{})
			g.exec = func(st grpc.ServerStreamingServer[nodev1.ExecEvent]) error {
				for _, ev := range []*nodev1.ExecEvent{execStarted(), execOut("up\n")} {
					if err := st.Send(ev); err != nil {
						return err
					}
				}
				select {
				case <-gate:
				case <-st.Context().Done():
					return st.Context().Err()
				}
				return st.Send(late)
			}
			e := capSetup(t, harnessOptions{wrapGuest: g.wrap})
			x := e.exec(e.execReq("cmd", "true"), nil)
			waitFor(t, "the Exec's output", func() bool { return x.stdout() == "up\n" })
			v, err := e.h.mg.lookup(e.id)
			if err != nil {
				t.Fatal(err)
			}
			running := v.captured()
			if len(running) != 1 {
				t.Fatalf("%d commands registered, want 1", len(running))
			}
			// capture.end up to the point where it cancels the guest call.
			want := status.Error(codes.Unavailable, "cut")
			c := running[0]
			c.mu.Lock()
			c.cut = &commandCut{status: capStopped, err: want}
			c.mu.Unlock()
			c.journal.Finish(outjournal.End{Status: capStopped, Truncated: true})
			close(gate)

			if err := x.wait(t); err != want {
				t.Errorf("Exec = %v, want %v", err, want)
			}
			if x.stdout() != "up\n" || len(x.frames) != 2 {
				t.Errorf("the caller has %d frames and %q, want 2 and what the journal has", len(x.frames), x.stdout())
			}
			e.wantEnd("cmd", capStopped, true)
			e.wantOutput("cmd", outjournal.Stdout, "up\n")
		})
	}
}

// TestCaptureGuardAttachOffset: a log that got shorter after the follower
// looked is attached to at an earlier offset. What comes then is not what
// follows the journal's bytes.
func TestCaptureGuardAttachOffset(t *testing.T) {
	g := &capGuest{}
	agent, restart := context.WithCancel(t.Context())
	defer restart()
	g.attach = func(req *guestv1.AttachProcessRequest, st grpc.ServerStreamingServer[nodev1.ProcessEvent]) error {
		return g.GuestServer.AttachProcess(req, &capAttach{ServerStreamingServer: st, ctx: agent})
	}
	e := capSetup(t, harnessOptions{wrapGuest: g.wrap})
	p := e.start(e.startReq(1, "cmd", "echo up; "+capWait("go")))
	e.waitSize("cmd", 3)
	g.set(func() {
		g.attach = func(req *guestv1.AttachProcessRequest, st grpc.ServerStreamingServer[nodev1.ProcessEvent]) error {
			g.set(func() { g.attach = nil })
			if req.GetStdoutOffset() != 3 {
				t.Errorf("attached from %d, want 3", req.GetStdoutOffset())
			}
			// The sandbox empties its log now and writes "nbad" into it, of
			// which the guest has seen the first byte.
			if err := os.WriteFile(e.log(1), []byte("n"), 0o644); err != nil {
				t.Error(err)
			}
			record := &nodev1.Process{ProcessId: 1, Pid: p.GetPid(), State: nodev1.ProcessState_PROCESS_STATE_RUNNING}
			for _, ev := range []*nodev1.ProcessEvent{
				{Event: &nodev1.ProcessEvent_Attached_{Attached: &nodev1.ProcessEvent_Attached{Process: record, StdoutOffset: 1}}},
				{Event: &nodev1.ProcessEvent_Stdout{Stdout: &nodev1.ProcessEvent_Chunk{Data: []byte("bad"), NextOffset: 4}}},
			} {
				if err := st.Send(ev); err != nil {
					return err
				}
			}
			return nil
		}
	})
	restart()
	j := e.journal("cmd")
	waitFor(t, "the cut", func() bool { return j.IsCut(outjournal.Stdout) })
	e.touch("go")
	e.wantEnd("cmd", capExited, true)
	e.wantOutput("cmd", outjournal.Stdout, "up\n")
}

// TestCaptureGuardDiscardNoticed: the follower of a process that says nothing
// leaves soon after its journal was discarded, long before the process ends.
func TestCaptureGuardDiscardNoticed(t *testing.T) {
	g := &capGuest{}
	attached := make(chan struct{}, 1)
	g.attach = func(req *guestv1.AttachProcessRequest, st grpc.ServerStreamingServer[nodev1.ProcessEvent]) error {
		select {
		case attached <- struct{}{}:
		default:
		}
		return g.GuestServer.AttachProcess(req, st)
	}
	e := capSetup(t, harnessOptions{wrapGuest: g.wrap})
	e.start(e.startReq(1, "cmd", capWait("go")))
	<-attached
	e.journal("cmd").Discard()
	followers := func() int {
		e.h.mg.output.mu.Lock()
		defer e.h.mg.output.mu.Unlock()
		return len(e.h.mg.output.followers)
	}
	for deadline := time.Now().Add(5 * time.Second); followers() != 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the process is still followed 5 s after the discard")
		}
	}
}

// TestCaptureGuardOtherTextInFlight: a call with the ids of a start in flight
// and another text is another command, not a repeat that shares it.
func TestCaptureGuardOtherTextInFlight(t *testing.T) {
	g := &capGuest{}
	e := capSetup(t, harnessOptions{wrapGuest: g.wrap})
	entered, release := g.holdStarts()
	started := make(chan error, 1)
	go func() {
		p, err := e.h.mg.StartProcess(t.Context(), e.startReq(1, "cmd", "echo up"))
		if err == nil {
			e.reap(p)
		}
		started <- err
	}()
	<-entered
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if _, err := e.h.mg.StartProcess(ctx, e.startReq(1, "cmd", "echo other")); status.Code(err) != codes.AlreadyExists {
		t.Errorf("another text = %v, want ALREADY_EXISTS", err)
	}
	release()
	if err := <-started; err != nil {
		t.Fatal(err)
	}
	e.wantEnd("cmd", capExited, false)
	e.wantOutput("cmd", outjournal.Stdout, "up\n")
}

// TestCaptureGuardRefusedStartsLeave: each refused start offers its process a
// follower; the process has one, so none of them stays to wait for it.
func TestCaptureGuardRefusedStartsLeave(t *testing.T) {
	e := capSetup(t, harnessOptions{})
	e.start(e.startReq(1, "cmd", "echo up; "+capWait("go")))
	e.waitSize("cmd", 3)
	for range 50 {
		_, err := e.h.mg.StartProcess(t.Context(), e.startReq(1, "cmd-2", "true"))
		wantCode(t, err, codes.AlreadyExists)
	}
	waiting := func() int {
		buf := make([]byte, 8<<20)
		return strings.Count(string(buf[:runtime.Stack(buf, true)]), "node.(*outputs).claim(")
	}
	for deadline := time.Now().Add(5 * time.Second); waiting() != 0; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d goroutines wait to follow a process that is followed", waiting())
		}
	}
	e.touch("go")
	e.wantEnd("cmd", capExited, false)
	e.wantOutput("cmd", outjournal.Stdout, "up\n")
}

// TestCaptureGuardMoreThanAsked: a guest that returns more than it was asked
// for gets no more into the journal than the size it named.
func TestCaptureGuardMoreThanAsked(t *testing.T) {
	g := &capGuest{}
	g.attach = func(*guestv1.AttachProcessRequest, grpc.ServerStreamingServer[nodev1.ProcessEvent]) error { return nil }
	g.get = func(_ context.Context, _ *guestv1.GetProcessRequest, real func() (*nodev1.ProcessOutput, error)) (*nodev1.ProcessOutput, error) {
		out, err := real()
		if len(out.GetStdout()) > 0 {
			out.Stdout = append(out.Stdout, "more"...)
		}
		return out, err
	}
	e := capSetup(t, harnessOptions{wrapGuest: g.wrap})
	e.start(e.startReq(1, "cmd", "echo real"))
	if f := e.wantEnd("cmd", capExited, false); f.StdoutBytes != 5 {
		t.Errorf("end = %v, want 5 bytes", f)
	}
	e.wantOutput("cmd", outjournal.Stdout, "real\n")
}
