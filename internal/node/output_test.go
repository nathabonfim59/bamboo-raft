package node

import (
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/node/outjournal"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	capExited  = nodev1.CommandStatus_COMMAND_STATUS_EXITED
	capKilled  = nodev1.CommandStatus_COMMAND_STATUS_KILLED
	capStopped = nodev1.CommandStatus_COMMAND_STATUS_STOPPED
	capLost    = nodev1.CommandStatus_COMMAND_STATUS_LOST
)

// capWait is shell text that waits for a file in the home directory, for at
// most 25 s so that no process outlives a failed test for long.
func capWait(file string) string {
	return "for i in $(seq 500); do [ -e " + file + " ] && break; sleep 0.05; done; "
}

// capGoroutines checks at the end of the test, after everything was shut down,
// that no goroutine is left over. Call it before the first harness.
func capGoroutines(t *testing.T) {
	t.Helper()
	before := runtime.NumGoroutine()
	t.Cleanup(func() {
		deadline := time.Now().Add(10 * time.Second)
		for runtime.NumGoroutine() > before {
			if time.Now().After(deadline) {
				var b strings.Builder
				_ = pprof.Lookup("goroutine").WriteTo(&b, 1)
				t.Errorf("%d goroutines, %d before the test:\n%s", runtime.NumGoroutine(), before, b.String())
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	})
}

// capReset is a READY VM with a QMP connection: a QEMU that can be reset and
// whose guest powers off as soon as it is asked to.
func capReset(t *testing.T, opts resetvmOptions) (*capVM, *resetvmEnv) {
	t.Helper()
	capGoroutines(t)
	env := resetvmSetup(t, opts)
	env.srv.mu.Lock()
	env.srv.onPowerdown = func() { env.h.launcher.lastProcess().exit(nil) }
	env.srv.mu.Unlock()
	env.create()
	return &capVM{t: t, h: env.h, id: env.id}, env
}

func (e *capVM) stop() {
	e.t.Helper()
	if _, err := e.h.mg.StopVM(e.t.Context(), &nodev1.StopVMRequest{SandboxId: e.id, GraceSeconds: 1}); err != nil {
		e.t.Fatalf("StopVM: %v", err)
	}
}

// capVM is a READY VM whose commands are captured.
type capVM struct {
	t  *testing.T
	h  *harness
	id string
}

func capNew(t *testing.T, h *harness) *capVM {
	t.Helper()
	e := &capVM{t: t, h: h, id: ids.Sandbox()}
	h.create(e.id, nil)
	return e
}

func capSetup(t *testing.T, opts harnessOptions) *capVM {
	t.Helper()
	capGoroutines(t)
	return capNew(t, newHarness(t, opts))
}

// home is a path in the VM's home directory on the host.
func (e *capVM) home(name string) string {
	return filepath.Join(e.h.dataDir, "vms", e.id, "guest", "home", "user", name)
}

func (e *capVM) touch(name string) {
	e.t.Helper()
	if err := os.WriteFile(e.home(name), nil, 0o644); err != nil {
		e.t.Fatal(err)
	}
}

// log is the stdout log of a detached process on the host.
func (e *capVM) log(pid uint32) string {
	return e.home(filepath.Join(".bbraft", "processes", strconv.Itoa(int(pid))+".log"))
}

func (e *capVM) startReq(pid uint32, cmd, text string) *nodev1.StartProcessRequest {
	return &nodev1.StartProcessRequest{SandboxId: e.id, ProcessId: pid, CommandId: cmd, Command: text, Capture: &nodev1.Capture{Enabled: true}}
}

// reap kills a detached process at the end of the test, if it is still the
// one that was started.
func (e *capVM) reap(p *nodev1.Process) {
	pid := int(p.GetPid())
	e.t.Cleanup(func() {
		cwd, err := os.Readlink("/proc/" + strconv.Itoa(pid) + "/cwd")
		if pid > 1 && err == nil && strings.HasPrefix(cwd, e.h.dataDir) {
			_ = syscall.Kill(-pid, syscall.SIGKILL)
		}
	})
}

func (e *capVM) start(req *nodev1.StartProcessRequest) *nodev1.Process {
	e.t.Helper()
	p, err := e.h.mg.StartProcess(e.t.Context(), req)
	if err != nil {
		e.t.Fatalf("StartProcess(%s): %v", req.CommandId, err)
	}
	e.reap(p)
	return p
}

func (e *capVM) journal(cmd string) *outjournal.Journal {
	e.t.Helper()
	j, ok := e.h.mg.output.store.Get(e.id, cmd)
	if !ok {
		e.t.Fatalf("no journal of %s", cmd)
	}
	return j
}

func (e *capVM) noJournal(cmd string) {
	e.t.Helper()
	if _, ok := e.h.mg.output.store.Get(e.id, cmd); ok {
		e.t.Errorf("%s has a journal", cmd)
	}
}

// end waits for the recorded end of a command.
func (e *capVM) end(cmd string) *nodev1.OutputFinished {
	e.t.Helper()
	j := e.journal(cmd)
	waitFor(e.t, "the end of "+cmd, func() bool { return j.Status().End != nil })
	return j.Status().End
}

func (e *capVM) wantEnd(cmd string, st nodev1.CommandStatus, truncated bool) *nodev1.OutputFinished {
	e.t.Helper()
	f := e.end(cmd)
	if f.Status != st || f.Truncated != truncated {
		e.t.Errorf("%s ended %v, want %v, truncated %v", cmd, f, st, truncated)
	}
	return f
}

// read returns what the journal kept of a stream and whether it has a gap.
func (e *capVM) read(cmd string, stream outjournal.Stream) (data string, gap bool) {
	e.t.Helper()
	var b strings.Builder
	for at := int64(0); ; {
		r, err := e.h.mg.output.store.Read(e.id, cmd, stream, at, 1<<20)
		if err != nil {
			e.t.Fatalf("read %s at %d: %v", cmd, at, err)
		}
		gap = gap || r.Offset != at
		b.Write(r.Data)
		at = r.Offset + int64(len(r.Data))
		if len(r.Data) == 0 {
			return b.String(), gap
		}
	}
}

func (e *capVM) wantOutput(cmd string, stream outjournal.Stream, want string) {
	e.t.Helper()
	if got, gap := e.read(cmd, stream); got != want || gap {
		e.t.Errorf("stream %d of %s has %d bytes %.60q, gap %v; want %d bytes %.60q", stream, cmd, len(got), got, gap, len(want), want)
	}
}

func (e *capVM) waitSize(cmd string, n int64) {
	e.t.Helper()
	j := e.journal(cmd)
	waitFor(e.t, strconv.FormatInt(n, 10)+" bytes of "+cmd, func() bool { return j.End(outjournal.Stdout) >= n })
}

// capStream is the caller's side of an Exec.
type capStream struct {
	grpc.ServerStream
	ctx    context.Context
	onSend func(*nodev1.ExecEvent) error // may be nil

	mu     sync.Mutex
	out    strings.Builder
	frames []*nodev1.ExecEvent
}

func (s *capStream) Context() context.Context { return s.ctx }

func (s *capStream) Send(ev *nodev1.ExecEvent) error {
	if s.onSend != nil {
		if err := s.onSend(ev); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.out.Write(ev.GetStdout())
	s.frames = append(s.frames, ev)
	return nil
}

func (s *capStream) stdout() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.out.String()
}

// capExec is a captured Exec in the background.
type capExec struct {
	*capStream
	cancel context.CancelFunc
	done   chan error
}

func (e *capVM) execReq(cmd, text string) *nodev1.ExecRequest {
	return &nodev1.ExecRequest{SandboxId: e.id, CommandId: cmd, Command: text, Capture: &nodev1.Capture{Enabled: true}}
}

func (e *capVM) exec(req *nodev1.ExecRequest, onSend func(*nodev1.ExecEvent) error) *capExec {
	ctx, cancel := context.WithCancel(e.t.Context())
	x := &capExec{capStream: &capStream{ctx: ctx, onSend: onSend}, cancel: cancel, done: make(chan error, 1)}
	go func() { x.done <- e.h.mg.Exec(req, x.capStream) }()
	return x
}

// execUp starts an Exec that printed "up" and runs on.
func (e *capVM) execUp(cmd string) *capExec {
	e.t.Helper()
	x := e.exec(e.execReq(cmd, "echo up; "+capWait("go")+"echo down"), nil)
	waitFor(e.t, "the Exec's output", func() bool { return x.stdout() == "up\n" })
	return x
}

func (x *capExec) wait(t *testing.T) error {
	t.Helper()
	select {
	case err := <-x.done:
		return err
	case <-time.After(20 * time.Second):
		t.Fatal("the Exec did not return")
		return nil
	}
}

// capGuest is the real guest service with faults. Each hook gets the real
// call; nil hooks change nothing.
type capGuest struct {
	guestv1.GuestServer
	mu      sync.Mutex
	get     func(context.Context, *guestv1.GetProcessRequest, func() (*nodev1.ProcessOutput, error)) (*nodev1.ProcessOutput, error)
	start   func(context.Context, func(context.Context) (*nodev1.Process, error)) (*nodev1.Process, error)
	attach  func(*guestv1.AttachProcessRequest, grpc.ServerStreamingServer[nodev1.ProcessEvent]) error
	exec    func(grpc.ServerStreamingServer[nodev1.ExecEvent]) error
	starts  int
	gets    int
	attachs int
}

func (g *capGuest) wrap(real guestv1.GuestServer) guestv1.GuestServer {
	g.GuestServer = real
	return g
}

func (g *capGuest) set(f func()) {
	g.mu.Lock()
	defer g.mu.Unlock()
	f()
}

func (g *capGuest) GetProcess(ctx context.Context, req *guestv1.GetProcessRequest) (*nodev1.ProcessOutput, error) {
	g.mu.Lock()
	g.gets++
	hook := g.get
	g.mu.Unlock()
	real := func() (*nodev1.ProcessOutput, error) { return g.GuestServer.GetProcess(ctx, req) }
	if hook != nil {
		return hook(ctx, req, real)
	}
	return real()
}

func (g *capGuest) StartProcess(ctx context.Context, req *guestv1.StartProcessRequest) (*nodev1.Process, error) {
	g.mu.Lock()
	g.starts++
	hook := g.start
	g.mu.Unlock()
	real := func(ctx context.Context) (*nodev1.Process, error) { return g.GuestServer.StartProcess(ctx, req) }
	if hook != nil {
		return hook(ctx, real)
	}
	return real(ctx)
}

func (g *capGuest) AttachProcess(req *guestv1.AttachProcessRequest, st grpc.ServerStreamingServer[nodev1.ProcessEvent]) error {
	g.mu.Lock()
	g.attachs++
	hook := g.attach
	g.mu.Unlock()
	if hook != nil {
		return hook(req, st)
	}
	return g.GuestServer.AttachProcess(req, st)
}

func (g *capGuest) Exec(req *guestv1.ExecRequest, st grpc.ServerStreamingServer[nodev1.ExecEvent]) error {
	g.mu.Lock()
	hook := g.exec
	g.mu.Unlock()
	if hook != nil {
		return hook(st)
	}
	return g.GuestServer.Exec(req, st)
}

func (g *capGuest) count() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.starts
}

// --- Exec ----------------------------------------------------------------------

// TestCaptureExec: the journal holds what the caller saw, frame before frame,
// and how the command ended.
func TestCaptureExec(t *testing.T) {
	e := capSetup(t, harnessOptions{})
	const text = `printf 'a\000b\377'; sleep 0.1; echo err >&2; sleep 0.1; echo c; exit 3`
	x := e.exec(e.execReq("cmd-1", text), func(ev *nodev1.ExecEvent) error {
		j := e.journal("cmd-1")
		if _, started := j.Started(); !started {
			t.Errorf("%T was sent before the start was recorded", ev.Event)
		}
		if ev.GetExit() != nil && !j.Ended() {
			t.Error("the exit was sent before the end was recorded")
		}
		return nil
	})
	if err := x.wait(t); err != nil {
		t.Fatal(err)
	}
	if x.stdout() != "a\x00b\xffc\n" {
		t.Errorf("live output %q", x.stdout())
	}
	e.wantOutput("cmd-1", outjournal.Stdout, "a\x00b\xffc\n")
	e.wantOutput("cmd-1", outjournal.Stderr, "err\n")
	if f := e.wantEnd("cmd-1", capExited, false); f.Exit.GetExitCode() != 3 || f.StdoutBytes != 6 || f.StderrBytes != 4 {
		t.Errorf("end = %v", f)
	}
	for _, again := range []string{text, "touch ran"} {
		wantCode(t, e.exec(e.execReq("cmd-1", again), nil).wait(t), codes.AlreadyExists)
	}
	if _, err := os.Stat(e.home("ran")); err == nil {
		t.Error("a refused Exec ran")
	}
	if info, err := e.h.mg.Info(t.Context(), nil); err != nil || info.JournalBytes == 0 {
		t.Errorf("Info journal_bytes = %d, %v", info.GetJournalBytes(), err)
	}
}

// TestCaptureExecNotStarted: no journal of a command that did not start, and
// no command without its journal.
func TestCaptureExecNotStarted(t *testing.T) {
	e := capSetup(t, harnessOptions{})
	for _, bad := range []string{"", "a/b", "..", "a b", strings.Repeat("x", 65)} {
		wantCode(t, e.exec(e.execReq(bad, "true"), nil).wait(t), codes.InvalidArgument)
		_, err := e.h.mg.StartProcess(t.Context(), e.startReq(1, bad, "true"))
		wantCode(t, err, codes.InvalidArgument)
	}
	_, err := e.h.mg.StartProcess(t.Context(), e.startReq(0, "zero", "true"))
	wantCode(t, err, codes.InvalidArgument)
	e.noJournal("zero")

	req := e.execReq("cmd-1", "true")
	req.Cwd = "/etc"
	wantCode(t, e.exec(req, nil).wait(t), codes.InvalidArgument)
	e.noJournal("cmd-1")
	if left := e.h.mg.output.store.Unfinished(e.id); len(left) != 0 {
		t.Errorf("%d journals without an end", len(left))
	}
}

// TestCaptureOff: without capture there is no journal, no follower and no
// difference in the frames.
func TestCaptureOff(t *testing.T) {
	e := capSetup(t, harnessOptions{})
	const text = "echo out; sleep 0.2; echo err >&2; exit 4"
	kinds := func(x *capExec) (s string) {
		for _, f := range x.frames {
			s += strings.TrimPrefix(strings.TrimPrefix(
				map[bool]string{true: "started ", false: ""}[f.GetStarted() != nil]+string(f.GetStdout())+string(f.GetStderr()), "\n"), " ")
		}
		return s
	}
	plain := e.execReq("off", text)
	plain.Capture = nil
	off := e.exec(plain, nil)
	if err := off.wait(t); err != nil {
		t.Fatal(err)
	}
	noCapture := e.startReq(7, "off-2", "echo detached; "+capWait("go"))
	noCapture.Capture.Enabled = false
	e.start(noCapture)
	time.Sleep(50 * time.Millisecond)
	if names, err := os.ReadDir(filepath.Join(e.h.dataDir, outputDir)); err != nil || len(names) != 0 {
		t.Errorf("the journals' directory holds %v, %v", names, err)
	}
	e.h.mg.output.mu.Lock()
	followers := len(e.h.mg.output.followers)
	e.h.mg.output.mu.Unlock()
	if followers != 0 {
		t.Errorf("%d followers", followers)
	}
	v, _ := e.h.mg.lookup(e.id)
	if n := len(v.captured()); n != 0 {
		t.Errorf("%d commands registered", n)
	}
	e.touch("go")

	on := e.exec(e.execReq("on", text), nil)
	if err := on.wait(t); err != nil {
		t.Fatal(err)
	}
	if kinds(on) != kinds(off) || len(on.frames) != len(off.frames) {
		t.Errorf("frames with capture %q, without %q", kinds(on), kinds(off))
	}
}

// TestCaptureExecEnds: the ends an Exec's own handler records.
func TestCaptureExecEnds(t *testing.T) {
	t.Run("Cancelled", func(t *testing.T) {
		e := capSetup(t, harnessOptions{})
		x := e.execUp("cmd")
		x.cancel()
		if x.wait(t) == nil {
			t.Error("a cancelled Exec returned OK")
		}
		e.wantEnd("cmd", capKilled, true)
		e.wantOutput("cmd", outjournal.Stdout, "up\n")
	})
	t.Run("SendFailed", func(t *testing.T) {
		e := capSetup(t, harnessOptions{})
		gone := errors.New("link dropped")
		x := e.exec(e.execReq("cmd", "echo up; sleep 20"), func(ev *nodev1.ExecEvent) error {
			if ev.GetStdout() != nil {
				return gone
			}
			return nil
		})
		if err := x.wait(t); !errors.Is(err, gone) {
			t.Errorf("Exec = %v", err)
		}
		e.wantEnd("cmd", capKilled, true)
		e.wantOutput("cmd", outjournal.Stdout, "up\n")
	})
	t.Run("GuestLost", func(t *testing.T) {
		g := &scriptedExecGuest{events: []*nodev1.ExecEvent{execStarted(), execOut("x")}, canceled: make(chan struct{})}
		e := capSetup(t, harnessOptions{fallback: g, stubGuest: true})
		wantCode(t, e.exec(e.execReq("cmd", "true"), nil).wait(t), codes.Internal)
		e.wantEnd("cmd", capLost, true)
		e.wantOutput("cmd", outjournal.Stdout, "x")
	})
}

// TestCaptureExecGuestLostInStop: an Exec whose guest stream is lost while its
// VM is being stopped, before the stop's own cut, was stopped and not lost.
func TestCaptureExecGuestLostInStop(t *testing.T) {
	g := &capGuest{}
	lose := make(chan struct{})
	g.exec = func(st grpc.ServerStreamingServer[nodev1.ExecEvent]) error {
		if err := errors.Join(st.Send(execStarted()), st.Send(execOut("up\n"))); err != nil {
			return err
		}
		select {
		case <-lose:
		case <-st.Context().Done():
		}
		return status.Error(codes.Unavailable, "guest gone")
	}
	e, _ := capReset(t, resetvmOptions{wrapGuest: g.wrap})
	e.start(e.startReq(1, "proc", capWait("go")))
	x := e.exec(e.execReq("exec", "true"), nil)
	waitFor(t, "the Exec's output", func() bool { return x.stdout() == "up\n" })
	release := make(chan struct{})
	g.set(func() { // holds the stop in its drain
		g.get = func(ctx context.Context, _ *guestv1.GetProcessRequest, real func() (*nodev1.ProcessOutput, error)) (*nodev1.ProcessOutput, error) {
			select {
			case <-release:
			case <-ctx.Done():
			}
			return real()
		}
	})
	stopped := make(chan error, 1)
	go func() {
		_, err := e.h.mg.StopVM(context.Background(), &nodev1.StopVMRequest{SandboxId: e.id, GraceSeconds: 1})
		stopped <- err
	}()
	resetvmWaitState(t, e.h.mg, e.id, nodev1.VMState_VM_STATE_STOPPING)
	close(lose)
	wantCode(t, x.wait(t), codes.Unavailable)
	e.wantEnd("exec", capStopped, true)
	close(release)
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
}

// TestCaptureExecDiscarded: a discarded journal takes nothing more, and the
// live stream goes on to its exit.
func TestCaptureExecDiscarded(t *testing.T) {
	e := capSetup(t, harnessOptions{})
	x := e.execUp("cmd")
	e.journal("cmd").Discard()
	e.touch("go")
	if err := x.wait(t); err != nil {
		t.Fatal(err)
	}
	if x.stdout() != "up\ndown\n" || x.frames[len(x.frames)-1].GetExit() == nil {
		t.Errorf("live output %q, %d frames", x.stdout(), len(x.frames))
	}
	e.noJournal("cmd")
}

// --- The table of ends -----------------------------------------------------------

// TestCaptureEndsWithVM: each way a VM ends records how its commands ended,
// before the call that ended it returns.
func TestCaptureEndsWithVM(t *testing.T) {
	for _, tc := range []struct {
		name string
		want nodev1.CommandStatus
		// truncated is what a detached process's end says.
		truncated bool
		end       func(t *testing.T, e *capVM, env *resetvmEnv)
	}{
		{"Stop", capStopped, false, func(t *testing.T, e *capVM, _ *resetvmEnv) {
			if _, err := e.h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: e.id, GraceSeconds: 1}); err != nil {
				t.Fatal(err)
			}
		}},
		{"Delete", capStopped, true, func(_ *testing.T, e *capVM, _ *resetvmEnv) { e.h.delete(e.id) }},
		{"Fence", capStopped, true, func(t *testing.T, e *capVM, _ *resetvmEnv) { e.h.mg.Fence(t.Context(), 60) }},
		{"Reset", capLost, true, func(t *testing.T, e *capVM, _ *resetvmEnv) {
			if _, err := e.h.mg.ResetVM(t.Context(), &nodev1.ResetVMRequest{SandboxId: e.id}); err != nil {
				t.Fatal(err)
			}
		}},
		{"FailedReset", capLost, true, func(t *testing.T, e *capVM, env *resetvmEnv) {
			env.srv.mu.Lock()
			env.srv.resetErr = errors.New("no reset")
			env.srv.mu.Unlock()
			if _, err := e.h.mg.ResetVM(t.Context(), &nodev1.ResetVMRequest{SandboxId: e.id}); err == nil {
				t.Fatal("the reset worked")
			}
		}},
		{"Died", capLost, true, func(t *testing.T, e *capVM, env *resetvmEnv) {
			env.proc.exit(errors.New("killed"))
			_ = env.wrapped.Close() // as the real reaper does
			resetvmWaitState(t, e.h.mg, e.id, nodev1.VMState_VM_STATE_FAILED)
			waitFor(t, "the watcher to settle", func() bool { return len(e.h.mg.output.store.Unfinished(e.id)) == 0 })
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, env := capReset(t, resetvmOptions{})
			x := e.execUp("exec")
			e.start(e.startReq(1, "proc", "echo up; "+capWait("go")+"echo down"))
			e.waitSize("proc", 3)
			proc, exec := e.journal("proc"), e.journal("exec")
			tc.end(t, e, env)
			if !proc.Ended() || !exec.Ended() {
				t.Errorf("the VM ended, process ended %v, Exec ended %v", proc.Ended(), exec.Ended())
			}
			if err := x.wait(t); err == nil {
				t.Error("the Exec returned OK")
			}
			e.wantEnd("proc", tc.want, tc.truncated)
			e.wantEnd("exec", tc.want, true)
			e.wantOutput("proc", outjournal.Stdout, "up\n")
			e.wantOutput("exec", outjournal.Stdout, "up\n")
			if v, err := e.h.mg.lookup(e.id); err == nil {
				waitFor(t, "the commands to leave the registry", func() bool { return len(v.captured()) == 0 })
			}
		})
	}
}

// TestCaptureGoesOnAfterAbort: an aborted reset and a failed delete end the
// ready session but not its commands, which go on without a gap or a repeat.
func TestCaptureGoesOnAfterAbort(t *testing.T) {
	for _, tc := range []struct {
		name  string
		abort func(t *testing.T, env *resetvmEnv)
	}{
		{"Reset", func(t *testing.T, env *resetvmEnv) {
			entered, release := make(chan struct{}, 1), make(chan struct{})
			env.h.mg.beforeResetGate = func() { entered <- struct{}{}; <-release }
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() {
				_, err := env.h.mg.ResetVM(ctx, &nodev1.ResetVMRequest{SandboxId: env.id})
				done <- err
			}()
			<-entered
			cancel()
			wantCode(t, <-done, codes.Canceled)
			close(release)
			resetvmWaitState(t, env.h.mg, env.id, nodev1.VMState_VM_STATE_READY)
		}},
		{"Delete", func(t *testing.T, env *resetvmEnv) {
			env.proc.setStopErr(errors.New("still running"))
			_, err := env.h.mg.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: env.id})
			wantCode(t, err, codes.Internal)
			env.proc.setStopErr(nil)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, env := capReset(t, resetvmOptions{})
			x := e.execUp("exec")
			e.start(e.startReq(1, "proc", "for i in $(seq 300); do echo $i; sleep 0.005; done; "+capWait("go")+"echo down"))
			e.waitSize("proc", 3)
			before := sessionLive(t, env.h.mg, env.id)
			tc.abort(t, env)
			if sessionLive(t, env.h.mg, env.id) == before {
				t.Fatal("the session was not replaced")
			}
			if e.journal("proc").Ended() || e.journal("exec").Ended() {
				t.Fatal("a command was ended")
			}
			e.touch("go")
			if err := x.wait(t); err != nil {
				t.Errorf("Exec = %v", err)
			}
			e.wantOutput("exec", outjournal.Stdout, "up\ndown\n")
			e.wantEnd("exec", capExited, false)
			var want strings.Builder
			for i := range 300 {
				want.WriteString(strconv.Itoa(i+1) + "\n")
			}
			e.wantEnd("proc", capExited, false)
			e.wantOutput("proc", outjournal.Stdout, want.String()+"down\n")
		})
	}
}

// TestCaptureShutdown: the node's shutdown cancels every Exec and is the end
// of none: the journals keep their output and have no end.
func TestCaptureShutdown(t *testing.T) {
	// reopen reads the journals as the next node process does.
	reopen := func(t *testing.T, e *capVM) {
		t.Helper()
		cfg := Config{OutputJournalMax: 1 << 30, OutputJournalMaxPerSandbox: 1 << 28, Log: quietLog()}
		store, err := openOutputs(e.h.dataDir, &cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		got := map[string]bool{}
		for _, j := range store.Unfinished(e.id) {
			got[j.Spec().Command] = true
			r, err := store.Read(e.id, j.Spec().Command, outjournal.Stdout, 0, 100)
			if err != nil || string(r.Data) != "up\n" {
				t.Errorf("%s has %q, %v", j.Spec().Command, r.Data, err)
			}
		}
		if !got["exec"] || !got["proc"] {
			t.Errorf("without an end: %v, want exec and proc", got)
		}
	}
	shutdown := func(t *testing.T, e *capVM) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := e.h.mg.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
	}
	setup := func(t *testing.T) *capVM {
		e := capSetup(t, harnessOptions{})
		e.start(e.startReq(1, "proc", "echo up; "+capWait("go")))
		e.waitSize("proc", 3)
		return e
	}
	t.Run("Manager", func(t *testing.T) {
		e := setup(t)
		x := e.execUp("exec")
		shutdown(t, e)
		wantCode(t, x.wait(t), codes.Unavailable)
		reopen(t, e)
	})
	// The order of the command: its context ends, the link stops the server,
	// which cancels the RPC's context, and only then the manager shuts down.
	t.Run("LinkFirst", func(t *testing.T) {
		e := setup(t)
		life, stop := context.WithCancel(context.Background())
		defer stop()
		e.h.mg.life = life // what New got from the command
		x := e.execUp("exec")
		stop()
		x.cancel()
		if x.wait(t) == nil {
			t.Error("the Exec returned OK")
		}
		shutdown(t, e)
		reopen(t, e)
	})
	// A caller that doesn't read must not hold up the shutdown, nor get more.
	t.Run("SlowCaller", func(t *testing.T) {
		e := setup(t)
		blocked, release := make(chan struct{}), make(chan struct{})
		x := e.exec(e.execReq("exec", "echo up; "+capWait("go")), func(ev *nodev1.ExecEvent) error {
			if ev.GetStdout() != nil {
				close(blocked)
				<-release
			}
			return nil
		})
		<-blocked
		begin := time.Now()
		shutdown(t, e)
		if d := time.Since(begin); d > 3*time.Second {
			t.Errorf("the shutdown took %v", d)
		}
		select {
		case err := <-x.done:
			t.Errorf("the Exec returned %v while its Send was blocked", err)
		default:
		}
		close(release)
		wantCode(t, x.wait(t), codes.Unavailable)
		reopen(t, e)
	})
}

// --- StartProcess -----------------------------------------------------------------

// TestCaptureDetached: a process is followed without anyone attached.
func TestCaptureDetached(t *testing.T) {
	e := capSetup(t, harnessOptions{})
	e.start(e.startReq(1, "cmd", "echo one; echo err >&2; "+capWait("go")+"echo two; exit 4"))
	e.waitSize("cmd", 4)
	e.touch("go")
	if f := e.wantEnd("cmd", capExited, false); f.Exit.GetExitCode() != 4 {
		t.Errorf("end = %v", f)
	}
	e.wantOutput("cmd", outjournal.Stdout, "one\ntwo\n")
	e.wantOutput("cmd", outjournal.Stderr, "err\n")

	e.start(e.startReq(2, "empty", "true"))
	e.wantEnd("empty", capExited, false)
	e.wantOutput("empty", outjournal.Stdout, "")
}

// TestCaptureStartRepeated: the proto's rules for a repeated StartProcess.
func TestCaptureStartRepeated(t *testing.T) {
	g := &capGuest{}
	e := capSetup(t, harnessOptions{wrapGuest: g.wrap})
	const text = "echo x >> ran; sleep 0.1"
	first := e.start(e.startReq(1, "cmd", text))
	if again := e.start(e.startReq(1, "cmd", text)); again.Pid != first.Pid {
		t.Errorf("repeated start has pid %d, want %d", again.Pid, first.Pid)
	}
	if err := e.exec(e.execReq("other", "true"), nil).wait(t); err != nil {
		t.Fatal(err)
	}
	for name, req := range map[string]*nodev1.StartProcessRequest{
		"other process":   e.startReq(2, "cmd", text),
		"other text":      e.startReq(1, "cmd", "true"),
		"other command":   e.startReq(1, "cmd-2", text),
		"an Exec's id":    e.startReq(2, "other", "true"),
		"everything else": e.startReq(2, "cmd", "true"),
	} {
		if _, err := e.h.mg.StartProcess(t.Context(), req); status.Code(err) != codes.AlreadyExists {
			t.Errorf("%s: %v, want ALREADY_EXISTS", name, err)
		}
	}
	if n := g.count(); n != 1 {
		t.Errorf("the guest was asked to start %d processes", n)
	}

	// Once the journal is gone only process_id counts, and the process is
	// never captured again.
	e.end("cmd")
	e.journal("cmd").Discard()
	for _, req := range []*nodev1.StartProcessRequest{e.startReq(1, "cmd", text), e.startReq(1, "cmd-3", "true")} {
		if p := e.start(req); p.Pid != first.Pid {
			t.Errorf("after the journal is gone: pid %d, want %d", p.Pid, first.Pid)
		}
		e.noJournal(req.CommandId)
	}
	if b, err := os.ReadFile(e.home("ran")); err != nil || string(b) != "x\n" {
		t.Errorf("the command ran %q, %v", b, err)
	}

	// A process that was started without capture never gets a journal.
	plain := e.startReq(9, "", "true")
	plain.Capture = nil
	e.start(plain)
	e.start(e.startReq(9, "late", "true"))
	e.noJournal("late")
}

// TestCaptureStartConcurrent: calls with the same ids start one process with
// one journal and all get it; others are refused.
func TestCaptureStartConcurrent(t *testing.T) {
	g := &capGuest{}
	entered, release := make(chan struct{}, 1), make(chan struct{})
	g.start = func(ctx context.Context, real func(context.Context) (*nodev1.Process, error)) (*nodev1.Process, error) {
		entered <- struct{}{}
		<-release
		return real(ctx)
	}
	e := capSetup(t, harnessOptions{wrapGuest: g.wrap})
	var wg sync.WaitGroup
	pids := make([]int32, 8)
	for i := range pids {
		wg.Go(func() {
			p, err := e.h.mg.StartProcess(t.Context(), e.startReq(1, "cmd", "echo once"))
			if err != nil {
				t.Errorf("StartProcess: %v", err)
				return
			}
			pids[i] = p.Pid
		})
	}
	<-entered
	_, err := e.h.mg.StartProcess(t.Context(), e.startReq(1, "cmd-2", "echo once"))
	wantCode(t, err, codes.AlreadyExists)
	_, err = e.h.mg.StartProcess(t.Context(), e.startReq(2, "cmd", "echo once"))
	wantCode(t, err, codes.AlreadyExists)
	close(release)
	wg.Wait()
	for _, pid := range pids {
		if pid != pids[0] || pid == 0 {
			t.Fatalf("pids %v, want one", pids)
		}
	}
	if n := g.count(); n != 1 {
		t.Errorf("%d starts", n)
	}
	e.wantEnd("cmd", capExited, false)
	e.wantOutput("cmd", outjournal.Stdout, "once\n")
}

// TestCaptureStartCallerLeaves: a process whose caller went away is followed
// all the same.
func TestCaptureStartCallerLeaves(t *testing.T) {
	g := &capGuest{}
	entered, release := make(chan struct{}), make(chan struct{})
	g.start = func(ctx context.Context, real func(context.Context) (*nodev1.Process, error)) (*nodev1.Process, error) {
		close(entered)
		<-release
		return real(ctx)
	}
	e := capSetup(t, harnessOptions{wrapGuest: g.wrap})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := e.h.mg.StartProcess(ctx, e.startReq(1, "cmd", "echo alone; exit 2"))
		done <- err
	}()
	<-entered
	cancel()
	wantCode(t, <-done, codes.Canceled)
	close(release)
	if f := e.wantEnd("cmd", capExited, false); f.Exit.GetExitCode() != 2 {
		t.Errorf("end = %v", f)
	}
	e.wantOutput("cmd", outjournal.Stdout, "alone\n")
}

// TestCaptureStartUnclear: a start without a clear answer is settled by
// looking for the process, now or later.
func TestCaptureStartUnclear(t *testing.T) {
	lost := status.Error(codes.Unavailable, "answer lost")
	t.Run("Started", func(t *testing.T) {
		g := &capGuest{}
		g.start = func(ctx context.Context, real func(context.Context) (*nodev1.Process, error)) (*nodev1.Process, error) {
			if _, err := real(ctx); err != nil {
				return nil, err
			}
			return nil, lost
		}
		e := capSetup(t, harnessOptions{wrapGuest: g.wrap})
		e.start(e.startReq(1, "cmd", "echo ran"))
		e.wantEnd("cmd", capExited, false)
		e.wantOutput("cmd", outjournal.Stdout, "ran\n")
	})
	t.Run("NotStarted", func(t *testing.T) {
		g := &capGuest{}
		g.start = func(context.Context, func(context.Context) (*nodev1.Process, error)) (*nodev1.Process, error) {
			return nil, lost
		}
		e := capSetup(t, harnessOptions{wrapGuest: g.wrap})
		_, err := e.h.mg.StartProcess(t.Context(), e.startReq(1, "cmd", "echo ran"))
		wantCode(t, err, codes.Unavailable)
		e.noJournal("cmd")
		g.set(func() { g.start = nil })
		e.start(e.startReq(1, "cmd", "echo ran"))
		e.wantEnd("cmd", capExited, false)
	})
	// The guest answers nothing for a while after the start.
	t.Run("Later", func(t *testing.T) {
		for _, ran := range []bool{true, false} {
			t.Run(strconv.FormatBool(ran), func(t *testing.T) {
				g := &capGuest{}
				e := capSetup(t, harnessOptions{wrapGuest: g.wrap})
				g.set(func() {
					g.start = func(ctx context.Context, real func(context.Context) (*nodev1.Process, error)) (*nodev1.Process, error) {
						if ran {
							if _, err := real(ctx); err != nil {
								t.Error(err)
							}
						}
						g.set(func() {
							g.get = func(context.Context, *guestv1.GetProcessRequest, func() (*nodev1.ProcessOutput, error)) (*nodev1.ProcessOutput, error) {
								return nil, lost
							}
						})
						return nil, lost
					}
				})
				_, err := e.h.mg.StartProcess(t.Context(), e.startReq(1, "cmd", "echo ran"))
				wantCode(t, err, codes.Unavailable)
				j := e.journal("cmd")
				if _, started := j.Started(); started {
					t.Error("the start was recorded")
				}
				g.set(func() { g.get = nil })
				if ran {
					e.wantEnd("cmd", capExited, false)
					e.wantOutput("cmd", outjournal.Stdout, "ran\n")
					return
				}
				waitFor(t, "the journal to go", func() bool { return j.Status().Dropped })
			})
		}
	})
}

// TestCaptureStartRefused: without its journal nothing starts.
func TestCaptureStartRefused(t *testing.T) {
	// Room for two journals per sandbox.
	small := func(cfg *Config) { cfg.OutputJournalMaxPerSandbox = outjournal.MinSandboxBytes }
	t.Run("Full", func(t *testing.T) {
		g := &capGuest{}
		e := capSetup(t, harnessOptions{wrapGuest: g.wrap, configure: small})
		for _, cmd := range []string{"a", "b"} {
			if err := e.exec(e.execReq(cmd, "true"), nil).wait(t); err != nil {
				t.Fatal(err)
			}
		}
		wantCode(t, e.exec(e.execReq("c", "touch ran"), nil).wait(t), codes.Unavailable)
		_, err := e.h.mg.StartProcess(t.Context(), e.startReq(1, "c", "touch ran"))
		wantCode(t, err, codes.Unavailable)
		if _, err := os.Stat(e.home("ran")); err == nil || g.count() != 0 {
			t.Error("a refused command ran")
		}
		e.noJournal("c")
		// It is full for a moment only: a dropped journal counts until its
		// files are gone.
		e.journal("a").Discard()
		waitFor(t, "room for a journal", func() bool {
			err := e.exec(e.execReq("c", "true"), nil).wait(t)
			if err != nil && status.Code(err) != codes.Unavailable {
				t.Fatal(err)
			}
			return err == nil
		})
	})
	// A journal the store could not read keeps its id but is not found.
	t.Run("LeftInPlace", func(t *testing.T) {
		g := &capGuest{}
		e := capSetup(t, harnessOptions{wrapGuest: g.wrap})
		if err := os.MkdirAll(filepath.Join(e.h.dataDir, outputDir, e.id, "cmd"), 0o700); err != nil {
			t.Fatal(err)
		}
		wantCode(t, e.exec(e.execReq("cmd", "touch ran"), nil).wait(t), codes.AlreadyExists)
		_, err := e.h.mg.StartProcess(t.Context(), e.startReq(1, "cmd", "touch ran"))
		wantCode(t, err, codes.AlreadyExists)
		if _, err := os.Stat(e.home("ran")); err == nil || g.count() != 0 {
			t.Error("a refused command ran")
		}
		// Its process, if the guest has it, is still returned.
		plain := e.startReq(2, "", "true")
		plain.Capture = nil
		p := e.start(plain)
		if again := e.start(e.startReq(2, "cmd", "true")); again.Pid != p.Pid {
			t.Errorf("pid %d, want %d", again.Pid, p.Pid)
		}
	})
}

// --- The follower ------------------------------------------------------------------

// capAttach is an attached stream that ends with ctx.
type capAttach struct {
	grpc.ServerStreamingServer[nodev1.ProcessEvent]
	ctx context.Context
}

func (s *capAttach) Context() context.Context { return s.ctx }

// TestCaptureProcessLost: a process whose end the guest did not see, or that
// it does not know any more, is lost.
func TestCaptureProcessLost(t *testing.T) {
	for name, get := range map[string]func(func() (*nodev1.ProcessOutput, error)) (*nodev1.ProcessOutput, error){
		"NoExit": func(real func() (*nodev1.ProcessOutput, error)) (*nodev1.ProcessOutput, error) {
			out, err := real()
			if err == nil {
				out.Process.State, out.Process.Exit = nodev1.ProcessState_PROCESS_STATE_LOST, nil
			}
			return out, err
		},
		"Unknown": func(func() (*nodev1.ProcessOutput, error)) (*nodev1.ProcessOutput, error) {
			return nil, status.Error(codes.NotFound, "no such process")
		},
	} {
		t.Run(name, func(t *testing.T) {
			g := &capGuest{}
			agent, restart := context.WithCancel(t.Context())
			defer restart()
			g.attach = func(req *guestv1.AttachProcessRequest, st grpc.ServerStreamingServer[nodev1.ProcessEvent]) error {
				return g.GuestServer.AttachProcess(req, &capAttach{ServerStreamingServer: st, ctx: agent})
			}
			e := capSetup(t, harnessOptions{wrapGuest: g.wrap})
			e.start(e.startReq(1, "cmd", "echo up; "+capWait("go")))
			e.waitSize("cmd", 3)
			// The guest agent starts again: its streams end, and this is what
			// it says from then on.
			g.set(func() {
				g.get = func(_ context.Context, _ *guestv1.GetProcessRequest, real func() (*nodev1.ProcessOutput, error)) (*nodev1.ProcessOutput, error) {
					return get(real)
				}
			})
			restart()
			e.wantEnd("cmd", capLost, true)
			e.wantOutput("cmd", outjournal.Stdout, "up\n")
		})
	}
}

// TestCaptureLogChanged: what a sandbox does to its own log changes no byte
// the journal has, and the process's end is still recorded.
func TestCaptureLogChanged(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(path string) error
	}{
		{"Shortened", func(path string) error { return os.Truncate(path, 2) }},
		{"Emptied", func(path string) error { return os.Truncate(path, 0) }},
		{"Removed", os.Remove},
		{"Refilled", func(path string) error {
			return errors.Join(os.Remove(path), os.WriteFile(path, []byte("new"), 0o644))
		}},
		{"Fifo", func(path string) error { return errors.Join(os.Remove(path), syscall.Mkfifo(path, 0o644)) }},
		{"Directory", func(path string) error { return errors.Join(os.Remove(path), os.Mkdir(path, 0o755)) }},
		{"Symlink", func(path string) error {
			// To a longer file: following it would go on from its middle.
			target := path + ".target"
			return errors.Join(os.Remove(path), os.WriteFile(target, []byte("not the process's output"), 0o644), os.Symlink(target, path))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := capSetup(t, harnessOptions{})
			e.start(e.startReq(1, "cmd", "echo before; echo e1 >&2; "+capWait("cut")+"echo e2 >&2; exit 5"))
			e.waitSize("cmd", 7)
			if err := tc.change(e.log(1)); err != nil {
				t.Fatal(err)
			}
			j := e.journal("cmd")
			waitFor(t, "the cut", func() bool { return j.IsCut(outjournal.Stdout) })
			e.touch("cut")
			if f := e.wantEnd("cmd", capExited, true); f.Exit.GetExitCode() != 5 || f.StdoutBytes != 7 {
				t.Errorf("end = %v", f)
			}
			e.wantOutput("cmd", outjournal.Stdout, "before\n")
			e.wantOutput("cmd", outjournal.Stderr, "e1\ne2\n")
		})
	}
	// Between two looks and with the process's end at once.
	t.Run("AtTheEnd", func(t *testing.T) {
		e := capSetup(t, harnessOptions{})
		e.start(e.startReq(1, "cmd", "echo before; "+capWait("cut")+": > .bbraft/processes/1.log"))
		e.waitSize("cmd", 7)
		e.touch("cut")
		e.wantEnd("cmd", capExited, true)
		e.wantOutput("cmd", outjournal.Stdout, "before\n")
	})
}

// TestCaptureCap: a detached process past max_stream_bytes keeps a prefix;
// the rest is one gap up to its size, and the other stream stays whole.
func TestCaptureCap(t *testing.T) {
	e := capSetup(t, harnessOptions{})
	req := e.startReq(1, "cmd", "seq 100000; echo e1 >&2; "+capWait("go")+"seq 1000; echo e2 >&2")
	req.Capture.MaxStreamBytes = 1000
	e.start(req)
	e.waitSize("cmd", 1000)
	j := e.journal("cmd")
	waitFor(t, "stderr", func() bool { return j.End(outjournal.Stderr) == 3 })
	e.touch("go")
	f := e.wantEnd("cmd", capExited, true)
	whole, err := os.ReadFile(e.log(1))
	if err != nil {
		t.Fatal(err)
	}
	if got, gap := e.read("cmd", outjournal.Stdout); got != string(whole[:1000]) || !gap || f.StdoutBytes != int64(len(whole)) {
		t.Errorf("kept %d bytes, gap %v, end at %d of %d", len(got), gap, f.StdoutBytes, len(whole))
	}
	e.wantOutput("cmd", outjournal.Stderr, "e1\ne2\n")
}

// TestCaptureNoisySandbox: a sandbox that fills its bound neither takes more
// nor harms another one; once there is room its detached process goes on
// without a gap.
func TestCaptureNoisySandbox(t *testing.T) {
	const bound = 512 << 10
	capGoroutines(t)
	h := newHarness(t, harnessOptions{configure: func(cfg *Config) { cfg.OutputJournalMaxPerSandbox = bound }})
	noisy, quiet := capNew(t, h), capNew(t, h)
	if err := noisy.exec(noisy.execReq("exec", "head -c 1000000 /dev/zero"), nil).wait(t); err != nil {
		t.Fatal(err)
	}
	if f := noisy.wantEnd("exec", capExited, true); f.StdoutBytes != 1000000 {
		t.Errorf("the noisy Exec ends at %d", f.StdoutBytes)
	}
	noisy.start(noisy.startReq(1, "proc", "seq 120000; "+capWait("go")))
	waitFor(t, "the noisy process to run", func() bool {
		st, err := os.Stat(noisy.log(1))
		return err == nil && st.Size() > 700000
	})

	const n = 20000
	quiet.start(quiet.startReq(1, "proc", "seq "+strconv.Itoa(n)))
	x := quiet.exec(quiet.execReq("exec", "seq "+strconv.Itoa(n)), nil)
	if err := x.wait(t); err != nil {
		t.Fatal(err)
	}
	for _, cmd := range []string{"exec", "proc"} {
		quiet.wantEnd(cmd, capExited, false)
		quiet.wantOutput(cmd, outjournal.Stdout, x.stdout())
	}
	// Output and, on top, the fixed cost of at most a quarter.
	if used := h.mg.output.store.Bytes(); used > bound*5/4+uint64(len(x.stdout()))*3 {
		t.Errorf("the journals use %d bytes", used)
	}

	// Paused, not given up.
	proc := noisy.journal("proc")
	if proc.Ended() || proc.End(outjournal.Stdout) >= 700000 {
		t.Fatalf("the noisy process is at %d, ended %v", proc.End(outjournal.Stdout), proc.Ended())
	}
	noisy.journal("exec").Discard()
	whole, err := os.ReadFile(noisy.log(1))
	if err != nil {
		t.Fatal(err)
	}
	// The collector's part: acknowledge what is there, so more fits.
	var got strings.Builder
	waitFor(t, "the noisy process's output", func() bool {
		r, err := h.mg.output.store.Read(noisy.id, "proc", outjournal.Stdout, int64(got.Len()), 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		if r.Offset != int64(got.Len()) {
			t.Fatalf("a gap before %d", r.Offset)
		}
		got.Write(r.Data)
		proc.Ack(int64(got.Len()), 0, false)
		return got.Len() == len(whole)
	})
	if got.String() != string(whole) {
		t.Error("the journal differs from the log")
	}
	noisy.touch("go")
	noisy.wantEnd("proc", capExited, false)
}

// TestCaptureEndWithoutRoom: a process that ends before there is room gets a
// gap and its end.
func TestCaptureEndWithoutRoom(t *testing.T) {
	e := capSetup(t, harnessOptions{configure: func(cfg *Config) { cfg.OutputJournalMaxPerSandbox = outjournal.MinSandboxBytes }})
	e.start(e.startReq(1, "cmd", "seq 100000; exit 6"))
	f := e.wantEnd("cmd", capExited, true)
	whole, err := os.ReadFile(e.log(1))
	if err != nil {
		t.Fatal(err)
	}
	got, gap := e.read("cmd", outjournal.Stdout)
	if !gap || f.StdoutBytes != int64(len(whole)) || f.Exit.GetExitCode() != 6 {
		t.Errorf("end = %v, gap %v, log of %d", f, gap, len(whole))
	}
	if got == "" || !strings.HasPrefix(string(whole), got) {
		t.Errorf("kept %d bytes that are no prefix of the log", len(got))
	}
}

// TestCaptureHostileGuest: sizes, offsets and frames a sandbox can make up
// neither hang the node nor get a byte into a journal at a wrong place.
func TestCaptureHostileGuest(t *testing.T) {
	process := func(state nodev1.ProcessState, size int64) *nodev1.Process {
		p := &nodev1.Process{ProcessId: 1, State: state, StdoutSize: size, StderrSize: size}
		if state == nodev1.ProcessState_PROCESS_STATE_EXITED {
			p.Exit = &nodev1.ExecEvent_Exit{ExitCode: new(int32(0))}
		}
		return p
	}
	const (
		running = nodev1.ProcessState_PROCESS_STATE_RUNNING
		exited  = nodev1.ProcessState_PROCESS_STATE_EXITED
	)
	// setup starts a real process that printed "real\n" and returns once it is
	// in the journal. The guest then lies.
	setup := func(t *testing.T) (*capVM, *capGuest) {
		g := &capGuest{}
		e := capSetup(t, harnessOptions{wrapGuest: g.wrap})
		e.start(e.startReq(1, "cmd", "echo real; "+capWait("go")))
		e.waitSize("cmd", 5)
		return e, g
	}
	for name, size := range map[string]int64{"Negative": -1, "Huge": 1 << 50, "Max": 1<<63 - 1, "Backwards": 2} {
		t.Run(name, func(t *testing.T) {
			e, g := setup(t)
			g.set(func() {
				g.get = func(_ context.Context, req *guestv1.GetProcessRequest, _ func() (*nodev1.ProcessOutput, error)) (*nodev1.ProcessOutput, error) {
					// Claims a size and never has the bytes.
					return &nodev1.ProcessOutput{Process: process(exited, size), StdoutOffset: req.GetStdoutOffset(), StderrOffset: req.GetStderrOffset()}, nil
				}
			})
			e.touch("go") // the attached stream ends; its record is the real one
			e.end("cmd")
			e.wantOutput("cmd", outjournal.Stdout, "real\n")

			_, err := e.h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: e.id, GraceSeconds: 1})
			if err != nil {
				t.Error(err)
			}
		})
		t.Run(name+"AtTheStop", func(t *testing.T) {
			e, g := setup(t)
			g.set(func() {
				g.get = func(_ context.Context, req *guestv1.GetProcessRequest, _ func() (*nodev1.ProcessOutput, error)) (*nodev1.ProcessOutput, error) {
					return &nodev1.ProcessOutput{Process: process(running, size), StdoutOffset: req.GetStdoutOffset(), StderrOffset: req.GetStderrOffset()}, nil
				}
			})
			begin := time.Now()
			if _, err := e.h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: e.id, GraceSeconds: 1}); err != nil {
				t.Error(err)
			}
			if d := time.Since(begin); d > 5*time.Second {
				t.Errorf("the stop took %v", d)
			}
			e.wantEnd("cmd", capStopped, true)
			e.wantOutput("cmd", outjournal.Stdout, "real\n")
		})
	}
	// A sparse log of a petabyte: real zeros without end. The bound of the
	// journal ends it.
	t.Run("Sparse", func(t *testing.T) {
		g := &capGuest{}
		e := capSetup(t, harnessOptions{wrapGuest: g.wrap, configure: func(cfg *Config) { cfg.OutputJournalMaxPerSandbox = 1 << 20 }})
		const size = 1 << 50
		e.start(e.startReq(1, "cmd", "true"))
		e.end("cmd")
		zeros := make([]byte, 8<<20)
		g.set(func() {
			g.get = func(_ context.Context, req *guestv1.GetProcessRequest, real func() (*nodev1.ProcessOutput, error)) (*nodev1.ProcessOutput, error) {
				if req.GetProcessId() != 2 || g.GuestServer == nil {
					return real()
				}
				if _, err := real(); err != nil {
					return nil, err
				}
				p := process(exited, size)
				p.ProcessId = 2
				// More than was asked for, too.
				return &nodev1.ProcessOutput{Process: p, Stdout: zeros, StdoutOffset: req.GetStdoutOffset(), StderrOffset: req.GetStderrOffset()}, nil
			}
		})
		e.start(e.startReq(2, "big", "true"))
		f := e.wantEnd("big", capExited, true)
		if f.StdoutBytes != size {
			t.Errorf("end = %v", f)
		}
		if used := e.h.mg.output.store.Bytes(); used > 2<<20 {
			t.Errorf("the journals use %d bytes", used)
		}
	})
	// Attached streams that break every rule; the honest process goes on and
	// its journal must end up right through later streams.
	for name, events := range map[string][]*nodev1.ProcessEvent{
		"Empty":          {{}},
		"NoAttached":     {{Event: &nodev1.ProcessEvent_Stdout{Stdout: &nodev1.ProcessEvent_Chunk{Data: []byte("x"), NextOffset: 1}}}},
		"OtherOffset":    {{Event: &nodev1.ProcessEvent_Attached_{Attached: &nodev1.ProcessEvent_Attached{Process: process(running, 9), StdoutOffset: 1 << 40}}}},
		"NegativeOffset": {{Event: &nodev1.ProcessEvent_Attached_{Attached: &nodev1.ProcessEvent_Attached{Process: process(running, 9), StdoutOffset: -5}}}},
		"Jump": {
			{Event: &nodev1.ProcessEvent_Attached_{Attached: &nodev1.ProcessEvent_Attached{Process: process(running, 9)}}},
			{Event: &nodev1.ProcessEvent_Stdout{Stdout: &nodev1.ProcessEvent_Chunk{Data: []byte("x"), NextOffset: 1 << 62}}},
		},
		"NoEnd": {{Event: &nodev1.ProcessEvent_Attached_{Attached: &nodev1.ProcessEvent_Attached{Process: process(running, 0)}}}},
	} {
		t.Run("Attach"+name, func(t *testing.T) {
			g := &capGuest{}
			g.attach = func(_ *guestv1.AttachProcessRequest, st grpc.ServerStreamingServer[nodev1.ProcessEvent]) error {
				g.set(func() { g.attach = nil }) // the next one is honest
				for _, ev := range events {
					if err := st.Send(ev); err != nil {
						return err
					}
				}
				return nil
			}
			e := capSetup(t, harnessOptions{wrapGuest: g.wrap})
			e.start(e.startReq(1, "cmd", "echo real; "+capWait("go")+"echo end"))
			e.waitSize("cmd", 5)
			e.touch("go")
			e.wantEnd("cmd", capExited, false)
			e.wantOutput("cmd", outjournal.Stdout, "real\nend\n")
		})
	}
	// A stream that ends at once, over and over, must not spin.
	t.Run("AttachAlwaysEnds", func(t *testing.T) {
		g := &capGuest{}
		g.attach = func(*guestv1.AttachProcessRequest, grpc.ServerStreamingServer[nodev1.ProcessEvent]) error { return nil }
		e := capSetup(t, harnessOptions{wrapGuest: g.wrap})
		e.start(e.startReq(1, "cmd", capWait("go")))
		time.Sleep(1500 * time.Millisecond)
		g.mu.Lock()
		attachs, gets := g.attachs, g.gets
		g.mu.Unlock()
		if attachs > 4 || gets > 8 {
			t.Errorf("%d attached streams and %d looks in 1.5 s", attachs, gets)
		}
	})
}

// --- StopVM's drain and races ----------------------------------------------------------

// TestCaptureStopDrainsFastWriter: over 200 stops under a process that writes
// as fast as it can, the journal is a correct prefix of its log and has
// everything that was there when the stop began.
func TestCaptureStopDrainsFastWriter(t *testing.T) {
	rounds := 200
	if testing.Short() {
		rounds = 20
	}
	e, _ := capReset(t, resetvmOptions{})
	for i := range rounds {
		pid, cmd, quit := uint32(i+1), "cmd-"+strconv.Itoa(i), "quit-"+strconv.Itoa(i)
		e.start(e.startReq(pid, cmd, "ulimit -t 20; n=0; while [ ! -e "+quit+" ]; do echo line $n; n=$((n+1)); done"))
		size := func() int64 {
			st, err := os.Stat(e.log(pid))
			if err != nil {
				t.Fatal(err)
			}
			return st.Size()
		}
		waitFor(t, "output", func() bool { return size() > int64(i%7)*1000 })
		before := size()
		e.stop()
		e.touch(quit)
		f := e.wantEnd(cmd, capStopped, false)
		whole, err := os.ReadFile(e.log(pid))
		if err != nil {
			t.Fatal(err)
		}
		got, gap := e.read(cmd, outjournal.Stdout)
		if gap || !strings.HasPrefix(string(whole), got) || f.StdoutBytes != int64(len(got)) || int64(len(got)) < before {
			t.Fatalf("round %d: %d bytes, gap %v, end %d; the log had %d at the stop", i, len(got), gap, f.StdoutBytes, before)
		}
		e.journal(cmd).Discard()
		if t.Failed() {
			return
		}
		if _, err := e.h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: e.id}); err != nil {
			t.Fatal(err)
		}
	}
}

// TestCaptureStopEndedProcess: a process that ended before the cut is EXITED,
// also when its follower had not seen it.
func TestCaptureStopEndedProcess(t *testing.T) {
	g := &capGuest{}
	g.attach = func(_ *guestv1.AttachProcessRequest, st grpc.ServerStreamingServer[nodev1.ProcessEvent]) error {
		<-st.Context().Done() // says nothing
		return st.Context().Err()
	}
	e := capSetup(t, harnessOptions{wrapGuest: g.wrap})
	e.start(e.startReq(1, "cmd", "echo done; exit 8"))
	waitFor(t, "the process to end", func() bool {
		p, err := g.GuestServer.GetProcess(t.Context(), &guestv1.GetProcessRequest{ProcessId: 1})
		return err == nil && p.Process.State == nodev1.ProcessState_PROCESS_STATE_EXITED
	})
	if _, err := e.h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: e.id, GraceSeconds: 1}); err != nil {
		t.Fatal(err)
	}
	if f := e.wantEnd("cmd", capExited, false); f.Exit.GetExitCode() != 8 {
		t.Errorf("end = %v", f)
	}
	e.wantOutput("cmd", outjournal.Stdout, "done\n")
}

// TestCaptureStopHungGuest: a guest that answers nothing costs a stop the
// drain's bound, for all processes together, and nothing else.
func TestCaptureStopHungGuest(t *testing.T) {
	g := &capGuest{}
	e := capSetup(t, harnessOptions{wrapGuest: g.wrap})
	for i := range uint32(5) {
		e.start(e.startReq(i+1, "cmd-"+strconv.Itoa(int(i)), "echo up; "+capWait("go")))
		e.waitSize("cmd-"+strconv.Itoa(int(i)), 3)
	}
	g.set(func() {
		g.get = func(ctx context.Context, _ *guestv1.GetProcessRequest, _ func() (*nodev1.ProcessOutput, error)) (*nodev1.ProcessOutput, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}
	})
	begin := time.Now()
	if _, err := e.h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: e.id, GraceSeconds: 1}); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(begin); d < outputDrainBound || d > outputDrainBound+5*time.Second {
		t.Errorf("the stop took %v", d)
	}
	for i := range 5 {
		e.wantEnd("cmd-"+strconv.Itoa(i), capStopped, true)
	}
}

// TestCaptureStopWaitsForStart: a start in flight is part of the drain.
func TestCaptureStopWaitsForStart(t *testing.T) {
	g := &capGuest{}
	entered, release := make(chan struct{}), make(chan struct{})
	g.start = func(ctx context.Context, real func(context.Context) (*nodev1.Process, error)) (*nodev1.Process, error) {
		close(entered)
		<-release
		return real(ctx)
	}
	e := capSetup(t, harnessOptions{wrapGuest: g.wrap})
	started, stopped := make(chan error, 1), make(chan error, 1)
	go func() {
		p, err := e.h.mg.StartProcess(t.Context(), e.startReq(1, "cmd", "echo up; sleep 20"))
		if err == nil {
			e.reap(p)
		}
		started <- err
	}()
	<-entered
	go func() {
		_, err := e.h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: e.id, GraceSeconds: 1})
		stopped <- err
	}()
	resetvmWaitState(t, e.h.mg, e.id, nodev1.VMState_VM_STATE_STOPPING)
	close(release)
	if err := errors.Join(<-started, <-stopped); err != nil {
		t.Fatal(err)
	}
	e.wantEnd("cmd", capStopped, false)
}

// TestCaptureStopHungStart: a start that outlasts the drain is cut with the
// VM. The process may run, so it has an end.
func TestCaptureStopHungStart(t *testing.T) {
	g := &capGuest{}
	entered, release := make(chan struct{}), make(chan struct{})
	e, _ := capReset(t, resetvmOptions{wrapGuest: g.wrap})
	g.set(func() {
		g.start = func(context.Context, func(context.Context) (*nodev1.Process, error)) (*nodev1.Process, error) {
			close(entered)
			<-release // deaf to its context
			return nil, status.Error(codes.Canceled, "too late")
		}
	})
	t.Cleanup(func() { close(release) })
	started := make(chan error, 1)
	go func() {
		_, err := e.h.mg.StartProcess(t.Context(), e.startReq(1, "cmd", "echo up"))
		started <- err
	}()
	<-entered
	begin := time.Now()
	e.stop()
	if d := time.Since(begin); d < outputDrainBound || d > outputDrainBound+5*time.Second {
		t.Errorf("the stop took %v", d)
	}
	e.wantEnd("cmd", capStopped, true)
	select {
	case err := <-started:
		wantCode(t, err, codes.Unavailable)
	case <-time.After(5 * time.Second):
		t.Error("the start did not return")
	}
}

// TestCaptureShutdownDuringDrain: the shutdown cuts a stop's drain short and
// waits for the stop, which really ends the VM: STOPPED is true.
func TestCaptureShutdownDuringDrain(t *testing.T) {
	g := &capGuest{}
	e, _ := capReset(t, resetvmOptions{wrapGuest: g.wrap})
	e.start(e.startReq(1, "cmd", "echo up; "+capWait("go")))
	e.waitSize("cmd", 3)
	g.set(func() {
		g.get = func(ctx context.Context, _ *guestv1.GetProcessRequest, _ func() (*nodev1.ProcessOutput, error)) (*nodev1.ProcessOutput, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}
	})
	stopped := make(chan error, 1)
	go func() {
		_, err := e.h.mg.StopVM(context.Background(), &nodev1.StopVMRequest{SandboxId: e.id, GraceSeconds: 1})
		stopped <- err
	}()
	resetvmWaitState(t, e.h.mg, e.id, nodev1.VMState_VM_STATE_STOPPING)
	begin := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := errors.Join(e.h.mg.Shutdown(ctx), <-stopped); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(begin); d > 5*time.Second {
		t.Errorf("the shutdown took %v", d)
	}
	store, err := openOutputs(e.h.dataDir, &Config{OutputJournalMax: 1 << 30, OutputJournalMaxPerSandbox: 1 << 28, Log: quietLog()})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	j, ok := store.Get(e.id, "cmd")
	if !ok {
		t.Fatal("the journal is gone")
	}
	if f := j.Status().End; f.GetStatus() != capStopped || !f.GetTruncated() {
		t.Errorf("end = %v, want STOPPED, truncated", f)
	}
}

// TestCaptureStartAfterFence: the fence ends what it found and nothing that a
// StartVM right after it started.
func TestCaptureStartAfterFence(t *testing.T) {
	e, _ := capReset(t, resetvmOptions{})
	for round := range 10 {
		old, fresh := "old-"+strconv.Itoa(round), "new-"+strconv.Itoa(round)
		e.start(e.startReq(uint32(2*round+1), old, "echo up; "+capWait("go")))
		fenced := make(chan struct{})
		go func() {
			defer close(fenced)
			e.h.mg.Fence(t.Context(), 60)
		}()
		// As soon as the VM is STOPPED, maybe before Fence returns.
		waitFor(t, "StartVM after the fence", func() bool {
			vm, err := e.h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: e.id})
			if err != nil || vm.State != nodev1.VMState_VM_STATE_STOPPED {
				return false
			}
			_, err = e.h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: e.id})
			return err == nil
		})
		e.start(e.startReq(uint32(2*round+2), fresh, "echo up; "+capWait("done-"+strconv.Itoa(round))+"echo down"))
		x := e.exec(e.execReq("exec-"+strconv.Itoa(round), "echo up; "+capWait("done-"+strconv.Itoa(round))), nil)
		waitFor(t, "the Exec's output", func() bool { return x.stdout() == "up\n" })
		<-fenced
		e.wantEnd(old, capStopped, true)
		if e.journal(fresh).Ended() || e.journal("exec-"+strconv.Itoa(round)).Ended() {
			t.Fatal("the fence ended a command that started after it")
		}
		e.touch("done-" + strconv.Itoa(round))
		if err := x.wait(t); err != nil {
			t.Error(err)
		}
		e.wantEnd("exec-"+strconv.Itoa(round), capExited, false)
		e.wantEnd(fresh, capExited, false)
		e.wantOutput(fresh, outjournal.Stdout, "up\ndown\n")
	}
}

// TestCaptureStartRaces: whatever a start runs into, the sandbox is left
// without a journal that nobody will end.
func TestCaptureStartRaces(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(t *testing.T, e *capVM) error
	}{
		{"Stop", func(t *testing.T, e *capVM) error {
			_, err := e.h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: e.id, GraceSeconds: 1})
			return err
		}},
		{"Reset", func(t *testing.T, e *capVM) error {
			_, err := e.h.mg.ResetVM(t.Context(), &nodev1.ResetVMRequest{SandboxId: e.id})
			return err
		}},
		{"Delete", func(t *testing.T, e *capVM) error {
			// The fake guest's files are in the VM's directory, where a process
			// that was just started can still write while it is removed. Only
			// that is tried again.
			for {
				_, err := e.h.mg.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: e.id})
				if err == nil || !strings.Contains(err.Error(), "directory not empty") {
					return err
				}
				time.Sleep(10 * time.Millisecond)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first, env := capReset(t, resetvmOptions{})
			env.h.delete(first.id)
			for round := range 25 {
				env.id = ids.Sandbox()
				env.create()
				e := &capVM{t: t, h: env.h, id: env.id}
				var wg sync.WaitGroup
				for i := range 4 {
					wg.Go(func() {
						time.Sleep(time.Duration(round*i) * 100 * time.Microsecond)
						p, err := e.h.mg.StartProcess(t.Context(), e.startReq(uint32(i+1), "proc-"+strconv.Itoa(i), "echo up; sleep 2"))
						if err == nil {
							e.reap(p)
						}
					})
					wg.Go(func() {
						_ = e.h.mg.Exec(e.execReq("exec-"+strconv.Itoa(i), "echo up; sleep 2"), &capStream{ctx: t.Context()})
					})
				}
				time.Sleep(time.Duration(round%5) * time.Millisecond)
				if err := tc.run(t, e); err != nil {
					t.Fatal(err)
				}
				wg.Wait()
				// A reset VM runs on, so what started after the reset ends by
				// itself.
				waitFor(t, "every journal to have an end", func() bool { return len(e.h.mg.output.store.Unfinished(e.id)) == 0 })
				if tc.name != "Delete" {
					capEndGuestProcesses(t, env.h)
					env.h.delete(e.id)
				}
			}
		})
	}
}

// capEndGuestProcesses ends every detached process of the fake guests and
// returns once each is final. A real reset or stop ends the guest's
// processes with its RAM; the fake guest's run on this host in the VM's
// directory and outlive the fake QEMU, and the supervisor of one that ends
// writes its exit record through a directory handle it holds, also into a
// directory DeleteVM has set aside, whose RemoveAll then finds it not empty.
// KillProcess returns after that record is written and the handle closed; a
// process that already ended, or another guest's id, returns at once.
func capEndGuestProcesses(t *testing.T, h *harness) {
	t.Helper()
	h.dialer.mu.Lock()
	services := slices.Clone(h.dialer.services)
	started := slices.Sorted(maps.Keys(h.dialer.started))
	h.dialer.mu.Unlock()
	for _, svc := range services {
		for _, id := range started {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			_, err := svc.KillProcess(ctx, &guestv1.KillProcessRequest{ProcessId: id, GraceSeconds: 1})
			cancel()
			if err != nil && status.Code(err) != codes.NotFound {
				t.Fatalf("end process %d of a fake guest: %v", id, err)
			}
		}
	}
}

// heldStart is a StartProcess for process 1 under another command id, which
// will be refused, held back before it does anything.
func (e *capVM) heldStart() (run func()) {
	e.t.Helper()
	c, client := e.admit(1, "cmd-2", "true")
	return func() {
		e.t.Helper()
		e.h.mg.runStart(c, client, &guestv1.StartProcessRequest{ProcessId: 1, Command: "true"})
		wantCode(e.t, c.err, codes.AlreadyExists)
	}
}

// TestCaptureRefusedStartDrained: a start in flight that will be refused does
// not hide the running process with its process_id from a stop's drain.
func TestCaptureRefusedStartDrained(t *testing.T) {
	e, _ := capReset(t, resetvmOptions{})
	e.start(e.startReq(1, "cmd", "echo up; "+capWait("go")))
	e.waitSize("cmd", 3)
	run := e.heldStart()
	stopped := make(chan error, 1)
	go func() {
		_, err := e.h.mg.StopVM(context.Background(), &nodev1.StopVMRequest{SandboxId: e.id, GraceSeconds: 1})
		stopped <- err
	}()
	resetvmWaitState(t, e.h.mg, e.id, nodev1.VMState_VM_STATE_STOPPING)
	run()
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
	e.wantEnd("cmd", capStopped, false)
	e.wantOutput("cmd", outjournal.Stdout, "up\n")
}

// TestCaptureRefusedStartFollowed: nor from a session that begins meanwhile,
// which leaves the process to the start.
func TestCaptureRefusedStartFollowed(t *testing.T) {
	e, env := capReset(t, resetvmOptions{})
	e.start(e.startReq(1, "cmd", "echo up; "+capWait("go")+"echo down"))
	e.waitSize("cmd", 3)
	run := e.heldStart()
	// A delete that fails ends the session and begins a new one.
	before := sessionLive(t, e.h.mg, e.id)
	env.proc.setStopErr(errors.New("still running"))
	_, err := e.h.mg.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: e.id})
	wantCode(t, err, codes.Internal)
	env.proc.setStopErr(nil)
	if sessionLive(t, e.h.mg, e.id) == before {
		t.Fatal("the session was not replaced")
	}
	waitFor(t, "the old follower to leave", func() bool {
		e.h.mg.output.mu.Lock()
		defer e.h.mg.output.mu.Unlock()
		return len(e.h.mg.output.followers) == 0
	})
	run()
	e.touch("go")
	e.wantEnd("cmd", capExited, false)
	e.wantOutput("cmd", outjournal.Stdout, "up\ndown\n")
}
