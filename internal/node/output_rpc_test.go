package node

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/node/outjournal"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// --- The server's side ------------------------------------------------------------

// outServer is what a server durably stored of one sandbox's commands. It
// takes bytes as the contract tells a server to: by offset, dropping what it
// already has.
type outServer struct {
	t  *testing.T
	id string

	mu    sync.Mutex
	data  map[string]*[2][]byte
	ended map[string]*nodev1.OutputFinished
}

func newOutServer(t *testing.T, id string) *outServer {
	return &outServer{t: t, id: id, data: map[string]*[2][]byte{}, ended: map[string]*nodev1.OutputFinished{}}
}

// take stores one event and returns the ack for all that is stored.
func (s *outServer) take(ev *nodev1.OutputEvent) *nodev1.OutputAck {
	s.mu.Lock()
	defer s.mu.Unlock()
	cmd := ev.CommandId
	if ev.SandboxId != s.id {
		s.t.Errorf("an event of sandbox %s", ev.SandboxId)
		return nil
	}
	if s.data[cmd] == nil {
		s.data[cmd] = new([2][]byte)
	}
	have := s.data[cmd]
	switch e := ev.Event.(type) {
	case *nodev1.OutputEvent_Started:
		if e.Started.StdoutOffset > int64(len(have[0])) || e.Started.StderrOffset > int64(len(have[1])) {
			s.t.Errorf("%s started at %v, beyond the %d and %d bytes stored", cmd, e.Started, len(have[0]), len(have[1]))
		}
	case *nodev1.OutputEvent_Chunk:
		i := 0
		if e.Chunk.Stream == nodev1.OutputStream_OUTPUT_STREAM_STDERR {
			i = 1
		}
		off, size := e.Chunk.Offset, int64(len(have[i]))
		if off > size {
			s.t.Errorf("%s: a chunk at %d, %d bytes stored", cmd, off, size)
			return nil
		}
		known := min(size-off, int64(len(e.Chunk.Data)))
		if !bytes.Equal(have[i][off:off+known], e.Chunk.Data[:known]) {
			s.t.Errorf("%s: other bytes at %d than before", cmd, off)
		}
		have[i] = append(have[i], e.Chunk.Data[known:]...)
	case *nodev1.OutputEvent_Gap:
		s.t.Errorf("%s: a gap %v", cmd, e.Gap)
	case *nodev1.OutputEvent_Finished:
		s.ended[cmd] = e.Finished
	}
	return &nodev1.OutputAck{
		SandboxId: s.id, CommandId: cmd, StdoutOffset: int64(len(have[0])), StderrOffset: int64(len(have[1])),
		Finished: s.ended[cmd] != nil,
	}
}

func (s *outServer) end(cmd string) *nodev1.OutputFinished {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ended[cmd]
}

func (s *outServer) size(cmd string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.data[cmd] == nil {
		return 0
	}
	return len(s.data[cmd][0])
}

// want compares a command's stored output with what the test made.
func (s *outServer) want(cmd string, stdout, stderr []byte) {
	s.t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	got := s.data[cmd]
	if got == nil {
		s.t.Errorf("nothing of %s arrived", cmd)
		return
	}
	if !bytes.Equal(got[0], stdout) || !bytes.Equal(got[1], stderr) {
		s.t.Errorf("%s: %d and %d bytes arrived, want %d and %d, or they differ", cmd, len(got[0]), len(got[1]), len(stdout), len(stderr))
	}
}

// outStream is one CollectOutput stream that is read in the background.
type outStream struct {
	t      *testing.T
	st     grpc.BidiStreamingClient[nodev1.OutputAck, nodev1.OutputEvent]
	cancel context.CancelFunc
	done   chan struct{}
	err    error // of the stream, once done; nil for OK

	mu sync.Mutex // held from an event to its ack: one sender at a time
}

// outCollect opens a stream. each gets every event and returns the ack to
// send, or nil. A nil each reads nothing until drain is called.
func outCollect(t *testing.T, c nodev1.NodeClient, each func(*nodev1.OutputEvent) *nodev1.OutputAck) *outStream {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	st, err := c.CollectOutput(ctx)
	if err != nil {
		cancel()
		t.Fatalf("CollectOutput: %v", err)
	}
	s := &outStream{t: t, st: st, cancel: cancel, done: make(chan struct{})}
	if each != nil {
		s.drain(each)
	}
	t.Cleanup(func() {
		cancel()
		if each != nil {
			<-s.done
		}
	})
	return s
}

// drain reads the stream to its end in the background.
func (s *outStream) drain(each func(*nodev1.OutputEvent) *nodev1.OutputAck) {
	go func() {
		defer close(s.done)
		for {
			ev, err := s.st.Recv()
			if err != nil {
				if !errors.Is(err, io.EOF) {
					s.err = err
				}
				return
			}
			s.mu.Lock()
			if ack := each(ev); ack != nil {
				_ = s.st.Send(ack) // a cut stream shows in Recv
			}
			s.mu.Unlock()
		}
	}()
}

// closeSend half-closes the stream, after the ack of every event that each saw.
func (s *outStream) closeSend() {
	s.t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.st.CloseSend(); err != nil {
		s.t.Fatal(err)
	}
}

// end waits for the stream's status.
func (s *outStream) end() error {
	s.t.Helper()
	select {
	case <-s.done:
		return s.err
	case <-time.After(20 * time.Second):
		s.t.Fatal("the CollectOutput stream did not end")
		return nil
	}
}

func (s *outStream) running() {
	s.t.Helper()
	select {
	case <-s.done:
		s.t.Errorf("the CollectOutput stream ended: %v", s.err)
	default:
	}
}

func outIgnore(*nodev1.OutputEvent) *nodev1.OutputAck { return nil }

// outBytes writes n random bytes to a file in the VM's home.
func (e *capVM) outBytes(name string, n int) []byte {
	e.t.Helper()
	rng := rand.New(rand.NewPCG(uint64(n), 59))
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(rng.Uint32())
	}
	if err := os.WriteFile(e.home(name), b, 0o644); err != nil {
		e.t.Fatal(err)
	}
	return b
}

// --- The calls --------------------------------------------------------------------

// TestOutputEndToEnd: the output of an Exec and of a detached process reaches
// a server byte for byte, over a stream that is cut half way and the next one.
// When the server acknowledged both ends nothing of them is left on the disk.
func TestOutputEndToEnd(t *testing.T) {
	e := capSetup(t, harnessOptions{})
	c := startNodeClient(t, e.h)
	if info, err := c.Info(t.Context(), &nodev1.InfoRequest{}); err != nil || !info.CommandOutput {
		t.Fatalf("Info: command_output %v, %v", info.GetCommandOutput(), err)
	}
	files := func() (names []string) {
		t.Helper()
		err := filepath.WalkDir(filepath.Join(e.h.dataDir, outputDir), func(path string, _ fs.DirEntry, err error) error {
			names = append(names, path)
			if errors.Is(err, fs.ErrNotExist) {
				return nil // removed while we look
			}
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		return names
	}
	empty := files()

	execOut, execErr := e.outBytes("exec.out", 3<<20+1), e.outBytes("exec.err", 1<<20+3)
	procOut, procErr := e.outBytes("proc.out", 2<<20+7), e.outBytes("proc.err", 70<<10+5)
	p, err := c.StartProcess(t.Context(), e.startReq(1, "proc", "cat proc.err >&2; head -c 1500000 proc.out; "+capWait("go")+"tail -c +1500001 proc.out; exit 3"))
	if err != nil {
		t.Fatal(err)
	}
	e.reap(p)
	st, err := c.Exec(t.Context(), e.execReq("exec", "cat exec.out & cat exec.err >&2; wait"))
	if err != nil {
		t.Fatal(err)
	}
	var live [2][]byte
	for {
		ev, err := st.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		live[0], live[1] = append(live[0], ev.GetStdout()...), append(live[1], ev.GetStderr()...)
	}
	if !bytes.Equal(live[0], execOut) || !bytes.Equal(live[1], execErr) {
		t.Errorf("the caller got %d and %d bytes", len(live[0]), len(live[1]))
	}

	srv := newOutServer(t, e.id)
	// The first stream loses most of its acks and is cut.
	var n int
	half := make(chan struct{})
	first := outCollect(t, c, func(ev *nodev1.OutputEvent) *nodev1.OutputAck {
		ack := srv.take(ev)
		if n++; n == 10 {
			close(half)
		}
		if n%4 != 0 || n > 10 || ack == nil {
			return nil
		}
		ack.Finished = false
		return ack
	})
	select {
	case <-half:
	case <-time.After(20 * time.Second):
		t.Fatal("the first stream sent too little")
	}
	first.cancel()
	_ = first.end()

	second := outCollect(t, c, srv.take)
	waitFor(t, "the Exec's end", func() bool { return srv.end("exec") != nil })
	if srv.end("proc") != nil {
		t.Error("the process ended before it was let go")
	}
	e.touch("go")
	waitFor(t, "the process's end", func() bool { return srv.end("proc") != nil })
	srv.want("exec", execOut, execErr)
	srv.want("proc", procOut, procErr)
	for cmd, code := range map[string]int32{"exec": 0, "proc": 3} {
		if f := srv.end(cmd); f.Status != capExited || f.Exit.GetExitCode() != code || f.Truncated {
			t.Errorf("%s finished %v, want exit %d", cmd, f, code)
		}
	}
	second.closeSend()
	if err := second.end(); err != nil {
		t.Errorf("after CloseSend: %v, want OK", err)
	}

	waitFor(t, "the journals to go", func() bool { return slices.Equal(files(), empty) })
	if info, err := c.Info(t.Context(), &nodev1.InfoRequest{}); err != nil || info.JournalBytes != 0 {
		t.Errorf("Info: journal_bytes %d, %v", info.GetJournalBytes(), err)
	}
	for _, cmd := range []string{"exec", "proc"} {
		_, err := c.ReadCommandOutput(t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: e.id, CommandId: cmd, Stream: nodev1.OutputStream_OUTPUT_STREAM_STDOUT})
		wantCode(t, err, codes.NotFound)
	}
}

// TestOutputVMStates: both calls answer the same in every state of the VM and
// without one, and no change of state ends the stream.
func TestOutputVMStates(t *testing.T) {
	e, env := capReset(t, resetvmOptions{})
	c := startNodeClient(t, e.h)
	if err := e.exec(e.execReq("cmd", "echo kept"), nil).wait(t); err != nil {
		t.Fatal(err)
	}
	state := func(want nodev1.VMState) func() {
		return func() { resetvmWaitState(t, e.h.mg, e.id, want) }
	}
	var open *outStream
	for _, step := range []struct {
		name string
		do   func()
	}{
		{"READY", state(nodev1.VMState_VM_STATE_READY)},
		{"reset", func() {
			if _, err := c.ResetVM(t.Context(), &nodev1.ResetVMRequest{SandboxId: e.id}); err != nil {
				t.Fatal(err)
			}
		}},
		{"STOPPED", func() { e.stop(); state(nodev1.VMState_VM_STATE_STOPPED)() }},
		{"started again", func() {
			if _, err := c.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: e.id}); err != nil {
				t.Fatal(err)
			}
		}},
		{"FAILED", func() {
			e.h.launcher.lastProcess().exit(errors.New("qemu died"))
			_ = env.wrapped.Close()
			state(nodev1.VMState_VM_STATE_FAILED)()
		}},
		{"deleted", func() {
			e.h.delete(e.id)
			_, err := c.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: e.id})
			wantCode(t, err, codes.NotFound)
		}},
	} {
		step.do()
		if open != nil {
			open.running()
		}
		r, err := c.ReadCommandOutput(t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: e.id, CommandId: "cmd", Stream: nodev1.OutputStream_OUTPUT_STREAM_STDOUT})
		if err != nil || string(r.Data) != "kept\n" || !r.Done {
			t.Errorf("%s: ReadCommandOutput = %v, %v", step.name, r, err)
		}
		srv := newOutServer(t, e.id)
		open = outCollect(t, c, func(ev *nodev1.OutputEvent) *nodev1.OutputAck { srv.take(ev); return nil })
		waitFor(t, "the command's end, "+step.name, func() bool { return srv.end("cmd") != nil })
		srv.want("cmd", []byte("kept\n"), nil)
	}
	// The stream is of use after the sandbox is gone: its ack counts.
	if err := open.st.Send(&nodev1.OutputAck{SandboxId: e.id, CommandId: "cmd", StdoutOffset: 5, Finished: true}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the journal to go", func() bool { _, ok := e.h.mg.output.store.Get(e.id, "cmd"); return !ok })
}

// --- The link ---------------------------------------------------------------------

// outTap watches the node's side of CollectOutput streams.
type outTap struct {
	mu      sync.Mutex
	streams []*outTapped
}

type outTapped struct {
	grpc.ServerStream
	tap         *outTap
	begun, sent int // calls of SendMsg, and how many returned
	ended       bool
	err         error
}

func (p *outTap) intercept(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
	if info.FullMethod != nodev1.Node_CollectOutput_FullMethodName {
		return next(srv, ss)
	}
	s := &outTapped{ServerStream: ss, tap: p}
	p.mu.Lock()
	p.streams = append(p.streams, s)
	p.mu.Unlock()
	err := next(srv, s)
	p.mu.Lock()
	s.ended, s.err = true, err
	p.mu.Unlock()
	return err
}

func (s *outTapped) SendMsg(m any) error {
	s.tap.mu.Lock()
	s.begun++
	s.tap.mu.Unlock()
	err := s.ServerStream.SendMsg(m)
	s.tap.mu.Lock()
	s.sent++
	s.tap.mu.Unlock()
	return err
}

// stream is a copy of the i-th stream's record; false before it exists.
func (p *outTap) stream(i int) (outTapped, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if i >= len(p.streams) {
		return outTapped{}, false
	}
	s := p.streams[i]
	return outTapped{begun: s.begun, sent: s.sent, ended: s.ended, err: s.err}, true
}

// waitStuck waits until a Send of the i-th stream hangs in flow control.
func (p *outTap) waitStuck(t *testing.T, i int) {
	t.Helper()
	last, since := -1, time.Now()
	waitFor(t, "a blocked Send", func() bool {
		s, ok := p.stream(i)
		if !ok || s.begun == s.sent || s.begun != last {
			last, since = s.begun, time.Now()
			return false
		}
		return time.Since(since) > 200*time.Millisecond
	})
}

// outHub is a server that nodes dial.
type outHub struct {
	hub  *nodelink.Hub
	addr string
}

func newOutHub(t *testing.T) *outHub {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	hub := nodelink.NewHub(func(context.Context, nodelink.Hello) error { return nil }, quietLog())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = hub.Serve(ctx, ln)
	}()
	t.Cleanup(func() { cancel(); <-done })
	return &outHub{hub: hub, addr: ln.Addr().String()}
}

// link waits for a link of the node other than old.
func (h *outHub) link(t *testing.T, old *nodelink.Link, d time.Duration) *nodelink.Link {
	t.Helper()
	deadline := time.Now().Add(d)
	for {
		if l, ok := h.hub.Get("node-test"); ok && l != old {
			return l
		}
		if time.Now().After(deadline) {
			t.Fatal("the node did not connect")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// outRelay stands between a node and the server. After cut it carries nothing
// any more and closes nothing: neither end is told.
type outRelay struct {
	addr string
	wg   sync.WaitGroup
	done chan struct{} // the end of the test

	mu     sync.Mutex
	gone   chan struct{} // closed by cut, for the connections so far
	conns  []net.Conn
	closed bool
}

func newOutRelay(t *testing.T, to string) *outRelay {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	r := &outRelay{addr: ln.Addr().String(), done: make(chan struct{}), gone: make(chan struct{})}
	r.wg.Go(func() {
		for {
			a, err := ln.Accept()
			if err != nil {
				return
			}
			b, err := net.Dial("tcp", to)
			if err != nil {
				a.Close()
				continue
			}
			r.mu.Lock()
			if r.closed {
				a.Close()
				b.Close()
			}
			gone := r.gone
			r.conns = append(r.conns, a, b)
			r.mu.Unlock()
			r.wg.Go(func() { r.copy(a, b, gone) })
			r.wg.Go(func() { r.copy(b, a, gone) })
		}
	})
	t.Cleanup(func() {
		ln.Close()
		close(r.done)
		r.mu.Lock()
		r.closed = true
		for _, c := range r.conns {
			c.Close()
		}
		r.mu.Unlock()
		r.wg.Wait()
	})
	return r
}

func (r *outRelay) copy(dst, src net.Conn, gone <-chan struct{}) {
	buf := make([]byte, 32<<10)
	for {
		n, err := src.Read(buf)
		select {
		case <-gone:
			<-r.done
			return
		default:
		}
		if err == nil {
			_, err = dst.Write(buf[:n])
		}
		if err != nil {
			dst.Close()
			src.Close()
			return
		}
	}
}

func (r *outRelay) cut() {
	r.mu.Lock()
	defer r.mu.Unlock()
	close(r.gone)
	r.gone = make(chan struct{})
}

// outServe links a manager to addr as the command does. stop ends the link as
// the command's signal does, and returns when nodelink.Serve returned.
func outServe(t *testing.T, m *Manager, addr string, tap *outTap) (stop func()) {
	t.Helper()
	srv := grpc.NewServer(nodelink.ServerOptions(grpc.StreamInterceptor(tap.intercept))...)
	m.Register(srv)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = nodelink.Serve(ctx, nodelink.DialConfig{
			Addr: addr, NodeID: "node-test", Token: "test-token", Log: quietLog(),
			MinBackoff: 20 * time.Millisecond, MaxBackoff: 50 * time.Millisecond,
		}, srv)
	}()
	stop = func() { cancel(); <-done }
	t.Cleanup(stop)
	return stop
}

// TestOutputShutdown: an open CollectOutput stream, also one whose client
// reads nothing, does not hold up the node's shutdown. It ends UNAVAILABLE and
// the next node process sends everything.
func TestOutputShutdown(t *testing.T) {
	shutdown := func(t *testing.T, e *capVM) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := e.h.mg.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name      string
		linkFirst bool // the command's order; else the manager goes alone
		stuck     bool
	}{
		{"Command", true, false},
		{"CommandStuckClient", true, true},
		{"Manager", false, false},
		{"ManagerStuckClient", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := capSetup(t, harnessOptions{})
			hub, tap := newOutHub(t), &outTap{}
			stop := outServe(t, e.h.mg, hub.addr, tap)
			c := hub.link(t, nil, 10*time.Second).Client

			ended, running := e.outBytes("ended.bin", 3<<20+9), e.outBytes("running.bin", outjournal.FlushBytes)
			if err := e.exec(e.execReq("ended", "cat ended.bin"), nil).wait(t); err != nil {
				t.Fatal(err)
			}
			e.start(e.startReq(1, "running", "cat running.bin; "+capWait("go")))
			e.waitSize("running", int64(len(running)))

			var s *outStream
			if tc.stuck {
				s = outCollect(t, c, nil)
				tap.waitStuck(t, 0)
			} else {
				srv := newOutServer(t, e.id)
				s = outCollect(t, c, func(ev *nodev1.OutputEvent) *nodev1.OutputAck { srv.take(ev); return nil })
				waitFor(t, "both commands", func() bool { return srv.end("ended") != nil && srv.size("running") == len(running) })
			}

			begin := time.Now()
			if tc.linkFirst {
				stop()
			}
			shutdown(t, e)
			d := time.Since(begin)
			t.Logf("the shutdown took %v", d)
			if d > 3*time.Second {
				t.Errorf("the shutdown took %v", d)
			}
			if tc.stuck {
				s.drain(outIgnore)
			}
			wantCode(t, s.end(), codes.Unavailable)
			waitFor(t, "the handler to return", func() bool { st, _ := tap.stream(0); return st.ended })
			if st, _ := tap.stream(0); status.Code(st.err) != codes.Unavailable {
				t.Errorf("the node ended the stream with %v, want UNAVAILABLE", st.err)
			}
			if !tc.linkFirst {
				// The link is still up: the calls say that the node goes.
				late := outCollect(t, c, outIgnore)
				wantCode(t, late.end(), codes.Unavailable)
				_, err := c.ReadCommandOutput(t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: e.id, CommandId: "ended", Stream: nodev1.OutputStream_OUTPUT_STREAM_STDOUT})
				wantCode(t, err, codes.Unavailable)
				stop()
			}

			// The fake QEMU can't be adopted: the VM is FAILED for the next
			// process, which does not matter to its output.
			next := stopStartReopen(t, e.h, "", func(cfg *Config) {
				cfg.findProcess = func(storage.VMMeta) (*pinnedProc, error) { return nil, nil }
			}, nil)
			srv := newOutServer(t, e.id)
			outCollect(t, startNodeClient(t, next), srv.take)
			waitFor(t, "the output from the next node process", func() bool {
				return srv.end("ended") != nil && srv.size("running") == len(running)
			})
			srv.want("ended", ended, nil)
			srv.want("running", running, nil)
		})
	}
}

// TestOutputLinkCut: the old link is gone, but the node was not told: for it
// the old stream is alive when the new link's stream opens. The new one
// replaces it, the old one ends ABORTED and sends nothing more, and the server
// misses nothing. Two links of one node stand for that moment: nodelink.Serve
// alone dials again only once its connection is closed (TestOutputRedial).
func TestOutputLinkCut(t *testing.T) {
	for _, stuck := range []bool{false, true} {
		name := "Reading"
		if stuck {
			name = "Stuck"
		}
		t.Run(name, func(t *testing.T) {
			e := capSetup(t, harnessOptions{})
			hub, tap := newOutHub(t), &outTap{}
			relay := newOutRelay(t, hub.addr)
			outServe(t, e.h.mg, relay.addr, tap)
			link := hub.link(t, nil, 10*time.Second)

			before, after := e.outBytes("before.bin", 3<<20+9), e.outBytes("after.bin", 2<<20+1)
			if err := e.exec(e.execReq("before", "cat before.bin"), nil).wait(t); err != nil {
				t.Fatal(err)
			}
			srv := newOutServer(t, e.id)
			if stuck {
				outCollect(t, link.Client, nil)
				tap.waitStuck(t, 0)
			} else {
				outCollect(t, link.Client, func(ev *nodev1.OutputEvent) *nodev1.OutputAck { srv.take(ev); return nil })
				waitFor(t, "the first command", func() bool { return srv.end("before") != nil })
			}
			relay.cut()
			if old, _ := tap.stream(0); old.ended {
				t.Fatalf("the node noticed the cut: %v", old.err)
			}

			outServe(t, e.h.mg, hub.addr, tap)
			outCollect(t, hub.link(t, link, 10*time.Second).Client, srv.take)
			waitFor(t, "the old stream's end", func() bool { old, _ := tap.stream(0); return old.ended })
			old, _ := tap.stream(0)
			wantCode(t, old.err, codes.Aborted)
			if err := e.exec(e.execReq("after", "cat after.bin"), nil).wait(t); err != nil {
				t.Fatal(err)
			}
			waitFor(t, "both commands' ends", func() bool { return srv.end("before") != nil && srv.end("after") != nil })
			srv.want("before", before, nil)
			srv.want("after", after, nil)
			waitFor(t, "the journals to go", func() bool { return e.h.mg.output.bytes() == 0 })
			if now, _ := tap.stream(0); now.begun != old.begun {
				t.Errorf("the old stream sent %d events after its end", now.begun-old.begun)
			}
		})
	}
}

// TestOutputRedial: a link that is cut without a close, as nodelink.Serve sees
// it: the node finds out by its keepalive, the old stream ends UNAVAILABLE and
// the next link's stream goes on. It takes the keepalive's 40 s, so it runs
// with the fake conformance: BBRAFT_TEST_FAKE_NODETEST=1.
func TestOutputRedial(t *testing.T) {
	if os.Getenv("BBRAFT_TEST_FAKE_NODETEST") != "1" {
		t.Skip("waits 40 s for a keepalive; set BBRAFT_TEST_FAKE_NODETEST=1")
	}
	e := capSetup(t, harnessOptions{})
	hub, tap := newOutHub(t), &outTap{}
	relay := newOutRelay(t, hub.addr)
	outServe(t, e.h.mg, relay.addr, tap)
	link := hub.link(t, nil, 10*time.Second)
	want := e.outBytes("out.bin", 3<<20+9)
	if err := e.exec(e.execReq("cmd", "cat out.bin"), nil).wait(t); err != nil {
		t.Fatal(err)
	}
	outCollect(t, link.Client, nil)
	tap.waitStuck(t, 0)
	relay.cut()
	begin := time.Now()

	srv := newOutServer(t, e.id)
	outCollect(t, hub.link(t, link, 90*time.Second).Client, srv.take)
	t.Logf("the next link came after %v", time.Since(begin))
	waitFor(t, "the old stream's end", func() bool { old, _ := tap.stream(0); return old.ended })
	// The old connection is closed before the node dials, but its stream can
	// still be on its way out when the next one comes.
	if old, _ := tap.stream(0); !slices.Contains([]codes.Code{codes.Unavailable, codes.Aborted}, status.Code(old.err)) {
		t.Errorf("the old stream ended %v", old.err)
	}
	waitFor(t, "the command's end", func() bool { return srv.end("cmd") != nil })
	srv.want("cmd", want, nil)
}
