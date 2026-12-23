package nodetest

// Phase 3 cases: port streams (OpenPort to the guest address and through
// the guest's loopback relay), guest calls, raw port publications, the
// desktop and health.
//
// Each group runs when Options.Phase3 demands it or when Info reports the
// capability; a demanded group the node does not support fails. Groups
// that need a test-side hook (StartListener, GuestCall) skip when it is
// missing, or fail when demanded.

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Phase3 selects the Phase 3 case groups. A group also runs, without being
// selected, when the node's Info reports its capability.
type Phase3 struct {
	Ports      bool // OpenPort{localhost:false}; needs Options.StartListener
	Relay      bool // OpenPort{localhost:true}; needs Options.StartListener
	GuestCalls bool // GuestCalls; needs Options.GuestCall
	RawPorts   bool // PublishPort, UnpublishPort
	Desktop    bool // EnsureDesktop, reached through OpenPort{localhost:true}
	Health     bool // VM.health; DEGRADED cases need Options.Degrade
	// DesktopTimeout bounds how long the desktop may take to be ready.
	// Default 3 minutes.
	DesktopTimeout time.Duration
	// HealthTimeout bounds each wait for a health state. Default 2 minutes.
	HealthTimeout time.Duration
}

// AllPhase3 turns on every Phase 3 group.
var AllPhase3 = Phase3{Ports: true, Relay: true, GuestCalls: true, RawPorts: true, Desktop: true, Health: true}

// StartListenerFunc starts a TCP echo server inside a READY VM on port:
// bound to the guest's loopback only when localhost is true, else to every
// address. It must accept any number of concurrent connections and, on
// each, write back every byte it reads until it reads EOF, then close the
// connection. It returns once the port accepts connections; cleanup stops
// the server and must tolerate a VM that has stopped, reset or is gone.
type StartListenerFunc func(ctx context.Context, t *testing.T, c nodev1.NodeClient, sandboxID string, port uint32, localhost bool) (cleanup func(), err error)

// GuestCallFunc makes one guest call from inside a READY VM as an in-VM
// tool would, passing call.method, call.path, call.body and call.sandbox_id
// (the guest-supplied id, which the node must overwrite) as guest data;
// call.call_id is ignored. It returns the result the guest got, or the
// failure as a status error with the code the guest saw (UNAVAILABLE,
// DEADLINE_EXCEEDED, RESOURCE_EXHAUSTED, ...).
type GuestCallFunc func(ctx context.Context, t *testing.T, c nodev1.NodeClient, sandboxID string, call *nodev1.GuestCall) (*nodev1.GuestCallResult, error)

// DegradeFunc makes a READY VM fail the node's health probes (for example a
// guest firewall rule dropping them) until restore undoes it. restore must
// tolerate a VM that has stopped or is gone.
type DegradeFunc func(ctx context.Context, t *testing.T, c nodev1.NodeClient, sandboxID string) (restore func(), err error)

// Limits of the Phase 3 contract (node.proto).
const (
	maxPortFrame     = 64 << 10
	portLimitTested  = 256 // PortLimit runs only for max_port_streams_per_vm up to this
	portConcurrent   = 64
	portLargeBytes   = 8 << 20
	guestCallRetries = 10 * time.Second // registration window of a fresh GuestCalls stream
)

type phase3Caps struct {
	ports, guestCalls, rawPorts, desktop, health bool
	maxStreams                                   uint32
}

func (s *suite) runPhase3(t *testing.T) {
	info, err := s.c.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	caps := phase3Caps{
		ports: info.PortStreams, guestCalls: info.GuestCalls, rawPorts: info.RawPorts,
		desktop: info.Desktop, health: info.Health, maxStreams: info.MaxPortStreamsPerVm,
	}
	p := s.opts.Phase3
	if p.DesktopTimeout <= 0 {
		p.DesktopTimeout = 3 * time.Minute
	}
	if p.HealthTimeout <= 0 {
		p.HealthTimeout = 2 * time.Minute
	}
	s.opts.Phase3 = p
	type group struct {
		name     string
		demanded bool
		capable  bool
		hook     string // the missing hook's name, if any
		run      func(t *testing.T, id string)
	}
	missing := func(ok bool, name string) string {
		if ok {
			return ""
		}
		return name
	}
	groups := []group{
		{"Ports", p.Ports, caps.ports, missing(s.opts.StartListener != nil, "StartListener"), func(t *testing.T, id string) { s.testPorts(t, id, caps) }},
		{"Relay", p.Relay, caps.ports, missing(s.opts.StartListener != nil, "StartListener"), s.testRelay},
		{"GuestCalls", p.GuestCalls, caps.guestCalls, missing(s.opts.GuestCall != nil, "GuestCall"), s.testGuestCalls},
		{"RawPorts", p.RawPorts, caps.rawPorts, "", s.testRawPorts},
		{"Desktop", p.Desktop, caps.desktop && caps.ports, "", func(t *testing.T, _ string) { s.testDesktop(t) }},
		{"Health", p.Health, caps.health, "", s.testHealth},
	}
	var id string
	for _, g := range groups {
		if !g.demanded && !g.capable {
			continue
		}
		t.Run(g.name, func(t *testing.T) {
			if g.hook != "" {
				if g.demanded {
					t.Fatalf("nodetest: Phase3.%s needs Options.%s", g.name, g.hook)
				}
				t.Skipf("nodetest: Phase3.%s needs Options.%s", g.name, g.hook)
			}
			if id == "" {
				id = s.createKeep(t)
			}
			g.run(t, id)
		})
	}
	if id != "" {
		t.Cleanup(func() { s.deleteVM(t, id) })
	}
}

// createKeep boots a VM shared by the Phase 3 groups; runPhase3 deletes it.
func (s *suite) createKeep(t *testing.T) string {
	t.Helper()
	id := ids.Sandbox()
	ctx, cancel := context.WithTimeout(t.Context(), s.opts.BootTimeout)
	defer cancel()
	vm, err := s.c.CreateVM(ctx, &nodev1.CreateVMRequest{SandboxId: id, Resources: s.opts.Resources})
	if err != nil {
		t.Fatalf("CreateVM(%s): %v", id, err)
	}
	if vm.State != nodev1.VMState_VM_STATE_READY {
		s.deleteVM(t, id)
		t.Fatalf("CreateVM returned state %s, want READY", vm.State)
	}
	return id
}

func (s *suite) deleteVM(t *testing.T, id string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if _, err := s.c.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
		t.Errorf("cleanup DeleteVM(%s): %v", id, err)
	}
}

// listen starts an echo server in the VM through the hook and stops it
// when the test ends.
func (s *suite) listen(t *testing.T, id string, port uint32, localhost bool) {
	t.Helper()
	cleanup, err := s.opts.StartListener(s.ctx(t), t, s.c, id, port, localhost)
	if err != nil {
		t.Fatalf("StartListener(%s, %d, localhost=%v): %v", id, port, localhost, err)
	}
	t.Cleanup(cleanup)
}

// --- Port streams ---------------------------------------------------------------

// PortStream is an open OpenPort stream.
type PortStream = grpc.BidiStreamingClient[nodev1.PortFrame, nodev1.PortFrame]

// OpenPort opens a port stream to a VM and waits for `opened`, checking
// that it is the first frame. Errors are the RPC's status.
func OpenPort(ctx context.Context, c nodev1.NodeClient, id string, port uint32, localhost bool) (PortStream, error) {
	st, err := c.OpenPort(ctx)
	if err != nil {
		return nil, err
	}
	open := &nodev1.PortFrame{Frame: &nodev1.PortFrame_Open{Open: &nodev1.PortOpen{SandboxId: id, Port: port, Localhost: localhost}}}
	if err := st.Send(open); err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	f, err := st.Recv()
	if err != nil {
		return nil, err
	}
	if f.GetOpened() == nil {
		return nil, fmt.Errorf("first frame is %T, want opened", f.Frame)
	}
	return st, nil
}

// SendPortData sends data in frames of at most 64 KiB.
func SendPortData(st PortStream, data []byte) error {
	for chunk := range slices.Chunk(data, maxPortFrame) {
		if err := st.Send(&nodev1.PortFrame{Frame: &nodev1.PortFrame_Data{Data: chunk}}); err != nil {
			return err
		}
	}
	return nil
}

// ReadPort collects data frames until the node ends the stream; the error
// is the final status (nil for OK). Any frame but data is an error.
func ReadPort(st PortStream) ([]byte, error) {
	var out bytes.Buffer
	for {
		f, err := st.Recv()
		if errors.Is(err, io.EOF) {
			return out.Bytes(), nil
		}
		if err != nil {
			return out.Bytes(), err
		}
		d, ok := f.Frame.(*nodev1.PortFrame_Data)
		if !ok {
			return out.Bytes(), fmt.Errorf("unexpected %T frame after opened", f.Frame)
		}
		out.Write(d.Data)
	}
}

// echo sends payload through an echo server and half-closes (with a
// close_write frame, or CloseSend when closeSend), returning what came
// back. Sending runs concurrently with reading, as a large payload needs.
func (s *suite) echo(t *testing.T, ctx context.Context, id string, port uint32, localhost bool, payload []byte, closeSend bool) []byte {
	t.Helper()
	st, err := OpenPort(ctx, s.c, id, port, localhost)
	if err != nil {
		t.Fatalf("OpenPort(%s:%d, localhost=%v): %v", id, port, localhost, err)
	}
	sendErr := make(chan error, 1)
	go func() {
		err := SendPortData(st, payload)
		if err == nil && closeSend {
			err = st.CloseSend()
		} else if err == nil {
			err = st.Send(&nodev1.PortFrame{Frame: &nodev1.PortFrame_CloseWrite{CloseWrite: true}})
		}
		sendErr <- err
	}()
	got, err := ReadPort(st)
	if err != nil {
		t.Fatalf("echo over %s:%d (localhost=%v): %v after %d bytes", id, port, localhost, err, len(got))
	}
	if err := <-sendErr; err != nil {
		t.Fatalf("echo send: %v", err)
	}
	return got
}

// port hands out guest ports for listeners, distinct within one run.
func (s *suite) port() uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.nextPort == 0 {
		s.nextPort = 20000
	}
	s.nextPort++
	return s.nextPort
}

func (s *suite) testPorts(t *testing.T, id string, caps phase3Caps) {
	t.Run("FrameOrder", func(t *testing.T) { s.testPortFrameOrder(t, id) })
	t.Run("Echo", func(t *testing.T) { s.testPortEcho(t, id, false) })
	t.Run("Large", func(t *testing.T) { s.testPortLarge(t, id, false) })
	t.Run("Concurrent", func(t *testing.T) { s.testPortConcurrent(t, id) })
	t.Run("Errors", func(t *testing.T) { s.testPortErrors(t, id, false) })
	if caps.maxStreams > 0 && caps.maxStreams <= portLimitTested {
		t.Run("Limit", func(t *testing.T) { s.testPortLimit(t, id, caps.maxStreams) })
	}
	if s.opts.Phase1.Stop {
		t.Run("EndedByStop", s.testPortEndedByStop)
	}
	if s.opts.Phase2.Reset {
		t.Run("EndedByReset", s.testPortEndedByReset)
	}
}

func (s *suite) testPortFrameOrder(t *testing.T, id string) {
	ctx := s.ctx(t)
	// Data before open.
	st, err := s.c.OpenPort(ctx)
	if err != nil {
		t.Fatal(err)
	}
	st.Send(&nodev1.PortFrame{Frame: &nodev1.PortFrame_Data{Data: []byte("early")}})
	_, err = ReadPort(st)
	wantCode(t, err, codes.InvalidArgument)

	// Nothing at all: a half-close before open.
	st, err = s.c.OpenPort(ctx)
	if err != nil {
		t.Fatal(err)
	}
	st.CloseSend()
	_, err = ReadPort(st)
	wantCode(t, err, codes.InvalidArgument)

	// opened comes first, even with data sent right after open.
	port := s.port()
	s.listen(t, id, port, false)
	st, err = s.c.OpenPort(ctx)
	if err != nil {
		t.Fatal(err)
	}
	st.Send(&nodev1.PortFrame{Frame: &nodev1.PortFrame_Open{Open: &nodev1.PortOpen{SandboxId: id, Port: port}}})
	st.Send(&nodev1.PortFrame{Frame: &nodev1.PortFrame_Data{Data: []byte("x")}})
	f, err := st.Recv()
	if err != nil {
		t.Fatalf("first frame: %v", err)
	}
	if f.GetOpened() == nil {
		t.Fatalf("first frame is %T, want opened", f.Frame)
	}
	// A second open is a protocol error.
	st.Send(&nodev1.PortFrame{Frame: &nodev1.PortFrame_Open{Open: &nodev1.PortOpen{SandboxId: id, Port: port}}})
	_, err = ReadPort(st)
	wantCode(t, err, codes.InvalidArgument)

	// So is a client opened frame.
	st, err = OpenPort(ctx, s.c, id, port, false)
	if err != nil {
		t.Fatal(err)
	}
	st.Send(&nodev1.PortFrame{Frame: &nodev1.PortFrame_Opened{Opened: &nodev1.PortOpened{}}})
	_, err = ReadPort(st)
	wantCode(t, err, codes.InvalidArgument)
}

func (s *suite) testPortEcho(t *testing.T, id string, localhost bool) {
	port := s.port()
	s.listen(t, id, port, localhost)
	ctx := s.ctx(t)
	msg := []byte("hello through the node\n")
	if got := s.echo(t, ctx, id, port, localhost, msg, false); !bytes.Equal(got, msg) {
		t.Errorf("close_write echo = %q, want %q", got, msg)
	}
	if got := s.echo(t, ctx, id, port, localhost, msg, true); !bytes.Equal(got, msg) {
		t.Errorf("CloseSend echo = %q, want %q", got, msg)
	}
	// A half-close with nothing sent ends with nothing back, status OK.
	if got := s.echo(t, ctx, id, port, localhost, nil, false); len(got) != 0 {
		t.Errorf("empty echo returned %d bytes", len(got))
	}
}

func (s *suite) testPortLarge(t *testing.T, id string, localhost bool) {
	port := s.port()
	s.listen(t, id, port, localhost)
	payload := make([]byte, portLargeBytes)
	rand.Read(payload)
	start := time.Now()
	got := s.echo(t, s.ctx(t), id, port, localhost, payload, false)
	if sha256.Sum256(got) != sha256.Sum256(payload) {
		t.Fatalf("echoed %d bytes with a different checksum (sent %d)", len(got), len(payload))
	}
	t.Logf("%d MiB echoed in %v", portLargeBytes>>20, time.Since(start).Round(time.Millisecond))
}

func (s *suite) testPortConcurrent(t *testing.T, id string) {
	port := s.port()
	s.listen(t, id, port, false)
	ctx := s.ctx(t)
	var wg sync.WaitGroup
	for i := range portConcurrent {
		wg.Go(func() {
			payload := make([]byte, 32<<10+i)
			rand.Read(payload)
			st, err := OpenPort(ctx, s.c, id, port, false)
			if err != nil {
				t.Errorf("stream %d: OpenPort: %v", i, err)
				return
			}
			go func() {
				if SendPortData(st, payload) == nil {
					st.Send(&nodev1.PortFrame{Frame: &nodev1.PortFrame_CloseWrite{CloseWrite: true}})
				}
			}()
			got, err := ReadPort(st)
			if err != nil {
				t.Errorf("stream %d: %v", i, err)
				return
			}
			if !bytes.Equal(got, payload) {
				t.Errorf("stream %d: echoed %d bytes, sent %d, or they differ", i, len(got), len(payload))
			}
		})
	}
	wg.Wait()
}

func (s *suite) testPortErrors(t *testing.T, id string, localhost bool) {
	ctx := s.ctx(t)
	_, err := OpenPort(ctx, s.c, ids.Sandbox(), 80, localhost)
	wantCode(t, err, codes.NotFound)
	_, err = OpenPort(ctx, s.c, id, 0, localhost)
	wantCode(t, err, codes.InvalidArgument)
	_, err = OpenPort(ctx, s.c, id, 70000, localhost)
	wantCode(t, err, codes.InvalidArgument)
	_, err = OpenPort(ctx, s.c, id, 1, localhost) // nothing listens on tcpmux
	wantCode(t, err, codes.Unavailable)

	port := s.port()
	s.listen(t, id, port, localhost)
	st, err := OpenPort(ctx, s.c, id, port, localhost)
	if err != nil {
		t.Fatal(err)
	}
	st.Send(&nodev1.PortFrame{Frame: &nodev1.PortFrame_Data{Data: make([]byte, maxPortFrame+1)}})
	_, err = ReadPort(st)
	wantCode(t, err, codes.InvalidArgument)
}

func (s *suite) testPortLimit(t *testing.T, id string, limit uint32) {
	port := s.port()
	s.listen(t, id, port, false)
	ctx, cancel := context.WithCancel(s.ctx(t))
	defer cancel()
	for i := range limit {
		if _, err := OpenPort(ctx, s.c, id, port, false); err != nil {
			t.Fatalf("stream %d of %d: %v", i+1, limit, err)
		}
	}
	_, err := OpenPort(ctx, s.c, id, port, false)
	wantCode(t, err, codes.ResourceExhausted)
	cancel()
	// The slots come back once the streams end.
	deadline := time.Now().Add(10 * time.Second)
	for {
		st, err := OpenPort(s.ctx(t), s.c, id, port, false)
		if err == nil {
			st.CloseSend()
			ReadPort(st)
			return
		}
		if status.Code(err) != codes.ResourceExhausted || time.Now().After(deadline) {
			t.Fatalf("after cancelling the streams: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// openIdle opens a stream on a fresh echo listener and leaves it idle.
func (s *suite) openIdle(t *testing.T, ctx context.Context, id string) PortStream {
	t.Helper()
	port := s.port()
	s.listen(t, id, port, false)
	st, err := OpenPort(ctx, s.c, id, port, false)
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func (s *suite) testPortEndedByStop(t *testing.T) {
	id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	ctx := s.ctx(t)
	st := s.openIdle(t, ctx, id)
	if _, err := s.c.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: id}); err != nil {
		t.Fatalf("StopVM: %v", err)
	}
	_, err := ReadPort(st)
	wantCode(t, err, codes.Unavailable)
	_, err = OpenPort(ctx, s.c, id, 80, false)
	wantCode(t, err, codes.FailedPrecondition)
}

func (s *suite) testPortEndedByReset(t *testing.T) {
	id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	ctx := s.ctx(t)
	st := s.openIdle(t, ctx, id)
	if _, err := s.c.ResetVM(ctx, &nodev1.ResetVMRequest{SandboxId: id}); err != nil {
		t.Fatalf("ResetVM: %v", err)
	}
	_, err := ReadPort(st)
	wantCode(t, err, codes.Unavailable)
}

// --- Relay (localhost) --------------------------------------------------------------

func (s *suite) testRelay(t *testing.T, id string) {
	t.Run("Echo", func(t *testing.T) { s.testPortEcho(t, id, true) })
	t.Run("LoopbackOnly", func(t *testing.T) { s.testRelayLoopbackOnly(t, id) })
	t.Run("Large", func(t *testing.T) { s.testPortLarge(t, id, true) })
	t.Run("Errors", func(t *testing.T) { s.testPortErrors(t, id, true) })
}

// testRelayLoopbackOnly: a loopback-only service is reached through the
// relay but not through the guest address; a service bound to every
// address is reached both ways.
func (s *suite) testRelayLoopbackOnly(t *testing.T, id string) {
	ctx := s.ctx(t)
	lo := s.port()
	s.listen(t, id, lo, true)
	_, err := OpenPort(ctx, s.c, id, lo, false)
	wantCode(t, err, codes.Unavailable)
	if got := s.echo(t, ctx, id, lo, true, []byte("lo"), false); string(got) != "lo" {
		t.Errorf("relay echo = %q", got)
	}
	all := s.port()
	s.listen(t, id, all, false)
	if got := s.echo(t, ctx, id, all, true, []byte("any"), false); string(got) != "any" {
		t.Errorf("relay echo to a service on every address = %q", got)
	}
}

// --- Guest calls ------------------------------------------------------------------------

// callServer answers GuestCalls on one stream: each call is recorded on
// seen and, unless drop says otherwise, answered with 201 and a body
// naming the stamped sandbox id. drop(n) (n counts calls from 1) cancels
// the stream instead of answering.
type callServer struct {
	seen   chan *nodev1.GuestCall
	cancel context.CancelFunc
	done   chan struct{}
}

func (s *suite) serveCalls(t *testing.T, drop func(n int) bool) *callServer {
	t.Helper()
	ctx, cancel := context.WithCancel(s.ctx(t))
	st, err := s.c.GuestCalls(ctx)
	if err != nil {
		cancel()
		t.Fatalf("GuestCalls: %v", err)
	}
	cs := &callServer{seen: make(chan *nodev1.GuestCall, 64), cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(cs.done)
		for n := 1; ; n++ {
			call, err := st.Recv()
			if err != nil {
				return
			}
			cs.seen <- call
			if drop != nil && drop(n) {
				cancel()
				return
			}
			st.Send(&nodev1.GuestCallResult{
				CallId: call.CallId, Status: 201, ContentType: "application/json",
				Body: fmt.Appendf(nil, `{"sandbox":%q,"method":%q,"path":%q,"body":%q}`, call.SandboxId, call.Method, call.Path, call.Body),
			})
		}
	}()
	t.Cleanup(func() { cancel(); <-cs.done })
	return cs
}

// stop ends the stream and waits for its reader.
func (cs *callServer) stop() { cs.cancel(); <-cs.done }

// callRetry makes a guest call, retrying UNAVAILABLE while a fresh stream
// may not be registered at the node yet.
func (s *suite) callRetry(t *testing.T, id string, call *nodev1.GuestCall) (*nodev1.GuestCallResult, error) {
	t.Helper()
	deadline := time.Now().Add(guestCallRetries)
	for {
		res, err := s.opts.GuestCall(s.ctx(t), t, s.c, id, call)
		if status.Code(err) != codes.Unavailable || time.Now().After(deadline) {
			return res, err
		}
		time.Sleep(200 * time.Millisecond) // stays under the per-VM call rate
	}
}

func (s *suite) testGuestCalls(t *testing.T, id string) {
	// No stream open: the guest gets UNAVAILABLE.
	_, err := s.opts.GuestCall(s.ctx(t), t, s.c, id, &nodev1.GuestCall{Method: "GET", Path: "/api/v1/sandboxes/self"})
	wantCode(t, err, codes.Unavailable)

	t.Run("Stamped", func(t *testing.T) {
		cs := s.serveCalls(t, nil)
		defer cs.stop()
		spoofed := ids.Sandbox()
		body := []byte(`{"port":3000}`)
		res, err := s.callRetry(t, id, &nodev1.GuestCall{SandboxId: spoofed, Method: "POST", Path: "/api/v1/sandboxes/self/host", Body: body})
		if err != nil {
			t.Fatalf("guest call: %v", err)
		}
		call := <-cs.seen // only a call that reached the server can succeed
		if call.SandboxId != id {
			t.Errorf("server saw sandbox_id %q, want %q (guest supplied %q)", call.SandboxId, id, spoofed)
		}
		if call.Method != "POST" || call.Path != "/api/v1/sandboxes/self/host" || !bytes.Equal(call.Body, body) {
			t.Errorf("server saw %s %s %q", call.Method, call.Path, call.Body)
		}
		want := fmt.Appendf(nil, `{"sandbox":%q,"method":"POST","path":"/api/v1/sandboxes/self/host","body":%q}`, id, body)
		if res.Status != 201 || res.ContentType != "application/json" || !bytes.Equal(res.Body, want) {
			t.Errorf("guest got %d %q %q, want 201 application/json %q", res.Status, res.ContentType, res.Body, want)
		}
		// A second call gets a new call_id.
		if _, err := s.callRetry(t, id, &nodev1.GuestCall{Method: "GET", Path: "/api/v1/sandboxes/self"}); err != nil {
			t.Fatalf("second guest call: %v", err)
		}
		second := <-cs.seen
		if second.CallId == call.CallId {
			t.Errorf("two calls share call_id %d", call.CallId)
		}
	})

	t.Run("StreamLost", func(t *testing.T) {
		// The first call is answered (the stream is registered), the second
		// is dropped by ending the stream: the guest gets UNAVAILABLE and
		// the call is not re-sent.
		cs := s.serveCalls(t, func(n int) bool { return n >= 2 })
		if _, err := s.callRetry(t, id, &nodev1.GuestCall{Method: "GET", Path: "/api/v1/sandboxes/self"}); err != nil {
			t.Fatalf("first call: %v", err)
		}
		_, err := s.opts.GuestCall(s.ctx(t), t, s.c, id, &nodev1.GuestCall{Method: "POST", Path: "/api/v1/sandboxes/self/host", Body: []byte(`{"port":1}`)})
		wantCode(t, err, codes.Unavailable)
		<-cs.done
	})
}

// --- Raw ports -------------------------------------------------------------------------

func (s *suite) testRawPorts(t *testing.T, id string) {
	ctx := s.ctx(t)
	tcp, udp := nodev1.Protocol_PROTOCOL_TCP, nodev1.Protocol_PROTOCOL_UDP
	publish := func(port uint32, proto nodev1.Protocol) *nodev1.PublishedPort {
		t.Helper()
		p, err := s.c.PublishPort(ctx, &nodev1.PublishPortRequest{SandboxId: id, GuestPort: port, Protocol: proto})
		if err != nil {
			t.Fatalf("PublishPort(%d/%s): %v", port, proto, err)
		}
		if p.GuestPort != port || p.Protocol != proto || p.Host == "" || p.Port == 0 || p.Port > 65535 {
			t.Fatalf("PublishPort(%d/%s) = %v", port, proto, p)
		}
		return p
	}
	unpublish := func(port uint32, proto nodev1.Protocol) {
		t.Helper()
		if _, err := s.c.UnpublishPort(ctx, &nodev1.UnpublishPortRequest{SandboxId: id, GuestPort: port, Protocol: proto}); err != nil {
			t.Fatalf("UnpublishPort(%d/%s): %v", port, proto, err)
		}
	}
	listed := func() []*nodev1.PublishedPort {
		t.Helper()
		vm, err := s.c.GetVM(ctx, &nodev1.GetVMRequest{SandboxId: id})
		if err != nil {
			t.Fatal(err)
		}
		return vm.PublishedPorts
	}
	same := func(a, b *nodev1.PublishedPort) bool {
		return a.GuestPort == b.GuestPort && a.Protocol == b.Protocol && a.Host == b.Host && a.Port == b.Port
	}

	a := publish(8080, tcp)
	if b := publish(8080, tcp); !same(a, b) {
		t.Errorf("PublishPort is not idempotent: %v then %v", a, b)
	}
	u := publish(8080, udp)
	got := listed()
	if len(got) != 2 || !same(got[0], a) || !same(got[1], u) {
		t.Errorf("published_ports = %v, want [%v %v]", got, a, u)
	}
	unpublish(8080, tcp)
	unpublish(8080, tcp) // idempotent
	if got := listed(); len(got) != 1 || !same(got[0], u) {
		t.Errorf("after unpublishing tcp: published_ports = %v, want [%v]", got, u)
	}
	unpublish(8080, udp)
	if got := listed(); len(got) != 0 {
		t.Errorf("after unpublishing all: published_ports = %v", got)
	}

	_, err := s.c.PublishPort(ctx, &nodev1.PublishPortRequest{SandboxId: id, GuestPort: 0, Protocol: tcp})
	wantCode(t, err, codes.InvalidArgument)
	_, err = s.c.PublishPort(ctx, &nodev1.PublishPortRequest{SandboxId: id, GuestPort: 70000, Protocol: tcp})
	wantCode(t, err, codes.InvalidArgument)
	_, err = s.c.PublishPort(ctx, &nodev1.PublishPortRequest{SandboxId: id, GuestPort: 8080})
	wantCode(t, err, codes.InvalidArgument)
	_, err = s.c.PublishPort(ctx, &nodev1.PublishPortRequest{SandboxId: ids.Sandbox(), GuestPort: 8080, Protocol: tcp})
	wantCode(t, err, codes.NotFound)
	_, err = s.c.UnpublishPort(ctx, &nodev1.UnpublishPortRequest{SandboxId: ids.Sandbox(), GuestPort: 8080, Protocol: tcp})
	wantCode(t, err, codes.NotFound)

	if s.opts.Phase1.Stop {
		t.Run("EndedByStop", s.testRawPortsStop)
	}
}

func (s *suite) testRawPortsStop(t *testing.T) {
	id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	ctx := s.ctx(t)
	tcp := nodev1.Protocol_PROTOCOL_TCP
	if _, err := s.c.PublishPort(ctx, &nodev1.PublishPortRequest{SandboxId: id, GuestPort: 9000, Protocol: tcp}); err != nil {
		t.Fatal(err)
	}
	vm, err := s.c.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: id})
	if err != nil {
		t.Fatalf("StopVM: %v", err)
	}
	if len(vm.PublishedPorts) != 0 {
		t.Errorf("STOPPED VM lists published_ports %v", vm.PublishedPorts)
	}
	_, err = s.c.PublishPort(ctx, &nodev1.PublishPortRequest{SandboxId: id, GuestPort: 9000, Protocol: tcp})
	wantCode(t, err, codes.FailedPrecondition)
	_, err = s.c.UnpublishPort(ctx, &nodev1.UnpublishPortRequest{SandboxId: id, GuestPort: 9000, Protocol: tcp})
	wantCode(t, err, codes.FailedPrecondition)
	vm, err = s.c.StartVM(ctx, &nodev1.StartVMRequest{SandboxId: id})
	if err != nil {
		t.Fatalf("StartVM: %v", err)
	}
	if len(vm.PublishedPorts) != 0 {
		t.Errorf("publications came back after StartVM: %v", vm.PublishedPorts)
	}
}

// --- Desktop ------------------------------------------------------------------------------

func (s *suite) testDesktop(t *testing.T) {
	id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	ctx := s.ctx(t)
	d, err := s.c.EnsureDesktop(ctx, &nodev1.EnsureDesktopRequest{SandboxId: id})
	if err != nil {
		t.Fatalf("EnsureDesktop: %v", err)
	}
	if d.Ready {
		t.Errorf("the first EnsureDesktop of a fresh VM is ready; want ready=false while it starts")
	}
	deadline := time.Now().Add(s.opts.Phase3.DesktopTimeout)
	for !d.Ready {
		if time.Now().After(deadline) {
			t.Fatalf("desktop not ready after %v: %q", s.opts.Phase3.DesktopTimeout, d.Message)
		}
		time.Sleep(500 * time.Millisecond)
		if d, err = s.c.EnsureDesktop(ctx, &nodev1.EnsureDesktopRequest{SandboxId: id}); err != nil {
			t.Fatalf("EnsureDesktop: %v", err)
		}
	}
	if d.Port == 0 || d.Port > 65535 {
		t.Fatalf("ready desktop with port %d", d.Port)
	}
	again, err := s.c.EnsureDesktop(ctx, &nodev1.EnsureDesktopRequest{SandboxId: id})
	if err != nil || !again.Ready || again.Port != d.Port {
		t.Errorf("EnsureDesktop on a ready desktop = %v, %v; want ready on port %d", again, err, d.Port)
	}

	// noVNC answers HTTP on guest loopback through the relay.
	st, err := OpenPort(ctx, s.c, id, d.Port, true)
	if err != nil {
		t.Fatalf("OpenPort to the desktop: %v", err)
	}
	if err := SendPortData(st, []byte("GET / HTTP/1.0\r\nHost: localhost\r\n\r\n")); err != nil {
		t.Fatal(err)
	}
	var got []byte
	for len(got) < len("HTTP/1.") {
		f, err := st.Recv()
		if err != nil {
			t.Fatalf("desktop answered %q, then %v", got, err)
		}
		got = append(got, f.GetData()...)
	}
	if !bytes.HasPrefix(got, []byte("HTTP/1.")) {
		t.Errorf("desktop answered %q, want an HTTP response", got)
	}
	st.CloseSend()

	_, err = s.c.EnsureDesktop(ctx, &nodev1.EnsureDesktopRequest{SandboxId: ids.Sandbox()})
	wantCode(t, err, codes.NotFound)
	if s.opts.Phase1.Stop {
		if _, err := s.c.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: id}); err != nil {
			t.Fatalf("StopVM: %v", err)
		}
		_, err = s.c.EnsureDesktop(ctx, &nodev1.EnsureDesktopRequest{SandboxId: id})
		wantCode(t, err, codes.FailedPrecondition)
	}
}

// --- Health ---------------------------------------------------------------------------------

// waitHealth polls GetVM until the VM's health is in state, and returns it.
func (s *suite) waitHealth(t *testing.T, id string, state nodev1.HealthState) *nodev1.Health {
	t.Helper()
	ctx := s.ctx(t)
	deadline := time.Now().Add(s.opts.Phase3.HealthTimeout)
	for {
		vm, err := s.c.GetVM(ctx, &nodev1.GetVMRequest{SandboxId: id})
		if err != nil {
			t.Fatal(err)
		}
		if h := vm.GetHealth(); h.GetState() == state {
			return h
		}
		if time.Now().After(deadline) {
			t.Fatalf("health is %v after %v, want %s", vm.GetHealth(), s.opts.Phase3.HealthTimeout, state)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func (s *suite) testHealth(t *testing.T, id string) {
	h := s.waitHealth(t, id, nodev1.HealthState_HEALTH_STATE_OK)
	if h.Reason != "" || h.SinceUnixMs == 0 || h.CheckedAtUnixMs == 0 {
		t.Errorf("OK health = %v; want no reason, since and checked_at set", h)
	}
	if s.opts.Degrade != nil {
		t.Run("Degraded", s.testHealthDegraded)
	}
	if s.opts.Phase1.Stop {
		t.Run("UnknownWhenStopped", s.testHealthStopped)
	}
}

func (s *suite) testHealthDegraded(t *testing.T) {
	id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	ok := s.waitHealth(t, id, nodev1.HealthState_HEALTH_STATE_OK)
	restore, err := s.opts.Degrade(s.ctx(t), t, s.c, id)
	if err != nil {
		t.Fatalf("Degrade: %v", err)
	}
	h := s.waitHealth(t, id, nodev1.HealthState_HEALTH_STATE_DEGRADED)
	restore()
	if h.Reason != "network_unreachable" && h.Reason != "guest_agent_unreachable" {
		t.Errorf("DEGRADED reason %q, want network_unreachable or guest_agent_unreachable", h.Reason)
	}
	if h.SinceUnixMs < ok.SinceUnixMs {
		t.Errorf("DEGRADED since %d is before OK since %d", h.SinceUnixMs, ok.SinceUnixMs)
	}
	back := s.waitHealth(t, id, nodev1.HealthState_HEALTH_STATE_OK)
	if back.Reason != "" || back.SinceUnixMs < h.SinceUnixMs {
		t.Errorf("health after restore = %v (degraded since %d)", back, h.SinceUnixMs)
	}
}

func (s *suite) testHealthStopped(t *testing.T) {
	id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	s.waitHealth(t, id, nodev1.HealthState_HEALTH_STATE_OK)
	ctx := s.ctx(t)
	vm, err := s.c.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: id})
	if err != nil {
		t.Fatalf("StopVM: %v", err)
	}
	if st := vm.GetHealth().GetState(); st != nodev1.HealthState_HEALTH_STATE_UNKNOWN {
		t.Errorf("StopVM returned health %s, want UNKNOWN", st)
	}
	list, err := s.c.ListVMs(ctx, &nodev1.ListVMsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range list.Vms {
		if v.SandboxId == id && v.GetHealth().GetState() != nodev1.HealthState_HEALTH_STATE_UNKNOWN {
			t.Errorf("ListVMs: STOPPED VM health %s, want UNKNOWN", v.GetHealth().GetState())
		}
	}
}
