// OpenPort (openport.go) over a gRPC connection to the manager, on the fake
// launcher. The fake network's DialGuest dials the host's loopback, which
// stands in for the guest's address (localhost=false); the harness's real
// guest service relays localhost=true to the same loopback.

package node

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/portrelay"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/testport"
)

// portPaths are the two ways into a VM.
var portPaths = []struct {
	name      string
	localhost bool
}{
	{name: "direct", localhost: false},
	{name: "relay", localhost: true},
}

// portClient serves m on an in-memory gRPC connection.
func portClient(t *testing.T, m *Manager) nodev1.NodeClient {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	nodev1.RegisterNodeServer(srv, m)
	var wg sync.WaitGroup
	wg.Go(func() { _ = srv.Serve(lis) })
	conn, err := grpc.NewClient("passthrough:///node",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() {
		conn.Close()
		srv.Stop()
		wg.Wait()
	})
	return nodev1.NewNodeClient(conn)
}

// portTapHarness is a manager in TAP mode on a fake network, with a client.
func portTapHarness(t *testing.T, configure func(*Config)) (*harness, *fakeNetwork, nodev1.NodeClient) {
	t.Helper()
	network := newFakeNetwork()
	h := newHarness(t, harnessOptions{network: network, configure: configure})
	return h, network, portClient(t, h.mg)
}

// portContext bounds one test's RPCs, so a stream that should have ended
// fails the test instead of hanging it.
func portContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// portTarget is an echo server on the host's loopback. ended receives how
// each connection's read side finished: io.EOF, or the reset.
type portTarget struct {
	port  uint32
	ended chan error
}

func portEchoTarget(t *testing.T) *portTarget {
	t.Helper()
	lis, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	target := &portTarget{port: uint32(lis.Addr().(*net.TCPAddr).Port), ended: make(chan error, 64)}
	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		conns []net.Conn
	)
	wg.Go(func() {
		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, conn)
			mu.Unlock()
			wg.Go(func() {
				defer conn.Close()
				buf := make([]byte, 32<<10)
				for {
					n, err := conn.Read(buf)
					if n > 0 {
						if _, werr := conn.Write(buf[:n]); err == nil {
							err = werr
						}
					}
					if err != nil {
						target.ended <- err
						return
					}
				}
			})
		}
	})
	t.Cleanup(func() {
		lis.Close()
		mu.Lock()
		for _, c := range conns {
			c.Close()
		}
		mu.Unlock()
		wg.Wait()
	})
	return target
}

// wantReset requires the next connection to end with a reset.
func (p *portTarget) wantReset(t *testing.T) {
	t.Helper()
	select {
	case err := <-p.ended:
		if !errors.Is(err, syscall.ECONNRESET) {
			t.Fatalf("target connection ended with %v, want a reset", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the target connection never ended")
	}
}

// portOpenIdle opens a stream and proves it reaches the target with one
// round trip, then leaves it idle.
func portOpenIdle(t *testing.T, ctx context.Context, c nodev1.NodeClient, id string, port uint32, localhost bool) nodetest.PortStream {
	t.Helper()
	st, err := nodetest.OpenPort(ctx, c, id, port, localhost)
	if err != nil {
		t.Fatalf("OpenPort(%s:%d, localhost=%v): %v", id, port, localhost, err)
	}
	if err := nodetest.SendPortData(st, []byte("ping")); err != nil {
		t.Fatalf("send: %v", err)
	}
	var got []byte
	for len(got) < len("ping") {
		f, err := st.Recv()
		if err != nil {
			t.Fatalf("recv: %v", err)
		}
		got = append(got, f.GetData()...)
	}
	if string(got) != "ping" {
		t.Fatalf("echo = %q, want ping", got)
	}
	return st
}

// portRoundTrip echoes payload through a whole stream and requires an OK end.
func portRoundTrip(t *testing.T, ctx context.Context, c nodev1.NodeClient, id string, port uint32, localhost bool, payload []byte, closeSend bool) {
	t.Helper()
	st, err := nodetest.OpenPort(ctx, c, id, port, localhost)
	if err != nil {
		t.Fatalf("OpenPort(%s:%d, localhost=%v): %v", id, port, localhost, err)
	}
	sendErr := make(chan error, 1)
	go func() {
		err := nodetest.SendPortData(st, payload)
		switch {
		case err != nil:
		case closeSend:
			err = st.CloseSend()
		default:
			err = st.Send(&nodev1.PortFrame{Frame: &nodev1.PortFrame_CloseWrite{CloseWrite: true}})
		}
		sendErr <- err
	}()
	got, err := nodetest.ReadPort(st)
	if err != nil {
		t.Fatalf("read: %v after %d bytes", err, len(got))
	}
	if err := <-sendErr; err != nil {
		t.Fatalf("send: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("echoed %d bytes, sent %d, or they differ", len(got), len(payload))
	}
}

// portWantNoStreams requires every stream counter to be back at zero. A
// handler releases its slots before gRPC sends its status.
func portWantNoStreams(t *testing.T, m *Manager, sessions ...*readySession) {
	t.Helper()
	if n := m.portStreams.Load(); n != 0 {
		t.Errorf("node port stream counter = %d, want 0", n)
	}
	for _, s := range sessions {
		if n := s.streams.Load(); n != 0 {
			t.Errorf("sandbox %s port stream counter = %d, want 0", s.sandboxID, n)
		}
	}
}

// TestOpenPortEcho: both paths carry data both ways and end OK after either
// kind of half-close; only the direct path dials through the VM network.
func TestOpenPortEcho(t *testing.T) {
	payload := make([]byte, 1<<20)
	rand.Read(payload)
	for _, path := range portPaths {
		t.Run(path.name, func(t *testing.T) {
			h, network, c := portTapHarness(t, nil)
			id := ids.Sandbox()
			h.create(id, nil)
			session := sessionLive(t, h.mg, id)
			target := portEchoTarget(t)
			ctx := portContext(t)

			portRoundTrip(t, ctx, c, id, target.port, path.localhost, payload, false)
			portRoundTrip(t, ctx, c, id, target.port, path.localhost, []byte("close send"), true)
			portWantNoStreams(t, h.mg, session)

			want := 2
			if path.localhost {
				want = 0
			}
			if dials := network.dialLog(); len(dials) != want {
				t.Fatalf("DialGuest calls = %v, want %d", dials, want)
			}
		})
	}
}

// TestOpenPortFrameOrder: a bad first frame, port, order or size is
// INVALID_ARGUMENT on both paths.
func TestOpenPortFrameOrder(t *testing.T) {
	openFrame := func(id string, port uint32, localhost bool) *nodev1.PortFrame {
		return &nodev1.PortFrame{Frame: &nodev1.PortFrame_Open{Open: &nodev1.PortOpen{SandboxId: id, Port: port, Localhost: localhost}}}
	}
	for _, path := range portPaths {
		t.Run(path.name, func(t *testing.T) {
			h, _, c := portTapHarness(t, nil)
			id := ids.Sandbox()
			h.create(id, nil)
			session := sessionLive(t, h.mg, id)
			target := portEchoTarget(t)
			good := openFrame(id, target.port, path.localhost)

			cases := []struct {
				name string
				// first is sent before anything is read; nil half-closes.
				first *nodev1.PortFrame
				// then is sent after `opened`.
				then *nodev1.PortFrame
			}{
				{name: "data first", first: &nodev1.PortFrame{Frame: &nodev1.PortFrame_Data{Data: []byte("early")}}},
				{name: "half-close first"},
				{name: "port zero", first: openFrame(id, 0, path.localhost)},
				{name: "port too large", first: openFrame(id, 70000, path.localhost)},
				{name: "second open", first: good, then: good},
				{name: "client opened", first: good, then: &nodev1.PortFrame{Frame: &nodev1.PortFrame_Opened{Opened: &nodev1.PortOpened{}}}},
				{name: "oversize data", first: good, then: &nodev1.PortFrame{Frame: &nodev1.PortFrame_Data{Data: make([]byte, 64<<10+1)}}},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					st, err := c.OpenPort(portContext(t))
					if err != nil {
						t.Fatal(err)
					}
					if tc.first == nil {
						err = st.CloseSend()
					} else {
						err = st.Send(tc.first)
					}
					if err != nil {
						t.Fatalf("send: %v", err)
					}
					if tc.then != nil {
						f, err := st.Recv()
						if err != nil || f.GetOpened() == nil {
							t.Fatalf("first frame = %v, %v, want opened", f, err)
						}
						if err := st.Send(tc.then); err != nil {
							t.Fatalf("send: %v", err)
						}
					}
					_, err = nodetest.ReadPort(st)
					sessionWantCode(t, err, codes.InvalidArgument)
					portWantNoStreams(t, h.mg, session)
				})
			}
		})
	}
}

// TestOpenPortErrors: unknown VM, refused port, no network address and a
// STOPPED VM, each with its code and no stream slot left taken.
func TestOpenPortErrors(t *testing.T) {
	// Nothing listens on it, and nobody takes it before the test ends.
	refused := uint32(testport.Reserve(t, 1)[0])

	for _, path := range portPaths {
		t.Run(path.name, func(t *testing.T) {
			h, network, c := portTapHarness(t, nil)
			id := ids.Sandbox()
			h.create(id, nil)
			session := sessionLive(t, h.mg, id)
			target := portEchoTarget(t)
			ctx := portContext(t)

			_, err := nodetest.OpenPort(ctx, c, ids.Sandbox(), target.port, path.localhost)
			sessionWantCode(t, err, codes.NotFound)
			_, err = nodetest.OpenPort(ctx, c, id, refused, path.localhost)
			sessionWantCode(t, err, codes.Unavailable)
			portWantNoStreams(t, h.mg, session)

			if !path.localhost {
				network.mu.Lock()
				alloc := network.allocs[id]
				delete(network.allocs, id)
				network.mu.Unlock()
				_, err = nodetest.OpenPort(ctx, c, id, target.port, false)
				sessionWantCode(t, err, codes.Unavailable)
				if msg := status.Convert(err).Message(); !strings.Contains(msg, "no network address") {
					t.Errorf("message without an allocation = %q", msg)
				}
				portWantNoStreams(t, h.mg, session)
				network.mu.Lock()
				network.allocs[id] = alloc
				network.mu.Unlock()
			}

			if _, err := h.mg.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 1}); err != nil {
				t.Fatalf("StopVM: %v", err)
			}
			_, err = nodetest.OpenPort(ctx, c, id, target.port, path.localhost)
			sessionWantCode(t, err, codes.FailedPrecondition)
			portWantNoStreams(t, h.mg, session)
		})
	}
}

// portOldGuest is a guest agent built before the port relay: it serves
// everything but OpenPort.
type portOldGuest struct{ guestv1.GuestServer }

func (portOldGuest) OpenPort(stream portrelay.ServerStream) error {
	return guestv1.UnimplementedGuestServer{}.OpenPort(stream)
}

// TestOpenPortGuestWithoutRelay: a guest agent that cannot relay fails
// localhost=true with UNAVAILABLE, since UNIMPLEMENTED means the node lacks
// port streams. The direct path does not need the agent.
func TestOpenPortGuestWithoutRelay(t *testing.T) {
	h := newHarness(t, harnessOptions{
		network:   newFakeNetwork(),
		wrapGuest: func(g guestv1.GuestServer) guestv1.GuestServer { return portOldGuest{g} },
	})
	c := portClient(t, h.mg)
	id := ids.Sandbox()
	h.create(id, nil)
	session := sessionLive(t, h.mg, id)
	target := portEchoTarget(t)
	ctx := portContext(t)

	_, err := nodetest.OpenPort(ctx, c, id, target.port, true)
	sessionWantCode(t, err, codes.Unavailable)
	if msg := status.Convert(err).Message(); !strings.Contains(msg, "guest agent has no port relay") {
		t.Errorf("message = %q, want it to say the guest agent has no port relay", msg)
	}
	portWantNoStreams(t, h.mg, session)
	portRoundTrip(t, ctx, c, id, target.port, false, []byte("direct"), false)
}

// TestOpenPortUserMode: without a VM network the node reports no port streams
// and answers UNIMPLEMENTED.
func TestOpenPortUserMode(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	c := portClient(t, h.mg)
	id := ids.Sandbox()
	h.create(id, nil)
	ctx := portContext(t)

	info, err := c.Info(ctx, &nodev1.InfoRequest{})
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	if info.GetPortStreams() || info.GetMaxPortStreamsPerVm() != 0 {
		t.Fatalf("Info port_streams = %v, max = %d, want false, 0", info.GetPortStreams(), info.GetMaxPortStreamsPerVm())
	}
	for _, path := range portPaths {
		_, err := nodetest.OpenPort(ctx, c, id, 80, path.localhost)
		sessionWantCode(t, err, codes.Unimplemented)
	}
}

// TestOpenPortInfo: in TAP mode Info reports the capability and the per-VM
// cap.
func TestOpenPortInfo(t *testing.T) {
	cases := []struct {
		name string
		set  uint32
		want uint32
	}{
		{name: "default", want: DefaultPortStreamsPerVM},
		{name: "configured", set: 7, want: 7},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, c := portTapHarness(t, func(cfg *Config) { cfg.PortStreamsPerVM = tc.set })
			info, err := c.Info(portContext(t), &nodev1.InfoRequest{})
			if err != nil {
				t.Fatalf("Info: %v", err)
			}
			if !info.GetPortStreams() || info.GetMaxPortStreamsPerVm() != tc.want {
				t.Fatalf("Info port_streams = %v, max = %d, want true, %d", info.GetPortStreams(), info.GetMaxPortStreamsPerVm(), tc.want)
			}
		})
	}
}

// TestOpenPortLimitPerVM: both paths share one VM's cap, another VM has its
// own, and a canceled stream resets the target and frees its slot.
func TestOpenPortLimitPerVM(t *testing.T) {
	h, _, c := portTapHarness(t, func(cfg *Config) { cfg.PortStreamsPerVM = 2 })
	id, other := ids.Sandbox(), ids.Sandbox()
	h.create(id, nil)
	h.create(other, nil)
	session, otherSession := sessionLive(t, h.mg, id), sessionLive(t, h.mg, other)
	directTarget, relayTarget := portEchoTarget(t), portEchoTarget(t)
	ctx := portContext(t)

	directCtx, cancelDirect := context.WithCancel(ctx)
	defer cancelDirect()
	relayCtx, cancelRelay := context.WithCancel(ctx)
	defer cancelRelay()
	portOpenIdle(t, directCtx, c, id, directTarget.port, false)
	portOpenIdle(t, relayCtx, c, id, relayTarget.port, true)
	for _, path := range portPaths {
		_, err := nodetest.OpenPort(ctx, c, id, directTarget.port, path.localhost)
		sessionWantCode(t, err, codes.ResourceExhausted)
	}
	// The refused streams took nothing.
	if vmN, nodeN := session.streams.Load(), h.mg.portStreams.Load(); vmN != 2 || nodeN != 2 {
		t.Fatalf("counters after refusals = vm %d, node %d, want 2, 2", vmN, nodeN)
	}
	portRoundTrip(t, ctx, c, other, directTarget.port, false, []byte("other vm"), false)
	// The echo target saw that stream's clean end.
	if err := <-directTarget.ended; !errors.Is(err, io.EOF) {
		t.Fatalf("clean stream ended the target with %v", err)
	}

	cancelDirect()
	directTarget.wantReset(t)
	waitFor(t, "the canceled stream's slot", func() bool { return session.streams.Load() == 1 })
	portRoundTrip(t, ctx, c, id, directTarget.port, false, []byte("again"), false)

	cancelRelay()
	relayTarget.wantReset(t)
	waitFor(t, "every slot", func() bool { return session.streams.Load() == 0 && h.mg.portStreams.Load() == 0 })
	portWantNoStreams(t, h.mg, session, otherSession)
}

// TestOpenPortLimitPerNode: the node's cap covers every VM, below each VM's
// own cap.
func TestOpenPortLimitPerNode(t *testing.T) {
	h, _, c := portTapHarness(t, func(cfg *Config) {
		cfg.PortStreamsPerVM = 2
		cfg.PortStreams = 3
	})
	a, b := ids.Sandbox(), ids.Sandbox()
	h.create(a, nil)
	h.create(b, nil)
	sa, sb := sessionLive(t, h.mg, a), sessionLive(t, h.mg, b)
	target := portEchoTarget(t)
	ctx := portContext(t)

	streams, cancel := context.WithCancel(ctx)
	defer cancel()
	portOpenIdle(t, streams, c, a, target.port, false)
	portOpenIdle(t, streams, c, a, target.port, true)
	portOpenIdle(t, streams, c, b, target.port, false)
	for _, path := range portPaths {
		_, err := nodetest.OpenPort(ctx, c, b, target.port, path.localhost)
		sessionWantCode(t, err, codes.ResourceExhausted)
	}
	if an, bn, n := sa.streams.Load(), sb.streams.Load(), h.mg.portStreams.Load(); an != 2 || bn != 1 || n != 3 {
		t.Fatalf("counters = %d, %d, node %d, want 2, 1, node 3", an, bn, n)
	}

	cancel()
	waitFor(t, "every slot", func() bool {
		return sa.streams.Load() == 0 && sb.streams.Load() == 0 && h.mg.portStreams.Load() == 0
	})
	portRoundTrip(t, ctx, c, b, target.port, false, []byte("room again"), false)
	portWantNoStreams(t, h.mg, sa, sb)
}

// TestOpenPortEndedByLifecycle: StopVM, ResetVM, DeleteVM and a node
// shutdown end an open stream of either path with UNAVAILABLE, reset the
// target and release the slots.
func TestOpenPortEndedByLifecycle(t *testing.T) {
	setup := func(t *testing.T) (*harness, string, nodev1.NodeClient) {
		h, _, c := portTapHarness(t, nil)
		id := ids.Sandbox()
		h.create(id, nil)
		return h, id, c
	}
	cases := []struct {
		name string
		// setup boots one READY VM in TAP mode.
		setup func(t *testing.T) (*harness, string, nodev1.NodeClient)
		end   func(ctx context.Context, m *Manager, id string) error
		// after is the code of a new OpenPort; OK means it works again.
		after codes.Code
	}{
		{
			name:  "stop",
			setup: setup,
			end: func(ctx context.Context, m *Manager, id string) error {
				_, err := m.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 1})
				return err
			},
			after: codes.FailedPrecondition,
		},
		{
			name: "reset",
			setup: func(t *testing.T) (*harness, string, nodev1.NodeClient) {
				env := resetvmSetup(t, resetvmOptions{network: newFakeNetwork()})
				env.create()
				return env.h, env.id, portClient(t, env.h.mg)
			},
			end: func(ctx context.Context, m *Manager, id string) error {
				_, err := m.ResetVM(ctx, &nodev1.ResetVMRequest{SandboxId: id})
				return err
			},
			after: codes.OK,
		},
		{
			name:  "delete",
			setup: setup,
			end: func(ctx context.Context, m *Manager, id string) error {
				_, err := m.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: id})
				return err
			},
			after: codes.NotFound,
		},
		{
			// The Phase 2b self-fence stops the VM like a hard stop.
			name:  "fence",
			setup: setup,
			end: func(ctx context.Context, m *Manager, _ string) error {
				m.Fence(ctx, 60)
				return nil
			},
			after: codes.FailedPrecondition,
		},
		{
			name:  "shutdown",
			setup: setup,
			end: func(ctx context.Context, m *Manager, _ string) error {
				return m.Shutdown(ctx)
			},
			after: codes.FailedPrecondition,
		},
	}
	for _, tc := range cases {
		for _, path := range portPaths {
			t.Run(tc.name+"/"+path.name, func(t *testing.T) {
				h, id, c := tc.setup(t)
				session := sessionLive(t, h.mg, id)
				target := portEchoTarget(t)
				ctx := portContext(t)
				st := portOpenIdle(t, ctx, c, id, target.port, path.localhost)
				if vmN, nodeN := session.streams.Load(), h.mg.portStreams.Load(); vmN != 1 || nodeN != 1 {
					t.Fatalf("counters with one stream = vm %d, node %d", vmN, nodeN)
				}

				if err := tc.end(ctx, h.mg, id); err != nil {
					t.Fatalf("%s: %v", tc.name, err)
				}
				_, err := nodetest.ReadPort(st)
				sessionWantCode(t, err, codes.Unavailable)
				// On the relay path the closing guest connection may report
				// first, with the same code.
				if msg := status.Convert(err).Message(); !path.localhost && !strings.Contains(msg, "left READY") {
					t.Errorf("message = %q, want it to say the sandbox left READY", msg)
				}
				target.wantReset(t)
				portWantNoStreams(t, h.mg, session)

				if tc.after == codes.OK {
					portRoundTrip(t, ctx, c, id, target.port, path.localhost, []byte("after"), false)
					return
				}
				_, err = nodetest.OpenPort(ctx, c, id, target.port, path.localhost)
				sessionWantCode(t, err, tc.after)
			})
		}
	}
}

// TestOpenPortEndedDuringDial: the READY period also bounds a connect that
// is still in progress.
func TestOpenPortEndedDuringDial(t *testing.T) {
	h, network, c := portTapHarness(t, nil)
	id := ids.Sandbox()
	h.create(id, nil)
	session := sessionLive(t, h.mg, id)
	dialing := make(chan struct{})
	network.mu.Lock()
	network.dialGuest = func(ctx context.Context, _ uint32) (net.Conn, error) {
		close(dialing)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	network.mu.Unlock()
	ctx := portContext(t)

	done := make(chan error, 1)
	go func() {
		_, err := nodetest.OpenPort(ctx, c, id, 80, false)
		done <- err
	}()
	select {
	case <-dialing:
	case <-ctx.Done():
		t.Fatal("the node never dialed")
	}
	if _, err := h.mg.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 1}); err != nil {
		t.Fatalf("StopVM: %v", err)
	}
	sessionWantCode(t, <-done, codes.Unavailable)
	portWantNoStreams(t, h.mg, session)
}

// portLogBuffer collects log output written from several goroutines.
type portLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *portLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *portLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestOpenPortLogsNoData: a stream is logged at Debug with its routing and
// outcome, never its bytes.
func TestOpenPortLogsNoData(t *testing.T) {
	var logs portLogBuffer
	h, _, c := portTapHarness(t, func(cfg *Config) {
		cfg.Log = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	})
	id := ids.Sandbox()
	h.create(id, nil)
	target := portEchoTarget(t)
	const payload = "port-payload-that-must-not-be-logged"
	for _, path := range portPaths {
		portRoundTrip(t, portContext(t), c, id, target.port, path.localhost, []byte(payload), false)
	}

	out := logs.String()
	if strings.Contains(out, payload) {
		t.Fatal("stream data reached the log")
	}
	var lines []string
	for line := range strings.Lines(out) {
		if strings.Contains(line, "node: port stream ended") {
			lines = append(lines, line)
		}
	}
	if len(lines) != 2 {
		t.Fatalf("%d port stream log lines, want 2", len(lines))
	}
	for _, line := range lines {
		for _, want := range []string{"level=DEBUG", "sandbox=" + id, "port=", "localhost=", "duration=", "code=OK"} {
			if !strings.Contains(line, want) {
				t.Errorf("log line lacks %q: %s", want, line)
			}
		}
	}
}

// portWindowStream is a serving stream driven by hand. OpenPort first asks
// for its context after it has taken the VM's ready session and before it
// ties the stream to it, so inWindow runs exactly there.
type portWindowStream struct {
	grpc.ServerStream // nil: OpenPort uses only the methods below
	ctx               context.Context
	open              chan *nodev1.PortFrame
	once              sync.Once
	inWindow          func()

	mu   sync.Mutex
	sent []*nodev1.PortFrame
}

func (s *portWindowStream) Context() context.Context {
	s.once.Do(s.inWindow)
	return s.ctx
}

func (s *portWindowStream) Recv() (*nodev1.PortFrame, error) {
	select {
	case f := <-s.open:
		return f, nil
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}

func (s *portWindowStream) Send(f *nodev1.PortFrame) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = append(s.sent, f)
	return nil
}

// TestOpenPortSessionEndsBeforeBind: a VM that leaves READY between the
// session lookup and the stream being tied to it ends the stream with
// UNAVAILABLE, without connecting anywhere.
func TestOpenPortSessionEndsBeforeBind(t *testing.T) {
	for _, path := range portPaths {
		t.Run(path.name, func(t *testing.T) {
			h, network, _ := portTapHarness(t, nil)
			id := ids.Sandbox()
			h.create(id, nil)
			session := sessionLive(t, h.mg, id)
			target := portEchoTarget(t)

			// Only the session ends: the VM, its network and its guest stay
			// usable, so nothing but the session can stop the stream.
			stream := &portWindowStream{ctx: portContext(t), open: make(chan *nodev1.PortFrame, 1)}
			stream.inWindow = func() {
				h.mg.mu.Lock()
				v := h.mg.vms[id]
				h.mg.mu.Unlock()
				v.mu.Lock()
				defer v.mu.Unlock()
				v.leaveReadyLocked(errSessionReset)
			}
			stream.open <- &nodev1.PortFrame{Frame: &nodev1.PortFrame_Open{Open: &nodev1.PortOpen{SandboxId: id, Port: target.port, Localhost: path.localhost}}}

			err := h.mg.OpenPort(stream)
			sessionWantCode(t, err, codes.Unavailable)
			if msg := status.Convert(err).Message(); !strings.Contains(msg, "left READY") {
				t.Errorf("message = %q, want it to say the sandbox left READY", msg)
			}
			stream.mu.Lock()
			defer stream.mu.Unlock()
			if len(stream.sent) != 0 {
				t.Errorf("sent %v on a stream whose READY period was over", stream.sent)
			}
			if dials := network.dialLog(); len(dials) != 0 {
				t.Errorf("DialGuest calls = %v, want none", dials)
			}
			portWantNoStreams(t, h.mg, session)
		})
	}
}
