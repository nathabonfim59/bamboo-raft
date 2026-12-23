package portrelay

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/testport"
)

// portHelperNode is a nodev1.Node whose only RPC is the handler under test.
type portHelperNode struct {
	nodev1.UnimplementedNodeServer
	handle   func(ServerStream) error
	returned chan error // what each handler returned, if anyone listens
}

func (n *portHelperNode) OpenPort(st grpc.BidiStreamingServer[nodev1.PortFrame, nodev1.PortFrame]) error {
	err := n.handle(st)
	select {
	case n.returned <- err:
	default:
	}
	return err
}

// portHelperStart serves handle over bufconn.
func portHelperStart(t *testing.T, handle func(ServerStream) error) (nodev1.NodeClient, <-chan error) {
	t.Helper()
	node := &portHelperNode{handle: handle, returned: make(chan error, 256)}
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	nodev1.RegisterNodeServer(srv, node)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return nodev1.NewNodeClient(conn), node.returned
}

// portHelperDial dials a loopback target.
func portHelperDial(ctx context.Context, port uint32) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, "tcp", (&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: int(port)}).String())
}

func portHelperServe(st ServerStream) error { return Serve(st, portHelperDial, Options{}) }

// portHelperUpstream adapts a client to Forward's open function.
func portHelperUpstream(c nodev1.NodeClient) func(context.Context) (ClientStream, error) {
	return func(ctx context.Context) (ClientStream, error) { return c.OpenPort(ctx) }
}

// portHelperPeeked runs Peek before handle, as a handler that routes does.
func portHelperPeeked(handle func(ServerStream) error) func(ServerStream) error {
	return func(st ServerStream) error {
		_, st, err := Peek(st)
		if err != nil {
			return err
		}
		return handle(st)
	}
}

// portHelperTopologies runs f against a Serve alone and against a Forward in
// front of a Serve, each with and without a Peek first. returned reports what
// the outermost handler returned.
func portHelperTopologies(t *testing.T, f func(t *testing.T, c nodev1.NodeClient, returned <-chan error)) {
	forwarding := func(t *testing.T) func(ServerStream) error {
		guest, _ := portHelperStart(t, portHelperServe)
		return func(st ServerStream) error {
			return Forward(st.Context(), st, portHelperUpstream(guest))
		}
	}
	for _, topology := range []struct {
		name   string
		handle func(t *testing.T) func(ServerStream) error
	}{
		{"serve", func(*testing.T) func(ServerStream) error { return portHelperServe }},
		{"forward", forwarding},
		{"peek serve", func(*testing.T) func(ServerStream) error { return portHelperPeeked(portHelperServe) }},
		{"peek forward", func(t *testing.T) func(ServerStream) error { return portHelperPeeked(forwarding(t)) }},
	} {
		t.Run(topology.name, func(t *testing.T) {
			c, returned := portHelperStart(t, topology.handle(t))
			f(t, c, returned)
		})
	}
}

// portHelperTarget listens on loopback and runs serve on every connection,
// closing it afterwards. done is closed when the test ends.
func portHelperTarget(t *testing.T, serve func(conn *net.TCPConn, done <-chan struct{})) uint32 {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	var conns []net.Conn
	wg.Go(func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
			wg.Go(func() {
				defer c.Close()
				serve(c.(*net.TCPConn), done)
			})
		}
	})
	t.Cleanup(func() {
		close(done)
		ln.Close()
		mu.Lock()
		for _, c := range conns {
			c.Close()
		}
		mu.Unlock()
		wg.Wait()
	})
	return uint32(ln.Addr().(*net.TCPAddr).Port)
}

func portHelperEcho(conn *net.TCPConn, _ <-chan struct{}) { io.Copy(conn, conn) }

// portHelperHold reads everything and never closes first.
func portHelperHold(conn *net.TCPConn, done <-chan struct{}) {
	io.Copy(io.Discard, conn)
	<-done
}

// portHelperWatch holds the connection and reports how its reading ended: nil
// for an EOF.
func portHelperWatch(t *testing.T) (uint32, <-chan error) {
	ended := make(chan error, 1)
	port := portHelperTarget(t, func(conn *net.TCPConn, _ <-chan struct{}) {
		_, err := io.Copy(io.Discard, conn)
		ended <- err
	})
	return port, ended
}

// portHelperClosedPort returns a port that nothing listens on during t.
func portHelperClosedPort(t *testing.T) uint32 {
	t.Helper()
	return uint32(testport.Reserve(t, 1)[0])
}

func portHelperContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func portHelperOpen(t *testing.T, ctx context.Context, c nodev1.NodeClient, port uint32) nodetest.PortStream {
	t.Helper()
	st, err := nodetest.OpenPort(ctx, c, "bx_test", port, false)
	if err != nil {
		t.Fatalf("OpenPort(%d): %v", port, err)
	}
	return st
}

func portHelperOpenFrame(port uint32) *nodev1.PortFrame {
	return &nodev1.PortFrame{Frame: &nodev1.PortFrame_Open{Open: &nodev1.PortOpen{SandboxId: "bx_test", Port: port}}}
}

func portHelperCloseWrite() *nodev1.PortFrame {
	return &nodev1.PortFrame{Frame: &nodev1.PortFrame_CloseWrite{CloseWrite: true}}
}

func portHelperWantCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("got %v (%v), want %v", got, err, want)
	}
}

// portHelperReceive waits for one value.
func portHelperReceive[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

func TestBadFirstFrame(t *testing.T) {
	tests := []struct {
		name  string
		frame *nodev1.PortFrame // nil: CloseSend at once
	}{
		{"nothing", nil},
		{"data", dataFrame([]byte("early"))},
		{"opened", openedFrame()},
		{"close_write", portHelperCloseWrite()},
		{"empty frame", &nodev1.PortFrame{}},
		{"port 0", portHelperOpenFrame(0)},
		{"port 65536", portHelperOpenFrame(65536)},
		{"port 70000", portHelperOpenFrame(70000)},
	}
	portHelperTopologies(t, func(t *testing.T, c nodev1.NodeClient, _ <-chan error) {
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				st, err := c.OpenPort(portHelperContext(t))
				if err != nil {
					t.Fatal(err)
				}
				if tc.frame == nil {
					st.CloseSend()
				} else {
					st.Send(tc.frame)
				}
				_, err = nodetest.ReadPort(st)
				portHelperWantCode(t, err, codes.InvalidArgument)
			})
		}
	})
}

func TestBadFrameAfterOpened(t *testing.T) {
	tests := []struct {
		name   string
		frames []*nodev1.PortFrame
	}{
		{"second open", []*nodev1.PortFrame{portHelperOpenFrame(80)}},
		{"opened", []*nodev1.PortFrame{openedFrame()}},
		{"empty frame", []*nodev1.PortFrame{{}}},
		{"data after close_write", []*nodev1.PortFrame{portHelperCloseWrite(), dataFrame([]byte("late"))}},
		{"empty data after close_write", []*nodev1.PortFrame{portHelperCloseWrite(), dataFrame(nil)}},
		{"close_write twice", []*nodev1.PortFrame{portHelperCloseWrite(), portHelperCloseWrite()}},
		{"oversize data", []*nodev1.PortFrame{dataFrame(make([]byte, MaxFrame+1))}},
	}
	portHelperTopologies(t, func(t *testing.T, c nodev1.NodeClient, _ <-chan error) {
		port := portHelperTarget(t, portHelperHold)
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				st := portHelperOpen(t, portHelperContext(t), c, port)
				for _, f := range tc.frames {
					st.Send(f)
				}
				_, err := nodetest.ReadPort(st)
				portHelperWantCode(t, err, codes.InvalidArgument)
			})
		}
	})
}

func TestEcho(t *testing.T) {
	tests := []struct {
		name      string
		send      []string // one data frame each, empty ones included
		closeSend bool     // half-close with CloseSend, not close_write
		want      string
	}{
		{"close_write", []string{"hello"}, false, "hello"},
		{"CloseSend", []string{"hello"}, true, "hello"},
		{"empty frames ignored", []string{"", "a", "", "b", ""}, false, "ab"},
		{"nothing sent", nil, false, ""},
	}
	portHelperTopologies(t, func(t *testing.T, c nodev1.NodeClient, returned <-chan error) {
		port := portHelperTarget(t, portHelperEcho)
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				st := portHelperOpen(t, portHelperContext(t), c, port)
				for _, s := range tc.send {
					if err := st.Send(dataFrame([]byte(s))); err != nil {
						t.Fatal(err)
					}
				}
				if tc.closeSend {
					st.CloseSend()
				} else {
					st.Send(portHelperCloseWrite())
				}
				got, err := nodetest.ReadPort(st)
				if err != nil || string(got) != tc.want {
					t.Fatalf("echo = %q, %v; want %q", got, err, tc.want)
				}
				if err := portHelperReceive(t, returned, "the handler"); err != nil {
					t.Errorf("handler returned %v, want nil", err)
				}
			})
		}
	})
}

// The target sees the caller's half-close as an EOF and can still answer.
func TestHalfClose(t *testing.T) {
	reply := bytes.Repeat([]byte("r"), 3*MaxFrame+7)
	portHelperTopologies(t, func(t *testing.T, c nodev1.NodeClient, _ <-chan error) {
		port := portHelperTarget(t, func(conn *net.TCPConn, _ <-chan struct{}) {
			got, err := io.ReadAll(conn)
			if err != nil {
				return
			}
			conn.Write(append(got, reply...))
		})
		st := portHelperOpen(t, portHelperContext(t), c, port)
		st.Send(dataFrame([]byte("request")))
		st.Send(portHelperCloseWrite())
		got, err := nodetest.ReadPort(st)
		if err != nil {
			t.Fatal(err)
		}
		if want := append([]byte("request"), reply...); !bytes.Equal(got, want) {
			t.Fatalf("got %d bytes, want %d", len(got), len(want))
		}
	})
}

// A target that speaks first and closes: opened, its data, OK, and the
// connection closed both ways although the caller never half-closed.
func TestTargetCloses(t *testing.T) {
	portHelperTopologies(t, func(t *testing.T, c nodev1.NodeClient, _ <-chan error) {
		closed := make(chan error, 1)
		port := portHelperTarget(t, func(conn *net.TCPConn, _ <-chan struct{}) {
			conn.Write([]byte("banner"))
			conn.CloseWrite()
			_, err := io.Copy(io.Discard, conn)
			closed <- err
		})
		st := portHelperOpen(t, portHelperContext(t), c, port) // checks opened comes first
		got, err := nodetest.ReadPort(st)
		if err != nil || string(got) != "banner" {
			t.Fatalf("got %q, %v", got, err)
		}
		if err := portHelperReceive(t, closed, "the relay to close the connection"); err != nil {
			t.Errorf("target read ended with %v, want EOF", err)
		}
	})
}

func TestLarge(t *testing.T) {
	payload := make([]byte, 8<<20)
	rand.Read(payload)
	portHelperTopologies(t, func(t *testing.T, c nodev1.NodeClient, _ <-chan error) {
		st := portHelperOpen(t, portHelperContext(t), c, portHelperTarget(t, portHelperEcho))
		sent := make(chan error, 1)
		go func() {
			err := nodetest.SendPortData(st, payload)
			if err == nil {
				err = st.Send(portHelperCloseWrite())
			}
			sent <- err
		}()
		sum := sha256.New()
		n := 0
		for {
			f, err := st.Recv()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("after %d bytes: %v", n, err)
			}
			if l := len(f.GetData()); l == 0 || l > MaxFrame {
				t.Fatalf("data frame of %d bytes", l)
			}
			sum.Write(f.GetData())
			n += len(f.GetData())
		}
		if err := <-sent; err != nil {
			t.Fatalf("send: %v", err)
		}
		if want := sha256.Sum256(payload); n != len(payload) || !bytes.Equal(sum.Sum(nil), want[:]) {
			t.Fatalf("echoed %d bytes of %d, or the checksum differs", n, len(payload))
		}
	})
}

func TestConcurrent(t *testing.T) {
	portHelperTopologies(t, func(t *testing.T, c nodev1.NodeClient, _ <-chan error) {
		port := portHelperTarget(t, portHelperEcho)
		ctx := portHelperContext(t)
		var wg sync.WaitGroup
		for i := range 64 {
			wg.Go(func() {
				payload := make([]byte, 100<<10+i)
				rand.Read(payload)
				st, err := nodetest.OpenPort(ctx, c, "bx_test", port, false)
				if err != nil {
					t.Errorf("stream %d: %v", i, err)
					return
				}
				sent := make(chan struct{})
				go func() {
					defer close(sent)
					if nodetest.SendPortData(st, payload) == nil {
						st.Send(portHelperCloseWrite())
					}
				}()
				got, err := nodetest.ReadPort(st)
				<-sent
				if err != nil || !bytes.Equal(got, payload) {
					t.Errorf("stream %d: %d bytes of %d, %v", i, len(got), len(payload), err)
				}
			})
		}
		wg.Wait()
	})
}

func TestRefused(t *testing.T) {
	portHelperTopologies(t, func(t *testing.T, c nodev1.NodeClient, _ <-chan error) {
		_, err := nodetest.OpenPort(portHelperContext(t), c, "bx_test", portHelperClosedPort(t), false)
		portHelperWantCode(t, err, codes.Unavailable)
	})
}

func TestTargetReset(t *testing.T) {
	portHelperTopologies(t, func(t *testing.T, c nodev1.NodeClient, _ <-chan error) {
		port := portHelperTarget(t, func(conn *net.TCPConn, _ <-chan struct{}) {
			conn.Read(make([]byte, 1))
			conn.SetLinger(0)
		})
		st := portHelperOpen(t, portHelperContext(t), c, port)
		st.Send(dataFrame([]byte("x")))
		_, err := nodetest.ReadPort(st)
		portHelperWantCode(t, err, codes.Unavailable)
	})
}

func TestCallerCancelResetsTarget(t *testing.T) {
	portHelperTopologies(t, func(t *testing.T, c nodev1.NodeClient, returned <-chan error) {
		port, ended := portHelperWatch(t)
		ctx, cancel := context.WithCancel(portHelperContext(t))
		defer cancel()
		portHelperOpen(t, ctx, c, port)
		cancel()
		if err := portHelperReceive(t, ended, "the target"); !errors.Is(err, syscall.ECONNRESET) {
			t.Errorf("target read ended with %v, want ECONNRESET", err)
		}
		portHelperWantCode(t, portHelperReceive(t, returned, "the handler"), codes.Canceled)
	})
}

// portHelperBlockedDial never connects; it reports each dial's context.
func portHelperBlockedDial(dialing chan<- context.Context) Dialer {
	return func(ctx context.Context, _ uint32) (net.Conn, error) {
		dialing <- ctx
		<-ctx.Done()
		return nil, ctx.Err()
	}
}

func TestConnectTimeout(t *testing.T) {
	dialing := make(chan context.Context, 1)
	c, _ := portHelperStart(t, func(st ServerStream) error {
		return Serve(st, portHelperBlockedDial(dialing), Options{ConnectTimeout: 50 * time.Millisecond})
	})
	_, err := nodetest.OpenPort(portHelperContext(t), c, "bx_test", 80, false)
	portHelperWantCode(t, err, codes.DeadlineExceeded)
}

func TestDefaultConnectTimeout(t *testing.T) {
	left := make(chan time.Duration, 1)
	c, _ := portHelperStart(t, func(st ServerStream) error {
		return Serve(st, func(ctx context.Context, _ uint32) (net.Conn, error) {
			deadline, _ := ctx.Deadline()
			left <- time.Until(deadline)
			return nil, syscall.ECONNREFUSED
		}, Options{})
	})
	// No deadline on the caller's side: the one the dialer sees is Serve's.
	_, err := nodetest.OpenPort(t.Context(), c, "bx_test", 80, false)
	portHelperWantCode(t, err, codes.Unavailable)
	if d := <-left; d <= 9*time.Second || d > DefaultConnectTimeout {
		t.Errorf("dial deadline in %v, want about %v", d, DefaultConnectTimeout)
	}
}

func TestDialErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want codes.Code
	}{
		{"refused", syscall.ECONNREFUSED, codes.Unavailable},
		{"reset", syscall.ECONNRESET, codes.Unavailable},
		{"unreachable", syscall.EHOSTUNREACH, codes.Unavailable},
		{"a status", status.Error(codes.NotFound, "no allocation"), codes.NotFound},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := portHelperStart(t, func(st ServerStream) error {
				return Serve(st, func(context.Context, uint32) (net.Conn, error) { return nil, tc.err }, Options{})
			})
			_, err := nodetest.OpenPort(portHelperContext(t), c, "bx_test", 80, false)
			portHelperWantCode(t, err, tc.want)
		})
	}
}

func TestCallerCancelDuringDial(t *testing.T) {
	dialing := make(chan context.Context, 1)
	c, returned := portHelperStart(t, func(st ServerStream) error {
		return Serve(st, portHelperBlockedDial(dialing), Options{})
	})
	ctx, cancel := context.WithCancel(portHelperContext(t))
	defer cancel()
	st, err := c.OpenPort(ctx)
	if err != nil {
		t.Fatal(err)
	}
	st.Send(portHelperOpenFrame(80))
	portHelperReceive(t, dialing, "the dial")
	cancel()
	portHelperWantCode(t, portHelperReceive(t, returned, "the handler"), codes.Canceled)
}

// A connection made just as the stream ends is reset, not leaked.
func TestDialSucceedsAfterCancel(t *testing.T) {
	port, ended := portHelperWatch(t)
	dialing := make(chan context.Context, 1)
	c, returned := portHelperStart(t, func(st ServerStream) error {
		return Serve(st, func(ctx context.Context, port uint32) (net.Conn, error) {
			dialing <- ctx
			<-ctx.Done()
			return portHelperDial(context.WithoutCancel(ctx), port)
		}, Options{})
	})
	ctx, cancel := context.WithCancel(portHelperContext(t))
	defer cancel()
	st, err := c.OpenPort(ctx)
	if err != nil {
		t.Fatal(err)
	}
	st.Send(portHelperOpenFrame(port))
	portHelperReceive(t, dialing, "the dial")
	cancel()
	portHelperWantCode(t, portHelperReceive(t, returned, "the handler"), codes.Canceled)
	// The reset may beat the target's first read or show up in it.
	if err := portHelperReceive(t, ended, "the target"); !errors.Is(err, syscall.ECONNRESET) {
		t.Errorf("target read ended with %v, want ECONNRESET", err)
	}
}

// portHelperEndable is a stream the server side can end, as the node does
// when a VM leaves READY.
type portHelperEndable struct {
	ServerStream
	ctx context.Context
}

func (s portHelperEndable) Context() context.Context { return s.ctx }

// portHelperEndableStart serves Serve on streams that end() cuts.
func portHelperEndableStart(t *testing.T, dial Dialer) (c nodev1.NodeClient, returned <-chan error, end func(error)) {
	vm, end := context.WithCancelCause(context.Background())
	t.Cleanup(func() { end(nil) })
	c, returned = portHelperStart(t, func(st ServerStream) error {
		ctx, cancel := context.WithCancelCause(st.Context())
		defer cancel(nil)
		defer context.AfterFunc(vm, func() { cancel(context.Cause(vm)) })()
		return Serve(portHelperEndable{st, ctx}, dial, Options{})
	})
	return c, returned, end
}

func TestEndedByStreamContextCause(t *testing.T) {
	gone := status.Error(codes.Unavailable, "sandbox stopped")

	t.Run("open stream", func(t *testing.T) {
		port, ended := portHelperWatch(t)
		c, returned, end := portHelperEndableStart(t, portHelperDial)
		st := portHelperOpen(t, portHelperContext(t), c, port)
		end(gone)
		_, err := nodetest.ReadPort(st)
		portHelperWantCode(t, err, codes.Unavailable)
		portHelperWantCode(t, portHelperReceive(t, returned, "the handler"), codes.Unavailable)
		if err := portHelperReceive(t, ended, "the target"); !errors.Is(err, syscall.ECONNRESET) {
			t.Errorf("target read ended with %v, want ECONNRESET", err)
		}
	})

	t.Run("while dialing", func(t *testing.T) {
		dialing := make(chan context.Context, 1)
		c, _, end := portHelperEndableStart(t, portHelperBlockedDial(dialing))
		st, err := c.OpenPort(portHelperContext(t))
		if err != nil {
			t.Fatal(err)
		}
		st.Send(portHelperOpenFrame(80))
		portHelperReceive(t, dialing, "the dial")
		end(gone)
		_, err = nodetest.ReadPort(st)
		portHelperWantCode(t, err, codes.Unavailable)
	})
}

// A caller that stops reading stalls the target (bounded buffering), and the
// stream can still be ended.
func TestCallerNotReading(t *testing.T) {
	const flood = 256 << 20
	stalled := make(chan int, 1)
	broke := make(chan error, 1)
	port := portHelperTarget(t, func(conn *net.TCPConn, _ <-chan struct{}) {
		chunk := make([]byte, 32<<10)
		total, reported := 0, false
		for total < flood {
			conn.SetWriteDeadline(time.Now().Add(500 * time.Millisecond))
			n, err := conn.Write(chunk)
			total += n
			if errors.Is(err, os.ErrDeadlineExceeded) {
				if !reported {
					stalled <- total
					reported = true
				}
				continue
			}
			if err != nil {
				broke <- err
				return
			}
		}
		stalled <- total
	})
	c, returned, end := portHelperEndableStart(t, portHelperDial)
	st := portHelperOpen(t, portHelperContext(t), c, port)
	if n := portHelperReceive(t, stalled, "the target to stall"); n >= flood {
		t.Fatalf("the target wrote all %d bytes to a caller that reads nothing", n)
	}
	end(status.Error(codes.Unavailable, "sandbox stopped"))
	portHelperWantCode(t, portHelperReceive(t, returned, "the handler"), codes.Unavailable)
	portHelperReceive(t, broke, "the target's connection to break")
	_, err := nodetest.ReadPort(st)
	portHelperWantCode(t, err, codes.Unavailable)
}

// portHelperConn fails writes with a chosen error.
type portHelperConn struct {
	*net.TCPConn
	writeErr error
	wrote    chan<- struct{}
}

func (c portHelperConn) Write([]byte) (int, error) {
	c.wrote <- struct{}{}
	return 0, c.writeErr
}

// A write failing with EPIPE (the target closed first) leaves the stream to
// the read side, which still delivers the answer; any other write error ends
// it.
func TestWriteErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want codes.Code
	}{
		{"EPIPE", syscall.EPIPE, codes.OK},
		{"reset", syscall.ECONNRESET, codes.Unavailable},
		{"timed out", syscall.ETIMEDOUT, codes.Unavailable},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			wrote := make(chan struct{}, 1)
			answer := make(chan struct{})
			port := portHelperTarget(t, func(conn *net.TCPConn, done <-chan struct{}) {
				select {
				case <-answer:
					conn.Write([]byte("answer"))
				case <-done:
				}
			})
			c, _ := portHelperStart(t, func(st ServerStream) error {
				return Serve(st, func(ctx context.Context, port uint32) (net.Conn, error) {
					conn, err := portHelperDial(ctx, port)
					if err != nil {
						return nil, err
					}
					return portHelperConn{conn.(*net.TCPConn), tc.err, wrote}, nil
				}, Options{})
			})
			st := portHelperOpen(t, portHelperContext(t), c, port)
			st.Send(dataFrame([]byte("request")))
			portHelperReceive(t, wrote, "the write")
			if tc.want == codes.OK {
				close(answer)
			}
			got, err := nodetest.ReadPort(st)
			portHelperWantCode(t, err, tc.want)
			if tc.want == codes.OK && string(got) != "answer" {
				t.Errorf("got %q", got)
			}
		})
	}
}

func TestConnWithoutHalfClose(t *testing.T) {
	c, _ := portHelperStart(t, func(st ServerStream) error {
		return Serve(st, func(context.Context, uint32) (net.Conn, error) {
			a, b := net.Pipe()
			b.Close()
			return a, nil
		}, Options{})
	})
	_, err := nodetest.OpenPort(portHelperContext(t), c, "bx_test", 80, false)
	portHelperWantCode(t, err, codes.Internal)
}

// Peek shows the open frame to the handler and leaves it for Serve or Forward.
func TestPeek(t *testing.T) {
	port := portHelperTarget(t, portHelperEcho)
	guest, _ := portHelperStart(t, portHelperServe)
	peeked := make(chan *nodev1.PortOpen, 1)
	c, _ := portHelperStart(t, func(st ServerStream) error {
		open, st, err := Peek(st)
		if err != nil {
			return err
		}
		peeked <- open
		if open.GetLocalhost() {
			return Forward(st.Context(), st, portHelperUpstream(guest))
		}
		return Serve(st, portHelperDial, Options{})
	})
	for _, localhost := range []bool{false, true} {
		st, err := nodetest.OpenPort(portHelperContext(t), c, "bx_peek", port, localhost)
		if err != nil {
			t.Fatalf("localhost=%v: %v", localhost, err)
		}
		open := portHelperReceive(t, peeked, "Peek")
		if open.GetSandboxId() != "bx_peek" || open.GetPort() != port || open.GetLocalhost() != localhost {
			t.Errorf("peeked %v", open)
		}
		st.Send(dataFrame([]byte("hi")))
		st.Send(portHelperCloseWrite())
		if got, err := nodetest.ReadPort(st); err != nil || string(got) != "hi" {
			t.Errorf("localhost=%v: echo %q, %v", localhost, got, err)
		}
	}

	st, err := c.OpenPort(portHelperContext(t))
	if err != nil {
		t.Fatal(err)
	}
	st.Send(dataFrame([]byte("early")))
	_, err = nodetest.ReadPort(st)
	portHelperWantCode(t, err, codes.InvalidArgument)
}
