package portconn_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/edge/portconn"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// portconnEachStack runs f once per stack (direct, nodelink, gateway).
func portconnEachStack(t *testing.T, f func(t *testing.T, st portconnStack)) {
	for _, st := range portconnStacks {
		t.Run(st.name, func(t *testing.T) { f(t, st) })
	}
}

func TestEcho(t *testing.T) {
	portconnEachStack(t, func(t *testing.T, st portconnStack) {
		e := portconnStart(t, st, 0, nil)
		e.serve(t, 8080, false, portconnEcho)
		e.serve(t, 8081, true, portconnEcho)
		for _, tc := range []struct {
			port      uint32
			localhost bool
		}{{8080, false}, {8081, true}, {8080, true}} {
			c := e.dial(t, tc.port, tc.localhost)
			for i := range 3 {
				msg := fmt.Appendf(nil, "hello %d over %d", i, tc.port)
				if _, err := c.Write(msg); err != nil {
					t.Fatalf("Write: %v", err)
				}
				got := make([]byte, len(msg))
				if _, err := io.ReadFull(c, got); err != nil {
					t.Fatalf("Read: %v", err)
				}
				if !bytes.Equal(got, msg) {
					t.Fatalf("echo = %q, want %q", got, msg)
				}
			}
			if err := c.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
			if err := c.Close(); err != nil {
				t.Errorf("second Close: %v", err)
			}
		}
	})
}

func TestAddr(t *testing.T) {
	e := portconnStart(t, portconnStacks[0], 0, nil)
	e.serve(t, 3000, false, portconnEcho)
	c := e.dial(t, 3000, false)
	want := e.vm + ":3000"
	for _, a := range []net.Addr{c.RemoteAddr(), c.LocalAddr()} {
		if a.Network() != "bbraft-port" || a.String() != want {
			t.Errorf("addr = %s %q, want bbraft-port %q", a.Network(), a.String(), want)
		}
	}
	if _, ok := c.(interface{ CloseWrite() error }); !ok {
		t.Error("the conn does not implement CloseWrite")
	}
}

func TestHalfClose(t *testing.T) {
	portconnEachStack(t, func(t *testing.T, st portconnStack) {
		e := portconnStart(t, st, 0, nil)
		e.serve(t, 8080, false, portconnEcho)
		c := e.dial(t, 8080, false)
		payload := bytes.Repeat([]byte("half-close "), 10000) // > one frame
		if _, err := c.Write(payload); err != nil {
			t.Fatalf("Write: %v", err)
		}
		cw := c.(interface{ CloseWrite() error })
		if err := cw.CloseWrite(); err != nil {
			t.Fatalf("CloseWrite: %v", err)
		}
		if err := cw.CloseWrite(); err != nil {
			t.Errorf("second CloseWrite: %v", err)
		}
		if _, err := c.Write([]byte("late")); err == nil {
			t.Error("Write after CloseWrite succeeded")
		}
		got, err := io.ReadAll(c) // the echo ends at our EOF: Read sees io.EOF
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("echoed %d bytes, want %d", len(got), len(payload))
		}
		if n, err := c.Read(make([]byte, 1)); n != 0 || err != io.EOF {
			t.Errorf("Read after EOF = %d, %v; want 0, io.EOF", n, err)
		}
	})
}

// TestLarge sends 64 MiB of random data through an echo that hashes what
// it receives: the target's hash and the hash of what comes back both
// match the source.
func TestLarge(t *testing.T) {
	size := 64 << 20
	if testing.Short() {
		size = 8 << 20
	}
	src := make([]byte, size)
	rand.Read(src)
	want := sha256.Sum256(src)
	portconnEachStack(t, func(t *testing.T, st portconnStack) {
		e := portconnStart(t, st, 0, nil)
		received := make(chan [sha256.Size]byte, 1)
		e.serve(t, 9000, false, func(c net.Conn) {
			h := sha256.New()
			io.Copy(c, io.TeeReader(c, h))
			received <- [sha256.Size]byte(h.Sum(nil))
		})
		c := e.dial(t, 9000, false)
		werr := make(chan error, 1)
		go func() {
			_, err := c.Write(src)
			if err == nil {
				err = c.(interface{ CloseWrite() error }).CloseWrite()
			}
			werr <- err
		}()
		h := sha256.New()
		n, err := io.Copy(h, c)
		if err != nil {
			t.Fatalf("read back after %d bytes: %v", n, err)
		}
		if err := <-werr; err != nil {
			t.Fatalf("Write: %v", err)
		}
		if n != int64(size) || [sha256.Size]byte(h.Sum(nil)) != want {
			t.Errorf("read back %d bytes with a different sha256", n)
		}
		if got := <-received; got != want {
			t.Error("the target received data with a different sha256")
		}
	})
}

func TestConcurrent(t *testing.T) {
	const conns = 64
	portconnEachStack(t, func(t *testing.T, st portconnStack) {
		e := portconnStart(t, st, 0, nil)
		e.serve(t, 8080, false, portconnEcho)
		var wg sync.WaitGroup
		for i := range conns {
			wg.Go(func() {
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				c, err := e.dialer.DialPort(ctx, e.nodeID, e.vm, 8080, false)
				if err != nil {
					t.Errorf("conn %d: DialPort: %v", i, err)
					return
				}
				defer c.Close()
				payload := bytes.Repeat(fmt.Appendf(nil, "conn %02d|", i), 32<<10)
				go func() {
					if _, err := c.Write(payload); err == nil {
						c.(interface{ CloseWrite() error }).CloseWrite()
					}
				}()
				got, err := io.ReadAll(c)
				if err != nil {
					t.Errorf("conn %d: ReadAll: %v", i, err)
					return
				}
				if !bytes.Equal(got, payload) {
					t.Errorf("conn %d: echoed %d bytes, not what it sent (%d)", i, len(got), len(payload))
				}
			})
		}
		wg.Wait()
	})
}

// TestStopVMEndsRead: StopVM ends the stream with UNAVAILABLE; a blocked
// Read returns an error wrapping ErrUpstreamRefused, and so do later ones.
func TestStopVMEndsRead(t *testing.T) {
	portconnEachStack(t, func(t *testing.T, st portconnStack) {
		e := portconnStart(t, st, 0, nil)
		e.serve(t, 8080, false, portconnHold)
		c := e.dial(t, 8080, false)
		rerr := make(chan error, 1)
		go func() {
			_, err := c.Read(make([]byte, 16))
			rerr <- err
		}()
		time.Sleep(50 * time.Millisecond) // let Read block
		if _, err := e.fake.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: e.vm}); err != nil {
			t.Fatalf("StopVM: %v", err)
		}
		select {
		case err := <-rerr:
			if !errors.Is(err, portconn.ErrUpstreamRefused) {
				t.Fatalf("Read after StopVM = %v, want ErrUpstreamRefused", err)
			}
			if strings.Contains(err.Error(), e.vm+" stopped") {
				t.Errorf("error %q carries the node's message", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("Read still blocked after StopVM")
		}
		if _, err := c.Read(make([]byte, 1)); !errors.Is(err, portconn.ErrUpstreamRefused) {
			t.Errorf("second Read = %v, want ErrUpstreamRefused", err)
		}
		if _, err := c.Write([]byte("x")); !errors.Is(err, portconn.ErrUpstreamRefused) {
			t.Errorf("Write after the end = %v, want ErrUpstreamRefused", err)
		}
	})
}

// TestOpenErrors: real node errors before `opened` map to the sentinels,
// without the node's message or the sandbox id in the text.
func TestOpenErrors(t *testing.T) {
	portconnEachStack(t, func(t *testing.T, st portconnStack) {
		e := portconnStart(t, st, 3, nil)
		e.serve(t, 8080, false, portconnHold)
		e.serve(t, 8081, true, portconnHold)
		stopped := portconnBoot(t, e.fake)
		if _, err := e.fake.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: stopped}); err != nil {
			t.Fatal(err)
		}
		dial := func(id string, port uint32, localhost bool) error {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			c, err := e.dialer.DialPort(ctx, e.nodeID, id, port, localhost)
			if err == nil {
				c.Close()
			}
			return err
		}
		for _, tc := range []struct {
			name      string
			id        string
			port      uint32
			localhost bool
			want      error
		}{
			{"unknown sandbox", "bx_unknown1", 8080, false, portconn.ErrSandboxNotRunning},
			{"stopped sandbox", stopped, 8080, false, portconn.ErrSandboxNotRunning},
			{"nothing listening", e.vm, 1, false, portconn.ErrUpstreamRefused},
			{"loopback-only service", e.vm, 8081, false, portconn.ErrUpstreamRefused},
		} {
			err := dial(tc.id, tc.port, tc.localhost)
			if !errors.Is(err, tc.want) {
				t.Errorf("%s: DialPort = %v, want %v", tc.name, err, tc.want)
				continue
			}
			if strings.Contains(err.Error(), tc.id) || strings.Contains(err.Error(), "refused:") {
				t.Errorf("%s: error %q carries request data or the node's message", tc.name, err)
			}
		}

		// The VM allows three streams.
		for range 3 {
			e.dial(t, 8080, false)
		}
		err := dial(e.vm, 8080, false)
		if !errors.Is(err, portconn.ErrTooManyStreams) {
			t.Errorf("DialPort over the stream limit = %v, want ErrTooManyStreams", err)
		}
		if err := dial(e.vm, 0, false); err == nil {
			t.Error("DialPort to port 0 succeeded")
		}
		if err := dial(e.vm, 70000, false); err == nil {
			t.Error("DialPort to port 70000 succeeded")
		}
	})
}

// portconnStub is a node whose OpenPort is replaced; the rest is the fake.
type portconnStub struct {
	*nodefake.Node
	open func(stream grpc.BidiStreamingServer[nodev1.PortFrame, nodev1.PortFrame]) error
}

func (s *portconnStub) OpenPort(stream grpc.BidiStreamingServer[nodev1.PortFrame, nodev1.PortFrame]) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	return s.open(stream)
}

func portconnStubbed(open func(grpc.BidiStreamingServer[nodev1.PortFrame, nodev1.PortFrame]) error) func(*nodefake.Node) nodev1.NodeServer {
	return func(f *nodefake.Node) nodev1.NodeServer { return &portconnStub{Node: f, open: open} }
}

var (
	portconnOpened = &nodev1.PortFrame{Frame: &nodev1.PortFrame_Opened{Opened: &nodev1.PortOpened{}}}
	portconnData   = &nodev1.PortFrame{Frame: &nodev1.PortFrame_Data{Data: []byte("early")}}
)

// TestOpenStatusMapping: every status a node may end the handshake with
// maps to its sentinel through every stack, and the text names the code
// but never the node's message.
func TestOpenStatusMapping(t *testing.T) {
	const secret = "node-message-with-request-data"
	cases := []struct {
		code codes.Code
		want error
	}{
		{codes.NotFound, portconn.ErrSandboxNotRunning},
		{codes.FailedPrecondition, portconn.ErrSandboxNotRunning},
		{codes.Unavailable, portconn.ErrUpstreamRefused},
		{codes.DeadlineExceeded, portconn.ErrUpstreamTimeout},
		{codes.ResourceExhausted, portconn.ErrTooManyStreams},
		{codes.InvalidArgument, portconn.ErrUpstreamRefused},
		{codes.Internal, portconn.ErrUpstreamRefused},
		{codes.Unimplemented, portconn.ErrUpstreamRefused},
		{codes.Unknown, portconn.ErrUpstreamRefused},
	}
	portconnEachStack(t, func(t *testing.T, st portconnStack) {
		var code atomic.Uint32
		e := portconnStart(t, st, 0, portconnStubbed(func(grpc.BidiStreamingServer[nodev1.PortFrame, nodev1.PortFrame]) error {
			return status.Error(codes.Code(code.Load()), secret)
		}))
		for _, tc := range cases {
			code.Store(uint32(tc.code))
			_, err := e.dialer.DialPort(t.Context(), e.nodeID, e.vm, 80, false)
			if !errors.Is(err, tc.want) {
				t.Errorf("%s: DialPort = %v, want %v", tc.code, err, tc.want)
				continue
			}
			if !strings.Contains(err.Error(), tc.code.String()) || strings.Contains(err.Error(), secret) {
				t.Errorf("%s: error text %q", tc.code, err)
			}
		}
	})
}

// TestOpenProtocol: a node that breaks the frame order fails the dial
// with ErrUpstreamRefused, or the stream after it.
func TestOpenProtocol(t *testing.T) {
	type stream = grpc.BidiStreamingServer[nodev1.PortFrame, nodev1.PortFrame]
	for _, tc := range []struct {
		name string
		open func(stream) error
	}{
		{"data before opened", func(s stream) error { return s.Send(portconnData) }},
		{"OK before opened", func(stream) error { return nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := portconnStart(t, portconnStacks[0], 0, portconnStubbed(tc.open))
			_, err := e.dialer.DialPort(t.Context(), e.nodeID, e.vm, 80, false)
			if !errors.Is(err, portconn.ErrUpstreamRefused) {
				t.Errorf("DialPort = %v, want ErrUpstreamRefused", err)
			}
		})
	}
	t.Run("opened twice", func(t *testing.T) {
		e := portconnStart(t, portconnStacks[0], 0, portconnStubbed(func(s stream) error {
			s.Send(portconnOpened)
			s.Send(portconnOpened)
			<-s.Context().Done()
			return nil
		}))
		c := e.dial(t, 80, false)
		if _, err := c.Read(make([]byte, 8)); !errors.Is(err, portconn.ErrUpstreamRefused) {
			t.Errorf("Read = %v, want ErrUpstreamRefused", err)
		}
	})
	t.Run("oversized frame", func(t *testing.T) {
		e := portconnStart(t, portconnStacks[0], 0, portconnStubbed(func(s stream) error {
			s.Send(portconnOpened)
			s.Send(&nodev1.PortFrame{Frame: &nodev1.PortFrame_Data{Data: make([]byte, portconn.MaxFrame+1)}})
			<-s.Context().Done()
			return nil
		}))
		c := e.dial(t, 80, false)
		if _, err := c.Read(make([]byte, 8)); !errors.Is(err, portconn.ErrUpstreamRefused) {
			t.Errorf("Read = %v, want ErrUpstreamRefused", err)
		}
	})
}

// TestOpenTimeout: a node that never answers `opened` fails the dial with
// ErrUpstreamTimeout once OpenTimeout or the dial context's deadline
// passes; a canceled dial context fails with its own error. The stream
// ends on the node too.
func TestOpenTimeout(t *testing.T) {
	portconnEachStack(t, func(t *testing.T, st portconnStack) {
		ended := make(chan struct{}, 8)
		e := portconnStart(t, st, 0, portconnStubbed(func(s grpc.BidiStreamingServer[nodev1.PortFrame, nodev1.PortFrame]) error {
			<-s.Context().Done()
			ended <- struct{}{}
			return s.Context().Err()
		}))
		waitEnded := func() {
			t.Helper()
			select {
			case <-ended:
			case <-time.After(10 * time.Second):
				t.Error("the node's stream did not end after the dial failed")
			}
		}

		short, err := portconn.New(portconn.Options{Clients: e.clients, OpenTimeout: 100 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		defer short.Close()
		start := time.Now()
		_, err = short.DialPort(t.Context(), e.nodeID, e.vm, 80, false)
		if !errors.Is(err, portconn.ErrUpstreamTimeout) || time.Since(start) > 5*time.Second {
			t.Errorf("DialPort past OpenTimeout = %v after %v, want ErrUpstreamTimeout", err, time.Since(start))
		}
		waitEnded()

		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		_, err = e.dialer.DialPort(ctx, e.nodeID, e.vm, 80, false)
		cancel()
		if !errors.Is(err, portconn.ErrUpstreamTimeout) {
			t.Errorf("DialPort past the context deadline = %v, want ErrUpstreamTimeout", err)
		}
		waitEnded()

		ctx, cancel = context.WithCancel(t.Context())
		time.AfterFunc(100*time.Millisecond, cancel)
		_, err = e.dialer.DialPort(ctx, e.nodeID, e.vm, 80, false)
		if !errors.Is(err, context.Canceled) || errors.Is(err, portconn.ErrUpstreamTimeout) {
			t.Errorf("DialPort with a canceled context = %v, want context.Canceled", err)
		}
		waitEnded()
	})
}

// TestConnOutlivesDialContext: the dial context ends the handshake only.
func TestConnOutlivesDialContext(t *testing.T) {
	e := portconnStart(t, portconnStacks[2], 0, nil)
	e.serve(t, 8080, false, portconnEcho)
	ctx, cancel := context.WithCancel(t.Context())
	c, err := e.dialer.DialPort(ctx, e.nodeID, e.vm, 8080, false)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	cancel()
	time.Sleep(50 * time.Millisecond)
	if _, err := c.Write([]byte("still here")); err != nil {
		t.Fatalf("Write after the dial context ended: %v", err)
	}
	got := make([]byte, 10)
	if _, err := io.ReadFull(c, got); err != nil || string(got) != "still here" {
		t.Fatalf("Read after the dial context ended = %q, %v", got, err)
	}
}

// portconnIsTimeout reports whether err is a deadline error the way net
// reports one.
func portconnIsTimeout(err error) bool {
	ne, ok := err.(net.Error)
	return ok && ne.Timeout() && errors.Is(err, os.ErrDeadlineExceeded)
}

func TestReadDeadline(t *testing.T) {
	e := portconnStart(t, portconnStacks[2], 0, nil)
	e.serve(t, 8080, false, portconnEcho)
	c := e.dial(t, 8080, false)

	// A deadline in the future cuts a blocked Read.
	c.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	start := time.Now()
	_, err := c.Read(make([]byte, 8))
	if !portconnIsTimeout(err) {
		t.Fatalf("Read past the deadline = %v, want a timeout", err)
	}
	if d := time.Since(start); d < 80*time.Millisecond || d > 5*time.Second {
		t.Errorf("Read timed out after %v, want about 100ms", d)
	}

	// A deadline in the past fails at once, even with data waiting.
	c.Write([]byte("ping"))
	time.Sleep(50 * time.Millisecond)
	c.SetReadDeadline(time.Now().Add(-time.Second))
	if _, err := c.Read(make([]byte, 8)); !portconnIsTimeout(err) {
		t.Fatalf("Read with a past deadline = %v, want a timeout", err)
	}

	// Moving it into the future re-arms: the data is still there.
	c.SetReadDeadline(time.Now().Add(time.Hour))
	got := make([]byte, 4)
	if _, err := io.ReadFull(c, got); err != nil || string(got) != "ping" {
		t.Fatalf("Read after moving the deadline = %q, %v", got, err)
	}

	// Extending the deadline of a blocked Read keeps it waiting.
	c.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	rerr := make(chan error, 1)
	go func() {
		_, err := io.ReadFull(c, got)
		rerr <- err
	}()
	time.Sleep(20 * time.Millisecond)
	c.SetReadDeadline(time.Now().Add(time.Hour))
	time.Sleep(200 * time.Millisecond)
	select {
	case err := <-rerr:
		t.Fatalf("Read returned %v though its deadline moved an hour away", err)
	default:
	}
	c.Write([]byte("pong"))
	if err := <-rerr; err != nil || string(got) != "pong" {
		t.Fatalf("Read after extending = %q, %v", got, err)
	}

	// SetDeadline sets the read side too.
	c.SetDeadline(time.Now().Add(-time.Second))
	if _, err := c.Read(got); !portconnIsTimeout(err) {
		t.Errorf("Read after SetDeadline in the past = %v, want a timeout", err)
	}

	// Clearing re-arms too.
	c.SetDeadline(time.Time{})
	c.Write([]byte("last"))
	if _, err := io.ReadFull(c, got); err != nil || string(got) != "last" {
		t.Errorf("Read after clearing the deadline = %q, %v", got, err)
	}
}

func TestWriteDeadline(t *testing.T) {
	e := portconnStart(t, portconnStacks[2], 0, nil)
	e.serve(t, 8080, false, portconnEcho)
	e.serve(t, 8081, false, e.stall())

	// A deadline that passed before Write fails that Write alone.
	c := e.dial(t, 8080, false)
	c.SetWriteDeadline(time.Now().Add(-time.Second))
	if n, err := c.Write([]byte("x")); n != 0 || !portconnIsTimeout(err) {
		t.Fatalf("Write with a past deadline = %d, %v; want 0 and a timeout", n, err)
	}
	c.SetWriteDeadline(time.Time{})
	if _, err := c.Write([]byte("ok")); err != nil {
		t.Fatalf("Write after clearing the deadline: %v", err)
	}
	got := make([]byte, 2)
	if _, err := io.ReadFull(c, got); err != nil || string(got) != "ok" {
		t.Fatalf("echo after clearing = %q, %v", got, err)
	}

	// A deadline that passes while Write is blocked (the target reads
	// nothing) times it out and resets the stream.
	s := e.dial(t, 8081, false)
	s.SetWriteDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 4<<20)
	total := 0
	var err error
	for total < 1<<30 {
		var n int
		n, err = s.Write(buf)
		total += n
		if err != nil {
			break
		}
	}
	if !portconnIsTimeout(err) {
		t.Fatalf("Write toward a stalled target = %v after %d bytes, want a timeout", err, total)
	}
	if _, err := s.Write([]byte("x")); err == nil || portconnIsTimeout(err) {
		t.Errorf("Write after the reset = %v, want a non-timeout error", err)
	}
	if _, err := s.Read(make([]byte, 1)); err == nil || err == io.EOF {
		t.Errorf("Read after the reset = %v, want an error", err)
	}
}

// TestCloseUnblocks: Close ends a blocked Read and a blocked Write with
// net.ErrClosed.
func TestCloseUnblocks(t *testing.T) {
	portconnEachStack(t, func(t *testing.T, st portconnStack) {
		e := portconnStart(t, st, 0, nil)
		e.serve(t, 8080, false, e.stall())
		c := e.dial(t, 8080, false)
		rerr := make(chan error, 1)
		go func() {
			_, err := c.Read(make([]byte, 8))
			rerr <- err
		}()
		werr := make(chan error, 1)
		go func() {
			buf := make([]byte, 4<<20)
			for {
				if _, err := c.Write(buf); err != nil {
					werr <- err
					return
				}
			}
		}()
		time.Sleep(300 * time.Millisecond) // Read blocks; Write fills the windows
		c.Close()
		for name, ch := range map[string]chan error{"Read": rerr, "Write": werr} {
			select {
			case err := <-ch:
				if !errors.Is(err, net.ErrClosed) {
					t.Errorf("%s after Close = %v, want net.ErrClosed", name, err)
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("%s still blocked after Close", name)
			}
		}
		if err := c.SetDeadline(time.Now()); !errors.Is(err, net.ErrClosed) {
			t.Errorf("SetDeadline after Close = %v, want net.ErrClosed", err)
		}
	})
}

// TestWriteAfterUpstreamClosed: a target that closes at once gives io.EOF
// on Read, and Write fails afterwards.
func TestWriteAfterUpstreamClosed(t *testing.T) {
	e := portconnStart(t, portconnStacks[2], 0, nil)
	e.serve(t, 8080, false, func(c net.Conn) { c.Write([]byte("bye")) })
	c := e.dial(t, 8080, false)
	got, err := io.ReadAll(c)
	if err != nil || string(got) != "bye" {
		t.Fatalf("ReadAll = %q, %v", got, err)
	}
	if _, err := c.Write([]byte("x")); err == nil {
		t.Error("Write after the target closed succeeded")
	}
}

// TestNoGoroutineLeak: after Close (or the end of the stream), nothing of
// a connection keeps running.
func TestNoGoroutineLeak(t *testing.T) {
	e := portconnStart(t, portconnStacks[2], 0, nil)
	e.serve(t, 8080, false, portconnEcho)
	roundTrip := func(closeWrite bool) {
		c := e.dial(t, 8080, false)
		c.Write([]byte("x"))
		io.ReadFull(c, make([]byte, 1))
		if closeWrite {
			c.(interface{ CloseWrite() error }).CloseWrite()
			io.ReadAll(c)
		}
		c.Close()
	}
	roundTrip(false) // warm up the client connection
	base := portconnSettle(0)
	for i := range 50 {
		roundTrip(i%2 == 0)
	}
	if n := portconnSettle(base); n > base {
		buf := make([]byte, 1<<20)
		t.Errorf("%d goroutines after 50 closed conns, %d before\n%s", n, base, buf[:runtime.Stack(buf, true)])
	}
}

// portconnSettle waits up to 5 s for the goroutine count to drop to want
// (0: until it stops moving) and returns it.
func portconnSettle(want int) int {
	n := runtime.NumGoroutine()
	for range 100 {
		time.Sleep(50 * time.Millisecond)
		m := runtime.NumGoroutine()
		if (want > 0 && m <= want) || (want == 0 && m == n) {
			return m
		}
		n = m
	}
	return n
}

// portconnCountingClient counts Close calls.
type portconnCountingClient struct {
	portconn.OpenPortClient
	closed *atomic.Int32
}

func (c portconnCountingClient) Close() error { c.closed.Add(1); return nil }

// TestDialerClients: the first concurrent dials to a node make exactly
// one client, a failed Clients call is not kept, and Close closes the
// kept clients and refuses later dials.
func TestDialerClients(t *testing.T) {
	e := portconnStart(t, portconnStacks[2], 0, nil)
	e.serve(t, 8080, false, portconnEcho)
	var calls, closed atomic.Int32
	fail := atomic.Bool{}
	fail.Store(true)
	d, err := portconn.New(portconn.Options{Clients: func(id string) (portconn.OpenPortClient, error) {
		calls.Add(1)
		if fail.Load() {
			return nil, errors.New("gateway down")
		}
		time.Sleep(20 * time.Millisecond) // widen the race between first dials
		c, err := e.clients(id)
		if err != nil {
			return nil, err
		}
		return portconnCountingClient{OpenPortClient: c, closed: &closed}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.DialPort(t.Context(), e.nodeID, e.vm, 8080, false); err == nil {
		t.Fatal("DialPort with a failing Clients succeeded")
	}
	fail.Store(false)
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			c, err := d.DialPort(t.Context(), e.nodeID, e.vm, 8080, false)
			if err != nil {
				t.Errorf("DialPort: %v", err)
				return
			}
			c.Close()
		})
	}
	wg.Wait()
	if n := calls.Load(); n != 2 {
		t.Errorf("Clients called %d times, want 2 (one failure, then one client)", n)
	}
	if err := d.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Errorf("second Close: %v", err)
	}
	if n := closed.Load(); n != 1 {
		t.Errorf("kept client closed %d times, want 1", n)
	}
	if _, err := d.DialPort(t.Context(), e.nodeID, e.vm, 8080, false); err == nil {
		t.Error("DialPort after Close succeeded")
	}
}

func TestNewValidation(t *testing.T) {
	if _, err := portconn.New(portconn.Options{}); err == nil {
		t.Error("New without Clients succeeded")
	}
	clients := func(string) (portconn.OpenPortClient, error) { return nil, nil }
	if _, err := portconn.New(portconn.Options{Clients: clients, OpenTimeout: -time.Second}); err == nil {
		t.Error("New with a negative OpenTimeout succeeded")
	}
	d, err := portconn.New(portconn.Options{Clients: clients})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.DialPort(t.Context(), "n", "bx_x", 80, false); err == nil {
		t.Error("DialPort with a nil client succeeded")
	}
}
