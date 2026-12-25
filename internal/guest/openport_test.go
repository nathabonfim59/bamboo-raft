package guest_test

import (
	"context"
	"errors"
	"io"
	"net"
	"slices"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/guest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

type portHelperStream = grpc.BidiStreamingClient[nodev1.PortFrame, nodev1.PortFrame]

// portHelperOpen opens a stream to a guest port and waits for `opened`.
func portHelperOpen(ctx context.Context, h *harness, port uint32) (portHelperStream, error) {
	st, err := h.c.OpenPort(ctx)
	if err != nil {
		return nil, err
	}
	// A refused stream may already be over; Recv has its status.
	st.Send(&nodev1.PortFrame{Frame: &nodev1.PortFrame_Open{Open: &nodev1.PortOpen{Port: port}}})
	f, err := st.Recv()
	if err != nil {
		return nil, err
	}
	if f.GetOpened() == nil {
		return nil, errors.New("the first frame is not opened")
	}
	return st, nil
}

// portHelperRoundTrip sends msg, half-closes and returns all that came back.
func portHelperRoundTrip(t *testing.T, st portHelperStream, msg string) string {
	t.Helper()
	if err := st.Send(&nodev1.PortFrame{Frame: &nodev1.PortFrame_Data{Data: []byte(msg)}}); err != nil {
		t.Fatal(err)
	}
	if err := st.CloseSend(); err != nil {
		t.Fatal(err)
	}
	var got []byte
	for {
		f, err := st.Recv()
		if errors.Is(err, io.EOF) {
			return string(got)
		}
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, f.GetData()...)
	}
}

// portHelperEcho serves an echo on ln and counts the connections it accepted.
func portHelperEcho(t *testing.T, ln net.Listener) (port uint32, accepted func() int) {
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
				io.Copy(c, c)
			})
		}
	})
	t.Cleanup(func() {
		ln.Close()
		mu.Lock()
		for _, c := range conns {
			c.Close()
		}
		mu.Unlock()
		wg.Wait()
	})
	return uint32(ln.Addr().(*net.TCPAddr).Port), func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(conns)
	}
}

func portHelperContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// portHelperHold binds ip:port with a socket that never listens, without
// SO_REUSEADDR: a connect there is refused, and the kernel gives the port to
// no other listener or outgoing connection until the socket is closed.
func portHelperHold(ip net.IP, port int) (int, error) {
	family, sa := syscall.AF_INET6, syscall.Sockaddr(&syscall.SockaddrInet6{Port: port, Addr: [16]byte(ip.To16())})
	if v4 := ip.To4(); v4 != nil {
		family, sa = syscall.AF_INET, &syscall.SockaddrInet4{Port: port, Addr: [4]byte(v4)}
	}
	fd, err := syscall.Socket(family, syscall.SOCK_STREAM|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		return -1, err
	}
	if err := syscall.Bind(fd, sa); err != nil {
		syscall.Close(fd)
		return -1, err
	}
	return fd, nil
}

// portHelperListen is net.Listen("tcp", address) on a port where the relay
// can reach no other server: each loopback address it dials that the listener
// does not have is held until the test ends. A listener's port is free only on
// its own address, so another test's server can have the same number on the
// other one.
func portHelperListen(t *testing.T, address string) (net.Listener, error) {
	t.Helper()
	loopbacks := []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback}
	for range 20 {
		ln, err := net.Listen("tcp", address)
		if err != nil {
			return nil, err
		}
		a := ln.Addr().(*net.TCPAddr)
		var held []int
		release := func() {
			for _, fd := range held {
				syscall.Close(fd)
			}
		}
		taken := false
		for _, ip := range loopbacks {
			if ip.Equal(a.IP) {
				continue
			}
			fd, err := portHelperHold(ip, a.Port)
			switch {
			case errors.Is(err, syscall.EADDRINUSE):
				taken = true
			case errors.Is(err, syscall.EADDRNOTAVAIL), errors.Is(err, syscall.EAFNOSUPPORT):
				// No such loopback here: nothing listens on it.
			case err != nil:
				release()
				ln.Close()
				t.Fatalf("hold %s port %d: %v", ip, a.Port, err)
			default:
				held = append(held, fd)
			}
		}
		if !taken {
			t.Cleanup(release)
			return ln, nil
		}
		release()
		ln.Close()
	}
	t.Fatalf("no port of %s is free on the other loopback addresses", address)
	return nil, nil
}

// The port of a portHelperListen listener is refused on the other loopback
// address, and nobody else can serve it there.
func TestOpenPortHelperHoldsOtherLoopback(t *testing.T) {
	ln, err := portHelperListen(t, "[::1]:0")
	if err != nil {
		t.Skipf("no loopback listener on [::1]:0: %v", err)
	}
	defer ln.Close()
	v4 := net.JoinHostPort("127.0.0.1", strconv.Itoa(ln.Addr().(*net.TCPAddr).Port))
	if other, err := net.Listen("tcp4", v4); err == nil {
		other.Close()
		t.Errorf("another server could listen on %s", v4)
	}
	if conn, err := net.Dial("tcp4", v4); !errors.Is(err, syscall.ECONNREFUSED) {
		if err == nil {
			conn.Close()
		}
		t.Errorf("dial %s = %v, want connection refused", v4, err)
	}
}

// The relay dials 127.0.0.1 first and ::1 only after a refusal, so the ::1
// case needs 127.0.0.1 to refuse the port (portHelperListen).
func TestOpenPortLoopback(t *testing.T) {
	for _, address := range []string{"127.0.0.1:0", "[::1]:0"} {
		t.Run(address, func(t *testing.T) {
			ln, err := portHelperListen(t, address)
			if err != nil {
				t.Skipf("no loopback listener on %s: %v", address, err)
			}
			port, _ := portHelperEcho(t, ln)
			st, err := portHelperOpen(portHelperContext(t), newHarness(t, nil), port)
			if err != nil {
				t.Fatal(err)
			}
			if got := portHelperRoundTrip(t, st, "ping"); got != "ping" {
				t.Errorf("echo = %q", got)
			}
		})
	}
}

// A service bound only to a non-loopback address of the guest is not
// reachable through the relay.
func TestOpenPortNotOtherAddresses(t *testing.T) {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		t.Skipf("interface addresses: %v", err)
	}
	var ln net.Listener
	for _, a := range addrs {
		ipn, ok := a.(*net.IPNet)
		if !ok || ipn.IP.To4() == nil || ipn.IP.IsLoopback() {
			continue
		}
		// Both loopbacks must refuse the port, whoever else is on this host.
		if ln, err = portHelperListen(t, net.JoinHostPort(ipn.IP.String(), "0")); err == nil {
			break
		}
	}
	if ln == nil {
		t.Skip("the host has no non-loopback IPv4 address to listen on")
	}
	port, accepted := portHelperEcho(t, ln)
	_, err = portHelperOpen(portHelperContext(t), newHarness(t, nil), port)
	wantCode(t, err, codes.Unavailable)
	if n := accepted(); n != 0 {
		t.Errorf("the non-loopback listener accepted %d connections", n)
	}
}

// The dialer is asked for 127.0.0.1 and, only after a refusal, for ::1;
// never for anything else.
func TestOpenPortDialAddresses(t *testing.T) {
	v4, v6 := "127.0.0.1:8080", "[::1]:8080"
	tests := []struct {
		name string
		v4   error
		want []string
	}{
		{"refused tries ::1", &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}, []string{v4, v6}},
		{"unreachable does not", &net.OpError{Op: "dial", Err: syscall.ENETUNREACH}, []string{v4}},
		{"reset does not", &net.OpError{Op: "dial", Err: syscall.ECONNRESET}, []string{v4}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, nil)
			var mu sync.Mutex
			var dialed []string
			guest.SetPortDialer(h.svc, func(_ context.Context, network, address string) (net.Conn, error) {
				mu.Lock()
				defer mu.Unlock()
				dialed = append(dialed, address)
				if address == v4 {
					return nil, tc.v4
				}
				return nil, &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}
			})
			_, err := portHelperOpen(portHelperContext(t), h, 8080)
			wantCode(t, err, codes.Unavailable)
			mu.Lock()
			defer mu.Unlock()
			if !slices.Equal(dialed, tc.want) {
				t.Errorf("dialed %q, want %q", dialed, tc.want)
			}
		})
	}
}

func TestOpenPortLimit(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port, _ := portHelperEcho(t, ln)
	h := newHarness(t, nil)
	guest.SetPortLimit(h.svc, 2)
	ctx := portHelperContext(t)

	first, cancel := context.WithCancel(ctx)
	defer cancel()
	if _, err := portHelperOpen(first, h, port); err != nil {
		t.Fatal(err)
	}
	second, err := portHelperOpen(ctx, h, port)
	if err != nil {
		t.Fatal(err)
	}
	_, err = portHelperOpen(ctx, h, port)
	wantCode(t, err, codes.ResourceExhausted)

	// A stream that ends frees its slot, whether it finished or was
	// canceled; refused and failed ones never keep one.
	portHelperRoundTrip(t, second, "done")
	cancel()
	for _, p := range []uint32{0, port, port} {
		deadline := time.Now().Add(10 * time.Second)
		for {
			st, err := portHelperOpen(ctx, h, p)
			if status.Code(err) == codes.ResourceExhausted && time.Now().Before(deadline) {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			if p == 0 {
				wantCode(t, err, codes.InvalidArgument)
			} else if err != nil {
				t.Fatalf("after the streams ended: %v", err)
			} else {
				defer st.CloseSend()
			}
			break
		}
	}
}

// The agent's own bound is 1024.
func TestOpenPortDefaultLimit(t *testing.T) {
	if got := guest.PortLimit(newHarness(t, nil).svc); got != 1024 {
		t.Errorf("port stream limit %d, want 1024", got)
	}
}
