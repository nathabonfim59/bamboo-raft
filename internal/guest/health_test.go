package guest_test

import (
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
)

// healthTestPort is the health_port Ping reports.
func healthTestPort(t *testing.T, h *harness) uint32 {
	t.Helper()
	resp, err := h.c.Ping(t.Context(), &guestv1.PingRequest{})
	if err != nil {
		t.Fatalf("Ping: %v", err)
	}
	return resp.GetHealthPort()
}

// healthTestRead reads everything a health connection sends until it closes.
func healthTestRead(t *testing.T, conn net.Conn) string {
	t.Helper()
	// A pipe the listener already closed refuses a deadline; reading it then
	// returns at once.
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil && !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	got, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("read health answer: %v", err)
	}
	return string(got)
}

func TestHealthPingNoListener(t *testing.T) {
	h := newHarness(t, nil)
	if port := healthTestPort(t, h); port != 0 {
		t.Fatalf("health_port = %d without a listener, want 0", port)
	}
}

func TestHealthListenerAnswersAndPingReportsPort(t *testing.T) {
	h := newHarness(t, nil)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	stop := h.svc.StartHealth(ln)
	t.Cleanup(stop)
	want := uint32(ln.Addr().(*net.TCPAddr).Port)
	if port := healthTestPort(t, h); port != want {
		t.Fatalf("health_port = %d, want the listener's %d", port, want)
	}
	// More connections one after another than may be open at once: each one
	// frees its slot.
	for i := range 40 {
		conn, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatalf("dial %d: %v", i, err)
		}
		got := healthTestRead(t, conn)
		conn.Close()
		if got != "ok\n" {
			t.Fatalf("connection %d read %q, want %q", i, got, "ok\n")
		}
	}

	stop()
	stop() // a second call is a no-op
	if port := healthTestPort(t, h); port != 0 {
		t.Fatalf("health_port = %d after stop, want 0", port)
	}
	if conn, err := net.Dial("tcp", ln.Addr().String()); err == nil {
		conn.Close()
		t.Fatal("the health port still accepts after stop")
	}
}

// healthTestListener hands out the server ends of in-memory pipes, whose
// writes block until the client reads, so a test can keep the listener's
// handlers busy.
type healthTestListener struct {
	conns  chan net.Conn
	closed chan struct{}
	close  sync.Once
}

func (l *healthTestListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *healthTestListener) Close() error {
	l.close.Do(func() { close(l.closed) })
	return nil
}

func (l *healthTestListener) Addr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 4242}
}

// connect hands one connection to the accept loop and returns the client end.
// It returns only once the loop took it.
func (l *healthTestListener) connect(t *testing.T) net.Conn {
	t.Helper()
	server, client := net.Pipe()
	t.Cleanup(func() { client.Close() })
	select {
	case l.conns <- server:
	case <-time.After(5 * time.Second):
		t.Fatal("the health listener stopped accepting")
	}
	return client
}

func TestHealthListenerBounded(t *testing.T) {
	h := newHarness(t, nil)
	ln := &healthTestListener{conns: make(chan net.Conn), closed: make(chan struct{})}
	t.Cleanup(h.svc.StartHealth(ln))

	// 16 clients that do not read yet hold every slot.
	var held []net.Conn
	for range 16 {
		held = append(held, ln.connect(t))
	}
	// The next one is closed without an answer, well within the write
	// deadline that would free a slot.
	if got := healthTestRead(t, ln.connect(t)); got != "" {
		t.Fatalf("17th connection read %q, want it closed without an answer", got)
	}
	for i, c := range held {
		// A held connection may have hit its 1 s write deadline on a slow
		// machine; the first one read is the one that proves it was served.
		got := healthTestRead(t, c)
		if i == 0 && got != "ok\n" {
			t.Fatalf("held connection read %q, want %q", got, "ok\n")
		}
	}
}

func TestHealthListenerDropsStalledPeer(t *testing.T) {
	h := newHarness(t, nil)
	ln := &healthTestListener{conns: make(chan net.Conn), closed: make(chan struct{})}
	t.Cleanup(h.svc.StartHealth(ln))

	stalled := ln.connect(t)
	time.Sleep(1500 * time.Millisecond) // past the 1 s write deadline
	if got := healthTestRead(t, stalled); got != "" {
		t.Fatalf("a peer that stalled past the write deadline read %q, want nothing", got)
	}
}
