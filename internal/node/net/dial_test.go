package nodenet

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"syscall"
	"testing"
	"time"
)

const netTestPortMark = 0x6262

// netTestLoopbackAlloc registers an allocation whose guest address is the
// loopback, so an unprivileged test can complete a DialGuest dial against a
// real listener. The manager's map is seeded directly: Setup is covered by
// the manager tests and needs host fakes.
func netTestLoopbackAlloc(m *Manager, cfg Config, sandboxID string) {
	a := netTestAllocation(cfg, sandboxID, netip.MustParseAddr("127.0.0.1"), 0)
	m.allocs[sandboxID] = a
}

// netTestReplyListener accepts every connection, reads one byte and answers
// "y", like the probe listeners in netns_test.go.
func netTestReplyListener(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return // listener closed by the test cleanup
			}
			go func() {
				defer conn.Close()
				buf := make([]byte, 8)
				_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
				_, _ = conn.Read(buf)
				_, _ = conn.Write([]byte("y"))
			}()
		}
	}()
	return ln
}

// netTestDialGuestRoundTrip writes one byte and reads the listener's reply.
func netTestDialGuestRoundTrip(t *testing.T, conn net.Conn) string {
	t.Helper()
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("SetDeadline: %v", err)
	}
	if _, err := conn.Write([]byte("x")); err != nil {
		t.Fatalf("write: %v", err)
	}
	buf := make([]byte, 8)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return string(buf[:n])
}

func TestDialGuestUnknownSandbox(t *testing.T) {
	cfg := netTestConfig(t)
	cfg.PortMark = netTestPortMark
	m, _, _ := netTestManager(t, cfg)
	if _, err := m.DialGuest(t.Context(), "bx_abcdefgh", 8080); !errors.Is(err, ErrNoAllocation) {
		t.Fatalf("DialGuest on an unknown sandbox = %v, want ErrNoAllocation", err)
	}
}

func TestDialGuestNoPortMark(t *testing.T) {
	cfg := netTestConfig(t) // PortMark stays zero
	m, _, _ := netTestManager(t, cfg)
	netTestLoopbackAlloc(m, cfg, "bx_abcdefgh")
	if _, err := m.DialGuest(t.Context(), "bx_abcdefgh", 8080); !errors.Is(err, ErrNoPortMark) {
		t.Fatalf("DialGuest without a port mark = %v, want ErrNoPortMark", err)
	}
	// The allocation check comes first: an unknown sandbox reports
	// ErrNoAllocation even when the mark is disabled.
	if _, err := m.DialGuest(t.Context(), "bx_98765432", 8080); !errors.Is(err, ErrNoAllocation) {
		t.Fatalf("DialGuest on an unknown sandbox without a mark = %v, want ErrNoAllocation", err)
	}
}

func TestDialGuestBadPort(t *testing.T) {
	cfg := netTestConfig(t)
	cfg.PortMark = netTestPortMark
	m, _, _ := netTestManager(t, cfg)
	netTestLoopbackAlloc(m, cfg, "bx_abcdefgh")
	for _, port := range []uint32{0, 65536} {
		err := func() error {
			_, err := m.DialGuest(t.Context(), "bx_abcdefgh", port)
			return err
		}()
		if err == nil || errors.Is(err, ErrNoAllocation) || errors.Is(err, ErrNoPortMark) {
			t.Errorf("DialGuest port %d = %v, want a port-range error", port, err)
		}
	}
}

func TestDialGuestClosed(t *testing.T) {
	cfg := netTestConfig(t)
	cfg.PortMark = netTestPortMark
	m, _, _ := netTestManager(t, cfg)
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := m.DialGuest(t.Context(), "bx_abcdefgh", 8080); !errors.Is(err, ErrClosed) {
		t.Fatalf("DialGuest on a closed manager = %v, want ErrClosed", err)
	}
}

func TestDialGuestCancelledContext(t *testing.T) {
	cfg := netTestConfig(t)
	cfg.PortMark = netTestPortMark
	m, _, _ := netTestManager(t, cfg)
	netTestLoopbackAlloc(m, cfg, "bx_abcdefgh")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := m.DialGuest(ctx, "bx_abcdefgh", 8080); !errors.Is(err, context.Canceled) {
		t.Fatalf("DialGuest with a cancelled context = %v, want context.Canceled", err)
	}
}

// TestDialGuestControlAndDial proves the wiring without privileges: the
// injected control runs during the dial, gets the tcp4 network and the
// guestIP:port address, and the returned connection is live.
func TestDialGuestControlAndDial(t *testing.T) {
	cfg := netTestConfig(t)
	cfg.PortMark = netTestPortMark
	m, _, _ := netTestManager(t, cfg)
	netTestLoopbackAlloc(m, cfg, "bx_abcdefgh")
	ln := netTestReplyListener(t)
	port := uint32(ln.Addr().(*net.TCPAddr).Port)

	var gotNetwork, gotAddress string
	var controlCalls int
	m.dialControl = func(network, address string, c syscall.RawConn) error {
		controlCalls++
		gotNetwork, gotAddress = network, address
		return nil
	}
	conn, err := m.DialGuest(t.Context(), "bx_abcdefgh", port)
	if err != nil {
		t.Fatalf("DialGuest: %v", err)
	}
	defer conn.Close()
	if controlCalls != 1 {
		t.Fatalf("dialer control calls = %d, want 1", controlCalls)
	}
	if gotNetwork != "tcp4" {
		t.Errorf("control network = %q, want tcp4", gotNetwork)
	}
	if gotAddress != ln.Addr().String() {
		t.Errorf("control address = %q, want %q", gotAddress, ln.Addr())
	}
	if got := netTestDialGuestRoundTrip(t, conn); got != "y" {
		t.Errorf("reply = %q, want %q", got, "y")
	}
}

// TestDialGuestSetsMark proves the production control applies SO_MARK to the
// dialed socket. SO_MARK needs CAP_NET_ADMIN: when the dial fails with EPERM
// the mark assertion is skipped with a message, and the privileged netns test
// covers the full path instead.
func TestDialGuestSetsMark(t *testing.T) {
	cfg := netTestConfig(t)
	cfg.PortMark = netTestPortMark
	m, _, _ := netTestManager(t, cfg)
	netTestLoopbackAlloc(m, cfg, "bx_abcdefgh")
	ln := netTestReplyListener(t)
	port := uint32(ln.Addr().(*net.TCPAddr).Port)

	conn, err := m.DialGuest(t.Context(), "bx_abcdefgh", port)
	if err != nil {
		if errors.Is(err, syscall.EPERM) {
			t.Skip("SO_MARK needs CAP_NET_ADMIN: the mark assertion runs only on a privileged VM")
		}
		t.Fatalf("DialGuest: %v", err)
	}
	defer conn.Close()
	tcp, ok := conn.(*net.TCPConn)
	if !ok {
		t.Fatalf("connection type %T, want *net.TCPConn", conn)
	}
	raw, err := tcp.SyscallConn()
	if err != nil {
		t.Fatalf("SyscallConn: %v", err)
	}
	var mark int
	var sockErr error
	if err := raw.Control(func(fd uintptr) {
		mark, sockErr = syscall.GetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_MARK)
	}); err != nil {
		t.Fatalf("getsockopt SO_MARK: %v", err)
	}
	if sockErr != nil {
		t.Fatalf("getsockopt SO_MARK: %v", sockErr)
	}
	if uint32(mark) != cfg.PortMark {
		t.Errorf("SO_MARK = 0x%08x, want 0x%08x", mark, cfg.PortMark)
	}
	if got := netTestDialGuestRoundTrip(t, conn); got != "y" {
		t.Errorf("reply = %q, want %q", got, "y")
	}
}
