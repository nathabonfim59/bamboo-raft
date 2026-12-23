package nodenet

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"syscall"
)

var (
	// ErrNoAllocation reports a guest dial or a port publication for a sandbox
	// that has no network allocation: it was never set up, or it was released.
	ErrNoAllocation = errors.New("nodenet: sandbox has no network allocation")
	// ErrNoPortMark reports a guest dial while Config.PortMark is zero: without
	// a mark the input chain would drop every reply, so dialing is refused
	// instead of hanging.
	ErrNoPortMark = errors.New("nodenet: guest dialing requires a configured port mark")
)

// DialGuest opens a TCP connection from the node to the sandbox's guest
// address and port. It is the node's own path into a VM, used for hosted
// ports and health probes, and it exists because the guest's own firewall
// still applies: the connection crosses the bridge like any other traffic.
//
// The socket carries SO_MARK Config.PortMark; the inet bbraft_net output
// chain copies it into conntrack so the input chain admits the replies and
// nothing else. Setting SO_MARK needs CAP_NET_ADMIN, which the node unit
// has. ctx bounds the connect time (the caller chooses the deadline).
func (m *Manager) DialGuest(ctx context.Context, sandboxID string, port uint32) (net.Conn, error) {
	m.mu.Lock()
	if m.root == nil {
		m.mu.Unlock()
		return nil, ErrClosed
	}
	a, ok := m.allocs[sandboxID]
	mark := m.cfg.PortMark
	control := m.dialControl
	m.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrNoAllocation, sandboxID)
	}
	if mark == 0 {
		return nil, fmt.Errorf("%w: %s", ErrNoPortMark, sandboxID)
	}
	if port == 0 || port > 65535 {
		return nil, fmt.Errorf("nodenet: guest port %d is outside 1-65535", port)
	}
	if control == nil {
		control = func(network, address string, c syscall.RawConn) error {
			return setSOMark(c, mark)
		}
	}
	target := netip.AddrPortFrom(a.GuestIP, uint16(port))
	conn, err := (&net.Dialer{Control: control}).DialContext(ctx, "tcp4", target.String())
	if err != nil {
		return nil, fmt.Errorf("nodenet: dial guest %s port %d: %w", sandboxID, port, err)
	}
	return conn, nil
}

// setSOMark sets SO_MARK on the socket inside c; it runs inside
// net.Dialer.Control, after the socket exists and before connect.
func setSOMark(c syscall.RawConn, mark uint32) error {
	var sockErr error
	if err := c.Control(func(fd uintptr) {
		sockErr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_MARK, int(mark))
	}); err != nil {
		return fmt.Errorf("nodenet: mark socket: %w", err)
	}
	if sockErr != nil {
		return fmt.Errorf("nodenet: SO_MARK 0x%08x: %w", mark, sockErr)
	}
	return nil
}
