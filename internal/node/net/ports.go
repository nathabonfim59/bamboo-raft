package nodenet

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/netip"
	"slices"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// The protocols a raw port can be published for, as they are persisted and
// written into the ruleset.
const (
	ProtocolTCP = "tcp"
	ProtocolUDP = "udp"
)

// ErrRawPortsDisabled reports a publication on a node without Config.RawPorts.
var ErrRawPortsDisabled = errors.New("nodenet: raw ports are not configured")

// Publication is one raw port forward: HostPort on the allocation's ingress
// address reaches GuestPort in the guest.
type Publication struct {
	// GuestPort is the port the guest listens on.
	GuestPort uint16 `json:"guestPort"`
	// Protocol is ProtocolTCP or ProtocolUDP.
	Protocol string `json:"protocol"`
	// HostPort is the port taken from Config.RawPorts. Every publication on a
	// node holds its own host port, whatever its protocol.
	HostPort uint16 `json:"hostPort"`
}

// validate checks one publication on its own.
func (p Publication) validate() error {
	if p.GuestPort == 0 {
		return errors.New("guest port is zero")
	}
	if p.Protocol != ProtocolTCP && p.Protocol != ProtocolUDP {
		return fmt.Errorf("protocol %q is not %q or %q", p.Protocol, ProtocolTCP, ProtocolUDP)
	}
	if p.HostPort < minPort {
		return fmt.Errorf("host port %d is below %d", p.HostPort, minPort)
	}
	return nil
}

// comparePublications orders publications by protocol, then guest port: the
// order of an Allocation's list and of its rules.
func comparePublications(a, b Publication) int {
	return cmp.Or(cmp.Compare(a.Protocol, b.Protocol), cmp.Compare(a.GuestPort, b.GuestPort))
}

// RawIngress returns the address raw ports are published on, or ok=false when
// the node has no raw port pool.
func (m *Manager) RawIngress() (netip.Addr, bool) {
	// The configuration never changes after New, so no lock is needed.
	if m.cfg.RawPorts == (PortRange{}) {
		return netip.Addr{}, false
	}
	return m.cfg.IngressAddr, true
}

// Publish forwards a port of Config.RawPorts on the ingress address to
// guestPort of the sandbox, for protocol ProtocolTCP or ProtocolUDP. It takes
// the lowest free host port. Publishing a published (guestPort, protocol)
// returns the same Publication.
//
// The ruleset and the state file change together: a failure leaves both as they
// were. Release ends every publication of the sandbox.
//
// ctx is checked under the manager's lock, so a caller that cancels it before
// releasing the sandbox can never publish into a later allocation.
func (m *Manager) Publish(ctx context.Context, sandboxID string, guestPort uint16, protocol string) (Publication, error) {
	if err := checkPublishArgs(sandboxID, guestPort, protocol); err != nil {
		return Publication{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.root == nil {
		return Publication{}, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return Publication{}, err
	}
	if m.cfg.RawPorts == (PortRange{}) {
		return Publication{}, ErrRawPortsDisabled
	}
	a, ok := m.allocs[sandboxID]
	if !ok {
		return Publication{}, fmt.Errorf("%w: %s", ErrNoAllocation, sandboxID)
	}
	want := Publication{GuestPort: guestPort, Protocol: protocol}
	i, found := slices.BinarySearchFunc(a.Published, want, comparePublications)
	if found {
		// Writing the record again makes success mean durable even after a
		// commit that ended uncertain.
		if err := m.state.Write(m.root, a); err != nil {
			return Publication{}, fmt.Errorf("nodenet: publish %s: %w", sandboxID, err)
		}
		return a.Published[i], nil
	}
	used := make(map[uint16]struct{})
	for _, other := range m.allocs {
		for _, p := range other.Published {
			used[p.HostPort] = struct{}{}
		}
	}
	want.HostPort, ok = freePort(m.cfg.RawPorts, used)
	if !ok {
		return Publication{}, fmt.Errorf("%w: raw ports %d-%d", ErrPortExhausted, m.cfg.RawPorts.Min, m.cfg.RawPorts.Max)
	}
	next := a
	next.Published = slices.Insert(slices.Clone(a.Published), i, want)
	if err := m.commitPublications(ctx, a, next, next); err != nil {
		return Publication{}, fmt.Errorf("nodenet: publish %s: %w", sandboxID, err)
	}
	m.log.Info("nodenet: published port",
		"sandbox", sandboxID, "protocol", protocol, "guestPort", guestPort, "hostPort", want.HostPort)
	return want, nil
}

// Unpublish removes the sandbox's publication of (guestPort, protocol) and
// frees its host port. A publication that does not exist, or a sandbox without
// an allocation, is success.
func (m *Manager) Unpublish(ctx context.Context, sandboxID string, guestPort uint16, protocol string) error {
	if err := checkPublishArgs(sandboxID, guestPort, protocol); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.root == nil {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	a, ok := m.allocs[sandboxID]
	if !ok {
		return nil
	}
	i, found := slices.BinarySearchFunc(a.Published, Publication{GuestPort: guestPort, Protocol: protocol}, comparePublications)
	if !found {
		return nil
	}
	next := a
	next.Published = slices.Delete(slices.Clone(a.Published), i, i+1)
	if err := m.commitPublications(ctx, a, next, a); err != nil {
		return fmt.Errorf("nodenet: unpublish %s: %w", sandboxID, err)
	}
	m.log.Info("nodenet: unpublished port", "sandbox", sandboxID, "protocol", protocol, "guestPort", guestPort)
	return nil
}

func checkPublishArgs(sandboxID string, guestPort uint16, protocol string) error {
	if !ids.ValidSandbox(sandboxID) {
		return fmt.Errorf("nodenet: invalid sandbox id %q", sandboxID)
	}
	if guestPort == 0 {
		return errors.New("nodenet: guest port is zero")
	}
	if protocol != ProtocolTCP && protocol != ProtocolUDP {
		return fmt.Errorf("nodenet: protocol %q is not %q or %q", protocol, ProtocolTCP, ProtocolUDP)
	}
	return nil
}

// commitPublications moves one allocation from prev to next, in activate's
// order: the rules first, then the durable record. A failure puts prev back.
// reserved is whichever of the two holds more host ports; it is what stays
// reserved when neither record can be proven durable, so a port is never handed
// out while the state file may still claim it. m.mu must be held.
func (m *Manager) commitPublications(ctx context.Context, prev, next, reserved Allocation) error {
	id := prev.SandboxID
	m.allocs[id] = next
	if err := m.applyRules(ctx); err != nil {
		m.allocs[id] = prev
		return errors.Join(err, m.restoreRules(ctx))
	}
	err := m.state.Write(m.root, next)
	if err == nil {
		return nil
	}
	// The rename may already have committed: put the previous record back
	// durably before dropping the change.
	if werr := m.state.Write(m.root, prev); werr != nil {
		m.allocs[id] = reserved
		uncertain := fmt.Errorf("nodenet: state commit for %s is uncertain; its ports stay reserved: %w", id, werr)
		return errors.Join(err, uncertain, m.restoreRules(ctx))
	}
	m.allocs[id] = prev
	return errors.Join(err, m.restoreRules(ctx))
}

// restoreRules re-renders the current allocation set after a failed change. It
// ignores the caller's cancellation, which may be why the change failed. m.mu
// must be held.
func (m *Manager) restoreRules(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	if err := m.applyRules(ctx); err != nil {
		return fmt.Errorf("restore rules: %w", err)
	}
	return nil
}
