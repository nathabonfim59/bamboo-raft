package node

import (
	"context"
	"errors"
	"math"
	"net/netip"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	nodenet "github.com/nathabonfim59/bamboo-raft/internal/node/net"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Raw ports (Phase 3).
//
// The publications live in the sandbox's network allocation, so they are
// durable, survive a node restart and a ResetVM, and end when the allocation is
// released (stop, delete, VM death). The VM record keeps a copy of them for
// cloneVM, which runs under vm.mu and must not wait for the network: asking the
// network there would wait behind its nft commands. The copy is taken from the
// boot's lease, from the allocation when a restart adopts a running VM, and
// from the allocation again after every PublishPort and UnpublishPort.
//
// Locks and races:
//
//   - Order: vm.ports.mu, then vm.mu. ports.mu is taken with no other lock
//     held; it serializes one VM's publish and unpublish calls, so the copy is
//     updated in the order the network changed, and is the only lock held
//     across a network call. Nothing else takes it: stop, delete and reset
//     never wait for it.
//   - A change racing a stop: it runs on a child of the ready session's
//     context, which the stop cancels before it releases the allocation, and
//     the network checks that context under its own lock. So the change either
//     lands before the release, which drops it, or does nothing; it can never
//     land in a later boot's allocation.
//   - The copy racing a new boot: vm.ports.gen counts boots, and a change that
//     finishes after a newer boot leaves that boot's copy alone.

// vmPorts is a VM record's raw port state.
type vmPorts struct {
	// mu is described under "Locks and races" above.
	mu sync.Mutex

	// The fields below are guarded by vm.mu.

	// gen numbers the boots that got a network lease.
	gen       uint64
	host      netip.Addr
	published []nodenet.Publication
}

// setLocked copies a's publications. vm.mu must be held.
func (p *vmPorts) setLocked(a nodenet.Allocation) {
	p.host, p.published = a.IngressAddr, a.Published
}

// listLocked renders the publications in the allocation's order, protocol then
// guest port. vm.mu must be held.
func (p *vmPorts) listLocked() []*nodev1.PublishedPort {
	var out []*nodev1.PublishedPort
	for _, pub := range p.published {
		out = append(out, publishedPortProto(p.host, pub))
	}
	return out
}

func publishedPortProto(host netip.Addr, p nodenet.Publication) *nodev1.PublishedPort {
	protocol := nodev1.Protocol_PROTOCOL_TCP
	if p.Protocol == nodenet.ProtocolUDP {
		protocol = nodev1.Protocol_PROTOCOL_UDP
	}
	return &nodev1.PublishedPort{
		GuestPort: uint32(p.GuestPort),
		Protocol:  protocol,
		Host:      host.String(),
		Port:      uint32(p.HostPort),
	}
}

// rawIngress returns the address raw ports are published on, or ok=false in
// user-mode networking and on a node without a raw port pool.
func (m *Manager) rawIngress() (netip.Addr, bool) {
	if m.net == nil {
		return netip.Addr{}, false
	}
	return m.net.RawIngress()
}

// PublishPort forwards a port of the node's raw port pool to the VM's
// guest_port (node.proto: PublishPort).
func (m *Manager) PublishPort(ctx context.Context, req *nodev1.PublishPortRequest) (*nodev1.PublishedPort, error) {
	var published nodenet.Publication
	var host netip.Addr
	err := m.changeRawPorts(ctx, req.GetSandboxId(), req.GetGuestPort(), req.GetProtocol(),
		func(ctx context.Context, ingress netip.Addr, port uint16, protocol string) (err error) {
			host = ingress
			published, err = m.net.Publish(ctx, req.GetSandboxId(), port, protocol)
			return err
		})
	if err != nil {
		return nil, err
	}
	return publishedPortProto(host, published), nil
}

// UnpublishPort removes one publication of the VM (node.proto: UnpublishPort).
func (m *Manager) UnpublishPort(ctx context.Context, req *nodev1.UnpublishPortRequest) (*nodev1.UnpublishPortResponse, error) {
	err := m.changeRawPorts(ctx, req.GetSandboxId(), req.GetGuestPort(), req.GetProtocol(),
		func(ctx context.Context, _ netip.Addr, port uint16, protocol string) error {
			return m.net.Unpublish(ctx, req.GetSandboxId(), port, protocol)
		})
	if err != nil {
		return nil, err
	}
	return &nodev1.UnpublishPortResponse{}, nil
}

// changeRawPorts checks one publish or unpublish request, runs change under the
// VM's port lock, with a context that ends with the request or the VM's ready
// session, and mirrors the result into the record.
func (m *Manager) changeRawPorts(ctx context.Context, id string, guestPort uint32, protocol nodev1.Protocol,
	change func(ctx context.Context, ingress netip.Addr, port uint16, protocol string) error,
) (err error) {
	ingress, ok := m.rawIngress()
	if !ok {
		return status.Error(codes.Unimplemented, "this node has no raw ports")
	}
	ctx, end, err := m.beginWork(ctx, id, "a raw port change")
	if err != nil {
		return err
	}
	defer end(&err)
	s, err := m.readySession(id)
	if err != nil {
		return err
	}
	if guestPort == 0 || guestPort > math.MaxUint16 {
		return status.Errorf(codes.InvalidArgument, "guest_port %d is not in 1..65535", guestPort)
	}
	var name string
	switch protocol {
	case nodev1.Protocol_PROTOCOL_TCP:
		name = nodenet.ProtocolTCP
	case nodev1.Protocol_PROTOCOL_UDP:
		name = nodenet.ProtocolUDP
	default:
		return status.Errorf(codes.InvalidArgument, "protocol %s is not TCP or UDP", protocol)
	}
	v, err := m.lookup(id)
	if err != nil {
		return err
	}

	v.ports.mu.Lock()
	defer v.ports.mu.Unlock()
	v.mu.Lock()
	gen := v.ports.gen
	v.mu.Unlock()

	opCtx, cancel := context.WithCancel(s.ctx)
	defer cancel()
	defer context.AfterFunc(ctx, cancel)()
	err = change(opCtx, ingress, uint16(guestPort), name)
	// A failed change can still leave the allocation different (an uncertain
	// commit keeps its ports reserved), so mirror it either way.
	m.mirrorPublished(v, gen)
	if err != nil {
		return rawPortError(ctx, s, id, err)
	}
	return nil
}

// mirrorPublished copies the allocation's publications into v, unless v booted
// on a new allocation since gen was read.
func (m *Manager) mirrorPublished(v *vm, gen uint64) {
	a, _ := m.networkAllocation(v.id)
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.ports.gen == gen {
		v.ports.setLocked(a)
	}
}

// rawPortError maps a failed network change to the contract's codes.
func rawPortError(ctx context.Context, s *readySession, id string, err error) error {
	switch {
	case errors.Is(err, nodenet.ErrPortExhausted):
		return status.Errorf(codes.ResourceExhausted, "sandbox %s: no free raw port on this node", id)
	case ctx.Err() != nil:
		return status.FromContextError(ctx.Err()).Err()
	case s.Err() != nil:
		return status.Errorf(codes.Unavailable, "sandbox %s left READY during the call", id)
	case errors.Is(err, nodenet.ErrNoAllocation):
		return status.Errorf(codes.FailedPrecondition, "sandbox %s has no network allocation", id)
	default:
		return status.Errorf(codes.Internal, "sandbox %s raw port: %v", id, err)
	}
}
