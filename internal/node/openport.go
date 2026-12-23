package node

import (
	"context"
	"errors"
	"net"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	nodenet "github.com/nathabonfim59/bamboo-raft/internal/node/net"
	"github.com/nathabonfim59/bamboo-raft/internal/portrelay"
)

// OpenPort relays one TCP connection to a port of a READY VM (node.proto:
// OpenPort). With localhost=false the node dials the guest's address over the
// VM network; with localhost=true the guest agent dials its own loopback and
// the node forwards the frames to it.
//
// A stream belongs to the READY period it opened in: StopVM, ResetVM,
// DeleteVM and a node shutdown end it with UNAVAILABLE. It counts against the
// VM's and the node's stream limits until the handler returns.
//
// Port streams need TAP networking; in the dev/test user mode the node reports
// InfoResponse.port_streams=false and answers UNIMPLEMENTED.
func (m *Manager) OpenPort(stream portrelay.ServerStream) (err error) {
	if !m.portStreamsSupported() {
		return status.Error(codes.Unimplemented, "node: port streams need TAP networking")
	}
	open, stream, err := portrelay.Peek(stream)
	if err != nil {
		return err
	}
	id, port, localhost := open.GetSandboxId(), open.GetPort(), open.GetLocalhost()
	start := time.Now()
	defer func() {
		m.log.Debug("node: port stream ended", "sandbox", id, "port", port, "localhost", localhost,
			"duration", time.Since(start), "code", status.Code(err))
	}()

	session, err := m.readySession(id)
	if err != nil {
		return err
	}
	vmStreams := session.streams.Add(1)
	defer session.streams.Add(-1)
	if int64(vmStreams) > int64(m.cfg.PortStreamsPerVM) {
		return status.Errorf(codes.ResourceExhausted, "sandbox %s already has %d port streams open", id, m.cfg.PortStreamsPerVM)
	}
	nodeStreams := m.portStreams.Add(1)
	defer m.portStreams.Add(-1)
	if nodeStreams > int64(m.cfg.PortStreams) {
		return status.Errorf(codes.ResourceExhausted, "node already has %d port streams open", m.cfg.PortStreams)
	}

	// The stream's context ends with the RPC or with the READY period,
	// whichever is first.
	ctx, cancel := context.WithCancelCause(stream.Context())
	defer cancel(nil)
	leftReady := func() error {
		return status.Errorf(codes.Unavailable, "sandbox %s left READY: %v", id, context.Cause(session.ctx))
	}
	defer context.AfterFunc(session.ctx, func() { cancel(leftReady()) })()
	// AfterFunc cancels from its own goroutine, so a period that is already
	// over is checked here too: it must not start a connection.
	if session.ctx.Err() != nil {
		return leftReady()
	}
	bound := &portStream{ServerStream: stream, ctx: ctx}

	if localhost {
		err := portrelay.Forward(ctx, bound, func(ctx context.Context) (portrelay.ClientStream, error) {
			return session.client.OpenPort(ctx)
		})
		// UNIMPLEMENTED would tell the caller that this node has no port
		// streams, when it is the VM's guest agent that predates them.
		if status.Code(err) == codes.Unimplemented {
			return status.Errorf(codes.Unavailable, "sandbox %s: guest agent has no port relay", id)
		}
		return err
	}
	return portrelay.Serve(bound, m.portDialer(id), portrelay.Options{})
}

// portStreamsSupported reports whether this node serves OpenPort: only with a
// VM network, which is the way to a guest's address.
func (m *Manager) portStreamsSupported() bool { return m.net != nil }

// portDialer dials sandbox id's guest address over the VM network.
func (m *Manager) portDialer(id string) portrelay.Dialer {
	return func(ctx context.Context, port uint32) (net.Conn, error) {
		conn, err := m.net.DialGuest(ctx, id, port)
		if errors.Is(err, nodenet.ErrNoAllocation) {
			return nil, status.Errorf(codes.Unavailable, "sandbox %s has no network address", id)
		}
		return conn, err
	}
}

// portStream is an OpenPort stream with its own context, which is how
// portrelay is told to end a stream for a reason outside the RPC.
type portStream struct {
	portrelay.ServerStream
	ctx context.Context
}

// Context returns the context that ends the relay.
func (s *portStream) Context() context.Context { return s.ctx }
