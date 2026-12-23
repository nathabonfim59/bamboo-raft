package guest

import (
	"context"
	"errors"
	"net"
	"strconv"
	"syscall"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/portrelay"
)

// maxPortStreams bounds the OpenPort streams open at once in this guest. The
// node enforces its own, lower, per-VM limit; this one keeps the agent's
// memory and descriptors bounded whatever the node does.
const maxPortStreams = 1024

// OpenPort relays one TCP connection to a port on the guest's loopback
// (guest.proto: OpenPort).
func (s *Service) OpenPort(stream portrelay.ServerStream) error {
	n := s.portStreams.Add(1)
	defer s.portStreams.Add(-1)
	if n > s.portLimit {
		return status.Errorf(codes.ResourceExhausted, "guest: %d port streams are already open", s.portLimit)
	}
	return portrelay.Serve(stream, s.dialLoopback, portrelay.Options{})
}

// dialLoopback connects to port on 127.0.0.1 or, when that refuses, on ::1,
// and nowhere else. When both fail it reports the IPv4 refusal.
func (s *Service) dialLoopback(ctx context.Context, port uint32) (net.Conn, error) {
	p := strconv.FormatUint(uint64(port), 10)
	conn, err := s.dialContext(ctx, "tcp", net.JoinHostPort("127.0.0.1", p))
	if !errors.Is(err, syscall.ECONNREFUSED) {
		return conn, err
	}
	if conn, err6 := s.dialContext(ctx, "tcp", net.JoinHostPort("::1", p)); err6 == nil {
		return conn, nil
	}
	return nil, err
}
