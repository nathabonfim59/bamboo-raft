package guest

import (
	"context"
	"net"
)

// PortLimit is the OpenPort bound.
func PortLimit(s *Service) int32 { return s.portLimit }

// SetPortLimit lowers the OpenPort bound. Call it before the first RPC.
func SetPortLimit(s *Service, n int32) { s.portLimit = n }

// SetPortDialer replaces the dialer OpenPort connects with. Call it before
// the first RPC.
func SetPortDialer(s *Service, dial func(ctx context.Context, network, address string) (net.Conn, error)) {
	s.dialContext = dial
}
