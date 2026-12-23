package guest

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/guest/procstat"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// ListProcesses implements guestv1.GuestServer: the guest's user-space
// processes, busiest first. command_id stays empty, the node sets it. The scan
// holds none of the service's locks, so Ping, Exec, Freeze and Thaw never
// wait for it, even when a stuck process blocks a read of its command line.
func (s *Service) ListProcesses(ctx context.Context, req *guestv1.ListProcessesRequest) (*nodev1.ProcessList, error) {
	if req.GetLimit() > procstat.MaxListed {
		return nil, status.Errorf(codes.InvalidArgument, "limit %d is above %d", req.GetLimit(), procstat.MaxListed)
	}
	out, err := s.sampler.ListProcesses(ctx, int(req.GetLimit()))
	return out, sampleError(ctx, err)
}

// Stats implements guestv1.GuestServer: one sample of the whole guest. The
// node fills in sandbox_id and every command_id.
func (s *Service) Stats(ctx context.Context, _ *guestv1.StatsRequest) (*nodev1.SandboxSample, error) {
	out, err := s.sampler.Stats(ctx)
	return out, sampleError(ctx, err)
}

// sampleError maps a sampler failure to a gRPC status; the error text holds
// no command line.
func sampleError(ctx context.Context, err error) error {
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		return status.FromContextError(ctx.Err()).Err()
	case errors.Is(err, procstat.ErrNoProc):
		return status.Error(codes.Unavailable, "the process list cannot be read")
	default:
		return status.Errorf(codes.Internal, "sample: %v", err)
	}
}
