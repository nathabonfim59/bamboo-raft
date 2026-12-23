package outjournal

import (
	"cmp"
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// ReadCommand answers ReadCommandOutput (node.proto) from the journal: written
// output, synced or not, never waiting for more. It returns the proto's
// status codes.
func (s *Store) ReadCommand(ctx context.Context, req *nodev1.ReadCommandOutputRequest) (*nodev1.ReadCommandOutputResponse, error) {
	if err := checkIDs(req.GetSandboxId(), req.GetCommandId()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	var stream Stream
	switch req.GetStream() {
	case nodev1.OutputStream_OUTPUT_STREAM_STDOUT:
		stream = Stdout
	case nodev1.OutputStream_OUTPUT_STREAM_STDERR:
		stream = Stderr
	default:
		return nil, status.Errorf(codes.InvalidArgument, "bad stream %s", req.GetStream())
	}
	if req.GetOffset() < 0 {
		return nil, status.Errorf(codes.InvalidArgument, "negative offset %d", req.GetOffset())
	}
	limit := cmp.Or(req.GetLimit(), MaxRead)
	if limit > MaxRead {
		return nil, status.Errorf(codes.InvalidArgument, "limit %d is above %d", limit, MaxRead)
	}
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	r, err := s.Read(req.GetSandboxId(), req.GetCommandId(), stream, req.GetOffset(), int(limit))
	switch {
	case errors.Is(err, ErrNotFound):
		return nil, status.Errorf(codes.NotFound, "no output of command %s at %d", req.GetCommandId(), req.GetOffset())
	case errors.Is(err, ErrUnreadable):
		return nil, status.Errorf(codes.Unavailable, "output of command %s can't be read now", req.GetCommandId())
	case errors.Is(err, ErrUnstarted):
		return nil, status.Errorf(codes.Unavailable, "command %s: its start is not confirmed yet", req.GetCommandId())
	case errors.Is(err, ErrBadID):
		return nil, status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, ErrClosed):
		return nil, status.Error(codes.Unavailable, "output store closed")
	case err != nil:
		return nil, status.Errorf(codes.Internal, "read output of command %s: %v", req.GetCommandId(), err)
	}
	return &nodev1.ReadCommandOutputResponse{Data: r.Data, Offset: r.Offset, Size: r.Size, Done: r.Done}, nil
}
