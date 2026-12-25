package node

import (
	"context"
	"errors"
	"io"
	"math"
	"path"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// maxInspectData is the largest data message of an InspectRead.
const maxInspectData = 1 << 20

// InspectRead implements nodev1.NodeServer. The guest finds and reads the file
// or directory; the node checks the shape of its answer, and gives refusals its
// own words. File and archive bytes pass as they are.
func (m *Manager) InspectRead(req *nodev1.InspectReadRequest, stream grpc.ServerStreamingServer[nodev1.InspectReadResponse]) error {
	if err := m.checkInspectors("InspectRead"); err != nil {
		return err
	}
	if !validInspectPath(req.GetPath()) {
		return status.Errorf(codes.InvalidArgument, "path is not a clean absolute path of at most %d bytes without NUL", maxInspectPath)
	}
	ins, release, err := m.useInspector(req.GetInspectorId())
	if err != nil {
		return err
	}
	defer release()
	ctx, cancel := ins.callContext(stream.Context())
	defer cancel()
	guest, err := ins.client.Read(ctx, &guestv1.ReadRequest{Path: req.GetPath(), Offset: req.GetOffset(), Length: req.GetLength()})
	if err != nil {
		return ins.readError(ctx, req, err)
	}
	check := readCheck{req: req}
	for {
		msg, err := guest.Recv()
		if errors.Is(err, io.EOF) {
			if err := check.end(); err != nil {
				return badGuest(ins.id, err)
			}
			return nil
		}
		if (err != nil || ctx.Err() != nil) && check.header != nil {
			return ins.callError(ctx, err)
		}
		if err != nil || ctx.Err() != nil {
			return ins.readError(ctx, req, err)
		}
		out, err := check.next(msg)
		if err != nil {
			return badGuest(ins.id, err)
		}
		if err := stream.Send(out); err != nil {
			return err
		}
	}
}

// readError is the status of a Read the guest refused before its first message.
// Only the refusals of node.proto pass, each with its own code, reason and a
// text of the node's; anything else is callError's.
func (ins *inspector) readError(ctx context.Context, req *nodev1.InspectReadRequest, err error) error {
	if ins.ctx.Err() != nil || ctx.Err() != nil {
		return ins.callError(ctx, err)
	}
	p, reason := req.GetPath(), inspectReasonOf(err)
	switch code := status.Code(err); {
	case code == codes.FailedPrecondition && reason == nodev1.InspectReason_INSPECT_REASON_IS_SYMLINK:
		return inspectStatus(code, reason, "%s is a symlink or leads through one", p)
	case code == codes.FailedPrecondition && reason == nodev1.InspectReason_INSPECT_REASON_BASE_IMAGE_FILE:
		return inspectStatus(code, reason, "%s is an unchanged base image file", p)
	case code == codes.NotFound && reason == nodev1.InspectReason_INSPECT_REASON_NO_SUCH_PATH:
		return inspectStatus(code, reason, "%s is not on the snapshot's disk", p)
	case code == codes.InvalidArgument:
		return status.Errorf(code, "%s is neither a regular file nor a directory, or offset or length is set for a directory", p)
	case code == codes.OutOfRange && req.GetOffset() > 0:
		return status.Errorf(code, "offset %d is past the end of %s", req.GetOffset(), p)
	case code == codes.Unimplemented:
		return status.Error(code, "InspectRead: the image's inspector predates it")
	}
	return ins.callError(ctx, err)
}

// inspectReasonOf returns the reason in the details of a guest's error.
func inspectReasonOf(err error) nodev1.InspectReason {
	for _, d := range status.Convert(err).Details() {
		if d, ok := d.(*nodev1.InspectError); ok {
			return d.GetReason()
		}
	}
	return nodev1.InspectReason_INSPECT_REASON_UNSPECIFIED
}

// inspectStatus is an inspector error with its reason in the details.
func inspectStatus(code codes.Code, reason nodev1.InspectReason, format string, args ...any) error {
	st, err := status.Newf(code, format, args...).WithDetails(&nodev1.InspectError{Reason: reason})
	if err != nil {
		return status.Errorf(codes.Internal, "inspect error detail: %v", err)
	}
	return st.Err()
}

// readCheck holds a guest's Read stream to node.proto, as treeCheck does for
// Tree.
type readCheck struct {
	req    *nodev1.InspectReadRequest
	header *nodev1.InspectReadHeader
	left   uint64 // bytes of a regular file still to come
}

// next checks one message and returns the one to forward, built from the
// checked fields alone.
func (c *readCheck) next(msg *nodev1.InspectReadResponse) (*nodev1.InspectReadResponse, error) {
	switch part := msg.GetPart().(type) {
	case *nodev1.InspectReadResponse_Header:
		if c.header != nil {
			return nil, errors.New("a second header")
		}
		if err := c.start(part.Header); err != nil {
			return nil, err
		}
		return &nodev1.InspectReadResponse{Part: &nodev1.InspectReadResponse_Header{Header: c.header}}, nil
	case *nodev1.InspectReadResponse_Data:
		n := uint64(len(part.Data))
		switch {
		case c.header == nil:
			return nil, errors.New("data before the header")
		case n == 0 || n > maxInspectData:
			return nil, errors.New("a data message that is empty or too large")
		case c.isFile() && n > c.left:
			return nil, errors.New("more data than the header says")
		case c.isFile():
			c.left -= n
		}
		return &nodev1.InspectReadResponse{Part: &nodev1.InspectReadResponse_Data{Data: part.Data}}, nil
	}
	return nil, errors.New("a message that is neither a header nor data")
}

func (c *readCheck) isFile() bool {
	return c.header.GetInfo().GetType() == nodev1.FileType_FILE_TYPE_REGULAR
}

func (c *readCheck) start(h *nodev1.InspectReadHeader) error {
	info, size := h.GetInfo(), h.GetTotalBytes()
	if info.GetMode() > 0o7777 {
		return errors.New("a header with a bad mode")
	}
	// A directory's bytes are what sparse files claim, so they can be more than
	// size holds.
	if info.GetSize() < 0 || uint64(info.GetSize()) != min(size, math.MaxInt64) {
		return errors.New("a header whose sizes differ")
	}
	switch info.GetType() {
	case nodev1.FileType_FILE_TYPE_REGULAR:
		if h.GetFileCount() != 1 || h.GetSkippedBase() != 0 || size > math.MaxInt64 {
			return errors.New("a file's header with bad counts")
		}
		if c.req.GetOffset() > size {
			return errors.New("a file's header for an offset past its end")
		}
		c.left = size - c.req.GetOffset()
		if l := c.req.GetLength(); l > 0 {
			c.left = min(c.left, l)
		}
	case nodev1.FileType_FILE_TYPE_DIRECTORY:
		if c.req.GetOffset() != 0 || c.req.GetLength() != 0 {
			return errors.New("a directory's header for a range")
		}
	default:
		return errors.New("a header of an unknown type")
	}
	c.header = &nodev1.InspectReadHeader{
		Info: &nodev1.FileInfo{
			Path:             c.req.GetPath(),
			Name:             path.Base(c.req.GetPath()),
			Type:             info.GetType(),
			Size:             info.GetSize(),
			Mode:             info.GetMode(),
			ModifiedAtUnixMs: info.GetModifiedAtUnixMs(),
		},
		FileCount:   h.GetFileCount(),
		TotalBytes:  size,
		SkippedBase: h.GetSkippedBase(),
	}
	return nil
}

// end checks a stream that ended without an error.
func (c *readCheck) end() error {
	switch {
	case c.header == nil:
		return errors.New("the read ended without a header")
	case c.left > 0:
		return errors.New("less data than the header says")
	}
	return nil
}
