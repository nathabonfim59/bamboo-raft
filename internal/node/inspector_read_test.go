package node

import (
	"bytes"
	"context"
	"math"
	"slices"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

func (g *inspectorGuest) setRead(f func(*guestv1.ReadRequest, grpc.ServerStreamingServer[nodev1.InspectReadResponse]) error) {
	g.mu.Lock()
	g.read = f
	g.mu.Unlock()
}

// read runs InspectRead and returns what the node forwarded.
func (e *inspectorEnv) read(ctx context.Context, req *nodev1.InspectReadRequest) ([]*nodev1.InspectReadResponse, error) {
	s := &inspectorReadStream{ctx: ctx}
	err := e.mgr().InspectRead(req, s)
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.sent), err
}

type inspectorReadStream struct {
	grpc.ServerStream
	ctx context.Context

	mu   sync.Mutex
	sent []*nodev1.InspectReadResponse
}

func (s *inspectorReadStream) Context() context.Context { return s.ctx }

func (s *inspectorReadStream) Send(m *nodev1.InspectReadResponse) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = append(s.sent, m)
	return nil
}

func inspectorHeader(h *nodev1.InspectReadHeader) *nodev1.InspectReadResponse {
	return &nodev1.InspectReadResponse{Part: &nodev1.InspectReadResponse_Header{Header: h}}
}

func inspectorData(b string) *nodev1.InspectReadResponse {
	return &nodev1.InspectReadResponse{Part: &nodev1.InspectReadResponse_Data{Data: []byte(b)}}
}

// inspectorFileHeader is a good header of a regular file of size bytes.
func inspectorFileHeader(size int64) *nodev1.InspectReadHeader {
	return &nodev1.InspectReadHeader{
		Info:      &nodev1.FileInfo{Type: nodev1.FileType_FILE_TYPE_REGULAR, Size: size, Mode: 0o640, ModifiedAtUnixMs: 7},
		FileCount: 1, TotalBytes: uint64(size),
	}
}

func inspectorDirHeader() *nodev1.InspectReadHeader {
	return &nodev1.InspectReadHeader{
		Info:      &nodev1.FileInfo{Type: nodev1.FileType_FILE_TYPE_DIRECTORY, Size: 9, Mode: 0o755},
		FileCount: 2, TotalBytes: 9, SkippedBase: 4,
	}
}

// TestInspectorRead: the request reaches the guest, and the answer comes back
// with the header the node built itself.
func TestInspectorRead(t *testing.T) {
	e := newInspectorEnv(t, inspectorOptions{})
	got := make(chan *guestv1.ReadRequest, 2)
	e.guest.setRead(func(req *guestv1.ReadRequest, s grpc.ServerStreamingServer[nodev1.InspectReadResponse]) error {
		got <- req
		if req.GetPath() == "/" {
			h := inspectorDirHeader()
			h.Info.Name = "/"
			for _, m := range []*nodev1.InspectReadResponse{inspectorHeader(h), inspectorData("an archive")} {
				if err := s.Send(m); err != nil {
					return err
				}
			}
			return nil
		}
		h := inspectorFileHeader(10)
		h.Info.Path, h.Info.Name, h.Info.IsSymlink = "/etc/shadow", "shadow", true // the node knows better
		for _, m := range []*nodev1.InspectReadResponse{inspectorHeader(h), inspectorData("345"), inspectorData("6")} {
			if err := s.Send(m); err != nil {
				return err
			}
		}
		return nil
	})
	e.mustOpen(t, "i1")

	sent, err := e.read(t.Context(), &nodev1.InspectReadRequest{InspectorId: "i1", Path: "/a/b", Offset: 3, Length: 4})
	if err != nil {
		t.Fatal(err)
	}
	if req := <-got; !proto.Equal(req, &guestv1.ReadRequest{Path: "/a/b", Offset: 3, Length: 4}) {
		t.Errorf("the guest got %v", req)
	}
	want := inspectorFileHeader(10)
	want.Info.Path, want.Info.Name = "/a/b", "b"
	if len(sent) != 3 || !proto.Equal(sent[0].GetHeader(), want) || string(sent[1].GetData())+string(sent[2].GetData()) != "3456" {
		t.Errorf("a file: %v", sent)
	}

	sent, err = e.read(t.Context(), &nodev1.InspectReadRequest{InspectorId: "i1", Path: "/"})
	if err != nil {
		t.Fatal(err)
	}
	want = inspectorDirHeader()
	want.Info.Path, want.Info.Name = "/", "/"
	if len(sent) != 2 || !proto.Equal(sent[0].GetHeader(), want) || string(sent[1].GetData()) != "an archive" {
		t.Errorf("the root: %v", sent)
	}
}

// TestInspectorReadHostileGuest: an answer that breaks the contract ends the
// call with INTERNAL, and the message that breaks it is not forwarded.
func TestInspectorReadHostileGuest(t *testing.T) {
	file := func(change func(*nodev1.InspectReadHeader)) *nodev1.InspectReadResponse {
		h := inspectorFileHeader(4)
		change(h)
		return inspectorHeader(h)
	}
	dir := func(change func(*nodev1.InspectReadHeader)) *nodev1.InspectReadResponse {
		h := inspectorDirHeader()
		change(h)
		return inspectorHeader(h)
	}
	good := file(func(*nodev1.InspectReadHeader) {})
	for _, tt := range []struct {
		name string
		req  *nodev1.InspectReadRequest
		sent []*nodev1.InspectReadResponse
		pass int // messages forwarded before the bad one
	}{
		{"nothing", nil, nil, 0},
		{"no part", nil, []*nodev1.InspectReadResponse{{}}, 0},
		{"data first", nil, []*nodev1.InspectReadResponse{inspectorData("data")}, 0},
		{"two headers", nil, []*nodev1.InspectReadResponse{good, good}, 1},
		{"empty data", nil, []*nodev1.InspectReadResponse{good, inspectorData("")}, 1},
		{"data too large", nil, []*nodev1.InspectReadResponse{dir(func(*nodev1.InspectReadHeader) {}), inspectorData(strings.Repeat("x", 1<<20+1))}, 1},
		{"too much", nil, []*nodev1.InspectReadResponse{good, inspectorData("data"), inspectorData("x")}, 2},
		{"too little", nil, []*nodev1.InspectReadResponse{good, inspectorData("dat")}, 2},
		{"more than the length", &nodev1.InspectReadRequest{Length: 2}, []*nodev1.InspectReadResponse{good, inspectorData("dat")}, 1},
		{"unknown type", nil, []*nodev1.InspectReadResponse{file(func(h *nodev1.InspectReadHeader) { h.Info.Type = nodev1.FileType_FILE_TYPE_OTHER })}, 0},
		{"no info", nil, []*nodev1.InspectReadResponse{file(func(h *nodev1.InspectReadHeader) { h.Info = nil })}, 0},
		{"bad mode", nil, []*nodev1.InspectReadResponse{file(func(h *nodev1.InspectReadHeader) { h.Info.Mode = 0o100644 })}, 0},
		{"negative size", nil, []*nodev1.InspectReadResponse{file(func(h *nodev1.InspectReadHeader) { h.Info.Size, h.TotalBytes = -1, math.MaxUint64 })}, 0},
		{"two sizes", nil, []*nodev1.InspectReadResponse{file(func(h *nodev1.InspectReadHeader) { h.TotalBytes++ })}, 0},
		{"two files", nil, []*nodev1.InspectReadResponse{file(func(h *nodev1.InspectReadHeader) { h.FileCount = 2 })}, 0},
		{"a file with base files", nil, []*nodev1.InspectReadResponse{file(func(h *nodev1.InspectReadHeader) { h.SkippedBase = 1 })}, 0},
		{"a header past the end", &nodev1.InspectReadRequest{Offset: 5}, []*nodev1.InspectReadResponse{good}, 0},
		{"a directory for a range", &nodev1.InspectReadRequest{Offset: 1}, []*nodev1.InspectReadResponse{dir(func(*nodev1.InspectReadHeader) {})}, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newInspectorEnv(t, inspectorOptions{})
			e.guest.setRead(func(_ *guestv1.ReadRequest, s grpc.ServerStreamingServer[nodev1.InspectReadResponse]) error {
				for _, m := range tt.sent {
					if err := s.Send(m); err != nil {
						return err
					}
				}
				return nil
			})
			e.mustOpen(t, "i1")
			req := &nodev1.InspectReadRequest{InspectorId: "i1", Path: "/f", Offset: tt.req.GetOffset(), Length: tt.req.GetLength()}
			sent, err := e.read(t.Context(), req)
			if status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "bad answer of its guest") {
				t.Errorf("InspectRead: %v, want INTERNAL for a bad answer", err)
			}
			if len(sent) != tt.pass {
				t.Errorf("%d messages forwarded, want %d", len(sent), tt.pass)
			}
		})
	}
}

// TestInspectorReadRefusals: the contract's refusals come with the node's own
// text and one reason; a guest's other errors, a reason that does not fit its
// code, and any error after the header are INTERNAL.
func TestInspectorReadRefusals(t *testing.T) {
	const planted = "text-of-the-guest"
	refuse := func(code codes.Code, reason nodev1.InspectReason) error {
		st, err := status.New(code, planted).WithDetails(&nodev1.InspectError{Reason: reason})
		if err != nil {
			t.Fatal(err)
		}
		return st.Err()
	}
	const (
		none    = nodev1.InspectReason_INSPECT_REASON_UNSPECIFIED
		unknown = nodev1.InspectReason_INSPECT_REASON_UNKNOWN_INSPECTOR
		noPath  = nodev1.InspectReason_INSPECT_REASON_NO_SUCH_PATH
		base    = nodev1.InspectReason_INSPECT_REASON_BASE_IMAGE_FILE
		symlink = nodev1.InspectReason_INSPECT_REASON_IS_SYMLINK
	)
	for _, tt := range []struct {
		name   string
		err    error
		offset uint64
		header bool
		want   codes.Code
		reason nodev1.InspectReason
	}{
		{name: "symlink", err: refuse(codes.FailedPrecondition, symlink), want: codes.FailedPrecondition, reason: symlink},
		{name: "base", err: refuse(codes.FailedPrecondition, base), want: codes.FailedPrecondition, reason: base},
		{name: "no path", err: refuse(codes.NotFound, noPath), want: codes.NotFound, reason: noPath},
		{name: "another kind", err: status.Error(codes.InvalidArgument, planted), want: codes.InvalidArgument},
		{name: "past the end", err: status.Error(codes.OutOfRange, planted), offset: 9, want: codes.OutOfRange},
		{name: "past the end of nothing", err: status.Error(codes.OutOfRange, planted), want: codes.Internal},
		{name: "old image", err: status.Error(codes.Unimplemented, planted), want: codes.Unimplemented},
		{name: "unknown inspector", err: refuse(codes.NotFound, unknown), want: codes.Internal},
		{name: "swapped reason", err: refuse(codes.NotFound, symlink), want: codes.Internal},
		{name: "no reason", err: refuse(codes.FailedPrecondition, none), want: codes.Internal},
		{name: "permission", err: status.Error(codes.PermissionDenied, planted), want: codes.Internal},
		{name: "after the header", err: refuse(codes.NotFound, noPath), header: true, want: codes.Internal},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newInspectorEnv(t, inspectorOptions{})
			e.guest.setRead(func(_ *guestv1.ReadRequest, s grpc.ServerStreamingServer[nodev1.InspectReadResponse]) error {
				if tt.header {
					if err := s.Send(inspectorHeader(inspectorFileHeader(4))); err != nil {
						return err
					}
				}
				return tt.err
			})
			e.mustOpen(t, "i1")
			_, err := e.read(t.Context(), &nodev1.InspectReadRequest{InspectorId: "i1", Path: "/f", Offset: tt.offset})
			if status.Code(err) != tt.want || strings.Contains(err.Error(), planted) {
				t.Errorf("InspectRead: %v, want %s without the guest's text", err, tt.want)
			}
			if got := inspectReasonOf(err); got != tt.reason {
				t.Errorf("reason %s, want %s", got, tt.reason)
			}
		})
	}
}

// TestInspectorReadRequests: a bad path is refused before anything else, an
// unknown inspector is NOT_FOUND, and neither reaches the guest.
func TestInspectorReadRequests(t *testing.T) {
	e := newInspectorEnv(t, inspectorOptions{})
	e.guest.setRead(func(*guestv1.ReadRequest, grpc.ServerStreamingServer[nodev1.InspectReadResponse]) error {
		t.Error("the guest was called")
		return nil
	})
	e.mustOpen(t, "i1")
	for _, p := range []string{"", "a", "/a/", "/a//b", "/./a", "/a/..", "/a\x00", "/" + strings.Repeat("p", 4096)} {
		if _, err := e.read(t.Context(), &nodev1.InspectReadRequest{InspectorId: "i1", Path: p}); status.Code(err) != codes.InvalidArgument {
			t.Errorf("path %.20q: %v, want INVALID_ARGUMENT", p, err)
		}
	}
	_, err := e.read(t.Context(), &nodev1.InspectReadRequest{InspectorId: "other", Path: "/a"})
	wantUnknownInspector(t, err)
}

// TestInspectorReadCloseEndsCall: a read in flight ends with UNAVAILABLE when
// its inspector is closed.
func TestInspectorReadCloseEndsCall(t *testing.T) {
	e := newInspectorEnv(t, inspectorOptions{})
	started := make(chan struct{})
	e.guest.setRead(func(_ *guestv1.ReadRequest, s grpc.ServerStreamingServer[nodev1.InspectReadResponse]) error {
		if err := s.Send(inspectorHeader(inspectorFileHeader(4))); err != nil {
			return err
		}
		close(started)
		<-s.Context().Done()
		return s.Context().Err()
	})
	e.mustOpen(t, "i1")
	done := make(chan error, 1)
	go func() {
		_, err := e.read(t.Context(), &nodev1.InspectReadRequest{InspectorId: "i1", Path: "/f"})
		done <- err
	}()
	<-started
	if err := e.shut(t.Context(), "i1"); err != nil {
		t.Fatal(err)
	}
	if err := <-done; status.Code(err) != codes.Unavailable {
		t.Errorf("the call: %v, want UNAVAILABLE", err)
	}
	e.wantNothingLeft(t)
}

// TestInspectorReadChunkSize: a data message of exactly 1 MiB passes.
func TestInspectorReadChunkSize(t *testing.T) {
	e := newInspectorEnv(t, inspectorOptions{})
	data := bytes.Repeat([]byte("x"), 1<<20)
	e.guest.setRead(func(_ *guestv1.ReadRequest, s grpc.ServerStreamingServer[nodev1.InspectReadResponse]) error {
		if err := s.Send(inspectorHeader(inspectorFileHeader(1 << 20))); err != nil {
			return err
		}
		return s.Send(inspectorData(string(data)))
	})
	e.mustOpen(t, "i1")
	sent, err := e.read(t.Context(), &nodev1.InspectReadRequest{InspectorId: "i1", Path: "/f"})
	if err != nil || len(sent) != 2 || !bytes.Equal(sent[1].GetData(), data) {
		t.Errorf("%d messages, %v", len(sent), err)
	}
}
