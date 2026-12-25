package guest

import (
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"strings"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// maxInspectChunk is the largest data message of a Read.
const maxInspectChunk = 1 << 20

// Read implements guestv1.InspectorServer: nodev1.Node.InspectRead without the
// inspector's id.
func (s *inspectService) Read(req *guestv1.ReadRequest, stream grpc.ServerStreamingServer[nodev1.InspectReadResponse]) error {
	p := req.GetPath()
	if !strings.HasPrefix(p, "/") || len(p) > maxInspectPathBytes || path.Clean(p) != p || !inspectText(p) {
		return status.Error(codes.InvalidArgument, "the path is not a clean absolute path")
	}
	r := inspectReader{ctx: stream.Context(), path: p, offset: req.GetOffset(), length: req.GetLength(), send: stream.Send}
	err := r.read(s.snapDir, s.baseDir)
	if r.ctx.Err() != nil {
		return status.FromContextError(r.ctx.Err()).Err()
	}
	if _, ok := status.FromError(err); ok {
		return err // nil, one of the contract's, or the stream's
	}
	return status.Errorf(codes.Internal, "read: %v", err)
}

// inspectReader is one Read call.
type inspectReader struct {
	ctx            context.Context
	path           string
	offset, length uint64
	send           func(*nodev1.InspectReadResponse) error
}

// inspectRefusal is an error with a reason of the contract.
func inspectRefusal(code codes.Code, reason nodev1.InspectReason, text string) error {
	st, err := status.New(code, text).WithDetails(&nodev1.InspectError{Reason: reason})
	if err != nil {
		return fmt.Errorf("inspect error detail: %w", err)
	}
	return st.Err()
}

// read goes to the path in the snapshot and in its base in step, a directory
// descriptor on each side, so that no symlink is followed.
func (r *inspectReader) read(snapDir, baseDir string) error {
	snap, err := openInspectDir(unix.AT_FDCWD, snapDir)
	if err != nil {
		return fmt.Errorf("open the snapshot: %w", err)
	}
	defer func() { snap.Close() }()
	base, err := openInspectDir(unix.AT_FDCWD, baseDir)
	if err != nil {
		return errors.Join(errInspectBase, err)
	}
	defer func() { base.Close() }() // nil once the base has no such directory

	if r.path == "/" {
		return r.directory(snap, base)
	}
	names := strings.Split(r.path[1:], "/")
	for i, name := range names {
		var st unix.Stat_t
		err := unix.Fstatat(int(snap.Fd()), name, &st, unix.AT_SYMLINK_NOFOLLOW)
		switch {
		case errors.Is(err, unix.ENOENT), errors.Is(err, unix.ENAMETOOLONG):
			return errInspectNoPath()
		case err != nil:
			return err
		}
		last := i == len(names)-1
		switch kind := st.Mode & unix.S_IFMT; {
		case kind == unix.S_IFLNK:
			return inspectRefusal(codes.FailedPrecondition, nodev1.InspectReason_INSPECT_REASON_IS_SYMLINK, "the path is a symlink or leads through one")
		case kind == unix.S_IFDIR:
		case !last:
			return errInspectNoPath()
		case kind == unix.S_IFREG:
			return r.file(snap, base, name)
		default:
			return status.Error(codes.InvalidArgument, "the path is neither a regular file nor a directory")
		}
		sub, err := openInspectDir(int(snap.Fd()), name)
		if err != nil {
			return err
		}
		snap.Close()
		snap = sub
		below, err := openInspectBase(base, name)
		if err != nil {
			return err
		}
		base.Close()
		base = below
	}
	return r.directory(snap, base)
}

func errInspectNoPath() error {
	return inspectRefusal(codes.NotFound, nodev1.InspectReason_INSPECT_REASON_NO_SUCH_PATH, "no such path")
}

// header sends the header, the first message.
func (r *inspectReader) header(st *unix.Stat_t, h *nodev1.InspectReadHeader) error {
	h.Info.Path, h.Info.Name = r.path, path.Base(r.path)
	h.Info.Mode = st.Mode & 0o7777
	h.Info.ModifiedAtUnixMs = time.Unix(st.Mtim.Unix()).UnixMilli()
	return r.send(&nodev1.InspectReadResponse{Part: &nodev1.InspectReadResponse_Header{Header: h}})
}

// file sends the regular file name of the directory snap.
func (r *inspectReader) file(snap, base *os.File, name string) error {
	f, st, err := openInspectFile(snap, name)
	if err != nil {
		return err
	}
	defer f.Close()
	same, err := inspectSame(base, name, st)
	if err != nil {
		return err
	}
	if same {
		return inspectRefusal(codes.FailedPrecondition, nodev1.InspectReason_INSPECT_REASON_BASE_IMAGE_FILE, "the file is an unchanged one of the base image")
	}
	size := uint64(st.Size)
	if r.offset > size {
		return status.Errorf(codes.OutOfRange, "offset %d is past the end of the file (%d bytes)", r.offset, size)
	}
	if err := r.header(st, &nodev1.InspectReadHeader{
		Info:      &nodev1.FileInfo{Type: nodev1.FileType_FILE_TYPE_REGULAR, Size: st.Size},
		FileCount: 1, TotalBytes: size,
	}); err != nil {
		return err
	}
	left := size - r.offset
	if r.length > 0 {
		left = min(left, r.length)
	}
	out := inspectChunks{send: r.send}
	if err := inspectCopy(&out, f, int64(r.offset), int64(left)); err != nil {
		return err
	}
	return out.flush()
}

// openInspectFile opens the regular file name in dir.
func openInspectFile(dir *os.File, name string) (*os.File, *unix.Stat_t, error) {
	fd, err := unix.Openat(int(dir.Fd()), name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, nil, err
	}
	f := os.NewFile(uintptr(fd), "inspected file")
	var st unix.Stat_t
	err = unix.Fstat(fd, &st)
	if err == nil && (st.Mode&unix.S_IFMT != unix.S_IFREG || st.Size < 0) {
		err = errors.New("a damaged file")
	}
	if err != nil {
		f.Close()
		return nil, nil, err
	}
	return f, &st, nil
}

// inspectCopy copies exactly n bytes of f from off.
func inspectCopy(w io.Writer, f *os.File, off, n int64) error {
	got, err := io.Copy(w, io.NewSectionReader(f, off, n))
	if err == nil && got != n {
		err = io.ErrUnexpectedEOF
	}
	return err
}

// directory sends the user data below the directory snap as a tar archive. It
// walks twice: the header, which comes first, counts what the archive holds. A
// directory below that can't be read is left out, as in Tree, whose summary
// counts it.
func (r *inspectReader) directory(snap, base *os.File) error {
	if r.offset != 0 || r.length != 0 {
		return status.Error(codes.InvalidArgument, "offset and length are for a regular file")
	}
	var st unix.Stat_t
	if err := unix.Fstat(int(snap.Fd()), &st); err != nil {
		return err
	}
	walk := func(visit func(w *inspectWalk, dir *os.File, name string, e *nodev1.InspectEntry) error) (*nodev1.InspectSummary, error) {
		// The descriptors keep their place in the directory between walks.
		for _, d := range []*os.File{snap, base} {
			if d == nil {
				continue
			}
			if _, err := d.Seek(0, io.SeekStart); err != nil {
				return nil, err
			}
		}
		w := inspectWalk{ctx: r.ctx, limit: math.MaxUint64, sum: &nodev1.InspectSummary{}, open: openInspectDir, visit: visit}
		return w.sum, w.dir(snap, base, strings.TrimSuffix(r.path, "/"))
	}
	count, err := walk(func(*inspectWalk, *os.File, string, *nodev1.InspectEntry) error { return nil })
	if err != nil {
		return err
	}
	if err := r.header(&st, &nodev1.InspectReadHeader{
		Info:      &nodev1.FileInfo{Type: nodev1.FileType_FILE_TYPE_DIRECTORY, Size: int64(min(count.GetTotalBytes(), math.MaxInt64))},
		FileCount: count.GetFileCount(), TotalBytes: count.GetTotalBytes(), SkippedBase: count.GetSkippedBase(),
	}); err != nil {
		return err
	}
	out := inspectChunks{send: r.send}
	t := inspectTar{root: strings.TrimSuffix(r.path, "/"), w: tar.NewWriter(&out)}
	sent, err := walk(t.add)
	if err != nil {
		return err
	}
	if sent.GetFileCount() != count.GetFileCount() || sent.GetTotalBytes() != count.GetTotalBytes() || sent.GetSkippedBase() != count.GetSkippedBase() {
		return errors.New("the disk gave another tree at the second look")
	}
	if err := t.w.Close(); err != nil {
		return err
	}
	return out.flush()
}

// inspectTar writes the entries of a walk to a tar archive, with names relative
// to root.
type inspectTar struct {
	root string // "" for the root of the disk
	w    *tar.Writer
	last string // the directory of the entry before
}

// add is inspectWalk.visit.
func (t *inspectTar) add(w *inspectWalk, dir *os.File, name string, e *nodev1.InspectEntry) error {
	// The directories on the way that have no entry yet. The walk is depth
	// first, so one has an entry if the last file was below it.
	p := t.root
	for i, part := range strings.Split(strings.TrimPrefix(e.GetPath(), t.root+"/"), "/")[:len(w.way)] {
		p += "/" + part
		if t.last == p || strings.HasPrefix(t.last, p+"/") {
			continue
		}
		var st unix.Stat_t
		if err := unix.Fstat(int(w.way[i].Fd()), &st); err != nil {
			return err
		}
		if err := t.header(p+"/", tar.TypeDir, "", 0, &st); err != nil {
			return err
		}
	}
	t.last = path.Dir(e.GetPath())
	if e.GetKind() == nodev1.EntryKind_ENTRY_KIND_SYMLINK {
		var st unix.Stat_t
		if err := unix.Fstatat(int(dir.Fd()), name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return err
		}
		return t.header(e.GetPath(), tar.TypeSymlink, e.GetLinkTarget(), 0, &st)
	}
	f, st, err := openInspectFile(dir, name)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := t.header(e.GetPath(), tar.TypeReg, "", st.Size, st); err != nil {
		return err
	}
	return inspectCopy(t.w, f, 0, st.Size)
}

func (t *inspectTar) header(p string, kind byte, target string, size int64, st *unix.Stat_t) error {
	return t.w.WriteHeader(&tar.Header{
		Typeflag: kind,
		Name:     strings.TrimPrefix(p, t.root+"/"),
		Linkname: target,
		Size:     size,
		Mode:     int64(st.Mode & 0o7777),
		Uid:      int(st.Uid),
		Gid:      int(st.Gid),
		ModTime:  time.Unix(st.Mtim.Unix()),
		Format:   tar.FormatPAX,
	})
}

// inspectChunks sends what is written to it as data messages of
// maxInspectChunk, the last one smaller.
type inspectChunks struct {
	send func(*nodev1.InspectReadResponse) error
	buf  []byte
}

// Write implements io.Writer.
func (c *inspectChunks) Write(p []byte) (int, error) {
	n := len(p)
	for len(p) > 0 {
		if c.buf == nil {
			c.buf = make([]byte, 0, maxInspectChunk)
		}
		k := min(len(p), maxInspectChunk-len(c.buf))
		c.buf = append(c.buf, p[:k]...)
		p = p[k:]
		if len(c.buf) == maxInspectChunk {
			if err := c.flush(); err != nil {
				return n - len(p), err
			}
		}
	}
	return n, nil
}

// flush sends what is left. The message keeps the buffer.
func (c *inspectChunks) flush() error {
	if len(c.buf) == 0 {
		return nil
	}
	data := c.buf
	c.buf = nil
	return c.send(&nodev1.InspectReadResponse{Part: &nodev1.InspectReadResponse_Data{Data: data}})
}
