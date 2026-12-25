package guest

import (
	"context"
	"errors"
	"math"
	"os"
	"slices"
	"strings"
	"unicode/utf8"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	// maxInspectTreeEntries is the largest TreeRequest.max_entries.
	maxInspectTreeEntries = 1_000_000
	// maxInspectPathBytes bounds an inspector path and a link target.
	maxInspectPathBytes = 4096
)

// registerInspector registers what an inspector's guest serves: Guest.Ping,
// for readiness, and the Inspector service over the two mounted disks. Every
// other RPC is UNIMPLEMENTED.
func registerInspector(srv grpc.ServiceRegistrar, version, baseDir, snapDir string) {
	guestv1.RegisterGuestServer(srv, inspectPing{version: version})
	guestv1.RegisterInspectorServer(srv, &inspectService{baseDir: baseDir, snapDir: snapDir})
}

// inspectPing answers Ping and nothing else.
type inspectPing struct {
	guestv1.UnimplementedGuestServer
	version string
}

func (p inspectPing) Ping(context.Context, *guestv1.PingRequest) (*guestv1.PingResponse, error) {
	return &guestv1.PingResponse{Version: p.version}, nil
}

// inspectService is guestv1.Inspector over a snapshot mounted at snapDir and
// its base image mounted at baseDir. Its errors never name a path of the
// snapshot.
type inspectService struct {
	guestv1.UnimplementedInspectorServer
	baseDir, snapDir string
}

// Tree implements guestv1.InspectorServer.
func (s *inspectService) Tree(req *guestv1.TreeRequest, stream grpc.ServerStreamingServer[nodev1.InspectTreeResponse]) error {
	limit := req.GetMaxEntries()
	if limit == 0 || limit > maxInspectTreeEntries {
		return status.Errorf(codes.InvalidArgument, "max_entries %d is not in 1..%d", limit, maxInspectTreeEntries)
	}
	snap, err := openInspectDir(unix.AT_FDCWD, s.snapDir)
	if err != nil {
		return status.Errorf(codes.Internal, "open the snapshot: %v", err)
	}
	defer snap.Close()
	base, err := openInspectDir(unix.AT_FDCWD, s.baseDir)
	if err != nil {
		return status.Errorf(codes.Internal, "open the base: %v", err)
	}
	defer base.Close()
	w := inspectWalk{
		ctx:   stream.Context(),
		limit: uint64(limit),
		sum:   &nodev1.InspectSummary{},
		open:  openInspectDir,
		send: func(e *nodev1.InspectEntry) error {
			return stream.Send(&nodev1.InspectTreeResponse{Part: &nodev1.InspectTreeResponse_Entry{Entry: e}})
		},
	}
	switch err := w.dir(snap, base, ""); {
	case errors.Is(err, errInspectLimit):
		w.sum.Truncated = true
	case w.ctx.Err() != nil:
		return status.FromContextError(w.ctx.Err()).Err()
	case err != nil:
		if _, ok := status.FromError(err); ok {
			return err // the stream's
		}
		return status.Errorf(codes.Internal, "walk: %v", err)
	}
	return stream.Send(&nodev1.InspectTreeResponse{Part: &nodev1.InspectTreeResponse_Summary{Summary: w.sum}})
}

// errInspectLimit ends a walk that found one more entry than it may send.
var errInspectLimit = errors.New("max_entries reached")

// openInspectDir opens the directory name under parent. It never follows a
// symlink at name.
func openInspectDir(parent int, name string) (*os.File, error) {
	fd, err := unix.Openat(parent, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), "inspected directory"), nil
}

// inspectWalk is one walk of a Tree or Read call. It walks the snapshot and its
// base in step, a directory descriptor on each side, so no path is ever
// resolved twice and no symlink is followed.
type inspectWalk struct {
	ctx   context.Context
	limit uint64
	sum   *nodev1.InspectSummary
	open  func(parent int, name string) (*os.File, error)
	// Each entry goes to visit, with the directory of the snapshot that holds
	// it and its name there, or, without visit, to send.
	send  func(*nodev1.InspectEntry) error
	visit func(w *inspectWalk, dir *os.File, name string, e *nodev1.InspectEntry) error
	// way holds the open directories of the snapshot between the one the walk
	// began in, not included, and the entry.
	way []*os.File
}

// dir walks one directory of the snapshot, whose path is prefix ("" for the
// root). base is the same directory of the base image, nil when that has none:
// everything below is user data then.
func (w *inspectWalk) dir(snap, base *os.File, prefix string) error {
	names, err := snap.Readdirnames(-1)
	if err != nil {
		w.sum.Unreadable++
		return nil
	}
	slices.Sort(names)
	// A damaged directory can hold a name twice; both mean the same entry.
	for _, name := range slices.Compact(names) {
		if err := w.ctx.Err(); err != nil {
			return err
		}
		if err := w.entry(snap, base, prefix, name); err != nil {
			return err
		}
	}
	return nil
}

func (w *inspectWalk) entry(snap, base *os.File, prefix, name string) error {
	p := prefix + "/" + name
	if len(p) > maxInspectPathBytes || !inspectText(name) {
		w.sum.SkippedOther++ // a directory too: none of its paths could be sent
		return nil
	}
	var st unix.Stat_t
	if err := unix.Fstatat(int(snap.Fd()), name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		// A damaged inode: nobody can tell what it was.
		w.sum.Unreadable++
		return nil
	}
	kind := st.Mode & unix.S_IFMT
	switch kind {
	case unix.S_IFDIR:
		return w.enter(snap, base, p, name)
	case unix.S_IFREG, unix.S_IFLNK:
	default:
		w.sum.SkippedOther++
		return nil
	}
	same, err := inspectSame(base, name, &st)
	if err != nil {
		return err
	}
	if same {
		w.sum.SkippedBase++
		return nil
	}
	e := &nodev1.InspectEntry{
		Path:        p,
		Kind:        nodev1.EntryKind_ENTRY_KIND_FILE,
		MtimeUnixNs: st.Mtim.Nano(),
		CtimeUnixNs: st.Ctim.Nano(),
		Mode:        st.Mode & 0o7777,
	}
	if kind == unix.S_IFLNK {
		target, ok := inspectTarget(int(snap.Fd()), name)
		if !ok {
			w.sum.SkippedOther++
			return nil
		}
		e.Kind, e.LinkTarget, e.Size = nodev1.EntryKind_ENTRY_KIND_SYMLINK, target, uint64(len(target))
	} else {
		if st.Size < 0 {
			w.sum.SkippedOther++
			return nil
		}
		e.Size = uint64(st.Size)
	}
	if w.sum.FileCount == w.limit {
		return errInspectLimit
	}
	if w.visit != nil {
		err = w.visit(w, snap, name, e)
	} else {
		err = w.send(e)
	}
	if err != nil {
		return err
	}
	w.sum.FileCount++
	if e.Kind == nodev1.EntryKind_ENTRY_KIND_FILE {
		// The sizes are what the disk says: their sum stops at the top, as
		// the node's own does.
		if e.Size > math.MaxUint64-w.sum.TotalBytes {
			w.sum.TotalBytes = math.MaxUint64
		} else {
			w.sum.TotalBytes += e.Size
		}
	}
	return nil
}

// enter walks the directory name, whose path is p.
func (w *inspectWalk) enter(snap, base *os.File, p, name string) error {
	sub, err := w.open(int(snap.Fd()), name)
	if err != nil {
		w.sum.Unreadable++
		return nil
	}
	defer sub.Close()
	below, err := openInspectBase(base, name)
	if err != nil {
		return err
	}
	defer below.Close() // fine for nil
	w.way = append(w.way, sub)
	defer func() { w.way = w.way[:len(w.way)-1] }()
	return w.dir(sub, below, p)
}

// openInspectBase opens the directory name of the base's directory base, or
// returns nil when the base has none.
func openInspectBase(base *os.File, name string) (*os.File, error) {
	if base == nil {
		return nil, nil
	}
	below, err := openInspectDir(int(base.Fd()), name)
	if err == nil {
		return below, nil
	}
	if inspectAbsent(err) {
		return nil, nil
	}
	return nil, errors.Join(errInspectBase, err)
}

// errInspectBase: the base image cannot be read, so nothing can be said about
// what is base.
var errInspectBase = errors.New("read the base image")

// inspectAbsent reports an error that says the base has no such directory.
func inspectAbsent(err error) bool {
	return errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ENOTDIR) || errors.Is(err, unix.ELOOP)
}

// inspectSame is the contract's base rule: base holds name with the same type,
// inode number, size, modification and change time and mode. Only an untouched
// file has the same change time: it cannot be set, and every write moves it.
func inspectSame(base *os.File, name string, st *unix.Stat_t) (bool, error) {
	if base == nil {
		return false, nil
	}
	var b unix.Stat_t
	if err := unix.Fstatat(int(base.Fd()), name, &b, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if inspectAbsent(err) {
			return false, nil
		}
		return false, errors.Join(errInspectBase, err)
	}
	return b.Mode == st.Mode && b.Ino == st.Ino && b.Size == st.Size && b.Mtim == st.Mtim && b.Ctim == st.Ctim, nil
}

// inspectTarget reads a symlink's target; false when it cannot be sent.
func inspectTarget(dir int, name string) (string, bool) {
	buf := make([]byte, maxInspectPathBytes+1)
	n, err := unix.Readlinkat(dir, name, buf)
	if err != nil || n <= 0 || n > maxInspectPathBytes {
		return "", false
	}
	target := string(buf[:n])
	return target, inspectText(target)
}

// inspectText reports whether s can be sent as a string of the contract.
func inspectText(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}
