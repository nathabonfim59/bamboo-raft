package guest

import (
	"archive/tar"
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// inspectRead runs Read and returns its header and data. The header must come
// first and once, and no data message may be empty or above 1 MiB.
func inspectRead(t *testing.T, conn *grpc.ClientConn, req *guestv1.ReadRequest) (*nodev1.InspectReadHeader, []byte, error) {
	t.Helper()
	stream, err := guestv1.NewInspectorClient(conn).Read(t.Context(), req)
	if err != nil {
		return nil, nil, err
	}
	var header *nodev1.InspectReadHeader
	var data []byte
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return header, data, nil
		}
		if err != nil {
			return header, data, err
		}
		h, b := msg.GetHeader(), msg.GetData()
		if (h != nil) != (header == nil) || h == nil && (len(b) == 0 || len(b) > 1<<20) {
			t.Fatalf("a message out of order: header %v, %d bytes", h, len(b))
		}
		if h != nil {
			header = h
		}
		data = append(data, b...)
	}
}

// inspectWantRefusal requires a code and a reason (UNSPECIFIED: no detail), and
// an error that does not name the path.
func inspectWantRefusal(t *testing.T, err error, code codes.Code, reason nodev1.InspectReason) {
	t.Helper()
	st := status.Convert(err)
	var got nodev1.InspectReason
	for _, d := range st.Details() {
		if d, ok := d.(*nodev1.InspectError); ok {
			got = d.GetReason()
		}
	}
	if st.Code() != code || got != reason || strings.Contains(st.Message(), "/") {
		t.Errorf("%v (reason %s), want %s with %s and no path", err, got, code, reason)
	}
}

// TestInspectReadFile: a file's header and every range of its bytes.
func TestInspectReadFile(t *testing.T) {
	tr := newInspectTrees(t)
	tr.write(tr.snap, "d/f", "0123456789")
	tr.write(tr.snap, "empty", "")
	file := filepath.Join(tr.snap, "d/f")
	tr.must(os.Chmod(file, 0o640|os.ModeSetgid))
	mtime := time.Date(2020, 2, 3, 4, 5, 6, 789e6, time.UTC)
	tr.must(os.Chtimes(file, mtime, mtime))
	conn := inspectDial(t, tr)
	for _, tt := range []struct {
		offset, length uint64
		want           string
	}{{0, 0, "0123456789"}, {3, 0, "3456789"}, {3, 4, "3456"}, {0, 10, "0123456789"}, {8, 100, "89"}, {10, 0, ""}, {10, 5, ""}, {1, 1<<64 - 1, "123456789"}} {
		h, data, err := inspectRead(t, conn, &guestv1.ReadRequest{Path: "/d/f", Offset: tt.offset, Length: tt.length})
		if err != nil || string(data) != tt.want {
			t.Errorf("offset %d, length %d: %q, %v; want %q", tt.offset, tt.length, data, err, tt.want)
			continue
		}
		info := h.GetInfo()
		if info.GetPath() != "/d/f" || info.GetName() != "f" || info.GetType() != nodev1.FileType_FILE_TYPE_REGULAR || info.GetSize() != 10 ||
			info.GetMode() != 0o2640 || info.GetIsSymlink() || info.GetModifiedAtUnixMs() != mtime.UnixMilli() ||
			h.GetFileCount() != 1 || h.GetTotalBytes() != 10 || h.GetSkippedBase() != 0 {
			t.Errorf("header %v", h)
		}
	}
	for _, tt := range []struct {
		path   string
		offset uint64
	}{{"/d/f", 11}, {"/d/f", 1<<64 - 1}, {"/empty", 1}} {
		h, _, err := inspectRead(t, conn, &guestv1.ReadRequest{Path: tt.path, Offset: tt.offset})
		if h != nil {
			t.Error("a header before OUT_OF_RANGE")
		}
		inspectWantRefusal(t, err, codes.OutOfRange, 0)
	}
	if h, data, err := inspectRead(t, conn, &guestv1.ReadRequest{Path: "/empty"}); err != nil || h.GetTotalBytes() != 0 || h.GetFileCount() != 1 || len(data) != 0 {
		t.Errorf("an empty file: %v, %q, %v", h, data, err)
	}
}

// TestInspectReadChunks: a file over several messages comes back whole.
func TestInspectReadChunks(t *testing.T) {
	tr := newInspectTrees(t)
	want := bytes.Repeat([]byte("0123456789abcdef7"), 150_000) // 2.4 MiB
	tr.write(tr.snap, "f", string(want))
	conn := inspectDial(t, tr)
	if _, data, err := inspectRead(t, conn, &guestv1.ReadRequest{Path: "/f"}); err != nil || !bytes.Equal(data, want) {
		t.Errorf("%d bytes, %v; want %d", len(data), err, len(want))
	}
	if _, data, err := inspectRead(t, conn, &guestv1.ReadRequest{Path: "/f", Offset: 5, Length: 1 << 20}); err != nil || !bytes.Equal(data, want[5:5+1<<20]) {
		t.Errorf("one full message: %d bytes, %v", len(data), err)
	}
}

// TestInspectReadRefusals: every refusal with its code and reason. A symlink
// comes first, wherever it is on the way and whatever is behind it.
func TestInspectReadRefusals(t *testing.T) {
	const (
		none    = nodev1.InspectReason_INSPECT_REASON_UNSPECIFIED
		noPath  = nodev1.InspectReason_INSPECT_REASON_NO_SUCH_PATH
		base    = nodev1.InspectReason_INSPECT_REASON_BASE_IMAGE_FILE
		symlink = nodev1.InspectReason_INSPECT_REASON_IS_SYMLINK
	)
	tr := newInspectTrees(t)
	tr.write(tr.base, "etc/hosts", "localhost")
	tr.keep("etc/hosts")
	tr.write(tr.snap, "real/f", "x")
	tr.must(os.Symlink("real", filepath.Join(tr.snap, "dirlink")))
	tr.must(os.Symlink("real/f", filepath.Join(tr.snap, "filelink")))
	tr.must(os.Symlink("/no/where", filepath.Join(tr.snap, "dangling")))
	tr.must(unix.Mkfifo(filepath.Join(tr.snap, "fifo"), 0o600))
	conn := inspectDial(t, tr)
	for _, tt := range []struct {
		name   string
		req    *guestv1.ReadRequest
		code   codes.Code
		reason nodev1.InspectReason
	}{
		{"a symlink to a file", &guestv1.ReadRequest{Path: "/filelink"}, codes.FailedPrecondition, symlink},
		{"a symlink to a directory", &guestv1.ReadRequest{Path: "/dirlink"}, codes.FailedPrecondition, symlink},
		{"a dangling symlink", &guestv1.ReadRequest{Path: "/dangling"}, codes.FailedPrecondition, symlink},
		{"through a symlink", &guestv1.ReadRequest{Path: "/dirlink/f"}, codes.FailedPrecondition, symlink},
		{"nothing behind a symlink", &guestv1.ReadRequest{Path: "/dirlink/none/x"}, codes.FailedPrecondition, symlink},
		{"a base file", &guestv1.ReadRequest{Path: "/etc/hosts"}, codes.FailedPrecondition, base},
		{"a base file past its end", &guestv1.ReadRequest{Path: "/etc/hosts", Offset: 99}, codes.FailedPrecondition, base},
		{"no such file", &guestv1.ReadRequest{Path: "/real/none"}, codes.NotFound, noPath},
		{"no such directory", &guestv1.ReadRequest{Path: "/none/f"}, codes.NotFound, noPath},
		{"below a file", &guestv1.ReadRequest{Path: "/real/f/x"}, codes.NotFound, noPath},
		{"a name too long", &guestv1.ReadRequest{Path: "/" + strings.Repeat("n", 300)}, codes.NotFound, noPath},
		{"a fifo", &guestv1.ReadRequest{Path: "/fifo"}, codes.InvalidArgument, none},
		{"a directory with an offset", &guestv1.ReadRequest{Path: "/real", Offset: 1}, codes.InvalidArgument, none},
		{"a directory with a length", &guestv1.ReadRequest{Path: "/", Length: 1}, codes.InvalidArgument, none},
		{"no path", &guestv1.ReadRequest{}, codes.InvalidArgument, none},
		{"a relative path", &guestv1.ReadRequest{Path: "real/f"}, codes.InvalidArgument, none},
		{"dots", &guestv1.ReadRequest{Path: "/real/../etc"}, codes.InvalidArgument, none},
		{"a trailing slash", &guestv1.ReadRequest{Path: "/real/"}, codes.InvalidArgument, none},
		{"NUL", &guestv1.ReadRequest{Path: "/a\x00"}, codes.InvalidArgument, none},
		{"too long", &guestv1.ReadRequest{Path: strings.Repeat("/p", 2049)}, codes.InvalidArgument, none},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h, _, err := inspectRead(t, conn, tt.req)
			if h != nil {
				t.Error("a header before a refusal")
			}
			inspectWantRefusal(t, err, tt.code, tt.reason)
		})
	}
}

// inspectTarNames lists an archive: name, type, size and link target, and
// checks that each entry is PAX without names of users.
func inspectTarNames(t *testing.T, data []byte) (names []string, contents map[string]string) {
	t.Helper()
	contents = map[string]string{}
	r := tar.NewReader(bytes.NewReader(data))
	for {
		h, err := r.Next()
		if errors.Is(err, io.EOF) {
			return names, contents
		}
		if err != nil {
			t.Fatalf("archive: %v", err)
		}
		if h.Uname != "" || h.Gname != "" || h.Uid != os.Getuid() {
			t.Errorf("%s: uid %d, names %q %q", h.Name, h.Uid, h.Uname, h.Gname)
		}
		line := h.Name
		if h.Typeflag == tar.TypeSymlink {
			line += " -> " + h.Linkname
		}
		names = append(names, line)
		b, err := io.ReadAll(r)
		if err != nil {
			t.Fatal(err)
		}
		contents[h.Name] = string(b)
	}
}

// TestInspectReadDirectory: an archive holds the user data in walk order, each
// directory on the way once and before its entries, and the header counts it.
func TestInspectReadDirectory(t *testing.T) {
	tr := newInspectTrees(t)
	tr.write(tr.base, "w/base", "base")
	tr.write(tr.base, "w/only/base", "base")
	tr.keep("w/base")
	tr.keep("w/only/base")
	tr.write(tr.snap, "w/a/b/one", "1")
	tr.write(tr.snap, "w/a/b/two", "22")
	tr.write(tr.snap, "w/a/c/three", "333")
	tr.write(tr.snap, "w/a-b", "")
	tr.write(tr.snap, "w/z", "zz")
	tr.write(tr.snap, "outside", "not below")
	tr.must(os.Mkdir(filepath.Join(tr.snap, "w/empty"), 0o755))
	tr.must(os.Symlink("../../outside", filepath.Join(tr.snap, "w/a/link")))
	tr.must(unix.Mkfifo(filepath.Join(tr.snap, "w/fifo"), 0o600))
	long := "w/" + strings.Repeat("l", 200) + "/" + strings.Repeat("ü", 100)
	tr.write(tr.snap, long, "long")
	mtime := time.Date(2021, 1, 2, 3, 4, 5, 123456789, time.UTC)
	tr.must(os.Chmod(filepath.Join(tr.snap, "w/z"), 0o751|os.ModeSetuid))
	tr.must(os.Chtimes(filepath.Join(tr.snap, "w/z"), mtime, mtime))
	tr.must(os.Chmod(filepath.Join(tr.snap, "w/a"), 0o711))
	conn := inspectDial(t, tr)

	h, data, err := inspectRead(t, conn, &guestv1.ReadRequest{Path: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	info := h.GetInfo()
	if info.GetPath() != "/w" || info.GetName() != "w" || info.GetType() != nodev1.FileType_FILE_TYPE_DIRECTORY || info.GetSize() != 12 ||
		h.GetFileCount() != 7 || h.GetTotalBytes() != 12 || h.GetSkippedBase() != 2 {
		t.Errorf("header %v", h)
	}
	names, contents := inspectTarNames(t, data)
	want := []string{"a/", "a/b/", "a/b/one", "a/b/two", "a/c/", "a/c/three", "a/link -> ../../outside", "a-b",
		strings.TrimSuffix(strings.TrimPrefix(long, "w/"), strings.Repeat("ü", 100)), strings.TrimPrefix(long, "w/"), "z"}
	if !slices.Equal(names, want) {
		t.Fatalf("archive\n%q\nwant\n%q", names, want)
	}
	if contents["a/b/two"] != "22" || contents["a/c/three"] != "333" || contents["z"] != "zz" {
		t.Errorf("contents %q", contents)
	}
	for r := tar.NewReader(bytes.NewReader(data)); ; {
		e, err := r.Next()
		if err != nil {
			break
		}
		if e.Name == "z" && (e.Mode != 0o4751 || !e.ModTime.Equal(mtime)) {
			t.Errorf("z: mode %o, time %s", e.Mode, e.ModTime)
		}
		if e.Name == "a/" && (e.Mode != 0o711 || e.Typeflag != tar.TypeDir) {
			t.Errorf("a/: mode %o, type %c", e.Mode, e.Typeflag)
		}
	}

	// From the root, the same files with their whole paths.
	h, data, err = inspectRead(t, conn, &guestv1.ReadRequest{Path: "/"})
	if err != nil {
		t.Fatal(err)
	}
	names, _ = inspectTarNames(t, data)
	if h.GetInfo().GetPath() != "/" || h.GetInfo().GetName() != "/" || h.GetFileCount() != 8 || names[0] != "outside" || names[1] != "w/" || names[2] != "w/a/" {
		t.Errorf("the root: %v, %q", h, names)
	}
}

// TestInspectReadNoUserData: a directory without user data is an archive
// without entries.
func TestInspectReadNoUserData(t *testing.T) {
	tr := newInspectTrees(t)
	tr.write(tr.base, "d/base", "base")
	tr.keep("d/base")
	h, data, err := inspectRead(t, inspectDial(t, tr), &guestv1.ReadRequest{Path: "/d"})
	if err != nil {
		t.Fatal(err)
	}
	if names, _ := inspectTarNames(t, data); len(names) != 0 || h.GetFileCount() != 0 || h.GetTotalBytes() != 0 || h.GetSkippedBase() != 1 {
		t.Errorf("header %v, entries %q", h, names)
	}
}
