package guest

import (
	"context"
	"errors"
	"io"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// inspectTrees is a base image and a snapshot over it, as two directories. An
// untouched base file is a hard link: the same inode, size, times and mode.
type inspectTrees struct {
	t          *testing.T
	base, snap string
}

func newInspectTrees(t *testing.T) inspectTrees {
	dir := t.TempDir()
	tr := inspectTrees{t: t, base: filepath.Join(dir, "base"), snap: filepath.Join(dir, "snap")}
	for _, d := range []string{tr.base, tr.snap} {
		if err := os.Mkdir(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return tr
}

func (tr inspectTrees) must(err error) {
	tr.t.Helper()
	if err != nil {
		tr.t.Fatal(err)
	}
}

// write creates root/name and its directories.
func (tr inspectTrees) write(root, name, data string) {
	tr.t.Helper()
	p := filepath.Join(root, name)
	tr.must(os.MkdirAll(filepath.Dir(p), 0o755))
	tr.must(os.WriteFile(p, []byte(data), 0o644))
}

// keep makes name of the snapshot the untouched file name of the base.
func (tr inspectTrees) keep(name string) {
	tr.t.Helper()
	p := filepath.Join(tr.snap, name)
	tr.must(os.MkdirAll(filepath.Dir(p), 0o755))
	tr.must(os.Link(filepath.Join(tr.base, name), p))
}

// inspectDial serves an inspector over tr and returns a connection to it.
func inspectDial(t *testing.T, tr inspectTrees) *grpc.ClientConn {
	t.Helper()
	ln := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	registerInspector(srv, "v-test", tr.base, tr.snap)
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///inspector", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return ln.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

// inspectTree runs Tree and returns its entries and its summary, which must be
// the last message.
func inspectTree(t *testing.T, conn *grpc.ClientConn, limit uint32) ([]*nodev1.InspectEntry, *nodev1.InspectSummary, error) {
	t.Helper()
	stream, err := guestv1.NewInspectorClient(conn).Tree(t.Context(), &guestv1.TreeRequest{MaxEntries: limit})
	if err != nil {
		return nil, nil, err
	}
	var entries []*nodev1.InspectEntry
	var sum *nodev1.InspectSummary
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return entries, sum, nil
		}
		if err != nil {
			return nil, nil, err
		}
		if sum != nil {
			t.Fatal("a message after the summary")
		}
		if sum = msg.GetSummary(); sum == nil {
			entries = append(entries, msg.GetEntry())
		}
	}
}

func inspectPaths(entries []*nodev1.InspectEntry) []string {
	var out []string
	for _, e := range entries {
		out = append(out, e.GetPath())
	}
	return out
}

// TestInspectTreeWalk: the walk sends what is not base, depth first and in
// byte order, never follows a symlink on either side, and counts the rest.
func TestInspectTreeWalk(t *testing.T) {
	tr := newInspectTrees(t)
	tr.write(tr.base, "etc/passwd", "root")
	tr.write(tr.base, "etc/hosts", "localhost")
	tr.write(tr.base, "bin/tool", "tool")
	tr.must(os.Symlink("tool", filepath.Join(tr.base, "bin/link")))
	tr.write(tr.base, "deleted", "gone from the snapshot")
	tr.write(tr.base, "swapped", "a file in the base")
	tr.must(os.Symlink("etc", filepath.Join(tr.base, "alias")))

	tr.keep("etc/passwd")
	tr.keep("bin/tool")
	tr.keep("bin/link")
	tr.write(tr.snap, "etc/hosts", "localhost") // the same bytes, another inode
	tr.write(tr.snap, "new", "12345")
	tr.write(tr.snap, "a/c", "c")
	tr.write(tr.snap, "a-b", "")
	tr.write(tr.snap, "swapped/x", "x")
	tr.must(os.Mkdir(filepath.Join(tr.snap, "alias"), 0o755))
	tr.must(os.Link(filepath.Join(tr.base, "etc/passwd"), filepath.Join(tr.snap, "alias/passwd")))
	tr.must(os.Symlink("/no/where", filepath.Join(tr.snap, "sl")))
	tr.must(os.Mkdir(filepath.Join(tr.snap, "empty"), 0o755))
	tr.must(unix.Mkfifo(filepath.Join(tr.snap, "fifo"), 0o600))
	tr.write(tr.snap, "bad\xff", "")
	tr.write(tr.snap, "bad\xfe/inside", "")
	tr.must(os.Chmod(filepath.Join(tr.snap, "new"), 0o751|os.ModeSetuid))

	entries, sum, err := inspectTree(t, inspectDial(t, tr), 1000)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"/a/c", "/a-b", "/alias/passwd", "/etc/hosts", "/new", "/sl", "/swapped/x"}
	if got := inspectPaths(entries); !slices.Equal(got, want) {
		t.Fatalf("entries %q, want %q", got, want)
	}
	if sum.GetFileCount() != 7 || sum.GetTotalBytes() != 1+4+9+5+1 || sum.GetSkippedBase() != 3 ||
		sum.GetSkippedOther() != 3 || sum.GetUnreadable() != 0 || sum.GetTruncated() {
		t.Errorf("summary %v", sum)
	}
	var st unix.Stat_t
	tr.must(unix.Lstat(filepath.Join(tr.snap, "new"), &st))
	file, link := entries[4], entries[5]
	if file.GetKind() != nodev1.EntryKind_ENTRY_KIND_FILE || file.GetSize() != 5 || file.GetMode() != 0o4751 || file.GetLinkTarget() != "" ||
		file.GetMtimeUnixNs() != st.Mtim.Nano() || file.GetCtimeUnixNs() != st.Ctim.Nano() || file.GetSystem() {
		t.Errorf("file entry %v", file)
	}
	if link.GetKind() != nodev1.EntryKind_ENTRY_KIND_SYMLINK || link.GetLinkTarget() != "/no/where" || link.GetSize() != 9 {
		t.Errorf("symlink entry %v", link)
	}
}

// TestInspectBaseRule: one differing field is enough to make a file user data.
func TestInspectBaseRule(t *testing.T) {
	tr := newInspectTrees(t)
	tr.write(tr.base, "f", "data")
	base, err := openInspectDir(unix.AT_FDCWD, tr.base)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	for _, tt := range []struct {
		name   string
		change func(*unix.Stat_t)
		want   bool
	}{
		{"untouched", func(*unix.Stat_t) {}, true},
		{"inode", func(st *unix.Stat_t) { st.Ino++ }, false},
		{"size", func(st *unix.Stat_t) { st.Size++ }, false},
		{"mtime", func(st *unix.Stat_t) { st.Mtim.Nsec ^= 1 }, false},
		{"ctime alone", func(st *unix.Stat_t) { st.Ctim.Nsec ^= 1 }, false},
		{"mode", func(st *unix.Stat_t) { st.Mode ^= 0o100 }, false},
		{"type", func(st *unix.Stat_t) { st.Mode = st.Mode&^unix.S_IFMT | unix.S_IFLNK }, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var st unix.Stat_t
			if err := unix.Fstatat(int(base.Fd()), "f", &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
				t.Fatal(err)
			}
			tt.change(&st)
			if got, err := inspectSame(base, "f", &st); err != nil || got != tt.want {
				t.Fatalf("inspectSame = %v, %v; want %v", got, err, tt.want)
			}
		})
	}
	var st unix.Stat_t
	if got, err := inspectSame(base, "missing", &st); got || err != nil {
		t.Errorf("a file the base has not: %v, %v", got, err)
	}
	if got, err := inspectSame(nil, "f", &st); got || err != nil {
		t.Errorf("a directory the base has not: %v, %v", got, err)
	}
}

// TestInspectTreeLimit: a tree of exactly max_entries is whole, one more entry
// makes it truncated.
func TestInspectTreeLimit(t *testing.T) {
	tr := newInspectTrees(t)
	for _, name := range []string{"a", "b", "c"} {
		tr.write(tr.snap, name, "1")
	}
	conn := inspectDial(t, tr)
	for _, tt := range []struct {
		limit     uint32
		want      int
		truncated bool
	}{{2, 2, true}, {3, 3, false}, {4, 3, false}} {
		entries, sum, err := inspectTree(t, conn, tt.limit)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != tt.want || sum.GetFileCount() != uint64(tt.want) || sum.GetTotalBytes() != uint64(tt.want) || sum.GetTruncated() != tt.truncated {
			t.Errorf("limit %d: %d entries, summary %v", tt.limit, len(entries), sum)
		}
	}
	for _, limit := range []uint32{0, 1_000_001} {
		if _, _, err := inspectTree(t, conn, limit); status.Code(err) != codes.InvalidArgument {
			t.Errorf("limit %d: %v, want INVALID_ARGUMENT", limit, err)
		}
	}
}

// TestInspectTreeLongPath: a path of 4096 bytes is sent, one more is counted.
func TestInspectTreeLongPath(t *testing.T) {
	tr := newInspectTrees(t)
	root, err := os.OpenRoot(tr.snap)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	dir := strings.Repeat(strings.Repeat("d", 250)+"/", 16) // 4016 bytes, without the leading slash
	tr.must(root.MkdirAll(strings.TrimSuffix(dir, "/"), 0o755))
	fits, over := dir+strings.Repeat("f", 79), dir+strings.Repeat("g", 80)
	for _, name := range []string{fits, over} {
		tr.must(root.WriteFile(name, nil, 0o644))
	}
	entries, sum, err := inspectTree(t, inspectDial(t, tr), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].GetPath() != "/"+fits || len(entries[0].GetPath()) != 4096 || sum.GetSkippedOther() != 1 {
		t.Fatalf("%d entries, summary %v", len(entries), sum)
	}
}

// TestInspectTreeUnreadable: a directory the guest cannot open is counted and
// left out; the walk goes on.
func TestInspectTreeUnreadable(t *testing.T) {
	tr := newInspectTrees(t)
	tr.write(tr.snap, "broken/x", "x")
	tr.write(tr.snap, "fine", "x")
	snap, err := openInspectDir(unix.AT_FDCWD, tr.snap)
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	var sent []*nodev1.InspectEntry
	w := inspectWalk{
		ctx: t.Context(), limit: 10, sum: &nodev1.InspectSummary{},
		send: func(e *nodev1.InspectEntry) error { sent = append(sent, e); return nil },
		open: func(parent int, name string) (*os.File, error) {
			if name == "broken" {
				return nil, unix.EIO
			}
			return openInspectDir(parent, name)
		},
	}
	if err := w.dir(snap, nil, ""); err != nil {
		t.Fatal(err)
	}
	if got := inspectPaths(sent); !slices.Equal(got, []string{"/fine"}) || w.sum.GetUnreadable() != 1 {
		t.Fatalf("sent %q, summary %v", got, w.sum)
	}
}

// TestInspectorServesOnlyItsRPCs: an inspector's guest answers Ping, Tree and
// Read; every other RPC of the agent is UNIMPLEMENTED. A sandbox's agent has no
// Inspector service at all.
func TestInspectorServesOnlyItsRPCs(t *testing.T) {
	conn := inspectDial(t, newInspectTrees(t))
	res, err := guestv1.NewGuestClient(conn).Ping(t.Context(), &guestv1.PingRequest{})
	if err != nil || res.GetVersion() != "v-test" {
		t.Fatalf("Ping = %v, %v", res, err)
	}
	service := "/" + guestv1.Guest_ServiceDesc.ServiceName + "/"
	for _, m := range guestv1.Guest_ServiceDesc.Methods {
		if m.MethodName == "Ping" {
			continue
		}
		if err := conn.Invoke(t.Context(), service+m.MethodName, &guestv1.PingRequest{}, &guestv1.PingResponse{}); status.Code(err) != codes.Unimplemented {
			t.Errorf("%s: %v, want UNIMPLEMENTED", m.MethodName, err)
		}
	}
	for _, s := range guestv1.Guest_ServiceDesc.Streams {
		stream, err := conn.NewStream(t.Context(), &s, service+s.StreamName)
		if err == nil {
			// Send errors only say that the stream ended; the status is Recv's.
			_ = stream.SendMsg(&guestv1.PingRequest{})
			_ = stream.CloseSend()
			err = stream.RecvMsg(&guestv1.PingResponse{})
		}
		if status.Code(err) != codes.Unimplemented {
			t.Errorf("%s: %v, want UNIMPLEMENTED", s.StreamName, err)
		}
	}
	if _, _, err := inspectRead(t, conn, &guestv1.ReadRequest{Path: "/"}); err != nil {
		t.Errorf("Read: %v", err)
	}

	sandbox := grpc.NewServer()
	(&Service{}).Register(sandbox)
	if _, ok := sandbox.GetServiceInfo()[guestv1.Inspector_ServiceDesc.ServiceName]; ok {
		t.Error("a sandbox's agent serves the Inspector service")
	}
}

// TestInspectorRequested: only PID 1 started as /init is an inspector.
func TestInspectorRequested(t *testing.T) {
	for _, tt := range []struct {
		pid  int
		args []string
		want bool
	}{
		{1, []string{"/init"}, true},
		{2, []string{"/init"}, false},
		{1, []string{"/usr/local/bin/bbraft-guest"}, false},
		{1, []string{"init"}, false},
		{1, nil, false},
	} {
		if got := inspectorRequested(tt.pid, tt.args); got != tt.want {
			t.Errorf("inspectorRequested(%d, %q) = %v", tt.pid, tt.args, got)
		}
	}
	if InspectorRequested() {
		t.Error("this test is no inspector")
	}
}

// TestLoadInspectModules: list order, a retry for a dependency the list has
// late, and an error for a module that never loads.
func TestLoadInspectModules(t *testing.T) {
	for _, tt := range []struct {
		name    string
		list    string
		errs    map[string][]error // the results of a module's loads, then nil
		want    []string
		wantErr string
	}{
		{name: "in order", list: "01-a.ko\n02-b.ko\n", want: []string{"01-a.ko", "02-b.ko"}},
		{name: "nothing to load", list: ""},
		{name: "loaded before", list: "01-a.ko\n", errs: map[string][]error{"01-a.ko": {unix.EEXIST}}, want: []string{"01-a.ko"}},
		{name: "dependency listed late", list: "01-a.ko\n02-b.ko\n", errs: map[string][]error{"01-a.ko": {unix.ENOENT}},
			want: []string{"01-a.ko", "02-b.ko", "01-a.ko"}},
		{name: "never loads", list: "01-a.ko\n", errs: map[string][]error{"01-a.ko": {unix.ENOEXEC, unix.ENOEXEC}},
			want: []string{"01-a.ko"}, wantErr: "load module 01-a.ko"},
		{name: "missing file", list: "03-none.ko\n", wantErr: "load module 03-none.ko"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			for _, name := range []string{"01-a.ko", "02-b.ko"} {
				if err := os.WriteFile(filepath.Join(dir, name), []byte("m"), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			list := filepath.Join(dir, "modules.list")
			if err := os.WriteFile(list, []byte(tt.list), 0o644); err != nil {
				t.Fatal(err)
			}
			var got []string
			err := loadInspectModules(list, dir, func(f *os.File) error {
				name := filepath.Base(f.Name())
				got = append(got, name)
				if errs := tt.errs[name]; len(errs) > 0 {
					tt.errs[name] = errs[1:]
					return errs[0]
				}
				return nil
			})
			if !slices.Equal(got, tt.want) {
				t.Errorf("loads %q, want %q", got, tt.want)
			}
			switch {
			case tt.wantErr == "" && err != nil:
				t.Fatal(err)
			case tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)):
				t.Fatalf("error %v, want one containing %q", err, tt.wantErr)
			}
		})
	}
	if err := loadInspectModules(filepath.Join(t.TempDir(), "none"), "", nil); err == nil {
		t.Error("a missing list was accepted")
	}
}

// TestFindInspectDisks: disks are told apart by serial, whatever the kernel
// named them, and only once their device node exists.
func TestFindInspectDisks(t *testing.T) {
	setup := func(t *testing.T, serials map[string]string, nodes ...string) (sys, dev string) {
		sys, dev = t.TempDir(), t.TempDir()
		for name, serial := range serials {
			if err := os.Mkdir(filepath.Join(sys, name), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(sys, name, "serial"), []byte(serial+"\n"), 0o444); err != nil {
				t.Fatal(err)
			}
		}
		for _, n := range nodes {
			if err := os.WriteFile(filepath.Join(dev, n), nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		return sys, dev
	}
	t.Run("swapped names", func(t *testing.T) {
		sys, dev := setup(t, map[string]string{"vda": "bbraft-snapshot", "vdb": "bbraft-base", "vdc": "other"}, "vda", "vdb", "vdc")
		got, err := findInspectDisks(sys, dev, 10*time.Second)
		want := map[string]string{"bbraft-base": filepath.Join(dev, "vdb"), "bbraft-snapshot": filepath.Join(dev, "vda")}
		if err != nil || !maps.Equal(got, want) {
			t.Fatalf("disks %v, %v; want %v", got, err, want)
		}
	})
	t.Run("one disk", func(t *testing.T) {
		sys, dev := setup(t, map[string]string{"vda": "bbraft-base"}, "vda")
		if got, err := findInspectDisks(sys, dev, 0); err == nil {
			t.Fatalf("found %v", got)
		}
	})
	t.Run("no device node", func(t *testing.T) {
		sys, dev := setup(t, map[string]string{"vda": "bbraft-base", "vdb": "bbraft-snapshot"}, "vda")
		if got, err := findInspectDisks(sys, dev, 0); err == nil {
			t.Fatalf("found %v", got)
		}
	})
}

// TestMountInspectDiskNeedsAReadOnlyDisk: what cannot say that it is read-only
// is never mounted.
func TestMountInspectDiskNeedsAReadOnlyDisk(t *testing.T) {
	file := filepath.Join(t.TempDir(), "disk")
	if err := os.WriteFile(file, make([]byte, 4096), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := mountInspectDisk(file, t.TempDir()); err == nil || !strings.Contains(err.Error(), "ask whether it is read-only") {
		t.Fatalf("mount of a regular file: %v", err)
	}
}
