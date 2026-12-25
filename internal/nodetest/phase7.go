package nodetest

// Phase 7 cases: the inspector (OpenInspector, CloseInspector, InspectTree,
// InspectRead), file search (SearchFiles, FindInFiles, ReplaceInFiles), and
// logins (RemoveSSHKeys, ApplyEnvironmentRequest.wipe_creator_logins), and
// the SSH ingress on request (SetSSHIngress, phase7_sshingress.go).
//
// Each group runs when Options.Phase7 demands it or when Info reports the
// capability; a demanded group the node does not support fails. The
// inspector cases need SnapshotVM (an object store); the wipe cases need
// Info.environment too.

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// Phase7 selects the Phase 7 case groups. A group also runs, without being
// selected, when the node's Info reports its capability.
type Phase7 struct {
	Inspector  bool // OpenInspector, CloseInspector, InspectTree, InspectRead
	FileSearch bool // SearchFiles, FindInFiles, ReplaceInFiles
	SSHKeys    bool // RemoveSSHKeys
	Wipe       bool // ApplyEnvironmentRequest.wipe_creator_logins
	SSHIngress bool // SetSSHIngress, VM.ssh_ingress_closed
	HostKernel bool // InfoResponse.host_kernel, vsock_kick_fix, ring_fills
}

// AllPhase7 returns a Phase7 that turns on every Phase 7 group.
func AllPhase7() Phase7 {
	return Phase7{Inspector: true, FileSearch: true, SSHKeys: true, Wipe: true, SSHIngress: true, HostKernel: true}
}

// BaseImageFile is a regular file that every image the suite runs against
// holds and no boot changes: the fake image has it (nodefake.FakeImageFiles),
// and so does the Ubuntu image.
const BaseImageFile = "/usr/bin/bash"

func (s *suite) runPhase7(t *testing.T) {
	info, err := s.c.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	p := s.opts.Phase7
	groups := []struct {
		name     string
		demanded bool
		capable  bool
		run      func(t *testing.T)
	}{
		{"Inspector", p.Inspector, info.Inspector, func(t *testing.T) { s.testInspector(t, info) }},
		{"FileSearch", p.FileSearch, info.FileSearch, s.testFileSearch},
		{"SSHKeys", p.SSHKeys, info.Logins, s.testRemoveSSHKeys},
		{"Wipe", p.Wipe, info.Logins && info.Environment, s.testWipe},
		{"SSHIngress", p.SSHIngress, info.SshIngress, func(t *testing.T) { s.testSSHIngress(t, info) }},
		{"HostKernel", p.HostKernel, info.HostKernel != "", func(t *testing.T) { s.testHostKernel(t, info) }},
	}
	if !info.SshIngress && !p.SSHIngress {
		// An old node: the call it does not know is UNIMPLEMENTED.
		t.Run("SSHIngressOld", s.testSSHIngressOld)
	}
	for _, g := range groups {
		if !g.demanded && !g.capable {
			continue
		}
		t.Run(g.name, func(t *testing.T) {
			if !g.capable {
				t.Fatalf("nodetest: Phase7.%s is demanded, but Info does not report it", g.name)
			}
			g.run(t)
		})
	}
}

// --- The inspector -------------------------------------------------------------------

// inspectReason is the InspectError reason an error carries.
func inspectReason(err error) nodev1.InspectReason {
	for _, d := range status.Convert(err).Details() {
		if e, ok := d.(*nodev1.InspectError); ok {
			return e.GetReason()
		}
	}
	return nodev1.InspectReason_INSPECT_REASON_UNSPECIFIED
}

// wantInspect fails unless err has code and the InspectError reason.
func wantInspect(t *testing.T, err error, code codes.Code, reason nodev1.InspectReason) {
	t.Helper()
	wantCode(t, err, code)
	if got := inspectReason(err); got != reason {
		t.Fatalf("InspectError reason %v (%v), want %v", got, err, reason)
	}
}

// TreeResult is the collected outcome of one InspectTree.
type TreeResult struct {
	Entries []*nodev1.InspectEntry
	Summary *nodev1.InspectSummary
}

// InspectTree collects one InspectTree stream, checking that exactly one
// summary comes last.
func InspectTree(ctx context.Context, c nodev1.NodeClient, req *nodev1.InspectTreeRequest) (*TreeResult, error) {
	st, err := c.InspectTree(ctx, req)
	if err != nil {
		return nil, err
	}
	res := &TreeResult{}
	for {
		msg, err := st.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if res.Summary != nil {
			return nil, errors.New("a message after the summary")
		}
		switch p := msg.Part.(type) {
		case *nodev1.InspectTreeResponse_Entry:
			res.Entries = append(res.Entries, p.Entry)
		case *nodev1.InspectTreeResponse_Summary:
			res.Summary = p.Summary
		default:
			return nil, errors.New("an empty message")
		}
	}
	if res.Summary == nil {
		return nil, errors.New("the stream ended without a summary")
	}
	return res, nil
}

// InspectRead collects one InspectRead stream, checking that the header
// comes first and data chunks are at most 1 MiB.
func InspectRead(ctx context.Context, c nodev1.NodeClient, req *nodev1.InspectReadRequest) (*nodev1.InspectReadHeader, []byte, error) {
	st, err := c.InspectRead(ctx, req)
	if err != nil {
		return nil, nil, err
	}
	var header *nodev1.InspectReadHeader
	var data bytes.Buffer
	for {
		msg, err := st.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, nil, err
		}
		switch p := msg.Part.(type) {
		case *nodev1.InspectReadResponse_Header:
			if header != nil {
				return nil, nil, errors.New("two headers")
			}
			header = p.Header
		case *nodev1.InspectReadResponse_Data:
			if header == nil {
				return nil, nil, errors.New("data before the header")
			}
			if len(p.Data) > 1<<20 {
				return nil, nil, errors.New("a data chunk over 1 MiB")
			}
			data.Write(p.Data)
		default:
			return nil, nil, errors.New("an empty message")
		}
	}
	if header == nil {
		return nil, nil, errors.New("the stream ended without a header")
	}
	return header, data.Bytes(), nil
}

// walkOrder compares two absolute paths in the inspector's walk order:
// depth first, the names of each directory in byte order.
func walkOrder(a, b string) int {
	return slices.Compare(strings.Split(a, "/"), strings.Split(b, "/"))
}

// inspectorFixture is the disk the inspector cases read: what testInspector
// writes under /home/user.
type inspectorFixture struct {
	nums []byte // nums.txt
}

func (s *suite) testInspector(t *testing.T, info *nodev1.InfoResponse) {
	ctx := s.groupCtx(t)
	id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	r := s.exec(t, id, "mkdir -p proj/sub emptydir && printf hello > proj/a.txt && printf world > proj/sub/b.txt && "+
		"ln -s a.txt proj/link && ln -s proj projlink && seq 1 200000 > nums.txt")
	if r.Exit.GetExitCode() != 0 {
		t.Fatalf("fixture: exit %v, stderr %q", r.Exit.GetExitCode(), r.Stderr)
	}
	var fx inspectorFixture
	for i := range 200000 { // seq 1 200000
		fx.nums = strconv.AppendInt(fx.nums, int64(i+1), 10)
		fx.nums = append(fx.nums, '\n')
	}
	chain := newChain()
	g0 := s.snapshot(t, id, chain, 0)
	g1 := s.snapshot(t, id, chain, 1)

	// open opens an inspector and closes it when the test ends.
	open := func(t *testing.T, req *nodev1.OpenInspectorRequest) *nodev1.Inspector {
		t.Helper()
		ins, err := s.c.OpenInspector(ctx, req)
		if err != nil {
			t.Fatalf("OpenInspector(%s): %v", req.InspectorId, err)
		}
		t.Cleanup(func() {
			cctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			if _, err := s.c.CloseInspector(cctx, &nodev1.CloseInspectorRequest{InspectorId: req.InspectorId}); err != nil {
				t.Errorf("cleanup CloseInspector(%s): %v", req.InspectorId, err)
			}
		})
		return ins
	}

	t.Run("Read", func(t *testing.T) {
		ix := ids.New("ix_", 12)
		before := time.Now()
		ins := open(t, &nodev1.OpenInspectorRequest{InspectorId: ix, ManifestKey: g0.ManifestKey})
		if ins.InspectorId != ix || ins.ManifestKey != g0.ManifestKey || ins.Image != g0.Image {
			t.Errorf("Inspector %v, want id %s, manifest %s, image %s", ins, ix, g0.ManifestKey, g0.Image)
		}
		if ins.IdleExpiresAtUnixMs < before.Add(4*time.Minute).UnixMilli() || ins.ExpiresAtUnixMs < ins.IdleExpiresAtUnixMs {
			t.Errorf("expiry idle %d, whole %d: want the default 300 s idle within a later lifetime", ins.IdleExpiresAtUnixMs, ins.ExpiresAtUnixMs)
		}
		t.Run("OpenIdempotent", func(t *testing.T) {
			again, err := s.c.OpenInspector(ctx, &nodev1.OpenInspectorRequest{InspectorId: ix, ManifestKey: g0.ManifestKey})
			if err != nil {
				t.Fatalf("OpenInspector again: %v", err)
			}
			if again.InspectorId != ix || again.ManifestKey != g0.ManifestKey {
				t.Errorf("OpenInspector again returned %v", again)
			}
			_, err = s.c.OpenInspector(ctx, &nodev1.OpenInspectorRequest{InspectorId: ix, ManifestKey: g1.ManifestKey})
			wantCode(t, err, codes.AlreadyExists)
		})
		t.Run("Tree", func(t *testing.T) { s.testInspectTree(t, ctx, ix, fx) })
		t.Run("TreeTruncated", func(t *testing.T) {
			res, err := InspectTree(ctx, s.c, &nodev1.InspectTreeRequest{InspectorId: ix, MaxEntries: 2})
			if err != nil {
				t.Fatalf("InspectTree: %v", err)
			}
			if len(res.Entries) != 2 || res.Summary.FileCount != 2 || !res.Summary.Truncated {
				t.Errorf("max_entries 2: %d entries, summary %v; want 2, truncated", len(res.Entries), res.Summary)
			}
			_, err = InspectTree(ctx, s.c, &nodev1.InspectTreeRequest{InspectorId: ix, MaxEntries: 1_000_001})
			wantCode(t, err, codes.InvalidArgument)
		})
		t.Run("ReadFile", func(t *testing.T) {
			h, data, err := InspectRead(ctx, s.c, &nodev1.InspectReadRequest{InspectorId: ix, Path: "/home/user/proj/a.txt"})
			if err != nil {
				t.Fatalf("InspectRead: %v", err)
			}
			fi := h.GetInfo()
			if fi.GetType() != nodev1.FileType_FILE_TYPE_REGULAR || fi.GetSize() != 5 || fi.GetPath() != "/home/user/proj/a.txt" ||
				fi.GetName() != "a.txt" || fi.GetIsSymlink() || h.FileCount != 1 || h.TotalBytes != 5 || h.SkippedBase != 0 {
				t.Errorf("header %v, want a regular file of 5 bytes, counted 1/5/0", h)
			}
			if string(data) != "hello" {
				t.Errorf("data %q, want hello", data)
			}
		})
		t.Run("ReadRange", func(t *testing.T) { s.testInspectRange(t, ctx, ix, fx) })
		t.Run("Refusals", func(t *testing.T) { s.testInspectRefusals(t, ctx, ix) })
		t.Run("Tar", func(t *testing.T) { s.testInspectTar(t, ctx, ix) })
		t.Run("Close", func(t *testing.T) {
			for range 2 { // idempotent
				if _, err := s.c.CloseInspector(ctx, &nodev1.CloseInspectorRequest{InspectorId: ix}); err != nil {
					t.Fatalf("CloseInspector: %v", err)
				}
			}
			_, err := InspectTree(ctx, s.c, &nodev1.InspectTreeRequest{InspectorId: ix})
			wantInspect(t, err, codes.NotFound, nodev1.InspectReason_INSPECT_REASON_UNKNOWN_INSPECTOR)
			if _, err := s.c.CloseInspector(ctx, &nodev1.CloseInspectorRequest{InspectorId: ids.New("ix_", 12)}); err != nil {
				t.Errorf("CloseInspector of an unknown id: %v", err)
			}
			_, err = s.c.CloseInspector(ctx, &nodev1.CloseInspectorRequest{InspectorId: "bad id!"})
			wantCode(t, err, codes.InvalidArgument)
		})
	})

	t.Run("OpenErrors", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			req  *nodev1.OpenInspectorRequest
			code codes.Code
		}{
			{"BadID", &nodev1.OpenInspectorRequest{InspectorId: "bad id!", ManifestKey: g0.ManifestKey}, codes.InvalidArgument},
			{"LongID", &nodev1.OpenInspectorRequest{InspectorId: strings.Repeat("x", 65), ManifestKey: g0.ManifestKey}, codes.InvalidArgument},
			{"BadManifestKey", &nodev1.OpenInspectorRequest{InspectorId: ids.New("ix_", 12), ManifestKey: "nope"}, codes.InvalidArgument},
			{"UnknownManifest", &nodev1.OpenInspectorRequest{InspectorId: ids.New("ix_", 12), ManifestKey: snapformat.ManifestKey(newChain(), 0)}, codes.NotFound},
			{"OtherImage", &nodev1.OpenInspectorRequest{InspectorId: ids.New("ix_", 12), ManifestKey: g0.ManifestKey, Image: g0.Image + "-other"}, codes.InvalidArgument},
			{"IdleTooLong", &nodev1.OpenInspectorRequest{InspectorId: ids.New("ix_", 12), ManifestKey: g0.ManifestKey, IdleSeconds: 1801}, codes.InvalidArgument},
			{"BadPrefetch", &nodev1.OpenInspectorRequest{InspectorId: ids.New("ix_", 12), ManifestKey: g0.ManifestKey, PrefetchChunks: []uint32{1 << 30}}, codes.InvalidArgument},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := s.c.OpenInspector(ctx, tc.req)
				wantCode(t, err, tc.code)
			})
		}
		_, _, err := InspectRead(ctx, s.c, &nodev1.InspectReadRequest{InspectorId: ids.New("ix_", 12), Path: "/"})
		wantInspect(t, err, codes.NotFound, nodev1.InspectReason_INSPECT_REASON_UNKNOWN_INSPECTOR)
	})

	t.Run("Max", func(t *testing.T) {
		if info.InspectorsMax == 0 {
			t.Fatal("Info reports inspector but inspectors_max 0")
		}
		for range info.InspectorsMax {
			open(t, &nodev1.OpenInspectorRequest{InspectorId: ids.New("ix_", 12), ManifestKey: g0.ManifestKey})
		}
		_, err := s.c.OpenInspector(ctx, &nodev1.OpenInspectorRequest{InspectorId: ids.New("ix_", 12), ManifestKey: g0.ManifestKey})
		wantCode(t, err, codes.ResourceExhausted)
	})

	t.Run("Idle", func(t *testing.T) {
		ix := ids.New("ix_", 12)
		ins := open(t, &nodev1.OpenInspectorRequest{InspectorId: ix, ManifestKey: g0.ManifestKey, IdleSeconds: 1})
		if d := time.Until(time.UnixMilli(ins.IdleExpiresAtUnixMs)); d > 2*time.Second {
			t.Errorf("idle expiry in %v, want about 1 s", d)
		}
		time.Sleep(2500 * time.Millisecond) // no call meanwhile: each call starts the idle time again
		_, err := InspectTree(ctx, s.c, &nodev1.InspectTreeRequest{InspectorId: ix})
		wantInspect(t, err, codes.NotFound, nodev1.InspectReason_INSPECT_REASON_UNKNOWN_INSPECTOR)
	})

	t.Run("NodeRestart", func(t *testing.T) {
		if s.opts.RestartNode == nil {
			t.Skip("no RestartNode hook")
		}
		ix := ids.New("ix_", 12)
		open(t, &nodev1.OpenInspectorRequest{InspectorId: ix, ManifestKey: g0.ManifestKey})
		if err := s.opts.RestartNode(ctx, t, s.c); err != nil {
			t.Fatalf("RestartNode: %v", err)
		}
		_, err := InspectTree(ctx, s.c, &nodev1.InspectTreeRequest{InspectorId: ix})
		wantInspect(t, err, codes.NotFound, nodev1.InspectReason_INSPECT_REASON_UNKNOWN_INSPECTOR)
	})
}

func (s *suite) testInspectTree(t *testing.T, ctx context.Context, ix string, fx inspectorFixture) {
	res, err := InspectTree(ctx, s.c, &nodev1.InspectTreeRequest{InspectorId: ix})
	if err != nil {
		t.Fatalf("InspectTree: %v", err)
	}
	sum := res.Summary
	if sum.Truncated {
		t.Errorf("summary %v: truncated", sum)
	}
	if sum.SkippedBase == 0 {
		t.Errorf("summary %v: no base file left out (%s is one)", sum, BaseImageFile)
	}
	var paths []string
	var total uint64
	byPath := map[string]*nodev1.InspectEntry{}
	for _, e := range res.Entries {
		p := e.GetPath()
		if !strings.HasPrefix(p, "/") || cleanPath(p) != p || len(p) > 4096 || strings.ContainsRune(p, 0) {
			t.Errorf("entry path %q breaks the path rules", p)
		}
		if byPath[p] != nil {
			t.Errorf("entry %s twice", p)
		}
		byPath[p] = e
		paths = append(paths, p)
		switch e.GetKind() {
		case nodev1.EntryKind_ENTRY_KIND_FILE:
			total += e.GetSize()
			if e.GetLinkTarget() != "" {
				t.Errorf("file %s has link_target %q", p, e.GetLinkTarget())
			}
		case nodev1.EntryKind_ENTRY_KIND_SYMLINK:
		default:
			t.Errorf("entry %s of kind %v", p, e.GetKind())
		}
		if e.GetSystem() != slices.Contains(nodefake.SystemFiles(), p) {
			t.Errorf("entry %s: system %v", p, e.GetSystem())
		}
	}
	if !slices.IsSortedFunc(paths, walkOrder) {
		t.Errorf("entries are not in walk order: %v", paths)
	}
	if sum.FileCount != uint64(len(res.Entries)) || sum.TotalBytes != total {
		t.Errorf("summary %v, entries %d of %d bytes", sum, len(res.Entries), total)
	}
	for _, w := range []struct {
		path   string
		kind   nodev1.EntryKind
		size   uint64
		target string
	}{
		{"/home/user/proj/a.txt", nodev1.EntryKind_ENTRY_KIND_FILE, 5, ""},
		{"/home/user/proj/sub/b.txt", nodev1.EntryKind_ENTRY_KIND_FILE, 5, ""},
		{"/home/user/proj/link", nodev1.EntryKind_ENTRY_KIND_SYMLINK, 5, "a.txt"},
		{"/home/user/projlink", nodev1.EntryKind_ENTRY_KIND_SYMLINK, 4, "proj"},
		{"/home/user/nums.txt", nodev1.EntryKind_ENTRY_KIND_FILE, uint64(len(fx.nums)), ""},
	} {
		e := byPath[w.path]
		if e == nil {
			t.Errorf("no entry %s", w.path)
			continue
		}
		if e.GetKind() != w.kind || e.GetSize() != w.size || e.GetLinkTarget() != w.target || e.GetMtimeUnixNs() == 0 {
			t.Errorf("entry %v, want kind %v size %d target %q and a modification time", e, w.kind, w.size, w.target)
		}
	}
	for _, absent := range []string{BaseImageFile, "/home/user/proj", "/home/user/emptydir", "/home/user/projlink/a.txt"} {
		if byPath[absent] != nil {
			t.Errorf("entry %s: base files, directories and paths through symlinks are never entries", absent)
		}
	}
}

func (s *suite) testInspectRange(t *testing.T, ctx context.Context, ix string, fx inspectorFixture) {
	size := uint64(len(fx.nums))
	for _, tc := range []struct {
		name           string
		offset, length uint64
		want           []byte
	}{
		{"Whole", 0, 0, fx.nums},
		{"Middle", 1000, 5000, fx.nums[1000:6000]},
		{"AcrossChunk", 1<<20 - 10, 100, fx.nums[1<<20-10 : 1<<20+90]},
		{"PastEnd", size - 3, 100, fx.nums[size-3:]},
		{"AtEnd", size, 0, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, data, err := InspectRead(ctx, s.c, &nodev1.InspectReadRequest{InspectorId: ix, Path: "/home/user/nums.txt", Offset: tc.offset, Length: tc.length})
			if err != nil {
				t.Fatalf("InspectRead: %v", err)
			}
			if h.GetInfo().GetSize() != int64(size) || h.TotalBytes != size {
				t.Errorf("header %v: want the whole file's size %d", h, size)
			}
			if !bytes.Equal(data, tc.want) {
				t.Errorf("got %d bytes, want %d (offset %d, length %d)", len(data), len(tc.want), tc.offset, tc.length)
			}
		})
	}
	_, _, err := InspectRead(ctx, s.c, &nodev1.InspectReadRequest{InspectorId: ix, Path: "/home/user/nums.txt", Offset: size + 1})
	wantCode(t, err, codes.OutOfRange)
}

func (s *suite) testInspectRefusals(t *testing.T, ctx context.Context, ix string) {
	read := func(p string, offset uint64) error {
		_, _, err := InspectRead(ctx, s.c, &nodev1.InspectReadRequest{InspectorId: ix, Path: p, Offset: offset})
		return err
	}
	const (
		fp       = codes.FailedPrecondition
		notFound = codes.NotFound
	)
	for _, tc := range []struct {
		path   string
		code   codes.Code
		reason nodev1.InspectReason
	}{
		{"/home/user/proj/link", fp, nodev1.InspectReason_INSPECT_REASON_IS_SYMLINK},
		{"/home/user/projlink/a.txt", fp, nodev1.InspectReason_INSPECT_REASON_IS_SYMLINK},
		{BaseImageFile, fp, nodev1.InspectReason_INSPECT_REASON_BASE_IMAGE_FILE},
		{"/home/user/nope", notFound, nodev1.InspectReason_INSPECT_REASON_NO_SUCH_PATH},
		{"/home/user/proj/a.txt/x", notFound, nodev1.InspectReason_INSPECT_REASON_NO_SUCH_PATH},
	} {
		t.Run(tc.path, func(t *testing.T) { wantInspect(t, read(tc.path, 0), tc.code, tc.reason) })
	}
	for _, p := range []string{"", "home/user", "/home/user/", "/home//user", "/home/user/../user", "/home/./user",
		"/a\x00b", strings.Repeat("/a", 2049)} {
		t.Run("Bad"+strconv.Quote(p[:min(len(p), 12)]), func(t *testing.T) { wantCode(t, read(p, 0), codes.InvalidArgument) })
	}
	t.Run("DirectoryOffset", func(t *testing.T) { wantCode(t, read("/home/user/proj", 1), codes.InvalidArgument) })
}

// tarEntry is one entry of an InspectRead archive.
type tarEntry struct {
	name, link, data string
	kind             byte
}

func readTar(t *testing.T, data []byte) []tarEntry {
	t.Helper()
	var out []tarEntry
	tr := tar.NewReader(bytes.NewReader(data))
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatalf("tar: %v", err)
		}
		if strings.HasPrefix(hdr.Name, "/") || slices.Contains(strings.Split(strings.TrimSuffix(hdr.Name, "/"), "/"), "..") {
			t.Errorf("tar name %q leaves the archive", hdr.Name)
		}
		if hdr.Uname != "" || hdr.Gname != "" {
			t.Errorf("tar entry %s carries user or group names %q/%q", hdr.Name, hdr.Uname, hdr.Gname)
		}
		b, err := io.ReadAll(tr)
		if err != nil {
			t.Fatalf("tar %s: %v", hdr.Name, err)
		}
		out = append(out, tarEntry{name: hdr.Name, link: hdr.Linkname, data: string(b), kind: hdr.Typeflag})
	}
}

func (s *suite) testInspectTar(t *testing.T, ctx context.Context, ix string) {
	t.Run("UserFolder", func(t *testing.T) {
		h, data, err := InspectRead(ctx, s.c, &nodev1.InspectReadRequest{InspectorId: ix, Path: "/home/user/proj"})
		if err != nil {
			t.Fatalf("InspectRead: %v", err)
		}
		if h.GetInfo().GetType() != nodev1.FileType_FILE_TYPE_DIRECTORY || h.GetInfo().GetName() != "proj" ||
			h.FileCount != 3 || h.TotalBytes != 10 || h.SkippedBase != 0 {
			t.Errorf("header %v, want a directory holding 3 entries of 10 bytes", h)
		}
		want := []tarEntry{
			{name: "a.txt", data: "hello", kind: tar.TypeReg},
			{name: "link", link: "a.txt", kind: tar.TypeSymlink},
			{name: "sub/", kind: tar.TypeDir},
			{name: "sub/b.txt", data: "world", kind: tar.TypeReg},
		}
		if got := readTar(t, data); !slices.Equal(got, want) {
			t.Errorf("archive %+v, want %+v", got, want)
		}
	})
	t.Run("BaseOnly", func(t *testing.T) {
		h, data, err := InspectRead(ctx, s.c, &nodev1.InspectReadRequest{InspectorId: ix, Path: "/usr/bin"})
		if err != nil {
			t.Fatalf("InspectRead: %v", err)
		}
		got := readTar(t, data)
		if slices.ContainsFunc(got, func(e tarEntry) bool { return e.name == "bash" }) {
			t.Errorf("archive of /usr/bin holds the base file bash: %+v", got)
		}
		if h.SkippedBase == 0 || h.FileCount != uint64(len(slices.DeleteFunc(got, func(e tarEntry) bool { return e.kind == tar.TypeDir }))) {
			t.Errorf("header %v for %d entries: want base files counted and file_count matching the archive", h, len(got))
		}
	})
	t.Run("Root", func(t *testing.T) {
		h, data, err := InspectRead(ctx, s.c, &nodev1.InspectReadRequest{InspectorId: ix, Path: "/"})
		if err != nil {
			t.Fatalf("InspectRead: %v", err)
		}
		if h.GetInfo().GetName() != "/" || h.GetInfo().GetType() != nodev1.FileType_FILE_TYPE_DIRECTORY {
			t.Errorf("header %v, want the directory /", h)
		}
		got := readTar(t, data)
		names := map[string]tarEntry{}
		for _, e := range got {
			names[e.name] = e
		}
		if e := names["home/user/proj/a.txt"]; e.data != "hello" {
			t.Errorf("archive of / misses home/user/proj/a.txt: %+v", e)
		}
		if _, ok := names["home/"]; !ok {
			t.Error("archive of / has no entry for home/ before its files")
		}
		if _, ok := names[strings.TrimPrefix(BaseImageFile, "/")]; ok {
			t.Errorf("archive of / holds the base file %s", BaseImageFile)
		}
		if _, ok := names["home/user/emptydir/"]; ok {
			t.Error("archive of / holds a directory without user data")
		}
	})
}

// cleanPath is path.Clean for the absolute paths of the suite.
func cleanPath(p string) string {
	var out []string
	for e := range strings.SplitSeq(p, "/") {
		switch e {
		case "", ".":
		case "..":
			if len(out) > 0 {
				out = out[:len(out)-1]
			}
		default:
			out = append(out, e)
		}
	}
	return "/" + strings.Join(out, "/")
}

// --- File search ------------------------------------------------------------------

func (s *suite) testFileSearch(t *testing.T) {
	ctx := s.groupCtx(t)
	id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	r := s.exec(t, id, "mkdir -p s/d1 s/d2 s/many f m r/dir && "+
		": > s/d1/x.py && : > s/d2/y.py && : > s/d2/z.txt && ln -s d1 s/link.py && ln -s d2 s/linkdir && "+
		"(cd s/many && touch $(seq -f 'f%g.log' 1 10001)) && "+
		`printf 'alpha\nbeta here\r\ngamma beta\n' > f/a.txt && printf 'beta\0' > f/bin.dat && `+
		`{ echo beta; head -c 6000000 /dev/zero | tr '\0' a; } > f/big.txt && ln -s a.txt f/l.txt && `+
		`printf 'beta%0600d\n' 0 > f/long.txt && for i in $(seq 1 1001); do echo beta; done > m/many.txt && `+
		`printf 'foo bar foo\n' > r/a.txt && chmod 640 r/a.txt && ln r/a.txt r/hard.txt && printf 'nothing\n' > r/b.txt && `+
		`ln -s a.txt r/l.txt && head -c 6000000 /dev/zero > r/big.bin`)
	if r.Exit.GetExitCode() != 0 {
		t.Fatalf("fixture: exit %v, stderr %q", r.Exit.GetExitCode(), r.Stderr)
	}
	search := func(p, pattern string) (*nodev1.SearchFilesResponse, error) {
		return s.c.SearchFiles(ctx, &nodev1.SearchFilesRequest{SandboxId: id, Path: p, Pattern: pattern})
	}
	find := func(p, pattern string, regex bool) (*nodev1.FindInFilesResponse, error) {
		return s.c.FindInFiles(ctx, &nodev1.FindInFilesRequest{SandboxId: id, Path: p, Pattern: pattern, Regex: regex})
	}

	t.Run("Search", func(t *testing.T) {
		for _, tc := range []struct {
			path, pattern string
			want          []string
		}{
			{"s", "*.py", []string{"/home/user/s/d1/x.py", "/home/user/s/d2/y.py", "/home/user/s/link.py"}},
			{"/home/user/s/d2", "*", []string{"/home/user/s/d2/y.py", "/home/user/s/d2/z.txt"}},
			{"s", "linkdir", []string{"/home/user/s/linkdir"}},
			{"s", "y.py", []string{"/home/user/s/d2/y.py"}}, // never through s/linkdir
			{"s", "[xy].p?", []string{"/home/user/s/d1/x.py", "/home/user/s/d2/y.py"}},
		} {
			res, err := search(tc.path, tc.pattern)
			if err != nil {
				t.Fatalf("SearchFiles(%s, %s): %v", tc.path, tc.pattern, err)
			}
			if !slices.Equal(res.Paths, tc.want) || res.Truncated || len(res.Errors) > 0 {
				t.Errorf("SearchFiles(%s, %s) = %v truncated=%v errors=%v, want %v", tc.path, tc.pattern, res.Paths, res.Truncated, res.Errors, tc.want)
			}
		}
		res, err := search("", "x.py")
		if err != nil {
			t.Fatalf("SearchFiles from the home: %v", err)
		}
		if !slices.Contains(res.Paths, "/home/user/s/d1/x.py") {
			t.Errorf("SearchFiles with an empty path does not start at /home/user: %v", res.Paths)
		}
	})
	t.Run("SearchLimit", func(t *testing.T) {
		res, err := search("s/many", "*.log")
		if err != nil {
			t.Fatalf("SearchFiles: %v", err)
		}
		if len(res.Paths) != 10_000 || !res.Truncated || !slices.IsSortedFunc(res.Paths, walkOrder) {
			t.Errorf("%d paths, truncated=%v, sorted=%v; want 10000 in walk order, truncated",
				len(res.Paths), res.Truncated, slices.IsSortedFunc(res.Paths, walkOrder))
		}
	})
	t.Run("SearchErrors", func(t *testing.T) {
		for _, tc := range []struct {
			name, path, pattern string
			code                codes.Code
		}{
			{"BadPattern", "s", "[", codes.InvalidArgument},
			{"EmptyPattern", "s", "", codes.InvalidArgument},
			{"LongPattern", "s", strings.Repeat("a", 1025), codes.InvalidArgument},
			{"File", "s/d1/x.py", "*", codes.InvalidArgument},
			{"Symlink", "s/linkdir", "*", codes.InvalidArgument},
			{"Missing", "s/nope", "*", codes.NotFound},
			{"Outside", "/etc", "*", codes.InvalidArgument},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := search(tc.path, tc.pattern)
				wantCode(t, err, tc.code)
			})
		}
		_, err := s.c.SearchFiles(ctx, &nodev1.SearchFilesRequest{SandboxId: "bx_unknown0", Pattern: "*"})
		wantCode(t, err, codes.NotFound)
	})

	type match struct {
		path    string
		line    uint32
		content string
	}
	matches := func(res *nodev1.FindInFilesResponse) []match {
		var out []match
		for _, m := range res.Matches {
			out = append(out, match{m.Path, m.Line, m.Content})
		}
		return out
	}
	long := "beta" + strings.Repeat("0", 496)
	t.Run("Find", func(t *testing.T) {
		for _, tc := range []struct {
			name, path, pattern string
			regex               bool
			want                []match
		}{
			{"Plain", "f", "beta", false, []match{
				{"/home/user/f/a.txt", 2, "beta here"}, {"/home/user/f/a.txt", 3, "gamma beta"}, {"/home/user/f/long.txt", 1, long},
			}},
			{"Regex", "f", "^gam+a", true, []match{{"/home/user/f/a.txt", 3, "gamma beta"}}},
			{"PlainParen", "f", "(", false, nil},
			{"OneFile", "f/a.txt", "a", false, []match{
				{"/home/user/f/a.txt", 1, "alpha"}, {"/home/user/f/a.txt", 2, "beta here"}, {"/home/user/f/a.txt", 3, "gamma beta"},
			}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				res, err := find(tc.path, tc.pattern, tc.regex)
				if err != nil {
					t.Fatalf("FindInFiles: %v", err)
				}
				if got := matches(res); !slices.Equal(got, tc.want) || res.Truncated || len(res.Errors) > 0 {
					t.Errorf("FindInFiles(%s, %q) = %v truncated=%v errors=%v, want %v", tc.path, tc.pattern, got, res.Truncated, res.Errors, tc.want)
				}
				for _, m := range res.Matches {
					if utf8.RuneCountInString(m.Content) > 500 {
						t.Errorf("match content of %d characters", utf8.RuneCountInString(m.Content))
					}
				}
			})
		}
	})
	t.Run("FindLimit", func(t *testing.T) {
		res, err := find("m", "beta", false)
		if err != nil {
			t.Fatalf("FindInFiles: %v", err)
		}
		if len(res.Matches) != 1000 || !res.Truncated || res.Matches[999].Line != 1000 {
			t.Errorf("%d matches, truncated=%v; want lines 1 to 1000, truncated", len(res.Matches), res.Truncated)
		}
	})
	t.Run("FindErrors", func(t *testing.T) {
		for _, tc := range []struct {
			name, path, pattern string
			regex               bool
			code                codes.Code
		}{
			{"BadRegex", "f", "(", true, codes.InvalidArgument},
			{"EmptyPattern", "f", "", false, codes.InvalidArgument},
			{"LongPattern", "f", strings.Repeat("a", 1025), false, codes.InvalidArgument},
			{"Symlink", "f/l.txt", "beta", false, codes.InvalidArgument},
			{"Missing", "f/nope", "beta", false, codes.NotFound},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := find(tc.path, tc.pattern, tc.regex)
				wantCode(t, err, tc.code)
			})
		}
		_, err := s.c.FindInFiles(ctx, &nodev1.FindInFilesRequest{SandboxId: "bx_unknown0", Pattern: "x"})
		wantCode(t, err, codes.NotFound)
	})

	t.Run("Replace", func(t *testing.T) {
		inodes := func() string { return s.exec(t, id, "stat -c %i r/a.txt r/b.txt").Stdout }
		before := strings.Fields(inodes())
		res, err := s.c.ReplaceInFiles(ctx, &nodev1.ReplaceInFilesRequest{SandboxId: id, Pattern: "foo", NewValue: "qux",
			Paths: []string{"r/a.txt", "/home/user/r/b.txt", "r/l.txt", "r/dir", "r/missing", "/etc/passwd", "r/big.bin"}})
		if err != nil {
			t.Fatalf("ReplaceInFiles: %v", err)
		}
		want := []string{"r/a.txt ok 2", "/home/user/r/b.txt ok 0", "r/l.txt is_symlink", "r/dir not_a_file",
			"r/missing not_found", "/etc/passwd invalid_path", "r/big.bin too_large"}
		var got []string
		for _, r := range res.Results {
			if r.Ok {
				got = append(got, r.Path+" ok "+strconv.Itoa(int(r.Replacements)))
			} else {
				got = append(got, r.Path+" "+r.Error)
			}
		}
		if !slices.Equal(got, want) {
			t.Errorf("results %v, want %v", got, want)
		}
		after := strings.Fields(inodes())
		if len(before) != 2 || len(after) != 2 || before[0] == after[0] || before[1] != after[1] {
			t.Errorf("inodes before %v after %v: want a new inode for the written file only", before, after)
		}
		for _, tc := range []struct{ file, want string }{
			{"r/a.txt", "qux bar qux\n"}, {"r/hard.txt", "foo bar foo\n"}, {"r/b.txt", "nothing\n"},
		} {
			if got := s.exec(t, id, "cat "+tc.file).Stdout; got != tc.want {
				t.Errorf("%s holds %q, want %q", tc.file, got, tc.want)
			}
		}
		if got := s.exec(t, id, "stat -c %a r/a.txt").Stdout; got != "640\n" {
			t.Errorf("mode after replace %q, want 640", got)
		}
		res, err = s.c.ReplaceInFiles(ctx, &nodev1.ReplaceInFilesRequest{SandboxId: id, Pattern: " bar", Paths: []string{"r/a.txt"}})
		if err != nil || len(res.Results) != 1 || !res.Results[0].Ok || res.Results[0].Replacements != 1 {
			t.Fatalf("ReplaceInFiles deleting: %v, %v", res, err)
		}
		if got := s.exec(t, id, "cat r/a.txt").Stdout; got != "qux qux\n" {
			t.Errorf("after deleting r/a.txt holds %q", got)
		}
	})
	t.Run("ReplaceErrors", func(t *testing.T) {
		many := make([]string, 101)
		for i := range many {
			many[i] = "r/b.txt"
		}
		big := strings.Repeat("a", 64<<10+1)
		for _, tc := range []struct {
			name string
			req  *nodev1.ReplaceInFilesRequest
			code codes.Code
		}{
			{"NoPath", &nodev1.ReplaceInFilesRequest{SandboxId: id, Pattern: "x"}, codes.InvalidArgument},
			{"TooManyPaths", &nodev1.ReplaceInFilesRequest{SandboxId: id, Pattern: "x", Paths: many}, codes.InvalidArgument},
			{"EmptyPattern", &nodev1.ReplaceInFilesRequest{SandboxId: id, Paths: []string{"r/b.txt"}}, codes.InvalidArgument},
			{"LongPattern", &nodev1.ReplaceInFilesRequest{SandboxId: id, Pattern: big, Paths: []string{"r/b.txt"}}, codes.InvalidArgument},
			{"LongValue", &nodev1.ReplaceInFilesRequest{SandboxId: id, Pattern: "x", NewValue: big, Paths: []string{"r/b.txt"}}, codes.InvalidArgument},
			{"UnknownVM", &nodev1.ReplaceInFilesRequest{SandboxId: "bx_unknown0", Pattern: "x", Paths: []string{"r/b.txt"}}, codes.NotFound},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := s.c.ReplaceInFiles(ctx, tc.req)
				wantCode(t, err, tc.code)
			})
		}
	})
}

// --- Logins ---------------------------------------------------------------------------

// fingerprint is the SHA256 fingerprint of an authorized_keys line, as
// ssh-keygen -l prints it.
func fingerprint(t *testing.T, line string) string {
	t.Helper()
	f := strings.Fields(line)
	if len(f) < 2 {
		t.Fatalf("not a key line: %q", line)
	}
	blob, err := base64.StdEncoding.DecodeString(f[1])
	if err != nil {
		t.Fatalf("key blob: %v", err)
	}
	sum := sha256.Sum256(blob)
	return "SHA256:" + base64.RawStdEncoding.EncodeToString(sum[:])
}

func (s *suite) testRemoveSSHKeys(t *testing.T) {
	ctx := s.groupCtx(t)
	id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	k1, k2, k3 := TestPublicKey(t, "one"), TestPublicKey(t, "two"), TestPublicKey(t, "three")
	// Not with AddSSHKey, which needs a node with SSH ingress: removing keys
	// does not.
	if _, err := PutFile(ctx, s.c, id, ".ssh/authorized_keys", 0o600, []byte(k1+"\n"+k2+"\n"), 0); err != nil {
		t.Fatalf("PutFile authorized_keys: %v", err)
	}
	// The same key once more, with options and another comment.
	r := s.exec(t, id, `printf '%s\n' 'no-pty,from="203.0.113.1" `+strings.Join(strings.Fields(k2)[:2], " ")+` other' >> .ssh/authorized_keys`)
	if r.Exit.GetExitCode() != 0 {
		t.Fatalf("append key: exit %v, stderr %q", r.Exit.GetExitCode(), r.Stderr)
	}
	remove := func(fps ...string) (*nodev1.RemoveSSHKeysResponse, error) {
		return s.c.RemoveSSHKeys(ctx, &nodev1.RemoveSSHKeysRequest{SandboxId: id, Fingerprints: fps})
	}
	keys := func() string {
		_, data, err := ReadFile(ctx, s.c, &nodev1.ReadFileRequest{SandboxId: id, Path: ".ssh/authorized_keys"})
		if err != nil {
			t.Fatalf("ReadFile authorized_keys: %v", err)
		}
		return string(data)
	}
	blob := func(k string) string { return strings.Fields(k)[1] }

	res, err := remove(fingerprint(t, k2))
	if err != nil || res.RemovedLines != 2 {
		t.Fatalf("RemoveSSHKeys(k2) = %v, %v; want 2 lines removed", res, err)
	}
	if got := keys(); !strings.Contains(got, blob(k1)) || strings.Contains(got, blob(k2)) {
		t.Errorf("authorized_keys after removing k2:\n%s", got)
	}
	for _, tc := range []struct {
		name string
		fps  []string
	}{
		{"Again", []string{fingerprint(t, k2)}},
		{"Absent", []string{fingerprint(t, k3)}},
		{"Empty", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res, err := remove(tc.fps...)
			if err != nil || res.RemovedLines != 0 {
				t.Errorf("RemoveSSHKeys = %v, %v; want nothing removed", res, err)
			}
		})
	}
	if got := keys(); !strings.Contains(got, blob(k1)) {
		t.Errorf("authorized_keys lost k1:\n%s", got)
	}
	t.Run("Errors", func(t *testing.T) {
		tooMany := make([]string, 1025)
		for i := range tooMany {
			tooMany[i] = fingerprint(t, k3)
		}
		for _, fps := range [][]string{{"MD5:00:11"}, {"SHA256:short"}, {"sha256:" + strings.TrimPrefix(fingerprint(t, k3), "SHA256:")}, tooMany} {
			_, err := remove(fps...)
			wantCode(t, err, codes.InvalidArgument)
		}
		_, err := s.c.RemoveSSHKeys(ctx, &nodev1.RemoveSSHKeysRequest{SandboxId: "bx_unknown0", Fingerprints: []string{fingerprint(t, k1)}})
		wantCode(t, err, codes.NotFound)
	})
	t.Run("Symlink", func(t *testing.T) {
		if r := s.exec(t, id, "mv .ssh/authorized_keys keys && ln -s ../keys .ssh/authorized_keys"); r.Exit.GetExitCode() != 0 {
			t.Fatalf("symlink: exit %v, stderr %q", r.Exit.GetExitCode(), r.Stderr)
		}
		_, err := remove(fingerprint(t, k1))
		wantCode(t, err, codes.InvalidArgument)
		if got := keys(); !strings.Contains(got, blob(k1)) {
			t.Errorf("a refused call changed the symlink's target:\n%s", got)
		}
	})
	t.Run("NoFile", func(t *testing.T) {
		if _, err := s.c.DeleteFile(ctx, &nodev1.DeleteFileRequest{SandboxId: id, Path: ".ssh/authorized_keys"}); err != nil {
			t.Fatalf("DeleteFile: %v", err)
		}
		res, err := remove(fingerprint(t, k1))
		if err != nil || res.RemovedLines != 0 {
			t.Errorf("RemoveSSHKeys without authorized_keys = %v, %v", res, err)
		}
	})
	t.Run("Stopped", func(t *testing.T) {
		s.stop(t, id)
		_, err := remove(fingerprint(t, k1))
		wantCode(t, err, codes.FailedPrecondition)
	})
}

// wipeTool is what the wipe does to the files of one tool. Paths are relative
// to /home/user.
type wipeTool struct {
	name  string   // of the subtest
	gone  []string // files with a login, removed whole
	dirs  []string // directories of those files that go with them
	kept  []string // files next to them that stay
	check func(t *testing.T)
}

// wipeTools lists the tools whose login files the wipe takes (node.proto,
// ApplyEnvironment). The checks are for the files that it rewrites.
func wipeTools(docker, claude func(t *testing.T)) []wipeTool {
	return []wipeTool{
		{name: "GitHubCLI", gone: []string{".config/gh/hosts.yml"}, kept: []string{".config/gh/config.yml"}},
		{
			name: "GoogleCloud",
			gone: []string{
				".config/gcloud/credentials.db", ".config/gcloud/access_tokens.db",
				".config/gcloud/application_default_credentials.json", ".config/gcloud/legacy_credentials/u@example.com/adc.json",
			},
			dirs: []string{".config/gcloud/legacy_credentials"},
			kept: []string{".config/gcloud/configurations/config_default"},
		},
		{name: "Docker", check: docker},
		{
			name: "Codex",
			gone: []string{".codex/auth.json", ".codex/.credentials.json", ".codex/secrets/codex_auth.age"},
			dirs: []string{".codex/secrets"},
			kept: []string{".codex/config.toml"},
		},
		{
			name:  "ClaudeCode",
			gone:  []string{".claude/.credentials.json", ".claude/backups/.claude.json.backup.1", ".config/anthropic/credentials/default.json"},
			dirs:  []string{".claude/backups", ".config/anthropic/credentials"},
			kept:  []string{".claude/settings.json", ".config/anthropic/configs/default.json"},
			check: claude,
		},
		{
			name: "GeminiCLI",
			gone: []string{
				".gemini/oauth_creds.json", ".gemini/gemini-credentials.json", ".gemini/mcp-oauth-tokens.json",
				".gemini/mcp-oauth-tokens-v2.json", ".gemini/a2a-oauth-tokens.json", ".gemini/google_accounts.json",
			},
			kept: []string{".gemini/settings.json"},
		},
		{
			name: "OpenCode",
			gone: []string{
				".local/share/opencode/auth.json", ".local/share/opencode/mcp-auth.json",
				".local/share/opencode/opencode.db", ".local/share/opencode/opencode.db-wal", ".local/share/opencode/opencode.db-shm",
				".local/share/opencode/opencode-next.db", ".local/share/opencode/opencode-next.db-wal", ".local/share/opencode/opencode-next.db-shm",
			},
			kept: []string{".config/opencode/opencode.json", ".local/share/opencode/log/a.log"},
		},
		{
			name: "AzureCLI",
			gone: []string{
				".azure/msal_token_cache.json", ".azure/msal_token_cache.bin",
				".azure/service_principal_entries.json", ".azure/service_principal_entries.bin",
				".azure/accessTokens.json", ".azure/azureProfile.json",
			},
			kept: []string{".azure/config"},
		},
		{name: "Pi", gone: []string{".pi/agent/auth.json"}, kept: []string{".pi/agent/models.json"}},
		{name: "PrimeAgent", gone: []string{".prime/agent/auth.json"}, kept: []string{".prime/agent/models.json"}},
	}
}

func (s *suite) testWipe(t *testing.T) {
	ctx := s.groupCtx(t)
	id := s.create(t, &nodev1.CreateVMRequest{Env: map[string]string{"BBRAFT_CREATOR_VAR": plantedSecret}, HoldIngress: true}).SandboxId
	put := func(p string, mode uint32, data string) {
		t.Helper()
		if _, err := PutFile(ctx, s.c, id, p, mode, []byte(data), 0); err != nil {
			t.Fatalf("PutFile(%s): %v", p, err)
		}
	}
	read := func(t *testing.T, p string) (string, uint32) {
		t.Helper()
		fi, data, err := ReadFile(ctx, s.c, &nodev1.ReadFileRequest{SandboxId: id, Path: p})
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", p, err)
		}
		return string(data), fi.GetMode()
	}
	wantGone := func(t *testing.T, paths ...string) {
		t.Helper()
		for _, p := range paths {
			_, err := s.c.StatFile(ctx, &nodev1.StatFileRequest{SandboxId: id, Path: p})
			if status.Code(err) != codes.NotFound {
				t.Errorf("%s after the wipe: %v, want NOT_FOUND", p, err)
			}
		}
	}
	wantKept := func(t *testing.T, paths ...string) {
		t.Helper()
		for _, p := range paths {
			if got, _ := read(t, p); got != "kept\n" {
				t.Errorf("%s after the wipe: %q, want it kept", p, got)
			}
		}
	}
	// object reads a rewritten JSON file; its bytes may differ between nodes.
	object := func(t *testing.T, p string) map[string]any {
		t.Helper()
		data, _ := read(t, p)
		var m map[string]any
		if err := json.Unmarshal([]byte(data), &m); err != nil {
			t.Fatalf("%s after the wipe: %v", p, err)
		}
		return m
	}
	tools := wipeTools(func(t *testing.T) {
		cfg := object(t, ".docker/config.json")
		if auths, ok := cfg["auths"].(map[string]any); !ok || len(auths) != 0 || cfg["credsStore"] != "desktop" {
			t.Errorf(".docker/config.json after the wipe: %v, want empty auths and credsStore kept", cfg)
		}
	}, func(t *testing.T) {
		cfg := object(t, ".claude.json")
		servers, ok := cfg["mcpServers"].(map[string]any)
		if len(cfg) != 2 || cfg["numStartups"] != 3.0 || !ok || len(servers) != 1 {
			t.Errorf(".claude.json after the wipe: %v, want only numStartups and mcpServers", cfg)
		}
	})
	for _, tool := range tools {
		for _, p := range tool.gone {
			put(p, 0o600, plantedSecret+"\n")
		}
		for _, p := range tool.kept {
			put(p, 0o644, "kept\n")
		}
	}
	put(".claude.json", 0o600, `{"numStartups":3,"primaryApiKey":"`+plantedSecret+`","oauthAccount":{"emailAddress":"u@example.com"},"mcpServers":{"x":{"command":"c"}}}`)
	removed := []string{
		".git-credentials", ".config/git/credentials", ".ssh/id_ed25519", ".config/team.env",
		// Symlinks: .netrc to a file and .aws to a directory, both in /tmp.
		// The wipe removes each link itself and never its target.
		".netrc", ".aws", ".aws/credentials",
	}
	for _, p := range removed[:3] {
		put(p, 0o600, plantedSecret+"\n")
	}
	kept := []string{"keep.txt", ".ssh/authorized_keys"}
	for _, p := range kept {
		put(p, 0o644, "kept\n")
	}
	targets := []string{"/tmp/wipe-netrc", "/tmp/wipe-aws/credentials", "/tmp/wipe-aws/config"}
	for _, p := range targets {
		put(p, 0o600, "target\n")
	}
	// Relative targets: ../../tmp from /home/user is /tmp on any node.
	if r := s.exec(t, id, "ln -s ../../tmp/wipe-netrc .netrc && ln -s ../../tmp/wipe-aws .aws"); r.Exit.GetExitCode() != 0 {
		t.Fatalf("symlinks: exit %v, stderr %q", r.Exit.GetExitCode(), r.Stderr)
	}
	put(".gitconfig", 0o600, "[user]\n\tname = U\n[credential]\n\thelper = store\n[credential \"https://example.com\"]\n\tusername = u\n[alias]\n\tst = status\n"+
		"[url \"https://u:"+plantedSecret+"@git.example/\"]\n\tinsteadOf = https://git.example/\n[url \"git@git.example:\"]\n\tpushInsteadOf = https://git.example/\n")
	put(".config/git/config", 0o644, "[Credential]\n\thelper = cache\n[core]\n\teditor = vi\n")
	// The configuration of repositories under /home/user, with a token in the
	// places that have no password.
	repoConfig := "[core]\n\tbare = false\n[remote \"origin\"]\n\turl = https://" + plantedSecret + "@git.example/o/r.git\n" +
		"\tpushurl = https://" + plantedSecret + "@git.example/o/r.git\n\tfetch = +refs/heads/*:refs/remotes/origin/*\n" +
		"[submodule \"s\"]\n\turl = https://" + plantedSecret + "@git.example/o/s.git\n" +
		"[url \"https://" + plantedSecret + "@git.example/\"]\n\tinsteadOf = https://git.example/\n" +
		"[http \"https://git.example\"]\n\textraHeader = Authorization: Basic " + plantedSecret + "\n\textraHeader = X-Trace: 1\n"
	repoWant := "[core]\n\tbare = false\n[remote \"origin\"]\n\turl = https://git.example/o/r.git\n" +
		"\tpushurl = https://git.example/o/r.git\n\tfetch = +refs/heads/*:refs/remotes/origin/*\n" +
		"[submodule \"s\"]\n\turl = https://git.example/o/s.git\n[http \"https://git.example\"]\n\textraHeader = X-Trace: 1\n"
	// A bare repository, and one made of the home directory itself: git knows
	// both by HEAD, objects and refs.
	for _, git := range []string{"bare.git", ".git"} {
		put(git+"/HEAD", 0o644, "ref: refs/heads/main\n")
		put(git+"/objects/info/packs", 0o644, "\n")
		put(git+"/refs/heads/main", 0o644, strings.Repeat("0", 40)+"\n")
	}
	repositories := []struct{ name, config string }{
		{"Child", "repo/.git/config"},
		{"Worktree", "repo/.git/worktrees/w/config.worktree"},
		{"Submodule", "repo/.git/modules/s/config"},
		{"SubmoduleWorktree", "repo/.git/modules/s/config.worktree"},
		{"Bare", "bare.git/config"},
		{"Home", ".git/config"},
	}
	for _, r := range repositories {
		put(r.config, 0o644, repoConfig)
	}
	put(".npmrc", 0o644, "registry=https://registry.example/\n//registry.example/:_authToken="+plantedSecret+"\n_auth="+plantedSecret+"\nalways-auth=true\n")
	put(".docker/config.json", 0o644, `{"auths":{"registry.example":{"auth":"`+plantedSecret+`"}},"credsStore":"desktop"}`)

	res := s.apply(t, &nodev1.ApplyEnvironmentRequest{SandboxId: id, Revision: 1, Env: map[string]string{"A": "1"},
		Files: []*nodev1.SecretFile{secretFile(".config/team.env", plantedSecret)}})
	if res.Wiped {
		t.Error("a call without wipe_creator_logins reports wiped")
	}
	wipe := &nodev1.ApplyEnvironmentRequest{SandboxId: id, Revision: 2, WipeCreatorLogins: true, OpenIngress: true}
	if res := s.apply(t, wipe); !res.Wiped || res.Revision != 2 {
		t.Fatalf("ApplyEnvironment with the wipe = %v, want wiped at revision 2", res)
	}

	wantGone(t, removed...)
	wantKept(t, kept...)
	for _, tool := range tools {
		t.Run(tool.name, func(t *testing.T) {
			wantGone(t, tool.gone...)
			wantGone(t, tool.dirs...)
			wantKept(t, tool.kept...)
			if tool.check != nil {
				tool.check(t)
			}
		})
	}
	t.Run("Repositories", func(t *testing.T) {
		for _, r := range repositories {
			t.Run(r.name, func(t *testing.T) {
				if got, mode := read(t, r.config); got != repoWant || mode != 0o644 {
					t.Errorf("%s after the wipe: %q mode %o, want %q mode 644", r.config, got, mode, repoWant)
				}
			})
		}
	})
	for _, p := range targets {
		if got, _ := read(t, p); got != "target\n" {
			t.Errorf("%s, a symlink's target, after the wipe: %q, want it untouched", p, got)
		}
	}
	for _, tc := range []struct {
		path, want string
		mode       uint32
	}{
		{".gitconfig", "[user]\n\tname = U\n[alias]\n\tst = status\n[url \"git@git.example:\"]\n\tpushInsteadOf = https://git.example/\n", 0o600},
		{".config/git/config", "[core]\n\teditor = vi\n", 0o644},
		{".npmrc", "registry=https://registry.example/\nalways-auth=true\n", 0o644},
	} {
		if got, mode := read(t, tc.path); got != tc.want || mode != tc.mode {
			t.Errorf("%s after the wipe: %q mode %o, want %q mode %o", tc.path, got, mode, tc.want, tc.mode)
		}
	}
	if r := s.exec(t, id, "grep -rlF -- '"+plantedSecret+"' . 2>/dev/null; printenv BBRAFT_CREATOR_VAR A; true"); r.Stdout != "" {
		t.Errorf("after the wipe the guest still holds the creator's logins: %q", r.Stdout)
	}
	if vm := s.vm(t, id); vm.IngressHeld || vm.EnvironmentRevision != 2 {
		t.Errorf("VM after the wipe: ingress held %v, revision %d", vm.IngressHeld, vm.EnvironmentRevision)
	}

	t.Run("Repeat", func(t *testing.T) {
		if res := s.apply(t, wipe); !res.Wiped || res.Revision != 2 {
			t.Errorf("the same revision again = %v, want the first result, wiped", res)
		}
		if res := s.apply(t, &nodev1.ApplyEnvironmentRequest{SandboxId: id, Revision: 1, WipeCreatorLogins: true}); res.Wiped || res.Revision != 2 {
			t.Errorf("a lower revision = %v, want revision 2, not wiped", res)
		}
	})
	t.Run("RevisionZero", func(t *testing.T) {
		_, err := s.c.ApplyEnvironment(ctx, &nodev1.ApplyEnvironmentRequest{SandboxId: id, WipeCreatorLogins: true, OpenIngress: true})
		wantCode(t, err, codes.InvalidArgument)
	})

	// A second wipe, with files where the first one found the symlinks.
	put(".netrc", 0o600, plantedSecret+"\n")
	put(".aws/credentials", 0o600, plantedSecret+"\n")
	put(".aws/config", 0o644, "kept\n")
	again := &nodev1.ApplyEnvironmentRequest{SandboxId: id, Revision: 3, WipeCreatorLogins: true, OpenIngress: true}
	if res := s.apply(t, again); !res.Wiped || res.Revision != 3 {
		t.Fatalf("ApplyEnvironment with a second wipe = %v, want wiped at revision 3", res)
	}
	t.Run("Netrc", func(t *testing.T) { wantGone(t, ".netrc") })
	t.Run("AWS", func(t *testing.T) {
		wantGone(t, ".aws/credentials")
		wantKept(t, ".aws/config")
	})
}
