package nodefake

// Phase 7: the inspector, file search and logins (node.proto, Phase 7).
//
// The fake image is FakeImageFiles: every fresh fake disk holds them, outside
// home/user and tmp. An inspector reassembles a manifest's tar stream
// (phase2.go) into a directory of its own, which stands for its second disk.
// A regular file there is base when FakeImageFiles holds its path with the
// same mode, size, modification time and contents: the contents stand in for
// the inode number and change time, which a tar does not keep. The fake
// image has no symlinks, so every symlink is user data.

import (
	"archive/tar"
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"golang.org/x/crypto/ssh"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// Limits of the Phase 7 RPCs (node.proto).
const (
	MaxInspectorIdleSeconds = 1800
	DefaultInspectorIdle    = 300 * time.Second
	InspectorLifetime       = 30 * time.Minute
	MaxInspectEntries       = 1_000_000
	MaxInspectPath          = 4096
	DefaultInspectorsMax    = 4

	MaxSearchPaths    = 10_000
	MaxFindMatches    = 1_000
	MaxMatchChars     = 500
	MaxPatternBytes   = 1024
	MaxFindFileBytes  = 5 << 20
	BinaryProbeBytes  = 8 << 10
	MaxWalkErrors     = 100
	WalkGuardEntries  = 500_000
	WalkGuardTime     = 30 * time.Second
	MaxReplacePaths   = 100
	MaxReplaceFile    = 5 << 20
	MaxReplaceResult  = 64 << 20
	MaxReplaceValue   = 64 << 10
	MaxFingerprints   = 1024
	inspectChunkBytes = 1 << 20
)

// inspectorResources is what one inspector takes of the node's capacity.
var inspectorResources = &nodev1.Resources{Vcpus: 1, MemoryMib: 512}

// SystemFiles returns the files every first boot writes, which
// InspectEntry.system marks. Each call returns a new slice.
func SystemFiles() []string {
	return []string{"/etc/machine-id", "/etc/.updated", "/var/.updated", "/etc/ld.so.cache"}
}

// ImageFile is one regular file of the fake image.
type ImageFile struct {
	Path     string // relative to the disk's root
	Contents string
	Mode     fs.FileMode
}

// FakeImageFiles returns the fake image: the base files every fresh fake
// disk holds besides the empty home/user and tmp. Each call returns a new
// slice.
func FakeImageFiles() []ImageFile {
	return []ImageFile{
		{Path: "usr/bin/bash", Contents: "fake bash\n", Mode: 0o755},
	}
}

// fakeImageTime is the modification time of every FakeImageFiles file.
var fakeImageTime = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// writeFakeImage puts FakeImageFiles on a fresh disk.
func writeFakeImage(dir string) error {
	for _, f := range FakeImageFiles() {
		p := filepath.Join(dir, filepath.FromSlash(f.Path))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(p, []byte(f.Contents), f.Mode); err != nil {
			return err
		}
		if err := os.Chmod(p, f.Mode); err != nil { // WriteFile's mode is filtered by umask
			return err
		}
		if err := os.Chtimes(p, fakeImageTime, fakeImageTime); err != nil {
			return err
		}
	}
	return nil
}

// phase7 is the fake's Phase 7 state, embedded in Node. inspectors is
// guarded by Node.mu.
type phase7 struct {
	// DisablePhase7 makes the fake a node of the previous phase: Info reports
	// no Phase 7 capability, the RPCs are UNIMPLEMENTED and
	// wipe_creator_logins is ignored. Set before use.
	DisablePhase7 bool
	// DisableSSHIngress makes the fake a Phase 7 node from before
	// SetSSHIngress: Info reports no ssh_ingress and the RPC is
	// UNIMPLEMENTED. Set before use.
	DisableSSHIngress bool
	// InspectorsMax is InfoResponse.inspectors_max. Set before use.
	InspectorsMax uint32
	// GuestIgnoresWipe makes the "guest" of every VM predate the wipe: it
	// applies an environment without wiping and reports wiped false, so the
	// node fails the call. A test hook, off by default.
	GuestIgnoresWipe bool

	// walkEntries and walkTime replace the walk guard for nodefake's own
	// tests; zero means the contract's values.
	walkEntries int
	walkTime    time.Duration

	inspectors map[string]*inspector
	// sshClosed holds the VMs whose SSH ingress a SetSSHIngress closed.
	// Guarded by Node.mu.
	sshClosed map[string]bool
}

func newPhase7() phase7 {
	return phase7{InspectorsMax: DefaultInspectorsMax, inspectors: map[string]*inspector{}, sshClosed: map[string]bool{}}
}

// phase7Enabled is the guard of every Phase 7 RPC.
func (n *Node) phase7Enabled(rpc string) error {
	if n.DisablePhase7 {
		return status.Errorf(codes.Unimplemented, "%s: this node predates it", rpc)
	}
	return nil
}

// --- The inspector ---------------------------------------------------------------

// inspector is one inspector: a booting one until ready is closed.
type inspector struct {
	id, manifest, image string
	dir                 string // the reassembled disk
	idle                time.Duration
	cancel              context.CancelFunc // the boot
	ready               chan struct{}      // closed when the boot ended
	done                chan struct{}      // closed when it is closed or expired

	// Guarded by Node.mu.
	booted   bool
	expires  time.Time // whatever its calls
	idleFrom time.Time // the end of its last call, or ready
	active   int       // calls in flight
}

func (ins *inspector) idleExpiry() time.Time { return ins.idleFrom.Add(ins.idle) }

// expiredLocked reports whether the node would have deleted ins by now.
func (ins *inspector) expiredLocked(now time.Time) bool {
	if !ins.booted {
		return false
	}
	return now.After(ins.expires) || ins.active == 0 && now.After(ins.idleExpiry())
}

func (ins *inspector) viewLocked() *nodev1.Inspector {
	return &nodev1.Inspector{
		InspectorId:         ins.id,
		ManifestKey:         ins.manifest,
		Image:               ins.image,
		IdleExpiresAtUnixMs: ins.idleExpiry().UnixMilli(),
		ExpiresAtUnixMs:     ins.expires.UnixMilli(),
	}
}

func (n *Node) inspectorDir(id string) string { return filepath.Join(n.root, "inspectors", id) }

// dropInspectorLocked forgets ins and ends its calls. A boot in flight
// removes its files itself when it ends; otherwise they go here. Callers
// hold n.mu.
func (n *Node) dropInspectorLocked(ins *inspector) {
	if n.inspectors[ins.id] == ins {
		delete(n.inspectors, ins.id)
	}
	select {
	case <-ins.done:
	default:
		close(ins.done)
	}
	ins.cancel()
	if ins.booted {
		os.RemoveAll(ins.dir)
	}
}

// purgeInspectorsLocked deletes the expired inspectors. Callers hold n.mu.
func (n *Node) purgeInspectorsLocked(now time.Time) {
	for _, ins := range n.inspectors {
		if ins.expiredLocked(now) {
			n.dropInspectorLocked(ins)
		}
	}
}

// dropAllInspectorsLocked deletes every inspector, as a node start does.
// Callers hold n.mu.
func (n *Node) dropAllInspectorsLocked() {
	for _, ins := range n.inspectors {
		n.dropInspectorLocked(ins)
	}
}

// inspectorsUsingLocked counts the inspectors that hold capacity. Callers
// hold n.mu.
func (n *Node) inspectorsUsingLocked() int { return len(n.inspectors) }

// inspectErr is an inspector error with its InspectError detail.
func inspectErr(code codes.Code, reason nodev1.InspectReason, format string, args ...any) error {
	st, err := status.Newf(code, format, args...).WithDetails(&nodev1.InspectError{Reason: reason})
	if err != nil {
		return status.Errorf(codes.Internal, "inspect error detail: %v", err)
	}
	return st.Err()
}

func unknownInspector(id string) error {
	return inspectErr(codes.NotFound, nodev1.InspectReason_INSPECT_REASON_UNKNOWN_INSPECTOR, "inspector %s not found", id)
}

// validInspectorID: 1 to 64 characters of [A-Za-z0-9_-].
func validInspectorID(id string) bool {
	if id == "" || len(id) > 64 {
		return false
	}
	for _, c := range []byte(id) {
		if !('a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

// validInspectPath applies the inspector path rules.
func validInspectPath(p string) bool {
	return strings.HasPrefix(p, "/") && path.Clean(p) == p && !strings.ContainsRune(p, 0) &&
		len(p) <= MaxInspectPath && utf8.ValidString(p)
}

// OpenInspector implements nodev1.NodeServer.
func (n *Node) OpenInspector(ctx context.Context, req *nodev1.OpenInspectorRequest) (*nodev1.Inspector, error) {
	if err := n.phase7Enabled("OpenInspector"); err != nil {
		return nil, err
	}
	id, key := req.GetInspectorId(), req.GetManifestKey()
	if !validInspectorID(id) {
		return nil, status.Error(codes.InvalidArgument, "inspector_id is not 1 to 64 characters of [A-Za-z0-9_-]")
	}
	if _, _, err := snapformat.ParseManifestKey(key); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "manifest_key: %v", err)
	}
	if req.GetIdleSeconds() > MaxInspectorIdleSeconds {
		return nil, status.Errorf(codes.InvalidArgument, "idle_seconds %d is above %d", req.GetIdleSeconds(), MaxInspectorIdleSeconds)
	}
	idle := DefaultInspectorIdle
	if s := req.GetIdleSeconds(); s > 0 {
		idle = time.Duration(s) * time.Second
	}

	n.mu.Lock()
	n.purgeInspectorsLocked(time.Now())
	if ins, ok := n.inspectors[id]; ok {
		n.mu.Unlock()
		if ins.manifest != key {
			return nil, status.Errorf(codes.AlreadyExists, "inspector %s reads another manifest", id)
		}
		select {
		case <-ins.ready:
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		n.mu.Lock()
		defer n.mu.Unlock()
		if n.inspectors[id] != ins || !ins.booted {
			return nil, status.Errorf(codes.Aborted, "inspector %s was closed while booting", id)
		}
		if ins.active == 0 {
			ins.idleFrom = time.Now()
		}
		return ins.viewLocked(), nil
	}
	if uint32(n.inspectorsUsingLocked()) >= n.InspectorsMax {
		n.mu.Unlock()
		return nil, status.Errorf(codes.ResourceExhausted, "the node holds %d inspectors, at most %d", len(n.inspectors), n.InspectorsMax)
	}
	if !n.roomLocked("", inspectorResources) {
		n.mu.Unlock()
		return nil, status.Error(codes.ResourceExhausted, "no room for an inspector")
	}
	bctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ins := &inspector{
		id: id, manifest: key, dir: n.inspectorDir(id), idle: idle,
		cancel: cancel, ready: make(chan struct{}), done: make(chan struct{}),
	}
	n.inspectors[id] = ins
	n.mu.Unlock()

	image, err := n.bootInspector(bctx, req, ins.dir)
	n.mu.Lock()
	defer n.mu.Unlock()
	defer close(ins.ready)
	if n.inspectors[id] != ins { // closed meanwhile: the fence
		os.RemoveAll(ins.dir)
		return nil, status.Errorf(codes.Aborted, "inspector %s was closed while booting", id)
	}
	if err != nil {
		delete(n.inspectors, id)
		os.RemoveAll(ins.dir)
		return nil, err
	}
	now := time.Now()
	ins.image, ins.booted, ins.idleFrom, ins.expires = image, true, now, now.Add(InspectorLifetime)
	return ins.viewLocked(), nil
}

// bootInspector reassembles the manifest's disk into dir and returns the
// manifest's image. Its errors are OpenInspector's.
func (n *Node) bootInspector(ctx context.Context, req *nodev1.OpenInspectorRequest, dir string) (string, error) {
	if n.Store == nil {
		return "", status.Error(codes.FailedPrecondition, "this node has no object store")
	}
	key := req.GetManifestKey()
	b, err := n.readObject(ctx, key)
	if errors.Is(err, objstore.ErrNotFound) {
		return "", status.Errorf(codes.NotFound, "manifest %s not found", key)
	}
	if err != nil {
		return "", storeError("get manifest", err)
	}
	m, err := snapformat.DecodeManifest(b)
	if err != nil {
		return "", status.Errorf(codes.Internal, "manifest %s: %v", key, err)
	}
	if img := req.GetImage(); img != "" && img != m.Image {
		return "", status.Errorf(codes.InvalidArgument, "image %q is not the manifest's %q", img, m.Image)
	}
	if m.Image != Image {
		return "", status.Errorf(codes.FailedPrecondition, "image %q is not on this node", m.Image)
	}
	if err := checkPhase2b(&nodev1.CreateVMRequest{PrefetchChunks: req.GetPrefetchChunks()}, m); err != nil {
		return "", err
	}
	if err := os.RemoveAll(dir); err != nil {
		return "", status.Errorf(codes.Internal, "inspector disk: %v", err)
	}
	if err := n.restoreManifest(ctx, m, dir); err != nil {
		if ctx.Err() != nil {
			return "", status.FromContextError(ctx.Err()).Err()
		}
		return "", status.Errorf(codes.Internal, "read %s: %v", key, err)
	}
	return m.Image, nil
}

// CloseInspector implements nodev1.NodeServer.
func (n *Node) CloseInspector(_ context.Context, req *nodev1.CloseInspectorRequest) (*nodev1.CloseInspectorResponse, error) {
	if err := n.phase7Enabled("CloseInspector"); err != nil {
		return nil, err
	}
	if !validInspectorID(req.GetInspectorId()) {
		return nil, status.Error(codes.InvalidArgument, "inspector_id is not 1 to 64 characters of [A-Za-z0-9_-]")
	}
	n.mu.Lock()
	ins, ok := n.inspectors[req.GetInspectorId()]
	if ok {
		n.dropInspectorLocked(ins)
	}
	n.mu.Unlock()
	if ok {
		<-ins.ready // a boot in flight has ended and removed its files
		os.RemoveAll(ins.dir)
	}
	return &nodev1.CloseInspectorResponse{}, nil
}

// useInspector marks a call on a ready inspector; release ends it.
func (n *Node) useInspector(id string) (ins *inspector, release func(), err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.purgeInspectorsLocked(time.Now())
	ins, ok := n.inspectors[id]
	if !ok || !ins.booted {
		return nil, nil, unknownInspector(id)
	}
	ins.active++
	return ins, func() {
		n.mu.Lock()
		defer n.mu.Unlock()
		ins.active--
		ins.idleFrom = time.Now()
	}, nil
}

// alive reports why a call on ins must end: closed or past its lifetime.
func (ins *inspector) alive(ctx context.Context) error {
	select {
	case <-ins.done:
		return status.Errorf(codes.Unavailable, "inspector %s was deleted", ins.id)
	default:
	}
	if time.Now().After(ins.expires) {
		return status.Errorf(codes.Unavailable, "inspector %s reached its lifetime", ins.id)
	}
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	return nil
}

// isBase applies the fake's base rule to a regular file of an inspector's
// disk (rel without a leading "/").
func isBase(root *os.Root, rel string, fi fs.FileInfo) (bool, error) {
	image := FakeImageFiles()
	i := slices.IndexFunc(image, func(f ImageFile) bool { return f.Path == rel })
	if i < 0 || !fi.Mode().IsRegular() {
		return false, nil
	}
	f := image[i]
	if fi.Mode().Perm() != f.Mode.Perm() || fi.Size() != int64(len(f.Contents)) || !fi.ModTime().Equal(fakeImageTime) {
		return false, nil
	}
	data, err := root.ReadFile(rel)
	if err != nil {
		return false, err
	}
	return string(data) == f.Contents, nil
}

// inspectWalk walks the inspector disk under rel ("." for the root) in the
// contract's order and calls fn for each regular file or symlink that is
// user data. It counts what it leaves out in sum.
func inspectWalk(ctx context.Context, ins *inspector, root *os.Root, rel string, sum *nodev1.InspectSummary,
	fn func(p string, d fs.DirEntry, fi fs.FileInfo) error,
) error {
	return fs.WalkDir(root.FS(), rel, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if d != nil && d.IsDir() {
				sum.Unreadable++
				return fs.SkipDir
			}
			return err
		}
		if err := ins.alive(ctx); err != nil {
			return err
		}
		abs := "/" + p
		if p == "." {
			abs = "/"
		}
		if !validInspectPath(abs) {
			sum.SkippedOther++
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			return nil
		}
		fi, err := d.Info()
		if err != nil {
			return err
		}
		switch {
		case fi.Mode().IsRegular():
			base, err := isBase(root, p, fi)
			if err != nil {
				return err
			}
			if base {
				sum.SkippedBase++
				return nil
			}
		case fi.Mode()&fs.ModeSymlink != 0:
			target, err := root.Readlink(p)
			if err != nil {
				return err
			}
			if !utf8.ValidString(target) || len(target) > MaxInspectPath {
				sum.SkippedOther++
				return nil
			}
		default:
			sum.SkippedOther++
			return nil
		}
		return fn(abs, d, fi)
	})
}

// inspectEntry describes one user-data entry.
func inspectEntry(root *os.Root, abs string, fi fs.FileInfo) (*nodev1.InspectEntry, error) {
	e := &nodev1.InspectEntry{
		Path:        abs,
		Kind:        nodev1.EntryKind_ENTRY_KIND_FILE,
		Size:        uint64(fi.Size()),
		MtimeUnixNs: fi.ModTime().UnixNano(),
		Mode:        unixMode(fi.Mode()),
		System:      slices.Contains(SystemFiles(), abs),
	}
	if st, ok := fi.Sys().(*syscall.Stat_t); ok {
		e.CtimeUnixNs = st.Ctim.Nano()
	}
	if fi.Mode()&fs.ModeSymlink != 0 {
		target, err := root.Readlink(strings.TrimPrefix(abs, "/"))
		if err != nil {
			return nil, err
		}
		e.Kind, e.LinkTarget, e.Size = nodev1.EntryKind_ENTRY_KIND_SYMLINK, target, uint64(len(target))
	}
	return e, nil
}

// InspectTree implements nodev1.NodeServer.
func (n *Node) InspectTree(req *nodev1.InspectTreeRequest, stream grpc.ServerStreamingServer[nodev1.InspectTreeResponse]) error {
	if err := n.phase7Enabled("InspectTree"); err != nil {
		return err
	}
	if req.GetMaxEntries() > MaxInspectEntries {
		return status.Errorf(codes.InvalidArgument, "max_entries %d is above %d", req.GetMaxEntries(), MaxInspectEntries)
	}
	limit := uint64(cmp.Or(req.GetMaxEntries(), MaxInspectEntries))
	ins, release, err := n.useInspector(req.GetInspectorId())
	if err != nil {
		return err
	}
	defer release()
	root, err := os.OpenRoot(ins.dir)
	if err != nil {
		return status.Errorf(codes.Internal, "open inspector disk: %v", err)
	}
	defer root.Close()

	sum := &nodev1.InspectSummary{}
	err = inspectWalk(stream.Context(), ins, root, ".", sum, func(abs string, _ fs.DirEntry, fi fs.FileInfo) error {
		if sum.FileCount == limit {
			sum.Truncated = true
			return fs.SkipAll
		}
		e, err := inspectEntry(root, abs, fi)
		if err != nil {
			return err
		}
		sum.FileCount++
		if e.Kind == nodev1.EntryKind_ENTRY_KIND_FILE {
			sum.TotalBytes += e.Size
		}
		return stream.Send(&nodev1.InspectTreeResponse{Part: &nodev1.InspectTreeResponse_Entry{Entry: e}})
	})
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return err
		}
		return status.Errorf(codes.Internal, "walk: %v", err)
	}
	return stream.Send(&nodev1.InspectTreeResponse{Part: &nodev1.InspectTreeResponse_Summary{Summary: sum}})
}

// resolveInspectPath finds abs on an inspector disk without following a
// symlink, and returns it relative to the disk (".": the root) with its
// lstat.
func resolveInspectPath(root *os.Root, abs string) (string, fs.FileInfo, error) {
	rel := "."
	fi, err := root.Lstat(rel)
	if err != nil {
		return "", nil, status.Errorf(codes.Internal, "inspector disk: %v", err)
	}
	if abs == "/" {
		return rel, fi, nil
	}
	for elem := range strings.SplitSeq(strings.TrimPrefix(abs, "/"), "/") {
		if !fi.IsDir() {
			return "", nil, inspectErr(codes.NotFound, nodev1.InspectReason_INSPECT_REASON_NO_SUCH_PATH, "%s: no such path", abs)
		}
		rel = path.Join(rel, elem)
		fi, err = root.Lstat(rel)
		if errors.Is(err, fs.ErrNotExist) {
			return "", nil, inspectErr(codes.NotFound, nodev1.InspectReason_INSPECT_REASON_NO_SUCH_PATH, "%s: no such path", abs)
		}
		if err != nil {
			return "", nil, status.Errorf(codes.Internal, "%s: %v", abs, err)
		}
		if fi.Mode()&fs.ModeSymlink != 0 {
			return "", nil, inspectErr(codes.FailedPrecondition, nodev1.InspectReason_INSPECT_REASON_IS_SYMLINK, "%s: a symlink is on the way", abs)
		}
	}
	return rel, fi, nil
}

// chunkWriter sends what is written to it as data messages of at most 1 MiB.
type chunkWriter struct {
	buf  []byte
	send func([]byte) error
}

func (w *chunkWriter) Write(p []byte) (int, error) {
	total := len(p)
	for len(p) > 0 {
		k := min(len(p), inspectChunkBytes-len(w.buf))
		w.buf = append(w.buf, p[:k]...)
		p = p[k:]
		if len(w.buf) == inspectChunkBytes {
			if err := w.flush(); err != nil {
				return total - len(p), err
			}
		}
	}
	return total, nil
}

func (w *chunkWriter) flush() error {
	if len(w.buf) == 0 {
		return nil
	}
	err := w.send(w.buf)
	w.buf = nil
	return err
}

// InspectRead implements nodev1.NodeServer.
func (n *Node) InspectRead(req *nodev1.InspectReadRequest, stream grpc.ServerStreamingServer[nodev1.InspectReadResponse]) error {
	if err := n.phase7Enabled("InspectRead"); err != nil {
		return err
	}
	abs := req.GetPath()
	if !validInspectPath(abs) {
		return status.Error(codes.InvalidArgument, "path is not a clean absolute path of at most 4096 bytes without NUL")
	}
	ins, release, err := n.useInspector(req.GetInspectorId())
	if err != nil {
		return err
	}
	defer release()
	root, err := os.OpenRoot(ins.dir)
	if err != nil {
		return status.Errorf(codes.Internal, "open inspector disk: %v", err)
	}
	defer root.Close()
	rel, fi, err := resolveInspectPath(root, abs)
	if err != nil {
		return err
	}
	ctx := stream.Context()
	w := &chunkWriter{send: func(b []byte) error {
		if err := ins.alive(ctx); err != nil {
			return err
		}
		return stream.Send(&nodev1.InspectReadResponse{Part: &nodev1.InspectReadResponse_Data{Data: bytes.Clone(b)}})
	}}
	info := &nodev1.FileInfo{Path: abs, Name: path.Base(abs), Mode: unixMode(fi.Mode()), ModifiedAtUnixMs: fi.ModTime().UnixMilli()}
	header := &nodev1.InspectReadHeader{Info: info}
	sendHeader := func() error {
		return stream.Send(&nodev1.InspectReadResponse{Part: &nodev1.InspectReadResponse_Header{Header: header}})
	}

	switch {
	case fi.Mode().IsRegular():
		base, err := isBase(root, rel, fi)
		if err != nil {
			return status.Errorf(codes.Internal, "%s: %v", abs, err)
		}
		if base {
			return inspectErr(codes.FailedPrecondition, nodev1.InspectReason_INSPECT_REASON_BASE_IMAGE_FILE, "%s is an unchanged base image file", abs)
		}
		size := uint64(fi.Size())
		if req.GetOffset() > size {
			return status.Errorf(codes.OutOfRange, "offset %d is past the end of %s (%d bytes)", req.GetOffset(), abs, size)
		}
		info.Type, info.Size = nodev1.FileType_FILE_TYPE_REGULAR, fi.Size()
		header.FileCount, header.TotalBytes = 1, size
		f, err := root.Open(rel)
		if err != nil {
			return status.Errorf(codes.Internal, "%s: %v", abs, err)
		}
		defer f.Close()
		if err := sendHeader(); err != nil {
			return err
		}
		left := size - req.GetOffset()
		if l := req.GetLength(); l > 0 {
			left = min(left, l)
		}
		if _, err := io.Copy(w, io.NewSectionReader(f, int64(req.GetOffset()), int64(left))); err != nil {
			return grpcErr(err, abs)
		}
		return grpcErr(w.flush(), abs)
	case fi.IsDir():
		if req.GetOffset() != 0 || req.GetLength() != 0 {
			return status.Error(codes.InvalidArgument, "offset and length are for a regular file")
		}
		return inspectTar(ctx, ins, root, rel, abs, header, sendHeader, w)
	default:
		return status.Errorf(codes.InvalidArgument, "%s is neither a regular file nor a directory", abs)
	}
}

// grpcErr keeps a status error and wraps anything else as INTERNAL.
func grpcErr(err error, what string) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Errorf(codes.Internal, "%s: %v", what, err)
}

// inspectTar streams the user data under the directory rel as a tar
// archive, after the header that counts it.
func inspectTar(ctx context.Context, ins *inspector, root *os.Root, rel, abs string, header *nodev1.InspectReadHeader,
	sendHeader func() error, w *chunkWriter,
) error {
	type item struct {
		rel string // relative to the disk
		fi  fs.FileInfo
	}
	var items []item
	sum := &nodev1.InspectSummary{}
	err := inspectWalk(ctx, ins, root, rel, sum, func(p string, _ fs.DirEntry, fi fs.FileInfo) error {
		items = append(items, item{strings.TrimPrefix(p, "/"), fi})
		if fi.Mode().IsRegular() {
			header.TotalBytes += uint64(fi.Size())
		}
		return nil
	})
	if err != nil {
		return grpcErr(err, abs)
	}
	header.FileCount, header.SkippedBase = uint64(len(items)), sum.SkippedBase
	header.Info.Type, header.Info.Size = nodev1.FileType_FILE_TYPE_DIRECTORY, int64(header.TotalBytes)
	if err := sendHeader(); err != nil {
		return err
	}

	// Names relative to the requested directory.
	name := func(p string) string {
		if rel == "." {
			return p
		}
		return strings.TrimPrefix(p, rel+"/")
	}
	tw := tar.NewWriter(w)
	written := map[string]bool{}
	writeHeader := func(hdr *tar.Header) error {
		hdr.Uname, hdr.Gname = "", ""
		hdr.AccessTime, hdr.ChangeTime = time.Time{}, time.Time{}
		hdr.Format = tar.FormatPAX
		if hdr.ModTime.Before(fakeEpoch) {
			hdr.ModTime = fakeEpoch
		}
		return tw.WriteHeader(hdr)
	}
	for _, it := range items {
		// The directories on the way, outermost first.
		var dirs []string
		for d := path.Dir(it.rel); d != "." && d != rel && !written[d]; d = path.Dir(d) {
			dirs = append(dirs, d)
		}
		slices.Reverse(dirs)
		for _, d := range dirs {
			dfi, err := root.Lstat(d)
			if err != nil {
				return grpcErr(err, abs)
			}
			hdr, err := tar.FileInfoHeader(dfi, "")
			if err != nil {
				return grpcErr(err, abs)
			}
			hdr.Name = name(d) + "/"
			if err := writeHeader(hdr); err != nil {
				return grpcErr(err, abs)
			}
			written[d] = true
		}
		link := ""
		if it.fi.Mode()&fs.ModeSymlink != 0 {
			target, err := root.Readlink(it.rel)
			if err != nil {
				return grpcErr(err, abs)
			}
			link = target
		}
		hdr, err := tar.FileInfoHeader(it.fi, link)
		if err != nil {
			return grpcErr(err, abs)
		}
		hdr.Name = name(it.rel)
		if err := writeHeader(hdr); err != nil {
			return grpcErr(err, abs)
		}
		if it.fi.Mode().IsRegular() {
			f, err := root.Open(it.rel)
			if err != nil {
				return grpcErr(err, abs)
			}
			_, err = io.CopyN(tw, f, hdr.Size)
			f.Close()
			if err != nil {
				return grpcErr(err, abs)
			}
		}
	}
	if err := tw.Close(); err != nil {
		return grpcErr(err, abs)
	}
	return grpcErr(w.flush(), abs)
}

// --- File search -------------------------------------------------------------------

// walkGuard stops a walk after the contract's entries or time.
type walkGuard struct {
	left     int
	deadline time.Time
}

func (n *Node) newWalkGuard() *walkGuard {
	return &walkGuard{
		left:     cmp.Or(n.walkEntries, WalkGuardEntries),
		deadline: time.Now().Add(cmp.Or(n.walkTime, WalkGuardTime)),
	}
}

// visit counts one entry; false means the walk must stop.
func (g *walkGuard) visit() bool {
	g.left--
	return g.left >= 0 && time.Now().Before(g.deadline)
}

// walkErrors collects the errors lines of a walk.
type walkErrors []string

func (e *walkErrors) add(format string, args ...any) {
	if len(*e) < MaxWalkErrors {
		*e = append(*e, fmt.Sprintf(format, args...))
	}
}

// linkOnWayError is lstatNoFollow's error for a symlink among the
// directories on the way to a path.
type linkOnWayError struct {
	Link string // the symlink, relative to the root
}

func (e *linkOnWayError) Error() string { return e.Link + ": a symlink is on the way" }

// lstatNoFollow is root.Lstat(rel) without following any symlink below the
// first `from` elements of rel, which the caller trusts: it lstats each
// directory on the way in turn, from the one of from+1 elements on, and
// the first symlink among them is a *linkOnWayError naming it. No call goes
// through an unchecked element, so none follows a symlink, and none can
// escape the root. The last element is not followed either: a symlink
// there is returned as it is.
func lstatNoFollow(root *os.Root, rel string, from int) (fs.FileInfo, error) {
	parts := strings.Split(rel, "/")
	for i := from + 1; i < len(parts); i++ {
		dir := strings.Join(parts[:i], "/")
		fi, err := root.Lstat(dir)
		if err != nil {
			return nil, err
		}
		if fi.Mode()&fs.ModeSymlink != 0 {
			return nil, &linkOnWayError{Link: dir}
		}
	}
	return root.Lstat(rel)
}

// guestTrusted is lstatNoFollow's `from` for rel relative to a VM's
// directory: the elements above home/user or tmp, which the fake made.
func guestTrusted(rel string) int {
	if rel == homeDir || strings.HasPrefix(rel, homeDir+"/") {
		return strings.Count(homeDir, "/")
	}
	return 0
}

// isLink reports whether lstatNoFollow's result is a symlink: one on the
// way or the entry itself.
func isLink(fi fs.FileInfo, err error) bool {
	if _, ok := errors.AsType[*linkOnWayError](err); ok {
		return true
	}
	return err == nil && fi.Mode()&fs.ModeSymlink != 0
}

// walkStart resolves the starting path of a search or find: a directory, or
// with fileOK a regular file, reached without a symlink.
func (n *Node) walkStart(id, p string, fileOK bool) (root *os.Root, rel string, fi fs.FileInfo, err error) {
	root, rel, canonical, err := n.fileRoot(id, cmp.Or(p, "/home/user"))
	if err != nil {
		return nil, "", nil, err
	}
	fail := func(err error) (*os.Root, string, fs.FileInfo, error) {
		root.Close()
		return nil, "", nil, err
	}
	fi, err = lstatNoFollow(root, rel, guestTrusted(rel))
	if isLink(fi, err) {
		return fail(status.Errorf(codes.InvalidArgument, "%s: a symlink is on the way", canonical))
	}
	if err != nil {
		return fail(fileErr("search", canonical, err))
	}
	if !fi.IsDir() && !(fileOK && fi.Mode().IsRegular()) {
		return fail(status.Errorf(codes.InvalidArgument, "%s: not a directory", canonical))
	}
	return root, rel, fi, nil
}

// SearchFiles implements nodev1.NodeServer.
func (n *Node) SearchFiles(_ context.Context, req *nodev1.SearchFilesRequest) (*nodev1.SearchFilesResponse, error) {
	if err := n.phase7Enabled("SearchFiles"); err != nil {
		return nil, err
	}
	pattern := req.GetPattern()
	if pattern == "" || len(pattern) > MaxPatternBytes {
		return nil, status.Errorf(codes.InvalidArgument, "pattern must be 1 to %d bytes", MaxPatternBytes)
	}
	if _, err := path.Match(pattern, ""); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "pattern: %v", err)
	}
	root, rel, _, err := n.walkStart(req.GetSandboxId(), req.GetPath(), false)
	if err != nil {
		return nil, err
	}
	defer root.Close()

	out := &nodev1.SearchFilesResponse{}
	var errs walkErrors
	guard := n.newWalkGuard()
	err = fs.WalkDir(root.FS(), rel, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			errs.add("/%s: %v", p, err)
			if d != nil && d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if p == rel {
			return nil
		}
		if !guard.visit() {
			out.Truncated = true
			return fs.SkipAll
		}
		if !utf8.ValidString(d.Name()) {
			errs.add("/%s: a name that is not valid UTF-8", path.Dir(p))
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if ok, _ := path.Match(pattern, d.Name()); ok { // the pattern was checked
			if len(out.Paths) == MaxSearchPaths {
				out.Truncated = true
				return fs.SkipAll
			}
			out.Paths = append(out.Paths, "/"+p)
		}
		return nil
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "search: %v", err)
	}
	out.Errors = errs
	return out, nil
}

// findMatcher matches one line.
type findMatcher func(line []byte) bool

// FindInFiles implements nodev1.NodeServer.
func (n *Node) FindInFiles(_ context.Context, req *nodev1.FindInFilesRequest) (*nodev1.FindInFilesResponse, error) {
	if err := n.phase7Enabled("FindInFiles"); err != nil {
		return nil, err
	}
	pattern := req.GetPattern()
	if pattern == "" || len(pattern) > MaxPatternBytes {
		return nil, status.Errorf(codes.InvalidArgument, "pattern must be 1 to %d bytes", MaxPatternBytes)
	}
	match := findMatcher(func(line []byte) bool { return bytes.Contains(line, []byte(pattern)) })
	if req.GetRegex() {
		re, err := regexp.Compile(pattern)
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "regex: %v", err)
		}
		match = re.Match
	}
	root, rel, fi, err := n.walkStart(req.GetSandboxId(), req.GetPath(), true)
	if err != nil {
		return nil, err
	}
	defer root.Close()

	out := &nodev1.FindInFilesResponse{}
	var errs walkErrors
	guard := n.newWalkGuard()
	// scan adds the matches of one regular file; false stops the walk.
	scan := func(p string, size int64) bool {
		if size > MaxFindFileBytes {
			return true
		}
		data, err := root.ReadFile(p)
		if err != nil {
			errs.add("/%s: %v", p, err)
			return true
		}
		if bytes.IndexByte(data[:min(len(data), BinaryProbeBytes)], 0) >= 0 {
			return true
		}
		num := uint32(0)
		for line := range bytes.Lines(data) {
			num++
			line = bytes.TrimSuffix(bytes.TrimSuffix(line, []byte("\n")), []byte("\r"))
			if !match(line) {
				continue
			}
			if len(out.Matches) == MaxFindMatches {
				out.Truncated = true
				return false
			}
			out.Matches = append(out.Matches, &nodev1.FindMatch{Path: "/" + p, Line: num, Content: cutChars(line, MaxMatchChars)})
		}
		if time.Now().After(guard.deadline) {
			out.Truncated = true
			return false
		}
		return true
	}
	if fi.Mode().IsRegular() {
		scan(rel, fi.Size())
		out.Errors = errs
		return out, nil
	}
	err = fs.WalkDir(root.FS(), rel, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			errs.add("/%s: %v", p, err)
			if d != nil && d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if p == rel {
			return nil
		}
		if !guard.visit() {
			out.Truncated = true
			return fs.SkipAll
		}
		if !utf8.ValidString(d.Name()) {
			errs.add("/%s: a name that is not valid UTF-8", path.Dir(p))
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() {
			return nil // directories are entered, symlinks and the rest skipped
		}
		info, err := d.Info()
		if err != nil {
			errs.add("/%s: %v", p, err)
			return nil
		}
		if !scan(p, info.Size()) {
			return fs.SkipAll
		}
		return nil
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "find: %v", err)
	}
	out.Errors = errs
	return out, nil
}

// cutChars returns line as valid UTF-8, cut to its first n code points.
func cutChars(line []byte, n int) string {
	s := strings.ToValidUTF8(string(line), "\uFFFD")
	i := 0
	for k := range s {
		if i == n {
			return s[:k]
		}
		i++
	}
	return s
}

// Values of ReplaceResult.error (node.proto: ReplaceInFiles).
const (
	ReplaceInvalidPath = "invalid_path"
	ReplaceNotFound    = "not_found"
	ReplaceIsSymlink   = "is_symlink"
	ReplaceNotAFile    = "not_a_file"
	ReplaceTooLarge    = "too_large"
	ReplaceFailed      = "failed"
)

// ReplaceInFiles implements nodev1.NodeServer.
func (n *Node) ReplaceInFiles(_ context.Context, req *nodev1.ReplaceInFilesRequest) (*nodev1.ReplaceInFilesResponse, error) {
	if err := n.phase7Enabled("ReplaceInFiles"); err != nil {
		return nil, err
	}
	switch k := len(req.GetPaths()); {
	case k == 0 || k > MaxReplacePaths:
		return nil, status.Errorf(codes.InvalidArgument, "%d paths, want 1 to %d", k, MaxReplacePaths)
	case req.GetPattern() == "" || len(req.GetPattern()) > MaxReplaceValue:
		return nil, status.Errorf(codes.InvalidArgument, "pattern must be 1 to %d bytes", MaxReplaceValue)
	case len(req.GetNewValue()) > MaxReplaceValue:
		return nil, status.Errorf(codes.InvalidArgument, "new_value is above %d bytes", MaxReplaceValue)
	}
	dir, err := n.readyDir(req.GetSandboxId())
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "open vm root: %v", err)
	}
	defer root.Close()
	out := &nodev1.ReplaceInFilesResponse{}
	for _, p := range req.GetPaths() {
		res := &nodev1.ReplaceResult{Path: p}
		k, problem := replaceOne(root, p, []byte(req.GetPattern()), []byte(req.GetNewValue()))
		res.Ok, res.Replacements, res.Error = problem == "", k, problem
		out.Results = append(out.Results, res)
	}
	return out, nil
}

// replaceOne replaces in one file and returns how often, or the problem.
func replaceOne(root *os.Root, p string, pattern, value []byte) (uint32, string) {
	rel, _, err := guestPath(p)
	if err != nil {
		return 0, ReplaceInvalidPath
	}
	fi, err := lstatNoFollow(root, rel, guestTrusted(rel))
	switch {
	case isLink(fi, err):
		return 0, ReplaceIsSymlink
	case errors.Is(err, fs.ErrNotExist), errors.Is(err, syscall.ENOTDIR):
		return 0, ReplaceNotFound
	case err != nil:
		return 0, ReplaceFailed
	case !fi.Mode().IsRegular():
		return 0, ReplaceNotAFile
	case fi.Size() > MaxReplaceFile:
		return 0, ReplaceTooLarge
	}
	data, err := root.ReadFile(rel)
	if err != nil {
		return 0, ReplaceFailed
	}
	k := bytes.Count(data, pattern)
	if k == 0 {
		return 0, ""
	}
	if int64(len(data))+int64(k)*(int64(len(value))-int64(len(pattern))) > MaxReplaceResult {
		return 0, ReplaceTooLarge
	}
	if err := replaceFile(root, rel, bytes.ReplaceAll(data, pattern, value), fi.Mode()); err != nil {
		return 0, ReplaceFailed
	}
	return uint32(k), ""
}

// replaceFile writes data to a new file next to rel and renames it over
// rel, with mode's permission and special bits.
func replaceFile(root *os.Root, rel string, data []byte, mode fs.FileMode) error {
	tmp := path.Join(path.Dir(rel), "."+path.Base(rel)+".bbraft-"+rand.Text())
	f, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, werr := f.Write(data)
	if err := errors.Join(werr, f.Close()); err != nil {
		root.Remove(tmp)
		return err
	}
	if err := root.Chmod(tmp, fileMode(unixMode(mode))); err != nil {
		root.Remove(tmp)
		return err
	}
	if err := root.Rename(tmp, rel); err != nil {
		root.Remove(tmp)
		return err
	}
	return nil
}

// --- Logins ---------------------------------------------------------------------------

// validFingerprint: "SHA256:" and the unpadded standard base64 of 32 bytes.
func validFingerprint(fp string) bool {
	rest, ok := strings.CutPrefix(fp, "SHA256:")
	if !ok || len(rest) != 43 {
		return false
	}
	b, err := base64.RawStdEncoding.Strict().DecodeString(rest)
	return err == nil && len(b) == sha256.Size
}

// RemoveSSHKeys implements nodev1.NodeServer.
func (n *Node) RemoveSSHKeys(_ context.Context, req *nodev1.RemoveSSHKeysRequest) (*nodev1.RemoveSSHKeysResponse, error) {
	if err := n.phase7Enabled("RemoveSSHKeys"); err != nil {
		return nil, err
	}
	if len(req.GetFingerprints()) > MaxFingerprints {
		return nil, status.Errorf(codes.InvalidArgument, "%d fingerprints, at most %d", len(req.GetFingerprints()), MaxFingerprints)
	}
	for _, fp := range req.GetFingerprints() {
		if !validFingerprint(fp) {
			return nil, status.Errorf(codes.InvalidArgument, "fingerprint %q is not SHA256: and 43 characters of base64", fp)
		}
	}
	dir, err := n.readyDir(req.GetSandboxId())
	if err != nil {
		return nil, err
	}
	home, err := os.OpenRoot(filepath.Join(dir, homeDir))
	if err != nil {
		return nil, status.Errorf(codes.Internal, "open home: %v", err)
	}
	defer home.Close()
	const authPath = ".ssh/authorized_keys"
	n.mu.Lock() // serialized with AddSSHKey
	defer n.mu.Unlock()
	fi, err := lstatNoFollow(home, authPath, 0)
	if len(req.GetFingerprints()) == 0 || errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
		return &nodev1.RemoveSSHKeysResponse{}, nil
	}
	if isLink(fi, err) {
		return nil, status.Error(codes.InvalidArgument, "~/.ssh or its authorized_keys is a symlink")
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "authorized_keys: %v", err)
	}
	if !fi.Mode().IsRegular() {
		return &nodev1.RemoveSSHKeysResponse{}, nil
	}
	data, err := home.ReadFile(authPath)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "authorized_keys: %v", err)
	}
	var kept []byte
	removed := uint32(0)
	for line := range bytes.Lines(data) {
		if pk, _, _, _, err := ssh.ParseAuthorizedKey(line); err == nil &&
			slices.Contains(req.GetFingerprints(), ssh.FingerprintSHA256(pk)) {
			removed++
			continue
		}
		kept = append(kept, line...)
	}
	if removed == 0 {
		return &nodev1.RemoveSSHKeysResponse{}, nil
	}
	if err := replaceFile(home, authPath, kept, 0o600); err != nil {
		return nil, status.Errorf(codes.Internal, "authorized_keys: %v", err)
	}
	return &nodev1.RemoveSSHKeysResponse{RemovedLines: removed}, nil
}

// --- SSH ingress on request -------------------------------------------------------

// SetSSHIngress implements nodev1.NodeServer. The fake has no network: it
// records and reports the state, which StopVM, StartVM, ResetVM, SuspendVM,
// RestartNode and CrashNode keep and DeleteVM ends (sshClosed).
func (n *Node) SetSSHIngress(_ context.Context, req *nodev1.SetSSHIngressRequest) (*nodev1.VM, error) {
	if n.DisablePhase7 || n.DisableSSHIngress {
		return nil, status.Error(codes.Unimplemented, "SetSSHIngress: this node predates it")
	}
	id := req.GetSandboxId()
	n.mu.Lock()
	defer n.mu.Unlock()
	vm, ok := n.vms[id]
	if !ok || n.closing[id] > 0 {
		return nil, status.Errorf(codes.NotFound, "sandbox %s not found", id)
	}
	n.refreshLocked(vm)
	switch vm.State {
	case nodev1.VMState_VM_STATE_BOOTING, nodev1.VMState_VM_STATE_STOPPING:
		return nil, status.Errorf(codes.FailedPrecondition, "sandbox %s is %s", id, vm.State)
	}
	if req.GetOpen() {
		delete(n.sshClosed, id)
	} else {
		n.sshClosed[id] = true
	}
	return n.viewLocked(vm), nil
}

// phase7ViewLocked adds the Phase 7 fields to a copy of a VM. Callers hold
// n.mu.
func (n *Node) phase7ViewLocked(out *nodev1.VM) {
	out.SshIngressClosed = n.sshClosed[out.SandboxId]
}

// wipeRemoved are the files and directories a wipe removes whole, relative
// to /home/user (node.proto: ApplyEnvironment).
var wipeRemoved = []string{
	".git-credentials",
	".config/git/credentials",
	".config/gh/hosts.yml",
	".netrc",
	".aws/credentials",
	".config/gcloud/credentials.db",
	".config/gcloud/access_tokens.db",
	".config/gcloud/application_default_credentials.json",
	".config/gcloud/legacy_credentials",
	".codex/auth.json",
	".codex/.credentials.json",
	".codex/secrets",
	".claude/.credentials.json",
	".claude/backups",
	".config/anthropic/credentials",
	".gemini/oauth_creds.json",
	".gemini/gemini-credentials.json",
	".gemini/mcp-oauth-tokens.json",
	".gemini/mcp-oauth-tokens-v2.json",
	".gemini/a2a-oauth-tokens.json",
	".gemini/google_accounts.json",
	".local/share/opencode/auth.json",
	".local/share/opencode/mcp-auth.json",
	".local/share/opencode/opencode.db",
	".local/share/opencode/opencode.db-wal",
	".local/share/opencode/opencode.db-shm",
	".local/share/opencode/opencode-next.db",
	".local/share/opencode/opencode-next.db-wal",
	".local/share/opencode/opencode-next.db-shm",
	".azure/msal_token_cache.json",
	".azure/msal_token_cache.bin",
	".azure/service_principal_entries.json",
	".azure/service_principal_entries.bin",
	".azure/accessTokens.json",
	".azure/azureProfile.json",
	".pi/agent/auth.json",
	".prime/agent/auth.json",
}

// wipeRewrite is a file a wipe rewrites, relative to /home/user, with the
// rewrite: it returns the new contents, or ok false to remove the file whole.
type wipeRewrite struct {
	path    string
	rewrite func([]byte) (out []byte, ok bool)
}

// wipeRewritten are the files a wipe rewrites, besides wipeRepositories.
var wipeRewritten = []wipeRewrite{
	{".gitconfig", dropCredentialSections},
	{".config/git/config", dropCredentialSections},
	{".npmrc", dropNpmAuth},
	{".docker/config.json", dropDockerAuths},
	{".claude.json", dropClaudeLogin},
}

// wipeRepositories returns the git configuration files of the repositories
// that are direct children of the home directory, bare ones included, and of
// one made of the home directory itself, with their worktrees and submodules.
// A symlinked child is not followed. The best-effort walk for deeper
// repositories is not modelled: nothing may count on it.
func wipeRepositories(home *os.Root) ([]wipeRewrite, error) {
	children, err := fs.ReadDir(home.FS(), ".")
	if err != nil {
		return nil, err
	}
	names := []string{"config", "config.worktree"}
	var out []wipeRewrite
	for _, c := range children {
		if !c.IsDir() {
			continue
		}
		git := c.Name() // a bare repository, or the .git of the home directory
		if !isGitDir(home, git) {
			git += "/.git"
		}
		for _, name := range names {
			out = append(out, wipeRewrite{git + "/" + name, dropCredentialSections})
		}
		for _, below := range []string{"worktrees", "modules"} {
			if fi, err := lstatNoFollow(home, git+"/"+below, 0); err != nil || !fi.IsDir() {
				continue // none, or a symlink on the way, which .git/config removes
			}
			err := fs.WalkDir(home.FS(), git+"/"+below, func(p string, d fs.DirEntry, err error) error {
				if err == nil && slices.Contains(names, d.Name()) && !d.IsDir() {
					out = append(out, wipeRewrite{p, dropCredentialSections})
				}
				return err
			})
			if err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

// isGitDir reports whether dir looks like a git directory, by what git itself
// looks for: HEAD, objects and refs. The last two can be symlinks.
func isGitDir(home *os.Root, dir string) bool {
	if fi, err := home.Lstat(dir + "/HEAD"); err != nil || fi.IsDir() {
		return false
	}
	for _, name := range []string{"objects", "refs"} {
		if fi, err := home.Lstat(dir + "/" + name); err != nil || !fi.IsDir() && fi.Mode()&fs.ModeSymlink == 0 {
			return false
		}
	}
	return true
}

// wipeLoginsLocked removes the wipe list under a VM's home, without
// following a symlink: a symlink at a listed path, or on the way to one,
// is removed itself, never its target. Callers hold n.mu.
func (n *Node) wipeLoginsLocked(id string, home *os.Root) error {
	// remove removes one entry itself, unless it lies on a read-only mount.
	remove := func(p string, all bool) error {
		if n.readOnlyLocked(id, p) {
			return fmt.Errorf("wipe %q: %w", p, syscall.EROFS)
		}
		rm := home.Remove
		if all {
			rm = home.RemoveAll
		}
		if err := rm(p); err != nil {
			return fmt.Errorf("wipe %q: %w", p, err)
		}
		return nil
	}
	// reach looks a listed path up without following a symlink: fi nil
	// means nothing is left to do, a symlink on the way having been
	// removed. A symlink at the path itself is returned; Remove and
	// RemoveAll then remove the link, not its target.
	reach := func(p string) (fs.FileInfo, error) {
		fi, err := lstatNoFollow(home, p, 0)
		if link, ok := errors.AsType[*linkOnWayError](err); ok {
			return nil, remove(link.Link, false)
		}
		switch {
		case errors.Is(err, fs.ErrNotExist), errors.Is(err, syscall.ENOTDIR):
			return nil, nil
		case err != nil:
			return nil, fmt.Errorf("wipe %q: %w", p, err)
		}
		return fi, nil
	}
	for _, p := range wipeRemoved {
		if fi, err := reach(p); err != nil {
			return err
		} else if fi != nil {
			if err := remove(p, true); err != nil {
				return err
			}
		}
	}
	repositories, err := wipeRepositories(home)
	if err != nil {
		return fmt.Errorf("wipe: %w", err)
	}
	for _, w := range slices.Concat(wipeRewritten, repositories) {
		fi, err := reach(w.path)
		if err != nil {
			return err
		}
		if fi == nil || fi.IsDir() {
			continue
		}
		if !fi.Mode().IsRegular() { // a symlink or another entry goes itself
			if err := remove(w.path, false); err != nil {
				return err
			}
			continue
		}
		if n.readOnlyLocked(id, w.path) {
			return fmt.Errorf("wipe %q: %w", w.path, syscall.EROFS)
		}
		data, err := home.ReadFile(w.path)
		if err != nil {
			return fmt.Errorf("wipe %q: %w", w.path, err)
		}
		out, ok := w.rewrite(data)
		switch {
		case !ok:
			err = home.Remove(w.path)
		case !bytes.Equal(out, data):
			err = replaceFile(home, w.path, out, fi.Mode())
		}
		if err != nil {
			return fmt.Errorf("wipe %q: %w", w.path, err)
		}
	}
	return nil
}

// dropCredentialSections takes the logins out of a git config file: every
// [credential] and [credential "<url>"] section, every [url "<url>"] section
// whose <url> has a login, every http.extraHeader that is an Authorization
// header, and the login in the URLs of remotes and submodules. It works line
// by line: the fake needs no continued lines or quoted URLs.
func dropCredentialSections(data []byte) ([]byte, bool) {
	var out []byte
	section, skip := "", false
	for line := range bytes.Lines(data) {
		if name, sub, ok := gitSection(line); ok {
			section = strings.ToLower(name)
			from, to := urlLogin(sub)
			skip = section == "credential" || section == "url" && from < to
		}
		if skip {
			continue
		}
		key, value, _ := bytes.Cut(line, []byte("="))
		switch section + "." + strings.ToLower(string(bytes.TrimSpace(key))) {
		case "http.extraheader":
			name, _, ok := strings.Cut(strings.Trim(string(value), " \t\r\n\""), ":")
			if ok && strings.EqualFold(strings.TrimSpace(name), "authorization") {
				continue
			}
		case "remote.url", "remote.pushurl", "submodule.url":
			from, to := urlLogin(string(value))
			at := len(line) - len(value)
			line = slices.Concat(line[:at+from], line[at+to:])
		}
		out = append(out, line...)
	}
	return out, true
}

// gitSection splits a git config section header line, `[name]`,
// `[name "sub"]` (with \" and \\ escapes) or the old `[name.sub]`, into
// its name and subsection; ok is false for any other line.
func gitSection(line []byte) (name, sub string, ok bool) {
	t := bytes.TrimSpace(line)
	if len(t) == 0 || t[0] != '[' {
		return "", "", false
	}
	rest := bytes.TrimLeft(t[1:], " \t")
	end := bytes.IndexAny(rest, " \t\".]")
	if end < 0 {
		return string(rest), "", true
	}
	name, rest = string(rest[:end]), rest[end:]
	if rest[0] == '.' {
		s, _, _ := bytes.Cut(rest[1:], []byte("]"))
		return name, string(s), true
	}
	rest = bytes.TrimLeft(rest, " \t")
	if len(rest) == 0 || rest[0] != '"' {
		return name, "", true
	}
	var b strings.Builder
	for i := 1; i < len(rest) && rest[i] != '"'; i++ {
		if rest[i] == '\\' && i+1 < len(rest) {
			i++
		}
		b.WriteByte(rest[i])
	}
	return name, b.String(), true
}

// urlLogin returns the part u[from:to] of a URL that is a login: for http and
// https all user information with its "@", where a token looks like a user
// name; for another scheme only a password with its ":". It is empty without
// one.
func urlLogin(u string) (from, to int) {
	scheme, rest, ok := strings.Cut(u, "://")
	if !ok {
		return 0, 0
	}
	start := len(scheme) + len("://")
	if i := strings.IndexAny(rest, "/?#"); i >= 0 {
		rest = rest[:i]
	}
	at := strings.LastIndexByte(rest, '@')
	if at < 0 {
		return 0, 0
	}
	switch strings.ToLower(strings.TrimSpace(scheme)) {
	case "http", "https":
		return start, start + at + 1
	}
	if colon := strings.IndexByte(rest[:at], ':'); colon >= 0 {
		return start + colon, start + at
	}
	return 0, 0
}

// dropNpmAuth removes the lines of an .npmrc whose key is _authToken, _auth
// or _password, alone or after a registry prefix.
func dropNpmAuth(data []byte) ([]byte, bool) {
	var out []byte
	for line := range bytes.Lines(data) {
		key, _, found := bytes.Cut(line, []byte("="))
		k := string(bytes.TrimSpace(key))
		if found && slices.ContainsFunc([]string{"_authToken", "_auth", "_password"}, func(name string) bool {
			return k == name || strings.HasSuffix(k, ":"+name)
		}) {
			continue
		}
		out = append(out, line...)
	}
	return out, true
}

// dropDockerAuths empties the "auths" object of a Docker config file; a
// file that is not one JSON object goes whole.
func dropDockerAuths(data []byte) ([]byte, bool) {
	var m map[string]jsontext.Value
	if err := json.Unmarshal(data, &m); err != nil || m == nil {
		return nil, false
	}
	auths, ok := m["auths"]
	if !ok {
		return data, true
	}
	var entries map[string]jsontext.Value
	if err := json.Unmarshal(auths, &entries); err == nil && entries != nil && len(entries) == 0 {
		return data, true
	}
	m["auths"] = jsontext.Value("{}")
	out, err := json.Marshal(m, json.Deterministic(true))
	if err != nil {
		return nil, false
	}
	return out, true
}

// dropClaudeLogin removes the members primaryApiKey and oauthAccount of a
// .claude.json; a file that is not one JSON object goes whole.
func dropClaudeLogin(data []byte) ([]byte, bool) {
	var m map[string]jsontext.Value
	if err := json.Unmarshal(data, &m); err != nil || m == nil {
		return nil, false
	}
	before := len(m)
	delete(m, "primaryApiKey")
	delete(m, "oauthAccount")
	if len(m) == before {
		return data, true
	}
	out, err := json.Marshal(m, json.Deterministic(true))
	if err != nil {
		return nil, false
	}
	return out, true
}
