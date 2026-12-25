package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"uuid"

	"golang.org/x/sys/unix"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/node/jailer"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
)

// ProbeDirName is the fixed, never-removed parent of CPU probe scratch under
// the node data directory.
const ProbeDirName = "probe"

// InspectorDirName is the same for the scratch of snapshot inspectors.
const InspectorDirName = "inspector"

// The two scratch entries of an attempt, in either parent.
const (
	probeControlSuffix = ".control"
	probeSerialSuffix  = ".serial"
	// reclaimVMsDir is storage's vms/ directory, the parent of every box.
	reclaimVMsDir = "vms"
	// reclaimDiskName is storage's overlay name inside a box.
	reclaimDiskName = "disk.qcow2"
)

// JailReclaimer is the jailer's mandatory reclaim policy, independent of any
// node.Manager: it owns its own no-follow roots on the data directory and its
// probe and inspector parents, takes no lock (storage.Store keeps the only
// node.lock) and never calls the jailer or takes node locks. It is built
// before the jailer and closed after it.
type JailReclaimer struct {
	dataDir   string
	data      *os.Root
	probe     *os.Root
	inspector *os.Root
	// imageDir and images are the image root tool records may name.
	imageDir string
	images   *os.Root
	// sync makes one pinned entry durable (test seam; nil: File.Sync).
	sync func(*os.File) error
}

// NewJailReclaimer opens the data directory and its probe and inspector
// parents. The data directory's parent must already exist; each root is created 0700 when
// missing. Its parent's directory barrier runs on the creating and on the
// existing-entry path alike, so a construction that failed after a create
// is completed durably by the next one. The opened root itself, not an
// earlier path lookup, must be a directory owned by the node's euid with a
// safe mode, and must be the inode its name holds without following a final
// symlink; a foreign or replaced root is refused, never chmodded, chowned,
// adopted or removed. The data directory, which storage may have created
// 0755, is accepted as long as neither group nor others can write it; the
// probe and inspector parents must be 0700.
//
// imageDir is the image root tool records may name (TargetRootImages). It
// must already exist: it is never created, and its opened inode is bound
// and validated like the data root's (owner, type, no group/other write, no
// final symlink).
func NewJailReclaimer(ctx context.Context, dataDir, imageDir string) (*JailReclaimer, error) {
	return newJailReclaimer(ctx, dataDir, imageDir, reclaimRootOps{})
}

// reclaimRootOps are the per-instance seams of root construction.
type reclaimRootOps struct {
	// syncDir is a root parent's directory barrier (nil: File.Sync).
	syncDir func(*os.File) error
	// beforeBind runs after a root's create-or-discover and its parent
	// barrier, before the root is opened and bound.
	beforeBind func(path string)
}

func newJailReclaimer(ctx context.Context, dataDir, imageDir string, ops reclaimRootOps) (_ *JailReclaimer, err error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("node: jail reclaimer: %w", context.Cause(ctx))
	}
	if dataDir == "" {
		return nil, errors.New("node: jail reclaimer: empty data directory")
	}
	abs, err := filepath.Abs(dataDir)
	if err != nil {
		return nil, fmt.Errorf("node: jail reclaimer: %w", err)
	}
	if abs == "/" {
		return nil, errors.New("node: jail reclaimer: refusing / as the data directory")
	}
	parent, err := os.OpenRoot(filepath.Dir(abs))
	if err != nil {
		return nil, fmt.Errorf("node: jail reclaimer: the data directory's parent must exist: %w", err)
	}
	defer parent.Close()
	r := &JailReclaimer{dataDir: abs, imageDir: imageDir}
	defer func() {
		if err != nil {
			r.Close()
		}
	}()
	if r.data, err = bindReclaimRoot(ctx, parent, filepath.Base(abs), abs, 0o022, ops); err != nil {
		return nil, err
	}
	if r.probe, err = bindReclaimRoot(ctx, r.data, ProbeDirName, filepath.Join(abs, ProbeDirName), 0o077, ops); err != nil {
		return nil, err
	}
	if r.inspector, err = bindReclaimRoot(ctx, r.data, InspectorDirName, filepath.Join(abs, InspectorDirName), 0o077, ops); err != nil {
		return nil, err
	}
	if r.images, err = bindImagesRoot(ctx, imageDir); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("node: jail reclaimer: %w", context.Cause(ctx))
	}
	return r, nil
}

// bindImagesRoot binds the existing image root without creating anything.
func bindImagesRoot(ctx context.Context, imageDir string) (*os.Root, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("node: jail reclaimer: %w", context.Cause(ctx))
	}
	if imageDir == "" {
		return nil, errors.New("node: jail reclaimer: empty image directory")
	}
	abs, err := filepath.Abs(imageDir)
	if err != nil {
		return nil, fmt.Errorf("node: jail reclaimer: %w", err)
	}
	parent, err := os.OpenRoot(filepath.Dir(abs))
	if err != nil {
		return nil, fmt.Errorf("node: jail reclaimer: the image directory's parent: %w", err)
	}
	defer parent.Close()
	root, err := parent.OpenRoot(filepath.Base(abs))
	if err != nil {
		return nil, fmt.Errorf("node: jail reclaimer: the image directory must exist: %w", err)
	}
	if err := checkBoundRoot(parent, filepath.Base(abs), abs, root, 0o022); err != nil {
		root.Close()
		return nil, err
	}
	return root, nil
}

// checkBoundRoot validates an opened root's own inode (owner, type, mode
// sharing no bit with forbidden) and that name, not followed, is it.
func checkBoundRoot(parent *os.Root, name, full string, root *os.Root, forbidden os.FileMode) error {
	opened, err := root.Stat(".")
	if err != nil {
		return fmt.Errorf("node: jail reclaimer: %s: %w", full, err)
	}
	if err := checkReclaimDir(full, opened, forbidden); err != nil {
		return err
	}
	named, err := parent.Lstat(name)
	if err != nil || named.Mode()&os.ModeSymlink != 0 || !os.SameFile(named, opened) {
		return fmt.Errorf("node: jail reclaimer: %s changed while it was bound", full)
	}
	return nil
}

// bindReclaimRoot creates name (0700) in parent when missing, runs parent's
// directory barrier on both paths, then opens name and validates the opened
// inode itself: owner, type and a mode sharing no bit with forbidden, and
// that name, without following it, is that same directory.
func bindReclaimRoot(ctx context.Context, parent *os.Root, name, full string, forbidden os.FileMode, ops reclaimRootOps) (*os.Root, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("node: jail reclaimer: %w", context.Cause(ctx))
	}
	if err := parent.Mkdir(name, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return nil, fmt.Errorf("node: jail reclaimer: create %s: %w", full, err)
	}
	dir, err := parent.OpenFile(".", os.O_RDONLY|syscall.O_DIRECTORY, 0)
	if err != nil {
		return nil, fmt.Errorf("node: jail reclaimer: open the parent of %s: %w", full, err)
	}
	sync := ops.syncDir
	if sync == nil {
		sync = (*os.File).Sync
	}
	err = errors.Join(sync(dir), dir.Close())
	if err != nil {
		return nil, fmt.Errorf("node: jail reclaimer: sync the parent of %s: %w", full, err)
	}
	if ops.beforeBind != nil {
		ops.beforeBind(full)
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("node: jail reclaimer: %w", context.Cause(ctx))
	}
	root, err := parent.OpenRoot(name)
	if err != nil {
		return nil, fmt.Errorf("node: jail reclaimer: open %s: %w", full, err)
	}
	opened, err := root.Stat(".")
	if err == nil {
		err = checkReclaimDir(full, opened, forbidden)
	}
	if err == nil {
		named, lerr := parent.Lstat(name)
		if lerr != nil || named.Mode()&os.ModeSymlink != 0 || !os.SameFile(named, opened) {
			err = fmt.Errorf("node: jail reclaimer: %s changed while it was bound", full)
		}
	}
	if err != nil {
		root.Close()
		return nil, err
	}
	return root, nil
}

func checkReclaimDir(dir string, info os.FileInfo, forbidden os.FileMode) error {
	st, ok := info.Sys().(*syscall.Stat_t)
	switch {
	case info.Mode()&os.ModeSymlink != 0 || !info.IsDir():
		return fmt.Errorf("node: jail reclaimer: %s is not a directory", dir)
	case !ok || int(st.Uid) != os.Geteuid():
		return fmt.Errorf("node: jail reclaimer: %s is not owned by the node", dir)
	case info.Mode()&(os.ModeSetuid|os.ModeSetgid|os.ModeSticky) != 0 || info.Mode().Perm()&forbidden != 0:
		return fmt.Errorf("node: jail reclaimer: %s has unsafe mode %v", dir, info.Mode())
	}
	return nil
}

// syncEntry makes one entry durable through the sync seam.
func (r *JailReclaimer) syncEntry(ctx context.Context, f *os.File) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("sync %s: %w", f.Name(), context.Cause(ctx))
	}
	sync := r.sync
	if sync == nil {
		sync = (*os.File).Sync
	}
	if err := sync(f); err != nil {
		return fmt.Errorf("sync %s: %w", f.Name(), err)
	}
	return nil
}

// Reclaim is jailer.Config.Reclaim: it dispatches on the record kind (vm,
// probe, inspector, tool); any other kind is an error that retains the reservation.
func (r *JailReclaimer) Reclaim(ctx context.Context, rec jailer.Record) error {
	switch rec.Kind {
	case jailer.KindVM:
		return r.reclaimVM(ctx, rec)
	case jailer.KindProbe:
		return r.reclaimProbe(ctx, rec)
	case jailer.KindInspector:
		return r.reclaimInspector(ctx, rec)
	case jailer.KindTool:
		return r.reclaimTool(ctx, rec)
	default:
		return fmt.Errorf("node: reclaim %s: unsupported record kind %q", rec.SandboxID, rec.Kind)
	}
}

// reclaimPin is one opened entry a reclaim restores.
type reclaimPin struct {
	name string
	file *os.File
	mode os.FileMode
}

// checkPinIdentity requires f to be the inode dev/ino.
func checkPinIdentity(f *os.File, dev, ino uint64) error {
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		return err
	}
	if st.Dev != dev || st.Ino != ino {
		return errors.New("is not the attempt's inode; preserving it")
	}
	return nil
}

// controlSockets returns the control directory's only permitted entries,
// all removed by reclaim: the attempt's QMP and console sockets and a
// maintenance session's NBD socket, each a socket owned by uid, and the node's
// lazy.sock, a socket owned by uid (handed over at Start) or by the node
// (never handed over). Removing lazy.sock rather than giving it back keeps
// an impostor bound there by the VM out of the next launch, and a later VM
// given the same uid out of a live export: the node binds a fresh socket for
// every launch (jailer.LaunchSpec.LazySocket). The directory is VM-writable:
// at most one entry beyond the supported ones is read, so an attacker-sized
// directory is refused, not walked.
func controlSockets(control *os.File, uid uint32) ([]string, error) {
	known := []string{qemu.QMPFilename, qemu.SerialSocketFilename, storage.NBDSocketName, jailer.LazySocketName}
	entries, err := control.ReadDir(len(known) + 1)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("read control: %w", err)
	}
	if len(entries) > len(known) {
		return nil, errors.New("control directory holds more than its QMP, console, NBD and lazy sockets; preserving it")
	}
	var sockets []string
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			return nil, fmt.Errorf("control entry %s: %w", entry.Name(), err)
		}
		st, _ := info.Sys().(*syscall.Stat_t)
		owned := st != nil && (st.Uid == uid || entry.Name() == jailer.LazySocketName && st.Uid == uint32(os.Geteuid()))
		if !slices.Contains(known, entry.Name()) || info.Mode()&os.ModeSocket == 0 || !owned {
			return nil, fmt.Errorf("foreign control entry %q; preserving it", entry.Name())
		}
		sockets = append(sockets, entry.Name())
	}
	return sockets, nil
}

func removeSockets(control *os.File, sockets []string) error {
	for _, name := range sockets {
		if err := unix.Unlinkat(int(control.Fd()), name, 0); err != nil && !errors.Is(err, unix.ENOENT) {
			return fmt.Errorf("remove %s: %w", name, err)
		}
	}
	return nil
}

// reclaimVM is the VM kind's reclaim policy: it returns the control
// directory, console log and overlay a dead attempt held to the node's own
// ownership, verified by the record's inodes. Every identity is verified
// before anything changes; a foreign or replaced entry fails the reclaim and
// is left untouched. Each entry's ownership, mode (and, for the control
// directory, the socket removal) is durable before success, because the
// jailer then removes the record and may hand the uid to another VM. A
// failed step leaves the reservation retained; a retry by the same record
// redoes every idempotent step and barrier.
func (r *JailReclaimer) reclaimVM(ctx context.Context, rec jailer.Record) (returnErr error) {
	defer func() {
		if returnErr != nil {
			returnErr = fmt.Errorf("node: reclaim %s: %w", rec.SandboxID, returnErr)
		}
	}()
	if err := ctx.Err(); err != nil {
		return context.Cause(ctx)
	}
	if !ids.ValidSandbox(rec.SandboxID) {
		return fmt.Errorf("%q is not a sandbox id", rec.SandboxID)
	}
	box, err := r.data.OpenRoot(path.Join(reclaimVMsDir, rec.SandboxID))
	if err != nil {
		return fmt.Errorf("open vm root: %w", err)
	}
	defer box.Close()
	var pins []reclaimPin
	defer func() {
		for _, p := range pins {
			p.file.Close()
		}
	}()
	for _, want := range []struct {
		name     string
		flag     int
		dev, ino uint64
		mode     os.FileMode
	}{
		{storage.ControlDirName, os.O_RDONLY | syscall.O_DIRECTORY, rec.ControlDev, rec.ControlIno, 0o700},
		{storage.ConsoleLogName, os.O_RDONLY, rec.LogDev, rec.LogIno, 0o600},
		{reclaimDiskName, os.O_RDONLY, rec.TargetDev, rec.TargetIno, 0o600},
	} {
		f, err := openNoFollowChecked(box, want.name, want.flag&^syscall.O_DIRECTORY, want.flag&syscall.O_DIRECTORY != 0)
		if err != nil {
			return err
		}
		pins = append(pins, reclaimPin{want.name, f, want.mode})
		if err := checkPinIdentity(f, want.dev, want.ino); err != nil {
			return fmt.Errorf("%s %w", want.name, err)
		}
	}
	sockets, err := controlSockets(pins[0].file, rec.UID)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return context.Cause(ctx)
	}
	if err := removeSockets(pins[0].file, sockets); err != nil {
		return err
	}
	uid, gid := os.Geteuid(), os.Getegid()
	for _, p := range pins {
		if err := ctx.Err(); err != nil {
			return context.Cause(ctx)
		}
		if err := p.file.Chown(uid, gid); err != nil {
			return fmt.Errorf("own %s: %w", p.name, err)
		}
		if err := p.file.Chmod(p.mode); err != nil {
			return fmt.Errorf("protect %s: %w", p.name, err)
		}
		if err := r.syncEntry(ctx, p.file); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return context.Cause(ctx)
	}
	return nil
}

// reclaimTool is the tool kind's reclaim policy: a shared-ro target (an
// immutable image base) is never touched; a group-ro or owner-rw target is
// pinned at TargetPath under its TargetRoot without following symlinks,
// required to be the record's inode, returned to the node's owner with mode
// 0600 and made durable. Only data-root targets may be non-shared. A moved,
// replaced or foreign target fails the reclaim and is left untouched.
func (r *JailReclaimer) reclaimTool(ctx context.Context, rec jailer.Record) (returnErr error) {
	defer func() {
		if returnErr != nil {
			returnErr = fmt.Errorf("node: reclaim tool %s: %w", rec.SandboxID, returnErr)
		}
	}()
	if err := ctx.Err(); err != nil {
		return context.Cause(ctx)
	}
	p := rec.TargetPath
	if p == "" || path.IsAbs(p) || path.Clean(p) != p || p == ".." || strings.HasPrefix(p, "../") || rec.TargetIno == 0 {
		return fmt.Errorf("unsafe target %q", p)
	}
	var root *os.Root
	switch rec.TargetRoot {
	case jailer.TargetRootData:
		root = r.data
	case jailer.TargetRootImages:
		root = r.images
	default:
		return fmt.Errorf("unknown target root %q", rec.TargetRoot)
	}
	switch rec.TargetAccess {
	case jailer.AccessShared:
		// A verified immutable base is never chowned or chmodded.
		return nil
	case jailer.AccessGroupRO, jailer.AccessOwnerRW:
	default:
		return fmt.Errorf("unknown target access %q", rec.TargetAccess)
	}
	if rec.TargetRoot != jailer.TargetRootData {
		return errors.New("only data-root targets are ever writable or group-readable")
	}
	if root == nil {
		return errors.New("the target root is not bound")
	}
	f, err := openNoFollowChecked(root, p, os.O_RDONLY, false)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := checkPinIdentity(f, rec.TargetDev, rec.TargetIno); err != nil {
		return fmt.Errorf("%s %w", p, err)
	}
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s is not a regular file; preserving it", p)
	}
	if err := ctx.Err(); err != nil {
		return context.Cause(ctx)
	}
	if err := f.Chown(os.Geteuid(), os.Getegid()); err != nil {
		return fmt.Errorf("own %s: %w", p, err)
	}
	if err := f.Chmod(0o600); err != nil {
		return fmt.Errorf("protect %s: %w", p, err)
	}
	return r.syncEntry(ctx, f)
}

// openNoFollowChecked opens name under root without following a final
// symlink. os.Root follows a final in-root symlink even with O_NOFOLLOW, so
// the name is Lstat'ed first and must be the wanted type (a directory, or a
// regular file), the open is nonblocking (a FIFO never blocks; its type was
// refused before), and the opened inode must be the Lstat'ed one, which the
// name must still be afterwards. It never creates or truncates.
func openNoFollowChecked(root *os.Root, name string, flag int, wantDir bool) (*os.File, error) {
	if flag&(os.O_CREATE|os.O_TRUNC) != 0 {
		return nil, fmt.Errorf("%s: a checked open never creates or truncates", name)
	}
	kind := func(info os.FileInfo) bool {
		if wantDir {
			return info.Mode().IsDir()
		}
		return info.Mode().IsRegular()
	}
	before, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !kind(before) {
		return nil, fmt.Errorf("%s is a symlink or not the expected type; preserving it", name)
	}
	if wantDir {
		flag |= syscall.O_DIRECTORY
	}
	f, err := root.OpenFile(name, flag|syscall.O_NOFOLLOW|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	opened, err := f.Stat()
	if err == nil {
		var after os.FileInfo
		if after, err = root.Lstat(name); err == nil && (!kind(after) || !os.SameFile(before, opened) || !os.SameFile(after, opened)) {
			err = fmt.Errorf("%s changed while it was opened; preserving it", name)
		}
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

// validProbeAttempt requires the canonical text of a non-nil uuid.
func validProbeAttempt(s string) bool {
	u, err := uuid.Parse(s)
	return err == nil && u != uuid.Nil() && u.String() == s
}

// openScratchEntry opens one scratch entry of parent without following
// symlinks; a missing entry is (nil, nil).
func openScratchEntry(parent *os.Root, name string, flag int) (*os.File, error) {
	f, err := openNoFollowChecked(parent, name, flag&^syscall.O_DIRECTORY, flag&syscall.O_DIRECTORY != 0)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	return f, err
}

// reclaimProbe is the probe kind's reclaim policy: it removes the attempt's
// control directory (with at most its QMP socket) and serial log, each only
// while it is the record's inode. It is idempotent: an already removed entry
// is skipped. Any foreign or replaced entry fails the reclaim before
// anything changes.
func (r *JailReclaimer) reclaimProbe(ctx context.Context, rec jailer.Record) error {
	return r.reclaimScratch(ctx, r.probe, rec, jailer.ProbeID, jailer.LazySocketName)
}

// reclaimInspector is the inspector kind's reclaim policy: reclaimProbe's,
// over the inspector parent, whose control directories also hold the node's
// lazy.sock. The image's base is not in the record, and is never touched.
func (r *JailReclaimer) reclaimInspector(ctx context.Context, rec jailer.Record) error {
	return r.reclaimScratch(ctx, r.inspector, rec, jailer.InspectorID(rec.Attempt), storage.NBDSocketName)
}

// reclaimScratch removes the control directory and serial log a dead attempt
// held under parent. id is the only record id of that kind and attempt;
// foreign are the control sockets a VM may have and this kind never has.
func (r *JailReclaimer) reclaimScratch(ctx context.Context, parent *os.Root, rec jailer.Record, id string, foreign ...string) (returnErr error) {
	defer func() {
		if returnErr != nil {
			returnErr = fmt.Errorf("node: reclaim %s attempt %s: %w", rec.Kind, rec.Attempt, returnErr)
		}
	}()
	if err := ctx.Err(); err != nil {
		return context.Cause(ctx)
	}
	if rec.SandboxID != id || !validProbeAttempt(rec.Attempt) {
		return fmt.Errorf("not a %s record (%q)", rec.Kind, rec.SandboxID)
	}
	controlName, serialName := rec.Attempt+probeControlSuffix, rec.Attempt+probeSerialSuffix
	control, err := openScratchEntry(parent, controlName, os.O_RDONLY|syscall.O_DIRECTORY)
	if err != nil {
		return err
	}
	if control != nil {
		defer control.Close()
		if err := checkPinIdentity(control, rec.ControlDev, rec.ControlIno); err != nil {
			return fmt.Errorf("%s %w", controlName, err)
		}
	}
	serial, err := openScratchEntry(parent, serialName, os.O_RDONLY)
	if err != nil {
		return err
	}
	if serial != nil {
		defer serial.Close()
		if err := checkPinIdentity(serial, rec.LogDev, rec.LogIno); err != nil {
			return fmt.Errorf("%s %w", serialName, err)
		}
	}
	var sockets []string
	if control != nil {
		if sockets, err = controlSockets(control, rec.UID); err != nil {
			return err
		}
		for _, name := range foreign {
			if slices.Contains(sockets, name) {
				return fmt.Errorf("%s holds %s, which no %s has", controlName, name, rec.Kind)
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return context.Cause(ctx)
	}
	if control != nil {
		if err := removeSockets(control, sockets); err != nil {
			return err
		}
		if err := parent.Remove(controlName); err != nil {
			return fmt.Errorf("remove %s: %w", controlName, err)
		}
	}
	if serial != nil {
		if err := parent.Remove(serialName); err != nil {
			return fmt.Errorf("remove %s: %w", serialName, err)
		}
	}
	return r.syncScratchDir(ctx, parent)
}

// syncScratchDir makes a scratch parent's entries durable.
func (r *JailReclaimer) syncScratchDir(ctx context.Context, parent *os.Root) error {
	dir, err := parent.OpenFile(".", os.O_RDONLY|syscall.O_DIRECTORY, 0)
	if err != nil {
		return err
	}
	defer dir.Close()
	return r.syncEntry(ctx, dir)
}

// ProbeScratch creates the probe attempt's control directory
// (<attempt>.control, 0700) and serial log (<attempt>.serial, 0600)
// exclusively in the probe parent, makes both inodes and the parent durable
// and returns them pinned.
func (r *JailReclaimer) ProbeScratch(ctx context.Context, attempt string) (control, serial *os.File, err error) {
	return r.newScratch(ctx, r.probe, "probe", attempt)
}

// InspectorScratch is ProbeScratch for an inspector attempt, in the inspector
// parent.
func (r *JailReclaimer) InspectorScratch(ctx context.Context, attempt string) (control, serial *os.File, err error) {
	return r.newScratch(ctx, r.inspector, "inspector", attempt)
}

func (r *JailReclaimer) newScratch(ctx context.Context, parent *os.Root, kind, attempt string) (control, serial *os.File, err error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, fmt.Errorf("node: %s scratch: %w", kind, context.Cause(ctx))
	}
	if !validProbeAttempt(attempt) {
		return nil, nil, fmt.Errorf("node: %s scratch: invalid attempt %q", kind, attempt)
	}
	controlName, serialName := attempt+probeControlSuffix, attempt+probeSerialSuffix
	if err := parent.Mkdir(controlName, 0o700); err != nil {
		return nil, nil, fmt.Errorf("node: %s scratch: %w", kind, err)
	}
	defer func() {
		if err != nil {
			if control != nil {
				control.Close()
			}
			if serial != nil {
				serial.Close()
			}
			control, serial = nil, nil
		}
	}()
	if control, err = parent.OpenFile(controlName, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0); err != nil {
		return nil, nil, fmt.Errorf("node: %s scratch: %w", kind, err)
	}
	if serial, err = parent.OpenFile(serialName, os.O_RDWR|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0o600); err != nil {
		return nil, nil, fmt.Errorf("node: %s scratch: %w", kind, err)
	}
	for _, f := range []*os.File{control, serial} {
		if err = f.Chmod(map[bool]os.FileMode{true: 0o700, false: 0o600}[f == control]); err != nil {
			return nil, nil, fmt.Errorf("node: %s scratch: %w", kind, err)
		}
		if err = r.syncEntry(ctx, f); err != nil {
			return nil, nil, fmt.Errorf("node: %s scratch: %w", kind, err)
		}
	}
	if err = r.syncScratchDir(ctx, parent); err != nil {
		return nil, nil, fmt.Errorf("node: %s scratch: %w", kind, err)
	}
	return control, serial, nil
}

// RemoveProbeScratch removes a probe attempt's scratch that no jail record
// names (its launch failed before the jailer recorded it), each entry only
// while it is still the given pinned inode. Foreign replacements stay.
func (r *JailReclaimer) RemoveProbeScratch(ctx context.Context, attempt string, control, serial *os.File) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("node: remove probe scratch: %w", context.Cause(ctx))
	}
	if !validProbeAttempt(attempt) {
		return fmt.Errorf("node: remove probe scratch: invalid attempt %q", attempt)
	}
	var errs []error
	for _, e := range []struct {
		name string
		pin  *os.File
		flag int
	}{
		{attempt + probeControlSuffix, control, os.O_RDONLY | syscall.O_DIRECTORY},
		{attempt + probeSerialSuffix, serial, os.O_RDONLY},
	} {
		if e.pin == nil {
			continue
		}
		pinned, err := e.pin.Stat()
		if err != nil {
			errs = append(errs, err)
			continue
		}
		current, err := r.probe.Lstat(e.name)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if !os.SameFile(pinned, current) {
			errs = append(errs, fmt.Errorf("%s was replaced; preserving it", e.name))
			continue
		}
		if err := r.probe.Remove(e.name); err != nil {
			errs = append(errs, err)
		}
	}
	errs = append(errs, r.syncScratchDir(context.WithoutCancel(ctx), r.probe))
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("node: remove probe scratch %s: %w", attempt, err)
	}
	return nil
}

// maxInspectorScratch bounds how many leftover entries a sweep reads. The
// node opens at most MaxInspectors at once, two entries each, so more than
// this is not its own.
const maxInspectorScratch = 4 * MaxInspectors

// RemoveInspectorScratch removes the scratch of the inspector attempt, which
// no jail record names: its launch never reached the jailer, or failed before
// the jailer recorded it. Everything is still the node's own then. A missing
// entry is skipped; anything the node did not create stays and is an error.
func (r *JailReclaimer) RemoveInspectorScratch(ctx context.Context, attempt string) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("node: remove inspector scratch: %w", context.Cause(ctx))
	}
	if !validProbeAttempt(attempt) {
		return fmt.Errorf("node: remove inspector scratch: invalid attempt %q", attempt)
	}
	rec := jailer.Record{SandboxID: jailer.InspectorID(attempt), Attempt: attempt, Kind: jailer.KindInspector, UID: uint32(os.Geteuid())}
	for _, e := range []struct {
		name     string
		flag     int
		dev, ino *uint64
	}{
		{attempt + probeControlSuffix, os.O_RDONLY | syscall.O_DIRECTORY, &rec.ControlDev, &rec.ControlIno},
		{attempt + probeSerialSuffix, os.O_RDONLY, &rec.LogDev, &rec.LogIno},
	} {
		f, err := openScratchEntry(r.inspector, e.name, e.flag)
		if err != nil {
			return fmt.Errorf("node: remove inspector scratch: %w", err)
		}
		if f == nil {
			continue
		}
		var st unix.Stat_t
		err = errors.Join(unix.Fstat(int(f.Fd()), &st), f.Close())
		if err == nil && st.Uid != uint32(os.Geteuid()) {
			err = fmt.Errorf("%s is not owned by the node; preserving it", e.name)
		}
		if err != nil {
			return fmt.Errorf("node: remove inspector scratch: %w", err)
		}
		*e.dev, *e.ino = st.Dev, st.Ino
	}
	return r.reclaimInspector(ctx, rec)
}

// SweepInspectorScratch removes the scratch a node that died between creating
// it and the jailer's record left behind. The caller has settled every
// inspector record first (jailer.SettleInspectors), so nothing in the parent
// has an owner. Any entry that is not such scratch stays and is an error.
func (r *JailReclaimer) SweepInspectorScratch(ctx context.Context) error {
	dir, err := r.inspector.Open(".")
	if err != nil {
		return fmt.Errorf("node: sweep inspector scratch: %w", err)
	}
	names, err := dir.Readdirnames(maxInspectorScratch + 1)
	if errors.Is(err, io.EOF) {
		err = nil
	}
	if err := errors.Join(err, dir.Close()); err != nil {
		return fmt.Errorf("node: sweep inspector scratch: %w", err)
	}
	if len(names) > maxInspectorScratch {
		return fmt.Errorf("node: sweep inspector scratch: %s holds more than %d entries", InspectorDirName, maxInspectorScratch)
	}
	attempts := map[string]struct{}{}
	for _, name := range names {
		attempt, ok := strings.CutSuffix(name, probeControlSuffix)
		if !ok {
			attempt, ok = strings.CutSuffix(name, probeSerialSuffix)
		}
		if !ok || !validProbeAttempt(attempt) {
			return fmt.Errorf("node: sweep inspector scratch: foreign entry %q; preserving it", name)
		}
		attempts[attempt] = struct{}{}
	}
	for _, attempt := range slices.Sorted(maps.Keys(attempts)) {
		if err := r.RemoveInspectorScratch(ctx, attempt); err != nil {
			return err
		}
	}
	return nil
}

// dataDirForTest returns the data directory path.
func (r *JailReclaimer) dataDirForTest() string { return r.dataDir }

// Close closes the roots.
func (r *JailReclaimer) Close() error {
	if r == nil {
		return nil
	}
	var errs []error
	for _, root := range []*os.Root{r.data, r.probe, r.inspector, r.images} {
		if root != nil {
			errs = append(errs, root.Close())
		}
	}
	return errors.Join(errs...)
}
