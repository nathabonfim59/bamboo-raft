package guest

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"slices"
	"strings"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/guest/session"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// What ApplyEnvironment does under /home/user runs here, as the sandbox user
// (in the file helper) and through the home [os.Root]: symlinks to the secret
// files of the store, and the scrub.
//
// The target of a symlink depends on its path alone (envLinkTarget) and leads
// through the store's "current" link. So one rename in the store switches
// every file at once, and a link whose path stays is never touched.
//
// The user's processes may change the same directories at any moment. Parents
// are therefore pinned by descriptor, and no name is unlinked or replaced on
// the strength of an earlier look: an entry is first moved to a random
// temporary name, and what arrived there decides (see placeEnvLink and
// removeEnvLink). One limit remains: a file that a process writes on purpose
// to that temporary name, in the moment it exists, can be lost.

// Phases of an environment operation.
const (
	// envPhaseScrub removes our links, the well-known credential files and
	// ScrubPaths.
	envPhaseScrub = "scrub"
	// envPhaseLink records Links on the disk and then creates them.
	envPhaseLink = "link"
	// envPhaseUnlink removes every known link that is not in Links.
	envPhaseUnlink = "unlink"
)

const (
	// envListDir and envListName are the list of link paths on the disk. It
	// lets a later boot, or a VM made from a snapshot, remove links it did not
	// make. It holds paths only and the user can write anything to it: a
	// listed path is touched only if our own link for that path is there.
	envListDir  = ".bbraft"
	envListName = "environment-links"
	// maxEnvList and maxEnvListPaths bound what is read from the list.
	maxEnvList      = 4 << 20
	maxEnvListPaths = 1024
	// envTempPrefix starts the temporary names next to a link.
	envTempPrefix = ".bbraft-env-"
	// maxEnvRaces bounds the retries while another process changes the same
	// entry.
	maxEnvRaces = 50
	// maxEnvNotes bounds each list of messages in a result: the user decides
	// how many paths make trouble.
	maxEnvNotes = 32
)

// envHomeOps runs an environment operation as the sandbox user; like
// [fileOps], it is the in-process fileServer or the file helper's client.
type envHomeOps interface {
	environment(ctx context.Context, req envHomeRequest) (envHomeResult, error)
}

// envHomeRequest is one environment operation. Paths are cleaned, pass
// checkSecretPath and are bytes, so that their encoding has a bounded size.
type envHomeRequest struct {
	Phase string `json:"phase"`
	// StoreDir is the directory of the environment store.
	StoreDir string `json:"storeDir"`
	// Links are the paths that get (link) or keep (unlink) a symlink.
	Links [][]byte `json:"links,omitempty"`
	// Known are paths that may have a symlink since an earlier call.
	Known      [][]byte `json:"known,omitempty"`
	ScrubPaths [][]byte `json:"scrubPaths,omitempty"`
	// Wipe says that a wipe of the creator's logins follows the scrub, which
	// then leaves the files on the wipe's own list to it: the scrub would
	// follow a symlinked parent.
	Wipe bool `json:"wipe,omitempty"`
}

// envHomeResult answers an envHomeRequest.
type envHomeResult struct {
	// Reasons has a nodev1.SkipReason per entry of Links (link) or of
	// ScrubPaths (scrub); 0 means done.
	Reasons []int32 `json:"reasons,omitempty"`
	// ListError says why the list on the disk could not be written. It costs
	// at most links that stay behind after a snapshot.
	ListError string `json:"listError,omitempty"`
	// Problems say which links were not placed or not removed because their
	// file system refused, and why. The call went on without them.
	Problems []string `json:"problems,omitempty"`
	// HomeError says why the home directory could not be opened. Then no link
	// was placed, and Reasons has the same reason for each.
	HomeError string `json:"homeError,omitempty"`
	// Moved says which entries of the user's could not get their name back and
	// which name they have now (envMovedError).
	Moved []string `json:"moved,omitempty"`
}

// envMovedError says that an entry of the user's, moved aside for a moment,
// could not get its name back. It is now at temp in the same directory.
type envMovedError struct {
	temp string
	err  error // nil: its name is taken by a later entry of the user's
}

func (e *envMovedError) Error() string {
	if e.err == nil {
		return fmt.Sprintf("what was there is now at %q", e.temp)
	}
	return fmt.Sprintf("%v; what was there is now at %q", e.err, e.temp)
}

func (e *envMovedError) Unwrap() error { return e.err }

// problem notes that the link for p was left as it is because of err.
func (r *envHomeResult) problem(p string, err error) {
	r.Problems = addEnvNote(r.Problems, fmt.Sprintf("%q: %v", p, err))
}

// moved notes an envMovedError about p and returns what else went wrong.
func (r *envHomeResult) moved(p string, err error) error {
	m, ok := errors.AsType[*envMovedError](err)
	if !ok {
		return err
	}
	r.Moved = addEnvNote(r.Moved, fmt.Sprintf("%q is now %q", p, path.Join(path.Dir(p), m.temp)))
	if m.err == nil {
		return nil
	}
	return err
}

// addEnvNote appends note as long as the list is not full, and then says so.
func addEnvNote(notes []string, note string) []string {
	switch {
	case len(notes) < maxEnvNotes:
		return append(notes, note)
	case len(notes) == maxEnvNotes:
		return append(notes, "and more")
	}
	return notes
}

// envLinkTarget returns where the symlink for the cleaned path p points.
func envLinkTarget(storeDir, p string) string {
	return path.Join(storeDir, session.CurrentLink, session.FilesDir, envFileName(p))
}

// envFileName names the secret file for the cleaned path p. It is as long as
// it can be for the target to stay below 60 bytes: ext4 keeps such a symlink
// in its inode, so it needs no block on a disk that may be full.
func envFileName(p string) string {
	sum := sha256.Sum256([]byte(p))
	return hex.EncodeToString(sum[:14])
}

// isEnvTarget reports whether a symlink target lies in the store.
func isEnvTarget(storeDir, target string) bool {
	return strings.HasPrefix(target, storeDir+"/") && strings.HasPrefix(path.Clean(target), storeDir+"/")
}

// environment implements [envHomeOps].
func (h *helperFiles) environment(ctx context.Context, req envHomeRequest) (envHomeResult, error) {
	var out envHomeResult
	if err := h.simple(ctx, helperRequest{Op: helperOpEnvironment, Environment: &req}, &out); err != nil {
		// A helper that the home directory does not let in says
		// INVALID_ARGUMENT. That is right for the file RPCs, which name a path
		// there; nothing is wrong with an environment.
		if st := status.Convert(err); st.Code() == codes.InvalidArgument {
			err = status.Error(codes.Internal, st.Message())
		}
		return envHomeResult{}, err
	}
	want := 0
	switch req.Phase {
	case envPhaseScrub:
		want = len(req.ScrubPaths)
	case envPhaseLink:
		want = len(req.Links)
	}
	if len(out.Reasons) != want {
		return envHomeResult{}, status.Errorf(codes.Internal, "%v: %d results for %d paths", errHelperProtocol, len(out.Reasons), want)
	}
	for _, r := range out.Reasons {
		if _, ok := nodev1.SkipReason_name[r]; !ok {
			return envHomeResult{}, status.Errorf(codes.Internal, "%v: unknown skip reason %d", errHelperProtocol, r)
		}
	}
	return out, nil
}

// environment implements [envHomeOps].
func (f *fileServer) environment(ctx context.Context, req envHomeRequest) (envHomeResult, error) {
	var res envHomeResult
	var err error
	switch req.Phase {
	case envPhaseScrub:
		res, err = f.scrubEnvironment(ctx, req)
	case envPhaseLink:
		res, err = f.linkEnvironment(ctx, req)
	case envPhaseUnlink:
		res, err = f.unlinkEnvironment(ctx, req)
	default:
		err = fmt.Errorf("unknown phase %q", req.Phase)
	}
	if ctx.Err() != nil {
		return envHomeResult{}, status.FromContextError(ctx.Err()).Err()
	}
	if err != nil {
		// No result goes with an error, so it has to carry the moved entries.
		if len(res.Moved) > 0 {
			err = fmt.Errorf("%w (moved: %s)", err, strings.Join(res.Moved, ", "))
		}
		return envHomeResult{}, status.Errorf(codes.Internal, "environment %s: %v", req.Phase, err)
	}
	return res, nil
}

// closedHomeResult answers a link request of a helper that could not start.
// ok is true if the home directory is the cause: then no path of the request
// can be used, which is no failure.
func closedHomeResult(req helperRequest, startup error) (res envHomeResult, ok bool) {
	home, isHome := errors.AsType[*homeStartupError](startup)
	if !isHome || req.Op != helperOpEnvironment || req.Environment == nil || req.Environment.Phase != envPhaseLink {
		return envHomeResult{}, false
	}
	reason, _, failure := envLinkReason(nodev1.SkipReason_SKIP_REASON_UNSPECIFIED, home)
	if failure != nil {
		return envHomeResult{}, false
	}
	res.HomeError = home.Error()
	res.Reasons = slices.Repeat([]int32{int32(reason)}, len(req.Environment.Links))
	return res, true
}

func (f *fileServer) linkEnvironment(ctx context.Context, req envHomeRequest) (envHomeResult, error) {
	var res envHomeResult
	// Before the links, so that no crash leaves one that is not listed.
	all := slices.Concat(req.Links, req.Known, f.readEnvList())
	if err := f.writeEnvList(uniquePaths(all)); err != nil {
		res.ListError = err.Error()
	}
	placed := map[envEntry]bool{}
	for _, p := range req.Links {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		reason, err := f.linkEnvFile(req.StoreDir, string(p), placed)
		reason, problem, err := envLinkReason(reason, res.moved(string(p), err))
		if err != nil {
			return res, wrapPath(string(p), err)
		}
		if problem != nil {
			res.problem(string(p), problem)
		}
		res.Reasons = append(res.Reasons, int32(reason))
	}
	return res, nil
}

func (f *fileServer) unlinkEnvironment(ctx context.Context, req envHomeRequest) (envHomeResult, error) {
	var res envHomeResult
	keep := map[string]bool{}
	for _, p := range req.Links {
		keep[string(p)] = true
	}
	// A link that stays dangles: its contents go with their revision. It stays
	// in the list on the disk, so that a later call tries again.
	left := slices.Clone(req.Links)
	for _, p := range uniquePaths(req.Known) {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		if keep[string(p)] {
			continue
		}
		if err := res.moved(string(p), f.removeOwnEnvLink(req.StoreDir, string(p))); err != nil {
			res.problem(string(p), err)
			left = append(left, p)
		}
		keep[string(p)] = true // the list need not try it again
	}
	stuck, err := f.removeListedLinks(ctx, &res, req.StoreDir, keep)
	if err != nil {
		return res, err
	}
	left = append(left, stuck...)
	if len(left) == 0 && !f.envListThere() {
		return res, nil // a home directory without links gets no list
	}
	if err := f.writeEnvList(left); err != nil {
		res.ListError = err.Error()
	}
	return res, nil
}

func (f *fileServer) scrubEnvironment(ctx context.Context, req envHomeRequest) (envHomeResult, error) {
	var res envHomeResult
	for _, p := range uniquePaths(req.Known) {
		if err := res.moved(string(p), f.removeOwnEnvLink(req.StoreDir, string(p))); err != nil {
			return res, wrapPath(string(p), err)
		}
	}
	if _, err := f.removeListedLinks(ctx, &res, req.StoreDir, nil); err != nil {
		return res, err
	}
	if err := f.scrubCredentials(req.Wipe); err != nil {
		return res, err
	}
	for _, p := range req.ScrubPaths {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		reason, err := f.scrubPath(string(p))
		if err != nil {
			return res, err
		}
		res.Reasons = append(res.Reasons, int32(reason))
	}
	return res, nil
}

// removeListedLinks removes our links for the paths in the list on the disk,
// but those in keep. The user can write anything there, so a path that makes
// trouble is passed over and returned; the only error is the context's.
func (f *fileServer) removeListedLinks(ctx context.Context, res *envHomeResult, storeDir string, keep map[string]bool) (stuck [][]byte, err error) {
	for _, p := range uniquePaths(f.readEnvList()) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if keep[string(p)] {
			continue
		}
		if err := res.moved(string(p), f.removeOwnEnvLink(storeDir, string(p))); err != nil {
			stuck = append(stuck, p) // at worst a dangling link stays
		}
	}
	return stuck, nil
}

// scrubCredentials removes the credential files a tool may have left. Where a
// parent is a symlink out of the home directory, nothing is removed. In every
// case it then looks with the kernel's own path resolution, as a tool would,
// and fails if such a file is there or may be: it would stay readable. Before a
// wipe only the SSH keys are its business (envHomeRequest.Wipe).
func (f *fileServer) scrubCredentials(wipe bool) error {
	paths, err := f.sshKeyPaths()
	if err != nil {
		return err
	}
	if !wipe {
		paths = slices.Concat([]string{".git-credentials", ".config/gh/hosts.yml"}, paths)
	}
	for _, p := range paths {
		if _, err := f.scrubPath(p); err != nil {
			return err
		}
		found, err := f.credentialThere(p)
		if err != nil {
			return fmt.Errorf("scrub %q: look whether it is gone: %w", p, err)
		}
		if found {
			return fmt.Errorf("scrub %q: it is still there, maybe outside the home directory", p)
		}
	}
	return nil
}

// sshKeyPaths lists .ssh/id_*, also when .ssh is elsewhere.
func (f *fileServer) sshKeyPaths() ([]string, error) {
	home, err := f.home.OpenFile(".", unix.O_PATH|unix.O_DIRECTORY, 0)
	if err != nil {
		return nil, err
	}
	defer home.Close()
	fd, err := unix.Openat(int(home.Fd()), ".ssh", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if noEntry(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("scrub .ssh: %w", err)
	}
	dir := os.NewFile(uintptr(fd), ".ssh")
	defer dir.Close()
	names, err := dir.Readdirnames(-1)
	if err != nil {
		return nil, fmt.Errorf("scrub .ssh: %w", err)
	}
	var keys []string
	for _, name := range names {
		if strings.HasPrefix(name, "id_") {
			keys = append(keys, ".ssh/"+name)
		}
	}
	slices.Sort(keys)
	return keys, nil
}

// credentialThere looks, and only looks, whether p names something other than
// a directory, which holds no credential, wherever its parents lead.
func (f *fileServer) credentialThere(p string) (bool, error) {
	home, err := f.home.OpenFile(".", unix.O_PATH|unix.O_DIRECTORY, 0)
	if err != nil {
		return false, err
	}
	defer home.Close()
	var st unix.Stat_t
	err = unix.Fstatat(int(home.Fd()), p, &st, unix.AT_SYMLINK_NOFOLLOW)
	if noEntry(err) {
		return false, nil
	}
	return err == nil && st.Mode&unix.S_IFMT != unix.S_IFDIR, err
}

// noEntry reports whether err says that a path leads nowhere.
func noEntry(err error) bool {
	return errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ENOTDIR) || errors.Is(err, unix.ELOOP)
}

// scrubPath removes the file or symlink at p, whoever made it.
func (f *fileServer) scrubPath(p string) (nodev1.SkipReason, error) {
	const done = nodev1.SkipReason_SKIP_REASON_UNSPECIFIED
	dir, base, reason, err := f.openEnvParent(p, false)
	if err != nil || reason != done {
		if errors.Is(err, fs.ErrNotExist) {
			return done, nil
		}
		return reason, wrapPath(p, err)
	}
	defer dir.Close()
	switch err := unix.Unlinkat(int(dir.Fd()), base, 0); {
	case err == nil, errors.Is(err, unix.ENOENT):
		return done, nil
	case errors.Is(err, unix.EISDIR):
		return nodev1.SkipReason_SKIP_REASON_IS_A_DIRECTORY, nil
	case errors.Is(err, unix.ENAMETOOLONG):
		return nodev1.SkipReason_SKIP_REASON_INVALID, nil
	default:
		return done, wrapPath(p, err)
	}
}

func wrapPath(p string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%q: %w", p, err)
}

// envEntry identifies a directory entry, however its directory is reached.
type envEntry struct {
	dev, ino uint64
	name     string
}

// linkEnvFile puts our symlink at p, creating missing parents with mode 0755.
// placed has the entries this call already gave to other paths; they are kept.
// envLinkReason says what an error means.
func (f *fileServer) linkEnvFile(storeDir, p string, placed map[envEntry]bool) (nodev1.SkipReason, error) {
	const done = nodev1.SkipReason_SKIP_REASON_UNSPECIFIED
	dir, base, reason, err := f.openEnvParent(p, true)
	if err != nil || reason != done {
		return reason, err
	}
	defer dir.Close()
	var st unix.Stat_t
	if err := unix.Fstat(int(dir.Fd()), &st); err != nil {
		return done, err
	}
	entry := envEntry{dev: uint64(st.Dev), ino: st.Ino, name: base}
	if placed[entry] {
		return nodev1.SkipReason_SKIP_REASON_EXISTS, nil
	}
	reason, err = placeEnvLink(int(dir.Fd()), base, envLinkTarget(storeDir, p), storeDir)
	placed[entry] = err == nil && reason == done
	return reason, err
}

// envLinkReason turns an error of linkEnvFile into the reason to skip the path,
// so that one path never fails the set. problem is set if the reason does not
// explain itself to the user. What stays an error is a helper without
// descriptors or memory: that says nothing about the path.
func envLinkReason(reason nodev1.SkipReason, err error) (_ nodev1.SkipReason, problem, failure error) {
	switch {
	case err == nil:
		return reason, nil, nil
	case errors.Is(err, unix.EMFILE), errors.Is(err, unix.ENFILE), errors.Is(err, unix.ENOMEM):
		return reason, nil, err
	case errors.Is(err, fs.ErrPermission):
		// What is there is the user's and does not let the user in.
		return nodev1.SkipReason_SKIP_REASON_EXISTS, nil, nil
	case errors.Is(err, unix.ENAMETOOLONG):
		return nodev1.SkipReason_SKIP_REASON_INVALID, nil, nil
	case errors.Is(err, fs.ErrNotExist), errors.Is(err, unix.EINVAL), errors.Is(err, unix.ENOTDIR), errors.Is(err, unix.ELOOP):
		// Another process keeps removing or replacing the parent, or the home
		// directory itself is missing.
		return nodev1.SkipReason_SKIP_REASON_NOT_A_DIRECTORY, nil, nil
	}
	// Read-only, full, over quota, disconnected, broken, or an errno nobody
	// thought of: failing for it would keep the whole set from the sandbox.
	return nodev1.SkipReason_SKIP_REASON_NOT_WRITABLE, err, nil
}

// removeOwnEnvLink removes the symlink at p if it is the one for p.
func (f *fileServer) removeOwnEnvLink(storeDir, p string) error {
	dir, base, reason, err := f.openEnvParent(p, false)
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, unix.ENAMETOOLONG) || reason != nodev1.SkipReason_SKIP_REASON_UNSPECIFIED {
		return nil // no link of ours was ever made through such a path
	}
	if err != nil {
		return err
	}
	defer dir.Close()
	return removeEnvLink(int(dir.Fd()), base, envLinkTarget(storeDir, p))
}

// openEnvParent pins the directory that holds the cleaned relative path p and
// returns it with the last element of p. Symlinks on the way are followed
// inside the home directory, one that leaves it is ESCAPES. With create it
// makes missing directories; without, a missing one is fs.ErrNotExist.
func (f *fileServer) openEnvParent(p string, create bool) (dir *os.File, base string, reason nodev1.SkipReason, err error) {
	for range maxEnvRaces {
		dir, reason, err = f.walkEnvDir(path.Dir(p), create)
		// EINVAL: a symlink was replaced between the look and reading it.
		if !errors.Is(err, unix.EINVAL) && !(create && errors.Is(err, fs.ErrNotExist)) {
			break
		}
	}
	return dir, path.Base(p), reason, err
}

// walkEnvDir is one attempt of openEnvParent for the directory rel. Like the
// kernel, it resolves ".." in a symlink against the directory really reached.
func (f *fileServer) walkEnvDir(rel string, create bool) (*os.File, nodev1.SkipReason, error) {
	cur := "." // resolved: no component of it was a symlink
	queue := splitRel(rel)
	hops := 0
	for len(queue) > 0 {
		switch queue[0] {
		case "", ".":
			queue = queue[1:]
			continue
		case "..":
			if cur == "." {
				return nil, nodev1.SkipReason_SKIP_REASON_ESCAPES, nil
			}
			cur, queue = path.Dir(cur), queue[1:]
			continue
		}
		next := path.Join(cur, queue[0])
		fi, err := f.home.Lstat(next)
		if errors.Is(err, fs.ErrNotExist) && create {
			if err := f.mkdirParentLevel(&root{r: f.home, spec: homeSpec}, next); err != nil {
				return envDirError(err)
			}
			fi, err = f.home.Lstat(next)
		}
		if err != nil {
			return envDirError(err)
		}
		switch {
		case fi.IsDir():
			cur, queue = next, queue[1:]
		case fi.Mode()&fs.ModeSymlink == 0:
			return nil, nodev1.SkipReason_SKIP_REASON_NOT_A_DIRECTORY, nil
		default:
			if hops++; hops > maxSymlinkHops {
				return nil, nodev1.SkipReason_SKIP_REASON_NOT_A_DIRECTORY, nil
			}
			target, err := f.home.Readlink(next)
			if err != nil {
				return envDirError(err)
			}
			if path.IsAbs(target) {
				inside, ok := strings.CutPrefix(target+"/", homeSpec+"/")
				if !ok {
					return nil, nodev1.SkipReason_SKIP_REASON_ESCAPES, nil
				}
				cur, target = ".", inside
			}
			queue = append(strings.Split(target, "/"), queue[1:]...)
		}
	}
	dir, err := f.home.OpenFile(cur, unix.O_PATH|unix.O_DIRECTORY, 0)
	if err != nil {
		return envDirError(err)
	}
	return dir, nodev1.SkipReason_SKIP_REASON_UNSPECIFIED, nil
}

// envDirError turns an error about a parent into a skip reason if the user's
// own files cause it.
func envDirError(err error) (*os.File, nodev1.SkipReason, error) {
	pe, isPath := errors.AsType[*fs.PathError](err)
	switch {
	case errors.Is(err, unix.EXDEV), isPath && pe.Err.Error() == "path escapes from parent":
		return nil, nodev1.SkipReason_SKIP_REASON_ESCAPES, nil
	case errors.Is(err, unix.ENOTDIR), errors.Is(err, unix.ELOOP):
		return nil, nodev1.SkipReason_SKIP_REASON_NOT_A_DIRECTORY, nil
	}
	return nil, nodev1.SkipReason_SKIP_REASON_UNSPECIFIED, err
}

// placeEnvLink makes base in dirfd a symlink to target. Only a symlink into
// the store is ever replaced; anything else is EXISTS.
func placeEnvLink(dirfd int, base, target, storeDir string) (nodev1.SkipReason, error) {
	const done = nodev1.SkipReason_SKIP_REASON_UNSPECIFIED
	for range maxEnvRaces {
		// Creating a symlink never replaces anything, so there is no moment
		// between a look and the change.
		err := unix.Symlinkat(target, dirfd, base)
		if err == nil || !errors.Is(err, unix.EEXIST) {
			return done, err
		}
		there, err := readlinkAt(dirfd, base)
		switch {
		case errors.Is(err, unix.ENOENT):
			continue
		case errors.Is(err, unix.EINVAL) || err == nil && !isEnvTarget(storeDir, there):
			return nodev1.SkipReason_SKIP_REASON_EXISTS, nil
		case err != nil:
			return done, err
		case there == target:
			return done, nil
		}
		// A link of ours for another path, which the user moved here or which
		// is reached through a symlinked directory. Swap it with a new link and
		// look at what the swap returned.
		temp := envTempName()
		if err := unix.Symlinkat(target, dirfd, temp); err != nil {
			return done, err
		}
		err = unix.Renameat2(dirfd, temp, dirfd, base, unix.RENAME_EXCHANGE)
		if err != nil {
			unix.Unlinkat(dirfd, temp, 0)
			if errors.Is(err, unix.ENOENT) {
				continue
			}
			return done, err
		}
		ours, err := unlinkIfEnvLink(dirfd, temp, storeDir)
		if ours {
			return done, err
		}
		// The user put something there in between, or it can't be read and may
		// be the user's: give it back.
		return nodev1.SkipReason_SKIP_REASON_EXISTS, cmp.Or(returnEntry(dirfd, temp, base, storeDir), err)
	}
	return nodev1.SkipReason_SKIP_REASON_EXISTS, nil
}

// returnEntry puts the user's entry at temp back to base, where our new link
// is, or what the user replaced that link with. If an entry of the user's stays
// at temp, the error is an envMovedError.
func returnEntry(dirfd int, temp, base, storeDir string) error {
	for range maxEnvRaces {
		err := unix.Renameat2(dirfd, temp, dirfd, base, unix.RENAME_NOREPLACE)
		if err == nil || errors.Is(err, unix.ENOENT) {
			return err // ENOENT: the user took it from there
		}
		if !errors.Is(err, unix.EEXIST) {
			return &envMovedError{temp, err}
		}
		err = unix.Renameat2(dirfd, temp, dirfd, base, unix.RENAME_EXCHANGE)
		if errors.Is(err, unix.ENOENT) {
			continue
		}
		if err != nil {
			return &envMovedError{temp, err}
		}
		ours, err := unlinkIfEnvLink(dirfd, temp, storeDir)
		if ours {
			return err
		}
		if err != nil {
			return &envMovedError{temp, err} // unreadable, so maybe the user's
		}
		// Both are the user's. The later one gets the name back, the earlier
		// one keeps the temporary name: nothing is deleted.
		if err := unix.Renameat2(dirfd, temp, dirfd, base, unix.RENAME_EXCHANGE); !errors.Is(err, unix.ENOENT) {
			return &envMovedError{temp, err}
		}
	}
	return &envMovedError{temp: temp}
}

// removeEnvLink removes base from dirfd if it is a symlink to target. If an
// entry of the user's stays at a temporary name, the error is an envMovedError.
func removeEnvLink(dirfd int, base, target string) error {
	if there, err := readlinkAt(dirfd, base); err != nil || there != target {
		if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ENAMETOOLONG) {
			err = nil
		}
		return err
	}
	temp := envTempName()
	if err := unix.Renameat2(dirfd, base, dirfd, temp, unix.RENAME_NOREPLACE); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil
		}
		return err
	}
	if there, err := readlinkAt(dirfd, temp); err == nil && there == target {
		return unix.Unlinkat(dirfd, temp, 0)
	}
	// The user put something there in between: give it back, or, if the name
	// is taken again, leave it at the temporary one.
	err := unix.Renameat2(dirfd, temp, dirfd, base, unix.RENAME_NOREPLACE)
	switch {
	case err == nil, errors.Is(err, unix.ENOENT):
		return nil
	case errors.Is(err, unix.EEXIST):
		err = nil
	}
	return &envMovedError{temp, err}
}

// unlinkIfEnvLink removes name if it is a symlink into the store.
func unlinkIfEnvLink(dirfd int, name, storeDir string) (bool, error) {
	there, err := readlinkAt(dirfd, name)
	if errors.Is(err, unix.ENOENT) {
		return true, nil
	}
	if err != nil || !isEnvTarget(storeDir, there) {
		if errors.Is(err, unix.EINVAL) {
			err = nil
		}
		return false, err
	}
	return true, unix.Unlinkat(dirfd, name, 0)
}

func envTempName() string { return envTempPrefix + rand.Text() }

func readlinkAt(dirfd int, name string) (string, error) {
	buf := make([]byte, unix.PathMax)
	n, err := unix.Readlinkat(dirfd, name, buf)
	if err != nil {
		return "", err
	}
	return string(buf[:n]), nil
}

func uniquePaths(paths [][]byte) [][]byte {
	seen := map[string]bool{}
	var out [][]byte
	for _, p := range paths {
		if !seen[string(p)] {
			seen[string(p)] = true
			out = append(out, p)
		}
	}
	return out
}

// readEnvList reads the list of link paths. Whatever is wrong with it, the
// answer is the usable part, at worst none.
func (f *fileServer) readEnvList() [][]byte {
	file, err := f.home.OpenFile(envListDir+"/"+envListName, os.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil
	}
	defer file.Close()
	if fi, err := file.Stat(); err != nil || !fi.Mode().IsRegular() {
		return nil
	}
	data, err := io.ReadAll(io.LimitReader(file, maxEnvList+1))
	if err != nil || len(data) > maxEnvList {
		return nil
	}
	var listed [][]byte
	if err := json.Unmarshal(data, &listed); err != nil {
		return nil
	}
	var out [][]byte
	for _, raw := range listed {
		p := string(raw)
		if len(out) < maxEnvListPaths && path.Clean(p) == p && checkSecretPath(p) == nodev1.SkipReason_SKIP_REASON_UNSPECIFIED {
			out = append(out, raw)
		}
	}
	return out
}

// envListThere reports whether there is, or may be, a list on the disk.
func (f *fileServer) envListThere() bool {
	_, err := f.home.Lstat(envListDir + "/" + envListName)
	return !errors.Is(err, fs.ErrNotExist)
}

// writeEnvList replaces the list of link paths.
func (f *fileServer) writeEnvList(paths [][]byte) (err error) {
	if paths == nil {
		paths = [][]byte{}
	}
	data, err := json.Marshal(paths[:min(len(paths), maxEnvListPaths)])
	if err != nil {
		return err
	}
	if err := f.home.Mkdir(envListDir, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	temp := envListDir + "/" + envTempName()
	file, err := f.home.OpenFile(temp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = file.Write(data)
	if err = errors.Join(err, file.Close()); err == nil {
		err = f.home.Rename(temp, envListDir+"/"+envListName)
	}
	if err != nil {
		f.home.Remove(temp)
	}
	return err
}
