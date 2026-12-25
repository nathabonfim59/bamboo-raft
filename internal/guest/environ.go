package guest

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/guest/session"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Entries of the store that only the agent uses; package session documents
// the rest.
const (
	// envMarker exists while an apply runs. It is a symlink to
	// session.BrokenTarget, so renaming it over "current" both withdraws the
	// set and needs no new memory.
	envMarker = "applying"
	// envDigestName is the keyed digest of the request, readable by root.
	envDigestName = "digest"
	// envRevPrefix starts the directory name of a revision.
	envRevPrefix = "rev-"
)

// envFinishTimeout bounds what is left to do once a new set is in force,
// whatever became of the caller.
const envFinishTimeout = 30 * time.Second

// environStore is the agent's side of the environment store: it applies
// revisions and withdraws them. What is in force is recorded in the store
// itself, so a restarted agent finds it there.
//
// An apply goes through these steps. After a crash, recoverStore brings the
// store to revision 0, which the same call repairs:
//
//	mark     "applying" appears
//	scrub    (only with scrub or a wipe) "current" is withdrawn, old
//	         revisions are deleted, then the home directory is scrubbed
//	wipe     (only with wipe_creator_logins) the creator's logins go
//	build    the revision directory is filled, without a manifest
//	link     missing symlinks appear under the home directory; they dangle.
//	         A path that can't have one is skipped
//	seal     contents of skipped files go, the manifest is written
//	switch   one rename of "current": variables and files change together
//	unlink   symlinks that are no longer wanted go; one that can't stays and
//	         dangles
//	prune    old revisions go
//	finish   "applying" goes; the revision is in force
type environStore struct {
	dir      string
	uid, gid int
	mounter  EnvMounter
	log      *slog.Logger
	home     envHomeOps
	gate     sshGate // serializes applies; waiting respects the context

	// revision in force; 0 while an apply runs and after a failed one.
	revision atomic.Uint64
	// usable is false until the store is known to be ours, and after a failed
	// apply that could not withdraw "current".
	usable atomic.Bool

	// known are the paths that may have a symlink of this boot, guarded by
	// gate. The list on the disk covers earlier boots.
	known [][]byte

	// fault, when set by a test, runs before each step and can fail it.
	fault func(step string) error
}

func (e *environStore) step(ctx context.Context, name string) error {
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	if e.fault != nil {
		return e.fault(name)
	}
	return nil
}

// recoverStore takes over a store that an earlier agent left mounted. A
// problem with it leaves revision 0; it never keeps the agent from starting.
func (e *environStore) recoverStore() {
	if err := e.tryRecover(); err != nil {
		e.revision.Store(0)
		e.log.Error("environment store not recovered", "err", err)
	}
}

func (e *environStore) tryRecover() error {
	mounted, err := e.mounter.Mounted(e.dir)
	if err != nil || !mounted {
		return err
	}
	root, err := os.OpenRoot(e.dir)
	if err != nil {
		return err
	}
	defer root.Close()
	if _, err := root.Lstat(envMarker); err == nil {
		return e.withdraw(root)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	set, err := session.Load(e.dir)
	if err != nil {
		e.log.Warn("environment withdrawn", "err", err)
		return e.withdraw(root)
	}
	e.usable.Store(true)
	if set != nil {
		for _, f := range set.Manifest.Files {
			e.known = append(e.known, []byte(f.Name))
		}
		e.revision.Store(set.Manifest.Revision)
	}
	return nil
}

// open returns the store's directory, mounted.
func (e *environStore) open() (*os.Root, error) {
	mounted, err := e.mounter.Mounted(e.dir)
	if err != nil {
		return nil, err
	}
	if !mounted {
		e.revision.Store(0) // whatever was there is gone
		if err := e.mounter.Mount(e.dir); err != nil {
			return nil, err
		}
		if mounted, err = e.mounter.Mounted(e.dir); err != nil || !mounted {
			return nil, errors.Join(errors.New("the store is not there after mounting it"), err)
		}
	}
	return os.OpenRoot(e.dir)
}

// mark puts the marker in place.
func (e *environStore) mark(root *os.Root) error {
	err := root.Symlink(session.BrokenTarget, envMarker)
	if errors.Is(err, fs.ErrExist) {
		return nil
	}
	return err
}

// withdraw makes the store say that no set can be used and deletes all
// revisions.
func (e *environStore) withdraw(root *os.Root) error {
	e.revision.Store(0)
	if err := e.breakCurrent(root); err != nil {
		e.usable.Store(false) // commands must not see a set that is not in force
		return err
	}
	e.usable.Store(true)
	return e.prune(root, "")
}

// breakCurrent points "current" to session.BrokenTarget.
func (e *environStore) breakCurrent(root *os.Root) error {
	if err := e.mark(root); err != nil {
		return err
	}
	return root.Rename(envMarker, session.CurrentLink)
}

// prune deletes every revision but keep.
func (e *environStore) prune(root *os.Root, keep string) error {
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	names, err := dir.Readdirnames(-1)
	if err != nil {
		return err
	}
	for _, name := range names {
		if strings.HasPrefix(name, envRevPrefix) && name != keep {
			if err := root.RemoveAll(name); err != nil {
				return err
			}
		}
	}
	return nil
}

// variables returns the set's variables for a new command. After a failed
// apply, and before the first, there are none.
func (e *environStore) variables() ([]string, error) {
	for attempt := 0; ; attempt++ {
		if !e.usable.Load() {
			return nil, nil
		}
		set, err := session.Load(e.dir)
		switch {
		case err == nil && set != nil:
			return set.Env, nil
		case e.revision.Load() == 0:
			return nil, nil
		case attempt == 0:
			// The revision may have come into force after Load looked.
		default:
			return nil, status.Error(codes.Internal, "the sandbox environment is unreadable")
		}
	}
}

// ApplyEnvironment puts a set of variables and secret files in force
// (guest.proto, node.proto: ApplyEnvironment).
func (s *Service) ApplyEnvironment(ctx context.Context, req *guestv1.ApplyEnvironmentRequest) (*nodev1.ApplyEnvironmentResponse, error) {
	if err := checkEnvironment(req); err != nil {
		return nil, err
	}
	e := s.environ
	if err := e.gate.acquire(ctx); err != nil {
		return nil, err
	}
	defer e.gate.release()
	root, err := e.open()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "environment store: %v", err)
	}
	defer root.Close()
	switch rev := e.revision.Load(); {
	case rev > req.GetRevision():
		return &nodev1.ApplyEnvironmentResponse{Revision: rev}, nil
	case rev == req.GetRevision():
		return e.repeat(root, req)
	}
	skipped, err := s.applyEnvironment(ctx, root, req)
	if err != nil {
		if werr := e.withdraw(root); werr != nil {
			err = errors.Join(err, werr)
			e.log.Error("environment not withdrawn after a failed apply", "err", werr)
		}
		return nil, applyError(err)
	}
	return &nodev1.ApplyEnvironmentResponse{Revision: req.GetRevision(), Skipped: skipped, Wiped: req.GetWipeCreatorLogins()}, nil
}

// applyError keeps a status and makes any other error INTERNAL.
func applyError(err error) error {
	if errors.Is(err, syscall.ENOSPC) {
		return status.Error(codes.Internal, "apply environment: no space left in the environment store")
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Errorf(codes.Internal, "apply environment: %v", err)
}

// repeat answers a call for the revision in force.
func (e *environStore) repeat(root *os.Root, req *guestv1.ApplyEnvironmentRequest) (*nodev1.ApplyEnvironmentResponse, error) {
	set, err := session.Load(e.dir)
	if err != nil || set == nil {
		return nil, status.Error(codes.Internal, "the sandbox environment is unreadable")
	}
	digest, err := root.ReadFile(session.CurrentLink + "/" + envDigestName)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "environment store: %v", err)
	}
	if !matchesEnvDigest(digest, req) {
		return nil, status.Errorf(codes.AlreadyExists, "environment revision %d has other content", req.GetRevision())
	}
	res := &nodev1.ApplyEnvironmentResponse{Revision: req.GetRevision(), Wiped: set.Manifest.Wiped}
	for _, sk := range set.Manifest.Skipped {
		res.Skipped = append(res.Skipped, &nodev1.SkippedFile{Path: sk.Path, Reason: nodev1.SkipReason(sk.Reason)})
	}
	return res, nil
}

// applyEnvironment runs the steps of an apply (see environStore). Callers
// hold the gate and withdraw the set when it fails.
func (s *Service) applyEnvironment(ctx context.Context, root *os.Root, req *guestv1.ApplyEnvironmentRequest) ([]*nodev1.SkippedFile, error) {
	const usable = nodev1.SkipReason_SKIP_REASON_UNSPECIFIED
	e := s.environ
	e.revision.Store(0)

	if err := e.step(ctx, "mark"); err != nil {
		return nil, err
	}
	if err := e.mark(root); err != nil {
		return nil, err
	}

	scrubbed := make([]nodev1.SkipReason, len(req.GetScrubPaths()))
	wipe := req.GetWipeCreatorLogins()
	if req.GetScrub() || wipe {
		if err := e.step(ctx, "withdraw"); err != nil {
			return nil, err
		}
		if err := e.withdraw(root); err != nil {
			return nil, err
		}
		if err := e.mark(root); err != nil {
			return nil, err
		}
		if err := e.step(ctx, "scrub"); err != nil {
			return nil, err
		}
		if err := s.scrubHome(ctx, req.GetScrubPaths(), scrubbed, wipe); err != nil {
			return nil, err
		}
	}

	if wipe {
		if err := e.step(ctx, "wipe"); err != nil {
			return nil, err
		}
		if err := s.wipeLogins(ctx); err != nil {
			return nil, err
		}
	}

	if err := e.step(ctx, "build"); err != nil {
		return nil, err
	}
	name := fmt.Sprintf("%s%d-%s", envRevPrefix, req.GetRevision(), rand.Text())
	manifest, err := e.build(root, name, req)
	if err != nil {
		return nil, err
	}

	if err := e.step(ctx, "link"); err != nil {
		return nil, err
	}
	reasons := make([]nodev1.SkipReason, len(req.GetFiles()))
	var links [][]byte
	var linked []int // index in files per link
	for i, f := range req.GetFiles() {
		if reasons[i] = checkSecretPath(f.GetPath()); reasons[i] == usable {
			links = append(links, []byte(path.Clean(f.GetPath())))
			linked = append(linked, i)
		}
	}
	homeClosed := false
	// Without links there is nothing to do here, and variables must not depend
	// on the home directory.
	if len(links) > 0 {
		before := e.known
		e.remember(links)
		res, err := s.environHome(ctx, envHomeRequest{Phase: envPhaseLink, Links: links, Known: before})
		if err != nil {
			return nil, err
		}
		for i, r := range res.Reasons {
			reasons[linked[i]] = nodev1.SkipReason(r)
		}
		homeClosed = res.HomeError != ""
	}

	if err := e.step(ctx, "seal"); err != nil {
		return nil, err
	}
	var kept [][]byte
	var skipped []*nodev1.SkippedFile
	for i, f := range req.GetFiles() {
		clean := path.Clean(f.GetPath())
		if reasons[i] == usable {
			manifest.Files = append(manifest.Files, session.Entry{Name: clean, Size: len(f.GetContents())})
			kept = append(kept, []byte(clean))
			continue
		}
		skipped = append(skipped, &nodev1.SkippedFile{Path: f.GetPath(), Reason: reasons[i]})
		err := root.Remove(path.Join(name, session.FilesDir, envFileName(clean)))
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
	}
	for i, p := range req.GetScrubPaths() {
		if scrubbed[i] != usable {
			skipped = append(skipped, &nodev1.SkippedFile{Path: p, Reason: scrubbed[i]})
		}
	}
	for _, sk := range skipped {
		manifest.Skipped = append(manifest.Skipped, session.Skip{Path: sk.GetPath(), Reason: int32(sk.GetReason())})
	}
	if err := e.seal(root, name, manifest); err != nil {
		return nil, err
	}

	if err := e.step(ctx, "switch"); err != nil {
		return nil, err
	}
	if err := e.publish(root, name); err != nil {
		return nil, err
	}
	e.usable.Store(true)

	// The new set is in force for whoever starts now, so a caller that gives
	// up no longer turns the call into a failure.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), envFinishTimeout)
	defer cancel()
	if err := e.step(ctx, "unlink"); err != nil {
		return nil, err
	}
	// Links that stay dangle, so they keep nobody from the new set. The next
	// call tries again.
	known := e.known
	if !homeClosed {
		_, err := s.environHome(ctx, envHomeRequest{Phase: envPhaseUnlink, Links: kept, Known: e.known})
		switch {
		case err == nil:
			known = kept
		case ctx.Err() != nil:
			return nil, err
		default:
			e.log.Warn("old environment links not removed", "err", err)
		}
	}
	if err := e.step(ctx, "prune"); err != nil {
		return nil, err
	}
	if err := e.prune(root, name); err != nil {
		return nil, err
	}
	if err := e.step(ctx, "finish"); err != nil {
		return nil, err
	}
	if err := root.Remove(envMarker); err != nil {
		return nil, err
	}
	e.known = known
	e.revision.Store(req.GetRevision())
	return skipped, nil
}

// remember adds links to the known ones. Failed calls can make it grow, so
// the oldest go first; the list on the disk has them too.
func (e *environStore) remember(links [][]byte) {
	e.known = uniquePaths(slices.Concat(links, e.known))
	e.known = e.known[:min(len(e.known), maxEnvListPaths)]
}

// scrubHome scrubs the home directory and sets the reason of every path that
// was not scrubbed. wipe says that wipeLogins follows.
func (s *Service) scrubHome(ctx context.Context, paths []string, reasons []nodev1.SkipReason, wipe bool) error {
	req := envHomeRequest{Phase: envPhaseScrub, Known: s.environ.known, Wipe: wipe}
	var asked []int
	for i, p := range paths {
		if reasons[i] = checkSecretPath(p); reasons[i] == nodev1.SkipReason_SKIP_REASON_UNSPECIFIED {
			req.ScrubPaths = append(req.ScrubPaths, []byte(path.Clean(p)))
			asked = append(asked, i)
		}
	}
	res, err := s.environHome(ctx, req)
	if err != nil {
		return err
	}
	for i, r := range res.Reasons {
		reasons[asked[i]] = nodev1.SkipReason(r)
	}
	return nil
}

// environHome runs one environment operation under the home directory, as the
// sandbox user.
func (s *Service) environHome(ctx context.Context, req envHomeRequest) (envHomeResult, error) {
	req.StoreDir = s.environ.dir
	res, err := s.environ.home.environment(ctx, req)
	if err != nil {
		return res, err
	}
	if res.ListError != "" {
		s.log.Warn("list of environment links not written", "err", res.ListError)
	}
	if res.HomeError != "" {
		s.log.Warn("home directory closed, so no secret file is placed", "err", res.HomeError)
	}
	if len(res.Problems) > 0 {
		s.log.Warn("environment links left as they are", "phase", req.Phase, "paths", res.Problems)
	}
	if len(res.Moved) > 0 {
		s.log.Warn("files of the user have another name now", "phase", req.Phase, "paths", res.Moved)
	}
	return res, nil
}

// build fills the revision directory name with everything but its manifest.
// Until seal, only root can enter it.
func (e *environStore) build(root *os.Root, name string, req *guestv1.ApplyEnvironmentRequest) (*session.Manifest, error) {
	files := path.Join(name, session.FilesDir)
	if err := root.Mkdir(name, 0o700); err != nil {
		return nil, err
	}
	if err := root.Mkdir(files, 0o700); err != nil {
		return nil, err
	}
	if err := root.Chmod(files, 0o755); err != nil {
		return nil, err
	}
	// Without the wipe done, an apply does not get here.
	m := &session.Manifest{Revision: req.GetRevision(), GitCredentials: req.GetGitCredentials(), Wiped: req.GetWipeCreatorLogins()}
	var env, shell bytes.Buffer
	for _, k := range slices.Sorted(maps.Keys(req.GetEnv())) {
		v := req.GetEnv()[k]
		m.Vars = append(m.Vars, session.Entry{Name: k, Size: len(v)})
		env.WriteString(k + "=" + v + "\x00")
		// Between single quotes a shell gives no character a meaning but the
		// quote itself.
		fmt.Fprintf(&shell, "[ \"${%s+x}\" ] || export %s='%s'\n", k, k, strings.ReplaceAll(v, "'", `'\''`))
	}
	for _, f := range []struct {
		name string
		data []byte
		mode fs.FileMode
		uid  int
		gid  int
	}{
		{session.EnvFile, env.Bytes(), 0o640, -1, e.gid},
		{session.ShellFile, shell.Bytes(), 0o640, -1, e.gid},
		{envDigestName, newEnvDigest(req), 0o600, -1, -1},
	} {
		if err := writeStoreFile(root, path.Join(name, f.name), f.data, f.mode, f.uid, f.gid); err != nil {
			return nil, err
		}
	}
	for _, f := range req.GetFiles() {
		if checkSecretPath(f.GetPath()) != nodev1.SkipReason_SKIP_REASON_UNSPECIFIED {
			continue
		}
		mode := fs.FileMode(f.GetMode())
		if mode == 0 {
			mode = 0o600
		}
		file := path.Join(files, envFileName(path.Clean(f.GetPath())))
		if err := writeStoreFile(root, file, f.GetContents(), mode, e.uid, e.gid); err != nil {
			return nil, err
		}
	}
	return m, nil
}

// seal writes the manifest and lets the user in.
func (e *environStore) seal(root *os.Root, name string, m *session.Manifest) error {
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	if err := writeStoreFile(root, path.Join(name, session.ManifestFile), data, 0o640, -1, e.gid); err != nil {
		return err
	}
	if err := root.Chown(name, -1, e.gid); err != nil {
		return err
	}
	return root.Chmod(name, 0o750)
}

// publish points "current" to the revision directory name.
func (e *environStore) publish(root *os.Root, name string) error {
	const next = "next"
	if err := root.Remove(next); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if err := root.Symlink(name, next); err != nil {
		return err
	}
	return root.Rename(next, session.CurrentLink)
}

// writeStoreFile creates a file with its final owner and mode; the umask has
// no say. An id of -1 keeps the agent's own.
func writeStoreFile(root *os.Root, name string, data []byte, mode fs.FileMode, uid, gid int) error {
	f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Chown(uid, gid)
	}
	if err == nil {
		err = f.Chmod(mode)
	}
	return errors.Join(err, f.Close())
}
