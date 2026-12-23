package nodefake

// Phase 4 environments (node.proto: ApplyEnvironment).
//
// A fake VM's guest RAM is the run/bbraft directory inside the VM's
// directory: secret files live there, and the symlinks under home/user point
// into it with relative targets. It is left out of every snapshot and
// removed when the VM stops, resets, crashes or is deleted, so a restored or
// forked VM finds dangling symlinks and no secret, as on a real node.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Limits of ApplyEnvironment (node.proto).
const (
	MaxEnvVars         = 1024
	MaxEnvVarBytes     = 128<<10 - 2 // name plus value: one execve string with '=' and NUL
	MaxEnvBytes        = 1 << 20
	MaxSecretFiles     = 128
	MaxSecretFileBytes = 2 << 20 // all contents together
	MaxSecretPath      = 1024
	MaxScrubPaths      = 256
)

const (
	// runDir is the top directory of a fake VM that is not on its disk.
	runDir = "run"
	// ramDir holds the secret files, relative to the VM directory.
	ramDir = "run/bbraft"
	// homeDir is /home/user, relative to the VM directory.
	homeDir = "home/user"
)

var envNamePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// environ is the environment in force in one VM.
type environ struct {
	revision uint64 // 0 after a failed call
	req      *nodev1.ApplyEnvironmentRequest
	links    []string // cleaned paths whose symlink ApplyEnvironment made
	skipped  []*nodev1.SkippedFile
	wiped    bool // the call that applied it wiped the creator's logins (Phase 7)
}

// Environment is what a fake VM has in force (Node.Environment).
type Environment struct {
	Revision uint64
	Env      map[string]string
	// Files are the secret files in place, by path as requested. Skipped
	// ones are left out.
	Files          map[string]*nodev1.SecretFile
	GitCredentials bool
	// IngressHeld reports that SSH ingress is held (hold_ingress).
	IngressHeld bool
}

// Environment returns what ApplyEnvironment put in force in a VM: the zero
// Revision when nothing is. It works in any state of the VM; ok is false for
// an unknown one.
func (n *Node) Environment(sandboxID string) (env Environment, ok bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if _, ok := n.vms[sandboxID]; !ok {
		return Environment{}, false
	}
	env.IngressHeld = n.held[sandboxID]
	e := n.environs[sandboxID]
	if e == nil || e.revision == 0 {
		return env, true
	}
	env.Revision = e.revision
	env.Env = maps.Clone(e.req.GetEnv())
	env.GitCredentials = e.req.GetGitCredentials()
	env.Files = map[string]*nodev1.SecretFile{}
	for _, f := range e.req.GetFiles() {
		if slices.Contains(e.links, path.Clean(f.GetPath())) {
			env.Files[f.GetPath()] = proto.CloneOf(f)
		}
	}
	return env, true
}

// SetReadOnlyDir makes ApplyEnvironment treat dir, a path under the home
// directory of a VM, as a read-only file system, or ends that. Commands can
// still write there. Like a mount it ends with the VM's RAM.
func (n *Node) SetReadOnlyDir(sandboxID, dir string, readOnly bool) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if _, ok := n.vms[sandboxID]; !ok {
		return fmt.Errorf("nodefake: SetReadOnlyDir: unknown sandbox %q", sandboxID)
	}
	dir = path.Clean(dir)
	dirs := slices.DeleteFunc(n.readOnly[sandboxID], func(d string) bool { return d == dir })
	if readOnly {
		dirs = append(dirs, dir)
	}
	n.readOnly[sandboxID] = dirs
	return nil
}

// readOnlyLocked reports whether the cleaned path p lies in a directory of
// SetReadOnlyDir. Callers hold n.mu.
func (n *Node) readOnlyLocked(id, p string) bool {
	return slices.ContainsFunc(n.readOnly[id], func(d string) bool { return strings.HasPrefix(p, d+"/") })
}

// checkEnvironment validates an ApplyEnvironment request. Its errors never
// quote a value or contents.
func checkEnvironment(req *nodev1.ApplyEnvironmentRequest) error {
	bad := func(format string, args ...any) error {
		return status.Errorf(codes.InvalidArgument, "ApplyEnvironment: "+format, args...)
	}
	if req.GetRevision() == 0 {
		if !req.GetOpenIngress() || len(req.GetEnv()) > 0 || len(req.GetFiles()) > 0 || req.GetScrub() ||
			len(req.GetScrubPaths()) > 0 || req.GetGitCredentials() || req.GetWipeCreatorLogins() {
			return bad("revision 0 takes open_ingress and nothing else")
		}
		return nil
	}
	if len(req.GetEnv()) > MaxEnvVars {
		return bad("%d variables, at most %d", len(req.GetEnv()), MaxEnvVars)
	}
	total := 0
	for k, v := range req.GetEnv() {
		if !envNamePattern.MatchString(k) {
			return bad("bad variable name %q", k)
		}
		if strings.ContainsRune(v, 0) {
			return bad("variable %s contains NUL", k)
		}
		if len(k)+len(v) > MaxEnvVarBytes {
			return bad("variable %s is larger than %d bytes", k, MaxEnvVarBytes)
		}
		total += len(k) + len(v)
	}
	if total > MaxEnvBytes {
		return bad("variables of %d bytes together, at most %d", total, MaxEnvBytes)
	}
	if len(req.GetFiles()) > MaxSecretFiles {
		return bad("%d files, at most %d", len(req.GetFiles()), MaxSecretFiles)
	}
	total = 0
	seen := map[string]bool{}
	for _, f := range req.GetFiles() {
		if p := path.Clean(f.GetPath()); seen[p] {
			return bad("path %q twice", p)
		} else {
			seen[p] = true
		}
		if f.GetMode() > 0o777 {
			return bad("mode %o is above 777", f.GetMode())
		}
		total += len(f.GetContents())
	}
	if total > MaxSecretFileBytes {
		return bad("files of %d bytes together, at most %d", total, MaxSecretFileBytes)
	}
	if len(req.GetScrubPaths()) > MaxScrubPaths {
		return bad("%d scrub_paths, at most %d", len(req.GetScrubPaths()), MaxScrubPaths)
	}
	if len(req.GetScrubPaths()) > 0 && !req.GetScrub() {
		return bad("scrub_paths needs scrub")
	}
	return nil
}

// sameEnvironment compares what a repeated revision must not change.
func sameEnvironment(a, b *nodev1.ApplyEnvironmentRequest) bool {
	return maps.Equal(a.GetEnv(), b.GetEnv()) && a.GetGitCredentials() == b.GetGitCredentials() &&
		slices.EqualFunc(a.GetFiles(), b.GetFiles(), func(x, y *nodev1.SecretFile) bool {
			return x.GetPath() == y.GetPath() && x.GetMode() == y.GetMode() && bytes.Equal(x.GetContents(), y.GetContents())
		})
}

// ApplyEnvironment implements nodev1.NodeServer (node.proto:
// ApplyEnvironment). It runs under the node's lock, so a stop waits for it.
func (n *Node) ApplyEnvironment(_ context.Context, req *nodev1.ApplyEnvironmentRequest) (*nodev1.ApplyEnvironmentResponse, error) {
	if err := n.phase4Enabled("ApplyEnvironment"); err != nil {
		return nil, err
	}
	id := req.GetSandboxId()
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.readyLocked(id); err != nil {
		return nil, err
	}
	if err := checkEnvironment(req); err != nil {
		return nil, err
	}
	cur := n.environs[id]
	if cur == nil {
		cur = &environ{}
	}
	switch rev := req.GetRevision(); {
	case rev == 0:
		delete(n.held, id)
		return &nodev1.ApplyEnvironmentResponse{Revision: cur.revision}, nil
	case rev < cur.revision:
		return &nodev1.ApplyEnvironmentResponse{Revision: cur.revision}, nil
	case rev == cur.revision:
		if !sameEnvironment(cur.req, req) {
			return nil, status.Errorf(codes.AlreadyExists, "environment revision %d has other content", rev)
		}
	default:
		// Phase 7: a node without the logins capability ignores the wipe.
		wipe := req.GetWipeCreatorLogins() && !n.DisablePhase7
		next, err := n.applyLocked(id, cur, req, wipe && !n.GuestIgnoresWipe)
		if err != nil {
			// A mix of both sets can be left; what is ours stays known.
			n.environs[id] = &environ{links: next.links}
			return nil, status.Errorf(codes.Internal, "apply environment: %v", err)
		}
		n.environs[id] = next
		cur = next
		if wipe && !next.wiped { // a guest that predates the wipe applied the rest
			return nil, status.Error(codes.Unimplemented, "ApplyEnvironment: the guest agent predates wipe_creator_logins")
		}
		if next.wiped {
			delete(n.env, id) // the VM's env the node keeps
		}
	}
	if req.GetOpenIngress() {
		delete(n.held, id)
	}
	return &nodev1.ApplyEnvironmentResponse{Revision: cur.revision, Skipped: cur.skipped, Wiped: cur.wiped}, nil
}

// applyLocked replaces cur with req on the VM's files, and with wipe
// removes the creator's logins (phase7.go) after the scrub, which it
// implies. On an error the returned environ still lists the symlinks that
// may exist. Callers hold n.mu.
func (n *Node) applyLocked(id string, cur *environ, req *nodev1.ApplyEnvironmentRequest, wipe bool) (*environ, error) {
	next := &environ{revision: req.GetRevision(), req: proto.CloneOf(req), links: slices.Clone(cur.links)}
	scrubbing := req.GetScrub() || wipe
	home, err := os.OpenRoot(filepath.Join(n.vmDir(id), homeDir))
	if err != nil {
		return next, err
	}
	defer home.Close()

	// What goes: every symlink of ours that is not asked for again, or all of
	// them for a scrub.
	want := map[string]bool{}
	for _, f := range req.GetFiles() {
		want[path.Clean(f.GetPath())] = true
	}
	for _, p := range cur.links {
		if want[p] && !scrubbing {
			continue
		}
		if ours, err := isSecretLink(home, p); err != nil {
			return next, err
		} else if ours {
			if n.readOnlyLocked(id, p) {
				if scrubbing {
					return next, fmt.Errorf("remove %q: %w", p, syscall.EROFS)
				}
				continue // it stays and dangles
			}
			if err := home.Remove(p); err != nil {
				return next, err
			}
		}
	}
	var scrubSkipped []*nodev1.SkippedFile
	if scrubbing {
		known := []string{".git-credentials", ".config/gh/hosts.yml"}
		keys, err := fs.Glob(home.FS(), ".ssh/id_*")
		if err != nil {
			return next, err
		}
		for _, p := range slices.Concat(known, keys) {
			if _, err := scrub(home, p); err != nil {
				return next, err
			}
		}
		for _, p := range req.GetScrubPaths() {
			reason := checkSecretPath(p)
			if reason == nodev1.SkipReason_SKIP_REASON_UNSPECIFIED {
				if reason, err = scrub(home, path.Clean(p)); err != nil {
					return next, err
				}
			}
			if reason != nodev1.SkipReason_SKIP_REASON_UNSPECIFIED {
				scrubSkipped = append(scrubSkipped, &nodev1.SkippedFile{Path: p, Reason: reason})
			}
		}
	}
	if wipe {
		if err := n.wipeLoginsLocked(id, home); err != nil {
			return next, err
		}
		next.wiped = true
	}

	dir := filepath.Join(n.vmDir(id), ramDir, strconv.FormatUint(req.GetRevision(), 10))
	if err := os.RemoveAll(dir); err != nil {
		return next, err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return next, err
	}
	next.links = nil
	for i, f := range req.GetFiles() {
		p := path.Clean(f.GetPath())
		reason := checkSecretPath(f.GetPath())
		if reason == nodev1.SkipReason_SKIP_REASON_UNSPECIFIED {
			file := filepath.Join(dir, strconv.Itoa(i))
			mode := fs.FileMode(f.GetMode())
			if mode == 0 {
				mode = 0o600
			}
			if err := os.WriteFile(file, f.GetContents(), 0o600); err != nil {
				return next, err
			}
			if err := os.Chmod(file, mode); err != nil {
				return next, err
			}
			if n.readOnlyLocked(id, p) {
				reason = nodev1.SkipReason_SKIP_REASON_NOT_WRITABLE
			} else if reason, err = n.linkSecret(home, id, p, file); err != nil {
				return next, err
			}
		}
		if reason != nodev1.SkipReason_SKIP_REASON_UNSPECIFIED {
			next.skipped = append(next.skipped, &nodev1.SkippedFile{Path: f.GetPath(), Reason: reason})
			continue
		}
		next.links = append(next.links, p)
	}
	next.skipped = append(next.skipped, scrubSkipped...)

	// The contents of the set before are gone from RAM too.
	old, err := os.ReadDir(filepath.Dir(dir))
	if err != nil {
		return next, err
	}
	for _, e := range old {
		if e.Name() != filepath.Base(dir) {
			if err := os.RemoveAll(filepath.Join(filepath.Dir(dir), e.Name())); err != nil {
				return next, err
			}
		}
	}
	return next, nil
}

// checkSecretPath checks a path's text: UNSPECIFIED means it can be used.
func checkSecretPath(p string) nodev1.SkipReason {
	c := path.Clean(p)
	switch {
	case p == "" || len(p) > MaxSecretPath || strings.ContainsRune(p, 0) || c == ".":
		return nodev1.SkipReason_SKIP_REASON_INVALID
	case path.IsAbs(p):
		return nodev1.SkipReason_SKIP_REASON_ABSOLUTE
	case c == ".." || strings.HasPrefix(c, "../"):
		return nodev1.SkipReason_SKIP_REASON_ESCAPES
	}
	return nodev1.SkipReason_SKIP_REASON_UNSPECIFIED
}

// pathProblem turns an error about a path's parents into a skip reason;
// UNSPECIFIED means that it is another error.
func pathProblem(err error) nodev1.SkipReason {
	switch {
	case strings.Contains(err.Error(), "path escapes"):
		return nodev1.SkipReason_SKIP_REASON_ESCAPES
	case errors.Is(err, syscall.ENOTDIR), errors.Is(err, fs.ErrExist):
		return nodev1.SkipReason_SKIP_REASON_NOT_A_DIRECTORY
	case errors.Is(err, syscall.ENAMETOOLONG):
		return nodev1.SkipReason_SKIP_REASON_INVALID
	}
	return nodev1.SkipReason_SKIP_REASON_UNSPECIFIED
}

// isSecretLink reports whether p is a symlink ApplyEnvironment made, in this
// boot or in one before.
func isSecretLink(home *os.Root, p string) (bool, error) {
	fi, err := home.Lstat(p)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) || pathProblem(err) != nodev1.SkipReason_SKIP_REASON_UNSPECIFIED {
			return false, nil
		}
		return false, err
	}
	if fi.Mode()&fs.ModeSymlink == 0 {
		return false, nil
	}
	target, err := home.Readlink(p)
	if err != nil {
		return false, err
	}
	return strings.Contains(target, "../"+ramDir+"/"), nil
}

// scrub removes the file or symlink at p, whoever made it.
func scrub(home *os.Root, p string) (nodev1.SkipReason, error) {
	fi, err := home.Lstat(p)
	if errors.Is(err, fs.ErrNotExist) {
		return nodev1.SkipReason_SKIP_REASON_UNSPECIFIED, nil
	}
	if err != nil {
		if reason := pathProblem(err); reason != nodev1.SkipReason_SKIP_REASON_UNSPECIFIED {
			return reason, nil
		}
		return nodev1.SkipReason_SKIP_REASON_UNSPECIFIED, err
	}
	if fi.IsDir() {
		return nodev1.SkipReason_SKIP_REASON_IS_A_DIRECTORY, nil
	}
	return nodev1.SkipReason_SKIP_REASON_UNSPECIFIED, home.Remove(p)
}

// linkSecret puts a symlink to file at p under the VM's home.
func (n *Node) linkSecret(home *os.Root, id, p, file string) (nodev1.SkipReason, error) {
	none := nodev1.SkipReason_SKIP_REASON_UNSPECIFIED
	if err := home.MkdirAll(path.Dir(p), 0o755); err != nil {
		if reason := pathProblem(err); reason != none {
			return reason, nil
		}
		return none, err
	}
	if _, err := home.Lstat(p); err == nil {
		ours, err := isSecretLink(home, p)
		if err != nil {
			return none, err
		}
		if !ours {
			return nodev1.SkipReason_SKIP_REASON_EXISTS, nil
		}
		if err := home.Remove(p); err != nil {
			return none, err
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		if reason := pathProblem(err); reason != none {
			return reason, nil
		}
		return none, err
	}
	// The target is relative to where the parent really is.
	parent, err := filepath.EvalSymlinks(filepath.Join(n.vmDir(id), homeDir, filepath.FromSlash(path.Dir(p))))
	if err != nil {
		return none, err
	}
	base, err := filepath.EvalSymlinks(filepath.Dir(file))
	if err != nil {
		return none, err
	}
	target, err := filepath.Rel(parent, filepath.Join(base, filepath.Base(file)))
	if err != nil {
		return none, fmt.Errorf("link %s: %w", p, err)
	}
	return none, home.Symlink(target, p)
}
