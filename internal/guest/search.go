package guest

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"regexp"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Limits of SearchFiles, FindInFiles and ReplaceInFiles, from nodev1.Node.
const (
	maxSearchPaths   = 10_000
	maxFindMatches   = 1_000
	maxMatchChars    = 500
	maxPatternBytes  = 1024
	maxFindFileBytes = 5 << 20
	binaryProbeBytes = 8 << 10
	maxWalkErrors    = 100
	// walkGuardEntries and walkGuardTime stop a walk of a huge tree.
	walkGuardEntries = 500_000
	walkGuardTime    = 30 * time.Second
	maxReplacePaths  = 100
	maxReplaceFile   = 5 << 20
	maxReplaceResult = 64 << 20
	maxReplaceValue  = 64 << 10
)

// Values of ReplaceResult.error (nodev1.Node.ReplaceInFiles).
const (
	replaceInvalidPath = "invalid_path"
	replaceNotFound    = "not_found"
	replaceIsSymlink   = "is_symlink"
	replaceNotAFile    = "not_a_file"
	replaceTooLarge    = "too_large"
	replaceFailed      = "failed"
)

// replaceTempPrefix marks the staging file of a replacement, a hidden
// sibling of the file that is removed on every failure path.
const replaceTempPrefix = ".bbraft-replace."

// walkGuard stops a walk after walkGuardEntries entries or walkGuardTime.
type walkGuard struct {
	left     int
	deadline time.Time
}

// newWalkGuard starts the guard of one call. walkEntries and walkTime of the
// server replace the limits; they are zero in production and set only by
// tests with small values.
func (f *fileServer) newWalkGuard() *walkGuard {
	return &walkGuard{
		left:     cmp.Or(f.walkEntries, walkGuardEntries),
		deadline: time.Now().Add(cmp.Or(f.walkTime, walkGuardTime)),
	}
}

// visit counts one entry; false means the walk must stop.
func (g *walkGuard) visit() bool {
	g.left--
	return g.left >= 0 && g.timeLeft()
}

// timeLeft reports whether the walk's time is not up.
func (g *walkGuard) timeLeft() bool { return time.Now().Before(g.deadline) }

// walkErrors collects the errors lines of a walk: at most maxWalkErrors,
// later ones are left out.
type walkErrors []string

func (e *walkErrors) add(format string, args ...any) {
	if len(*e) < maxWalkErrors {
		*e = append(*e, fmt.Sprintf(format, args...))
	}
}

// walkProblem is why an entry could not be searched, without the OS path
// of an fs.PathError (the line names the canonical path itself).
func walkProblem(err error) string {
	if pe, ok := errors.AsType[*fs.PathError](err); ok && pe.Err != nil {
		return pe.Err.Error()
	}
	return err.Error()
}

// linkOnWayError is lstatNoFollow's error for a symlink among the
// directories on the way to a path.
type linkOnWayError struct {
	Link string // the symlink, relative to the root
}

func (e *linkOnWayError) Error() string { return e.Link + ": a symlink is on the way" }

// lstatNoFollow is r.Lstat(rel) without following any symlink: it lstats the
// directories on the way to rel one after the other, from the shortest
// prefix, and the first symlink among them is a *linkOnWayError naming it.
// os.Root follows a symlink only in an element it resolves, and a call on a
// prefix resolves only elements already proven not to be symlinks, so none
// is ever followed. The last element is not followed either: a symlink there
// is returned as it is. An element on the way that is not a directory
// is ENOTDIR.
func lstatNoFollow(r *os.Root, rel string) (fs.FileInfo, error) {
	if rel != "." {
		parts := strings.Split(rel, "/")
		for i := 1; i < len(parts); i++ {
			dir := strings.Join(parts[:i], "/")
			fi, err := r.Lstat(dir)
			if err != nil {
				return nil, err
			}
			switch {
			case fi.Mode()&fs.ModeSymlink != 0:
				return nil, &linkOnWayError{Link: dir}
			case !fi.IsDir():
				return nil, &fs.PathError{Op: "lstat", Path: dir, Err: syscall.ENOTDIR}
			}
		}
	}
	return r.Lstat(rel)
}

// isLink reports whether lstatNoFollow's result is a symlink: one on the way
// or the entry itself.
func isLink(fi fs.FileInfo, err error) bool {
	if _, ok := errors.AsType[*linkOnWayError](err); ok {
		return true
	}
	return err == nil && fi.Mode()&fs.ModeSymlink != 0
}

// walkStart resolves the starting path of a search or find (empty: the
// home directory) to a directory, or with fileOK a regular file, reached
// without following a symlink: one on the way or at the path is
// INVALID_ARGUMENT, a missing path NOT_FOUND.
func (f *fileServer) walkStart(op, p string, fileOK bool) (rt *root, rel, canonical string, fi fs.FileInfo, err error) {
	if len(p) > maxPathLen || strings.ContainsRune(p, 0) {
		return nil, "", "", nil, status.Errorf(codes.InvalidArgument, "%s: the path is not valid", op)
	}
	rt, rel, canonical, err = f.resolve(cmp.Or(p, homeSpec))
	if err != nil {
		return nil, "", "", nil, err
	}
	fi, err = lstatNoFollow(rt.r, rel)
	switch {
	case isLink(fi, err):
		return nil, "", "", nil, status.Errorf(codes.InvalidArgument, "%s %s: a symlink is on the way or at the path", op, canonical)
	case errors.Is(err, syscall.ENOTDIR):
		return nil, "", "", nil, status.Errorf(codes.NotFound, "%s %s: no such file or directory", op, canonical)
	case err != nil:
		return nil, "", "", nil, fileErr(op, canonical, err)
	case !fi.IsDir() && !(fileOK && fi.Mode().IsRegular()):
		return nil, "", "", nil, status.Errorf(codes.InvalidArgument, "%s %s: not a directory", op, canonical)
	}
	return rt, rel, canonical, fi, nil
}

// walkTree walks the tree at rel depth first, the names of each directory
// in byte order, and calls visit for each entry below rel that guard lets
// through. Symlinks are entries, never entered. A directory that can't be
// read adds a line to errs and the walk goes on; a name that is not valid
// UTF-8 is left out with a line. visit returns fs.SkipAll to end the walk.
// Reaching the guard's limits sets truncated. A cancelled ctx ends the walk
// with its status.
func walkTree(ctx context.Context, rt *root, rel string, guard *walkGuard, errs *walkErrors, truncated *bool,
	visit func(name string, d fs.DirEntry) error) error {
	err := fs.WalkDir(rt.r.FS(), rel, func(name string, d fs.DirEntry, err error) error {
		if cerr := ctx.Err(); cerr != nil {
			return cerr
		}
		if err != nil {
			if !errors.Is(err, fs.ErrNotExist) { // removed while walking
				errs.add("%s: %s", path.Join(rt.spec, name), walkProblem(err))
			}
			if d != nil && d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if name == rel {
			return nil
		}
		if !guard.visit() {
			*truncated = true
			return fs.SkipAll
		}
		if !utf8.ValidString(d.Name()) {
			errs.add("%s: a name that is not valid UTF-8", path.Join(rt.spec, path.Dir(name)))
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		return visit(name, d)
	})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return status.FromContextError(ctxErr).Err()
		}
		return status.Errorf(codes.Internal, "walk %s: %v", path.Join(rt.spec, rel), err)
	}
	return nil
}

// checkPattern is the rule every pattern has: 1 to maxPatternBytes bytes.
func checkPattern(pattern string) error {
	if pattern == "" || len(pattern) > maxPatternBytes {
		return status.Errorf(codes.InvalidArgument, "pattern must be 1 to %d bytes", maxPatternBytes)
	}
	return nil
}

// searchFiles lists every file, directory and symlink under p whose name
// matches the glob pattern (nodev1.Node.SearchFiles).
func (f *fileServer) searchFiles(ctx context.Context, p, pattern string) (*nodev1.SearchFilesResponse, error) {
	if err := checkPattern(pattern); err != nil {
		return nil, err
	}
	if _, err := path.Match(pattern, ""); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "pattern: %v", err)
	}
	rt, rel, _, _, err := f.walkStart("search", p, false)
	if err != nil {
		return nil, err
	}
	out := &nodev1.SearchFilesResponse{}
	var errs walkErrors
	err = walkTree(ctx, rt, rel, f.newWalkGuard(), &errs, &out.Truncated, func(name string, d fs.DirEntry) error {
		if ok, _ := path.Match(pattern, d.Name()); !ok { // the pattern was checked
			return nil
		}
		if len(out.Paths) == maxSearchPaths {
			out.Truncated = true
			return fs.SkipAll
		}
		out.Paths = append(out.Paths, path.Join(rt.spec, name))
		return nil
	})
	if err != nil {
		return nil, err
	}
	out.Errors = errs
	return out, nil
}

// findMatcher matches one line.
type findMatcher func(line []byte) bool

// cutChars returns line as valid UTF-8, cut to its first n code points.
func cutChars(line []byte, n int) string {
	s := strings.ToValidUTF8(string(line), "\uFFFD")
	if len(s) <= n { // n bytes are at most n characters
		return s
	}
	i := 0
	for k := range s {
		if i == n {
			return s[:k]
		}
		i++
	}
	return s
}

// findInFiles lists every line under p (or in p, a regular file) that holds
// pattern (nodev1.Node.FindInFiles).
func (f *fileServer) findInFiles(ctx context.Context, p, pattern string, regex bool) (*nodev1.FindInFilesResponse, error) {
	if err := checkPattern(pattern); err != nil {
		return nil, err
	}
	match := findMatcher(func(line []byte) bool { return bytes.Contains(line, []byte(pattern)) })
	if regex {
		re, err := regexp.Compile(pattern)
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "regex: %v", err)
		}
		match = re.Match
	}
	rt, rel, _, fi, err := f.walkStart("find", p, true)
	if err != nil {
		return nil, err
	}
	out := &nodev1.FindInFilesResponse{}
	var errs walkErrors
	guard := f.newWalkGuard()
	// scan adds the matches of the regular file at name; fs.SkipAll ends the
	// walk.
	scan := func(name string, expect fs.FileInfo) error {
		canonical := path.Join(rt.spec, name)
		data, err := f.readFindFile(rt.r, name, expect)
		if err != nil {
			if !errors.Is(err, fs.ErrNotExist) { // removed while walking
				errs.add("%s: %s", canonical, walkProblem(err))
			}
			return nil
		}
		var num uint32
		for line := range bytes.Lines(data) {
			num++
			line = bytes.TrimSuffix(bytes.TrimSuffix(line, []byte("\n")), []byte("\r"))
			if !match(line) {
				continue
			}
			if len(out.Matches) == maxFindMatches {
				out.Truncated = true
				return fs.SkipAll
			}
			out.Matches = append(out.Matches, &nodev1.FindMatch{Path: canonical, Line: num, Content: cutChars(line, maxMatchChars)})
		}
		if !guard.timeLeft() {
			out.Truncated = true
			return fs.SkipAll
		}
		return nil
	}
	if fi.Mode().IsRegular() {
		if err := scan(rel, fi); err != nil && !errors.Is(err, fs.SkipAll) {
			return nil, err
		}
		out.Errors = errs
		return out, nil
	}
	err = walkTree(ctx, rt, rel, guard, &errs, &out.Truncated, func(name string, d fs.DirEntry) error {
		if !d.Type().IsRegular() {
			return nil // directories are entered, symlinks and the rest skipped
		}
		// The entry as it is now, no link followed (Root.Lstat, not d.Info,
		// whose lookup of a name from Root.FS is not tied to the root). A link
		// put there since is not regular: skipped like any other.
		info, err := rt.r.Lstat(name)
		switch {
		case errors.Is(err, fs.ErrNotExist): // removed while walking
			return nil
		case err != nil:
			errs.add("%s: %s", path.Join(rt.spec, name), walkProblem(err))
			return nil
		case !info.Mode().IsRegular():
			return nil
		}
		return scan(name, info)
	})
	if err != nil {
		return nil, err
	}
	out.Errors = errs
	return out, nil
}

// errSkipFile reports a file find does not search: too large, binary or not
// a regular file. readFindFile returns it with no data.
var errSkipFile = errors.New("skipped")

// readFindFile reads the regular file at rel for find, or returns nil data
// for one it skips without an error: over maxFindFileBytes, binary (a NUL
// byte among the first binaryProbeBytes) or no longer a regular file. It
// opens without blocking, so a FIFO put in the file's place can't hold the
// walk. expect is the entry the walk listed; a file swapped for something
// else since is errSwapped.
func (f *fileServer) readFindFile(r *os.Root, rel string, expect fs.FileInfo) ([]byte, error) {
	data, err := f.readBounded(r, rel, expect, maxFindFileBytes, true)
	switch {
	case errors.Is(err, errSkipFile):
		return nil, nil
	case err != nil:
		return nil, err
	}
	return data, nil
}

// errTooLarge is readBounded's error for a file over its limit.
var errTooLarge = errors.New("too large")

// errSwapped is readBounded's error for a file that is not the entry the
// caller saw: it was replaced, say by a symlink, between that look and the
// open.
var errSwapped = errors.New("changed while it was being read")

// readBounded reads the regular file at rel, at most limit bytes. expect is
// the entry the caller saw there without following links (an lstat or a
// directory entry's Info). The open follows a symlink in the last element, so
// the opened file must be the same file as expect: otherwise the entry was
// swapped after it was seen and the result is errSwapped, with nothing read.
// A file over limit is errTooLarge, one that is not regular errSkipFile (a
// FIFO or device swapped in is opened without blocking and never read). With
// probe, a NUL byte among the first binaryProbeBytes is errSkipFile before the
// rest is read, and a file over limit is errSkipFile too.
func (f *fileServer) readBounded(r *os.Root, rel string, expect fs.FileInfo, limit int64, probe bool) ([]byte, error) {
	if f.beforeOpen != nil {
		f.beforeOpen(rel)
	}
	file, err := r.OpenFile(rel, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	fi, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !os.SameFile(expect, fi) {
		return nil, errSwapped
	}
	if !fi.Mode().IsRegular() {
		return nil, errSkipFile
	}
	tooLarge := errTooLarge
	if probe {
		tooLarge = errSkipFile
	}
	if fi.Size() > limit {
		return nil, tooLarge
	}
	var head []byte
	if probe {
		head = make([]byte, binaryProbeBytes)
		n, err := io.ReadFull(file, head)
		if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, err
		}
		head = head[:n]
		if bytes.IndexByte(head, 0) >= 0 {
			return nil, errSkipFile
		}
	}
	rest, err := io.ReadAll(io.LimitReader(file, limit+1-int64(len(head))))
	if err != nil {
		return nil, err
	}
	data := append(head, rest...)
	if int64(len(data)) > limit {
		return nil, tooLarge
	}
	return data, nil
}

// replaceInFiles replaces every occurrence of pattern by value in each
// listed regular file (nodev1.Node.ReplaceInFiles).
func (f *fileServer) replaceInFiles(ctx context.Context, paths []string, pattern, value string) (*nodev1.ReplaceInFilesResponse, error) {
	switch k := len(paths); {
	case k == 0 || k > maxReplacePaths:
		return nil, status.Errorf(codes.InvalidArgument, "%d paths, want 1 to %d", k, maxReplacePaths)
	case pattern == "" || len(pattern) > maxReplaceValue:
		return nil, status.Errorf(codes.InvalidArgument, "pattern must be 1 to %d bytes", maxReplaceValue)
	case len(value) > maxReplaceValue:
		return nil, status.Errorf(codes.InvalidArgument, "new_value is above %d bytes", maxReplaceValue)
	}
	out := &nodev1.ReplaceInFilesResponse{}
	for _, p := range paths {
		if err := ctx.Err(); err != nil {
			return nil, status.FromContextError(err).Err()
		}
		res := &nodev1.ReplaceResult{Path: p}
		k, problem := f.replaceOne(p, []byte(pattern), []byte(value))
		res.Ok, res.Replacements, res.Error = problem == "", k, problem
		out.Results = append(out.Results, res)
	}
	return out, nil
}

// replaceOne replaces in one file and returns how often, or the problem.
func (f *fileServer) replaceOne(p string, pattern, value []byte) (uint32, string) {
	if len(p) > maxPathLen || strings.ContainsRune(p, 0) {
		return 0, replaceInvalidPath
	}
	rt, rel, canonical, err := f.resolve(p)
	if err != nil {
		return 0, replaceInvalidPath
	}
	fi, err := lstatNoFollow(rt.r, rel)
	switch {
	case isLink(fi, err):
		return 0, replaceIsSymlink
	case errors.Is(err, fs.ErrNotExist), errors.Is(err, syscall.ENOTDIR):
		return 0, replaceNotFound
	case err != nil:
		f.log.Warn("replace: lstat", "path", canonical, "err", err)
		return 0, replaceFailed
	case !fi.Mode().IsRegular():
		return 0, replaceNotAFile
	case fi.Size() > maxReplaceFile:
		return 0, replaceTooLarge
	}
	data, err := f.readBounded(rt.r, rel, fi, maxReplaceFile, false)
	switch {
	case errors.Is(err, errSwapped):
		f.log.Warn("replace: the file changed after it was checked", "path", canonical)
		return 0, replaceFailed
	case errors.Is(err, errTooLarge):
		return 0, replaceTooLarge
	case errors.Is(err, errSkipFile):
		return 0, replaceNotAFile
	case errors.Is(err, fs.ErrNotExist):
		return 0, replaceNotFound
	case err != nil:
		f.log.Warn("replace: read", "path", canonical, "err", err)
		return 0, replaceFailed
	}
	k := bytes.Count(data, pattern)
	if k == 0 {
		return 0, ""
	}
	if int64(len(data))+int64(k)*(int64(len(value))-int64(len(pattern))) > maxReplaceResult {
		return 0, replaceTooLarge
	}
	if err := f.writeReplacement(rt.r, rel, bytes.ReplaceAll(data, pattern, value), fi); err != nil {
		f.log.Warn("replace: write", "path", canonical, "err", err)
		return 0, replaceFailed
	}
	return uint32(k), ""
}

// writeReplacement writes data to a new file next to rel and renames it over
// rel, with the permission and special bits and the owner of old, which the
// caller lstat'ed. The new file is a new inode: a hard link to rel keeps the
// old contents. A failure leaves rel as it was and removes the new file,
// except a failure to sync the parent directory, which comes after the
// rename.
func (f *fileServer) writeReplacement(r *os.Root, rel string, data []byte, old fs.FileInfo) error {
	tmp := path.Join(path.Dir(rel), replaceTempPrefix+randSuffix())
	file, err := r.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	fail := func(err error) error {
		if rerr := r.Remove(tmp); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
			f.log.Warn("replace: remove the staging file", "path", tmp, "err", rerr)
		}
		return err
	}
	if _, err := file.Write(data); err != nil {
		return fail(errors.Join(err, file.Close()))
	}
	// The owner first: a chown can clear the special bits the mode sets.
	if st, ok := old.Sys().(*syscall.Stat_t); ok && (int(st.Uid) != os.Geteuid() || int(st.Gid) != os.Getegid()) {
		if err := file.Chown(int(st.Uid), int(st.Gid)); err != nil {
			return fail(errors.Join(err, file.Close()))
		}
	}
	if err := file.Chmod(fileMode(unixMode(old.Mode()))); err != nil { // OpenFile's mode is filtered by umask
		return fail(errors.Join(err, file.Close()))
	}
	if err := f.syncFile(file); err != nil {
		return fail(errors.Join(err, file.Close()))
	}
	if err := file.Close(); err != nil {
		return fail(err)
	}
	if err := r.Rename(tmp, rel); err != nil {
		return fail(err)
	}
	// Make the rename itself durable, as PutFile does. The file is replaced
	// by now, so a failure here is reported but cannot undo it.
	dir, err := r.Open(path.Dir(rel))
	if err != nil {
		return fmt.Errorf("open the parent directory: %w", err)
	}
	syncErr := f.syncDir(dir)
	return errors.Join(syncErr, dir.Close())
}
