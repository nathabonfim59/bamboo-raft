package guest

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// These tests run the search, find and replace of a fileServer over real
// directories under t.TempDir(), as the unprivileged test user. The same
// code runs in the file helper of a real guest; search_service_test.go sends
// calls through the whole service and the helper, and the last test here
// feeds the helper protocol's parent side with malformed frames.

// srchEnv is a fileServer over a fresh home and tmp directory. The API
// paths are /home/user/... and /tmp/...; the directories are temporary.
type srchEnv struct {
	fs   *fileServer
	home string
	tmp  string
}

func newSrchEnv(t *testing.T) *srchEnv {
	t.Helper()
	base := t.TempDir()
	e := &srchEnv{home: filepath.Join(base, "home"), tmp: filepath.Join(base, "tmp")}
	roots := make([]*os.Root, 0, 2)
	for _, d := range []string{e.home, e.tmp} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
		r, err := os.OpenRoot(d)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { r.Close() })
		roots = append(roots, r)
	}
	e.fs = newFileServer(roots[0], roots[1], nil, nil)
	return e
}

// put writes a file under the home, with its parents, and returns its path.
func (e *srchEnv) put(t *testing.T, rel, content string) string {
	t.Helper()
	p := filepath.Join(e.home, rel)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

// mkdir creates directories under the home.
func (e *srchEnv) mkdir(t *testing.T, rels ...string) {
	t.Helper()
	for _, rel := range rels {
		if err := os.MkdirAll(filepath.Join(e.home, rel), 0o755); err != nil {
			t.Fatal(err)
		}
	}
}

// link creates the symlink rel under the home, pointing at target.
func (e *srchEnv) link(t *testing.T, target, rel string) {
	t.Helper()
	p := filepath.Join(e.home, rel)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, p); err != nil {
		t.Fatal(err)
	}
}

// srchNeedNonRoot skips a test that relies on a permission denial: root
// bypasses it.
func srchNeedNonRoot(t *testing.T) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("root is not denied by mode bits; this test needs an unprivileged user")
	}
}

// srchDeny makes p unreadable and lets the cleanup restore it, so that the
// temporary directory can be removed.
func srchDeny(t *testing.T, p string, mode os.FileMode) {
	t.Helper()
	if err := os.Chmod(p, mode); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(p, 0o755) })
}

func srchWantCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("code %v (%v), want %v", got, err, want)
	}
}

// srchMatches renders find matches as path:line:content.
func srchMatches(res *nodev1.FindInFilesResponse) []string {
	var out []string
	for _, m := range res.GetMatches() {
		out = append(out, fmt.Sprintf("%s:%d:%s", m.GetPath(), m.GetLine(), m.GetContent()))
	}
	return out
}

// TestSearchFilesNeverFollowsSymlinks: a symlink is a name to search and
// never a directory to enter: links to a directory, to a file, to a path
// outside the roots, to the other root and loops are listed as themselves
// and nothing is listed under them.
func TestSearchFilesNeverFollowsSymlinks(t *testing.T) {
	e := newSrchEnv(t)
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "secret.py"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"s/d1/x.py", "s/d2/y.py", "s/d2/z.txt"} {
		e.put(t, f, "")
	}
	e.mkdir(t, "s/d2/sub")
	e.link(t, "d1", "s/link.py")
	e.link(t, "d2", "s/linkdir")
	e.link(t, "d1/x.py", "s/file.py")
	e.link(t, "loop", "s/loop")
	e.link(t, "b", "s/a")
	e.link(t, "a", "s/b")
	e.link(t, outside, "s/out")
	e.link(t, e.tmp, "s/tmplink")
	if err := os.MkdirAll(filepath.Join(e.tmp, "t1"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(e.tmp, "t1/q.py"), nil, 0o644); err != nil {
		t.Fatal(err)
	}

	const h = "/home/user/"
	for _, tc := range []struct {
		name, path, pattern string
		want                []string
	}{
		{"Glob", "s", "*.py", []string{h + "s/d1/x.py", h + "s/d2/y.py", h + "s/file.py", h + "s/link.py"}},
		{"Class", "s", "[xy].p?", []string{h + "s/d1/x.py", h + "s/d2/y.py"}},
		{"NotThroughLinkToDir", "s", "z.txt", []string{h + "s/d2/z.txt"}},
		{"NotThroughLinkOutside", "s", "secret.py", nil},
		{"NotThroughLinkToOtherRoot", "s", "q.py", nil},
		{"LinksAreNames", "s", "link*", []string{h + "s/link.py", h + "s/linkdir"}},
		{"Loops", "s", "[abl]*", []string{h + "s/a", h + "s/b", h + "s/link.py", h + "s/linkdir", h + "s/loop"}},
		{"Directory", "/home/user/s/d2", "*", []string{h + "s/d2/sub", h + "s/d2/y.py", h + "s/d2/z.txt"}},
		{"EmptyPathIsHome", "", "x.py", []string{h + "s/d1/x.py"}},
		{"OtherRoot", "/tmp", "q.py", []string{"/tmp/t1/q.py"}},
		{"PatternOf1024Bytes", "s", strings.Repeat("a", 1024), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res, err := e.fs.searchFiles(t.Context(), tc.path, tc.pattern)
			if err != nil {
				t.Fatalf("searchFiles(%q, %q): %v", tc.path, tc.pattern, err)
			}
			if !slices.Equal(res.Paths, tc.want) || res.Truncated || len(res.Errors) > 0 {
				t.Errorf("searchFiles(%q, %q) = %v truncated=%v errors=%v, want %v", tc.path, tc.pattern, res.Paths, res.Truncated, res.Errors, tc.want)
			}
		})
	}

	for _, tc := range []struct {
		name, path, pattern string
		code                codes.Code
	}{
		{"LinkToDirAtPath", "s/linkdir", "*", codes.InvalidArgument},
		{"LinkToDirOnTheWay", "s/linkdir/sub", "*", codes.InvalidArgument},
		{"LinkToFileAtPath", "s/file.py", "*", codes.InvalidArgument},
		{"LinkOnTheWay", "s/link.py/x.py", "*", codes.InvalidArgument},
		{"LinkOutsideAtPath", "s/out", "*", codes.InvalidArgument},
		{"LinkOutsideOnTheWay", "s/out/secret.py", "*", codes.InvalidArgument},
		{"LinkToOtherRoot", "s/tmplink", "*", codes.InvalidArgument},
		{"LoopAtPath", "s/loop", "*", codes.InvalidArgument},
		{"LoopOnTheWay", "s/loop/x", "*", codes.InvalidArgument},
		{"LoopPairOnTheWay", "s/a/b", "*", codes.InvalidArgument},
		{"File", "s/d1/x.py", "*", codes.InvalidArgument},
		{"Missing", "s/nope", "*", codes.NotFound},
		{"MissingOnTheWay", "s/nope/deeper", "*", codes.NotFound},
		{"FileOnTheWay", "s/d1/x.py/deeper", "*", codes.NotFound},
		{"Outside", "/etc", "*", codes.InvalidArgument},
		{"OutsideByDotDot", "/home/user/../../etc", "*", codes.InvalidArgument},
		{"NUL", "s/a\x00b", "*", codes.InvalidArgument},
		{"PathTooLong", strings.Repeat("a/", 2049), "*", codes.InvalidArgument},
		{"BadPattern", "s", "[", codes.InvalidArgument},
		{"BadPatternAfterText", "s", "a[", codes.InvalidArgument},
		{"EmptyPattern", "s", "", codes.InvalidArgument},
		{"LongPattern", "s", strings.Repeat("a", 1025), codes.InvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := e.fs.searchFiles(t.Context(), tc.path, tc.pattern)
			srchWantCode(t, err, tc.code)
		})
	}
}

// TestSearchFilesLimit: at most 10,000 paths, in walk order, then
// truncated; exactly 10,000 is not truncated.
func TestSearchFilesLimit(t *testing.T) {
	e := newSrchEnv(t)
	for _, dir := range []struct {
		name string
		n    int
	}{{"exact", maxSearchPaths}, {"many", maxSearchPaths + 1}} {
		if err := os.MkdirAll(filepath.Join(e.home, dir.name), 0o755); err != nil {
			t.Fatal(err)
		}
		for i := range dir.n {
			if err := os.WriteFile(filepath.Join(e.home, dir.name, fmt.Sprintf("f%d.log", i)), nil, 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, tc := range []struct {
		path      string
		truncated bool
	}{{"exact", false}, {"many", true}} {
		t.Run(tc.path, func(t *testing.T) {
			res, err := e.fs.searchFiles(t.Context(), tc.path, "*.log")
			if err != nil {
				t.Fatal(err)
			}
			if len(res.Paths) != maxSearchPaths || res.Truncated != tc.truncated || !slices.IsSorted(res.Paths) {
				t.Errorf("%d paths, truncated=%v, sorted=%v; want %d in walk order, truncated=%v",
					len(res.Paths), res.Truncated, slices.IsSorted(res.Paths), maxSearchPaths, tc.truncated)
			}
		})
	}
}

// TestWalkGuardDefaults: no test limit is set unless a test sets it, and
// the guard starts from the contract's limits.
func TestWalkGuardDefaults(t *testing.T) {
	e := newSrchEnv(t)
	if e.fs.walkEntries != 0 || e.fs.walkTime != 0 {
		t.Fatalf("a new file server has walk limits %d, %v; they are for tests only", e.fs.walkEntries, e.fs.walkTime)
	}
	g := e.fs.newWalkGuard()
	if left := time.Until(g.deadline); g.left != walkGuardEntries || left > walkGuardTime || left < walkGuardTime-5*time.Second {
		t.Errorf("default guard: %d entries, %v left; want %d and about %v", g.left, left, walkGuardEntries, walkGuardTime)
	}
}

// TestWalkGuard: a walk stops, with truncated, after the guard's entries
// or time, for search and for find.
func TestWalkGuard(t *testing.T) {
	e := newSrchEnv(t)
	for i := range 6 {
		e.put(t, fmt.Sprintf("g/f%d.txt", i), "beta\n")
	}
	for _, tc := range []struct {
		name      string
		entries   int
		limit     time.Duration
		want      int
		truncated bool
	}{
		{"EntriesAboveTree", 7, 0, 6, false},
		{"EntriesEqualTree", 6, 0, 6, false},
		{"EntriesBelowTree", 5, 0, 5, true},
		{"OneEntry", 1, 0, 1, true},
		{"TimeIsUp", 0, -time.Second, 0, true},
		{"TimeLeft", 0, time.Hour, 6, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e.fs.walkEntries, e.fs.walkTime = tc.entries, tc.limit
			t.Cleanup(func() { e.fs.walkEntries, e.fs.walkTime = 0, 0 })
			search, err := e.fs.searchFiles(t.Context(), "g", "*")
			if err != nil {
				t.Fatal(err)
			}
			if len(search.Paths) != tc.want || search.Truncated != tc.truncated {
				t.Errorf("search: %d paths, truncated=%v; want %d, %v", len(search.Paths), search.Truncated, tc.want, tc.truncated)
			}
			find, err := e.fs.findInFiles(t.Context(), "g", "beta", false)
			if err != nil {
				t.Fatal(err)
			}
			if len(find.Matches) != tc.want || find.Truncated != tc.truncated {
				t.Errorf("find: %d matches, truncated=%v; want %d, %v", len(find.Matches), find.Truncated, tc.want, tc.truncated)
			}
		})
	}
}

// TestWalkCancelled: a cancelled call stops its walk with Canceled and no
// partial answer.
func TestWalkCancelled(t *testing.T) {
	e := newSrchEnv(t)
	for i := range 20 {
		e.put(t, fmt.Sprintf("c/f%d.txt", i), "beta\n")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	res, err := e.fs.searchFiles(ctx, "c", "*")
	srchWantCode(t, err, codes.Canceled)
	if res != nil {
		t.Errorf("a cancelled search answered %v", res)
	}
	fres, err := e.fs.findInFiles(ctx, "c", "beta", false)
	srchWantCode(t, err, codes.Canceled)
	if fres != nil {
		t.Errorf("a cancelled find answered %v", fres)
	}
	rres, err := e.fs.replaceInFiles(ctx, []string{"c/f0.txt"}, "beta", "x")
	srchWantCode(t, err, codes.Canceled)
	if rres != nil {
		t.Errorf("a cancelled replace answered %v", rres)
	}
	if got, _ := os.ReadFile(filepath.Join(e.home, "c/f0.txt")); string(got) != "beta\n" {
		t.Errorf("a cancelled replace wrote %q", got)
	}
}

// TestWalkUnreadable: a directory or file that can't be read adds a line to
// errors (at most 100) and the walk goes on.
func TestWalkUnreadable(t *testing.T) {
	srchNeedNonRoot(t)
	e := newSrchEnv(t)
	e.put(t, "u/ok/a.txt", "beta\n")
	e.put(t, "u/locked/b.txt", "beta\n")
	e.put(t, "u/zlast/c.txt", "beta\n")
	e.put(t, "u/locked.txt", "beta\n")
	srchDeny(t, filepath.Join(e.home, "u/locked"), 0)
	srchDeny(t, filepath.Join(e.home, "u/locked.txt"), 0)

	search, err := e.fs.searchFiles(t.Context(), "u", "*.txt")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"/home/user/u/locked.txt", "/home/user/u/ok/a.txt", "/home/user/u/zlast/c.txt"}
	if !slices.Equal(search.Paths, want) || search.Truncated {
		t.Errorf("search = %v truncated=%v, want %v", search.Paths, search.Truncated, want)
	}
	if len(search.Errors) != 1 || !strings.HasPrefix(search.Errors[0], "/home/user/u/locked: ") || !strings.HasSuffix(search.Errors[0], "permission denied") {
		t.Errorf("search errors %q, want one line for /home/user/u/locked", search.Errors)
	}

	find, err := e.fs.findInFiles(t.Context(), "u", "beta", false)
	if err != nil {
		t.Fatal(err)
	}
	wantMatches := []string{"/home/user/u/ok/a.txt:1:beta", "/home/user/u/zlast/c.txt:1:beta"}
	if got := srchMatches(find); !slices.Equal(got, wantMatches) {
		t.Errorf("find = %v, want %v", got, wantMatches)
	}
	if len(find.Errors) != 2 {
		t.Errorf("find errors %q, want a line for the directory and one for the file", find.Errors)
	}

	t.Run("AtMost100Lines", func(t *testing.T) {
		for i := range maxWalkErrors + 5 {
			dir := fmt.Sprintf("w/d%03d", i)
			e.mkdir(t, dir)
			srchDeny(t, filepath.Join(e.home, dir), 0)
		}
		res, err := e.fs.searchFiles(t.Context(), "w", "*")
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Errors) != maxWalkErrors || len(res.Paths) != maxWalkErrors+5 {
			t.Errorf("%d errors lines and %d paths, want %d and %d", len(res.Errors), len(res.Paths), maxWalkErrors, maxWalkErrors+5)
		}
	})
}

// TestWalkBadNames: a name that is not valid UTF-8 is left out, with a line
// in errors, and a directory of such a name is not entered.
func TestWalkBadNames(t *testing.T) {
	e := newSrchEnv(t)
	e.put(t, "n/good.py", "beta\n")
	e.put(t, "n/bad\xffname.py", "beta\n")
	e.put(t, "n/bad\xffdir/x.py", "beta\n")
	search, err := e.fs.searchFiles(t.Context(), "n", "*.py")
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"/home/user/n/good.py"}; !slices.Equal(search.Paths, want) {
		t.Errorf("search = %v, want %v", search.Paths, want)
	}
	wantErr := "/home/user/n: a name that is not valid UTF-8"
	if len(search.Errors) != 2 || search.Errors[0] != wantErr || search.Errors[1] != wantErr {
		t.Errorf("search errors %q, want two lines %q", search.Errors, wantErr)
	}
	find, err := e.fs.findInFiles(t.Context(), "n", "beta", false)
	if err != nil {
		t.Fatal(err)
	}
	if got := srchMatches(find); !slices.Equal(got, []string{"/home/user/n/good.py:1:beta"}) || len(find.Errors) != 2 {
		t.Errorf("find = %v errors %q", got, find.Errors)
	}
}

// TestFindInFiles: lines that hold the pattern, plain or RE2, in regular
// files only.
func TestFindInFiles(t *testing.T) {
	e := newSrchEnv(t)
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "out.txt"), []byte("beta\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	e.put(t, "f/a.txt", "alpha\nbeta here\r\ngamma beta\n")
	e.put(t, "f/bin.dat", "beta\x00")
	e.put(t, "f/big.txt", "beta\n"+strings.Repeat("a", 6_000_000))
	e.put(t, "f/long.txt", "beta"+strings.Repeat("0", 600)+"\n")
	e.link(t, "a.txt", "f/l.txt")
	e.link(t, outside, "f/outdir")
	e.link(t, filepath.Join(outside, "out.txt"), "f/outfile.txt")
	e.put(t, "g/r.txt", "abc\na.c\n")
	e.put(t, "g/u.txt", "beta \xff\xfe end\n")
	e.put(t, "g/m.txt", "beta"+strings.Repeat("é", 600)+"\n")
	e.put(t, "g/n.txt", "x\nbeta")
	e.put(t, "g/empty.txt", "")
	// A NUL as the last byte of the 8 KiB probe makes a file binary; one just
	// after it does not.
	e.put(t, "p/in.dat", strings.Repeat("x", binaryProbeBytes-1)+"\x00beta\n")
	e.put(t, "p/out.dat", "beta\n"+strings.Repeat("x", binaryProbeBytes-5)+"\x00")
	// Exactly 5 MiB is searched, one byte more is skipped.
	e.put(t, "s5/at.txt", "beta\n"+strings.Repeat("a", maxFindFileBytes-5))
	e.put(t, "s5/over.txt", "beta\n"+strings.Repeat("a", maxFindFileBytes-4))

	const h = "/home/user/"
	long := "beta" + strings.Repeat("0", maxMatchChars-4)
	for _, tc := range []struct {
		name, path, pattern string
		regex               bool
		want                []string
	}{
		{"Plain", "f", "beta", false, []string{h + "f/a.txt:2:beta here", h + "f/a.txt:3:gamma beta", h + "f/long.txt:1:" + long}},
		{"Regex", "f", "^gam+a", true, []string{h + "f/a.txt:3:gamma beta"}},
		{"RegexAlternation", "f/a.txt", "alpha|gamma", true, []string{h + "f/a.txt:1:alpha", h + "f/a.txt:3:gamma beta"}},
		{"PlainParen", "f", "(", false, nil},
		{"OneFile", "f/a.txt", "a", false, []string{h + "f/a.txt:1:alpha", h + "f/a.txt:2:beta here", h + "f/a.txt:3:gamma beta"}},
		{"PlainIsNotRegex", "g/r.txt", "a.c", false, []string{h + "g/r.txt:2:a.c"}},
		{"RegexDot", "g/r.txt", "a.c", true, []string{h + "g/r.txt:1:abc", h + "g/r.txt:2:a.c"}},
		{"InvalidUTF8", "g/u.txt", "beta", false, []string{h + "g/u.txt:1:beta \uFFFD end"}},
		{"CutByCodePoints", "g/m.txt", "beta", false, []string{h + "g/m.txt:1:beta" + strings.Repeat("é", maxMatchChars-4)}},
		{"LastLineWithoutNewline", "g/n.txt", "beta", false, []string{h + "g/n.txt:2:beta"}},
		{"NULAtTheEndOfTheProbe", "p/in.dat", "beta", false, nil},
		{"NULAfterTheProbe", "p/out.dat", "beta", false, []string{h + "p/out.dat:1:beta"}},
		{"SizeLimit", "s5", "beta", false, []string{h + "s5/at.txt:1:beta"}},
		{"EmptyPathIsHome", "", "alpha", false, []string{h + "f/a.txt:1:alpha"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res, err := e.fs.findInFiles(t.Context(), tc.path, tc.pattern, tc.regex)
			if err != nil {
				t.Fatalf("findInFiles: %v", err)
			}
			if got := srchMatches(res); !slices.Equal(got, tc.want) || res.Truncated || len(res.Errors) > 0 {
				t.Errorf("findInFiles(%q, %q, %v) = %q truncated=%v errors=%v, want %q", tc.path, tc.pattern, tc.regex, got, res.Truncated, res.Errors, tc.want)
			}
		})
	}

	for _, tc := range []struct {
		name, path, pattern string
		regex               bool
		code                codes.Code
	}{
		{"BadRegex", "f", "(", true, codes.InvalidArgument},
		{"Backreference", "f", `(a)\1`, true, codes.InvalidArgument},
		{"EmptyPattern", "f", "", false, codes.InvalidArgument},
		{"LongPattern", "f", strings.Repeat("a", 1025), false, codes.InvalidArgument},
		{"LinkToFileAtPath", "f/l.txt", "beta", false, codes.InvalidArgument},
		{"LinkToDirAtPath", "f/outdir", "beta", false, codes.InvalidArgument},
		{"LinkOnTheWay", "f/outdir/out.txt", "beta", false, codes.InvalidArgument},
		{"Missing", "f/nope", "beta", false, codes.NotFound},
		{"Outside", "/etc/passwd", "root", false, codes.InvalidArgument},
		{"NUL", "f/a\x00", "beta", false, codes.InvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := e.fs.findInFiles(t.Context(), tc.path, tc.pattern, tc.regex)
			srchWantCode(t, err, tc.code)
		})
	}
}

// TestFindInFilesLimit: at most 1,000 matches in all, then truncated; exactly
// 1,000 is not truncated.
func TestFindInFilesLimit(t *testing.T) {
	e := newSrchEnv(t)
	e.put(t, "m/many.txt", strings.Repeat("beta\n", maxFindMatches+1))
	e.put(t, "x/exact.txt", strings.Repeat("beta\n", maxFindMatches))
	e.put(t, "y/a.txt", strings.Repeat("beta\n", 600))
	e.put(t, "y/b.txt", strings.Repeat("beta\n", 600))
	for _, tc := range []struct {
		path      string
		lastLine  uint32
		lastPath  string
		truncated bool
	}{
		{"m", maxFindMatches, "/home/user/m/many.txt", true},
		{"x", maxFindMatches, "/home/user/x/exact.txt", false},
		{"y", 400, "/home/user/y/b.txt", true},
	} {
		t.Run(tc.path, func(t *testing.T) {
			res, err := e.fs.findInFiles(t.Context(), tc.path, "beta", false)
			if err != nil {
				t.Fatal(err)
			}
			if len(res.Matches) != maxFindMatches || res.Truncated != tc.truncated {
				t.Fatalf("%d matches, truncated=%v; want %d, %v", len(res.Matches), res.Truncated, maxFindMatches, tc.truncated)
			}
			if last := res.Matches[maxFindMatches-1]; last.Line != tc.lastLine || last.Path != tc.lastPath {
				t.Errorf("last match %s:%d, want %s:%d", last.Path, last.Line, tc.lastPath, tc.lastLine)
			}
		})
	}
}

// srchReplaceSummary renders results as "path ok N" or "path error".
func srchReplaceSummary(res *nodev1.ReplaceInFilesResponse) []string {
	var out []string
	for _, r := range res.GetResults() {
		if r.GetOk() {
			out = append(out, fmt.Sprintf("%s ok %d", r.GetPath(), r.GetReplacements()))
		} else {
			out = append(out, r.GetPath()+" "+r.GetError())
		}
	}
	return out
}

// srchInode is the inode of p without following a symlink.
func srchInode(t *testing.T, p string) uint64 {
	t.Helper()
	fi, err := os.Lstat(p)
	if err != nil {
		t.Fatal(err)
	}
	return fi.Sys().(*syscall.Stat_t).Ino
}

// srchDirNames lists the names in dir.
func srchDirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, de := range entries {
		out = append(out, de.Name())
	}
	return out
}

// TestReplaceInFiles: per-path results in request order with the contract's
// error strings; a written file is a new inode with the old mode, a file
// without an occurrence is not written.
func TestReplaceInFiles(t *testing.T) {
	e := newSrchEnv(t)
	a := e.put(t, "r/a.txt", "foo bar foo\n")
	if err := os.Chmod(a, 0o640); err != nil {
		t.Fatal(err)
	}
	hard := filepath.Join(e.home, "r/hard.txt")
	if err := os.Link(a, hard); err != nil {
		t.Fatal(err)
	}
	b := e.put(t, "r/b.txt", "nothing\n")
	past := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
	if err := os.Chtimes(b, past, past); err != nil {
		t.Fatal(err)
	}
	e.link(t, "a.txt", "r/l.txt")
	e.link(t, "r", "ldir")
	e.mkdir(t, "r/dir")
	e.put(t, "r/big.bin", strings.Repeat("\x00", maxReplaceFile+1))
	tmpFile := filepath.Join(e.tmp, "t.txt")
	if err := os.WriteFile(tmpFile, []byte("foo\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	inodeA, inodeB := srchInode(t, a), srchInode(t, b)

	res, err := e.fs.replaceInFiles(t.Context(), []string{
		"r/a.txt", "/home/user/r/b.txt", "r/l.txt", "ldir/a.txt", "r/dir", "r/missing", "r/a.txt/x",
		"/etc/passwd", "r/big.bin", "r/a\x00", strings.Repeat("a", maxPathLen+1), "/tmp/t.txt", "r/a.txt",
	}, "foo", "qux")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"r/a.txt ok 2", "/home/user/r/b.txt ok 0", "r/l.txt is_symlink", "ldir/a.txt is_symlink", "r/dir not_a_file",
		"r/missing not_found", "r/a.txt/x not_found", "/etc/passwd invalid_path", "r/big.bin too_large",
		"r/a\x00 invalid_path", strings.Repeat("a", maxPathLen+1) + " invalid_path", "/tmp/t.txt ok 1", "r/a.txt ok 0",
	}
	if got := srchReplaceSummary(res); !slices.Equal(got, want) {
		t.Errorf("results\n%q\nwant\n%q", got, want)
	}

	for _, tc := range []struct{ path, want string }{
		{a, "qux bar qux\n"}, {hard, "foo bar foo\n"}, {b, "nothing\n"}, {tmpFile, "qux\n"},
		{filepath.Join(e.home, "r/l.txt"), "qux bar qux\n"}, // the link still reads the new a.txt
	} {
		if got, err := os.ReadFile(tc.path); err != nil || string(got) != tc.want {
			t.Errorf("%s holds %q (%v), want %q", tc.path, got, err, tc.want)
		}
	}
	if got := srchInode(t, a); got == inodeA {
		t.Error("the written file kept its inode: it must be a new file renamed over the old one")
	}
	if got := srchInode(t, hard); got != inodeA {
		t.Error("the hard link does not point at the old inode")
	}
	fi, err := os.Lstat(b)
	if err != nil {
		t.Fatal(err)
	}
	if srchInode(t, b) != inodeB || !fi.ModTime().Equal(past) {
		t.Errorf("the file without an occurrence was written: inode %d (was %d), mtime %v", srchInode(t, b), inodeB, fi.ModTime())
	}
	if fi, err := os.Stat(a); err != nil || fi.Mode().Perm() != 0o640 {
		t.Errorf("mode after the replace %v (%v), want 0640", fi.Mode(), err)
	}
	if got, want := srchDirNames(t, filepath.Join(e.home, "r")), []string{"a.txt", "b.txt", "big.bin", "dir", "hard.txt", "l.txt"}; !slices.Equal(got, want) {
		t.Errorf("directory holds %v, want %v: no temp file may stay", got, want)
	}

	t.Run("Delete", func(t *testing.T) {
		res, err := e.fs.replaceInFiles(t.Context(), []string{"r/a.txt"}, " bar", "")
		if err != nil || len(res.Results) != 1 || !res.Results[0].Ok || res.Results[0].Replacements != 1 {
			t.Fatalf("replaceInFiles deleting: %v, %v", res, err)
		}
		if got, _ := os.ReadFile(a); string(got) != "qux qux\n" {
			t.Errorf("after deleting a.txt holds %q", got)
		}
	})
}

// TestReplaceKeepsMode: the permission and special bits and the owner of the
// file stay, whatever the umask.
func TestReplaceKeepsMode(t *testing.T) {
	e := newSrchEnv(t)
	for _, mode := range []os.FileMode{0o600, 0o640, 0o755, 0o444, 0o755 | os.ModeSetuid} {
		t.Run(mode.String(), func(t *testing.T) {
			p := e.put(t, "m/"+strings.ReplaceAll(mode.String(), "-", "_"), "foo\n")
			if err := os.Chmod(p, mode); err != nil {
				t.Fatal(err)
			}
			before, err := os.Lstat(p)
			if err != nil {
				t.Fatal(err)
			}
			res, err := e.fs.replaceInFiles(t.Context(), []string{p[len(e.home)+1:]}, "foo", "bar")
			if err != nil || !res.Results[0].Ok {
				t.Fatalf("replaceInFiles: %v, %v", res, err)
			}
			after, err := os.Lstat(p)
			if err != nil {
				t.Fatal(err)
			}
			if after.Mode() != before.Mode() {
				t.Errorf("mode %v after, %v before", after.Mode(), before.Mode())
			}
			b, a := before.Sys().(*syscall.Stat_t), after.Sys().(*syscall.Stat_t)
			if a.Uid != b.Uid || a.Gid != b.Gid {
				t.Errorf("owner %d:%d after, %d:%d before", a.Uid, a.Gid, b.Uid, b.Gid)
			}
		})
	}
}

// TestReplaceFailureLeavesFileUnchanged: a failure at any step leaves the
// file as it was and no temporary file in its directory.
func TestReplaceFailureLeavesFileUnchanged(t *testing.T) {
	e := newSrchEnv(t)
	p := e.put(t, "f/a.txt", "foo\n")
	inode := srchInode(t, p)
	boom := errors.New("injected")
	replace := func(t *testing.T) []string {
		t.Helper()
		res, err := e.fs.replaceInFiles(t.Context(), []string{"f/a.txt"}, "foo", "qux")
		if err != nil {
			t.Fatal(err)
		}
		return srchReplaceSummary(res)
	}
	unchanged := func(t *testing.T) {
		t.Helper()
		if got, _ := os.ReadFile(p); string(got) != "foo\n" || srchInode(t, p) != inode {
			t.Errorf("the file changed: %q, inode %d (was %d)", got, srchInode(t, p), inode)
		}
		if got := srchDirNames(t, filepath.Dir(p)); !slices.Equal(got, []string{"a.txt"}) {
			t.Errorf("directory holds %v: no temp file may stay", got)
		}
	}

	t.Run("SyncFails", func(t *testing.T) {
		orig := e.fs.syncFile
		e.fs.syncFile = func(*os.File) error { return boom }
		t.Cleanup(func() { e.fs.syncFile = orig })
		if got := replace(t); !slices.Equal(got, []string{"f/a.txt failed"}) {
			t.Errorf("results %q, want failed", got)
		}
		unchanged(t)
	})
	t.Run("DirectoryNotWritable", func(t *testing.T) {
		srchNeedNonRoot(t)
		srchDeny(t, filepath.Dir(p), 0o555)
		if got := replace(t); !slices.Equal(got, []string{"f/a.txt failed"}) {
			t.Errorf("results %q, want failed", got)
		}
		if err := os.Chmod(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		unchanged(t)
	})
	t.Run("Unreadable", func(t *testing.T) {
		srchNeedNonRoot(t)
		srchDeny(t, p, 0)
		if got := replace(t); !slices.Equal(got, []string{"f/a.txt failed"}) {
			t.Errorf("results %q, want failed", got)
		}
		if err := os.Chmod(p, 0o644); err != nil {
			t.Fatal(err)
		}
		unchanged(t)
	})
	t.Run("DirectorySyncFailsAfterTheRename", func(t *testing.T) {
		// The rename is done by then, so the file is replaced; the call
		// reports failed, and still leaves no temp file.
		orig := e.fs.syncDir
		e.fs.syncDir = func(*os.File) error { return boom }
		t.Cleanup(func() { e.fs.syncDir = orig })
		if got := replace(t); !slices.Equal(got, []string{"f/a.txt failed"}) {
			t.Errorf("results %q, want failed", got)
		}
		if got, _ := os.ReadFile(p); string(got) != "qux\n" {
			t.Errorf("the file holds %q, want the replacement", got)
		}
		if got := srchDirNames(t, filepath.Dir(p)); !slices.Equal(got, []string{"a.txt"}) {
			t.Errorf("directory holds %v: no temp file may stay", got)
		}
	})
}

// srchSwapForLink makes the first open of rel (relative to the home) find a
// symlink to target, a name in the same directory, where the regular file was
// seen: the file is removed and the link put in its place from the
// fileServer's beforeOpen seam, after the lstat or listing and before the
// open. The seam is cleared when the test ends.
func srchSwapForLink(t *testing.T, e *srchEnv, rel, target string) {
	t.Helper()
	swapped := false
	e.fs.beforeOpen = func(got string) {
		if got != rel || swapped {
			return
		}
		swapped = true
		p := filepath.Join(e.home, rel)
		if err := os.Remove(p); err != nil {
			t.Errorf("swap: %v", err)
			return
		}
		if err := os.Symlink(target, p); err != nil {
			t.Errorf("swap: %v", err)
		}
	}
	t.Cleanup(func() {
		e.fs.beforeOpen = nil
		if !swapped {
			t.Errorf("the seam never ran for %s: the swap was not tested", rel)
		}
	})
}

// srchWantLink checks that p is still a symlink to target.
func srchWantLink(t *testing.T, p, target string) {
	t.Helper()
	if got, err := os.Readlink(p); err != nil || got != target {
		t.Errorf("%s is no longer a symlink to %s: %q, %v", p, target, got, err)
	}
}

// TestReplaceFileSwappedForSymlink: a regular file swapped for a symlink to
// another file of the home after replace's lstat is neither read nor written
// through: the path comes back failed, the target keeps its contents and
// inode, the link is still a link and no temp file stays.
func TestReplaceFileSwappedForSymlink(t *testing.T) {
	e := newSrchEnv(t)
	e.put(t, "w/a.txt", "foo\n")
	target := e.put(t, "w/target.txt", "foo foo\n")
	inode := srchInode(t, target)
	srchSwapForLink(t, e, "w/a.txt", "target.txt")

	t.Run("Failed", func(t *testing.T) {
		res, err := e.fs.replaceInFiles(t.Context(), []string{"w/a.txt"}, "foo", "qux")
		if err != nil {
			t.Fatal(err)
		}
		if got := srchReplaceSummary(res); !slices.Equal(got, []string{"w/a.txt failed"}) {
			t.Errorf("results %q, want failed", got)
		}
	})
	t.Run("TargetUntouched", func(t *testing.T) {
		if got, _ := os.ReadFile(target); string(got) != "foo foo\n" || srchInode(t, target) != inode {
			t.Errorf("the target changed: %q, inode %d (was %d)", got, srchInode(t, target), inode)
		}
	})
	t.Run("LinkStaysALink", func(t *testing.T) {
		srchWantLink(t, filepath.Join(e.home, "w/a.txt"), "target.txt")
	})
	t.Run("NoTempFile", func(t *testing.T) {
		if got := srchDirNames(t, filepath.Join(e.home, "w")); !slices.Equal(got, []string{"a.txt", "target.txt"}) {
			t.Errorf("directory holds %v: no temp file may stay", got)
		}
	})
}

// TestFindFileSwappedForSymlink: a regular file the walk (or the call's own
// path) showed, swapped for a symlink to another file of the home before it
// is opened, is not read through the link: no match comes from the target
// under the link's name, and the file is an errors line.
func TestFindFileSwappedForSymlink(t *testing.T) {
	for _, tc := range []struct {
		name, path string
		want       []string // the matches
	}{
		{"InTheWalk", "w", []string{"/home/user/w/target.txt:1:beta secret"}}, // the target's own match only
		{"SingleFile", "w/a.txt", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newSrchEnv(t)
			e.put(t, "w/a.txt", "beta here\n")
			e.put(t, "w/target.txt", "beta secret\n")
			srchSwapForLink(t, e, "w/a.txt", "target.txt")

			res, err := e.fs.findInFiles(t.Context(), tc.path, "beta", false)
			if err != nil {
				t.Fatal(err)
			}
			if got := srchMatches(res); !slices.Equal(got, tc.want) || res.Truncated {
				t.Errorf("matches %q truncated=%v, want %q: nothing may be read through the link", got, res.Truncated, tc.want)
			}
			if len(res.Errors) != 1 || !strings.HasPrefix(res.Errors[0], "/home/user/w/a.txt: ") {
				t.Errorf("errors %q, want one line for /home/user/w/a.txt", res.Errors)
			}
			srchWantLink(t, filepath.Join(e.home, "w/a.txt"), "target.txt")
			if got, _ := os.ReadFile(filepath.Join(e.home, "w/target.txt")); string(got) != "beta secret\n" {
				t.Errorf("the target holds %q", got)
			}
		})
	}
}

// TestReplaceSize: a file over 5 MiB is too_large before it is read; one
// that would pass 64 MiB after the replace is too_large and unchanged.
func TestReplaceSize(t *testing.T) {
	e := newSrchEnv(t)
	e.put(t, "z/edge.txt", strings.Repeat("a", maxReplaceFile))
	e.put(t, "z/over.txt", strings.Repeat("a", maxReplaceFile+1))
	grows := e.put(t, "z/grows.txt", strings.Repeat("a", maxReplaceFile))
	res, err := e.fs.replaceInFiles(t.Context(), []string{"z/edge.txt", "z/over.txt", "z/grows.txt"}, "a", strings.Repeat("b", 13))
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"z/edge.txt too_large", "z/over.txt too_large", "z/grows.txt too_large"}
	if got := srchReplaceSummary(res); !slices.Equal(got, want) {
		t.Errorf("results %q, want %q", got, want)
	}
	if fi, err := os.Stat(grows); err != nil || fi.Size() != maxReplaceFile {
		t.Errorf("the file that would grow too much changed: %v, %v", fi, err)
	}
	// A file of exactly 5 MiB is within the limit when it grows little.
	res, err = e.fs.replaceInFiles(t.Context(), []string{"z/edge.txt"}, "b", "c")
	if err != nil || !res.Results[0].Ok || res.Results[0].Replacements != 0 {
		t.Errorf("5 MiB without an occurrence: %v, %v", res, err)
	}
}

// TestReplaceCallErrors: arguments the whole call is refused for.
func TestReplaceCallErrors(t *testing.T) {
	e := newSrchEnv(t)
	e.put(t, "a.txt", "x")
	many := make([]string, maxReplacePaths+1)
	for i := range many {
		many[i] = "a.txt"
	}
	big := strings.Repeat("a", maxReplaceValue+1)
	for _, tc := range []struct {
		name           string
		paths          []string
		pattern, value string
	}{
		{"NoPath", nil, "x", ""},
		{"TooManyPaths", many, "x", ""},
		{"EmptyPattern", []string{"a.txt"}, "", "y"},
		{"LongPattern", []string{"a.txt"}, big, ""},
		{"LongValue", []string{"a.txt"}, "x", big},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := e.fs.replaceInFiles(t.Context(), tc.paths, tc.pattern, tc.value)
			srchWantCode(t, err, codes.InvalidArgument)
		})
	}
	t.Run("LimitsAreAllowed", func(t *testing.T) {
		res, err := e.fs.replaceInFiles(t.Context(), many[:maxReplacePaths], strings.Repeat("q", maxReplaceValue), strings.Repeat("r", maxReplaceValue))
		if err != nil || len(res.Results) != maxReplacePaths {
			t.Errorf("100 paths and 64 KiB values: %d results, %v", len(res.GetResults()), err)
		}
	})
}

// TestHelperWalkFixtures: the parent side of the helper protocol refuses a
// child whose walk or replace result is malformed, and reads a right one.
func TestHelperWalkFixtures(t *testing.T) {
	t.Run("RightResult", func(t *testing.T) {
		h := newFixtureHelper(t, "walk-ok")
		res, err := h.searchFiles(t.Context(), "x", "*")
		if err != nil {
			t.Fatal(err)
		}
		if want := []string{"/home/user/a", "/tmp/b"}; !slices.Equal(res.Paths, want) || !res.Truncated ||
			!slices.Equal(res.Errors, []string{"/home/user/x: permission denied"}) {
			t.Errorf("result %v truncated=%v errors=%q", res.Paths, res.Truncated, res.Errors)
		}
	})
	for _, tc := range []struct{ fixture, op string }{
		{"walk-count-mismatch", "search"},
		{"walk-bad-path", "search"},
		{"walk-unclean-path", "search"},
		{"walk-wrong-kind", "search"}, // matches in a search result
		{"walk-empty-batch", "search"},
		{"walk-too-many-errors", "search"},
		{"walk-over-limit", "search"},
		{"walk-bad-match", "find"},
		{"walk-long-match", "find"},
		{"walk-paths-for-find", "find"},
		{"replace-count-mismatch", "replace"},
		{"replace-unknown-error", "replace"},
		{"replace-inconsistent", "replace"},
	} {
		t.Run(tc.fixture, func(t *testing.T) {
			h := newFixtureHelper(t, tc.fixture)
			var err error
			switch tc.op {
			case "search":
				_, err = h.searchFiles(t.Context(), "x", "*")
			case "find":
				_, err = h.findInFiles(t.Context(), "x", "a", false)
			default:
				_, err = h.replaceInFiles(t.Context(), []string{"a"}, "x", "y")
			}
			if status.Code(err) != codes.Internal || !strings.Contains(err.Error(), errHelperProtocol.Error()) {
				t.Errorf("error %v, want INTERNAL with a helper protocol error", err)
			}
		})
	}
}
