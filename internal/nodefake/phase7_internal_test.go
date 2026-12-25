package nodefake

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestWalkGuard: a search or find that visits more entries than the guard,
// or runs longer, stops with truncated set (node.proto: "File search").
// The contract's guard is 500,000 entries or 30 s; the fake's hooks shrink
// it, and are zero (the contract's values) outside tests.
func TestWalkGuard(t *testing.T) {
	if n := New("fake-guard-default", t.TempDir()); n.walkEntries != 0 || n.walkTime != 0 {
		t.Fatalf("walk guard hooks set by default: %d entries, %v", n.walkEntries, n.walkTime)
	}
	n := New("fake-guard", t.TempDir())
	id := ids.Sandbox()
	if _, err := n.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: id}); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(n.vmDir(id), homeDir, "w")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		if err := os.WriteFile(filepath.Join(dir, "f"+strconv.Itoa(i)), []byte("needle\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name    string
		entries int
		d       time.Duration
		max     int // at most this many results
	}{
		{"Entries", 5, 0, 5},
		{"Time", 0, time.Nanosecond, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n.walkEntries, n.walkTime = tc.entries, tc.d
			defer func() { n.walkEntries, n.walkTime = 0, 0 }()
			sr, err := n.SearchFiles(t.Context(), &nodev1.SearchFilesRequest{SandboxId: id, Path: "w", Pattern: "f*"})
			if err != nil {
				t.Fatal(err)
			}
			if !sr.Truncated || len(sr.Paths) > tc.max {
				t.Errorf("SearchFiles: %d paths, truncated %v; want at most %d, truncated", len(sr.Paths), sr.Truncated, tc.max)
			}
			fr, err := n.FindInFiles(t.Context(), &nodev1.FindInFilesRequest{SandboxId: id, Path: "w", Pattern: "needle"})
			if err != nil {
				t.Fatal(err)
			}
			if !fr.Truncated || len(fr.Matches) > tc.max {
				t.Errorf("FindInFiles: %d matches, truncated %v; want at most %d, truncated", len(fr.Matches), fr.Truncated, tc.max)
			}
		})
	}
	sr, err := n.SearchFiles(t.Context(), &nodev1.SearchFilesRequest{SandboxId: id, Path: "w", Pattern: "f*"})
	if err != nil || sr.Truncated || len(sr.Paths) != 20 {
		t.Errorf("SearchFiles with the contract's guard: %v, %v; want 20 paths", sr, err)
	}
}

func TestWipeRewrites(t *testing.T) {
	for _, tc := range []struct {
		name     string
		rewrite  func([]byte) ([]byte, bool)
		in, want string
		ok       bool
	}{
		{"GitSections", dropCredentialSections,
			"[user]\n\tname = U\n[credential]\n\thelper = store\n  [ credential \"https://x\" ]\n\tusername = u\n[credential.https://y]\n\thelper = z\n[credentials]\n\tkept = 1\n[alias]\n\tst = status\n",
			"[user]\n\tname = U\n[credentials]\n\tkept = 1\n[alias]\n\tst = status\n", true},
		{"GitCase", dropCredentialSections, "[CREDENTIAL]\n\thelper = x\n", "", true},
		{"GitNone", dropCredentialSections, "[core]\n\teditor = vi", "[core]\n\teditor = vi", true},
		// An http or https URL with any user info (a token as the user name looks
		// like a user name), or another scheme's URL with a password, carries a
		// login; the other url sections stay.
		{"GitURLs", dropCredentialSections,
			"[url \"https://u:tok@git.example/\"]\n\tinsteadOf = https://git.example/\n" +
				"[url \"git@git.example:\"]\n\tinsteadOf = https://git.example/\n" +
				"[URL \"https://a\\\"b:p@h/\"]\n\tinsteadOf = x\n" +
				"[url.https://u:p@old.example/]\n\tinsteadOf = o\n" +
				"[url \"https://u@git.example/\"]\n\tpushInsteadOf = p\n" +
				"[url \"https://h/a:b@c\"]\n\tinsteadOf = q\n" +
				"[core]\n\teditor = vi\n",
			"[url \"git@git.example:\"]\n\tinsteadOf = https://git.example/\n" +
				"[url \"https://h/a:b@c\"]\n\tinsteadOf = q\n" +
				"[core]\n\teditor = vi\n", true},
		{"Npm", dropNpmAuth,
			"registry=https://r/\n//r/:_authToken=s\n_auth = s\n//r/:_password=s\n//r/:username=u\n_authTokenX=k\nalways-auth=true",
			"registry=https://r/\n//r/:username=u\n_authTokenX=k\nalways-auth=true", true},
		{"Docker", dropDockerAuths, `{"credsStore":"desktop","auths":{"r":{"auth":"s"}}}`, `{"auths":{},"credsStore":"desktop"}`, true},
		{"DockerNoAuths", dropDockerAuths, `{"credsStore":"desktop"}`, `{"credsStore":"desktop"}`, true},
		{"DockerEmptyAuths", dropDockerAuths, `{"auths": {}}`, `{"auths": {}}`, true},
		{"DockerNotObject", dropDockerAuths, `["auths"]`, "", false},
		{"DockerNull", dropDockerAuths, `null`, "", false},
		{"DockerBroken", dropDockerAuths, `{"auths":`, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, ok := tc.rewrite([]byte(tc.in))
			if ok != tc.ok || ok && string(out) != tc.want {
				t.Errorf("rewrite(%q) = %q, %v; want %q, %v", tc.in, out, ok, tc.want, tc.ok)
			}
		})
	}
}

// TestWipeGitLogins: the logins that are no section of their own, and http URLs
// with a token alone.
func TestWipeGitLogins(t *testing.T) {
	const at = "planted-login@"
	for _, tc := range []struct{ name, in, want string }{
		{"URLToken", "[url \"https://" + at + "h/\"]\n\tinsteadOf = a\n[url \"ssh://git@h/\"]\n\tinsteadOf = b\n", "[url \"ssh://git@h/\"]\n\tinsteadOf = b\n"},
		{"ExtraHeader", "[http \"https://h\"]\n\textraHeader = Authorization: Basic x\n\textraheader = X-Trace: 1\n", "[http \"https://h\"]\n\textraheader = X-Trace: 1\n"},
		{"Remote", "[remote \"o\"]\n\turl = https://" + at + "h/r\n\tpushurl = ssh://git:" + at + "h/r\n\tfetch = x\n", "[remote \"o\"]\n\turl = https://h/r\n\tpushurl = ssh://git@h/r\n\tfetch = x\n"},
		{"Submodule", "[submodule \"s\"]\n\turl=https://" + at + "h/s\n", "[submodule \"s\"]\n\turl=https://h/s\n"},
		{"Elsewhere", "[core]\n\turl = https://" + at + "h/\n", "[core]\n\turl = https://" + at + "h/\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if out, ok := dropCredentialSections([]byte(tc.in)); !ok || string(out) != tc.want {
				t.Errorf("rewrite(%q) = %q, %v; want %q", tc.in, out, ok, tc.want)
			}
		})
	}
}

// TestLstatNoFollow: a symlink among the directories on the way is the
// typed *linkOnWayError naming it, even when it points out of the root,
// where a plain os.Root call would fail with its (unexported) escape error;
// a symlink at the path itself is returned, not followed.
func TestLstatNoFollow(t *testing.T) {
	dir, outside := t.TempDir(), t.TempDir()
	for _, p := range []string{filepath.Join(outside, "b"), filepath.Join(dir, "d"), filepath.Join(dir, "home/user/in")} {
		if err := os.MkdirAll(p, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, p := range []string{filepath.Join(outside, "b/c"), filepath.Join(dir, "d/e"), filepath.Join(dir, "home/user/in/f")} {
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for link, target := range map[string]string{"a": outside, "l": "d", "home/user/up": "../../d", "home/user/in/self": "f"} {
		if err := os.Symlink(target, filepath.Join(dir, link)); err != nil {
			t.Fatal(err)
		}
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if _, err := root.Lstat("a/b/c"); err == nil {
		t.Fatal("os.Root followed a symlink out of the root")
	}
	for _, tc := range []struct {
		rel     string
		from    int
		link    string // the *linkOnWayError's Link, if one
		symlink bool   // the entry itself is a symlink
		err     error  // errors.Is, otherwise
	}{
		{rel: "a/b/c", link: "a"},
		{rel: "a/b", link: "a"},
		{rel: "a", symlink: true},
		{rel: "l", symlink: true},
		{rel: "l/e", link: "l"},
		{rel: "d/e"},
		{rel: "d/x/y", err: fs.ErrNotExist},
		{rel: "d/e/f", err: syscall.ENOTDIR},
		{rel: "home/user/up/e", from: guestTrusted("home/user/up/e"), link: "home/user/up"},
		{rel: "home/user/in/self", from: guestTrusted("home/user/in/self"), symlink: true},
		{rel: "home/user/in/f", from: guestTrusted("home/user/in/f")},
	} {
		t.Run(tc.rel, func(t *testing.T) {
			fi, err := lstatNoFollow(root, tc.rel, tc.from)
			link, onWay := errors.AsType[*linkOnWayError](err)
			switch {
			case tc.link != "":
				if !onWay || link.Link != tc.link {
					t.Errorf("lstatNoFollow(%q) = %v, want a symlink on the way at %q", tc.rel, err, tc.link)
				}
			case tc.err != nil:
				if !errors.Is(err, tc.err) {
					t.Errorf("lstatNoFollow(%q) = %v, want %v", tc.rel, err, tc.err)
				}
			case err != nil:
				t.Errorf("lstatNoFollow(%q) = %v", tc.rel, err)
			case (fi.Mode()&fs.ModeSymlink != 0) != tc.symlink:
				t.Errorf("lstatNoFollow(%q) mode %v, want symlink %v", tc.rel, fi.Mode(), tc.symlink)
			}
			if got, want := isLink(fi, err), tc.link != "" || tc.symlink; got != want {
				t.Errorf("isLink(lstatNoFollow(%q)) = %v, want %v", tc.rel, got, want)
			}
		})
	}
	for rel, want := range map[string]int{"home/user": 1, "home/user/x": 1, "tmp": 0, "tmp/x": 0, "home/username": 0} {
		if got := guestTrusted(rel); got != want {
			t.Errorf("guestTrusted(%q) = %d, want %d", rel, got, want)
		}
	}
}

// TestDropClaudeLogin: the saved key and the account go, the rest stays, and a
// file that is not one JSON object goes whole.
func TestDropClaudeLogin(t *testing.T) {
	for _, tc := range []struct {
		name, in, want string
		ok             bool
	}{
		{"both", `{"b":2,"primaryApiKey":"k","oauthAccount":{"x":1},"a":[1]}`, `{"a":[1],"b":2}`, true},
		{"neither", `{ "b": {"primaryApiKey": 1} }`, `{ "b": {"primaryApiKey": 1} }`, true},
		{"nothing else", `{"primaryApiKey":"k"}`, `{}`, true},
		{"an array", `["k"]`, "", false},
		{"null", `null`, "", false},
		{"cut off", `{"primaryApiKey":"k"`, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := dropClaudeLogin([]byte(tc.in))
			if ok != tc.ok || string(got) != tc.want {
				t.Errorf("dropClaudeLogin = %q, %v; want %q, %v", got, ok, tc.want, tc.ok)
			}
		})
	}
}

// TestPhase7TablesFresh: the exported tables are functions that return a
// new value on each call, so a caller that changes one changes nothing
// else.
func TestPhase7TablesFresh(t *testing.T) {
	sys := SystemFiles()
	sys[0] = "/changed"
	if SystemFiles()[0] == "/changed" {
		t.Error("SystemFiles shares its slice between calls")
	}
	img := FakeImageFiles()
	img[0].Path = "changed"
	if FakeImageFiles()[0].Path == "changed" {
		t.Error("FakeImageFiles shares its slice between calls")
	}
}

func TestCutChars(t *testing.T) {
	for _, tc := range []struct {
		in   string
		n    int
		want string
	}{
		{"abc", 2, "ab"},
		{"abc", 3, "abc"},
		{"ééé", 2, "éé"},
		{"a\xffb", 3, "a\uFFFDb"},
		{"", 5, ""},
	} {
		if got := cutChars([]byte(tc.in), tc.n); got != tc.want {
			t.Errorf("cutChars(%q, %d) = %q, want %q", tc.in, tc.n, got, tc.want)
		}
	}
}
