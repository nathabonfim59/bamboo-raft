package guest_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/crypto/ssh"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
)

func sshKeysFingerprint(t *testing.T, line string) string {
	t.Helper()
	key, _, _, _, err := ssh.ParseAuthorizedKey([]byte(line))
	if err != nil {
		t.Fatal(err)
	}
	return ssh.FingerprintSHA256(key)
}

// sshKeysRemove removes keys and requires how many lines went.
func sshKeysRemove(t *testing.T, h *harness, want uint32, fingerprints ...string) {
	t.Helper()
	res, err := h.c.RemoveSSHKeys(t.Context(), &guestv1.RemoveSSHKeysRequest{Fingerprints: fingerprints})
	if err != nil {
		t.Fatalf("RemoveSSHKeys: %v", err)
	}
	if res.GetRemovedLines() != want {
		t.Errorf("RemoveSSHKeys removed %d lines, want %d", res.GetRemovedLines(), want)
	}
}

// TestRemoveSSHKeysLines: every line of a key goes, whatever its options,
// comment and spacing; every other line keeps its bytes, one the parser can't
// read included. The new file has mode 0600.
func TestRemoveSSHKeysLines(t *testing.T) {
	sshTestModes(t, func(t *testing.T, forceHelper bool) {
		h, _ := sshTestHarness(t, forceHelper)
		gone, other, stays := sshTestKey(t, "gone"), sshTestKey(t, ""), sshTestKey(t, "stays with a comment")
		sk := "sk-unknown@example.com AAAAFnNr" // no key the parser knows
		content := "# a comment\r\n\n" + gone + "\n  " + stays + "\n" +
			`no-pty,from="203.0.113.1" ` + sshTestRecomment(t, gone, "again") + "\r\n" +
			"\t" + sshTestBare(t, gone) + "\n" + sk + "\n" + other + "\n#" + gone + "\nrestrict " + stays
		sshTestSeed(t, h, content, 0o700, 0o644)
		sshKeysRemove(t, h, 4, sshKeysFingerprint(t, gone), sshKeysFingerprint(t, other), sshKeysFingerprint(t, gone))
		want := "# a comment\r\n\n  " + stays + "\n" + sk + "\n#" + gone + "\nrestrict " + stays
		if got := sshTestContent(t, sshTestFileName(h)); got != want {
			t.Errorf("authorized_keys:\n%q\nwant\n%q", got, want)
		}
		if mode := sshTestFileMode(t, sshTestFileName(h)); mode != 0o600 {
			t.Errorf("mode %o, want 600", mode)
		}
		sshKeysRemove(t, h, 2, sshKeysFingerprint(t, stays), sshKeysFingerprint(t, sshTestKey(t, "")))
	})
}

// TestRemoveSSHKeysUnchanged: when no line goes, the file is not written: it
// stays the same inode with its mode.
func TestRemoveSSHKeysUnchanged(t *testing.T) {
	sshTestModes(t, func(t *testing.T, forceHelper bool) {
		h, _ := sshTestHarness(t, forceHelper)
		key := sshTestKey(t, "stays")
		sshTestSeed(t, h, key+"\n", 0o700, 0o640)
		before, err := os.Stat(sshTestFileName(h))
		if err != nil {
			t.Fatal(err)
		}
		sshKeysRemove(t, h, 0, sshKeysFingerprint(t, sshTestKey(t, "")))
		sshKeysRemove(t, h, 0)
		after, err := os.Stat(sshTestFileName(h))
		if err != nil {
			t.Fatal(err)
		}
		if !os.SameFile(before, after) || after.Mode() != before.Mode() || sshTestContent(t, sshTestFileName(h)) != key+"\n" {
			t.Error("the file was written although no line went")
		}
	})
}

// TestRemoveSSHKeysNoFile: without .ssh, without the file, and with something
// that sshd reads no key from in either place, nothing changes.
func TestRemoveSSHKeysNoFile(t *testing.T) {
	sshTestModes(t, func(t *testing.T, forceHelper bool) {
		for name, prepare := range map[string]func(home string) error{
			"no .ssh":           func(string) error { return nil },
			"no file":           func(home string) error { return os.Mkdir(filepath.Join(home, ".ssh"), 0o700) },
			".ssh is a file":    func(home string) error { return os.WriteFile(filepath.Join(home, ".ssh"), []byte("x"), 0o600) },
			"file is directory": func(home string) error { return os.MkdirAll(filepath.Join(home, ".ssh/authorized_keys"), 0o700) },
		} {
			t.Run(name, func(t *testing.T) {
				h, _ := sshTestHarness(t, forceHelper)
				if err := prepare(h.home); err != nil {
					t.Fatal(err)
				}
				sshKeysRemove(t, h, 0, sshKeysFingerprint(t, sshTestKey(t, "")))
				if name == "no .ssh" {
					if _, err := os.Lstat(filepath.Join(h.home, ".ssh")); !os.IsNotExist(err) {
						t.Errorf(".ssh was made: %v", err)
					}
				}
			})
		}
	})
}

// TestRemoveSSHKeysSymlink: a symlinked .ssh or authorized_keys, inside the home
// directory or out of it, is INVALID_ARGUMENT, and neither the link nor its
// target changes.
func TestRemoveSSHKeysSymlink(t *testing.T) {
	sshTestModes(t, func(t *testing.T, forceHelper bool) {
		key := sshTestKey(t, "stays")
		for _, tt := range []struct {
			name, link, target string // under the home directory
			file               string
		}{
			{"file, relative", ".ssh/authorized_keys", "../keys", "keys"},
			{"directory, relative", ".ssh", "real", "real/authorized_keys"},
			{"directory, outside", ".ssh", "../outside", "../outside/authorized_keys"},
		} {
			t.Run(tt.name, func(t *testing.T) {
				h, _ := sshTestHarness(t, forceHelper)
				file, link := filepath.Join(h.home, tt.file), filepath.Join(h.home, tt.link)
				for _, d := range []string{filepath.Dir(file), filepath.Dir(link)} {
					if err := os.MkdirAll(d, 0o700); err != nil {
						t.Fatal(err)
					}
				}
				if err := os.WriteFile(file, []byte(key+"\n"), 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(tt.target, link); err != nil {
					t.Fatal(err)
				}
				_, err := h.c.RemoveSSHKeys(t.Context(), &guestv1.RemoveSSHKeysRequest{Fingerprints: []string{sshKeysFingerprint(t, key)}})
				if status.Code(err) != codes.InvalidArgument {
					t.Errorf("RemoveSSHKeys through a symlink: %v, want INVALID_ARGUMENT", err)
				}
				if got := sshTestContent(t, file); got != key+"\n" {
					t.Errorf("the target changed: %q", got)
				}
				if got, err := os.Readlink(link); err != nil || got != tt.target {
					t.Errorf("the link changed: %q, %v", got, err)
				}
			})
		}
	})
}

// TestRemoveSSHKeysRequest: one bad fingerprint refuses the whole call before
// anything changes.
func TestRemoveSSHKeysRequest(t *testing.T) {
	h, _ := sshTestHarness(t, false)
	key := sshTestKey(t, "stays")
	good := sshKeysFingerprint(t, key)
	sshTestSeed(t, h, key+"\n", 0o700, 0o600)
	many := func(n int) []string {
		out := make([]string, n)
		for i := range out {
			out[i] = sshKeysFingerprint(t, sshTestKey(t, ""))
		}
		return out
	}
	for name, bad := range map[string]string{
		"empty": "", "no prefix": good[7:], "another prefix": "MD5:" + good[7:], "lower case": "sha256:" + good[7:],
		"short": good[:len(good)-1], "long": good + "A", "padded": good + "=", "URL alphabet": "SHA256:" + strings.Repeat("_", 43),
		"line feed": good[:len(good)-1] + "\n",
	} {
		_, err := h.c.RemoveSSHKeys(t.Context(), &guestv1.RemoveSSHKeysRequest{Fingerprints: []string{good, bad}})
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: %v, want INVALID_ARGUMENT", name, err)
		}
	}
	if _, err := h.c.RemoveSSHKeys(t.Context(), &guestv1.RemoveSSHKeysRequest{Fingerprints: append(many(1024), good)}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("1025 fingerprints: %v, want INVALID_ARGUMENT", err)
	}
	if got := sshTestContent(t, sshTestFileName(h)); got != key+"\n" {
		t.Errorf("a refused call changed the file: %q", got)
	}
	sshKeysRemove(t, h, 1, append(many(1023), good)...)
	if got := sshTestContent(t, sshTestFileName(h)); got != "" {
		t.Errorf("left after the last key: %q", got)
	}
}

// TestRemoveSSHKeysAndAdd: a removed key can be added again.
func TestRemoveSSHKeysAndAdd(t *testing.T) {
	h, hostKey := sshTestHarness(t, true)
	sshTestWriteHostKey(t, hostKey, sshTestKey(t, "host")+"\n")
	key := sshTestKey(t, "k")
	for range 2 {
		sshTestAdd(t, h, key)
		sshKeysRemove(t, h, 1, sshKeysFingerprint(t, key))
	}
	sshKeysRemove(t, h, 0, sshKeysFingerprint(t, key))
}
