package session

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

// sessionRevision writes a revision directory by hand.
func sessionRevision(t *testing.T, dir, name, manifest, env string) {
	t.Helper()
	if err := os.Mkdir(filepath.Join(dir, name), 0o755); err != nil {
		t.Fatal(err)
	}
	for file, data := range map[string]string{ManifestFile: manifest, EnvFile: env} {
		if err := os.WriteFile(filepath.Join(dir, name, file), []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func sessionSwitch(t *testing.T, dir, target string) {
	t.Helper()
	if err := os.Symlink(target, filepath.Join(dir, "next")); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(dir, "next"), filepath.Join(dir, CurrentLink)); err != nil {
		t.Fatal(err)
	}
}

func TestLoad(t *testing.T) {
	const good = `{"revision":3,"vars":[{"name":"A","size":3},{"name":"B","size":0}]}`
	for _, tt := range []struct {
		name, target, manifest, env string
		want                        []string // nil: broken
	}{
		{"complete", "rev", good, "A=x\ny\x00B=\x00", []string{"A=x\ny", "B="}},
		{"value with =", "rev", good, "A=a=b\x00B=\x00", []string{"A=a=b", "B="}},
		{"withdrawn", BrokenTarget, good, "", nil},
		{"missing directory", "gone", good, "", nil},
		{"outside the store", "../rev", good, "A=xyz\x00B=\x00", nil},
		{"no manifest", "rev", "", "A=xyz\x00B=\x00", nil},
		{"malformed manifest", "rev", "{", "A=xyz\x00B=\x00", nil},
		{"no revision", "rev", `{}`, "", nil},
		{"variable missing", "rev", good, "A=xyz\x00", nil},
		{"value cut", "rev", good, "A=xy\x00B=\x00", nil},
		{"file cut", "rev", good, "A=xyz\x00B=", nil},
		{"one more", "rev", good, "A=xyz\x00B=\x00C=\x00", nil},
		{"other name", "rev", good, "A=xyz\x00C=\x00", nil},
		{"bad name", "rev", `{"revision":3,"vars":[{"name":"1","size":0}]}`, "1=\x00", nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			sessionRevision(t, dir, "rev", tt.manifest, tt.env)
			sessionSwitch(t, dir, tt.target)
			set, err := Load(dir)
			if tt.want == nil {
				if !errors.Is(err, ErrBroken) || set != nil {
					t.Errorf("%v, %v; want ErrBroken", set, err)
				}
				if strings.Contains(err.Error(), "xy") {
					t.Errorf("the error quotes a value: %v", err)
				}
			} else if err != nil || !slices.Equal(set.Env, tt.want) {
				t.Errorf("%v, %v", set, err)
			}
		})
	}
	for _, dir := range []string{t.TempDir(), filepath.Join(t.TempDir(), "missing")} {
		if set, err := Load(dir); set != nil || err != nil {
			t.Errorf("no set: %v, %v", set, err)
		}
	}
}

// TestLoadFollowsSwitch holds a reader in the middle of a revision, with a
// FIFO for its manifest, while the store moves on.
func TestLoadFollowsSwitch(t *testing.T) {
	const manifest = `{"revision":%d,"vars":[{"name":"A","size":1}]}`
	for _, tt := range []struct {
		name, target, old string
		want              string // "": broken
	}{
		{"old set was pruned", "rev-b", "", "A=b"},
		{"old set still complete", "rev-b", fmt.Sprintf(manifest, 1), "A=b"},
		{"old set withdrawn", BrokenTarget, fmt.Sprintf(manifest, 1), ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			sessionRevision(t, dir, "rev-a", "", "A=a\x00")
			sessionRevision(t, dir, "rev-b", fmt.Sprintf(manifest, 2), "A=b\x00")
			fifo := filepath.Join(dir, "rev-a", ManifestFile)
			if err := errors.Join(os.Remove(fifo), syscall.Mkfifo(fifo, 0o600)); err != nil {
				t.Fatal(err)
			}
			sessionSwitch(t, dir, "rev-a")
			type result struct {
				set *Set
				err error
			}
			done := make(chan result, 1)
			go func() {
				set, err := Load(dir)
				done <- result{set, err}
			}()
			w, err := os.OpenFile(fifo, os.O_WRONLY, 0) // returns once Load reads
			if err != nil {
				t.Fatal(err)
			}
			sessionSwitch(t, dir, tt.target)
			w.WriteString(tt.old)
			w.Close()
			select {
			case r := <-done:
				if tt.want == "" {
					if !errors.Is(r.err, ErrBroken) {
						t.Errorf("%v, %v; want ErrBroken", r.set, r.err)
					}
				} else if r.err != nil || !slices.Equal(r.set.Env, []string{tt.want}) {
					t.Errorf("%v, %v; want %s", r.set, r.err, tt.want)
				}
			case <-time.After(20 * time.Second):
				t.Fatal("Load did not return")
			}
		})
	}
}

func TestEnvironment(t *testing.T) {
	outer := []string{"HOME=/home/user", "LANG=C", "TERM=xterm", "SSH_TTY=/dev/pts/1", "SHLVL=1", "_=/x", "PWD=/home/user", "OLDPWD=/", "SSH_ORIGINAL_COMMAND=secret"}
	got := environment(outer, []string{"A=1", "HOME=/x", "LANG=set", "PWD=set", "SSH_TTY=x", "TERM=dumb"})
	want := []string{"HOME=/home/user", "TERM=xterm", "SSH_TTY=/dev/pts/1", "A=1", "LANG=set", "PWD=set"}
	if !slices.Equal(got, want) {
		t.Errorf("got %q\nwant %q", got, want)
	}
}

func TestIsSCP(t *testing.T) {
	for command, want := range map[string]bool{
		"scp -t /x": true, "scp -r -p -d -t -- x": true, "scp -v -f 'a b' c": true,
		"scp": false, "scp a b": false, "scp -r a -t": false, "scp -- -t": false, "scpx -t": false, "echo scp -t": false, "": false,
	} {
		if isSCP(command) != want {
			t.Errorf("%q: %v", command, !want)
		}
	}
}

func TestLookupAccount(t *testing.T) {
	passwd := filepath.Join(t.TempDir(), "passwd")
	if err := os.WriteFile(passwd, []byte("root:x:0:0::/root:/bin/bash\nuser:x:1000:1000:,,,:/home/user:/usr/bin/zsh\nnosh:x:1001:1001::/h:\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for uid, want := range map[int]account{1000: {"/home/user", "/usr/bin/zsh"}, 1001: {"/h", "/bin/sh"}, 5: {os.Getenv("HOME"), "/bin/sh"}} {
		if got := lookupAccount(passwd, uid); got != want {
			t.Errorf("uid %d: %+v", uid, got)
		}
	}
}
