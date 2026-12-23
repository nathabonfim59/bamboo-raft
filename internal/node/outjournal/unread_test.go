package outjournal

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// unreadCode is what ReadCommand answers for a command's stdout at offset 0.
func unreadCode(t testing.TB, s *Store, sandbox, command string) codes.Code {
	t.Helper()
	_, err := s.ReadCommand(t.Context(), &nodev1.ReadCommandOutputRequest{
		SandboxId: sandbox, CommandId: command, Stream: nodev1.OutputStream_OUTPUT_STREAM_STDOUT})
	return status.Code(err)
}

// unreadWrite makes finished journals with output and closes the store.
func unreadWrite(t testing.TB, opts Options, journals map[string][]string) map[string][]byte {
	t.Helper()
	s := mustOpen(t, opts)
	wrote := map[string][]byte{}
	seed := uint64(1)
	for sandbox, commands := range journals {
		for _, c := range commands {
			j := mustCreate(t, s, Spec{Sandbox: sandbox, Command: c})
			b := pattern(seed, 20<<10)
			seed++
			j.Append(Stdout, b)
			j.Finish(exited)
			wrote[sandbox+"/"+c] = b
		}
	}
	mustClose(t, s)
	return wrote
}

func unreadOptions(t testing.TB) Options {
	opts := testOptions(t.TempDir())
	opts.MaxBytes, opts.MaxSandboxBytes = 1<<20, 256<<10
	return opts
}

// unreadBytes checks that a journal of the store has all that was written.
func unreadBytes(t testing.TB, s *Store, sandbox, command string, wrote []byte) {
	t.Helper()
	spans := readAll(t, s, sandbox, command, Stdout, 0, 1<<20)
	if n := checkSpans(t, spans, wrote); n != len(wrote) {
		t.Errorf("%s/%s: %d of %d bytes", sandbox, command, n, len(wrote))
	}
}

// TestUnreadJournalTrouble: a journal that Open could not read answers
// UNAVAILABLE, not NOT_FOUND, and the next Open has all of it.
func TestUnreadJournalTrouble(t *testing.T) {
	for _, op := range []string{"open", "read"} {
		for _, name := range []string{metaName, stateName, "00000001.seg"} {
			t.Run(op+"/"+name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					opts := unreadOptions(t)
					wrote := unreadWrite(t, opts, map[string][]string{sbA: {"c1"}})
					fsys := newFaultFS(t, opts.Dir)
					failed := false
					fsys.setFault(func(o, n string) (int, error) {
						if o == op && filepath.Base(n) == name && !failed {
							failed = true
							return 0, errInjected
						}
						return 0, nil
					})
					s, err := open(opts, fsys)
					if err != nil {
						t.Fatal(err)
					}
					if !failed {
						t.Fatal("the fault did not fire")
					}
					if got := unreadCode(t, s, sbA, "c1"); got != codes.Unavailable {
						t.Errorf("unread journal: %v, want Unavailable", got)
					}
					if got := unreadCode(t, s, sbA, "never"); got != codes.NotFound {
						t.Errorf("an id that never was: %v, want NotFound", got)
					}
					mustClose(t, s)
					s = mustOpen(t, opts)
					defer mustClose(t, s)
					unreadBytes(t, s, sbA, "c1", wrote[sbA+"/c1"])
					if got := unreadCode(t, s, sbA, "c1"); got != codes.OK {
						t.Errorf("after the next Open: %v", got)
					}
				})
			})
		}
	}
}

// listFailing fails the listing of the named directories.
func listFailing(names ...string) func(string) error {
	return func(n string) error {
		for _, want := range names {
			if n == want {
				return errInjected
			}
		}
		return nil
	}
}

// TestUnlistedSandbox: a sandbox whose directory can't be listed answers
// UNAVAILABLE for every command id the store has no journal for.
func TestUnlistedSandbox(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := unreadOptions(t)
		wrote := unreadWrite(t, opts, map[string][]string{sbA: {"c1", "c2"}, sbB: {"c1"}})
		fsys := newFaultFS(t, opts.Dir)
		fsys.setListFault(listFailing(sbA))
		s, err := open(opts, fsys)
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range []string{"c1", "c2", "never"} {
			if got := unreadCode(t, s, sbA, c); got != codes.Unavailable {
				t.Errorf("%s: %v, want Unavailable", c, got)
			}
		}
		if got := unreadCode(t, s, sbB, "c1"); got != codes.OK {
			t.Errorf("another sandbox: %v", got)
		}
		// A command made since is served; the others stay unread.
		j := mustCreate(t, s, Spec{Sandbox: sbA, Command: "new"})
		j.Start(time.Now())
		j.Append(Stdout, []byte("fresh"))
		if got := unreadCode(t, s, sbA, "new"); got != codes.OK {
			t.Errorf("a command made since: %v", got)
		}
		if got := unreadCode(t, s, sbA, "c1"); got != codes.Unavailable {
			t.Errorf("c1 after a Create beside it: %v", got)
		}
		j.Finish(exited)
		mustClose(t, s)
		s = mustOpen(t, opts)
		defer mustClose(t, s)
		unreadBytes(t, s, sbA, "c1", wrote[sbA+"/c1"])
		unreadBytes(t, s, sbA, "c2", wrote[sbA+"/c2"])
		unreadBytes(t, s, sbA, "new", []byte("fresh"))
	})
}

// TestUnreadErase: for a sandbox that could not be listed, Erase ends the answer only when it removed the files.
func TestUnreadErase(t *testing.T) {
	tests := []struct {
		name  string
		erase func(f *faultFS) // sets the faults of the disk before Erase
		files bool             // Erase returns 0 and no error
	}{
		{"removed", func(f *faultFS) { f.setListFault(nil) }, true},
		{"listing fails", func(*faultFS) {}, false},
		{"files stay", func(f *faultFS) {
			f.setListFault(nil)
			f.setFault(func(op, _ string) (int, error) {
				if op == "removeAll" || op == "remove" {
					return 0, errInjected
				}
				return 0, nil
			})
		}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				opts := unreadOptions(t)
				unreadWrite(t, opts, map[string][]string{sbA: {"c1", "c2"}})
				fsys := newFaultFS(t, opts.Dir)
				fsys.setListFault(listFailing(sbA))
				s, err := open(opts, fsys)
				if err != nil {
					t.Fatal(err)
				}
				defer mustClose(t, s)
				s.mu.Lock()
				unlisted := s.sandboxes[sbA] != nil && s.sandboxes[sbA].unlisted
				s.mu.Unlock()
				if !unlisted {
					t.Fatal("the sandbox is not remembered as unlisted")
				}
				tt.erase(fsys)
				remaining, err := s.Erase(t.Context(), sbA)
				if ok := remaining == 0 && err == nil; ok != tt.files {
					t.Fatalf("Erase = %d, %v", remaining, err)
				}
				want, held := codes.Unavailable, true
				if tt.files {
					want, held = codes.NotFound, false
				}
				for _, c := range []string{"c1", "c2", "never"} {
					if got := unreadCode(t, s, sbA, c); got != want {
						t.Errorf("%s after Erase: %v, want %v", c, got, want)
					}
				}
				s.mu.Lock()
				entry := s.sandboxes[sbA] != nil
				s.mu.Unlock()
				if entry != held {
					t.Errorf("the store holds an entry of the sandbox: %v, want %v", entry, held)
				}
			})
		})
	}
}

// TestUnreadJournalErase: the same for one journal that was left, and a second
// that is read.
func TestUnreadJournalErase(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := unreadOptions(t)
		unreadWrite(t, opts, map[string][]string{sbA: {"c1"}})
		fsys := newFaultFS(t, opts.Dir)
		fsys.setFault(func(op, n string) (int, error) {
			if op == "open" && filepath.Base(n) == metaName {
				return 0, errInjected
			}
			return 0, nil
		})
		s, err := open(opts, fsys)
		if err != nil {
			t.Fatal(err)
		}
		defer mustClose(t, s)
		if got := unreadCode(t, s, sbA, "c1"); got != codes.Unavailable {
			t.Fatalf("before Erase: %v", got)
		}
		fsys.setFault(nil)
		if n, err := s.Erase(t.Context(), sbA); n != 0 || err != nil {
			t.Fatalf("Erase = %d, %v", n, err)
		}
		if got := unreadCode(t, s, sbA, "c1"); got != codes.NotFound {
			t.Errorf("after Erase: %v, want NotFound", got)
		}
		s.mu.Lock()
		entry := s.sandboxes[sbA] != nil
		s.mu.Unlock()
		if entry {
			t.Error("the store holds an entry of the erased sandbox")
		}
	})
}

// TestUnreadUnmeasured: the sandbox's space can't be measured either, so it
// counts nothing; it is remembered all the same.
func TestUnreadUnmeasured(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := unreadOptions(t)
		wrote := unreadWrite(t, opts, map[string][]string{sbA: {"c1"}})
		fsys := newFaultFS(t, opts.Dir)
		// The journal's directory can be neither read nor measured.
		fsys.setListFault(listFailing(sbA + "/c1"))
		s, err := open(opts, fsys)
		if err != nil {
			t.Fatal(err)
		}
		if got := unreadCode(t, s, sbA, "c1"); got != codes.Unavailable {
			t.Errorf("unmeasured: %v, want Unavailable", got)
		}
		s.mu.Lock()
		entry := s.sandboxes[sbA] != nil
		s.mu.Unlock()
		if !entry {
			t.Error("the sandbox was forgotten")
		}
		if _, err := s.Create(Spec{Sandbox: sbA, Command: "c1"}); !errors.Is(err, ErrExists) {
			t.Errorf("Create = %v, want ErrExists", err)
		}
		mustClose(t, s)
		s = mustOpen(t, opts)
		defer mustClose(t, s)
		unreadBytes(t, s, sbA, "c1", wrote[sbA+"/c1"])
	})
}

// TestNotUnread: what is gone for good stays NOT_FOUND.
func TestNotUnread(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := unreadOptions(t)
		unreadWrite(t, opts, map[string][]string{sbA: {"damaged"}})
		meta := filepath.Join(opts.Dir, sbA, "damaged", metaName)
		if err := os.WriteFile(meta, []byte("not json"), 0o600); err != nil {
			t.Fatal(err)
		}
		for _, d := range []string{"never", ".drop-dropped.1"} {
			if err := os.MkdirAll(filepath.Join(opts.Dir, sbA, d), 0o700); err != nil {
				t.Fatal(err)
			}
		}
		s := mustOpen(t, opts)
		defer mustClose(t, s)
		for _, c := range []string{"damaged", "never", "dropped"} {
			if got := unreadCode(t, s, sbA, c); got != codes.NotFound {
				t.Errorf("%s: %v, want NotFound", c, got)
			}
		}
		if _, err := os.Stat(filepath.Join(opts.Dir, sbA, ".drop-dropped.1")); err == nil {
			t.Error("the dropped journal is still there")
		}
	})
}
