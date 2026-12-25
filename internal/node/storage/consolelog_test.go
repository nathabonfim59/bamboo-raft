package storage

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
)

// TestOpenConsoleLog: both files are opened for appending; only create makes
// the log itself, since a jailed VM's log is a recorded inode.
func TestOpenConsoleLog(t *testing.T) {
	s, id := phase2TestVM(t, nil)
	cur, old := filepath.Join(s.VMDir(id), ConsoleLogName), filepath.Join(s.VMDir(id), ConsoleLogName+ConsoleOldSuffix)

	if _, _, err := s.OpenConsoleLog(id, ConsoleLogName, false); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("a missing log without create = %v, want ErrNotExist", err)
	}
	if _, err := s.ConsoleLogSize(id, ConsoleLogName); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the size of a missing log = %v, want ErrNotExist", err)
	}
	for _, p := range []string{cur, old} {
		if _, err := os.Lstat(p); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("%s was made without create: %v", p, err)
		}
	}
	for range 2 { // the second finds both, and appends
		c, o, err := s.OpenConsoleLog(id, ConsoleLogName, true)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range []*os.File{c, o} {
			if _, err := f.WriteString("ab"); err != nil {
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, p := range []string{cur, old} {
		raw, err := os.ReadFile(p)
		info, serr := os.Stat(p)
		if err != nil || serr != nil || string(raw) != "abab" || info.Mode().Perm() != 0o600 {
			t.Fatalf("%s = %q, %v, %v", p, raw, info, errors.Join(err, serr))
		}
	}
	if n, err := s.ConsoleLogSize(id, ConsoleLogName); n != 4 || err != nil {
		t.Fatalf("ConsoleLogSize = %d, %v, want 4", n, err)
	}
}

// TestOpenConsoleLogExistingKeepsAppending: an existing log and older half
// are reopened as they are, for appending, reading and truncating, which is
// what the console's rotation does to them.
func TestOpenConsoleLogExistingKeepsAppending(t *testing.T) {
	for _, create := range []bool{false, true} {
		s, id := phase2TestVM(t, nil)
		paths := []string{
			filepath.Join(s.VMDir(id), ConsoleLogName),
			filepath.Join(s.VMDir(id), ConsoleLogName+ConsoleOldSuffix),
		}
		for _, p := range paths {
			if err := os.WriteFile(p, []byte("0123456789"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		cur, old, err := s.OpenConsoleLog(id, ConsoleLogName, create)
		if err != nil {
			t.Fatalf("create %t: %v", create, err)
		}
		for i, f := range []*os.File{cur, old} {
			// A write after a seek still lands at the end.
			if _, err := f.Seek(0, io.SeekStart); err != nil {
				t.Fatal(err)
			}
			if _, err := f.WriteString("ab"); err != nil {
				t.Fatal(err)
			}
			got := make([]byte, 12)
			if _, err := f.ReadAt(got, 0); err != nil || string(got) != "0123456789ab" {
				t.Fatalf("create %t: %s = %q, %v; want the old bytes and the new ones", create, paths[i], got, err)
			}
			if err := f.Truncate(0); err != nil {
				t.Fatal(err)
			}
			if _, err := f.WriteString("c"); err != nil {
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
			if raw, err := os.ReadFile(paths[i]); err != nil || string(raw) != "c" {
				t.Fatalf("create %t: %s after a truncate = %q, %v; want %q", create, paths[i], raw, err, "c")
			}
		}
	}
}

// TestOpenConsoleLogRefusals: no link is followed and no other file opened.
// The planted links are relative and stay inside the data directory: os.Root
// refuses an absolute one whatever the open does.
func TestOpenConsoleLogRefusals(t *testing.T) {
	const old = SerialLogName + ConsoleOldSuffix
	for _, tt := range []struct {
		name, log string
		id        string
		plant     string // the name that is a link
		target    string // what the link says, next to it
	}{
		{name: "invalid id", id: "../escape", log: ConsoleLogName},
		{name: "another file", log: "disk.qcow2"},
		{name: "link", log: SerialLogName, plant: SerialLogName, target: "target"},
		{name: "link as the older half", log: SerialLogName, plant: old, target: "target"},
		{name: "dangling link", log: SerialLogName, plant: SerialLogName, target: "nowhere"},
		{name: "dangling link as the older half", log: SerialLogName, plant: old, target: "nowhere"},
	} {
		for _, create := range []bool{false, true} {
			s, id := phase2TestVM(t, nil)
			dir := s.VMDir(id)
			if err := os.WriteFile(filepath.Join(dir, "target"), []byte("kept"), 0o600); err != nil {
				t.Fatal(err)
			}
			if tt.plant != "" {
				// The log itself exists when the older half is the link, so
				// that half is reached without create too.
				if tt.plant != tt.log {
					if err := os.WriteFile(filepath.Join(dir, tt.log), nil, 0o600); err != nil {
						t.Fatal(err)
					}
				}
				if err := os.Symlink(tt.target, filepath.Join(dir, tt.plant)); err != nil {
					t.Fatal(err)
				}
			}
			if tt.id != "" {
				id = tt.id
			}
			if _, _, err := s.OpenConsoleLog(id, tt.log, create); err == nil {
				t.Errorf("%s (create %t): opened", tt.name, create)
			}
			if raw, err := os.ReadFile(filepath.Join(dir, "target")); err != nil || string(raw) != "kept" {
				t.Errorf("%s (create %t): the target = %q, %v", tt.name, create, raw, err)
			}
			if _, err := os.Lstat(filepath.Join(dir, "nowhere")); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("%s (create %t): a file was created through the link: %v", tt.name, create, err)
			}
		}
	}
}
