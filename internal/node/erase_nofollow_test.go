package node

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/memkey"
	"github.com/nathabonfim59/bamboo-raft/internal/memsnap"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
)

// eraseSwapWalk runs the erase's walk over dir and calls swap once, after the
// walk has looked at the top-level entry and before it opens it.
func eraseSwapWalk(t *testing.T, dir, id, entry string, swap func(path string)) (map[string]int, error) {
	t.Helper()
	top, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer top.Close()
	var st unix.Stat_t
	if err := unix.Fstat(int(top.Fd()), &st); err != nil {
		t.Fatal(err)
	}
	left := map[string]int{}
	w := newLooker(t.Context(), id, "jailer/jails", uint64(st.Dev), left)
	swapped := false
	w.opening = func(rel string) {
		if rel == entry && !swapped {
			swapped = true
			swap(filepath.Join(dir, entry))
		}
	}
	err = w.dir(top, ".")
	if !swapped {
		t.Fatalf("the walk never opened %s: %v", entry, err)
	}
	return left, err
}

// TestEraseLookSwappedEntry: what is put in an entry's place between the
// walk's look and its open is never followed. The links are relative, stay
// inside the walked directory and name something the walk skips (chunks/) that
// holds a trace of the id, so following one would show in the counts.
func TestEraseLookSwappedEntry(t *testing.T) {
	id := ids.Sandbox()
	must := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	small := func(t *testing.T, p string) {
		t.Helper()
		must(t, os.WriteFile(p, []byte("x"), 0o600))
	}
	linkTo := func(target string) func(*testing.T, string) {
		return func(t *testing.T, p string) {
			t.Helper()
			must(t, os.RemoveAll(p))
			must(t, os.Symlink(target, p))
		}
	}
	memory := "snapshot" + storage.MemoryFileExt
	for _, tt := range []struct {
		name, entry string
		plant, swap func(t *testing.T, p string)
		fails       bool
		other       int // traces counted as "other"
	}{
		{
			name:  "directory for a link",
			entry: "walked",
			plant: func(t *testing.T, p string) { must(t, os.Mkdir(p, 0o700)) },
			swap:  linkTo("chunks"),
			fails: true,
		},
		{name: "file for a link", entry: "note", plant: small, swap: linkTo("chunks/trace"), fails: true},
		{
			name:  "memory snapshot for a link",
			entry: memory,
			plant: func(t *testing.T, p string) {
				// Too large to be read whole: only its header is.
				small(t, p)
				must(t, os.Truncate(p, 2*eraseLookSmall))
			},
			swap:  linkTo("chunks/" + memory),
			fails: true,
		},
		{
			name:  "file for a FIFO",
			entry: "note",
			plant: small,
			fails: true,
			swap: func(t *testing.T, p string) {
				must(t, os.Remove(p))
				must(t, syscall.Mkfifo(p, 0o600))
			},
		},
		{
			// The state files are rewritten this way while a look runs.
			name:  "file replaced by rename",
			entry: "note",
			plant: small,
			other: 1,
			swap: func(t *testing.T, p string) {
				must(t, os.WriteFile(p+".new", []byte(id), 0o600))
				must(t, os.Rename(p+".new", p))
			},
		},
		{
			name:  "file removed",
			entry: "note",
			plant: small,
			swap:  func(t *testing.T, p string) { must(t, os.Remove(p)) },
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			chunks := filepath.Join(dir, "chunks")
			must(t, os.Mkdir(chunks, 0o700))
			must(t, os.WriteFile(filepath.Join(chunks, "trace"), []byte(id), 0o600))
			f, err := os.Create(filepath.Join(chunks, memory))
			must(t, err)
			defer f.Close()
			w, err := memsnap.NewWriter(f, make([]byte, memkey.KeySize), memsnap.Header{Format: memsnap.FormatVersion,
				SandboxID: id, MemoryID: "mem_x", VCPUs: 1, MemoryMiB: 64}, 1)
			must(t, err)
			_, err = w.Write([]byte("ram"))
			must(t, err)
			must(t, w.Close())
			tt.plant(t, filepath.Join(dir, tt.entry))

			left, err := eraseSwapWalk(t, dir, id, tt.entry, func(p string) { tt.swap(t, p) })
			if (err != nil) != tt.fails {
				t.Fatalf("the walk after the swap = %v, %v; want failure %t", left, err, tt.fails)
			}
			if left["other"] != tt.other || left["memory snapshot"] != 0 {
				t.Fatalf("the walk after the swap counted %v; want %d other", left, tt.other)
			}
		})
	}
}

// TestEraseLookerHasNoHook: the walk's swap hook is nil outside tests.
func TestEraseLookerHasNoHook(t *testing.T) {
	if newLooker(t.Context(), ids.Sandbox(), "jails", 0, map[string]int{}).opening != nil {
		t.Fatal("a new walk has a hook")
	}
}
