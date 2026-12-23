package outjournal

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// Set TMPDIR to a directory on a real disk for these: a tmpfs syncs for free.

// BenchmarkCommand is what capture adds to a short command, the syncs that
// follow in the background aside.
func BenchmarkCommand(b *testing.B) {
	opts := testOptions(b.TempDir())
	opts.MaxBytes = 4 << 30 // the syncer deletes more slowly than this creates
	s := mustOpen(b, opts)
	defer mustClose(b, s)
	out := pattern(1, 1000)
	for b.Loop() {
		j := mustCreate(b, s, Spec{})
		j.Start(time.Now())
		j.Append(Stdout, out)
		j.Finish(exited)
		j.Ack(1000, 0, true)
	}
}

// BenchmarkCreate is Create alone.
func BenchmarkCreate(b *testing.B) {
	opts := testOptions(b.TempDir())
	opts.MaxBytes = 4 << 30 // the syncer deletes more slowly than this creates
	s := mustOpen(b, opts)
	defer mustClose(b, s)
	for b.Loop() {
		j := mustCreate(b, s, Spec{})
		b.StopTimer()
		j.Abandon()
		b.StartTimer()
	}
}

func BenchmarkAppend(b *testing.B) {
	for _, size := range []int{1, 100, 4 << 10, 32 << 10, 256 << 10} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			opts := testOptions(b.TempDir())
			opts.MaxBytes, opts.MaxSandboxBytes = 4<<30, 4<<30
			s := mustOpen(b, opts)
			defer mustClose(b, s)
			j := mustCreate(b, s, Spec{})
			p := pattern(1, size)
			b.SetBytes(int64(size))
			for b.Loop() {
				j.Append(Stdout, p)
				if j.End(Stdout) > 1<<30 {
					b.StopTimer()
					j.Discard()
					j = mustCreate(b, s, Spec{})
					b.StartTimer()
				}
			}
		})
	}
}

// BenchmarkOpen opens a store that a restarted node may find, with the page
// cache empty (cold) and full.
func BenchmarkOpen(b *testing.B) {
	for _, bc := range []struct {
		name string
		fill func(b *testing.B, s *Store)
	}{
		{"1GiB", func(b *testing.B, s *Store) {
			j := mustCreate(b, s, Spec{})
			p := pattern(1, 32<<10)
			for range 1 << 30 / len(p) {
				j.Append(Stdout, p)
			}
			j.Finish(exited)
		}},
		{"10000journals", func(b *testing.B, s *Store) {
			for i := range 10000 {
				j := mustCreate(b, s, Spec{Sandbox: fmt.Sprintf("bx_aaaaaaa%c", "23456789ab"[i%10]), Command: fmt.Sprint("c", i)})
				j.Append(Stdout, []byte("a short line of output\n"))
				j.Finish(exited)
			}
		}},
	} {
		dir := b.TempDir()
		opts := testOptions(dir)
		opts.MaxBytes, opts.MaxSandboxBytes = 4<<30, 2<<30
		s := mustOpen(b, opts)
		bc.fill(b, s)
		mustClose(b, s)
		for _, cold := range []bool{true, false} {
			b.Run(fmt.Sprintf("%s/cold=%v", bc.name, cold), func(b *testing.B) {
				for b.Loop() {
					b.StopTimer()
					if cold {
						dropCache(b, dir)
					}
					b.StartTimer()
					s := mustOpen(b, opts)
					b.StopTimer()
					mustClose(b, s)
					b.StartTimer()
				}
			})
		}
	}
}

// dropCache takes the files' content out of the page cache. Directories and
// inodes stay cached.
func dropCache(b *testing.B, dir string) {
	b.Helper()
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
		if err := f.Sync(); err != nil {
			return err
		}
		return unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_DONTNEED)
	})
	if err != nil {
		b.Fatal(err)
	}
}
