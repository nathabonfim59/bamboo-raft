package storage

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
)

// noFollowTree is a directory with a regular file, a directory, and relative
// links to both.
func noFollowTree(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "file"), []byte("content"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "dir"), 0o700); err != nil {
		t.Fatal(err)
	}
	for name, target := range map[string]string{
		"filelink": "file", "dirlink": "dir",
		"absolute": filepath.Join(dir, "file"),
	} {
		if err := os.Symlink(target, filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// TestRootOpenFileFollowsFinalLink pins why openChecked and OpenEntry exist:
// os.Root.OpenFile follows a final symlink that is relative and stays inside
// the root, whether or not the caller passes O_NOFOLLOW. Only an absolute (or
// escaping) target and an exclusive create are refused.
func TestRootOpenFileFollowsFinalLink(t *testing.T) {
	root, err := os.OpenRoot(noFollowTree(t))
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	t.Run("relative file link is followed", func(t *testing.T) {
		f, err := root.OpenFile("filelink", os.O_RDONLY|syscall.O_NOFOLLOW, 0)
		if err != nil {
			t.Fatalf("OpenFile = %v; os.Root no longer follows, the premise changed", err)
		}
		defer f.Close()
		if raw, err := io.ReadAll(f); err != nil || string(raw) != "content" {
			t.Fatalf("read = %q, %v", raw, err)
		}
	})
	t.Run("relative directory link is followed", func(t *testing.T) {
		f, err := root.OpenFile("dirlink", os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
		if err != nil {
			t.Fatalf("OpenFile = %v; os.Root no longer follows, the premise changed", err)
		}
		f.Close()
	})
	t.Run("absolute link is refused", func(t *testing.T) {
		if f, err := root.OpenFile("absolute", os.O_RDONLY, 0); err == nil {
			f.Close()
			t.Fatal("OpenFile followed an absolute link")
		}
	})
	t.Run("exclusive create refuses a link", func(t *testing.T) {
		f, err := root.OpenFile("filelink", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err == nil {
			f.Close()
		}
		if !errors.Is(err, fs.ErrExist) {
			t.Fatalf("OpenFile = %v, want ErrExist", err)
		}
	})
}

// TestOpenEntry: a link is refused whatever it names (the links here are
// relative and in-root, which os.Root would follow), a regular file or a
// directory opens, and nothing is created, truncated or reached by a path.
func TestOpenEntry(t *testing.T) {
	dir, err := os.Open(noFollowTree(t))
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	for _, tt := range []struct {
		name string
		flag int
		want error // nil: opens
	}{
		{"file", os.O_RDONLY, nil},
		{"dir", os.O_RDONLY | syscall.O_DIRECTORY, nil},
		{"filelink", os.O_RDONLY, syscall.ELOOP},
		{"dirlink", os.O_RDONLY, syscall.ELOOP},
		{"dirlink", os.O_RDONLY | syscall.O_DIRECTORY, syscall.ENOTDIR},
		{"missing", os.O_RDONLY, fs.ErrNotExist},
	} {
		f, err := OpenEntry(dir, tt.name, tt.flag)
		if err == nil {
			f.Close()
		}
		if !errors.Is(err, tt.want) {
			t.Errorf("OpenEntry(%q, %#x) = %v, want %v", tt.name, tt.flag, err, tt.want)
		}
	}
	for _, tt := range []struct {
		name string
		flag int
	}{
		{"file", os.O_WRONLY | os.O_TRUNC},
		{"new", os.O_WRONLY | os.O_CREATE},
		{"dir/x", os.O_RDONLY},
		{"..", os.O_RDONLY},
		{"", os.O_RDONLY},
	} {
		if f, err := OpenEntry(dir, tt.name, tt.flag); err == nil {
			f.Close()
			t.Errorf("OpenEntry(%q, %#x) opened", tt.name, tt.flag)
		}
	}
}

// TestOpenRewritten: no symlink is followed at any level, so a linked parent
// directory is refused like a linked file.
func TestOpenRewritten(t *testing.T) {
	dir := noFollowTree(t)
	if err := os.WriteFile(filepath.Join(dir, "dir", "state"), []byte("state"), 0o600); err != nil {
		t.Fatal(err)
	}
	// deep/linked -> ../dir: a parent link below the first level.
	if err := os.Mkdir(filepath.Join(dir, "deep"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("../dir", filepath.Join(dir, "deep", "linked")); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	for _, tt := range []struct {
		rel  string
		want error // nil: opens
	}{
		{"dir/state", nil},
		{"file", nil},
		{"filelink", syscall.ELOOP},
		{"dirlink/state", syscall.ENOTDIR},
		{"deep/linked/state", syscall.ENOTDIR},
		{"dir/missing", fs.ErrNotExist},
		{"missing/state", fs.ErrNotExist},
	} {
		f, err := openRewritten(root, tt.rel)
		if err == nil {
			f.Close()
		}
		if !errors.Is(err, tt.want) {
			t.Errorf("openRewritten(%q) = %v, want %v", tt.rel, err, tt.want)
		}
	}
}

// TestOpenRewrittenDuringRename: a file replaced by rename while it is being
// opened, as the state files are, opens as the old or the new one every time.
func TestOpenRewrittenDuringRename(t *testing.T) {
	dir := noFollowTree(t)
	name := filepath.Join(dir, "dir", "state")
	replace := func() error {
		if err := os.WriteFile(name+".tmp", []byte("state"), 0o600); err != nil {
			return err
		}
		return os.Rename(name+".tmp", name)
	}
	if err := replace(); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	var done atomic.Bool
	var replaced atomic.Int64
	var wg sync.WaitGroup
	wg.Go(func() {
		for !done.Load() {
			if err := replace(); err != nil {
				t.Error(err)
				return
			}
			replaced.Add(1)
		}
	})
	defer wg.Wait()
	defer done.Store(true)
	// Until both sides ran often enough to have overlapped.
	for i := 0; i < 500 || replaced.Load() < 50; i++ {
		f, err := openRewritten(root, "dir/state")
		if err != nil {
			t.Fatalf("open %d, after %d renames: %v", i, replaced.Load(), err)
		}
		raw, err := io.ReadAll(f)
		f.Close()
		if err != nil || string(raw) != "state" {
			t.Fatalf("open %d read %q, %v", i, raw, err)
		}
		if t.Failed() {
			return
		}
	}
}

// TestPinLaunchRefusesLinkedImageArtifacts: an image's base, kernel or initrd
// replaced by a link after the image was verified is not followed, even to the
// same bytes inside the image directory.
func TestPinLaunchRefusesLinkedImageArtifacts(t *testing.T) {
	for _, name := range []string{"root.qcow2", "kernel", "initrd"} {
		t.Run(name, func(t *testing.T) {
			s, img := storageJailFixture(t, nil, nil)
			p := filepath.Join(img.Dir, name)
			if err := os.Rename(p, p+".moved"); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(name+".moved", p); err != nil {
				t.Fatal(err)
			}
			pins, err := s.PinLaunch(t.Context(), storageJailID, img)
			if err == nil {
				pins.Close()
				t.Fatalf("PinLaunch followed a linked %s", name)
			}
			if _, err := os.Lstat(filepath.Join(s.VMDir(storageJailID), ControlDirName)); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("a refused PinLaunch made the jailed layout: %v", err)
			}
		})
	}
}
