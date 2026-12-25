package guest

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// wipeTestDeep is the path of a directory n levels below the home directory.
func wipeTestDeep(n int) string { return strings.TrimSuffix(strings.Repeat("deepdir/", n), "/") }

// TestWipeDeeperRepositories: repositories below the direct children, in the
// work tree of another one too, and bare ones. No symlink is followed; one that
// is a .git goes itself.
func TestWipeDeeperRepositories(t *testing.T) {
	vm := newEnvironVM(t)
	vm.put("src/bare.git/HEAD", "ref: refs/heads/main\n", 0o644)
	vm.put("src/bare.git/objects/x", "", 0o644)
	vm.put("src/bare.git/refs/x", "", 0o644)
	wiped := []string{
		"src/a/.git/config", "src/a/.git/modules/m/config", "src/bare.git/config",
		"app/.git/config", "app/vendor/lib/.git/config", wipeTestDeep(16) + "/.git/config",
	}
	kept := []string{"src/a/config", "src/a/.git/hooks/config", "../outside/r/.git/config", "../gitdir/config"}
	for _, p := range slices.Concat(wiped, kept) {
		vm.put(p, wipeTestGitConfig, 0o644)
	}
	vm.sh("ln -s ../../outside src/link; mkdir src/b; ln -s ../../../gitdir src/b/.git")
	vm.mustWipe(1)
	for _, p := range wiped {
		vm.want(p, wipeTestGitConfigClean, 0o644)
	}
	for _, p := range kept {
		vm.want(p, wipeTestGitConfig, 0o644)
	}
	vm.gone("src/b/.git")
	if got := vm.sh("readlink src/link"); got != "../../outside\n" {
		t.Errorf("the user's link: %q", got)
	}
	if strings.Contains(vm.log.String(), "not every deeper directory") {
		t.Errorf("a whole walk is logged as cut short:\n%s", vm.log.String())
	}
}

// TestWipeDeeperDepth: a repository below the last level stays, the wipe
// succeeds, and one line of the log says so without a path.
func TestWipeDeeperDepth(t *testing.T) {
	vm := newEnvironVM(t)
	last, below := wipeTestDeep(16)+"/.git/config", wipeTestDeep(17)+"/.git/config"
	vm.put(last, wipeTestGitConfig, 0o644)
	vm.put(below, wipeTestGitConfig, 0o644)
	vm.mustWipe(1)
	vm.want(last, wipeTestGitConfigClean, 0o644)
	vm.want(below, wipeTestGitConfig, 0o644)
	log := vm.log.String()
	if strings.Count(log, "not every deeper directory") != 1 || !strings.Contains(log, "bounds=[depth]") {
		t.Errorf("the log does not name the bound once:\n%s", log)
	}
	if strings.Contains(log, "deepdir") {
		t.Errorf("the log has a path:\n%s", log)
	}
}

// TestWipeDeeperBounds: a walk that is cut short did the nearest directories
// first and names its bound; one that just fits names none.
func TestWipeDeeperBounds(t *testing.T) {
	const near, far = "x/near/.git/config", "y/1/2/far/.git/config"
	wide := wipeBounds{entries: 8, depth: 16, time: time.Minute} // the tree has 8 entries
	for _, tt := range []struct {
		name      string
		change    func(*wipeBounds)
		hit       []string
		near, far string
	}{
		{"fits", func(*wipeBounds) {}, nil, wipeTestGitConfigClean, wipeTestGitConfigClean},
		{"entries", func(b *wipeBounds) { b.entries = 4 }, []string{"entries"}, wipeTestGitConfigClean, wipeTestGitConfig},
		{"depth", func(b *wipeBounds) { b.depth = 3 }, []string{"depth"}, wipeTestGitConfigClean, wipeTestGitConfig},
		{"time", func(b *wipeBounds) { b.time = 0 }, []string{"time"}, wipeTestGitConfig, wipeTestGitConfig},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// No agent runs here: it would add its own .bbraft/processes, and
			// the bounds are counted in entries.
			vm := &environVM{t: t, home: t.TempDir()}
			vm.put(near, wipeTestGitConfig, 0o644)
			vm.put(far, wipeTestGitConfig, 0o644)
			home, err := os.Open(vm.home)
			if err != nil {
				t.Fatal(err)
			}
			defer home.Close()
			bounds := wide
			tt.change(&bounds)
			walk, err := wipeDeeper(t.Context(), home, bounds)
			if err != nil || !slices.Equal(walk.hit, tt.hit) || walk.entries > bounds.entries {
				t.Errorf("wipeDeeper: %v, bounds hit %q after %d entries; want %q", err, walk.hit, walk.entries, tt.hit)
			}
			vm.want(near, tt.near, 0o644)
			vm.want(far, tt.far, 0o644)
		})
	}
}

// TestWipeDeeperCancelled: a caller that is gone is no bound.
func TestWipeDeeperCancelled(t *testing.T) {
	home, err := os.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer home.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if walk, err := wipeDeeper(ctx, home, wipeWalkBounds); !errors.Is(err, context.Canceled) || walk.hit != nil {
		t.Errorf("wipeDeeper: %v, bounds hit %q; want the caller's cancellation", err, walk.hit)
	}
}

// TestWipeWalkBounds: the bounds in production are the ones the documentation
// gives.
func TestWipeWalkBounds(t *testing.T) {
	if want := (wipeBounds{entries: 100_000, depth: 16, time: 5 * time.Second}); wipeWalkBounds != want {
		t.Errorf("wipeWalkBounds = %+v, want %+v", wipeWalkBounds, want)
	}
}

// TestWipeDeeperUnreadable: a deeper directory that can't be read is counted in
// the log and fails nothing.
func TestWipeDeeperUnreadable(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read any directory")
	}
	vm := newEnvironVM(t)
	vm.put("src/a/.git/config", wipeTestGitConfig, 0o644)
	locked := filepath.Join(vm.home, "src/locked")
	if err := os.Mkdir(locked, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(locked, 0o700) })
	vm.mustWipe(1)
	vm.want("src/a/.git/config", wipeTestGitConfigClean, 0o644)
	if log := vm.log.String(); !strings.Contains(log, "unreadable=1") || strings.Contains(log, "locked") {
		t.Errorf("the log does not count one directory without its path:\n%s", log)
	}
}

// TestRootWipeDeeperMount: another mount below the home directory is not
// entered.
func TestRootWipeDeeperMount(t *testing.T) {
	vm := newEnvironRootVM(t)
	mount := filepath.Join(vm.home, "src/mnt")
	if err := os.MkdirAll(mount, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mount("tmpfs", mount, "tmpfs", 0, "size=1m"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := unix.Unmount(mount, unix.MNT_DETACH); err != nil {
			t.Error(err)
		}
	})
	vm.put("src/mnt/r/.git/config", wipeTestGitConfig, 0o644)
	vm.put("src/r/.git/config", wipeTestGitConfig, 0o644)
	vm.mustWipe(1)
	vm.want("src/mnt/r/.git/config", wipeTestGitConfig, 0o644)
	vm.want("src/r/.git/config", wipeTestGitConfigClean, 0o644)
}
