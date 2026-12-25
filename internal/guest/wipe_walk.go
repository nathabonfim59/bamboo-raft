package guest

import (
	"context"
	"errors"
	"io"
	"os"
	"path"
	"time"

	"golang.org/x/sys/unix"
)

// wipeBounds end the look for repositories below the direct children of the
// home directory, whichever comes first.
type wipeBounds struct {
	entries int           // directory entries read
	depth   int           // path elements below the home directory
	time    time.Duration // for the whole walk
}

// wipeWalkBounds are the bounds of every wipe. The time is a small part of what
// a caller gives one ApplyEnvironment.
var wipeWalkBounds = wipeBounds{entries: 100_000, depth: 16, time: 5 * time.Second}

// wipeWalkBatch is how many entries of a directory are read at once.
const wipeWalkBatch = 1024

// errWipeEntries ends a walk that found one more entry than it may read.
var errWipeEntries = errors.New("too many directory entries")

// wipeWalk looks for repositories that wipeRepositories does not reach.
type wipeWalk struct {
	home   *os.File
	bounds wipeBounds
	queue  []*wipeDir

	entries    int      // read so far
	unreadable int      // directories that could not be looked into
	hit        []string // the bounds that left something out
}

// wipeDir is a directory below the home directory, whose own parent is nil. It
// has no path of its own: many deep ones would take much memory.
type wipeDir struct {
	parent *wipeDir
	name   string
	depth  int
}

func (d *wipeDir) path() string {
	if d.parent == nil {
		return "."
	}
	return path.Join(d.parent.path(), d.name)
}

// wipeDeeper rewrites the git configuration of the repositories deeper than the
// direct children of home, as far as the bounds allow, nearest directories
// first. It follows no symlink and enters no other mount on the way to one.
//
// A configuration it finds and can't rewrite is an error. A bound that is hit
// and a directory that can't be read are not; the result has them.
func wipeDeeper(ctx context.Context, home *os.File, bounds wipeBounds) (*wipeWalk, error) {
	w := &wipeWalk{home: home, bounds: bounds, queue: []*wipeDir{{}}}
	bounded, cancel := context.WithTimeout(ctx, bounds.time)
	defer cancel()
	err := w.run(bounded)
	switch {
	case errors.Is(err, errWipeEntries):
		w.hit = append(w.hit, "entries")
		err = nil
	case ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded):
		w.hit = append(w.hit, "time")
		err = nil
	}
	return w, err
}

func (w *wipeWalk) run(ctx context.Context) error {
	for len(w.queue) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		next := w.queue[0]
		w.queue = w.queue[1:]
		if err := w.dir(ctx, next); err != nil {
			return err
		}
	}
	return nil
}

// dir reads the directory d. Every directory in it is looked at at once, so that
// a bound hit later does not leave out one that was already found, and queued.
func (w *wipeWalk) dir(ctx context.Context, d *wipeDir) error {
	dir, err := wipeWalkOpen(w.home, d.path())
	if err != nil && d.parent == nil {
		return err
	}
	if err != nil {
		w.missed(err)
		return nil
	}
	defer dir.Close()
	for {
		// The type comes with the name on every file system a home directory
		// is on.
		entries, readErr := dir.ReadDir(wipeWalkBatch)
		for _, e := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			if w.entries == w.bounds.entries {
				return errWipeEntries
			}
			w.entries++
			if !e.IsDir() || e.Name() == ".git" {
				continue // a .git was looked at with the directory it is in
			}
			if d.depth == w.bounds.depth {
				if len(w.hit) == 0 {
					w.hit = append(w.hit, "depth")
				}
				continue
			}
			child := &wipeDir{parent: d, name: e.Name(), depth: d.depth + 1}
			below, err := w.child(ctx, dir, child)
			if err != nil {
				return wrapPath(child.path(), err)
			}
			if below {
				w.queue = append(w.queue, child)
			}
		}
		if errors.Is(readErr, io.EOF) {
			return nil
		}
		if readErr != nil {
			w.unreadable++
			return nil
		}
	}
}

// child rewrites the configuration of the repository in the directory c of
// parent, if there is one. below says whether to look further down: in the work
// tree of a repository, but not in a git directory.
func (w *wipeWalk) child(ctx context.Context, parent *os.File, c *wipeDir) (below bool, err error) {
	dir, err := wipeWalkOpen(parent, c.name)
	if err != nil {
		w.missed(err)
		return false, nil
	}
	defer dir.Close()
	isGit, err := wipeIsGitDir(dir)
	if err != nil {
		w.unreadable++
		return false, nil
	}
	if c.depth == 1 {
		return !isGit, nil // wipeRepositories did it
	}
	if isGit {
		return false, wipeGitDir(ctx, dir)
	}
	git, err := wipeWalkOpen(dir, ".git")
	if errors.Is(err, unix.ELOOP) {
		// A symlink on the way to a listed path goes itself.
		if git, err = wipeEnter(dir, ".git"); err != nil {
			return false, wrapPath(".git", err)
		}
	}
	if err != nil {
		w.missed(err)
		return true, nil
	}
	if git == nil {
		return true, nil
	}
	defer git.Close()
	return true, wrapPath(".git", wipeGitDir(ctx, git))
}

// missed counts a directory that can't be opened, unless there is none, it is a
// symlink or it is on another mount.
func (w *wipeWalk) missed(err error) {
	if !noEntry(err) && !errors.Is(err, unix.EXDEV) {
		w.unreadable++
	}
}

// wipeWalkOpen opens the directory at the relative path p under dir. A symlink
// anywhere in p is ELOOP, another mount EXDEV.
func wipeWalkOpen(dir *os.File, p string) (*os.File, error) {
	fd, err := unix.Openat2(int(dir.Fd()), p, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV,
	})
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), "searched directory"), nil
}
