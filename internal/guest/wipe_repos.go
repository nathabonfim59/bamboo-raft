package guest

import (
	"context"
	"os"

	"golang.org/x/sys/unix"
)

// wipeRepositories rewrites the git configuration of every repository that is a
// direct child of the home directory: that in <dir>/.git, and that of <dir>
// itself when it is a git directory (the .git of a repository made of the home
// directory, or a bare repository).
//
// The repositories of an environment are all among them, because
// environments.ValidRepositoryDirectory allows a clone's directory one path
// element only. The guest does not know which ones they are, so none is left
// out: no bound applies but the caller's time, and any failure is one of the
// wipe.
//
// A symlink that is a direct child is neither followed nor removed. It is not
// on the way to a listed path and may be any link of the user's.
func wipeRepositories(ctx context.Context, home *os.File) error {
	names, err := wipeNames(home)
	if err != nil {
		return err
	}
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := wipeRepository(ctx, home, name); err != nil {
			return wrapPath(name, err)
		}
	}
	return nil
}

func wipeRepository(ctx context.Context, home *os.File, name string) error {
	dir, err := wipeOpenDir(home, name)
	if noEntry(err) {
		return nil // no directory
	}
	if err != nil {
		return err
	}
	defer dir.Close()
	isGit, err := wipeIsGitDir(dir)
	if err != nil {
		return err
	}
	if isGit {
		return wipeGitDir(ctx, dir)
	}
	// A .git that is a file belongs to a worktree or a submodule: the
	// configuration is in the repository it points to.
	git, err := wipeEnter(dir, ".git")
	if err != nil || git == nil {
		return wrapPath(".git", err)
	}
	defer git.Close()
	return wrapPath(".git", wipeGitDir(ctx, git))
}

// wipeIsGitDir reports whether dir looks like a git directory, by what git
// itself looks for: HEAD, objects and refs.
func wipeIsGitDir(dir *os.File) (bool, error) {
	head, err := wipeKind(dir, "HEAD")
	if err != nil || head == 0 || head == unix.S_IFDIR {
		return false, err
	}
	for _, name := range []string{"objects", "refs"} {
		// Either can be a symlink, which git follows.
		if kind, err := wipeKind(dir, name); err != nil || kind != unix.S_IFDIR && kind != unix.S_IFLNK {
			return false, err
		}
	}
	return true, nil
}

// wipeGitDir rewrites the configuration of the git directory dir, of its
// worktrees and of its submodules.
func wipeGitDir(ctx context.Context, dir *os.File) error {
	if err := wipeGitFiles(ctx, dir); err != nil {
		return err
	}
	if err := wipeBelow(ctx, dir, "worktrees", wipeGitFiles); err != nil {
		return err
	}
	return wipeBelow(ctx, dir, "modules", wipeModule)
}

// wipeGitFiles rewrites the configuration files that lie in dir itself.
func wipeGitFiles(_ context.Context, dir *os.File) error {
	for _, name := range []string{"config", "config.worktree"} {
		if err := wipeFile(dir, name, wipeGitConfig); err != nil {
			return wrapPath(name, err)
		}
	}
	return nil
}

// wipeModule rewrites the configuration of the submodule whose git directory is
// dir. A submodule's name can have several path elements, so a dir that is no
// git directory can hold more of them.
func wipeModule(ctx context.Context, dir *os.File) error {
	isGit, err := wipeIsGitDir(dir)
	if err != nil {
		return err
	}
	if isGit {
		return wipeGitDir(ctx, dir)
	}
	if err := wipeGitFiles(ctx, dir); err != nil {
		return err
	}
	return wipeEach(ctx, dir, wipeModule)
}

// wipeBelow runs do for every directory in the directory name of dir.
func wipeBelow(ctx context.Context, dir *os.File, name string, do func(context.Context, *os.File) error) error {
	sub, err := wipeEnter(dir, name)
	if err != nil || sub == nil {
		return wrapPath(name, err)
	}
	defer sub.Close()
	return wrapPath(name, wipeEach(ctx, sub, do))
}

// wipeEach runs do for every directory in dir. A symlink there is removed, as
// everywhere on the way to a listed path.
func wipeEach(ctx context.Context, dir *os.File, do func(context.Context, *os.File) error) error {
	names, err := wipeNames(dir)
	if err != nil {
		return err
	}
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return err
		}
		sub, err := wipeEnter(dir, name)
		if err != nil {
			return wrapPath(name, err)
		}
		if sub == nil {
			continue
		}
		err = do(ctx, sub)
		sub.Close()
		if err != nil {
			return wrapPath(name, err)
		}
	}
	return nil
}
