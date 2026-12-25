package guest

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc/status"
)

// The wipe of ApplyEnvironment (wipe_creator_logins, node.proto) removes what
// the creator of a sandbox left of their own logins, before others get in.
//
// Unlike the rest of an apply it works as root, because the files may belong to
// anyone, and therefore with descriptors only: every directory is opened under
// its parent's descriptor with O_NOFOLLOW, and every change names one entry of
// such a directory. So no symlink is followed at any step, whatever the user's
// processes put there meanwhile. One at a listed path, or on the way to one, is
// removed itself, and nothing below it is looked at.
//
// Anything on the list that can't be removed or rewritten fails the wipe, and
// with it the apply. Errors name paths, never contents.

const (
	// maxWipeFile is the largest file the wipe rewrites. A larger one fails
	// it. Most configuration files are tiny, but a .claude.json grows with use.
	maxWipeFile = 16 << 20
	// wipeTempPrefix starts the name of a rewritten file until it is renamed.
	wipeTempPrefix = ".bbraft-wipe-"
)

// wipeRemoved are the files and directories under the home directory that go
// whole.
var wipeRemoved = [][]string{
	{".git-credentials"},
	{".config", "git", "credentials"},
	{".config", "gh", "hosts.yml"},
	{".netrc"},
	{".aws", "credentials"},
	{".config", "gcloud", "credentials.db"},
	{".config", "gcloud", "access_tokens.db"},
	{".config", "gcloud", "application_default_credentials.json"},
	{".config", "gcloud", "legacy_credentials"},

	{".codex", "auth.json"},
	{".codex", ".credentials.json"},
	{".codex", "secrets"},
	{".claude", ".credentials.json"},
	{".claude", "backups"}, // copies of .claude.json, which wipeClaudeConfig rewrites
	{".config", "anthropic", "credentials"},
	{".gemini", "oauth_creds.json"},
	{".gemini", "gemini-credentials.json"},
	{".gemini", "mcp-oauth-tokens.json"},
	{".gemini", "mcp-oauth-tokens-v2.json"},
	{".gemini", "a2a-oauth-tokens.json"},
	{".gemini", "google_accounts.json"},
	{".local", "share", "opencode", "auth.json"},
	{".local", "share", "opencode", "mcp-auth.json"},
	// opencode keeps its logins as rows of a database, next to its sessions. A
	// deleted row stays readable in the file, so the database goes whole.
	{".local", "share", "opencode", "opencode.db"},
	{".local", "share", "opencode", "opencode.db-wal"},
	{".local", "share", "opencode", "opencode.db-shm"},
	{".local", "share", "opencode", "opencode-next.db"},
	{".local", "share", "opencode", "opencode-next.db-wal"},
	{".local", "share", "opencode", "opencode-next.db-shm"},
	{".azure", "msal_token_cache.json"},
	{".azure", "msal_token_cache.bin"},
	{".azure", "service_principal_entries.json"},
	{".azure", "service_principal_entries.bin"},
	{".azure", "accessTokens.json"},
	{".azure", "azureProfile.json"},
	{".pi", "agent", "auth.json"},
	{".prime", "agent", "auth.json"},
}

// wipeRewritten are the files under the home directory that lose only the
// logins in them.
var wipeRewritten = []struct {
	path    []string
	rewrite wipeRewrite
}{
	{[]string{".gitconfig"}, wipeGitConfig},
	{[]string{".config", "git", "config"}, wipeGitConfig},
	{[]string{".npmrc"}, wipeNpmrc},
	{[]string{".docker", "config.json"}, wipeDockerConfig},
	{[]string{".claude.json"}, wipeClaudeConfig},
}

// wipeRewrite returns a file's contents without its logins, or ok false for a
// file that has to go whole.
type wipeRewrite func(data []byte) (out []byte, ok bool)

// errWipeRace says that an entry was another one at every look.
var errWipeRace = errors.New("another process keeps changing it")

// wipeLogins runs the wipe.
func (s *Service) wipeLogins(ctx context.Context) error {
	err := s.wipeHome(ctx)
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	if err != nil {
		return fmt.Errorf("wipe the creator's logins: %w", err)
	}
	return nil
}

func (s *Service) wipeHome(ctx context.Context) error {
	home, err := s.homeRoot.Open(".")
	if err != nil {
		return err
	}
	defer home.Close()
	for _, p := range wipeRemoved {
		if err := wipeAt(ctx, home, p, wipeRemove); err != nil {
			return err
		}
	}
	for _, f := range wipeRewritten {
		err := wipeAt(ctx, home, f.path, func(_ context.Context, dir *os.File, name string) error {
			return wipeFile(dir, name, f.rewrite)
		})
		if err != nil {
			return err
		}
	}
	if err := wipeRepositories(ctx, home); err != nil {
		return err
	}
	walk, err := wipeDeeper(ctx, home, wipeWalkBounds)
	if err != nil {
		return err
	}
	if len(walk.hit) > 0 || walk.unreadable > 0 {
		s.log.Warn("wipe: not every deeper directory was searched for repositories",
			"bounds", walk.hit, "entries", walk.entries, "unreadable", walk.unreadable)
	}
	return nil
}

// wipeAt runs do for the entry at path under dir, unless nothing leads there.
func wipeAt(ctx context.Context, dir *os.File, path []string, do func(ctx context.Context, dir *os.File, name string) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	name := path[0]
	if len(path) == 1 {
		return wrapPath(name, do(ctx, dir, name))
	}
	sub, err := wipeEnter(dir, name)
	if err != nil || sub == nil {
		return wrapPath(name, err)
	}
	defer sub.Close()
	return wrapPath(name, wipeAt(ctx, sub, path[1:], do))
}

// wipeOpenDir opens the directory name in dir. It never follows a symlink.
func wipeOpenDir(dir *os.File, name string) (*os.File, error) {
	fd, err := unix.Openat(int(dir.Fd()), name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), "wiped directory"), nil
}

// wipeEnter opens the directory name in dir on the way to a listed path. It
// returns nil when there is none; a symlink there is removed.
func wipeEnter(dir *os.File, name string) (*os.File, error) {
	for range maxEnvRaces {
		sub, err := wipeOpenDir(dir, name)
		if err == nil {
			return sub, nil
		}
		if !noEntry(err) {
			return nil, err
		}
		kind, err := wipeKind(dir, name)
		switch {
		case err != nil:
			return nil, err
		case kind == unix.S_IFDIR:
			continue // it came only now
		case kind != unix.S_IFLNK:
			return nil, nil
		}
		err = unix.Unlinkat(int(dir.Fd()), name, 0) // never a directory
		if !errors.Is(err, unix.EISDIR) {
			return nil, ignoreNoEntry(err)
		}
	}
	return nil, errWipeRace
}

// wipeKind returns the type bits of the entry name itself, 0 without one.
func wipeKind(dir *os.File, name string) (uint32, error) {
	var st unix.Stat_t
	if err := unix.Fstatat(int(dir.Fd()), name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return 0, ignoreNoEntry(err)
	}
	return st.Mode & unix.S_IFMT, nil
}

// ignoreNoEntry drops the error of an entry that is not there.
func ignoreNoEntry(err error) error {
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	return err
}

// wipeRemove removes name from dir, with all below it if it is a directory.
func wipeRemove(ctx context.Context, dir *os.File, name string) error {
	for range maxEnvRaces {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := unix.Unlinkat(int(dir.Fd()), name, 0)
		if !errors.Is(err, unix.EISDIR) {
			return ignoreNoEntry(err)
		}
		sub, err := wipeOpenDir(dir, name)
		if noEntry(err) {
			continue // no directory any more
		}
		if err != nil {
			return err
		}
		err = wipeRemoveAll(ctx, sub)
		sub.Close()
		if err != nil {
			return err
		}
		err = unix.Unlinkat(int(dir.Fd()), name, unix.AT_REMOVEDIR)
		if !errors.Is(err, unix.ENOTEMPTY) && !errors.Is(err, unix.ENOTDIR) {
			return ignoreNoEntry(err)
		}
	}
	return errWipeRace
}

// wipeRemoveAll removes every entry of dir.
func wipeRemoveAll(ctx context.Context, dir *os.File) error {
	names, err := wipeNames(dir)
	if err != nil {
		return err
	}
	for _, name := range names {
		if err := wipeRemove(ctx, dir, name); err != nil {
			return wrapPath(name, err)
		}
	}
	return nil
}

// wipeNames lists the entries of dir in byte order.
func wipeNames(dir *os.File) ([]string, error) {
	names, err := dir.Readdirnames(-1)
	if err != nil {
		return nil, err
	}
	slices.Sort(names)
	return names, nil
}

// wipeFile rewrites the regular file name in dir. A directory there stays, it
// is no such file; any other entry goes itself, a symlink included.
func wipeFile(dir *os.File, name string, rewrite wipeRewrite) error {
	for range maxEnvRaces {
		kind, err := wipeKind(dir, name)
		if err != nil {
			return err
		}
		switch kind {
		case 0, unix.S_IFDIR:
			return nil
		case unix.S_IFREG:
		default:
			err := unix.Unlinkat(int(dir.Fd()), name, 0)
			if errors.Is(err, unix.EISDIR) {
				continue
			}
			return ignoreNoEntry(err)
		}
		// O_NONBLOCK: what is there by now may be a FIFO.
		fd, err := unix.Openat(int(dir.Fd()), name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
		if noEntry(err) || errors.Is(err, unix.ENXIO) {
			continue
		}
		if err != nil {
			return err
		}
		f := os.NewFile(uintptr(fd), "wiped file")
		done, err := wipeOpened(dir, name, f, rewrite)
		f.Close()
		if done || err != nil {
			return err
		}
	}
	return errWipeRace
}

// wipeOpened is wipeFile once the file is open. done is false when f is no
// regular file after all.
func wipeOpened(dir *os.File, name string, f *os.File, rewrite wipeRewrite) (done bool, err error) {
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		return false, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return false, nil
	}
	data, err := io.ReadAll(io.LimitReader(f, maxWipeFile+1))
	if err != nil {
		return false, err
	}
	if len(data) > maxWipeFile {
		return false, fmt.Errorf("larger than %d bytes", maxWipeFile)
	}
	out, ok := rewrite(data)
	switch {
	case !ok:
		return true, ignoreNoEntry(unix.Unlinkat(int(dir.Fd()), name, 0))
	case string(out) == string(data):
		return true, nil
	}
	return true, wipeReplace(dir, name, out, &st)
}

// wipeReplace renames a new file with data over name in dir. It gets the mode
// and the owner in st.
func wipeReplace(dir *os.File, name string, data []byte, st *unix.Stat_t) (err error) {
	temp := wipeTempPrefix + rand.Text()
	fd, err := unix.Openat(int(dir.Fd()), temp, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, ignoreNoEntry(unix.Unlinkat(int(dir.Fd()), temp, 0)))
		}
	}()
	f := os.NewFile(uintptr(fd), "rewritten file")
	_, err = f.Write(data)
	if err == nil {
		err = unix.Fchown(int(f.Fd()), int(st.Uid), int(st.Gid))
	}
	if err == nil {
		// After the change of owner, which clears setuid and setgid.
		err = unix.Fchmod(int(f.Fd()), st.Mode&0o7777)
	}
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err = unix.Renameat(int(dir.Fd()), temp, int(dir.Fd()), name); err != nil {
		return err
	}
	return dir.Sync()
}
