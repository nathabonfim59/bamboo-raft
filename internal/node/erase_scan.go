package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/memsnap"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
)

// The second look of an erase. It takes a sandbox id and nothing else from
// the erase: no list, count or path of what was removed. It does not know
// what an erase removes; it walks the data directory (and the jailer's
// directory when that lies elsewhere) and counts every name that contains
// the id as a whole word and every small file whose content does. So a place
// the removal forgets, or one added later, shows as a number above 0. The
// kernel is asked again too: the jail's cgroup and the network's TAP.
//
// It skips only what belongs to someone else for sure: the chunk cache, the
// committed snapshots, and the directories of other valid sandbox ids
// directly under vms/, output/ and jails/, and other ids' copies under
// orphans/ and removing/. It follows no symlink, crosses no mount point and
// ends with ctx. Every entry is opened relative to its open directory with
// openat's own O_NOFOLLOW ([storage.OpenEntry]), so a link put in its place
// after the walk saw it is not followed either: a jailed QEMU can do that in
// its own control directory. Any error but an entry that vanished meanwhile is
// the look's error, never a 0.

// eraseLookSmall bounds the files whose content the look reads. Disk images
// and journals' data are larger; their names are still counted.
const eraseLookSmall = 1 << 20

// eraseLook counts what is left of sandbox id, by kind.
func (m *Manager) eraseLook(ctx context.Context, id string) (map[string]int, error) {
	left := map[string]int{}
	dataDir := m.store.DataDir()
	jails, jailDir := "jailer/jails", ""
	if m.jail != nil {
		jailDir = m.jail.StateDir()
		if rel, err := filepath.Rel(dataDir, jailDir); jailDir != "" && err == nil && within(dataDir, jailDir) {
			jails, jailDir = path.Join(filepath.ToSlash(rel), "jails"), ""
		}
	}
	if err := lookTree(ctx, dataDir, id, jails, left); err != nil {
		return nil, err
	}
	if m.jail != nil {
		if jailDir != "" {
			if err := lookTree(ctx, jailDir, id, "jails", left); err != nil {
				return nil, err
			}
		}
		exists, err := m.jail.CgroupExists(id)
		if err != nil {
			return nil, fmt.Errorf("look again: %w", err)
		}
		if exists {
			left["jail"]++
		}
	}
	if m.net != nil {
		n, err := m.net.Leftovers(ctx, id)
		if err != nil {
			return nil, fmt.Errorf("look again: %w", err)
		}
		left["network"] += n
	}
	for kind, n := range left {
		if n == 0 {
			delete(left, kind)
		}
	}
	return left, nil
}

// within reports whether dir is base or below it.
func within(base, dir string) bool {
	rel, err := filepath.Rel(base, dir)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, "../")
}

// lookTree walks dir for traces of id into left. jails is the path, relative
// to dir, whose children are per-sandbox jails.
func lookTree(ctx context.Context, dir, id, jails string, left map[string]int) error {
	root, err := os.OpenRoot(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("look again: %w", err)
	}
	defer root.Close()
	top, err := root.Open(".")
	if err != nil {
		return fmt.Errorf("look again: %w", err)
	}
	defer top.Close()
	var st unix.Stat_t
	if err := unix.Fstat(int(top.Fd()), &st); err != nil {
		return fmt.Errorf("look again: %w", err)
	}
	w := newLooker(ctx, id, jails, uint64(st.Dev), left)
	if err := w.dir(top, "."); err != nil {
		return fmt.Errorf("look again: %w", err)
	}
	return nil
}

type looker struct {
	ctx   context.Context
	id    string
	jails string
	dev   uint64
	left  map[string]int

	// opening runs between the walk's look at an entry and the open of it.
	// It is nil in production; a test swaps the entry there.
	opening func(rel string)
}

// newLooker is the walk of one tree on device dev.
func newLooker(ctx context.Context, id, jails string, dev uint64, left map[string]int) *looker {
	return &looker{ctx: ctx, id: id, jails: jails, dev: dev, left: left}
}

// dir counts the traces in the open directory d, rel below the top, and in
// everything below it.
func (w *looker) dir(d *os.File, rel string) error {
	if err := w.ctx.Err(); err != nil {
		return err
	}
	// Names only: ReadDir may stat an entry by d's name, which OpenEntry
	// leaves relative.
	bases, err := d.Readdirnames(-1)
	if err != nil {
		return err
	}
	for _, base := range bases {
		name := path.Join(rel, base)
		if hasToken(base, w.id) {
			w.left[lookKind(name)]++
		}
		if w.skip(rel, base) {
			continue
		}
		if err := w.entry(d, base, name); err != nil {
			return err
		}
	}
	return nil
}

// entry counts the traces in the entry base of the open directory d, rel
// below the top. A vanished entry has none.
func (w *looker) entry(d *os.File, base, rel string) error {
	var st unix.Stat_t
	err := unix.Fstatat(int(d.Fd()), base, &st, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect %s: %w", rel, err)
	}
	switch mode := st.Mode & unix.S_IFMT; {
	case mode == unix.S_IFDIR:
		if uint64(st.Dev) != w.dev {
			return nil // a mount point: its name was counted, its inside is another file system's
		}
		f, err := w.open(d, base, rel, unix.O_RDONLY|unix.O_DIRECTORY)
		if f == nil {
			return err
		}
		return errors.Join(w.dir(f, rel), f.Close())
	case mode == unix.S_IFREG && st.Size <= eraseLookSmall:
		f, err := w.open(d, base, rel, unix.O_RDONLY)
		if f == nil {
			return err
		}
		found, err := w.content(f)
		if err != nil {
			return err
		}
		if found {
			w.left[lookKind(rel)]++
		}
	case mode == unix.S_IFREG && strings.HasSuffix(base, storage.MemoryFileExt):
		// A memory snapshot too large to read: its plain header names the
		// sandbox.
		f, err := w.open(d, base, rel, unix.O_RDONLY)
		if f == nil {
			return err
		}
		found, err := w.memoryFile(f)
		if err != nil {
			return err
		}
		if found {
			w.left["memory snapshot"]++
		}
	}
	return nil
}

// open opens the entry the walk just saw, without following it: a symlink
// put there meanwhile is an error, and so is anything but the directory or
// regular file asked for. A vanished entry is (nil, nil).
func (w *looker) open(d *os.File, base, rel string, flag int) (*os.File, error) {
	if w.opening != nil {
		w.opening(rel)
	}
	f, err := storage.OpenEntry(d, base, flag)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("%s: %w", rel, err)
	}
	if flag&unix.O_DIRECTORY == 0 {
		info, err := f.Stat()
		if err == nil && !info.Mode().IsRegular() {
			err = fmt.Errorf("%s is no longer a regular file", rel)
		}
		if err != nil {
			return nil, errors.Join(err, f.Close())
		}
	}
	return f, nil
}

// skip reports whether the entry name of the directory parent belongs to
// someone else for sure, or is the chunk cache or a committed snapshot.
func (w *looker) skip(parent, name string) bool {
	switch parent {
	case ".":
		return name == "chunks"
	case "snapshots":
		return name == "committed"
	case "vms", "output", w.jails:
		return name != w.id && ids.ValidSandbox(name)
	case "orphans", "removing":
		owner, _, _ := strings.Cut(name, "-")
		return owner != w.id && ids.ValidSandbox(owner)
	}
	return false
}

// content reports whether the small regular file f contains the id, and
// closes f.
func (w *looker) content(f *os.File) (bool, error) {
	raw, readErr := io.ReadAll(io.LimitReader(f, eraseLookSmall+1))
	if err := errors.Join(readErr, f.Close()); err != nil {
		return false, err
	}
	return hasToken(string(raw), w.id), nil
}

// memoryFile reports whether the memory snapshot file f belongs to the
// sandbox, by its header (internal/memsnap, read without the key), and closes
// f. Inside the sandbox's own directories the name of a directory above it is
// counted already; this finds one anywhere else.
func (w *looker) memoryFile(f *os.File) (bool, error) {
	h, herr := memsnap.ReadHeader(io.LimitReader(f, memsnap.MaxHeaderLen+64))
	if err := f.Close(); err != nil {
		return false, err
	}
	return herr == nil && h.SandboxID == w.id, nil
}

// lookKind names what the path rel is for an operator.
func lookKind(rel string) string {
	top, _, _ := strings.Cut(rel, "/")
	switch top {
	case "vms":
		return "vm directory"
	case "orphans", "removing":
		return "copy"
	case "output":
		return "journal"
	case "jailer", "records", "jails":
		return "jail"
	case "net":
		return "network"
	case "snapshots":
		return "stage"
	case "phase2":
		return "recent manifests"
	}
	return "other"
}

// hasToken reports whether s contains id as a whole word: the bytes around
// it are not ones an id or a longer name of ids could continue with.
func hasToken(s, id string) bool {
	for {
		i := strings.Index(s, id)
		if i < 0 {
			return false
		}
		end := i + len(id)
		if (i == 0 || !idByte(s[i-1])) && (end == len(s) || !idByte(s[end])) {
			return true
		}
		s = s[i+1:]
	}
}

// idByte reports whether c can be part of a sandbox id or of a longer word
// that contains one.
func idByte(c byte) bool {
	return c == '_' || c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}
