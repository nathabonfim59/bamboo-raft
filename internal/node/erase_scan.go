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
	"syscall"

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
// ends with ctx. Any error but an entry that vanished meanwhile is the
// look's error, never a 0.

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
	info, err := root.Lstat(".")
	if err != nil {
		return fmt.Errorf("look again: %w", err)
	}
	w := looker{ctx: ctx, root: root, id: id, jails: jails, dev: devOf(info), left: left}
	if err := w.dir("."); err != nil {
		return fmt.Errorf("look again: %w", err)
	}
	return nil
}

type looker struct {
	ctx   context.Context
	root  *os.Root
	id    string
	jails string
	dev   uint64
	left  map[string]int
}

// dir counts the traces in the directory rel and below.
func (w *looker) dir(rel string) error {
	if err := w.ctx.Err(); err != nil {
		return err
	}
	f, err := w.root.OpenFile(rel, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	entries, readErr := f.ReadDir(-1)
	if err := errors.Join(readErr, f.Close()); err != nil {
		return err
	}
	for _, e := range entries {
		name := path.Join(rel, e.Name())
		if hasToken(e.Name(), w.id) {
			w.left[lookKind(name)]++
		}
		if w.skip(rel, e.Name()) {
			continue
		}
		info, err := w.root.Lstat(name)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		switch {
		case info.IsDir():
			if devOf(info) != w.dev {
				continue // a mount point: its name was counted, its inside is another file system's
			}
			if err := w.dir(name); err != nil {
				return err
			}
		case info.Mode().IsRegular() && info.Size() <= eraseLookSmall:
			found, err := w.content(name)
			if err != nil {
				return err
			}
			if found {
				w.left[lookKind(name)]++
			}
		case info.Mode().IsRegular() && strings.HasSuffix(e.Name(), storage.MemoryFileExt):
			// A memory snapshot too large to read: its plain header names
			// the sandbox.
			found, err := w.memoryFile(name)
			if err != nil {
				return err
			}
			if found {
				w.left["memory snapshot"]++
			}
		}
	}
	return nil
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

// content reports whether the small regular file rel contains the id.
func (w *looker) content(rel string) (bool, error) {
	f, err := w.root.OpenFile(rel, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	raw, readErr := io.ReadAll(io.LimitReader(f, eraseLookSmall+1))
	if err := errors.Join(readErr, f.Close()); err != nil {
		return false, err
	}
	return hasToken(string(raw), w.id), nil
}

// memoryFile reports whether the memory snapshot file rel belongs to the
// sandbox, by its header (internal/memsnap, read without the key). Inside
// the sandbox's own directories the name of a directory above it is counted
// already; this finds one anywhere else.
func (w *looker) memoryFile(rel string) (bool, error) {
	f, err := w.root.OpenFile(rel, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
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

// devOf is the device of a file's Lstat.
func devOf(info fs.FileInfo) uint64 {
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		return uint64(st.Dev)
	}
	return 0
}
