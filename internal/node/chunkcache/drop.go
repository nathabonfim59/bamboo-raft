package chunkcache

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"slices"

	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// Dropping chunks. A drop promises that, when it returns nil, no copy of the
// chunks it covers is left below the cache's directory, also after a crash,
// and that no fetch that began before can put one back. So it works on paths,
// not on the index: a file the index forgot (an eviction that could not remove
// it, a temporary file of a failed write) is a copy like any other.

// FileOps replaces file operations of the cache; for tests that make one fail
// or wait. A nil member uses the real operation.
type FileOps struct {
	// SyncFile makes the contents of a fetched chunk's temporary file durable.
	SyncFile func(f *os.File) error
	// RemoveAll removes name below root, whatever it is, and follows no
	// symlink at name. A missing name is no error.
	RemoveAll func(root *os.Root, name string) error
	// SyncDir makes the entries of the directory name durable.
	SyncDir func(root *os.Root, name string) error
}

func (o FileOps) withDefaults() FileOps {
	if o.SyncFile == nil {
		o.SyncFile = (*os.File).Sync
	}
	if o.RemoveAll == nil {
		o.RemoveAll = func(root *os.Root, name string) error { return root.RemoveAll(name) }
	}
	if o.SyncDir == nil {
		o.SyncDir = syncDir
	}
	return o
}

func syncDir(root *os.Root, name string) error {
	d, err := root.Open(name)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

// drop is a running Drop or DropAll.
type drop struct {
	all    bool
	hashes map[snapformat.Hash]struct{} // without all
}

func (d *drop) covers(h snapformat.Hash) bool {
	if d.all {
		return true
	}
	_, ok := d.hashes[h]
	return ok
}

// Drop removes every copy of the chunks from the cache and makes that durable.
// Fetches of them that run when it is called, or begin before it returns,
// answer their callers but are not cached; later ones are cached as usual. A
// reader that has a file open finishes with it.
//
// On an error some copies may be left, and only a Drop that returns nil proves
// anything. With MaxBytes 0 nothing is cached, but a directory that an earlier
// configuration left is still cleaned.
func (c *Cache) Drop(ctx context.Context, hashes []snapformat.Hash) error {
	if len(hashes) == 0 {
		return nil
	}
	d := &drop{hashes: make(map[snapformat.Hash]struct{}, len(hashes))}
	for _, h := range hashes {
		d.hashes[h] = struct{}{}
	}
	return c.runDrop(ctx, d)
}

// DropAll is Drop for every chunk. It removes everything below the cache's
// directory, which is the cache's alone.
func (c *Cache) DropAll(ctx context.Context) error {
	return c.runDrop(ctx, &drop{all: true})
}

func (c *Cache) runDrop(ctx context.Context, d *drop) error {
	if err := c.beginDrop(d); err != nil {
		return err
	}
	defer c.endDrop(d)

	root := c.root
	if root == nil {
		if c.dir == "" {
			return nil
		}
		opened, err := os.OpenRoot(c.dir)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("chunkcache: drop: open root: %w", err)
		}
		defer opened.Close()
		root = opened
	}
	if err := c.removeTemps(ctx, root); err != nil {
		return fmt.Errorf("chunkcache: drop: %w", err)
	}
	remove := c.removeChunks
	if d.all {
		remove = c.removeEverything
	}
	if err := remove(ctx, root, d); err != nil {
		return fmt.Errorf("chunkcache: drop: %w", err)
	}
	// Also when a shard directory was missing: whoever removed it may have
	// crashed before its sync.
	if err := c.ops.SyncDir(root, "."); err != nil {
		return fmt.Errorf("chunkcache: drop: sync the cache directory: %w", err)
	}
	return nil
}

// beginDrop takes the covered chunks out of the index. From here until endDrop
// no file of them can appear: every running flight of one is stale, and one
// that begins is stale from the start (acquireFlight).
func (c *Cache) beginDrop(d *drop) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return errClosed
	}
	c.wg.Add(1)
	c.drops[d] = struct{}{}
	for f := range c.flights {
		if d.covers(f.hash) {
			f.stale = true
		}
	}
	if d.all {
		clear(c.entries)
		clear(c.pendingDelete)
		c.lru = lruList{}
		c.totalBytes = 0
		return nil
	}
	for h := range d.hashes {
		// The file goes now, not when its last reader ends.
		delete(c.pendingDelete, h)
		if e, ok := c.entries[h]; ok {
			c.lru.remove(e)
			delete(c.entries, h)
			c.totalBytes -= e.size
		}
	}
	return nil
}

func (c *Cache) endDrop(d *drop) {
	c.mu.Lock()
	delete(c.drops, d)
	// The flights it covered stay stale. Nobody new should join one, or the
	// chunk would not be cached although the drop is over.
	for f := range c.flights {
		if f.stale && c.inflight[f.hash] == f {
			delete(c.inflight, f.hash)
		}
	}
	c.mu.Unlock()
	c.wg.Done()
}

// removeTemps removes every temporary file except those of flights that may
// still be cached. The name of one says nothing about its chunk, so a file
// without a flight goes too.
func (c *Cache) removeTemps(ctx context.Context, root *os.Root) error {
	info, err := root.Lstat(tmpDir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect %s: %w", tmpDir, err)
	}
	if !info.IsDir() {
		if err := c.ops.RemoveAll(root, tmpDir); err != nil {
			return fmt.Errorf("remove %s: %w", tmpDir, err)
		}
		return root.Mkdir(tmpDir, 0o700)
	}
	names, err := readNames(root, tmpDir)
	if err != nil {
		return err
	}
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return context.Cause(ctx)
		}
		if c.tempInUse(name) {
			continue
		}
		if err := c.ops.RemoveAll(root, tmpDir+"/"+name); err != nil {
			return fmt.Errorf("remove a temporary file: %w", err)
		}
	}
	if err := c.ops.SyncDir(root, tmpDir); err != nil {
		return fmt.Errorf("sync %s: %w", tmpDir, err)
	}
	return nil
}

// tempInUse reports whether a flight that is not stale writes the file.
func (c *Cache) tempInUse(name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	f := c.temps[name]
	return f != nil && !f.stale
}

// removeChunks removes the files of d.hashes and syncs each shard directory
// once.
func (c *Cache) removeChunks(ctx context.Context, root *os.Root, d *drop) error {
	shards := map[string][]string{}
	for h := range d.hashes {
		shard, rel := chunkPath(h)
		shards[shard] = append(shards[shard], rel)
	}
	for shard, files := range shards {
		if err := ctx.Err(); err != nil {
			return context.Cause(ctx)
		}
		info, err := root.Lstat(shard)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return fmt.Errorf("inspect shard %s: %w", shard, err)
		}
		if !info.IsDir() {
			// Not a place of ours: unlinked, never followed.
			if err := c.ops.RemoveAll(root, shard); err != nil {
				return fmt.Errorf("remove %s: %w", shard, err)
			}
			continue
		}
		for _, rel := range files {
			if err := ctx.Err(); err != nil {
				return context.Cause(ctx)
			}
			if err := c.ops.RemoveAll(root, rel); err != nil {
				return fmt.Errorf("remove chunk: %w", err)
			}
		}
		// Also when no file was there: an eviction does not sync.
		if err := c.ops.SyncDir(root, shard); err != nil {
			return fmt.Errorf("sync shard %s: %w", shard, err)
		}
	}
	return nil
}

// removeEverything removes all but the temporary directory, which removeTemps
// emptied.
func (c *Cache) removeEverything(ctx context.Context, root *os.Root, _ *drop) error {
	names, err := readNames(root, ".")
	if err != nil {
		return err
	}
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return context.Cause(ctx)
		}
		if name == tmpDir {
			continue
		}
		if err := c.ops.RemoveAll(root, name); err != nil {
			return fmt.Errorf("remove %s: %w", name, err)
		}
	}
	return nil
}

func readNames(root *os.Root, dir string) ([]string, error) {
	f, err := root.Open(dir)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", dir, err)
	}
	names, err := f.Readdirnames(-1)
	if err := errors.Join(err, f.Close()); err != nil {
		return nil, fmt.Errorf("read %s: %w", dir, err)
	}
	slices.Sort(names)
	return names, nil
}
