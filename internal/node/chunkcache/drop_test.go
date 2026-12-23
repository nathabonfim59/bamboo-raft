package chunkcache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// dropFiles lists every file below dir, from disk.
func dropFiles(t *testing.T, dir string) []string {
	t.Helper()
	var files []string
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			rel, err := filepath.Rel(dir, p)
			if err != nil {
				return err
			}
			files = append(files, rel)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
	return files
}

func dropWantFiles(t *testing.T, dir string, want ...string) {
	t.Helper()
	slices.Sort(want)
	if got := dropFiles(t, dir); !slices.Equal(got, want) {
		t.Fatalf("files = %q, want %q", got, want)
	}
}

func dropRel(h snapformat.Hash) string {
	_, rel := chunkPath(h)
	return rel
}

func dropWriteFile(t *testing.T, name string, data []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(name), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

// dropBoth runs a test for a drop of the given chunks and one of everything.
func dropBoth(t *testing.T, test func(t *testing.T, all bool, drop func(*Cache, ...snapformat.Hash) error)) {
	t.Run("hashes", func(t *testing.T) {
		test(t, false, func(c *Cache, h ...snapformat.Hash) error { return c.Drop(t.Context(), h) })
	})
	t.Run("all", func(t *testing.T) {
		test(t, true, func(c *Cache, _ ...snapformat.Hash) error { return c.DropAll(t.Context()) })
	})
}

// TestDropRemovesEveryCopy: also files the index does not know, and temporary
// files nobody writes. Other chunks stay with Drop.
func TestDropRemovesEveryCopy(t *testing.T) {
	dropBoth(t, func(t *testing.T, all bool, drop func(*Cache, ...snapformat.Hash) error) {
		cs, ms := newCountingStore()
		a, forgotten, other := makeChunk(t, ms, 4<<10), makeChunk(t, ms, 4<<10), makeChunk(t, ms, 4<<10)
		dir := t.TempDir()
		c := openTestCache(t, Options{Dir: dir, MaxBytes: 1 << 20})
		for _, ch := range []testChunk{a, other} {
			if _, err := c.Get(t.Context(), cs, ch.hash, nil); err != nil {
				t.Fatal(err)
			}
		}
		dropWriteFile(t, filepath.Join(dir, dropRel(forgotten.hash)), forgotten.obj)
		dropWriteFile(t, filepath.Join(dir, tmpDir, "left-by-a-failed-write"), a.obj)

		if err := drop(c, a.hash, forgotten.hash); err != nil {
			t.Fatalf("drop: %v", err)
		}
		want, size := []string{dropRel(other.hash)}, int64(len(other.obj))
		if all {
			want, size = nil, 0
		}
		dropWantFiles(t, dir, want...)
		if c.Has(a.hash) || c.Has(other.hash) == all || c.Size() != size {
			t.Fatalf("index: a %v, other %v, size %d; want size %d", c.Has(a.hash), c.Has(other.hash), c.Size(), size)
		}
		// A later fetch is cached as usual.
		if got, err := c.Get(t.Context(), cs, a.hash, nil); err != nil || !bytes.Equal(got, a.raw) {
			t.Fatalf("Get after the drop: %v", err)
		}
		if !c.Has(a.hash) {
			t.Fatal("a fetch after the drop was not cached")
		}
	})
}

// dropCheckIndex compares the index, the eviction list, the size and the files.
func dropCheckIndex(t *testing.T, c *Cache, dir string) {
	t.Helper()
	var onDisk int64
	files := dropFiles(t, dir)
	for _, name := range files {
		info, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		onDisk += info.Size()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.totalBytes != onDisk || c.totalBytes > c.maxBytes {
		t.Errorf("size %d, files %d, cap %d", c.totalBytes, onDisk, c.maxBytes)
	}
	var indexed []string
	for h := range c.entries {
		indexed = append(indexed, dropRel(h))
	}
	slices.Sort(indexed)
	if !slices.Equal(indexed, files) {
		t.Errorf("index %q, files %q", indexed, files)
	}
	listed := 0
	for e := c.lru.head; e != nil; e = e.next {
		listed++
		if c.entries[e.hash] != e {
			t.Errorf("%s is in the eviction list, but not in the index", e.hash)
		}
	}
	if listed != len(c.entries) {
		t.Errorf("%d entries in the eviction list, %d in the index", listed, len(c.entries))
	}
}

// TestDropThenEvict: a dropped entry leaves the eviction list too. Otherwise a
// later eviction would take its size off again and remove the file of the
// chunk cached anew.
func TestDropThenEvict(t *testing.T) {
	dropBoth(t, func(t *testing.T, _ bool, drop func(*Cache, ...snapformat.Hash) error) {
		cs, ms := newCountingStore()
		var chunks []testChunk
		var largest int
		for range 10 {
			ch := makeChunk(t, ms, 4<<10)
			chunks = append(chunks, ch)
			largest = max(largest, len(ch.obj))
		}
		dir := t.TempDir()
		c := openTestCache(t, Options{Dir: dir, MaxBytes: int64(4 * largest)})
		get := func(ch testChunk) {
			t.Helper()
			if got, err := c.Get(t.Context(), cs, ch.hash, nil); err != nil || !bytes.Equal(got, ch.raw) {
				t.Fatalf("Get: %v", err)
			}
			dropCheckIndex(t, c, dir)
		}
		for _, ch := range chunks[:4] {
			get(ch)
		}
		// The oldest and one in the middle of the list.
		if err := drop(c, chunks[0].hash, chunks[2].hash); err != nil {
			t.Fatal(err)
		}
		dropCheckIndex(t, c, dir)
		get(chunks[0])
		for _, ch := range chunks[4:] {
			get(ch)
		}
		if c.Has(chunks[0].hash) || !c.Has(chunks[9].hash) {
			t.Error("the cache never had to evict")
		}
	})
}

// TestDropSyncsAfterRemoval: a sync makes durable only what was removed before
// it. Each directory is synced after the last removal in it, the root last.
func TestDropSyncsAfterRemoval(t *testing.T) {
	dropBoth(t, func(t *testing.T, all bool, drop func(*Cache, ...snapformat.Hash) error) {
		cs, ms := newCountingStore()
		type op struct{ kind, name string }
		var ops []op
		dir := t.TempDir()
		c := openTestCache(t, Options{Dir: dir, MaxBytes: 1 << 20, Ops: FileOps{
			RemoveAll: func(root *os.Root, name string) error {
				ops = append(ops, op{"remove", name})
				return root.RemoveAll(name)
			},
			SyncDir: func(root *os.Root, name string) error {
				ops = append(ops, op{"sync", name})
				return syncDir(root, name)
			},
		}})
		a, b := makeChunk(t, ms, 1<<10), makeChunk(t, ms, 1<<10)
		for _, ch := range []testChunk{a, b} {
			if _, err := c.Get(t.Context(), cs, ch.hash, nil); err != nil {
				t.Fatal(err)
			}
		}
		dropWriteFile(t, filepath.Join(dir, tmpDir, "left"), a.obj)
		if err := drop(c, a.hash, b.hash); err != nil {
			t.Fatal(err)
		}
		want := []string{tmpDir + "/left", dropRel(a.hash), dropRel(b.hash)}
		if all {
			want = []string{tmpDir + "/left", path.Dir(dropRel(a.hash)), path.Dir(dropRel(b.hash))}
		}
		for _, name := range want {
			if !slices.Contains(ops, op{"remove", name}) {
				t.Errorf("%s was not removed through the recorded operations", name)
			}
		}
		for i, o := range ops {
			if o.kind == "remove" && !slices.Contains(ops[i+1:], op{"sync", path.Dir(o.name)}) {
				t.Errorf("no sync of %s after the removal of %s", path.Dir(o.name), o.name)
			}
		}
		if len(ops) == 0 || ops[len(ops)-1] != (op{"sync", "."}) {
			t.Errorf("the last operation is not the sync of the root: %v", ops)
		}
	})
}

// TestDropDuringFetch holds a fetch at each place it can be in when the drop
// runs. It may answer its caller; it must not put the chunk back.
func TestDropDuringFetch(t *testing.T) {
	for _, place := range []string{"store", "temporary file"} {
		for _, abandoned := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, abandoned %v", place, abandoned), func(t *testing.T) {
				dropBoth(t, func(t *testing.T, _ bool, drop func(*Cache, ...snapformat.Hash) error) {
					cs, ms := newCountingStore()
					ch := makeChunk(t, ms, 4<<10)
					reached, release := make(chan struct{}), make(chan struct{})
					free := sync.OnceFunc(func() { close(release) })
					var first atomic.Bool
					hold := func() {
						if first.CompareAndSwap(false, true) {
							close(reached)
							<-release
						}
					}
					opts := Options{Dir: t.TempDir(), MaxBytes: 1 << 20}
					if place == "store" {
						// Ignores its context: the abandoned flight goes on.
						cs.onGet = func(context.Context, string) (io.ReadCloser, error, bool) {
							hold()
							return io.NopCloser(bytes.NewReader(ch.obj)), nil, true
						}
					} else {
						opts.Ops.SyncFile = func(f *os.File) error { hold(); return f.Sync() }
					}
					var temps atomic.Int64
					syncFile := opts.Ops.withDefaults().SyncFile
					opts.Ops.SyncFile = func(f *os.File) error { temps.Add(1); return syncFile(f) }
					c := openTestCache(t, opts)
					t.Cleanup(free) // before Close, which waits for the flight

					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					type answer struct {
						data []byte
						err  error
					}
					got := make(chan answer, 1)
					go func() {
						data, err := c.Get(ctx, cs, ch.hash, nil)
						got <- answer{data, err}
					}()
					<-reached
					if abandoned {
						cancel()
						if a := <-got; !errors.Is(a.err, context.Canceled) {
							t.Fatalf("abandoned Get: %v", a.err)
						}
					}
					c.mu.Lock()
					running := slices.Collect(maps.Keys(c.flights))
					c.mu.Unlock()
					if len(running) != 1 {
						t.Fatalf("%d flights run, want 1", len(running))
					}

					if err := drop(c, ch.hash); err != nil {
						t.Fatalf("drop: %v", err)
					}
					dropWantFiles(t, opts.Dir)
					// A Get after the drop does not join the stale flight.
					later, stop := context.WithTimeout(t.Context(), 5*time.Second)
					defer stop()
					if _, err := c.Get(later, cs, ch.hash, nil); err != nil || !c.Has(ch.hash) {
						t.Fatalf("Get after the drop: %v, cached %v", err, c.Has(ch.hash))
					}
					if err := drop(c, ch.hash); err != nil {
						t.Fatalf("second drop: %v", err)
					}
					free()
					<-running[0].done
					if !abandoned {
						if a := <-got; a.err != nil || !bytes.Equal(a.data, ch.raw) {
							t.Fatalf("the held Get: %v", a.err)
						}
					}
					dropWantFiles(t, opts.Dir)
					if c.Has(ch.hash) || c.Size() != 0 {
						t.Fatal("the held fetch put the chunk back into the index")
					}
					// Not even for a moment: the Get between the drops made
					// one, the held fetch only if it was held there.
					want := int64(1)
					if place != "store" {
						want = 2
					}
					if n := temps.Load(); n != want {
						t.Fatalf("%d temporary files, want %d", n, want)
					}
				})
			})
		}
	}
}

// TestDropFetchEndsMeanwhile: a fetch that gets to its rename after the drop
// began, but before the drop removed its temporary file, is not cached.
func TestDropFetchEndsMeanwhile(t *testing.T) {
	dropBoth(t, func(t *testing.T, _ bool, drop func(*Cache, ...snapformat.Hash) error) {
		cs, ms := newCountingStore()
		ch := makeChunk(t, ms, 4<<10)
		dir := t.TempDir()
		reached, release := make(chan struct{}), make(chan struct{})
		free := sync.OnceFunc(func() { close(release) })
		got := make(chan error, 1)
		var once sync.Once
		c := openTestCache(t, Options{Dir: dir, MaxBytes: 1 << 20, Ops: FileOps{
			SyncFile: func(f *os.File) error { close(reached); <-release; return f.Sync() },
			RemoveAll: func(root *os.Root, name string) error {
				once.Do(func() {
					if !strings.HasPrefix(name, tmpDir+"/") {
						t.Errorf("first removal is %s, want the temporary file", name)
					}
					free()
					if err := <-got; err != nil {
						t.Errorf("Get: %v", err)
					}
				})
				return root.RemoveAll(name)
			},
		}})
		t.Cleanup(free)
		go func() {
			_, err := c.Get(t.Context(), cs, ch.hash, nil)
			got <- err
		}()
		<-reached
		if err := drop(c, ch.hash); err != nil {
			t.Fatal(err)
		}
		dropWantFiles(t, dir)
		if c.Has(ch.hash) || c.Size() != 0 {
			t.Fatal("the fetch put the chunk into the index")
		}
	})
}

// TestDropFetchBeginsMeanwhile: a fetch that begins while the drop runs is not
// cached, and one after it is, even while the first still runs.
func TestDropFetchBeginsMeanwhile(t *testing.T) {
	dropBoth(t, func(t *testing.T, _ bool, drop func(*Cache, ...snapformat.Hash) error) {
		cs, ms := newCountingStore()
		ch := makeChunk(t, ms, 4<<10)
		dir := t.TempDir()
		var c *Cache
		var once sync.Once
		c = openTestCache(t, Options{Dir: dir, MaxBytes: 1 << 20, Ops: FileOps{
			SyncDir: func(root *os.Root, name string) error {
				if name == "." { // the last step: nothing would remove it now
					once.Do(func() {
						if _, err := c.Get(t.Context(), cs, ch.hash, nil); err != nil {
							t.Errorf("Get during the drop: %v", err)
						}
					})
				}
				return syncDir(root, name)
			},
		}})
		if err := drop(c, ch.hash); err != nil {
			t.Fatal(err)
		}
		if n := cs.gets.Load(); n != 1 {
			t.Fatalf("%d fetches during the drop, want 1", n)
		}
		dropWantFiles(t, dir)
		if _, err := c.Get(t.Context(), cs, ch.hash, nil); err != nil || !c.Has(ch.hash) {
			t.Fatalf("Get after the drop: %v, cached %v", err, c.Has(ch.hash))
		}
	})
}

// TestDropFetchOutlivesIt: a fetch that began while the drop ran and goes on
// after it is not joined by later ones, which are cached.
func TestDropFetchOutlivesIt(t *testing.T) {
	dropBoth(t, func(t *testing.T, _ bool, drop func(*Cache, ...snapformat.Hash) error) {
		cs, ms := newCountingStore()
		ch := makeChunk(t, ms, 4<<10)
		reached, release := make(chan struct{}), make(chan struct{})
		free := sync.OnceFunc(func() { close(release) })
		var first atomic.Bool
		cs.onGet = func(context.Context, string) (io.ReadCloser, error, bool) {
			if first.CompareAndSwap(false, true) {
				close(reached)
				<-release
			}
			return nil, nil, false
		}
		got := make(chan error, 1)
		var c *Cache
		var once sync.Once
		c = openTestCache(t, Options{Dir: t.TempDir(), MaxBytes: 1 << 20, Ops: FileOps{
			SyncDir: func(root *os.Root, name string) error {
				once.Do(func() {
					go func() {
						_, err := c.Get(t.Context(), cs, ch.hash, nil)
						got <- err
					}()
					<-reached
				})
				return syncDir(root, name)
			},
		}})
		t.Cleanup(free)
		if err := drop(c, ch.hash); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		if _, err := c.Get(ctx, cs, ch.hash, nil); err != nil || !c.Has(ch.hash) {
			t.Fatalf("Get after the drop: %v, cached %v", err, c.Has(ch.hash))
		}
		free()
		if err := <-got; err != nil {
			t.Fatalf("the Get that began during the drop: %v", err)
		}
	})
}

// TestDropKeepsOtherFetch: the temporary file of a chunk that is not dropped
// stays, and the chunk is cached.
func TestDropKeepsOtherFetch(t *testing.T) {
	cs, ms := newCountingStore()
	ch, other := makeChunk(t, ms, 4<<10), makeChunk(t, ms, 4<<10)
	reached, release := make(chan struct{}), make(chan struct{})
	free := sync.OnceFunc(func() { close(release) })
	c := openTestCache(t, Options{Dir: t.TempDir(), MaxBytes: 1 << 20, Ops: FileOps{
		SyncFile: func(f *os.File) error { close(reached); <-release; return f.Sync() },
	}})
	t.Cleanup(free)
	got := make(chan error, 1)
	go func() {
		_, err := c.Get(t.Context(), cs, other.hash, nil)
		got <- err
	}()
	<-reached
	if err := c.Drop(t.Context(), []snapformat.Hash{ch.hash}); err != nil {
		t.Fatal(err)
	}
	free()
	if err := <-got; err != nil || !c.Has(other.hash) {
		t.Fatalf("Get of the other chunk: %v, cached %v", err, c.Has(other.hash))
	}
}

// TestDropWithReader: the file goes at once although a reader pins it, the
// reader finishes, and its end does not touch a copy cached since.
func TestDropWithReader(t *testing.T) {
	dropBoth(t, func(t *testing.T, _ bool, drop func(*Cache, ...snapformat.Hash) error) {
		cs, ms := newCountingStore()
		ch := makeChunk(t, ms, 4<<10)
		dir := t.TempDir()
		c := openTestCache(t, Options{Dir: dir, MaxBytes: 1 << 20})
		if _, err := c.Get(t.Context(), cs, ch.hash, nil); err != nil {
			t.Fatal(err)
		}
		f, err := os.Open(filepath.Join(dir, dropRel(ch.hash)))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		c.mu.Lock()
		e := c.entries[ch.hash]
		c.pins[ch.hash]++
		c.mu.Unlock()

		if err := drop(c, ch.hash); err != nil {
			t.Fatal(err)
		}
		dropWantFiles(t, dir)
		// A reader that pinned the chunk but did not open its file yet.
		if _, hit, corrupt := c.readPinned(ch.hash, e, nil); hit || corrupt {
			t.Fatalf("read of the dropped chunk: hit %v, corrupt %v; want a miss", hit, corrupt)
		}
		if obj, ok := readCachedFile(f); !ok || !bytes.Equal(obj, ch.obj) {
			t.Fatal("the reader could not finish")
		}
		if _, err := c.Get(t.Context(), cs, ch.hash, nil); err != nil {
			t.Fatal(err)
		}
		c.unpin(ch.hash, e, false)
		if !c.Has(ch.hash) {
			t.Fatal("the old reader's end removed the new entry")
		}
		dropWantFiles(t, dir, dropRel(ch.hash))
	})
}

// TestDropWhileReading: a reader whose file goes between its look at the index
// and its open fetches the chunk. That is a miss, not a corrupt file.
func TestDropWhileReading(t *testing.T) {
	cs, ms := newCountingStore()
	ch := makeChunk(t, ms, 1<<10)
	var mu sync.Mutex
	var logs bytes.Buffer
	log := slog.New(slog.NewTextHandler(dropLockedWriter{&mu, &logs}, nil))
	c := openTestCache(t, Options{Dir: t.TempDir(), MaxBytes: 1 << 20, Log: log})
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for ctx.Err() == nil {
				if got, err := c.Get(t.Context(), cs, ch.hash, nil); err != nil || !bytes.Equal(got, ch.raw) {
					t.Errorf("Get: %v", err)
					return
				}
			}
		})
	}
	for range 500 {
		if err := c.Drop(t.Context(), []snapformat.Hash{ch.hash}); err != nil {
			t.Errorf("Drop: %v", err)
			break
		}
	}
	cancel()
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	if logs.Len() > 0 {
		t.Fatalf("logged: %.300s", logs.String())
	}
}

type dropLockedWriter struct {
	mu *sync.Mutex
	w  io.Writer
}

func (w dropLockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.w.Write(p)
}

// TestDropCrash ends a drop before each of its file operations, as a crash
// does. The drop reports it, and a second one after a reopen leaves nothing.
func TestDropCrash(t *testing.T) {
	dropBoth(t, func(t *testing.T, _ bool, drop func(*Cache, ...snapformat.Hash) error) {
		crash := errors.New("crashed")
		for step := 0; ; step++ {
			cs, ms := newCountingStore()
			dir := t.TempDir()
			left := step
			armed := false
			next := func() error {
				if !armed {
					return nil
				}
				if left == 0 {
					return crash
				}
				left--
				return nil
			}
			c, err := Open(t.Context(), Options{Dir: dir, MaxBytes: 1 << 20, Ops: FileOps{
				RemoveAll: func(root *os.Root, name string) error {
					if err := next(); err != nil {
						return err
					}
					return root.RemoveAll(name)
				},
				SyncDir: func(root *os.Root, name string) error {
					if err := next(); err != nil {
						return err
					}
					return syncDir(root, name)
				},
			}})
			if err != nil {
				t.Fatal(err)
			}
			var hashes []snapformat.Hash
			shards := map[string]bool{} // random chunks can share one
			for range 3 {
				ch := makeChunk(t, ms, 1<<10)
				shard, _ := chunkPath(ch.hash)
				shards[shard] = true
				hashes = append(hashes, ch.hash)
				if _, err := c.Get(t.Context(), cs, ch.hash, nil); err != nil {
					t.Fatal(err)
				}
			}
			dropWriteFile(t, filepath.Join(dir, tmpDir, "left"), []byte("x"))
			armed = true
			err = drop(c, hashes...)
			if cerr := c.Close(); cerr != nil {
				t.Fatal(cerr)
			}
			if err == nil {
				dropWantFiles(t, dir)
				// The temporary file, its directory, the shards, the root.
				if want := 3 + len(shards); step < want {
					t.Fatalf("the drop has only %d steps, want at least %d", step, want)
				}
				return
			}
			if !errors.Is(err, crash) {
				t.Fatalf("step %d: %v", step, err)
			}
			again := openTestCache(t, Options{Dir: dir, MaxBytes: 1 << 20})
			if err := drop(again, hashes...); err != nil {
				t.Fatalf("step %d: second drop: %v", step, err)
			}
			dropWantFiles(t, dir)
		}
	})
}

// TestDropPassThrough: without a cache the directory of an earlier
// configuration is emptied, and a missing one is fine.
func TestDropPassThrough(t *testing.T) {
	dropBoth(t, func(t *testing.T, all bool, drop func(*Cache, ...snapformat.Hash) error) {
		_, ms := newCountingStore()
		ch, other := makeChunk(t, ms, 1<<10), makeChunk(t, ms, 1<<10)
		dir := filepath.Join(t.TempDir(), "chunks")
		c := openTestCache(t, Options{Dir: dir})
		if err := drop(c, ch.hash); err != nil {
			t.Fatalf("drop without a directory: %v", err)
		}
		if _, err := os.Lstat(dir); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("the drop made the directory: %v", err)
		}
		dropWriteFile(t, filepath.Join(dir, dropRel(ch.hash)), ch.obj)
		dropWriteFile(t, filepath.Join(dir, dropRel(other.hash)), other.obj)
		dropWriteFile(t, filepath.Join(dir, tmpDir, "left"), ch.obj)
		if err := drop(c, ch.hash); err != nil {
			t.Fatal(err)
		}
		if all {
			dropWantFiles(t, dir)
		} else {
			dropWantFiles(t, dir, dropRel(other.hash))
		}
	})
}

// TestDropFollowsNoSymlink: one in the place of a shard goes, its target stays.
func TestDropFollowsNoSymlink(t *testing.T) {
	dropBoth(t, func(t *testing.T, _ bool, drop func(*Cache, ...snapformat.Hash) error) {
		_, ms := newCountingStore()
		ch := makeChunk(t, ms, 1<<10)
		dir := t.TempDir()
		target := filepath.Join(dir, "elsewhere")
		file := filepath.Join(target, ch.hash.String())
		dropWriteFile(t, file, ch.obj)
		cache := filepath.Join(dir, "chunks")
		c := openTestCache(t, Options{Dir: cache, MaxBytes: 1 << 20})
		shard, _ := chunkPath(ch.hash)
		if err := os.Symlink("../elsewhere", filepath.Join(cache, shard)); err != nil {
			t.Fatal(err)
		}
		if err := drop(c, ch.hash); err != nil {
			t.Fatal(err)
		}
		dropWantFiles(t, cache)
		if _, err := os.Stat(file); err != nil {
			t.Fatalf("the target of the symlink: %v", err)
		}
	})
}

// TestDropSyncsOncePerShard with as many chunks as one call may name.
func TestDropSyncsOncePerShard(t *testing.T) {
	dir := t.TempDir()
	syncs := map[string]int{}
	c := openTestCache(t, Options{Dir: dir, MaxBytes: 1 << 20, Ops: FileOps{
		SyncDir: func(_ *os.Root, name string) error { syncs[name]++; return nil },
	}})
	for i := range 256 {
		if err := os.Mkdir(filepath.Join(dir, fmt.Sprintf("%02x", i)), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	hashes := make([]snapformat.Hash, 65536)
	for i := range hashes {
		hashes[i] = snapformat.HashChunk(fmt.Append(nil, i))
	}
	if err := c.Drop(t.Context(), hashes); err != nil {
		t.Fatal(err)
	}
	if len(syncs) != 256+2 {
		t.Errorf("%d directories synced, want 256 shards, tmp and the root", len(syncs))
	}
	for name, n := range syncs {
		if n != 1 {
			t.Errorf("%s synced %d times", name, n)
		}
	}
}

// TestDropEnds: a cancelled drop and one on a closed cache are errors, and
// Close waits for a drop that runs.
func TestDropEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, ms := newCountingStore()
		ch := makeChunk(t, ms, 1<<10)
		dir := t.TempDir()
		release := make(chan struct{})
		c, err := Open(t.Context(), Options{Dir: dir, MaxBytes: 1 << 20, Ops: FileOps{
			SyncDir: func(*os.Root, string) error { <-release; return nil },
		}})
		if err != nil {
			t.Fatal(err)
		}
		dropWriteFile(t, filepath.Join(dir, dropRel(ch.hash)), ch.obj)
		var dropped atomic.Bool
		go func() {
			if err := c.Drop(t.Context(), []snapformat.Hash{ch.hash}); err != nil {
				t.Errorf("Drop: %v", err)
			}
			dropped.Store(true)
		}()
		synctest.Wait()
		closed := make(chan error, 1)
		go func() { closed <- c.Close() }()
		time.Sleep(time.Second)
		select {
		case <-closed:
			t.Error("Close did not wait for the drop")
		default:
		}
		close(release)
		synctest.Wait()
		if err := <-closed; err != nil || !dropped.Load() {
			t.Errorf("Close: %v, dropped %v", err, dropped.Load())
		}
		if err := c.DropAll(t.Context()); !errors.Is(err, errClosed) {
			t.Errorf("DropAll on a closed cache: %v", err)
		}
	})

	dropBoth(t, func(t *testing.T, all bool, _ func(*Cache, ...snapformat.Hash) error) {
		_, ms := newCountingStore()
		ch := makeChunk(t, ms, 1<<10)
		dir := t.TempDir()
		c := openTestCache(t, Options{Dir: dir, MaxBytes: 1 << 20})
		dropWriteFile(t, filepath.Join(dir, dropRel(ch.hash)), ch.obj)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		err := c.Drop(ctx, []snapformat.Hash{ch.hash})
		if all {
			err = c.DropAll(ctx)
		}
		if !errors.Is(err, context.Canceled) || !strings.HasPrefix(err.Error(), "chunkcache: drop: ") {
			t.Fatalf("cancelled drop: %v", err)
		}
	})
}
