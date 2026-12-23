package node

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

const dropEpochName = "chunk-epoch.json"

// dropNode is a node whose chunk directory holds files put there by the test.
type dropNode struct {
	m       *Manager
	dataDir string
}

// dropCached is the configuration of a node with a store and a cache.
func dropCached(cfg *Config) {
	cfg.Store = memstore.New()
	cfg.ChunkCacheBytes = 1 << 20
}

func dropSetup(t *testing.T, configure func(*Config)) *dropNode {
	t.Helper()
	h := newHarness(t, harnessOptions{configure: configure})
	return &dropNode{m: h.mg, dataDir: h.dataDir}
}

// reopen starts a new Manager on the same directory. configure, if not nil,
// changes the configuration of the one before.
func (n *dropNode) reopen(t *testing.T, configure func(*Config)) error {
	t.Helper()
	if err := n.m.Shutdown(t.Context()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	cfg := n.m.cfg
	if configure != nil {
		configure(&cfg)
	}
	m, err := New(t.Context(), cfg)
	if err != nil {
		return err
	}
	n.m = m
	t.Cleanup(func() {
		if err := m.Shutdown(context.Background()); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	return nil
}

func (n *dropNode) mustReopen(t *testing.T, configure func(*Config)) {
	t.Helper()
	if err := n.reopen(t, configure); err != nil {
		t.Fatalf("New: %v", err)
	}
}

func dropHash(name string) []byte {
	h := snapformat.HashChunk([]byte(name))
	return h[:]
}

func (n *dropNode) path(name string) string {
	hex := snapformat.HashChunk([]byte(name)).String()
	return filepath.Join(n.dataDir, "chunks", hex[:2], hex)
}

// plant writes files in the place of cached chunks.
func (n *dropNode) plant(t *testing.T, names ...string) {
	t.Helper()
	for _, name := range names {
		if err := os.MkdirAll(filepath.Dir(n.path(name)), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(n.path(name), []byte(name), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func (n *dropNode) has(t *testing.T, name string) bool {
	t.Helper()
	_, err := os.Lstat(n.path(name))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	return err == nil
}

// wantEpoch checks Info and, by the store's own reader, the file.
func (n *dropNode) wantEpoch(t *testing.T, want uint64) {
	t.Helper()
	info, err := n.m.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	recorded, err := n.m.store.ReadChunkEpoch()
	if err != nil {
		t.Fatalf("ReadChunkEpoch: %v", err)
	}
	if info.GetCacheEpoch() != want || recorded != want {
		t.Fatalf("epoch: Info %d, file %d, want %d", info.GetCacheEpoch(), recorded, want)
	}
}

// drop calls DropChunks; no names means all.
func (n *dropNode) drop(ctx context.Context, epoch uint64, names ...string) (uint64, error) {
	req := &nodev1.DropChunksRequest{Epoch: epoch, All: len(names) == 0}
	for _, name := range names {
		req.Hashes = append(req.Hashes, dropHash(name))
	}
	resp, err := n.m.DropChunks(ctx, req)
	return resp.GetEpoch(), err
}

func (n *dropNode) mustDrop(t *testing.T, want, epoch uint64, names ...string) {
	t.Helper()
	if got, err := n.drop(t.Context(), epoch, names...); err != nil || got != want {
		t.Fatalf("DropChunks(%d, %q) = %d, %v; want %d", epoch, names, got, err, want)
	}
}

// TestDropChunksEpochs walks the contract's rules, with and without a store,
// across restarts.
func TestDropChunksEpochs(t *testing.T) {
	for name, configure := range map[string]func(*Config){"cache": dropCached, "no store": nil} {
		t.Run(name, func(t *testing.T) {
			n := dropSetup(t, configure)
			n.wantEpoch(t, 0)
			n.plant(t, "a", "b", "c")

			n.mustDrop(t, 1, 1, "a")
			if n.has(t, "a") || !n.has(t, "b") {
				t.Fatal("epoch 1 must remove a and nothing else")
			}
			n.wantEpoch(t, 1)
			// Not newer: nothing happens, with all too.
			n.mustDrop(t, 1, 1, "b")
			n.mustDrop(t, 1, 1)
			// One was missed: only all may close the gap.
			n.mustDrop(t, 1, 3, "b")
			if !n.has(t, "b") || !n.has(t, "c") {
				t.Fatal("a repeated or too new epoch removed chunks")
			}
			n.wantEpoch(t, 1)

			n.mustReopen(t, nil)
			n.wantEpoch(t, 1)
			n.mustDrop(t, 7, 7)
			if n.has(t, "b") || n.has(t, "c") {
				t.Fatal("all left chunks")
			}
			n.mustReopen(t, nil)
			n.wantEpoch(t, 7)
			n.mustDrop(t, 8, 8, "never cached")
			n.wantEpoch(t, 8)
		})
	}
}

// TestDropChunksInvalid: a bad request changes nothing.
func TestDropChunksInvalid(t *testing.T) {
	n := dropSetup(t, dropCached)
	n.plant(t, "a")
	tooMany := make([][]byte, maxDropHashes+1)
	for i := range tooMany {
		tooMany[i] = dropHash("a")
	}
	for name, req := range map[string]*nodev1.DropChunksRequest{
		"no epoch":          {Hashes: [][]byte{dropHash("a")}},
		"no epoch, all":     {All: true},
		"hashes and all":    {Epoch: 1, All: true, Hashes: [][]byte{dropHash("a")}},
		"short hash":        {Epoch: 1, Hashes: [][]byte{dropHash("a"), dropHash("a")[:31]}},
		"long hash":         {Epoch: 1, Hashes: [][]byte{append(dropHash("a"), 0)}},
		"empty hash":        {Epoch: 1, Hashes: [][]byte{nil}},
		"over 65536 hashes": {Epoch: 1, Hashes: tooMany},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := n.m.DropChunks(t.Context(), req)
			sessionWantCode(t, err, codes.InvalidArgument)
		})
	}
	if !n.has(t, "a") {
		t.Error("an invalid request removed a chunk")
	}
	n.wantEpoch(t, 0)
}

// dropSteps counts the durable steps of a drop, removal and epoch, and ends it
// before one of them, as a crash does.
type dropSteps struct {
	armed atomic.Bool
	left  atomic.Int64
}

var errDropCrash = errors.New("crashed")

func (s *dropSteps) next() error {
	if s.armed.Load() && s.left.Add(-1) < 0 {
		return errDropCrash
	}
	return nil
}

func (s *dropSteps) configure(cfg *Config) {
	dropCached(cfg)
	syncDir := func(root *os.Root, name string) error {
		if err := s.next(); err != nil {
			return err
		}
		d, err := root.Open(name)
		if err != nil {
			return err
		}
		return errors.Join(d.Sync(), d.Close())
	}
	cfg.chunkOps.SyncDir = syncDir
	cfg.chunkOps.RemoveAll = func(root *os.Root, name string) error {
		if err := s.next(); err != nil {
			return err
		}
		return root.RemoveAll(name)
	}
	cfg.snapshotOptions = storage.SnapshotOptions{
		SyncDir:  syncDir,
		SyncFile: func(f *os.File) error { return errors.Join(s.next(), f.Sync()) },
		Rename: func(root *os.Root, old, new string) error {
			if err := s.next(); err != nil {
				return err
			}
			return root.Rename(old, new)
		},
	}
}

// TestDropChunksCrash ends a drop before each of its steps. The epoch never
// says more than what is gone, also after a restart, and the call repeated
// then does the work.
func TestDropChunksCrash(t *testing.T) {
	for _, names := range [][]string{{"a", "b"}, nil} {
		name := "all"
		if names != nil {
			name = "hashes"
		}
		t.Run(name, func(t *testing.T) {
			for step := int64(0); ; step++ {
				s := &dropSteps{}
				n := dropSetup(t, s.configure)
				n.plant(t, "a", "b")
				s.left.Store(step)
				s.armed.Store(true)
				_, err := n.drop(t.Context(), 1, names...)
				s.armed.Store(false)
				if err == nil {
					// a, b, their shards, tmp, the root; file, rename, directory.
					if step < 7 {
						t.Fatalf("the drop has only %d steps", step)
					}
					n.wantEpoch(t, 1)
					return
				}
				sessionWantCode(t, err, codes.Internal)
				if got := n.m.drops.recorded(); got != 0 {
					t.Fatalf("step %d: epoch %d after a failed drop", step, got)
				}
				n.mustReopen(t, nil)
				if got := n.m.drops.recorded(); got != 0 && (n.has(t, "a") || n.has(t, "b")) {
					t.Fatalf("step %d: epoch %d after the restart, but chunks are left", step, got)
				}
				n.mustDrop(t, 1, 1, names...)
				n.wantEpoch(t, 1)
				if n.has(t, "a") || n.has(t, "b") {
					t.Fatalf("step %d: chunks are left at epoch 1", step)
				}
			}
		})
	}
}

// TestDropChunksEpochLast: the epoch file is written after the last step of the
// removal, the sync of the cache's root.
func TestDropChunksEpochLast(t *testing.T) {
	for name, names := range map[string][]string{"hashes": {"a"}, "all": nil} {
		t.Run(name, func(t *testing.T) {
			var ops []string
			syncDir := func(kind string) func(*os.Root, string) error {
				return func(root *os.Root, name string) error {
					ops = append(ops, kind+" sync "+name)
					d, err := root.Open(name)
					if err != nil {
						return err
					}
					return errors.Join(d.Sync(), d.Close())
				}
			}
			n := dropSetup(t, func(cfg *Config) {
				dropCached(cfg)
				cfg.chunkOps.SyncDir = syncDir("cache")
				cfg.chunkOps.RemoveAll = func(root *os.Root, name string) error {
					ops = append(ops, "cache remove "+name)
					return root.RemoveAll(name)
				}
				cfg.snapshotOptions = storage.SnapshotOptions{
					SyncDir:  syncDir("epoch"),
					SyncFile: func(f *os.File) error { ops = append(ops, "epoch sync file"); return f.Sync() },
					Rename: func(root *os.Root, old, new string) error {
						ops = append(ops, "epoch rename "+new)
						return root.Rename(old, new)
					},
				}
			})
			n.plant(t, "a")
			ops = nil
			n.mustDrop(t, 1, 1, names...)
			want := []string{"cache sync .", "epoch sync file", "epoch rename " + dropEpochName, "epoch sync ."}
			if len(ops) <= len(want) || !slices.Equal(ops[len(ops)-len(want):], want) {
				t.Fatalf("operations %q, want them to end with %q", ops, want)
			}
			for _, o := range ops[:len(ops)-len(want)] {
				if strings.HasPrefix(o, "epoch") {
					t.Errorf("%q before the removal is durable", o)
				}
			}
		})
	}
}

// TestDropChunksFailedRemoval: one step of the removal fails and everything
// after it would work. The epoch stays, also across a restart.
func TestDropChunksFailedRemoval(t *testing.T) {
	failed := errors.New("no removal")
	for name, fail := range map[string]func(cfg *Config, armed *atomic.Bool){
		"unlink": func(cfg *Config, armed *atomic.Bool) {
			cfg.chunkOps.RemoveAll = func(root *os.Root, name string) error {
				if armed.CompareAndSwap(true, false) {
					return failed
				}
				return root.RemoveAll(name)
			}
		},
		"sync": func(cfg *Config, armed *atomic.Bool) {
			cfg.chunkOps.SyncDir = func(*os.Root, string) error {
				if armed.CompareAndSwap(true, false) {
					return failed
				}
				return nil
			}
		},
	} {
		for _, names := range [][]string{{"a"}, nil} {
			t.Run(name+" "+strings.Join(names, ""), func(t *testing.T) {
				var armed atomic.Bool
				n := dropSetup(t, func(cfg *Config) { dropCached(cfg); fail(cfg, &armed) })
				n.mustDrop(t, 4, 4)
				n.plant(t, "a")
				armed.Store(true)
				_, err := n.drop(t.Context(), 5, names...)
				sessionWantCode(t, err, codes.Internal)
				n.wantEpoch(t, 4)
				n.mustReopen(t, nil)
				n.wantEpoch(t, 4)
				n.mustDrop(t, 5, 5, names...)
				n.wantEpoch(t, 5)
				if n.has(t, "a") {
					t.Fatal("the repeated drop left the chunk")
				}
			})
		}
	}
}

// TestDropChunksSerialized: a call waits for the one that runs, bounded by its
// own context, and then sees its epoch.
func TestDropChunksSerialized(t *testing.T) {
	reached, release := make(chan struct{}), make(chan struct{})
	free := sync.OnceFunc(func() { close(release) })
	var removals atomic.Int64
	n := dropSetup(t, func(cfg *Config) {
		dropCached(cfg)
		cfg.chunkOps.RemoveAll = func(root *os.Root, name string) error {
			if removals.Add(1) == 1 {
				close(reached)
				<-release
			}
			return root.RemoveAll(name)
		}
	})
	t.Cleanup(free)
	n.plant(t, "a", "b")
	type answer struct {
		epoch uint64
		err   error
	}
	call := func(epoch uint64, names ...string) chan answer {
		done := make(chan answer, 1)
		go func() {
			got, err := n.drop(t.Context(), epoch, names...)
			done <- answer{got, err}
		}()
		return done
	}
	first := call(1, "a")
	<-reached
	same := call(1, "a")

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	_, err := n.drop(ctx, 2, "b")
	sessionWantCode(t, err, codes.DeadlineExceeded)
	if !n.has(t, "b") {
		t.Fatal("a second call removed chunks while the first ran")
	}
	if got := n.m.drops.recorded(); got != 0 {
		t.Fatalf("epoch %d before the removal is done", got)
	}
	free()
	for name, done := range map[string]chan answer{"first": first, "same": same} {
		if a := <-done; a.err != nil || a.epoch != 1 {
			t.Fatalf("%s call = %d, %v; want 1", name, a.epoch, a.err)
		}
	}
	if got := removals.Load(); got != 1 {
		t.Fatalf("%d removals for one epoch asked twice, want 1", got)
	}
	if a := <-call(2, "b"); a.err != nil || a.epoch != 2 || n.has(t, "b") {
		t.Fatalf("next call = %d, %v; want 2", a.epoch, a.err)
	}
	n.wantEpoch(t, 2)
}

// TestDropChunksShutdown: a shutdown waits for the removal and for the epoch
// that belongs to it; later calls are refused.
func TestDropChunksShutdown(t *testing.T) {
	reached, release := make(chan struct{}), make(chan struct{})
	free := sync.OnceFunc(func() { close(release) })
	var once sync.Once
	n := dropSetup(t, func(cfg *Config) {
		dropCached(cfg)
		cfg.chunkOps.RemoveAll = func(root *os.Root, name string) error {
			once.Do(func() { close(reached); <-release })
			return root.RemoveAll(name)
		}
	})
	t.Cleanup(free)
	n.plant(t, "a")
	dropped := make(chan error, 1)
	go func() {
		_, err := n.drop(t.Context(), 1, "a")
		dropped <- err
	}()
	<-reached
	stopped := make(chan error, 1)
	go func() { stopped <- n.m.Shutdown(context.Background()) }()
	select {
	case err := <-stopped:
		t.Fatalf("Shutdown = %v while a drop runs", err)
	case <-time.After(100 * time.Millisecond):
	}
	free()
	if err := <-dropped; err != nil {
		t.Fatalf("DropChunks: %v", err)
	}
	if err := <-stopped; err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	_, err := n.drop(t.Context(), 2, "a")
	sessionWantCode(t, err, codes.Unavailable)
	n.mustReopen(t, nil)
	n.wantEpoch(t, 1)
}

// TestDropChunksUnreadableEpoch: with an epoch file nobody can read, the cache
// goes as a whole before the node says 0. Without a file, as after an upgrade,
// it stays.
func TestDropChunksUnreadableEpoch(t *testing.T) {
	write := func(content string) func(t *testing.T, name string) {
		return func(t *testing.T, name string) {
			if err := os.WriteFile(name, []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	for name, damage := range map[string]func(t *testing.T, name string){
		"empty":          write(""),
		"not JSON":       write("5"),
		"unknown member": write(`{"version":1,"epoch":5,"more":1}`),
		"no epoch":       write(`{"version":1}`),
		"newer version":  write(`{"version":2,"epoch":5}`),
		"too long":       write(`{"version":1,"epoch":5}` + strings.Repeat(" ", 4<<10)),
		"symlink": func(t *testing.T, name string) {
			target := filepath.Join(filepath.Dir(name), "target")
			write(`{"version":1,"epoch":5}`)(t, target)
			if err := os.Remove(name); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink("target", name); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			n := dropSetup(t, dropCached)
			n.mustDrop(t, 5, 5)
			n.plant(t, "a")
			damage(t, filepath.Join(n.dataDir, dropEpochName))

			// The drop fails: the node does not start, and changes no epoch.
			failed := errors.New("no removal")
			err := n.reopen(t, func(cfg *Config) {
				cfg.chunkOps.RemoveAll = func(*os.Root, string) error { return failed }
			})
			if !errors.Is(err, failed) {
				t.Fatalf("New with a failing drop: %v", err)
			}
			if !n.has(t, "a") {
				t.Fatal("the failing drop removed the chunk")
			}

			var logs bytes.Buffer
			n.mustReopen(t, func(cfg *Config) {
				cfg.chunkOps.RemoveAll = nil
				cfg.Log = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelError}))
			})
			if n.has(t, "a") || n.m.chunks.Size() != 0 {
				t.Fatal("the cache was kept without knowing its epoch")
			}
			n.wantEpoch(t, 0)
			if got := strings.Count(logs.String(), "epoch is unreadable"); got != 1 {
				t.Fatalf("%d errors logged, want 1: %s", got, logs.String())
			}
		})
	}
	t.Run("missing", func(t *testing.T) {
		n := dropSetup(t, dropCached)
		n.plant(t, "a")
		n.mustReopen(t, nil)
		if !n.has(t, "a") {
			t.Fatal("a missing file dropped the cache")
		}
		n.wantEpoch(t, 0)
	})
}
