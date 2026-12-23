package node

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Real-KVM snapshots of lazily restored VMs, same gate as the snapshot tests
// (BBRAFT_TEST_KVM=1, BBRAFT_TEST_IMAGE_DIR, qemu-img and debugfs on PATH):
//
//	BBRAFT_TEST_KVM=1 BBRAFT_TEST_IMAGE_DIR=/path/to/images/out \
//	  go test ./internal/node -run TestKVMLazySnapshot -v -timeout 30m

// lazySnapKVMBigMiB is the size of the file whose chunks keep a hydration busy.
const lazySnapKVMBigMiB = 256

// lazySnapKVMSlowStore delays every chunk read, so a hydration lasts long enough
// to be snapshotted in the middle.
type lazySnapKVMSlowStore struct {
	objstore.Store
	delay time.Duration
}

func (s lazySnapKVMSlowStore) Get(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if strings.HasPrefix(key, "chunks/") {
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return s.Store.Get(ctx, key, offset, length)
}

// lazySnapKVMLog collects the node's JSON log.
type lazySnapKVMLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *lazySnapKVMLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

// lazySnapKVMWritten is the node's "snapshot written" record of one generation.
type lazySnapKVMWritten struct {
	Msg              string `json:"msg"`
	Manifest         string `json:"manifest"`
	ChunksRead       uint64 `json:"chunks_read"`
	ChunksFromSource uint64 `json:"chunks_from_source"`
}

func (l *lazySnapKVMLog) written(t *testing.T, key string) lazySnapKVMWritten {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	for line := range bytes.Lines(l.buf.Bytes()) {
		var w lazySnapKVMWritten
		if json.Unmarshal(line, &w) == nil && w.Msg == "node: snapshot written" && w.Manifest == key {
			return w
		}
	}
	t.Fatalf("no \"snapshot written\" log for %s", key)
	return lazySnapKVMWritten{}
}

// lazySnapKVMEnv is a source node with a snapshotted VM and a second node, with a
// slow store, that restores it lazily.
type lazySnapKVMEnv struct {
	src, dst *crossNode
	log      *lazySnapKVMLog
	source   *nodev1.Generation
	bigSHA   string
	id       string // the lazily restored VM on dst
}

func lazySnapKVMSetup(t *testing.T, delay time.Duration) *lazySnapKVMEnv {
	t.Helper()
	imageDir := requireKVM(t)
	store := crossNodeStore(t)
	env := &lazySnapKVMEnv{src: newCrossNode(t, imageDir, "src", 10000, store), log: &lazySnapKVMLog{}}
	slow := lazySnapKVMSlowStore{Store: store, delay: delay}
	m := newKVMManagerWith(t, imageDir, func(cfg *Config) {
		cfg.NodeID = "kvm-lazy-dst"
		cfg.MinCID, cfg.MaxCID = 20000, 20999
		cfg.Store = slow
		cfg.ChunkCacheBytes = MinLazyChunkCacheBytes
		cfg.LazyFetchParallel = 1
		cfg.ReadOrderWindow = time.Second
		cfg.Log = slog.New(slog.NewJSONHandler(env.log, nil))
	})
	env.dst = &crossNode{
		snapvmKVM: &snapvmKVM{m: m, store: &snapvmKVMStore{Store: store}, client: startNodeClient(t, &harness{mg: m})},
		name:      "dst",
	}

	lazyKVMWarmGate(t, m)
	origin := env.src.create(t)
	env.bigSHA = env.src.writeFile(t, origin, "big", lazySnapKVMBigMiB)
	env.source = env.src.snapshot(t, origin, uuid.NewV7().String(), 0, nil)

	env.id = ids.Sandbox()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	vm, err := m.CreateVM(ctx, &nodev1.CreateVMRequest{
		SandboxId: env.id, FromManifest: env.source.GetManifestKey(),
		Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 10},
	})
	if err != nil {
		t.Fatalf("lazy CreateVM: %v", err)
	}
	t.Cleanup(func() {
		dctx, dcancel := context.WithTimeout(context.Background(), time.Minute)
		defer dcancel()
		m.DeleteVM(dctx, &nodev1.DeleteVMRequest{SandboxId: env.id})
	})
	if vm.GetHydration().GetHydrated() {
		t.Fatal("the restored VM is hydrated at READY; nothing to snapshot mid-hydration")
	}
	return env
}

func (e *lazySnapKVMEnv) hydrated(t *testing.T) bool {
	t.Helper()
	vm, err := e.dst.m.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: e.id})
	if err != nil {
		t.Fatal(err)
	}
	return vm.GetHydration().GetHydrated()
}

// waitStream waits until the hydration's block-stream job runs.
func (e *lazySnapKVMEnv) waitStream(t *testing.T) {
	t.Helper()
	v := lazyVM(t, e.dst.m, e.id)
	v.mu.Lock()
	proc := v.process
	v.mu.Unlock()
	client := qmpOf(proc)
	deadline := time.Now().Add(time.Minute)
	for {
		job, found, err := findStreamJob(t.Context(), client)
		if err != nil {
			t.Fatal(err)
		}
		if found && job.Status == "running" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the stream job never ran")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (e *lazySnapKVMEnv) waitHydrated(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Minute)
	for !e.hydrated(t) {
		if time.Now().After(deadline) {
			t.Fatal("the VM never hydrated")
		}
		time.Sleep(time.Second)
	}
}

// restoreEquals restores gen eagerly on the source node and checks the files.
func (e *lazySnapKVMEnv) restoreEquals(t *testing.T, gen *nodev1.Generation, files map[string]string) {
	t.Helper()
	id := ids.Sandbox()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	if _, err := e.src.m.CreateVM(ctx, &nodev1.CreateVMRequest{
		SandboxId: id, FromManifest: gen.GetManifestKey(), Eager: true,
		Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 10},
	}); err != nil {
		t.Fatalf("eager restore of %s: %v", gen.GetManifestKey(), err)
	}
	defer func() {
		if _, err := e.src.m.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
			t.Errorf("DeleteVM %s: %v", id, err)
		}
	}()
	for name, want := range files {
		if got := e.src.sha(t, id, name); got != want {
			t.Errorf("%s restored from %s has sha %s, want %s", name, gen.GetManifestKey(), got, want)
		}
	}
}

// TestKVMLazySnapshotMidHydration: a VM snapshotted while its stream runs
// restores byte-identical, both incrementally and by a full scan (which takes
// the untouched chunks from the source manifest, so it proves the allocation
// depths of the live graph), and the stream then finishes.
func TestKVMLazySnapshotMidHydration(t *testing.T) {
	env := lazySnapKVMSetup(t, 500*time.Millisecond)
	own := env.dst.writeFile(t, env.id, "own", 8)
	files := map[string]string{"big": env.bigSHA, "own": own}
	env.waitStream(t)
	chain := uuid.NewV7().String()

	incremental := env.dst.snapshot(t, env.id, chain, 0, nil)
	if env.hydrated(t) {
		t.Fatal("hydrated before the first snapshot finished: make the store slower")
	}
	env.waitStream(t) // the stream restarted after the cut

	if err := env.dst.m.store.SetFullScanNext(env.id); err != nil {
		t.Fatal(err)
	}
	full := env.dst.snapshot(t, env.id, chain, 1, nil)
	w := env.log.written(t, full.GetManifestKey())
	t.Logf("full scan mid-hydration: %d chunks, %d read, %d from the source, %d uploaded",
		full.GetChunks(), w.ChunksRead, w.ChunksFromSource, full.GetChunksUploaded())
	if w.ChunksFromSource == 0 {
		t.Error("the full scan took nothing from the source manifest")
	}
	// The base image's data is not the sandbox's: a wrong depth would list it.
	if full.GetChunks() > incremental.GetChunks()+8 {
		t.Errorf("the full scan lists %d chunks, the incremental generation %d", full.GetChunks(), incremental.GetChunks())
	}

	env.waitHydrated(t)
	if got := env.dst.sha(t, env.id, "big"); got != env.bigSHA {
		t.Errorf("big after hydration has sha %s, want %s", got, env.bigSHA)
	}
	env.restoreEquals(t, incremental, files)
	env.restoreEquals(t, full, files)
}

// TestKVMLazySnapshotAfterHydration: block-stream's copies do not dirty the
// bitmap, so the first snapshot after hydration reads and uploads only what
// the guest wrote.
func TestKVMLazySnapshotAfterHydration(t *testing.T) {
	// Slow enough that the restore is still hydrating at READY (lazy, not
	// eager); a local Garage with no delay finishes 86 chunks during boot.
	env := lazySnapKVMSetup(t, 500*time.Millisecond)
	env.waitHydrated(t)
	own := env.dst.writeFile(t, env.id, "own", 8)

	gen := env.dst.snapshot(t, env.id, uuid.NewV7().String(), 0, nil)
	w := env.log.written(t, gen.GetManifestKey())
	t.Logf("first snapshot after hydration: %d chunks listed, %d read, %d uploaded", gen.GetChunks(), w.ChunksRead, gen.GetChunksUploaded())
	// The big file alone is 64 chunks; the guest wrote 8 MiB, its logs and
	// file system metadata.
	const bigChunks = lazySnapKVMBigMiB / 4
	if gen.GetChunksUploaded() >= bigChunks/2 || w.ChunksRead >= bigChunks {
		t.Errorf("read %d and uploaded %d chunks; want only the guest's writes", w.ChunksRead, gen.GetChunksUploaded())
	}
	env.restoreEquals(t, gen, map[string]string{"big": env.bigSHA, "own": own})
}

// TestKVMLazySnapshotStopped: a VM stopped before it hydrated is snapshotted
// in a maintenance session over its lazy layer and restores byte-identical.
func TestKVMLazySnapshotStopped(t *testing.T) {
	env := lazySnapKVMSetup(t, 500*time.Millisecond)
	own := env.dst.writeFile(t, env.id, "own", 8)
	bitmapKVMStop(t, env.dst.m, env.id)
	if env.hydrated(t) {
		t.Fatal("hydrated before the stop: make the store slower")
	}
	if err := env.dst.m.store.SetFullScanNext(env.id); err != nil {
		t.Fatal(err)
	}
	gen := env.dst.snapshot(t, env.id, uuid.NewV7().String(), 0, nil)
	w := env.log.written(t, gen.GetManifestKey())
	t.Logf("stopped, mid-hydration: %d chunks, %d read, %d from the source", gen.GetChunks(), w.ChunksRead, w.ChunksFromSource)
	if w.ChunksFromSource == 0 {
		t.Error("the full scan took nothing from the source manifest")
	}
	env.restoreEquals(t, gen, map[string]string{"big": env.bigSHA, "own": own})
}
