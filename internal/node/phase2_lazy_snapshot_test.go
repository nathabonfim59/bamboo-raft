package node

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"iter"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/node/nbd"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// TestSandboxDepths: the allocation depths that are the sandbox's, per graph.
// The lazy layer shifts the base one deeper and counts as the sandbox's.
func TestSandboxDepths(t *testing.T) {
	tests := []struct {
		name               string
		live, lazy         bool
		maxDepth, lazyLoad uint32
	}{
		{name: "live", live: true, maxDepth: 2},
		{name: "stopped", maxDepth: 1},
		{name: "live, hydrating", live: true, lazy: true, maxDepth: 3, lazyLoad: 3},
		{name: "stopped, hydrating", lazy: true, maxDepth: 2, lazyLoad: 2},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if maxDepth, lazyDepth := sandboxDepths(tc.live, tc.lazy); maxDepth != tc.maxDepth || lazyDepth != tc.lazyLoad {
				t.Errorf("sandboxDepths(%t, %t) = %d, %d; want %d, %d", tc.live, tc.lazy, maxDepth, lazyDepth, tc.maxDepth, tc.lazyLoad)
			}
		})
	}
}

// TestWholeChunks: only chunks every byte of which is at the wanted depth are
// yielded, across split extents, up to a short last chunk.
func TestWholeChunks(t *testing.T) {
	const c = snapformat.ChunkSize
	ext := func(off, n uint64, depth uint32) nbd.Extent { return nbd.Extent{Offset: off, Length: n, Flags: depth} }
	tests := []struct {
		name    string
		size    uint64
		extents []nbd.Extent
		want    []uint64
	}{
		{"whole disk", 3 * c, []nbd.Extent{ext(0, 3*c, 3)}, []uint64{0, 1, 2}},
		{"one cluster written in chunk 1", 3 * c, []nbd.Extent{ext(0, c+c/2, 3), ext(c+c/2, c/2, 2), ext(2*c, c, 3)}, []uint64{0, 2}},
		{"adjacent extents join", 2 * c, []nbd.Extent{ext(0, c/2, 3), ext(c/2, c, 3), ext(c+c/2, c/2, 3)}, []uint64{0, 1}},
		{"run starting inside a chunk", 3 * c, []nbd.Extent{ext(0, c/2, 4), ext(c/2, 2*c+c/2, 3)}, []uint64{1, 2}},
		{"short last chunk", c + 4096, []nbd.Extent{ext(0, c+4096, 3)}, []uint64{0, 1}},
		{"other depths", 2 * c, []nbd.Extent{ext(0, c, 2), ext(c, c, 4)}, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			seq := iter.Seq2[nbd.Extent, error](func(yield func(nbd.Extent, error) bool) {
				for _, e := range tc.extents {
					if !yield(e, nil) {
						return
					}
				}
			})
			var got []uint64
			for i, err := range wholeChunks(seq, tc.size, 3) {
				if err != nil {
					t.Fatal(err)
				}
				got = append(got, i)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("chunks %v, want %v", got, tc.want)
			}
		})
	}
}

// lazySnapQMP is lazyFakeQMP with block-job-cancel. It counts block-stream
// calls made while a job exists and, with log set, adds the commands that
// change the stream to a fake QMP server's command log.
type lazySnapQMP struct {
	*lazyFakeQMP
	log *fakeQMPServer
	// completes: the job finishes just before the cancel reaches it.
	completes bool

	cancelled atomic.Int64 // the attempt block-job-cancel ended
	active    atomic.Bool
	overlaps  atomic.Int64
}

func newLazySnapQMP(completes bool) *lazySnapQMP {
	q := &lazySnapQMP{completes: completes}
	q.lazyFakeQMP = &lazyFakeQMP{script: func(attempt, _ int) (streamJob, bool) {
		switch {
		case int64(attempt) != q.cancelled.Load():
			return streamJob{Status: "running"}, true
		case q.completes:
			return streamJob{Status: "concluded"}, true
		}
		return streamJob{Status: "concluded", Error: "Operation canceled"}, true
	}}
	return q
}

func (q *lazySnapQMP) Execute(ctx context.Context, cmd string, args, result any) error {
	switch cmd {
	case "block-stream":
		if q.active.Swap(true) {
			q.overlaps.Add(1)
		}
	case "job-dismiss":
		q.active.Store(false)
	}
	if q.log != nil && (cmd == "block-stream" || cmd == "block-job-cancel" || cmd == "job-dismiss" || cmd == "blockdev-del") {
		q.log.mu.Lock()
		q.log.p2.cmds = append(q.log.p2.cmds, "stream:"+cmd)
		q.log.mu.Unlock()
	}
	if cmd == "block-job-cancel" {
		q.lazyFakeQMP.mu.Lock()
		q.cancelled.Store(int64(q.attempt))
		q.lazyFakeQMP.mu.Unlock()
		return nil
	}
	return q.lazyFakeQMP.Execute(ctx, cmd, args, result)
}

// TestSnapshotVMDuringHydration: a live cut of a VM whose stream runs cancels
// the job and waits it out before the cut, reads the export with the lazy
// layer's depths, takes the untouched chunks from the source manifest, and
// starts the stream again only after the cut's teardown; never two jobs. A
// job that completes during the pause hydrates the VM: the cut sees the plain
// graph and nothing restarts.
func TestSnapshotVMDuringHydration(t *testing.T) {
	for _, completes := range []bool{false, true} {
		name := "stream cancelled"
		if completes {
			name = "stream completes during the pause"
		}
		t.Run(name, func(t *testing.T) {
			env := snapvmSetup(t, nil)
			q := newLazySnapQMP(completes)
			q.log = env.srv
			unit := lazyUnit(t, lazyUnitOptions{dataChunks: []uint64{0, 1, 2}})
			v := lazyVM(t, env.h.mg, env.id)
			v.mu.Lock()
			v.lazy = unit.lz
			v.mu.Unlock()
			env.h.mg.lazyQMP = func(VMProcess) lazyQMP { return q }
			env.disk.allocated = []uint64{0, 1, 2, 7}
			env.disk.unchanged = []uint64{1, 2}
			var opts cutDiskOptions
			env.h.mg.openCutDisk = func(_ context.Context, o cutDiskOptions) (cutDisk, error) {
				opts = o
				return env.disk, nil
			}
			dir, err := os.Open(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer dir.Close()
			if _, err := unit.lz.listen(dir, env.h.mg.lazyAllow(v)); err != nil {
				t.Fatal(err)
			}
			sock := filepath.Join(dir.Name(), storage.LazySocketName)
			unit.lz.started(q)
			lazyWait(t, "the stream to start", func() bool { return q.count("block-stream") == 1 })
			env.resetCmds()

			gen, err := env.snapshot(t, 0, uuid.NewV7().String(), nil)
			if err != nil {
				t.Fatalf("SnapshotVM during hydration: %v", err)
			}
			if !completes {
				lazyWait(t, "the stream to restart", func() bool { return q.count("block-stream") == 2 })
			}
			cmds := env.srv.p2Commands()
			order := []string{"stream:block-job-cancel", "stream:job-dismiss", "add-fd", "transaction", "block-export-del", "block-dirty-bitmap-remove"}
			if !completes {
				order = append(order, "stream:block-stream")
			}
			at := -1
			for _, c := range order {
				i := slices.Index(cmds[at+1:], c)
				if i < 0 {
					t.Fatalf("command %q missing or out of order in %q", c, cmds)
				}
				at += i + 1
			}
			if n := q.overlaps.Load(); n != 0 {
				t.Errorf("%d block-stream calls while a job existed", n)
			}
			if completes {
				if !unit.lz.isHydrated() {
					t.Error("a stream that completed during the pause did not hydrate the VM")
				}
				// The whole completion ran: state, callback and export.
				if st := unit.lastPersisted(); st == nil || !st.Hydrated || st.HydratedAtUnixMs == 0 {
					t.Errorf("persisted state %+v; want hydrated", st)
				}
				unit.mu.Lock()
				at := unit.hydratedAt
				unit.mu.Unlock()
				if at == 0 {
					t.Error("the Hydrated callback did not run")
				}
				if _, err := os.Lstat(sock); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("export socket after completion: %v; want it removed", err)
				}
				if opts.MaxDepth != 2 || opts.LazyDepth != 0 {
					t.Errorf("depths %d/%d, want 2/0 (no lazy layer left)", opts.MaxDepth, opts.LazyDepth)
				}
				if env.disk.reads.Load() != 4 || gen.GetChunks() != 4 {
					t.Errorf("read %d chunks, generation %+v; want all 4 read", env.disk.reads.Load(), gen)
				}
				if n := q.count("block-stream"); n != 1 {
					t.Errorf("block-stream ran %d times, want 1", n)
				}
				return
			}
			if unit.lz.isHydrated() {
				t.Error("a cancelled stream hydrated the VM")
			}
			if opts.MaxDepth != 3 || opts.LazyDepth != 3 {
				t.Errorf("depths %d/%d, want 3/3", opts.MaxDepth, opts.LazyDepth)
			}
			if env.disk.reads.Load() != 2 || gen.GetChunks() != 4 {
				t.Errorf("read %d chunks, generation %+v; want 4 entries, 2 of them from the source", env.disk.reads.Load(), gen)
			}
		})
	}
}

// TestLazyPauseBeforeStream: a pause during the read-order window has no job
// to cancel, and no job starts while it is held even once the window ends.
func TestLazyPauseBeforeStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := lazyUnit(t, lazyUnitOptions{window: 30 * time.Second})
		q := newLazySnapQMP(false)
		env.lz.started(q)
		resume, hydrated, err := env.lz.pauseStream(t.Context(), q)
		if err != nil || hydrated {
			t.Fatalf("pauseStream = %t, %v", hydrated, err)
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		if n := q.count("block-stream") + q.count("block-job-cancel"); n != 0 {
			t.Fatalf("%d stream commands while paused in the window", n)
		}
		resume(nil)
		synctest.Wait()
		if n := q.count("block-stream"); n != 1 {
			t.Fatalf("block-stream after resume ran %d times, want 1", n)
		}
		env.lz.close(false)
	})
}

// TestLazyResumeBlockedByCut: while a cut that could not be torn down is
// still attached, the stream does not start again; it does once it is gone.
func TestLazyResumeBlockedByCut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := lazyUnit(t, lazyUnitOptions{})
		q := newLazySnapQMP(false)
		env.lz.started(q)
		synctest.Wait()
		resume, hydrated, err := env.lz.pauseStream(t.Context(), q)
		if err != nil || hydrated {
			t.Fatalf("pauseStream = %t, %v", hydrated, err)
		}
		var gone atomic.Bool
		resume(func(context.Context) error {
			if !gone.Load() {
				return errors.New("fleece still there")
			}
			return nil
		})
		time.Sleep(5 * time.Minute)
		synctest.Wait()
		if n := q.count("block-stream"); n != 1 {
			t.Fatalf("block-stream ran %d times with the cut attached, want 1", n)
		}
		gone.Store(true)
		time.Sleep(streamBackoffMax)
		synctest.Wait()
		if n := q.count("block-stream"); n != 2 {
			t.Fatalf("block-stream ran %d times once the cut was gone, want 2", n)
		}
		env.lz.close(false)
	})
}

// snapStoppedHydrating restores a VM lazily (source data chunks 0..2) and
// stops it before it hydrates, so a maintenance session continues it through
// resumeLazy. The returned env models the STOPPED cut on the maintenance QMP.
func snapStoppedHydrating(t *testing.T) (*snapvmStoppedEnv, *snapformat.Manifest) {
	t.Helper()
	lazyEnv := lazySetup(t, nil)
	key, man := lazyEnv.manifest(t, 1, map[uint64][]byte{0: restoreChunkData(1), 1: restoreChunkData(2), 2: restoreChunkData(3)}, nil, nil)
	if _, err := lazyEnv.restore(t.Context(), maintTestID, key, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := lazyEnv.h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: maintTestID, GraceSeconds: 1}); err != nil {
		t.Fatalf("StopVM: %v", err)
	}
	env := &snapvmStoppedEnv{
		h: lazyEnv.h, ml: lazyEnv.launch, fq: lazyEnv.qmp, store: lazyEnv.store,
		disk: &snapvmDisk{size: uint64(defaultTestBaseGiB) << 30},
	}
	healthy := bitmapHealthy()
	env.fq.mu.Lock()
	env.fq.bitmap = &healthy
	env.fq.hook = env.hook
	env.fq.mu.Unlock()
	return env, man
}

// TestSnapshotVMStoppedHydrating: a STOPPED VM that is not hydrated is read in
// a maintenance session that renders the lazy layer over a fresh 0600 export
// serving the source, with the stopped lazy depths and the untouched chunks
// taken from the source; nothing streams, and the export closes (the state
// kept, not hydrated) once the session is over.
func TestSnapshotVMStoppedHydrating(t *testing.T) {
	env, man := snapStoppedHydrating(t)
	env.disk.allocated = []uint64{0, 1, 2}
	env.disk.unchanged = []uint64{0, 2}
	env.disk.content = map[uint64]byte{1: 9}
	if err := env.h.mg.store.SetFullScanNext(maintTestID); err != nil {
		t.Fatal(err)
	}
	v := lazyVM(t, env.h.mg, maintTestID)
	sock := filepath.Join(env.h.mg.store.VMDir(maintTestID), storage.LazySocketName)
	var sockMode fs.FileMode
	var opts cutDiskOptions
	var session *vmLazy
	env.h.mg.openCutDisk = func(ctx context.Context, o cutDiskOptions) (cutDisk, error) {
		opts, session = o, lazyOf(v)
		info, err := os.Lstat(sock)
		if err != nil {
			return nil, err
		}
		sockMode = info.Mode()
		// The export answers like it would to the maintenance QEMU.
		got, err := lazyReadChunk(ctx, sock, session, man, 1)
		if err != nil || !bytes.Equal(got, restoreChunkData(2)) {
			t.Errorf("export read during the session: %v (equal %t)", err, bytes.Equal(got, restoreChunkData(2)))
		}
		return env.disk, nil
	}

	gen, err := env.h.mg.SnapshotVM(t.Context(), &nodev1.SnapshotVMRequest{SandboxId: maintTestID, ChainId: uuid.NewV7().String()})
	if err != nil {
		t.Fatalf("SnapshotVM: %v", err)
	}
	if gen.GetChunks() != 3 || env.disk.reads.Load() != 1 {
		t.Errorf("generation %+v after %d reads; want 3 entries and only chunk 1 read", gen, env.disk.reads.Load())
	}
	if opts.MaxDepth != 2 || opts.LazyDepth != 2 {
		t.Errorf("depths %d/%d, want 2/2", opts.MaxDepth, opts.LazyDepth)
	}
	env.ml.mu.Lock()
	cfg := env.ml.cfgs[len(env.ml.cfgs)-1]
	env.ml.mu.Unlock()
	if cfg.Lazy == nil || cfg.Lazy.SocketPath != sock || cfg.BasePath == "" {
		t.Errorf("maintenance launch config lazy %+v base %q; want the layer on %s", cfg.Lazy, cfg.BasePath, sock)
	}
	if sockMode.Type() != fs.ModeSocket || sockMode.Perm() != 0o600 {
		t.Errorf("export socket during the session has mode %v, want a 0600 socket", sockMode)
	}
	if session == nil || session.ctx.Err() == nil {
		t.Error("the session's lazy restore is still open after it")
	}
	if _, err := os.Lstat(sock); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("export socket after the session: %v; want it removed", err)
	}
	if st, ok, err := env.h.mg.store.ReadLazyState(maintTestID); err != nil || !ok || st.Hydrated {
		t.Errorf("lazy.json %+v, %t, %v; want kept and not hydrated", st, ok, err)
	}
	if slices.Contains(env.fq.seen(), "block-stream") {
		t.Error("a maintenance session streamed")
	}
}

// TestSnapshotVMStoppedFetchFailure: a chunk the store cannot deliver during
// the session fails the snapshot with UNAVAILABLE and leaves the VM STOPPED.
// A later call that fails before it has its own lazy restore (an unreadable
// source manifest) reports that, not the earlier session's chunk.
func TestSnapshotVMStoppedFetchFailure(t *testing.T) {
	env, man := snapStoppedHydrating(t)
	v := lazyVM(t, env.h.mg, maintTestID)
	env.disk.block = true
	env.disk.entered = make(chan struct{})
	// Dirty chunk 1 makes the incremental generation read.
	env.disk.dirty = []uint64{1}
	env.h.mg.openCutDisk = func(context.Context, cutDiskOptions) (cutDisk, error) {
		session := lazyOf(v)
		go func() {
			<-env.disk.entered
			session.onFail(man.Chunks[1], errors.New("connection refused"))
		}()
		return env.disk, nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	snapshot := func() error {
		_, err := env.h.mg.SnapshotVM(ctx, &nodev1.SnapshotVMRequest{SandboxId: maintTestID, ChainId: uuid.NewV7().String()})
		return err
	}
	if err := snapshot(); status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "hydration: chunk 1") {
		t.Fatalf("SnapshotVM = %v; want UNAVAILABLE naming the chunk", err)
	}
	if vm, err := env.h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: maintTestID}); err != nil || vm.GetState() != nodev1.VMState_VM_STATE_STOPPED {
		t.Fatalf("VM after the failure: %v, %v; want STOPPED", vm.GetState(), err)
	}

	if err := os.WriteFile(filepath.Join(env.h.mg.store.VMDir(maintTestID), "lazy-manifest"), []byte("not a manifest"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := snapshot(); status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "resume lazy restore") {
		t.Errorf("SnapshotVM with an unreadable source = %v; want INTERNAL from resume lazy restore", err)
	}
}

// TestLazyPauseFindsStreamComplete: a stream that completed before the cancel
// reached it is completed by the pause itself, and the hydrator never starts
// another after the resume.
func TestLazyPauseFindsStreamComplete(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := lazyUnit(t, lazyUnitOptions{})
		q := newLazySnapQMP(true)
		env.lz.started(q)
		synctest.Wait()
		resume, hydrated, err := env.lz.pauseStream(t.Context(), q)
		if err != nil || !hydrated {
			t.Fatalf("pauseStream = %t, %v; want hydrated", hydrated, err)
		}
		if st := env.lastPersisted(); st == nil || !st.Hydrated {
			t.Fatalf("persisted state %+v; want hydrated", st)
		}
		resume(nil)
		time.Sleep(time.Hour)
		synctest.Wait()
		if n := q.count("block-stream"); n != 1 {
			t.Errorf("block-stream ran %d times, want 1", n)
		}
		if n := q.count("blockdev-del"); n != 1 {
			t.Errorf("blockdev-del ran %d times, want 1", n)
		}
		env.lz.close(false)
	})
}

// lazyCappedQMP stops answering after limit job queries (until the lazy
// restore ends), so a hydrator that spins fails the test instead of hanging
// it.
type lazyCappedQMP struct {
	*lazySnapQMP
	limit atomic.Int64
}

func (q *lazyCappedQMP) Execute(ctx context.Context, cmd string, args, result any) error {
	if cmd == "query-block-jobs" && int64(q.count(cmd)) >= q.limit.Load() {
		<-ctx.Done()
		return ctx.Err()
	}
	return q.lazySnapQMP.Execute(ctx, cmd, args, result)
}

// TestLazyHydratorWaitsForWantedGate: from the moment a cut wants the gate,
// even before it holds it, the hydrator neither starts a job nor keeps asking
// QEMU about one; the same while the cut holds it. After the resume exactly
// one new job starts.
func TestLazyHydratorWaitsForWantedGate(t *testing.T) {
	for _, tc := range []struct {
		name   string
		window time.Duration // 0: a job runs when the cut arrives
	}{
		{name: "a job runs"},
		{name: "no job yet", window: time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				env := lazyUnit(t, lazyUnitOptions{window: tc.window})
				q := &lazyCappedQMP{lazySnapQMP: newLazySnapQMP(false)}
				q.limit.Store(100)
				env.lz.started(q)
				synctest.Wait()
				starts, queries := q.count("block-stream"), q.count("query-block-jobs")

				// The cut has asked for the gate and not taken it yet.
				env.lz.gate.want()
				time.Sleep(5 * time.Second)
				synctest.Wait()
				if n := q.count("block-stream") - starts; n != 0 {
					t.Errorf("%d jobs started while a cut waited for the gate", n)
				}
				if n := q.count("query-block-jobs") - queries; n > 5 {
					t.Fatalf("%d job queries while a cut waited for the gate", n)
				}

				resume, hydrated, err := env.lz.pauseStream(t.Context(), q)
				if err != nil || hydrated {
					t.Fatalf("pauseStream = %t, %v", hydrated, err)
				}
				starts, queries = q.count("block-stream"), q.count("query-block-jobs")
				time.Sleep(5 * time.Second)
				synctest.Wait()
				if n, m := q.count("block-stream")-starts, q.count("query-block-jobs")-queries; n != 0 || m > 5 {
					t.Errorf("while paused: %d jobs started, %d job queries", n, m)
				}
				resume(nil)
				synctest.Wait()
				if n := q.count("block-stream") - starts; n != 1 {
					t.Errorf("%d jobs started after the resume, want 1", n)
				}
				env.lz.close(false)
			})
		})
	}
}

// TestStreamGateWantTwice: a second request for a gate already wanted is
// harmless, and one unwant clears it.
func TestStreamGateWantTwice(t *testing.T) {
	var g streamGate
	g.want()
	g.want()
	g.unwant()
	_, wanted := g.channels()
	select {
	case <-wanted:
		t.Error("the gate is still wanted after unwant")
	default:
	}
}
