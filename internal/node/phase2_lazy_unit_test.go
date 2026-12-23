package node

import (
	"context"
	"encoding/json/v2"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/node/lazy"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// lazyFakeQMP scripts hydration's QMP: block-stream starts a job attempt,
// query-block-jobs answers from script(attempt, poll) (found false: no
// job). The lazy node behaves like a real -blockdev node: it stays in
// query-named-block-nodes after a stream drops it from rootdisk's chain,
// until blockdev-del, which refuses it while rootdisk still uses it. A job
// that concludes without an error drops it from the chain unless keepChain.
type lazyFakeQMP struct {
	mu        sync.Mutex
	script    func(attempt, poll int) (streamJob, bool)
	keepChain bool // a concluded job leaves rootdisk backed by lazy
	streamed  bool // rootdisk is no longer backed by lazy
	deleted   bool // blockdev-del removed the lazy node
	attempt   int  // block-stream calls so far
	poll      int  // query-block-jobs since the last block-stream
	dismissed bool // the current attempt's job was dismissed
	calls     []lazyQMPCall
}

type lazyQMPCall struct {
	cmd  string
	args any
	at   time.Time
}

func (q *lazyFakeQMP) Execute(_ context.Context, cmd string, args, result any) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.calls = append(q.calls, lazyQMPCall{cmd, args, time.Now()})
	var out any
	switch cmd {
	case "block-stream":
		q.attempt++
		q.poll = 0
		q.dismissed = false
	case "query-block-jobs":
		jobs := []streamJob{}
		if q.attempt > 0 && !q.dismissed {
			q.poll++
			if j, ok := q.script(q.attempt, q.poll); ok {
				j.Device = streamJobID
				jobs = append(jobs, j)
				if j.Status == "concluded" && j.Error == "" && !q.keepChain {
					q.streamed = true
				}
			}
		}
		out = jobs
	case "query-named-block-nodes":
		nodes := []map[string]string{{"node-name": "rootdisk"}, {"node-name": "base"}}
		if !q.deleted {
			nodes = append(nodes, map[string]string{"node-name": "lazy"}, map[string]string{"node-name": "lazyfile"})
		}
		out = nodes
	case "blockdev-del":
		switch {
		case args.(map[string]string)["node-name"] != "lazy":
			return errors.New("unexpected blockdev-del " + args.(map[string]string)["node-name"])
		case q.deleted:
			return errors.New("Failed to find node with node-name='lazy'")
		case !q.streamed:
			return errors.New("Node 'lazy' is busy: node is used as backing hd of 'rootdisk'")
		}
		q.deleted = true
	case "job-dismiss":
		q.dismissed = true
	default:
		return errors.New("unexpected command " + cmd)
	}
	if result != nil && out != nil {
		raw, err := json.Marshal(out)
		if err != nil {
			return err
		}
		return json.Unmarshal(raw, result)
	}
	return nil
}

// starts returns the times of the block-stream calls and their arguments.
func (q *lazyFakeQMP) starts() ([]time.Time, []any) {
	q.mu.Lock()
	defer q.mu.Unlock()
	var at []time.Time
	var args []any
	for _, c := range q.calls {
		if c.cmd == "block-stream" {
			at = append(at, c.at)
			args = append(args, c.args)
		}
	}
	return at, args
}

func (q *lazyFakeQMP) count(cmd string) int {
	q.mu.Lock()
	defer q.mu.Unlock()
	n := 0
	for _, c := range q.calls {
		if c.cmd == cmd {
			n++
		}
	}
	return n
}

// lazyRunning is a script whose job runs forever at offset 0.
func lazyRunning(int, int) (streamJob, bool) { return streamJob{Status: "running"}, true }

// lazyGetterFake serves chunk bytes by hash; fail makes every Get fail.
type lazyGetterFake struct {
	mu   sync.Mutex
	data map[snapformat.Hash][]byte
	fail error
	gets int
}

func (g *lazyGetterFake) Get(ctx context.Context, h snapformat.Hash, _ []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.gets++
	if g.fail != nil {
		return nil, g.fail
	}
	d, ok := g.data[h]
	if !ok {
		return nil, errors.New("no such chunk")
	}
	return d, nil
}

// lazyUnitEnv is a vmLazy over an in-memory manifest with recording
// callbacks.
type lazyUnitEnv struct {
	lz     *vmLazy
	man    *snapformat.Manifest
	data   map[uint64][]byte
	getter *lazyGetterFake

	mu         sync.Mutex
	persisted  []*lazy.State
	hydratedAt int64
	failed     error
}

type lazyUnitOptions struct {
	dataChunks []uint64 // data entries (default 0..5)
	zero       []uint64
	window     time.Duration
	readahead  int
	failAfter  time.Duration
	prefetch   []uint32
	// onHydrated runs inside the Hydrated callback.
	onHydrated func()
	// onPersist runs inside the Persist callback.
	onPersist func(*lazy.State)
}

func lazyUnit(t *testing.T, o lazyUnitOptions) *lazyUnitEnv {
	t.Helper()
	if o.dataChunks == nil {
		o.dataChunks = []uint64{0, 1, 2, 3, 4, 5}
	}
	m := &snapformat.Manifest{
		Version: snapformat.Version, ChainID: uuid.NewV7().String(), Generation: 1,
		SandboxID: "bx_source00", Image: testImageID,
		DiskBytes: 1 << 30, ChunkSize: snapformat.ChunkSize, CreatedAt: time.Now(),
	}
	env := &lazyUnitEnv{man: m, data: map[uint64][]byte{}, getter: &lazyGetterFake{data: map[snapformat.Hash][]byte{}}}
	for _, i := range o.dataChunks {
		d := restoreChunkData(byte(i + 1))
		h := snapformat.HashChunk(d)
		env.data[i] = d
		env.getter.data[h] = d
		m.Chunks = append(m.Chunks, snapformat.Entry{Index: i, Hash: h})
	}
	for _, i := range o.zero {
		m.Chunks = append(m.Chunks, snapformat.Entry{Index: i, Zero: true})
	}
	slices.SortFunc(m.Chunks, func(a, b snapformat.Entry) int { return int(a.Index) - int(b.Index) })
	lz, err := newVMLazy(lazyOptions{
		ID:          "bx_lazyunit",
		ManifestKey: snapformat.ManifestKey(m.ChainID, m.Generation),
		Manifest:    m,
		Prefetch:    o.prefetch,
		BackingName: "/images/" + testImageID + "/root.qcow2",
		Getter:      env.getter,
		Parallel:    2,
		Readahead:   max(o.readahead, 1),
		FailAfter:   o.failAfter,
		Window:      o.window,
		Persist: func(st *lazy.State) error {
			env.mu.Lock()
			env.persisted = append(env.persisted, st)
			env.mu.Unlock()
			if o.onPersist != nil {
				o.onPersist(st)
			}
			return nil
		},
		Hydrated: func(at int64) {
			env.mu.Lock()
			env.hydratedAt = at
			env.mu.Unlock()
			if o.onHydrated != nil {
				o.onHydrated()
			}
		},
		Failed: func(err error) {
			env.mu.Lock()
			env.failed = err
			env.mu.Unlock()
		},
		Parent: t.Context(),
	})
	if err != nil {
		t.Fatal(err)
	}
	env.lz = lz
	t.Cleanup(func() { lz.close(false) })
	return env
}

// read reads all of data chunk idx through the export.
func (e *lazyUnitEnv) read(ctx context.Context, idx uint64) ([]byte, error) {
	p := make([]byte, e.man.ChunkLen(idx))
	err := lazyExport{e.lz}.ReadAt(ctx, p, e.lz.img.DataStart()+idx*snapformat.ChunkSize)
	return p, err
}

func (e *lazyUnitEnv) lastPersisted() *lazy.State {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.persisted) == 0 {
		return nil
	}
	return e.persisted[len(e.persisted)-1]
}

// TestLazyWindowThenStream: the read order records the guest's reads from
// the first cont until the window ends; the stream starts exactly then with
// the exact block-stream arguments, and the order is final and persisted.
func TestLazyWindowThenStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := lazyUnit(t, lazyUnitOptions{window: 30 * time.Second, readahead: 8})
		q := &lazyFakeQMP{script: lazyRunning}
		if _, err := env.read(t.Context(), 4); err != nil { // before the first cont: not recorded
			t.Fatal(err)
		}
		env.lz.started(q)
		for _, i := range []uint64{3, 1, 3} {
			got, err := env.read(t.Context(), i)
			if err != nil || !slices.Equal(got, env.data[i]) {
				t.Fatalf("read chunk %d: %v (bytes equal %t)", i, err, slices.Equal(got, env.data[i]))
			}
		}
		time.Sleep(30*time.Second - time.Millisecond)
		synctest.Wait()
		if at, _ := q.starts(); len(at) != 0 {
			t.Fatalf("block-stream before the window ended: %v", at)
		}
		if h := env.lz.hydration(); h.ReadOrderFinal || !slices.Equal(h.ReadOrder, []uint32{3, 1}) {
			t.Fatalf("hydration inside the window = %+v; want order [3 1], not final", h)
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		at, args := q.starts()
		if len(at) != 1 {
			t.Fatalf("block-stream calls at the window's end = %d, want 1", len(at))
		}
		want := map[string]any{
			"job-id": streamJobID, "device": "rootdisk", "base-node": "base",
			"backing-file": "/images/" + testImageID + "/root.qcow2", "on-error": "report", "auto-dismiss": false,
		}
		if got := args[0].(map[string]any); !maps.Equal(got, want) {
			t.Errorf("block-stream args = %v, want %v", got, want)
		}
		if _, err := env.read(t.Context(), 5); err != nil { // after the window: not recorded
			t.Fatal(err)
		}
		h := env.lz.hydration()
		if !h.ReadOrderFinal || !slices.Equal(h.ReadOrder, []uint32{3, 1}) || h.Hydrated {
			t.Errorf("hydration after the window = %+v; want final order [3 1], not hydrated", h)
		}
		if st := env.lastPersisted(); st == nil || !st.ReadOrderFinal || !slices.Equal(st.ReadOrder, []uint32{3, 1}) {
			t.Errorf("persisted state %+v; want the final order", st)
		}
	})
}

// TestLazyStreamPassedReleasesReadahead: with readahead 2 and no guest
// reads (the guest overwrote those chunks, so the stream never reads them
// through the export), the background copy stops at 2 chunks until the
// stream job's offset passes them, then goes on to the end.
func TestLazyStreamPassedReleasesReadahead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := lazyUnit(t, lazyUnitOptions{readahead: 2})
		var mu sync.Mutex
		offset := uint64(0)
		q := &lazyFakeQMP{script: func(int, int) (streamJob, bool) {
			mu.Lock()
			defer mu.Unlock()
			return streamJob{Status: "running", Offset: offset, Len: 1 << 30}, true
		}}
		env.lz.started(q)
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if got := env.lz.fetcher.Done(); got != 2 {
			t.Fatalf("chunks fetched before the stream passed any = %d, want the readahead's 2", got)
		}
		mu.Lock()
		offset = 2 * snapformat.ChunkSize
		mu.Unlock()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if got := env.lz.fetcher.Done(); got != 4 {
			t.Fatalf("chunks fetched after the stream passed 2 = %d, want 4", got)
		}
		mu.Lock()
		offset = 6 * snapformat.ChunkSize
		mu.Unlock()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if got := env.lz.fetcher.Done(); got != 6 {
			t.Fatalf("chunks fetched after the stream passed all = %d, want 6", got)
		}
	})
}

// TestLazyStreamCompletes: a concluded job without an error and no lazy
// node left mean hydrated: the job is dismissed, the state is persisted
// hydrated with a final order, the record gets the time, every chunk is
// done.
func TestLazyStreamCompletes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := lazyUnit(t, lazyUnitOptions{readahead: 8, zero: []uint64{9}})
		q := &lazyFakeQMP{script: func(_, poll int) (streamJob, bool) {
			if poll < 2 {
				return streamJob{Status: "running", Offset: 1 << 20}, true
			}
			return streamJob{Status: "concluded", Offset: 1 << 30}, true
		}}
		if h := env.lz.hydration(); h.Hydrated || h.ChunksTotal != 6 {
			t.Fatalf("hydration before = %+v; want 6 chunks, not hydrated", h)
		}
		env.lz.started(q)
		time.Sleep(3 * time.Second)
		synctest.Wait()
		h := env.lz.hydration()
		if !h.Hydrated || h.HydratedAtUnixMs == 0 || h.ChunksDone != 6 || h.ChunksTotal != 6 || !h.ReadOrderFinal {
			t.Fatalf("hydration after the job = %+v; want hydrated, 6/6, final", h)
		}
		if q.count("job-dismiss") != 1 {
			t.Errorf("job-dismiss calls = %d, want 1", q.count("job-dismiss"))
		}
		if q.count("blockdev-del") != 1 || !q.deleted {
			t.Errorf("blockdev-del calls = %d (deleted %v), want the lazy node deleted once", q.count("blockdev-del"), q.deleted)
		}
		st := env.lastPersisted()
		if st == nil || !st.Hydrated || st.HydratedAtUnixMs != h.HydratedAtUnixMs || !st.ReadOrderFinal {
			t.Errorf("persisted state %+v; want hydrated at %d with a final order", st, h.HydratedAtUnixMs)
		}
		if err := st.Check(env.man); err != nil {
			t.Errorf("persisted state does not check: %v", err)
		}
		env.mu.Lock()
		at := env.hydratedAt
		env.mu.Unlock()
		if at != h.HydratedAtUnixMs {
			t.Errorf("Hydrated callback at %d, want %d", at, h.HydratedAtUnixMs)
		}
	})
}

// TestLazyStreamRestartsWithBackoff: a job that concludes with an error is
// dismissed and restarted after 1 s, 2 s, 4 s; a concluded job whose lazy
// node is still there is a failure too.
func TestLazyStreamRestartsWithBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := lazyUnit(t, lazyUnitOptions{readahead: 8})
		q := &lazyFakeQMP{}
		q.script = func(attempt, _ int) (streamJob, bool) {
			switch attempt {
			case 1, 2:
				return streamJob{Status: "concluded", Error: "Input/output error"}, true
			case 3:
				q.keepChain = true // concluded "fine" but rootdisk still uses the layer
				return streamJob{Status: "concluded"}, true
			}
			q.keepChain = false
			return streamJob{Status: "concluded"}, true
		}
		start := time.Now()
		env.lz.started(q)
		time.Sleep(time.Minute)
		synctest.Wait()
		at, _ := q.starts()
		var got []time.Duration
		for _, a := range at {
			got = append(got, a.Sub(start))
		}
		// Each attempt fails at its first poll (1 s), then waits 1, 2, 4 s.
		want := []time.Duration{0, 2 * time.Second, 5 * time.Second, 10 * time.Second}
		if !slices.Equal(got, want) {
			t.Fatalf("block-stream at %v, want %v", got, want)
		}
		if q.count("job-dismiss") != 4 {
			t.Errorf("job-dismiss calls = %d, want 4", q.count("job-dismiss"))
		}
		if !env.lz.isHydrated() {
			t.Error("not hydrated after the fourth attempt succeeded")
		}
	})
}

// TestLazyFailedReadWaitsForQEMU: a chunk that cannot be fetched for
// FailAfter fails the VM (Failed gets "hydration: chunk <i>: <cause>") and
// its read, and any other failing read, returns only once QEMU is gone.
func TestLazyFailedReadWaitsForQEMU(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := lazyUnit(t, lazyUnitOptions{readahead: 1, failAfter: 10 * time.Second})
		env.getter.fail = errors.New("connection refused")
		gone := make(chan struct{})
		env.lz.setGone(gone)
		type result struct{ err error }
		done := make(chan result, 2)
		for _, i := range []uint64{3, 4} {
			go func() {
				_, err := env.read(t.Context(), i)
				done <- result{err}
			}()
		}
		time.Sleep(11 * time.Second)
		synctest.Wait()
		env.mu.Lock()
		failed := env.failed
		env.mu.Unlock()
		if failed == nil || !strings.HasPrefix(failed.Error(), "hydration: chunk ") || !strings.Contains(failed.Error(), "connection refused") {
			t.Fatalf("Failed got %v; want hydration: chunk <i>: ...connection refused", failed)
		}
		if f := env.lz.failure(); f == nil || f.Error() != failed.Error() {
			t.Errorf("failure() = %v, want %v", f, failed)
		}
		select {
		case r := <-done:
			t.Fatalf("a failed read returned while QEMU still runs: %v", r.err)
		default:
		}
		close(gone)
		synctest.Wait()
		for range 2 {
			select {
			case r := <-done:
				if r.err == nil {
					t.Error("a failed read returned no error")
				}
			default:
				t.Fatal("a failed read did not return once QEMU was gone")
			}
		}
	})
}

// TestLazyPersistCoalesced: lazy.json is written after fetches at most once
// per second, and the last write holds every fetched chunk.
func TestLazyPersistCoalesced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := lazyUnit(t, lazyUnitOptions{readahead: 12, dataChunks: []uint64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}})
		env.lz.started(nil)
		synctest.Wait()
		if got := env.lz.fetcher.Done(); got != 12 {
			t.Fatalf("fetched %d of 12", got)
		}
		env.mu.Lock()
		early := len(env.persisted)
		env.mu.Unlock()
		// One write for the window's end and at most one for the burst.
		if early > 2 {
			t.Errorf("%d writes within the first instant, want at most 2", early)
		}
		time.Sleep(1500 * time.Millisecond)
		synctest.Wait()
		if st := env.lastPersisted(); st == nil || st.Fetched.Count() != 12 {
			t.Fatalf("last persisted state %+v; want all 12 chunks fetched", st)
		}
		env.mu.Lock()
		total := len(env.persisted)
		env.mu.Unlock()
		if total > 3 {
			t.Errorf("%d writes for one burst of fetches, want at most 3", total)
		}
	})
}

// TestLazyCloseEndsEverything: close stops the hydrator in the middle of a
// running job and waits for every goroutine (synctest fails the test if
// one is left).
func TestLazyCloseEndsEverything(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := lazyUnit(t, lazyUnitOptions{readahead: 8})
		q := &lazyFakeQMP{script: lazyRunning}
		env.lz.started(q)
		time.Sleep(5 * time.Second)
		env.lz.close(false)
		env.lz.close(false)
		if env.lz.ctx.Err() == nil {
			t.Error("the lazy context is still live after close")
		}
		if env.lz.isHydrated() {
			t.Error("hydrated after close")
		}
	})
}
