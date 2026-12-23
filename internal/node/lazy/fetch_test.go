package lazy

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

var errFetchBoom = errors.New("fetch test: backend down")

// fetchZeros is the content of every chunk of a fetchFakeGetter without a
// data function; it is only ever read.
var fetchZeros = make([]byte, snapformat.ChunkSize)

// fetchFakeGetter is a Getter over a test manifest (hashes from
// stateTestManifest). It counts calls, logs their order and the highest number
// running at once, and can delay, block or fail them per chunk.
type fetchFakeGetter struct {
	m *snapformat.Manifest
	// data, if set, returns the content of chunk idx.
	data func(idx, n uint64) []byte
	// latency delays every call (ctx-aware).
	latency time.Duration

	mu          sync.Mutex
	calls       map[uint64]int
	log         []uint64
	cur, maxCur int
	failN       map[uint64]int           // the next N calls of the chunk fail
	failAlways  map[uint64]bool          // every call of the chunk fails
	block       map[uint64]chan struct{} // calls of the chunk wait for the channel to close
}

func fetchNewGetter(m *snapformat.Manifest) *fetchFakeGetter {
	return &fetchFakeGetter{
		m:          m,
		calls:      map[uint64]int{},
		failN:      map[uint64]int{},
		failAlways: map[uint64]bool{},
		block:      map[uint64]chan struct{}{},
	}
}

func (g *fetchFakeGetter) Get(ctx context.Context, h snapformat.Hash, dst []byte) ([]byte, error) {
	idx := binary.BigEndian.Uint64(h[:8]) - 1
	g.mu.Lock()
	g.calls[idx]++
	g.log = append(g.log, idx)
	g.cur++
	g.maxCur = max(g.maxCur, g.cur)
	blk := g.block[idx]
	fail := g.failAlways[idx]
	if !fail && g.failN[idx] > 0 {
		g.failN[idx]--
		fail = true
	}
	g.mu.Unlock()
	defer func() {
		g.mu.Lock()
		g.cur--
		g.mu.Unlock()
	}()
	if g.latency > 0 {
		t := time.NewTimer(g.latency)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if blk != nil {
		select {
		case <-blk:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if fail {
		return nil, errFetchBoom
	}
	n := g.m.ChunkLen(idx)
	if g.data != nil {
		return g.data(idx, n), nil
	}
	return fetchZeros[:n], nil
}

func (g *fetchFakeGetter) callCount(idx uint64) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.calls[idx]
}

func (g *fetchFakeGetter) totalCalls() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.log)
}

func (g *fetchFakeGetter) callLog() []uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.log)
}

func (g *fetchFakeGetter) running() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.cur
}

func (g *fetchFakeGetter) maxRunning() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.maxCur
}

func (g *fetchFakeGetter) setFailAlways(idx uint64, v bool) {
	g.mu.Lock()
	g.failAlways[idx] = v
	g.mu.Unlock()
}

func (g *fetchFakeGetter) blockChunk(idx uint64) chan struct{} {
	ch := make(chan struct{})
	g.mu.Lock()
	g.block[idx] = ch
	g.mu.Unlock()
	return ch
}

func fetchPattern(idx, n uint64) []byte {
	b := make([]byte, n)
	for j := range b {
		b[j] = byte(uint64(j)*7 + idx)
	}
	return b
}

func fetchNew(t testing.TB, m *snapformat.Manifest, g Getter, mutate func(*FetcherOptions)) *Fetcher {
	t.Helper()
	o := FetcherOptions{Manifest: m, Getter: g, Readahead: 64}
	if mutate != nil {
		mutate(&o)
	}
	f, err := NewFetcher(o)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// fetchRead reads 8 bytes of chunk idx from its start.
func fetchRead(ctx context.Context, f *Fetcher, m *snapformat.Manifest, idx uint64) error {
	e, _ := m.Lookup(idx)
	return f.ReadChunk(ctx, e, 0, make([]byte, 8))
}

var _ ChunkReader = (*Fetcher)(nil)

func TestFetcherReadChunk(t *testing.T) {
	m := stateTestManifest(t, "dddz-d")
	m.DiskBytes -= 1000 // the last chunk is short
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	const full = snapformat.ChunkSize
	last := uint64(full - 1000)
	g := fetchNewGetter(m)
	g.data = fetchPattern
	f := fetchNew(t, m, g, nil)
	defer f.Close()

	tests := []struct {
		name   string
		idx    uint64
		within uint64
		n      uint64
		ok     bool
	}{
		{"whole chunk", 1, 0, full, true},
		{"first byte", 0, 0, 1, true},
		{"last byte", 0, full - 1, 1, true},
		{"middle", 2, 1000, 5000, true},
		{"empty at end", 2, full, 0, true},
		{"empty at start", 2, 0, 0, true},
		{"whole short chunk", 5, 0, last, true},
		{"end of short chunk", 5, last - 4, 4, true},
		{"past the end by one", 2, full - 1, 2, false},
		{"within past the end", 2, full + 1, 0, false},
		{"too long", 2, 0, full + 1, false},
		{"past the short end", 5, last - 4, 5, false},
		{"huge within", 2, math.MaxUint64, 1, false},
		{"huge within and length", 2, math.MaxUint64 - 2, 8, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e, _ := m.Lookup(tt.idx)
			p := make([]byte, tt.n)
			err := f.ReadChunk(t.Context(), e, tt.within, p)
			if (err == nil) != tt.ok {
				t.Fatalf("ReadChunk = %v, want ok=%v", err, tt.ok)
			}
			if !tt.ok {
				return
			}
			want := fetchPattern(tt.idx, m.ChunkLen(tt.idx))[tt.within : tt.within+tt.n]
			if !slices.Equal(p, want) {
				t.Fatalf("content differs from the chunk's bytes at [%d, %d)", tt.within, tt.within+tt.n)
			}
		})
	}

	before := g.totalCalls()
	zero, _ := m.Lookup(3)
	if err := f.ReadChunk(t.Context(), zero, 0, make([]byte, 4)); err == nil {
		t.Fatal("zero entry read accepted")
	}
	wrong, _ := m.Lookup(0)
	wrong.Hash = stateTestHash(77)
	if err := f.ReadChunk(t.Context(), wrong, 0, make([]byte, 4)); err == nil {
		t.Fatal("entry that is not the manifest's accepted")
	}
	if err := f.ReadChunk(t.Context(), snapformat.Entry{Index: 4, Hash: stateTestHash(4)}, 0, make([]byte, 4)); err == nil {
		t.Fatal("unlisted chunk read accepted")
	}
	if err := f.ReadChunk(t.Context(), snapformat.Entry{Index: 1 << 40, Hash: stateTestHash(1)}, 0, make([]byte, 4)); err == nil {
		t.Fatal("chunk past the disk accepted")
	}
	if g.totalCalls() != before {
		t.Fatal("rejected reads reached the Getter")
	}
}

func TestFetcherShortChunkFromGetter(t *testing.T) {
	m := stateTestManifest(t, "d")
	g := fetchNewGetter(m)
	g.data = func(idx, n uint64) []byte { return make([]byte, n-1) }
	synctest.Test(t, func(t *testing.T) {
		var fails atomic.Int32
		f := fetchNew(t, m, g, func(o *FetcherOptions) {
			o.FailAfter = time.Second
			o.OnFail = func(snapformat.Entry, error) { fails.Add(1) }
		})
		defer f.Close()
		if err := fetchRead(t.Context(), f, m, 0); err == nil {
			t.Fatal("chunk of the wrong length served")
		}
		if fails.Load() != 1 || f.Done() != 0 {
			t.Fatalf("OnFail called %d times, Done %d", fails.Load(), f.Done())
		}
	})
}

func TestFetcherLRU(t *testing.T) {
	m := stateTestManifest(t, "dddddddddd")
	g := fetchNewGetter(m)
	f := fetchNew(t, m, g, nil)
	defer f.Close()
	read := func(i uint64) {
		t.Helper()
		if err := fetchRead(t.Context(), f, m, i); err != nil {
			t.Fatal(err)
		}
	}
	for i := range uint64(8) {
		read(i)
	}
	read(0) // hit; chunk 1 is now the least recently used
	if g.totalCalls() != 8 {
		t.Fatalf("%d Gets after 8 chunks and a repeat, want 8", g.totalCalls())
	}
	read(8) // evicts chunk 1
	read(0) // still cached
	if g.callCount(0) != 1 || g.totalCalls() != 9 {
		t.Fatalf("chunk 0 fetched %d times, %d Gets in all", g.callCount(0), g.totalCalls())
	}
	read(1) // evicted: fetched again
	if g.callCount(1) != 2 {
		t.Fatalf("evicted chunk 1 fetched %d times, want 2", g.callCount(1))
	}
}

func TestFetcherConcurrentReadsShareOneGet(t *testing.T) {
	m := stateTestManifest(t, "ddd")
	synctest.Test(t, func(t *testing.T) {
		g := fetchNewGetter(m)
		g.data = fetchPattern
		release := g.blockChunk(2)
		f := fetchNew(t, m, g, nil)
		defer f.Close()
		var wg sync.WaitGroup
		for range 5 {
			wg.Go(func() {
				e, _ := m.Lookup(2)
				p := make([]byte, 16)
				if err := f.ReadChunk(t.Context(), e, 100, p); err != nil {
					t.Error(err)
					return
				}
				if !slices.Equal(p, fetchPattern(2, snapformat.ChunkSize)[100:116]) {
					t.Error("wrong content")
				}
			})
		}
		synctest.Wait()
		if g.callCount(2) != 1 {
			t.Fatalf("%d Gets while 5 reads wait, want 1", g.callCount(2))
		}
		close(release)
		wg.Wait()
		if g.callCount(2) != 1 {
			t.Fatalf("%d Gets in all, want 1", g.callCount(2))
		}
	})
}

func TestFetcherSharedGetSurvivesLeaderCancel(t *testing.T) {
	m := stateTestManifest(t, "dd")
	synctest.Test(t, func(t *testing.T) {
		g := fetchNewGetter(m)
		release := g.blockChunk(1)
		f := fetchNew(t, m, g, nil)
		defer f.Close()

		leaderCtx, cancel := context.WithCancel(t.Context())
		leaderErr := make(chan error, 1)
		go func() { leaderErr <- fetchRead(leaderCtx, f, m, 1) }()
		synctest.Wait()
		followerErr := make(chan error, 1)
		go func() { followerErr <- fetchRead(t.Context(), f, m, 1) }()
		synctest.Wait()
		if g.callCount(1) != 1 {
			t.Fatalf("%d Gets, want 1", g.callCount(1))
		}

		cancel()
		if err := <-leaderErr; !errors.Is(err, context.Canceled) {
			t.Fatalf("leader: %v, want context.Canceled", err)
		}
		synctest.Wait()
		// The follower took over with a Get of its own.
		if g.callCount(1) != 2 {
			t.Fatalf("%d Gets after the leader left, want 2", g.callCount(1))
		}
		close(release)
		if err := <-followerErr; err != nil {
			t.Fatalf("follower: %v", err)
		}
	})
}

func TestFetcherWaiterCancel(t *testing.T) {
	m := stateTestManifest(t, "dd")
	synctest.Test(t, func(t *testing.T) {
		g := fetchNewGetter(m)
		release := g.blockChunk(1)
		f := fetchNew(t, m, g, nil)
		defer f.Close()
		leaderErr := make(chan error, 1)
		go func() { leaderErr <- fetchRead(t.Context(), f, m, 1) }()
		synctest.Wait()
		ctx, cancel := context.WithCancel(t.Context())
		waiterErr := make(chan error, 1)
		go func() { waiterErr <- fetchRead(ctx, f, m, 1) }()
		synctest.Wait()
		cancel()
		if err := <-waiterErr; !errors.Is(err, context.Canceled) {
			t.Fatalf("waiter: %v", err)
		}
		close(release)
		if err := <-leaderErr; err != nil {
			t.Fatalf("leader: %v", err)
		}
	})
}

func TestFetcherPrefetchOrder(t *testing.T) {
	m := stateTestManifest(t, "dzdddddddd")
	synctest.Test(t, func(t *testing.T) {
		g := fetchNewGetter(m)
		f := fetchNew(t, m, g, func(o *FetcherOptions) {
			o.Parallel = 1
			o.Prefetch = []uint32{5, 1, 2, 7} // 1 is a zero entry
		})
		defer f.Close()
		f.Start(t.Context())
		synctest.Wait()
		want := []uint64{5, 2, 7, 0, 3, 4, 6, 8, 9}
		if got := g.callLog(); !slices.Equal(got, want) {
			t.Fatalf("background order %v, want %v", got, want)
		}
		if f.Done() != 9 {
			t.Fatalf("Done = %d, want 9", f.Done())
		}
	})
}

func TestFetcherSequentialFromCursorWraps(t *testing.T) {
	m := stateTestManifest(t, "dddddddddd")
	synctest.Test(t, func(t *testing.T) {
		g := fetchNewGetter(m)
		f := fetchNew(t, m, g, func(o *FetcherOptions) { o.Parallel = 1 })
		defer f.Close()
		if err := fetchRead(t.Context(), f, m, 5); err != nil {
			t.Fatal(err)
		}
		f.Start(t.Context())
		synctest.Wait()
		want := []uint64{5, 6, 7, 8, 9, 0, 1, 2, 3, 4}
		if got := g.callLog(); !slices.Equal(got, want) {
			t.Fatalf("order %v, want %v", got, want)
		}
		if f.Done() != 10 {
			t.Fatalf("Done = %d, want 10", f.Done())
		}
	})
}

func TestFetcherSequentialFollowsTheCursor(t *testing.T) {
	m := stateTestManifest(t, "dddddddddd")
	synctest.Test(t, func(t *testing.T) {
		g := fetchNewGetter(m)
		g.blockChunk(0) // holds one worker
		release1 := g.blockChunk(1)
		f := fetchNew(t, m, g, func(o *FetcherOptions) {
			o.Parallel = 2
			o.Readahead = 3
		})
		defer f.Close()
		f.Start(t.Context())
		synctest.Wait()
		got := g.callLog()
		slices.Sort(got)
		if want := []uint64{0, 1}; !slices.Equal(got, want) {
			t.Fatalf("order %v, want %v", got, want)
		}
		// The guest jumps ahead: once a worker is free it continues from the
		// cursor, not from chunk 2, and stops at the readahead bound (0, 1
		// and 7 are background chunks nobody has read).
		if err := fetchRead(t.Context(), f, m, 6); err != nil {
			t.Fatal(err)
		}
		close(release1)
		time.Sleep(time.Hour)
		synctest.Wait()
		// Chunk 6 is the demand read; it may interleave with the background Gets.
		got = g.callLog()
		slices.Sort(got)
		if want := []uint64{0, 1, 6, 7}; !slices.Equal(got, want) {
			t.Fatalf("order %v, want %v", got, want)
		}
	})
}

func TestFetcherReadaheadBound(t *testing.T) {
	kinds := "dddddddddddddddddddd" // 20 chunks
	m := stateTestManifest(t, kinds)
	synctest.Test(t, func(t *testing.T) {
		g := fetchNewGetter(m)
		f := fetchNew(t, m, g, func(o *FetcherOptions) {
			o.Parallel = 8
			o.Readahead = 4
		})
		defer f.Close()
		f.Start(t.Context())
		synctest.Wait()
		sorted := func() []uint64 { l := g.callLog(); slices.Sort(l); return l }
		if got := sorted(); !slices.Equal(got, []uint64{0, 1, 2, 3}) {
			t.Fatalf("with nothing read, Gets %v, want chunks 0-3 only", got)
		}
		time.Sleep(time.Hour)
		synctest.Wait()
		if g.totalCalls() != 4 {
			t.Fatalf("background went on past the readahead: %v", g.callLog())
		}

		// The guest reads chunk 0: its slot frees, one more chunk is fetched.
		if err := fetchRead(t.Context(), f, m, 0); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if got := sorted(); !slices.Equal(got, []uint64{0, 0, 1, 2, 3, 4}) {
			t.Fatalf("after reading chunk 0, Gets %v, want 0 0 1 2 3 4", got)
		}

		// The guest jumps to chunk 10: chunks 1-4 are still unread, so they
		// keep their slots and only the demand read is added.
		if err := fetchRead(t.Context(), f, m, 10); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if got := sorted(); !slices.Equal(got, []uint64{0, 0, 1, 2, 3, 4, 10}) {
			t.Fatalf("after jumping to chunk 10, Gets %v, want 0 0 1 2 3 4 10", got)
		}
		// Reading chunk 1 frees one slot, which the sweep spends from the
		// cursor on.
		if err := fetchRead(t.Context(), f, m, 1); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if got := sorted(); !slices.Equal(got, []uint64{0, 0, 1, 1, 2, 3, 4, 10, 11}) {
			t.Fatalf("after reading chunk 1, Gets %v, want 0 0 1 1 2 3 4 10 11", got)
		}
		if f.Done() != 7 {
			t.Fatalf("Done = %d, want 7", f.Done())
		}
	})
}

// TestFetcherReadaheadBoundAfterHighRead: a guest that first reads the last
// chunk (a boot reading the GPT backup header) must not lift the bound: the
// sweep then starts from chunk 0, below the cursor, and those background
// chunks count against Readahead until they are read.
func TestFetcherReadaheadBoundAfterHighRead(t *testing.T) {
	m := stateTestManifest(t, "dddddddddddddddddddd") // 20 chunks
	synctest.Test(t, func(t *testing.T) {
		g := fetchNewGetter(m)
		f := fetchNew(t, m, g, func(o *FetcherOptions) {
			o.Parallel = 8
			o.Readahead = 4
		})
		defer f.Close()
		if err := fetchRead(t.Context(), f, m, 19); err != nil {
			t.Fatal(err)
		}
		f.Start(t.Context())
		time.Sleep(time.Hour)
		synctest.Wait()
		background := func() []uint64 { l := g.callLog()[1:]; slices.Sort(l); return l }
		if got := background(); !slices.Equal(got, []uint64{0, 1, 2, 3}) {
			t.Fatalf("after a read of the last chunk, background Gets %v, want chunks 0-3 only", got)
		}

		// Reading chunk 0 frees exactly one slot.
		if err := fetchRead(t.Context(), f, m, 0); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Hour)
		synctest.Wait()
		if got := background(); !slices.Equal(got, []uint64{0, 0, 1, 2, 3, 4}) {
			t.Fatalf("after reading chunk 0, Gets %v, want 0 0 1 2 3 4 (one more background chunk)", got)
		}
	})
}

// TestFetcherStreamPassedReleasesSlots: chunks the background fetched but the
// guest overwrote are never read through ReadChunk (block-stream skips what
// the overlay holds); once the stream passes them their slots free up and
// the background copy goes on.
func TestFetcherStreamPassedReleasesSlots(t *testing.T) {
	m := stateTestManifest(t, "dddddddddddddddddddd") // 20 chunks
	synctest.Test(t, func(t *testing.T) {
		g := fetchNewGetter(m)
		f := fetchNew(t, m, g, func(o *FetcherOptions) {
			o.Parallel = 8
			o.Readahead = 4
		})
		defer f.Close()
		f.Start(t.Context())
		time.Sleep(time.Hour)
		synctest.Wait()
		if g.totalCalls() != 4 {
			t.Fatalf("Gets %v, want chunks 0-3", g.callLog())
		}
		// Chunks 0-3 were overwritten by the guest: nothing reads them. The
		// stream passes chunk 2 (copied 0 and 1): two slots free.
		f.StreamPassed(2)
		time.Sleep(time.Hour)
		synctest.Wait()
		got := g.callLog()
		slices.Sort(got)
		if want := []uint64{0, 1, 2, 3, 4, 5}; !slices.Equal(got, want) {
			t.Fatalf("after the stream passed chunk 2, Gets %v, want %v", got, want)
		}
		// The stream passes everything fetched so far: four more slots.
		f.StreamPassed(6)
		time.Sleep(time.Hour)
		synctest.Wait()
		got = g.callLog()
		slices.Sort(got)
		if want := []uint64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}; !slices.Equal(got, want) {
			t.Fatalf("after the stream passed chunk 6, Gets %v, want %v", got, want)
		}
		if f.Done() != 10 {
			t.Fatalf("Done = %d, want 10", f.Done())
		}
	})
}

func TestFetcherParallelBound(t *testing.T) {
	m := stateTestManifest(t, "dddddddddddddddddddd")
	synctest.Test(t, func(t *testing.T) {
		g := fetchNewGetter(m)
		g.latency = 10 * time.Millisecond
		f := fetchNew(t, m, g, func(o *FetcherOptions) { o.Parallel = 3 })
		defer f.Close()
		f.Start(t.Context())
		time.Sleep(time.Second)
		synctest.Wait()
		if g.maxRunning() != 3 {
			t.Fatalf("at most %d Gets at once, want exactly 3", g.maxRunning())
		}
		if f.Done() != 20 || g.totalCalls() != 20 {
			t.Fatalf("Done %d with %d Gets, want 20 and 20", f.Done(), g.totalCalls())
		}
	})
}

func TestFetcherDemandNotBlockedByBackground(t *testing.T) {
	m := stateTestManifest(t, "dddddddddd")
	synctest.Test(t, func(t *testing.T) {
		g := fetchNewGetter(m)
		g.data = fetchPattern
		release0, release1 := g.blockChunk(0), g.blockChunk(1)
		f := fetchNew(t, m, g, func(o *FetcherOptions) {
			o.Parallel = 2
		})
		defer f.Close()
		f.Start(t.Context())
		synctest.Wait()
		if g.running() != 2 {
			t.Fatalf("%d background Gets running, want 2", g.running())
		}
		e, _ := m.Lookup(5)
		p := make([]byte, 4)
		if err := f.ReadChunk(t.Context(), e, 3, p); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(p, fetchPattern(5, snapformat.ChunkSize)[3:7]) {
			t.Fatal("wrong content")
		}
		close(release0)
		close(release1)
		synctest.Wait()
		if f.Done() != 10 {
			t.Fatalf("Done = %d, want 10", f.Done())
		}
	})
}

func TestFetcherDemandRetriesTransientFailure(t *testing.T) {
	m := stateTestManifest(t, "ddd")
	synctest.Test(t, func(t *testing.T) {
		g := fetchNewGetter(m)
		g.failN[1] = 2
		var fails atomic.Int32
		f := fetchNew(t, m, g, func(o *FetcherOptions) {
			o.OnFail = func(snapformat.Entry, error) { fails.Add(1) }
		})
		defer f.Close()
		start := time.Now()
		if err := fetchRead(t.Context(), f, m, 1); err != nil {
			t.Fatal(err)
		}
		if got := time.Since(start); got != 300*time.Millisecond { // 100 ms, then 200 ms
			t.Fatalf("read took %v, want 300ms of backoff", got)
		}
		if g.callCount(1) != 3 || fails.Load() != 0 || f.Done() != 1 {
			t.Fatalf("%d Gets, OnFail %d times, Done %d", g.callCount(1), fails.Load(), f.Done())
		}
	})
}

func TestFetcherDemandGivesUpAfterFailAfter(t *testing.T) {
	m := stateTestManifest(t, "dddd")
	synctest.Test(t, func(t *testing.T) {
		g := fetchNewGetter(m)
		g.failAlways[1] = true
		g.failAlways[2] = true
		var mu sync.Mutex
		var failed []uint64
		f := fetchNew(t, m, g, func(o *FetcherOptions) {
			o.OnFail = func(e snapformat.Entry, err error) {
				mu.Lock()
				failed = append(failed, e.Index)
				mu.Unlock()
				if !errors.Is(err, errFetchBoom) {
					t.Errorf("OnFail error %v does not carry the cause", err)
				}
			}
		})
		defer f.Close()
		start := time.Now()
		var wg sync.WaitGroup
		for _, idx := range []uint64{1, 2} {
			wg.Go(func() {
				err := fetchRead(t.Context(), f, m, idx)
				if !errors.Is(err, errFetchBoom) {
					t.Errorf("chunk %d: %v, want an error wrapping the Getter's", idx, err)
				}
			})
		}
		synctest.Wait()
		mu.Lock()
		early := len(failed)
		mu.Unlock()
		if early != 0 {
			t.Fatal("gave up before FailAfter")
		}
		wg.Wait()
		if got := time.Since(start); got != 2*time.Minute {
			t.Fatalf("gave up after %v, want 2m", got)
		}
		mu.Lock()
		if len(failed) != 1 {
			t.Fatalf("OnFail called %d times (%v), want once", len(failed), failed)
		}
		mu.Unlock()
		if f.Done() != 0 {
			t.Fatalf("Done = %d after failed reads", f.Done())
		}

		// The chunk stays failed: a later read tries once and gives up at once.
		before := g.callCount(1)
		now := time.Now()
		if err := fetchRead(t.Context(), f, m, 1); !errors.Is(err, errFetchBoom) {
			t.Fatalf("later read: %v", err)
		}
		if time.Since(now) != 0 || g.callCount(1) != before+1 {
			t.Fatalf("later read took %v and %d Gets", time.Since(now), g.callCount(1)-before)
		}
		mu.Lock()
		if len(failed) != 1 {
			t.Fatalf("OnFail called %d times, want once per Fetcher", len(failed))
		}
		mu.Unlock()

		// A recovered backend serves it again.
		g.setFailAlways(1, false)
		if err := fetchRead(t.Context(), f, m, 1); err != nil {
			t.Fatalf("read after recovery: %v", err)
		}
	})
}

func TestFetcherDemandCustomFailAfter(t *testing.T) {
	m := stateTestManifest(t, "d")
	synctest.Test(t, func(t *testing.T) {
		g := fetchNewGetter(m)
		g.failAlways[0] = true
		f := fetchNew(t, m, g, func(o *FetcherOptions) { o.FailAfter = 10 * time.Second })
		defer f.Close()
		start := time.Now()
		if err := fetchRead(t.Context(), f, m, 0); err == nil {
			t.Fatal("read succeeded")
		}
		if got := time.Since(start); got != 10*time.Second {
			t.Fatalf("gave up after %v, want 10s", got)
		}
	})
}

func TestFetcherDemandCancelDuringBackoff(t *testing.T) {
	m := stateTestManifest(t, "dd")
	synctest.Test(t, func(t *testing.T) {
		g := fetchNewGetter(m)
		g.failAlways[1] = true
		var fails atomic.Int32
		f := fetchNew(t, m, g, func(o *FetcherOptions) {
			o.OnFail = func(snapformat.Entry, error) { fails.Add(1) }
		})
		defer f.Close()
		ctx, cancel := context.WithCancel(t.Context())
		go func() {
			time.Sleep(150 * time.Millisecond) // inside the second backoff wait
			cancel()
		}()
		start := time.Now()
		err := fetchRead(ctx, f, m, 1)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("read: %v, want context.Canceled", err)
		}
		if got := time.Since(start); got != 150*time.Millisecond {
			t.Fatalf("returned after %v, want at once at 150ms", got)
		}
		if fails.Load() != 0 {
			t.Fatal("OnFail called for a cancelled read")
		}
	})
}

func TestFetcherCloseStopsDemandRetries(t *testing.T) {
	m := stateTestManifest(t, "dd")
	synctest.Test(t, func(t *testing.T) {
		g := fetchNewGetter(m)
		g.failAlways[1] = true
		var fails atomic.Int32
		f := fetchNew(t, m, g, func(o *FetcherOptions) {
			o.OnFail = func(snapformat.Entry, error) { fails.Add(1) }
		})
		errc := make(chan error, 1)
		go func() { errc <- fetchRead(t.Context(), f, m, 1) }()
		time.Sleep(time.Second)
		f.Close()
		if err := <-errc; !errors.Is(err, ErrClosed) {
			t.Fatalf("read: %v, want ErrClosed", err)
		}
		if fails.Load() != 0 {
			t.Fatal("OnFail called on Close")
		}
	})
}

func TestFetcherCloseWaitsForBackground(t *testing.T) {
	m := stateTestManifest(t, "dddd")
	synctest.Test(t, func(t *testing.T) {
		g := fetchNewGetter(m)
		for i := range uint64(4) {
			g.blockChunk(i)
		}
		f := fetchNew(t, m, g, func(o *FetcherOptions) { o.Parallel = 3 })
		f.Start(t.Context())
		synctest.Wait()
		if g.running() != 3 {
			t.Fatalf("%d Gets running, want 3", g.running())
		}
		f.Close()
		if g.running() != 0 {
			t.Fatalf("%d Gets still running after Close", g.running())
		}
		f.Close() // idempotent
		f.Start(t.Context())
		synctest.Wait()
		if g.totalCalls() != 3 {
			t.Fatalf("Start after Close fetched: %v", g.callLog())
		}
		if f.Done() != 0 {
			t.Fatalf("Done = %d, want 0: cancelled Gets are not fetched", f.Done())
		}
	})
}

func TestFetcherStartEndsWithContext(t *testing.T) {
	m := stateTestManifest(t, "dddd")
	synctest.Test(t, func(t *testing.T) {
		g := fetchNewGetter(m)
		for i := range uint64(4) {
			g.blockChunk(i)
		}
		f := fetchNew(t, m, g, nil)
		defer f.Close()
		ctx, cancel := context.WithCancel(t.Context())
		f.Start(ctx)
		f.Start(ctx) // a second Start does not add workers
		synctest.Wait()
		if g.running() != 4 {
			t.Fatalf("%d Gets running, want 4", g.running())
		}
		cancel()
		synctest.Wait()
		if g.running() != 0 {
			t.Fatalf("%d Gets running after the context ended", g.running())
		}
	})
}

func TestFetcherDoneFetchedAndOnFetched(t *testing.T) {
	m := stateTestManifest(t, "dz-dd")
	g := fetchNewGetter(m)
	var persisted atomic.Int32
	f := fetchNew(t, m, g, func(o *FetcherOptions) {
		o.OnFetched = func() { persisted.Add(1) }
	})
	defer f.Close()
	if f.Done() != 0 || f.Fetched().Count() != 0 || f.Fetched().Len() != 5 {
		t.Fatal("fresh Fetcher is not empty")
	}
	for _, i := range []uint64{3, 0, 3} {
		if err := fetchRead(t.Context(), f, m, i); err != nil {
			t.Fatal(err)
		}
	}
	if f.Done() != 2 || persisted.Load() != 2 {
		t.Fatalf("Done %d, OnFetched %d times; want 2 and 2", f.Done(), persisted.Load())
	}
	b := f.Fetched()
	if !b.Has(0) || !b.Has(3) || b.Has(1) || b.Has(4) {
		t.Fatal("wrong fetched bits")
	}
	b.Set(4) // a copy: the Fetcher does not see it
	if f.Done() != 2 || f.Fetched().Has(4) {
		t.Fatal("Fetched did not return a copy")
	}
}

func TestFetcherRestoredBitsSkipWork(t *testing.T) {
	m := stateTestManifest(t, "dddddddddd")
	synctest.Test(t, func(t *testing.T) {
		g := fetchNewGetter(m)
		restored := NewBitset(10)
		for i := range uint64(5) {
			restored.Set(i)
		}
		var persisted atomic.Int32
		f := fetchNew(t, m, g, func(o *FetcherOptions) {
			o.Fetched = restored
			o.Parallel = 1
			o.Prefetch = []uint32{1, 7}
			o.OnFetched = func() { persisted.Add(1) }
		})
		defer f.Close()
		if f.Done() != 5 {
			t.Fatalf("Done = %d, want the 5 restored", f.Done())
		}
		f.Start(t.Context())
		synctest.Wait()
		if got, want := g.callLog(), []uint64{7, 5, 6, 8, 9}; !slices.Equal(got, want) {
			t.Fatalf("Gets %v, want %v", got, want)
		}
		if f.Done() != 10 || persisted.Load() != 5 {
			t.Fatalf("Done %d, OnFetched %d times; want 10 and 5", f.Done(), persisted.Load())
		}
		if restored.Count() != 5 {
			t.Fatal("the caller's bitset was modified")
		}
	})
}

func TestFetcherRecordsOnlyDemandReads(t *testing.T) {
	m := stateTestManifest(t, "dddddd")
	synctest.Test(t, func(t *testing.T) {
		g := fetchNewGetter(m)
		rec := recordNew(t, m, time.Hour, nil, false)
		rec.Begin()
		f := fetchNew(t, m, g, func(o *FetcherOptions) {
			o.Recorder = rec
			o.Parallel = 1
			o.Prefetch = []uint32{5, 4}
		})
		defer f.Close()
		f.Start(t.Context())
		synctest.Wait()
		if got, _ := rec.Order(); len(got) != 0 {
			t.Fatalf("background copy recorded %v", got)
		}
		for _, i := range []uint64{3, 1, 3, 5} {
			if err := fetchRead(t.Context(), f, m, i); err != nil {
				t.Fatal(err)
			}
		}
		if got, _ := rec.Order(); !slices.Equal(got, []uint32{3, 1, 5}) {
			t.Fatalf("read order %v, want [3 1 5]", got)
		}
		rec.Finish()
	})
}

func TestFetcherBackgroundRetriesTransientFailure(t *testing.T) {
	m := stateTestManifest(t, "ddddd")
	synctest.Test(t, func(t *testing.T) {
		g := fetchNewGetter(m)
		g.failN[2] = 2
		var fails atomic.Int32
		f := fetchNew(t, m, g, func(o *FetcherOptions) {
			o.Parallel = 1
			o.OnFail = func(snapformat.Entry, error) { fails.Add(1) }
		})
		defer f.Close()
		f.Start(t.Context())
		time.Sleep(299 * time.Millisecond) // 100 ms, then 200 ms of backoff
		synctest.Wait()
		if f.Done() != 4 {
			t.Fatalf("Done = %d before the second retry, want 4", f.Done())
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		if f.Done() != 5 || g.callCount(2) != 3 || fails.Load() != 0 {
			t.Fatalf("Done %d, %d Gets of chunk 2, OnFail %d", f.Done(), g.callCount(2), fails.Load())
		}
	})
}

func TestFetcherBackgroundFailureDoesNotStallOthers(t *testing.T) {
	m := stateTestManifest(t, "ddddd")
	synctest.Test(t, func(t *testing.T) {
		g := fetchNewGetter(m)
		g.failAlways[0] = true
		var fails atomic.Int32
		f := fetchNew(t, m, g, func(o *FetcherOptions) {
			o.Parallel = 1
			o.FailAfter = time.Second
			o.OnFail = func(snapformat.Entry, error) { fails.Add(1) }
		})
		defer f.Close()
		f.Start(t.Context())
		time.Sleep(time.Minute)
		synctest.Wait()
		if f.Done() != 4 {
			t.Fatalf("Done = %d, want the 4 healthy chunks", f.Done())
		}
		if n := g.callCount(0); n < 5 {
			t.Fatalf("failing chunk tried %d times in a minute, want retries", n)
		}
		if fails.Load() != 0 {
			t.Fatal("a background failure called OnFail")
		}

		g.setFailAlways(0, false)
		time.Sleep(10 * time.Second)
		synctest.Wait()
		if f.Done() != 5 {
			t.Fatalf("Done = %d after recovery, want 5", f.Done())
		}
	})
}

func TestFetcherBackgroundSkipsChunkReadMeanwhile(t *testing.T) {
	m := stateTestManifest(t, "dd")
	synctest.Test(t, func(t *testing.T) {
		g := fetchNewGetter(m)
		g.failAlways[0] = true
		f := fetchNew(t, m, g, func(o *FetcherOptions) { o.Parallel = 1 })
		defer f.Close()
		f.Start(t.Context())
		synctest.Wait()
		// Chunk 0 waits for its retry; the guest reads it once the backend
		// is back, so the background must not fetch it again.
		g.setFailAlways(0, false)
		if err := fetchRead(t.Context(), f, m, 0); err != nil {
			t.Fatal(err)
		}
		calls := g.callCount(0)
		time.Sleep(time.Minute)
		synctest.Wait()
		if g.callCount(0) != calls || f.Done() != 2 {
			t.Fatalf("chunk 0 fetched again: %d Gets (was %d), Done %d", g.callCount(0), calls, f.Done())
		}
	})
}

func TestFetcherBackgroundShortChunk(t *testing.T) {
	m := stateTestManifest(t, "dd")
	synctest.Test(t, func(t *testing.T) {
		g := fetchNewGetter(m)
		g.data = func(idx, n uint64) []byte {
			if idx == 1 {
				return make([]byte, n-1)
			}
			return make([]byte, n)
		}
		f := fetchNew(t, m, g, nil)
		defer f.Close()
		f.Start(t.Context())
		time.Sleep(time.Second)
		synctest.Wait()
		if f.Fetched().Has(1) || f.Done() != 1 {
			t.Fatalf("a chunk of the wrong length counted as fetched (Done %d)", f.Done())
		}
		if g.callCount(1) < 2 {
			t.Fatalf("short chunk got %d times, want it retried", g.callCount(1))
		}
	})
}

func TestReadaheadForCache(t *testing.T) {
	tests := []struct {
		cache int64
		want  int
	}{
		{0, 1},
		{snapformat.ChunkSize, 1},
		{1 << 30, 64},
		{4 << 30, 256},
		{100 << 30, 256},
	}
	for _, tt := range tests {
		if got := ReadaheadForCache(tt.cache); got != tt.want {
			t.Errorf("ReadaheadForCache(%d) = %d, want %d", tt.cache, got, tt.want)
		}
	}
}

func TestNewFetcherRejects(t *testing.T) {
	m := stateTestManifest(t, "dz-d")
	g := fetchNewGetter(m)
	badBits := NewBitset(4)
	badBits.Set(1) // a zero entry
	unlisted := NewBitset(4)
	unlisted.Set(2)
	tests := []struct {
		name string
		o    FetcherOptions
	}{
		{"no manifest", FetcherOptions{Getter: g, Readahead: 4}},
		{"no getter", FetcherOptions{Manifest: m, Readahead: 4}},
		{"negative parallel", FetcherOptions{Manifest: m, Getter: g, Readahead: 4, Parallel: -1}},
		{"negative readahead", FetcherOptions{Manifest: m, Getter: g, Readahead: -1}},
		{"no readahead", FetcherOptions{Manifest: m, Getter: g}},
		{"readahead past the cap", FetcherOptions{Manifest: m, Getter: g, Readahead: MaxReadahead + 1}},
		{"negative failAfter", FetcherOptions{Manifest: m, Getter: g, Readahead: 4, FailAfter: -1}},
		{"prefetch unlisted", FetcherOptions{Manifest: m, Getter: g, Readahead: 4, Prefetch: []uint32{2}}},
		{"prefetch past the disk", FetcherOptions{Manifest: m, Getter: g, Readahead: 4, Prefetch: []uint32{9}}},
		{"bitset of another size", FetcherOptions{Manifest: m, Getter: g, Readahead: 4, Fetched: NewBitset(5)}},
		{"bit on a zero entry", FetcherOptions{Manifest: m, Getter: g, Readahead: 4, Fetched: badBits}},
		{"bit on an unlisted chunk", FetcherOptions{Manifest: m, Getter: g, Readahead: 4, Fetched: unlisted}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if f, err := NewFetcher(tt.o); err == nil {
				f.Close()
				t.Fatal("NewFetcher accepted the options")
			}
		})
	}
}

func TestBackoff(t *testing.T) {
	tests := []struct {
		attempt int
		want    time.Duration
	}{
		{0, 100 * time.Millisecond},
		{1, 100 * time.Millisecond},
		{2, 200 * time.Millisecond},
		{3, 400 * time.Millisecond},
		{6, 3200 * time.Millisecond},
		{7, 5 * time.Second},
		{50, 5 * time.Second},
		{math.MaxInt, 5 * time.Second},
	}
	for _, tt := range tests {
		if got := backoff(tt.attempt); got != tt.want {
			t.Errorf("backoff(%d) = %v, want %v", tt.attempt, got, tt.want)
		}
	}
}
