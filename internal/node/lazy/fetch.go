package lazy

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// Fetcher defaults.
const (
	defaultParallel  = 8
	defaultFailAfter = 2 * time.Minute

	// MaxReadahead caps FetcherOptions.Readahead (256 chunks, 1 GiB).
	MaxReadahead = 256

	// demandLRUSize is how many decoded chunks the demand path keeps.
	demandLRUSize = 8

	backoffMin = 100 * time.Millisecond
	backoffMax = 5 * time.Second
)

// ReadaheadForCache is the readahead for a chunk cache of cacheBytes: a
// quarter of the cache in chunks, at least 1 and at most MaxReadahead, so
// the background copy of a disk larger than the cache cannot evict what the
// guest still has to read.
func ReadaheadForCache(cacheBytes int64) int {
	return int(min(max(cacheBytes/4/snapformat.ChunkSize, 1), MaxReadahead))
}

// ErrClosed is returned by reads that were cut short by Fetcher.Close.
var ErrClosed = errors.New("lazy: fetcher closed")

// Getter returns the decoded (uncompressed, verified) bytes of chunk h, in dst
// if it is large enough. The node adapts chunkcache.Cache.Get and its object
// store to it. Implementations are called concurrently.
type Getter interface {
	Get(ctx context.Context, h snapformat.Hash, dst []byte) ([]byte, error)
}

// FetcherOptions configures NewFetcher.
type FetcherOptions struct {
	// Manifest is the manifest being restored, validated by the caller.
	Manifest *snapformat.Manifest
	Getter   Getter
	// Prefetch lists chunk indexes to fetch first, in order. The caller has
	// validated it (entries of the manifest, no repeats); zero entries are
	// skipped.
	Prefetch []uint32
	// Fetched holds the chunks fetched before (restored state); nil: none.
	// The Fetcher works on a copy.
	Fetched *Bitset
	// Recorder notes every demand read; nil: no recording.
	Recorder *Recorder
	// Parallel is how many background fetches run at once (default 8).
	Parallel int
	// Readahead is the most chunks fetched in the background but not yet
	// read through ReadChunk (by the guest or the stream job), in-flight
	// ones included, wherever they lie relative to the read cursor:
	// 1..MaxReadahead, required. ReadaheadForCache derives it from the chunk
	// cache size.
	Readahead int
	// FailAfter bounds how long a demand read retries a chunk, counted from
	// that chunk's first demand failure in this Fetcher (default 2m).
	FailAfter time.Duration
	// OnFail is called at most once per Fetcher, when a demand read gives up.
	OnFail func(e snapformat.Entry, err error)
	// OnFetched is called, with no locks held, after a chunk is newly marked
	// fetched (the node persists the state then). It may run concurrently
	// with itself.
	OnFetched func()
	Log       *slog.Logger
}

// Fetcher serves the guest's reads of a lazily restored disk from the object
// store (it implements ChunkReader) and copies the rest of the disk in the
// background: the prefetch list first, then sequentially from the read cursor.
// Safe for concurrent use.
type Fetcher struct {
	o        FetcherOptions
	m        *snapformat.Manifest
	ndata    uint64
	prefetch []snapformat.Entry

	base       context.Context
	baseCancel context.CancelCauseFunc
	failOnce   sync.Once
	wg         sync.WaitGroup

	mu        sync.Mutex
	fetched   *Bitset
	lru       fetchLRU
	flights   map[uint64]*fetchFlight
	firstFail map[uint64]time.Time // demand path: first failure of a chunk not yet fetched
	cursor    uint64               // one past the highest chunk the guest read

	// Background work.
	started  bool
	wake     chan struct{} // closed and replaced whenever a worker may find new work
	pfPos    int           // next prefetch entry
	seqPhase int           // 1: from the cursor up, 2: from the start, 3: done
	seqPos   int           // next position in m.Chunks of the sequential sweep
	inflight map[uint64]struct{}
	ahead    map[uint64]struct{}  // fetched or in flight in the background and not read since
	retry    map[uint64]time.Time // failed chunks waiting out their backoff, by retry time
	failures map[uint64]int       // consecutive background failures of a chunk, until it is fetched
}

type fetchFlight struct {
	done    chan struct{}
	data    []byte
	err     error
	aborted bool // the leading caller's context ended: waiters lead instead
}

// NewFetcher validates o and returns a Fetcher. Call Start to begin the
// background copy.
func NewFetcher(o FetcherOptions) (*Fetcher, error) {
	if o.Manifest == nil || o.Getter == nil {
		return nil, errors.New("lazy: fetcher needs a manifest and a getter")
	}
	if o.Parallel < 0 || o.FailAfter < 0 {
		return nil, errors.New("lazy: fetcher parallel and failAfter must not be negative")
	}
	if o.Readahead < 1 || o.Readahead > MaxReadahead {
		return nil, fmt.Errorf("lazy: fetcher readahead %d, want 1..%d", o.Readahead, MaxReadahead)
	}
	m := o.Manifest
	o.Parallel = cmp.Or(o.Parallel, defaultParallel)
	o.FailAfter = cmp.Or(o.FailAfter, defaultFailAfter)
	if o.Log == nil {
		o.Log = slog.New(slog.DiscardHandler)
	}
	f := &Fetcher{
		o:         o,
		m:         m,
		fetched:   NewBitset(m.NumChunks()),
		flights:   map[uint64]*fetchFlight{},
		firstFail: map[uint64]time.Time{},
		wake:      make(chan struct{}),
		seqPhase:  1,
		inflight:  map[uint64]struct{}{},
		ahead:     map[uint64]struct{}{},
		retry:     map[uint64]time.Time{},
		failures:  map[uint64]int{},
		lru:       fetchLRU{max: demandLRUSize},
	}
	f.base, f.baseCancel = context.WithCancelCause(context.Background())
	for _, e := range m.Chunks {
		if !e.Zero {
			f.ndata++
		}
	}
	for _, i := range o.Prefetch {
		e, ok := m.Lookup(uint64(i))
		if !ok {
			return nil, fmt.Errorf("lazy: prefetch chunk %d is not an entry of the manifest", i)
		}
		if !e.Zero {
			f.prefetch = append(f.prefetch, e)
		}
	}
	if o.Fetched != nil {
		if o.Fetched.Len() != m.NumChunks() {
			return nil, fmt.Errorf("lazy: fetched bitset has %d bits, manifest has %d chunks", o.Fetched.Len(), m.NumChunks())
		}
		for _, e := range m.Chunks {
			if !e.Zero && o.Fetched.Has(e.Index) {
				f.fetched.Set(e.Index)
			}
		}
		if f.fetched.Count() != o.Fetched.Count() {
			return nil, errors.New("lazy: fetched bits set on chunks that are not data entries")
		}
	}
	return f, nil
}

// Done is the number of data entries fetched so far (Hydration.chunks_done).
func (f *Fetcher) Done() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fetched.Count()
}

// Fetched returns a copy of the fetched set, for persisting.
func (f *Fetcher) Fetched() *Bitset {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fetched.Clone()
}

// Close stops the background copy, cuts demand reads short with ErrClosed and
// waits for the Fetcher's goroutines. Idempotent.
func (f *Fetcher) Close() {
	f.mu.Lock() // orders Close against Start's wg.Go
	f.baseCancel(ErrClosed)
	f.mu.Unlock()
	f.wg.Wait()
}

// backoff is the wait after the attempt-th consecutive failure (from 1).
func backoff(attempt int) time.Duration {
	return min(backoffMin<<min(max(attempt-1, 0), 6), backoffMax)
}

// markFetched sets the fetched bit of chunk idx and, when newly set, tells
// OnFetched and wakes the workers.
func (f *Fetcher) markFetched(idx uint64) {
	f.mu.Lock()
	newly := f.fetched.Set(idx)
	if newly {
		delete(f.firstFail, idx)
		delete(f.failures, idx)
		f.broadcastLocked()
	}
	f.mu.Unlock()
	if newly && f.o.OnFetched != nil {
		f.o.OnFetched()
	}
}

func (f *Fetcher) broadcastLocked() {
	close(f.wake)
	f.wake = make(chan struct{})
}

// ReadChunk copies len(p) bytes of chunk e, starting within bytes into it,
// into p. It is the demand path: it never waits behind background work.
func (f *Fetcher) ReadChunk(ctx context.Context, e snapformat.Entry, within uint64, p []byte) error {
	if m, ok := f.m.Lookup(e.Index); !ok || m != e || e.Zero {
		return fmt.Errorf("lazy: read of chunk %d, which is not a data entry of the manifest", e.Index)
	}
	n := f.m.ChunkLen(e.Index)
	if within > n || uint64(len(p)) > n-within {
		return fmt.Errorf("lazy: read of %d bytes at %d past the %d bytes of chunk %d", len(p), within, n, e.Index)
	}
	if len(p) == 0 {
		return nil
	}
	if f.o.Recorder != nil {
		f.o.Recorder.Note(uint32(e.Index))
	}
	f.noteRead(e.Index)
	data, err := f.demand(ctx, e)
	if err != nil {
		return err
	}
	copy(p, data[within:])
	f.markFetched(e.Index)
	return nil
}

// noteRead releases chunk idx's readahead slot and moves the read cursor
// past it. The cursor only steers where the sweep goes next: a background
// chunk the cursor passes keeps its slot until it is read itself.
func (f *Fetcher) noteRead(idx uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	before := len(f.ahead)
	delete(f.ahead, idx)
	if idx+1 > f.cursor {
		f.cursor = idx + 1
		if f.seqPhase == 1 {
			f.seqPos = max(f.seqPos, f.positionLocked(f.cursor))
		}
	}
	if len(f.ahead) < before {
		f.broadcastLocked()
	}
}

// StreamPassed tells the Fetcher that the stream job has copied every chunk
// below chunk index idx. It releases the readahead slots of those chunks:
// a chunk the guest overwrote before the stream reached it is never read
// through ReadChunk, and without this its slot would stay taken for good.
// The node calls it with the job's progress (offset / ChunkSize).
func (f *Fetcher) StreamPassed(idx uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	before := len(f.ahead)
	for k := range f.ahead {
		if k < idx {
			delete(f.ahead, k)
		}
	}
	if len(f.ahead) < before {
		f.broadcastLocked()
	}
}

// positionLocked is the position in m.Chunks of the first entry at or after
// chunk index i.
func (f *Fetcher) positionLocked(i uint64) int {
	pos, _ := slices.BinarySearchFunc(f.m.Chunks, i, func(e snapformat.Entry, i uint64) int {
		switch {
		case e.Index < i:
			return -1
		case e.Index > i:
			return 1
		}
		return 0
	})
	return pos
}

// demand returns chunk e's decoded bytes: from the LRU, from the fetch another
// reader leads, or by leading one.
func (f *Fetcher) demand(ctx context.Context, e snapformat.Entry) ([]byte, error) {
	for {
		f.mu.Lock()
		if data, ok := f.lru.get(e.Index); ok {
			f.mu.Unlock()
			return data, nil
		}
		if fl, ok := f.flights[e.Index]; ok {
			f.mu.Unlock()
			select {
			case <-fl.done:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			if fl.aborted && ctx.Err() == nil {
				continue
			}
			return fl.data, fl.err
		}
		fl := &fetchFlight{done: make(chan struct{})}
		f.flights[e.Index] = fl
		f.mu.Unlock()

		data, err := f.getRetry(ctx, e)

		f.mu.Lock()
		delete(f.flights, e.Index)
		if err == nil {
			f.lru.put(e.Index, data)
		}
		fl.data, fl.err, fl.aborted = data, err, err != nil && ctx.Err() != nil
		f.mu.Unlock()
		close(fl.done)
		return data, err
	}
}

// getRetry gets chunk e from the Getter, retrying failures with backoff until
// FailAfter has passed since the chunk's first failure.
func (f *Fetcher) getRetry(ctx context.Context, e snapformat.Entry) ([]byte, error) {
	gctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	stop := context.AfterFunc(f.base, func() { cancel(ErrClosed) })
	defer stop()
	for attempt := 1; ; attempt++ {
		data, err := f.o.Getter.Get(gctx, e.Hash, nil)
		if err == nil && uint64(len(data)) != f.m.ChunkLen(e.Index) {
			err = fmt.Errorf("chunk has %d bytes, want %d", len(data), f.m.ChunkLen(e.Index))
		}
		if err == nil {
			return data, nil
		}
		if gctx.Err() != nil {
			return nil, f.endCause(ctx)
		}
		now := time.Now()
		f.mu.Lock()
		first, ok := f.firstFail[e.Index]
		if !ok {
			first = now
			f.firstFail[e.Index] = now
		}
		f.mu.Unlock()
		left := f.o.FailAfter - now.Sub(first)
		if left <= 0 {
			f.failOnce.Do(func() {
				if f.o.OnFail != nil {
					f.o.OnFail(e, err)
				}
			})
			return nil, fmt.Errorf("lazy: chunk %d (%s): giving up after %s: %w", e.Index, e.Hash, f.o.FailAfter, err)
		}
		t := time.NewTimer(min(backoff(attempt), left))
		select {
		case <-t.C:
		case <-gctx.Done():
			t.Stop()
			return nil, f.endCause(ctx)
		}
	}
}

// endCause is the error of a demand read stopped by ctx or by Close.
func (f *Fetcher) endCause(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return ErrClosed
}

// Start begins the background copy. It ends with ctx or Close. Calls after
// the first, and after Close, do nothing.
func (f *Fetcher) Start(ctx context.Context) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.started || f.base.Err() != nil {
		return
	}
	f.started = true
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(f.base, cancel)
	var workers sync.WaitGroup
	for range f.o.Parallel {
		workers.Go(func() { f.worker(ctx) })
	}
	f.wg.Go(func() {
		workers.Wait()
		stop()
		cancel()
	})
}

func (f *Fetcher) worker(ctx context.Context) {
	var buf []byte // reused: background results are discarded
	for ctx.Err() == nil {
		f.mu.Lock()
		now := time.Now()
		e, ok, wait, done := f.pickLocked(now)
		wake := f.wake
		f.mu.Unlock()
		if done {
			return
		}
		if !ok {
			var t *time.Timer
			var timer <-chan time.Time
			if wait > 0 {
				t = time.NewTimer(wait)
				timer = t.C
			}
			select {
			case <-ctx.Done():
			case <-wake:
			case <-timer:
			}
			if t != nil {
				t.Stop()
			}
			continue
		}
		data, err := f.o.Getter.Get(ctx, e.Hash, buf)
		if err == nil && uint64(len(data)) != f.m.ChunkLen(e.Index) {
			err = fmt.Errorf("chunk has %d bytes, want %d", len(data), f.m.ChunkLen(e.Index))
		}
		if err == nil {
			buf = data
			f.markFetched(e.Index)
		}
		f.mu.Lock()
		delete(f.inflight, e.Index)
		if err == nil {
			delete(f.failures, e.Index)
		} else if ctx.Err() == nil {
			f.failures[e.Index]++
			f.retry[e.Index] = time.Now().Add(backoff(f.failures[e.Index]))
			delete(f.ahead, e.Index)
			f.o.Log.Warn("lazy: background chunk fetch failed", "chunk", e.Index, "attempt", f.failures[e.Index], "err", err)
		}
		f.broadcastLocked()
		f.mu.Unlock()
	}
}

// pickLocked claims the next chunk for a background worker. When it returns
// no chunk: done means nothing is left to fetch; otherwise the worker waits
// for a wake-up, or for wait to pass when wait > 0 (a failed chunk's backoff).
func (f *Fetcher) pickLocked(now time.Time) (e snapformat.Entry, ok bool, wait time.Duration, done bool) {
	if f.fetched.Count() >= f.ndata {
		return e, false, 0, true
	}
	if len(f.ahead) >= f.o.Readahead {
		return e, false, 0, false
	}
	var next time.Time
	var best *snapformat.Entry
	for idx, after := range f.retry {
		if f.fetched.Has(idx) {
			delete(f.retry, idx)
			delete(f.failures, idx)
			continue
		}
		if now.Before(after) {
			if next.IsZero() || after.Before(next) {
				next = after
			}
			continue
		}
		if best == nil || idx < best.Index {
			ent, _ := f.m.Lookup(idx)
			best = &ent
		}
	}
	switch {
	case best != nil:
		e = *best
	default:
		var found bool
		if e, found = f.nextFreshLocked(); !found {
			if !next.IsZero() {
				wait = next.Sub(now)
			}
			return e, false, wait, false
		}
	}
	f.inflight[e.Index] = struct{}{}
	delete(f.retry, e.Index)
	f.ahead[e.Index] = struct{}{}
	return e, true, 0, false
}

// eligibleLocked: chunk idx still needs a background fetch.
func (f *Fetcher) eligibleLocked(idx uint64) bool {
	if f.fetched.Has(idx) {
		return false
	}
	if _, ok := f.inflight[idx]; ok {
		return false
	}
	_, ok := f.retry[idx]
	return !ok
}

// nextFreshLocked returns the next never-attempted chunk: the prefetch list in
// order, then the data entries from the read cursor up, then those below it.
func (f *Fetcher) nextFreshLocked() (snapformat.Entry, bool) {
	for f.pfPos < len(f.prefetch) {
		e := f.prefetch[f.pfPos]
		f.pfPos++
		if f.eligibleLocked(e.Index) {
			return e, true
		}
	}
	for f.seqPhase < 3 {
		for f.seqPos < len(f.m.Chunks) {
			e := f.m.Chunks[f.seqPos]
			f.seqPos++
			if !e.Zero && f.eligibleLocked(e.Index) {
				return e, true
			}
		}
		f.seqPhase++
		f.seqPos = 0
	}
	return snapformat.Entry{}, false
}

// fetchLRU is a small most-recently-used-first cache of decoded chunks. The
// byte slices are never modified after they are stored.
type fetchLRU struct {
	max   int
	items []fetchLRUItem
}

type fetchLRUItem struct {
	idx  uint64
	data []byte
}

func (l *fetchLRU) get(idx uint64) ([]byte, bool) {
	i := slices.IndexFunc(l.items, func(it fetchLRUItem) bool { return it.idx == idx })
	if i < 0 {
		return nil, false
	}
	it := l.items[i]
	copy(l.items[1:i+1], l.items[:i])
	l.items[0] = it
	return it.data, true
}

func (l *fetchLRU) put(idx uint64, data []byte) {
	if i := slices.IndexFunc(l.items, func(it fetchLRUItem) bool { return it.idx == idx }); i >= 0 {
		l.items = slices.Delete(l.items, i, i+1)
	}
	l.items = slices.Insert(l.items, 0, fetchLRUItem{idx, data})
	if len(l.items) > l.max {
		l.items[len(l.items)-1] = fetchLRUItem{}
		l.items = l.items[:l.max]
	}
}
