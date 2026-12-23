package lazy

import (
	"fmt"
	"sync"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// MaxReadOrder is the most chunk indexes a read order holds (the contract's
// Hydration.read_order bound).
const MaxReadOrder = 4096

// Recorder records the order in which the guest first reads the manifest's
// data chunks after a lazy restore, for the next restore's prefetch list. Only
// guest reads count (the Fetcher notes demand reads, never background copies).
// Safe for concurrent use.
type Recorder struct {
	m      *snapformat.Manifest
	window time.Duration
	ndata  int

	mu     sync.Mutex
	order  []uint32
	seen   *Bitset
	began  bool
	paused int
	final  bool
	timer  *time.Timer
	done   chan struct{}
}

// NewRecorder returns a recorder for manifest m whose window (measured from
// Begin) bounds the recording. initial and final restore persisted state: the
// order recorded so far and whether recording had ended. initial must be what
// State.Check accepts (at most MaxReadOrder data entries of m, no repeats);
// anything else is an error. A recorder created final, or whose initial order
// already covers every data entry or MaxReadOrder, is final at once; so is
// one for a manifest without data entries.
func NewRecorder(m *snapformat.Manifest, window time.Duration, initial []uint32, final bool) (*Recorder, error) {
	if len(initial) > MaxReadOrder {
		return nil, fmt.Errorf("lazy: initial read order has %d entries, at most %d", len(initial), MaxReadOrder)
	}
	r := &Recorder{
		m:      m,
		window: window,
		seen:   NewBitset(m.NumChunks()),
		done:   make(chan struct{}),
	}
	for _, e := range m.Chunks {
		if !e.Zero {
			r.ndata++
		}
	}
	for _, i := range initial {
		e, ok := m.Lookup(uint64(i))
		switch {
		case !ok || e.Zero:
			return nil, fmt.Errorf("lazy: initial read order chunk %d is not a data entry of the manifest", i)
		case !r.seen.Set(uint64(i)):
			return nil, fmt.Errorf("lazy: initial read order repeats chunk %d", i)
		}
		r.order = append(r.order, i)
	}
	if final || len(r.order) >= MaxReadOrder || len(r.order) >= r.ndata {
		r.finishLocked()
	}
	return r, nil
}

// addLocked appends i if it is a data entry not recorded yet.
func (r *Recorder) addLocked(i uint32) {
	e, ok := r.m.Lookup(uint64(i))
	if !ok || e.Zero || !r.seen.Set(uint64(i)) {
		return
	}
	r.order = append(r.order, i)
}

func (r *Recorder) finishLocked() {
	if r.final {
		return
	}
	r.final = true
	if r.timer != nil {
		r.timer.Stop()
	}
	close(r.done)
}

// Begin starts the recording window: the guest started running. Idempotent;
// a no-op once final.
func (r *Recorder) Begin() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.began || r.final {
		return
	}
	r.began = true
	r.timer = time.AfterFunc(r.window, r.Finish)
}

// Note records a guest read of chunk i. Only first reads of data entries
// count; reads before Begin, while paused, and after the recording is final
// are ignored.
func (r *Recorder) Note(i uint32) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.began || r.paused > 0 || r.final {
		return
	}
	r.addLocked(i)
	if len(r.order) >= MaxReadOrder || len(r.order) >= r.ndata {
		r.finishLocked()
	}
}

// Pause ignores reads until the matching Resume: a snapshot cut is reading
// the disk. It does not extend the window.
func (r *Recorder) Pause() {
	r.mu.Lock()
	r.paused++
	r.mu.Unlock()
}

// Resume undoes one Pause.
func (r *Recorder) Resume() {
	r.mu.Lock()
	if r.paused > 0 {
		r.paused--
	}
	r.mu.Unlock()
}

// Finish ends the recording now (stop, fence, restart). Idempotent.
func (r *Recorder) Finish() {
	r.mu.Lock()
	r.finishLocked()
	r.mu.Unlock()
}

// Order returns a copy of the order recorded so far and whether it is final.
func (r *Recorder) Order() (order []uint32, final bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]uint32(nil), r.order...), r.final
}

// Final returns a channel closed once the recording is final (the node starts
// the block-stream copy then).
func (r *Recorder) Final() <-chan struct{} { return r.done }
