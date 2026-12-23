// Snapshots of a lazily restored VM that is not hydrated (D10). A live cut and
// the hydration's block-stream job never run at once: the cut pauses the
// stream through the vmLazy's stream gate and resumes it after its teardown. A
// STOPPED VM's cut runs in a maintenance session over the same lazy layer.

package node

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// errStreamPaused ends a stream attempt that must make way for a cut; the
// hydrator waits at the gate and then starts (or follows) the job again.
var errStreamPaused = errors.New("node: hydration stream paused for a snapshot")

// streamCancelPoll is how often a pause asks whether the cancelled stream job
// is gone.
const streamCancelPoll = 20 * time.Millisecond

// streamGate hands rootdisk to one user at a time: the hydrator for one
// stream attempt, or a cut. The zero value is ready.
type streamGate struct {
	mu sync.Mutex
	// turn is 1-buffered; holding its element is holding the gate.
	turn chan struct{}
	// wanted is closed while a cut waits for the gate or holds it: the
	// hydrator then leaves turn alone.
	wanted chan struct{}
	// released is closed when wanted is replaced by an open channel.
	released chan struct{}
	// ready, when set, must succeed before the next stream attempt: the last
	// cut could not prove that it left rootdisk.
	ready func(context.Context) error
}

// channels returns the gate's channels, making them on first use.
func (g *streamGate) channels() (turn, wanted chan struct{}) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.initLocked()
	return g.turn, g.wanted
}

// initLocked makes the channels that do not exist yet. g.mu must be held.
func (g *streamGate) initLocked() {
	if g.turn == nil {
		g.turn = make(chan struct{}, 1)
		g.wanted = make(chan struct{})
		g.released = make(chan struct{})
	}
}

// want records that a cut wants the gate: the running attempt ends.
func (g *streamGate) want() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.initLocked()
	if !gateClosed(g.wanted) {
		close(g.wanted)
	}
}

// unwant records that no cut wants the gate any more.
func (g *streamGate) unwant() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.initLocked()
	if !gateClosed(g.wanted) {
		return
	}
	g.wanted = make(chan struct{})
	close(g.released)
	g.released = make(chan struct{})
}

// takeUnwanted takes the gate for the hydrator, once no cut wants it. It
// returns the function that gives it back, or false when ctx ends first.
func (g *streamGate) takeUnwanted(ctx context.Context) (give func(), ok bool) {
	for {
		g.mu.Lock()
		g.initLocked()
		turn, wanted, released := g.turn, g.wanted, g.released
		g.mu.Unlock()
		if gateClosed(wanted) {
			select {
			case <-released:
				continue
			case <-ctx.Done():
				return nil, false
			}
		}
		select {
		case turn <- struct{}{}:
		case <-wanted:
			continue
		case <-ctx.Done():
			return nil, false
		}
		// A cut may have asked while both cases were ready.
		if gateClosed(wanted) {
			<-turn
			continue
		}
		return func() { <-turn }, true
	}
}

// gateClosed reports whether c, which nothing is ever sent on, is closed.
func gateClosed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

// pauseWanted is closed when a cut wants the running stream attempt to end.
func (lz *vmLazy) pauseWanted() <-chan struct{} {
	_, wanted := lz.gate.channels()
	return wanted
}

// hydrateStep runs one stream attempt while holding the gate, recording the
// hydration when it completes. done reports that the hydrator has nothing
// left to do: hydrated, or the lazy restore ended.
func (lz *vmLazy) hydrateStep(client lazyQMP) (done bool, err error) {
	give, ok := lz.gate.takeUnwanted(lz.ctx)
	if !ok {
		return true, nil
	}
	defer give()
	if lz.isHydrated() {
		// A cut found the stream complete.
		return true, nil
	}
	lz.gate.mu.Lock()
	ready := lz.gate.ready
	lz.gate.mu.Unlock()
	if ready != nil {
		if err := ready(lz.ctx); err != nil {
			return false, fmt.Errorf("a snapshot cut is still attached to the disk: %w", err)
		}
		lz.gate.mu.Lock()
		lz.gate.ready = nil
		lz.gate.mu.Unlock()
	}
	if err := lz.stream(client); err != nil {
		return false, err
	}
	lz.complete()
	return true, nil
}

// pauseStream takes rootdisk from the hydration for a cut: the running
// attempt ends, its job is cancelled and waited out, and no new one starts
// until resume. The read-order recording pauses too (the cut's reads are not
// the guest's).
//
// hydrated reports that the stream had completed (before or during the
// request): the hydration is recorded and the lazy layer is gone, so the cut
// sees the graph without it. resume must be called exactly once when err is
// nil; its blocked argument, when not nil, is retried before the next stream
// attempt and must succeed first (the cut's teardown was not proven).
func (lz *vmLazy) pauseStream(ctx context.Context, client lazyQMP) (resume func(blocked func(context.Context) error), hydrated bool, err error) {
	turn, _ := lz.gate.channels()
	lz.gate.want()
	select {
	case turn <- struct{}{}:
	case <-ctx.Done():
		lz.gate.unwant()
		return nil, false, context.Cause(ctx)
	case <-lz.ctx.Done():
		lz.gate.unwant()
		return nil, false, context.Cause(lz.ctx)
	}
	lz.rec.Pause()
	resume = func(blocked func(context.Context) error) {
		lz.rec.Resume()
		lz.gate.mu.Lock()
		if blocked != nil {
			lz.gate.ready = blocked
		}
		lz.gate.mu.Unlock()
		lz.gate.unwant()
		<-turn
	}
	if lz.isHydrated() {
		return resume, true, nil
	}
	if err := cancelStreamJob(ctx, client); err != nil {
		resume(nil)
		return nil, false, err
	}
	// The job may have completed before the cancel reached it. QEMU refuses
	// to delete the lazy node while rootdisk still reads through it, so the
	// delete both asks and finishes the hydration.
	dropErr := dropLazyNode(ctx, client)
	if dropErr == nil {
		lz.complete()
		return resume, true, nil
	}
	present, err := lazyNodePresent(ctx, client)
	if err != nil || !present {
		resume(nil)
		return nil, false, errors.Join(dropErr, err)
	}
	return resume, false, nil
}

// pauseHydration makes way for c's live cut when c's VM is a lazy restore
// that is not hydrated: source is then the manifest its lazy layer serves,
// nil for any other disk (a hydration that completes now included). resume
// must run once the cut is torn down; if QEMU still holds the fleece then,
// the stream waits until it does not.
func (m *Manager) pauseHydration(ctx context.Context, c *liveCut) (source *snapformat.Manifest, resume func(), err error) {
	lz := hydratingLazy(c.v)
	if lz == nil {
		return nil, func() {}, nil
	}
	var client lazyQMP = c.qmp
	if m.lazyQMP != nil {
		client = m.lazyQMP(c.proc)
	}
	release, hydrated, err := lz.pauseStream(ctx, client)
	if err != nil {
		return nil, nil, err
	}
	if !hydrated {
		source = lz.o.Manifest
	}
	return source, func() {
		cctx, cancel := context.WithTimeout(context.Background(), m.cfg.SnapshotCleanupTimeout)
		defer cancel()
		if err := cutGraphGone(cctx, c.qmp); err != nil {
			m.log.Warn("node: hydration stays paused until the snapshot cut is gone", "sandbox", c.v.id, "error", err)
			release(func(ctx context.Context) error { return cutGraphGone(ctx, c.qmp) })
			return
		}
		release(nil)
	}, nil
}

// lazyFetchError is the cancellation cause of a maintenance session whose
// lazy layer could not get a chunk from the store.
type lazyFetchError struct{ err error }

func (e *lazyFetchError) Error() string { return e.err.Error() }
func (e *lazyFetchError) Unwrap() error { return e.err }

// maintenanceLazy readies the lazy layer for a maintenance session of a
// STOPPED VM: resumeLazy gives a lazy restore that is not hydrated a fresh
// vmLazy (any other VM none), which the launch then serves. A store failure
// ends the session through cancel, with a lazyFetchError: the call fails and
// the VM stays STOPPED. end runs once the session is over: it closes the
// export (removing its socket) and persists the state for the next launch.
func (m *Manager) maintenanceLazy(v *vm, cancel context.CancelCauseFunc) (end func(), err error) {
	if err := m.resumeLazy(v); err != nil {
		return nil, fmt.Errorf("resume lazy restore: %w", err)
	}
	lz := hydratingLazy(v)
	if lz == nil {
		return func() {}, nil
	}
	lz.setAbortBoot(func(cause error) { cancel(&lazyFetchError{cause}) })
	return func() {
		lz.setAbortBoot(nil)
		lz.close(true)
	}, nil
}

// cancelStreamJob cancels the hydration's job, if any, and waits until QEMU
// no longer lists it, dismissing it once concluded.
func cancelStreamJob(ctx context.Context, client lazyQMP) error {
	cancelled := false
	for {
		job, found, err := findStreamJob(ctx, client)
		if err != nil {
			return err
		}
		switch {
		case !found:
			return nil
		case job.Status == "concluded":
			if err := client.Execute(ctx, "job-dismiss", map[string]string{"id": streamJobID}, nil); err != nil {
				return fmt.Errorf("job-dismiss %s: %w", streamJobID, err)
			}
			continue
		case !cancelled:
			if err := client.Execute(ctx, "block-job-cancel", map[string]string{"device": streamJobID}, nil); err != nil {
				// A job that concluded meanwhile refuses the cancel.
				if now, found, qerr := findStreamJob(ctx, client); qerr != nil || found && now.Status != "concluded" {
					return fmt.Errorf("block-job-cancel %s: %w", streamJobID, errors.Join(err, qerr))
				}
				continue
			}
			cancelled = true
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for job %s to end: %w", streamJobID, context.Cause(ctx))
		case <-time.After(streamCancelPoll):
		}
	}
}
