package lifecycle

// A start that clones gives its worker back. Clones may take 15 minutes, and the
// main pool has few workers: two hanging clones would otherwise hold up every
// stop, resume and delete of everybody. The start goes on in a goroutine of its
// own, under its own lease, guard and watcher, as before; only the place in the
// pool is free.
//
// A process runs at most maxCloningStarts starts at once, and at most
// maxCloningStartsPerAccount of one account: one account with a git host that
// never answers must not take all of them. A start counts from its claim to its
// end, cloning or not, and the main loops of a process claim one at a time, so
// neither limit is ever passed. While a process has an account's share, its main
// loops do not claim that account's starts (db.ClaimFilter NotOf); with all of
// them taken, no start at all. Those jobs stay queued and use no attempt. Every
// other job is claimed as before.
//
// Cost: each cloning start holds its guard, a database connection of its own, for
// as long as it clones. A process opens at most maxCloningStarts more of them
// than its workers do.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

const (
	// maxCloningStarts is how many starts of one process clone without a worker.
	maxCloningStarts = 32
	// maxCloningStartsPerAccount is the share of one account.
	maxCloningStartsPerAccount = 8
)

// startKinds are the jobs that can clone: a create's first start and a resume.
var startKinds = []db.JobKind{db.JobProvision, db.JobResume}

// cloningStarts counts the starts that this process's main loops run.
type cloningStarts struct {
	// claim makes filter, claim and reserve one step among the main loops.
	claim    sync.Mutex
	mu       sync.Mutex
	total    int
	of       map[uuid.UUID]int
	max, per int
	// running are the goroutines of those starts; Run waits for them.
	running sync.WaitGroup
	// wake has one place: a start that ended may have freed its account's share.
	wake chan struct{}
}

func newCloningStarts() *cloningStarts {
	return &cloningStarts{
		of: map[uuid.UUID]int{}, max: maxCloningStarts, per: maxCloningStartsPerAccount,
		wake: make(chan struct{}, 1),
	}
}

// reserve counts a claimed start of the account. The claim's filter made room.
func (c *cloningStarts) reserve(owner uuid.UUID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.total++
	c.of[owner]++
}

// done ends a start that reserve counted.
func (c *cloningStarts) done(owner uuid.UUID) {
	c.mu.Lock()
	c.total--
	if c.of[owner]--; c.of[owner] <= 0 {
		delete(c.of, owner)
	}
	c.mu.Unlock()
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// filter is what the main loops leave out: starts of the accounts that have their
// share, or all starts when the process has no room. Its other fields are base's.
func (c *cloningStarts) filter(base db.ClaimFilter) db.ClaimFilter {
	if c == nil {
		return base
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.total >= c.max {
		base.Except = append(slices.Clone(base.Except), startKinds...)
		return base
	}
	for owner, n := range c.of {
		if n >= c.per {
			base.NotOf = append(base.NotOf, owner)
		}
	}
	if len(base.NotOf) > 0 {
		slices.SortFunc(base.NotOf, func(a, b uuid.UUID) int { return strings.Compare(a.String(), b.String()) })
		base.NotOfKinds = startKinds
	}
	return base
}

// giveBack tells the main loop that ran the start that it may claim the next job.
// It does nothing for a lease that no loop waits on (ProcessNext, the environment
// pool) and after the first call.
func (l *Lease) giveBack() {
	if l != nil && l.handBack != nil {
		l.handBack()
	}
}

// processNextGiving is ProcessNext for the main loops of a Worker that New made:
// a start that begins to clone ends the call, and goes on by itself.
func (w *Worker) processNextGiving(ctx context.Context) (bool, error) {
	w.cloning.claim.Lock()
	job, err := w.mainClaim(ctx, w.workerID, w.lease)
	start := err == nil && slices.Contains(startKinds, job.Kind)
	if start {
		w.cloning.reserve(job.OwnerID)
	}
	w.cloning.claim.Unlock()
	if err != nil {
		return w.claimed(err)
	}
	if !start {
		return true, w.runJob(ctx, job)
	}
	var (
		once   sync.Once
		handed atomic.Bool
		free   = make(chan struct{})
		done   = make(chan error, 1)
	)
	handBack := func() {
		once.Do(func() {
			handed.Store(true)
			close(free)
		})
	}
	w.cloning.running.Go(func() {
		err := w.runJobWith(ctx, job, handBack)
		once.Do(func() {}) // no hand-back after the end
		w.cloning.done(job.OwnerID)
		if !handed.Load() {
			done <- err
			return
		}
		if err != nil && ctx.Err() == nil {
			w.log.Warn("job attempt failed", "reason", classify(err))
		}
	})
	select {
	case err := <-done:
		return true, err
	case <-free:
		return true, nil
	}
}

// claimed turns a claim's error into ProcessNext's answer.
func (w *Worker) claimed(err error) (bool, error) {
	if errors.Is(err, db.ErrNoJobs) {
		return false, nil
	}
	return false, fmt.Errorf("lifecycle: claim job: %w", err)
}

// awaitJobs waits for a notification, the poll, the end of a cloning start or
// ctx; see [Worker.awaitEnvironment], whose pattern it follows.
func (w *Worker) awaitJobs(ctx context.Context, listener jobAwaiter) error {
	actx, cancel := context.WithCancel(ctx)
	woke := make(chan bool, 1)
	go func() {
		select {
		case <-w.cloning.wake:
			cancel()
			woke <- true
		case <-actx.Done():
			woke <- false
		}
	}()
	err := listener.Await(actx)
	cancel()
	if <-woke {
		return nil
	}
	return err
}
