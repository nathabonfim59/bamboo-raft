package api

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
)

// errLogsBusy is what a logs read that waited for a place the whole wait gets.
var errLogsBusy = errors.New("api: no place for a logs read")

// logsBusy is the answer to a logs read that found no place in time: the one the
// other limits give (429 rate_limited), with the hint to try again in a second.
func logsBusy() *apierr.Error {
	out := apierr.New(http.StatusTooManyRequests, apierr.CodeRateLimited,
		"too many logs reads at once; retry shortly").RetryAfterSeconds(1)
	out.RetryAfter = 1
	return out
}

// logsLimiter bounds the logs reads that run at once: total in all and perOwner
// for one account. A place covers reading and decoding a page, not writing it to
// the client (a slow client must not hold one). A read that finds no place waits
// in a queue for up to wait.
//
// The queue is first come, first served among the reads that can run: when a
// place is given back it goes to the first waiter whose account is under its own
// cap, so the waiters of an account that holds its places never keep another
// account's out.
type logsLimiter struct {
	total, perOwner int
	wait            time.Duration

	mu      sync.Mutex
	used    int
	byOwner map[uuid.UUID]int
	queue   []*logsWaiter

	// beforeGiveUp is a test seam: it runs when a waiter's time or its client
	// ran out, before it looks at whether a place was given to it meanwhile.
	beforeGiveUp func()
}

// logsWaiter is one read in the queue.
type logsWaiter struct {
	owner   uuid.UUID
	ready   chan struct{}
	granted bool
}

func newLogsLimiter(total, perOwner int, wait time.Duration) *logsLimiter {
	return &logsLimiter{total: total, perOwner: perOwner, wait: wait, byOwner: map[uuid.UUID]int{}}
}

// canGrant reports whether owner may take a place now. The caller holds mu.
func (l *logsLimiter) canGrant(owner uuid.UUID) bool {
	return l.used < l.total && l.byOwner[owner] < l.perOwner
}

func (l *logsLimiter) take(owner uuid.UUID) {
	l.used++
	l.byOwner[owner]++
}

// acquire returns the function that gives the place back (safe to call more than
// once), [errLogsBusy] when no place came within the wait, or the context's
// error when the client went away; in both cases the read is out of the queue.
func (l *logsLimiter) acquire(ctx context.Context, owner uuid.UUID) (func(), error) {
	l.mu.Lock()
	// Nobody in the queue can run now (places are handed on whenever one is given
	// back), so a read that can run does not queue up behind them.
	if l.canGrant(owner) {
		l.take(owner)
		l.mu.Unlock()
		return l.releaser(owner), nil
	}
	w := &logsWaiter{owner: owner, ready: make(chan struct{})}
	l.queue = append(l.queue, w)
	l.mu.Unlock()

	timer := time.NewTimer(l.wait)
	defer timer.Stop()
	var cause error
	select {
	case <-w.ready:
		return l.releaser(owner), nil
	case <-timer.C:
		cause = errLogsBusy
	case <-ctx.Done():
		cause = ctx.Err()
	}
	if l.beforeGiveUp != nil {
		l.beforeGiveUp()
	}
	l.mu.Lock()
	if w.granted {
		// A place was given to this read at the very moment it gave up. It is
		// ours: never lost, never taken twice.
		l.mu.Unlock()
		release := l.releaser(owner)
		if ctx.Err() != nil {
			// The client is gone: hand the place on at once.
			release()
			return nil, ctx.Err()
		}
		return release, nil
	}
	for i, q := range l.queue {
		if q == w {
			l.queue = append(l.queue[:i], l.queue[i+1:]...)
			break
		}
	}
	l.mu.Unlock()
	return nil, cause
}

// releaser returns the function that gives one place of owner back.
func (l *logsLimiter) releaser(owner uuid.UUID) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			defer l.mu.Unlock()
			l.used--
			if l.byOwner[owner]--; l.byOwner[owner] <= 0 {
				delete(l.byOwner, owner)
			}
			l.grantLocked()
		})
	}
}

// grantLocked gives free places to the waiters, in order, skipping those whose
// account is at its cap. The caller holds mu.
func (l *logsLimiter) grantLocked() {
	kept := l.queue[:0]
	for _, w := range l.queue {
		if l.canGrant(w.owner) {
			l.take(w.owner)
			w.granted = true
			close(w.ready)
			continue
		}
		kept = append(kept, w)
	}
	clear(l.queue[len(kept):]) // let go of the waiters that left the slice
	l.queue = kept
}

// state returns the places in use and the reads in the queue.
func (l *logsLimiter) state() (used, queued int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.used, len(l.queue)
}
