package api

import (
	"context"
	"errors"
	"testing"
	"time"

	"uuid"
)

// limitTestOwner is the n-th account.
func limitTestOwner(n int) uuid.UUID {
	return uuid.UUID{0: 0x6d, 6: 0x40, 8: 0x80, 15: byte(n)}
}

// limitTestAsk is one acquire on its own goroutine.
type limitTestAsk struct {
	done    chan struct{}
	release func()
	err     error
}

func limitTestStart(ctx context.Context, l *logsLimiter, owner uuid.UUID) *limitTestAsk {
	a := &limitTestAsk{done: make(chan struct{})}
	go func() {
		defer close(a.done)
		a.release, a.err = l.acquire(ctx, owner)
	}()
	return a
}

func (a *limitTestAsk) finished() bool {
	select {
	case <-a.done:
		return true
	default:
		return false
	}
}

func limitTestWaitQueued(t *testing.T, l *logsLimiter, n int) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		if _, queued := l.state(); queued == n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d queued reads", n)
		}
		time.Sleep(time.Millisecond)
	}
}

func limitTestWait(t *testing.T, a *limitTestAsk) {
	t.Helper()
	select {
	case <-a.done:
	case <-time.After(20 * time.Second):
		t.Fatal("an acquire did not return")
	}
}

func limitTestTake(t *testing.T, l *logsLimiter, owner uuid.UUID) func() {
	t.Helper()
	release, err := l.acquire(t.Context(), owner)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	return release
}

func TestLogsLimiterCaps(t *testing.T) {
	l := newLogsLimiter(8, 4, time.Millisecond)
	var held []func()
	for range 4 {
		held = append(held, limitTestTake(t, l, limitTestOwner(1)))
	}
	if _, err := l.acquire(t.Context(), limitTestOwner(1)); !errors.Is(err, errLogsBusy) {
		t.Fatalf("fifth of one account: %v, want errLogsBusy", err)
	}
	for range 4 {
		held = append(held, limitTestTake(t, l, limitTestOwner(2)))
	}
	if _, err := l.acquire(t.Context(), limitTestOwner(3)); !errors.Is(err, errLogsBusy) {
		t.Fatalf("ninth in all: %v, want errLogsBusy", err)
	}
	if used, queued := l.state(); used != 8 || queued != 0 {
		t.Fatalf("used %d queued %d, want 8 and 0", used, queued)
	}
	// Giving a place back twice gives back one.
	held[0]()
	held[0]()
	if used, _ := l.state(); used != 7 {
		t.Fatalf("used %d after one release (twice), want 7", used)
	}
	again := limitTestTake(t, l, limitTestOwner(3))
	again()
	for _, release := range held {
		release()
	}
	if used, queued := l.state(); used != 0 || queued != 0 || len(l.byOwner) != 0 {
		t.Fatalf("used %d queued %d accounts %d, want none of them", used, queued, len(l.byOwner))
	}
}

// TestLogsLimiterAccountsDoNotBlockEachOther: the waiters of an account at its cap
// never keep another account out, whether they were first in the queue or not.
func TestLogsLimiterAccountsDoNotBlockEachOther(t *testing.T) {
	l := newLogsLimiter(8, 4, time.Minute)
	a, b := limitTestOwner(1), limitTestOwner(2)
	var heldA, heldB []func()
	for range 4 {
		heldA = append(heldA, limitTestTake(t, l, a))
	}
	// Three more of A queue up, then B takes a place at once: it is not behind them.
	var waitersA []*limitTestAsk
	for i := range 3 {
		waitersA = append(waitersA, limitTestStart(t.Context(), l, a))
		limitTestWaitQueued(t, l, i+1)
	}
	for range 4 {
		heldB = append(heldB, limitTestTake(t, l, b))
	}
	// The process is full (4+4), A's waiters first in the queue, then one of B.
	waiterB := limitTestStart(t.Context(), l, b)
	limitTestWaitQueued(t, l, 4)
	// One place of B is given back: it goes to B's waiter, not to A's, which are
	// first in the queue but at their cap.
	heldB[0]()
	limitTestWait(t, waiterB)
	if waiterB.err != nil {
		t.Fatalf("B's waiter: %v", waiterB.err)
	}
	for i, w := range waitersA {
		if w.finished() {
			t.Fatalf("waiter %d of A got a place while A was at its cap", i)
		}
	}
	// A gives one back: now the first of A's waiters runs, in order.
	heldA[0]()
	limitTestWait(t, waitersA[0])
	if waitersA[0].err != nil || waitersA[1].finished() || waitersA[2].finished() {
		t.Fatalf("after one release of A: first %v, second done %t, third done %t", waitersA[0].err, waitersA[1].finished(), waitersA[2].finished())
	}
	for _, r := range append(append(heldA[1:], heldB[1:]...), waiterB.release, waitersA[0].release) {
		r()
	}
	for _, w := range waitersA[1:] {
		limitTestWait(t, w)
		w.release()
	}
	if used, queued := l.state(); used != 0 || queued != 0 {
		t.Fatalf("used %d queued %d at the end", used, queued)
	}
}

// TestLogsLimiterWaiterLeaves: a waiter whose client goes away, or whose time runs
// out, leaves the queue; the next place given back is not spent on it.
func TestLogsLimiterWaiterLeaves(t *testing.T) {
	l := newLogsLimiter(2, 2, time.Minute)
	owner := limitTestOwner(1)
	first, second := limitTestTake(t, l, owner), limitTestTake(t, l, owner)

	ctx, gone := context.WithCancel(t.Context())
	leaving := limitTestStart(ctx, l, owner)
	limitTestWaitQueued(t, l, 1)
	gone()
	limitTestWait(t, leaving)
	if !errors.Is(leaving.err, context.Canceled) {
		t.Fatalf("a waiter whose client left: %v, want context.Canceled", leaving.err)
	}
	if _, queued := l.state(); queued != 0 {
		t.Fatalf("%d reads queued after the client left", queued)
	}
	first()
	if used, _ := l.state(); used != 1 {
		t.Fatalf("used %d: the place was given to the waiter that left", used)
	}
	next := limitTestTake(t, l, owner)
	next()
	second()

	// The same for a waiter that ran out of time.
	timed := newLogsLimiter(1, 1, 5*time.Millisecond)
	hold := limitTestTake(t, timed, owner)
	if _, err := timed.acquire(t.Context(), owner); !errors.Is(err, errLogsBusy) {
		t.Fatalf("waiter that ran out of time: %v", err)
	}
	if _, queued := timed.state(); queued != 0 {
		t.Fatalf("%d reads queued after the wait ran out", queued)
	}
	hold()
	if used, _ := timed.state(); used != 0 {
		t.Fatalf("used %d after everything was given back", used)
	}
}

// TestLogsLimiterGrantAtGiveUp: a place that is given to a waiter at the moment its
// time runs out, or its client goes, is never lost and never counted twice. The
// seam runs after the waiter chose to give up and before it looks again.
func TestLogsLimiterGrantAtGiveUp(t *testing.T) {
	for _, tc := range []struct {
		name       string
		clientGone bool
	}{{"time ran out", false}, {"client went away", true}} {
		t.Run(tc.name, func(t *testing.T) {
			for range 200 {
				l := newLogsLimiter(1, 1, time.Millisecond)
				owner := limitTestOwner(1)
				hold := limitTestTake(t, l, owner)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if tc.clientGone {
					l.wait = time.Minute
					l.beforeGiveUp = func() { hold() }
					go func() {
						limitTestWaitQueuedQuiet(l, 1)
						cancel()
					}()
				} else {
					l.beforeGiveUp = func() { hold() }
				}
				release, err := l.acquire(ctx, owner)
				switch {
				case tc.clientGone:
					if !errors.Is(err, context.Canceled) {
						t.Fatalf("client gone: err %v, want context.Canceled", err)
					}
					// The place that came to it was handed on, not kept.
					if used, queued := l.state(); used != 0 || queued != 0 {
						t.Fatalf("client gone: used %d queued %d, want none", used, queued)
					}
				default:
					if err != nil {
						t.Fatalf("the place given at the moment the wait ran out was lost: %v", err)
					}
					if used, _ := l.state(); used != 1 {
						t.Fatalf("used %d, want 1 (the one that came to the waiter)", used)
					}
					release()
					if used, queued := l.state(); used != 0 || queued != 0 {
						t.Fatalf("used %d queued %d after release", used, queued)
					}
				}
			}
		})
	}
}

// limitTestWaitQueuedQuiet waits (no test) until n reads are queued.
func limitTestWaitQueuedQuiet(l *logsLimiter, n int) {
	for {
		if _, queued := l.state(); queued == n {
			return
		}
		time.Sleep(100 * time.Microsecond)
	}
}
