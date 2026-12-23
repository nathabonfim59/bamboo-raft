package collector

import (
	"context"
	"errors"
	"sync"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// errLeaseLost is why a lease's context ended.
var errLeaseLost = errors.New("collector: lease lost")

// lease is a held lease on one node. ctx ends when it is lost: the store said
// so, or no renewal succeeded for nine tenths of LeaseTTL, counted from before
// the last one was sent. So it ends here before it ends in the database, where
// another collector could then take it.
type lease struct {
	c      *Collector
	nodeID string
	token  uuid.UUID

	ctx    context.Context
	cancel context.CancelCauseFunc
	expire *time.Timer
	done   chan struct{} // the renewing goroutine returned

	mu sync.Mutex // one renewal at a time
}

// ends is when a lease that was asked for at start ends here.
func (o *Options) ends(start time.Time) time.Time {
	return start.Add(o.LeaseTTL - o.LeaseTTL/10)
}

// acquire takes the node's lease and keeps renewing it until release. ctx only
// bounds the acquisition: what runs under the lease outlives ctx for the drain.
func (c *Collector) acquire(ctx context.Context, nodeID string) (*lease, error) {
	start := time.Now()
	callCtx, cancelCall := context.WithTimeout(ctx, c.o.LeaseTTL/3)
	defer cancelCall()
	granted, err := c.o.Store.AcquireCollector(callCtx, nodeID, c.o.Holder, c.o.LeaseTTL)
	if err != nil {
		return nil, err
	}
	l := &lease{c: c, nodeID: nodeID, token: granted.Token, done: make(chan struct{})}
	l.ctx, l.cancel = context.WithCancelCause(context.WithoutCancel(ctx))
	l.expire = time.AfterFunc(time.Until(c.o.ends(start)), func() { l.cancel(errLeaseLost) })
	go l.keep()
	return l, nil
}

// keep renews the lease until it ends.
func (l *lease) keep() {
	defer close(l.done)
	wait := l.c.o.LeaseRenew
	for {
		sleep(l.ctx, wait)
		if l.ctx.Err() != nil {
			return
		}
		wait = l.c.o.LeaseRenew
		if err := l.renew(); err != nil && l.ctx.Err() == nil {
			wait = min(l.c.o.RetryDelay, l.c.o.LeaseRenew)
			if l.c.notice("renew", l.nodeID) {
				l.c.log.WarnContext(l.ctx, "output collector: lease not renewed; trying again", "node_id", l.nodeID, "error", err)
			}
		}
	}
}

// renew extends the lease once. When the store says it is lost, ctx ends.
func (l *lease) renew() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	start := time.Now()
	ctx, cancel := context.WithTimeout(l.ctx, l.c.o.LeaseTTL/3)
	defer cancel()
	_, err := l.c.o.Store.RenewCollector(ctx, l.nodeID, l.token, l.c.o.LeaseTTL)
	switch {
	case errors.Is(err, db.ErrLeaseLost):
		l.cancel(errLeaseLost)
	case err == nil:
		l.expire.Reset(time.Until(l.c.o.ends(start)))
	}
	return err
}

// held asks the store whether the lease is still this collector's, for as long
// as it takes to get an answer, at most until the lease ends by itself.
func (l *lease) held(ctx context.Context) bool {
	for ctx.Err() == nil && l.ctx.Err() == nil {
		if l.renew() == nil {
			return true
		}
		sleep(l.ctx, l.c.o.RetryDelay)
	}
	return false
}

// release ends the lease in the store, so that another collector need not wait
// for it to expire, and stops renewing it.
func (l *lease) release() {
	lost := context.Cause(l.ctx) == errLeaseLost
	l.expire.Stop()
	l.cancel(nil)
	<-l.done
	if lost {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(l.ctx), closeTimeout)
	defer cancel()
	if err := l.c.o.Store.ReleaseCollector(ctx, l.nodeID, l.token); err != nil && l.c.notice("release", l.nodeID) {
		l.c.log.WarnContext(ctx, "output collector: lease not released; it expires by itself", "node_id", l.nodeID, "error", err)
	}
}
