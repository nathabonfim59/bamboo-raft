package portconn

import (
	"sync"
	"time"
)

// deadline is one direction's deadline: a channel closed while the
// deadline has passed, re-armed by set. The channel keeps its identity
// until it closes, so an operation blocked on it sees later extensions.
// No goroutine waits on it: a timer closes it.
//
// onExpire (optional) runs, under the lock, when the deadline passes while
// an operation is between enter and exit; it is how a blocked Send, which
// cannot select, is cut.
type deadline struct {
	mu       sync.Mutex
	gen      uint64 // bumped by every set, so a stale timer does nothing
	timer    *time.Timer
	expired  chan struct{}
	active   bool
	onExpire func()
}

func newDeadline(onExpire func()) *deadline {
	return &deadline{expired: make(chan struct{}), onExpire: onExpire}
}

// set arms the deadline at t; the zero time clears it, a time in the past
// expires it now.
func (d *deadline) set(t time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.gen++
	if d.timer != nil {
		d.timer.Stop()
		d.timer = nil
	}
	if t.IsZero() {
		d.reopenLocked()
		return
	}
	if dur := time.Until(t); dur > 0 {
		d.reopenLocked()
		gen := d.gen
		d.timer = time.AfterFunc(dur, func() {
			d.mu.Lock()
			defer d.mu.Unlock()
			if d.gen == gen {
				d.expireLocked()
			}
		})
		return
	}
	d.expireLocked()
}

// stop releases the timer; the deadline stays as it is.
func (d *deadline) stop() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.gen++
	if d.timer != nil {
		d.timer.Stop()
		d.timer = nil
	}
}

func (d *deadline) closedLocked() bool {
	select {
	case <-d.expired:
		return true
	default:
		return false
	}
}

func (d *deadline) reopenLocked() {
	if d.closedLocked() {
		d.expired = make(chan struct{})
	}
}

func (d *deadline) expireLocked() {
	if !d.closedLocked() {
		close(d.expired)
	}
	if d.active && d.onExpire != nil {
		d.onExpire()
	}
}

// wait returns the channel closed while the deadline has passed.
func (d *deadline) wait() <-chan struct{} {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.expired
}

// enter marks an operation in progress; false when the deadline has
// already passed (the operation must not start).
func (d *deadline) enter() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closedLocked() {
		return false
	}
	d.active = true
	return true
}

// exit ends the operation enter started. After exit returns, onExpire no
// longer runs for it.
func (d *deadline) exit() {
	d.mu.Lock()
	d.active = false
	d.mu.Unlock()
}
