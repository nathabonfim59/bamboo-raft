package deskstream

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

// fakeClock is a Clock the test moves by hand. Timers fire synchronously in
// Advance, in time order; call Advance without holding any lock.
type fakeClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*fakeTimer
}

type fakeTimer struct {
	c       *fakeClock
	at      time.Time
	f       func()
	stopped bool
	fired   bool
}

func newFakeClock() *fakeClock {
	// In the past on purpose: an I/O deadline taken from this clock fails.
	return &fakeClock{now: time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) AfterFunc(d time.Duration, f func()) Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &fakeTimer{c: c, at: c.now.Add(d), f: f}
	c.timers = append(c.timers, t)
	return t
}

func (t *fakeTimer) Stop() bool {
	t.c.mu.Lock()
	defer t.c.mu.Unlock()
	if t.stopped || t.fired {
		return false
	}
	t.stopped = true
	return true
}

// Advance moves the clock by d, firing every timer due on the way.
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	target := c.now.Add(d)
	c.mu.Unlock()
	for {
		c.mu.Lock()
		var next *fakeTimer
		for _, t := range c.timers {
			if !t.stopped && !t.fired && !t.at.After(target) && (next == nil || t.at.Before(next.at)) {
				next = t
			}
		}
		if next == nil {
			c.now = target
			c.mu.Unlock()
			return
		}
		if next.at.After(c.now) {
			c.now = next.at
		}
		next.fired = true
		c.mu.Unlock()
		next.f()
	}
}

// fakeRun is one Run of fakeSource.
type fakeRun struct {
	cfg  EncoderConfig
	emit func(AccessUnit)
	ctx  context.Context
	fail chan error
}

// fakeSource is a Source without ffmpeg: each Run registers itself and
// waits for its context or a failure the test sends.
type fakeSource struct {
	runs chan *fakeRun
	mu   sync.Mutex
	live int
}

func newFakeSource() *fakeSource { return &fakeSource{runs: make(chan *fakeRun, 64)} }

func (s *fakeSource) Run(ctx context.Context, cfg EncoderConfig, emit func(AccessUnit)) error {
	r := &fakeRun{cfg: cfg, emit: emit, ctx: ctx, fail: make(chan error, 1)}
	s.mu.Lock()
	s.live++
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.live--
		s.mu.Unlock()
	}()
	s.runs <- r
	select {
	case <-ctx.Done():
		return nil
	case err := <-r.fail:
		return err
	}
}

// next waits for the next Run to start.
func (s *fakeSource) next(t *testing.T) *fakeRun {
	t.Helper()
	select {
	case r := <-s.runs:
		return r
	case <-time.After(10 * time.Second):
		t.Fatal("the encoder did not start")
		return nil
	}
}

// none checks that no Run started.
func (s *fakeSource) none(t *testing.T) {
	t.Helper()
	select {
	case r := <-s.runs:
		t.Fatalf("an encoder started unexpectedly: %+v", r.cfg)
	default:
	}
}

// waitStopped waits until r's context ended.
func (r *fakeRun) waitStopped(t *testing.T) {
	t.Helper()
	select {
	case <-r.ctx.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("the encoder was not stopped")
	}
}

func (r *fakeRun) stopped() bool { return r.ctx.Err() != nil }

// key and delta are fake access units.
func keyAU() AccessUnit {
	return AccessUnit{Data: []byte{0, 0, 0, 1, 9, 0xf0, 0, 0, 0, 1, 0x65, 1}, Key: true, Codec: "avc1.42c028", Width: 1920, Height: 1080}
}

func deltaAU() AccessUnit {
	return AccessUnit{Data: []byte{0, 0, 0, 1, 9, 0xf0, 0, 0, 0, 1, 0x41, 2}}
}

// recConn is a conn that records what a viewer writes.
type recConn struct {
	mu      sync.Mutex
	msgs    []recMsg
	closeAt int // close code, 0 while open
}

type recMsg struct {
	op   byte
	data []byte
}

func newRecConn() *recConn { return &recConn{} }

func (c *recConn) writeMessage(op byte, parts [][]byte, _ time.Duration) error {
	var d []byte
	for _, p := range parts {
		d = append(d, p...)
	}
	c.mu.Lock()
	c.msgs = append(c.msgs, recMsg{op, d})
	c.mu.Unlock()
	return nil
}

func (c *recConn) closeWith(code int, _ string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closeAt == 0 {
		c.closeAt = code
	}
}

func (c *recConn) closedWith() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closeAt
}

// fakeInjector records input.
type fakeInjector struct {
	mu     sync.Mutex
	w, h   int
	events []string
	dead   bool
}

func (f *fakeInjector) Screen() (int, int) { return f.w, f.h }

func (f *fakeInjector) record(s string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, s)
	return nil
}

func (f *fakeInjector) Move(x, y int) error { return f.record(fmt.Sprintf("move %d %d", x, y)) }

func (f *fakeInjector) Button(b int, down bool) error {
	return f.record(fmt.Sprintf("button %d %s", b, updown(down)))
}

func (f *fakeInjector) Key(sym uint32, down bool) error {
	return f.record(fmt.Sprintf("key %#x %s", sym, updown(down)))
}

func (f *fakeInjector) Dead() bool { return f.dead }

func (f *fakeInjector) Close() error { return nil }

func (f *fakeInjector) got() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.events...)
}

func updown(d bool) string {
	if d {
		return "down"
	}
	return "up"
}
