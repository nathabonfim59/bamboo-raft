package node

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/mdlayher/vsock"
	"golang.org/x/sys/unix"
)

// A guest can fall silent when its VM was paused. It tells the host's
// vhost-vsock once about the packets in its send ring (a kick). When QEMU stops
// the VM before vhost acted on that, the kick is lost, and a host kernel without
// Linux commit bb52825eddec ("vhost/vsock: re-scan TX virtqueue on device
// start", in 7.4) does not look at the ring when the VM continues. The guest
// kicked already, so every answer it gives stays in the ring.
//
// A guest whose ring is full kicks again, whatever the host asked for (Linux
// 6.8, virtqueue_add_split). So when a guest does not answer after a cont, the
// node connects to a port where nobody listens. The guest answers each
// connection with one packet, a reset, until its ring is full.

// RingFillPort is the guest's AF_VSOCK port for this. Nothing in a guest may
// listen on it. A listener would do no harm: accepting is an answer too.
const RingFillPort = 10790

const (
	// ringFillAfter is how long a guest may take to answer the first call after
	// a cont before the node looks whether its ring works.
	ringFillAfter = 500 * time.Millisecond
	// ringProbeWait is how long the first connection may take to be answered.
	// One that is answered shows a ring that works, and a guest that is slow.
	ringProbeWait = 100 * time.Millisecond
	// ringFillMax is the most connections of one fill. The ring has 128 places
	// and at least one is taken.
	ringFillMax = 128
	// ringFillPace is the time between two connections. They don't wait for
	// each other: none is answered before the ring is full.
	ringFillPace = 2 * time.Millisecond
	// ringFillBound ends a fill, and closes its connections.
	ringFillBound = 3 * time.Second
	// ringFillsPerHour bounds what a guest that never answers can cost.
	ringFillsPerHour = 3
)

// ringKnocker is a [GuestDialer] that also reaches RingFillPort. With one that
// does not, no ring is filled.
type ringKnocker interface {
	// Knock connects to RingFillPort of the guest and closes the connection. It
	// returns nil once the guest answered, also when it refused.
	Knock(ctx context.Context, cid uint32) error
}

// Knock implements ringKnocker.
func (vsockDialer) Knock(ctx context.Context, cid uint32) error {
	c, err := vsock.DialContext(ctx, cid, RingFillPort, nil) // closes its socket when it fails
	if errors.Is(err, unix.ECONNRESET) {
		return nil
	}
	if err != nil {
		return err
	}
	_ = c.Close() // nothing was sent
	return nil
}

// contWatch follows the guest's first answers after one cont, and fills its ring
// at most once. The calls of one contWatch run one after the other. A nil
// contWatch only calls through.
type contWatch struct {
	m *Manager
	v *vm
	// settled: the guest answered, or the cont had what it can get.
	settled bool
}

// watchCont is called after a cont of v, before the next call to its guest.
func (m *Manager) watchCont(v *vm) *contWatch { return &contWatch{m: m, v: v} }

// call runs do, a call to the guest named name, and returns its error. When it
// takes long the guest's ring is filled meanwhile; do goes on, and gets its
// answer if that helped. No connection is left when call returns.
func (w *contWatch) call(name string, do func() error) error {
	if w == nil || w.settled {
		return do()
	}
	knocker, ok := w.m.dialer.(ringKnocker)
	if !ok {
		return do()
	}
	w.v.mu.Lock()
	cid := w.v.meta.VsockCID
	w.v.mu.Unlock()

	ctx, cancel := context.WithCancel(w.m.ctx) // a node that shuts down ends a fill
	var (
		wg sync.WaitGroup
		f  ringFill
	)
	start := time.Now()
	wg.Go(func() {
		f = w.m.healRing(ctx, w.v, func(ctx context.Context) error { return knocker.Knock(ctx, cid) })
	})
	err := do()
	took := time.Since(start)
	cancel()
	wg.Wait()

	w.settled = err == nil || f.state != ringUnknown
	switch f.state {
	case ringFilled:
		w.m.log.Warn("node: the guest fell silent after its VM continued; filled its vsock ring",
			"sandbox", w.v.id, "call", name, "healed", f.answered || err == nil, "connections", f.knocks,
			"fill_took", f.took, "call_took", took, "vm_fills", f.vmTotal, "node_fills", f.nodeTotal)
	case ringCapped:
		w.m.log.Warn("node: the guest fell silent after its VM continued; its vsock ring is not filled again",
			"sandbox", w.v.id, "call", name, "limit_per_hour", ringFillsPerHour, "call_took", took,
			"vm_fills", f.vmTotal, "node_fills", f.nodeTotal)
	}
	return err
}

// ringState is what healRing found out.
type ringState int

const (
	ringUnknown ringState = iota // the call ended first
	ringWorks                    // the guest answers, only slowly
	ringCapped                   // silent, but it had its fills
	ringFilled                   // silent, and filled
)

// ringFill is the outcome of one healRing.
type ringFill struct {
	state              ringState
	answered           bool // after the fill
	knocks             int
	took               time.Duration
	vmTotal, nodeTotal uint64
}

// healRing waits ringFillAfter and then fills the guest's ring, unless the guest
// answers the first knock. It ends with ctx, and leaves no knock running.
func (m *Manager) healRing(ctx context.Context, v *vm, knock func(context.Context) error) (f ringFill) {
	ringWait(ctx, nil, ringFillAfter)
	if ctx.Err() != nil {
		return f
	}
	ctx, cancel := context.WithTimeout(ctx, ringFillBound)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	answered := make(chan struct{})
	answer := sync.OnceFunc(func() { close(answered) })
	send := func() {
		f.knocks++
		wg.Go(func() {
			if knock(ctx) == nil {
				answer()
			}
		})
	}

	send()
	if ringWait(ctx, answered, ringProbeWait) {
		f.state = ringWorks
		return f
	}
	if ctx.Err() != nil {
		return f
	}
	var ok bool
	if ok, f.vmTotal, f.nodeTotal = m.admitRingFill(v); !ok {
		f.state = ringCapped
		return f
	}
	f.state = ringFilled
	start := time.Now()
	for f.knocks < ringFillMax && !f.answered && ctx.Err() == nil {
		send()
		f.answered = ringWait(ctx, answered, ringFillPace)
	}
	if !f.answered {
		f.answered = ringWait(ctx, answered, ringFillBound)
	}
	f.took = time.Since(start)
	return f
}

// admitRingFill reports whether v may have one more fill now, and counts it; a
// refusal is counted in ringFillCapped. The totals are of all fills of v and of
// this node process.
func (m *Manager) admitRingFill(v *vm) (ok bool, vmTotal, nodeTotal uint64) {
	now := m.now()
	v.mu.Lock()
	defer v.mu.Unlock()
	v.ringFills = slices.DeleteFunc(v.ringFills, func(at time.Time) bool { return now.Sub(at) >= time.Hour })
	if len(v.ringFills) >= ringFillsPerHour {
		m.ringFillCapped.Add(1)
		return false, v.ringFillTotal, m.ringFillTotal.Load()
	}
	v.ringFills = append(v.ringFills, now)
	v.ringFillTotal++
	return true, v.ringFillTotal, m.ringFillTotal.Add(1)
}

// ringWait waits for done, at most d, and reports whether it closed. It returns
// early when ctx ends.
func ringWait(ctx context.Context, done <-chan struct{}, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-done:
		return true
	case <-t.C:
	case <-ctx.Done():
	}
	return false
}
