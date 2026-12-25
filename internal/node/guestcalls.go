package node

import (
	"context"
	"errors"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Guest calls (Phase 3, node.proto GuestCalls, guest.proto Calls).
//
// The node is the fan-in between in-VM tools and the server:
//
//   - a keeper per ready session (keepGuestCalls, one goroutine owned by
//     Manager.wg) opens Guest.Calls on the session's guest client and
//     re-opens it with backoff while the session lives. Each open guest
//     stream (guestStream) has the keeper as its only reader and one sender
//     goroutine the keeper owns;
//   - every call the guest sends is stamped with the session's sandbox id,
//     checked against the per-VM limits, given a node call_id and queued on
//     exactly one registered server stream (round robin);
//   - Manager.GuestCalls serves one server stream: its own goroutine reads
//     results, a send loop it owns writes the queued calls;
//   - a result (or a failure the node decides: no stream, stream lost,
//     timeout, oversized result) goes back to the guest stream the call came
//     from, under the guest's own call_id.
//
// guestCalls.mu guards every map below and the server streams' queues. It is
// a leaf lock: nothing else is taken under it and nothing under it blocks
// (channel sends under it never block: see guestStream.results).

// Guest-call limits and timings (node.proto GuestCalls).
const (
	// guestCallMaxBody bounds GuestCall.body and GuestCallResult.body.
	guestCallMaxBody = 1 << 20
	// guestCallMaxInFlight bounds the calls of one VM waiting for a result:
	// from admission until their answer is handed to the guest stream.
	guestCallMaxInFlight = 8
	// guestCallMaxQueued bounds the answers of one guest stream not yet
	// written to the guest; above it the keeper stops reading the guest
	// (backpressure). It is larger than guestCallMaxInFlight, so pending
	// calls always reach the in-flight check.
	guestCallMaxQueued = 2 * guestCallMaxInFlight
	// guestCallMaxPerSecond bounds the calls of one VM delivered to a server
	// stream in the last rolling second.
	guestCallMaxPerSecond = 10
	// defaultGuestCallTimeout bounds each delivered call.
	defaultGuestCallTimeout = 30 * time.Second
	// defaultGuestCallBackoff and defaultGuestCallBackoffMax bound the
	// keeper's re-open delay; an UNIMPLEMENTED guest is retried at the cap.
	defaultGuestCallBackoff    = 200 * time.Millisecond
	defaultGuestCallBackoffMax = 5 * time.Second
	// guestCallSenderGrace bounds how long a GuestCalls handler waits for
	// its send loop after the stream's receive side ended.
	guestCallSenderGrace = time.Second
)

// guestCalls is the node's guest-call registry. The zero value is ready.
type guestCalls struct {
	// nextID numbers delivered calls: unique per node for its lifetime,
	// starting at 1.
	nextID atomic.Uint64

	mu sync.Mutex
	// streams are the registered server streams, in registration order.
	streams []*callServerStream
	// next is the round-robin cursor over streams.
	next uint64
	// pending maps a node call_id to its call until it is answered, fails
	// or its guest stream ends.
	pending map[uint64]*pendingGuestCall
}

// callServerStream is one registered Manager.GuestCalls stream.
type callServerStream struct {
	// wake (buffered 1) tells the send loop the queue grew.
	wake chan struct{}
	// queue holds the calls dispatched to this stream and not yet sent;
	// pending its calls without a result. Both guarded by guestCalls.mu.
	queue   []*nodev1.GuestCall
	pending map[uint64]*pendingGuestCall
	// gone is set once the stream is unregistered. Guarded by guestCalls.mu.
	gone bool
}

// guestStream is one open Guest.Calls stream of a ready session.
type guestStream struct {
	sandboxID string
	ctx       context.Context
	cancel    context.CancelFunc
	// results carries answers to delivered calls to the sender. Its
	// capacity is guestCallMaxQueued and unsent counts every delivered call
	// until the sender wrote its answer; the keeper admits a call only
	// while unsent is below the capacity, so a send on it never blocks.
	results chan *nodev1.GuestCallResult
	unsent  atomic.Int32
	// room (buffered 1) tells a keeper waiting for unsent to drop that the
	// sender wrote an answer.
	room chan struct{}
	// refusals carries the keeper's own refusals (unbuffered: the keeper
	// waits, which is the guest's backpressure).
	refusals chan *nodev1.GuestCallResult
	// pending are this stream's delivered calls without an answer handed
	// to the guest: the VM's calls in flight (a session has one guest
	// stream at a time, and an ended stream's calls are dropped). Guarded
	// by guestCalls.mu.
	pending map[uint64]*pendingGuestCall
}

// pendingGuestCall is one delivered call waiting for its result.
type pendingGuestCall struct {
	id      uint64 // node call_id
	guestID uint64 // the guest's call_id on gs
	gs      *guestStream
	ss      *callServerStream
	timer   *time.Timer
}

// guestCallRate is one VM's delivered-call window, owned by its keeper.
type guestCallRate struct {
	delivered []time.Time
}

// allow reports whether a call may be delivered at now and, when it may,
// records it.
func (r *guestCallRate) allow(now time.Time) bool {
	r.delivered = slices.DeleteFunc(r.delivered, func(t time.Time) bool { return now.Sub(t) >= time.Second })
	if len(r.delivered) >= guestCallMaxPerSecond {
		return false
	}
	r.delivered = append(r.delivered, now)
	return true
}

// guestCallFailure is the node → guest answer to a call that failed before
// the server answered.
func guestCallFailure(guestID uint64, code codes.Code, msg string) *nodev1.GuestCallResult {
	return &nodev1.GuestCallResult{CallId: guestID, Code: uint32(code), Message: msg}
}

// startSessionWorkLocked starts the per-session work of s (the guest-calls
// keeper, the health prober, the followers of command output and, for a guest
// not proven thawed after a snapshot, the settle). Every site that publishes
// READY calls it right after enterReadyLocked or rearmReadyLocked, with v.mu
// held; it never blocks. A nil s (rearm started nothing) is a no-op.
func (m *Manager) startSessionWorkLocked(s *readySession) {
	if s == nil {
		return
	}
	m.goSessionWork(func() { m.keepGuestCalls(s) })
	m.goSessionWork(func() { m.probeHealth(s) })
	m.goSessionWork(func() { m.followSession(s) })
	if s.vm.unthawed != nil {
		m.goSessionWork(func() { m.settleThaw(s) })
	}
}

// goSessionWork runs f on Manager.wg unless shutdown already waits for it:
// shutdown sets workClosed before wg.Wait, so every Add here happens before
// that Wait. A refused f belongs to a session the shutdown ends anyway. It
// reports whether f runs.
func (m *Manager) goSessionWork(f func()) bool {
	m.workMu.Lock()
	defer m.workMu.Unlock()
	if m.workClosed {
		return false
	}
	m.wg.Go(f)
	return true
}

// closeSessionWork refuses new session work. shutdown calls it before
// wg.Wait.
func (m *Manager) closeSessionWork() {
	m.workMu.Lock()
	m.workClosed = true
	m.workMu.Unlock()
}

// guestCallTimeout, guestCallBackoff and guestCallNow read the test seams
// with their production defaults.
func (m *Manager) guestCallTimeout() time.Duration {
	if m.callTimeout > 0 {
		return m.callTimeout
	}
	return defaultGuestCallTimeout
}

func (m *Manager) guestCallBackoff() (initial, ceiling time.Duration) {
	initial, ceiling = defaultGuestCallBackoff, defaultGuestCallBackoffMax
	if m.callBackoff > 0 {
		initial = m.callBackoff
	}
	if m.callBackoffMax > 0 {
		ceiling = m.callBackoffMax
	}
	return initial, max(initial, ceiling)
}

func (m *Manager) guestCallNow() time.Time {
	if m.callNow != nil {
		return m.callNow()
	}
	return time.Now()
}

// keepGuestCalls keeps one Guest.Calls stream open for session s until the
// session ends: it re-opens a stream that ended after a delay doubling from
// the initial backoff to the cap (reset by a stream that carried a call). A
// guest that answers UNIMPLEMENTED (an image without guest calls) is retried
// at the cap and logged once.
func (m *Manager) keepGuestCalls(s *readySession) {
	initial, ceiling := m.guestCallBackoff()
	backoff := initial
	rate := &guestCallRate{}
	loggedOld := false
	for {
		received, err := m.serveGuestStream(s, rate)
		if s.ctx.Err() != nil {
			return
		}
		var delay time.Duration
		if status.Code(err) == codes.Unimplemented {
			delay = ceiling
			if !loggedOld {
				loggedOld = true
				m.log.Info("node: guest agent has no guest calls; retrying", "sandbox", s.sandboxID, "every", ceiling)
			}
		} else {
			if received {
				backoff = initial
			}
			delay = backoff
			backoff = min(2*backoff, ceiling)
			// Only the code: a status message may carry guest data.
			m.log.Debug("node: guest calls stream ended", "sandbox", s.sandboxID, "code", status.Code(err), "retry_in", delay)
		}
		t := time.NewTimer(delay)
		select {
		case <-s.ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
	}
}

// serveGuestStream opens one Guest.Calls stream for s and serves it until it
// ends or the session does. received reports whether the guest sent
// anything; err is why the stream ended. Its sender goroutine and every
// pending call of the stream are gone when it returns.
func (m *Manager) serveGuestStream(s *readySession, rate *guestCallRate) (received bool, err error) {
	ctx, cancel := context.WithCancel(s.ctx)
	defer cancel()
	st, err := s.client.Calls(ctx)
	if err != nil {
		return false, err
	}
	gs := &guestStream{
		sandboxID: s.sandboxID,
		ctx:       ctx,
		cancel:    cancel,
		results:   make(chan *nodev1.GuestCallResult, guestCallMaxQueued),
		room:      make(chan struct{}, 1),
		refusals:  make(chan *nodev1.GuestCallResult),
		pending:   map[uint64]*pendingGuestCall{},
	}
	var wg sync.WaitGroup
	wg.Go(func() { gs.sendLoop(st) })
	defer func() {
		cancel()
		m.calls.dropGuest(gs)
		wg.Wait()
	}()
	for {
		call, err := st.Recv()
		if err != nil {
			return received, err
		}
		received = true
		// Backpressure: a guest that does not read its answers stops
		// being read.
		for gs.unsent.Load() >= guestCallMaxQueued {
			select {
			case <-gs.room:
			case <-ctx.Done():
				return received, ctx.Err()
			}
		}
		refusal := m.admitGuestCall(gs, rate, call)
		if refusal == nil {
			continue
		}
		select {
		case gs.refusals <- refusal:
		case <-ctx.Done():
			return received, ctx.Err()
		}
	}
}

// sendLoop is gs's only writer: it sends refusals and results to the guest
// until the stream ends. A failed send ends the stream.
func (gs *guestStream) sendLoop(st grpc.BidiStreamingClient[nodev1.GuestCallResult, nodev1.GuestCall]) {
	for {
		var res *nodev1.GuestCallResult
		delivered := false
		select {
		case <-gs.ctx.Done():
			return
		case res = <-gs.refusals:
		case res = <-gs.results:
			delivered = true
		}
		err := st.Send(res)
		if delivered {
			gs.unsent.Add(-1)
			select {
			case gs.room <- struct{}{}:
			default:
			}
		}
		if err != nil {
			gs.cancel()
			return
		}
	}
}

// admitGuestCall stamps, checks and dispatches one call from gs. It returns
// the refusal to send the guest, or nil when the call went to a server
// stream.
func (m *Manager) admitGuestCall(gs *guestStream, rate *guestCallRate, call *nodev1.GuestCall) *nodev1.GuestCallResult {
	guestID := call.GetCallId()
	if n := len(call.GetBody()); n > guestCallMaxBody {
		return guestCallFailure(guestID, codes.InvalidArgument, "guest call: body over 1 MiB")
	}
	gc := &m.calls
	gc.mu.Lock()
	defer gc.mu.Unlock()
	if len(gc.streams) == 0 {
		return guestCallFailure(guestID, codes.Unavailable, "guest call: no server stream open")
	}
	if len(gs.pending) >= guestCallMaxInFlight {
		return guestCallFailure(guestID, codes.ResourceExhausted, "guest call: too many calls in flight")
	}
	if !rate.allow(m.guestCallNow()) {
		return guestCallFailure(guestID, codes.ResourceExhausted, "guest call: too many calls per second")
	}
	ss := gc.streams[gc.next%uint64(len(gc.streams))]
	gc.next++
	p := &pendingGuestCall{id: gc.nextID.Add(1), guestID: guestID, gs: gs, ss: ss}
	if gc.pending == nil {
		gc.pending = map[uint64]*pendingGuestCall{}
	}
	gc.pending[p.id] = p
	gs.pending[p.id] = p
	ss.pending[p.id] = p
	gs.unsent.Add(1)
	// The node's own call: the sandbox id is the session's, whatever the
	// guest put in its message.
	ss.queue = append(ss.queue, &nodev1.GuestCall{
		CallId:    p.id,
		SandboxId: gs.sandboxID,
		Method:    call.GetMethod(),
		Path:      call.GetPath(),
		Body:      call.GetBody(),
	})
	select {
	case ss.wake <- struct{}{}:
	default:
	}
	// The callback takes gc.mu, so it cannot run before p.timer is set.
	id := p.id
	p.timer = time.AfterFunc(m.guestCallTimeout(), func() { gc.timeout(id) })
	return nil
}

// finishLocked answers p to its guest stream with res and forgets it.
// gc.mu must be held.
func (gc *guestCalls) finishLocked(p *pendingGuestCall, res *nodev1.GuestCallResult) {
	gc.forgetLocked(p)
	res.CallId = p.guestID
	select {
	case p.gs.results <- res:
	default:
		// Unreachable: the keeper admits only while unsent is below the
		// channel's capacity. Never block under gc.mu.
		p.gs.unsent.Add(-1)
	}
}

// forgetLocked removes p from every map and stops its timer. gc.mu must be
// held.
func (gc *guestCalls) forgetLocked(p *pendingGuestCall) {
	delete(gc.pending, p.id)
	delete(p.gs.pending, p.id)
	delete(p.ss.pending, p.id)
	p.timer.Stop()
}

// timeout fails call id with DEADLINE_EXCEEDED if it is still pending.
func (gc *guestCalls) timeout(id uint64) {
	gc.mu.Lock()
	defer gc.mu.Unlock()
	if p := gc.pending[id]; p != nil {
		gc.finishLocked(p, guestCallFailure(0, codes.DeadlineExceeded, "guest call: no result in time"))
	}
}

// dropGuest forgets every pending call of a guest stream that ended: their
// answers have nowhere to go (the guest fails them itself).
func (gc *guestCalls) dropGuest(gs *guestStream) {
	gc.mu.Lock()
	defer gc.mu.Unlock()
	for _, p := range gs.pending {
		gc.forgetLocked(p)
	}
}

// register adds a server stream to the round robin.
func (gc *guestCalls) register() *callServerStream {
	ss := &callServerStream{wake: make(chan struct{}, 1), pending: map[uint64]*pendingGuestCall{}}
	gc.mu.Lock()
	gc.streams = append(gc.streams, ss)
	gc.mu.Unlock()
	return ss
}

// unregister removes ss and fails its calls without a result with
// UNAVAILABLE: a call is never re-sent elsewhere. It is idempotent.
func (gc *guestCalls) unregister(ss *callServerStream) {
	gc.mu.Lock()
	defer gc.mu.Unlock()
	if ss.gone {
		return
	}
	ss.gone = true
	gc.streams = slices.DeleteFunc(gc.streams, func(s *callServerStream) bool { return s == ss })
	ss.queue = nil
	for _, p := range ss.pending {
		gc.finishLocked(p, guestCallFailure(0, codes.Unavailable, "guest call: the server stream ended before the result"))
	}
}

// result routes one server result on ss to its guest. A result for an id
// that is unknown, finished or was not delivered on ss is ignored; the
// server's code and message are ignored on this leg.
func (gc *guestCalls) result(ss *callServerStream, res *nodev1.GuestCallResult) {
	gc.mu.Lock()
	defer gc.mu.Unlock()
	p := gc.pending[res.GetCallId()]
	if p == nil || p.ss != ss {
		return
	}
	if len(res.GetBody()) > guestCallMaxBody {
		gc.finishLocked(p, guestCallFailure(0, codes.Internal, "guest call: result body over 1 MiB"))
		return
	}
	gc.finishLocked(p, &nodev1.GuestCallResult{
		Status:      res.GetStatus(),
		ContentType: res.GetContentType(),
		Body:        res.GetBody(),
	})
}

// take returns the calls queued on ss that are still pending.
func (gc *guestCalls) take(ss *callServerStream) []*nodev1.GuestCall {
	gc.mu.Lock()
	defer gc.mu.Unlock()
	batch := slices.DeleteFunc(ss.queue, func(c *nodev1.GuestCall) bool { return gc.pending[c.GetCallId()] == nil })
	ss.queue = nil
	return batch
}

// registered reports the number of registered server streams.
func (gc *guestCalls) registered() int {
	gc.mu.Lock()
	defer gc.mu.Unlock()
	return len(gc.streams)
}

// GuestCalls implements nodev1.NodeServer (node.proto: GuestCalls): the
// stream joins the round robin until it ends; then only its own calls in
// flight fail, with UNAVAILABLE.
func (m *Manager) GuestCalls(stream grpc.BidiStreamingServer[nodev1.GuestCallResult, nodev1.GuestCall]) error {
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	gc := &m.calls
	ss := gc.register()
	sent := make(chan struct{})
	go func() {
		defer close(sent)
		defer gc.unregister(ss) // a failed send ends the stream's calls at once
		for {
			select {
			case <-ctx.Done():
				return
			case <-ss.wake:
			}
			if ctx.Err() != nil {
				return
			}
			for _, call := range gc.take(ss) {
				// Once the handler is ending, the sender touches gc only
				// through the idempotent unregister.
				if ctx.Err() != nil {
					return
				}
				if err := stream.Send(call); err != nil {
					return
				}
			}
		}
	}()
	var err error
	for {
		res, rerr := stream.Recv()
		if rerr != nil {
			if !errors.Is(rerr, io.EOF) {
				err = rerr
			}
			break
		}
		gc.result(ss, res)
	}
	gc.unregister(ss)
	cancel()
	// A Send blocked on flow control (a server that half-closed and stopped
	// reading) unblocks only when this handler returns, so the wait for the
	// sender is bounded; the sender then ends with the stream.
	t := time.NewTimer(guestCallSenderGrace)
	defer t.Stop()
	select {
	case <-sent:
	case <-t.C:
	}
	return err
}
