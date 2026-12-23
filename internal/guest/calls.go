package guest

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// guestCalls is the state of the guest-call channel: the one active Calls
// stream and the calls waiting for a result on it. The zero value is ready to
// use. mu is never held across I/O.
type guestCalls struct {
	mu      sync.Mutex
	current *callStream // nil while the node has no Calls stream open
	closed  bool        // the service shut down; no new stream is accepted
}

// callStream is one Calls stream.
type callStream struct {
	stream grpc.BidiStreamingServer[nodev1.GuestCallResult, nodev1.GuestCall]
	// sendSlot serializes stream.Send, which is not goroutine-safe: hold its
	// one token to send. It is a channel and not a mutex because Send blocks
	// while the node does not read, and the calls queued behind it must still
	// honor their timeout and cancellation. Order: sendSlot, then
	// guestCalls.mu (taken briefly, released before Send).
	sendSlot chan struct{}
	// ended is closed when the agent gives the stream up (a newer one
	// replaced it, or the service shut down), after endErr is set.
	ended  chan struct{}
	endErr error

	// Guarded by guestCalls.mu.
	lastID uint64
	// pending maps a call_id to the channel its one result is delivered on
	// (buffered 1). Whoever removes an entry owns the send. nil once the
	// stream is finished.
	pending map[uint64]chan *nodev1.GuestCallResult
}

func newCallStream(stream grpc.BidiStreamingServer[nodev1.GuestCallResult, nodev1.GuestCall]) *callStream {
	return &callStream{
		stream:   stream,
		sendSlot: make(chan struct{}, 1),
		ended:    make(chan struct{}),
		pending:  map[uint64]chan *nodev1.GuestCallResult{},
	}
}

// Calls serves the node's reverse channel for in-VM tools: the guest sends one
// GuestCall per request made on its unix socket and the node answers each with
// a GuestCallResult.
//
// At most one stream is active. A new stream replaces the current one: the old
// stream's calls in flight fail with UNAVAILABLE and its handler returns
// ABORTED. When a stream ends for any reason its calls in flight fail with
// UNAVAILABLE; a call is never re-sent. The handler returns nil when the node
// half-closes the stream, and UNAVAILABLE when the agent shuts down.
func (s *Service) Calls(stream grpc.BidiStreamingServer[nodev1.GuestCallResult, nodev1.GuestCall]) error {
	cs := newCallStream(stream)
	if err := s.calls.attach(cs); err != nil {
		return err
	}
	defer s.calls.finish(cs, "the channel to the node was lost during the call")

	// Recv blocks until the stream ends, and a server stream only ends early
	// when its handler returns. So it runs apart from the handler, which can
	// then give the stream up at any time; returning cancels the stream, which
	// makes Recv fail and ends the goroutine. After the stream is finished the
	// goroutine can only look a call_id up in a nil map.
	recvErr := make(chan error, 1)
	go func() {
		for {
			res, err := stream.Recv()
			if err != nil {
				recvErr <- err
				return
			}
			s.calls.deliver(cs, res)
		}
	}()

	select {
	case err := <-recvErr:
		if errors.Is(err, io.EOF) {
			return nil
		}
		return err
	case <-cs.ended:
		return cs.endErr
	}
}

// attach makes cs the active stream, ending the one it replaces.
func (c *guestCalls) attach(cs *callStream) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return status.Error(codes.Unavailable, "guest agent is shutting down")
	}
	old := c.current
	c.current = cs
	c.mu.Unlock()
	if old != nil {
		c.end(old, status.Error(codes.Aborted, "replaced by a newer Calls stream"),
			"the channel to the node was replaced during the call")
	}
	return nil
}

// shutdown ends the active stream and refuses new ones, so a graceful stop of
// the gRPC server does not wait for the node to hang up.
func (c *guestCalls) shutdown() {
	c.mu.Lock()
	c.closed = true
	cs := c.current
	c.current = nil
	c.mu.Unlock()
	if cs != nil {
		c.end(cs, status.Error(codes.Unavailable, "guest agent is shutting down"),
			"the guest agent is shutting down")
	}
}

// end fails cs's calls and tells its handler to return err. Only the caller
// that took cs out of c.current may call it, so it runs once per stream.
func (c *guestCalls) end(cs *callStream, err error, reason string) {
	c.finish(cs, reason)
	cs.endErr = err
	close(cs.ended)
}

// finish detaches cs and fails every call still waiting on it with
// UNAVAILABLE. It is safe to call more than once.
func (c *guestCalls) finish(cs *callStream, reason string) {
	c.mu.Lock()
	if c.current == cs {
		c.current = nil
	}
	pending := cs.pending
	cs.pending = nil
	c.mu.Unlock()
	for id, ch := range pending {
		ch <- callFailure(id, codes.Unavailable, reason)
	}
}

// deliver hands a result to the call waiting for it. A result for an unknown
// or finished call_id is ignored.
func (c *guestCalls) deliver(cs *callStream, res *nodev1.GuestCallResult) {
	if ch := c.take(cs, res.GetCallId()); ch != nil {
		ch <- res
	}
}

// take removes and returns the channel of a pending call, or nil.
func (c *guestCalls) take(cs *callStream, id uint64) chan *nodev1.GuestCallResult {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := cs.pending[id]
	delete(cs.pending, id)
	return ch
}

// register assigns the next call_id on the active stream. ok is false when
// there is none.
func (c *guestCalls) register() (cs *callStream, id uint64, result <-chan *nodev1.GuestCallResult, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	cs = c.current
	if cs == nil || cs.pending == nil {
		return nil, 0, nil, false
	}
	cs.lastID++
	ch := make(chan *nodev1.GuestCallResult, 1)
	cs.pending[cs.lastID] = ch
	return cs, cs.lastID, ch, true
}

// waiting reports whether the call is still pending on cs.
func (c *guestCalls) waiting(cs *callStream, id uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := cs.pending[id]
	return ok
}

// send writes call on cs, unless the call already failed while it waited for
// its turn. The caller holds the send slot; send releases it.
func (c *guestCalls) send(cs *callStream, call *nodev1.GuestCall) error {
	defer func() { <-cs.sendSlot }()
	if !c.waiting(cs, call.GetCallId()) {
		return nil
	}
	return cs.stream.Send(call)
}

// do sends one request to the node and waits for its result, for ctx or for
// timeout. It always returns a result; a call that failed before the platform
// answered has a nonzero code. sandbox_id stays empty: the node stamps it.
//
// The wait for the send slot honors ctx and timeout too. A Send in progress
// cannot be interrupted: it returns when the node reads or the stream ends.
func (c *guestCalls) do(ctx context.Context, timeout time.Duration, method, path string, body []byte) *nodev1.GuestCallResult {
	cs, id, result, ok := c.register()
	if !ok {
		return callFailure(0, codes.Unavailable, "no channel to the node")
	}
	// Dropping the entry on the way out makes a late result ignored.
	defer c.take(cs, id)
	expired := time.NewTimer(timeout)
	defer expired.Stop()
	// A nil channel once the call is sent: only the first loop iteration
	// competes for the send slot.
	slot := cs.sendSlot
	for {
		select {
		case slot <- struct{}{}:
			slot = nil
			if err := c.send(cs, &nodev1.GuestCall{CallId: id, Method: method, Path: path, Body: body}); err != nil {
				return callFailure(id, codes.Unavailable, "could not send the call to the node")
			}
		case res := <-result:
			return res
		case <-ctx.Done():
			return callFailure(id, codes.Unavailable, "the request was canceled")
		case <-expired.C:
			return callFailure(id, codes.DeadlineExceeded, "no result from the node in time")
		}
	}
}

// callFailure is the result of a call the agent fails itself.
func callFailure(id uint64, code codes.Code, message string) *nodev1.GuestCallResult {
	return &nodev1.GuestCallResult{CallId: id, Code: uint32(code), Message: message}
}
