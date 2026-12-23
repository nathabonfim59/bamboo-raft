package node

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// callsWait bounds every wait of the guest-call tests.
const callsWait = 10 * time.Second

// callsFakeGuest plays the guest side of Guest.Calls: every stream the node
// opens is announced on opened. refuse > 0 answers that many opens with
// refuseCode instead.
type callsFakeGuest struct {
	opened     chan *callsGuestConn
	attempts   atomic.Int32
	refuse     atomic.Int32
	refuseCode codes.Code
}

func newCallsFakeGuest() *callsFakeGuest {
	return &callsFakeGuest{opened: make(chan *callsGuestConn, 16)}
}

// callsGuestServer is a guest whose Calls the test controls; every other
// RPC is the real guest service's.
type callsGuestServer struct {
	guestv1.GuestServer
	fg *callsFakeGuest
}

// callsGuestConn is one Guest.Calls stream the node opened.
type callsGuestConn struct {
	st      grpc.BidiStreamingServer[nodev1.GuestCallResult, nodev1.GuestCall]
	results chan *nodev1.GuestCallResult
	quit    chan struct{} // closed by the test: the guest ends the stream
	done    chan struct{} // closed when the handler returned
}

func (g callsGuestServer) Calls(st grpc.BidiStreamingServer[nodev1.GuestCallResult, nodev1.GuestCall]) error {
	g.fg.attempts.Add(1)
	if g.fg.refuse.Load() > 0 {
		g.fg.refuse.Add(-1)
		return status.Error(g.fg.refuseCode, "test refusal")
	}
	c := &callsGuestConn{
		st:      st,
		results: make(chan *nodev1.GuestCallResult, 64),
		quit:    make(chan struct{}),
		done:    make(chan struct{}),
	}
	defer close(c.done)
	g.fg.opened <- c
	recvDone := make(chan struct{})
	go func() {
		defer close(recvDone)
		for {
			res, err := st.Recv()
			if err != nil {
				return
			}
			select {
			case c.results <- res:
			case <-st.Context().Done():
				return
			}
		}
	}()
	select {
	case <-c.quit:
		return nil // ending the handler ends the stream and its Recv
	case <-recvDone:
		return nil
	}
}

// next waits for the node to open a stream.
func (fg *callsFakeGuest) next(t *testing.T) *callsGuestConn {
	t.Helper()
	select {
	case c := <-fg.opened:
		return c
	case <-time.After(callsWait):
		t.Fatal("the node never opened Guest.Calls")
		return nil
	}
}

// send sends one call as the guest.
func (c *callsGuestConn) send(t *testing.T, call *nodev1.GuestCall) {
	t.Helper()
	if err := c.st.Send(call); err != nil {
		t.Fatalf("guest send: %v", err)
	}
}

// result waits for the next answer the guest gets.
func (c *callsGuestConn) result(t *testing.T) *nodev1.GuestCallResult {
	t.Helper()
	select {
	case res := <-c.results:
		return res
	case <-time.After(callsWait):
		t.Fatal("the guest got no answer")
		return nil
	}
}

// quiet checks that the guest gets nothing for d.
func (c *callsGuestConn) quiet(t *testing.T, d time.Duration) {
	t.Helper()
	select {
	case res := <-c.results:
		t.Fatalf("the guest got an unexpected answer %v", res)
	case <-time.After(d):
	}
}

// call sends one call and returns its answer, checking its call_id.
func (c *callsGuestConn) call(t *testing.T, guestID uint64, body []byte) *nodev1.GuestCallResult {
	t.Helper()
	c.send(t, &nodev1.GuestCall{CallId: guestID, Method: "POST", Path: "/api/v1/sandboxes/self/host", Body: body})
	res := c.result(t)
	if res.GetCallId() != guestID {
		t.Fatalf("answer call_id %d, want %d", res.GetCallId(), guestID)
	}
	return res
}

// callsWantCode checks a node → guest failure answer.
func callsWantCode(t *testing.T, res *nodev1.GuestCallResult, want codes.Code) {
	t.Helper()
	if got := codes.Code(res.GetCode()); got != want || res.GetStatus() != 0 {
		t.Fatalf("answer code %s status %d (%q), want code %s", got, res.GetStatus(), res.GetMessage(), want)
	}
}

// callsServer is one GuestCalls stream opened by the test as the server.
// With auto set, every call is answered at once with 200 and its path as
// the body; otherwise calls queue on calls for the test to answer.
type callsServer struct {
	st     grpc.BidiStreamingClient[nodev1.GuestCallResult, nodev1.GuestCall]
	cancel context.CancelFunc
	calls  chan *nodev1.GuestCall
	done   chan struct{}
}

// callsEnv is a node with one READY VM whose guest Calls the test plays.
type callsEnv struct {
	h      *harness
	fg     *callsFakeGuest
	client nodev1.NodeClient
	id     string
	guest  *callsGuestConn
}

func newCallsEnv(t *testing.T, seams func(*Manager), log *slog.Logger) *callsEnv {
	t.Helper()
	fg := newCallsFakeGuest()
	h := newHarness(t, harnessOptions{
		wrapGuest: func(g guestv1.GuestServer) guestv1.GuestServer { return callsGuestServer{GuestServer: g, fg: fg} },
		configure: func(cfg *Config) {
			if log != nil {
				cfg.Log = log
			}
		},
	})
	if seams != nil {
		seams(h.mg) // before any VM: the keeper reads them
	}
	e := &callsEnv{h: h, fg: fg, client: startNodeClient(t, h), id: "bx_ca22ca22"}
	h.create(e.id, nil)
	e.guest = fg.next(t)
	return e
}

// serve opens a server stream and waits until the node registered it.
func (e *callsEnv) serve(t *testing.T, auto bool) *callsServer {
	t.Helper()
	before := e.h.mg.calls.registered()
	ctx, cancel := context.WithCancel(t.Context())
	st, err := e.client.GuestCalls(ctx)
	if err != nil {
		cancel()
		t.Fatalf("GuestCalls: %v", err)
	}
	s := &callsServer{st: st, cancel: cancel, calls: make(chan *nodev1.GuestCall, 64), done: make(chan struct{})}
	go func() {
		defer close(s.done)
		for {
			call, err := st.Recv()
			if err != nil {
				return
			}
			if auto {
				if err := st.Send(&nodev1.GuestCallResult{CallId: call.GetCallId(), Status: 200, ContentType: "text/plain", Body: []byte(call.GetPath())}); err != nil {
					return
				}
				continue
			}
			select {
			case s.calls <- call:
			case <-ctx.Done():
				return
			}
		}
	}()
	t.Cleanup(s.stop)
	deadline := time.Now().Add(callsWait)
	for e.h.mg.calls.registered() != before+1 {
		if time.Now().After(deadline) {
			t.Fatal("the node never registered the server stream")
		}
		time.Sleep(5 * time.Millisecond)
	}
	return s
}

// stop ends the stream and waits for its reader.
func (s *callsServer) stop() { s.cancel(); <-s.done }

// next waits for the next call delivered to this stream.
func (s *callsServer) next(t *testing.T) *nodev1.GuestCall {
	t.Helper()
	select {
	case call := <-s.calls:
		return call
	case <-time.After(callsWait):
		t.Fatal("the server stream got no call")
		return nil
	}
}

// quiet checks that the stream gets no call for d.
func (s *callsServer) quiet(t *testing.T, d time.Duration) {
	t.Helper()
	select {
	case call := <-s.calls:
		t.Fatalf("the server stream got an unexpected call %v", call)
	case <-time.After(d):
	}
}

// answer sends one result.
func (s *callsServer) answer(t *testing.T, res *nodev1.GuestCallResult) {
	t.Helper()
	if err := s.st.Send(res); err != nil {
		t.Fatalf("server send: %v", err)
	}
}

// callsClock is an injectable clock.
type callsClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *callsClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *callsClock) advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

// TestGuestCallsStampsSandboxID proves the node overwrites the guest's
// sandbox_id with the VM's, numbers calls itself and answers the guest under
// the guest's own call_id with the server's status, content type and body.
func TestGuestCallsStampsSandboxID(t *testing.T) {
	e := newCallsEnv(t, nil, nil)
	info, err := e.h.mg.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !info.GetGuestCalls() {
		t.Error("Info.guest_calls = false")
	}
	srv := e.serve(t, false)

	spoofed := ids.Sandbox()
	body := []byte(`{"port":3000}`)
	e.guest.send(t, &nodev1.GuestCall{CallId: 77, SandboxId: spoofed, Method: "POST", Path: "/api/v1/sandboxes/self/host", Body: body})
	call := srv.next(t)
	if call.GetSandboxId() != e.id {
		t.Errorf("server saw sandbox_id %q, want %q (guest sent %q)", call.GetSandboxId(), e.id, spoofed)
	}
	if call.GetMethod() != "POST" || call.GetPath() != "/api/v1/sandboxes/self/host" || !bytes.Equal(call.GetBody(), body) {
		t.Errorf("server saw %s %s %q", call.GetMethod(), call.GetPath(), call.GetBody())
	}
	if call.GetCallId() == 0 {
		t.Error("node call_id 0")
	}
	// The server's code and message are ignored on this leg.
	srv.answer(t, &nodev1.GuestCallResult{CallId: call.GetCallId(), Status: 201, ContentType: "application/json", Body: []byte(`{"ok":true}`), Code: uint32(codes.NotFound), Message: "server text"})
	res := e.guest.result(t)
	if res.GetCallId() != 77 || res.GetStatus() != 201 || res.GetContentType() != "application/json" ||
		string(res.GetBody()) != `{"ok":true}` || res.GetCode() != 0 || res.GetMessage() != "" {
		t.Fatalf("guest got %v", res)
	}

	// A second call with the same guest id gets a new node call_id; a
	// result for an unknown id is ignored.
	e.guest.send(t, &nodev1.GuestCall{CallId: 77, Method: "GET", Path: "/api/v1/sandboxes/self"})
	second := srv.next(t)
	if second.GetCallId() == call.GetCallId() {
		t.Errorf("two calls share node call_id %d", call.GetCallId())
	}
	srv.answer(t, &nodev1.GuestCallResult{CallId: second.GetCallId() + 1000, Status: 500})
	srv.answer(t, &nodev1.GuestCallResult{CallId: call.GetCallId(), Status: 500}) // finished
	srv.answer(t, &nodev1.GuestCallResult{CallId: second.GetCallId(), Status: 200})
	if res := e.guest.result(t); res.GetCallId() != 77 || res.GetStatus() != 200 {
		t.Fatalf("guest got %v, want the second call's 200", res)
	}
	e.guest.quiet(t, 50*time.Millisecond)
}

// TestGuestCallsNodeCallIDsUnique: two VMs whose guests use the same call
// ids get distinct node call ids, each stamped with its own VM.
func TestGuestCallsNodeCallIDsUnique(t *testing.T) {
	e := newCallsEnv(t, nil, nil)
	const other = "bx_ca22ca23"
	e.h.create(other, nil)
	otherGuest := e.fg.next(t)
	srv := e.serve(t, false)

	seen := map[uint64]string{}
	for range 3 {
		for _, g := range []*callsGuestConn{e.guest, otherGuest} {
			g.send(t, &nodev1.GuestCall{CallId: 1, Method: "GET", Path: "/api/v1/sandboxes/self"})
			call := srv.next(t)
			if prev, dup := seen[call.GetCallId()]; dup {
				t.Fatalf("node call_id %d used twice (%s, %s)", call.GetCallId(), prev, call.GetSandboxId())
			}
			seen[call.GetCallId()] = call.GetSandboxId()
			srv.answer(t, &nodev1.GuestCallResult{CallId: call.GetCallId(), Status: 200, Body: []byte(call.GetSandboxId())})
			// Each answer goes to the guest that made the call.
			if res := g.result(t); res.GetCallId() != 1 || string(res.GetBody()) != call.GetSandboxId() {
				t.Fatalf("guest got %v for %s", res, call.GetSandboxId())
			}
		}
	}
	for _, sandbox := range seen {
		if sandbox != e.id && sandbox != other {
			t.Errorf("stamped sandbox_id %q", sandbox)
		}
	}
}

// TestGuestCallsNoStream: without a server stream the guest gets UNAVAILABLE
// at once.
func TestGuestCallsNoStream(t *testing.T) {
	e := newCallsEnv(t, nil, nil)
	e.guest.send(t, &nodev1.GuestCall{CallId: 5, Method: "GET", Path: "/api/v1/sandboxes/self"})
	res := e.guest.result(t)
	if res.GetCallId() != 5 {
		t.Fatalf("answer call_id %d, want 5", res.GetCallId())
	}
	callsWantCode(t, res, codes.Unavailable)
}

// TestGuestCallsRoundRobin: two server streams share the calls, each call
// going to exactly one of them, and results come back under the guest's ids.
func TestGuestCallsRoundRobin(t *testing.T) {
	e := newCallsEnv(t, nil, nil)
	a, b := e.serve(t, false), e.serve(t, false)
	const n = 6
	var onA, onB int
	for i := range uint64(n) {
		e.guest.send(t, &nodev1.GuestCall{CallId: 100 + i, Method: "GET", Path: fmt.Sprintf("/p/%d", i)})
		// Answer each call at once on the stream that got it: the test
		// stays under the in-flight limit.
		var srv *callsServer
		var c *nodev1.GuestCall
		select {
		case c = <-a.calls:
			srv = a
			onA++
		case c = <-b.calls:
			srv = b
			onB++
		case <-time.After(callsWait):
			t.Fatalf("call %d reached no stream", i)
		}
		srv.answer(t, &nodev1.GuestCallResult{CallId: c.GetCallId(), Status: 200, Body: []byte(c.GetPath())})
		res := e.guest.result(t)
		if res.GetCallId() != 100+i || string(res.GetBody()) != fmt.Sprintf("/p/%d", i) {
			t.Fatalf("call %d: guest got %v", i, res)
		}
	}
	if onA != n/2 || onB != n/2 {
		t.Fatalf("calls per stream %d/%d, want %d each", onA, onB, n/2)
	}
	a.quiet(t, 50*time.Millisecond)
	b.quiet(t, 0)
}

// TestGuestCallsStreamLost: a server stream that ends fails only its own
// calls in flight with UNAVAILABLE; they are never re-sent, and calls on the
// other stream continue.
func TestGuestCallsStreamLost(t *testing.T) {
	e := newCallsEnv(t, nil, nil)
	a, b := e.serve(t, false), e.serve(t, false)
	e.guest.send(t, &nodev1.GuestCall{CallId: 1, Method: "POST", Path: "/one"})
	e.guest.send(t, &nodev1.GuestCall{CallId: 2, Method: "POST", Path: "/two"})
	onA, onB := a.next(t), b.next(t)
	if onA.GetPath() != "/one" || onB.GetPath() != "/two" {
		t.Fatalf("a got %s, b got %s", onA.GetPath(), onB.GetPath())
	}

	a.stop()
	res := e.guest.result(t)
	if res.GetCallId() != 1 {
		t.Fatalf("answer for call %d, want 1", res.GetCallId())
	}
	callsWantCode(t, res, codes.Unavailable)
	b.quiet(t, 100*time.Millisecond) // call 1 is never re-sent

	b.answer(t, &nodev1.GuestCallResult{CallId: onB.GetCallId(), Status: 202})
	if res := e.guest.result(t); res.GetCallId() != 2 || res.GetStatus() != 202 {
		t.Fatalf("guest got %v, want call 2's 202", res)
	}
	// New calls go to the remaining stream.
	e.guest.send(t, &nodev1.GuestCall{CallId: 3, Method: "GET", Path: "/three"})
	if c := b.next(t); c.GetPath() != "/three" {
		t.Fatalf("b got %s", c.GetPath())
	}
}

// TestGuestCallsInFlightLimit: with 8 calls of the VM unanswered at the
// server the 9th is RESOURCE_EXHAUSTED; once one is answered the next call
// is delivered again.
func TestGuestCallsInFlightLimit(t *testing.T) {
	clock := &callsClock{now: time.Unix(1_000_000, 0)}
	e := newCallsEnv(t, func(m *Manager) { m.callNow = clock.Now }, nil)
	srv := e.serve(t, false)
	var held []*nodev1.GuestCall
	for i := range uint64(guestCallMaxInFlight) {
		e.guest.send(t, &nodev1.GuestCall{CallId: i + 1, Method: "GET", Path: "/held"})
		held = append(held, srv.next(t))
	}
	e.guest.send(t, &nodev1.GuestCall{CallId: 9, Method: "GET", Path: "/ninth"})
	res := e.guest.result(t)
	if res.GetCallId() != 9 {
		t.Fatalf("answer call_id %d, want 9", res.GetCallId())
	}
	callsWantCode(t, res, codes.ResourceExhausted)
	srv.quiet(t, 50*time.Millisecond)

	srv.answer(t, &nodev1.GuestCallResult{CallId: held[0].GetCallId(), Status: 200})
	if res := e.guest.result(t); res.GetCallId() != 1 || res.GetStatus() != 200 {
		t.Fatalf("guest got %v", res)
	}
	clock.advance(time.Second) // stay clear of the rate limit
	e.guest.send(t, &nodev1.GuestCall{CallId: 10, Method: "GET", Path: "/tenth"})
	if c := srv.next(t); c.GetPath() != "/tenth" {
		t.Fatalf("server got %s", c.GetPath())
	}
}

// TestGuestCallsRateLimit: more than 10 calls of a VM delivered in the last
// rolling second are RESOURCE_EXHAUSTED; refused calls do not use the
// window up, and it frees as the clock moves.
func TestGuestCallsRateLimit(t *testing.T) {
	clock := &callsClock{now: time.Unix(1_000_000, 0)}
	e := newCallsEnv(t, func(m *Manager) { m.callNow = clock.Now }, nil)

	// Refusals before any delivery: no stream (UNAVAILABLE) and an
	// oversized body (INVALID_ARGUMENT). They must not count.
	var id uint64
	for range 2 * guestCallMaxPerSecond {
		id++
		callsWantCode(t, e.guest.call(t, id, nil), codes.Unavailable)
	}
	e.serve(t, true)
	for range 2 * guestCallMaxPerSecond {
		id++
		callsWantCode(t, e.guest.call(t, id, make([]byte, guestCallMaxBody+1)), codes.InvalidArgument)
	}

	for i := range guestCallMaxPerSecond {
		id++
		if res := e.guest.call(t, id, nil); res.GetStatus() != 200 {
			t.Fatalf("call %d of the second: %v", i+1, res)
		}
		clock.advance(50 * time.Millisecond) // 10 calls within 500 ms
	}
	id++
	callsWantCode(t, e.guest.call(t, id, nil), codes.ResourceExhausted)
	// The rate refusal itself does not count either: after the oldest
	// delivery leaves the window exactly one more call fits.
	clock.advance(500 * time.Millisecond) // the first delivery is now 1 s old
	id++
	if res := e.guest.call(t, id, nil); res.GetStatus() != 200 {
		t.Fatalf("call after the window moved: %v", res)
	}
	id++
	callsWantCode(t, e.guest.call(t, id, nil), codes.ResourceExhausted)
	clock.advance(time.Second)
	id++
	if res := e.guest.call(t, id, nil); res.GetStatus() != 200 {
		t.Fatalf("call a second later: %v", res)
	}
}

// TestGuestCallsBodyLimits: a call body over 1 MiB is INVALID_ARGUMENT
// without reaching the server, 1 MiB exactly is delivered, and a result body
// over 1 MiB is INTERNAL to the guest.
func TestGuestCallsBodyLimits(t *testing.T) {
	e := newCallsEnv(t, nil, nil)
	srv := e.serve(t, false)

	callsWantCode(t, e.guest.call(t, 1, make([]byte, guestCallMaxBody+1)), codes.InvalidArgument)
	srv.quiet(t, 50*time.Millisecond)

	e.guest.send(t, &nodev1.GuestCall{CallId: 2, Method: "POST", Path: "/max", Body: make([]byte, guestCallMaxBody)})
	call := srv.next(t)
	if len(call.GetBody()) != guestCallMaxBody {
		t.Fatalf("server got %d bytes", len(call.GetBody()))
	}
	srv.answer(t, &nodev1.GuestCallResult{CallId: call.GetCallId(), Status: 200, Body: make([]byte, guestCallMaxBody+1)})
	res := e.guest.result(t)
	if res.GetCallId() != 2 {
		t.Fatalf("answer call_id %d, want 2", res.GetCallId())
	}
	callsWantCode(t, res, codes.Internal)

	e.guest.send(t, &nodev1.GuestCall{CallId: 3, Method: "GET", Path: "/max-result"})
	call = srv.next(t)
	srv.answer(t, &nodev1.GuestCallResult{CallId: call.GetCallId(), Status: 200, Body: make([]byte, guestCallMaxBody)})
	if res := e.guest.result(t); res.GetCallId() != 3 || res.GetStatus() != 200 || len(res.GetBody()) != guestCallMaxBody {
		t.Fatalf("guest got call %d status %d with %d bytes", res.GetCallId(), res.GetStatus(), len(res.GetBody()))
	}
}

// TestGuestCallsTimeout: a call without a result in time is
// DEADLINE_EXCEEDED to the guest; the late result is ignored and frees
// nothing twice.
func TestGuestCallsTimeout(t *testing.T) {
	e := newCallsEnv(t, func(m *Manager) { m.callTimeout = 100 * time.Millisecond }, nil)
	srv := e.serve(t, false)
	e.guest.send(t, &nodev1.GuestCall{CallId: 4, Method: "GET", Path: "/slow"})
	call := srv.next(t)
	res := e.guest.result(t)
	if res.GetCallId() != 4 {
		t.Fatalf("answer call_id %d, want 4", res.GetCallId())
	}
	callsWantCode(t, res, codes.DeadlineExceeded)

	srv.answer(t, &nodev1.GuestCallResult{CallId: call.GetCallId(), Status: 200})
	e.guest.quiet(t, 100*time.Millisecond)

	e.guest.send(t, &nodev1.GuestCall{CallId: 5, Method: "GET", Path: "/fast"})
	call = srv.next(t)
	srv.answer(t, &nodev1.GuestCallResult{CallId: call.GetCallId(), Status: 204})
	if res := e.guest.result(t); res.GetCallId() != 5 || res.GetStatus() != 204 {
		t.Fatalf("guest got %v", res)
	}
	e.h.mg.calls.mu.Lock()
	left := len(e.h.mg.calls.pending)
	e.h.mg.calls.mu.Unlock()
	if left != 0 {
		t.Fatalf("%d calls still pending", left)
	}
}

// callsKeepers counts the goroutines running keepGuestCalls.
func callsKeepers() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return strings.Count(string(buf[:n]), "node.(*Manager).keepGuestCalls(")
		}
		buf = make([]byte, 2*len(buf))
	}
}

// callsWaitKeepers waits until exactly want keepers run.
func callsWaitKeepers(t *testing.T, want int) {
	t.Helper()
	deadline := time.Now().Add(callsWait)
	for {
		got := callsKeepers()
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d guest-call keepers running, want %d", got, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestGuestCallsSessionLifecycle: StopVM ends the keeper, its guest stream
// and the VM's calls in flight (timers stopped, nothing pending), StartVM
// opens a new stream, and a guest that ends its stream gets a new one.
func TestGuestCallsSessionLifecycle(t *testing.T) {
	e := newCallsEnv(t, func(m *Manager) {
		m.callBackoff = 5 * time.Millisecond
		m.callBackoffMax = 20 * time.Millisecond
	}, nil)
	callsWaitKeepers(t, 1)
	srv := e.serve(t, false)

	// The guest ends its stream: the keeper opens a new one, and the
	// call in flight on the old one is dropped.
	e.guest.send(t, &nodev1.GuestCall{CallId: 1, Method: "GET", Path: "/old"})
	old := srv.next(t)
	close(e.guest.quit)
	<-e.guest.done
	fresh := e.fg.next(t)
	callsWaitPending(t, e.h.mg, 0)
	srv.answer(t, &nodev1.GuestCallResult{CallId: old.GetCallId(), Status: 200})
	fresh.quiet(t, 50*time.Millisecond)
	fresh.send(t, &nodev1.GuestCall{CallId: 2, Method: "GET", Path: "/fresh"})
	call := srv.next(t)
	srv.answer(t, &nodev1.GuestCallResult{CallId: call.GetCallId(), Status: 200})
	if res := fresh.result(t); res.GetCallId() != 2 || res.GetStatus() != 200 {
		t.Fatalf("guest got %v", res)
	}

	// StopVM with a call in flight.
	fresh.send(t, &nodev1.GuestCall{CallId: 3, Method: "GET", Path: "/stopping"})
	srv.next(t)
	if _, err := e.h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: e.id, GraceSeconds: 1}); err != nil {
		t.Fatalf("StopVM: %v", err)
	}
	select {
	case <-fresh.done:
	case <-time.After(callsWait):
		t.Fatal("the guest stream outlived StopVM")
	}
	callsWaitKeepers(t, 0)
	callsWaitPending(t, e.h.mg, 0)
	select {
	case c := <-e.fg.opened:
		t.Fatalf("a stream opened for a stopped VM: %v", c)
	case <-time.After(50 * time.Millisecond):
	}

	if _, err := e.h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: e.id}); err != nil {
		t.Fatalf("StartVM: %v", err)
	}
	restarted := e.fg.next(t)
	callsWaitKeepers(t, 1)
	restarted.send(t, &nodev1.GuestCall{CallId: 4, Method: "GET", Path: "/restarted"})
	call = srv.next(t)
	if call.GetSandboxId() != e.id {
		t.Fatalf("stamped %q", call.GetSandboxId())
	}
	srv.answer(t, &nodev1.GuestCallResult{CallId: call.GetCallId(), Status: 200})
	if res := restarted.result(t); res.GetCallId() != 4 || res.GetStatus() != 200 {
		t.Fatalf("guest got %v", res)
	}
}

// callsWaitPending waits until the node holds want pending calls.
func callsWaitPending(t *testing.T, m *Manager, want int) {
	t.Helper()
	deadline := time.Now().Add(callsWait)
	for {
		m.calls.mu.Lock()
		got := len(m.calls.pending)
		m.calls.mu.Unlock()
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d guest calls pending, want %d", got, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// callsLog is a slog destination safe for concurrent writes.
type callsLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *callsLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *callsLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// TestGuestCallsOldGuest: a guest answering UNIMPLEMENTED is retried at the
// backoff cap and logged once, and reached once it accepts.
func TestGuestCallsOldGuest(t *testing.T) {
	logs := &callsLog{}
	fg := newCallsFakeGuest()
	fg.refuse.Store(1 << 20)
	fg.refuseCode = codes.Unimplemented
	h := newHarness(t, harnessOptions{
		wrapGuest: func(g guestv1.GuestServer) guestv1.GuestServer { return callsGuestServer{GuestServer: g, fg: fg} },
		configure: func(cfg *Config) { cfg.Log = slog.New(slog.NewTextHandler(logs, nil)) },
	})
	h.mg.callBackoff = time.Millisecond
	h.mg.callBackoffMax = 20 * time.Millisecond
	h.create("bx_2d2d2d2d", nil)
	deadline := time.Now().Add(callsWait)
	for fg.attempts.Load() < 4 {
		if time.Now().After(deadline) {
			t.Fatalf("only %d open attempts", fg.attempts.Load())
		}
		time.Sleep(5 * time.Millisecond)
	}
	if n := strings.Count(logs.String(), "guest agent has no guest calls"); n != 1 {
		t.Fatalf("UNIMPLEMENTED logged %d times, want once:\n%s", n, logs.String())
	}

	// The guest is upgraded in place: the keeper reaches it.
	fg.refuse.Store(0)
	c := fg.next(t)
	c.send(t, &nodev1.GuestCall{CallId: 1, Method: "GET", Path: "/x"})
	callsWantCode(t, c.result(t), codes.Unavailable) // no server stream
}

// The guest wrappers below are shared by every VM start of their test and
// reassign their embedded GuestServer on each start. The guest-calls keeper
// calls Calls on every READY guest, so a Calls promoted through that field
// would read it in a previous server's handler while the next start writes
// it (a test-only data race). They answer as a guest without guest calls.

func (*gatePing) Calls(grpc.BidiStreamingServer[nodev1.GuestCallResult, nodev1.GuestCall]) error {
	return status.Error(codes.Unimplemented, "test guest without guest calls")
}

func (*flakyPing) Calls(grpc.BidiStreamingServer[nodev1.GuestCallResult, nodev1.GuestCall]) error {
	return status.Error(codes.Unimplemented, "test guest without guest calls")
}

func (*resetvmGuest) Calls(grpc.BidiStreamingServer[nodev1.GuestCallResult, nodev1.GuestCall]) error {
	return status.Error(codes.Unimplemented, "test guest without guest calls")
}

func (*snapshotGuest) Calls(grpc.BidiStreamingServer[nodev1.GuestCallResult, nodev1.GuestCall]) error {
	return status.Error(codes.Unimplemented, "test guest without guest calls")
}

// TestGuestCallsHalfClosedServerStream: a server that half-closes its
// stream and never reads while many calls are queued for it (its Send is
// blocked on flow control) must not hang the GuestCalls handler: the
// handler returns within a bound and every call fails UNAVAILABLE.
func TestGuestCallsHalfClosedServerStream(t *testing.T) {
	e := newCallsEnv(t, nil, nil)
	guests := []*callsGuestConn{e.guest}
	for _, id := range []string{"bx_ca22ca23", "bx_ca22ca24"} {
		e.h.create(id, nil)
		guests = append(guests, e.fg.next(t))
	}

	// A node server whose GuestCalls handler reports its return, and a
	// client with a fixed 64 KiB window (no BDP growth) so the node's
	// sends block once the client stops reading.
	returned := make(chan error, 1)
	lis := bufconn.Listen(4 << 20)
	srv := grpc.NewServer(
		grpc.MaxRecvMsgSize(4<<20), grpc.MaxSendMsgSize(nodelink.MaxResponseBytes),
		grpc.StreamInterceptor(func(s any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			err := handler(s, ss)
			if info.FullMethod == nodev1.Node_GuestCalls_FullMethodName {
				returned <- err
			}
			return err
		}),
	)
	e.h.mg.Register(srv)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///node",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithInitialWindowSize(64<<10), grpc.WithInitialConnWindowSize(64<<10),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(nodelink.MaxResponseBytes)),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	st, err := nodev1.NewNodeClient(conn).GuestCalls(t.Context())
	if err != nil {
		t.Fatalf("GuestCalls: %v", err)
	}
	deadline := time.Now().Add(callsWait)
	for e.h.mg.calls.registered() != 1 {
		if time.Now().After(deadline) {
			t.Fatal("the node never registered the server stream")
		}
		time.Sleep(5 * time.Millisecond)
	}

	// 3 VMs x 8 calls of 128 KiB: far over the client's window.
	body := make([]byte, 128<<10)
	for _, g := range guests {
		for i := range uint64(guestCallMaxInFlight) {
			g.send(t, &nodev1.GuestCall{CallId: i + 1, Method: "POST", Path: "/queued", Body: body})
		}
	}
	callsWaitPending(t, e.h.mg, len(guests)*guestCallMaxInFlight)

	if err := st.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
	start := time.Now()
	select {
	case err := <-returned:
		t.Logf("handler returned after %v: %v", time.Since(start).Round(time.Millisecond), err)
	case <-time.After(5 * time.Second):
		t.Fatal("the GuestCalls handler did not return within 5 s of the half-close")
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("the handler took %v to return, want under 2 s", d)
	}
	for _, g := range guests {
		got := map[uint64]bool{}
		for range guestCallMaxInFlight {
			res := g.result(t)
			callsWantCode(t, res, codes.Unavailable)
			got[res.GetCallId()] = true
		}
		if len(got) != guestCallMaxInFlight {
			t.Errorf("guest got answers for %d distinct calls, want %d", len(got), guestCallMaxInFlight)
		}
	}
	callsWaitPending(t, e.h.mg, 0)
}
