// Package guestcalls runs the api role's side of the guest-call channel
// (node.proto: GuestCalls): it keeps one GuestCalls stream open to every
// fresh node through the node gateway and answers each GuestCall by running
// it, in process, on the api role's own HTTP handler as the owner of the
// sandbox the node stamped on the call.
//
// This is a security boundary: the caller is a process inside a VM. The
// pump trusts only what the node stamped (GuestCall.sandbox_id) and its own
// database, and fails closed:
//
//   - The stamped id must be a well-formed sandbox id of a live sandbox
//     whose current node is the node the stream belongs to; anything else
//     answers 404.
//   - Only the routes in the allowlist run (allowlist.go): POST
//     /api/v1/sandboxes/{S}/host, GET /api/v1/sandboxes/{S}, GET
//     /api/bbraft/sandboxes/{S}/hosts and DELETE
//     /api/bbraft/sandboxes/{S}/hosts/{port}, POST
//     /api/bbraft/sandboxes/{S}/git-credential and POST
//     /api/bbraft/sandboxes/{S}/agent/{hello,events}, where {S} is "self" or the
//     stamped id and {port} is 1 to 5 digits. Any other path or sandbox id
//     answers 404, an allowlisted path with another method 405.
//   - The path is never normalized: one containing "..", "//", "%", "?",
//     "#", ";", a backslash, a control or non-ASCII byte, or ending in "/"
//     answers 404. In particular no query string is accepted (no
//     allowlisted route takes one), although node.proto allows the node to
//     carry one.
//   - Request bodies over 1 MiB answer 413, responses over 1 MiB 502
//     (guest_call_too_large), never truncated. Each call has 30 s.
//
// Every call leaves one audit line (slog, Info) with the node, sandbox,
// method, allowlist pattern (never the raw path), status, duration and
// request id; never bodies, queries or headers.
package guestcalls

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Defaults of the Options seams.
const (
	// DefaultRefreshInterval is how often the node list is read again
	// without a reason.
	DefaultRefreshInterval = 10 * time.Second
	// DefaultMinRefreshGap is the least time between two reads of the node
	// list, however often Changes asks for one.
	DefaultMinRefreshGap = time.Second
	// DefaultMinBackoff is the first wait before re-opening a failed stream.
	DefaultMinBackoff = time.Second
	// DefaultMaxBackoff caps the doubling wait between re-opens.
	DefaultMaxBackoff = 30 * time.Second
	// DefaultUnimplementedRetry is how long a node that answered
	// UNIMPLEMENTED (no guest calls) is left alone.
	DefaultUnimplementedRetry = 5 * time.Minute
	// DefaultCallTimeout bounds one call; the node gives up at 30 s too.
	DefaultCallTimeout = 30 * time.Second
	// DefaultMaxInFlight bounds the calls running per stream; more answer
	// 503 at once.
	DefaultMaxInFlight = 64
	// MaxBody bounds request and response bodies (node.proto: 1 MiB).
	MaxBody = 1 << 20
)

// GuestCallsClient is what the pump needs from a node connection: the
// gateway's bound client (nodegateway.Client) satisfies it.
type GuestCallsClient interface {
	GuestCalls(ctx context.Context, opts ...grpc.CallOption) (grpc.BidiStreamingClient[nodev1.GuestCallResult, nodev1.GuestCall], error)
	Close() error
}

// Options configures a Pump. Nodes, Dial, Owner and Handler are required.
type Options struct {
	// Nodes lists the ids of the nodes to keep a stream open to: the fresh
	// ones, by the rule placement uses. An error keeps the current set.
	Nodes func(ctx context.Context) ([]string, error)
	// Changes calls changed, which does not block, with the id of a node that
	// is back, or with an empty id when any node may be; it returns when ctx
	// ends. The pump then reads Nodes at once instead of at the next
	// interval, and opens the stream of a node that is back without waiting
	// out its backoff. Nil leaves it to the interval.
	Changes func(ctx context.Context, changed func(nodeID string))
	// Dial returns a client bound to one node. The pump closes it when the
	// stream ends.
	Dial func(nodeID string) (GuestCallsClient, error)
	// Owner returns the owner of the live sandbox sandboxID and the node it
	// is placed on ("" for none). Unknown or deleted sandboxes are an error.
	Owner func(ctx context.Context, sandboxID string) (owner, nodeID string, err error)
	// Handler serves the calls: the api role's protected routes, without
	// the bearer middleware. The pump puts the identity on the context.
	Handler http.Handler
	// Logger receives the audit lines and stream errors; nil discards.
	Logger *slog.Logger

	// Test seams; zero means the default.
	RefreshInterval    time.Duration
	MinRefreshGap      time.Duration // at most RefreshInterval
	MinBackoff         time.Duration
	MaxBackoff         time.Duration
	UnimplementedRetry time.Duration
	CallTimeout        time.Duration
	MaxInFlight        int
}

// Pump keeps the GuestCalls streams and answers their calls. Run it once.
type Pump struct {
	nodes   func(ctx context.Context) ([]string, error)
	changes func(ctx context.Context, changed func(nodeID string))
	dial    func(nodeID string) (GuestCallsClient, error)
	owner   func(ctx context.Context, sandboxID string) (owner, nodeID string, err error)
	handler http.Handler
	log     *slog.Logger

	refresh     time.Duration
	refreshGap  time.Duration
	minBackoff  time.Duration
	maxBackoff  time.Duration
	unimpl      time.Duration
	callTimeout time.Duration
	maxInFlight int

	started atomic.Bool
}

// New checks opts and returns a pump.
func New(opts Options) (*Pump, error) {
	if opts.Nodes == nil || opts.Dial == nil || opts.Owner == nil || opts.Handler == nil {
		return nil, errors.New("guestcalls: Nodes, Dial, Owner and Handler are required")
	}
	if opts.RefreshInterval < 0 || opts.MinRefreshGap < 0 || opts.MinBackoff < 0 || opts.MaxBackoff < 0 ||
		opts.UnimplementedRetry < 0 || opts.CallTimeout < 0 || opts.MaxInFlight < 0 {
		return nil, errors.New("guestcalls: negative interval or limit")
	}
	p := &Pump{
		nodes:       opts.Nodes,
		changes:     opts.Changes,
		dial:        opts.Dial,
		owner:       opts.Owner,
		handler:     apierr.RequestID(opts.Handler),
		log:         opts.Logger,
		refresh:     cmp.Or(opts.RefreshInterval, DefaultRefreshInterval),
		refreshGap:  cmp.Or(opts.MinRefreshGap, DefaultMinRefreshGap),
		minBackoff:  cmp.Or(opts.MinBackoff, DefaultMinBackoff),
		maxBackoff:  cmp.Or(opts.MaxBackoff, DefaultMaxBackoff),
		unimpl:      cmp.Or(opts.UnimplementedRetry, DefaultUnimplementedRetry),
		callTimeout: cmp.Or(opts.CallTimeout, DefaultCallTimeout),
		maxInFlight: cmp.Or(opts.MaxInFlight, DefaultMaxInFlight),
	}
	if p.log == nil {
		p.log = slog.New(slog.DiscardHandler)
	}
	p.refreshGap = min(p.refreshGap, p.refresh)
	if p.maxBackoff < p.minBackoff {
		return nil, fmt.Errorf("guestcalls: MaxBackoff %s below MinBackoff %s", p.maxBackoff, p.minBackoff)
	}
	return p, nil
}

// nodeRun is one node's stream loop.
type nodeRun struct {
	cancel context.CancelFunc
	done   chan struct{}
	// back ends the loop's current or next backoff. Buffered: one is enough.
	back chan struct{}
}

// nodeChanges collects what Options.Changes reports until the pump looks.
type nodeChanges struct {
	wake chan struct{} // buffered: many changes are one look

	mu   sync.Mutex
	back map[string]bool
}

// add records a change without blocking.
func (c *nodeChanges) add(nodeID string) {
	if nodeID != "" {
		c.mu.Lock()
		c.back[nodeID] = true
		c.mu.Unlock()
	}
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// take returns the nodes reported since the last take.
func (c *nodeChanges) take() map[string]bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	back := c.back
	c.back = map[string]bool{}
	return back
}

// keep puts nodes back that a failed look could not handle. It does not wake
// the pump: a database that is down is asked again at the next interval.
func (c *nodeChanges) keep(back map[string]bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	maps.Copy(c.back, back)
}

// Run keeps a stream open to every node Nodes lists until ctx ends, then
// closes every stream, waits for every goroutine it started and returns
// nil. It returns an error only when called twice.
func (p *Pump) Run(ctx context.Context) error {
	if !p.started.CompareAndSwap(false, true) {
		return errors.New("guestcalls: Run called twice")
	}
	running := map[string]*nodeRun{}
	defer func() {
		for _, r := range running {
			r.cancel()
		}
		for _, r := range running {
			<-r.done
		}
	}()
	changes := &nodeChanges{wake: make(chan struct{}, 1), back: map[string]bool{}}
	if p.changes != nil {
		var listening sync.WaitGroup
		listening.Go(func() { p.changes(ctx, changes.add) })
		defer listening.Wait() // ctx has ended when Run returns
	}
	ticker := time.NewTicker(p.refresh)
	defer ticker.Stop()
	for {
		// Nodes can come and go as fast as they like: no more than one look
		// and one new stream per node in each gap.
		gap := time.After(p.refreshGap)
		p.reconcile(ctx, running, changes)
		select {
		case <-ctx.Done():
			return nil
		case <-gap:
		}
		select {
		case <-ctx.Done():
			return nil
		case <-changes.wake:
		case <-ticker.C:
		}
	}
}

// reconcile starts a loop for every listed node that has none, stops the
// loops of nodes no longer listed and tells the loops of nodes that are back
// to try now. A listing error changes nothing.
func (p *Pump) reconcile(ctx context.Context, running map[string]*nodeRun, changes *nodeChanges) {
	// Before the list: a change after this is for the next look.
	back := changes.take()
	ids, err := p.nodes(ctx)
	if err != nil {
		changes.keep(back)
		if ctx.Err() == nil {
			p.log.WarnContext(ctx, "guest calls: list nodes failed; keeping current streams", "error", err)
		}
		return
	}
	want := make(map[string]bool, len(ids))
	for _, id := range ids {
		if id == "" {
			continue
		}
		want[id] = true
		if r := running[id]; r != nil {
			if back[id] {
				select {
				case r.back <- struct{}{}:
				default:
				}
			}
			continue
		}
		nctx, cancel := context.WithCancel(ctx)
		r := &nodeRun{cancel: cancel, done: make(chan struct{}), back: make(chan struct{}, 1)}
		running[id] = r
		go func() {
			defer close(r.done)
			p.nodeLoop(nctx, id, r.back)
		}()
	}
	for id, r := range running {
		if !want[id] {
			r.cancel()
			<-r.done
			delete(running, id)
		}
	}
}

// errStreamEnded is a stream the node closed cleanly; it is re-opened like
// a failed one.
var errStreamEnded = errors.New("guest calls stream ended")

// nodeLoop keeps one node's stream open until ctx ends: a failed stream is
// re-opened after a backoff doubling from MinBackoff to MaxBackoff (reset
// once a stream has lived MaxBackoff), and after UnimplementedRetry when
// the node answered UNIMPLEMENTED. A value on back ends the wait: the node has
// connected again, perhaps as a newer version.
func (p *Pump) nodeLoop(ctx context.Context, nodeID string, back <-chan struct{}) {
	backoff := p.minBackoff
	for {
		start := time.Now()
		err := p.session(ctx, nodeID)
		if ctx.Err() != nil {
			return
		}
		var wait time.Duration
		if status.Code(err) == codes.Unimplemented {
			wait = p.unimpl
			p.log.InfoContext(ctx, "guest calls: node does not take guest calls; retrying later",
				"node_id", nodeID, "retry_in", wait)
		} else {
			if time.Since(start) >= p.maxBackoff {
				backoff = p.minBackoff
			}
			wait = backoff
			backoff = min(backoff*2, p.maxBackoff)
			p.log.WarnContext(ctx, "guest calls: stream to node ended; reconnecting",
				"node_id", nodeID, "error", err, "retry_in", wait)
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-back:
			timer.Stop()
			backoff = p.minBackoff
		case <-timer.C:
		}
	}
}

// callStream serializes the sends of one stream.
type callStream struct {
	mu     sync.Mutex
	stream grpc.BidiStreamingClient[nodev1.GuestCallResult, nodev1.GuestCall]
}

func (s *callStream) send(res *nodev1.GuestCallResult) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stream.Send(res)
}

// session opens one stream to nodeID and serves it until it fails or ctx
// ends. On return every call it started has finished and the client is
// closed. The error is the stream's own (a gRPC status) so the caller can
// see UNIMPLEMENTED.
func (p *Pump) session(ctx context.Context, nodeID string) error {
	client, err := p.dial(nodeID)
	if err != nil {
		return err
	}
	defer client.Close()
	var wg sync.WaitGroup
	defer wg.Wait()
	sctx, cancel := context.WithCancel(ctx)
	defer cancel() // runs first: calls in flight on a dead stream stop
	stream, err := client.GuestCalls(sctx)
	if err != nil {
		return err
	}
	cs := &callStream{stream: stream}
	slots := make(chan struct{}, p.maxInFlight)
	for {
		call, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return errStreamEnded
		}
		if err != nil {
			return err
		}
		select {
		case slots <- struct{}{}:
			wg.Go(func() {
				defer func() { <-slots }()
				p.answer(sctx, cs, nodeID, call, p.serve)
			})
		default:
			// Answered inline: a full stream must not grow without bound.
			p.answer(sctx, cs, nodeID, call, p.busy)
		}
	}
}

// answer runs one call through run, sends the result with the call's id
// and writes the audit line. A call whose context ended while it ran (its
// stream died, the pump stopped, or CallTimeout passed) is not answered:
// its handler may have given up without writing, which would read as a
// 200, and the node has already failed it for the guest (UNAVAILABLE or
// DEADLINE_EXCEEDED; a late result is ignored).
func (p *Pump) answer(ctx context.Context, cs *callStream, nodeID string, call *nodev1.GuestCall,
	run func(context.Context, string, *nodev1.GuestCall) outcome) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, p.callTimeout)
	defer cancel()
	out := run(ctx, nodeID, call)
	var sendErr error
	if ctx.Err() != nil {
		out.reason = reasonAbandoned
	} else {
		sendErr = cs.send(&nodev1.GuestCallResult{
			CallId:      call.GetCallId(),
			Status:      uint32(out.status),
			ContentType: out.contentType,
			Body:        out.body,
		})
	}
	attrs := []slog.Attr{
		slog.String("node_id", nodeID),
		slog.String("sandbox_id", logSandbox(call.GetSandboxId())),
		slog.String("method", logMethod(call.GetMethod())),
		slog.String("route", cmp.Or(out.pattern, "-")),
		slog.Int("status", out.status),
		slog.Duration("duration", time.Since(start)),
		slog.String("request_id", out.requestID),
	}
	if out.reason != "" {
		attrs = append(attrs, slog.String("reason", out.reason))
	}
	if sendErr != nil {
		attrs = append(attrs, slog.String("send_error", status.Code(sendErr).String()))
	}
	p.log.LogAttrs(ctx, slog.LevelInfo, "guest call", attrs...)
}

// logMethod returns m when it looks like an HTTP method, else "invalid":
// the method comes from the guest.
func logMethod(m string) string {
	if len(m) == 0 || len(m) > 10 {
		return "invalid"
	}
	for i := range len(m) {
		if m[i] < 'A' || m[i] > 'Z' {
			return "invalid"
		}
	}
	return m
}

// logSandbox bounds the stamped id in the log; the node sets it, but the
// log is not the place to find out it misbehaved.
func logSandbox(id string) string {
	if len(id) > 64 {
		return "invalid"
	}
	return id
}
