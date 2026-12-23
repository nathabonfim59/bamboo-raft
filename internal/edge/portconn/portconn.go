// Package portconn carries one TCP connection to a sandbox port over the
// node link: DialPort opens a nodev1.Node OpenPort stream (through the
// internal node gateway) and returns it as a net.Conn.
//
// The stream's lifetime is the connection's: the context given to DialPort
// bounds only the open/opened handshake, and Close (or the node ending the
// stream) ends it. Read maps to the node's `data` frames, Write to the
// client's (at most 64 KiB each), CloseWrite to `close_write`. HTTP/2
// per-stream flow control is the backpressure: the connection buffers at
// most one received frame and Write blocks in Send.
//
// Errors from the node map to four sentinels (see their docs) that the edge
// turns into HTTP statuses. Error texts carry the gRPC code name, never
// the node's status message or any request data.
package portconn

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Sentinel errors of DialPort and of the connections it returns. Every
// error the node causes wraps exactly one of them; test with errors.Is.
var (
	// ErrSandboxNotRunning: the node does not know the sandbox (NOT_FOUND)
	// or it is not READY (FAILED_PRECONDITION). The edge answers 503.
	ErrSandboxNotRunning = errors.New("edge: sandbox not running")
	// ErrUpstreamRefused: the target refused or reset the connection, the
	// relay failed, the stream was ended by StopVM, ResetVM, DeleteVM or a
	// node restart (UNAVAILABLE), or any other failure. The edge answers
	// 502.
	ErrUpstreamRefused = errors.New("edge: upstream refused")
	// ErrUpstreamTimeout: the node's connect bound passed
	// (DEADLINE_EXCEEDED), or the handshake outlived the dial context or
	// Options.OpenTimeout. The edge answers 504.
	ErrUpstreamTimeout = errors.New("edge: upstream timeout")
	// ErrTooManyStreams: the sandbox already has max_port_streams_per_vm
	// streams open (RESOURCE_EXHAUSTED). The edge answers 503.
	ErrTooManyStreams = errors.New("edge: too many streams")
)

// MaxFrame is the largest `data` frame the contract allows (node.proto:
// OpenPort); Write splits into frames of at most this size.
const MaxFrame = 64 << 10

// DefaultOpenTimeout bounds the handshake when Options.OpenTimeout is zero:
// a little over the node's own 10 s connect bound, so the node's
// DEADLINE_EXCEEDED normally arrives first.
const DefaultOpenTimeout = 15 * time.Second

// OpenPortClient is the part of a node client DialPort uses: the OpenPort
// method of a gateway client bound to one node (nodegateway.Client), or
// any nodev1.NodeClient.
type OpenPortClient interface {
	OpenPort(ctx context.Context, opts ...grpc.CallOption) (grpc.BidiStreamingClient[nodev1.PortFrame, nodev1.PortFrame], error)
}

// Options configures a Dialer.
type Options struct {
	// Clients returns the client for a node. The Dialer calls it once per
	// node id and keeps the client for every later DialPort to that node
	// (streams share its connection); Dialer.Close closes the kept clients
	// that implement io.Closer. Required.
	Clients func(nodeID string) (OpenPortClient, error)
	// Logger receives debug records about streams that end in an error.
	// Nil discards them.
	Logger *slog.Logger
	// OpenTimeout bounds the open/opened handshake on top of DialPort's
	// context. Zero means DefaultOpenTimeout.
	OpenTimeout time.Duration
}

// Dialer opens port connections. It is safe for concurrent use.
type Dialer struct {
	clientsFn   func(string) (OpenPortClient, error)
	log         *slog.Logger
	openTimeout time.Duration

	mu      sync.Mutex
	clients map[string]OpenPortClient
	closed  bool
}

// New returns a Dialer. Options.Clients is required.
func New(opts Options) (*Dialer, error) {
	if opts.Clients == nil {
		return nil, errors.New("portconn: Options.Clients is required")
	}
	if opts.OpenTimeout < 0 {
		return nil, fmt.Errorf("portconn: Options.OpenTimeout %v is negative", opts.OpenTimeout)
	}
	return &Dialer{
		clientsFn:   opts.Clients,
		log:         cmp.Or(opts.Logger, slog.New(slog.DiscardHandler)),
		openTimeout: cmp.Or(opts.OpenTimeout, DefaultOpenTimeout),
		clients:     map[string]OpenPortClient{},
	}, nil
}

// errDialerClosed is returned by DialPort after Close.
var errDialerClosed = errors.New("portconn: dialer closed")

// client returns the kept client of nodeID, making it on first use.
func (d *Dialer) client(nodeID string) (OpenPortClient, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, errDialerClosed
	}
	if c, ok := d.clients[nodeID]; ok {
		return c, nil
	}
	c, err := d.clientsFn(nodeID)
	if err != nil {
		return nil, fmt.Errorf("portconn: client for node %q: %w", nodeID, err)
	}
	if c == nil {
		return nil, fmt.Errorf("portconn: client for node %q: Options.Clients returned nil", nodeID)
	}
	d.clients[nodeID] = c
	return c, nil
}

// Close closes every kept client that implements io.Closer, which cuts
// the connections still open through them. Later DialPort calls fail.
// Close is idempotent.
func (d *Dialer) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	clients := d.clients
	d.clients = nil
	d.mu.Unlock()
	var errs []error
	for id, c := range clients {
		if cl, ok := c.(io.Closer); ok {
			if err := cl.Close(); err != nil {
				errs = append(errs, fmt.Errorf("portconn: close client for node %q: %w", id, err))
			}
		}
	}
	return errors.Join(errs...)
}

// DialPort connects to port of sandboxID on node nodeID. localhost=true
// reaches services bound to the guest's loopback (relayed by the guest
// agent); false dials the guest's address from the node.
//
// ctx bounds the handshake only, together with Options.OpenTimeout: once
// the node says `opened`, the connection lives until Close or until the
// node ends the stream. Errors wrap one of the sentinels, or ctx's error
// when ctx was canceled.
func (d *Dialer) DialPort(ctx context.Context, nodeID, sandboxID string, port uint32, localhost bool) (net.Conn, error) {
	if port == 0 || port > 65535 {
		return nil, fmt.Errorf("portconn: port %d out of 1..65535", port)
	}
	client, err := d.client(nodeID)
	if err != nil {
		return nil, err
	}

	// The stream outlives ctx: it keeps ctx's values (metadata) but not its
	// cancellation, and ends with Close.
	sctx, scancel := context.WithCancel(context.WithoutCancel(ctx))
	hctx, hcancel := context.WithTimeout(ctx, d.openTimeout)
	defer hcancel()
	stopWatch := context.AfterFunc(hctx, scancel)

	fail := func(err error) (net.Conn, error) {
		stopWatch()
		scancel()
		if herr := hctx.Err(); herr != nil {
			err = handshakeCtxErr(ctx, herr)
		}
		return nil, err
	}

	st, err := client.OpenPort(sctx)
	if err != nil {
		return fail(mapStatus("open", err))
	}
	open := &nodev1.PortFrame{Frame: &nodev1.PortFrame_Open{Open: &nodev1.PortOpen{SandboxId: sandboxID, Port: port, Localhost: localhost}}}
	// io.EOF from Send means the node already ended the stream; its
	// status comes from Recv.
	if err := st.Send(open); err != nil && !errors.Is(err, io.EOF) {
		return fail(mapStatus("open", err))
	}
	f, err := st.Recv()
	switch {
	case errors.Is(err, io.EOF):
		return fail(fmt.Errorf("portconn: open: the node ended the stream before opened: %w", ErrUpstreamRefused))
	case err != nil:
		return fail(mapStatus("open", err))
	case f.GetOpened() == nil:
		return fail(fmt.Errorf("portconn: open: first frame is %T, not opened: %w", f.GetFrame(), ErrUpstreamRefused))
	}
	if !stopWatch() {
		// The handshake bound fired as opened arrived: the stream is
		// already canceled.
		return fail(fmt.Errorf("portconn: open: %w", ErrUpstreamTimeout))
	}
	return newConn(st, scancel, addr(fmt.Sprintf("%s:%d", sandboxID, port)), d.log), nil
}

// handshakeCtxErr is the error for a handshake that the dial context or
// the open timeout ended.
func handshakeCtxErr(ctx context.Context, herr error) error {
	if ctx.Err() != nil && !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return fmt.Errorf("portconn: open: %w", ctx.Err())
	}
	return fmt.Errorf("portconn: open: %w: %w", ErrUpstreamTimeout, herr)
}

// sentinel maps a gRPC code to its sentinel (see the sentinels' docs).
func sentinel(c codes.Code) error {
	switch c {
	case codes.NotFound, codes.FailedPrecondition:
		return ErrSandboxNotRunning
	case codes.DeadlineExceeded:
		return ErrUpstreamTimeout
	case codes.ResourceExhausted:
		return ErrTooManyStreams
	default:
		return ErrUpstreamRefused
	}
}

// mapStatus wraps a stream error in its sentinel with the code name, and
// drops the status message: it comes from the node and may echo anything.
func mapStatus(op string, err error) error {
	c := status.Code(err)
	return fmt.Errorf("portconn: %s: %w (%s)", op, sentinel(c), c)
}

// addr is the address of either end of a port connection.
type addr string

// Network implements net.Addr.
func (addr) Network() string { return "bbraft-port" }

// String implements net.Addr: "<sandbox>:<port>".
func (a addr) String() string { return string(a) }
