// Package portrelay serves one OpenPort stream: the frame protocol that
// nodev1.Node.OpenPort and the guest's OpenPort share (the nodev1 proto
// comment is the spec).
//
// [Serve] splices a stream onto a TCP connection it dials; [Forward] relays
// it to another OpenPort server (the node's leg to the guest agent). A
// caller that routes on the `open` frame reads it with [Peek] first.
//
// Each direction holds at most one frame at a time, so gRPC and TCP flow
// control are the backpressure.
//
// Both end when the stream's context does, with its cause if that is a gRPC
// status. To end a stream for an outside reason, such as the VM stopping,
// hand Serve a stream whose Context is derived from the original one and
// canceled with that status as the cause.
//
// One goroutine reads from the caller. gRPC unblocks it only when the
// handler returns, so a handler must return what Serve or Forward returned
// without using the stream again.
package portrelay

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Limits of the OpenPort contract.
const (
	// MaxFrame is the largest payload of one data frame.
	MaxFrame = 64 << 10
	// DefaultConnectTimeout bounds how long the target may take to accept.
	DefaultConnectTimeout = 10 * time.Second
)

// sendGrace is how long an ending relay waits for the frame it is sending to
// the caller. Only a caller that stopped reading makes it expire.
const sendGrace = time.Second

// ServerStream is the serving end of an OpenPort RPC.
type ServerStream = grpc.BidiStreamingServer[nodev1.PortFrame, nodev1.PortFrame]

// ClientStream is the calling end of an OpenPort RPC.
type ClientStream = grpc.BidiStreamingClient[nodev1.PortFrame, nodev1.PortFrame]

// Dialer connects to the target of a stream. The connection must be able to
// half-close (have a CloseWrite method, as *net.TCPConn does). ctx carries
// the connect deadline. An error that is a gRPC status ends the RPC with it;
// any other error is UNAVAILABLE.
type Dialer func(ctx context.Context, port uint32) (net.Conn, error)

// Options tunes [Serve]. The zero value is the contract's behavior.
type Options struct {
	// ConnectTimeout bounds the dial. 0: [DefaultConnectTimeout].
	ConnectTimeout time.Duration
}

// Peek receives and checks a stream's `open` frame, for a handler that routes
// on it, and returns a stream that delivers that frame again, to pass to
// [Serve] or [Forward].
func Peek(stream ServerStream) (*nodev1.PortOpen, ServerStream, error) {
	open, err := readOpen(stream)
	if err != nil {
		return nil, nil, err
	}
	first := &nodev1.PortFrame{Frame: &nodev1.PortFrame_Open{Open: open}}
	return open, &peeked{ServerStream: stream, first: first}, nil
}

// peeked is a stream whose first frame was already received.
type peeked struct {
	ServerStream
	first *nodev1.PortFrame
}

func (p *peeked) Recv() (*nodev1.PortFrame, error) {
	if f := p.first; f != nil {
		p.first = nil
		return f, nil
	}
	return p.ServerStream.Recv()
}

// readOpen receives a stream's first frame, which must be an `open` with a
// port in 1..65535.
func readOpen(stream ServerStream) (*nodev1.PortOpen, error) {
	f, err := stream.Recv()
	if errors.Is(err, io.EOF) {
		return nil, status.Error(codes.InvalidArgument, "port relay: stream ended before open")
	}
	if err != nil {
		return nil, err
	}
	open := f.GetOpen()
	if open == nil {
		return nil, status.Error(codes.InvalidArgument, "port relay: the first frame must be open")
	}
	if p := open.GetPort(); p == 0 || p > 65535 {
		return nil, status.Errorf(codes.InvalidArgument, "port relay: port %d out of 1..65535", p)
	}
	return open, nil
}

// Serve serves one OpenPort stream against a TCP target: it reads the `open`
// frame (ignoring its sandbox_id and localhost: the caller already routed),
// dials the port and splices the two until the target closes its side (nil,
// after the last data), the caller goes away or breaks the protocol, or the
// connection fails. The returned error is the RPC's status. Every end but the
// target's EOF resets the connection.
func Serve(stream ServerStream, dial Dialer, opts Options) error {
	open, err := readOpen(stream)
	if err != nil {
		return err
	}
	port := open.GetPort()
	r := newRelay(stream.Context())
	defer r.end(nil)

	timeout := opts.ConnectTimeout
	if timeout <= 0 {
		timeout = DefaultConnectTimeout
	}
	dctx, cancel := context.WithTimeout(r.ctx, timeout)
	conn, err := dial(dctx, port)
	timedOut := errors.Is(dctx.Err(), context.DeadlineExceeded)
	cancel()
	if r.ctx.Err() != nil {
		if err == nil {
			reset(conn)
		}
		return r.status()
	}
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return err
		}
		if timedOut {
			return status.Errorf(codes.DeadlineExceeded, "port relay: connect to port %d timed out", port)
		}
		return status.Errorf(codes.Unavailable, "port relay: connect to port %d: %v", port, err)
	}
	half, ok := conn.(interface{ CloseWrite() error })
	if !ok {
		reset(conn)
		return status.Errorf(codes.Internal, "port relay: a %T cannot half-close", conn)
	}
	if err := stream.Send(openedFrame()); err != nil {
		reset(conn)
		return err
	}

	// Caller → target.
	go func() {
		err := readCaller(stream, func(data []byte) {
			// EPIPE: the target closed first. What it sent before that is
			// still to be read, and its EOF decides how the stream ends.
			if _, err := conn.Write(data); err != nil && !errors.Is(err, syscall.EPIPE) {
				r.end(status.Errorf(codes.Unavailable, "port relay: write to port %d: %v", port, err))
			}
		}, func() {
			// It fails only on a connection that is already gone, which
			// the read side reports.
			_ = half.CloseWrite()
		})
		if err != nil {
			r.end(err)
		}
	}()
	// Target → caller.
	sent := make(chan struct{})
	go func() {
		defer close(sent)
		r.end(sendTarget(stream, conn, port))
	}()

	<-r.ctx.Done()
	err = r.status()
	if err == nil {
		conn.Close()
	} else {
		reset(conn)
	}
	awaitSender(sent)
	return err
}

// Forward relays one OpenPort stream to another OpenPort server, which open
// calls; the stream it returns must end when its context does. Forward checks
// the frames of both sides, passes them on, and returns the other server's
// final status. An `opened` that does not arrive within
// [DefaultConnectTimeout] is DEADLINE_EXCEEDED.
//
// ctx also ends the relay, with its cause if that is a gRPC status. Every end
// cancels the forwarded RPC.
func Forward(ctx context.Context, client ServerStream, open func(context.Context) (ClientStream, error)) error {
	return forward(ctx, client, open, DefaultConnectTimeout)
}

// forward is Forward with the time allowed for `opened` as a parameter.
func forward(ctx context.Context, client ServerStream, open func(context.Context) (ClientStream, error), timeout time.Duration) error {
	first, err := readOpen(client)
	if err != nil {
		return err
	}
	r := newRelay(client.Context())
	defer r.end(nil)
	defer context.AfterFunc(ctx, func() { r.end(context.Cause(ctx)) })()

	deadline := time.AfterFunc(timeout, func() {
		r.end(status.Errorf(codes.DeadlineExceeded, "port relay: connect to port %d timed out", first.GetPort()))
	})
	defer deadline.Stop()

	up, err := open(r.ctx)
	if r.ctx.Err() != nil {
		return r.status()
	}
	if err != nil {
		return forwardedStatus(err)
	}
	// A failed Send, here and below, means the stream ended: Recv has the
	// reason.
	_ = up.Send(&nodev1.PortFrame{Frame: &nodev1.PortFrame_Open{Open: first}})

	go func() {
		err := readCaller(client, func(data []byte) {
			_ = up.Send(dataFrame(data))
		}, func() {
			_ = up.CloseSend() // equivalent to a close_write frame
		})
		if err != nil {
			r.end(err)
		}
	}()
	sent := make(chan struct{})
	go func() {
		defer close(sent)
		r.end(sendForwarded(client, up, deadline))
	}()

	<-r.ctx.Done()
	awaitSender(sent)
	return r.status()
}

// errTargetClosed is the cause of a relay that ended well.
var errTargetClosed = errors.New("port relay: target closed")

// relay is the life of one stream: ctx is done once it is over, and the
// first call of end, or the stream's own context ending, says why.
type relay struct {
	ctx context.Context
	end context.CancelCauseFunc
}

func newRelay(stream context.Context) relay {
	ctx, end := context.WithCancelCause(stream)
	return relay{ctx: ctx, end: end}
}

// status is the RPC status of a relay that is over.
func (r relay) status() error {
	cause := context.Cause(r.ctx)
	if errors.Is(cause, errTargetClosed) {
		return nil
	}
	if _, ok := status.FromError(cause); ok {
		return cause
	}
	return status.FromContextError(cause).Err()
}

// readCaller consumes the caller's frames after `open`, enforcing their order
// and size. It calls data for each non-empty data frame and closeWrite once,
// on `close_write` or the caller's CloseSend. It returns nil when the
// caller's side ended properly.
func readCaller(stream ServerStream, data func([]byte), closeWrite func()) error {
	closed := false
	for {
		f, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			if !closed {
				closeWrite()
			}
			return nil
		}
		if err != nil {
			return err
		}
		if closed {
			return status.Error(codes.InvalidArgument, "port relay: frame after close_write")
		}
		switch fr := f.GetFrame().(type) {
		case *nodev1.PortFrame_Data:
			if len(fr.Data) > MaxFrame {
				return tooLarge(len(fr.Data))
			}
			if len(fr.Data) > 0 {
				data(fr.Data)
			}
		case *nodev1.PortFrame_CloseWrite:
			closed = true
			closeWrite()
		case *nodev1.PortFrame_Open:
			return status.Error(codes.InvalidArgument, "port relay: second open frame")
		default:
			return status.Errorf(codes.InvalidArgument, "port relay: unexpected %T frame", fr)
		}
	}
}

// sendTarget copies what the target writes to the caller. It returns
// errTargetClosed once the target's EOF is reached and everything is sent.
func sendTarget(stream ServerStream, conn net.Conn, port uint32) error {
	buf := make([]byte, MaxFrame)
	for {
		n, err := conn.Read(buf)
		if n > 0 {
			// gRPC may hold on to a sent message, so buf is not shared.
			if serr := stream.Send(dataFrame(bytes.Clone(buf[:n]))); serr != nil {
				return serr
			}
		}
		if errors.Is(err, io.EOF) {
			return errTargetClosed
		}
		if err != nil {
			return status.Errorf(codes.Unavailable, "port relay: read from port %d: %v", port, err)
		}
	}
}

// sendForwarded copies the forwarded server's frames to the caller: one
// `opened` (which stops deadline), then data. It returns errTargetClosed when
// that server ends the RPC with OK.
func sendForwarded(stream ServerStream, up ClientStream, deadline *time.Timer) error {
	f, err := up.Recv()
	if errors.Is(err, io.EOF) {
		return status.Error(codes.Unavailable, "port relay: relay ended before opened")
	}
	if err != nil {
		return forwardedStatus(err)
	}
	if f.GetOpened() == nil {
		return status.Errorf(codes.Unavailable, "port relay: relay sent %T before opened", f.GetFrame())
	}
	deadline.Stop()
	if err := stream.Send(openedFrame()); err != nil {
		return err
	}
	for {
		f, err := up.Recv()
		if errors.Is(err, io.EOF) {
			return errTargetClosed
		}
		if err != nil {
			return forwardedStatus(err)
		}
		d, ok := f.GetFrame().(*nodev1.PortFrame_Data)
		if !ok {
			return status.Errorf(codes.Unavailable, "port relay: relay sent an unexpected %T frame", f.GetFrame())
		}
		if len(d.Data) > MaxFrame {
			return tooLarge(len(d.Data))
		}
		if len(d.Data) == 0 {
			continue
		}
		if err := stream.Send(dataFrame(d.Data)); err != nil {
			return err
		}
	}
}

// forwardedStatus is the status a forwarded RPC's failure ends ours with: its
// own, except that CANCELED and UNKNOWN mean the relay broke (our caller did
// neither).
func forwardedStatus(err error) error {
	switch status.Code(err) {
	case codes.Canceled, codes.Unknown:
		return status.Errorf(codes.Unavailable, "port relay: relay failed: %v", err)
	}
	return err
}

// awaitSender waits for the goroutine sending to the caller. One blocked on a
// caller that is not reading is left behind: only returning from the handler
// ends the stream, which unblocks it.
func awaitSender(sent <-chan struct{}) {
	select {
	case <-sent:
	case <-time.After(sendGrace):
	}
}

// reset closes conn so that the peer sees a reset rather than an EOF.
func reset(conn net.Conn) {
	if l, ok := conn.(interface{ SetLinger(int) error }); ok {
		// It fails only on a connection that is already closed.
		_ = l.SetLinger(0)
	}
	conn.Close()
}

func openedFrame() *nodev1.PortFrame {
	return &nodev1.PortFrame{Frame: &nodev1.PortFrame_Opened{Opened: &nodev1.PortOpened{}}}
}

func dataFrame(data []byte) *nodev1.PortFrame {
	return &nodev1.PortFrame{Frame: &nodev1.PortFrame_Data{Data: data}}
}

func tooLarge(n int) error {
	return status.Errorf(codes.InvalidArgument, "port relay: data frame of %d bytes, at most %d", n, MaxFrame)
}
