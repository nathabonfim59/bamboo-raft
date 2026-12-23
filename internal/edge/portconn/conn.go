package portconn

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Errors of a conn that no node status explains.
var (
	// errWriteClosed: Write after CloseWrite.
	errWriteClosed = errors.New("portconn: write after CloseWrite")
	// errUpstreamClosed: Write after the target closed the connection
	// (the node ended the stream with OK).
	errUpstreamClosed = errors.New("portconn: the upstream closed the connection")
	// errBroken: a write deadline cut a blocked Write; the stream was
	// reset, as no partial frame can be taken back.
	errBroken = errors.New("portconn: connection reset by a write timeout")
)

// portStream is an OpenPort stream as the client sees it.
type portStream = grpc.BidiStreamingClient[nodev1.PortFrame, nodev1.PortFrame]

// recvResult is one frame's data, or the stream's end.
type recvResult struct {
	data []byte
	err  error
}

// conn is a port connection (see the package doc). Reads are served by one
// receive goroutine that hands over at most one frame at a time; writes
// run Send in the caller's goroutine, one at a time.
type conn struct {
	st     portStream
	cancel context.CancelFunc // ends the stream
	addr   addr
	log    *slog.Logger

	frames    chan recvResult // unbuffered: the receive goroutine holds at most one frame
	done      chan struct{}   // closed by Close
	closeOnce sync.Once
	aborted   atomic.Bool // a write deadline reset the stream

	rd, wd *deadline

	rmu  sync.Mutex // one Read at a time
	rbuf []byte     // rest of the current frame
	rerr error      // sticky end of the read side

	wmu     sync.Mutex // one Send at a time (Write and CloseWrite)
	wclosed bool

	ended  chan struct{} // closed once the stream's final status is known
	endErr error         // the final Recv error (io.EOF for OK); set before ended closes
}

func newConn(st portStream, cancel context.CancelFunc, a addr, log *slog.Logger) *conn {
	c := &conn{
		st:     st,
		cancel: cancel,
		addr:   a,
		log:    log,
		frames: make(chan recvResult),
		done:   make(chan struct{}),
		ended:  make(chan struct{}),
		rd:     newDeadline(nil),
	}
	c.wd = newDeadline(func() {
		// Send cannot select on the deadline: reset the stream.
		c.aborted.Store(true)
		c.cancel()
	})
	go c.recvLoop()
	return c
}

// recvLoop receives the node's frames and hands them to Read one by one.
// It ends with the stream, after handing over the final status, or when
// the conn closes.
func (c *conn) recvLoop() {
	for {
		f, err := c.st.Recv()
		if err == nil {
			d, ok := f.GetFrame().(*nodev1.PortFrame_Data)
			switch {
			case !ok:
				c.cancel()
				err = status.Errorf(codes.Internal, "portconn: unexpected %T frame after opened", f.GetFrame())
			case len(d.Data) > MaxFrame:
				c.cancel()
				err = status.Errorf(codes.Internal, "portconn: data frame of %d bytes, at most %d", len(d.Data), MaxFrame)
			case len(d.Data) == 0:
				continue
			}
			if err == nil {
				select {
				case c.frames <- recvResult{data: d.Data}:
					continue
				case <-c.done:
					return
				}
			}
		}
		c.endErr = err
		close(c.ended)
		if !errors.Is(err, io.EOF) && !c.isClosed() {
			c.log.Debug("port stream ended", "addr", c.addr.String(), "code", status.Code(err).String())
		}
		select {
		case c.frames <- recvResult{err: err}:
		case <-c.done:
		}
		return
	}
}

func (c *conn) isClosed() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

// opErr wraps err the way package net does, so callers that test
// net.Error, Timeout or errors.Is(err, net.ErrClosed) see what they expect.
func (c *conn) opErr(op string, err error) error {
	return &net.OpError{Op: op, Net: c.addr.Network(), Source: c.addr, Addr: c.addr, Err: err}
}

// streamErr maps the stream's final error for op.
func (c *conn) streamErr(op string, err error) error {
	switch {
	case c.isClosed():
		return c.opErr(op, net.ErrClosed)
	case c.aborted.Load():
		return c.opErr(op, errBroken)
	}
	return c.opErr(op, mapStatus(op, err))
}

// Read implements net.Conn: the bytes of the node's data frames, io.EOF
// once the node ended the stream with OK, an error wrapping a sentinel
// when it ended otherwise.
func (c *conn) Read(p []byte) (int, error) {
	c.rmu.Lock()
	defer c.rmu.Unlock()
	if c.isClosed() {
		return 0, c.opErr("read", net.ErrClosed)
	}
	if len(c.rbuf) > 0 {
		n := copy(p, c.rbuf)
		c.rbuf = c.rbuf[n:]
		return n, nil
	}
	if c.rerr != nil {
		return 0, c.rerr
	}
	if len(p) == 0 {
		return 0, nil
	}
	expired := c.rd.wait()
	select {
	case <-expired:
		return 0, c.opErr("read", os.ErrDeadlineExceeded)
	default:
	}
	select {
	case r := <-c.frames:
		if r.err != nil {
			if errors.Is(r.err, io.EOF) {
				c.rerr = io.EOF
			} else {
				c.rerr = c.streamErr("read", r.err)
			}
			return 0, c.rerr
		}
		n := copy(p, r.data)
		c.rbuf = r.data[n:]
		return n, nil
	case <-c.done:
		return 0, c.opErr("read", net.ErrClosed)
	case <-expired:
		return 0, c.opErr("read", os.ErrDeadlineExceeded)
	}
}

// Write implements net.Conn: p goes out in data frames of at most
// MaxFrame bytes. It blocks while the stream's flow control does. A write
// deadline that passes while Write is blocked resets the stream (later
// calls fail); one that passed before Write starts fails it alone.
func (c *conn) Write(p []byte) (int, error) {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if err := c.writableLocked(); err != nil {
		return 0, err
	}
	n := 0
	for len(p) > 0 {
		chunk := p[:min(len(p), MaxFrame)]
		if err := c.send(&nodev1.PortFrame{Frame: &nodev1.PortFrame_Data{Data: chunk}}); err != nil {
			return n, err
		}
		n += len(chunk)
		p = p[len(chunk):]
	}
	return n, nil
}

// CloseWrite half-closes the connection toward the target (close_write,
// then CloseSend): the target reads EOF, and Read keeps returning what it
// still sends. Idempotent.
func (c *conn) CloseWrite() error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if c.wclosed && !c.isClosed() {
		return nil
	}
	if err := c.writableLocked(); err != nil {
		return err
	}
	c.wclosed = true
	if err := c.send(&nodev1.PortFrame{Frame: &nodev1.PortFrame_CloseWrite{CloseWrite: true}}); err != nil {
		return err
	}
	if err := c.st.CloseSend(); err != nil {
		return c.writeErr(err)
	}
	return nil
}

// writableLocked reports why the write side is unusable, if it is.
// Callers hold wmu.
func (c *conn) writableLocked() error {
	switch {
	case c.isClosed():
		return c.opErr("write", net.ErrClosed)
	case c.aborted.Load():
		return c.opErr("write", errBroken)
	case c.wclosed:
		return c.opErr("write", errWriteClosed)
	}
	return nil
}

// send sends one frame under the write deadline. Callers hold wmu.
func (c *conn) send(f *nodev1.PortFrame) error {
	if !c.wd.enter() {
		return c.opErr("write", os.ErrDeadlineExceeded)
	}
	err := c.st.Send(f)
	c.wd.exit()
	if err != nil {
		return c.writeErr(err)
	}
	return nil
}

// writeErr maps a Send error.
func (c *conn) writeErr(err error) error {
	switch {
	case c.isClosed():
		return c.opErr("write", net.ErrClosed)
	case c.aborted.Load():
		// This Write is the one the deadline cut.
		return c.opErr("write", os.ErrDeadlineExceeded)
	case errors.Is(err, io.EOF):
		// The node ended the stream; its status is on the receive side,
		// which gets it promptly.
		select {
		case <-c.ended:
		case <-c.done:
			return c.opErr("write", net.ErrClosed)
		}
		if errors.Is(c.endErr, io.EOF) {
			return c.opErr("write", errUpstreamClosed)
		}
		return c.streamErr("write", c.endErr)
	}
	return c.streamErr("write", err)
}

// Close ends the stream (the node resets the target connection) and
// unblocks pending Read and Write calls. Idempotent.
func (c *conn) Close() error {
	c.closeOnce.Do(func() {
		close(c.done)
		c.cancel()
		c.rd.stop()
		c.wd.stop()
	})
	return nil
}

// LocalAddr implements net.Conn; it names the target like RemoteAddr.
func (c *conn) LocalAddr() net.Addr { return c.addr }

// RemoteAddr implements net.Conn: network "bbraft-port", "<sandbox>:<port>".
func (c *conn) RemoteAddr() net.Addr { return c.addr }

// SetDeadline implements net.Conn: SetReadDeadline and SetWriteDeadline
// (see its stream-reset caveat) together.
func (c *conn) SetDeadline(t time.Time) error {
	if c.isClosed() {
		return c.opErr("set deadline", net.ErrClosed)
	}
	c.rd.set(t)
	c.wd.set(t)
	return nil
}

// SetReadDeadline implements net.Conn.
func (c *conn) SetReadDeadline(t time.Time) error {
	if c.isClosed() {
		return c.opErr("set deadline", net.ErrClosed)
	}
	c.rd.set(t)
	return nil
}

// SetWriteDeadline implements net.Conn. Unlike a TCP connection, a write
// deadline that passes while a Write (or CloseWrite) is blocked in Send
// resets the stream: that Write returns a timeout error, and every later
// Read and Write fails, because a frame already handed to gRPC cannot be
// taken back. A deadline that has passed before Write starts fails that
// Write alone and leaves the connection usable once it is moved.
func (c *conn) SetWriteDeadline(t time.Time) error {
	if c.isClosed() {
		return c.opErr("set deadline", net.ErrClosed)
	}
	c.wd.set(t)
	return nil
}

var (
	_ net.Conn                        = (*conn)(nil)
	_ interface{ CloseWrite() error } = (*conn)(nil)
)
