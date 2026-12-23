package deskstream

import (
	"bufio"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

// A minimal RFC 6455 server: unfragmented sends, masked receives, every
// frame bounded before its payload is read. No extensions, no subprotocol.

const (
	wsGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

	opContinuation = 0x0
	opText         = 0x1
	opBinary       = 0x2
	opClose        = 0x8
	opPing         = 0x9
	opPong         = 0xA

	// closeWriteTimeout bounds the close frame's write.
	closeWriteTimeout = time.Second
)

// Close codes (docs/desktop-stream.md, "Close codes").
const (
	CloseNormal       = 1000
	CloseGoingAway    = 1001
	CloseProtocol     = 1002
	CloseBinary       = 1003
	CloseTooBig       = 1009
	CloseInternal     = 1011
	CloseBadMessage   = 4400
	CloseKeyNotAllow  = 4403
	CloseBadText      = 4404
	CloseOutOfRange   = 4405
	CloseRateExceeded = 4429
)

// closeError is a violation: the socket closes with Code.
type closeError struct {
	Code   int
	Reason string
}

func (e *closeError) Error() string { return fmt.Sprintf("close %d: %s", e.Code, e.Reason) }

func violation(code int, format string, args ...any) error {
	return &closeError{Code: code, Reason: fmt.Sprintf(format, args...)}
}

// wsConn is one server-side connection. Writes are serialized; reads belong
// to one goroutine.
type wsConn struct {
	conn net.Conn
	br   *bufio.Reader
	wmu  sync.Mutex
	// closed is set once a close frame was sent.
	closed bool
	// frag is the text message being reassembled.
	frag []byte
}

// errNotUpgrade is a request that is not a valid WebSocket opening.
var errNotUpgrade = errors.New("not a websocket upgrade")

// checkUpgrade validates the opening handshake's headers.
func checkUpgrade(r *http.Request) error {
	if !headerHasToken(r.Header, "Connection", "upgrade") ||
		!strings.EqualFold(r.Header.Get("Upgrade"), "websocket") ||
		r.Header.Get("Sec-WebSocket-Version") != "13" {
		return errNotUpgrade
	}
	key, err := base64.StdEncoding.DecodeString(r.Header.Get("Sec-WebSocket-Key"))
	if err != nil || len(key) != 16 {
		return errNotUpgrade
	}
	return nil
}

// upgrade answers the opening handshake (already checked) and takes the
// connection over.
func upgrade(w http.ResponseWriter, r *http.Request) (*wsConn, error) {
	hj, ok := w.(http.Hijacker)
	if !ok {
		return nil, errors.New("websocket: no hijacker")
	}
	conn, brw, err := hj.Hijack()
	if err != nil {
		return nil, fmt.Errorf("websocket: hijack: %w", err)
	}
	sum := sha1.Sum([]byte(r.Header.Get("Sec-WebSocket-Key") + wsGUID))
	resp := "HTTP/1.1 101 Switching Protocols\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Accept: " + base64.StdEncoding.EncodeToString(sum[:]) + "\r\n\r\n"
	_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.WriteString(conn, resp); err != nil {
		conn.Close()
		return nil, fmt.Errorf("websocket: handshake: %w", err)
	}
	_ = conn.SetWriteDeadline(time.Time{})
	return &wsConn{conn: conn, br: brw.Reader}, nil
}

func headerHasToken(h http.Header, name, token string) bool {
	for _, v := range h.Values(name) {
		for t := range strings.SplitSeq(v, ",") {
			if strings.EqualFold(strings.TrimSpace(t), token) {
				return true
			}
		}
	}
	return false
}

// appendFrameHeader appends a final, unmasked frame header.
func appendFrameHeader(b []byte, op byte, n int) []byte {
	b = append(b, 0x80|op)
	switch {
	case n <= 125:
		b = append(b, byte(n))
	case n <= 0xFFFF:
		b = append(b, 126)
		b = binary.BigEndian.AppendUint16(b, uint16(n))
	default:
		b = append(b, 127)
		b = binary.BigEndian.AppendUint64(b, uint64(n))
	}
	return b
}

// writeMessage sends one message in one frame, within timeout of the wall
// clock.
func (c *wsConn) writeMessage(op byte, parts [][]byte, timeout time.Duration) error {
	n := 0
	for _, p := range parts {
		n += len(p)
	}
	buf := make([]byte, 0, 10+n)
	buf = appendFrameHeader(buf, op, n)
	for _, p := range parts {
		buf = append(buf, p...)
	}
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if c.closed {
		return net.ErrClosed
	}
	_ = c.conn.SetWriteDeadline(time.Now().Add(timeout))
	_, err := c.conn.Write(buf)
	return err
}

// closeWith sends a close frame with code and reason (best effort, bounded)
// and closes the connection. A write in progress is cut short first.
func (c *wsConn) closeWith(code int, reason string) {
	_ = c.conn.SetWriteDeadline(time.Now().Add(closeWriteTimeout))
	c.wmu.Lock()
	if !c.closed {
		c.closed = true
		if len(reason) > 120 {
			reason = reason[:120]
		}
		payload := binary.BigEndian.AppendUint16(nil, uint16(code))
		payload = append(payload, reason...)
		buf := appendFrameHeader(nil, opClose, len(payload))
		_ = c.conn.SetWriteDeadline(time.Now().Add(closeWriteTimeout))
		_, _ = c.conn.Write(append(buf, payload...))
	}
	c.wmu.Unlock()
	_ = c.conn.Close()
}

// errPeerClosed is a close frame from the viewer.
var errPeerClosed = errors.New("websocket: closed by the viewer")

// frameHook is called for every frame read, data or control, before its
// payload is read: the rate limit counts frames, not messages.
type frameHook func() error

// readText returns the next text message of at most limit bytes. It answers
// pings, and returns a closeError for a violation (binary data, an oversize
// frame or message, a protocol error) and errPeerClosed for a close frame.
func (c *wsConn) readText(limit int, onFrame frameHook) ([]byte, error) {
	c.frag = c.frag[:0]
	started := false
	for {
		var h [2]byte
		if _, err := io.ReadFull(c.br, h[:]); err != nil {
			return nil, err
		}
		if onFrame != nil {
			if err := onFrame(); err != nil {
				return nil, err
			}
		}
		fin := h[0]&0x80 != 0
		op := h[0] & 0x0F
		if h[0]&0x70 != 0 {
			return nil, violation(CloseProtocol, "reserved bits set")
		}
		if h[1]&0x80 == 0 {
			return nil, violation(CloseProtocol, "unmasked frame from the viewer")
		}
		n := uint64(h[1] & 0x7F)
		switch n {
		case 126:
			var b [2]byte
			if _, err := io.ReadFull(c.br, b[:]); err != nil {
				return nil, err
			}
			n = uint64(binary.BigEndian.Uint16(b[:]))
		case 127:
			var b [8]byte
			if _, err := io.ReadFull(c.br, b[:]); err != nil {
				return nil, err
			}
			n = binary.BigEndian.Uint64(b[:])
		}
		if op >= 0x8 {
			if !fin || n > 125 {
				return nil, violation(CloseProtocol, "bad control frame")
			}
		} else {
			switch {
			case op == opBinary:
				return nil, violation(CloseBinary, "binary messages are not accepted")
			case op == opContinuation && !started:
				return nil, violation(CloseProtocol, "continuation without a message")
			case op == opText && started:
				return nil, violation(CloseProtocol, "new message inside a fragmented one")
			case op != opText && op != opContinuation:
				return nil, violation(CloseProtocol, "unknown opcode %#x", op)
			}
			if uint64(len(c.frag))+n > uint64(limit) {
				return nil, violation(CloseTooBig, "message over %d bytes", limit)
			}
		}
		var mask [4]byte
		if _, err := io.ReadFull(c.br, mask[:]); err != nil {
			return nil, err
		}
		payload := make([]byte, n)
		if _, err := io.ReadFull(c.br, payload); err != nil {
			return nil, err
		}
		for i := range payload {
			payload[i] ^= mask[i&3]
		}
		switch op {
		case opClose:
			return nil, errPeerClosed
		case opPing:
			if err := c.writeMessage(opPong, [][]byte{payload}, closeWriteTimeout); err != nil {
				return nil, err
			}
			continue
		case opPong:
			continue
		}
		started = true
		c.frag = append(c.frag, payload...)
		if fin {
			return c.frag, nil
		}
	}
}
