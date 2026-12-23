package computeruse

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"
)

// A minimal RFC 6455 client: enough for the DevTools protocol on loopback.
// It sends no Origin header (Chromium refuses a DevTools socket whose
// Origin it was not told to allow), masks every frame it sends, refuses
// masked, reserved-bit and fragmented control frames from the server, and
// bounds every frame and message before allocating it.

const (
	wsGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
	// maxWSMessage bounds one message (and so one frame).
	maxWSMessage = 16 << 20
	// wsHandshakeTimeout bounds the opening handshake.
	wsHandshakeTimeout = 5 * time.Second

	opContinuation = 0x0
	opText         = 0x1
	opBinary       = 0x2
	opClose        = 0x8
	opPing         = 0x9
	opPong         = 0xA
)

// wsConn is one client connection. It is not safe for concurrent use.
type wsConn struct {
	conn net.Conn
	br   *bufio.Reader
}

// wsDial opens a WebSocket to ws://addr + path. addr is dialed as is: the
// caller has checked it.
func wsDial(ctx context.Context, addr, path string) (*wsConn, error) {
	hctx, cancel := context.WithTimeout(ctx, wsHandshakeTimeout)
	defer cancel()
	var d net.Dialer
	conn, err := d.DialContext(hctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	deadline, _ := hctx.Deadline()
	_ = conn.SetDeadline(deadline)
	stop := context.AfterFunc(hctx, func() { _ = conn.SetDeadline(time.Unix(1, 0)) })
	defer stop()
	c, err := wsHandshake(conn, addr, path)
	if err != nil {
		conn.Close()
		if hctx.Err() != nil {
			return nil, fmt.Errorf("websocket handshake: %w", hctx.Err())
		}
		return nil, err
	}
	_ = conn.SetDeadline(time.Time{})
	return c, nil
}

func wsHandshake(conn net.Conn, host, path string) (*wsConn, error) {
	var nonce [16]byte
	_, _ = rand.Read(nonce[:])
	key := base64.StdEncoding.EncodeToString(nonce[:])
	if strings.ContainsAny(path, "\r\n ") || !strings.HasPrefix(path, "/") {
		return nil, errors.New("websocket: bad path")
	}
	req := "GET " + path + " HTTP/1.1\r\n" +
		"Host: " + host + "\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Key: " + key + "\r\n" +
		"Sec-WebSocket-Version: 13\r\n\r\n"
	if _, err := io.WriteString(conn, req); err != nil {
		return nil, fmt.Errorf("websocket handshake: %w", err)
	}
	br := bufio.NewReaderSize(conn, 64<<10)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		return nil, fmt.Errorf("websocket handshake: %w", err)
	}
	// A 101 has no body; anything else is refused without reading one.
	if resp.StatusCode != http.StatusSwitchingProtocols {
		return nil, fmt.Errorf("websocket handshake: status %d", resp.StatusCode)
	}
	if !strings.EqualFold(resp.Header.Get("Upgrade"), "websocket") ||
		!headerHasToken(resp.Header, "Connection", "upgrade") {
		return nil, errors.New("websocket handshake: not an upgrade")
	}
	sum := sha1.Sum([]byte(key + wsGUID))
	if resp.Header.Get("Sec-WebSocket-Accept") != base64.StdEncoding.EncodeToString(sum[:]) {
		return nil, errors.New("websocket handshake: bad Sec-WebSocket-Accept")
	}
	return &wsConn{conn: conn, br: br}, nil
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

// setDeadline bounds the following reads and writes.
func (c *wsConn) setDeadline(t time.Time) { _ = c.conn.SetDeadline(t) }

// Close sends a close frame (best effort) and closes the connection.
func (c *wsConn) Close() error {
	_ = c.conn.SetWriteDeadline(time.Now().Add(time.Second))
	_ = c.writeFrame(opClose, []byte{0x03, 0xE8}) // 1000: normal closure
	return c.conn.Close()
}

// writeText sends one text message in one frame.
func (c *wsConn) writeText(p []byte) error { return c.writeFrame(opText, p) }

// writeFrame sends one final, masked frame.
func (c *wsConn) writeFrame(op byte, p []byte) error {
	hdr := make([]byte, 0, 14)
	hdr = append(hdr, 0x80|op)
	switch n := len(p); {
	case n <= 125:
		hdr = append(hdr, 0x80|byte(n))
	case n <= 0xFFFF:
		hdr = append(hdr, 0x80|126)
		hdr = binary.BigEndian.AppendUint16(hdr, uint16(n))
	default:
		hdr = append(hdr, 0x80|127)
		hdr = binary.BigEndian.AppendUint64(hdr, uint64(n))
	}
	var mask [4]byte
	_, _ = rand.Read(mask[:])
	hdr = append(hdr, mask[:]...)
	buf := make([]byte, len(hdr)+len(p))
	copy(buf, hdr)
	for i, b := range p {
		buf[len(hdr)+i] = b ^ mask[i%4]
	}
	_, err := c.conn.Write(buf)
	return err
}

// errWSClosed is a close frame from the server.
var errWSClosed = errors.New("websocket: closed by the peer")

// readMessage returns the next text or binary message, answering pings on
// the way. Every frame is checked before its payload is read.
func (c *wsConn) readMessage() ([]byte, error) {
	var msg []byte
	started := false
	for {
		fin, op, n, err := c.readHeader()
		if err != nil {
			return nil, err
		}
		if op >= 0x8 {
			// Control frames: final, at most 125 bytes (RFC 6455 5.5).
			if !fin || n > 125 {
				return nil, errors.New("websocket: bad control frame")
			}
			payload := make([]byte, n)
			if _, err := io.ReadFull(c.br, payload); err != nil {
				return nil, err
			}
			switch op {
			case opClose:
				return nil, errWSClosed
			case opPing:
				if err := c.writeFrame(opPong, payload); err != nil {
					return nil, err
				}
			case opPong:
			default:
				return nil, fmt.Errorf("websocket: unknown opcode %#x", op)
			}
			continue
		}
		switch {
		case op == opContinuation && !started:
			return nil, errors.New("websocket: continuation without a message")
		case (op == opText || op == opBinary) && started:
			return nil, errors.New("websocket: new message inside a fragmented one")
		case op != opContinuation && op != opText && op != opBinary:
			return nil, fmt.Errorf("websocket: unknown opcode %#x", op)
		}
		started = true
		if uint64(len(msg))+n > maxWSMessage {
			return nil, fmt.Errorf("websocket: message over %d bytes", maxWSMessage)
		}
		start := len(msg)
		msg = append(msg, make([]byte, n)...)
		if _, err := io.ReadFull(c.br, msg[start:]); err != nil {
			return nil, err
		}
		if fin {
			return msg, nil
		}
	}
}

// readHeader reads a frame header and returns its FIN bit, opcode and
// payload length. A frame from the server must not be masked or use the
// reserved bits.
func (c *wsConn) readHeader() (fin bool, op byte, n uint64, err error) {
	var h [2]byte
	if _, err = io.ReadFull(c.br, h[:]); err != nil {
		return
	}
	fin = h[0]&0x80 != 0
	if h[0]&0x70 != 0 {
		return false, 0, 0, errors.New("websocket: reserved bits set")
	}
	op = h[0] & 0x0F
	if h[1]&0x80 != 0 {
		return false, 0, 0, errors.New("websocket: masked frame from the server")
	}
	switch l := h[1] & 0x7F; l {
	case 126:
		var b [2]byte
		if _, err = io.ReadFull(c.br, b[:]); err != nil {
			return
		}
		n = uint64(binary.BigEndian.Uint16(b[:]))
	case 127:
		var b [8]byte
		if _, err = io.ReadFull(c.br, b[:]); err != nil {
			return
		}
		n = binary.BigEndian.Uint64(b[:])
	default:
		n = uint64(l)
	}
	if n > maxWSMessage {
		return false, 0, 0, fmt.Errorf("websocket: frame over %d bytes", maxWSMessage)
	}
	return fin, op, n, nil
}
