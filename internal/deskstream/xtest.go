package deskstream

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// A small X11 client that speaks only what input needs: the connection
// setup (no authorization: the desktop's Xvfb has none, and it listens on
// its unix socket only), QueryExtension for XTEST, GetKeyboardMapping,
// ChangeKeyboardMapping for characters outside the keymap, and XTEST
// FakeInput. Every reply is length-checked and bounded before it is read;
// a server that breaks the protocol ends the connection with an error,
// never a panic or a large allocation.

const (
	// xMaxSetup bounds the setup reply's additional data.
	xMaxSetup = 1 << 20
	// xMaxReply bounds a reply's additional data (a keyboard mapping is
	// at most 248 keycodes x 255 keysyms x 4 bytes, under 256 KiB).
	xMaxReply = 1 << 18
	// xMaxSkipped bounds the events and stale replies skipped while
	// waiting for a reply.
	xMaxSkipped = 256
	// xIOTimeout bounds every request write and every wait for a reply.
	xIOTimeout = 2 * time.Second
	// xMaxKeysymsPerKeycode bounds the keyboard mapping's width.
	xMaxKeysymsPerKeycode = 64
	// xScratchKeycodes is how many free keycodes characters outside the
	// keymap rotate through; a few, so typed text does not remap the
	// keycode a client is still translating.
	xScratchKeycodes = 8

	xReqChangeKeyboardMapping = 100
	xReqQueryExtension        = 98
	xReqGetKeyboardMapping    = 101
	xtestFakeInput            = 2

	xKeyPress      = 2
	xKeyRelease    = 3
	xButtonPress   = 4
	xButtonRelease = 5
	xMotionNotify  = 6

	keysymShiftL = 0xffe1
)

// errX marks an X protocol failure.
var errX = errors.New("x11")

// xSocketPath returns the unix socket of a local display such as ":0" or
// ":0.0". Remote displays (host:0) are refused.
func xSocketPath(display string) (string, error) {
	rest, ok := strings.CutPrefix(display, ":")
	if !ok {
		return "", fmt.Errorf("%w: display %q is not local (:N)", errX, display)
	}
	num, _, _ := strings.Cut(rest, ".")
	if n, err := strconv.Atoi(num); err != nil || n < 0 || n > 1000 {
		return "", fmt.Errorf("%w: bad display %q", errX, display)
	}
	return "/tmp/.X11-unix/X" + num, nil
}

// dialX connects to a local display's unix socket and sets the connection up.
func dialX(ctx context.Context, display string, log *slog.Logger) (*xClient, error) {
	path, err := xSocketPath(display)
	if err != nil {
		return nil, err
	}
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", path)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errX, err)
	}
	c, err := newXClient(conn, log)
	if err != nil {
		conn.Close()
		return nil, err
	}
	return c, nil
}

// keyLoc is where a keysym sits in the keymap.
type keyLoc struct {
	kc    byte
	shift bool // in the second column: press with Shift
}

// xClient is one X connection used for XTEST input. Its methods are safe
// for concurrent use.
type xClient struct {
	conn net.Conn
	log  *slog.Logger
	dead atomic.Bool

	root          uint32
	width, height int
	xtestOp       byte

	mu       sync.Mutex // serializes requests and the keymap state below
	kpk      int
	syms     map[uint32]keyLoc
	shiftKC  byte
	scratch  []byte          // free keycodes, rotated
	bound    map[byte]uint32 // scratch keycode -> keysym bound to it
	next     int
	pressed  map[uint32]keyLoc // keys down -> where they were pressed
	pressedK map[byte]int      // keycode -> keys down on it
}

// newXClient sets the connection up: setup, XTEST, the keyboard mapping. It
// then drains the server's events and errors in the background.
func newXClient(conn net.Conn, log *slog.Logger) (*xClient, error) {
	c := &xClient{
		conn: conn, log: log,
		bound: map[byte]uint32{}, pressed: map[uint32]keyLoc{}, pressedK: map[byte]int{},
	}
	_ = conn.SetDeadline(time.Now().Add(xIOTimeout))
	minKC, maxKC, err := c.setup()
	if err != nil {
		return nil, err
	}
	if err := c.queryXTEST(); err != nil {
		return nil, err
	}
	if err := c.loadKeymap(minKC, maxKC); err != nil {
		return nil, err
	}
	_ = conn.SetDeadline(time.Time{})
	go c.drain()
	return c, nil
}

// Screen is the size of the display's first screen.
func (c *xClient) Screen() (int, int) { return c.width, c.height }

// Dead reports whether the connection failed.
func (c *xClient) Dead() bool { return c.dead.Load() }

// Close closes the connection.
func (c *xClient) Close() error {
	c.dead.Store(true)
	return c.conn.Close()
}

// setup runs the connection setup (X11 protocol, section 8).
func (c *xClient) setup() (minKC, maxKC byte, err error) {
	// Little-endian, protocol 11.0, no authorization.
	req := []byte{'l', 0, 11, 0, 0, 0, 0, 0, 0, 0, 0, 0}
	if _, err := c.conn.Write(req); err != nil {
		return 0, 0, fmt.Errorf("%w: setup: %w", errX, err)
	}
	var h [8]byte
	if _, err := io.ReadFull(c.conn, h[:]); err != nil {
		return 0, 0, fmt.Errorf("%w: setup: %w", errX, err)
	}
	extra := int(binary.LittleEndian.Uint16(h[6:])) * 4
	if extra > xMaxSetup {
		return 0, 0, fmt.Errorf("%w: setup reply of %d bytes", errX, extra)
	}
	data := make([]byte, extra)
	if _, err := io.ReadFull(c.conn, data); err != nil {
		return 0, 0, fmt.Errorf("%w: setup: %w", errX, err)
	}
	if h[0] != 1 {
		reason := data[:min(int(h[1]), len(data))]
		return 0, 0, fmt.Errorf("%w: setup refused (status %d): %q", errX, h[0], truncate(string(reason), 100))
	}
	if len(data) < 32 {
		return 0, 0, fmt.Errorf("%w: setup reply too short", errX)
	}
	vendorLen := int(binary.LittleEndian.Uint16(data[16:]))
	nScreens := int(data[20])
	nFormats := int(data[21])
	minKC, maxKC = data[26], data[27]
	if minKC < 8 || maxKC < minKC {
		return 0, 0, fmt.Errorf("%w: bad keycode range %d-%d", errX, minKC, maxKC)
	}
	off := 32 + (vendorLen+3)&^3 + 8*nFormats
	if nScreens < 1 || off+40 > len(data) {
		return 0, 0, fmt.Errorf("%w: setup reply has no screen", errX)
	}
	s := data[off:]
	c.root = binary.LittleEndian.Uint32(s[0:])
	c.width = int(binary.LittleEndian.Uint16(s[20:]))
	c.height = int(binary.LittleEndian.Uint16(s[22:]))
	if c.width == 0 || c.height == 0 {
		return 0, 0, fmt.Errorf("%w: screen of %dx%d", errX, c.width, c.height)
	}
	return minKC, maxKC, nil
}

// request sends one request.
func (c *xClient) request(b []byte) error {
	_ = c.conn.SetWriteDeadline(time.Now().Add(xIOTimeout))
	if _, err := c.conn.Write(b); err != nil {
		c.dead.Store(true)
		return fmt.Errorf("%w: write: %w", errX, err)
	}
	return nil
}

// reply reads until the reply to sequence number seq, skipping events and
// bounded in what it reads. An X error for seq is returned as an error.
func (c *xClient) reply(seq uint16) ([]byte, error) {
	for range xMaxSkipped {
		var p [32]byte
		if _, err := io.ReadFull(c.conn, p[:]); err != nil {
			return nil, fmt.Errorf("%w: read: %w", errX, err)
		}
		got := binary.LittleEndian.Uint16(p[2:])
		switch p[0] {
		case 0: // error
			if got == seq {
				return nil, fmt.Errorf("%w: error %d for request %d", errX, p[1], seq)
			}
		case 1: // reply
			extra := int(binary.LittleEndian.Uint32(p[4:]))
			if extra < 0 || extra > xMaxReply/4 {
				return nil, fmt.Errorf("%w: reply of %d words", errX, extra)
			}
			full := make([]byte, 32+4*extra)
			copy(full, p[:])
			if _, err := io.ReadFull(c.conn, full[32:]); err != nil {
				return nil, fmt.Errorf("%w: read: %w", errX, err)
			}
			if got == seq {
				return full, nil
			}
		}
		// An event or another request's answer: skip it.
	}
	return nil, fmt.Errorf("%w: no reply to request %d", errX, seq)
}

// queryXTEST finds the XTEST extension's major opcode (request 1).
func (c *xClient) queryXTEST() error {
	name := "XTEST"
	req := []byte{xReqQueryExtension, 0, 4, 0, byte(len(name)), 0, 0, 0}
	req = append(req, name...)
	req = append(req, 0, 0, 0) // pad to 4
	if err := c.request(req); err != nil {
		return err
	}
	r, err := c.reply(1)
	if err != nil {
		return err
	}
	if r[8] == 0 {
		return fmt.Errorf("%w: the display has no XTEST extension", errX)
	}
	c.xtestOp = r[9]
	if c.xtestOp < 128 {
		return fmt.Errorf("%w: XTEST opcode %d is not an extension opcode", errX, c.xtestOp)
	}
	return nil
}

// loadKeymap reads the keyboard mapping (request 2) and indexes it.
func (c *xClient) loadKeymap(minKC, maxKC byte) error {
	count := int(maxKC) - int(minKC) + 1
	if err := c.request([]byte{xReqGetKeyboardMapping, 0, 2, 0, minKC, byte(count), 0, 0}); err != nil {
		return err
	}
	r, err := c.reply(2)
	if err != nil {
		return err
	}
	kpk := int(r[1])
	if kpk < 1 || kpk > xMaxKeysymsPerKeycode || len(r) != 32+4*count*kpk {
		return fmt.Errorf("%w: keyboard mapping of %d bytes for %d keycodes x %d", errX, len(r)-32, count, kpk)
	}
	c.kpk = kpk
	c.syms = map[uint32]keyLoc{}
	syms := r[32:]
	for i := range count {
		kc := byte(int(minKC) + i)
		row := syms[4*kpk*i : 4*kpk*(i+1)]
		empty := true
		for col := range kpk {
			s := binary.LittleEndian.Uint32(row[4*col:])
			if s == 0 {
				continue
			}
			empty = false
			if col > 1 {
				continue // group 2 and beyond: not reachable with Shift alone
			}
			if _, seen := c.syms[s]; !seen || col == 0 && c.syms[s].shift {
				c.syms[s] = keyLoc{kc: kc, shift: col == 1}
			}
		}
		if empty {
			c.scratch = append(c.scratch, kc)
		}
	}
	if len(c.scratch) > xScratchKeycodes {
		c.scratch = c.scratch[len(c.scratch)-xScratchKeycodes:]
	}
	if l, ok := c.syms[keysymShiftL]; ok && !l.shift {
		c.shiftKC = l.kc
	}
	return nil
}

// drain reads and discards what the server sends after the setup (events
// such as MappingNotify, and errors, which are logged) until the connection
// ends.
func (c *xClient) drain() {
	logged := 0
	for {
		var p [32]byte
		if _, err := io.ReadFull(c.conn, p[:]); err != nil {
			c.dead.Store(true)
			return
		}
		switch p[0] {
		case 0:
			if logged < 5 && c.log != nil {
				c.log.Warn("x11 error", "code", p[1], "major", p[10])
				logged++
			}
		case 1:
			extra := int(binary.LittleEndian.Uint32(p[4:]))
			if extra < 0 || extra > xMaxReply/4 {
				c.dead.Store(true)
				c.conn.Close()
				return
			}
			if _, err := io.CopyN(io.Discard, c.conn, int64(4*extra)); err != nil {
				c.dead.Store(true)
				return
			}
		}
	}
}

// fakeInput sends one XTEST FakeInput request (c.mu held).
func (c *xClient) fakeInput(typ, detail byte, x, y int) error {
	b := make([]byte, 36)
	b[0], b[1] = c.xtestOp, xtestFakeInput
	binary.LittleEndian.PutUint16(b[2:], 9)
	b[4], b[5] = typ, detail
	if typ == xMotionNotify {
		binary.LittleEndian.PutUint32(b[12:], c.root)
		binary.LittleEndian.PutUint16(b[24:], uint16(int16(x)))
		binary.LittleEndian.PutUint16(b[26:], uint16(int16(y)))
	}
	return c.request(b)
}

// Move moves the pointer to (x, y), already clamped to the screen.
func (c *xClient) Move(x, y int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.fakeInput(xMotionNotify, 0, x, y)
}

// Button presses or releases pointer button b (1-7).
func (c *xClient) Button(b int, down bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	typ := byte(xButtonRelease)
	if down {
		typ = xButtonPress
	}
	return c.fakeInput(typ, byte(b), 0, 0)
}

// Key presses or releases the key of keysym sym. A keysym in the keymap's
// second column is pressed with Shift around it; one outside the keymap is
// bound to a free keycode first.
func (c *xClient) Key(sym uint32, down bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !down {
		loc, ok := c.pressed[sym]
		if !ok {
			return nil // not down: nothing to release
		}
		delete(c.pressed, sym)
		if c.pressedK[loc.kc]--; c.pressedK[loc.kc] <= 0 {
			delete(c.pressedK, loc.kc)
		}
		return c.fakeInput(xKeyRelease, loc.kc, 0, 0)
	}
	if _, ok := c.pressed[sym]; ok {
		return c.fakeInput(xKeyPress, c.pressed[sym].kc, 0, 0) // auto-repeat
	}
	loc, err := c.locate(sym)
	if err != nil {
		return err
	}
	shift := loc.shift && c.shiftKC != 0
	if shift {
		if err := c.fakeInput(xKeyPress, c.shiftKC, 0, 0); err != nil {
			return err
		}
	}
	if err := c.fakeInput(xKeyPress, loc.kc, 0, 0); err != nil {
		return err
	}
	if shift {
		// The character was made at the press; Shift goes up at once.
		if err := c.fakeInput(xKeyRelease, c.shiftKC, 0, 0); err != nil {
			return err
		}
	}
	c.pressed[sym] = loc
	c.pressedK[loc.kc]++
	return nil
}

// locate finds or makes a keycode for sym (c.mu held).
func (c *xClient) locate(sym uint32) (keyLoc, error) {
	if loc, ok := c.syms[sym]; ok {
		return loc, nil
	}
	for kc, s := range c.bound {
		if s == sym {
			return keyLoc{kc: kc}, nil
		}
	}
	for range len(c.scratch) {
		kc := c.scratch[c.next%len(c.scratch)]
		c.next++
		if c.pressedK[kc] > 0 {
			continue // held: never rebind under a pressed key
		}
		// Every column gets the keysym, so no modifier changes it.
		req := make([]byte, 8, 8+4*c.kpk)
		req[0], req[1] = xReqChangeKeyboardMapping, 1
		binary.LittleEndian.PutUint16(req[2:], uint16(2+c.kpk))
		req[4], req[5] = kc, byte(c.kpk)
		for range c.kpk {
			req = binary.LittleEndian.AppendUint32(req, sym)
		}
		if err := c.request(req); err != nil {
			return keyLoc{}, err
		}
		c.bound[kc] = sym
		return keyLoc{kc: kc}, nil
	}
	return keyLoc{}, fmt.Errorf("%w: no free keycode for keysym %#x", errX, sym)
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}
