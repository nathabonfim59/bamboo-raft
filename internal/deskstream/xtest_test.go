package deskstream

import (
	"encoding/binary"
	"io"
	"math/rand/v2"
	"net"
	"strconv"
	"testing"
	"time"
)

// xFake is a fake X server on one end of a pipe: it answers the setup,
// QueryExtension and GetKeyboardMapping like Xvfb, and records every other
// request.
type xFake struct {
	conn net.Conn
	reqs chan []byte
}

// xFakeKeymap: keycodes 8..15, two keysyms each.
var xFakeKeymap = [][2]uint32{
	{'a', 'A'},
	{keysymShiftL, 0},
	{'1', '!'},
	{0xff0d, 0},                    // Return
	{0, 0}, {0, 0}, {0, 0}, {0, 0}, // free: scratch keycodes 12-15, used in order
}

const xFakeXTEST = 140

func xFakeSetupReply() []byte {
	vendor := "fake"
	data := make([]byte, 32)
	binary.LittleEndian.PutUint16(data[16:], uint16(len(vendor)))
	data[20], data[21] = 1, 1 // one screen, one format
	data[26], data[27] = 8, 15
	data = append(data, vendor...)
	data = append(data, make([]byte, 8)...) // one format
	scr := make([]byte, 40)
	binary.LittleEndian.PutUint32(scr[0:], 0x123)
	binary.LittleEndian.PutUint16(scr[20:], 1920)
	binary.LittleEndian.PutUint16(scr[22:], 1080)
	data = append(data, scr...)
	h := []byte{1, 0, 11, 0, 0, 0, 0, 0}
	binary.LittleEndian.PutUint16(h[6:], uint16(len(data)/4))
	return append(h, data...)
}

func newXFake(t *testing.T) (*xClient, *xFake) {
	t.Helper()
	cc, sc := net.Pipe()
	f := &xFake{conn: sc, reqs: make(chan []byte, 256)}
	go f.serve()
	c, err := newXClient(cc, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close(); sc.Close() })
	return c, f
}

func (f *xFake) serve() {
	var setup [12]byte
	if _, err := io.ReadFull(f.conn, setup[:]); err != nil {
		return
	}
	if _, err := f.conn.Write(xFakeSetupReply()); err != nil {
		return
	}
	seq := uint16(0)
	for {
		var h [4]byte
		if _, err := io.ReadFull(f.conn, h[:]); err != nil {
			return
		}
		n := int(binary.LittleEndian.Uint16(h[2:])) * 4
		body := make([]byte, n-4)
		if _, err := io.ReadFull(f.conn, body); err != nil {
			return
		}
		seq++
		req := append(h[:], body...)
		switch h[0] {
		case xReqQueryExtension:
			r := make([]byte, 32)
			r[0] = 1
			binary.LittleEndian.PutUint16(r[2:], seq)
			r[8], r[9] = 1, xFakeXTEST
			_, _ = f.conn.Write(r)
		case xReqGetKeyboardMapping:
			r := make([]byte, 32)
			r[0], r[1] = 1, 2
			binary.LittleEndian.PutUint16(r[2:], seq)
			binary.LittleEndian.PutUint32(r[4:], uint32(2*len(xFakeKeymap)))
			for _, k := range xFakeKeymap {
				r = binary.LittleEndian.AppendUint32(r, k[0])
				r = binary.LittleEndian.AppendUint32(r, k[1])
			}
			_, _ = f.conn.Write(r)
		default:
			f.reqs <- req
			if h[0] == xReqChangeKeyboardMapping {
				// Every client gets MappingNotify: the client must drain it.
				ev := make([]byte, 32)
				ev[0] = 34
				_, _ = f.conn.Write(ev)
			}
		}
	}
}

// next returns the next recorded request, decoded for the assertions.
func (f *xFake) next(t *testing.T) string {
	t.Helper()
	select {
	case r := <-f.reqs:
		switch r[0] {
		case xFakeXTEST:
			if r[1] != xtestFakeInput || len(r) != 36 {
				t.Fatalf("XTEST request %d of %d bytes", r[1], len(r))
			}
			typ, detail := r[4], r[5]
			names := map[byte]string{2: "press", 3: "release", 4: "bpress", 5: "brelease", 6: "motion"}
			if typ == xMotionNotify {
				return names[typ] + " " + strconv.Itoa(int(int16(binary.LittleEndian.Uint16(r[24:])))) + "," +
					strconv.Itoa(int(int16(binary.LittleEndian.Uint16(r[26:])))) + " root " + strconv.Itoa(int(binary.LittleEndian.Uint32(r[12:])))
			}
			return names[typ] + " " + strconv.Itoa(int(detail))
		case xReqChangeKeyboardMapping:
			return "map " + strconv.Itoa(int(r[4])) + " " + strconv.Itoa(int(binary.LittleEndian.Uint32(r[8:]))) + " x" + strconv.Itoa(int(r[5]))
		}
		t.Fatalf("unexpected request %d", r[0])
	case <-time.After(10 * time.Second):
		t.Fatal("no request")
	}
	return ""
}

// TestXTESTInput: the setup gives the screen; a lowercase key is pressed
// alone, an uppercase one with Shift around it, a character outside the
// keymap is bound to a free keycode first, the pointer moves on the root.
func TestXTESTInput(t *testing.T) {
	c, f := newXFake(t)
	if w, h := c.Screen(); w != 1920 || h != 1080 {
		t.Fatalf("screen %dx%d", w, h)
	}
	steps := []struct {
		do   func() error
		want []string
	}{
		{func() error { return c.Key('a', true) }, []string{"press 8"}},
		{func() error { return c.Key('a', false) }, []string{"release 8"}},
		{func() error { return c.Key('A', true) }, []string{"press 9", "press 8", "release 9"}},
		{func() error { return c.Key('A', false) }, []string{"release 8"}},
		{func() error { return c.Key(0x10020ac, true) }, []string{"map 12 16785580 x2", "press 12"}},
		{func() error { return c.Key(0x10020ac, false) }, []string{"release 12"}},
		{func() error { return c.Key(0x10020ac, true) }, []string{"press 12"}}, // still bound
		{func() error { return c.Key(0xe9, true) }, []string{"map 13 233 x2", "press 13"}},
		{func() error { return c.Move(100, 200) }, []string{"motion 100,200 root 291"}},
		{func() error { return c.Button(1, true) }, []string{"bpress 1"}},
		{func() error { return c.Button(1, false) }, []string{"brelease 1"}},
	}
	for i, s := range steps {
		if err := s.do(); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
		for _, w := range s.want {
			if got := f.next(t); got != w {
				t.Fatalf("step %d: request %q, want %q", i, got, w)
			}
		}
	}
	if c.Dead() {
		t.Fatal("the connection died")
	}
}

// TestXTESTHostileServer: a server that breaks the protocol in the setup or
// its replies makes newXClient fail, never panic, hang or allocate what a
// length field claims.
func TestXTESTHostileServer(t *testing.T) {
	good := xFakeSetupReply()
	qe := func(seq uint16, present, op byte) []byte {
		r := make([]byte, 32)
		r[0] = 1
		binary.LittleEndian.PutUint16(r[2:], seq)
		r[8], r[9] = present, op
		return r
	}
	cases := map[string][]byte{
		"closed":            nil,
		"refused":           append([]byte{0, 5, 11, 0, 0, 0, 2, 0}, "nope\x00\x00\x00\x00"...),
		"refused_short":     {0, 200, 11, 0, 0, 0, 1, 0, 'x', 'y', 'z', 'w'},
		"truncated_setup":   good[:len(good)-7],
		"setup_huge_claim":  {1, 0, 11, 0, 0, 0, 0xff, 0xff},
		"no_screen":         xSetupWith(func(d []byte) { d[20] = 0 }),
		"vendor_overrun":    xSetupWith(func(d []byte) { binary.LittleEndian.PutUint16(d[16:], 0xffff) }),
		"bad_keycodes":      xSetupWith(func(d []byte) { d[26], d[27] = 20, 10 }),
		"zero_screen":       xSetupWith(func(d []byte) { binary.LittleEndian.PutUint16(d[32+4+8+20:], 0) }),
		"no_xtest":          append(append([]byte{}, good...), qe(1, 0, 0)...),
		"xtest_low_opcode":  append(append([]byte{}, good...), qe(1, 1, 5)...),
		"reply_huge_claim":  append(append(append([]byte{}, good...), 1, 0, 1, 0, 0xff, 0xff, 0xff, 0x7f), make([]byte, 24)...),
		"error_for_request": append(append([]byte{}, good...), append([]byte{0, 2, 1, 0}, make([]byte, 28)...)...),
		"keymap_mismatch": append(append(append([]byte{}, good...), qe(1, 1, 140)...),
			append([]byte{1, 2, 2, 0, 1, 0, 0, 0}, make([]byte, 28)...)...),
		"keymap_zero_width": append(append(append([]byte{}, good...), qe(1, 1, 140)...),
			append([]byte{1, 0, 2, 0, 0, 0, 0, 0}, make([]byte, 24)...)...),
		"only_events": append(append([]byte{}, good...), make([]byte, 32*(xMaxSkipped+1))...),
	}
	for name, script := range cases {
		t.Run(name, func(t *testing.T) { xHostileRun(t, script) })
	}
	// Random bytes after a valid setup, and random setups: deterministic
	// seeds, so a failure reproduces.
	rng := rand.New(rand.NewPCG(1, 2))
	for range 300 {
		n := rng.IntN(600)
		junk := make([]byte, n)
		for i := range junk {
			junk[i] = byte(rng.Uint32())
		}
		xHostileRun(t, junk)
		xHostileRun(t, append(append([]byte{}, good...), junk...))
		mut := append([]byte{}, good...)
		for range 1 + rng.IntN(4) {
			mut[rng.IntN(len(mut))] = byte(rng.Uint32())
		}
		xHostileRun(t, mut)
	}
}

func xSetupWith(f func(data []byte)) []byte {
	r := xFakeSetupReply()
	f(r[8:])
	return r
}

// xHostileRun plays script to a new client and closes; newXClient must
// return (an error, or a client for a script that happens to be valid)
// within the I/O timeout.
func xHostileRun(t *testing.T, script []byte) {
	t.Helper()
	cc, sc := net.Pipe()
	defer sc.Close()
	go func() {
		// Read whatever the client sends, so its writes never block.
		_, _ = io.Copy(io.Discard, sc)
	}()
	go func() {
		_, _ = sc.Write(script)
		sc.Close()
	}()
	done := make(chan struct{})
	var c *xClient
	var err error
	go func() {
		defer close(done)
		defer func() {
			if r := recover(); r != nil {
				t.Errorf("newXClient panicked on % x: %v", script[:min(len(script), 64)], r)
			}
		}()
		c, err = newXClient(cc, nil)
	}()
	select {
	case <-done:
	case <-time.After(3 * xIOTimeout):
		t.Fatalf("newXClient hung on % x", script[:min(len(script), 64)])
	}
	if c != nil && err == nil {
		c.Close()
	} else {
		cc.Close()
	}
}

// FuzzXTESTSetup: no server answer panics the client.
func FuzzXTESTSetup(f *testing.F) {
	f.Add(xFakeSetupReply())
	f.Add([]byte{1, 0, 11, 0, 0, 0, 0xff, 0xff})
	f.Fuzz(func(t *testing.T, b []byte) { xHostileRun(t, b) })
}
