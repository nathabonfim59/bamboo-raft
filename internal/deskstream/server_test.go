package deskstream

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

// serverTest is a Server on loopback with a fake source, a fake injector
// and a fake clock (no time passes unless the test says so).
type serverTest struct {
	addr  string
	clock *fakeClock
	src   *fakeSource
	inj   *fakeInjector
	srv   *Server
}

func newServerTest(t *testing.T) *serverTest {
	t.Helper()
	st := &serverTest{clock: newFakeClock(), src: newFakeSource(), inj: &fakeInjector{w: 1920, h: 1080}}
	st.srv = New(Options{
		Caps: Caps{30, 5000}, Clock: st.clock, Source: st.src,
		DialInput: func(context.Context) (InputConn, error) { return st.inj, nil },
	})
	ln, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	st.addr = ln.Addr().String()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = st.srv.Serve(ctx, ln)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return st
}

// wsTestClient is a raw RFC 6455 client: masked frames out, anything in.
type wsTestClient struct {
	conn net.Conn
	br   *bufio.Reader
}

func (st *serverTest) dial(t *testing.T, query string) *wsTestClient {
	t.Helper()
	c, resp, err := st.dialRaw(query)
	if err != nil {
		t.Fatal(err)
	}
	if resp != http.StatusSwitchingProtocols {
		t.Fatalf("handshake status %d", resp)
	}
	t.Cleanup(func() { c.conn.Close() })
	return c
}

func (st *serverTest) dialRaw(query string) (*wsTestClient, int, error) {
	conn, err := net.Dial("tcp", st.addr)
	if err != nil {
		return nil, 0, err
	}
	var nonce [16]byte
	_, _ = rand.Read(nonce[:])
	req := "GET " + StreamPath + query + " HTTP/1.1\r\nHost: " + st.addr +
		"\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: " +
		base64.StdEncoding.EncodeToString(nonce[:]) + "\r\n\r\n"
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := io.WriteString(conn, req); err != nil {
		conn.Close()
		return nil, 0, err
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		conn.Close()
		return nil, 0, err
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		conn.Close()
		return nil, resp.StatusCode, nil
	}
	return &wsTestClient{conn: conn, br: br}, resp.StatusCode, nil
}

// send writes one masked frame.
func (c *wsTestClient) send(t *testing.T, op byte, fin bool, p []byte) {
	t.Helper()
	b0 := op
	if fin {
		b0 |= 0x80
	}
	h := []byte{b0}
	switch n := len(p); {
	case n <= 125:
		h = append(h, 0x80|byte(n))
	case n <= 0xFFFF:
		h = append(h, 0x80|126)
		h = binary.BigEndian.AppendUint16(h, uint16(n))
	default:
		h = append(h, 0x80|127)
		h = binary.BigEndian.AppendUint64(h, uint64(n))
	}
	mask := []byte{1, 2, 3, 4}
	h = append(h, mask...)
	for i, x := range p {
		h = append(h, x^mask[i%4])
	}
	if _, err := c.conn.Write(h); err != nil && !errors.Is(err, net.ErrClosed) {
		t.Logf("send: %v", err) // the server may already have closed
	}
}

func (c *wsTestClient) text(t *testing.T, s string) { c.send(t, opText, true, []byte(s)) }

// read returns the next frame.
func (c *wsTestClient) read() (byte, []byte, error) {
	var h [2]byte
	if _, err := io.ReadFull(c.br, h[:]); err != nil {
		return 0, nil, err
	}
	n := uint64(h[1] & 0x7f)
	switch n {
	case 126:
		var b [2]byte
		if _, err := io.ReadFull(c.br, b[:]); err != nil {
			return 0, nil, err
		}
		n = uint64(binary.BigEndian.Uint16(b[:]))
	case 127:
		var b [8]byte
		if _, err := io.ReadFull(c.br, b[:]); err != nil {
			return 0, nil, err
		}
		n = binary.BigEndian.Uint64(b[:])
	}
	if n > 1<<20 {
		return 0, nil, fmt.Errorf("frame of %d bytes", n)
	}
	p := make([]byte, n)
	if _, err := io.ReadFull(c.br, p); err != nil {
		return 0, nil, err
	}
	return h[0] & 0x0f, p, nil
}

// closeCode reads until the close frame and returns its code and reason.
func (c *wsTestClient) closeCode(t *testing.T) (int, string) {
	t.Helper()
	for {
		op, p, err := c.read()
		if err != nil {
			t.Fatalf("no close frame: %v", err)
		}
		if op == opClose {
			if len(p) < 2 {
				t.Fatalf("close frame without a code")
			}
			return int(binary.BigEndian.Uint16(p)), string(p[2:])
		}
	}
}

// pong sends a ping message and waits for its pong: every message sent
// before it has been handled.
func (c *wsTestClient) pong(t *testing.T, id int) {
	t.Helper()
	c.text(t, fmt.Sprintf(`{"t":"ping","id":%d}`, id))
	want := fmt.Sprintf(`{"t":"pong","id":%d}`, id)
	for {
		op, p, err := c.read()
		if err != nil {
			t.Fatalf("no pong: %v", err)
		}
		if op == opClose {
			t.Fatalf("closed before the pong: %d %s", binary.BigEndian.Uint16(p), p[2:])
		}
		if op == opText && string(p) == want {
			return
		}
	}
}

// TestHostileInput: each rule closes the socket with its own code, and the
// reason says which check refused it.
func TestHostileInput(t *testing.T) {
	for _, tc := range []struct {
		name   string
		send   func(t *testing.T, c *wsTestClient)
		code   int
		reason string
	}{
		{"oversized_frame", func(t *testing.T, c *wsTestClient) {
			c.text(t, `{"t":"text","text":"`+strings.Repeat("a", MaxMessage)+`"}`)
		}, CloseTooBig, "over 256 bytes"},
		{"oversized_fragments", func(t *testing.T, c *wsTestClient) {
			c.send(t, opText, false, []byte(strings.Repeat(" ", 200)))
			c.send(t, opContinuation, true, []byte(strings.Repeat(" ", 100)))
		}, CloseTooBig, "over 256 bytes"},
		{"binary", func(t *testing.T, c *wsTestClient) { c.send(t, opBinary, true, []byte{1, 2}) }, CloseBinary, "binary"},
		{"malformed_json", func(t *testing.T, c *wsTestClient) { c.text(t, `{"t":"move","x":1,`) }, CloseBadMessage, "malformed"},
		{"not_an_object", func(t *testing.T, c *wsTestClient) { c.text(t, `[1,2]`) }, CloseBadMessage, "malformed"},
		{"unknown_type", func(t *testing.T, c *wsTestClient) { c.text(t, `{"t":"exec","cmd":"id"}`) }, CloseBadMessage, ""},
		{"unknown_field", func(t *testing.T, c *wsTestClient) { c.text(t, `{"t":"move","x":1,"y":2,"z":3}`) }, CloseBadMessage, "malformed"},
		{"field_of_another_type", func(t *testing.T, c *wsTestClient) { c.text(t, `{"t":"move","x":1,"y":2,"key":"a"}`) }, CloseBadMessage, "not allowed"},
		{"missing_field", func(t *testing.T, c *wsTestClient) { c.text(t, `{"t":"key","key":"a"}`) }, CloseBadMessage, "needs field down"},
		{"duplicate_field", func(t *testing.T, c *wsTestClient) { c.text(t, `{"t":"move","x":1,"x":2,"y":2}`) }, CloseBadMessage, "malformed"},
		{"fractional_coordinate", func(t *testing.T, c *wsTestClient) { c.text(t, `{"t":"move","x":1.5,"y":2}`) }, CloseBadMessage, "malformed"},
		{"unknown_key", func(t *testing.T, c *wsTestClient) { c.text(t, `{"t":"key","key":"XF86PowerOff","down":true}`) }, CloseKeyNotAllow, "allow-list"},
		{"key_control_char", func(t *testing.T, c *wsTestClient) { c.text(t, `{"t":"key","key":"Return\n","down":true}`) }, CloseKeyNotAllow, "key name"},
		{"key_shell_text", func(t *testing.T, c *wsTestClient) { c.text(t, `{"t":"key","key":"a; id","down":true}`) }, CloseKeyNotAllow, "key name"},
		{"text_control_c0", func(t *testing.T, c *wsTestClient) { c.text(t, `{"t":"text","text":"ls\u000d"}`) }, CloseBadText, "control"},
		{"text_escape", func(t *testing.T, c *wsTestClient) { c.text(t, `{"t":"text","text":"\u001b[A"}`) }, CloseBadText, "control"},
		{"text_del", func(t *testing.T, c *wsTestClient) { c.text(t, `{"t":"text","text":"a\u007f"}`) }, CloseBadText, "control"},
		{"text_c1", func(t *testing.T, c *wsTestClient) { c.text(t, `{"t":"text","text":"a\u0085"}`) }, CloseBadText, "control"},
		{"text_bidi_override", func(t *testing.T, c *wsTestClient) { c.text(t, `{"t":"text","text":"a\u202e"}`) }, CloseBadText, "control"},
		{"text_too_long", func(t *testing.T, c *wsTestClient) {
			c.text(t, `{"t":"text","text":"`+strings.Repeat("é", 33)+`"}`)
		}, CloseBadText, "1 to 64 bytes"},
		{"text_empty", func(t *testing.T, c *wsTestClient) { c.text(t, `{"t":"text","text":""}`) }, CloseBadText, "1 to 64 bytes"},
		{"button_out_of_range", func(t *testing.T, c *wsTestClient) { c.text(t, `{"t":"button","button":9,"down":true}`) }, CloseOutOfRange, "button"},
		{"wheel_out_of_range", func(t *testing.T, c *wsTestClient) { c.text(t, `{"t":"wheel","dy":1000}`) }, CloseOutOfRange, "wheel"},
		{"ack_ahead", func(t *testing.T, c *wsTestClient) { c.text(t, `{"t":"ack","seq":5}`) }, CloseOutOfRange, "ack"},
		{"flood", func(t *testing.T, c *wsTestClient) {
			for range MaxRate + 1 {
				c.text(t, `{"t":"move","x":1,"y":1}`)
			}
		}, CloseRateExceeded, "messages a second"},
		{"ping_flood", func(t *testing.T, c *wsTestClient) {
			for range MaxRate + 1 {
				c.send(t, opPing, true, nil)
			}
		}, CloseRateExceeded, "messages a second"},
		{"unmasked", func(t *testing.T, c *wsTestClient) {
			_, _ = c.conn.Write([]byte{0x81, 2, '{', '}'})
		}, CloseProtocol, "unmasked"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := newServerTest(t)
			c := st.dial(t, "")
			tc.send(t, c)
			code, reason := c.closeCode(t)
			if code != tc.code || !strings.Contains(reason, tc.reason) {
				t.Fatalf("closed with %d %q, want %d with %q", code, reason, tc.code, tc.reason)
			}
		})
	}
}

// TestRateWithinCap: MaxRate messages in a second pass, and the bucket
// refills with time.
func TestRateWithinCap(t *testing.T) {
	st := newServerTest(t)
	c := st.dial(t, "")
	for range MaxRate - 1 {
		c.text(t, `{"t":"move","x":1,"y":1}`)
	}
	c.pong(t, 1) // the 200th
	st.clock.Advance(time.Second)
	for range MaxRate - 1 {
		c.text(t, `{"t":"move","x":1,"y":1}`)
	}
	c.pong(t, 2)
}

// TestInputApplied: coordinates are clamped to the screen; keys, text,
// buttons and the wheel reach the injector; what a viewer holds is
// released when it leaves.
func TestInputApplied(t *testing.T) {
	st := newServerTest(t)
	c := st.dial(t, "")
	for _, m := range []string{
		`{"t":"move","x":-50,"y":99999}`,
		`{"t":"move","x":9223372036854775807,"y":-9223372036854775808}`,
		`{"t":"move","x":100,"y":200}`,
		`{"t":"button","button":1,"down":true}`,
		`{"t":"key","key":"Control_L","down":true}`,
		`{"t":"key","key":"c","down":true}`,
		`{"t":"key","key":"c","down":false}`,
		`{"t":"wheel","dy":-2,"dx":1}`,
		`{"t":"text","text":"A é€"}`,
	} {
		c.text(t, m)
	}
	c.pong(t, 1)
	want := []string{
		"move 0 1079",
		"move 1919 0",
		"move 100 200",
		"button 1 down",
		"key 0xffe3 down",
		"key 0x63 down",
		"key 0x63 up",
		"button 4 down", "button 4 up", "button 4 down", "button 4 up",
		"button 7 down", "button 7 up",
		"key 0x41 down", "key 0x41 up",
		"key 0x20 down", "key 0x20 up",
		"key 0xe9 down", "key 0xe9 up",
		"key 0x10020ac down", "key 0x10020ac up",
	}
	if got := st.inj.got(); !slices.Equal(got, want) {
		t.Fatalf("injected\n%q\nwant\n%q", got, want)
	}
	c.text(t, `{"t":"ack","seq":0}`) // a violation: the viewer is closed
	c.closeCode(t)
	// The release comes before the close frame.
	got := st.inj.got()[len(want):]
	if !slices.Contains(got, "button 1 up") || !slices.Contains(got, "key 0xffe3 up") || len(got) != 2 {
		t.Fatalf("held input released on leave: %q, want button 1 and Control_L up", got)
	}
}

// TestStreamFrames: a viewer gets the config message, then binary frames
// with the 16-byte header, starting at the keyframe.
func TestStreamFrames(t *testing.T) {
	st := newServerTest(t)
	c := st.dial(t, "?fps=15")
	run := st.src.next(t)
	if run.cfg != (EncoderConfig{Width: 1920, Height: 1080, FPS: 15, Kbps: 5000}) {
		t.Fatalf("encoder config %+v", run.cfg)
	}
	run.emit(deltaAU()) // before the keyframe: not sent
	run.emit(keyAU())
	run.emit(deltaAU())
	op, p, err := c.read()
	if err != nil || op != opText {
		t.Fatalf("first message: op %d err %v", op, err)
	}
	var cfg configMsg
	if err := json.Unmarshal(p, &cfg); err != nil || cfg != (configMsg{T: "config", Codec: "avc1.42c028", Width: 1920, Height: 1080, FPS: 15, Kbps: 5000}) {
		t.Fatalf("config %s (%v)", p, err)
	}
	for i, wantKey := range []bool{true, false} {
		op, p, err := c.read()
		if err != nil || op != opBinary || len(p) < FrameHeaderSize {
			t.Fatalf("frame %d: op %d len %d err %v", i, op, len(p), err)
		}
		if p[0] != FrameVersion || (p[1]&FlagKey != 0) != wantKey {
			t.Fatalf("frame %d header % x", i, p[:FrameHeaderSize])
		}
		if seq := binary.BigEndian.Uint32(p[4:]); seq != uint32(i+2) {
			t.Fatalf("frame %d seq %d, want %d", i, seq, i+2)
		}
		if ts := int64(binary.BigEndian.Uint64(p[8:])); ts != st.clock.Now().UnixMicro() {
			t.Fatalf("frame %d ts %d", i, ts)
		}
	}
	c.text(t, `{"t":"ack","seq":3}`)
	c.pong(t, 7)
}

// TestStreamHandshakeRefusals: bad queries and a full streamer are refused
// with an HTTP status before the upgrade.
func TestStreamHandshakeRefusals(t *testing.T) {
	st := newServerTest(t)
	for _, q := range []string{"?fps=0", "?fps=-1", "?fps=abc", "?fps=1&fps=2"} {
		if _, code, err := st.dialRaw(q); err != nil || code != http.StatusBadRequest {
			t.Errorf("query %s: status %d err %v, want 400", q, code, err)
		}
	}
	for i := range MaxViewers {
		st.dial(t, "").pong(t, i) // joined: its read loop answers
	}
	if _, code, err := st.dialRaw(""); err != nil || code != http.StatusServiceUnavailable {
		t.Fatalf("viewer over the cap: status %d err %v, want 503", code, err)
	}
	resp, err := http.Get("http://" + st.addr + "/")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET / = %d, want 404 (only the two paths)", resp.StatusCode)
	}
	resp, err = http.Get("http://" + st.addr + HealthPath)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var h Health
	if err := json.Unmarshal(body, &h); err != nil || h.Viewers != MaxViewers || h.CapFPS != 30 {
		t.Fatalf("health %s (%v)", body, err)
	}
}

// TestListenLoopbackOnly: the streamer listens on a loopback IP or not at
// all, and its default address is 127.0.0.1:6082.
func TestListenLoopbackOnly(t *testing.T) {
	if DefaultAddr != "127.0.0.1:6082" || Port != 6082 {
		t.Fatalf("DefaultAddr %s Port %d", DefaultAddr, Port)
	}
	for _, addr := range []string{"0.0.0.0:0", ":0", "[::]:0", "localhost:0", "192.0.2.1:0", "example.com:0", "garbage"} {
		if ln, err := Listen(addr); err == nil {
			ln.Close()
			t.Errorf("Listen(%q) succeeded; want refused", addr)
		}
	}
	ln, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if ip := ln.Addr().(*net.TCPAddr).IP; !ip.IsLoopback() {
		t.Fatalf("listening on %v", ip)
	}
}
