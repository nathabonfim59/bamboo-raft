package computeruse

import (
	"bufio"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestCheckDebuggerURL: only a ws:// URL on 127.0.0.1 or ::1, the configured
// port and a /devtools/ path is ever dialed.
func TestCheckDebuggerURL(t *testing.T) {
	const cdp = "127.0.0.1:9222"
	for _, c := range []struct {
		name, url string
		ok        bool
		addr      string
	}{
		{"loopback", "ws://127.0.0.1:9222/devtools/page/AB12", true, "127.0.0.1:9222"},
		{"loopbacksix", "ws://[::1]:9222/devtools/browser/x", true, "[::1]:9222"},
		{"nonloopback", "ws://10.0.0.5:9222/devtools/page/AB12", false, ""},
		{"otherloopback", "ws://127.0.0.2:9222/devtools/page/AB12", false, ""},
		{"name", "ws://localhost:9222/devtools/page/AB12", false, ""},
		{"evilname", "ws://127.0.0.1.example.test:9222/devtools/page/AB12", false, ""},
		{"otherport", "ws://127.0.0.1:9333/devtools/page/AB12", false, ""},
		{"noport", "ws://127.0.0.1/devtools/page/AB12", false, ""},
		{"wss", "wss://127.0.0.1:9222/devtools/page/AB12", false, ""},
		{"http", "http://127.0.0.1:9222/devtools/page/AB12", false, ""},
		{"user", "ws://u@127.0.0.1:9222/devtools/page/AB12", false, ""},
		{"path", "ws://127.0.0.1:9222/other", false, ""},
		{"empty", "", false, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			addr, path, err := checkDebuggerURL(c.url, cdp)
			if (err == nil) != c.ok {
				t.Fatalf("checkDebuggerURL(%q) = %q, %q, %v", c.url, addr, path, err)
			}
			if c.ok && (addr != c.addr || !strings.HasPrefix(path, "/devtools/")) {
				t.Fatalf("addr %q path %q", addr, path)
			}
		})
	}
}

// cdpFake is a stand-in Chromium: /json/list and a DevTools WebSocket that
// answers each command with what reply returns.
type cdpFake struct {
	t   *testing.T
	srv *httptest.Server

	mu sync.Mutex
	// wsURL is the page's webSocketDebuggerUrl for a request to host:port.
	wsURL   func(hostport string) string
	methods []string
	origins []string
	dialed  int
	// reply answers a command; it runs with mu held.
	reply func(method string, params jsontext.Value) any
}

// set changes the fake's behavior under its lock.
func (f *cdpFake) set(fn func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn()
}

func newCDPFake(t *testing.T) *cdpFake {
	f := &cdpFake{t: t, wsURL: func(h string) string { return "ws://" + h + "/devtools/page/P1" }}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /json/list", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		u := f.wsURL(r.Host)
		f.mu.Unlock()
		_ = json.MarshalWrite(w, []map[string]string{
			{"id": "W1", "type": "service_worker", "url": "x", "webSocketDebuggerUrl": "ws://10.9.9.9:1/devtools/x"},
			{"id": "P1", "type": "page", "title": "T", "url": "https://example.test/", "webSocketDebuggerUrl": u},
		})
	})
	mux.HandleFunc("GET /devtools/page/P1", f.serveWS)
	f.srv = httptest.NewServer(mux)
	t.Cleanup(f.srv.Close)
	return f
}

// serveWS is the server half of RFC 6455, just enough for the tests.
func (f *cdpFake) serveWS(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.dialed++
	f.origins = append(f.origins, r.Header.Get("Origin"))
	f.mu.Unlock()
	key := r.Header.Get("Sec-WebSocket-Key")
	sum := sha1.Sum([]byte(key + wsGUID))
	conn, brw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		return
	}
	defer conn.Close()
	fmt.Fprintf(brw, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n",
		base64.StdEncoding.EncodeToString(sum[:]))
	brw.Flush()
	for {
		payload, err := cdpReadClientFrame(brw.Reader)
		if err != nil {
			return
		}
		var msg struct {
			ID     int64          `json:"id"`
			Method string         `json:"method"`
			Params jsontext.Value `json:"params"`
		}
		if json.Unmarshal(payload, &msg) != nil {
			return
		}
		f.mu.Lock()
		f.methods = append(f.methods, msg.Method)
		var result any = map[string]any{}
		if f.reply != nil {
			result = f.reply(msg.Method, msg.Params)
		}
		f.mu.Unlock()
		// An event first: the client must skip it.
		ev, _ := json.Marshal(map[string]any{"method": "Page.frameNavigated", "params": map[string]any{}})
		cdpWriteServerFrame(brw.Writer, 0x1, ev)
		out, _ := json.Marshal(map[string]any{"id": msg.ID, "result": result})
		cdpWriteServerFrame(brw.Writer, 0x1, out)
		brw.Flush()
	}
}

// cdpReadClientFrame reads one masked frame and returns its payload.
func cdpReadClientFrame(br *bufio.Reader) ([]byte, error) {
	var h [2]byte
	if _, err := io.ReadFull(br, h[:]); err != nil {
		return nil, err
	}
	if h[1]&0x80 == 0 {
		return nil, fmt.Errorf("unmasked client frame")
	}
	n := uint64(h[1] & 0x7F)
	switch n {
	case 126:
		var b [2]byte
		if _, err := io.ReadFull(br, b[:]); err != nil {
			return nil, err
		}
		n = uint64(binary.BigEndian.Uint16(b[:]))
	case 127:
		var b [8]byte
		if _, err := io.ReadFull(br, b[:]); err != nil {
			return nil, err
		}
		n = binary.BigEndian.Uint64(b[:])
	}
	var mask [4]byte
	if _, err := io.ReadFull(br, mask[:]); err != nil {
		return nil, err
	}
	p := make([]byte, n)
	if _, err := io.ReadFull(br, p); err != nil {
		return nil, err
	}
	for i := range p {
		p[i] ^= mask[i%4]
	}
	if h[0]&0x0F == opClose {
		return nil, io.EOF
	}
	return p, nil
}

// cdpWriteServerFrame writes one final, unmasked frame.
func cdpWriteServerFrame(w io.Writer, op byte, p []byte) {
	hdr := []byte{0x80 | op}
	switch n := len(p); {
	case n <= 125:
		hdr = append(hdr, byte(n))
	case n <= 0xFFFF:
		hdr = append(hdr, 126)
		hdr = binary.BigEndian.AppendUint16(hdr, uint16(n))
	default:
		hdr = append(hdr, 127)
		hdr = binary.BigEndian.AppendUint64(hdr, uint64(n))
	}
	w.Write(hdr)
	w.Write(p)
}

// cdpRig is a server whose CDP address is the fake's.
func cdpRig(t *testing.T, f *cdpFake) *cuRig {
	t.Helper()
	addr := strings.TrimPrefix(f.srv.URL, "http://")
	return newCURig(t, true, func(c *Config) { c.CDPAddr = addr })
}

// navigateReply answers the commands of browser_navigate.
func navigateReply(method string, params jsontext.Value) any {
	switch method {
	case "Page.navigate":
		var p struct {
			URL string `json:"url"`
		}
		_ = json.Unmarshal(params, &p)
		if p.URL != "https://example.test/a?b=1" {
			return map[string]any{"errorText": "unexpected url " + p.URL}
		}
		return map[string]any{"frameId": "F"}
	case "Runtime.evaluate":
		return map[string]any{"result": map[string]any{"type": "object", "value": map[string]any{
			"url": "https://example.test/a?b=1", "title": "A", "ready_state": "complete",
		}}}
	}
	return map[string]any{}
}

// TestBrowserNavigate: navigate goes to the page target /json/list names,
// over a WebSocket without an Origin header, and waits for the load.
func TestBrowserNavigate(t *testing.T) {
	f := newCDPFake(t)
	f.set(func() { f.reply = navigateReply })
	r := cdpRig(t, f)
	got := cuDecode[pageInfo](t, r.ok("browser_navigate", `{"url":"https://example.test/a?b=1"}`))
	if got.URL != "https://example.test/a?b=1" || got.Title != "A" || got.ReadyState != "complete" {
		t.Fatalf("navigate %+v", got)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if want := []string{"Page.navigate", "Page.bringToFront", "Runtime.evaluate"}; !slices.Equal(f.methods, want) {
		t.Fatalf("methods %q, want %q", f.methods, want)
	}
	if len(f.origins) != 1 || f.origins[0] != "" {
		t.Fatalf("Origin headers %q, want none", f.origins)
	}
}

// TestBrowserNonLoopbackRefused: a webSocketDebuggerUrl that points away
// from loopback is never dialed.
func TestBrowserNonLoopbackRefused(t *testing.T) {
	for _, c := range []struct {
		name  string
		wsURL func(hostport string) string
	}{
		{"remote", func(string) string { return "ws://203.0.113.7:9222/devtools/page/P1" }},
		{"name", func(h string) string {
			_, port, _ := net.SplitHostPort(h)
			return "ws://localhost:" + port + "/devtools/page/P1"
		}},
		{"otherloopback", func(h string) string {
			_, port, _ := net.SplitHostPort(h)
			return "ws://127.0.0.2:" + port + "/devtools/page/P1"
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newCDPFake(t)
			f.set(func() { f.wsURL = c.wsURL })
			r := cdpRig(t, f)
			if got := r.fails("browser_click", `{"selector":"#a"}`); !strings.Contains(got, "DevTools WebSocket URL") {
				t.Fatalf("error %q", got)
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			if f.dialed != 0 {
				t.Fatal("the refused URL was dialed")
			}
		})
	}
}

// TestBrowserClickSelector: the selector reaches the page as a JSON string
// literal, never as code.
func TestBrowserClickSelector(t *testing.T) {
	f := newCDPFake(t)
	var expr string // guarded by f.mu
	f.set(func() {
		f.reply = func(method string, params jsontext.Value) any {
			var p struct {
				Expression string `json:"expression"`
			}
			_ = json.Unmarshal(params, &p)
			expr = p.Expression
			return map[string]any{"result": map[string]any{"value": map[string]any{"ok": true, "tag": "button", "text": "Go"}}}
		}
	})
	r := cdpRig(t, f)
	sel := `a"); alert(1); ("`
	r.ok("browser_click", fmt.Sprintf(`{"selector":%s}`, jsString(sel)))
	f.set(func() {
		if !strings.HasSuffix(expr, "})("+jsString(sel)+")") {
			t.Errorf("expression ends %q", expr[max(len(expr)-80, 0):])
		}
	})
	// A page exception is a tool error.
	f.set(func() {
		f.reply = func(string, jsontext.Value) any {
			return map[string]any{"result": map[string]any{}, "exceptionDetails": map[string]any{
				"text": "Uncaught", "exception": map[string]any{"description": "SyntaxError: bad selector\n    at x"}}}
		}
	})
	if got := r.fails("browser_click", `{"selector":"]["}`); !strings.Contains(got, "SyntaxError: bad selector") || strings.Contains(got, "at x") {
		t.Fatalf("error %q", got)
	}
}

// TestBrowserStartsChromium: with nothing on the debugging port, the server
// starts Chromium detached, with the port and a profile under the home.
func TestBrowserStartsChromium(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close() // nothing listens there now
	r := newCURig(t, true, func(c *Config) { c.CDPAddr = addr })
	if got := r.fails("get_browser_state", `{}`); !strings.Contains(got, "no debugging port") {
		t.Fatalf("error %q", got)
	}
	var chromium []string
	cuWait(t, "chromium to be started", func() bool {
		for _, c := range r.calls() {
			if c[0] == "chromium" {
				chromium = c
				return true
			}
		}
		return false
	})
	_, port, _ := net.SplitHostPort(addr)
	for _, want := range []string{"--remote-debugging-port=" + port, "--user-data-dir=" + r.home + "/.config/bbraft-computer", "about:blank"} {
		if !slices.Contains(chromium, want) {
			t.Fatalf("chromium argv %q lacks %q", chromium, want)
		}
	}
	for _, a := range chromium {
		if strings.HasPrefix(a, "--remote-debugging-address") || a == "--no-sandbox" {
			t.Fatalf("chromium argv %q has %q", chromium, a)
		}
	}
}

// TestWebSocketRefusesBadFrames: masked server frames, fragmented or long
// control frames, reserved bits and oversized lengths are refused before
// any payload is allocated.
func TestWebSocketRefusesBadFrames(t *testing.T) {
	for _, c := range []struct {
		name  string
		frame []byte
		want  string
	}{
		{"masked", []byte{0x81, 0x80 | 1, 1, 2, 3, 4, 'x'}, "masked"},
		{"fragmentedping", []byte{0x09, 0x00}, "control frame"},
		{"longclose", append([]byte{0x88, 126, 0, 200}, make([]byte, 200)...), "control frame"},
		{"reserved", []byte{0xC1, 0x00}, "reserved"},
		{"huge", []byte{0x82, 127, 0, 0, 1, 0, 0, 0, 0, 0}, "frame over"},
		{"continuation", []byte{0x80, 0x00}, "continuation"},
		{"opcode", []byte{0x83, 0x00}, "opcode"},
	} {
		t.Run(c.name, func(t *testing.T) {
			client, server := net.Pipe()
			t.Cleanup(func() { client.Close(); server.Close() })
			go func() { server.Write(c.frame) }()
			ws := &wsConn{conn: client, br: bufio.NewReader(client)}
			_ = client.SetDeadline(time.Now().Add(5 * time.Second))
			_, err := ws.readMessage()
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("error %v, want %q", err, c.want)
			}
		})
	}
}

// TestWebSocketFragmentsAndPing: a message in two frames with a ping
// between them is put together, and the ping answered with a pong.
func TestWebSocketFragmentsAndPing(t *testing.T) {
	client, server := net.Pipe()
	t.Cleanup(func() { client.Close(); server.Close() })
	_ = client.SetDeadline(time.Now().Add(5 * time.Second))
	_ = server.SetDeadline(time.Now().Add(5 * time.Second))
	pong := make(chan []byte, 1)
	go func() {
		server.Write([]byte{0x01, 3, 'a', 'b', 'c'})
		server.Write([]byte{0x89, 2, 'h', 'i'})
		p, _ := cdpReadClientFrame(bufio.NewReader(server))
		pong <- p
		server.Write([]byte{0x80, 2, 'd', 'e'})
	}()
	ws := &wsConn{conn: client, br: bufio.NewReader(client)}
	msg, err := ws.readMessage()
	if err != nil || string(msg) != "abcde" {
		t.Fatalf("message %q, %v", msg, err)
	}
	if p := <-pong; string(p) != "hi" {
		t.Fatalf("pong %q", p)
	}
}

// TestWebSocketHandshakeBounded: a server that never answers the upgrade
// does not hold the client past the handshake timeout.
func TestWebSocketHandshakeBounded(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var conns []net.Conn
	t.Cleanup(func() {
		ln.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range conns {
			c.Close()
		}
	})
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c) // accept, then say nothing
			mu.Unlock()
		}
	}()
	start := time.Now()
	_, err = wsDial(t.Context(), ln.Addr().String(), "/devtools/page/x")
	if err == nil {
		t.Fatal("handshake with a silent server succeeded")
	}
	if took := time.Since(start); took > wsHandshakeTimeout+2*time.Second {
		t.Fatalf("handshake took %s", took)
	}
}
