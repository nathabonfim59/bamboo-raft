package main

import (
	"bytes"
	"crypto/sha1"
	"encoding/base64"
	"encoding/pem"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const (
	testToken  = "tok-0123456789abcdef"
	testCookie = "__Host-bbraft_token=cookie-0123456789abcdef"
	testOrigin = "https://sub-5173.on.example.test:8443"
)

// serverFrame encodes one unmasked server frame of under 64 KiB.
func serverFrame(fin bool, opcode byte, payload string) []byte {
	head := opcode
	if fin {
		head |= 0x80
	}
	if len(payload) < 126 {
		return append([]byte{head, byte(len(payload))}, payload...)
	}
	out := []byte{head, 126, byte(len(payload) >> 8), byte(len(payload))}
	return append(out, payload...)
}

// upgrade completes the server side of the handshake and returns the raw
// connection, answering subprotocol (not echoed when empty).
func upgrade(t *testing.T, w http.ResponseWriter, r *http.Request, subprotocol string) net.Conn {
	t.Helper()
	conn, _, err := w.(http.Hijacker).Hijack()
	if err != nil {
		t.Errorf("hijack: %v", err)
		return nil
	}
	sum := sha1.Sum([]byte(r.Header.Get("Sec-WebSocket-Key") + handshakeGUID))
	answer := "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
		"Sec-WebSocket-Accept: " + base64.StdEncoding.EncodeToString(sum[:]) + "\r\n"
	if subprotocol != "" {
		answer += "Sec-WebSocket-Protocol: " + subprotocol + "\r\n"
	}
	if _, err := io.WriteString(conn, answer+"\r\n"); err != nil {
		t.Errorf("write the 101: %v", err)
	}
	return conn
}

// probeSetup starts srv and writes the files a probe reads. It returns the
// command-line arguments for it.
func probeSetup(t *testing.T, srv *httptest.Server, extra ...string) (args []string, ready string) {
	t.Helper()
	dir := t.TempDir()
	ca := filepath.Join(dir, "ca.pem")
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	for name, content := range map[string]string{
		"ca.pem":  string(certPEM),
		"request": "/?token=" + testToken + "\n",
		"cookie":  testCookie + "\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	ready = filepath.Join(dir, "ready")
	args = []string{
		"-connect", srv.Listener.Addr().String(), "-host", "example.com:8443", "-ca", ca,
		"-request-file", filepath.Join(dir, "request"), "-cookie-file", filepath.Join(dir, "cookie"),
		"-origin", testOrigin, "-subprotocol", "vite-hmr", "-ready-file", ready,
	}
	return append(args, extra...), ready
}

// wantNoSecrets fails when output carries the token or the cookie.
func wantNoSecrets(t *testing.T, outputs ...string) {
	t.Helper()
	for _, out := range outputs {
		for _, secret := range []string{testToken, "cookie-0123456789abcdef"} {
			if strings.Contains(out, secret) {
				t.Errorf("the output carries a secret: %q", out)
			}
		}
	}
}

func TestProbeWaitsForUpdate(t *testing.T) {
	var gotHost, gotOrigin, gotCookie, gotQuery, gotProto string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHost, gotOrigin, gotCookie = r.Host, r.Header.Get("Origin"), r.Header.Get("Cookie")
		gotQuery, gotProto = r.URL.RawQuery, r.Header.Get("Sec-WebSocket-Protocol")
		conn := upgrade(t, w, r, "vite-hmr")
		if conn == nil {
			return
		}
		defer conn.Close()
		// A ping between the messages, and an update split in two frames.
		for _, b := range [][]byte{
			serverFrame(true, opText, `{"type":"connected"}`),
			serverFrame(true, opPing, "p"),
			serverFrame(false, opText, `{"type":"up`),
			serverFrame(true, opContinuation, `date","updates":[]}`),
		} {
			if _, err := conn.Write(b); err != nil {
				return
			}
		}
		_, _ = io.Copy(io.Discard, conn) // until the probe closes
	}))
	defer srv.Close()
	args, ready := probeSetup(t, srv, "-types", "update,full-reload", "-timeout", "5s")
	var stdout, stderr bytes.Buffer
	if rc := run(args, &stdout, &stderr); rc != exitOK {
		t.Fatalf("exit %d, want 0; stderr %q", rc, stderr.String())
	}
	if want := "101 vite-hmr\nsaw connected\nsaw update\n"; stdout.String() != want {
		t.Errorf("stdout %q, want %q", stdout.String(), want)
	}
	if gotHost != "example.com:8443" || gotOrigin != testOrigin || gotCookie != testCookie ||
		gotQuery != "token="+testToken || gotProto != "vite-hmr" {
		t.Errorf("the server saw host %q origin %q cookie %q query %q protocol %q", gotHost, gotOrigin, gotCookie, gotQuery, gotProto)
	}
	if _, err := os.Stat(ready); err != nil {
		t.Errorf("no ready file: %v", err)
	}
	wantNoSecrets(t, stdout.String(), stderr.String())
}

func TestProbeUpgradeOnly(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if conn := upgrade(t, w, r, "vite-hmr"); conn != nil {
			conn.Close()
		}
	}))
	defer srv.Close()
	args, _ := probeSetup(t, srv)
	var stdout, stderr bytes.Buffer
	if rc := run(args, &stdout, &stderr); rc != exitOK {
		t.Fatalf("exit %d, want 0; stderr %q", rc, stderr.String())
	}
	if stdout.String() != "101 vite-hmr\n" {
		t.Errorf("stdout %q", stdout.String())
	}
}

func TestProbeTimesOut(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn := upgrade(t, w, r, "vite-hmr")
		if conn == nil {
			return
		}
		defer conn.Close()
		_, _ = conn.Write(serverFrame(true, opText, `{"type":"connected"}`))
		_, _ = io.Copy(io.Discard, conn)
	}))
	defer srv.Close()
	args, _ := probeSetup(t, srv, "-types", "update", "-timeout", "300ms")
	var stdout, stderr bytes.Buffer
	start := time.Now()
	if rc := run(args, &stdout, &stderr); rc != exitTimeout {
		t.Fatalf("exit %d, want %d; stderr %q", rc, exitTimeout, stderr.String())
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("took %v for a 300ms timeout", took)
	}
	if !strings.Contains(stdout.String(), "saw connected") || strings.Contains(stdout.String(), "saw update") {
		t.Errorf("stdout %q", stdout.String())
	}
}

func TestProbeFailures(t *testing.T) {
	tests := []struct {
		name    string
		handler http.HandlerFunc
		want    string
	}{
		{"refused", func(w http.ResponseWriter, r *http.Request) {
			// A page that quotes the request must not reach the output.
			http.Error(w, "forbidden: "+r.URL.RawQuery+" "+r.Header.Get("Cookie"), http.StatusForbidden)
		}, "HTTP 403"},
		{"another subprotocol", func(w http.ResponseWriter, r *http.Request) {
			if conn := upgrade(t, w, r, "other"); conn != nil {
				conn.Close()
			}
		}, `chose subprotocol "other"`},
		{"no subprotocol", func(w http.ResponseWriter, r *http.Request) {
			if conn := upgrade(t, w, r, ""); conn != nil {
				conn.Close()
			}
		}, `chose subprotocol ""`},
		{"closed", func(w http.ResponseWriter, r *http.Request) {
			conn := upgrade(t, w, r, "vite-hmr")
			if conn == nil {
				return
			}
			defer conn.Close()
			_, _ = conn.Write(serverFrame(true, opClose, ""))
			_, _ = io.Copy(io.Discard, conn)
		}, "closed the connection"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewTLSServer(tt.handler)
			defer srv.Close()
			args, _ := probeSetup(t, srv, "-types", "update", "-timeout", "2s")
			var stdout, stderr bytes.Buffer
			if rc := run(args, &stdout, &stderr); rc != exitFailed {
				t.Fatalf("exit %d, want %d; stderr %q", rc, exitFailed, stderr.String())
			}
			if !strings.Contains(stderr.String(), tt.want) {
				t.Errorf("stderr %q, want it to contain %q", stderr.String(), tt.want)
			}
			wantNoSecrets(t, stdout.String(), stderr.String())
		})
	}
}

func TestProbeBanner(t *testing.T) {
	const version = "RFB 003.008\n"
	tests := []struct {
		name   string
		frames [][]byte
		refuse int // status instead of the upgrade, when set
		want   int
		stderr string
	}{
		{name: "one frame", frames: [][]byte{serverFrame(true, opBinary, version)}, want: exitOK},
		{name: "split, with a ping and more bytes", frames: [][]byte{
			serverFrame(false, opBinary, "RFB 0"), serverFrame(true, opPing, "p"),
			serverFrame(true, opContinuation, "03.0"), serverFrame(true, opBinary, "08\nmore"),
		}, want: exitOK},
		{name: "another version", frames: [][]byte{serverFrame(true, opBinary, "RFB 003.003\n")}, want: exitFailed, stderr: "first bytes are"},
		{name: "text frame", frames: [][]byte{serverFrame(true, opText, version)}, want: exitFailed, stderr: "opcode 1"},
		{name: "closed", frames: [][]byte{serverFrame(true, opClose, "")}, want: exitFailed, stderr: "closed the connection"},
		{name: "too short", frames: [][]byte{serverFrame(true, opBinary, "RFB ")}, want: exitTimeout, stderr: "in time"},
		{name: "refused", refuse: http.StatusUnauthorized, want: exitFailed, stderr: "HTTP 401"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tt.refuse != 0 {
					http.Error(w, "no", tt.refuse)
					return
				}
				conn := upgrade(t, w, r, "")
				if conn == nil {
					return
				}
				defer conn.Close()
				for _, b := range tt.frames {
					if _, err := conn.Write(b); err != nil {
						return
					}
				}
				_, _ = io.Copy(io.Discard, conn)
			}))
			defer srv.Close()
			// No subprotocol: the later flag wins over probeSetup's.
			args, _ := probeSetup(t, srv, "-subprotocol", "", "-banner", version, "-timeout", "500ms")
			var stdout, stderr bytes.Buffer
			if rc := run(args, &stdout, &stderr); rc != tt.want {
				t.Fatalf("exit %d, want %d; stderr %q", rc, tt.want, stderr.String())
			}
			if !strings.Contains(stderr.String(), tt.stderr) {
				t.Errorf("stderr %q, want it to contain %q", stderr.String(), tt.stderr)
			}
			if got := strings.Contains(stdout.String(), `banner "RFB 003.008\n"`); got != (tt.want == exitOK) {
				t.Errorf("stdout %q", stdout.String())
			}
			wantNoSecrets(t, stdout.String(), stderr.String())
		})
	}
}

func TestProbeBannerExcludesTypes(t *testing.T) {
	var stdout, stderr bytes.Buffer
	args := []string{"-connect", "127.0.0.1:1", "-host", "h", "-ca", "f", "-banner", "x", "-types", "y"}
	if rc := run(args, &stdout, &stderr); rc != exitFailed || !strings.Contains(stderr.String(), "exclude each other") {
		t.Errorf("exit %d, stderr %q", rc, stderr.String())
	}
}

func TestProbeRefusesUntrustedServer(t *testing.T) {
	srv := httptest.NewTLSServer(http.NotFoundHandler())
	defer srv.Close()
	args, _ := probeSetup(t, srv)
	// Another CA than the server's.
	other := httptest.NewTLSServer(http.NotFoundHandler())
	defer other.Close()
	for i, a := range args {
		if a == "-ca" {
			otherCA := filepath.Join(t.TempDir(), "other.pem")
			pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: other.Certificate().Raw})
			if err := os.WriteFile(otherCA, pemBytes, 0o600); err != nil {
				t.Fatal(err)
			}
			args[i+1] = otherCA
		}
	}
	var stdout, stderr bytes.Buffer
	if rc := run(args, &stdout, &stderr); rc != exitFailed {
		t.Fatalf("exit %d, want %d", rc, exitFailed)
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout %q", stdout.String())
	}
}

func TestReadSecretFile(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	tests := []struct {
		name, path, def, want string
		wantErr               bool
	}{
		{"no file", "", "/", "/", false},
		{"first line, trimmed", write("a", "  /x?y=1  \nsecond\n"), "/", "/x?y=1", false},
		{"empty file", write("b", "\n"), "/", "/", false},
		{"missing", filepath.Join(dir, "none"), "/", "", true},
		{"control character", write("c", "a\x00b\n"), "/", "", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := readSecretFile(tt.path, tt.def)
			if (err != nil) != tt.wantErr || got != tt.want {
				t.Errorf("readSecretFile = %q, %v; want %q, error %v", got, err, tt.want, tt.wantErr)
			}
		})
	}
}

func TestRunNeedsArguments(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if rc := run(nil, &stdout, &stderr); rc != exitFailed {
		t.Errorf("exit %d, want %d", rc, exitFailed)
	}
}
