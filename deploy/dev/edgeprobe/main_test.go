package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	testToken  = "tok-0123456789abcdef"
	testCookie = "__Host-bbraft_token=cookie-0123456789abcdef"
)

// probeArgs writes the files a probe of srv reads and returns its arguments.
func probeArgs(t *testing.T, mode string, srv *httptest.Server, path string, extra ...string) []string {
	t.Helper()
	dir := t.TempDir()
	for name, content := range map[string][]byte{
		"ca.pem":  pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}),
		"request": []byte(path + "\n"),
		"cookie":  []byte(testCookie + "\n"),
	} {
		if err := os.WriteFile(filepath.Join(dir, name), content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return append([]string{
		mode, "-connect", srv.Listener.Addr().String(), "-host", "example.com:8443", "-ca", filepath.Join(dir, "ca.pem"),
		"-request-file", filepath.Join(dir, "request"), "-cookie-file", filepath.Join(dir, "cookie"),
	}, extra...)
}

// wantNoSecrets fails when output carries the token or the cookie.
func wantNoSecrets(t *testing.T, output string) {
	t.Helper()
	for _, secret := range []string{testToken, "cookie-0123456789abcdef"} {
		if strings.Contains(output, secret) {
			t.Errorf("the output carries a secret: %q", output)
		}
	}
}

// barrier answers nobody before size requests are waiting at the same time;
// after limit it gives up with 503.
func barrier(size int, limit time.Duration) http.HandlerFunc {
	var (
		mu      sync.Mutex
		waiting int
		full    = make(chan struct{})
	)
	return func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		if waiting++; waiting == size {
			close(full)
		}
		mu.Unlock()
		select {
		case <-full:
			fmt.Fprintf(w, "i=%s peers=%d\n", r.URL.Query().Get("i"), size)
		case <-time.After(limit):
			http.Error(w, "alone "+r.URL.RawQuery, http.StatusServiceUnavailable)
		}
	}
}

func TestConns(t *testing.T) {
	const n = 50
	tests := []struct {
		name    string
		handler http.HandlerFunc
		want    int
		stderr  string
	}{
		{"all at the same time", barrier(n, 20*time.Second), exitOK, ""},
		{"one too few for the server", barrier(n+1, 300*time.Millisecond), exitFailed, "50 of 50 connections failed; connection 0: HTTP 503"},
		{"another one's answer", func(w http.ResponseWriter, r *http.Request) {
			i := r.URL.Query().Get("i")
			if i == "7" {
				i = "8"
			}
			fmt.Fprintf(w, "i=%s peers=%d\n", i, n)
		}, exitFailed, "1 of 50 connections failed; connection 7: the body is"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var mu sync.Mutex
			peers := map[string]bool{}
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("_token") != testToken || r.Header.Get("Cookie") != testCookie || r.Host != "example.com:8443" {
					t.Errorf("the request lost its token, cookie or host %q", r.Host)
				}
				mu.Lock()
				peers[r.RemoteAddr] = true
				mu.Unlock()
				tt.handler(w, r)
			}))
			defer srv.Close()
			var stdout, stderr bytes.Buffer
			args := probeArgs(t, "conns", srv, "/wait?_token="+testToken, "-n", "50", "-timeout", "30s")
			if rc := run(t.Context(), args, &stdout, &stderr); rc != tt.want {
				t.Fatalf("exit %d, want %d; stderr %q", rc, tt.want, stderr.String())
			}
			if !strings.Contains(stderr.String(), tt.stderr) {
				t.Errorf("stderr %q, want it to contain %q", stderr.String(), tt.stderr)
			}
			if got := strings.Contains(stdout.String(), "served=50\n"); got != (tt.want == exitOK) {
				t.Errorf("stdout %q", stdout.String())
			}
			mu.Lock()
			defer mu.Unlock()
			if len(peers) != n {
				t.Errorf("the server saw %d connections, want %d", len(peers), n)
			}
			wantNoSecrets(t, stdout.String()+stderr.String())
		})
	}
}

func TestFetch(t *testing.T) {
	data := bytes.Repeat([]byte("0123456789abcdef"), 1<<16) // 1 MiB
	sum := sha256.Sum256(data)
	tests := []struct {
		name    string
		handler http.HandlerFunc
		want    int
		output  string
	}{
		{"whole", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(data) }, exitOK,
			"bytes=1048576 sha256=" + hex.EncodeToString(sum[:]) + " mb_per_s="},
		{"cut short", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", "1048576")
			_, _ = w.Write(data[:1000])
		}, exitFailed, "ended after 1000 bytes"},
		{"refused", func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, r.URL.RawQuery, http.StatusBadGateway)
		}, exitFailed, "HTTP 502"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewTLSServer(tt.handler)
			defer srv.Close()
			var out bytes.Buffer
			if rc := run(t.Context(), probeArgs(t, "fetch", srv, "/big?_token="+testToken), &out, &out); rc != tt.want {
				t.Fatalf("exit %d, want %d; output %q", rc, tt.want, out.String())
			}
			if !strings.Contains(out.String(), tt.output) {
				t.Errorf("output %q, want it to contain %q", out.String(), tt.output)
			}
			wantNoSecrets(t, out.String())
		})
	}
}

func TestUDP(t *testing.T) {
	tests := []struct {
		name  string
		reply func(b []byte) []byte // nil for no answer
		want  int
	}{
		{"echoed", func(b []byte) []byte { return append([]byte("echo:"), b...) }, exitOK},
		{"no prefix", func(b []byte) []byte { return b }, exitFailed},
		{"another payload", func([]byte) []byte { return []byte("echo:other") }, exitFailed},
		{"silent", func([]byte) []byte { return nil }, exitNoAnswer},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn, err := net.ListenPacket("udp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			var wg sync.WaitGroup
			wg.Go(func() {
				buf := make([]byte, 2048)
				for {
					n, from, err := conn.ReadFrom(buf)
					if err != nil {
						return
					}
					if out := tt.reply(bytes.Clone(buf[:n])); out != nil {
						_, _ = conn.WriteTo(out, from)
					}
				}
			})
			defer wg.Wait()
			defer conn.Close()
			args := []string{"udp", "-connect", conn.LocalAddr().String(), "-prefix", "echo:", "-timeout", "400ms"}
			if rc := run(t.Context(), args, io.Discard, io.Discard); rc != tt.want {
				t.Errorf("exit %d, want %d", rc, tt.want)
			}
		})
	}
	t.Run("nobody listens", func(t *testing.T) {
		conn, err := net.ListenPacket("udp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := conn.LocalAddr().String()
		conn.Close()
		if rc := run(t.Context(), []string{"udp", "-connect", addr, "-timeout", "400ms"}, io.Discard, io.Discard); rc != exitNoAnswer {
			t.Errorf("exit %d, want %d", rc, exitNoAnswer)
		}
	})
}

func TestRunRefusesBadArguments(t *testing.T) {
	for _, args := range [][]string{
		nil,
		{"other"},
		{"udp"},
		{"fetch", "-connect", "127.0.0.1:1"},
		{"conns", "-connect", "127.0.0.1:1", "-host", "h", "-ca", "f", "-n", "0"},
		{"conns", "-connect", "127.0.0.1:1", "-host", "h", "-ca", filepath.Join(t.TempDir(), "none")},
	} {
		if rc := run(t.Context(), args, io.Discard, io.Discard); rc != exitFailed {
			t.Errorf("run(%q) = %d, want %d", args, rc, exitFailed)
		}
	}
}
