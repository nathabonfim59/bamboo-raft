package server

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/edge"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

const edgeTestHost = "my-app-3000.on.example.test"

// edgeTestRoutes has one public route to a running sandbox.
type edgeTestRoutes struct{}

func (edgeTestRoutes) EdgeRoute(context.Context, string, int) (db.EdgeRoute, error) {
	return db.EdgeRoute{SandboxID: "bx_a", NodeID: new("node-a"), State: db.StateReady, Public: true}, nil
}

func (edgeTestRoutes) EdgeDesktopRoute(context.Context, string) (db.EdgeRoute, error) {
	return db.EdgeRoute{}, db.ErrNotFound
}

func (edgeTestRoutes) EdgeBrowserRoute(context.Context, string) (db.EdgeRoute, error) {
	return db.EdgeRoute{}, db.ErrNotFound
}

func (edgeTestRoutes) EdgeOpenTicket(context.Context, string, []byte) (db.OpenTicket, error) {
	return db.OpenTicket{}, db.ErrNotFound
}

func (edgeTestRoutes) EdgeViewAccess(context.Context, string, uuid.UUID, db.ViewKind, uint) (bool, error) {
	return false, nil
}

// edgeTestDialer sends every sandbox connection to one local address.
type edgeTestDialer struct{ addr string }

func (d edgeTestDialer) DialPort(ctx context.Context, _, _ string, _ uint32, _ bool) (net.Conn, error) {
	var dialer net.Dialer
	return dialer.DialContext(ctx, "tcp", d.addr)
}

// edgeTestCertificate makes a self-signed certificate for the hosted names.
func edgeTestCertificate(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		DNSNames:     []string{"*.on.example.test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, pool
}

// edgeTestServe runs serveEdge on a loopback listener until the returned stop
// is called, which reports how it ended.
func edgeTestServe(t *testing.T, tlsMode string, options Options, upstream http.Handler) (addr string, stop func()) {
	t.Helper()
	service := httptest.NewServer(upstream)
	t.Cleanup(service.Close)
	var lc net.ListenConfig
	listener, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	options.Listeners.Edge = listener
	cfg := &config.Config{Edge: config.Edge{Domain: "on.example.test", URLPort: 443, TLSMode: tlsMode}}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- serveEdge(ctx, cfg, slog.New(slog.DiscardHandler), options, edge.Options{
			Routes: edgeTestRoutes{},
			Dialer: edgeTestDialer{service.Listener.Addr().String()},
		}, time.Second)
	}()
	stopped := false
	stop = func() {
		t.Helper()
		if stopped {
			return
		}
		stopped = true
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("serveEdge = %v, want nil", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("serveEdge did not return")
		}
	}
	t.Cleanup(stop)
	return listener.Addr().String(), stop
}

func edgeTestGet(t *testing.T, transport *http.Transport, url string) *http.Response {
	t.Helper()
	defer transport.CloseIdleConnections()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := (&http.Client{Transport: transport, Timeout: 10 * time.Second}).Do(request)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(response.Body)
	response.Body.Close()
	if err != nil || response.StatusCode != http.StatusOK || string(body) != "from the sandbox" {
		t.Fatalf("got %d %q, %v", response.StatusCode, body, err)
	}
	return response
}

var edgeTestService = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
	_, _ = io.WriteString(w, "from the sandbox")
})

func TestServeEdgeTLS(t *testing.T) {
	certificate, roots := edgeTestCertificate(t)
	asked := make(chan string, 8) // the server names of the handshakes
	addr, stop := edgeTestServe(t, "", Options{
		EdgeCertificate: func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
			select {
			case asked <- hello.ServerName:
			default:
			}
			return &certificate, nil
		},
	}, edgeTestService)
	dial := func(ctx context.Context, network, _ string) (net.Conn, error) {
		var dialer net.Dialer
		return dialer.DialContext(ctx, network, addr)
	}
	for _, tt := range []struct {
		name  string
		http2 bool
		major int
	}{
		{"HTTP/2", true, 2},
		{"HTTP/1.1", false, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			response := edgeTestGet(t, &http.Transport{
				DialContext:       dial,
				TLSClientConfig:   &tls.Config{RootCAs: roots},
				ForceAttemptHTTP2: tt.http2,
			}, "https://"+edgeTestHost+"/")
			if response.ProtoMajor != tt.major {
				t.Errorf("protocol = %s, want HTTP/%d", response.Proto, tt.major)
			}
		})
	}
	stop()
	select {
	case name := <-asked:
		if name != edgeTestHost {
			t.Errorf("certificate asked for %q, want %q", name, edgeTestHost)
		}
	default:
		t.Error("the certificate source was never asked")
	}
}

func TestServeEdgePlain(t *testing.T) {
	addr, _ := edgeTestServe(t, config.EdgeTLSOff, Options{}, edgeTestService)
	edgeTestGet(t, &http.Transport{
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			var dialer net.Dialer
			return dialer.DialContext(ctx, network, addr)
		},
	}, "http://"+edgeTestHost+"/")
}

// TestServeEdgeShutdownEndsTunnels checks that an open upgraded connection
// does not keep the role from stopping.
func TestServeEdgeShutdownEndsTunnels(t *testing.T) {
	addr, stop := edgeTestServe(t, config.EdgeTLSOff, Options{}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, rw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n")
		if rw.Flush() == nil {
			_, _ = io.Copy(io.Discard, rw)
		}
	}))
	var dialer net.Dialer
	conn, err := dialer.DialContext(t.Context(), "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(conn, "GET / HTTP/1.1\r\nHost: "+edgeTestHost+"\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(conn)
	response, err := http.ReadResponse(reader, nil)
	if err != nil || response.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("upgrade: %v, %v", response, err)
	}
	stop()
	if _, err := reader.ReadByte(); !errors.Is(err, io.EOF) {
		t.Errorf("the tunnel reads %v after shutdown, want EOF", err)
	}
}

// TestRunEdgeWithoutCertificate checks that an edge meant to serve TLS fails
// to start without a certificate source, and still closes its listener.
func TestRunEdgeWithoutCertificate(t *testing.T) {
	var lc net.ListenConfig
	listener, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	logs := &strings.Builder{}
	cfg := &config.Config{
		Roles: config.Roles{config.RoleEdge: true},
		Edge:  config.Edge{Domain: "on.example.test", URLPort: 443},
	}
	err = Run(t.Context(), cfg, Options{
		Logger:    slog.New(slog.NewTextHandler(logs, nil)),
		Listeners: Listeners{Edge: listener},
		StoreOpener: func(context.Context, config.Role) (*db.Store, error) {
			t.Error("the store was opened")
			return nil, errors.New("no store in this test")
		},
	})
	if err == nil || !strings.Contains(err.Error(), "edge failed") {
		t.Fatalf("Run = %v, want an edge failure", err)
	}
	if !strings.Contains(logs.String(), "no TLS certificate source") {
		t.Errorf("log does not say why:\n%s", logs)
	}
	if _, err := listener.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Errorf("Accept = %v, want a closed listener", err)
	}
}

func TestRunLogsSkippedEdge(t *testing.T) {
	logs := &strings.Builder{}
	err := Run(t.Context(), &config.Config{Roles: config.Roles{}, EdgeSkipped: true}, Options{
		Logger: slog.New(slog.NewTextHandler(logs, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(logs.String(), "edge role skipped"); n != 1 || !strings.Contains(logs.String(), "level=INFO") {
		t.Errorf("want one Info line, got:\n%s", logs)
	}
}
