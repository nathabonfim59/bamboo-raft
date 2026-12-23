package aiforward

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net"
	"testing"
	"time"
)

// aiforwardPKI is a throwaway CA and a server certificate for 127.0.0.1 and
// "proxy.test".
type aiforwardPKI struct {
	pool *x509.CertPool
	cert tls.Certificate
}

func aiforwardNewPKI(t *testing.T) aiforwardPKI {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "aiforward test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "proxy.test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{"proxy.test"},
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(caCert)
	return aiforwardPKI{pool: pool, cert: tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}}
}

// aiforwardUpstream is a TLS server; every accepted connection goes to h.
func aiforwardUpstream(t *testing.T, pki aiforwardPKI, h func(net.Conn)) string {
	t.Helper()
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{pki.cert}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				h(c)
			}()
		}
	}()
	return ln.Addr().String()
}

func aiforwardEcho(c net.Conn) { io.Copy(c, c) }

// aiforwardStart runs a relay in front of upstream and returns its address.
func aiforwardStart(t *testing.T, cfg Config, upstream string, pki aiforwardPKI) (*Relay, string) {
	t.Helper()
	cfg.Listen = "127.0.0.1:0"
	cfg.Upstream = upstream
	if cfg.TLS == nil {
		cfg.TLS = &tls.Config{RootCAs: pki.pool}
	}
	if cfg.ServerName == "" && cfg.TLS.ServerName == "" {
		cfg.ServerName = "proxy.test"
	}
	r, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := r.Listen(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	ctx, cancel := context.WithCancel(t.Context())
	go func() { done <- r.Serve(ctx, ln) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Serve: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("Serve did not return after cancel")
		}
	})
	return r, ln.Addr().String()
}

func aiforwardDial(t *testing.T, addr string) net.Conn {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func aiforwardReadN(t *testing.T, c net.Conn, n int, within time.Duration) []byte {
	t.Helper()
	buf := make([]byte, n)
	c.SetReadDeadline(time.Now().Add(within))
	if _, err := io.ReadFull(c, buf); err != nil {
		t.Fatalf("read %d bytes: %v", n, err)
	}
	c.SetReadDeadline(time.Time{})
	return buf
}

// aiforwardClosed reports whether c is closed by the peer within d.
func aiforwardClosed(c net.Conn, d time.Duration) bool {
	c.SetReadDeadline(time.Now().Add(d))
	_, err := c.Read(make([]byte, 1))
	if ne, ok := errors.AsType[net.Error](err); ok && ne.Timeout() {
		return false
	}
	return err != nil
}

func TestRelayBytesBothWays(t *testing.T) {
	t.Parallel()
	pki := aiforwardNewPKI(t)
	up := aiforwardUpstream(t, pki, aiforwardEcho)
	_, addr := aiforwardStart(t, Config{}, up, pki)

	c := aiforwardDial(t, addr)
	for _, msg := range []string{"hello", "a longer second message", "x"} {
		if _, err := c.Write([]byte(msg)); err != nil {
			t.Fatal(err)
		}
		if got := string(aiforwardReadN(t, c, len(msg), 2*time.Second)); got != msg {
			t.Fatalf("echo = %q, want %q", got, msg)
		}
	}
	// A large body crosses intact.
	body := make([]byte, 1<<20)
	if _, err := rand.Read(body); err != nil {
		t.Fatal(err)
	}
	go c.Write(body)
	got := aiforwardReadN(t, c, len(body), 10*time.Second)
	for i := range body {
		if got[i] != body[i] {
			t.Fatalf("byte %d differs", i)
		}
	}
}

// A byte written upstream reaches the guest before the next byte is written:
// the relay never waits to fill a buffer.
func TestRelayStreamsWithoutBuffering(t *testing.T) {
	t.Parallel()
	pki := aiforwardNewPKI(t)
	step := make(chan struct{})
	up := aiforwardUpstream(t, pki, func(c net.Conn) {
		for i := range 5 {
			if _, err := c.Write([]byte{byte('a' + i)}); err != nil {
				return
			}
			<-step
		}
		io.Copy(io.Discard, c)
	})
	_, addr := aiforwardStart(t, Config{}, up, pki)
	c := aiforwardDial(t, addr)
	for i := range 5 {
		got := aiforwardReadN(t, c, 1, 2*time.Second)
		if got[0] != byte('a'+i) {
			t.Fatalf("byte %d = %q", i, got)
		}
		step <- struct{}{}
	}
}

// The guest's request bytes also flow before the guest writes more.
func TestRelayStreamsGuestToUpstream(t *testing.T) {
	t.Parallel()
	pki := aiforwardNewPKI(t)
	got := make(chan byte, 4)
	up := aiforwardUpstream(t, pki, func(c net.Conn) {
		b := make([]byte, 1)
		for {
			if _, err := io.ReadFull(c, b); err != nil {
				return
			}
			got <- b[0]
		}
	})
	_, addr := aiforwardStart(t, Config{}, up, pki)
	c := aiforwardDial(t, addr)
	for _, b := range []byte("xyz") {
		c.Write([]byte{b})
		select {
		case g := <-got:
			if g != b {
				t.Fatalf("got %q want %q", g, b)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("byte %q did not reach the upstream before the next write", b)
		}
	}
}

func TestRelayCapPerNode(t *testing.T) {
	t.Parallel()
	pki := aiforwardNewPKI(t)
	up := aiforwardUpstream(t, pki, aiforwardEcho)
	r, addr := aiforwardStart(t, Config{MaxConns: 2, MaxPerSource: 2}, up, pki)

	a, b := aiforwardDial(t, addr), aiforwardDial(t, addr)
	for _, c := range []net.Conn{a, b} {
		c.Write([]byte("k"))
		aiforwardReadN(t, c, 1, 2*time.Second)
	}
	over := aiforwardDial(t, addr)
	if !aiforwardClosed(over, 2*time.Second) {
		t.Fatal("a connection over the node cap was not closed")
	}
	if r.Stats().Refused != 1 {
		t.Fatalf("Refused = %d, want 1", r.Stats().Refused)
	}
	// Room again after one closes.
	a.Close()
	waitFor(t, func() bool { return r.Stats().Active == 1 })
	c := aiforwardDial(t, addr)
	c.Write([]byte("k"))
	aiforwardReadN(t, c, 1, 2*time.Second)
}

func TestRelayCapPerSource(t *testing.T) {
	t.Parallel()
	pki := aiforwardNewPKI(t)
	up := aiforwardUpstream(t, pki, aiforwardEcho)
	r, addr := aiforwardStart(t, Config{MaxConns: 10, MaxPerSource: 1}, up, pki)

	first := aiforwardDial(t, addr)
	first.Write([]byte("k"))
	aiforwardReadN(t, first, 1, 2*time.Second)

	// The same source address is refused.
	second := aiforwardDial(t, addr)
	if !aiforwardClosed(second, 2*time.Second) {
		t.Fatal("a second connection from one source was not closed")
	}
	// Another source address is not.
	d := net.Dialer{LocalAddr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 2)}, Timeout: 2 * time.Second}
	other, err := d.Dial("tcp", addr)
	if err != nil {
		t.Skipf("cannot bind 127.0.0.2: %v", err)
	}
	defer other.Close()
	other.Write([]byte("k"))
	aiforwardReadN(t, other, 1, 2*time.Second)
	if r.Stats().Active != 2 {
		t.Fatalf("Active = %d, want 2", r.Stats().Active)
	}
}

func TestRelayIdleTimeout(t *testing.T) {
	t.Parallel()
	pki := aiforwardNewPKI(t)
	up := aiforwardUpstream(t, pki, aiforwardEcho)
	_, addr := aiforwardStart(t, Config{IdleTimeout: 300 * time.Millisecond}, up, pki)
	c := aiforwardDial(t, addr)
	c.Write([]byte("k"))
	aiforwardReadN(t, c, 1, 2*time.Second)
	if !aiforwardClosed(c, 3*time.Second) {
		t.Fatal("an idle connection was not closed")
	}
}

// Idle means no byte either way: a long response still being sent is not cut,
// even though the guest wrote nothing for longer than the idle timeout.
func TestRelayIdleCountsBothDirections(t *testing.T) {
	t.Parallel()
	pki := aiforwardNewPKI(t)
	up := aiforwardUpstream(t, pki, func(c net.Conn) {
		for range 12 {
			if _, err := c.Write([]byte("t")); err != nil {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
	})
	_, addr := aiforwardStart(t, Config{IdleTimeout: 400 * time.Millisecond}, up, pki)
	c := aiforwardDial(t, addr)
	// 1.2 s of tokens, three idle timeouts, one byte every 100 ms.
	aiforwardReadN(t, c, 12, 5*time.Second)
}

func TestRelayDialTimeout(t *testing.T) {
	t.Parallel()
	pki := aiforwardNewPKI(t)
	// An upstream that accepts TCP and never answers the TLS handshake.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				io.Copy(io.Discard, c) // never answers the handshake
			}()
		}
	}()
	r, addr := aiforwardStart(t, Config{DialTimeout: 200 * time.Millisecond}, ln.Addr().String(), pki)
	c := aiforwardDial(t, addr)
	start := time.Now()
	if !aiforwardClosed(c, 3*time.Second) {
		t.Fatal("the guest connection was not closed after the dial timeout")
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("closed after %v, want about 200ms", d)
	}
	waitFor(t, func() bool { return r.Stats().DialFailed == 1 })
}

func TestRelayUpstreamUnreachable(t *testing.T) {
	t.Parallel()
	pki := aiforwardNewPKI(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	dead := ln.Addr().String()
	ln.Close()
	_, addr := aiforwardStart(t, Config{}, dead, pki)
	if !aiforwardClosed(aiforwardDial(t, addr), 3*time.Second) {
		t.Fatal("the guest connection stayed open with the upstream down")
	}
}

func TestRelayCloseEitherSide(t *testing.T) {
	t.Parallel()
	pki := aiforwardNewPKI(t)

	t.Run("guest closes", func(t *testing.T) {
		t.Parallel()
		upClosed := make(chan struct{})
		up := aiforwardUpstream(t, pki, func(c net.Conn) {
			io.Copy(io.Discard, c)
			close(upClosed)
		})
		r, addr := aiforwardStart(t, Config{}, up, pki)
		c := aiforwardDial(t, addr)
		c.Write([]byte("k"))
		waitFor(t, func() bool { return r.Stats().Accepted == 1 })
		c.Close()
		select {
		case <-upClosed:
		case <-time.After(3 * time.Second):
			t.Fatal("the upstream leg stayed open after the guest closed")
		}
		waitFor(t, func() bool { return r.Stats().Active == 0 })
	})
	t.Run("upstream closes", func(t *testing.T) {
		t.Parallel()
		up := aiforwardUpstream(t, pki, func(c net.Conn) {
			c.Write([]byte("bye"))
		})
		r, addr := aiforwardStart(t, Config{}, up, pki)
		c := aiforwardDial(t, addr)
		aiforwardReadN(t, c, 3, 2*time.Second)
		if !aiforwardClosed(c, 3*time.Second) {
			t.Fatal("the guest leg stayed open after the upstream closed")
		}
		waitFor(t, func() bool { return r.Stats().Active == 0 })
	})
}

// The upstream certificate is verified: a server signed by another CA, and a
// certificate for another name, are refused and the guest sees a close.
func TestRelayVerifiesUpstreamCertificate(t *testing.T) {
	t.Parallel()
	pki := aiforwardNewPKI(t)
	other := aiforwardNewPKI(t)
	t.Run("wrong CA", func(t *testing.T) {
		t.Parallel()
		// This subtest owns its upstream and channel: the subtests run in
		// parallel, and another one's legitimate request must not look like
		// a leak here. The accepted connection handshakes lazily, on its
		// first Read, so running the handler proves nothing; the channel
		// gets only a request byte actually read, which needs a completed
		// handshake.
		reached := make(chan struct{}, 4)
		up := aiforwardUpstream(t, other, func(c net.Conn) {
			b := make([]byte, 1)
			if _, err := io.ReadFull(c, b); err != nil {
				return
			}
			reached <- struct{}{}
		})
		r, addr := aiforwardStart(t, Config{}, up, pki) // trusts pki, server uses other
		c := aiforwardDial(t, addr)
		c.Write([]byte("secret"))
		if !aiforwardClosed(c, 3*time.Second) {
			t.Fatal("the relay talked to an upstream signed by an unknown CA")
		}
		waitFor(t, func() bool { return r.Stats().DialFailed == 1 })
		select {
		case <-reached:
			t.Fatal("a request byte reached the upstream: the handshake was accepted")
		default:
		}
	})
	t.Run("wrong name", func(t *testing.T) {
		t.Parallel()
		okUp := aiforwardUpstream(t, pki, aiforwardEcho)
		r, addr := aiforwardStart(t, Config{ServerName: "other.test"}, okUp, pki)
		c := aiforwardDial(t, addr)
		c.Write([]byte("secret"))
		if !aiforwardClosed(c, 3*time.Second) {
			t.Fatal("the relay talked to an upstream whose certificate names another host")
		}
		waitFor(t, func() bool { return r.Stats().DialFailed == 1 })
	})
	t.Run("the other CA works when trusted", func(t *testing.T) {
		t.Parallel()
		up := aiforwardUpstream(t, other, aiforwardEcho)
		_, addr := aiforwardStart(t, Config{TLS: &tls.Config{RootCAs: other.pool}}, up, other)
		c := aiforwardDial(t, addr)
		c.Write([]byte("k"))
		aiforwardReadN(t, c, 1, 2*time.Second)
	})
}

func TestNewRefusesUnsafeConfig(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		cfg  Config
	}{
		{"skip verify", Config{Listen: "127.0.0.1:1", Upstream: "proxy.test:443", TLS: &tls.Config{InsecureSkipVerify: true}}},
		{"custom verify", Config{Listen: "127.0.0.1:1", Upstream: "proxy.test:443", TLS: &tls.Config{VerifyConnection: func(tls.ConnectionState) error { return nil }}}},
		{"no port", Config{Listen: "127.0.0.1:1", Upstream: "proxy.test"}},
		{"no listen", Config{Upstream: "proxy.test:443"}},
		{"negative", Config{Listen: "127.0.0.1:1", Upstream: "proxy.test:443", MaxConns: -1}},
		{"source above node", Config{Listen: "127.0.0.1:1", Upstream: "proxy.test:443", MaxConns: 2, MaxPerSource: 3}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if _, err := New(tt.cfg); err == nil {
				t.Fatal("New accepted the configuration")
			}
		})
	}
}

func TestNewDefaultsAndTLSFloor(t *testing.T) {
	t.Parallel()
	r, err := New(Config{Listen: "127.0.0.1:1", Upstream: "proxy.test:443"})
	if err != nil {
		t.Fatal(err)
	}
	if r.cfg.MaxConns != DefaultMaxConns || r.cfg.MaxPerSource != DefaultMaxPerSource ||
		r.cfg.IdleTimeout != DefaultIdleTimeout || r.cfg.DialTimeout != DefaultDialTimeout {
		t.Fatalf("defaults not applied: %+v", r.cfg)
	}
	if r.tlsConf.MinVersion < tls.VersionTLS12 {
		t.Fatalf("MinVersion = %x, want TLS 1.2 or newer", r.tlsConf.MinVersion)
	}
	if r.tlsConf.ServerName != "proxy.test" {
		t.Fatalf("ServerName = %q, want the host part of the upstream", r.tlsConf.ServerName)
	}
	r, err = New(Config{Listen: "127.0.0.1:1", Upstream: "192.0.2.10:443", ServerName: "proxy.test"})
	if err != nil {
		t.Fatal(err)
	}
	if r.tlsConf.ServerName != "proxy.test" {
		t.Fatalf("ServerName = %q, want the configured name", r.tlsConf.ServerName)
	}
}

// Listen sets IP_FREEBIND: an address that is not on the host yet can be
// listened on, as the bridge gateway is before the first guest.
func TestListenBeforeAddressExists(t *testing.T) {
	t.Parallel()
	r, err := New(Config{Listen: "192.0.2.77:0", Upstream: "proxy.test:443"})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := r.Listen(t.Context())
	if err != nil {
		t.Fatalf("Listen on an address the host does not hold yet: %v", err)
	}
	ln.Close()
}

func TestServeStopsOnCancelAndClosesConnections(t *testing.T) {
	t.Parallel()
	pki := aiforwardNewPKI(t)
	up := aiforwardUpstream(t, pki, aiforwardEcho)
	r, err := New(Config{Listen: "127.0.0.1:0", Upstream: up, ServerName: "proxy.test", TLS: &tls.Config{RootCAs: pki.pool}})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := r.Listen(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- r.Serve(ctx, ln) }()
	c := aiforwardDial(t, ln.Addr().String())
	c.Write([]byte("k"))
	aiforwardReadN(t, c, 1, 2*time.Second)
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Serve = %v, want nil", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Serve did not return")
	}
	if !aiforwardClosed(c, 2*time.Second) {
		t.Fatal("a relayed connection survived Serve")
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in 3s")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
