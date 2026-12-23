package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// tlsTestCA is a throwaway certificate authority generated in the test.
type tlsTestCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

// tlsTestNewCA generates a fresh P-256 CA.
func tlsTestNewCA(t *testing.T) tlsTestCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "bbraft p4 test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return tlsTestCA{
		cert: cert,
		key:  key,
		pem:  pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
	}
}

// writePEM writes the CA certificate as PEM below t.TempDir and returns its
// path.
func (ca tlsTestCA) writePEM(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, ca.pem, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// tlsTestServerCert issues a server certificate for bbraft.test and
// 127.0.0.1 signed by ca.
func tlsTestServerCert(t *testing.T, ca tlsTestCA) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(2),
		Subject:               pkix.Name{CommonName: "bbraft.test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		DNSNames:              []string{"bbraft.test"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func tlsTestLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// tlsTestHub serves a nodelink hub on a TLS listener over 127.0.0.1.
func tlsTestHub(t *testing.T, cert tls.Certificate) (*nodelink.Hub, string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	tln := tls.NewListener(ln, &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS13,
	})
	hub := nodelink.NewHub(func(_ context.Context, h nodelink.Hello) error {
		if h.Token != "t" {
			return errors.New("bad token")
		}
		return nil
	}, tlsTestLogger())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		hub.Serve(ctx, tln)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return hub, addr
}

// tlsTestStartNode keeps a nodefake node dialing addr with cfg until the test
// ends.
func tlsTestStartNode(t *testing.T, addr string, cfg *tls.Config, id string) {
	t.Helper()
	srv := grpc.NewServer(nodelink.ServerOptions()...)
	nodefake.New(id, t.TempDir()).Register(srv)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		nodelink.Serve(ctx, nodelink.DialConfig{
			Addr: addr, NodeID: id, Token: "t", TLS: cfg, Log: tlsTestLogger(),
			MinBackoff: 20 * time.Millisecond, MaxBackoff: 100 * time.Millisecond,
		}, srv)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

// tlsTestNoLink polls for a bounded window and fails if the hub ever sees id.
func tlsTestNoLink(t *testing.T, hub *nodelink.Hub, id string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := hub.Get(id); ok {
			t.Fatalf("node %s got a link over a TLS connection it must not trust", id)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// tlsTestFlags parses the node's TLS flags for the given hub address and CA
// bundle, exactly as the binary would.
func tlsTestFlags(t *testing.T, addr, caPath, serverName string) *tls.Config {
	t.Helper()
	o, err := parseFlags([]string{
		"-server.addr=" + addr,
		"-server.tls",
		"-server.tls-ca-file=" + caPath,
		"-server.tls-server-name=" + serverName,
	}, io.Discard, testEnv(nil), okHostname)
	if err != nil {
		t.Fatal(err)
	}
	if o.tlsConfig == nil {
		t.Fatal("-server.tls parsed without a TLS config")
	}
	return o.tlsConfig
}

// TestTLSLink proves the node's TLS flags produce a working link: the hub
// serves a certificate for bbraft.test signed by the test CA, and the node
// verifies it against the CA bundle read from -server.tls-ca-file.
func TestTLSLink(t *testing.T) {
	ca := tlsTestNewCA(t)
	hub, addr := tlsTestHub(t, tlsTestServerCert(t, ca))
	cfg := tlsTestFlags(t, addr, ca.writePEM(t), "bbraft.test")

	tlsTestStartNode(t, addr, cfg, "node-tls")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	l, err := hub.Wait(ctx, "node-tls")
	if err != nil {
		t.Fatalf("TLS node never connected: %v", err)
	}
	if _, err := l.Client.Info(t.Context(), &nodev1.InfoRequest{}); err != nil {
		t.Fatalf("Info over the TLS link: %v", err)
	}
}

// TestTLSLinkRefusesUntrustedCA checks a CA that did not sign the server
// certificate never yields a link.
func TestTLSLinkRefusesUntrustedCA(t *testing.T) {
	serverCA := tlsTestNewCA(t)
	otherCA := tlsTestNewCA(t)
	hub, addr := tlsTestHub(t, tlsTestServerCert(t, serverCA))
	cfg := tlsTestFlags(t, addr, otherCA.writePEM(t), "bbraft.test")

	tlsTestStartNode(t, addr, cfg, "node-untrusted")
	tlsTestNoLink(t, hub, "node-untrusted")
}

// TestTLSLinkRefusesWrongServerName checks a certificate name mismatch never
// yields a link.
func TestTLSLinkRefusesWrongServerName(t *testing.T) {
	ca := tlsTestNewCA(t)
	hub, addr := tlsTestHub(t, tlsTestServerCert(t, ca))
	cfg := tlsTestFlags(t, addr, ca.writePEM(t), "wrong.test")

	tlsTestStartNode(t, addr, cfg, "node-wrong-name")
	tlsTestNoLink(t, hub, "node-wrong-name")
}

// TestRunPassesTLSConfigToDial checks the startup wiring hands the parsed TLS
// configuration to nodelink.Serve and logs its non-secret settings.
func TestRunPassesTLSConfigToDial(t *testing.T) {
	ca := tlsTestNewCA(t)
	caPath := ca.writePEM(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	d, s := devDeps(map[string]string{"BBRAFT_NODE_TOKEN": "tok"})
	var stderr bytes.Buffer
	done := make(chan error, 1)
	go func() {
		done <- runWithDeps(ctx, []string{
			// A public address is only accepted because TLS is on.
			"-server.addr=203.0.113.10:7701",
			"-server.tls",
			"-server.tls-ca-file=" + caPath,
			"-server.tls-server-name=bbraft.test",
		}, &stderr, d)
	}()
	<-s.serveCalled
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	got := s.serveCfg.TLS
	if got == nil {
		t.Fatal("dial config has no TLS")
	}
	if got.MinVersion != tls.VersionTLS13 {
		t.Errorf("MinVersion %x, want TLS 1.3", got.MinVersion)
	}
	if got.ServerName != "bbraft.test" {
		t.Errorf("ServerName %q, want bbraft.test", got.ServerName)
	}
	if got.RootCAs == nil {
		t.Error("RootCAs is nil, want the CA bundle pool")
	}
	if got.InsecureSkipVerify {
		t.Error("InsecureSkipVerify is set")
	}
	if len(got.Certificates) != 0 {
		t.Error("TLS config presents client certificates")
	}
	logs := stderr.String()
	if !strings.Contains(logs, "server_tls=true") || !strings.Contains(logs, "server_tls_server_name=bbraft.test") {
		t.Errorf("startup log does not record the TLS settings:\n%s", logs)
	}
}
