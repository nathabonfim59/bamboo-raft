package server

import (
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

// tlsHubCA is a throwaway certificate authority for one test. The key never
// leaves the test process and the signed certificates are written only under
// t.TempDir().
type tlsHubCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pool *x509.CertPool
}

// tlsHubNewCA generates an ECDSA P-256 CA whose certificate is valid briefly.
func tlsHubNewCA(t *testing.T) *tlsHubCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "bbraft node link test CA"},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &tlsHubCA{cert: cert, key: key, pool: pool}
}

// serverPair signs a server certificate for name and ips and writes the PEM
// pair under a fresh t.TempDir(), the shape tlsListener loads.
func (ca *tlsHubCA) serverPair(t *testing.T, name string, ips ...net.IP) (certFile, keyFile string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: name},
		DNSNames:     []string{name},
		IPAddresses:  ips,
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certFile = filepath.Join(dir, "server.crt")
	keyFile = filepath.Join(dir, "server.key")
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	if err := os.WriteFile(certFile, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certFile, keyFile
}

// TestHubServesNodeLinkOverTLS starts the hub through the same tlsListener
// path runNodeHub uses and connects fake nodes over the link.
func TestHubServesNodeLinkOverTLS(t *testing.T) {
	const (
		nodeID      = "node-tls-good"
		wrongCANode = "node-tls-wrong-ca"
		plainNode   = "node-tls-plaintext"
		token       = "placeholder-node-link-token-not-real"
		serverName  = "node-link.test"
	)
	ca := tlsHubNewCA(t)
	certFile, keyFile := ca.serverPair(t, serverName, net.ParseIP("127.0.0.1"))

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tlsLn, err := tlsListener(ln, certFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	var logs lockedBuffer
	hub := nodelink.NewHub(func(_ context.Context, h nodelink.Hello) error {
		if h.Token != token {
			return errors.New("node token rejected")
		}
		return nil
	}, slog.New(slog.NewTextHandler(&logs, nil)))
	ctx, cancel := context.WithCancel(t.Context())
	served := make(chan error, 1)
	go func() { served <- hub.Serve(ctx, tlsLn) }()
	t.Cleanup(func() {
		cancel()
		if err := <-served; err != nil {
			t.Errorf("hub Serve = %v", err)
		}
	})

	// startNode runs a fake node against the TLS listener. A nil conf dials
	// plaintext, which the TLS listener must refuse.
	startNode := func(id string, conf *tls.Config) {
		t.Helper()
		node := nodefake.New(id, t.TempDir())
		srv := grpc.NewServer(nodelink.ServerOptions()...)
		node.Register(srv)
		nodeCtx, nodeCancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = nodelink.Serve(nodeCtx, nodelink.DialConfig{
				Addr:       tlsLn.Addr().String(),
				NodeID:     id,
				Token:      token,
				TLS:        conf,
				Log:        slog.New(slog.NewTextHandler(io.Discard, nil)),
				MinBackoff: 10 * time.Millisecond,
				MaxBackoff: 50 * time.Millisecond,
			}, srv)
		}()
		t.Cleanup(func() {
			nodeCancel()
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Errorf("node %s did not stop", id)
			}
		})
	}

	// (a) A node trusting the test CA registers and answers an RPC.
	startNode(nodeID, &tls.Config{
		RootCAs:    ca.pool,
		ServerName: serverName,
		MinVersion: tls.VersionTLS13,
	})
	waitCtx, waitCancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer waitCancel()
	link, err := hub.Wait(waitCtx, nodeID)
	if err != nil {
		t.Fatalf("TLS node did not register: %v", err)
	}
	info, err := link.Client.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatalf("Info over TLS = %v", err)
	}
	if info.NodeId != nodeID {
		t.Fatalf("Info node id = %q, want %q", info.NodeId, nodeID)
	}
	if got := logs.String(); !strings.Contains(got, "node connected") {
		t.Fatalf("hub did not log the TLS node: %s", got)
	}

	// (b) A node trusting a different CA never registers.
	other := tlsHubNewCA(t)
	startNode(wrongCANode, &tls.Config{
		RootCAs:    other.pool,
		ServerName: serverName,
		MinVersion: tls.VersionTLS13,
	})
	if _, err := hub.Wait(tlsHubShortContext(t), wrongCANode); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wrong-CA node Wait = %v, want deadline", err)
	}

	// (c) A plaintext dial to the TLS listener never registers.
	startNode(plainNode, nil)
	if _, err := hub.Wait(tlsHubShortContext(t), plainNode); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("plaintext node Wait = %v, want deadline", err)
	}

	// Refusals log the remote and the error, never the token.
	if got := logs.String(); strings.Contains(got, token) {
		t.Fatal("hub log leaked the node token")
	}
	// The failed attempts must not disturb the good link.
	if _, ok := hub.Get(nodeID); !ok {
		t.Fatal("good TLS link dropped after refused dials")
	}
}

// tlsHubShortContext bounds the interval in which a refused node must never
// appear in the hub.
func tlsHubShortContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	t.Cleanup(cancel)
	return ctx
}
