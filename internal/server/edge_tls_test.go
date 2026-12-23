package server

import (
	"crypto/ecdsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

// TestStartEdgeCertificatesStatic checks that the static mode supplies the
// listener's certificate from its files.
func TestStartEdgeCertificatesStatic(t *testing.T) {
	certificate, _ := edgeTestCertificate(t)
	key, err := x509.MarshalPKCS8PrivateKey(certificate.PrivateKey.(*ecdsa.PrivateKey))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	cfg := &config.Config{Edge: config.Edge{TLSMode: config.EdgeTLSStatic, EdgeTLS: config.EdgeTLS{
		TLSCertFile: filepath.Join(dir, "cert.pem"), TLSKeyFile: filepath.Join(dir, "key.pem"),
	}}}
	for path, block := range map[string]*pem.Block{
		cfg.Edge.TLSCertFile: {Type: "CERTIFICATE", Bytes: certificate.Certificate[0]},
		cfg.Edge.TLSKeyFile:  {Type: "PRIVATE KEY", Bytes: key},
	} {
		if err := os.WriteFile(path, pem.EncodeToMemory(block), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	options := Options{}
	stop, err := startEdgeCertificates(t.Context(), cfg, slog.New(slog.DiscardHandler), nil, &options)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	if options.EdgeCertificate == nil {
		t.Fatal("no certificate source was set")
	}
	got, err := options.EdgeCertificate(&tls.ClientHelloInfo{ServerName: edgeTestHost})
	if err != nil || !got.Leaf.Equal(certificate.Leaf) {
		t.Fatalf("certificate = %v, %v", got, err)
	}
}

// TestNewEdgeACME checks that each DNS provider yields a manager. Building one
// uses no network and no database.
func TestNewEdgeACME(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("not-a-real-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name string
		tls  config.EdgeTLS
	}{
		{"challtestsrv", config.EdgeTLS{
			DNSProvider: config.EdgeDNSChallTestSrv, ChallTestSrvURL: "http://127.0.0.1:8055",
			DNSNameservers: "127.0.0.1:8053",
		}},
		{"dnsimple", config.EdgeTLS{DNSProvider: config.EdgeDNSDNSimple, DNSimpleTokenFile: tokenFile}},
	} {
		tt.tls.ACMEDirectory = "https://acme.example.test/directory"
		tt.tls.ACMEEmail = "admin@example.com"
		e := config.Edge{Domain: "on.example.test", TLSMode: config.EdgeTLSACME, EdgeTLS: tt.tls}
		manager, err := newEdgeACME(e, slog.New(slog.DiscardHandler), (*db.Store)(nil))
		if err != nil || manager == nil {
			t.Errorf("%s: %v, %v, want a manager", tt.name, manager, err)
		}
	}
}

func TestStartEdgeCertificatesFailsClosed(t *testing.T) {
	dir := t.TempDir()
	emptyToken := filepath.Join(dir, "empty")
	if err := os.WriteFile(emptyToken, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	acme := func(tls config.EdgeTLS) config.Edge {
		return config.Edge{Domain: "on.example.test", TLSMode: config.EdgeTLSACME, EdgeTLS: tls}
	}
	for _, tt := range []struct {
		name string
		edge config.Edge
		want string
	}{
		{"static without files", config.Edge{TLSMode: config.EdgeTLSStatic}, "certificate file"},
		{"missing token file", acme(config.EdgeTLS{DNSProvider: config.EdgeDNSDNSimple, DNSimpleTokenFile: filepath.Join(dir, "missing")}), "read token file"},
		{"empty token file", acme(config.EdgeTLS{DNSProvider: config.EdgeDNSDNSimple, DNSimpleTokenFile: emptyToken}), "is empty"},
		{"unknown DNS provider", acme(config.EdgeTLS{DNSProvider: "route53"}), "not supported"},
	} {
		options := Options{}
		_, err := startEdgeCertificates(t.Context(), &config.Config{Edge: tt.edge}, slog.New(slog.DiscardHandler), nil, &options)
		if err == nil || !strings.Contains(err.Error(), tt.want) || options.EdgeCertificate != nil {
			t.Errorf("%s: %v, want an error with %q and no source", tt.name, err, tt.want)
		}
	}
}

// TestStartEdgeCertificatesLeavesOtherModes checks that off, and a source the
// embedding program supplied, stay as they are.
func TestStartEdgeCertificatesLeavesOtherModes(t *testing.T) {
	for _, mode := range []string{"", config.EdgeTLSOff} {
		options := Options{}
		stop, err := startEdgeCertificates(t.Context(), &config.Config{Edge: config.Edge{TLSMode: mode}}, slog.New(slog.DiscardHandler), nil, &options)
		if err != nil || options.EdgeCertificate != nil {
			t.Errorf("mode %q: %v, source set = %v", mode, err, options.EdgeCertificate != nil)
			continue
		}
		stop()
	}
}

func TestEdgeCertificateNames(t *testing.T) {
	for _, tt := range []struct {
		edge config.Edge
		want []string
	}{
		{config.Edge{Domain: "on.example.test"}, []string{"*.on.example.test"}},
		{config.Edge{Domain: "on.example.test", APIHost: "api.example.test"}, []string{"*.on.example.test", "api.example.test"}},
	} {
		if got := edgeCertificateNames(tt.edge); !slices.Equal(got, tt.want) {
			t.Errorf("names = %q, want %q", got, tt.want)
		}
	}
}
