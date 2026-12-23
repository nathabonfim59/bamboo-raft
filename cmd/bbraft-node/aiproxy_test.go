package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func aiproxyTestCAFile(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "aiproxy test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestAIProxyOffByDefault(t *testing.T) {
	t.Parallel()
	o, err := parseFlags(tapArgs(), io.Discard, testEnv(nil), okHostname)
	if err != nil {
		t.Fatal(err)
	}
	if o.aiproxy.forward != "" {
		t.Fatalf("forward = %q, want off", o.aiproxy.forward)
	}
	plan, err := o.networking()
	if err != nil {
		t.Fatal(err)
	}
	if plan.Tap.ForwardPort != 0 {
		t.Fatalf("ForwardPort = %d, want 0: no rule without the flag", plan.Tap.ForwardPort)
	}
	stop, err := startAIProxy(t.Context(), &o.aiproxy, plan.Tap.Gateway, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	stop() // a no-op: no listener was opened
}

func TestAIProxyFlags(t *testing.T) {
	t.Parallel()
	ca := aiproxyTestCAFile(t)
	o, err := parseFlags(append(tapArgs(),
		"-node.aiproxy-forward=ai.example.test:443",
		"-node.aiproxy-port=9000",
		"-node.aiproxy-ca-file="+ca,
		"-node.aiproxy-max-conns=100",
		"-node.aiproxy-max-conns-per-source=5",
		"-node.aiproxy-idle-timeout=2m",
		"-node.aiproxy-dial-timeout=3s",
	), io.Discard, testEnv(nil), okHostname)
	if err != nil {
		t.Fatal(err)
	}
	a := o.aiproxy
	if a.port != 9000 || a.maxConns != 100 || a.maxPerSource != 5 || a.idleTimeout != 2*time.Minute || a.dialTimeout != 3*time.Second {
		t.Fatalf("flags not parsed: %+v", a)
	}
	if a.tls == nil || a.tls.RootCAs == nil || a.tls.MinVersion < tls.VersionTLS12 || a.tls.InsecureSkipVerify {
		t.Fatalf("tls config = %+v", a.tls)
	}
	plan, err := o.networking()
	if err != nil {
		t.Fatal(err)
	}
	if plan.Tap.ForwardPort != 9000 {
		t.Fatalf("ForwardPort = %d, want 9000", plan.Tap.ForwardPort)
	}
}

func TestAIProxyEnvFallback(t *testing.T) {
	t.Parallel()
	o, err := parseFlags(tapArgs(), io.Discard, testEnv(map[string]string{
		"BBRAFT_NODE_AIPROXY_FORWARD":              "ai.example.test:443",
		"BBRAFT_NODE_AIPROXY_PORT":                 "9001",
		"BBRAFT_NODE_AIPROXY_MAX_CONNS_PER_SOURCE": "3",
	}), okHostname)
	if err != nil {
		t.Fatal(err)
	}
	if o.aiproxy.forward != "ai.example.test:443" || o.aiproxy.port != 9001 || o.aiproxy.maxPerSource != 3 {
		t.Fatalf("env not applied: %+v", o.aiproxy)
	}
}

func TestAIProxyRejectsBadValues(t *testing.T) {
	t.Parallel()
	good := "-node.aiproxy-forward=ai.example.test:443"
	tests := []struct {
		name string
		args []string
	}{
		{"dependent without forward", []string{"-node.aiproxy-port=9000"}},
		{"ca without forward", []string{"-node.aiproxy-ca-file=/nonexistent"}},
		{"no port", []string{"-node.aiproxy-forward=ai.example.test"}},
		{"empty host", []string{"-node.aiproxy-forward=:443"}},
		{"ip needs a name", []string{"-node.aiproxy-forward=203.0.113.9:443"}},
		{"privileged port", []string{good, "-node.aiproxy-port=443"}},
		{"zero conns", []string{good, "-node.aiproxy-max-conns=0"}},
		{"source above node", []string{good, "-node.aiproxy-max-conns=4", "-node.aiproxy-max-conns-per-source=5"}},
		{"idle too short", []string{good, "-node.aiproxy-idle-timeout=1s"}},
		{"dial too long", []string{good, "-node.aiproxy-dial-timeout=10m"}},
		{"missing ca file", []string{good, "-node.aiproxy-ca-file=/nonexistent/ca.pem"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if _, err := parseFlags(append(tapArgs(), tt.args...), io.Discard, testEnv(nil), okHostname); err == nil {
				t.Fatalf("parseFlags accepted %v", tt.args)
			}
		})
	}
	// An IP upstream is fine once the certificate name is given.
	if _, err := parseFlags(append(tapArgs(), "-node.aiproxy-forward=203.0.113.9:443", "-node.aiproxy-server-name=ai.example.test"),
		io.Discard, testEnv(nil), okHostname); err != nil {
		t.Fatalf("IP upstream with a server name: %v", err)
	}
}

func TestAIProxyRefusedInUserMode(t *testing.T) {
	t.Parallel()
	o, err := parseFlags([]string{"-node.network-mode=user", "-node.aiproxy-forward=ai.example.test:443"},
		io.Discard, testEnv(nil), okHostname)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := o.networking(); err == nil || !strings.Contains(err.Error(), "aiproxy-forward") {
		t.Fatalf("networking() = %v, want the forward refused in user mode", err)
	}
}

// A relay started from the flags relays to a TLS upstream, using the
// configured CA, on a gateway address given to the listener.
func TestStartAIProxyRelaysOverTLS(t *testing.T) {
	t.Parallel()
	upstream, caFile := aiproxyTestUpstream(t)
	o, err := parseFlags(append(tapArgs(),
		"-node.aiproxy-forward="+upstream,
		"-node.aiproxy-server-name=proxy.test",
		"-node.aiproxy-port=18480",
		"-node.aiproxy-ca-file="+caFile,
	), io.Discard, testEnv(nil), okHostname)
	if err != nil {
		t.Fatal(err)
	}
	stop, err := startAIProxy(t.Context(), &o.aiproxy, netip.MustParseAddr("127.0.0.1"), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Skipf("cannot listen on 127.0.0.1:18480: %v", err)
	}
	defer stop()
	c, err := net.DialTimeout("tcp", "127.0.0.1:18480", 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.Write([]byte("ping"))
	buf := make([]byte, 4)
	c.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.ReadFull(c, buf); err != nil || string(buf) != "ping" {
		t.Fatalf("echo = %q, %v", buf, err)
	}
}

// aiproxyTestUpstream is a TLS echo server for "proxy.test" and the PEM file of
// the CA that signed it.
func aiproxyTestUpstream(t *testing.T) (addr, caFile string) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "proxy.test"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		DNSNames: []string{"proxy.test"}, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
	})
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
				io.Copy(c, c)
			}()
		}
	}()
	caFile = filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	return ln.Addr().String(), caFile
}
