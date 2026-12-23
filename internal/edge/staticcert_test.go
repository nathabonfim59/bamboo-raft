package edge

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"log/slog"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// staticCertTestPair makes a self-signed certificate with the given serial and
// returns it and its key as PEM.
func staticCertTestPair(t *testing.T, serial int64) (certPEM, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		DNSNames:     []string{"*.on.example.test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
}

// staticCertTestWrite writes data with a modification time of its own, so that
// a rewrite is seen however coarse the file system's clock is.
func staticCertTestWrite(t *testing.T, path string, data []byte, age time.Duration) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	modified := time.Now().Add(-age)
	if err := os.Chtimes(path, modified, modified); err != nil {
		t.Fatal(err)
	}
}

func staticCertTestSerial(t *testing.T, c *StaticCertificate) int64 {
	t.Helper()
	cert, err := c.GetCertificate(&tls.ClientHelloInfo{ServerName: "other.example.com"})
	if err != nil || cert == nil {
		t.Fatalf("GetCertificate = %v, %v", cert, err)
	}
	return cert.Leaf.SerialNumber.Int64()
}

func TestStaticCertificateReload(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	cert1, key1 := staticCertTestPair(t, 1)
	cert2, key2 := staticCertTestPair(t, 2)
	staticCertTestWrite(t, certFile, cert1, 3*time.Hour)
	staticCertTestWrite(t, keyFile, key1, 3*time.Hour)
	logs := &strings.Builder{}
	c, err := NewStaticCertificate(certFile, keyFile, slog.New(slog.NewTextHandler(logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	if got := staticCertTestSerial(t, c); got != 1 {
		t.Fatalf("serial = %d, want 1", got)
	}
	c.reload()
	if logs.Len() != 0 {
		t.Errorf("unchanged files were reloaded: %s", logs)
	}

	// Only the certificate replaced: it does not match the key yet.
	staticCertTestWrite(t, certFile, cert2, 2*time.Hour)
	c.reload()
	c.reload()
	if got := staticCertTestSerial(t, c); got != 1 {
		t.Fatalf("half a new pair: serial = %d, want the old 1", got)
	}
	if n := strings.Count(logs.String(), "keeping the old one"); n != 1 {
		t.Errorf("the failure was logged %d times, want once:\n%s", n, logs)
	}

	staticCertTestWrite(t, keyFile, key2, 2*time.Hour)
	c.reload()
	if got := staticCertTestSerial(t, c); got != 2 {
		t.Fatalf("new pair: serial = %d, want 2", got)
	}

	staticCertTestWrite(t, certFile, []byte("garbage"), time.Hour)
	c.reload()
	if got := staticCertTestSerial(t, c); got != 2 {
		t.Fatalf("garbage: serial = %d, want the old 2", got)
	}
	if err := os.Remove(certFile); err != nil {
		t.Fatal(err)
	}
	c.reload()
	if got := staticCertTestSerial(t, c); got != 2 {
		t.Fatalf("missing file: serial = %d, want the old 2", got)
	}

	for _, key := range [][]byte{key1, key2} {
		block, _ := pem.Decode(key)
		for line := range bytes.SplitSeq(bytes.TrimSpace(pem.EncodeToMemory(block)), []byte("\n")) {
			if !bytes.HasPrefix(line, []byte("-----")) && strings.Contains(logs.String(), string(line)) {
				t.Error("the logs contain key material")
			}
		}
	}
}

func TestStaticCertificateRunReloads(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	cert1, key1 := staticCertTestPair(t, 1)
	staticCertTestWrite(t, certFile, cert1, 2*time.Hour)
	staticCertTestWrite(t, keyFile, key1, 2*time.Hour)
	c, err := NewStaticCertificate(certFile, keyFile, nil)
	if err != nil {
		t.Fatal(err)
	}
	if c.interval != 30*time.Second {
		t.Errorf("interval = %v, want 30s", c.interval)
	}
	c.interval = time.Millisecond
	ctx, cancel := context.WithCancel(t.Context())
	var running sync.WaitGroup
	running.Go(func() { _ = c.Run(ctx) })
	defer running.Wait()
	defer cancel()

	cert2, key2 := staticCertTestPair(t, 2)
	staticCertTestWrite(t, certFile, cert2, time.Hour)
	staticCertTestWrite(t, keyFile, key2, time.Hour)
	for deadline := time.Now().Add(10 * time.Second); staticCertTestSerial(t, c) != 2; {
		if time.Now().After(deadline) {
			t.Fatal("the new pair was not picked up")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestNewStaticCertificateRefusals(t *testing.T) {
	dir := t.TempDir()
	cert1, key1 := staticCertTestPair(t, 1)
	_, key2 := staticCertTestPair(t, 2)
	certFile, keyFile, otherKey := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem"), filepath.Join(dir, "other.pem")
	staticCertTestWrite(t, certFile, cert1, 0)
	staticCertTestWrite(t, keyFile, key1, 0)
	staticCertTestWrite(t, otherKey, key2, 0)
	for _, tt := range []struct{ name, cert, key string }{
		{"no paths", "", ""},
		{"missing certificate", filepath.Join(dir, "missing"), keyFile},
		{"missing key", certFile, filepath.Join(dir, "missing")},
		{"mismatched pair", certFile, otherKey},
	} {
		if _, err := NewStaticCertificate(tt.cert, tt.key, nil); err == nil {
			t.Errorf("%s: accepted", tt.name)
		}
	}
}
