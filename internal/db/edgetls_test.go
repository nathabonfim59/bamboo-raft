package db_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

func edgeTLSTestCertificate(name string) db.EdgeCertificate {
	issued := time.Now().UTC().Truncate(time.Microsecond)
	return db.EdgeCertificate{
		Name:     name,
		ChainPEM: "chain",
		KeyPEM:   []byte("key"),
		NotAfter: issued.Add(90 * 24 * time.Hour),
		IssuedAt: issued,
	}
}

func TestEdgeCertificateRoundTrip(t *testing.T) {
	s := dbtestOpen(t)
	const name = "*.on.example.test"
	if _, err := s.EdgeCertificate(t.Context(), name); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("missing certificate: %v, want ErrNotFound", err)
	}
	cert := edgeTLSTestCertificate(name)
	for _, chain := range []string{"first chain", "renewed chain"} {
		cert.ChainPEM = chain
		if err := s.PutEdgeCertificate(t.Context(), cert); err != nil {
			t.Fatal(err)
		}
		got, err := s.EdgeCertificate(t.Context(), name)
		if err != nil {
			t.Fatal(err)
		}
		if got.ChainPEM != chain || !bytes.Equal(got.KeyPEM, cert.KeyPEM) || !got.NotAfter.Equal(cert.NotAfter) || !got.IssuedAt.Equal(cert.IssuedAt) {
			t.Fatalf("read back chain %q, dates %v %v", got.ChainPEM, got.NotAfter, got.IssuedAt)
		}
	}
	if n := count(t, s, `SELECT count(*) FROM edge_certificates`); n != 1 {
		t.Fatalf("%d rows, want 1", n)
	}
	if err := s.PutEdgeCertificate(t.Context(), db.EdgeCertificate{Name: name}); err == nil {
		t.Error("an empty certificate was stored")
	}
}

func TestACMEAccountRoundTrip(t *testing.T) {
	s := dbtestOpen(t)
	const directory = "https://acme.example.test/directory"
	if _, err := s.ACMEAccount(t.Context(), directory); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("missing account: %v, want ErrNotFound", err)
	}
	account := db.ACMEAccount{DirectoryURL: directory, KeyPEM: []byte("key")}
	if err := s.PutACMEAccount(t.Context(), account); err == nil {
		t.Fatal("an account without a URI was stored")
	}
	for _, uri := range []string{"https://acme.example.test/account/1", "https://acme.example.test/account/2"} {
		account.URI = uri
		if err := s.PutACMEAccount(t.Context(), account); err != nil {
			t.Fatal(err)
		}
		got, err := s.ACMEAccount(t.Context(), directory)
		if err != nil || got.URI != uri || !bytes.Equal(got.KeyPEM, account.KeyPEM) {
			t.Fatalf("read back %q, %v", got.URI, err)
		}
	}
}

func TestEdgeCertificateLock(t *testing.T) {
	s := dbtestOpen(t)
	release, locked, err := s.TryLockEdgeCertificates(t.Context())
	if err != nil || !locked {
		t.Fatalf("first: %v, %v", locked, err)
	}
	if _, locked, err := s.TryLockEdgeCertificates(t.Context()); err != nil || locked {
		release()
		t.Fatalf("while held: %v, %v", locked, err)
	}
	release()
	again, locked, err := s.TryLockEdgeCertificates(t.Context())
	if err != nil || !locked {
		t.Fatalf("after release: %v, %v", locked, err)
	}
	again()
}

func TestEdgeCertificateNotification(t *testing.T) {
	s := dbtestOpen(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	listening := make(chan struct{})
	// Buffered beyond need: other schemas of the database share the channel.
	names := make(chan string, 64)
	done := make(chan error, 1)
	go func() {
		done <- s.ListenEdgeCertificates(ctx, func() { close(listening) }, func(name string) {
			select {
			case names <- name:
			default:
			}
		})
	}()
	select {
	case <-listening:
	case err := <-done:
		t.Fatalf("listen: %v", err)
	}
	const name = "notify.on.example.test"
	if err := s.PutEdgeCertificate(t.Context(), edgeTLSTestCertificate(name)); err != nil {
		t.Fatal(err)
	}
	for got := ""; got != name; {
		select {
		case got = <-names:
		case <-ctx.Done():
			t.Fatal("no notification for the stored certificate")
		}
	}
	cancel()
	if err := <-done; err == nil {
		t.Error("ListenEdgeCertificates returned nil")
	}
}

// TestEdgeTLSMigrationDownUp rolls migration 00022 back over a populated
// schema and applies it again.
func TestEdgeTLSMigrationDownUp(t *testing.T) {
	s := dbtestOpen(t)
	if err := s.PutEdgeCertificate(t.Context(), edgeTLSTestCertificate("*.on.example.test")); err != nil {
		t.Fatal(err)
	}
	check := func(stage string, want int64) {
		t.Helper()
		if n := count(t, s, `SELECT count(*) FROM information_schema.tables
			WHERE table_schema = current_schema() AND table_name IN ('acme_accounts', 'edge_certificates')`); n != want {
			t.Fatalf("%s: edge TLS tables = %d, want %d", stage, n, want)
		}
	}
	check("up", 2)
	if err := snapshotMigrateDownTo(t, s, 21); err != nil {
		t.Fatalf("down: %v", err)
	}
	check("down", 0)
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
	check("up again", 2)
	if err := s.PutEdgeCertificate(t.Context(), edgeTLSTestCertificate("*.on.example.test")); err != nil {
		t.Fatalf("after up again: %v", err)
	}
}
