package acme

import (
	"bytes"
	"context"
	"encoding/pem"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
)

var _ Store = (*acmeTestPostgres)(nil)

// acmeTestPostgres is the database store, signalling when a renewal lock is
// refused.
type acmeTestPostgres struct {
	Store
	refused   atomic.Int64
	onRefusal func()
}

func (s *acmeTestPostgres) TryLockEdgeCertificates(ctx context.Context) (func(), bool, error) {
	release, locked, err := s.Store.TryLockEdgeCertificates(ctx)
	if err == nil && !locked {
		s.refused.Add(1)
		s.onRefusal()
	}
	return release, locked, err
}

// TestPostgresRacingManagersOrderOnce starts two instances over one database:
// the one that gets the lock keeps it until the other has been turned away, and
// both end up serving the single certificate that was ordered. It needs
// BBRAFT_TEST_DATABASE_URL.
func TestPostgresRacingManagersOrderOnce(t *testing.T) {
	database := dbtest.Open(t)
	ca := newACMETestCA(t)

	turnedAway := make(chan struct{})
	store := &acmeTestPostgres{Store: database, onRefusal: sync.OnceFunc(func() { close(turnedAway) })}
	o := acmeTestOptions(ca, store)
	o.WaitPropagation = func(ctx context.Context, fqdn, value string) error {
		select {
		case <-turnedAway:
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Second):
		}
		return ca.dns.wait(ctx, fqdn, value)
	}
	first, second := acmeTestManager(t, o), acmeTestManager(t, o)
	acmeTestRun(t, first)
	acmeTestRun(t, second)

	a, b := acmeTestServed(t, first), acmeTestServed(t, second)
	if !bytes.Equal(a.Certificate[0], b.Certificate[0]) {
		t.Error("the instances serve different certificates")
	}
	if store.refused.Load() == 0 {
		t.Error("the instances never competed for the lock")
	}
	if orders, accounts := ca.orderCount(), ca.accountCount(); orders != 1 || accounts != 1 {
		t.Errorf("%d orders and %d accounts, want 1 and 1", orders, accounts)
	}
}

// TestPostgresPrivateKeysAreSealed reads the raw columns after an issuance:
// neither private key is in them in any encoding. It needs
// BBRAFT_TEST_DATABASE_URL.
func TestPostgresPrivateKeysAreSealed(t *testing.T) {
	database := dbtest.Open(t)
	ca := newACMETestCA(t)
	m := acmeTestManager(t, acmeTestOptions(ca, database))
	if err := m.renew(t.Context()); err != nil {
		t.Fatal(err)
	}
	account, err := database.ACMEAccount(t.Context(), ca.url+"/directory")
	if err != nil {
		t.Fatal(err)
	}
	cert, err := database.EdgeCertificate(t.Context(), acmeTestName)
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name   string
		query  string
		keyPEM []byte
	}{
		{"account key", `SELECT key_sealed FROM acme_accounts`, account.KeyPEM},
		{"certificate key", `SELECT key_sealed FROM edge_certificates`, cert.KeyPEM},
	} {
		var column []byte
		if err := database.Pool().QueryRow(t.Context(), tt.query).Scan(&column); err != nil {
			t.Fatalf("%s: %v", tt.name, err)
		}
		block, _ := pem.Decode(tt.keyPEM)
		if block == nil {
			t.Fatalf("%s: the opened value is not PEM", tt.name)
		}
		// A window from the end of the DER covers the key itself.
		for _, plain := range [][]byte{[]byte("PRIVATE KEY"), tt.keyPEM, block.Bytes, block.Bytes[len(block.Bytes)-32:]} {
			if bytes.Contains(column, plain) {
				t.Errorf("%s: the column holds the key in the clear", tt.name)
			}
		}
	}
}
