package acme

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// acmeTestStore is an in-memory Store. The PostgreSQL one is covered by
// postgres_test.go.
type acmeTestStore struct {
	mu         sync.Mutex
	accounts   map[string]db.ACMEAccount
	certs      map[string]db.EdgeCertificate
	locked     bool
	listeners  map[int]func(string)
	nextID     int
	reads      atomic.Int64 // EdgeCertificate calls
	refused    atomic.Int64 // attempts to take a held lock
	beforeLock func()       // runs before the lock is taken
	readErr    error        // fails every certificate read
}

func newACMETestStore() *acmeTestStore {
	return &acmeTestStore{
		accounts:  map[string]db.ACMEAccount{},
		certs:     map[string]db.EdgeCertificate{},
		listeners: map[int]func(string){},
	}
}

func (s *acmeTestStore) ACMEAccount(_ context.Context, directory string) (db.ACMEAccount, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	account, ok := s.accounts[directory]
	if !ok {
		return db.ACMEAccount{}, db.ErrNotFound
	}
	return account, nil
}

func (s *acmeTestStore) PutACMEAccount(_ context.Context, account db.ACMEAccount) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.accounts[account.DirectoryURL] = account
	return nil
}

func (s *acmeTestStore) EdgeCertificate(_ context.Context, name string) (db.EdgeCertificate, error) {
	s.reads.Add(1)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.readErr != nil {
		return db.EdgeCertificate{}, s.readErr
	}
	cert, ok := s.certs[name]
	if !ok {
		return db.EdgeCertificate{}, db.ErrNotFound
	}
	return cert, nil
}

func (s *acmeTestStore) PutEdgeCertificate(_ context.Context, cert db.EdgeCertificate) error {
	s.mu.Lock()
	s.certs[cert.Name] = cert
	listeners := slices.Collect(maps.Values(s.listeners))
	s.mu.Unlock()
	for _, changed := range listeners {
		changed(cert.Name)
	}
	return nil
}

func (s *acmeTestStore) TryLockEdgeCertificates(context.Context) (func(), bool, error) {
	if s.beforeLock != nil {
		s.beforeLock()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.locked {
		s.refused.Add(1)
		return nil, false, nil
	}
	s.locked = true
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.locked = false
	}, true, nil
}

func (s *acmeTestStore) ListenEdgeCertificates(ctx context.Context, listening func(), changed func(string)) error {
	s.mu.Lock()
	id := s.nextID
	s.nextID++
	s.listeners[id] = changed
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.listeners, id)
	}()
	listening()
	<-ctx.Done()
	return ctx.Err()
}

// acmeTestLog is a log sink safe for concurrent use.
type acmeTestLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *acmeTestLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *acmeTestLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

var acmeTestNames = []string{"*.on.example.test", "api.example.test"}

const acmeTestName = "*.on.example.test,api.example.test"

func acmeTestOptions(ca *acmeTestCA, store Store) Options {
	return Options{
		Store:           store,
		Directory:       ca.url + "/directory",
		Email:           "admin@example.com",
		CAFile:          ca.caFile,
		Provider:        ca.dns,
		WaitPropagation: ca.dns.wait,
		Names:           acmeTestNames,
	}
}

func acmeTestManager(t *testing.T, o Options) *Manager {
	t.Helper()
	m, err := New(o)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// acmeTestRun runs m until the test ends or stop is called.
func acmeTestRun(t *testing.T, m *Manager) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- m.Run(ctx) }()
	stop = sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run = %v, want nil", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("Run did not return")
		}
	})
	t.Cleanup(stop)
	return stop
}

// acmeTestEventually polls until ok, failing the test after 10 s.
func acmeTestEventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !ok(); {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// acmeTestServed waits until m serves a certificate and returns it.
func acmeTestServed(t *testing.T, m *Manager) *tls.Certificate {
	t.Helper()
	var cert *tls.Certificate
	acmeTestEventually(t, "a certificate", func() bool {
		var err error
		cert, err = m.GetCertificate(&tls.ClientHelloInfo{})
		return err == nil
	})
	return cert
}

// acmeTestPolls waits until m has read the store n more times.
func acmeTestPolls(t *testing.T, store *acmeTestStore, n int64) {
	t.Helper()
	want := store.reads.Load() + n
	acmeTestEventually(t, "polls", func() bool { return store.reads.Load() >= want })
}

func TestIssueCertificate(t *testing.T) {
	ca, store := newACMETestCA(t), newACMETestStore()
	m := acmeTestManager(t, acmeTestOptions(ca, store))
	if _, err := m.GetCertificate(&tls.ClientHelloInfo{}); !errors.Is(err, ErrNoCertificate) {
		t.Fatalf("GetCertificate before Run = %v, want ErrNoCertificate", err)
	}
	acmeTestRun(t, m)
	cert := acmeTestServed(t, m)

	intermediates := x509.NewCertPool()
	for _, name := range []string{"my-app-3000.on.example.test", "api.example.test"} {
		if _, err := cert.Leaf.Verify(x509.VerifyOptions{DNSName: name, Roots: ca.roots, Intermediates: intermediates}); err != nil {
			t.Errorf("verify %s: %v", name, err)
		}
	}
	if len(cert.Certificate) != 2 {
		t.Errorf("chain has %d certificates, want the leaf and its issuer", len(cert.Certificate))
	}
	presented, cleaned := ca.dns.calls()
	want := []string{"_acme-challenge.on.example.test", "_acme-challenge.api.example.test"}
	if !slices.Equal(presented, want) || !slices.Equal(cleaned, want) {
		t.Errorf("presented %q, cleaned %q, want both %q", presented, cleaned, want)
	}
	stored, err := store.EdgeCertificate(t.Context(), acmeTestName)
	if err != nil {
		t.Fatal(err)
	}
	if !stored.NotAfter.Equal(cert.Leaf.NotAfter) || stored.IssuedAt.IsZero() {
		t.Errorf("stored dates %v %v, leaf expires %v", stored.NotAfter, stored.IssuedAt, cert.Leaf.NotAfter)
	}
	account, err := store.ACMEAccount(t.Context(), ca.url+"/directory")
	if err != nil || account.URI != ca.url+"/account/1" {
		t.Errorf("stored account %q, %v", account.URI, err)
	}
	if n := ca.orderCount(); n != 1 {
		t.Errorf("%d orders, want 1", n)
	}
}

func TestStoredCertificateIsReused(t *testing.T) {
	ca, store := newACMETestCA(t), newACMETestStore()
	first := acmeTestManager(t, acmeTestOptions(ca, store))
	if err := first.renew(t.Context()); err != nil {
		t.Fatal(err)
	}
	second := acmeTestManager(t, acmeTestOptions(ca, store))
	second.pollEvery = time.Millisecond
	acmeTestRun(t, second)
	got := acmeTestServed(t, second)
	acmeTestPolls(t, store, 5)
	if !bytes.Equal(got.Certificate[0], acmeTestServed(t, first).Certificate[0]) {
		t.Error("the second manager serves another certificate")
	}
	if n := ca.orderCount(); n != 1 {
		t.Errorf("%d orders, want 1", n)
	}
}

// TestFollowsRenewalOfAnotherInstance checks that an announced certificate is
// picked up without waiting for the next poll.
func TestFollowsRenewalOfAnotherInstance(t *testing.T) {
	ca, store := newACMETestCA(t), newACMETestStore()
	release, _, _ := store.TryLockEdgeCertificates(t.Context())
	waiting := acmeTestManager(t, acmeTestOptions(ca, store))
	waiting.pollEvery = time.Hour
	acmeTestRun(t, waiting)
	// Once at the start and once when the subscription is in effect; then it
	// sleeps until something is announced.
	acmeTestEventually(t, "both attempts at the held lock", func() bool { return store.refused.Load() == 2 })
	if n := ca.orderCount(); n != 0 {
		t.Fatalf("%d orders without the lock, want 0", n)
	}
	release()
	other := acmeTestManager(t, acmeTestOptions(ca, store))
	if err := other.renew(t.Context()); err != nil {
		t.Fatal(err)
	}
	acmeTestServed(t, waiting)
	if n := ca.orderCount(); n != 1 {
		t.Errorf("%d orders, want 1", n)
	}
}

// TestNoOrderWhenAlreadyRenewed covers the instance that saw no certificate
// but takes the lock only after another one has stored it.
func TestNoOrderWhenAlreadyRenewed(t *testing.T) {
	ca, elsewhere, store := newACMETestCA(t), newACMETestStore(), newACMETestStore()
	if err := acmeTestManager(t, acmeTestOptions(ca, elsewhere)).renew(t.Context()); err != nil {
		t.Fatal(err)
	}
	renewed, err := elsewhere.EdgeCertificate(t.Context(), acmeTestName)
	if err != nil {
		t.Fatal(err)
	}
	store.beforeLock = func() { _ = store.PutEdgeCertificate(t.Context(), renewed) }
	m := acmeTestManager(t, acmeTestOptions(ca, store))
	if due, err := m.load(t.Context()); err != nil || !due {
		t.Fatalf("before: due = %v, %v", due, err)
	}
	if err := m.renew(t.Context()); err != nil {
		t.Fatal(err)
	}
	acmeTestServed(t, m)
	if n := ca.orderCount(); n != 1 {
		t.Errorf("%d orders, want only the other instance's", n)
	}
}

// TestStoreErrorsAreNotLogged checks that a database failure is reported
// without its text, which can name the server and user.
func TestStoreErrorsAreNotLogged(t *testing.T) {
	ca, store := newACMETestCA(t), newACMETestStore()
	cause := errors.New("failed to connect to user=someone host=db.internal.example.test")
	store.readErr = cause
	logs := &acmeTestLog{}
	o := acmeTestOptions(ca, store)
	o.Logger = slog.New(slog.NewTextHandler(logs, nil))
	m := acmeTestManager(t, o)
	if _, err := m.load(t.Context()); !errors.Is(err, cause) {
		t.Errorf("load = %v, want it to wrap the cause", err)
	}
	stop := acmeTestRun(t, m)
	acmeTestEventually(t, "the logged failure", func() bool { return strings.Contains(logs.String(), "reading the certificate failed") })
	stop()
	if strings.Contains(logs.String(), "db.internal") {
		t.Errorf("the logs repeat the database error:\n%s", logs)
	}
	if n := ca.orderCount(); n != 0 {
		t.Errorf("%d orders while the store cannot be read, want 0", n)
	}
}

func TestRenewal(t *testing.T) {
	ca, store := newACMETestCA(t), newACMETestStore()
	var now atomic.Pointer[time.Time]
	now.Store(new(time.Now()))
	clock := func() time.Time { return *now.Load() }
	ca.now = clock
	o := acmeTestOptions(ca, store)
	o.Clock = clock
	m := acmeTestManager(t, o)
	m.pollEvery = time.Millisecond
	acmeTestRun(t, m)
	first := acmeTestServed(t, m)

	now.Store(new(first.Leaf.NotAfter.Add(-DefaultRenewBefore - time.Hour)))
	acmeTestPolls(t, store, 5)
	if n := ca.orderCount(); n != 1 {
		t.Fatalf("%d orders before the renewal window, want 1", n)
	}

	now.Store(new(first.Leaf.NotAfter.Add(-DefaultRenewBefore + time.Hour)))
	acmeTestEventually(t, "the renewed certificate", func() bool {
		return !bytes.Equal(acmeTestServed(t, m).Certificate[0], first.Certificate[0])
	})
	acmeTestPolls(t, store, 5)
	if orders, accounts := ca.orderCount(), ca.accountCount(); orders != 2 || accounts != 1 {
		t.Errorf("%d orders and %d accounts, want 2 and 1", orders, accounts)
	}
}

// TestShortLivedCertificateIsNotRenewedAtOnce checks the renewal window of a
// certificate that lives less than RenewBefore.
func TestShortLivedCertificateIsNotRenewedAtOnce(t *testing.T) {
	ca, store := newACMETestCA(t), newACMETestStore()
	ca.lifetime = 6 * 24 * time.Hour
	m := acmeTestManager(t, acmeTestOptions(ca, store))
	if err := m.renew(t.Context()); err != nil {
		t.Fatal(err)
	}
	if due, err := m.load(t.Context()); err != nil || due {
		t.Fatalf("a new 6 day certificate: due = %v, %v", due, err)
	}
	leaf := acmeTestServed(t, m).Leaf
	m.now = func() time.Time { return leaf.NotAfter.Add(-24 * time.Hour) }
	if due, err := m.load(t.Context()); err != nil || !due {
		t.Fatalf("a day before expiry: due = %v, %v", due, err)
	}
}

func TestCleanupRunsWhenIssuanceFails(t *testing.T) {
	tests := []struct {
		name  string
		setup func(ca *acmeTestCA, o *Options, cancel context.CancelFunc)
		want  string // in the error
	}{
		{
			name:  "Accept fails",
			setup: func(ca *acmeTestCA, _ *Options, _ context.CancelFunc) { ca.refuseChallenges.Store(true) },
			want:  "accept the challenge",
		},
		{
			name: "propagation fails",
			setup: func(_ *acmeTestCA, o *Options, _ context.CancelFunc) {
				o.WaitPropagation = func(context.Context, string, string) error { return errors.New("not visible") }
			},
			want: "not visible",
		},
		{
			name: "canceled while waiting",
			setup: func(_ *acmeTestCA, o *Options, cancel context.CancelFunc) {
				o.WaitPropagation = func(ctx context.Context, _, _ string) error {
					cancel()
					<-ctx.Done()
					return ctx.Err()
				}
			},
			want: "context canceled",
		},
		{
			name: "validation fails",
			setup: func(_ *acmeTestCA, o *Options, _ context.CancelFunc) {
				// The record disappears before the authority looks for it.
				dns := o.Provider.(*acmeTestDNS)
				o.WaitPropagation = func(_ context.Context, fqdn, _ string) error {
					dns.mu.Lock()
					defer dns.mu.Unlock()
					delete(dns.records, fqdn)
					return nil
				}
			},
			want: "validate",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ca, store := newACMETestCA(t), newACMETestStore()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			o := acmeTestOptions(ca, store)
			tt.setup(ca, &o, cancel)
			err := acmeTestManager(t, o).renew(ctx)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("renew = %v, want an error with %q", err, tt.want)
			}
			presented, cleaned := ca.dns.calls()
			if len(presented) != 1 || !slices.Equal(cleaned, presented) {
				t.Errorf("presented %q, cleaned %q", presented, cleaned)
			}
			if !slices.Equal(ca.dns.cleanupErr, []error{nil}) {
				t.Errorf("cleanup contexts: %v, want a live one", ca.dns.cleanupErr)
			}
			if store.locked {
				t.Error("the renewal lock is still held")
			}
			if _, err := store.EdgeCertificate(t.Context(), acmeTestName); !errors.Is(err, db.ErrNotFound) {
				t.Errorf("a certificate was stored: %v", err)
			}
		})
	}
}

func TestFailedIssuanceIsRetriedWithBackoff(t *testing.T) {
	ca, store := newACMETestCA(t), newACMETestStore()
	ca.refuseChallenges.Store(true)
	logs := &acmeTestLog{}
	o := acmeTestOptions(ca, store)
	o.Logger = slog.New(slog.NewTextHandler(logs, nil))
	m := acmeTestManager(t, o)
	if m.minRetry != time.Minute || m.maxRetry != time.Hour {
		t.Errorf("retry pauses %v to %v, want 1m to 1h", m.minRetry, m.maxRetry)
	}
	m.minRetry, m.maxRetry = time.Millisecond, 5*time.Millisecond
	acmeTestRun(t, m)
	acmeTestEventually(t, "the capped pause", func() bool { return strings.Count(logs.String(), "retry_in=5ms") >= 2 })
	var pauses []string
	for line := range strings.SplitSeq(logs.String(), "\n") {
		if _, rest, ok := strings.Cut(line, "retry_in="); ok {
			pause, _, _ := strings.Cut(rest, " ")
			pauses = append(pauses, pause)
		}
	}
	if want := []string{"1ms", "2ms", "4ms", "5ms"}; !slices.Equal(pauses[:4], want) {
		t.Errorf("pauses = %q, want %q", pauses[:4], want)
	}
	ca.refuseChallenges.Store(false)
	acmeTestServed(t, m)
}

func TestAccountIsRegisteredAgainWhenTheAuthorityForgotIt(t *testing.T) {
	ca, store := newACMETestCA(t), newACMETestStore()
	m := acmeTestManager(t, acmeTestOptions(ca, store))
	if err := m.renew(t.Context()); err != nil {
		t.Fatal(err)
	}
	before, err := store.ACMEAccount(t.Context(), ca.url+"/directory")
	if err != nil {
		t.Fatal(err)
	}
	ca.forgetAccounts()
	m.now = func() time.Time { return time.Now().Add(80 * 24 * time.Hour) }
	ca.now = m.now
	if err := m.renew(t.Context()); err != nil {
		t.Fatal(err)
	}
	after, err := store.ACMEAccount(t.Context(), ca.url+"/directory")
	if err != nil {
		t.Fatal(err)
	}
	if after.URI == before.URI || !bytes.Equal(after.KeyPEM, before.KeyPEM) {
		t.Errorf("account %s then %s; want a new URL for the same key", before.URI, after.URI)
	}
}

func TestGetCertificateBySNI(t *testing.T) {
	ca, store := newACMETestCA(t), newACMETestStore()
	m := acmeTestManager(t, acmeTestOptions(ca, store))
	if cert, err := m.GetCertificate(&tls.ClientHelloInfo{ServerName: "a.on.example.test"}); cert != nil || err == nil || err.Error() != "edge: no certificate yet" {
		t.Fatalf("without a certificate: %v, %v", cert, err)
	}
	if err := m.renew(t.Context()); err != nil {
		t.Fatal(err)
	}
	served := acmeTestServed(t, m)
	tests := []struct {
		name    string
		sni     string
		covered bool // whether a client accepts the certificate for it
	}{
		{"wildcard", "my-app-3000.on.example.test", true},
		{"wildcard, uppercase", "MY-APP-3000.on.example.test", true},
		{"API host", "api.example.test", true},
		{"two labels under the wildcard", "a.b.on.example.test", false},
		{"the wildcard's parent", "on.example.test", false},
		{"another domain", "example.com", false},
		{"no SNI", "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cert, err := m.GetCertificate(&tls.ClientHelloInfo{ServerName: tt.sni})
			if err != nil || cert != served {
				t.Fatalf("GetCertificate = %p, %v, want the loaded certificate", cert, err)
			}
			if covered := cert.Leaf.VerifyHostname(tt.sni) == nil; covered != tt.covered {
				t.Errorf("covers %q = %v, want %v", tt.sni, covered, tt.covered)
			}
		})
	}
}

func TestNoKeyMaterialInLogs(t *testing.T) {
	ca, store := newACMETestCA(t), newACMETestStore()
	ca.refuseChallenges.Store(true)
	logs := &acmeTestLog{}
	o := acmeTestOptions(ca, store)
	o.Logger = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	m := acmeTestManager(t, o)
	m.minRetry, m.maxRetry, m.pollEvery = time.Millisecond, time.Millisecond, time.Millisecond
	stop := acmeTestRun(t, m)
	acmeTestEventually(t, "a logged failure", func() bool { return strings.Contains(logs.String(), "obtaining a certificate failed") })
	ca.refuseChallenges.Store(false)
	acmeTestServed(t, m)
	acmeTestEventually(t, "the success log", func() bool { return strings.Contains(logs.String(), "serving certificate") })

	// A stored pair that does not load is logged too.
	cert, err := store.EdgeCertificate(t.Context(), acmeTestName)
	if err != nil {
		t.Fatal(err)
	}
	account, err := store.ACMEAccount(t.Context(), ca.url+"/directory")
	if err != nil {
		t.Fatal(err)
	}
	broken := cert
	broken.KeyPEM = account.KeyPEM // does not match the certificate
	ca.refuseChallenges.Store(true)
	if err := store.PutEdgeCertificate(t.Context(), broken); err != nil {
		t.Fatal(err)
	}
	acmeTestEventually(t, "the unusable log", func() bool { return strings.Contains(logs.String(), "unusable") })
	stop()

	output := logs.String()
	if strings.Contains(output, "PRIVATE KEY") {
		t.Error("the logs contain a PEM private key")
	}
	for what, keyPEM := range map[string][]byte{"account key": account.KeyPEM, "certificate key": cert.KeyPEM} {
		block, _ := pem.Decode(keyPEM)
		if block == nil {
			t.Fatalf("%s is not PEM", what)
		}
		// The last bytes hold key material, unlike the common PKCS#8 header.
		tail := base64.StdEncoding.EncodeToString(block.Bytes[len(block.Bytes)-30:])
		if strings.Contains(output, tail) || strings.Contains(output, string(block.Bytes[len(block.Bytes)-30:])) {
			t.Errorf("the logs contain the %s", what)
		}
	}
}

func TestCertificateNames(t *testing.T) {
	tests := []struct {
		in, want []string
	}{
		{[]string{"*.on.example.test"}, []string{"*.on.example.test"}},
		{[]string{"api.example.test", "*.on.example.test"}, []string{"*.on.example.test", "api.example.test"}},
		{[]string{"*.on.example.test", "api.on.example.test"}, []string{"*.on.example.test"}},
		{[]string{"*.on.example.test", "on.example.test"}, []string{"*.on.example.test", "on.example.test"}},
		{[]string{"*.on.example.test", "a.b.on.example.test"}, []string{"*.on.example.test", "a.b.on.example.test"}},
		{[]string{"API.example.test.", "api.example.test", ""}, []string{"api.example.test"}},
	}
	for _, tt := range tests {
		if got := certificateNames(tt.in); !slices.Equal(got, tt.want) {
			t.Errorf("certificateNames(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

func TestNewRefusesIncompleteOptions(t *testing.T) {
	ca := newACMETestCA(t)
	tests := []struct {
		name   string
		change func(*Options)
	}{
		{"no store", func(o *Options) { o.Store = nil }},
		{"no directory", func(o *Options) { o.Directory = "" }},
		{"no provider", func(o *Options) { o.Provider = nil }},
		{"no propagation check", func(o *Options) { o.WaitPropagation = nil }},
		{"no names", func(o *Options) { o.Names = []string{""} }},
		{"negative window", func(o *Options) { o.RenewBefore = -time.Second }},
		{"missing CA file", func(o *Options) { o.CAFile = o.CAFile + ".missing" }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := acmeTestOptions(ca, newACMETestStore())
			tt.change(&o)
			if _, err := New(o); err == nil {
				t.Error("New accepted the options")
			}
		})
	}
}
