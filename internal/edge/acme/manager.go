// Package acme obtains and renews the edge's certificate from an ACME
// certificate authority, proving control of the names with DNS-01 challenges.
//
// Every edge instance runs a [Manager] over the same database. The certificate
// lives there, with its private key sealed; whichever instance takes the
// renewal lock orders a new one, and the others load it when it is announced.
//
// Private keys are never logged and never put in errors.
package acme

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// DNSProvider publishes the TXT records of DNS-01 challenges.
type DNSProvider interface {
	// Present creates a TXT record fqdn with value, next to any other value
	// of the same name, and returns the function that removes it.
	Present(ctx context.Context, fqdn, value string) (cleanup func(context.Context) error, err error)
}

// Store keeps the ACME account and the certificate. *db.Store satisfies it; the
// methods are documented there.
type Store interface {
	ACMEAccount(ctx context.Context, directoryURL string) (db.ACMEAccount, error)
	PutACMEAccount(ctx context.Context, account db.ACMEAccount) error
	EdgeCertificate(ctx context.Context, name string) (db.EdgeCertificate, error)
	PutEdgeCertificate(ctx context.Context, cert db.EdgeCertificate) error
	TryLockEdgeCertificates(ctx context.Context) (release func(), locked bool, err error)
	ListenEdgeCertificates(ctx context.Context, listening func(), changed func(name string)) error
}

// DefaultRenewBefore is how long before its expiry a certificate is renewed.
const DefaultRenewBefore = 30 * 24 * time.Hour

// ErrNoCertificate is what a TLS handshake gets before the first certificate
// has been loaded or issued.
var ErrNoCertificate = errors.New("edge: no certificate yet")

// storeError is a failed [Store] call. Its message leaves the cause out of the
// logs, because database errors can carry connection details.
type storeError struct {
	op    string
	cause error
}

func (e *storeError) Error() string { return "acme: " + e.op + " failed" }

func (e *storeError) Unwrap() error { return e.cause }

// Timings of a [Manager].
const (
	defaultPollInterval = time.Minute      // reload without a notification
	defaultMinRetry     = time.Minute      // after the first failed issuance
	defaultMaxRetry     = time.Hour        // the longest pause between attempts
	issueTimeout        = 10 * time.Minute // one whole issuance
	storeTimeout        = 30 * time.Second // saving an issued certificate
	cleanupTimeout      = 30 * time.Second // removing one challenge record
	requestTimeout      = 30 * time.Second // one request to the authority
	listenRetry         = 5 * time.Second  // after losing the subscription
)

// Options configure [New].
type Options struct {
	// Store keeps the account and the certificate. Required.
	Store Store
	// Directory is the URL of the authority's ACME directory. Required.
	Directory string
	// Email is the contact address of the account.
	Email string
	// CAFile is a PEM file of roots trusted, besides the system's, for the
	// ACME server itself, such as a test authority's.
	CAFile string
	// Provider publishes the challenge records. Required.
	Provider DNSProvider
	// WaitPropagation blocks until the authority can be expected to see the
	// TXT record fqdn with value. Required.
	WaitPropagation func(ctx context.Context, fqdn, value string) error
	// Names are the DNS names of the certificate, such as *.on.example.com. A
	// name that a wildcard among them already covers is left out. Required.
	Names []string
	// RenewBefore is how long before expiry the certificate is renewed, at
	// most a third of its lifetime. Zero is [DefaultRenewBefore].
	RenewBefore time.Duration
	// Logger receives operational logs. Nil discards them.
	Logger *slog.Logger
	// Clock tells whether a certificate is due for renewal. Nil is
	// [time.Now].
	Clock func() time.Time
}

// Manager keeps one certificate for a fixed set of names current.
type Manager struct {
	store       Store
	directory   string
	email       string
	provider    DNSProvider
	propagated  func(ctx context.Context, fqdn, value string) error
	names       []string // sorted, without redundant names
	name        string   // the certificate's key in the store
	renewBefore time.Duration
	logger      *slog.Logger
	now         func() time.Time
	client      *http.Client

	pollEvery time.Duration
	minRetry  time.Duration
	maxRetry  time.Duration

	current atomic.Pointer[tls.Certificate]
}

// New returns a Manager. It reads Options.CAFile and does no other I/O; call
// [Manager.Run] to load or obtain the certificate.
func New(o Options) (*Manager, error) {
	names := certificateNames(o.Names)
	switch {
	case o.Store == nil:
		return nil, errors.New("acme: a store is required")
	case o.Directory == "":
		return nil, errors.New("acme: a directory URL is required")
	case o.Provider == nil:
		return nil, errors.New("acme: a DNS provider is required")
	case o.WaitPropagation == nil:
		return nil, errors.New("acme: a propagation check is required")
	case len(names) == 0:
		return nil, errors.New("acme: at least one name is required")
	case o.RenewBefore < 0:
		return nil, errors.New("acme: the renewal window must not be negative")
	}
	client, err := httpClient(o.CAFile)
	if err != nil {
		return nil, err
	}
	m := &Manager{
		store:       o.Store,
		directory:   o.Directory,
		email:       o.Email,
		provider:    o.Provider,
		propagated:  o.WaitPropagation,
		names:       names,
		name:        strings.Join(names, ","),
		renewBefore: o.RenewBefore,
		logger:      o.Logger,
		now:         o.Clock,
		client:      client,
		pollEvery:   defaultPollInterval,
		minRetry:    defaultMinRetry,
		maxRetry:    defaultMaxRetry,
	}
	if m.renewBefore == 0 {
		m.renewBefore = DefaultRenewBefore
	}
	if m.logger == nil {
		m.logger = slog.New(slog.DiscardHandler)
	}
	if m.now == nil {
		m.now = time.Now
	}
	return m, nil
}

// certificateNames lowercases, sorts and deduplicates names, and drops those a
// wildcard in the list already covers: authorities refuse such an order.
func certificateNames(names []string) []string {
	var all []string
	for _, name := range names {
		if name = strings.ToLower(strings.TrimSuffix(name, ".")); name != "" {
			all = append(all, name)
		}
	}
	slices.Sort(all)
	all = slices.Compact(all)
	var kept []string
	for _, name := range all {
		label, parent, ok := strings.Cut(name, ".")
		if ok && label != "*" && slices.Contains(all, "*."+parent) {
			continue
		}
		kept = append(kept, name)
	}
	return kept
}

// httpClient returns the client for the ACME server, trusting the certificates
// of caFile besides the system's roots.
func httpClient(caFile string) (*http.Client, error) {
	if caFile == "" {
		return &http.Client{Timeout: requestTimeout}, nil
	}
	pem, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("acme: CA file: %w", err)
	}
	roots, err := x509.SystemCertPool()
	if err != nil {
		roots = x509.NewCertPool()
	}
	if !roots.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("acme: CA file %s has no certificates", caFile)
	}
	transport := &http.Transport{
		Proxy:             http.ProxyFromEnvironment,
		TLSClientConfig:   &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
		ForceAttemptHTTP2: true,
	}
	return &http.Client{Transport: transport, Timeout: requestTimeout}, nil
}

// GetCertificate is the manager's [tls.Config.GetCertificate]. There is one
// certificate for every name, so it is returned whatever the handshake asks
// for: a client that wanted another name rejects it. Before a certificate is
// available it returns [ErrNoCertificate].
func (m *Manager) GetCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	if cert := m.current.Load(); cert != nil {
		return cert, nil
	}
	return nil, ErrNoCertificate
}

// Run loads the stored certificate, obtains one when there is none or it is
// due for renewal, and follows the renewals of other instances until ctx ends.
// Failures are logged and retried with a growing pause; Run only returns nil.
func (m *Manager) Run(ctx context.Context) error {
	changed := make(chan struct{}, 1)
	var listener sync.WaitGroup
	listener.Go(func() { m.listen(ctx, changed) })
	defer listener.Wait()
	defer m.client.CloseIdleConnections()

	var (
		backoff time.Duration
		retryAt time.Time // no attempt to obtain a certificate before this
	)
	for {
		due, err := m.load(ctx)
		switch {
		case ctx.Err() != nil:
			return nil
		case err != nil:
			m.logger.Warn("edge: reading the certificate failed", "names", m.name, "error", err)
		case due && !time.Now().Before(retryAt):
			err := m.renew(ctx)
			switch {
			case ctx.Err() != nil:
				return nil
			case err != nil:
				backoff = min(max(2*backoff, m.minRetry), m.maxRetry)
				retryAt = time.Now().Add(backoff)
				m.logger.Error("edge: obtaining a certificate failed", "names", m.name, "retry_in", backoff, "error", err)
			default:
				backoff, retryAt = 0, time.Time{}
			}
		}
		wait := m.pollEvery
		if until := time.Until(retryAt); until > 0 {
			wait = min(wait, until)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-changed:
		case <-time.After(wait):
		}
	}
}

// listen signals changed whenever the stored certificate may have changed. A
// lost subscription is retried; Run's polling covers the gap.
func (m *Manager) listen(ctx context.Context, changed chan<- struct{}) {
	wake := func() {
		select {
		case changed <- struct{}{}:
		default:
		}
	}
	for {
		// The error is not logged: database errors can carry connection
		// details.
		_ = m.store.ListenEdgeCertificates(ctx, wake, func(name string) {
			if name == m.name {
				wake()
			}
		})
		if ctx.Err() != nil {
			return
		}
		m.logger.Warn("edge: lost the certificate change subscription; retrying", "retry_in", listenRetry)
		select {
		case <-ctx.Done():
			return
		case <-time.After(listenRetry):
		}
	}
}

// load reads the stored certificate, starts serving it if it is new, and
// reports whether another one has to be obtained.
func (m *Manager) load(ctx context.Context) (due bool, err error) {
	stored, err := m.store.EdgeCertificate(ctx, m.name)
	if errors.Is(err, db.ErrNotFound) {
		return true, nil
	}
	if err != nil {
		return false, &storeError{"reading the certificate", err}
	}
	cert, err := tls.X509KeyPair([]byte(stored.ChainPEM), stored.KeyPEM)
	if err != nil {
		m.logger.Error("edge: the stored certificate is unusable", "names", m.name, "error", err)
		return true, nil
	}
	if old := m.current.Load(); old == nil || !bytes.Equal(old.Certificate[0], cert.Certificate[0]) {
		m.current.Store(&cert)
		m.logger.Info("edge: serving certificate", "names", m.name, "not_after", cert.Leaf.NotAfter)
	}
	return m.due(cert.Leaf), nil
}

// due reports whether leaf is within the renewal window. The window is capped
// at a third of the lifetime, so a short-lived certificate is not renewed the
// moment it arrives.
func (m *Manager) due(leaf *x509.Certificate) bool {
	window := min(m.renewBefore, leaf.NotAfter.Sub(leaf.NotBefore)/3)
	return !m.now().Before(leaf.NotAfter.Add(-window))
}

// renew obtains and stores a certificate if this instance gets the renewal
// lock. Without the lock another instance is at it, and its result arrives by
// notification or polling.
func (m *Manager) renew(ctx context.Context) error {
	release, locked, err := m.store.TryLockEdgeCertificates(ctx)
	if err != nil {
		return &storeError{"taking the renewal lock", err}
	}
	if !locked {
		return nil
	}
	defer release()
	// The previous holder of the lock may just have stored one.
	if due, err := m.load(ctx); err != nil || !due {
		return err
	}
	m.logger.Info("edge: ordering a certificate", "names", m.name)
	issueCtx, cancel := context.WithTimeout(ctx, issueTimeout)
	defer cancel()
	cert, err := m.issue(issueCtx)
	if err != nil {
		return err
	}
	// An issued certificate is saved even when the role is stopping: the
	// authority limits how often the same one can be ordered.
	saveCtx, cancelSave := context.WithTimeout(context.WithoutCancel(ctx), storeTimeout)
	defer cancelSave()
	if err := m.store.PutEdgeCertificate(saveCtx, cert); err != nil {
		return &storeError{"saving the certificate", err}
	}
	due, err := m.load(saveCtx)
	if err != nil {
		return err
	}
	if due {
		// Reported as a failure so that the next order waits.
		return errors.New("acme: the new certificate is already due for renewal; check the clock")
	}
	return nil
}
