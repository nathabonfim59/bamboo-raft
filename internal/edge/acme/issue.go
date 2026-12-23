package acme

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"slices"
	"strings"

	"golang.org/x/crypto/acme"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// challengeDNS01 is the ACME name of the DNS challenge.
const challengeDNS01 = "dns-01"

// accountMissing is the problem an authority reports for a key it has no
// account for, for instance after it lost its data.
const accountMissing = "urn:ietf:params:acme:error:accountDoesNotExist"

// issue orders a certificate for the manager's names and returns it ready to be
// stored.
func (m *Manager) issue(ctx context.Context) (db.EdgeCertificate, error) {
	var none db.EdgeCertificate
	client, account, err := m.account(ctx)
	if err != nil {
		return none, err
	}
	order, err := client.AuthorizeOrder(ctx, acme.DomainIDs(m.names...))
	if problem, ok := errors.AsType[*acme.Error](err); ok && problem.ProblemType == accountMissing {
		if err := m.register(ctx, client, account); err != nil {
			return none, err
		}
		order, err = client.AuthorizeOrder(ctx, acme.DomainIDs(m.names...))
	}
	if err != nil {
		return none, fmt.Errorf("acme: new order: %w", err)
	}
	// One at a time: a wildcard and its parent name share a record name.
	for _, url := range order.AuthzURLs {
		if err := m.authorize(ctx, client, url); err != nil {
			return none, err
		}
	}
	order, err = client.WaitOrder(ctx, order.URI)
	if err != nil {
		return none, fmt.Errorf("acme: wait for the order: %w", err)
	}

	key, keyPEM, err := newKey()
	if err != nil {
		return none, err
	}
	csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{DNSNames: m.names}, key)
	if err != nil {
		return none, fmt.Errorf("acme: certificate request: %w", err)
	}
	chain, _, err := client.CreateCertFromOrder(ctx, order, csr, true)
	if err != nil {
		return none, fmt.Errorf("acme: finalize the order: %w", err)
	}
	var chainPEM []byte
	for _, der := range chain {
		chainPEM = append(chainPEM, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)
	}
	// Refuse what could not be served: a certificate for another key or
	// without one of the names.
	pair, err := tls.X509KeyPair(chainPEM, keyPEM)
	if err != nil {
		return none, fmt.Errorf("acme: issued certificate: %w", err)
	}
	for _, name := range m.names {
		if !slices.Contains(pair.Leaf.DNSNames, name) {
			return none, fmt.Errorf("acme: the issued certificate does not name %s", name)
		}
	}
	return db.EdgeCertificate{
		Name:     m.name,
		ChainPEM: string(chainPEM),
		KeyPEM:   keyPEM,
		NotAfter: pair.Leaf.NotAfter,
		IssuedAt: m.now(),
	}, nil
}

// account returns a client signing as the install's account with the
// directory, registering one the first time. Callers hold the renewal lock, so
// only one account gets created.
func (m *Manager) account(ctx context.Context) (*acme.Client, db.ACMEAccount, error) {
	client := &acme.Client{DirectoryURL: m.directory, HTTPClient: m.client, UserAgent: "bbraft-edge"}
	stored, err := m.store.ACMEAccount(ctx, m.directory)
	switch {
	case err == nil:
		key, err := parseKey(stored.KeyPEM)
		if err != nil {
			return nil, stored, err
		}
		client.Key = key
		client.KID = acme.KeyID(stored.URI)
		return client, stored, nil
	case errors.Is(err, db.ErrNotFound):
		key, keyPEM, err := newKey()
		if err != nil {
			return nil, stored, err
		}
		client.Key = key
		account := db.ACMEAccount{DirectoryURL: m.directory, KeyPEM: keyPEM}
		return client, account, m.register(ctx, client, account)
	default:
		return nil, stored, &storeError{"reading the account", err}
	}
}

// register creates the account of client's key, or finds it, and stores it.
// Using the authority means accepting its terms of service.
func (m *Manager) register(ctx context.Context, client *acme.Client, account db.ACMEAccount) error {
	request := &acme.Account{}
	if m.email != "" {
		request.Contact = []string{"mailto:" + m.email}
	}
	registered, err := client.Register(ctx, request, acme.AcceptTOS)
	switch {
	case err == nil:
		account.URI = registered.URI
	case errors.Is(err, acme.ErrAccountAlreadyExists):
		account.URI = string(client.KID)
	default:
		return fmt.Errorf("acme: register account: %w", err)
	}
	if err := m.store.PutACMEAccount(ctx, account); err != nil {
		return &storeError{"saving the account", err}
	}
	return nil
}

// authorize proves control of one name of an order by DNS-01. The record it
// publishes is removed before it returns, whatever the outcome.
func (m *Manager) authorize(ctx context.Context, client *acme.Client, url string) error {
	authz, err := client.GetAuthorization(ctx, url)
	if err != nil {
		return fmt.Errorf("acme: authorization: %w", err)
	}
	if authz.Status == acme.StatusValid {
		return nil
	}
	name := authz.Identifier.Value
	i := slices.IndexFunc(authz.Challenges, func(c *acme.Challenge) bool { return c.Type == challengeDNS01 })
	if i < 0 {
		return fmt.Errorf("acme: no %s challenge is offered for %s", challengeDNS01, name)
	}
	challenge := authz.Challenges[i]
	value, err := client.DNS01ChallengeRecord(challenge.Token)
	if err != nil {
		return fmt.Errorf("acme: challenge record for %s: %w", name, err)
	}
	fqdn := "_acme-challenge." + strings.TrimPrefix(name, "*.")
	cleanup, err := m.provider.Present(ctx, fqdn, value)
	if cleanup != nil {
		defer m.cleanUp(ctx, fqdn, cleanup)
	}
	if err != nil {
		return fmt.Errorf("acme: publish %s: %w", fqdn, err)
	}
	if err := m.propagated(ctx, fqdn, value); err != nil {
		return fmt.Errorf("acme: wait for %s: %w", fqdn, err)
	}
	if _, err := client.Accept(ctx, challenge); err != nil {
		return fmt.Errorf("acme: accept the challenge for %s: %w", name, err)
	}
	if _, err := client.WaitAuthorization(ctx, url); err != nil {
		return fmt.Errorf("acme: validate %s: %w", name, err)
	}
	return nil
}

// cleanUp removes a challenge record, also when ctx has already ended.
func (m *Manager) cleanUp(ctx context.Context, fqdn string, cleanup func(context.Context) error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	if err := cleanup(ctx); err != nil {
		m.logger.Warn("edge: removing a challenge record failed", "record", fqdn, "error", err)
	}
}

// newKey makes an ECDSA P-256 key and its PEM encoding.
func newKey() (*ecdsa.PrivateKey, []byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, fmt.Errorf("acme: generate key: %w", err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, nil, fmt.Errorf("acme: encode key: %w", err)
	}
	return key, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), nil
}

// parseKey reads a key written by newKey. Its errors carry nothing of the
// input.
func parseKey(keyPEM []byte) (crypto.Signer, error) {
	block, _ := pem.Decode(keyPEM)
	if block == nil {
		return nil, errors.New("acme: the stored account key is not PEM")
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, errors.New("acme: the stored account key does not parse")
	}
	key, ok := parsed.(*ecdsa.PrivateKey)
	if !ok {
		return nil, errors.New("acme: the stored account key is not an ECDSA key")
	}
	return key, nil
}
