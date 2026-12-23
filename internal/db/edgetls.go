package db

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// EdgeCertificatesChannel is the notification channel announcing a stored edge
// certificate. The payload is its name.
const EdgeCertificatesChannel = "bbraft_edge_certs"

// The sealed columns of the edge's TLS tables, named in each value's binding.
const (
	acmeAccountKeyField     = "acme_account_key"
	edgeCertificateKeyField = "edge_certificate_key"
)

// installAAD builds the additional data binding a sealed value to a row that
// belongs to the install rather than to an account. Its keys differ from
// [aad]'s, so neither kind of value opens as the other.
func installAAD(field, name string) []byte {
	return fmt.Appendf(nil, `{"field":%q,"install":%q}`, field, name)
}

// SealInstallSecret encrypts a secret of the install for at-rest storage, bound
// to the column (field) and row (name) it is stored in.
func (s *Store) SealInstallSecret(field, name string, plaintext []byte) ([]byte, error) {
	if s.env.gcm == nil {
		return nil, errStoreNotMigrated
	}
	sealed, err := s.env.seal(plaintext, installAAD(field, name))
	if err != nil {
		return nil, fmt.Errorf("db: seal %s: %w", field, err)
	}
	return sealed, nil
}

// OpenInstallSecret decrypts a value made by [Store.SealInstallSecret] for the
// same field and name, and fails for any other.
func (s *Store) OpenInstallSecret(field, name string, sealed []byte) ([]byte, error) {
	if s.env.gcm == nil {
		return nil, errStoreNotMigrated
	}
	plain, err := s.env.open(sealed, installAAD(field, name))
	if err != nil {
		return nil, fmt.Errorf("db: open %s: %w", field, err)
	}
	return plain, nil
}

// ACMEAccount is the account the install holds with one ACME directory.
type ACMEAccount struct {
	// DirectoryURL identifies the certificate authority.
	DirectoryURL string
	// KeyPEM is the account's private key. It is a secret: stored sealed,
	// never logged.
	KeyPEM []byte
	// URI is the account's URL at the authority.
	URI string
}

// ACMEAccount returns the account stored for directoryURL, or [ErrNotFound].
func (s *Store) ACMEAccount(ctx context.Context, directoryURL string) (ACMEAccount, error) {
	account := ACMEAccount{DirectoryURL: directoryURL}
	var sealed []byte
	err := s.pool.QueryRow(ctx,
		`SELECT key_sealed, account_uri FROM acme_accounts WHERE directory_url = $1`,
		directoryURL).Scan(&sealed, &account.URI)
	if err != nil {
		return ACMEAccount{}, errNoRows("select acme account", err)
	}
	account.KeyPEM, err = s.OpenInstallSecret(acmeAccountKeyField, directoryURL, sealed)
	if err != nil {
		return ACMEAccount{}, err
	}
	return account, nil
}

// PutACMEAccount stores the account of a directory, replacing any earlier one.
func (s *Store) PutACMEAccount(ctx context.Context, account ACMEAccount) error {
	if account.DirectoryURL == "" || len(account.KeyPEM) == 0 || account.URI == "" {
		return errors.New("db: an acme account needs a directory URL, a key and an account URI")
	}
	sealed, err := s.SealInstallSecret(acmeAccountKeyField, account.DirectoryURL, account.KeyPEM)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, `
		INSERT INTO acme_accounts (directory_url, key_sealed, account_uri) VALUES ($1, $2, $3)
		ON CONFLICT (directory_url) DO UPDATE
		SET key_sealed = EXCLUDED.key_sealed, account_uri = EXCLUDED.account_uri`,
		account.DirectoryURL, sealed, account.URI)
	if err != nil {
		return fmtError("upsert acme account", err)
	}
	return nil
}

// EdgeCertificate is one issued certificate of the edge.
type EdgeCertificate struct {
	// Name is the sorted, comma-joined list of the certificate's DNS names.
	Name string
	// ChainPEM is the certificate chain, leaf first.
	ChainPEM string
	// KeyPEM is the certificate's private key. It is a secret: stored sealed,
	// never logged.
	KeyPEM []byte
	// NotAfter is when the leaf expires.
	NotAfter time.Time
	// IssuedAt is when the certificate was obtained.
	IssuedAt time.Time
}

// EdgeCertificate returns the certificate stored under name, or [ErrNotFound].
func (s *Store) EdgeCertificate(ctx context.Context, name string) (EdgeCertificate, error) {
	cert := EdgeCertificate{Name: name}
	var sealed []byte
	err := s.pool.QueryRow(ctx,
		`SELECT chain_pem, key_sealed, not_after, issued_at FROM edge_certificates WHERE name = $1`,
		name).Scan(&cert.ChainPEM, &sealed, &cert.NotAfter, &cert.IssuedAt)
	if err != nil {
		return EdgeCertificate{}, errNoRows("select edge certificate", err)
	}
	cert.KeyPEM, err = s.OpenInstallSecret(edgeCertificateKeyField, name, sealed)
	if err != nil {
		return EdgeCertificate{}, err
	}
	return cert, nil
}

// PutEdgeCertificate stores a certificate, replacing the one of the same name,
// and announces it on [EdgeCertificatesChannel] when the write commits.
func (s *Store) PutEdgeCertificate(ctx context.Context, cert EdgeCertificate) error {
	if cert.Name == "" || cert.ChainPEM == "" || len(cert.KeyPEM) == 0 || cert.NotAfter.IsZero() || cert.IssuedAt.IsZero() {
		return errors.New("db: an edge certificate needs a name, a chain, a key and its dates")
	}
	sealed, err := s.SealInstallSecret(edgeCertificateKeyField, cert.Name, cert.KeyPEM)
	if err != nil {
		return err
	}
	return s.runTx(ctx, "put edge certificate", func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO edge_certificates (name, chain_pem, key_sealed, not_after, issued_at)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (name) DO UPDATE
			SET chain_pem = EXCLUDED.chain_pem, key_sealed = EXCLUDED.key_sealed,
			    not_after = EXCLUDED.not_after, issued_at = EXCLUDED.issued_at, updated_at = now()`,
			cert.Name, cert.ChainPEM, sealed, cert.NotAfter, cert.IssuedAt)
		if err != nil {
			return fmtError("upsert edge certificate", err)
		}
		if _, err := tx.Exec(ctx, `SELECT pg_notify($1, $2)`, EdgeCertificatesChannel, cert.Name); err != nil {
			return fmtError("notify edge certificate", err)
		}
		return nil
	})
}

// edgeCertificateLockKey is the advisory lock of certificate renewal. The
// schema is part of it, so installs sharing a database do not block each other.
const edgeCertificateLockKey = `hashtextextended('bbraft-edge-certs:' || current_schema(), 0)`

// TryLockEdgeCertificates makes the caller the only renewer of the install's
// certificates, without waiting: locked is false when another process already
// is. The lock is a session advisory lock on a dedicated connection, so it also
// ends if this process dies. release must be called when locked is true.
func (s *Store) TryLockEdgeCertificates(ctx context.Context) (release func(), locked bool, err error) {
	conn, err := pgx.ConnectConfig(ctx, s.pool.Config().ConnConfig)
	if err != nil {
		// Not wrapped: connection errors can echo the connection string.
		return nil, false, errors.New("db: edge certificate lock: connect failed")
	}
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(`+edgeCertificateLockKey+`)`).Scan(&locked); err != nil {
		closeConn(conn)
		return nil, false, fmtError("edge certificate lock", err)
	}
	if !locked {
		closeConn(conn)
		return nil, false, nil
	}
	return func() {
		// Unlock explicitly: closing returns before the server has ended the
		// session, and the next renewer must not find the lock still held.
		ctx, cancel := context.WithTimeout(context.Background(), listenerCloseTimeout)
		defer cancel()
		_, _ = conn.Exec(ctx, `SELECT pg_advisory_unlock(`+edgeCertificateLockKey+`)`) // closing the connection releases it too
		closeConn(conn)
	}, true, nil
}

// ListenEdgeCertificates holds one dedicated connection LISTENing on
// [EdgeCertificatesChannel]. It calls listening once the subscription is in
// effect, then changed with the name of each stored certificate. It blocks
// until ctx ends or the connection fails and always returns a non-nil error.
func (s *Store) ListenEdgeCertificates(ctx context.Context, listening func(), changed func(name string)) error {
	conn, err := pgx.ConnectConfig(ctx, s.pool.Config().ConnConfig)
	if err != nil {
		return errors.New("db: listen edge certificates: connect failed")
	}
	defer closeConn(conn)
	if _, err := conn.Exec(ctx, "LISTEN "+EdgeCertificatesChannel); err != nil {
		return fmtError("listen edge certificates", err)
	}
	listening()
	for {
		notification, err := conn.WaitForNotification(ctx)
		if err != nil {
			return fmtError("edge certificate notification", err)
		}
		changed(notification.Payload)
	}
}
