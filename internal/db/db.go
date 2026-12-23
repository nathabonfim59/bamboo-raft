// Package db owns the control-plane PostgreSQL schema, the row models, the
// hand-written SQL over pgx/v5 and the durable job queue.
//
// Every Store method is a single database transaction: consumers compose
// atomic Store operations instead of holding a transaction open across RPCs,
// and lifecycle code never performs an RPC inside a SQL transaction. An
// operation that needs more atomicity becomes a new Store method, added by
// the owner of this package.
//
// Rows are owner-scoped everywhere: every method that reads or writes an
// owner-bearing row takes the owner explicitly, and a row owned by another
// account answers ErrNotFound. Sandbox env values are sensitive: they are
// stored for the guest but never included in errors, logs or [Sandbox.String].
package db

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"sync/atomic"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"

	"github.com/nathabonfim59/bamboo-raft/internal/quota"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// Store is the database facade. It is safe for concurrent use; the pool is
// shared and every method runs its own transaction.
type Store struct {
	pool    *pgxpool.Pool
	secrets Secrets
	env     sealedEnv // install data-key cipher, set by Migrate
	// quotas, when set, are the account quota profiles to enforce.
	quotas atomic.Pointer[quota.Profiles]
	// slugRand, when non-nil, is the entropy source for generated
	// subdomains instead of crypto/rand.Reader. It is a pointer atomically
	// swapped so tests can script draws without racing admission.
	slugRand atomic.Pointer[io.Reader]
	// sinkRetention is the log sink's retention in nanoseconds
	// ([Store.SetSinkRetention]); 0 when none is configured.
	sinkRetention atomic.Int64
	// aiProxy is the AI credentials proxy as delivery uses it
	// ([Store.SetAIProxy]); nil: proxy mode is off.
	aiProxy atomic.Pointer[aiProxyConfig]
	// allowPrivateCustomAPIs is -aiproxy.allow-private-custom-apis
	// ([Store.SetAllowPrivateCustomAPIs]): custom API base URLs may name private
	// networks.
	allowPrivateCustomAPIs atomic.Bool
}

// Open connects a pool for url (a Postgres keyword/value string or URL),
// verifies the connection and adopts the install secrets. The pool is tuned
// through URL parameters; defaults otherwise. A failure is a [*StartError].
func Open(ctx context.Context, url string, secrets Secrets) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		// pgx echoes the connection string in parse errors; it may carry
		// a password, so the cause is dropped, not wrapped.
		return nil, &StartError{reason: "invalid connection string"}
	}
	return OpenPool(ctx, cfg, secrets)
}

// OpenPool connects a pool from an explicit configuration and adopts the
// install secrets. Tests use it to point a pool at a private schema.
func OpenPool(ctx context.Context, cfg *pgxpool.Config, secrets Secrets) (*Store, error) {
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, connectError(fmt.Errorf("db: connect: %w", err))
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, connectError(fmt.Errorf("db: ping: %w", err))
	}
	return &Store{pool: pool, secrets: secrets}, nil
}

// Close releases the pool.
func (s *Store) Close() { s.pool.Close() }

// Pool exposes the underlying pool for tests and maintenance commands only;
// regular state changes go through Store methods.
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// Migrate applies the embedded goose migrations and then ensures the install
// data key exists (first start creates it wrapped by the master key; later
// starts reuse it, and a mismatched master key fails with
// [ErrMasterKeyMismatch]). It is idempotent and safe to run at every server
// start. A failure in the database is a [*StartError].
func (s *Store) Migrate(ctx context.Context) error {
	// goose globs *.sql at the root of the file system it is handed, so
	// hand it the migrations directory rather than the embed root.
	root, err := fs.Sub(migrationsFS, "migrations")
	if err != nil {
		return fmt.Errorf("db: migrations fs: %w", err)
	}
	if err := s.migrate(ctx, root); err != nil {
		return err
	}
	if err := s.ensureInstallKey(ctx); err != nil {
		if errors.Is(err, ErrMasterKeyMismatch) {
			return err
		}
		failure, _ := stepError("setting up the install key", err)
		return failure
	}
	return nil
}

// migrate applies the goose migrations at the root of migrations.
func (s *Store) migrate(ctx context.Context, migrations fs.FS) error {
	gsql := stdlib.OpenDBFromPool(s.pool)
	defer gsql.Close()
	// The session locker is per-call, not shared package state; its
	// constructor only validates options.
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return fmt.Errorf("db: session locker: %w", err)
	}
	provider, err := goose.NewProvider(goose.DialectPostgres, gsql, migrations,
		goose.WithSessionLocker(locker))
	if err != nil {
		return fmt.Errorf("db: goose provider: %w", err)
	}
	if _, err := provider.Up(ctx); err != nil {
		return migrateError(ctx, s.pool, provider.ListSources(), fmt.Errorf("db: migrate up: %w", err))
	}
	return nil
}
