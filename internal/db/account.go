package db

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/auth"
)

// ErrKeyOwned refuses to move a key digest to a different account.
var ErrKeyOwned = errors.New("db: api key belongs to another account")

// ErrKeyRevoked refuses to resurrect a revoked key through configuration.
var ErrKeyRevoked = errors.New("db: api key is revoked")

// Account is one tenant. Even a single-user install has exactly one.
type Account struct {
	ID        uuid.UUID
	Name      string
	CreatedAt time.Time
	UpdatedAt time.Time
}

// APIKey is a stored credential record with its scope. KeySHA256 is the
// SHA-256 digest of the raw key; raw keys are never stored, and this package
// returns one only once, from [Store.CreateAPIKey] or [Store.RotateAPIKey].
type APIKey struct {
	ID         uuid.UUID
	AccountID  uuid.UUID
	Name       string
	Prefix     string
	KeySHA256  [32]byte
	CreatedAt  time.Time
	LastUsedAt *time.Time
	RevokedAt  *time.Time
	// PublicID is the key's public name, [APIKeyPublicID] of ID.
	PublicID string
	// CredentialLane is [CredentialLegacy] or [CredentialScoped].
	CredentialLane string
	// KeyLastFour is the end of the secret; empty for a legacy key, whose
	// secret was never seen by the database.
	KeyLastFour string
	// ExpiresAt is nil for a key that never expires.
	ExpiresAt *time.Time
	// Actions are the key's actions; "*" is every action.
	Actions []string
	// SandboxIDs and EnvironmentIDs narrow the key; nil means all.
	SandboxIDs     []string
	EnvironmentIDs []uuid.UUID
	// OrgID is the org an org key is bound to; nil for a personal key.
	OrgID *uuid.UUID
	// ParentKeyID is the key that created this one, when there was one.
	ParentKeyID *uuid.UUID
	// Grandfathered marks a key that existed before scoped keys.
	Grandfathered bool
	// Suspended reports that the key's account or org is suspended. Only the
	// authentication lookups, [Store.APIKeyByDigest] and [Store.APIKeyByID],
	// set it.
	Suspended bool
}

// Revoked reports whether the key was revoked.
func (k APIKey) Revoked() bool { return k.RevokedAt != nil }

// Expired reports whether the key has expired at now.
func (k APIKey) Expired(now time.Time) bool {
	return k.ExpiresAt != nil && !now.Before(*k.ExpiresAt)
}

const accountCols = `id, name, created_at, updated_at`

func scanAccount(row scanner) (Account, error) {
	var a Account
	err := row.Scan(&a.ID, &a.Name, &a.CreatedAt, &a.UpdatedAt)
	return a, err
}

// apiKeyCols is the select list scanAPIKey reads.
const apiKeyCols = `id, account_id, name, prefix, key_sha256, created_at, last_used_at, revoked_at,
	public_id, credential_lane, key_last_four, expires_at, actions, sandbox_ids,
	environment_ids::text[], org_id, parent_key_id, grandfathered`

func scanAPIKey(row scanner) (APIKey, error) {
	var (
		k            APIKey
		h            []byte
		lastFour     *string
		environments []string
	)
	err := row.Scan(&k.ID, &k.AccountID, &k.Name, &k.Prefix, &h, &k.CreatedAt, &k.LastUsedAt, &k.RevokedAt,
		&k.PublicID, &k.CredentialLane, &lastFour, &k.ExpiresAt, &k.Actions, &k.SandboxIDs,
		&environments, &k.OrgID, &k.ParentKeyID, &k.Grandfathered)
	if err != nil {
		return APIKey{}, err
	}
	if len(h) != 32 {
		return APIKey{}, errBadDigest
	}
	copy(k.KeySHA256[:], h)
	if lastFour != nil {
		k.KeyLastFour = *lastFour
	}
	if k.EnvironmentIDs, err = parseUUIDs(environments); err != nil {
		return APIKey{}, errors.New("db: corrupt api key environment ids")
	}
	return k, nil
}

// EnsureAccount returns the personal account named name, creating it on first
// use. Names are unique among personal accounts only: an org of the same name
// is another account. It is idempotent and safe to run at every server start
// for each configured owner.
func (s *Store) EnsureAccount(ctx context.Context, name string) (Account, error) {
	if _, err := s.pool.Exec(ctx,
		`INSERT INTO accounts (id, name) VALUES ($1, $2) ON CONFLICT (name) WHERE kind = 'personal' DO NOTHING`,
		uuid.NewV7(), name); err != nil {
		return Account{}, fmtError("ensure account", err)
	}
	row := s.pool.QueryRow(ctx, `SELECT `+accountCols+` FROM accounts WHERE name = $1 AND kind = 'personal'`, name)
	a, err := scanAccount(row)
	if err != nil {
		return Account{}, errNoRows("ensure account select", err)
	}
	return a, nil
}

// EnsureAPIKey makes the configured credential durable, idempotently at
// every server start: a key whose digest already exists for the same owner
// returns that row (refreshing name and prefix); the same digest under a
// different owner is refused rather than reassigned; a revoked key is never
// resurrected (ErrKeyRevoked, with the row, so the caller can name it);
// anything else is inserted as a legacy key: every action ("*"), no expiry,
// grandfathered. Insert-or-nothing followed by one
// locked read keeps both the fresh and the replay path on the same checks
// without ever selecting inside an aborted transaction. prefix is a
// non-secret display identifier several keys may share; keySHA256 is the
// digest of the raw key.
func (s *Store) EnsureAPIKey(ctx context.Context, accountID uuid.UUID, name, prefix string, keySHA256 [32]byte) (APIKey, error) {
	var key APIKey
	err := s.runTx(ctx, "ensure api key", func(ctx context.Context, tx pgx.Tx) error {
		// ON CONFLICT DO NOTHING keeps the transaction usable on a
		// concurrent start; the locked read below then applies the same
		// owner/revoked/refresh rules to whoever won.
		id := uuid.NewV7()
		if _, err := tx.Exec(ctx, `
			INSERT INTO api_keys (id, account_id, name, prefix, key_sha256, created_at,
				public_id, credential_lane, actions, grandfathered)
			VALUES ($1, $2, $3, $4, $5, now(), $6, $7, $8, true)
			ON CONFLICT (key_sha256) DO NOTHING`,
			id, accountID, name, prefix, keySHA256[:],
			APIKeyPublicID(id), CredentialLegacy, []string{auth.ActionAll}); err != nil {
			return fmtError("insert api key", err)
		}
		row := tx.QueryRow(ctx,
			`SELECT `+apiKeyCols+` FROM api_keys WHERE key_sha256 = $1 FOR UPDATE`, keySHA256[:])
		var err error
		key, err = scanAPIKey(row)
		if err != nil {
			return errNoRows("ensure api key select", err)
		}
		if key.AccountID != accountID {
			return ErrKeyOwned
		}
		if key.Revoked() {
			return ErrKeyRevoked
		}
		if key.Name != name || key.Prefix != prefix {
			if _, err := tx.Exec(ctx, `UPDATE api_keys SET name = $2, prefix = $3 WHERE id = $1`,
				key.ID, name, prefix); err != nil {
				return fmtError("refresh api key", err)
			}
			key.Name, key.Prefix = name, prefix
		}
		return nil
	})
	if errors.Is(err, ErrKeyRevoked) {
		// The revoked row names the key in the caller's log line.
		return key, err
	}
	if err != nil {
		return APIKey{}, err
	}
	return key, nil
}

// APIKeyBySHA256 returns the active key whose digest is keySHA256. Raw keys
// are hashed by the caller (internal/auth) before this lookup.
func (s *Store) APIKeyBySHA256(ctx context.Context, keySHA256 [32]byte) (APIKey, error) {
	row := s.pool.QueryRow(ctx, `SELECT `+apiKeyCols+` FROM api_keys
		WHERE key_sha256 = $1 AND revoked_at IS NULL`, keySHA256[:])
	k, err := scanAPIKey(row)
	if err != nil {
		return APIKey{}, errNoRows("select api key", err)
	}
	return k, nil
}
