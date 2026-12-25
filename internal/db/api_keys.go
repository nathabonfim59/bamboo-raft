package db

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base32"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// Credential lanes of an api_keys row.
const (
	// CredentialLegacy is a key bootstrapped from the keys file.
	CredentialLegacy = "legacy"
	// CredentialScoped is a key made through the API, with a scope.
	CredentialScoped = "scoped-v1"
)

// APIKeyPublicIDPrefix starts every key's public id.
const APIKeyPublicIDPrefix = "sak_"

// apiKeySecretBytes is the random part of a generated secret.
const apiKeySecretBytes = 32

// ErrKeyExpired refuses to rotate a key that has expired.
var ErrKeyExpired = errors.New("db: api key is expired")

// keyEncoding is lowercase Crockford base32 without padding, for public ids
// and generated secrets. Migration 00070 encodes the backfilled public ids
// the same way in SQL.
var keyEncoding = base32.NewEncoding("0123456789abcdefghjkmnpqrstvwxyz").WithPadding(base32.NoPadding)

// APIKeyPublicID is the public id of the key row id: "sak_" and the 26
// character encoding of the id. Ids are UUIDv7, so it reveals the key's
// creation time and nothing else.
func APIKeyPublicID(id uuid.UUID) string {
	return APIKeyPublicIDPrefix + keyEncoding.EncodeToString(id[:])
}

// newAPIKeySecret returns a fresh secret, prefix followed by 32 random
// bytes in base32, and its digest. The secret is returned to the caller once
// and never stored.
func newAPIKeySecret(prefix string) (secret string, digest [sha256.Size]byte) {
	var raw [apiKeySecretBytes]byte
	rand.Read(raw[:]) // crypto/rand.Read never fails
	secret = prefix + keyEncoding.EncodeToString(raw[:])
	return secret, sha256.Sum256([]byte(secret))
}

// lastFour is the end of a secret, kept to tell keys apart.
func lastFour(secret string) string {
	return secret[len(secret)-4:]
}

// NewAPIKey is the scope of a key to create. Nil SandboxIDs or
// EnvironmentIDs reach all of them; a nil ExpiresAt never expires. Prefix
// is the configured public key prefix the secret starts with. The caller
// validates the scope (actions from the catalog, a subset of the creating
// key); this package stores it as given.
type NewAPIKey struct {
	Name           string
	Prefix         string
	ExpiresAt      *time.Time
	Actions        []string
	SandboxIDs     []string
	EnvironmentIDs []uuid.UUID
	OrgID          *uuid.UUID
	ParentKeyID    *uuid.UUID
}

// CreateAPIKey creates a scoped-v1 key of owner and returns it with its
// secret. Only the secret's SHA-256 is stored; the secret is not returned
// again by any method. A nil Actions is stored as no action. An org key is made
// only while owner is a member of the org ([ErrNotOrgMember]), under a lock on
// the membership, so that no key outlives a removal.
func (s *Store) CreateAPIKey(ctx context.Context, owner uuid.UUID, p NewAPIKey) (APIKey, string, error) {
	if p.OrgID == nil {
		return insertAPIKey(ctx, s.pool, owner, p)
	}
	var (
		key    APIKey
		secret string
	)
	err := s.runTx(ctx, "create org api key", func(ctx context.Context, tx pgx.Tx) error {
		if err := lockOrgForUseTx(ctx, tx, *p.OrgID); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx,
			`SELECT 1 FROM org_members WHERE org_id = $1 AND account_id = $2 FOR KEY SHARE`, *p.OrgID, owner)
		if err != nil {
			return fmtError("lock membership for an org key", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrNotOrgMember
		}
		key, secret, err = insertAPIKey(ctx, tx, owner, p)
		return err
	})
	if err != nil {
		return APIKey{}, "", err
	}
	return key, secret, nil
}

// insertAPIKey writes one scoped-v1 key.
func insertAPIKey(ctx context.Context, q rowQuerier, owner uuid.UUID, p NewAPIKey) (APIKey, string, error) {
	id := uuid.NewV7()
	secret, digest := newAPIKeySecret(p.Prefix)
	actions := p.Actions
	if actions == nil {
		actions = []string{}
	}
	row := q.QueryRow(ctx, `
		INSERT INTO api_keys (id, account_id, name, prefix, key_sha256, created_at,
			public_id, credential_lane, key_last_four, expires_at, actions, sandbox_ids,
			environment_ids, org_id, parent_key_id, grandfathered)
		VALUES ($1, $2, $3, $4, $5, now(), $6, $7, $8, $9, $10, $11, $12::text[]::uuid[], $13, $14, false)
		RETURNING `+apiKeyCols,
		id, owner, p.Name, p.Prefix, digest[:], APIKeyPublicID(id), CredentialScoped, lastFour(secret),
		p.ExpiresAt, actions, p.SandboxIDs, uuidTexts(p.EnvironmentIDs), p.OrgID, p.ParentKeyID)
	key, err := scanAPIKey(row)
	if err != nil {
		// The error carries SQL and parameters' shapes, never the secret:
		// only its digest was sent.
		return APIKey{}, "", fmtError("create api key", err)
	}
	return key, secret, nil
}

// APIKeyByDigest returns the key whose digest is keySHA256, revoked or
// expired keys included: it is the authentication lookup, which decides
// itself. It is not owner-scoped, because the digest is what names the
// owner. An unknown digest is ErrNotFound.
func (s *Store) APIKeyByDigest(ctx context.Context, keySHA256 [32]byte) (APIKey, error) {
	k, err := authKey(s.pool.QueryRow(ctx,
		`SELECT `+apiKeyCols+`, `+apiKeySuspended+` FROM api_keys WHERE key_sha256 = $1`, keySHA256[:]))
	if err != nil {
		return APIKey{}, errNoRows("select api key by digest", err)
	}
	return k, nil
}

// APIKeyByID returns the key id, revoked or expired keys included. It is the
// re-check of a key that already authenticated a long-lived request, so it
// is not owner-scoped either. A missing key is ErrNotFound.
func (s *Store) APIKeyByID(ctx context.Context, id uuid.UUID) (APIKey, error) {
	k, err := authKey(s.pool.QueryRow(ctx,
		`SELECT `+apiKeyCols+`, `+apiKeySuspended+` FROM api_keys WHERE id = $1`, id))
	if err != nil {
		return APIKey{}, errNoRows("select api key by id", err)
	}
	return k, nil
}

// APIKeyByPublicID returns owner's key with publicID, revoked or not. A key
// of another account is ErrNotFound.
func (s *Store) APIKeyByPublicID(ctx context.Context, owner uuid.UUID, publicID string) (APIKey, error) {
	row := s.pool.QueryRow(ctx, `SELECT `+apiKeyCols+` FROM api_keys
		WHERE account_id = $1 AND public_id = $2`, owner, publicID)
	k, err := scanAPIKey(row)
	if err != nil {
		return APIKey{}, errNoRows("select api key by public id", err)
	}
	return k, nil
}

// APIKeys lists owner's keys, revoked ones included, oldest first.
func (s *Store) APIKeys(ctx context.Context, owner uuid.UUID) ([]APIKey, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+apiKeyCols+` FROM api_keys
		WHERE account_id = $1 ORDER BY created_at, id`, owner)
	if err != nil {
		return nil, fmtError("list api keys", err)
	}
	keys, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (APIKey, error) {
		return scanAPIKey(row)
	})
	if err != nil {
		return nil, fmtError("list api keys", err)
	}
	return keys, nil
}

// RevokeAPIKey revokes owner's key publicID and returns it. Revoking a
// revoked key keeps its first revocation time and succeeds. A key of another
// account is ErrNotFound. The next request with the key is refused: the
// request path reads the row every time.
func (s *Store) RevokeAPIKey(ctx context.Context, owner uuid.UUID, publicID string) (APIKey, error) {
	row := s.pool.QueryRow(ctx, `
		UPDATE api_keys SET revoked_at = COALESCE(revoked_at, now())
		WHERE account_id = $1 AND public_id = $2
		RETURNING `+apiKeyCols, owner, publicID)
	k, err := scanAPIKey(row)
	if err != nil {
		return APIKey{}, errNoRows("revoke api key", err)
	}
	return k, nil
}

// RevokeLegacyKeysExcept revokes, in one statement, every legacy key that is
// not revoked yet and whose digest is not in keep, and returns the keys it
// revoked. It is the keys file's bootstrap: a key removed from the file stops
// working, as it did when file keys lived only in memory, and adding it back
// later is refused (EnsureAPIKey answers ErrKeyRevoked). Keys made through
// the API (scoped-v1) are never touched. It is not owner-scoped: the keys
// file is the installation's, for every owner.
func (s *Store) RevokeLegacyKeysExcept(ctx context.Context, keep [][32]byte) ([]APIKey, error) {
	digests := make([][]byte, len(keep))
	for i := range keep {
		digests[i] = keep[i][:]
	}
	rows, err := s.pool.Query(ctx, `
		UPDATE api_keys SET revoked_at = now()
		WHERE credential_lane = $1 AND revoked_at IS NULL AND NOT (key_sha256 = ANY ($2::bytea[]))
		RETURNING `+apiKeyCols, CredentialLegacy, digests)
	if err != nil {
		return nil, fmtError("revoke removed legacy keys", err)
	}
	keys, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (APIKey, error) {
		return scanAPIKey(row)
	})
	if err != nil {
		return nil, fmtError("revoke removed legacy keys", err)
	}
	return keys, nil
}

// RotateAPIKey gives owner's key publicID a new secret, which starts with
// prefix, and returns the key and the secret. The id, public id, scope and
// expiry stay; the old secret stops working at once. A revoked key is
// ErrKeyRevoked, an expired one ErrKeyExpired, a key of another account
// ErrNotFound.
func (s *Store) RotateAPIKey(ctx context.Context, owner uuid.UUID, publicID, prefix string) (APIKey, string, error) {
	var (
		key    APIKey
		secret string
	)
	err := s.runTx(ctx, "rotate api key", func(ctx context.Context, tx pgx.Tx) error {
		// The database's clock judges expiry, as it judges revocation.
		row := tx.QueryRow(ctx, `SELECT `+apiKeyCols+`, now() FROM api_keys
			WHERE account_id = $1 AND public_id = $2 FOR UPDATE`, owner, publicID)
		var (
			now time.Time
			err error
		)
		key, err = scanAPIKey(appendScan{row: row, extra: &now})
		if err != nil {
			return errNoRows("rotate api key select", err)
		}
		switch {
		case key.Revoked():
			return ErrKeyRevoked
		case key.Expired(now):
			return ErrKeyExpired
		}
		var digest [sha256.Size]byte
		secret, digest = newAPIKeySecret(prefix)
		row = tx.QueryRow(ctx, `
			UPDATE api_keys SET key_sha256 = $2, key_last_four = $3, prefix = $4
			WHERE id = $1
			RETURNING `+apiKeyCols, key.ID, digest[:], lastFour(secret), prefix)
		key, err = scanAPIKey(row)
		if err != nil {
			return fmtError("rotate api key update", err)
		}
		return nil
	})
	if err != nil {
		return APIKey{}, "", err
	}
	return key, secret, nil
}

// apiKeySuspended is true when the key's account or its org is suspended.
const apiKeySuspended = `EXISTS (SELECT 1 FROM accounts a
	WHERE a.id IN (api_keys.account_id, api_keys.org_id) AND a.suspended_at IS NOT NULL)`

// authKey scans the row of an authentication lookup: a key and
// [apiKeySuspended].
func authKey(row scanner) (APIKey, error) {
	var suspended bool
	k, err := scanAPIKey(appendScan{row: row, extra: &suspended})
	if err != nil {
		return APIKey{}, err
	}
	k.Suspended = suspended
	return k, nil
}

// appendScan scans one more column after the ones its caller asks for.
type appendScan struct {
	row   scanner
	extra any
}

// Scan implements scanner.
func (a appendScan) Scan(dest ...any) error {
	return a.row.Scan(append(dest, a.extra)...)
}

// KeyUse is what one process saw of one key since its last flush.
type KeyUse struct {
	// LastUsed is the time of the last request; its UTC day is the day the
	// requests count for.
	LastUsed time.Time
	// Requests is the number of requests.
	Requests int64
}

// RecordKeyUse adds a batch of key use in one transaction: each key's
// last_used_at moves forward to LastUsed (never back) and its requests are
// added to api_key_usage for LastUsed's UTC day. Keys are locked in id
// order, so concurrent flushes of several processes cannot deadlock. A key
// that no longer exists is skipped. It is the only write of key use; the
// request path never writes.
func (s *Store) RecordKeyUse(ctx context.Context, uses map[uuid.UUID]KeyUse) error {
	if len(uses) == 0 {
		return nil
	}
	ids := slices.SortedFunc(maps.Keys(uses), uuid.UUID.Compare)
	texts := uuidTexts(ids)
	at := make([]time.Time, len(ids))
	requests := make([]int64, len(ids))
	for i, id := range ids {
		at[i] = uses[id].LastUsed.UTC()
		requests[i] = max(uses[id].Requests, 0)
	}
	return s.runTx(ctx, "record api key use", func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT id FROM api_keys WHERE id = ANY ($1::text[]::uuid[])
			ORDER BY id FOR UPDATE`, texts); err != nil {
			return fmtError("lock api keys", err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE api_keys AS k SET last_used_at = GREATEST(k.last_used_at, u.at)
			FROM unnest($1::text[]::uuid[], $2::timestamptz[]) AS u (id, at)
			WHERE k.id = u.id`, texts, at); err != nil {
			return fmtError("record api key last use", err)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO api_key_usage (key_id, day, requests)
			SELECT u.id, (u.at AT TIME ZONE 'UTC')::date, u.n
			FROM unnest($1::text[]::uuid[], $2::timestamptz[], $3::bigint[]) AS u (id, at, n)
			WHERE u.n > 0 AND EXISTS (SELECT 1 FROM api_keys WHERE id = u.id)
			ORDER BY u.id
			ON CONFLICT (key_id, day) DO UPDATE SET requests = api_key_usage.requests + EXCLUDED.requests`,
			texts, at, requests); err != nil {
			return fmtError("record api key usage", err)
		}
		return nil
	})
}
