package db

// What an API answer shows beside a sandbox's row: the names of its wallet and
// creator, the API key that made it and the names of its own variables.

import (
	"context"
	"maps"
	"slices"

	"uuid"

	"github.com/jackc/pgx/v5"
)

// AccountLabel is what an answer shows of a person or an org.
type AccountLabel struct {
	Name string
	// Org is true for an organization.
	Org bool
}

// AccountLabels returns the name of each account of ids. An unknown id has no
// entry. It has no owner predicate: the caller passes the wallet and the creator
// of sandboxes the request may already see.
func (s *Store) AccountLabels(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]AccountLabel, error) {
	out := make(map[uuid.UUID]AccountLabel, len(ids))
	rows, err := s.pool.Query(ctx,
		`SELECT id, name, kind = 'org' FROM accounts WHERE id = ANY ($1::text[]::uuid[])`, uuidTexts(ids))
	if err != nil {
		return nil, fmtError("account labels", err)
	}
	var (
		id uuid.UUID
		l  AccountLabel
	)
	if _, err := pgx.ForEachRow(rows, []any{&id, &l.Name, &l.Org}, func() error {
		out[id] = l
		return nil
	}); err != nil {
		return nil, fmtError("account labels", err)
	}
	return out, nil
}

// APIKeyLabel is what an answer shows of the key that made a sandbox.
type APIKeyLabel struct {
	PublicID string
	Name     string
}

// APIKeyLabels returns the public id and name of each key of ids. A revoked key,
// which is how a key is deleted, has no entry. Like [Store.AccountLabels] it has
// no owner predicate: the ids come from sandboxes the request may see.
func (s *Store) APIKeyLabels(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]APIKeyLabel, error) {
	out := make(map[uuid.UUID]APIKeyLabel, len(ids))
	rows, err := s.pool.Query(ctx, `
		SELECT id, public_id, name FROM api_keys
		WHERE id = ANY ($1::text[]::uuid[]) AND revoked_at IS NULL`, uuidTexts(ids))
	if err != nil {
		return nil, fmtError("api key labels", err)
	}
	var (
		id uuid.UUID
		l  APIKeyLabel
	)
	if _, err := pgx.ForEachRow(rows, []any{&id, &l.PublicID, &l.Name}, func() error {
		out[id] = l
		return nil
	}); err != nil {
		return nil, fmtError("api key labels", err)
	}
	return out, nil
}

// SandboxVariableNames returns the sorted names of the variables set on each of
// owner's sandboxes themselves, not those of their environments. The values are
// dropped here and never leave this package. A sandbox that is deleted or not
// owner's has no entry.
func (s *Store) SandboxVariableNames(ctx context.Context, owner uuid.UUID, ids []string) (map[string][]string, error) {
	out := make(map[string][]string, len(ids))
	rows, err := s.pool.Query(ctx, `
		SELECT id, env_sealed FROM sandboxes
		WHERE owner_id = $1 AND id = ANY ($2::text[]) AND deleted_at IS NULL`, owner, ids)
	if err != nil {
		return nil, fmtError("sandbox variable names", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			id     string
			sealed []byte
		)
		if err := rows.Scan(&id, &sealed); err != nil {
			return nil, fmtError("sandbox variable names", err)
		}
		env, err := s.sealedSandboxEnv(sealed, owner, id)
		if err != nil {
			return nil, err
		}
		out[id] = slices.Sorted(maps.Keys(env))
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("sandbox variable names", err)
	}
	return out, nil
}
