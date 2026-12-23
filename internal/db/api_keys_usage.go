package db

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// APIKeyUsageWindowDays is the length of the request-count window of a key:
// the current UTC day and the 29 before it.
const APIKeyUsageWindowDays = 30

// MaxCreatedResources is how many created sandboxes [Store.APIKeyCreated]
// returns, newest first.
const MaxCreatedResources = 1000

// APIKeyUsage is what a key did, in numbers.
type APIKeyUsage struct {
	// Requests is the number of requests counted for the key in the window.
	// A process's unflushed count is not in it.
	Requests int64
	// Sandboxes is the number of sandboxes the key created that still exist.
	Sandboxes int
}

// APIKeyUsages returns the usage of owner's keys ids, revoked ones included.
// A key that is not owner's has no entry.
func (s *Store) APIKeyUsages(ctx context.Context, owner uuid.UUID, ids []uuid.UUID) (map[uuid.UUID]APIKeyUsage, error) {
	out := make(map[uuid.UUID]APIKeyUsage, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT k.id,
			COALESCE((SELECT sum(u.requests) FROM api_key_usage u
				WHERE u.key_id = k.id AND u.day > (now() AT TIME ZONE 'UTC')::date - $3::integer), 0)::bigint,
			(SELECT count(*) FROM sandboxes s
				WHERE s.created_by_key_id = k.id AND s.owner_id = k.account_id AND s.deleted_at IS NULL)::integer
		FROM api_keys k
		WHERE k.account_id = $1 AND k.id = ANY ($2::text[]::uuid[])`,
		owner, uuidTexts(ids), APIKeyUsageWindowDays)
	if err != nil {
		return nil, fmtError("api key usage", err)
	}
	type usageRow struct {
		id    uuid.UUID
		usage APIKeyUsage
	}
	found, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (usageRow, error) {
		var r usageRow
		err := row.Scan(&r.id, &r.usage.Requests, &r.usage.Sandboxes)
		return r, err
	})
	if err != nil {
		return nil, fmtError("api key usage", err)
	}
	for _, r := range found {
		out[r.id] = r.usage
	}
	return out, nil
}

// CreatedSandbox is a sandbox a key created, as the key's usage lists it.
type CreatedSandbox struct {
	ID        string
	Name      string
	State     SandboxState
	CreatedAt time.Time
}

// APIKeyCreated lists the sandboxes owner's key id created that still exist,
// newest first, at most [MaxCreatedResources].
func (s *Store) APIKeyCreated(ctx context.Context, owner, id uuid.UUID) ([]CreatedSandbox, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, name, state, created_at FROM sandboxes
		WHERE owner_id = $1 AND created_by_key_id = $2 AND deleted_at IS NULL
		ORDER BY created_at DESC, id
		LIMIT $3`, owner, id, MaxCreatedResources)
	if err != nil {
		return nil, fmtError("api key created sandboxes", err)
	}
	created, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (CreatedSandbox, error) {
		var c CreatedSandbox
		err := row.Scan(&c.ID, &c.Name, &c.State, &c.CreatedAt)
		return c, err
	})
	if err != nil {
		return nil, fmtError("api key created sandboxes", err)
	}
	return created, nil
}

// revokeSandboxKeysTx revokes, in the transaction that deletes a sandbox,
// every key of owner that is limited to that sandbox alone, so a deleted
// sandbox leaves no credential behind. A key that also reaches another
// sandbox, or all of them, is not touched.
func revokeSandboxKeysTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string) error {
	if _, err := tx.Exec(ctx, `
		UPDATE api_keys SET revoked_at = now()
		WHERE account_id = $1 AND revoked_at IS NULL
		  AND cardinality(sandbox_ids) > 0 AND sandbox_ids <@ ARRAY[$2]::text[]`,
		owner, sandboxID); err != nil {
		return fmtError("revoke keys of deleted sandbox", err)
	}
	return nil
}
