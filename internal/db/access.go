package db

import (
	"context"

	"uuid"
)

// SandboxScope narrows a wallet's rows to the sandboxes one caller may see in a
// list. The API's access step computes it once per request; every list applies
// it with the same SQL. The zero value is every sandbox of the wallet.
type SandboxScope struct {
	// CreatedBy keeps the rows of one person in an org wallet; nil is anyone's.
	CreatedBy uuid.UUID
	// SandboxIDs is an API key's sandbox list; nil is no limit and an empty
	// list is no sandbox.
	SandboxIDs []string
	// EnvironmentIDs keeps the sandboxes pinned to a version of one of these
	// environments; nil is no limit and an empty list is no sandbox.
	EnvironmentIDs []uuid.UUID
}

// conditions returns the scope as SQL conditions on the sandboxes table, whose
// columns are named with prefix ("" or "s."). arg adds a query argument and
// returns its placeholder.
func (sc SandboxScope) conditions(prefix string, arg func(any) string) []string {
	var out []string
	if sc.CreatedBy != uuid.Nil() {
		out = append(out, prefix+`created_by = `+arg(sc.CreatedBy))
	}
	if sc.SandboxIDs != nil {
		out = append(out, prefix+`id = ANY (`+arg(sc.SandboxIDs)+`::text[])`)
	}
	if sc.EnvironmentIDs != nil {
		out = append(out, prefix+`environment_version_id IN (
			SELECT scope_v.id FROM environment_versions scope_v
			WHERE scope_v.environment_id = ANY (`+arg(uuidTexts(sc.EnvironmentIDs))+`::text[]::uuid[]))`)
	}
	return out
}

// EnvironmentOfVersion returns the environment a version belongs to, without an
// owner predicate: the API authorization step asks it for the version a sandbox
// it has already read is pinned to.
func (s *Store) EnvironmentOfVersion(ctx context.Context, version uuid.UUID) (uuid.UUID, error) {
	var id uuid.UUID
	if err := s.pool.QueryRow(ctx,
		`SELECT environment_id FROM environment_versions WHERE id = $1`, version).Scan(&id); err != nil {
		return uuid.Nil(), errNoRows("select environment of version for access", err)
	}
	return id, nil
}

// SandboxForAccess returns one sandbox by id without an owner predicate, a
// deleted one included: its owner may still repeat the delete.
// It exists only for the API authorization step, which conceals a foreign row
// exactly like a missing one after reading it. Handlers must keep their ordinary
// owner-scoped lookups; never use this method to answer a tenant directly.
func (s *Store) SandboxForAccess(ctx context.Context, id string) (Sandbox, error) {
	row := s.pool.QueryRow(ctx,
		`SELECT `+sandboxCols+` FROM sandboxes WHERE id = $1`, id)
	sandbox, err := scanSandbox(row)
	if err != nil {
		return Sandbox{}, errNoRows("select sandbox for access", err)
	}
	return sandbox, nil
}

// SandboxIDForSnapshotAccess returns the sandbox of one snapshot generation,
// without an owner predicate, for the same authorization-only lookup. Unknown
// and foreign generations are deliberately indistinguishable to the caller.
func (s *Store) SandboxIDForSnapshotAccess(ctx context.Context, id uuid.UUID) (string, error) {
	var sandboxID string
	err := s.pool.QueryRow(ctx, `SELECT sandbox_id FROM snapshots WHERE id = $1`, id).Scan(&sandboxID)
	if err != nil {
		return "", errNoRows("select snapshot sandbox for access", err)
	}
	return sandboxID, nil
}
