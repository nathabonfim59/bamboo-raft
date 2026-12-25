package db

// Small reads the environment API needs on top of environments.go,
// repositories.go and git_credentials.go.

import (
	"context"

	"uuid"
)

// HasGitCredential reports whether the account has at least one git credential.
// It reads no token.
func (s *Store) HasGitCredential(ctx context.Context, owner uuid.UUID) (bool, error) {
	var has bool
	if err := s.pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM git_credentials WHERE owner_id = $1)`, owner).Scan(&has); err != nil {
		return false, fmtError("check git credentials", err)
	}
	return has, nil
}

// RepositoriesPresent returns the repositories of the account that exist among
// ids, by id. An id that is gone or belongs to another account is left out, no
// error: an environment keeps the id of a repository in its sealed contents, and
// a view of it skips what no longer exists (see repositories.go).
func (s *Store) RepositoriesPresent(ctx context.Context, owner uuid.UUID, ids []uuid.UUID) (map[uuid.UUID]Repository, error) {
	return s.repositoriesByID(ctx, ids, `owner_id = $2`, owner)
}

// SandboxRepositories is [Store.RepositoriesPresent] for the repositories a start
// of the sandbox cloned: those of its wallet and those of its creator, whose
// environment it may be pinned to. ids come from the sandbox's own rows.
func (s *Store) SandboxRepositories(ctx context.Context, owner uuid.UUID, sandboxID string, ids []uuid.UUID) (map[uuid.UUID]Repository, error) {
	return s.repositoriesByID(ctx, ids, `EXISTS (SELECT 1 FROM sandboxes s WHERE s.id = $3 AND s.owner_id = $2
		AND repositories.owner_id IN (s.owner_id, s.created_by))`, owner, sandboxID)
}

// repositoriesByID reads the repositories among ids ($1) that where, with its
// arguments from $2 on, admits.
func (s *Store) repositoriesByID(ctx context.Context, ids []uuid.UUID, where string, args ...any) (map[uuid.UUID]Repository, error) {
	out := make(map[uuid.UUID]Repository, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	want := make([]string, len(ids))
	for i, id := range ids {
		want[i] = id.String()
	}
	rows, err := s.pool.Query(ctx, `SELECT `+repositoryColumns+` FROM repositories
		WHERE id::text = ANY($1::text[]) AND `+where, append([]any{want}, args...)...)
	if err != nil {
		return nil, fmtError("read repositories", err)
	}
	defer rows.Close()
	for rows.Next() {
		r, err := scanRepository(rows)
		if err != nil {
			return nil, fmtError("scan repository", err)
		}
		out[r.ID] = r
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("read repositories", err)
	}
	return out, nil
}
