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
	out := make(map[uuid.UUID]Repository, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	want := make([]string, len(ids))
	for i, id := range ids {
		want[i] = id.String()
	}
	rows, err := s.pool.Query(ctx, `SELECT `+repositoryColumns+` FROM repositories
		WHERE owner_id = $1 AND id::text = ANY($2::text[])`, owner, want)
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
