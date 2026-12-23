package db

// Repositories: what an environment can select to clone. A repository is
// registered by its https URL, or comes from a host's listing (the GitHub
// listing is P10's); the unique key is the canonical form of the URL
// ([environments.ParseRepositoryURL]), so that a/b and a/b.git are one
// repository. A repository holds no secret. Every method is scoped by owner.
//
// Nothing here deletes a repository, and the environments that select one keep
// its id in their sealed contents: a start that finds an id that is gone skips
// it. The lock order of the environments is in environments.go; upserting by
// the unique key needs no lock of its own.

import (
	"context"
	"fmt"
	"slices"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// Repository is one repository of an account.
type Repository struct {
	ID      uuid.UUID
	OwnerID uuid.UUID
	// URL is what is cloned, as it was given. URLKey is its canonical form.
	URL    string
	URLKey string
	// Host is the canonical host (host[:port], lower case, :443 dropped).
	Host     string
	FullName string
	Name     string
	// The listing fields are nil for a repository that was only registered by its URL.
	GithubID         *int64
	Description      *string
	Private          *bool
	Permissions      *string
	PushedAt         *time.Time
	AccountLogin     *string
	AccountType      *string
	AccountAvatarURL *string
	CreatedAt        time.Time
	UpdatedAt        time.Time
}

// UpsertRepositoryParams registers or refreshes a repository.
type UpsertRepositoryParams struct {
	Owner uuid.UUID
	// URL is an https repository URL ([environments.ParseRepositoryURL]).
	URL string
	// The listing fields. A nil one keeps what the row has.
	GithubID         *int64
	Description      *string
	Private          *bool
	Permissions      *string
	PushedAt         *time.Time
	AccountLogin     *string
	AccountType      *string
	AccountAvatarURL *string
}

const repositoryColumns = `id, owner_id, url, url_key, host, full_name, name, github_id, description, private, permissions,
	pushed_at, account_login, account_type, account_avatar_url, created_at, updated_at`

func scanRepository(row scanner) (Repository, error) {
	var r Repository
	err := row.Scan(&r.ID, &r.OwnerID, &r.URL, &r.URLKey, &r.Host, &r.FullName, &r.Name, &r.GithubID, &r.Description,
		&r.Private, &r.Permissions, &r.PushedAt, &r.AccountLogin, &r.AccountType, &r.AccountAvatarURL, &r.CreatedAt, &r.UpdatedAt)
	return r, err
}

// UpsertRepository registers a repository by URL, or refreshes the listing
// fields of the one that has the same canonical URL (the URL it was first
// registered with stays). A URL that is not a plain https repository URL is
// [environments.ErrInvalidRepositoryURL].
func (s *Store) UpsertRepository(ctx context.Context, p UpsertRepositoryParams) (Repository, error) {
	u, err := environments.ParseRepositoryURL(p.URL)
	if err != nil {
		return Repository{}, err
	}
	r, err := scanRepository(s.pool.QueryRow(ctx, `
		INSERT INTO repositories (id, owner_id, url, url_key, host, full_name, name, github_id, description, private,
			permissions, pushed_at, account_login, account_type, account_avatar_url)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
		ON CONFLICT (owner_id, url_key) DO UPDATE SET
			github_id          = COALESCE(EXCLUDED.github_id, repositories.github_id),
			description        = COALESCE(EXCLUDED.description, repositories.description),
			private            = COALESCE(EXCLUDED.private, repositories.private),
			permissions        = COALESCE(EXCLUDED.permissions, repositories.permissions),
			pushed_at          = COALESCE(EXCLUDED.pushed_at, repositories.pushed_at),
			account_login      = COALESCE(EXCLUDED.account_login, repositories.account_login),
			account_type       = COALESCE(EXCLUDED.account_type, repositories.account_type),
			account_avatar_url = COALESCE(EXCLUDED.account_avatar_url, repositories.account_avatar_url),
			updated_at         = now()
		RETURNING `+repositoryColumns,
		uuid.NewV7(), p.Owner, u.URL, u.Key, u.Host, u.FullName, u.Name, p.GithubID, p.Description, p.Private,
		p.Permissions, p.PushedAt, p.AccountLogin, p.AccountType, p.AccountAvatarURL))
	if err != nil {
		return Repository{}, fmtError("upsert repository", err)
	}
	return r, nil
}

// Repository returns one repository of the account.
func (s *Store) Repository(ctx context.Context, owner, id uuid.UUID) (Repository, error) {
	r, err := scanRepository(s.pool.QueryRow(ctx,
		`SELECT `+repositoryColumns+` FROM repositories WHERE id = $1 AND owner_id = $2`, id, owner))
	if err != nil {
		return Repository{}, errNoRows("read repository", err)
	}
	return r, nil
}

// RepositoriesByID returns the repositories with the given ids, in the order of
// ids (an id given twice is returned twice). It is [ErrNotFound] when one does
// not exist or belongs to another account.
func (s *Store) RepositoriesByID(ctx context.Context, owner uuid.UUID, ids []uuid.UUID) ([]Repository, error) {
	if len(ids) == 0 {
		return nil, nil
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
	byID := make(map[uuid.UUID]Repository, len(ids))
	for rows.Next() {
		r, err := scanRepository(rows)
		if err != nil {
			return nil, fmtError("scan repository", err)
		}
		byID[r.ID] = r
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("read repositories", err)
	}
	out := make([]Repository, len(ids))
	for i, id := range ids {
		r, ok := byID[id]
		if !ok {
			return nil, ErrNotFound
		}
		out[i] = r
	}
	return out, nil
}

// RepositoryFilter says how ListRepositories uses ListRepositoriesParams.IDs.
type RepositoryFilter int

const (
	// RepositoriesAll lists every repository and ignores IDs.
	RepositoriesAll RepositoryFilter = iota
	// RepositoriesIn lists only the repositories in IDs (none when IDs is empty).
	RepositoriesIn
	// RepositoriesNotIn lists the repositories that are not in IDs.
	RepositoriesNotIn
)

// RepositoryCursor is the position after the last repository of a page.
type RepositoryCursor struct {
	FullName string
	ID       uuid.UUID
}

// ListRepositoriesParams selects a page of repositories, ordered by full name
// and id.
type ListRepositoriesParams struct {
	// Query keeps the repositories whose full name contains it, ignoring case.
	Query  string
	Filter RepositoryFilter
	IDs    []uuid.UUID
	// After continues after a cursor a page returned.
	After *RepositoryCursor
	// Limit is the page size, 1 to 100; 0 means 30.
	Limit int
}

// ListRepositories returns one page of the account's repositories and the cursor
// of the next page, nil on the last one.
func (s *Store) ListRepositories(ctx context.Context, owner uuid.UUID, p ListRepositoriesParams) ([]Repository, *RepositoryCursor, error) {
	limit := clamp(p.Limit, 1, 100, 30)
	args := []any{owner}
	where := `owner_id = $1`
	arg := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", len(args))
	}
	if p.Query != "" {
		where += ` AND full_name ILIKE ` + arg("%"+escapeLike(p.Query)+"%") + ` ESCAPE '\'`
	}
	switch p.Filter {
	case RepositoriesIn, RepositoriesNotIn:
		ids := make([]string, len(p.IDs))
		for i, id := range p.IDs {
			ids[i] = id.String()
		}
		not := ""
		if p.Filter == RepositoriesNotIn {
			not = "NOT "
		}
		where += ` AND ` + not + `(id::text = ANY(` + arg(ids) + `::text[]))`
	}
	if p.After != nil {
		where += ` AND (full_name, id) > (` + arg(p.After.FullName) + `, ` + arg(p.After.ID.String()) + `::uuid)`
	}
	rows, err := s.pool.Query(ctx, `SELECT `+repositoryColumns+` FROM repositories WHERE `+where+
		` ORDER BY full_name, id LIMIT `+arg(limit+1), args...)
	if err != nil {
		return nil, nil, fmtError("list repositories", err)
	}
	defer rows.Close()
	var out []Repository
	for rows.Next() {
		r, err := scanRepository(rows)
		if err != nil {
			return nil, nil, fmtError("scan repository", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmtError("list repositories", err)
	}
	var next *RepositoryCursor
	if len(out) > limit {
		out = out[:limit]
		last := out[len(out)-1]
		next = &RepositoryCursor{FullName: last.FullName, ID: last.ID}
	}
	return slices.Clip(out), next, nil
}
