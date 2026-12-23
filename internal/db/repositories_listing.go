package db

// The repository listing behind GET /repos: pages of repositories in the groups
// the API shows (one per GitHub account, one per other host), and the batch
// write a sync of a host's listing makes. The single-repository methods are in
// repositories.go.

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// GitHubHost is the canonical host whose repositories come from the GitHub API
// listing and are grouped by account.
const GitHubHost = "github.com"

// Group kinds of a [RepositoryListing]: a GitHub account, or another host.
const (
	// GroupGitHubAccount is a group of repositories of one GitHub login.
	GroupGitHubAccount = 0
	// GroupHost is a group of the repositories of one other host.
	GroupHost = 1
)

// RepositoryListing is a repository with the group it is listed in. The group of
// a github.com repository is its account's login, lower case, whether the row
// came from the listing or was registered by its URL; the group's type and avatar
// are those of any row of the group that has them. The group of a repository of
// another host is the host itself, and a login never joins a host of the same
// name: the kind is part of the group's key.
type RepositoryListing struct {
	Repository
	// GroupKind is [GroupGitHubAccount] or [GroupHost]; GroupKey is the lower
	// case login or the host.
	GroupKind int
	GroupKey  string
	// GroupLogin is the login as GitHub spells it (the host for [GroupHost]).
	GroupLogin string
	// GroupType ("User", "Organization") and GroupAvatarURL are nil when no row of
	// the group has them.
	GroupType      *string
	GroupAvatarURL *string
}

// RepositoryGroupCursor is the position after the last repository of a page of
// [Store.ListRepositoryGroups].
type RepositoryGroupCursor struct {
	GroupKind int
	GroupKey  string
	FullName  string
	ID        uuid.UUID
}

// ListRepositoryGroupsParams selects a page of the listing.
type ListRepositoryGroupsParams struct {
	// Query keeps the repositories whose full name or name contains it, ignoring
	// case.
	Query  string
	Filter RepositoryFilter
	IDs    []uuid.UUID
	// After continues after the cursor a page returned. The position is a key, not
	// an offset, so rows that change between two pages neither repeat nor skip
	// the rows after it.
	After *RepositoryGroupCursor
	// Descending reverses the order: group kind, group key, full name, id.
	Descending bool
	// Limit is the page size, 1 to 200; 0 means 100.
	Limit int
}

// ListRepositoryGroups returns one page of the account's repositories ordered by
// group, full name and id, and the cursor of the next page, nil on the last one.
// A caller makes the groups of a page by cutting it where the group changes.
func (s *Store) ListRepositoryGroups(ctx context.Context, owner uuid.UUID, p ListRepositoryGroupsParams) ([]RepositoryListing, *RepositoryGroupCursor, error) {
	limit := clamp(p.Limit, 1, 200, 100)
	args := []any{owner}
	arg := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", len(args))
	}
	where := `TRUE`
	if p.Query != "" {
		pattern := arg("%" + escapeLike(p.Query) + "%")
		where += ` AND (full_name ILIKE ` + pattern + ` ESCAPE '\' OR name ILIKE ` + pattern + ` ESCAPE '\')`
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
	order, cmpOp := `gkind, gkey, full_name, id`, `>`
	if p.Descending {
		order, cmpOp = `gkind DESC, gkey DESC, full_name DESC, id DESC`, `<`
	}
	if a := p.After; a != nil {
		where += ` AND (gkind, gkey, full_name, id) ` + cmpOp + ` (` + arg(a.GroupKind) + `, ` + arg(a.GroupKey) + `, ` +
			arg(a.FullName) + `, ` + arg(a.ID.String()) + `::uuid)`
	}
	// The group's login, type and avatar are computed over the whole account
	// before the filters: a search must not change what a group is called.
	rows, err := s.pool.Query(ctx, `
		WITH keyed AS (
			SELECT `+repositoryColumns+`,
				CASE WHEN host = 'github.com' THEN 0 ELSE 1 END AS gkind,
				CASE WHEN host = 'github.com' THEN lower(COALESCE(account_login, split_part(full_name, '/', 1))) ELSE host END AS gkey
			FROM repositories WHERE owner_id = $1
		), grouped AS (
			SELECT keyed.*,
				COALESCE(max(account_login) OVER w, CASE WHEN gkind = 0 THEN split_part(full_name, '/', 1) ELSE host END) AS glogin,
				max(account_type) OVER w AS gtype,
				max(account_avatar_url) OVER w AS gavatar
			FROM keyed WINDOW w AS (PARTITION BY gkind, gkey)
		)
		SELECT `+repositoryColumns+`, gkind, gkey, glogin, gtype, gavatar
		FROM grouped WHERE `+where+` ORDER BY `+order+` LIMIT `+arg(limit+1), args...)
	if err != nil {
		return nil, nil, fmtError("list repository groups", err)
	}
	defer rows.Close()
	var out []RepositoryListing
	for rows.Next() {
		var l RepositoryListing
		r := &l.Repository
		if err := rows.Scan(&r.ID, &r.OwnerID, &r.URL, &r.URLKey, &r.Host, &r.FullName, &r.Name, &r.GithubID, &r.Description,
			&r.Private, &r.Permissions, &r.PushedAt, &r.AccountLogin, &r.AccountType, &r.AccountAvatarURL, &r.CreatedAt, &r.UpdatedAt,
			&l.GroupKind, &l.GroupKey, &l.GroupLogin, &l.GroupType, &l.GroupAvatarURL); err != nil {
			return nil, nil, fmtError("scan repository group row", err)
		}
		out = append(out, l)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmtError("list repository groups", err)
	}
	var next *RepositoryGroupCursor
	if len(out) > limit {
		out = out[:limit]
		last := out[len(out)-1]
		next = &RepositoryGroupCursor{GroupKind: last.GroupKind, GroupKey: last.GroupKey, FullName: last.FullName, ID: last.ID}
	}
	return slices.Clip(out), next, nil
}

// HasGitHubListing reports whether the account has a repository that came from
// the GitHub listing (one with GitHub's id), so that a first GET /repos knows it
// must sync.
func (s *Store) HasGitHubListing(ctx context.Context, owner uuid.UUID) (bool, error) {
	var has bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM repositories
		WHERE owner_id = $1 AND host = 'github.com' AND github_id IS NOT NULL)`, owner).Scan(&has); err != nil {
		return false, fmtError("check github listing", err)
	}
	return has, nil
}

// ListedRepository is one repository of a host's listing, as a sync writes it.
// The listing is authoritative for the fields below: a nil one clears the
// stored value, unlike [UpsertRepositoryParams].
type ListedRepository struct {
	// URL is the https repository URL ([environments.ParseRepositoryURL]).
	URL              string
	GithubID         int64
	Description      *string
	Private          bool
	Permissions      string
	PushedAt         *time.Time
	AccountLogin     string
	AccountType      string
	AccountAvatarURL string
}

// upsertBatchSize is how many statements one round trip of a sync carries.
const upsertBatchSize = 500

// UpsertListedRepositories writes the repositories of a sync: a repository whose
// canonical URL is already stored (listed before, or registered by its URL) is
// refreshed and keeps its id and the URL it was first registered with. An entry
// whose URL is not a plain https repository URL is skipped and counted. It is
// one transaction, so a failure writes nothing; the rows are written in url_key
// order, so that two syncs of one account running at once take their row locks
// in the same order and do not deadlock; and the lock wait is bounded. Nothing
// is deleted: a repository that left the listing, or was renamed, stays.
func (s *Store) UpsertListedRepositories(ctx context.Context, owner uuid.UUID, repos []ListedRepository) (written, skipped int, err error) {
	type keyed struct {
		url environments.RepositoryURL
		r   ListedRepository
	}
	byKey := make(map[string]keyed, len(repos))
	for _, r := range repos {
		u, perr := environments.ParseRepositoryURL(r.URL)
		if perr != nil || r.GithubID <= 0 || strings.ContainsRune(r.AccountLogin, 0) {
			skipped++
			continue
		}
		byKey[u.Key] = keyed{url: u, r: r}
	}
	rows := make([]keyed, 0, len(byKey))
	for _, k := range byKey {
		rows = append(rows, k)
	}
	slices.SortFunc(rows, func(a, b keyed) int { return strings.Compare(a.url.Key, b.url.Key) })
	if len(rows) == 0 {
		return 0, skipped, nil
	}
	err = s.runTx(ctx, "upsert listed repositories", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		for chunk := range slices.Chunk(rows, upsertBatchSize) {
			var b pgx.Batch
			for _, k := range chunk {
				r := k.r
				b.Queue(`
					INSERT INTO repositories (id, owner_id, url, url_key, host, full_name, name, github_id, description, private,
						permissions, pushed_at, account_login, account_type, account_avatar_url)
					VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
					ON CONFLICT (owner_id, url_key) DO UPDATE SET
						github_id          = EXCLUDED.github_id,
						description        = EXCLUDED.description,
						private            = EXCLUDED.private,
						permissions        = EXCLUDED.permissions,
						pushed_at          = EXCLUDED.pushed_at,
						account_login      = EXCLUDED.account_login,
						account_type       = EXCLUDED.account_type,
						account_avatar_url = EXCLUDED.account_avatar_url,
						updated_at         = now()`,
					uuid.NewV7(), owner, k.url.URL, k.url.Key, k.url.Host, k.url.FullName, k.url.Name, r.GithubID, r.Description,
					r.Private, nullString(r.Permissions), r.PushedAt, nullString(r.AccountLogin), nullString(r.AccountType),
					nullString(r.AccountAvatarURL))
			}
			br := tx.SendBatch(ctx, &b)
			for range chunk {
				if _, err := br.Exec(); err != nil {
					br.Close()
					return fmtError("upsert listed repository", err)
				}
			}
			if err := br.Close(); err != nil {
				return fmtError("upsert listed repositories", err)
			}
		}
		return nil
	})
	if err != nil {
		return 0, skipped, err
	}
	return len(rows), skipped, nil
}

// nullString is s, or NULL when s is empty.
func nullString(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
