package db_test

// Git credentials and repositories (migration 00025). They need
// BBRAFT_TEST_DATABASE_URL and skip without it.

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

func TestGitCredentials(t *testing.T) {
	s := dbtestOpen(t)
	ctx := t.Context()
	own, other := owner(t, s), owner(t, s)

	c, err := s.PutGitCredential(ctx, own, "Git.Example.TEST:443", "x-access-token", envsPlantedToken)
	if err != nil {
		t.Fatal(err)
	}
	if c.Host != "git.example.test" || c.Username != "x-access-token" || c.OwnerID != own {
		t.Fatalf("credential = %+v", c)
	}
	for _, host := range []string{"git.example.test", "GIT.example.test:443", "Git.Example.Test"} {
		got, token, err := s.GitCredentialForHost(ctx, own, host)
		if err != nil || got.Username != "x-access-token" || token != envsPlantedToken || got.ID != c.ID || !got.UpdatedAt.Equal(c.UpdatedAt) {
			t.Fatalf("for host %q: %+v %v", host, got, err)
		}
	}
	// Another port is another host.
	if _, _, err := s.GitCredentialForHost(ctx, own, "git.example.test:8443"); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("another port: %v", err)
	}
	if _, _, err := s.GitCredentialForHost(ctx, own, "bad host"); !errors.Is(err, environments.ErrInvalidHost) {
		t.Fatalf("invalid host: %v", err)
	}

	// Putting again replaces the token and the user name and keeps the credential.
	time.Sleep(10 * time.Millisecond)
	c2, err := s.PutGitCredential(ctx, own, "git.example.test", "me", "another-token-1")
	if err != nil || c2.ID != c.ID || c2.Username != "me" || !c2.UpdatedAt.After(c.UpdatedAt) || !c2.CreatedAt.Equal(c.CreatedAt) {
		t.Fatalf("replace: %+v %v", c2, err)
	}
	if got, token, err := s.GitCredentialForHost(ctx, own, "git.example.test"); err != nil || got.Username != "me" || token != "another-token-1" || got.ID != c.ID || !got.UpdatedAt.Equal(c2.UpdatedAt) {
		t.Fatalf("after the replace: %+v %v", got, err)
	}
	// Listing shows hosts and user names in host order; no token.
	if _, err := s.PutGitCredential(ctx, own, "a.example.test:8443", "u", "tok-2"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PutGitCredential(ctx, other, "git.example.test", "theirs", "their-token"); err != nil {
		t.Fatal(err)
	}
	list, err := s.GitCredentials(ctx, own)
	if err != nil || len(list) != 2 || list[0].Host != "a.example.test:8443" || list[1].Host != "git.example.test" {
		t.Fatalf("list: %+v %v", list, err)
	}
	if strings.Contains(fmt.Sprintf("%+v", list), "another-token-1") || strings.Contains(fmt.Sprintf("%+v", list), "tok-2") {
		t.Fatal("the list shows a token")
	}
	// The other account's credential for the same host is its own.
	if got, token, err := s.GitCredentialForHost(ctx, other, "git.example.test"); err != nil || got.Username != "theirs" || token != "their-token" || got.OwnerID != other {
		t.Fatalf("other account: %+v %v", got, err)
	}

	// Delete.
	if err := s.DeleteGitCredential(ctx, own, c.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteGitCredential(ctx, own, c.ID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("delete twice: %v", err)
	}
	if _, _, err := s.GitCredentialForHost(ctx, own, "git.example.test"); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("after the delete: %v", err)
	}
	// It can be put again, as a new credential.
	if c3, err := s.PutGitCredential(ctx, own, "git.example.test", "me", "tok-3"); err != nil || c3.ID == c.ID {
		t.Fatalf("put after delete: %+v %v", c3, err)
	}
}

func TestGitCredentialsRefuseBadInput(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	cases := []struct {
		name                  string
		host, username, token string
		want                  error
	}{
		{"host with user info", "user:" + envsPlantedToken + "@git.example.test", "u", "t", environments.ErrInvalidHost},
		{"host with a path", "git.example.test/" + envsPlantedToken, "u", "t", environments.ErrInvalidHost},
		{"empty host", "", "u", "t", environments.ErrInvalidHost},
		{"empty user name", "git.example.test", "", "t", environments.ErrInvalidGitUsername},
		{"user name with a newline", "git.example.test", "u\nhost=evil", "t", environments.ErrInvalidGitUsername},
		{"empty token", "git.example.test", "u", "", environments.ErrInvalidGitToken},
		{"token with a newline", "git.example.test", "u", "tok\nhost=evil" + envsPlantedToken, environments.ErrInvalidGitToken},
		{"token with a blank", "git.example.test", "u", "a b" + envsPlantedToken, environments.ErrInvalidGitToken},
		{"token too long", "git.example.test", "u", strings.Repeat("t", 4097), environments.ErrInvalidGitToken},
	}
	for _, tc := range cases {
		_, err := s.PutGitCredential(t.Context(), own, tc.host, tc.username, tc.token)
		if !errors.Is(err, tc.want) {
			t.Errorf("%s: %v, want %v", tc.name, err, tc.want)
			continue
		}
		if strings.Contains(err.Error(), envsPlantedToken) {
			t.Errorf("%s: the error quotes the input: %v", tc.name, err)
		}
	}
	if n := count(t, s, `SELECT count(*) FROM git_credentials`); n != 0 {
		t.Fatalf("%d credentials stored from refused input", n)
	}
}

// TestGitCredentialsConcurrentPut: concurrent puts for one host leave one row
// whose token opens, and never an error.
func TestGitCredentialsConcurrentPut(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	const n = 12
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			if _, err := s.PutGitCredential(t.Context(), own, "git.example.test", "u", fmt.Sprintf("token-%02d", i)); err != nil {
				t.Errorf("put %d: %v", i, err)
			}
		})
	}
	wg.Wait()
	if rows := count(t, s, `SELECT count(*) FROM git_credentials`); rows != 1 {
		t.Fatalf("%d credentials, want 1", rows)
	}
	if _, token, err := s.GitCredentialForHost(t.Context(), own, "git.example.test"); err != nil || !strings.HasPrefix(token, "token-") {
		t.Fatalf("token after the race: %q %v", token, err)
	}
}

// TestGitCredentialTokenIsBound: a sealed token copied to another credential,
// host or owner does not open. Every case uses accounts of its own.
func TestGitCredentialTokenIsBound(t *testing.T) {
	s := dbtestOpen(t)
	ctx := t.Context()
	cases := []struct {
		name string
		// forge runs with the arguments named in use, in order: "a" is the
		// owner's credential of a.example.test, "b" its credential of
		// b.example.test and "other" the other account, which has a credential
		// of a.example.test too.
		forge string
		use   []string
		// reads: whose token is read, for which host.
		readsOther bool
		host       string
	}{
		{"copied from another credential", `UPDATE git_credentials SET token_sealed = (SELECT token_sealed FROM git_credentials WHERE id = $2) WHERE id = $1`, []string{"a", "b"}, false, "a.example.test"},
		{"copied to another owner", `UPDATE git_credentials SET token_sealed = (SELECT token_sealed FROM git_credentials WHERE id = $1) WHERE owner_id = $2`, []string{"a", "other"}, true, "a.example.test"},
		{"moved to another host", `UPDATE git_credentials SET host = 'c.example.test' WHERE id = $1`, []string{"a"}, false, "c.example.test"},
		{"moved to another owner", `UPDATE git_credentials SET owner_id = $2, host = 'z.example.test' WHERE id = $1`, []string{"a", "other"}, true, "z.example.test"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			own, other := owner(t, s), owner(t, s)
			a, err := s.PutGitCredential(ctx, own, "a.example.test", "u", envsPlantedToken)
			if err != nil {
				t.Fatal(err)
			}
			b, err := s.PutGitCredential(ctx, own, "b.example.test", "u", "token-b")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := s.PutGitCredential(ctx, other, "a.example.test", "u", "token-other"); err != nil {
				t.Fatal(err)
			}
			if _, token, err := s.GitCredentialForHost(ctx, own, "a.example.test"); err != nil || token != envsPlantedToken {
				t.Fatalf("before the forgery: %v", err)
			}
			var args []any
			for _, name := range tc.use {
				args = append(args, map[string]uuid.UUID{"a": a.ID, "b": b.ID, "other": other}[name])
			}
			if _, err := s.Pool().Exec(ctx, tc.forge, args...); err != nil {
				t.Fatalf("forge: %v", err)
			}
			reader := own
			if tc.readsOther {
				reader = other
			}
			_, _, err = s.GitCredentialForHost(ctx, reader, tc.host)
			if err == nil || !strings.Contains(err.Error(), "does not open") {
				t.Fatalf("a token in another place: %v, want the fixed open error", err)
			}
			if strings.Contains(err.Error(), envsPlantedToken) {
				t.Fatalf("the error shows the token: %v", err)
			}
		})
	}
}

func TestRepositories(t *testing.T) {
	s := dbtestOpen(t)
	ctx := t.Context()
	own := owner(t, s)

	first, err := s.UpsertRepository(ctx, db.UpsertRepositoryParams{Owner: own, URL: "https://git.example.test/acme/web.git"})
	if err != nil {
		t.Fatal(err)
	}
	if first.URL != "https://git.example.test/acme/web.git" || first.URLKey != "https://git.example.test/acme/web" ||
		first.Host != "git.example.test" || first.FullName != "acme/web" || first.Name != "web" || first.GithubID != nil || first.Private != nil {
		t.Fatalf("repository = %+v", first)
	}
	// Another spelling is the same repository; the URL it was registered with
	// stays, and the listing fields are filled in without losing others.
	id, desc, private := int64(4242), "the website", true
	pushed := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	second, err := s.UpsertRepository(ctx, db.UpsertRepositoryParams{
		Owner: own, URL: "https://GIT.example.test:443/acme/web/", GithubID: &id, Description: &desc, Private: &private, PushedAt: &pushed,
	})
	if err != nil || second.ID != first.ID || second.URL != first.URL {
		t.Fatalf("second spelling: %+v %v", second, err)
	}
	if second.GithubID == nil || *second.GithubID != 4242 || *second.Description != "the website" || !*second.Private || !second.PushedAt.Equal(pushed) {
		t.Fatalf("listing fields: %+v", second)
	}
	// A later registration without listing fields keeps them.
	third, err := s.UpsertRepository(ctx, db.UpsertRepositoryParams{Owner: own, URL: "https://git.example.test/acme/web"})
	if err != nil || third.GithubID == nil || *third.GithubID != 4242 || !third.UpdatedAt.After(first.UpdatedAt) {
		t.Fatalf("third: %+v %v", third, err)
	}
	if n := count(t, s, `SELECT count(*) FROM repositories`); n != 1 {
		t.Fatalf("%d repositories, want 1", n)
	}
	// Another account has its own row for the same URL.
	other, err := s.UpsertRepository(ctx, db.UpsertRepositoryParams{Owner: owner(t, s), URL: "https://git.example.test/acme/web"})
	if err != nil || other.ID == first.ID {
		t.Fatalf("other account: %+v %v", other, err)
	}
	if got, err := s.Repository(ctx, own, first.ID); err != nil || got.ID != first.ID {
		t.Fatalf("Repository: %+v %v", got, err)
	}

	// URLs that are not plain https repository URLs.
	for _, bad := range []string{
		"http://git.example.test/a/b", "ssh://git@git.example.test/a/b", "https://user:" + envsPlantedToken + "@git.example.test/a/b",
		"https://git.example.test/a/b?token=" + envsPlantedToken, "https://git.example.test/a", "", "git@git.example.test:a/b.git",
		// A name that still ends in .git after one .git is cut: the CHECK of url_key refuses it.
		"https://git.example.test/a/b.git.git",
	} {
		_, err := s.UpsertRepository(ctx, db.UpsertRepositoryParams{Owner: own, URL: bad})
		if !errors.Is(err, environments.ErrInvalidRepositoryURL) {
			t.Errorf("URL %q: %v", bad, err)
		} else if strings.Contains(err.Error(), envsPlantedToken) {
			t.Errorf("the error quotes the URL: %v", err)
		}
	}
}

func TestRepositoriesByID(t *testing.T) {
	s := dbtestOpen(t)
	ctx := t.Context()
	own := owner(t, s)
	a, b, c := envsRepo(t, s, own, "acme/a"), envsRepo(t, s, own, "acme/b"), envsRepo(t, s, own, "acme/c")
	got, err := s.RepositoriesByID(ctx, own, []uuid.UUID{c.ID, a.ID, c.ID})
	if err != nil || len(got) != 3 || got[0].ID != c.ID || got[1].ID != a.ID || got[2].ID != c.ID {
		t.Fatalf("by id: %+v %v", got, err)
	}
	if got, err := s.RepositoriesByID(ctx, own, nil); err != nil || len(got) != 0 {
		t.Fatalf("no ids: %+v %v", got, err)
	}
	if _, err := s.RepositoriesByID(ctx, own, []uuid.UUID{a.ID, uuid.NewV7(), b.ID}); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("one unknown id: %v", err)
	}
	if _, err := s.RepositoriesByID(ctx, owner(t, s), []uuid.UUID{a.ID}); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("another account's id: %v", err)
	}
}

func TestListRepositories(t *testing.T) {
	s := dbtestOpen(t)
	ctx := t.Context()
	own := owner(t, s)
	byName := map[string]db.Repository{}
	for _, name := range []string{"acme/r3", "acme/r1", "zeta/R2", "acme/r5", "acme/r4", "beta/a_b", "acme/r6"} {
		byName[name] = envsRepo(t, s, own, name)
	}
	names := func(repos []db.Repository) string {
		var out []string
		for _, r := range repos {
			out = append(out, r.FullName)
		}
		return strings.Join(out, " ")
	}

	// Paging: 3, 3, 1, in full name order, and the cursors chain.
	var all []string
	var after *db.RepositoryCursor
	pages := 0
	for {
		page, next, err := s.ListRepositories(ctx, own, db.ListRepositoriesParams{Limit: 3, After: after})
		if err != nil {
			t.Fatal(err)
		}
		pages++
		all = append(all, names(page))
		if next == nil {
			if len(page) != 1 {
				t.Fatalf("last page has %d repositories", len(page))
			}
			break
		}
		if len(page) != 3 || next.FullName != page[2].FullName || next.ID != page[2].ID {
			t.Fatalf("page %d: %v, cursor %+v", pages, names(page), next)
		}
		after = next
		if pages > 5 {
			t.Fatal("paging does not end")
		}
	}
	// The pages together are the unpaged list, in the same order.
	whole, _, err := s.ListRepositories(ctx, own, db.ListRepositoriesParams{Limit: 100})
	if err != nil || len(whole) != 7 || strings.Join(all, " ") != names(whole) {
		t.Fatalf("paged through %q, the whole list is %q (%v)", strings.Join(all, " "), names(whole), err)
	}
	if pages != 3 {
		t.Fatalf("%d pages, want 3", pages)
	}

	// Query: case-insensitive, contains, and % and _ are literal ("_c" would
	// match "ac" of "acme" if _ were a wildcard).
	for query, want := range map[string]int{"r2": 1, "R2": 1, "acme/": 5, "ACME/R": 5, "a_b": 1, "_": 1, "%": 0, "a%b": 0, "_c": 0, "nothing": 0} {
		got, _, err := s.ListRepositories(ctx, own, db.ListRepositoriesParams{Query: query})
		if err != nil || len(got) != want {
			t.Fatalf("query %q: %s %v, want %d", query, names(got), err, want)
		}
	}
	// Filters on a set of ids (the selected ones).
	selected := []uuid.UUID{byName["acme/r1"].ID, byName["acme/r3"].ID}
	in, _, err := s.ListRepositories(ctx, own, db.ListRepositoriesParams{Filter: db.RepositoriesIn, IDs: selected})
	if err != nil || len(in) != 2 {
		t.Fatalf("in: %s %v", names(in), err)
	}
	notIn, _, err := s.ListRepositories(ctx, own, db.ListRepositoriesParams{Filter: db.RepositoriesNotIn, IDs: selected})
	if err != nil || len(notIn) != 5 {
		t.Fatalf("not in: %s %v", names(notIn), err)
	}
	if none, _, err := s.ListRepositories(ctx, own, db.ListRepositoriesParams{Filter: db.RepositoriesIn}); err != nil || len(none) != 0 {
		t.Fatalf("in an empty set: %s %v", names(none), err)
	}
	if every, _, err := s.ListRepositories(ctx, own, db.ListRepositoriesParams{Filter: db.RepositoriesNotIn}); err != nil || len(every) != 7 {
		t.Fatalf("not in an empty set: %s %v", names(every), err)
	}
	// A query and a filter and a cursor together.
	page, next, err := s.ListRepositories(ctx, own, db.ListRepositoriesParams{Query: "acme", Filter: db.RepositoriesNotIn, IDs: selected, Limit: 1})
	if err != nil || len(page) != 1 || next == nil || page[0].FullName != "acme/r4" {
		t.Fatalf("combined: %s %v %v", names(page), next, err)
	}
}
