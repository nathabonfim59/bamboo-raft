package db_test

// The repository listing and the batch write of a sync (repositories_listing.go).
// They need BBRAFT_TEST_DATABASE_URL and skip without it.

import (
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// listedRepo is a repository of a GitHub listing.
func listedRepo(id int64, full, login, typ string) db.ListedRepository {
	return db.ListedRepository{
		URL: "https://github.com/" + full, GithubID: id, Description: new("d " + full), Private: id%2 == 0,
		Permissions: "push", PushedAt: new(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)),
		AccountLogin: login, AccountType: typ, AccountAvatarURL: "https://avatars.example.test/" + login,
	}
}

// listAll walks every page with the given params and returns the rows in order.
func listAll(t *testing.T, s *db.Store, own uuid.UUID, p db.ListRepositoryGroupsParams) []db.RepositoryListing {
	t.Helper()
	var all []db.RepositoryListing
	for range 1000 {
		page, next, err := s.ListRepositoryGroups(t.Context(), own, p)
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, page...)
		if next == nil {
			return all
		}
		p.After = next
	}
	t.Fatal("the cursor never ends")
	return nil
}

func fullNames(rows []db.RepositoryListing) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = r.FullName
	}
	return out
}

func TestRepositoryGroups(t *testing.T) {
	s := dbtestOpen(t)
	ctx := t.Context()
	own, other := owner(t, s), owner(t, s)

	if _, _, err := s.UpsertListedRepositories(ctx, own, []db.ListedRepository{
		listedRepo(1, "acme/web", "acme", "Organization"),
		listedRepo(2, "acme/api", "acme", "Organization"),
		listedRepo(3, "zed/tool", "zed", "User"),
	}); err != nil {
		t.Fatal(err)
	}
	// Registered by URL: a github.com row (another letter case of the login), a
	// host of its own, and a host named like a login.
	for _, u := range []string{
		"https://github.com/ACME/extra", "https://git.example.test/team/one", "https://git.example.test/team/two", "https://acme/team/x",
	} {
		if _, err := s.UpsertRepository(ctx, db.UpsertRepositoryParams{Owner: own, URL: u}); err != nil {
			t.Fatal(err)
		}
	}
	// Another account's rows never show.
	if _, _, err := s.UpsertListedRepositories(ctx, other, []db.ListedRepository{listedRepo(9, "acme/theirs", "acme", "Organization")}); err != nil {
		t.Fatal(err)
	}

	rows := listAll(t, s, own, db.ListRepositoryGroupsParams{})
	type g struct {
		kind       int
		key, login string
		typ        string
	}
	var got []string
	groups := map[string]g{}
	for _, r := range rows {
		typ := ""
		if r.GroupType != nil {
			typ = *r.GroupType
		}
		got = append(got, r.FullName)
		groups[r.FullName] = g{r.GroupKind, r.GroupKey, r.GroupLogin, typ}
	}
	// Seven rows in all. Their order inside a group is the database's collation,
	// so only the groups and their order are asserted.
	if len(got) != 7 {
		t.Fatalf("rows = %v", got)
	}
	// "ACME/extra" joins the listed group of acme and takes its type; the host
	// named acme does not.
	if a := groups["ACME/extra"]; a.kind != db.GroupGitHubAccount || a.key != "acme" || a.login != "acme" || a.typ != "Organization" {
		t.Fatalf("URL-registered row of acme: %+v", a)
	}
	if a := groups["acme/web"]; a != groups["ACME/extra"] {
		t.Fatalf("one group, two views: %+v %+v", a, groups["ACME/extra"])
	}
	if a := groups["team/x"]; a.kind != db.GroupHost || a.key != "acme" || a.login != "acme" || a.typ != "" {
		t.Fatalf("host acme: %+v", a)
	}
	if a, b := groups["team/one"], groups["team/two"]; a != b || a.kind != db.GroupHost || a.key != "git.example.test" {
		t.Fatalf("host group: %+v %+v", a, b)
	}
	if groups["zed/tool"].typ != "User" {
		t.Fatalf("zed: %+v", groups["zed/tool"])
	}
	// Group order: acme, zed, then the hosts (acme, git.example.test).
	var order []string
	for _, r := range rows {
		k := fmt.Sprintf("%d/%s", r.GroupKind, r.GroupKey)
		if len(order) == 0 || order[len(order)-1] != k {
			order = append(order, k)
		}
	}
	if !slices.Equal(order, []string{"0/acme", "0/zed", "1/acme", "1/git.example.test"}) {
		t.Fatalf("group order = %v (a group must be contiguous)", order)
	}

	// Descending is the exact reverse.
	desc := listAll(t, s, own, db.ListRepositoryGroupsParams{Descending: true, Limit: 2})
	rev := fullNames(rows)
	slices.Reverse(rev)
	if !slices.Equal(fullNames(desc), rev) {
		t.Fatalf("descending = %v, want %v", fullNames(desc), rev)
	}

	// q looks at the full name and the name, ignoring case and LIKE characters;
	// it does not change what a group is called.
	for _, tc := range []struct {
		q    string
		want []string
	}{
		{"WEB", []string{"acme/web"}},
		{"team", []string{"team/x", "team/one", "team/two"}},
		{"acme/", []string{"acme/api", "ACME/extra", "acme/web"}},
		{"%", nil},
		{"_", nil},
		{"nothing", nil},
	} {
		got := fullNames(listAll(t, s, own, db.ListRepositoryGroupsParams{Query: tc.q}))
		slices.Sort(got)
		w := slices.Clone(tc.want)
		slices.Sort(w)
		if !slices.Equal(got, w) {
			t.Fatalf("q=%q: %v, want %v", tc.q, got, w)
		}
	}
	if r := listAll(t, s, own, db.ListRepositoryGroupsParams{Query: "extra"}); len(r) != 1 || r[0].GroupType == nil || *r[0].GroupType != "Organization" {
		t.Fatalf("a search changed the group's type: %+v", r)
	}

	// selected: In and NotIn over ids, also with none.
	web := rowByName(rows, "acme/web")
	tool := rowByName(rows, "zed/tool")
	in := fullNames(listAll(t, s, own, db.ListRepositoryGroupsParams{Filter: db.RepositoriesIn, IDs: []uuid.UUID{web.ID, tool.ID}}))
	slices.Sort(in)
	if !slices.Equal(in, []string{"acme/web", "zed/tool"}) {
		t.Fatalf("selected: %v", in)
	}
	if n := len(listAll(t, s, own, db.ListRepositoryGroupsParams{Filter: db.RepositoriesIn})); n != 0 {
		t.Fatalf("selected with none selected: %d rows", n)
	}
	if n := len(listAll(t, s, own, db.ListRepositoryGroupsParams{Filter: db.RepositoriesNotIn, IDs: []uuid.UUID{web.ID, tool.ID}})); n != len(rows)-2 {
		t.Fatalf("not selected: %d rows", n)
	}
	if n := len(listAll(t, s, own, db.ListRepositoryGroupsParams{Filter: db.RepositoriesNotIn})); n != len(rows) {
		t.Fatalf("not selected with none selected: %d rows", n)
	}
	if r := listAll(t, s, other, db.ListRepositoryGroupsParams{}); len(r) != 1 || r[0].FullName != "acme/theirs" {
		t.Fatalf("other account: %+v", r)
	}

	// The limit is bounded.
	if page, _, err := s.ListRepositoryGroups(ctx, own, db.ListRepositoryGroupsParams{Limit: 100000}); err != nil || len(page) != len(rows) {
		t.Fatalf("limit over the maximum: %d rows, %v", len(page), err)
	}
}

func rowByName(rows []db.RepositoryListing, full string) db.RepositoryListing {
	for _, r := range rows {
		if r.FullName == full {
			return r
		}
	}
	panic("no row " + full)
}

// Rows that change between two pages neither repeat nor skip the rows after the
// cursor: it is a key, not an offset.
func TestRepositoryGroupsCursorOverChangingRows(t *testing.T) {
	s := dbtestOpen(t)
	ctx := t.Context()
	own := owner(t, s)
	var seed []db.ListedRepository
	for i := range 10 {
		seed = append(seed, listedRepo(int64(i+1), fmt.Sprintf("acme/r%02d", i*2+10), "acme", "Organization"))
	}
	if _, _, err := s.UpsertListedRepositories(ctx, own, seed); err != nil {
		t.Fatal(err)
	}
	page1, next, err := s.ListRepositoryGroups(ctx, own, db.ListRepositoryGroupsParams{Limit: 4})
	if err != nil || next == nil || len(page1) != 4 {
		t.Fatalf("page 1: %d rows, next %v, %v", len(page1), next, err)
	}
	// One row sorts before the cursor, one inside the rest, one after everything,
	// and one existing row is refreshed.
	if _, _, err := s.UpsertListedRepositories(ctx, own, []db.ListedRepository{
		listedRepo(20, "acme/r00", "acme", "Organization"),
		listedRepo(21, "acme/r15", "acme", "Organization"),
		listedRepo(22, "acme/r99", "acme", "Organization"),
		listedRepo(1, "acme/r10", "acme", "Organization"),
	}); err != nil {
		t.Fatal(err)
	}
	rest := listAll(t, s, own, db.ListRepositoryGroupsParams{Limit: 4, After: next})
	got := fullNames(rest)
	// The first page held r10, r12, r14 and r16; r00 and r15 sort before the
	// cursor and are not seen, r99 sorts after everything and is.
	want := []string{"acme/r18", "acme/r20", "acme/r22", "acme/r24", "acme/r26", "acme/r28", "acme/r99"}
	if !slices.Equal(got, want) {
		t.Fatalf("after the cursor: %v, want %v", got, want)
	}
	// Nothing of the first page comes again.
	for _, r := range page1 {
		if slices.Contains(got, r.FullName) {
			t.Fatalf("%s came on both pages", r.FullName)
		}
	}
}

func TestUpsertListedRepositories(t *testing.T) {
	s := dbtestOpen(t)
	ctx := t.Context()
	own, other := owner(t, s), owner(t, s)

	// Registered by URL first: the sync keeps its id and its URL.
	reg, err := s.UpsertRepository(ctx, db.UpsertRepositoryParams{Owner: own, URL: "https://github.com/acme/web.git"})
	if err != nil {
		t.Fatal(err)
	}
	first := listedRepo(1, "acme/web", "acme", "Organization")
	written, skipped, err := s.UpsertListedRepositories(ctx, own, []db.ListedRepository{
		first,
		listedRepo(2, "acme/api", "acme", "Organization"),
		{URL: "http://github.com/acme/insecure", GithubID: 3},       // not https
		{URL: "https://github.com/acme/noid", GithubID: 0},          // no GitHub id
		{URL: "https://user@github.com/acme/userinfo", GithubID: 4}, // user info
		listedRepo(2, "acme/api", "acme", "Organization"),           // twice: one row
	})
	if err != nil || written != 2 || skipped != 3 {
		t.Fatalf("written %d, skipped %d, %v", written, skipped, err)
	}
	got, err := s.Repository(ctx, own, reg.ID)
	if err != nil || got.URL != "https://github.com/acme/web.git" || got.GithubID == nil || *got.GithubID != 1 || got.AccountLogin == nil || *got.AccountLogin != "acme" {
		t.Fatalf("registered row after the sync: %+v %v", got, err)
	}
	if ok, err := s.HasGitHubListing(ctx, own); err != nil || !ok {
		t.Fatalf("HasGitHubListing = %v %v", ok, err)
	}
	if ok, err := s.HasGitHubListing(ctx, other); err != nil || ok {
		t.Fatalf("HasGitHubListing of an account without = %v %v", ok, err)
	}

	// The listing is authoritative: a cleared description and a changed
	// permission replace what was there.
	again := first
	again.Description, again.Permissions = nil, "admin"
	if _, _, err := s.UpsertListedRepositories(ctx, own, []db.ListedRepository{again}); err != nil {
		t.Fatal(err)
	}
	got, _ = s.Repository(ctx, own, reg.ID)
	if got.Description != nil || got.Permissions == nil || *got.Permissions != "admin" || !got.UpdatedAt.After(reg.UpdatedAt) {
		t.Fatalf("after the second sync: %+v", got)
	}
	// Nothing is deleted: a sync without a repository leaves it.
	if _, _, err := s.UpsertListedRepositories(ctx, own, []db.ListedRepository{listedRepo(5, "acme/new", "acme", "Organization")}); err != nil {
		t.Fatal(err)
	}
	if n := len(listAll(t, s, own, db.ListRepositoryGroupsParams{})); n != 3 {
		t.Fatalf("%d rows, want 3 (nothing is deleted)", n)
	}
	// An empty sync writes nothing and is not an error.
	if w, sk, err := s.UpsertListedRepositories(ctx, own, nil); err != nil || w != 0 || sk != 0 {
		t.Fatalf("empty: %d %d %v", w, sk, err)
	}
}

// Two syncs of one account write the same rows in opposite input orders, many
// times, at once: the rows are written in url_key order, so there is no deadlock.
func TestUpsertListedRepositoriesOppositeOrders(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	var asc []db.ListedRepository
	for i := range 40 {
		asc = append(asc, listedRepo(int64(i+1), fmt.Sprintf("acme/r%02d", i), "acme", "Organization"))
	}
	desc := slices.Clone(asc)
	slices.Reverse(desc)
	var wg sync.WaitGroup
	errs := make(chan error, 40)
	for i := range 20 {
		for _, in := range [][]db.ListedRepository{asc, desc} {
			wg.Go(func() {
				// A small batch of this input, so that every transaction takes many locks.
				_, _, err := s.UpsertListedRepositories(t.Context(), own, in[:30+i%10])
				errs <- err
			})
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("a concurrent sync failed (%v; lock timeout: %v)", err, db.IsLockTimeout(err))
		}
	}
	// The ascending inputs cover r00..r38 and the descending ones r39..r01.
	if n := len(listAll(t, s, own, db.ListRepositoryGroupsParams{})); n != 40 {
		t.Fatalf("%d rows, want 40", n)
	}
}

// A batch larger than one round trip is written whole.
func TestUpsertListedRepositoriesLargeBatch(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	var in []db.ListedRepository
	for i := range 1234 {
		in = append(in, listedRepo(int64(i+1), fmt.Sprintf("acme/r%04d", i), "acme", "Organization"))
	}
	if w, sk, err := s.UpsertListedRepositories(t.Context(), own, in); err != nil || w != 1234 || sk != 0 {
		t.Fatalf("%d %d %v", w, sk, err)
	}
	if n := len(listAll(t, s, own, db.ListRepositoryGroupsParams{Limit: 200})); n != 1234 {
		t.Fatalf("%d rows", n)
	}
}

// TestGitCredentialTokensAreInNoColumn: the token of a credential, the token it
// replaced and the token of one that was deleted are in no column of any table
// after a listing was written, and the one that is kept reads back. The token
// the sync sends to GitHub comes from GitCredentialForHost and is never stored
// again with the repositories.
//
// Needs BBRAFT_TEST_DATABASE_URL.
func TestGitCredentialTokensAreInNoColumn(t *testing.T) {
	s := dbtestOpen(t)
	ctx := t.Context()
	own := owner(t, s)
	const (
		first    = "ghp_PLANTED-listing-first-5d1f7a"
		replaced = "ghp_PLANTED-listing-second-8b3c2e"
		deleted  = "ghp_PLANTED-listing-gone-1e9a40"
	)
	if _, err := s.PutGitCredential(ctx, own, "github.com", "x-access-token", first); err != nil {
		t.Fatal(err)
	}
	cred, err := s.PutGitCredential(ctx, own, "github.com", "x-access-token", replaced)
	if err != nil {
		t.Fatal(err)
	}
	other, err := s.PutGitCredential(ctx, own, "git.example.test", "me", deleted)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteGitCredential(ctx, own, other.ID); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.UpsertListedRepositories(ctx, own, []db.ListedRepository{
		listedRepo(1, "acme/web", "acme", "Organization"),
	}); err != nil {
		t.Fatal(err)
	}
	got, token, err := s.GitCredentialForHost(ctx, own, "github.com")
	if err != nil || token != replaced || got.ID != cred.ID {
		t.Fatalf("credential = %+v, token matches = %v, err = %v", got, token == replaced, err)
	}
	if hits := environmentsScanTables(t, s, first, deleted); len(hits) != 0 {
		t.Fatalf("tokens that were replaced or deleted are in %v", hits)
	}
	if hits := environmentsScanTables(t, s, replaced); len(hits) != 0 {
		t.Fatalf("the token is in clear in %v", hits)
	}
}
