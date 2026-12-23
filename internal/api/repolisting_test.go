package api

// GET /repos over in-memory stores and a fake GitHub: the groups, the query, the
// cursor, the error answers, and the sync (single flight, cooldown, keys). The
// SQL itself (groups, keyset paging, the batch write) is tested against
// PostgreSQL in internal/db.

import (
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
	"github.com/nathabonfim59/bamboo-raft/internal/githubapi"
)

// rlStore is the fake of RepoListingStore.
type rlStore struct {
	mu       sync.Mutex
	creds    []db.GitCredential
	tokens   map[string]string
	listed   bool // a GitHub listing is stored
	upserts  [][]db.ListedRepository
	params   []db.ListRepositoryGroupsParams
	rows     []db.RepositoryListing
	next     *db.RepositoryGroupCursor
	env      db.Environment
	cfg      environments.Config
	present  map[uuid.UUID]db.Repository
	upsertEr error
	credErr  error
	// versions holds versions other than the current one; afterDefaultEnv runs
	// right after DefaultEnvironment read the environment.
	versions        map[uuid.UUID]environments.Config
	afterDefaultEnv func()
	listCalls       int
}

func (s *rlStore) GitCredentials(context.Context, uuid.UUID) ([]db.GitCredential, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]db.GitCredential(nil), s.creds...), nil
}

func (s *rlStore) GitCredentialForHost(_ context.Context, _ uuid.UUID, host string) (db.GitCredential, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.credErr != nil {
		return db.GitCredential{}, "", s.credErr
	}
	for _, c := range s.creds {
		if c.Host == host {
			return c, s.tokens[host], nil
		}
	}
	return db.GitCredential{}, "", db.ErrNotFound
}

func (s *rlStore) HasGitHubListing(context.Context, uuid.UUID) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.listed, nil
}

func (s *rlStore) UpsertListedRepositories(_ context.Context, _ uuid.UUID, repos []db.ListedRepository) (int, int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.upsertEr != nil {
		return 0, 0, s.upsertEr
	}
	s.upserts = append(s.upserts, repos)
	s.listed = true
	return len(repos), 0, nil
}

func (s *rlStore) ListRepositoryGroups(_ context.Context, _ uuid.UUID, p db.ListRepositoryGroupsParams) ([]db.RepositoryListing, *db.RepositoryGroupCursor, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.params = append(s.params, p)
	s.listCalls++
	return s.rows, s.next, nil
}

func (s *rlStore) DefaultEnvironment(context.Context, uuid.UUID) (db.Environment, error) {
	s.mu.Lock()
	env := s.env
	hook := s.afterDefaultEnv
	s.mu.Unlock()
	if hook != nil {
		hook() // what happens right after the read
	}
	return env, nil
}

// EnvironmentVersionConfig answers for the version it is asked for: the stored
// ones never change. The version of s.env is s.cfg unless s.versions has it.
func (s *rlStore) EnvironmentVersionConfig(_ context.Context, _ uuid.UUID, id uuid.UUID) (db.EnvironmentVersion, environments.Config, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cfg, ok := s.versions[id]; ok {
		return db.EnvironmentVersion{ID: id}, cfg, nil
	}
	if id == s.env.LatestVersionID {
		return db.EnvironmentVersion{ID: id}, s.cfg, nil
	}
	return db.EnvironmentVersion{}, environments.Config{}, db.ErrNotFound
}

func (s *rlStore) RepositoriesPresent(_ context.Context, _ uuid.UUID, ids []uuid.UUID) (map[uuid.UUID]db.Repository, error) {
	out := map[uuid.UUID]db.Repository{}
	for _, id := range ids {
		if r, ok := s.present[id]; ok {
			out[id] = r
		}
	}
	return out, nil
}

func (s *rlStore) upsertCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.upserts)
}

func (s *rlStore) lastParams() db.ListRepositoryGroupsParams {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.params[len(s.params)-1]
}

// rlGitHub is the fake of RepoLister.
type rlGitHub struct {
	calls   atomic.Int64
	tokens  []string
	mu      sync.Mutex
	err     error
	block   chan struct{} // when set, a call waits for it to close
	started chan struct{} // receives one value per call that started
	repos   []githubapi.Repository
}

func (g *rlGitHub) ListRepositories(ctx context.Context, token string) ([]githubapi.Repository, bool, error) {
	g.calls.Add(1)
	g.mu.Lock()
	g.tokens = append(g.tokens, token)
	block, started, err, repos := g.block, g.started, g.err, g.repos
	g.mu.Unlock()
	if started != nil {
		started <- struct{}{}
	}
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return nil, false, &githubapi.Error{Kind: githubapi.KindUnavailable}
		}
	}
	if err != nil {
		return nil, false, err
	}
	return repos, false, nil
}

func (g *rlGitHub) setErr(err error) {
	g.mu.Lock()
	g.err = err
	g.mu.Unlock()
}

type rlHarness struct {
	t     *testing.T
	store *rlStore
	gh    *rlGitHub
	h     *RepoListing
	mux   *http.ServeMux
	logs  *gcLogs
	v1    *compat.Validator
	now   atomic.Int64 // unix seconds
	cred  db.GitCredential

	cancelBase context.CancelFunc
}

var (
	rlEnvID     = uuid.MustParse("018f4b1c-7e2d-7a3b-9c4d-00000000e001")
	rlVersionID = uuid.MustParse("018f4b1c-7e2d-7a3b-9c4d-00000000e002")
)

func newRLHarness(t *testing.T, withGitHub bool) *rlHarness {
	t.Helper()
	return newRLHarnessCtx(t, withGitHub, func() (context.Context, context.CancelFunc) { return t.Context(), func() {} })
}

// newRLHarnessCtx builds the harness with the base context of the syncs made by
// base; rh.cancelBase ends it.
func newRLHarnessCtx(t *testing.T, withGitHub bool, base func() (context.Context, context.CancelFunc)) *rlHarness {
	t.Helper()
	baseCtx, cancelBase := base()
	t.Cleanup(cancelBase)
	rh := &rlHarness{t: t, logs: &gcLogs{}, gh: &rlGitHub{}, v1: compat.Load(t), cancelBase: cancelBase}
	rh.now.Store(1_800_000_000)
	rh.store = &rlStore{
		tokens:  map[string]string{"github.com": gcTestToken, "git.example.test": "other-host-token"},
		env:     db.Environment{ID: rlEnvID, LatestVersionID: rlVersionID, Name: "base", IsDefault: true},
		present: map[uuid.UUID]db.Repository{},
	}
	now := time.Unix(1_800_000_000, 0)
	rh.cred = db.GitCredential{ID: uuid.NewV7(), OwnerID: coreTestOwner, Host: "github.com", Username: "x-access-token", CreatedAt: now, UpdatedAt: now}
	rh.store.creds = []db.GitCredential{{ID: uuid.NewV7(), OwnerID: coreTestOwner, Host: "git.example.test", Username: "u", CreatedAt: now, UpdatedAt: now}}
	if withGitHub {
		rh.store.creds = append(rh.store.creds, rh.cred)
	}
	var err error
	rh.h, err = NewRepoListing(RepoListingOptions{
		Store: rh.store, GitHub: rh.gh, BaseContext: baseCtx, Logger: slog.New(slog.NewJSONHandler(rh.logs, nil)),
		Now: func() time.Time { return time.Unix(rh.now.Load(), 0) },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rh.h.Wait)
	rh.mux = http.NewServeMux()
	RegisterRepoListing(rh.mux, rh.h)
	return rh
}

// get serves GET /api/v1/repos?query and validates the answer against the v1
// document.
func (rh *rlHarness) get(query string) *httptest.ResponseRecorder {
	rh.t.Helper()
	return rh.getCtx(rh.t.Context(), query)
}

func (rh *rlHarness) getCtx(ctx context.Context, query string) *httptest.ResponseRecorder {
	rh.t.Helper()
	target := PathReposListing
	if query != "" {
		target += "?" + query
	}
	req := coreTestRequest("GET", target, nil, coreTestOwner)
	// The request carries the identity and ends when ctx does.
	rctx, cancel := context.WithCancel(req.Context())
	defer cancel()
	context.AfterFunc(ctx, cancel)
	req = req.WithContext(rctx)
	rec := httptest.NewRecorder()
	rh.mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusInternalServerError && ctx.Err() == nil {
		if err := rh.v1.Response("repos", rec.Code, rec.Header(), rec.Body.Bytes()); err != nil {
			rh.t.Errorf("compat: %v", err)
		}
	}
	return rec
}

type rlAnswer struct {
	Type             string  `json:"type"`
	EnvironmentID    string  `json:"environmentId"`
	SubenvironmentID *string `json:"subenvironmentId"`
	Installations    []struct {
		Type             string       `json:"type"`
		AccountLogin     string       `json:"accountLogin"`
		AccountAvatarURL *string      `json:"accountAvatarUrl"`
		Repositories     []Repository `json:"repositories"`
	} `json:"installations"`
	SelectedRepositories []SelectedRepository `json:"selectedRepositories"`
	PageInfo             PageInfo             `json:"pageInfo"`
}

func decodeRL(t *testing.T, rec *httptest.ResponseRecorder) rlAnswer {
	t.Helper()
	if rec.Code != 200 {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	var a rlAnswer
	if err := json.Unmarshal(rec.Body.Bytes(), &a); err != nil {
		t.Fatal(err)
	}
	return a
}

func rlRow(kind int, key, login, full string, typ, avatar *string) db.RepositoryListing {
	name := full[strings.LastIndexByte(full, '/')+1:]
	return db.RepositoryListing{
		Repository: db.Repository{ID: uuid.NewV7(), OwnerID: coreTestOwner, URL: "https://github.com/" + full, Host: "github.com", FullName: full, Name: name},
		GroupKind:  kind, GroupKey: key, GroupLogin: login, GroupType: typ, GroupAvatarURL: avatar,
	}
}

func TestReposNoGitCredentialIsConflict(t *testing.T) {
	rh := newRLHarness(t, false)
	rh.store.creds = nil
	rec := rh.get("")
	var env struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	json.Unmarshal(rec.Body.Bytes(), &env)
	if rec.Code != 409 || env.Code != "conflict" || env.Message != MessageNoGitCredential {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	if rh.gh.calls.Load() != 0 {
		t.Fatal("GitHub was asked")
	}
}

func TestReposGroupsAndSelection(t *testing.T) {
	rh := newRLHarness(t, true)
	rh.store.listed = true
	avatar := "https://avatars.example.test/acme"
	org, user := "Organization", "User"
	rh.store.rows = []db.RepositoryListing{
		rlRow(db.GroupGitHubAccount, "acme", "acme", "acme/api", &org, &avatar),
		rlRow(db.GroupGitHubAccount, "acme", "acme", "ACME/extra", &org, &avatar),
		rlRow(db.GroupGitHubAccount, "zed", "zed", "zed/tool", &user, nil),
		rlRow(db.GroupGitHubAccount, "ghost", "ghost", "ghost/only-url", nil, nil),
		rlRow(db.GroupHost, "acme", "acme", "team/x", nil, nil),
		rlRow(db.GroupHost, "git.example.test", "git.example.test", "team/one", nil, &avatar),
		rlRow(db.GroupHost, "git.example.test", "git.example.test", "team/two", nil, nil),
	}
	cur := db.RepositoryGroupCursor{GroupKind: db.GroupHost, GroupKey: "git.example.test", FullName: "team/two", ID: uuid.NewV7()}
	rh.store.next = &cur

	sel1, sel2, gone := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	rh.store.cfg = environments.Config{Repositories: []environments.Repository{
		{RepositoryID: sel2, BaseBranch: "dev", SetupScript: "echo hi", SetupBlocking: true},
		{RepositoryID: gone, BaseBranch: "main"},
		{RepositoryID: sel1, BaseBranch: "main"},
	}}
	rh.store.present[sel1] = db.Repository{ID: sel1, URL: "https://github.com/a/one", FullName: "a/one", Name: "one"}
	rh.store.present[sel2] = db.Repository{ID: sel2, URL: "https://github.com/a/two", FullName: "a/two", Name: "two"}

	a := decodeRL(t, rh.get("limit=7"))
	if a.Type != "repos.list" || a.EnvironmentID != rlVersionID.String() || a.SubenvironmentID == nil || *a.SubenvironmentID != rlEnvID.String() {
		t.Fatalf("envelope = %+v", a)
	}
	// Groups are cut where the kind or key changes; a host named like a login is another group.
	type g struct{ typ, login string }
	var got []g
	for _, in := range a.Installations {
		got = append(got, g{in.Type, in.AccountLogin})
	}
	want := []g{{"Organization", "acme"}, {"User", "zed"}, {"Unknown", "ghost"}, {"Host", "acme"}, {"Host", "git.example.test"}}
	if len(got) != len(want) {
		t.Fatalf("groups = %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("groups = %v, want %v", got, want)
		}
	}
	if len(a.Installations[0].Repositories) != 2 || len(a.Installations[4].Repositories) != 2 {
		t.Fatalf("installations = %+v", a.Installations)
	}
	if a.Installations[0].AccountAvatarURL == nil || *a.Installations[0].AccountAvatarURL != avatar {
		t.Fatal("the account's avatar is lost")
	}
	if a.Installations[3].AccountAvatarURL != nil || a.Installations[4].AccountAvatarURL != nil {
		t.Fatal("a host has an avatar")
	}
	if r := a.Installations[0].Repositories[0]; r.DatabaseID != rh.store.rows[0].ID.String() || r.FullName != "acme/api" {
		t.Fatalf("repository = %+v", r)
	}
	// The selection is in the environment's order, without the id that is gone.
	if len(a.SelectedRepositories) != 2 || a.SelectedRepositories[0].FullName != "a/two" || a.SelectedRepositories[0].BaseBranch != "dev" ||
		a.SelectedRepositories[0].SetupScript != "echo hi" || !a.SelectedRepositories[0].SetupBlocking || a.SelectedRepositories[1].FullName != "a/one" {
		t.Fatalf("selected = %+v", a.SelectedRepositories)
	}
	// The cursor of the page round-trips into the next request.
	if a.PageInfo.NextCursor == nil || !a.PageInfo.HasMore || a.PageInfo.Limit != 7 {
		t.Fatalf("pageInfo = %+v", a.PageInfo)
	}
	back, ok := decodeRepoCursor(*a.PageInfo.NextCursor)
	if !ok || back != cur {
		t.Fatalf("cursor = %+v %v, want %+v", back, ok, cur)
	}
	rh.store.next = nil
	b := decodeRL(t, rh.get("cursor="+*a.PageInfo.NextCursor))
	if p := rh.store.lastParams(); p.After == nil || *p.After != cur || p.Limit != 100 || !p.Descending {
		t.Fatalf("params = %+v", p)
	}
	if b.PageInfo.NextCursor != nil || b.PageInfo.HasMore {
		t.Fatalf("the last page has a cursor: %+v", b.PageInfo)
	}
	// The selection is not paged and not filtered by q.
	c := decodeRL(t, rh.get("q=nothing"))
	if len(c.SelectedRepositories) != 2 {
		t.Fatalf("selected under q = %d", len(c.SelectedRepositories))
	}

	// Nothing here asked GitHub: a listing was stored and no sync was requested.
	if rh.gh.calls.Load() != 0 {
		t.Fatal("GitHub was asked")
	}
}

// rlCursor is the wire form of a cursor whose JSON is raw.
func rlCursor(raw string) string { return base64.RawURLEncoding.EncodeToString([]byte(raw)) }

func TestReposQuery(t *testing.T) {
	rh := newRLHarness(t, false)
	sel := uuid.NewV7()
	rh.store.cfg = environments.Config{Repositories: []environments.Repository{{RepositoryID: sel, BaseBranch: "main"}}}
	// Parameters that reach the store.
	for _, tc := range []struct {
		query string
		check func(db.ListRepositoryGroupsParams) bool
	}{
		{"", func(p db.ListRepositoryGroupsParams) bool {
			return p.Limit == 100 && p.Descending && p.Query == "" && p.Filter == db.RepositoriesAll && p.After == nil
		}},
		{"sort=asc&limit=200&q=Web", func(p db.ListRepositoryGroupsParams) bool { return !p.Descending && p.Limit == 200 && p.Query == "Web" }},
		{"sort=desc&limit=1", func(p db.ListRepositoryGroupsParams) bool { return p.Descending && p.Limit == 1 }},
		{"selected=true", func(p db.ListRepositoryGroupsParams) bool {
			return p.Filter == db.RepositoriesIn && len(p.IDs) == 1 && p.IDs[0] == sel
		}},
		{"selected=false", func(p db.ListRepositoryGroupsParams) bool {
			return p.Filter == db.RepositoriesNotIn && len(p.IDs) == 1 && p.IDs[0] == sel
		}},
		{"cursor=", func(p db.ListRepositoryGroupsParams) bool { return p.After == nil }},
		{"q=" + strings.Repeat("a", 200), func(p db.ListRepositoryGroupsParams) bool { return len(p.Query) == 200 }},
	} {
		if rec := rh.get(tc.query); rec.Code != 200 {
			t.Fatalf("%q: %d %s", tc.query, rec.Code, rec.Body)
		}
		if p := rh.store.lastParams(); !tc.check(p) {
			t.Fatalf("%q: params = %+v", tc.query, p)
		}
	}
	// Query parameters outside the contract.
	for _, query := range []string{
		"limit=0", "limit=201", "limit=-1", "limit=x", "limit=1&limit=2", "sort=up", "sync=1", "sync=TRUE", "sync=yes", "selected=maybe",
		"cursor=!!!", "cursor=e30", "cursor=" + "eyJnIjo5LCJrIjoiYSIsImYiOiJiIiwiaSI6IjAxOGY0YjFjLTdlMmQtN2EzYi05YzRkLTAwMDAwMDAwZTAwMSJ9",
		"q=" + strings.Repeat("a", 201), "bogus=1", "q=%zz", "a;b",
		// Text the database cannot hold: NUL and bytes that are not UTF-8.
		"q=%00", "q=a%00b", "q=%ff", "q=%c3%28", "q=%ed%a0%80",
		"cursor=" + rlCursor(`{"g":0,"k":"a\u0000b","f":"x/y","i":"018f4b1c-7e2d-7a3b-9c4d-00000000e001"}`),
		"cursor=" + rlCursor(`{"g":0,"k":"a","f":"x/\u0000","i":"018f4b1c-7e2d-7a3b-9c4d-00000000e001"}`),
		"cursor=" + rlCursor("{\"g\":0,\"k\":\"a\xff\",\"f\":\"x/y\",\"i\":\"018f4b1c-7e2d-7a3b-9c4d-00000000e001\"}"),
		"cursor=" + rlCursor("{\"g\":0,\"k\":\"a\",\"f\":\"x/\xc3\",\"i\":\"018f4b1c-7e2d-7a3b-9c4d-00000000e001\"}"),
	} {
		before := rh.store.listCalls
		rec := rh.get(query)
		if rec.Code != 400 || !strings.Contains(rec.Body.String(), `"invalid_query"`) {
			t.Fatalf("%q: %d %s", query, rec.Code, rec.Body)
		}
		if rh.store.listCalls != before {
			t.Fatalf("%q: the store was asked", query)
		}
	}
	// Text that is valid stays valid: multi-byte letters in q.
	if rec := rh.get("q=%C3%A7%E6%97%A5"); rec.Code != 200 {
		t.Fatalf("a UTF-8 q: %d %s", rec.Code, rec.Body)
	}
}

func TestReposSyncRules(t *testing.T) {
	t.Run("an account without a github.com credential never asks GitHub, sync included", func(t *testing.T) {
		rh := newRLHarness(t, false)
		for _, q := range []string{"", "sync=true", "sync=true&limit=5"} {
			if rec := rh.get(q); rec.Code != 200 {
				t.Fatalf("%q: %d %s", q, rec.Code, rec.Body)
			}
		}
		if rh.gh.calls.Load() != 0 {
			t.Fatalf("GitHub was asked %d times", rh.gh.calls.Load())
		}
	})
	t.Run("no stored listing yet: the first GET syncs, the next do not", func(t *testing.T) {
		rh := newRLHarness(t, true)
		rh.gh.repos = []githubapi.Repository{{ID: 1, Name: "web", FullName: "acme/web", URL: "https://github.com/acme/web", AccountLogin: "acme", AccountType: "Organization", Permissions: "push"}}
		for range 3 {
			if rec := rh.get(""); rec.Code != 200 {
				t.Fatalf("%d %s", rec.Code, rec.Body)
			}
		}
		if rh.gh.calls.Load() != 1 || rh.store.upsertCount() != 1 {
			t.Fatalf("%d fetches, %d writes", rh.gh.calls.Load(), rh.store.upsertCount())
		}
		if len(rh.gh.tokens) != 1 || rh.gh.tokens[0] != gcTestToken {
			t.Fatal("GitHub was not given the account's token")
		}
		up := rh.store.upserts[0]
		if len(up) != 1 || up[0].GithubID != 1 || up[0].URL != "https://github.com/acme/web" || up[0].AccountLogin != "acme" || up[0].Permissions != "push" {
			t.Fatalf("written = %+v", up)
		}
	})
	t.Run("sync=true asks again after the cooldown, not within it", func(t *testing.T) {
		rh := newRLHarness(t, true)
		rh.store.listed = true
		rh.get("sync=true")
		rh.get("sync=true")
		if rh.gh.calls.Load() != 1 {
			t.Fatalf("%d fetches within the cooldown", rh.gh.calls.Load())
		}
		rh.now.Add(int64(DefaultSyncCooldown/time.Second) + 1)
		rh.get("sync=true")
		if rh.gh.calls.Load() != 2 {
			t.Fatalf("%d fetches after the cooldown", rh.gh.calls.Load())
		}
	})
	t.Run("a replaced token is a new key: it is not cooled down by the old one", func(t *testing.T) {
		rh := newRLHarness(t, true)
		rh.store.listed = true
		rh.get("sync=true")
		rh.store.mu.Lock()
		for i := range rh.store.creds {
			if rh.store.creds[i].Host == "github.com" {
				rh.store.creds[i].UpdatedAt = rh.store.creds[i].UpdatedAt.Add(time.Second)
			}
		}
		rh.store.tokens["github.com"] = "replacement-token-1"
		rh.store.mu.Unlock()
		rh.get("sync=true")
		if rh.gh.calls.Load() != 2 || rh.gh.tokens[1] != "replacement-token-1" {
			t.Fatalf("%d fetches, tokens %d", rh.gh.calls.Load(), len(rh.gh.tokens))
		}
		rh.get("sync=true") // the new key is cooled down in its turn
		if rh.gh.calls.Load() != 2 {
			t.Fatalf("%d fetches", rh.gh.calls.Load())
		}
	})
	t.Run("a failure of GitHub is remembered for its time, then tried again", func(t *testing.T) {
		rh := newRLHarness(t, true)
		rh.store.listed = true
		rh.gh.setErr(&githubapi.Error{Kind: githubapi.KindUnavailable, Status: 502})
		if rec := rh.get("sync=true"); rec.Code != 502 {
			t.Fatalf("%d", rec.Code)
		}
		rh.gh.setErr(nil)
		if rec := rh.get("sync=true"); rec.Code != 502 || rh.gh.calls.Load() != 1 {
			t.Fatalf("%d, %d fetches: the failure was not answered from memory", rec.Code, rh.gh.calls.Load())
		}
		rh.now.Add(int64(failureMemo/time.Second) + 1)
		if rec := rh.get("sync=true"); rec.Code != 200 {
			t.Fatalf("%d %s", rec.Code, rec.Body)
		}
		if rh.gh.calls.Load() != 2 {
			t.Fatalf("%d fetches", rh.gh.calls.Load())
		}
	})
	t.Run("a failed sync keeps the stored listing", func(t *testing.T) {
		rh := newRLHarness(t, true)
		rh.store.listed = true
		rh.gh.setErr(&githubapi.Error{Kind: githubapi.KindUnavailable})
		if rec := rh.get("sync=true"); rec.Code != 502 {
			t.Fatalf("%d", rec.Code)
		}
		if rh.store.upsertCount() != 0 {
			t.Fatal("a failed sync wrote")
		}
		rows := len(rh.store.rows)
		// Without sync the stored rows still answer.
		if rec := rh.get(""); rec.Code != 200 {
			t.Fatalf("%d", rec.Code)
		}
		if len(rh.store.rows) != rows {
			t.Fatal("rows changed")
		}
	})
	t.Run("a write that fails is an internal error, and not remembered", func(t *testing.T) {
		rh := newRLHarness(t, true)
		rh.store.listed = true
		rh.store.upsertEr = errors.New("db down")
		if rec := rh.get("sync=true"); rec.Code != 500 || strings.Contains(rec.Body.String(), "db down") {
			t.Fatalf("%d %s", rec.Code, rec.Body)
		}
		rh.store.upsertEr = nil
		if rec := rh.get("sync=true"); rec.Code != 200 {
			t.Fatalf("%d", rec.Code)
		}
	})
	t.Run("the credential was deleted meanwhile", func(t *testing.T) {
		rh := newRLHarness(t, true)
		rh.store.listed = true
		rh.store.credErr = db.ErrNotFound
		rec := rh.get("sync=true")
		if rec.Code != 409 || !strings.Contains(rec.Body.String(), MessageNoGitCredential) {
			t.Fatalf("%d %s", rec.Code, rec.Body)
		}
	})
}

func TestReposGitHubErrorAnswers(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		status int
		code   string
		retry  string
	}{
		{"token refused", &githubapi.Error{Kind: githubapi.KindRejected, Status: 401}, 409, "git_credential_rejected", ""},
		{"forbidden", &githubapi.Error{Kind: githubapi.KindRejected, Status: 403}, 409, "git_credential_rejected", ""},
		{"rate limit", &githubapi.Error{Kind: githubapi.KindRateLimited, Status: 429, RetryAfter: 90 * time.Second}, 503, "github_rate_limited", "90"},
		{"unreachable", &githubapi.Error{Kind: githubapi.KindUnavailable}, 502, "github_unavailable", ""},
		{"server error", &githubapi.Error{Kind: githubapi.KindUnavailable, Status: 500}, 502, "github_unavailable", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rh := newRLHarness(t, true)
			rh.gh.setErr(tc.err)
			rec := rh.get("") // no stored listing: the first GET syncs
			var env struct {
				Code  string `json:"code"`
				Error struct {
					Details map[string]any `json:"details"`
				} `json:"error"`
			}
			json.Unmarshal(rec.Body.Bytes(), &env)
			if rec.Code != tc.status || env.Code != tc.code || rec.Header().Get("Retry-After") != tc.retry {
				t.Fatalf("%d %s (Retry-After %q)", rec.Code, rec.Body, rec.Header().Get("Retry-After"))
			}
			if tc.status == 503 && env.Error.Details["retryAfterSeconds"] != float64(90) {
				t.Fatalf("details = %v", env.Error.Details)
			}
			if tc.status != 409 && env.Error.Details["retryable"] != true {
				t.Fatalf("details = %v", env.Error.Details)
			}
			noToken(t, "the answer", rec.Body.String())
			noToken(t, "the logs", rh.logs.String())
			if rh.store.upsertCount() != 0 {
				t.Fatal("a failed sync wrote")
			}
		})
	}
}

// Callers that arrive while a sync runs wait for it: one fetch, one write. The
// fetch has its own context: the first caller going away does not stop it.
func TestReposSingleFlight(t *testing.T) {
	rh := newRLHarness(t, true)
	rh.gh.block = make(chan struct{})
	rh.gh.started = make(chan struct{}, 8)
	rh.gh.repos = []githubapi.Repository{{ID: 1, Name: "web", FullName: "acme/web", URL: "https://github.com/acme/web"}}

	first, cancelFirst := context.WithCancel(t.Context())
	defer cancelFirst()
	var wg sync.WaitGroup
	codes := make(chan int, 10)
	wg.Go(func() { codes <- rh.getCtx(first, "").Code })
	<-rh.gh.started // the fetch runs
	for range 5 {
		wg.Go(func() { codes <- rh.get("sync=true").Code })
	}
	time.Sleep(50 * time.Millisecond) // let the others join
	cancelFirst()                     // the caller that started it goes away
	time.Sleep(50 * time.Millisecond)
	if rh.store.upsertCount() != 0 {
		t.Fatal("the fetch was not waiting")
	}
	close(rh.gh.block)
	wg.Wait()
	close(codes)
	var ok int
	for c := range codes {
		if c == 200 {
			ok++
		}
	}
	if ok < 5 { // the first caller's answer is its own (cancelled) business
		t.Fatalf("%d of 6 answers were 200", ok)
	}
	if rh.gh.calls.Load() != 1 || rh.store.upsertCount() != 1 {
		t.Fatalf("%d fetches, %d writes", rh.gh.calls.Load(), rh.store.upsertCount())
	}
}

// A sync of a replaced token does not join the sync of the old one.
func TestReposReplacedTokenDoesNotJoin(t *testing.T) {
	rh := newRLHarness(t, true)
	rh.store.listed = true
	rh.gh.block = make(chan struct{})
	rh.gh.started = make(chan struct{}, 8)
	var wg sync.WaitGroup
	wg.Go(func() { rh.get("sync=true") })
	<-rh.gh.started
	rh.store.mu.Lock()
	for i := range rh.store.creds {
		if rh.store.creds[i].Host == "github.com" {
			rh.store.creds[i].UpdatedAt = rh.store.creds[i].UpdatedAt.Add(time.Second)
		}
	}
	rh.store.tokens["github.com"] = "replacement-token-2"
	rh.store.mu.Unlock()
	wg.Go(func() { rh.get("sync=true") })
	select {
	case <-rh.gh.started: // a second fetch started although the first one runs
	case <-time.After(5 * time.Second):
		t.Fatal("the sync of the new token joined the sync of the old one")
	}
	close(rh.gh.block)
	wg.Wait()
	if rh.gh.calls.Load() != 2 {
		t.Fatalf("%d fetches", rh.gh.calls.Load())
	}
}

func TestReposNeedsAStore(t *testing.T) {
	if _, err := NewRepoListing(RepoListingOptions{}); err == nil {
		t.Fatal("no error without a store")
	}
}

func TestReposWithoutIdentityIsUnauthorized(t *testing.T) {
	rh := newRLHarness(t, true)
	req := coreTestRequest("GET", PathReposListing, nil, uuid.Nil())
	rec := httptest.NewRecorder()
	rh.mux.ServeHTTP(rec, req)
	if rec.Code != 401 {
		t.Fatalf("without an identity: %d", rec.Code)
	}
}

// The id of the answer and the selection are of one version, also when the
// environment changes right after it was read.
func TestReposIdAndSelectionAreOfOneVersion(t *testing.T) {
	rh := newRLHarness(t, true)
	rh.store.listed = true
	first, second := uuid.NewV7(), uuid.NewV7()
	rh.store.cfg = environments.Config{Repositories: []environments.Repository{{RepositoryID: first, BaseBranch: "main"}}}
	rh.store.present[first] = db.Repository{ID: first, URL: "https://github.com/a/first", FullName: "a/first", Name: "first"}
	rh.store.present[second] = db.Repository{ID: second, URL: "https://github.com/a/second", FullName: "a/second", Name: "second"}
	newVersion := uuid.NewV7()
	rh.store.afterDefaultEnv = func() {
		rh.store.mu.Lock()
		defer rh.store.mu.Unlock()
		// A new version becomes the latest, and the old one stays readable.
		rh.store.versions = map[uuid.UUID]environments.Config{
			rlVersionID: rh.store.cfg,
			newVersion:  {Repositories: []environments.Repository{{RepositoryID: second, BaseBranch: "main"}}},
		}
		rh.store.env.LatestVersionID = newVersion
	}
	a := decodeRL(t, rh.get(""))
	if a.EnvironmentID != rlVersionID.String() {
		t.Fatalf("environmentId = %s, want the version that was read", a.EnvironmentID)
	}
	if len(a.SelectedRepositories) != 1 || a.SelectedRepositories[0].FullName != "a/first" {
		t.Fatalf("selected = %+v, want the selection of the version named in the answer", a.SelectedRepositories)
	}
}

// A sync that is running when the base context ends does not hold Wait for its
// own timeout, and writes nothing.
func TestReposWaitReturnsWhenTheBaseContextEnds(t *testing.T) {
	rh := newRLHarnessCtx(t, true, func() (context.Context, context.CancelFunc) { return context.WithCancel(context.Background()) })
	rh.gh.block = make(chan struct{}) // never closed: only the context ends the call
	rh.gh.started = make(chan struct{}, 1)
	done := make(chan int, 1)
	go func() { done <- rh.get("").Code }()
	<-rh.gh.started
	rh.cancelBase()
	waited := make(chan struct{})
	go func() { rh.h.Wait(); close(waited) }()
	select {
	case <-waited:
	case <-time.After(5 * time.Second):
		t.Fatal("Wait did not return after the base context was cancelled")
	}
	if code := <-done; code != 502 {
		t.Fatalf("the waiting call: %d", code)
	}
	if rh.store.upsertCount() != 0 {
		t.Fatal("a cancelled sync wrote")
	}
}
