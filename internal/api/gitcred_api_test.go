package api

// The git credential and repository registration routes over an in-memory store.
// The rows themselves (sealing, one credential per host) are tested against
// PostgreSQL in internal/db.

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// gcTestToken is a fake token. No answer but the credential route's 200, no log
// line and no error may contain it.
const gcTestToken = "ghp_PLANTED-token-9c1e4a7b"

// gcFakeStore is an in-memory GitCredentialStore.
type gcFakeStore struct {
	mu    sync.Mutex
	creds map[uuid.UUID]map[string]*gcFakeCred // owner -> host
	repos map[string]db.Repository             // url key
	err   error
}

type gcFakeCred struct {
	db.GitCredential
	token string
}

func newGCFakeStore() *gcFakeStore {
	return &gcFakeStore{creds: map[uuid.UUID]map[string]*gcFakeCred{}, repos: map[string]db.Repository{}}
}

func (s *gcFakeStore) PutGitCredential(_ context.Context, owner uuid.UUID, host, username, token string) (db.GitCredential, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return db.GitCredential{}, s.err
	}
	host, err := environments.CanonicalHost(host)
	if err != nil {
		return db.GitCredential{}, err
	}
	if err := environments.ValidateGitUsername(username); err != nil {
		return db.GitCredential{}, err
	}
	if err := environments.ValidateGitToken(token); err != nil {
		return db.GitCredential{}, err
	}
	if s.creds[owner] == nil {
		s.creds[owner] = map[string]*gcFakeCred{}
	}
	now := time.Now()
	c := s.creds[owner][host]
	if c == nil {
		c = &gcFakeCred{GitCredential: db.GitCredential{ID: uuid.NewV7(), OwnerID: owner, Host: host, CreatedAt: now}}
		s.creds[owner][host] = c
	}
	c.Username, c.token, c.UpdatedAt = username, token, now
	return c.GitCredential, nil
}

func (s *gcFakeStore) GitCredentials(_ context.Context, owner uuid.UUID) ([]db.GitCredential, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return nil, s.err
	}
	var out []db.GitCredential
	for _, c := range s.creds[owner] {
		out = append(out, c.GitCredential)
	}
	return out, nil
}

func (s *gcFakeStore) DeleteGitCredential(_ context.Context, owner, id uuid.UUID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for host, c := range s.creds[owner] {
		if c.ID == id {
			delete(s.creds[owner], host)
			return nil
		}
	}
	return db.ErrNotFound
}

func (s *gcFakeStore) UpsertRepository(_ context.Context, p db.UpsertRepositoryParams) (db.Repository, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return db.Repository{}, s.err
	}
	u, err := environments.ParseRepositoryURL(p.URL)
	if err != nil {
		return db.Repository{}, err
	}
	if r, ok := s.repos[p.Owner.String()+u.Key]; ok {
		return r, nil
	}
	r := db.Repository{ID: uuid.NewV7(), OwnerID: p.Owner, URL: u.URL, URLKey: u.Key, Host: u.Host, FullName: u.FullName, Name: u.Name,
		CreatedAt: time.Now(), UpdatedAt: time.Now()}
	s.repos[p.Owner.String()+u.Key] = r
	return r, nil
}

// ForHost is the lookup of the credential route's fake.
func (s *gcFakeStore) ForHost(owner uuid.UUID, host string) (db.GitCredential, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	host, err := environments.CanonicalHost(host)
	if err != nil {
		return db.GitCredential{}, "", err
	}
	c := s.creds[owner][host]
	if c == nil {
		return db.GitCredential{}, "", db.ErrNotFound
	}
	return c.GitCredential, c.token, nil
}

// gcLogs captures log lines.
type gcLogs struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *gcLogs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *gcLogs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

type gcHarness struct {
	store *gcFakeStore
	mux   *http.ServeMux
	logs  *gcLogs
	ext   *compat.Validator
}

func newGCHarness(t *testing.T) *gcHarness {
	t.Helper()
	store := newGCFakeStore()
	logs := &gcLogs{}
	h, err := NewGitCredentialHandlers(GitCredentialOptions{Store: store, Logger: slog.New(slog.NewJSONHandler(logs, nil))})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	RegisterGitCredentials(mux, h)
	return &gcHarness{store: store, mux: mux, logs: logs, ext: compat.LoadFile(t, filepath.Join(compat.Root(t), "api", "bbraft-ext.yaml"))}
}

// do serves one request as owner and validates the answer against the
// extension document.
func (h *gcHarness) do(t *testing.T, operation, method, target, body string, owner uuid.UUID) *httptest.ResponseRecorder {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	rec := httptest.NewRecorder()
	h.mux.ServeHTTP(rec, coreTestRequest(method, target, reader, owner))
	if operation != "" && rec.Code != http.StatusInternalServerError {
		if err := h.ext.Response(operation, rec.Code, rec.Header(), rec.Body.Bytes()); err != nil {
			t.Errorf("compat: %v", err)
		}
	}
	return rec
}

// noToken fails when text shows the planted token.
func noToken(t *testing.T, what, text string) {
	t.Helper()
	if strings.Contains(text, gcTestToken) {
		t.Fatalf("%s shows the token", what)
	}
}

func TestGitCredentialsPutListDelete(t *testing.T) {
	h := newGCHarness(t)
	other := uuid.MustParse("018f4b1c-7e2d-7a3b-9c4d-0000000000ff")

	rec := h.do(t, "bbraftPutGitCredential", "POST", PathGitCredentials, `{"host":"GitHub.com:443","token":"`+gcTestToken+`"}`, coreTestOwner)
	if rec.Code != 200 {
		t.Fatalf("put: %d %s", rec.Code, rec.Body)
	}
	noToken(t, "the put answer", rec.Body.String())
	var saved struct {
		Type          string             `json:"type"`
		GitCredential GitCredentialEntry `json:"gitCredential"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &saved); err != nil {
		t.Fatal(err)
	}
	if saved.Type != "git_credential.saved" || saved.GitCredential.Host != "github.com" || saved.GitCredential.Username != DefaultGitUsername {
		t.Fatalf("saved = %+v", saved)
	}
	// The answer has exactly the members of the schema: nothing that says anything of the token.
	var members map[string]any
	json.Unmarshal(rec.Body.Bytes(), &members)
	for k := range members["gitCredential"].(map[string]any) {
		switch k {
		case "id", "host", "username", "createdAt", "updatedAt":
		default:
			t.Fatalf("unexpected member %q", k)
		}
	}

	// A second POST for the host replaces it and keeps its id.
	rec = h.do(t, "bbraftPutGitCredential", "POST", PathGitCredentials, `{"host":"github.com","username":"me","token":"another-token-77"}`, coreTestOwner)
	var again struct {
		GitCredential GitCredentialEntry `json:"gitCredential"`
	}
	json.Unmarshal(rec.Body.Bytes(), &again)
	if rec.Code != 200 || again.GitCredential.ID != saved.GitCredential.ID || again.GitCredential.Username != "me" {
		t.Fatalf("replace: %d %s", rec.Code, rec.Body)
	}
	if _, tok, _ := h.store.ForHost(coreTestOwner, "github.com"); tok != "another-token-77" {
		t.Fatal("the token was not replaced")
	}

	h.do(t, "bbraftPutGitCredential", "POST", PathGitCredentials, `{"host":"git.example.test:8443","token":"zzz"}`, coreTestOwner)
	rec = h.do(t, "bbraftListGitCredentials", "GET", PathGitCredentials, "", coreTestOwner)
	noToken(t, "the list", rec.Body.String())
	if strings.Contains(rec.Body.String(), "another-token-77") || strings.Contains(rec.Body.String(), "zzz") {
		t.Fatal("the list shows a token")
	}
	var list struct {
		GitCredentials []GitCredentialEntry `json:"gitCredentials"`
	}
	json.Unmarshal(rec.Body.Bytes(), &list)
	if len(list.GitCredentials) != 2 {
		t.Fatalf("list = %s", rec.Body)
	}

	// Foreign account on every route: its list is empty, deleting is 404.
	rec = h.do(t, "bbraftListGitCredentials", "GET", PathGitCredentials, "", other)
	if !strings.Contains(rec.Body.String(), `"gitCredentials":[]`) {
		t.Fatalf("foreign list = %s", rec.Body)
	}
	rec = h.do(t, "bbraftDeleteGitCredential", "DELETE", PathGitCredentials+"/"+saved.GitCredential.ID, "", other)
	if rec.Code != 404 {
		t.Fatalf("foreign delete: %d", rec.Code)
	}
	for _, id := range []string{"not-a-uuid", uuid.NewV7().String(), "x%20y"} {
		if rec := h.do(t, "bbraftDeleteGitCredential", "DELETE", PathGitCredentials+"/"+id, "", coreTestOwner); rec.Code != 404 {
			t.Fatalf("delete %q: %d", id, rec.Code)
		}
	}
	rec = h.do(t, "bbraftDeleteGitCredential", "DELETE", PathGitCredentials+"/"+saved.GitCredential.ID, "", coreTestOwner)
	if rec.Code != 200 {
		t.Fatalf("delete: %d %s", rec.Code, rec.Body)
	}
	if rec := h.do(t, "bbraftDeleteGitCredential", "DELETE", PathGitCredentials+"/"+saved.GitCredential.ID, "", coreTestOwner); rec.Code != 404 {
		t.Fatalf("delete twice: %d", rec.Code)
	}

	// Without an identity every route is 401.
	for _, tc := range [][2]string{{"GET", PathGitCredentials}, {"POST", PathGitCredentials}, {"DELETE", PathGitCredentials + "/" + uuid.NewV7().String()}, {"POST", PathRepositories}} {
		rec := h.do(t, "", tc[0], tc[1], `{}`, uuid.Nil())
		if rec.Code != 401 {
			t.Fatalf("%s %s without identity: %d", tc[0], tc[1], rec.Code)
		}
	}
	noToken(t, "the logs", h.logs.String())
}

func TestGitCredentialsRefuseBadInput(t *testing.T) {
	h := newGCHarness(t)
	for _, tc := range []struct {
		name, body string
		status     int
		code       string
	}{
		{"not json", `nope`, 400, "invalid_json"},
		{"array", `[]`, 400, "invalid_json"},
		{"unknown member", `{"host":"github.com","token":"` + gcTestToken + `","x":1}`, 400, "invalid_json"},
		{"token is a number", `{"host":"github.com","token":12}`, 400, "invalid_json"},
		{"host missing", `{"token":"` + gcTestToken + `"}`, 400, "invalid_git_credential"},
		{"host with user info", `{"host":"user@github.com","token":"` + gcTestToken + `"}`, 400, "invalid_git_credential"},
		{"host with a path", `{"host":"github.com/x","token":"` + gcTestToken + `"}`, 400, "invalid_git_credential"},
		{"host with a scheme", `{"host":"https://github.com","token":"` + gcTestToken + `"}`, 400, "invalid_git_credential"},
		{"token missing", `{"host":"github.com"}`, 400, "invalid_git_credential"},
		{"token with a space", `{"host":"github.com","token":"a b"}`, 400, "invalid_git_credential"},
		{"token with a newline", `{"host":"github.com","token":"abc\ndef"}`, 400, "invalid_git_credential"},
		{"token too long", `{"host":"github.com","token":"` + strings.Repeat("a", 4097) + `"}`, 400, "invalid_git_credential"},
		{"username with a control character", `{"host":"github.com","username":"a\u0001","token":"` + gcTestToken + `"}`, 400, "invalid_git_credential"},
		{"body too large", `{"host":"github.com","token":"` + strings.Repeat("a", 20<<10) + `"}`, 400, "invalid_json"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := h.do(t, "bbraftPutGitCredential", "POST", PathGitCredentials, tc.body, coreTestOwner)
			var env struct {
				Code string `json:"code"`
			}
			json.Unmarshal(rec.Body.Bytes(), &env)
			if rec.Code != tc.status || env.Code != tc.code {
				t.Fatalf("%d %s, want %d %s", rec.Code, rec.Body, tc.status, tc.code)
			}
			noToken(t, "the refusal", rec.Body.String())
			if strings.Contains(rec.Body.String(), "a b") {
				t.Fatal("the refusal quotes the token")
			}
		})
	}
	noToken(t, "the logs", h.logs.String())
	if got, _ := h.store.GitCredentials(t.Context(), coreTestOwner); len(got) != 0 {
		t.Fatalf("a refused request stored %d credentials", len(got))
	}
}

func TestGitCredentialsStoreFailureIsSafe(t *testing.T) {
	h := newGCHarness(t)
	h.store.err = context.DeadlineExceeded
	for _, tc := range []struct{ op, method, path, body string }{
		{"bbraftPutGitCredential", "POST", PathGitCredentials, `{"host":"github.com","token":"` + gcTestToken + `"}`},
		{"bbraftListGitCredentials", "GET", PathGitCredentials, ""},
		{"bbraftRegisterRepository", "POST", PathRepositories, `{"url":"https://git.example.test/a/b"}`},
	} {
		rec := h.do(t, tc.op, tc.method, tc.path, tc.body, coreTestOwner)
		if rec.Code != 500 || !strings.Contains(rec.Body.String(), "http_500") {
			t.Fatalf("%s: %d %s", tc.op, rec.Code, rec.Body)
		}
		noToken(t, "the 500", rec.Body.String())
	}
	noToken(t, "the logs", h.logs.String())
}

func TestRegisterRepository(t *testing.T) {
	h := newGCHarness(t)
	rec := h.do(t, "bbraftRegisterRepository", "POST", PathRepositories, `{"url":"https://git.example.test/team/tool.git"}`, coreTestOwner)
	if rec.Code != 200 {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	var first struct {
		Type       string     `json:"type"`
		Repository Repository `json:"repository"`
	}
	json.Unmarshal(rec.Body.Bytes(), &first)
	if first.Type != "repository.registered" || first.Repository.FullName != "team/tool" || first.Repository.URL != "https://git.example.test/team/tool.git" ||
		first.Repository.Name != "tool" || first.Repository.DatabaseID == "" {
		t.Fatalf("repository = %+v", first)
	}
	// The same repository by another spelling is the same row.
	rec = h.do(t, "bbraftRegisterRepository", "POST", PathRepositories, `{"url":"https://GIT.example.test/team/tool/"}`, coreTestOwner)
	var second struct {
		Repository Repository `json:"repository"`
	}
	json.Unmarshal(rec.Body.Bytes(), &second)
	if rec.Code != 200 || second.Repository.DatabaseID != first.Repository.DatabaseID {
		t.Fatalf("again: %d %s", rec.Code, rec.Body)
	}
	for _, url := range []string{
		"http://git.example.test/a/b", "ssh://git.example.test/a/b", "https://user:Hunter-Two@git.example.test/a/b", "https://git.example.test/a/b?x=1",
		"https://git.example.test/a/b#f", "https://git.example.test/a", "https://git.example.test/", "git@git.example.test:a/b.git", "", "https://git.example.test/a/../b",
	} {
		body, _ := json.Marshal(map[string]string{"url": url})
		rec := h.do(t, "bbraftRegisterRepository", "POST", PathRepositories, string(body), coreTestOwner)
		if rec.Code != 400 || !strings.Contains(rec.Body.String(), `"invalid_url"`) {
			t.Fatalf("%q: %d %s", url, rec.Code, rec.Body)
		}
		// The password has letters a request id never holds (ids.Alphabet is
		// lower case without '-'), so a random requestId can't look like a leak.
		if strings.Contains(url, "Hunter-Two") && strings.Contains(rec.Body.String(), "Hunter-Two") {
			t.Fatalf("%q: the refusal quotes the URL", url)
		}
	}
	for _, body := range []string{`{}`, `{"url":5}`, `{"url":"https://git.example.test/a/b","x":1}`, `[]`, `x`} {
		if rec := h.do(t, "bbraftRegisterRepository", "POST", PathRepositories, body, coreTestOwner); rec.Code != 400 {
			t.Fatalf("%s: %d", body, rec.Code)
		}
	}
	// Another account registers its own row for the same URL.
	other := uuid.MustParse("018f4b1c-7e2d-7a3b-9c4d-0000000000ff")
	rec = h.do(t, "bbraftRegisterRepository", "POST", PathRepositories, `{"url":"https://git.example.test/team/tool"}`, other)
	var theirs struct {
		Repository Repository `json:"repository"`
	}
	json.Unmarshal(rec.Body.Bytes(), &theirs)
	if theirs.Repository.DatabaseID == first.Repository.DatabaseID {
		t.Fatal("two accounts share a repository row")
	}
}

func TestNewGitCredentialHandlersNeedsAStore(t *testing.T) {
	if _, err := NewGitCredentialHandlers(GitCredentialOptions{}); err == nil {
		t.Fatal("no error without a store")
	}
}
