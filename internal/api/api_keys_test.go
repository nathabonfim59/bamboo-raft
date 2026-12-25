package api_test

// The API key handlers against an in-memory store, with every response
// checked against the v1 API document. The PostgreSQL rules (revoke on the next
// request, rotate, usage counts, the revoke at a sandbox's deletion) are in
// api_keys_pg_test.go and internal/db/api_keys_usage_test.go.

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

const (
	apiKeyTestStranger  = "0199a000-0000-7000-8000-0000000000dd"
	apiKeyTestSandbox   = "bx_abcd2345"
	apiKeyTestSandbox2  = "bx_efgh6789"
	apiKeyTestForeign   = "bx_jkmn2345"
	apiKeyTestEnvA      = "0199a000-0000-7000-8000-00000000e001"
	apiKeyTestEnvB      = "0199a000-0000-7000-8000-00000000e002"
	apiKeyTestForeignEn = "0199a000-0000-7000-8000-00000000e0ff"
	apiKeyTestPrefix    = "bmb_"
)

// apiKeyTestNow is the handlers' clock.
var apiKeyTestNow = time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)

// apiKeyTestStore keeps keys in memory with the database's rules.
type apiKeyTestStore struct {
	keys         []db.APIKey
	secrets      map[uuid.UUID]string
	sandboxes    map[string]uuid.UUID
	environments map[uuid.UUID]uuid.UUID
	// access and orgs are the access lists of org environments and the orgs of
	// a person.
	access  map[uuid.UUID]db.ResourceAccess
	orgs    map[uuid.UUID][]db.OrgMembership
	usage   map[uuid.UUID]db.APIKeyUsage
	created map[uuid.UUID][]db.CreatedSandbox
	// err, when set, fails every call with an error that repeats its input.
	err error
}

func apiKeyTestNewStore() *apiKeyTestStore {
	owner := uuid.MustParse(coreCompatOwner)
	stranger := uuid.MustParse(apiKeyTestStranger)
	s := &apiKeyTestStore{}
	s.secrets = map[uuid.UUID]string{}
	s.sandboxes = map[string]uuid.UUID{apiKeyTestSandbox: owner, apiKeyTestSandbox2: owner, apiKeyTestForeign: stranger}
	s.environments = map[uuid.UUID]uuid.UUID{
		uuid.MustParse(apiKeyTestEnvA):      owner,
		uuid.MustParse(apiKeyTestEnvB):      owner,
		uuid.MustParse(apiKeyTestForeignEn): stranger,
	}
	s.usage = map[uuid.UUID]db.APIKeyUsage{}
	s.created = map[uuid.UUID][]db.CreatedSandbox{}
	s.access = map[uuid.UUID]db.ResourceAccess{}
	s.orgs = map[uuid.UUID][]db.OrgMembership{}
	return s
}

// seed adds a key of owner as the server would have made it.
func (s *apiKeyTestStore) seed(owner, name string, actions []string, sandboxes []string, envs []string, expires *time.Time) db.APIKey {
	id := uuid.NewV7()
	var key db.APIKey
	key.ID = id
	key.AccountID = uuid.MustParse(owner)
	key.Name = name
	key.Prefix = apiKeyTestPrefix
	key.CreatedAt = apiKeyTestNow.Add(-time.Duration(len(s.keys)+1) * time.Hour)
	key.PublicID = db.APIKeyPublicID(id)
	key.CredentialLane = db.CredentialScoped
	key.KeyLastFour = "abcd"
	key.ExpiresAt = expires
	key.Actions = actions
	key.SandboxIDs = sandboxes
	for _, env := range envs {
		key.EnvironmentIDs = append(key.EnvironmentIDs, uuid.MustParse(env))
	}
	s.keys = append(s.keys, key)
	s.secrets[id] = apiKeyTestPrefix + "seed" + strings.ReplaceAll(id.String(), "-", "")
	return key
}

func (s *apiKeyTestStore) newSecret() string {
	return apiKeyTestPrefix + strings.ReplaceAll(uuid.NewV4().String(), "-", "")
}

func (s *apiKeyTestStore) find(owner uuid.UUID, publicID string) (int, error) {
	if s.err != nil {
		return 0, fmt.Errorf("store: %w", s.err)
	}
	i := slices.IndexFunc(s.keys, func(k db.APIKey) bool { return k.PublicID == publicID && k.AccountID == owner })
	if i < 0 {
		return 0, db.ErrNotFound
	}
	return i, nil
}

func (s *apiKeyTestStore) CreateAPIKey(_ context.Context, owner uuid.UUID, p db.NewAPIKey) (db.APIKey, string, error) {
	if s.err != nil {
		return db.APIKey{}, "", fmt.Errorf("store: %w", s.err)
	}
	id := uuid.NewV7()
	secret := s.newSecret()
	var key db.APIKey
	key.ID = id
	key.AccountID = owner
	key.Name = p.Name
	key.Prefix = p.Prefix
	key.CreatedAt = apiKeyTestNow
	key.PublicID = db.APIKeyPublicID(id)
	key.CredentialLane = db.CredentialScoped
	key.KeyLastFour = secret[len(secret)-4:]
	key.ExpiresAt = p.ExpiresAt
	key.Actions = p.Actions
	key.SandboxIDs = p.SandboxIDs
	key.EnvironmentIDs = p.EnvironmentIDs
	key.ParentKeyID = p.ParentKeyID
	s.keys = append(s.keys, key)
	s.secrets[id] = secret
	return key, secret, nil
}

func (s *apiKeyTestStore) APIKeys(_ context.Context, owner uuid.UUID) ([]db.APIKey, error) {
	if s.err != nil {
		return nil, fmt.Errorf("store: %w", s.err)
	}
	var out []db.APIKey
	for _, k := range s.keys {
		if k.AccountID == owner {
			out = append(out, k)
		}
	}
	return out, nil
}

func (s *apiKeyTestStore) APIKeyByPublicID(_ context.Context, owner uuid.UUID, publicID string) (db.APIKey, error) {
	i, err := s.find(owner, publicID)
	if err != nil {
		return db.APIKey{}, err
	}
	return s.keys[i], nil
}

func (s *apiKeyTestStore) RevokeAPIKey(_ context.Context, owner uuid.UUID, publicID string) (db.APIKey, error) {
	i, err := s.find(owner, publicID)
	if err != nil {
		return db.APIKey{}, err
	}
	if s.keys[i].RevokedAt == nil {
		s.keys[i].RevokedAt = new(apiKeyTestNow)
	}
	return s.keys[i], nil
}

func (s *apiKeyTestStore) RotateAPIKey(_ context.Context, owner uuid.UUID, publicID, prefix string) (db.APIKey, string, error) {
	i, err := s.find(owner, publicID)
	if err != nil {
		return db.APIKey{}, "", err
	}
	switch {
	case s.keys[i].Revoked():
		return db.APIKey{}, "", db.ErrKeyRevoked
	case s.keys[i].Expired(apiKeyTestNow):
		return db.APIKey{}, "", db.ErrKeyExpired
	}
	secret := s.newSecret()
	s.secrets[s.keys[i].ID] = secret
	s.keys[i].KeyLastFour = secret[len(secret)-4:]
	s.keys[i].Prefix = prefix
	return s.keys[i], secret, nil
}

func (s *apiKeyTestStore) APIKeyUsages(_ context.Context, owner uuid.UUID, ids []uuid.UUID) (map[uuid.UUID]db.APIKeyUsage, error) {
	if s.err != nil {
		return nil, fmt.Errorf("store: %w", s.err)
	}
	out := map[uuid.UUID]db.APIKeyUsage{}
	for _, k := range s.keys {
		if k.AccountID == owner && slices.Contains(ids, k.ID) {
			out[k.ID] = s.usage[k.ID]
		}
	}
	return out, nil
}

func (s *apiKeyTestStore) APIKeyCreated(_ context.Context, owner, id uuid.UUID) ([]db.CreatedSandbox, error) {
	if s.err != nil {
		return nil, fmt.Errorf("store: %w", s.err)
	}
	i := slices.IndexFunc(s.keys, func(k db.APIKey) bool { return k.ID == id && k.AccountID == owner })
	if i < 0 {
		return nil, nil
	}
	return s.created[id], nil
}

// APIKeyMeters measures nothing: this store has no sandboxes that ran.
func (s *apiKeyTestStore) APIKeyMeters(context.Context, uuid.UUID, []uuid.UUID, time.Time, time.Time) (map[uuid.UUID]db.UsageMeter, error) {
	if s.err != nil {
		return nil, fmt.Errorf("store: %w", s.err)
	}
	return nil, nil
}

func (s *apiKeyTestStore) Sandbox(_ context.Context, owner uuid.UUID, id string) (db.Sandbox, error) {
	if s.err != nil {
		return db.Sandbox{}, fmt.Errorf("store: %w", s.err)
	}
	if s.sandboxes[id] != owner {
		return db.Sandbox{}, db.ErrNotFound
	}
	return db.Sandbox{ID: id, OwnerID: owner}, nil
}

func (s *apiKeyTestStore) Environment(_ context.Context, owner, id uuid.UUID) (db.Environment, error) {
	if s.err != nil {
		return db.Environment{}, fmt.Errorf("store: %w", s.err)
	}
	if got, ok := s.environments[id]; !ok || got != owner {
		return db.Environment{}, db.ErrNotFound
	}
	return db.Environment{ID: id, OwnerID: owner, Access: s.access[id]}, nil
}

func (s *apiKeyTestStore) PersonOrgs(_ context.Context, person uuid.UUID) ([]db.OrgMembership, error) {
	if s.err != nil {
		return nil, fmt.Errorf("store: %w", s.err)
	}
	return s.orgs[person], nil
}

// apiKeyTestAPI is the handlers on a mux, with the log they wrote.
type apiKeyTestAPI struct {
	mux   *http.ServeMux
	logs  *bytes.Buffer
	store *apiKeyTestStore
}

func apiKeyTestNew(t *testing.T, store *apiKeyTestStore) apiKeyTestAPI {
	t.Helper()
	logs := &bytes.Buffer{}
	handlers, err := api.NewAPIKeyHandlers(api.APIKeyOptions{
		Store:  store,
		Prefix: apiKeyTestPrefix,
		Logger: slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Now:    func() time.Time { return apiKeyTestNow },
	})
	if err != nil {
		t.Fatalf("NewAPIKeyHandlers: %v", err)
	}
	mux := http.NewServeMux()
	api.RegisterAPIKeys(mux, handlers)
	return apiKeyTestAPI{mux: mux, logs: logs, store: store}
}

// apiKeyTestIdentity is the identity the server makes of a stored key.
func apiKeyTestIdentity(k db.APIKey) auth.Identity {
	var identity auth.Identity
	identity.Owner = k.AccountID.String()
	identity.KeyID = k.ID.String()
	identity.KeyPublicID = k.PublicID
	identity.Actions = slices.Clone(k.Actions)
	identity.SandboxIDs = slices.Clone(k.SandboxIDs)
	if k.EnvironmentIDs != nil {
		identity.EnvironmentIDs = []string{}
		for _, id := range k.EnvironmentIDs {
			identity.EnvironmentIDs = append(identity.EnvironmentIDs, id.String())
		}
	}
	if k.OrgID != nil {
		identity.OrgID = k.OrgID.String()
	}
	if k.ExpiresAt != nil {
		identity.ExpiresAt = *k.ExpiresAt
	}
	return identity
}

// serve runs one request as identity (nil: no identity).
func (a apiKeyTestAPI) serve(method, target, body string, identity *auth.Identity) *httptest.ResponseRecorder {
	request := httptest.NewRequest(method, target, strings.NewReader(body))
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	if identity != nil {
		request = request.WithContext(auth.WithIdentity(request.Context(), *identity))
	}
	recorder := httptest.NewRecorder()
	a.mux.ServeHTTP(recorder, request)
	return recorder
}

// call serves one request as key and checks the answer against the document's
// operation.
func (a apiKeyTestAPI) call(t *testing.T, key db.APIKey, operation, method, target, body string, status int) *httptest.ResponseRecorder {
	t.Helper()
	identity := apiKeyTestIdentity(key)
	return a.callAs(t, &identity, operation, method, target, body, status)
}

func (a apiKeyTestAPI) callAs(t *testing.T, identity *auth.Identity, operation, method, target, body string, status int) *httptest.ResponseRecorder {
	t.Helper()
	recorder := a.serve(method, target, body, identity)
	if recorder.Code != status {
		t.Fatalf("%s %s %s: status = %d, want %d: %s", method, target, body, recorder.Code, status, recorder.Body)
	}
	coreCompatAssert(t, coreCompatValidators(t), operation, status, recorder)
	return recorder
}

// apiKeyTestWantError asserts the code of a refusal, and the scope detail when
// scope is not empty.
func apiKeyTestWantError(t *testing.T, recorder *httptest.ResponseRecorder, code, scope string) {
	t.Helper()
	var out struct {
		Code  string `json:"code"`
		Error struct {
			Details map[string]any `json:"details"`
		} `json:"error"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &out); err != nil || out.Code != code {
		t.Fatalf("code = %q (%v), want %q: %s", out.Code, err, code, recorder.Body)
	}
	if scope != "" && out.Error.Details["scope"] != scope {
		t.Fatalf("details.scope = %v, want %q", out.Error.Details["scope"], scope)
	}
}

func apiKeyTestDecode[T any](t *testing.T, recorder *httptest.ResponseRecorder) T {
	t.Helper()
	var out T
	if err := json.Unmarshal(recorder.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode %s: %v", recorder.Body, err)
	}
	return out
}

func apiKeyTestIDs(keys []api.APIKey) []string {
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = k.ID
	}
	return out
}

// apiKeyTestAdmin is a key of the account with every action.
func apiKeyTestAdmin(s *apiKeyTestStore) db.APIKey {
	return s.seed(coreCompatOwner, "admin", []string{"*"}, nil, nil, nil)
}

// TestAPIKeyScopeOrgEnvironment: a key may be limited to an environment of one
// of the person's orgs that they may use, and to no other org's.
func TestAPIKeyScopeOrgEnvironment(t *testing.T) {
	person := uuid.MustParse(coreCompatOwner)
	org := uuid.NewV7()
	other := uuid.NewV7()
	tests := []struct {
		name   string
		role   db.OrgRole // empty: not a member
		access db.ResourceAccess
		status int
	}{
		{"a member, open to every member", db.OrgMember, db.ResourceAccess{}, http.StatusCreated},
		{"a listed member", db.OrgMember, db.ResourceAccess{Restricted: true, Members: []uuid.UUID{person}}, http.StatusCreated},
		{"an unlisted member", db.OrgMember, db.ResourceAccess{Restricted: true, Members: []uuid.UUID{other}}, http.StatusNotFound},
		{"an unlisted admin", db.OrgAdmin, db.ResourceAccess{Restricted: true}, http.StatusCreated},
		{"not a member of the org", "", db.ResourceAccess{}, http.StatusNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := apiKeyTestNewStore()
			env := uuid.NewV7()
			store.environments[env] = org
			store.access[env] = tt.access
			// Another org of the person, listed first: the search goes on past it.
			memberships := []db.OrgMembership{{Org: db.Org{ID: uuid.NewV7()}, Role: db.OrgOwner}}
			if tt.role != "" {
				memberships = append(memberships, db.OrgMembership{Org: db.Org{ID: org}, Role: tt.role})
			}
			store.orgs[person] = memberships
			admin := apiKeyTestAdmin(store)
			a := apiKeyTestNew(t, store)

			identity := apiKeyTestIdentity(admin)
			recorder := a.serve(http.MethodPost, api.PathAPIKeysScoped,
				`{"preset":"ci","environmentIds":["`+env.String()+`"]}`, &identity)
			if recorder.Code != tt.status {
				t.Fatalf("status = %d, want %d: %s", recorder.Code, tt.status, recorder.Body)
			}
		})
	}
}

func TestAPIKeyCreateReturnsSecretOnce(t *testing.T) {
	store := apiKeyTestNewStore()
	admin := apiKeyTestAdmin(store)
	a := apiKeyTestNew(t, store)

	recorder := a.call(t, admin, "createScopedApiKey", http.MethodPost, api.PathAPIKeysScoped,
		`{"name":"ci-runner","preset":"ci","sandboxIds":["`+apiKeyTestSandbox+`"],"environmentIds":["`+apiKeyTestEnvA+`"]}`, http.StatusCreated)
	if got := recorder.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q", got)
	}
	created := apiKeyTestDecode[api.APIKeySecretResponse](t, recorder)
	if created.Type != api.TypeAPIKeyCreated || !strings.HasPrefix(created.Secret, apiKeyTestPrefix) || len(created.Secret) < 32 {
		t.Fatalf("created = %+v", created)
	}
	key := created.APIKey
	wantActions, _ := api.APIKeyPreset("ci")
	switch {
	case !strings.HasPrefix(key.ID, "sak_"), key.Name != "ci-runner", key.CredentialLane != "scoped-v1",
		key.KeyPrefix != apiKeyTestPrefix, key.SandboxID != nil, key.LastUsedAt != nil:
		t.Fatalf("key = %+v", key)
	case !slices.Equal(key.Scope.Actions, wantActions):
		t.Fatalf("scope.actions = %v, want the ci preset %v", key.Scope.Actions, wantActions)
	case key.Scope.Restriction != "limited", key.Scope.Grandfathered:
		t.Fatalf("scope = %+v", key.Scope)
	case key.ExpiresAt == nil || !key.ExpiresAt.Equal(apiKeyTestNow.Add(api.DefaultAPIKeyTTL)):
		t.Fatalf("expiresAt = %v, want the default 30 days from now", key.ExpiresAt)
	case key.Usage.WindowDays != 30 || key.Usage.Requests != 0 || key.Resources.Total != 0:
		t.Fatalf("usage = %+v, resources = %+v", key.Usage, key.Resources)
	}
	if !slices.Equal(apiKeyTestIDs(created.APIKeys), []string{admin.PublicID, key.ID}) {
		t.Fatalf("apiKeys = %v, want the admin key and the new one", apiKeyTestIDs(created.APIKeys))
	}
	stored := store.keys[len(store.keys)-1]
	if stored.ParentKeyID == nil || *stored.ParentKeyID != admin.ID ||
		!slices.Equal(stored.SandboxIDs, []string{apiKeyTestSandbox}) ||
		len(stored.EnvironmentIDs) != 1 || stored.EnvironmentIDs[0].String() != apiKeyTestEnvA ||
		store.secrets[stored.ID] != created.Secret {
		t.Fatalf("stored key = %+v", stored)
	}

	// The secret is in no other answer.
	others := []*httptest.ResponseRecorder{
		a.call(t, admin, "apiKeys", http.MethodGet, api.PathAPIKeys, "", http.StatusOK),
		a.call(t, admin, "apiKeyUsage", http.MethodGet, api.PathAPIKeys+"/"+key.ID+"/usage", "", http.StatusOK),
		a.call(t, admin, "revokeApiKey", http.MethodDelete, api.PathAPIKeys+"/"+key.ID, "", http.StatusOK),
	}
	for _, other := range others {
		if body := other.Body.String(); strings.Contains(body, created.Secret) || strings.Contains(body, `"secret"`) {
			t.Fatalf("a secret is in %s", body)
		}
	}
	if strings.Contains(a.logs.String(), created.Secret) {
		t.Fatal("the secret reached the log")
	}
}

func TestAPIKeyCreateDefaultsAndTTL(t *testing.T) {
	store := apiKeyTestNewStore()
	admin := apiKeyTestAdmin(store)
	a := apiKeyTestNew(t, store)
	tests := []struct {
		name    string
		body    string
		want    *time.Duration // nil: never
		wantNam string
	}{
		{"default ttl and name", `{"preset":"read-only"}`, new(30 * 24 * time.Hour), "API key"},
		{"days", `{"preset":"read-only","ttl":"90d","name":"x"}`, new(90 * 24 * time.Hour), "x"},
		{"hours", `{"preset":"read-only","ttl":"24h","name":"x"}`, new(24 * time.Hour), "x"},
		{"seconds", `{"preset":"read-only","ttl":"3600","name":"x"}`, new(time.Hour), "x"},
		{"the longest", `{"preset":"read-only","ttl":"365d","name":"x"}`, new(365 * 24 * time.Hour), "x"},
		{"never", `{"actions":["exec"],"ttl":"never","name":"x"}`, nil, "x"},
		{"actions are sorted and repeats dropped", `{"actions":["exec","file.read","exec"],"name":"x"}`, new(30 * 24 * time.Hour), "x"},
		{"star alone remains", `{"actions":["exec","*"],"name":"x"}`, new(30 * 24 * time.Hour), "x"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recorder := a.call(t, admin, "createScopedApiKey", http.MethodPost, api.PathAPIKeysScoped, tt.body, http.StatusCreated)
			key := apiKeyTestDecode[api.APIKeySecretResponse](t, recorder).APIKey
			if key.Name != tt.wantNam {
				t.Errorf("name = %q, want %q", key.Name, tt.wantNam)
			}
			switch {
			case tt.want == nil && (key.ExpiresAt != nil || key.Scope.ExpiresAt != nil):
				t.Errorf("expiresAt = %v, want never", key.ExpiresAt)
			case tt.want != nil && (key.ExpiresAt == nil || !key.ExpiresAt.Equal(apiKeyTestNow.Add(*tt.want))):
				t.Errorf("expiresAt = %v, want now + %v", key.ExpiresAt, *tt.want)
			}
			switch tt.name {
			case "actions are sorted and repeats dropped":
				if !slices.Equal(key.Scope.Actions, []string{"exec", "file.read"}) {
					t.Errorf("actions = %v", key.Scope.Actions)
				}
			case "star alone remains":
				if !slices.Equal(key.Scope.Actions, []string{"*"}) {
					t.Errorf("actions = %v", key.Scope.Actions)
				}
			}
		})
	}
}

// TestAPIKeyCreateBodyRefusals: a body that could make a key wider than meant
// is a 400, and a sandbox or environment that is not the account's is a 404.
func TestAPIKeyCreateBodyRefusals(t *testing.T) {
	store := apiKeyTestNewStore()
	admin := apiKeyTestAdmin(store)
	a := apiKeyTestNew(t, store)
	keysBefore := len(store.keys)
	tests := []struct {
		name   string
		body   string
		status int
		code   string
	}{
		{"unknown member", `{"preset":"ci","sandboxId":["` + apiKeyTestSandbox + `"]}`, 400, "invalid_json"},
		{"a misspelled limit", `{"preset":"ci","sandboxIDs":["` + apiKeyTestSandbox + `"]}`, 400, "invalid_json"},
		{"a member in the wrong case", `{"Preset":"ci"}`, 400, "invalid_json"},
		{"empty sandboxIds alone", `{"preset":"ci","sandboxIds":[]}`, 400, "invalid_json"},
		{"empty environmentIds alone", `{"preset":"ci","environmentIds":[]}`, 400, "invalid_json"},
		{"an empty id", `{"preset":"ci","sandboxIds":[""]}`, 400, "invalid_json"},
		{"a limit without preset or actions", `{"sandboxIds":["` + apiKeyTestSandbox + `"]}`, 400, "invalid_json"},
		{"no scope at all", `{"name":"x"}`, 400, "invalid_json"},
		{"an empty object", `{}`, 400, "invalid_json"},
		{"preset and actions", `{"preset":"ci","actions":["exec"]}`, 400, "invalid_json"},
		{"unknown preset", `{"preset":"root"}`, 400, "invalid_json"},
		{"preset of the wrong type", `{"preset":1}`, 400, "invalid_json"},
		{"unknown action", `{"actions":["exec","sandbox.fly"]}`, 400, "invalid_json"},
		{"a near-star action", `{"actions":["**"]}`, 400, "invalid_json"},
		{"empty actions", `{"actions":[]}`, 400, "invalid_json"},
		{"actions of the wrong type", `{"actions":"exec"}`, 400, "invalid_json"},
		{"ttl 366d", `{"preset":"ci","ttl":"366d"}`, 400, "invalid_json"},
		{"ttl zero", `{"preset":"ci","ttl":"0"}`, 400, "invalid_json"},
		{"ttl unit", `{"preset":"ci","ttl":"3w"}`, 400, "invalid_json"},
		{"ttl number", `{"preset":"ci","ttl":3600}`, 400, "invalid_json"},
		{"ttl empty", `{"preset":"ci","ttl":""}`, 400, "invalid_json"},
		{"ttl null", `{"preset":"ci","ttl":null}`, 400, "invalid_json"},
		{"name null", `{"preset":"ci","name":null}`, 400, "invalid_name"},
		{"name too long", `{"preset":"ci","name":"` + strings.Repeat("n", 101) + `"}`, 400, "invalid_name"},
		{"empty name", `{"preset":"ci","name":""}`, 400, "invalid_name"},
		{"name with an escape sequence", `{"preset":"ci","name":"a\u001b[2Jb"}`, 400, "invalid_name"},
		{"name with a newline", `{"preset":"ci","name":"a\nb"}`, 400, "invalid_name"},
		{"name with a tab", `{"preset":"ci","name":"a\tb"}`, 400, "invalid_name"},
		{"name with a nul", `{"preset":"ci","name":"a\u0000b"}`, 400, "invalid_name"},
		{"name with DEL", `{"preset":"ci","name":"a\u007fb"}`, 400, "invalid_name"},
		{"name with a C1 control", `{"preset":"ci","name":"a\u0085b"}`, 400, "invalid_name"},
		{"name with a line separator", `{"preset":"ci","name":"a\u2028b"}`, 400, "invalid_name"},
		{"name with a paragraph separator", `{"preset":"ci","name":"a\u2029b"}`, 400, "invalid_name"},
		{"name with a bidi override", `{"preset":"ci","name":"a\u202eb"}`, 400, "invalid_name"},
		{"name with a bidi isolate", `{"preset":"ci","name":"a\u2066b"}`, 400, "invalid_name"},
		{"name of the wrong type", `{"preset":"ci","name":5}`, 400, "invalid_name"},
		{"not an object", `["ci"]`, 400, "invalid_json"},
		{"not json", `{"preset":`, 400, "invalid_json"},
		{"too many sandboxes", `{"preset":"ci","sandboxIds":[` + strings.TrimSuffix(strings.Repeat(`"bx_abcd2345",`, 101), ",") + `]}`, 400, "invalid_json"},
		{"a sandbox that does not exist", `{"preset":"ci","sandboxIds":["bx_zzzzzzzz"]}`, 404, "not_found"},
		{"a malformed sandbox id", `{"preset":"ci","sandboxIds":["sandbox-1"]}`, 404, "not_found"},
		{"another account's sandbox", `{"preset":"ci","sandboxIds":["` + apiKeyTestForeign + `"]}`, 404, "not_found"},
		{"one good sandbox and one foreign", `{"preset":"ci","sandboxIds":["` + apiKeyTestSandbox + `","` + apiKeyTestForeign + `"]}`, 404, "not_found"},
		{"an environment that does not exist", `{"preset":"ci","environmentIds":["0199a000-0000-7000-8000-00000000e999"]}`, 404, "not_found"},
		{"a malformed environment id", `{"preset":"ci","environmentIds":["base"]}`, 404, "not_found"},
		{"another account's environment", `{"preset":"ci","environmentIds":["` + apiKeyTestForeignEn + `"]}`, 404, "not_found"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recorder := a.call(t, admin, "createScopedApiKey", http.MethodPost, api.PathAPIKeysScoped, tt.body, tt.status)
			apiKeyTestWantError(t, recorder, tt.code, "")
		})
	}
	if len(store.keys) != keysBefore {
		t.Fatalf("a refused create made %d keys", len(store.keys)-keysBefore)
	}
	// No body at all.
	recorder := a.call(t, admin, "createScopedApiKey", http.MethodPost, api.PathAPIKeysScoped, "", http.StatusBadRequest)
	apiKeyTestWantError(t, recorder, "invalid_json", "")
}

// apiKeyTestCaller describes the key that makes a request: its actions, its
// sandboxes and environments (nil: all) and its expiry (nil: never).
type apiKeyTestCaller struct {
	actions   []string
	sandboxes []string
	envs      []string
	expires   *time.Time
}

// TestAPIKeyCreateSubsetRefusals: the key that creates is the bound, through
// the handler, with the code and the dimension of each refusal.
func TestAPIKeyCreateSubsetRefusals(t *testing.T) {
	star := []string{"*"}
	adminExec := []string{"account.admin", "exec"}
	sandboxes := []string{apiKeyTestSandbox}
	envs := []string{apiKeyTestEnvA}
	soon := new(apiKeyTestNow.Add(10 * 24 * time.Hour))
	later := new(apiKeyTestNow.Add(60 * 24 * time.Hour))
	both := `["` + apiKeyTestSandbox + `","` + apiKeyTestSandbox2 + `"]`
	tests := []struct {
		name   string
		caller apiKeyTestCaller
		body   string
		status int
		code   string
		scope  string
	}{
		{"actions beyond the caller's", apiKeyTestCaller{actions: adminExec}, `{"preset":"read-only"}`, 403, "api_key_action_forbidden", "actions"},
		{"star from a key without star", apiKeyTestCaller{actions: adminExec}, `{"preset":"admin"}`, 403, "api_key_action_forbidden", "actions"},
		{"actions within the caller's", apiKeyTestCaller{actions: adminExec}, `{"actions":["exec"]}`, 201, "", ""},
		{"a caller without account.admin", apiKeyTestCaller{actions: []string{"account.read", "exec"}}, `{"actions":["exec"]}`, 403, "api_key_action_forbidden", ""},
		{"a limited caller makes an unlimited key", apiKeyTestCaller{actions: star, sandboxes: sandboxes}, `{"preset":"read-only"}`, 403, "api_key_sandbox_forbidden", "sandboxes"},
		{"a limited caller adds a sandbox", apiKeyTestCaller{actions: star, sandboxes: sandboxes}, `{"preset":"read-only","sandboxIds":` + both + `}`, 403, "api_key_sandbox_forbidden", "sandboxes"},
		{"a limited caller keeps its sandbox", apiKeyTestCaller{actions: star, sandboxes: sandboxes}, `{"preset":"read-only","sandboxIds":["` + apiKeyTestSandbox + `"]}`, 201, "", ""},
		{"an environment beyond the caller's", apiKeyTestCaller{actions: star, envs: envs}, `{"preset":"read-only","environmentIds":["` + apiKeyTestEnvB + `"]}`, 403, "api_key_sandbox_forbidden", "environments"},
		{"a caller limited to environments makes an unlimited key", apiKeyTestCaller{actions: star, envs: envs}, `{"preset":"read-only"}`, 403, "api_key_sandbox_forbidden", "environments"},
		{"a key that expires cannot make one that never does", apiKeyTestCaller{actions: star, expires: later}, `{"preset":"read-only","ttl":"never"}`, 403, "api_key_action_forbidden", "expiry"},
		{"the default ttl outlasts a key that expires in 10 days", apiKeyTestCaller{actions: star, expires: soon}, `{"preset":"read-only"}`, 403, "api_key_action_forbidden", "expiry"},
		{"a ttl that ends with the caller's", apiKeyTestCaller{actions: star, expires: soon}, `{"preset":"read-only","ttl":"240h"}`, 201, "", ""},
		{"a ttl one second past the caller's", apiKeyTestCaller{actions: star, expires: soon}, `{"preset":"read-only","ttl":"864001"}`, 403, "api_key_action_forbidden", "expiry"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := apiKeyTestNewStore()
			caller := store.seed(coreCompatOwner, "caller", tt.caller.actions, tt.caller.sandboxes, tt.caller.envs, tt.caller.expires)
			a := apiKeyTestNew(t, store)
			keysBefore := len(store.keys)
			recorder := a.call(t, caller, "createScopedApiKey", http.MethodPost, api.PathAPIKeysScoped, tt.body, tt.status)
			if tt.status == http.StatusCreated {
				return
			}
			apiKeyTestWantError(t, recorder, tt.code, tt.scope)
			if len(store.keys) != keysBefore {
				t.Fatal("a refused create made a key")
			}
			if tt.scope == "expiry" && !strings.Contains(recorder.Body.String(), "expiry") {
				t.Fatalf("the message does not name the expiry: %s", recorder.Body)
			}
		})
	}
}

// TestAPIKeyList: an unlimited key sees the account's keys that are not
// revoked, a key limited to sandboxes or environments sees none, and another
// account's keys are never listed.
func TestAPIKeyList(t *testing.T) {
	store := apiKeyTestNewStore()
	admin := apiKeyTestAdmin(store)
	readOnly := store.seed(coreCompatOwner, "read-only", apiKeyTestPreset(t, "read-only"), nil, nil, nil)
	sandboxLimited := store.seed(coreCompatOwner, "one sandbox", []string{"*"}, []string{apiKeyTestSandbox}, nil, nil)
	envLimited := store.seed(coreCompatOwner, "one env", []string{"*"}, nil, []string{apiKeyTestEnvA}, nil)
	revoked := store.seed(coreCompatOwner, "revoked", []string{"exec"}, nil, nil, nil)
	expired := store.seed(coreCompatOwner, "expired", []string{"exec"}, nil, nil, new(apiKeyTestNow.Add(-time.Hour)))
	soon := store.seed(coreCompatOwner, "soon", []string{"exec"}, nil, nil, new(apiKeyTestNow.Add(24*time.Hour)))
	store.seed(apiKeyTestStranger, "stranger", []string{"*"}, nil, nil, nil)
	a := apiKeyTestNew(t, store)
	if _, err := store.RevokeAPIKey(t.Context(), uuid.MustParse(coreCompatOwner), revoked.PublicID); err != nil {
		t.Fatal(err)
	}
	store.usage[admin.ID] = db.APIKeyUsage{Requests: 1842, Sandboxes: 2}

	all := []string{admin.PublicID, readOnly.PublicID, sandboxLimited.PublicID, envLimited.PublicID, expired.PublicID, soon.PublicID}
	t.Run("an unlimited admin key", func(t *testing.T) {
		recorder := a.call(t, admin, "apiKeys", http.MethodGet, api.PathAPIKeys, "", http.StatusOK)
		list := apiKeyTestDecode[api.APIKeyListResponse](t, recorder)
		if list.Type != api.TypeAPIKeyList || !slices.Equal(apiKeyTestIDs(list.APIKeys), all) {
			t.Fatalf("keys = %v, want %v", apiKeyTestIDs(list.APIKeys), all)
		}
		byID := map[string]api.APIKey{}
		for _, k := range list.APIKeys {
			byID[k.ID] = k
		}
		if k := byID[admin.PublicID]; k.Usage.Requests != 1842 || k.Resources.Sandboxes != 2 || k.Resources.Total != 2 || k.Resources.Agents != 0 {
			t.Errorf("admin usage = %+v, resources = %+v", k.Usage, k.Resources)
		}
		if k := byID[admin.PublicID]; k.Scope.Restriction != "none" || k.Scope.Sandboxes != "*" || k.Scope.Environments != "*" || k.ExpiresAt != nil {
			t.Errorf("admin scope = %+v", k.Scope)
		}
		if k := byID[sandboxLimited.PublicID]; k.Scope.Restriction != "limited" || !slices.Equal(apiKeyTestStrings(k.Scope.Sandboxes), []string{apiKeyTestSandbox}) || k.Scope.Environments != "*" {
			t.Errorf("sandbox-limited scope = %+v", k.Scope)
		}
		if k := byID[envLimited.PublicID]; k.Scope.Restriction != "limited" || k.Scope.Sandboxes != "*" || !slices.Equal(apiKeyTestStrings(k.Scope.Environments), []string{apiKeyTestEnvA}) {
			t.Errorf("environment-limited scope = %+v", k.Scope)
		}
		if k := byID[expired.PublicID]; !k.Expired || k.ExpiringSoon {
			t.Errorf("expired key: expired = %v, expiringSoon = %v", k.Expired, k.ExpiringSoon)
		}
		if k := byID[soon.PublicID]; k.Expired || !k.ExpiringSoon {
			t.Errorf("soon key: expired = %v, expiringSoon = %v", k.Expired, k.ExpiringSoon)
		}
		if k := byID[admin.PublicID]; k.Running != nil || k.Cost != nil {
			t.Error("running or cost without include")
		}
		if !slices.Equal(list.Catalog.Actions, apiKeyTestActionNames()) || list.Catalog.DefaultTTL != "30d" ||
			list.Catalog.MaxTTL != "365d" || !list.Catalog.ScopedCreationEnabled || len(list.Catalog.Presets) != 5 {
			t.Errorf("catalog = %+v", list.Catalog)
		}
		for name, actions := range list.Catalog.Presets {
			if want, ok := api.APIKeyPreset(name); !ok || !slices.Equal(actions, want) {
				t.Errorf("catalog preset %q = %v, want %v", name, actions, want)
			}
		}
		for _, k := range list.APIKeys {
			if k.ID == revoked.PublicID {
				t.Error("a revoked key is listed")
			}
		}
	})
	t.Run("a read-only key without limits sees the list", func(t *testing.T) {
		recorder := a.call(t, readOnly, "apiKeys", http.MethodGet, api.PathAPIKeys, "", http.StatusOK)
		list := apiKeyTestDecode[api.APIKeyListResponse](t, recorder)
		if !slices.Equal(apiKeyTestIDs(list.APIKeys), all) {
			t.Fatalf("keys = %v, want %v", apiKeyTestIDs(list.APIKeys), all)
		}
	})
	for name, key := range map[string]db.APIKey{"a sandbox-limited key": sandboxLimited, "an environment-limited key": envLimited} {
		t.Run(name+" gets an empty list", func(t *testing.T) {
			recorder := a.call(t, key, "apiKeys", http.MethodGet, api.PathAPIKeys, "", http.StatusOK)
			if !strings.Contains(recorder.Body.String(), `"apiKeys":[]`) {
				t.Fatalf("body = %s, want apiKeys: []", recorder.Body)
			}
			if list := apiKeyTestDecode[api.APIKeyListResponse](t, recorder); len(list.Catalog.Actions) == 0 {
				t.Fatal("the catalog is missing")
			}
		})
	}
	t.Run("include", func(t *testing.T) {
		recorder := a.call(t, admin, "apiKeys", http.MethodGet, api.PathAPIKeys+"?include=running,cost", "", http.StatusOK)
		k := apiKeyTestDecode[api.APIKeyListResponse](t, recorder).APIKeys[0]
		if k.Running == nil || *k.Running != 0 || k.Cost == nil || k.Cost.Seconds != 0 || k.Cost.Dollars != 0 ||
			!k.Cost.Since.Equal(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)) {
			t.Fatalf("running = %v, cost = %+v", k.Running, k.Cost)
		}
		recorder = a.call(t, admin, "apiKeys", http.MethodGet, api.PathAPIKeys+"?include=running", "", http.StatusOK)
		if k := apiKeyTestDecode[api.APIKeyListResponse](t, recorder).APIKeys[0]; k.Running == nil || k.Cost != nil {
			t.Fatalf("include=running: running = %v, cost = %v", k.Running, k.Cost)
		}
		for _, bad := range []string{"?include=cost,secret", "?include=Running", "?limit=5"} {
			recorder := a.call(t, admin, "apiKeys", http.MethodGet, api.PathAPIKeys+bad, "", http.StatusBadRequest)
			apiKeyTestWantError(t, recorder, "invalid_query", "")
		}
	})
	t.Run("no identity", func(t *testing.T) {
		if recorder := a.serve(http.MethodGet, api.PathAPIKeys, "", nil); recorder.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", recorder.Code)
		}
	})
}

func apiKeyTestPreset(t *testing.T, name string) []string {
	t.Helper()
	actions, ok := api.APIKeyPreset(name)
	if !ok {
		t.Fatalf("no preset %q", name)
	}
	return actions
}

func apiKeyTestActionNames() []string {
	var out []string
	for _, action := range authz.Actions() {
		out = append(out, string(action))
	}
	return out
}

// apiKeyTestStrings reads a decoded "*"-or-list member as a list; "*" is nil.
func apiKeyTestStrings(v any) []string {
	list, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]string, len(list))
	for i, item := range list {
		out[i], _ = item.(string)
	}
	return out
}

func TestAPIKeyRevoke(t *testing.T) {
	store := apiKeyTestNewStore()
	admin := apiKeyTestAdmin(store)
	child := store.seed(coreCompatOwner, "child", []string{"exec"}, []string{apiKeyTestSandbox}, nil, nil)
	limitedAdmin := store.seed(coreCompatOwner, "limited admin", []string{"*"}, []string{apiKeyTestSandbox}, nil, nil)
	stranger := store.seed(apiKeyTestStranger, "stranger", []string{"*"}, nil, nil, nil)
	a := apiKeyTestNew(t, store)
	path := func(k db.APIKey) string { return api.PathAPIKeys + "/" + k.PublicID }

	t.Run("a key it could create", func(t *testing.T) {
		recorder := a.call(t, admin, "revokeApiKey", http.MethodDelete, path(child), "", http.StatusOK)
		out := apiKeyTestDecode[api.APIKeyRevokeResponse](t, recorder)
		if out.Type != api.TypeAPIKeyRevoked || slices.Contains(apiKeyTestIDs(out.APIKeys), child.PublicID) {
			t.Fatalf("answer = %+v", out)
		}
		if !store.keys[slices.IndexFunc(store.keys, func(k db.APIKey) bool { return k.ID == child.ID })].Revoked() {
			t.Fatal("the key is not revoked")
		}
	})
	t.Run("again is the same answer", func(t *testing.T) {
		a.call(t, admin, "revokeApiKey", http.MethodDelete, path(child), "", http.StatusOK)
	})
	t.Run("another account's key is 404, never 403", func(t *testing.T) {
		recorder := a.call(t, admin, "revokeApiKey", http.MethodDelete, path(stranger), "", http.StatusNotFound)
		apiKeyTestWantError(t, recorder, "not_found", "")
		if store.keys[slices.IndexFunc(store.keys, func(k db.APIKey) bool { return k.ID == stranger.ID })].Revoked() {
			t.Fatal("another account's key was revoked")
		}
	})
	t.Run("an id that cannot exist", func(t *testing.T) {
		for _, id := range []string{"sak_short", "key_1", "sak_" + strings.Repeat("U", 26)} {
			a.call(t, admin, "revokeApiKey", http.MethodDelete, api.PathAPIKeys+"/"+id, "", http.StatusNotFound)
		}
	})
	t.Run("a key it could not create is refused", func(t *testing.T) {
		recorder := a.call(t, limitedAdmin, "revokeApiKey", http.MethodDelete, path(admin), "", http.StatusForbidden)
		apiKeyTestWantError(t, recorder, "api_key_sandbox_forbidden", "sandboxes")
		if store.keys[slices.IndexFunc(store.keys, func(k db.APIKey) bool { return k.ID == admin.ID })].Revoked() {
			t.Fatal("the key was revoked")
		}
	})
	t.Run("a key without account.admin is refused", func(t *testing.T) {
		reader := store.seed(coreCompatOwner, "reader", []string{"account.read"}, nil, nil, nil)
		recorder := a.call(t, reader, "revokeApiKey", http.MethodDelete, path(reader), "", http.StatusForbidden)
		apiKeyTestWantError(t, recorder, "api_key_action_forbidden", "")
	})
	t.Run("itself, even when it could not create itself", func(t *testing.T) {
		recorder := a.call(t, limitedAdmin, "revokeApiKey", http.MethodDelete, path(limitedAdmin), "", http.StatusOK)
		if out := apiKeyTestDecode[api.APIKeyRevokeResponse](t, recorder); len(out.APIKeys) != 0 {
			t.Fatalf("a limited key sees %v", apiKeyTestIDs(out.APIKeys))
		}
		if !store.keys[slices.IndexFunc(store.keys, func(k db.APIKey) bool { return k.ID == limitedAdmin.ID })].Revoked() {
			t.Fatal("the key did not revoke itself")
		}
	})
}

func TestAPIKeyRotate(t *testing.T) {
	store := apiKeyTestNewStore()
	admin := apiKeyTestAdmin(store)
	child := store.seed(coreCompatOwner, "child", []string{"exec"}, nil, nil, new(apiKeyTestNow.Add(24*time.Hour)))
	expired := store.seed(coreCompatOwner, "expired", []string{"exec"}, nil, nil, new(apiKeyTestNow.Add(-time.Hour)))
	revoked := store.seed(coreCompatOwner, "revoked", []string{"exec"}, nil, nil, nil)
	limitedAdmin := store.seed(coreCompatOwner, "limited admin", []string{"*"}, []string{apiKeyTestSandbox}, nil, nil)
	stranger := store.seed(apiKeyTestStranger, "stranger", []string{"*"}, nil, nil, nil)
	a := apiKeyTestNew(t, store)
	if _, err := store.RevokeAPIKey(t.Context(), uuid.MustParse(coreCompatOwner), revoked.PublicID); err != nil {
		t.Fatal(err)
	}
	path := func(k db.APIKey) string { return api.PathAPIKeys + "/" + k.PublicID + "/rotate" }

	t.Run("a new secret and the same key", func(t *testing.T) {
		old := store.secrets[child.ID]
		recorder := a.call(t, admin, "rotateApiKey", http.MethodPost, path(child), "", http.StatusOK)
		if got := recorder.Header().Get("Cache-Control"); got != "no-store" {
			t.Fatalf("Cache-Control = %q", got)
		}
		out := apiKeyTestDecode[api.APIKeySecretResponse](t, recorder)
		if out.Type != api.TypeAPIKeyRotated || out.Secret == old || out.Secret != store.secrets[child.ID] ||
			!strings.HasPrefix(out.Secret, apiKeyTestPrefix) {
			t.Fatalf("answer = %+v", out)
		}
		if out.APIKey.ID != child.PublicID || out.APIKey.ExpiresAt == nil || !out.APIKey.ExpiresAt.Equal(*child.ExpiresAt) ||
			!slices.Equal(out.APIKey.Scope.Actions, []string{"exec"}) {
			t.Fatalf("key = %+v", out.APIKey)
		}
		if strings.Contains(a.logs.String(), out.Secret) {
			t.Fatal("the secret reached the log")
		}
	})
	t.Run("an expired key is 409 api_key_expired", func(t *testing.T) {
		recorder := a.call(t, admin, "rotateApiKey", http.MethodPost, path(expired), "", http.StatusConflict)
		apiKeyTestWantError(t, recorder, "api_key_expired", "")
	})
	t.Run("a revoked key is 404", func(t *testing.T) {
		recorder := a.call(t, admin, "rotateApiKey", http.MethodPost, path(revoked), "", http.StatusNotFound)
		apiKeyTestWantError(t, recorder, "not_found", "")
	})
	t.Run("another account's key is 404", func(t *testing.T) {
		before := store.secrets[stranger.ID]
		recorder := a.call(t, admin, "rotateApiKey", http.MethodPost, path(stranger), "", http.StatusNotFound)
		apiKeyTestWantError(t, recorder, "not_found", "")
		if store.secrets[stranger.ID] != before {
			t.Fatal("another account's secret changed")
		}
	})
	t.Run("a key it could not create is refused", func(t *testing.T) {
		before := store.secrets[admin.ID]
		recorder := a.call(t, limitedAdmin, "rotateApiKey", http.MethodPost, path(admin), "", http.StatusForbidden)
		apiKeyTestWantError(t, recorder, "api_key_sandbox_forbidden", "sandboxes")
		if store.secrets[admin.ID] != before {
			t.Fatal("the secret changed")
		}
	})
	t.Run("itself", func(t *testing.T) {
		before := store.secrets[limitedAdmin.ID]
		a.call(t, limitedAdmin, "rotateApiKey", http.MethodPost, path(limitedAdmin), "", http.StatusOK)
		if store.secrets[limitedAdmin.ID] == before {
			t.Fatal("the secret did not change")
		}
	})
}

func TestAPIKeyUsage(t *testing.T) {
	store := apiKeyTestNewStore()
	admin := apiKeyTestAdmin(store)
	worker := store.seed(coreCompatOwner, "worker", []string{"*"}, []string{apiKeyTestSandbox}, nil, nil)
	revoked := store.seed(coreCompatOwner, "revoked", []string{"exec"}, nil, nil, nil)
	stranger := store.seed(apiKeyTestStranger, "stranger", []string{"*"}, nil, nil, nil)
	a := apiKeyTestNew(t, store)
	if _, err := store.RevokeAPIKey(t.Context(), uuid.MustParse(coreCompatOwner), revoked.PublicID); err != nil {
		t.Fatal(err)
	}
	store.usage[revoked.ID] = db.APIKeyUsage{Requests: 12, Sandboxes: 1}
	store.created[revoked.ID] = []db.CreatedSandbox{
		{ID: apiKeyTestSandbox, Name: "build", State: db.StateReady, CreatedAt: apiKeyTestNow.Add(-time.Hour)},
	}
	path := func(k db.APIKey) string { return api.PathAPIKeys + "/" + k.PublicID + "/usage" }

	t.Run("a revoked key of the account", func(t *testing.T) {
		recorder := a.call(t, admin, "apiKeyUsage", http.MethodGet, path(revoked), "", http.StatusOK)
		out := apiKeyTestDecode[api.APIKeyUsageResponse](t, recorder)
		if out.Type != api.TypeAPIKeyUsage || out.ID != revoked.PublicID || out.Usage.Requests != 12 ||
			out.Usage.WindowDays != 30 || out.Resources.Total != 1 || out.Resources.Sandboxes != 1 || out.Resources.Agents != 0 {
			t.Fatalf("answer = %+v", out)
		}
		if len(out.CreatedResources) != 1 || out.CreatedResources[0].Kind != "sandbox" ||
			out.CreatedResources[0].ID != apiKeyTestSandbox || out.CreatedResources[0].Name != "build" {
			t.Fatalf("createdResources = %+v", out.CreatedResources)
		}
	})
	t.Run("a key that created nothing has an empty list", func(t *testing.T) {
		recorder := a.call(t, admin, "apiKeyUsage", http.MethodGet, path(admin), "", http.StatusOK)
		if !strings.Contains(recorder.Body.String(), `"createdResources":[]`) {
			t.Fatalf("body = %s", recorder.Body)
		}
	})
	t.Run("include", func(t *testing.T) {
		recorder := a.call(t, admin, "apiKeyUsage", http.MethodGet, path(admin)+"?include=running,cost", "", http.StatusOK)
		out := apiKeyTestDecode[api.APIKeyUsageResponse](t, recorder)
		if out.Running == nil || out.Cost == nil {
			t.Fatalf("running = %v, cost = %v", out.Running, out.Cost)
		}
		recorder = a.call(t, admin, "apiKeyUsage", http.MethodGet, path(admin)+"?include=none", "", http.StatusBadRequest)
		apiKeyTestWantError(t, recorder, "invalid_query", "")
	})
	t.Run("another account's key is 404, never 403", func(t *testing.T) {
		recorder := a.call(t, admin, "apiKeyUsage", http.MethodGet, path(stranger), "", http.StatusNotFound)
		apiKeyTestWantError(t, recorder, "not_found", "")
	})
	t.Run("an id that cannot exist", func(t *testing.T) {
		a.call(t, admin, "apiKeyUsage", http.MethodGet, api.PathAPIKeys+"/sak_1/usage", "", http.StatusNotFound)
	})
	t.Run("a limited key reads its own usage only", func(t *testing.T) {
		a.call(t, worker, "apiKeyUsage", http.MethodGet, path(worker), "", http.StatusOK)
		recorder := a.call(t, worker, "apiKeyUsage", http.MethodGet, path(admin), "", http.StatusNotFound)
		apiKeyTestWantError(t, recorder, "not_found", "")
	})
}

// TestAPIKeyOrgKeyRefused: an org key is refused on all five key routes, with
// the identity built directly (orgs do not exist yet).
func TestAPIKeyOrgKeyRefused(t *testing.T) {
	store := apiKeyTestNewStore()
	target := apiKeyTestAdmin(store)
	a := apiKeyTestNew(t, store)
	org := uuid.NewV7()
	orgKey := store.seed(coreCompatOwner, "org", []string{"*"}, nil, nil, nil)
	orgKey.OrgID = &org
	identity := apiKeyTestIdentity(orgKey)
	if identity.OrgID == "" {
		t.Fatal("the identity has no org")
	}
	for _, tt := range []struct {
		operation, method, target, body string
	}{
		{"apiKeys", http.MethodGet, api.PathAPIKeys, ""},
		{"createScopedApiKey", http.MethodPost, api.PathAPIKeysScoped, `{"preset":"read-only"}`},
		{"revokeApiKey", http.MethodDelete, api.PathAPIKeys + "/" + target.PublicID, ""},
		{"rotateApiKey", http.MethodPost, api.PathAPIKeys + "/" + target.PublicID + "/rotate", ""},
		{"apiKeyUsage", http.MethodGet, api.PathAPIKeys + "/" + target.PublicID + "/usage", ""},
	} {
		t.Run(tt.operation, func(t *testing.T) {
			keysBefore, secretBefore := len(store.keys), store.secrets[target.ID]
			recorder := a.callAs(t, &identity, tt.operation, tt.method, tt.target, tt.body, http.StatusForbidden)
			apiKeyTestWantError(t, recorder, "api_key_org_forbidden", "")
			if len(store.keys) != keysBefore || store.secrets[target.ID] != secretBefore || store.keys[0].Revoked() {
				t.Fatal("an org key changed a key")
			}
		})
	}
}

// TestAPIKeyUnauthorized: no identity is 401 on every route and touches
// nothing.
func TestAPIKeyUnauthorized(t *testing.T) {
	store := apiKeyTestNewStore()
	target := apiKeyTestAdmin(store)
	a := apiKeyTestNew(t, store)
	for _, tt := range []struct{ method, target, body string }{
		{http.MethodGet, api.PathAPIKeys, ""},
		{http.MethodPost, api.PathAPIKeysScoped, `{"preset":"read-only"}`},
		{http.MethodDelete, api.PathAPIKeys + "/" + target.PublicID, ""},
		{http.MethodPost, api.PathAPIKeys + "/" + target.PublicID + "/rotate", ""},
		{http.MethodGet, api.PathAPIKeys + "/" + target.PublicID + "/usage", ""},
	} {
		if recorder := a.serve(tt.method, tt.target, tt.body, nil); recorder.Code != http.StatusUnauthorized {
			t.Errorf("%s %s: status = %d, want 401", tt.method, tt.target, recorder.Code)
		}
	}
	if len(store.keys) != 1 || store.keys[0].Revoked() {
		t.Fatal("an unauthenticated request changed a key")
	}
}

// TestAPIKeyStoreFailureLogsNoSecret: a store error that repeats its input
// reaches neither the log nor the response, and answers 500.
func TestAPIKeyStoreFailureLogsNoSecret(t *testing.T) {
	store := apiKeyTestNewStore()
	admin := apiKeyTestAdmin(store)
	a := apiKeyTestNew(t, store)
	store.err = errors.New("driver: password=hunter2 bmb_leaked_secret")
	for _, tt := range []struct{ operation, method, target, body string }{
		{"apiKeys", http.MethodGet, api.PathAPIKeys, ""},
		{"createScopedApiKey", http.MethodPost, api.PathAPIKeysScoped, `{"preset":"read-only"}`},
		{"revokeApiKey", http.MethodDelete, api.PathAPIKeys + "/" + admin.PublicID, ""},
		{"rotateApiKey", http.MethodPost, api.PathAPIKeys + "/" + admin.PublicID + "/rotate", ""},
		{"apiKeyUsage", http.MethodGet, api.PathAPIKeys + "/" + admin.PublicID + "/usage", ""},
	} {
		t.Run(tt.operation, func(t *testing.T) {
			recorder := a.call(t, admin, tt.operation, tt.method, tt.target, tt.body, http.StatusInternalServerError)
			apiKeyTestWantError(t, recorder, apierr.CodeInternal, "")
			for _, text := range []string{a.logs.String(), recorder.Body.String()} {
				if strings.Contains(text, "hunter2") || strings.Contains(text, "bmb_leaked_secret") {
					t.Fatalf("a store error reached %q", text)
				}
			}
		})
	}
	if a.logs.Len() == 0 {
		t.Fatal("a store failure was not logged")
	}
}

func TestKeyWalletError(t *testing.T) {
	const org = "0199a000-0000-7000-8000-0000000000c1"
	tests := []struct {
		name     string
		identity auth.Identity
		wallet   string
		wantErr  bool
	}{
		{"a personal key, any wallet", auth.Identity{Owner: coreCompatOwner}, org, false},
		{"an org key, its own org", auth.Identity{Owner: coreCompatOwner, OrgID: org}, org, false},
		{"an org key, its own org in capitals", auth.Identity{Owner: coreCompatOwner, OrgID: org}, strings.ToUpper(org), false},
		{"an org key, another wallet", auth.Identity{Owner: coreCompatOwner, OrgID: org}, coreCompatOwner, true},
		{"an org key, an empty wallet", auth.Identity{Owner: coreCompatOwner, OrgID: org}, "", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := api.KeyWalletError(tt.identity, tt.wallet)
			if (err != nil) != tt.wantErr {
				t.Fatalf("KeyWalletError = %v, want error %v", err, tt.wantErr)
			}
			if err != nil && (err.Status != http.StatusForbidden || err.Code != apierr.CodeAPIKeyOrgMismatch) {
				t.Fatalf("error = %+v, want 403 api_key_org_mismatch", err)
			}
		})
	}
}

// TestAPIKeyRoutesHaveRules: every route the key handlers register has a rule
// in the route table with the action the design names.
func TestAPIKeyRoutesHaveRules(t *testing.T) {
	table := api.AuthzRoutes()
	want := map[string]authz.Action{}
	want["GET "+api.PathAPIKeys] = authz.AccountRead
	want["POST "+api.PathAPIKeysScoped] = authz.AccountAdmin
	want["DELETE "+api.PathAPIKey] = authz.AccountAdmin
	want["POST "+api.PathAPIKeyRotate] = authz.AccountAdmin
	want["GET "+api.PathAPIKeyUsage] = authz.AccountRead
	mux := http.NewServeMux()
	recorder := authz.NewRecorder(mux)
	handlers, err := api.NewAPIKeyHandlers(api.APIKeyOptions{Store: apiKeyTestNewStore(), Prefix: apiKeyTestPrefix})
	if err != nil {
		t.Fatal(err)
	}
	api.RegisterAPIKeys(recorder, handlers)
	patterns := recorder.Patterns()
	if len(patterns) != len(want) {
		t.Fatalf("registered %v, want %d routes", patterns, len(want))
	}
	for _, pattern := range patterns {
		rule, ok := table[pattern]
		if !ok || rule.Action != want[pattern] || rule.Level != authz.Account {
			t.Errorf("%s: rule = %+v (%v), want %s at the account level", pattern, rule, ok, want[pattern])
		}
	}
}

func TestNewAPIKeyHandlersNeedsStoreAndPrefix(t *testing.T) {
	if _, err := api.NewAPIKeyHandlers(api.APIKeyOptions{Prefix: apiKeyTestPrefix}); err == nil {
		t.Error("no store: want an error")
	}
	if _, err := api.NewAPIKeyHandlers(api.APIKeyOptions{Store: apiKeyTestNewStore()}); err == nil {
		t.Error("no prefix: want an error")
	}
}

// TestOrgKeyRefusedOnWebhookRoutes: the route table's check refuses an org key
// on the account.admin routes of other areas too, with the real route table in
// front of the real webhook handlers, and compat accepts that 403 on each of
// their operations.
func TestOrgKeyRefusedOnWebhookRoutes(t *testing.T) {
	a := webhookTestNew(t, &webhookTestStore{}, false)
	guarded := authz.Enforce(a.mux, api.AuthzRoutes(), a.mux)
	var identity auth.Identity
	identity.Owner = coreCompatOwner
	identity.KeyID = uuid.NewV7().String()
	identity.Actions = []string{"*"}
	identity.OrgID = uuid.NewV7().String()
	rotate := api.PathWebhooks + "/wh_0123456789abcdef01234567/rotate"
	for _, tt := range []struct{ operation, method, target, body string }{
		{"listWebhooks", http.MethodGet, api.PathWebhooks, ""},
		{"createWebhook", http.MethodPost, api.PathWebhooks, `{"url":"https://example.com/h","events":["sandbox.ready"]}`},
		{"rotateWebhookSigningSecret", http.MethodPost, rotate, ""},
	} {
		t.Run(tt.operation, func(t *testing.T) {
			request := httptest.NewRequest(tt.method, tt.target, strings.NewReader(tt.body))
			request.Header.Set("Content-Type", "application/json")
			request = request.WithContext(auth.WithIdentity(request.Context(), identity))
			recorder := httptest.NewRecorder()
			guarded.ServeHTTP(recorder, request)
			coreCompatAssert(t, coreCompatValidators(t), tt.operation, http.StatusForbidden, recorder)
			apiKeyTestWantError(t, recorder, "api_key_org_forbidden", "")
		})
	}
}

// TestAPIKeyNameAcceptsText: names with spaces, accents and symbols stay valid;
// only control characters are refused.
func TestAPIKeyNameAcceptsText(t *testing.T) {
	store := apiKeyTestNewStore()
	admin := apiKeyTestAdmin(store)
	a := apiKeyTestNew(t, store)
	for _, name := range []string{"CI runner (staging)", "Café ✓ 日本語", "emoji 🚀", "a-b_c.d/e"} {
		body := `{"preset":"read-only","name":"` + name + `"}`
		recorder := a.call(t, admin, "createScopedApiKey", http.MethodPost, api.PathAPIKeysScoped, body, http.StatusCreated)
		if got := apiKeyTestDecode[api.APIKeySecretResponse](t, recorder).APIKey.Name; got != name {
			t.Errorf("name = %q, want %q", got, name)
		}
	}
}

// TestAPIKeyEnvironmentIDsAreNormalized: an environment id is compared and
// stored as the canonical lower-case uuid, whatever its spelling in the body.
func TestAPIKeyEnvironmentIDsAreNormalized(t *testing.T) {
	upper := strings.ToUpper(apiKeyTestEnvA)
	t.Run("an upper-case id under a limited parent passes the subset check", func(t *testing.T) {
		store := apiKeyTestNewStore()
		parent := store.seed(coreCompatOwner, "parent", []string{"*"}, nil, []string{apiKeyTestEnvA}, nil)
		a := apiKeyTestNew(t, store)
		recorder := a.call(t, parent, "createScopedApiKey", http.MethodPost, api.PathAPIKeysScoped,
			`{"preset":"read-only","environmentIds":["`+upper+`"]}`, http.StatusCreated)
		scope := apiKeyTestDecode[api.APIKeySecretResponse](t, recorder).APIKey.Scope
		if !slices.Equal(apiKeyTestStrings(scope.Environments), []string{apiKeyTestEnvA}) {
			t.Fatalf("scope.environments = %v, want the lower-case id", scope.Environments)
		}
		stored := store.keys[len(store.keys)-1]
		if len(stored.EnvironmentIDs) != 1 || stored.EnvironmentIDs[0].String() != apiKeyTestEnvA {
			t.Fatalf("stored environments = %v", stored.EnvironmentIDs)
		}
	})
	t.Run("spellings of one id are one id", func(t *testing.T) {
		store := apiKeyTestNewStore()
		admin := apiKeyTestAdmin(store)
		a := apiKeyTestNew(t, store)
		a.call(t, admin, "createScopedApiKey", http.MethodPost, api.PathAPIKeysScoped,
			`{"preset":"read-only","environmentIds":["`+apiKeyTestEnvA+`","`+upper+`"]}`, http.StatusCreated)
		if stored := store.keys[len(store.keys)-1]; len(stored.EnvironmentIDs) != 1 {
			t.Fatalf("stored environments = %v, want one", stored.EnvironmentIDs)
		}
	})
	t.Run("another environment under a limited parent is still refused", func(t *testing.T) {
		store := apiKeyTestNewStore()
		parent := store.seed(coreCompatOwner, "parent", []string{"*"}, nil, []string{apiKeyTestEnvA}, nil)
		a := apiKeyTestNew(t, store)
		recorder := a.call(t, parent, "createScopedApiKey", http.MethodPost, api.PathAPIKeysScoped,
			`{"preset":"read-only","environmentIds":["`+strings.ToUpper(apiKeyTestEnvB)+`"]}`, http.StatusForbidden)
		apiKeyTestWantError(t, recorder, "api_key_sandbox_forbidden", "environments")
	})
	t.Run("text that is not a uuid is 404 under an unlimited parent", func(t *testing.T) {
		store := apiKeyTestNewStore()
		admin := apiKeyTestAdmin(store)
		a := apiKeyTestNew(t, store)
		recorder := a.call(t, admin, "createScopedApiKey", http.MethodPost, api.PathAPIKeysScoped,
			`{"preset":"read-only","environmentIds":["not-a-uuid"]}`, http.StatusNotFound)
		apiKeyTestWantError(t, recorder, "not_found", "")
	})
}

// TestAPIKeyRotateRefusesLegacyKey: a key of the keys file keeps its file
// secret, so a rotate is a 409 conflict that changes nothing; revoke still
// works.
func TestAPIKeyRotateRefusesLegacyKey(t *testing.T) {
	store := apiKeyTestNewStore()
	admin := apiKeyTestAdmin(store)
	legacy := store.seed(coreCompatOwner, "file key", []string{"*"}, nil, nil, nil)
	store.keys[len(store.keys)-1].CredentialLane = db.CredentialLegacy
	a := apiKeyTestNew(t, store)
	before := store.secrets[legacy.ID]

	recorder := a.call(t, admin, "rotateApiKey", http.MethodPost, api.PathAPIKeys+"/"+legacy.PublicID+"/rotate", "", http.StatusConflict)
	apiKeyTestWantError(t, recorder, "conflict", "")
	if !strings.Contains(recorder.Body.String(), "keys file") {
		t.Fatalf("the message does not point to the keys file: %s", recorder.Body)
	}
	// Also when the key rotates itself.
	a.call(t, legacy, "rotateApiKey", http.MethodPost, api.PathAPIKeys+"/"+legacy.PublicID+"/rotate", "", http.StatusConflict)
	if store.secrets[legacy.ID] != before {
		t.Fatal("the secret of a keys-file key changed")
	}
	a.call(t, admin, "revokeApiKey", http.MethodDelete, api.PathAPIKeys+"/"+legacy.PublicID, "", http.StatusOK)
}

// TestEveryOperationForbiddenCodesAreApproved: the refusals the stack makes
// before any handler (a key without the route's action, an expired key) are
// approved by compat on an operation that does not list them, and a 403 with
// any other code on that operation still fails validation.
func TestEveryOperationForbiddenCodesAreApproved(t *testing.T) {
	validator := coreCompatValidators(t)[0]
	const operation = "get" // GET /sandboxes/{sandboxId}: no 403 in the document
	sandbox := "/api/v1/sandboxes/" + apiKeyTestSandbox

	t.Run("a key without the route's action", func(t *testing.T) {
		mux := http.NewServeMux()
		mux.HandleFunc("GET "+api.PathSandbox, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
		guarded := authz.Enforce(mux, api.AuthzRoutes(), mux)
		var identity auth.Identity
		identity.Owner = coreCompatOwner
		identity.KeyID = uuid.NewV7().String()
		identity.Actions = []string{"exec"}
		request := httptest.NewRequest(http.MethodGet, sandbox, nil)
		request = request.WithContext(auth.WithIdentity(request.Context(), identity))
		recorder := httptest.NewRecorder()
		guarded.ServeHTTP(recorder, request)
		coreCompatAssert(t, []*compat.Validator{validator}, operation, http.StatusForbidden, recorder)
		apiKeyTestWantError(t, recorder, "api_key_action_forbidden", "")
	})
	t.Run("an expired key", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, sandbox, nil)
		recorder := httptest.NewRecorder()
		apierr.WriteError(recorder, request, auth.KeyEndedError(auth.ErrKeyExpired, false))
		coreCompatAssert(t, []*compat.Validator{validator}, operation, http.StatusForbidden, recorder)
		apiKeyTestWantError(t, recorder, "api_key_expired", "")
	})
	t.Run("another 403 code still fails", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, sandbox, nil)
		recorder := httptest.NewRecorder()
		apierr.WriteError(recorder, request, apierr.New(http.StatusForbidden, "some_other_forbidden", "refused"))
		if recorder.Code != http.StatusForbidden {
			t.Fatalf("status = %d", recorder.Code)
		}
		if err := validator.Response(operation, http.StatusForbidden, recorder.Header(), recorder.Body.Bytes()); err == nil {
			t.Fatal("a 403 with an unlisted code passed validation on an operation that does not list it")
		}
	})
}
