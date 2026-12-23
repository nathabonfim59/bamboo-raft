package server

// The API key operations behind the api role's key middleware over a real
// store: a key created through the API works on its next request, a rotate
// ends the old secret, a revoke ends the key, and the counted requests show in
// the usage. They require BBRAFT_TEST_DATABASE_URL (dbtest skips without it,
// and fails under BBRAFT_TEST_REQUIRE_ALL=1).

import (
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
)

// apiKeyOpsPg is the key routes behind the key middleware.
type apiKeyOpsPg struct {
	t       *testing.T
	store   *db.Store
	auth    *apiKeyAuth
	handler http.Handler
}

func apiKeyOpsPgNew(t *testing.T) apiKeyOpsPg {
	t.Helper()
	store := dbtest.Open(t)
	a := apiKeyPgBoot(t, store)
	handlers, err := api.NewAPIKeyHandlers(api.APIKeyOptions{Store: store, Prefix: "bmb_", Logger: testLogger()})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	api.RegisterAPIKeys(mux, handlers)
	return apiKeyOpsPg{t: t, store: store, auth: a, handler: a.Middleware(mux)}
}

// do sends one request with secret as the bearer token.
func (p apiKeyOpsPg) do(secret, method, target, body string) *httptest.ResponseRecorder {
	p.t.Helper()
	request := httptest.NewRequest(method, target, strings.NewReader(body))
	request.Header.Set("Authorization", "Bearer "+secret)
	recorder := httptest.NewRecorder()
	p.handler.ServeHTTP(recorder, request)
	return recorder
}

// want sends a request and requires its status; it returns the recorder.
func (p apiKeyOpsPg) want(status int, secret, method, target, body string) *httptest.ResponseRecorder {
	p.t.Helper()
	recorder := p.do(secret, method, target, body)
	if recorder.Code != status {
		p.t.Fatalf("%s %s: status = %d, want %d: %s", method, target, recorder.Code, status, recorder.Body)
	}
	return recorder
}

// apiKeyOpsPgCode is the code of an error body.
func apiKeyOpsPgCode(t *testing.T, recorder *httptest.ResponseRecorder) string {
	t.Helper()
	var out struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &out); err != nil {
		t.Fatalf("body is not an error envelope: %v: %s", err, recorder.Body)
	}
	return out.Code
}

// apiKeyOpsPgSecretAnswer is a create or rotate answer.
type apiKeyOpsPgSecretAnswer struct {
	APIKey struct {
		ID string `json:"id"`
	} `json:"apiKey"`
	Secret string `json:"secret"`
}

// apiKeyOpsPgIDs is the ids of the keys in a list-shaped answer.
func apiKeyOpsPgIDs(t *testing.T, recorder *httptest.ResponseRecorder) []string {
	t.Helper()
	var out struct {
		APIKeys []struct {
			ID string `json:"id"`
		} `json:"apiKeys"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	ids := make([]string, len(out.APIKeys))
	for i, k := range out.APIKeys {
		ids[i] = k.ID
	}
	return ids
}

// TestAPIKeyOpsPgLifecycle: create, use, rotate, revoke, with the key checked
// by the real middleware on every step.
func TestAPIKeyOpsPgLifecycle(t *testing.T) {
	p := apiKeyOpsPgNew(t)

	// The file key makes a read-only key; the new key works at once.
	var created apiKeyOpsPgSecretAnswer
	recorder := p.want(http.StatusCreated, apiKeyPgFileKey, http.MethodPost, api.PathAPIKeysScoped,
		`{"name":"reader","preset":"read-only","ttl":"1h"}`)
	if err := json.Unmarshal(recorder.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(created.Secret, "bmb_") || !strings.HasPrefix(created.APIKey.ID, "sak_") {
		t.Fatalf("created = %+v", created)
	}
	list := p.want(http.StatusOK, created.Secret, http.MethodGet, api.PathAPIKeys, "")
	if ids := apiKeyOpsPgIDs(t, list); !slices.Contains(ids, created.APIKey.ID) || len(ids) != 2 {
		t.Fatalf("list = %v, want the file key and %s", ids, created.APIKey.ID)
	}
	if strings.Contains(list.Body.String(), created.Secret) {
		t.Fatal("the list holds the secret")
	}

	// A read-only key makes no key: the subset rule, and account.admin.
	if got := apiKeyOpsPgCode(t, p.want(http.StatusForbidden, created.Secret, http.MethodPost, api.PathAPIKeysScoped,
		`{"preset":"read-only"}`)); got != "api_key_action_forbidden" {
		t.Fatalf("a read-only key made a key: %q", got)
	}

	// Rotate: the old secret ends at once, the new one works, the id stays.
	var rotated apiKeyOpsPgSecretAnswer
	recorder = p.want(http.StatusOK, apiKeyPgFileKey, http.MethodPost, api.PathAPIKeys+"/"+created.APIKey.ID+"/rotate", "")
	if err := json.Unmarshal(recorder.Body.Bytes(), &rotated); err != nil {
		t.Fatal(err)
	}
	if rotated.APIKey.ID != created.APIKey.ID || rotated.Secret == created.Secret || !strings.HasPrefix(rotated.Secret, "bmb_") {
		t.Fatalf("rotated = %+v, created = %+v", rotated.APIKey, created.APIKey)
	}
	p.want(http.StatusUnauthorized, created.Secret, http.MethodGet, api.PathAPIKeys, "")
	p.want(http.StatusOK, rotated.Secret, http.MethodGet, api.PathAPIKeys, "")

	// The requests are counted and show in the usage after a flush.
	if err := p.auth.uses.flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	var usage struct {
		Usage struct {
			Requests   int64 `json:"requests"`
			WindowDays int   `json:"windowDays"`
		} `json:"usage"`
		LastUsedAt *string `json:"lastUsedAt"`
	}
	recorder = p.want(http.StatusOK, apiKeyPgFileKey, http.MethodGet, api.PathAPIKeys+"/"+created.APIKey.ID+"/usage", "")
	if err := json.Unmarshal(recorder.Body.Bytes(), &usage); err != nil {
		t.Fatal(err)
	}
	// The key made three authenticated requests that reached the handler (the
	// list, the refused create, the list after the rotate) and one refused at
	// the middleware does not count.
	if usage.Usage.Requests != 3 || usage.Usage.WindowDays != 30 || usage.LastUsedAt == nil {
		t.Fatalf("usage = %+v, lastUsedAt = %v", usage.Usage, usage.LastUsedAt)
	}

	// Revoke: the next request is 401, the list no longer holds the key, the
	// usage still answers, and a rotate is 404.
	revoked := p.want(http.StatusOK, apiKeyPgFileKey, http.MethodDelete, api.PathAPIKeys+"/"+created.APIKey.ID, "")
	if ids := apiKeyOpsPgIDs(t, revoked); slices.Contains(ids, created.APIKey.ID) {
		t.Fatalf("the revoked key is still listed: %v", ids)
	}
	p.want(http.StatusUnauthorized, rotated.Secret, http.MethodGet, api.PathAPIKeys, "")
	p.want(http.StatusOK, apiKeyPgFileKey, http.MethodDelete, api.PathAPIKeys+"/"+created.APIKey.ID, "")
	p.want(http.StatusOK, apiKeyPgFileKey, http.MethodGet, api.PathAPIKeys+"/"+created.APIKey.ID+"/usage", "")
	if got := apiKeyOpsPgCode(t, p.want(http.StatusNotFound, apiKeyPgFileKey, http.MethodPost,
		api.PathAPIKeys+"/"+created.APIKey.ID+"/rotate", "")); got != "not_found" {
		t.Fatalf("rotate of a revoked key: %q", got)
	}
}

// TestAPIKeyOpsPgExpiredRotate: an expired key cannot be rotated, and its
// secret stays refused.
func TestAPIKeyOpsPgExpiredRotate(t *testing.T) {
	p := apiKeyOpsPgNew(t)
	var created apiKeyOpsPgSecretAnswer
	recorder := p.want(http.StatusCreated, apiKeyPgFileKey, http.MethodPost, api.PathAPIKeysScoped,
		`{"name":"short","actions":["exec"],"ttl":"1h"}`)
	if err := json.Unmarshal(recorder.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if _, err := p.store.Pool().Exec(t.Context(),
		`UPDATE api_keys SET expires_at = now() - interval '1 second' WHERE public_id = $1`, created.APIKey.ID); err != nil {
		t.Fatal(err)
	}
	if got := apiKeyOpsPgCode(t, p.want(http.StatusConflict, apiKeyPgFileKey, http.MethodPost,
		api.PathAPIKeys+"/"+created.APIKey.ID+"/rotate", "")); got != "api_key_expired" {
		t.Fatalf("rotate of an expired key: %q", got)
	}
	if got := apiKeyOpsPgCode(t, p.want(http.StatusForbidden, created.Secret, http.MethodGet, api.PathAPIKeys, "")); got != "api_key_expired" {
		t.Fatalf("the expired key's own request: %q", got)
	}
}

// TestAPIKeyOpsPgLimitedKeyListsNothing: a key limited to a sandbox gets an
// empty list from the real store, and a key without a limit gets all.
func TestAPIKeyOpsPgLimitedKeyListsNothing(t *testing.T) {
	p := apiKeyOpsPgNew(t)
	owner, err := p.store.EnsureAccount(t.Context(), "pg-owner")
	if err != nil {
		t.Fatal(err)
	}
	_, limited, err := p.store.CreateAPIKey(t.Context(), owner.ID, db.NewAPIKey{
		Name: "limited", Prefix: "bmb_", Actions: []string{"account.read"}, SandboxIDs: []string{"bx_only"},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, open, err := p.store.CreateAPIKey(t.Context(), owner.ID, db.NewAPIKey{
		Name: "open", Prefix: "bmb_", Actions: []string{"account.read"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if ids := apiKeyOpsPgIDs(t, p.want(http.StatusOK, limited, http.MethodGet, api.PathAPIKeys, "")); len(ids) != 0 {
		t.Fatalf("a limited key listed %v", ids)
	}
	if ids := apiKeyOpsPgIDs(t, p.want(http.StatusOK, open, http.MethodGet, api.PathAPIKeys, "")); len(ids) != 3 {
		t.Fatalf("an unlimited read key listed %v, want the file key and the two made here", ids)
	}
}

// TestAPIKeyOpsPgRotateRefusesFileKey: a key of the keys file cannot be
// rotated, by itself or by another key: the answer is 409 conflict, its row is
// unchanged, its file secret still works, and a restart still makes exactly
// one working key of it (a rotate would have made the next start add a second
// and revoke the rotated one).
func TestAPIKeyOpsPgRotateRefusesFileKey(t *testing.T) {
	p := apiKeyOpsPgNew(t)
	_, seen := apiKeyTestDo(t, p.auth, "Bearer "+apiKeyPgFileKey)
	if seen == nil || seen.KeyPublicID == "" {
		t.Fatal("the file key has no identity")
	}
	keyID := uuid.MustParse(seen.KeyID)
	before, err := p.store.APIKeyByID(t.Context(), keyID)
	if err != nil {
		t.Fatal(err)
	}
	if before.CredentialLane != db.CredentialLegacy {
		t.Fatalf("the file key's lane is %q", before.CredentialLane)
	}

	// Another key with every action also cannot. It never expires, like the
	// file key: an admin key that expires (the default) could not create the
	// file key, so the subset rule refuses it first, with a 403.
	var admin, expiring apiKeyOpsPgSecretAnswer
	recorder := p.want(http.StatusCreated, apiKeyPgFileKey, http.MethodPost, api.PathAPIKeysScoped,
		`{"name":"admin","preset":"admin","ttl":"never"}`)
	if err := json.Unmarshal(recorder.Body.Bytes(), &admin); err != nil {
		t.Fatal(err)
	}
	recorder = p.want(http.StatusCreated, apiKeyPgFileKey, http.MethodPost, api.PathAPIKeysScoped,
		`{"name":"admin-30d","preset":"admin"}`)
	if err := json.Unmarshal(recorder.Body.Bytes(), &expiring); err != nil {
		t.Fatal(err)
	}
	target := api.PathAPIKeys + "/" + seen.KeyPublicID + "/rotate"
	for name, secret := range map[string]string{"itself": apiKeyPgFileKey, "another key": admin.Secret} {
		if got := apiKeyOpsPgCode(t, p.want(http.StatusConflict, secret, http.MethodPost, target, "")); got != "conflict" {
			t.Fatalf("rotate by %s: code %q, want conflict", name, got)
		}
	}
	// An admin key that expires could not create the file key, which never
	// does: the subset rule answers first, 403 for the expiry, and the order
	// of the checks stays 403 before 409.
	refused := p.want(http.StatusForbidden, expiring.Secret, http.MethodPost, target, "")
	var refusal struct {
		Code  string `json:"code"`
		Error struct {
			Details struct {
				Scope string `json:"scope"`
			} `json:"details"`
		} `json:"error"`
	}
	if err := json.Unmarshal(refused.Body.Bytes(), &refusal); err != nil {
		t.Fatal(err)
	}
	if refusal.Code != "api_key_action_forbidden" || refusal.Error.Details.Scope != "expiry" {
		t.Fatalf("rotate by an expiring admin key: code %q, scope %q, want api_key_action_forbidden for expiry",
			refusal.Code, refusal.Error.Details.Scope)
	}

	after, err := p.store.APIKeyByID(t.Context(), keyID)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("a refused rotate changed the row:\nbefore %+v\nafter  %+v", before, after)
	}
	p.want(http.StatusOK, apiKeyPgFileKey, http.MethodGet, api.PathAPIKeys, "")

	restarted := apiKeyPgBoot(t, p.store)
	if recorder, _ := apiKeyTestDo(t, restarted, "Bearer "+apiKeyPgFileKey); recorder.Code != http.StatusNoContent {
		t.Fatalf("the file secret after a restart: %d", recorder.Code)
	}
	if n := apiKeyPgCount(t, p.store, `SELECT count(*) FROM api_keys WHERE credential_lane = 'legacy' AND revoked_at IS NULL`); n != 1 {
		t.Fatalf("%d working keys-file keys after a restart, want 1", n)
	}
}
