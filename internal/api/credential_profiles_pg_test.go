package api_test

// The credential profile routes (credential_profiles.go) against PostgreSQL,
// through the real mux, every answer validated against api/bbraft-v1.yaml and
// the error-code matrix of internal/compat. They skip without
// BBRAFT_TEST_DATABASE_URL (see internal/db/dbtest). Helpers carry the credAPI
// prefix. Keys are planted so that a test can look for them in every answer and
// in the log, where they must never be.

import (
	"bytes"
	"encoding/json/v2"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
)

const (
	credAPIKeyA   = "sk-planted-api-AAAA-0001"
	credAPIKeyB   = "sk-planted-api-BBBB-0002"
	credAPIKeyC   = "sk-planted-api-CCCC-0003"
	credAPICustom = "sk_live_planted_custom_9"
	credAPIBase   = "/api/v1/credential-profiles"
)

// credAPIHarness serves the credential profile and environment routes of one
// database.
type credAPIHarness struct {
	t     *testing.T
	mux   *http.ServeMux
	logs  *bytes.Buffer
	store *db.Store
	// seen is every answer body, to look for planted values in.
	seen []string
}

func credAPINew(t *testing.T) *credAPIHarness {
	t.Helper()
	store := dbtest.Open(t)
	logs := &bytes.Buffer{}
	logger := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	profiles, err := api.NewCredentialProfileHandlers(api.CredentialProfileOptions{Store: store, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	environments, err := api.NewEnvironmentHandlers(api.EnvironmentOptions{Store: store, Usage: store, Profiles: store, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	api.RegisterCredentialProfiles(mux, profiles)
	api.RegisterEnvironments(mux, environments)
	return &credAPIHarness{t: t, mux: mux, logs: logs, store: store}
}

func (h *credAPIHarness) owner(name string) string {
	h.t.Helper()
	acc, err := h.store.EnsureAccount(h.t.Context(), name)
	if err != nil {
		h.t.Fatal(err)
	}
	return acc.ID.String()
}

// do serves one request as owner, checks the status, the no-store header and
// the answer against the document's operation.
func (h *credAPIHarness) do(owner, operation, method, target, body string, status int) *httptest.ResponseRecorder {
	h.t.Helper()
	request := coreCompatRequest(method, target, body, owner)
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	recorder := snapshotCompatServe(h.mux, request)
	h.seen = append(h.seen, recorder.Body.String())
	if recorder.Code != status {
		h.t.Fatalf("%s %s: status = %d, want %d: %s", method, target, recorder.Code, status, recorder.Body)
	}
	if got := recorder.Header().Get("Cache-Control"); got != "no-store" {
		h.t.Errorf("%s %s: Cache-Control = %q, want no-store", method, target, got)
	}
	if operation != "" {
		coreCompatAssert(h.t, coreCompatValidators(h.t), operation, status, recorder)
	}
	return recorder
}

// refuse is do for an error answer: it also checks the code.
func (h *credAPIHarness) refuse(owner, operation, method, target, body string, status int, code string) {
	h.t.Helper()
	envWantCode(h.t, h.do(owner, operation, method, target, body, status), code)
}

type credAPIProfile struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	IsDefault bool   `json:"isDefault"`
	Owner     struct {
		ID             string `json:"id"`
		Kind           string `json:"kind"`
		Name           string `json:"name"`
		AIProxyEnabled bool   `json:"aiProxyEnabled"`
	} `json:"owner"`
	CanManage  bool                                   `json:"canManage"`
	Connected  []string                               `json:"connected"`
	Accounts   map[string][]api.CredentialAccountWire `json:"accounts"`
	CustomAPIs []string                               `json:"customApis"`
}

func credAPIOne(t *testing.T, r *httptest.ResponseRecorder) credAPIProfile {
	t.Helper()
	var out struct {
		Type    string         `json:"type"`
		Success bool           `json:"success"`
		Profile credAPIProfile `json:"profile"`
	}
	if err := json.Unmarshal(r.Body.Bytes(), &out); err != nil || !out.Success {
		t.Fatalf("decode profile: %v", err)
	}
	return out.Profile
}

func credAPIList(t *testing.T, r *httptest.ResponseRecorder) []credAPIProfile {
	t.Helper()
	var out struct {
		Type     string           `json:"type"`
		Profiles []credAPIProfile `json:"profiles"`
	}
	if err := json.Unmarshal(r.Body.Bytes(), &out); err != nil || out.Type != api.TypeCredentialProfileList {
		t.Fatalf("decode list: %v (type %q)", err, out.Type)
	}
	return out.Profiles
}

func credAPIAccounts(t *testing.T, r *httptest.ResponseRecorder) (profile string, accounts []api.CredentialAccountWire) {
	t.Helper()
	var out struct {
		Type      string                      `json:"type"`
		ProfileID string                      `json:"profileId"`
		Accounts  []api.CredentialAccountWire `json:"accounts"`
	}
	if err := json.Unmarshal(r.Body.Bytes(), &out); err != nil || out.Type != api.TypeCredentialAccountList {
		t.Fatalf("decode accounts: %v (type %q)", err, out.Type)
	}
	return out.ProfileID, out.Accounts
}

// TestCredentialProfileRoutesFlow runs the 12 operations once, in the order a
// user would, each answer validated against the document.
func TestCredentialProfileRoutesFlow(t *testing.T) {
	h := credAPINew(t)
	a := h.owner("cred-api-flow")

	list := credAPIList(t, h.do(a, "listCredentialProfiles", http.MethodGet, credAPIBase, "", http.StatusOK))
	if len(list) != 1 || list[0].Name != "default" || !list[0].IsDefault || !list[0].CanManage ||
		list[0].Owner.Kind != "personal" || list[0].Owner.ID != a || list[0].Owner.AIProxyEnabled ||
		len(list[0].Connected) != 0 || list[0].Accounts == nil || list[0].CustomAPIs == nil {
		t.Fatalf("list = %+v", list)
	}

	// Set a key on the default profile, by name.
	p := credAPIOne(t, h.do(a, "setCredentialProfileKey", http.MethodPut, credAPIBase+"/default/keys/anthropic-api-key",
		`{"value":"`+credAPIKeyA+`"}`, http.StatusOK))
	acc := p.Accounts["anthropic-api-key"]
	if len(p.Connected) != 1 || p.Connected[0] != "anthropic-api-key" || len(acc) != 1 || !acc[0].Active || acc[0].Label != "…0001" {
		t.Fatalf("after set = %+v", p)
	}

	// copyFrom, then keepCurrent on the copy, addressed by id.
	rec := h.do(a, "createCredentialProfile", http.MethodPost, credAPIBase, `{"name":"work","copyFrom":"default"}`, http.StatusCreated)
	work := credAPIOne(t, rec)
	if work.IsDefault || len(work.Accounts["anthropic-api-key"]) != 1 || work.Accounts["anthropic-api-key"][0].ID == acc[0].ID {
		t.Fatalf("copy = %+v", work)
	}
	workPath := credAPIBase + "/" + work.ID
	credAPIOne(t, h.do(a, "setCredentialProfileKey", http.MethodPut, workPath+"/keys/anthropic-api-key",
		`{"value":"`+credAPIKeyB+`","keepCurrent":true}`, http.StatusOK))

	// Accounts: list, add, switch, forget.
	_, accounts := credAPIAccounts(t, h.do(a, "listCredentialAccounts", http.MethodGet, workPath+"/accounts/anthropic-api-key", "", http.StatusOK))
	if len(accounts) != 2 || accounts[0].Active || !accounts[1].Active {
		t.Fatalf("accounts = %+v", accounts)
	}
	profileID, accounts := credAPIAccounts(t, h.do(a, "addCredentialAccount", http.MethodPost, workPath+"/accounts/anthropic-api-key",
		`{"value":"`+credAPIKeyC+`"}`, http.StatusCreated))
	if profileID != work.ID || len(accounts) != 3 || accounts[2].Active || !accounts[1].Active {
		t.Fatalf("after add = %+v", accounts)
	}
	_, accounts = credAPIAccounts(t, h.do(a, "switchCredentialAccount", http.MethodPut,
		workPath+"/accounts/anthropic-api-key/"+accounts[2].ID+"/active", "", http.StatusOK))
	if !accounts[2].Active || accounts[1].Active {
		t.Fatalf("after switch = %+v", accounts)
	}
	_, accounts = credAPIAccounts(t, h.do(a, "deleteCredentialAccount", http.MethodDelete,
		workPath+"/accounts/anthropic-api-key/"+accounts[2].ID, "", http.StatusOK))
	if len(accounts) != 2 || !accounts[0].Active {
		t.Fatalf("after forgetting the active = %+v", accounts)
	}

	// Custom APIs.
	p = credAPIOne(t, h.do(a, "setCredentialProfileCustomApi", http.MethodPut, workPath+"/custom-apis/STRIPE_KEY",
		`{"value":"`+credAPICustom+`","baseUrl":"https://api.stripe.com/v1"}`, http.StatusOK))
	if len(p.CustomAPIs) != 1 || p.CustomAPIs[0] != "STRIPE_KEY" {
		t.Fatalf("custom apis = %v", p.CustomAPIs)
	}
	p = credAPIOne(t, h.do(a, "deleteCredentialProfileCustomApi", http.MethodDelete, workPath+"/custom-apis/STRIPE_KEY", "", http.StatusOK))
	if len(p.CustomAPIs) != 0 {
		t.Fatalf("custom apis after delete = %v", p.CustomAPIs)
	}

	// Rename and default; false is ignored.
	p = credAPIOne(t, h.do(a, "updateCredentialProfile", http.MethodPut, workPath, `{"name":"team","isDefault":false}`, http.StatusOK))
	if p.Name != "team" || p.IsDefault {
		t.Fatalf("rename = %+v", p)
	}
	p = credAPIOne(t, h.do(a, "updateCredentialProfile", http.MethodPut, credAPIBase+"/team", `{"isDefault":true}`, http.StatusOK))
	if !p.IsDefault {
		t.Fatalf("make default = %+v", p)
	}
	list = credAPIList(t, h.do(a, "listCredentialProfiles", http.MethodGet, credAPIBase, "", http.StatusOK))
	defaults := 0
	for _, pr := range list {
		if pr.IsDefault {
			defaults++
		}
	}
	if len(list) != 2 || defaults != 1 {
		t.Fatalf("list = %+v", list)
	}

	// Remove the credential, then delete the profile that is not the default.
	p = credAPIOne(t, h.do(a, "deleteCredentialProfileKey", http.MethodDelete, workPath+"/keys/anthropic-api-key", "", http.StatusOK))
	if len(p.Connected) != 0 {
		t.Fatalf("connected after removal = %v", p.Connected)
	}
	h.refuse(a, "deleteCredentialProfile", http.MethodDelete, workPath, "", http.StatusConflict, "is_default")
	rec = h.do(a, "deleteCredentialProfile", http.MethodDelete, credAPIBase+"/default", "", http.StatusOK)
	var deleted struct {
		Type    string `json:"type"`
		Success bool   `json:"success"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &deleted); err != nil || !deleted.Success || deleted.Type != api.TypeCredentialProfileDeleted {
		t.Fatalf("delete answer = %s", rec.Body)
	}

	// Nothing the flow sent is in an answer or in the log.
	credAPINoSecrets(t, h, credAPIKeyA, credAPIKeyB, credAPIKeyC, credAPICustom)
}

// credAPINoSecrets fails when a planted value is in an answer or in the log.
func credAPINoSecrets(t *testing.T, h *credAPIHarness, planted ...string) {
	t.Helper()
	all := strings.Join(h.seen, "\n") + h.logs.String()
	for _, v := range planted {
		if strings.Contains(all, v) {
			t.Errorf("a planted value (%s…) is in an answer or in the log", v[:10])
		}
	}
}

// TestCredentialProfileRoutesRefusals checks every error code of the matrix at
// least once, and that none of them quotes a value.
func TestCredentialProfileRoutesRefusals(t *testing.T) {
	h := credAPINew(t)
	a := h.owner("cred-api-refuse")
	b := h.owner("cred-api-refuse-b")
	base := credAPIBase
	key := base + "/default/keys/anthropic-api-key"

	h.refuse(a, "createCredentialProfile", http.MethodPost, base, `{"name":"bad name"}`, http.StatusBadRequest, "invalid_name")
	h.refuse(a, "createCredentialProfile", http.MethodPost, base, `{}`, http.StatusBadRequest, "invalid_name")
	h.refuse(a, "createCredentialProfile", http.MethodPost, base, `{"name":3}`, http.StatusBadRequest, "invalid_json")
	h.refuse(a, "createCredentialProfile", http.MethodPost, base, `{"name":"x","extra":1}`, http.StatusBadRequest, "invalid_json")
	h.refuse(a, "createCredentialProfile", http.MethodPost, base, `{"name":"x","org":"acme"}`, http.StatusForbidden, "not_org_member")
	h.refuse(a, "createCredentialProfile", http.MethodPost, base, `{"name":"x","copyFrom":"nope"}`, http.StatusNotFound, "credential_profile_not_found")
	h.do(a, "createCredentialProfile", http.MethodPost, base, `{"name":"work"}`, http.StatusCreated)
	h.refuse(a, "createCredentialProfile", http.MethodPost, base, `{"name":"work"}`, http.StatusConflict, "conflict")
	h.refuse(a, "createCredentialProfile", http.MethodPost, base, `{"name":"default"}`, http.StatusConflict, "conflict")
	// The same name in another account is its own profile.
	h.do(b, "createCredentialProfile", http.MethodPost, base, `{"name":"work"}`, http.StatusCreated)

	h.refuse(a, "updateCredentialProfile", http.MethodPut, base+"/nope", `{"name":"y"}`, http.StatusNotFound, "not_found")
	h.refuse(a, "updateCredentialProfile", http.MethodPut, base+"/work", `{"name":"default"}`, http.StatusConflict, "conflict")
	h.refuse(a, "updateCredentialProfile", http.MethodPut, base+"/work", `{"name":"no good"}`, http.StatusBadRequest, "invalid_name")
	h.refuse(a, "updateCredentialProfile", http.MethodPut, base+"/work", `{"access":{"restricted":true}}`, http.StatusBadRequest, "invalid_access")
	h.refuse(a, "updateCredentialProfile", http.MethodPut, base+"/work", `{"isDefault":"yes"}`, http.StatusBadRequest, "invalid_json")
	h.do(a, "updateCredentialProfile", http.MethodPut, base+"/work", `{"access":null}`, http.StatusOK)

	h.refuse(a, "deleteCredentialProfile", http.MethodDelete, base+"/nope", "", http.StatusNotFound, "not_found")
	h.refuse(a, "deleteCredentialProfile", http.MethodDelete, base+"/default", "", http.StatusConflict, "is_default")

	// Keys.
	for _, id := range []string{"claude-subscription", "chatgpt-subscription", "kimi-subscription", "mistral-vibe-subscription",
		"grok-subscription", "claude-bedrock", "codex-bedrock"} {
		body := `{"value":"` + credAPIKeyA + `"}`
		h.refuse(a, "setCredentialProfileKey", http.MethodPut, base+"/default/keys/"+id, body, http.StatusBadRequest, "not_an_api_key")
		h.refuse(a, "addCredentialAccount", http.MethodPost, base+"/default/accounts/"+id, body, http.StatusBadRequest, "not_an_api_key")
	}
	h.refuse(a, "setCredentialProfileKey", http.MethodPut, base+"/default/keys/not-a-credential", `{"value":"`+credAPIKeyA+`"}`,
		http.StatusBadRequest, "invalid_request")
	h.refuse(a, "setCredentialProfileKey", http.MethodPut, key, `{}`, http.StatusBadRequest, "invalid_request")
	h.refuse(a, "setCredentialProfileKey", http.MethodPut, key, `{"value":"has a space"}`, http.StatusBadRequest, "invalid_request")
	h.refuse(a, "setCredentialProfileKey", http.MethodPut, key, `{"value":"`+strings.Repeat("k", 8193)+`"}`, http.StatusBadRequest, "invalid_request")
	h.refuse(a, "setCredentialProfileKey", http.MethodPut, key, `{"value":5}`, http.StatusBadRequest, "invalid_json")
	h.refuse(a, "setCredentialProfileKey", http.MethodPut, base+"/nope/keys/anthropic-api-key", `{"value":"`+credAPIKeyA+`"}`,
		http.StatusNotFound, "not_found")
	h.refuse(b, "setCredentialProfileKey", http.MethodPut, base+"/"+credAPIDefaultID(t, h, a)+"/keys/anthropic-api-key",
		`{"value":"`+credAPIKeyA+`"}`, http.StatusNotFound, "not_found")
	h.refuse(a, "deleteCredentialProfileKey", http.MethodDelete, base+"/default/keys/not-a-credential", "", http.StatusBadRequest, "invalid_request")
	h.refuse(a, "deleteCredentialProfileKey", http.MethodDelete, base+"/nope/keys/anthropic-api-key", "", http.StatusNotFound, "not_found")
	// Removing what is not there, even a sign-in, is not an error.
	h.do(a, "deleteCredentialProfileKey", http.MethodDelete, base+"/default/keys/claude-subscription", "", http.StatusOK)

	// Accounts.
	h.refuse(a, "listCredentialAccounts", http.MethodGet, base+"/default/accounts/not-a-credential", "", http.StatusBadRequest, "invalid_request")
	h.refuse(a, "listCredentialAccounts", http.MethodGet, base+"/nope/accounts/anthropic-api-key", "", http.StatusNotFound, "not_found")
	if _, accounts := credAPIAccounts(t, h.do(a, "listCredentialAccounts", http.MethodGet, base+"/default/accounts/claude-subscription", "", http.StatusOK)); len(accounts) != 0 {
		t.Fatalf("a sign-in has accounts: %+v", accounts)
	}
	h.refuse(a, "addCredentialAccount", http.MethodPost, base+"/default/accounts/anthropic-api-key", `{"value":""}`, http.StatusBadRequest, "invalid_request")
	h.refuse(a, "addCredentialAccount", http.MethodPost, base+"/nope/accounts/anthropic-api-key", `{"value":"`+credAPIKeyA+`"}`, http.StatusNotFound, "not_found")
	h.do(a, "addCredentialAccount", http.MethodPost, base+"/default/accounts/anthropic-api-key", `{"value":"`+credAPIKeyA+`"}`, http.StatusCreated)
	unknown := uuid.NewV7().String()
	h.refuse(a, "switchCredentialAccount", http.MethodPut, base+"/default/accounts/anthropic-api-key/"+unknown+"/active", "", http.StatusNotFound, "not_found")
	h.refuse(a, "switchCredentialAccount", http.MethodPut, base+"/default/accounts/anthropic-api-key/not-a-uuid/active", "", http.StatusNotFound, "not_found")
	h.refuse(a, "switchCredentialAccount", http.MethodPut, base+"/default/accounts/not-a-credential/"+unknown+"/active", "", http.StatusBadRequest, "invalid_request")
	h.refuse(a, "deleteCredentialAccount", http.MethodDelete, base+"/default/accounts/anthropic-api-key/"+unknown, "", http.StatusNotFound, "not_found")
	h.refuse(a, "deleteCredentialAccount", http.MethodDelete, base+"/default/accounts/not-a-credential/"+unknown, "", http.StatusBadRequest, "invalid_request")

	// Custom APIs.
	good := `{"value":"` + credAPICustom + `","baseUrl":"https://api.example.com/v1"}`
	for _, name := range []string{"lower", "ANTHROPIC_X", "OPENAI_X", "AWS_X", "X_BASE_URL", "1X"} {
		h.refuse(a, "setCredentialProfileCustomApi", http.MethodPut, base+"/default/custom-apis/"+name, good, http.StatusBadRequest, "invalid_name")
	}
	for _, u := range []string{"http://api.example.com", "https://localhost/", "https://203.0.113.9/", "https://api.example.com:8443/", ""} {
		h.refuse(a, "setCredentialProfileCustomApi", http.MethodPut, base+"/default/custom-apis/STRIPE_KEY",
			`{"value":"`+credAPICustom+`","baseUrl":"`+u+`"}`, http.StatusBadRequest, "invalid_url")
	}
	h.refuse(a, "setCredentialProfileCustomApi", http.MethodPut, base+"/default/custom-apis/STRIPE_KEY", `{"value":"x"}`, http.StatusBadRequest, "invalid_request")
	h.refuse(a, "setCredentialProfileCustomApi", http.MethodPut, base+"/default/custom-apis/STRIPE_KEY",
		`{"value":"a b","baseUrl":"https://api.example.com/"}`, http.StatusBadRequest, "invalid_request")
	h.refuse(a, "setCredentialProfileCustomApi", http.MethodPut, base+"/nope/custom-apis/STRIPE_KEY", good, http.StatusNotFound, "not_found")
	h.refuse(a, "deleteCredentialProfileCustomApi", http.MethodDelete, base+"/default/custom-apis/NOT_THERE", "", http.StatusNotFound, "not_found")
	h.refuse(a, "deleteCredentialProfileCustomApi", http.MethodDelete, base+"/nope/custom-apis/STRIPE_KEY", "", http.StatusNotFound, "not_found")

	credAPINoSecrets(t, h, credAPIKeyA, credAPICustom, strings.Repeat("k", 100))
}

// credAPIDefaultID reads the id of the owner's default profile.
func credAPIDefaultID(t *testing.T, h *credAPIHarness, owner string) string {
	t.Helper()
	for _, p := range credAPIList(t, h.do(owner, "listCredentialProfiles", http.MethodGet, credAPIBase, "", http.StatusOK)) {
		if p.IsDefault {
			return p.ID
		}
	}
	t.Fatal("no default profile")
	return ""
}

// TestCredentialProfileEnvironmentReference: an environment names a profile by
// id or name and answers its id; an unknown one is a 404; a profile that an
// environment names cannot be deleted until it names another.
func TestCredentialProfileEnvironmentReference(t *testing.T) {
	h := credAPINew(t)
	a := h.owner("cred-api-env")
	work := credAPIOne(t, h.do(a, "createCredentialProfile", http.MethodPost, credAPIBase, `{"name":"work"}`, http.StatusCreated))
	list := envDecodeList(t, h.do(a, "environments", http.MethodGet, api.PathEnvironments, "", http.StatusOK))
	if len(list) != 1 || list[0].CredentialProfileID != nil {
		t.Fatalf("a new environment names a profile: %+v", list)
	}
	envPutPath := api.PathEnvironments + "/" + list[0].ID

	// By name, then by id; the answer carries the id.
	got := envDecodeOne(t, h.do(a, "updateEnvironment", http.MethodPut, envPutPath, `{"credentialProfileId":"work"}`, http.StatusOK))
	if got.CredentialProfileID == nil || *got.CredentialProfileID != work.ID {
		t.Fatalf("by name: %+v", got.CredentialProfileID)
	}
	h.refuse(a, "deleteCredentialProfile", http.MethodDelete, credAPIBase+"/work", "", http.StatusConflict, "in_use")
	got = envDecodeOne(t, h.do(a, "updateEnvironment", http.MethodPut, envPutPath, `{"credentialProfileId":"`+work.ID+`","passSecrets":false}`, http.StatusOK))
	if got.CredentialProfileID == nil || *got.CredentialProfileID != work.ID {
		t.Fatalf("by id: %+v", got.CredentialProfileID)
	}
	// It reads back in the list, and an update that leaves it out keeps it.
	h.do(a, "updateEnvironment", http.MethodPut, envPutPath, `{"passSecrets":true}`, http.StatusOK)
	list = envDecodeList(t, h.do(a, "environments", http.MethodGet, api.PathEnvironments, "", http.StatusOK))
	if list[0].CredentialProfileID == nil || *list[0].CredentialProfileID != work.ID {
		t.Fatalf("list after an unrelated update: %+v", list[0].CredentialProfileID)
	}

	h.refuse(a, "updateEnvironment", http.MethodPut, envPutPath, `{"credentialProfileId":"nope"}`, http.StatusNotFound, "credential_profile_not_found")
	h.refuse(a, "updateEnvironment", http.MethodPut, envPutPath, `{"credentialProfileId":""}`, http.StatusNotFound, "credential_profile_not_found")
	h.refuse(a, "updateEnvironment", http.MethodPut, envPutPath, `{"credentialProfileId":7}`, http.StatusBadRequest, "invalid_json")
	h.refuse(a, "updateEnvironment", http.MethodPut, envPutPath, `{"proxyAiCredentials":true}`, http.StatusBadRequest, "ai_proxy_off")
	// Another account's profile is unknown.
	b := h.owner("cred-api-env-b")
	other := credAPIDefaultID(t, h, b)
	h.refuse(a, "updateEnvironment", http.MethodPut, envPutPath, `{"credentialProfileId":"`+other+`"}`, http.StatusNotFound, "credential_profile_not_found")

	// A refused update changed nothing: the profile is still named.
	list = envDecodeList(t, h.do(a, "environments", http.MethodGet, api.PathEnvironments, "", http.StatusOK))
	if list[0].CredentialProfileID == nil || *list[0].CredentialProfileID != work.ID {
		t.Fatalf("a refused update changed the profile: %+v", list[0].CredentialProfileID)
	}

	// null: the owner's default. Then the profile can go.
	got = envDecodeOne(t, h.do(a, "updateEnvironment", http.MethodPut, envPutPath, `{"credentialProfileId":null}`, http.StatusOK))
	if got.CredentialProfileID != nil {
		t.Fatalf("null: %+v", got.CredentialProfileID)
	}
	h.do(a, "deleteCredentialProfile", http.MethodDelete, credAPIBase+"/work", "", http.StatusOK)
}

// TestCredentialProfileRouteTable: every route has its rule, the reads need
// account.read and every change account.admin.
func TestCredentialProfileRouteTable(t *testing.T) {
	table := api.AuthzRoutes()
	patterns := api.CredentialProfileRoutePatterns()
	if len(patterns) != 12 {
		t.Fatalf("%d routes, want the 12 operations", len(patterns))
	}
	for _, pattern := range patterns {
		rule, ok := table[pattern]
		if !ok {
			t.Errorf("%s has no rule in AuthzRoutes", pattern)
			continue
		}
		want := authz.AccountAdmin
		if strings.HasPrefix(pattern, "GET ") {
			want = authz.AccountRead
		}
		if rule.Action != want || rule.Level != authz.Account {
			t.Errorf("%s: rule %+v, want %v at the account level", pattern, rule, want)
		}
	}
}
