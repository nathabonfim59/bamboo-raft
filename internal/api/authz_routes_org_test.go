package api_test

// An org key (a key bound to one org) may use an account-level route only
// where the route's rule opts in: deny by default. These tests pin the opt-in
// set exactly and enforce the real route table with an org identity.

import (
	"encoding/json/v2"
	"maps"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
)

// authzOrgPathParam matches one path parameter of a route pattern.
var authzOrgPathParam = regexp.MustCompile(`\{[^}]*\}`)

// authzOrgOrgID is the org an org identity is bound to.
const authzOrgOrgID = "0199a000-0000-7000-8000-0000000000c1"

// TestAuthzRoutesOrgKeyOptIns lists the account-level routes open to org keys,
// exactly. A new route cannot opt in without changing this list in the same
// change; the package that makes a route use the org's wallet adds it.
func TestAuthzRoutesOrgKeyOptIns(t *testing.T) {
	want := []string{
		"GET " + api.PathMe,
		"GET " + api.PathLimits,
		"GET " + api.PathInfo,
		"GET " + api.PathCallerAddress,
		"GET " + api.PathOrgs,
		"GET " + api.PathDeletionOperation,
		"GET " + api.PathDeletionSteps,
		"GET " + api.PathSandboxes,
		"POST " + api.PathSandboxes,
		"GET " + api.PathAgentsActivity,
		"GET " + api.PathSnapshots,
		"GET " + api.PathSavedSnapshots,
		"GET " + api.PathSavedSnapshot,
		"DELETE " + api.PathSavedSnapshot,
		"GET " + api.PathSavedSnapshotShares,
		"POST " + api.PathSavedSnapshotShares,
		"DELETE " + api.PathSavedSnapshotShare,
		"GET " + api.PathNamedSnapshots,
		"GET " + api.PathNamedSnapshot,
		"DELETE " + api.PathNamedSnapshot,
		"GET " + api.PathEnvironments,
		"POST " + api.PathEnvironments,
		"PUT " + api.PathEnvironment,
		"DELETE " + api.PathEnvironment,
		"POST " + api.PathEnvironmentUpgrade,
		"PUT " + api.PathEnvironmentVar,
		"DELETE " + api.PathEnvironmentVar,
		"PUT " + api.PathEnvironmentSecretFiles,
		"DELETE " + api.PathEnvironmentSecretFiles,
		"POST " + api.PathEnvironmentRepos,
		"DELETE " + api.PathEnvironmentRepo,
	}
	var got []string
	for pattern, rule := range api.AuthzRoutes() {
		if rule.OrgKey {
			got = append(got, pattern)
			if rule.Level != authz.Account {
				t.Errorf("%s opts in to org keys at level %q, not account", pattern, rule.Level)
			}
		}
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("routes open to org keys:\n got %q\nwant %q", got, want)
	}
}

// authzOrgServe sends one request with identity through the real route table's
// Enforce over a mux holding every pattern of the table, and returns the
// status, the error code and the pattern the request matched.
func authzOrgServe(t *testing.T, handler http.Handler, mux *http.ServeMux, method, path string, identity auth.Identity) (int, string, string) {
	t.Helper()
	request := httptest.NewRequestWithContext(t.Context(), method, path, nil)
	_, matched := mux.Handler(request)
	request = request.WithContext(auth.WithIdentity(request.Context(), identity))
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	var envelope struct {
		Code string `json:"code"`
	}
	if recorder.Code >= http.StatusBadRequest {
		if err := json.Unmarshal(recorder.Body.Bytes(), &envelope); err != nil {
			t.Fatalf("%s %s: body is not an envelope: %v", method, path, err)
		}
	}
	return recorder.Code, envelope.Code, matched
}

// TestAuthzRoutesOrgKeyEnforced runs Enforce over the real table: every
// account-level route refuses an org identity holding every action with 403
// api_key_org_forbidden unless its rule opts in, and a personal identity passes
// every one of them.
func TestAuthzRoutesOrgKeyEnforced(t *testing.T) {
	table := api.AuthzRoutes()
	mux := http.NewServeMux()
	for _, pattern := range slices.Sorted(maps.Keys(table)) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	}
	handler := authz.Enforce(mux, table, mux)
	orgKey := auth.Identity{Owner: "authz-owner", KeyID: "authz-key", OrgID: authzOrgOrgID, Actions: []string{string(authz.All)}}
	personal := auth.Identity{Owner: "authz-owner", KeyID: "authz-key", Actions: []string{string(authz.All)}}

	seen := 0
	for _, pattern := range slices.Sorted(maps.Keys(table)) {
		if table[pattern].Level != authz.Account {
			continue
		}
		method, path, _ := strings.Cut(pattern, " ")
		path = authzOrgPathParam.ReplaceAllString(path, "sample")
		t.Run(pattern, func(t *testing.T) {
			status, code, matched := authzOrgServe(t, handler, mux, method, path, orgKey)
			rule, ok := table[matched]
			if !ok || rule.Level != authz.Account {
				t.Skipf("the sample path reaches %q, which is not an account route", matched)
			}
			if rule.OrgKey {
				if status != http.StatusNoContent {
					t.Errorf("org key: status %d code %q on %s, an opted-in route", status, code, matched)
				}
			} else if status != http.StatusForbidden || code != apierr.CodeAPIKeyOrgForbidden {
				t.Errorf("org key: status %d code %q on %s, want 403 %s", status, code, matched, apierr.CodeAPIKeyOrgForbidden)
			}
			if status, code, _ := authzOrgServe(t, handler, mux, method, path, personal); status != http.StatusNoContent {
				t.Errorf("personal key: status %d code %q", status, code)
			}
			seen++
		})
	}
	if seen == 0 {
		t.Fatal("no account-level route was checked")
	}
}

// TestAuthzRoutesOrgKeyRefusedOnAccountReads is the bug the opt-in field fixes:
// an org key holding account.read used to pass the account.read routes of P6
// (credential profiles, AI proxy, AI usage, agent settings) and read the
// person's own settings, because only account.admin routes were refused.
func TestAuthzRoutesOrgKeyRefusedOnAccountReads(t *testing.T) {
	table := api.AuthzRoutes()
	mux := http.NewServeMux()
	for _, pattern := range slices.Sorted(maps.Keys(table)) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	}
	handler := authz.Enforce(mux, table, mux)
	orgKey := auth.Identity{Owner: "authz-owner", KeyID: "authz-key", OrgID: authzOrgOrgID, Actions: []string{string(authz.AccountRead)}}

	tests := []struct {
		name string
		path string
	}{
		{"credential profiles", api.PathCredentialProfiles},
		{"credential accounts", api.PathCredentialAccounts},
		{"AI proxy", api.PathAIProxy},
		{"AI usage", api.PathAIUsage},
		{"agent settings", api.PathAgentSettings},
		{"provider models", api.PathProviderModels},
		{"key list", api.PathAPIKeys},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			status, code, _ := authzOrgServe(t, handler, mux, http.MethodGet, tt.path, orgKey)
			if status != http.StatusForbidden || code != apierr.CodeAPIKeyOrgForbidden {
				t.Fatalf("status %d code %q, want 403 %s", status, code, apierr.CodeAPIKeyOrgForbidden)
			}
		})
	}
}
