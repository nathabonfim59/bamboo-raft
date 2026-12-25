package api

// What the access step does beyond the levels: a key's environments, the rows
// an account-level route names, the environment of a create, a store failure
// and deleted sandboxes. Helpers and fixtures are those of access_test.go.

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// accessTestScope is error.details.scope of a refusal.
func accessTestScope(t *testing.T, recorder *httptest.ResponseRecorder) string {
	t.Helper()
	var envelope struct {
		Error struct {
			Details struct {
				Scope string `json:"scope"`
			} `json:"details"`
		} `json:"error"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("body is not an error envelope: %q (%v)", recorder.Body.String(), err)
	}
	return envelope.Error.Details.Scope
}

// TestSandboxAccessEnvironmentKeyEveryRoute: over every sandbox route of the
// registry, a key with an environment list and no sandbox list reaches the
// sandboxes of its environments only, and a sandbox list, when there is one,
// decides alone.
func TestSandboxAccessEnvironmentKeyEveryRoute(t *testing.T) {
	table := AuthzRoutes()
	tests := []struct {
		name        string
		sandboxes   []string
		envs        []string
		environment string // of the sandbox
		scope       string // of the refusal; "" is allowed
	}{
		{name: "inside", envs: []string{accessTestEnvA}, environment: accessTestEnvA},
		{name: "outside", envs: []string{accessTestEnvA}, environment: accessTestEnvB, scope: "environments"},
		{name: "sandbox_without_environment", envs: []string{accessTestEnvA}, scope: "environments"},
		{name: "empty_list", envs: []string{}, environment: accessTestEnvA, scope: "environments"},
		{name: "sandbox_list_allows", sandboxes: []string{accessTestSandboxB}, envs: []string{accessTestEnvA}, environment: accessTestEnvB},
		{name: "sandbox_list_refuses", sandboxes: []string{accessTestSandboxA}, envs: []string{accessTestEnvA}, environment: accessTestEnvA, scope: "sandboxes"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			router := newAccessTestRouter(t, table, accessTestFixture{
				owner: accessTestPersonA, createdBy: accessTestPersonA, person: accessTestPersonA, environment: tt.environment,
			})
			identity := accessTestIdentity(accessTestPersonA, "", tt.sandboxes, tt.envs)
			for _, pattern := range accessTestSandboxPatterns(t, table) {
				t.Run(accessTestName(pattern), func(t *testing.T) {
					recorder := accessTestServe(t, router, pattern, accessTestSandboxB, accessTestEnvB, identity)
					if tt.scope == "" {
						accessTestExpect(t, recorder, http.StatusNoContent, "")
						return
					}
					accessTestExpect(t, recorder, http.StatusForbidden, apierr.CodeAPIKeySandboxForbidden)
					if got := accessTestScope(t, recorder); got != tt.scope {
						t.Fatalf("details.scope = %q, want %q", got, tt.scope)
					}
				})
			}
		})
	}
}

// accessTestRowPatterns are the account-level routes that name one saved
// snapshot or one deletion with param. The account.admin routes are the
// account's own settings: a custom API of a credential profile is a {name} too.
func accessTestRowPatterns(t *testing.T, param string) []string {
	t.Helper()
	var out []string
	for pattern, rule := range AuthzRoutes() {
		if rule.Level == authz.Account && rule.Action != authz.AccountAdmin && strings.Contains(pattern, "{"+param+"}") {
			out = append(out, pattern)
		}
	}
	if len(out) == 0 {
		t.Fatalf("no account-level route names a {%s}", param)
	}
	slices.Sort(out)
	return out
}

// TestAccessLimitedKeyAccountRows: a limited key reaches a saved snapshot, by
// any route that names one, and a deletion operation only when it reaches the
// sandbox behind it.
func TestAccessLimitedKeyAccountRows(t *testing.T) {
	table := AuthzRoutes()
	saved := &db.SavedSnapshot{
		OwnerID: accessTestUUID(accessTestPersonA), CreatedBy: accessTestUUID(accessTestPersonA), Name: "web", SandboxID: accessTestSandboxB,
	}
	operation := &db.DeletionOperation{
		OwnerID: accessTestUUID(accessTestPersonA), Kind: db.DeletionSandbox, TargetID: accessTestSandboxB,
	}
	ofSnapshot := &db.DeletionOperation{
		OwnerID: accessTestUUID(accessTestPersonA), Kind: db.DeletionSnapshot, TargetID: accessTestSnapshot,
	}
	keys := []struct {
		name     string
		identity auth.Identity
		allowed  bool
	}{
		{"unlimited", accessTestIdentity(accessTestPersonA, "", nil, nil), true},
		{"its_sandbox", accessTestIdentity(accessTestPersonA, "", []string{accessTestSandboxB}, nil), true},
		{"another_sandbox", accessTestIdentity(accessTestPersonA, "", []string{accessTestSandboxA}, nil), false},
		{"its_environment", accessTestIdentity(accessTestPersonA, "", nil, []string{accessTestEnvB}), true},
		{"another_environment", accessTestIdentity(accessTestPersonA, "", nil, []string{accessTestEnvA}), false},
	}
	rows := []struct {
		name      string
		param     string
		operation *db.DeletionOperation
	}{
		{"saved_snapshot", ParamSnapshotName, nil},
		{"sandbox_deletion", ParamOperationID, operation},
		{"snapshot_deletion", ParamOperationID, ofSnapshot},
	}
	for _, row := range rows {
		for _, key := range keys {
			t.Run(row.name+"/"+key.name, func(t *testing.T) {
				router := newAccessTestRouter(t, table, accessTestFixture{
					owner: accessTestPersonA, createdBy: accessTestPersonA, person: accessTestPersonA, environment: accessTestEnvB,
					// A sandbox whose deletion is followed is deleted already.
					deleted: true, saved: saved, operation: row.operation,
				})
				for _, pattern := range accessTestRowPatterns(t, row.param) {
					t.Run(accessTestName(pattern), func(t *testing.T) {
						recorder := accessTestServe(t, router, pattern, accessTestSandboxB, accessTestEnvB, key.identity)
						if key.allowed {
							accessTestExpect(t, recorder, http.StatusNoContent, "")
						} else {
							accessTestExpect(t, recorder, http.StatusForbidden, apierr.CodeAPIKeySandboxForbidden)
						}
					})
				}
			})
		}
	}
}

// TestAccessOrgRowsAreTheirCreators: in an org wallet a saved snapshot and a
// deletion answer 404 to every member but the person behind them. Once that
// person has left, the org's owner follows the deletion; the saved snapshot
// stays hidden.
func TestAccessOrgRowsAreTheirCreators(t *testing.T) {
	org := &db.OrgMembership{Org: db.Org{ID: accessTestUUID(accessTestOrgA)}, Role: db.OrgOwner}
	wallet := Wallet{Owner: accessTestUUID(accessTestPersonA), ID: accessTestUUID(accessTestOrgA), Org: org}
	identity := accessTestIdentity(accessTestPersonA, "", nil, nil)
	for _, tt := range []struct {
		name           string
		creator        string
		gone           bool // the creator is no longer a member
		savedHidden    bool
		deletionHidden bool
	}{
		{name: "own", creator: accessTestPersonA},
		{name: "teammate", creator: accessTestPersonB, savedHidden: true, deletionHidden: true},
		{name: "former teammate", creator: accessTestPersonB, gone: true, savedHidden: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			access, err := NewSandboxAccess(SandboxAccessOptions{Store: &accessTestStore{fixture: accessTestFixture{
				owner: accessTestOrgA, createdBy: tt.creator, creatorGone: tt.gone,
				person: accessTestPersonA, org: accessTestOrgA, role: "owner",
				saved:     &db.SavedSnapshot{OwnerID: wallet.ID, CreatedBy: accessTestUUID(tt.creator), SandboxID: accessTestSandboxB},
				operation: &db.DeletionOperation{OwnerID: wallet.ID, Kind: db.DeletionSandbox, TargetID: accessTestSandboxB},
			}}})
			if err != nil {
				t.Fatal(err)
			}
			for what, check := range map[string]struct {
				got  *apierr.Error
				want bool
			}{
				"saved snapshot": {access.savedSnapshotAccess(t.Context(), identity, wallet, "web", coreNotFound()), tt.savedHidden},
				"deletion":       {access.deletionAccess(t.Context(), identity, wallet, "bdop_0123456789abcdef0123456789abcdef"), tt.deletionHidden},
			} {
				if hidden := check.got != nil; hidden != check.want {
					t.Errorf("%s of %s: refused %v (%v), want %v", what, tt.name, hidden, check.got, check.want)
				}
				if check.got != nil && check.got.Status != http.StatusNotFound {
					t.Errorf("%s of %s: status %d, want 404", what, tt.name, check.got.Status)
				}
			}
		})
	}
}

// TestAccessWalletRoutesComplete: every account-level route that acts on
// sandboxes or snapshots passes the step's wallet part, which resolves the
// wallet and checks or scopes its rows.
func TestAccessWalletRoutesComplete(t *testing.T) {
	for pattern, rule := range AuthzRoutes() {
		if rule.Level != authz.Account {
			continue
		}
		switch rule.Action {
		case authz.SandboxRead, authz.SandboxCreate, authz.SnapshotRead, authz.SnapshotWrite:
			if !accessWalletRoute(pattern) {
				t.Errorf("%s shows or changes sandbox rows without the wallet step", pattern)
			}
		}
	}
}

// TestAccessListScope: the scope of a list is the key's limits, the sandbox
// list alone when there is one, and in an org wallet the person for the lists
// only a creator sees.
func TestAccessListScope(t *testing.T) {
	person, org := accessTestUUID(accessTestPersonA), accessTestUUID(accessTestOrgA)
	personal := Wallet{Owner: person, ID: person}
	orgWallet := Wallet{Owner: person, ID: org, Org: &db.OrgMembership{Org: db.Org{ID: org}}}
	sandboxes, envs := []string{accessTestSandboxA}, []string{accessTestEnvA}
	envIDs := []uuid.UUID{accessTestUUID(accessTestEnvA)}
	tests := []struct {
		name        string
		wallet      Wallet
		sandboxes   []string
		envs        []string
		creatorOnly bool
		want        db.SandboxScope
	}{
		{name: "personal", wallet: personal, creatorOnly: true},
		{name: "org_everyone", wallet: orgWallet},
		{name: "org_creator", wallet: orgWallet, creatorOnly: true, want: db.SandboxScope{CreatedBy: person}},
		{name: "sandboxes", wallet: personal, sandboxes: sandboxes, want: db.SandboxScope{SandboxIDs: sandboxes}},
		{name: "environments", wallet: personal, envs: envs, want: db.SandboxScope{EnvironmentIDs: envIDs}},
		{name: "both", wallet: personal, sandboxes: sandboxes, envs: envs, want: db.SandboxScope{SandboxIDs: sandboxes}},
		{name: "org_creator_environments", wallet: orgWallet, envs: envs, creatorOnly: true, want: db.SandboxScope{CreatedBy: person, EnvironmentIDs: envIDs}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, PathSandboxes, nil)
			request = request.WithContext(auth.WithIdentity(request.Context(), accessTestIdentity(accessTestPersonA, "", tt.sandboxes, tt.envs)))
			request = withEffectiveOwner(request, person, tt.wallet.ID, &tt.wallet)
			got, apiErr := listScope(request, tt.creatorOnly)
			if apiErr != nil {
				t.Fatal(apiErr)
			}
			if got.CreatedBy != tt.want.CreatedBy || !slices.Equal(got.SandboxIDs, tt.want.SandboxIDs) ||
				!slices.Equal(got.EnvironmentIDs, tt.want.EnvironmentIDs) {
				t.Fatalf("scope = %+v, want %+v", got, tt.want)
			}
		})
	}
	t.Run("empty_lists_stay_limits", func(t *testing.T) {
		for _, identity := range []auth.Identity{
			accessTestIdentity(accessTestPersonA, "", []string{}, nil), accessTestIdentity(accessTestPersonA, "", nil, []string{}),
		} {
			request := httptest.NewRequestWithContext(auth.WithIdentity(t.Context(), identity), http.MethodGet, PathSandboxes, nil)
			got, apiErr := listScope(request, false)
			if apiErr != nil || got.SandboxIDs == nil && got.EnvironmentIDs == nil {
				t.Fatalf("scope = %+v %v, want an empty list, not no limit", got, apiErr)
			}
		}
	})
}

// TestAccessKeyEnvironments: a limited key lists its own environments only.
func TestAccessKeyEnvironments(t *testing.T) {
	envs := []db.Environment{{ID: accessTestUUID(accessTestEnvA), Name: "alpha"}, {ID: accessTestUUID(accessTestEnvB), Name: "beta"}}
	for _, tt := range []struct {
		name string
		ids  []string
		want []string
	}{
		{"unlimited", nil, []string{"alpha", "beta"}},
		{"one", []string{accessTestEnvB}, []string{"beta"}},
		{"none", []string{}, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := auth.WithIdentity(t.Context(), accessTestIdentity(accessTestPersonA, "", nil, tt.ids))
			var got []string
			for _, e := range keyEnvironments(httptest.NewRequestWithContext(ctx, http.MethodGet, PathEnvironments, nil), envs) {
				got = append(got, e.Name)
			}
			if !slices.Equal(got, tt.want) {
				t.Fatalf("environments = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestAccessCreateEnvironment: the environment a limited key's create gets. One
// that names none takes the default environment when the key covers it, else
// the only one it covers, and is refused with the names when there are several.
func TestAccessCreateEnvironment(t *testing.T) {
	const other = "0199a000-0000-7000-8000-0000000000e3"
	alpha := db.Environment{ID: accessTestUUID(accessTestEnvA), Name: "alpha"}
	beta := db.Environment{ID: accessTestUUID(accessTestEnvB), Name: "beta"}
	base := db.Environment{ID: accessTestUUID(other), Name: "base", IsDefault: true}
	envs := []db.Environment{alpha, base, beta}
	both := []string{accessTestEnvA, accessTestEnvB}
	tests := []struct {
		name   string
		envs   []string
		body   string
		status int
		code   string
		picked string
	}{
		{name: "unlimited", body: `{}`, status: http.StatusNoContent},
		{name: "default_covered", envs: []string{accessTestEnvA, other}, body: `{}`, status: http.StatusNoContent, picked: "base"},
		{name: "only_one", envs: []string{accessTestEnvB}, body: `{}`, status: http.StatusNoContent, picked: "beta"},
		{name: "only_one_empty_body", envs: []string{accessTestEnvB}, status: http.StatusNoContent, picked: "beta"},
		{name: "several", envs: both, body: `{}`, status: http.StatusBadRequest, code: apierr.CodeEnvironmentRequired},
		{name: "none_left", envs: []string{}, body: `{}`, status: http.StatusForbidden, code: apierr.CodeAPIKeySandboxForbidden},
		{name: "named_inside", envs: both, body: `{"environment":"beta"}`, status: http.StatusNoContent, picked: "beta"},
		{name: "named_outside", envs: both, body: `{"environment":"base"}`, status: http.StatusForbidden, code: apierr.CodeAPIKeySandboxForbidden},
		// The handler answers 400 unknown_environment.
		{name: "named_unknown", envs: both, body: `{"environment":"nope"}`, status: http.StatusNoContent},
		{name: "no_environment", envs: both, body: `{"noEnv":true}`, status: http.StatusForbidden, code: apierr.CodeAPIKeySandboxForbidden},
	}
	validator := compat.Load(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			router := newAccessTestRouter(t, AuthzRoutes(), accessTestFixture{envs: envs})
			identity := accessTestIdentity(accessTestPersonA, "", nil, tt.envs)
			recorder := accessTestServeBody(t, router, "POST "+PathSandboxes, "", "", identity, tt.body)
			accessTestExpect(t, recorder, tt.status, tt.code)
			if tt.code != "" {
				if err := validator.Response("create", recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
					t.Error(err)
				}
			}
			if got := recorder.Header().Get(accessTestEnvironmentHeader); got != tt.picked {
				t.Fatalf("picked environment %q, want %q", got, tt.picked)
			}
			if tt.code == apierr.CodeEnvironmentRequired && !strings.Contains(recorder.Body.String(), `"environments":["alpha","beta"]`) {
				t.Fatalf("the refusal does not name the key's environments: %s", recorder.Body)
			}
		})
	}
	// Changing the environment of a sandbox the key reaches follows the same
	// limits; keeping it needs no name.
	for _, pattern := range []string{"POST " + PathSandboxResume, "POST " + PathSandboxFork} {
		for body, status := range map[string]int{
			`{}`: http.StatusNoContent, `{"environment":"beta"}`: http.StatusNoContent,
			`{"environment":"base"}`: http.StatusForbidden, `{"noEnv":true}`: http.StatusForbidden,
		} {
			t.Run(accessTestName(pattern+" "+body), func(t *testing.T) {
				router := newAccessTestRouter(t, AuthzRoutes(), accessTestFixture{
					owner: accessTestPersonA, createdBy: accessTestPersonA, person: accessTestPersonA, environment: accessTestEnvA, envs: envs,
				})
				recorder := accessTestServeBody(t, router, pattern, accessTestSandboxB, "", accessTestIdentity(accessTestPersonA, "", nil, both), body)
				if recorder.Code != status {
					t.Fatalf("status %d, want %d: %s", recorder.Code, status, recorder.Body)
				}
			})
		}
	}
}

// TestAccessSnapshotStoreFailure: a snapshot id the store fails to resolve is a
// logged 500, not a 404 that says the snapshot does not exist, and neither the
// answer nor the log holds the failure's text.
func TestAccessSnapshotStoreFailure(t *testing.T) {
	table := AuthzRoutes()
	for pattern, rule := range table {
		if rule.SandboxID != authz.SandboxIDSnapshot {
			continue
		}
		t.Run(accessTestName(pattern), func(t *testing.T) {
			logs := &bytes.Buffer{}
			router := newAccessTestRouter(t, table, accessTestFixture{
				owner: accessTestPersonA, createdBy: accessTestPersonA, person: accessTestPersonA,
				snapshotFail: errors.New("PLANTED-STORE-TEXT-5e1"), logger: slog.New(slog.NewTextHandler(logs, nil)),
			})
			recorder := accessTestServe(t, router, pattern, accessTestSandboxB, accessTestEnvB, accessTestIdentity(accessTestPersonA, "", nil, nil))
			accessTestExpect(t, recorder, http.StatusInternalServerError, "http_500")
			if !strings.Contains(logs.String(), "read snapshot's sandbox") {
				t.Errorf("the failure is not logged: %q", logs)
			}
			if strings.Contains(logs.String()+recorder.Body.String(), "PLANTED") {
				t.Errorf("the failure's text escaped: %q / %s", logs, recorder.Body)
			}
		})
	}
}

// TestAccessDeletedSandbox: a deleted sandbox reaches its owner level's
// handlers (a repeated DELETE answers the first one's operation) and is a plain
// 404 to every other member, never a 403 that says it was there.
func TestAccessDeletedSandbox(t *testing.T) {
	table := AuthzRoutes()
	for _, tt := range []struct {
		name    string
		creator string
		status  int
		code    string
	}{
		{"creator", accessTestPersonA, http.StatusNoContent, ""},
		{"teammate", accessTestPersonB, http.StatusNotFound, apierr.CodeNotFound},
	} {
		t.Run(tt.name, func(t *testing.T) {
			router := newAccessTestRouter(t, table, accessTestFixture{
				owner: accessTestOrgA, createdBy: tt.creator, person: accessTestPersonA,
				org: accessTestOrgA, role: "owner", visibility: "private", deleted: true,
			})
			for _, pattern := range accessTestSandboxPatterns(t, table) {
				t.Run(accessTestName(pattern), func(t *testing.T) {
					recorder := accessTestServe(t, router, pattern, accessTestSandboxB, accessTestEnvB, accessTestIdentity(accessTestPersonA, "", nil, nil))
					accessTestExpect(t, recorder, tt.status, tt.code)
				})
			}
		})
	}
}

// TestWalletIdempotencyKey: a personal wallet keeps the client's key as it is;
// in an org's wallet two members never share one.
func TestWalletIdempotencyKey(t *testing.T) {
	a, b, org := accessTestUUID(accessTestPersonA), accessTestUUID(accessTestPersonB), accessTestUUID(accessTestOrgA)
	if got := walletIdempotencyKey(a, a, "build-1"); got != "build-1" {
		t.Errorf("personal key = %q, want it unchanged", got)
	}
	if got := walletIdempotencyKey(org, a, ""); got != "" {
		t.Errorf("no key = %q, want none", got)
	}
	first, second := walletIdempotencyKey(org, a, "build-1"), walletIdempotencyKey(org, b, "build-1")
	if first == second || first != walletIdempotencyKey(org, a, "build-1") {
		t.Errorf("org keys %q and %q: want one per member, stable", first, second)
	}
}
