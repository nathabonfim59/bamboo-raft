package api

// The org-key window and the key limits on every route of the registry, with
// proof that a refused request reached nothing: the stub handler of the router
// counts the requests that get through the access step, per request. Helpers and
// fixtures are those of access_test.go.
//
// Routes at the GuestOnly level are left out of every table here, for one
// reason: no bearer mount serves them (TestRunEveryRouteIsMounted skips them for
// the same reason), so neither an org key nor a limited key can reach them; the
// guest pump calls them with the sandbox it stamped, which the access step
// holds to the wallet of that sandbox. TestAccessRegistrySandboxParamRoutes
// states which routes that is.

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// accessTestServeReached is accessTestServe that also returns how many requests
// reached the stub handler during this one request.
func accessTestServeReached(t *testing.T, router *accessTestRouter, pattern, sandboxID, environmentID string, identity auth.Identity) (*httptest.ResponseRecorder, int64) {
	t.Helper()
	before := router.reached.Load()
	recorder := accessTestServe(t, router, pattern, sandboxID, environmentID, identity)
	return recorder, router.reached.Load() - before
}

// accessTestWantRefused asserts a refusal that reached no handler.
func accessTestWantRefused(t *testing.T, recorder *httptest.ResponseRecorder, reached int64, status int, code string) {
	t.Helper()
	accessTestExpect(t, recorder, status, code)
	if reached != 0 {
		t.Fatalf("a refused request (%d %s) reached the handler %d times", status, code, reached)
	}
}

// accessTestWantServed asserts a request that got to the handler once.
func accessTestWantServed(t *testing.T, recorder *httptest.ResponseRecorder, reached int64) {
	t.Helper()
	accessTestExpect(t, recorder, http.StatusNoContent, "")
	if reached != 1 {
		t.Fatalf("a request that was let through reached the handler %d times, want 1", reached)
	}
}

// TestAccessOrgKeyNeverReachesPersonalSandboxes: an org key is refused with a
// plain 404, and reaches no handler, on every sandbox route of the registry for a
// sandbox of its person's own account, alive or deleted. The same key on a
// sandbox of its org reaches the handler of every route, so a counter that never
// counts would fail here.
func TestAccessOrgKeyNeverReachesPersonalSandboxes(t *testing.T) {
	table := AuthzRoutes()
	identity := accessTestIdentity(accessTestPersonA, accessTestOrgA, nil, nil)
	tests := []struct {
		name    string
		fixture accessTestFixture
		served  bool
	}{
		{"personal", accessTestFixture{owner: accessTestPersonA, createdBy: accessTestPersonA, person: accessTestPersonA, org: accessTestOrgA}, false},
		{"personal_deleted", accessTestFixture{owner: accessTestPersonA, createdBy: accessTestPersonA, person: accessTestPersonA, org: accessTestOrgA, deleted: true}, false},
		{"its_org", accessTestFixture{
			owner: accessTestOrgA, createdBy: accessTestPersonA, person: accessTestPersonA, org: accessTestOrgA, role: "member", visibility: "shared",
		}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			router := newAccessTestRouter(t, table, tt.fixture)
			for _, pattern := range accessTestSandboxPatterns(t, table) {
				t.Run(accessTestName(pattern), func(t *testing.T) {
					recorder, reached := accessTestServeReached(t, router, pattern, accessTestSandboxB, accessTestEnvB, identity)
					if tt.served {
						accessTestWantServed(t, recorder, reached)
						return
					}
					accessTestWantRefused(t, recorder, reached, http.StatusNotFound, apierr.CodeNotFound)
				})
			}
		})
	}
}

// TestAccessKeyLimitsReachNothingOnEveryRoute: a key limited to sandbox A, or to
// environment A, is refused with 403 api_key_sandbox_forbidden and the scope that
// refused it on every sandbox route of the registry for sandbox B (pinned to
// environment B), in a personal wallet and in an org's, and reaches no handler.
// The same key on its own sandbox reaches the handler of every route.
func TestAccessKeyLimitsReachNothingOnEveryRoute(t *testing.T) {
	table := AuthzRoutes()
	wallets := []struct {
		name    string
		fixture func(environment string) accessTestFixture
	}{
		{"personal", func(environment string) accessTestFixture {
			return accessTestFixture{owner: accessTestPersonA, createdBy: accessTestPersonA, person: accessTestPersonA, environment: environment}
		}},
		{"org", func(environment string) accessTestFixture {
			return accessTestFixture{
				owner: accessTestOrgA, createdBy: accessTestPersonA, person: accessTestPersonA, org: accessTestOrgA, role: "member",
				visibility: "shared", environment: environment,
			}
		}},
	}
	// The sandbox asked for is always B; environment is the one it is pinned to.
	limits := []struct {
		name        string
		identity    auth.Identity
		environment string
		scope       string // of the refusal; "" is reached
	}{
		{"sandbox_limit_elsewhere", accessTestIdentity(accessTestPersonA, "", []string{accessTestSandboxA}, nil), accessTestEnvA, "sandboxes"},
		{"sandbox_limit_to_it", accessTestIdentity(accessTestPersonA, "", []string{accessTestSandboxB}, nil), accessTestEnvB, ""},
		{"environment_limit_elsewhere", accessTestIdentity(accessTestPersonA, "", nil, []string{accessTestEnvA}), accessTestEnvB, "environments"},
		{"environment_limit_to_it", accessTestIdentity(accessTestPersonA, "", nil, []string{accessTestEnvA}), accessTestEnvA, ""},
	}
	for _, wallet := range wallets {
		for _, limit := range limits {
			t.Run(wallet.name+"/"+limit.name, func(t *testing.T) {
				router := newAccessTestRouter(t, table, wallet.fixture(limit.environment))
				for _, pattern := range accessTestSandboxPatterns(t, table) {
					t.Run(accessTestName(pattern), func(t *testing.T) {
						recorder, reached := accessTestServeReached(t, router, pattern, accessTestSandboxB, accessTestEnvB, limit.identity)
						if limit.scope == "" {
							accessTestWantServed(t, recorder, reached)
							return
						}
						accessTestWantRefused(t, recorder, reached, http.StatusForbidden, apierr.CodeAPIKeySandboxForbidden)
						if got := accessTestScope(t, recorder); got != limit.scope {
							t.Fatalf("details.scope = %q, want %q", got, limit.scope)
						}
					})
				}
			})
		}
	}
}

// TestAccessKeyEnvironmentLimitEveryEnvironmentRouteInAnOrg: the environment
// routes of an org's wallet, named by ?org= or by an org key, hold a key limited
// to environment A to it: B and the creation of a new environment are 403
// api_key_sandbox_forbidden without reaching the handler, A reaches it, and the
// list reaches its handler, which keeps the key's environments. The routes of the
// person's own default environment (/secrets and the repositories) are left out:
// they name no org, an org key is refused on them (TestEnvironmentAccessRoutes)
// and a personal key's limits on them are checked by
// TestSandboxAccessLimitedKeyEveryEnvironmentRoute.
func TestAccessKeyEnvironmentLimitEveryEnvironmentRouteInAnOrg(t *testing.T) {
	table := AuthzRoutes()
	var patterns []string
	for pattern, rule := range table {
		if (rule.Action == authz.EnvironmentRead || rule.Action == authz.EnvironmentWrite) && !slices.Contains(envAccessPersonal, pattern) {
			patterns = append(patterns, pattern)
		}
	}
	slices.Sort(patterns)
	if len(patterns) == 0 {
		t.Fatal("the registry has no environment routes of an org")
	}
	fixture := accessTestFixture{
		person: accessTestPersonA, org: accessTestOrgA, role: "admin", wallets: true,
		envs: []db.Environment{{ID: accessTestUUID(accessTestEnvA), Name: "alpha"}, {ID: accessTestUUID(accessTestEnvB), Name: "beta"}},
	}
	callers := []struct {
		name     string
		identity auth.Identity
		query    string
	}{
		{"org_key", accessTestIdentity(accessTestPersonA, accessTestOrgA, nil, []string{accessTestEnvA}), ""},
		{"personal_key_naming_the_org", accessTestIdentity(accessTestPersonA, "", nil, []string{accessTestEnvA}), "org=access-test"},
	}
	for _, caller := range callers {
		for _, pattern := range patterns {
			t.Run(caller.name+"/"+accessTestName(pattern), func(t *testing.T) {
				router := newAccessTestRouter(t, table, fixture)
				serve := func(environment string) (*httptest.ResponseRecorder, int64) {
					request := accessTestRequest(t, pattern, "", environment)
					request.URL.RawQuery = caller.query
					request = request.WithContext(auth.WithIdentity(request.Context(), caller.identity))
					before := router.reached.Load()
					recorder := httptest.NewRecorder()
					router.handler.ServeHTTP(recorder, request)
					return recorder, router.reached.Load() - before
				}
				switch pattern {
				case "GET " + PathEnvironments:
					recorder, reached := serve(accessTestEnvB)
					accessTestWantServed(t, recorder, reached)
				case "POST " + PathEnvironments:
					recorder, reached := serve(accessTestEnvB)
					accessTestWantRefused(t, recorder, reached, http.StatusForbidden, apierr.CodeAPIKeySandboxForbidden)
				default:
					recorder, reached := serve(accessTestEnvA)
					accessTestWantServed(t, recorder, reached)
					recorder, reached = serve(accessTestEnvB)
					accessTestWantRefused(t, recorder, reached, http.StatusForbidden, apierr.CodeAPIKeySandboxForbidden)
					if got := accessTestScope(t, recorder); got != "environments" {
						t.Fatalf("details.scope = %q, want %q", got, "environments")
					}
				}
			})
		}
	}
}

// accessTestAccountLevelSandboxRoutes are the routes that name a sandbox at the
// account level on purpose, each with its reason. A route is added only with a
// test that proves the refusals the access step would have made.
var accessTestAccountLevelSandboxRoutes = map[string]string{
	"POST " + PathExtOrgReassign: "an org admin route: MemberHandlers.writer refuses org keys and every limited key " +
		"(TestOrgMemberReassignRefusesKeys); the store checks the sandbox is in the org",
}

// TestAccessRegistrySandboxParamRoutes: a route whose path names a sandbox or a
// snapshot is never below the access step. Its level is one of the sandbox
// levels, with the id source its path has, or GuestOnly; an account-level or
// public route that names one would skip the org binding and the key limits of
// every table above. The GuestOnly routes are the guest's own calls (git
// credentials, agent hello and agent events): no bearer mount serves them, so no
// key, org or limited, reaches them.
func TestAccessRegistrySandboxParamRoutes(t *testing.T) {
	guestOnly := []string{"POST " + PathSandboxGitCredential, "POST " + PathSandboxAgentHello, "POST " + PathSandboxAgentEvents}
	seen := 0
	for pattern, rule := range AuthzRoutes() {
		_, path, _ := strings.Cut(pattern, " ")
		bySandbox, bySnapshot := strings.Contains(path, "{"+ParamSandboxID+"}"), strings.Contains(path, "{"+ParamSnapshotID+"}")
		if !bySandbox && !bySnapshot {
			continue
		}
		seen++
		switch rule.Level {
		case authz.SandboxView, authz.SandboxUse, authz.SandboxOwner:
			resolved := bySandbox && rule.SandboxID == authz.SandboxIDPath || bySnapshot && rule.SandboxID == authz.SandboxIDSnapshot
			if !resolved {
				t.Errorf("%s resolves its sandbox from %q, which its path does not carry", pattern, rule.SandboxID)
			}
		case authz.GuestOnly:
			if !slices.Contains(guestOnly, pattern) {
				t.Errorf("%s is guest-only but is not one of the guest's calls %q", pattern, guestOnly)
			}
		default:
			if reason, ok := accessTestAccountLevelSandboxRoutes[pattern]; ok && rule.Level == authz.Account {
				t.Logf("%s names a sandbox at the account level: %s", pattern, reason)
				continue
			}
			t.Errorf("%s names a sandbox or a snapshot at level %q: it skips the access step", pattern, rule.Level)
		}
	}
	if seen == 0 {
		t.Fatal("no route of the registry names a sandbox")
	}
	for pattern := range accessTestAccountLevelSandboxRoutes {
		if rule, ok := AuthzRoutes()[pattern]; !ok || rule.Level != authz.Account {
			t.Errorf("%s is listed as an account-level sandbox route but the registry has it as %+v (%v)", pattern, rule, ok)
		}
	}
}
