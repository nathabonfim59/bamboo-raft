package api

// The access step on an organization's environments: every environment route of
// the registry, per role and access list, and the starts that would use one.

import (
	"context"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// envAccessAnswer is a status and, of a refusal, its code.
type envAccessAnswer struct {
	status int
	code   string
}

var (
	envAccessPasses    = envAccessAnswer{status: http.StatusNoContent}
	envAccessHidden    = envAccessAnswer{http.StatusNotFound, apierr.CodeNotFound}
	envAccessRole      = envAccessAnswer{http.StatusForbidden, apierr.CodeForbidden}
	envAccessForbidden = envAccessAnswer{http.StatusForbidden, apierr.CodeEnvironmentForbidden}
)

// envAccessPersonal are the environment routes that work on the person's own
// default environment: an organization key is refused.
var envAccessPersonal = []string{
	"GET " + PathSecrets, "POST " + PathSecrets, "GET " + PathReposListing, "POST " + PathSelectRepo,
}

// envAccessMember is the person in the organization: their role and whether the
// environment's list names them.
type envAccessMember struct {
	name   string
	role   db.OrgRole
	listed bool
}

var envAccessMembers = []envAccessMember{
	{"unlisted_owner", db.OrgOwner, false},
	{"unlisted_admin", db.OrgAdmin, false},
	{"listed_member", db.OrgMember, true},
	{"unlisted_member", db.OrgMember, false},
}

// envAccessFixture is the organization's environment A, restricted, with the
// person listed or not, as the default.
func envAccessFixture(member envAccessMember) accessTestFixture {
	listed := accessTestPersonB
	if member.listed {
		listed = accessTestPersonA
	}
	return accessTestFixture{
		person: accessTestPersonA, org: accessTestOrgA, role: string(member.role), wallets: true,
		envs: []db.Environment{{
			ID: accessTestUUID(accessTestEnvA), Name: "shared", IsDefault: true,
			Access: db.ResourceAccess{Restricted: true, Members: []uuid.UUID{accessTestUUID(listed)}},
		}},
		defaultEnv: accessTestEnvA,
	}
}

// envAccessWireStore holds one version with a secret in every field that can
// carry one. An organization has no repositories yet, so no request can put a
// setup script in its environment.
type envAccessWireStore struct{ EnvironmentStore }

var envAccessRepository = accessTestUUID("0199a000-0000-7000-8000-0000000000f1")

func (envAccessWireStore) EnvironmentVersionConfig(_ context.Context, _, version uuid.UUID) (db.EnvironmentVersion, environments.Config, error) {
	cfg := environments.NewConfig()
	cfg.EnvContents = "A=planted-value\n"
	cfg.SecretFiles = []environments.SecretFile{{Path: ".netrc", Contents: "planted-file"}}
	cfg.Repositories = []environments.Repository{{RepositoryID: envAccessRepository, SetupScript: "echo planted-script"}}
	return db.EnvironmentVersion{ID: version, Number: 1}, cfg, nil
}

func (envAccessWireStore) EnvironmentVersions(context.Context, uuid.UUID, uuid.UUID, int) ([]db.EnvironmentVersion, error) {
	return nil, nil
}

func (envAccessWireStore) RepositoriesPresent(context.Context, uuid.UUID, []uuid.UUID) (map[uuid.UUID]db.Repository, error) {
	return map[uuid.UUID]db.Repository{envAccessRepository: {ID: envAccessRepository}}, nil
}

// TestEnvironmentAccessHiddenContents: what a member reads keeps every field and
// path and holds no contents.
func TestEnvironmentAccessHiddenContents(t *testing.T) {
	h := &EnvironmentHandlers{store: envAccessWireStore{}}
	for _, hide := range []bool{false, true} {
		t.Run(strconv.FormatBool(hide), func(t *testing.T) {
			got, err := h.environmentWire(t.Context(), uuid.Nil(), db.Environment{}, accessTestUUID(accessTestEnvA), hide)
			if err != nil || len(got.SecretFiles) != 1 || len(got.SelectedRepositories) != 1 || got.SecretFiles[0].Path != ".netrc" {
				t.Fatalf("wire: %d files, %d repositories, %v", len(got.SecretFiles), len(got.SelectedRepositories), err)
			}
			for what, value := range map[string]string{
				"envContents": got.EnvContents,
				"contents":    got.SecretFiles[0].Contents,
				"setupScript": got.SelectedRepositories[0].SetupScript,
			} {
				if (value == "") != hide {
					t.Errorf("%s is empty: %v, want %v", what, value == "", hide)
				}
			}
		})
	}
}

// TestEnvironmentAccessRoutes walks every environment route of the registry: one
// that is not in the table fails the test, so a new route cannot go unjudged.
func TestEnvironmentAccessRoutes(t *testing.T) {
	// What a write answers: owner, admin, listed member, unlisted member.
	write := []envAccessAnswer{envAccessPasses, envAccessPasses, envAccessRole, envAccessHidden}
	want := map[string][]envAccessAnswer{
		"GET " + PathEnvironments:              {envAccessPasses, envAccessPasses, envAccessPasses, envAccessPasses},
		"POST " + PathEnvironments:             {envAccessPasses, envAccessPasses, envAccessRole, envAccessRole},
		"PUT " + PathEnvironment:               write,
		"DELETE " + PathEnvironment:            write,
		"POST " + PathEnvironmentUpgrade:       {envAccessPasses, envAccessPasses, envAccessPasses, envAccessHidden},
		"PUT " + PathEnvironmentVar:            write,
		"DELETE " + PathEnvironmentVar:         write,
		"PUT " + PathEnvironmentSecretFiles:    write,
		"DELETE " + PathEnvironmentSecretFiles: write,
		"POST " + PathEnvironmentRepos:         write,
		"DELETE " + PathEnvironmentRepo:        write,
	}
	table := AuthzRoutes()
	var patterns []string
	for _, pattern := range slices.Sorted(maps.Keys(table)) {
		if action := table[pattern].Action; action == authz.EnvironmentRead || action == authz.EnvironmentWrite {
			patterns = append(patterns, pattern)
		}
	}
	for _, pattern := range EnvironmentRoutePatterns() {
		if !slices.Contains(patterns, pattern) {
			t.Errorf("%s is an environment route without an environment action", pattern)
		}
	}
	key := accessTestIdentity(accessTestPersonA, accessTestOrgA, nil, nil)
	for _, pattern := range patterns {
		if slices.Contains(envAccessPersonal, pattern) {
			t.Run(accessTestName(pattern), func(t *testing.T) {
				router := newAccessTestRouter(t, table, envAccessFixture(envAccessMembers[0]))
				recorder := accessTestServe(t, router, pattern, "", accessTestEnvA, key)
				accessTestExpect(t, recorder, http.StatusForbidden, apierr.CodeAPIKeyOrgForbidden)
			})
			continue
		}
		answers, ok := want[pattern]
		if !ok {
			t.Errorf("%s is an environment route that no access rule is written for", pattern)
			continue
		}
		for i, member := range envAccessMembers {
			t.Run(accessTestName(pattern)+"/"+member.name, func(t *testing.T) {
				fixture := envAccessFixture(member)
				// The handler sees the organization as the owner.
				fixture.verifyEffective = accessTestOrgA
				router := newAccessTestRouter(t, table, fixture)
				recorder := accessTestServe(t, router, pattern, "", accessTestEnvA, key)
				accessTestExpect(t, recorder, answers[i].status, answers[i].code)
			})
		}
	}
}

// TestEnvironmentAccessNamingTheOrg: the environment routes take the organization
// from ?org= or an organization key and from nothing else, and an id that is not
// the organization's is not found.
func TestEnvironmentAccessNamingTheOrg(t *testing.T) {
	admin := envAccessMember{"admin", db.OrgAdmin, false}
	person := accessTestIdentity(accessTestPersonA, "", nil, nil)
	orgKey := accessTestIdentity(accessTestPersonA, accessTestOrgA, nil, nil)
	scoped := accessTestIdentity(accessTestPersonA, accessTestOrgA, nil, []string{accessTestEnvB})
	put := "PUT " + PathEnvironment
	tests := []struct {
		name      string
		identity  auth.Identity
		pattern   string
		env       string
		query     string
		header    string
		member    envAccessMember
		effective string
		want      envAccessAnswer
	}{
		{"org_by_name", person, put, accessTestEnvA, "?org=access-test", "", admin, accessTestOrgA, envAccessPasses},
		{"org_by_id", person, put, accessTestEnvA, "?org=team_" + accessTestOrgA, "", admin, accessTestOrgA, envAccessPasses},
		{"header_ignored", person, put, accessTestEnvA, "", "access-test", admin, accessTestPersonA, envAccessPasses},
		{"team_id_ignored", person, put, accessTestEnvA, "?teamId=access-test", "", admin, accessTestPersonA, envAccessPasses},
		{"not_a_member", person, put, accessTestEnvA, "?org=elsewhere", "", admin, "", envAccessAnswer{http.StatusForbidden, apierr.CodeNotOrgMember}},
		{"org_key_names_personal", orgKey, put, accessTestEnvA, "?org=personal", "", admin, "", envAccessAnswer{http.StatusForbidden, apierr.CodeAPIKeyOrgMismatch}},
		{"not_the_orgs_environment", orgKey, put, accessTestEnvB, "", "", admin, "", envAccessHidden},
		{"malformed_id", orgKey, put, "nope", "", "", admin, "", envAccessHidden},
		{"key_scope_refuses", scoped, put, accessTestEnvA, "", "", admin, "", envAccessAnswer{http.StatusForbidden, apierr.CodeAPIKeySandboxForbidden}},
		{"key_scope_refuses_create", scoped, "POST " + PathEnvironments, accessTestEnvA, "", "", admin, "", envAccessAnswer{http.StatusForbidden, apierr.CodeAPIKeySandboxForbidden}},
		// The person's own role decides before the key's limits.
		{"role_before_key_scope", scoped, put, accessTestEnvA, "", "", envAccessMembers[3], "", envAccessHidden},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fixture := envAccessFixture(tt.member)
			fixture.verifyEffective = tt.effective
			router := newAccessTestRouter(t, AuthzRoutes(), fixture)
			request := accessTestRequest(t, tt.pattern, "", tt.env)
			if tt.query != "" {
				request.URL.RawQuery = tt.query[1:]
			}
			if tt.header != "" {
				request.Header.Set(OrgHeader, tt.header)
			}
			request = request.WithContext(auth.WithIdentity(request.Context(), tt.identity))
			recorder := httptest.NewRecorder()
			router.handler.ServeHTTP(recorder, request)
			accessTestExpect(t, recorder, tt.want.status, tt.want.code)
		})
	}
}

// TestEnvironmentAccessNames: what a name means in an organization's wallet. The
// sandbox's creator gets their own environment of the name before the
// organization's, unless they come with an organization key; a teammate gets the
// organization's only; and the access list and the key's environments judge the
// one that was found, with no second choice.
func TestEnvironmentAccessNames(t *testing.T) {
	const ownShared, ownOnly = "0199a000-0000-7000-8000-0000000000e4", "0199a000-0000-7000-8000-0000000000e5"
	create, resume, fork := "POST "+PathSandboxes, "POST "+PathSandboxResume, "POST "+PathSandboxFork
	keyScope := envAccessAnswer{http.StatusForbidden, apierr.CodeAPIKeySandboxForbidden}
	tests := []struct {
		name      string
		pattern   string
		createdBy string // of the sandbox; a create has none
		orgKey    bool
		scope     []string
		asked     string
		want      envAccessAnswer
		picked    string // the id; "" leaves the name to the handler, which refuses it
	}{
		{"create_own_first", create, "", false, nil, "both", envAccessPasses, ownShared},
		{"create_own", create, "", false, nil, "own", envAccessPasses, ownOnly},
		{"create_orgs", create, "", false, nil, "shared", envAccessForbidden, ""},
		{"create_unknown", create, "", false, nil, "nope", envAccessPasses, ""},
		{"create_org_key", create, "", true, nil, "both", envAccessPasses, accessTestEnvB},
		{"create_org_key_own", create, "", true, nil, "own", envAccessPasses, ""},
		{"create_scope_of_own", create, "", false, []string{ownOnly}, "own", envAccessPasses, ownOnly},
		{"create_scope_has_no_second_choice", create, "", false, []string{accessTestEnvB}, "both", keyScope, ""},
		{"resume_creator", resume, accessTestPersonA, false, nil, "both", envAccessPasses, ownShared},
		{"resume_creator_org_key", resume, accessTestPersonA, true, nil, "both", envAccessPasses, accessTestEnvB},
		{"resume_teammate", resume, accessTestPersonB, false, nil, "both", envAccessPasses, accessTestEnvB},
		{"resume_teammate_own", resume, accessTestPersonB, false, nil, "own", envAccessPasses, ""},
		{"fork_creator", fork, accessTestPersonA, false, nil, "both", envAccessPasses, ownShared},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fixture := envAccessFixture(envAccessMembers[3]) // "shared" leaves them out
			fixture.envs = append(fixture.envs, db.Environment{ID: accessTestUUID(accessTestEnvB), Name: "both"})
			fixture.own = []db.Environment{{ID: accessTestUUID(ownShared), Name: "both"}, {ID: accessTestUUID(ownOnly), Name: "own"}}
			fixture.owner, fixture.createdBy, fixture.visibility = accessTestOrgA, tt.createdBy, string(db.VisibilityShared)
			router := newAccessTestRouter(t, AuthzRoutes(), fixture)
			org := ""
			if tt.orgKey {
				org = accessTestOrgA
			}
			body := `{"environment":"` + tt.asked + `"}`
			if tt.pattern == create && !tt.orgKey {
				body = `{"org":"access-test","environment":"` + tt.asked + `"}`
			}
			recorder := accessTestServeBody(t, router, tt.pattern, accessTestSandboxB, "",
				accessTestIdentity(accessTestPersonA, org, nil, tt.scope), body)
			accessTestExpect(t, recorder, tt.want.status, tt.want.code)
			if got := recorder.Header().Get(accessTestEnvironmentIDHeader); got != tt.picked {
				t.Errorf("resolved %q, want %q", got, tt.picked)
			}
		})
	}
}

// TestEnvironmentAccessStarts: every route of the registry that starts or
// restarts a sandbox refuses an environment whose list leaves the caller out.
func TestEnvironmentAccessStarts(t *testing.T) {
	table := AuthzRoutes()
	var patterns []string
	for _, pattern := range slices.Sorted(maps.Keys(table)) {
		if action := table[pattern].Action; action == authz.SandboxResume || action == authz.SandboxFork || pattern == "POST "+PathSandboxRecover {
			patterns = append(patterns, pattern)
		}
	}
	patterns = append(patterns, "POST "+PathSandboxes)
	for _, pattern := range patterns {
		for _, member := range envAccessMembers {
			t.Run(accessTestName(pattern)+"/"+member.name, func(t *testing.T) {
				fixture := envAccessFixture(member)
				// The caller's own sandbox, pinned to the environment.
				fixture.owner, fixture.createdBy = accessTestOrgA, accessTestPersonA
				fixture.environment = accessTestEnvA
				router := newAccessTestRouter(t, table, fixture)
				identity := accessTestIdentity(accessTestPersonA, "", nil, nil)
				if pattern == "POST "+PathSandboxes {
					identity = accessTestIdentity(accessTestPersonA, accessTestOrgA, nil, nil)
				}
				want := envAccessPasses
				if member.role == db.OrgMember && !member.listed {
					want = envAccessForbidden
				}
				recorder := accessTestServe(t, router, pattern, accessTestSandboxB, "", identity)
				accessTestExpect(t, recorder, want.status, want.code)
			})
		}
	}

	// A sandbox in its creator's own environment has no access list to pass.
	for _, pattern := range []string{"POST " + PathSandboxResume, "POST " + PathSandboxFork, "POST " + PathSandboxRecover} {
		t.Run(accessTestName(pattern)+"/own_environment", func(t *testing.T) {
			fixture := envAccessFixture(envAccessMembers[3])
			fixture.owner, fixture.createdBy = accessTestOrgA, accessTestPersonA
			fixture.own = []db.Environment{{ID: accessTestUUID(accessTestEnvB), Name: "own"}}
			fixture.environment = accessTestEnvB
			recorder := accessTestServe(t, newAccessTestRouter(t, table, fixture), pattern, accessTestSandboxB, "",
				accessTestIdentity(accessTestPersonA, "", nil, nil))
			accessTestExpect(t, recorder, envAccessPasses.status, envAccessPasses.code)
		})
	}

	// A named environment is judged whatever the sandbox is pinned to, with
	// noEnv too: the start resolves the name.
	identity := accessTestIdentity(accessTestPersonA, accessTestOrgA, nil, nil)
	for name, body := range map[string]string{
		"named":            `{"environment":"shared"}`,
		"named_with_noEnv": `{"environment":"shared","noEnv":true}`,
	} {
		t.Run(name, func(t *testing.T) {
			router := newAccessTestRouter(t, table, envAccessFixture(envAccessMembers[3]))
			recorder := accessTestServeBody(t, router, "POST "+PathSandboxes, "", "", identity, body)
			accessTestExpect(t, recorder, envAccessForbidden.status, envAccessForbidden.code)
		})
	}
	// A key limited to environments never gets one the list leaves its person
	// out of: the other one it reaches is picked, or none.
	for name, open := range map[string]bool{"limited_key_picks_the_open_one": true, "limited_key_has_only_the_closed_one": false} {
		t.Run(name, func(t *testing.T) {
			fixture := envAccessFixture(envAccessMembers[3])
			fixture.envs = append(fixture.envs, db.Environment{ID: accessTestUUID(accessTestEnvB), Name: "open"})
			scope := []string{accessTestEnvA}
			if open {
				scope = append(scope, accessTestEnvB)
			}
			router := newAccessTestRouter(t, table, fixture)
			limited := accessTestIdentity(accessTestPersonA, accessTestOrgA, nil, scope)
			recorder := accessTestServeBody(t, router, "POST "+PathSandboxes, "", "", limited, `{}`)
			if !open {
				accessTestExpect(t, recorder, envAccessForbidden.status, envAccessForbidden.code)
				return
			}
			accessTestExpect(t, recorder, envAccessPasses.status, envAccessPasses.code)
			if got := recorder.Header().Get(accessTestEnvironmentHeader); got != "open" {
				t.Errorf("picked %q, want open", got)
			}
		})
	}
	// Nothing of an environment reaches a noEnv sandbox.
	t.Run("no_environment", func(t *testing.T) {
		router := newAccessTestRouter(t, table, envAccessFixture(envAccessMembers[3]))
		recorder := accessTestServeBody(t, router, "POST "+PathSandboxes, "", "", identity, `{"noEnv":true}`)
		accessTestExpect(t, recorder, envAccessPasses.status, envAccessPasses.code)
	})
}
