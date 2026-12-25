package api

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// The access tests use fixed identities and ids only; none is a credential.
const (
	accessTestPersonA  = "0199a000-0000-7000-8000-0000000000a1"
	accessTestPersonB  = "0199a000-0000-7000-8000-0000000000a2"
	accessTestOrgA     = "0199a000-0000-7000-8000-0000000000b1"
	accessTestOrgB     = "0199a000-0000-7000-8000-0000000000b2"
	accessTestSandboxA = "bx_23456789"
	accessTestSandboxB = "bx_abcdefgh"
	accessTestSnapshot = "0199a000-0000-7000-8000-0000000000d1"
	accessTestEnvA     = "0199a000-0000-7000-8000-0000000000e1"
	accessTestEnvB     = "0199a000-0000-7000-8000-0000000000e2"
)

// accessTestFixture is the row and membership the production access loader
// returns. On the base revision the router ignored it and only enforced key
// actions: that was the red control for every table below.
type accessTestFixture struct {
	owner           string
	createdBy       string
	person          string
	org             string
	role            string
	visibility      string
	madePrivate     bool
	holdsLogins     bool
	snapshotsOff    bool
	creatorZDR      bool // the creator has zero data retention on
	defaultEnv      string
	verifyEffective string
	// creatorGone makes a creator other than person no longer a member.
	creatorGone bool

	// environment is the environment the sandbox is pinned to; "" is none.
	environment string
	deleted     bool
	// envs are the wallet's environments; own are, in an org's wallet, those of
	// the person themselves.
	envs, own []db.Environment
	// saved is the saved snapshot every name finds, operation the deletion
	// every id finds; nil is a missing one.
	saved     *db.SavedSnapshot
	operation *db.DeletionOperation
	// snapshotFail is the store's failure to resolve a snapshot id.
	snapshotFail error
	logger       *slog.Logger
	// wallets gives the step a wallet resolver over the fixture.
	wallets bool
}

// accessTestRouter is the registry-driven request stack with the real guarded
// mux and a fake access store backed by fixture. The requests and assertions
// are unchanged from the red, action-only control.
type accessTestRouter struct {
	mux     *http.ServeMux
	handler http.Handler
	// reached counts the requests that got through the access step to the stub
	// handler; accessTestServeReached reads it around one request.
	reached atomic.Int64
}

// accessTestStore adapts one fixture to the production access loader.
type accessTestStore struct{ fixture accessTestFixture }

func (s *accessTestStore) SandboxForAccess(_ context.Context, id string) (db.Sandbox, error) {
	if s.fixture.owner == "" {
		return db.Sandbox{}, db.ErrNotFound
	}
	row := db.Sandbox{
		ID: id, OwnerID: accessTestUUID(s.fixture.owner), CreatedBy: accessTestUUID(s.fixture.createdBy),
		Visibility: db.SandboxVisibility(s.fixture.visibility), MadePrivate: s.fixture.madePrivate,
		HoldsCreatorLogins: s.fixture.holdsLogins, SnapshotsEnabled: !s.fixture.snapshotsOff,
	}
	if s.fixture.environment != "" {
		// The fake's version of an environment has the environment's id.
		row.EnvironmentVersionID = new(accessTestUUID(s.fixture.environment))
	}
	if s.fixture.deleted {
		row.DeletedAt = new(time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC))
	}
	return row, nil
}

func (s *accessTestStore) EnvironmentOfVersion(_ context.Context, version uuid.UUID) (uuid.UUID, error) {
	return version, nil
}

// environments are the environments of owner.
func (s *accessTestStore) environments(owner uuid.UUID) []db.Environment {
	if s.fixture.org != "" && owner.String() != s.fixture.org {
		return s.fixture.own
	}
	return s.fixture.envs
}

func (s *accessTestStore) Environment(_ context.Context, owner, id uuid.UUID) (db.Environment, error) {
	for _, e := range s.environments(owner) {
		if e.ID == id {
			return e, nil
		}
	}
	return db.Environment{}, db.ErrNotFound
}

// EnvironmentAny also finds what a sandbox is pinned to when the fixture lists
// no environments: one open to every member, as a deleted one keeps its list.
func (s *accessTestStore) EnvironmentAny(ctx context.Context, owner, id uuid.UUID) (db.Environment, error) {
	if e, err := s.Environment(ctx, owner, id); err == nil {
		return e, nil
	}
	if slices.ContainsFunc(s.fixture.own, func(e db.Environment) bool { return e.ID == id }) {
		return db.Environment{}, db.ErrNotFound // the person's, not owner's
	}
	return db.Environment{ID: id, OwnerID: owner}, nil
}

func (s *accessTestStore) EnvironmentByName(_ context.Context, owner uuid.UUID, name string) (db.Environment, error) {
	for _, e := range s.environments(owner) {
		if e.Name == name {
			return e, nil
		}
	}
	return db.Environment{}, db.ErrNotFound
}

func (s *accessTestStore) ListEnvironments(_ context.Context, owner uuid.UUID) ([]db.Environment, error) {
	return s.environments(owner), nil
}

func (s *accessTestStore) SavedSnapshotByName(context.Context, uuid.UUID, string) (db.SavedSnapshot, error) {
	if s.fixture.saved == nil {
		return db.SavedSnapshot{}, db.ErrNotFound
	}
	return *s.fixture.saved, nil
}

func (s *accessTestStore) DeletionOperation(context.Context, uuid.UUID, string) (db.DeletionOperation, error) {
	if s.fixture.operation == nil {
		return db.DeletionOperation{}, db.ErrNotFound
	}
	return *s.fixture.operation, nil
}

func (s *accessTestStore) SandboxRetention(_ context.Context, owner uuid.UUID, _ string) (db.AccountRetention, error) {
	var out db.AccountRetention
	if s.fixture.creatorZDR && owner.String() == s.fixture.owner {
		out.ZDREnabledAt = new(time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC))
	}
	return out, nil
}

func (s *accessTestStore) SandboxIDForSnapshotAccess(_ context.Context, _ uuid.UUID) (string, error) {
	if s.fixture.snapshotFail != nil {
		return "", s.fixture.snapshotFail
	}
	if s.fixture.owner == "" {
		return "", db.ErrNotFound
	}
	return accessTestSandboxB, nil
}

func (s *accessTestStore) Person(_ context.Context, id uuid.UUID) (db.Person, error) {
	return db.Person{ID: id, Name: "access-test"}, nil
}

func (s *accessTestStore) AccountSuspended(context.Context, uuid.UUID) (bool, error) {
	return false, nil
}

// PersonOrg knows the fixture's person in its role, and the sandbox's creator as
// a member unless creatorGone.
func (s *accessTestStore) PersonOrg(_ context.Context, person, org uuid.UUID) (db.OrgMembership, error) {
	if !s.fixture.creatorGone && person.String() == s.fixture.createdBy && person.String() != s.fixture.person && org.String() == s.fixture.org {
		return db.OrgMembership{Org: db.Org{ID: org, Name: "access-test"}, Role: db.OrgMember}, nil
	}
	if s.fixture.org == "" || person.String() != s.fixture.person || org.String() != s.fixture.org {
		return db.OrgMembership{}, db.ErrNotFound
	}
	return db.OrgMembership{
		Org: db.Org{ID: org, Name: "access-test"}, Role: db.OrgRole(s.fixture.role),
	}, nil
}

func (s *accessTestStore) DefaultEnvironment(ctx context.Context, owner uuid.UUID) (db.Environment, error) {
	if s.fixture.defaultEnv == "" {
		return db.Environment{}, db.ErrNotFound
	}
	id := accessTestUUID(s.fixture.defaultEnv)
	if e, err := s.Environment(ctx, owner, id); err == nil {
		return e, nil
	}
	return db.Environment{ID: id}, nil
}

// PersonOrgsByName knows the fixture's org by the name "access-test".
func (s *accessTestStore) PersonOrgsByName(ctx context.Context, person uuid.UUID, name string) ([]db.OrgMembership, error) {
	membership, err := s.PersonOrg(ctx, person, accessTestUUID(s.fixture.org))
	if err != nil || !strings.EqualFold(name, membership.Name) {
		return nil, nil
	}
	return []db.OrgMembership{membership}, nil
}

// accessTestEnvironmentIDHeader carries the id of the environment the step
// resolved, as the handlers read it, and accessTestEnvironmentHeader its name.
const (
	accessTestEnvironmentIDHeader = "Access-Test-Environment-Id"
	accessTestEnvironmentHeader   = "Access-Test-Environment"
)

func accessTestUUID(raw string) uuid.UUID {
	id, err := uuid.Parse(raw)
	if err != nil {
		return uuid.Nil()
	}
	return id
}

func newAccessTestRouter(t *testing.T, table authz.Table, fixture accessTestFixture) *accessTestRouter {
	t.Helper()
	store := &accessTestStore{fixture: fixture}
	options := SandboxAccessOptions{Store: store, Logger: fixture.logger}
	if fixture.wallets {
		resolver, err := NewWalletResolver(WalletOptions{Store: store})
		if err != nil {
			t.Fatal(err)
		}
		options.Wallets = resolver
	}
	access, err := NewSandboxAccess(options)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	router := &accessTestRouter{mux: mux}
	registration := authz.NewRecorder(mux)
	registration.Wrap(table, access.Wrap)
	for _, pattern := range slices.Sorted(maps.Keys(table)) {
		registration.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			router.reached.Add(1)
			if fixture.verifyEffective != "" {
				owner, apiErr := coreOwner(r)
				if apiErr != nil || owner.String() != fixture.verifyEffective {
					apierr.WriteError(w, r, coreInternal())
					return
				}
			}
			if id := requestEnvironment(r); id != uuid.Nil() {
				w.Header().Set(accessTestEnvironmentIDHeader, id.String())
				for _, e := range slices.Concat(fixture.envs, fixture.own) {
					if e.ID == id {
						w.Header().Set(accessTestEnvironmentHeader, e.Name)
					}
				}
			}
			w.WriteHeader(http.StatusNoContent)
		})
	}
	router.handler = authz.Enforce(mux, table, mux)
	return router
}

// accessTestName is already in t.Run's sanitized form, so a mutation control
// can name the exact subtest without guessing how slashes or spaces unfold.
func accessTestName(pattern string) string {
	var b strings.Builder
	for _, r := range pattern {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return strings.Trim(b.String(), "_")
}

// accessTestSandboxTarget reports whether pattern names one sandbox directly,
// through a generation, or in the body of a saved/named snapshot save. The
// collection list is deliberately Account-level; the registry test below
// refuses any other sandbox-level pattern without a target.
func accessTestSandboxTarget(pattern string) bool {
	if strings.Contains(pattern, "{"+ParamSandboxID+"}") || strings.Contains(pattern, "{"+ParamSnapshotID+"}") {
		return true
	}
	return pattern == "POST "+PathSavedSnapshots || pattern == "POST "+PathNamedSnapshots
}

// accessTestSandboxPatterns are the sandbox-level routes of the registry. Routes
// at the GuestOnly level are not among them, for one reason: no bearer mount
// serves them, so no key, org or limited, can reach them; they are the guest's
// own calls, and TestAccessRegistrySandboxParamRoutes names them.
func accessTestSandboxPatterns(t *testing.T, table authz.Table) []string {
	t.Helper()
	var out []string
	for pattern, rule := range table {
		if rule.Level != authz.SandboxView && rule.Level != authz.SandboxUse && rule.Level != authz.SandboxOwner {
			continue
		}
		if pattern == "GET "+PathSandboxes {
			// The pre-access registry misclassifies the collection. The registry
			// test names that row; it is not a request against one sandbox.
			continue
		}
		if !accessTestSandboxTarget(pattern) {
			t.Errorf("%s has a sandbox level but no sandbox id source", pattern)
			continue
		}
		out = append(out, pattern)
	}
	slices.Sort(out)
	if len(out) == 0 {
		t.Fatal("the registry has no targeted sandbox routes")
	}
	return out
}

// accessTestRequest expands a registered pattern into a concrete request. A
// snapshot id resolves to sandboxID in the fake loader; saved/named snapshot
// saves carry the same id in their body.
func accessTestRequest(t *testing.T, pattern, sandboxID, environmentID string) *http.Request {
	t.Helper()
	method, path, ok := strings.Cut(pattern, " ")
	if !ok {
		t.Fatalf("malformed route pattern %q", pattern)
	}
	replacer := strings.NewReplacer(
		"{"+ParamSandboxID+"}", sandboxID,
		"{"+ParamSnapshotID+"}", accessTestSnapshot,
		"{"+ParamEnvironmentID+"}", environmentID,
		"{"+ParamSnapshotName+"}", "web",
		"{"+ParamOperationID+"}", "bdop_0123456789abcdef0123456789abcdef",
		"{stopId}", "sample",
		"{shareId}", "sample",
		"{promptId}", "sample",
		"{port}", "443",
		"{key}", "KEY",
		"{repositoryId}", "sample",
	)
	path = replacer.Replace(path)
	var body *bytes.Reader
	if pattern == "POST "+PathSavedSnapshots || pattern == "POST "+PathNamedSnapshots {
		raw, err := json.Marshal(map[string]string{"sandboxId": sandboxID, "name": "web"})
		if err != nil {
			t.Fatalf("encode saved snapshot request: %v", err)
		}
		body = bytes.NewReader(raw)
	} else {
		body = bytes.NewReader(nil)
	}
	request := httptest.NewRequestWithContext(t.Context(), method, path, body)
	if body.Len() > 0 {
		request.Header.Set("Content-Type", "application/json")
	}
	return request
}

func accessTestServe(t *testing.T, router *accessTestRouter, pattern, sandboxID, environmentID string, identity auth.Identity) *httptest.ResponseRecorder {
	t.Helper()
	request := accessTestRequest(t, pattern, sandboxID, environmentID)
	request = request.WithContext(auth.WithIdentity(request.Context(), identity))
	recorder := httptest.NewRecorder()
	router.handler.ServeHTTP(recorder, request)
	return recorder
}

func accessTestCode(t *testing.T, recorder *httptest.ResponseRecorder) string {
	t.Helper()
	if recorder.Code < http.StatusBadRequest {
		return ""
	}
	var envelope struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("status %d body is not an error envelope: %q (%v)", recorder.Code, recorder.Body.String(), err)
	}
	return envelope.Code
}

func accessTestIdentity(person, org string, sandboxIDs, environmentIDs []string) auth.Identity {
	return auth.Identity{
		Owner: person, KeyID: "access-test-key", Actions: []string{string(authz.All)},
		OrgID: org, SandboxIDs: sandboxIDs, EnvironmentIDs: environmentIDs,
	}
}

func accessTestExpect(t *testing.T, recorder *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	if recorder.Code != status || accessTestCode(t, recorder) != code {
		t.Fatalf("status %d code %q, want %d %q; body %s", recorder.Code, accessTestCode(t, recorder), status, code, recorder.Body.String())
	}
}

// TestAccessRegistrySandboxRoutesResolve proves that registration is enough:
// every sandbox-level route has an id source and the collection is Account.
func TestAccessRegistrySandboxRoutesResolve(t *testing.T) {
	table := AuthzRoutes()
	if rule := table["GET "+PathSandboxes]; rule.Level != authz.Account {
		t.Errorf("GET /sandboxes has level %q, want account (it filters rows, not one path sandbox)", rule.Level)
	}
	for pattern, rule := range table {
		if (rule.Level == authz.SandboxView || rule.Level == authz.SandboxUse || rule.Level == authz.SandboxOwner) &&
			pattern != "GET "+PathSandboxes && !accessTestSandboxTarget(pattern) {
			t.Errorf("%s has no sandbox id source", pattern)
		}
	}
}

// Table A: an org key on its person's personal sandbox is concealed on every
// targeted sandbox route. The org-key check must precede personal ownership.
func TestSandboxAccessOrgKeyPersonalEveryRoute(t *testing.T) {
	table := AuthzRoutes()
	router := newAccessTestRouter(t, table, accessTestFixture{
		owner: accessTestPersonA, createdBy: accessTestPersonA, person: accessTestPersonA, org: accessTestOrgA,
	})
	identity := accessTestIdentity(accessTestPersonA, accessTestOrgA, nil, nil)
	for _, pattern := range accessTestSandboxPatterns(t, table) {
		t.Run(accessTestName(pattern), func(t *testing.T) {
			recorder := accessTestServe(t, router, pattern, accessTestSandboxB, accessTestEnvB, identity)
			accessTestExpect(t, recorder, http.StatusNotFound, apierr.CodeNotFound)
		})
	}
}

// Table B (sandboxes): a key limited to A gets the explicit scope refusal on B,
// never access merely because its person owns B.
func TestSandboxAccessLimitedKeyEveryRoute(t *testing.T) {
	table := AuthzRoutes()
	router := newAccessTestRouter(t, table, accessTestFixture{
		owner: accessTestPersonA, createdBy: accessTestPersonA, person: accessTestPersonA,
	})
	identity := accessTestIdentity(accessTestPersonA, "", []string{accessTestSandboxA}, nil)
	for _, pattern := range accessTestSandboxPatterns(t, table) {
		t.Run(accessTestName(pattern), func(t *testing.T) {
			recorder := accessTestServe(t, router, pattern, accessTestSandboxB, accessTestEnvB, identity)
			accessTestExpect(t, recorder, http.StatusForbidden, apierr.CodeAPIKeySandboxForbidden)
		})
	}
}

// Table B (environments): targeted routes deny B and allow A. A collection is
// filtered by its handler; creating a new environment is outside a limited
// key's set; /secrets, the repository listing and select-repo name no
// environment and act on the default one, so that is the one judged.
func TestSandboxAccessLimitedKeyEveryEnvironmentRoute(t *testing.T) {
	table := AuthzRoutes()
	identity := accessTestIdentity(accessTestPersonA, "", nil, []string{accessTestEnvA})
	var patterns []string
	for pattern, rule := range table {
		if rule.Action == authz.EnvironmentRead || rule.Action == authz.EnvironmentWrite {
			patterns = append(patterns, pattern)
		}
	}
	slices.Sort(patterns)
	if len(patterns) == 0 {
		t.Fatal("the registry has no environment routes")
	}
	for _, pattern := range patterns {
		t.Run(accessTestName(pattern), func(t *testing.T) {
			switch pattern {
			case "GET " + PathEnvironments:
				// The list filters its rows, which TestAccessKeyEnvironments
				// covers; the step must let the request reach it.
				for _, id := range []string{accessTestEnvA, accessTestEnvB} {
					recorder := accessTestServe(t, accessTestEnvironmentRouter(t, table, accessTestEnvB), pattern, accessTestSandboxB, id, identity)
					accessTestExpect(t, recorder, http.StatusNoContent, "")
				}
			case "POST " + PathEnvironments:
				recorder := accessTestServe(t, accessTestEnvironmentRouter(t, table, accessTestEnvB), pattern, accessTestSandboxB, accessTestEnvB, identity)
				accessTestExpect(t, recorder, http.StatusForbidden, apierr.CodeAPIKeySandboxForbidden)
			default:
				t.Run("allowed", func(t *testing.T) {
					recorder := accessTestServe(t, accessTestEnvironmentRouter(t, table, accessTestEnvA), pattern, accessTestSandboxB, accessTestEnvA, identity)
					accessTestExpect(t, recorder, http.StatusNoContent, "")
				})
				t.Run("outside_scope", func(t *testing.T) {
					recorder := accessTestServe(t, accessTestEnvironmentRouter(t, table, accessTestEnvB), pattern, accessTestSandboxB, accessTestEnvB, identity)
					accessTestExpect(t, recorder, http.StatusForbidden, apierr.CodeAPIKeySandboxForbidden)
				})
			}
		})
	}
}

// accessTestEnvironmentRouter names the default environment that /secrets resolves.
func accessTestEnvironmentRouter(t *testing.T, table authz.Table, defaultEnv string) *accessTestRouter {
	t.Helper()
	return newAccessTestRouter(t, table, accessTestFixture{defaultEnv: defaultEnv})
}

// TestSandboxAccessUseEffectiveOwnerEveryRoute is the handler-contract control:
// whenever a shared org member reaches a view/use handler, coreOwner returns
// the org wallet, not the person. Owner-only and creator-only rows still deny.
func TestSandboxAccessUseEffectiveOwnerEveryRoute(t *testing.T) {
	table := AuthzRoutes()
	router := newAccessTestRouter(t, table, accessTestFixture{
		owner: accessTestOrgA, createdBy: accessTestPersonB, person: accessTestPersonA,
		org: accessTestOrgA, role: "member", visibility: "shared", verifyEffective: accessTestOrgA,
	})
	identity := accessTestIdentity(accessTestPersonA, "", nil, nil)
	for _, pattern := range accessTestSandboxPatterns(t, table) {
		t.Run(accessTestName(pattern), func(t *testing.T) {
			rule := table[pattern]
			recorder := accessTestServe(t, router, pattern, accessTestSandboxB, accessTestEnvB, identity)
			switch {
			case rule.Level == authz.SandboxOwner:
				accessTestExpect(t, recorder, http.StatusForbidden, "owner_only")
			case rule.Action == authz.SnapshotRead || accessTestCreatorOnlyHistory(pattern):
				accessTestExpect(t, recorder, http.StatusNotFound, apierr.CodeNotFound)
			default:
				accessTestExpect(t, recorder, http.StatusNoContent, "")
			}
		})
	}
}

func accessTestCreatorOnlyHistory(pattern string) bool {
	_, path, _ := strings.Cut(pattern, " ")
	return path == PathSandboxEvents || path == PathSandboxEventsStream || path == PathSandboxConversations ||
		path == PathSandboxSetup
}

// TestSandboxAccessRoutePrincipalMatrix crosses every targeted route with the
// principal classes of the design. Static owner/view/use decisions are here;
// the private and dynamic stop cases follow below.
func TestSandboxAccessRoutePrincipalMatrix(t *testing.T) {
	table := AuthzRoutes()
	tests := []struct {
		name     string
		fixture  accessTestFixture
		identity auth.Identity
		access   string
	}{
		{
			name: "personal_owner", access: "owner",
			fixture:  accessTestFixture{owner: accessTestPersonA, createdBy: accessTestPersonA, person: accessTestPersonA},
			identity: accessTestIdentity(accessTestPersonA, "", nil, nil),
		},
		{
			name: "org_creator_member", access: "owner",
			fixture:  accessTestFixture{owner: accessTestOrgA, createdBy: accessTestPersonA, person: accessTestPersonA, org: accessTestOrgA, role: "member", visibility: "shared"},
			identity: accessTestIdentity(accessTestPersonA, "", nil, nil),
		},
		{
			name: "org_owner_shared", access: "use",
			fixture:  accessTestFixture{owner: accessTestOrgA, createdBy: accessTestPersonB, person: accessTestPersonA, org: accessTestOrgA, role: "owner", visibility: "shared"},
			identity: accessTestIdentity(accessTestPersonA, "", nil, nil),
		},
		{
			name: "org_admin_shared", access: "use",
			fixture:  accessTestFixture{owner: accessTestOrgA, createdBy: accessTestPersonB, person: accessTestPersonA, org: accessTestOrgA, role: "admin", visibility: "shared"},
			identity: accessTestIdentity(accessTestPersonA, "", nil, nil),
		},
		{
			name: "org_member_shared", access: "use",
			fixture:  accessTestFixture{owner: accessTestOrgA, createdBy: accessTestPersonB, person: accessTestPersonA, org: accessTestOrgA, role: "member", visibility: "shared"},
			identity: accessTestIdentity(accessTestPersonA, "", nil, nil),
		},
		{
			name: "non_member", access: "none",
			fixture:  accessTestFixture{owner: accessTestOrgA, createdBy: accessTestPersonB, person: accessTestPersonA},
			identity: accessTestIdentity(accessTestPersonA, "", nil, nil),
		},
		{
			name: "full_key", access: "owner",
			fixture:  accessTestFixture{owner: accessTestPersonA, createdBy: accessTestPersonA, person: accessTestPersonA},
			identity: accessTestIdentity(accessTestPersonA, "", nil, nil),
		},
		{
			name: "limited_key_allowed", access: "owner",
			fixture:  accessTestFixture{owner: accessTestPersonA, createdBy: accessTestPersonA, person: accessTestPersonA},
			identity: accessTestIdentity(accessTestPersonA, "", []string{accessTestSandboxB}, nil),
		},
		{
			name: "org_key_creator", access: "owner",
			fixture:  accessTestFixture{owner: accessTestOrgA, createdBy: accessTestPersonA, person: accessTestPersonA, org: accessTestOrgA, role: "member", visibility: "shared"},
			identity: accessTestIdentity(accessTestPersonA, accessTestOrgA, nil, nil),
		},
		{
			name: "other_org_key", access: "none",
			fixture:  accessTestFixture{owner: accessTestOrgA, createdBy: accessTestPersonA, person: accessTestPersonA, org: accessTestOrgA, role: "member", visibility: "shared"},
			identity: accessTestIdentity(accessTestPersonA, accessTestOrgB, nil, nil),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			router := newAccessTestRouter(t, table, tt.fixture)
			for _, pattern := range accessTestSandboxPatterns(t, table) {
				t.Run(accessTestName(pattern), func(t *testing.T) {
					recorder := accessTestServe(t, router, pattern, accessTestSandboxB, accessTestEnvB, tt.identity)
					switch tt.access {
					case "owner":
						accessTestExpect(t, recorder, http.StatusNoContent, "")
					case "none":
						accessTestExpect(t, recorder, http.StatusNotFound, apierr.CodeNotFound)
					case "use":
						rule := table[pattern]
						switch {
						case rule.Level == authz.SandboxOwner:
							accessTestExpect(t, recorder, http.StatusForbidden, "owner_only")
						case rule.Action == authz.SnapshotRead || accessTestCreatorOnlyHistory(pattern):
							accessTestExpect(t, recorder, http.StatusNotFound, apierr.CodeNotFound)
						default:
							accessTestExpect(t, recorder, http.StatusNoContent, "")
						}
					default:
						t.Fatalf("unknown access class %q", tt.access)
					}
				})
			}
		})
	}
}

// TestSandboxAccessPrivateLevels covers every org role left with view, both
// for a private sandbox and for a shared one that still holds creator logins.
// Org owner and admin do not bypass the ordinary use/owner levels.
func TestSandboxAccessPrivateLevels(t *testing.T) {
	table := AuthzRoutes()
	for _, visibility := range []string{"private", "shared"} {
		for _, role := range []string{"member", "admin", "owner"} {
			t.Run(visibility+"/"+role, func(t *testing.T) {
				router := newAccessTestRouter(t, table, accessTestFixture{
					owner: accessTestOrgA, createdBy: accessTestPersonB, person: accessTestPersonA,
					org: accessTestOrgA, role: role, visibility: visibility, holdsLogins: true,
				})
				identity := accessTestIdentity(accessTestPersonA, "", nil, nil)
				tests := []struct {
					pattern string
					status  int
					code    string
				}{
					{"GET " + PathSandbox, http.StatusNoContent, ""},
					{"POST " + PathSandboxResume, http.StatusForbidden, "sandbox_private"},
					{"DELETE " + PathSandbox, http.StatusForbidden, "owner_only"},
				}
				for _, tt := range tests {
					t.Run(accessTestName(tt.pattern), func(t *testing.T) {
						recorder := accessTestServe(t, router, tt.pattern, accessTestSandboxB, accessTestEnvB, identity)
						accessTestExpect(t, recorder, tt.status, tt.code)
					})
				}
			})
		}
	}
}

func accessTestServeBody(t *testing.T, router *accessTestRouter, pattern, sandboxID, environmentID string, identity auth.Identity, body string) *httptest.ResponseRecorder {
	t.Helper()
	base := accessTestRequest(t, pattern, sandboxID, environmentID)
	request := httptest.NewRequestWithContext(t.Context(), base.Method, base.URL.String(), strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request = request.WithContext(auth.WithIdentity(request.Context(), identity))
	recorder := httptest.NewRecorder()
	router.handler.ServeHTTP(recorder, request)
	return recorder
}

// TestSandboxAccessStopRules covers the dynamic escalations: madePrivate blocks
// an ordinary member's stop but not an org owner/admin's, and a stop that loses
// data (force, or any stop with snapshots off) is owner-only with the design's
// org-owner exception (not an admin exception).
func TestSandboxAccessStopRules(t *testing.T) {
	table := AuthzRoutes()
	tests := []struct {
		name         string
		role         string
		createdBy    string
		madePrivate  bool
		snapshotsOff bool
		creatorZDR   bool
		body         string
		status       int
		code         string
	}{
		{name: "ordinary_private_member", role: "member", createdBy: accessTestPersonB, body: `{}`, status: http.StatusNoContent},
		{name: "made_private_member", role: "member", createdBy: accessTestPersonB, madePrivate: true, body: `{}`, status: http.StatusForbidden, code: "sandbox_private"},
		{name: "made_private_admin", role: "admin", createdBy: accessTestPersonB, madePrivate: true, body: `{}`, status: http.StatusNoContent},
		{name: "made_private_org_owner", role: "owner", createdBy: accessTestPersonB, madePrivate: true, body: `{}`, status: http.StatusNoContent},
		{name: "force_creator", role: "member", createdBy: accessTestPersonA, body: `{"force":true}`, status: http.StatusNoContent},
		{name: "force_member", role: "member", createdBy: accessTestPersonB, body: `{"force":true}`, status: http.StatusForbidden, code: "owner_only"},
		{name: "force_admin", role: "admin", createdBy: accessTestPersonB, body: `{"force":true}`, status: http.StatusForbidden, code: "owner_only"},
		{name: "force_org_owner", role: "owner", createdBy: accessTestPersonB, body: `{"force":true}`, status: http.StatusNoContent},
		{name: "snapshots_off_creator", role: "member", createdBy: accessTestPersonA, snapshotsOff: true, body: `{}`, status: http.StatusNoContent},
		{name: "snapshots_off_member", role: "member", createdBy: accessTestPersonB, snapshotsOff: true, body: `{}`, status: http.StatusForbidden, code: "owner_only"},
		{name: "snapshots_off_admin", role: "admin", createdBy: accessTestPersonB, snapshotsOff: true, body: `{}`, status: http.StatusForbidden, code: "owner_only"},
		{name: "snapshots_off_org_owner", role: "owner", createdBy: accessTestPersonB, snapshotsOff: true, body: `{}`, status: http.StatusNoContent},
		{name: "zero_retention_creator", role: "member", createdBy: accessTestPersonA, creatorZDR: true, body: `{}`, status: http.StatusNoContent},
		{name: "zero_retention_member", role: "member", createdBy: accessTestPersonB, creatorZDR: true, body: `{}`, status: http.StatusForbidden, code: "owner_only"},
		{name: "zero_retention_admin", role: "admin", createdBy: accessTestPersonB, creatorZDR: true, body: `{}`, status: http.StatusForbidden, code: "owner_only"},
		{name: "zero_retention_org_owner", role: "owner", createdBy: accessTestPersonB, creatorZDR: true, body: `{}`, status: http.StatusNoContent},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			router := newAccessTestRouter(t, table, accessTestFixture{
				owner: accessTestOrgA, createdBy: tt.createdBy, person: accessTestPersonA,
				org: accessTestOrgA, role: tt.role, visibility: "shared", madePrivate: tt.madePrivate, snapshotsOff: tt.snapshotsOff,
				creatorZDR: tt.creatorZDR,
			})
			identity := accessTestIdentity(accessTestPersonA, "", nil, nil)
			recorder := accessTestServeBody(t, router, "POST "+PathSandboxStop, accessTestSandboxB, accessTestEnvB, identity, tt.body)
			accessTestExpect(t, recorder, tt.status, tt.code)
		})
	}
}

// TestSandboxAccessNoneMatchesMissing compares complete bodies, not only the
// status: none and an id that does not exist are byte-identical on every route.
func TestSandboxAccessNoneMatchesMissing(t *testing.T) {
	table := AuthzRoutes()
	identity := accessTestIdentity(accessTestPersonA, "", nil, nil)
	for _, pattern := range accessTestSandboxPatterns(t, table) {
		t.Run(accessTestName(pattern), func(t *testing.T) {
			foreign := newAccessTestRouter(t, table, accessTestFixture{owner: accessTestOrgA, createdBy: accessTestPersonB, person: accessTestPersonA})
			missing := newAccessTestRouter(t, table, accessTestFixture{person: accessTestPersonA})
			gotForeign := accessTestServe(t, foreign, pattern, accessTestSandboxB, accessTestEnvB, identity)
			gotMissing := accessTestServe(t, missing, pattern, accessTestSandboxB, accessTestEnvB, identity)
			accessTestExpect(t, gotForeign, http.StatusNotFound, apierr.CodeNotFound)
			accessTestExpect(t, gotMissing, http.StatusNotFound, apierr.CodeNotFound)
			foreignBody, missingBody := accessTestWithoutRequestID(t, gotForeign), accessTestWithoutRequestID(t, gotMissing)
			if foreignBody != missingBody {
				t.Fatalf("foreign body %q differs from missing body %q", foreignBody, missingBody)
			}
		})
	}
}

// accessTestWithoutRequestID is the answer's error body, byte for byte, without
// its requestId member: that one is new for every request.
func accessTestWithoutRequestID(t *testing.T, recorder *httptest.ResponseRecorder) string {
	t.Helper()
	id := recorder.Header().Get("X-Request-Id")
	before, after, found := strings.Cut(recorder.Body.String(), `,"requestId":"`+id+`"`)
	if id == "" || !found {
		t.Fatalf("body %q does not carry the request id %q of its header", recorder.Body.String(), id)
	}
	return before + after
}
