package server

// The access step in the real api role: the roles of a server, PostgreSQL and a
// fake node, with requests that carry real API keys. The tables run over every
// sandbox route of the registry, so a route registered past the step, or the
// step mounted outside the bearer stack, fails them. They need
// BBRAFT_TEST_DATABASE_URL (newRunEnv skips without it). Every helper carries
// the accessRun prefix.

import (
	"encoding/json/v2"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

// accessRunSandbox is a ready sandbox with one completed generation.
type accessRunSandbox struct {
	id         string
	generation string
}

// accessRun is a running server with two people in one org.
type accessRun struct {
	*runEnv
	person, mate db.Account
	org          db.Org
	mateKey      string
	orgKey       string // of person, bound to org
}

func accessRunStart(t *testing.T) accessRun {
	t.Helper()
	return accessRunStartWith(t, nil)
}

// accessRunStartWith is accessRunStart on a server whose configuration tweak
// (nil: none) changed.
func accessRunStartWith(t *testing.T, tweak func(*config.Config)) accessRun {
	t.Helper()
	return accessRunStartNode(t, tweak, func(env *runEnv) { env.startNode(0) })
}

// accessRunStartNode is accessRunStartWith with the node that startNode starts.
// An open stream checks its key and access again every 50 milliseconds.
func accessRunStartNode(t *testing.T, tweak func(*config.Config), startNode func(*runEnv)) accessRun {
	t.Helper()
	env := newRunEnv(t)
	// The tables send more requests from one address than a client may.
	env.cfg.Server.IPRateLimit, env.cfg.Server.IPRateLimitTracked = 1_000_000, 1000
	if tweak != nil {
		tweak(env.cfg)
	}
	env.startRoles(config.Roles{config.RoleAPI: true, config.RoleLifecycle: true, config.RoleNodeHub: true}, memstore.New(),
		func(o *Options) { o.APIKeys.RecheckEvery = 50 * time.Millisecond })
	startNode(env)
	env.waitNodeFresh()
	env.waitAPI()
	r := accessRun{runEnv: env}
	var err error
	if r.person, err = env.store.EnsureAccount(t.Context(), env.owner); err != nil {
		t.Fatal(err)
	}
	if r.mate, err = env.store.EnsureAccount(t.Context(), "access-run-mate"); err != nil {
		t.Fatal(err)
	}
	if r.org, err = env.store.CreateOrg(t.Context(), r.person.ID, "access-run-org"); err != nil {
		t.Fatal(err)
	}
	if err := env.store.AddMember(t.Context(), r.org.ID, r.mate.ID, db.OrgMember); err != nil {
		t.Fatal(err)
	}
	r.mateKey = r.newKey(r.mate.ID, db.NewAPIKey{})
	r.orgKey = r.newKey(r.person.ID, db.NewAPIKey{OrgID: &r.org.ID})
	return r
}

// newKey makes a key of person with every action and the limits of p.
func (r accessRun) newKey(person uuid.UUID, p db.NewAPIKey) string {
	r.t.Helper()
	p.Name, p.Prefix, p.Actions = "access-run", "bmb_", []string{string(authz.All)}
	_, secret, err := r.store.CreateAPIKey(r.t.Context(), person, p)
	if err != nil {
		r.t.Fatalf("create api key: %v", err)
	}
	return secret
}

// create makes a sandbox through the API and returns its id.
func (r accessRun) create(key, body string, headers map[string]string) string {
	r.t.Helper()
	response := r.do(http.MethodPost, api.PathSandboxes, key, body, headers)
	var created struct {
		Sandbox struct {
			ID string `json:"id"`
		} `json:"sandbox"`
	}
	if response.status != http.StatusAccepted || json.Unmarshal(response.body, &created) != nil || created.Sandbox.ID == "" {
		r.t.Fatalf("create: status %d, body %s", response.status, response.body)
	}
	return created.Sandbox.ID
}

// ready waits for the sandbox and gives it one completed generation, the way a
// node would report it.
func (r accessRun) ready(key, id string, owner uuid.UUID) accessRunSandbox {
	r.t.Helper()
	r.procidWaitReady(key, id)
	job := db.Job{ID: uuid.NewV7(), LeaseToken: uuid.NewV7()}
	r.exec(`INSERT INTO jobs (id, kind, owner_id, sandbox_id, state, attempts, leased_by, leased_until, lease_token)
		VALUES ($1, 'sandbox.snapshot', $2, $3, 'running', 1, 'test-worker', now() + interval '1 hour', $4)`,
		job.ID, owner, id, job.LeaseToken)
	gen, err := r.store.BeginGeneration(r.t.Context(), db.BeginGenerationParams{
		Owner: owner, SandboxID: id, Timeout: time.Minute, JobID: job.ID, LeaseToken: job.LeaseToken,
	})
	if err != nil {
		r.t.Fatalf("begin generation: %v", err)
	}
	if _, err := r.store.CompleteGeneration(r.t.Context(), gen.ID, db.GenerationResult{
		Image: nodefake.Image, DiskBytes: 1 << 30, Chunks: 1, ChunksUploaded: 1,
		BytesUploaded: 1 << 20, ContentBytes: 1 << 20, Frozen: true, CutAt: time.Now(),
	}, time.Now().Add(time.Hour)); err != nil {
		r.t.Fatalf("complete generation: %v", err)
	}
	return accessRunSandbox{id: id, generation: gen.ID.String()}
}

func (r accessRun) exec(query string, args ...any) {
	r.t.Helper()
	if _, err := r.store.Pool().Exec(r.t.Context(), query, args...); err != nil {
		r.t.Fatal(err)
	}
}

// orgBody is a create for the org's wallet.
func (r accessRun) orgBody() string {
	return `{"type":"small","org":"` + db.OrgWireID(r.org.ID) + `"}`
}

// accessRunRoute is one sandbox route of the registry.
type accessRunRoute struct {
	pattern string
	rule    authz.Rule
}

// accessRunRoutes are the routes of the registry that act on one sandbox. The
// GuestOnly routes are not among them, for one reason: no bearer mount serves
// them (TestRunEveryRouteIsMounted leaves them out too), so no key, org or
// limited, reaches them; they are the guest's own calls.
func accessRunRoutes(t *testing.T) []accessRunRoute {
	t.Helper()
	var out []accessRunRoute
	for pattern, rule := range api.AuthzRoutes() {
		switch rule.Level {
		case authz.SandboxView, authz.SandboxUse, authz.SandboxOwner:
			out = append(out, accessRunRoute{pattern: pattern, rule: rule})
		}
	}
	if len(out) == 0 {
		t.Fatal("the registry has no sandbox routes")
	}
	slices.SortFunc(out, func(a, b accessRunRoute) int { return strings.Compare(a.pattern, b.pattern) })
	return out
}

// creatorOnly reports a route that shows what only a sandbox's creator reads:
// its snapshots, events, conversations and setup.
func (a accessRunRoute) creatorOnly() bool {
	_, path, _ := strings.Cut(a.pattern, " ")
	return a.rule.Action == authz.SnapshotRead || strings.HasPrefix(path, api.PathSandboxEvents) ||
		path == api.PathSandboxConversations || path == api.PathSandboxSetup
}

// send makes the route's request about sandbox with key.
func (a accessRunRoute) send(r accessRun, key string, sandbox accessRunSandbox) runResponse {
	r.t.Helper()
	method, path, _ := strings.Cut(a.pattern, " ")
	path = strings.NewReplacer(
		"{"+api.ParamSandboxID+"}", sandbox.id, "{"+api.ParamSnapshotID+"}", sandbox.generation,
	).Replace(path)
	path = samplePathParam.ReplaceAllString(path, "sample")
	body := ""
	if a.rule.SandboxID == authz.SandboxIDBody {
		body = `{"sandboxId":"` + sandbox.id + `","name":"access-run"}`
	}
	return r.do(method, path, key, body, nil)
}

// accessRunCode is the error code of a response, "" for a success.
func accessRunCode(t *testing.T, response runResponse) string {
	t.Helper()
	if response.status < http.StatusBadRequest {
		return ""
	}
	var envelope struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(response.body, &envelope); err != nil {
		t.Fatalf("status %d body is not an error envelope: %s", response.status, response.body)
	}
	return envelope.Code
}

// accessRunBody is a response body without its request id.
func accessRunBody(t *testing.T, response runResponse) map[string]any {
	t.Helper()
	var body map[string]any
	if err := json.Unmarshal(response.body, &body); err != nil {
		t.Fatalf("body is not JSON: %s", response.body)
	}
	delete(body, "requestId")
	return body
}

// accessRunExpect asserts a refusal and checks a 403 against the API document
// that describes the route.
func accessRunExpect(t *testing.T, a accessRunRoute, response runResponse, status int, code string) {
	t.Helper()
	if got := accessRunCode(t, response); response.status != status || got != code {
		t.Fatalf("%s: status %d code %q, want %d %q (body %s)", a.pattern, response.status, got, status, code, response.body)
	}
	if status != http.StatusForbidden {
		return
	}
	method, path, _ := strings.Cut(a.pattern, " ")
	shape := func(path string) string { return samplePathParam.ReplaceAllString(path, "{}") }
	v1, ext := runTestValidators(t)
	for base, validator := range map[string]*compat.Validator{"/api/v1": v1, "/api/bbraft": ext} {
		for _, op := range validator.Operations() {
			if op.Method != method || shape(base+op.Path) != shape(path) {
				continue
			}
			if err := validator.Response(op.ID, response.status, response.header, response.body); err != nil {
				t.Errorf("%s: %v", a.pattern, err)
			}
		}
	}
}

// TestRunSandboxAccessTables sends every sandbox route of the registry through
// the running server for each kind of caller that must be refused.
func TestRunSandboxAccessTables(t *testing.T) {
	r := accessRunStart(t)
	personal := r.ready(r.key, r.create(r.key, `{"type":"small"}`, nil), r.person.ID)
	private := r.ready(r.key, r.create(r.key, r.orgBody(), nil), r.org.ID)
	r.exec(`UPDATE sandboxes SET visibility = 'private' WHERE id = $1`, private.id)
	other, err := r.store.CreateEnvironment(t.Context(), r.person.ID, "other")
	if err != nil {
		t.Fatal(err)
	}
	if err := r.store.AddAIUsage(t.Context(), []db.AIUsageAdd{{
		AIUsageKey: db.AIUsageKey{
			Day: db.UTCDay(time.Now()), SandboxID: personal.id, Owner: r.person.ID, WalletOwner: r.person.ID,
			Profile: uuid.NewV7(), Credential: "openai-api-key", Model: "m",
		},
		AIUsageCounters: db.AIUsageCounters{Requests: 1},
	}}); err != nil {
		t.Fatal(err)
	}
	missing := accessRunSandbox{id: ids.Sandbox(), generation: uuid.NewV7().String()}
	routes := accessRunRoutes(t)

	t.Run("org_key_personal_sandbox", func(t *testing.T) {
		for _, a := range routes {
			t.Run(a.pattern, func(t *testing.T) {
				hidden := a.send(r, r.orgKey, personal)
				accessRunExpect(t, a, hidden, http.StatusNotFound, apierr.CodeNotFound)
				absent := a.send(r, r.orgKey, missing)
				if got, want := accessRunBody(t, hidden), accessRunBody(t, absent); !reflect.DeepEqual(got, want) {
					t.Fatalf("the answer tells the sandbox exists:\n personal: %v\n missing: %v", got, want)
				}
			})
		}
	})

	for name, key := range map[string]string{
		"sandbox_key":     r.newKey(r.person.ID, db.NewAPIKey{SandboxIDs: []string{missing.id}}),
		"environment_key": r.newKey(r.person.ID, db.NewAPIKey{EnvironmentIDs: []uuid.UUID{other.ID}}),
	} {
		t.Run(name, func(t *testing.T) {
			for _, a := range routes {
				t.Run(a.pattern, func(t *testing.T) {
					accessRunExpect(t, a, a.send(r, key, personal), http.StatusForbidden, apierr.CodeAPIKeySandboxForbidden)
				})
			}
			// The account's lists that name sandboxes. The key without limits
			// shows that the sandbox has a row in each.
			for _, path := range []string{api.PathSandboxes, api.PathSnapshots, api.PathAIUsage} {
				full, limited := r.do(http.MethodGet, path, r.key, "", nil), r.do(http.MethodGet, path, key, "", nil)
				if full.status != http.StatusOK || !strings.Contains(string(full.body), personal.id) {
					t.Errorf("GET %s without limits: status %d, want a row of %s: %s", path, full.status, personal.id, full.body)
				}
				if limited.status != http.StatusOK || strings.Contains(string(limited.body), personal.id) {
					t.Errorf("GET %s of a limited key: status %d, want no row of %s: %s", path, limited.status, personal.id, limited.body)
				}
			}
		})
	}

	t.Run("environment_routes", func(t *testing.T) {
		envs, err := r.store.ListEnvironments(t.Context(), r.person.ID)
		if err != nil {
			t.Fatal(err)
		}
		base := envs[slices.IndexFunc(envs, func(e db.Environment) bool { return e.IsDefault })]
		key := r.newKey(r.person.ID, db.NewAPIKey{EnvironmentIDs: []uuid.UUID{other.ID}})
		for pattern, rule := range api.AuthzRoutes() {
			if rule.Action != authz.EnvironmentRead && rule.Action != authz.EnvironmentWrite {
				continue
			}
			method, path, _ := strings.Cut(pattern, " ")
			path = samplePathParam.ReplaceAllString(strings.ReplaceAll(path, "{"+api.ParamEnvironmentID+"}", base.ID.String()), "sample")
			t.Run(pattern, func(t *testing.T) {
				response := r.do(method, path, key, "", nil)
				if pattern == "GET "+api.PathEnvironments {
					if body := string(response.body); response.status != http.StatusOK || strings.Contains(body, base.ID.String()) || !strings.Contains(body, other.ID.String()) {
						t.Fatalf("status %d, want only the key's environment: %s", response.status, body)
					}
					return
				}
				accessRunExpect(t, accessRunRoute{pattern: pattern, rule: rule}, response, http.StatusForbidden, apierr.CodeAPIKeySandboxForbidden)
			})
		}
	})

	t.Run("teammate_private_sandbox", func(t *testing.T) {
		for _, a := range routes {
			status, code := http.StatusForbidden, apierr.CodeSandboxPrivate
			switch {
			case a.creatorOnly():
				status, code = http.StatusNotFound, apierr.CodeNotFound
			case a.rule.Level == authz.SandboxOwner:
				code = apierr.CodeOwnerOnly
			case a.rule.Level == authz.SandboxView:
				continue // a member may view and stop it
			}
			t.Run(a.pattern, func(t *testing.T) {
				accessRunExpect(t, a, a.send(r, r.mateKey, private), status, code)
			})
		}
	})
}

// TestRunSandboxAccessEffectiveOwner: a member who may use a teammate's sandbox
// gets from every handler what its creator gets, because the handlers read the
// sandbox's wallet, not the person. The issue routes of signed uploads and
// downloads, which their own packages register, are behind the same key.
func TestRunSandboxAccessEffectiveOwner(t *testing.T) {
	r := accessRunStart(t)
	shared := r.ready(r.key, r.create(r.key, r.orgBody(), nil), r.org.ID)
	r.exec(`UPDATE sandboxes SET visibility = 'shared', holds_creator_logins = false WHERE id = $1`, shared.id)

	base := "/api/v1/sandboxes/" + shared.id
	for _, request := range []struct{ name, method, path, body string }{
		{"write a file", http.MethodPut, base + "/files", `{"path":"/home/user/access.txt","content":"access"}`},
		{"run a command", http.MethodPost, base + "/commands", `{"command":"true"}`},
		{"issue an upload", http.MethodPost, base + "/files/upload-url", `{"path":"/home/user/up.txt","ttlSeconds":60}`},
		{"issue a download", http.MethodPost, base + "/files/download-url", `{"path":"/home/user/access.txt","ttlSeconds":60}`},
	} {
		for who, key := range map[string]string{"creator": r.key, "teammate": r.mateKey, "org key": r.orgKey} {
			t.Run(request.name+"/"+who, func(t *testing.T) {
				if response := r.do(request.method, request.path, key, request.body, nil); response.status != http.StatusOK {
					t.Fatalf("status %d, want 200: %s", response.status, response.body)
				}
			})
		}
	}
	// Each caller's own view of it, in the list and by id.
	for who, caller := range map[string]struct{ key, access string }{
		"creator": {r.key, "owner"}, "teammate": {r.mateKey, "use"}, "org key": {r.orgKey, "owner"},
	} {
		t.Run("fields/"+who, func(t *testing.T) {
			type view struct {
				ID          string           `json:"id"`
				Team        *api.SandboxTeam `json:"team"`
				CreatedBy   string           `json:"createdBy"`
				CreatedByID string           `json:"createdById"`
				Access      string           `json:"access"`
				Visibility  string           `json:"visibility"`
				Variables   []string         `json:"variables"`
			}
			var list struct {
				Sandboxes []view `json:"sandboxes"`
			}
			listed := r.do(http.MethodGet, api.PathSandboxes+"?include=variables&org="+db.OrgWireID(r.org.ID), caller.key, "", nil)
			if err := json.Unmarshal(listed.body, &list); err != nil || len(list.Sandboxes) != 1 {
				t.Fatalf("list: status %d, body %s", listed.status, listed.body)
			}
			var one struct {
				Sandbox view `json:"sandbox"`
			}
			got := r.do(http.MethodGet, base+"?include=variables", caller.key, "", nil)
			if err := json.Unmarshal(got.body, &one); err != nil || got.status != http.StatusOK {
				t.Fatalf("get: status %d, body %s", got.status, got.body)
			}
			want := view{
				ID: shared.id, Team: &api.SandboxTeam{ID: db.OrgWireID(r.org.ID), Name: r.org.Name},
				CreatedBy: r.person.Name, CreatedByID: r.person.ID.String(),
				Access: caller.access, Visibility: "shared", Variables: []string{},
			}
			for from, sandbox := range map[string]view{"list": list.Sandboxes[0], "get": one.Sandbox} {
				if !reflect.DeepEqual(sandbox, want) {
					t.Errorf("%s = %+v, want %+v", from, sandbox, want)
				}
			}
		})
	}
	for _, a := range accessRunRoutes(t) {
		if !strings.HasPrefix(a.pattern, "GET ") {
			continue
		}
		t.Run(a.pattern, func(t *testing.T) {
			if a.creatorOnly() {
				accessRunExpect(t, a, a.send(r, r.mateKey, shared), http.StatusNotFound, apierr.CodeNotFound)
				return
			}
			want, got := a.send(r, r.key, shared), a.send(r, r.mateKey, shared)
			if got.status != want.status || accessRunCode(t, got) != accessRunCode(t, want) {
				t.Fatalf("a teammate gets %d %q, the creator %d %q", got.status, accessRunCode(t, got), want.status, accessRunCode(t, want))
			}
		})
	}
}

// TestRunOrgKeyActsOnTheOrgWallet: an org key makes, lists, forks and reads in
// its org's wallet, and never sees its person's own.
func TestRunOrgKeyActsOnTheOrgWallet(t *testing.T) {
	r := accessRunStartNode(t, nil, c9StartNode)
	mine := r.ready(r.key, r.create(r.key, `{"type":"small"}`, nil), r.person.ID)
	// The key's wallet is its org's without a name in the request.
	orgs := r.ready(r.orgKey, r.create(r.orgKey, `{"type":"small"}`, nil), r.org.ID)
	inOrg := func(t *testing.T, id string) {
		t.Helper()
		row, err := r.store.Sandbox(t.Context(), r.org.ID, id)
		if err != nil || row.CreatedBy != r.person.ID {
			t.Fatalf("sandbox %s in the org's wallet: created by %s, %v; want %s", id, row.CreatedBy, err, r.person.ID)
		}
	}
	inOrg(t, orgs.id)

	for _, saved := range []struct {
		owner   uuid.UUID
		sandbox string
		name    string
	}{{r.person.ID, mine.id, "mine-saved"}, {r.org.ID, orgs.id, "orgs-saved"}} {
		if _, err := r.store.AcceptSnapshotSave(t.Context(), db.AcceptSnapshotSaveParams{
			Owner: saved.owner, CreatedBy: r.person.ID, SandboxID: saved.sandbox, Name: saved.name, GenerationBacked: true,
		}); err != nil {
			t.Fatalf("save %s: %v", saved.name, err)
		}
	}
	for _, list := range []struct{ path, mine, orgs string }{
		{api.PathSandboxes, mine.id, orgs.id},
		{api.PathSnapshots, mine.generation, orgs.generation},
		{api.PathSavedSnapshots, "mine-saved", "orgs-saved"},
		{api.PathNamedSnapshots, "mine-saved", "orgs-saved"},
	} {
		for _, caller := range []struct{ name, key, query, shows, hides string }{
			{"org key", r.orgKey, "", list.orgs, list.mine},
			{"personal", r.key, "", list.mine, list.orgs},
			{"named org", r.key, "?org=" + db.OrgWireID(r.org.ID), list.orgs, list.mine},
		} {
			t.Run("GET "+list.path+"/"+caller.name, func(t *testing.T) {
				response := r.do(http.MethodGet, list.path+caller.query, caller.key, "", nil)
				body := string(response.body)
				if response.status != http.StatusOK || !strings.Contains(body, caller.shows) || strings.Contains(body, caller.hides) {
					t.Fatalf("status %d, want a list with %s and without %s: %s", response.status, caller.shows, caller.hides, body)
				}
			})
		}
	}
	for _, path := range []string{api.PathSavedSnapshots, api.PathNamedSnapshots} {
		for name, status := range map[string]int{"orgs-saved": http.StatusOK, "mine-saved": http.StatusNotFound} {
			t.Run("GET "+path+"/"+name, func(t *testing.T) {
				if response := r.do(http.MethodGet, path+"/"+name, r.orgKey, "", nil); response.status != status {
					t.Fatalf("status %d, want %d: %s", response.status, status, response.body)
				}
			})
		}
	}

	t.Run("agents activity", func(t *testing.T) {
		for _, run := range []struct {
			owner   uuid.UUID
			sandbox string
		}{{r.person.ID, mine.id}, {r.org.ID, orgs.id}, {r.org.ID, orgs.id}} {
			r.exec(`INSERT INTO prompt_runs (id, owner_id, sandbox_id, conversation_id, status, prompt, provider)
				VALUES ($1, $2, $3, $4, 'finished', 'p', 'claude')`, uuid.NewV7().String(), run.owner, run.sandbox, uuid.NewV7().String())
		}
		for _, caller := range []struct {
			name, key, query string
			prompts          int
		}{{"org key", r.orgKey, "", 2}, {"personal", r.key, "", 1}, {"named org", r.key, "?org=" + db.OrgWireID(r.org.ID), 2}} {
			response := r.do(http.MethodGet, api.PathAgentsActivity+caller.query, caller.key, "", nil)
			var body struct {
				Harnesses []struct {
					Prompts int `json:"prompts"`
				} `json:"harnesses"`
			}
			if err := json.Unmarshal(response.body, &body); err != nil || response.status != http.StatusOK {
				t.Fatalf("%s: status %d, body %s", caller.name, response.status, response.body)
			}
			prompts := 0
			for _, h := range body.Harnesses {
				prompts += h.Prompts
			}
			if prompts != caller.prompts {
				t.Errorf("%s: %d prompts, want %d", caller.name, prompts, caller.prompts)
			}
		}
	})

	// The accepted forks, and whether each is meant to end in error.
	var forks []struct {
		id    string
		fails bool
	}
	t.Run("fork", func(t *testing.T) {
		for _, fork := range []struct {
			path  string
			fails bool
		}{
			{"/api/v1/sandboxes/" + orgs.id + "/fork", false}, // cuts the ready source afresh
			// Its generation is test data with no manifest, so CreateVM answers NotFound.
			{"/api/bbraft/snapshots/" + orgs.generation + "/fork", true},
		} {
			response := r.do(http.MethodPost, fork.path, r.orgKey, `{"ttlSeconds":600}`, nil)
			var forked struct {
				ID string `json:"id"`
			}
			if response.status != http.StatusAccepted || json.Unmarshal(response.body, &forked) != nil || forked.ID == "" {
				t.Fatalf("%s: status %d, body %s", fork.path, response.status, response.body)
			}
			inOrg(t, forked.ID)
			forks = append(forks, struct {
				id    string
				fails bool
			}{forked.ID, fork.fails})
		}
	})
	// Waited here, not at the end: the next subtest deletes the v1 fork's source.
	for _, fork := range forks {
		if !fork.fails {
			c9Ready(r.runEnv, r.orgKey, fork.id)
		} else if got := c9Settled(r.runEnv, r.orgKey, fork.id); got != "error" {
			t.Errorf("the fork of a generation with no manifest is %s, want error", got)
		}
	}

	t.Run("deletion operation", func(t *testing.T) {
		response := r.do(http.MethodDelete, "/api/v1/sandboxes/"+orgs.id, r.orgKey, "", map[string]string{"X-Ascii-Confirm-Delete": orgs.id})
		var deleted struct {
			Operation struct {
				ID string `json:"id"`
			} `json:"operation"`
		}
		if response.status != http.StatusAccepted || json.Unmarshal(response.body, &deleted) != nil || deleted.Operation.ID == "" {
			t.Fatalf("delete: status %d, body %s", response.status, response.body)
		}
		path := strings.ReplaceAll(api.PathDeletionOperation, "{"+api.ParamOperationID+"}", deleted.Operation.ID)
		for _, caller := range []struct {
			name, key, query string
			status           int
		}{
			{"org key", r.orgKey, "", http.StatusOK},
			{"named org", r.key, "?org=" + db.OrgWireID(r.org.ID), http.StatusOK},
			{"personal", r.key, "", http.StatusNotFound},
			{"teammate", r.mateKey, "?org=" + db.OrgWireID(r.org.ID), http.StatusNotFound},
		} {
			if got := r.do(http.MethodGet, path+caller.query, caller.key, "", nil); got.status != caller.status {
				t.Errorf("%s: status %d, want %d: %s", caller.name, got.status, caller.status, got.body)
			}
		}
	})
}

// TestRunCreateFromIsTheSaversOnly: `from` takes the name of a saved snapshot or
// a share code. In an org's wallet only the member who saved a name creates from
// it; the id of a sandbox, a generation or a saved snapshot is no name, so it
// finds nothing for anyone; a share code works for whoever holds it.
func TestRunCreateFromIsTheSaversOnly(t *testing.T) {
	e := m2exitStart(t, memstore.New(), 0)
	mate, err := e.store.EnsureAccount(t.Context(), "access-run-mate")
	if err != nil {
		t.Fatal(err)
	}
	org, err := e.store.CreateOrg(t.Context(), e.account.ID, "access-run-org")
	if err != nil {
		t.Fatal(err)
	}
	if err := e.store.AddMember(t.Context(), org.ID, mate.ID, db.OrgMember); err != nil {
		t.Fatal(err)
	}
	r := accessRun{runEnv: e.runEnv, person: e.account, mate: mate, org: org}
	r.mateKey = r.newKey(mate.ID, db.NewAPIKey{})
	// The org is the saver's active wallet, so that every request of theirs
	// below is about it.
	if active := r.do(http.MethodPatch, api.PathOrgsActive, r.key, `{"org":"`+db.OrgWireID(org.ID)+`"}`, nil); active.status != http.StatusOK {
		t.Fatalf("active wallet: status %d, body %s", active.status, active.body)
	}
	c9NoBootLeft(t, func() *nodefake.Node { return e.nodes[m2exitNodeA].Node })
	e.up(m2exitNodeA)
	source := r.create(r.key, r.orgBody(), nil)
	e.waitSandboxReady(r.key, source)
	e.saveSnapshot(source, "team-base")
	saved, err := e.store.SavedSnapshotByName(t.Context(), org.ID, "team-base")
	if err != nil || saved.GenerationID == nil {
		t.Fatalf("saved snapshot: generation %v, %v", saved.GenerationID, err)
	}
	shared := r.do(http.MethodPost, api.PathSavedSnapshots+"/team-base/shares", r.key, "", nil)
	var share struct {
		ShareCode string `json:"shareCode"`
	}
	if err := json.Unmarshal(shared.body, &share); err != nil || shared.status != http.StatusCreated || share.ShareCode == "" {
		t.Fatalf("share: status %d, %v", shared.status, err)
	}

	// The accepted creates, each with the key of its caller.
	var accepted []struct{ key, id string }
	for _, from := range []struct {
		name, value string
		saver, mate int
	}{
		{"name", "team-base", http.StatusAccepted, http.StatusNotFound},
		{"sandbox id", source, http.StatusNotFound, http.StatusNotFound},
		{"generation id", saved.GenerationID.String(), http.StatusNotFound, http.StatusNotFound},
		{"saved snapshot id", saved.ID.String(), http.StatusNotFound, http.StatusNotFound},
		{"share code", share.ShareCode, http.StatusAccepted, http.StatusAccepted},
	} {
		for _, caller := range []struct {
			name, key string
			status    int
		}{{"saver", r.key, from.saver}, {"teammate", r.mateKey, from.mate}} {
			t.Run(from.name+"/"+caller.name, func(t *testing.T) {
				body := `{"org":"` + db.OrgWireID(org.ID) + `","from":"` + from.value + `"}`
				response := r.do(http.MethodPost, api.PathSandboxes, caller.key, body, nil)
				// The value may be a share code: never print it.
				if response.status != caller.status {
					t.Fatalf("status %d %q, want %d", response.status, accessRunCode(t, response), caller.status)
				}
				if response.status == http.StatusNotFound && accessRunCode(t, response) != apierr.CodeSnapshotNotFound {
					t.Fatalf("code %q, want %q", accessRunCode(t, response), apierr.CodeSnapshotNotFound)
				}
				if response.status == http.StatusAccepted {
					var created m2exitCreated
					if err := json.Unmarshal(response.body, &created); err != nil || created.Sandbox.ID == "" {
						t.Fatal("create response has no readable sandbox")
					}
					accepted = append(accepted, struct{ key, id string }{caller.key, created.Sandbox.ID})
				}
			})
		}
	}
	// An accepted create ends with a ready sandbox; one that ends in error fails
	// here.
	for _, created := range accepted {
		e.waitSandboxReady(created.key, created.id)
	}
}

// TestRunOrgIdempotencyKeyIsPerMember: two members who send the same key in the
// org's wallet each get their own sandbox, and each one's repeat gets it again.
func TestRunOrgIdempotencyKeyIsPerMember(t *testing.T) {
	r := accessRunStartNode(t, nil, c9StartNode)
	headers := map[string]string{api.IdempotencyKeyHeader: "same-key"}
	first, second := r.create(r.key, r.orgBody(), headers), r.create(r.mateKey, r.orgBody(), headers)
	if first == second {
		t.Fatalf("a teammate's create answered the sandbox %s of another member", first)
	}
	if again := r.create(r.key, r.orgBody(), headers); again != first {
		t.Errorf("the creator's repeat made %s, want %s", again, first)
	}
	if again := r.create(r.mateKey, r.orgBody(), headers); again != second {
		t.Errorf("the teammate's repeat made %s, want %s", again, second)
	}
	c9Ready(r.runEnv, r.key, first)
	c9Ready(r.runEnv, r.mateKey, second)
}
