package server

import (
	"encoding/hex"
	"encoding/json/v2"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

// envRunInfo is the environment part of GET /sandboxes/{id}.
type envRunInfo struct {
	Sandbox struct {
		Environment        *string `json:"environment"`
		EnvironmentVersion *int    `json:"environmentVersion"`
	} `json:"sandbox"`
}

// TestRunEnvironments drives the environment fields through the real roles: a
// sandbox created in a named environment has its variable in a command and says
// which version it has, the environment counts it, and its git gets the account's
// credential through the guest-call pump; resumed with noEnv it has none of it.
// It needs BBRAFT_TEST_DATABASE_URL and skips without it.
func TestRunEnvironments(t *testing.T) {
	env := newRunEnv(t)
	account, err := env.store.EnsureAccount(t.Context(), env.owner)
	if err != nil {
		t.Fatal(err)
	}
	staging, err := env.store.CreateEnvironment(t.Context(), account.ID, "staging")
	if err != nil {
		t.Fatal(err)
	}
	version, err := env.store.ChangeEnvironment(t.Context(), account.ID, staging.ID, func(c *environments.Config) error {
		c.PassSecrets, c.PassGithub, c.EnvContents = true, true, "PLANTED=planted-value\n"
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.store.PutGitCredential(t.Context(), account.ID, "git.example.com", "bot", "planted-token"); err != nil {
		t.Fatal(err)
	}
	env.start(config.Roles{config.RoleAPI: true, config.RoleLifecycle: true, config.RoleNodeHub: true})
	env.startNode(0)
	env.waitAPI()
	env.waitNodeFresh()
	v1, _ := runTestValidators(t)

	info := func(id string) envRunInfo {
		t.Helper()
		response := env.do(http.MethodGet, "/api/v1/sandboxes/"+id, env.key, "", nil)
		if err := v1.Response("get", response.status, response.header, response.body); err != nil {
			t.Error("GET sandbox failed spec validation")
		}
		var got envRunInfo
		if err := json.Unmarshal(response.body, &got); err != nil || response.status != http.StatusOK {
			t.Fatalf("get = %d, %v", response.status, err)
		}
		return got
	}
	counts := func() map[uuid.UUID]int {
		t.Helper()
		response := env.do(http.MethodGet, "/api/v1/environments", env.key, "", nil)
		var listed struct {
			Environments []struct {
				Versions []struct {
					ID           uuid.UUID `json:"id"`
					SandboxCount int       `json:"sandboxCount"`
				} `json:"versions"`
			} `json:"environments"`
		}
		if err := json.Unmarshal(response.body, &listed); err != nil || response.status != http.StatusOK {
			t.Fatalf("environments = %d, %v", response.status, err)
		}
		out := map[uuid.UUID]int{}
		for _, e := range listed.Environments {
			for _, v := range e.Versions {
				out[v.ID] = v.SandboxCount
			}
		}
		return out
	}
	credential := func(id string) runResponse {
		t.Helper()
		return gcIntegCall(env, id, http.MethodPost, "/api/bbraft/sandboxes/self/git-credential", `{"protocol":"https","host":"git.example.com"}`)
	}

	if got := env.do(http.MethodPost, "/api/v1/sandboxes", env.key, `{"environment":"missing"}`, nil); got.status != http.StatusBadRequest || !strings.Contains(string(got.body), `"unknown_environment"`) {
		t.Fatalf("create in an unknown environment = %d %s", got.status, got.body)
	}

	id := env.createSandbox(`{"environment":"staging"}`)
	env.waitReady(id)
	if got := info(id).Sandbox; got.Environment == nil || *got.Environment != "staging" || got.EnvironmentVersion == nil || *got.EnvironmentVersion != version.Number {
		t.Errorf("sandbox = %+v, want staging version %d", got, version.Number)
	}
	if _, result := env.lifecycleRunCommand(id, `printf %s "$PLANTED"`); result.Stdout != "planted-value" {
		t.Error("the command does not see the variable")
	}
	if got := counts()[version.ID]; got != 1 {
		t.Errorf("sandboxCount = %d, want 1", got)
	}
	if got := credential(id); got.status != http.StatusOK || !strings.Contains(string(got.body), "planted-token") {
		t.Errorf("git credential = %d, want 200 with the token", got.status)
	}

	if got := env.do(http.MethodPost, "/api/v1/sandboxes/"+id+"/resume", env.key, `{"noEnv":true}`, nil); got.status != http.StatusConflict || !strings.Contains(string(got.body), `"sandbox_running_stop_first"`) {
		t.Errorf("resume of a running sandbox with noEnv = %d %s", got.status, got.body)
	}
	if got := env.do(http.MethodPost, "/api/v1/sandboxes/"+id+"/stop", env.key, `{}`, nil); got.status != http.StatusAccepted {
		t.Fatalf("stop = %d %s", got.status, got.body)
	}
	env.lifecycleRunWaitState(id, "archived", 15*time.Second)
	if got := counts()[version.ID]; got != 0 {
		t.Errorf("sandboxCount of a stopped sandbox = %d, want 0", got)
	}
	if got := env.do(http.MethodPost, "/api/v1/sandboxes/"+id+"/resume", env.key, `{"noEnv":true}`, nil); got.status != http.StatusAccepted {
		t.Fatalf("resume with noEnv = %d %s", got.status, got.body)
	}
	env.waitReady(id)
	if got := info(id).Sandbox; got.Environment != nil || got.EnvironmentVersion != nil {
		t.Errorf("noEnv sandbox = %+v, want null for both", got)
	}
	if _, result := env.lifecycleRunCommand(id, `printf %s "$PLANTED"`); result.Stdout != "" {
		t.Error("the noEnv sandbox still sees the variable")
	}
	if got := credential(id); got.status != http.StatusNotFound {
		t.Errorf("git credential of a noEnv sandbox = %d, want 404", got.status)
	}
	if logs := env.logs.String(); strings.Contains(logs, "planted-value") || strings.Contains(logs, "planted-token") {
		t.Error("the server's log shows a variable or the token")
	}
}

// TestRunGitAccess: what an owner takes away from git ends with the next call of a
// sandbox that already runs, which is not restarted for it. What is given later
// does not reach a sandbox pinned to a version without it. It needs
// BBRAFT_TEST_DATABASE_URL and skips without it.
func TestRunGitAccess(t *testing.T) {
	env := newRunEnv(t)
	account, err := env.store.EnsureAccount(t.Context(), env.owner)
	if err != nil {
		t.Fatal(err)
	}
	change := func(id uuid.UUID, github, safe bool) {
		t.Helper()
		if _, err := env.store.ChangeEnvironment(t.Context(), account.ID, id, func(c *environments.Config) error {
			c.PassGithub, c.SafeForThirdParties = github, safe
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	named := map[string]uuid.UUID{}
	for _, name := range []string{"with", "without", "other"} {
		e, err := env.store.CreateEnvironment(t.Context(), account.ID, name)
		if err != nil {
			t.Fatal(err)
		}
		named[name] = e.ID
		change(e.ID, name != "without", false)
	}
	if _, err := env.store.PutGitCredential(t.Context(), account.ID, "git.example.com", "bot", "planted-token"); err != nil {
		t.Fatal(err)
	}
	env.start(config.Roles{config.RoleAPI: true, config.RoleLifecycle: true, config.RoleNodeHub: true})
	env.startNode(0)
	env.waitAPI()
	env.waitNodeFresh()

	var refusal string
	asks := func(when, id string, want bool) {
		t.Helper()
		got := gcIntegCall(env, id, http.MethodPost, "/api/bbraft/sandboxes/self/git-credential", `{"protocol":"https","host":"git.example.com"}`)
		hasToken := strings.Contains(string(got.body), "planted-token")
		if want {
			if got.status != http.StatusOK || !hasToken {
				t.Errorf("%s: %d, token %v, want 200 with the token", when, got.status, hasToken)
			}
			return
		}
		var body struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		}
		if err := json.Unmarshal(got.body, &body); err != nil || got.status != http.StatusNotFound || hasToken {
			t.Fatalf("%s: %d, token %v, %v, want 404", when, got.status, hasToken, err)
		}
		if refusal == "" {
			refusal = body.Code + ": " + body.Message
		}
		if refusal != body.Code+": "+body.Message {
			t.Errorf("%s: the refusal %s: %s differs from %s", when, body.Code, body.Message, refusal)
		}
	}

	with, without, none := env.createSandbox(`{"environment":"with"}`), env.createSandbox(`{"environment":"without"}`), env.createSandbox(`{"noEnv":true}`)
	for _, id := range []string{with, without, none} {
		env.waitReady(id)
	}
	boot := func() [3]int64 {
		t.Helper()
		sbx, err := env.store.Sandbox(t.Context(), account.ID, with)
		if err != nil {
			t.Fatal(err)
		}
		inForce, _ := env.node.Environment(with)
		return [3]int64{sbx.LifecycleGeneration, sbx.EnvironmentRevision, int64(inForce.Revision)}
	}
	before := boot()

	asks("both versions pass git", with, true)
	asks("noEnv", none, false)
	change(named["with"], true, true)
	asks("the latest is safe for third parties", with, false)
	change(named["with"], false, false)
	asks("the latest withholds git", with, false)
	change(named["with"], true, false)
	asks("turned on again", with, true)
	asks("pinned without git", without, false)
	change(named["without"], true, false)
	asks("pinned without git, the latest passes it", without, false)
	change(named["other"], false, true)
	asks("another environment changed", with, true)
	if _, err := env.store.EditEnvironment(t.Context(), account.ID, named["with"], db.EnvironmentEdit{Name: new("renamed")}); err != nil {
		t.Fatal(err)
	}
	asks("renamed", with, true)
	if _, err := env.store.DeleteEnvironment(t.Context(), account.ID, named["with"]); err != nil {
		t.Fatal(err)
	}
	asks("deleted", with, false)
	if after := boot(); after != before {
		t.Errorf("generation and revisions went from %v to %v: something was started or applied again", before, after)
	}
	if strings.Contains(env.logs.String(), "planted-token") {
		t.Error("the server's log shows the token")
	}
}

// envRunTables looks for a text in every column of every table, bytes included,
// and returns the tables that have it.
func envRunTables(t *testing.T, env *runEnv, text string) []string {
	t.Helper()
	rows, err := env.store.Pool().Query(t.Context(), `SELECT table_name::text FROM information_schema.tables
		WHERE table_schema = current_schema() AND table_type = 'BASE TABLE' ORDER BY table_name`)
	if err != nil {
		t.Fatal(err)
	}
	tables, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(tables) < 20 {
		t.Fatalf("%d tables, %v", len(tables), err)
	}
	var hits []string
	for _, table := range tables {
		var found bool
		// A bytea column reads as hex in a row's text.
		if err := env.store.Pool().QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM `+pgx.Identifier{table}.Sanitize()+` x
			WHERE strpos(x::text, $1) > 0 OR strpos(x::text, $2) > 0)`, text, hex.EncodeToString([]byte(text))).Scan(&found); err != nil {
			t.Fatalf("scan %s: %v", table, err)
		}
		if found {
			hits = append(hits, table)
		}
	}
	return hits
}

// TestRunShareCodeKeepsEnvironments: another account makes a sandbox from a share
// code of one whose environment, per-sandbox variables and git credential are
// planted values. None of them, no name and no path, is in the copy's environment
// or on its disk, in an answer to that account, in an event, a table or the log.
// Every look has a control that finds what it should. It needs
// BBRAFT_TEST_DATABASE_URL and skips without it.
func TestRunShareCodeKeepsEnvironments(t *testing.T) {
	const planted = "PLANTED5d1e"
	e := m2exitStart(t, memstore.New(), 0)
	staging, err := e.store.CreateEnvironment(t.Context(), e.account.ID, planted+"-env")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.store.ChangeEnvironment(t.Context(), e.account.ID, staging.ID, func(c *environments.Config) error {
		c.PassSecrets, c.PassGithub = true, true
		c.EnvContents = planted + "_NAME=" + planted + "-value\n"
		c.SecretFiles = []environments.SecretFile{{Path: planted + "-file", Contents: planted + "-contents"}}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.store.PutGitCredential(t.Context(), e.account.ID, "git.example.com", "bot", planted+"-token"); err != nil {
		t.Fatal(err)
	}
	e.up(m2exitNodeA)
	node := e.nodes[m2exitNodeA].Node
	e.node = node // for gcIntegCall

	source := e.create(e.key, `{"type":"small","name":"control-name","environment":"`+planted+`-env","env":{"`+planted+`_OWN":"`+planted+`-own"}}`).Sandbox.ID
	e.waitSandboxReady(e.key, source)
	e.saveSnapshot(source, "shared")
	shared := e.do(http.MethodPost, "/api/v1/saved-snapshots/shared/shares", e.key, "", nil)
	var share struct {
		ShareCode string `json:"shareCode"`
	}
	if err := json.Unmarshal(shared.body, &share); err != nil || shared.status != http.StatusCreated {
		t.Fatalf("share = %d, %v", shared.status, err)
	}
	made := e.do(http.MethodPost, "/api/v1/sandboxes", e.otherKey, `{"from":`+strconv.Quote(share.ShareCode)+`}`, nil)
	var created m2exitCreated
	if err := json.Unmarshal(made.body, &created); err != nil || made.status != http.StatusAccepted {
		t.Fatalf("create from the code = %d, %v", made.status, err)
	}
	copied := created.Sandbox.ID
	e.waitSandboxReady(e.otherKey, copied)

	// What the two VMs have in force.
	if env, _ := node.Environment(source); len(env.Env) != 2 || env.Env[planted+"_NAME"] != planted+"-value" || len(env.Files) != 1 {
		t.Fatalf("control: the source has %d variables and %d files", len(env.Env), len(env.Files))
	}
	if env, _ := node.Environment(copied); env.Revision == 0 || len(env.Env) != 0 || len(env.Files) != 0 {
		t.Errorf("the copy has revision %d, %d variables and %d files", env.Revision, len(env.Env), len(env.Files))
	}

	// The answers. The source's owner sees the environment's name.
	if strings.Contains(string(made.body), planted) {
		t.Error("the create's answer shows a planted value")
	}
	for _, path := range []string{
		"/api/v1/sandboxes", "/api/v1/sandboxes/" + copied, "/api/v1/sandboxes/" + copied + "/events",
		"/api/v1/environments", "/api/v1/snapshots", "/api/v1/saved-snapshots", "/api/bbraft/git-credentials",
	} {
		if got := e.do(http.MethodGet, path, e.otherKey, "", nil); got.status != http.StatusOK || strings.Contains(string(got.body), planted) {
			t.Errorf("GET %s = %d, planted value in it: %v", path, got.status, strings.Contains(string(got.body), planted))
		}
	}
	if got := e.do(http.MethodGet, "/api/v1/sandboxes/"+source, e.key, "", nil); !strings.Contains(string(got.body), planted+"-env") {
		t.Error("control: the source's answer does not name its environment")
	}
	credential := func(id string) runResponse {
		t.Helper()
		return gcIntegCall(e.runEnv, id, http.MethodPost, "/api/bbraft/sandboxes/self/git-credential", `{"protocol":"https","host":"git.example.com"}`)
	}
	if got := credential(source); got.status != http.StatusOK || !strings.Contains(string(got.body), planted+"-token") {
		t.Errorf("control: the source's git credential = %d", got.status)
	}
	if got := credential(copied); got.status != http.StatusNotFound {
		t.Errorf("the copy's git credential = %d, want 404", got.status)
	}

	// The tables, the sealed results and the log. The environment's name is in
	// its own row.
	other, err := e.store.EnsureAccount(t.Context(), "other-owner")
	if err != nil {
		t.Fatal(err)
	}
	if setup, err := e.store.SandboxSetup(t.Context(), other.ID, copied); err != nil || len(setup.Results) != 0 {
		t.Errorf("the copy has %d results, %v", len(setup.Results), err)
	}
	if hits := envRunTables(t, e.runEnv, "control-name"); !slices.Contains(hits, "sandboxes") {
		t.Fatalf("control: the scan found the source's name in %v", hits)
	}
	for _, suffix := range []string{"_NAME", "-value", "-file", "-contents", "_OWN", "-own", "-token"} {
		if hits := envRunTables(t, e.runEnv, planted+suffix); len(hits) != 0 {
			t.Errorf("planted%s is in %v", suffix, hits)
		}
	}
	logs := e.logs.String()
	if !strings.Contains(logs, copied) {
		t.Fatal("control: the log does not name the copy")
	}
	if strings.Contains(logs, planted) {
		t.Error("the server's log shows a planted value")
	}

	// The disks. Last, because the output of a command is stored.
	listing := func(key, id string) string {
		t.Helper()
		response := e.do(http.MethodPost, "/api/v1/sandboxes/"+id+"/commands", key, `{"command":"find .","timeoutSeconds":5}`, nil)
		var result lifecycleRunCommandResponse
		if err := json.Unmarshal(response.body, &result); err != nil || response.status != http.StatusOK || !result.Success {
			t.Fatalf("find = %d, %v", response.status, err)
		}
		return result.Stdout
	}
	if !strings.Contains(listing(e.key, source), planted+"-file") {
		t.Error("control: the source's disk does not have the link")
	}
	if strings.Contains(listing(e.otherKey, copied), planted) {
		t.Error("the copy's disk shows the source's secret file")
	}
}
