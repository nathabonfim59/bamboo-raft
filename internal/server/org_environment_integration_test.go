package server

// An organization's environment through the real roles: what its API shows a
// member, what their sandbox gets, what it does not hand over and what a closed
// access list refuses. It needs BBRAFT_TEST_DATABASE_URL (newRunEnv skips
// without it). Every helper carries the orgEnvRun prefix.

import (
	"encoding/json/v2"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// orgEnvRunListed is what a test reads of an environment in an answer.
type orgEnvRunListed struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	EnvContents string `json:"envContents"`
	SecretFiles []struct {
		Path     string `json:"path"`
		Contents string `json:"contents"`
	} `json:"secretFiles"`
}

// TestRunOrgEnvironment: a member reads an organization's environment without
// its values, gets them in their sandbox, and gets none of their own logins
// marked on it; a list that leaves them out refuses the next start and leaves
// the running sandbox alone.
func TestRunOrgEnvironment(t *testing.T) {
	r := accessRunStart(t)
	v1, _ := runTestValidators(t)
	query := "?org=" + db.OrgWireID(r.org.ID)
	// The member's own logins: a git credential and an AI key, which their own
	// environment would hand over.
	if _, err := r.store.PutGitCredential(t.Context(), r.mate.ID, "git.example.com", "bot", "planted-token"); err != nil {
		t.Fatal(err)
	}
	if _, err := r.store.SetCredentialKey(t.Context(), r.mate.ID, "default", "openai-api-key", "sk-proj-orgenvrun000000000000000000000000", false); err != nil {
		t.Fatal(err)
	}

	list := func(key string) (orgEnvRunListed, string) {
		t.Helper()
		response := r.do(http.MethodGet, api.PathEnvironments+query, key, "", nil)
		if err := v1.Response("environments", response.status, response.header, response.body); err != nil {
			t.Error("the list failed spec validation")
		}
		var got struct {
			Environments []orgEnvRunListed `json:"environments"`
		}
		if err := json.Unmarshal(response.body, &got); err != nil || response.status != http.StatusOK || len(got.Environments) != 1 {
			t.Fatalf("list = %d, %d environments, %v", response.status, len(got.Environments), err)
		}
		return got.Environments[0], string(response.body)
	}
	base, _ := list(r.key)
	update := func(body string) {
		t.Helper()
		response := r.do(http.MethodPut, api.PathEnvironments+"/"+base.ID+query, r.key, body, nil)
		if err := v1.Response("updateEnvironment", response.status, response.header, response.body); err != nil || response.status != http.StatusOK {
			t.Fatalf("update = %d, %v", response.status, err)
		}
	}
	update(`{"envContents":"ORG_VALUE=org-planted\n","secretFiles":[{"path":".orgrc","contents":"org-file-planted"}]}`)

	// An organization has no credential profiles: naming one is not found, also
	// by the name every person's default has, and makes none.
	named := r.do(http.MethodPut, api.PathEnvironments+"/"+base.ID+query, r.key, `{"credentialProfileId":"default"}`, nil)
	if named.status != http.StatusNotFound || !strings.Contains(string(named.body), `"credential_profile_not_found"`) {
		t.Errorf("a profile on an organization's environment = %d %s, want 404", named.status, named.body)
	}
	var profiles int
	if err := r.store.Pool().QueryRow(t.Context(), `SELECT count(*) FROM credential_profiles WHERE owner_id = $1`, r.org.ID).Scan(&profiles); err != nil || profiles != 0 {
		t.Errorf("the organization has %d credential profiles, %v; want none", profiles, err)
	}

	if got, _ := list(r.key); !strings.Contains(got.EnvContents, "org-planted") {
		t.Error("the owner does not read the variables")
	}
	got, raw := list(r.mateKey)
	if got.EnvContents != "" || len(got.SecretFiles) != 1 || got.SecretFiles[0].Path != ".orgrc" || got.SecretFiles[0].Contents != "" {
		t.Error("a member's answer is not the path with empty contents")
	}
	if strings.Contains(raw, "org-planted") || strings.Contains(raw, "org-file-planted") {
		t.Error("a member's answer holds a value")
	}

	start := func(body string) string {
		t.Helper()
		id := r.create(r.mateKey, body, nil)
		r.procidWaitReady(r.mateKey, id)
		return id
	}
	credential := func(id string) runResponse {
		t.Helper()
		return gcIntegCall(r.runEnv, id, http.MethodPost, "/api/bbraft/sandboxes/self/git-credential", `{"protocol":"https","host":"git.example.com"}`)
	}
	holds := func(owner db.Account, id string) bool {
		t.Helper()
		row, err := r.store.Sandbox(t.Context(), owner.ID, id)
		if err != nil {
			t.Fatal(err)
		}
		return row.HoldsCreatorLogins
	}

	// The control: in the member's own environment the logins are there.
	own := start(`{"type":"small"}`)
	if !holds(r.mate, own) {
		t.Fatal("control: the member's own environment marks no logins")
	}
	if got := credential(own); got.status != http.StatusOK {
		t.Fatalf("control: git credential = %d, want 200", got.status)
	}

	shared := start(r.orgBody())
	env, ok := r.node.Environment(shared)
	if !ok || env.Env["ORG_VALUE"] != "org-planted" || string(env.Files[".orgrc"].GetContents()) != "org-file-planted" {
		t.Fatal("the member's sandbox does not have the organization's values")
	}
	if row, err := r.store.Sandbox(t.Context(), r.org.ID, shared); err != nil || row.HoldsCreatorLogins {
		t.Errorf("holds creator logins = %v, %v; want false", row.HoldsCreatorLogins, err)
	}
	if got := credential(shared); got.status != http.StatusNotFound || strings.Contains(string(got.body), "planted-token") {
		t.Errorf("git credential in the organization's sandbox = %d, want 404", got.status)
	}

	// An upgrade moves the caller's own sandboxes, whatever their role.
	update(`{"envContents":"ORG_VALUE=org-planted-2\n"}`)
	upgraded := func(key string) int {
		t.Helper()
		response := r.do(http.MethodPost, api.PathEnvironments+"/"+base.ID+"/upgrade"+query, key, "", nil)
		var got struct {
			Upgraded int `json:"upgraded"`
		}
		if err := json.Unmarshal(response.body, &got); err != nil || response.status != http.StatusOK {
			t.Fatalf("upgrade = %d %s, %v", response.status, response.body, err)
		}
		return got.Upgraded
	}
	if got := upgraded(r.key); got != 0 {
		t.Errorf("the owner's upgrade moved another member's sandbox: %d", got)
	}
	if got := upgraded(r.mateKey); got != 1 {
		t.Errorf("the member's upgrade moved %d sandboxes, want 1", got)
	}
	if env, ok := r.node.Environment(shared); !ok || env.Env["ORG_VALUE"] != "org-planted-2" {
		t.Error("the upgraded sandbox does not have the new value")
	}

	update(`{"access":{"restricted":true}}`)
	if env, ok := r.node.Environment(shared); !ok || env.Env["ORG_VALUE"] != "org-planted-2" {
		t.Error("a list change touched a running sandbox")
	}
	// The member no longer sees it in the list; the owner does.
	listed := r.do(http.MethodGet, api.PathEnvironments+query, r.mateKey, "", nil)
	var left struct {
		Environments []orgEnvRunListed `json:"environments"`
	}
	if err := json.Unmarshal(listed.body, &left); err != nil || listed.status != http.StatusOK || len(left.Environments) != 0 {
		t.Errorf("the list of a member left out = %d, %d environments, %v; want none", listed.status, len(left.Environments), err)
	}
	list(r.key)
	refused := func(what, path, body string) {
		t.Helper()
		response := r.do(http.MethodPost, path, r.mateKey, body, nil)
		if response.status != http.StatusForbidden || !strings.Contains(string(response.body), `"`+apierr.CodeEnvironmentForbidden+`"`) {
			t.Errorf("%s = %d %s, want 403 %s", what, response.status, response.body, apierr.CodeEnvironmentForbidden)
		}
	}
	refused("create", api.PathSandboxes, r.orgBody())
	if got := r.do(http.MethodPost, api.PathSandboxes+"/"+shared+"/stop", r.mateKey, `{}`, nil); got.status != http.StatusAccepted {
		t.Fatalf("stop = %d %s", got.status, got.body)
	}
	r.lifecycleRunWaitState(shared, "archived", 15*time.Second)
	refused("resume", api.PathSandboxes+"/"+shared+"/resume", `{}`)

	if logs := r.logs.String(); strings.Contains(logs, "org-planted") || strings.Contains(logs, "org-file-planted") {
		t.Error("the server's log shows a value")
	}
}
