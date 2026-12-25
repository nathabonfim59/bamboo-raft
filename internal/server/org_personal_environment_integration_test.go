package server

// A member's own environment in an organization's sandbox, and the role an
// environment write needs, through the real roles. They need
// BBRAFT_TEST_DATABASE_URL (newRunEnv skips without it). Every helper carries
// the orgPersonalRun prefix.

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/credprofiles"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

const (
	orgPersonalRunGitToken = "planted-personal-token"
	orgPersonalRunAIKey    = "sk-proj-orgpersonalrun00000000000000000000"
	orgPersonalRunGitCall  = `{"protocol":"https","host":"git.example.com"}`
)

// orgPersonalRunStart is accessRunStart on a server in AI proxy mode. The mate
// is the creator in these tests: unlike the org's owner they can leave it.
func orgPersonalRunStart(t *testing.T) accessRun {
	t.Helper()
	return accessRunStartWith(t, func(cfg *config.Config) {
		cfg.AIProxy = config.AIProxy{
			GuestURL:       "http://192.0.2.1:7710",
			PlaceholderKey: bytes.Repeat([]byte{7}, credprofiles.PlaceholderKeySize),
		}
	})
}

// orgPersonalRunEnvironment makes the environment name in the wallet query
// names ("" is key's own), updates it with the body update ("" leaves it as
// made) and returns its id.
func orgPersonalRunEnvironment(r accessRun, key, query, name, update string) string {
	r.t.Helper()
	created := r.do(http.MethodPost, api.PathEnvironments+query, key, `{"name":"`+name+`"}`, nil)
	var listed struct {
		Environments []orgEnvRunListed `json:"environments"`
	}
	if err := json.Unmarshal(created.body, &listed); err != nil || created.status != http.StatusOK {
		r.t.Fatalf("create environment %s: %d, %v", name, created.status, err)
	}
	i := slices.IndexFunc(listed.Environments, func(e orgEnvRunListed) bool { return e.Name == name })
	if i < 0 {
		r.t.Fatalf("the created environment %s is not in the answer", name)
	}
	id := listed.Environments[i].ID
	if update != "" {
		orgPersonalRunUpdate(r, key, query, id, update)
	}
	return id
}

// orgPersonalRunUpdate updates the environment id.
func orgPersonalRunUpdate(r accessRun, key, query, id, update string) {
	r.t.Helper()
	if got := r.do(http.MethodPut, api.PathEnvironments+"/"+id+query, key, update, nil); got.status != http.StatusOK {
		r.t.Fatalf("update environment: %d %s", got.status, got.body)
	}
}

// orgPersonalRunBody is a create in the org's wallet of a shared sandbox in the
// environment name.
func orgPersonalRunBody(r accessRun, name string) string {
	return `{"type":"small","org":"` + db.OrgWireID(r.org.ID) + `","environment":"` + name + `","visibility":"shared"}`
}

// orgPersonalRunShared makes the mate's own environment name, with every pass
// flag on and nothing in it, and starts a shared sandbox of the org in it.
func orgPersonalRunShared(r accessRun, name string) string {
	r.t.Helper()
	orgPersonalRunEnvironment(r, r.mateKey, "", name, "")
	id := r.create(r.mateKey, orgPersonalRunBody(r, name), nil)
	r.procidWaitReady(r.mateKey, id)
	return id
}

// orgPersonalRunPinned names the environment a sandbox is pinned to as
// "<owner>/<name>", with the org, the mate and the person as the owners.
func orgPersonalRunPinned(r accessRun, id string) string {
	r.t.Helper()
	var name, owner string
	if err := r.store.Pool().QueryRow(r.t.Context(), `
		SELECT e.name, e.owner_id::text FROM sandboxes s
		JOIN environment_versions v ON v.id = s.environment_version_id
		JOIN environments e ON e.id = v.environment_id
		WHERE s.id = $1`, id).Scan(&name, &owner); err != nil {
		r.t.Fatalf("read the pinned environment: %v", err)
	}
	return map[string]string{
		r.org.ID.String(): "org", r.mate.ID.String(): "mate", r.person.ID.String(): "person",
	}[owner] + "/" + name
}

// orgPersonalRunLogins gives the mate a git credential and an AI key.
func orgPersonalRunLogins(r accessRun) {
	r.t.Helper()
	if _, err := r.store.PutGitCredential(r.t.Context(), r.mate.ID, "git.example.com", "bot", orgPersonalRunGitToken); err != nil {
		r.t.Fatal(err)
	}
	if _, err := r.store.SetCredentialKey(r.t.Context(), r.mate.ID, "default", "openai-api-key", orgPersonalRunAIKey, false); err != nil {
		r.t.Fatal(err)
	}
}

// orgPersonalRunGit is the status of the git credential route as the sandbox
// calls it, and whether the answer holds the mate's token.
func orgPersonalRunGit(r accessRun, id string) (status int, token bool) {
	r.t.Helper()
	got := gcIntegCall(r.runEnv, id, http.MethodPost, "/api/bbraft/sandboxes/self/git-credential", orgPersonalRunGitCall)
	return got.status, strings.Contains(string(got.body), orgPersonalRunGitToken)
}

// orgPersonalRunVariable waits until the sandbox has the variable, the way a
// delivery to a running sandbox puts it there, and returns it.
func orgPersonalRunVariable(r accessRun, id, name string) string {
	r.t.Helper()
	var value string
	r.waitFor(15*time.Second, name+" in the sandbox", func() bool {
		env, ok := r.node.Environment(id)
		value = env.Env[name]
		return ok && value != ""
	})
	return value
}

// orgPersonalRunKeptOut fails unless the org's owner, a teammate of the
// sandbox's creator, sees the sandbox and can do nothing in it.
func orgPersonalRunKeptOut(r accessRun, id, when string) {
	r.t.Helper()
	row, err := r.store.Sandbox(r.t.Context(), r.org.ID, id)
	if err != nil {
		r.t.Fatal(err)
	}
	if !row.HoldsCreatorLogins {
		r.t.Errorf("%s: the sandbox is not marked as holding its creator's logins", when)
	}
	path := api.PathSandboxes + "/" + id
	var got struct {
		Sandbox struct {
			Access string `json:"access"`
		} `json:"sandbox"`
	}
	view := r.do(http.MethodGet, path, r.key, "", nil)
	if err := json.Unmarshal(view.body, &got); err != nil || view.status != http.StatusOK || got.Sandbox.Access != "view" {
		r.t.Errorf("%s: a teammate reads %d with access %q, want 200 with view", when, view.status, got.Sandbox.Access)
	}
	for what, request := range map[string]struct{ method, path, body string }{
		"a command": {http.MethodPost, "/commands", `{"command":"env"}`},
		"a file":    {http.MethodPut, "/files", `{"path":"/home/user/x","content":"x"}`},
		"a resume":  {http.MethodPost, "/resume", `{}`},
	} {
		answer := r.do(request.method, path+request.path, r.key, request.body, nil)
		if answer.status != http.StatusForbidden || accessRunCode(r.t, answer) != apierr.CodeSandboxPrivate {
			r.t.Errorf("%s: %s of a teammate = %d %s, want 403 %s", when, what, answer.status, answer.body, apierr.CodeSandboxPrivate)
		}
	}
}

// TestRunOrgPersonalEnvironmentLateLogins: a sandbox of an organization that
// starts in its creator's own environment holds the creator's logins from the
// start when the environment passes them, although the creator has none yet. So
// what the creator adds later reaches the sandbox and never a teammate.
func TestRunOrgPersonalEnvironmentLateLogins(t *testing.T) {
	for _, proxy := range []bool{false, true} {
		name := "keys"
		if proxy {
			name = "placeholders"
		}
		t.Run(name, func(t *testing.T) {
			r := orgPersonalRunStart(t)
			if proxy {
				r.exec(`INSERT INTO ai_proxy_settings (owner_id, enabled, enabled_at) VALUES ($1, true, now())`, r.mate.ID)
			}
			id := orgPersonalRunShared(r, "mine")
			orgPersonalRunKeptOut(r, id, "before there is a login")
			if status, _ := orgPersonalRunGit(r, id); status != http.StatusNotFound {
				t.Fatalf("control: git credential before there is one = %d, want 404", status)
			}

			orgPersonalRunLogins(r)
			// The controls: the logins do reach the creator's sandbox.
			value := orgPersonalRunVariable(r, id, "OPENAI_API_KEY")
			if proxy {
				grant, err := r.store.AIPlaceholder(t.Context(), value)
				if err != nil || grant.SandboxID != id {
					t.Fatalf("control: the placeholder stands for %q, %v", grant.SandboxID, err)
				}
			} else if value != orgPersonalRunAIKey {
				t.Fatal("control: the creator's sandbox does not have the creator's key")
			}
			if status, token := orgPersonalRunGit(r, id); status != http.StatusOK || !token {
				t.Fatalf("control: git credential in the creator's sandbox = %d, want 200 with the token", status)
			}
			orgPersonalRunKeptOut(r, id, "after the logins were added")
			if logs := r.logs.String(); strings.Contains(logs, orgPersonalRunGitToken) || strings.Contains(logs, orgPersonalRunAIKey) {
				t.Error("the server's log shows a login")
			}
		})
	}
}

// TestRunOrgPersonalEnvironmentCreatorLeft: once the creator is out of the
// organization their running sandbox gets no login of theirs any more: the git
// credential route refuses, no placeholder works and no new key is delivered.
func TestRunOrgPersonalEnvironmentCreatorLeft(t *testing.T) {
	r := orgPersonalRunStart(t)
	r.exec(`INSERT INTO ai_proxy_settings (owner_id, enabled, enabled_at) VALUES ($1, true, now())`, r.mate.ID)
	orgPersonalRunLogins(r)
	id := orgPersonalRunShared(r, "mine")
	placeholder := orgPersonalRunVariable(r, id, "OPENAI_API_KEY")
	if _, err := r.store.AIPlaceholder(t.Context(), placeholder); err != nil {
		t.Fatalf("control: the placeholder of a member's sandbox: %v", err)
	}
	if status, _ := orgPersonalRunGit(r, id); status != http.StatusOK {
		t.Fatalf("control: git credential of a member's sandbox = %d, want 200", status)
	}

	if err := r.store.RemoveMember(t.Context(), r.person.ID, r.org.ID, r.mate.ID); err != nil {
		t.Fatal(err)
	}
	if status, token := orgPersonalRunGit(r, id); status != http.StatusNotFound || token {
		t.Errorf("git credential after the creator left = %d, want 404", status)
	}
	if _, err := r.store.AIPlaceholder(t.Context(), placeholder); err == nil {
		t.Error("the placeholder still works after the creator left")
	}
	jobs := func() (n int) {
		t.Helper()
		if err := r.store.Pool().QueryRow(t.Context(),
			`SELECT count(*) FROM jobs WHERE sandbox_id = $1 AND kind = $2`, id, db.JobEnvironment).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	before := jobs()
	if _, err := r.store.SetCredentialKey(t.Context(), r.mate.ID, "default", "anthropic-api-key", "sk-ant-orgpersonalrun-0001", false); err != nil {
		t.Fatal(err)
	}
	if after := jobs(); after != before {
		t.Errorf("a key change after the creator left queued %d deliveries, want none", after-before)
	}
}

// TestRunOrgPersonalEnvironmentNames: which environment a create gets, per
// wallet, name and key. In the org's wallet a name is the creator's own
// environment, else the org's; no name is the org's default, also when the
// creator has an environment of that name; an org key never gets a personal
// one; and a key's environments judge the one that was found.
func TestRunOrgPersonalEnvironmentNames(t *testing.T) {
	r := accessRunStartNode(t, nil, c9StartNode)
	query := "?org=" + db.OrgWireID(r.org.ID)
	orgPersonalRunEnvironment(r, r.key, query, "team", "")
	orgBoth := orgPersonalRunEnvironment(r, r.key, query, "both", "")
	orgPersonalRunEnvironment(r, r.key, query, "closed", `{"access":{"restricted":true}}`)
	mine := orgPersonalRunEnvironment(r, r.mateKey, "", "mine", "")
	orgPersonalRunEnvironment(r, r.mateKey, "", "both", "")

	limit := func(ids ...string) (out []uuid.UUID) {
		for _, id := range ids {
			out = append(out, uuid.MustParse(id))
		}
		return out
	}
	mateOrgKey := r.newKey(r.mate.ID, db.NewAPIKey{OrgID: &r.org.ID})
	toMine := r.newKey(r.mate.ID, db.NewAPIKey{EnvironmentIDs: limit(mine)})
	toOrgBoth := r.newKey(r.mate.ID, db.NewAPIKey{EnvironmentIDs: limit(orgBoth)})
	orgKeyToOrgBoth := r.newKey(r.mate.ID, db.NewAPIKey{OrgID: &r.org.ID, EnvironmentIDs: limit(orgBoth)})
	orgKeyToMine := r.newKey(r.mate.ID, db.NewAPIKey{OrgID: &r.org.ID, EnvironmentIDs: limit(mine)})

	inOrg, inKeys := `"org":"`+db.OrgWireID(r.org.ID)+`",`, ""
	// The accepted creates, each with the key of its caller.
	var accepted []struct{ key, id string }
	for _, test := range []struct {
		name, key, wallet, environment string
		want                           string // owner/name of the pinned environment, or the code of the refusal
		status                         int
	}{
		{"no name", r.mateKey, inOrg, "", "org/base", http.StatusAccepted},
		{"own", r.mateKey, inOrg, "mine", "mate/mine", http.StatusAccepted},
		{"own before the org's", r.mateKey, inOrg, "both", "mate/both", http.StatusAccepted},
		{"own base by name", r.mateKey, inOrg, "base", "mate/base", http.StatusAccepted},
		{"the org's", r.mateKey, inOrg, "team", "org/team", http.StatusAccepted},
		{"the org's with a closed list", r.mateKey, inOrg, "closed", apierr.CodeEnvironmentForbidden, http.StatusForbidden},
		{"nobody's", r.mateKey, inOrg, "nowhere", apierr.CodeUnknownEnvironment, http.StatusBadRequest},
		{"a teammate's", r.key, inOrg, "mine", apierr.CodeUnknownEnvironment, http.StatusBadRequest},
		{"the org's from a personal wallet", r.mateKey, `"org":"personal",`, "team", apierr.CodeUnknownEnvironment, http.StatusBadRequest},

		{"org key, no name", mateOrgKey, inKeys, "", "org/base", http.StatusAccepted},
		{"org key, both have it", mateOrgKey, inKeys, "both", "org/both", http.StatusAccepted},
		{"org key, a personal one", mateOrgKey, inKeys, "mine", apierr.CodeUnknownEnvironment, http.StatusBadRequest},

		{"limited to the own one", toMine, inOrg, "mine", "mate/mine", http.StatusAccepted},
		{"limited to the own one, another", toMine, inOrg, "both", apierr.CodeAPIKeySandboxForbidden, http.StatusForbidden},
		{"limited to the own one, no name", toMine, inOrg, "", apierr.CodeAPIKeySandboxForbidden, http.StatusForbidden},
		{"limited to the org's that the own one hides", toOrgBoth, inOrg, "both", apierr.CodeAPIKeySandboxForbidden, http.StatusForbidden},
		{"org key limited to the org's", orgKeyToOrgBoth, inKeys, "both", "org/both", http.StatusAccepted},
		{"org key limited to a personal one", orgKeyToMine, inKeys, "mine", apierr.CodeUnknownEnvironment, http.StatusBadRequest},
	} {
		t.Run(test.name, func(t *testing.T) {
			body := `{` + test.wallet + `"type":"small"}`
			if test.environment != "" {
				body = `{` + test.wallet + `"type":"small","environment":"` + test.environment + `"}`
			}
			got := r.do(http.MethodPost, api.PathSandboxes, test.key, body, nil)
			if got.status != test.status {
				t.Fatalf("create = %d %s, want %d %s", got.status, got.body, test.status, test.want)
			}
			if test.status != http.StatusAccepted {
				if code := accessRunCode(t, got); code != test.want {
					t.Errorf("code %q, want %q", code, test.want)
				}
				return
			}
			var created struct {
				Sandbox struct {
					ID string `json:"id"`
				} `json:"sandbox"`
			}
			if err := json.Unmarshal(got.body, &created); err != nil {
				t.Fatal(err)
			}
			accepted = append(accepted, struct{ key, id string }{test.key, created.Sandbox.ID})
			if pinned := orgPersonalRunPinned(r, created.Sandbox.ID); pinned != test.want {
				t.Errorf("pinned to %s, want %s", pinned, test.want)
			}
		})
	}
	for _, created := range accepted {
		c9Ready(r.runEnv, created.key, created.id)
	}
}

// TestRunOrgPersonalEnvironmentTeammateResume: a teammate who may use a sandbox
// that is in its creator's own environment resumes it as it is, and by name
// gets only the org's environments: neither the creator's nor their own.
func TestRunOrgPersonalEnvironmentTeammateResume(t *testing.T) {
	r := accessRunStart(t)
	// An environment that passes nothing: the sandbox stays shared.
	nothing := `{"passSecrets":false,"passGithub":false,"passAgentsCredentials":false,"passSandboxCredentials":false}`
	orgPersonalRunEnvironment(r, r.key, "?org="+db.OrgWireID(r.org.ID), "both", "")
	orgPersonalRunEnvironment(r, r.key, "", "both", "")
	orgPersonalRunEnvironment(r, r.key, "", "theirs", "")
	orgPersonalRunEnvironment(r, r.mateKey, "", "both", nothing)
	orgPersonalRunEnvironment(r, r.mateKey, "", "mine", nothing)
	id := r.create(r.mateKey, orgPersonalRunBody(r, "mine"), nil)
	r.procidWaitReady(r.mateKey, id)

	path := api.PathSandboxes + "/" + id
	stop := func() {
		t.Helper()
		if got := r.do(http.MethodPost, path+"/stop", r.mateKey, `{}`, nil); got.status != http.StatusAccepted {
			t.Fatalf("stop = %d %s", got.status, got.body)
		}
		r.lifecycleRunWaitState(id, "archived", 15*time.Second)
	}
	resume := func(body, pinned string) {
		t.Helper()
		if got := r.do(http.MethodPost, path+"/resume", r.key, body, nil); got.status != http.StatusAccepted {
			t.Fatalf("resume %s = %d %s, want 202", body, got.status, got.body)
		}
		if got := orgPersonalRunPinned(r, id); got != pinned {
			t.Errorf("resume %s pinned %s, want %s", body, got, pinned)
		}
		r.procidWaitReady(r.key, id)
	}
	stop()
	for _, name := range []string{"mine", "theirs"} {
		got := r.do(http.MethodPost, path+"/resume", r.key, `{"environment":"`+name+`"}`, nil)
		if got.status != http.StatusBadRequest || accessRunCode(t, got) != apierr.CodeUnknownEnvironment {
			t.Errorf("a teammate's resume with %s = %d %s, want 400 %s", name, got.status, got.body, apierr.CodeUnknownEnvironment)
		}
	}
	resume(`{}`, "mate/mine")
	stop()
	resume(`{"environment":"both"}`, "org/both")
}

// TestRunOrgPersonalEnvironmentUpgrade: an upgrade of a person's environment
// reaches the sandboxes they made from it in every wallet, and one in an
// organization only while they are in it.
func TestRunOrgPersonalEnvironmentUpgrade(t *testing.T) {
	r := accessRunStart(t)
	mine := orgPersonalRunEnvironment(r, r.mateKey, "", "mine", `{"envContents":"VALUE=1\n"}`)
	own := r.create(r.mateKey, `{"type":"small","environment":"mine","org":"personal"}`, nil)
	inOrg := r.create(r.mateKey, orgPersonalRunBody(r, "mine"), nil)
	r.procidWaitReady(r.mateKey, own)
	r.procidWaitReady(r.mateKey, inOrg)

	upgrade := func(value string, want int) {
		t.Helper()
		orgPersonalRunUpdate(r, r.mateKey, "", mine, `{"envContents":"VALUE=`+value+`\n"}`)
		response := r.do(http.MethodPost, api.PathEnvironments+"/"+mine+"/upgrade", r.mateKey, "", nil)
		var got struct {
			Upgraded int `json:"upgraded"`
		}
		if err := json.Unmarshal(response.body, &got); err != nil || response.status != http.StatusOK || got.Upgraded != want {
			t.Fatalf("upgrade = %d %s, %v; want %d upgraded", response.status, response.body, err, want)
		}
	}
	value := func(id, want string) {
		t.Helper()
		if env, ok := r.node.Environment(id); !ok || env.Env["VALUE"] != want {
			t.Errorf("VALUE in %s = %q, want %q", id, env.Env["VALUE"], want)
		}
	}
	value(inOrg, "1")
	upgrade("2", 2)
	value(own, "2")
	value(inOrg, "2")
	if err := r.store.RemoveMember(t.Context(), r.person.ID, r.org.ID, r.mate.ID); err != nil {
		t.Fatal(err)
	}
	upgrade("3", 1)
	value(own, "3")
	value(inOrg, "2")
}

// orgPersonalRunSend is runEnv.do for a goroutine of the test: it returns its
// error.
func orgPersonalRunSend(r accessRun, method, path, key, body string) (runResponse, error) {
	request, err := http.NewRequestWithContext(r.t.Context(), method, r.apiBase+path, strings.NewReader(body))
	if err != nil {
		return runResponse{}, err
	}
	request.Header.Set("Authorization", "Bearer "+key)
	request.Header.Set("Content-Type", "application/json")
	response, err := r.client.Do(request)
	if err != nil {
		return runResponse{}, err
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	return runResponse{status: response.StatusCode, header: response.Header, body: data}, err
}

// TestRunOrgEnvironmentWriteRoleRace: an environment write whose caller loses
// the role while it runs writes nothing. Another transaction has demoted or
// removed the admin and not committed when the request passes the access step;
// the write is seen waiting for that transaction before it commits. Without the
// check inside the write's transaction the request does not wait, and writes.
func TestRunOrgEnvironmentWriteRoleRace(t *testing.T) {
	r := accessRunStart(t)
	query := "?org=" + db.OrgWireID(r.org.ID)
	repo, err := r.store.UpsertRepository(t.Context(), db.UpsertRepositoryParams{Owner: r.org.ID, URL: "https://git.example.com/acme/web"})
	if err != nil {
		t.Fatal(err)
	}
	// Every write has an environment and names of its own, so that no subtest
	// meets what another one did.
	seed := func(name string) (path string) {
		t.Helper()
		return api.PathEnvironments + "/" + orgPersonalRunEnvironment(r, r.key, query, name,
			`{"envContents":"SEED=1\n","secretFiles":[{"path":".seed","contents":"s"}],"repositories":[{"repositoryId":"`+repo.ID.String()+`"}]}`)
	}

	// Everything a write could change, as one text.
	state := func() (text string) {
		t.Helper()
		if err := r.store.Pool().QueryRow(t.Context(), `
			SELECT string_agg(concat_ws(':', e.name, e.is_default, e.access_restricted, e.deleted_at IS NULL,
				(SELECT max(v.number) FROM environment_versions v WHERE v.environment_id = e.id)), ' ' ORDER BY e.id)
			FROM environments e WHERE e.owner_id = $1`, r.org.ID).Scan(&text); err != nil {
			t.Fatal(err)
		}
		return text
	}

	// ENV stands for the path of the subtest's environment, NAME for a name
	// nothing has yet.
	all := api.PathEnvironments + query
	writes := []struct{ name, method, path, body string }{
		{"create", http.MethodPost, all, `{"name":"NAME"}`},
		{"create restricted", http.MethodPost, all, `{"name":"NAME","access":{"restricted":true}}`},
		{"contents", http.MethodPut, "ENV" + query, `{"envContents":"SEED=2\n"}`},
		{"access", http.MethodPut, "ENV" + query, `{"access":{"restricted":true}}`},
		{"rename", http.MethodPut, "ENV" + query, `{"name":"NAME"}`},
		{"set variable", http.MethodPut, "ENV/vars/LATE" + query, `{"value":"1"}`},
		{"delete variable", http.MethodDelete, "ENV/vars/SEED" + query, ""},
		{"set secret file", http.MethodPut, "ENV/secret-files" + query, `{"path":".late","contents":"c"}`},
		{"delete secret file", http.MethodDelete, "ENV/secret-files" + query + "&path=.seed", ""},
		{"add repository", http.MethodPost, "ENV/repos" + query, `{"repositoryId":"` + repo.ID.String() + `","baseBranch":"late"}`},
		{"remove repository", http.MethodDelete, "ENV/repos/" + repo.ID.String() + query, ""},
		{"delete", http.MethodDelete, "ENV" + query, ""},
	}
	for _, change := range []struct{ name, sql, code string }{
		{"demoted", `UPDATE org_members SET role = 'member' WHERE org_id = $1 AND account_id = $2`, apierr.CodeForbidden},
		{"removed", `DELETE FROM org_members WHERE org_id = $1 AND account_id = $2`, apierr.CodeNotOrgMember},
	} {
		for i, write := range writes {
			t.Run(change.name+"/"+write.name, func(t *testing.T) {
				r.exec(`INSERT INTO org_members (org_id, account_id, role) VALUES ($1, $2, 'admin')
					ON CONFLICT (org_id, account_id) DO UPDATE SET role = 'admin'`, r.org.ID, r.mate.ID)
				own := fmt.Sprintf("%s-%d", change.name, i)
				// The control: with no change beside it the same write goes through.
				path := strings.Replace(write.path, "ENV", seed("control-"+own), 1)
				body := strings.Replace(write.body, "NAME", "control-new-"+own, 1)
				if got := r.do(write.method, path, r.mateKey, body, nil); got.status != http.StatusOK {
					t.Fatalf("control: the write of an admin = %d %s, want 200", got.status, got.body)
				}

				path = strings.Replace(write.path, "ENV", seed("raced-"+own), 1)
				body = strings.Replace(write.body, "NAME", "raced-new-"+own, 1)
				before := state()
				orgPersonalRunRace(t, r, change.sql, change.code, write.method, path, body)
				if after := state(); after != before {
					t.Errorf("the refused write changed the environments:\n%s\nwere\n%s", after, before)
				}
			})
		}
	}
}

// orgPersonalRunRace sends the mate's request while another transaction has
// changed their membership with sql and holds the locks a member change takes,
// commits it once the request waits for it, and wants the refusal code, in the
// words of the access step.
func orgPersonalRunRace(t *testing.T, r accessRun, sql, code, method, path, body string) {
	t.Helper()
	tx, err := r.store.Pool().Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(t.Context())) }() // after a commit it does nothing
	if _, err := tx.Exec(t.Context(), `SELECT id FROM accounts WHERE id = $1 FOR NO KEY UPDATE`, r.org.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(t.Context(), sql, r.org.ID, r.mate.ID); err != nil {
		t.Fatal(err)
	}
	var pid int32
	if err := tx.QueryRow(t.Context(), `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
		t.Fatal(err)
	}

	type sent struct {
		response runResponse
		err      error
	}
	done := make(chan sent, 1)
	go func() {
		response, err := orgPersonalRunSend(r, method, path, r.mateKey, body)
		done <- sent{response, err}
	}()
	// An answer that comes first is one that did not wait: it is judged below.
	r.waitFor(10*time.Second, "the write to wait for the member change, or to answer", func() bool {
		var waiting int
		if err := r.store.Pool().QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND $1 = ANY (pg_blocking_pids(pid))`, pid).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		return waiting > 0 || len(done) > 0
	})
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	got := <-done
	if got.err != nil {
		t.Fatal(got.err)
	}
	if got.response.status != http.StatusForbidden || accessRunCode(t, got.response) != code {
		t.Fatalf("the write of a member who lost the role = %d %s, want 403 %s", got.response.status, got.response.body, code)
	}
	// The same request now stops at the access step.
	early := r.do(method, path, r.mateKey, body, nil)
	if want, have := accessRunBody(t, early), accessRunBody(t, got.response); !reflect.DeepEqual(have, want) {
		t.Errorf("the refusals differ:\n in the write: %v\n at the access step: %v", have, want)
	}
}
