package api_test

// The environment routes against the in-memory store of environments_fake_test.go
// (and, for the scenarios that need the database's locks, against PostgreSQL in
// environments_pg_test.go). Every answer is checked against api/bbraft-v1.yaml
// and must be no-store.

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

const (
	envTestOwnerA = coreCompatOwner
	envTestOwnerB = webhookTestOtherOwner

	// Planted fake secrets: they must be in the owner's answers and nowhere else.
	envPlantedVar    = "PLANTED-VAR-4f1c9e"
	envPlantedFile   = "PLANTED-FILE-77ab31"
	envPlantedScript = "PLANTED-SCRIPT-c0de12"
)

// envAPI is the handlers on a mux, with their log captured.
type envAPI struct {
	mux  *http.ServeMux
	logs *bytes.Buffer
}

func envNew(t *testing.T, store api.EnvironmentStore, usage api.EnvironmentUsage, pusher api.SecretsPusher) envAPI {
	t.Helper()
	logs := &bytes.Buffer{}
	handlers, err := api.NewEnvironmentHandlers(api.EnvironmentOptions{
		Store: store, Usage: usage, Pusher: pusher,
		Logger: slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	if err != nil {
		t.Fatalf("NewEnvironmentHandlers: %v", err)
	}
	mux := http.NewServeMux()
	api.RegisterEnvironments(mux, handlers)
	return envAPI{mux: mux, logs: logs}
}

// call serves one request as owner, checks the status, the no-store header and
// the answer against the document's operation. A failure prints error answers
// only: a success carries contents.
func (a envAPI) call(t *testing.T, owner, operation, method, target, body string, status int) *httptest.ResponseRecorder {
	t.Helper()
	request := coreCompatRequest(method, target, body, owner)
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	recorder := snapshotCompatServe(a.mux, request)
	if recorder.Code != status {
		shown := "(a success answer)"
		if recorder.Code >= 400 {
			shown = recorder.Body.String()
		}
		t.Fatalf("%s %s: status = %d, want %d: %s", method, target, recorder.Code, status, shown)
	}
	if got := recorder.Header().Get("Cache-Control"); got != "no-store" {
		t.Errorf("%s %s: Cache-Control = %q, want no-store", method, target, got)
	}
	coreCompatAssert(t, coreCompatValidators(t), operation, status, recorder)
	return recorder
}

// code asserts the error code of a refusal.
func envWantCode(t *testing.T, recorder *httptest.ResponseRecorder, code string) {
	t.Helper()
	var out struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &out); err != nil || out.Code != code {
		t.Fatalf("code = %q (%v), want %q: %s", out.Code, err, code, recorder.Body)
	}
}

func envDecodeList(t *testing.T, recorder *httptest.ResponseRecorder) []api.SandboxEnvironment {
	t.Helper()
	var out struct {
		Environments []api.SandboxEnvironment `json:"environments"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode list: %v", err)
	}
	return out.Environments
}

func envDecodeOne(t *testing.T, recorder *httptest.ResponseRecorder) api.SandboxEnvironment {
	t.Helper()
	var out api.EnvironmentResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode environment: %v", err)
	}
	return out.Environment
}

func envDecodeChange(t *testing.T, recorder *httptest.ResponseRecorder) api.EnvironmentChangeResponse {
	t.Helper()
	var out api.EnvironmentChangeResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode change: %v", err)
	}
	return out
}

func envDecodeSecrets(t *testing.T, recorder *httptest.ResponseRecorder) api.SecretsResponse {
	t.Helper()
	var out api.SecretsResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode secrets: %v", err)
	}
	return out
}

// envHarness is what a scenario needs: the API over some store, two accounts,
// and a way to register a repository and a git credential for one.
type envHarness struct {
	api        envAPI
	store      api.EnvironmentStore
	repo       func(owner, fullName string) string
	credential func(owner string)
}

func envFakeHarness(t *testing.T) envHarness {
	t.Helper()
	store := &envFakeStore{}
	return envHarness{
		api:   envNew(t, store, nil, nil),
		store: store,
		repo: func(owner, fullName string) string {
			return store.addRepo(uuid.MustParse(owner), fullName).ID.String()
		},
		credential: func(owner string) { store.setCredential(uuid.MustParse(owner)) },
	}
}

func envPath(id string) string { return api.PathEnvironments + "/" + id }

func envJSON(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

// envList returns the environments of owner, through the API.
func (h envHarness) list(t *testing.T, owner string) []api.SandboxEnvironment {
	t.Helper()
	return envDecodeList(t, h.api.call(t, owner, "environments", http.MethodGet, api.PathEnvironments, "", http.StatusOK))
}

// byName returns the environment with the name.
func envByName(t *testing.T, envs []api.SandboxEnvironment, name string) api.SandboxEnvironment {
	t.Helper()
	for _, e := range envs {
		if e.Name == name {
			return e
		}
	}
	t.Fatalf("no environment named %q", name)
	return api.SandboxEnvironment{}
}

func (h envHarness) create(t *testing.T, owner, name string) api.SandboxEnvironment {
	t.Helper()
	list := envDecodeList(t, h.api.call(t, owner, "createEnvironment", http.MethodPost, api.PathEnvironments,
		`{"name":"`+name+`"}`, http.StatusOK))
	return envByName(t, list, name)
}

func (h envHarness) put(t *testing.T, owner, id, body string, status int) *httptest.ResponseRecorder {
	t.Helper()
	return h.api.call(t, owner, "updateEnvironment", http.MethodPut, envPath(id), body, status)
}

func TestEnvironmentFlowAndCompat(t *testing.T) {
	h := envFakeHarness(t)
	repoID := h.repo(envTestOwnerA, "acme/web")
	h.credential(envTestOwnerA)

	// The first list makes `base`: default, every pass flag on, safe off.
	list := h.list(t, envTestOwnerA)
	if len(list) != 1 || list[0].Name != "base" || !list[0].IsDefault || list[0].LatestVersionNumber != 1 {
		t.Fatalf("first list = %+v", list)
	}
	base := list[0]
	if base.SafeForThirdParties || !base.PassGithub || !base.PassSecrets || !base.PassSandboxCredentials || !base.PassAgentsCredentials {
		t.Fatalf("base flags = %+v", base)
	}
	if base.CredentialProfileID != nil || base.ProxyAICredentials || base.SafetyAnsweredAt != nil {
		t.Fatalf("reserved members = %+v", base)
	}
	if len(base.Versions) != 1 || base.Versions[0].SandboxCount != 0 || base.Versions[0].VersionNumber != 1 {
		t.Fatalf("versions = %+v", base.Versions)
	}

	// POST answers 200 with the full list.
	dev := h.create(t, envTestOwnerA, "dev")
	if dev.IsDefault || dev.LatestVersionNumber != 1 || !dev.PassSecrets {
		t.Fatalf("dev = %+v", dev)
	}

	// One variable, one file, one repository: each writes a version.
	devPath := envPath(dev.ID)
	change := envDecodeChange(t, h.api.call(t, envTestOwnerA, "setEnvironmentVar", http.MethodPut,
		devPath+"/vars/API_TOKEN", `{"value":"v1"}`, http.StatusOK))
	if change.VersionNumber != 2 || change.VersionID == "" || change.VersionID == dev.ID {
		t.Fatalf("set var = %+v", change)
	}
	change = envDecodeChange(t, h.api.call(t, envTestOwnerA, "setEnvironmentSecretFile", http.MethodPut,
		devPath+"/secret-files", `{"path":".config/key.json","contents":"{}"}`, http.StatusOK))
	if change.VersionNumber != 3 {
		t.Fatalf("set file = %+v", change)
	}
	change = envDecodeChange(t, h.api.call(t, envTestOwnerA, "addEnvironmentRepo", http.MethodPost,
		devPath+"/repos", `{"repositoryId":"`+repoID+`","baseBranch":"dev"}`, http.StatusOK))
	if change.VersionNumber != 4 {
		t.Fatalf("add repo = %+v", change)
	}
	one := envByName(t, h.list(t, envTestOwnerA), "dev")
	if one.EnvContents != "API_TOKEN=v1\n" && one.EnvContents != "API_TOKEN=v1" {
		t.Fatalf("envContents = %q", one.EnvContents)
	}
	if len(one.SecretFiles) != 1 || one.SecretFiles[0].Path != ".config/key.json" {
		t.Fatalf("secretFiles = %+v", one.SecretFiles)
	}
	if len(one.SelectedRepositories) != 1 || one.SelectedRepositories[0].DatabaseID != repoID ||
		one.SelectedRepositories[0].BaseBranch != "dev" || one.SelectedRepositories[0].SetupRoutineID != nil ||
		one.SelectedRepositories[0].LastUserCommitAt != nil || one.SelectedRepositories[0].ID != nil ||
		one.SelectedRepositories[0].Private != nil || one.SelectedRepositories[0].Permissions != nil {
		t.Fatalf("selectedRepositories = %+v", one.SelectedRepositories)
	}
	if one.LatestVersionNumber != 4 || len(one.Versions) != 4 || one.Versions[0].VersionNumber != 4 {
		t.Fatalf("versions newest first = %+v", one.Versions)
	}

	h.api.call(t, envTestOwnerA, "deleteEnvironmentRepo", http.MethodDelete, devPath+"/repos/"+repoID, "", http.StatusOK)
	h.api.call(t, envTestOwnerA, "deleteEnvironmentSecretFile", http.MethodDelete,
		devPath+"/secret-files?path=.config/key.json", "", http.StatusOK)
	h.api.call(t, envTestOwnerA, "deleteEnvironmentVar", http.MethodDelete, devPath+"/vars/API_TOKEN", "", http.StatusOK)

	// PUT answers {success, environment}.
	updated := envDecodeOne(t, h.put(t, envTestOwnerA, dev.ID, `{"name":"staging","isDefault":true}`, http.StatusOK))
	if updated.Name != "staging" || !updated.IsDefault {
		t.Fatalf("updated = %+v", updated)
	}
	if byName := envByName(t, h.list(t, envTestOwnerA), "base"); byName.IsDefault {
		t.Fatal("base is still the default")
	}

	// /secrets and POST /repos work on the default environment (staging now).
	secrets := envDecodeSecrets(t, h.api.call(t, envTestOwnerA, "secrets", http.MethodGet, api.PathSecrets, "", http.StatusOK))
	if secrets.SubenvironmentID != dev.ID || secrets.Type != api.TypeSecretsInfo {
		t.Fatalf("secrets = %+v", secrets)
	}
	posted := envDecodeSecrets(t, h.api.call(t, envTestOwnerA, "updateSecrets", http.MethodPost, api.PathSecrets,
		`{"envContents":"A=1\n","secretFiles":[{"path":"a.txt","contents":"x"}]}`, http.StatusOK))
	if posted.Pushed != nil || posted.Type != api.TypeSecretsUpdated { // no pusher: not known, not 0 and 0
		t.Fatalf("posted = %+v", posted)
	}
	h.api.call(t, envTestOwnerA, "selectRepo", http.MethodPost, api.PathSelectRepo, `{"repositoryId":"`+repoID+`"}`, http.StatusOK)

	// Delete a non-default environment; the deleted one is gone from the list.
	h.api.call(t, envTestOwnerA, "deleteEnvironment", http.MethodDelete, envPath(base.ID), "", http.StatusOK)
	if list := h.list(t, envTestOwnerA); len(list) != 1 || list[0].Name != "staging" {
		t.Fatalf("list after delete = %+v", list)
	}
}

// TestEnvironmentRefusals is every refusal of the brief, with its status and code.
func TestEnvironmentRefusals(t *testing.T) {
	h := envFakeHarness(t)
	repoID := h.repo(envTestOwnerA, "acme/web")
	base := h.list(t, envTestOwnerA)[0]
	dev := h.create(t, envTestOwnerA, "dev")
	unknown := uuid.NewV7().String()

	cases := []struct {
		name      string
		operation string
		method    string
		target    string
		body      string
		status    int
		code      string
	}{
		{"profile id given", "updateEnvironment", http.MethodPut, envPath(dev.ID), `{"credentialProfileId":"prof_1"}`, 404, "credential_profile_not_found"},
		{"profile id empty string", "updateEnvironment", http.MethodPut, envPath(dev.ID), `{"credentialProfileId":""}`, 404, "credential_profile_not_found"},
		{"profile id of the wrong type", "updateEnvironment", http.MethodPut, envPath(dev.ID), `{"credentialProfileId":5}`, 400, "invalid_json"},
		{"proxy true", "updateEnvironment", http.MethodPut, envPath(dev.ID), `{"proxyAiCredentials":true}`, 400, "ai_proxy_off"},
		{"proxy null", "updateEnvironment", http.MethodPut, envPath(dev.ID), `{"proxyAiCredentials":null}`, 400, "invalid_json"},
		{"access given", "updateEnvironment", http.MethodPut, envPath(dev.ID), `{"access":{"restricted":false}}`, 400, "invalid_access"},
		{"access null", "updateEnvironment", http.MethodPut, envPath(dev.ID), `{"access":null}`, 400, "invalid_access"},
		{"access of the wrong type", "updateEnvironment", http.MethodPut, envPath(dev.ID), `{"access":[]}`, 400, "invalid_json"},
		{"access without restricted", "updateEnvironment", http.MethodPut, envPath(dev.ID), `{"access":{}}`, 400, "invalid_access"},
		{"access unknown member", "updateEnvironment", http.MethodPut, envPath(dev.ID), `{"access":{"restricted":true,"emails":[]}}`, 400, "invalid_json"},
		{"access members of the wrong type", "updateEnvironment", http.MethodPut, envPath(dev.ID), `{"access":{"restricted":true,"members":"x"}}`, 400, "invalid_json"},
		{"access member that is no id", "updateEnvironment", http.MethodPut, envPath(dev.ID), `{"access":{"restricted":true,"members":["x"]}}`, 400, "invalid_access"},
		{"access on a personal create", "createEnvironment", http.MethodPost, api.PathEnvironments, `{"name":"private","access":{"restricted":true}}`, 400, "invalid_access"},
		{"name taken on PUT", "updateEnvironment", http.MethodPut, envPath(dev.ID), `{"name":"base"}`, 400, "invalid_name"},
		{"name bad", "updateEnvironment", http.MethodPut, envPath(dev.ID), `{"name":"a b"}`, 400, "invalid_name"},
		{"unset the default", "updateEnvironment", http.MethodPut, envPath(base.ID), `{"isDefault":false}`, 400, "invalid_environment"},
		{"unknown member", "updateEnvironment", http.MethodPut, envPath(dev.ID), `{"safeForThirdParty":true}`, 400, "invalid_json"},
		{"echoed GET answer", "updateEnvironment", http.MethodPut, envPath(dev.ID), `{"id":"x","name":"dev","versions":[]}`, 400, "invalid_json"},
		{"unknown repository in list", "updateEnvironment", http.MethodPut, envPath(dev.ID), `{"repositories":[{"repositoryId":"` + unknown + `"}]}`, 404, "not_found"},
		{"malformed repository id in list", "updateEnvironment", http.MethodPut, envPath(dev.ID), `{"repositories":[{"repositoryId":"repo_org_1"}]}`, 404, "not_found"},
		{"same repository twice", "updateEnvironment", http.MethodPut, envPath(dev.ID), `{"repositories":[{"repositoryId":"` + repoID + `"},{"repositoryId":"` + repoID + `"}]}`, 400, "invalid_environment"},
		{"bad dotenv", "updateEnvironment", http.MethodPut, envPath(dev.ID), `{"envContents":"not an assignment"}`, 400, "invalid_environment"},
		{"unknown environment", "updateEnvironment", http.MethodPut, envPath(unknown), `{}`, 404, "not_found"},
		{"malformed environment id", "updateEnvironment", http.MethodPut, envPath("nope"), `{}`, 404, "not_found"},
		{"empty body", "updateEnvironment", http.MethodPut, envPath(dev.ID), ``, 400, "invalid_json"},
		{"body is an array", "updateEnvironment", http.MethodPut, envPath(dev.ID), `[]`, 400, "invalid_json"},

		{"create name taken", "createEnvironment", http.MethodPost, api.PathEnvironments, `{"name":"dev"}`, 409, "conflict"},
		{"create name taken: base", "createEnvironment", http.MethodPost, api.PathEnvironments, `{"name":"base"}`, 409, "conflict"},
		{"create name too long", "createEnvironment", http.MethodPost, api.PathEnvironments, `{"name":"` + strings.Repeat("a", 65) + `"}`, 400, "invalid_name"},
		{"create name missing", "createEnvironment", http.MethodPost, api.PathEnvironments, `{}`, 400, "invalid_name"},
		{"create unknown member", "createEnvironment", http.MethodPost, api.PathEnvironments, `{"name":"x","isDefault":true}`, 400, "invalid_json"},

		{"delete the default", "deleteEnvironment", http.MethodDelete, envPath(base.ID), "", 409, "is_default"},
		{"delete unknown", "deleteEnvironment", http.MethodDelete, envPath(unknown), "", 404, "not_found"},

		{"var key bad on set", "setEnvironmentVar", http.MethodPut, envPath(dev.ID) + "/vars/1BAD", `{"value":"x"}`, 400, "invalid_environment"},
		{"var value missing", "setEnvironmentVar", http.MethodPut, envPath(dev.ID) + "/vars/OK", `{}`, 400, "invalid_json"},
		{"var value not a string", "setEnvironmentVar", http.MethodPut, envPath(dev.ID) + "/vars/OK", `{"value":5}`, 400, "invalid_json"},
		{"var value with NUL", "setEnvironmentVar", http.MethodPut, envPath(dev.ID) + "/vars/OK", `{"value":"a\u0000b"}`, 400, "invalid_environment"},
		{"var unknown environment", "setEnvironmentVar", http.MethodPut, envPath(unknown) + "/vars/OK", `{"value":"x"}`, 404, "not_found"},
		{"var delete unknown", "deleteEnvironmentVar", http.MethodDelete, envPath(dev.ID) + "/vars/NOPE", "", 404, "not_found"},
		{"var delete bad key", "deleteEnvironmentVar", http.MethodDelete, envPath(dev.ID) + "/vars/1BAD", "", 404, "not_found"},

		{"file escapes home", "setEnvironmentSecretFile", http.MethodPut, envPath(dev.ID) + "/secret-files", `{"path":"../x","contents":"y"}`, 400, "invalid_environment"},
		{"file missing contents", "setEnvironmentSecretFile", http.MethodPut, envPath(dev.ID) + "/secret-files", `{"path":"x"}`, 400, "invalid_json"},
		{"file unknown environment", "setEnvironmentSecretFile", http.MethodPut, envPath(unknown) + "/secret-files", `{"path":"x","contents":"y"}`, 404, "not_found"},
		{"file delete without path", "deleteEnvironmentSecretFile", http.MethodDelete, envPath(dev.ID) + "/secret-files", "", 400, "invalid_query"},
		{"file delete unknown", "deleteEnvironmentSecretFile", http.MethodDelete, envPath(dev.ID) + "/secret-files?path=nope", "", 404, "not_found"},

		{"repo unknown", "addEnvironmentRepo", http.MethodPost, envPath(dev.ID) + "/repos", `{"repositoryId":"` + unknown + `"}`, 404, "not_found"},
		{"repo malformed id", "addEnvironmentRepo", http.MethodPost, envPath(dev.ID) + "/repos", `{"repositoryId":"x"}`, 404, "not_found"},
		{"repo bad branch", "addEnvironmentRepo", http.MethodPost, envPath(dev.ID) + "/repos", `{"repositoryId":"` + repoID + `","baseBranch":"-x"}`, 400, "invalid_environment"},
		{"repo missing id", "addEnvironmentRepo", http.MethodPost, envPath(dev.ID) + "/repos", `{}`, 400, "invalid_json"},
		{"repo unknown environment", "addEnvironmentRepo", http.MethodPost, envPath(unknown) + "/repos", `{"repositoryId":"` + repoID + `"}`, 404, "not_found"},
		{"repo delete not selected", "deleteEnvironmentRepo", http.MethodDelete, envPath(dev.ID) + "/repos/" + repoID, "", 404, "not_found"},
		{"repo delete malformed", "deleteEnvironmentRepo", http.MethodDelete, envPath(dev.ID) + "/repos/x", "", 404, "not_found"},

		{"secrets envContents null", "updateSecrets", http.MethodPost, api.PathSecrets, `{"envContents":null}`, 400, "invalid_json"},
		{"secrets files wrong type", "updateSecrets", http.MethodPost, api.PathSecrets, `{"secretFiles":"x"}`, 400, "invalid_json"},
		{"secrets file path escapes", "updateSecrets", http.MethodPost, api.PathSecrets, `{"secretFiles":[{"path":"/abs","contents":"y"}]}`, 400, "invalid_environment"},
		{"secrets empty body", "updateSecrets", http.MethodPost, api.PathSecrets, ``, 400, "invalid_json"},

		{"select repo without credential", "selectRepo", http.MethodPost, api.PathSelectRepo, `{"repositoryId":"` + repoID + `"}`, 409, "conflict"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			recorder := h.api.call(t, envTestOwnerA, c.operation, c.method, c.target, c.body, c.status)
			envWantCode(t, recorder, c.code)
		})
	}

	// With a credential the same selection works; an unknown repository is a 404.
	h.credential(envTestOwnerA)
	h.api.call(t, envTestOwnerA, "selectRepo", http.MethodPost, api.PathSelectRepo, `{"repositoryId":"`+repoID+`"}`, http.StatusOK)
	envWantCode(t, h.api.call(t, envTestOwnerA, "selectRepo", http.MethodPost, api.PathSelectRepo,
		`{"repositoryId":"`+unknown+`"}`, http.StatusNotFound), "not_found")

	// credentialProfileId: null, and proxyAiCredentials: false, are accepted.
	h.put(t, envTestOwnerA, dev.ID, `{"credentialProfileId":null,"proxyAiCredentials":false}`, http.StatusOK)

	// The only environment left cannot be deleted either.
	h.api.call(t, envTestOwnerA, "deleteEnvironment", http.MethodDelete, envPath(dev.ID), "", http.StatusOK)
	envWantCode(t, h.api.call(t, envTestOwnerA, "deleteEnvironment", http.MethodDelete, envPath(base.ID), "", http.StatusConflict), "is_default")

	// Every route answers 401 without an identity.
	for _, c := range []struct{ operation, method, target string }{
		{"environments", http.MethodGet, api.PathEnvironments},
		{"createEnvironment", http.MethodPost, api.PathEnvironments},
		{"updateEnvironment", http.MethodPut, envPath(base.ID)},
		{"deleteEnvironment", http.MethodDelete, envPath(base.ID)},
		{"setEnvironmentVar", http.MethodPut, envPath(base.ID) + "/vars/A"},
		{"deleteEnvironmentVar", http.MethodDelete, envPath(base.ID) + "/vars/A"},
		{"setEnvironmentSecretFile", http.MethodPut, envPath(base.ID) + "/secret-files"},
		{"deleteEnvironmentSecretFile", http.MethodDelete, envPath(base.ID) + "/secret-files?path=a"},
		{"addEnvironmentRepo", http.MethodPost, envPath(base.ID) + "/repos"},
		{"deleteEnvironmentRepo", http.MethodDelete, envPath(base.ID) + "/repos/" + repoID},
		{"secrets", http.MethodGet, api.PathSecrets},
		{"updateSecrets", http.MethodPost, api.PathSecrets},
		{"selectRepo", http.MethodPost, api.PathSelectRepo},
	} {
		envWantCode(t, h.api.call(t, "", c.operation, c.method, c.target, `{}`, http.StatusUnauthorized), "unauthorized")
	}
}

// updateExpect is what one PUT body leaves behind.
type updateExpect struct {
	name    string
	version int // latestVersionNumber after
	check   func(t *testing.T, e api.SandboxEnvironment)
}

// TestEnvironmentUpdateBodies is the table of PUT bodies: each field alone,
// omitted, null, an empty list, and all together; which write a version.
func TestEnvironmentUpdateBodies(t *testing.T) {
	setup := `{"safeForThirdParties":false,"envContents":"A=1\nB=2\n","secretFiles":[{"path":"f.txt","contents":"c"}],` +
		`"repositories":[{"repositoryId":"%s","baseBranch":"dev","setupScript":"make","setupBlocking":true}]}`

	cases := []struct {
		name string
		body func(repo, other string) string
		want updateExpect
	}{
		{"empty object", func(_, _ string) string { return `{}` }, updateExpect{version: 2, check: func(t *testing.T, e api.SandboxEnvironment) {
			if e.EnvContents != "A=1\nB=2\n" || len(e.SecretFiles) != 1 || len(e.SelectedRepositories) != 1 {
				t.Fatalf("an empty PUT changed contents: %+v", e)
			}
		}}},
		{"name alone", func(_, _ string) string { return `{"name":"renamed"}` }, updateExpect{name: "renamed", version: 2}},
		{"default alone", func(_, _ string) string { return `{"isDefault":true}` }, updateExpect{version: 2, check: func(t *testing.T, e api.SandboxEnvironment) {
			if !e.IsDefault {
				t.Fatal("not the default")
			}
		}}},
		{"one flag", func(_, _ string) string { return `{"passGithub":false}` }, updateExpect{version: 3, check: func(t *testing.T, e api.SandboxEnvironment) {
			if e.PassGithub || !e.PassSecrets || e.EnvContents != "A=1\nB=2\n" || len(e.SecretFiles) != 1 || len(e.SelectedRepositories) != 1 {
				t.Fatalf("flag alone changed more: %+v", e)
			}
		}}},
		{"same flag value", func(_, _ string) string { return `{"passGithub":true}` }, updateExpect{version: 2}},
		{"safe flag same value: answered, no version", func(_, _ string) string { return `{"safeForThirdParties":false}` }, updateExpect{version: 2, check: func(t *testing.T, e api.SandboxEnvironment) {
			if e.SafetyAnsweredAt == nil {
				t.Fatal("safetyAnsweredAt is not set")
			}
		}}},
		{"safe flag changed", func(_, _ string) string { return `{"safeForThirdParties":true}` }, updateExpect{version: 3, check: func(t *testing.T, e api.SandboxEnvironment) {
			if !e.SafeForThirdParties || e.SafetyAnsweredAt == nil {
				t.Fatalf("safe = %+v", e)
			}
		}}},
		{"envContents alone", func(_, _ string) string { return `{"envContents":"C=3\n"}` }, updateExpect{version: 3, check: func(t *testing.T, e api.SandboxEnvironment) {
			if e.EnvContents != "C=3\n" || len(e.SecretFiles) != 1 || len(e.SelectedRepositories) != 1 {
				t.Fatalf("envContents alone changed more: %+v", e)
			}
		}}},
		{"envContents same", func(_, _ string) string { return `{"envContents":"A=1\nB=2\n"}` }, updateExpect{version: 2}},
		{"envContents empty string", func(_, _ string) string { return `{"envContents":""}` }, updateExpect{version: 3, check: func(t *testing.T, e api.SandboxEnvironment) {
			if e.EnvContents != "" {
				t.Fatalf("envContents = %q", e.EnvContents)
			}
		}}},
		{"secretFiles replaces the list", func(_, _ string) string { return `{"secretFiles":[{"path":"g.txt","contents":"d"}]}` }, updateExpect{version: 3, check: func(t *testing.T, e api.SandboxEnvironment) {
			if len(e.SecretFiles) != 1 || e.SecretFiles[0].Path != "g.txt" || e.EnvContents != "A=1\nB=2\n" {
				t.Fatalf("secretFiles = %+v", e.SecretFiles)
			}
		}}},
		{"secretFiles empty list", func(_, _ string) string { return `{"secretFiles":[]}` }, updateExpect{version: 3, check: func(t *testing.T, e api.SandboxEnvironment) {
			if len(e.SecretFiles) != 0 || e.SecretFiles == nil {
				t.Fatalf("secretFiles = %#v", e.SecretFiles)
			}
		}}},
		{"repositories replaces the list", func(_, other string) string {
			return `{"repositories":[{"repositoryId":"` + other + `","setupScript":"s"}]}`
		}, updateExpect{version: 3, check: func(t *testing.T, e api.SandboxEnvironment) {
			if len(e.SelectedRepositories) != 1 || e.SelectedRepositories[0].FullName != "acme/api" ||
				e.SelectedRepositories[0].BaseBranch != "main" || e.SelectedRepositories[0].SetupScript != "s" {
				t.Fatalf("repositories = %+v", e.SelectedRepositories)
			}
		}}},
		{"repositories empty list", func(_, _ string) string { return `{"repositories":[]}` }, updateExpect{version: 3, check: func(t *testing.T, e api.SandboxEnvironment) {
			if len(e.SelectedRepositories) != 0 {
				t.Fatalf("repositories = %+v", e.SelectedRepositories)
			}
		}}},
		{"repositories same", func(repo, _ string) string {
			return `{"repositories":[{"repositoryId":"` + repo + `","baseBranch":"dev","setupScript":"make","setupBlocking":true}]}`
		}, updateExpect{version: 2}},
		{"all together", func(repo, _ string) string {
			return `{"name":"all","isDefault":true,"safeForThirdParties":true,"passGithub":false,"passSecrets":false,` +
				`"passSandboxCredentials":false,"passAgentsCredentials":false,"credentialProfileId":null,"proxyAiCredentials":false,` +
				`"envContents":"Z=9\n","secretFiles":[],"repositories":[{"repositoryId":"` + repo + `"}]}`
		}, updateExpect{name: "all", version: 3, check: func(t *testing.T, e api.SandboxEnvironment) {
			if !e.IsDefault || !e.SafeForThirdParties || e.PassGithub || e.PassSecrets || e.PassSandboxCredentials ||
				e.PassAgentsCredentials || e.EnvContents != "Z=9\n" || len(e.SecretFiles) != 0 ||
				len(e.SelectedRepositories) != 1 || e.SelectedRepositories[0].BaseBranch != "main" {
				t.Fatalf("all = %+v", e)
			}
		}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := envFakeHarness(t)
			repo := h.repo(envTestOwnerA, "acme/web")
			other := h.repo(envTestOwnerA, "acme/api")
			dev := h.create(t, envTestOwnerA, "dev")
			h.put(t, envTestOwnerA, dev.ID, fmt.Sprintf(setup, repo), http.StatusOK)
			before := envByName(t, h.list(t, envTestOwnerA), "dev")
			if before.LatestVersionNumber != 2 {
				t.Fatalf("setup wrote %d versions", before.LatestVersionNumber)
			}
			got := envDecodeOne(t, h.put(t, envTestOwnerA, dev.ID, c.body(repo, other), http.StatusOK))
			if want := cmpName(c.want.name, "dev"); got.Name != want {
				t.Fatalf("name = %q, want %q", got.Name, want)
			}
			if got.LatestVersionNumber != c.want.version || len(got.Versions) != c.want.version {
				t.Fatalf("version = %d with %d listed, want %d", got.LatestVersionNumber, len(got.Versions), c.want.version)
			}
			if c.want.check != nil {
				c.want.check(t, got)
			}
			// What the PUT answered is what the list holds.
			if again := envByName(t, h.list(t, envTestOwnerA), got.Name); again.LatestVersionID != got.LatestVersionID {
				t.Fatalf("answer and list disagree: %s vs %s", got.LatestVersionID, again.LatestVersionID)
			}
		})
	}
}

func cmpName(name, fallback string) string {
	if name != "" {
		return name
	}
	return fallback
}

// envScenarioAtomicUpdate: a PUT with a valid rename and invalid contents (or a
// taken name with valid contents, or the default made non-default together with
// a rename) changes nothing: not the name, not the default, not the versions.
func envScenarioAtomicUpdate(t *testing.T, h envHarness, owner string) {
	t.Helper()
	base := h.list(t, owner)[0]
	dev := h.create(t, owner, "dev")
	h.put(t, owner, dev.ID, `{"envContents":"KEEP=1\n"}`, http.StatusOK)

	snapshot := func() string { return envJSON(t, h.list(t, owner)) }
	before := snapshot()

	for name, body := range map[string]string{
		"rename and bad contents":      `{"name":"renamed","isDefault":true,"envContents":"not an assignment"}`,
		"rename and bad file path":     `{"name":"renamed","secretFiles":[{"path":"../x","contents":"c"}]}`,
		"taken name and good contents": `{"name":"base","envContents":"CHANGED=1\n"}`,
		"default and taken name":       `{"isDefault":true,"name":"base"}`,
		"safe answer and bad contents": `{"safeForThirdParties":true,"envContents":"not an assignment"}`,
	} {
		t.Run(name, func(t *testing.T) {
			h.put(t, owner, dev.ID, body, http.StatusBadRequest)
			if after := snapshot(); after != before {
				t.Fatal("a refused PUT changed the environments")
			}
		})
	}
	t.Run("unset the default together with a rename", func(t *testing.T) {
		h.put(t, owner, base.ID, `{"name":"renamed","isDefault":false}`, http.StatusBadRequest)
		if after := snapshot(); after != before {
			t.Fatal("a refused PUT changed the environments")
		}
	})
	t.Run("unknown repository together with a rename", func(t *testing.T) {
		h.put(t, owner, dev.ID, `{"name":"renamed","repositories":[{"repositoryId":"`+uuid.NewV7().String()+`"}]}`, http.StatusNotFound)
		if after := snapshot(); after != before {
			t.Fatal("a refused PUT changed the environments")
		}
	})
}

func TestEnvironmentAtomicUpdate(t *testing.T) {
	envScenarioAtomicUpdate(t, envFakeHarness(t), envTestOwnerA)
}

// envScenarioForeignOwner: every operation on an environment of another account
// answers as it does for an unknown id, and nothing changes.
func envScenarioForeignOwner(t *testing.T, h envHarness, a, b string) {
	t.Helper()
	repoA := h.repo(a, "acme/web")
	repoB := h.repo(b, "other/web")
	h.credential(a)
	envA := h.create(t, a, "dev")
	h.put(t, a, envA.ID, `{"envContents":"SECRET=`+envPlantedVar+`\n"}`, http.StatusOK)
	h.api.call(t, a, "addEnvironmentRepo", http.MethodPost, envPath(envA.ID)+"/repos", `{"repositoryId":"`+repoA+`"}`, http.StatusOK)
	h.api.call(t, a, "setEnvironmentSecretFile", http.MethodPut, envPath(envA.ID)+"/secret-files", `{"path":"f","contents":"c"}`, http.StatusOK)
	before := envJSON(t, h.list(t, a))
	unknown := uuid.NewV7().String()

	type op struct {
		operation, method, suffix, body string
	}
	ops := []op{
		{"updateEnvironment", http.MethodPut, "", `{"name":"x","envContents":"A=1"}`},
		{"deleteEnvironment", http.MethodDelete, "", ""},
		{"setEnvironmentVar", http.MethodPut, "/vars/SECRET", `{"value":"x"}`},
		{"deleteEnvironmentVar", http.MethodDelete, "/vars/SECRET", ""},
		{"setEnvironmentSecretFile", http.MethodPut, "/secret-files", `{"path":"f","contents":"x"}`},
		{"deleteEnvironmentSecretFile", http.MethodDelete, "/secret-files?path=f", ""},
		{"addEnvironmentRepo", http.MethodPost, "/repos", `{"repositoryId":"` + repoB + `"}`},
		{"deleteEnvironmentRepo", http.MethodDelete, "/repos/" + repoA, ""},
	}
	for _, o := range ops {
		t.Run(o.operation, func(t *testing.T) {
			foreign := h.api.call(t, b, o.operation, o.method, envPath(envA.ID)+o.suffix, o.body, http.StatusNotFound)
			missing := h.api.call(t, b, o.operation, o.method, envPath(unknown)+o.suffix, o.body, http.StatusNotFound)
			if f, m := envErrorShape(t, foreign), envErrorShape(t, missing); f != m {
				t.Fatalf("a foreign environment answers %s, an unknown one %s", f, m)
			}
			if bytes.Contains(foreign.Body.Bytes(), []byte(envPlantedVar)) {
				t.Fatal("the answer leaks a content")
			}
		})
	}
	// B using A's repository id: the same 404 as an unknown repository.
	bEnv := h.create(t, b, "mine")
	foreign := h.api.call(t, b, "addEnvironmentRepo", http.MethodPost, envPath(bEnv.ID)+"/repos", `{"repositoryId":"`+repoA+`"}`, http.StatusNotFound)
	missing := h.api.call(t, b, "addEnvironmentRepo", http.MethodPost, envPath(bEnv.ID)+"/repos", `{"repositoryId":"`+unknown+`"}`, http.StatusNotFound)
	if envErrorShape(t, foreign) != envErrorShape(t, missing) {
		t.Fatal("a foreign repository answers differently from an unknown one")
	}
	h.put(t, b, bEnv.ID, `{"repositories":[{"repositoryId":"`+repoA+`"}]}`, http.StatusNotFound)

	if after := envJSON(t, h.list(t, a)); after != before {
		t.Fatal("another account changed an environment")
	}
	// B's list holds only B's environments.
	for _, e := range h.list(t, b) {
		if e.ID == envA.ID || strings.Contains(envJSON(t, e), envPlantedVar) {
			t.Fatal("B's list holds A's environment")
		}
	}
}

// envErrorShape is an error answer without its request id.
func envErrorShape(t *testing.T, recorder *httptest.ResponseRecorder) string {
	t.Helper()
	var out struct {
		Status  int    `json:"status"`
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%d %s %q", out.Status, out.Code, out.Message)
}

func TestEnvironmentForeignOwner(t *testing.T) {
	envScenarioForeignOwner(t, envFakeHarness(t), envTestOwnerA, envTestOwnerB)
}

// TestEnvironmentItems: the single-item changes keep everything else, and a
// change that differs from nothing still writes a version.
func TestEnvironmentItems(t *testing.T) {
	h := envFakeHarness(t)
	repo := h.repo(envTestOwnerA, "acme/web")
	dev := h.create(t, envTestOwnerA, "dev")
	p := envPath(dev.ID)
	h.put(t, envTestOwnerA, dev.ID, `{"envContents":"# keep me\nA=1 # inline\nexport B=2\n","repositories":[{"repositoryId":"`+
		repo+`","baseBranch":"x","setupScript":"make"}]}`, http.StatusOK)

	// A variable replaces its value and leaves the comments and the others alone.
	h.api.call(t, envTestOwnerA, "setEnvironmentVar", http.MethodPut, p+"/vars/A", `{"value":"new value"}`, http.StatusOK)
	h.api.call(t, envTestOwnerA, "setEnvironmentVar", http.MethodPut, p+"/vars/C", `{"value":"3"}`, http.StatusOK)
	got := envByName(t, h.list(t, envTestOwnerA), "dev")
	if !strings.Contains(got.EnvContents, "# keep me") || !strings.Contains(got.EnvContents, "export B=2") ||
		!strings.Contains(got.EnvContents, "A=new value") || !strings.Contains(got.EnvContents, "C=3") {
		t.Fatalf("envContents = %q", got.EnvContents)
	}
	// The same value again still writes a version.
	before := got.LatestVersionNumber
	again := envDecodeChange(t, h.api.call(t, envTestOwnerA, "setEnvironmentVar", http.MethodPut, p+"/vars/C", `{"value":"3"}`, http.StatusOK))
	if again.VersionNumber != before+1 {
		t.Fatalf("version = %d, want %d", again.VersionNumber, before+1)
	}
	h.api.call(t, envTestOwnerA, "deleteEnvironmentVar", http.MethodDelete, p+"/vars/B", "", http.StatusOK)
	if got = envByName(t, h.list(t, envTestOwnerA), "dev"); strings.Contains(got.EnvContents, "B=2") || !strings.Contains(got.EnvContents, "# keep me") {
		t.Fatalf("envContents = %q", got.EnvContents)
	}

	// A file at the same cleaned path is replaced, not added.
	h.api.call(t, envTestOwnerA, "setEnvironmentSecretFile", http.MethodPut, p+"/secret-files", `{"path":"a/b.txt","contents":"one"}`, http.StatusOK)
	h.api.call(t, envTestOwnerA, "setEnvironmentSecretFile", http.MethodPut, p+"/secret-files", `{"path":"a/./b.txt","contents":"two"}`, http.StatusOK)
	if got = envByName(t, h.list(t, envTestOwnerA), "dev"); len(got.SecretFiles) != 1 || got.SecretFiles[0].Contents != "two" {
		t.Fatalf("secretFiles = %+v", got.SecretFiles)
	}
	// A file inside another is refused by the rules of the configuration.
	envWantCode(t, h.api.call(t, envTestOwnerA, "setEnvironmentSecretFile", http.MethodPut, p+"/secret-files",
		`{"path":"a/b.txt/c","contents":"x"}`, http.StatusBadRequest), "invalid_environment")
	h.api.call(t, envTestOwnerA, "deleteEnvironmentSecretFile", http.MethodDelete, p+"/secret-files?path=a/b.txt", "", http.StatusOK)

	// Selecting an already selected repository updates its branch and keeps its script.
	h.api.call(t, envTestOwnerA, "addEnvironmentRepo", http.MethodPost, p+"/repos", `{"repositoryId":"`+repo+`","baseBranch":"release"}`, http.StatusOK)
	got = envByName(t, h.list(t, envTestOwnerA), "dev")
	if len(got.SelectedRepositories) != 1 || got.SelectedRepositories[0].BaseBranch != "release" || got.SelectedRepositories[0].SetupScript != "make" {
		t.Fatalf("selectedRepositories = %+v", got.SelectedRepositories)
	}
	// Left out, the branch is main.
	h.api.call(t, envTestOwnerA, "addEnvironmentRepo", http.MethodPost, p+"/repos", `{"repositoryId":"`+repo+`"}`, http.StatusOK)
	if got = envByName(t, h.list(t, envTestOwnerA), "dev"); got.SelectedRepositories[0].BaseBranch != "main" {
		t.Fatalf("branch = %q", got.SelectedRepositories[0].BaseBranch)
	}
	h.api.call(t, envTestOwnerA, "deleteEnvironmentRepo", http.MethodDelete, p+"/repos/"+repo, "", http.StatusOK)
	if got = envByName(t, h.list(t, envTestOwnerA), "dev"); len(got.SelectedRepositories) != 0 {
		t.Fatalf("selectedRepositories = %+v", got.SelectedRepositories)
	}
}

// TestEnvironmentSecretsAndRepos: /secrets and POST /repos on the default
// environment: `base` is made when there is none, POST /secrets is a full
// replacement, the push runs after the commit and cannot fail the answer.
func TestEnvironmentSecretsAndRepos(t *testing.T) {
	store := &envFakeStore{}
	pusher := &envFakePusher{result: api.SecretsPushResult{Known: true, Updated: 2, Failed: 1}}
	a := envNew(t, store, nil, pusher)
	owner := uuid.MustParse(envTestOwnerA)

	// Nothing exists yet: GET /secrets makes `base`.
	empty := envDecodeSecrets(t, a.call(t, envTestOwnerA, "secrets", http.MethodGet, api.PathSecrets, "", http.StatusOK))
	if empty.EnvContents != "" || len(empty.SecretFiles) != 0 || empty.SecretFiles == nil || empty.EnvironmentID == "" || empty.SubenvironmentID == "" {
		t.Fatalf("empty secrets = %+v", empty)
	}
	if empty.EnvironmentID == empty.SubenvironmentID {
		t.Fatal("environmentId is the version id, subenvironmentId the environment id")
	}

	// The push sees the committed version.
	pusher.check = func(v db.EnvironmentVersion) {
		if _, _, err := store.EnvironmentVersionConfig(t.Context(), owner, v.ID); err != nil {
			t.Errorf("the push ran before the commit: %v", err)
		}
	}
	posted := envDecodeSecrets(t, a.call(t, envTestOwnerA, "updateSecrets", http.MethodPost, api.PathSecrets,
		`{"envContents":"A=1\n","secretFiles":[{"path":"k","contents":"v"}]}`, http.StatusOK))
	if posted.Pushed == nil || *posted.Pushed != (api.SecretsPushed{Updated: 2, Failed: 1}) || len(pusher.calls) != 1 {
		t.Fatalf("pushed = %+v after %d pushes", posted.Pushed, len(pusher.calls))
	}
	if posted.EnvironmentID == empty.EnvironmentID {
		t.Fatal("a changed POST kept the version")
	}
	if posted.EnvContents != "A=1\n" || len(posted.SecretFiles) != 1 {
		t.Fatalf("posted = %+v", posted)
	}

	// An omitted member is empty: this POST clears the files and keeps nothing.
	cleared := envDecodeSecrets(t, a.call(t, envTestOwnerA, "updateSecrets", http.MethodPost, api.PathSecrets, `{"envContents":"B=2\n"}`, http.StatusOK))
	if cleared.EnvContents != "B=2\n" || len(cleared.SecretFiles) != 0 {
		t.Fatalf("cleared = %+v", cleared)
	}
	wiped := envDecodeSecrets(t, a.call(t, envTestOwnerA, "updateSecrets", http.MethodPost, api.PathSecrets, `{}`, http.StatusOK))
	if wiped.EnvContents != "" || len(wiped.SecretFiles) != 0 {
		t.Fatalf("wiped = %+v", wiped)
	}
	// The same POST again changes nothing: the version stays.
	same := envDecodeSecrets(t, a.call(t, envTestOwnerA, "updateSecrets", http.MethodPost, api.PathSecrets, `{}`, http.StatusOK))
	if same.EnvironmentID != wiped.EnvironmentID {
		t.Fatal("an unchanged POST wrote a version")
	}

	// Flags and repositories of the default environment stay.
	repo := store.addRepo(owner, "acme/web")
	store.setCredential(owner)
	a.call(t, envTestOwnerA, "selectRepo", http.MethodPost, api.PathSelectRepo, `{"repositoryId":"`+repo.ID.String()+`","baseBranch":"dev"}`, http.StatusOK)
	a.call(t, envTestOwnerA, "updateSecrets", http.MethodPost, api.PathSecrets, `{"envContents":"C=3\n"}`, http.StatusOK)
	selected := envDecodeSelected(t, a.call(t, envTestOwnerA, "selectRepo", http.MethodPost, api.PathSelectRepo, `{"repositoryId":"`+repo.ID.String()+`","baseBranch":"dev"}`, http.StatusOK))
	if len(selected.SelectedRepositories) != 1 || selected.SelectedRepositories[0].BaseBranch != "dev" || selected.Type != api.TypeReposUpdated || !selected.Success {
		t.Fatalf("selected = %+v", selected)
	}
	if got := envDecodeSecrets(t, a.call(t, envTestOwnerA, "secrets", http.MethodGet, api.PathSecrets, "", http.StatusOK)); got.EnvContents != "C=3\n" {
		t.Fatalf("secrets = %+v", got)
	}
}

func envDecodeSelected(t *testing.T, recorder *httptest.ResponseRecorder) api.RepositorySelectionResponse {
	t.Helper()
	var out api.RepositorySelectionResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestEnvironmentSandboxCountsAndVersionsBound(t *testing.T) {
	store := &envFakeStore{}
	usage := envFakeUsage{counts: map[uuid.UUID]int{}}
	a := envNew(t, store, usage, nil)
	h := envHarness{api: a, store: store}

	dev := h.create(t, envTestOwnerA, "dev")
	first := dev.Versions[0].ID
	usage.counts[uuid.MustParse(first)] = 3
	for i := range 104 {
		a.call(t, envTestOwnerA, "setEnvironmentVar", http.MethodPut, envPath(dev.ID)+"/vars/V", fmt.Sprintf(`{"value":"%d"}`, i), http.StatusOK)
	}
	got := envByName(t, h.list(t, envTestOwnerA), "dev")
	if got.LatestVersionNumber != 105 || len(got.Versions) != api.MaxEnvironmentVersionsListed {
		t.Fatalf("latest = %d with %d versions listed", got.LatestVersionNumber, len(got.Versions))
	}
	if got.Versions[0].VersionNumber != 105 || got.Versions[len(got.Versions)-1].VersionNumber != 6 {
		t.Fatalf("versions %d..%d, want newest first 105..6", got.Versions[0].VersionNumber, got.Versions[len(got.Versions)-1].VersionNumber)
	}

	// The count of a version that is listed comes from the usage.
	small := h.create(t, envTestOwnerA, "small")
	usage.counts[uuid.MustParse(small.Versions[0].ID)] = 7
	if got := envByName(t, h.list(t, envTestOwnerA), "small"); got.Versions[0].SandboxCount != 7 {
		t.Fatalf("sandboxCount = %d", got.Versions[0].SandboxCount)
	}
}

// envScenarioPlantedValues: the audit records name the environment, the version
// number and the kind of change; for a variable its name; and the planted values
// are in no log line, nor in an error answer.
func envScenarioPlantedValues(t *testing.T, h envHarness, owner string) {
	t.Helper()
	repo := h.repo(owner, "acme/web")
	dev := h.create(t, owner, "dev")
	p := envPath(dev.ID)
	planted := []string{envPlantedVar, envPlantedFile, envPlantedScript}

	var answers []*httptest.ResponseRecorder
	body := `{"envContents":"SECRET=` + envPlantedVar + `\n","secretFiles":[{"path":"k.json","contents":"` + envPlantedFile + `"}],` +
		`"repositories":[{"repositoryId":"` + repo + `","setupScript":"echo ` + envPlantedScript + `"}]}`
	owned := h.put(t, owner, dev.ID, body, http.StatusOK)
	h.api.call(t, owner, "setEnvironmentVar", http.MethodPut, p+"/vars/OTHER", `{"value":"`+envPlantedVar+`2"}`, http.StatusOK)

	// Every refusal, each with the planted values in the body.
	refused := []struct {
		operation, method, target, body string
		status                          int
	}{
		{"updateEnvironment", http.MethodPut, p, `{"envContents":"` + envPlantedVar + ` not an assignment"}`, 400},
		{"updateEnvironment", http.MethodPut, p, `{"envContents":5,"secretFiles":[{"path":"a","contents":"` + envPlantedFile + `"}]}`, 400},
		{"updateEnvironment", http.MethodPut, p, `{"secretFiles":[{"path":"../` + envPlantedFile + `","contents":"` + envPlantedFile + `"}]}`, 400},
		{"updateEnvironment", http.MethodPut, p, `{"secretFiles":[{"path":"a","contents":5}],"envContents":"A=` + envPlantedVar + `"}`, 400},
		{"updateEnvironment", http.MethodPut, p, `{"repositories":[{"repositoryId":"` + repo + `","baseBranch":7,"setupScript":"` + envPlantedScript + `"}]}`, 400},
		{"updateEnvironment", http.MethodPut, p, `{"repositories":[{"repositoryId":"` + repo + `","baseBranch":"-` + envPlantedScript + `","setupScript":"` + envPlantedScript + `"}]}`, 400},
		{"updateEnvironment", http.MethodPut, p, `{"repositories":[{"repositoryId":"` + uuid.NewV7().String() + `","setupScript":"` + envPlantedScript + `"}]}`, 404},
		{"updateEnvironment", http.MethodPut, p, `{"unknownMember":"` + envPlantedVar + `"}`, 400},
		{"updateEnvironment", http.MethodPut, p, `{"envContents":"` + envPlantedVar, 400},
		{"updateEnvironment", http.MethodPut, p, `{"envContents":"` + envPlantedVar + `","envContents":"x"}`, 400},
		{"updateEnvironment", http.MethodPut, p, `{"credentialProfileId":"` + envPlantedVar + `"}`, 404},
		{"setEnvironmentVar", http.MethodPut, p + "/vars/1BAD", `{"value":"` + envPlantedVar + `"}`, 400},
		{"setEnvironmentVar", http.MethodPut, p + "/vars/OK", `{"value":["` + envPlantedVar + `"]}`, 400},
		{"setEnvironmentVar", http.MethodPut, p + "/vars/OK", `{"value":"` + envPlantedVar + `\u0000"}`, 400},
		{"setEnvironmentSecretFile", http.MethodPut, p + "/secret-files", `{"path":"/` + envPlantedFile + `","contents":"` + envPlantedFile + `"}`, 400},
		{"setEnvironmentSecretFile", http.MethodPut, p + "/secret-files", `{"path":"k.json","contents":"` + envPlantedFile, 400},
		{"setEnvironmentSecretFile", http.MethodPut, p + "/secret-files", `{"path":"` + envPlantedFile + `","contents":{"` + envPlantedFile + `":1}}`, 400},
		{"updateSecrets", http.MethodPost, api.PathSecrets, `{"envContents":"` + envPlantedVar + ` x","secretFiles":"` + envPlantedFile + `"}`, 400},
		{"updateSecrets", http.MethodPost, api.PathSecrets, `{"envContents":"` + envPlantedVar + ` not an assignment"}`, 400},
		{"updateSecrets", http.MethodPost, api.PathSecrets, `{"secretFiles":[{"path":"a","contents":"` + envPlantedFile + `"}],"envContents":` + `null}`, 400},
		{"deleteEnvironmentVar", http.MethodDelete, p + "/vars/" + envPlantedVar, "", 404},
		{"deleteEnvironmentSecretFile", http.MethodDelete, p + "/secret-files?path=" + envPlantedFile, "", 404},
	}
	for _, r := range refused {
		answers = append(answers, h.api.call(t, owner, r.operation, r.method, r.target, r.body, r.status))
	}
	h.api.call(t, owner, "deleteEnvironmentVar", http.MethodDelete, p+"/vars/OTHER", "", http.StatusOK)
	h.api.call(t, owner, "updateSecrets", http.MethodPost, api.PathSecrets,
		`{"envContents":"S=`+envPlantedVar+`\n","secretFiles":[{"path":"s","contents":"`+envPlantedFile+`"}]}`, http.StatusOK)

	logs := h.api.logs.String()
	for _, token := range planted {
		for i, answer := range answers {
			if strings.Contains(answer.Body.String(), token) {
				t.Errorf("error answer %d (%s) echoes a planted value", i, refused[i].operation)
			}
		}
		if strings.Contains(logs, token) {
			t.Errorf("the log holds a planted value")
		}
	}
	// Control: the owner's own answer has them.
	for _, token := range planted {
		if !strings.Contains(owned.Body.String(), token) {
			t.Fatalf("control: the owner's answer lacks a planted value")
		}
	}
	// The audit records name the environment, the version number, the kind, and
	// for a variable its name.
	for _, want := range []string{"audit=true", "environment=" + dev.ID, "change=variable.set", "variable=OTHER", "change=variable.delete", "change=secrets.replace", "version="} {
		if !strings.Contains(logs, want) {
			t.Errorf("audit records lack %q:\n%s", want, auditLines(logs))
		}
	}
}

func auditLines(logs string) string {
	var out []string
	for line := range strings.SplitSeq(logs, "\n") {
		if strings.Contains(line, "audit=true") {
			out = append(out, line)
		}
	}
	return strings.Join(out, "\n")
}

func TestEnvironmentPlantedValues(t *testing.T) {
	envScenarioPlantedValues(t, envFakeHarness(t), envTestOwnerA)
}

// TestEnvironmentStoreFailureLogsNoContent: a store error that echoes its input
// (a driver may) reaches neither the answer nor the log.
func TestEnvironmentStoreFailureLogsNoContent(t *testing.T) {
	store := &envFakeStore{}
	a := envNew(t, store, nil, nil)
	h := envHarness{api: a, store: store}
	dev := h.create(t, envTestOwnerA, "dev")
	store.err = fmt.Errorf("connection reset")
	for _, c := range []struct{ operation, method, target, body string }{
		{"environments", http.MethodGet, api.PathEnvironments, ""},
		{"createEnvironment", http.MethodPost, api.PathEnvironments, `{"name":"` + envPlantedVar + `"}`},
		{"updateEnvironment", http.MethodPut, envPath(dev.ID), `{"envContents":"A=` + envPlantedVar + `"}`},
		{"setEnvironmentVar", http.MethodPut, envPath(dev.ID) + "/vars/A", `{"value":"` + envPlantedVar + `"}`},
		{"updateSecrets", http.MethodPost, api.PathSecrets, `{"envContents":"A=` + envPlantedVar + `"}`},
	} {
		recorder := a.call(t, envTestOwnerA, c.operation, c.method, c.target, c.body, http.StatusInternalServerError)
		if strings.Contains(recorder.Body.String(), envPlantedVar) || strings.Contains(recorder.Body.String(), "connection reset") {
			t.Errorf("%s: the answer repeats the store error", c.operation)
		}
	}
	if strings.Contains(a.logs.String(), envPlantedVar) {
		t.Fatal("the log repeats a planted value")
	}
	if !strings.Contains(a.logs.String(), "failed") {
		t.Fatal("the failure was not logged")
	}
}

// TestEnvironmentNoStoreOnEveryRoute walks the registered routes: every one
// answers no-store, to an unauthenticated request, a refused one and a good one,
// so that a route added later cannot forget it.
func TestEnvironmentNoStoreOnEveryRoute(t *testing.T) {
	h := envFakeHarness(t)
	h.credential(envTestOwnerA)
	patterns := api.EnvironmentRoutePatterns()
	if len(patterns) != 14 {
		t.Fatalf("%d routes registered, the walk below knows 14: %v", len(patterns), patterns)
	}
	repo := h.repo(envTestOwnerA, "acme/web")
	dev := h.create(t, envTestOwnerA, "dev")
	h.api.call(t, envTestOwnerA, "setEnvironmentVar", http.MethodPut, envPath(dev.ID)+"/vars/K", `{"value":"v"}`, http.StatusOK)

	fill := func(pattern, environment, key, repository string) (method, target string) {
		method, target, _ = strings.Cut(pattern, " ")
		target = strings.NewReplacer("{environmentId}", environment, "{key}", key, "{repositoryId}", repository).Replace(target)
		return method, target
	}
	walked := 0
	newEnvironment := func() string {
		walked++
		return h.create(t, envTestOwnerA, fmt.Sprintf("walk-%d", walked)).ID
	}
	// goodBody is a body that the route accepts.
	goodBody := func(pattern string) string {
		switch {
		case strings.HasPrefix(pattern, "PUT") && strings.HasSuffix(pattern, "{environmentId}"):
			return `{"envContents":"W=1\n"}`
		case strings.HasSuffix(pattern, "/vars/{key}"):
			return `{"value":"x"}`
		case strings.HasSuffix(pattern, "/secret-files"):
			return `{"path":"p","contents":"c"}`
		case strings.HasSuffix(pattern, "/repos"):
			return `{"repositoryId":"` + repo + `"}`
		case pattern == "POST "+api.PathEnvironments:
			return `{"name":"walked"}`
		case pattern == "POST "+api.PathSecrets:
			return `{"envContents":"W=1\n"}`
		}
		return ""
	}
	for _, pattern := range patterns {
		for _, c := range []struct {
			label, owner, environment, body string
		}{
			{"unauthenticated", "", dev.ID, `{}`},
			{"unknown environment", envTestOwnerB, uuid.NewV7().String(), goodBody(pattern)},
			{"bad body", envTestOwnerA, dev.ID, `not json`},
			{"good", envTestOwnerA, newEnvironment(), goodBody(pattern)},
		} {
			method, target := fill(pattern, c.environment, "K", repo)
			if strings.HasSuffix(pattern, "/secret-files") && method == http.MethodDelete {
				target += "?path=p"
			}
			request := coreCompatRequest(method, target, c.body, c.owner)
			request.Header.Set("Content-Type", "application/json")
			recorder := snapshotCompatServe(h.api.mux, request)
			if got := recorder.Header().Get("Cache-Control"); got != "no-store" {
				t.Errorf("%s (%s) -> %d: Cache-Control = %q", pattern, c.label, recorder.Code, got)
			}
			if recorder.Code == http.StatusMethodNotAllowed || recorder.Header().Get("Content-Type") != "application/json" {
				t.Errorf("%s (%s) did not reach its handler: %d %q", pattern, c.label, recorder.Code, recorder.Header().Get("Content-Type"))
			}
		}
	}
}

// TestEnvironmentBodyLimits: a valid environment at every
// limit of the configuration is accepted, and one byte over its body limit is
// refused; the other routes keep the 1 MiB limit.
func TestEnvironmentBodyLimits(t *testing.T) {
	h := envFakeHarness(t)
	dev := h.create(t, envTestOwnerA, "dev")

	// A body over each limit is a 400 that does not quote it.
	huge := func(n int) string { return strings.Repeat("a", n) }
	over := `{"envContents":"A=` + huge(api.MaxEnvironmentBodyBytes) + `"}`
	envWantCode(t, h.put(t, envTestOwnerA, dev.ID, over, http.StatusBadRequest), "invalid_json")
	envWantCode(t, h.api.call(t, envTestOwnerA, "setEnvironmentSecretFile", http.MethodPut, envPath(dev.ID)+"/secret-files",
		`{"path":"p","contents":"`+huge(api.MaxSecretFileBodyBytes)+`"}`, http.StatusBadRequest), "invalid_json")
	envWantCode(t, h.api.call(t, envTestOwnerA, "updateSecrets", http.MethodPost, api.PathSecrets,
		`{"envContents":"A=`+huge(api.MaxSecretsBodyBytes)+`"}`, http.StatusBadRequest), "invalid_json")
	// The other routes keep 1 MiB.
	envWantCode(t, h.api.call(t, envTestOwnerA, "setEnvironmentVar", http.MethodPut, envPath(dev.ID)+"/vars/A",
		`{"value":"`+huge(api.MaxJSONBodyBytes)+`"}`, http.StatusBadRequest), "invalid_json")
	envWantCode(t, h.api.call(t, envTestOwnerA, "createEnvironment", http.MethodPost, api.PathEnvironments,
		`{"name":"`+huge(api.MaxJSONBodyBytes)+`"}`, http.StatusBadRequest), "invalid_json")

	// A valid configuration at the limits of the configuration: 1 MiB of text for
	// the variables, 2 MiB of files, 20 scripts of 64 KiB. Newlines, quotes and
	// backslashes are written as two bytes each: the body is well past 6 MiB and
	// under its limit.
	repos := make([]string, 0, environments.MaxRepositories)
	for i := range environments.MaxRepositories {
		id := h.repo(envTestOwnerA, fmt.Sprintf("acme/r%02d", i))
		repos = append(repos, `{"repositoryId":"`+id+`","setupScript":"`+strings.Repeat("x\\n", environments.MaxSetupScriptBytes/3)+`"}`)
	}
	var vars strings.Builder
	for i := 0; vars.Len() < 900_000; i++ {
		fmt.Fprintf(&vars, "V%d=%s\\n", i, strings.Repeat("v", 1100))
	}
	files := make([]string, 0, 2)
	for i := range 2 {
		files = append(files, fmt.Sprintf(`{"path":"f%d","contents":"%s"}`, i, strings.Repeat("y\\n", environments.MaxSecretFilesBytes/2/2)))
	}
	whole := `{"envContents":"` + vars.String() + `","secretFiles":[` + strings.Join(files, ",") + `],"repositories":[` + strings.Join(repos, ",") + `]}`
	if len(whole) <= 5<<20 || len(whole) > api.MaxEnvironmentBodyBytes {
		t.Fatalf("the test body is %d bytes", len(whole))
	}
	got := envDecodeOne(t, h.put(t, envTestOwnerA, dev.ID, whole, http.StatusOK))
	if len(got.SelectedRepositories) != environments.MaxRepositories || len(got.EnvContents) < 800_000 {
		t.Fatalf("stored %d repositories, %d bytes of variables", len(got.SelectedRepositories), len(got.EnvContents))
	}
}

// TestEnvironmentListFailureAbortsConnection: a failure while the second
// environment is opened, after the status line, ends the connection; the client
// never reads a valid short list. A failure on the first is an ordinary 500.
func TestEnvironmentListFailureAbortsConnection(t *testing.T) {
	store := &envFakeStore{}
	a := envNew(t, store, nil, nil)
	h := envHarness{api: a, store: store}
	for _, name := range []string{"one", "two", "three"} {
		h.create(t, envTestOwnerA, name)
	}
	// The first environment is larger than the server's response buffer, so
	// that the status line has reached the client when the second fails.
	h.put(t, envTestOwnerA, h.list(t, envTestOwnerA)[0].ID, `{"envContents":"BIG=`+strings.Repeat("x", 16<<10)+`\n"}`, http.StatusOK)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r = r.WithContext(auth.WithIdentity(r.Context(), auth.Identity{Owner: envTestOwnerA}))
		a.mux.ServeHTTP(w, r)
	}))
	defer server.Close()

	// No keep-alive: a transport retries a GET that failed on a reused connection
	// before any byte came back, which would hide the failure.
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	get := func() (*http.Response, []byte, error) {
		response, err := client.Get(server.URL + api.PathEnvironments)
		if err != nil {
			return nil, nil, err
		}
		defer response.Body.Close()
		raw, err := io.ReadAll(response.Body)
		return response, raw, err
	}

	// A good read first (the control).
	store.openCalls, store.failOpen = 0, nil
	response, raw, err := get()
	if err != nil || response.StatusCode != http.StatusOK || !jsontext.Value(raw).IsValid() {
		t.Fatalf("control: %v %v", err, response)
	}

	// The second open fails: the status line is out, the body is cut.
	store.openCalls, store.failOpen = 0, func(call int) bool { return call == 2 }
	response, raw, err = get()
	if response == nil || response.StatusCode != http.StatusOK {
		t.Fatalf("the status line came first: %v %v", err, response)
	}
	if err == nil || jsontext.Value(raw).IsValid() {
		t.Fatalf("the client read a whole answer (%v, valid=%t) after a failure", err, jsontext.Value(raw).IsValid())
	}

	// The first open fails: nothing was written, an ordinary error answer.
	store.openCalls, store.failOpen = 0, func(call int) bool { return call == 1 }
	response, raw, err = get()
	if err != nil || response.StatusCode != http.StatusInternalServerError || !strings.Contains(string(raw), `"http_500"`) {
		t.Fatalf("first open: %v %v %s", err, response, raw)
	}
}

// TestEnvironmentAuditBeforeReadBack: a change that is committed has its audit
// record even when the read of the answer fails and the client gets a 500.
func TestEnvironmentAuditBeforeReadBack(t *testing.T) {
	store := &envFakeStore{}
	a := envNew(t, store, nil, nil)
	h := envHarness{api: a, store: store}
	dev := h.create(t, envTestOwnerA, "dev")
	gone := h.create(t, envTestOwnerA, "gone")
	a.logs.Reset()
	// Everything after the commit fails: the answer opens the version.
	store.failOpen = func(int) bool { return true }

	a.call(t, envTestOwnerA, "updateEnvironment", http.MethodPut, envPath(dev.ID),
		`{"envContents":"A=1\n","safeForThirdParties":true}`, http.StatusInternalServerError)
	a.call(t, envTestOwnerA, "deleteEnvironment", http.MethodDelete, envPath(gone.ID), "", http.StatusInternalServerError)

	audit := auditLines(a.logs.String())
	for _, want := range []string{
		"environment=" + dev.ID, "change=environment.update.version.safety",
		"environment=" + gone.ID, "change=environment.delete",
	} {
		if !strings.Contains(audit, want) {
			t.Errorf("no audit record with %q; records:\n%s", want, audit)
		}
	}
	if got, _ := store.DeleteEnvironment(t.Context(), uuid.MustParse(envTestOwnerA), uuid.MustParse(gone.ID)); got.ID != uuid.Nil() {
		t.Error("the delete was not committed")
	}
}

// TestEnvironmentSafetyAnswerIsAudited: a PUT that only answers the safety
// question says so in its record.
func TestEnvironmentSafetyAnswerIsAudited(t *testing.T) {
	h := envFakeHarness(t)
	dev := h.create(t, envTestOwnerA, "dev")
	h.api.logs.Reset()
	h.put(t, envTestOwnerA, dev.ID, `{"safeForThirdParties":false}`, http.StatusOK)
	if audit := auditLines(h.api.logs.String()); !strings.Contains(audit, "change=environment.update.safety") {
		t.Fatalf("records:\n%s", audit)
	}
}

// TestEnvironmentSecretsAndReposUseTheDefaultOfTheEdit: another request that
// makes a different environment the default just before POST /secrets or POST
// /repos does not send the change to the old default: the default is chosen in
// the transaction of the edit.
func TestEnvironmentSecretsAndReposUseTheDefaultOfTheEdit(t *testing.T) {
	for _, route := range []string{"secrets", "repos"} {
		t.Run(route, func(t *testing.T) {
			store := &envFakeStore{}
			a := envNew(t, store, nil, nil)
			h := envHarness{api: a, store: store}
			owner := uuid.MustParse(envTestOwnerA)
			store.setCredential(owner)
			repo := store.addRepo(owner, "acme/web")
			base := h.list(t, envTestOwnerA)[0]
			dev := h.create(t, envTestOwnerA, "dev")
			devID := uuid.MustParse(dev.ID)
			store.beforeEdit = func() {
				if _, err := store.EditEnvironment(t.Context(), owner, devID, db.EnvironmentEdit{MakeDefault: true}); err != nil {
					t.Errorf("make dev the default: %v", err)
				}
			}
			var subenvironment string
			if route == "secrets" {
				answer := envDecodeSecrets(t, a.call(t, envTestOwnerA, "updateSecrets", http.MethodPost, api.PathSecrets,
					`{"envContents":"MOVED=1\n"}`, http.StatusOK))
				subenvironment = answer.SubenvironmentID
			} else {
				answer := envDecodeSelected(t, a.call(t, envTestOwnerA, "selectRepo", http.MethodPost, api.PathSelectRepo,
					`{"repositoryId":"`+repo.ID.String()+`"}`, http.StatusOK))
				subenvironment = answer.SubenvironmentID
			}
			if subenvironment != dev.ID {
				t.Fatalf("answered for environment %s, want dev %s (base is %s)", subenvironment, dev.ID, base.ID)
			}
			envs := h.list(t, envTestOwnerA)
			gotBase, gotDev := envByName(t, envs, "base"), envByName(t, envs, "dev")
			if gotBase.LatestVersionNumber != 1 || gotBase.EnvContents != "" || len(gotBase.SelectedRepositories) != 0 {
				t.Errorf("the old default changed: %+v", gotBase)
			}
			if gotDev.LatestVersionNumber != 2 {
				t.Errorf("dev has version %d, want 2", gotDev.LatestVersionNumber)
			}
		})
	}
}

// TestEnvironmentCountsAreCheckedBeforeLookups: a list of more repositories or
// files than an environment may have is refused at once, as the configuration
// would be, before one repository is looked up.
func TestEnvironmentCountsAreCheckedBeforeLookups(t *testing.T) {
	store := &envFakeStore{}
	a := envNew(t, store, nil, nil)
	h := envHarness{api: a, store: store}
	dev := h.create(t, envTestOwnerA, "dev")

	repositories := func(n int) string {
		items := make([]string, n)
		for i := range items {
			items[i] = `{"repositoryId":"` + uuid.NewV7().String() + `"}`
		}
		return `{"repositories":[` + strings.Join(items, ",") + `]}`
	}
	recorder := h.put(t, envTestOwnerA, dev.ID, repositories(environments.MaxRepositories+1), http.StatusBadRequest)
	envWantCode(t, recorder, "invalid_environment")
	if !strings.Contains(recorder.Body.String(), "more than 20 repositories") {
		t.Errorf("message: %s", envErrorShape(t, recorder))
	}
	if n := store.repositoryLookups.Load(); n != 0 {
		t.Fatalf("%d repository lookups before the count was refused", n)
	}
	// At the limit the ids are looked up, and none exists: 404.
	h.put(t, envTestOwnerA, dev.ID, repositories(environments.MaxRepositories), http.StatusNotFound)
	if n := store.repositoryLookups.Load(); n != 1 {
		t.Fatalf("%d lookups at the limit, want 1", n)
	}

	files := make([]string, environments.MaxSecretFiles+1)
	for i := range files {
		files[i] = fmt.Sprintf(`{"path":"f%d","contents":"c"}`, i)
	}
	body := `{"secretFiles":[` + strings.Join(files, ",") + `]}`
	envWantCode(t, h.put(t, envTestOwnerA, dev.ID, body, http.StatusBadRequest), "invalid_environment")
	envWantCode(t, a.call(t, envTestOwnerA, "updateSecrets", http.MethodPost, api.PathSecrets, body, http.StatusBadRequest), "invalid_environment")
}

// TestEnvironmentVariableNameRule: the name in a path follows the one rule of
// the dotenv text, for set and for delete.
func TestEnvironmentVariableNameRule(t *testing.T) {
	h := envFakeHarness(t)
	dev := h.create(t, envTestOwnerA, "dev")
	p := envPath(dev.ID) + "/vars/"
	for _, name := range []string{"A", "_a1", "Zz_9"} {
		h.api.call(t, envTestOwnerA, "setEnvironmentVar", http.MethodPut, p+name, `{"value":"v"}`, http.StatusOK)
	}
	for _, name := range []string{"1A", "A-B", "A.B", "%C3%A9"} {
		h.api.call(t, envTestOwnerA, "setEnvironmentVar", http.MethodPut, p+name, `{"value":"v"}`, http.StatusBadRequest)
		h.api.call(t, envTestOwnerA, "deleteEnvironmentVar", http.MethodDelete, p+name, "", http.StatusNotFound)
	}
}

// TestEnvironmentSecretsPushedAbsent: a push whose counts are not known (the pusher
// says so, or there is none) leaves `pushed` out of the answer: the member is not
// in the bytes, the answer validates, and the new version is saved all the same.
// Absent means "the server could not find out"; it is never 0 and 0.
func TestEnvironmentSecretsPushedAbsent(t *testing.T) {
	for name, pusher := range map[string]api.SecretsPusher{
		"not known": &envFakePusher{result: api.SecretsPushResult{Updated: 7, Failed: 7}}, // counts without Known are not read
		"no pusher": nil,
	} {
		t.Run(name, func(t *testing.T) {
			a := envNew(t, &envFakeStore{}, nil, pusher)
			rec := a.call(t, envTestOwnerA, "updateSecrets", http.MethodPost, api.PathSecrets, `{"envContents":"A=1\n"}`, http.StatusOK)
			var members map[string]jsontext.Value
			if err := json.Unmarshal(rec.Body.Bytes(), &members); err != nil {
				t.Fatal(err)
			}
			if raw, ok := members["pushed"]; ok {
				t.Fatalf("pushed = %s in the answer", raw)
			}
			if got := envDecodeSecrets(t, rec); got.EnvContents != "A=1\n" {
				t.Fatalf("the version is not saved: %+v", got)
			}
		})
	}
}
