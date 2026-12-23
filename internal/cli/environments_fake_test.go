package cli

import (
	"context"
	"encoding/json/v2"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// Planted values: each is a fake secret that must reach the server only in the
// one request body that carries it, and must never appear in any output of the
// CLI, in an error, or in the argv a test builds.
const (
	envPlantVar     = "ENVCLI_PLANT_VAR_7f3a91"
	envPlantFile    = "ENVCLI_PLANT_FILE_c2d845"
	envPlantToken   = "ENVCLI_PLANT_TOKEN_0e6b17"
	envPlantScript  = "ENVCLI_PLANT_SCRIPT_4a9d33"
	envPlantScript2 = "ENVCLI_PLANT_SCRIPTTWO_81f0c6"
	envPlantDotenv  = "ENVCLI_PLANT_DOTENV_5b27e9"
	envPlantLocal   = "ENVCLI_PLANT_LOCALFILE_d1a4f8"
	envPlantNewFile = "ENVCLI_PLANT_NEWFILE_9c3e62"
)

// envAllPlants is every planted value.
var envAllPlants = []string{
	envPlantVar, envPlantFile, envPlantToken, envPlantScript, envPlantScript2,
	envPlantDotenv, envPlantLocal, envPlantNewFile,
}

// Fixed ids of the fixtures.
const (
	envTestID1   = "0190a7c2-0000-7000-8000-000000000001"
	envTestID2   = "0190a7c2-0000-7000-8000-000000000002"
	envTestVer1  = "0190a7c2-1111-7000-8000-000000000001"
	envTestRepo1 = "0190a7c2-2222-7000-8000-000000000001"
	envTestRepo2 = "0190a7c2-2222-7000-8000-000000000002"
	envTestRepo3 = "0190a7c2-2222-7000-8000-000000000003"
	envTestCred1 = "0190a7c2-3333-7000-8000-000000000001"
)

// envCLIRequest is one request the fake saw.
type envCLIRequest struct {
	Method string
	Path   string
	Query  string
	Body   string
}

// envCLIFake is an in-memory server for the environment, secrets, repository and
// git credential routes. It records every request.
type envCLIFake struct {
	t  *testing.T
	mu sync.Mutex

	reqs    []envCLIRequest
	envs    []api.SandboxEnvironment
	secrets api.SecretsResponse
	creds   []api.GitCredentialEntry
	repos   []api.Repository
	version int

	// upgrade answers; busy is how many 503 sandbox_busy answers come first.
	upgrade api.EnvironmentUpgradeResponse
	busy    int
	// pushed is the answer's pushed member; nil leaves it out.
	pushed *api.SecretsPushed
	// repoPageSize pages GET /repos when above zero.
	repoPageSize int
	// failWith answers every request whose path has this suffix with a clean error.
	failPath   string
	failStatus int
	failCode   string
	// delay holds every answer.
	delay time.Duration
}

// envCLIFixture returns an environment with planted contents and two selected
// repositories, each with a planted script.
func envCLIFixture(id, name string, isDefault bool) api.SandboxEnvironment {
	return api.SandboxEnvironment{
		ID: id, Name: name, IsDefault: isDefault,
		LatestVersionID: envTestVer1, LatestVersionNumber: 3,
		PassGithub: true, PassSecrets: true, PassSandboxCredentials: true, PassAgentsCredentials: true,
		EnvContents: "API_TOKEN=" + envPlantVar + "\nPLAIN=1\n",
		SecretFiles: []api.SecretFile{{Path: ".config/sa.json", Contents: envPlantFile}},
		SelectedRepositories: []api.SelectedRepository{
			{
				Repository: api.Repository{DatabaseID: envTestRepo1, Name: "web", FullName: "acme/web", URL: "https://github.com/acme/web"},
				BaseBranch: "main", SetupScript: envPlantScript, SetupBlocking: true,
			},
			{
				Repository: api.Repository{DatabaseID: envTestRepo2, Name: "api", FullName: "acme/api", URL: "https://github.com/acme/api"},
				BaseBranch: "develop", SetupScript: envPlantScript2,
			},
		},
		Versions: []api.EnvironmentVersionSummary{{ID: envTestVer1, VersionNumber: 3, CreatedAt: cliTestTime}},
	}
}

// newEnvCLIFake returns a fake with two environments (base is the default).
func newEnvCLIFake(t *testing.T) *envCLIFake {
	t.Helper()
	f := &envCLIFake{t: t, version: 3}
	f.envs = []api.SandboxEnvironment{
		envCLIFixture(envTestID1, "base", true),
		envCLIFixture(envTestID2, "staging", false),
	}
	f.secrets = api.SecretsResponse{
		EnvironmentID: envTestVer1, SubenvironmentID: envTestID1,
		EnvContents: "API_TOKEN=" + envPlantVar + "\n",
		SecretFiles: []api.SecretFile{{Path: ".config/sa.json", Contents: envPlantFile}},
	}
	f.repos = []api.Repository{
		{DatabaseID: envTestRepo1, Name: "web", FullName: "acme/web", URL: "https://github.com/acme/web"},
		{DatabaseID: envTestRepo2, Name: "api", FullName: "acme/api", URL: "https://github.com/acme/api"},
		{DatabaseID: envTestRepo3, Name: "web", FullName: "other/web", URL: "https://github.com/other/web"},
	}
	f.upgrade = api.EnvironmentUpgradeResponse{Success: true, Upgraded: 3, UpgradedLive: 2, UpgradedStopped: 1, LatestVersionID: envTestVer1}
	return f
}

// newEnvCLIEnv builds an App against the fake. tty makes the output text
// instead of JSON; term and stdin may be nil.
func newEnvCLIEnv(t *testing.T, f *envCLIFake, tty bool, stdin string, term Terminal) *cliTestEnv {
	t.Helper()
	return cliTestNew(t, f.serve, func(o *Options) {
		o.IsTTY = func(io.Writer) bool { return tty }
		o.Stdin = strings.NewReader(stdin)
		o.Terminal = term
		o.BusyRetryUnit = time.Millisecond
	})
}

// requests returns a copy of what the fake saw.
func (f *envCLIFake) requests() []envCLIRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]envCLIRequest(nil), f.reqs...)
}

// find returns the requests of one method whose path ends with suffix.
func (f *envCLIFake) find(method, suffix string) []envCLIRequest {
	var out []envCLIRequest
	for _, r := range f.requests() {
		if r.Method == method && strings.HasSuffix(r.Path, suffix) {
			out = append(out, r)
		}
	}
	return out
}

// only returns the single request of method and path suffix, or fails.
func (f *envCLIFake) only(t *testing.T, method, suffix string) envCLIRequest {
	t.Helper()
	got := f.find(method, suffix)
	if len(got) != 1 {
		t.Fatalf("%s …%s: %d requests, want 1; all = %v", method, suffix, len(got), f.requests())
	}
	return got[0]
}

func (f *envCLIFake) write(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	raw, err := json.Marshal(v)
	if err != nil {
		f.t.Errorf("fake: marshal: %v", err)
		return
	}
	_, _ = w.Write(raw)
}

func (f *envCLIFake) change(w http.ResponseWriter) {
	f.version++
	f.write(w, 200, api.EnvironmentChangeResponse{
		SuccessBase: api.SuccessBase{OK: true, Type: api.TypeEnvironmentChanged},
		Success:     true, VersionID: envTestVer1, VersionNumber: f.version,
	})
}

func (f *envCLIFake) envByID(id string) *api.SandboxEnvironment {
	for i := range f.envs {
		if f.envs[i].ID == id {
			return &f.envs[i]
		}
	}
	return nil
}

func (f *envCLIFake) fail(w http.ResponseWriter, status int, code, message string) {
	f.write(w, status, cliTestErrorEnvelope(status, code, message))
}

// serve is the http.Handler of the fake.
func (f *envCLIFake) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reqs = append(f.reqs, envCLIRequest{Method: r.Method, Path: r.URL.Path, Query: r.URL.RawQuery, Body: string(body)})
	if f.delay > 0 {
		time.Sleep(f.delay)
	}
	if f.failPath != "" && strings.HasSuffix(r.URL.Path, f.failPath) {
		f.fail(w, f.failStatus, f.failCode, "the request was refused")
		return
	}
	path := strings.TrimPrefix(r.URL.Path, "/api/v1")
	switch {
	case path == "/environments" && r.Method == http.MethodGet:
		f.write(w, 200, environmentListResponse{SuccessBase: api.SuccessBase{OK: true, Type: api.TypeEnvironmentList}, Environments: f.envs})
	case path == "/environments" && r.Method == http.MethodPost:
		var req struct{ Name string }
		_ = json.Unmarshal(body, &req, json.MatchCaseInsensitiveNames(true))
		for _, e := range f.envs {
			if e.Name == req.Name {
				f.fail(w, 409, "conflict", "an environment with this name exists")
				return
			}
		}
		created := envCLIFixture("0190a7c2-0000-7000-8000-0000000000"+strconv.Itoa(10+len(f.envs)), req.Name, false)
		created.EnvContents, created.SecretFiles, created.SelectedRepositories = "", nil, nil
		f.envs = append(f.envs, created)
		f.write(w, 200, environmentListResponse{SuccessBase: api.SuccessBase{OK: true, Type: api.TypeEnvironmentList}, Environments: f.envs})
	case path == "/secrets" && r.Method == http.MethodGet:
		out := f.secrets
		out.SuccessBase = api.SuccessBase{OK: true, Type: api.TypeSecretsInfo}
		f.write(w, 200, out)
	case path == "/secrets" && r.Method == http.MethodPost:
		var req secretsRequest
		if err := json.Unmarshal(body, &req); err != nil {
			f.fail(w, 400, "invalid_json", "request body is not valid JSON")
			return
		}
		f.secrets.EnvContents, f.secrets.SecretFiles = req.EnvContents, req.SecretFiles
		out := f.secrets
		out.SuccessBase = api.SuccessBase{OK: true, Type: api.TypeSecretsUpdated}
		out.Success = new(true)
		out.Pushed = f.pushed
		f.write(w, 200, out)
	case path == "/repos" && r.Method == http.MethodGet:
		f.listRepos(w, r.URL.Query())
	case strings.HasPrefix(path, "/environments/"):
		f.environmentRoute(w, r, body, strings.Split(strings.TrimPrefix(path, "/environments/"), "/"))
	case r.URL.Path == api.PathGitCredentials && r.Method == http.MethodGet:
		f.write(w, 200, gitCredentialListResponse{SuccessBase: api.SuccessBase{OK: true, Type: api.TypeGitCredentialsList}, GitCredentials: f.creds})
	case r.URL.Path == api.PathGitCredentials && r.Method == http.MethodPost:
		var req gitCredentialRequest
		_ = json.Unmarshal(body, &req, json.MatchCaseInsensitiveNames(true))
		entry := api.GitCredentialEntry{ID: envTestCred1, Host: req.Host, Username: req.Username, CreatedAt: cliTestTime, UpdatedAt: cliTestTime}
		if entry.Username == "" {
			entry.Username = "x-access-token"
		}
		f.creds = append(f.creds, entry)
		f.write(w, 200, gitCredentialSavedResponse{SuccessBase: api.SuccessBase{OK: true, Type: api.TypeGitCredentialSaved}, GitCredential: entry})
	case strings.HasPrefix(r.URL.Path, api.PathGitCredentials+"/") && r.Method == http.MethodDelete:
		id := strings.TrimPrefix(r.URL.Path, api.PathGitCredentials+"/")
		f.write(w, 200, gitCredentialDeletedResponse{SuccessBase: api.SuccessBase{OK: true, Type: api.TypeGitCredentialDeleted}, Success: true, ID: id})
	case r.URL.Path == api.PathRepositories && r.Method == http.MethodPost:
		var req struct{ URL string }
		_ = json.Unmarshal(body, &req, json.MatchCaseInsensitiveNames(true))
		repo := api.Repository{DatabaseID: envTestRepo3, Name: "web", FullName: "acme/web", URL: req.URL}
		f.write(w, 200, repositoryRegisteredResponse{SuccessBase: api.SuccessBase{OK: true, Type: api.TypeRepositoryRegistered}, Repository: repo})
	default:
		f.fail(w, 404, "not_found", "no such route")
	}
}

func (f *envCLIFake) listRepos(w http.ResponseWriter, q url.Values) {
	var match []api.Repository
	for _, r := range f.repos {
		if text := q.Get("q"); text == "" || strings.Contains(strings.ToLower(r.FullName), strings.ToLower(text)) {
			match = append(match, r)
		}
	}
	start := 0
	if c := q.Get("cursor"); c != "" {
		start, _ = strconv.Atoi(c)
	}
	end := len(match)
	info := api.PageInfo{Limit: api.MaxListLimit}
	if f.repoPageSize > 0 && start+f.repoPageSize < len(match) {
		end = start + f.repoPageSize
		info.HasMore, info.NextCursor = true, new(strconv.Itoa(end))
	}
	group := api.RepositoryInstallation{Type: "Organization", AccountLogin: "acme", Repositories: match[start:end]}
	f.write(w, 200, api.ReposListResponse{
		SuccessBase:   api.SuccessBase{OK: true, Type: api.TypeReposList},
		EnvironmentID: envTestVer1, SubenvironmentID: new(envTestID1),
		Installations: []api.RepositoryInstallation{group}, SelectedRepositories: f.envs[0].SelectedRepositories, PageInfo: info,
	})
}

func (f *envCLIFake) environmentRoute(w http.ResponseWriter, r *http.Request, body []byte, parts []string) {
	env := f.envByID(parts[0])
	if env == nil {
		f.fail(w, 404, "not_found", "environment not found")
		return
	}
	reply := func(typ string) {
		f.write(w, 200, api.EnvironmentResponse{SuccessBase: api.SuccessBase{OK: true, Type: typ}, Success: true, Environment: *env})
	}
	switch {
	case len(parts) == 1 && r.Method == http.MethodPut:
		var req struct {
			Name         *string
			IsDefault    *bool
			PassGithub   *bool
			EnvContents  *string
			Repositories *[]environmentRepoWrite
		}
		if err := json.Unmarshal(body, &req, json.MatchCaseInsensitiveNames(true)); err != nil {
			f.fail(w, 400, "invalid_json", "request body is not valid JSON")
			return
		}
		if req.Name != nil {
			env.Name = *req.Name
		}
		if req.IsDefault != nil {
			for i := range f.envs {
				f.envs[i].IsDefault = false
			}
			env.IsDefault = *req.IsDefault
		}
		if req.PassGithub != nil {
			env.PassGithub = *req.PassGithub
		}
		if req.EnvContents != nil {
			env.EnvContents = *req.EnvContents
		}
		if req.Repositories != nil {
			var out []api.SelectedRepository
			for _, w := range *req.Repositories {
				repo := api.SelectedRepository{BaseBranch: w.BaseBranch, SetupScript: w.SetupScript, SetupBlocking: w.SetupBlocking}
				repo.DatabaseID = w.RepositoryID
				for _, old := range env.SelectedRepositories {
					if old.DatabaseID == w.RepositoryID {
						repo.Repository = old.Repository
					}
				}
				out = append(out, repo)
			}
			env.SelectedRepositories = out
		}
		reply(api.TypeEnvironmentUpdated)
	case len(parts) == 1 && r.Method == http.MethodDelete:
		if env.IsDefault {
			f.fail(w, 409, "is_default", "the default environment cannot be deleted")
			return
		}
		reply(api.TypeEnvironmentDeleted)
	case len(parts) == 2 && parts[1] == "upgrade" && r.Method == http.MethodPost:
		if f.busy > 0 {
			f.busy--
			f.write(w, 503, cliTestErrorEnvelopeWithDetails(503, "sandbox_busy", "busy", map[string]any{"retryAfterSeconds": 1}))
			return
		}
		out := f.upgrade
		out.SuccessBase = api.SuccessBase{OK: true, Type: api.TypeEnvironmentUpgraded}
		f.write(w, 200, out)
	case len(parts) == 3 && parts[1] == "vars" || len(parts) == 2 && parts[1] == "secret-files" || len(parts) >= 2 && parts[1] == "repos":
		if r.Method == http.MethodDelete && len(parts) == 3 && parts[1] == "vars" && !strings.Contains(env.EnvContents, parts[2]+"=") {
			f.fail(w, 404, "not_found", "variable not found")
			return
		}
		f.change(w)
	default:
		f.fail(w, 404, "not_found", "no such route")
	}
}

// envCLITerminal is a Terminal that answers ReadSecret from a list and counts the
// reads. ReadLine is never expected: the CLI asks for secrets only.
type envCLITerminal struct {
	mu      sync.Mutex
	secrets []string
	reads   int
}

func (t *envCLITerminal) ReadLine(context.Context) (string, error) {
	return "", io.ErrUnexpectedEOF
}

func (t *envCLITerminal) ReadSecret(context.Context) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.reads++
	if len(t.secrets) == 0 {
		return "", io.EOF
	}
	s := t.secrets[0]
	t.secrets = t.secrets[1:]
	return s, nil
}

// envCLINoPlants fails when any planted value is in one of the texts.
func envCLINoPlants(t *testing.T, what string, texts ...string) {
	t.Helper()
	for _, text := range texts {
		for _, plant := range envAllPlants {
			if strings.Contains(text, plant) {
				t.Errorf("planted value %q leaked into %s: %q", plant, what, text)
			}
		}
	}
}

// envCLIRun runs args after checking that none of them holds a planted value
// (a secret must never be passed on the command line), then checks that the
// outputs hold none either, except those in allow. It returns the exit status.
func envCLIRun(t *testing.T, e *cliTestEnv, allow []string, args ...string) int {
	t.Helper()
	envCLINoPlants(t, "the argv the test built", args...)
	status := e.run(t, args...)
	for _, name := range []struct{ what, text string }{{"stdout", e.stdout.String()}, {"stderr", e.stderr.String()}} {
		text := name.text
		for _, ok := range allow {
			text = strings.ReplaceAll(text, ok, "")
		}
		envCLINoPlants(t, name.what, text)
	}
	return status
}

// envCLIWrite writes a file with contents and returns its path.
func envCLIWrite(t *testing.T, name, contents string) string {
	t.Helper()
	path := t.TempDir() + "/" + name
	if err := writeTestFile(path, contents); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
	return path
}

func writeTestFile(path, contents string) error {
	return os.WriteFile(path, []byte(contents), 0o600)
}
