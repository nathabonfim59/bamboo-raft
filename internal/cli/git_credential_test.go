package cli

import (
	"encoding/json/v2"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// TestGitCredentialAdd proves the token comes from a file, stdin or the prompt,
// reaches only the POST body, and is in no output.
func TestGitCredentialAdd(t *testing.T) {
	cases := []struct {
		name  string
		extra func(t *testing.T) []string
		stdin string
		term  bool
	}{
		{"file", func(t *testing.T) []string {
			return []string{"--token-file", envCLIWrite(t, "token", envPlantToken+"\n")}
		}, "", false},
		{"stdin", func(*testing.T) []string { return []string{"--token-file", "-"} }, envPlantToken + "\r\n\r\n", false},
		{"prompt", func(*testing.T) []string { return nil }, "", true},
	}
	for _, tc := range cases {
		for _, tty := range []bool{true, false} {
			t.Run(tc.name, func(t *testing.T) {
				f := newEnvCLIFake(t)
				var term Terminal
				if tc.term {
					term = &envCLITerminal{secrets: []string{envPlantToken}}
				}
				e := newEnvCLIEnv(t, f, tty, tc.stdin, term)
				args := append([]string{"git", "credential", "add", "github.com", "--username", "oauth2"}, tc.extra(t)...)
				if status := envCLIRun(t, e, nil, args...); status != 0 {
					t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
				}
				var body gitCredentialRequest
				if err := json.Unmarshal([]byte(f.only(t, "POST", "/git-credentials").Body), &body, json.MatchCaseInsensitiveNames(true)); err != nil {
					t.Fatal(err)
				}
				if body.Host != "github.com" || body.Username != "oauth2" || body.Token != envPlantToken {
					t.Errorf("body = %+v", body)
				}
				if !strings.Contains(e.stdout.String(), "github.com") {
					t.Errorf("stdout = %q", e.stdout.String())
				}
			})
		}
	}
}

// TestGitCredentialAddRefusals proves a bad token or host is refused locally with
// a fixed reason, and that a token never comes from an argument.
func TestGitCredentialAddRefusals(t *testing.T) {
	cases := []struct {
		name string
		args func(t *testing.T) []string
	}{
		{"token as an argument", func(*testing.T) []string {
			return []string{"git", "credential", "add", "github.com", envPlantToken}
		}},
		{"unknown token flag", func(*testing.T) []string {
			return []string{"git", "credential", "add", "github.com", "--token", envPlantToken}
		}},
		{"no source on a non-terminal", func(*testing.T) []string { return []string{"git", "credential", "add", "github.com"} }},
		{"token with a space", func(t *testing.T) []string {
			return []string{"git", "credential", "add", "github.com", "--token-file", envCLIWrite(t, "t", envPlantToken+" x")}
		}},
		{"empty token", func(t *testing.T) []string {
			return []string{"git", "credential", "add", "github.com", "--token-file", envCLIWrite(t, "t", "\n")}
		}},
		{"token too long", func(t *testing.T) []string {
			return []string{"git", "credential", "add", "github.com", "--token-file", envCLIWrite(t, "t", strings.Repeat("a", 5000))}
		}},
		{"bad host", func(t *testing.T) []string {
			return []string{"git", "credential", "add", "not a host", "--token-file", envCLIWrite(t, "t", envPlantToken)}
		}},
		{"bad username", func(t *testing.T) []string {
			return []string{"git", "credential", "add", "github.com", "--username", "a\tb", "--token-file", envCLIWrite(t, "t", envPlantToken)}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newEnvCLIFake(t)
			e := newEnvCLIEnv(t, f, false, "", nil)
			e.app.SetArgs(tc.args(t))
			if status := e.app.Run(t.Context()); status != 2 {
				t.Fatalf("status = %d, want 2; stderr %q", status, e.stderr.String())
			}
			envCLINoPlants(t, "stderr", e.stderr.String())
			envCLINoPlants(t, "stdout", e.stdout.String())
			if n := len(f.requests()); n != 0 {
				t.Errorf("%d requests, want 0", n)
			}
		})
	}
}

// TestGitCredentialListRm covers list, rm by id and rm by host.
func TestGitCredentialListRm(t *testing.T) {
	t.Run("list", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, true, "", nil)
		if status := envCLIRun(t, e, nil, "git", "credential", "add", "GitHub.com", "--token-file", envCLIWrite(t, "t", envPlantToken)); status != 0 {
			t.Fatal(status)
		}
		e = newEnvCLIEnv(t, f, true, "", nil)
		if status := envCLIRun(t, e, nil, "git", "credential", "list"); status != 0 {
			t.Fatal(status)
		}
		for _, want := range []string{"ID", "HOST", "USERNAME", envTestCred1, "x-access-token"} {
			if !strings.Contains(e.stdout.String(), want) {
				t.Errorf("stdout lacks %q: %q", want, e.stdout.String())
			}
		}
		e = newEnvCLIEnv(t, f, false, "", nil)
		if status := envCLIRun(t, e, nil, "git", "credential", "list"); status != 0 {
			t.Fatal(status)
		}
		if out := envCLIJSON(t, e); out["type"] != "git_credentials.list" {
			t.Errorf("json = %v", out)
		}
	})
	t.Run("rm by id", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "", nil)
		if status := envCLIRun(t, e, nil, "git", "credential", "rm", envTestCred1); status != 0 {
			t.Fatal(status)
		}
		f.only(t, "DELETE", "/git-credentials/"+envTestCred1)
		if got := f.find("GET", "/git-credentials"); len(got) != 0 {
			t.Error("the list was read for an id")
		}
	})
	t.Run("rm by host", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, true, "", nil)
		if status := envCLIRun(t, e, nil, "git", "credential", "add", "github.com", "--token-file", envCLIWrite(t, "t", envPlantToken)); status != 0 {
			t.Fatal(status)
		}
		e = newEnvCLIEnv(t, f, true, "", nil)
		if status := envCLIRun(t, e, nil, "git", "credential", "rm", "GITHUB.com"); status != 0 {
			t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
		}
		f.only(t, "DELETE", "/git-credentials/"+envTestCred1)
	})
	t.Run("rm of a host with no credential", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "", nil)
		if status := envCLIRun(t, e, nil, "git", "credential", "rm", "nowhere.example.com"); status != 1 {
			t.Fatalf("status = %d, want 1", status)
		}
		if last := envCLILastJSON(t, e); last["code"] != "not_found" {
			t.Errorf("error = %v", last)
		}
	})
}

// TestRepoCommands covers repo list (filters, paging) and register.
func TestRepoCommands(t *testing.T) {
	t.Run("list sends the filters", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, true, "", nil)
		if status := envCLIRun(t, e, nil, "repo", "list", "--sync", "-q", "web", "--selected", "--limit", "50"); status != 0 {
			t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
		}
		q := f.only(t, "GET", "/repos").Query
		for _, want := range []string{"sync=true", "q=web", "selected=true", "limit=50"} {
			if !strings.Contains(q, want) {
				t.Errorf("query %q lacks %q", q, want)
			}
		}
		if !strings.Contains(e.stdout.String(), "acme/web") || !strings.Contains(e.stdout.String(), "yes") {
			t.Errorf("stdout = %q", e.stdout.String())
		}
	})
	t.Run("--all follows the pages", func(t *testing.T) {
		f := newEnvCLIFake(t)
		f.repoPageSize = 2
		e := newEnvCLIEnv(t, f, false, "", nil)
		if status := envCLIRun(t, e, nil, "repo", "list", "--all"); status != 0 {
			t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
		}
		reqs := f.find("GET", "/repos")
		if len(reqs) != 2 || !strings.Contains(reqs[1].Query, "cursor=2") {
			t.Errorf("requests = %v", reqs)
		}
		groups := envCLIJSON(t, e)["installations"].([]any)
		total := 0
		for _, g := range groups {
			total += len(g.(map[string]any)["repositories"].([]any))
		}
		if total != 3 {
			t.Errorf("%d repositories in the joined answer, want 3", total)
		}
	})
	t.Run("a query longer than the server's bound is refused locally", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "", nil)
		long := strings.Repeat("a", api.MaxRepoQuery+1)
		for _, args := range [][]string{{"repo", "list", "-q", long}, {"env", "repo", "add", "base", long}} {
			if status := envCLIRun(t, e, nil, args...); status != 2 {
				t.Errorf("%v: status = %d, want 2", args[:2], status)
			}
		}
		if n := len(f.find("GET", "/repos")); n != 0 {
			t.Errorf("%d GET /repos requests, want 0", n)
		}
		if status := envCLIRun(t, newEnvCLIEnv(t, f, false, "", nil), nil, "repo", "list", "-q", strings.Repeat("a", api.MaxRepoQuery)); status != 0 {
			t.Errorf("a query of exactly the bound: status = %d, want 0", status)
		}
	})
	t.Run("a bad limit", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "", nil)
		if status := envCLIRun(t, e, nil, "repo", "list", "--limit", "0"); status != 2 {
			t.Fatalf("status = %d, want 2", status)
		}
	})
	t.Run("the server's 409 is shown", func(t *testing.T) {
		f := newEnvCLIFake(t)
		f.failPath, f.failStatus, f.failCode = "/repos", 409, "conflict"
		e := newEnvCLIEnv(t, f, false, "", nil)
		if status := envCLIRun(t, e, nil, "repo", "list"); status != 1 {
			t.Fatalf("status = %d, want 1", status)
		}
		if last := envCLILastJSON(t, e); last["code"] != "conflict" || last["status"] != float64(409) {
			t.Errorf("error = %v", last)
		}
	})
	t.Run("register", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, true, "", nil)
		if status := envCLIRun(t, e, nil, "repo", "register", "https://git.example.com/acme/web"); status != 0 {
			t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
		}
		if got := f.only(t, "POST", "/repositories").Body; got != `{"url":"https://git.example.com/acme/web"}` {
			t.Errorf("body = %s", got)
		}
	})
	t.Run("register refuses a URL with a token in it, without echoing it", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "", nil)
		e.app.SetArgs([]string{"repo", "register", "https://user:" + envPlantToken + "@git.example.com/acme/web"})
		if status := e.app.Run(t.Context()); status != 2 {
			t.Fatalf("status = %d, want 2", status)
		}
		envCLINoPlants(t, "stderr", e.stderr.String())
		envCLINoPlants(t, "stdout", e.stdout.String())
		if n := len(f.requests()); n != 0 {
			t.Errorf("%d requests, want 0", n)
		}
	})
}
