package cli

import (
	"encoding/json/v2"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/credprofiles"
)

// aiBase is the path of the credential profile routes.
const aiBase = "/api/v1/credential-profiles"

// aiOut is everything a command printed.
func aiOut(e *cliTestEnv) string { return e.stdout.String() + e.stderr.String() }

// aiBody decodes a request body.
func aiBody(t *testing.T, r aiCLIRequest) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(r.Body), &m); err != nil {
		t.Fatalf("body %q: %v", r.Body, err)
	}
	return m
}

// aiWantStatus fails unless status is want, naming what the command printed.
func aiWantStatus(t *testing.T, e *cliTestEnv, got, want int) {
	t.Helper()
	if got != want {
		t.Fatalf("status = %d, want %d; stdout %q stderr %q", got, want, e.stdout.String(), e.stderr.String())
	}
}

// aiWantOut fails unless everything printed holds every text.
func aiWantOut(t *testing.T, e *cliTestEnv, texts ...string) {
	t.Helper()
	for _, text := range texts {
		if !strings.Contains(aiOut(e), text) {
			t.Errorf("output lacks %q: stdout %q stderr %q", text, e.stdout.String(), e.stderr.String())
		}
	}
}

// aiWantNoRequest fails when the fake saw any request.
func aiWantNoRequest(t *testing.T, f *aiCLIFake) {
	t.Helper()
	if got := f.requests(); len(got) != 0 {
		t.Fatalf("requests = %v, want none", got)
	}
}

func TestAIProfilesList(t *testing.T) {
	t.Run("table", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, true, "", nil)
		aiWantStatus(t, e, aiRun(t, e, "ai", "profiles"), 0)
		out := e.stdout.String()
		for _, want := range []string{"NAME", "DEFAULT", "work", "main", "anthropic-api-key", "openai-api-key", "STRIPE_KEY", aiTestProfile1} {
			if !strings.Contains(out, want) {
				t.Errorf("table lacks %q:\n%s", want, out)
			}
		}
		for line := range strings.SplitSeq(out, "\n") {
			if strings.HasPrefix(line, "main") != strings.Contains(line, "*") {
				t.Errorf("only the default profile carries *: %q", line)
			}
		}
	})
	t.Run("json", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, false, "", nil)
		aiWantStatus(t, e, aiRun(t, e, "ai", "profiles"), 0)
		var got api.CredentialProfileListResponse
		if err := json.Unmarshal(e.stdout.Bytes(), &got); err != nil {
			t.Fatalf("stdout %q: %v", e.stdout.String(), err)
		}
		if !got.OK || got.Type != api.TypeCredentialProfileList || len(got.Profiles) != 2 || got.Profiles[0].Name != "work" || !got.Profiles[1].IsDefault {
			t.Fatalf("answer = %+v", got)
		}
		if reqs := f.requests(); len(reqs) != 1 || reqs[0].Method != http.MethodGet || reqs[0].Path != aiBase {
			t.Fatalf("requests = %v", reqs)
		}
	})
}

func TestAIProfileNew(t *testing.T) {
	t.Run("plain", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, true, "", nil)
		aiWantStatus(t, e, aiRun(t, e, "ai", "profile", "new", "team"), 0)
		req := f.only(t)
		if req.Method != http.MethodPost || req.Path != aiBase || req.Body != `{"name":"team"}` {
			t.Fatalf("request = %+v", req)
		}
		aiWantOut(t, e, "created credential profile team")
	})
	t.Run("copy-from", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, false, "", nil)
		aiWantStatus(t, e, aiRun(t, e, "ai", "profile", "new", "team", "--copy-from", "work"), 0)
		if body := aiBody(t, f.only(t)); body["copyFrom"] != "work" || body["name"] != "team" {
			t.Fatalf("body = %v", body)
		}
		var got api.CredentialProfileResponse
		if err := json.Unmarshal(e.stdout.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		if got.Type != api.TypeCredentialProfileCreated || !slices.Equal(got.Profile.Connected, []string{"anthropic-api-key"}) {
			t.Fatalf("answer = %+v", got)
		}
	})
	t.Run("unknown copy-from", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, true, "", nil)
		aiWantStatus(t, e, aiRun(t, e, "ai", "profile", "new", "team", "--copy-from", "nope"), 1)
		aiWantOut(t, e, "no such credential profile")
	})
	t.Run("name taken", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, true, "", nil)
		aiWantStatus(t, e, aiRun(t, e, "ai", "profile", "new", "work"), 1)
		aiWantOut(t, e, "already exists")
	})
	t.Run("org is sent, the server refuses", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, true, "", nil)
		aiWantStatus(t, e, aiRun(t, e, "ai", "profile", "new", "team", "--org", "acme"), 1)
		if body := aiBody(t, f.only(t)); body["org"] != "acme" {
			t.Fatalf("body = %v", body)
		}
		aiWantOut(t, e, "not_org_member")
	})
	t.Run("bad name is refused before any request", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, true, "", nil)
		aiWantStatus(t, e, aiRun(t, e, "ai", "profile", "new", "bad name"), 2)
		aiWantNoRequest(t, f)
	})
}

func TestAIProfileDefaultRenameRm(t *testing.T) {
	t.Run("default", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, true, "", nil)
		aiWantStatus(t, e, aiRun(t, e, "ai", "profile", "default", "work"), 0)
		req := f.only(t)
		if req.Method != http.MethodPut || req.Path != aiBase+"/work" || req.Body != `{"isDefault":true}` {
			t.Fatalf("request = %+v", req)
		}
		if !f.find("work").isDefault || f.find("main").isDefault {
			t.Fatal("work is not the only default")
		}
		aiWantOut(t, e, "work is now your default credential profile")
	})
	t.Run("rename", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, true, "", nil)
		aiWantStatus(t, e, aiRun(t, e, "ai", "profile", "rename", "work", "team"), 0)
		req := f.only(t)
		if req.Method != http.MethodPut || req.Path != aiBase+"/work" || req.Body != `{"name":"team"}` {
			t.Fatalf("request = %+v", req)
		}
		aiWantOut(t, e, "renamed work to team")
	})
	t.Run("rename to a bad name", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, true, "", nil)
		aiWantStatus(t, e, aiRun(t, e, "ai", "profile", "rename", "work", "bad name"), 2)
		aiWantNoRequest(t, f)
	})
	t.Run("rm", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, true, "", nil)
		aiWantStatus(t, e, aiRun(t, e, "ai", "profile", "rm", "work"), 0)
		req := f.only(t)
		if req.Method != http.MethodDelete || req.Path != aiBase+"/work" {
			t.Fatalf("request = %+v", req)
		}
		if f.find("work") != nil {
			t.Fatal("the profile is still there")
		}
		aiWantOut(t, e, "deleted credential profile work")
	})
	t.Run("rm json", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, false, "", nil)
		aiWantStatus(t, e, aiRun(t, e, "ai", "profile", "rm", "work"), 0)
		var got api.CredentialProfileDeletedResponse
		if err := json.Unmarshal(e.stdout.Bytes(), &got); err != nil || !got.OK || !got.Success || got.Type != api.TypeCredentialProfileDeleted {
			t.Fatalf("stdout %q: %v", e.stdout.String(), err)
		}
	})
	errors := []struct {
		name  string
		setup func(*aiCLIFake)
		args  []string
		want  []string
	}{
		{"rm the default", nil, []string{"ai", "profile", "rm", "main"}, []string{"is_default", "make another one the default first"}},
		{"rm one an environment names", func(f *aiCLIFake) { f.inUse["work"] = true }, []string{"ai", "profile", "rm", "work"}, []string{"in_use", "an environment still names", "work"}},
		{"rm an unknown one", nil, []string{"ai", "profile", "rm", "nope"}, []string{"credential_profile_not_found", "no such credential profile"}},
		{"default of an unknown one", nil, []string{"ai", "profile", "default", "nope"}, []string{"credential_profile_not_found"}},
	}
	for _, tc := range errors {
		for _, tty := range []bool{true, false} {
			t.Run(tc.name, func(t *testing.T) {
				f := newAICLIFake(t)
				if tc.setup != nil {
					tc.setup(f)
				}
				e := aiCLIEnv(t, f, tty, "", nil)
				aiWantStatus(t, e, aiRun(t, e, tc.args...), 1)
				aiWantOut(t, e, tc.want...)
			})
		}
	}
}

func TestAISetKeyValueSources(t *testing.T) {
	cases := []struct {
		name  string
		tty   bool
		stdin string
		term  func() *envCLITerminal
		args  []string
		want  string
	}{
		{"stdin, no terminal", false, aiPlantStdin + "\n", nil, nil, aiPlantStdin},
		{"stdin, crlf", false, aiPlantStdin + "\r\n", nil, nil, aiPlantStdin},
		{"stdin, no line ending", false, aiPlantStdin, nil, nil, aiPlantStdin},
		{"dash argument", true, aiPlantStdin + "\n", nil, []string{"-"}, aiPlantStdin},
		{"value-file dash", true, aiPlantStdin + "\n", nil, []string{"--value-file", "-"}, aiPlantStdin},
		{"value-file", true, "", nil, nil, aiPlantFile},
		{"prompt", true, "", func() *envCLITerminal { return &envCLITerminal{secrets: []string{aiPlantTTY}} }, nil, aiPlantTTY},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newAICLIFake(t)
			var term Terminal
			var fake *envCLITerminal
			if tc.term != nil {
				fake = tc.term()
				term = fake
			}
			e := aiCLIEnv(t, f, tc.tty, tc.stdin, term)
			args := []string{"ai", "profile", "set-key", "work", "anthropic-api-key"}
			args = append(args, tc.args...)
			if tc.name == "value-file" {
				args = append(args, "--value-file", aiWrite(t, "key", aiPlantFile+"\n"))
			}
			aiWantStatus(t, e, aiRun(t, e, args...), 0)
			req := f.only(t)
			if req.Method != http.MethodPut || req.Path != aiBase+"/work/keys/anthropic-api-key" {
				t.Fatalf("request = %+v", req)
			}
			if body := aiBody(t, req); body["value"] != tc.want {
				t.Fatalf("the server got %v, want the planted value", body["value"])
			}
			if fake != nil && fake.reads != 1 {
				t.Fatalf("prompt reads = %d, want 1", fake.reads)
			}
		})
	}
}

// TestAISetKeyPromptText proves the prompt text names
// what is asked for, never the value.
func TestAISetKeyPromptText(t *testing.T) {
	f := newAICLIFake(t)
	e := aiCLIEnv(t, f, true, "", &envCLITerminal{secrets: []string{aiPlantTTY}})
	aiWantStatus(t, e, aiRun(t, e, "ai", "profile", "set-key", "work", "anthropic-api-key"), 0)
	aiWantOut(t, e, "key (not shown)")
}

func TestAISetKeyRefusesAValueOnTheCommandLine(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{"set-key positional", []string{"ai", "profile", "set-key", "work", "anthropic-api-key", aiPlantArgv}},
		{"set-api positional", []string{"ai", "profile", "set-api", "work", "STRIPE_KEY", aiPlantArgv, "--base-url", "https://api.stripe.com/v1"}},
		{"add-account positional", []string{"ai", "add-account", "anthropic-api-key", aiPlantArgv}},
	}
	for _, tc := range cases {
		for _, tty := range []bool{true, false} {
			t.Run(tc.name, func(t *testing.T) {
				f := newAICLIFake(t)
				// Standard input holds a good value: the refusal still comes first.
				e := aiCLIEnv(t, f, tty, aiPlantStdin+"\n", nil)
				aiWantStatus(t, e, aiRunArgv(t, e, tc.args...), 2)
				aiWantOut(t, e, "never taken from the command line", "--value-file")
				aiWantNoRequest(t, f)
			})
		}
	}
}

func TestAISetKeyKeepCurrent(t *testing.T) {
	for _, keep := range []bool{false, true} {
		name := "replaces"
		if keep {
			name = "keeps the old key as another account"
		}
		t.Run(name, func(t *testing.T) {
			f := newAICLIFake(t)
			e := aiCLIEnv(t, f, true, aiPlantKey+"\n", nil)
			args := []string{"ai", "profile", "set-key", "work", "anthropic-api-key"}
			if keep {
				args = append(args, "--keep-current")
			}
			aiWantStatus(t, e, aiRun(t, e, args...), 0)
			body := aiBody(t, f.only(t))
			if got, _ := body["keepCurrent"].(bool); got != keep {
				t.Fatalf("keepCurrent = %v in %v, want %v", got, body, keep)
			}
			if _, present := body["keepCurrent"]; present != keep {
				t.Fatalf("keepCurrent present = %v, want %v", present, keep)
			}
			// The fake does what the API does with it: three accounts, one replaced,
			// or the old one kept as a fourth.
			want := 3
			if keep {
				want = 4
			}
			if got := len(f.find("work").keys["anthropic-api-key"]); got != want {
				t.Fatalf("accounts = %d, want %d", got, want)
			}
			if keep {
				aiWantOut(t, e, "previous key stays as another account")
			}
		})
	}
}

func TestAISetKeyErrors(t *testing.T) {
	t.Run("a sign-in is not an API key", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, true, aiPlantKey+"\n", nil)
		aiWantStatus(t, e, aiRun(t, e, "ai", "profile", "set-key", "work", "claude-subscription"), 1)
		aiWantOut(t, e, "not_an_api_key", "claude-subscription", "never stores")
	})
	t.Run("a sign-in is not an API key, json", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, false, aiPlantKey+"\n", nil)
		aiWantStatus(t, e, aiRun(t, e, "ai", "profile", "set-key", "work", "codex-bedrock"), 1)
		var event struct {
			Event, Error, Code string
			Status             int
		}
		if err := json.Unmarshal(e.stdout.Bytes(), &event, json.MatchCaseInsensitiveNames(true)); err != nil {
			t.Fatalf("stdout %q: %v", e.stdout.String(), err)
		}
		if event.Code != "not_an_api_key" || event.Status != 400 || !strings.Contains(event.Error, "codex-bedrock") {
			t.Fatalf("event = %+v", event)
		}
	})
	t.Run("an unknown profile", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, true, aiPlantKey+"\n", nil)
		aiWantStatus(t, e, aiRun(t, e, "ai", "profile", "set-key", "nope", "anthropic-api-key"), 1)
		aiWantOut(t, e, "no such credential profile")
	})
	local := []struct {
		name  string
		stdin string
		args  []string
		want  string
	}{
		{"an unknown credential", aiPlantKey, []string{"set-key", "work", "nope-key"}, "is not a credential id"},
		{"a value with a space", "two words", []string{"set-key", "work", "anthropic-api-key"}, "not acceptable"},
		{"an empty value", "\n", []string{"set-key", "work", "anthropic-api-key"}, "must not be empty"},
		{"no value at all", "", []string{"set-key", "work", "anthropic-api-key"}, "must not be empty"},
		{"too long a value", strings.Repeat("k", credprofiles.MaxValueLen+1), []string{"set-key", "work", "anthropic-api-key"}, "at most 8192"},
		{"a file that is not there", "", []string{"set-key", "work", "anthropic-api-key", "--value-file", "/nonexistent/key"}, "cannot open the file"},
		{"two sources", aiPlantKey, []string{"set-key", "work", "anthropic-api-key", "-", "--value-file", "key.txt"}, "once"},
	}
	for _, tc := range local {
		t.Run(tc.name, func(t *testing.T) {
			f := newAICLIFake(t)
			e := aiCLIEnv(t, f, true, tc.stdin, nil)
			aiWantStatus(t, e, aiRun(t, e, append([]string{"ai", "profile"}, tc.args...)...), 2)
			aiWantOut(t, e, tc.want)
			aiWantNoRequest(t, f)
			if strings.Contains(aiOut(e), "two words") {
				t.Errorf("the value is in the message: %q", aiOut(e))
			}
		})
	}
}

func TestAIRmKey(t *testing.T) {
	f := newAICLIFake(t)
	e := aiCLIEnv(t, f, true, "", nil)
	aiWantStatus(t, e, aiRun(t, e, "ai", "profile", "rm-key", "work", "anthropic-api-key"), 0)
	req := f.only(t)
	if req.Method != http.MethodDelete || req.Path != aiBase+"/work/keys/anthropic-api-key" {
		t.Fatalf("request = %+v", req)
	}
	if len(f.find("work").keys) != 0 {
		t.Fatal("the key is still there")
	}
	aiWantOut(t, e, "removed anthropic-api-key from work")
	// A sign-in id is accepted: the server removes nothing and says nothing.
	f = newAICLIFake(t)
	e = aiCLIEnv(t, f, false, "", nil)
	aiWantStatus(t, e, aiRun(t, e, "ai", "profile", "rm-key", "work", "claude-subscription"), 0)
	f = newAICLIFake(t)
	e = aiCLIEnv(t, f, true, "", nil)
	aiWantStatus(t, e, aiRun(t, e, "ai", "profile", "rm-key", "work", "nope-key"), 2)
	aiWantNoRequest(t, f)
}

func TestAISetAPI(t *testing.T) {
	t.Run("set", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, true, aiPlantAPI+"\n", nil)
		aiWantStatus(t, e, aiRun(t, e, "ai", "profile", "set-api", "work", "STRIPE_KEY", "--base-url", "https://api.stripe.com/v1"), 0)
		req := f.only(t)
		if req.Method != http.MethodPut || req.Path != aiBase+"/work/custom-apis/STRIPE_KEY" {
			t.Fatalf("request = %+v", req)
		}
		body := aiBody(t, req)
		if body["value"] != aiPlantAPI || body["baseUrl"] != "https://api.stripe.com/v1" {
			t.Fatalf("body = %v", body)
		}
		aiWantOut(t, e, "set custom API STRIPE_KEY on work")
	})
	t.Run("the server refuses the URL", func(t *testing.T) {
		f := newAICLIFake(t)
		f.failSuffix, f.failStatus, f.failCode = "/custom-apis/STRIPE_KEY", 400, "invalid_url"
		e := aiCLIEnv(t, f, true, aiPlantAPI+"\n", nil)
		aiWantStatus(t, e, aiRun(t, e, "ai", "profile", "set-api", "work", "STRIPE_KEY", "--base-url", "http://10.0.0.1/x"), 1)
		aiWantOut(t, e, "invalid_url")
	})
	local := []struct {
		name string
		args []string
		want string
	}{
		{"no base URL", []string{"set-api", "work", "STRIPE_KEY"}, "--base-url is required"},
		{"a lower-case name", []string{"set-api", "work", "stripe", "--base-url", "https://api.stripe.com/v1"}, "NAME"},
		{"a reserved name", []string{"set-api", "work", "ANTHROPIC_BASE_URL", "--base-url", "https://api.stripe.com/v1"}, "NAME"},
		{"rm-api bad name", []string{"rm-api", "work", "stripe"}, "NAME"},
	}
	for _, tc := range local {
		t.Run(tc.name, func(t *testing.T) {
			f := newAICLIFake(t)
			e := aiCLIEnv(t, f, true, aiPlantAPI+"\n", nil)
			aiWantStatus(t, e, aiRun(t, e, append([]string{"ai", "profile"}, tc.args...)...), 2)
			aiWantOut(t, e, tc.want)
			aiWantNoRequest(t, f)
		})
	}
	t.Run("rm-api", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, true, "", nil)
		aiWantStatus(t, e, aiRun(t, e, "ai", "profile", "rm-api", "main", "STRIPE_KEY"), 0)
		req := f.only(t)
		if req.Method != http.MethodDelete || req.Path != aiBase+"/main/custom-apis/STRIPE_KEY" {
			t.Fatalf("request = %+v", req)
		}
		aiWantOut(t, e, "removed custom API STRIPE_KEY from main")
	})
}

// aiLastRequest returns the last request of the fake.
func aiLastRequest(t *testing.T, f *aiCLIFake) aiCLIRequest {
	t.Helper()
	reqs := f.requests()
	if len(reqs) == 0 {
		t.Fatal("no request")
	}
	return reqs[len(reqs)-1]
}

func TestAIAccounts(t *testing.T) {
	t.Run("the default profile is the one the owner marked, not the first", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, true, "", nil)
		aiWantStatus(t, e, aiRun(t, e, "ai", "accounts", "openai-api-key"), 0)
		reqs := f.requests()
		if len(reqs) != 2 || reqs[0].Path != aiBase {
			t.Fatalf("requests = %v", reqs)
		}
		if got := aiLastRequest(t, f); got.Method != http.MethodGet || got.Path != aiBase+"/"+aiTestProfile2+"/accounts/openai-api-key" {
			t.Fatalf("last request = %+v", got)
		}
		aiWantOut(t, e, "…cccc")
	})
	t.Run("a named profile is used as given", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, true, "", nil)
		aiWantStatus(t, e, aiRun(t, e, "ai", "accounts", "anthropic-api-key", "--profile", "work"), 0)
		reqs := f.requests()
		if len(reqs) != 1 || reqs[0].Path != aiBase+"/work/accounts/anthropic-api-key" {
			t.Fatalf("requests = %v", reqs)
		}
		out := e.stdout.String()
		for _, want := range []string{"…aaaa", "…bbbb", aiTestAcct1, aiTestAcct2, aiTestAcct3} {
			if !strings.Contains(out, want) {
				t.Errorf("table lacks %q:\n%s", want, out)
			}
		}
		lines := strings.Split(strings.TrimSpace(out), "\n")
		if len(lines) != 4 || !strings.Contains(lines[1], "*") || strings.Contains(lines[2], "*") || strings.Contains(lines[3], "*") {
			t.Errorf("only the first account is in use:\n%s", out)
		}
	})
	t.Run("a profile named by id", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, true, "", nil)
		aiWantStatus(t, e, aiRun(t, e, "ai", "accounts", "anthropic-api-key", "--profile", aiTestProfile1), 0)
		if got := aiLastRequest(t, f); got.Path != aiBase+"/"+aiTestProfile1+"/accounts/anthropic-api-key" {
			t.Fatalf("path = %q", got.Path)
		}
	})
	t.Run("json", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, false, "", nil)
		aiWantStatus(t, e, aiRun(t, e, "ai", "accounts", "anthropic-api-key", "--profile", "work"), 0)
		var got api.CredentialAccountsResponse
		if err := json.Unmarshal(e.stdout.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		if got.Type != api.TypeCredentialAccountList || got.Credential != "anthropic-api-key" || len(got.Accounts) != 3 || !got.Accounts[0].Active {
			t.Fatalf("answer = %+v", got)
		}
	})
	t.Run("no default profile", func(t *testing.T) {
		f := newAICLIFake(t)
		f.find("main").isDefault = false
		e := aiCLIEnv(t, f, true, "", nil)
		aiWantStatus(t, e, aiRun(t, e, "ai", "accounts", "openai-api-key"), 1)
		aiWantOut(t, e, "no default credential profile")
	})
	t.Run("an unknown credential", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, true, "", nil)
		aiWantStatus(t, e, aiRun(t, e, "ai", "accounts", "nope-key"), 2)
		aiWantNoRequest(t, f)
	})
}

func TestAISwitch(t *testing.T) {
	cases := []struct {
		name    string
		account string
		active  int // index of the account in use afterwards
		acct    string
	}{
		{"by number", "2", 1, aiTestAcct2},
		{"by the last characters", "bbbb", 1, aiTestAcct2},
		{"by the label", "…bbbb", 1, aiTestAcct2},
		{"by id", aiTestAcct3, 2, aiTestAcct3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newAICLIFake(t)
			e := aiCLIEnv(t, f, true, "", nil)
			aiWantStatus(t, e, aiRun(t, e, "ai", "switch", "anthropic-api-key", tc.account, "--profile", "work"), 0)
			req := f.only(t)
			if req.Method != http.MethodPut || req.Path != aiBase+"/work/accounts/anthropic-api-key/"+tc.acct+"/active" {
				t.Fatalf("request = %+v", req)
			}
			for i, acc := range f.find("work").keys["anthropic-api-key"] {
				if acc.active != (i == tc.active) {
					t.Fatalf("account %d active = %v", i, acc.active)
				}
			}
			aiWantOut(t, e, "now uses account")
		})
	}
	t.Run("on the default profile", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, false, "", nil)
		aiWantStatus(t, e, aiRun(t, e, "ai", "switch", "openai-api-key", "1"), 0)
		if req := f.only(t); req.Path != aiBase+"/"+aiTestProfile2+"/accounts/openai-api-key/"+aiTestAcct1+"/active" {
			t.Fatalf("request = %+v", req)
		}
		var got api.CredentialAccountsResponse
		if err := json.Unmarshal(e.stdout.Bytes(), &got); err != nil || got.ProfileID != aiTestProfile2 {
			t.Fatalf("stdout %q: %v", e.stdout.String(), err)
		}
	})
	for _, tc := range []struct{ name, account, want string }{
		{"ambiguous tail", "aaaa", "fits 2 accounts"},
		{"no such number", "9", "no account"},
		{"no such tail", "zzzz", "no account"},
		{"empty", "…", "no account"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newAICLIFake(t)
			e := aiCLIEnv(t, f, true, "", nil)
			aiWantStatus(t, e, aiRun(t, e, "ai", "switch", "anthropic-api-key", tc.account, "--profile", "work"), 1)
			aiWantOut(t, e, tc.want)
			if got := f.writes(); len(got) != 0 {
				t.Fatalf("writes = %v, want none", got)
			}
		})
	}
}

func TestAIAddAccount(t *testing.T) {
	f := newAICLIFake(t)
	e := aiCLIEnv(t, f, true, aiPlantKey+"\n", nil)
	aiWantStatus(t, e, aiRun(t, e, "ai", "add-account", "anthropic-api-key", "--profile", "work"), 0)
	req := f.only(t)
	if req.Method != http.MethodPost || req.Path != aiBase+"/work/accounts/anthropic-api-key" {
		t.Fatalf("request = %+v", req)
	}
	body := aiBody(t, req)
	if body["value"] != aiPlantKey {
		t.Fatalf("the server got %v", body["value"])
	}
	if _, present := body["keepCurrent"]; present {
		t.Fatalf("keepCurrent is not for adding an account: %v", body)
	}
	accounts := f.find("work").keys["anthropic-api-key"]
	if len(accounts) != 4 || !accounts[0].active || accounts[3].active {
		t.Fatalf("the new account is not ready and unused: %+v", accounts)
	}
	aiWantOut(t, e, "added account 4", "bbraft ai switch anthropic-api-key 4")
	// On the default profile, from a file, in JSON.
	f = newAICLIFake(t)
	e = aiCLIEnv(t, f, false, "", nil)
	aiWantStatus(t, e, aiRun(t, e, "ai", "add-account", "openai-api-key", "--value-file", aiWrite(t, "k", aiPlantFile)), 0)
	if got := aiLastRequest(t, f); got.Method != http.MethodPost || got.Path != aiBase+"/"+aiTestProfile2+"/accounts/openai-api-key" {
		t.Fatalf("request = %+v", got)
	}
	var got api.CredentialAccountsResponse
	if err := json.Unmarshal(e.stdout.Bytes(), &got); err != nil || len(got.Accounts) != 2 {
		t.Fatalf("stdout %q: %v", e.stdout.String(), err)
	}
	// A sign-in is refused by the server.
	f = newAICLIFake(t)
	e = aiCLIEnv(t, f, true, aiPlantKey+"\n", nil)
	aiWantStatus(t, e, aiRun(t, e, "ai", "add-account", "chatgpt-subscription", "--profile", "work"), 1)
	aiWantOut(t, e, "not_an_api_key")
}

func TestAIForgetAccount(t *testing.T) {
	f := newAICLIFake(t)
	e := aiCLIEnv(t, f, true, "", nil)
	aiWantStatus(t, e, aiRun(t, e, "ai", "forget-account", "anthropic-api-key", "1", "--profile", "work"), 0)
	req := f.only(t)
	if req.Method != http.MethodDelete || req.Path != aiBase+"/work/accounts/anthropic-api-key/"+aiTestAcct1 {
		t.Fatalf("request = %+v", req)
	}
	accounts := f.find("work").keys["anthropic-api-key"]
	if len(accounts) != 2 || !accounts[0].active {
		t.Fatalf("accounts = %+v", accounts)
	}
	aiWantOut(t, e, "forgot account 1")
	// The last account removes the credential.
	f = newAICLIFake(t)
	e = aiCLIEnv(t, f, false, "", nil)
	aiWantStatus(t, e, aiRun(t, e, "ai", "forget-account", "openai-api-key", "…cccc"), 0)
	if got := aiLastRequest(t, f); got.Path != aiBase+"/"+aiTestProfile2+"/accounts/openai-api-key/"+aiTestAcct1 {
		t.Fatalf("request = %+v", got)
	}
	var got api.CredentialAccountsResponse
	if err := json.Unmarshal(e.stdout.Bytes(), &got); err != nil || len(got.Accounts) != 0 {
		t.Fatalf("stdout %q: %v", e.stdout.String(), err)
	}
}

func TestAIResolveAccount(t *testing.T) {
	accounts := []api.CredentialAccountWire{
		{ID: "id-one", Label: "…aaaa"}, {ID: "id-two", Label: "…bbbb"}, {ID: "id-three", Label: "…aaaa"}, {ID: "1234", Label: "…9999"},
	}
	cases := []struct {
		ref    string
		number int // 0: an error
		errHas string
	}{
		{"1", 1, ""}, {"2", 2, ""}, {"3", 3, ""}, {"4", 4, ""}, {"5", 0, "no account"}, {"0", 0, "no account"},
		{"id-two", 2, ""}, {"1234", 4, ""}, // an id wins over a tail
		{"bbbb", 2, ""}, {"…bbbb", 2, ""}, {"b", 2, ""}, {"9999", 4, ""},
		{"aaaa", 0, "fits 2"}, {"a", 0, "fits 2"},
		{"", 0, "no account"}, {"…", 0, "no account"}, {"zzzz", 0, "no account"},
	}
	for _, tc := range cases {
		t.Run(tc.ref, func(t *testing.T) {
			acc, number, err := aiResolveAccount(accounts, tc.ref)
			if tc.number == 0 {
				if err == nil || !strings.Contains(err.Error(), tc.errHas) {
					t.Fatalf("err = %v, want one with %q", err, tc.errHas)
				}
				return
			}
			if err != nil || number != tc.number || acc.ID != accounts[tc.number-1].ID {
				t.Fatalf("got %v %d %v, want account %d", acc, number, err, tc.number)
			}
		})
	}
}

func TestAICompletion(t *testing.T) {
	find := func(t *testing.T, env *cliTestEnv, path ...string) *cobra.Command {
		t.Helper()
		cmd, _, err := env.app.root.Find(path)
		if err != nil || cmd.ValidArgsFunction == nil {
			t.Fatalf("find %v: %v (completion %v)", path, err, cmd != nil && cmd.ValidArgsFunction != nil)
		}
		return cmd
	}
	t.Run("profile names", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, true, "", nil)
		for _, path := range [][]string{
			{"ai", "profile", "default"}, {"ai", "profile", "rename"}, {"ai", "profile", "rm"},
			{"ai", "profile", "set-key"}, {"ai", "profile", "rm-key"}, {"ai", "profile", "set-api"}, {"ai", "profile", "rm-api"},
		} {
			cmd := find(t, e, path...)
			got, directive := cmd.ValidArgsFunction(cmd, nil, "")
			if directive != cobra.ShellCompDirectiveNoFileComp || !slices.Equal(completionIDs(got), []string{"main", "work"}) {
				t.Errorf("%v = %v, %v", path, got, directive)
			}
		}
		cmd := find(t, e, "ai", "profile", "rm")
		if got, _ := cmd.ValidArgsFunction(cmd, []string{"work"}, ""); len(got) != 0 {
			t.Errorf("the second argument completes %v", got)
		}
	})
	t.Run("credential ids", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, true, "", nil)
		for _, tc := range []struct {
			path []string
			args []string
			keys bool
		}{
			{[]string{"ai", "profile", "set-key"}, []string{"work"}, true},
			{[]string{"ai", "profile", "rm-key"}, []string{"work"}, false},
			{[]string{"ai", "accounts"}, nil, false},
			{[]string{"ai", "switch"}, nil, false},
			{[]string{"ai", "add-account"}, nil, true},
			{[]string{"ai", "forget-account"}, nil, false},
		} {
			cmd := find(t, e, tc.path...)
			got, directive := cmd.ValidArgsFunction(cmd, tc.args, "")
			want := credprofiles.IDs()
			if tc.keys {
				want = credprofiles.APIKeyIDs()
			}
			if directive != cobra.ShellCompDirectiveNoFileComp || !slices.Equal(got, want) {
				t.Errorf("%v = %v", tc.path, got)
			}
		}
		if reqs := f.requests(); len(reqs) != 0 {
			t.Errorf("credential ids need no request: %v", reqs)
		}
	})
	t.Run("accounts", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, true, "", nil)
		for _, path := range [][]string{{"ai", "switch"}, {"ai", "forget-account"}} {
			cmd := find(t, e, path...)
			if err := cmd.Flags().Set("profile", "work"); err != nil {
				t.Fatal(err)
			}
			got, _ := cmd.ValidArgsFunction(cmd, []string{"anthropic-api-key"}, "")
			if len(got) != 3 || got[0] != "1\t…aaaa (in use)" || got[1] != "2\t…bbbb" {
				t.Errorf("%v = %q", path, got)
			}
			aiNoPlants(t, "completions", got...)
		}
	})
	t.Run("the profile flag", func(t *testing.T) {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, true, "", nil)
		cmd, _, err := e.app.root.Find([]string{"ai", "accounts"})
		if err != nil {
			t.Fatal(err)
		}
		complete, ok := cmd.GetFlagCompletionFunc("profile")
		if !ok {
			t.Fatal("--profile has no completion")
		}
		got, _ := complete(cmd, nil, "")
		if !slices.Equal(completionIDs(got), []string{"main", "work"}) {
			t.Errorf("--profile = %v", got)
		}
		cmd, _, err = e.app.root.Find([]string{"ai", "profile", "new"})
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := cmd.GetFlagCompletionFunc("copy-from"); !ok {
			t.Fatal("--copy-from has no completion")
		}
	})
	t.Run("a failure offers nothing", func(t *testing.T) {
		f := newAICLIFake(t)
		f.failSuffix, f.failStatus, f.failCode = "credential-profiles", 500, "internal"
		e := aiCLIEnv(t, f, true, "", nil)
		cmd := find(t, e, "ai", "profile", "rm")
		if got, directive := cmd.ValidArgsFunction(cmd, nil, ""); len(got) != 0 || directive != cobra.ShellCompDirectiveNoFileComp {
			t.Errorf("got %v, %v", got, directive)
		}
	})
}

// TestAINoValueInAnyOutput runs every command that carries a secret value
// against a server that refuses it with each status, and one that answers with a
// broken connection: no planted value is in any output, and the refusal is
// reported.
func TestAINoValueInAnyOutput(t *testing.T) {
	cases := []struct {
		name   string
		suffix string
		args   []string
	}{
		{"set-key", "/keys/anthropic-api-key", []string{"ai", "profile", "set-key", "work", "anthropic-api-key"}},
		{"set-key keep", "/keys/anthropic-api-key", []string{"ai", "profile", "set-key", "work", "anthropic-api-key", "--keep-current"}},
		{"set-api", "/custom-apis/STRIPE_KEY", []string{"ai", "profile", "set-api", "work", "STRIPE_KEY", "--base-url", "https://api.stripe.com/v1"}},
		{"add-account", "/accounts/anthropic-api-key", []string{"ai", "add-account", "anthropic-api-key", "--profile", "work"}},
	}
	for _, tc := range cases {
		for _, status := range []int{400, 404, 409, 500} {
			for _, tty := range []bool{true, false} {
				t.Run(tc.name, func(t *testing.T) {
					f := newAICLIFake(t)
					f.failSuffix, f.failStatus, f.failCode = tc.suffix, status, "invalid_request"
					e := aiCLIEnv(t, f, tty, aiPlantKey+"\n", nil)
					aiWantStatus(t, e, aiRun(t, e, tc.args...), 1)
				})
			}
		}
		t.Run(tc.name+" transport", func(t *testing.T) {
			env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
				if hj, ok := w.(http.Hijacker); ok {
					if conn, _, err := hj.Hijack(); err == nil {
						_ = conn.Close()
					}
				}
			}, func(o *Options) { o.Stdin = strings.NewReader(aiPlantKey + "\n") })
			aiWantStatus(t, env, aiRun(t, env, tc.args...), 1)
		})
	}
}

// TestAISuccessOutputHoldsNoValue runs every success path in both formats with
// planted values on every input: nothing printed holds one.
func TestAISuccessOutputHoldsNoValue(t *testing.T) {
	for _, tty := range []bool{true, false} {
		for _, args := range [][]string{
			{"ai", "profiles"},
			{"ai", "profile", "set-key", "work", "anthropic-api-key", "--keep-current"},
			{"ai", "profile", "set-key", "work", "openrouter-api-key"},
			{"ai", "profile", "set-api", "work", "STRIPE_KEY", "--base-url", "https://api.stripe.com/v1"},
			{"ai", "add-account", "anthropic-api-key", "--profile", "work"},
			{"ai", "accounts", "anthropic-api-key", "--profile", "work"},
			{"ai", "switch", "anthropic-api-key", "2", "--profile", "work"},
			{"ai", "forget-account", "anthropic-api-key", "1", "--profile", "work"},
			{"ai", "profile", "new", "team", "--copy-from", "work"},
		} {
			f := newAICLIFake(t)
			e := aiCLIEnv(t, f, tty, aiPlantKey+"\n", nil)
			if status := aiRun(t, e, args...); status != 0 {
				t.Errorf("%v: status %d: %s", args, status, aiOut(e))
			}
		}
	}
}

func TestAIGroupNeedsASubcommand(t *testing.T) {
	for _, args := range [][]string{{"ai"}, {"ai", "profile"}} {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, true, "", nil)
		aiWantStatus(t, e, aiRun(t, e, args...), 2)
		aiWantNoRequest(t, f)
	}
}

// TestAINoValueFlag proves there is no flag that takes a value: the parser
// refuses it, with no request and without echoing it.
func TestAINoValueFlag(t *testing.T) {
	for _, args := range [][]string{
		{"ai", "profile", "set-key", "work", "anthropic-api-key", "--value", aiPlantArgv},
		{"ai", "profile", "set-api", "work", "STRIPE_KEY", "--value=" + aiPlantArgv, "--base-url", "https://api.stripe.com/v1"},
		{"ai", "add-account", "anthropic-api-key", "--value", aiPlantArgv},
	} {
		f := newAICLIFake(t)
		e := aiCLIEnv(t, f, true, aiPlantStdin+"\n", nil)
		aiWantStatus(t, e, aiRunArgv(t, e, args...), 2)
		aiWantNoRequest(t, f)
	}
}
