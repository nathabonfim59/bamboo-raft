package cli

import (
	"encoding/json/v2"
	"strconv"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// jsonObject decodes the single JSON line of stdout.
func envCLIJSON(t *testing.T, e *cliTestEnv) map[string]any {
	t.Helper()
	lines := cliTestJSONLines(t, e.stdout)
	if len(lines) != 1 {
		t.Fatalf("stdout has %d JSON lines, want 1: %q", len(lines), e.stdout.String())
	}
	return lines[0]
}

// lastJSON returns the last JSON line of stdout.
func envCLILastJSON(t *testing.T, e *cliTestEnv) map[string]any {
	t.Helper()
	lines := cliTestJSONLines(t, e.stdout)
	if len(lines) == 0 {
		t.Fatalf("stdout has no JSON line: %q", e.stdout.String())
	}
	return lines[len(lines)-1]
}

// TestEnvListRedacted proves list prints names and sizes and no planted value,
// in text and in JSON.
func TestEnvListRedacted(t *testing.T) {
	t.Run("json", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "", nil)
		if status := envCLIRun(t, e, nil, "env", "list"); status != 0 {
			t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
		}
		out := envCLIJSON(t, e)
		if out["redacted"] != true || out["type"] != "environments.list" {
			t.Fatalf("envelope = %v", out)
		}
		first := out["environments"].([]any)[0].(map[string]any)
		vars := first["variables"].([]any)
		if len(vars) != 2 || vars[0] != "API_TOKEN" || vars[1] != "PLAIN" {
			t.Errorf("variables = %v, want the two names", vars)
		}
		file := first["secretFiles"].([]any)[0].(map[string]any)
		if file["path"] != ".config/sa.json" || int(file["bytes"].(float64)) != len(envPlantFile) {
			t.Errorf("secret file = %v", file)
		}
		repo := first["selectedRepositories"].([]any)[0].(map[string]any)
		if int(repo["setupScriptBytes"].(float64)) != len(envPlantScript) || repo["fullName"] != "acme/web" {
			t.Errorf("repository = %v", repo)
		}
		for _, banned := range []string{"envContents", "contents", "setupScript"} {
			if _, ok := first[banned]; ok {
				t.Errorf("member %q is in the redacted environment", banned)
			}
		}
	})
	t.Run("text", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, true, "", nil)
		if status := envCLIRun(t, e, nil, "env", "list"); status != 0 {
			t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
		}
		for _, want := range []string{"NAME", "base", "staging", "*", "github,secrets"} {
			if !strings.Contains(e.stdout.String(), want) {
				t.Errorf("table lacks %q:\n%s", want, e.stdout.String())
			}
		}
	})
}

// TestEnvShowReveal proves --reveal prints the API's contents and nothing
// derived, and that the same command without it prints none.
func TestEnvShowReveal(t *testing.T) {
	for _, tc := range []struct {
		name string
		tty  bool
	}{{"text", true}, {"json", false}} {
		t.Run(tc.name+" hidden", func(t *testing.T) {
			e := newEnvCLIEnv(t, newEnvCLIFake(t), tc.tty, "", nil)
			if status := envCLIRun(t, e, nil, "env", "show", "base"); status != 0 {
				t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
			}
			if !strings.Contains(e.stdout.String(), "API_TOKEN") {
				t.Errorf("names are missing: %q", e.stdout.String())
			}
		})
		t.Run(tc.name+" revealed", func(t *testing.T) {
			e := newEnvCLIEnv(t, newEnvCLIFake(t), tc.tty, "", nil)
			if status := envCLIRun(t, e, envAllPlants, "env", "show", "base", "--reveal"); status != 0 {
				t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
			}
			for _, want := range []string{envPlantVar, envPlantFile, envPlantScript, envPlantScript2} {
				if !strings.Contains(e.stdout.String(), want) {
					t.Errorf("--reveal lacks %q", want)
				}
			}
		})
	}
	t.Run("default when ENV is left out", func(t *testing.T) {
		e := newEnvCLIEnv(t, newEnvCLIFake(t), true, "", nil)
		if status := envCLIRun(t, e, nil, "env", "show"); status != 0 {
			t.Fatalf("status = %d", status)
		}
		if !strings.Contains(e.stdout.String(), "name: base (default)") {
			t.Errorf("not the default: %q", e.stdout.String())
		}
	})
}

// TestEnvResolve proves a name is looked up, a uuid is not, and an unknown name
// sends no mutation.
func TestEnvResolve(t *testing.T) {
	t.Run("name", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "", nil)
		if status := envCLIRun(t, e, nil, "env", "var", "rm", "staging", "API_TOKEN"); status != 0 {
			t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
		}
		if len(f.find("GET", "/environments")) != 1 {
			t.Errorf("the list was not read once: %v", f.requests())
		}
		f.only(t, "DELETE", "/environments/"+envTestID2+"/vars/API_TOKEN")
	})
	t.Run("uuid skips the list", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "", nil)
		if status := envCLIRun(t, e, nil, "env", "var", "rm", envTestID2, "API_TOKEN"); status != 0 {
			t.Fatalf("status = %d", status)
		}
		if got := f.find("GET", "/environments"); len(got) != 0 {
			t.Errorf("the list was read for an id: %v", got)
		}
	})
	t.Run("unknown name", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "", nil)
		if status := envCLIRun(t, e, nil, "env", "var", "rm", "nope", "API_TOKEN"); status != 1 {
			t.Fatalf("status = %d, want 1", status)
		}
		if last := envCLILastJSON(t, e); last["code"] != "not_found" {
			t.Errorf("error = %v", last)
		}
		for _, r := range f.requests() {
			if r.Method != "GET" {
				t.Errorf("a mutation was sent: %v", r)
			}
		}
	})
}

// TestEnvCreateRenameDefaultDelete covers the plain environment commands: what
// they send and that the printed environment is redacted.
func TestEnvCreateRenameDefaultDelete(t *testing.T) {
	t.Run("create", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "", nil)
		if status := envCLIRun(t, e, nil, "env", "create", "qa"); status != 0 {
			t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
		}
		if got := f.only(t, "POST", "/environments").Body; got != `{"name":"qa"}` {
			t.Errorf("body = %s", got)
		}
		out := envCLIJSON(t, e)
		if out["type"] != "environment.created" || out["environment"].(map[string]any)["name"] != "qa" {
			t.Errorf("out = %v", out)
		}
	})
	t.Run("create conflict", func(t *testing.T) {
		e := newEnvCLIEnv(t, newEnvCLIFake(t), false, "", nil)
		if status := envCLIRun(t, e, nil, "env", "create", "base"); status != 1 {
			t.Fatalf("status = %d, want 1", status)
		}
		if last := envCLILastJSON(t, e); last["code"] != "conflict" || last["status"] != float64(409) {
			t.Errorf("error = %v", last)
		}
	})
	t.Run("bad names are usage errors with no request", func(t *testing.T) {
		for _, args := range [][]string{
			{"env", "create", "has space"}, {"env", "create", strings.Repeat("a", 65)}, {"env", "rename", "base", "a/b"},
		} {
			f := newEnvCLIFake(t)
			e := newEnvCLIEnv(t, f, false, "", nil)
			if status := envCLIRun(t, e, nil, args...); status != 2 {
				t.Errorf("%v: status = %d, want 2", args, status)
			}
			if n := len(f.requests()); n != 0 {
				t.Errorf("%v: %d requests, want 0", args, n)
			}
		}
	})
	t.Run("rename", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "", nil)
		if status := envCLIRun(t, e, nil, "env", "rename", "staging", "stage"); status != 0 {
			t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
		}
		if got := f.only(t, "PUT", "/environments/"+envTestID2).Body; got != `{"name":"stage"}` {
			t.Errorf("body = %s", got)
		}
		if out := envCLIJSON(t, e); out["redacted"] != true {
			t.Errorf("the changed environment is not redacted: %v", out)
		}
	})
	t.Run("default", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, true, "", nil)
		if status := envCLIRun(t, e, nil, "env", "default", "staging"); status != 0 {
			t.Fatalf("status = %d", status)
		}
		if got := f.only(t, "PUT", "/environments/"+envTestID2).Body; got != `{"isDefault":true}` {
			t.Errorf("body = %s", got)
		}
		if !strings.Contains(e.stdout.String(), "staging is now the default") {
			t.Errorf("stdout = %q", e.stdout.String())
		}
	})
}

// TestEnvDeleteConfirmation proves the confirmation rules of delete.
func TestEnvDeleteConfirmation(t *testing.T) {
	cases := []struct {
		name     string
		tty      bool
		stdin    string
		args     []string
		status   int
		requests int
	}{
		{"--yes", false, "", []string{"--yes"}, 0, 1},
		{"no terminal and no --yes", false, "", nil, 2, 0},
		{"terminal, answer yes", true, "y\n", nil, 0, 1},
		{"terminal, answer no", true, "n\n", nil, 1, 0},
		{"terminal, no answer", true, "", nil, 1, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newEnvCLIFake(t)
			e := newEnvCLIEnv(t, f, tc.tty, tc.stdin, nil)
			args := append([]string{"env", "delete", envTestID2}, tc.args...)
			if status := envCLIRun(t, e, nil, args...); status != tc.status {
				t.Fatalf("status = %d, want %d; stderr %q", status, tc.status, e.stderr.String())
			}
			if got := len(f.find("DELETE", "/environments/"+envTestID2)); got != tc.requests {
				t.Errorf("%d delete requests, want %d", got, tc.requests)
			}
		})
	}
	t.Run("the default is refused by the server", func(t *testing.T) {
		e := newEnvCLIEnv(t, newEnvCLIFake(t), false, "", nil)
		if status := envCLIRun(t, e, nil, "env", "delete", "base", "--yes"); status != 1 {
			t.Fatalf("status = %d, want 1", status)
		}
		if last := envCLILastJSON(t, e); last["code"] != "is_default" {
			t.Errorf("error = %v", last)
		}
	})
}

// TestEnvFlags proves only the flags given are sent, and none is a usage error.
func TestEnvFlags(t *testing.T) {
	f := newEnvCLIFake(t)
	e := newEnvCLIEnv(t, f, false, "", nil)
	if status := envCLIRun(t, e, nil, "env", "flags", "base", "--pass-github=false", "--safe-for-third-parties"); status != 0 {
		t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
	}
	var body map[string]any
	if err := json.Unmarshal([]byte(f.only(t, "PUT", "/environments/"+envTestID1).Body), &body); err != nil {
		t.Fatal(err)
	}
	if len(body) != 2 || body["passGithub"] != false || body["safeForThirdParties"] != true {
		t.Errorf("body = %v, want exactly passGithub=false and safeForThirdParties=true", body)
	}

	f2 := newEnvCLIFake(t)
	e2 := newEnvCLIEnv(t, f2, false, "", nil)
	if status := envCLIRun(t, e2, nil, "env", "flags", "base"); status != 2 {
		t.Errorf("no flag: status = %d, want 2", status)
	}
	if n := len(f2.requests()); n != 0 {
		t.Errorf("no flag: %d requests, want 0", n)
	}
}

// TestEnvVarSetSources proves the value of a variable comes from a file, from
// stdin or from the prompt, reaches only the PUT body, and shows up nowhere.
func TestEnvVarSetSources(t *testing.T) {
	cases := []struct {
		name  string
		args  []string
		stdin string
		term  *envCLITerminal
		want  string
	}{
		{"file, one line end is cut", nil, "", nil, envPlantVar},
		{"stdin", []string{"--from-file", "-"}, envPlantVar + "\r\n", nil, envPlantVar},
		{"prompt", []string{}, "", &envCLITerminal{secrets: []string{envPlantVar}}, envPlantVar},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newEnvCLIFake(t)
			var term Terminal
			if tc.term != nil {
				term = tc.term
			}
			e := newEnvCLIEnv(t, f, true, tc.stdin, term)
			args := []string{"env", "var", "set", "base", "NEW_VAR"}
			switch {
			case tc.args == nil:
				args = append(args, "--from-file", envCLIWrite(t, "value", envPlantVar+"\n"))
			default:
				args = append(args, tc.args...)
			}
			if status := envCLIRun(t, e, nil, args...); status != 0 {
				t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
			}
			req := f.only(t, "PUT", "/environments/"+envTestID1+"/vars/NEW_VAR")
			if req.Body != `{"value":"`+tc.want+`"}` {
				t.Errorf("body = %s, want the value alone", req.Body)
			}
			if !strings.Contains(e.stdout.String(), "set NEW_VAR in base: version") {
				t.Errorf("stdout = %q", e.stdout.String())
			}
			if tc.term != nil && tc.term.reads != 1 {
				t.Errorf("the prompt was read %d times, want 1", tc.term.reads)
			}
			for _, r := range f.requests() {
				if r.Path != req.Path {
					envCLINoPlants(t, "another request: "+r.Method+" "+r.Path+" "+r.Query, r.Body, r.Path, r.Query)
				}
			}
		})
	}
}

// TestEnvVarSetRefusals proves a value never comes from an argument, and every
// local refusal is exit 2 with no request and no planted value in the message.
func TestEnvVarSetRefusals(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{"value as a third argument", []string{"env", "var", "set", "base", "NEW_VAR", envPlantVar}},
		{"no source on a non-terminal", []string{"env", "var", "set", "base", "NEW_VAR"}},
		{"bad key", []string{"env", "var", "set", "base", "1BAD", "--from-file", "-"}},
		{"missing file", []string{"env", "var", "set", "base", "NEW_VAR", "--from-file", "/nonexistent/value"}},
		{"unknown value flag", []string{"env", "var", "set", "base", "NEW_VAR", "--value", "x"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newEnvCLIFake(t)
			e := newEnvCLIEnv(t, f, false, "", nil)
			// The third-argument case builds the plant into argv on purpose.
			e.app.SetArgs(tc.args)
			status := e.app.Run(t.Context())
			if status != 2 {
				t.Fatalf("status = %d, want 2; stderr %q", status, e.stderr.String())
			}
			envCLINoPlants(t, "stderr", e.stderr.String())
			envCLINoPlants(t, "stdout", e.stdout.String())
			if n := len(f.requests()); n != 0 {
				t.Errorf("%d requests, want 0", n)
			}
		})
	}
	t.Run("value with a NUL byte", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "", nil)
		path := envCLIWrite(t, "value", "a\x00b")
		if status := envCLIRun(t, e, nil, "env", "var", "set", "base", "NEW_VAR", "--from-file", path); status != 2 {
			t.Fatalf("status = %d, want 2", status)
		}
	})
	t.Run("stdin is read once", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "x", nil)
		path := envCLIWrite(t, "a", "a")
		status := envCLIRun(t, e, nil, "secrets", "set", "--env-file", "-", "--secret-file", "a="+"-", "--secret-file", "b=-")
		_ = path
		if status != 2 {
			t.Fatalf("status = %d, want 2", status)
		}
	})
}

// TestEnvVarRmListReplace covers the other variable commands.
func TestEnvVarRmListReplace(t *testing.T) {
	t.Run("rm", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "", nil)
		if status := envCLIRun(t, e, nil, "env", "var", "rm", "base", "API_TOKEN"); status != 0 {
			t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
		}
		f.only(t, "DELETE", "/environments/"+envTestID1+"/vars/API_TOKEN")
	})
	t.Run("rm of a name that is not there is the server's 404", func(t *testing.T) {
		e := newEnvCLIEnv(t, newEnvCLIFake(t), false, "", nil)
		if status := envCLIRun(t, e, nil, "env", "var", "rm", "base", "ABSENT"); status != 1 {
			t.Fatalf("status = %d, want 1", status)
		}
		if last := envCLILastJSON(t, e); last["code"] != "not_found" {
			t.Errorf("error = %v", last)
		}
	})
	t.Run("list shows names only", func(t *testing.T) {
		e := newEnvCLIEnv(t, newEnvCLIFake(t), true, "", nil)
		if status := envCLIRun(t, e, nil, "env", "var", "list", "base"); status != 0 {
			t.Fatalf("status = %d", status)
		}
		if got := e.stdout.String(); got != "API_TOKEN\nPLAIN\n" {
			t.Errorf("stdout = %q", got)
		}
	})
	t.Run("list --reveal prints the text as the server holds it", func(t *testing.T) {
		e := newEnvCLIEnv(t, newEnvCLIFake(t), true, "", nil)
		if status := envCLIRun(t, e, envAllPlants, "env", "var", "list", "base", "--reveal"); status != 0 {
			t.Fatalf("status = %d", status)
		}
		if got := e.stdout.String(); got != "API_TOKEN="+envPlantVar+"\nPLAIN=1\n" {
			t.Errorf("stdout = %q", got)
		}
	})
	t.Run("replace sends the whole text", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "", nil)
		path := envCLIWrite(t, ".env", "A="+envPlantDotenv+"\n")
		if status := envCLIRun(t, e, nil, "env", "var", "replace", "base", "--from-file", path); status != 0 {
			t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
		}
		req := f.only(t, "PUT", "/environments/"+envTestID1)
		if req.Body != `{"envContents":"A=`+envPlantDotenv+`\n"}` {
			t.Errorf("body = %s", req.Body)
		}
		if out := envCLIJSON(t, e); out["redacted"] != true {
			t.Errorf("not redacted: %v", out)
		}
	})
	t.Run("replace needs a file", func(t *testing.T) {
		e := newEnvCLIEnv(t, newEnvCLIFake(t), false, "", nil)
		if status := envCLIRun(t, e, nil, "env", "var", "replace", "base"); status != 2 {
			t.Fatalf("status = %d, want 2", status)
		}
	})
	t.Run("replace refuses text that is not UTF-8", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "", nil)
		path := envCLIWrite(t, ".env", "A=\xff\xfe\n")
		if status := envCLIRun(t, e, nil, "env", "var", "replace", "base", "--from-file", path); status != 2 {
			t.Fatalf("status = %d, want 2", status)
		}
		if n := len(f.requests()); n != 0 {
			t.Errorf("%d requests, want 0", n)
		}
	})
}

// TestEnvSecretFile covers list, set and rm of secret files.
func TestEnvSecretFile(t *testing.T) {
	t.Run("set reads the contents from a file and sends them as they are", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "", nil)
		path := envCLIWrite(t, "sa.json", "{\"k\":\""+envPlantNewFile+"\"}\n")
		if status := envCLIRun(t, e, nil, "env", "secret-file", "set", "base", ".config/new.json", "--from-file", path); status != 0 {
			t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
		}
		var body api.SecretFile
		if err := json.Unmarshal([]byte(f.only(t, "PUT", "/environments/"+envTestID1+"/secret-files").Body), &body); err != nil {
			t.Fatal(err)
		}
		if body.Path != ".config/new.json" || body.Contents != "{\"k\":\""+envPlantNewFile+"\"}\n" {
			t.Errorf("body = %+v", body)
		}
	})
	t.Run("set from stdin", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, envPlantNewFile, nil)
		if status := envCLIRun(t, e, nil, "env", "secret-file", "set", "base", "a", "--from-file", "-"); status != 0 {
			t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
		}
		if !strings.Contains(f.only(t, "PUT", "/environments/"+envTestID1+"/secret-files").Body, envPlantNewFile) {
			t.Error("the contents did not reach the server")
		}
	})
	t.Run("set needs a file, and refuses binary", func(t *testing.T) {
		for _, args := range [][]string{
			{"env", "secret-file", "set", "base", "a"},
			{"env", "secret-file", "set", "base", "a", "--from-file", envCLIWrite(t, "bin", "\xff\x00")},
			{"env", "secret-file", "set", "base", "", "--from-file", "-"},
		} {
			f := newEnvCLIFake(t)
			e := newEnvCLIEnv(t, f, false, "", nil)
			if status := envCLIRun(t, e, nil, args...); status != 2 {
				t.Errorf("%v: status = %d, want 2", args, status)
			}
			if n := len(f.requests()); n != 0 {
				t.Errorf("%v: %d requests", args, n)
			}
		}
	})
	t.Run("rm puts the path in the query only", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "", nil)
		if status := envCLIRun(t, e, nil, "env", "secret-file", "rm", "base", ".config/sa.json"); status != 0 {
			t.Fatalf("status = %d", status)
		}
		req := f.only(t, "DELETE", "/environments/"+envTestID1+"/secret-files")
		if req.Query != "path=.config%2Fsa.json" || req.Body != "" {
			t.Errorf("query %q body %q", req.Query, req.Body)
		}
	})
	t.Run("list hides, --reveal shows", func(t *testing.T) {
		e := newEnvCLIEnv(t, newEnvCLIFake(t), true, "", nil)
		if status := envCLIRun(t, e, nil, "env", "secret-file", "list", "base"); status != 0 {
			t.Fatalf("status = %d", status)
		}
		if got := e.stdout.String(); got != ".config/sa.json ("+strconv.Itoa(len(envPlantFile))+" B)\n" {
			t.Errorf("stdout = %q", got)
		}
		e = newEnvCLIEnv(t, newEnvCLIFake(t), true, "", nil)
		if status := envCLIRun(t, e, envAllPlants, "env", "secret-file", "list", "base", "--reveal"); status != 0 {
			t.Fatalf("status = %d", status)
		}
		if !strings.Contains(e.stdout.String(), envPlantFile) {
			t.Errorf("--reveal lacks the contents: %q", e.stdout.String())
		}
	})
}
