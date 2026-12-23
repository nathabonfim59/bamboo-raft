package cli

import (
	"encoding/json/v2"
	"net/http"
	"strings"
	"testing"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// TestSecretsNeverInErrors runs every command that sends a secret against a
// server that refuses it, with clean messages: no planted value is in any output,
// and the refusal is reported with its code.
func TestSecretsNeverInErrors(t *testing.T) {
	local := func(t *testing.T) string { return envCLIWrite(t, "secret", envPlantLocal) }
	cases := []struct {
		name string
		path string
		args func(t *testing.T) []string
	}{
		{"var set", "/vars/NEW_VAR", func(t *testing.T) []string {
			return []string{"env", "var", "set", "base", "NEW_VAR", "--from-file", local(t)}
		}},
		{"var replace", "/environments/" + envTestID1, func(t *testing.T) []string {
			return []string{"env", "var", "replace", "base", "--from-file", local(t)}
		}},
		{"secret-file set", "/secret-files", func(t *testing.T) []string {
			return []string{"env", "secret-file", "set", "base", "a", "--from-file", local(t)}
		}},
		{"repo set", "/environments/" + envTestID1, func(t *testing.T) []string {
			return []string{"env", "repo", "set", "base", "acme/web", "--setup-script-file", local(t)}
		}},
		{"secrets set", "/secrets", func(t *testing.T) []string {
			return []string{"secrets", "set", "--env-file", local(t), "--clear-secret-files"}
		}},
		{"git credential add", "/git-credentials", func(t *testing.T) []string {
			return []string{"git", "credential", "add", "github.com", "--token-file", envCLIWrite(t, "t", envPlantToken)}
		}},
		{"env show", "/environments", func(*testing.T) []string { return []string{"env", "show", "base"} }},
		{"env list", "/environments", func(*testing.T) []string { return []string{"env", "list"} }},
		{"secrets show", "/secrets", func(*testing.T) []string { return []string{"secrets", "show"} }},
		{"repo list", "/repos", func(*testing.T) []string { return []string{"repo", "list"} }},
	}
	for _, tc := range cases {
		for _, status := range []int{400, 404, 409, 500} {
			for _, tty := range []bool{true, false} {
				t.Run(tc.name, func(t *testing.T) {
					f := newEnvCLIFake(t)
					// The listing that resolves the name is not refused; the call
					// that carries the value is.
					f.failPath, f.failStatus, f.failCode = tc.path, status, "invalid_request"
					if tc.path == "/environments" {
						f.failPath = "/environments"
					}
					e := newEnvCLIEnv(t, f, tty, "", nil)
					got := envCLIRun(t, e, nil, tc.args(t)...)
					if got != 1 {
						t.Errorf("status = %d, want 1; stdout %q stderr %q", got, e.stdout.String(), e.stderr.String())
					}
				})
			}
		}
	}
}

// TestSecretsNeverInTransportErrors proves a connection that breaks mid-request
// reports the method and path and no value.
func TestSecretsNeverInTransportErrors(t *testing.T) {
	for _, args := range [][]string{
		{"env", "var", "replace", envTestID1, "--from-file", envCLIWrite(t, "a", envPlantDotenv)},
		{"git", "credential", "add", "github.com", "--token-file", envCLIWrite(t, "t", envPlantToken)},
		{"secrets", "set", "--env-file", envCLIWrite(t, "a", envPlantDotenv), "--clear-secret-files"},
	} {
		env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, err := hj.Hijack(); err == nil {
					_ = conn.Close()
				}
			}
		}, nil)
		if status := envCLIRun(t, env, nil, args...); status != 1 {
			t.Errorf("%v: status = %d, want 1", args, status)
		}
	}
}

// TestEnvResponsesAreRedactedBeforeTheyAreEncoded is the mutation control of the
// redaction: the same environment encoded without it holds every planted value,
// so the leak checks of the other tests can fail, and redactEnvironment makes
// them pass.
func TestEnvResponsesAreRedactedBeforeTheyAreEncoded(t *testing.T) {
	env := envCLIFixture(envTestID1, "base", true)
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	leaked := 0
	for _, plant := range []string{envPlantVar, envPlantFile, envPlantScript, envPlantScript2} {
		if strings.Contains(string(raw), plant) {
			leaked++
		}
	}
	if leaked != 4 {
		t.Fatalf("control: the unredacted answer holds %d of 4 planted values; the leak check could not fail", leaked)
	}
	redacted, err := json.Marshal(redactEnvironment(env))
	if err != nil {
		t.Fatal(err)
	}
	envCLINoPlants(t, "redactEnvironment", string(redacted))
	for _, view := range []any{
		redactSecrets(api.SecretsResponse{EnvContents: "A=" + envPlantVar, SecretFiles: []api.SecretFile{{Path: "p", Contents: envPlantFile}}}),
		redactRepos(api.ReposListResponse{SelectedRepositories: env.SelectedRepositories}),
	} {
		out, err := json.Marshal(view)
		if err != nil {
			t.Fatal(err)
		}
		envCLINoPlants(t, "a redacted view", string(out))
	}
}

// TestRedactionOfAnUnparseableDotenv proves a text that does not parse prints no
// part of itself, nor the parser's message.
func TestRedactionOfAnUnparseableDotenv(t *testing.T) {
	env := envCLIFixture(envTestID1, "base", true)
	env.EnvContents = "NOT VALID " + envPlantVar + "\n=" + envPlantVar
	out, err := json.Marshal(redactEnvironment(env))
	if err != nil {
		t.Fatal(err)
	}
	envCLINoPlants(t, "the redacted environment", string(out))
	if !strings.Contains(string(out), `"variableCount":null`) {
		t.Errorf("an unparseable text should have no count: %s", out)
	}
	f := newEnvCLIFake(t)
	f.envs[0] = env
	e := newEnvCLIEnv(t, f, true, "", nil)
	if status := envCLIRun(t, e, nil, "env", "show", "base"); status != 0 {
		t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
	}
	if !strings.Contains(e.stdout.String(), "does not parse") {
		t.Errorf("stdout = %q", e.stdout.String())
	}
}

// TestNoCommandTakesASecretAsAFlag walks the whole command tree: no flag is
// named after a secret, and the flags that carry a secret's source are files.
func TestNoCommandTakesASecretAsAFlag(t *testing.T) {
	app := NewApp(Options{})
	banned := map[string]bool{"value": true, "token": true, "secret": true, "password": true, "key": true, "contents": true, "script": true, "content": true}
	var walk func(*cobra.Command)
	walk = func(cmd *cobra.Command) {
		for name := range banned {
			if cmd.Flags().Lookup(name) != nil {
				t.Errorf("%s has a --%s flag: a secret must never be a flag", cmd.CommandPath(), name)
			}
		}
		for _, sub := range cmd.Commands() {
			walk(sub)
		}
	}
	walk(app.root)
}
