package cli

import (
	"bytes"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// TestWarnShareCode: only a create from a share code that says nothing about the
// environment is warned about.
func TestWarnShareCode(t *testing.T) {
	code := "bsh_" + strings.Repeat("c", 52)
	for _, tt := range []struct {
		name    string
		request api.CreateSandboxRequest
		want    string
	}{
		{"a share code", api.CreateSandboxRequest{From: &code}, shareCodeWarning},
		{"noEnv false is the default", api.CreateSandboxRequest{From: &code, NoEnv: new(false)}, shareCodeWarning},
		{"noEnv", api.CreateSandboxRequest{From: &code, NoEnv: new(true)}, ""},
		{"an environment", api.CreateSandboxRequest{From: &code, Environment: new("open")}, ""},
		{"a saved snapshot", api.CreateSandboxRequest{From: new("web")}, ""},
		{"an image", api.CreateSandboxRequest{}, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var stderr bytes.Buffer
			a := &App{opts: Options{Stderr: &stderr}}
			a.warnShareCode(tt.request)
			if stderr.String() != tt.want {
				t.Fatalf("stderr = %q, want %q", stderr.String(), tt.want)
			}
		})
	}
	if strings.Count(shareCodeWarning, "\n") != 1 || !strings.HasSuffix(shareCodeWarning, "\n") {
		t.Fatalf("the warning is not one line: %q", shareCodeWarning)
	}
}

// TestShareCodeWarningOfCommands: each command that takes a share code prints the
// warning once, on standard error, without the code, and standard output stays as
// it is without it. A saved snapshot's name prints none.
func TestShareCodeWarningOfCommands(t *testing.T) {
	code := "bsh_" + strings.Repeat("c", 52)
	batch := []api.Sandbox{
		cliTestSandbox(cliTestSandboxID, api.StateProvisioning), cliTestSandbox(cliTestSandboxID2, api.StateProvisioning),
	}
	newEnv := func(t *testing.T, tty bool, created api.CreateSandboxResponse) *cliTestEnv {
		return cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
			cliTestWriteJSON(t, w, http.StatusAccepted, created)
		}, func(opts *Options) {
			opts.IsTTY = func(io.Writer) bool { return tty }
		})
	}
	one := api.NewCreateSandboxResponse(api.CreateReady, new(3600), cliTestSandbox(cliTestSandboxID, api.StateReady))
	many := api.NewCreateSandboxBatchResponse(api.CreateProvisioning, new(3600), batch)
	runEnv := func(t *testing.T) *cliTestEnv {
		fake := runTestNewAPI(t)
		fake.commandFunc = func(w http.ResponseWriter, _ *http.Request, _ api.CommandRequest) bool {
			runTestWriteStream(t, w, runTestFrames("out\n", "", new(0), false))
			return true
		}
		return runTestNewEnv(t, fake, nil)
	}
	for _, tt := range []struct {
		name string
		env  func(t *testing.T) *cliTestEnv
		args []string // with FROM for the source
		json int      // the JSON lines on stdout; 0: none, it is for people
	}{
		{"new", func(t *testing.T) *cliTestEnv { return newEnv(t, true, one) }, []string{"new", "--from", "FROM"}, 0},
		{"new --json", func(t *testing.T) *cliTestEnv { return newEnv(t, true, one) }, []string{"new", "--from", "FROM", "--json"}, 3},
		{"new in a pipe", func(t *testing.T) *cliTestEnv { return newEnv(t, false, one) }, []string{"new", "--from", "FROM"}, 3},
		{"new --count", func(t *testing.T) *cliTestEnv { return newEnv(t, true, many) }, []string{"new", "--from", "FROM", "--count", "2"}, 0},
		{"new --count --json", func(t *testing.T) *cliTestEnv { return newEnv(t, true, many) }, []string{"new", "--from", "FROM", "--count", "2", "--json"}, 1},
		{"run", runEnv, []string{"run", "--from", "FROM", "--timeout", "30", "--", "true"}, 0},
		{"run --json", runEnv, []string{"run", "--from", "FROM", "--json", "--timeout", "30", "--", "true"}, 4},
	} {
		t.Run(tt.name, func(t *testing.T) {
			runFrom := func(from string) (stdout, stderr string) {
				env := tt.env(t)
				args := make([]string, len(tt.args))
				for i, arg := range tt.args {
					args[i] = arg
					if arg == "FROM" {
						args[i] = from
					}
				}
				if status := env.run(t, args...); status != 0 {
					t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
				}
				if tt.json > 0 {
					if lines := cliTestJSONLines(t, bytes.NewBufferString(env.stdout.String())); len(lines) != tt.json {
						t.Fatalf("%d JSON lines on stdout, want %d: %v", len(lines), tt.json, lines)
					}
				}
				return env.stdout.String(), env.stderr.String()
			}
			plainOut, plainErr := runFrom("web")
			if strings.Contains(plainErr, "share code") {
				t.Fatalf("a saved snapshot's name is warned about: %q", plainErr)
			}
			stdout, stderr := runFrom(code)
			if strings.Count(stderr, shareCodeWarning) != 1 || !strings.HasPrefix(stderr, shareCodeWarning) {
				t.Fatalf("stderr = %q, want the warning first and once", stderr)
			}
			if strings.Contains(stdout+stderr, code) {
				t.Fatal("the code is in the output")
			}
			// The elapsed seconds of run's summary may differ; everything else is the same.
			if !strings.Contains(stdout, "elapsedSeconds") && stdout != plainOut {
				t.Fatalf("stdout = %q, without the warning %q", stdout, plainOut)
			}
		})
	}
}
