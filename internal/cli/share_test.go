package cli

import (
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
)

// TestShareCommand: share and unshare print what the server answers, so its
// warning reaches the person; --wipe goes to the extension route.
func TestShareCommand(t *testing.T) {
	const message = "This share wiped no logins."
	sandbox := cliTestSandbox(cliTestSandboxID, api.StateReady)
	shared := api.ShareResponse{
		SuccessBase: api.SuccessBase{OK: true, Type: api.TypeSandboxShared}, Sandbox: sandbox, Message: message,
	}
	unshared := api.UnshareResponse{
		SuccessBase: api.SuccessBase{OK: true, Type: api.TypeSandboxUnshared}, Sandbox: sandbox, Message: message,
	}
	for _, tt := range []struct {
		args      []string
		path      string
		body      string
		answer    any
		operation string
	}{
		{[]string{"share", cliTestSandboxID}, "/api/v1/sandboxes/" + cliTestSandboxID + "/share", "", shared, "share"},
		{[]string{"share", cliTestSandboxID, "--wipe"}, "/api/bbraft/sandboxes/" + cliTestSandboxID + "/share", `{"wipe":true}`, shared, "share"},
		{[]string{"unshare", cliTestSandboxID}, "/api/v1/sandboxes/" + cliTestSandboxID + "/unshare", "", unshared, "unshare"},
	} {
		t.Run(strings.Join(tt.args, " "), func(t *testing.T) {
			serve := func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Errorf("read the request: %v", err)
				}
				if r.Method != http.MethodPost || r.URL.Path != tt.path || strings.TrimSpace(string(body)) != tt.body {
					t.Errorf("request = %s %s %q, want POST %s %q", r.Method, r.URL.Path, body, tt.path, tt.body)
				}
				cliTestWriteJSON(t, w, http.StatusOK, tt.answer)
			}
			env := cliTestNew(t, serve, func(opts *Options) {
				opts.IsTTY = func(io.Writer) bool { return true }
			})
			if status := env.run(t, tt.args...); status != 0 {
				t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
			}
			if got := strings.TrimSpace(env.stdout.String()); got != message {
				t.Errorf("stdout = %q, want %q", got, message)
			}
			env = cliTestNew(t, serve, nil) // no terminal: JSON
			if status := env.run(t, tt.args...); status != 0 {
				t.Fatalf("JSON: exit status = %d, stderr = %s", status, env.stderr)
			}
			lifecycleTestValidate(t, compat.Load(t), tt.operation, http.StatusOK, []byte(strings.TrimSpace(env.stdout.String())))
		})
	}
	for _, args := range [][]string{{"share"}, {"unshare"}, {"unshare", cliTestSandboxID, "--wipe"}} {
		var hits atomic.Int64
		env := cliTestNew(t, func(http.ResponseWriter, *http.Request) { hits.Add(1) }, nil)
		if status := env.run(t, args...); status != 2 || hits.Load() != 0 {
			t.Errorf("%v: exit status %d after %d requests, want 2 and none", args, status, hits.Load())
		}
	}
}
