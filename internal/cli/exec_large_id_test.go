package cli

import (
	"bytes"
	"fmt"
	"net/http"
	"testing"
)

// TestExecProcessLargeIDs: the process ids of a sandbox with a copied disk begin
// at the unix time, so the CLI takes, sends and reads back every uint32, also
// one above int32.
func TestExecProcessLargeIDs(t *testing.T) {
	for _, id := range []uint32{1_765_700_000, 2_200_000_000, 4_294_967_295} {
		raw := fmt.Sprint(id)
		t.Run(raw, func(t *testing.T) {
			if got, err := execParseProcessID(raw); err != nil || got != id {
				t.Fatalf("parse %s = %d, %v", raw, got, err)
			}

			path := "/api/v1/sandboxes/bx_23456789/commands/" + raw
			process := execProcessTestClient(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.Method {
				case http.MethodPost:
					body := execProcessTestStarted("echo hi")
					body["processId"] = id
					cliTestWriteJSON(t, w, http.StatusOK, body)
				case http.MethodGet, http.MethodDelete:
					if got := r.URL.EscapedPath(); got != path {
						t.Errorf("path = %q, want %q", got, path)
					}
					body := map[string]any{
						"ok": true, "type": "command.status", "success": true, "processId": id,
						"status": "exited", "running": false, "exitCode": 0, "stdout": "", "stderr": "",
					}
					if r.Method == http.MethodDelete {
						body = map[string]any{
							"ok": true, "type": "command.stopped", "processId": id,
							"running": false, "signaled": true, "command": nil,
						}
					}
					cliTestWriteJSON(t, w, http.StatusOK, body)
				}
			})
			started, err := process.startDetached(t.Context(), "bx_23456789", "echo hi", "")
			if err != nil || started.ProcessID != id {
				t.Fatalf("start = %d, %v", started.ProcessID, err)
			}
			state, err := process.status(t.Context(), "bx_23456789", id, nil)
			if err != nil || state.ProcessID != id {
				t.Fatalf("status = %d, %v", state.ProcessID, err)
			}
			stopped, err := process.kill(t.Context(), "bx_23456789", id)
			if err != nil || stopped.ProcessID != id {
				t.Fatalf("kill = %d, %v", stopped.ProcessID, err)
			}

			server := &execAttachTestServer{t: t, scripts: []execAttachTestScript{{
				body: execAttachTestFrame(t, map[string]any{
					"type": "attached", "processId": id, "stdoutOffset": 0, "stderrOffset": 0,
				}) + execAttachTestFrame(t, map[string]any{
					"type": "exit", "status": "exited", "exitCode": 0, "signal": nil, "stdoutOffset": 0, "stderrOffset": 0,
				}),
			}}}
			var stdout, stderr bytes.Buffer
			runner := execAttachTestRunner(server.client(t), ExecutionOutput{Stdout: &stdout, Stderr: &stderr})
			if _, err := runner.run(t.Context(), execAttachOptions{SandboxID: cliTestSandboxID, ProcessID: id}); err != nil {
				t.Fatalf("attach: %v", err)
			}
		})
	}
	for _, raw := range []string{"0", "-1", "4294967296", "1.5e9"} {
		if id, err := execParseProcessID(raw); err == nil {
			t.Errorf("parse %q = %d, want an error", raw, id)
		}
	}
}
