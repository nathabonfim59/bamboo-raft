package cli

import (
	"net/http"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// TestExecSyncAnswerLimitCoversWorstCase: the server's answer holds up to 8 MiB
// of each stream, and a control byte escapes to six bytes of JSON, so the
// bound for a finished synchronous answer must cover 2 x 8 MiB x 6.
func TestExecSyncAnswerLimitCoversWorstCase(t *testing.T) {
	const worst = 2 * (8 << 20) * 6
	if execSyncAnswerMaxBytes < worst {
		t.Fatalf("execSyncAnswerMaxBytes = %d, below the worst-case answer of %d bytes", execSyncAnswerMaxBytes, worst)
	}
	// Error bodies and metadata keep their small bounds.
	if execSyncMaxBytes >= execSyncAnswerMaxBytes {
		t.Errorf("execSyncMaxBytes = %d, want it below the answer bound", execSyncMaxBytes)
	}
}

// TestExecAcceptsLargeSyncAnswer: an answer above the old 32 MiB bound (8 MiB
// of control bytes is 48 MiB of JSON) is read and printed, with its exit code.
func TestExecAcceptsLargeSyncAnswer(t *testing.T) {
	stdout := strings.Repeat("\x01", 8<<20)
	stderr := strings.Repeat("e", 8<<20)
	handler := func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == execInfoPath {
			execTestWriteInfo(t, w, 7200, 600)
			return
		}
		response := api.NewCommandResponse(false, new(3), stdout, stderr, false)
		response.CommandID = "cmd_large"
		execTestWriteSync(t, w, response)
	}
	env := execTestNewHuman(t, handler)
	got := env.run(t, "exec", cliTestSandboxID, "true")
	if got != 3 {
		t.Fatalf("exit status = %d, want the command's 3; stderr=%.200q", got, env.stderr.String())
	}
	if env.stdout.Len() != len(stdout) || env.stderr.Len() < len(stderr) {
		t.Errorf("printed %d/%d bytes, want %d/%d", env.stdout.Len(), env.stderr.Len(), len(stdout), len(stderr))
	}
}
