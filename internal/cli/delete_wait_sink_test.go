package cli

import (
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// TestDeleteWaitReleasedWithSinkStep: a sink step (shipped output that can
// only age out in the log sink, hours later) does not hold up --wait=released,
// which ends when the node steps are done, and the step is shown.
func TestDeleteWaitReleasedWithSinkStep(t *testing.T) {
	f := newDelCLIFake(t)
	delCLIWaitOp(f, func(n int) (api.DeletionStatus, []api.DeletionStep) {
		node := "pending"
		if n >= 2 {
			node = "done"
		}
		return api.DeletionProcessing, []api.DeletionStep{
			delCLIStep("node", "node-1", node), delCLIStep("output", "", "done"),
			delCLIStep("records", "", "done"), delCLIStep("sink", "", "pending"),
		}
	})
	env := f.env(t, false, "", nil)
	if status := env.run(t, "delete", delSandbox, "--yes", "--wait"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	if got := f.ops[delOpID].polls; got != 2 {
		t.Fatalf("polls = %d, want 2: a pending sink step does not hold up released", got)
	}
	if stderr := env.stderr.String(); !strings.Contains(stderr, "sink: pending") {
		t.Fatalf("stderr = %q, want the sink step shown", stderr)
	}
}
