package cli

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// delCLIWaitOp is a sandbox deletion whose steps follow script: script gives the
// status and the steps for the n-th read.
func delCLIWaitOp(f *delCLIFake, script func(n int) (api.DeletionStatus, []api.DeletionStep)) {
	f.newSandboxOp = func(id string) *delCLIOp {
		o := f.newOp(api.DeletionKindSandbox, id)
		o.op.ExpectedBy = new(cliTestTime.Add(24 * time.Hour))
		o.onPoll = func(n int, o *delCLIOp) {
			status, steps := script(n)
			o.op.Status, o.steps = status, steps
			stage := api.DeletionStageRemoving
			if status == api.DeletionCompleted {
				stage = api.DeletionStageCompleted
				o.op.CompletedAt = new(cliTestTime.Add(time.Hour))
			}
			o.op.Stage = &stage
		}
		return o
	}
}

// delCLIReleasedScript: the node step is done at the second read, the rest at the fourth.
func delCLIReleasedScript(n int) (api.DeletionStatus, []api.DeletionStep) {
	switch {
	case n < 2:
		return api.DeletionProcessing, []api.DeletionStep{delCLIStep("node", "node-1", "pending"), delCLIStep("snapshots", "", "pending")}
	case n < 4:
		return api.DeletionProcessing, []api.DeletionStep{delCLIStep("node", "node-1", "done"), delCLIStep("snapshots", "", "pending")}
	default:
		return api.DeletionCompleted, []api.DeletionStep{delCLIStep("node", "node-1", "done"), delCLIStep("snapshots", "", "done")}
	}
}

func TestDeleteWaitReleased(t *testing.T) {
	f := newDelCLIFake(t)
	delCLIWaitOp(f, delCLIReleasedScript)
	env := f.env(t, false, "", nil)
	if status := env.run(t, "delete", delSandbox, "--yes", "--wait"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	if got := f.ops[delOpID].polls; got != 2 {
		t.Fatalf("polls = %d, want 2: the wait ends when the node step is done, not when the operation is", got)
	}
	lines := cliTestJSONLines(t, env.stdout)
	if len(lines) != 1 || lines[0]["type"] != api.TypeDeletionSteps {
		t.Fatalf("stdout = %v, want the one final deletion.steps answer", lines)
	}
	if op := lines[0]["operation"].(map[string]any); op["status"] != "processing" {
		t.Fatalf("operation = %v, want it still processing", op)
	}
	stderr := env.stderr.String()
	for _, want := range []string{"expected by " + cliTestTime.Add(24*time.Hour).UTC().Format(time.RFC3339), "node node-1: pending (waiting: time)", "node node-1: done"} {
		if !strings.Contains(stderr, want) {
			t.Fatalf("stderr = %q, want %q", stderr, want)
		}
	}
	if strings.Count(stderr, "expected by") != 1 || strings.Count(stderr, "snapshots: pending") != 1 {
		t.Fatalf("stderr = %q, want each change once", stderr)
	}
	for _, r := range f.requests() {
		if strings.HasPrefix(r.Path, "/api/v1/deletion-operations/") {
			t.Fatalf("request %+v: the steps route is the one that is read", r)
		}
	}
}

func TestDeleteWaitReleasedText(t *testing.T) {
	f := newDelCLIFake(t)
	delCLIWaitOp(f, delCLIReleasedScript)
	env := f.env(t, true, "", nil)
	if status := env.run(t, "delete", delSandbox, "--yes", "--wait=released"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	want := "deleting " + delSandbox + " (operation " + delOpID + ", pending, expected by " + cliTestTime.Add(24*time.Hour).UTC().Format(time.RFC3339) + ")\n" +
		"released " + delSandbox + ": erased from every node; 1 step(s) still open, `bbraft deletion status " + delOpID + "` shows them\n"
	if env.stdout.String() != want {
		t.Fatalf("stdout = %q, want %q", env.stdout, want)
	}
}

func TestDeleteWaitGone(t *testing.T) {
	f := newDelCLIFake(t)
	delCLIWaitOp(f, delCLIReleasedScript)
	env := f.env(t, true, "", nil)
	if status := env.run(t, "delete", delSandbox, "--yes", "--wait=gone"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	if got := f.ops[delOpID].polls; got != 4 {
		t.Fatalf("polls = %d, want 4: gone waits for the operation to complete", got)
	}
	if !strings.HasSuffix(env.stdout.String(), "deleted "+delSandbox+": every step is proved\n") {
		t.Fatalf("stdout = %q", env.stdout)
	}
	// The same, as one JSON value.
	f = newDelCLIFake(t)
	delCLIWaitOp(f, delCLIReleasedScript)
	env = f.env(t, false, "", nil)
	if status := env.run(t, "delete", delSandbox, "--yes", "--wait=gone"); status != 0 {
		t.Fatalf("json: exit status = %d, stderr = %s", status, env.stderr)
	}
	lines := cliTestJSONLines(t, env.stdout)
	if len(lines) != 1 || lines[0]["type"] != api.TypeDeletionSteps || lines[0]["operation"].(map[string]any)["status"] != "completed" {
		t.Fatalf("stdout = %v, want the completed deletion.steps answer", lines)
	}
}

// TestDeleteWaitReleasedNeedsEveryNodeStep: one node of two is not released.
func TestDeleteWaitReleasedNeedsEveryNodeStep(t *testing.T) {
	f := newDelCLIFake(t)
	delCLIWaitOp(f, func(n int) (api.DeletionStatus, []api.DeletionStep) {
		second := "pending"
		if n >= 3 {
			second = "done"
		}
		return api.DeletionProcessing, []api.DeletionStep{delCLIStep("node", "node-1", "done"), delCLIStep("node", "node-2", second), delCLIStep("output", "", "pending")}
	})
	env := f.env(t, false, "", nil)
	if status := env.run(t, "delete", delSandbox, "--yes", "--wait"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	if got := f.ops[delOpID].polls; got != 3 {
		t.Fatalf("polls = %d, want 3", got)
	}
}

// TestDeleteWaitReleasedWithoutSteps: no steps and not completed is not released.
func TestDeleteWaitReleasedWithoutSteps(t *testing.T) {
	f := newDelCLIFake(t)
	delCLIWaitOp(f, func(n int) (api.DeletionStatus, []api.DeletionStep) {
		if n >= 3 {
			return api.DeletionCompleted, nil
		}
		return api.DeletionProcessing, nil
	})
	env := f.env(t, false, "", nil)
	if status := env.run(t, "delete", delSandbox, "--yes", "--wait"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	if got := f.ops[delOpID].polls; got != 3 {
		t.Fatalf("polls = %d, want 3", got)
	}
}

func TestDeleteWaitValues(t *testing.T) {
	for _, args := range [][]string{
		{"--wait=bogus"}, {"--wait="}, {"--wait=true"}, {"--wait=false"}, {"--wait=Gone"}, {"--wait=complete"},
		{"--wait-timeout=1s"}, {"--wait", "--wait-timeout=0"}, {"--wait", "--wait-timeout=-1s"}, {"--wait", "--wait-timeout=soon"},
	} {
		t.Run(strings.Join(args, "_"), func(t *testing.T) {
			f := newDelCLIFake(t)
			env := f.env(t, true, "y\n", nil)
			if status := env.run(t, append([]string{"delete", delSandbox}, args...)...); status != 2 {
				t.Fatalf("exit status = %d, want 2; stderr = %s", status, env.stderr)
			}
			if got := f.requests(); len(got) != 0 {
				t.Fatalf("requests = %+v, want none", got)
			}
			if strings.Contains(env.stderr.String(), "cannot be undone") {
				t.Fatalf("stderr = %q: asked before the flags were checked", env.stderr)
			}
		})
	}
}

// TestDeleteWaitTimeout: the wait ends with status 124, names the operation and
// leaves the deletion running.
func TestDeleteWaitTimeoutExit(t *testing.T) {
	for _, level := range []string{"--wait", "--wait=gone"} {
		t.Run(level, func(t *testing.T) {
			f := newDelCLIFake(t)
			delCLIWaitOp(f, func(int) (api.DeletionStatus, []api.DeletionStep) {
				return api.DeletionProcessing, []api.DeletionStep{delCLIStep("node", "node-1", "pending")}
			})
			env := f.env(t, false, "", func(o *Options) { o.PollInterval = time.Millisecond })
			start := time.Now()
			if status := env.run(t, "delete", delSandbox, "--yes", level, "--wait-timeout", "60ms"); status != 124 {
				t.Fatalf("exit status = %d, want 124; stderr = %s", status, env.stderr)
			}
			if time.Since(start) > 5*time.Second {
				t.Fatal("the wait ran past its timeout")
			}
			lines := cliTestJSONLines(t, env.stdout)
			last := lines[len(lines)-1]
			message, _ := last["error"].(string)
			if last["event"] != "error" || last["code"] != "timeout" || !strings.Contains(message, delOpID) || !strings.Contains(message, "bbraft deletion status "+delOpID) {
				t.Fatalf("last event = %v, want a timeout that names the operation", last)
			}
			if strings.Contains(message, delSandbox) {
				t.Fatalf("message = %q names another id", message)
			}
			if got := f.calls("DELETE", "/api/v1/sandboxes/"+delSandbox); len(got) != 1 {
				t.Fatalf("deletes = %d, want 1: the timeout does not send it again", len(got))
			}
		})
	}
}

// TestDeleteWaitDefaultTimeouts: released waits as long as the other waits do,
// gone for two days, --wait-timeout replaces both.
func TestDeleteWaitDefaultTimeouts(t *testing.T) {
	if deletionGoneTimeout != 48*time.Hour {
		t.Fatalf("deletionGoneTimeout = %v, want 48h", deletionGoneTimeout)
	}
	f := newDelCLIFake(t)
	delCLIWaitOp(f, func(int) (api.DeletionStatus, []api.DeletionStep) {
		return api.DeletionProcessing, []api.DeletionStep{delCLIStep("node", "node-1", "pending")}
	})
	env := f.env(t, false, "", func(o *Options) { o.WaitTimeout = 40 * time.Millisecond })
	if status := env.run(t, "delete", delSandbox, "--yes", "--wait"); status != 124 {
		t.Fatalf("released: exit status = %d, want 124 at Options.WaitTimeout", status)
	}
}

func TestDeleteWaitBlocked(t *testing.T) {
	t.Run("blocked", func(t *testing.T) {
		f := newDelCLIFake(t)
		delCLIWaitOp(f, func(int) (api.DeletionStatus, []api.DeletionStep) {
			return api.DeletionBlocked, []api.DeletionStep{delCLIStep("node", "node-1", "pending")}
		})
		env := f.env(t, false, "", nil)
		if status := env.run(t, "delete", delSandbox, "--yes", "--wait=gone"); status != 1 {
			t.Fatalf("exit status = %d, want 1", status)
		}
		lines := cliTestJSONLines(t, env.stdout)
		last := lines[len(lines)-1]
		if last["code"] != "deletion_blocked" || !strings.Contains(last["error"].(string), "bbraft deletion status "+delOpID) {
			t.Fatalf("last event = %v, want deletion_blocked with the hint", last)
		}
	})
	t.Run("released wins over blocked", func(t *testing.T) {
		f := newDelCLIFake(t)
		delCLIWaitOp(f, func(int) (api.DeletionStatus, []api.DeletionStep) {
			return api.DeletionBlocked, []api.DeletionStep{delCLIStep("node", "node-1", "done"), delCLIStep("caches", "", "pending")}
		})
		env := f.env(t, false, "", nil)
		if status := env.run(t, "delete", delSandbox, "--yes", "--wait"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
	})
}

func TestDeleteWaitDifferentOperation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(o *delCLIOp)
	}{
		{"other id", func(o *delCLIOp) { o.op.ID = delOpID2 }},
		{"other target", func(o *delCLIOp) { o.op.TargetID = delSandbox2 }},
		{"a snapshot's", func(o *delCLIOp) { o.op.Kind = api.DeletionKindSnapshot }},
		{"unknown status", func(o *delCLIOp) { o.op.Status = "finished" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDelCLIFake(t)
			f.unvalidated = true
			f.newSandboxOp = func(id string) *delCLIOp {
				o := f.newOp(api.DeletionKindSandbox, id)
				o.onPoll = func(_ int, o *delCLIOp) {
					tc.mutate(o)
					o.steps = []api.DeletionStep{delCLIStep("node", "node-1", "done")}
				}
				return o
			}
			env := f.env(t, false, "", nil)
			status := env.run(t, "delete", delSandbox, "--yes", "--wait")
			if status != 1 {
				t.Fatalf("exit status = %d, want 1; stdout = %s", status, env.stdout)
			}
			lines := cliTestJSONLines(t, env.stdout)
			if last := lines[len(lines)-1]; last["code"] != "invalid_response" {
				t.Fatalf("last event = %v, want invalid_response", last)
			}
			if strings.Contains(env.stdout.String(), `"deletion.steps"`) {
				t.Fatalf("stdout = %q: a foreign record was reported as this deletion", env.stdout)
			}
		})
	}
}

// TestDeleteWaitServerWithoutSteps: a 404 of the steps route falls back to the
// v1 operation, says so once, and then only completed ends the wait.
func TestDeleteWaitServerWithoutSteps(t *testing.T) {
	f := newDelCLIFake(t)
	f.noSteps = true
	f.newSandboxOp = func(id string) *delCLIOp {
		o := f.newOp(api.DeletionKindSandbox, id)
		o.onPoll = func(n int, o *delCLIOp) {
			o.op.Status = api.DeletionProcessing
			if n >= 3 {
				o.op.Status = api.DeletionCompleted
				o.op.CompletedAt = new(cliTestTime)
			}
		}
		return o
	}
	env := f.env(t, false, "", nil)
	if status := env.run(t, "delete", delSandbox, "--yes", "--wait"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	if got := f.ops[delOpID].polls; got != 3 {
		t.Fatalf("polls = %d, want 3", got)
	}
	if got := strings.Count(env.stderr.String(), "this server has no deletion steps"); got != 1 {
		t.Fatalf("stderr = %q, want the note once", env.stderr)
	}
	lines := cliTestJSONLines(t, env.stdout)
	if len(lines) != 1 || lines[0]["type"] != api.TypeDeletionOperation {
		t.Fatalf("stdout = %v, want the v1 operation answer", lines)
	}
}

// TestDeleteWaitUnknownOperation: when neither route knows the operation the
// error is not_found, not the fallback note.
func TestDeleteWaitUnknownOperation(t *testing.T) {
	f := newDelCLIFake(t)
	f.forgetOp = true
	env := f.env(t, false, "", nil)
	if status := env.run(t, "delete", delSandbox, "--yes", "--wait"); status != 1 {
		t.Fatalf("exit status = %d, want 1", status)
	}
	lines := cliTestJSONLines(t, env.stdout)
	if last := lines[len(lines)-1]; last["code"] != "not_found" {
		t.Fatalf("last event = %v, want not_found", last)
	}
}

// TestDeleteWaitCancelled: Ctrl-C ends the wait with the operation named and
// leaves the deletion running.
func TestDeleteWaitCancelled(t *testing.T) {
	f := newDelCLIFake(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	delCLIWaitOp(f, func(n int) (api.DeletionStatus, []api.DeletionStep) {
		if n == 2 {
			cancel()
		}
		return api.DeletionProcessing, []api.DeletionStep{delCLIStep("node", "node-1", "pending")}
	})
	env := f.env(t, false, "", nil)
	if status := env.runContext(ctx, "delete", delSandbox, "--yes", "--wait=gone"); status != 1 {
		t.Fatalf("exit status = %d, want 1", status)
	}
	lines := cliTestJSONLines(t, env.stdout)
	last := lines[len(lines)-1]
	if last["code"] != "cancelled" || !strings.Contains(last["error"].(string), "bbraft deletion status "+delOpID) {
		t.Fatalf("last event = %v, want cancelled with the hint", last)
	}
}

// TestDeleteAcceptedCompleted: an operation that is accepted completed needs no read.
func TestDeleteAcceptedCompleted(t *testing.T) {
	f := newDelCLIFake(t)
	f.newSandboxOp = func(id string) *delCLIOp {
		o := f.newOp(api.DeletionKindSandbox, id)
		o.op.Status, o.op.CompletedAt = api.DeletionCompleted, new(cliTestTime)
		return o
	}
	env := f.env(t, true, "", nil)
	if status := env.run(t, "delete", delSandbox, "--yes", "--wait"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	if got := f.ops[delOpID].polls; got != 0 {
		t.Fatalf("polls = %d, want 0", got)
	}
	if !strings.HasSuffix(env.stdout.String(), "deleted "+delSandbox+": every step is proved\n") {
		t.Fatalf("stdout = %q", env.stdout)
	}
}

// TestDeleteWithoutWaitPrintsExpectedBy: the accepted answer is printed as it
// is, with the time the server expects the deletion to be done.
func TestDeleteWithoutWaitPrintsExpectedBy(t *testing.T) {
	f := newDelCLIFake(t)
	delCLIWaitOp(f, delCLIReleasedScript)
	env := f.env(t, true, "", nil)
	if status := env.run(t, "delete", delSandbox, "--yes"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	if !strings.Contains(env.stdout.String(), "expected by "+cliTestTime.Add(24*time.Hour).UTC().Format(time.RFC3339)) {
		t.Fatalf("stdout = %q", env.stdout)
	}
	if got := f.ops[delOpID].polls; got != 0 {
		t.Fatalf("polls = %d, want 0 without --wait", got)
	}
}

func TestDeletionPollBackoff(t *testing.T) {
	base := 2 * time.Second
	interval := base
	var got []time.Duration
	for range 6 {
		interval = nextDeletionPoll(interval, base)
		got = append(got, interval)
	}
	want := []time.Duration{4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second, 30 * time.Second}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("intervals = %v, want %v", got, want)
		}
	}
}

// TestRunWaitsForReleasedOnly: the temporary sandbox of `run` counts as deleted
// when every node step is done, while the operation goes on in the background.
func TestRunWaitsForReleasedOnly(t *testing.T) {
	fake := runTestNewAPI(t)
	fake.sandboxType = "small"
	fake.states = []api.SandboxState{api.StateProvisioning, api.StateReady}
	fake.deleteOpStatus = api.DeletionPending
	var reads int
	fake.stepsFunc = func(w http.ResponseWriter, _ *http.Request) {
		reads++
		node := "pending"
		if reads >= 2 {
			node = "done"
		}
		cliTestWriteJSON(t, w, http.StatusOK, api.DeletionStepsResponse{
			SuccessBase: api.SuccessBase{OK: true, Type: api.TypeDeletionSteps},
			Operation:   cliTestOperation(cliTestOperationID, cliTestSandboxID, api.DeletionProcessing),
			Steps:       []api.DeletionStep{delCLIStep("node", "node-1", node), delCLIStep("snapshots", "", "pending")},
		})
	}
	fake.commandFunc = func(w http.ResponseWriter, _ *http.Request, _ api.CommandRequest) bool {
		runTestWriteStream(t, w, runTestFrames("hi\n", "", new(0), false))
		return true
	}
	env := runTestNewEnv(t, fake, nil)
	if status := env.run(t, "run", "--timeout", "30", "--", "echo", "hi"); status != 0 {
		t.Fatalf("exit status = %d, want 0; stderr = %q", status, env.stderr)
	}
	if reads != 2 {
		t.Fatalf("steps reads = %d, want 2", reads)
	}
	if lines := runTestSummaryLines(env.stderr.String()); len(lines) != 1 || !strings.HasSuffix(lines[0], cliTestSandboxID+" deleted") {
		t.Fatalf("summary = %v, want the sandbox deleted", lines)
	}
	if strings.Contains(env.stderr.String(), "node-1") {
		t.Fatalf("stderr = %q: run prints no progress of the deletion", env.stderr)
	}
}
