package cli

import (
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// delCLIStatusOp registers a sandbox deletion with steps for the status tests.
func delCLIStatusOp(f *delCLIFake) *delCLIOp {
	stage := api.DeletionStageRemoving
	o := &delCLIOp{op: api.DeletionOperation{
		ID: delOpID, Kind: api.DeletionKindSandbox, TargetID: delSandbox, Reason: api.DeletionReasonExplicit,
		Status: api.DeletionProcessing, Stage: &stage, ExpectedBy: new(cliTestTime.Add(time.Hour)),
		AttemptCount: 3, RequestedAt: cliTestTime,
	}}
	node := delCLIStep("node", "node-1", "done")
	output := delCLIStep("output", "", "done")
	output.Evidence = []byte(`{"rowsDeleted":12,"objectStore":true,"quietFrom":"2026-12-14T10:00:50Z","nested":{"b":2,"a":1}}`)
	records := delCLIStep("records", "", "pending")
	records.Wait = "dependency"
	records.Attempts = 2
	o.steps = []api.DeletionStep{node, output, records}
	f.ops[delOpID] = o
	return o
}

func TestDeletionStatusText(t *testing.T) {
	f := newDelCLIFake(t)
	delCLIStatusOp(f)
	env := f.env(t, true, "", nil)
	if status := env.run(t, "deletion", "status", delOpID); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	reqs := f.requests()
	if len(reqs) != 1 || reqs[0].Method != "GET" || reqs[0].Path != "/api/bbraft/deletion-operations/"+delOpID {
		t.Fatalf("requests = %+v, want one read of the steps route", reqs)
	}
	at := cliTestTime.UTC().Format(time.RFC3339)
	for _, want := range []string{
		"operation: " + delOpID + "\n",
		"target: sandbox " + delSandbox + "\n",
		"reason: explicit\n",
		"status: processing (removing)\n",
		"requested: " + at + "\n",
		"expected by: " + cliTestTime.Add(time.Hour).UTC().Format(time.RFC3339) + "\n",
		"completed: not yet\n",
		"attempts: 3\n",
		"steps:\n",
	} {
		if !strings.Contains(env.stdout.String(), want) {
			t.Fatalf("stdout = %q, want it to hold %q", env.stdout, want)
		}
	}
	rows := map[string]string{}
	for line := range strings.SplitSeq(env.stdout.String(), "\n") {
		if fields := strings.Fields(line); len(fields) > 0 && (fields[0] == "node" || fields[0] == "output" || fields[0] == "records") {
			rows[fields[0]] = line
		}
	}
	for step, wants := range map[string][]string{
		"node":    {"node-1", "done", "kind=erase remaining=0"},
		"output":  {"done", `nested={"b":2,"a":1}`, "objectStore=true", "rowsDeleted=12", "quietFrom=2026-12-14T10:00:50Z"},
		"records": {"pending", "dependency", "2"},
	} {
		for _, want := range wants {
			if !strings.Contains(rows[step], want) {
				t.Fatalf("row of %s = %q, want %q", step, rows[step], want)
			}
		}
	}
	// The evidence is sorted by key.
	if row := rows["output"]; strings.Index(row, "nested=") > strings.Index(row, "objectStore=") || strings.Index(row, "objectStore=") > strings.Index(row, "quietFrom=") {
		t.Fatalf("row of output = %q, want the evidence sorted by key", row)
	}
}

func TestDeletionStatusJSON(t *testing.T) {
	f := newDelCLIFake(t)
	delCLIStatusOp(f)
	env := f.env(t, false, "", nil)
	if status := env.run(t, "deletion", "status", delOpID); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	lines := cliTestJSONLines(t, env.stdout)
	steps, _ := lines[0]["steps"].([]any)
	if len(lines) != 1 || lines[0]["type"] != api.TypeDeletionSteps || len(steps) != 3 {
		t.Fatalf("stdout = %v, want one deletion.steps answer with three steps", lines)
	}
	evidence := steps[0].(map[string]any)["evidence"].(map[string]any)
	if evidence["kind"] != "erase" {
		t.Fatalf("evidence = %v, want it as the server gave it", evidence)
	}
}

func TestDeletionStatusNoSteps(t *testing.T) {
	f := newDelCLIFake(t)
	o := delCLIStatusOp(f)
	o.steps = nil
	o.op.Status, o.op.Stage = api.DeletionCompleted, new(api.DeletionStageCompleted)
	o.op.CompletedAt = new(cliTestTime.Add(time.Minute))
	env := f.env(t, true, "", nil)
	if status := env.run(t, "deletion", "status", delOpID); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	if !strings.Contains(env.stdout.String(), "steps: none recorded\n") || !strings.Contains(env.stdout.String(), "completed: "+cliTestTime.Add(time.Minute).UTC().Format(time.RFC3339)) {
		t.Fatalf("stdout = %q", env.stdout)
	}
}

// TestDeletionStatusEscapesControl: what the server says never moves the cursor
// or retitles the window.
func TestDeletionStatusEscapesControl(t *testing.T) {
	f := newDelCLIFake(t)
	o := delCLIStatusOp(f)
	o.steps[1].Evidence = []byte(`{"kind":"\u001b]0;pwned\u0007","note":"a\u202eb","gap":"x\ny"}`)
	o.steps[0].Target = "node-\u001b[31m1"
	env := f.env(t, true, "", nil)
	if status := env.run(t, "deletion", "status", delOpID); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	out := env.stdout.String()
	for _, raw := range []string{"\x1b", "\x07", "\u202e"} {
		if strings.Contains(out, raw) {
			t.Fatalf("stdout holds a raw %q: %q", raw, out)
		}
	}
	if !strings.Contains(out, `\x1b`) {
		t.Fatalf("stdout = %q, want the escapes spelled out", out)
	}
	if got := strings.Count(out, "\n"); got != 9+1+3 {
		// Nine header lines, the table header and three rows: a newline in the
		// evidence did not break a row.
		t.Fatalf("lines = %d, stdout = %q", got, out)
	}
}

func TestDeletionStatusEvidenceCut(t *testing.T) {
	long := strings.Repeat("x", 500)
	got := evidenceText([]byte(`{"a":"` + long + `"}`))
	if n := len([]rune(got)); n > evidenceWidth+1 {
		t.Fatalf("evidence is %d runes, want at most %d", n, evidenceWidth+1)
	}
	for _, in := range []string{"", "null", "{}"} {
		if got := evidenceText([]byte(in)); got != "-" {
			t.Fatalf("evidenceText(%q) = %q, want -", in, got)
		}
	}
}

func TestDeletionStatusBadID(t *testing.T) {
	for _, id := range []string{
		"bdop_", "bdop_0123", strings.ToUpper(delOpID), "bdop_0123456789abcdef0123456789abcdeg",
		"op_0123456789abcdef0123456789abcdef", "bdop_0123456789abcdef0123456789abcdef0", "../" + delOpID, "bx_23456789",
	} {
		t.Run(id, func(t *testing.T) {
			f := newDelCLIFake(t)
			env := f.env(t, false, "", nil)
			if status := env.run(t, "deletion", "status", id); status != 2 {
				t.Fatalf("exit status = %d, want 2", status)
			}
			if got := f.requests(); len(got) != 0 {
				t.Fatalf("requests = %+v, want none", got)
			}
		})
	}
	f := newDelCLIFake(t)
	env := f.env(t, false, "", nil)
	if status := env.run(t, "deletion", "status"); status != 2 {
		t.Fatalf("no argument: exit status = %d, want 2", status)
	}
	if status := env.run(t, "deletion"); status != 2 {
		t.Fatalf("no subcommand: exit status = %d, want 2", status)
	}
}

func TestDeletionStatusNotFound(t *testing.T) {
	f := newDelCLIFake(t)
	env := f.env(t, false, "", nil)
	if status := env.run(t, "deletion", "status", delOpID2); status != 1 {
		t.Fatalf("exit status = %d, want 1", status)
	}
	lines := cliTestJSONLines(t, env.stdout)
	if last := lines[len(lines)-1]; last["code"] != "not_found" {
		t.Fatalf("last event = %v, want not_found", last)
	}
}
