package cli

import (
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// retentionPatches returns the PATCH requests the fake saw.
func retentionPatches(f *delCLIFake) []delCLIRequest {
	return f.calls("PATCH", api.PathDataRetention)
}

// retentionWrongPhrases are what the server refuses: none of them may be sent.
var retentionWrongPhrases = []string{
	"",
	"delete archived sandbox data ",
	" delete archived sandbox data",
	"Delete archived sandbox data",
	"DELETE ARCHIVED SANDBOX DATA",
	"delete archived sandbox",
	"delete archived sandbox data!",
	"delete  archived sandbox data",
	"delete archived sandbox data\t",
	"y",
}

func TestDataRetentionShow(t *testing.T) {
	t.Run("off", func(t *testing.T) {
		f := newDelCLIFake(t)
		env := f.env(t, true, "", nil)
		if status := env.run(t, "data-retention"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		want := "zero data retention: off\nsnapshots off: off\nmonitoring off: off\n"
		if env.stdout.String() != want {
			t.Fatalf("stdout = %q, want %q", env.stdout, want)
		}
	})
	t.Run("on", func(t *testing.T) {
		f := newDelCLIFake(t)
		f.ret.Enabled, f.ret.EnabledAt = true, new(cliTestTime)
		f.ret.MonitoringOff, f.ret.MonitoringOffAt = true, new(cliTestTime)
		env := f.env(t, true, "", nil)
		if status := env.run(t, "data-retention", "show"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		at := cliTestTime.UTC().Format("2006-01-02T15:04:05Z07:00")
		want := "zero data retention: on (since " + at + ")\nsnapshots off: off\nmonitoring off: on (since " + at + ")\n"
		if env.stdout.String() != want {
			t.Fatalf("stdout = %q, want %q", env.stdout, want)
		}
	})
	t.Run("json", func(t *testing.T) {
		f := newDelCLIFake(t)
		env := f.env(t, false, "", nil)
		if status := env.run(t, "data-retention"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		lines := cliTestJSONLines(t, env.stdout)
		if len(lines) != 1 || lines[0]["type"] != api.TypeDataRetentionInfo || lines[0]["enabled"] != false {
			t.Fatalf("stdout = %v, want the data_retention.info answer", lines)
		}
	})
	t.Run("forbidden inside a sandbox", func(t *testing.T) {
		f := newDelCLIFake(t)
		f.forbidden = true
		env := f.env(t, false, "", nil)
		if status := env.run(t, "data-retention"); status != 1 {
			t.Fatalf("exit status = %d, want 1", status)
		}
		lines := cliTestJSONLines(t, env.stdout)
		if last := lines[len(lines)-1]; last["code"] != "forbidden" {
			t.Fatalf("last event = %v, want forbidden", last)
		}
	})
	t.Run("unknown word", func(t *testing.T) {
		f := newDelCLIFake(t)
		env := f.env(t, true, "", nil)
		if status := env.run(t, "data-retention", "enabel"); status != 2 {
			t.Fatalf("exit status = %d, want 2", status)
		}
		if len(f.requests()) != 0 {
			t.Fatal("a request was sent")
		}
	})
}

// TestDataRetentionEnableTyped: the counts come first, then the typed phrase
// is sent once.
func TestDataRetentionEnableTyped(t *testing.T) {
	for _, tc := range []struct{ name, stdin string }{
		{"newline", api.DataRetentionConfirmation + "\n"},
		{"carriage return and newline", api.DataRetentionConfirmation + "\r\n"},
		{"end of input without newline", api.DataRetentionConfirmation},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDelCLIFake(t)
			env := f.env(t, true, tc.stdin, nil)
			if status := env.run(t, "data-retention", "enable"); status != 0 {
				t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
			}
			reqs := f.requests()
			if len(reqs) != 2 || reqs[0].Path != api.PathDataRetentionImpact || reqs[1].Method != "PATCH" {
				t.Fatalf("requests = %+v, want the impact read and then one PATCH", reqs)
			}
			if want := `{"enabled":true,"confirmation":"` + api.DataRetentionConfirmation + `"}`; reqs[1].Body != want {
				t.Fatalf("body = %s, want %s", reqs[1].Body, want)
			}
			stderr := env.stderr.String()
			counts := strings.Index(stderr, "deletes 12 archived sandbox(es) and 3 saved snapshot(s)")
			prompt := strings.Index(stderr, "Type the phrase")
			if counts < 0 || prompt < 0 || counts > prompt {
				t.Fatalf("stderr = %q, want the counts before the prompt", stderr)
			}
			if !strings.Contains(env.stdout.String(), "zero data retention is on (since ") || !strings.Contains(env.stdout.String(), "12 sandbox(es) queued for deletion") {
				t.Fatalf("stdout = %q", env.stdout)
			}
			if !f.ret.Enabled {
				t.Fatal("the fake was not changed")
			}
		})
	}
}

// TestDataRetentionEnableConfirmFlag: --confirm with the exact phrase asks
// nothing, prints the counts on standard error and one JSON value on stdout.
func TestDataRetentionEnableConfirmFlag(t *testing.T) {
	f := newDelCLIFake(t)
	env := f.env(t, false, "", nil)
	if status := env.run(t, "data-retention", "enable", "--confirm", api.DataRetentionConfirmation); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	if !strings.Contains(env.stderr.String(), "deletes 12 archived sandbox(es) and 3 saved snapshot(s)") {
		t.Fatalf("stderr = %q, want the counts", env.stderr)
	}
	if strings.Contains(env.stderr.String(), "Type the phrase") {
		t.Fatalf("stderr = %q, asked although --confirm was given", env.stderr)
	}
	lines := cliTestJSONLines(t, env.stdout)
	if len(lines) != 1 || lines[0]["type"] != api.TypeDataRetentionUpdated || lines[0]["queuedSandboxes"] != float64(12) {
		t.Fatalf("stdout = %v, want one data_retention.updated answer", lines)
	}
	if got := len(retentionPatches(f)); got != 1 {
		t.Fatalf("PATCH requests = %d, want 1", got)
	}
}

// TestDataRetentionPhraseIsNeverSentUnlessExact: a phrase that is not exactly
// the phrase, typed or given, never reaches the server, and no request at all
// carries the phrase.
func TestDataRetentionPhraseIsNeverSentUnlessExact(t *testing.T) {
	for _, wrong := range retentionWrongPhrases {
		t.Run("typed "+strings.ReplaceAll(wrong, " ", "_"), func(t *testing.T) {
			f := newDelCLIFake(t)
			env := f.env(t, true, wrong+"\n", nil)
			if status := env.run(t, "data-retention", "enable"); status != 1 {
				t.Fatalf("exit status = %d, want 1; stderr = %s", status, env.stderr)
			}
			if !strings.Contains(env.stderr.String(), "the phrase did not match") {
				t.Fatalf("stderr = %q, want the refusal", env.stderr)
			}
			if got := retentionPatches(f); len(got) != 0 {
				t.Fatalf("PATCH requests = %+v, want none", got)
			}
			for _, r := range f.requests() {
				if strings.Contains(r.Body, "archived") || strings.Contains(r.Query, "archived") {
					t.Fatalf("a request carries the phrase: %+v", r)
				}
			}
			if f.ret.Enabled {
				t.Fatal("zero data retention was enabled")
			}
		})
		t.Run("given "+strings.ReplaceAll(wrong, " ", "_"), func(t *testing.T) {
			f := newDelCLIFake(t)
			env := f.env(t, false, "", nil)
			if status := env.run(t, "data-retention", "enable", "--confirm", wrong); status != 2 {
				t.Fatalf("exit status = %d, want 2; stderr = %s", status, env.stderr)
			}
			if got := f.requests(); len(got) != 0 {
				t.Fatalf("requests = %+v, want none: not even the impact read", got)
			}
			if wrong != "" && strings.Contains(env.stderr.String(), wrong) && wrong != "y" {
				t.Fatalf("stderr = %q repeats what was given", env.stderr)
			}
		})
	}

	t.Run("end of input is an empty phrase", func(t *testing.T) {
		f := newDelCLIFake(t)
		env := f.env(t, true, "", nil)
		if status := env.run(t, "data-retention", "enable"); status != 1 {
			t.Fatalf("exit status = %d, want 1", status)
		}
		if got := retentionPatches(f); len(got) != 0 {
			t.Fatalf("PATCH requests = %+v, want none", got)
		}
	})
	t.Run("not a terminal and no --confirm", func(t *testing.T) {
		f := newDelCLIFake(t)
		env := f.env(t, false, api.DataRetentionConfirmation+"\n", nil)
		if status := env.run(t, "data-retention", "enable"); status != 2 {
			t.Fatalf("exit status = %d, want 2", status)
		}
		if got := f.requests(); len(got) != 0 {
			t.Fatalf("requests = %+v, want none", got)
		}
	})
	t.Run("explicit --json without --confirm on a terminal", func(t *testing.T) {
		f := newDelCLIFake(t)
		env := f.env(t, true, api.DataRetentionConfirmation+"\n", nil)
		if status := env.run(t, "--json", "data-retention", "enable"); status != 2 {
			t.Fatalf("exit status = %d, want 2", status)
		}
		if got := f.requests(); len(got) != 0 {
			t.Fatalf("requests = %+v, want none", got)
		}
	})
	t.Run("other commands never send it", func(t *testing.T) {
		f := newDelCLIFake(t)
		for _, args := range [][]string{
			{"data-retention"}, {"data-retention", "disable"}, {"data-retention", "snapshots-off", "on"},
			{"data-retention", "monitoring-off", "off"}, {"data-retention", "operations"},
		} {
			env := f.env(t, false, api.DataRetentionConfirmation+"\n", nil)
			env.run(t, args...)
		}
		for _, r := range f.requests() {
			if strings.Contains(r.Body, "confirmation") || strings.Contains(r.Body, "archived") {
				t.Fatalf("a request carries the phrase: %+v", r)
			}
		}
	})
}

// TestDataRetentionEnableStopsBeforeSending: when the counts cannot be read,
// nothing is changed.
func TestDataRetentionEnableStopsBeforeSending(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(f *delCLIFake)
		code  string
	}{
		{"impact fails", func(f *delCLIFake) { f.impactStatus = 500 }, "internal_error"},
		{"forbidden inside a sandbox", func(f *delCLIFake) { f.forbidden = true }, "forbidden"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDelCLIFake(t)
			tc.setup(f)
			env := f.env(t, false, "", nil)
			if status := env.run(t, "data-retention", "enable", "--confirm", api.DataRetentionConfirmation); status != 1 {
				t.Fatalf("exit status = %d, want 1", status)
			}
			if got := retentionPatches(f); len(got) != 0 {
				t.Fatalf("PATCH requests = %+v, want none", got)
			}
			lines := cliTestJSONLines(t, env.stdout)
			if last := lines[len(lines)-1]; last["code"] != tc.code {
				t.Fatalf("last event = %v, want %s", last, tc.code)
			}
			if strings.Contains(env.stdout.String()+env.stderr.String(), api.DataRetentionConfirmation) {
				t.Fatal("the phrase was printed")
			}
		})
	}
}

// TestDataRetentionServerRefusalNeverEchoesPhrase: a 409 from the server is an
// error that does not repeat the phrase.
func TestDataRetentionServerRefusalNeverEchoesPhrase(t *testing.T) {
	f := newDelCLIFake(t)
	f.patchStatus = 409
	env := f.env(t, false, "", nil)
	if status := env.run(t, "data-retention", "enable", "--confirm", api.DataRetentionConfirmation); status != 1 {
		t.Fatalf("exit status = %d, want 1", status)
	}
	out := env.stdout.String() + env.stderr.String()
	if strings.Contains(out, api.DataRetentionConfirmation) {
		t.Fatalf("output repeats the phrase: %q", out)
	}
	lines := cliTestJSONLines(t, env.stdout)
	if last := lines[len(lines)-1]; last["code"] != "conflict" {
		t.Fatalf("last event = %v, want conflict", last)
	}
}

func TestDataRetentionSettings(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		body string
		text string
	}{
		{"disable", []string{"disable"}, `{"enabled":false}`, "zero data retention is off; the deletions already accepted continue\n"},
		{"snapshots on", []string{"snapshots-off", "on"}, `{"snapshotsOff":true}`, "new sandboxes are created with snapshots off\n"},
		{"snapshots off", []string{"snapshots-off", "off"}, `{"snapshotsOff":false}`, "new sandboxes are created as asked: snapshots off is off\n"},
		{"monitoring on", []string{"monitoring-off", "on"}, `{"monitoringOff":true}`, "new sandboxes are created with monitoring off\n"},
		{"monitoring off", []string{"monitoring-off", "off"}, `{"monitoringOff":false}`, "new sandboxes are created as asked: monitoring off is off\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDelCLIFake(t)
			env := f.env(t, true, "", nil)
			if status := env.run(t, append([]string{"data-retention"}, tc.args...)...); status != 0 {
				t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
			}
			reqs := f.requests()
			if len(reqs) != 1 || reqs[0].Method != "PATCH" || reqs[0].Body != tc.body {
				t.Fatalf("requests = %+v, want one PATCH %s", reqs, tc.body)
			}
			if env.stdout.String() != tc.text {
				t.Fatalf("stdout = %q, want %q", env.stdout, tc.text)
			}
		})
	}

	t.Run("json", func(t *testing.T) {
		f := newDelCLIFake(t)
		env := f.env(t, false, "", nil)
		if status := env.run(t, "data-retention", "monitoring-off", "on"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		lines := cliTestJSONLines(t, env.stdout)
		if len(lines) != 1 || lines[0]["type"] != api.TypeDataRetentionUpdated || lines[0]["monitoringOff"] != true {
			t.Fatalf("stdout = %v", lines)
		}
	})

	for _, args := range [][]string{
		{"snapshots-off"}, {"snapshots-off", "yes"}, {"snapshots-off", "ON"}, {"snapshots-off", ""},
		{"monitoring-off", "true"}, {"monitoring-off", "on", "off"}, {"disable", "now"},
	} {
		t.Run("usage "+strings.Join(args, "_"), func(t *testing.T) {
			f := newDelCLIFake(t)
			env := f.env(t, false, "", nil)
			if status := env.run(t, append([]string{"data-retention"}, args...)...); status != 2 {
				t.Fatalf("exit status = %d, want 2", status)
			}
			if got := f.requests(); len(got) != 0 {
				t.Fatalf("requests = %+v, want none", got)
			}
		})
	}

	t.Run("busy is asked again", func(t *testing.T) {
		f := newDelCLIFake(t)
		f.busy = 2
		env := f.env(t, false, "", nil)
		if status := env.run(t, "data-retention", "snapshots-off", "on"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		if got := len(retentionPatches(f)); got != 3 {
			t.Fatalf("PATCH requests = %d, want 3", got)
		}
	})
}

func TestDataRetentionOperations(t *testing.T) {
	setup := func(f *delCLIFake) {
		f.retOps = [][]api.DataRetentionOperation{
			{delCLIRetOp(1, api.DeletionCompleted), delCLIRetOp(2, api.DeletionProcessing)},
			{delCLIRetOp(3, api.DeletionProcessing)},
			{delCLIRetOp(4, api.DeletionCompleted)},
		}
	}
	t.Run("one page", func(t *testing.T) {
		f := newDelCLIFake(t)
		setup(f)
		env := f.env(t, true, "", nil)
		if status := env.run(t, "data-retention", "operations", "--limit", "2"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		if reqs := f.requests(); len(reqs) != 1 || reqs[0].Query != "limit=2" {
			t.Fatalf("requests = %+v, want one read with limit=2", reqs)
		}
		rows := strings.Split(strings.TrimSpace(env.stdout.String()), "\n")
		if len(rows) != 3 || !strings.HasPrefix(rows[0], "OPERATION") || !strings.Contains(rows[1], "completed") || !strings.Contains(rows[2], "processing") {
			t.Fatalf("stdout = %q", env.stdout)
		}
		if !strings.Contains(env.stderr.String(), "more: --cursor p1") {
			t.Fatalf("stderr = %q, want the next cursor", env.stderr)
		}
	})
	t.Run("all pages", func(t *testing.T) {
		f := newDelCLIFake(t)
		setup(f)
		env := f.env(t, false, "", nil)
		if status := env.run(t, "data-retention", "operations", "--all"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		lines := cliTestJSONLines(t, env.stdout)
		ops, _ := lines[0]["operations"].([]any)
		if len(lines) != 1 || len(ops) != 4 || lines[0]["nextCursor"] != nil {
			t.Fatalf("stdout = %v, want four operations and no next cursor", lines)
		}
		if got := len(f.requests()); got != 3 {
			t.Fatalf("requests = %d, want 3 pages", got)
		}
	})
	t.Run("a cursor that repeats", func(t *testing.T) {
		f := newDelCLIFake(t)
		setup(f)
		f.cursorLoop = true
		env := f.env(t, false, "", nil)
		if status := env.run(t, "data-retention", "operations", "--all"); status != 1 {
			t.Fatalf("exit status = %d, want 1", status)
		}
		lines := cliTestJSONLines(t, env.stdout)
		if last := lines[len(lines)-1]; last["code"] != "invalid_response" {
			t.Fatalf("last event = %v, want invalid_response", last)
		}
		if got := len(f.requests()); got > 4 {
			t.Fatalf("requests = %d, the loop was not stopped", got)
		}
	})
	t.Run("empty", func(t *testing.T) {
		f := newDelCLIFake(t)
		env := f.env(t, true, "", nil)
		if status := env.run(t, "data-retention", "operations"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		if env.stdout.String() != "no deletions\n" {
			t.Fatalf("stdout = %q", env.stdout)
		}
	})
	t.Run("cursor is passed on", func(t *testing.T) {
		f := newDelCLIFake(t)
		setup(f)
		env := f.env(t, false, "", nil)
		if status := env.run(t, "data-retention", "operations", "--cursor", "p2"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		if reqs := f.requests(); len(reqs) != 1 || reqs[0].Query != "cursor=p2" {
			t.Fatalf("requests = %+v", reqs)
		}
	})
	for _, limit := range []string{"0", "201", "-1"} {
		t.Run("limit "+limit, func(t *testing.T) {
			f := newDelCLIFake(t)
			env := f.env(t, false, "", nil)
			if status := env.run(t, "data-retention", "operations", "--limit", limit); status != 2 {
				t.Fatalf("exit status = %d, want 2", status)
			}
			if got := f.requests(); len(got) != 0 {
				t.Fatalf("requests = %+v, want none", got)
			}
		})
	}
	t.Run("forbidden", func(t *testing.T) {
		f := newDelCLIFake(t)
		f.forbidden = true
		env := f.env(t, false, "", nil)
		if status := env.run(t, "data-retention", "operations"); status != 1 {
			t.Fatalf("exit status = %d, want 1", status)
		}
	})
}
