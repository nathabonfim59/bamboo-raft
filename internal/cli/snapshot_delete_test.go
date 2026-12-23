package cli

import (
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// TestSnapshotDeleteHeaderEqualsTarget: the confirmation header of every delete
// is exactly the id in its path.
func TestSnapshotDeleteHeaderEqualsTarget(t *testing.T) {
	f := newDelCLIFake(t)
	env := f.env(t, false, "", nil)
	if status := env.run(t, "snapshot", "delete", delSnapB, "--yes"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	reqs := f.requests()
	if len(reqs) != 1 || reqs[0].Method != "DELETE" || reqs[0].Path != "/api/v1/snapshots/"+delSnapB {
		t.Fatalf("requests = %+v, want one DELETE of the snapshot", reqs)
	}
	if !reqs[0].Confirmed || reqs[0].Confirm != delSnapB {
		t.Fatalf("confirmation = %q (sent: %v), want %q", reqs[0].Confirm, reqs[0].Confirmed, delSnapB)
	}
	lines := cliTestJSONLines(t, env.stdout)
	if len(lines) != 1 || lines[0]["type"] != api.TypeSnapshotDeleting {
		t.Fatalf("stdout = %v, want one snapshot.deleting answer", lines)
	}
	if _, left := f.snapshots[delSnapA]; !left {
		t.Fatal("another snapshot was deleted")
	}
	if _, left := f.snapshots[delSnapB]; left {
		t.Fatal("the snapshot is still there")
	}
}

func TestSnapshotDeleteText(t *testing.T) {
	f := newDelCLIFake(t)
	env := f.env(t, true, "", nil)
	if status := env.run(t, "snapshot", "delete", delSnapA, "--yes"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	want := "deleting snapshot " + delSnapA + " (operation " + delOpID + ", pending)\n"
	if env.stdout.String() != want {
		t.Fatalf("stdout = %q, want %q", env.stdout, want)
	}
	if !strings.Contains(env.stderr.String(), "bbraft deletion status "+delOpID) {
		t.Fatalf("stderr = %q, want the hint to follow the operation", env.stderr)
	}
}

func TestSnapshotDeleteAll(t *testing.T) {
	f := newDelCLIFake(t)
	env := f.env(t, true, "", nil)
	if status := env.run(t, "snapshot", "delete", "--all", delSandbox, "--yes"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	reqs := f.requests()
	if len(reqs) != 1 || reqs[0].Path != "/api/v1/sandboxes/"+delSandbox+"/snapshots" || reqs[0].Confirm != delSandbox {
		t.Fatalf("requests = %+v, want one DELETE with the sandbox id as confirmation", reqs)
	}
	got := strings.Split(strings.TrimSpace(env.stdout.String()), "\n")
	if len(got) != 3 {
		t.Fatalf("stdout = %q, want one line for each snapshot", env.stdout)
	}
	// Newest first, as the server gave them.
	for i, id := range []string{delSnapC, delSnapB, delSnapA} {
		if !strings.HasPrefix(got[i], "deleting snapshot "+id+" (operation bdop_") {
			t.Fatalf("line %d = %q, want the deletion of %s", i, got[i], id)
		}
	}
	if len(f.snapshots) != 0 {
		t.Fatalf("snapshots left = %v", f.snapshots)
	}
}

func TestSnapshotDeleteAllEmpty(t *testing.T) {
	f := newDelCLIFake(t)
	env := f.env(t, true, "", nil)
	if status := env.run(t, "snapshot", "delete", "--all", delSandbox2, "--yes"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	if want := "no snapshots to delete for " + delSandbox2 + "\n"; env.stdout.String() != want {
		t.Fatalf("stdout = %q, want %q", env.stdout, want)
	}
	env = f.env(t, false, "", nil)
	if status := env.run(t, "snapshot", "delete", "--all", delSandbox2, "--yes"); status != 0 {
		t.Fatalf("json: exit status = %d, stderr = %s", status, env.stderr)
	}
	lines := cliTestJSONLines(t, env.stdout)
	ops, ok := lines[0]["operations"].([]any)
	if !ok || len(ops) != 0 {
		t.Fatalf("operations = %v, want an empty list", lines[0]["operations"])
	}
}

// TestSnapshotDeleteWrongTargetNeverDeletes: an argument that cannot name what
// the command deletes is refused before anything is sent, and an id that names
// nothing deletes nothing.
func TestSnapshotDeleteWrongTargetNeverDeletes(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"sandbox id without --all", []string{"snapshot", "delete", delSandbox, "--yes"}},
		{"snapshot id with --all", []string{"snapshot", "delete", "--all", delSnapA, "--yes"}},
		{"not an id", []string{"snapshot", "delete", "latest", "--yes"}},
		{"upper case id", []string{"snapshot", "delete", strings.ToUpper(delSnapA), "--yes"}},
		{"empty id", []string{"snapshot", "delete", "", "--yes"}},
		{"a name of a saved snapshot", []string{"snapshot", "delete", "my-snapshot", "--yes"}},
		{"two arguments", []string{"snapshot", "delete", delSnapA, delSnapB, "--yes"}},
		{"no argument", []string{"snapshot", "delete", "--yes"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDelCLIFake(t)
			env := f.env(t, false, "", nil)
			if status := env.run(t, tc.args...); status != 2 {
				t.Fatalf("exit status = %d, want 2; stderr = %s", status, env.stderr)
			}
			if reqs := f.requests(); len(reqs) != 0 {
				t.Fatalf("requests = %+v, want none", reqs)
			}
		})
	}

	t.Run("unknown snapshot", func(t *testing.T) {
		f := newDelCLIFake(t)
		env := f.env(t, false, "", nil)
		const unknown = "0190a5f0-7c3e-7d2a-9b1e-4f6a8c2d1eff"
		if status := env.run(t, "snapshot", "delete", unknown, "--yes"); status != 1 {
			t.Fatalf("exit status = %d, want 1", status)
		}
		lines := cliTestJSONLines(t, env.stdout)
		if last := lines[len(lines)-1]; last["code"] != "not_found" {
			t.Fatalf("last event = %v, want not_found", last)
		}
		if len(f.snapshots) != 3 || len(f.ops) != 0 {
			t.Fatalf("snapshots = %v, operations = %v: something was deleted", f.snapshots, f.ops)
		}
	})

	t.Run("unknown sandbox", func(t *testing.T) {
		f := newDelCLIFake(t)
		env := f.env(t, false, "", nil)
		if status := env.run(t, "snapshot", "delete", "--all", "bx_22222222", "--yes"); status != 1 {
			t.Fatalf("exit status = %d, want 1", status)
		}
		if len(f.snapshots) != 3 {
			t.Fatalf("snapshots = %v: something was deleted", f.snapshots)
		}
	})
}

func TestSnapshotDeleteConfirmation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		tty    bool
		stdin  string
		args   []string
		status int
		sent   bool
	}{
		{"unattended without --yes", false, "y\n", nil, 2, false},
		{"explicit --json without --yes", true, "y\n", []string{"--json"}, 2, false},
		{"answer n", true, "n\n", nil, 1, false},
		{"empty answer", true, "\n", nil, 1, false},
		{"end of input", true, "", nil, 1, false},
		{"answer maybe", true, "maybe\n", nil, 1, false},
		{"answer y", true, "y\n", nil, 0, true},
		{"answer yes", true, "YES\n", nil, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDelCLIFake(t)
			env := f.env(t, tc.tty, tc.stdin, nil)
			args := append([]string{"snapshot", "delete", delSnapA}, tc.args...)
			if status := env.run(t, args...); status != tc.status {
				t.Fatalf("exit status = %d, want %d; stderr = %s", status, tc.status, env.stderr)
			}
			if sent := len(f.requests()) > 0; sent != tc.sent {
				t.Fatalf("a request was sent = %v, want %v", sent, tc.sent)
			}
			if tc.tty && !tc.sent && tc.status == 1 && !strings.Contains(env.stderr.String(), "bbraft: delete cancelled") {
				t.Fatalf("stderr = %q, want the cancellation", env.stderr)
			}
			if tc.tty && !strings.Contains(env.stderr.String(), "cannot be undone") && tc.status != 2 {
				t.Fatalf("stderr = %q, want the question", env.stderr)
			}
		})
	}

	t.Run("all asks about the sandbox", func(t *testing.T) {
		f := newDelCLIFake(t)
		env := f.env(t, true, "n\n", nil)
		if status := env.run(t, "snapshot", "delete", "--all", delSandbox); status != 1 {
			t.Fatalf("exit status = %d, want 1", status)
		}
		if !strings.Contains(env.stderr.String(), "every snapshot of sandbox "+delSandbox) {
			t.Fatalf("stderr = %q, want the question about the sandbox", env.stderr)
		}
		if len(f.requests()) != 0 {
			t.Fatal("a request was sent")
		}
	})
}

// TestSnapshotDeleteBusy: a busy answer is asked again, the confirmation is the
// same id every time.
func TestSnapshotDeleteBusy(t *testing.T) {
	f := newDelCLIFake(t)
	f.busy = 2
	env := f.env(t, false, "", nil)
	if status := env.run(t, "snapshot", "delete", delSnapA, "--yes"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	reqs := f.requests()
	if len(reqs) != 3 {
		t.Fatalf("requests = %d, want 3 (two busy answers and the delete)", len(reqs))
	}
	for _, r := range reqs {
		if r.Confirm != delSnapA {
			t.Fatalf("confirmation = %q, want %q on every try", r.Confirm, delSnapA)
		}
	}
}

// TestSnapshotDeleteDoesNotShadowSave: `snapshot rm` still parses beside the new
// child.
func TestSnapshotDeleteDoesNotShadowSave(t *testing.T) {
	f := newDelCLIFake(t)
	env := f.env(t, false, "", nil)
	if status := env.run(t, "snapshot", "rm"); status != 2 {
		t.Fatalf("exit status = %d, want 2 (rm needs a name)", status)
	}
}
