package db_test

// Real-Postgres tests for the command sweep (BBRAFT_TEST_DATABASE_URL, through
// dbtest.Open): which open rows it lists with which facts, the guarded move to
// lost, and that a swept captured row still takes the collector's output and
// end. Helpers carry the sweep prefix.

import (
	"errors"
	"slices"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// sweepCommand starts one command of mode on a fresh ready sandbox of own and
// ages its row by age.
func sweepCommand(t *testing.T, s *db.Store, own uuid.UUID, sandboxID string, mode db.CommandMode, captured bool, age time.Duration) string {
	t.Helper()
	var id string
	if mode == db.CommandModeDetached {
		rec, err := s.AllocateCommand(t.Context(), own, db.AllocateCommandParams{
			SandboxID: sandboxID, Command: "sleep 1000", Captured: captured,
		})
		if err != nil {
			t.Fatalf("allocate: %v", err)
		}
		id = rec.CommandID
	} else {
		rec, err := s.StartCommand(t.Context(), own, db.StartCommandParams{
			SandboxID: sandboxID, Mode: mode, Command: "sleep 1000", Captured: captured,
		})
		if err != nil {
			t.Fatalf("start: %v", err)
		}
		id = rec.CommandID
	}
	genExec(t, s, `UPDATE command_records SET created_at = now() - make_interval(secs => $2::float8),
		status = 'running' WHERE id = $1`, id, age.Seconds())
	// The sandbox's own creation events happened before the command did.
	genExec(t, s, `UPDATE sandbox_events SET created_at = created_at - make_interval(secs => $2::float8)
		WHERE sandbox_id = $1`, sandboxID, age.Seconds()+3600)
	return id
}

// sweepStateEvent records a state move of the sandbox at ago in the past.
func sweepStateEvent(t *testing.T, s *db.Store, own uuid.UUID, sandboxID, state string, ago time.Duration) {
	t.Helper()
	genExec(t, s, `INSERT INTO sandbox_events (sandbox_id, owner_id, type, data, created_at)
		VALUES ($1, $2, $3, '{}'::jsonb, now() - make_interval(secs => $4::float8))`,
		sandboxID, own, "state."+state, ago.Seconds())
}

// sweepOpen lists everything open and old enough, keyed by command id.
func sweepOpen(t *testing.T, s *db.Store) map[string]db.SweepCommand {
	t.Helper()
	rows, err := s.OpenCommandsForSweep(t.Context(), time.Now().Add(time.Minute), "", 1000)
	if err != nil {
		t.Fatalf("OpenCommandsForSweep: %v", err)
	}
	out := map[string]db.SweepCommand{}
	for _, r := range rows {
		out[r.CommandID] = r
	}
	return out
}

func sweepStatus(t *testing.T, s *db.Store, own uuid.UUID, sandboxID, commandID string) db.CommandRecord {
	t.Helper()
	rec, err := s.CommandByID(t.Context(), own, sandboxID, commandID)
	if err != nil {
		t.Fatalf("read command: %v", err)
	}
	return rec
}

// TestSweepOpenCommandsFacts: GoneSince says since when the VM is gone.
func TestSweepOpenCommandsFacts(t *testing.T) {
	s := outputOpen(t)
	own := owner(t, s)

	alive := commandSandboxFor(t, s, own)
	aliveCmd := sweepCommand(t, s, own, alive, db.CommandModeSync, false, 3*time.Hour)

	// The sandbox left its VM 30 h ago and came up again 20 h ago: the command
	// died with the first VM, and the resume does not bring it back.
	resumed := commandSandboxFor(t, s, own)
	resumedCmd := sweepCommand(t, s, own, resumed, db.CommandModeDetached, true, 48*time.Hour)
	sweepStateEvent(t, s, own, resumed, "archiving", 30*time.Hour)
	sweepStateEvent(t, s, own, resumed, "archived", 29*time.Hour)
	sweepStateEvent(t, s, own, resumed, "ready", 20*time.Hour)

	// Moves between states that have a VM are not a loss.
	busy := commandSandboxFor(t, s, own)
	busyCmd := sweepCommand(t, s, own, busy, db.CommandModeSync, false, 3*time.Hour)
	sweepStateEvent(t, s, own, busy, "idle", 2*time.Hour)
	sweepStateEvent(t, s, own, busy, "running", time.Hour)

	// A state move from before the command does not count.
	before := commandSandboxFor(t, s, own)
	beforeCmd := sweepCommand(t, s, own, before, db.CommandModeSync, false, time.Hour)
	sweepStateEvent(t, s, own, before, "archived", 5*time.Hour)

	// No event is left (retention), and the sandbox is stopped now: its
	// stopped_at stands in.
	stopped := commandSandboxFor(t, s, own)
	stoppedCmd := sweepCommand(t, s, own, stopped, db.CommandModeSync, true, 40*time.Hour)
	genExec(t, s, `UPDATE sandboxes SET state = 'archived',
		stopped_at = now() - interval '26 hours' WHERE id = $1`, stopped)
	genExec(t, s, `DELETE FROM sandbox_events WHERE sandbox_id = $1 AND created_at > now() - interval '60 hours'
		AND type LIKE 'state.%'`, stopped)

	// A finished row and a deleted sandbox's row are not listed.
	done := sweepCommand(t, s, own, alive, db.CommandModeSync, false, 3*time.Hour)
	genExec(t, s, `UPDATE command_records SET status = 'exited', exit_code = 0, finished_at = now() WHERE id = $1`, done)
	gone := commandSandboxFor(t, s, own)
	goneCmd := sweepCommand(t, s, own, gone, db.CommandModeSync, false, 3*time.Hour)
	genExec(t, s, `UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, gone)

	got := sweepOpen(t, s)
	for _, id := range []string{done, goneCmd} {
		if _, ok := got[id]; ok {
			t.Errorf("command %s is listed although it is final or its sandbox deleted", id)
		}
	}
	age := func(d time.Duration) time.Time { return time.Now().Add(-d) }
	near := func(t *testing.T, name string, got *time.Time, want time.Time) {
		t.Helper()
		if got == nil || got.Sub(want).Abs() > time.Minute {
			t.Errorf("%s: GoneSince = %v, want about %v", name, got, want)
		}
	}
	if g := got[aliveCmd]; g.GoneSince != nil || g.Captured {
		t.Errorf("alive: %+v, want no GoneSince", g)
	}
	near(t, "resumed", got[resumedCmd].GoneSince, age(30*time.Hour))
	if g := got[resumedCmd]; g.Mode != db.CommandModeDetached || !g.Captured || g.SandboxState != db.StateReady {
		t.Errorf("resumed row facts = %+v", g)
	}
	if g := got[busyCmd]; g.GoneSince != nil {
		t.Errorf("busy: GoneSince = %v, want nil: idle and running have a VM", g.GoneSince)
	}
	if g := got[beforeCmd]; g.GoneSince != nil {
		t.Errorf("before: GoneSince = %v, want nil: the move is older than the command", g.GoneSince)
	}
	near(t, "stopped", got[stoppedCmd].GoneSince, age(26*time.Hour))
}

// TestSweepOpenCommandsPaging: keyset order, the age filter and the limit.
func TestSweepOpenCommandsPaging(t *testing.T) {
	s := outputOpen(t)
	own := owner(t, s)
	sandbox := commandSandboxFor(t, s, own)
	var ids []string
	for range 5 {
		ids = append(ids, sweepCommand(t, s, own, sandbox, db.CommandModeSync, false, time.Hour))
	}
	young := sweepCommand(t, s, own, sandbox, db.CommandModeSync, false, time.Second)
	slices.Sort(ids)

	var seen []string
	after := ""
	for {
		page, err := s.OpenCommandsForSweep(t.Context(), time.Now().Add(-time.Minute), after, 2)
		if err != nil {
			t.Fatalf("page after %q: %v", after, err)
		}
		for _, r := range page {
			seen = append(seen, r.CommandID)
			after = r.CommandID
		}
		if len(page) < 2 {
			break
		}
	}
	if !slices.Equal(seen, ids) {
		t.Errorf("paged ids = %v, want %v (and not the young %s)", seen, ids, young)
	}
	if rows, err := s.OpenCommandsForSweep(t.Context(), time.Now(), "", 0); err != nil || rows != nil {
		t.Errorf("limit 0 = %v, %v, want nothing", rows, err)
	}
}

// TestLoseCommand: the first final status wins; a swept row has no exit.
func TestLoseCommand(t *testing.T) {
	s := outputOpen(t)
	own := owner(t, s)
	sandbox := commandSandboxFor(t, s, own)

	open := sweepCommand(t, s, own, sandbox, db.CommandModeSync, false, time.Hour)
	changed, err := s.LoseCommand(t.Context(), sandbox, open, true)
	if err != nil || !changed {
		t.Fatalf("LoseCommand open = %v, %v, want changed", changed, err)
	}
	rec := sweepStatus(t, s, own, sandbox, open)
	if rec.Status != db.CommandLost || !rec.OutputTruncated || rec.ExitCode != nil || rec.FinishedAt != nil {
		t.Errorf("swept row = %+v, want lost, truncated, no exit, no finish time", rec)
	}
	if changed, err := s.LoseCommand(t.Context(), sandbox, open, true); err != nil || changed {
		t.Errorf("second LoseCommand = %v, %v, want unchanged", changed, err)
	}

	final := sweepCommand(t, s, own, sandbox, db.CommandModeSync, false, time.Hour)
	if _, err := s.FinalizeCommand(t.Context(), own, sandbox, final, db.CommandObservation{
		Status: db.CommandExited, ExitCode: new(int32(5)),
	}); err != nil {
		t.Fatalf("finalize: %v", err)
	}
	if changed, err := s.LoseCommand(t.Context(), sandbox, final, true); err != nil || changed {
		t.Errorf("LoseCommand on an exited row = %v, %v, want unchanged", changed, err)
	}
	if rec := sweepStatus(t, s, own, sandbox, final); rec.Status != db.CommandExited || rec.ExitCode == nil || *rec.ExitCode != 5 || rec.OutputTruncated {
		t.Errorf("exited row = %+v, want it untouched", rec)
	}

	// The API writing its end after the sweep does not undo it either.
	late := sweepCommand(t, s, own, sandbox, db.CommandModeSync, false, time.Hour)
	if _, err := s.LoseCommand(t.Context(), sandbox, late, true); err != nil {
		t.Fatal(err)
	}
	if _, err := s.FinalizeCommand(t.Context(), own, sandbox, late, db.CommandObservation{
		Status: db.CommandExited, ExitCode: new(int32(0)),
	}); err != nil {
		t.Fatalf("late finalize: %v", err)
	}
	if rec := sweepStatus(t, s, own, sandbox, late); rec.Status != db.CommandLost {
		t.Errorf("status after a late exit = %q, want lost to stay", rec.Status)
	}

	if _, err := s.LoseCommand(t.Context(), sandbox, "cmd_unknown", false); err != nil {
		t.Errorf("unknown command: %v, want no error and no change", err)
	}
}

// TestSweepOnceRules runs the whole sweep on the cases of the brief.
func TestSweepOnceRules(t *testing.T) {
	s := outputOpen(t)
	own := owner(t, s)
	now := time.Now()
	p := cmdlog.SweepParams{Now: now, MaxTimeout: 2 * time.Hour, Margin: 5 * time.Minute, CapturedGrace: 24 * time.Hour}

	type tcase struct {
		name     string
		mode     db.CommandMode
		captured bool
		age      time.Duration
		// vmGone is how long ago the sandbox left its VM; 0 means it did not.
		vmGone time.Duration
		want   db.CommandStatus
	}
	cases := []tcase{
		{"uncaptured sync past timeout and margin", db.CommandModeSync, false, 2*time.Hour + 6*time.Minute, 0, db.CommandLost},
		{"uncaptured stream within timeout", db.CommandModeStream, false, time.Hour, 0, db.CommandRunning},
		{"uncaptured sync inside the margin", db.CommandModeSync, false, 2*time.Hour + time.Minute, 0, db.CommandRunning},
		{"uncaptured process past timeout", db.CommandModeProcess, false, 3 * time.Hour, 0, db.CommandLost},
		{"detached alive is never lost by age", db.CommandModeDetached, false, 100 * time.Hour, 0, db.CommandRunning},
		{"captured alive is never lost by age", db.CommandModeSync, true, 100 * time.Hour, 0, db.CommandRunning},
		{"uncaptured, VM gone past the margin", db.CommandModeSync, false, time.Hour, 10 * time.Minute, db.CommandLost},
		{"uncaptured, VM gone inside the margin", db.CommandModeSync, false, time.Hour, time.Minute, db.CommandRunning},
		{"detached, VM gone past the margin", db.CommandModeDetached, false, 30 * time.Minute, 10 * time.Minute, db.CommandLost},
		{"captured, VM gone 23 h", db.CommandModeSync, true, 48 * time.Hour, 23 * time.Hour, db.CommandRunning},
		{"captured, VM gone 25 h", db.CommandModeSync, true, 48 * time.Hour, 25 * time.Hour, db.CommandLost},
		{"captured detached, VM gone 25 h", db.CommandModeDetached, true, 48 * time.Hour, 25 * time.Hour, db.CommandLost},
	}
	type placed struct {
		sandbox, id string
	}
	rows := make([]placed, len(cases))
	for i, tc := range cases {
		sandbox := commandSandboxFor(t, s, own)
		rows[i] = placed{sandbox, sweepCommand(t, s, own, sandbox, tc.mode, tc.captured, tc.age)}
		if tc.vmGone > 0 {
			sweepStateEvent(t, s, own, sandbox, "archived", tc.vmGone)
			genExec(t, s, `UPDATE sandboxes SET state = 'archived', stopped_at = now() WHERE id = $1`, sandbox)
		}
	}
	res, err := cmdlog.SweepOnce(t.Context(), s, p)
	if err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	wantLost := 0
	for i, tc := range cases {
		rec := sweepStatus(t, s, own, rows[i].sandbox, rows[i].id)
		if rec.Status != tc.want {
			t.Errorf("%s: status = %q, want %q", tc.name, rec.Status, tc.want)
		}
		if tc.want == db.CommandLost {
			wantLost++
			if rec.OutputTruncated != !tc.captured {
				t.Errorf("%s: outputTruncated = %v, want %v", tc.name, rec.OutputTruncated, !tc.captured)
			}
		}
	}
	if res.Lost != wantLost || res.Examined < len(cases) {
		t.Errorf("result = %+v, want %d lost of at least %d examined", res, wantLost, len(cases))
	}
	// A second sweep finds nothing new.
	if again, err := cmdlog.SweepOnce(t.Context(), s, p); err != nil || again.Lost != 0 {
		t.Errorf("second sweep = %+v, %v, want nothing lost", again, err)
	}
}

// TestSweepCapturedRowTakesLateOutput is the safety of the 24-hour rule: a
// captured command swept to lost is not closed to its node. When the node
// comes back, the collector appends the rest and finishes the output, and the
// status stays lost.
func TestSweepCapturedRowTakesLateOutput(t *testing.T) {
	s := outputOpen(t)
	c := outputNew(t, s)
	c.data(db.StreamStdout, 10)
	genExec(t, s, `UPDATE command_records SET created_at = now() - interval '48 hours', status = 'running'
		WHERE id = $1`, c.id)
	sweepStateEvent(t, s, c.own, c.sandbox, "archived", 30*time.Hour)
	genExec(t, s, `UPDATE sandboxes SET state = 'archived', stopped_at = now() - interval '30 hours'
		WHERE id = $1`, c.sandbox)

	res, err := cmdlog.SweepOnce(t.Context(), s, cmdlog.SweepParams{Now: time.Now()})
	if err != nil || res.Lost == 0 {
		t.Fatalf("SweepOnce = %+v, %v, want the row lost", res, err)
	}
	if rec := sweepStatus(t, s, c.own, c.sandbox, c.id); rec.Status != db.CommandLost {
		t.Fatalf("status after the sweep = %q, want lost", rec.Status)
	}

	// The node returns: more output, then the end.
	c.data(db.StreamStdout, 5)
	rec, err := s.FinishOutput(c.ctx, db.FinishOutputParams{
		SandboxID: c.sandbox, CommandID: c.id, NodeStatus: "exited",
		Observation: db.CommandObservation{
			Status: db.CommandExited, ExitCode: new(int32(0)), StdoutBytes: 15,
		},
	})
	if err != nil {
		t.Fatalf("FinishOutput after the sweep: %v", err)
	}
	if rec.Status != db.CommandLost || rec.ExitCode != nil {
		t.Errorf("status after the collector's end = %q exit %v, want lost with no exit", rec.Status, rec.ExitCode)
	}
	if rec.NodeStatus != "exited" || rec.OutputCompleteAt == nil || rec.StoredStdout != 15 || rec.StdoutBytes != 15 {
		t.Errorf("row after FinishOutput = %+v, want the node's status, complete, 15 bytes", rec)
	}
	// And the output is complete for good: a repeat is refused.
	if _, err := c.addCtx(c.ctx, db.StreamStdout, 1, outputUnlimited, false); !errors.Is(err, db.ErrOutputOffset) {
		t.Errorf("append after the end = %v, want ErrOutputOffset", err)
	}
}
