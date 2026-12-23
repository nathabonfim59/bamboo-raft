package db_test

// Real-Postgres tests (BBRAFT_TEST_DATABASE_URL, through dbtest.Open) of the
// store half of the sweep that ends undelivered output: which nodes and commands
// it lists, what ending does to a row, the locks, the node in a command's
// record, and the index. Whole scenarios with a node, a collector and the
// reader are in internal/cmdlog/collector. Helpers carry the undelivered
// prefix.

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// undeliveredNode registers a node that has command_output, or not.
func undeliveredNode(t *testing.T, s *db.Store, id string, output bool, seen time.Time) {
	t.Helper()
	info := db.NodeInfo{
		ID: id, CPUModel: "test-cpu", QEMUVersion: "9.2", DefaultImage: "img",
		Capacity: db.Resources{VCPUs: 64, MemoryMiB: 65536}, DiskFreeGiB: 2000, SeenAt: seen,
	}
	if output {
		info.Features = []string{db.FeatureCommandOutput, db.FeatureHealth}
	}
	if err := s.UpsertNodeInfo(t.Context(), info); err != nil {
		t.Fatalf("upsert node %s: %v", id, err)
	}
}

// undeliveredOn is a captured sync command that was started on a node.
func undeliveredOn(t *testing.T, s *db.Store, own uuid.UUID, nodeID string) *outputCmd {
	t.Helper()
	c := outputStart(t, s, own, commandSandboxFor(t, s, own), true)
	genExec(t, s, `UPDATE command_records SET node_id = $2 WHERE id = $1`, c.id, nodeID)
	return c
}

// listed is the command as a sweep would list it now.
func (c *outputCmd) listed() db.UndeliveredCommand {
	c.t.Helper()
	rec := sweepStatus(c.t, c.s, c.own, c.sandbox, c.id)
	return db.UndeliveredCommand{
		CommandID: c.id, SandboxID: c.sandbox, Status: rec.Status,
		StoredStdout: rec.StoredStdout, StoredStderr: rec.StoredStderr,
	}
}

// undeliveredUntil reads nodes.command_output_until, nil for NULL.
func undeliveredUntil(t *testing.T, s *db.Store, id string) *time.Time {
	t.Helper()
	var at *time.Time
	if err := s.Pool().QueryRow(t.Context(), `SELECT command_output_until FROM nodes WHERE id = $1`, id).Scan(&at); err != nil {
		t.Fatal(err)
	}
	return at
}

// TestUndeliveredNodes: only nodes that owe output are listed, with what says
// whether they can still deliver.
func TestUndeliveredNodes(t *testing.T) {
	s := outputOpen(t)
	own := owner(t, s)
	now := time.Now().Truncate(time.Millisecond)
	undeliveredNode(t, s, "n-blip", true, now.Add(-time.Minute))
	undeliveredNode(t, s, "n-down", false, now)
	undeliveredNode(t, s, "n-idle", true, now)
	undeliveredNode(t, s, "n-up", true, now)
	// The downgrade was three hours ago, and the node has been up since.
	genExec(t, s, `UPDATE nodes SET command_output_until = $1 WHERE id = 'n-down'`, now.Add(-3*time.Hour))
	// What the inventory writer does on a disconnect.
	if err := s.TouchNodeSeen(t.Context(), "n-blip", time.Unix(0, 0)); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"n-blip", "n-down", "n-gone", "n-up", "n-up"} {
		undeliveredOn(t, s, own, id)
	}
	// Nothing is owed for these two.
	genExec(t, s, `UPDATE command_records SET output_complete_at = now() WHERE id = $1`, undeliveredOn(t, s, own, "n-idle").id)
	outputStart(t, s, own, commandSandboxFor(t, s, own), false)

	got, err := s.UndeliveredNodes(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	want := []db.UndeliveredNode{
		{NodeID: "n-blip", Registered: true, LastSeenAt: time.Unix(0, 0), LastDelivery: now.Add(-time.Minute), CommandOutput: true},
		{NodeID: "n-down", Registered: true, LastSeenAt: now, LastDelivery: now.Add(-3 * time.Hour)},
		{NodeID: "n-gone"},
		{NodeID: "n-up", Registered: true, LastSeenAt: now, LastDelivery: now, CommandOutput: true},
	}
	if !slices.EqualFunc(got, want, func(a, b db.UndeliveredNode) bool {
		return a.NodeID == b.NodeID && a.Registered == b.Registered && a.CommandOutput == b.CommandOutput &&
			a.LastSeenAt.Equal(b.LastSeenAt) && a.LastDelivery.Equal(b.LastDelivery)
	}) {
		t.Errorf("nodes:\n%+v\nwant\n%+v", got, want)
	}
}

// TestUndeliveredCommandsLimits: both sides of the age limits, what counts as the
// end of a command, and the rows that are never listed.
func TestUndeliveredCommandsLimits(t *testing.T) {
	s := outputOpen(t)
	own := owner(t, s)
	now := time.Now().Truncate(time.Millisecond)
	ended, created := now.Add(-24*time.Hour), now.Add(-26*time.Hour)
	const tick = time.Millisecond
	year9999 := time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC)
	long := now.Add(-100 * time.Hour)
	type row struct {
		name                       string
		mode                       db.CommandMode
		status                     string
		created, finished, updated time.Time // zero finished: NULL
		due, dueIfGone             bool
	}
	rows := []row{
		{"ended at the limit", db.CommandModeSync, "exited", long, ended, ended, true, true},
		{"ended just after it", db.CommandModeSync, "exited", long, ended.Add(tick), ended.Add(tick), false, false},
		{"detached, ended at the limit", db.CommandModeDetached, "killed", long, ended, ended, true, true},
		{"a finish time in the future counts from when it was written", db.CommandModeSync, "exited", long, year9999, ended, true, true},
		{"the same, written just after the limit", db.CommandModeSync, "exited", long, year9999, ended.Add(tick), false, false},
		{"written again later", db.CommandModeSync, "exited", long, ended, now, true, true},
		{"a finish time from before it was created", db.CommandModeSync, "exited", ended.Add(tick), time.Unix(0, 0), now, false, false},
		{"lost without a finish time, at the limit", db.CommandModeSync, "lost", long, time.Time{}, ended, true, true},
		{"lost without a finish time, after it", db.CommandModeSync, "lost", long, time.Time{}, ended.Add(tick), false, false},
		{"starting, at the limit", db.CommandModeSync, "starting", created, time.Time{}, now, true, true},
		{"starting, after it", db.CommandModeSync, "starting", created.Add(tick), time.Time{}, created, false, false},
		{"running stream", db.CommandModeStream, "running", created, time.Time{}, now, true, true},
		{"running process", db.CommandModeProcess, "running", created, time.Time{}, now, true, true},
		{"running detached", db.CommandModeDetached, "running", long, time.Time{}, long, false, true},
		{"starting detached", db.CommandModeDetached, "starting", long, time.Time{}, long, false, true},
		{"young detached", db.CommandModeDetached, "running", created.Add(tick), time.Time{}, long, false, false},
	}
	names := map[string]string{}
	place := func(r row) (sandbox, id string) {
		sandbox = commandSandboxFor(t, s, own)
		id = sweepCommand(t, s, own, sandbox, r.mode, true, 0)
		var finished *time.Time
		if !r.finished.IsZero() {
			finished = &r.finished
		}
		genExec(t, s, `UPDATE command_records SET status = $2, created_at = $3, finished_at = $4, updated_at = $5 WHERE id = $1`,
			id, r.status, r.created, finished, r.updated)
		names[id] = r.name
		return sandbox, id
	}
	for _, r := range rows {
		place(r)
	}
	other := row{"not listed", db.CommandModeSync, "exited", long, long, long, false, false}
	deleted, _ := place(other)
	genExec(t, s, `UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, deleted)
	for _, set := range []string{"captured = false", "output_complete_at = now()", "node_id = 'node-other'"} {
		_, id := place(other)
		genExec(t, s, `UPDATE command_records SET `+set+` WHERE id = $1`, id)
	}

	for _, gone := range []bool{false, true} {
		t.Run(fmt.Sprintf("node gone %t", gone), func(t *testing.T) {
			var want []string
			for _, r := range rows {
				if r.due && !gone || r.dueIfGone && gone {
					want = append(want, r.name)
				}
			}
			var got []string
			after := ""
			for { // pages of 2, in id order
				page, err := s.UndeliveredCommands(t.Context(), db.UndeliveredParams{
					NodeID: "node-a", EndedBefore: ended, CreatedBefore: created, OpenDetached: gone, After: after, Limit: 2,
				})
				if err != nil {
					t.Fatal(err)
				}
				for _, c := range page {
					if c.CommandID <= after {
						t.Errorf("%s after %s", c.CommandID, after)
					}
					after = c.CommandID
					got = append(got, names[c.CommandID])
				}
				if len(page) < 2 {
					break
				}
			}
			slices.Sort(got)
			slices.Sort(want)
			if !slices.Equal(got, want) {
				t.Errorf("listed\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
		})
	}
	if page, err := s.UndeliveredCommands(t.Context(), db.UndeliveredParams{NodeID: "node-a"}); err != nil || page != nil {
		t.Errorf("limit 0: %v, %v", page, err)
	}
}

// TestGiveUpOutputRow (E5): what ending a command's output does to its row. The
// first final status stays with its times; only a command that becomes lost
// counts for its retention from now.
func TestGiveUpOutputRow(t *testing.T) {
	s := outputOpen(t)
	own := owner(t, s)
	past := time.Now().Add(-50 * time.Hour).Truncate(time.Millisecond)
	for _, tc := range []struct {
		name          string
		status        db.CommandStatus
		finished      bool
		stdout, total int
		wantStatus    db.CommandStatus
		truncated     bool
	}{
		{"exited, all stored", db.CommandExited, true, 5, 5, db.CommandExited, false},
		{"exited, some stored", db.CommandExited, true, 5, 9, db.CommandExited, true},
		{"killed, nothing stored", db.CommandKilled, true, 0, 9, db.CommandKilled, true},
		{"timed out", db.CommandTimedOut, true, 0, 1, db.CommandTimedOut, true},
		{"lost", db.CommandLost, false, 5, 0, db.CommandLost, true},
		{"running", db.CommandRunning, false, 5, 0, db.CommandLost, true},
		{"starting", db.CommandStarting, false, 0, 0, db.CommandLost, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := outputStart(t, s, own, commandSandboxFor(t, s, own), true)
			if tc.stdout > 0 {
				c.data(db.StreamStdout, tc.stdout)
			}
			genExec(t, s, `UPDATE command_records SET status = $2, stdout_bytes = $3, created_at = $4, updated_at = $4,
				finished_at = CASE WHEN $5 THEN $4::timestamptz END WHERE id = $1`, c.id, tc.status, tc.total, past, tc.finished)
			before := sweepStatus(t, s, own, c.sandbox, c.id)
			ended, err := s.GiveUpOutput(c.ctx, db.GiveUpParams{Reason: db.GiveUpNoJournal, Command: c.listed()})
			if err != nil || !ended {
				t.Fatalf("GiveUpOutput = %t, %v", ended, err)
			}
			rec := sweepStatus(t, s, own, c.sandbox, c.id)
			size := int64(max(tc.stdout, tc.total))
			if rec.Status != tc.wantStatus || rec.OutputTruncated != tc.truncated || rec.NodeStatus != "" || rec.OutputCompleteAt == nil ||
				rec.StoredStdout != size || rec.StdoutBytes != size || rec.StoredStderr != 0 || rec.StderrBytes != 0 {
				t.Errorf("row: %+v", rec)
			}
			if (rec.FinishedAt == nil) != (before.FinishedAt == nil) || rec.FinishedAt != nil && !rec.FinishedAt.Equal(*before.FinishedAt) {
				t.Errorf("finished %v, was %v", rec.FinishedAt, before.FinishedAt)
			}
			becameLost := tc.wantStatus != tc.status
			if moved := !rec.UpdatedAt.Equal(before.UpdatedAt); moved != becameLost {
				t.Errorf("updated %v, was %v", rec.UpdatedAt, before.UpdatedAt)
			}
			if n := count(t, s, `SELECT count(*) FROM command_output_segments WHERE command_id = $1 AND kind = 'gap'
				AND gap_reason = 'lost' AND start_offset = $2 AND end_offset = $3`, c.id, tc.stdout, tc.total); n != min(1, int64(max(0, tc.total-tc.stdout))) {
				t.Errorf("%d gaps", n)
			}
			// It is over: no second end, no more output, and a late end is taken
			// without a change.
			if again, err := s.GiveUpOutput(c.ctx, db.GiveUpParams{Reason: db.GiveUpNoJournal, Command: c.listed()}); err != nil || again {
				t.Errorf("second GiveUpOutput = %t, %v", again, err)
			}
			if _, err := c.add(db.StreamStdout, 1, outputUnlimited, false); !errors.Is(err, db.ErrOutputOffset) {
				t.Errorf("append afterwards = %v", err)
			}
			late, err := s.FinishOutput(c.ctx, db.FinishOutputParams{
				SandboxID: c.sandbox, CommandID: c.id, NodeStatus: "exited", Observation: outputExited(0, 1000, 0),
			})
			if err != nil || late.NodeStatus != "" || late.Status != tc.wantStatus || late.StdoutBytes != size {
				t.Errorf("a late end: %+v, %v", late, err)
			}
		})
	}
	if _, err := s.GiveUpOutput(t.Context(), db.GiveUpParams{Command: undeliveredOn(t, s, own, "node-a").listed()}); err == nil {
		t.Error("a decision without a reason was taken")
	}
}

// TestGiveUpWaitsForTheCollector (E4, condition b): an append that holds the locks
// when the sweep arrives is seen by it, and the other way round.
func TestGiveUpWaitsForTheCollector(t *testing.T) {
	s := outputOpen(t)
	c := outputNew(t, s)
	c.data(db.StreamStdout, 10)
	genExec(t, s, `UPDATE command_records SET status = 'exited', finished_at = now(), stdout_bytes = 30 WHERE id = $1`, c.id)
	seen := c.listed()

	// The transaction of an append that is not committed yet.
	tx, err := s.Pool().Begin(c.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(t.Context()) //nolint:errcheck // committed below
	for _, q := range []string{
		`SELECT 1 FROM sandboxes WHERE id = $2 AND $1 <> '' FOR NO KEY UPDATE`,
		`INSERT INTO command_output_segments (owner_id, sandbox_id, command_id, stream, start_offset, end_offset, kind, inline_data, encoded_bytes)
			SELECT owner_id, id, $1::text, 1, 10, 20, 'data', 'x'::bytea, 1 FROM sandboxes WHERE id = $2`,
		`UPDATE command_records SET stored_stdout = 20 WHERE id = $1 AND sandbox_id = $2`,
	} {
		if _, err := tx.Exec(c.ctx, q, c.id, c.sandbox); err != nil {
			t.Fatal(err)
		}
	}
	type result struct {
		ended bool
		err   error
	}
	done := make(chan result, 1)
	go func() {
		ended, err := s.GiveUpOutput(c.ctx, db.GiveUpParams{Reason: db.GiveUpNoJournal, Command: seen})
		done <- result{ended, err}
	}()
	outputWaitForLock(t, s, "FROM sandboxes", "FOR NO KEY UPDATE")
	if err := tx.Commit(c.ctx); err != nil {
		t.Fatal(err)
	}
	if r := <-done; r.err != nil || r.ended {
		t.Fatalf("GiveUpOutput after an append = %t, %v, want nothing done", r.ended, r.err)
	}
	if rec := sweepStatus(t, s, c.own, c.sandbox, c.id); rec.OutputCompleteAt != nil || rec.StoredStdout != 20 || outputRows(t, s, c.id) != 2 {
		t.Errorf("row: %+v, %d segments", rec, outputRows(t, s, c.id))
	}
	// The next sweep lists it as it is now.
	if ended, err := s.GiveUpOutput(c.ctx, db.GiveUpParams{Reason: db.GiveUpNoJournal, Command: c.listed()}); err != nil || !ended {
		t.Fatalf("GiveUpOutput = %t, %v", ended, err)
	}
	if n := count(t, s, `SELECT count(*) FROM command_output_segments WHERE command_id = $1 AND kind = 'gap'
		AND start_offset = 20 AND end_offset = 30`, c.id); n != 1 {
		t.Error("the gap does not begin where the stored output ends")
	}
}

// TestStartFailureEndsOutput (E1, case a): a refused start ends the output in the
// same write, by command id and by process id.
func TestStartFailureEndsOutput(t *testing.T) {
	s := outputOpen(t)
	own := owner(t, s)
	sandbox := commandSandboxFor(t, s, own)
	failed := db.CommandObservation{Status: db.CommandFailed, FinishedAt: new(time.Now())}
	for _, captured := range []bool{true, false} {
		for _, mode := range []db.CommandMode{db.CommandModeSync, db.CommandModeStream} {
			rec, err := s.StartCommand(t.Context(), own, db.StartCommandParams{SandboxID: sandbox, Mode: mode, Command: "x", Captured: captured})
			if err != nil {
				t.Fatal(err)
			}
			got, err := s.FinalizeCommand(t.Context(), own, sandbox, rec.CommandID, failed)
			if err != nil || got.Status != db.CommandFailed || (got.OutputCompleteAt != nil) != captured || got.OutputTruncated {
				t.Errorf("%s captured %t: %+v, %v", mode, captured, got, err)
			}
		}
		rec, err := s.AllocateCommand(t.Context(), own, db.AllocateCommandParams{SandboxID: sandbox, Command: "x", Captured: captured})
		if err != nil {
			t.Fatal(err)
		}
		got, err := s.ObserveCommand(t.Context(), own, sandbox, rec.ProcessID, failed)
		if err != nil || got.Status != db.CommandFailed || (got.OutputCompleteAt != nil) != captured {
			t.Errorf("detached captured %t: %+v, %v", captured, got, err)
		}
	}
	// An ordinary end does not: the node delivers it.
	c := outputStart(t, s, own, sandbox, true)
	if got, err := s.FinalizeCommand(t.Context(), own, sandbox, c.id, outputExited(1, 0, 0)); err != nil || got.OutputCompleteAt != nil {
		t.Errorf("exited: %+v, %v", got, err)
	}
}

// TestCommandRecordNamesItsNode (condition d): the record keeps the node the
// command was started on, the sandbox may move and the node may be deleted, and a
// start for a node the sandbox is not on any more is refused without a trace.
func TestCommandRecordNamesItsNode(t *testing.T) {
	s := outputOpen(t)
	undeliveredNode(t, s, "node-b", true, time.Now())
	own := owner(t, s)
	sandbox := commandSandboxFor(t, s, own)
	start := func(node string) (db.CommandRecord, error) {
		return s.StartCommand(t.Context(), own, db.StartCommandParams{
			SandboxID: sandbox, Mode: db.CommandModeSync, Command: "x", Captured: true, NodeID: node})
	}
	allocate := func(node string) (db.CommandRecord, error) {
		return s.AllocateCommand(t.Context(), own, db.AllocateCommandParams{
			SandboxID: sandbox, Command: "x", Captured: true, NodeID: node})
	}
	var ids []string
	for _, node := range []string{"", "node-a"} {
		for name, f := range map[string]func(string) (db.CommandRecord, error){"start": start, "allocate": allocate} {
			rec, err := f(node)
			if err != nil || rec.NodeID != "node-a" {
				t.Fatalf("%s for %q: node %q, %v", name, node, rec.NodeID, err)
			}
			ids = append(ids, rec.CommandID)
		}
	}
	genExec(t, s, `UPDATE sandboxes SET node_id = 'node-b' WHERE id = $1`, sandbox)
	rows := count(t, s, `SELECT count(*) FROM command_records`)
	for name, f := range map[string]func(string) (db.CommandRecord, error){"start": start, "allocate": allocate} {
		if _, err := f("node-a"); !errors.Is(err, db.ErrSandboxMoved) {
			t.Errorf("%s after the move = %v, want ErrSandboxMoved", name, err)
		}
	}
	if n := count(t, s, `SELECT count(*) FROM command_records`); n != rows {
		t.Errorf("%d records after the refusals, want %d", n, rows)
	}
	if rec, err := allocate("node-b"); err != nil || rec.NodeID != "node-b" || rec.ProcessID != 3 {
		t.Errorf("after the refusals: process %d on %q, %v, want 3 on node-b", rec.ProcessID, rec.NodeID, err)
	}
	// Deleting the node row does not fail because of the records, and they keep it.
	genExec(t, s, `DELETE FROM nodes WHERE id = 'node-a'`)
	for _, id := range ids {
		if rec := sweepStatus(t, s, own, sandbox, id); rec.NodeID != "node-a" {
			t.Errorf("node of %s = %q", id, rec.NodeID)
		}
	}
	if _, err := s.Pool().Exec(t.Context(), `UPDATE command_records SET node_id = NULL WHERE id = $1`, ids[0]); err == nil {
		t.Error("a captured command without a node was accepted")
	}
}

// TestCommandOutputUntil: nodes.command_output_until is NULL only while the node has
// command_output, however the row came to be.
func TestCommandOutputUntil(t *testing.T) {
	s := outputOpen(t)
	recent := func(name string, at *time.Time) {
		t.Helper()
		if at == nil || time.Since(*at).Abs() > time.Minute {
			t.Errorf("%s: until %v, want about now", name, at)
		}
	}
	now := time.Now()
	undeliveredNode(t, s, "n", true, now)
	if at := undeliveredUntil(t, s, "n"); at != nil {
		t.Errorf("registered with the feature: until %v, want NULL", at)
	}
	undeliveredNode(t, s, "n", false, now)
	recent("feature gone", undeliveredUntil(t, s, "n"))
	past := now.Add(-5 * time.Hour).Truncate(time.Millisecond)
	genExec(t, s, `UPDATE nodes SET command_output_until = $1 WHERE id = 'n'`, past)
	undeliveredNode(t, s, "n", false, now)
	if at := undeliveredUntil(t, s, "n"); at == nil || !at.Equal(past) {
		t.Errorf("still without it: until %v, want %v", at, past)
	}
	undeliveredNode(t, s, "n", true, now)
	if at := undeliveredUntil(t, s, "n"); at != nil {
		t.Errorf("feature back: until %v, want NULL", at)
	}
	// Deleted, and registered again by a build without the feature.
	genExec(t, s, `DELETE FROM nodes WHERE id = 'n'`)
	undeliveredNode(t, s, "n", false, now)
	recent("registered without the feature", undeliveredUntil(t, s, "n"))
	genExec(t, s, `UPDATE nodes SET command_output_until = NULL WHERE id = 'n'`)
	undeliveredNode(t, s, "n", false, now)
	recent("repaired", undeliveredUntil(t, s, "n"))
}

// TestCommandOutputUntilUpgrade: the migration sets it for the nodes that are there.
func TestCommandOutputUntilUpgrade(t *testing.T) {
	s := outputOpen(t)
	undeliveredNode(t, s, "n-with", true, time.Now())
	undeliveredNode(t, s, "n-without", false, time.Now())
	if err := outputDown(t, s); err != nil {
		t.Fatalf("down: %v", err)
	}
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up: %v", err)
	}
	if at := undeliveredUntil(t, s, "n-with"); at != nil {
		t.Errorf("with the feature: until %v, want NULL", at)
	}
	if at := undeliveredUntil(t, s, "n-without"); at == nil || time.Since(*at).Abs() > time.Minute {
		t.Errorf("without the feature: until %v, want about now", at)
	}
}

// TestUndeliveredQueriesUseTheirIndex fills the table like an install, with about 2
// percent of the captured commands undelivered, and checks with sequential
// scans switched off that both queries of the sweep walk the partial index.
func TestUndeliveredQueriesUseTheirIndex(t *testing.T) {
	s := outputOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 1000, MemoryMiB: 1 << 20, DiskGiB: 100000})
	for range 4 {
		own := owner(t, s)
		for range 50 {
			commandSandboxFor(t, s, own)
		}
	}
	now := time.Now()
	genExec(t, s, `
		INSERT INTO command_records (id, owner_id, sandbox_id, mode, command, status, captured, node_id,
			output_complete_at, finished_at, created_at, updated_at)
		SELECT 'cmd_' || translate(to_char(t.n, 'FM000000000000'), '01', 'ab'), t.owner_id, t.sandbox_id, 'sync', 'echo plan',
		       'exited', true, 'node-' || (t.n % 5), CASE WHEN t.n % 50 <> 0 THEN $1::timestamptz END,
		       $1::timestamptz - t.n * interval '1 minute', $1::timestamptz - t.n * interval '1 minute', $1::timestamptz
		FROM (SELECT s.owner_id, s.id AS sandbox_id, row_number() OVER () AS n
		      FROM sandboxes s CROSS JOIN generate_series(1, 60)) AS t`, now)
	genExec(t, s, `ANALYZE command_records, sandboxes, nodes`)
	if got := count(t, s, `SELECT count(*) FROM command_records`); got != 12000 {
		t.Fatalf("fixture has %d command records, want 12000", got)
	}
	for name, q := range map[string]struct {
		sql  string
		args []any
	}{
		"nodes":    {db.UndeliveredNodesSQLForTest, nil},
		"commands": {db.UndeliveredCommandsSQLForTest, []any{"node-0", "", now, false, now, 100}},
	} {
		t.Run(name, func(t *testing.T) {
			tx, err := s.Pool().Begin(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(t.Context()) //nolint:errcheck // read only
			if _, err := tx.Exec(t.Context(), `SET LOCAL enable_seqscan = off`); err != nil {
				t.Fatal(err)
			}
			rows, err := tx.Query(t.Context(), `EXPLAIN `+q.sql, q.args...)
			if err != nil {
				t.Fatalf("EXPLAIN: %v", err)
			}
			var plan strings.Builder
			for rows.Next() {
				var line string
				if err := rows.Scan(&line); err != nil {
					t.Fatal(err)
				}
				plan.WriteString(line + "\n")
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(plan.String(), "command_records_undelivered_idx") || strings.Contains(plan.String(), "command_records_pkey") {
				t.Errorf("the plan does not walk the partial index:\n%s", plan.String())
			}
		})
	}
}
