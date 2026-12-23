package db_test

// Real-Postgres tests of the retention sweep of command records and of the
// plans of its queries (BBRAFT_TEST_DATABASE_URL, through dbtest.Open).
// Helpers carry the retention prefix.

import (
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

const (
	retentionCommandAge = 90 * 24 * time.Hour
	retentionProcessAge = 72 * time.Hour
	retentionMargin     = time.Minute
)

// retentionParams are the sweep's limits at one instant.
func retentionParams(now time.Time) db.RetentionParams {
	return db.RetentionParams{Now: now, CommandAge: retentionCommandAge, ProcessAge: retentionProcessAge}
}

// retentionRecord is a command row of the given mode and final state:
// finished ago before now (nil: no finish time) and last updated updated ago.
// status is the row's status.
type retentionRecord struct {
	s       *db.Store
	own     uuid.UUID
	sandbox string
	id      string
}

// retentionAdd starts a captured command of mode on sandbox and sets its state
// by SQL, since the store never writes a finish time in the past.
func retentionAdd(t *testing.T, s *db.Store, own uuid.UUID, sandbox string, mode db.CommandMode, status db.CommandStatus, now time.Time, finishedAgo, updatedAgo *time.Duration) retentionRecord {
	t.Helper()
	var id string
	if mode == db.CommandModeDetached {
		rec, err := s.AllocateCommand(t.Context(), own, db.AllocateCommandParams{
			SandboxID: sandbox, Command: "sleep 1", Captured: true,
		})
		if err != nil {
			t.Fatalf("allocate: %v", err)
		}
		id = rec.CommandID
	} else {
		rec, err := s.StartCommand(t.Context(), own, db.StartCommandParams{
			SandboxID: sandbox, Mode: mode, Command: "echo retention", Captured: true,
		})
		if err != nil {
			t.Fatalf("start: %v", err)
		}
		id = rec.CommandID
	}
	var finished, updated *time.Time
	if finishedAgo != nil {
		finished = new(now.Add(-*finishedAgo))
	}
	if updatedAgo != nil {
		updated = new(now.Add(-*updatedAgo))
	} else {
		updated = new(now)
	}
	genExec(t, s, `UPDATE command_records SET status = $2, finished_at = $3, updated_at = $4 WHERE id = $1`,
		id, string(status), finished, updated)
	return retentionRecord{s: s, own: own, sandbox: sandbox, id: id}
}

func (r retentionRecord) exists(t *testing.T) bool {
	t.Helper()
	return count(t, r.s, `SELECT count(*) FROM command_records WHERE id = $1`, r.id) == 1
}

// retentionSegments gives a record n inline data segments of one byte each.
func retentionSegments(t *testing.T, r retentionRecord, n int, spooled bool) {
	t.Helper()
	c := &outputCmd{t: t, ctx: outputBound(t, outputTestBound), s: r.s, own: r.own, sandbox: r.sandbox, id: r.id}
	for range n {
		if _, err := c.add(db.StreamStdout, 1, outputSpoolLimits, spooled); err != nil {
			t.Fatalf("segment: %v", err)
		}
	}
}

// TestRetentionByModeAtTheLimit: each mode just before and after its limit,
// counted from finished_at; process records after the process retention, the
// others after the command retention.
func TestRetentionByModeAtTheLimit(t *testing.T) {
	s := outputOpen(t)
	own := owner(t, s)
	sandbox := commandSandboxFor(t, s, own)
	now := time.Now()

	type pair struct{ kept, deleted retentionRecord }
	rows := map[db.CommandMode]pair{}
	for _, mode := range []db.CommandMode{db.CommandModeSync, db.CommandModeStream, db.CommandModeDetached, db.CommandModeProcess} {
		limit := retentionCommandAge
		if mode == db.CommandModeProcess {
			limit = retentionProcessAge
		}
		rows[mode] = pair{
			kept:    retentionAdd(t, s, own, sandbox, mode, db.CommandExited, now, ptr(limit-retentionMargin), nil),
			deleted: retentionAdd(t, s, own, sandbox, mode, db.CommandExited, now, ptr(limit+retentionMargin), nil),
		}
		retentionSegments(t, rows[mode].kept, 2, false)
		retentionSegments(t, rows[mode].deleted, 3, false)
	}
	// A process record is old by the process retention only: past 72 h but
	// within 90 days it goes, a sync one of the same age stays.
	young := retentionAdd(t, s, own, sandbox, db.CommandModeSync, db.CommandExited, now, ptr(retentionProcessAge+24*time.Hour), nil)

	res, err := s.DeleteExpiredCommands(t.Context(), retentionParams(now))
	if err != nil {
		t.Fatalf("DeleteExpiredCommands: %v", err)
	}
	if res.Commands != 4 || res.Segments != 12 {
		t.Errorf("result = %+v, want 4 commands and 12 segments", res)
	}
	for mode, p := range rows {
		if !p.kept.exists(t) {
			t.Errorf("%s: the record %s before its limit was deleted", mode, retentionMargin)
		}
		if p.deleted.exists(t) {
			t.Errorf("%s: the record %s after its limit is still there", mode, retentionMargin)
		}
		if got := outputRows(t, s, p.kept.id); got != 2 {
			t.Errorf("%s: the kept record has %d segments, want 2", mode, got)
		}
		if got := outputRows(t, s, p.deleted.id); got != 0 {
			t.Errorf("%s: the deleted record left %d segments", mode, got)
		}
	}
	if !young.exists(t) {
		t.Error("a sync record of 73 hours was deleted by the process retention")
	}

	// A second sweep finds nothing.
	if res, err := s.DeleteExpiredCommands(t.Context(), retentionParams(now)); err != nil || res.Commands != 0 {
		t.Errorf("second sweep = %+v, %v", res, err)
	}
}

// TestRetentionLostWithoutFinishTime: a lost record without a finish time
// counts from updated_at, by its mode's limit; one with a finish time counts
// from that, whatever updated_at says.
func TestRetentionLostWithoutFinishTime(t *testing.T) {
	s := outputOpen(t)
	own := owner(t, s)
	sandbox := commandSandboxFor(t, s, own)
	now := time.Now()

	syncBefore := retentionAdd(t, s, own, sandbox, db.CommandModeSync, db.CommandLost, now, nil, ptr(retentionCommandAge-retentionMargin))
	syncAfter := retentionAdd(t, s, own, sandbox, db.CommandModeSync, db.CommandLost, now, nil, ptr(retentionCommandAge+retentionMargin))
	procBefore := retentionAdd(t, s, own, sandbox, db.CommandModeProcess, db.CommandLost, now, nil, ptr(retentionProcessAge-retentionMargin))
	procAfter := retentionAdd(t, s, own, sandbox, db.CommandModeProcess, db.CommandLost, now, nil, ptr(retentionProcessAge+retentionMargin))
	// With a finish time, old updated_at does not matter, and a recent finish
	// keeps the record although it was updated long ago.
	finishedRecent := retentionAdd(t, s, own, sandbox, db.CommandModeSync, db.CommandLost, now, ptr(time.Hour), ptr(retentionCommandAge+time.Hour))
	finishedOld := retentionAdd(t, s, own, sandbox, db.CommandModeSync, db.CommandLost, now, ptr(retentionCommandAge+retentionMargin), ptr(time.Minute))

	res, err := s.DeleteExpiredCommands(t.Context(), retentionParams(now))
	if err != nil {
		t.Fatal(err)
	}
	if res.Commands != 3 {
		t.Errorf("deleted %d commands, want 3", res.Commands)
	}
	for name, want := range map[string]struct {
		r      retentionRecord
		exists bool
	}{
		"sync before":     {syncBefore, true},
		"sync after":      {syncAfter, false},
		"process before":  {procBefore, true},
		"process after":   {procAfter, false},
		"finished recent": {finishedRecent, true},
		"finished old":    {finishedOld, false},
	} {
		if got := want.r.exists(t); got != want.exists {
			t.Errorf("%s: exists = %v, want %v", name, got, want.exists)
		}
	}
}

// TestRetentionNeverDeletesAnOpenRecord: an open record stays however old its
// row is, and its output with it.
func TestRetentionNeverDeletesAnOpenRecord(t *testing.T) {
	s := outputOpen(t)
	own := owner(t, s)
	sandbox := commandSandboxFor(t, s, own)
	now := time.Now()
	old := ptr(400 * 24 * time.Hour)

	var open []retentionRecord
	for _, mode := range []db.CommandMode{db.CommandModeSync, db.CommandModeProcess, db.CommandModeDetached} {
		for _, status := range []db.CommandStatus{db.CommandStarting, db.CommandRunning} {
			r := retentionAdd(t, s, own, sandbox, mode, status, now, nil, old)
			genExec(t, s, `UPDATE command_records SET created_at = $2 WHERE id = $1`, r.id, now.Add(-*old))
			retentionSegments(t, r, 1, false)
			open = append(open, r)
		}
	}
	res, err := s.DeleteExpiredCommands(t.Context(), retentionParams(now))
	if err != nil || res.Commands != 0 || res.Segments != 0 {
		t.Fatalf("sweep = %+v, %v, want nothing", res, err)
	}
	for _, r := range open {
		if !r.exists(t) || outputRows(t, s, r.id) != 1 {
			t.Errorf("open record %s lost its row or segments", r.id)
		}
	}
}

// TestRetentionOtherAccount: the sweep is install-wide and each record keeps to
// its own rule: an expired record of another account goes, a recent one of
// either account stays with its segments.
func TestRetentionOtherAccount(t *testing.T) {
	s := outputOpen(t)
	ownA, ownB := owner(t, s), owner(t, s)
	sandboxA, sandboxB := commandSandboxFor(t, s, ownA), commandSandboxFor(t, s, ownB)
	now := time.Now()
	oldA := retentionAdd(t, s, ownA, sandboxA, db.CommandModeSync, db.CommandExited, now, ptr(retentionCommandAge+time.Hour), nil)
	newA := retentionAdd(t, s, ownA, sandboxA, db.CommandModeSync, db.CommandExited, now, ptr(time.Hour), nil)
	oldB := retentionAdd(t, s, ownB, sandboxB, db.CommandModeSync, db.CommandExited, now, ptr(retentionCommandAge+time.Hour), nil)
	newB := retentionAdd(t, s, ownB, sandboxB, db.CommandModeSync, db.CommandExited, now, ptr(time.Hour), nil)
	for _, r := range []retentionRecord{oldA, newA, oldB, newB} {
		retentionSegments(t, r, 2, false)
	}
	if _, err := s.DeleteExpiredCommands(t.Context(), retentionParams(now)); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]struct {
		r      retentionRecord
		exists bool
	}{"old A": {oldA, false}, "new A": {newA, true}, "old B": {oldB, false}, "new B": {newB, true}} {
		wantSegments := int64(0)
		if want.exists {
			wantSegments = 2
		}
		if want.r.exists(t) != want.exists || outputRows(t, s, want.r.id) != wantSegments {
			t.Errorf("%s: exists %v, %d segments, want exists %v and %d segments",
				name, want.r.exists(t), outputRows(t, s, want.r.id), want.exists, wantSegments)
		}
	}
}

// TestRetentionReleasesSpooledBytes: deleting a record with spooled segments
// gives their bytes back to the account's spool counter (the trigger), and the
// counter still equals the spooled segments that are left.
func TestRetentionReleasesSpooledBytes(t *testing.T) {
	s := outputOpen(t)
	own := owner(t, s)
	sandbox := commandSandboxFor(t, s, own)
	now := time.Now()
	gone := retentionAdd(t, s, own, sandbox, db.CommandModeSync, db.CommandExited, now, ptr(retentionCommandAge+time.Hour), nil)
	kept := retentionAdd(t, s, own, sandbox, db.CommandModeSync, db.CommandExited, now, ptr(time.Hour), nil)
	retentionSegments(t, gone, 4, true)
	retentionSegments(t, kept, 3, true)
	if got := outputSpoolCheck(t, s); got != 7 {
		t.Fatalf("spool before = %d, want 7", got)
	}
	if _, err := s.DeleteExpiredCommands(t.Context(), retentionParams(now)); err != nil {
		t.Fatal(err)
	}
	if got := outputSpoolCheck(t, s); got != 3 {
		t.Fatalf("spool after = %d, want 3 (the kept record's bytes)", got)
	}
}

// TestRetentionBatches: more expired records than one batch are all deleted,
// with a batch of 2 and with the default.
func TestRetentionBatches(t *testing.T) {
	s := outputOpen(t)
	own := owner(t, s)
	sandbox := commandSandboxFor(t, s, own)
	now := time.Now()
	for range 7 {
		r := retentionAdd(t, s, own, sandbox, db.CommandModeSync, db.CommandExited, now, ptr(retentionCommandAge+time.Hour), nil)
		retentionSegments(t, r, 1, false)
	}
	for range 3 {
		retentionAdd(t, s, own, sandbox, db.CommandModeProcess, db.CommandLost, now, nil, ptr(retentionProcessAge+time.Hour))
	}
	p := retentionParams(now)
	p.Batch = 2
	res, err := s.DeleteExpiredCommands(t.Context(), p)
	if err != nil || res.Commands != 10 || res.Segments != 7 {
		t.Fatalf("sweep = %+v, %v, want 10 commands and 7 segments", res, err)
	}
	if got := count(t, s, `SELECT count(*) FROM command_records WHERE sandbox_id = $1`, sandbox); got != 0 {
		t.Fatalf("%d records left", got)
	}
}

// TestRetentionRefusesNoLimit: a zero or negative age is an error, never "keep
// for ever" or "delete everything".
func TestRetentionRefusesNoLimit(t *testing.T) {
	s := outputOpen(t)
	for _, p := range []db.RetentionParams{
		{CommandAge: 0, ProcessAge: time.Hour},
		{CommandAge: time.Hour, ProcessAge: 0},
		{CommandAge: -time.Hour, ProcessAge: time.Hour},
	} {
		if _, err := s.DeleteExpiredCommands(t.Context(), p); err == nil {
			t.Errorf("DeleteExpiredCommands(%+v) succeeded", p)
		}
	}
}

// TestRetentionSkipsALockedCommand: a command whose row another transaction
// holds is left alone, without waiting for it, and goes with the next sweep.
func TestRetentionSkipsALockedCommand(t *testing.T) {
	s := outputOpen(t)
	own := owner(t, s)
	sandbox := commandSandboxFor(t, s, own)
	now := time.Now()
	locked := retentionAdd(t, s, own, sandbox, db.CommandModeSync, db.CommandExited, now, ptr(retentionCommandAge+time.Hour), nil)
	free := retentionAdd(t, s, own, sandbox, db.CommandModeSync, db.CommandExited, now, ptr(retentionCommandAge+time.Hour), nil)

	tx, err := s.Pool().Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(t.Context()) //nolint:errcheck // already ended on the success path
	if _, err := tx.Exec(t.Context(), `SELECT 1 FROM command_records WHERE id = $1 FOR UPDATE`, locked.id); err != nil {
		t.Fatal(err)
	}

	// The bound makes a sweep that waited for the lock fail instead of hang.
	res, err := s.DeleteExpiredCommands(outputBound(t, 5*time.Second), retentionParams(now))
	if err != nil || res.Commands != 1 {
		t.Fatalf("sweep with a locked row = %+v, %v, want 1 command", res, err)
	}
	if !locked.exists(t) || free.exists(t) {
		t.Fatalf("locked exists = %v, free exists = %v, want true, false", locked.exists(t), free.exists(t))
	}
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	if res, err := s.DeleteExpiredCommands(t.Context(), retentionParams(now)); err != nil || res.Commands != 1 || locked.exists(t) {
		t.Fatalf("sweep after the lock ended = %+v, %v", res, err)
	}
}

// TestRetentionTwoSweepsAtOnce: two sweeps over the same rows delete each
// record once between them and end cleanly.
func TestRetentionTwoSweepsAtOnce(t *testing.T) {
	s := outputOpen(t)
	own := owner(t, s)
	sandbox := commandSandboxFor(t, s, own)
	now := time.Now()
	const total = 450
	genExec(t, s, `
		INSERT INTO command_records (id, owner_id, sandbox_id, mode, command, status, finished_at)
		SELECT 'cmd_' || translate(to_char(g, 'FM000000000000'), '01', 'ab'),
		       $1, $2, 'sync', 'echo bulk', 'exited', $3
		FROM generate_series(1, $4) AS g`, own, sandbox, now.Add(-retentionCommandAge-time.Hour), total)

	var (
		wg       sync.WaitGroup
		results  [2]db.RetentionResult
		failures [2]error
	)
	for i := range results {
		wg.Go(func() {
			p := retentionParams(now)
			p.Batch = 50
			results[i], failures[i] = s.DeleteExpiredCommands(outputBound(t, time.Minute), p)
		})
	}
	wg.Wait()
	for i, err := range failures {
		if err != nil {
			t.Fatalf("sweep %d: %v", i, err)
		}
	}
	if got := results[0].Commands + results[1].Commands; got != total {
		t.Fatalf("the sweeps deleted %d + %d records, want %d together", results[0].Commands, results[1].Commands, total)
	}
	if left := count(t, s, `SELECT count(*) FROM command_records WHERE sandbox_id = $1`, sandbox); left != 0 {
		t.Fatalf("%d records left", left)
	}
}

// TestRetentionJobLockIsExclusive: the retention job lock is held by one at a
// time and is free again once released.
func TestRetentionJobLockIsExclusive(t *testing.T) {
	s := outputOpen(t)
	release, locked, err := s.TryLockOutputJob(t.Context(), db.OutputRetention)
	if err != nil || !locked {
		t.Fatalf("first lock = %v, %v", locked, err)
	}
	if _, second, err := s.TryLockOutputJob(t.Context(), db.OutputRetention); err != nil || second {
		t.Fatalf("second lock = %v, %v, want not locked", second, err)
	}
	// The other jobs are not blocked by it.
	if rel, ok, err := s.TryLockOutputJob(t.Context(), db.OutputMover); err != nil || !ok {
		t.Fatalf("mover lock while retention is held = %v, %v", ok, err)
	} else {
		rel()
	}
	release()
	rel, again, err := s.TryLockOutputJob(t.Context(), db.OutputRetention)
	if err != nil || !again {
		t.Fatalf("lock after release = %v, %v", again, err)
	}
	rel()
}

// TestRetentionPrunesOldUsage: PruneOutputUsage, as the role calls it, removes
// the usage rows older than 48 hours and keeps the others.
func TestRetentionPrunesOldUsage(t *testing.T) {
	s := outputOpen(t)
	own := owner(t, s)
	now := time.Now().Truncate(time.Hour)
	for _, ago := range []time.Duration{time.Hour, 47 * time.Hour, 49 * time.Hour, 200 * time.Hour} {
		genExec(t, s, `INSERT INTO output_usage (owner_id, hour, encoded_bytes) VALUES ($1, $2, 10)`, own, now.Add(-ago))
	}
	n, err := s.PruneOutputUsage(t.Context(), now.Add(-db.OutputUsageKeep))
	if err != nil || n != 2 {
		t.Fatalf("PruneOutputUsage = %d, %v, want 2", n, err)
	}
	if left := count(t, s, `SELECT count(*) FROM output_usage WHERE owner_id = $1`, own); left != 2 {
		t.Fatalf("%d usage rows left, want 2", left)
	}
}

// TestRetentionQueriesUseTheirIndexes fills the tables like an install, with
// 300 sandboxes of 6 accounts and 40 command records each (about 1 percent of
// them open, 4 percent lost without a finish time), analyzes both tables and
// checks, with sequential scans switched off inside the transaction so that no
// cost of this machine matters, that each query names its index: the
// retention sweep by finish time and for lost records without one, and the
// sweep of open records (the partial index, not the primary key). It uses its
// own database only.
func TestRetentionQueriesUseTheirIndexes(t *testing.T) {
	s := outputOpen(t)
	// Room for 300 sandboxes on the one node.
	node(t, s, "node-a", db.Resources{VCPUs: 1000, MemoryMiB: 1 << 20, DiskGiB: 100000})
	for range 6 {
		own := owner(t, s)
		for range 50 {
			commandSandboxFor(t, s, own)
		}
	}
	now := time.Now()
	genExec(t, s, `
		INSERT INTO command_records (id, owner_id, sandbox_id, mode, process_id, command, status, finished_at, updated_at)
		SELECT 'cmd_' || translate(to_char(t.n, 'FM000000000000'), '01', 'ab'),
		       t.owner_id, t.sandbox_id,
		       (ARRAY['sync', 'stream', 'detached', 'process'])[1 + t.n % 4],
		       CASE WHEN t.n % 4 = 2 THEN t.n END,
		       'echo plan',
		       CASE WHEN t.n % 100 = 0 THEN 'running' WHEN t.n % 25 = 7 THEN 'lost' ELSE 'exited' END,
		       CASE WHEN t.n % 100 = 0 OR t.n % 25 = 7 THEN NULL ELSE $1::timestamptz - t.n * interval '1 minute' END,
		       $1::timestamptz - t.n * interval '1 minute'
		FROM (SELECT s.owner_id, s.id AS sandbox_id, row_number() OVER () AS n
		      FROM sandboxes s CROSS JOIN generate_series(1, 40)) AS t`, now)
	genExec(t, s, `ANALYZE command_records, sandboxes`)
	if got := count(t, s, `SELECT count(*) FROM command_records`); got != 12000 {
		t.Fatalf("fixture has %d command records, want 12000", got)
	}

	process, others := now.Add(-retentionProcessAge), now.Add(-retentionCommandAge)
	later := process
	if others.After(later) {
		later = others
	}
	queries := []struct {
		name  string
		sql   string
		args  []any
		index string
		not   string
	}{
		{"by finish time", db.ExpiredFinishedSQLForTest, []any{process, others, 200}, "command_records_retention_idx", ""},
		{"lost without a finish time", db.ExpiredLostSQLForTest, []any{process, others, later, 200}, "command_records_lost_idx", ""},
		{"open rows", db.OpenCommandsSQLForTest, []any{now, "", 500}, "command_records_open_idx", "command_records_pkey"},
	}
	for _, q := range queries {
		t.Run(q.name, func(t *testing.T) {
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
			if !strings.Contains(plan.String(), q.index) {
				t.Errorf("the plan does not use %s:\n%s", q.index, plan.String())
			}
			if q.not != "" && strings.Contains(plan.String(), q.not) {
				t.Errorf("the plan walks %s instead of the partial index:\n%s", q.not, plan.String())
			}
		})
	}
}
