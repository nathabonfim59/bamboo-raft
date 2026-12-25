package db_test

// Zero data retention, snapshots-off and monitoring-off of an account
// (migration 00034, account_retention*.go). They need BBRAFT_TEST_DATABASE_URL
// and skip without it. After a Down, refused or not, only plain SQL runs until
// the next Up.

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// zdrVersion is the version of the retention migration.
func zdrVersion(t *testing.T) int64 {
	t.Helper()
	return hydrMigrationVersion(t, "_phase4_retention.sql")
}

// zdrNode registers a node with room for many sandboxes and returns its id.
func zdrNode(t *testing.T, s *db.Store) string {
	t.Helper()
	node(t, s, "node-a", db.Resources{VCPUs: 64, MemoryMiB: 65536, DiskGiB: 4000})
	return "node-a"
}

// zdrSet turns one setting of own on or off, failing the test on an error.
func zdrSet(t *testing.T, s *db.Store, own uuid.UUID, setting db.RetentionSetting, on bool) db.AccountRetention {
	t.Helper()
	r, err := s.SetRetention(t.Context(), own, setting, on)
	if err != nil {
		t.Fatalf("set %s %v: %v", setting, on, err)
	}
	return r
}

// zdrDeleted fails unless the archived sandbox id was deleted by zero data
// retention: marked deleted, one zdr operation, gone from reads, with the
// steps of a deletion queued. It returns the operation id.
func zdrDeleted(t *testing.T, s *db.Store, own uuid.UUID, id string) string {
	t.Helper()
	return zdrDeletedIn(t, s, own, id, db.StateArchived)
}

// zdrDeletedIn is zdrDeleted for a sandbox that ended in state.
func zdrDeletedIn(t *testing.T, s *db.Store, own uuid.UUID, id string, state db.SandboxState) string {
	t.Helper()
	if _, err := s.Sandbox(t.Context(), own, id); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("a deleted sandbox reads: %v", err)
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE id = $1 AND state = $2 AND deleted_at IS NOT NULL`, id, string(state)); n != 1 {
		t.Fatalf("sandbox %s is not %s and deleted in the commit that ended its stop", id, state)
	}
	var op string
	if err := s.Pool().QueryRow(t.Context(),
		`SELECT id FROM deletion_operations WHERE target_id = $1 AND reason = 'zdr' AND kind = 'sandbox'`, id).Scan(&op); err != nil {
		t.Fatalf("no zdr deletion operation for %s: %v", id, err)
	}
	if n := count(t, s, `SELECT count(*) FROM deletion_steps WHERE operation_id = $1`, op); n == 0 {
		t.Fatalf("operation %s has no steps", op)
	}
	return op
}

// zdrKept fails if the sandbox was deleted.
func zdrKept(t *testing.T, s *db.Store, own uuid.UUID, id string, state db.SandboxState) {
	t.Helper()
	got, err := s.Sandbox(t.Context(), own, id)
	if err != nil || got.State != state {
		t.Fatalf("sandbox %s: %v, %v, want live %s", id, got.State, err, state)
	}
	if n := count(t, s, `SELECT count(*) FROM deletion_operations WHERE target_id = $1`, id); n != 0 {
		t.Fatalf("sandbox %s has %d deletion operations", id, n)
	}
}

// TestRetentionRowForEveryAccount: an account has its policy row from the start
// (the trigger), with nothing on, and reads and locks need no insert.
func TestRetentionRowForEveryAccount(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	r, err := s.AccountRetention(t.Context(), own)
	if err != nil || r.ZDR() || r.SnapshotsOff() || r.MonitoringOff() {
		t.Fatalf("new account: %+v %v", r, err)
	}
	if _, err := s.AccountRetention(t.Context(), uuid.NewV7()); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("unknown account: %v", err)
	}
	if _, err := s.AccountRetention(t.Context(), uuid.Nil()); !errors.Is(err, db.ErrNoOwner) {
		t.Fatalf("no owner: %v", err)
	}
	a := zdrSet(t, s, own, db.RetentionZDR, true)
	b := zdrSet(t, s, own, db.RetentionZDR, true)
	if a.ZDREnabledAt == nil || !a.ZDREnabledAt.Equal(*b.ZDREnabledAt) {
		t.Fatalf("enabling twice moved enabledAt: %v then %v", a.ZDREnabledAt, b.ZDREnabledAt)
	}
	if c := zdrSet(t, s, own, db.RetentionZDR, false); c.ZDR() || c.ZDREnabledAt != nil {
		t.Fatalf("disabled: %+v", c)
	}
}

// TestRetentionMigrationUpDownUp: the Down refuses while any of the three
// settings is on and leaves the schema, and is clean (and reversible) when none.
func TestRetentionMigrationUpDownUp(t *testing.T) {
	objects := `
		SELECT (SELECT count(*) FROM information_schema.tables WHERE table_schema = current_schema()
		          AND table_name = 'account_retention')
		     + (SELECT count(*) FROM pg_indexes WHERE schemaname = current_schema()
		          AND indexname IN ('deletion_operations_zdr_idx', 'sandboxes_archived_owner_idx'))
		     + (SELECT count(*) FROM pg_trigger WHERE tgname = 'accounts_retention_row' AND NOT tgisinternal)
		     + (SELECT count(*) FROM pg_proc WHERE pronamespace = current_schema()::regnamespace
		          AND proname = 'bbraft_account_retention_row')`
	for _, tc := range []struct {
		name    string
		setting db.RetentionSetting
	}{
		{"zero data retention", db.RetentionZDR},
		{"snapshots off", db.RetentionSnapshotsOff},
		{"monitoring off", db.RetentionMonitoringOff},
	} {
		t.Run("refuses "+tc.name, func(t *testing.T) {
			s := dbtestOpen(t)
			own := owner(t, s)
			zdrSet(t, s, own, tc.setting, true)
			_, err := phase1Provider(t, s).DownTo(t.Context(), zdrVersion(t)-1)
			if err == nil || !strings.Contains(err.Error(), "cannot roll back data retention") {
				t.Fatalf("down: %v, want the refusal", err)
			}
			if version := phase1SchemaVersion(t, s); version != zdrVersion(t) {
				t.Fatalf("schema version after a refused down: %d", version)
			}
			if n := count(t, s, objects); n != 5 {
				t.Fatalf("%d schema objects after a refused down, want 5", n)
			}
			if n := count(t, s, `SELECT count(*) FROM account_retention WHERE owner_id = $1 AND
				(zdr_enabled_at IS NOT NULL OR snapshots_off_at IS NOT NULL OR monitoring_off_at IS NOT NULL)`, own); n != 1 {
				t.Fatal("the refused down changed the setting")
			}
			if err := s.Migrate(t.Context()); err != nil {
				t.Fatalf("up after a refused down: %v", err)
			}
		})
	}
	t.Run("clean down and up", func(t *testing.T) {
		s := dbtestOpen(t)
		before := owner(t, s)
		if n := count(t, s, objects); n != 5 {
			t.Fatalf("%d schema objects, want 5", n)
		}
		zdrSet(t, s, before, db.RetentionZDR, true)
		zdrSet(t, s, before, db.RetentionZDR, false)
		if _, err := phase1Provider(t, s).DownTo(t.Context(), zdrVersion(t)-1); err != nil {
			t.Fatalf("down: %v", err)
		}
		if n := count(t, s, objects); n != 0 {
			t.Fatalf("%d schema objects survived the down", n)
		}
		// An account made while the migration is down.
		later := uuid.NewV7()
		if _, err := s.Pool().Exec(t.Context(), `INSERT INTO accounts (id, name) VALUES ($1, $2)`, later, "later-"+later.String()); err != nil {
			t.Fatalf("account while down: %v", err)
		}
		if err := s.Migrate(t.Context()); err != nil {
			t.Fatalf("up again: %v", err)
		}
		// Backfilled for both, off for both; and the trigger is back.
		for _, id := range []uuid.UUID{before, later} {
			if r, err := s.AccountRetention(t.Context(), id); err != nil || r.ZDR() {
				t.Fatalf("after up, account %s: %+v %v", id, r, err)
			}
		}
		fresh := owner(t, s)
		if _, err := s.AccountRetention(t.Context(), fresh); err != nil {
			t.Fatalf("an account made after the up has no row: %v", err)
		}
	})
}

// TestZDRStopDeletesInTheFinalizeTransaction: a stop that finalizes under zero
// data retention leaves the sandbox deleted at the commit, whoever asked for it,
// with a zdr operation and the steps of a deletion. With it off nothing changes.
func TestZDRStopDeletesInTheFinalizeTransaction(t *testing.T) {
	for _, tc := range []struct {
		name   string
		reason string
	}{
		{"user stop", ""},
		{"internal stop of a failed vm", "vm_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, own := genStore(t)
			sbx := genSandbox(t, s, own, db.StateReady)
			zdrSet(t, s, own, db.RetentionZDR, true)
			out := kdStop(t, s, own, sbx, tc.reason, false, db.FinalizeStopParams{NoFinalGeneration: true})
			if out.DeletedAt == nil {
				t.Fatalf("the returned sandbox is not deleted: %+v", out)
			}
			zdrDeleted(t, s, own, sbx.ID)
			if n := count(t, s, `SELECT count(*) FROM snapshots WHERE sandbox_id = $1`, sbx.ID); n != 0 {
				t.Fatalf("%d generations were cut under zero data retention", n)
			}
		})
	}
	t.Run("off keeps it", func(t *testing.T) {
		s, own := genStore(t)
		sbx := genSandbox(t, s, own, db.StateReady)
		out := kdStop(t, s, own, sbx, "", false, db.FinalizeStopParams{})
		if out.DeletedAt != nil {
			t.Fatalf("deleted with zero data retention off: %+v", out)
		}
		zdrKept(t, s, own, sbx.ID, db.StateArchived)
	})
	t.Run("another account is not touched", func(t *testing.T) {
		s, own := genStore(t)
		other := owner(t, s)
		zdrSet(t, s, other, db.RetentionZDR, true)
		sbx := genSandbox(t, s, own, db.StateReady)
		kdStop(t, s, own, sbx, "", false, db.FinalizeStopParams{})
		zdrKept(t, s, own, sbx.ID, db.StateArchived)
	})
}

// TestZDRRetentionChangedWhileStopping: a stop that skipped its final generation
// because zero data retention was on is refused when it was turned off before the
// finalization, and the sandbox stays archiving for the stop to run again.
func TestZDRRetentionChangedWhileStopping(t *testing.T) {
	s, own := genStore(t)
	sbx := genSandbox(t, s, own, db.StateReady)
	zdrSet(t, s, own, db.RetentionZDR, true)
	op, archiving, _, _, err := s.AcceptSandboxStop(t.Context(), own, sbx.ID, false)
	if err != nil {
		t.Fatal(err)
	}
	job := phase1ClaimKind(t, s, "zdr-worker", db.JobStop)
	zdrSet(t, s, own, db.RetentionZDR, false)
	p := db.FinalizeStopParams{
		Owner: own, SandboxID: sbx.ID, StopID: op.ID, ExpectedVersion: archiving.Version, NoFinalGeneration: true,
	}
	if _, _, err := s.FinalizeSandboxStop(t.Context(), job.ID, "zdr-worker", job.LeaseToken, p); !errors.Is(err, db.ErrRetentionChanged) {
		t.Fatalf("finalize = %v, want ErrRetentionChanged", err)
	}
	zdrKept(t, s, own, sbx.ID, db.StateArchiving)

	// The other way round: the worker cut a generation while it was off, and
	// it was turned on before the finalization: the sandbox is deleted anyway.
	p.NoFinalGeneration = false
	zdrSet(t, s, own, db.RetentionZDR, true)
	out, _, err := s.FinalizeSandboxStop(t.Context(), job.ID, "zdr-worker", job.LeaseToken, p)
	if err != nil || out.DeletedAt == nil {
		t.Fatalf("finalize after enabling: %v %+v", err, out.DeletedAt)
	}
	zdrDeleted(t, s, own, sbx.ID)
}

// TestZDRNodeLossPaths: the three paths of a lost node that archive a sandbox
// end in its deletion under zero data retention.
func TestZDRNodeLossPaths(t *testing.T) {
	t.Run("FailLostSandbox", func(t *testing.T) {
		f := nlSetup(t)
		zdrSet(t, f.s, f.own, db.RetentionZDR, true)
		got, err := f.s.FailLostSandbox(t.Context(), f.params(t))
		if err != nil || got.DeletedAt == nil {
			t.Fatalf("fail lost: %v %+v", err, got.DeletedAt)
		}
		zdrDeleted(t, f.s, f.own, f.sbx.ID)
	})
	t.Run("FinishLostStop", func(t *testing.T) {
		f := nlSetup(t)
		f.nlGeneration(t, 10)
		if _, _, _, _, err := f.s.AcceptSandboxStop(t.Context(), f.own, f.sbx.ID, false); err != nil {
			t.Fatal(err)
		}
		zdrSet(t, f.s, f.own, db.RetentionZDR, true)
		got, _, err := f.s.FinishLostStop(t.Context(), f.params(t))
		if err != nil || got.DeletedAt == nil {
			t.Fatalf("finish lost stop: %v %+v", err, got.DeletedAt)
		}
		zdrDeleted(t, f.s, f.own, f.sbx.ID)
	})
	t.Run("EvictLostDisk", func(t *testing.T) {
		f := nlSetup(t)
		f.nlGeneration(t, 10)
		phase1Stopped(t, f.s, f.own, f.sbx)
		// Archived before the setting came on, and not yet swept.
		zdrSet(t, f.s, f.own, db.RetentionZDR, true)
		got, err := f.s.EvictLostDisk(t.Context(), f.params(t))
		if err != nil || got.DeletedAt == nil {
			t.Fatalf("evict lost disk: %v %+v", err, got.DeletedAt)
		}
		zdrDeleted(t, f.s, f.own, f.sbx.ID)
	})
	t.Run("off keeps them", func(t *testing.T) {
		f := nlSetup(t)
		got, err := f.s.FailLostSandbox(t.Context(), f.params(t))
		if err != nil || got.DeletedAt != nil {
			t.Fatalf("fail lost with it off: %v %+v", err, got.DeletedAt)
		}
		zdrKept(t, f.s, f.own, f.sbx.ID, db.StateArchived)
	})
}

// TestZDRResumeFailurePaths: a resume that fails back to archived deletes the
// sandbox under zero data retention, on the same node and on another.
func TestZDRResumeFailurePaths(t *testing.T) {
	t.Run("same node", func(t *testing.T) {
		s := dbtestOpen(t)
		own := owner(t, s)
		node(t, s, "node-a", db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100})
		sbx := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
		resumed, job := phase1AcceptedResume(t, s, own, sbx, "zdr-worker", db.ResumeParams{Owner: own, SandboxID: sbx.ID})
		zdrSet(t, s, own, db.RetentionZDR, true)
		out, err := s.FinalizeSandboxResumeFailure(t.Context(), job.ID, "zdr-worker", job.LeaseToken,
			db.FinalizeResumeFailureParams{Owner: own, SandboxID: sbx.ID, Generation: resumed.LifecycleGeneration, Version: resumed.Version},
			"boot_failed")
		if err != nil || out.DeletedAt == nil {
			t.Fatalf("finalize: %v %+v", err, out.DeletedAt)
		}
		zdrDeleted(t, s, own, sbx.ID)
	})
	t.Run("elsewhere", func(t *testing.T) {
		r, admitted, job := rsmAdmitted(t)
		zdrSet(t, r.s, r.own, db.RetentionZDR, true)
		out, err := r.s.FinalizeSandboxResumeElsewhereFailure(t.Context(), job.ID, "rsm-worker", job.LeaseToken,
			db.FinalizeResumeFailureParams{Owner: r.own, SandboxID: admitted.ID, Generation: admitted.LifecycleGeneration, Version: admitted.Version},
			"snapshot_not_found")
		if err != nil || out.DeletedAt == nil {
			t.Fatalf("finalize: %v %+v", err, out.DeletedAt)
		}
		zdrDeleted(t, r.s, r.own, admitted.ID)
	})
}

// TestZDRTransitionToArchived: the generic transitions that end archived are
// guarded too.
func TestZDRTransitionToArchived(t *testing.T) {
	s, own := genStore(t)
	sbx := genSandbox(t, s, own, db.StateArchiving)
	zdrSet(t, s, own, db.RetentionZDR, true)
	out, err := s.TransitionSandbox(t.Context(), db.TransitionParams{
		SandboxID: sbx.ID, Owner: own, FromStates: []db.SandboxState{db.StateArchiving},
		ExpectedVersion: sbx.Version, To: db.StateArchived,
	})
	if err != nil || out.DeletedAt == nil {
		t.Fatalf("transition: %v %+v", err, out.DeletedAt)
	}
	zdrDeleted(t, s, own, sbx.ID)
}

// TestZDREnableQueuesArchivedAndSaved: QueueZDR accepts the deletion of every
// archived sandbox (including one whose data expired) and of every saved
// snapshot name of the account, once, and leaves the other account's alone.
func TestZDREnableQueuesArchivedAndSaved(t *testing.T) {
	s := dbtestOpen(t)
	nodeID := zdrNode(t, s)
	own, other := owner(t, s), owner(t, s)

	var archived []string
	for range 3 {
		sbx := snapshotReadySource(t, s, own, nodeID)
		phase1Stopped(t, s, own, sbx)
		archived = append(archived, sbx.ID)
	}
	expired := snapshotReadySource(t, s, own, nodeID)
	phase1Stopped(t, s, own, expired)
	genExec(t, s, `UPDATE sandboxes SET data_expired_at = now() WHERE id = $1`, expired.ID)
	archived = append(archived, expired.ID)
	running := snapshotReadySource(t, s, own, nodeID)
	foreign := snapshotReadySource(t, s, other, nodeID)
	phase1Stopped(t, s, other, foreign)
	snapshotCompleteSave(t, s, snapshotAcceptSave(t, s, own, running.ID, "base"), 4096)

	impact, err := s.RetentionImpact(t.Context(), own)
	if err != nil || impact.ArchivedSandboxes != 4 || impact.SavedSnapshots != 1 {
		t.Fatalf("impact: %+v %v", impact, err)
	}
	// Nothing happens before the setting is on.
	if res, err := s.QueueZDR(t.Context(), own, 100); err != nil || res.Sandboxes != 0 || res.Snapshots != 0 {
		t.Fatalf("queue with it off: %+v %v", res, err)
	}
	zdrSet(t, s, own, db.RetentionZDR, true)
	res, err := s.QueueZDR(t.Context(), own, 100)
	if err != nil || res.Sandboxes != 4 || res.Snapshots != 1 || res.More || res.Busy != 0 {
		t.Fatalf("queue: %+v %v", res, err)
	}
	for _, id := range archived {
		zdrDeleted(t, s, own, id)
	}
	zdrKept(t, s, own, running.ID, db.StateReady)
	zdrKept(t, s, other, foreign.ID, db.StateArchived)
	if _, err := s.SavedSnapshotByName(t.Context(), own, "base"); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("the saved snapshot survived: %v", err)
	}
	if res, err := s.QueueZDR(t.Context(), own, 100); err != nil || res.Sandboxes != 0 || res.Snapshots != 0 {
		t.Fatalf("a second pass: %+v %v", res, err)
	}
	// The listing shows the four sandbox deletions (a saved snapshot's delete
	// is not an operation).
	ops, next, err := s.ZDROperations(t.Context(), own, db.SandboxScope{}, nil, 3)
	if err != nil || len(ops) != 3 || next == nil {
		t.Fatalf("operations page 1: %d %v %v", len(ops), next, err)
	}
	rest, next2, err := s.ZDROperations(t.Context(), own, db.SandboxScope{}, next, 3)
	if err != nil || len(rest) != 1 || next2 != nil {
		t.Fatalf("operations page 2: %d %v %v", len(rest), next2, err)
	}
	if got, _, err := s.ZDROperations(t.Context(), other, db.SandboxScope{}, nil, 10); err != nil || len(got) != 0 {
		t.Fatalf("another account's operations: %d %v", len(got), err)
	}
	// A key limited to one sandbox lists that sandbox's deletion only.
	limited, _, err := s.ZDROperations(t.Context(), own, db.SandboxScope{SandboxIDs: archived[:1]}, nil, 10)
	if err != nil || len(limited) != 1 || limited[0].TargetID != archived[0] {
		t.Fatalf("operations of a limited key: %+v %v", limited, err)
	}
}

// TestZDRQueueBudget: a pass stops at its budget, says there is more, and the
// next pass finishes.
func TestZDRQueueBudget(t *testing.T) {
	s := dbtestOpen(t)
	nodeID := zdrNode(t, s)
	own := owner(t, s)
	for range 5 {
		phase1Stopped(t, s, own, snapshotReadySource(t, s, own, nodeID))
	}
	zdrSet(t, s, own, db.RetentionZDR, true)
	first, err := s.QueueZDR(t.Context(), own, 2)
	if err != nil || first.Sandboxes != 2 || !first.More {
		t.Fatalf("first pass: %+v %v", first, err)
	}
	rest, err := s.QueueZDR(t.Context(), uuid.Nil(), 100)
	if err != nil || rest.Sandboxes != 3 || rest.More {
		t.Fatalf("sweep: %+v %v", rest, err)
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE state = 'archived' AND deleted_at IS NULL`); n != 0 {
		t.Fatalf("%d archived sandboxes left", n)
	}
}

// TestZDRSweepFindsAMissedArchive: an archived sandbox of an account with it on
// (here made by plain SQL, as a path that forgot the check would) is deleted by
// the sweep, and one of an account with it off is not.
func TestZDRSweepFindsAMissedArchive(t *testing.T) {
	s := dbtestOpen(t)
	nodeID := zdrNode(t, s)
	on, off := owner(t, s), owner(t, s)
	missed := snapshotReadySource(t, s, on, nodeID)
	phase1Stopped(t, s, on, missed)
	kept := snapshotReadySource(t, s, off, nodeID)
	phase1Stopped(t, s, off, kept)
	zdrSet(t, s, on, db.RetentionZDR, true)
	res, err := s.QueueZDR(t.Context(), uuid.Nil(), 100)
	if err != nil || res.Sandboxes != 1 {
		t.Fatalf("sweep: %+v %v", res, err)
	}
	zdrDeleted(t, s, on, missed.ID)
	zdrKept(t, s, off, kept.ID, db.StateArchived)
}

// TestZDRDisableKeepsAcceptedDeletions: turning it off does not cancel or
// reverse a deletion already accepted, and a sandbox that stops afterwards is kept.
func TestZDRDisableKeepsAcceptedDeletions(t *testing.T) {
	s, own := genStore(t)
	first := genSandbox(t, s, own, db.StateReady)
	zdrSet(t, s, own, db.RetentionZDR, true)
	kdStop(t, s, own, first, "", false, db.FinalizeStopParams{NoFinalGeneration: true})
	op := zdrDeleted(t, s, own, first.ID)

	zdrSet(t, s, own, db.RetentionZDR, false)
	zdrDeleted(t, s, own, first.ID)
	if got, err := s.DeletionOperation(t.Context(), own, op); err != nil || got.Status == "" || got.Reason != db.DeletionZDR {
		t.Fatalf("the accepted operation: %+v %v", got, err)
	}
	finishDeletion(t, s, own, op)

	second := genSandbox(t, s, own, db.StateReady)
	kdStop(t, s, own, second, "", false, db.FinalizeStopParams{})
	zdrKept(t, s, own, second.ID, db.StateArchived)
}

// TestZDRSaveRefused: a save under zero data retention is refused and writes
// nothing; with it off the same save is accepted.
func TestZDRSaveRefused(t *testing.T) {
	s := dbtestOpen(t)
	nodeID := zdrNode(t, s)
	own := owner(t, s)
	source := snapshotReadySource(t, s, own, nodeID)
	zdrSet(t, s, own, db.RetentionZDR, true)
	_, err := s.AcceptSnapshotSave(t.Context(), db.AcceptSnapshotSaveParams{Owner: own, SandboxID: source.ID, Name: "web"})
	if !errors.Is(err, db.ErrZeroDataRetention) {
		t.Fatalf("save = %v, want ErrZeroDataRetention", err)
	}
	if n := count(t, s, `SELECT count(*) FROM saved_snapshots WHERE owner_id = $1`, own); n != 0 {
		t.Fatalf("%d rows written by a refused save", n)
	}
	zdrSet(t, s, own, db.RetentionZDR, false)
	snapshotAcceptSave(t, s, own, source.ID, "web")
}

// TestAccountDefaultsAtCreateAndFork: with snapshots off or monitoring off the
// member left out is false, an explicit true is refused with its own error, an
// explicit false is fine, and existing sandboxes keep what they have.
func TestAccountDefaultsAtCreateAndFork(t *testing.T) {
	s := dbtestOpen(t)
	nodeID := zdrNode(t, s)
	own := owner(t, s)
	before := snapshotReadySource(t, s, own, nodeID)

	zdrSet(t, s, own, db.RetentionSnapshotsOff, true)
	zdrSet(t, s, own, db.RetentionMonitoringOff, true)

	omitted := create(t, s, db.CreateSandboxParams{Owner: own, NodeID: nodeID}).Sandbox
	if omitted.SnapshotsEnabled || omitted.Monitoring {
		t.Fatalf("omitted members: snapshots %v monitoring %v, want both off", omitted.SnapshotsEnabled, omitted.Monitoring)
	}
	explicitOff := create(t, s, db.CreateSandboxParams{Owner: own, NodeID: nodeID, SnapshotsEnabled: new(false), Monitoring: new(false)}).Sandbox
	if explicitOff.SnapshotsEnabled || explicitOff.Monitoring {
		t.Fatalf("explicit false: %+v", explicitOff)
	}
	for _, tc := range []struct {
		name string
		p    db.CreateSandboxParams
		want error
	}{
		{"snapshots true", db.CreateSandboxParams{SnapshotsEnabled: new(true)}, db.ErrSnapshotsOffForAccount},
		{"monitoring true", db.CreateSandboxParams{Monitoring: new(true)}, db.ErrMonitoringOffForAccount},
	} {
		p := tc.p
		p.ID, p.Owner, p.NodeID, p.MachineType = "bx_"+strings.Repeat("2", 8), own, nodeID, "default"
		p.Reserve = db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 10}
		if _, err := s.CreateSandbox(t.Context(), p); !errors.Is(err, tc.want) {
			t.Fatalf("%s: %v, want %v", tc.name, err, tc.want)
		}
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE id = $1`, "bx_"+strings.Repeat("2", 8)); n != 0 {
		t.Fatal("a refused create left a row")
	}
	if got, err := s.Sandbox(t.Context(), own, before.ID); err != nil || !got.SnapshotsEnabled || !got.Monitoring {
		t.Fatalf("an existing sandbox changed: %+v %v", got, err)
	}

	// Another account is not affected, and turning the settings off restores the defaults.
	other := owner(t, s)
	if got := create(t, s, db.CreateSandboxParams{Owner: other, NodeID: nodeID}).Sandbox; !got.SnapshotsEnabled || !got.Monitoring {
		t.Fatalf("another account: %+v", got)
	}
	zdrSet(t, s, own, db.RetentionSnapshotsOff, false)
	zdrSet(t, s, own, db.RetentionMonitoringOff, false)
	if got := create(t, s, db.CreateSandboxParams{Owner: own, NodeID: nodeID}).Sandbox; !got.SnapshotsEnabled || !got.Monitoring {
		t.Fatalf("after turning them off: %+v", got)
	}
}

// TestZDRConcurrentStopsAndToggles: finalizations race enabling and disabling
// of the setting from many goroutines. Nothing deadlocks (a lock timeout is the
// only accepted failure), and when it is on and a pass has run, no sandbox of the
// account is archived and live.
func TestZDRConcurrentStopsAndToggles(t *testing.T) {
	s, own := genStore(t)
	const n = 6
	type stop struct {
		sbx db.Sandbox
		op  db.StopOperation
		ver int64
	}
	var stops []stop
	for range n {
		sbx := genSandbox(t, s, own, db.StateReady)
		op, archiving, _, _, err := s.AcceptSandboxStop(t.Context(), own, sbx.ID, false)
		if err != nil {
			t.Fatal(err)
		}
		stops = append(stops, stop{sbx, op, archiving.Version})
	}
	var jobs []db.Job
	for range n {
		jobs = append(jobs, phase1ClaimKind(t, s, "zdr-race", db.JobStop))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	errs := make(chan error, 2*n+16)
	for i := range n {
		job := jobs[i]
		var st stop
		for _, c := range stops {
			if strings.Contains(string(job.Payload), c.sbx.ID) {
				st = c
			}
		}
		wg.Go(func() {
			_, _, err := s.FinalizeSandboxStop(ctx, job.ID, "zdr-race", job.LeaseToken, db.FinalizeStopParams{
				Owner: own, SandboxID: st.sbx.ID, StopID: st.op.ID, ExpectedVersion: st.ver,
			})
			if err != nil && !db.IsLockTimeout(err) {
				errs <- err
			}
		})
	}
	for i := range 4 {
		wg.Go(func() {
			if _, err := s.SetRetention(ctx, own, db.RetentionZDR, i%2 == 0); err != nil && !db.IsLockTimeout(err) {
				errs <- err
			}
		})
	}
	// Sweeps and enabling passes take the row and then a sandbox: with the
	// finalizers they must not deadlock (40P01 is reported below like any error).
	for range 3 {
		wg.Go(func() {
			if _, err := s.QueueZDR(ctx, own, 50); err != nil && !db.IsLockTimeout(err) {
				errs <- err
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("a racing call failed: %v", err)
	}
	// End with it on and one pass: nothing archived stays live.
	zdrSet(t, s, own, db.RetentionZDR, true)
	if _, err := s.QueueZDR(ctx, own, 100); err != nil {
		t.Fatal(err)
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE owner_id = $1 AND state = 'archived' AND deleted_at IS NULL`, own); n != 0 {
		t.Fatalf("%d sandboxes archived and live under zero data retention", n)
	}
}

// TestZDRErasesWhatItStored: after the steps of a zdr deletion settle, no
// planted name, label, environment value or command text of the sandbox is in
// any text, jsonb or bytea column of the database, and no event or telemetry
// delivery of it is left.
func TestZDRErasesWhatItStored(t *testing.T) {
	s := dbtestOpen(t)
	nodeID := zdrNode(t, s)
	own := owner(t, s)
	const (
		name  = "PLANTED-ZDR-NAME-71c"
		label = "PLANTED-ZDR-LABEL-9f2"
	)
	sbx := create(t, s, db.CreateSandboxParams{
		Owner: own, NodeID: nodeID, Name: name, Labels: map[string]string{"k": label},
		MachineType: "default", Reserve: db.Resources{VCPUs: 2, MemoryMiB: 2048, DiskGiB: 51},
	}).Sandbox
	genExec(t, s, `UPDATE sandboxes SET state = 'ready' WHERE id = $1`, sbx.ID)
	if _, err := s.SetTelemetry(t.Context(), own, "https://otlp.example.com", nil); err != nil {
		t.Fatal(err)
	}
	zdrSet(t, s, own, db.RetentionZDR, true)
	cur, err := s.Sandbox(t.Context(), own, sbx.ID)
	if err != nil {
		t.Fatal(err)
	}
	kdStop(t, s, own, cur, "", false, db.FinalizeStopParams{NoFinalGeneration: true})
	opID := zdrDeleted(t, s, own, sbx.ID)
	op, err := s.DeletionOperation(t.Context(), own, opID)
	if err != nil {
		t.Fatal(err)
	}
	// The output and records steps as the deletion runner runs them.
	delfenceRecords(t, s, own, sbx.ID, op)

	for _, planted := range []string{name, label} {
		rows, err := s.Pool().Query(t.Context(), `
			SELECT c.table_name, c.column_name FROM information_schema.columns c
			JOIN information_schema.tables t USING (table_schema, table_name)
			WHERE c.table_schema = current_schema() AND t.table_type = 'BASE TABLE'
			  AND c.data_type IN ('text', 'character varying', 'jsonb', 'json', 'bytea')`)
		if err != nil {
			t.Fatal(err)
		}
		type col struct{ table, column string }
		var cols []col
		for rows.Next() {
			var c col
			if err := rows.Scan(&c.table, &c.column); err != nil {
				t.Fatal(err)
			}
			cols = append(cols, c)
		}
		rows.Close()
		for _, c := range cols {
			q := `SELECT count(*) FROM "` + c.table + `" WHERE position($1 in "` + c.column + `"::text) > 0`
			if n := count(t, s, q, planted); n != 0 {
				t.Errorf("%q is still in %s.%s (%d rows)", planted, c.table, c.column, n)
			}
		}
	}
	if n := count(t, s, `SELECT count(*) FROM sandbox_events WHERE sandbox_id = $1`, sbx.ID); n != 0 {
		t.Errorf("%d events of the deleted sandbox remain", n)
	}
	if n := count(t, s, `SELECT count(*) FROM telemetry_deliveries WHERE sandbox_id = $1`, sbx.ID); n != 0 {
		t.Errorf("%d telemetry deliveries of the deleted sandbox remain", n)
	}
}

// TestRetentionMigrationUpgradePopulated upgrades a database that holds what a
// server at version 23 holds: every account gets its row with nothing on, the
// other tables keep their rows, and the store reads what was there.
func TestRetentionMigrationUpgradePopulated(t *testing.T) {
	s := dbtestOpen(t)
	fx := populate00023(t, s)
	before := populatedCounts(t, s)
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	after := populatedCounts(t, s)
	for _, table := range populatedTables {
		if before[table] != after[table] {
			t.Errorf("%s: %d rows before, %d after", table, before[table], after[table])
		}
	}
	if accounts, rows := count(t, s, `SELECT count(*) FROM accounts`), count(t, s, `SELECT count(*) FROM account_retention`); accounts == 0 || accounts != rows {
		t.Fatalf("%d accounts, %d retention rows", accounts, rows)
	}
	if n := count(t, s, `SELECT count(*) FROM account_retention WHERE zdr_enabled_at IS NOT NULL
		OR snapshots_off_at IS NOT NULL OR monitoring_off_at IS NOT NULL`); n != 0 {
		t.Fatalf("%d accounts have a setting on after the upgrade", n)
	}
	if r, err := s.AccountRetention(t.Context(), fx.ownerA); err != nil || r.ZDR() {
		t.Fatalf("owner A: %+v %v", r, err)
	}
	fx.verifyThroughStore(t, s)
}

// TestZDRMissingDiskStops: a stop whose VM and disk are gone, and a resume
// whose disk is gone, end in state error; under zero data retention that is a
// deletion too (every stop ends in one), and with it off the sandbox stays.
func TestZDRMissingDiskStops(t *testing.T) {
	t.Run("stop", func(t *testing.T) {
		s := dbtestOpen(t)
		own := owner(t, s)
		node(t, s, "node-a", db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100})
		sbx := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
		archiving, op, job := phase1ArchivingStop(t, s, own, sbx, "zdr-worker")
		zdrSet(t, s, own, db.RetentionZDR, true)
		got, _, applied, err := s.FinalizeSandboxStopMissingDisk(t.Context(), job.ID, "zdr-worker", job.LeaseToken, db.FinalizeStopParams{
			Owner: own, SandboxID: sbx.ID, StopID: op.ID, ExpectedVersion: archiving.Version,
		})
		if err != nil || !applied || got.DeletedAt == nil {
			t.Fatalf("finalize: %v applied=%v deleted=%v", err, applied, got.DeletedAt)
		}
		zdrDeletedIn(t, s, own, sbx.ID, db.StateError)
	})
	t.Run("stop with it off", func(t *testing.T) {
		s := dbtestOpen(t)
		own := owner(t, s)
		node(t, s, "node-a", db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100})
		sbx := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
		archiving, op, job := phase1ArchivingStop(t, s, own, sbx, "zdr-worker")
		got, _, _, err := s.FinalizeSandboxStopMissingDisk(t.Context(), job.ID, "zdr-worker", job.LeaseToken, db.FinalizeStopParams{
			Owner: own, SandboxID: sbx.ID, StopID: op.ID, ExpectedVersion: archiving.Version,
		})
		if err != nil || got.DeletedAt != nil {
			t.Fatalf("finalize: %v deleted=%v", err, got.DeletedAt)
		}
		zdrKept(t, s, own, sbx.ID, db.StateError)
	})
	t.Run("resume", func(t *testing.T) {
		s := dbtestOpen(t)
		own := owner(t, s)
		node(t, s, "node-a", db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100})
		sbx := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
		resumed, job := phase1AcceptedResume(t, s, own, sbx, "zdr-worker", db.ResumeParams{Owner: own, SandboxID: sbx.ID})
		zdrSet(t, s, own, db.RetentionZDR, true)
		got, err := s.FinalizeSandboxResumeMissingDisk(t.Context(), job.ID, "zdr-worker", job.LeaseToken,
			db.FinalizeResumeFailureParams{Owner: own, SandboxID: sbx.ID, Generation: resumed.LifecycleGeneration, Version: resumed.Version})
		if err != nil || got.DeletedAt == nil {
			t.Fatalf("finalize: %v deleted=%v", err, got.DeletedAt)
		}
		zdrDeletedIn(t, s, own, sbx.ID, db.StateError)
	})
}

// TestZDRSavedNamesMatchTheDelete: the saved names that zero data retention
// lists are exactly the ones AcceptSnapshotDelete accepts. A name whose only live
// rows are not current (an older failed save) is refused by the delete, so it is
// not listed, counted or retried: a pass leaves nothing Busy and the next one
// has nothing to do.
func TestZDRSavedNamesMatchTheDelete(t *testing.T) {
	s := dbtestOpen(t)
	nodeID := zdrNode(t, s)
	own := owner(t, s)
	source := snapshotReadySource(t, s, own, nodeID)
	snapshotCompleteSave(t, s, snapshotAcceptSave(t, s, own, source.ID, "kept"), 4096)
	stale := snapshotCompleteSave(t, s, snapshotAcceptSave(t, s, own, source.ID, "stale"), 4096)
	// A live row of a name that is no longer its current one.
	genExec(t, s, `UPDATE saved_snapshots SET is_current = false, status = 'failed' WHERE id = $1`, stale.ID)
	if _, err := s.AcceptSnapshotDelete(t.Context(), db.AcceptSnapshotDeleteParams{Owner: own, Name: "stale"}); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("the delete of a name without a current row: %v, want ErrNotFound", err)
	}
	zdrSet(t, s, own, db.RetentionZDR, true)
	names, err := s.ZDRSavedSnapshotNames(t.Context(), uuid.Nil(), db.ArchivedPage{}, 100)
	if err != nil || len(names) != 1 || names[0].ID != "kept" {
		t.Fatalf("listed %+v (%v), want only \"kept\"", names, err)
	}
	if impact, err := s.RetentionImpact(t.Context(), own); err != nil || impact.SavedSnapshots != 1 {
		t.Fatalf("impact: %+v %v", impact, err)
	}
	first, err := s.QueueZDR(t.Context(), own, 100)
	if err != nil || first.Snapshots != 1 || first.Busy != 0 {
		t.Fatalf("first pass: %+v %v", first, err)
	}
	if again, err := s.QueueZDR(t.Context(), own, 100); err != nil || again.Snapshots != 0 || again.Busy != 0 {
		t.Fatalf("second pass: %+v %v", again, err)
	}
}

// zdrWaitBlocked waits until n backends of the test database wait for a lock.
func zdrWaitBlocked(t *testing.T, s *db.Store, n int64) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if count(t, s, `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock'`) >= n {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("%d backends never waited for a lock", n)
}

// TestZDRStopWaitsBehindAChangeHoldingNothing: the lock order of the retention
// row. A change of the setting holds the row (its UPDATE, not yet committed),
// and then a stop finalizes. The stop waits for the change and must hold
// NOTHING while it waits: no lock on its sandbox, none on the node, none on its
// job. A create and a save run to the end while the change holds the row, since
// they never lock it. When the change commits, the stop deletes the sandbox.
//
// The change is held by the test rather than waiting behind a share holder:
// PostgreSQL grants a FOR SHARE request at once while the row has only share
// lockers, even when an UPDATE waits for them, so a stop behind a merely
// waiting change would not wait at all (see lockRetentionTx).
func TestZDRStopWaitsBehindAChangeHoldingNothing(t *testing.T) {
	s, own := genStore(t)
	sbx := genSandbox(t, s, own, db.StateReady)
	other := genSandbox(t, s, own, db.StateReady)
	op, archiving, _, _, err := s.AcceptSandboxStop(t.Context(), own, sbx.ID, false)
	if err != nil {
		t.Fatal(err)
	}
	job := phase1ClaimKind(t, s, "zdr-lock", db.JobStop)

	// The change, held: the statement SetRetention runs, in a transaction the
	// test commits later.
	change, err := s.Pool().Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer change.Rollback(context.WithoutCancel(t.Context())) //nolint:errcheck // no-op after commit
	if _, err := change.Exec(t.Context(), `
		UPDATE account_retention SET zdr_enabled_at = COALESCE(zdr_enabled_at, now()), updated_at = now()
		WHERE owner_id = $1`, own); err != nil {
		t.Fatal(err)
	}

	type result struct {
		sbx db.Sandbox
		err error
	}
	finalize := make(chan result, 1)
	go func() {
		out, _, err := s.FinalizeSandboxStop(t.Context(), job.ID, "zdr-lock", job.LeaseToken, db.FinalizeStopParams{
			Owner: own, SandboxID: sbx.ID, StopID: op.ID, ExpectedVersion: archiving.Version,
		})
		finalize <- result{out, err}
	}()
	zdrWaitBlocked(t, s, 1)

	// The stop holds nothing: its sandbox and the node can be locked at once.
	probe, err := s.Pool().Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	// A failed probe must not keep its connection: the store's Close in the
	// cleanup waits for every connection to come back.
	defer probe.Rollback(context.WithoutCancel(t.Context())) //nolint:errcheck // no-op after the rollback below
	for _, probeSQL := range []struct {
		sql string
		arg any
	}{
		{`SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE NOWAIT`, sbx.ID},
		{`SELECT 1 FROM nodes WHERE id = $1 FOR UPDATE NOWAIT`, "node-a"},
		{`SELECT 1 FROM jobs WHERE id = $1 FOR UPDATE NOWAIT`, job.ID},
	} {
		if _, err := probe.Exec(t.Context(), probeSQL.sql, probeSQL.arg); err != nil {
			t.Fatalf("the waiting stop holds a lock (%s): %v", probeSQL.sql, err)
		}
	}
	if err := probe.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}

	// A create and a save do not wait for the change.
	done := make(chan error, 2)
	go func() {
		_, err := s.CreateSandbox(t.Context(), db.CreateSandboxParams{
			ID: "bx_" + strings.Repeat("3", 8), Owner: own, NodeID: "node-a", MachineType: "default",
			Reserve: db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 10},
		})
		done <- err
	}()
	go func() {
		_, err := s.AcceptSnapshotSave(t.Context(), db.AcceptSnapshotSaveParams{Owner: own, SandboxID: other.ID, Name: "web"})
		done <- err
	}()
	// Half the lock timeout (10 s): one that waited would still be waiting,
	// not failed with 55P03 yet.
	waitLimit := time.After(5 * time.Second)
	for range 2 {
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("a create or a save behind a held change: %v", err)
			}
		case <-waitLimit:
			t.Fatal("a create or a save waits for the retention change")
		}
	}

	if err := change.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	got := <-finalize
	if got.err != nil || got.sbx.DeletedAt == nil {
		t.Fatalf("finalize: %v deleted=%v", got.err, got.sbx.DeletedAt)
	}
	zdrDeleted(t, s, own, sbx.ID)
}
