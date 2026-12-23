package db_test

// The deletion's fence for the writers of migrations 00029 (the setup worker)
// and 00030 (the telemetry fan-out): once a deletion is accepted they write
// nothing of the sandbox, before the records step and after it. These need
// PostgreSQL (BBRAFT_TEST_DATABASE_URL).

import (
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// delfenceRecords runs a deleted sandbox's output and records steps' erases,
// as the deletion runner does, and returns what the records step erased.
func delfenceRecords(t *testing.T, s *db.Store, own uuid.UUID, sandboxID string, op db.DeletionOperation) db.RecordCounts {
	t.Helper()
	if _, err := s.DeleteSandboxOutput(t.Context(), own, sandboxID, 1000); err != nil {
		t.Fatalf("delete output: %v", err)
	}
	delstepsSettle(t, s, delstepsKey(op.ID, db.StepOutput, ""), db.StepOutcome{Evidence: map[string]any{"rows": 0}})
	got, err := s.EraseSandboxRecords(t.Context(), db.EraseRecordsParams{
		Owner: own, SandboxID: sandboxID, OperationID: op.ID, WebhookWait: time.Hour,
	})
	if err != nil {
		t.Fatalf("erase records: %v", err)
	}
	return got
}

// TestTelemetryBehindDeletionFence: the telemetry fan-out queues nothing of a
// sandbox whose deletion was accepted while its batch ran (it had read the
// sandbox as live), nor of one whose records are erased already, while the
// other sandboxes' events are queued as before.
// Mutation control: the insert without its deleted_at check -> red.
func TestTelemetryBehindDeletionFence(t *testing.T) {
	t.Run("deleted during the batch", func(t *testing.T) {
		s := dbtestOpen(t)
		own := owner(t, s)
		gone := telSandbox(t, s, own)
		kept := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
		telFanOut(t, s, 100)
		telSet(t, s, own, "https://otlp.example.com")
		telAppend(t, s, own, gone.ID, "x.sent", 3)
		telAppend(t, s, own, kept.ID, "x.sent", 2)

		accepted := false
		record := func(e db.WebhookSourceEvent) (db.TelemetryRecord, bool) {
			// The batch has read every sandbox as live; the deletion commits now.
			if !accepted {
				accepted = true
				acceptDelete(t, s, own, gone.ID)
			}
			return telRecord(e)
		}
		res, err := s.FanOutTelemetryEvents(t.Context(), 100, db.TelemetryFanOutLimits{MaxQueued: 100}, record)
		if err != nil {
			t.Fatalf("fan out: %v", err)
		}
		if n := count(t, s, `SELECT count(*) FROM telemetry_deliveries WHERE sandbox_id = $1`, gone.ID); n != 0 {
			t.Fatalf("%d deliveries of the deleted sandbox", n)
		}
		if n := count(t, s, `SELECT count(*) FROM telemetry_deliveries WHERE sandbox_id = $1`, kept.ID); n != 2 || res.Deliveries != 2 {
			t.Fatalf("other sandbox: %d queued, batch %+v", n, res)
		}
	})

	t.Run("erase then write", func(t *testing.T) {
		s := dbtestOpen(t)
		own := owner(t, s)
		sbx := telSandbox(t, s, own)
		telSet(t, s, own, "https://otlp.example.com")
		op := acceptDelete(t, s, own, sbx.ID)
		delfenceRecords(t, s, own, sbx.ID, op)
		// An event written after the records step, as a late writer would.
		if _, err := s.Pool().Exec(t.Context(), `
			INSERT INTO sandbox_events (sandbox_id, owner_id, type, data) VALUES ($1, $2, 'x.sent', '{}')`,
			sbx.ID, own); err != nil {
			t.Fatal(err)
		}
		if res := telFanOut(t, s, 100); res.Deliveries != 0 {
			t.Fatalf("batch %+v", res)
		}
		if n := count(t, s, `SELECT count(*) FROM telemetry_deliveries WHERE sandbox_id = $1`, sbx.ID); n != 0 {
			t.Fatalf("%d deliveries after the erase", n)
		}
		if n := count(t, s, `SELECT count(*) FROM sandbox_events WHERE sandbox_id = $1 AND telemetry_fanout_at IS NULL`, sbx.ID); n != 0 {
			t.Fatal("the late event is not marked: the fan-out would read it again")
		}
	})
}

// TestSetupBehindDeletionFence: once the deletion is accepted the setup
// worker's writes of the sandbox are refused (its start job is still running
// and its repository's script is claimed), and after the records step erased
// the setup rows nothing writes them again.
// Mutation control: sandboxRowForUpdateTx without its deleted_at check -> red
// (the claimed script of the repository is finished).
func TestSetupBehindDeletionFence(t *testing.T) {
	f := startSetup(t)
	setupEnv(t, f, "one", "web")
	sbx, claim := scriptsReady(t, f, db.SetupInput{Script: "echo planted-create"})
	own, id, gen, ctx := sbx.OwnerID, sbx.ID, sbx.LifecycleGeneration, t.Context()
	web, err := f.s.ClaimSetupScript(ctx, own, id, scriptClaim(sbx, 0, true))
	if err != nil {
		t.Fatalf("claim the repository's script: %v", err)
	}
	op := acceptDelete(t, f.s, own, id)

	writers := map[string]func() error{
		"claim a script": func() error {
			_, err := f.s.ClaimSetupScript(ctx, own, id, scriptClaim(sbx, db.SetupScriptCreate, true))
			return err
		},
		"finish a script": func() error {
			return f.s.FinishSetupScript(ctx, own, id, web, db.ScriptResult{Status: db.SetupStatusFailed, Error: "planted-script-error"})
		},
		"begin a clone": func() error { return f.s.BeginClone(ctx, claim, own, id, gen, 0, "tmp-late") },
		"finish files":  func() error { return f.s.FinishSetupFiles(ctx, claim, own, id, gen, "", "planted-files-error") },
		"begin a setup": func() error { _, err := f.s.BeginSetup(ctx, claim, own, id, gen); return err },
		"finish a clone": func() error {
			return f.s.FinishClone(ctx, claim, own, id, gen, 0, db.CloneResult{Status: db.CloneCloned})
		},
	}
	written := func() int64 {
		return count(t, f.s, `SELECT
			(SELECT count(*) FROM sandbox_setup WHERE sandbox_id = $1 AND (setup_status = 'running' OR setup_error_sealed IS NOT NULL))
			+ (SELECT count(*) FROM sandbox_setup_repositories WHERE sandbox_id = $1
			   AND (script_finished_at IS NOT NULL OR clone_temporary = 'tmp-late'))
			+ (SELECT count(*) FROM command_records WHERE sandbox_id = $1 AND id <> $2)`, id, web.CommandID)
	}
	for name, write := range writers {
		if err := write(); err == nil {
			t.Errorf("%s after the deletion was accepted: allowed", name)
		}
	}
	if n := written(); n != 0 {
		t.Fatalf("%d setup writes after the fence", n)
	}

	// The start job ends; the records step erases the setup rows.
	if err := f.s.CompleteJob(ctx, claim.JobID, claim.Worker, claim.Token); err != nil {
		t.Fatalf("end the start job: %v", err)
	}
	got := delfenceRecords(t, f.s, own, id, op)
	if got.Setup != 1 || got.SetupRepositories != 1 || got.CommandRecords == 0 {
		t.Fatalf("erased %+v", got)
	}
	for name, write := range writers {
		if err := write(); err == nil {
			t.Errorf("%s after the records step: allowed", name)
		}
	}
	if n := count(t, f.s, `SELECT (SELECT count(*) FROM sandbox_setup WHERE sandbox_id = $1)
		+ (SELECT count(*) FROM sandbox_setup_repositories WHERE sandbox_id = $1)
		+ (SELECT count(*) FROM command_records WHERE sandbox_id = $1)`, id); n != 0 {
		t.Fatalf("%d setup rows after the erase", n)
	}
}
