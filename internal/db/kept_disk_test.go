package db_test

// good_generation_id and kept_disk_unsaved (migration 00023): what sets and
// clears them, what the collector keeps, and who refuses an unsaved disk.
// PostgreSQL only: they skip unless BBRAFT_TEST_DATABASE_URL is set.

import (
	"errors"
	"slices"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// kdGood reads sandboxes.good_generation_id; the zero id is NULL.
func kdGood(t *testing.T, s *db.Store, sandboxID string) uuid.UUID {
	t.Helper()
	var id *uuid.UUID
	if err := s.Pool().QueryRow(t.Context(),
		`SELECT good_generation_id FROM sandboxes WHERE id = $1`, sandboxID).Scan(&id); err != nil {
		t.Fatalf("read good generation: %v", err)
	}
	if id == nil {
		return uuid.Nil()
	}
	return *id
}

// kdStop stops sbx to the end: internally when reason is set, else as the
// user. cut completes a final generation of the stop first.
func kdStop(t *testing.T, s *db.Store, own uuid.UUID, sbx db.Sandbox, reason string, cut bool, p db.FinalizeStopParams) db.Sandbox {
	t.Helper()
	var (
		op        db.StopOperation
		archiving db.Sandbox
		err       error
	)
	if reason != "" {
		op, archiving, err = s.AcceptInternalStop(t.Context(), db.InternalStopParams{
			Owner: own, SandboxID: sbx.ID, ExpectedVersion: sbx.Version, Reason: reason,
		})
	} else {
		op, archiving, _, _, err = s.AcceptSandboxStop(t.Context(), own, sbx.ID, false)
	}
	if err != nil {
		t.Fatalf("accept stop: %v", err)
	}
	job := phase1ClaimKind(t, s, "kd-worker", db.JobStop)
	if cut {
		p.FinalGenerationID = genComplete(t, s, own, sbx.ID, time.Now()).ID
	}
	p.Owner, p.SandboxID, p.StopID, p.ExpectedVersion = own, sbx.ID, op.ID, archiving.Version
	out, _, err := s.FinalizeSandboxStop(t.Context(), job.ID, "kd-worker", job.LeaseToken, p)
	if err != nil {
		t.Fatalf("finalize stop: %v", err)
	}
	if err := s.CompleteJob(t.Context(), job.ID, "kd-worker", job.LeaseToken); err != nil {
		t.Fatal(err)
	}
	return out
}

// kdResume accepts a same-node resume and claims its job.
func kdResume(t *testing.T, s *db.Store, own uuid.UUID, sandboxID string) (db.Sandbox, db.Job) {
	t.Helper()
	acc, err := s.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: own, SandboxID: sandboxID})
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	return acc.Sandbox, phase1ClaimKind(t, s, "kd-worker", db.JobResume)
}

// TestKeptDiskMigrationDownUp: 00023 reverses and applies again, also with
// both columns in use.
func TestKeptDiskMigrationDownUp(t *testing.T) {
	s, own := genStore(t)
	sbx := genSandbox(t, s, own, db.StateReady)
	gen := genComplete(t, s, own, sbx.ID, time.Now())
	genExec(t, s, `UPDATE sandboxes SET good_generation_id = $2, kept_disk_unsaved = true WHERE id = $1`, sbx.ID, gen.ID)
	columns := `SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema()
		AND table_name = 'sandboxes' AND column_name IN ('good_generation_id', 'kept_disk_unsaved')`
	index := `SELECT count(*) FROM pg_indexes WHERE schemaname = current_schema()
		AND indexname = 'sandboxes_good_generation_idx'`
	if c, i := count(t, s, columns), count(t, s, index); c != 2 || i != 1 {
		t.Fatalf("columns = %d, indexes = %d; want 2 and 1", c, i)
	}
	if err := snapshotMigrateDownTo(t, s, hydrMigrationVersion(t, "_phase3_kept_disk.sql")-1); err != nil {
		t.Fatalf("down: %v", err)
	}
	if c, i := count(t, s, columns), count(t, s, index); c != 0 || i != 0 {
		t.Fatalf("after down: columns = %d, indexes = %d", c, i)
	}
	if _, err := phase1Provider(t, s).Up(t.Context()); err != nil {
		t.Fatalf("up: %v", err)
	}
	got, err := s.Sandbox(t.Context(), own, sbx.ID)
	if err != nil || got.KeptDiskUnsaved || kdGood(t, s, sbx.ID) != uuid.Nil() {
		t.Fatalf("after up: %+v, %v; want both columns empty", got, err)
	}
}

// TestGoodGenerationLifecycle: the internal stop records the newest completed
// generation, the crash generation does not replace it, a failed resume and a
// requested stop leave it, and the collector keeps it until READY.
func TestGoodGenerationLifecycle(t *testing.T) {
	f := gcSetup(t)
	sbx := phase1CreateReady(t, f.s, f.own, db.CreateSandboxParams{})
	future := time.Now().Add(time.Hour) // no history window
	old := genComplete(t, f.s, f.own, sbx.ID, time.Now())
	good := genComplete(t, f.s, f.own, sbx.ID, time.Now())
	purge := func(why string, want bool, g db.Generation) {
		t.Helper()
		declined, err := f.s.GCPurgeGenerations(t.Context(), future, []string{g.ManifestKey})
		if err != nil {
			t.Fatal(err)
		}
		if got := len(declined) == 0; got != want {
			t.Fatalf("%s: purged = %v, want %v", why, got, want)
		}
	}

	stopped := kdStop(t, f.s, f.own, sbx, "vm_failed", true, db.FinalizeStopParams{})
	crash, ok, err := f.s.LatestGeneration(t.Context(), f.own, sbx.ID)
	if err != nil || !ok || crash.ID == good.ID {
		t.Fatalf("crash generation = %v, %v, %v", crash.ID, ok, err)
	}
	if got := kdGood(t, f.s, sbx.ID); got != good.ID {
		t.Fatalf("good generation = %s, want %s", got, good.ID)
	}
	if stopped.KeptDiskUnsaved {
		t.Fatal("a stop with its own final generation left the disk unsaved")
	}
	f.want(t, future, "after the crash", good, crash)
	purge("good generation", false, good)
	purge("older generation (control)", true, old)

	// A resume that fails releases nothing.
	row, job := kdResume(t, f.s, f.own, sbx.ID)
	if _, err := f.s.FinalizeSandboxResumeFailure(t.Context(), job.ID, "kd-worker", job.LeaseToken, db.FinalizeResumeFailureParams{
		Owner: f.own, SandboxID: sbx.ID, Generation: row.LifecycleGeneration, Version: row.Version,
	}, "boot_failed"); err != nil {
		t.Fatal(err)
	}
	if err := f.s.RecordGoodGeneration(t.Context(), f.own, sbx.ID); err != nil {
		t.Fatal(err)
	}
	f.want(t, future, "after a failed resume and a second record", good, crash)

	// Nor does a user's stop of the next resume.
	row, _ = kdResume(t, f.s, f.own, sbx.ID)
	kdStop(t, f.s, f.own, row, "", false, db.FinalizeStopParams{})
	f.want(t, future, "after a requested stop before READY", good, crash)

	row, job = kdResume(t, f.s, f.own, sbx.ID)
	if _, err := f.s.FinalizeSandboxResume(t.Context(), job.ID, "kd-worker", job.LeaseToken, db.FinalizeResumeParams{
		Owner: f.own, SandboxID: sbx.ID, Generation: row.LifecycleGeneration, Version: row.Version,
	}); err != nil {
		t.Fatal(err)
	}
	f.want(t, future, "after READY", crash)
	purge("good generation after READY", true, good)
}

// TestGoodGenerationReleased: deleting the sandbox or expiring its data
// releases the good generation.
func TestGoodGenerationReleased(t *testing.T) {
	for _, how := range []string{"deleted", "expired"} {
		t.Run(how, func(t *testing.T) {
			f := gcSetup(t)
			sbx := phase1CreateReady(t, f.s, f.own, db.CreateSandboxParams{})
			good := genComplete(t, f.s, f.own, sbx.ID, time.Now())
			kdStop(t, f.s, f.own, sbx, "vm_failed", true, db.FinalizeStopParams{})
			if live := f.live(t, time.Now().Add(time.Hour)); !slices.Contains(live, good.ManifestKey) {
				t.Fatal("fixture: the good generation is not live")
			}
			if how == "deleted" {
				if _, _, err := f.s.AcceptSandboxDeletion(t.Context(), f.own, sbx.ID, db.DeletionExplicit); err != nil {
					t.Fatal(err)
				}
			} else if _, ok, err := f.s.AcceptDataExpiry(t.Context(), f.own, sbx.ID, time.Now().Add(time.Minute)); err != nil || !ok {
				t.Fatalf("expiry: %v, %v", ok, err)
			}
			f.want(t, time.Now().Add(time.Hour), how)
		})
	}
}

// TestReadyClearsKeptDisk: each of the three moves to READY clears both
// columns; a move elsewhere leaves them.
func TestReadyClearsKeptDisk(t *testing.T) {
	for _, tc := range []struct {
		name  string
		clear bool
		move  func(t *testing.T, s *db.Store, own uuid.UUID, sbx db.Sandbox)
	}{
		{"TransitionSandbox", true, func(t *testing.T, s *db.Store, own uuid.UUID, sbx db.Sandbox) {
			if _, err := s.TransitionSandbox(t.Context(), db.TransitionParams{
				SandboxID: sbx.ID, Owner: own, FromStates: []db.SandboxState{db.StateProvisioning},
				ExpectedVersion: sbx.Version, To: db.StateReady,
			}); err != nil {
				t.Fatal(err)
			}
		}},
		{"TransitionSandboxJob", true, func(t *testing.T, s *db.Store, own uuid.UUID, sbx db.Sandbox) {
			job := phase1ClaimKind(t, s, "kd-worker", db.JobResume)
			if _, err := s.TransitionSandboxJob(t.Context(), job.ID, "kd-worker", job.LeaseToken, db.TransitionParams{
				SandboxID: sbx.ID, Owner: own, FromStates: []db.SandboxState{db.StateProvisioning},
				ExpectedVersion: sbx.Version, To: db.StateReady,
			}); err != nil {
				t.Fatal(err)
			}
		}},
		{"FinalizeSandboxResume", true, func(t *testing.T, s *db.Store, own uuid.UUID, sbx db.Sandbox) {
			job := phase1ClaimKind(t, s, "kd-worker", db.JobResume)
			if _, err := s.FinalizeSandboxResume(t.Context(), job.ID, "kd-worker", job.LeaseToken, db.FinalizeResumeParams{
				Owner: own, SandboxID: sbx.ID, Generation: sbx.LifecycleGeneration, Version: sbx.Version,
			}); err != nil {
				t.Fatal(err)
			}
		}},
		{"to error (control)", false, func(t *testing.T, s *db.Store, own uuid.UUID, sbx db.Sandbox) {
			if _, err := s.TransitionSandbox(t.Context(), db.TransitionParams{
				SandboxID: sbx.ID, Owner: own, FromStates: []db.SandboxState{db.StateProvisioning},
				ExpectedVersion: sbx.Version, To: db.StateError, ErrorReason: "vm_failed",
			}); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, own := genStore(t)
			sbx := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
			genComplete(t, s, own, sbx.ID, time.Now())
			stopped := kdStop(t, s, own, sbx, "hydration_failed", false, db.FinalizeStopParams{})
			if !stopped.KeptDiskUnsaved || kdGood(t, s, sbx.ID) == uuid.Nil() {
				t.Fatal("fixture: the internal stop set neither column")
			}
			acc, err := s.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: own, SandboxID: sbx.ID})
			if err != nil {
				t.Fatal(err)
			}
			if !acc.Sandbox.KeptDiskUnsaved {
				t.Fatal("the resume's acceptance cleared kept_disk_unsaved before READY")
			}
			tc.move(t, s, own, acc.Sandbox)
			got, err := s.Sandbox(t.Context(), own, sbx.ID)
			if err != nil {
				t.Fatal(err)
			}
			if got.KeptDiskUnsaved == tc.clear || (kdGood(t, s, sbx.ID) == uuid.Nil()) != tc.clear {
				t.Fatalf("after the move: unsaved %v, good %v; want cleared = %v", got.KeptDiskUnsaved, kdGood(t, s, sbx.ID), tc.clear)
			}
		})
	}
}

// TestKeptDiskUnsavedByStop: which stops set, keep and clear the flag.
func TestKeptDiskUnsavedByStop(t *testing.T) {
	for _, tc := range []struct {
		name   string
		before bool // the flag when the stop starts
		reason string
		cut    bool
		p      db.FinalizeStopParams
		want   bool
	}{
		{name: "internal without a final generation", reason: "vm_failed", want: true},
		{name: "internal with one", reason: "vm_failed", cut: true},
		{name: "internal with a generation that does not exist", reason: "vm_failed",
			p: db.FinalizeStopParams{FinalGenerationID: uuid.NewV7()}, want: true},
		{name: "requested without one", want: false},
		{name: "requested without one leaves the flag", before: true, want: true},
		{name: "requested with one saved the disk", before: true, cut: true},
		{name: "disk erased", before: true, p: db.FinalizeStopParams{DiskErased: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, own := genStore(t)
			sbx := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
			genComplete(t, s, own, sbx.ID, time.Now()) // an older one never counts
			genExec(t, s, `UPDATE sandboxes SET kept_disk_unsaved = $2 WHERE id = $1`, sbx.ID, tc.before)
			if got := kdStop(t, s, own, sbx, tc.reason, tc.cut, tc.p); got.KeptDiskUnsaved != tc.want {
				t.Fatalf("kept_disk_unsaved = %v, want %v", got.KeptDiskUnsaved, tc.want)
			}
		})
	}
}

// TestUnsavedDiskGone: a row that keeps no disk any more is not flagged.
func TestUnsavedDiskGone(t *testing.T) {
	setup := func(t *testing.T) (*db.Store, uuid.UUID, db.Sandbox) {
		s, own := genStore(t)
		sbx := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
		return s, own, kdStop(t, s, own, sbx, "vm_failed", false, db.FinalizeStopParams{})
	}
	check := func(t *testing.T, got db.Sandbox, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		if got.KeptDiskUnsaved || got.Reserved != (db.Resources{}) {
			t.Fatalf("unsaved = %v reserved %+v, want neither", got.KeptDiskUnsaved, got.Reserved)
		}
	}
	t.Run("data expired", func(t *testing.T) {
		s, own, sbx := setup(t)
		got, ok, err := s.AcceptDataExpiry(t.Context(), own, sbx.ID, time.Now().Add(time.Minute))
		if !ok {
			t.Fatalf("expiry refused: %v", err)
		}
		check(t, got, err)
	})
	t.Run("missing at the resume", func(t *testing.T) {
		s, own, sbx := setup(t)
		row, job := kdResume(t, s, own, sbx.ID)
		got, err := s.FinalizeSandboxResumeMissingDisk(t.Context(), job.ID, "kd-worker", job.LeaseToken, db.FinalizeResumeFailureParams{
			Owner: own, SandboxID: sbx.ID, Generation: row.LifecycleGeneration, Version: row.Version,
		})
		check(t, got, err)
	})
	t.Run("missing at the next stop", func(t *testing.T) {
		s, own, sbx := setup(t)
		row, _ := kdResume(t, s, own, sbx.ID)
		archiving, op, job := phase1ArchivingStop(t, s, own, row, "kd-worker")
		got, _, _, err := s.FinalizeSandboxStopMissingDisk(t.Context(), job.ID, "kd-worker", job.LeaseToken, db.FinalizeStopParams{
			Owner: own, SandboxID: sbx.ID, StopID: op.ID, ExpectedVersion: archiving.Version,
		})
		check(t, got, err)
	})
}

// TestUnsavedDiskIsNeverGivenUp: resume elsewhere, disk pressure, rebalance
// and node loss all refuse an unsaved disk in their own transaction, although
// the chain has a completed generation, and the row does not change.
func TestUnsavedDiskIsNeverGivenUp(t *testing.T) {
	flag := func(t *testing.T, s *db.Store, id string) {
		rsmExec(t, s, `UPDATE sandboxes SET kept_disk_unsaved = true WHERE id = $1`, id)
	}
	unchanged := func(t *testing.T, s *db.Store, own uuid.UUID, before db.Sandbox) {
		t.Helper()
		got, err := s.SandboxAny(t.Context(), own, before.ID)
		if err != nil || got.Version != before.Version || derefStr(got.DiskNodeID) != "node-a" || got.Reserved != before.Reserved {
			t.Fatalf("row changed: %+v, %v", got, err)
		}
	}
	t.Run("resume elsewhere", func(t *testing.T) {
		r := rsmSetup(t, 10)
		flag(t, r.s, r.sbx.ID)
		if _, err := r.s.AcceptSandboxResumeElsewhere(t.Context(), r.params("node-b")); !errors.Is(err, db.ErrKeptDiskUnsaved) {
			t.Fatalf("accept = %v, want ErrKeptDiskUnsaved", err)
		}
		unchanged(t, r.s, r.own, r.sbx)
	})
	t.Run("disk pressure and rebalance", func(t *testing.T) {
		s := dbtestOpen(t)
		own := owner(t, s)
		node(t, s, "node-a", db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100})
		unsaved, saved := dpCandidate(t, s, own, "node-a", time.Second), dpCandidate(t, s, own, "node-a", time.Second)
		flag(t, s, unsaved.ID)
		cands, err := s.DiskPressureCandidates(t.Context(), "node-a", 10)
		if err != nil || len(cands) != 1 || cands[0].ID != saved.ID {
			t.Fatalf("candidates = %+v, %v; want only %s", cands, err, saved.ID)
		}
		if ids, err := s.UnsavedDisks(t.Context(), "node-a", 10); err != nil || !slices.Equal(ids, []string{unsaved.ID}) {
			t.Fatalf("unsaved disks = %v, %v", ids, err)
		}
		for _, reason := range []string{db.DiskPressureReason, db.RebalanceReason} {
			if _, err := s.EvictSandboxDisk(t.Context(), db.DiskPressureParams{
				Owner: own, SandboxID: unsaved.ID, Node: "node-a", Version: unsaved.Version, Reason: reason,
			}); !errors.Is(err, db.ErrNoRestorableData) {
				t.Fatalf("evict for %s = %v, want ErrNoRestorableData", reason, err)
			}
		}
		unchanged(t, s, own, unsaved)
	})
	t.Run("archived on a lost node", func(t *testing.T) {
		f := nlSetup(t)
		f.nlGeneration(t, 10)
		stopped, _ := phase1Stopped(t, f.s, f.own, f.sbx)
		flag(t, f.s, stopped.ID)
		if _, err := f.s.EvictLostDisk(t.Context(), f.params(t)); !errors.Is(err, db.ErrNoRestorableData) {
			t.Fatalf("evict = %v, want ErrNoRestorableData", err)
		}
		unchanged(t, f.s, f.own, stopped)
	})
	t.Run("stopping on a lost node", func(t *testing.T) {
		f := nlSetup(t)
		f.nlGeneration(t, 10)
		flag(t, f.s, f.sbx.ID)
		_, archiving, _, _, err := f.s.AcceptSandboxStop(t.Context(), f.own, f.sbx.ID, false)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := f.s.FinishLostStop(t.Context(), f.params(t)); !errors.Is(err, db.ErrNoRestorableData) {
			t.Fatalf("finish = %v, want ErrNoRestorableData", err)
		}
		if got := f.sandbox(t); got.Version != archiving.Version || got.State != db.StateArchiving {
			t.Fatalf("row changed: %s v%d", got.State, got.Version)
		}
	})
}

// TestTakenOverStopMarksDisk: a resume that takes a stop over marks the disk,
// unless a generation cut by that very stop holds it. The mark outlives the
// failed boot.
func TestTakenOverStopMarksDisk(t *testing.T) {
	type env struct {
		s   *db.Store
		own uuid.UUID
		sbx db.Sandbox
		job db.Job // the stop's
	}
	cut := func(t *testing.T, e env) db.Generation {
		g := genBeginAs(t, e.s, e.own, e.sbx.ID, e.job)
		done, err := e.s.CompleteGeneration(t.Context(), g.ID, genResult(time.Now()), time.Now().Add(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		return done
	}
	for _, tc := range []struct {
		name   string
		reason string // internal stop when set
		before bool   // the mark when the resume arrives
		during func(*testing.T, env)
		want   bool
	}{
		{name: "internal stop", reason: "vm_failed", want: true},
		{name: "requested stop", want: true},
		{name: "marked before", before: true, want: true},
		{name: "periodic generation completed after the request", want: true, during: func(t *testing.T, e env) {
			genComplete(t, e.s, e.own, e.sbx.ID, time.Now())
		}},
		{name: "final generation still pending", want: true, during: func(t *testing.T, e env) {
			genBeginAs(t, e.s, e.own, e.sbx.ID, e.job)
		}},
		{name: "final generation purged", want: true, during: func(t *testing.T, e env) {
			genExec(t, e.s, `UPDATE snapshots SET purged_at = now() WHERE id = $1`, cut(t, e).ID)
		}},
		{name: "another stop's final generation", want: true, during: func(t *testing.T, e env) {
			cut(t, e)
			genExec(t, e.s, `UPDATE jobs SET payload = payload || '{"OperationID": "stop_other"}' WHERE id = $1`, e.job.ID)
		}},
		{name: "final generation completed (control)", during: func(t *testing.T, e env) { cut(t, e) }},
		{name: "internal stop's final generation completed (control)", reason: "vm_failed", during: func(t *testing.T, e env) { cut(t, e) }},
		{name: "marked before, final generation completed (control)", before: true, during: func(t *testing.T, e env) { cut(t, e) }},
		{name: "disk only in the store (control)", during: func(t *testing.T, e env) {
			genExec(t, e.s, `UPDATE sandboxes SET disk_node_id = NULL WHERE id = $1`, e.sbx.ID)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, own := genStore(t)
			sbx := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
			genComplete(t, s, own, sbx.ID, time.Now()) // just before the stop: no proof
			var (
				op  db.StopOperation
				err error
			)
			if tc.reason != "" {
				op, _, err = s.AcceptInternalStop(t.Context(), db.InternalStopParams{
					Owner: own, SandboxID: sbx.ID, ExpectedVersion: sbx.Version, Reason: tc.reason,
				})
			} else {
				op, _, _, _, err = s.AcceptSandboxStop(t.Context(), own, sbx.ID, false)
			}
			if err != nil {
				t.Fatalf("accept stop: %v", err)
			}
			genExec(t, s, `UPDATE sandboxes SET kept_disk_unsaved = $2 WHERE id = $1`, sbx.ID, tc.before)
			job := phase1ClaimKind(t, s, "kd-worker", db.JobStop)
			if tc.during != nil {
				tc.during(t, env{s, own, sbx, job})
			}
			acc, err := s.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: own, SandboxID: sbx.ID, SupersedeStopID: op.ID})
			if err != nil {
				t.Fatalf("resume: %v", err)
			}
			if acc.Sandbox.KeptDiskUnsaved != tc.want {
				t.Fatalf("kept_disk_unsaved after the takeover = %v, want %v", acc.Sandbox.KeptDiskUnsaved, tc.want)
			}
			job = phase1ClaimKind(t, s, "kd-worker", db.JobResume)
			got, err := s.FinalizeSandboxResumeFailure(t.Context(), job.ID, "kd-worker", job.LeaseToken, db.FinalizeResumeFailureParams{
				Owner: own, SandboxID: sbx.ID, Generation: acc.Sandbox.LifecycleGeneration, Version: acc.Sandbox.Version,
			}, "boot_failed")
			if err != nil || got.KeptDiskUnsaved != tc.want {
				t.Fatalf("kept_disk_unsaved after the failed boot = %v, %v; want %v", got.KeptDiskUnsaved, err, tc.want)
			}
		})
	}
}

// TestWasReadyNeedsItsOldEvents: an error row that was never resumed is known
// to have been ready only by its events. Pruning them makes the server delete
// the disk of such a sandbox as if it were a failed first boot's.
func TestWasReadyNeedsItsOldEvents(t *testing.T) {
	s, own := genStore(t)
	sbx := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
	sbx, err := s.TransitionSandbox(t.Context(), db.TransitionParams{
		SandboxID: sbx.ID, Owner: own, FromStates: []db.SandboxState{db.StateReady},
		ExpectedVersion: sbx.Version, To: db.StateError, ErrorReason: "vm_failed",
	})
	if err != nil || sbx.LifecycleGeneration != 0 {
		t.Fatalf("fixture: generation %d, %v; want an error row at generation 0", sbx.LifecycleGeneration, err)
	}
	if ready, err := s.SandboxWasReady(t.Context(), own, sbx.ID); err != nil || !ready {
		t.Fatalf("was ready = %v, %v; want true from its state.ready event: the disk would be deleted", ready, err)
	}
	genExec(t, s, `DELETE FROM sandbox_events WHERE sandbox_id = $1`, sbx.ID)
	if ready, err := s.SandboxWasReady(t.Context(), own, sbx.ID); err != nil || ready {
		t.Fatalf("was ready without its events = %v, %v; if something else proves it now, "+
			"drop the warnings about event retention at SandboxWasReady and SandboxEvent", ready, err)
	}
}
