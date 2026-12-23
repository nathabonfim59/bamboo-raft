package db_test

// PostgreSQL tests of the hydration state: every restore admission sets
// hydration_pending with its restore source and clears hydrated_at, READY
// marks only a hydrated VM, MarkHydrated finishes a lazy restore once, and
// the chunk collector keeps a pending restore's source. They skip unless
// BBRAFT_TEST_DATABASE_URL is set (dbtest.Open).

import (
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// hydrState is a sandbox's hydration columns.
type hydrState struct {
	pending  bool
	hydrated *time.Time
	source   *uuid.UUID
}

func hydrRead(t *testing.T, s *db.Store, sandboxID string) hydrState {
	t.Helper()
	var st hydrState
	if err := s.Pool().QueryRow(t.Context(), `
		SELECT hydration_pending, hydrated_at, restore_source_generation_id
		FROM sandboxes WHERE id = $1`, sandboxID).Scan(&st.pending, &st.hydrated, &st.source); err != nil {
		t.Fatalf("read hydration state: %v", err)
	}
	return st
}

// hydrWantPending asserts a pending restore of source with no hydrated_at.
func hydrWantPending(t *testing.T, s *db.Store, what, sandboxID string, source *uuid.UUID) {
	t.Helper()
	st := hydrRead(t, s, sandboxID)
	if !st.pending || st.hydrated != nil {
		t.Fatalf("%s: pending=%v hydrated_at=%v, want pending and unset", what, st.pending, st.hydrated)
	}
	if (source == nil) != (st.source == nil) || source != nil && *st.source != *source {
		t.Fatalf("%s: restore source = %v, want %v", what, st.source, source)
	}
}

// hydrForgeHydrated makes a sandbox look like an earlier restore that
// finished: hydrated, with some other restore source.
func hydrForgeHydrated(t *testing.T, s *db.Store, sandboxID string, source uuid.UUID) {
	t.Helper()
	genExec(t, s, `UPDATE sandboxes SET hydration_pending = false, hydrated_at = now() - interval '1 hour',
		restore_source_generation_id = $2 WHERE id = $1`, sandboxID, source)
}

func hydrEvents(t *testing.T, s *db.Store, sandboxID string) int64 {
	t.Helper()
	return count(t, s, `SELECT count(*) FROM sandbox_events WHERE sandbox_id = $1 AND type = $2`,
		sandboxID, db.EventSandboxHydrated)
}

// TestHydrationAdmissionsSetPending: a create from a generation (single and
// batch), a fork (admission and hand-off), a resume elsewhere and a
// node-loss move each set hydration_pending, clear hydrated_at and record the
// restore source in their admission transaction. A plain create is not
// pending.
func TestHydrationAdmissionsSetPending(t *testing.T) {
	t.Run("create", func(t *testing.T) {
		s, own := genStore(t)
		src := genSandbox(t, s, own, db.StateReady)
		gen := genComplete(t, s, own, src.ID, time.Now())
		res := create(t, s, db.CreateSandboxParams{Owner: own, FromManifest: gen.ManifestKey, SourceGenerationID: &gen.ID})
		if !res.Sandbox.HydrationPending || res.Sandbox.HydratedAt != nil {
			t.Fatalf("returned row pending=%v hydrated_at=%v", res.Sandbox.HydrationPending, res.Sandbox.HydratedAt)
		}
		hydrWantPending(t, s, "create from a generation", res.Sandbox.ID, &gen.ID)

		plain := create(t, s, db.CreateSandboxParams{Owner: own})
		if st := hydrRead(t, s, plain.Sandbox.ID); st.pending || st.source != nil || st.hydrated != nil {
			t.Fatalf("plain create: %+v, want nothing pending", st)
		}
	})
	t.Run("batch", func(t *testing.T) {
		s, own := genStore(t)
		src := genSandbox(t, s, own, db.StateReady)
		gen := genComplete(t, s, own, src.ID, time.Now())
		var ps []db.CreateSandboxParams
		for range 3 {
			ps = append(ps, db.CreateSandboxParams{
				ID: ids.Sandbox(), Owner: own, NodeID: "node-a",
				Reserve:      db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 10},
				FromManifest: gen.ManifestKey, SourceGenerationID: &gen.ID,
			})
		}
		res, err := s.CreateSandboxes(t.Context(), ps)
		if err != nil {
			t.Fatalf("create batch: %v", err)
		}
		for _, r := range res {
			hydrWantPending(t, s, "batch create", r.Sandbox.ID, &gen.ID)
		}
	})
	t.Run("fork", func(t *testing.T) {
		s := dbtestOpen(t)
		own := owner(t, s)
		node(t, s, "node-a", db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100})
		source, gen := forkSourceReady(t, s, own)
		admitted, err := s.AdmitFork(t.Context(), forkAdmitParams(own, source.ID))
		if err != nil {
			t.Fatalf("admit fork: %v", err)
		}
		// A running source's generation is cut later: no source yet.
		hydrWantPending(t, s, "fork admission", admitted.Sandbox.ID, nil)
		job := phase1ClaimKind(t, s, "fork-worker", db.JobFork)
		if _, err := s.StartFork(t.Context(), job.ID, "fork-worker", job.LeaseToken, db.StartForkParams{
			ForkID: admitted.Sandbox.ID, Owner: own, SourceID: source.ID, NodeID: "node-a", GenerationID: gen.ID,
		}); err != nil {
			t.Fatalf("start fork: %v", err)
		}
		hydrWantPending(t, s, "fork hand-off", admitted.Sandbox.ID, &gen.ID)

		// A pinned generation is the source from the admission on.
		pinned := forkAdmitParams(own, source.ID)
		pinned.IdempotencyKey = "fork-key-pinned"
		pinned.SourceGenerationID = &gen.ID
		res, err := s.AdmitFork(t.Context(), pinned)
		if err != nil {
			t.Fatalf("admit pinned fork: %v", err)
		}
		hydrWantPending(t, s, "pinned fork admission", res.Sandbox.ID, &gen.ID)
	})
	t.Run("resume elsewhere", func(t *testing.T) {
		r := rsmSetup(t, 10)
		other := genComplete(t, r.s, r.own, genSandbox(t, r.s, r.own, db.StateReady).ID, time.Now())
		hydrForgeHydrated(t, r.s, r.sbx.ID, other.ID)
		acc, err := r.s.AcceptSandboxResumeElsewhere(t.Context(), r.params("node-b"))
		if err != nil {
			t.Fatalf("accept: %v", err)
		}
		if !acc.Sandbox.HydrationPending || acc.Sandbox.HydratedAt != nil {
			t.Fatalf("returned row pending=%v hydrated_at=%v", acc.Sandbox.HydrationPending, acc.Sandbox.HydratedAt)
		}
		hydrWantPending(t, r.s, "resume elsewhere", r.sbx.ID, &r.gen.ID)
	})
	t.Run("node loss", func(t *testing.T) {
		f := nlSetup(t)
		gen := f.nlGeneration(t, 10)
		other := genComplete(t, f.s, f.own, genSandbox(t, f.s, f.own, db.StateReady).ID, time.Now())
		hydrForgeHydrated(t, f.s, f.sbx.ID, other.ID)
		moved, _, err := f.s.MoveLostSandbox(t.Context(), f.params(t), db.NodeLossMove{
			ToNode: "node-b", GenerationID: gen.ID, ManifestKey: gen.ManifestKey,
		})
		if err != nil {
			t.Fatalf("move: %v", err)
		}
		if !moved.HydrationPending || moved.HydratedAt != nil {
			t.Fatalf("returned row pending=%v hydrated_at=%v", moved.HydrationPending, moved.HydratedAt)
		}
		hydrWantPending(t, f.s, "node-loss move", f.sbx.ID, &gen.ID)
	})
}

// TestHydrationReadyMoves: the provision READY move of a lazy restore keeps
// the sandbox pending with its source and writes no hydrated event; a
// Hydrated move records hydrated_at at the VM's time, clears pending and
// writes one event. A cross-node resume finalizes the same way; a same-node
// resume never changes the hydration state.
func TestHydrationReadyMoves(t *testing.T) {
	s, own := genStore(t)
	src := genSandbox(t, s, own, db.StateReady)
	gen := genComplete(t, s, own, src.ID, time.Now())
	ready := func(p db.TransitionParams) db.Sandbox {
		t.Helper()
		res := create(t, s, db.CreateSandboxParams{Owner: own, FromManifest: gen.ManifestKey, SourceGenerationID: &gen.ID})
		job := gcClaimFor(t, s, "hydr-worker", res.Sandbox.ID)
		p.SandboxID, p.Owner, p.ExpectedVersion = res.Sandbox.ID, own, res.Sandbox.Version
		p.FromStates, p.To = []db.SandboxState{db.StateProvisioning}, db.StateReady
		out, err := s.TransitionSandboxJob(t.Context(), job.ID, "hydr-worker", job.LeaseToken, p)
		if err != nil {
			t.Fatalf("transition: %v", err)
		}
		return out
	}

	lazy := ready(db.TransitionParams{Restored: true})
	hydrWantPending(t, s, "lazy READY", lazy.ID, &gen.ID)
	if !lazy.HydrationPending {
		t.Fatal("returned row not pending")
	}
	if n := hydrEvents(t, s, lazy.ID); n != 0 {
		t.Fatalf("hydrated events after a lazy READY = %d", n)
	}

	at := time.UnixMilli(time.Now().Add(-time.Minute).UnixMilli())
	eager := ready(db.TransitionParams{Restored: true, Hydrated: true, HydratedAt: at})
	st := hydrRead(t, s, eager.ID)
	if st.pending || st.hydrated == nil || !st.hydrated.Equal(at) || st.source == nil || *st.source != gen.ID {
		t.Fatalf("eager READY: %+v, want hydrated at %v from %s", st, at, gen.ID)
	}
	if n := hydrEvents(t, s, eager.ID); n != 1 {
		t.Fatalf("hydrated events after an eager READY = %d, want 1", n)
	}

	// Cross-node resume: lazy, then (another sandbox) hydrated at READY.
	for _, hydrated := range []bool{false, true} {
		r, admitted, job := rsmAdmitted(t)
		got, err := r.s.FinalizeSandboxResume(t.Context(), job.ID, "rsm-worker", job.LeaseToken, db.FinalizeResumeParams{
			Owner: r.own, SandboxID: admitted.ID, Generation: admitted.LifecycleGeneration, Version: admitted.Version,
			Hydrated: hydrated, HydratedAt: at,
		})
		if err != nil {
			t.Fatalf("finalize (hydrated=%v): %v", hydrated, err)
		}
		st := hydrRead(t, r.s, admitted.ID)
		switch {
		case st.source == nil || *st.source != r.gen.ID:
			t.Fatalf("hydrated=%v: restore source = %v, want %s", hydrated, st.source, r.gen.ID)
		case st.pending == hydrated || got.HydrationPending == hydrated:
			t.Fatalf("hydrated=%v: pending = %v", hydrated, st.pending)
		case hydrated && (st.hydrated == nil || !st.hydrated.Equal(at)), !hydrated && st.hydrated != nil:
			t.Fatalf("hydrated=%v: hydrated_at = %v", hydrated, st.hydrated)
		}
		want := int64(0)
		if hydrated {
			want = 1
		}
		if n := hydrEvents(t, r.s, admitted.ID); n != want {
			t.Fatalf("hydrated=%v: events = %d, want %d", hydrated, n, want)
		}
	}

	// A same-node resume of a pending sandbox stays pending even if the VM
	// says it is hydrated: only the watcher records it.
	same := rsmSetup(t, 10)
	genExec(t, same.s, `UPDATE sandboxes SET hydration_pending = true, hydrated_at = NULL,
		restore_source_generation_id = $2 WHERE id = $1`, same.sbx.ID, same.gen.ID)
	acc, err := same.s.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: same.own, SandboxID: same.sbx.ID})
	if err != nil {
		t.Fatal(err)
	}
	sjob := phase1ClaimKind(t, same.s, "rsm-worker", db.JobResume)
	if _, err := same.s.FinalizeSandboxResume(t.Context(), sjob.ID, "rsm-worker", sjob.LeaseToken, db.FinalizeResumeParams{
		Owner: same.own, SandboxID: same.sbx.ID, Generation: acc.Sandbox.LifecycleGeneration, Version: acc.Sandbox.Version,
		Hydrated: true, HydratedAt: at,
	}); err != nil {
		t.Fatal(err)
	}
	hydrWantPending(t, same.s, "same-node resume", same.sbx.ID, &same.gen.ID)
	if n := hydrEvents(t, same.s, same.sbx.ID); n != 0 {
		t.Fatalf("same-node resume wrote %d hydrated events", n)
	}
}

// TestMarkHydrated: HydrationCandidates lists ready-ish pending restores with
// their source manifest (not provisioning ones); MarkHydrated refuses a
// mismatched node, lifecycle generation or source, then records the VM's
// time with one event and no version bump, and is idempotent.
func TestMarkHydrated(t *testing.T) {
	s, own := genStore(t)
	src := genSandbox(t, s, own, db.StateReady)
	gen := genComplete(t, s, own, src.ID, time.Now())
	other := genComplete(t, s, own, genSandbox(t, s, own, db.StateReady).ID, time.Now())

	res := create(t, s, db.CreateSandboxParams{Owner: own, FromManifest: gen.ManifestKey, SourceGenerationID: &gen.ID})
	booting := create(t, s, db.CreateSandboxParams{Owner: own, FromManifest: gen.ManifestKey, SourceGenerationID: &gen.ID})
	job := gcClaimFor(t, s, "hydr-worker", res.Sandbox.ID)
	sbx, err := s.TransitionSandboxJob(t.Context(), job.ID, "hydr-worker", job.LeaseToken, db.TransitionParams{
		SandboxID: res.Sandbox.ID, Owner: own, FromStates: []db.SandboxState{db.StateProvisioning},
		ExpectedVersion: res.Sandbox.Version, To: db.StateReady, Restored: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	cands, err := s.HydrationCandidates(t.Context())
	if err != nil {
		t.Fatalf("candidates: %v", err)
	}
	want := db.HydrationCandidate{
		Owner: own, SandboxID: sbx.ID, NodeID: "node-a", LifecycleGeneration: sbx.LifecycleGeneration,
		SourceGenerationID: gen.ID, ManifestKey: gen.ManifestKey,
	}
	if !slices.Equal(cands, []db.HydrationCandidate{want}) {
		t.Fatalf("candidates = %+v, want only %+v (not the provisioning %s)", cands, want, booting.Sandbox.ID)
	}

	at := time.UnixMilli(time.Now().UnixMilli())
	p := db.MarkHydratedParams{
		Owner: own, SandboxID: sbx.ID, NodeID: "node-a", LifecycleGeneration: sbx.LifecycleGeneration,
		SourceGenerationID: gen.ID, HydratedAt: at,
	}
	for _, tc := range []struct {
		name   string
		mutate func(*db.MarkHydratedParams)
	}{
		{"other node", func(p *db.MarkHydratedParams) { p.NodeID = "node-b" }},
		{"other generation", func(p *db.MarkHydratedParams) { p.LifecycleGeneration++ }},
		{"other source", func(p *db.MarkHydratedParams) { p.SourceGenerationID = other.ID }},
		{"other owner", func(p *db.MarkHydratedParams) { p.Owner = owner(t, s) }},
	} {
		bad := p
		tc.mutate(&bad)
		marked, err := s.MarkHydrated(t.Context(), bad)
		if err != nil || marked {
			t.Fatalf("%s: marked=%v err=%v, want not marked", tc.name, marked, err)
		}
	}
	hydrWantPending(t, s, "after mismatched marks", sbx.ID, &gen.ID)

	marked, err := s.MarkHydrated(t.Context(), p)
	if err != nil || !marked {
		t.Fatalf("mark: marked=%v err=%v", marked, err)
	}
	got, err := s.Sandbox(t.Context(), own, sbx.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.HydrationPending || got.HydratedAt == nil || !got.HydratedAt.Equal(at) || got.Version != sbx.Version {
		t.Fatalf("after mark: pending=%v hydrated_at=%v version=%d, want hydrated at %v, version %d",
			got.HydrationPending, got.HydratedAt, got.Version, at, sbx.Version)
	}
	if n := hydrEvents(t, s, sbx.ID); n != 1 {
		t.Fatalf("hydrated events = %d, want 1", n)
	}
	if marked, err := s.MarkHydrated(t.Context(), p); err != nil || marked {
		t.Fatalf("second mark: marked=%v err=%v, want a no-op", marked, err)
	}
	if n := hydrEvents(t, s, sbx.ID); n != 1 {
		t.Fatalf("hydrated events after a repeat = %d, want 1", n)
	}
	if cands, err := s.HydrationCandidates(t.Context()); err != nil || len(cands) != 0 {
		t.Fatalf("candidates after mark = %+v, %v", cands, err)
	}
}

// TestGCLiveRestoreSourceWhilePending: rule 2 keeps a pending restore's
// source live even when the sandbox already has a newer completed generation
// of its own cut after hydrated_at (a forged hydrated_at: admission clears
// it, so only the pending clause can decide here). Once the restore is
// hydrated, a generation cut after hydrated_at releases the source.
func TestGCLiveRestoreSourceWhilePending(t *testing.T) {
	f := gcSetup(t)
	now := time.Now()
	cutoff := now.Add(-time.Hour)

	src := f.sandbox(t)
	srcGen := f.gen(t, src, 0, "completed", now.Add(-24*time.Hour))
	genExec(t, f.s, `UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, src.ID)

	restored := f.sandbox(t)
	genExec(t, f.s, `UPDATE sandboxes SET restore_source_generation_id = $2, hydrated_at = $3,
		hydration_pending = true WHERE id = $1`, restored.ID, srcGen.ID, now.Add(-time.Hour))
	own := f.gen(t, restored, 0, "completed", now.Add(-10*time.Minute))
	f.want(t, cutoff, "pending restore with a newer generation of its own", srcGen, own)

	genExec(t, f.s, `UPDATE sandboxes SET hydration_pending = false WHERE id = $1`, restored.ID)
	f.want(t, cutoff, "hydrated restore with a generation cut after hydrated_at", own)

	// A pending restore without hydrated_at (what admission writes) is live
	// whatever generations it has.
	genExec(t, f.s, `UPDATE sandboxes SET hydration_pending = true, hydrated_at = NULL WHERE id = $1`, restored.ID)
	f.want(t, cutoff, "pending restore, hydrated_at unset", srcGen, own)
}

// TestHydrationReadyKeepsAdmissionSource: a READY move whose job carries no
// source generation (a Phase 2a job still in flight across the upgrade)
// keeps the restore source admission recorded, both for a provision job and
// for a cross-node resume, so the pending row stays protected by the chunk
// collector.
func TestHydrationReadyKeepsAdmissionSource(t *testing.T) {
	s, own := genStore(t)
	src := genSandbox(t, s, own, db.StateReady)
	gen := genComplete(t, s, own, src.ID, time.Now())
	res := create(t, s, db.CreateSandboxParams{Owner: own, FromManifest: gen.ManifestKey, SourceGenerationID: &gen.ID})
	genExec(t, s, `UPDATE jobs SET source_generation_id = NULL WHERE sandbox_id = $1`, res.Sandbox.ID)
	job := gcClaimFor(t, s, "hydr-worker", res.Sandbox.ID)
	if job.SourceGenerationID != nil {
		t.Fatalf("provision job source = %v, want none", job.SourceGenerationID)
	}
	if _, err := s.TransitionSandboxJob(t.Context(), job.ID, "hydr-worker", job.LeaseToken, db.TransitionParams{
		SandboxID: res.Sandbox.ID, Owner: own, FromStates: []db.SandboxState{db.StateProvisioning},
		ExpectedVersion: res.Sandbox.Version, To: db.StateReady, Restored: true,
	}); err != nil {
		t.Fatalf("transition: %v", err)
	}
	hydrWantPending(t, s, "provision READY with a sourceless job", res.Sandbox.ID, &gen.ID)

	r, admitted, rjob := rsmAdmitted(t)
	genExec(t, r.s, `UPDATE jobs SET source_generation_id = NULL WHERE id = $1`, rjob.ID)
	if _, err := r.s.FinalizeSandboxResume(t.Context(), rjob.ID, "rsm-worker", rjob.LeaseToken, db.FinalizeResumeParams{
		Owner: r.own, SandboxID: admitted.ID, Generation: admitted.LifecycleGeneration, Version: admitted.Version,
	}); err != nil {
		t.Fatalf("finalize: %v", err)
	}
	hydrWantPending(t, r.s, "resume elsewhere READY with a sourceless job", admitted.ID, &r.gen.ID)
}

// hydrMigrationVersion is the goose version of the one embedded migration
// whose file name ends in suffix, parsed like phase2LatestMigration.
func hydrMigrationVersion(t *testing.T, suffix string) int64 {
	t.Helper()
	entries, err := os.ReadDir("migrations")
	if err != nil {
		t.Fatalf("read migrations: %v", err)
	}
	var found []int64
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), suffix) {
			continue
		}
		num, _, ok := strings.Cut(e.Name(), "_")
		if !ok {
			continue
		}
		v, err := strconv.ParseInt(num, 10, 64)
		if err != nil {
			continue
		}
		found = append(found, v)
	}
	if len(found) != 1 {
		t.Fatalf("migrations ending in %q: %v, want exactly one", suffix, found)
	}
	return found[0]
}

// TestHydrationMigrationDownUp: the hydration migration reverses (the
// column and its index are gone) and applies again (both are back).
func TestHydrationMigrationDownUp(t *testing.T) {
	s, _ := genStore(t)
	provider := phase1Provider(t, s)
	version := hydrMigrationVersion(t, "_phase2b_hydration.sql")
	column := `SELECT count(*) FROM information_schema.columns
		WHERE table_schema = current_schema() AND table_name = 'sandboxes'
		  AND column_name = 'hydration_pending'`
	index := `SELECT count(*) FROM pg_indexes
		WHERE schemaname = current_schema() AND indexname = 'sandboxes_hydration_pending_idx'`
	if _, err := provider.DownTo(t.Context(), version-1); err != nil {
		t.Fatalf("down: %v", err)
	}
	if n := count(t, s, column); n != 0 {
		t.Fatal("hydration_pending survived the down migration")
	}
	if n := count(t, s, index); n != 0 {
		t.Fatal("sandboxes_hydration_pending_idx survived the down migration")
	}
	if _, err := provider.Up(t.Context()); err != nil {
		t.Fatalf("up: %v", err)
	}
	if n := count(t, s, column); n != 1 {
		t.Fatalf("hydration_pending columns after up = %d, want 1", n)
	}
	if n := count(t, s, index); n != 1 {
		t.Fatalf("sandboxes_hydration_pending_idx after up = %d, want 1", n)
	}
}
