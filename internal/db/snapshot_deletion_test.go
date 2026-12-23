package db_test

// Snapshot deletions (P18): acceptance, hiding, the collector's steps on
// every deletion, and migration 00033. They need BBRAFT_TEST_DATABASE_URL.
// After a Down, refused or not, only plain SQL runs until the next Up.

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// snapdelGeneration inserts a completed generation of sbx at number, cut
// at the given age.
func snapdelGeneration(t *testing.T, s *db.Store, sbx db.Sandbox, number int, age time.Duration) uuid.UUID {
	t.Helper()
	id := uuid.NewV7()
	kind := "incremental"
	if number == 0 {
		kind = "base"
	}
	if _, err := s.Pool().Exec(t.Context(), `
		INSERT INTO snapshots (id, owner_id, sandbox_id, chain_id, generation, kind, status,
			manifest_key, node_id, image, disk_bytes, chunks, chunks_uploaded, bytes_uploaded,
			content_bytes, frozen, cut_at, started_at, completed_at, deadline_at)
		VALUES ($1, $2, $3, $4::uuid, $5::int, $6, 'completed',
			'manifests/' || $4::uuid::text || '/' || $5::int::text || '.json.zst',
			'node-a', 'img', 4194304, 1, 1, 1, 1, true,
			now() - $7 * interval '1 second', now() - $7 * interval '1 second',
			now() - $7 * interval '1 second', now() - $7 * interval '1 second')`,
		id, sbx.OwnerID, sbx.ID, sbx.ChainID, number, kind, int64(age.Seconds())); err != nil {
		t.Fatalf("generation: %v", err)
	}
	return id
}

// snapdelVisible lists the ids of a sandbox's listed generations.
func snapdelVisible(t *testing.T, s *db.Store, sbx db.Sandbox) []uuid.UUID {
	t.Helper()
	gens, _, err := s.ListGenerations(t.Context(), db.GenerationListQuery{Owner: sbx.OwnerID, SandboxID: sbx.ID, Limit: 200})
	if err != nil {
		t.Fatal(err)
	}
	var out []uuid.UUID
	for _, g := range gens {
		out = append(out, g.ID)
	}
	return out
}

// TestAcceptSnapshotDeletion: an accepted deletion hides the generation from
// lists and the latest at once, clears the good generation that names it,
// adds the snapshots and caches steps, and answers the same operation when
// repeated. Unknown, foreign and purged generations are not found.
func TestAcceptSnapshotDeletion(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 40})
	own := owner(t, s)
	sbx := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	g0 := snapdelGeneration(t, s, sbx, 0, 2*time.Hour)
	g1 := snapdelGeneration(t, s, sbx, 1, time.Hour)
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET good_generation_id = $2 WHERE id = $1`, sbx.ID, g1); err != nil {
		t.Fatal(err)
	}

	op, err := s.AcceptSnapshotDeletion(t.Context(), own, g1, db.DeletionExplicit)
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	if op.Kind != db.DeletionSnapshot || op.TargetID != g1.String() || op.Status != db.DeletionPending || op.ExpectedBy == nil {
		t.Fatalf("operation %+v", op)
	}
	if got := snapdelVisible(t, s, sbx); !slices.Equal(got, []uuid.UUID{g0}) {
		t.Fatalf("listed %v, want only %v", got, g0)
	}
	if latest, ok, err := s.LatestVisibleGeneration(t.Context(), own, sbx.ID); err != nil || !ok || latest.ID != g0 {
		t.Fatalf("latest visible %v %v %v, want %v", latest.ID, ok, err, g0)
	}
	// A restore never falls back past a hidden newest generation.
	if _, ok, err := s.LatestGeneration(t.Context(), own, sbx.ID); !errors.Is(err, db.ErrNewestSnapshotDeleted) || ok {
		t.Fatalf("restore source while the newest is hidden: ok %v, %v", ok, err)
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE id = $1 AND good_generation_id IS NULL`, sbx.ID); n != 1 {
		t.Fatal("the good generation still names the deleted one")
	}
	var kinds []string
	for _, st := range delstepsList(t, s, own, op.ID) {
		kinds = append(kinds, string(st.Kind))
		if st.Done || st.ExpectedBy == nil {
			t.Errorf("step %+v", st)
		}
	}
	slices.Sort(kinds)
	if !slices.Equal(kinds, []string{"caches", "snapshots"}) {
		t.Fatalf("steps %v", kinds)
	}

	again, err := s.AcceptSnapshotDeletion(t.Context(), own, g1, db.DeletionExplicit)
	if err != nil || again.ID != op.ID {
		t.Fatalf("repeat: %+v %v, want operation %s", again, err, op.ID)
	}
	if n := count(t, s, `SELECT count(*) FROM deletion_operations WHERE kind = 'snapshot'`); n != 1 {
		t.Fatalf("%d snapshot operations after a repeat", n)
	}

	if _, err := s.AcceptSnapshotDeletion(t.Context(), owner(t, s), g0, db.DeletionExplicit); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("foreign: %v", err)
	}
	if _, err := s.AcceptSnapshotDeletion(t.Context(), own, uuid.NewV7(), db.DeletionExplicit); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("unknown: %v", err)
	}
	if _, err := s.Pool().Exec(t.Context(), `UPDATE snapshots SET purged_at = now() WHERE id = $1`, g0); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AcceptSnapshotDeletion(t.Context(), own, g0, db.DeletionExplicit); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("purged: %v", err)
	}
}

// TestAcceptSandboxSnapshotsDeletion: one operation per visible snapshot,
// none for one deleted before; the sandbox stays; a sandbox without
// snapshots answers an empty list and a deleted one is not found.
func TestAcceptSandboxSnapshotsDeletion(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 40})
	own := owner(t, s)
	sbx := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	var gens []uuid.UUID
	for i := range 3 {
		gens = append(gens, snapdelGeneration(t, s, sbx, i, time.Duration(3-i)*time.Hour))
	}
	first, err := s.AcceptSnapshotDeletion(t.Context(), own, gens[0], db.DeletionExplicit)
	if err != nil {
		t.Fatal(err)
	}
	ops, err := s.AcceptSandboxSnapshotsDeletion(t.Context(), own, sbx.ID, db.DeletionExplicit)
	if err != nil {
		t.Fatalf("accept all: %v", err)
	}
	var targets []string
	for _, op := range ops {
		if op.ID == first.ID {
			t.Fatal("a snapshot deleted before got a second operation")
		}
		targets = append(targets, op.TargetID)
	}
	if want := []string{gens[2].String(), gens[1].String()}; !slices.Equal(targets, want) {
		t.Fatalf("targets %v, want newest first %v", targets, want)
	}
	if got := snapdelVisible(t, s, sbx); len(got) != 0 {
		t.Fatalf("still listed: %v", got)
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE id = $1 AND deleted_at IS NULL`, sbx.ID); n != 1 {
		t.Fatal("the sandbox went with its snapshots")
	}
	empty, err := s.AcceptSandboxSnapshotsDeletion(t.Context(), own, sbx.ID, db.DeletionExplicit)
	if err != nil || len(empty) != 0 {
		t.Fatalf("again: %v %v", empty, err)
	}
	gone := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	acceptDelete(t, s, own, gone.ID)
	if _, err := s.AcceptSandboxSnapshotsDeletion(t.Context(), own, gone.ID, db.DeletionExplicit); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("deleted sandbox: %v", err)
	}
}

// TestSandboxDeletionHasCollectorSteps: every sandbox deletion carries the
// snapshots and caches steps beside P17's.
func TestSandboxDeletionHasCollectorSteps(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 40})
	own := owner(t, s)
	op := acceptDelete(t, s, own, create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox.ID)
	var got []string
	for _, st := range delstepsList(t, s, own, op.ID) {
		got = append(got, string(st.Kind))
	}
	slices.Sort(got)
	if want := []string{"caches", "memory", "node", "output", "records", "snapshots"}; !slices.Equal(got, want) {
		t.Fatalf("steps %v, want %v", got, want)
	}
}

// --- migration 00033 ----------------------------------------------------------

// gcmigVersion is the version of the GC proof migration.
func gcmigVersion(t *testing.T) int64 {
	t.Helper()
	return hydrMigrationVersion(t, "_phase4_gc_proof.sql")
}

// gcmigDown rolls back the GC proof migration only.
func gcmigDown(t *testing.T, s *db.Store) error {
	t.Helper()
	_, err := phase1Provider(t, s).DownTo(t.Context(), gcmigVersion(t)-1)
	return err
}

// gcmigSchemaObjects counts what the migration adds, in plain SQL.
func gcmigSchemaObjects(t *testing.T, s *db.Store) int64 {
	t.Helper()
	return count(t, s, `
		SELECT (SELECT count(*) FROM information_schema.tables WHERE table_schema = current_schema()
		          AND table_name IN ('gc_rounds', 'gc_epochs', 'gc_generation_sweeps'))
		     + (SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema()
		          AND (table_name, column_name) IN (('snapshots', 'deleted_at'), ('snapshots', 'deletion_operation_id'),
		              ('gc_state', 'last_epoch'), ('gc_state', 'grace_seconds'), ('gc_state', 'interval_seconds'),
		              ('nodes', 'cache_epoch'), ('nodes', 'cache_epoch_at')))`)
}

const gcmigObjects = 10

func TestGCProofMigrationUpDownUp(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 40})
	if n := gcmigSchemaObjects(t, s); n != gcmigObjects {
		t.Fatalf("%d schema objects before the down, want %d", n, gcmigObjects)
	}
	if err := gcmigDown(t, s); err != nil {
		t.Fatalf("down: %v", err)
	}
	if version := phase1SchemaVersion(t, s); version != gcmigVersion(t)-1 {
		t.Fatalf("schema version after down: %d", version)
	}
	if n := gcmigSchemaObjects(t, s); n != 0 {
		t.Fatalf("%d schema objects survived the down", n)
	}
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
	if n := gcmigSchemaObjects(t, s); n != gcmigObjects {
		t.Fatalf("%d schema objects after the up", n)
	}
}

// TestGCProofMigrationDownRefusal: a hidden generation whose data is not
// purged yet makes the Down refuse and leave everything as it was; once it
// is purged the Down runs.
func TestGCProofMigrationDownRefusal(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 40})
	own := owner(t, s)
	sbx := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	g := snapdelGeneration(t, s, sbx, 0, time.Hour)
	if _, err := s.AcceptSnapshotDeletion(t.Context(), own, g, db.DeletionExplicit); err != nil {
		t.Fatal(err)
	}
	err := gcmigDown(t, s)
	if err == nil || !strings.Contains(err.Error(), "deleted snapshots are not purged yet") {
		t.Fatalf("rollback: %v", err)
	}
	if version := phase1SchemaVersion(t, s); version != gcmigVersion(t) {
		t.Fatalf("schema version after a refused rollback: %d", version)
	}
	if gcmigSchemaObjects(t, s) != gcmigObjects ||
		count(t, s, `SELECT count(*) FROM snapshots WHERE id = $1 AND deleted_at IS NOT NULL`, g) != 1 {
		t.Fatal("the refused rollback changed the schema or the rows")
	}
	if _, err := s.Pool().Exec(t.Context(), `UPDATE snapshots SET purged_at = now() WHERE id = $1`, g); err != nil {
		t.Fatal(err)
	}
	if err := gcmigDown(t, s); err != nil {
		t.Fatalf("rollback after the purge: %v", err)
	}
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up after the down: %v", err)
	}
}

// TestGCProofMigrationUpgradePopulated: a database at version 23 with an
// open sandbox deletion upgrades with snapshots and caches steps for it,
// none for the finished one, and nothing lost.
func TestGCProofMigrationUpgradePopulated(t *testing.T) {
	s := dbtestOpen(t)
	fx := populate00023(t, s)
	_, opID := delmigPendingDeletion00023(t, s, fx)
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
	for _, kind := range []db.DeletionStepKind{db.StepSnapshots, db.StepCaches} {
		st := delstepsStep(t, s, fx.ownerA, opID, kind, "")
		if st.Done || st.ExpectedBy == nil {
			t.Errorf("backfilled %s step %+v", kind, st)
		}
	}
	if n := count(t, s, `SELECT count(*) FROM deletion_steps WHERE operation_id = $1`, fx.deletionID); n != 0 {
		t.Errorf("the finished deletion got %d steps", n)
	}
	if n := count(t, s, `SELECT count(*) FROM snapshots WHERE deleted_at IS NOT NULL`); n != 0 {
		t.Errorf("%d generations hidden by the upgrade", n)
	}
	fx.verifyThroughStore(t, s)
}

// TestResumeNewestHidden (decision 10): the owner deletes the newest
// snapshot of a stopped sandbox. With its disk on the node it resumes from
// the disk, and disk pressure never evicts that disk (it is the only copy);
// the latest-generation read answers ErrNewestSnapshotDeleted, which is
// snapshot_data_expired for a resume or fork without the disk, never an older
// snapshot. Mutation control: answering ok=false without the error (the
// previous behaviour) turns the read red, and resume_failed is what a resume
// without disk then answers.
func TestResumeNewestHidden(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	node(t, s, "node-a", db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100})
	sbx, op := dpStopped(t, s, own, "node-a")
	genComplete(t, s, own, sbx.ID, op.RequestedAt.Add(-time.Hour))
	newest := genComplete(t, s, own, sbx.ID, op.RequestedAt.Add(time.Second))
	if cands, err := s.DiskPressureCandidates(t.Context(), "node-a", 10); err != nil || len(cands) != 1 {
		t.Fatalf("fixture: candidates %d %v, want the stopped sandbox", len(cands), err)
	}
	if _, err := s.AcceptSnapshotDeletion(t.Context(), own, newest.ID, db.DeletionExplicit); err != nil {
		t.Fatal(err)
	}

	_, ok, err := s.LatestGeneration(t.Context(), own, sbx.ID)
	if ok || !errors.Is(err, db.ErrNewestSnapshotDeleted) || !errors.Is(err, db.ErrSnapshotDataExpired) {
		t.Fatalf("latest with the newest deleted: ok %v, %v", ok, err)
	}
	if cands, err := s.DiskPressureCandidates(t.Context(), "node-a", 10); err != nil || len(cands) != 0 {
		t.Fatalf("candidates %d %v: the only copy is offered for eviction", len(cands), err)
	}
	cur, err := s.Sandbox(t.Context(), own, sbx.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.EvictSandboxDisk(t.Context(), db.DiskPressureParams{
		Owner: own, SandboxID: sbx.ID, Node: "node-a", Version: cur.Version,
	}); !errors.Is(err, db.ErrNoRestorableData) {
		t.Fatalf("evict the only copy: %v", err)
	}
	// The disk is on its node: the resume is the disk's.
	if _, err := s.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: own, SandboxID: sbx.ID}); err != nil {
		t.Fatalf("resume from the disk: %v", err)
	}
}

// TestCreateFromDeletedSnapshot (review Q1): a create that restores a
// generation by id is refused once its owner deleted it, and nothing is
// admitted, even when a saved snapshot of it exists; that saved snapshot
// still restores, by name and through a share code, because it keeps its
// data. Mutation control: without the deleted_at filter in
// lockGenerationSourceTx the first create is admitted; with the saved
// snapshot's exception not tied to the create's source, the create by id of
// the saved generation is admitted.
func TestCreateFromDeletedSnapshot(t *testing.T) {
	s, own := genStore(t)
	sbx := genSandbox(t, s, own, db.StateReady)
	gen := genComplete(t, s, own, sbx.ID, time.Now().UTC())
	if _, err := s.AcceptSnapshotDeletion(t.Context(), own, gen.ID, db.DeletionExplicit); err != nil {
		t.Fatal(err)
	}
	before := count(t, s, `SELECT count(*) FROM sandboxes`)
	_, err := s.CreateSandbox(t.Context(), db.CreateSandboxParams{
		ID: "bx_" + strings.Repeat("d", 8), Owner: own, NodeID: "node-a", Reserve: commandCopyReserve,
		FromManifest: gen.ManifestKey, SourceGenerationID: &gen.ID,
	})
	if !errors.Is(err, db.ErrSnapshotNotFound) {
		t.Fatalf("create from a deleted snapshot: %v", err)
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes`); n != before {
		t.Fatalf("%d sandboxes admitted", n-before)
	}

	_, _, savedGen := shareGenerationSnapshot(t, s, own)
	if _, err := s.AcceptSnapshotDeletion(t.Context(), own, savedGen.ID, db.DeletionExplicit); err != nil {
		t.Fatal(err)
	}
	// Named by its id, the saved generation is still the deleted snapshot.
	before = count(t, s, `SELECT count(*) FROM sandboxes`)
	_, err = s.CreateSandbox(t.Context(), db.CreateSandboxParams{
		ID: "bx_" + strings.Repeat("e", 8), Owner: own, NodeID: "node-a", Reserve: commandCopyReserve,
		FromManifest: savedGen.ManifestKey, SourceGenerationID: &savedGen.ID,
	})
	if !errors.Is(err, db.ErrSnapshotNotFound) {
		t.Fatalf("create by id from a deleted snapshot that is saved: %v", err)
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes`); n != before {
		t.Fatalf("%d sandboxes admitted from the deleted snapshot's id", n-before)
	}
	source, err := s.SnapshotRestoreSource(t.Context(), own, "web")
	if err != nil {
		t.Fatalf("resolve the saved snapshot: %v", err)
	}
	create(t, s, db.CreateSandboxParams{
		Owner: own, Reserve: commandCopyReserve,
		FromManifest: source.ManifestKey, SourceGenerationID: source.GenerationID, SavedSnapshotID: &source.RowID,
	})
	_, code, err := s.CreateSnapshotShare(t.Context(), own, "web")
	if err != nil {
		t.Fatalf("create share: %v", err)
	}
	shared, err := s.SnapshotShareSource(t.Context(), code)
	if err != nil {
		t.Fatalf("resolve share: %v", err)
	}
	create(t, s, db.CreateSandboxParams{
		Owner: owner(t, s), Reserve: commandCopyReserve,
		FromManifest: shared.ManifestKey, SourceGenerationID: shared.GenerationID, ShareID: shared.ShareID,
	})
}
