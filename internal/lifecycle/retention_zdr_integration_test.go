package lifecycle_test

// Zero data retention in the stop and the sweep: PostgreSQL plus nodefake, like
// the generation tests. They skip unless BBRAFT_TEST_DATABASE_URL is set.

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
)

// zdrStaleStore is the worker's store with a sandbox retention read it can be
// told to get wrong: the setting the worker sees, which may differ from the
// database's by the time the stop finalizes.
type zdrStaleStore struct {
	lifecycle.Store
	seen atomic.Bool
}

func (s *zdrStaleStore) SandboxRetention(ctx context.Context, owner uuid.UUID, sandboxID string) (db.AccountRetention, error) {
	r, err := s.Store.SandboxRetention(ctx, owner, sandboxID)
	if err != nil {
		return r, err
	}
	if s.seen.Load() && r.ZDREnabledAt == nil {
		at := r
		now := time.Now()
		at.ZDREnabledAt = &now
		return at, nil
	}
	return r, nil
}

// TestZDRStopCutsNoGenerationAndDeletes: under zero data retention a stop saves
// nothing (no SnapshotVM call, nothing in the object store), and the sandbox is
// deleted when it finalizes, with a zdr operation.
func TestZDRStopCutsNoGenerationAndDeletes(t *testing.T) {
	e, n, mem := genSetup(t, true)
	own := e.owner(t)
	w := genWorker(t, e, e.store, mem, lifecycle.Options{})
	sbx := genCreate(t, e, w, own, nil)
	genRound(t, w) // generation 0 while it is off
	before, calls := mem.Len(), n.snapshotCalls()
	if _, err := e.store.SetRetention(t.Context(), own, db.RetentionZDR, true); err != nil {
		t.Fatal(err)
	}
	e.acceptStop(t, own, sbx.ID, false)
	if !mustProcess(t, w) {
		t.Fatal("stop job not claimed")
	}
	got := e.sandbox(t, own, sbx.ID)
	if got.State != db.StateArchived || got.DeletedAt == nil {
		t.Fatalf("sandbox after the stop: %s deleted %v, want archived and deleted", got.State, got.DeletedAt)
	}
	if c := e.count(t, `SELECT count(*) FROM deletion_operations WHERE target_id = $1 AND reason = 'zdr'`, sbx.ID); c != 1 {
		t.Fatalf("zdr deletion operations = %d, want 1", c)
	}
	if n.snapshotCalls() != calls {
		t.Fatalf("SnapshotVM called %d times under zero data retention", n.snapshotCalls()-calls)
	}
	if mem.Len() != before {
		t.Fatalf("object store grew from %d to %d objects", before, mem.Len())
	}
}

// zdrOrgSandbox makes an org and a ready sandbox in it, and turns zero data
// retention on for the person who made both.
func zdrOrgSandbox(t *testing.T, e *lifecycleEnv, w *lifecycle.Worker) (org, person uuid.UUID, sandboxID string) {
	t.Helper()
	person = e.owner(t)
	created, err := e.store.CreateOrg(t.Context(), person, "zdr-org")
	if err != nil {
		t.Fatal(err)
	}
	org = created.ID
	res, err := e.store.CreateSandbox(t.Context(), db.CreateSandboxParams{
		ID: ids.Sandbox(), Owner: org, CreatedBy: person, MachineType: "small", Name: "gen", NodeID: "node-a",
		Reserve: db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1}, MaxAttempts: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !mustProcess(t, w) {
		t.Fatal("provision job not claimed")
	}
	if _, err := e.store.SetRetention(t.Context(), person, db.RetentionZDR, true); err != nil {
		t.Fatal(err)
	}
	return org, person, res.Sandbox.ID
}

// TestZDROrgStopCutsNoGeneration: the worker reads the setting of the sandbox's
// creator, not of the org whose wallet it is in: a stop saves nothing.
func TestZDROrgStopCutsNoGeneration(t *testing.T) {
	e, n, mem := genSetup(t, true)
	w := genWorker(t, e, e.store, mem, lifecycle.Options{})
	org, _, id := zdrOrgSandbox(t, e, w)
	e.acceptStop(t, org, id, false)
	if !mustProcess(t, w) {
		t.Fatal("stop job not claimed")
	}
	if got := e.sandbox(t, org, id); got.DeletedAt == nil {
		t.Errorf("sandbox after the stop: %s, not deleted", got.State)
	}
	if n.snapshotCalls() != 0 || mem.Len() != 0 {
		t.Errorf("%d SnapshotVM calls, %d objects under the creator's zero data retention", n.snapshotCalls(), mem.Len())
	}
}

// TestZDROrgStopAfterTheCreatorLeft: the setting of a former member does not
// apply to the org's sandbox any more: a stop saves its disk and keeps it.
func TestZDROrgStopAfterTheCreatorLeft(t *testing.T) {
	e, n, mem := genSetup(t, true)
	w := genWorker(t, e, e.store, mem, lifecycle.Options{})
	org, person, id := zdrOrgSandbox(t, e, w)
	if _, err := e.store.Pool().Exec(t.Context(),
		`DELETE FROM org_members WHERE org_id = $1 AND account_id = $2`, org, person); err != nil {
		t.Fatal(err)
	}
	e.acceptStop(t, org, id, false)
	if !mustProcess(t, w) {
		t.Fatal("stop job not claimed")
	}
	if got := e.sandbox(t, org, id); got.State != db.StateArchived || got.DeletedAt != nil {
		t.Errorf("a former member's org sandbox after the stop: %s deleted %v, want archived and kept", got.State, got.DeletedAt)
	}
	if n.snapshotCalls() == 0 || mem.Len() == 0 {
		t.Errorf("%d SnapshotVM calls, %d objects: the stop saved nothing", n.snapshotCalls(), mem.Len())
	}
}

// TestZDRStopRetentionChangedRetries: the worker read zero data retention on and
// skipped the final generation, and it was off when the stop finalized: the
// finalization refuses, the stop does not fail, and the next attempt (reading it
// off) cuts the generation and archives the sandbox, kept.
func TestZDRStopRetentionChangedRetries(t *testing.T) {
	e, n, mem := genSetup(t, true)
	own := e.owner(t)
	store := &zdrStaleStore{Store: e.store}
	w := genWorker(t, e, store, mem, lifecycle.Options{})
	sbx := genCreate(t, e, w, own, nil)
	store.seen.Store(true) // the worker sees it on; the database says off
	op := e.acceptStop(t, own, sbx.ID, false)
	if !mustProcess(t, w) {
		t.Fatal("stop job not claimed")
	}
	if got := e.sandbox(t, own, sbx.ID); got.State != db.StateArchiving || got.DeletedAt != nil {
		t.Fatalf("sandbox after the refused finalization: %s deleted %v, want archiving", got.State, got.DeletedAt)
	}
	if st, err := e.store.StopOperation(t.Context(), own, sbx.ID, op.ID); err != nil || st.Status == db.StopCompleted {
		t.Fatalf("stop = %+v %v, want it still running", st, err)
	}
	store.seen.Store(false)
	waitFor(t, "the stop to archive", func() bool {
		if _, err := w.ProcessNext(t.Context()); err != nil {
			t.Fatal(err)
		}
		return e.sandbox(t, own, sbx.ID).State == db.StateArchived
	})
	if got := e.sandbox(t, own, sbx.ID); got.DeletedAt != nil {
		t.Fatal("deleted with zero data retention off")
	}
	if n.snapshotCalls() == 0 {
		t.Fatal("the retried stop cut no final generation")
	}
}

// TestReapZDRDeletesWhatEnablingLeft: the sweep of a reaper round deletes an
// archived sandbox of an account that has it on.
func TestReapZDRDeletesWhatEnablingLeft(t *testing.T) {
	e, _, mem := genSetup(t, true)
	own := e.owner(t)
	w := genWorker(t, e, e.store, mem, lifecycle.Options{})
	sbx := genCreate(t, e, w, own, nil)
	e.acceptStop(t, own, sbx.ID, false)
	if !mustProcess(t, w) {
		t.Fatal("stop job not claimed")
	}
	if _, err := e.store.SetRetention(t.Context(), own, db.RetentionZDR, true); err != nil {
		t.Fatal(err)
	}
	w.ReapOnce(t.Context())
	if got := e.sandbox(t, own, sbx.ID); got.DeletedAt == nil {
		t.Fatalf("the sweep left the archived sandbox: %s", got.State)
	}
	if c := e.count(t, `SELECT count(*) FROM deletion_operations WHERE target_id = $1 AND reason = 'zdr'`, sbx.ID); c != 1 {
		t.Fatalf("zdr deletion operations = %d, want 1", c)
	}
}

// TestZDRInternalStopCutsNothing: the server's own stop of a failed VM, which
// keeps the disk whatever happens, is deleted under zero data retention like
// any other, and cuts no generation.
func TestZDRInternalStopCutsNothing(t *testing.T) {
	e, n, mem := genSetup(t, true)
	own := e.owner(t)
	w := genWorker(t, e, e.store, mem, lifecycle.Options{})
	sbx := genCreate(t, e, w, own, nil)
	if _, err := e.store.SetRetention(t.Context(), own, db.RetentionZDR, true); err != nil {
		t.Fatal(err)
	}
	if _, _, err := e.store.AcceptInternalStop(t.Context(), db.InternalStopParams{
		Owner: own, SandboxID: sbx.ID, ExpectedVersion: sbx.Version, Reason: "vm_failed",
	}); err != nil {
		t.Fatal(err)
	}
	if !mustProcess(t, w) {
		t.Fatal("stop job not claimed")
	}
	if got := e.sandbox(t, own, sbx.ID); got.DeletedAt == nil {
		t.Fatalf("sandbox after the internal stop: %s, not deleted", got.State)
	}
	if n.snapshotCalls() != 0 || mem.Len() != 0 {
		t.Fatalf("%d SnapshotVM calls, %d objects under zero data retention", n.snapshotCalls(), mem.Len())
	}
}
