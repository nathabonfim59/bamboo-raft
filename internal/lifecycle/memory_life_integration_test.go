package lifecycle_test

// The memory step of a sandbox deletion (Phase 5 B9) against PostgreSQL and
// nodefake: skipped unless BBRAFT_TEST_DATABASE_URL is set. Helpers carry the
// memLife prefix.

import (
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// memLifeStepNames lists an operation's step kinds in the order the API shows.
func memLifeStepNames(t *testing.T, c *memoryDropCase, opID string) []string {
	t.Helper()
	steps, err := c.r.store.DeletionSteps(t.Context(), c.r.own, opID)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, st := range steps {
		out = append(out, string(st.Kind))
	}
	return out
}

// memLifeGCSetup publishes the collector's grace as one second and ends the
// writes of the sandbox's generations, before any pass of the deletion, so the
// snapshots step's not_before is a second after the request.
func memLifeGCSetup(t *testing.T, c *memoryDropCase) {
	t.Helper()
	e := c.r.lifecycleEnv
	if err := e.store.GCPublishSettings(t.Context(), db.GCSettings{Grace: time.Second, Interval: time.Hour}); err != nil {
		t.Fatal(err)
	}
	delgcExec(t, e, `UPDATE snapshots SET deadline_at = now() - interval '1 hour' WHERE sandbox_id = $1`, c.sandbox)
}

// memLifeGCProof plays the collector for the snapshots and caches steps: the
// sandbox's manifests go from the object store, and a completed round that
// started after the step's not_before follows (as delgcRound records one).
func memLifeGCProof(t *testing.T, c *memoryDropCase, opID string) {
	t.Helper()
	e := c.r.lifecycleEnv
	chain := c.r.sandbox(t, c.r.own, c.sandbox).ChainID.String()
	dir, _, _ := strings.CutLast(snapformat.ManifestKey(chain, 0), "/")
	var keys []string
	for info, err := range c.r.mem.List(t.Context(), dir+"/") {
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, info.Key)
	}
	if len(keys) == 0 {
		t.Fatal("no manifest stored for the sandbox: the snapshots step had nothing to wait for")
	}
	for _, key := range keys {
		if err := c.r.mem.Delete(t.Context(), key); err != nil {
			t.Fatal(err)
		}
	}
	st := delrunStep(t, e, c.r.own, opID, db.StepSnapshots)
	if st.NotBefore == nil {
		t.Fatalf("snapshots step has no not_before: %+v", st)
	}
	time.Sleep(time.Until(*st.NotBefore) + 200*time.Millisecond)
	now := delgcDBNow(t, e)
	delgcRound(t, e, now, now, 0)
}

// TestMemLifeDeleteWithRow: a sandbox with a kept snapshot is deleted. The
// memory step comes first in the list; the node step cannot be claimed while
// it is open; the step is done only when no row is left, with evidence that
// names a kind and no id or key; the node step still removes the VM, and with
// it the file.
func TestMemLifeDeleteWithRow(t *testing.T) {
	c := newMemoryDropCase(t)
	own, store := c.r.own, c.r.store
	op, _, err := store.AcceptSandboxDeletion(t.Context(), own, c.sandbox, db.DeletionExplicit)
	if err != nil {
		t.Fatal(err)
	}
	// The suspend left disk generations, so the snapshots and caches steps
	// need the collector's proof: a short grace and finished writes now, the
	// manifests and the round below.
	memLifeGCSetup(t, c)
	if names := memLifeStepNames(t, c, op.ID); len(names) < 2 || names[0] != "memory" || names[1] != "node" {
		t.Fatalf("steps %v: memory must come first, then node", names)
	}
	if _, ok, _ := store.MemoryOf(t.Context(), own, c.sandbox); !ok {
		t.Fatal("the row went before the step ran")
	}
	// The key goes first: with the memory step not due, the node step runs and
	// waits for it; the VM and the file stay.
	if _, err := store.Pool().Exec(t.Context(), `
		UPDATE deletion_steps SET next_attempt_at = now() + interval '1 hour'
		WHERE operation_id = $1 AND step = 'memory'`, op.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := c.r.w.RunDeletionSteps(t.Context()); err != nil {
		t.Fatal(err)
	}
	if st := delrunStep(t, c.r.lifecycleEnv, own, op.ID, db.StepNode); st.Done || st.Wait != db.WaitDependency {
		t.Fatalf("node step while the memory step is open: %+v", st)
	}
	if !c.held(t) {
		t.Fatal("the node dropped the file before the key was erased")
	}
	delrunDue(t, c.r.lifecycleEnv, op.ID)
	delrunRun(t, c.r.w)
	if mem := delrunStep(t, c.r.lifecycleEnv, own, op.ID, db.StepMemory); !mem.Done {
		t.Fatalf("memory step after a pass with it due: %+v", mem)
	}
	// The memory step's erase queued a drop job, and the records step waits
	// while a job of the sandbox other than its delete_vm is queued
	// (EraseSandboxRecords): run the jobs, as the server's workers do; a loop
	// of steps alone runs none.
	for mustProcess(t, c.r.w) {
	}
	memLifeGCProof(t, c, op.ID)
	done := lifeRunDeletion(t, c.r.lifecycleEnv, c.r.w, own, op.ID)
	if done.Status != db.DeletionCompleted {
		t.Fatalf("operation %+v", done)
	}
	if _, ok, _ := store.MemoryOf(t.Context(), own, c.sandbox); ok {
		t.Fatal("the row is still there after the deletion")
	}
	mem := delrunStep(t, c.r.lifecycleEnv, own, op.ID, db.StepMemory)
	node := delrunStep(t, c.r.lifecycleEnv, own, op.ID, db.StepNode)
	ev := delrunEvidence(t, mem)
	if ev["kind"] != "memory" || len(ev) != 2 { // kind and the database's "at"
		t.Fatalf("memory evidence %v", ev)
	}
	for _, secret := range []string{c.memoryID, "key", "sealed"} {
		if strings.Contains(strings.ToLower(string(mem.Evidence)), secret) {
			t.Errorf("evidence shows %q: %s", secret, mem.Evidence)
		}
	}
	if mem.DoneAt == nil || node.DoneAt == nil || mem.DoneAt.After(*node.DoneAt) {
		t.Fatalf("memory done at %v, node at %v: the key must go first", mem.DoneAt, node.DoneAt)
	}
	if c.held(t) {
		t.Fatal("the node still holds the snapshot after the deletion")
	}
}

// TestMemLifeDeleteWithoutRow: a sandbox that never kept memory finishes the
// step at once, with the same evidence, and the deletion completes.
func TestMemLifeDeleteWithoutRow(t *testing.T) {
	r := newRsmEnv(t, "node-a")
	sbx := r.bootWithNote(t, "node-a", "memory life without row")
	op, _, err := r.store.AcceptSandboxDeletion(t.Context(), r.own, sbx.ID, db.DeletionExplicit)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := r.w.RunDeletionSteps(t.Context()); err != nil || n == 0 {
		t.Fatalf("one pass ran %d steps (%v)", n, err)
	}
	mem := delrunStep(t, r.lifecycleEnv, r.own, op.ID, db.StepMemory)
	if !mem.Done || delrunEvidence(t, mem)["kind"] != "memory" {
		t.Fatalf("memory step after one pass: %+v", mem)
	}
	lifeRunDeletion(t, r.lifecycleEnv, r.w, r.own, op.ID)
}
