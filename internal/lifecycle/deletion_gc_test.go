package lifecycle_test

// The collector's deletion steps (P18) against PostgreSQL, the in-memory
// object store and fake nodes behind the gateway: the snapshots step's proof
// by a completed round, the caches step over every node, and the nodes'
// cache epochs. They skip unless BBRAFT_TEST_DATABASE_URL is set. Rounds are
// written as rows here; internal/gc proves what a round records.

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// delgcFixture is a sandbox on node-a with one completed generation whose
// manifest is stored, and the deletion of that generation.
type delgcFixture struct {
	own     uuid.UUID
	sandbox db.Sandbox
	gen     uuid.UUID
	key     string
	op      db.DeletionOperation
}

func delgcExec(t *testing.T, e *lifecycleEnv, sql string, args ...any) {
	t.Helper()
	if _, err := e.store.Pool().Exec(t.Context(), sql, args...); err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
}

// delgcSetup stores a generation and deletes it, with the collector's grace
// published as one second.
func delgcSetup(t *testing.T, e *lifecycleEnv, objects objstore.Store) delgcFixture {
	t.Helper()
	if err := e.store.GCPublishSettings(t.Context(), db.GCSettings{Grace: time.Second, Interval: time.Hour}); err != nil {
		t.Fatal(err)
	}
	own := e.owner(t)
	sbx := e.createSandbox(t, own, "node-a", 2).Sandbox
	key := snapformat.ManifestKey(sbx.ChainID.String(), 0)
	if err := objects.PutIfAbsent(t.Context(), key, bytes.NewReader([]byte("manifest")), 8); err != nil {
		t.Fatal(err)
	}
	gen := uuid.NewV7()
	delgcExec(t, e, `
		INSERT INTO snapshots (id, owner_id, sandbox_id, chain_id, generation, kind, status,
			manifest_key, node_id, image, disk_bytes, chunks, chunks_uploaded, bytes_uploaded,
			content_bytes, frozen, cut_at, started_at, completed_at, deadline_at)
		VALUES ($1, $2, $3, $4, 0, 'base', 'completed', $5, 'node-a', 'img', 4194304, 1, 1, 1, 1,
			true, now() - interval '1 hour', now() - interval '1 hour', now() - interval '1 hour',
			now() - interval '1 hour')`, gen, own, sbx.ID, sbx.ChainID, key)
	// The disk is not on a node: the collector's rule 6 does not hold it.
	delgcExec(t, e, `UPDATE sandboxes SET node_id = NULL, disk_node_id = NULL, state = 'archived' WHERE id = $1`, sbx.ID)
	op, err := e.store.AcceptSnapshotDeletion(t.Context(), own, gen, db.DeletionExplicit)
	if err != nil {
		t.Fatal(err)
	}
	return delgcFixture{own: own, sandbox: sbx, gen: gen, key: key, op: op}
}

// delgcRound writes a completed round row.
func delgcRound(t *testing.T, e *lifecycleEnv, startedAt, graceCut time.Time, lastEpoch int64) int64 {
	t.Helper()
	var id int64
	if err := e.store.Pool().QueryRow(t.Context(), `
		INSERT INTO gc_rounds (holder, status, started_at, grace_cut, ended_at, last_epoch)
		VALUES ('test', 'completed', $1, $2, $1, $3) RETURNING id`, startedAt, graceCut, lastEpoch).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

// delgcDBNow is the database's time.
func delgcDBNow(t *testing.T, e *lifecycleEnv) time.Time {
	t.Helper()
	var now time.Time
	if err := e.store.Pool().QueryRow(t.Context(), `SELECT now()`).Scan(&now); err != nil {
		t.Fatal(err)
	}
	return now
}

// delgcPass makes every step of the operation due and runs them once.
func delgcPass(t *testing.T, e *lifecycleEnv, w *lifecycle.Worker, opID string) {
	t.Helper()
	delrunDue(t, e, opID)
	delrunRun(t, w)
}

// TestSnapshotsStepNeedsRoundAfterGrace: the proof waits for the request
// plus the grace; a completed round that started before that, or whose grace
// cut is before the request, proves nothing (judged with the manifest already
// gone, so that only the round's times stand between the step and done); a
// manifest still stored after a proving round asks for a later one; once it
// is gone the step is done with the round's id, and the caches step follows.
// Mutation control: proving with a round that started after the request
// alone (not after not_before) finishes the step at the first round below.
func TestSnapshotsStepNeedsRoundAfterGrace(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	e.startNode(t, "node-a")
	objects := memstore.New()
	fx := delgcSetup(t, e, objects)
	w := e.worker(t, lifecycle.Options{ObjectStore: objects})

	delgcPass(t, e, w, fx.op.ID)
	st := delrunStep(t, e, fx.own, fx.op.ID, db.StepSnapshots)
	if st.Done || st.Wait != db.WaitTime || st.NotBefore == nil || st.NotBefore.Before(fx.op.RequestedAt.Add(time.Second)) {
		t.Fatalf("first run: %+v", st)
	}
	if c := delrunStep(t, e, fx.own, fx.op.ID, db.StepCaches); c.Done || c.Wait != db.WaitDependency {
		t.Fatalf("caches before snapshots: %+v", c)
	}
	notBefore := *st.NotBefore

	// The manifest is gone: from here only the rounds decide.
	if err := objects.Delete(t.Context(), fx.key); err != nil {
		t.Fatal(err)
	}
	// A round after the request but before not_before.
	delgcRound(t, e, fx.op.RequestedAt.Add(time.Millisecond), fx.op.RequestedAt, 0)
	time.Sleep(time.Until(notBefore) + 200*time.Millisecond)
	// A round after not_before whose grace cut is before the request.
	delgcRound(t, e, delgcDBNow(t, e), fx.op.RequestedAt.Add(-time.Hour), 0)
	delgcPass(t, e, w, fx.op.ID)
	if st := delrunStep(t, e, fx.own, fx.op.ID, db.StepSnapshots); st.Done {
		t.Fatalf("proved by a round that could not see the generation: %s", st.Evidence)
	}

	// A proving round, but the manifest is stored (again): no proof.
	if err := objects.PutIfAbsent(t.Context(), fx.key, bytes.NewReader([]byte("manifest")), 8); err != nil {
		t.Fatal(err)
	}
	delgcRound(t, e, delgcDBNow(t, e), delgcDBNow(t, e), 0)
	delgcPass(t, e, w, fx.op.ID)
	st = delrunStep(t, e, fx.own, fx.op.ID, db.StepSnapshots)
	if st.Done || st.Wait != db.WaitTime {
		t.Fatalf("done while the manifest is stored: %+v", st)
	}

	// The next round removed it.
	if err := objects.Delete(t.Context(), fx.key); err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Millisecond)
	proving := delgcRound(t, e, delgcDBNow(t, e), delgcDBNow(t, e), 0)
	delgcPass(t, e, w, fx.op.ID)
	ev := delrunEvidence(t, delrunStep(t, e, fx.own, fx.op.ID, db.StepSnapshots))
	if ev["roundId"] != float64(proving) || ev["generations"] != float64(1) || ev["manifestsAbsent"] != float64(1) {
		t.Fatalf("evidence %v, want round %d", ev, proving)
	}
	delgcPass(t, e, w, fx.op.ID)
	if ev := delrunEvidence(t, delrunStep(t, e, fx.own, fx.op.ID, db.StepCaches)); ev["nodes"] != float64(1) {
		t.Fatalf("caches evidence %v", ev)
	}
	op, err := e.store.DeletionOperation(t.Context(), fx.own, fx.op.ID)
	if err != nil || op.Status != db.DeletionCompleted {
		t.Fatalf("operation %+v %v", op, err)
	}
	for _, st := range delrunSteps(t, e, fx.own, fx.op.ID) {
		text := string(st.Evidence)
		for _, name := range []string{fx.sandbox.ID, fx.own.String(), fx.gen.String(), fx.key, "node-a"} {
			if strings.Contains(text, name) {
				t.Errorf("%s evidence %s names %q", st.Kind, text, name)
			}
		}
	}
}

// delgcHeadStore fails every Head with an error that is not "not found".
type delgcHeadStore struct{ objstore.Store }

func (delgcHeadStore) Head(context.Context, string) (objstore.Info, error) {
	return objstore.Info{}, errors.New("head: connection reset")
}

// TestSnapshotsStepHeadErrorIsNotAbsence: a Head that fails for another
// reason than a missing object is no proof. Mutation control: treating every
// Head error as absent finishes the step.
func TestSnapshotsStepHeadErrorIsNotAbsence(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	mem := memstore.New()
	fx := delgcSetup(t, e, mem)
	if err := mem.Delete(t.Context(), fx.key); err != nil {
		t.Fatal(err)
	}
	w := e.worker(t, lifecycle.Options{ObjectStore: delgcHeadStore{Store: mem}})
	delgcPass(t, e, w, fx.op.ID)
	st := delrunStep(t, e, fx.own, fx.op.ID, db.StepSnapshots)
	time.Sleep(time.Until(*st.NotBefore) + 200*time.Millisecond)
	delgcRound(t, e, delgcDBNow(t, e), delgcDBNow(t, e), 0)
	delgcPass(t, e, w, fx.op.ID)
	st = delrunStep(t, e, fx.own, fx.op.ID, db.StepSnapshots)
	if st.Done || st.Wait != db.WaitFailed || st.Evidence != nil {
		t.Fatalf("step after a failed Head: %+v", st)
	}
}

// TestSnapshotsStepWaitsForTheDisk: the generation the sandbox's own disk
// builds on waits as a dependency (stage removing, never blocked) while the
// disk is on a node.
func TestSnapshotsStepWaitsForTheDisk(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	objects := memstore.New()
	fx := delgcSetup(t, e, objects)
	delgcExec(t, e, `UPDATE sandboxes SET disk_node_id = 'node-a' WHERE id = $1`, fx.sandbox.ID)
	w := e.worker(t, lifecycle.Options{ObjectStore: objects})
	delgcPass(t, e, w, fx.op.ID)
	st := delrunStep(t, e, fx.own, fx.op.ID, db.StepSnapshots)
	time.Sleep(time.Until(*st.NotBefore) + 200*time.Millisecond)
	delgcPass(t, e, w, fx.op.ID)
	st = delrunStep(t, e, fx.own, fx.op.ID, db.StepSnapshots)
	if st.Done || st.Wait != db.WaitDependency {
		t.Fatalf("step while the disk holds the generation: %+v", st)
	}
	op, err := e.store.DeletionOperation(t.Context(), fx.own, fx.op.ID)
	if err != nil || op.Stage != db.StageRemoving || op.Status == db.DeletionBlocked {
		t.Fatalf("operation %+v %v", op, err)
	}
}

// delgcSnapshotsDone finishes the snapshots step of op with lastEpoch, as a
// runner would.
func delgcSnapshotsDone(t *testing.T, e *lifecycleEnv, opID string, lastEpoch int64) {
	t.Helper()
	key := db.DeletionStepKey{OperationID: opID, Kind: db.StepSnapshots}
	st, err := e.store.ClaimDeletionStepByKey(t.Context(), "test", time.Minute, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.store.SettleDeletionStep(t.Context(), key, st.Token, db.StepOutcome{
		Evidence: map[string]any{"objectStore": true, "lastEpoch": lastEpoch},
	}); err != nil {
		t.Fatal(err)
	}
}

// delgcEpochs stores epochs 1..n, each naming one hash, and sets last_epoch.
func delgcEpochs(t *testing.T, e *lifecycleEnv, n int) {
	t.Helper()
	round := delgcRound(t, e, delgcDBNow(t, e), delgcDBNow(t, e), int64(n))
	for i := 1; i <= n; i++ {
		h := snapformat.HashChunk([]byte{byte(i)})
		delgcExec(t, e, `INSERT INTO gc_epochs (epoch, round_id, hashes) VALUES ($1, $2, ARRAY[$3::bytea])`, i, round, h[:])
	}
	delgcExec(t, e, `UPDATE gc_state SET last_epoch = $1`, n)
}

// delgcNodeEpoch is what a fake node reports.
func delgcNodeEpoch(t *testing.T, n *lifecycleNode) uint64 {
	t.Helper()
	info, err := n.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	return info.GetCacheEpoch()
}

// TestCachesEveryNode: the caches step reads the nodes when it runs (one
// registered after the request included), syncs those behind, waits while
// one is away and for an old build, and counts forgotten nodes without
// asking them.
func TestCachesEveryNode(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	a := e.startNode(t, "node-a")
	e.registerNode(t, "node-off", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	e.registerNode(t, "node-gone", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	delgcExec(t, e, `UPDATE nodes SET forgotten_at = now(), last_seen_at = 'epoch' WHERE id = 'node-gone'`)
	own, _, op := delrunAccept(t, e)
	delgcEpochs(t, e, 3)
	delgcSnapshotsDone(t, e, op.ID, 3)
	// Registered after the request.
	e.registerNode(t, "node-late", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	late := e.startNode(t, "node-late")

	w := e.worker(t, lifecycle.Options{ObjectStore: memstore.New()})
	run := func() db.DeletionStep {
		t.Helper()
		delgcExec(t, e, `UPDATE deletion_steps SET next_attempt_at = now() WHERE operation_id = $1 AND step = 'caches'`, op.ID)
		delrunRun(t, w)
		return delrunStep(t, e, own, op.ID, db.StepCaches)
	}
	if st := run(); st.Done || st.Wait != db.WaitOffline {
		t.Fatalf("with a node away: %+v", st)
	}
	if delgcNodeEpoch(t, a) != 3 || delgcNodeEpoch(t, late) != 3 {
		t.Fatalf("linked nodes at %d and %d, want 3", delgcNodeEpoch(t, a), delgcNodeEpoch(t, late))
	}
	opNow, err := e.store.DeletionOperation(t.Context(), own, op.ID)
	if err != nil || opNow.Stage != db.StageRetrying {
		t.Fatalf("operation while a node is away: %+v %v", opNow, err)
	}

	// An old build without DropChunks: upgrade.
	delgcExec(t, e, `UPDATE nodes SET features = '{}' WHERE id = 'node-off'`)
	if st := run(); st.Done || st.Wait != db.WaitUpgrade {
		t.Fatalf("with an old build: %+v", st)
	}

	// The operator forgets it: done, counted.
	delgcExec(t, e, `UPDATE nodes SET forgotten_at = now(), last_seen_at = 'epoch' WHERE id = 'node-off'`)
	st := run()
	ev := delrunEvidence(t, st)
	if ev["requiredEpoch"] != float64(3) || ev["nodes"] != float64(2) || ev["forgotten"] != float64(2) {
		t.Fatalf("evidence %v", ev)
	}
}

// TestSyncNodeCache: a node behind gets one call per epoch; a node behind a
// pruned epoch, or that answers below what it was asked, drops everything;
// a node above the database moves the numbering above itself.
func TestSyncNodeCache(t *testing.T) {
	t.Run("epochs one by one", func(t *testing.T) {
		e := newLifecycleEnv(t)
		e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
		n := e.startNode(t, "node-a")
		delgcEpochs(t, e, 3)
		e.worker(t, lifecycle.Options{}).SyncNodeCaches(t.Context())
		if got := delgcNodeEpoch(t, n); got != 3 {
			t.Fatalf("node at %d, want 3", got)
		}
		if node, err := e.store.Node(t.Context(), "node-a"); err != nil || node.CacheEpoch != 3 {
			t.Fatalf("stored epoch %d %v", node.CacheEpoch, err)
		}
	})
	t.Run("pruned epoch", func(t *testing.T) {
		e := newLifecycleEnv(t)
		e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
		n := e.startNode(t, "node-a")
		delgcEpochs(t, e, 3)
		delgcExec(t, e, `DELETE FROM gc_epochs WHERE epoch = 1`)
		e.worker(t, lifecycle.Options{}).SyncNodeCaches(t.Context())
		if got := delgcNodeEpoch(t, n); got != 3 {
			t.Fatalf("node at %d, want 3 (all)", got)
		}
	})
	t.Run("node above the database", func(t *testing.T) {
		e := newLifecycleEnv(t)
		e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
		n := e.startNode(t, "node-a")
		// The node completed 5 under a database since restored to 2.
		if _, err := n.DropChunks(t.Context(), &nodev1.DropChunksRequest{Epoch: 5, All: true}); err != nil {
			t.Fatal(err)
		}
		delgcExec(t, e, `UPDATE nodes SET cache_epoch = 5 WHERE id = 'node-a'`)
		delgcEpochs(t, e, 2)
		e.worker(t, lifecycle.Options{}).SyncNodeCaches(t.Context())
		last, err := e.store.GCLastEpoch(t.Context())
		if err != nil || last != 6 {
			t.Fatalf("last epoch %d %v, want 6", last, err)
		}
		if got := delgcNodeEpoch(t, n); got != 6 {
			t.Fatalf("node at %d, want 6", got)
		}
	})
	t.Run("node behind its row", func(t *testing.T) {
		e := newLifecycleEnv(t)
		e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
		n := e.startNode(t, "node-a")
		delgcEpochs(t, e, 3)
		// The row says 1 while the node (a new data directory) is at 0:
		// epoch 2 is refused (answer 0) and the sync falls back to all.
		delgcExec(t, e, `UPDATE nodes SET cache_epoch = 1 WHERE id = 'node-a'`)
		e.worker(t, lifecycle.Options{}).SyncNodeCaches(t.Context())
		if got := delgcNodeEpoch(t, n); got != 3 {
			t.Fatalf("node at %d, want 3", got)
		}
	})
}

// TestEpochPrune: an epoch stays while a node that is not forgotten has not
// reported it, goes once every node has, and goes after seven days whatever
// the nodes say.
func TestEpochPrune(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	e.registerNode(t, "node-b", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	delgcEpochs(t, e, 3)
	delgcExec(t, e, `UPDATE nodes SET cache_epoch = 3 WHERE id = 'node-a'`)
	delgcExec(t, e, `UPDATE nodes SET cache_epoch = 1 WHERE id = 'node-b'`)
	n, err := e.store.GCPruneEpochs(t.Context(), 7*24*time.Hour)
	if err != nil || n != 1 {
		t.Fatalf("pruned %d %v, want epoch 1 only", n, err)
	}
	delgcExec(t, e, `UPDATE gc_epochs SET created_at = now() - interval '8 days' WHERE epoch = 2`)
	if n, err := e.store.GCPruneEpochs(t.Context(), 7*24*time.Hour); err != nil || n != 1 {
		t.Fatalf("pruned %d %v, want the old epoch 2", n, err)
	}
	if _, ok, err := e.store.GCEpochHashes(t.Context(), 3); err != nil || !ok {
		t.Fatalf("epoch 3 gone while node-b is behind: %v %v", ok, err)
	}
	delgcExec(t, e, `UPDATE nodes SET forgotten_at = now(), last_seen_at = 'epoch' WHERE id = 'node-b'`)
	if n, err := e.store.GCPruneEpochs(t.Context(), 7*24*time.Hour); err != nil || n != 1 {
		t.Fatalf("pruned %d %v after the laggard was forgotten", n, err)
	}
}

// TestStepsAfterSkippedOrFailedRound: skipped, failed and running rounds
// prove nothing; and a manifest deleted by a round that failed after its
// manifest batch (purged, no sweep recorded) needs a completed round that
// started after that, which is the one that sweeps its chunks. Mutation
// control: accepting any absent manifest finishes the step at the round
// that started before the purge.
func TestStepsAfterSkippedOrFailedRound(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	objects := memstore.New()
	fx := delgcSetup(t, e, objects)
	w := e.worker(t, lifecycle.Options{ObjectStore: objects})
	delgcPass(t, e, w, fx.op.ID)
	st := delrunStep(t, e, fx.own, fx.op.ID, db.StepSnapshots)
	time.Sleep(time.Until(*st.NotBefore) + 200*time.Millisecond)

	for _, status := range []string{"skipped", "failed", "running", "abandoned"} {
		now := delgcDBNow(t, e)
		var ended, kind any
		if status != "running" {
			ended = now
		}
		if status == "failed" {
			kind = "list"
		}
		delgcExec(t, e, `INSERT INTO gc_rounds (holder, status, started_at, grace_cut, ended_at, error_kind)
			VALUES ('test', $1, $2, $2, $3, $4)`, status, now, ended, kind)
	}
	delgcPass(t, e, w, fx.op.ID)
	if st := delrunStep(t, e, fx.own, fx.op.ID, db.StepSnapshots); st.Done {
		t.Fatalf("proved by a round that did not complete: %s", st.Evidence)
	}

	// A completed round starts; then a failed one deletes the manifest and
	// purges the row without sweeping the chunks.
	before := delgcRound(t, e, delgcDBNow(t, e), delgcDBNow(t, e), 0)
	time.Sleep(10 * time.Millisecond)
	if err := objects.Delete(t.Context(), fx.key); err != nil {
		t.Fatal(err)
	}
	delgcExec(t, e, `UPDATE snapshots SET purged_at = now() WHERE id = $1`, fx.gen)
	delgcPass(t, e, w, fx.op.ID)
	if st := delrunStep(t, e, fx.own, fx.op.ID, db.StepSnapshots); st.Done {
		t.Fatalf("proved by round %d, which started before the manifest went: %s", before, st.Evidence)
	}
	time.Sleep(10 * time.Millisecond)
	after := delgcRound(t, e, delgcDBNow(t, e), delgcDBNow(t, e), 0)
	delgcPass(t, e, w, fx.op.ID)
	if ev := delrunEvidence(t, delrunStep(t, e, fx.own, fx.op.ID, db.StepSnapshots)); ev["roundId"] != float64(after) {
		t.Fatalf("evidence %v, want round %d", ev, after)
	}
}
