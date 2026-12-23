package gc_test

// The deletion proof's side of the collector against PostgreSQL and the
// in-memory object store: round records, epochs, what a round finds in a
// deleted generation, and the liveness of hidden generations (rule 6). They
// skip unless BBRAFT_TEST_DATABASE_URL is set.

import (
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/gc"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// hide accepts the deletion of one generation through the store.
func (e *dbEnv) hide(g db.Generation) db.DeletionOperation {
	e.t.Helper()
	op, err := e.s.AcceptSnapshotDeletion(e.t.Context(), e.own, g.ID, db.DeletionExplicit)
	if err != nil {
		e.t.Fatalf("delete snapshot: %v", err)
	}
	return op
}

// lastRound returns the newest round record.
func (e *dbEnv) lastRound() db.GCRound {
	e.t.Helper()
	var id int64
	if err := e.s.Pool().QueryRow(e.t.Context(), `SELECT max(id) FROM gc_rounds`).Scan(&id); err != nil {
		e.t.Fatal(err)
	}
	r, err := e.s.GCRoundByID(e.t.Context(), id)
	if err != nil {
		e.t.Fatal(err)
	}
	return r
}

// epochs returns every stored epoch's hash count, by number.
func (e *dbEnv) epochs() map[int64]int {
	e.t.Helper()
	rows, err := e.s.Pool().Query(e.t.Context(), `SELECT epoch, cardinality(hashes) FROM gc_epochs ORDER BY epoch`)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	out := map[int64]int{}
	for rows.Next() {
		var epoch int64
		var n int
		if err := rows.Scan(&epoch, &n); err != nil {
			e.t.Fatal(err)
		}
		out[epoch] = n
	}
	return out
}

// TestRoundRowsInDatabase: a round records completed with its last epoch; a
// round under a held fence records skipped; a row a dead process left
// running is abandoned after the bound, and no proof is ever found in a
// round that did not complete.
func TestRoundRowsInDatabase(t *testing.T) {
	e := newDBEnv(t)
	ctx := t.Context()
	e.chunk("orphan")
	sum := e.round()
	r := e.lastRound()
	if r.ID != sum.RoundID || r.Status != db.GCRoundCompleted || r.LastEpoch == nil || *r.LastEpoch != 1 || r.EndedAt == nil {
		t.Fatalf("completed round %+v (summary %+v)", r, sum)
	}

	if ok, err := e.s.GCBeginSweep(ctx, time.Hour); err != nil || !ok {
		t.Fatalf("hold the fence: %v %v", ok, err)
	}
	e.chunk("orphan 2")
	e.age(48 * time.Hour)
	if sum, err := e.collector(nil, nil).Round(ctx); err != nil || !sum.Skipped {
		t.Fatalf("round under a held fence: %+v %v", sum, err)
	}
	if r := e.lastRound(); r.Status != db.GCRoundSkipped || r.LastEpoch != nil {
		t.Fatalf("skipped round %+v", r)
	}
	if err := e.s.GCEndSweep(ctx); err != nil {
		t.Fatal(err)
	}

	dead, err := e.s.GCStartRound(ctx, "dead", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	e.exec(`UPDATE gc_rounds SET started_at = now() - interval '2 days' WHERE id = $1`, dead.ID)
	if n, err := e.s.GCAbandonRounds(ctx, 24*time.Hour); err != nil || n != 1 {
		t.Fatalf("abandon: %d %v", n, err)
	}
	if r, err := e.s.GCRoundByID(ctx, dead.ID); err != nil || r.Status != db.GCRoundAbandoned {
		t.Fatalf("dead round %+v %v", r, err)
	}
	// Only the completed round proves anything.
	got, err := e.s.GCProvingRound(ctx, time.Now().Add(-72*time.Hour), time.Now().Add(-72*time.Hour))
	if err != nil || got.ID != sum.RoundID {
		t.Fatalf("proving round %+v %v, want %d", got, err, sum.RoundID)
	}
}

// TestEpochsPerBatchInDatabase: batch 2 with 5 dead chunks issues three
// contiguous epochs of at most two hashes each, and every deleted chunk is
// in one of them.
func TestEpochsPerBatchInDatabase(t *testing.T) {
	e := newDBEnv(t)
	for i := range 5 {
		e.chunk(fmt.Sprintf("orphan %d", i))
	}
	e.age(48 * time.Hour)
	sum, err := e.collector(nil, func(o *gc.Options) { o.Batch = 2 }).Round(t.Context())
	if err != nil || sum.ChunksDeleted != 5 {
		t.Fatalf("round %+v %v", sum, err)
	}
	got := e.epochs()
	if !maps.Equal(got, map[int64]int{1: 2, 2: 2, 3: 1}) || sum.LastEpoch != 3 {
		t.Fatalf("epochs %v, last %d", got, sum.LastEpoch)
	}
	if last, err := e.s.GCLastEpoch(t.Context()); err != nil || last != 3 {
		t.Fatalf("last epoch %d %v", last, err)
	}
}

// TestEpochAboveRestoredDatabase: a node reporting an epoch above what the
// database issued (a restored database) moves the numbering above it.
// Mutation control: taking last_epoch + 1 without GREATEST over the nodes
// issues 11.
func TestEpochAboveRestoredDatabase(t *testing.T) {
	e := newDBEnv(t)
	e.exec(`UPDATE gc_state SET last_epoch = 10`)
	e.exec(`UPDATE nodes SET cache_epoch = 50 WHERE id = 'node-a'`)
	e.chunk("orphan")
	sum := e.round()
	if sum.LastEpoch != 51 {
		t.Fatalf("epoch %d after a node at 50, want 51", sum.LastEpoch)
	}
	if hashes, ok, err := e.s.GCEpochHashes(t.Context(), 51); err != nil || !ok || len(hashes) != 1 {
		t.Fatalf("epoch 51: %d hashes %v %v", len(hashes), ok, err)
	}
}

// TestGenerationSweepStats: a hidden generation whose manifest names five
// chunks, three of them shared with the live newer generation, records
// chunks 5, shared 3 when the round deletes its manifest.
func TestGenerationSweepStats(t *testing.T) {
	e := newDBEnv(t)
	sbx := e.sandbox()
	var chunks []snapformat.Hash
	for i := range 5 {
		chunks = append(chunks, e.chunk(fmt.Sprintf("c%d", i)))
	}
	old := e.completed(sbx, 0, time.Now().Add(-2*time.Hour), chunks...)
	e.completed(sbx, 1, time.Now().Add(-time.Hour), chunks[:3]...)
	e.hide(old)
	sum := e.round()
	if e.has(old.ManifestKey) {
		t.Fatalf("hidden generation's manifest survived (%+v)", sum)
	}
	var total, shared, young int64
	if err := e.s.Pool().QueryRow(t.Context(),
		`SELECT chunks, chunks_shared, chunks_young FROM gc_generation_sweeps WHERE generation_id = $1`, old.ID).
		Scan(&total, &shared, &young); err != nil {
		t.Fatalf("sweep row: %v", err)
	}
	if total != 5 || shared != 3 || young != 0 {
		t.Fatalf("sweep %d/%d/%d, want 5/3/0", total, shared, young)
	}
	for i, h := range chunks {
		if e.hasChunk(h) != (i < 3) {
			t.Errorf("chunk %d present %v", i, e.hasChunk(h))
		}
	}
}

// TestHiddenGenerationLiveness: a hidden newest generation does not live by
// rule 1 and does not bring back the one before it; a saved snapshot made
// from a hidden generation keeps it.
func TestHiddenGenerationLiveness(t *testing.T) {
	e := newDBEnv(t)
	sbx := e.sandbox()
	// No disk on a node: rule 6 does not hold the newest.
	e.exec(`UPDATE sandboxes SET node_id = NULL, disk_node_id = NULL, state = 'archived' WHERE id = $1`, sbx.ID)
	a, b := e.chunk("a"), e.chunk("b")
	g0 := e.completed(sbx, 0, time.Now().Add(-2*time.Hour), a)
	g1 := e.completed(sbx, 1, time.Now().Add(-time.Hour), b)
	e.hide(g1)
	e.round()
	if e.has(g1.ManifestKey) || e.hasChunk(b) {
		t.Fatal("the hidden newest generation lived")
	}
	if e.has(g0.ManifestKey) {
		t.Fatal("the generation before the hidden newest came back to life")
	}

	other := e.sandbox()
	c := e.chunk("c")
	kept := e.completed(other, 0, time.Now().Add(-time.Hour), c)
	e.exec(`
		INSERT INTO saved_snapshots (id, owner_id, name, sandbox_id, status, artifact_id, generation, generation_id)
		VALUES ($1, $2, 'keep', $3, 'ready', $4, 1, $5)`,
		uuid.NewV7(), e.own, other.ID, "snap-"+strings.ReplaceAll(uuid.NewV7().String(), "-", ""), kept.ID)
	e.hide(kept)
	e.round()
	if !e.restorable(kept) {
		t.Fatal("a saved snapshot lost the hidden generation it is made from")
	}
}

// TestD15NextIncrementalRestores: the newest generation of a running sandbox
// is deleted; the node's next snapshot names its chunks without uploading
// them (it reuses its last manifest). Rounds before that snapshot completes
// keep the hidden generation (rule 6); after it completes a round deletes
// the hidden manifest and the chunks the new one does not name, and the new
// generation restores. Mutation control: dropping gcHeldNewestSQL from
// gcLiveSQL deletes the reused chunks in the first round.
func TestD15NextIncrementalRestores(t *testing.T) {
	for _, disk := range []string{"running", "stopped kept disk"} {
		t.Run(disk, func(t *testing.T) {
			e := newDBEnv(t)
			sbx := e.sandbox()
			a, b, gone := e.chunk("a"), e.chunk("b"), e.chunk("only in n")
			gn := e.completed(sbx, 0, time.Now().Add(-time.Hour), a, b, gone)
			if disk != "running" {
				e.exec(`UPDATE sandboxes SET node_id = NULL, disk_node_id = 'node-a', state = 'archived' WHERE id = $1`, sbx.ID)
			}
			e.hide(gn)
			e.round()
			if !e.restorable(gn) {
				t.Fatal("a round deleted the generation the disk still builds on")
			}
			if disk != "running" {
				// The disk is taken back to the node to be snapshotted.
				e.exec(`UPDATE sandboxes SET node_id = 'node-a', disk_node_id = NULL, state = 'ready' WHERE id = $1`, sbx.ID)
			}
			// The node's next snapshot: a, b reused from its last manifest
			// (no upload), c new.
			next := e.begin(sbx)
			c := e.chunk("c")
			done := e.complete(next, sbx, a, b, c)
			e.round()
			if e.has(gn.ManifestKey) || e.hasChunk(gone) {
				t.Fatal("the hidden generation stayed after a newer one completed")
			}
			if !e.restorable(done) {
				t.Fatal("the next generation does not restore")
			}
		})
	}
	t.Run("disk leaves the node", func(t *testing.T) {
		e := newDBEnv(t)
		sbx := e.sandbox()
		a := e.chunk("a")
		gn := e.completed(sbx, 0, time.Now().Add(-time.Hour), a)
		e.hide(gn)
		e.round()
		if !e.has(gn.ManifestKey) {
			t.Fatal("held generation collected while the disk is on the node")
		}
		e.exec(`UPDATE sandboxes SET node_id = NULL, disk_node_id = NULL, state = 'archived' WHERE id = $1`, sbx.ID)
		e.round()
		if e.has(gn.ManifestKey) || e.hasChunk(a) {
			t.Fatal("hidden generation kept after its disk left every node")
		}
	})
}

// TestRoundDueForDeletion: a pending snapshots step whose proof may start
// makes a round due until a round starts after its not_before.
func TestRoundDueForDeletion(t *testing.T) {
	e := newDBEnv(t)
	ctx := t.Context()
	sbx := e.sandbox()
	g := e.completed(sbx, 0, time.Now().Add(-time.Hour), e.chunk("a"))
	op := e.hide(g)
	if due, err := e.s.GCRoundDue(ctx); err != nil || due {
		t.Fatalf("due before not_before: %v %v", due, err)
	}
	e.exec(`UPDATE deletion_steps SET not_before = now() - interval '1 minute' WHERE operation_id = $1 AND step = 'snapshots'`, op.ID)
	if due, err := e.s.GCRoundDue(ctx); err != nil || !due {
		t.Fatalf("due after not_before: %v %v", due, err)
	}
	// A failed round does not serve it; a completed one does.
	failed, err := e.s.GCStartRound(ctx, "t", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.s.GCEndRound(ctx, failed.ID, db.GCRoundEnd{Status: db.GCRoundFailed, ErrorKind: db.GCErrorList}); err != nil {
		t.Fatal(err)
	}
	if due, err := e.s.GCRoundDue(ctx); err != nil || !due {
		t.Fatalf("due after a failed round: %v %v", due, err)
	}
	e.round()
	if due, err := e.s.GCRoundDue(ctx); err != nil || due {
		t.Fatalf("due after a completed round: %v %v", due, err)
	}
}
