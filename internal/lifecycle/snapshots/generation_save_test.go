package snapshots_test

// Generation-backed saved snapshots: with an object store a save pins a
// generation instead of a node artifact. READY sources take a fresh
// generation; STOPPED sources pin their latest completed generation. The
// suite needs BBRAFT_TEST_DATABASE_URL and skips without it.

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle/snapshots"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
)

// generationSaveCutter binds the plugin to the worker after both exist, the
// same late binding the server role uses.
type generationSaveCutter struct {
	worker *lifecycle.Worker
}

func (c *generationSaveCutter) CutGeneration(ctx context.Context, lease *lifecycle.Lease,
	owner uuid.UUID, sandboxID string,
) (db.Generation, error) {
	if c.worker == nil {
		return db.Generation{}, errors.New("test: worker not bound")
	}
	return c.worker.CutGeneration(ctx, lease, owner, sandboxID)
}

// snapshotFlowGenerationWorker builds the real worker with an object store and
// a generation-cutting saved-snapshot plugin.
func snapshotFlowGenerationWorker(t *testing.T, env *snapshotFlowEnv, objects objstore.Store) *lifecycle.Worker {
	t.Helper()
	cutter := &generationSaveCutter{}
	plugin, err := snapshots.New(snapshots.Options{
		Store: env.store, Dial: env.dial, Logger: snapshotFlowQuiet(),
		RetryBase: 10 * time.Millisecond, MaxBackoff: 50 * time.Millisecond,
		Cutter: cutter,
	})
	if err != nil {
		t.Fatalf("snapshot plugin: %v", err)
	}
	worker, err := lifecycle.New(lifecycle.Options{
		Store: env.store, Dial: env.dial, Logger: snapshotFlowQuiet(),
		Lease: 5 * time.Second, BootTimeout: 10 * time.Second,
		RetryBase: 10 * time.Millisecond, MaxBackoff: 50 * time.Millisecond,
		Handlers: plugin.Handlers(), ObjectStore: objects,
	})
	if err != nil {
		t.Fatalf("lifecycle worker: %v", err)
	}
	cutter.worker = worker
	return worker
}

// TestGenerationSavedSnapshotSave saves a READY source and a STOPPED source
// with an object store and asserts both rows pin a completed generation with
// no node artifact.
func TestGenerationSavedSnapshotSave(t *testing.T) {
	objects := memstore.New()
	node := nodefake.New("node-a", t.TempDir())
	node.Store = objects
	env := snapshotFlowNewEnv(t, "node-a", node)
	res := db.Resources{VCPUs: 2, MemoryMiB: 2048, DiskGiB: 51}
	worker := snapshotFlowGenerationWorker(t, env, objects)

	t.Run("ready source", func(t *testing.T) {
		source := env.readySource(t, "default", "ready-save", res)
		env.createVM(t, source.ID, res)
		snap, err := env.store.AcceptSnapshotSave(t.Context(), db.AcceptSnapshotSaveParams{
			Owner: env.owner, SandboxID: source.ID, Name: "ready-name", GenerationBacked: true,
		})
		if err != nil {
			t.Fatalf("accept save: %v", err)
		}
		snapshotFlowRunUntil(t, worker, "ready saved row", func() bool {
			row, err := env.store.SavedSnapshot(t.Context(), env.owner, snap.ID)
			return err == nil && row.Status != db.SnapshotSaving
		})
		row, err := env.store.SavedSnapshot(t.Context(), env.owner, snap.ID)
		if err != nil {
			t.Fatalf("saved row: %v", err)
		}
		if row.Status != db.SnapshotReady {
			t.Fatalf("saved row status = %s (error %q), want ready", row.Status, row.ErrorReason)
		}
		if row.GenerationID == nil {
			t.Fatal("saved row has no generation")
		}
		if row.NodeID != nil {
			t.Fatalf("generation-backed saved row kept node %q", *row.NodeID)
		}
		gen, ok, err := env.store.LatestGeneration(t.Context(), env.owner, source.ID)
		if err != nil || !ok || gen.ID != *row.GenerationID {
			t.Fatalf("pinned generation = %v, %v, %v; want %s", gen.ID, ok, err, *row.GenerationID)
		}
		src, err := env.store.SnapshotRestoreSource(t.Context(), env.owner, "ready-name")
		if err != nil {
			t.Fatalf("resolve saved name: %v", err)
		}
		if !src.GenerationBacked() || src.ManifestKey != gen.ManifestKey {
			t.Fatalf("restore source = %+v, want generation %s", src, gen.ManifestKey)
		}
	})

	t.Run("stopped source", func(t *testing.T) {
		source := env.readySource(t, "default", "stopped-save", res)
		env.createVM(t, source.ID, res)
		enqueued, err := env.store.EnqueueSnapshotJob(t.Context(), env.owner, source.ID)
		if err != nil || !enqueued {
			t.Fatalf("enqueue snapshot: %v, %v", enqueued, err)
		}
		var latest db.Generation
		snapshotFlowRunUntil(t, worker, "a completed generation", func() bool {
			gen, ok, err := env.store.LatestGeneration(t.Context(), env.owner, source.ID)
			if err == nil && ok {
				latest = gen
			}
			return ok
		})
		if _, err := env.store.Pool().Exec(t.Context(), `
			UPDATE sandboxes SET state = 'archived' WHERE id = $1`, source.ID); err != nil {
			t.Fatalf("mark source archived: %v", err)
		}
		snap, err := env.store.AcceptSnapshotSave(t.Context(), db.AcceptSnapshotSaveParams{
			Owner: env.owner, SandboxID: source.ID, Name: "stopped-name", GenerationBacked: true,
		})
		if err != nil {
			t.Fatalf("accept stopped save: %v", err)
		}
		snapshotFlowRunUntil(t, worker, "stopped saved row", func() bool {
			row, err := env.store.SavedSnapshot(t.Context(), env.owner, snap.ID)
			return err == nil && row.Status != db.SnapshotSaving
		})
		row, err := env.store.SavedSnapshot(t.Context(), env.owner, snap.ID)
		if err != nil {
			t.Fatalf("saved row: %v", err)
		}
		if row.Status != db.SnapshotReady {
			t.Fatalf("saved row status = %s (error %q), want ready", row.Status, row.ErrorReason)
		}
		if row.GenerationID == nil || *row.GenerationID != latest.ID {
			t.Fatalf("stopped save pinned %v, want %s", row.GenerationID, latest.ID)
		}
		if row.NodeID != nil {
			t.Fatalf("stopped generation row kept node %q", *row.NodeID)
		}
	})

	// P18: the owner deleted the newest snapshot of the stopped source. The
	// save never pins an older one: it is refused, or its job fails with
	// no_generation (it used to retry the read for ever).
	t.Run("stopped source, newest snapshot deleted", func(t *testing.T) {
		source := env.readySource(t, "default", "stopped-deleted", res)
		env.createVM(t, source.ID, res)
		enqueued, err := env.store.EnqueueSnapshotJob(t.Context(), env.owner, source.ID)
		if err != nil || !enqueued {
			t.Fatalf("enqueue snapshot: %v, %v", enqueued, err)
		}
		var latest db.Generation
		snapshotFlowRunUntil(t, worker, "a completed generation", func() bool {
			gen, ok, err := env.store.LatestGeneration(t.Context(), env.owner, source.ID)
			if err == nil && ok {
				latest = gen
			}
			return ok
		})
		if _, err := env.store.Pool().Exec(t.Context(), `
			UPDATE sandboxes SET state = 'archived' WHERE id = $1`, source.ID); err != nil {
			t.Fatalf("mark source archived: %v", err)
		}
		snap, err := env.store.AcceptSnapshotSave(t.Context(), db.AcceptSnapshotSaveParams{
			Owner: env.owner, SandboxID: source.ID, Name: "deleted-name", GenerationBacked: true,
		})
		if err != nil {
			t.Fatalf("accept stopped save: %v", err)
		}
		// Deleted after the save was accepted: the job meets it.
		if _, err := env.store.AcceptSnapshotDeletion(t.Context(), env.owner, latest.ID, db.DeletionExplicit); err != nil {
			t.Fatalf("delete the snapshot: %v", err)
		}
		snapshotFlowRunUntil(t, worker, "the save to end", func() bool {
			row, err := env.store.SavedSnapshot(t.Context(), env.owner, snap.ID)
			return err == nil && row.Status != db.SnapshotSaving
		})
		row, err := env.store.SavedSnapshot(t.Context(), env.owner, snap.ID)
		if err != nil {
			t.Fatalf("saved row: %v", err)
		}
		if row.Status != db.SnapshotFailed || row.GenerationID != nil {
			t.Fatalf("saved row %s (error %q, generation %v), want failed without a generation",
				row.Status, row.ErrorReason, row.GenerationID)
		}
	})
}

// TestSaveOfCrashedSandboxKeepsGoodGeneration: a saved snapshot of a sandbox
// the server archived after a crash pins the crash generation. It neither
// replaces nor releases the good one from before, nor marks an unsaved disk
// saved, and the crash generation stays while it is pinned.
func TestSaveOfCrashedSandboxKeepsGoodGeneration(t *testing.T) {
	objects := memstore.New()
	node := nodefake.New("node-a", t.TempDir())
	node.Store = objects
	env := snapshotFlowNewEnv(t, "node-a", node)
	res := db.Resources{VCPUs: 2, MemoryMiB: 2048, DiskGiB: 51}
	worker := snapshotFlowGenerationWorker(t, env, objects)
	source := env.readySource(t, "default", "crashed", res)
	env.createVM(t, source.ID, res)
	cut := func() db.Generation {
		t.Helper()
		before, _, err := env.store.LatestGeneration(t.Context(), env.owner, source.ID)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := env.store.EnqueueSnapshotJob(t.Context(), env.owner, source.ID); err != nil {
			t.Fatal(err)
		}
		var latest db.Generation
		snapshotFlowRunUntil(t, worker, "a new generation", func() bool {
			latest, _, err = env.store.LatestGeneration(t.Context(), env.owner, source.ID)
			return err == nil && latest.ID != before.ID
		})
		return latest
	}
	live := func(key string) bool {
		t.Helper()
		// The cutoff in the future: no history window.
		gens, err := env.store.GCLiveGenerations(t.Context(), time.Now().Add(time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		return slices.ContainsFunc(gens, func(g db.GCLiveGeneration) bool { return g.ManifestKey == key })
	}
	state := func() db.SandboxState {
		row, err := env.store.SandboxAny(t.Context(), env.owner, source.ID)
		if err != nil {
			t.Fatal(err)
		}
		return row.State
	}

	good := cut()
	if !node.Fail(source.ID, "qemu exited") {
		t.Fatal("no VM to fail")
	}
	worker.ReapOnce(t.Context())
	snapshotFlowRunUntil(t, worker, "the sandbox archived", func() bool { return state() == db.StateArchived })
	crash, _, err := env.store.LatestGeneration(t.Context(), env.owner, source.ID)
	if err != nil || crash.ID == good.ID {
		t.Fatalf("crash generation = %s, %v", crash.ID, err)
	}
	if _, err := env.store.Pool().Exec(t.Context(),
		`UPDATE sandboxes SET kept_disk_unsaved = true WHERE id = $1`, source.ID); err != nil {
		t.Fatal(err)
	}

	snap, err := env.store.AcceptSnapshotSave(t.Context(), db.AcceptSnapshotSaveParams{
		Owner: env.owner, SandboxID: source.ID, Name: "after-crash", GenerationBacked: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	snapshotFlowRunUntil(t, worker, "the save ready", func() bool {
		return snapshotFlowSnapshot(t, env.store, env.owner, snap.ID).Status == db.SnapshotReady
	})
	if row := snapshotFlowSnapshot(t, env.store, env.owner, snap.ID); row.GenerationID == nil || *row.GenerationID != crash.ID {
		t.Fatalf("the save pinned %v, want the crash generation %s", row.GenerationID, crash.ID)
	}
	if row, err := env.store.SandboxAny(t.Context(), env.owner, source.ID); err != nil || !row.KeptDiskUnsaved {
		t.Fatalf("the save cleared kept_disk_unsaved (%v)", err)
	}
	if !live(good.ManifestKey) || !live(crash.ManifestKey) {
		t.Fatalf("live after the save: good %v, crash %v; want both", live(good.ManifestKey), live(crash.ManifestKey))
	}

	// READY and a newer generation release the good one; the pin holds the
	// crash generation, which nothing else keeps now.
	if _, err := env.store.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: env.owner, SandboxID: source.ID}); err != nil {
		t.Fatal(err)
	}
	snapshotFlowRunUntil(t, worker, "the sandbox ready", func() bool { return state() == db.StateReady })
	cut()
	if live(good.ManifestKey) || !live(crash.ManifestKey) {
		t.Fatalf("live after READY: good %v, crash %v; want only the pinned one", live(good.ManifestKey), live(crash.ManifestKey))
	}
}
