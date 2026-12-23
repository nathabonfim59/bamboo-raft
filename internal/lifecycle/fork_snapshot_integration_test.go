package lifecycle_test

// Fork from a named (older) snapshot, job side: PostgreSQL, nodefake through
// nodelink and one shared memstore. They skip unless BBRAFT_TEST_DATABASE_URL
// is set (dbtest.Open).

import (
	"os"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
)

// forkSnapThree gives source three completed generations whose home file
// reads "zero", "one" and "two", oldest first.
func forkSnapThree(t *testing.T, e *lifecycleEnv, a *genNode, w *lifecycle.Worker, source db.Sandbox) [3]db.Generation {
	t.Helper()
	var gens [3]db.Generation
	for i, content := range []string{"zero", "one", "two"} {
		writeHomeFile(t, a, source.ID, "state.txt", content)
		genMakeDue(t, e, source)
		if genRound(t, w) == 0 {
			t.Fatalf("generation %d was not enqueued", i)
		}
		gen, ok, err := e.store.LatestGeneration(t.Context(), source.OwnerID, source.ID)
		if err != nil || !ok {
			t.Fatalf("latest generation %d: %v", i, err)
		}
		gens[i] = gen
	}
	if gens[0].ID == gens[1].ID || gens[1].ID == gens[2].ID {
		t.Fatalf("the three generations are not distinct: %v", gens)
	}
	return gens
}

// forkSnapAdmit admits a fork pinned to gen, as the snapshot fork's admission
// does for a source in any state.
func forkSnapAdmit(t *testing.T, e *lifecycleEnv, source db.Sandbox, gen db.Generation) db.Sandbox {
	t.Helper()
	ttl := 3600
	result, err := e.store.AdmitFork(t.Context(), db.ForkAdmitParams{
		ID: ids.Sandbox(), Owner: source.OwnerID, SourceID: source.ID,
		MachineType: source.MachineType, Name: "older fork",
		InheritEnv: true, TTLSeconds: &ttl, NodeID: "node-a",
		Reserve: source.Reserved, SourceGenerationID: &gen.ID,
	})
	if err != nil {
		t.Fatalf("admit pinned fork: %v", err)
	}
	return result.Sandbox
}

// TestForkFromOlderSnapshotRestoresThePinnedGeneration: a fork pinned to the
// oldest of three generations restores exactly it, with no snapshot call on
// the source, whatever the source becomes between the 202 and the job: still
// running, starting again, stopping, stopped, in error, or with its data
// expired. With the old forkGeneration a running source is cut fresh (one
// SnapshotVM call, the newest state) and the other states end the fork in
// error with fork_failed.
func TestForkFromOlderSnapshotRestoresThePinnedGeneration(t *testing.T) {
	for _, tc := range []struct {
		name  string
		after string // SQL run on the source after admission; empty keeps it running
	}{
		{"source still running", ""},
		{"source starting again", `UPDATE sandboxes SET state = 'provisioning' WHERE id = $1`},
		{"source stopping", `UPDATE sandboxes SET state = 'archiving' WHERE id = $1`},
		{"source stopped", `UPDATE sandboxes SET state = 'archived' WHERE id = $1`},
		{"source in error", `UPDATE sandboxes SET state = 'error' WHERE id = $1`},
		{"source data expired", `UPDATE sandboxes SET data_expired_at = now() WHERE id = $1`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, a, mem := genSetup(t, true)
			own := e.owner(t)
			w := genWorker(t, e, e.store, mem, lifecycle.Options{})
			source := genCreate(t, e, w, own, nil)
			gens := forkSnapThree(t, e, a, w, source)

			fork := forkSnapAdmit(t, e, source, gens[0])
			if tc.after != "" {
				if _, err := e.store.Pool().Exec(t.Context(), tc.after, source.ID); err != nil {
					t.Fatal(err)
				}
			}
			cutsBefore := a.snapshotCalls()
			if !mustProcess(t, w) {
				t.Fatal("fork job not claimed")
			}
			if got := a.snapshotCalls() - cutsBefore; got != 0 {
				t.Fatalf("SnapshotVM calls for a pinned fork = %d, want 0", got)
			}
			if got := e.sandbox(t, own, fork.ID); got.State == db.StateError {
				t.Fatalf("fork ended in error %q, want the hand-off", got.ErrorReason)
			}
			job, payload := forkProvisionJob(t, e, own, fork.ID)
			if payload.FromManifest != gens[0].ManifestKey {
				t.Fatalf("provision manifest = %q, want the pinned %q (latest is %q)",
					payload.FromManifest, gens[0].ManifestKey, gens[2].ManifestKey)
			}
			if job.SourceGenerationID == nil || *job.SourceGenerationID != gens[0].ID {
				t.Fatalf("provision source generation = %v, want %s", job.SourceGenerationID, gens[0].ID)
			}
			if !mustProcess(t, w) {
				t.Fatal("fork provision job not claimed")
			}
			if got := e.sandbox(t, own, fork.ID); got.State != db.StateReady {
				t.Fatalf("fork state = %s, want ready", got.State)
			}
			restored, err := os.ReadFile(a.homeFile(fork.ID, "state.txt"))
			if err != nil || string(restored) != "zero" {
				t.Fatalf("fork file = %q (%v), want the oldest generation's \"zero\"", restored, err)
			}
		})
	}
}

// TestForkOfStoppedSourceResumedBeforeTheJobKeepsTheAnswer: a v1 fork admitted
// from a stopped source pins its latest generation; if the source is running
// again when the job runs, the fork still restores the pinned generation, not
// a fresh cut (the answer the client got is what it receives).
func TestForkOfStoppedSourceResumedBeforeTheJobKeepsTheAnswer(t *testing.T) {
	e, a, mem := genSetup(t, true)
	own := e.owner(t)
	w := genWorker(t, e, e.store, mem, lifecycle.Options{})
	source := genCreate(t, e, w, own, nil)
	writeHomeFile(t, a, source.ID, "state.txt", "while stopped")
	e.acceptStop(t, own, source.ID, false)
	if !mustProcess(t, w) {
		t.Fatal("stop job not claimed")
	}
	stopped := e.sandbox(t, own, source.ID)
	latest, ok, err := e.store.LatestGeneration(t.Context(), own, source.ID)
	if err != nil || !ok {
		t.Fatalf("stopped generation: %v", err)
	}
	fork := forkSnapAdmit(t, e, stopped, latest)
	if _, err := e.store.Pool().Exec(t.Context(),
		`UPDATE sandboxes SET state = 'ready' WHERE id = $1`, source.ID); err != nil {
		t.Fatal(err)
	}
	cutsBefore := a.snapshotCalls()
	if !mustProcess(t, w) {
		t.Fatal("fork job not claimed")
	}
	if got := a.snapshotCalls() - cutsBefore; got != 0 {
		t.Fatalf("SnapshotVM calls = %d, want 0", got)
	}
	if _, payload := forkProvisionJob(t, e, own, fork.ID); payload.FromManifest != latest.ManifestKey {
		t.Fatalf("provision manifest = %q, want the pinned %q", payload.FromManifest, latest.ManifestKey)
	}
}

// TestForkOfPurgedPinEndsTheFork: a pin whose generation was purged after
// admission cannot be restored; the fork ends in error.
func TestForkOfPurgedPinEndsTheFork(t *testing.T) {
	e, a, mem := genSetup(t, true)
	own := e.owner(t)
	w := genWorker(t, e, e.store, mem, lifecycle.Options{})
	source := genCreate(t, e, w, own, nil)
	gens := forkSnapThree(t, e, a, w, source)
	fork := forkSnapAdmit(t, e, source, gens[0])
	if _, err := e.store.Pool().Exec(t.Context(),
		`UPDATE snapshots SET purged_at = now() WHERE id = $1`, gens[0].ID); err != nil {
		t.Fatal(err)
	}
	if !mustProcess(t, w) {
		t.Fatal("fork job not claimed")
	}
	if got := e.sandbox(t, own, fork.ID); got.State != db.StateError || got.ErrorReason != "fork_failed" {
		t.Fatalf("fork = %s/%q, want error/fork_failed", got.State, got.ErrorReason)
	}
}
