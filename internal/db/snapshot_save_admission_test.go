package db_test

import (
	"errors"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TestSnapshotGenerationSaveStoppedAdmission: a generation-backed save of a
// stopped (archived) source is refused at admission when there is nothing to
// pin, and no saved row or job is written. No completed generation is
// [db.ErrSnapshotSourceNotReady]; a newest generation its owner deleted is
// [db.ErrNewestSnapshotDeleted] (snapshot_data_expired), even with an older
// one left. Before the admission check both were accepted and failed later in
// the job with no_generation.
func TestSnapshotGenerationSaveStoppedAdmission(t *testing.T) {
	s, own := genStore(t)
	nodeID := snapshotNode(t, s)
	noGeneration := snapshotReadySource(t, s, own, nodeID)
	newestDeleted := snapshotReadySource(t, s, own, nodeID)
	genComplete(t, s, own, newestDeleted.ID, time.Now().Add(-2*time.Hour))
	newest := genComplete(t, s, own, newestDeleted.ID, time.Now().Add(-time.Hour))
	if _, err := s.AcceptSnapshotDeletion(t.Context(), own, newest.ID, db.DeletionExplicit); err != nil {
		t.Fatalf("delete the newest generation: %v", err)
	}
	for _, id := range []string{noGeneration.ID, newestDeleted.ID} {
		genExec(t, s, `UPDATE sandboxes SET state = 'archived' WHERE id = $1 AND owner_id = $2`, id, own)
	}
	if _, ok, err := s.LatestGeneration(t.Context(), own, newestDeleted.ID); ok || !errors.Is(err, db.ErrNewestSnapshotDeleted) {
		t.Fatalf("fixture: latest with the newest deleted = %v, %v", ok, err)
	}

	tests := []struct {
		name      string
		sandboxID string
		want      error
	}{
		{"no completed generation", noGeneration.ID, db.ErrSnapshotSourceNotReady},
		{"newest generation deleted", newestDeleted.ID, db.ErrNewestSnapshotDeleted},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := s.AcceptSnapshotSave(t.Context(), db.AcceptSnapshotSaveParams{
				Owner: own, SandboxID: tc.sandboxID, Name: "web", GenerationBacked: true,
			})
			if !errors.Is(err, tc.want) {
				t.Fatalf("save = %v, want %v", err, tc.want)
			}
			if tc.want == db.ErrNewestSnapshotDeleted && !errors.Is(err, db.ErrSnapshotDataExpired) {
				t.Fatalf("save = %v, want it to match ErrSnapshotDataExpired", err)
			}
			if n := count(t, s, `SELECT count(*) FROM saved_snapshots WHERE sandbox_id = $1`, tc.sandboxID); n != 0 {
				t.Fatalf("refused save wrote %d saved rows", n)
			}
			if n := count(t, s, `SELECT count(*) FROM jobs WHERE sandbox_id = $1 AND kind = 'snapshot.save'`, tc.sandboxID); n != 0 {
				t.Fatalf("refused save queued %d save jobs", n)
			}
		})
	}
}
