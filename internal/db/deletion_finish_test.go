package db_test

import (
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// finishDeletion settles every pending step of an owner's deletion as done,
// as the lifecycle runners do after their proofs, and returns the operation.
// It models finished runners for tests of what follows a deletion; calling it
// again changes nothing.
func finishDeletion(t *testing.T, s *db.Store, own uuid.UUID, opID string) db.DeletionOperation {
	t.Helper()
	steps, err := s.DeletionSteps(t.Context(), own, opID)
	if err != nil {
		t.Fatalf("deletion steps: %v", err)
	}
	for _, st := range steps {
		if st.Done {
			continue
		}
		claimed, err := s.ClaimDeletionStepByKey(t.Context(), "test-finish", time.Minute, st.DeletionStepKey)
		if err != nil {
			t.Fatalf("claim %s step: %v", st.Kind, err)
		}
		if _, err := s.SettleDeletionStep(t.Context(), st.DeletionStepKey, claimed.Token, db.StepOutcome{
			Evidence: map[string]any{"kind": "test"},
		}); err != nil {
			t.Fatalf("settle %s step: %v", st.Kind, err)
		}
	}
	op, err := s.DeletionOperation(t.Context(), own, opID)
	if err != nil {
		t.Fatalf("deletion operation: %v", err)
	}
	if op.Status != db.DeletionCompleted || op.ReleasedAt == nil {
		t.Fatalf("deletion after its steps: %+v", op)
	}
	return op
}

// deletionClearStepsForRollback drops every deletion step, for tests that
// roll the schema back below the deletion steps' migration to test an older
// guard. That migration's down rightly refuses while any step exists (it
// would lose a deletion's evidence), which would stop those rollbacks first.
// After a Down below that migration (also a refused one, which rolls every
// later migration back) the table is gone and there is nothing to clear.
func deletionClearStepsForRollback(t *testing.T, s *db.Store) {
	t.Helper()
	if _, err := s.Pool().Exec(t.Context(), `
		DO $$ BEGIN
			IF to_regclass('deletion_steps') IS NOT NULL THEN
				DELETE FROM deletion_steps;
			END IF;
		END $$`); err != nil {
		t.Fatalf("clear deletion steps before rollback: %v", err)
	}
}
