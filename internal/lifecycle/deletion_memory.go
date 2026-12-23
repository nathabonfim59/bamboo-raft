package lifecycle

import (
	"context"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// memoryEvidence is the evidence of the memory step: the kind only. It holds
// no memory id, no node and never key material.
type memoryEvidence struct {
	Kind string `json:"kind"`
}

// eraseMemoryOfDeleted is the memory step of a sandbox deletion: it erases the
// sandbox's memory snapshot row (the key goes, so the file on the node is
// unreadable; the drop job it queues is idempotent and the node step deletes
// the file with the VM anyway), then proves the step by reading that no row is
// left. A sandbox that never had a row is done at once.
func (w *Worker) eraseMemoryOfDeleted(ctx context.Context, st db.ClaimedDeletionStep) db.StepOutcome {
	owner, sandboxID := st.OwnerID, st.Operation.TargetID
	if _, err := w.store.EraseMemory(ctx, db.MemoryOfSandbox(owner, sandboxID), db.MemoryRefusedDeleted); err != nil {
		return failed(st)
	}
	_, has, err := w.store.MemoryOf(ctx, owner, sandboxID)
	if err != nil || has {
		return failed(st)
	}
	return db.StepOutcome{Evidence: memoryEvidence{Kind: "memory"}}
}
