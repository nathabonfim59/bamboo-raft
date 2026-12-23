package lifecycle

import (
	"context"
	"encoding/json/v2"
	"errors"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// deleteVM starts one accepted sandbox deletion. The row is already
// soft-deleted and the deletion's steps exist (db.AcceptSandboxDeletion); the
// steps run in the deletion loop (deletion_steps.go). This job confirms the
// payload against the canonical rows and runs the step of the sandbox's own
// node once at once, so that the reservation comes back as soon as that node
// proved its erase. Whatever it leaves open, the loop does: the job never
// retries, so a node that is away for days costs no job attempts.
func (w *Worker) deleteVM(ctx context.Context, job db.Job, lease *Lease) error {
	if job.SandboxID == nil {
		return permanent("missing sandbox id")
	}
	var p db.DeleteVMPayload
	if err := json.Unmarshal([]byte(job.Payload), &p); err != nil {
		return permanent("invalid delete payload")
	}
	owner, sandboxID := job.OwnerID, *job.SandboxID
	w.precondWarned.forget(sandboxID) // a deleted sandbox never snapshots again

	sbx, err := w.store.SandboxAny(ctx, owner, sandboxID)
	if errors.Is(err, db.ErrNotFound) {
		return permanent("sandbox missing")
	}
	if err != nil {
		return retry("sandbox read failed", w.backoff(job.Attempts))
	}
	if sbx.DeletedAt == nil {
		return permanent("deletion not accepted")
	}
	if p.VMID != sbx.ID || p.NodeID != derefNode(sbx.NodeID) || p.OperationID == "" {
		return permanent("job payload does not match sandbox")
	}
	if sbx.Reserved != (db.Resources{}) && p.Resources != sbx.Reserved {
		return permanent("job payload does not match sandbox resources")
	}

	op, err := w.store.ActiveSandboxDeletion(ctx, owner, sandboxID)
	if errors.Is(err, db.ErrNotFound) {
		return w.completedDeletion(ctx, owner, p.OperationID, sandboxID)
	}
	if err != nil {
		return retry("deletion operation read failed", w.backoff(job.Attempts))
	}
	if op.ID != p.OperationID || op.TargetID != sandboxID || op.Kind != db.DeletionSandbox {
		return permanent("job payload does not match deletion operation")
	}
	defer w.wakeDeletions() // the loop runs the other steps now
	// The VM goes: its agent runs end now, before the records step erases
	// them, so that nothing reads one as running meanwhile.
	w.agentsStopped(ctx, owner, sandboxID, anyAgentBoot, false)
	if p.NodeID == "" {
		return nil // no node holds its reservation: the loop does the rest
	}
	// The key goes first: a node step waits in eraseOnNode while the memory
	// step is open, so run that one here, before the node step, as the loop
	// would.
	if mem, err := w.store.ClaimDeletionStepByKey(ctx, w.workerID, w.deletionLease,
		db.DeletionStepKey{OperationID: op.ID, Kind: db.StepMemory}); err == nil {
		w.runDeletionStep(lease.Context(), mem)
	}
	st, err := w.store.ClaimDeletionStepByKey(ctx, w.workerID, w.deletionLease,
		db.DeletionStepKey{OperationID: op.ID, Kind: db.StepNode, Target: p.NodeID})
	if err != nil {
		return nil // done, held by the loop, or the claim failed: the loop has it
	}
	w.runDeletionStep(lease.Context(), st)
	return nil
}

// completedDeletion treats a delivery of an operation that is no longer
// active as success. A missing operation id is a tampered or orphaned job.
func (w *Worker) completedDeletion(ctx context.Context, owner uuid.UUID, opID, sandboxID string) error {
	op, err := w.store.DeletionOperation(ctx, owner, opID)
	if errors.Is(err, db.ErrNotFound) {
		return permanent("deletion operation missing")
	}
	if err != nil {
		return retry("deletion operation read failed", w.backoff(1))
	}
	if op.TargetID != sandboxID || op.Kind != db.DeletionSandbox {
		return permanent("job payload does not match deletion operation")
	}
	return nil // completed, or reordered: then the loop runs its steps
}
