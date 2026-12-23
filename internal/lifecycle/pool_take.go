package lifecycle

// The provision job's side of the warm pool: a create that took a pool VM
// assigns it instead of creating one, and a create that made ready pool VMs
// give up their room deletes them before its CreateVM.

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// deleteYielded deletes the pool VMs the create gave up on its node and drops
// their rows, before the job's CreateVM: the node counts them in its own
// admission. Every yielded id gets a DeleteVM (idempotent on the node), whether
// its row is still there or not: a deleting row may have been dropped before
// its VM was deleted (disk pressure drops a live node's rows, node loss and
// forget drop theirs), so a missing row proves nothing about the VM. The
// payload alone never deletes a sandbox's VM: an id that a sandbox row of any
// owner has is skipped, and so is a row that is there but no longer this
// yield's (not deleting, or on another node). A row that is there is dropped
// after its DeleteVM. The pool's loop may delete the same VM meanwhile.
func (w *Worker) deleteYielded(ctx context.Context, client NodeClient, nodeID string, ids []string) error {
	for _, id := range ids {
		taken, err := w.store.SandboxIDExists(ctx, id)
		if err != nil {
			return err
		}
		if taken {
			continue
		}
		row, err := w.store.PoolVM(ctx, id)
		hasRow := err == nil
		switch {
		case errors.Is(err, db.ErrNotFound):
		case err != nil:
			return err
		case row.State != db.PoolDeleting || row.NodeID != nodeID:
			continue
		}
		dctx, cancel := context.WithTimeout(ctx, w.cleanupTimeout)
		_, err = client.DeleteVM(dctx, &nodev1.DeleteVMRequest{SandboxId: id})
		cancel()
		if err != nil {
			return err
		}
		if !hasRow {
			continue
		}
		if err := w.store.DropYieldedPoolVM(ctx, id, nodeID); err != nil {
			return err
		}
	}
	return nil
}

// assignPoolVM gives the pool VM the create took (it has the sandbox's id)
// its hostname. It answers the assigned VM; nil without an error when the
// take fell back (decision Q5): the VM can't be assigned, so it was deleted
// and its row dropped, and the caller creates the sandbox's VM as for any
// create, on the same node, with the reservation it already holds. A create
// never fails because of the pool. An error is a node or store failure: the
// attempt is retried as it is.
//
// The fallback reasons: a node without the environment feature (the start
// after AssignVM needs it), no VM or a VM that is not READY (STOPPED,
// FAILED), and AssignVM's UNIMPLEMENTED (an old guest agent),
// FAILED_PRECONDITION (not a pool VM, or another hostname) and NOT_FOUND. A
// retried job finds the VM assigned already: AssignVM with the same hostname
// returns it, and the start goes on.
func (w *Worker) assignPoolVM(ctx context.Context, guard *db.SandboxGuard, client NodeClient, sbx db.Sandbox, feature bool) (*nodev1.VM, error) {
	_, hostname := vmIdentity(sbx)
	reason := ""
	switch {
	case !feature:
		reason = "no environment feature"
	case hostname == "":
		reason = "no machine id"
	default:
		got, err := client.GetVM(ctx, &nodev1.GetVMRequest{SandboxId: sbx.ID})
		switch {
		case status.Code(err) == codes.NotFound:
			reason = "vm missing"
		case err != nil:
			return nil, err
		case got.GetState() != nodev1.VMState_VM_STATE_READY:
			reason = "vm " + got.GetState().String()
		default:
			vm, err := client.AssignVM(ctx, &nodev1.AssignVMRequest{SandboxId: sbx.ID, Hostname: hostname})
			switch code := status.Code(err); code {
			case codes.OK:
				// The VM is the sandbox's now: reconciliation sees it as such.
				if err := w.store.DropTakenPoolVM(ctx, sbx.ID); err != nil {
					return nil, err
				}
				return vm, nil
			case codes.Unimplemented, codes.FailedPrecondition, codes.NotFound:
				reason = "assign " + code.String()
			default:
				return nil, err
			}
		}
	}
	w.log.Info("warm pool take fell back to a new VM", "sandbox_id", sbx.ID, "node", derefNode(sbx.NodeID), "reason", reason)
	if err := w.deleteNeverReady(ctx, guard, sbx); err != nil {
		return nil, err
	}
	if err := w.store.DropTakenPoolVM(ctx, sbx.ID); err != nil {
		return nil, err
	}
	return nil, nil
}

// dropEndedTake drops the taken pool row of a create whose sandbox is no
// longer booting (gone, deleted, failed, or past its first boot): the job
// that would drop it after AssignVM or its fallback will not run again. The
// VM is the sandbox's and its deletion erases it; nothing is asked of the
// node. The pool's loop sweeps whatever this misses
// ([db.Store.SweepTakenPoolVMs]).
func (w *Worker) dropEndedTake(ctx context.Context, owner uuid.UUID, sandboxID string) {
	sbx, err := w.store.SandboxAny(ctx, owner, sandboxID)
	switch {
	case errors.Is(err, db.ErrNotFound):
	case err != nil:
		return
	case sbx.DeletedAt == nil && (db.StartingState(sbx.State) || sbx.State == db.StateArchiving):
		return
	}
	if err := w.store.DropTakenPoolVM(ctx, sandboxID); err != nil {
		w.log.Warn("taken pool row not dropped", "sandbox_id", sandboxID, "reason", classify(err))
	}
}
