package lifecycle

// DeleteVM by intent. A node's DeleteVM erases the VM's disk, which may be the
// only copy of what a user wrote. Every delete of a sandbox's own VM therefore
// names why it may happen and checks that the row, reread under the sandbox
// guard, agrees; a delete that does not fit answers errDiskKept and never
// reaches the node. The copies a sandbox left on other nodes go through their
// vm_evictions rows instead (resume_elsewhere.go, disk_pressure.go).

import (
	"context"
	"errors"
	"fmt"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// errDiskKept refuses a DeleteVM that would erase a disk nobody asked to
// delete.
var errDiskKept = errors.New("lifecycle: the sandbox's disk must be kept")

// deleteForUser deletes the VM of a sandbox the user deleted (or whose
// retention ended, which is the same accepted deletion).
func (w *Worker) deleteForUser(ctx context.Context, guard *db.SandboxGuard, sbx db.Sandbox) error {
	if sbx.DeletedAt == nil {
		return errDiskKept
	}
	return w.deleteVMUnderGuard(ctx, guard, sbx)
}

// deleteErased deletes the VM of a sandbox created with snapshots off whose
// stop somebody asked for: that stop erases the disk. An internal stop keeps
// it.
func (w *Worker) deleteErased(ctx context.Context, guard *db.SandboxGuard, sbx db.Sandbox) error {
	if sbx.SnapshotsEnabled || sbx.State != db.StateArchiving || internalStop(sbx) {
		return errDiskKept
	}
	return w.deleteVMUnderGuard(ctx, guard, sbx)
}

// deleteNeverReady deletes what a first boot left behind. A sandbox that was
// ever ready keeps its disk, whatever the node says about it; when the store
// cannot tell, nothing is deleted and the caller retries.
func (w *Worker) deleteNeverReady(ctx context.Context, guard *db.SandboxGuard, sbx db.Sandbox) error {
	ready, err := w.store.SandboxWasReady(ctx, sbx.OwnerID, sbx.ID)
	if err != nil {
		return fmt.Errorf("lifecycle: was the sandbox ready: %w", err)
	}
	if ready {
		return errDiskKept
	}
	return w.deleteUnfinished(ctx, guard, sbx)
}

// deleteRestoreCopy deletes the unfinished restore of a resume on another
// node: that node holds nothing the object store does not, as long as it is
// not the one the sandbox's disk lives on.
func (w *Worker) deleteRestoreCopy(ctx context.Context, guard *db.SandboxGuard, sbx db.Sandbox) error {
	if !db.StartingState(sbx.State) || derefNode(sbx.DiskNodeID) == derefNode(sbx.NodeID) {
		return errDiskKept
	}
	return w.deleteUnfinished(ctx, guard, sbx)
}

// deleteUnfinished deletes the disk of a start that did not end. The next attempt
// gets a new one, so what the start wrote there no longer counts as written. That
// is recorded first: a crash in between only repeats work.
func (w *Worker) deleteUnfinished(ctx context.Context, guard *db.SandboxGuard, sbx db.Sandbox) error {
	if err := w.store.ForgetSetup(ctx, sbx.OwnerID, sbx.ID); err != nil {
		return fmt.Errorf("lifecycle: forget the setup of a disk: %w", err)
	}
	return w.deleteVMUnderGuard(ctx, guard, sbx)
}

// fenceMissing calls DeleteVM for a VM the caller just saw missing (GetVM
// answered NOT_FOUND under this guard): it erases nothing, and ends any
// earlier boot of the id that is still in flight on the node.
func (w *Worker) fenceMissing(ctx context.Context, guard *db.SandboxGuard, sbx db.Sandbox) error {
	return w.deleteVMUnderGuard(ctx, guard, sbx)
}

// internalStop reports whether an archiving row is being stopped by the
// server itself: only such a stop has a reason while it archives.
func internalStop(sbx db.Sandbox) bool {
	return sbx.State == db.StateArchiving && sbx.ErrorReason != ""
}
