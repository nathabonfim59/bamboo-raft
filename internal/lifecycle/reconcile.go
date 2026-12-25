package lifecycle

import (
	"context"
	"errors"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// reconcileVMs compares each known node's ListVMs result with the durable
// sandbox ownership rows. It repairs only what durable state explains:
//
//   - a VM for a soft-deleted sandbox is cleaned up idempotently;
//   - a ready-ish sandbox whose VM is FAILED or off is archived with its disk
//     kept (an internal stop); one whose VM is missing becomes error and its
//     reservation is released;
//   - an error sandbox that was never ready has its VM deleted; one that was
//     ready once is archived with its disk while its VM exists;
//   - an evicted copy (an open vm_evictions row: the sandbox moved to
//     another node) is deleted before anything else, and its row closed;
//   - a ready-ish sandbox whose VM its node's self-fence stopped gets one
//     sandbox.unfence job per fence, which starts the VM again;
//   - an archived sandbox whose VM runs (its node was lost and is back) has
//     the VM stopped, with the disk kept;
//   - a warm pool VM with a row is the pool's: a ready row whose VM failed or
//     stopped is marked for deletion, and one whose VM the node confirms
//     missing is dropped; a pool VM without a row has no owner and no secret
//     and is deleted;
//   - a kept memory snapshot whose VM is missing or holds no memory, or
//     another one, is erased (reconcileMemory);
//   - a running sandbox with an SSH key that must go, or a raw port that must be
//     taken back or published, gets one sandbox.access job (access.go);
//   - any other unknown VM id is preserved and logged, never deleted on a guess;
//   - a live provisioning sandbox is left to its job.
//
// Run calls it on startup and every reaper interval; a reconnected or
// replaced node is therefore reconciled on the next poll without any Hub
// dependency. A node that cannot be reached this round is retried later.
func (w *Worker) reconcileVMs(ctx context.Context) {
	nodes, err := w.store.Nodes(ctx)
	if err != nil {
		w.log.Warn("VM reconciliation node list failed", "reason", classify(err))
		return
	}
	for _, node := range nodes {
		if ctx.Err() != nil {
			return
		}
		w.reconcileNodeVMs(ctx, node)
	}
}

// reconcileNodeVMs reconciles one node's inventory.
func (w *Worker) reconcileNodeVMs(ctx context.Context, node db.Node) {
	nodeID := node.ID
	// The kept memory rows are read before the VM list: a row kept after the
	// list was taken would look missing from it.
	kept, keptErr := w.store.KeptMemoryOnNode(ctx, nodeID)
	if keptErr != nil {
		w.log.Warn("VM reconciliation memory list failed", "node", nodeID, "reason", classify(keptErr))
	}
	vms, err := w.listVMs(ctx, nodeID)
	if err != nil {
		// Disconnected or stale inventory: nothing is proven, so do not
		// touch anything. The next poll retries.
		return
	}
	if keptErr == nil {
		w.reconcileMemory(ctx, nodeID, kept, vms, !node.Has(db.FeatureMemorySnapshots))
	}
	// Evicted copies go first: they are deleted before anything
	// else looks at this node's inventory, and the VM pass skips them.
	evicted, ok := w.reconcileEvictions(ctx, nodeID)
	if !ok {
		return
	}
	// The pool rows are read after the VM list and before the sandbox rows.
	// After the VM list: a VM is created after its row, so a listed pool VM
	// without a row is one that was dropped, not one that is about to get its
	// row. Before the sandbox rows: a take turns a ready row taken in the
	// transaction that writes the sandbox row, and its job drops the taken row
	// only after that, so a listed pool VM whose row is missing here has its
	// sandbox row in the read below if a create took it. The other order
	// would miss a take that commits between the two reads and whose job
	// drops the row before the second one. deleteOrphanPoolVM checks again
	// before it deletes anything.
	poolRows, err := w.store.PoolVMsOnNode(ctx, nodeID)
	if err != nil {
		w.log.Warn("VM reconciliation pool list failed", "node", nodeID, "reason", classify(err))
		return
	}
	pool := make(map[string]db.PoolVM, len(poolRows))
	for _, row := range poolRows {
		pool[row.ID] = row
	}
	rows, err := w.store.SandboxesOnNode(ctx, nodeID)
	if err != nil {
		w.log.Warn("VM reconciliation sandbox list failed", "node", nodeID, "reason", classify(err))
		return
	}
	byID := make(map[string]db.Sandbox, len(rows))
	for _, sbx := range rows {
		byID[sbx.ID] = sbx
	}
	seen := make(map[string]bool, len(vms))
	var ingressClosed []string // for reconcileAccess
	for _, vm := range vms {
		id := vm.GetSandboxId()
		if id == "" {
			continue
		}
		if vm.GetSshIngressClosed() {
			ingressClosed = append(ingressClosed, id)
		}
		if evicted[id] {
			continue // an orphaned copy, never this node's sandbox VM
		}
		seen[id] = true
		sbx, ok := byID[id]
		if !ok {
			if row, isPool := pool[id]; isPool {
				w.reconcilePoolVM(ctx, row, vm)
				continue
			}
			if vm.GetPool() {
				w.deleteOrphanPoolVM(ctx, nodeID, id)
				continue
			}
			// Never blanket-delete node inventory: an unknown VM may be
			// from another control plane or an operator.
			w.log.Warn("unknown VM preserved", "node", nodeID, "vmid", id)
			continue
		}
		if sbx.DeletedAt != nil {
			w.reconcileDeletedVM(ctx, sbx)
			continue
		}
		if sbx.State == db.StateError {
			continue // repaired in the row pass, with or without a VM
		}
		if readyState(sbx.State) && brokenVM(vm) {
			w.reconcileBrokenReady(ctx, sbx)
		}
		if readyState(sbx.State) && fencedVM(vm) {
			w.enqueueUnfence(ctx, nodeID, sbx, vm)
		}
		// A node without the feature cannot repair anything. Once it reports the
		// feature again, the next round sees the same VM.
		if readyState(sbx.State) && node.Has(db.FeatureEnvironment) && environmentStale(sbx, vm) {
			w.enqueueEnvironment(ctx, nodeID, sbx)
		}
		if sbx.State == db.StateArchived && vm.GetState() == nodev1.VMState_VM_STATE_READY {
			w.stopArchivedVM(ctx, sbx)
		}
	}
	for _, row := range poolRows {
		if ctx.Err() != nil {
			return
		}
		if row.State == db.PoolReady && !seen[row.ID] {
			w.dropMissingPoolVM(ctx, nodeID, row)
		}
	}
	for _, sbx := range rows {
		if ctx.Err() != nil {
			return
		}
		if sbx.DeletedAt != nil {
			continue
		}
		if sbx.State == db.StateError {
			// With or without a VM: a previous repair may have cleaned up
			// and then failed to release the reservation.
			w.reconcileErrorVM(ctx, sbx)
			continue
		}
		if seen[sbx.ID] || !readyState(sbx.State) {
			continue
		}
		w.reconcileBrokenReady(ctx, sbx)
	}
	w.reconcileAccess(ctx, node, ingressClosed)
}

// reconcilePoolVM checks a ready pool row against its VM: a VM that is not
// READY any more (failed, stopped) can't be taken, so the row is marked
// deleting and the pool's replacer deletes the VM and drops the row. Rows in
// any other state belong to the pool's own loop.
func (w *Worker) reconcilePoolVM(ctx context.Context, row db.PoolVM, vm *nodev1.VM) {
	if row.State != db.PoolReady || vm.GetState() == nodev1.VMState_VM_STATE_READY {
		return
	}
	err := w.store.MarkReadyPoolVMDeleting(ctx, row.ID)
	switch {
	case err == nil:
		w.log.Warn("pool VM is not ready any more; deleting it", "node", row.NodeID, "vmid", row.ID)
	case errors.Is(err, db.ErrConflict):
	default:
		w.log.Warn("pool VM repair failed", "vmid", row.ID, "reason", classify(err))
	}
}

// dropMissingPoolVM drops a ready pool row whose VM the list did not show,
// once GetVM confirms the node does not have it (a list snapshot is not
// proof) and releases its reservation.
func (w *Worker) dropMissingPoolVM(ctx context.Context, nodeID string, row db.PoolVM) {
	_, err := w.getVM(ctx, nodeID, row.ID)
	if status.Code(err) != codes.NotFound {
		return // present after all, or unproven: the next round decides
	}
	switch err := w.store.DropReadyPoolVM(ctx, row.ID); {
	case err == nil:
		w.log.Warn("pool VM is missing on its node; dropped its row", "node", nodeID, "vmid", row.ID)
	case errors.Is(err, db.ErrConflict):
	default:
		w.log.Warn("pool row drop failed", "vmid", row.ID, "reason", classify(err))
	}
}

// deleteOrphanPoolVM deletes a pool VM that has no row: it has no owner and
// holds no secret, so nothing is lost. The node's DeleteVM is idempotent.
//
// The lists it was found in are snapshots, so it checks again right before
// DeleteVM, in this order: no pool row, then no sandbox row of any owner with
// the id, then a fresh GetVM that still says pool. The order is what closes
// the race with a take: a take needs a ready row, and a missing row never
// comes back, so once the row is seen missing a take either committed before
// (its sandbox row, written in the same transaction, is seen next) or never
// happens. GetVM last catches a VM assigned meanwhile. Any doubt (a read that
// fails, a row, a VM that is not a pool VM any more) keeps the VM; the next
// poll decides.
func (w *Worker) deleteOrphanPoolVM(ctx context.Context, nodeID, id string) {
	keep := func(why string) {
		w.log.Warn("pool VM without a row kept", "node", nodeID, "vmid", id, "reason", why)
	}
	switch _, err := w.store.PoolVM(ctx, id); {
	case err == nil:
		keep("pool row appeared")
		return
	case !errors.Is(err, db.ErrNotFound):
		keep(classify(err))
		return
	}
	switch taken, err := w.store.SandboxIDExists(ctx, id); {
	case err != nil:
		keep(classify(err))
		return
	case taken:
		keep("sandbox row with its id")
		return
	}
	switch vm, err := w.getVM(ctx, nodeID, id); {
	case status.Code(err) == codes.NotFound:
		return // gone already
	case err != nil:
		keep(classify(err))
		return
	case !vm.GetPool():
		keep("not a pool VM any more")
		return
	}
	client, closer, err := w.dial(nodeID)
	if err != nil {
		return
	}
	defer closer.Close()
	dctx, cancel := context.WithTimeout(ctx, nodeInventoryTimeout)
	defer cancel()
	if _, err := client.DeleteVM(dctx, &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
		w.log.Warn("pool VM without a row not deleted yet", "node", nodeID, "vmid", id, "reason", classify(err))
		return
	}
	w.log.Info("pool VM without a row deleted", "node", nodeID, "vmid", id)
}

// The reasons of an internal stop.
const (
	reasonVMFailed        = "vm_failed"
	reasonHydrationFailed = "hydration_failed"
	reasonVMStopped       = "vm_stopped"
)

// failedVMReason is the reason of a ready-ish sandbox whose VM is
// FAILED: hydration_failed when a pending restore's VM failed with an error
// that names hydration (the node could not fetch the rest of the disk from
// the object store), vm_failed otherwise.
func failedVMReason(sbx db.Sandbox, vm *nodev1.VM) string {
	if sbx.HydrationPending && strings.Contains(strings.ToLower(vm.GetError()), "hydration") {
		return reasonHydrationFailed
	}
	return reasonVMFailed
}

// listVMs asks one gateway-bound node for its inventory, bounded so a stuck
// node cannot stall the reaper.
func (w *Worker) listVMs(ctx context.Context, nodeID string) ([]*nodev1.VM, error) {
	client, closer, err := w.dial(nodeID)
	if err != nil {
		return nil, err
	}
	defer closer.Close()
	lctx, cancel := context.WithTimeout(ctx, nodeInventoryTimeout)
	defer cancel()
	resp, err := client.ListVMs(lctx, &nodev1.ListVMsRequest{})
	if err != nil {
		return nil, err
	}
	return resp.GetVms(), nil
}

// getVM re-probes the canonical target under the guard. A list snapshot is
// not proof: a boot may have completed between ListVMs and the sandbox row
// read, so only this call may declare a VM missing or failed.
func (w *Worker) getVM(ctx context.Context, nodeID, sandboxID string) (*nodev1.VM, error) {
	client, closer, err := w.dial(nodeID)
	if err != nil {
		return nil, err
	}
	defer closer.Close()
	vctx, cancel := context.WithTimeout(ctx, nodeInventoryTimeout)
	defer cancel()
	return client.GetVM(vctx, &nodev1.GetVMRequest{SandboxId: sandboxID})
}

// reconcileDeletedVM removes a VM whose sandbox deletion is durable. The
// delete job completes the operation; this retries cleanup even if that job
// already exhausted its attempts or a stale boot raced the acceptance.
func (w *Worker) reconcileDeletedVM(ctx context.Context, sbx db.Sandbox) {
	guard, opCtx, stop, err := w.acquireReapGuard(ctx, sbx.OwnerID, sbx.ID)
	if err != nil {
		return
	}
	defer func() {
		stop()
		guard.Release(ctx)
	}()
	cur, err := w.store.SandboxAny(ctx, sbx.OwnerID, sbx.ID)
	if err != nil || cur.DeletedAt == nil {
		return
	}
	if err := w.deleteForUser(opCtx, guard, cur); err != nil {
		w.log.Warn("deleted VM cleanup pending", "sandbox", cur.ID, "reason", classify(err))
	}
}

// reconcileErrorVM finishes a terminal-error sandbox. One that was never ready
// is the rest of a failed first boot: its VM is deleted and its reservation
// released after that is confirmed. One that was ready once keeps its disk:
// while its VM exists the sandbox is archived with it, and only a VM the node
// confirms missing releases the reservation. Until either is known, nothing
// changes and the next round tries again.
func (w *Worker) reconcileErrorVM(ctx context.Context, sbx db.Sandbox) {
	guard, opCtx, stop, err := w.acquireReapGuard(ctx, sbx.OwnerID, sbx.ID)
	if err != nil {
		return
	}
	defer func() {
		stop()
		guard.Release(ctx)
	}()
	cur, err := w.store.SandboxAny(ctx, sbx.OwnerID, sbx.ID)
	if err != nil || cur.DeletedAt != nil || cur.State != db.StateError {
		return
	}
	switch err := w.deleteNeverReady(opCtx, guard, cur); {
	case err == nil:
		w.releaseCleaned(ctx, guard, opCtx, cur)
		return
	case !errors.Is(err, errDiskKept):
		w.log.Warn("VM repair cleanup pending", "sandbox", cur.ID, "reason", classify(err))
		return
	}
	vm, err := w.getVM(opCtx, derefNode(cur.NodeID), cur.ID)
	switch {
	case err == nil:
		switch vm.GetState() {
		case nodev1.VMState_VM_STATE_FAILED, nodev1.VMState_VM_STATE_STOPPED, nodev1.VMState_VM_STATE_READY:
			w.archiveKept(ctx, guard, opCtx, cur, keptReason(cur, vm))
		}
	case status.Code(err) == codes.NotFound:
		if err := w.fenceMissing(opCtx, guard, cur); err != nil {
			w.log.Warn("VM repair cleanup pending", "sandbox", cur.ID, "reason", classify(err))
			return
		}
		w.releaseCleaned(ctx, guard, opCtx, cur)
	}
}

// reconcileBrokenReady repairs a ready-ish row whose VM is missing, FAILED or
// off. Under the guard it re-reads the row and re-probes GetVM, so a stale
// ListVMs page that predates a successful boot changes nothing. A VM that
// exists still has the sandbox's disk: the sandbox is archived with it. Only a
// VM the node confirms missing ends in a terminal error.
func (w *Worker) reconcileBrokenReady(ctx context.Context, sbx db.Sandbox) {
	guard, opCtx, stop, err := w.acquireReapGuard(ctx, sbx.OwnerID, sbx.ID)
	if err != nil {
		return
	}
	defer func() {
		stop()
		guard.Release(ctx)
	}()
	cur, err := w.store.SandboxAny(ctx, sbx.OwnerID, sbx.ID)
	if err != nil || cur.DeletedAt != nil || !readyState(cur.State) {
		return
	}
	vm, err := w.getVM(opCtx, derefNode(cur.NodeID), cur.ID)
	switch {
	case err == nil && brokenVM(vm):
		w.archiveKept(ctx, guard, opCtx, cur, keptReason(cur, vm))
	case err == nil:
		// Recovered: the list snapshot was stale.
	case status.Code(err) == codes.NotFound:
		w.failMissing(ctx, guard, opCtx, cur)
	default:
		// Unproven failure; retry next round.
	}
}

// stopArchivedVM stops the running VM of an archived sandbox: node loss
// archived it while the node was away and could not stop anything. Its vCPUs
// and memory were released then, so only the node changes here. The row and the
// VM are read again under the guard, which a resume holds while it starts the
// VM. A failed StopVM is repeated in the next round.
func (w *Worker) stopArchivedVM(ctx context.Context, sbx db.Sandbox) {
	guard, opCtx, stop, err := w.acquireReapGuard(ctx, sbx.OwnerID, sbx.ID)
	if err != nil {
		return
	}
	defer func() {
		stop()
		guard.Release(ctx)
	}()
	cur, err := w.store.SandboxAny(ctx, sbx.OwnerID, sbx.ID)
	if err != nil || cur.DeletedAt != nil || cur.State != db.StateArchived || derefNode(cur.NodeID) != derefNode(sbx.NodeID) {
		return
	}
	vm, err := w.getVM(opCtx, derefNode(cur.NodeID), cur.ID)
	if err != nil || vm.GetState() != nodev1.VMState_VM_STATE_READY {
		return
	}
	if _, err := w.stopVMConfirmed(opCtx, derefNode(cur.NodeID), cur.ID, 0); err != nil {
		w.log.Warn("running VM of an archived sandbox not stopped yet", "sandbox", cur.ID,
			"node", derefNode(cur.NodeID), "reason", classify(err))
		return
	}
	w.log.Info("running VM of an archived sandbox stopped; its disk is kept", "sandbox", cur.ID, "node", derefNode(cur.NodeID))
}

// brokenVM reports whether a ready-ish sandbox's VM needs the server to
// archive it: it failed, or it is off without the node's self-fence having
// stopped it (a fenced VM is started again instead).
func brokenVM(vm *nodev1.VM) bool {
	switch vm.GetState() {
	case nodev1.VMState_VM_STATE_FAILED:
		return true
	case nodev1.VMState_VM_STATE_STOPPED:
		return !fencedVM(vm)
	default:
		return false
	}
}

// keptReason is the reason of the internal stop that archives sbx, whose VM is
// vm. An error row keeps the reason it already has: that is why the sandbox
// went down, and the node may have forgotten it or be running the VM again.
// Otherwise it is vm_stopped for a VM that is off, and what failed it for any
// other.
func keptReason(sbx db.Sandbox, vm *nodev1.VM) string {
	if sbx.State == db.StateError && sbx.ErrorReason != "" {
		return sbx.ErrorReason
	}
	if vm.GetState() == nodev1.VMState_VM_STATE_STOPPED {
		return reasonVMStopped
	}
	return failedVMReason(sbx, vm)
}

// archiveKept accepts the internal stop of a sandbox whose VM is broken, or
// cannot get its environment, but still has its disk. The stop job then confirms the VM off and archives the
// sandbox; nothing here touches the node. A row that changed since it was read
// is left for the next round.
func (w *Worker) archiveKept(ctx context.Context, guard *db.SandboxGuard, opCtx context.Context, sbx db.Sandbox, reason string) {
	if guard.Err() != nil || opCtx.Err() != nil || !CanTransition(sbx.State, db.StateArchiving) {
		return
	}
	_, _, err := w.store.AcceptInternalStop(ctx, db.InternalStopParams{
		Owner: sbx.OwnerID, SandboxID: sbx.ID, ExpectedVersion: sbx.Version, Reason: reason,
	})
	switch {
	case err == nil:
		w.log.Warn("sandbox cannot run on; archiving it with its disk",
			"sandbox", sbx.ID, "node", derefNode(sbx.NodeID), "reason", reason)
	case errors.Is(err, db.ErrNotFound), errors.Is(err, db.ErrConflict), errors.Is(err, db.ErrInvalidState):
	default:
		w.log.Warn("internal stop acceptance failed", "sandbox", sbx.ID, "reason", classify(err))
	}
}

// failMissing turns a ready-ish sandbox whose VM the node confirmed missing
// into a terminal error, then fences the id and releases the reservation. The
// guard is held and the row has been re-read under it.
func (w *Worker) failMissing(ctx context.Context, guard *db.SandboxGuard, opCtx context.Context, sbx db.Sandbox) {
	if !CanTransition(sbx.State, db.StateError) {
		return
	}
	_, err := w.store.TransitionSandbox(ctx, db.TransitionParams{
		SandboxID:       sbx.ID,
		Owner:           sbx.OwnerID,
		FromStates:      []db.SandboxState{sbx.State},
		ExpectedVersion: sbx.Version,
		To:              db.StateError,
		ErrorReason:     "vm_missing",
	})
	switch {
	case errors.Is(err, db.ErrNotFound), errors.Is(err, db.ErrConflict):
		return
	case err != nil:
		w.log.Warn("VM repair transition failed", "sandbox", sbx.ID, "reason", classify(err))
		return
	}
	if err := w.fenceMissing(opCtx, guard, sbx); err != nil {
		w.log.Warn("VM repair cleanup pending", "sandbox", sbx.ID, "reason", classify(err))
		return
	}
	w.releaseCleaned(ctx, guard, opCtx, sbx)
}

// releaseCleaned releases the reservation and snapshot pin of a sandbox whose
// VM the node just confirmed gone, unless the guard was lost meanwhile: the
// next round then repeats the idempotent cleanup.
func (w *Worker) releaseCleaned(ctx context.Context, guard *db.SandboxGuard, opCtx context.Context, sbx db.Sandbox) {
	if guard.Err() != nil || opCtx.Err() != nil {
		return
	}
	if err := w.store.ReleaseSandboxReservation(ctx, sbx.OwnerID, sbx.ID); err != nil {
		w.log.Warn("VM repair release failed", "sandbox", sbx.ID, "reason", classify(err))
		return
	}
	w.releaseSnapshotPin(ctx, sbx.OwnerID, sbx.ID)
}

// readyState lists the states in which a sandbox should have a working VM.
func readyState(state db.SandboxState) bool {
	switch state {
	case db.StateReady, db.StateIdle, db.StateRunning:
		return true
	default:
		return false
	}
}
