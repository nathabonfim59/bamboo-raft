package lifecycle

// The environment of a sandbox that runs. Its VM can lose its RAM without a
// start: a self-fence that is lifted, a reset, a guest that reboots itself, a
// node that restarts. Then the VM is READY and has no environment, or is still
// held because the worker that booted it died.
//
// The two paths that boot such a VM themselves (fence.go, recover.go) put the
// environment in force right after. For everything else VM reconciliation
// compares the node's inventory with the rows and enqueues one
// sandbox.environment job.
//
// None of the three ever stops a sandbox because its node cannot be reached:
// nothing is known about the sandbox then, and reconciliation sees the VM again
// when the node is back. Only an environment that the node answers it cannot
// apply ends in an internal stop, with the disk kept.

import (
	"context"
	"encoding/json/v2"
	"errors"
	"strconv"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// environmentStale reports whether a ready-ish sandbox's VM runs without the
// environment its row says, with its ingress still held, or with a version that
// an unfinished upgrade may have put in force (the mark ends with the VM's RAM:
// every record of a new boot clears it). A pinned (or noEnv)
// sandbox whose row never had a revision was started by a server of a build before
// this one, which knows no environments, or on a node that got the feature since.
func environmentStale(sbx db.Sandbox, vm *nodev1.VM) bool {
	if vm.GetState() != nodev1.VMState_VM_STATE_READY {
		return false
	}
	if sbx.EnvApplyingVersionID != nil {
		// An upgrade's call may have put another version in force than the pin's
		// whatever revision the VM reports: a lost answer leaves them equal.
		return true
	}
	switch sbx.EnvDelivery {
	case db.EnvDeliveryApplied:
		return vm.GetIngressHeld() || vm.GetEnvironmentRevision() != uint64(sbx.EnvironmentRevision)
	case db.EnvDeliveryVM:
		return vm.GetIngressHeld() || sbx.EnvironmentRevision == 0 && (sbx.EnvironmentVersionID != nil || sbx.NoEnv)
	default:
		return vm.GetIngressHeld()
	}
}

// enqueueEnvironment asks for one repair of a ready-ish sandbox on nodeID. While
// one is queued or running there is no second. The job reads everything again: a
// revision is committed before it is applied, so a VM that is behind is normal
// while another job works.
func (w *Worker) enqueueEnvironment(ctx context.Context, nodeID string, sbx db.Sandbox) {
	if derefNode(sbx.NodeID) != nodeID {
		return
	}
	payload, err := json.Marshal(db.EnvironmentPayload{NodeID: nodeID, Generation: sbx.LifecycleGeneration})
	if err != nil {
		return
	}
	_, added, err := w.store.EnqueueJobIfAbsent(ctx, db.JobInput{
		Kind: db.JobEnvironment, OwnerID: sbx.OwnerID, SandboxID: &sbx.ID, Payload: string(payload),
	})
	switch {
	case err != nil:
		w.log.Warn("environment repair enqueue failed", "sandbox", sbx.ID, "node", nodeID, "reason", classify(err))
	case added:
		w.log.Info("VM without its environment found; applying it again", "sandbox", sbx.ID, "node", nodeID)
	}
}

// repairEnvironment is the sandbox.environment job. It never retries: when it
// cannot finish, the next round of VM reconciliation enqueues another one if one
// is still needed.
func (w *Worker) repairEnvironment(ctx context.Context, job db.Job, lease *Lease) error {
	if job.SandboxID == nil || *job.SandboxID == "" {
		return permanent("missing sandbox id")
	}
	var p db.EnvironmentPayload
	if err := json.Unmarshal([]byte(job.Payload), &p); err != nil || p.NodeID == "" {
		return permanent("invalid environment payload")
	}
	guard, opCtx, stopGuard, err := w.acquireEnvironmentGuard(lease, job.OwnerID, *job.SandboxID)
	if err != nil {
		if p.Target != nil && lease.Context().Err() == nil {
			// Other work holds the sandbox. A lost lease writes nothing: the job
			// is somebody else's now.
			w.upgradeFailed(ctx, db.Sandbox{ID: *job.SandboxID, OwnerID: job.OwnerID}, *p.Target, db.UpgradeReasonBusy)
		}
		return nil
	}
	defer func() {
		stopGuard()
		guard.Release(ctx)
	}()
	sbx, err := w.store.SandboxAny(ctx, job.OwnerID, *job.SandboxID)
	if err != nil || sbx.DeletedAt != nil {
		return nil
	}
	if p.Target != nil && sbx.State == db.StateArchived {
		w.moveStopped(ctx, sbx, *p.Target) // stopped since the request was accepted
		return nil
	}
	if !readyState(sbx.State) || derefNode(sbx.NodeID) != p.NodeID || sbx.LifecycleGeneration != p.Generation {
		if p.Target != nil {
			w.upgradeFailed(ctx, sbx, *p.Target, db.UpgradeReasonUnavailable)
		}
		return nil
	}
	client, closer, err := w.dial(p.NodeID)
	if err != nil {
		if p.Target != nil {
			w.upgradeFailed(ctx, sbx, *p.Target, db.UpgradeReasonUnavailable)
		}
		return nil
	}
	defer closer.Close()
	vctx, cancel := context.WithTimeout(opCtx, nodeInventoryTimeout)
	vm, err := client.GetVM(vctx, &nodev1.GetVMRequest{SandboxId: sbx.ID})
	cancel()
	if err != nil || vm.GetState() != nodev1.VMState_VM_STATE_READY {
		if p.Target != nil {
			w.upgradeFailed(ctx, sbx, *p.Target, db.UpgradeReasonUnavailable)
		}
		return nil
	}
	boot := environmentBoot{job: job, lease: lease, guard: guard, client: client, sbx: sbx, vm: vm}
	if environmentStale(sbx, vm) {
		// A repair first. A job that was meant as an upgrade and came too late
		// ends here: it is a repair, as the one that was not queued would have been.
		in, err := w.restoreEnvironment(ctx, opCtx, guard, boot)
		if err != nil {
			w.log.Warn("environment not applied again; reconciliation tries later", "sandbox", sbx.ID, "reason", classifyStart(err))
		}
		if p.Target == nil {
			return nil
		}
		if err != nil || !in {
			w.upgradeFailed(ctx, sbx, *p.Target, db.UpgradeReasonUnavailable)
			return nil
		}
		if boot.sbx, err = w.store.SandboxAny(ctx, job.OwnerID, sbx.ID); err != nil {
			return nil
		}
	}
	switch {
	case p.Target != nil:
		w.upgradeRunning(ctx, opCtx, boot, *p.Target, p.NotAfterMs)
	case p.Credentials:
		// Not stale (a stale one was repaired above, with the profile as it
		// is now): the VM has the set, but its credentials changed.
		w.redeliverCredentials(ctx, opCtx, boot)
	}
	return nil
}

// restoreEnvironment puts the environment of a ready-ish sandbox in force in its
// running VM again and opens its ingress if it is held. in reports that it is. On a
// node without the feature nothing can be applied and nothing is recorded: whoever
// booted the VM with its variables did that. A set that cannot be applied ends in an internal stop,
// without an error; nothing else does. The error is a [RetryError]: the link, the
// guest, the database or the guard failed, and the sandbox is as it was.
func (w *Worker) restoreEnvironment(ctx, opCtx context.Context, guard *db.SandboxGuard, b environmentBoot) (in bool, _ error) {
	ictx, cancel := context.WithTimeout(opCtx, w.cleanupTimeout)
	info, err := b.client.Info(ictx, &nodev1.InfoRequest{})
	cancel()
	if err != nil {
		return false, retry(classify(err), w.backoff(b.job.Attempts))
	}
	b.feature = info.GetEnvironment()
	if !b.feature {
		return true, nil // the VM's own env is all such a node knows, and it holds nothing
	}
	_, err = w.startEnvironment(ctx, opCtx, b)
	if failed, ok := errors.AsType[*environmentError](err); ok {
		// The version may have moved since the caller read it.
		cur, err := w.store.SandboxAny(ctx, b.sbx.OwnerID, b.sbx.ID)
		if err != nil {
			return false, retry("sandbox read failed", w.backoff(b.job.Attempts))
		}
		// A VM that is open and may hold a version that an upgrade put in force
		// is never stopped for it: people are in it. A held one is, as for any
		// repair: nobody can get in.
		inUse := cur.EnvApplyingVersionID != nil && !b.vm.GetIngressHeld()
		switch {
		case cur.DeletedAt != nil || !readyState(cur.State) || cur.LifecycleGeneration != b.sbx.LifecycleGeneration:
		case inUse:
			// Silent, every round would try again: say it once per revision.
			if w.wayBackWarned.mark(cur.ID, strconv.FormatInt(cur.EnvironmentRevision, 10)) {
				w.log.Warn("the pinned environment is refused while people may be in the sandbox; it is left running",
					"sandbox", cur.ID, "reason", failed.reason)
			}
		default:
			w.archiveKept(ctx, guard, opCtx, cur, failed.reason)
		}
		return false, nil
	}
	if errors.Is(err, errStartSuperseded) || errors.Is(err, errBootEnded) {
		return false, nil // a stop, a newer boot or another repair owns it
	}
	return err == nil, err
}

// classifyStart is [classify] for an error of [Worker.startEnvironment], whose
// [RetryError] already holds a safe reason.
func classifyStart(err error) string {
	if re, ok := errors.AsType[*RetryError](err); ok {
		return re.Reason
	}
	return classify(err)
}
