package lifecycle

// Self-fence. A node that has heard nothing from the server for its
// self_fence_seconds S stops every running VM, keeps the disks and marks the
// VMs fenced (VM.fenced_at_unix_ms). Node loss may move the sandboxes of a
// node not observed for the grace; the fence must fire before that, so the
// lost node no longer runs a copy of a sandbox that runs elsewhere. The
// reaper warns about nodes whose S does not fit.
//
// When the node returns, a sandbox that moved has an open eviction and VM
// reconciliation deletes the copy first. A sandbox that did not move is still
// ready on that node with a STOPPED, fenced VM: reconciliation enqueues one
// sandbox.unfence job per fence, which starts the VM again with StartVM. The
// sandbox state never changes; detached processes are LOST, as after any
// stop.

import (
	"context"
	"encoding/json/v2"
	"errors"
	"slices"
	"strconv"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/server/nodegateway"
)

const (
	// selfFenceMargin is what the node-loss grace keeps after the fence:
	// the server's last observation of a node can be one inventory poll
	// older than the node's last contact, plus slack for stopping VMs.
	selfFenceMargin = nodegateway.DefaultInventoryInterval + 15*time.Second
	// selfFenceCheck is how often a node checks its fence, so the fence
	// fires at most S plus this after the last contact.
	selfFenceCheck = time.Second

	eventSandboxFenceResumed      = "sandbox.fence_resumed"
	eventSandboxFenceResumeFailed = "sandbox.fence_resume_failed"
	fenceResumeFailedEventData    = `{"code":"start_failed"}`
)

// reapSelfFence checks every node's reported self-fence against the
// node-loss grace. It applies only while node loss is on (an object store
// and a positive grace): without node loss nothing moves, so a running copy
// on a cut-off node is the only one.
func (w *Worker) reapSelfFence(ctx context.Context) {
	if w.objectStore == nil || w.nodeLostAfter <= 0 {
		return
	}
	nodes, err := w.store.Nodes(ctx)
	if err != nil {
		w.log.Warn("self-fence node list failed", "reason", classify(err))
		return
	}
	w.checkSelfFence(nodes)
}

// checkSelfFence warns once per node and value about a node without a
// self-fence (S is 0 or not reported) and about one whose fence fires too
// late, when not S + 1 s <= grace - margin. A value that fits clears the
// node's entry, so a later bad value warns again.
func (w *Worker) checkSelfFence(nodes []db.Node) {
	budget := w.nodeLostAfter - selfFenceMargin
	limit := floorSeconds(budget - selfFenceCheck) // the largest S that fits
	for _, n := range nodes {
		var (
			value any = "unreported"
			key       = "unreported"
			msg   string
		)
		if n.SelfFenceSeconds != nil {
			s := *n.SelfFenceSeconds
			value, key = s, strconv.FormatUint(uint64(s), 10)
		}
		switch s := n.SelfFenceSeconds; {
		case s == nil || *s == 0:
			msg = "node has no self-fence: a node cut off from the server keeps running copies that node loss moves elsewhere"
		case time.Duration(*s)*time.Second+selfFenceCheck > budget:
			msg = "self-fence fires after node loss may move its sandboxes"
		default:
			w.fenceWarned.forget(n.ID)
			continue
		}
		if w.fenceWarned.mark(n.ID, key) {
			w.log.Warn(msg, "node", n.ID, "self_fence_seconds", value,
				"grace", w.nodeLostAfter, "limit", limit)
		}
	}
}

// floorSeconds is d in whole seconds, rounded down.
func floorSeconds(d time.Duration) int64 {
	s := int64(d / time.Second)
	if d < 0 && d%time.Second != 0 {
		s--
	}
	return s
}

// fencedVM reports whether the node's self-fence stopped vm.
func fencedVM(vm *nodev1.VM) bool {
	return vm.GetState() == nodev1.VMState_VM_STATE_STOPPED && vm.GetFencedAtUnixMs() != 0
}

// enqueueUnfence asks for one sandbox.unfence job for a ready-ish sandbox
// on nodeID whose VM vm is fenced. There is at most one job per fence: when
// an earlier job already answered this fenced_at and the VM is still
// fenced, it could not be restarted, and only a stop and resume recovers it.
func (w *Worker) enqueueUnfence(ctx context.Context, nodeID string, sbx db.Sandbox, vm *nodev1.VM) {
	if derefNode(sbx.NodeID) != nodeID {
		return
	}
	fencedAt := vm.GetFencedAtUnixMs()
	added, spent, err := w.store.EnqueueUnfenceJob(ctx, sbx.OwnerID, sbx.ID, db.UnfencePayload{
		NodeID:         nodeID,
		Generation:     sbx.LifecycleGeneration,
		FencedAtUnixMs: fencedAt,
	})
	switch {
	case err != nil:
		w.log.Warn("unfence enqueue failed", "sandbox", sbx.ID, "node", nodeID, "reason", classify(err))
	case added:
		w.log.Info("fenced VM found; restarting it", "sandbox", sbx.ID, "node", nodeID)
	case spent:
		if w.unfenceWarned.mark(sbx.ID, strconv.FormatInt(fencedAt, 10)) {
			w.log.Warn("fenced VM could not be restarted; stop and resume the sandbox",
				"sandbox", sbx.ID, "node", nodeID)
		}
	}
}

// unfenceSandbox starts again the fenced VM of a ready-ish sandbox that
// stayed on its node, under the per-sandbox guard, and fences its outcome
// event with the job lease. If the sandbox left ready-ish, was deleted, moved
// nodes, booted a newer generation or has an evicted copy on that node, or
// the VM is no longer fenced, the job finishes without touching the node; a
// VM already READY with its environment is a success. UNAVAILABLE retries with backoff up to the
// job's max attempts; any other StartVM failure records
// sandbox.fence_resume_failed with the fixed start_failed code and finishes.
// The sandbox state never changes, unless the node answers that it cannot apply
// the sandbox's environment: then it is archived with its disk.
func (w *Worker) unfenceSandbox(ctx context.Context, job db.Job, lease *Lease) error {
	if job.SandboxID == nil || *job.SandboxID == "" {
		return permanent("missing sandbox id")
	}
	owner, sandboxID := job.OwnerID, *job.SandboxID
	var p db.UnfencePayload
	if err := json.Unmarshal([]byte(job.Payload), &p); err != nil || p.NodeID == "" || p.FencedAtUnixMs == 0 {
		return permanent("invalid unfence payload")
	}

	sbx, err := w.store.SandboxAny(ctx, owner, sandboxID)
	if errors.Is(err, db.ErrNotFound) {
		return permanent("sandbox missing")
	}
	if err != nil {
		return retry("sandbox read failed", w.backoff(job.Attempts))
	}
	if !unfenceTargetMatches(sbx, p) {
		return nil
	}

	guard, opCtx, stopGuard, err := w.acquireGuarded(ctx, lease, owner, sandboxID)
	if err != nil {
		if lease.Lost() || ctx.Err() != nil {
			return nil
		}
		return retry("sandbox guard unavailable", w.backoff(job.Attempts))
	}
	defer func() {
		stopGuard()
		guard.Release(ctx)
	}()

	sbx, err = w.store.SandboxAny(ctx, owner, sandboxID)
	if errors.Is(err, db.ErrNotFound) {
		return permanent("sandbox missing")
	}
	if err != nil {
		return retry("sandbox read failed", w.backoff(job.Attempts))
	}
	if !unfenceTargetMatches(sbx, p) {
		return nil
	}
	evicted, err := w.store.OpenEvictionNodes(ctx, owner, sandboxID)
	if err != nil {
		return retry("eviction read failed", w.backoff(job.Attempts))
	}
	if slices.Contains(evicted, p.NodeID) {
		return nil // that copy is orphaned: reconciliation deletes it
	}

	client, closer, err := w.dial(p.NodeID)
	if err != nil {
		return w.unfenceUnavailable(ctx, job, lease, sbx, "node gateway unavailable")
	}
	defer closer.Close()

	vctx, vcancel := context.WithTimeout(opCtx, nodeInventoryTimeout)
	vm, err := client.GetVM(vctx, &nodev1.GetVMRequest{SandboxId: sbx.ID})
	vcancel()
	switch {
	case lease.Lost() || ctx.Err() != nil:
		return nil
	case status.Code(err) == codes.NotFound:
		return nil // the missing-VM repair of reconciliation decides
	case status.Code(err) == codes.Unavailable:
		return w.unfenceUnavailable(ctx, job, lease, sbx, classify(err))
	case err != nil:
		return retry("vm read failed", w.backoff(job.Attempts))
	case vm.GetState() == nodev1.VMState_VM_STATE_READY && job.Attempts <= 1 && !environmentStale(sbx, vm):
		return nil // already running again
	case vm.GetState() == nodev1.VMState_VM_STATE_READY:
		// Started by an attempt of this job before this one, or by somebody who
		// did not finish: the rest is still to do.
		return w.finishUnfence(ctx, opCtx, guard, p, environmentBoot{
			job: job, lease: lease, guard: guard, client: client, sbx: sbx, vm: vm,
		})
	case !fencedVM(vm):
		return nil // not ours: a stop, a failure or a boot in progress
	}

	boot, err := w.bootOptions(opCtx, client, sbx)
	if done, err := w.bootOptionsFailed(ctx, job, lease, guard, err); done {
		return err
	}
	if err != nil {
		w.log.Warn("fenced VM cannot be restarted", "sandbox", sbx.ID, "node", p.NodeID, "reason", err.Error())
		return w.recordUnfenceOutcome(ctx, job, lease, owner, sandboxID, db.EventInput{
			Type: eventSandboxFenceResumeFailed,
			Data: fenceResumeFailedEventData,
		})
	}
	b := environmentBoot{job: job, lease: lease, guard: guard, client: client, sbx: sbx}
	if !boot.feature {
		// The VM gets its variables as its own env. Nothing in it shows that
		// afterwards, so it is recorded before the boot: an attempt that finds the
		// VM running after this one died must not guess.
		switch err := w.recordEnvironment(ctx, b, db.EnvironmentRecord{Delivery: db.EnvDeliveryVM}); {
		case errors.Is(err, errStartSuperseded):
			return nil
		case err != nil:
			return err
		}
	}
	bootCtx, bootCancel := context.WithTimeout(opCtx, w.bootTimeout)
	vm, err = client.StartVM(bootCtx, startVMRequest(sbx.ID, sbx.Reserved, boot))
	bootCancel()

	if guard.Err() != nil {
		// The outcome is unproven; StartVM is idempotent, so redelivery
		// observes READY or the fence again.
		return retry("sandbox guard lost", w.backoff(job.Attempts))
	}
	if lease.Lost() || ctx.Err() != nil {
		return nil
	}
	if err != nil {
		if status.Code(err) == codes.Unavailable {
			return w.unfenceUnavailable(ctx, job, lease, sbx, classify(err))
		}
		w.log.Warn("fenced VM restart failed", "sandbox", sbx.ID, "node", p.NodeID, "reason", classify(err))
		return w.recordUnfenceOutcome(ctx, job, lease, owner, sandboxID, db.EventInput{
			Type: eventSandboxFenceResumeFailed,
			Data: fenceResumeFailedEventData,
		})
	}
	if vm.GetSandboxId() != sbx.ID || vm.GetState() != nodev1.VMState_VM_STATE_READY {
		w.log.Warn("fenced VM restart returned a non-ready VM",
			"sandbox", sbx.ID, "node", p.NodeID, "vm_state", vm.GetState().String())
		return w.recordUnfenceOutcome(ctx, job, lease, owner, sandboxID, db.EventInput{
			Type: eventSandboxFenceResumeFailed,
			Data: fenceResumeFailedEventData,
		})
	}
	b.vm = vm
	return w.finishUnfence(ctx, opCtx, guard, p, b)
}

// finishUnfence puts the environment in force in the restarted VM, opens it and
// records the outcome. A node that went away is tried again; after the last
// attempt VM reconciliation finishes the rest.
func (w *Worker) finishUnfence(ctx, opCtx context.Context, guard *db.SandboxGuard, p db.UnfencePayload, b environmentBoot) error {
	in, err := w.restoreEnvironment(ctx, opCtx, guard, b)
	if err != nil || !in {
		return err
	}
	w.log.Info("fenced VM restarted", "sandbox", b.sbx.ID, "node", p.NodeID)
	// The fence stopped the VM, which ended its publications.
	w.republishRawPorts(opCtx, b.sbx.OwnerID, b.sbx.ID)
	return w.recordUnfenceOutcome(ctx, b.job, b.lease, b.sbx.OwnerID, b.sbx.ID, db.EventInput{
		Type: eventSandboxFenceResumed,
	})
}

// unfenceUnavailable retries a transient node or gateway failure with
// backoff, and records sandbox.fence_resume_failed when the final attempt is
// exhausted.
func (w *Worker) unfenceUnavailable(ctx context.Context, job db.Job, lease *Lease, sbx db.Sandbox, reason string) error {
	if job.Attempts < job.MaxAttempts {
		return retry(reason, w.backoff(job.Attempts))
	}
	w.log.Warn("fenced VM restart exhausted retries",
		"sandbox", sbx.ID, "node", derefNode(sbx.NodeID), "reason", reason)
	if err := w.recordUnfenceOutcome(ctx, job, lease, sbx.OwnerID, sbx.ID, db.EventInput{
		Type: eventSandboxFenceResumeFailed,
		Data: fenceResumeFailedEventData,
	}); err != nil {
		return err
	}
	return retry(reason, w.backoff(job.Attempts))
}

// recordUnfenceOutcome writes one unfence event fenced by the worker's live
// job lease. A lost claim or deleted sandbox finishes quietly; a transient
// database error retries.
func (w *Worker) recordUnfenceOutcome(ctx context.Context, job db.Job, lease *Lease, owner uuid.UUID, sandboxID string, ev db.EventInput) error {
	if lease.Lost() || ctx.Err() != nil {
		return nil
	}
	err := w.store.RecordUnfenceEvent(ctx, job.ID, w.workerID, job.LeaseToken, owner, sandboxID, ev)
	switch {
	case err == nil, errors.Is(err, db.ErrJobNotLeased), errors.Is(err, db.ErrNotFound):
		return nil
	default:
		return retry("unfence event write failed", w.backoff(job.Attempts))
	}
}

// unfenceTargetMatches reports whether the canonical sandbox row is still the
// same live, ready-ish boot on the node whose VM was fenced.
func unfenceTargetMatches(sbx db.Sandbox, p db.UnfencePayload) bool {
	if sbx.DeletedAt != nil || !readyState(sbx.State) {
		return false
	}
	if sbx.NodeID == nil || *sbx.NodeID != p.NodeID {
		return false
	}
	return sbx.LifecycleGeneration == p.Generation
}
