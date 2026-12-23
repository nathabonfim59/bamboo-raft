package lifecycle

// Deletion steps (D13): the lifecycle role runs the steps of accepted
// deletions. A loop claims due steps with a lease, renews it while the step
// runs and records the outcome under the lease's token: done with evidence
// after the check that proves it, or waiting again with a reason. Evidence
// holds counts, times and kinds only, never a name, a path or user text; its
// "at" is stamped by the database when the step is done.

import (
	"context"
	"errors"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog/collector"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Deletion step timing defaults.
const (
	// DefaultDeletionPoll is how often the loop looks for due steps when it
	// found none.
	DefaultDeletionPoll = 2 * time.Second
	// DefaultDeletionLease is a runner's hold on one step; it is renewed
	// every third of it.
	DefaultDeletionLease = 60 * time.Second
	// DefaultDeletionListTimeout bounds one listing of a sandbox's output
	// objects.
	DefaultDeletionListTimeout = 5 * time.Minute
	// DefaultDeletionWebhookWait is how long after the fence the records step
	// waits for the sandbox's webhook deliveries (db.EraseRecordsParams).
	DefaultDeletionWebhookWait = time.Hour

	eraseTimeout       = 5 * time.Minute // one EraseSandbox call
	deletionRetryMin   = 5 * time.Second
	deletionRetryMax   = 10 * time.Minute
	deletionOfflineMax = time.Minute // an away node is asked again this often
	deletionUpgradeGap = 10 * time.Minute
	dependencyRecheck  = 15 * time.Second
	outputBatch        = 1000
	outputPasses       = 3     // listings in one attempt while objects keep turning up
	maxListedKeys      = 10000 // per listing; more is never an empty listing
)

// deletionRunner runs one attempt of a claimed step and says how it ended.
// ctx ends when the step's lease is lost or the worker stops; an outcome
// computed after that is not recorded.
type deletionRunner func(ctx context.Context, st db.ClaimedDeletionStep) db.StepOutcome

// nodeEvidence is the evidence of a node step.
type nodeEvidence struct {
	// Kind is "erase" (EraseSandbox found nothing left) or "forgotten" (the
	// operator declared the node destroyed).
	Kind        string     `json:"kind"`
	Remaining   *uint32    `json:"remaining,omitzero"`
	ForgottenAt *time.Time `json:"forgottenAt,omitzero"`
}

// outputEvidence is the evidence of the output step.
type outputEvidence struct {
	RowsDeleted    int64 `json:"rowsDeleted"`
	ObjectsDeleted int64 `json:"objectsDeleted"`
	Rows           int64 `json:"rows"`
	Objects        int64 `json:"objects"`
	// ObjectStore is false on an install without one: there is nothing to
	// list, and nothing was ever uploaded.
	ObjectStore bool `json:"objectStore"`
	// QuietFrom is the fence plus the quiet window; ListStartedAt, at or
	// after it, is when the listing that found nothing began (database time).
	QuietFrom     time.Time  `json:"quietFrom"`
	ListStartedAt *time.Time `json:"listStartedAt,omitzero"`
}

// recordsEvidence is the evidence of the records step: what went, and the
// sum of what a recount found afterwards (always 0).
type recordsEvidence struct {
	Deleted   db.RecordCounts `json:"deleted"`
	Remaining int64           `json:"remaining"`
}

// noticeEvery limits each kind of deletion log line to one a minute.
type noticeEvery struct {
	mu   sync.Mutex
	last map[string]time.Time
}

// due reports whether a line of kind may be logged now, and if so counts it.
func (n *noticeEvery) due(kind string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if t, ok := n.last[kind]; ok && time.Since(t) < time.Minute {
		return false
	}
	if n.last == nil {
		n.last = map[string]time.Time{}
	}
	n.last[kind] = time.Now()
	return true
}

// deletionLoop runs due steps until ctx ends.
func (w *Worker) deletionLoop(ctx context.Context) {
	for ctx.Err() == nil {
		n, err := w.RunDeletionSteps(ctx)
		if err != nil && ctx.Err() == nil && w.deletionNotice.due("loop") {
			w.log.Warn("deletion steps: claim failed; trying again", "reason", classify(err))
		}
		if n > 0 {
			continue
		}
		t := time.NewTimer(w.deletionPoll)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-w.deletionWake:
		case <-t.C:
		}
		t.Stop()
	}
}

// wakeDeletions makes the deletion loop look for due steps now.
func (w *Worker) wakeDeletions() {
	select {
	case w.deletionWake <- struct{}{}:
	default:
	}
}

// RunDeletionSteps claims and runs due steps one after another until none is
// due, and returns how many it ran. Tests call it instead of Run.
func (w *Worker) RunDeletionSteps(ctx context.Context) (int, error) {
	kinds := make([]db.DeletionStepKind, 0, len(w.deletionRunners))
	for k := range w.deletionRunners {
		kinds = append(kinds, k)
	}
	n := 0
	for ctx.Err() == nil {
		st, err := w.store.ClaimDeletionStep(ctx, w.workerID, w.deletionLease, kinds)
		if errors.Is(err, db.ErrNotFound) {
			return n, nil
		}
		if err != nil {
			return n, err
		}
		w.runDeletionStep(ctx, st)
		n++
	}
	return n, ctx.Err()
}

// runDeletionStep runs one claimed step under its lease and records the
// outcome. A lost lease or a stopping worker records nothing: the step is
// claimed again when the lease ends.
func (w *Worker) runDeletionStep(ctx context.Context, st db.ClaimedDeletionStep) {
	run, ok := w.deletionRunners[st.Kind]
	if !ok {
		return // claimed by key for a kind this build does not run; the lease ends
	}
	stepCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var wg sync.WaitGroup
	stopRenew := make(chan struct{})
	wg.Go(func() {
		t := time.NewTicker(w.deletionLease / 3)
		defer t.Stop()
		for {
			select {
			case <-stopRenew:
				return
			case <-stepCtx.Done():
				return
			case <-t.C:
				err := w.store.RenewDeletionStep(stepCtx, st.DeletionStepKey, st.Token, w.deletionLease)
				if errors.Is(err, db.ErrStepLeaseLost) {
					cancel(err)
					return
				}
			}
		}
	})
	out := run(stepCtx, st)
	close(stopRenew)
	wg.Wait()
	if stepCtx.Err() != nil {
		return // lease lost or worker stopping: the outcome may rest on a cut call
	}
	if st.Operation.Kind == db.DeletionSandbox && st.Operation.ReleasedAt == nil && !out.Release {
		// A sandbox without a node holds no node's capacity: nothing waits
		// for a node's proof before its counters go.
		if sbx, err := w.store.SandboxAny(ctx, st.OwnerID, st.Operation.TargetID); err == nil && sbx.NodeID == nil {
			out.Release = true
		}
	}
	res, err := w.store.SettleDeletionStep(ctx, st.DeletionStepKey, st.Token, out)
	if err != nil {
		if !errors.Is(err, db.ErrStepLeaseLost) && w.deletionNotice.due("settle") {
			w.log.Warn("deletion steps: an outcome was not recorded; the step runs again", "reason", classify(err))
		}
		return
	}
	if st.Operation.Kind == db.DeletionSandbox && (res.Released || res.Operation.Status == db.DeletionCompleted) {
		w.releaseSnapshotPin(ctx, st.OwnerID, st.Operation.TargetID)
	}
}

// deletionBackoff is the wait before attempt n+1 of a step: 5 s doubling to
// at most limit.
func deletionBackoff(attempts int, limit time.Duration) time.Duration {
	d := deletionRetryMin
	for range min(attempts, 16) {
		d *= 2
		if d >= limit {
			return limit
		}
	}
	return min(d, limit)
}

// failed is the outcome of an attempt that proved nothing.
func failed(st db.ClaimedDeletionStep) db.StepOutcome {
	return db.StepOutcome{Wait: db.WaitFailed, Delay: deletionBackoff(st.Attempts, deletionRetryMax)}
}

// --- node -----------------------------------------------------------------------

// eraseOnNode runs EraseSandbox on the step's node (its target) under the
// sandbox's guard, which also holds off a boot of this process that is still
// under way. Only remaining_items = 0 proves the erase. The sandbox's own node
// (the one its reservation is on) returns the reservation with its proof. A
// forgotten node is done with evidence of that kind; an away node waits; a
// node without EraseSandbox deletes the VM (the own node then returns the
// reservation: the VM is gone) and waits for its upgrade.
func (w *Worker) eraseOnNode(ctx context.Context, st db.ClaimedDeletionStep) db.StepOutcome {
	owner, sandboxID, nodeID := st.OwnerID, st.Operation.TargetID, st.Target
	// The key goes first, then the file: wait for the memory step of this
	// operation (it wakes this step when it is done).
	open, err := w.store.DeletionStepOpen(ctx, db.DeletionStepKey{OperationID: st.OperationID, Kind: db.StepMemory})
	if err != nil {
		return failed(st)
	}
	if open {
		return db.StepOutcome{Wait: db.WaitDependency, Delay: dependencyRecheck}
	}
	sbx, err := w.store.SandboxAny(ctx, owner, sandboxID)
	if err != nil {
		return failed(st)
	}
	own := derefNode(sbx.NodeID) == nodeID
	node, err := w.store.Node(ctx, nodeID)
	if err != nil {
		return failed(st)
	}
	if node.ForgottenAt != nil {
		return db.StepOutcome{
			Evidence: nodeEvidence{Kind: "forgotten", ForgottenAt: new(node.ForgottenAt.UTC())},
			Release:  own,
		}
	}

	guard, opCtx, stop, err := w.acquireReapGuard(ctx, owner, sandboxID)
	if err != nil {
		return failed(st)
	}
	defer func() {
		stop()
		guard.Release(ctx)
	}()
	client, closer, err := w.dial(nodeID)
	if err != nil {
		return db.StepOutcome{Wait: db.WaitOffline, Delay: deletionBackoff(st.Attempts, deletionOfflineMax)}
	}
	defer closer.Close()
	away := func(err error) db.StepOutcome {
		if nodeUnresolved(err) {
			// The node cannot resolve the VM's QEMU after a restart (an
			// older node build, or one that could not adopt it): it keeps
			// the reservation and answers the same until it resolves it, so
			// the step asks again rarely and returns nothing meanwhile.
			if w.deletionNotice.due("unresolved") {
				w.log.Warn("deletion waits: the node cannot resolve the VM's QEMU; it keeps the reservation until it does (an older node build must be upgraded)",
					"sandbox", sandboxID, "node", nodeID)
			}
			return db.StepOutcome{Wait: db.WaitFailed, Delay: max(deletionBackoff(st.Attempts, deletionRetryMax), unresolvedRetry)}
		}
		switch status.Code(err) {
		case codes.Unavailable:
			return db.StepOutcome{Wait: db.WaitOffline, Delay: deletionBackoff(st.Attempts, deletionOfflineMax)}
		case codes.Unimplemented:
			return db.StepOutcome{Wait: db.WaitUpgrade, Delay: deletionUpgradeGap}
		}
		return failed(st)
	}

	if !node.Has(db.FeatureErase) {
		// DeleteVM fences and joins earlier boots as EraseSandbox does; it
		// leaves the journals and quarantined copies, so the step waits for
		// the node to learn EraseSandbox.
		cctx, cancel := context.WithTimeout(opCtx, w.cleanupTimeout)
		_, err := client.DeleteVM(cctx, &nodev1.DeleteVMRequest{SandboxId: sandboxID})
		cancel()
		if err != nil || guard.Err() != nil {
			return away(err)
		}
		return db.StepOutcome{Wait: db.WaitUpgrade, Delay: deletionUpgradeGap, Release: own}
	}
	cctx, cancel := context.WithTimeout(opCtx, eraseTimeout)
	resp, err := client.EraseSandbox(cctx, &nodev1.EraseSandboxRequest{SandboxId: sandboxID})
	cancel()
	if err != nil {
		return away(err)
	}
	// A guard lost during the call makes its answer unconfirmed.
	if guard.Err() != nil || resp.GetRemainingItems() != 0 {
		return failed(st)
	}
	return db.StepOutcome{
		Evidence: nodeEvidence{Kind: "erase", Remaining: new(uint32(0))},
		Release:  own,
	}
}

// --- output ---------------------------------------------------------------------

// eraseOutput removes the sandbox's output: its segment rows, then every
// object under its prefix. The proof is a row count of 0 and one complete
// listing that began at or after the fence plus the quiet window and found
// nothing (db.DeletionQuiet says why that window catches every late upload).
// A listing that failed, was cut, or met more keys than it reads is never
// taken for empty: objects it found are deleted and it lists again, up to
// outputPasses times, and else the step waits.
func (w *Worker) eraseOutput(ctx context.Context, st db.ClaimedDeletionStep) db.StepOutcome {
	owner, sandboxID := st.OwnerID, st.Operation.TargetID
	fence, now, err := w.store.DeletionClock(ctx, owner, sandboxID)
	if err != nil {
		return failed(st)
	}
	// Rows need no wait: every output write checks the fence in its own
	// transaction. Only objects can land after it, and a server with no
	// object store at all never PUTs a segment, so then the proof may start
	// at once.
	quiet := w.deletionQuiet
	if w.objectStore == nil {
		quiet = 0
	}
	quietFrom := fence.Add(quiet).UTC()
	if now.Before(quietFrom) {
		return db.StepOutcome{Wait: db.WaitTime, Delay: quietFrom.Sub(now), NotBefore: &quietFrom}
	}
	deleted, err := w.store.DeleteSandboxOutput(ctx, owner, sandboxID, outputBatch)
	if err != nil {
		return failed(st)
	}
	if left, err := w.store.SandboxOutputRows(ctx, owner, sandboxID); err != nil || left != 0 {
		return failed(st)
	}
	ev := outputEvidence{RowsDeleted: deleted, QuietFrom: quietFrom, ObjectStore: w.objectStore != nil}
	if w.objectStore == nil {
		return db.StepOutcome{Evidence: ev}
	}
	prefix := collector.SandboxPrefix(owner, sandboxID)
	// Only a complete listing that found something counts against
	// outputPasses: a capped one always deleted maxListedKeys objects, so
	// the passes end when the prefix runs out of them.
	for passes := 0; passes < outputPasses; {
		_, started, err := w.store.DeletionClock(ctx, owner, sandboxID)
		if err != nil {
			return failed(st)
		}
		keys, listed := w.listOutput(ctx, prefix)
		switch {
		case listed == listFailed:
			return failed(st) // (e): a listing that failed or was cut proves nothing
		case listed == listComplete && len(keys) == 0:
			ev.ListStartedAt = new(started.UTC())
			return db.StepOutcome{Evidence: ev}
		case listed == listComplete:
			passes++
		}
		// A capped listing is never a proof of emptiness: what it listed
		// goes, and the prefix is listed again.
		for _, key := range keys {
			if err := w.objectStore.Delete(ctx, key); err != nil {
				return failed(st)
			}
			ev.ObjectsDeleted++
		}
	}
	// Objects kept turning up: list again soon.
	return db.StepOutcome{Wait: db.WaitFailed, Delay: deletionRetryMin}
}

// listResult says how a listing of output objects ended.
type listResult int

const (
	// listComplete: the listing ran to its end without an error and its
	// context was not cut; with no keys it proves the prefix empty.
	listComplete listResult = iota
	// listCapped: it stopped at maxListedKeys; the keys are to be deleted
	// and the prefix listed again. Never a proof of emptiness.
	listCapped
	// listFailed: an error, or a listing that ended quietly because its
	// context was cut. Proves nothing.
	listFailed
)

// listOutput lists the keys under prefix, at most maxListedKeys of them.
func (w *Worker) listOutput(ctx context.Context, prefix string) ([]string, listResult) {
	listCtx, cancel := context.WithTimeout(ctx, w.deletionListTimeout)
	defer cancel()
	var keys []string
	for info, err := range w.objectStore.List(listCtx, prefix) {
		if err != nil {
			return keys, listFailed
		}
		keys = append(keys, info.Key)
		if len(keys) >= maxListedKeys {
			return keys, listCapped
		}
	}
	if listCtx.Err() != nil {
		return keys, listFailed
	}
	return keys, listComplete
}

// --- records --------------------------------------------------------------------

// eraseRecords removes the sandbox's rows (db.Store.EraseSandboxRecords) and
// proves it with a recount in a later statement.
func (w *Worker) eraseRecords(ctx context.Context, st db.ClaimedDeletionStep) db.StepOutcome {
	owner, sandboxID := st.OwnerID, st.Operation.TargetID
	deleted, err := w.store.EraseSandboxRecords(ctx, db.EraseRecordsParams{
		Owner: owner, SandboxID: sandboxID, OperationID: st.OperationID, WebhookWait: w.deletionWebhookWait,
	})
	if errors.Is(err, db.ErrDeletionWaits) {
		return db.StepOutcome{Wait: db.WaitDependency, Delay: dependencyRecheck}
	}
	if err != nil {
		return failed(st)
	}
	left, err := w.store.SandboxRecordsLeft(ctx, owner, sandboxID)
	if err != nil || !left.Zero() {
		return failed(st)
	}
	return db.StepOutcome{Evidence: recordsEvidence{Deleted: deleted}}
}
