package lifecycle

// Moving a running sandbox to a newer version of its environment: the upgrade
// branch of the sandbox.environment job, and the pool that runs those jobs.
//
// The call is the one every start uses ([Worker.applyEnvironment]); only its
// plan is the target's, and its limits are shorter. The pin moves in the
// transaction that records the node's confirmation, never before. Whatever
// else happens, the version in force ends up the pin's: the job puts the pin's
// set back with a higher revision, or, when it cannot, the mark the begin left
// makes the VM look stale to the repair, which does it.
//
// An upgrade never stops, restarts or reopens a sandbox: it calls neither
// StopVM, StartVM nor open_ingress, and archiveKept is not on its path. A VM
// that lost its RAM or booted again is its own boot's business: that boot
// applies the pin and clears the mark.
//
// # What may be logged
//
// Sandbox ids, counts, codes and the fixed reasons of the events; nothing of the
// plan.

import (
	"context"
	"errors"
	"sync"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// The defaults of the upgrade's times. The call that puts the new version in
// force is the longest a stop that arrives meanwhile can wait for the sandbox's
// guard; the budget is how long after its begin the upgrade may still record its
// outcome.
const (
	DefaultUpgradeApplyTimeout    = 20 * time.Second
	DefaultUpgradeRollbackTimeout = 15 * time.Second
	DefaultUpgradeBudget          = 40 * time.Second

	// DefaultEnvironmentWorkers and DefaultEnvironmentAccountMax are what the
	// server role runs: environment jobs have loops of their own.
	DefaultEnvironmentWorkers    = 8
	DefaultEnvironmentAccountMax = 6
)

var (
	// errUpgradeStale means the sandbox is not older than the target any more.
	errUpgradeStale = errors.New("lifecycle: nothing to upgrade")
	// errUpgradeExpired means the upgrade's time ran out.
	errUpgradeExpired = errors.New("lifecycle: the upgrade's time ran out")
)

// upgradeRun is the part of a call that differs from a start's.
type upgradeRun struct {
	target db.UpgradeTarget
	// rollback puts the pin's set back after a failed forward call.
	rollback bool
}

// forward reports whether the call applies a version other than the pin's. Nil
// safe.
func (u *upgradeRun) forward() bool { return u != nil && !u.rollback }

// applyLimits are the times and tries of one [Worker.applyEnvironment].
type applyLimits struct {
	try, step time.Duration
	tries     int
}

func (b environmentBoot) applyLimits(w *Worker) applyLimits {
	switch {
	case b.upgrade == nil && b.credentials:
		// A running sandbox whose guard a stop may be waiting for, as an
		// upgrade's.
		return applyLimits{try: w.upgradeApply, step: 2 * w.upgradeApply, tries: 1}
	case b.upgrade == nil:
		return applyLimits{try: environmentApplyTimeout, step: environmentStepTimeout, tries: environmentTries}
	case b.upgrade.rollback:
		return applyLimits{try: w.upgradeRollback, step: 2 * w.upgradeRollback, tries: 1}
	default:
		return applyLimits{try: w.upgradeApply, step: max(w.upgradeBudget-w.upgradeRollback, 2*w.upgradeApply), tries: 1}
	}
}

// mainClaim is what the main job loops claim: everything, except the jobs that
// the environment loops own, and the starts that would clone beyond the
// process's room (start_giveback.go).
func (w *Worker) mainClaim(ctx context.Context, worker string, lease time.Duration) (db.Job, error) {
	var f db.ClaimFilter
	if w.envWorkers > 0 {
		f.Except = []db.JobKind{db.JobEnvironment}
	}
	if f = w.cloning.filter(f); f.Except == nil && f.NotOf == nil {
		return w.store.ClaimJob(ctx, worker, lease)
	}
	return w.store.ClaimJobFiltered(ctx, worker, lease, f)
}

// ProcessNextEnvironment claims and runs one sandbox.environment job, whatever
// else is queued. Tests use it as the deterministic seam of the environment
// pool.
func (w *Worker) ProcessNextEnvironment(ctx context.Context) (bool, error) {
	return w.processNext(ctx, w.environmentClaim)
}

func (w *Worker) environmentClaim(ctx context.Context, worker string, lease time.Duration) (db.Job, error) {
	return w.store.ClaimJobFiltered(ctx, worker, lease, db.ClaimFilter{
		Only: []db.JobKind{db.JobEnvironment}, PerOwnerMax: w.envAccountMax,
	})
}

// environmentLoop runs sandbox.environment jobs, at most envWorkers at once,
// until ctx ends. One goroutine claims, so that an idle process asks the
// database as rarely as one idle worker of the main pool.
func (w *Worker) environmentLoop(ctx context.Context, listener *db.JobListener) {
	slots := make(chan struct{}, w.envWorkers)
	var wg sync.WaitGroup
	defer wg.Wait()
	for ctx.Err() == nil {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			return
		}
		job, err := w.environmentClaim(ctx, w.workerID, w.lease)
		if err != nil {
			<-slots
			if ctx.Err() != nil {
				return
			}
			if !errors.Is(err, db.ErrNoJobs) {
				w.log.Warn("environment job claim failed", "reason", classify(err))
				if !sleepCtx(ctx, provisionRetryMin) {
					return
				}
				continue
			}
			if err := w.awaitEnvironment(ctx, listener); err != nil && ctx.Err() == nil {
				w.log.Warn("environment job listener await failed", "reason", classify(err))
				if !sleepCtx(ctx, provisionRetryMin) {
					return
				}
			}
			continue
		}
		wg.Go(func() {
			defer w.wakeEnvironment()
			defer func() { <-slots }()
			if err := w.runJob(ctx, job); err != nil && ctx.Err() == nil {
				w.log.Warn("environment job attempt failed", "reason", classify(err))
			}
		})
	}
}

// wakeEnvironment tells the loop that a job ended. An account that had its
// allowance running may have jobs waiting that no NOTIFY will announce again.
func (w *Worker) wakeEnvironment() {
	select {
	case w.envWake <- struct{}{}:
	default:
	}
}

// jobAwaiter is what the pool's loop waits on: a [db.JobListener].
type jobAwaiter interface {
	Await(ctx context.Context) error
}

// awaitEnvironment waits for a notification, the poll, the end of a job or ctx. A
// nil result means "look now". The helper goroutine is over when it returns, so it
// cannot take the wake of a job that ends later; a wake it took together with a
// notification has made the result nil, which is the look it asked for.
func (w *Worker) awaitEnvironment(ctx context.Context, listener jobAwaiter) error {
	actx, cancel := context.WithCancel(ctx)
	woke := make(chan bool, 1)
	go func() {
		select {
		case <-w.envWake:
			cancel()
			woke <- true
		case <-actx.Done():
			woke <- false
		}
	}()
	err := listener.Await(actx)
	cancel()
	if <-woke {
		return nil
	}
	return err
}

// acquireEnvironmentGuard takes the sandbox's guard, waiting for it as long as a
// reconciliation item does: a sandbox that other work holds must not hold one of
// the pool's places, and the reconciliation queues a repair again.
func (w *Worker) acquireEnvironmentGuard(lease *Lease, owner uuid.UUID, sandboxID string) (*db.SandboxGuard, context.Context, context.CancelFunc, error) {
	return w.acquireReapGuard(lease.Context(), owner, sandboxID)
}

// upgradeReason is the fixed reason an error of an upgrade shows in the event of
// its sandbox.
func upgradeReason(err error) string {
	if _, ok := errors.AsType[*environments.ValidationError](err); ok {
		return db.UpgradeReasonTooLarge
	}
	if failed, ok := errors.AsType[*environmentError](err); ok {
		switch failed.reason {
		case reasonEnvironmentTooLarge:
			return db.UpgradeReasonTooLarge
		case reasonEnvironmentUnsupported:
			return db.UpgradeReasonUnsupported
		case reasonScrubFailed:
			return db.UpgradeReasonScrubFailed
		default:
			return db.UpgradeReasonFailed
		}
	}
	return db.UpgradeReasonUnavailable
}

// upgradeFailed notes that the sandbox stays on its version.
func (w *Worker) upgradeFailed(ctx context.Context, sbx db.Sandbox, version uuid.UUID, reason string) {
	w.log.Warn("environment upgrade did not move the sandbox", "sandbox", sbx.ID, "reason", reason)
	if err := w.store.AppendUpgradeFailure(context.WithoutCancel(ctx), sbx.OwnerID, sbx.ID, version, reason); err != nil && !errors.Is(err, db.ErrNotFound) {
		w.log.Warn("environment upgrade event failed", "sandbox", sbx.ID, "reason", classify(err))
	}
}

// moveStopped moves the pin of a sandbox that stopped after its upgrade was
// accepted.
func (w *Worker) moveStopped(ctx context.Context, sbx db.Sandbox, version uuid.UUID) {
	_, over, err := w.store.MoveStoppedPin(ctx, sbx.OwnerID, sbx.ID, version)
	switch {
	case err != nil:
		w.log.Warn("stopped sandbox not moved", "sandbox", sbx.ID, "reason", classify(err))
	case over:
		w.upgradeFailed(ctx, sbx, version, db.UpgradeReasonTooLarge)
	}
}

// upgradeRunning is the upgrade of a sandbox whose VM is READY, open, and has the
// environment its row says. It never returns an error: what it could not do is
// an event, and the version in force is the pin's.
func (w *Worker) upgradeRunning(ctx, opCtx context.Context, b environmentBoot, version uuid.UUID, notAfterMs int64) {
	ictx, cancel := context.WithTimeout(opCtx, w.cleanupTimeout)
	info, err := b.client.Info(ictx, &nodev1.InfoRequest{})
	cancel()
	switch {
	case err != nil:
		w.upgradeFailed(ctx, b.sbx, version, db.UpgradeReasonUnavailable)
		return
	case !info.GetEnvironment():
		w.upgradeFailed(ctx, b.sbx, version, db.UpgradeReasonUnsupported)
		return
	}
	b.feature = true
	b.upgrade = &upgradeRun{target: db.UpgradeTarget{
		Version: version, NotAfter: time.UnixMilli(notAfterMs), Budget: w.upgradeBudget,
	}}
	_, err = w.applyEnvironment(ctx, opCtx, &b)
	if err == nil || errors.Is(err, errUpgradeStale) {
		return // moved, or already there
	}
	w.upgradeFailed(ctx, b.sbx, version, upgradeReason(err))
	if errors.Is(err, errStartSuperseded) || errors.Is(err, errBootEnded) || errors.Is(err, errBootedAnew) {
		return // the boot or the operation that took over applies the pin itself
	}
	w.rollbackUpgrade(ctx, opCtx, b)
}

// rollbackUpgrade puts the pin's set back with a higher revision, if the row says
// a call may have put another in force. When it cannot, the mark stays and the
// repair job does it.
func (w *Worker) rollbackUpgrade(ctx, opCtx context.Context, b environmentBoot) {
	cur, err := w.store.SandboxAny(ctx, b.sbx.OwnerID, b.sbx.ID)
	if err != nil || cur.DeletedAt != nil || !readyState(cur.State) || cur.EnvApplyingVersionID == nil ||
		cur.LifecycleGeneration != b.sbx.LifecycleGeneration {
		return // stopped, deleted, started again, or nothing was written
	}
	b.sbx = cur
	b.upgrade = &upgradeRun{rollback: true}
	if _, err := w.applyEnvironment(ctx, opCtx, &b); err != nil {
		w.log.Warn("environment upgrade not rolled back; the repair puts the old version back",
			"sandbox", b.sbx.ID, "reason", classifyStart(err))
	}
}
