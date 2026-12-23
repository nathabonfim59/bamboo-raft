package lifecycle

// The re-delivery of AI credentials to a running sandbox: the Credentials
// branch of the sandbox.environment job, queued in the transaction of every
// change of a credential profile the sandbox uses (internal/db,
// credential_delivery.go).
//
// The call is the one every start uses ([Worker.applyEnvironment]) with the
// pin's version: a new revision, the profile as it is at the begin, and the
// short limits of an upgrade, because a stop may wait for the sandbox's guard.
// It never stops, restarts or reopens a sandbox. When it fails, the sandbox
// keeps the set it has and gets an event; a VM left behind its row's revision
// is repaired by reconciliation like any other.
//
// # What may be logged
//
// Sandbox ids and fixed reasons; nothing of the plan.

import (
	"context"
	"errors"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// redeliverCredentials puts the pin's set, with the sandbox's AI credentials as
// they are now, in force in its running VM. It never returns an error: what it
// could not do is a log line and, unless another boot or operation took over,
// an event.
func (w *Worker) redeliverCredentials(ctx, opCtx context.Context, b environmentBoot) {
	ictx, cancel := context.WithTimeout(opCtx, w.cleanupTimeout)
	info, err := b.client.Info(ictx, &nodev1.InfoRequest{})
	cancel()
	if err != nil {
		w.credentialsFailed(ctx, b, errors.New("node unavailable"))
		return
	}
	if !info.GetEnvironment() {
		return // the VM's own env: nothing can be applied, nothing was delivered
	}
	b.feature = true
	b.credentials = true
	_, err = w.applyEnvironment(ctx, opCtx, &b)
	if err == nil || errors.Is(err, errStartSuperseded) || errors.Is(err, errBootEnded) || errors.Is(err, errBootedAnew) {
		return // in force, or the boot or operation that took over applies the set itself
	}
	w.credentialsFailed(ctx, b, err)
}

// credentialsFailed notes that the sandbox keeps its credentials as they were.
func (w *Worker) credentialsFailed(ctx context.Context, b environmentBoot, err error) {
	reason := upgradeReason(err)
	w.log.Warn("AI credentials not delivered again; the sandbox keeps the set it has", "sandbox", b.sbx.ID, "reason", reason)
	if b.sbx.EnvironmentVersionID == nil {
		return
	}
	w.upgradeFailed(ctx, b.sbx, *b.sbx.EnvironmentVersionID, reason)
}
