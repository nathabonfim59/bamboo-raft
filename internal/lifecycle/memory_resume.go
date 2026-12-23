package lifecycle

// The start of a VM resumed from its memory snapshot. The guest kept its
// processes, its files and its environment (VM.environment_revision is the one
// before the suspend), and the resume changed nothing they depend on: the
// accept uses a snapshot only with the same pin, no env change and not noEnv
// (db.memoryUsable). So the start sets nothing up again: no clones and no
// setup scripts reopened (beginSetup is not called), and no new environment
// revision when the one in force is the row's. It only opens the ingress, as
// every boot does.

import (
	"context"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// memoryEnvironment opens a memory-resumed VM. BeginEnvironment always commits
// a new revision, which the guest would apply again; it is skipped when the VM
// reports the row's revision in force. Otherwise (a revision begun after the
// one the guest applied) the environment is applied anew, still without any
// setup. errBootedAnew means the VM lost its RAM meanwhile: the caller starts
// over the ordinary way.
func (w *Worker) memoryEnvironment(ctx, opCtx context.Context, b *environmentBoot) error {
	if !b.feature {
		return nil // nothing is held, and the VM's variables are its own
	}
	applied := appliedEnvironment{revision: b.vm.GetEnvironmentRevision(), delivery: b.sbx.EnvDelivery}
	switch {
	case b.sbx.EnvDelivery == db.EnvDeliveryApplied && applied.revision != 0 &&
		uint64(b.sbx.EnvironmentRevision) == applied.revision:
		// In force as before the suspend: nothing to apply.
	case b.sbx.EnvDelivery == db.EnvDeliveryCall:
		// An old guest gets its variables with each call; nothing is in force
		// in the guest to compare.
		applied.revision = 0
	default:
		var err error
		if applied, err = w.applyEnvironment(ctx, opCtx, b); err != nil {
			return err
		}
	}
	return w.openIngress(ctx, opCtx, *b, applied)
}
