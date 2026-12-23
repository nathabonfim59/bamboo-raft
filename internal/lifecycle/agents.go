package lifecycle

// The agents' prompt runs and the VM's life. A run that is running lives in the
// processes of the agent server inside the VM: when those end (a disk stop, a
// reset, a node loss, a delete) the run is interrupted here with the reason
// "sandbox stopped", so that the API does not show it running until the next
// boot's hello. Queued runs stay queued: one never delivered goes out after the
// next boot, and one delivered but not started is interrupted by that hello.
// A memory stop and its resume change nothing: the processes come back with
// the RAM.
//
// Both writes here are best effort. A failure is logged and the job goes on:
// the next hello of the agent server ends the same runs ("sandbox restarted").

import (
	"context"
	"errors"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// AgentRunsStoppedReason is the error of a prompt run that was running when
// its sandbox's VM stopped.
const AgentRunsStoppedReason = "sandbox stopped"

// anyAgentBoot asks [Worker.agentsStopped] to end the running runs of every
// boot: nothing can boot again meanwhile (a disk stop, a delete).
const anyAgentBoot = ""

// agentBootBefore reads the boot of the sandbox's agent server before an
// operation that ends its processes while a new VM may start soon after (a
// reset, a move off a lost node): only that boot's runs are ended afterwards,
// so the runs a new boot already took survive. ok is false when it cannot be
// read: nothing is ended then, and the next hello ends the old boot's runs.
func (w *Worker) agentBootBefore(ctx context.Context, owner uuid.UUID, sandboxID string) (boot string, ok bool) {
	boot, err := w.store.AgentBootOf(context.WithoutCancel(ctx), owner, sandboxID)
	if err != nil {
		w.log.Warn("agent boot not read; the next hello ends its runs", "sandbox", sandboxID, "reason", classify(err))
		return "", false
	}
	return boot, true
}

// agentsStopped interrupts the running prompt runs of the agent server boot
// bootID ([anyAgentBoot]: of every boot); the sandbox's state follows in the
// same transaction. ready is set when the VM runs again right away (a reset):
// the sandbox goes back to ready. Its context is detached from the job's: the
// VM already stopped, and the runs must say so even when the job's lease is
// ending.
func (w *Worker) agentsStopped(ctx context.Context, owner uuid.UUID, sandboxID, bootID string, ready bool) {
	ctx = context.WithoutCancel(ctx)
	changes, err := w.store.InterruptAgentRunsOfBoot(ctx, owner, sandboxID, bootID, AgentRunsStoppedReason)
	if err != nil && !errors.Is(err, db.ErrNotFound) {
		w.log.Warn("agent runs not interrupted; the next hello ends them", "sandbox", sandboxID, "reason", classify(err))
	}
	if ready {
		// A deleted sandbox has no state to set: not found is quiet.
		if _, err := w.store.SyncAgentSandbox(ctx, owner, sandboxID, db.AgentSandboxSync{Boot: true}); err != nil && !errors.Is(err, db.ErrNotFound) {
			w.log.Warn("agent sandbox state not updated", "sandbox", sandboxID, "reason", classify(err))
		}
	}
	if len(changes) > 0 {
		w.log.Info("agent runs interrupted", "sandbox", sandboxID, "runs", len(changes))
	}
}

// memoryKept reports whether the stop of sbx kept the VM's RAM (a suspend whose
// snapshot the node holds): its agent runs then live on.
func (w *Worker) memoryKept(ctx context.Context, sbx db.Sandbox) bool {
	m, ok, err := w.store.MemoryOf(ctx, sbx.OwnerID, sbx.ID)
	return err == nil && ok && m.State == db.MemoryKept
}
