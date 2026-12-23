package lifecycle

// The erase rules of memory snapshots that this role runs on its own clock
// (design §2.5): the expiry, the rows nothing will finish any more, and the
// reconcile against what the node reports. Each erase goes through the
// store's one erase (db.Store.EraseMemory): the key row first, then a drop job
// for the node. Only ids and fixed reasons reach a log.

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// reapMemoryExpiry erases every memory snapshot whose expiry passed: the
// sandbox stays and boots from its disk.
func (w *Worker) reapMemoryExpiry(ctx context.Context, now time.Time) {
	n, err := w.store.EraseMemory(ctx, db.MemoryExpiredBefore(now), db.MemoryRefusedExpired)
	if err != nil {
		w.log.Warn("memory expiry failed", "reason", classify(err))
		return
	}
	if n > 0 {
		w.log.Info("memory snapshots expired", "count", n)
	}
}

// reapStaleMemory erases the rows nothing will finish any more
// ([db.MemoryStale]): a suspend whose stop ended without the node's
// confirmation, a memory resume whose job ended. It runs after the failed
// jobs were queued again, so a job about to be retried still counts.
func (w *Worker) reapStaleMemory(ctx context.Context) {
	n, err := w.store.EraseMemory(ctx, db.MemoryStale(), db.MemoryRefusedInterrupted)
	if err != nil {
		w.log.Warn("stale memory sweep failed", "reason", classify(err))
		return
	}
	if n > 0 {
		w.log.Info("stale memory snapshots erased", "count", n)
	}
}

// reconcileMemory compares the kept snapshots of a node, read BEFORE its VM
// list (a row kept after the list would look missing), with that fresh and
// complete list: a kept row whose VM is not listed, holds no memory or holds
// another memory id is erased, with the VM's own memory_refused when it has
// one, node_disabled when the node reports memory snapshots off (memoryOff:
// the node never gives a reason then) and interrupted otherwise. A mismatch
// in the list is asked again with GetVM before anything is erased. The erase
// takes the row only while it is still kept, so a resume that took it
// meanwhile keeps it.
func (w *Worker) reconcileMemory(ctx context.Context, nodeID string, kept []db.MemorySnapshot, vms []*nodev1.VM, memoryOff bool) {
	if len(kept) == 0 {
		return
	}
	byID := make(map[string]*nodev1.VM, len(vms))
	for _, vm := range vms {
		byID[vm.GetSandboxId()] = vm
	}
	for _, m := range kept {
		if ctx.Err() != nil {
			return
		}
		vm := byID[m.SandboxID]
		if vm.GetMemory().GetMemoryId() == m.MemoryID {
			continue
		}
		// The list is not proof on its own (as for a missing VM): the VM is
		// asked again, and only a NOT_FOUND or a VM without this memory
		// erases.
		vm, err := w.getVM(ctx, nodeID, m.SandboxID)
		switch {
		case status.Code(err) == codes.NotFound:
			vm = nil
		case err != nil:
			continue // unreachable now: the next round retries
		case vm.GetMemory().GetMemoryId() == m.MemoryID:
			continue
		}
		reason := vm.GetMemoryRefused()
		if reason == "" && memoryOff {
			reason = db.MemoryRefusedNodeDisabled
		}
		if reason == "" {
			reason = db.MemoryRefusedInterrupted
		}
		n, err := w.store.EraseMemory(ctx, db.MemoryKeptByID(m.MemoryID), reason)
		if err != nil {
			w.log.Warn("memory reconcile erase failed", "node", nodeID, "memory", m.MemoryID, "reason", classify(err))
			continue
		}
		if n > 0 {
			w.log.Info("memory snapshot not on its node", "node", nodeID, "sandbox", m.SandboxID, "memory", m.MemoryID, "reason", reason)
		}
	}
}
