package lifecycle

// Suspend and resume with a memory snapshot (node.proto "Memory snapshots").
//
// The key: the store opens a snapshot's key (OpenMemoryKey), it is sealed at
// once to the node's public key as Info reports it live (memkey.Seal, bound to
// the sandbox and the memory id) and the plain bytes are cleared. The plain
// key and the sealed one are never logged, formatted or wrapped into an error,
// and no request that carries a MemoryKey is ever printed: protobuf-go prints
// the field despite its debug_redact. Only memory ids, node ids and fixed
// reasons reach a log.
//
// A node's key must be the one the snapshot's row was made for (approval note
// a): a suspend under another key records no_key and stops the VM, a resume
// under another key records version and boots the disk. Neither ever retries
// with the other key.
//
// A key seals one file: a memory id and its key go out in at most one
// SuspendVM that may have begun. The row is marked sent before the send, and
// a retry that finds the mark asks the node (GetVM) instead: a STOPPED VM
// is the earlier send's result, any other renews the id and the key
// (Store.RenewMemoryKey) before a new send.

import (
	"context"
	"errors"
	"math"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/memkey"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// memoryStore is the part of [Store] for memory snapshots (internal/db
// memory.go and memory_suspend.go).
type memoryStore interface {
	MemoryOf(ctx context.Context, owner uuid.UUID, sandboxID string) (db.MemorySnapshot, bool, error)
	// OpenMemoryKey is the only source of a plain key: seal it, clear it.
	OpenMemoryKey(ctx context.Context, owner uuid.UUID, sandboxID, memoryID string) ([]byte, error)
	MarkMemoryKept(ctx context.Context, memoryID string, sizeBytes int64, keptAt time.Time) error
	// MarkMemorySent and RenewMemoryKey keep a memory id and its key to one
	// SuspendVM that may reach the node (suspendOrStop).
	MarkMemorySent(ctx context.Context, memoryID string) error
	RenewMemoryKey(ctx context.Context, owner uuid.UUID, sandboxID, oldMemoryID string) (db.MemorySnapshot, error)
	// EnqueueMemoryDrop queues a drop job for a file whose row is gone.
	EnqueueMemoryDrop(ctx context.Context, owner uuid.UUID, sandboxID, nodeID, memoryID string) error
	RecordMemoryRefusal(ctx context.Context, owner uuid.UUID, sandboxID, memoryID, reason, during string) error
	ConsumeMemory(ctx context.Context, owner uuid.UUID, sandboxID, memoryID, restoredFrom, refused string) error
	// RecordResumeFromDisk is ConsumeMemory for a resume that had no snapshot.
	RecordResumeFromDisk(ctx context.Context, owner uuid.UUID, sandboxID string) error
	// EraseMemory and KeptMemoryOnNode serve the erase rules of this role
	// (memory_erase.go).
	EraseMemory(ctx context.Context, sel db.MemorySelector, reason string) (int, error)
	KeptMemoryOnNode(ctx context.Context, nodeID string) ([]db.MemorySnapshot, error)
}

// Bounds of a SuspendVM: the node waits up to 30 s for the guest to give its
// free pages back, and the save takes about 1 s per GiB of RAM (node.proto).
const (
	suspendSettle  = 30 * time.Second
	suspendPerGiB  = time.Second
	memoryInfoWait = 10 * time.Second
)

// suspendBudget is how long one suspend may take for a VM with memMiB of RAM:
// the stop's budget, the settle, and the save.
func suspendBudget(memMiB uint64) time.Duration {
	gib := (memMiB + 1023) / 1024
	return stopVMBudget + suspendSettle + time.Duration(gib)*suspendPerGiB
}

// memoryNodeKey reads the node's memory key live. refusal is empty when the
// key may be used (public is it). A node that reports memory snapshots off
// gives [db.MemoryRefusedNodeDisabled], the server's own reason: it never
// waits for one from that node, which hides memory_refused. A public key that
// is not keyID (the row's) gives otherwise, the caller's reason. With a
// refusal the caller never sends a key.
func memoryNodeKey(ctx context.Context, client NodeClient, keyID, otherwise string) (public []byte, refusal string, _ error) {
	ictx, cancel := context.WithTimeout(ctx, memoryInfoWait)
	defer cancel()
	info, err := client.Info(ictx, &nodev1.InfoRequest{})
	if err != nil {
		return nil, "", err
	}
	if !info.GetMemorySnapshots() {
		return nil, db.MemoryRefusedNodeDisabled, nil
	}
	public = info.GetMemoryKeyPublic()
	if len(public) == 0 || keyID == "" || info.GetMemoryKeyId() != keyID || memkey.KeyID(public) != keyID {
		return nil, otherwise, nil
	}
	return public, "", nil
}

// errMemoryNoSeal: the key does not seal to the node's public key; another
// attempt would not change that. It names nothing secret.
var errMemoryNoSeal = errors.New("lifecycle: memory key does not seal")

// sealMemoryKey opens the snapshot's key and seals it to public for this
// sandbox and memory id. The plain key is cleared before it returns; the
// error names nothing secret.
func (w *Worker) sealMemoryKey(ctx context.Context, sbx db.Sandbox, m db.MemorySnapshot, public []byte) (*nodev1.MemoryKey, error) {
	key, err := w.store.OpenMemoryKey(ctx, sbx.OwnerID, sbx.ID, m.MemoryID)
	if err != nil {
		return nil, err
	}
	sealed, err := memkey.Seal(public, sbx.ID, m.MemoryID, key)
	clear(key)
	if err != nil {
		return nil, errMemoryNoSeal
	}
	return &nodev1.MemoryKey{MemoryId: m.MemoryID, SealedKey: sealed, KeyId: m.NodeKeyID}, nil
}

// refuseMemory records a refusal; a failure to record is a retry of the job
// (the refusal is recorded again then).
func (w *Worker) refuseMemory(ctx context.Context, sbx db.Sandbox, memoryID, reason, during string) error {
	w.log.Info("memory snapshot refused", "sandbox", sbx.ID, "memory", memoryID, "reason", reason, "during", during)
	return w.store.RecordMemoryRefusal(ctx, sbx.OwnerID, sbx.ID, memoryID, reason, during)
}

// suspendOrStop turns the VM of a stop off. A suspend (op.Memory) keeps its
// RAM when everything allows it, and is an ordinary StopVM otherwise, with the
// reason recorded; erases and zdr are the stop job's own decisions. Its
// result is that of [Worker.stopVMConfirmed]: the STOPPED VM, or the error the
// stop job sorts.
func (w *Worker) suspendOrStop(ctx, opCtx context.Context, sbx db.Sandbox, op db.StopOperation, grace uint32, zdr, erases bool) (*nodev1.VM, error) {
	nodeID := derefNode(sbx.NodeID)
	if !op.Memory {
		return w.stopVMConfirmed(opCtx, nodeID, sbx.ID, grace)
	}
	m, ok, err := w.store.MemoryOf(ctx, sbx.OwnerID, sbx.ID)
	if err != nil {
		return nil, err
	}
	if !ok {
		// No row: the accept recorded unsupported (the node could not keep
		// memory), or an earlier attempt erased the row with its reason. A
		// plain stop either way, and nothing to record again.
		return w.stopVMConfirmed(opCtx, nodeID, sbx.ID, grace)
	}
	reason := ""
	switch {
	case !w.memorySnapshots:
		reason = db.MemoryRefusedDisabled
	case zdr || erases:
		reason = db.MemoryRefusedNotAllowed
	}
	if reason != "" {
		if err := w.refuseMemory(ctx, sbx, m.MemoryID, reason, db.MemoryDuringSuspend); err != nil {
			return nil, err
		}
		return w.stopVMConfirmed(opCtx, nodeID, sbx.ID, grace)
	}

	client, closer, err := w.dial(nodeID)
	if err != nil {
		return nil, err
	}
	defer closer.Close()
	public, refusal, err := memoryNodeKey(opCtx, client, m.NodeKeyID, db.MemoryRefusedNoKey)
	if err != nil {
		return nil, err
	}
	if refusal != "" {
		// Note a: never a SuspendVM with another key.
		if err := w.refuseMemory(ctx, sbx, m.MemoryID, refusal, db.MemoryDuringSuspend); err != nil {
			return nil, err
		}
		return w.stopVMConfirmed(opCtx, nodeID, sbx.ID, grace)
	}
	if m.SuspendSentAt != nil {
		// An earlier attempt may have sent this id and key: a key seals one
		// file, so ask the node before anything is sent again.
		vctx, cancel := context.WithTimeout(opCtx, nodeInventoryTimeout)
		vm, err := client.GetVM(vctx, &nodev1.GetVMRequest{SandboxId: sbx.ID})
		cancel()
		if err != nil {
			return nil, err // NOT_FOUND included: the stop job sorts it
		}
		if vm.GetState() == nodev1.VMState_VM_STATE_STOPPED {
			// The earlier send stopped the VM, keeping this id or not.
			return w.suspendStopped(ctx, sbx, nodeID, m.MemoryID, vm)
		}
		// Not stopped: the earlier send may still seal a file under the old
		// key (a node that restarted mid-save). A new id and key go out.
		w.log.Info("memory snapshot key renewed before a resend", "sandbox", sbx.ID, "memory", m.MemoryID, "node", nodeID)
		if m, err = w.store.RenewMemoryKey(ctx, sbx.OwnerID, sbx.ID, m.MemoryID); err != nil {
			return nil, err
		}
	}
	// Committed before the send: from here on this id and key may reach the
	// node, and a retry asks the node first.
	if err := w.store.MarkMemorySent(ctx, m.MemoryID); err != nil {
		return nil, err
	}
	memory, err := w.sealMemoryKey(ctx, sbx, m, public)
	if err != nil {
		return nil, err
	}
	vm, err := suspendVMConfirmed(opCtx, client, sbx, grace, memory)
	memory.SealedKey = nil
	if status.Code(err) == codes.Unimplemented {
		// The node lost the feature since Info.
		if err := w.refuseMemory(ctx, sbx, m.MemoryID, db.MemoryRefusedUnsupported, db.MemoryDuringSuspend); err != nil {
			return nil, err
		}
		return w.stopVMConfirmed(opCtx, nodeID, sbx.ID, grace)
	}
	if err != nil {
		return nil, err
	}
	return w.suspendStopped(ctx, sbx, nodeID, m.MemoryID, vm)
}

// suspendStopped records what became of memoryID once the node reports the
// sandbox's VM STOPPED, in a SuspendVM's reply or in a retry's GetVM: kept
// under this id, or not. A VM that holds another id was stopped by a delayed
// earlier SuspendVM of this suspend, whose row is gone (renewed): that file
// is dropped, and this id was not kept. That is also how a VM still in the
// earlier send's stop ends (GetVM STOPPING, not STOPPED): the retry renews
// the id and key and sends them, the node's SuspendVM waits for that same
// stop and returns the VM under the old id, and the snapshot is lost (not_kept,
// the resume boots the disk); a key is never reused. It returns vm, or the
// error that makes the job retry.
func (w *Worker) suspendStopped(ctx context.Context, sbx db.Sandbox, nodeID, memoryID string, vm *nodev1.VM) (*nodev1.VM, error) {
	got := vm.GetMemory()
	if got.GetMemoryId() == memoryID {
		err := w.store.MarkMemoryKept(ctx, memoryID, memorySizeBytes(got.GetSizeBytes()), time.UnixMilli(got.GetCreatedAtUnixMs()))
		if errors.Is(err, db.ErrConflict) {
			return vm, w.keptAfterErase(ctx, sbx, nodeID, memoryID)
		}
		return vm, err
	}
	refused := vm.GetMemoryRefused()
	if other := got.GetMemoryId(); other != "" {
		w.log.Info("memory snapshot kept under an earlier id: dropping it", "sandbox", sbx.ID, "memory", other, "node", nodeID)
		if err := w.store.EnqueueMemoryDrop(ctx, sbx.OwnerID, sbx.ID, nodeID, other); err != nil {
			return nil, err
		}
		refused = db.MemoryRefusedNotKept
	}
	if refused == "" {
		refused = db.MemoryRefusedNotKept
	}
	if err := w.refuseMemory(ctx, sbx, memoryID, refused, db.MemoryDuringSuspend); err != nil {
		return nil, err
	}
	return vm, nil
}

// keptAfterErase sorts a SuspendVM that kept memoryID's file while
// MarkMemoryKept found no pending row. A row with that id is a repeat
// (kept already, or taken by a resume since: never dropped under it). No row
// with that id means it was erased while the suspend waited (a DELETE of the
// snapshot during a booting VM, say): the erase's drop job may have run
// before the file existed, so another one is queued for this file. A drop is
// idempotent; a repeat is harmless. A failure here is a retry of the job,
// which no longer knows the id (the row is gone), and nothing else lists a
// file without a row: the file then stays on the node, unreadable without
// its key, until the sandbox's next boot (a StartVM without memory boots
// the disk and erases the VM's snapshot, node.proto StartVM) or its deletion
// (the node step's DeleteVM and EraseSandbox erase it with the VM).
func (w *Worker) keptAfterErase(ctx context.Context, sbx db.Sandbox, nodeID, memoryID string) error {
	m, ok, err := w.store.MemoryOf(ctx, sbx.OwnerID, sbx.ID)
	if err != nil {
		return err
	}
	if ok && m.MemoryID == memoryID {
		return nil
	}
	w.log.Info("memory snapshot kept after its erase: dropping it", "sandbox", sbx.ID, "memory", memoryID, "node", nodeID)
	return w.store.EnqueueMemoryDrop(ctx, sbx.OwnerID, sbx.ID, nodeID, memoryID)
}

// memorySizeBytes is a node's snapshot size as the store keeps it (bigint):
// a size past its range, which no file has, is clamped, never wrapped
// negative.
func memorySizeBytes(size uint64) int64 {
	return int64(min(size, math.MaxInt64))
}

// suspendVMConfirmed is [Worker.stopVMConfirmed] with SuspendVM: it waits out a
// BOOTING VM within the suspend's budget and returns the node's STOPPED VM,
// with or without memory. memory is never printed.
func suspendVMConfirmed(ctx context.Context, client NodeClient, sbx db.Sandbox, grace uint32, memory *nodev1.MemoryKey) (*nodev1.VM, error) {
	budget, cancel := context.WithTimeout(ctx, suspendBudget(sbx.Desired.MemoryMiB))
	defer cancel()
	for {
		if budget.Err() != nil {
			return nil, budget.Err()
		}
		vm, err := client.SuspendVM(budget, &nodev1.SuspendVMRequest{
			SandboxId: sbx.ID, GraceSeconds: grace, Memory: memory,
		})
		switch {
		case err == nil:
			if vm.GetSandboxId() != sbx.ID || vm.GetState() != nodev1.VMState_VM_STATE_STOPPED {
				return nil, status.Error(codes.Internal, "SuspendVM returned an unexpected VM")
			}
			return vm, nil
		case status.Code(err) == codes.FailedPrecondition:
			// A BOOTING VM: the suspend has definitely not begun, so the
			// same memory id and key may go out again (a key seals one
			// file, and none was written).
			if !sleepCtx(budget, stopBootRetry) {
				return nil, budget.Err()
			}
		default:
			return nil, err
		}
	}
}

// resumeMemory is the memory a resume's StartVM carries: nil when the resume
// has no snapshot (p.MemoryID empty), when this attempt is not the first to
// start (single use: see the call), or when the node's live key is not the
// row's (note a: refusal version, the disk boots). refused is then the
// server's own reason, recorded when the resume consumes the row.
func (w *Worker) resumeMemory(ctx, opCtx context.Context, client NodeClient, sbx db.Sandbox, p db.ResumePayload) (_ *nodev1.MemoryKey, refused string, _ error) {
	if p.MemoryID == "" {
		return nil, "", nil
	}
	if p.Started {
		return nil, db.MemoryRefusedInterrupted, nil
	}
	m, ok, err := w.store.MemoryOf(ctx, sbx.OwnerID, sbx.ID)
	if err != nil {
		return nil, "", err
	}
	if !ok || m.MemoryID != p.MemoryID || m.State != db.MemoryResuming {
		// Erased meanwhile (a sweep, a node event): the disk boots.
		return nil, db.MemoryRefusedInterrupted, nil
	}
	public, refusal, err := memoryNodeKey(opCtx, client, m.NodeKeyID, db.MemoryRefusedVersion)
	if err != nil {
		return nil, "", err
	}
	if refusal != "" {
		return nil, refusal, nil
	}
	memory, err := w.sealMemoryKey(ctx, sbx, m, public)
	switch {
	case errors.Is(err, db.ErrNotFound), errors.Is(err, db.ErrMemoryKeyUnusable), errors.Is(err, errMemoryNoSeal):
		// Erased meanwhile, or a key no retry makes usable: the disk boots
		// (before the memory was worked out ahead of Started, the retry
		// after Started did the same).
		return nil, db.MemoryRefusedInterrupted, nil
	case err != nil:
		return nil, "", err
	}
	return memory, "", nil
}

// dropSealedMemory forgets the sealed key of a memory an attempt will not
// send after all.
func dropSealedMemory(m *nodev1.MemoryKey) {
	if m != nil {
		m.SealedKey = nil
	}
}

// resumedFromMemory reports whether a resume's READY VM runs from this
// resume's memory snapshot: only a resume that carried one (p.MemoryID) can
// have restored it. A VM still READY from an earlier memory resume reports
// RESTORED_FROM_MEMORY too, and a superseding resume without memory must
// still put its own environment in force.
func resumedFromMemory(p db.ResumePayload, vm *nodev1.VM) bool {
	return p.MemoryID != "" && vm.GetRestoredFrom() == nodev1.RestoredFrom_RESTORED_FROM_MEMORY
}

// consumeMemory records how a resume's boot began once StartVM returned vm
// READY, whatever the resume: lastResume is the last resume, memory or not. A
// memory resume also ends its snapshot: the row goes, and the sandbox records
// why the memory was not used (refused, the server's own reason, before the
// node's). A resume without a snapshot records disk and keeps the refusal
// the accept or the suspend recorded.
func (w *Worker) consumeMemory(ctx context.Context, sbx db.Sandbox, p db.ResumePayload, vm *nodev1.VM, refused string) error {
	if p.MemoryID == "" {
		return w.store.RecordResumeFromDisk(ctx, sbx.OwnerID, sbx.ID)
	}
	from := db.MemoryRestoredDisk
	if resumedFromMemory(p, vm) {
		from, refused = db.MemoryRestoredMemory, ""
	} else if refused == "" {
		refused = vm.GetMemoryRefused()
		if refused == "" {
			refused = db.MemoryRefusedInterrupted
		}
	}
	if refused != "" {
		w.log.Info("memory snapshot not used", "sandbox", sbx.ID, "memory", p.MemoryID, "reason", refused)
	}
	return w.store.ConsumeMemory(ctx, sbx.OwnerID, sbx.ID, p.MemoryID, from, refused)
}
