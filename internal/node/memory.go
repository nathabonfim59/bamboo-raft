package node

// Memory snapshots on the node (node.proto, "Memory snapshots").
//
// The capability: a node configured with Config.MemorySnapshotsMax > 0 asks
// the memory helper (internal/node/memhelper, design D6) once at start for its
// key pair's public half (keygen); the private half stays in the helper's
// root-only file, which bbraft-node never reads. Without the pair, or when
// the helper would run without CAP_IPC_LOCK, the node has no memory
// snapshots: its log says why, Info says so and SuspendVM and DropMemory are
// UNIMPLEMENTED.
//
// A STOPPED VM holds at most one snapshot, its file under the VM's directory
// (storage/memory.go) and its record in vm.json. SuspendVM makes it
// (memory_suspend.go); DropMemory, DeleteVM and EraseSandbox erase it. When a
// snapshot is erased other than by a memory resume, the journals of the
// commands it kept running end LOST, truncated, and the processes report LOST,
// as after a StopVM (endSuspended).

import (
	"context"
	"errors"
	"os"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/memkey"
	"github.com/nathabonfim59/bamboo-raft/internal/node/memhelper"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// The VM.memory_refused values of this node (node.proto: VM.memory_refused).
const (
	refusedFailed     = "failed"
	refusedHydrating  = "hydrating"
	refusedNestedKVM  = "nested_kvm"
	refusedNoSpace    = "no_space"
	refusedNoKey      = "no_key"
	refusedGuest      = "guest"
	refusedSaveFailed = "save_failed"
)

// MemoryStep names a step of a SuspendVM or of a memory resume that
// MemoryFaults can fail. The values are nodetest's MemoryStep* ones.
type MemoryStep string

// The steps MemoryFaults is asked about.
const (
	// MemoryStepPrepare: after the guest prepared for the suspend; the node
	// takes it as a guest that could not prepare (thaw, plain stop).
	MemoryStepPrepare MemoryStep = "prepare"
	// MemoryStepSave: after the RAM was saved; the node takes it as a failed
	// save (file removed, cont, thaw, plain stop).
	MemoryStepSave MemoryStep = "save"
	// MemoryStepLoad: a memory resume, after the file was unlinked and before
	// the load; the node takes it as a failed load (QEMU killed, disk boot).
	MemoryStepLoad MemoryStep = "load"
	// MemoryStepResumed: a memory resume, after cont and instead of the
	// guest's Resumed; the node takes it as a guest that did not finish its
	// resume (QEMU killed, disk boot).
	MemoryStepResumed MemoryStep = "resumed"
)

// MemoryFaults makes steps of the real node's memory snapshots fail, for
// nodetest's BreakMemoryFunc (decision 6). It is a test option only: nil in
// production, and cmd/bbraft-node never sets it.
type MemoryFaults interface {
	// MemoryFault is asked once per pass of a sandbox through step. A
	// non-empty answer fails the step, with it as VM.memory_refused.
	MemoryFault(sandboxID string, step MemoryStep) string
}

// memoryRun is the memory helper's entry (memhelper.Run); tests inject an
// in-process fake, since the real helper can't mlockall everywhere.
type memoryRun func(ctx context.Context, spec memhelper.Spec) (memhelper.Result, error)

// memoryKey is the node's memory key pair as Info reports it.
type memoryKey struct {
	public []byte
	id     string
}

// initMemory runs the helper's keygen when the node keeps memory snapshots.
// A failure leaves the capability off and is logged; the node starts anyway.
// Memory snapshots require that the helper hold CAP_IPC_LOCK
// (memhelper.HelperCanLock), checked here once, so that a node without it
// is off from the start instead of failing a save now and then.
func (m *Manager) initMemory(ctx context.Context) {
	if m.cfg.MemorySnapshotsMax == 0 {
		return
	}
	if m.memCaps != nil {
		procStatus, err := m.memCaps()
		switch {
		case err != nil:
			m.log.Error("node: "+memhelper.NeedsIPCLock+", and the node's capabilities can't be read; memory snapshots are off", "error", err)
			return
		case !memhelper.HelperCanLock(procStatus):
			m.log.Error("node: " + memhelper.NeedsIPCLock + " (ambient, or in the bounding set when running as root), so that the memory helper can lock its memory; memory snapshots are off")
			return
		}
	}
	res, err := m.memRun(ctx, memhelper.Spec{Mode: memhelper.ModeKeygen, DataDir: m.store.DataDir()})
	switch {
	case err != nil:
		m.log.Error("node: memory key pair unavailable; memory snapshots are off", "error", err)
		return
	case len(res.PublicKey) != memkey.PublicKeySize || res.KeyID != memkey.KeyID(res.PublicKey):
		m.log.Error("node: the memory helper returned a malformed public key; memory snapshots are off")
		return
	}
	m.memKey = &memoryKey{public: res.PublicKey, id: res.KeyID}
	m.log.Info("node: memory snapshots on", "key_id", res.KeyID, "max_bytes", m.cfg.MemorySnapshotsMax)
}

// selfProcStatus is the node's own /proc/self/status, which initMemory's
// CAP_IPC_LOCK check reads.
func selfProcStatus() (string, error) {
	raw, err := os.ReadFile("/proc/self/status")
	return string(raw), err
}

// noteGuestBoot mirrors what a guest boot's launch intent wrote to vm.json
// (storage.VMMeta.bootGuest: machine type, disk epoch, restored from, and the
// memory record and marks a boot ends or a resume sets) into
// the in-memory record, which the VM views and a later suspend's header read.
// An unreadable manifest leaves the record as it is: the launch goes on, and
// a suspend reads the epoch for its header from vm.json itself.
func (m *Manager) noteGuestBoot(v *vm) {
	meta, err := m.store.ReadVM(v.id)
	if err != nil {
		m.log.Warn("node: read back the launch intent", "sandbox", v.id, "error", err)
		return
	}
	v.mu.Lock()
	v.meta.Machine, v.meta.DiskEpoch, v.meta.RestoredFrom = meta.Machine, meta.DiskEpoch, meta.RestoredFrom
	v.meta.Memory, v.meta.Loading, v.meta.Saving = meta.Memory, meta.Loading, meta.Saving
	v.mu.Unlock()
}

// memoryEnabled reports InfoResponse.memory_snapshots.
func (m *Manager) memoryEnabled() bool { return m.memKey != nil }

// memoryUnimplemented is the answer of a Phase 5 memory RPC without the
// capability.
func (m *Manager) memoryUnimplemented(rpc string) error {
	if m.memoryEnabled() {
		return nil
	}
	return status.Errorf(codes.Unimplemented, "%s: this node keeps no memory snapshots", rpc)
}

// memoryFault asks the test faults about one step; "" in production.
func (m *Manager) memoryFault(id string, step MemoryStep) string {
	if m.memFaults == nil {
		return ""
	}
	return m.memFaults.MemoryFault(id, step)
}

// checkMemoryKey checks a MemoryKey's form (node.proto: SuspendVM). The
// error never quotes the sealed key, only its length.
func checkMemoryKey(mk *nodev1.MemoryKey) error {
	switch {
	case mk == nil:
		return status.Error(codes.InvalidArgument, "memory is required")
	case !memkey.ValidMemoryID(mk.GetMemoryId()):
		return status.Errorf(codes.InvalidArgument, "bad memory_id %q: want 1 to %d characters of [A-Za-z0-9_-]", mk.GetMemoryId(), memkey.MaxMemoryIDLen)
	case mk.GetKeyId() == "":
		return status.Error(codes.InvalidArgument, "key_id is required")
	case len(mk.GetSealedKey()) == 0 || len(mk.GetSealedKey()) > memkey.MaxSealedSize:
		return status.Errorf(codes.InvalidArgument, "sealed_key of %d bytes, want 1 to %d", len(mk.GetSealedKey()), memkey.MaxSealedSize)
	}
	return nil
}

// memoryViewLocked adds the Phase 5 memory fields to a VM view. v.mu must be
// held.
func (m *Manager) memoryViewLocked(v *vm, out *nodev1.VM) {
	if !m.memoryEnabled() {
		return
	}
	if rec := v.meta.Memory; rec != nil && v.state == nodev1.VMState_VM_STATE_STOPPED {
		out.Memory = &nodev1.MemorySnapshot{MemoryId: rec.MemoryID, SizeBytes: rec.SizeBytes, CreatedAtUnixMs: rec.CreatedAtUnixMs}
	}
	out.MemoryRefused = v.meta.MemoryRefused
	switch v.meta.RestoredFrom {
	case storage.RestoredDisk:
		out.RestoredFrom = nodev1.RestoredFrom_RESTORED_FROM_DISK
	case storage.RestoredMemory:
		out.RestoredFrom = nodev1.RestoredFrom_RESTORED_FROM_MEMORY
	}
}

// memorySnapshotBytes is InfoResponse.memory_snapshot_bytes: the recorded
// sizes of the snapshots the VMs hold.
func (m *Manager) memorySnapshotBytes() uint64 {
	m.mu.Lock()
	vms := make([]*vm, 0, len(m.vms))
	for _, v := range m.vms {
		vms = append(vms, v)
	}
	m.mu.Unlock()
	var total uint64
	for _, v := range vms {
		v.mu.Lock()
		if rec := v.meta.Memory; rec != nil {
			total += rec.SizeBytes
		}
		v.mu.Unlock()
	}
	return total
}

// endSuspended ends the suspended journals of v's commands LOST, truncated:
// its memory snapshot is erased, and with it the commands it kept running.
func (m *Manager) endSuspended(v *vm) {
	m.endSuspendedOf(v.id)
}

// endSuspendedOf is endSuspended for a sandbox id, for the restart rule, which
// settles a record before its vm exists. An end is first-wins: a second call,
// or settleJournals later, changes nothing.
func (m *Manager) endSuspendedOf(id string) {
	if m.output.store == nil {
		return
	}
	for _, j := range m.unfinishedProcesses(id) {
		if j.Suspended() {
			endJournal(j, nodev1.CommandStatus_COMMAND_STATUS_LOST)
		}
	}
}

// DropMemory implements nodev1.NodeServer (node.proto: DropMemory).
func (m *Manager) DropMemory(ctx context.Context, req *nodev1.DropMemoryRequest) (_ *nodev1.DropMemoryResponse, err error) {
	if err := m.memoryUnimplemented("DropMemory"); err != nil {
		return nil, err
	}
	id, mid := req.GetSandboxId(), req.GetMemoryId()
	if !ids.ValidSandbox(id) {
		return nil, status.Errorf(codes.InvalidArgument, "invalid sandbox id %q", id)
	}
	if mid != "" && !memkey.ValidMemoryID(mid) {
		return nil, status.Errorf(codes.InvalidArgument, "bad memory_id %q", mid)
	}
	if err := m.beginNodeOperation(); err != nil {
		return nil, err
	}
	defer m.wg.Done()
	ctx, end, err := m.beginWork(ctx, id, "DropMemory")
	if err != nil {
		return nil, err
	}
	defer end(&err)
	v, err := m.lookup(id)
	if status.Code(err) == codes.NotFound {
		return &nodev1.DropMemoryResponse{}, nil
	}
	if err != nil {
		return nil, err
	}
	// A SuspendVM (STOPPING) or StartVM (BOOTING) in flight ends first. The
	// boot is waited for on its channel, without a ticket: this call must
	// never become a boot's waiter, whose leaving could cancel the boot.
	for {
		v.mu.Lock()
		var wait <-chan struct{}
		switch v.state {
		case nodev1.VMState_VM_STATE_STOPPING:
			wait = v.stopDone
		case nodev1.VMState_VM_STATE_BOOTING:
			wait = v.bootDone
		}
		v.mu.Unlock()
		if wait == nil {
			break
		}
		select {
		case <-wait:
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
	if err := acquireVMOperation(ctx, v); err != nil {
		return nil, err
	}
	defer releaseVMOperation(v)
	v.mu.Lock()
	rec := v.meta.Memory
	held := !v.deleting && v.state == nodev1.VMState_VM_STATE_STOPPED && rec != nil &&
		(mid == "" || rec.MemoryID == mid)
	v.mu.Unlock()
	if !held {
		return &nodev1.DropMemoryResponse{}, nil
	}
	if err := m.dropMemory(v, rec.MemoryID); err != nil {
		m.log.Error("node: drop memory snapshot", "sandbox", id, "memory_id", rec.MemoryID, "error", err)
		return nil, status.Errorf(codes.Internal, "DropMemory %s: the snapshot was not erased", id)
	}
	m.log.Info("node: memory snapshot dropped", "sandbox", id, "memory_id", rec.MemoryID)
	return &nodev1.DropMemoryResponse{Dropped: true}, nil
}

// dropMemory erases v's memory snapshot mid: the file goes and its directory
// is synced, then the record, then the suspended journals end. The caller
// holds the VM operation gate.
func (m *Manager) dropMemory(v *vm, mid string) error {
	if _, err := m.store.RemoveMemoryFiles(v.id, mid); err != nil {
		return err
	}
	if err := m.store.CommitMemoryDropped(v.id); err != nil {
		return err
	}
	v.mu.Lock()
	v.meta.Memory = nil
	v.mu.Unlock()
	m.endSuspended(v)
	return nil
}

// memoryQMP is the QMP surface a save needs (qmp.Client); tests inject a
// scripted one that writes a stream into the descriptor it is given.
type memoryQMP interface {
	Execute(ctx context.Context, command string, args, result any) error
	ExecuteWithFiles(ctx context.Context, command string, args, result any, files ...*os.File) error
}

// memoryQMPOf returns the QMP connection of a VM's QEMU, nil without one.
func (m *Manager) memoryQMPOf(proc VMProcess) memoryQMP {
	if m.memQMP != nil {
		return m.memQMP(proc)
	}
	if c := qmpOf(proc); c != nil {
		return c
	}
	return nil
}

// errNoMemoryQMP: the VM's QEMU has no QMP connection to save through.
var errNoMemoryQMP = errors.New("node: no QMP connection for the save")
