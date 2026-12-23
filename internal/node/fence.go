package node

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Range of Config.SelfFenceSeconds besides 0 (off).
const (
	// MinSelfFenceSeconds is the shortest self-fence bound. A healthy but
	// idle server link is heard about every 20 s (the hub's keepalive ping,
	// 20 s plus a 10 s timeout), so a shorter bound would fence a healthy
	// node.
	MinSelfFenceSeconds = 30
	// MaxSelfFenceSeconds is the longest self-fence bound.
	MaxSelfFenceSeconds = 3600
)

// fenceKillTimeout bounds the wait for a killed QEMU's reap. It is
// independent of the caller's context: once the self-fence has stopped a VM
// the disk is only safe after the process is proven gone.
const fenceKillTimeout = 30 * time.Second

// Fence is the node's self-fence (D12): the node has not heard from the
// server for silentSeconds, so it hard-stops every READY or BOOTING VM at
// once. Boots are canceled, QEMU is killed without a QMP quit and without a
// final snapshot, hydration is paused and the disk is kept. Every stopped
// record ends STOPPED with FencedAtUnixMs set, durably before Fence returns,
// and one WARN line per VM carries sandbox_id, fenced_at_unix_ms and
// silent_seconds (the operator tooling greps its exact text).
//
// VMs already STOPPED, STOPPING or FAILED are left alone. Fence never holds
// Manager.mu while it waits for a process, and it is safe to call again: VMs
// it already stopped are skipped, and VMs started again are fenced again if
// the silence lasts.
func (m *Manager) Fence(ctx context.Context, silentSeconds uint32) {
	if err := m.beginNodeOperation(); err != nil {
		// The node is shutting down: running VMs are deliberately left for
		// the next node process, exactly like Shutdown.
		m.log.Warn("self-fence skipped: node is shutting down", "error", err)
		return
	}
	defer m.wg.Done()

	fenceMs := m.now().UnixMilli()
	m.mu.Lock()
	targets := make([]*vm, 0, len(m.vms))
	for _, v := range m.vms {
		v.mu.Lock()
		if fenceableState(v.state) {
			targets = append(targets, v)
		}
		v.mu.Unlock()
	}
	m.mu.Unlock()
	if len(targets) == 0 {
		return
	}

	var wg sync.WaitGroup
	for _, v := range targets {
		wg.Go(func() {
			m.fenceVM(ctx, v, fenceMs, silentSeconds)
		})
	}
	wg.Wait()
}

// fenceableState reports whether the self-fence stops a VM in state.
func fenceableState(state nodev1.VMState) bool {
	return state == nodev1.VMState_VM_STATE_READY || state == nodev1.VMState_VM_STATE_BOOTING
}

// fenceVM stops one VM after Fence selected it. It takes ownership of the
// record under manager and VM locks, detaching every control handle before
// any wait so the QEMU-exit watcher retires instead of marking the VM FAILED,
// then cancels the boot and kills QEMU hard. A boot settles through
// failBoot's fenced path (the kept disk returns to STOPPED); a READY VM is
// settled here exactly like a stop.
//
// An erase waits for it (work.go). While one is running it waits itself, as
// the erase stops the VM, and fences a VM that is still there afterwards.
func (m *Manager) fenceVM(ctx context.Context, v *vm, fenceMs int64, silentSeconds uint32) {
	leave, err := m.work.enterLater(ctx, v.id, "self-fence")
	if err != nil {
		m.log.Warn("self-fence: an erase of the vm outlived the self-fence; the vm was not stopped here", "sandbox_id", v.id, "error", err)
		return
	}
	defer leave()
	m.mu.Lock()
	v.mu.Lock()
	if m.vms[v.id] != v || v.deleting || !fenceableState(v.state) {
		// A stop, a delete or an earlier fence settled the record meanwhile.
		v.mu.Unlock()
		m.mu.Unlock()
		return
	}
	wasBoot := v.state == nodev1.VMState_VM_STATE_BOOTING
	proc := v.process
	// Ending the ready session ends the VM's port streams (UNAVAILABLE), its
	// guest-call channel and its health prober with the fence.
	conn := v.detachGuestLocked(errSessionFenced)
	snapshotClient := v.snapshotClient
	bootCancel := v.bootCancel
	bootDone := v.bootDone
	v.process = nil
	v.snapshotClient = nil
	// Mark before canceling the boot: failBoot reads the mark under v.mu to
	// keep the disk of an abandoned create, and a restart reads it from
	// vm.json once this fence persists it.
	v.meta.FencedAtUnixMs = fenceMs
	v.mu.Unlock()
	m.mu.Unlock()

	// Taken now: the fence does not hold the operation gate, so after the
	// kill the record can already run other commands.
	commands := m.commandsOf(v)
	if snapshotClient != nil {
		snapshotClient.Close()
	}
	if conn != nil {
		conn.Close()
	}
	if bootCancel != nil {
		bootCancel()
	}
	var killErr error
	if proc != nil {
		// Hard kill: no QMP quit and no grace, as the contract says.
		killErr = killProcess(proc)
	}
	if killErr == nil {
		m.endCommands(commands, nodev1.CommandStatus_COMMAND_STATUS_STOPPED)
	}

	if wasBoot {
		// The boot worker publishes its settlement (failBoot -> abortStart
		// for a fenced boot) before closing bootDone.
		select {
		case <-bootDone:
		case <-ctx.Done():
			return
		}
	}

	m.mu.Lock()
	v.mu.Lock()
	if m.vms[v.id] != v {
		startKeep := v.startKeep
		v.mu.Unlock()
		m.mu.Unlock()
		if wasBoot && !startKeep {
			// The create's disk was not complete when the fence canceled it:
			// failBoot removed the record and its directory, so there is no
			// STOPPED record to mark.
			m.log.Warn("self-fence aborted create", "sandbox_id", v.id)
		}
		return
	}
	if v.deleting {
		v.mu.Unlock()
		m.mu.Unlock()
		return
	}
	state := v.state
	v.mu.Unlock()
	m.mu.Unlock()

	switch state {
	case nodev1.VMState_VM_STATE_STOPPED:
		// abortStart already flushed the kept disk and made STOPPED durable;
		// only the fence mark is missing.
		if err := m.store.CommitFenced(v.id, fenceMs); err != nil {
			m.fenceFailed(v, "record fenced stop: "+err.Error(), err)
			return
		}
	case nodev1.VMState_VM_STATE_READY, nodev1.VMState_VM_STATE_BOOTING:
		// READY: a boot or reset won its terminal transition just as the
		// fence canceled it. BOOTING: a fenced reset in flight (resetWorker
		// deliberately skips its FAILED publish). The QEMU was killed above,
		// so settle either like a stopped READY VM.
		if killErr != nil {
			// Absence is unproven: re-attach the live handle so a later stop
			// or delete can still reach it, and never claim a STOPPED record
			// for a disk a live QEMU may still write.
			m.mu.Lock()
			v.mu.Lock()
			if m.vms[v.id] == v && !v.deleting && v.process == nil {
				v.process = proc
			}
			v.meta.FencedAtUnixMs = 0
			v.mu.Unlock()
			m.mu.Unlock()
			m.fenceFailed(v, "kill qemu: "+killErr.Error(), killErr)
			return
		}
		if err := m.fenceStop(v, proc, fenceMs); err != nil {
			m.fenceFailed(v, "settle fenced vm: "+err.Error(), err)
			return
		}
	default:
		// The boot or reset reported its own failure before the fence could
		// settle it; never claim a STOPPED record the settlement did not make.
		m.mu.Lock()
		v.mu.Lock()
		v.meta.FencedAtUnixMs = 0
		v.mu.Unlock()
		m.mu.Unlock()
		m.log.Warn("self-fence: vm was not stopped", "sandbox_id", v.id, "state", vmStateName(state), "error", killErr)
		return
	}
	m.log.Warn("self-fence stopped VM",
		"sandbox_id", v.id,
		"fenced_at_unix_ms", fenceMs,
		"silent_seconds", silentSeconds)
}

// fenceStop settles a READY VM whose QEMU the fence already killed: the jail
// and the network are released, the disk is flushed, the fenced STOPPED
// record is made durable and only then published with its compute released.
// The lazy restore, if any, is paused (keep) rather than ended, so a later
// StartVM continues hydrating it.
func (m *Manager) fenceStop(v *vm, proc VMProcess, fenceMs int64) error {
	// QEMU is proven gone (or never ran): hydration pauses now. keep leaves
	// lazy.json and the socket for the next launch.
	m.closeLazy(v, true)
	if err := m.settleJailDetached(v, proc); err != nil {
		return fmt.Errorf("release jail: %w", err)
	}
	if err := m.diskHeldByTool(v.id); err != nil {
		return fmt.Errorf("stop: %w", err)
	}
	if err := m.releaseNetwork(v); err != nil {
		return fmt.Errorf("release network: %w", err)
	}
	if err := m.store.SyncVMData(v.id); err != nil {
		return fmt.Errorf("flush disk: %w", err)
	}
	if err := m.store.CommitFenced(v.id, fenceMs); err != nil {
		return fmt.Errorf("record fenced stop: %w", err)
	}

	m.mu.Lock()
	v.mu.Lock()
	var conn *grpc.ClientConn
	if m.vms[v.id] == v && !v.deleting {
		// Accounting moves atomically with the terminal publish, like a
		// completed stop: a record that reads STOPPED is fully settled. A
		// boot or reset that published READY after fenceVM detached the
		// guest started a new session and client: both end here.
		m.releaseComputeLocked(v)
		m.reserveStoppedDiskLocked(v)
		conn = v.detachGuestLocked(errSessionFenced)
		v.setStateLocked(nodev1.VMState_VM_STATE_STOPPED, errSessionFenced)
		v.errMsg = ""
		v.bootErr = nil
		v.meta.FencedAtUnixMs = fenceMs
	}
	v.mu.Unlock()
	m.mu.Unlock()
	if conn != nil {
		conn.Close()
	}
	return nil
}

// fenceFailed publishes a FAILED record when the fence could not settle a
// proven stop. The whole reservation is retained, exactly like an unproven
// stop, so nothing is reused while the disk or its jail may still be held.
func (m *Manager) fenceFailed(v *vm, msg string, cause error) error {
	m.mu.Lock()
	v.mu.Lock()
	var perr error
	if m.vms[v.id] == v && !v.deleting {
		v.setStateLocked(nodev1.VMState_VM_STATE_FAILED, errSessionFenced)
		v.errMsg = msg
		// The stop is not a fence: never report fenced_at on a FAILED VM.
		v.meta.FencedAtUnixMs = 0
		perr = m.store.SetVMError(v.id, msg)
	}
	v.mu.Unlock()
	m.mu.Unlock()
	return errors.Join(cause, perr)
}

// killProcess kills a QEMU at once and waits (bounded) for its reap: through
// the jailer's held handle when the process exposes Kill, otherwise through
// its forced Stop. It sends no QMP quit of its own. The wait is independent
// of the caller's context, because the disk is only safe once QEMU exited.
func killProcess(proc VMProcess) error {
	ctx, cancel := context.WithTimeout(context.Background(), fenceKillTimeout)
	defer cancel()
	var err error
	if k, ok := proc.(killer); ok {
		err = k.Kill(ctx)
	} else {
		err = proc.Stop(ctx)
	}
	select {
	case <-proc.Done():
		// The reap is proof of absence; it outranks a signal error.
		return proc.Close()
	case <-ctx.Done():
		return errors.Join(err, fmt.Errorf("node: process %d did not exit after the kill", proc.PID()), proc.Close())
	}
}
