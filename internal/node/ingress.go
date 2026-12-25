package node

// SetSSHIngress: closing a VM's SSH ingress on request, and opening it again.
//
// The VM's record (vm.json, VMMeta.SSHIngressClosed) is the master copy and
// the network allocation's closed flag follows it: a close writes the record
// before the network closes, an open writes it after the network opened, and
// a restart closes every allocation whose record says closed before its first
// ruleset (restoreClosedIngress). So whatever stops in between, the ingress is
// closed or about to be, never open under a closed record.
//
// The call holds the VM's environment lock (environment.go) from its state
// check to its last write. A start's network setup, a stop's and a delete's
// release all pass that lock as a barrier, so none of them runs between this
// call's record and its network change: a start that was claimed before the
// check is refused here (BOOTING), and one claimed after it reads the record
// only once this call is done.

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// sshIngressRecloseTimeout bounds closing the network again after an open
// whose record failed.
const sshIngressRecloseTimeout = 30 * time.Second

// SetSSHIngress closes (open false) or opens again (open true) the VM's SSH
// ingress (node.proto: SetSSHIngress) and returns the VM.
func (m *Manager) SetSSHIngress(ctx context.Context, req *nodev1.SetSSHIngressRequest) (_ *nodev1.VM, err error) {
	if err := m.beginNodeOperation(); err != nil {
		return nil, err
	}
	defer m.wg.Done()
	id := req.GetSandboxId()
	ctx, end, err := m.beginWork(ctx, id, "SetSSHIngress")
	if err != nil {
		return nil, err
	}
	defer end(&err)
	v, err := m.lookup(id)
	if err != nil {
		return nil, err
	}
	if err := v.lockEnv(ctx); err != nil {
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	defer v.unlockEnv()
	if err := envCallerGone(ctx); err != nil {
		return nil, err
	}
	closed := !req.GetOpen()
	if closed {
		// The record first: from here every start and every restart closes.
		if err := m.commitSSHIngress(v, true); err != nil {
			return nil, err
		}
		if err := m.netSSHIngress(ctx, v, true); err != nil {
			return nil, err
		}
	} else {
		if err := m.checkSSHIngress(v); err != nil {
			return nil, err
		}
		if err := m.netSSHIngress(ctx, v, false); err != nil {
			return nil, err
		}
		if err := m.commitSSHIngress(v, false); err != nil {
			// The record still says closed: so must the network.
			return nil, m.recloseSSHIngress(ctx, v, err)
		}
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.deleting {
		return nil, status.Errorf(codes.NotFound, "sandbox %s not found", id)
	}
	return m.cloneVM(v), nil
}

// sshIngressStateLocked refuses a VM that cannot take the call: one being
// deleted is NOT_FOUND, one booting or stopping FAILED_PRECONDITION. v.mu
// must be held.
func sshIngressStateLocked(v *vm) error {
	if v.deleting {
		return status.Errorf(codes.NotFound, "sandbox %s not found", v.id)
	}
	switch v.state {
	case nodev1.VMState_VM_STATE_BOOTING, nodev1.VMState_VM_STATE_STOPPING:
		return status.Errorf(codes.FailedPrecondition, "sandbox %s is %s", v.id, vmStateName(v.state))
	}
	return nil
}

// checkSSHIngress is sshIngressStateLocked under v.mu.
func (m *Manager) checkSSHIngress(v *vm) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	return sshIngressStateLocked(v)
}

// commitSSHIngress checks the VM's state and records closed in vm.json and in
// memory, under v.mu as the boot's own records are written, so no state
// change falls between the check and the write.
func (m *Manager) commitSSHIngress(v *vm, closed bool) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := sshIngressStateLocked(v); err != nil {
		return err
	}
	if v.meta.SSHIngressClosed == closed {
		// Repeated: the record is already so.
		return nil
	}
	if err := m.store.CommitSSHIngressClosed(v.id, closed); err != nil {
		m.log.Error("node: record the SSH ingress", "sandbox", v.id, "closed", closed, "err", err)
		return status.Errorf(codes.Internal, "record the SSH ingress of sandbox %s", v.id)
	}
	v.meta.SSHIngressClosed = closed
	return nil
}

// netSSHIngress applies closed to the VM's network allocation, if the node has
// a network and the VM an allocation (a STOPPED VM has none: its next start
// reads the record).
func (m *Manager) netSSHIngress(ctx context.Context, v *vm, closed bool) error {
	if m.beforeSSHIngressNet != nil {
		// Test seam: a stop, start or delete may try to run right here.
		m.beforeSSHIngressNet(v, closed)
	}
	if m.net == nil {
		return nil
	}
	if err := m.net.SetIngressClosed(ctx, v.id, closed); err != nil {
		if cerr := ctx.Err(); cerr != nil && errors.Is(err, cerr) {
			return status.FromContextError(cerr).Err()
		}
		m.log.Error("node: set the SSH ingress", "sandbox", v.id, "closed", closed, "err", err)
		return status.Errorf(codes.Internal, "set the SSH ingress of sandbox %s", v.id)
	}
	return nil
}

// recloseSSHIngress closes the network again after an open whose record
// failed, and returns the open's error, or both.
func (m *Manager) recloseSSHIngress(ctx context.Context, v *vm, openErr error) error {
	if m.net == nil {
		return openErr
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sshIngressRecloseTimeout)
	defer cancel()
	if err := m.net.SetIngressClosed(ctx, v.id, true); err != nil {
		// The record says closed and the next restart closes it; until then
		// the ingress is open. Say so, loudly.
		m.log.Error("node: close the SSH ingress again after a failed open", "sandbox", v.id, "err", err)
		return status.Errorf(codes.Internal, "record the SSH ingress of sandbox %s; closing it again failed too", v.id)
	}
	return openErr
}
