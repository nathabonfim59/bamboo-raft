package node

// AssignVM: the end of a warm-pool VM's pool state (node.proto: AssignVM).
//
// A pool VM boots from the base image without a hostname and with its SSH
// ingress held. AssignVM gives it the hostname of the sandbox that takes it:
// the guest agent sets it in the running system first, and only when that
// succeeded the hostname is written to vm.json together with pool=false. A
// crash in between leaves a pool VM that can be assigned again; the guest call
// is idempotent. From then on every boot passes the hostname on the kernel
// command line, as for any VM created with one.
//
// The call takes the VM's environment lock for its whole length (the lock
// ApplyEnvironment uses, see environment.go): two AssignVMs of one VM run one
// after the other, so the second one sees the first one's outcome and is
// idempotent or FAILED_PRECONDITION, and a stop that ends the ready session
// waits for the call at the envBarrier. The ingress is not touched.

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// assignAction is what AssignVM does with a VM, given its record.
type assignAction int

const (
	// assignNow: a pool VM; call the guest, then persist.
	assignNow assignAction = iota
	// assignDone: assigned to this hostname already; return the VM.
	assignDone
	// assignRefused: FAILED_PRECONDITION (see the error).
	assignRefused
)

// assignDecide is AssignVM's rule over a VM's record, apart from any I/O: a
// pool VM is assigned; a VM assigned before to exactly this hostname is done
// (the call is idempotent); everything else (assigned to another hostname, or
// never a pool VM, whatever its hostname) is refused. The VM's state is
// checked by the caller before.
func assignDecide(meta storage.VMMeta, hostname string) (assignAction, error) {
	switch {
	case meta.Pool:
		return assignNow, nil
	case meta.Assigned && meta.Hostname == hostname:
		return assignDone, nil
	case meta.Assigned:
		return assignRefused, status.Errorf(codes.FailedPrecondition, "sandbox %s is assigned already", meta.SandboxID)
	default:
		return assignRefused, status.Errorf(codes.FailedPrecondition, "sandbox %s is not a pool VM", meta.SandboxID)
	}
}

// AssignVM implements nodev1.NodeServer (node.proto: AssignVM).
func (m *Manager) AssignVM(ctx context.Context, req *nodev1.AssignVMRequest) (_ *nodev1.VM, err error) {
	if err := m.beginNodeOperation(); err != nil {
		return nil, err
	}
	defer m.wg.Done()
	id, hostname := req.GetSandboxId(), req.GetHostname()
	if hostname == "" {
		return nil, status.Error(codes.InvalidArgument, "AssignVM: hostname is required")
	}
	if err := validHostname(hostname); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "AssignVM: %v", err)
	}
	ctx, end, err := m.beginWork(ctx, id, "AssignVM")
	if err != nil {
		return nil, err
	}
	defer end(&err)
	s, err := m.readySession(id)
	if err != nil {
		return nil, err
	}
	v := s.vm
	if err := v.lockEnv(ctx); err != nil {
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	defer v.unlockEnv()
	// The call may have waited for the lock for long: it acts only on the
	// READY period it arrived in, and only while its caller is there.
	if err := envCallerGone(ctx); err != nil {
		return nil, err
	}
	if s.ctx.Err() != nil {
		return nil, envSessionGone(s)
	}

	v.mu.Lock()
	action, err := assignDecide(v.meta, hostname)
	v.mu.Unlock()
	switch action {
	case assignDone:
		return m.assignView(v), nil
	case assignRefused:
		return nil, err
	}

	if err := m.assignGuest(ctx, s, hostname); err != nil {
		return nil, err
	}
	// The guest has the hostname. Persist it before anything is promised, but
	// only while s is still the VM's live session: a stop that ended it must
	// not find a manifest this call rewrites under it. When the session was
	// cut after the guest succeeded, the VM stays a pool VM although the
	// guest's /etc/hostname already holds the name: a later disk boot (no
	// systemd.hostname=) comes up with it until AssignVM runs again, which is
	// safe because SetHostname is idempotent.
	v.mu.Lock()
	live := v.session == s && s.ctx.Err() == nil && !v.deleting
	v.mu.Unlock()
	if !live {
		return nil, envSessionEnded(s)
	}
	if err := m.store.CommitAssigned(id, hostname); err != nil {
		m.log.Error("node: assign: persist hostname", "sandbox", id, "err", err)
		return nil, status.Errorf(codes.Internal, "AssignVM: record the hostname of sandbox %s", id)
	}
	v.mu.Lock()
	v.meta.Pool = false
	v.meta.Assigned = true
	v.meta.Hostname = hostname
	v.mu.Unlock()
	m.log.Debug("node: pool VM assigned", "sandbox", id)
	return m.assignView(v), nil
}

// assignView renders the VM for AssignVM's answer.
func (m *Manager) assignView(v *vm) *nodev1.VM {
	v.mu.Lock()
	defer v.mu.Unlock()
	return m.cloneVM(v)
}

// assignGuest asks the guest agent to set its hostname, on a context that ends
// with the caller or the ready session. A guest that does not know the call
// (an agent older than this node) is UNIMPLEMENTED and the VM stays a pool VM.
func (m *Manager) assignGuest(ctx context.Context, s *readySession, hostname string) error {
	callCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	defer context.AfterFunc(s.ctx, func() { cancel(context.Cause(s.ctx)) })()

	_, err := s.client.SetHostname(callCtx, &guestv1.SetHostnameRequest{Hostname: hostname})
	if err == nil {
		return nil
	}
	if s.ctx.Err() != nil {
		return envSessionEnded(s)
	}
	if cerr := ctx.Err(); cerr != nil {
		return status.FromContextError(cerr).Err()
	}
	switch c := status.Code(err); c {
	case codes.Unimplemented:
		return status.Errorf(codes.Unimplemented, "AssignVM: the guest agent of sandbox %s predates SetHostname", s.sandboxID)
	case codes.Canceled, codes.Unknown:
		return status.Error(codes.Unavailable, status.Convert(err).Message())
	}
	return err
}
