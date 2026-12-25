package node

// ApplyEnvironment and the hold of SSH ingress (hold_ingress).
//
// The guest keeps the environment in its RAM and checks every limit of it; the
// node adds only what the guest never sees, the rules of revision 0, and the
// bookkeeping around the call: which revision is in force for the VM's READY
// period, and the opening of a held SSH ingress.
//
// # The environment lock
//
// Every VM has one lock (vm.envLock, a one-slot channel so that waiting honors
// a context). ApplyEnvironment holds it for the whole call: the guest call,
// the bounded Ping after an error and the opening of the ingress. It is never
// vm.mu and never shared between VMs.
//
// The lock is also a barrier. A path that ends the ready session and then
// changes the VM's network or its RAM (stop, delete, fence, the exit watcher,
// a failed boot, a start's Setup, a reset) takes and releases it once, after
// the session has ended and with no m.mu or v.mu held (envBarrier). An apply
// in flight then ends quickly, because its guest call runs on the session's
// context, and it opens the ingress only while it checks, under the lock and
// right before the open, that its session is still the VM's live one. So a
// late open can never reach an allocation that was released or the next
// boot's. The barrier waits for at most one ruleset, never for the guest, and
// never for the VM operation gate a snapshot may hold for minutes.

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// envRecheckTimeout bounds the Ping that finds out what a failed
// ApplyEnvironment left in the guest.
const envRecheckTimeout = 5 * time.Second

// lockEnv takes the VM's environment lock, giving up with ctx.
func (v *vm) lockEnv(ctx context.Context) error {
	v.mu.Lock()
	if v.envLock == nil {
		v.envLock = make(chan struct{}, 1)
		v.envLock <- struct{}{}
	}
	lock := v.envLock
	v.mu.Unlock()
	select {
	case <-lock:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

// unlockEnv releases the lock lockEnv took.
func (v *vm) unlockEnv() { v.envLock <- struct{}{} }

// envBarrier waits until no ApplyEnvironment of v is running. Callers have
// ended v's ready session first and hold no m.mu or v.mu; ctx only ends the
// wait early (a canceled boot, a node shutting down).
func (m *Manager) envBarrier(ctx context.Context, v *vm) {
	if err := v.lockEnv(ctx); err != nil {
		return
	}
	v.unlockEnv()
}

// ApplyEnvironment puts a set of variables and secret files in force in a
// READY VM (node.proto: ApplyEnvironment). The guest checks the limits and its
// status is passed on; the node answers revision 0 (it only opens the
// ingress) itself, so it works while the guest agent hangs.
func (m *Manager) ApplyEnvironment(ctx context.Context, req *nodev1.ApplyEnvironmentRequest) (_ *nodev1.ApplyEnvironmentResponse, err error) {
	if err := m.beginNodeOperation(); err != nil {
		return nil, err
	}
	defer m.wg.Done()
	ctx, end, err := m.beginWork(ctx, req.GetSandboxId(), "ApplyEnvironment")
	if err != nil {
		return nil, err
	}
	defer end(&err)
	s, err := m.readySession(req.GetSandboxId())
	if err != nil {
		return nil, err
	}
	if err := checkRevisionZero(req); err != nil {
		return nil, err
	}
	v := s.vm
	if err := v.lockEnv(ctx); err != nil {
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	defer v.unlockEnv()
	// The call may have waited for the lock for long. It acts only on the start
	// it arrived in, and only while its caller is there: a lock that came free
	// at the moment the deadline passed is no reason to go on.
	if err := envCallerGone(ctx); err != nil {
		return nil, err
	}
	if s.ctx.Err() != nil {
		return nil, envSessionGone(s)
	}
	if req.GetRevision() == 0 {
		if err := m.openIngress(ctx, s); err != nil {
			return nil, err
		}
		return &nodev1.ApplyEnvironmentResponse{Revision: v.envRevision(s)}, nil
	}

	before := v.envRevision(s)
	res, err := m.applyToGuest(ctx, s, req)
	if err != nil {
		m.log.Debug("node: environment refused or failed", "sandbox", v.id,
			"revision", req.GetRevision(), "code", status.Code(err))
		return nil, err
	}
	// The guest answers with the revision in force: the request's, or a
	// higher one when the call was late.
	v.recordEnvRevision(s.client, res.GetRevision())
	if err := m.finishWipe(s, req, res, before); err != nil {
		return nil, err
	}
	if req.GetOpenIngress() && res.GetRevision() == req.GetRevision() {
		if err := m.openIngress(ctx, s); err != nil {
			return nil, err
		}
	}
	m.log.Debug("node: environment applied", "sandbox", v.id, "revision", res.GetRevision(),
		"env", len(req.GetEnv()), "files", len(req.GetFiles()), "skipped", len(res.GetSkipped()), "wiped", res.GetWiped())
	return res, nil
}

// finishWipe does the node's part of wipe_creator_logins once the guest
// answered, before the ingress may open: the variables of CreateVM and StartVM,
// which every command gets, may hold the creator's logins and go for good.
//
// before is the revision that was in force. When the call raised it, the guest
// has to say that it wiped: an agent that predates the wipe ignores the field
// and applies the rest. A repeated call answers with the first result, which
// proves nothing new, and clears the variables again in case that failed.
func (m *Manager) finishWipe(s *readySession, req *nodev1.ApplyEnvironmentRequest, res *nodev1.ApplyEnvironmentResponse, before uint64) error {
	if !req.GetWipeCreatorLogins() || res.GetRevision() != req.GetRevision() {
		return nil
	}
	if !res.GetWiped() {
		if before == req.GetRevision() {
			return nil
		}
		return status.Error(codes.Unimplemented, "ApplyEnvironment: the guest agent predates wipe_creator_logins; the ingress stays held")
	}
	v := s.vm
	// v.mu is held over the write, as in commitHydrated, the other writer of
	// the record in a READY period: an update lost to it would bring the
	// variables back.
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.session != s || s.ctx.Err() != nil || v.deleting {
		return envSessionEnded(s)
	}
	if err := m.store.CommitEnvCleared(v.id); err != nil {
		return status.Errorf(codes.Internal, "clear the sandbox's variables: %v", err)
	}
	v.meta.Env = nil
	return nil
}

// checkRevisionZero is the one rule of the request the node checks: revision
// 0 only opens the ingress, so open_ingress must be set and everything else
// empty.
func checkRevisionZero(req *nodev1.ApplyEnvironmentRequest) error {
	if req.GetRevision() != 0 {
		return nil
	}
	if !req.GetOpenIngress() || len(req.GetEnv()) > 0 || len(req.GetFiles()) > 0 ||
		req.GetScrub() || len(req.GetScrubPaths()) > 0 || req.GetGitCredentials() || req.GetWipeCreatorLogins() {
		return status.Error(codes.InvalidArgument, "ApplyEnvironment: revision 0 only opens the ingress: set open_ingress and nothing else")
	}
	return nil
}

// recordEnvRevision notes the revision a call to the guest connection client
// left in force. The revision belongs to the guest, not to one ready session:
// while v.client is still that connection it goes to the live session or, when
// there is none (a reset claimed and not yet aborted), to what a session armed
// again will start with. A call that outlived its session so lands in the
// session that replaced it over the same guest. When the connection changed
// (the machine was reset) the guest has lost it all and nothing is recorded.
func (v *vm) recordEnvRevision(client guestv1.GuestClient, rev uint64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.client != client {
		return
	}
	if v.session != nil {
		v.session.envRev = rev
	} else {
		v.envKept = rev
	}
}

// envRevision is the revision in force in s, or 0 once s has ended.
func (v *vm) envRevision(s *readySession) uint64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.session != s {
		return 0
	}
	return s.envRev
}

// applyToGuest sends the request to the guest on a context that ends with the
// caller or with the ready session, whichever is first. A refusal leaves the
// revision as it was; any other failure may have left a mix of the old and
// the new set, so the guest is asked what is in force.
func (m *Manager) applyToGuest(ctx context.Context, s *readySession, req *nodev1.ApplyEnvironmentRequest) (*nodev1.ApplyEnvironmentResponse, error) {
	v := s.vm
	callCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	defer context.AfterFunc(s.ctx, func() { cancel(context.Cause(s.ctx)) })()

	res, err := s.client.ApplyEnvironment(callCtx, &guestv1.ApplyEnvironmentRequest{
		Revision:       req.GetRevision(),
		Env:            req.GetEnv(),
		Files:          req.GetFiles(),
		Scrub:          req.GetScrub(),
		ScrubPaths:     req.GetScrubPaths(),
		GitCredentials: req.GetGitCredentials(),

		WipeCreatorLogins: req.GetWipeCreatorLogins(),
	})
	if m.afterGuestApply != nil {
		// Test seam: the call has returned, its outcome is not recorded yet.
		m.afterGuestApply(v)
	}
	if err == nil {
		return res, nil
	}
	switch status.Code(err) {
	case codes.InvalidArgument, codes.AlreadyExists, codes.Unimplemented:
		// Refused: nothing changed, and an old guest changed nothing either.
		return nil, err
	}
	if s.ctx.Err() != nil {
		// The READY period ended under the call. Nobody can tell what the
		// guest holds now, so whatever session is armed again over the same
		// guest, now or later, must not carry a revision over.
		v.recordEnvRevision(s.client, 0)
		return nil, envSessionEnded(s)
	}
	m.recheckRevision(s)
	if cerr := ctx.Err(); cerr != nil {
		return nil, status.FromContextError(cerr).Err()
	}
	if c := status.Code(err); c == codes.Canceled || c == codes.Unknown {
		return nil, status.Error(codes.Unavailable, status.Convert(err).Message())
	}
	return nil, err
}

// recheckRevision asks the guest which revision is in force after a failed
// ApplyEnvironment and reports what it says; a guest that does not answer is
// revision 0. It does not use the caller's context, which may be the reason
// for the failure, only the ready session's and a timeout.
func (m *Manager) recheckRevision(s *readySession) {
	ctx, cancel := context.WithTimeout(s.ctx, envRecheckTimeout)
	defer cancel()
	var rev uint64
	if res, err := s.client.Ping(ctx, &guestv1.PingRequest{}); err == nil {
		rev = res.GetEnvironmentRevision()
	}
	s.vm.recordEnvRevision(s.client, rev)
}

// envCallerGone is the answer to a call whose context has ended, or nil.
func envCallerGone(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	return nil
}

// envSessionGone is the answer to a call that took its session when it
// arrived and finds, after it waited or right before the open, that the READY
// period is over: nothing was done, and the hold stays. A guest call cut off
// in the middle is different (envSessionEnded): its result is unknown.
func envSessionGone(s *readySession) error {
	return status.Errorf(codes.FailedPrecondition, "sandbox %s left READY: %v", s.sandboxID, context.Cause(s.ctx))
}

// envSessionEnded is the answer to a guest call cut off by the end of its READY
// period: UNAVAILABLE, as what the guest holds is unknown.
func envSessionEnded(s *readySession) error {
	return status.Errorf(codes.Unavailable, "sandbox %s left READY: %v", s.sandboxID, context.Cause(s.ctx))
}

// openIngress ends the hold of s's VM. The caller holds the VM's environment
// lock, which keeps every path that releases the allocation or sets it up
// again behind it, and it is checked here, right before the open, that s is
// still the VM's live session: only then is the allocation the one the call
// began with. Without a hold nothing is touched, no ruleset included.
func (m *Manager) openIngress(ctx context.Context, s *readySession) error {
	v := s.vm
	if m.beforeEnvOpen != nil {
		// Test seam: the session may end right here.
		m.beforeEnvOpen(v)
	}
	v.mu.Lock()
	live := v.session == s && s.ctx.Err() == nil && !v.deleting
	held := live && m.ingressHeldLocked(v)
	v.mu.Unlock()
	if !live {
		return envSessionGone(s)
	}
	if !held {
		return nil
	}
	// Right before the open, also on a node without tap networking, whose
	// record write takes no context.
	if err := envCallerGone(ctx); err != nil {
		return err
	}
	if m.net != nil {
		if err := m.net.OpenIngress(ctx, v.id); err != nil {
			return openError(ctx, err)
		}
		return nil
	}
	if err := m.store.CommitIngressOpen(v.id); err != nil {
		return openError(ctx, err)
	}
	v.mu.Lock()
	v.meta.IngressHeld = false
	v.mu.Unlock()
	return nil
}

// openError maps a failed open. The ingress stays held (the ruleset is closed
// again, or the record could not change), so the caller repeats.
func openError(ctx context.Context, err error) error {
	if cerr := ctx.Err(); cerr != nil && errors.Is(err, cerr) {
		return status.FromContextError(cerr).Err()
	}
	return status.Errorf(codes.Internal, "open the ingress: %v", err)
}
