package node

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Ready sessions (Phase 3).
//
// A readySession is one READY period of one VM: it begins when the record
// publishes READY with a live guest connection and ends, exactly once, at the
// first of
//
//   - the state leaving READY (STOPPING, FAILED, STOPPED, BOOTING for a
//     reset), wherever that happens;
//   - the guest connection being detached;
//   - a DeleteVM fence (deleting=true);
//   - manager shutdown (the session context derives from the manager's
//     lifetime context, and shutdown also leaves every session explicitly).
//
// Per-VM Phase 3 work (OpenPort streams, the guest-calls keeper, the health
// prober) derives its context from the session's, so it ends with the READY
// period; the session's cause (an error wrapping errSessionEnded) says why
// and maps to UNAVAILABLE for callers.
//
// Every field of vm that holds a session (vm.session, vm.sessionGen) is
// guarded by vm.mu. enterReadyLocked and leaveReadyLocked run with vm.mu held
// and never block: they only create or cancel a context. Every site that
// publishes READY then calls Manager.startSessionWorkLocked with the new
// session (still under vm.mu: it only spawns), which starts the guest-calls
// keeper and the health prober; work started on a session must end when its
// context is done.
//
// The rule every call site keeps: a record holds a non-nil session exactly
// while it reads READY, is not being deleted and has a guest client.

// errSessionEnded is the root cause of every ended ready session. Callers
// test it with errors.Is; the wrapping errors below name the reason.
var errSessionEnded = errors.New("node: vm ready session ended")

// Reasons a ready session ends. Each wraps errSessionEnded.
var (
	errSessionStopped  = fmt.Errorf("%w: vm stopping", errSessionEnded)
	errSessionReset    = fmt.Errorf("%w: vm reset", errSessionEnded)
	errSessionDeleted  = fmt.Errorf("%w: vm deleted", errSessionEnded)
	errSessionFailed   = fmt.Errorf("%w: vm failed", errSessionEnded)
	errSessionShutdown = fmt.Errorf("%w: node shutting down", errSessionEnded)
	errSessionFenced   = fmt.Errorf("%w: node self-fenced", errSessionEnded)
	// errSessionReplaced ends a session a newer one replaced. The lifecycle
	// never enters READY twice without leaving it; this is defensive.
	errSessionReplaced = fmt.Errorf("%w: replaced by a newer ready session", errSessionEnded)
)

// readySession is one READY period of a VM. Its fields other than streams and
// health are immutable after creation.
type readySession struct {
	// ctx is done when the READY period ends; context.Cause(ctx) wraps
	// errSessionEnded (or is the manager context's cause at shutdown).
	ctx    context.Context
	cancel context.CancelCauseFunc
	// vm is the record, sandboxID its id.
	vm        *vm
	sandboxID string
	// gen is this session's number on its VM, strictly increasing per VM
	// record, so a stale holder can tell its session was replaced.
	gen uint64
	// client is the guest connection of this READY period.
	client guestv1.GuestClient
	// envRev is the environment revision in force in this READY period
	// (ApplyEnvironment); guarded by vm.mu. It starts as the revision of the
	// Ping that made the VM READY and changes only in ApplyEnvironment.
	envRev uint64
	// streams counts this VM's open OpenPort streams.
	streams atomic.Int32
	// health is the prober's latest view of the VM (health.go), nil until the
	// first probe. Each stored value is immutable.
	health atomic.Pointer[healthState]
}

// Done is closed when the session ends.
func (s *readySession) Done() <-chan struct{} { return s.ctx.Done() }

// Err reports why the session ended, or nil while it is live. It is the
// context's cause: an error wrapping errSessionEnded, or the manager
// context's cause when the node shut down first.
func (s *readySession) Err() error {
	if s.ctx.Err() == nil {
		return nil
	}
	return context.Cause(s.ctx)
}

// enterReadyLocked starts a new ready session for v's current guest client
// as a child of parent (the manager's lifetime context) and stores it. Any
// session still stored is ended first. envRev is the environment revision of
// the guest's Ping that made the VM READY. v.mu must be held; it never
// blocks.
func (v *vm) enterReadyLocked(parent context.Context, envRev uint64) *readySession {
	v.leaveReadyLocked(errSessionReplaced)
	ctx, cancel := context.WithCancelCause(parent)
	v.sessionGen++
	s := &readySession{
		ctx:       ctx,
		cancel:    cancel,
		vm:        v,
		sandboxID: v.id,
		gen:       v.sessionGen,
		client:    v.client,
		envRev:    envRev,
	}
	v.session = s
	return s
}

// leaveReadyLocked ends v's ready session, if any, with cause and clears it.
// It is idempotent. v.mu must be held; it never blocks.
func (v *vm) leaveReadyLocked(cause error) {
	if v.session == nil {
		return
	}
	v.envKept = v.session.envRev
	v.session.cancel(cause)
	v.session = nil
}

// setStateLocked publishes a state other than READY and ends the ready
// session with cause. It is never used for READY: a READY publication is an
// explicit `v.state = READY` followed by enterReadyLocked (or
// rearmReadyLocked) at its own site. A READY argument is refused: the
// session still ends and the state stays unchanged. v.mu must be held.
func (v *vm) setStateLocked(state nodev1.VMState, cause error) {
	v.leaveReadyLocked(cause)
	if state == nodev1.VMState_VM_STATE_READY {
		return
	}
	v.state = state
}

// detachGuestLocked ends v's ready session with cause, clears the guest
// connection and client and returns the connection for the caller to close
// outside the lock. What a failed snapshot left open about that guest goes with
// it. v.mu must be held.
func (v *vm) detachGuestLocked(cause error) *grpc.ClientConn {
	v.leaveReadyLocked(cause)
	conn := v.conn
	v.conn, v.client = nil, nil
	v.unthawed = nil
	return conn
}

// rearmReadyLocked starts a session for a record that reads READY with a
// guest client and none stored: a reset that aborted before touching the
// guest, or a DeleteVM whose fence lifted after a failed attempt. It returns
// the new session, or nil when it started none. v.mu must be held.
func (v *vm) rearmReadyLocked(parent context.Context) *readySession {
	if v.session == nil && !v.deleting && v.state == nodev1.VMState_VM_STATE_READY && v.client != nil {
		// The guest was not touched: the session keeps the revision the
		// one before had, neither losing it nor inventing one.
		return v.enterReadyLocked(parent, v.envKept)
	}
	return nil
}

// readySession returns the live ready session of a READY VM, with the same
// errors as ready: NOT_FOUND for an unknown or deleting id,
// FAILED_PRECONDITION for a VM that is not READY or has no session.
func (m *Manager) readySession(id string) (*readySession, error) {
	v, err := m.lookup(id)
	if err != nil {
		return nil, err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.deleting {
		return nil, status.Errorf(codes.NotFound, "sandbox %s not found", id)
	}
	if v.state != nodev1.VMState_VM_STATE_READY {
		return nil, status.Errorf(codes.FailedPrecondition, "sandbox %s is %s", id, vmStateName(v.state))
	}
	if v.session == nil || v.session.ctx.Err() != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "sandbox %s has no guest connection", id)
	}
	return v.session, nil
}
