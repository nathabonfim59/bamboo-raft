package node

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
)

// The settle: what is left of a snapshot whose guest was slow to freeze.
//
// A guest can take minutes to freeze its file system (one of its CPUs is stuck
// in an interrupt), and a Freeze that began can't be called back: it takes
// effect whenever it is done, also when nobody waits for it any more. Such a
// snapshot fails, but the VM is healthy, so it stays READY and the node goes on
// asking the guest until it is proven thawed. Only when that takes longer than
// snapshotSettleBound is the VM FAILED.
//
// vm.unthawed says that the proof is missing. While it is set, a snapshot that
// would freeze the guest is refused. The settle is work of the ready session
// and never takes the VM's operation gate: a stop, reset or delete ends the
// session and so the settle, and a session armed again over the same guest
// goes on with it, to the same deadline.

const (
	// snapshotSettleBound is how long a VM stays READY while its guest is not
	// proven thawed (Config.snapshotSettle).
	snapshotSettleBound = 10 * time.Minute
	// guestThawRetry is the pause between two requests of a guestThaw.
	guestThawRetry = 50 * time.Millisecond
)

// unthawedGuest is a guest that may be frozen, or freeze yet, by a snapshot
// that failed. It is immutable.
type unthawedGuest struct {
	since    time.Time
	deadline time.Time
	// cause is the snapshot's error.
	cause error
}

// guestThaw proves that no freeze of the node holds a guest's file system.
type guestThaw struct {
	guest guestv1.GuestClient
	// lease is the lease of the Freeze that finds a token. It counts only when
	// the guest is not frozen any more by then and freezes anew.
	lease time.Duration
	// refused is set once the guest answered a request with an error. Without
	// it a failure only means that the guest was too slow.
	refused bool
}

// note keeps whether err is an answer of the guest that says something is
// wrong. FAILED_PRECONDITION is none: it says who holds the freeze.
func (t *guestThaw) note(err error) {
	switch status.Code(err) {
	case codes.OK, codes.DeadlineExceeded, codes.Canceled, codes.FailedPrecondition:
	default:
		t.refused = true
	}
}

// ask asks the guest whether it is frozen, with a Thaw that names no lease and
// so never thaws. The guest answers after a Freeze that still runs.
func (t *guestThaw) ask(ctx context.Context) (frozen bool, err error) {
	_, err = t.guest.Thaw(ctx, &guestv1.ThawRequest{})
	t.note(err)
	if status.Code(err) == codes.FailedPrecondition {
		return true, nil
	}
	return false, err
}

// token finds the lease of a frozen guest: its Freeze returns the live token.
// It tries until ctx ends.
func (t *guestThaw) token(ctx context.Context) (string, error) {
	for {
		resp, err := t.guest.Freeze(ctx, &guestv1.FreezeRequest{LeaseMs: uint32(t.lease / time.Millisecond)})
		if err == nil && resp.GetLeaseToken() != "" {
			return resp.GetLeaseToken(), nil
		}
		t.note(err)
		if err == nil {
			t.refused = true
			err = errors.New("guest Freeze returned an empty lease token")
		}
		if err := t.pause(ctx, err); err != nil {
			return "", err
		}
	}
}

// thaw thaws the guest that token's lease holds. It tries until ctx ends.
func (t *guestThaw) thaw(ctx context.Context, token string) error {
	for {
		_, err := t.guest.Thaw(ctx, &guestv1.ThawRequest{LeaseToken: token})
		if err == nil {
			return nil
		}
		t.note(err)
		if err := t.pause(ctx, err); err != nil {
			return err
		}
	}
}

// prove returns nil once the guest is proven thawed. It tries until ctx ends.
func (t *guestThaw) prove(ctx context.Context) error {
	for {
		frozen, err := t.ask(ctx)
		if err == nil && !frozen {
			return nil
		}
		if err == nil {
			break
		}
		if err := t.pause(ctx, err); err != nil {
			return fmt.Errorf("ask whether the guest is frozen: %w", err)
		}
	}
	token, err := t.token(ctx)
	if err != nil {
		return fmt.Errorf("find the freeze lease: %w", err)
	}
	if err := t.thaw(ctx, token); err != nil {
		return fmt.Errorf("thaw the guest: %w", err)
	}
	return nil
}

// pause waits before the next try, or returns err with the end of ctx.
func (t *guestThaw) pause(ctx context.Context, err error) error {
	select {
	case <-ctx.Done():
		return errors.Join(context.Cause(ctx), err)
	case <-time.After(guestThawRetry):
		return nil
	}
}

// errUnthawed refuses a snapshot that would freeze a guest which is not proven
// thawed yet.
func errUnthawed(id string) error {
	return status.Errorf(codes.Unavailable,
		"sandbox %s: the node still waits for the guest to thaw after an earlier snapshot; retry later", id)
}

// snapshotFailed decides, after cleanupSnapshot, what a failed snapshot leaves
// behind: a VM that is proven to run, one whose guest only was too slow to
// answer (it stays READY and settles), or a FAILED one. It returns the error of
// the snapshot. The caller holds the VM's operation gate.
func (m *Manager) snapshotFailed(v *vm, client guestv1.GuestClient, run *snapshotRun, cause error) error {
	switch {
	case !snapshotRuntimeUnsafe(run):
		return cause
	case snapshotGuestSlow(run):
		m.startSettle(v, client, cause)
		return cause
	}
	if err := m.markSnapshotRuntimeFailed(v, cause); err != nil {
		return errors.Join(cause, err)
	}
	return cause
}

// snapshotGuestSlow reports that the vCPUs run and that no answer of the guest
// spoke against a thaw: it only didn't answer in time.
func snapshotGuestSlow(run *snapshotRun) bool {
	return (run.resumed || !run.pauseAttempted) && !run.refused
}

// startSettle records that client's guest is not proven thawed and starts the
// settle in the VM's ready session. Without a session (a delete is waiting, the
// node shuts down) the next one starts it, if there is one.
func (m *Manager) startSettle(v *vm, client guestv1.GuestClient, cause error) {
	now := time.Now()
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.client != client {
		return // the guest is gone, and its freeze with it
	}
	v.unthawed = &unthawedGuest{since: now, deadline: now.Add(m.cfg.snapshotSettle), cause: cause}
	// Under the lock, so that it comes before what the settle logs.
	m.log.Warn("node: a snapshot failed while its guest froze; waiting for the guest to thaw",
		"sandbox", v.id, "bound", m.cfg.snapshotSettle, "error", cause)
	if s := v.session; s != nil {
		m.goSessionWork(func() { m.settleThaw(s) })
	}
}

// settleThaw asks the guest of s until it is proven thawed, the session ends or
// the settle's time is over. It asks at least once.
func (m *Manager) settleThaw(s *readySession) {
	v := s.vm
	ctx := s.ctx
	v.mu.Lock()
	u := v.unthawed
	v.mu.Unlock()
	if u == nil {
		return
	}
	for {
		// The short lease: a Freeze that comes too late to find the lease and
		// freezes the guest anew must not hold it for long.
		t := guestThaw{guest: s.client, lease: cutFreezeLease}
		askCtx, cancel := context.WithTimeout(ctx, m.cfg.SnapshotCleanupTimeout)
		err := t.prove(askCtx)
		cancel()
		if err == nil {
			m.settled(s, u)
			return
		}
		if ctx.Err() != nil {
			return
		}
		if !time.Now().Before(u.deadline) {
			m.settleGivesUp(s, u, err)
			return
		}
	}
}

// settled ends a settle whose guest is proven thawed. A session that ended
// meanwhile leaves the proof to the next one.
func (m *Manager) settled(s *readySession, u *unthawedGuest) {
	v := s.vm
	v.mu.Lock()
	current := v.session == s
	if current {
		v.unthawed = nil
	}
	v.mu.Unlock()
	if current {
		m.log.Info("node: the guest is thawed after a failed snapshot", "sandbox", v.id, "waited", time.Since(u.since))
	}
}

// settleGivesUp makes a VM FAILED whose guest was not proven thawed in time.
func (m *Manager) settleGivesUp(s *readySession, u *unthawedGuest, last error) {
	if m.cfg.beforeSettleGiveUp != nil {
		m.cfg.beforeSettleGiveUp()
	}
	waited := time.Since(u.since)
	v := s.vm
	v.mu.Lock()
	if v.session != s {
		v.mu.Unlock() // a stop, reset or delete has the VM
		return
	}
	v.unthawed = nil
	err := m.failSnapshotRuntimeLocked(v, fmt.Errorf("the guest is not proven thawed after %v: %w", waited.Round(time.Second), errors.Join(u.cause, last)))
	v.mu.Unlock()
	m.log.Warn("node: a guest did not thaw after a failed snapshot; the vm is failed",
		"sandbox", v.id, "waited", waited, "error", last, "persist", err)
}
