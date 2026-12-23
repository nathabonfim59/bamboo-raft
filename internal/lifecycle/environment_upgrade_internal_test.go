package lifecycle

import (
	"context"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestStaleWithTheMark (U2): a row that still says an upgrade's call may have put
// another version in force is stale for a READY VM whatever its revision and delivery,
// the equal revision of a lost answer included, and never for a VM that is not READY.
func TestStaleWithTheMark(t *testing.T) {
	mark := new(uuid.NewV7())
	vm := func(state nodev1.VMState, revision uint64, held bool) *nodev1.VM {
		return &nodev1.VM{State: state, EnvironmentRevision: revision, IngressHeld: held}
	}
	ready := nodev1.VMState_VM_STATE_READY
	for _, c := range []struct {
		name     string
		delivery db.EnvDelivery
		mark     *uuid.UUID
		vm       *nodev1.VM
		want     bool
	}{
		{"applied, same revision, no mark", db.EnvDeliveryApplied, nil, vm(ready, 4, false), false},
		{"applied, same revision, marked", db.EnvDeliveryApplied, mark, vm(ready, 4, false), true},
		{"call delivery, marked", db.EnvDeliveryCall, mark, vm(ready, 4, false), true},
		{"vm delivery, marked", db.EnvDeliveryVM, mark, vm(ready, 4, false), true},
		{"marked, VM stopped", db.EnvDeliveryApplied, mark, vm(nodev1.VMState_VM_STATE_STOPPED, 4, false), false},
	} {
		t.Run(c.name, func(t *testing.T) {
			sbx := db.Sandbox{EnvDelivery: c.delivery, EnvironmentRevision: 4, EnvApplyingVersionID: c.mark}
			if got := environmentStale(sbx, c.vm); got != c.want {
				t.Fatalf("stale = %v, want %v", got, c.want)
			}
		})
	}
}

// TestUpgradeLimits: a start keeps the limits of the start pipeline; an upgrade has
// 20 s for the node call, a way back of 15 s, and one try each.
func TestUpgradeLimits(t *testing.T) {
	w := &Worker{upgradeApply: DefaultUpgradeApplyTimeout, upgradeRollback: DefaultUpgradeRollbackTimeout, upgradeBudget: DefaultUpgradeBudget}
	if DefaultUpgradeApplyTimeout != 20*time.Second || DefaultUpgradeRollbackTimeout != 15*time.Second || DefaultUpgradeBudget != 40*time.Second {
		t.Fatal("the times of an upgrade are 20 s, 15 s and 40 s")
	}
	start := environmentBoot{}.applyLimits(w)
	forward := environmentBoot{upgrade: &upgradeRun{}}.applyLimits(w)
	back := environmentBoot{upgrade: &upgradeRun{rollback: true}}.applyLimits(w)
	if start == forward || start == back || forward == back {
		t.Fatalf("start %+v, forward %+v, back %+v", start, forward, back)
	}
	if forward.try != 20*time.Second || back.try != 15*time.Second || forward.tries != 1 || back.tries != 1 {
		t.Fatalf("forward %+v, back %+v", forward, back)
	}
	if forward.step < forward.try || back.step < back.try {
		t.Fatalf("a step shorter than one try: %+v %+v", forward, back)
	}
}

// wayBackStore adds to the in-memory store what a refused restore reads and does.
type wayBackStore struct {
	*envStore
	stops int
}

func (s *wayBackStore) SandboxAny(context.Context, uuid.UUID, string) (db.Sandbox, error) {
	return s.sbx, nil
}

func (s *wayBackStore) AcceptInternalStop(context.Context, db.InternalStopParams) (db.StopOperation, db.Sandbox, error) {
	s.stops++
	return db.StopOperation{}, s.sbx, nil
}

// TestRestoreRefusedWithTheMark (ruling 6): a pinned set that the node refuses stops
// a sandbox that nobody can get into, and never one that is open and may hold a
// version that an upgrade put in force; people are in it. The refusal of an open one
// is said once. Without the mark an open VM is stopped as before.
func TestRestoreRefusedWithTheMark(t *testing.T) {
	for _, c := range []struct {
		name      string
		held      bool
		mark      bool
		wantStops int
		wantWarn  int
	}{
		{"open, marked", false, true, 0, 1},
		{"held, marked", true, true, 1, 0},
		{"open, not marked", false, false, 1, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newEnvRig(t, c.held)
			store := &wayBackStore{envStore: r.store}
			r.w.store = store
			r.store.sbx.State, r.store.sbx.EnvironmentRevision = db.StateReady, 3
			r.store.sbx.EnvDelivery = db.EnvDeliveryApplied
			if c.mark {
				r.store.sbx.EnvApplyingVersionID = new(uuid.NewV7())
			}
			r.client.onApply = func(*nodev1.ApplyEnvironmentRequest, func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error) {
				return nil, status.Error(codes.Internal, "refused")
			}
			b := r.boot
			b.sbx = r.store.sbx
			in, err := r.w.restoreEnvironment(t.Context(), b.lease.Context(), &db.SandboxGuard{}, b)
			if in || err != nil {
				t.Fatalf("in=%v, %v", in, err)
			}
			if store.stops != c.wantStops {
				t.Fatalf("%d stops, want %d", store.stops, c.wantStops)
			}
			if got := strings.Count(r.logs.String(), "left running"); got != c.wantWarn {
				t.Fatalf("%d warnings, want %d: %s", got, c.wantWarn, r.logs)
			}
			if strings.Contains(r.logs.String(), "planted") {
				t.Fatal("the log holds a planted value")
			}
		})
	}
}

// TestRefusalIsSaidOncePerRevision: the same refusal in the next round is not said
// again; another revision is.
func TestRefusalIsSaidOncePerRevision(t *testing.T) {
	var o warnOnce
	if !o.mark("bx_a", "3") || o.mark("bx_a", "3") || !o.mark("bx_a", "4") || !o.mark("bx_b", "3") {
		t.Fatal("warnOnce does not say a refusal once per sandbox and revision")
	}
}

// awaitFake is a listener that answers as told: at once (a notification), or when
// its context ends (nothing came).
type awaitFake struct{ atOnce bool }

func (a awaitFake) Await(ctx context.Context) error {
	if a.atOnce {
		return nil
	}
	<-ctx.Done()
	return ctx.Err()
}

// TestAwaitEnvironmentLosesNoWake: a notification and a wake that come together, over
// and over. The wake is either taken by this wait, which then says "look now", or it
// is still there for the next one; a goroutine of an earlier wait never takes the wake
// of a job that ends after it returned.
func TestAwaitEnvironmentLosesNoWake(t *testing.T) {
	w := &Worker{envWake: make(chan struct{}, 1)}
	for i := range 5000 {
		w.wakeEnvironment()
		if err := w.awaitEnvironment(t.Context(), awaitFake{atOnce: true}); err != nil {
			t.Fatalf("round %d: a notification is a look now, got %v", i, err)
		}
		// Taken together with the notification, or kept: drain it, then a new wake
		// (a job that ends now) must be there at once.
		select {
		case <-w.envWake:
		default:
		}
		w.wakeEnvironment()
		select {
		case <-w.envWake:
		default:
			t.Fatalf("round %d: the wake of a job that ended after the wait returned was taken", i)
		}
	}
}

// TestAwaitEnvironmentWakes: with no notification the end of a job ends the wait
// at once, and the poll does not have to run out; ctx ends it with its error.
func TestAwaitEnvironmentWakes(t *testing.T) {
	w := &Worker{envWake: make(chan struct{}, 1)}
	time.AfterFunc(20*time.Millisecond, w.wakeEnvironment)
	start := time.Now()
	if err := w.awaitEnvironment(t.Context(), awaitFake{}); err != nil || time.Since(start) > 5*time.Second {
		t.Fatalf("after %v: %v", time.Since(start), err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(20*time.Millisecond, cancel)
	if err := w.awaitEnvironment(ctx, awaitFake{}); err == nil {
		t.Fatal("a canceled context is not a wake")
	}
}
