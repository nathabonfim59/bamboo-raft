package lifecycle_test

// Kept disks, the tests that wrap the store methods added with them: the
// was-ready check in front of DeleteVM and the internal stop's acceptance.
// Gated by BBRAFT_TEST_DATABASE_URL (dbtest.Open).

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// keptReadyStore fails SandboxWasReady while fail is set.
type keptReadyStore struct {
	*db.Store
	fail bool
}

func (s *keptReadyStore) SandboxWasReady(ctx context.Context, owner uuid.UUID, id string) (bool, error) {
	if s.fail {
		return false, errors.New("read refused by the test")
	}
	return s.Store.SandboxWasReady(ctx, owner, id)
}

// TestFailedFirstBootCleanup: what a failed first boot left is deleted as
// before, but not while the store cannot say whether the sandbox was ready:
// then the VM and the reservation stay, and the next round finishes.
func TestFailedFirstBootCleanup(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	n := e.startNode(t, "node-a")
	own := e.owner(t)
	res := e.createSandbox(t, own, "node-a", 1)
	id := res.Sandbox.ID
	n.setCreateHook(func(context.Context, *nodev1.CreateVMRequest) (*nodev1.VM, error) {
		return nil, status.Error(codes.InvalidArgument, "no such image")
	})
	store := &keptReadyStore{Store: e.store, fail: true}
	w := e.workerWithStore(t, store, lifecycle.Options{})
	mustProcess(t, w)
	w.ReapOnce(t.Context())
	if got := e.sandbox(t, own, id); got.State != db.StateError || got.Reserved == (db.Resources{}) {
		t.Fatalf("sandbox = %s reserved %+v; want error with its reservation", got.State, got.Reserved)
	}
	if d := n.deleteCalls(); len(d) != 0 {
		t.Fatalf("DeleteVM calls without knowing: %v", d)
	}
	store.fail = false
	w.ReapOnce(t.Context())
	if d := n.deleteCalls(); len(d) == 0 {
		t.Fatal("the failed first boot was never cleaned up")
	}
	if r := e.nodeReserved(t, "node-a"); r != (db.Resources{}) {
		t.Fatalf("node reservation = %+v, want none", r)
	}
}

// keptRaceStore runs before in front of every internal stop acceptance.
type keptRaceStore struct {
	*db.Store
	before func()
	err    error // the acceptance's answer
}

func (s *keptRaceStore) AcceptInternalStop(ctx context.Context, p db.InternalStopParams) (db.StopOperation, db.Sandbox, error) {
	s.before()
	op, sbx, err := s.Store.AcceptInternalStop(ctx, p)
	s.err = err
	return op, sbx, err
}

// TestUserStopBeatsInternalStop: a user's stop accepted after the reaper
// looked at the VM wins. It stays a requested stop, so with snapshots off it
// erases the disk.
func TestUserStopBeatsInternalStop(t *testing.T) {
	e, n, mem := genSetup(t, true)
	own := e.owner(t)
	store := &keptRaceStore{Store: e.store}
	w := genWorker(t, e, store, mem, lifecycle.Options{})
	sbx := genCreate(t, e, w, own, new(false))
	var user db.StopOperation
	store.before = func() { user = e.acceptStop(t, own, sbx.ID, false) }
	keptFail(t, n.Node, sbx.ID, "qemu exited")
	w.ReapOnce(t.Context())
	if !errors.Is(store.err, db.ErrConflict) {
		t.Fatalf("internal acceptance: %v, want ErrConflict", store.err)
	}
	got := e.sandbox(t, own, sbx.ID)
	if got.ErrorReason != "" || derefString(got.StopOperationID) != user.ID {
		t.Fatalf("row = %q stop %v, want the user's stop %s without a reason", got.ErrorReason, got.StopOperationID, user.ID)
	}
	mustProcess(t, w)
	if got := e.sandbox(t, own, sbx.ID); got.State != db.StateArchived || got.DiskNodeID != nil {
		t.Fatalf("sandbox = %s disk %v, want archived and erased", got.State, got.DiskNodeID)
	}
}
