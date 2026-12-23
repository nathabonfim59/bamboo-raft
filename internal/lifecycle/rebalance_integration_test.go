package lifecycle_test

// Rebalancing (-lifecycle.rebalance) end to end: a create that answers
// out_of_capacity only for want of disk evicts safe stopped disks through the
// real store (the eviction transaction, the sandbox guard, vm_evictions) and
// deletes the copies on nodefakes reached through nodelink and the gateway;
// an evicted sandbox later resumes from the object store. Unsafe disks (no
// final generation) are never touched. PostgreSQL; they skip unless
// BBRAFT_TEST_DATABASE_URL is set (dbtest.Open). They reuse the disk-pressure
// harness (dpEnv).

import (
	"context"
	"errors"
	"io"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
)

// rbtEvictor deletes the copy of an evicted sandbox through the gateway, as
// the server's evictor does.
type rbtEvictor struct{ r *dpEnv }

func (e rbtEvictor) DeleteVM(ctx context.Context, nodeID, sandboxID string) error {
	c, err := e.r.factory.Dial(nodeID)
	if err != nil {
		return err
	}
	defer c.Close()
	_, err = c.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: sandboxID})
	return err
}

// rbtScheduler is the harness scheduler with rebalancing on.
func rbtScheduler(t *testing.T, r *dpEnv) *scheduler.Scheduler {
	t.Helper()
	s, err := scheduler.New(scheduler.Options{
		Store: r.store, Log: quiet(),
		Dial: func(nodeID string) (scheduler.NodeClient, io.Closer, error) {
			c, err := r.factory.Dial(nodeID)
			if err != nil {
				return nil, nil, err
			}
			return c, c, nil
		},
		FreshWithin: time.Minute, ProbeTimeout: 500 * time.Millisecond,
		ResumeElsewhere: r.store,
		RebalanceStore:  r.store,
		Evictor:         rbtEvictor{r: r},
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// rbtAdmit is a fresh create of one vCPU, 512 MiB and diskGiB.
func rbtAdmit(r *dpEnv, diskGiB uint64) scheduler.AdmitRequest {
	return scheduler.AdmitRequest{
		ID: ids.Sandbox(), Owner: r.own, MachineType: "small", Name: "rbt",
		Reserve: db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: diskGiB}, MaxAttempts: 1,
	}
}

// TestRebalanceEvictsThenResumesFromStore: a stopped sandbox's disk is the
// only thing filling node-a. A create that needs one GiB more evicts it
// (rebalance reason, copy deleted, row closed) and lands on node-a; the
// evicted sandbox later resumes from the object store on node-b with its
// files.
func TestRebalanceEvictsThenResumesFromStore(t *testing.T) {
	r := newDPEnv(t, 0, "node-a", "node-b")
	a := r.nodes["node-a"]
	sbx := r.boot(t, "node-a", "rebalanced then resumed")
	r.stop(t, sbx.ID)
	r.lowDisk(t, "node-a", 99) // 1 GiB free; the stopped disk holds 1 GiB of the 99
	r.lowDisk(t, "node-b", 100)

	s := rbtScheduler(t, r)
	res, err := s.Admit(t.Context(), rbtAdmit(r, 2))
	if err != nil {
		t.Fatalf("admit = %v, want the create placed after making room", err)
	}
	newID := res.Sandbox.ID
	if got := derefString(res.Sandbox.NodeID); got != "node-a" {
		t.Fatalf("create landed on %q, want node-a", got)
	}
	r.evicted(t, a, sbx.ID)
	if ev := r.evictions(t, sbx.ID); len(ev) != 1 || ev[0].open || ev[0].reason != db.RebalanceReason {
		t.Fatalf("evictions = %+v, want one closed rebalance row", ev)
	}
	if deletes := a.deleteCalls(); len(deletes) != 1 || deletes[0] != sbx.ID {
		t.Fatalf("DeleteVM calls on node-a = %v, want [%s]", deletes, sbx.ID)
	}

	// The evicted sandbox resumes from the store; node-a is full again.
	r.lowDisk(t, "node-b", 0)
	acc := r.resume(t, sbx.ID)
	// The queue is oldest first: the create that rebalancing admitted has its
	// own provision job ahead of the resume job. Process jobs until the resume lands.
	for range 4 {
		if r.sandbox(t, r.own, sbx.ID).State == db.StateReady {
			break
		}
		if !mustProcess(t, r.w) {
			t.Fatal("job not claimed")
		}
	}
	if created := r.sandbox(t, r.own, newID); created.State != db.StateReady {
		t.Fatalf("the rebalanced create is %s (%s), want ready", created.State, created.ErrorReason)
	}
	got := r.sandbox(t, r.own, sbx.ID)
	switch {
	case got.State != db.StateReady:
		t.Fatalf("state = %s (%s)", got.State, got.ErrorReason)
	case derefString(got.NodeID) != "node-b" || derefString(got.DiskNodeID) != "node-b":
		t.Fatalf("node=%v disk=%v, want node-b", got.NodeID, got.DiskNodeID)
	case acc.Sandbox.ID != sbx.ID:
		t.Fatalf("resumed %s, want %s", acc.Sandbox.ID, sbx.ID)
	}
	if note, err := os.ReadFile(dpNotePath(r.roots["node-b"], sbx.ID)); err != nil || string(note) != "rebalanced then resumed" {
		t.Fatalf("note on node-b = %q, %v", note, err)
	}
}

// TestRebalanceNeverEvictsAnUnsafeDisk: a stopped sandbox without its final
// generation keeps the only full copy of its disk; no create makes room by
// evicting it, and the create answers out_of_capacity.
func TestRebalanceNeverEvictsAnUnsafeDisk(t *testing.T) {
	r := newDPEnv(t, 0, "node-a", "node-b")
	a := r.nodes["node-a"]
	sbx := r.boot(t, "node-a", "the only copy")
	r.stopNoGen(t, sbx.ID)
	r.lowDisk(t, "node-a", 99)
	r.lowDisk(t, "node-b", 100)

	s := rbtScheduler(t, r)
	if _, err := s.Admit(t.Context(), rbtAdmit(r, 2)); !errors.Is(err, scheduler.ErrNoCapacity) {
		t.Fatalf("admit = %v, want ErrNoCapacity", err)
	}
	if deletes := a.deleteCalls(); len(deletes) != 0 {
		t.Fatalf("DeleteVM calls = %v, want none", deletes)
	}
	got := r.sandbox(t, r.own, sbx.ID)
	if got.State != db.StateArchived || derefString(got.DiskNodeID) != "node-a" {
		t.Fatalf("unsafe sandbox changed: state=%s disk=%v", got.State, got.DiskNodeID)
	}
	if ev := r.evictions(t, sbx.ID); len(ev) != 0 {
		t.Fatalf("evictions = %+v, want none", ev)
	}
}

// TestRebalanceSkipsABusySandbox (h): a candidate whose sandbox guard another
// job holds is not evicted; the plan takes the next one.
func TestRebalanceSkipsABusySandbox(t *testing.T) {
	r := newDPEnv(t, 0, "node-a", "node-b")
	a := r.nodes["node-a"]
	busy := r.boot(t, "node-a", "busy")
	r.stop(t, busy.ID)
	r.olderStop(t, busy.ID) // listed first
	other := r.boot(t, "node-a", "free")
	r.stop(t, other.ID)
	r.lowDisk(t, "node-a", 99)
	r.lowDisk(t, "node-b", 100)

	guard, err := r.store.AcquireSandboxGuard(t.Context(), r.own, busy.ID)
	if err != nil {
		t.Fatalf("acquire guard: %v", err)
	}
	defer guard.Release(t.Context())

	s := rbtScheduler(t, r)
	if _, err := s.Admit(t.Context(), rbtAdmit(r, 2)); err != nil {
		t.Fatalf("admit = %v", err)
	}
	r.evicted(t, a, other.ID)
	if got := r.sandbox(t, r.own, busy.ID); got.DiskNodeID == nil {
		t.Fatal("the sandbox under a held guard was evicted")
	}
	if deletes := a.deleteCalls(); len(deletes) != 1 || deletes[0] != other.ID {
		t.Fatalf("DeleteVM calls = %v, want only %s", deletes, other.ID)
	}
}

// TestRebalanceRacingCreatesEvictOnce (f): creates racing for the same node
// never evict a sandbox twice; the loser's row recheck answers a conflict
// and it moves on to the next candidate.
func TestRebalanceRacingCreatesEvictOnce(t *testing.T) {
	r := newDPEnv(t, 0, "node-a", "node-b")
	a := r.nodes["node-a"]
	var stopped []string
	for range 3 {
		sbx := r.boot(t, "node-a", "race")
		r.stop(t, sbx.ID)
		stopped = append(stopped, sbx.ID)
	}
	r.lowDisk(t, "node-a", 100) // full; each create needs 1 GiB
	r.lowDisk(t, "node-b", 100)

	s := rbtScheduler(t, r)
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
		ok   int
	)
	for range 2 {
		wg.Go(func() {
			_, err := s.Admit(t.Context(), rbtAdmit(r, 1))
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, err)
				return
			}
			ok++
		})
	}
	wg.Wait()
	if ok == 0 {
		t.Fatalf("no create succeeded: %v", errs)
	}
	for _, err := range errs {
		if !errors.Is(err, scheduler.ErrNoCapacity) {
			t.Fatalf("a racing create failed with %v, want only out_of_capacity", err)
		}
	}
	for _, id := range stopped {
		if n := r.events(t, id)[db.EventSandboxDiskEvicted]; n > 1 {
			t.Fatalf("%s evicted %d times", id, n)
		}
		if ev := r.evictions(t, id); len(ev) > 1 {
			t.Fatalf("%s eviction rows = %+v, want at most one", id, ev)
		}
	}
	for _, d := range a.deleteCalls() {
		if !slices.Contains(stopped, d) {
			t.Fatalf("DeleteVM for %s, which is not a stopped candidate", d)
		}
	}
}
