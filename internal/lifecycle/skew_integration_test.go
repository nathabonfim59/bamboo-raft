package lifecycle_test

// A node that cannot resolve a VM's QEMU after a restart (an older node build
// that cannot adopt a VM of a versioned machine, or one whose recovery could
// not prove the process owned or gone). They need BBRAFT_TEST_DATABASE_URL.

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// The answers of a node, of this build and of the older ones alike, for a VM
// whose ownership its restart left unresolved.
func skewUnresolvedStop(id string) error {
	return status.Errorf(codes.Unavailable,
		"sandbox %s: the VM's QEMU could not be resolved after a restart: cannot prove the jailed VM process dead or owned; its reservation is retained", id)
}

func skewUnresolvedDelete(id string) error {
	return status.Errorf(codes.Internal,
		"delete %s: ownership unresolved: cannot prove the jailed VM process dead or owned", id)
}

// skewJobRunAfter is when the latest job of kind for the sandbox runs next.
func skewJobRunAfter(t *testing.T, e *lifecycleEnv, kind db.JobKind, sandboxID string) time.Time {
	t.Helper()
	var at time.Time
	if err := e.store.Pool().QueryRow(t.Context(), `
		SELECT run_after FROM jobs WHERE kind = $1 AND sandbox_id = $2
		ORDER BY created_at DESC, id DESC LIMIT 1`, string(kind), sandboxID).Scan(&at); err != nil {
		t.Fatal(err)
	}
	return at
}

// TestStopNodeUnresolved: a stop whose StopVM the node answers "could not be
// resolved after a restart" records that reason on the operation, keeps the
// reservation, and asks the node again only after unresolvedRetry, not in the
// seconds of a node that is away. Once the node resolved the VM the stop
// archives the sandbox.
func TestStopNodeUnresolved(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	n := e.startNode(t, "node-a")
	own := e.owner(t)
	res := e.createSandbox(t, own, "node-a", 3)
	w := provisionReady(t, e, own, res)

	var unresolved atomic.Bool
	unresolved.Store(true)
	n.setStopHook(func(ctx context.Context, req *nodev1.StopVMRequest) (*nodev1.VM, error) {
		if unresolved.Load() {
			return nil, skewUnresolvedStop(req.GetSandboxId())
		}
		return n.Node.StopVM(ctx, req)
	})
	e.acceptStop(t, own, res.Sandbox.ID, false)

	deadline := time.Now().Add(10 * time.Second)
	var op db.StopOperation
	for {
		var err error
		op, err = e.store.LatestSandboxStop(t.Context(), own, res.Sandbox.ID)
		if err != nil {
			t.Fatal(err)
		}
		if op.Status == db.StopFailing && op.LastAttemptAt != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the stop did not record its failure; op=%+v", op)
		}
		_, _ = w.ProcessNext(t.Context())
		time.Sleep(5 * time.Millisecond)
	}
	if op.Error != "node cannot resolve the VM" {
		t.Fatalf("stop operation error %q, want the node's unresolved VM named", op.Error)
	}
	if next := time.Until(skewJobRunAfter(t, e, db.JobStop, res.Sandbox.ID)); next < 9*time.Minute {
		t.Fatalf("the stop asks the node again in %v, want at least 9 min", next)
	}
	if r := e.nodeReserved(t, "node-a"); r != e.sandbox(t, own, res.Sandbox.ID).Reserved {
		t.Fatalf("the reservation changed without the node's proof: %+v", r)
	}

	// The node resolved it (this build adopted the VM after its restart).
	unresolved.Store(false)
	if _, err := e.store.Pool().Exec(t.Context(), `
		UPDATE jobs SET run_after = now() WHERE kind = $1 AND sandbox_id = $2 AND state = 'queued'`,
		string(db.JobStop), res.Sandbox.ID); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(10 * time.Second)
	for e.sandbox(t, own, res.Sandbox.ID).State != db.StateArchived {
		if time.Now().After(deadline) {
			t.Fatal("the stop did not archive once the node resolved the VM")
		}
		_, _ = w.ProcessNext(t.Context())
		time.Sleep(5 * time.Millisecond)
	}
}

// TestDeleteNodeUnresolved: an older node (no erase) whose DeleteVM answers
// "ownership unresolved" leaves the node step waiting with the reservation
// kept, asked again only after unresolvedRetry. Once the node resolved the VM
// the deletion ends normally and the reservation is back.
func TestDeleteNodeUnresolved(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	n := e.startNode(t, "node-a")
	if _, err := e.store.Pool().Exec(t.Context(), `UPDATE nodes SET features = '{environment}' WHERE id = 'node-a'`); err != nil {
		t.Fatal(err)
	}
	var unresolved atomic.Bool
	unresolved.Store(true)
	n.setDeleteHook(func(ctx context.Context, req *nodev1.DeleteVMRequest) (*nodev1.DeleteVMResponse, error) {
		if unresolved.Load() {
			return nil, skewUnresolvedDelete(req.GetSandboxId())
		}
		return n.Node.DeleteVM(ctx, req)
	})
	own, _, op := delrunAccept(t, e)
	w := e.worker(t, lifecycle.Options{})
	if !mustProcess(t, w) {
		t.Fatal("delete job not claimed")
	}
	st := delrunStep(t, e, own, op.ID, db.StepNode)
	if st.Done || st.Wait != db.WaitFailed {
		t.Fatalf("node step on a node with an unresolved VM: %+v", st)
	}
	if next := time.Until(st.NextAttemptAt); next < 9*time.Minute {
		t.Fatalf("the node is asked again in %v, want at least 9 min", next)
	}
	if r := e.nodeReserved(t, "node-a"); r == (db.Resources{}) {
		t.Fatal("the reservation went without the node's proof")
	}

	// The node resolved it, and has the erase feature (this build is back).
	unresolved.Store(false)
	if _, err := e.store.Pool().Exec(t.Context(), `UPDATE nodes SET features = '{environment,erase}' WHERE id = 'node-a'`); err != nil {
		t.Fatal(err)
	}
	delrunDue(t, e, op.ID)
	lifeRunDeletion(t, e, w, own, op.ID)
	if r := e.nodeReserved(t, "node-a"); r != (db.Resources{}) {
		t.Fatalf("reservation after the deletion: %+v", r)
	}
}
