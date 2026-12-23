package lifecycle_test

// A same-node resume tells a VM that failed before it from one its own boot
// left FAILED. PostgreSQL plus nodefakes through the gateway; they skip unless
// BBRAFT_TEST_DATABASE_URL is set (dbtest.Open).

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// startedSetup makes one ready sandbox on node-a.
func startedSetup(t *testing.T) (*lifecycleEnv, *lifecycleNode, *lifecycle.Worker, uuid.UUID, string) {
	t.Helper()
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	n := e.startNode(t, "node-a")
	own := e.owner(t)
	res := e.createSandbox(t, own, "node-a", 2)
	return e, n, provisionReady(t, e, own, res), own, res.Sandbox.ID
}

// startedTakeOver fails the VM and accepts a resume that takes over the
// internal stop before StopVM ran.
func startedTakeOver(t *testing.T, e *lifecycleEnv, n *lifecycleNode, w *lifecycle.Worker, own uuid.UUID, id string) {
	t.Helper()
	keptFail(t, n.Node, id, "qemu exited")
	w.ReapOnce(t.Context())
	stop := e.sandbox(t, own, id).StopOperationID
	if stop == nil {
		t.Fatal("no internal stop to take over")
	}
	if _, err := e.store.AcceptSandboxResume(t.Context(), db.ResumeParams{
		Owner: own, SandboxID: id, SupersedeStopID: *stop, MaxAttempts: 5,
	}); err != nil {
		t.Fatal(err)
	}
}

// TestResumeOfFailedVMNeverBooted: nothing booted the disk yet, so a FAILED VM
// is stopped and started even after the first attempt.
func TestResumeOfFailedVMNeverBooted(t *testing.T) {
	t.Run("StopVM fails once", func(t *testing.T) {
		e, n, w, own, id := startedSetup(t)
		startedTakeOver(t, e, n, w, own, id)
		var stops atomic.Int32
		n.setStopHook(func(ctx context.Context, req *nodev1.StopVMRequest) (*nodev1.VM, error) {
			if stops.Add(1) == 1 {
				return nil, status.Error(codes.Unavailable, "node busy")
			}
			return n.Node.StopVM(ctx, req)
		})
		waitFor(t, "the resume to end", func() bool {
			mustProcess(t, w)
			return e.sandbox(t, own, id).State != db.StateProvisioning
		})
		if got := e.sandbox(t, own, id); got.State != db.StateReady {
			t.Fatalf("sandbox = %s %q, want ready", got.State, got.ErrorReason)
		}
		if got := stops.Load(); got != 2 {
			t.Fatalf("StopVM calls = %d, want 2", got)
		}
	})
	// The job of a server that did not write Started. With attempts the first
	// one died with its server before StopVM.
	for _, attempts := range []int{0, 1} {
		t.Run(fmt.Sprintf("job of an older server after %d attempts", attempts), func(t *testing.T) {
			e, n, w, own, id := startedSetup(t)
			startedTakeOver(t, e, n, w, own, id)
			if _, err := e.store.Pool().Exec(t.Context(), `
				UPDATE jobs SET attempts = $2, payload = payload - 'Started'
				WHERE sandbox_id = $1 AND kind = 'sandbox.resume'`, id, attempts); err != nil {
				t.Fatal(err)
			}
			var stops, boots atomic.Int32
			n.setStopHook(func(ctx context.Context, req *nodev1.StopVMRequest) (*nodev1.VM, error) {
				stops.Add(1)
				return n.Node.StopVM(ctx, req)
			})
			n.setStartHook(func(ctx context.Context, req *nodev1.StartVMRequest) (*nodev1.VM, error) {
				boots.Add(1)
				return n.Node.StartVM(ctx, req)
			})
			mustProcess(t, w)
			if got := e.sandbox(t, own, id); got.State != db.StateReady {
				t.Fatalf("sandbox = %s %q, want ready", got.State, got.ErrorReason)
			}
			if stops.Load() != 1 || boots.Load() != 1 {
				t.Fatalf("StopVM calls = %d, StartVM calls = %d; want one of each", stops.Load(), boots.Load())
			}
		})
	}
}

// TestResumeThatDoesNotBootEnds: the boot this resume began leaves the VM
// FAILED and its answer is lost. The next attempt ends the resume as
// boot_failed without another boot, also when the reaper queued it as a new
// job, and whether or not the VM had failed before the resume.
func TestResumeThatDoesNotBootEnds(t *testing.T) {
	for _, tc := range []struct {
		name               string
		takeOver, requeued bool
	}{
		{name: "stopped before"},
		{name: "failed before", takeOver: true},
		{name: "queued again by the reaper", requeued: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, n, w, own, id := startedSetup(t)
			if tc.takeOver {
				startedTakeOver(t, e, n, w, own, id)
			} else {
				e.acceptStop(t, own, id, false)
				mustProcess(t, w)
				if _, err := e.store.AcceptSandboxResume(t.Context(), db.ResumeParams{
					Owner: own, SandboxID: id, MaxAttempts: 5,
				}); err != nil {
					t.Fatal(err)
				}
			}
			var boots atomic.Int32
			n.setStartHook(func(ctx context.Context, req *nodev1.StartVMRequest) (*nodev1.VM, error) {
				if _, err := n.Node.StartVM(ctx, req); err != nil {
					return nil, err
				}
				boots.Add(1)
				if !n.Node.Fail(id, "guest never answered") {
					t.Error("no READY VM to fail")
				}
				return nil, status.Error(codes.Unavailable, "link lost")
			})
			mustProcess(t, w)
			if got := e.sandbox(t, own, id); got.State != db.StateProvisioning {
				t.Fatalf("after the first attempt: %s %q, want provisioning", got.State, got.ErrorReason)
			}
			if tc.requeued {
				if _, err := e.store.Pool().Exec(t.Context(), `
					UPDATE jobs SET state = 'failed', attempts = max_attempts
					WHERE sandbox_id = $1 AND kind = 'sandbox.resume'`, id); err != nil {
					t.Fatal(err)
				}
				w.ReapOnce(t.Context())
			}
			waitFor(t, "the resume to end", func() bool {
				mustProcess(t, w)
				return e.sandbox(t, own, id).State != db.StateProvisioning
			})
			if got := e.sandbox(t, own, id); got.State != db.StateArchived || got.ErrorReason != "boot_failed" {
				t.Fatalf("sandbox = %s %q, want archived boot_failed", got.State, got.ErrorReason)
			}
			if got := boots.Load(); got != 1 {
				t.Fatalf("boots of the disk = %d, want 1", got)
			}
			if d := n.deleteCalls(); len(d) != 0 {
				t.Fatalf("DeleteVM calls: %v", d)
			}
		})
	}
}
