package lifecycle_test

// Fail-first for fenced-VM reconciliation: a ready sandbox whose VM its
// node's self-fence stopped must be running again after the next
// reconciliation round and its jobs. It uses only APIs that predate the
// unfence job (rsmEnv, nodefake.Fence, ReapOnce, ProcessNext), so it also
// runs against the earlier lifecycle, where the VM stays STOPPED. PostgreSQL
// plus nodefakes through nodelink and the gateway; it skips unless
// BBRAFT_TEST_DATABASE_URL is set (dbtest.Open).

import (
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestFencedReadySandboxIsRepaired fences node-a under a ready sandbox that
// did not move, runs one reaper round and every job it queued, and expects
// the VM READY again with fenced_at cleared and the sandbox still ready.
func TestFencedReadySandboxIsRepaired(t *testing.T) {
	r := newRsmEnv(t, "node-a")
	a := r.nodes["node-a"]
	sbx := r.bootWithNote(t, "node-a", "fenced, not moved")
	a.Fence()
	if vm, err := a.Node.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: sbx.ID}); err != nil ||
		vm.GetState() != nodev1.VMState_VM_STATE_STOPPED || vm.GetFencedAtUnixMs() == 0 {
		t.Fatalf("test premise: after the fence %v, %v", vm, err)
	}

	r.w.ReapOnce(t.Context())
	for range 10 {
		if !mustProcess(t, r.w) {
			break
		}
	}

	vm, err := a.Node.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: sbx.ID})
	if err != nil {
		t.Fatalf("GetVM: %v", err)
	}
	if vm.GetState() != nodev1.VMState_VM_STATE_READY || vm.GetFencedAtUnixMs() != 0 {
		t.Fatalf("fenced VM after reconciliation: %s fenced_at=%d, want READY and cleared",
			vm.GetState(), vm.GetFencedAtUnixMs())
	}
	if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateReady || derefString(got.NodeID) != "node-a" {
		t.Fatalf("sandbox: %s on %v, want ready on node-a", got.State, got.NodeID)
	}
}
