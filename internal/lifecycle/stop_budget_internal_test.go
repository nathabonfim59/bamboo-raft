package lifecycle

import (
	"context"
	"io"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// stopBudgetNode is a node whose StopVM records the deadline it was given and
// then returns the stopped VM.
type stopBudgetNode struct {
	nodev1.NodeClient // every other call would panic: the test makes none
	remaining         time.Duration
	deadlineSet       bool
}

func (n *stopBudgetNode) StopVM(ctx context.Context, req *nodev1.StopVMRequest, _ ...grpc.CallOption) (*nodev1.VM, error) {
	var d time.Time
	d, n.deadlineSet = ctx.Deadline()
	n.remaining = time.Until(d)
	return &nodev1.VM{SandboxId: req.GetSandboxId(), State: nodev1.VMState_VM_STATE_STOPPED}, nil
}

// TestStopVMBudgetCoversGraceAndDrain proves, without waiting, that a StopVM
// that takes the node's default grace (30 s) plus the 10 s drain of captured
// output (node.proto, StopVM) still has time left under the deadline the
// worker gives it. The test only reads the deadline; it never sleeps.
func TestStopVMBudgetCoversGraceAndDrain(t *testing.T) {
	const (
		nodeDefaultGrace = 30 * time.Second
		drain            = 10 * time.Second
	)
	node := &stopBudgetNode{}
	w := &Worker{dial: func(string) (NodeClient, io.Closer, error) { return node, io.NopCloser(nil), nil }}

	if _, err := w.stopVMConfirmed(t.Context(), "node-a", "bx_test", 0); err != nil {
		t.Fatalf("stopVMConfirmed: %v", err)
	}
	if !node.deadlineSet {
		t.Fatal("StopVM ran without a deadline")
	}
	if need := nodeDefaultGrace + drain; node.remaining <= need {
		t.Fatalf("StopVM had %s left, want more than the grace and the drain, %s", node.remaining, need)
	}
	if stopVMBudget != 100*time.Second {
		t.Fatalf("stopVMBudget = %s, want 100s: change the docs (server.md) with it", stopVMBudget)
	}
}
