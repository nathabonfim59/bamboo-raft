package nodefake_test

import (
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestConformanceStrayJournal runs the suite on a node that holds the journal
// of an earlier test: a captured command printed "started\n" (8 bytes) and its
// sandbox was deleted, which keeps the journal, unacknowledged, for the next
// CollectOutput stream (as a failed KVM test left one before the conformance
// run). The suite's cases must count only their own commands.
func TestConformanceStrayJournal(t *testing.T) {
	fake := nodefake.New("fake-stray", t.TempDir())
	client := serveFake(t, fake)
	ctx := t.Context()
	stray := ids.Sandbox()
	if _, err := client.CreateVM(ctx, &nodev1.CreateVMRequest{SandboxId: stray}); err != nil {
		t.Fatal(err)
	}
	res, err := nodetest.Exec(ctx, client, &nodev1.ExecRequest{
		SandboxId: stray, Command: "echo started", CommandId: "stray-started",
		Capture: &nodev1.Capture{Enabled: true},
	})
	if err != nil || res.Stdout != "started\n" {
		t.Fatalf("the stray command: %v, %v", res, err)
	}
	if _, err := client.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: stray}); err != nil {
		t.Fatal(err)
	}
	r, err := client.ReadCommandOutput(ctx, &nodev1.ReadCommandOutputRequest{
		SandboxId: stray, CommandId: "stray-started", Stream: nodev1.OutputStream_OUTPUT_STREAM_STDOUT,
	})
	if err != nil || r.Size != 8 {
		t.Fatalf("the stray journal after DeleteVM: %v, %v; want its 8 bytes kept", r, err)
	}
	nodetest.Run(t, client, nodetest.FakeHooks(fake, nodetest.Options{Phase4: nodetest.Phase4{Output: true}}))
}
