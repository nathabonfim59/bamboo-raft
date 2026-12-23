package node

import (
	"context"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// guestAnyCIDListener matches the guest agent's vsock listener in the output
// of `ss -l --vsock -n`: the local address column is <cid>:<port>, and iproute2
// prints VMADDR_CID_ANY as "*" (or, numerically, 4294967295). A listener bound
// to the VM's own CID would show that CID instead.
var guestAnyCIDListener = regexp.MustCompile(`(?m)\s(\*|4294967295):10789\s`)

// vsockRow matches any socket row of `ss --vsock` (netid v_str or v_dgr); the
// agent's own listener is always one, so none means ss could not list vsock.
var vsockRow = regexp.MustCompile(`(?m)^v_`)

// TestKVMAgentAnyCID boots a real VM and checks that the guest agent's vsock
// listener is bound to VMADDR_CID_ANY, not to the VM's own CID, and that the
// agent answers (the Exec that runs ss is served by it).
//
// It needs BBRAFT_TEST_KVM=1 and BBRAFT_TEST_IMAGE_DIR=<dir> (an image built
// from images/ at version ubuntu-24.04-v4 or later, whose agent always listens
// on any CID) and skips otherwise.
func TestKVMAgentAnyCID(t *testing.T) {
	imageDir := requireKVM(t)
	m := newKVMManager(t, imageDir)
	id := ids.Sandbox()
	res := &nodev1.Resources{Vcpus: 1, MemoryMib: 1024, DiskGib: 12}
	if _, err := m.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: id, Resources: res}); err != nil {
		t.Fatalf("CreateVM: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if _, err := m.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
			t.Errorf("cleanup DeleteVM: %v", err)
		}
	})

	client := startNodeClient(t, &harness{mg: m})
	out, err := nodetest.Exec(t.Context(), client, &nodev1.ExecRequest{
		SandboxId: id,
		Command:   `ss -l --vsock -n`,
	})
	if err != nil {
		t.Fatalf("Exec ss: %v", err)
	}
	if out.Exit.GetExitCode() != 0 || out.Exit.ExitCode == nil {
		t.Fatalf("ss failed: %v, stderr %q", out.Exit, out.Stderr)
	}
	listing := strings.TrimSpace(out.Stdout)
	if !vsockRow.MatchString(out.Stdout) {
		t.Fatalf("no vsock sockets listed (vsock_diag missing?); ss printed:\n%s", listing)
	}
	if !guestAnyCIDListener.MatchString(out.Stdout) {
		t.Fatalf("listener on the VM's own CID (or none on port 10789), not on any CID:\n%s", listing)
	}
}
