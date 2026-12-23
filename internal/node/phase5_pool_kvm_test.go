package node

// Warm-pool VMs and machine ids on real VMs (Phase 5, milestone 1).
//
//   - TestKVMPoolAssignLatency needs the tap network of network_kvm_test.go and
//     runs as root through sudo, like the TestKVMEnv tests:
//
//     sudo env BBRAFT_TEST_KVM_NET=1 BBRAFT_TEST_KVM=1 BBRAFT_TEST_REQUIRE_ALL=1 \
//     BBRAFT_TEST_IMAGE_DIR=<image collection> PATH="$PATH" \
//     node.test -test.run '^TestKVMPoolAssignLatency$' -test.v -test.count=1
//
//   - TestKVMForkMachineID needs BBRAFT_TEST_KVM=1 and BBRAFT_TEST_IMAGE_DIR
//     like the snapshot tests (qemu-img and debugfs on PATH; BBRAFT_TEST_S3_GARAGE=1
//     swaps the in-process memstore for a real Garage).
//
// Both skip without their variables. The guest image must have the SetHostname
// call of the guest agent (package A1).

import (
	"context"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// poolLatencyBudget is part A's share of "create from the pool under 1 s":
// AssignVM, ApplyEnvironment and a reachable SSH endpoint.
const poolLatencyBudget = 500 * time.Millisecond

// TestKVMPoolAssignLatency: a pool VM is created and READY; then AssignVM,
// ApplyEnvironment (revision 1, opens the ingress) and an SSH endpoint that
// answers with sshd's identification take less than 500 ms together. The
// three times are logged. The client's key is added before the clock starts
// (AddSSHKey works on a held VM; the server does it as part of the create
// before the hand-over). It needs KVM and the node's real network rules.
func TestKVMPoolAssignLatency(t *testing.T) {
	imageDir, imageID := envkRequire(t)
	n := envkNewNode(t, imageDir, imageID, "pl")
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()

	id := ids.Sandbox()
	n.tp.track(id)
	vm, err := n.client.CreateVM(ctx, &nodev1.CreateVMRequest{
		SandboxId: id, Pool: true, MachineId: "0123456789abcdef0123456789abcdef",
		Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 10},
	})
	if err != nil {
		t.Fatalf("CreateVM(pool): %v\n%s", err, n.tp.helperTail())
	}
	t.Cleanup(func() { n.deleteVM(t, id) })
	if vm.GetState() != nodev1.VMState_VM_STATE_READY || !vm.GetPool() || !vm.GetIngressHeld() {
		t.Fatalf("pool VM: state %s, pool %v, ingress_held %v; want READY, true, true", vm.GetState(), vm.GetPool(), vm.GetIngressHeld())
	}
	a := n.access(ctx, t, id)

	start := time.Now()
	if _, err := n.client.AssignVM(ctx, &nodev1.AssignVMRequest{SandboxId: id, Hostname: "pool-latency"}); err != nil {
		t.Fatalf("AssignVM: %v", err)
	}
	assigned := time.Since(start)
	if _, err := n.client.ApplyEnvironment(ctx, &nodev1.ApplyEnvironmentRequest{
		SandboxId: id, Revision: 1, OpenIngress: true, Env: map[string]string{"POOL_LATENCY": "1"},
	}); err != nil {
		t.Fatalf("ApplyEnvironment: %v", err)
	}
	applied := time.Since(start)
	var lastErr error
	for {
		if lastErr = n.dialSSH(ctx, t, a.ssh); lastErr == nil {
			break
		}
		if time.Since(start) > 10*time.Second {
			t.Fatalf("the SSH endpoint never answered: %v", lastErr)
		}
		time.Sleep(10 * time.Millisecond)
	}
	reachable := time.Since(start)
	t.Logf("pool assignment: AssignVM %v, + ApplyEnvironment %v, + SSH reachable %v (budget %v)",
		assigned.Round(time.Millisecond), applied.Round(time.Millisecond), reachable.Round(time.Millisecond), poolLatencyBudget)
	if reachable > poolLatencyBudget {
		t.Errorf("AssignVM to SSH reachable took %v, budget %v", reachable, poolLatencyBudget)
	}
	if out := envkExec(t, n.client, id, "hostname", nil).Stdout; strings.TrimSpace(out) != "pool-latency" {
		t.Errorf("hostname in the guest = %q, want pool-latency", out)
	}
}

// forkRestore creates a VM from a manifest on node n, eagerly, with machine id
// mid, and deletes it when the test ends.
func (n *crossNode) forkRestore(t *testing.T, manifestKey, mid string) string {
	t.Helper()
	id := ids.Sandbox()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	if _, err := n.m.CreateVM(ctx, &nodev1.CreateVMRequest{
		SandboxId: id, FromManifest: manifestKey, Eager: true, MachineId: mid,
		Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 10},
	}); err != nil {
		t.Fatalf("node %s: CreateVM from %s: %v", n.name, manifestKey, err)
	}
	t.Cleanup(func() {
		dctx, dcancel := context.WithTimeout(context.Background(), time.Minute)
		defer dcancel()
		if _, err := n.m.DeleteVM(dctx, &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
			t.Errorf("node %s: DeleteVM %s: %v", n.name, id, err)
		}
	})
	return id
}

// machineID is /etc/machine-id as the guest reads it.
func (n *crossNode) machineID(t *testing.T, id string) string {
	t.Helper()
	return strings.TrimSpace(n.exec(t, id, "cat /etc/machine-id"))
}

// TestKVMForkMachineID: a VM created with machine id X shows X in
// /etc/machine-id, also after StopVM and StartVM; a fork of its snapshot made
// with id Y shows Y while the source keeps X; and the snapshot restored on a
// second node (its own data dir, a new process) with id X shows X.
func TestKVMForkMachineID(t *testing.T) {
	const x, y = "0123456789abcdef0123456789abcdef", "fedcba9876543210fedcba9876543210"
	imageDir := requireKVM(t)
	store := crossNodeStore(t)
	a := newCrossNode(t, imageDir, "a", 10000, store)
	b := newCrossNode(t, imageDir, "b", 20000, store)

	id := ids.Sandbox()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	if _, err := a.m.CreateVM(ctx, &nodev1.CreateVMRequest{
		SandboxId: id, MachineId: x,
		Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 10},
	}); err != nil {
		t.Fatalf("CreateVM: %v", err)
	}
	t.Cleanup(func() {
		dctx, dcancel := context.WithTimeout(context.Background(), time.Minute)
		defer dcancel()
		if _, err := a.m.DeleteVM(dctx, &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
			t.Errorf("DeleteVM %s: %v", id, err)
		}
	})
	if got := a.machineID(t, id); got != x {
		t.Fatalf("/etc/machine-id = %q, want %q", got, x)
	}

	// Stop and start: the id is the same (StartVM carries none).
	if _, err := a.m.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 30}); err != nil {
		t.Fatalf("StopVM: %v", err)
	}
	if _, err := a.m.StartVM(ctx, &nodev1.StartVMRequest{SandboxId: id}); err != nil {
		t.Fatalf("StartVM: %v", err)
	}
	if got := a.machineID(t, id); got != x {
		t.Errorf("/etc/machine-id after stop and start = %q, want %q", got, x)
	}

	g := a.snapshot(t, id, uuid.NewV7().String(), 0, nil)

	// A fork on the same node with a new id.
	fork := a.forkRestore(t, g.GetManifestKey(), y)
	if got := a.machineID(t, fork); got != y {
		t.Errorf("fork: /etc/machine-id = %q, want %q", got, y)
	}
	if got := a.machineID(t, id); got != x {
		t.Errorf("source after the fork: /etc/machine-id = %q, want %q", got, x)
	}

	// The same snapshot on a node with a fresh data dir, with the source's id.
	again := b.forkRestore(t, g.GetManifestKey(), x)
	if got := b.machineID(t, again); got != x {
		t.Errorf("re-created on node b: /etc/machine-id = %q, want %q", got, x)
	}
}
