package nodefake_test

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestDisablePhase5 checks the fake as a node of the previous phase: no
// capability, UNIMPLEMENTED, and the new request fields ignored, as the
// contract says an old node behaves.
func TestDisablePhase5(t *testing.T) {
	fake := nodefake.New("fake-p5-off", t.TempDir())
	fake.DisablePhase5 = true
	c := serveFake(t, fake)
	ctx := t.Context()

	info, err := c.Info(ctx, &nodev1.InfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if info.MemorySnapshots || info.Assign || len(info.MemoryKeyPublic) > 0 || info.MemoryKeyId != "" {
		t.Errorf("Info reports Phase 5: %v", info)
	}

	pool, err := c.CreateVM(ctx, &nodev1.CreateVMRequest{SandboxId: ids.Sandbox(), Pool: true, Hostname: "ignored"})
	if err != nil {
		t.Fatalf("CreateVM with pool on an old node: %v", err)
	}
	if pool.Pool || pool.IngressHeld || pool.RestoredFrom != nodev1.RestoredFrom_RESTORED_FROM_UNSPECIFIED {
		t.Errorf("an old node's VM: pool %v, ingress held %v, restored from %s", pool.Pool, pool.IngressHeld, pool.RestoredFrom)
	}
	id := pool.SandboxId
	mk := &nodev1.MemoryKey{MemoryId: "m1", SealedKey: []byte{1}, KeyId: "k"}
	for name, call := range map[string]func() error{
		"SuspendVM": func() error {
			_, err := c.SuspendVM(ctx, &nodev1.SuspendVMRequest{SandboxId: id, Memory: mk})
			return err
		},
		"DropMemory": func() error { _, err := c.DropMemory(ctx, &nodev1.DropMemoryRequest{SandboxId: id}); return err },
		"AssignVM": func() error {
			_, err := c.AssignVM(ctx, &nodev1.AssignVMRequest{SandboxId: id, Hostname: "h"})
			return err
		},
	} {
		if got := status.Code(call()); got != codes.Unimplemented {
			t.Errorf("%s: %v, want UNIMPLEMENTED", name, got)
		}
	}

	if _, err := c.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: id}); err != nil {
		t.Fatal(err)
	}
	// Even a malformed memory is ignored: the field does not exist for it.
	vm, err := c.StartVM(ctx, &nodev1.StartVMRequest{SandboxId: id, Memory: &nodev1.MemoryKey{MemoryId: "a/b"}})
	if err != nil {
		t.Fatalf("StartVM with memory on an old node: %v", err)
	}
	if vm.State != nodev1.VMState_VM_STATE_READY || vm.MemoryRefused != "" || vm.RestoredFrom != nodev1.RestoredFrom_RESTORED_FROM_UNSPECIFIED {
		t.Errorf("StartVM on an old node: %s, refused %q, restored from %s", vm.State, vm.MemoryRefused, vm.RestoredFrom)
	}
}

// TestHostname: the fake records what AssignVM gave, for control-plane tests.
func TestHostname(t *testing.T) {
	fake := nodefake.New("fake-p5-host", t.TempDir())
	c := serveFake(t, fake)
	id := ids.Sandbox()
	if _, err := c.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: id, Pool: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.AssignVM(t.Context(), &nodev1.AssignVMRequest{SandboxId: id, Hostname: "box-1"}); err != nil {
		t.Fatal(err)
	}
	if got := fake.Hostname(id); got != "box-1" {
		t.Errorf("Hostname = %q, want box-1", got)
	}
}
