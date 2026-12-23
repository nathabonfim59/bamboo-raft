package nodefake_test

import (
	"context"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestKillProcessEndsWithItsCaller: a kill whose caller gives up in the grace
// period answers at once and sends no SIGKILL, as the real guest agent does.
func TestKillProcessEndsWithItsCaller(t *testing.T) {
	fake := nodefake.New("fake-kill", t.TempDir())
	id := ids.Sandbox()
	if _, err := fake.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: id, Resources: &nodev1.Resources{Vcpus: 1, MemoryMib: 1024, DiskGib: 10}}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { // ends the process too
		if _, err := fake.DeleteVM(context.Background(), &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
			t.Error(err)
		}
	})
	p, err := fake.StartProcess(t.Context(), &nodev1.StartProcessRequest{SandboxId: id, ProcessId: 1,
		Command: "trap '' TERM; echo ready; while [ $SECONDS -lt 60 ]; do sleep 1; done"})
	if err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		o, err := fake.GetProcess(t.Context(), &nodev1.GetProcessRequest{SandboxId: id, ProcessId: 1})
		if err != nil {
			t.Fatal(err)
		}
		if string(o.Stdout) == "ready\n" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the process never ignored TERM")
		}
	}

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = fake.KillProcess(ctx, &nodev1.KillProcessRequest{SandboxId: id, ProcessId: 1, GraceSeconds: 20})
	if status.Code(err) != codes.DeadlineExceeded {
		t.Errorf("KillProcess = %v, want DeadlineExceeded", err)
	}
	if d := time.Since(start); d > 10*time.Second {
		t.Errorf("KillProcess answered after %v, long after its caller gave up", d)
	}
	if err := syscall.Kill(int(p.Pid), 0); err != nil {
		t.Errorf("the process is gone (%v); want it left alone once the caller gave up", err)
	}
}
