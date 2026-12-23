package nodefake_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestFailKeepsDisk: a failed VM refuses StartVM until StopVM, and then boots
// with the files it had.
func TestFailKeepsDisk(t *testing.T) {
	root := t.TempDir()
	n := nodefake.New("node-a", root)
	const id = "bx_23456789"
	if n.Fail(id, "gone") {
		t.Fatal("Fail reported an unknown VM failed")
	}
	if _, err := n.CreateVM(t.Context(), &nodev1.CreateVMRequest{
		SandboxId: id, Resources: &nodev1.Resources{Vcpus: 1, MemoryMib: 512, DiskGib: 1},
	}); err != nil {
		t.Fatal(err)
	}
	note := filepath.Join(root, "vms", id, "home", "user", "note.txt")
	if err := os.WriteFile(note, []byte("kept"), 0o600); err != nil {
		t.Fatal(err)
	}
	if !n.Fail(id, "qemu exited") {
		t.Fatal("Fail refused a READY VM")
	}
	vm, err := n.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id})
	if err != nil || vm.GetState() != nodev1.VMState_VM_STATE_FAILED || vm.GetError() != "qemu exited" {
		t.Fatalf("VM = %v, %v; want FAILED with its error", vm, err)
	}
	if _, err := n.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: id}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("StartVM of a FAILED VM: %v, want FAILED_PRECONDITION", err)
	}
	if vm, err := n.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id}); err != nil || vm.GetState() != nodev1.VMState_VM_STATE_STOPPED {
		t.Fatalf("StopVM = %v, %v", vm, err)
	}
	if vm, err := n.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: id}); err != nil || vm.GetState() != nodev1.VMState_VM_STATE_READY {
		t.Fatalf("StartVM = %v, %v", vm, err)
	}
	if b, err := os.ReadFile(note); err != nil || string(b) != "kept" {
		t.Fatalf("note after the restart = %q, %v", b, err)
	}
}

// TestFailEndsCommands: a VM that died ends its captured commands LOST, with
// the output they had, also for a collector that reads at that moment, and
// takes the environment with it: it is still gone after StopVM and StartVM.
func TestFailEndsCommands(t *testing.T) {
	fake, c, id := phase4Fake(t, nil)
	if _, err := c.ApplyEnvironment(t.Context(), &nodev1.ApplyEnvironmentRequest{
		SandboxId: id, Revision: 3, Env: map[string]string{"A": "1"}, GitCredentials: true,
		Files: []*nodev1.SecretFile{{Path: "a.env", Contents: []byte("x")}},
	}); err != nil {
		t.Fatal(err)
	}
	capture := &nodev1.Capture{Enabled: true}
	execEnded := make(chan error, 1)
	go func() {
		_, err := nodetest.Exec(t.Context(), c, &nodev1.ExecRequest{SandboxId: id, Command: "echo up; sleep 300", CommandId: "exec", Capture: capture})
		execEnded <- err
	}()
	if _, err := c.StartProcess(t.Context(), &nodev1.StartProcessRequest{
		SandboxId: id, ProcessId: 1, Command: "echo up; sleep 300", CommandId: "process", Capture: capture,
	}); err != nil {
		t.Fatal(err)
	}
	collect, err := c.CollectOutput(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	commands := []string{"exec", "process"}
	for _, cmd := range commands {
		eventually(t, "the output of "+cmd, func() bool {
			r, err := readOutput(t, c, id, cmd, 0)
			return err == nil && string(r.Data) == "up\n"
		})
	}

	if !fake.Fail(id, "qemu exited") {
		t.Fatal("Fail refused a READY VM")
	}
	if env, _ := fake.Environment(id); env.Revision != 0 || len(env.Env) != 0 || len(env.Files) != 0 || env.GitCredentials {
		t.Errorf("the dead VM's environment: %+v", env)
	}
	select {
	case err := <-execEnded:
		if status.Code(err) != codes.Unavailable {
			t.Errorf("the Exec returned %v, want UNAVAILABLE", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the Exec goes on in a dead VM")
	}
	for _, cmd := range commands {
		if r, err := readOutput(t, c, id, cmd, 0); err != nil || string(r.Data) != "up\n" || !r.Done {
			t.Fatalf("%s in the journal: %v, %v; want its output and its end", cmd, r, err)
		}
	}
	// Both ends are recorded, so the stream brings them.
	got, ended := map[string]string{}, 0
	for ended < len(commands) {
		ev, err := collect.Recv()
		if err != nil {
			t.Fatal(err)
		}
		got[ev.CommandId] += string(ev.GetChunk().GetData())
		f := ev.GetFinished()
		if f == nil {
			continue
		}
		ended++
		if f.Status != nodev1.CommandStatus_COMMAND_STATUS_LOST || !f.Truncated || f.Exit != nil || got[ev.CommandId] != "up\n" {
			t.Errorf("collected %q of %s, then %v; want \"up\\n\", then LOST and truncated", got[ev.CommandId], ev.CommandId, f)
		}
	}

	if _, err := c.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id}); err != nil {
		t.Fatal(err)
	}
	vm, err := c.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: id})
	if err != nil || vm.State != nodev1.VMState_VM_STATE_READY || vm.EnvironmentRevision != 0 {
		t.Fatalf("StartVM = %v, %v; want READY with revision 0", vm, err)
	}
	if res, err := nodetest.Exec(t.Context(), c, &nodev1.ExecRequest{SandboxId: id, Command: `echo "${A-unset}"; cat a.env 2>/dev/null`}); err != nil || res.Stdout != "unset\n" {
		t.Errorf("after the start: %+v, %v; want no variable and no file", res, err)
	}
}
