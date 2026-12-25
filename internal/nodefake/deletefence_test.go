package nodefake

import (
	"context"
	"os/exec"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestDeleteFenceAnswersAborted: a call waiting for a boot that DeleteVM
// cancels answers ABORTED (node.proto, DeleteVM), also while DeleteVM still
// works. A detached process that DeleteVM waits for holds it there, after the
// boot ended and before the VM is removed.
func TestDeleteFenceAnswersAborted(t *testing.T) {
	const id = "bx_22222222"
	resources := &nodev1.Resources{Vcpus: 1, MemoryMib: 512, DiskGib: 5}
	create := func(ctx context.Context, n *Node) error {
		_, err := n.CreateVM(ctx, &nodev1.CreateVMRequest{SandboxId: id, Resources: resources})
		return err
	}
	for _, tc := range []struct {
		name          string
		before, start func(ctx context.Context, n *Node) error // before may be nil
	}{
		{"CreateVM", nil, create},
		{"StartVM", func(ctx context.Context, n *Node) error {
			if err := create(ctx, n); err != nil {
				return err
			}
			_, err := n.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: id})
			return err
		}, func(ctx context.Context, n *Node) error {
			_, err := n.StartVM(ctx, &nodev1.StartVMRequest{SandboxId: id})
			return err
		}},
		{"ResetVM", create, func(ctx context.Context, n *Node) error {
			_, err := n.ResetVM(ctx, &nodev1.ResetVMRequest{SandboxId: id})
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			n := New("node", t.TempDir())
			if tc.before != nil {
				if err := tc.before(ctx, n); err != nil {
					t.Fatal(err)
				}
			}
			n.BootDelay = time.Hour
			started := make(chan error, 1)
			go func() { started <- tc.start(ctx, n) }()
			deadline := time.Now().Add(10 * time.Second)
			for {
				vm, err := n.GetVM(ctx, &nodev1.GetVMRequest{SandboxId: id})
				if err == nil && vm.GetState() == nodev1.VMState_VM_STATE_BOOTING {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("never booting: %v, %v", vm, err)
				}
				time.Sleep(time.Millisecond)
			}
			// The boots of StartVM and ResetVM first end the VM's processes: let
			// them, before there is one. Too short a wait only hides the fault.
			time.Sleep(200 * time.Millisecond)

			cmd := exec.Command("sleep", "60")
			cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = cmd.Process.Kill() })
			held := &proc{
				rec:  &nodev1.Process{State: nodev1.ProcessState_PROCESS_STATE_RUNNING},
				cmd:  cmd,
				done: make(chan struct{}),
			}
			release := sync.OnceFunc(func() { close(held.done) })
			t.Cleanup(release)
			n.mu.Lock()
			n.procs[id] = map[uint32]*proc{uint32(cmd.Process.Pid): held}
			n.mu.Unlock()

			deleted := make(chan error, 1)
			go func() {
				_, err := n.DeleteVM(context.WithoutCancel(ctx), &nodev1.DeleteVMRequest{SandboxId: id})
				deleted <- err
			}()
			_ = cmd.Wait() // DeleteVM killed it: the boot has ended, DeleteVM waits
			var err error
			select {
			case err = <-started:
				release()
			case <-time.After(time.Second):
				release()
				err = <-started
			}
			if status.Code(err) != codes.Aborted {
				t.Errorf("%s of a VM being deleted = %v, want ABORTED", tc.name, err)
			}
			if err := <-deleted; err != nil {
				t.Errorf("DeleteVM: %v", err)
			}
		})
	}
}
