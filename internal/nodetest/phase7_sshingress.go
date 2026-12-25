package nodetest

// Phase 7: SetSSHIngress, the SSH ingress closed and opened on request.
//
// With Options.DialSSH every check also tries an SSH connection from outside
// the node: refused while the ingress is closed or held, admitted otherwise.
// A session open across the close, which must end, needs a real sshd and is
// the node's own test (internal/node, TestKVMSSHIngress).

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// testSSHIngressOld checks a node without InfoResponse.ssh_ingress: the call
// is UNIMPLEMENTED.
func (s *suite) testSSHIngressOld(t *testing.T) {
	_, err := s.c.SetSSHIngress(s.ctx(t), &nodev1.SetSSHIngressRequest{SandboxId: ids.Sandbox()})
	if status.Code(err) != codes.Unimplemented {
		t.Errorf("SetSSHIngress on a node without ssh_ingress: %v, want UNIMPLEMENTED", err)
	}
}

func (s *suite) testSSHIngress(t *testing.T, info *nodev1.InfoResponse) {
	ctx := s.groupCtx(t)
	id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	set := func(when string, open bool) *nodev1.VM {
		t.Helper()
		vm, err := s.c.SetSSHIngress(ctx, &nodev1.SetSSHIngressRequest{SandboxId: id, Open: open})
		if err != nil {
			t.Fatalf("%s: SetSSHIngress(open %t): %v", when, open, err)
		}
		if vm.SandboxId != id || vm.SshIngressClosed == open {
			t.Fatalf("%s: SetSSHIngress(open %t) returned %s, closed %t", when, open, vm.SandboxId, vm.SshIngressClosed)
		}
		return vm
	}
	check := func(when string, closed bool) {
		t.Helper()
		vm := s.vm(t, id)
		if vm.SshIngressClosed != closed {
			t.Errorf("%s: ssh_ingress_closed %t, want %t", when, vm.SshIngressClosed, closed)
		}
		if s.opts.DialSSH == nil || vm.State != nodev1.VMState_VM_STATE_READY {
			return
		}
		// Again each time: a start may move the endpoint.
		access, err := s.c.AddSSHKey(ctx, &nodev1.AddSSHKeyRequest{SandboxId: id, PublicKey: TestPublicKey(t, "ingress")})
		if err != nil {
			t.Fatalf("%s: AddSSHKey: %v", when, err)
		}
		admitted := !closed && !vm.IngressHeld
		if err := s.opts.DialSSH(ctx, t, access); (err == nil) != admitted {
			t.Errorf("%s: SSH connection: %v; want admitted %t", when, err, admitted)
		}
	}

	check("after CreateVM", false)
	set("close", false)
	check("after the close", true)
	set("close again", false)
	check("after a second close", true)
	set("open", true)
	check("after the open", false)
	set("open again", true)
	check("after a second open", false)

	set("close before a restart", false)
	if s.opts.RestartNode != nil {
		if err := s.opts.RestartNode(ctx, t, s.c); err != nil {
			t.Fatalf("RestartNode: %v", err)
		}
		check("after a node restart", true)
	}
	if s.opts.Phase1.Stop {
		if vm := s.stop(t, id); !vm.SshIngressClosed {
			t.Error("StopVM opened the ingress")
		}
		if vm := set("close a stopped VM", false); vm.State != nodev1.VMState_VM_STATE_STOPPED {
			t.Errorf("SetSSHIngress of a stopped VM returned %s", vm.State)
		}
		hold := info.Environment
		if _, err := s.c.StartVM(ctx, &nodev1.StartVMRequest{SandboxId: id, HoldIngress: hold}); err != nil {
			t.Fatalf("StartVM: %v", err)
		}
		check("after StartVM", true)
		if hold {
			s.apply(t, &nodev1.ApplyEnvironmentRequest{SandboxId: id, OpenIngress: true})
			if vm := s.vm(t, id); vm.IngressHeld {
				t.Error("open_ingress left the hold")
			}
			check("after open_ingress", true)
		}
		set("open after the start", true)
		check("after the open of a started VM", false)
		set("close before a stop and a start", false)
		s.stop(t, id)
		set("open a stopped VM", true)
		if _, err := s.c.StartVM(ctx, &nodev1.StartVMRequest{SandboxId: id}); err != nil {
			t.Fatalf("StartVM: %v", err)
		}
		check("after a start of a VM opened while stopped", false)
	}

	for _, open := range []bool{false, true} {
		_, err := s.c.SetSSHIngress(ctx, &nodev1.SetSSHIngressRequest{SandboxId: ids.Sandbox(), Open: open})
		if status.Code(err) != codes.NotFound {
			t.Errorf("SetSSHIngress(unknown, open %t): %v, want NOT_FOUND", open, err)
		}
	}
	// DeleteVM ends the setting: the same id created again starts open.
	other := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	if _, err := s.c.SetSSHIngress(ctx, &nodev1.SetSSHIngressRequest{SandboxId: other}); err != nil {
		t.Fatalf("SetSSHIngress: %v", err)
	}
	if _, err := s.c.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: other}); err != nil {
		t.Fatalf("DeleteVM: %v", err)
	}
	if _, err := s.c.SetSSHIngress(ctx, &nodev1.SetSSHIngressRequest{SandboxId: other}); status.Code(err) != codes.NotFound {
		t.Errorf("SetSSHIngress of a deleted VM: %v, want NOT_FOUND", err)
	}
	if vm := s.create(t, &nodev1.CreateVMRequest{SandboxId: other}); vm.SshIngressClosed {
		t.Error("a VM created again after DeleteVM starts closed")
	}
}
