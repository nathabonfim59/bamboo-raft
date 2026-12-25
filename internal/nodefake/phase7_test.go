package nodefake_test

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestDisablePhase7 checks the fake as a node of the previous phase: no
// capability, UNIMPLEMENTED, and wipe_creator_logins ignored, as the
// contract says an old node behaves.
func TestDisablePhase7(t *testing.T) {
	fake := nodefake.New("fake-p7-off", t.TempDir())
	fake.DisablePhase7 = true
	c := serveFake(t, fake)
	ctx := t.Context()

	info, err := c.Info(ctx, &nodev1.InfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if info.Inspector || info.FileSearch || info.Logins || info.InspectorsMax != 0 || info.SshIngress {
		t.Errorf("Info reports Phase 7: %v", info)
	}
	id := ids.Sandbox()
	if _, err := c.CreateVM(ctx, &nodev1.CreateVMRequest{SandboxId: id}); err != nil {
		t.Fatal(err)
	}
	drain := func(recv func() error) error {
		for {
			if err := recv(); err != nil {
				return err
			}
		}
	}
	for name, call := range map[string]func() error{
		"OpenInspector": func() error {
			_, err := c.OpenInspector(ctx, &nodev1.OpenInspectorRequest{InspectorId: "ix_a", ManifestKey: "x"})
			return err
		},
		"CloseInspector": func() error {
			_, err := c.CloseInspector(ctx, &nodev1.CloseInspectorRequest{InspectorId: "ix_a"})
			return err
		},
		"InspectTree": func() error {
			st, err := c.InspectTree(ctx, &nodev1.InspectTreeRequest{InspectorId: "ix_a"})
			if err != nil {
				return err
			}
			return drain(func() error { _, err := st.Recv(); return err })
		},
		"InspectRead": func() error {
			st, err := c.InspectRead(ctx, &nodev1.InspectReadRequest{InspectorId: "ix_a", Path: "/"})
			if err != nil {
				return err
			}
			return drain(func() error { _, err := st.Recv(); return err })
		},
		"SearchFiles": func() error {
			_, err := c.SearchFiles(ctx, &nodev1.SearchFilesRequest{SandboxId: id, Pattern: "*"})
			return err
		},
		"FindInFiles": func() error {
			_, err := c.FindInFiles(ctx, &nodev1.FindInFilesRequest{SandboxId: id, Pattern: "x"})
			return err
		},
		"ReplaceInFiles": func() error {
			_, err := c.ReplaceInFiles(ctx, &nodev1.ReplaceInFilesRequest{SandboxId: id, Pattern: "x", Paths: []string{"a"}})
			return err
		},
		"RemoveSSHKeys": func() error {
			_, err := c.RemoveSSHKeys(ctx, &nodev1.RemoveSSHKeysRequest{SandboxId: id})
			return err
		},
		"SetSSHIngress": func() error {
			_, err := c.SetSSHIngress(ctx, &nodev1.SetSSHIngressRequest{SandboxId: id})
			return err
		},
	} {
		if got := status.Code(call()); got != codes.Unimplemented {
			t.Errorf("%s: %v, want UNIMPLEMENTED", name, got)
		}
	}

	// The wipe is ignored: the field does not exist for an old node.
	if _, err := nodetest.PutFile(ctx, c, id, ".netrc", 0o600, []byte("machine x"), 0); err != nil {
		t.Fatal(err)
	}
	res, err := c.ApplyEnvironment(ctx, &nodev1.ApplyEnvironmentRequest{SandboxId: id, Revision: 1, WipeCreatorLogins: true})
	if err != nil {
		t.Fatalf("ApplyEnvironment with the wipe on an old node: %v", err)
	}
	if res.Wiped {
		t.Error("an old node reports wiped")
	}
	if _, err := c.StatFile(ctx, &nodev1.StatFileRequest{SandboxId: id, Path: ".netrc"}); err != nil {
		t.Errorf("an old node wiped .netrc: %v", err)
	}
}

// TestDisableSSHIngress checks the fake as a Phase 7 node from before
// SetSSHIngress: the rest of Phase 7 is there, ssh_ingress is not, the RPC is
// UNIMPLEMENTED and VMs report open.
func TestDisableSSHIngress(t *testing.T) {
	fake := nodefake.New("fake-p7-ingress-off", t.TempDir())
	fake.DisableSSHIngress = true
	c := serveFake(t, fake)
	ctx := t.Context()
	info, err := c.Info(ctx, &nodev1.InfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if info.SshIngress || !info.Logins {
		t.Errorf("Info: ssh_ingress %t, logins %t; want only the logins", info.SshIngress, info.Logins)
	}
	id := ids.Sandbox()
	if _, err := c.CreateVM(ctx, &nodev1.CreateVMRequest{SandboxId: id}); err != nil {
		t.Fatal(err)
	}
	for _, open := range []bool{false, true} {
		if _, err := c.SetSSHIngress(ctx, &nodev1.SetSSHIngressRequest{SandboxId: id, Open: open}); status.Code(err) != codes.Unimplemented {
			t.Errorf("SetSSHIngress(open %t): %v, want UNIMPLEMENTED", open, err)
		}
	}
	vm, err := c.GetVM(ctx, &nodev1.GetVMRequest{SandboxId: id})
	if err != nil {
		t.Fatal(err)
	}
	if vm.SshIngressClosed {
		t.Error("a VM of an old node reports a closed ingress")
	}
}

// TestSSHIngressKeptAndEnded: the fake keeps a closed ingress across
// RestartNode and CrashNode, and DeleteVM ends it: the same sandbox_id
// created again starts open.
func TestSSHIngressKeptAndEnded(t *testing.T) {
	fake := nodefake.New("fake-p7-ingress", t.TempDir())
	c := serveFake(t, fake)
	ctx := t.Context()
	id := ids.Sandbox()
	if _, err := c.CreateVM(ctx, &nodev1.CreateVMRequest{SandboxId: id}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.SetSSHIngress(ctx, &nodev1.SetSSHIngressRequest{SandboxId: id}); err != nil {
		t.Fatal(err)
	}
	closed := func(when string, want bool) {
		t.Helper()
		vm, err := c.GetVM(ctx, &nodev1.GetVMRequest{SandboxId: id})
		if err != nil {
			t.Fatalf("%s: %v", when, err)
		}
		if vm.SshIngressClosed != want {
			t.Errorf("%s: ssh_ingress_closed %t, want %t", when, vm.SshIngressClosed, want)
		}
	}
	fake.RestartNode()
	closed("after RestartNode", true)
	fake.CrashNode()
	closed("after CrashNode", true)
	if _, err := c.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.CreateVM(ctx, &nodev1.CreateVMRequest{SandboxId: id}); err != nil {
		t.Fatal(err)
	}
	closed("after DeleteVM and CreateVM", false)
}

// TestGuestIgnoresWipe: a guest that predates the wipe applies the rest and
// reports wiped false; the node fails the call UNIMPLEMENTED and the ingress
// stays held (node.proto: ApplyEnvironment).
func TestGuestIgnoresWipe(t *testing.T) {
	fake := nodefake.New("fake-p7-oldguest", t.TempDir())
	fake.GuestIgnoresWipe = true
	c := serveFake(t, fake)
	ctx := t.Context()
	id := ids.Sandbox()
	if _, err := c.CreateVM(ctx, &nodev1.CreateVMRequest{SandboxId: id, HoldIngress: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := nodetest.PutFile(ctx, c, id, ".netrc", 0o600, []byte("machine x"), 0); err != nil {
		t.Fatal(err)
	}
	_, err := c.ApplyEnvironment(ctx, &nodev1.ApplyEnvironmentRequest{SandboxId: id, Revision: 1, WipeCreatorLogins: true, OpenIngress: true})
	if got := status.Code(err); got != codes.Unimplemented {
		t.Fatalf("ApplyEnvironment with the wipe on an old guest: %v, want UNIMPLEMENTED", err)
	}
	vm, err := c.GetVM(ctx, &nodev1.GetVMRequest{SandboxId: id})
	if err != nil {
		t.Fatal(err)
	}
	if !vm.IngressHeld {
		t.Error("the ingress opened after a wipe the guest did not do")
	}
	if _, err := c.StatFile(ctx, &nodev1.StatFileRequest{SandboxId: id, Path: ".netrc"}); err != nil {
		t.Errorf("an old guest wiped .netrc: %v", err)
	}
	// Without the wipe the same guest works as before.
	if _, err := c.ApplyEnvironment(ctx, &nodev1.ApplyEnvironmentRequest{SandboxId: id, Revision: 2, OpenIngress: true}); err != nil {
		t.Fatalf("ApplyEnvironment without the wipe: %v", err)
	}
}
