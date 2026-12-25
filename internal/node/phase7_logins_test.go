package node

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestInfoLogins: the node reports the logins capability.
func TestInfoLogins(t *testing.T) {
	info, err := newHarness(t, harnessOptions{}).mg.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !info.GetLogins() {
		t.Error("Info does not report logins")
	}
}

// loginsKeysGuest answers RemoveSSHKeys and keeps the requests.
type loginsKeysGuest struct {
	guestv1.UnimplementedGuestServer
	err  error
	reqs chan *guestv1.RemoveSSHKeysRequest
}

func (g *loginsKeysGuest) Ping(context.Context, *guestv1.PingRequest) (*guestv1.PingResponse, error) {
	return &guestv1.PingResponse{Version: "logins"}, nil
}

func (g *loginsKeysGuest) RemoveSSHKeys(_ context.Context, req *guestv1.RemoveSSHKeysRequest) (*nodev1.RemoveSSHKeysResponse, error) {
	g.reqs <- req
	if g.err != nil {
		return nil, g.err
	}
	return &nodev1.RemoveSSHKeysResponse{RemovedLines: 3}, nil
}

// TestRemoveSSHKeysProxy: the call reaches the guest whole on a node without
// SSH ingress, and the guest's answer or status comes back.
func TestRemoveSSHKeysProxy(t *testing.T) {
	fps := []string{"SHA256:one", "SHA256:two"} // the guest checks them
	for _, tt := range []struct {
		name  string
		guest guestv1.GuestServer
		want  codes.Code
	}{
		{"ok", &loginsKeysGuest{reqs: make(chan *guestv1.RemoveSSHKeysRequest, 1)}, codes.OK},
		{"refused", &loginsKeysGuest{reqs: make(chan *guestv1.RemoveSSHKeysRequest, 1), err: status.Error(codes.InvalidArgument, "a symlink")}, codes.InvalidArgument},
		{"old guest", &phase1Guest{}, codes.Unimplemented},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h, id := phase1Harness(t, tt.guest, nil)
			res, err := h.mg.RemoveSSHKeys(t.Context(), &nodev1.RemoveSSHKeysRequest{SandboxId: id, Fingerprints: fps})
			if status.Code(err) != tt.want {
				t.Fatalf("RemoveSSHKeys: %v, want %s", err, tt.want)
			}
			if tt.want == codes.OK && res.GetRemovedLines() != 3 {
				t.Errorf("RemoveSSHKeys = %v, want the guest's 3 lines", res)
			}
			if g, ok := tt.guest.(*loginsKeysGuest); ok {
				if req := <-g.reqs; !proto.Equal(req, &guestv1.RemoveSSHKeysRequest{Fingerprints: fps}) {
					t.Errorf("the guest got %v", req)
				}
			}
		})
	}
}

// TestRemoveSSHKeysNeedsReady: NOT_FOUND for an unknown VM and
// FAILED_PRECONDITION for a stopped one, without a call to the guest.
func TestRemoveSSHKeysNeedsReady(t *testing.T) {
	g := &loginsKeysGuest{reqs: make(chan *guestv1.RemoveSSHKeysRequest, 1)}
	h, id := phase1Harness(t, g, nil)
	if _, err := h.mg.RemoveSSHKeys(t.Context(), &nodev1.RemoveSSHKeysRequest{SandboxId: ids.Sandbox()}); status.Code(err) != codes.NotFound {
		t.Errorf("unknown VM: %v, want NOT_FOUND", err)
	}
	if _, err := h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.mg.RemoveSSHKeys(t.Context(), &nodev1.RemoveSSHKeysRequest{SandboxId: id}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("stopped VM: %v, want FAILED_PRECONDITION", err)
	}
	if len(g.reqs) != 0 {
		t.Error("the guest of a stopped VM was called")
	}
}

// loginsWipeVM is a READY VM with a held ingress and a variable the node keeps.
func loginsWipeVM(t *testing.T) *envTestVM {
	t.Helper()
	e, _ := envTestSetup(t, true, true)
	e.stopVM(t)
	if _, err := e.h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: e.id, HoldIngress: true, Env: map[string]string{"CREATOR": "x"}}); err != nil {
		t.Fatalf("StartVM: %v", err)
	}
	e.wantKeptEnv(t, 1, "after the start")
	return e
}

// wantKeptEnv requires n variables in the record on disk and for a new command.
func (e *envTestVM) wantKeptEnv(t *testing.T, n int, when string) {
	t.Helper()
	meta, err := e.h.mg.store.ReadVM(e.id)
	if err != nil {
		t.Fatal(err)
	}
	v, err := e.h.mg.lookup(e.id)
	if err != nil {
		t.Fatal(err)
	}
	v.mu.Lock()
	inMemory := len(v.meta.Env)
	v.mu.Unlock()
	if len(meta.Env) != n || inMemory != n {
		t.Errorf("%s: %d variables on disk and %d in memory, want %d", when, len(meta.Env), inMemory, n)
	}
}

func loginsWipe(rev uint64) *nodev1.ApplyEnvironmentRequest {
	return &nodev1.ApplyEnvironmentRequest{Revision: rev, WipeCreatorLogins: true, OpenIngress: true}
}

// TestWipeClearsTheKeptVariables: the wipe reaches the guest, and the variables
// of CreateVM and StartVM are gone, on disk too, before the ingress opens.
// Without the wipe they stay; a later start can set new ones.
func TestWipeClearsTheKeptVariables(t *testing.T) {
	e := loginsWipeVM(t)
	if res := e.mustApply(t, envRequest(1)); res.GetWiped() {
		t.Error("a call without the wipe reports wiped")
	}
	e.wantKeptEnv(t, 1, "after a call without the wipe")
	e.h.mg.beforeEnvOpen = func(*vm) { e.wantKeptEnv(t, 0, "when the ingress opens") }
	res := e.mustApply(t, loginsWipe(2))
	e.h.mg.beforeEnvOpen = nil
	if !res.GetWiped() || res.GetRevision() != 2 {
		t.Errorf("the wipe = %v, want wiped at revision 2", res)
	}
	calls := e.guests.latest().calls
	if !calls[len(calls)-1].GetWipeCreatorLogins() {
		t.Error("the guest was not told to wipe")
	}
	if e.vm(t).GetIngressHeld() {
		t.Error("the ingress is still held")
	}
	e.stopVM(t)
	if _, err := e.h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: e.id, Env: map[string]string{"NEW": "y"}}); err != nil {
		t.Fatal(err)
	}
	e.wantKeptEnv(t, 1, "after the next start")
}

// TestWipeOldGuest: a guest agent that applies the revision and does not say
// wiped fails the call with UNIMPLEMENTED, with the ingress held and the
// variables kept. Only a call that raised the revision is checked: the same one
// again gets the first result, and a late one what is in force.
func TestWipeOldGuest(t *testing.T) {
	e := loginsWipeVM(t)
	e.guests.latest().set(func(g *envTestGuest) { g.predatesWipe = true })
	_, err := e.apply(t, t.Context(), loginsWipe(2))
	resetvmWantCode(t, err, codes.Unimplemented)
	if !e.vm(t).GetIngressHeld() {
		t.Fatal("the ingress opened after a wipe the guest did not do")
	}
	e.wantKeptEnv(t, 1, "after the refused wipe")
	e.wantRevision(t, 2, "after the refused wipe")

	if res := e.mustApply(t, loginsWipe(1)); res.GetWiped() || res.GetRevision() != 2 {
		t.Errorf("a late call = %v, want revision 2, not wiped", res)
	}
	if !e.vm(t).GetIngressHeld() {
		t.Error("a late call opened the ingress")
	}
	if res := e.mustApply(t, loginsWipe(2)); res.GetWiped() || res.GetRevision() != 2 {
		t.Errorf("the same call again = %v, want the first result, not wiped", res)
	}
	e.wantKeptEnv(t, 1, "after the repeat")
}

// TestWipeRecordNotWritten: variables that can't be cleared for good fail the
// call before the ingress opens; the same call again finishes the job.
func TestWipeRecordNotWritten(t *testing.T) {
	e := loginsWipeVM(t)
	record := filepath.Join(e.h.mg.store.DataDir(), "vms", e.id, "vm.json")
	good, err := os.ReadFile(record)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(record, []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = e.apply(t, t.Context(), loginsWipe(1))
	resetvmWantCode(t, err, codes.Internal)
	if !e.vm(t).GetIngressHeld() {
		t.Fatal("the ingress opened with the variables still kept")
	}
	if err := os.WriteFile(record, good, 0o600); err != nil {
		t.Fatal(err)
	}
	e.wantKeptEnv(t, 1, "after the failure")
	if res := e.mustApply(t, loginsWipe(1)); !res.GetWiped() {
		t.Errorf("the same call again = %v, want wiped", res)
	}
	e.wantKeptEnv(t, 0, "after the same call again")
	if e.vm(t).GetIngressHeld() {
		t.Error("the same call again did not open the ingress")
	}
}

// TestWipeGuestFails: a failed wipe in the guest changes nothing in the node.
func TestWipeGuestFails(t *testing.T) {
	e := loginsWipeVM(t)
	e.guests.latest().set(func(g *envTestGuest) { g.err = status.Error(codes.Internal, "wipe: read-only file system") })
	_, err := e.apply(t, t.Context(), loginsWipe(1))
	resetvmWantCode(t, err, codes.Internal)
	if !e.vm(t).GetIngressHeld() {
		t.Error("the ingress opened after a failed wipe")
	}
	e.wantKeptEnv(t, 1, "after a failed wipe")
}

// TestWipeSessionEnds: a READY period that ends once the guest has wiped fails
// the call; the record of the VM is not touched any more.
func TestWipeSessionEnds(t *testing.T) {
	e := loginsWipeVM(t)
	e.h.mg.afterGuestApply = func(v *vm) {
		v.mu.Lock()
		defer v.mu.Unlock()
		v.leaveReadyLocked(errors.New("the test ends it"))
		v.rearmReadyLocked(e.h.mg.ctx)
	}
	_, err := e.apply(t, t.Context(), loginsWipe(1))
	e.h.mg.afterGuestApply = nil
	resetvmWantCode(t, err, codes.Unavailable)
	e.wantKeptEnv(t, 1, "after the session ended")
}
