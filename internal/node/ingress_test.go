package node

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	nodenet "github.com/nathabonfim59/bamboo-raft/internal/node/net"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// ingressTestView is a VM's closed SSH ingress in each place it lives: the
// RPC view, vm.json and the network allocation.
type ingressTestView struct {
	reported, recorded, network bool
}

func ingressTestRead(t *testing.T, h *harness, net *fakeNetwork, id string) ingressTestView {
	t.Helper()
	vm, err := h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id})
	if err != nil {
		t.Fatalf("GetVM: %v", err)
	}
	meta, err := h.mg.store.ReadVM(id)
	if err != nil {
		t.Fatalf("ReadVM: %v", err)
	}
	view := ingressTestView{reported: vm.GetSshIngressClosed(), recorded: meta.SSHIngressClosed}
	if net != nil {
		view.network = net.ingressClosed(id)
	}
	return view
}

func ingressTestSet(t *testing.T, h *harness, id string, open bool) (*nodev1.VM, error) {
	t.Helper()
	return h.mg.SetSSHIngress(t.Context(), &nodev1.SetSSHIngressRequest{SandboxId: id, Open: open})
}

func ingressTestMust(t *testing.T, h *harness, id string, open bool) *nodev1.VM {
	t.Helper()
	vm, err := ingressTestSet(t, h, id, open)
	if err != nil {
		t.Fatalf("SetSSHIngress(open %t): %v", open, err)
	}
	return vm
}

func ingressTestStop(t *testing.T, h *harness, net *fakeNetwork, id string) {
	t.Helper()
	if _, err := h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 1}); err != nil {
		t.Fatalf("StopVM: %v", err)
	}
	awaitCond(t, 2*time.Second, func() bool { return !slices.Contains(net.allocationIDs(), id) }, "stop never released")
}

func ingressTestState(v *vm) nodev1.VMState {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.state
}

// ingressTestRecord writes vm.json's closed flag while no manager runs.
func ingressTestRecord(t *testing.T, dataDir, imageDir, id string, closed bool) {
	t.Helper()
	store, err := storage.Open(storage.Config{DataDir: dataDir, ImageDir: imageDir, Imager: &fakeImager{diskGiB: defaultTestBaseGiB}, Log: quietLog()})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.CommitSSHIngressClosed(id, closed); err != nil {
		t.Fatal(err)
	}
}

// TestInfoSSHIngress: the node reports the capability.
func TestInfoSSHIngress(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	info, err := h.mg.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !info.GetSshIngress() {
		t.Error("Info does not report ssh_ingress")
	}
}

// TestSetSSHIngressReady: a close of a READY VM is recorded before the network
// closes and reported; a repeat redoes both; an open changes the network
// while the record still says closed, then the record.
func TestSetSSHIngressReady(t *testing.T) {
	net := newFakeNetwork()
	h := newHarness(t, harnessOptions{network: net})
	const id = "bx_33333333"
	h.create(id, nil)
	if got := ingressTestRead(t, h, net, id); got != (ingressTestView{}) {
		t.Fatalf("a new VM is closed: %+v", got)
	}
	var atNet []string
	net.beforeClose = func() {
		meta, err := h.mg.store.ReadVM(id)
		if err != nil {
			t.Error(err)
			return
		}
		atNet = append(atNet, fmt.Sprintf("record closed %t", meta.SSHIngressClosed))
	}
	for i := range 2 {
		vm := ingressTestMust(t, h, id, false)
		if !vm.GetSshIngressClosed() || vm.GetState() != nodev1.VMState_VM_STATE_READY {
			t.Fatalf("close %d returned %v, closed %t", i+1, vm.GetState(), vm.GetSshIngressClosed())
		}
		if got := ingressTestRead(t, h, net, id); got != (ingressTestView{true, true, true}) {
			t.Fatalf("after close %d: %+v", i+1, got)
		}
	}
	vm := ingressTestMust(t, h, id, true)
	if vm.GetSshIngressClosed() {
		t.Error("the open returned a closed VM")
	}
	if got := ingressTestRead(t, h, net, id); got != (ingressTestView{}) {
		t.Errorf("after the open: %+v", got)
	}
	if want := []string{id + " closed", id + " closed", id + " open"}; !slices.Equal(net.closeLog(), want) {
		t.Errorf("network calls %q, want %q", net.closeLog(), want)
	}
	// The record says closed whenever the network changes: before a close's
	// network change (written first) and before an open's (written last).
	if want := []string{"record closed true", "record closed true", "record closed true"}; !slices.Equal(atNet, want) {
		t.Errorf("the record at each network change: %q, want %q", atNet, want)
	}
}

// TestSetSSHIngressAcrossStartStop: a closed ingress is kept by a stop, closes
// a stopped VM's record, reaches the next start's network setup (with its
// hold) and stays closed when ApplyEnvironment ends the hold; once opened, the
// next start is open.
func TestSetSSHIngressAcrossStartStop(t *testing.T) {
	net := newFakeNetwork()
	h := newHarness(t, harnessOptions{network: net})
	const id = "bx_33333333"
	h.create(id, nil)
	ingressTestMust(t, h, id, false)
	ingressTestStop(t, h, net, id)
	if got := ingressTestRead(t, h, net, id); !got.reported || !got.recorded {
		t.Fatalf("a stop opened the ingress: %+v", got)
	}
	// A stopped VM takes the call: only the record changes.
	vm := ingressTestMust(t, h, id, false)
	if vm.GetState() != nodev1.VMState_VM_STATE_STOPPED || !vm.GetSshIngressClosed() {
		t.Fatalf("close of a stopped VM returned %v, closed %t", vm.GetState(), vm.GetSshIngressClosed())
	}

	if _, err := h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: id, HoldIngress: true}); err != nil {
		t.Fatalf("StartVM: %v", err)
	}
	starts := net.ingressLog()
	if got, want := starts[len(starts)-1], (nodenet.IngressState{Held: true, Closed: true}); got != want {
		t.Fatalf("the start set up %+v, want %+v", got, want)
	}
	if got := ingressTestRead(t, h, net, id); got != (ingressTestView{true, true, true}) {
		t.Fatalf("after the start: %+v", got)
	}
	if _, err := h.mg.ApplyEnvironment(t.Context(), &nodev1.ApplyEnvironmentRequest{SandboxId: id, OpenIngress: true}); err != nil {
		t.Fatalf("ApplyEnvironment: %v", err)
	}
	vm, err := h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id})
	if err != nil {
		t.Fatal(err)
	}
	if vm.GetIngressHeld() || !vm.GetSshIngressClosed() || !net.ingressClosed(id) {
		t.Fatalf("after open_ingress: held %t, closed %t, network closed %t; want the hold gone and still closed",
			vm.GetIngressHeld(), vm.GetSshIngressClosed(), net.ingressClosed(id))
	}

	ingressTestMust(t, h, id, true)
	ingressTestStop(t, h, net, id)
	if _, err := h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: id}); err != nil {
		t.Fatalf("StartVM: %v", err)
	}
	starts = net.ingressLog()
	if got := starts[len(starts)-1]; got != (nodenet.IngressState{}) {
		t.Errorf("the start after the open set up %+v, want open", got)
	}
}

// TestSetSSHIngressStates: unknown and deleting VMs are NOT_FOUND, booting
// and stopping ones FAILED_PRECONDITION, and none of them changes anything; a
// FAILED VM takes the call.
func TestSetSSHIngressStates(t *testing.T) {
	t.Run("unknown", func(t *testing.T) {
		h := newHarness(t, harnessOptions{network: newFakeNetwork()})
		for _, id := range []string{"bx_99999999", "not-a-sandbox", ""} {
			for _, open := range []bool{false, true} {
				if _, err := ingressTestSet(t, h, id, open); status.Code(err) != codes.NotFound {
					t.Errorf("SetSSHIngress(%q, open %t): %v, want NOT_FOUND", id, open, err)
				}
			}
		}
	})
	t.Run("deleted", func(t *testing.T) {
		net := newFakeNetwork()
		h := newHarness(t, harnessOptions{network: net})
		const id = "bx_33333333"
		h.create(id, nil)
		h.delete(id)
		if _, err := ingressTestSet(t, h, id, false); status.Code(err) != codes.NotFound {
			t.Errorf("close of a deleted VM: %v, want NOT_FOUND", err)
		}
	})
	refused := []struct {
		name  string
		set   func(v *vm)
		reset func(v *vm)
		want  codes.Code
	}{
		{"deleting", func(v *vm) { v.deleting = true }, func(v *vm) { v.deleting = false }, codes.NotFound},
		{"stopping", func(v *vm) { v.state = nodev1.VMState_VM_STATE_STOPPING }, func(v *vm) { v.state = nodev1.VMState_VM_STATE_READY }, codes.FailedPrecondition},
	}
	for _, tt := range refused {
		t.Run(tt.name, func(t *testing.T) {
			net := newFakeNetwork()
			h := newHarness(t, harnessOptions{network: net})
			const id = "bx_33333333"
			h.create(id, nil)
			v, err := h.mg.lookup(id)
			if err != nil {
				t.Fatal(err)
			}
			v.mu.Lock()
			tt.set(v)
			v.mu.Unlock()
			for _, open := range []bool{false, true} {
				if _, err := ingressTestSet(t, h, id, open); status.Code(err) != tt.want {
					t.Errorf("SetSSHIngress(open %t): %v, want %s", open, err, tt.want)
				}
			}
			v.mu.Lock()
			tt.reset(v)
			v.mu.Unlock()
			if got := ingressTestRead(t, h, net, id); got != (ingressTestView{}) {
				t.Errorf("a refused call changed %+v", got)
			}
			if got := net.closeLog(); len(got) != 0 {
				t.Errorf("a refused call reached the network: %q", got)
			}
		})
	}
	t.Run("booting", func(t *testing.T) {
		net := newFakeNetwork()
		gate := make(chan struct{})
		net.gate = gate
		h := newHarness(t, harnessOptions{network: net})
		const id = "bx_33333333"
		created := make(chan error, 1)
		go func() {
			_, err := h.mg.CreateVM(t.Context(), createReq(id))
			created <- err
		}()
		awaitCond(t, 2*time.Second, func() bool { return slices.Contains(net.setupLog(), id) }, "setup never started")
		_, err := ingressTestSet(t, h, id, false)
		close(gate)
		if status.Code(err) != codes.FailedPrecondition {
			t.Errorf("close of a booting VM: %v, want FAILED_PRECONDITION", err)
		}
		if err := <-created; err != nil {
			t.Fatalf("CreateVM: %v", err)
		}
		if got := ingressTestRead(t, h, net, id); got != (ingressTestView{}) {
			t.Errorf("a refused call changed %+v", got)
		}
	})
	t.Run("failed", func(t *testing.T) {
		net := newFakeNetwork()
		net.setupErr = errors.New("setup fault")
		h := newHarness(t, harnessOptions{network: net})
		const id = "bx_33333333"
		if _, err := h.mg.CreateVM(t.Context(), createReq(id)); err == nil {
			t.Fatal("CreateVM survived the setup fault")
		}
		vm := ingressTestMust(t, h, id, false)
		if vm.GetState() != nodev1.VMState_VM_STATE_FAILED || !vm.GetSshIngressClosed() {
			t.Fatalf("close of a failed VM returned %v, closed %t", vm.GetState(), vm.GetSshIngressClosed())
		}
		if vm := ingressTestMust(t, h, id, true); vm.GetSshIngressClosed() {
			t.Error("the open of a failed VM returned closed")
		}
	})
}

// TestSetSSHIngressFailures: a close whose network change fails stays
// recorded (the next start and restart close) and is repeated; an open whose
// network change fails changes nothing; an open whose record fails closes the
// network again.
func TestSetSSHIngressFailures(t *testing.T) {
	var failRename atomic.Bool
	net := newFakeNetwork()
	h := newHarness(t, harnessOptions{network: net, configure: func(c *Config) {
		c.snapshotOptions.Rename = func(root *os.Root, old, new string) error {
			if failRename.Load() && new == "vm.json" {
				return errors.New("rename fault")
			}
			return root.Rename(old, new)
		}
	}})
	const id = "bx_33333333"
	h.create(id, nil)
	setFault := func(err error) {
		net.mu.Lock()
		net.closeErr = err
		net.mu.Unlock()
	}

	setFault(errors.New("nft fault"))
	if _, err := ingressTestSet(t, h, id, false); status.Code(err) != codes.Internal {
		t.Fatalf("close with a network fault: %v, want INTERNAL", err)
	}
	if got := ingressTestRead(t, h, net, id); got != (ingressTestView{true, true, false}) {
		t.Fatalf("after the failed close: %+v; want it recorded and reported closed", got)
	}
	setFault(nil)
	ingressTestMust(t, h, id, false)
	if got := ingressTestRead(t, h, net, id); got != (ingressTestView{true, true, true}) {
		t.Fatalf("after the repeated close: %+v", got)
	}

	setFault(errors.New("nft fault"))
	if _, err := ingressTestSet(t, h, id, true); status.Code(err) != codes.Internal {
		t.Fatalf("open with a network fault: %v, want INTERNAL", err)
	}
	setFault(nil)
	if got := ingressTestRead(t, h, net, id); got != (ingressTestView{true, true, true}) {
		t.Fatalf("after the failed open: %+v", got)
	}

	failRename.Store(true)
	_, err := ingressTestSet(t, h, id, true)
	failRename.Store(false)
	if status.Code(err) != codes.Internal {
		t.Fatalf("open with a record fault: %v, want INTERNAL", err)
	}
	if got := ingressTestRead(t, h, net, id); got != (ingressTestView{true, true, true}) {
		t.Fatalf("after the open whose record failed: %+v; want the network closed again", got)
	}
	log := net.closeLog()
	if got := log[len(log)-2:]; !slices.Equal(got, []string{id + " open", id + " closed"}) {
		t.Errorf("the last network calls %q, want the open and the close again", got)
	}
	ingressTestMust(t, h, id, true)
	if got := ingressTestRead(t, h, net, id); got != (ingressTestView{}) {
		t.Errorf("after the repeated open: %+v", got)
	}
}

// TestSetSSHIngressRaces: a start claimed while an open runs makes the open
// FAILED_PRECONDITION and boots closed; a stop claimed while a close runs
// leaves the close in force for the next start.
func TestSetSSHIngressRaces(t *testing.T) {
	t.Run("open and start", func(t *testing.T) {
		net := newFakeNetwork()
		h := newHarness(t, harnessOptions{network: net})
		const id = "bx_33333333"
		h.create(id, nil)
		ingressTestMust(t, h, id, false)
		ingressTestStop(t, h, net, id)
		v, err := h.mg.lookup(id)
		if err != nil {
			t.Fatal(err)
		}
		started := make(chan error, 1)
		h.mg.beforeSSHIngressNet = func(*vm, bool) {
			go func() {
				_, err := h.mg.StartVM(context.WithoutCancel(t.Context()), &nodev1.StartVMRequest{SandboxId: id})
				started <- err
			}()
			awaitCond(t, 2*time.Second, func() bool { return ingressTestState(v) == nodev1.VMState_VM_STATE_BOOTING }, "start never claimed")
		}
		if _, err := ingressTestSet(t, h, id, true); status.Code(err) != codes.FailedPrecondition {
			t.Errorf("open racing a start: %v, want FAILED_PRECONDITION", err)
		}
		h.mg.beforeSSHIngressNet = nil
		if err := <-started; err != nil {
			t.Fatalf("StartVM: %v", err)
		}
		if ingressTestState(v) != nodev1.VMState_VM_STATE_READY {
			t.Fatalf("the start ended %v", ingressTestState(v))
		}
		starts := net.ingressLog()
		if got := starts[len(starts)-1]; !got.Closed {
			t.Errorf("the start set up %+v, want closed", got)
		}
		if got := ingressTestRead(t, h, net, id); got != (ingressTestView{true, true, true}) {
			t.Errorf("after the race: %+v", got)
		}
	})
	t.Run("close and stop", func(t *testing.T) {
		net := newFakeNetwork()
		h := newHarness(t, harnessOptions{network: net})
		const id = "bx_33333333"
		h.create(id, nil)
		v, err := h.mg.lookup(id)
		if err != nil {
			t.Fatal(err)
		}
		stopped := make(chan error, 1)
		h.mg.beforeSSHIngressNet = func(*vm, bool) {
			go func() {
				_, err := h.mg.StopVM(context.WithoutCancel(t.Context()), &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 1})
				stopped <- err
			}()
			awaitCond(t, 2*time.Second, func() bool { return ingressTestState(v) != nodev1.VMState_VM_STATE_READY }, "stop never claimed")
		}
		if _, err := ingressTestSet(t, h, id, false); err != nil {
			t.Errorf("close racing a stop: %v", err)
		}
		h.mg.beforeSSHIngressNet = nil
		if err := <-stopped; err != nil {
			t.Fatalf("StopVM: %v", err)
		}
		awaitCond(t, 2*time.Second, func() bool { return !slices.Contains(net.allocationIDs(), id) }, "stop never released")
		if _, err := h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: id}); err != nil {
			t.Fatalf("StartVM: %v", err)
		}
		if got := ingressTestRead(t, h, net, id); got != (ingressTestView{true, true, true}) {
			t.Errorf("after the race and a start: %+v", got)
		}
	})
}

// TestSetSSHIngressRestart: a node restart closes an allocation whose record
// says closed before its first ruleset (restoreNetwork's Reconcile), and a
// record whose allocation is closed; with both open it changes nothing.
func TestSetSSHIngressRestart(t *testing.T) {
	const id = "bx_55555555"
	tests := []struct {
		name          string
		record, alloc bool
		wantFirst     []string
	}{
		{"record closed", true, false, []string{"closed " + id, "reconcile"}},
		{"allocation closed", false, true, []string{"reconcile"}},
		{"both open", false, false, []string{"reconcile"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			net := newFakeNetwork()
			net.seed(id)
			if tt.alloc {
				if err := net.SetIngressClosed(t.Context(), id, true); err != nil {
					t.Fatal(err)
				}
			}
			before := len(net.eventLog())
			h := newHarness(t, harnessOptions{
				network: net,
				prepare: func(t *testing.T, dataDir, imageDir string) {
					prepareVM(t, dataDir, imageDir, id, 7, 0)
					if tt.record {
						ingressTestRecord(t, dataDir, imageDir, id, true)
					}
				},
				// No process: the real scan needs QEMU installed on the test's host.
				findProcess: func(storage.VMMeta) (*pinnedProc, error) { return nil, nil },
			})
			events := net.eventLog()[before:]
			if len(events) < len(tt.wantFirst) || !slices.Equal(events[:len(tt.wantFirst)], tt.wantFirst) {
				t.Fatalf("restart events %q, want them to start with %q", events, tt.wantFirst)
			}
			closed := tt.record || tt.alloc
			vm, err := h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id})
			if err != nil {
				t.Fatal(err)
			}
			meta, err := h.mg.store.ReadVM(id)
			if err != nil {
				t.Fatal(err)
			}
			if vm.GetSshIngressClosed() != closed || meta.SSHIngressClosed != closed {
				t.Errorf("after the restart: reported %t, recorded %t; want %t", vm.GetSshIngressClosed(), meta.SSHIngressClosed, closed)
			}
		})
	}
}

// TestSetSSHIngressNoNetwork: without a network the node records and reports
// the state, across a stop and a start.
func TestSetSSHIngressNoNetwork(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	const id = "bx_33333333"
	h.create(id, nil)
	if vm := ingressTestMust(t, h, id, false); !vm.GetSshIngressClosed() {
		t.Fatal("the close returned open")
	}
	if _, err := h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: id}); err != nil {
		t.Fatal(err)
	}
	if got := ingressTestRead(t, h, nil, id); !got.reported || !got.recorded {
		t.Fatalf("after a stop and a start: %+v", got)
	}
	ingressTestMust(t, h, id, true)
	if got := ingressTestRead(t, h, nil, id); got != (ingressTestView{}) {
		t.Errorf("after the open: %+v", got)
	}
}
