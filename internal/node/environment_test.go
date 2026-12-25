package node

// ApplyEnvironment and hold_ingress in the node: the revision of a READY
// period, the hold of SSH ingress, the environment lock as a barrier. The
// guest here is a scripted stand-in (envTestGuest): what the real guest does
// with the request is the suite's and the guest package's business.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// envTestGuest is a guest whose environment is a revision number. A boot
// gets a new one (its RAM starts empty); reboot is what a machine reset does.
type envTestGuest struct {
	guestv1.GuestServer
	mu  sync.Mutex
	rev uint64
	// err fails the next ApplyEnvironment calls with it; landed makes the
	// failed call take effect all the same (a reply that was lost).
	err    error
	landed bool
	// hold blocks ApplyEnvironment until it is closed or the call ends;
	// entered gets a value when a call is inside.
	hold    chan struct{}
	entered chan struct{}
	// pingErr fails Ping; pingHang blocks it until its context ends.
	pingErr  error
	pingHang bool
	calls    []*guestv1.ApplyEnvironmentRequest
	// wiped is what applying rev said; predatesWipe is a guest agent that does
	// not know the field.
	wiped        bool
	predatesWipe bool
}

func (g *envTestGuest) reboot() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.rev = 0
}

func (g *envTestGuest) revision() uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.rev
}

func (g *envTestGuest) set(f func(*envTestGuest)) {
	g.mu.Lock()
	defer g.mu.Unlock()
	f(g)
}

func (g *envTestGuest) ApplyEnvironment(ctx context.Context, req *guestv1.ApplyEnvironmentRequest) (*nodev1.ApplyEnvironmentResponse, error) {
	g.mu.Lock()
	g.calls = append(g.calls, req)
	hold, entered := g.hold, g.entered
	g.mu.Unlock()
	if entered != nil {
		select {
		case entered <- struct{}{}:
		default:
		}
	}
	if hold != nil {
		select {
		case <-hold:
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.err != nil {
		if g.landed {
			g.rev = req.GetRevision()
		}
		return nil, g.err
	}
	if req.GetRevision() > g.rev {
		g.rev, g.wiped = req.GetRevision(), req.GetWipeCreatorLogins() && !g.predatesWipe
	}
	return &nodev1.ApplyEnvironmentResponse{Revision: g.rev, Wiped: g.wiped && req.GetRevision() == g.rev}, nil
}

func (g *envTestGuest) Ping(ctx context.Context, req *guestv1.PingRequest) (*guestv1.PingResponse, error) {
	g.mu.Lock()
	pingErr, hang, rev := g.pingErr, g.pingHang, g.rev
	g.mu.Unlock()
	if hang {
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	if pingErr != nil {
		return nil, pingErr
	}
	res, err := g.GuestServer.Ping(ctx, req)
	if err != nil {
		return nil, err
	}
	res.EnvironmentRevision = rev
	return res, nil
}

// envTestGuests hands a new envTestGuest to every boot.
type envTestGuests struct {
	mu   sync.Mutex
	list []*envTestGuest
}

func (e *envTestGuests) wrap(g guestv1.GuestServer) guestv1.GuestServer {
	e.mu.Lock()
	defer e.mu.Unlock()
	w := &envTestGuest{GuestServer: g}
	e.list = append(e.list, w)
	return w
}

func (e *envTestGuests) latest() *envTestGuest {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.list[len(e.list)-1]
}

// envTestVM is a READY VM on the fake network with a scripted guest.
type envTestVM struct {
	*resetvmEnv
	guests *envTestGuests
	net    *fakeNetwork
}

// envTestLog is a log buffer that is safe for the node's goroutines.
type envTestLog struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *envTestLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *envTestLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func envTestSetup(t *testing.T, hold bool, withNet bool) (*envTestVM, *envTestLog) {
	t.Helper()
	guests := &envTestGuests{}
	var network VMNetwork
	var fake *fakeNetwork
	if withNet {
		fake = newFakeNetwork()
		network = fake
	}
	log := &envTestLog{}
	e := resetvmSetup(t, resetvmOptions{wrapGuest: guests.wrap, network: network})
	e.h.mg.log = slog.New(slog.NewTextHandler(log, &slog.HandlerOptions{Level: slog.LevelDebug}))
	e.srv.mu.Lock()
	e.srv.onPowerdown = func() { e.h.launcher.lastProcess().exit(nil) }
	e.srv.onReset = func() { guests.latest().reboot() }
	e.srv.mu.Unlock()
	if _, err := e.h.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: e.id, HoldIngress: hold, Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: defaultTestBaseGiB}}); err != nil {
		t.Fatalf("CreateVM: %v", err)
	}
	e.proc = e.h.launcher.lastProcess()
	return &envTestVM{resetvmEnv: e, guests: guests, net: fake}, log
}

func (e *envTestVM) apply(t *testing.T, ctx context.Context, req *nodev1.ApplyEnvironmentRequest) (*nodev1.ApplyEnvironmentResponse, error) {
	t.Helper()
	req.SandboxId = e.id
	return e.h.mg.ApplyEnvironment(ctx, req)
}

func (e *envTestVM) mustApply(t *testing.T, req *nodev1.ApplyEnvironmentRequest) *nodev1.ApplyEnvironmentResponse {
	t.Helper()
	res, err := e.apply(t, t.Context(), req)
	if err != nil {
		t.Fatalf("ApplyEnvironment(revision %d): %v", req.GetRevision(), err)
	}
	return res
}

func (e *envTestVM) vm(t *testing.T) *nodev1.VM {
	t.Helper()
	return resetvmState(t, e.h.mg, e.id)
}

func (e *envTestVM) wantRevision(t *testing.T, want uint64, when string) {
	t.Helper()
	if got := e.vm(t).GetEnvironmentRevision(); got != want {
		t.Errorf("%s: environment_revision = %d, want %d", when, got, want)
	}
}

func (e *envTestVM) stopVM(t *testing.T) {
	t.Helper()
	if _, err := e.h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: e.id, GraceSeconds: 1}); err != nil {
		t.Fatalf("StopVM: %v", err)
	}
}

func (e *envTestVM) startVM(t *testing.T, hold bool) {
	t.Helper()
	if _, err := e.h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: e.id, HoldIngress: hold}); err != nil {
		t.Fatalf("StartVM: %v", err)
	}
}

func envRequest(rev uint64) *nodev1.ApplyEnvironmentRequest {
	return &nodev1.ApplyEnvironmentRequest{Revision: rev, Env: map[string]string{"A": "1"}}
}

// TestEnvironmentAnswersInOrder: NOT_FOUND, then FAILED_PRECONDITION, then
// the rules of revision 0, which the node answers itself.
func TestEnvironmentAnswersInOrder(t *testing.T) {
	e, _ := envTestSetup(t, true, true)
	_, err := e.h.mg.ApplyEnvironment(t.Context(), &nodev1.ApplyEnvironmentRequest{SandboxId: ids.Sandbox(), Revision: 1})
	resetvmWantCode(t, err, codes.NotFound)
	for name, req := range map[string]*nodev1.ApplyEnvironmentRequest{
		"nothing":          {},
		"without open":     {Env: map[string]string{"A": "1"}},
		"with env":         {OpenIngress: true, Env: map[string]string{"A": "1"}},
		"with files":       {OpenIngress: true, Files: []*nodev1.SecretFile{{Path: "a"}}},
		"with scrub":       {OpenIngress: true, Scrub: true},
		"with scrub paths": {OpenIngress: true, ScrubPaths: []string{"a"}},
		"with git":         {OpenIngress: true, GitCredentials: true},
		"with a wipe":      {OpenIngress: true, WipeCreatorLogins: true},
	} {
		_, err := e.apply(t, t.Context(), req)
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("revision 0 %s: %v, want INVALID_ARGUMENT", name, err)
		}
	}
	if n := len(e.guests.latest().calls); n != 0 {
		t.Errorf("revision 0 reached the guest %d times", n)
	}
	e.stopVM(t)
	_, err = e.apply(t, t.Context(), envRequest(1))
	resetvmWantCode(t, err, codes.FailedPrecondition)
	_, err = e.apply(t, t.Context(), &nodev1.ApplyEnvironmentRequest{})
	resetvmWantCode(t, err, codes.FailedPrecondition)
}

// TestEnvironmentRevisionStaysOnItsSession: the revision starts as the one of
// the Ping that made the VM READY, changes only in ApplyEnvironment, and is 0
// for a VM that is not READY.
func TestEnvironmentRevisionStaysOnItsSession(t *testing.T) {
	e, _ := envTestSetup(t, false, true)
	e.wantRevision(t, 0, "fresh VM")
	if res := e.mustApply(t, envRequest(5)); res.GetRevision() != 5 {
		t.Errorf("response revision %d", res.GetRevision())
	}
	e.wantRevision(t, 5, "after the apply")
	if res := e.mustApply(t, envRequest(3)); res.GetRevision() != 5 {
		t.Errorf("a late call returned %d", res.GetRevision())
	}
	e.wantRevision(t, 5, "after a late call")

	// A refused call leaves it as it was.
	e.guests.latest().set(func(g *envTestGuest) { g.err = status.Error(codes.AlreadyExists, "differs") })
	_, err := e.apply(t, t.Context(), envRequest(5))
	resetvmWantCode(t, err, codes.AlreadyExists)
	e.wantRevision(t, 5, "after a refusal")
	e.guests.latest().set(func(g *envTestGuest) { g.err = status.Error(codes.Unimplemented, "old guest") })
	_, err = e.apply(t, t.Context(), envRequest(6))
	resetvmWantCode(t, err, codes.Unimplemented)
	e.wantRevision(t, 5, "after UNIMPLEMENTED")
	e.guests.latest().set(func(g *envTestGuest) { g.err = nil })

	// A reset loses the guest's RAM; the reset VM reports what its Ping says.
	if _, err := e.h.mg.ResetVM(t.Context(), &nodev1.ResetVMRequest{SandboxId: e.id}); err != nil {
		t.Fatalf("ResetVM: %v", err)
	}
	e.wantRevision(t, 0, "after a reset")
	e.mustApply(t, envRequest(7))
	e.wantRevision(t, 7, "after applying again")

	e.stopVM(t)
	e.wantRevision(t, 0, "STOPPED")
	e.startVM(t, false)
	e.wantRevision(t, 0, "after stop and start")
}

// TestEnvironmentErrorAsksTheGuest: after a failure that is not a refusal the
// node reports what the guest's Ping says, and 0 when it does not answer.
func TestEnvironmentErrorAsksTheGuest(t *testing.T) {
	for _, tt := range []struct {
		name   string
		landed bool // the call took effect although it failed
		ping   func(*envTestGuest)
		want   uint64
	}{
		{"the call failed, the guest answers", false, nil, 5},
		{"the call landed, the guest answers", true, nil, 8},
		{"the guest does not answer", true, func(g *envTestGuest) { g.pingErr = status.Error(codes.Unavailable, "gone") }, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e, _ := envTestSetup(t, false, true)
			e.mustApply(t, envRequest(5))
			g := e.guests.latest()
			g.set(func(g *envTestGuest) {
				g.err, g.landed = status.Error(codes.Internal, "write failed"), tt.landed
				if tt.ping != nil {
					tt.ping(g)
				}
			})
			_, err := e.apply(t, t.Context(), envRequest(8))
			resetvmWantCode(t, err, codes.Internal)
			e.wantRevision(t, tt.want, "after the failure")
		})
	}
}

// TestEnvironmentCancelledCaller: a caller that goes ends the call, the
// guest is asked, and the next call works.
func TestEnvironmentCancelledCaller(t *testing.T) {
	e, _ := envTestSetup(t, false, true)
	e.mustApply(t, envRequest(5))
	g := e.guests.latest()
	g.set(func(g *envTestGuest) { g.hold, g.entered = make(chan struct{}), make(chan struct{}, 1) })
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { _, err := e.apply(t, ctx, envRequest(6)); done <- err }()
	<-g.entered
	cancel()
	if err := <-done; status.Code(err) != codes.Canceled {
		t.Errorf("a cancelled call: %v, want CANCELED", err)
	}
	e.wantRevision(t, 5, "after a cancelled call (the guest says 5)")
	g.set(func(g *envTestGuest) { g.hold = nil })
	e.mustApply(t, envRequest(6))
	e.wantRevision(t, 6, "after the call again")
}

// TestEnvironmentTwoCallsAtOnce: calls of one VM are serialized.
func TestEnvironmentTwoCallsAtOnce(t *testing.T) {
	e, _ := envTestSetup(t, false, true)
	g := e.guests.latest()
	g.set(func(g *envTestGuest) { g.hold, g.entered = make(chan struct{}), make(chan struct{}, 2) })
	errs := make(chan error, 2)
	for _, rev := range []uint64{1, 2} {
		go func() { _, err := e.apply(t, t.Context(), envRequest(rev)); errs <- err }()
	}
	<-g.entered
	select {
	case <-g.entered:
		t.Fatal("two calls of one VM were in the guest at once")
	case <-time.After(100 * time.Millisecond):
	}
	g.set(func(g *envTestGuest) { close(g.hold); g.hold = nil })
	for range 2 {
		if err := <-errs; err != nil {
			t.Error(err)
		}
	}
	e.wantRevision(t, 2, "after both calls")
}

// TestEnvironmentSessionEndsMidCall: a stop under a call that hangs in the
// guest ends the call UNAVAILABLE, and the stop does not wait for the guest:
// the barrier waits for the call, which ends with the session.
func TestEnvironmentSessionEndsMidCall(t *testing.T) {
	e, _ := envTestSetup(t, false, true)
	g := e.guests.latest()
	// Nothing in the guest ever returns; a re-Ping would hang too.
	g.set(func(g *envTestGuest) {
		g.hold, g.entered = make(chan struct{}), make(chan struct{}, 1)
		g.pingHang = true
	})
	done := make(chan error, 1)
	go func() { _, err := e.apply(t, t.Context(), envRequest(6)); done <- err }()
	<-g.entered
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		e.stopVM(t)
	}()
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Fatal("StopVM waited for a guest that hangs")
	}
	if err := <-done; status.Code(err) != codes.Unavailable {
		t.Errorf("a call under a stop: %v, want UNAVAILABLE", err)
	}
	_, err := e.apply(t, t.Context(), envRequest(7))
	resetvmWantCode(t, err, codes.FailedPrecondition)
}

// TestEnvironmentRevisionAfterNodeRestart: an adopted VM reports the revision
// of the guest's Ping, and keeps its hold (a node without a network: the
// record).
func TestEnvironmentRevisionAfterNodeRestart(t *testing.T) {
	guests := &envTestGuests{}
	h := newHarness(t, harnessOptions{wrapGuest: guests.wrap})
	id := ids.Sandbox()
	if _, err := h.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: id, HoldIngress: true, Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: defaultTestBaseGiB}}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.mg.ApplyEnvironment(t.Context(), &nodev1.ApplyEnvironmentRequest{SandboxId: id, Revision: 9, Env: map[string]string{"A": "1"}}); err != nil {
		t.Fatal(err)
	}
	vm, _ := stopStartVMState(t, h.mg, id)
	if vm != nodev1.VMState_VM_STATE_READY {
		t.Fatal("not READY")
	}
	meta, err := h.mg.store.ReadVM(id)
	if err != nil {
		t.Fatal(err)
	}
	guestOf := h.dialer.guest[meta.VsockCID]
	h2 := restartAdopt(t, h, map[string]guestv1.GuestServer{id: guestOf}, nil)
	_, got := stopStartVMState(t, h2.mg, id)
	if got.GetState() != nodev1.VMState_VM_STATE_READY || got.GetEnvironmentRevision() != 9 || !got.GetIngressHeld() {
		t.Errorf("after the restart: state %s, revision %d, held %v; want READY, 9, true",
			got.GetState(), got.GetEnvironmentRevision(), got.GetIngressHeld())
	}
	if _, err := h2.mg.ApplyEnvironment(t.Context(), &nodev1.ApplyEnvironmentRequest{SandboxId: id, OpenIngress: true}); err != nil {
		t.Fatal(err)
	}
	h3 := restartAdopt(t, h2, map[string]guestv1.GuestServer{id: guestOf}, nil)
	_, got = stopStartVMState(t, h3.mg, id)
	if got.GetIngressHeld() || got.GetEnvironmentRevision() != 9 {
		t.Errorf("after the open and a second restart: held %v, revision %d; want false, 9", got.GetIngressHeld(), got.GetEnvironmentRevision())
	}
}

// TestEnvironmentResetAbortedKeepsRevision: a reset that ends before the
// guest was reset arms the session again over the same guest; the revision is
// neither lost nor invented.
func TestEnvironmentResetAbortedKeepsRevision(t *testing.T) {
	e, _ := envTestSetup(t, false, true)
	e.mustApply(t, envRequest(5))
	entered, proceed := make(chan struct{}), make(chan struct{})
	e.h.mg.beforeResetGate = func() { close(entered); <-proceed }
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := e.h.mg.ResetVM(ctx, &nodev1.ResetVMRequest{SandboxId: e.id})
		done <- err
	}()
	<-entered
	cancel()
	if err := <-done; err == nil {
		t.Fatal("the cancelled reset succeeded")
	}
	close(proceed)
	resetvmWaitState(t, e.h.mg, e.id, nodev1.VMState_VM_STATE_READY)
	e.wantRevision(t, 5, "after a reset that never touched the guest")
	if res := e.mustApply(t, envRequest(5)); res.GetRevision() != 5 {
		t.Errorf("replay returned %d", res.GetRevision())
	}
}

// TestEnvironmentHold: the hold is reported, survives a reset, ends with the
// stop and is decided anew by each start; opening needs the guest only for
// revisions above 0.
func TestEnvironmentHold(t *testing.T) {
	e, _ := envTestSetup(t, true, true)
	held := func(when string, want bool) {
		t.Helper()
		if got := e.vm(t).GetIngressHeld(); got != want {
			t.Errorf("%s: ingress_held = %v, want %v", when, got, want)
		}
	}
	held("after CreateVM", true)
	e.mustApply(t, &nodev1.ApplyEnvironmentRequest{Revision: 4, Env: map[string]string{"A": "1"}})
	held("after an apply without open_ingress", true)
	e.mustApply(t, &nodev1.ApplyEnvironmentRequest{Revision: 3, OpenIngress: true, Env: map[string]string{"A": "1"}})
	held("after a late call with open_ingress", true)
	if _, err := e.h.mg.ResetVM(t.Context(), &nodev1.ResetVMRequest{SandboxId: e.id}); err != nil {
		t.Fatal(err)
	}
	held("after a reset", true)
	// The same revision again opens.
	e.mustApply(t, &nodev1.ApplyEnvironmentRequest{Revision: 4, Env: map[string]string{"A": "1"}})
	e.mustApply(t, &nodev1.ApplyEnvironmentRequest{Revision: 4, OpenIngress: true, Env: map[string]string{"A": "1"}})
	held("after the revision with open_ingress", false)
	// Without a hold nothing is touched.
	before := len(e.net.opens)
	e.mustApply(t, &nodev1.ApplyEnvironmentRequest{OpenIngress: true})
	if len(e.net.opens) != before {
		t.Error("an open without a hold reached the network")
	}
	e.stopVM(t)
	held("STOPPED", false)
	e.startVM(t, true)
	held("after StartVM with hold_ingress", true)
	e.stopVM(t)
	e.startVM(t, false)
	held("after StartVM without hold_ingress", false)
}

// TestEnvironmentOpenFails: a failed open leaves the ingress held and the
// call failed, so the server repeats it.
func TestEnvironmentOpenFails(t *testing.T) {
	e, _ := envTestSetup(t, true, true)
	e.net.openErr = errors.New("nft: busy")
	_, err := e.apply(t, t.Context(), &nodev1.ApplyEnvironmentRequest{OpenIngress: true})
	resetvmWantCode(t, err, codes.Internal)
	if !e.vm(t).GetIngressHeld() {
		t.Error("a failed open ended the hold")
	}
	e.net.openErr = nil
	e.mustApply(t, &nodev1.ApplyEnvironmentRequest{OpenIngress: true})
	if e.vm(t).GetIngressHeld() {
		t.Error("the repeat did not open")
	}
}

// TestEnvironmentHoldWithoutNetwork: with no network the hold is a field of
// the record: reported, durable, cleared by the open and by a stop, set by a
// start to the value of its request.
func TestEnvironmentHoldWithoutNetwork(t *testing.T) {
	e, _ := envTestSetup(t, true, false)
	recorded := func() bool {
		meta, err := e.h.mg.store.ReadVM(e.id)
		if err != nil {
			t.Fatal(err)
		}
		return meta.IngressHeld
	}
	if !e.vm(t).GetIngressHeld() || !recorded() {
		t.Fatal("not held after CreateVM")
	}
	e.mustApply(t, &nodev1.ApplyEnvironmentRequest{OpenIngress: true})
	if e.vm(t).GetIngressHeld() || recorded() {
		t.Error("the open did not end the hold in memory and on disk")
	}
	e.stopVM(t)
	e.startVM(t, true)
	if !e.vm(t).GetIngressHeld() || !recorded() {
		t.Error("a start with hold_ingress is not held")
	}
	e.stopVM(t)
	if recorded() || e.vm(t).GetIngressHeld() {
		t.Error("a STOPPED VM keeps its hold")
	}
}

// TestEnvironmentHoldWithNetworkNotInRecord: the record never carries the
// hold when the allocation does.
func TestEnvironmentHoldWithNetworkNotInRecord(t *testing.T) {
	e, _ := envTestSetup(t, true, true)
	meta, err := e.h.mg.store.ReadVM(e.id)
	if err != nil {
		t.Fatal(err)
	}
	if meta.IngressHeld {
		t.Error("the record holds the ingress of a VM with a network")
	}
	if !e.net.IngressHeld(e.id) {
		t.Error("the allocation does not hold it")
	}
}

// TestEnvironmentOpenDoesNotWaitForTheGate: a snapshot holds the VM
// operation gate for minutes; an open must not wait for it.
func TestEnvironmentOpenDoesNotWaitForTheGate(t *testing.T) {
	e, _ := envTestSetup(t, true, true)
	v, err := e.h.mg.lookup(e.id)
	if err != nil {
		t.Fatal(err)
	}
	// The gate SaveSnapshot takes for the whole of its cut.
	if err := acquireVMOperation(t.Context(), v); err != nil {
		t.Fatal(err)
	}
	defer releaseVMOperation(v)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := e.apply(t, ctx, &nodev1.ApplyEnvironmentRequest{OpenIngress: true}); err != nil {
		t.Fatalf("the open did not finish while the gate was held: %v", err)
	}
	if e.vm(t).GetIngressHeld() {
		t.Error("not opened")
	}
}

// TestEnvironmentLateOpenDoesNotOpenTheNextBoot: an ApplyEnvironment whose
// guest call succeeded, and whose VM then stopped and started again (or
// reset) before it opened the ingress, must not open the new boot. The
// session ends at the stop or the reset; the check under the lock refuses
// the open and answers FAILED_PRECONDITION; the barrier keeps the release,
// the Setup and the machine reset behind the call.
func TestEnvironmentLateOpenDoesNotOpenTheNextBoot(t *testing.T) {
	for _, tt := range []struct {
		name  string
		then  func(t *testing.T, e *envTestVM)
		ready bool // the VM is READY again at the end
	}{
		{"stop", func(t *testing.T, e *envTestVM) { e.stopVM(t) }, false},
		{"stop and start with hold_ingress", func(t *testing.T, e *envTestVM) {
			e.stopVM(t)
			e.startVM(t, true)
		}, true},
		{"reset", func(t *testing.T, e *envTestVM) {
			if _, err := e.h.mg.ResetVM(t.Context(), &nodev1.ResetVMRequest{SandboxId: e.id}); err != nil {
				t.Fatal(err)
			}
		}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e, _ := envTestSetup(t, true, true)
			opening := newEnvTestSeam(t)
			e.h.mg.beforeEnvOpen = func(*vm) { opening.stop() }
			applied := make(chan error, 1)
			go func() {
				_, err := e.apply(t, t.Context(), &nodev1.ApplyEnvironmentRequest{Revision: 2, OpenIngress: true, Env: map[string]string{"A": "1"}})
				applied <- err
			}()
			opening.wait(t, applied, "the apply")
			// The guest has answered; the call is about to open.
			after := make(chan struct{})
			go func() { defer close(after); tt.then(t, e) }()
			select {
			case <-after:
				t.Fatal("the stop or reset went past an ApplyEnvironment that has not finished: no barrier")
			case <-time.After(150 * time.Millisecond):
			}
			opening.release()
			if err := <-applied; status.Code(err) != codes.FailedPrecondition {
				t.Errorf("the late call: %v, want FAILED_PRECONDITION", err)
			}
			<-after
			if len(e.net.opens) != 0 {
				t.Errorf("a late call opened the ingress: %v", e.net.opens)
			}
			if !tt.ready {
				return
			}
			resetvmWaitState(t, e.h.mg, e.id, nodev1.VMState_VM_STATE_READY)
			if !e.vm(t).GetIngressHeld() {
				t.Error("the next boot is open")
			}
		})
	}
}

// TestEnvironmentSecretsStayOut: values of a request appear nowhere: not in
// the node's log at debug level, not in an error, not in a file under the
// data directory, after success, refusal, guest error and cancel. The scan is
// shown to find a planted value.
func TestEnvironmentSecretsStayOut(t *testing.T) {
	const planted = "planted-secret-value-7731"
	e, log := envTestSetup(t, true, true)
	req := func(rev uint64) *nodev1.ApplyEnvironmentRequest {
		return &nodev1.ApplyEnvironmentRequest{Revision: rev, OpenIngress: rev == 9,
			Env:   map[string]string{"TOKEN": planted},
			Files: []*nodev1.SecretFile{{Path: ".env", Contents: []byte(planted)}}, ScrubPaths: []string{planted}, Scrub: true}
	}
	var errs []error
	check := func(err error) {
		if err != nil {
			errs = append(errs, err)
		}
	}
	_, err := e.apply(t, t.Context(), req(1))
	check(err)
	g := e.guests.latest()
	// Refusal and guest errors that quote the value would be the guest's bug;
	// the node must not add it either.
	g.set(func(g *envTestGuest) { g.err = status.Error(codes.InvalidArgument, "bad request") })
	_, err = e.apply(t, t.Context(), req(2))
	check(err)
	g.set(func(g *envTestGuest) { g.err = status.Error(codes.Internal, "boom") })
	_, err = e.apply(t, t.Context(), req(3))
	check(err)
	g.set(func(g *envTestGuest) {
		g.err = nil
		g.hold, g.entered = make(chan struct{}), make(chan struct{}, 1)
	})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { _, err := e.apply(t, ctx, req(4)); done <- err }()
	<-g.entered
	cancel()
	check(<-done)
	g.set(func(g *envTestGuest) { g.hold = nil })
	_, err = e.apply(t, t.Context(), req(9))
	check(err)
	e.stopVM(t)

	hits := func(root string) []string { return envTestScan(t, root, planted) }
	if got := hits(e.h.dataDir); len(got) != 0 {
		t.Errorf("the secret is on the disk: %v", got)
	}
	if strings.Contains(log.String(), planted) {
		t.Error("the secret is in the node's log")
	}
	for _, err := range errs {
		if strings.Contains(err.Error(), planted) {
			t.Errorf("an error quotes the secret: %v", err)
		}
	}
	if !strings.Contains(log.String(), "environment") {
		t.Error("the log has no line about the calls: the scan looked at nothing")
	}

	// The scan finds what it looks for.
	probe := filepath.Join(e.h.dataDir, "probe.txt")
	if err := os.WriteFile(probe, []byte("x "+planted), 0o600); err != nil {
		t.Fatal(err)
	}
	if len(hits(e.h.dataDir)) != 1 {
		t.Error("the file scan did not find a planted value")
	}
	e.h.mg.log.Debug("probe", "value", planted)
	if !strings.Contains(log.String(), planted) {
		t.Error("the log scan did not find a planted value")
	}
}

// envTestScan returns the files below root that contain needle.
func envTestScan(t *testing.T, root, needle string) []string {
	t.Helper()
	var found []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() {
			return nil
		}
		if data, err := os.ReadFile(path); err == nil && bytes.Contains(data, []byte(needle)) {
			found = append(found, path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return found
}

// TestEnvironmentReadsDoNotWaitForARuleset: a ruleset of one sandbox that is
// slow (nft blocked) must not delay GetVM or ListVMs of another, nor the hold
// they report: IngressHeld reads a snapshot, not the network manager's lock.
func TestEnvironmentReadsDoNotWaitForARuleset(t *testing.T) {
	e := rawPortSetup(t, rawPortPool, harnessOptions{})
	b := e.create()
	hold, reached, release := rawPortGate(t)
	e.host.mu.Lock()
	e.host.holdNft = hold
	e.host.mu.Unlock()
	created := make(chan error, 1)
	go func() {
		_, err := e.h.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: ids.Sandbox(), HoldIngress: true,
			Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: defaultTestBaseGiB}})
		created <- err
	}()
	rawPortAwait(t, reached) // the network manager is inside nft for A
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		e.net.IngressHeld(b)
		if _, err := e.h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: b}); err != nil {
			t.Error(err)
		}
		if _, err := e.h.mg.ListVMs(t.Context(), &nodev1.ListVMsRequest{}); err != nil {
			t.Error(err)
		}
	}()
	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("IngressHeld, GetVM or ListVMs waited for another sandbox's ruleset")
	}
	release()
	if err := <-created; err != nil {
		t.Fatal(err)
	}
}

// TestEnvironmentResetIgnoresThePing: system_reset is asynchronous in QEMU, so
// the agent from before the reset can still answer the first Ping with its old
// revision; by contract it is 0 after a reset.
func TestEnvironmentResetIgnoresThePing(t *testing.T) {
	e, _ := envTestSetup(t, false, true)
	e.mustApply(t, envRequest(7))
	e.srv.mu.Lock()
	e.srv.onReset = func() {} // the old agent keeps answering: it says 7
	e.srv.mu.Unlock()
	if _, err := e.h.mg.ResetVM(t.Context(), &nodev1.ResetVMRequest{SandboxId: e.id}); err != nil {
		t.Fatal(err)
	}
	if got := e.guests.latest().revision(); got != 7 {
		t.Fatalf("the guest says %d: the test does not stage a Ping that answers 7", got)
	}
	e.wantRevision(t, 0, "after a reset whose first Ping still said 7")
}

// TestEnvironmentApplyOutlivesAbortedReset: an apply whose session ended (a
// reset was claimed, then aborted before it touched the guest) finishes over
// the session that replaced it on the same guest. Its outcome is recorded for
// the guest, not for the session that ended: a success shows up, an error
// zeroes, whichever of the rearm and the return comes first.
func TestEnvironmentApplyOutlivesAbortedReset(t *testing.T) {
	for _, tt := range []struct {
		name        string
		fail        bool
		rearmFirst  bool
		want        uint64
		wantApplied bool
	}{
		{"success, return first", false, false, 8, true},
		{"success, rearm first", false, true, 8, true},
		{"error, return first", true, false, 0, false},
		{"error, rearm first", true, true, 0, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e, _ := envTestSetup(t, false, true)
			e.mustApply(t, envRequest(5))
			g := e.guests.latest()
			if tt.fail {
				g.set(func(g *envTestGuest) { g.err, g.landed = status.Error(codes.Internal, "reply lost"), true })
			}
			inGuest := newEnvTestSeam(t)
			e.h.mg.afterGuestApply = func(*vm) { inGuest.stop() }
			applied := make(chan error, 1)
			go func() { _, err := e.apply(t, t.Context(), envRequest(8)); applied <- err }()
			inGuest.wait(t, applied, "the apply") // the guest has answered; nothing is recorded yet

			entered, proceed := make(chan struct{}), make(chan struct{})
			e.h.mg.beforeResetGate = func() { close(entered); <-proceed }
			ctx, cancel := context.WithCancel(t.Context())
			reset := make(chan error, 1)
			go func() {
				_, err := e.h.mg.ResetVM(ctx, &nodev1.ResetVMRequest{SandboxId: e.id})
				reset <- err
			}()
			<-entered // the reset is claimed: the session of the apply is over
			abort := func() {
				cancel()
				<-reset
				close(proceed)
				resetvmWaitState(t, e.h.mg, e.id, nodev1.VMState_VM_STATE_READY)
			}
			finishApply := func() {
				inGuest.release()
				err := <-applied
				if tt.fail && status.Code(err) != codes.Unavailable {
					t.Errorf("the failed apply of a session that ended: %v, want UNAVAILABLE", err)
				}
				if !tt.fail && err != nil {
					t.Errorf("the successful apply: %v", err)
				}
			}
			if tt.rearmFirst {
				abort()
				finishApply()
			} else {
				finishApply()
				abort()
			}
			e.wantRevision(t, tt.want, "after the aborted reset and the apply")
			if got := g.revision(); tt.wantApplied && got != 8 {
				t.Errorf("guest at %d", got)
			}
		})
	}
}

// envTestSeamWait bounds envTestSeam.wait.
const envTestSeamWait = 30 * time.Second

// envTestSeam stops the first call that reaches a Manager test seam until the
// test has taken it (wait) and lets it go (release); a later call passes. The
// stop is a blocking handoff, so the call cannot slip past a test that is
// not waiting yet, and it never outlives the test: once the test's context
// ends a stopped call goes on.
type envTestSeam struct {
	ctx    context.Context
	taken  atomic.Bool
	at     chan struct{}
	resume chan struct{}
}

func newEnvTestSeam(t *testing.T) *envTestSeam {
	return &envTestSeam{ctx: t.Context(), at: make(chan struct{}), resume: make(chan struct{})}
}

// stop is the seam's body.
func (s *envTestSeam) stop() {
	if !s.taken.CompareAndSwap(false, true) {
		return
	}
	select {
	case s.at <- struct{}{}:
	case <-s.ctx.Done():
		return
	}
	select {
	case <-s.resume:
	case <-s.ctx.Done():
	}
}

// wait returns once the first call is stopped in the seam. It fails the test
// with the call's result when the call returned (done) without reaching the
// seam, and after envTestSeamWait.
func (s *envTestSeam) wait(t *testing.T, done <-chan error, what string) {
	t.Helper()
	select {
	case <-s.at:
	case err := <-done:
		t.Fatalf("%s returned without reaching the seam: %v", what, err)
	case <-time.After(envTestSeamWait):
		t.Fatalf("%s did not reach the seam within %v", what, envTestSeamWait)
	}
}

// release lets the stopped call go on.
func (s *envTestSeam) release() { close(s.resume) }

// envTestClient is a guest connection that only has an identity.
type envTestClient struct{ guestv1.GuestClient }

// TestRecordEnvRevisionIgnoresAReplacedConnection: a call that was made on a
// guest connection which was replaced since (the machine was reset, so the
// guest has lost its environment) records nothing: neither the live session's
// revision nor the one kept for the next session. A call on the connection
// that is still the VM's records, in the live session or, without one, for
// the next.
func TestRecordEnvRevisionIgnoresAReplacedConnection(t *testing.T) {
	old, current := &envTestClient{}, &envTestClient{}
	for _, tt := range []struct {
		name     string
		live     bool // the VM has a ready session
		caller   guestv1.GuestClient
		wantRev  uint64 // the live session's revision afterwards
		wantKept uint64 // envKept afterwards
	}{
		{"replaced connection, live session", true, old, 3, 4},
		{"replaced connection, no session", false, old, 3, 4},
		{"current connection, live session", true, current, 9, 4},
		{"current connection, no session", false, current, 3, 9},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := &readySession{envRev: 3}
			v := &vm{client: current, envKept: 4}
			if tt.live {
				v.session = s
			}
			v.recordEnvRevision(tt.caller, 9)
			if s.envRev != tt.wantRev && tt.live {
				t.Errorf("the live session's revision is %d, want %d", s.envRev, tt.wantRev)
			}
			if v.envKept != tt.wantKept {
				t.Errorf("the kept revision is %d, want %d", v.envKept, tt.wantKept)
			}
			if !tt.live && s.envRev != 3 {
				t.Errorf("a session that is not the VM's changed to %d", s.envRev)
			}
		})
	}
}

// A start must never end with the ingress held for good: whatever the guest
// does to an ApplyEnvironment, a revision 0 call with open_ingress still opens.

// TestEnvironmentOpensAfterFailingApplies: the guest fails every apply with
// INTERNAL (a full disk, say), with and without open_ingress; revision 0
// opens all the same, and does not need the guest.
func TestEnvironmentOpensAfterFailingApplies(t *testing.T) {
	e, _ := envTestSetup(t, true, true)
	e.guests.latest().set(func(g *envTestGuest) { g.err = status.Error(codes.Internal, "write failed") })
	for i, open := range []bool{false, true, true} {
		_, err := e.apply(t, t.Context(), &nodev1.ApplyEnvironmentRequest{Revision: uint64(i + 1), OpenIngress: open, Env: map[string]string{"A": "1"}})
		resetvmWantCode(t, err, codes.Internal)
		if !e.vm(t).GetIngressHeld() {
			t.Fatalf("a failed apply (try %d) opened the ingress", i+1)
		}
	}
	e.mustApply(t, &nodev1.ApplyEnvironmentRequest{OpenIngress: true})
	if e.vm(t).GetIngressHeld() {
		t.Error("revision 0 did not open after the failed applies")
	}
	if len(e.net.opens) != 1 {
		t.Errorf("the network was opened %d times, want 1", len(e.net.opens))
	}
}

// TestEnvironmentOpensAfterAHungApply: the guest hangs in an apply (and in the
// Ping that follows it), the caller gives up; a revision 0 call made right
// after waits for the call that is ending, at most the bound of its re-Ping,
// and opens.
func TestEnvironmentOpensAfterAHungApply(t *testing.T) {
	e, _ := envTestSetup(t, true, true)
	g := e.guests.latest()
	g.set(func(g *envTestGuest) {
		g.hold, g.entered = make(chan struct{}), make(chan struct{}, 1)
		g.pingHang = true
	})
	ctx, cancel := context.WithCancel(t.Context())
	applied := make(chan error, 1)
	go func() {
		_, err := e.apply(t, ctx, &nodev1.ApplyEnvironmentRequest{Revision: 3, OpenIngress: true, Env: map[string]string{"A": "1"}})
		applied <- err
	}()
	<-g.entered
	cancel()
	begin := time.Now()
	openCtx, openCancel := context.WithTimeout(t.Context(), envRecheckTimeout+5*time.Second)
	defer openCancel()
	if _, err := e.apply(t, openCtx, &nodev1.ApplyEnvironmentRequest{OpenIngress: true}); err != nil {
		t.Fatalf("revision 0 after the hung apply: %v", err)
	}
	if took := time.Since(begin); took > envRecheckTimeout+3*time.Second {
		t.Errorf("the open took %v, want about the bound of the re-Ping (%v)", took, envRecheckTimeout)
	}
	if e.vm(t).GetIngressHeld() {
		t.Error("not opened")
	}
	if err := <-applied; err == nil {
		t.Error("the cancelled apply succeeded")
	}
}

// TestEnvironmentGuestDiesDuringAnApply: the guest dies under an apply (QEMU
// exits): the call ends UNAVAILABLE, and the next start with a hold can be
// opened again.
func TestEnvironmentGuestDiesDuringAnApply(t *testing.T) {
	e, _ := envTestSetup(t, true, true)
	g := e.guests.latest()
	g.set(func(g *envTestGuest) {
		g.hold, g.entered = make(chan struct{}), make(chan struct{}, 1)
		g.pingHang = true
	})
	applied := make(chan error, 1)
	go func() {
		_, err := e.apply(t, t.Context(), &nodev1.ApplyEnvironmentRequest{Revision: 4, OpenIngress: true, Env: map[string]string{"A": "1"}})
		applied <- err
	}()
	<-g.entered
	e.proc.exit(errors.New("qemu: killed"))
	// The fake QEMU has no reaper: close its QMP client so the event drain ends.
	if err := e.wrapped.Close(); err != nil {
		t.Fatalf("close the exited process: %v", err)
	}
	select {
	case err := <-applied:
		if status.Code(err) != codes.Unavailable {
			t.Errorf("an apply under a dying guest: %v, want UNAVAILABLE", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the apply did not end with its guest")
	}
	resetvmWaitState(t, e.h.mg, e.id, nodev1.VMState_VM_STATE_FAILED)
	if len(e.net.opens) != 0 {
		t.Errorf("a dying guest's apply opened the ingress: %v", e.net.opens)
	}
	e.stopVM(t)
	e.startVM(t, true)
	if !e.vm(t).GetIngressHeld() {
		t.Fatal("the start with hold_ingress is not held")
	}
	e.mustApply(t, &nodev1.ApplyEnvironmentRequest{OpenIngress: true})
	if e.vm(t).GetIngressHeld() {
		t.Error("the new start could not be opened")
	}
	e.stopVM(t)
}

// An ApplyEnvironment that waited must never act on a later start: it took
// its session on arrival and is checked again after the wait and right before
// the open.

// TestEnvironmentWaitedCallDoesNotActOnALaterStart: a call waits behind
// another one for the same VM, the VM stops and starts again with
// hold_ingress, the call goes on: FAILED_PRECONDITION, the new start is
// still held and its guest saw no apply, for revision 0 and above 0.
func TestEnvironmentWaitedCallDoesNotActOnALaterStart(t *testing.T) {
	for _, tt := range []struct {
		name string
		req  *nodev1.ApplyEnvironmentRequest
	}{
		{"revision 0", &nodev1.ApplyEnvironmentRequest{OpenIngress: true}},
		{"revision above 0", &nodev1.ApplyEnvironmentRequest{Revision: 7, OpenIngress: true, Env: map[string]string{"A": "1"}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e, _ := envTestSetup(t, true, true)
			g := e.guests.latest()
			g.set(func(g *envTestGuest) { g.hold, g.entered = make(chan struct{}), make(chan struct{}, 1) })
			first := make(chan error, 1)
			go func() { _, err := e.apply(t, t.Context(), envRequest(3)); first <- err }()
			<-g.entered
			waiter := make(chan error, 1)
			go func() { _, err := e.apply(t, t.Context(), tt.req); waiter <- err }()
			// The waiter has its session and waits for the lock.
			time.Sleep(150 * time.Millisecond)
			e.stopVM(t)
			e.startVM(t, true)
			resetvmWantCode(t, <-waiter, codes.FailedPrecondition)
			<-first
			if !e.vm(t).GetIngressHeld() {
				t.Error("the call that waited opened the new start")
			}
			if len(e.net.opens) != 0 {
				t.Errorf("the network was opened: %v", e.net.opens)
			}
			next := e.guests.latest()
			next.mu.Lock()
			calls := len(next.calls)
			next.mu.Unlock()
			if next == g || calls != 0 {
				t.Errorf("the guest of the new start saw %d applies (same guest %v)", calls, next == g)
			}
		})
	}
}

// TestEnvironmentDeadCallDoesNotOpen: a call whose context has ended opens
// nothing and does not reach the guest, whether it ended while the call
// waited (the lock may come free at the very moment the deadline passes) or
// right before the open, with and without tap networking.
func TestEnvironmentDeadCallDoesNotOpen(t *testing.T) {
	for _, withNet := range []bool{true, false} {
		for _, tt := range []struct {
			name      string
			req       *nodev1.ApplyEnvironmentRequest
			atTheOpen bool // the context ends right before the open, not before the call
		}{
			{"revision 0, ended before", &nodev1.ApplyEnvironmentRequest{OpenIngress: true}, false},
			{"revision above 0, ended before", &nodev1.ApplyEnvironmentRequest{Revision: 7, OpenIngress: true, Env: map[string]string{"A": "1"}}, false},
			{"revision 0, ended at the open", &nodev1.ApplyEnvironmentRequest{OpenIngress: true}, true},
			{"revision above 0, ended at the open", &nodev1.ApplyEnvironmentRequest{Revision: 7, OpenIngress: true, Env: map[string]string{"A": "1"}}, true},
		} {
			t.Run(fmt.Sprintf("net %v, %s", withNet, tt.name), func(t *testing.T) {
				e, _ := envTestSetup(t, true, withNet)
				// Repeated, because a lock that is free and a context that has
				// ended are both ready to a select, which takes either.
				for range 40 {
					ctx, cancel := context.WithCancel(t.Context())
					if tt.atTheOpen {
						e.h.mg.beforeEnvOpen = func(*vm) { cancel() }
					} else {
						cancel()
					}
					req := &nodev1.ApplyEnvironmentRequest{OpenIngress: tt.req.OpenIngress, Revision: tt.req.Revision, Env: tt.req.Env}
					_, err := e.apply(t, ctx, req)
					cancel()
					if status.Code(err) != codes.Canceled {
						t.Fatalf("a call whose context ended: %v, want CANCELED", err)
					}
					if !e.vm(t).GetIngressHeld() {
						t.Fatal("a call whose context ended opened the ingress")
					}
					if e.net != nil && len(e.net.opens) != 0 {
						t.Fatalf("the network was opened: %v", e.net.opens)
					}
					if !tt.atTheOpen {
						if n := len(e.guests.latest().calls); n != 0 {
							t.Fatalf("a call whose context had ended reached the guest %d times", n)
						}
					}
				}
			})
		}
	}
}
