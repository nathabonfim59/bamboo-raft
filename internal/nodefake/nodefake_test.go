package nodefake_test

import (
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// serveFake serves fake on a loopback port and returns a client.
func serveFake(t *testing.T, fake *nodefake.Node) nodev1.NodeClient {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	fake.Register(srv)
	go srv.Serve(ln)
	t.Cleanup(srv.Stop)

	cc, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cc.Close() })
	return nodev1.NewNodeClient(cc)
}

func TestConformance(t *testing.T) {
	fake := nodefake.New("fake-1", t.TempDir())
	fake.BootDelay = 300 * time.Millisecond // a real window for the DeleteVM fence cases
	fake.LazyRestore, fake.HydrateDuration = true, 300*time.Millisecond
	nodetest.Run(t, serveFake(t, fake), nodetest.FakeHooks(fake, nodetest.Options{
		Phase1: nodetest.AllPhase1,
		Phase2: nodetest.Phase2{Snapshots: true, Reset: true, Lazy: true, Store: fake.Store},
		Phase3: nodetest.AllPhase3,
		Phase4: nodetest.AllPhase4,
		Phase5: nodetest.AllPhase5,
		Phase7: nodetest.AllPhase7(),
	}))
}

// TestConformanceOldDesktopViews runs the suite against a fake that behaves as
// a node predating EnsureDesktopRequest.view: desktop_views is false, the
// DesktopView rows skip and the old-node row checks the fallback.
func TestConformanceOldDesktopViews(t *testing.T) {
	fake := nodefake.New("fake-old", t.TempDir())
	fake.OldDesktopViews = true
	nodetest.Run(t, serveFake(t, fake), nodetest.FakeHooks(fake, nodetest.Options{
		Phase3: nodetest.Phase3{Desktop: true},
		Phase6: nodetest.Phase6{OldDesktopViews: true},
	}))
}

// TestConformanceOldSSHIngress runs the suite against a fake that behaves as
// a Phase 7 node predating SetSSHIngress: the SSHIngress group skips and the
// old-node row checks UNIMPLEMENTED.
func TestConformanceOldSSHIngress(t *testing.T) {
	fake := nodefake.New("fake-old-ingress", t.TempDir())
	fake.DisableSSHIngress = true
	nodetest.Run(t, serveFake(t, fake), nodetest.FakeHooks(fake, nodetest.Options{}))
}

// TestDesktopViewInfo checks what Info says about views in both modes.
func TestDesktopViewInfo(t *testing.T) {
	for _, old := range []bool{false, true} {
		fake := nodefake.New("fake-info", t.TempDir())
		fake.OldDesktopViews = old
		info, err := fake.Info(t.Context(), &nodev1.InfoRequest{})
		if err != nil {
			t.Fatal(err)
		}
		if info.DesktopViews == old {
			t.Errorf("old node = %v: Info.desktop_views = %v", old, info.DesktopViews)
		}
	}
}

// TestFence checks the self-fence hook: running VMs stop with fenced_at set
// and keep their files; StartVM clears the mark.
func TestFence(t *testing.T) {
	fake := nodefake.New("fake-fence", t.TempDir())
	fake.SelfFenceSeconds = 45
	ctx := t.Context()
	vm, err := fake.CreateVM(ctx, &nodev1.CreateVMRequest{SandboxId: "bx_fence001"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fake.CreateVM(ctx, &nodev1.CreateVMRequest{SandboxId: "bx_fence002"}); err != nil {
		t.Fatal(err)
	}
	if _, err := fake.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: "bx_fence002"}); err != nil {
		t.Fatal(err)
	}
	fake.Fence()
	got, err := fake.GetVM(ctx, &nodev1.GetVMRequest{SandboxId: vm.SandboxId})
	if err != nil {
		t.Fatal(err)
	}
	if got.State != nodev1.VMState_VM_STATE_STOPPED || got.FencedAtUnixMs == 0 {
		t.Fatalf("after Fence: state %s fenced_at %d; want STOPPED and set", got.State, got.FencedAtUnixMs)
	}
	if other, _ := fake.GetVM(ctx, &nodev1.GetVMRequest{SandboxId: "bx_fence002"}); other.FencedAtUnixMs != 0 {
		t.Errorf("an already STOPPED VM got fenced_at %d", other.FencedAtUnixMs)
	}
	info, err := fake.Info(ctx, &nodev1.InfoRequest{})
	if err != nil || info.SelfFenceSeconds != 45 {
		t.Errorf("Info self_fence_seconds = %d, %v; want 45", info.GetSelfFenceSeconds(), err)
	}
	started, err := fake.StartVM(ctx, &nodev1.StartVMRequest{SandboxId: vm.SandboxId})
	if err != nil {
		t.Fatal(err)
	}
	if started.State != nodev1.VMState_VM_STATE_READY || started.FencedAtUnixMs != 0 {
		t.Errorf("after StartVM: state %s fenced_at %d; want READY and cleared", started.State, started.FencedAtUnixMs)
	}
}

// TestGuestCallLimits checks the per-VM guest-call bounds of node.proto:
// 8 calls in flight, 10 delivered per second, and the per-call timeout.
func TestGuestCallLimits(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	fake := nodefake.New("fake-calls", t.TempDir())
	fake.GuestCallTimeout = 500 * time.Millisecond
	fake.Register(srv)
	go srv.Serve(ln)
	t.Cleanup(srv.Stop)
	cc, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cc.Close() })
	client := nodev1.NewNodeClient(cc)
	ctx := t.Context()
	vm, err := fake.CreateVM(ctx, &nodev1.CreateVMRequest{SandboxId: "bx_calls001"})
	if err != nil {
		t.Fatal(err)
	}
	id := vm.SandboxId

	// The server answers every call but those with body "hang".
	st, err := client.GuestCalls(ctx)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			call, err := st.Recv()
			if err != nil {
				return
			}
			if string(call.Body) != "hang" {
				st.Send(&nodev1.GuestCallResult{CallId: call.CallId, Status: 200})
			}
		}
	}()
	call := func(body string) error {
		_, err := fake.GuestCall(ctx, id, "GET", "/api/v1/sandboxes/self", []byte(body))
		return err
	}
	deadline := time.Now().Add(5 * time.Second)
	for status.Code(call("")) == codes.Unavailable { // the stream registers
		if time.Now().After(deadline) {
			t.Fatal("GuestCalls stream never registered")
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(1100 * time.Millisecond) // a fresh rate window

	// 8 hanging calls fill the in-flight slots; the 9th is refused, and
	// the 8 time out.
	var wg sync.WaitGroup
	errs := make(chan error, nodefake.MaxGuestCallsInFlight)
	for range nodefake.MaxGuestCallsInFlight {
		wg.Go(func() { errs <- call("hang") })
	}
	time.Sleep(100 * time.Millisecond)
	if err := call(""); status.Code(err) != codes.ResourceExhausted {
		t.Errorf("9th call in flight: %v, want RESOURCE_EXHAUSTED", err)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if status.Code(err) != codes.DeadlineExceeded {
			t.Errorf("hanging call: %v, want DEADLINE_EXCEEDED", err)
		}
	}

	// 10 calls per second are delivered, the 11th is refused.
	time.Sleep(1100 * time.Millisecond)
	for i := range nodefake.MaxGuestCallsPerSecond {
		if err := call(""); err != nil {
			t.Fatalf("call %d: %v", i+1, err)
		}
	}
	if err := call(""); status.Code(err) != codes.ResourceExhausted {
		t.Errorf("11th call in a second: %v, want RESOURCE_EXHAUSTED", err)
	}

	// A body over 1 MiB never leaves the VM.
	if _, err := fake.GuestCall(ctx, id, "POST", "/x", make([]byte, nodefake.MaxGuestCallBody+1)); status.Code(err) != codes.InvalidArgument {
		t.Errorf("oversize body: %v, want INVALID_ARGUMENT", err)
	}
}
