package lifecycle_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestRecoverLinkReplacedMidReset: the node connects again while its old link
// carries a ResetVM. The lost call says nothing about the reset, so the job
// tries again over the new link and no failure is recorded. Gated by
// BBRAFT_TEST_DATABASE_URL.
func TestRecoverLinkReplacedMidReset(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	fake := nodefake.New("node-a", t.TempDir())
	fake.VCPUs = 64
	fake.MemoryMiB = 256 << 10
	e.watch("node-a", fake)
	n := &recoverTestNode{Node: fake}
	connect := func(backoff time.Duration) {
		srv := grpc.NewServer(nodelink.ServerOptions()...)
		nodev1.RegisterNodeServer(srv, n)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = nodelink.Serve(ctx, nodelink.DialConfig{
				Addr: e.addr, NodeID: "node-a", Token: "node-token", Log: quiet(),
				MinBackoff: backoff, MaxBackoff: backoff,
			}, srv)
		}()
		t.Cleanup(func() { cancel(); <-done })
	}
	connect(time.Minute) // once replaced, it does not replace the new link
	waitCtx, waitCancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer waitCancel()
	old, err := e.hub.Wait(waitCtx, "node-a")
	if err != nil {
		t.Fatal(err)
	}
	own := e.owner(t)
	res := e.createSandbox(t, own, "node-a", 3)
	w := provisionReady(t, e, own, res)

	var attempts atomic.Int32
	n.setResetHook(func(ctx context.Context, req *nodev1.ResetVMRequest) (*nodev1.VM, error) {
		if attempts.Add(1) > 1 {
			return n.Node.ResetVM(ctx, req)
		}
		connect(10 * time.Millisecond)
		<-ctx.Done() // the old link is gone
		return nil, context.Cause(ctx)
	})
	if _, err := e.store.AcceptRecover(t.Context(), own, res.Sandbox.ID, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for e.jobStateFor(t, db.JobRecover, res.Sandbox.ID) != db.JobDone {
		if time.Now().After(deadline) {
			t.Fatalf("recover job did not finish: %s", e.jobStateFor(t, db.JobRecover, res.Sandbox.ID))
		}
		_, _ = w.ProcessNext(t.Context())
		time.Sleep(10 * time.Millisecond)
	}
	select {
	case <-old.Done():
	default:
		t.Error("the old link was not replaced")
	}
	if evs := recoverEventsOfType(t, e, own, res.Sandbox.ID, "recover.reset_failed"); len(evs) != 0 {
		t.Errorf("recover.reset_failed events = %d, want none for a lost link", len(evs))
	}
	if evs := recoverEventsOfType(t, e, own, res.Sandbox.ID, "recover.reset"); len(evs) != 1 {
		t.Errorf("recover.reset events = %d, want 1", len(evs))
	}
	if got := len(n.resetCalls()); got != 2 {
		t.Errorf("ResetVM calls = %d, want 2", got)
	}
}
