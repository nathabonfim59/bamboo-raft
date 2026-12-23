package nodelink_test

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestLostLinkIsUnavailable: calls and streams in flight, and calls made
// afterwards, end UNAVAILABLE however their link is lost, never with the
// CANCELED of the hub closing its client. A call that its caller cancelled
// stays CANCELED.
func TestLostLinkIsUnavailable(t *testing.T) {
	for _, tc := range []struct {
		name string
		lose func(t *testing.T, e env, l *nodelink.Link, stop func()) // nil: the caller cancels
		want codes.Code
	}{
		{"node gone", func(_ *testing.T, _ env, _ *nodelink.Link, stop func()) { stop() }, codes.Unavailable},
		{"closed", func(_ *testing.T, _ env, l *nodelink.Link, _ func()) { l.Close() }, codes.Unavailable},
		{"replaced", func(t *testing.T, e env, _ *nodelink.Link, _ func()) { startFake(t, e.addr, "node-a", "t") }, codes.Unavailable},
		{"caller cancels", nil, codes.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for range 10 {
				lostLinkRound(t, tc.lose, tc.want)
			}
		})
	}
}

func lostLinkRound(t *testing.T, lose func(*testing.T, env, *nodelink.Link, func()), want codes.Code) {
	e := startHub(t, tokenAuth("t"))
	fake := nodefake.New("node-a", t.TempDir())
	fake.BootDelay = 400 * time.Millisecond
	srv := grpc.NewServer(nodelink.ServerOptions()...)
	fake.Register(srv)
	nodeCtx, nodeCancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		// It does not dial again while the test looks at the lost link.
		nodelink.Serve(nodeCtx, nodelink.DialConfig{
			Addr: e.addr, NodeID: "node-a", Token: "t", Log: quiet(), MinBackoff: time.Minute, MaxBackoff: time.Minute,
		}, srv)
	}()
	stop := func() { nodeCancel(); <-done }
	defer stop()
	l := waitLink(t, e.hub, "node-a")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := l.Client.GuestCalls(ctx)
	if err != nil {
		t.Fatal(err)
	}
	boot, recv := make(chan error, 1), make(chan error, 1)
	go func() {
		_, err := l.Client.CreateVM(ctx, &nodev1.CreateVMRequest{SandboxId: ids.Sandbox()})
		boot <- err
	}()
	go func() {
		for {
			if _, err := stream.Recv(); err != nil {
				recv <- err
				return
			}
		}
	}()
	time.Sleep(20 * time.Millisecond) // both are under way
	if lose == nil {
		cancel()
	} else {
		lose(t, e, l, stop)
	}

	check := func(what string, err error) {
		t.Helper()
		if status.Code(err) != want {
			t.Errorf("%s = %v, want %s", what, err, want)
		}
	}
	check("a call in flight", <-boot)
	check("Recv", <-recv)
	// Send and Header may leave the status to Recv, but give no other one.
	if err := stream.Send(&nodev1.GuestCallResult{}); !errors.Is(err, io.EOF) {
		check("Send", err)
	}
	if _, err := stream.Header(); err != nil {
		check("Header", err)
	}
	if lose != nil {
		<-l.Done()
	}
	_, err = l.Client.GetVM(ctx, &nodev1.GetVMRequest{SandboxId: ids.Sandbox()})
	check("a later call", err)
	_, err = l.Client.GuestCalls(ctx)
	check("a later stream", err)
}
