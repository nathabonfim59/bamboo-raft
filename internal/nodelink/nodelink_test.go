package nodelink_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func tokenAuth(want string) nodelink.Authenticator {
	return func(_ context.Context, h nodelink.Hello) error {
		if h.Token != want {
			return errors.New("bad token")
		}
		return nil
	}
}

type env struct {
	hub  *nodelink.Hub
	addr string
}

func startHub(t *testing.T, auth nodelink.Authenticator) env {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	hub := nodelink.NewHub(auth, quiet())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { hub.Serve(ctx, ln); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return env{hub: hub, addr: ln.Addr().String()}
}

func startNode(t *testing.T, addr, id, token string) context.CancelFunc {
	t.Helper()
	_, stop := startFake(t, addr, id, token)
	return stop
}

// startFake is startNode that also returns the fake node.
func startFake(t *testing.T, addr, id, token string) (*nodefake.Node, context.CancelFunc) {
	t.Helper()
	srv := grpc.NewServer(nodelink.ServerOptions()...)
	fake := nodefake.New(id, t.TempDir())
	fake.BootDelay = 200 * time.Millisecond
	fake.Register(srv)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		nodelink.Serve(ctx, nodelink.DialConfig{
			Addr: addr, NodeID: id, Token: token, Log: quiet(),
			MinBackoff: 20 * time.Millisecond, MaxBackoff: 100 * time.Millisecond,
		}, srv)
		close(done)
	}()
	stop := func() { cancel(); <-done }
	t.Cleanup(stop)
	return fake, stop
}

func waitLink(t *testing.T, hub *nodelink.Hub, id string) *nodelink.Link {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	l, err := hub.Wait(ctx, id)
	if err != nil {
		t.Fatalf("node %s never connected: %v", id, err)
	}
	return l
}

func TestConformanceOverLink(t *testing.T) {
	e := startHub(t, tokenAuth("s3cret"))
	fake, _ := startFake(t, e.addr, "node-a", "s3cret")
	l := waitLink(t, e.hub, "node-a")
	nodetest.Run(t, l.Client, nodetest.FakeHooks(fake, nodetest.Options{Phase1: nodetest.AllPhase1, Phase3: nodetest.AllPhase3, Phase4: nodetest.AllPhase4, Phase5: nodetest.AllPhase5, Phase7: nodetest.AllPhase7()}))
}

func TestRefusedToken(t *testing.T) {
	e := startHub(t, tokenAuth("s3cret"))
	startNode(t, e.addr, "node-bad", "wrong")
	time.Sleep(300 * time.Millisecond)
	if _, ok := e.hub.Get("node-bad"); ok {
		t.Fatal("node with a wrong token got a link")
	}
}

func TestReconnect(t *testing.T) {
	e := startHub(t, tokenAuth("t"))
	startNode(t, e.addr, "node-r", "t")
	first := waitLink(t, e.hub, "node-r")
	if _, err := first.Client.Info(t.Context(), &nodev1.InfoRequest{}); err != nil {
		t.Fatal(err)
	}

	first.Close() // the server drops the connection
	select {
	case <-first.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("Done not closed after Close")
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		l, ok := e.hub.Get("node-r")
		if ok && l != first {
			info, err := l.Client.Info(t.Context(), &nodev1.InfoRequest{})
			if err != nil {
				t.Fatalf("Info over the new link: %v", err)
			}
			if info.NodeId != "node-r" {
				t.Fatalf("node id %q", info.NodeId)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("node did not reconnect")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if _, err := first.Client.Info(t.Context(), &nodev1.InfoRequest{}); err == nil {
		t.Fatal("old link still answers")
	}
}

func TestNodeStopRemovesLink(t *testing.T) {
	e := startHub(t, tokenAuth("t"))
	stop := startNode(t, e.addr, "node-s", "t")
	l := waitLink(t, e.hub, "node-s")
	stop()
	select {
	case <-l.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("link not done after the node stopped")
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, ok := e.hub.Get("node-s"); !ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("hub still lists a stopped node")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := e.hub.Links(); len(got) != 0 {
		t.Fatalf("links %v", got)
	}
}

func TestTwoNodes(t *testing.T) {
	e := startHub(t, tokenAuth("t"))
	startNode(t, e.addr, "n2", "t")
	startNode(t, e.addr, "n1", "t")
	waitLink(t, e.hub, "n1")
	waitLink(t, e.hub, "n2")
	links := e.hub.Links()
	if len(links) != 2 || links[0].NodeID != "n1" || links[1].NodeID != "n2" {
		t.Fatalf("links %v", links)
	}
	for _, l := range links {
		info, err := l.Client.Info(t.Context(), &nodev1.InfoRequest{})
		if err != nil || info.NodeId != l.NodeID {
			t.Fatalf("%s: %v %v", l.NodeID, info, err)
		}
	}
}

func TestChanges(t *testing.T) {
	e := startHub(t, tokenAuth("t"))
	ch := e.hub.Changes()
	if len(e.hub.Links()) != 0 {
		t.Fatal("links before any node")
	}
	stop := startNode(t, e.addr, "node-c", "t")
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("Changes not closed when a node connected")
	}
	if _, ok := e.hub.Get("node-c"); !ok {
		t.Fatal("changed fired before the link was visible")
	}
	ch = e.hub.Changes()
	select {
	case <-ch:
		t.Fatal("fresh Changes channel already closed")
	default:
	}
	stop()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("Changes not closed when the node disconnected")
	}
}

// TestLastContact checks DialConfig.LastContact: set when the link is
// accepted and moved forward by traffic from the server.
func TestLastContact(t *testing.T) {
	e := startHub(t, tokenAuth("t"))
	srv := grpc.NewServer(nodelink.ServerOptions()...)
	nodefake.New("node-lc", t.TempDir()).Register(srv)
	var last atomic.Int64
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	before := time.Now().UnixNano()
	go func() {
		nodelink.Serve(ctx, nodelink.DialConfig{
			Addr: e.addr, NodeID: "node-lc", Token: "t", Log: quiet(), LastContact: &last,
			MinBackoff: 20 * time.Millisecond, MaxBackoff: 100 * time.Millisecond,
		}, srv)
		close(done)
	}()
	t.Cleanup(func() { cancel(); <-done })

	l := waitLink(t, e.hub, "node-lc")
	// The hub has the link before the node has read the welcome and stored it.
	for deadline := time.Now().Add(5 * time.Second); last.Load() == 0 && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
	}
	connected := last.Load()
	if connected < before {
		t.Fatalf("LastContact %d after connecting, want >= %d", connected, before)
	}
	time.Sleep(20 * time.Millisecond)
	if _, err := l.Client.Info(t.Context(), &nodev1.InfoRequest{}); err != nil {
		t.Fatal(err)
	}
	afterRPC := last.Load()
	if afterRPC <= connected {
		t.Fatalf("LastContact did not move on an RPC: %d, then %d", connected, afterRPC)
	}

}
