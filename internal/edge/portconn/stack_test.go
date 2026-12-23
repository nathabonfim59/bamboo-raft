package portconn_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/nathabonfim59/bamboo-raft/internal/edge/portconn"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/server/nodegateway"
)

// The three ways a test reaches a node, as nodetest stacks them: the node's
// gRPC server directly, a nodelink link (the node dials a hub), and the
// internal gateway in front of the hub (what the edge uses).

const (
	portconnNodeSecret    = "portconn-node-secret"
	portconnGatewaySecret = "portconn-gateway-secret"
)

// portconnClients is Options.Clients for one started stack.
type portconnClients = func(nodeID string) (portconn.OpenPortClient, error)

// portconnStack starts node under nodeID behind one transport and returns
// the Options.Clients that reaches it. Everything stops on cleanup.
type portconnStack struct {
	name  string
	start func(tb testing.TB, node nodev1.NodeServer, nodeID string) portconnClients
}

var portconnStacks = []portconnStack{
	{"direct", portconnStartDirect},
	{"nodelink", portconnStartNodelink},
	{"gateway", portconnStartGateway},
}

func portconnQuiet() *slog.Logger { return slog.New(slog.DiscardHandler) }

// portconnStartDirect serves node on a loopback gRPC server.
func portconnStartDirect(tb testing.TB, node nodev1.NodeServer, _ string) portconnClients {
	tb.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatal(err)
	}
	srv := grpc.NewServer()
	nodev1.RegisterNodeServer(srv, node)
	done := make(chan struct{})
	go func() { srv.Serve(ln); close(done) }()
	tb.Cleanup(func() { srv.Stop(); <-done })
	cc, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { cc.Close() })
	client := nodev1.NewNodeClient(cc)
	return func(string) (portconn.OpenPortClient, error) { return client, nil }
}

// portconnStartHub runs a nodelink hub with node connected to it as nodeID
// and returns the hub. Serve contexts are Background-derived: t.Context()
// ends before cleanups run.
func portconnStartHub(tb testing.TB, node nodev1.NodeServer, nodeID string) *nodelink.Hub {
	tb.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatal(err)
	}
	hub := nodelink.NewHub(func(_ context.Context, h nodelink.Hello) error {
		if h.Token != portconnNodeSecret {
			return errors.New("bad node token")
		}
		return nil
	}, portconnQuiet())
	hctx, hcancel := context.WithCancel(context.Background())
	hdone := make(chan struct{})
	go func() { hub.Serve(hctx, ln); close(hdone) }()
	tb.Cleanup(func() { hcancel(); <-hdone })

	srv := grpc.NewServer(nodelink.ServerOptions()...)
	nodev1.RegisterNodeServer(srv, node)
	nctx, ncancel := context.WithCancel(context.Background())
	ndone := make(chan struct{})
	go func() {
		nodelink.Serve(nctx, nodelink.DialConfig{
			Addr: ln.Addr().String(), NodeID: nodeID, Token: portconnNodeSecret, Log: portconnQuiet(),
			MinBackoff: 20 * time.Millisecond, MaxBackoff: 100 * time.Millisecond,
		}, srv)
		close(ndone)
	}()
	tb.Cleanup(func() { ncancel(); <-ndone })

	wctx, wcancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer wcancel()
	if _, err := hub.Wait(wctx, nodeID); err != nil {
		tb.Fatalf("node %s never connected: %v", nodeID, err)
	}
	return hub
}

// portconnStartNodelink reaches node through its hub link.
func portconnStartNodelink(tb testing.TB, node nodev1.NodeServer, nodeID string) portconnClients {
	tb.Helper()
	hub := portconnStartHub(tb, node, nodeID)
	return func(id string) (portconn.OpenPortClient, error) {
		l, ok := hub.Get(id)
		if !ok {
			return nil, errors.New("node not connected")
		}
		return l.Client, nil
	}
}

// portconnStartGateway reaches node through the gateway in front of its
// hub, with one nodegateway client per Options.Clients call (the edge's
// wiring).
func portconnStartGateway(tb testing.TB, node nodev1.NodeServer, nodeID string) portconnClients {
	tb.Helper()
	hub := portconnStartHub(tb, node, nodeID)
	gw, err := nodegateway.New(hub, portconnGatewaySecret)
	if err != nil {
		tb.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { gw.Serve(ctx, ln); close(done) }()
	tb.Cleanup(func() { cancel(); <-done })
	factory := nodegateway.NewClientFactory(ln.Addr().String(), portconnGatewaySecret, nil)
	return func(id string) (portconn.OpenPortClient, error) {
		c, err := factory.Dial(id)
		if err != nil {
			return nil, err
		}
		return c, nil
	}
}

// portconnEnv is a fake node with one READY VM behind a stack, and a
// Dialer that reaches it.
type portconnEnv struct {
	fake   *nodefake.Node
	nodeID string
	vm     string
	dialer *portconn.Dialer
	// clients is the stack's Options.Clients, for more Dialers.
	clients portconnClients
	quit    chan struct{} // closed when the test ends
}

// portconnStart starts a fake node behind st with max port streams per VM
// (0: the fake's default), boots a VM and returns a Dialer for it. node,
// when not nil, wraps the fake (a stub overriding some RPCs).
func portconnStart(tb testing.TB, st portconnStack, maxStreams uint32, wrap func(*nodefake.Node) nodev1.NodeServer) *portconnEnv {
	tb.Helper()
	nodeID := "node-" + st.name
	fake := nodefake.New(nodeID, tb.TempDir())
	if maxStreams > 0 {
		fake.MaxPortStreams = maxStreams // before any server goroutine starts
	}
	var node nodev1.NodeServer = fake
	if wrap != nil {
		node = wrap(fake)
	}
	clients := st.start(tb, node, nodeID)
	d, err := portconn.New(portconn.Options{Clients: clients, Logger: portconnQuiet()})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { d.Close() })
	quit := make(chan struct{})
	tb.Cleanup(func() { close(quit) })
	return &portconnEnv{fake: fake, nodeID: nodeID, vm: portconnBoot(tb, fake), dialer: d, clients: clients, quit: quit}
}

// portconnBoot creates a READY VM on fake.
func portconnBoot(tb testing.TB, fake *nodefake.Node) string {
	tb.Helper()
	id := ids.Sandbox()
	vm, err := fake.CreateVM(context.Background(), &nodev1.CreateVMRequest{
		SandboxId: id, Resources: &nodev1.Resources{Vcpus: 1, MemoryMib: 512, DiskGib: 1},
	})
	if err != nil {
		tb.Fatalf("CreateVM: %v", err)
	}
	if vm.State != nodev1.VMState_VM_STATE_READY {
		tb.Fatalf("CreateVM: state %s", vm.State)
	}
	return id
}

// serve runs handle for every connection to the VM's guest port until the
// test ends.
func (e *portconnEnv) serve(tb testing.TB, port uint32, localhost bool, handle func(net.Conn)) {
	tb.Helper()
	ln, err := e.fake.ListenVM(e.vm, port, localhost)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				handle(c)
			}()
		}
	}()
}

// dial dials the VM's port with a bounded context; the conn closes on
// cleanup.
func (e *portconnEnv) dial(tb testing.TB, port uint32, localhost bool) net.Conn {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := e.dialer.DialPort(ctx, e.nodeID, e.vm, port, localhost)
	if err != nil {
		tb.Fatalf("DialPort(%s:%d, localhost=%v): %v", e.vm, port, localhost, err)
	}
	tb.Cleanup(func() { c.Close() })
	return c
}

// portconnEcho sends back what it reads until EOF, then closes.
func portconnEcho(c net.Conn) { io.Copy(c, c) }

// portconnHold reads and discards until the connection ends, never
// writing.
func portconnHold(c net.Conn) { io.Copy(io.Discard, c) }

// stall returns a handler that never reads nor writes until the test
// ends: writes toward it back up.
func (e *portconnEnv) stall() func(net.Conn) {
	return func(net.Conn) { <-e.quit }
}
