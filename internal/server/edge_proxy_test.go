package server

import (
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/edge"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
	"github.com/nathabonfim59/bamboo-raft/internal/server/nodegateway"
)

// edgeTestEchoVM serves port of a fake node's VM with a service that echoes
// request bodies.
func edgeTestEchoVM(t *testing.T, node *nodefake.Node, sandboxID string, port uint32) {
	t.Helper()
	listener, err := node.ListenVM(sandboxID, port, false)
	if err != nil {
		t.Fatal(err)
	}
	service := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			_, _ = w.Write(body)
		}),
		ReadHeaderTimeout: httpReadHeaderTimeout,
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = service.Serve(listener)
	}()
	t.Cleanup(func() {
		_ = service.Close()
		<-done
	})
}

// edgeTestProxyCheck asks the edge at addr for the private host: refused
// without the token, and echoed back by the sandbox with its cookie.
func edgeTestProxyCheck(t *testing.T, addr, host, token string) {
	t.Helper()
	transport := &http.Transport{}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 20 * time.Second}
	const message = "through the gateway and the node link"
	post := func(cookie string) (int, string) {
		t.Helper()
		request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+addr+"/echo", strings.NewReader(message))
		if err != nil {
			t.Fatal(err)
		}
		request.Host = host
		if cookie != "" {
			request.Header.Set("Cookie", "__Host-bbraft_token="+cookie)
		}
		response, err := client.Do(request)
		if err != nil {
			t.Fatal("request to the edge failed")
		}
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		if err != nil {
			t.Fatalf("read the edge's answer: %v", err)
		}
		return response.StatusCode, string(body)
	}
	if status, _ := post(""); status != http.StatusUnauthorized {
		t.Errorf("without the token: status = %d, want 401", status)
	}
	// Twice: the second request reuses the connection into the sandbox.
	for range 2 {
		if status, body := post(token); status != http.StatusOK || body != message {
			t.Fatalf("with the cookie: got %d %q, want 200 %q", status, body, message)
		}
	}
}

// TestRunEdgeProxiesToSandbox runs nodehub, lifecycle, api and edge as
// separate Run instances, hosts a port of a sandbox through the API and reaches
// it through the edge. It needs BBRAFT_TEST_DATABASE_URL and skips without it.
func TestRunEdgeProxiesToSandbox(t *testing.T) {
	env := newRunEnv(t)
	listener := runTestListen(t)
	env.listeners.Edge = listener
	env.cfg.Edge = config.Edge{
		Domain:  "on.example.test",
		URLPort: 443,
		Listen:  listener.Addr().String(),
		TLSMode: config.EdgeTLSOff,
	}
	for _, role := range []config.Role{config.RoleNodeHub, config.RoleLifecycle, config.RoleAPI, config.RoleEdge} {
		env.start(config.Roles{role: true})
	}
	env.startNode(0)
	env.waitNodeFresh()
	env.waitAPI()
	id := env.createSandbox(`{}`)
	env.waitReady(id)
	subdomain := "edge-" + strings.TrimPrefix(id, "bx_") + "-x"
	patched := env.do(http.MethodPatch, "/api/v1/sandboxes/"+id, env.key, `{"subdomain":"`+subdomain+`"}`, nil)
	if patched.status != http.StatusOK {
		t.Fatalf("set subdomain: status = %d, want 200", patched.status)
	}
	hosted := env.do(http.MethodPost, "/api/v1/sandboxes/"+id+"/host", env.key, `{"port":3000}`, nil)
	if hosted.status != http.StatusOK {
		t.Fatalf("host: status = %d, want 200", hosted.status)
	}
	var body struct {
		URL string `json:"url"`
	}
	if err := json.Unmarshal(hosted.body, &body); err != nil {
		t.Fatal("host response does not decode")
	}
	host := subdomain + "-3000.on.example.test"
	token, ok := strings.CutPrefix(body.URL, "https://"+host+"/?_token=")
	if !ok || token == "" {
		t.Fatal("hosted URL has the wrong shape")
	}
	edgeTestEchoVM(t, env.node, id, 3000)

	edgeTestProxyCheck(t, listener.Addr().String(), host, token)
	if strings.Contains(env.logs.String(), token) {
		t.Error("the server log carries the port token")
	}
}

// edgeTestOneRoute is a route store with one port.
type edgeTestOneRoute struct {
	subdomain string
	port      int
	route     db.EdgeRoute
}

func (s edgeTestOneRoute) EdgeRoute(_ context.Context, subdomain string, port int) (db.EdgeRoute, error) {
	if subdomain != s.subdomain || port != s.port {
		return db.EdgeRoute{}, db.ErrNotFound
	}
	return s.route, nil
}

func (edgeTestOneRoute) EdgeDesktopRoute(context.Context, string) (db.EdgeRoute, error) {
	return db.EdgeRoute{}, db.ErrNotFound
}

func (edgeTestOneRoute) EdgeBrowserRoute(context.Context, string) (db.EdgeRoute, error) {
	return db.EdgeRoute{}, db.ErrNotFound
}

func (edgeTestOneRoute) EdgeOpenTicket(context.Context, string, []byte) (db.OpenTicket, error) {
	return db.OpenTicket{}, db.ErrNotFound
}

func (edgeTestOneRoute) EdgeViewAccess(context.Context, string, uuid.UUID, db.ViewKind, uint) (bool, error) {
	return false, nil
}

// TestServeEdgeProxiesThroughNodeLink is the data path of
// TestRunEdgeProxiesToSandbox without PostgreSQL: the edge with the role's own
// port dialer, the node gateway, a node link and a fake node.
func TestServeEdgeProxiesThroughNodeLink(t *testing.T) {
	const (
		nodeID       = "edge-test-node"
		gatewayToken = "edge-test-gateway-token"
		token        = "abcdefghijklmnopqrstuvwxyz234567"
	)
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})

	hub := nodelink.NewHub(func(context.Context, nodelink.Hello) error { return nil }, testLogger())
	gateway, err := nodegateway.New(hub, gatewayToken)
	if err != nil {
		t.Fatal(err)
	}
	nodeListener, gatewayListener := runTestListen(t), runTestListen(t)
	wg.Go(func() { _ = hub.Serve(ctx, nodeListener) })
	wg.Go(func() { _ = gateway.Serve(ctx, gatewayListener) })
	node := nodefake.New(nodeID, t.TempDir())
	nodeServer := grpc.NewServer(nodelink.ServerOptions()...)
	node.Register(nodeServer)
	wg.Go(func() {
		_ = nodelink.Serve(ctx, nodelink.DialConfig{
			Addr: nodeListener.Addr().String(), NodeID: nodeID, Token: "edge-test-node-token",
			Log: testLogger(), MinBackoff: 10 * time.Millisecond, MaxBackoff: 50 * time.Millisecond,
		}, nodeServer)
	})
	waitCtx, stopWaiting := context.WithTimeout(ctx, 10*time.Second)
	defer stopWaiting()
	if _, err := hub.Wait(waitCtx, nodeID); err != nil {
		t.Fatalf("the node never connected: %v", err)
	}
	id := ids.Sandbox()
	if _, err := node.CreateVM(ctx, &nodev1.CreateVMRequest{
		SandboxId: id, Resources: &nodev1.Resources{Vcpus: 1, MemoryMib: 512, DiskGib: 1},
	}); err != nil {
		t.Fatal(err)
	}
	edgeTestEchoVM(t, node, id, 3000)

	factory := nodegateway.NewClientFactory(gatewayListener.Addr().String(), gatewayToken, nil)
	ports, err := newEdgePortDialer(factory, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256([]byte(token))
	listener := runTestListen(t)
	cfg := &config.Config{Edge: config.Edge{Domain: "on.example.test", URLPort: 443, TLSMode: config.EdgeTLSOff}}
	edgeCtx, stopEdge := context.WithCancel(ctx)
	served := make(chan error, 1)
	go func() {
		served <- serveEdge(edgeCtx, cfg, slog.New(slog.DiscardHandler), Options{Listeners: Listeners{Edge: listener}},
			edge.Options{
				Routes: edgeTestOneRoute{"my-app", 3000, db.EdgeRoute{
					SandboxID: id, NodeID: new(nodeID), State: db.StateReady, TokenSHA256: hash[:],
				}},
				Dialer: ports,
			}, time.Second)
	}()
	t.Cleanup(func() {
		stopEdge()
		select {
		case err := <-served:
			if err != nil {
				t.Errorf("serveEdge = %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("serveEdge did not return")
		}
		if err := ports.Close(); err != nil {
			t.Errorf("close the port dialer: %v", err)
		}
	})

	edgeTestProxyCheck(t, listener.Addr().String(), "my-app-3000.on.example.test", token)
}
