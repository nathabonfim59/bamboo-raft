package lifecycle_test

// Real-Postgres + nodelink + nodegateway + nodefake test of raw ports across
// a sandbox's life: opened through the API, published by the boot job,
// forgotten by a stop and published again by the resume. Gated by
// BBRAFT_TEST_DATABASE_URL.

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// rawPortCountingNode is a fake node that counts PublishPort calls.
type rawPortCountingNode struct {
	*nodefake.Node
	publishes atomic.Int64
}

func (n *rawPortCountingNode) PublishPort(ctx context.Context, req *nodev1.PublishPortRequest) (*nodev1.PublishedPort, error) {
	n.publishes.Add(1)
	return n.Node.PublishPort(ctx, req)
}

func rawPortStartNode(t *testing.T, e *lifecycleEnv, id string) *rawPortCountingNode {
	t.Helper()
	n := &rawPortCountingNode{Node: nodefake.New(id, t.TempDir())}
	e.watch(id, n.Node)
	srv := grpc.NewServer(nodelink.ServerOptions()...)
	nodev1.RegisterNodeServer(srv, n)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = nodelink.Serve(ctx, nodelink.DialConfig{
			Addr: e.addr, NodeID: id, Token: "node-token", Log: quiet(),
			MinBackoff: 10 * time.Millisecond, MaxBackoff: 50 * time.Millisecond,
		}, srv)
		close(done)
	}()
	t.Cleanup(func() { cancel(); <-done })
	waitCtx, waitCancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer waitCancel()
	if _, err := e.hub.Wait(waitCtx, id); err != nil {
		t.Fatalf("node %s did not connect: %v", id, err)
	}
	return n
}

// rawPortAPI serves one raw port request as own and decodes a 200 into out.
func rawPortAPI(t *testing.T, mux *http.ServeMux, own uuid.UUID, method, target, body string, out any) {
	t.Helper()
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	req = req.WithContext(auth.WithIdentity(req.Context(), auth.Identity{Owner: own.String()}))
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("%s %s: %d %s", method, target, rec.Code, rec.Body)
	}
	if out != nil {
		if err := json.Unmarshal(rec.Body.Bytes(), out); err != nil {
			t.Fatalf("%s %s: decode: %v", method, target, err)
		}
	}
}

func TestRawPortsFollowTheSandboxLifecycle(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	if _, err := e.store.Pool().Exec(t.Context(),
		`UPDATE nodes SET features = $1 WHERE id = 'node-a'`, []string{db.FeatureRawPorts}); err != nil {
		t.Fatal(err)
	}
	n := rawPortStartNode(t, e, "node-a")
	own := e.owner(t)
	res := e.createSandbox(t, own, "node-a", 3)

	handlers, err := api.NewRawPortHandlers(api.RawPortOptions{
		Store: e.store,
		Clients: func(nodeID string) (nodev1.NodeClient, func() error, error) {
			c, err := e.factory.Dial(nodeID)
			if err != nil {
				return nil, nil, err
			}
			return c, c.Close, nil
		},
		Logger: quiet(),
	})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	api.RegisterRawPorts(mux, handlers)
	base := "/api/bbraft/sandboxes/" + res.Sandbox.ID + "/ports"

	open := func(body string) api.RawPort {
		t.Helper()
		var out api.RawPortResponse
		rawPortAPI(t, mux, own, http.MethodPost, base, body, &out)
		return out.Port
	}
	// wantListed checks every port's publication and the node's own view.
	wantListed := func(stage string, ports int, published bool) {
		t.Helper()
		var out api.RawPortListResponse
		rawPortAPI(t, mux, own, http.MethodGet, base, "", &out)
		if len(out.Ports) != ports {
			t.Fatalf("%s: listed %d ports, want %d", stage, len(out.Ports), ports)
		}
		for _, p := range out.Ports {
			if p.Published != published || (published && (p.Host == nil || *p.Host != nodefake.IngressHost || p.HostPort == nil)) {
				t.Fatalf("%s: port %d published=%t, want %t", stage, p.Port, p.Published, published)
			}
		}
	}
	nodePublications := func() int {
		t.Helper()
		vm, err := n.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: res.Sandbox.ID})
		if err != nil {
			t.Fatalf("GetVM: %v", err)
		}
		return len(vm.GetPublishedPorts())
	}

	// Opened before the first boot: stored only, then published by it.
	if p := open(`{"port":5432}`); p.Published {
		t.Fatalf("published before the boot: %+v", p)
	}
	w := provisionReady(t, e, own, res)
	wantListed("after the first boot", 1, true)
	if got := n.publishes.Load(); got != 1 {
		t.Fatalf("publish calls after the first boot: %d, want 1", got)
	}

	// Opened while ready: published by the request.
	if p := open(`{"port":53,"protocol":"udp"}`); !p.Published {
		t.Fatalf("not published on a ready sandbox: %+v", p)
	}
	if got := n.publishes.Load(); got != 2 {
		t.Fatalf("publish calls after POST: %d, want 2", got)
	}

	stopThroughWorker(t, e, own, res, w)
	wantListed("after the stop", 2, false)

	if _, err := e.store.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: own, SandboxID: res.Sandbox.ID}); err != nil {
		t.Fatalf("accept resume: %v", err)
	}
	if !mustProcess(t, w) {
		t.Fatal("resume job was not claimed")
	}
	wantListed("after the resume", 2, true)
	if got := n.publishes.Load(); got != 4 {
		t.Fatalf("publish calls after the resume: %d, want 4", got)
	}
	if got := nodePublications(); got != 2 {
		t.Fatalf("node publications after the resume: %d, want 2", got)
	}

	for _, target := range []string{"/tcp/5432", "/udp/53", "/udp/53"} {
		rawPortAPI(t, mux, own, http.MethodDelete, base+target, "", nil)
	}
	wantListed("after closing", 0, false)
	if got := nodePublications(); got != 0 {
		t.Fatalf("node publications after closing: %d, want 0", got)
	}
}
