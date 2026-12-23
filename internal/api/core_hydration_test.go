package api

import (
	"context"
	"encoding/json/v2"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/server/nodegateway"
)

// hydrationTestClient overrides GetVM on an otherwise unused node client.
type hydrationTestClient struct {
	nodev1.NodeClient
	getVM func(context.Context, *nodev1.GetVMRequest, ...grpc.CallOption) (*nodev1.VM, error)
}

func (c *hydrationTestClient) GetVM(ctx context.Context, request *nodev1.GetVMRequest, opts ...grpc.CallOption) (*nodev1.VM, error) {
	return c.getVM(ctx, request, opts...)
}

// hydrationTestHandlers builds the core handlers with a node client factory.
func hydrationTestHandlers(t *testing.T, store CoreStore, clients NodeClientFactory) Handlers {
	t.Helper()
	handlers, err := NewCoreHandlers(CoreOptions{
		Store:     store,
		Admission: &coreFakeAdmission{},
		Now:       func() time.Time { return coreFixedNow },
		Clients:   clients,
	})
	if err != nil {
		t.Fatalf("NewCoreHandlers: %v", err)
	}
	return handlers
}

// hydrationTestFactory returns one fixed client and counts dials.
func hydrationTestFactory(client nodev1.NodeClient, dials *int) NodeClientFactory {
	return func(string) (nodev1.NodeClient, func() error, error) {
		*dials = *dials + 1
		return client, func() error { return nil }, nil
	}
}

func TestHydrationObjectPercent(t *testing.T) {
	tests := []struct {
		name        string
		done, total uint64
		want        int
	}{
		{"empty restore", 0, 0, 0},
		{"nothing copied", 0, 1024, 0},
		{"one quarter", 256, 1024, 25},
		{"almost done", 1023, 1024, 99},
		{"all done without the flag", 1024, 1024, 99},
		{"more than total", 2048, 1024, 99},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := hydrationObject(test.done, test.total)
			if got.Phase != HydrationPhaseHydrating {
				t.Errorf("phase = %q, want %q", got.Phase, HydrationPhaseHydrating)
			}
			if got.EntriesDone != test.done || got.EntriesTotal != test.total {
				t.Errorf("entries = %d/%d, want %d/%d", got.EntriesDone, got.EntriesTotal, test.done, test.total)
			}
			if got.Percent != test.want {
				t.Errorf("percent = %d, want %d", got.Percent, test.want)
			}
		})
	}
}

// TestGetSandboxHydrationProgress reads live chunk progress on the detail
// endpoint only.
func TestGetSandboxHydrationProgress(t *testing.T) {
	row := db.Sandbox{
		ID: "bx_23456789", OwnerID: coreTestOwner, State: db.StateReady,
		MachineType: "default", Name: "job", NodeID: new("node-a"),
		HydrationPending: true, CreatedAt: coreFixedNow,
	}
	store := &coreFakeStore{sandbox: func(context.Context, uuid.UUID, string) (db.Sandbox, error) {
		return row, nil
	}}
	dials := 0
	client := &hydrationTestClient{getVM: func(context.Context, *nodev1.GetVMRequest, ...grpc.CallOption) (*nodev1.VM, error) {
		return &nodev1.VM{
			SandboxId: row.ID,
			Hydration: &nodev1.Hydration{ChunksDone: 412, ChunksTotal: 1024},
		}, nil
	}}
	handlers := hydrationTestHandlers(t, store, hydrationTestFactory(client, &dials))

	request := coreTestRequest(http.MethodGet, PathSandbox, nil, coreTestOwner)
	request.SetPathValue(ParamSandboxID, row.ID)
	recorder := coreServe(handlers.GetSandbox, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", recorder.Code)
	}
	var response SandboxInfoResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode: %v", err)
	}
	sandbox := response.Sandbox
	if sandbox.Hydrated {
		t.Error("hydrated = true while the row says pending")
	}
	if sandbox.HydratedAt != nil {
		t.Errorf("hydratedAt = %v, want null", sandbox.HydratedAt)
	}
	if sandbox.Hydration == nil {
		t.Fatal("hydration is null")
	}
	if *sandbox.Hydration != (Hydration{Phase: HydrationPhaseHydrating, EntriesDone: 412, EntriesTotal: 1024, Percent: 40}) {
		t.Errorf("hydration = %+v", *sandbox.Hydration)
	}
	if dials != 1 {
		t.Errorf("node dials = %d, want 1", dials)
	}
}

// TestGetSandboxHydrationSlowNode bounds the live probe and still answers.
func TestGetSandboxHydrationSlowNode(t *testing.T) {
	row := db.Sandbox{
		ID: "bx_23456789", OwnerID: coreTestOwner, State: db.StateReady,
		MachineType: "default", Name: "job", NodeID: new("node-a"),
		HydrationPending: true, CreatedAt: coreFixedNow,
	}
	store := &coreFakeStore{sandbox: func(context.Context, uuid.UUID, string) (db.Sandbox, error) {
		return row, nil
	}}
	client := &hydrationTestClient{getVM: func(ctx context.Context, _ *nodev1.GetVMRequest, _ ...grpc.CallOption) (*nodev1.VM, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	dials := 0
	handlers := hydrationTestHandlers(t, store, hydrationTestFactory(client, &dials))

	request := coreTestRequest(http.MethodGet, PathSandbox, nil, coreTestOwner)
	request.SetPathValue(ParamSandboxID, row.ID)
	start := time.Now()
	recorder := coreServe(handlers.GetSandbox, request)
	elapsed := time.Since(start)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", recorder.Code)
	}
	if elapsed > hydrationProbeTimeout+time.Second {
		t.Errorf("GET took %s, want at most %s", elapsed, hydrationProbeTimeout+time.Second)
	}
	var response SandboxInfoResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if response.Sandbox.Hydration != nil {
		t.Errorf("hydration = %+v, want null after a timeout", *response.Sandbox.Hydration)
	}
	if response.Sandbox.Hydrated {
		t.Error("a timeout must not report hydrated")
	}
}

// TestGetSandboxHydrationNeverReportsHydrated proves the live read cannot turn
// hydrated true; only the watcher's durable row can.
func TestGetSandboxHydrationNeverReportsHydrated(t *testing.T) {
	row := db.Sandbox{
		ID: "bx_23456789", OwnerID: coreTestOwner, State: db.StateReady,
		MachineType: "default", Name: "job", NodeID: new("node-a"),
		HydrationPending: true, CreatedAt: coreFixedNow,
	}
	store := &coreFakeStore{sandbox: func(context.Context, uuid.UUID, string) (db.Sandbox, error) {
		return row, nil
	}}
	client := &hydrationTestClient{getVM: func(context.Context, *nodev1.GetVMRequest, ...grpc.CallOption) (*nodev1.VM, error) {
		return &nodev1.VM{
			SandboxId: row.ID,
			Hydration: &nodev1.Hydration{Hydrated: true, ChunksDone: 1024, ChunksTotal: 1024},
		}, nil
	}}
	dials := 0
	handlers := hydrationTestHandlers(t, store, hydrationTestFactory(client, &dials))

	request := coreTestRequest(http.MethodGet, PathSandbox, nil, coreTestOwner)
	request.SetPathValue(ParamSandboxID, row.ID)
	recorder := coreServe(handlers.GetSandbox, request)
	var response SandboxInfoResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if response.Sandbox.Hydrated {
		t.Error("a hydrated VM must not set hydrated before the watcher records it")
	}
	if response.Sandbox.Hydration != nil {
		t.Errorf("hydration = %+v, want null", *response.Sandbox.Hydration)
	}
}

// TestGetSandboxHydrationSkipsSettledRow proves a non-pending row never dials
// the node and reports the durable hydrated fields.
func TestGetSandboxHydrationSkipsSettledRow(t *testing.T) {
	hydratedAt := coreFixedNow.Add(-time.Minute)
	row := db.Sandbox{
		ID: "bx_23456789", OwnerID: coreTestOwner, State: db.StateReady,
		MachineType: "default", Name: "job", NodeID: new("node-a"),
		HydratedAt: &hydratedAt, CreatedAt: coreFixedNow,
	}
	store := &coreFakeStore{sandbox: func(context.Context, uuid.UUID, string) (db.Sandbox, error) {
		return row, nil
	}}
	dials := 0
	handlers := hydrationTestHandlers(t, store, func(string) (nodev1.NodeClient, func() error, error) {
		dials++
		t.Error("GET dialed a node for a hydrated sandbox")
		return nil, nil, nil
	})

	request := coreTestRequest(http.MethodGet, PathSandbox, nil, coreTestOwner)
	request.SetPathValue(ParamSandboxID, row.ID)
	recorder := coreServe(handlers.GetSandbox, request)
	var response SandboxInfoResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !response.Sandbox.Hydrated {
		t.Error("hydrated = false, want true")
	}
	if response.Sandbox.HydratedAt == nil || !response.Sandbox.HydratedAt.Equal(hydratedAt) {
		t.Errorf("hydratedAt = %v, want %v", response.Sandbox.HydratedAt, hydratedAt)
	}
	if response.Sandbox.Hydration != nil {
		t.Errorf("hydration = %+v, want null", *response.Sandbox.Hydration)
	}
	if dials != 0 {
		t.Errorf("node dials = %d, want 0", dials)
	}
}

// TestSandboxFromRowHydration covers the durable mapping, including a stale
// timestamp on a row that a new restore marked pending.
func TestSandboxFromRowHydration(t *testing.T) {
	at := coreFixedNow.Add(-time.Hour)
	tests := []struct {
		name     string
		row      db.Sandbox
		hydrated bool
		at       *time.Time
	}{
		{"never restored", db.Sandbox{}, true, nil},
		{"pending with stale time", db.Sandbox{HydrationPending: true, HydratedAt: &at}, false, nil},
		{"hydrated", db.Sandbox{HydratedAt: &at}, true, &at},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := sandboxFromRow(test.row)
			if got.Hydrated != test.hydrated {
				t.Errorf("hydrated = %t, want %t", got.Hydrated, test.hydrated)
			}
			if (got.HydratedAt == nil) != (test.at == nil) {
				t.Fatalf("hydratedAt = %v, want %v", got.HydratedAt, test.at)
			}
			if test.at != nil && !got.HydratedAt.Equal(*test.at) {
				t.Errorf("hydratedAt = %v, want %v", got.HydratedAt, test.at)
			}
			if got.Hydration != nil {
				t.Errorf("hydration = %+v, want null", *got.Hydration)
			}
		})
	}
}

// TestGetSandboxHydrationRealGatewayBound runs the live read through the real
// node gateway factory against a listener that accepts and then never answers.
// The dial itself is lazy (grpc.NewClient), and the gRPC handshake waits, so the
// whole read is bounded by one 1.5 s context.
func TestGetSandboxHydrationRealGatewayBound(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	var mu sync.Mutex
	var held []net.Conn
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			held = append(held, conn)
			mu.Unlock()
		}
	})
	t.Cleanup(func() {
		if err := listener.Close(); err != nil {
			t.Errorf("close listener: %v", err)
		}
		wg.Wait()
		mu.Lock()
		defer mu.Unlock()
		for _, conn := range held {
			if err := conn.Close(); err != nil {
				t.Errorf("close connection: %v", err)
			}
		}
	})

	gateway := nodegateway.NewClientFactory(listener.Addr().String(), "test-token", nil)
	clients := func(nodeID string) (nodev1.NodeClient, func() error, error) {
		client, err := gateway.Dial(nodeID)
		if err != nil {
			return nil, nil, err
		}
		return client, client.Close, nil
	}
	row := db.Sandbox{
		ID: "bx_23456789", OwnerID: coreTestOwner, State: db.StateReady,
		MachineType: "default", Name: "job", NodeID: new("node-a"),
		HydrationPending: true, CreatedAt: coreFixedNow,
	}
	store := &coreFakeStore{sandbox: func(context.Context, uuid.UUID, string) (db.Sandbox, error) {
		return row, nil
	}}
	handlers := hydrationTestHandlers(t, store, clients)

	request := coreTestRequest(http.MethodGet, PathSandbox, nil, coreTestOwner)
	request.SetPathValue(ParamSandboxID, row.ID)
	start := time.Now()
	recorder := coreServe(handlers.GetSandbox, request)
	elapsed := time.Since(start)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", recorder.Code)
	}
	if elapsed > hydrationProbeTimeout+time.Second {
		t.Errorf("GET took %s through an unresponsive gateway, want at most %s",
			elapsed, hydrationProbeTimeout+time.Second)
	}
	var response SandboxInfoResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if response.Sandbox.Hydration != nil {
		t.Errorf("hydration = %+v, want null from an unresponsive node", *response.Sandbox.Hydration)
	}
}
