package api_test

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"uuid"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// coreHydrationNode overrides GetVM on an otherwise unused node client.
type coreHydrationNode struct {
	nodev1.NodeClient
	getVM func(context.Context, *nodev1.GetVMRequest, ...grpc.CallOption) (*nodev1.VM, error)
}

func (c *coreHydrationNode) GetVM(ctx context.Context, request *nodev1.GetVMRequest, opts ...grpc.CallOption) (*nodev1.VM, error) {
	return c.getVM(ctx, request, opts...)
}

// coreHydrationHandlers builds the core handlers with a node client factory.
func coreHydrationHandlers(t *testing.T, store api.CoreStore, clients api.NodeClientFactory) api.Handlers {
	t.Helper()
	handlers, err := api.NewCoreHandlers(api.CoreOptions{
		Store:     store,
		Admission: coreCompatAdmission{},
		Clients:   clients,
		Now:       func() time.Time { return coreCompatTime },
	})
	if err != nil {
		t.Fatalf("NewCoreHandlers: %v", err)
	}
	return handlers
}

// coreHydrationStore serves one fixed sandbox row for get and list.
func coreHydrationStore(row db.Sandbox) *coreCompatStore {
	return &coreCompatStore{
		sandbox: func(_ context.Context, owner uuid.UUID, id string) (db.Sandbox, error) {
			if owner.String() != coreCompatOwner || id != row.ID {
				return db.Sandbox{}, db.ErrNotFound
			}
			return row, nil
		},
		list: func(context.Context, db.SandboxListQuery) ([]db.Sandbox, *db.PageCursor, error) {
			return []db.Sandbox{row}, nil, nil
		},
	}
}

// coreHydrationSandboxJSON decodes the one sandbox of an info or list body.
func coreHydrationSandboxJSON(t *testing.T, recorder *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var body map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if sandbox, ok := body["sandbox"].(map[string]any); ok {
		return sandbox
	}
	sandboxes, ok := body["sandboxes"].([]any)
	if !ok || len(sandboxes) != 1 {
		t.Fatalf("body has no single sandbox: %v", body)
	}
	sandbox, ok := sandboxes[0].(map[string]any)
	if !ok {
		t.Fatalf("sandbox = %v", sandboxes[0])
	}
	return sandbox
}

// TestCoreHydrationCompat validates a live restore object, a list with null,
// and a settled sandbox with hydratedAt, plus the negative schema check.
func TestCoreHydrationCompat(t *testing.T) {
	validators := coreCompatValidators(t)
	dials := 0
	clients := func(string) (nodev1.NodeClient, func() error, error) {
		dials++
		return &coreHydrationNode{getVM: func(context.Context, *nodev1.GetVMRequest, ...grpc.CallOption) (*nodev1.VM, error) {
			return &nodev1.VM{
				Hydration: &nodev1.Hydration{ChunksDone: 412, ChunksTotal: 1024},
			}, nil
		}}, func() error { return nil }, nil
	}

	stale := coreCompatTime.Add(-time.Hour)
	t.Run("get while hydrating", func(t *testing.T) {
		row := coreCompatSandbox()
		row.NodeID = new("node-a")
		row.HydrationPending = true
		row.HydratedAt = &stale // a pending row must still report null
		handlers := coreHydrationHandlers(t, coreHydrationStore(row), clients)

		request := coreCompatRequest(http.MethodGet, api.PathSandbox, "", coreCompatOwner)
		request.SetPathValue(api.ParamSandboxID, row.ID)
		recorder := coreCompatServe(handlers.GetSandbox, request)
		coreCompatAssert(t, validators, "get", http.StatusOK, recorder)

		sandbox := coreHydrationSandboxJSON(t, recorder)
		if sandbox["hydrated"] != false {
			t.Errorf("hydrated = %v, want false", sandbox["hydrated"])
		}
		if value, ok := sandbox["hydratedAt"]; !ok || value != nil {
			t.Errorf("hydratedAt = %v, present=%t; want explicit null", value, ok)
		}
		hydration, ok := sandbox["hydration"].(map[string]any)
		if !ok {
			t.Fatalf("hydration = %v, want an object", sandbox["hydration"])
		}
		want := map[string]any{
			"phase":        api.HydrationPhaseHydrating,
			"entriesDone":  float64(412),
			"entriesTotal": float64(1024),
			"percent":      float64(40),
		}
		for field, value := range want {
			if hydration[field] != value {
				t.Errorf("hydration.%s = %v, want %v", field, hydration[field], value)
			}
		}
	})

	t.Run("list carries null", func(t *testing.T) {
		row := coreCompatSandbox()
		row.NodeID = new("node-a")
		row.HydrationPending = true
		dials = 0
		handlers := coreHydrationHandlers(t, coreHydrationStore(row), clients)

		recorder := coreCompatServe(handlers.ListSandboxes, coreCompatRequest(http.MethodGet, api.PathSandboxes, "", coreCompatOwner))
		coreCompatAssert(t, validators, "sandboxes", http.StatusOK, recorder)
		sandbox := coreHydrationSandboxJSON(t, recorder)
		if value, ok := sandbox["hydration"]; !ok || value != nil {
			t.Errorf("hydration = %v, present=%t; want explicit null", value, ok)
		}
		if sandbox["hydrated"] != false {
			t.Errorf("hydrated = %v, want false", sandbox["hydrated"])
		}
		if dials != 0 {
			t.Errorf("list dialed a node %d times, want 0", dials)
		}
	})

	t.Run("hydrated with timestamp", func(t *testing.T) {
		row := coreCompatSandbox()
		row.NodeID = new("node-a")
		row.HydratedAt = &stale
		dials = 0
		handlers := coreHydrationHandlers(t, coreHydrationStore(row), clients)

		request := coreCompatRequest(http.MethodGet, api.PathSandbox, "", coreCompatOwner)
		request.SetPathValue(api.ParamSandboxID, row.ID)
		recorder := coreCompatServe(handlers.GetSandbox, request)
		coreCompatAssert(t, validators, "get", http.StatusOK, recorder)
		sandbox := coreHydrationSandboxJSON(t, recorder)
		if sandbox["hydrated"] != true {
			t.Errorf("hydrated = %v, want true", sandbox["hydrated"])
		}
		if got := sandbox["hydratedAt"]; got != coreCompatTime.Add(-time.Hour).Format(time.RFC3339) {
			t.Errorf("hydratedAt = %v", got)
		}
		if value, ok := sandbox["hydration"]; !ok || value != nil {
			t.Errorf("hydration = %v, present=%t; want explicit null", value, ok)
		}
		if dials != 0 {
			t.Errorf("hydrated get dialed a node %d times, want 0", dials)
		}
	})

	t.Run("negative missing entriesDone", func(t *testing.T) {
		header := http.Header{"Content-Type": []string{"application/json"}}
		valid := `{"ok":true,"type":"sandbox.info","sandbox":{"id":"bx_23456789","name":"job","state":"ready","desktopAvailable":false,"snapshotAvailable":false,"hydrated":false,"hydratedAt":null,"stop":null,"hydration":{"phase":"hydrating","entriesDone":1,"entriesTotal":2,"percent":50}}}`
		if err := validators[0].Response("get", http.StatusOK, header, []byte(valid)); err != nil {
			t.Fatalf("complete hydration object did not validate: %v", err)
		}
		missing := `{"ok":true,"type":"sandbox.info","sandbox":{"id":"bx_23456789","name":"job","state":"ready","desktopAvailable":false,"snapshotAvailable":false,"hydrated":false,"hydratedAt":null,"stop":null,"hydration":{"phase":"hydrating","entriesTotal":2,"percent":50}}}`
		if err := validators[0].Response("get", http.StatusOK, header, []byte(missing)); err == nil {
			t.Fatal("a hydration object without entriesDone validated, want a failure")
		}
	})
}
