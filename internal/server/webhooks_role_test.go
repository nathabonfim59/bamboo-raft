package server

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
	"github.com/nathabonfim59/bamboo-raft/internal/webhooks"
)

// TestRunWebhooksOpensItsOwnStore: the webhooks role asks for its own store
// and a failure to open it fails the run, without the cause in the error.
func TestRunWebhooksOpensItsOwnStore(t *testing.T) {
	var asked []config.Role
	err := Run(t.Context(), &config.Config{Roles: config.Roles{config.RoleWebhooks: true}}, Options{
		StoreOpener: func(_ context.Context, role config.Role) (*db.Store, error) {
			asked = append(asked, role)
			return nil, errors.New("no store in this test")
		},
	})
	if err == nil || !strings.Contains(err.Error(), "webhooks failed") || strings.Contains(err.Error(), "no store") {
		t.Fatalf("Run = %v, want a webhooks failure", err)
	}
	if len(asked) != 1 || asked[0] != config.RoleWebhooks {
		t.Fatalf("stores asked for: %v", asked)
	}
}

// TestRunWebhooksFansOut runs the role alone: an event becomes a delivery, and
// the role stops with its context. It needs BBRAFT_TEST_DATABASE_URL.
func TestRunWebhooksFansOut(t *testing.T) {
	store := dbtest.Open(t)
	if err := store.UpsertNodeInfo(t.Context(), db.NodeInfo{
		ID: "node-a", CPUModel: "test-cpu", QEMUVersion: "9.2", DefaultImage: "img",
		Capacity: db.Resources{VCPUs: 8, MemoryMiB: 8192}, DiskFreeGiB: 100, SeenAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	account, err := store.EnsureAccount(t.Context(), "webhooks-role")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateWebhook(t.Context(), db.CreateWebhookParams{
		Owner: account.ID, URL: "https://example.com/h", Events: []string{webhooks.TypeSandboxReady}, Secret: "whsec_x",
	}); err != nil {
		t.Fatal(err)
	}
	created, err := store.CreateSandbox(t.Context(), db.CreateSandboxParams{
		ID: ids.Sandbox(), Owner: account.ID, NodeID: "node-a",
		Reserve: db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 10},
	})
	if err != nil {
		t.Fatal(err)
	}

	// The role closes its store, so it gets one of its own over the same
	// schema.
	var schema string
	if err := store.Pool().QueryRow(t.Context(), `SELECT current_schema()`).Scan(&schema); err != nil {
		t.Fatal(err)
	}
	poolConfig := dbtest.PoolConfig(t)
	poolConfig.ConnConfig.RuntimeParams["search_path"] = schema
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, &config.Config{Roles: config.Roles{config.RoleWebhooks: true}}, Options{
			StoreOpener: func(ctx context.Context, _ config.Role) (*db.Store, error) {
				return db.OpenPool(ctx, poolConfig, db.Secrets{})
			},
		})
	}()
	if _, err := store.TransitionSandbox(t.Context(), db.TransitionParams{
		SandboxID: created.Sandbox.ID, Owner: account.ID,
		FromStates: []db.SandboxState{db.StateProvisioning}, ExpectedVersion: created.Sandbox.Version, To: db.StateReady,
	}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		var n int
		if err := store.Pool().QueryRow(t.Context(), `SELECT count(*) FROM webhook_deliveries`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("deliveries = %d, want 1", n)
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run = %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the role did not stop")
	}
}
