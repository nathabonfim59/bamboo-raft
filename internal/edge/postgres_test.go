package edge

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// signalledChanges reports when the subscription is in effect.
type signalledChanges struct {
	RouteChanges
	ready chan struct{}
}

func (s signalledChanges) ListenEdgeRoutes(ctx context.Context, listening func(), changed func(string)) error {
	return s.RouteChanges.ListenEdgeRoutes(ctx, func() {
		listening()
		select {
		case s.ready <- struct{}{}:
		default:
		}
	}, changed)
}

// TestPostgresNotifyDropsRoutes runs the edge against PostgreSQL with a cache
// TTL of an hour, so only the schema's notifications can make hiding, hosting
// again and renaming take effect. It needs BBRAFT_TEST_DATABASE_URL and skips
// without it.
func TestPostgresNotifyDropsRoutes(t *testing.T) {
	store := dbtest.Open(t)
	ctx := t.Context()
	account, err := store.EnsureAccount(ctx, "edge-"+uuid.NewV7().String())
	if err != nil {
		t.Fatal(err)
	}
	err = store.UpsertNodeInfo(ctx, db.NodeInfo{
		ID: "node-a", CPUModel: "test-cpu", QEMUVersion: "9.2", DefaultImage: "img",
		Capacity:    db.Resources{VCPUs: 8, MemoryMiB: 16384},
		DiskFreeGiB: 100,
		SeenAt:      time.Now(),
	})
	if err != nil {
		t.Fatal(err)
	}
	created, err := store.CreateSandbox(ctx, db.CreateSandboxParams{
		ID: ids.Sandbox(), Owner: account.ID, NodeID: "node-a",
		Reserve: db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 10},
	})
	if err != nil {
		t.Fatal(err)
	}
	id := created.Sandbox.ID
	// NOTIFY is database-wide, so the names must be unique to this test.
	unique := strings.TrimPrefix(ids.Sandbox(), "bx_")
	oldName, newName := "old-"+unique+"-x", "new-"+unique+"-x"
	rename := func(name string) {
		t.Helper()
		if _, err := store.PatchSandbox(ctx, db.PatchSandboxParams{Owner: account.ID, SandboxID: id, Subdomain: &name}); err != nil {
			t.Fatal(err)
		}
	}
	host := func() {
		t.Helper()
		_, err := store.HostPort(ctx, account.ID, id, db.HostedPortSpec{
			Port:        3000,
			TokenSHA256: func(uint) []byte { return tokenHash(testToken) },
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	rename(oldName)
	host()

	changes := signalledChanges{store, make(chan struct{}, 1)}
	h := newHarness(t, func(o *Options) {
		o.Routes, o.Changes, o.CacheTTL = store, changes, time.Hour
		o.Now = time.Now
	})
	startRun(t, h.server)
	select {
	case <-changes.ready:
	case <-time.After(10 * time.Second):
		t.Fatal("no subscription")
	}

	// The sandbox is still provisioning, so a found route answers 503.
	status := func(name string) int {
		return h.get(name+"-3000."+testDomain, "/", http.Header{"Cookie": {testCookie}}).status
	}
	eventually := func(when, name string, want int) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for {
			got := status(name)
			if got == want {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: status = %d, want %d", when, got, want)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	if got := status(oldName); got != http.StatusServiceUnavailable {
		t.Fatalf("hosted: status = %d, want 503", got)
	}
	if got := status(newName); got != http.StatusNotFound {
		t.Fatalf("unused name: status = %d, want 404", got)
	}

	if err := store.HideHostedPort(ctx, account.ID, id, 3000); err != nil {
		t.Fatal(err)
	}
	eventually("hidden", oldName, http.StatusNotFound)
	host()
	eventually("hosted again", oldName, http.StatusServiceUnavailable)
	rename(newName)
	eventually("renamed, new name", newName, http.StatusServiceUnavailable)
	eventually("renamed, old name", oldName, http.StatusNotFound)
}
