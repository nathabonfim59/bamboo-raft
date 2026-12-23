package lifecycle_test

// Real-Postgres + nodelink + nodegateway + nodefake test of the health
// watcher: what the node's probes report reaches the sandbox with its events,
// and a stop clears it without one. Gated by BBRAFT_TEST_DATABASE_URL.

import (
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

func TestHealthFollowsTheNodesProbes(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	n := e.startNode(t, "node-a")
	own := e.owner(t)
	res := e.createSandbox(t, own, "node-a", 3)
	w := provisionReady(t, e, own, res)
	id := res.Sandbox.ID

	probe := func(state nodev1.HealthState, reason string) {
		t.Helper()
		if err := n.SetHealth(id, state, reason); err != nil {
			t.Fatal(err)
		}
	}
	round := func(stage string, want int) {
		t.Helper()
		got, err := w.WatchHealthOnce(t.Context())
		if err != nil || got != want {
			t.Fatalf("%s: round changed %d (%v), want %d", stage, got, err, want)
		}
	}
	events := func(stage string, degraded, recovered int64) {
		t.Helper()
		count := func(eventType string) int64 {
			return e.count(t, `SELECT count(*) FROM sandbox_events WHERE sandbox_id = $1 AND type = $2`, id, eventType)
		}
		if d, r := count(db.EventSandboxDegraded), count(db.EventSandboxRecovered); d != degraded || r != recovered {
			t.Fatalf("%s: degraded/recovered events = %d/%d, want %d/%d", stage, d, r, degraded, recovered)
		}
	}

	probe(nodev1.HealthState_HEALTH_STATE_DEGRADED, "network_unreachable")
	round("node without the health feature", 0)
	if _, err := e.store.Pool().Exec(t.Context(),
		`UPDATE nodes SET features = $1 WHERE id = 'node-a'`, []string{db.FeatureHealth}); err != nil {
		t.Fatal(err)
	}

	round("degraded", 1)
	if d := e.sandbox(t, own, id).Degraded; d == nil || d.Reason != "network_unreachable" || d.Since.IsZero() {
		t.Fatalf("degraded = %+v", d)
	}
	events("degraded", 1, 0)
	round("still degraded", 0)
	events("still degraded", 1, 0)

	probe(nodev1.HealthState_HEALTH_STATE_OK, "")
	round("recovered", 1)
	if d := e.sandbox(t, own, id).Degraded; d != nil {
		t.Fatalf("still degraded: %+v", d)
	}
	events("recovered", 1, 1)

	probe(nodev1.HealthState_HEALTH_STATE_DEGRADED, "guest_agent_unreachable")
	round("degraded again", 1)
	stopped := stopThroughWorker(t, e, own, res, w)
	if stopped.Degraded != nil {
		t.Fatalf("a stopped sandbox is degraded: %+v", stopped.Degraded)
	}
	round("stopped", 0)
	events("stopped", 2, 1)
}
