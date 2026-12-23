package db_test

// Rebalancing store support: NodesWithComputeRoom lists the nodes a stopped
// disk eviction can make room on, EvictSandboxDisk takes the rebalance
// reason, and AcquireEvictionGuard serializes against other jobs on the
// sandbox.
//
// Integration tests: they skip unless BBRAFT_TEST_DATABASE_URL is set
// (see dbtest).

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TestNodesWithComputeRoom lists fresh nodes whose vCPUs and memory fit,
// whatever their disk, most free vCPUs first.
func TestNodesWithComputeRoom(t *testing.T) {
	s := dbtestOpen(t)
	for _, id := range []string{"node-a", "node-b", "node-c", "node-d", "node-e"} {
		node(t, s, id, db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100})
	}
	rsmExec(t, s, `UPDATE nodes SET reserved_memory_mib = 8192 WHERE id = 'node-a'`)               // memory full
	rsmExec(t, s, `UPDATE nodes SET reserved_disk_gib = 100 WHERE id = 'node-b'`)                  // disk full only
	rsmExec(t, s, `UPDATE nodes SET last_seen_at = now() - interval '1 hour' WHERE id = 'node-c'`) // stale
	rsmExec(t, s, `UPDATE nodes SET reserved_vcpus = 8 WHERE id = 'node-e'`)                       // vCPUs full

	got, err := s.NodesWithComputeRoom(t.Context(), db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 10}, time.Minute)
	if err != nil {
		t.Fatalf("nodes with compute room: %v", err)
	}
	if ids := nodeIDs(got); len(ids) != 2 || ids[0] != "node-b" || ids[1] != "node-d" {
		t.Fatalf("nodes = %v, want [node-b node-d] (disk full is listed, memory, vCPUs and stale are not)", ids)
	}
}

// TestEvictSandboxDiskRebalanceReason records the rebalance reason on the
// eviction row and the event, and refuses an unknown reason before touching
// the sandbox.
func TestEvictSandboxDiskRebalanceReason(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	node(t, s, "node-a", db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100})
	sbx := dpCandidate(t, s, own, "node-a", time.Second)

	if _, err := s.EvictSandboxDisk(t.Context(), db.DiskPressureParams{
		Owner: own, SandboxID: sbx.ID, Node: "node-a", Version: sbx.Version, Reason: "because",
	}); err == nil {
		t.Fatal("an unknown eviction reason was accepted")
	}
	if got := dpRow(t, s, own, sbx.ID); got.DiskNodeID == nil {
		t.Fatalf("a refused reason changed the row: %+v", got)
	}

	if _, err := s.EvictSandboxDisk(t.Context(), db.DiskPressureParams{
		Owner: own, SandboxID: sbx.ID, Node: "node-a", Version: sbx.Version, Reason: db.RebalanceReason,
	}); err != nil {
		t.Fatalf("evict: %v", err)
	}
	if n := count(t, s, `SELECT count(*) FROM vm_evictions
		WHERE sandbox_id = $1 AND node_id = 'node-a' AND reason = 'rebalance' AND done_at IS NULL`, sbx.ID); n != 1 {
		t.Fatalf("open rebalance evictions = %d, want 1", n)
	}
	events, err := s.SandboxEvents(t.Context(), own, sbx.ID, 50)
	if err != nil {
		t.Fatalf("events: %v", err)
	}
	var found bool
	for _, ev := range events {
		if ev.Type == db.EventSandboxDiskEvicted {
			found = true
			if !strings.Contains(ev.Data, "rebalance") || strings.Contains(ev.Data, "disk_pressure") {
				t.Fatalf("event data = %s, want reason rebalance", ev.Data)
			}
		}
	}
	if !found {
		t.Fatal("no sandbox.disk_evicted event")
	}
}

// TestAcquireEvictionGuardIsExclusive: a held guard makes a second acquire
// wait until its context ends, and it is free again after the release.
func TestAcquireEvictionGuardIsExclusive(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	node(t, s, "node-a", db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100})
	sbx := dpCandidate(t, s, own, "node-a", time.Second)

	release, err := s.AcquireEvictionGuard(t.Context(), own, sbx.ID)
	if err != nil {
		t.Fatalf("first acquire: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	if again, err := s.AcquireEvictionGuard(ctx, own, sbx.ID); err == nil {
		again()
		t.Fatal("a held guard was acquired twice")
	}
	release()
	ctx2, cancel2 := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel2()
	again, err := s.AcquireEvictionGuard(ctx2, own, sbx.ID)
	if err != nil {
		t.Fatalf("acquire after release: %v", err)
	}
	again()
}
