package server

import (
	"slices"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TestGuestCallFreshNodeIDs: the pump streams to the nodes placement
// would consider fresh, the boundary included.
func TestGuestCallFreshNodeIDs(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	within := 90 * time.Second
	nodes := []db.Node{
		{ID: "node-now", LastSeenAt: now},
		{ID: "node-edge", LastSeenAt: now.Add(-within)},
		{ID: "node-stale", LastSeenAt: now.Add(-within - time.Nanosecond)},
		{ID: "node-never"},
	}
	got := freshNodeIDs(nodes, now, within)
	if want := []string{"node-now", "node-edge"}; !slices.Equal(got, want) {
		t.Fatalf("freshNodeIDs = %v, want %v", got, want)
	}
	if got := freshNodeIDs(nil, now, within); len(got) != 0 {
		t.Fatalf("no nodes: %v", got)
	}
}
