package server

import (
	"slices"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestNodeFeaturesMemorySnapshots: Info's memory_snapshots becomes the
// memory_snapshots feature, and only that capability does.
func TestNodeFeaturesMemorySnapshots(t *testing.T) {
	with := nodeFeatures(&nodev1.InfoResponse{MemorySnapshots: true, Health: true})
	if !slices.Contains(with, db.FeatureMemorySnapshots) || !slices.Contains(with, db.FeatureHealth) {
		t.Fatalf("features = %v, want memory_snapshots and health", with)
	}
	if !slices.IsSorted(with) {
		t.Fatalf("features %v are not in name order", with)
	}
	if got := nodeFeatures(&nodev1.InfoResponse{Health: true}); slices.Contains(got, db.FeatureMemorySnapshots) {
		t.Fatalf("features = %v, want no memory_snapshots", got)
	}
}
