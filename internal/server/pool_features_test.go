package server

import (
	"slices"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

func TestNodeFeaturesAssign(t *testing.T) {
	got := nodeFeatures(&nodev1.InfoResponse{Assign: true, Environment: true, CommandOutput: true})
	want := []string{db.FeatureAssign, db.FeatureCommandOutput, db.FeatureEnvironment}
	if !slices.Equal(got, want) {
		t.Fatalf("features = %v, want %v", got, want)
	}
	if slices.Contains(nodeFeatures(&nodev1.InfoResponse{Environment: true}), db.FeatureAssign) {
		t.Fatal("a node without assign reports the assign feature")
	}
}
