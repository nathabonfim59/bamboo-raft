package server

import (
	"slices"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestNodeFeaturesSSHIngress: a node that reports ssh_ingress has the feature
// on its row, after raw_ports in name order, and one that does not has not.
func TestNodeFeaturesSSHIngress(t *testing.T) {
	got := nodeFeatures(&nodev1.InfoResponse{RawPorts: true, SshIngress: true})
	if want := []string{db.FeatureRawPorts, db.FeatureSSHIngress}; !slices.Equal(got, want) {
		t.Fatalf("features = %v, want %v", got, want)
	}
	if slices.Contains(nodeFeatures(&nodev1.InfoResponse{RawPorts: true}), db.FeatureSSHIngress) {
		t.Fatal("a node without ssh_ingress reports the ssh_ingress feature")
	}
}
