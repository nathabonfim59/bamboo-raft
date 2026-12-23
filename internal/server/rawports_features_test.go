package server

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/server/nodegateway"
)

// featureInventoryStore records what the inventory writer stores.
type featureInventoryStore struct {
	upserts []db.NodeInfo
	touches int
}

func (s *featureInventoryStore) UpsertNodeInfo(_ context.Context, info db.NodeInfo) error {
	s.upserts = append(s.upserts, info)
	return nil
}

func (s *featureInventoryStore) TouchNodeSeen(context.Context, string, time.Time) error {
	s.touches++
	return nil
}

func TestInventoryWriterRecordsNodeFeatures(t *testing.T) {
	tests := []struct {
		name string
		info *nodev1.InfoResponse
		want []string
	}{
		{name: "none", info: &nodev1.InfoResponse{}, want: []string{}},
		{name: "raw ports only", info: &nodev1.InfoResponse{RawPorts: true}, want: []string{db.FeatureRawPorts}},
		{
			name: "all",
			info: &nodev1.InfoResponse{PortStreams: true, GuestCalls: true, RawPorts: true, Desktop: true, Health: true, Environment: true},
			want: []string{"desktop", "environment", "guest_calls", "health", "port_streams", "raw_ports"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store := &featureInventoryStore{}
			writer := inventoryWriter{store: store, now: time.Now}
			test.info.NodeId = "node-a"
			if err := writer.WriteNode(t.Context(), nodegateway.NodeState{NodeID: "node-a", Connected: true, Info: test.info}); err != nil {
				t.Fatal(err)
			}
			if len(store.upserts) != 1 || !slices.Equal(store.upserts[0].Features, test.want) {
				t.Fatalf("upserts: %+v, want features %v", store.upserts, test.want)
			}
		})
	}
}

// Without an Info answer nothing replaces the stored features.
func TestInventoryWriterKeepsFeaturesWithoutInfo(t *testing.T) {
	for _, connected := range []bool{true, false} {
		store := &featureInventoryStore{}
		writer := inventoryWriter{store: store, now: time.Now}
		if err := writer.WriteNode(t.Context(), nodegateway.NodeState{NodeID: "node-a", Connected: connected}); err != nil {
			t.Fatal(err)
		}
		if len(store.upserts) != 0 || store.touches != 1 {
			t.Errorf("connected=%t: upserts = %d, touches = %d, want 0 and 1", connected, len(store.upserts), store.touches)
		}
	}
}
