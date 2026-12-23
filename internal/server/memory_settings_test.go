package server

import (
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

// TestMemorySettingsRetention: the snapshot's retention is the shortest
// positive of the stopped-retention and (with an object store only) the data
// retention; neither leaves the expiry alone.
func TestMemorySettingsRetention(t *testing.T) {
	const day = 24 * 60 * 60
	for _, tc := range []struct {
		name          string
		stopped, data int
		objectStore   bool
		want          time.Duration
	}{
		{name: "neither", objectStore: true, want: 0},
		{name: "stopped-retention only", stopped: 7 * day, objectStore: true, want: 7 * 24 * time.Hour},
		{name: "data-retention only", data: 14 * day, objectStore: true, want: 14 * 24 * time.Hour},
		{name: "both, data shorter", stopped: 7 * day, data: 2 * day, objectStore: true, want: 2 * 24 * time.Hour},
		{name: "both, stopped shorter", stopped: 1 * day, data: 14 * day, objectStore: true, want: 24 * time.Hour},
		{name: "data retention without an object store", data: 1 * day, want: 0},
		{name: "both without an object store", stopped: 3 * day, data: 1 * day, want: 3 * 24 * time.Hour},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := config.Lifecycle{
				MemorySnapshots: true, MemoryExpiry: 72 * time.Hour,
				StoppedRetentionSeconds: tc.stopped, DataRetentionSeconds: tc.data,
			}
			got := memorySettings(l, tc.objectStore)
			want := db.MemorySettings{Enabled: true, Expiry: 72 * time.Hour, Retention: tc.want}
			if got != want {
				t.Fatalf("memorySettings = %+v, want %+v", got, want)
			}
		})
	}
	if memorySettings(config.Lifecycle{MemoryExpiry: time.Hour}, false).Enabled {
		t.Fatal("the setting off came out on")
	}
}
