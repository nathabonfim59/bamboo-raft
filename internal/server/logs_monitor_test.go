package server

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/server/nodegateway"
)

// fakeSampleSweeper records the cutoffs it is asked to expire.
type fakeSampleSweeper struct {
	mu      sync.Mutex
	cutoffs []time.Time
	batches []int
	deleted int64
	err     error
}

func (f *fakeSampleSweeper) DeleteExpiredProcessSamples(_ context.Context, cutoff time.Time, batch int) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cutoffs = append(f.cutoffs, cutoff)
	f.batches = append(f.batches, batch)
	return f.deleted, f.err
}

// TestLogsRetentionExpiresProcessSamplesAtSevenDays: the retention sweep, which
// runs under the output-retention lock, expires samples older than 7 days (a
// cutoff of exactly now minus 7 days), also when the sweep of the commands
// fails, and not when another server holds the lock.
func TestLogsRetentionExpiresProcessSamplesAtSevenDays(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	for _, tc := range []struct {
		name       string
		store      *fakeUpkeepStore
		wantSweeps int
	}{
		{"commands swept", &fakeUpkeepStore{}, 1},
		{"command sweep fails", &fakeUpkeepStore{deleteErr: errors.New("boom")}, 1},
		{"another server holds the lock", &fakeUpkeepStore{lockHeld: true}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs lockedBuffer
			u := newUpkeep(tc.store, &logs, now)
			sweeper := &fakeSampleSweeper{deleted: 3}
			u.samples = sweeper
			u.retention(t.Context())

			if len(sweeper.cutoffs) != tc.wantSweeps {
				t.Fatalf("%d sample sweeps, want %d", len(sweeper.cutoffs), tc.wantSweeps)
			}
			if tc.wantSweeps == 1 {
				if want := now.Add(-7 * 24 * time.Hour); !sweeper.cutoffs[0].Equal(want) {
					t.Fatalf("cutoff %v, want %v (7 days before now)", sweeper.cutoffs[0], want)
				}
				if !strings.Contains(logs.String(), "samples=3") {
					t.Fatalf("no count in the log:\n%s", logs.String())
				}
			}
		})
	}
}

// TestLogsRetentionWithoutSampleSweeper: a role without one expires nothing and
// does not fail.
func TestLogsRetentionWithoutSampleSweeper(t *testing.T) {
	var logs lockedBuffer
	u := newUpkeep(&fakeUpkeepStore{}, &logs, time.Unix(1_800_000_000, 0))
	u.retention(t.Context())
}

// TestLogsSampleExpiryLogsKindOnly: a failing sweep is one warning without the
// text of the store's error.
func TestLogsSampleExpiryLogsKindOnly(t *testing.T) {
	var logs lockedBuffer
	u := newUpkeep(&fakeUpkeepStore{}, &logs, time.Unix(1_800_000_000, 0))
	u.log = slog.New(slog.NewTextHandler(&logs, nil))
	u.samples = &fakeSampleSweeper{err: errors.New("connection to host=db.internal password=hunter2 failed")}
	u.retention(t.Context())
	if !strings.Contains(logs.String(), "process sample expiry failed") {
		t.Fatalf("no warning:\n%s", logs.String())
	}
	if strings.Contains(logs.String(), "hunter2") || strings.Contains(logs.String(), "db.internal") {
		t.Fatalf("the error's text is in the log:\n%s", logs.String())
	}
}

// TestProcessNodes: only nodes that report the feature and are connected.
func TestProcessNodes(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	nodes := []db.Node{
		{ID: "ok", Features: []string{db.FeatureProcesses}, LastSeenAt: now},
		{ID: "old", Features: []string{db.FeatureCommandOutput}, LastSeenAt: now},
		{ID: "stale", Features: []string{db.FeatureProcesses}, LastSeenAt: now.Add(-time.Hour)},
		{ID: "both", Features: []string{db.FeatureCommandOutput, db.FeatureProcesses}, LastSeenAt: now.Add(-time.Second)},
	}
	got := processNodes(nodes, now)
	if len(got) != 2 || got[0] != "ok" || got[1] != "both" {
		t.Fatalf("got %v, want [ok both]", got)
	}
}

// TestInventoryWriterRecordsTheProcessesFeature: a node whose Info says it
// answers ListProcesses and SandboxStats is stored with the feature the poller
// looks for, in name order after port_streams.
func TestInventoryWriterRecordsTheProcessesFeature(t *testing.T) {
	store := &featureInventoryStore{}
	writer := inventoryWriter{store: store, now: time.Now}
	info := &nodev1.InfoResponse{NodeId: "node-a", Processes: true, PortStreams: true, RawPorts: true}
	if err := writer.WriteNode(t.Context(), nodegateway.NodeState{NodeID: "node-a", Connected: true, Info: info}); err != nil {
		t.Fatal(err)
	}
	want := []string{"port_streams", db.FeatureProcesses, "raw_ports"}
	if len(store.upserts) != 1 || !slices.Equal(store.upserts[0].Features, want) {
		t.Fatalf("upserts: %+v, want features %v", store.upserts, want)
	}
}
