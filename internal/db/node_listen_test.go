package db_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
)

// nodesListen runs ListenNodes until the test ends and returns what it
// announces, after the first empty id.
func nodesListen(t *testing.T, s *db.Store) <-chan string {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	changes, done := make(chan string, 64), make(chan struct{})
	go func() {
		defer close(done)
		s.ListenNodes(ctx, slog.New(slog.DiscardHandler), func(id string) { changes <- id })
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("ListenNodes did not return")
		}
	})
	if id := nodesNext(t, changes); id != "" {
		t.Fatalf("the first call is for node %q, want an empty id", id)
	}
	return changes
}

func nodesNext(t *testing.T, changes <-chan string) string {
	t.Helper()
	select {
	case id := <-changes:
		return id
	case <-time.After(20 * time.Second):
		t.Fatal("ListenNodes announced nothing")
		return ""
	}
}

func nodesObserve(t *testing.T, s *db.Store, id string, at time.Time) {
	t.Helper()
	if err := s.UpsertNodeInfo(t.Context(), db.NodeInfo{
		ID: id, CPUModel: "test-cpu", QEMUVersion: "9.2", DefaultImage: "img",
		Capacity: db.Resources{VCPUs: 8, MemoryMiB: 8192}, DiskFreeGiB: 100, SeenAt: at,
	}); err != nil {
		t.Fatal(err)
	}
}

// TestNodeNotifications: a node is announced when it is new or back, and not
// for every observation. It needs BBRAFT_TEST_DATABASE_URL.
func TestNodeNotifications(t *testing.T) {
	s := dbtestOpen(t)
	changes := nodesListen(t, s)
	now := time.Now()
	for _, tc := range []struct {
		name   string
		before time.Time // last observation; zero means never registered
		want   bool
	}{
		{"new", time.Time{}, true},
		{"marked gone", time.Unix(0, 0), true},
		{"too old for placement", now.Add(-scheduler.DefaultFreshWithin), true},
		{"just over the limit", now.Add(-db.NodeBackAfter - time.Second), true},
		{"the round before", now.Add(-30 * time.Second), false},
		{"a moment ago", now.Add(-time.Millisecond), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if !tc.before.IsZero() {
				nodesObserve(t, s, "node-a", now)
				if err := s.TouchNodeSeen(t.Context(), "node-a", tc.before); err != nil {
					t.Fatal(err)
				}
			}
			// Forget what the setup announced.
			nodesDrain(t, s, changes)
			nodesObserve(t, s, "node-a", now)
			got := nodesDrain(t, s, changes)
			if tc.want && (len(got) != 1 || got[0] != "node-a") {
				t.Errorf("announced %q, want node-a once", got)
			}
			if !tc.want && len(got) != 0 {
				t.Errorf("announced %q, want nothing", got)
			}
			if n, err := s.Node(t.Context(), "node-a"); err != nil || !n.LastSeenAt.Equal(now.Truncate(time.Microsecond)) {
				t.Errorf("last seen at %v, %v; want %v", n.LastSeenAt, err, now)
			}
		})
	}
}

// nodesDrain sends a marker and returns what was announced before it:
// PostgreSQL delivers in commit order.
func nodesDrain(t *testing.T, s *db.Store, changes <-chan string) (before []string) {
	t.Helper()
	const marker = "marker"
	if _, err := s.Pool().Exec(t.Context(), `SELECT pg_notify($1, $2)`, db.NodesChannel, marker); err != nil {
		t.Fatal(err)
	}
	for {
		id := nodesNext(t, changes)
		if id == marker {
			return before
		}
		before = append(before, id)
	}
}

// TestListenNodesReconnects cuts the connection: the listener comes back by
// itself, asks for a look, and hears the next change. It needs
// BBRAFT_TEST_DATABASE_URL.
func TestListenNodesReconnects(t *testing.T) {
	s := dbtestOpen(t)
	changes := nodesListen(t, s)
	for range 2 {
		var cut int
		if err := s.Pool().QueryRow(t.Context(), `
			SELECT count(*) FILTER (WHERE pg_terminate_backend(pid)) FROM pg_stat_activity
			WHERE datname = current_database() AND query = $1`, "LISTEN "+db.NodesChannel).Scan(&cut); err != nil {
			t.Fatal(err)
		}
		if cut != 1 {
			t.Fatalf("%d listening connections, want 1", cut)
		}
		if id := nodesNext(t, changes); id != "" {
			t.Fatalf("after the cut: announced %q, want an empty id", id)
		}
	}
	nodesObserve(t, s, "node-a", time.Now())
	if id := nodesNext(t, changes); id != "node-a" {
		t.Errorf("announced %q, want node-a", id)
	}
}
