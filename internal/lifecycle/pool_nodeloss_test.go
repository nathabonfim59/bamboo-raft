package lifecycle

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
)

// poolDropStore records the pool drops of node loss and disk pressure. The
// embedded nil Store makes any other call panic, failing the test.
type poolDropStore struct {
	Store

	mu      sync.Mutex
	lost    []string
	low     []db.Node
	dropped []string
}

func (s *poolDropStore) LostNodes(context.Context, time.Time) ([]string, error) { return s.lost, nil }

func (s *poolDropStore) SandboxesOnLostNode(context.Context, string) ([]db.Sandbox, error) {
	return nil, nil
}

func (s *poolDropStore) LowDiskNodes(context.Context, int) ([]db.Node, error) { return s.low, nil }

func (s *poolDropStore) DiskPressureCandidates(context.Context, string, int) ([]db.Sandbox, error) {
	return nil, nil
}

func (s *poolDropStore) UnsavedDisks(context.Context, string, int) ([]string, error) { return nil, nil }

func (s *poolDropStore) DropNodePoolVMs(_ context.Context, id string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dropped = append(s.dropped, id)
	return 1, nil
}

func poolDropWorker(t *testing.T, s Store, withObjects bool) *Worker {
	t.Helper()
	opts := Options{
		Store: s, Logger: slog.New(slog.DiscardHandler), NodeLostAfter: time.Minute, DiskLowPercent: 10,
		Dial: func(string) (NodeClient, io.Closer, error) { return nil, nil, errors.New("no nodes in this test") },
	}
	if withObjects {
		opts.ObjectStore = memstore.New()
	}
	w, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	w.started = time.Now().Add(-time.Hour)
	return w
}

// TestNodeLossDropsPoolRows: a lost node's pool rows go with their
// reservations, with or without an object store (node loss itself needs one).
func TestNodeLossDropsPoolRows(t *testing.T) {
	for _, objects := range []bool{false, true} {
		s := &poolDropStore{lost: []string{"node-a"}}
		poolDropWorker(t, s, objects).reapLostNodes(t.Context())
		if len(s.dropped) != 1 || s.dropped[0] != "node-a" {
			t.Fatalf("object store %v: dropped %v, want node-a", objects, s.dropped)
		}
	}
}

// TestDiskPressureDropsPoolRows: a node under the disk threshold gives its
// pool VMs back first.
func TestDiskPressureDropsPoolRows(t *testing.T) {
	low := db.Node{ID: "node-low", Total: db.Resources{DiskGiB: 100}, Reserved: db.Resources{DiskGiB: 99}}
	ok := db.Node{ID: "node-ok", Total: db.Resources{DiskGiB: 100}, Reserved: db.Resources{DiskGiB: 10}}
	s := &poolDropStore{low: []db.Node{low, ok}}
	poolDropWorker(t, s, true).reapDiskPressure(t.Context())
	if len(s.dropped) != 1 || s.dropped[0] != "node-low" {
		t.Fatalf("dropped %v, want only node-low", s.dropped)
	}
}
