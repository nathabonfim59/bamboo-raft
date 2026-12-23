package lifecycle

// Unit tests of the self-fence warning rule against an in-memory Store (no
// PostgreSQL).

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
)

const (
	fenceMsgNone = "node has no self-fence"
	fenceMsgLate = "self-fence fires after node loss may move its sandboxes"
)

// fenceUnitStore answers Nodes from a settable list. The embedded nil Store
// makes any other call panic, failing the test.
type fenceUnitStore struct {
	Store

	mu    sync.Mutex
	nodes []db.Node
	calls int
}

func (s *fenceUnitStore) Nodes(context.Context) ([]db.Node, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	return s.nodes, nil
}

func (s *fenceUnitStore) set(nodes ...db.Node) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nodes = nodes
}

// fenceLogs is a concurrency-safe log sink that counts lines.
type fenceLogs struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *fenceLogs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *fenceLogs) count(s string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Count(l.buf.String(), s)
}

func (l *fenceLogs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// fenceWorker is a worker with node loss after grace (and an object store
// when withStore).
func fenceWorker(t *testing.T, store Store, grace time.Duration, withStore bool, logs io.Writer) *Worker {
	t.Helper()
	opts := Options{
		Store:         store,
		Logger:        slog.New(slog.NewTextHandler(logs, nil)),
		NodeLostAfter: grace,
		Dial: func(string) (NodeClient, io.Closer, error) {
			return nil, nil, errors.New("no nodes in this test")
		},
	}
	if withStore {
		opts.ObjectStore = memstore.New()
	}
	w, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func fenceNode(id string, s *uint32) db.Node { return db.Node{ID: id, SelfFenceSeconds: s} }

// TestSelfFenceWarningRule checks the warning table with the default 120 s
// grace (margin 30 s + 15 s, so S + 1 <= 75 and the limit is 74): S = 0 and
// not reported warn that there is no fence, 74 fits, 75 warns that it fires
// too late, and nothing warns with node loss off. Two rounds give one line.
func TestSelfFenceWarningRule(t *testing.T) {
	if selfFenceMargin != 45*time.Second {
		t.Fatalf("margin = %v, want the 30 s inventory poll + 15 s", selfFenceMargin)
	}
	for _, tc := range []struct {
		name      string
		s         *uint32
		grace     time.Duration
		withStore bool
		want      string // "" means no warning
	}{
		{"zero", new(uint32(0)), 120 * time.Second, true, fenceMsgNone},
		{"not reported", nil, 120 * time.Second, true, fenceMsgNone},
		{"at the limit", new(uint32(74)), 120 * time.Second, true, ""},
		{"one above the limit", new(uint32(75)), 120 * time.Second, true, fenceMsgLate},
		{"role default", new(uint32(60)), 120 * time.Second, true, ""},
		{"minimum grace limit", new(uint32(14)), 60 * time.Second, true, ""},
		{"minimum grace above", new(uint32(15)), 60 * time.Second, true, fenceMsgLate},
		{"node loss off", new(uint32(0)), 0, true, ""},
		{"node loss off, too late", new(uint32(500)), 0, true, ""},
		{"no object store", new(uint32(0)), 120 * time.Second, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &fenceUnitStore{}
			store.set(fenceNode("node-a", tc.s))
			logs := &fenceLogs{}
			w := fenceWorker(t, store, tc.grace, tc.withStore, logs)
			w.reapSelfFence(t.Context())
			w.reapSelfFence(t.Context())
			none, late := logs.count(fenceMsgNone), logs.count(fenceMsgLate)
			switch tc.want {
			case "":
				if none+late != 0 {
					t.Fatalf("warnings:\n%s", logs)
				}
			case fenceMsgNone:
				if none != 1 || late != 0 {
					t.Fatalf("want one no-fence line, got:\n%s", logs)
				}
			case fenceMsgLate:
				if late != 1 || none != 0 {
					t.Fatalf("want one too-late line, got:\n%s", logs)
				}
			}
			if tc.want != "" {
				line := logs.String()
				for _, field := range []string{"node=node-a", "grace=", "limit="} {
					if !strings.Contains(line, field) {
						t.Fatalf("line lacks %s: %s", field, line)
					}
				}
				if tc.s != nil && !strings.Contains(line, "self_fence_seconds=") {
					t.Fatalf("line lacks the value: %s", line)
				}
			}
			if !tc.withStore || tc.grace == 0 {
				if store.calls != 0 {
					t.Fatalf("node loss off read the nodes %d times", store.calls)
				}
			}
		})
	}
}

// TestSelfFenceWarningLimitField checks the logged limit with the default
// grace.
func TestSelfFenceWarningLimitField(t *testing.T) {
	store := &fenceUnitStore{}
	store.set(fenceNode("node-a", new(uint32(90))))
	logs := &fenceLogs{}
	fenceWorker(t, store, 120*time.Second, true, logs).reapSelfFence(t.Context())
	if line := logs.String(); !strings.Contains(line, "self_fence_seconds=90") ||
		!strings.Contains(line, "grace=2m0s") || !strings.Contains(line, "limit=74") {
		t.Fatalf("line = %s", line)
	}
}

// TestSelfFenceWarningOncePerValue: a changed value warns again, the same
// value never twice, a value that fits clears the node, and every node is
// tracked on its own.
func TestSelfFenceWarningOncePerValue(t *testing.T) {
	store := &fenceUnitStore{}
	logs := &fenceLogs{}
	w := fenceWorker(t, store, 120*time.Second, true, logs)
	round := func(nodes ...db.Node) {
		store.set(nodes...)
		w.reapSelfFence(t.Context())
	}

	round(fenceNode("node-a", new(uint32(80))), fenceNode("node-b", nil))
	round(fenceNode("node-a", new(uint32(80))), fenceNode("node-b", nil))
	if late, none := logs.count(fenceMsgLate), logs.count(fenceMsgNone); late != 1 || none != 1 {
		t.Fatalf("first rounds: late=%d none=%d, want 1 and 1:\n%s", late, none, logs)
	}
	round(fenceNode("node-a", new(uint32(81))), fenceNode("node-b", new(uint32(0))))
	if late, none := logs.count(fenceMsgLate), logs.count(fenceMsgNone); late != 2 || none != 2 {
		t.Fatalf("changed values: late=%d none=%d, want 2 and 2:\n%s", late, none, logs)
	}
	round(fenceNode("node-a", new(uint32(60))), fenceNode("node-b", new(uint32(0))))
	round(fenceNode("node-a", new(uint32(81))), fenceNode("node-b", new(uint32(0))))
	if late, none := logs.count(fenceMsgLate), logs.count(fenceMsgNone); late != 3 || none != 2 {
		t.Fatalf("after a fitting value: late=%d none=%d, want 3 and 2:\n%s", late, none, logs)
	}
}

// TestFloorSeconds pins the limit arithmetic, negative budgets included.
func TestFloorSeconds(t *testing.T) {
	for _, tc := range []struct {
		d    time.Duration
		want int64
	}{
		{74 * time.Second, 74},
		{74*time.Second + 999*time.Millisecond, 74},
		{0, 0},
		{-500 * time.Millisecond, -1},
		{-time.Second, -1},
		{-1500 * time.Millisecond, -2},
	} {
		if got := floorSeconds(tc.d); got != tc.want {
			t.Errorf("floorSeconds(%v) = %d, want %d", tc.d, got, tc.want)
		}
	}
}
