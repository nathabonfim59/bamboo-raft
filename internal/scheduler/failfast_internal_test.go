package scheduler

// A failFast admission has one short budget, so no single node's probe may use
// all of it. These tests use deterministic fakes (no PostgreSQL) whose writes,
// like the database's, fail once the admission's context has ended.

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"google.golang.org/grpc"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// failFastStore refuses writes whose context has ended.
type failFastStore struct{ *rsmStore }

func (s failFastStore) CreateSandbox(ctx context.Context, p db.CreateSandboxParams) (db.CreateSandboxResult, error) {
	if err := ctx.Err(); err != nil {
		return db.CreateSandboxResult{}, err
	}
	return s.rsmStore.CreateSandbox(ctx, p)
}

func (s failFastStore) AcceptSandboxResume(ctx context.Context, p db.ResumeParams) (db.ResumeAcceptance, error) {
	if err := ctx.Err(); err != nil {
		return db.ResumeAcceptance{}, err
	}
	return s.rsmStore.AcceptSandboxResume(ctx, p)
}

func (s failFastStore) AcceptSandboxResumeElsewhere(ctx context.Context, p db.ResumeElsewhereParams) (db.ResumeAcceptance, error) {
	if err := ctx.Err(); err != nil {
		return db.ResumeAcceptance{}, err
	}
	return s.rsmStore.AcceptSandboxResumeElsewhere(ctx, p)
}

// failFastScheduler uses the default budget and probe timeout. Each node
// answers its probe after its delay; a negative delay never answers.
func failFastScheduler(t *testing.T, store failFastStore, delays map[string]time.Duration) *Scheduler {
	t.Helper()
	s, err := New(Options{
		Store:           store,
		ResumeElsewhere: store,
		Log:             slog.New(slog.NewTextHandler(io.Discard, nil)),
		Dial: func(id string) (NodeClient, io.Closer, error) {
			return failFastNode{placeDelayNode{id: id, delay: delays[id]}}, io.NopCloser(nil), nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// failFastNode is a delayed node that lists the test image.
type failFastNode struct{ placeDelayNode }

func (n failFastNode) Info(ctx context.Context, in *nodev1.InfoRequest, _ ...grpc.CallOption) (*nodev1.InfoResponse, error) {
	info, err := n.placeDelayNode.Info(ctx, in)
	if err == nil {
		info.Images = []*nodev1.Image{{Id: "img-1"}}
	}
	return info, err
}

func failFastArchived() db.Sandbox {
	return db.Sandbox{
		ID: "bx_failfast", State: db.StateArchived, SnapshotsEnabled: true,
		NodeID: new("node-a"), DiskNodeID: new("node-a"),
		Desired: db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1},
	}
}

// TestFailFastResumeMovesOffAHungDiskNode: the node holding the disk never
// answers; the resume still restores on the healthy node within the budget.
func TestFailFastResumeMovesOffAHungDiskNode(t *testing.T) {
	store := failFastStore{&rsmStore{
		roomStore: &roomStore{nodes: []db.Node{rsmNodeRow("node-a", 8192), rsmNodeRow("node-b", 8192)}},
		sbx:       failFastArchived(),
		gen:       &db.Generation{ID: uuid.NewV7(), ManifestKey: "m", NodeID: "node-a", Image: "img-1"},
	}}
	s := failFastScheduler(t, store, map[string]time.Duration{"node-a": -1, "node-b": 0})

	acc, err := s.Resume(t.Context(), ResumeRequest{Owner: uuid.NewV7(), SandboxID: "bx_failfast", FailFast: true})
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	if got := derefNodeID(acc.Sandbox.NodeID); got != "node-b" {
		t.Fatalf("resumed on %q, want node-b", got)
	}
}

func TestProbeShare(t *testing.T) {
	const budget = DefaultFailFastBudget
	for _, tc := range []struct {
		nodes int
		want  time.Duration
	}{
		{0, budget},
		{1, budget},
		{2, 750 * time.Millisecond},
		{3, 500 * time.Millisecond},
		{20, minProbeShare},
	} {
		if got := probeShare(budget, tc.nodes); got != tc.want {
			t.Errorf("probeShare(%v, %d) = %v, want %v", budget, tc.nodes, got, tc.want)
		}
	}
}

// TestFailFastResumeWithNowhereToMove: a slow disk node keeps the whole
// budget when the resume cannot go anywhere else.
func TestFailFastResumeWithNowhereToMove(t *testing.T) {
	const slow = 900 * time.Millisecond // more than half the budget
	gen := &db.Generation{ID: uuid.NewV7(), ManifestKey: "m", Image: "img-1"}
	for _, tc := range []struct {
		name  string
		nodes []db.Node
		gen   *db.Generation
	}{
		{"no other node", []db.Node{rsmNodeRow("node-a", 8192)}, gen},
		{"no generation", []db.Node{rsmNodeRow("node-a", 8192), rsmNodeRow("node-b", 8192)}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := failFastStore{&rsmStore{
				roomStore: &roomStore{nodes: tc.nodes}, sbx: failFastArchived(), gen: tc.gen,
			}}
			s := failFastScheduler(t, store, map[string]time.Duration{"node-a": slow, "node-b": 0})

			_, err := s.Resume(t.Context(), ResumeRequest{Owner: uuid.NewV7(), SandboxID: "bx_failfast", FailFast: true})
			if err != nil {
				t.Fatalf("resume: %v", err)
			}
			if len(store.sameCalls) != 1 || len(store.elseCalls) != 0 {
				t.Fatalf("same-node admissions = %d, elsewhere = %d; want the disk node", len(store.sameCalls), len(store.elseCalls))
			}
		})
	}
}

// TestFailFastCreateWithAHungPreferredNode: placement waits for preferred
// nodes, but a hung one must leave time to create on a healthy node.
func TestFailFastCreateWithAHungPreferredNode(t *testing.T) {
	store := failFastStore{&rsmStore{
		roomStore: &roomStore{nodes: []db.Node{rsmNodeRow("node-a", 8192), rsmNodeRow("node-b", 8192)}},
	}}
	s := failFastScheduler(t, store, map[string]time.Duration{"node-a": -1, "node-b": 0})

	_, err := s.Admit(t.Context(), AdmitRequest{
		ID: "bx_failfast", Owner: uuid.NewV7(), FailFast: true,
		Reserve: db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1},
		Source: &GenerationSource{
			GenerationID: uuid.NewV7(), ManifestKey: "m", Image: "img-1", Prefer: []string{"node-a"},
		},
	})
	if err != nil {
		t.Fatalf("admit: %v", err)
	}
	if len(store.created) != 1 || store.created[0].NodeID != "node-b" {
		t.Fatalf("created = %+v, want one on node-b", store.created)
	}
}
