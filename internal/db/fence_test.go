package db_test

// Self-fence inventory and the unfence job: the node's reported
// self_fence_seconds and lazy_restore round-trip through UpsertNodeInfo (nil
// stores NULL), EnqueueUnfenceJob writes at most one job per fence, and
// RecordUnfenceEvent writes only under a live sandbox.unfence claim.
// Requires BBRAFT_TEST_DATABASE_URL (dbtestOpen skips without it).

import (
	"errors"
	"math"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// fenceReport writes one node report with the given self-fence fields.
func fenceReport(t *testing.T, s *db.Store, id string, fence *uint32, lazy *bool) {
	t.Helper()
	if err := s.UpsertNodeInfo(t.Context(), db.NodeInfo{
		ID: id, CPUModel: "test-cpu", QEMUVersion: "9.2", DefaultImage: "img",
		Capacity: db.Resources{VCPUs: 8, MemoryMiB: 8192}, DiskFreeGiB: 100, SeenAt: time.Now(),
		SelfFenceSeconds: fence, LazyRestore: lazy,
	}); err != nil {
		t.Fatalf("report %s: %v", id, err)
	}
}

// TestNodeFenceInventoryRoundTrip: each report replaces both fields, NULL
// included, and Node and Nodes read them back. A nil field is the NULL an
// unreported value stores; the inventory writer itself always sets both,
// because the node contract has no presence for them (an older node reads
// as 0 and false).
func TestNodeFenceInventoryRoundTrip(t *testing.T) {
	s := dbtestOpen(t)
	for _, tc := range []struct {
		name      string
		fence     *uint32
		lazy      *bool
		wantFence *uint32
	}{
		{"not reported", nil, nil, nil},
		{"role default", new(uint32(60)), new(true), new(uint32(60))},
		{"no fence, eager", new(uint32(0)), new(false), new(uint32(0))},
		{"beyond the column, clamped", new(uint32(math.MaxUint32)), new(true), new(uint32(math.MaxInt32))},
		{"back to not reported", nil, nil, nil},
	} {
		fenceReport(t, s, "node-a", tc.fence, tc.lazy)
		n, err := s.Node(t.Context(), "node-a")
		if err != nil {
			t.Fatalf("%s: node: %v", tc.name, err)
		}
		if !fenceEqual(n.SelfFenceSeconds, tc.wantFence) || !fenceEqual(n.LazyRestore, tc.lazy) {
			t.Fatalf("%s: read fence=%v lazy=%v, want %v %v", tc.name,
				fenceShow(n.SelfFenceSeconds), fenceShow(n.LazyRestore), fenceShow(tc.wantFence), fenceShow(tc.lazy))
		}
		want := int64(0)
		if tc.fence == nil {
			want = 1
		}
		if nulls := count(t, s, `SELECT count(*) FROM nodes
			WHERE id = 'node-a' AND self_fence_seconds IS NULL AND lazy_restore IS NULL`); nulls != want {
			t.Fatalf("%s: NULL rows = %d, want %d", tc.name, nulls, want)
		}
	}

	fenceReport(t, s, "node-b", new(uint32(30)), new(false))
	nodes, err := s.Nodes(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 2 || nodes[0].ID != "node-a" || nodes[1].ID != "node-b" {
		t.Fatalf("nodes = %+v, want node-a and node-b by id", nodes)
	}
	if nodes[0].SelfFenceSeconds != nil || !fenceEqual(nodes[1].SelfFenceSeconds, new(uint32(30))) ||
		!fenceEqual(nodes[1].LazyRestore, new(false)) {
		t.Fatalf("nodes fence fields: a=%v b=%v/%v", fenceShow(nodes[0].SelfFenceSeconds),
			fenceShow(nodes[1].SelfFenceSeconds), fenceShow(nodes[1].LazyRestore))
	}
	// The other inventory columns still scan (LowDiskNodes shares scanNode).
	if _, err := s.LowDiskNodes(t.Context(), 50); err != nil {
		t.Fatalf("low disk nodes: %v", err)
	}
}

func fenceEqual[T comparable](a, b *T) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func fenceShow[T any](p *T) any {
	if p == nil {
		return "NULL"
	}
	return *p
}

// TestEnqueueUnfenceJobOnePerFence: the first call writes a job, later calls
// write nothing while it is queued or running, nothing for the same fence
// after it finished (spent), and a new job for a new fence.
func TestEnqueueUnfenceJobOnePerFence(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	node(t, s, "node-a", db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100})
	sbx := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
	phase1BootDone(t, s, "boot-worker")
	p := db.UnfencePayload{NodeID: "node-a", Generation: sbx.LifecycleGeneration, FencedAtUnixMs: 1_700_000_000_000}

	enqueue := func(step string, p db.UnfencePayload, wantAdded, wantSpent bool) {
		t.Helper()
		added, spent, err := s.EnqueueUnfenceJob(t.Context(), own, sbx.ID, p)
		if err != nil {
			t.Fatalf("%s: %v", step, err)
		}
		if added != wantAdded || spent != wantSpent {
			t.Fatalf("%s: added=%v spent=%v, want %v %v", step, added, spent, wantAdded, wantSpent)
		}
	}
	enqueue("first", p, true, false)
	enqueue("while queued", p, false, false)
	job := phase1ClaimKind(t, s, "unfence-worker", db.JobUnfence)
	enqueue("while running", p, false, false)
	if err := s.CompleteJob(t.Context(), job.ID, "unfence-worker", job.LeaseToken); err != nil {
		t.Fatal(err)
	}
	enqueue("same fence after the job", p, false, true)
	enqueue("same fence again", p, false, true)
	if n := count(t, s, `SELECT count(*) FROM jobs WHERE sandbox_id = $1 AND kind = 'sandbox.unfence'`, sbx.ID); n != 1 {
		t.Fatalf("unfence jobs = %d, want 1", n)
	}

	next := p
	next.FencedAtUnixMs++
	enqueue("new fence", next, true, false)
	if n := count(t, s, `SELECT count(*) FROM jobs WHERE sandbox_id = $1 AND kind = 'sandbox.unfence'`, sbx.ID); n != 2 {
		t.Fatalf("unfence jobs = %d, want 2", n)
	}

	if _, _, err := s.EnqueueUnfenceJob(t.Context(), uuid.Nil(), sbx.ID, p); !errors.Is(err, db.ErrNoOwner) {
		t.Fatalf("no owner: %v, want ErrNoOwner", err)
	}
}

// TestRecordUnfenceEventLeaseFencing: only the live sandbox.unfence claim
// writes the event; a recover-kind write with that claim is fenced off, and
// so is a wrong token.
func TestRecordUnfenceEventLeaseFencing(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	node(t, s, "node-a", db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100})
	sbx := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
	phase1BootDone(t, s, "boot-worker")
	if _, _, err := s.EnqueueUnfenceJob(t.Context(), own, sbx.ID, db.UnfencePayload{
		NodeID: "node-a", Generation: sbx.LifecycleGeneration, FencedAtUnixMs: 1,
	}); err != nil {
		t.Fatal(err)
	}
	job := phase1ClaimKind(t, s, "unfence-worker", db.JobUnfence)
	ev := db.EventInput{Type: "sandbox.fence_resumed"}

	if err := s.RecordUnfenceEvent(t.Context(), job.ID, "unfence-worker", uuid.NewV7(), own, sbx.ID, ev); !errors.Is(err, db.ErrJobNotLeased) {
		t.Fatalf("wrong token: %v, want ErrJobNotLeased", err)
	}
	if err := s.RecordRecoverEvent(t.Context(), job.ID, "unfence-worker", job.LeaseToken, own, sbx.ID, ev); !errors.Is(err, db.ErrJobNotLeased) {
		t.Fatalf("recover kind with an unfence claim: %v, want ErrJobNotLeased", err)
	}
	if err := s.RecordUnfenceEvent(t.Context(), job.ID, "unfence-worker", job.LeaseToken, own, sbx.ID, ev); err != nil {
		t.Fatalf("RecordUnfenceEvent: %v", err)
	}
	if n := count(t, s, `SELECT count(*) FROM sandbox_events WHERE sandbox_id = $1 AND type = 'sandbox.fence_resumed'`, sbx.ID); n != 1 {
		t.Fatalf("fence_resumed events = %d, want 1", n)
	}
}
