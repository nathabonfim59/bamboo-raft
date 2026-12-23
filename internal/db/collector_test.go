package db_test

// Collector leases and the "no collector for too long" query.

import (
	"errors"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// collectorNode registers a node with the given features, last seen at seenAt.
func collectorNode(t *testing.T, s *db.Store, id string, features []string, seenAt time.Time) {
	t.Helper()
	err := s.UpsertNodeInfo(t.Context(), db.NodeInfo{
		ID: id, CPUModel: "test-cpu", QEMUVersion: "9.2", DefaultImage: "img",
		Capacity: db.Resources{VCPUs: 4, MemoryMiB: 4096}, DiskFreeGiB: 40,
		SeenAt: seenAt, Features: features,
	})
	if err != nil {
		t.Fatalf("upsert node %s: %v", id, err)
	}
}

// collectorExpire ends the lease of a node in the past by the given age.
func collectorExpire(t *testing.T, s *db.Store, nodeID string, age time.Duration) {
	t.Helper()
	genExec(t, s, `UPDATE node_collectors SET expires_at = now() - $2 * interval '1 second' WHERE node_id = $1`,
		nodeID, age.Seconds())
}

// TestCollectorLease covers taking, holding, renewing, expiring and releasing.
func TestCollectorLease(t *testing.T) {
	s := dbtestOpen(t)
	collectorNode(t, s, "node-a", nil, time.Now())
	collectorNode(t, s, "node-b", nil, time.Now())
	ctx := t.Context()

	first, err := s.AcquireCollector(ctx, "node-a", "logs-1", 30*time.Second)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	if first.NodeID != "node-a" || first.Holder != "logs-1" || first.Token == uuid.Nil() || time.Until(first.ExpiresAt) < 20*time.Second {
		t.Fatalf("lease = %+v", first)
	}

	// Held: nobody else, not even the same holder, may take it.
	if _, err := s.AcquireCollector(ctx, "node-a", "logs-2", 30*time.Second); !errors.Is(err, db.ErrLeaseHeld) {
		t.Fatalf("second collector: %v, want ErrLeaseHeld", err)
	}
	if _, err := s.AcquireCollector(ctx, "node-a", "logs-1", 30*time.Second); !errors.Is(err, db.ErrLeaseHeld) {
		t.Fatalf("same holder again: %v, want ErrLeaseHeld", err)
	}
	// Another node is independent; an unknown node is not found.
	if _, err := s.AcquireCollector(ctx, "node-b", "logs-2", 30*time.Second); err != nil {
		t.Fatalf("other node: %v", err)
	}
	if _, err := s.AcquireCollector(ctx, "node-unknown", "logs-1", 30*time.Second); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("unknown node: %v, want ErrNotFound", err)
	}
	if _, err := s.AcquireCollector(ctx, "node-a", "logs-1", 0); err == nil {
		t.Fatal("a zero ttl was accepted")
	}

	// Renewal moves the expiry out, from database time.
	genExec(t, s, `UPDATE node_collectors SET expires_at = now() + interval '2 seconds' WHERE node_id = 'node-a'`)
	renewed, err := s.RenewCollector(ctx, "node-a", first.Token, time.Minute)
	if err != nil || time.Until(renewed) < 50*time.Second {
		t.Fatalf("renew: %v %v", renewed, err)
	}
	if _, err := s.RenewCollector(ctx, "node-a", uuid.NewV7(), time.Minute); !errors.Is(err, db.ErrLeaseLost) {
		t.Fatalf("renew with a wrong token: %v, want ErrLeaseLost", err)
	}

	// Expired without a taker: a late renew is refused all the same.
	collectorExpire(t, s, "node-a", time.Second)
	if _, err := s.RenewCollector(ctx, "node-a", first.Token, time.Minute); !errors.Is(err, db.ErrLeaseLost) {
		t.Fatalf("late renew: %v, want ErrLeaseLost", err)
	}

	// Taken over after expiry; the old token is dead for good, even after the
	// new lease ends too.
	second, err := s.AcquireCollector(ctx, "node-a", "logs-2", 30*time.Second)
	if err != nil {
		t.Fatalf("takeover: %v", err)
	}
	if second.Token == first.Token || second.Holder != "logs-2" {
		t.Fatalf("takeover lease = %+v", second)
	}
	if _, err := s.RenewCollector(ctx, "node-a", first.Token, time.Minute); !errors.Is(err, db.ErrLeaseLost) {
		t.Fatalf("old token renews the new lease: %v", err)
	}
	if err := s.ReleaseCollector(ctx, "node-a", first.Token); err != nil {
		t.Fatalf("release with an old token: %v", err)
	}
	if _, err := s.AcquireCollector(ctx, "node-a", "logs-3", time.Minute); !errors.Is(err, db.ErrLeaseHeld) {
		t.Fatalf("an old token's release freed the lease: %v", err)
	}
	collectorExpire(t, s, "node-a", time.Second)
	if _, err := s.RenewCollector(ctx, "node-a", first.Token, time.Minute); !errors.Is(err, db.ErrLeaseLost) {
		t.Fatalf("old token after the new lease ended: %v", err)
	}

	// Release ends a lease at once, idempotently, and keeps the row.
	third, err := s.AcquireCollector(ctx, "node-a", "logs-3", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := s.ReleaseCollector(ctx, "node-a", third.Token); err != nil {
			t.Fatalf("release: %v", err)
		}
	}
	if n := count(t, s, `SELECT count(*) FROM node_collectors WHERE node_id = 'node-a' AND expires_at <= now()`); n != 1 {
		t.Fatalf("released lease row: %d, want one ended row", n)
	}
	if _, err := s.RenewCollector(ctx, "node-a", third.Token, time.Minute); !errors.Is(err, db.ErrLeaseLost) {
		t.Fatalf("renew after release: %v", err)
	}
	if _, err := s.AcquireCollector(ctx, "node-a", "logs-4", time.Minute); err != nil {
		t.Fatalf("acquire after release: %v", err)
	}
}

// TestCollectorLeaseOneWinner races collectors for one node.
func TestCollectorLeaseOneWinner(t *testing.T) {
	s := dbtestOpen(t)
	collectorNode(t, s, "node-a", nil, time.Now())
	const racers = 8
	results := make(chan error, racers)
	// Bounded: a call stuck on a lock fails the test instead of hanging it.
	ctx := outputBound(t, outputTestBound)
	for i := range racers {
		go func() {
			_, err := s.AcquireCollector(ctx, "node-a", "logs-"+string(rune('a'+i)), time.Minute)
			results <- err
		}()
	}
	wins := 0
	for range racers {
		switch err := <-results; {
		case err == nil:
			wins++
		case errors.Is(err, db.ErrLeaseHeld):
		default:
			t.Fatalf("racer: %v", err)
		}
	}
	if wins != 1 {
		t.Fatalf("%d collectors got the lease, want 1", wins)
	}
}

// TestCollectorGaps checks the data of the health warning.
func TestCollectorGaps(t *testing.T) {
	s := dbtestOpen(t)
	ctx := t.Context()
	now := time.Now()
	co := []string{db.FeatureGuestCalls, "command_output"}
	fresh := time.Minute

	collectorNode(t, s, "never", co, now)
	collectorNode(t, s, "young", co, now)
	collectorNode(t, s, "live", co, now)
	collectorNode(t, s, "expired", co, now)
	collectorNode(t, s, "released", co, now)
	collectorNode(t, s, "nofeature", []string{db.FeatureGuestCalls}, now)
	// A node that is down: old lease, old sighting.
	collectorNode(t, s, "stale", co, now.Add(-time.Hour))

	// "never" has said command_output for 20 minutes without ever having a
	// lease; "young" just said it; "stale" and "nofeature" are set up below.
	genExec(t, s, `UPDATE nodes SET command_output_since = now() - interval '20 minutes' WHERE id = 'never'`)
	genExec(t, s, `UPDATE nodes SET command_output_since = now() - interval '2 hours' WHERE id IN ('live', 'expired', 'released', 'stale')`)
	for _, id := range []string{"live", "expired", "released", "stale"} {
		lease, err := s.AcquireCollector(ctx, id, "logs", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		switch id {
		case "released":
			if err := s.ReleaseCollector(ctx, id, lease.Token); err != nil {
				t.Fatal(err)
			}
			collectorExpire(t, s, id, 15*time.Minute)
		case "expired":
			collectorExpire(t, s, id, 25*time.Minute)
		case "stale":
			collectorExpire(t, s, id, 3*time.Hour)
		}
	}

	gaps, err := s.CollectorGaps(ctx, 5*time.Minute, fresh)
	if err != nil {
		t.Fatalf("gaps: %v", err)
	}
	var got []string
	for _, g := range gaps {
		got = append(got, g.NodeID)
	}
	// Oldest gap first: expired (25 min), never (20 min), released (15 min).
	want := []string{"expired", "never", "released"}
	if len(got) != len(want) {
		t.Fatalf("gaps = %v, want %v (a stale node, a live lease, a young node or a node without the feature must not be listed)", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("gaps = %v, want %v", got, want)
		}
	}
	if since := gaps[1].Since; time.Since(since) < 19*time.Minute || time.Since(since) > 21*time.Minute {
		t.Fatalf("a node without a lease counts from its feature time, got %v ago", time.Since(since))
	}
	if since := gaps[0].Since; time.Since(since) < 24*time.Minute || time.Since(since) > 26*time.Minute {
		t.Fatalf("a node with an expired lease counts from its end, got %v ago", time.Since(since))
	}

	// A longer wait leaves out the younger gaps; the same node reports again
	// after a reconnect, which puts it back.
	gaps, err = s.CollectorGaps(ctx, 22*time.Minute, fresh)
	if err != nil || len(gaps) != 1 || gaps[0].NodeID != "expired" {
		t.Fatalf("22 minutes: %+v %v", gaps, err)
	}
	collectorNode(t, s, "stale", co, time.Now())
	gaps, err = s.CollectorGaps(ctx, 5*time.Minute, fresh)
	if err != nil || len(gaps) != 4 {
		t.Fatalf("after the stale node reconnected: %+v %v, want 4", gaps, err)
	}
	// A node that disconnected again (the hub's epoch mark) is left out.
	if err := s.TouchNodeSeen(ctx, "stale", time.Unix(0, 0)); err != nil {
		t.Fatal(err)
	}
	if gaps, err = s.CollectorGaps(ctx, 5*time.Minute, fresh); err != nil || len(gaps) != 3 {
		t.Fatalf("after the stale node disconnected: %+v %v, want 3", gaps, err)
	}
	// A negative age is read as zero, and nothing changed in the database.
	if _, err := s.CollectorGaps(ctx, -time.Hour, fresh); err != nil {
		t.Fatal(err)
	}
}

// TestNodeCommandOutputSince: the trigger on nodes.features keeps the time the
// node first said command_output, without help from the writers of features.
func TestNodeCommandOutputSince(t *testing.T) {
	s := dbtestOpen(t)
	since := func() *time.Time {
		t.Helper()
		var at *time.Time
		if err := s.Pool().QueryRow(t.Context(), `SELECT command_output_since FROM nodes WHERE id = 'node-a'`).Scan(&at); err != nil {
			t.Fatal(err)
		}
		return at
	}
	collectorNode(t, s, "node-a", []string{db.FeatureGuestCalls}, time.Now())
	if since() != nil {
		t.Fatal("since set without the feature")
	}
	collectorNode(t, s, "node-a", []string{db.FeatureGuestCalls, "command_output"}, time.Now())
	first := since()
	if first == nil || time.Since(*first) > time.Minute {
		t.Fatalf("since after the feature appeared: %v", first)
	}
	// Move it back, then report again with the feature: it stays.
	genExec(t, s, `UPDATE nodes SET command_output_since = now() - interval '1 hour' WHERE id = 'node-a'`)
	old := since()
	collectorNode(t, s, "node-a", []string{"command_output"}, time.Now())
	if again := since(); again == nil || !again.Equal(*old) {
		t.Fatalf("since moved on a report that kept the feature: %v, want %v", again, old)
	}
	// Losing the feature clears it; gaining it again starts a new time.
	collectorNode(t, s, "node-a", nil, time.Now())
	if since() != nil {
		t.Fatal("since kept after the feature went away")
	}
	collectorNode(t, s, "node-a", []string{"command_output"}, time.Now())
	if back := since(); back == nil || !back.After(*old) {
		t.Fatalf("since after regaining the feature: %v", back)
	}
	// A node first seen with the feature has a time at once.
	collectorNode(t, s, "node-b", []string{"command_output"}, time.Now())
	var n int64 = count(t, s, `SELECT count(*) FROM nodes WHERE id = 'node-b' AND command_output_since IS NOT NULL`)
	if n != 1 {
		t.Fatal("a new node with the feature has no since")
	}
}
