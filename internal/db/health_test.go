package db_test

// Sandbox health persistence against PostgreSQL. These tests need
// BBRAFT_TEST_DATABASE_URL and skip without it.

import (
	"encoding/json/v2"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

func healthFence(sbx db.Sandbox) db.HealthFence {
	return db.HealthFence{
		Owner: sbx.OwnerID, SandboxID: sbx.ID,
		NodeID: *sbx.NodeID, LifecycleGeneration: sbx.LifecycleGeneration,
	}
}

func healthRead(t *testing.T, s *db.Store, sbx db.Sandbox) db.Sandbox {
	t.Helper()
	got, err := s.SandboxAny(t.Context(), sbx.OwnerID, sbx.ID)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func healthEvents(t *testing.T, s *db.Store, sandboxID, eventType string) int64 {
	t.Helper()
	return count(t, s, `SELECT count(*) FROM sandbox_events WHERE sandbox_id = $1 AND type = $2`, sandboxID, eventType)
}

// healthEventData reads the data of the sandbox's newest event of eventType;
// a null member is a nil value.
func healthEventData(t *testing.T, s *db.Store, sandboxID, eventType string) map[string]any {
	t.Helper()
	var data string
	if err := s.Pool().QueryRow(t.Context(), `SELECT data::text FROM sandbox_events
		WHERE sandbox_id = $1 AND type = $2 ORDER BY id DESC LIMIT 1`,
		sandboxID, eventType).Scan(&data); err != nil {
		t.Fatal(err)
	}
	var members map[string]any
	if err := json.Unmarshal([]byte(data), &members); err != nil {
		t.Fatalf("event data %s: %v", data, err)
	}
	return members
}

// healthDegraded is a ready sandbox on node-a that is degraded.
func healthDegraded(t *testing.T, s *db.Store) db.Sandbox {
	t.Helper()
	sbx := rawPortSandbox(t, s)
	marked, err := s.MarkDegraded(t.Context(), healthFence(sbx), "network_unreachable", time.Now())
	if err != nil || !marked {
		t.Fatalf("mark degraded: %t, %v", marked, err)
	}
	return healthRead(t, s, sbx)
}

func TestSandboxHealthDegradeAndRecover(t *testing.T) {
	s := dbtestOpen(t)
	sbx := rawPortSandbox(t, s)
	if sbx.Degraded != nil {
		t.Fatalf("a new sandbox is degraded: %+v", sbx.Degraded)
	}
	since := time.Now().Add(-time.Minute).Truncate(time.Millisecond)

	for i, want := range []bool{true, false} { // the second write changes nothing
		marked, err := s.MarkDegraded(t.Context(), healthFence(sbx), "network_unreachable", since)
		if err != nil || marked != want {
			t.Fatalf("mark degraded #%d: %t, %v; want %t", i+1, marked, err, want)
		}
	}
	got := healthRead(t, s, sbx)
	if d := got.Degraded; d == nil || d.Reason != "network_unreachable" || !d.Since.Equal(since) {
		t.Fatalf("degraded = %+v, want network_unreachable since %v", got.Degraded, since)
	}
	if got.Version != sbx.Version {
		t.Fatalf("version moved from %d to %d", sbx.Version, got.Version)
	}
	if n := healthEvents(t, s, sbx.ID, db.EventSandboxDegraded); n != 1 {
		t.Fatalf("degraded events = %d, want 1", n)
	}
	wantData := map[string]any{"state": "ready", "reason": "network_unreachable"}
	if data := healthEventData(t, s, sbx.ID, db.EventSandboxDegraded); !maps.Equal(data, wantData) {
		t.Fatalf("degraded event data = %v, want %v", data, wantData)
	}

	// The recovery event names the state the sandbox is in by then.
	sbx = rawPortMove(t, s, got, db.StateRunning)
	for i, want := range []bool{true, false} {
		marked, err := s.MarkRecovered(t.Context(), healthFence(sbx))
		if err != nil || marked != want {
			t.Fatalf("mark recovered #%d: %t, %v; want %t", i+1, marked, err, want)
		}
	}
	if got := healthRead(t, s, sbx); got.Degraded != nil || got.Version != sbx.Version {
		t.Fatalf("after recovery: degraded=%+v version=%d", got.Degraded, got.Version)
	}
	if n := healthEvents(t, s, sbx.ID, db.EventSandboxRecovered); n != 1 {
		t.Fatalf("recovered events = %d, want 1", n)
	}
	wantData = map[string]any{"state": "running"}
	if data := healthEventData(t, s, sbx.ID, db.EventSandboxRecovered); !maps.Equal(data, wantData) {
		t.Fatalf("recovered event data = %v, want %v", data, wantData)
	}
}

func TestSandboxHealthWithoutReasonOrTime(t *testing.T) {
	s := dbtestOpen(t)
	sbx := rawPortSandbox(t, s)
	before := time.Now().Add(-time.Minute)
	if marked, err := s.MarkDegraded(t.Context(), healthFence(sbx), "", time.Time{}); err != nil || !marked {
		t.Fatalf("mark degraded: %t, %v", marked, err)
	}
	d := healthRead(t, s, sbx).Degraded
	if d == nil || d.Reason != "" || d.Since.Before(before) {
		t.Fatalf("degraded = %+v, want no reason, since now", d)
	}
	wantData := map[string]any{"state": "ready", "reason": nil}
	if data := healthEventData(t, s, sbx.ID, db.EventSandboxDegraded); !maps.Equal(data, wantData) {
		t.Fatalf("event data = %v, want %v", data, wantData)
	}
}

// A report about another boot, node or owner changes nothing.
func TestSandboxHealthStaleWriteRefused(t *testing.T) {
	s := dbtestOpen(t)
	sbx := rawPortSandbox(t, s)
	stale := map[string]func(*db.HealthFence){
		"older generation": func(f *db.HealthFence) { f.LifecycleGeneration-- },
		"newer generation": func(f *db.HealthFence) { f.LifecycleGeneration++ },
		"other node":       func(f *db.HealthFence) { f.NodeID = "node-b" },
		"other owner":      func(f *db.HealthFence) { f.Owner = owner(t, s) },
	}
	for name, change := range stale {
		f := healthFence(sbx)
		change(&f)
		if marked, err := s.MarkDegraded(t.Context(), f, "network_unreachable", time.Now()); err != nil || marked {
			t.Errorf("degrade, %s: %t, %v", name, marked, err)
		}
	}
	if got := healthRead(t, s, sbx); got.Degraded != nil {
		t.Fatalf("a stale write degraded the sandbox: %+v", got.Degraded)
	}

	if marked, err := s.MarkDegraded(t.Context(), healthFence(sbx), "network_unreachable", time.Now()); err != nil || !marked {
		t.Fatalf("mark degraded: %t, %v", marked, err)
	}
	for name, change := range stale {
		f := healthFence(sbx)
		change(&f)
		if marked, err := s.MarkRecovered(t.Context(), f); err != nil || marked {
			t.Errorf("recover, %s: %t, %v", name, marked, err)
		}
	}
	if got := healthRead(t, s, sbx); got.Degraded == nil {
		t.Fatal("a stale write recovered the sandbox")
	}
	if n := healthEvents(t, s, sbx.ID, db.EventSandboxRecovered); n != 0 {
		t.Fatalf("recovered events = %d, want 0", n)
	}

	// After a stop is accepted, the observed boot is over.
	if _, _, _, _, err := s.AcceptSandboxStop(t.Context(), sbx.OwnerID, sbx.ID, false); err != nil {
		t.Fatal(err)
	}
	if marked, err := s.MarkDegraded(t.Context(), healthFence(sbx), "network_unreachable", time.Now()); err != nil || marked {
		t.Errorf("degrade after a stop: %t, %v", marked, err)
	}
	if n := healthEvents(t, s, sbx.ID, db.EventSandboxDegraded); n != 1 {
		t.Fatalf("degraded events = %d, want 1", n)
	}
}

func TestSandboxHealthWriteNeedsOwner(t *testing.T) {
	s := dbtestOpen(t)
	f := db.HealthFence{SandboxID: "bx_23456789", NodeID: "node-a"}
	if _, err := s.MarkDegraded(t.Context(), f, "", time.Time{}); !errors.Is(err, db.ErrNoOwner) {
		t.Errorf("degrade without an owner: %v", err)
	}
	if _, err := s.MarkRecovered(t.Context(), f); !errors.Is(err, db.ErrNoOwner) {
		t.Errorf("recover without an owner: %v", err)
	}
}

// Each case pins one clause of the WHEN of the trigger sandboxes_clear_health:
// whatever ends the boot clears health, and records no recovery.
func TestSandboxHealthClearedWhenTheBootEnds(t *testing.T) {
	tests := map[string]func(*testing.T, *db.Store, db.Sandbox){
		"stop": func(t *testing.T, s *db.Store, sbx db.Sandbox) {
			if _, _, _, _, err := s.AcceptSandboxStop(t.Context(), sbx.OwnerID, sbx.ID, false); err != nil {
				t.Fatal(err)
			}
		},
		"error": func(t *testing.T, s *db.Store, sbx db.Sandbox) {
			rawPortMove(t, s, sbx, db.StateError)
		},
		// An accepted deletion sets deleted_at and leaves the state alone.
		"deletion": func(t *testing.T, s *db.Store, sbx db.Sandbox) {
			if _, _, err := s.AcceptSandboxDeletion(t.Context(), sbx.OwnerID, sbx.ID, db.DeletionExplicit); err != nil {
				t.Fatal(err)
			}
		},
		"node change": func(t *testing.T, s *db.Store, sbx db.Sandbox) {
			genExec(t, s, `UPDATE sandboxes SET node_id = 'node-b' WHERE id = $1`, sbx.ID)
		},
		"new generation": func(t *testing.T, s *db.Store, sbx db.Sandbox) {
			genExec(t, s, `UPDATE sandboxes SET lifecycle_generation = lifecycle_generation + 1 WHERE id = $1`, sbx.ID)
		},
	}
	for name, end := range tests {
		t.Run(name, func(t *testing.T) {
			s := dbtestOpen(t)
			sbx := healthDegraded(t, s)
			end(t, s, sbx)
			if got := healthRead(t, s, sbx); got.Degraded != nil {
				t.Fatalf("health kept: %+v", got.Degraded)
			}
			if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE id = $1
				AND (health IS NOT NULL OR health_reason IS NOT NULL OR degraded_since IS NOT NULL)`, sbx.ID); n != 0 {
				t.Fatal("a health column survived")
			}
			if n := healthEvents(t, s, sbx.ID, db.EventSandboxRecovered); n != 0 {
				t.Fatalf("recovered events = %d, want 0", n)
			}
		})
	}
}

// Moves between the running states and writes that keep the boot, a recover
// among them, keep health.
func TestSandboxHealthKeptWhileTheBootLasts(t *testing.T) {
	s := dbtestOpen(t)
	sbx := healthDegraded(t, s)
	want := *sbx.Degraded
	check := func(stage string) {
		t.Helper()
		got := healthRead(t, s, sbx).Degraded
		if got == nil || got.Reason != want.Reason || !got.Since.Equal(want.Since) {
			t.Fatalf("%s: degraded = %+v, want %+v", stage, got, want)
		}
	}
	for _, to := range []db.SandboxState{db.StateIdle, db.StateRunning, db.StateReady} {
		sbx = rawPortMove(t, s, sbx, to)
		check("move to " + string(to))
	}
	recovering, err := s.AcceptRecover(t.Context(), sbx.OwnerID, sbx.ID, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if recovering.LastRecoverAt == nil || recovering.LifecycleGeneration != sbx.LifecycleGeneration {
		t.Fatalf("recover did not keep the generation: %+v", recovering)
	}
	check("recover")
}

func TestHealthTargets(t *testing.T) {
	s := dbtestOpen(t)
	degraded := healthDegraded(t, s)
	healthy := rawPortMove(t, s, create(t, s, db.CreateSandboxParams{NodeID: "node-a"}).Sandbox, db.StateIdle)
	create(t, s, db.CreateSandboxParams{NodeID: "node-a"}) // still provisioning
	rawPortMove(t, s, create(t, s, db.CreateSandboxParams{NodeID: "node-b"}).Sandbox, db.StateReady)
	deleted := rawPortMove(t, s, create(t, s, db.CreateSandboxParams{NodeID: "node-a"}).Sandbox, db.StateReady)
	if _, _, err := s.AcceptSandboxDeletion(t.Context(), deleted.OwnerID, deleted.ID, db.DeletionExplicit); err != nil {
		t.Fatal(err)
	}

	got, err := s.HealthTargets(t.Context(), "node-a")
	if err != nil {
		t.Fatal(err)
	}
	target := func(sbx db.Sandbox, isDegraded bool) db.HealthTarget {
		return db.HealthTarget{
			Owner: sbx.OwnerID, SandboxID: sbx.ID,
			LifecycleGeneration: sbx.LifecycleGeneration, Degraded: isDegraded,
		}
	}
	want := []db.HealthTarget{target(degraded, true), target(healthy, false)}
	if want[0].SandboxID > want[1].SandboxID {
		slices.Reverse(want)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("targets = %+v, want %+v", got, want)
	}
}

// TestSandboxHealthMigrationDownUp rolls the health migration back over a
// degraded sandbox and applies it again.
func TestSandboxHealthMigrationDownUp(t *testing.T) {
	s := dbtestOpen(t)
	sbx := healthDegraded(t, s)
	version := hydrMigrationVersion(t, "_phase3_health.sql")

	check := func(stage string, columns, functions int64) {
		t.Helper()
		if n := count(t, s, `SELECT count(*) FROM information_schema.columns
			WHERE table_schema = current_schema() AND table_name = 'sandboxes'
			AND column_name IN ('health', 'health_reason', 'degraded_since')`); n != columns {
			t.Fatalf("%s: health columns = %d, want %d", stage, n, columns)
		}
		if n := count(t, s, `SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
			WHERE n.nspname = current_schema() AND p.proname = 'bbraft_clear_health'`); n != functions {
			t.Fatalf("%s: clear functions = %d, want %d", stage, n, functions)
		}
	}
	check("up", 3, 1)
	if err := snapshotMigrateDownTo(t, s, version-1); err != nil {
		t.Fatalf("down: %v", err)
	}
	check("down", 0, 0)
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
	check("up again", 3, 1)
	if got := healthRead(t, s, sbx); got.Degraded != nil {
		t.Fatalf("health after down/up: %+v", got.Degraded)
	}
}
