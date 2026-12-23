package db_test

// Fixes from the M2 review (B6F) on real PostgreSQL: a resume refuses and
// erases an expired snapshot (the database's clock) and one whose account
// turned zero data retention on since the suspend; a suspend of a sandbox that
// is stopping or stopped records not_running, and a repeat of a suspend keeps
// its own record; EnqueueMemoryDrop queues a drop job without a row. Gated by
// BBRAFT_TEST_DATABASE_URL through dbtest.Open. Helpers carry the m2fix
// prefix; the memSR helpers are memory_suspend_pg_test.go's.

import (
	"encoding/json/v2"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// m2fixRefusal reads the sandbox's memory refusal and where it happened.
func m2fixRefusal(t *testing.T, s *db.Store, sandboxID string) (refused, during string) {
	t.Helper()
	if err := s.Pool().QueryRow(t.Context(), `
		SELECT COALESCE(memory_refused, ''), COALESCE(memory_refused_during, '') FROM sandboxes WHERE id = $1`,
		sandboxID).Scan(&refused, &during); err != nil {
		t.Fatal(err)
	}
	return refused, during
}

// m2fixKeptSuspend suspends a fresh sandbox on a memory node and marks its
// snapshot kept; the stop is still active (archiving), so a resume takes it
// over. It returns the sandbox, the stop and the memory id.
func m2fixKeptSuspend(t *testing.T, s *db.Store, own uuid.UUID) (string, string, string) {
	t.Helper()
	sbx := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	genExec(t, s, `UPDATE jobs SET state = 'done' WHERE sandbox_id = $1 AND kind = 'sandbox.provision'`, sbx.ID)
	op, _, _, _, err := s.AcceptSandboxSuspend(t.Context(), own, sbx.ID, false,
		db.MemorySettings{Enabled: true, Expiry: time.Hour})
	if err != nil {
		t.Fatalf("suspend: %v", err)
	}
	row, ok, err := s.MemoryOf(t.Context(), own, sbx.ID)
	if err != nil || !ok {
		t.Fatalf("no row after the suspend (%v)", err)
	}
	if err := s.MarkMemoryKept(t.Context(), row.MemoryID, 4096, time.Now()); err != nil {
		t.Fatal(err)
	}
	return sbx.ID, op.ID, row.MemoryID
}

// TestM2fixResumeRefusesSnapshot (review findings 1 and 5): a kept snapshot
// whose expiry has passed by the database's clock, or whose account turned
// zero data retention on after the suspend, is not taken by the resume: the
// job carries no memory id, the row is erased with one drop job, and the
// sandbox records the reason during resume. The control resume takes it.
func TestM2fixResumeRefusesSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(t *testing.T, s *db.Store, own uuid.UUID, memoryID string)
		reason string
	}{
		{"usable", func(*testing.T, *db.Store, uuid.UUID, string) {}, ""},
		{"expired", func(t *testing.T, s *db.Store, _ uuid.UUID, memoryID string) {
			genExec(t, s, `UPDATE memory_snapshots SET expires_at = now() - interval '1 second' WHERE memory_id = $1`, memoryID)
		}, db.MemoryRefusedExpired},
		{"expires now", func(t *testing.T, s *db.Store, _ uuid.UUID, memoryID string) {
			// expires_at <= now(): the database's clock at the resume is
			// later than this statement's.
			genExec(t, s, `UPDATE memory_snapshots SET expires_at = now() WHERE memory_id = $1`, memoryID)
		}, db.MemoryRefusedExpired},
		{"zero data retention on", func(t *testing.T, s *db.Store, own uuid.UUID, _ string) {
			if _, err := s.SetRetention(t.Context(), own, db.RetentionZDR, true); err != nil {
				t.Fatal(err)
			}
		}, db.MemoryRefusedNotAllowed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := dbtestOpen(t)
			memSRNode(t, s, true)
			own := owner(t, s)
			sandboxID, stopID, memoryID := m2fixKeptSuspend(t, s, own)
			tc.change(t, s, own, memoryID)
			// A ZDR hook may have erased the row already: then the resume
			// has nothing to decide and the hook's record stands.
			_, before, err := s.MemoryOf(t.Context(), own, sandboxID)
			if err != nil {
				t.Fatal(err)
			}
			acc, err := s.AcceptSandboxResume(t.Context(), db.ResumeParams{
				Owner: own, SandboxID: sandboxID, SupersedeStopID: stopID, MemorySnapshots: true,
			})
			if err != nil {
				t.Fatalf("resume: %v", err)
			}
			var p db.ResumePayload
			if err := json.Unmarshal([]byte(acc.Job.Payload), &p); err != nil {
				t.Fatal(err)
			}
			row, ok, err := s.MemoryOf(t.Context(), own, sandboxID)
			if err != nil {
				t.Fatal(err)
			}
			if tc.reason == "" {
				if p.MemoryID != memoryID || !ok || row.State != db.MemoryResuming {
					t.Fatalf("usable snapshot: job memory %q, row %v %s; want %s taken", p.MemoryID, ok, row.State, memoryID)
				}
				return
			}
			if p.MemoryID != "" || ok {
				t.Fatalf("job memory %q, row left %v; want none of either", p.MemoryID, ok)
			}
			if n := memSRDropJobsFor(t, s, memoryID); n != 1 {
				t.Fatalf("%d drop jobs, want 1", n)
			}
			if !before {
				return
			}
			if refused, during := m2fixRefusal(t, s, sandboxID); refused != tc.reason || during != db.MemoryDuringResume {
				t.Fatalf("refusal %q during %q, want %q during resume", refused, during, tc.reason)
			}
		})
	}
}

// TestM2fixSuspendNotRunning (review nit): a suspend of a sandbox that a
// plain stop is stopping, or that is stopped, keeps nothing and records
// not_running during suspend, so the memory record is not stale. A repeat of
// a suspend keeps its row and records nothing.
func TestM2fixSuspendNotRunning(t *testing.T) {
	set := db.MemorySettings{Enabled: true, Expiry: time.Hour}
	t.Run("archiving by a plain stop", func(t *testing.T) {
		s := dbtestOpen(t)
		memSRNode(t, s, true)
		own := owner(t, s)
		sbx := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
		stop, _, _, _, err := s.AcceptSandboxStop(t.Context(), own, sbx.ID, false)
		if err != nil {
			t.Fatal(err)
		}
		op, _, _, created, err := s.AcceptSandboxSuspend(t.Context(), own, sbx.ID, false, set)
		if err != nil || created || op.ID != stop.ID {
			t.Fatalf("suspend over a stop: %s created %v (%v), want the stop %s", op.ID, created, err, stop.ID)
		}
		if refused, during := m2fixRefusal(t, s, sbx.ID); refused != db.MemoryRefusedNotRunning || during != db.MemoryDuringSuspend {
			t.Fatalf("refusal %q during %q, want not_running during suspend", refused, during)
		}
		if _, ok, _ := s.MemoryOf(t.Context(), own, sbx.ID); ok {
			t.Fatal("a suspend over a stop made a row")
		}
	})
	t.Run("archived", func(t *testing.T) {
		s := dbtestOpen(t)
		memSRNode(t, s, true)
		own := owner(t, s)
		sbx := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
		if _, _, _, _, err := s.AcceptSandboxStop(t.Context(), own, sbx.ID, false); err != nil {
			t.Fatal(err)
		}
		genExec(t, s, `UPDATE sandboxes SET state = 'archived' WHERE id = $1`, sbx.ID)
		if _, _, _, created, err := s.AcceptSandboxSuspend(t.Context(), own, sbx.ID, false, set); err != nil || created {
			t.Fatalf("suspend of an archived sandbox: created %v (%v)", created, err)
		}
		if refused, during := m2fixRefusal(t, s, sbx.ID); refused != db.MemoryRefusedNotRunning || during != db.MemoryDuringSuspend {
			t.Fatalf("refusal %q during %q, want not_running during suspend", refused, during)
		}
	})
	t.Run("repeat of a suspend", func(t *testing.T) {
		s := dbtestOpen(t)
		memSRNode(t, s, true)
		own := owner(t, s)
		sbx := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
		first, _, _, _, err := s.AcceptSandboxSuspend(t.Context(), own, sbx.ID, false, set)
		if err != nil {
			t.Fatal(err)
		}
		again, _, _, created, err := s.AcceptSandboxSuspend(t.Context(), own, sbx.ID, false, set)
		if err != nil || created || again.ID != first.ID {
			t.Fatalf("repeat: %s created %v (%v)", again.ID, created, err)
		}
		if refused, _ := m2fixRefusal(t, s, sbx.ID); refused != "" {
			t.Fatalf("a repeat recorded %q", refused)
		}
		if _, ok, _ := s.MemoryOf(t.Context(), own, sbx.ID); !ok {
			t.Fatal("a repeat lost the row")
		}
	})
}

// TestM2fixEnqueueMemoryDrop (review finding 2): the drop job for a file
// whose row is gone carries the node and the memory id, the same payload an
// erase writes, and touches no row.
func TestM2fixEnqueueMemoryDrop(t *testing.T) {
	s := dbtestOpen(t)
	memSRNode(t, s, true)
	own := owner(t, s)
	sbx := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	memoryID := uuid.NewV7().String()
	if err := s.EnqueueMemoryDrop(t.Context(), own, sbx.ID, "node-a", memoryID); err != nil {
		t.Fatal(err)
	}
	if n := memSRDropJobsFor(t, s, memoryID); n != 1 {
		t.Fatalf("%d drop jobs, want 1", n)
	}
	var node string
	if err := s.Pool().QueryRow(t.Context(),
		`SELECT payload->>'NodeID' FROM jobs WHERE kind = $1 AND payload->>'MemoryID' = $2`,
		db.JobMemoryDrop, memoryID).Scan(&node); err != nil || node != "node-a" {
		t.Fatalf("drop job node %q (%v)", node, err)
	}
	if refused, _ := m2fixRefusal(t, s, sbx.ID); refused != "" {
		t.Fatalf("the drop recorded %q on the sandbox", refused)
	}
}
