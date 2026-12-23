package db_test

// lastResume on real PostgreSQL: a resume that carried no memory id records
// "disk" through RecordResumeFromDisk and keeps the sandbox's refusal as it
// was. Gated by BBRAFT_TEST_DATABASE_URL through dbtest.Open. Helpers carry
// the memLR prefix; m2fixKeptSuspend is memory_m2fix_pg_test.go's.

import (
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// memLRColumns is a sandbox's memory columns, the times included.
type memLRColumns struct {
	restoredFrom, refused, during string
	restoredAt, refusedAt         *time.Time
}

func memLRRead(t *testing.T, s *db.Store, sandboxID string) memLRColumns {
	t.Helper()
	var c memLRColumns
	if err := s.Pool().QueryRow(t.Context(), `
		SELECT COALESCE(memory_restored_from, ''), COALESCE(memory_refused, ''),
			COALESCE(memory_refused_during, ''), memory_restored_at, memory_refused_at
		FROM sandboxes WHERE id = $1`, sandboxID).
		Scan(&c.restoredFrom, &c.refused, &c.during, &c.restoredAt, &c.refusedAt); err != nil {
		t.Fatal(err)
	}
	return c
}

// memLRSandbox is a fresh sandbox with no memory snapshot, on node-a (a
// memory node), which it registers first: create places it there.
func memLRSandbox(t *testing.T, s *db.Store, own uuid.UUID) string {
	t.Helper()
	memSRNode(t, s, true)
	return create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox.ID
}

// TestMemLastResumeDiskRecord: a resume without a snapshot sets
// memory_restored_from to disk (and its time) on a sandbox that had none, and a
// repeat records it again.
func TestMemLastResumeDiskRecord(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	id := memLRSandbox(t, s, own)
	if c := memLRRead(t, s, id); c.restoredFrom != "" || c.restoredAt != nil {
		t.Fatalf("a new sandbox has %+v", c)
	}
	if err := s.RecordResumeFromDisk(t.Context(), own, id); err != nil {
		t.Fatal(err)
	}
	first := memLRRead(t, s, id)
	if first.restoredFrom != db.MemoryRestoredDisk || first.restoredAt == nil || first.refused != "" {
		t.Fatalf("after the record: %+v, want disk, a time and no refusal", first)
	}
	if err := s.RecordResumeFromDisk(t.Context(), own, id); err != nil {
		t.Fatal(err)
	}
	second := memLRRead(t, s, id)
	if second.restoredFrom != db.MemoryRestoredDisk || !second.restoredAt.After(*first.restoredAt) {
		t.Fatalf("after the repeat: %+v, want disk with a later time than %v", second, first.restoredAt)
	}
}

// TestMemLastResumeKeepsRefusal: the record leaves a refusal (reason, during
// and time) as the accept or the suspend made it.
func TestMemLastResumeKeepsRefusal(t *testing.T) {
	for _, tc := range []struct {
		name   string
		refuse func(t *testing.T, s *db.Store, own uuid.UUID, id string)
		reason string
		during string
	}{
		{"during resume", func(t *testing.T, s *db.Store, own uuid.UUID, id string) {
			if err := s.ConsumeMemory(t.Context(), own, id, "", db.MemoryRestoredDisk, db.MemoryRefusedResources); err != nil {
				t.Fatal(err)
			}
		}, db.MemoryRefusedResources, db.MemoryDuringResume},
		{"during suspend", func(t *testing.T, s *db.Store, own uuid.UUID, id string) {
			// A suspend over a plain stop records not_running.
			if _, _, _, _, err := s.AcceptSandboxStop(t.Context(), own, id, false); err != nil {
				t.Fatal(err)
			}
			if _, _, _, _, err := s.AcceptSandboxSuspend(t.Context(), own, id, false,
				db.MemorySettings{Enabled: true, Expiry: time.Hour}); err != nil {
				t.Fatal(err)
			}
		}, db.MemoryRefusedNotRunning, db.MemoryDuringSuspend},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := dbtestOpen(t)
			own := owner(t, s)
			id := memLRSandbox(t, s, own)
			tc.refuse(t, s, own, id)
			before := memLRRead(t, s, id)
			if before.refused != tc.reason || before.during != tc.during || before.refusedAt == nil {
				t.Fatalf("the setup left %+v, want %s during %s", before, tc.reason, tc.during)
			}
			if err := s.RecordResumeFromDisk(t.Context(), own, id); err != nil {
				t.Fatal(err)
			}
			after := memLRRead(t, s, id)
			if after.restoredFrom != db.MemoryRestoredDisk {
				t.Fatalf("restored from %q, want disk", after.restoredFrom)
			}
			if after.refused != before.refused || after.during != before.during ||
				after.refusedAt == nil || !after.refusedAt.Equal(*before.refusedAt) {
				t.Fatalf("the refusal changed: %+v, was %+v", after, before)
			}
		})
	}
}

// TestMemLastResumeReplacesMemory: after a memory resume's record, a disk
// record replaces "memory" (the bug: it stayed).
func TestMemLastResumeReplacesMemory(t *testing.T) {
	s := dbtestOpen(t)
	memSRNode(t, s, true)
	own := owner(t, s)
	id, _, memoryID := m2fixKeptSuspend(t, s, own)
	if err := s.ConsumeMemory(t.Context(), own, id, memoryID, db.MemoryRestoredMemory, ""); err != nil {
		t.Fatal(err)
	}
	if c := memLRRead(t, s, id); c.restoredFrom != db.MemoryRestoredMemory {
		t.Fatalf("after the memory resume: %+v", c)
	}
	if err := s.RecordResumeFromDisk(t.Context(), own, id); err != nil {
		t.Fatal(err)
	}
	if c := memLRRead(t, s, id); c.restoredFrom != db.MemoryRestoredDisk || c.refused != "" {
		t.Fatalf("after the disk resume: %+v, want disk and no refusal", c)
	}
}
