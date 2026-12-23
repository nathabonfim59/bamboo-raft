package db_test

// The memory view and erase of the owner's API (Phase 5 B7) on real
// PostgreSQL. Gated by BBRAFT_TEST_DATABASE_URL through dbtest.Open. Helpers
// carry the memView prefix.

import (
	"errors"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// memViewKept makes a sandbox with a kept snapshot and returns both ids.
func memViewKept(t *testing.T, s *db.Store, own uuid.UUID) (sandboxID, memoryID string) {
	t.Helper()
	memSRNode(t, s, true)
	sbx := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	if _, _, _, _, err := s.AcceptSandboxSuspend(t.Context(), own, sbx.ID, false, db.MemorySettings{Enabled: true, Expiry: time.Hour}); err != nil {
		t.Fatal(err)
	}
	row, ok, err := s.MemoryOf(t.Context(), own, sbx.ID)
	if err != nil || !ok {
		t.Fatalf("no row (%v)", err)
	}
	if err := s.MarkMemoryKept(t.Context(), row.MemoryID, 4096, time.Now()); err != nil {
		t.Fatal(err)
	}
	return sbx.ID, row.MemoryID
}

// memViewDrops counts the queued drop jobs of a sandbox.
func memViewDrops(t *testing.T, s *db.Store, sandboxID string) int {
	t.Helper()
	var n int
	if err := s.Pool().QueryRow(t.Context(),
		`SELECT count(*) FROM jobs WHERE sandbox_id = $1 AND kind = 'sandbox.memory_drop'`, sandboxID).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// TestMemViewReadAndOwner: the view of no row, a pending, a kept row; another
// owner's sandbox and an unknown one are ErrNotFound on read and erase, and
// the erase of a foreign sandbox leaves the row.
func TestMemViewReadAndOwner(t *testing.T) {
	s := dbtestOpen(t)
	own, other := owner(t, s), owner(t, s)
	memSRNode(t, s, true)
	plain := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	v, err := s.SandboxMemory(t.Context(), own, plain.ID)
	if err != nil || v.Snapshot != nil || v.Refused != "" || v.RestoredFrom != "" {
		t.Fatalf("no row: %+v (%v)", v, err)
	}
	sandboxID, memoryID := memViewKept(t, s, own)
	v, err = s.SandboxMemory(t.Context(), own, sandboxID)
	if err != nil || v.Snapshot == nil || v.Snapshot.MemoryID != memoryID || v.Snapshot.State != db.MemoryKept ||
		v.Snapshot.SizeBytes == nil || *v.Snapshot.SizeBytes != 4096 {
		t.Fatalf("kept: %+v (%v)", v, err)
	}
	for _, id := range []string{sandboxID, "bx_unknown"} {
		if _, err := s.SandboxMemory(t.Context(), other, id); !errors.Is(err, db.ErrNotFound) {
			t.Errorf("read of %s by another owner: %v", id, err)
		}
		if _, err := s.EraseSandboxMemory(t.Context(), other, id); !errors.Is(err, db.ErrNotFound) {
			t.Errorf("erase of %s by another owner: %v", id, err)
		}
	}
	if _, ok, _ := s.MemoryOf(t.Context(), own, sandboxID); !ok {
		t.Error("another owner's erase took the row")
	}
	if n := memViewDrops(t, s, sandboxID); n != 0 {
		t.Errorf("drop jobs after refused erases = %d", n)
	}
}

// TestMemViewErase: the erase takes a kept row, records erased during erase,
// queues one drop job and answers the view after it; a repeat, and an erase of
// a sandbox with no row, change nothing (no refusal, no job). A resuming row
// is erased as well.
func TestMemViewErase(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	sandboxID, _ := memViewKept(t, s, own)
	v, err := s.EraseSandboxMemory(t.Context(), own, sandboxID)
	if err != nil || v.Snapshot != nil || v.Refused != db.MemoryRefusedErased || v.RefusedDuring != db.MemoryDuringErase || v.RefusedAt == nil {
		t.Fatalf("erase: %+v (%v)", v, err)
	}
	if n := memViewDrops(t, s, sandboxID); n != 1 {
		t.Fatalf("drop jobs = %d, want 1", n)
	}
	again, err := s.EraseSandboxMemory(t.Context(), own, sandboxID)
	if err != nil || again.Refused != db.MemoryRefusedErased || memViewDrops(t, s, sandboxID) != 1 {
		t.Fatalf("repeat: %+v (%v) drops %d", again, err, memViewDrops(t, s, sandboxID))
	}

	// No row: nothing is recorded, not even over an older refusal.
	plain := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	v, err = s.EraseSandboxMemory(t.Context(), own, plain.ID)
	if err != nil || v.Snapshot != nil || v.Refused != "" || memViewDrops(t, s, plain.ID) != 0 {
		t.Fatalf("erase with no row: %+v (%v) drops %d", v, err, memViewDrops(t, s, plain.ID))
	}

	// A resuming row (a resume's accept took it) is erased too.
	resumingSandbox, _ := memSRResumingRow(t, s, own)
	v, err = s.EraseSandboxMemory(t.Context(), own, resumingSandbox)
	if err != nil || v.Snapshot != nil || memViewDrops(t, s, resumingSandbox) != 1 {
		t.Fatalf("erase of a resuming row: %+v (%v) drops %d", v, err, memViewDrops(t, s, resumingSandbox))
	}
}
