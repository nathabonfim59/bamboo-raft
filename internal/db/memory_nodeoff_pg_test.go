package db_test

// A node that reports memory snapshots off (B13) on real PostgreSQL: with
// nothing held (memory_snapshot_bytes 0: a budget of 0 erased it all) the
// inventory writer erases every snapshot of the node, in any state, with the
// server's own reason node_disabled; one that still holds files (a key helper
// that failed) keeps its rows, and a resume that comes records node_disabled.
// Gated by BBRAFT_TEST_DATABASE_URL through dbtest.Open. Helpers carry the
// memEraseNodeOff prefix.

import (
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// memEraseNodeOffReport reports node-a's Info under key-1 with the feature on
// or off, holding bytes of snapshots.
func memEraseNodeOffReport(t *testing.T, s *db.Store, key string, feature bool, bytes uint64) {
	t.Helper()
	info := db.NodeInfo{
		ID: "node-a", CPUModel: "test-cpu", QEMUVersion: "9.2", DefaultImage: "img",
		Capacity: db.Resources{VCPUs: 64, MemoryMiB: 65536}, DiskFreeGiB: 1000, SeenAt: time.Now(),
		MemorySnapshotBytes: bytes,
	}
	if key != "" {
		info.MemoryKeyPublic, info.MemoryKeyID = make([]byte, 32), key
	}
	if feature {
		info.Features = []string{db.FeatureMemorySnapshots}
	}
	if err := s.UpsertNodeInfo(t.Context(), info); err != nil {
		t.Fatal(err)
	}
}

// memEraseNodeOffRows makes a kept, a pending and a resuming row on node-a.
// The pending suspend is accepted last: its stop job stays queued, and
// memEraseKept finalizes the oldest queued stop job as its own.
func memEraseNodeOffRows(t *testing.T, s *db.Store, own uuid.UUID) (kept, pending, resuming db.Sandbox, midKept, midPending, midResuming string) {
	t.Helper()
	kept = memEraseReady(t, s, own, "node-a")
	_, _, midKept = memEraseKept(t, s, own, kept.ID)
	resuming = memEraseReady(t, s, own, "node-a")
	_, _, midResuming = memEraseKept(t, s, own, resuming.ID)
	if _, err := s.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: own, SandboxID: resuming.ID, MemorySnapshots: true}); err != nil {
		t.Fatalf("accept resume: %v", err)
	}
	if row, ok, err := s.MemoryOf(t.Context(), own, resuming.ID); err != nil || !ok || row.State != db.MemoryResuming {
		t.Fatalf("resuming row: present %v state %s (%v)", ok, row.State, err)
	}
	pending = memEraseReady(t, s, own, "node-a")
	_, _, midPending = memEraseAccept(t, s, own, pending.ID)
	return
}

// TestMemEraseNodeDisabledErases: feature off and 0 bytes held erases every
// row of the node (kept, pending, resuming) with node_disabled and a drop job
// each, the same key id or not; another node keeps its row.
func TestMemEraseNodeDisabledErases(t *testing.T) {
	s, own := memEraseStore(t)
	// node-b's row is kept first: memEraseKept finalizes the oldest queued
	// stop job, which after memEraseNodeOffRows is the pending suspend's.
	b := memEraseReady(t, s, own, "node-b")
	_, _, midB := memEraseKept(t, s, own, b.ID)
	kept, pending, resuming, midK, midP, midR := memEraseNodeOffRows(t, s, own)
	memEraseNodeOffReport(t, s, "key-1", false, 0)
	memEraseGone(t, s, own, kept.ID, midK, "node-a", db.MemoryRefusedNodeDisabled)
	memEraseGone(t, s, own, pending.ID, midP, "node-a", db.MemoryRefusedNodeDisabled)
	memEraseGone(t, s, own, resuming.ID, midR, "node-a", db.MemoryRefusedNodeDisabled)
	memEraseKeeps(t, s, own, b.ID, midB)
}

// TestMemEraseNodeDisabledKeepsHeld: feature off with bytes held (the key
// helper failed) erases nothing, whether the node reports no key id or
// another one (the other-key rule is not run without the feature, so a fixable
// mistake does not destroy suspended RAM); a resume that comes boots the disk
// and its consume records node_disabled.
func TestMemEraseNodeDisabledKeepsHeld(t *testing.T) {
	for _, key := range []string{"", "key-2", "key-1"} {
		t.Run("key "+key, func(t *testing.T) {
			s, own := memEraseStore(t)
			kept, pending, resuming, midK, midP, midR := memEraseNodeOffRows(t, s, own)
			memEraseNodeOffReport(t, s, key, false, 4096)
			memEraseKeeps(t, s, own, kept.ID, midK)
			memEraseKeeps(t, s, own, pending.ID, midP)
			memEraseKeeps(t, s, own, resuming.ID, midR)
			// The resume's StartVM carried no memory (the node is off): the
			// consume records the server's reason and takes the row without a
			// drop job.
			if err := s.ConsumeMemory(t.Context(), own, resuming.ID, midR, db.MemoryRestoredDisk, db.MemoryRefusedNodeDisabled); err != nil {
				t.Fatal(err)
			}
			if _, ok, err := s.MemoryOf(t.Context(), own, resuming.ID); err != nil || ok {
				t.Fatalf("row after the consume: present %v (%v)", ok, err)
			}
			if refused, during := memEraseRefusal(t, s, resuming.ID); refused != db.MemoryRefusedNodeDisabled || during != db.MemoryDuringResume {
				t.Fatalf("refusal %q during %q, want node_disabled during resume", refused, during)
			}
			if n := memSRDropJobsFor(t, s, midR); n != 0 {
				t.Fatalf("%d drop jobs after a consume, want 0", n)
			}
		})
	}
}

// TestMemEraseNodeDisabledFeatureOnOtherKey: the node that reports the feature
// again under another key id still erases with version, not node_disabled.
func TestMemEraseNodeDisabledFeatureOnOtherKey(t *testing.T) {
	s, own := memEraseStore(t)
	kept, pending, resuming, midK, midP, midR := memEraseNodeOffRows(t, s, own)
	memEraseNodeOffReport(t, s, "key-2", true, 4096)
	memEraseGone(t, s, own, kept.ID, midK, "node-a", db.MemoryRefusedVersion)
	memEraseGone(t, s, own, pending.ID, midP, "node-a", db.MemoryRefusedVersion)
	memEraseGone(t, s, own, resuming.ID, midR, "node-a", db.MemoryRefusedVersion)
}
