package lifecycle_test

// The erase rules the lifecycle role runs (design §2.5, Phase 5 B8): the
// reaper erases expired and stale snapshots, and the VM reconcile erases a
// kept snapshot its node no longer holds. Each case starts from a snapshot
// kept for real (memoryDropCase: the suspend accept, the stop job, nodefake
// holding the RAM). PostgreSQL through dbtest.Open, so these skip unless
// BBRAFT_TEST_DATABASE_URL is set. Helpers carry the memErase prefix.

import (
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// memEraseExec runs one statement against the case's database.
func memEraseExec(t *testing.T, c *memoryDropCase, sql string, args ...any) {
	t.Helper()
	if _, err := c.r.store.Pool().Exec(t.Context(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

// memEraseDropJobs counts the drop jobs naming memoryID.
func memEraseDropJobs(t *testing.T, c *memoryDropCase, memoryID string) int64 {
	t.Helper()
	var n int64
	if err := c.r.store.Pool().QueryRow(t.Context(), `
		SELECT count(*) FROM jobs WHERE kind = $1 AND payload->>'MemoryID' = $2 AND payload->>'NodeID' = $3`,
		db.JobMemoryDrop, memoryID, c.node.id).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// memEraseGoneLC asserts that the case's snapshot memoryID was erased with
// reason: no row, one drop job for it on its node, reason during erase.
func memEraseGoneLC(t *testing.T, c *memoryDropCase, memoryID, reason string) {
	t.Helper()
	if _, ok, err := c.r.store.MemoryOf(t.Context(), c.r.own, c.sandbox); err != nil || ok {
		t.Errorf("row still present %v (%v)", ok, err)
	}
	if n := memEraseDropJobs(t, c, memoryID); n != 1 {
		t.Errorf("%d drop jobs for %s, want 1", n, memoryID)
	}
	var refused, during string
	if err := c.r.store.Pool().QueryRow(t.Context(), `
		SELECT COALESCE(memory_refused, ''), COALESCE(memory_refused_during, '') FROM sandboxes WHERE id = $1`,
		c.sandbox).Scan(&refused, &during); err != nil {
		t.Fatal(err)
	}
	if refused != reason || during != db.MemoryDuringErase {
		t.Errorf("refusal %q during %q, want %q during erase", refused, during, reason)
	}
}

// memEraseKeepsLC asserts that the case's snapshot is still kept and no drop
// job names it.
func memEraseKeepsLC(t *testing.T, c *memoryDropCase) {
	t.Helper()
	row, ok, err := c.r.store.MemoryOf(t.Context(), c.r.own, c.sandbox)
	if err != nil || !ok || row.MemoryID != c.memoryID {
		t.Errorf("row %s present %v (%v), want %s", row.MemoryID, ok, err, c.memoryID)
	}
	if n := memEraseDropJobs(t, c, c.memoryID); n != 0 {
		t.Errorf("%d drop jobs for a snapshot that stays", n)
	}
}

// TestMemEraseReaperExpiry: the reaper erases a snapshot one second past its
// expiry (reason expired) and keeps one that expires in a minute. The kept
// one also proves the reconcile leaves a snapshot its node holds.
func TestMemEraseReaperExpiry(t *testing.T) {
	for _, tc := range []struct {
		name    string
		expires string
		erased  bool
	}{
		{"one second past", "now() - interval '1 second'", true},
		{"one minute ahead", "now() + interval '1 minute'", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newMemoryDropCase(t)
			memEraseExec(t, c, `UPDATE memory_snapshots SET expires_at = `+tc.expires+` WHERE memory_id = $1`, c.memoryID)
			c.r.w.ReapOnce(t.Context())
			if tc.erased {
				memEraseGoneLC(t, c, c.memoryID, db.MemoryRefusedExpired)
			} else {
				memEraseKeepsLC(t, c)
			}
		})
	}
}

// TestMemEraseReaperStale: a pending row whose stop completed (the node never
// confirmed it) is erased by the reaper with interrupted.
func TestMemEraseReaperStale(t *testing.T) {
	c := newMemoryDropCase(t)
	memEraseExec(t, c, `UPDATE memory_snapshots SET state = 'pending' WHERE memory_id = $1`, c.memoryID)
	c.r.w.ReapOnce(t.Context())
	memEraseGoneLC(t, c, c.memoryID, db.MemoryRefusedInterrupted)
}

// TestMemEraseReconcile: a kept snapshot its node no longer holds (the VM
// holds no memory, the VM is gone, the VM holds another memory id) is erased
// by the VM reconcile with the VM's memory_refused, or interrupted without
// one; with the node unreachable (a failed list) nothing is erased.
func TestMemEraseReconcile(t *testing.T) {
	for _, tc := range []struct {
		name    string
		breakIt func(t *testing.T, c *memoryDropCase) (memoryID string)
	}{
		{"no memory", func(t *testing.T, c *memoryDropCase) string {
			if _, err := c.node.Node.DropMemory(t.Context(), &nodev1.DropMemoryRequest{SandboxId: c.sandbox, MemoryId: c.memoryID}); err != nil {
				t.Fatal(err)
			}
			return c.memoryID
		}},
		{"no VM", func(t *testing.T, c *memoryDropCase) string {
			if _, err := c.node.Node.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: c.sandbox}); err != nil {
				t.Fatal(err)
			}
			return c.memoryID
		}},
		{"another memory id", func(t *testing.T, c *memoryDropCase) string {
			other := c.memoryID + "-other"
			memEraseExec(t, c, `UPDATE memory_snapshots SET memory_id = $2 WHERE memory_id = $1`, c.memoryID, other)
			return other
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newMemoryDropCase(t)
			mid := tc.breakIt(t, c)
			want := db.MemoryRefusedInterrupted
			if vm, err := c.node.Node.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: c.sandbox}); err == nil && vm.GetMemoryRefused() != "" {
				want = vm.GetMemoryRefused()
			}
			c.r.w.ReapOnce(t.Context())
			memEraseGoneLC(t, c, mid, want)
		})
	}
	t.Run("failed list", func(t *testing.T) {
		c := newMemoryDropCase(t)
		if _, err := c.node.Node.DropMemory(t.Context(), &nodev1.DropMemoryRequest{SandboxId: c.sandbox, MemoryId: c.memoryID}); err != nil {
			t.Fatal(err)
		}
		c.node.disconnect(t)
		c.r.w.ReapOnce(t.Context())
		memEraseKeepsLC(t, c)
	})
}
