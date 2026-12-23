package db_test

// PoolStatus (pool.go): the counts per node and type behind `bbraft-server
// pool status`. PostgreSQL only: skips unless BBRAFT_TEST_DATABASE_URL is set
// (dbtest.Open).

import (
	"slices"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TestPoolStatus: rows in every state on two nodes are counted per node, and
// the stale ones (too old, or from an image other than the node's default) are
// counted among the ready ones only; reservations are summed.
func TestPoolStatus(t *testing.T) {
	s := dbtestOpen(t)
	poolNode(t, s, "node-a")
	poolNode(t, s, "node-b")
	ready := func(node, image string) db.PoolVM {
		row, token := poolMustInsert(t, s, node, 100)
		if err := s.MarkPoolVMReady(t.Context(), row.ID, token, image); err != nil {
			t.Fatal(err)
		}
		return row
	}
	// Taken by a create, first, while it is node-a's only ready VM: its
	// reservation moves to the sandbox row.
	taken := ready("node-a", "img")
	if res, err := s.CreateSandbox(t.Context(), poolTakeParams(owner(t, s))); err != nil || res.Sandbox.ID != taken.ID {
		t.Fatalf("take: %s, %v; want %s", res.Sandbox.ID, err, taken.ID)
	}
	ready("node-a", "img")
	ready("node-a", "old-image")
	aged := ready("node-a", "img")
	genExec(t, s, `UPDATE pool_vms SET ready_at = now() - interval '2 hours' WHERE id = $1`, aged.ID)
	poolMustInsert(t, s, "node-a", 100) // creating
	ready("node-b", "img")
	row, token := poolMustInsert(t, s, "node-b", 100)
	if err := s.MarkPoolVMDeleting(t.Context(), row.ID, token, time.Minute); err != nil {
		t.Fatal(err)
	}

	got, err := s.PoolStatus(t.Context(), time.Hour, "")
	if err != nil {
		t.Fatal(err)
	}
	want := []db.PoolStatusRow{
		{NodeID: "node-a", MachineType: "default", Creating: 1, Ready: 3, Taken: 1, Stale: 2,
			Reserved: db.Resources{VCPUs: 4 * 4, MemoryMiB: 4 * 8192, DiskGiB: 4 * 51}},
		{NodeID: "node-b", MachineType: "default", Ready: 1, Deleting: 1, Stale: 0,
			Reserved: db.Resources{VCPUs: 4 * 2, MemoryMiB: 2 * 8192, DiskGiB: 2 * 51}},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("PoolStatus:\n got %+v\nwant %+v", got, want)
	}
	// A longer max age spares the aged row; the image mismatch stays.
	got, err = s.PoolStatus(t.Context(), 24*time.Hour, "")
	if err != nil {
		t.Fatal(err)
	}
	if got[0].Stale != 1 {
		t.Fatalf("stale with a 24h max age = %d, want 1", got[0].Stale)
	}
	poolInvariant(t, s)
}

// TestM1fixPoolStaleIsTheReplacersCondition: pool status counts as stale
// exactly the ready rows the replacer claims: too old, another image, a
// forgotten node, a node without assign or environment.
func TestM1fixPoolStaleIsTheReplacersCondition(t *testing.T) {
	for _, tc := range []struct {
		name  string
		sql   string
		stale bool
	}{
		{"fresh and fit", ``, false},
		{"too old", `UPDATE pool_vms SET ready_at = now() - interval '2 hours'`, true},
		{"another image", `UPDATE pool_vms SET image = 'img-old'`, true},
		{"node forgotten", `UPDATE nodes SET forgotten_at = now()`, true},
		{"node without assign", `UPDATE nodes SET features = ARRAY['environment']`, true},
		{"node without environment", `UPDATE nodes SET features = ARRAY['assign']`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := dbtestOpen(t)
			poolNode(t, s, "node-a")
			row, token := poolMustInsert(t, s, "node-a", 100)
			if err := s.MarkPoolVMReady(t.Context(), row.ID, token, "img"); err != nil {
				t.Fatal(err)
			}
			if tc.sql != "" {
				genExec(t, s, tc.sql)
			}
			got, err := s.PoolStatus(t.Context(), time.Hour, "")
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != 1 || (got[0].Stale == 1) != tc.stale {
				t.Fatalf("PoolStatus = %+v, want stale %v", got, tc.stale)
			}
			claimed, err := s.ClaimPoolWork(t.Context(), db.ClaimPoolWorkParams{
				Token: uuid.NewV7(), Lease: time.Minute, MaxAge: time.Hour, Limit: 10,
			})
			if err != nil {
				t.Fatal(err)
			}
			if (len(claimed) == 1) != tc.stale {
				t.Fatalf("claimed %d rows, want stale %v", len(claimed), tc.stale)
			}
			poolInvariant(t, s)
		})
	}
}
