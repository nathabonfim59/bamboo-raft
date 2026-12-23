package db_test

// The warm pool's agent set (migration 00046, pool_vms.agents): a take only
// hands out a ready VM installed with the server's current set, a ready VM
// with another set is claimed for deletion, and the set round-trips through
// the insert. PostgreSQL only: the tests skip unless BBRAFT_TEST_DATABASE_URL
// is set (dbtest.Open). Helpers carry the poolAgents prefix.

import (
	"errors"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// poolAgentsReady adds a ready pool VM of type default installed with agents.
func poolAgentsReady(t *testing.T, s *db.Store, node, agents string) db.PoolVM {
	t.Helper()
	token := uuid.NewV7()
	row, err := s.InsertPoolVM(t.Context(), db.InsertPoolVMParams{
		ID: ids.Sandbox(), NodeID: node, MachineType: "default", Reserve: poolStd,
		Target: 1000, Agents: agents, Fresh: time.Minute, Lease: time.Minute, Token: token,
	})
	if err != nil {
		t.Fatal(err)
	}
	if row.Agents != agents {
		t.Fatalf("inserted set = %q, want %q", row.Agents, agents)
	}
	if err := s.MarkPoolVMReady(t.Context(), row.ID, token, "img"); err != nil {
		t.Fatal(err)
	}
	return row
}

// TestPoolAgentsTakeMatchesTheSet: a take with the set "opencode,pi" never
// gets a VM with another set (none, a subset, a superset), and gets the
// matching one even when a mismatching one is older.
func TestPoolAgentsTakeMatchesTheSet(t *testing.T) {
	s := dbtestOpen(t)
	poolNode(t, s, "node-a")
	own := owner(t, s)
	for _, other := range []string{"", "pi", "opencode,pi,prime-agent"} {
		poolAgentsReady(t, s, "node-a", other)
	}
	p := poolTakeParams(own)
	p.PoolAgents = "opencode,pi"
	if _, err := s.CreateSandbox(t.Context(), p); !errors.Is(err, db.ErrNoPoolVM) {
		t.Fatalf("take with no matching VM: %v, want ErrNoPoolVM", err)
	}
	match := poolAgentsReady(t, s, "node-a", "opencode,pi")
	p = poolTakeParams(own)
	p.PoolAgents = "opencode,pi"
	res, err := s.CreateSandbox(t.Context(), p)
	if err != nil {
		t.Fatal(err)
	}
	if res.Sandbox.ID != match.ID {
		t.Fatalf("took %s, want the matching VM %s", res.Sandbox.ID, match.ID)
	}
	// An empty set takes only the VM with none.
	poolAgentsReady(t, s, "node-a", "")
	p = poolTakeParams(own)
	res, err = s.CreateSandbox(t.Context(), p)
	if err != nil {
		t.Fatal(err)
	}
	if row, err := s.PoolVM(t.Context(), res.Sandbox.ID); err != nil || row.Agents != "" {
		t.Fatalf("took %+v (%v), want a VM with no set", row, err)
	}
}

// TestPoolAgentsClaimReplacesAnotherSet: a ready VM whose set is not the
// claimer's is claimed for deletion; one with the set is left alone.
func TestPoolAgentsClaimReplacesAnotherSet(t *testing.T) {
	s := dbtestOpen(t)
	poolNode(t, s, "node-a")
	good := poolAgentsReady(t, s, "node-a", "pi")
	bad := poolAgentsReady(t, s, "node-a", "opencode")
	claimed, err := s.ClaimPoolWork(t.Context(), db.ClaimPoolWorkParams{
		Token: uuid.NewV7(), Lease: time.Minute, MaxAge: time.Hour, Agents: "pi",
	})
	if err != nil || len(claimed) != 1 || claimed[0].ID != bad.ID || claimed[0].State != db.PoolDeleting {
		t.Fatalf("claimed %+v, %v, want only %s", claimed, err, bad.ID)
	}
	if st := poolTakeState(t, s, good.ID); st != db.PoolReady {
		t.Fatalf("the VM with the set is %q", st)
	}
}

// TestPoolAgentsStatusShowsOtherSets: pool status asked about a set counts the
// creating and ready rows of another set as OtherSet, and the ready ones as
// stale too; asked about their own set it counts none.
func TestPoolAgentsStatusShowsOtherSets(t *testing.T) {
	s := dbtestOpen(t)
	poolNode(t, s, "node-a")
	poolAgentsReady(t, s, "node-a", "pi")
	poolAgentsReady(t, s, "node-a", "opencode")
	for _, tt := range []struct {
		agents       string
		other, stale int
	}{{"pi", 1, 1}, {"opencode", 1, 1}, {"claude", 2, 2}} {
		rows, err := s.PoolStatus(t.Context(), time.Hour, tt.agents)
		if err != nil || len(rows) != 1 || rows[0].OtherSet != tt.other || rows[0].Stale != tt.stale {
			t.Fatalf("status for %q = %+v, %v; want other %d stale %d", tt.agents, rows, err, tt.other, tt.stale)
		}
	}
}
