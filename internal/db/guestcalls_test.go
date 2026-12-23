package db_test

// Real-Postgres tests for Store.GuestCallTarget, the guest-call pump's
// owner-agnostic lookup. Gated by BBRAFT_TEST_DATABASE_URL through
// dbtest.Open (skipped without it).

import (
	"errors"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

func TestGuestCallTarget(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100})
	own := owner(t, s)
	live := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	nodeless := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET node_id = NULL WHERE id = $1`, nodeless.ID); err != nil {
		t.Fatal(err)
	}
	deleted := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	if _, _, err := s.AcceptSandboxDeletion(t.Context(), own, deleted.ID, db.DeletionExplicit); err != nil {
		t.Fatalf("accept deletion: %v", err)
	}

	gotOwner, gotNode, err := s.GuestCallTarget(t.Context(), live.ID)
	if err != nil || gotOwner != own || gotNode != "node-a" {
		t.Fatalf("live: owner %v node %q err %v; want %v node-a", gotOwner, gotNode, err, own)
	}
	gotOwner, gotNode, err = s.GuestCallTarget(t.Context(), nodeless.ID)
	if err != nil || gotOwner != own || gotNode != "" {
		t.Fatalf("nodeless: owner %v node %q err %v; want %v and no node", gotOwner, gotNode, err, own)
	}
	for _, id := range []string{deleted.ID, "bx_missing1", ""} {
		if _, _, err := s.GuestCallTarget(t.Context(), id); !errors.Is(err, db.ErrNotFound) {
			t.Errorf("GuestCallTarget(%q) = %v, want ErrNotFound", id, err)
		}
	}
}
