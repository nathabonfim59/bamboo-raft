package db_test

// SandboxMonitoring against real Postgres (BBRAFT_TEST_DATABASE_URL, through
// dbtest.Open). Helpers are the ones of commands_test.go.

import (
	"errors"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

func TestSandboxMonitoring(t *testing.T) {
	s := dbtestOpen(t)
	own, sandbox := commandReady(t, s)

	on, err := s.SandboxMonitoring(t.Context(), own, sandbox)
	if err != nil || !on {
		t.Fatalf("a new sandbox: on=%v err=%v, want on", on, err)
	}
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET monitoring = false WHERE id = $1`, sandbox); err != nil {
		t.Fatal(err)
	}
	on, err = s.SandboxMonitoring(t.Context(), own, sandbox)
	if err != nil || on {
		t.Fatalf("monitoring off: on=%v err=%v", on, err)
	}
	if _, err := s.SandboxMonitoring(t.Context(), owner(t, s), sandbox); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("foreign owner: %v", err)
	}
	if _, err := s.SandboxMonitoring(t.Context(), own, "bx_unknown"); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("unknown sandbox: %v", err)
	}
	if _, err := s.SandboxMonitoring(t.Context(), uuid.UUID{}, sandbox); !errors.Is(err, db.ErrNoOwner) {
		t.Fatalf("no owner: %v", err)
	}
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, sandbox); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SandboxMonitoring(t.Context(), own, sandbox); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("deleted sandbox: %v", err)
	}
}
