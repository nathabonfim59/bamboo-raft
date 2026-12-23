package db_test

// IsLockTimeout, and the accepts of stop, internal stop, deletion, resume and
// resume elsewhere when the sandbox row is held: each gives up with a lock timeout
// (SQLSTATE 55P03) and changes nothing, and the same call works after the
// release. PostgreSQL only; they skip unless BBRAFT_TEST_DATABASE_URL is set.

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

func TestIsLockTimeout(t *testing.T) {
	timeout := &pgconn.PgError{Code: "55P03", Message: "canceling statement due to lock timeout"}
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"plain error", errors.New("boom"), false},
		{"lock timeout", timeout, true},
		{"wrapped once", fmt.Errorf("db: lock output sandbox: %w", timeout), true},
		{"wrapped twice", fmt.Errorf("api: %w", fmt.Errorf("db: accept: %w", timeout)), true},
		{"joined", errors.Join(errors.New("first"), timeout), true},
		{"deadlock", &pgconn.PgError{Code: "40P01"}, false},
		{"serialization failure", fmt.Errorf("db: %w", &pgconn.PgError{Code: "40001"}), false},
		{"context deadline", context.DeadlineExceeded, false},
		{"sentinel", db.ErrConflict, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := db.IsLockTimeout(tc.err); got != tc.want {
				t.Fatalf("IsLockTimeout(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

// lockTimeoutState is everything the accepts could change, read straight from
// the tables: the sandbox row, the jobs, the stop and deletion operations, the
// node reservations and the evictions.
func lockTimeoutState(t *testing.T, s *db.Store, sandboxID string) string {
	t.Helper()
	var state string
	if err := s.Pool().QueryRow(t.Context(), `
		SELECT concat_ws(E'\n',
			(SELECT to_jsonb(x)::text FROM sandboxes x WHERE x.id = $1),
			(SELECT coalesce(jsonb_agg(to_jsonb(x) ORDER BY x.id)::text, '') FROM jobs x),
			(SELECT coalesce(jsonb_agg(to_jsonb(x) ORDER BY x.id)::text, '') FROM stop_operations x),
			(SELECT coalesce(jsonb_agg(to_jsonb(x) ORDER BY x.id)::text, '') FROM deletion_operations x),
			(SELECT coalesce(jsonb_agg(to_jsonb(x) ORDER BY x.id)::text, '') FROM nodes x),
			(SELECT coalesce(jsonb_agg(to_jsonb(x))::text, '') FROM vm_evictions x))`,
		sandboxID).Scan(&state); err != nil {
		t.Fatalf("read state: %v", err)
	}
	return state
}

// TestAcceptsLockTimeout holds the sandbox row FOR UPDATE in another
// transaction. Every accept ends with a lock timeout within 15 s and leaves no
// operation, job, reservation or state change; after the release the same call
// is accepted.
func TestAcceptsLockTimeout(t *testing.T) {
	tests := []struct {
		name string
		// setup returns the store, the sandbox id and the accept to try.
		setup func(t *testing.T) (*db.Store, string, func(ctx context.Context) error)
	}{
		{"stop", func(t *testing.T) (*db.Store, string, func(ctx context.Context) error) {
			s := dbtestOpen(t)
			own := owner(t, s)
			node(t, s, "node-a", db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100})
			sbx := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
			return s, sbx.ID, func(ctx context.Context) error {
				_, _, _, _, err := s.AcceptSandboxStop(ctx, own, sbx.ID, false)
				return err
			}
		}},
		{"internal stop", func(t *testing.T) (*db.Store, string, func(ctx context.Context) error) {
			s := dbtestOpen(t)
			own := owner(t, s)
			node(t, s, "node-a", db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100})
			sbx := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
			return s, sbx.ID, func(ctx context.Context) error {
				_, _, err := s.AcceptInternalStop(ctx, db.InternalStopParams{
					Owner: own, SandboxID: sbx.ID, ExpectedVersion: sbx.Version, Reason: "vm_failed",
				})
				return err
			}
		}},
		{"deletion", func(t *testing.T) (*db.Store, string, func(ctx context.Context) error) {
			s := dbtestOpen(t)
			own := owner(t, s)
			node(t, s, "node-a", db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100})
			sbx := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
			return s, sbx.ID, func(ctx context.Context) error {
				_, _, err := s.AcceptSandboxDeletion(ctx, own, sbx.ID, db.DeletionExplicit)
				return err
			}
		}},
		{"resume", func(t *testing.T) (*db.Store, string, func(ctx context.Context) error) {
			r := rsmSetup(t, 10)
			return r.s, r.sbx.ID, func(ctx context.Context) error {
				_, err := r.s.AcceptSandboxResume(ctx, db.ResumeParams{Owner: r.own, SandboxID: r.sbx.ID})
				return err
			}
		}},
		{"resume elsewhere", func(t *testing.T) (*db.Store, string, func(ctx context.Context) error) {
			r := rsmSetup(t, 10)
			return r.s, r.sbx.ID, func(ctx context.Context) error {
				_, err := r.s.AcceptSandboxResumeElsewhere(ctx, r.params("node-b"))
				return err
			}
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s, sandboxID, accept := tc.setup(t)
			before := lockTimeoutState(t, s, sandboxID)

			tx, err := s.Pool().Begin(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			released := false
			release := func() {
				if !released {
					released = true
					_ = tx.Rollback(context.WithoutCancel(t.Context()))
				}
			}
			defer release()
			var held uuid.UUID
			if err := tx.QueryRow(t.Context(),
				`SELECT owner_id FROM sandboxes WHERE id = $1 FOR UPDATE`, sandboxID).Scan(&held); err != nil {
				t.Fatalf("hold the sandbox row: %v", err)
			}

			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			begin := time.Now()
			err = accept(ctx)
			if took := time.Since(begin); !db.IsLockTimeout(err) {
				t.Fatalf("accept with the row held: %v after %v, want a lock timeout", err, took)
			}
			if after := lockTimeoutState(t, s, sandboxID); after != before {
				t.Fatalf("a timed out accept changed the data:\nbefore %s\nafter  %s", before, after)
			}

			release()
			ctx2, cancel2 := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel2()
			if err := accept(ctx2); err != nil {
				t.Fatalf("the same accept after the release: %v", err)
			}
			if after := lockTimeoutState(t, s, sandboxID); after == before {
				t.Fatal("the accept after the release changed nothing")
			}
		})
	}
}
