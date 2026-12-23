package db_test

// The order of the credential's updated_at. The repository sync tells a replaced
// token from the current one by it, so of two saves, the one that is stored
// must have the later time. Needs BBRAFT_TEST_DATABASE_URL and skips without it.

import (
	"testing"
	"time"
)

// TestGitCredentialUpdatedAtFollowsTheStoredToken: a save that starts first and
// waits for the account's lock while another save commits must still end with
// the later updated_at. With now() (the start of the transaction) it ends with
// the older one.
func TestGitCredentialUpdatedAtFollowsTheStoredToken(t *testing.T) {
	s := dbtestOpen(t)
	ctx := t.Context()
	own := owner(t, s)
	first, err := s.PutGitCredential(ctx, own, "github.com", "u", "token-first")
	if err != nil {
		t.Fatal(err)
	}

	// The test holds the account's lock, as a save that is in the middle of its
	// transaction does.
	tx, err := s.Pool().Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tx.Rollback(ctx) })
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || ':environments:' || $1::text, 0))`, own.String()); err != nil {
		t.Fatal(err)
	}

	// Transaction 1 starts, and waits for the lock.
	type result struct {
		updated time.Time
		err     error
	}
	done := make(chan result, 1)
	go func() {
		c, err := s.PutGitCredential(ctx, own, "github.com", "u", "token-slow")
		done <- result{c.UpdatedAt, err}
	}()
	waitForCreateLockWaiters(t, s, 1)

	// Transaction 2 saves and commits first, with the same statement a save
	// uses, while 1 waits.
	var second time.Time
	if err := tx.QueryRow(ctx, `UPDATE git_credentials SET updated_at = greatest(clock_timestamp(), updated_at + interval '1 microsecond')
		WHERE owner_id = $1 AND host = 'github.com' RETURNING updated_at`, own).Scan(&second); err != nil {
		t.Fatal(err)
	}
	if !second.After(first.UpdatedAt) {
		t.Fatalf("setup: %s is not after %s", second, first.UpdatedAt)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	r := <-done
	if r.err != nil {
		t.Fatal(r.err)
	}
	if !r.updated.After(second) {
		t.Fatalf("the stored token has updated_at %s, not after %s: a replaced token would be taken for the current one", r.updated, second)
	}
}

// TestGitCredentialNewRowHasEqualTimes: a new credential has one time for its
// creation and its last change (the audit line tells a save from a replace by
// them), and a replace moves the second one only.
func TestGitCredentialNewRowHasEqualTimes(t *testing.T) {
	s := dbtestOpen(t)
	ctx := t.Context()
	own := owner(t, s)
	c, err := s.PutGitCredential(ctx, own, "github.com", "u", "token-one")
	if err != nil {
		t.Fatal(err)
	}
	if !c.CreatedAt.Equal(c.UpdatedAt) {
		t.Fatalf("a new credential: created %s, updated %s", c.CreatedAt, c.UpdatedAt)
	}
	for i := range 3 {
		again, err := s.PutGitCredential(ctx, own, "github.com", "u", "token-again")
		if err != nil {
			t.Fatal(err)
		}
		if !again.UpdatedAt.After(c.UpdatedAt) || !again.CreatedAt.Equal(c.CreatedAt) {
			t.Fatalf("replace %d: %+v after %+v", i, again, c)
		}
		c = again
	}
}
