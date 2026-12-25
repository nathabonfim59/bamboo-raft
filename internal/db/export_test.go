package db

// Test-only exports for the external db_test package, which cannot reach
// unexported Store internals.

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// MigrateFSForTest applies the migrations at the root of migrations instead
// of the embedded ones, so a test can make one fail.
func MigrateFSForTest(ctx context.Context, s *Store, migrations fs.FS) error {
	return s.migrate(ctx, migrations)
}

// SetSlugRandForTest swaps the entropy source used for generated subdomains
// so a test can script collisions; nil restores crypto/rand.Reader.
func SetSlugRandForTest(s *Store, r io.Reader) {
	if r == nil {
		s.slugRand.Store(nil)
		return
	}
	s.slugRand.Store(&r)
}

// WithMemberCapLockForTest runs held in a transaction that has called
// lockMemberCapTx for member of org, and nothing else. It waits at most wait
// for the lock.
func (s *Store) WithMemberCapLockForTest(ctx context.Context, org, member uuid.UUID, wait time.Duration, held func() error) error {
	return s.runTx(ctx, "member cap lock", func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, fmt.Sprintf("SET LOCAL lock_timeout = '%dms'", wait.Milliseconds())); err != nil {
			return fmtError("set lock timeout", err)
		}
		if _, err := lockMemberCapTx(ctx, tx, org, member); err != nil {
			return err
		}
		return held()
	})
}

// InsertMemory is [Store.insertMemoryTx] in a transaction of its own, for the
// store's own tests of rows with any field; production makes rows only in
// the suspend accept ([Store.AcceptSandboxSuspend]).
func (s *Store) InsertMemory(ctx context.Context, in MemoryInsert) (string, error) {
	var memoryID string
	err := s.runTx(ctx, "insert memory snapshot", func(ctx context.Context, tx pgx.Tx) error {
		var err error
		memoryID, err = s.insertMemoryTx(ctx, tx, in)
		return err
	})
	if err != nil {
		return "", err
	}
	return memoryID, nil
}
