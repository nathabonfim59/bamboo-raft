package db

// Test-only exports for the external db_test package, which cannot reach
// unexported Store internals.

import (
	"context"
	"io"
	"io/fs"

	"github.com/jackc/pgx/v5"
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
