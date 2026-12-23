package db

import (
	"context"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// DeleteSandboxOutput deletes the output segments of a deleted sandbox, at
// most batch rows per transaction, and returns how many it deleted. Their
// objects are the output step's listing's to remove. A sandbox that is not
// deleted, or of another owner, deletes nothing and answers [ErrNotFound]:
// the fence (deleted_at) is what keeps new segments out, as AppendSegment
// refuses every sandbox past it.
func (s *Store) DeleteSandboxOutput(ctx context.Context, owner uuid.UUID, sandboxID string, batch int) (int64, error) {
	if batch <= 0 {
		batch = 1000
	}
	if err := s.requireDeletedSandbox(ctx, owner, sandboxID); err != nil {
		return 0, err
	}
	var total int64
	for {
		var n int64
		err := s.runTx(ctx, "delete sandbox output", func(ctx context.Context, tx pgx.Tx) error {
			if err := setLockTimeoutTx(ctx, tx); err != nil {
				return err
			}
			tag, err := tx.Exec(ctx, `
				DELETE FROM command_output_segments
				WHERE (command_id, stream, start_offset) IN (
					SELECT command_id, stream, start_offset FROM command_output_segments
					WHERE sandbox_id = $1 AND owner_id = $2
					LIMIT $3
					FOR UPDATE)`, sandboxID, owner, batch)
			if err != nil {
				return fmtError("delete sandbox output", err)
			}
			n = tag.RowsAffected()
			return nil
		})
		if err != nil {
			return total, err
		}
		total += n
		if n < int64(batch) {
			return total, nil
		}
	}
}

// SandboxOutputRows counts the output segments a sandbox still has.
func (s *Store) SandboxOutputRows(ctx context.Context, owner uuid.UUID, sandboxID string) (int64, error) {
	var n int64
	err := s.pool.QueryRow(ctx, `
		SELECT count(*) FROM command_output_segments WHERE sandbox_id = $1 AND owner_id = $2`,
		sandboxID, owner).Scan(&n)
	if err != nil {
		return 0, fmtError("count sandbox output", err)
	}
	return n, nil
}

// requireDeletedSandbox answers [ErrNotFound] unless the owner's sandbox is
// deleted.
func (s *Store) requireDeletedSandbox(ctx context.Context, owner uuid.UUID, sandboxID string) error {
	var ok bool
	err := s.pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM sandboxes WHERE id = $1 AND owner_id = $2 AND deleted_at IS NOT NULL)`,
		sandboxID, owner).Scan(&ok)
	if err != nil {
		return fmtError("read deleted sandbox", err)
	}
	if !ok {
		return ErrNotFound
	}
	return nil
}
