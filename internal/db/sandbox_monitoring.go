package db

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// SandboxMonitoring reports whether the sandbox records command history
// (sandboxes.monitoring). An unknown, foreign or deleted sandbox answers
// [ErrNotFound]. It works for every non-deleted state.
func (s *Store) SandboxMonitoring(ctx context.Context, owner uuid.UUID, sandboxID string) (bool, error) {
	if owner == uuid.Nil() {
		return false, ErrNoOwner
	}
	var on bool
	err := s.pool.QueryRow(ctx, `
		SELECT monitoring FROM sandboxes
		WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL`,
		sandboxID, owner).Scan(&on)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, ErrNotFound
	}
	if err != nil {
		return false, fmtError("read sandbox monitoring", err)
	}
	return on, nil
}
