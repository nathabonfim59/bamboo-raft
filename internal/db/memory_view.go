package db

// The read and erase a user's own memory snapshot API needs
// (GET and DELETE /api/bbraft/sandboxes/{id}/memory).

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// SandboxMemory is what a sandbox shows of its memory snapshot: the row
// without any key, how the last resume started and the last refusal.
type SandboxMemory struct {
	// Snapshot is the sandbox's row, nil when it has none.
	Snapshot *MemorySnapshot
	// RestoredFrom is [MemoryRestoredMemory] or [MemoryRestoredDisk], empty
	// when no resume has recorded one.
	RestoredFrom string
	// Refused is the last reason a snapshot was not kept or not used, empty
	// when there is none; RefusedDuring is one of the MemoryDuring values and
	// RefusedAt when it was recorded.
	Refused       string
	RefusedDuring string
	RefusedAt     *time.Time
	// SuspendedCommands are the sandbox's open commands while it has a
	// snapshot row, oldest first; empty without a row.
	SuspendedCommands []SuspendedCommand
}

// SuspendedCommand is an open command of a sandbox whose memory is kept: it
// shows as running in the v1 history. Command is the recorded text, the same
// the history shows; never the environment.
type SuspendedCommand struct {
	CommandID string
	Command   string
	StartedAt time.Time
	// Private is the record's [CommandRecord.Private].
	Private bool
}

// SandboxMemory reads a live sandbox's memory snapshot view. It is
// [ErrNotFound] for a sandbox that does not exist or belongs to another owner.
func (s *Store) SandboxMemory(ctx context.Context, owner uuid.UUID, sandboxID string) (SandboxMemory, error) {
	var out SandboxMemory
	err := s.runTx(ctx, "sandbox memory", func(ctx context.Context, tx pgx.Tx) error {
		var err error
		out, err = sandboxMemoryTx(ctx, tx, owner, sandboxID)
		return err
	})
	return out, err
}

// sandboxMemoryTx reads the view inside tx.
func sandboxMemoryTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string) (SandboxMemory, error) {
	var out SandboxMemory
	var restored, refused, during *string
	err := tx.QueryRow(ctx, `
		SELECT memory_restored_from, memory_refused, memory_refused_during, memory_refused_at
		FROM sandboxes WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL`,
		sandboxID, owner).Scan(&restored, &refused, &during, &out.RefusedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return SandboxMemory{}, ErrNotFound
	}
	if err != nil {
		return SandboxMemory{}, fmtError("sandbox memory", err)
	}
	out.RestoredFrom = derefString(restored)
	out.Refused = derefString(refused)
	out.RefusedDuring = derefString(during)
	m, err := scanMemory(tx.QueryRow(ctx, `
		SELECT `+memoryCols+` FROM memory_snapshots WHERE owner_id = $1 AND sandbox_id = $2`,
		owner, sandboxID))
	switch {
	case errors.Is(err, pgx.ErrNoRows):
	case err != nil:
		return SandboxMemory{}, fmtError("sandbox memory snapshot", err)
	default:
		out.Snapshot = &m
		rows, err := tx.Query(ctx, `
			SELECT id, command, started_at, private FROM command_records
			WHERE owner_id = $1 AND sandbox_id = $2 AND status = 'running'
			ORDER BY created_at, id`, owner, sandboxID)
		if err != nil {
			return SandboxMemory{}, fmtError("sandbox suspended commands", err)
		}
		out.SuspendedCommands, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (SuspendedCommand, error) {
			var c SuspendedCommand
			err := row.Scan(&c.CommandID, &c.Command, &c.StartedAt, &c.Private)
			return c, err
		})
		if err != nil {
			return SandboxMemory{}, fmtError("sandbox suspended commands", err)
		}
	}
	return out, nil
}

// EraseSandboxMemory erases the owner's snapshot of a sandbox with the reason
// [MemoryRefusedErased] (a row in any state, a resuming one included) and
// returns the sandbox's view after it, from the same transaction. No row is
// not an error. [ErrNotFound] for an unknown or foreign sandbox.
func (s *Store) EraseSandboxMemory(ctx context.Context, owner uuid.UUID, sandboxID string) (SandboxMemory, error) {
	var out SandboxMemory
	err := s.runTx(ctx, "erase sandbox memory", func(ctx context.Context, tx pgx.Tx) error {
		if _, err := sandboxMemoryTx(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		if _, err := s.eraseMemoryTx(ctx, tx, MemoryOfSandbox(owner, sandboxID), MemoryRefusedErased); err != nil {
			return err
		}
		var err error
		out, err = sandboxMemoryTx(ctx, tx, owner, sandboxID)
		return err
	})
	return out, err
}
