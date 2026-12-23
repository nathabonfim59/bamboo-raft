package db

// The store half of the sweep for command rows that nobody will finish: it
// lists open rows with the facts the verdict needs, and moves one row to lost
// without ever overriding a final status. The verdict itself is a pure
// function in internal/cmdlog.

import (
	"context"
	"time"

	"uuid"
)

// SweepCommand is an open (starting or running) command row with the facts of
// its sandbox that decide whether anyone is still going to finish it.
type SweepCommand struct {
	CommandID string
	OwnerID   uuid.UUID
	SandboxID string
	Mode      CommandMode
	Status    CommandStatus
	Captured  bool
	// CreatedAt is when the row was committed, before the node was called.
	CreatedAt time.Time
	// SandboxState is the sandbox's state now.
	SandboxState SandboxState
	// GoneSince is when the VM the command ran in went away: the first state
	// move to something other than ready, idle or running after the row was
	// written, or, when no such event is left, the sandbox's stopped_at or
	// last update while it is not in one of those states. Nil while that VM
	// is still the sandbox's. A sandbox that came up again keeps the time its
	// old VM went away: the command died with that VM. The exception is a
	// resume that restored memory: when the command's first move away from a VM
	// is the suspend whose memory that resume restored (the first such move is
	// not before sandboxes.memory_suspended_at), the command lives on, and only
	// moves after that resume count. A command that went through two memory
	// cycles in a row is counted dead at the first suspend: conservative, and
	// accepted for now.
	GoneSince *time.Time
	// Suspended: the sandbox has a memory snapshot row, so its open commands
	// are kept (suspended), not lost, for as long as the row exists.
	Suspended bool
	// ErasedAt is when the sandbox's memory snapshot was last erased
	// (sandboxes.memory_refused_at, recorded during erase), when that was at
	// or after the command's row was written; nil otherwise. The margin of a
	// command that was suspended counts from it.
	ErasedAt *time.Time
}

// openCommandsSQL is the sweep's query. Its status predicate repeats the one of
// command_records_open_idx (migration 00024) literally, so that the planner
// walks that small index in id order instead of the whole primary key.
const openCommandsSQL = `
		SELECT r.id, r.owner_id, r.sandbox_id, r.mode, r.status, r.captured,
			r.created_at, s.state,
			COALESCE(
				CASE WHEN s.memory_restored_from = 'memory' AND s.memory_restored_at > r.created_at
				          AND f.first_at >= s.memory_suspended_at
				     THEN (SELECT min(e.created_at) FROM sandbox_events e
				            WHERE e.sandbox_id = r.sandbox_id
				              AND e.created_at > s.memory_restored_at
				              AND starts_with(e.type, 'state.')
				              AND e.type NOT IN ('state.ready', 'state.idle', 'state.running'))
				     ELSE f.first_at END,
				CASE WHEN s.state NOT IN ('ready', 'idle', 'running')
				     THEN COALESCE(s.stopped_at, s.updated_at) END),
			EXISTS (SELECT 1 FROM memory_snapshots m WHERE m.sandbox_id = r.sandbox_id),
			CASE WHEN s.memory_refused_during = 'erase' AND s.memory_refused_at >= r.created_at
			     THEN s.memory_refused_at END
		FROM command_records r
		JOIN sandboxes s ON s.id = r.sandbox_id AND s.owner_id = r.owner_id
		LEFT JOIN LATERAL (
			SELECT min(e.created_at) AS first_at FROM sandbox_events e
			WHERE e.sandbox_id = r.sandbox_id
			  AND e.created_at > r.created_at
			  AND starts_with(e.type, 'state.')
			  AND e.type NOT IN ('state.ready', 'state.idle', 'state.running')) f ON true
		WHERE r.status IN ('starting', 'running')
		  AND s.deleted_at IS NULL
		  AND r.created_at <= $1
		  AND r.id > $2
		ORDER BY r.id
		LIMIT $3`

// OpenCommandsForSweep lists open command rows of sandboxes that are not
// deleted, created at or before createdBefore, in id order after afterID (""
// starts at the beginning), at most limit of them. A deleted sandbox's rows
// are the deletion's to remove.
func (s *Store) OpenCommandsForSweep(ctx context.Context, createdBefore time.Time, afterID string, limit int) ([]SweepCommand, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, openCommandsSQL, createdBefore, afterID, limit)
	if err != nil {
		return nil, fmtError("list open commands", err)
	}
	defer rows.Close()
	var out []SweepCommand
	for rows.Next() {
		var (
			c    SweepCommand
			mode string
		)
		if err := rows.Scan(&c.CommandID, &c.OwnerID, &c.SandboxID, &mode, &c.Status,
			&c.Captured, &c.CreatedAt, &c.SandboxState, &c.GoneSince, &c.Suspended, &c.ErasedAt); err != nil {
			return nil, fmtError("scan open command", err)
		}
		c.Mode = CommandMode(mode)
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("list open commands", err)
	}
	return out, nil
}

// LoseCommand moves one open command to lost, with no exit and no finish time
// (neither is known), and sets output_truncated when truncated. It reports
// whether it changed the row: a row that is already final, or gone, is left
// alone, so the first final status wins whoever writes it. It does not touch
// the stored output: a collector may still append to and finish a row that
// was swept, and the status stays lost.
func (s *Store) LoseCommand(ctx context.Context, sandboxID, commandID string, truncated bool) (bool, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE command_records
		SET status = 'lost', exit_code = NULL, signal = NULL,
			output_truncated = output_truncated OR $3, updated_at = now()
		WHERE id = $1 AND sandbox_id = $2 AND status IN ('starting', 'running')`,
		commandID, sandboxID, truncated)
	if err != nil {
		return false, fmtError("lose command", err)
	}
	return tag.RowsAffected() == 1, nil
}
