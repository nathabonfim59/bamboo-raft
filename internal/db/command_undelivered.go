package db

// The store half of the sweep that ends the output of captured commands whose
// node will not deliver it any more: which nodes still owe output, which of
// their commands are due, and the one transaction that ends a command's
// output. When nothing will come is decided in internal/cmdlog (giveup.go);
// [Store.GiveUpOutput] checks under the row's lock that the decision still
// holds.

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// UndeliveredNode is a node with captured commands whose output is not
// complete, and what is known of the node.
type UndeliveredNode struct {
	NodeID string
	// Registered: the node has a row. The fields below are zero without one.
	Registered bool
	// LastSeenAt is recent while the node is connected, and long ago (the
	// epoch) as soon as it is not.
	LastSeenAt time.Time
	// LastDelivery is when the node was last able to deliver output: when it
	// was last up, or when it stopped reporting command_output if that is
	// earlier. A short disconnect does not move it back.
	LastDelivery time.Time
	// CommandOutput: the node last reported the command_output feature.
	CommandOutput bool
}

// undeliveredNodesSQL walks command_records_undelivered_idx (migration 00024),
// whose predicate it repeats literally.
const undeliveredNodesSQL = `
		SELECT r.node_id, n.id IS NOT NULL, n.last_seen_at,
			LEAST(n.last_up_at, n.command_output_until),
			COALESCE('command_output' = ANY (n.features), false)
		FROM (SELECT DISTINCT node_id FROM command_records
		      WHERE captured AND output_complete_at IS NULL) r
		LEFT JOIN nodes n ON n.id = r.node_id
		ORDER BY r.node_id`

// UndeliveredNodes lists the nodes that have captured commands whose output is
// not complete, in id order.
func (s *Store) UndeliveredNodes(ctx context.Context) ([]UndeliveredNode, error) {
	rows, err := s.pool.Query(ctx, undeliveredNodesSQL)
	if err != nil {
		return nil, fmtError("list undelivered nodes", err)
	}
	nodes, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (UndeliveredNode, error) {
		var (
			n          UndeliveredNode
			seen, last *time.Time
		)
		if err := row.Scan(&n.NodeID, &n.Registered, &seen, &last, &n.CommandOutput); err != nil {
			return UndeliveredNode{}, err
		}
		if n.Registered {
			n.LastSeenAt, n.LastDelivery = *seen, *last // NOT NULL in a node's row
		}
		return n, nil
	})
	if err != nil {
		return nil, fmtError("list undelivered nodes", err)
	}
	return nodes, nil
}

// UndeliveredParams selects one page of [Store.UndeliveredCommands].
type UndeliveredParams struct {
	NodeID string
	// EndedBefore: a final command is due when it ended at or before this.
	EndedBefore time.Time
	// CreatedBefore: an open command is due when its row was written at or
	// before this.
	CreatedBefore time.Time
	// OpenDetached includes open detached commands. They have no timeout, so
	// their age says nothing, and a lost record could not be stopped any more.
	OpenDetached bool
	// After continues after this command id; "" starts at the beginning.
	After string
	Limit int
}

// UndeliveredCommand is a captured command whose output is not complete, as it
// was when it was listed.
type UndeliveredCommand struct {
	CommandID string
	SandboxID string
	Status    CommandStatus
	// StoredStdout and StoredStderr are the stored offsets.
	StoredStdout, StoredStderr int64
}

// undeliveredCommandsSQL is one node's page. Its predicate repeats the one of
// command_records_undelivered_idx (migration 00024) literally, so that the
// planner walks that small index in (node_id, id) order.
//
// When a command ended: finished_at is partly the guest's value, so it only
// counts up to updated_at, when we learned of it, and not before created_at.
// LEAST skips the NULL of a lost record without a finish time.
const undeliveredCommandsSQL = `
		SELECT r.id, r.sandbox_id, r.status, r.stored_stdout, r.stored_stderr
		FROM command_records r
		JOIN sandboxes s ON s.id = r.sandbox_id AND s.owner_id = r.owner_id
		WHERE r.captured AND r.output_complete_at IS NULL
		  AND r.node_id = $1 AND r.id > $2
		  AND s.deleted_at IS NULL
		  AND CASE WHEN r.status IN ('starting', 'running')
		           THEN r.created_at <= $3 AND (r.mode <> 'detached' OR $4)
		           ELSE GREATEST(r.created_at, LEAST(r.finished_at, r.updated_at)) <= $5 END
		ORDER BY r.id
		LIMIT $6`

// UndeliveredCommands lists the due commands of one node, in id order. The rows
// of a deleted sandbox are not listed: nobody can read them.
func (s *Store) UndeliveredCommands(ctx context.Context, p UndeliveredParams) ([]UndeliveredCommand, error) {
	if p.Limit <= 0 {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, undeliveredCommandsSQL,
		p.NodeID, p.After, p.CreatedBefore, p.OpenDetached, p.EndedBefore, p.Limit)
	if err != nil {
		return nil, fmtError("list undelivered commands", err)
	}
	cmds, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (UndeliveredCommand, error) {
		var c UndeliveredCommand
		err := row.Scan(&c.CommandID, &c.SandboxID, &c.Status, &c.StoredStdout, &c.StoredStderr)
		return c, err
	})
	if err != nil {
		return nil, fmtError("list undelivered commands", err)
	}
	return cmds, nil
}

// GiveUpReason is why no more output of a command is expected.
type GiveUpReason int

const (
	// GiveUpNoJournal: the node answered that it has no journal of it.
	GiveUpNoJournal GiveUpReason = iota + 1
	// GiveUpNodeAway: the node was last able to deliver before DeliveredBefore.
	GiveUpNodeAway
	// GiveUpNodeGone: the node is not registered any more.
	GiveUpNodeGone
)

// GiveUpParams names a command and what the decision to give its output up was
// based on.
type GiveUpParams struct {
	// Command is the row as it was listed, before the node was asked.
	Command UndeliveredCommand
	Reason  GiveUpReason
	// DeliveredBefore belongs to GiveUpNodeAway.
	DeliveredBefore time.Time
}

// GiveUpOutput ends the output of a captured command whose node will not
// deliver the rest, and reports whether it did. It takes the locks of
// [Store.AppendSegment], so it and a collector take turns, and it changes
// nothing when the row is not as it was listed (complete by now, more bytes
// stored, another status), when the node came back or is registered again, or
// when the sandbox was deleted.
//
// An open command becomes lost, without exit or finish time; a final status
// stays. Bytes the record knows of but the index does not hold become one gap
// per stream with reason lost. output_truncated is set when such a gap was
// added, and for a lost command, whose end nobody saw. node_status stays
// NULL: the node did not report an end.
//
// The wait for a lock is bounded by [txLockTimeout] (see [IsLockTimeout]):
// nothing was written then.
func (s *Store) GiveUpOutput(ctx context.Context, p GiveUpParams) (bool, error) {
	var ended bool
	err := s.runTx(ctx, "give up command output", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		owner, _, err := lockOutputCommandTx(ctx, tx, p.Command.SandboxID, p.Command.CommandID)
		if errors.Is(err, ErrOutputRefused) {
			return nil
		}
		if err != nil {
			return err
		}
		cmd, err := scanCommandRecord(tx.QueryRow(ctx,
			`SELECT `+commandRecordCols+` FROM command_records WHERE id = $1`, p.Command.CommandID))
		if err != nil {
			return fmtError("read output command", err)
		}
		if cmd.OutputCompleteAt != nil || cmd.Status != p.Command.Status ||
			cmd.StoredStdout != p.Command.StoredStdout || cmd.StoredStderr != p.Command.StoredStderr {
			return nil
		}
		open := cmd.Status == CommandStarting || cmd.Status == CommandRunning
		if open && cmd.Mode == CommandModeDetached && p.Reason != GiveUpNodeGone {
			return nil
		}
		if holds, err := giveUpHoldsTx(ctx, tx, cmd.NodeID, p); err != nil || !holds {
			return err
		}
		stdoutGap, err := giveUpStreamTx(ctx, tx, owner, cmd, StreamStdout, cmd.StoredStdout, cmd.StdoutBytes)
		if err != nil {
			return err
		}
		stderrGap, err := giveUpStreamTx(ctx, tx, owner, cmd, StreamStderr, cmd.StoredStderr, cmd.StderrBytes)
		if err != nil {
			return err
		}
		// updated_at moves only with the status: a lost record without a
		// finish time is kept for its retention from there.
		if _, err := tx.Exec(ctx, `
			UPDATE command_records SET
				status = CASE WHEN $2 THEN 'lost' ELSE status END,
				updated_at = CASE WHEN $2 THEN now() ELSE updated_at END,
				stored_stdout = GREATEST(stored_stdout, stdout_bytes),
				stored_stderr = GREATEST(stored_stderr, stderr_bytes),
				stdout_bytes = GREATEST(stored_stdout, stdout_bytes),
				stderr_bytes = GREATEST(stored_stderr, stderr_bytes),
				output_truncated = output_truncated OR $3,
				output_complete_at = now()
			WHERE id = $1`,
			cmd.CommandID, open, stdoutGap || stderrGap || open || cmd.Status == CommandLost); err != nil {
			return fmtError("give up command output", err)
		}
		ended = true
		return nil
	})
	if err != nil {
		return false, err
	}
	return ended, nil
}

// giveUpHoldsTx reports whether the reason still holds for the node. A node that
// comes back after this look finds the output ended, as one that comes back
// after the commit.
func giveUpHoldsTx(ctx context.Context, tx pgx.Tx, nodeID string, p GiveUpParams) (bool, error) {
	var (
		query string
		args  = []any{nodeID}
	)
	switch p.Reason {
	case GiveUpNoJournal:
		return true, nil // the row is as it was before the node was asked
	case GiveUpNodeAway:
		query = `SELECT EXISTS (SELECT 1 FROM nodes WHERE id = $1 AND LEAST(last_up_at, command_output_until) <= $2)`
		args = append(args, p.DeliveredBefore)
	case GiveUpNodeGone:
		query = `SELECT NOT EXISTS (SELECT 1 FROM nodes WHERE id = $1)`
	default:
		return false, ErrInvalidOutput
	}
	var holds bool
	if err := tx.QueryRow(ctx, query, args...).Scan(&holds); err != nil {
		return false, fmtError("check output node", err)
	}
	return holds, nil
}

// giveUpStreamTx adds the gap of a stream that is known to be longer than what is
// stored, and reports whether there was one.
func giveUpStreamTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, cmd CommandRecord, stream OutputStream, stored, total int64) (bool, error) {
	if stored >= total {
		return false, nil
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO command_output_segments (
			owner_id, sandbox_id, command_id, stream, start_offset, end_offset, kind, gap_reason)
		VALUES ($1, $2, $3, $4, $5, $6, 'gap', 'lost')`,
		owner, cmd.SandboxID, cmd.CommandID, int16(stream), stored, total); err != nil {
		return false, fmtError("insert lost output", err)
	}
	return true, nil
}
