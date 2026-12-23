package db

// Agent store, part 5: what the dispatcher of the lifecycle role needs besides
// the command rows of agent_commands.go: the sandboxes it may deliver to, a
// per-sandbox lock, the notification channel, the claim of a steer before it
// is sent, and the wake-up after a hello.
//
// Added by B2 in a file of its own (B1's files stay as they are):
//
//   - [Store.AgentDispatchCandidates] is [Store.AgentSandboxesWithPending]
//     restricted to sandboxes that can take a command now (live, on a node,
//     with a runner row) and whose next command is due, so that sandboxes that
//     are stopped never fill a page and never count an attempt;
//   - [Store.LockAgentDispatch] holds a session advisory lock on one pooled
//     connection for the whole send loop of a sandbox;
//   - [Store.ListenAgentCommands] subscribes to [AgentCommandsChannel];
//   - [Store.WakeAgentCommands] makes a sandbox's pending commands due at once
//     and announces them, after a hello;
//   - [Store.ClaimAgentSteer] and [Store.FailAgentSteerIfUnsent] decide, in one
//     statement each, whether a steer goes out or is given up, so that a steer
//     is never sent after its caller was told delivery_failed.

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"uuid"
)

// AgentSteerMaxAge is how long after it was queued a steer may still be
// claimed for sending: the API gives up on it at 10 s, a little later.
const AgentSteerMaxAge = 10 * time.Second

// agentLiveStates are the sandbox states in which a VM runs.
const agentLiveStates = `('ready', 'idle', 'running')`

// AgentDispatchCandidates lists the sandboxes the dispatcher may deliver to
// now: a pending command that is due, the sandbox live (ready, idle or
// running), not deleted, on a node, and with a runner row (its agent server
// said hello at least once) whose redelivery gate is open (agent_redeliver.go). Earliest due first, at most limit (100 when not
// positive). A sandbox that is stopped or not booted yet is left out without
// touching its commands: they keep their order and their attempts, and go out
// after the hello of its next boot ([Store.WakeAgentCommands]).
func (s *Store) AgentDispatchCandidates(ctx context.Context, limit int) ([]AgentPendingSandbox, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.pool.Query(ctx, `
		SELECT c.owner_id, c.sandbox_id, min(c.next_attempt_at) AS due
		FROM agent_commands c
		JOIN sandboxes x ON x.id = c.sandbox_id AND x.owner_id = c.owner_id
		WHERE c.state = 'pending' AND x.deleted_at IS NULL AND x.node_id IS NOT NULL
		  AND x.state IN `+agentLiveStates+`
		  AND EXISTS (SELECT 1 FROM agent_runners r WHERE r.sandbox_id = c.sandbox_id AND r.owner_id = c.owner_id
		              AND NOT `+agentRedeliveryGate+`)
		GROUP BY c.owner_id, c.sandbox_id
		HAVING min(c.next_attempt_at) <= now()
		ORDER BY due, c.sandbox_id LIMIT $1`, limit)
	if err != nil {
		return nil, fmtError("list agent dispatch candidates", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (AgentPendingSandbox, error) {
		var p AgentPendingSandbox
		err := row.Scan(&p.Owner, &p.SandboxID, &p.NextAttemptAt)
		return p, err
	})
	if err != nil {
		return nil, fmtError("read agent dispatch candidates", err)
	}
	return out, nil
}

// AgentDispatchConns returns the most connections the store's pool opens: a
// dispatcher worker holds two at once (its lock's and one query's), so the
// dispatcher sizes its workers from it.
func (s *Store) AgentDispatchConns() int {
	return int(s.pool.Config().MaxConns)
}

// agentDispatchLockKey is the advisory lock of one sandbox's delivery. The
// schema is part of it, so installs sharing a database do not block each other.
const agentDispatchLockKey = `hashtextextended('bbraft-agent-dispatch:' || current_schema() || ':' || $1, 0)`

// LockAgentDispatch makes the caller the only dispatcher of a sandbox, without
// waiting: locked is false when another one holds it. The lock is a session
// advisory lock taken and released on the same pooled connection, which the
// caller keeps for the whole send loop; release must be called when locked is
// true, and is safe to call more than once. A connection whose unlock fails is
// closed instead of going back to the pool, which ends its session and the lock
// with it.
func (s *Store) LockAgentDispatch(ctx context.Context, sandboxID string) (release func(), locked bool, err error) {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return nil, false, fmtError("agent dispatch lock acquire", err)
	}
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(`+agentDispatchLockKey+`)`, sandboxID).Scan(&locked); err != nil {
		agentDropConn(conn)
		return nil, false, fmtError("agent dispatch lock", err)
	}
	if !locked {
		conn.Release()
		return nil, false, nil
	}
	done := false
	return func() {
		if done {
			return
		}
		done = true
		// Not the caller's context: it may be canceled already, and the
		// lock must go with this connection either way.
		uctx, cancel := context.WithTimeout(context.Background(), listenerCloseTimeout)
		defer cancel()
		var unlocked bool
		if err := conn.QueryRow(uctx, `SELECT pg_advisory_unlock(`+agentDispatchLockKey+`)`, sandboxID).Scan(&unlocked); err != nil || !unlocked {
			agentDropConn(conn)
			return
		}
		conn.Release()
	}, true, nil
}

// agentDropConn closes a pooled connection instead of returning it, so that
// its session (and any lock it holds) ends.
func agentDropConn(conn *pgxpool.Conn) {
	closeConn(conn.Hijack())
}

// ListenAgentCommands holds one dedicated connection LISTENing on
// [AgentCommandsChannel]. It calls listening once the subscription is in
// effect, then changed with each notification's payload (a sandbox id). It
// blocks until ctx ends or the connection fails and always returns a non-nil
// error. Notifications sent while nobody listens are lost: the caller polls
// too.
func (s *Store) ListenAgentCommands(ctx context.Context, listening func(), changed func(sandboxID string)) error {
	conn, err := pgx.ConnectConfig(ctx, s.pool.Config().ConnConfig)
	if err != nil {
		// Not wrapped: connection errors can echo the connection string.
		return errors.New("db: listen agent commands: connect failed")
	}
	defer closeConn(conn)
	if _, err := conn.Exec(ctx, "LISTEN "+AgentCommandsChannel); err != nil {
		return fmtError("listen agent commands", err)
	}
	listening()
	for {
		notification, err := conn.WaitForNotification(ctx)
		if err != nil {
			return fmtError("agent command notification", err)
		}
		changed(notification.Payload)
	}
}

// WakeAgentCommands makes the sandbox's pending commands due now (their order
// and attempts stay) and announces them on [AgentCommandsChannel]. The hello
// handler calls it: commands that waited for the agent server go out at once.
// It reports whether the sandbox has a pending command; a sandbox that is not
// the owner's live one is [ErrNotFound]. It locks the sandbox row first, then
// the commands in id order, like every other writer of agent commands.
func (s *Store) WakeAgentCommands(ctx context.Context, owner uuid.UUID, sandboxID string) (bool, error) {
	var pending bool
	err := s.runTx(ctx, "wake agent commands", func(ctx context.Context, tx pgx.Tx) error {
		if err := agentLockLiveSandbox(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		if err := agentMakeDueTx(ctx, tx, sandboxID); err != nil {
			return err
		}
		var err error
		if pending, err = agentExists(ctx, tx,
			`SELECT 1 FROM agent_commands WHERE sandbox_id = $1 AND owner_id = $2 AND state = 'pending'`,
			sandboxID, owner); err != nil || !pending {
			return err
		}
		if _, err := tx.Exec(ctx, `SELECT pg_notify($1, $2)`, AgentCommandsChannel, sandboxID); err != nil {
			return fmtError("notify agent commands", err)
		}
		return nil
	})
	return pending, err
}

// ClaimAgentSteer marks a pending steer as being sent to the agent server of
// boot bootID, in one statement: it stays pending, with delivered_boot_id set,
// until [Store.MarkAgentCommandDelivered] or [Store.MarkAgentCommandFailed]
// records the outcome. It reports false, and changes nothing, when the steer
// was claimed before, is not pending any more (the API gave it up), or was
// queued more than [AgentSteerMaxAge] ago by the database's clock: such a steer
// must not be sent, its caller has been or will be told it failed. A claimed
// steer is never claimed again: a send whose outcome is unknown is given up,
// never repeated.
func (s *Store) ClaimAgentSteer(ctx context.Context, owner uuid.UUID, sandboxID, id, bootID string) (bool, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE agent_commands SET delivered_boot_id = $4, updated_at = now()
		WHERE sandbox_id = $1 AND owner_id = $2 AND id = $3 AND kind = 'steer' AND state = 'pending'
		  AND delivered_boot_id IS NULL AND created_at > now() - $5 * interval '1 millisecond'`,
		sandboxID, owner, id, bootID, AgentSteerMaxAge.Milliseconds())
	if err != nil {
		return false, fmtError("claim agent steer", err)
	}
	return tag.RowsAffected() == 1, nil
}

// FailAgentSteerIfUnsent gives up a steer that was not claimed for sending,
// in one statement: it goes failed with reason. It reports false, and changes
// nothing, when the steer was claimed (it may have reached the agent server:
// the caller waits for the outcome) or is already done or failed.
func (s *Store) FailAgentSteerIfUnsent(ctx context.Context, owner uuid.UUID, sandboxID, id, reason string) (bool, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE agent_commands SET state = 'failed', error = $4, updated_at = now()
		WHERE sandbox_id = $1 AND owner_id = $2 AND id = $3 AND kind = 'steer' AND state = 'pending'
		  AND delivered_boot_id IS NULL`,
		sandboxID, owner, id, agentErrorText(reason))
	if err != nil {
		return false, fmtError("fail unsent agent steer", err)
	}
	return tag.RowsAffected() == 1, nil
}
