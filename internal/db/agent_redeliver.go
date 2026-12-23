package db

// Agent store, part 7: re-delivery of the prompts an earlier boot of the agent
// server took but never started (migration 00044). Added by B2 (after the KVM
// end-to-end run) in a file of its own.
//
// A prompt delivered while another run of its conversation runs waits in the
// agent server's memory. If the agent server's boot ends there (a disk stop, a
// reset, a crash), that prompt never ran: it must go to the next boot, or it
// stays queued forever. The new boot's hello sends it back to pending and holds
// it ([agentRequeueEarlierBootTx]): held_at is set, the hold's clock, and
// held_seq, the old boot's last outbox seq as that hello stated it. A held
// prompt is not sent before the old boot's outbox has been applied (the
// runner's acked_seq reached held_seq), so that a run the old boot did start or
// end is known first ([agentRedeliveryGate]). Until the
// dispatcher claims it for the new boot ([Store.ClaimHeldAgentPrompt], before
// the request), any item about a held prompt is the old boot's:
//
//   - the old outbox says it went running: it ran in the dead boot. It ends
//     interrupted ([AgentErrRestarted]), may still be corrected to finished or
//     failed by a later item of that outbox (restart_seq), and is never sent
//     again ([itemApply.heldRunStarted]);
//   - the old outbox says it finished, failed or was interrupted: it ends so
//     (also without a running item before it), its command is done and is
//     never sent again;
//   - neither: once the outbox is drained the dispatcher claims it for the
//     runner's boot, which ends the hold, and sends it, in seq order, under its
//     own id, which makes the agent server's intake idempotent. From the claim
//     on, a running item is the new boot's own, even if it lands before the
//     dispatcher records the delivery;
//   - the outbox is not applied within [AgentRedeliveryHold] of the latest
//     hello that held it: the run ends failed ([AgentErrRedeliveryExpired]),
//     its command is done and never sent, and the gate opens for the commands
//     after it ([Store.AgentRedeliveryWaits]). A later new-boot hello while it
//     is held holds it again and restarts the clock. Once the outbox is
//     applied the age no longer matters: the prompt is known not started.
//
// A prompt claimed for a boot whose delivery was not recorded (the request's
// outcome is unknown) when another boot says hello is held again the same way.
//
// Steers and interrupts are never re-delivered: one delivered was answered at
// delivery (its command is done). One still pending at a new boot's hello is
// closed there: an interrupt as done with nothing to stop (the restart ended
// every run of the old boot, and sent to the new boot it would stop a
// re-delivered prompt), a steer as failed (the turn it was for ended with the
// restart).

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// AgentRedeliveryHold is how long a held prompt waits for the old boot's
// outbox, from the latest new-boot hello that held it (held_at).
// agentRedeliveryHoldSQL is the same bound for the queries.
const AgentRedeliveryHold = 5 * time.Minute

const agentRedeliveryHoldSQL = `interval '5 minutes'`

// AgentErrRedeliveryExpired is the error of a held prompt whose old outbox did
// not arrive within [AgentRedeliveryHold]: whether it ran is unknown, so it is
// not sent; the caller may send it again.
const AgentErrRedeliveryExpired = "the sandbox restarted and its agent server's outbox never arrived; send the prompt again"

// AgentErrSteerRestarted is the error of a steer that was still pending when
// the agent server started again: the turn it was for is gone.
const AgentErrSteerRestarted = "the agent server restarted before the steer was delivered"

// agentHeldCommand is the condition, on agent_commands c, of a prompt held for
// re-delivery.
const agentHeldCommand = `c.kind = 'prompt' AND c.state = 'pending' AND c.held_at IS NOT NULL`

// agentHeldWaiting is the condition, on agent_commands c and agent_runners r,
// of a held prompt whose old outbox is not applied yet.
const agentHeldWaiting = agentHeldCommand + ` AND r.acked_seq < c.held_seq`

// agentRedeliveryGate is the condition, on agent_runners r, under which the
// sandbox's commands wait: a held prompt within its hold whose old outbox is
// not applied yet. The dispatcher sends in order, so the commands after a held
// prompt wait with it.
const agentRedeliveryGate = `EXISTS (
	SELECT 1 FROM agent_commands c WHERE c.sandbox_id = r.sandbox_id AND ` + agentHeldWaiting + `
	  AND c.held_at > now() - ` + agentRedeliveryHoldSQL + `)`

// AgentRedeliveryWaits reports whether the sandbox's commands wait for the old
// boot's outbox before a held prompt is re-delivered. The dispatcher asks it
// before each command. A sandbox without a held prompt behind an outbox that
// is not applied is answered by one read without locks. Otherwise, in one
// transaction, it first ends the held prompts whose hold passed: run failed
// ([AgentErrRedeliveryExpired]), command done, never sent; their ids are
// returned, and a caller holding a list of pending commands must list them
// again. waits is false when the sandbox has no runner; [ErrNotFound] for a
// sandbox that is not the owner's.
func (s *Store) AgentRedeliveryWaits(ctx context.Context, owner uuid.UUID, sandboxID string) (waits bool, expired []string, err error) {
	var held bool
	if err := s.pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM agent_runners r JOIN agent_commands c ON c.sandbox_id = r.sandbox_id
		               WHERE r.sandbox_id = $1 AND r.owner_id = $2 AND `+agentHeldWaiting+`)`,
		sandboxID, owner).Scan(&held); err != nil {
		return false, nil, fmtError("read agent redelivery gate", err)
	}
	if !held {
		return false, nil, nil
	}
	err = s.runTx(ctx, "agent redelivery gate", func(ctx context.Context, tx pgx.Tx) error {
		waits, expired = false, nil
		if err := agentLockSandbox(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		if _, found, err := agentLockRunner(ctx, tx, owner, sandboxID); err != nil || !found {
			return err
		}
		rows, err := tx.Query(ctx, `
			SELECT c.id FROM agent_commands c JOIN agent_runners r ON r.sandbox_id = c.sandbox_id
			WHERE c.sandbox_id = $1 AND `+agentHeldWaiting+`
			  AND c.held_at <= now() - `+agentRedeliveryHoldSQL+`
			ORDER BY c.seq`, sandboxID)
		if err != nil {
			return fmtError("read expired held prompts", err)
		}
		expired, err = pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return fmtError("read expired held prompts", err)
		}
		if len(expired) > 0 {
			changes, err := agentEndRunsTx(ctx, tx, sandboxID, agentwire.PromptFailed, AgentErrRedeliveryExpired,
				`AND id = ANY($4)`, expired)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `
				UPDATE agent_commands SET held_at = NULL, held_seq = NULL WHERE sandbox_id = $1 AND id = ANY($2)`,
				sandboxID, expired); err != nil {
				return fmtError("end expired holds", err)
			}
			if err := agentSyncRunsTx(ctx, tx, owner, sandboxID, changes...); err != nil {
				return err
			}
		}
		return tx.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM agent_runners r
			               WHERE r.sandbox_id = $1 AND r.owner_id = $2 AND `+agentRedeliveryGate+`)`,
			sandboxID, owner).Scan(&waits)
	})
	if err != nil {
		return false, nil, err
	}
	return waits, expired, nil
}

// ClaimHeldAgentPrompt claims a pending prompt for the runner's boot bootID
// before the dispatcher sends it, a first delivery included: delivered_boot_id
// becomes bootID and a hold is cleared, so from now on an item about its run is
// that boot's own, and if the request's outcome is lost and the boot ends, the
// next boot's hello holds the prompt behind this boot's outbox. It runs in one transaction that locks the sandbox, the runner and the
// command rows, in that order, and checks the boot and the outbox under those
// locks: a new-boot hello cannot slip in between. Once the old outbox is
// applied the hold's age does not matter. It reports false, changing nothing,
// when the prompt is not pending, bootID is not the runner's boot, or the old
// outbox is not applied yet: the caller does not send it and lists again.
//
// A pending prompt that is not held and was last claimed for a boot that is
// not the runner's (its request's outcome unknown) is held again here, with
// the runner's outbox, and false is returned: it goes once that outbox is
// applied. One whose run is no longer queued is closed as done instead.
func (s *Store) ClaimHeldAgentPrompt(ctx context.Context, owner uuid.UUID, sandboxID, id, bootID string) (bool, error) {
	var claimed bool
	err := s.runTx(ctx, "claim held agent prompt", func(ctx context.Context, tx pgx.Tx) error {
		claimed = false
		if err := agentLockSandbox(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		var (
			runnerBoot     string
			acked, lastSeq int64
		)
		err := tx.QueryRow(ctx, `
			SELECT boot_id, acked_seq, outbox_last_seq FROM agent_runners
			WHERE sandbox_id = $1 AND owner_id = $2 FOR UPDATE`, sandboxID, owner).Scan(&runnerBoot, &acked, &lastSeq)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmtError("lock agent runner", err)
		}
		if runnerBoot != bootID {
			return nil
		}
		var (
			kind, state, delivered string
			heldSeq                *int64
			status                 string
		)
		err = tx.QueryRow(ctx, `
			SELECT c.kind, c.state, COALESCE(c.delivered_boot_id, ''), c.held_seq, COALESCE(p.status, '')
			FROM agent_commands c LEFT JOIN prompt_runs p ON p.sandbox_id = c.sandbox_id AND p.id = c.id
			WHERE c.sandbox_id = $1 AND c.owner_id = $2 AND c.id = $3
			FOR UPDATE OF c`, sandboxID, owner, id).Scan(&kind, &state, &delivered, &heldSeq, &status)
		if err != nil {
			return errNoRows("lock agent prompt", err)
		}
		if kind != string(agentwire.CommandPrompt) || state != string(AgentCommandPending) {
			return nil
		}
		switch {
		case heldSeq != nil:
			if acked < *heldSeq {
				return nil // the old outbox is not applied yet
			}
		case delivered != "" && delivered != bootID:
			// Claimed for an earlier boot and not recorded: hold it again.
			if st := agentwire.PromptStatus(status); st != agentwire.PromptQueued && st != agentwire.PromptSending {
				_, err := tx.Exec(ctx, `
					UPDATE agent_commands SET state = 'done', held_at = NULL, held_seq = NULL, updated_at = now()
					WHERE sandbox_id = $1 AND id = $2`, sandboxID, id)
				return fmtErrorOrNil("close stale agent prompt", err)
			}
			_, err := tx.Exec(ctx, `
				UPDATE agent_commands SET held_at = now(), held_seq = $3, updated_at = now()
				WHERE sandbox_id = $1 AND id = $2`, sandboxID, id, lastSeq)
			return fmtErrorOrNil("hold stale agent prompt", err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE agent_commands SET held_at = NULL, held_seq = NULL, delivered_boot_id = $3, updated_at = now()
			WHERE sandbox_id = $1 AND id = $2`, sandboxID, id, bootID); err != nil {
			return fmtError("claim held agent prompt", err)
		}
		claimed = true
		return nil
	})
	if err != nil {
		return false, err
	}
	return claimed, nil
}

// fmtErrorOrNil is fmtError for an error that may be nil.
func fmtErrorOrNil(op string, err error) error {
	if err == nil {
		return nil
	}
	return fmtError(op, err)
}

// agentRequeueEarlierBootTx runs in a new boot's hello, before the hello fails
// the old boot's delivered commands and interrupts its runs. It holds the
// prompts delivered, held or claimed for another boot whose run never started:
// pending, held_at now (a hold in progress starts again), held_seq the hello's
// outbox lastSeq, their runs taken out of that boot (boot_id empty), so the
// hello's restart interrupt passes them by.
// It closes the steers and interrupts still pending (see the file comment). It
// returns the ids of the held prompts.
func agentRequeueEarlierBootTx(ctx context.Context, tx pgx.Tx, sandboxID, bootID string, lastSeq int64) ([]string, error) {
	rows, err := tx.Query(ctx, `
		WITH held AS (
			SELECT c.id FROM agent_commands c
			JOIN prompt_runs p ON p.sandbox_id = c.sandbox_id AND p.id = c.id
			WHERE c.sandbox_id = $1 AND c.kind = 'prompt'
			  AND (c.state = 'delivered' OR (c.state = 'pending' AND c.delivered_boot_id IS NOT NULL))
			  AND c.delivered_boot_id <> $2
			  AND p.status IN ('sending', 'queued') AND p.started_at IS NULL
			ORDER BY c.id
			FOR UPDATE OF c, p)
		UPDATE agent_commands c
		SET state = 'pending', held_at = now(), held_seq = $3, next_attempt_at = now(), updated_at = now()
		FROM held WHERE c.sandbox_id = $1 AND c.id = held.id
		RETURNING c.id`, sandboxID, bootID, lastSeq)
	if err != nil {
		return nil, fmtError("hold earlier-boot prompts", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmtError("read held prompts", err)
	}
	if len(ids) > 0 {
		if _, err := tx.Exec(ctx, `
			UPDATE prompt_runs SET boot_id = '' WHERE sandbox_id = $1 AND id = ANY($2)`, sandboxID, ids); err != nil {
			return nil, fmtError("release held prompt runs", err)
		}
	}
	if _, err := tx.Exec(ctx, `
		UPDATE agent_commands c SET state = 'done', updated_at = now()
		FROM (SELECT id FROM agent_commands WHERE sandbox_id = $1 AND kind = 'interrupt' AND state = 'pending'
		      ORDER BY id FOR UPDATE) o
		WHERE c.sandbox_id = $1 AND c.id = o.id`, sandboxID); err != nil {
		return nil, fmtError("close pending interrupts", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE agent_commands c SET state = 'failed', error = $2, updated_at = now()
		FROM (SELECT id FROM agent_commands WHERE sandbox_id = $1 AND kind = 'steer' AND state = 'pending'
		      ORDER BY id FOR UPDATE) o
		WHERE c.sandbox_id = $1 AND c.id = o.id`, sandboxID, AgentErrSteerRestarted); err != nil {
		return nil, fmtError("fail pending steers", err)
	}
	return ids, nil
}

// held reports whether the prompt is held for re-delivery, and locks its
// command: an item about it is then the old boot's ([itemApply.run]). lastSeq
// is held_seq, the end of the old boot's outbox.
func (ia *itemApply) held(ctx context.Context, tx pgx.Tx, promptID string) (held bool, lastSeq int64, err error) {
	err = tx.QueryRow(ctx, `
		SELECT c.held_seq FROM agent_commands c
		WHERE c.sandbox_id = $1 AND c.id = $2 AND `+agentHeldCommand+`
		FOR UPDATE`, ia.sandboxID, promptID).Scan(&lastSeq)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, 0, nil
	}
	if err != nil {
		return false, 0, fmtError("read held prompt", err)
	}
	return true, lastSeq, nil
}

// heldRunStarted ends a held prompt that the old boot's outbox says went
// running: interrupted as restarted, correctable by a later item of the old
// outbox up to lastSeq; its command is done and never re-sent.
func (ia *itemApply) heldRunStarted(ctx context.Context, tx pgx.Tx, promptID string, lastSeq int64) error {
	if _, err := tx.Exec(ctx, `
		UPDATE agent_commands SET state = 'done', held_at = NULL, held_seq = NULL, updated_at = now()
		WHERE sandbox_id = $1 AND id = $2`, ia.sandboxID, promptID); err != nil {
		return fmtError("close held prompt", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE prompt_runs SET status = 'interrupted', error = $3, started_at = $4, ended_at = $4, restart_seq = $5
		WHERE sandbox_id = $1 AND id = $2`,
		ia.sandboxID, promptID, AgentErrRestarted, ia.now, lastSeq); err != nil {
		return fmtError("end held prompt run", err)
	}
	return nil
}

// agentWakeIfDrainedTx announces the sandbox's commands once the batch that
// was just applied opened the redelivery gate: held prompts exist and acked_seq
// reached their held_seq. It runs in the batch's transaction after the
// runner's acked_seq was saved.
func agentWakeIfDrainedTx(ctx context.Context, tx pgx.Tx, sandboxID string) error {
	var held bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM agent_runners r JOIN agent_commands c ON c.sandbox_id = r.sandbox_id
		               WHERE r.sandbox_id = $1 AND `+agentHeldCommand+` AND r.acked_seq >= c.held_seq)`,
		sandboxID).Scan(&held); err != nil {
		return fmtError("read drained redelivery", err)
	}
	if !held {
		return nil
	}
	if err := agentMakeDueTx(ctx, tx, sandboxID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `SELECT pg_notify($1, $2)`, AgentCommandsChannel, sandboxID); err != nil {
		return fmtError("notify held prompts", err)
	}
	return nil
}

// agentMakeDueTx makes the sandbox's pending commands due now. The rows are
// locked in id order first, so two writers waking one sandbox cannot deadlock.
func agentMakeDueTx(ctx context.Context, tx pgx.Tx, sandboxID string) error {
	if _, err := tx.Exec(ctx, `
		UPDATE agent_commands c SET next_attempt_at = now()
		FROM (SELECT id FROM agent_commands WHERE sandbox_id = $1 AND state = 'pending' AND next_attempt_at > now()
		      ORDER BY id FOR UPDATE) o
		WHERE c.sandbox_id = $1 AND c.id = o.id`, sandboxID); err != nil {
		return fmtError("make agent commands due", err)
	}
	return nil
}
