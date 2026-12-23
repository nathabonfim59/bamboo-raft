package db

// Agent store, part 5: writing events. The agent server's events come in
// batches ([Store.ApplyAgentEvents]); the control plane writes some itself
// ([Store.InsertAgentEvent], and the prompt event of [Store.EnqueueAgentPrompt])
// so that GET /events shows a prompt before it is delivered. Both go through the
// sandbox's clock row (migration 00043), which is locked until the
// transaction ends: timestamps rise strictly per sandbox, in commit order.
// Writers that take it do so before any other row of their transaction (the
// sandbox row and the runner row apart), so that they cannot deadlock.

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// agentClockTx makes the sandbox's clock row when it has none, locks it and
// returns the newest timestamp given. [ErrNotFound] when the row belongs to
// another owner.
func agentClockTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string) (int64, error) {
	var last int64
	err := tx.QueryRow(ctx, `
		INSERT INTO agent_event_clocks AS k (sandbox_id, owner_id) VALUES ($1, $2)
		ON CONFLICT (sandbox_id) DO UPDATE SET sandbox_id = EXCLUDED.sandbox_id
		WHERE k.owner_id = EXCLUDED.owner_id
		RETURNING last_event_ts`, sandboxID, owner).Scan(&last)
	if err != nil {
		return 0, errNoRows("lock agent event clock", err)
	}
	return last, nil
}

// agentSaveClockTx stores the clock the transaction moved.
func agentSaveClockTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string, last int64) error {
	if _, err := tx.Exec(ctx, `
		UPDATE agent_event_clocks SET last_event_ts = $3 WHERE sandbox_id = $1 AND owner_id = $2`,
		sandboxID, owner, last); err != nil {
		return fmtError("save agent event clock", err)
	}
	return nil
}

// agentEventRefsOK checks that what an event names belongs to the sandbox: its
// conversation exists, and its task is not a prompt run of another sandbox. It
// returns the reason when not.
func agentEventRefsOK(ctx context.Context, q rowQuerier, sandboxID string, e *agentwire.SandboxEvent) (string, error) {
	if e.ConversationID != "" {
		ok, err := agentExists(ctx, q,
			`SELECT 1 FROM agent_conversations WHERE sandbox_id = $1 AND id = $2`, sandboxID, e.ConversationID)
		if err != nil {
			return "", err
		}
		if !ok {
			return AgentIgnoredUnknownConversation, nil
		}
	}
	if e.TaskID != "" {
		other, err := agentExists(ctx, q,
			`SELECT 1 FROM prompt_runs WHERE id = $1 AND sandbox_id <> $2`, e.TaskID, sandboxID)
		if err != nil {
			return "", err
		}
		if other {
			return AgentIgnoredForeignTask, nil
		}
	}
	return "", nil
}

// agentUpsertEventTx inserts an event, with the next timestamp of the clock, or
// replaces the event of that id and keeps its timestamp. clock is the newest
// timestamp given so far and moves on an insert; the caller saves it. A final
// (not streaming) event drops the open text of its id.
func agentUpsertEventTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string, e *agentwire.SandboxEvent, now time.Time, clock *int64) (ref AgentEventRef, replaced, changed bool, err error) {
	var data *string
	if len(e.Data) > 0 {
		text := string(e.Data)
		data = &text
	}
	var ts int64
	err = tx.QueryRow(ctx, `
		SELECT ts FROM agent_events WHERE sandbox_id = $1 AND id = $2 FOR UPDATE`,
		sandboxID, e.ID).Scan(&ts)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return AgentEventRef{}, false, false, fmtError("lock agent event", err)
	}
	// Every insert and every update that changes the row takes the sandbox's
	// next revision, from a trigger (migration 00045) under the clock row the
	// caller locked: the event stream reads changes by it. An identical
	// replacement updates nothing, so it takes no revision and wakes no stream.
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		ts = max(now.UnixMilli(), *clock+1)
		if _, err := tx.Exec(ctx, `
			INSERT INTO agent_events (sandbox_id, id, owner_id, type, ts, task_id, conversation_id, data,
				created_at, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9, $9)`,
			sandboxID, e.ID, owner, string(e.Type), ts, e.TaskID, e.ConversationID, data, now); err != nil {
			return AgentEventRef{}, false, false, fmtError("insert agent event", err)
		}
		*clock = ts
		changed = true
	default:
		replaced = true
		tag, err := tx.Exec(ctx, `
			UPDATE agent_events SET type = $3, task_id = $4, conversation_id = $5, data = $6::jsonb, updated_at = $7
			WHERE sandbox_id = $1 AND id = $2 AND owner_id = $8
			  AND (type, task_id, conversation_id, data) IS DISTINCT FROM ($3, $4, $5, $6::jsonb)`,
			sandboxID, e.ID, string(e.Type), e.TaskID, e.ConversationID, data, now, owner)
		if err != nil {
			return AgentEventRef{}, false, false, fmtError("replace agent event", err)
		}
		changed = tag.RowsAffected() == 1
	}
	if !agentStreaming(e.Data) {
		if _, err := tx.Exec(ctx,
			`DELETE FROM agent_texts WHERE sandbox_id = $1 AND event_id = $2`, sandboxID, e.ID); err != nil {
			return AgentEventRef{}, false, false, fmtError("drop agent text", err)
		}
	}
	return AgentEventRef{ID: e.ID, TS: ts}, replaced, changed, nil
}

// event inserts or replaces an event of the agent server. A replaced one keeps
// its timestamp.
func (ia *itemApply) event(ctx context.Context, tx pgx.Tx, e *agentwire.SandboxEvent) (string, error) {
	reason, err := agentEventRefsOK(ctx, tx, ia.sandboxID, e)
	if err != nil || reason != "" {
		return reason, err
	}
	ref, replaced, changed, err := agentUpsertEventTx(ctx, tx, ia.owner, ia.sandboxID, e, ia.now, &ia.clock)
	if err != nil {
		return "", err
	}
	if changed {
		ia.part.changedEvents++
	}
	if replaced {
		ia.part.ReplacedEvents = append(ia.part.ReplacedEvents, ref)
	} else {
		ia.part.NewEvents = append(ia.part.NewEvents, ref)
	}
	return "", nil
}

// InsertAgentEvent writes an event the control plane makes itself (a prompt
// event when a prompt is queued, say), in the sandbox's event order: a new id
// gets the next timestamp, and an id that exists is replaced and keeps its
// own. The event's Timestamp is ignored. It must pass the event's Validate.
// replaced says whether the id existed. [ErrNotFound] for a sandbox that is not
// the owner's or is deleted, or a conversation the sandbox has no row for;
// [ErrConflict] for a task id that is a prompt run of another sandbox.
//
// The agent server may send an event of the same id later: it replaces this
// one and keeps its place.
func (s *Store) InsertAgentEvent(ctx context.Context, owner uuid.UUID, sandboxID string, e *agentwire.SandboxEvent, now time.Time) (ref AgentEventRef, replaced bool, err error) {
	if err := e.Validate(); err != nil {
		return AgentEventRef{}, false, err
	}
	err = s.runTx(ctx, "insert agent event", func(ctx context.Context, tx pgx.Tx) error {
		if err := agentLockLiveSandbox(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		clock, err := agentClockTx(ctx, tx, owner, sandboxID)
		if err != nil {
			return err
		}
		reason, err := agentEventRefsOK(ctx, tx, sandboxID, e)
		if err != nil {
			return err
		}
		switch reason {
		case "":
		case AgentIgnoredForeignTask:
			return ErrConflict
		default:
			return ErrNotFound
		}
		var changed bool
		ref, replaced, changed, err = agentUpsertEventTx(ctx, tx, owner, sandboxID, e, now, &clock)
		if err != nil {
			return err
		}
		if changed {
			if err := agentStreamNotifyTx(ctx, tx, sandboxID); err != nil {
				return err
			}
		}
		return agentSaveClockTx(ctx, tx, owner, sandboxID, clock)
	})
	if err != nil {
		return AgentEventRef{}, false, err
	}
	return ref, replaced, nil
}
