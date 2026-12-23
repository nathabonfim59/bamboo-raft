package db

// Agent store, part 6: what the agent runs change on the sandbox row (its state
// and its auto-stop deadline), and the reads the v1 agent routes make besides
// those of agent_read.go. Added by B2 in a file of its own.
//
// States: a live sandbox is running while a prompt run of it is running, idle
// once it was running and none is, and ready from every boot until its first
// run starts (the lifecycle sets ready at each boot; [AgentSandboxSync].Boot
// does it for a new start of the agent server and for a reset). Every writer
// of agent runs (hello, event batches, the dispatcher's marks, the lifecycle's
// interrupts) sets the state in its own transaction, so no crash between two
// writes leaves a sandbox running with nothing running, and each move is a
// state event. The sync writes only ready, idle and running.
//
// Auto-stop: when the sandbox has a TTL, a run start and, at most once a
// minute, any other agent activity push archiveAfter (expires_at) to now + TTL.
// It is never pulled earlier. The once-a-minute rule needs no column: the last
// push was at expires_at - TTL.

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// AgentActiveWindow is how recent an agent's activity must be for the TTL
// reaper to spare a sandbox whose prompt run is running ([Store.SandboxesExpiring]).
const AgentActiveWindow = 10 * time.Minute

// AgentSandboxSync says what happened to a sandbox's agent runs.
type AgentSandboxSync struct {
	// RunStarted is set when a run went running: the deadline is pushed
	// whatever the time of the last push.
	RunStarted bool
	// Activity is set for any other agent activity (events applied): the
	// deadline is pushed when the last push is over a minute old.
	Activity bool
	// Boot is set after the VM started again outside the lifecycle's ready
	// transitions (a reset): idle and running go back to ready when no run is
	// running.
	Boot bool
}

// AgentSandboxState is the sandbox's state after [Store.SyncAgentSandbox].
type AgentSandboxState struct {
	State   SandboxState
	Changed bool
	// DeadlinePushed is true when expires_at moved.
	DeadlinePushed bool
}

// SyncAgentSandbox sets the state of the owner's live sandbox from its prompt
// runs, and pushes its auto-stop deadline as sync says, in one transaction. The
// writers of agent state (hello, event batches, the dispatcher's marks, the
// lifecycle's interrupts) do the same inside their own transaction
// ([agentSyncSandboxTx]); this one is for a boot the lifecycle moved outside
// them. A sandbox that is not the owner's or is deleted is [ErrNotFound].
func (s *Store) SyncAgentSandbox(ctx context.Context, owner uuid.UUID, sandboxID string, sync AgentSandboxSync) (AgentSandboxState, error) {
	var out AgentSandboxState
	err := s.runTx(ctx, "sync agent sandbox", func(ctx context.Context, tx pgx.Tx) error {
		var found bool
		var err error
		out, found, err = agentSyncSandboxTx(ctx, tx, owner, sandboxID, sync)
		if err == nil && !found {
			return ErrNotFound
		}
		return err
	})
	if err != nil {
		return AgentSandboxState{}, err
	}
	return out, nil
}

// agentStateUpdates are the only state writes of the agent sync, one literal
// statement per state: it moves a sandbox between ready, idle and running and
// never writes any other state (archived or error stay with the lifecycle and
// its zero-data-retention check). Each bumps the version, as every state change
// does, and returns the row for its state event.
var agentStateUpdates = map[SandboxState]string{
	StateReady: `UPDATE sandboxes SET state = 'ready', version = version + 1, updated_at = now()
		WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL RETURNING ` + sandboxCols,
	StateIdle: `UPDATE sandboxes SET state = 'idle', version = version + 1, updated_at = now()
		WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL RETURNING ` + sandboxCols,
	StateRunning: `UPDATE sandboxes SET state = 'running', version = version + 1, updated_at = now()
		WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL RETURNING ` + sandboxCols,
}

// agentSyncSandboxTx is [Store.SyncAgentSandbox] inside the caller's
// transaction: it locks the sandbox row (the agent writers hold it already),
// moves a live sandbox to running while a prompt run of it runs, to idle when
// it was running and none does, to ready on sync.Boot when none does, records
// the move as a state event (state.running, state.idle, state.ready, with the
// previous state, for webhooks and audit), and pushes the deadline. A sandbox
// that is not ready, idle or running is left as it is. found is false for a
// sandbox that is not the owner's or is deleted; nothing is written then.
func agentSyncSandboxTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string, sync AgentSandboxSync) (out AgentSandboxState, found bool, err error) {
	var state string
	err = tx.QueryRow(ctx, `
		SELECT state FROM sandboxes WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL
		FOR NO KEY UPDATE`, sandboxID, owner).Scan(&state)
	if errors.Is(err, pgx.ErrNoRows) {
		return AgentSandboxState{}, false, nil
	}
	if err != nil {
		return AgentSandboxState{}, false, fmtError("lock agent sandbox", err)
	}
	out.State = SandboxState(state)
	if out.State != StateReady && out.State != StateIdle && out.State != StateRunning {
		return out, true, nil
	}
	running, err := agentExists(ctx, tx, `
		SELECT 1 FROM prompt_runs WHERE sandbox_id = $1 AND owner_id = $2 AND status = 'running'`,
		sandboxID, owner)
	if err != nil {
		return AgentSandboxState{}, true, err
	}
	next := out.State
	switch {
	case running:
		next = StateRunning
	case sync.Boot:
		next = StateReady
	case out.State == StateRunning:
		next = StateIdle
	}
	if next != out.State {
		sbx, err := scanSandbox(tx.QueryRow(ctx, agentStateUpdates[next], sandboxID, owner))
		if err != nil {
			return AgentSandboxState{}, true, fmtError("set agent sandbox state", err)
		}
		if err := insertStateEventTx(ctx, tx, sbx, out.State, EventInput{}); err != nil {
			return AgentSandboxState{}, true, err
		}
		out.State, out.Changed = next, true
	}
	if !sync.RunStarted && !sync.Activity {
		return out, true, nil
	}
	tag, err := tx.Exec(ctx, `
		UPDATE sandboxes
		SET expires_at = GREATEST(COALESCE(expires_at, '-infinity'), now() + ttl_seconds * interval '1 second')
		WHERE id = $1 AND owner_id = $2 AND ttl_seconds IS NOT NULL AND ttl_seconds > 0
		  AND ($3 OR expires_at IS NULL
		       OR expires_at < now() + ttl_seconds * interval '1 second' - interval '1 minute')`,
		sandboxID, owner, sync.RunStarted)
	if err != nil {
		return AgentSandboxState{}, true, fmtError("push agent sandbox deadline", err)
	}
	out.DeadlinePushed = tag.RowsAffected() == 1
	return out, true, nil
}

// agentSyncRunsTx syncs the sandbox after runs changed in the caller's
// transaction: a started run pushes the deadline, any change may move the state.
// Nothing happens without a change.
func agentSyncRunsTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string, changes ...AgentRunChange) error {
	if len(changes) == 0 {
		return nil
	}
	var sync AgentSandboxSync
	for _, c := range changes {
		sync.RunStarted = sync.RunStarted || c.Started()
	}
	if _, _, err := agentSyncSandboxTx(ctx, tx, owner, sandboxID, sync); err != nil {
		return err
	}
	// A stream that follows one of the runs ends with done.
	return agentStreamNotifyTx(ctx, tx, sandboxID)
}

// InterruptAgentRunsOfBoot ends the running prompt runs that went running in
// the agent server boot bootID (any boot when bootID is empty) as interrupted
// with reason as their error, and sets the sandbox's state from what is left,
// in one transaction. The lifecycle calls it when that boot's processes are
// gone: a disk stop, a reset, a node loss, a delete. Runs of a newer boot (a
// reset's VM may say hello before the lifecycle gets here) are left alone, and
// so are queued runs: one never delivered goes out after the next boot, one
// delivered to the old boot and never started goes to the next boot after its
// hello (agent_redeliver.go). It returns the runs it ended.
func (s *Store) InterruptAgentRunsOfBoot(ctx context.Context, owner uuid.UUID, sandboxID, bootID, reason string) ([]AgentRunChange, error) {
	reason = agentErrorText(reason)
	var changes []AgentRunChange
	err := s.runTx(ctx, "interrupt agent runs of a boot", func(ctx context.Context, tx pgx.Tx) error {
		if err := agentLockSandbox(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		if _, _, err := agentLockRunner(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		var err error
		changes, err = agentEndRunsTx(ctx, tx, sandboxID, agentwire.PromptInterrupted, reason,
			`AND status = 'running' AND owner_id = $4 AND ($5 = '' OR boot_id = $5)`, owner, bootID)
		if err != nil {
			return err
		}
		// Their replies are not written on (agent_stream_orphans.go).
		if _, err := agentFinalizeStreamingTx(ctx, tx, owner, sandboxID, false, agentRunIDs(changes), time.Now()); err != nil {
			return err
		}
		return agentSyncRunsTx(ctx, tx, owner, sandboxID, changes...)
	})
	if err != nil {
		return nil, err
	}
	return changes, nil
}

// AgentBootOf returns the boot id of the last hello of the sandbox's agent
// server, or "" when it never said one: the boot whose runs a reset or a node
// loss is about to end.
func (s *Store) AgentBootOf(ctx context.Context, owner uuid.UUID, sandboxID string) (string, error) {
	var boot string
	err := s.pool.QueryRow(ctx, `SELECT boot_id FROM agent_runners WHERE sandbox_id = $1 AND owner_id = $2`,
		sandboxID, owner).Scan(&boot)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmtError("read agent boot", err)
	}
	return boot, nil
}

// AgentSandboxIsCopy reports whether the owner's sandbox was made from another
// one's disk, so that its conversations are on its disk before its agent
// server lists them: a fork (its fork job, enqueued with the row at admission
// and never deleted; restore_source_generation_id is not a mark of a copy, a
// resume or a move of the sandbox's own disk sets it too), a saved snapshot or
// a share code (snapshot_id, from_saved_snapshot_id, from_snapshot_id,
// from_manifest_key). A missing
// sandbox is [ErrNotFound].
func (s *Store) AgentSandboxIsCopy(ctx context.Context, owner uuid.UUID, sandboxID string) (bool, error) {
	var copied bool
	err := s.pool.QueryRow(ctx, `
		SELECT x.snapshot_id IS NOT NULL OR x.from_saved_snapshot_id IS NOT NULL
		       OR x.from_snapshot_id <> '' OR x.from_manifest_key <> ''
		       OR EXISTS (SELECT 1 FROM jobs j WHERE j.sandbox_id = x.id AND j.owner_id = x.owner_id AND j.kind = $3)
		FROM sandboxes x WHERE x.id = $1 AND x.owner_id = $2 AND x.deleted_at IS NULL`,
		sandboxID, owner, string(JobFork)).Scan(&copied)
	if err != nil {
		return false, errNoRows("read agent sandbox origin", err)
	}
	return copied, nil
}

// agentDropUnknownConversationsTx removes the conversation rows that a prompt
// to a conversation the sandbox did not have made, when that prompt failed
// without ever running: a copy's agent server did not find the conversation on
// its disk. A row goes only when nothing else knows it: the prompt was not a
// new conversation, its run never started, the row counts that one prompt and
// no other prompt run names the conversation. Then it never becomes the
// sandbox's latest conversation. changes are the runs ended in the caller's
// transaction.
func agentDropUnknownConversationsTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string, changes []AgentRunChange) error {
	for _, c := range changes {
		if c.To != agentwire.PromptFailed || c.ConversationID == "" {
			continue
		}
		if _, err := tx.Exec(ctx, `
			DELETE FROM agent_conversations v
			WHERE v.sandbox_id = $1 AND v.owner_id = $2 AND v.id = $3 AND v.prompts <= 1
			  AND EXISTS (SELECT 1 FROM prompt_runs r
			              WHERE r.id = $4 AND r.sandbox_id = $1 AND r.status = 'failed' AND r.started_at IS NULL)
			  AND EXISTS (SELECT 1 FROM agent_commands c
			              WHERE c.sandbox_id = $1 AND c.id = $4 AND c.kind = 'prompt'
			                AND COALESCE((c.payload -> 'prompt' ->> 'newConversation')::boolean, false) = false)
			  AND NOT EXISTS (SELECT 1 FROM prompt_runs o
			                  WHERE o.sandbox_id = $1 AND o.conversation_id = $3 AND o.id <> $4)`,
			sandboxID, owner, c.ConversationID, c.PromptID); err != nil {
			return fmtError("drop unknown agent conversation", err)
		}
	}
	return nil
}

// LatestAgentRunOf returns the most recently queued prompt run of one
// conversation of the owner's sandbox, without its text; false when the
// conversation has none.
func (s *Store) LatestAgentRunOf(ctx context.Context, owner uuid.UUID, sandboxID, conversationID string) (AgentPromptRun, bool, error) {
	r, err := scanAgentRun(s.pool.QueryRow(ctx, `
		SELECT `+agentRunCols+` FROM prompt_runs
		WHERE sandbox_id = $1 AND owner_id = $2 AND conversation_id = $3
		ORDER BY created_at DESC, id DESC LIMIT 1`, sandboxID, owner, conversationID))
	if errors.Is(err, pgx.ErrNoRows) {
		return AgentPromptRun{}, false, nil
	}
	if err != nil {
		return AgentPromptRun{}, false, fmtError("read latest prompt run", err)
	}
	return r, true, nil
}

// ListAgentEventsIn is [Store.ListAgentEvents] for several conversations at
// once: q.ConversationID is ignored and conversations, when not empty, keeps
// the events of any of them (the v1 events route takes the parameter repeated
// or comma-separated).
func (s *Store) ListAgentEventsIn(ctx context.Context, owner uuid.UUID, sandboxID string, q AgentEventsQuery, conversations []string) (AgentEventsPage, error) {
	if len(conversations) <= 1 {
		q.ConversationID = ""
		if len(conversations) == 1 {
			q.ConversationID = conversations[0]
		}
		return s.ListAgentEvents(ctx, owner, sandboxID, q)
	}
	limit := clamp(q.Limit, 1, MaxAgentEventsLimit, DefaultAgentEventsLimit)
	var afterTS *int64
	var afterID string
	if q.After != nil {
		afterTS, afterID = &q.After.TS, q.After.ID
	}
	types := make([]string, len(q.Types))
	for i, t := range q.Types {
		types[i] = string(t)
	}
	op, order := ">", "ASC"
	if q.Descending {
		op, order = "<", "DESC"
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, type, ts, task_id, conversation_id, data::text FROM agent_events
		WHERE sandbox_id = $1 AND owner_id = $2
		  AND ($3::bigint IS NULL OR (ts, id) `+op+` ($3::bigint, $4::text))
		  AND conversation_id = ANY ($5::text[])
		  AND (cardinality($6::text[]) = 0 OR type = ANY ($6::text[]))
		ORDER BY ts `+order+`, id `+order+` LIMIT $7`,
		sandboxID, owner, afterTS, afterID, conversations, types, limit+1)
	if err != nil {
		return AgentEventsPage{}, fmtError("list agent events", err)
	}
	events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (agentwire.SandboxEvent, error) {
		var (
			e    agentwire.SandboxEvent
			typ  string
			data *string
		)
		err := row.Scan(&e.ID, &typ, &e.Timestamp, &e.TaskID, &e.ConversationID, &data)
		e.Type = agentwire.EventType(typ)
		if data != nil {
			e.Data = agentCompact(*data)
		}
		return e, err
	})
	if err != nil {
		return AgentEventsPage{}, fmtError("read agent events", err)
	}
	page := AgentEventsPage{}
	if len(events) > limit {
		page.HasMore = true
		events = events[:limit]
	}
	if err := s.agentMergeTexts(ctx, sandboxID, events); err != nil {
		return AgentEventsPage{}, err
	}
	page.Events = events
	return page, nil
}
