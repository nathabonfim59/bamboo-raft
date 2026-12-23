package db

// Agent store, part 2: applying the event batches the agent server of a
// sandbox sends (migration 00043). The batch is validated by agentwire before
// it gets here; this file enforces the state machines and the tenant rules
// again, because the sandbox writes everything in it and any process of the
// sandbox can forge an item:
//
//   - items with seq <= the stored acked seq are skipped, the rest are applied
//     in order, each in its own savepoint, so one item that breaks a database
//     rule (an invalid JSON character, say) is ignored and counted instead of
//     failing the batch forever;
//   - an item that names a conversation, run, steer or event that is not the
//     sandbox's own is ignored and counted, with a reason and never a value;
//   - a new event gets ts = max(now, last + 1) under the lock of the sandbox's
//     clock row (agent_event_clocks, see agent_event_write.go), so timestamps
//     rise strictly per sandbox and the commit order is the ts order; a
//     replaced event keeps its ts;
//   - a delta is applied only when its offset is the length of the text stored
//     so far, in UTF-16 code units; a repeat changes nothing.
//
// An event's data.content is replaced, when the event is read, by the open
// text of agent_texts while data.is_streaming is true ([agentContentKey],
// [agentStreamingKey]); the final event of that id deletes the text.

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// The members of an event's data that the store reads.
const (
	agentStreamingKey = "is_streaming"
	agentContentKey   = "content"
)

// Why an item was ignored. A reason never carries a value from the item.
const (
	AgentIgnoredUnknownConversation = "unknown_conversation"
	AgentIgnoredForeignTask         = "foreign_task"
	AgentIgnoredUnknownEvent        = "unknown_event"
	AgentIgnoredNotResponse         = "not_a_response"
	AgentIgnoredNotStreaming        = "not_streaming"
	AgentIgnoredWrongConversation   = "wrong_conversation"
	AgentIgnoredRepeat              = "repeat"
	AgentIgnoredTextTooLong         = "text_too_long"
	AgentIgnoredUnknownRun          = "unknown_run"
	AgentIgnoredIllegalMove         = "illegal_move"
	AgentIgnoredUnknownSteer        = "unknown_steer"
	AgentIgnoredClosedCommand       = "closed_command"
	AgentIgnoredRejected            = "rejected"
)

// AgentEventRef names a stored event and its timestamp.
type AgentEventRef struct {
	ID string
	TS int64
}

// AgentDeltaApplied is a delta that was appended. Length counts UTF-16 code
// units.
type AgentDeltaApplied struct {
	EventID        string
	MessageID      string
	ConversationID string
	Offset         int64
	Length         int64
}

// AgentIgnoredItem is an item that was seen and not applied (not counting
// items skipped because their seq was already acknowledged).
type AgentIgnoredItem struct {
	Seq    uint64
	Kind   agentwire.ItemKind
	Reason string
}

// AgentEventsResult is what a batch changed, for the caller to announce and to
// set the sandbox's state from.
type AgentEventsResult struct {
	// AckedSeq is the highest seq applied, which the answer reports.
	AckedSeq uint64
	// Skipped counts items whose seq was already acknowledged.
	Skipped int
	// NewEvents and ReplacedEvents are the events written, in order.
	NewEvents      []AgentEventRef
	ReplacedEvents []AgentEventRef
	// Deltas are the text appended.
	Deltas []AgentDeltaApplied
	// Runs are the runs that started or ended.
	Runs []AgentRunChange
	// Steers are the ids of the steer commands a steer_result closed.
	Steers []string
	// Conversations are the ids of the conversations a conversation item
	// wrote.
	Conversations []string
	// Ignored are the items that were not applied.
	Ignored []AgentIgnoredItem

	// changedEvents counts the events written that changed: new ones and
	// replacements that differ from what was stored.
	changedEvents int
}

// merge adds the part an item made.
func (r *AgentEventsResult) merge(p *AgentEventsResult) {
	r.NewEvents = append(r.NewEvents, p.NewEvents...)
	r.ReplacedEvents = append(r.ReplacedEvents, p.ReplacedEvents...)
	r.Deltas = append(r.Deltas, p.Deltas...)
	r.Runs = append(r.Runs, p.Runs...)
	r.Steers = append(r.Steers, p.Steers...)
	r.Conversations = append(r.Conversations, p.Conversations...)
	r.changedEvents += p.changedEvents
}

// agentUTF16Len returns the length of s in UTF-16 code units, the unit of a
// delta's offset: a character outside the Basic Multilingual Plane counts 2.
func agentUTF16Len(s string) int64 {
	var n int64
	for _, r := range s {
		if r >= 0x10000 {
			n += 2
		} else {
			n++
		}
	}
	return n
}

// agentStreaming reports whether an event's data says the message is still
// being written.
func agentStreaming(data jsontext.Value) bool {
	if len(data) == 0 {
		return false
	}
	var v map[string]jsontext.Value
	if err := json.Unmarshal(data, &v); err != nil {
		return false
	}
	return string(v[agentStreamingKey]) == "true"
}

// agentRunMoveOK says whether a run may move from one status to another: queued
// (or sending) to running, failed or interrupted; running to finished, failed
// or interrupted.
func agentRunMoveOK(from, to agentwire.PromptStatus) bool {
	switch from {
	case agentwire.PromptQueued, agentwire.PromptSending:
		return to == agentwire.PromptRunning || to == agentwire.PromptFailed || to == agentwire.PromptInterrupted
	case agentwire.PromptRunning:
		return to == agentwire.PromptFinished || to == agentwire.PromptFailed || to == agentwire.PromptInterrupted
	}
	return false
}

// agentRunCorrection says whether an item with seq may move a run that a restart
// interrupted (restartSeq is set) to the end the old boot reached: the item is
// one the old boot's outbox held (seq at most restartSeq) and says finished or
// failed.
func agentRunCorrection(from, to agentwire.PromptStatus, restartSeq *int64, seq uint64) bool {
	return from == agentwire.PromptInterrupted && restartSeq != nil && seq <= uint64(*restartSeq) &&
		(to == agentwire.PromptFinished || to == agentwire.PromptFailed)
}

// agentApply is the state of one batch.
type agentApply struct {
	owner     uuid.UUID
	sandboxID string
	// bootID is the boot of the batch, the runner's current one.
	bootID string
	now    time.Time
	// clock is the newest event timestamp given so far, in milliseconds.
	clock int64
	res   *AgentEventsResult
}

// itemApply is the state of one item: what it adds to the result and the clock
// move are kept apart until its savepoint commits.
type itemApply struct {
	*agentApply
	// seq is the outbox seq of the item.
	seq   uint64
	clock int64
	part  AgentEventsResult
}

// ApplyAgentEvents applies a batch from the agent server of a sandbox, in one
// transaction. req must have passed
// Validate. A batch whose boot id is not the one of the last hello is
// [ErrAgentStaleBoot]; a sandbox without a runner row is [ErrAgentNoRunner]; one
// that is not the owner's live sandbox is [ErrNotFound]. A batch with a seq
// above math.MaxInt64 is a *agentwire.FieldError and writes nothing. now is the
// time the batch counts as arriving at: new events get timestamps from it.
//
// The transaction locks the sandbox row, then the runner row, then the clock
// row, then the rows of the items.
func (s *Store) ApplyAgentEvents(ctx context.Context, owner uuid.UUID, sandboxID string, req *agentwire.EventsRequest, now time.Time) (AgentEventsResult, error) {
	for i := range req.Items {
		if err := agentSeqField(fmt.Sprintf("items[%d].seq", i), req.Items[i].Seq); err != nil {
			return AgentEventsResult{}, err
		}
	}
	var res AgentEventsResult
	err := s.runTx(ctx, "apply agent events", func(ctx context.Context, tx pgx.Tx) error {
		res = AgentEventsResult{}
		if err := agentLockLiveSandbox(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		var (
			bootID string
			acked  int64
		)
		err := tx.QueryRow(ctx, `
			SELECT boot_id, acked_seq FROM agent_runners
			WHERE sandbox_id = $1 AND owner_id = $2 FOR UPDATE`, sandboxID, owner).Scan(&bootID, &acked)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrAgentNoRunner
		}
		if err != nil {
			return fmtError("lock agent runner", err)
		}
		if bootID != req.BootID {
			return ErrAgentStaleBoot
		}
		// The clock row is locked for the rest of the transaction, before any
		// other row of the batch: a server-written event takes it first too.
		clock, err := agentClockTx(ctx, tx, owner, sandboxID)
		if err != nil {
			return err
		}
		a := &agentApply{owner: owner, sandboxID: sandboxID, bootID: bootID, now: now, clock: clock, res: &res}
		applied := false
		for i := range req.Items {
			it := &req.Items[i]
			if it.Seq <= uint64(acked) {
				res.Skipped++
				continue
			}
			if err := a.applyItem(ctx, tx, it); err != nil {
				return err
			}
			acked = int64(it.Seq)
			applied = true
		}
		res.AckedSeq = uint64(acked)
		if !applied {
			return nil
		}
		if _, err := tx.Exec(ctx, `
			UPDATE agent_runners SET acked_seq = $3 WHERE sandbox_id = $1 AND owner_id = $2`,
			sandboxID, owner, acked); err != nil {
			return fmtError("update agent runner seq", err)
		}
		// B2: held prompts go once the old boot's outbox is applied.
		if err := agentWakeIfDrainedTx(ctx, tx, sandboxID); err != nil {
			return err
		}
		if err := agentSaveClockTx(ctx, tx, owner, sandboxID, a.clock); err != nil {
			return err
		}
		// One notification per batch, however many items it holds, and none
		// for a batch that changed nothing a stream shows (an identical
		// replacement, a repeated delta): the event streams read what changed
		// from the store.
		if res.changedEvents+len(res.Deltas)+len(res.Runs) > 0 {
			if err := agentStreamNotifyTx(ctx, tx, sandboxID); err != nil {
				return err
			}
		}
		// B2: the sandbox's state, deadline and conversations follow the
		// batch in the same transaction (agent_state.go).
		if err := agentDropUnknownConversationsTx(ctx, tx, owner, sandboxID, res.Runs); err != nil {
			return err
		}
		sync := AgentSandboxSync{Activity: true}
		for _, c := range res.Runs {
			sync.RunStarted = sync.RunStarted || c.Started()
		}
		_, _, err = agentSyncSandboxTx(ctx, tx, owner, sandboxID, sync)
		return err
	})
	if err != nil {
		return AgentEventsResult{}, err
	}
	return res, nil
}

// applyItem applies one item in a savepoint. A database error of class 22
// (data) or 23 (constraint) rolls the item back and ignores it; any other error
// fails the batch.
func (a *agentApply) applyItem(ctx context.Context, tx pgx.Tx, it *agentwire.Item) error {
	sp, err := tx.Begin(ctx)
	if err != nil {
		return fmtError("agent item savepoint", err)
	}
	ia := &itemApply{agentApply: a, seq: it.Seq, clock: a.clock}
	reason, err := ia.dispatch(ctx, sp, it)
	if err != nil {
		_ = sp.Rollback(context.WithoutCancel(ctx)) //nolint:errcheck // the batch's transaction decides the outcome
		if code := agentPGCode(err); strings.HasPrefix(code, "22") || strings.HasPrefix(code, "23") {
			a.res.Ignored = append(a.res.Ignored, AgentIgnoredItem{Seq: it.Seq, Kind: it.Kind, Reason: AgentIgnoredRejected})
			return nil
		}
		return err
	}
	if err := sp.Commit(ctx); err != nil {
		return fmtError("agent item release", err)
	}
	if reason != "" {
		a.res.Ignored = append(a.res.Ignored, AgentIgnoredItem{Seq: it.Seq, Kind: it.Kind, Reason: reason})
		return nil
	}
	a.clock = ia.clock
	a.res.merge(&ia.part)
	return nil
}

// dispatch applies the payload of the item's kind and returns why it was
// ignored, if it was.
func (ia *itemApply) dispatch(ctx context.Context, tx pgx.Tx, it *agentwire.Item) (string, error) {
	switch it.Kind {
	case agentwire.ItemEvent:
		return ia.event(ctx, tx, it.Event)
	case agentwire.ItemDelta:
		return ia.delta(ctx, tx, it.Delta)
	case agentwire.ItemRun:
		return ia.run(ctx, tx, it.Run)
	case agentwire.ItemSteerResult:
		return ia.steerResult(ctx, tx, it.SteerResult)
	case agentwire.ItemConversation:
		return ia.conversation(ctx, tx, it.Conversation)
	}
	return AgentIgnoredRejected, nil
}

// agentExists runs a SELECT EXISTS statement.
func agentExists(ctx context.Context, q rowQuerier, sql string, args ...any) (bool, error) {
	var ok bool
	if err := q.QueryRow(ctx, "SELECT EXISTS ("+sql+")", args...).Scan(&ok); err != nil {
		return false, fmtError("agent exists", err)
	}
	return ok, nil
}

// delta appends text to the open message of a streaming response event, only
// at the end of what is stored.
func (ia *itemApply) delta(ctx context.Context, tx pgx.Tx, d *agentwire.Delta) (string, error) {
	var (
		typ       string
		conv      string
		streaming bool
	)
	err := tx.QueryRow(ctx, `
		SELECT type, conversation_id, COALESCE(data ->> 'is_streaming' = 'true', false)
		FROM agent_events WHERE sandbox_id = $1 AND id = $2`, ia.sandboxID, d.EventID).Scan(&typ, &conv, &streaming)
	if errors.Is(err, pgx.ErrNoRows) {
		return AgentIgnoredUnknownEvent, nil
	}
	if err != nil {
		return "", fmtError("read agent event for delta", err)
	}
	switch {
	case typ != string(agentwire.EventResponse):
		return AgentIgnoredNotResponse, nil
	case !streaming:
		return AgentIgnoredNotStreaming, nil
	case conv != d.ConversationID:
		return AgentIgnoredWrongConversation, nil
	}

	var (
		stored      int64
		storedBytes int64
		have        bool
	)
	err = tx.QueryRow(ctx, `
		SELECT utf16_len, octet_length(text) FROM agent_texts
		WHERE sandbox_id = $1 AND event_id = $2 AND message_id = $3 FOR UPDATE`,
		ia.sandboxID, d.EventID, d.MessageID).Scan(&stored, &storedBytes)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
	case err != nil:
		return "", fmtError("lock agent text", err)
	default:
		have = true
	}
	if d.Offset != stored {
		return AgentIgnoredRepeat, nil
	}
	if storedBytes+int64(len(d.Text)) > agentwire.MaxEventBytes {
		return AgentIgnoredTextTooLong, nil
	}
	n := agentUTF16Len(d.Text)
	if have {
		_, err = tx.Exec(ctx, `
			UPDATE agent_texts SET text = text || $4, utf16_len = utf16_len + $5, updated_at = $6
			WHERE sandbox_id = $1 AND event_id = $2 AND message_id = $3`,
			ia.sandboxID, d.EventID, d.MessageID, d.Text, n, ia.now)
	} else {
		_, err = tx.Exec(ctx, `
			INSERT INTO agent_texts (sandbox_id, event_id, message_id, owner_id, text, utf16_len, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			ia.sandboxID, d.EventID, d.MessageID, ia.owner, d.Text, n, ia.now)
	}
	if err != nil {
		return "", fmtError("append agent text", err)
	}
	ia.part.Deltas = append(ia.part.Deltas, AgentDeltaApplied{
		EventID: d.EventID, MessageID: d.MessageID, ConversationID: d.ConversationID, Offset: d.Offset, Length: n,
	})
	return "", nil
}

// run moves a prompt run of this sandbox along its state machine. A run that
// goes running takes the boot of the batch, so that a restart of the agent
// server interrupts it even when its delivery was not recorded yet.
//
// One more move is allowed: a run a restart interrupted ([AgentErrRestarted])
// may still be corrected to the end the old boot reached, from an item whose
// seq is at most the restart's outbox seq. Only a finished or failed item does
// it, once.
func (ia *itemApply) run(ctx context.Context, tx pgx.Tx, u *agentwire.RunUpdate) (string, error) {
	var (
		status     string
		conv       string
		restartSeq *int64
	)
	err := tx.QueryRow(ctx, `
		SELECT status, conversation_id, restart_seq FROM prompt_runs
		WHERE id = $1 AND sandbox_id = $2 AND owner_id = $3 FOR UPDATE`,
		u.PromptID, ia.sandboxID, ia.owner).Scan(&status, &conv, &restartSeq)
	if errors.Is(err, pgx.ErrNoRows) {
		return AgentIgnoredUnknownRun, nil
	}
	if err != nil {
		return "", fmtError("lock prompt run", err)
	}
	from := agentwire.PromptStatus(status)
	// B2: an item about a prompt held for re-delivery is the old boot's,
	// which is gone (agent_redeliver.go): running ends it interrupted, and
	// any end it reached stands, also without a running item before it.
	heldEnd := false
	if u.Status == agentwire.PromptRunning || u.Status.Done() {
		held, lastSeq, err := ia.held(ctx, tx, u.PromptID)
		if err != nil {
			return "", err
		}
		if held && u.Status == agentwire.PromptRunning {
			if err := ia.heldRunStarted(ctx, tx, u.PromptID, lastSeq); err != nil {
				return "", err
			}
			ia.part.Runs = append(ia.part.Runs, AgentRunChange{
				PromptID: u.PromptID, ConversationID: conv, From: from, To: agentwire.PromptInterrupted,
			})
			return "", nil
		}
		heldEnd = held
	}
	if !heldEnd && !agentRunMoveOK(from, u.Status) && !agentRunCorrection(from, u.Status, restartSeq, ia.seq) {
		return AgentIgnoredIllegalMove, nil
	}
	if u.Status == agentwire.PromptRunning {
		_, err = tx.Exec(ctx, `
			UPDATE prompt_runs
			SET status = 'running', started_at = $2, model = COALESCE(NULLIF($3, ''), model),
			    speed = COALESCE(NULLIF($4, ''), speed), boot_id = $5
			WHERE id = $1`, u.PromptID, ia.now, u.Model, string(u.Speed), ia.bootID)
	} else {
		_, err = tx.Exec(ctx, `
			UPDATE prompt_runs
			SET status = $5, ended_at = $2, error = $6, model = COALESCE(NULLIF($3, ''), model),
			    speed = COALESCE(NULLIF($4, ''), speed), restart_seq = NULL
			WHERE id = $1`, u.PromptID, ia.now, u.Model, string(u.Speed), string(u.Status), u.Error)
		if err == nil {
			_, err = tx.Exec(ctx, `
				UPDATE agent_commands SET state = 'done', held_at = NULL, held_seq = NULL, updated_at = now()
				WHERE sandbox_id = $1 AND id = $2 AND kind = 'prompt' AND state IN ('pending', 'delivered')`,
				ia.sandboxID, u.PromptID)
		}
	}
	if err != nil {
		return "", fmtError("update prompt run", err)
	}
	ia.part.Runs = append(ia.part.Runs, AgentRunChange{
		PromptID: u.PromptID, ConversationID: conv, From: from, To: u.Status,
	})
	return "", nil
}

// steerResult closes a steer command of this sandbox with the agent server's
// answer.
func (ia *itemApply) steerResult(ctx context.Context, tx pgx.Tx, r *agentwire.SteerResult) (string, error) {
	var (
		conv  string
		state string
	)
	err := tx.QueryRow(ctx, `
		SELECT COALESCE(payload -> 'steer' ->> 'conversationId', ''), state FROM agent_commands
		WHERE sandbox_id = $1 AND id = $2 AND owner_id = $3 AND kind = 'steer' FOR UPDATE`,
		ia.sandboxID, r.ID, ia.owner).Scan(&conv, &state)
	if errors.Is(err, pgx.ErrNoRows) {
		return AgentIgnoredUnknownSteer, nil
	}
	if err != nil {
		return "", fmtError("lock steer command", err)
	}
	switch {
	case conv != r.ConversationID:
		return AgentIgnoredWrongConversation, nil
	case state == "failed":
		return AgentIgnoredClosedCommand, nil
	}
	answer, err := jsonMarshal(r)
	if err != nil {
		return AgentIgnoredRejected, nil
	}
	if _, err := tx.Exec(ctx, `
		UPDATE agent_commands SET answer = $3::jsonb, state = 'done', updated_at = now()
		WHERE sandbox_id = $1 AND id = $2`, ia.sandboxID, r.ID, string(answer)); err != nil {
		return "", fmtError("close steer command", err)
	}
	ia.part.Steers = append(ia.part.Steers, r.ID)
	return "", nil
}

// conversation writes the counters of a conversation after a turn. The counters
// only rise (the server counts prompts when it queues them), and the last
// harness, model and preview change only when the report is not older than what
// is stored.
func (ia *itemApply) conversation(ctx context.Context, tx pgx.Tx, c *agentwire.ConversationSummary) (string, error) {
	var lastPrompt *time.Time
	if !c.LastPromptAt.IsZero() {
		lastPrompt = &c.LastPromptAt
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO agent_conversations AS cur (sandbox_id, id, owner_id, created_at, last_prompt_at, prompts,
			last_harness, last_model, last_prompt_preview)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (sandbox_id, id) DO UPDATE SET
			prompts = GREATEST(cur.prompts, EXCLUDED.prompts),
			last_harness = CASE WHEN EXCLUDED.last_prompt_at IS NOT NULL
				AND (cur.last_prompt_at IS NULL OR EXCLUDED.last_prompt_at >= cur.last_prompt_at)
				THEN COALESCE(NULLIF(EXCLUDED.last_harness, ''), cur.last_harness) ELSE cur.last_harness END,
			last_model = CASE WHEN EXCLUDED.last_prompt_at IS NOT NULL
				AND (cur.last_prompt_at IS NULL OR EXCLUDED.last_prompt_at >= cur.last_prompt_at)
				THEN COALESCE(NULLIF(EXCLUDED.last_model, ''), cur.last_model) ELSE cur.last_model END,
			last_prompt_preview = CASE WHEN EXCLUDED.last_prompt_at IS NOT NULL
				AND (cur.last_prompt_at IS NULL OR EXCLUDED.last_prompt_at >= cur.last_prompt_at)
				THEN COALESCE(NULLIF(EXCLUDED.last_prompt_preview, ''), cur.last_prompt_preview)
				ELSE cur.last_prompt_preview END,
			last_prompt_at = GREATEST(cur.last_prompt_at, EXCLUDED.last_prompt_at)
		WHERE cur.owner_id = EXCLUDED.owner_id`,
		ia.sandboxID, c.ID, ia.owner, c.CreatedAt, lastPrompt, int32(min(c.Prompts, 1<<30)),
		string(c.LastHarness), c.LastModel, c.LastPromptPreview)
	if err != nil {
		return "", fmtError("write agent conversation", err)
	}
	ia.part.Conversations = append(ia.part.Conversations, c.ID)
	return "", nil
}
