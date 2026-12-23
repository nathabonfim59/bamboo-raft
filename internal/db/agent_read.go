package db

// Agent store, part 4: the reads the API makes (migrations 00042 and 00043):
// events with the (timestamp, id) cursor, prompt runs and conversations. Every
// read takes the owner and answers [ErrNotFound] (or an empty list) for rows of
// another account. Event data is what the sandbox wrote: display only.

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// Page sizes of [Store.ListAgentEvents].
const (
	// DefaultAgentEventsLimit is the page size when the query names none.
	DefaultAgentEventsLimit = 50
	// MaxAgentEventsLimit is the largest page.
	MaxAgentEventsLimit = 200
)

// AgentEventCursor is a position in a sandbox's events: the timestamp and id of
// the last event seen.
type AgentEventCursor struct {
	TS int64
	ID string
}

// AgentEventsQuery selects a page of a sandbox's events.
type AgentEventsQuery struct {
	// After, when set, starts after that position (exclusive): later events
	// when ascending, earlier ones when Descending.
	After *AgentEventCursor
	// Limit is the page size; zero is [DefaultAgentEventsLimit] and it is cut
	// to [MaxAgentEventsLimit].
	Limit int
	// ConversationID, when set, keeps the events of that conversation.
	ConversationID string
	// Types, when not empty, keeps the events of those types.
	Types []agentwire.EventType
	// Descending lists newest first.
	Descending bool
}

// AgentEventsPage is a page of events.
type AgentEventsPage struct {
	// Events are in the query's order. An event whose message is still being
	// written has its data.content replaced by the text stored so far.
	Events []agentwire.SandboxEvent
	// HasMore is true when events follow the page in the query's order.
	HasMore bool
}

// agentTextRow is one open message text.
type agentTextRow struct {
	messageID string
	text      string
	utf16Len  int64
}

// ListAgentEvents returns a page of the sandbox's events. A sandbox the owner
// does not own has none.
func (s *Store) ListAgentEvents(ctx context.Context, owner uuid.UUID, sandboxID string, q AgentEventsQuery) (AgentEventsPage, error) {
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
		  AND ($5::text = '' OR conversation_id = $5::text)
		  AND (cardinality($6::text[]) = 0 OR type = ANY ($6::text[]))
		ORDER BY ts `+order+`, id `+order+` LIMIT $7`,
		sandboxID, owner, afterTS, afterID, q.ConversationID, types, limit+1)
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

// agentMergeTexts puts the open text of each streaming event in its
// data.content.
func (s *Store) agentMergeTexts(ctx context.Context, sandboxID string, events []agentwire.SandboxEvent) error {
	var streaming []string
	for i := range events {
		if events[i].Type == agentwire.EventResponse && agentStreaming(events[i].Data) {
			streaming = append(streaming, events[i].ID)
		}
	}
	if len(streaming) == 0 {
		return nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT event_id, message_id, text, utf16_len FROM agent_texts
		WHERE sandbox_id = $1 AND event_id = ANY ($2) ORDER BY event_id, message_id`, sandboxID, streaming)
	if err != nil {
		return fmtError("read agent texts", err)
	}
	defer rows.Close()
	texts := make(map[string][]agentTextRow, len(streaming))
	for rows.Next() {
		var (
			eventID string
			t       agentTextRow
		)
		if err := rows.Scan(&eventID, &t.messageID, &t.text, &t.utf16Len); err != nil {
			return fmtError("scan agent texts", err)
		}
		texts[eventID] = append(texts[eventID], t)
	}
	if err := rows.Err(); err != nil {
		return fmtError("read agent texts", err)
	}
	for i := range events {
		if pick := agentPickText(events[i].ID, texts[events[i].ID]); pick != nil {
			events[i].Data = agentMergeText(events[i].Data, pick.text, pick.utf16Len)
		}
	}
	return nil
}

// agentPickText is the open text that is an event's content: the message of
// the event's own id, else its only one; nil when there is none.
func agentPickText(eventID string, rows []agentTextRow) *agentTextRow {
	var pick *agentTextRow
	for j := range rows {
		if rows[j].messageID == eventID {
			pick = &rows[j]
		}
	}
	if pick == nil && len(rows) == 1 {
		pick = &rows[0]
	}
	return pick
}

// agentCompact returns the JSON text jsonb printed (a space after every ':' and
// ',') without insignificant space, so that an event read back is no larger than
// the one that was written. Text that cannot be compacted is returned as it is.
func agentCompact(text string) jsontext.Value {
	v := jsontext.Value(text)
	if err := v.Compact(); err != nil {
		return jsontext.Value(text)
	}
	return v
}

// agentMergeText returns data with its content member replaced by text, unless
// the content is already longer than text (the event carries more than the
// open text does). data that cannot be read is returned as it is.
func agentMergeText(data jsontext.Value, text string, textLen int64) jsontext.Value {
	var members map[string]jsontext.Value
	if err := json.Unmarshal(data, &members); err != nil {
		return data
	}
	var content string
	if raw, ok := members[agentContentKey]; ok {
		if err := json.Unmarshal(raw, &content); err != nil {
			return data
		}
	}
	if agentUTF16Len(content) > textLen {
		return data
	}
	encoded, err := json.Marshal(text)
	if err != nil {
		return data
	}
	members[agentContentKey] = encoded
	out, err := json.Marshal(members, json.Deterministic(true))
	if err != nil {
		return data
	}
	return out
}

// agentRunCols are the columns of an [AgentPromptRun].
const agentRunCols = `id, owner_id, sandbox_id, conversation_id, status, provider, model, reasoning_effort,
	speed, error, created_at, started_at, ended_at, boot_id`

func scanAgentRun(row scanner) (AgentPromptRun, error) {
	var (
		r                       AgentPromptRun
		status, provider, speed string
	)
	err := row.Scan(&r.ID, &r.Owner, &r.SandboxID, &r.ConversationID, &status, &provider, &r.Model,
		&r.ReasoningEffort, &speed, &r.Error, &r.CreatedAt, &r.StartedAt, &r.EndedAt, &r.BootID)
	r.Status = agentwire.PromptStatus(status)
	r.Provider = agentwire.Provider(provider)
	r.Speed = agentwire.Speed(speed)
	return r, err
}

// AgentPromptRunOf returns one prompt run of the owner's sandbox, without its
// text; [ErrNotFound] when there is none.
func (s *Store) AgentPromptRunOf(ctx context.Context, owner uuid.UUID, sandboxID, promptID string) (AgentPromptRun, error) {
	r, err := scanAgentRun(s.pool.QueryRow(ctx, `
		SELECT `+agentRunCols+` FROM prompt_runs WHERE id = $1 AND sandbox_id = $2 AND owner_id = $3`,
		promptID, sandboxID, owner))
	if err != nil {
		return AgentPromptRun{}, errNoRows("read prompt run", err)
	}
	return r, nil
}

// ActiveAgentRuns returns the sandbox's runs that have not ended (queued or
// running), oldest first.
func (s *Store) ActiveAgentRuns(ctx context.Context, owner uuid.UUID, sandboxID string) ([]AgentPromptRun, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+agentRunCols+` FROM prompt_runs
		WHERE sandbox_id = $1 AND owner_id = $2 AND status IN `+agentActiveStatuses+`
		ORDER BY created_at, id`, sandboxID, owner)
	if err != nil {
		return nil, fmtError("list active prompt runs", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (AgentPromptRun, error) { return scanAgentRun(row) })
	if err != nil {
		return nil, fmtError("read active prompt runs", err)
	}
	return out, nil
}

// AgentConversation is a conversation of a sandbox.
type AgentConversation struct {
	ID                string
	Owner             uuid.UUID
	SandboxID         string
	CreatedAt         time.Time
	LastPromptAt      *time.Time
	Prompts           int
	LastHarness       agentwire.Provider
	LastModel         string
	LastPromptPreview string
	// Running is true while a prompt of it is queued or running.
	Running bool
}

// agentConversationCols are the columns of an [AgentConversation].
const agentConversationCols = `c.id, c.owner_id, c.sandbox_id, c.created_at, c.last_prompt_at, c.prompts,
	c.last_harness, c.last_model, c.last_prompt_preview,
	EXISTS (SELECT 1 FROM prompt_runs r WHERE r.sandbox_id = c.sandbox_id AND r.conversation_id = c.id
	        AND r.status IN ` + agentActiveStatuses + `)`

// agentConversationOrder puts the most recently prompted conversation first.
const agentConversationOrder = `ORDER BY c.last_prompt_at DESC NULLS LAST, c.created_at DESC, c.id DESC`

func scanAgentConversation(row scanner) (AgentConversation, error) {
	var (
		c       AgentConversation
		harness string
	)
	err := row.Scan(&c.ID, &c.Owner, &c.SandboxID, &c.CreatedAt, &c.LastPromptAt, &c.Prompts,
		&harness, &c.LastModel, &c.LastPromptPreview, &c.Running)
	c.LastHarness = agentwire.Provider(harness)
	return c, err
}

// ListAgentConversations returns the sandbox's conversations, most recently
// prompted first; the first is the one a prompt without a choice continues.
func (s *Store) ListAgentConversations(ctx context.Context, owner uuid.UUID, sandboxID string) ([]AgentConversation, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+agentConversationCols+` FROM agent_conversations c
		WHERE c.sandbox_id = $1 AND c.owner_id = $2 `+agentConversationOrder, sandboxID, owner)
	if err != nil {
		return nil, fmtError("list agent conversations", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (AgentConversation, error) { return scanAgentConversation(row) })
	if err != nil {
		return nil, fmtError("read agent conversations", err)
	}
	return out, nil
}

// AgentConversationOf returns one conversation of the owner's sandbox;
// [ErrNotFound] when there is none.
func (s *Store) AgentConversationOf(ctx context.Context, owner uuid.UUID, sandboxID, id string) (AgentConversation, error) {
	c, err := scanAgentConversation(s.pool.QueryRow(ctx, `
		SELECT `+agentConversationCols+` FROM agent_conversations c
		WHERE c.sandbox_id = $1 AND c.owner_id = $2 AND c.id = $3`, sandboxID, owner, id))
	if err != nil {
		return AgentConversation{}, errNoRows("read agent conversation", err)
	}
	return c, nil
}

// LatestAgentConversation returns the sandbox's most recently prompted
// conversation; false when it has none.
func (s *Store) LatestAgentConversation(ctx context.Context, owner uuid.UUID, sandboxID string) (AgentConversation, bool, error) {
	c, err := scanAgentConversation(s.pool.QueryRow(ctx, `
		SELECT `+agentConversationCols+` FROM agent_conversations c
		WHERE c.sandbox_id = $1 AND c.owner_id = $2 `+agentConversationOrder+` LIMIT 1`, sandboxID, owner))
	if errors.Is(err, pgx.ErrNoRows) {
		return AgentConversation{}, false, nil
	}
	if err != nil {
		return AgentConversation{}, false, fmtError("read latest agent conversation", err)
	}
	return c, true, nil
}
