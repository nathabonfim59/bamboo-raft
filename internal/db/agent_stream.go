package db

// Agent store, part 7: what GET /events/stream reads (migration 00045).
//
// Every write of an event, a new one or a replacement, takes the next revision
// of its sandbox under the clock row's lock, so revisions rise in commit order.
// A stream keeps the revision of the last change it read and asks for the
// changes after it ([Store.AgentStreamChanges]); a replaced event, which keeps
// its ts and its place in the cursor order, is found that way too. Open texts
// are read by offset ([Store.AgentStreamTexts]): a stream asks for what lies
// after what it sent, never the whole text again.
//
// The writers announce a change on [AgentStreamChannel] with the sandbox id as
// the payload, from inside their transaction: Postgres delivers one
// notification per distinct payload and transaction, so a batch of the agent
// server announces once however many items it holds. The payload carries no
// text and no offset: a stream reads both from the store, which makes a lost
// notification cost latency only.

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// AgentStreamChannel is the NOTIFY channel on which the writers of agent
// events, texts and prompt runs announce a change. The payload is the sandbox
// id (at most 64 bytes, far below the 8000-byte limit of a payload).
const AgentStreamChannel = "bbraft_agent_stream"

// agentStreamNotifyTx announces a change of the sandbox's agent work when the
// caller's transaction commits. Repeats in one transaction are one
// notification.
func agentStreamNotifyTx(ctx context.Context, tx pgx.Tx, sandboxID string) error {
	if _, err := tx.Exec(ctx, `SELECT pg_notify($1, $2)`, AgentStreamChannel, sandboxID); err != nil {
		return fmtError("notify agent stream", err)
	}
	return nil
}

// ListenAgentStream holds one dedicated connection LISTENing on
// [AgentStreamChannel]. It calls listening once the subscription is in effect,
// then changed with each notification's payload (a sandbox id). It blocks
// until ctx ends or the connection fails and always returns a non-nil error.
// Notifications sent while nobody listens are lost: the caller reads again.
func (s *Store) ListenAgentStream(ctx context.Context, listening func(), changed func(sandboxID string)) error {
	conn, err := pgx.ConnectConfig(ctx, s.pool.Config().ConnConfig)
	if err != nil {
		// Not wrapped: connection errors can echo the connection string.
		return errors.New("db: listen agent stream: connect failed")
	}
	defer closeConn(conn)
	if _, err := conn.Exec(ctx, "LISTEN "+AgentStreamChannel); err != nil {
		return fmtError("listen agent stream", err)
	}
	listening()
	for {
		// A connection the network dropped without a word (half-open) never
		// delivers again and never fails: after a quiet while, a ping must
		// come back in time, or the connection is given up and the caller
		// dials again.
		waitCtx, cancel := context.WithTimeout(ctx, agentStreamListenIdle)
		notification, err := conn.WaitForNotification(waitCtx)
		cancel()
		if err == nil {
			changed(notification.Payload)
			continue
		}
		if ctx.Err() != nil || !errors.Is(err, context.DeadlineExceeded) || conn.IsClosed() {
			return fmtError("agent stream notification", err)
		}
		pingCtx, cancel := context.WithTimeout(ctx, agentStreamListenPing)
		err = conn.Ping(pingCtx)
		cancel()
		if err != nil {
			return fmtError("agent stream ping", err)
		}
	}
}

// CloseIdle closes the pool's idle connections; it opens them again when
// needed. A handle that is seldom used (the event streams') calls it after
// opening, so that the connection that opened it is not held while nothing
// reads through it.
func (s *Store) CloseIdle() { s.pool.Reset() }

// The LISTEN connection is pinged after agentStreamListenIdle without a
// notification, and given up when the ping takes longer than
// agentStreamListenPing.
const (
	agentStreamListenIdle = 30 * time.Second
	agentStreamListenPing = 10 * time.Second
)

// AgentStreamScope is what a stream sends: events of these conversations,
// types and prompt, when set.
type AgentStreamScope struct {
	// Conversations, when not empty, keeps the events of any of them.
	Conversations []string
	// Types, when not empty, keeps the events of those types.
	Types []agentwire.EventType
	// TaskID, when set, keeps the events of that prompt.
	TaskID string
}

// args returns the scope's three query arguments.
func (sc AgentStreamScope) args() ([]string, []string, string) {
	types := make([]string, len(sc.Types))
	for i, t := range sc.Types {
		types[i] = string(t)
	}
	return append([]string{}, sc.Conversations...), types, sc.TaskID
}

// agentStreamScopeSQL keeps the events of alias e that pass the scope given as
// the arguments $a (conversations), $b (types) and $c (task id).
func agentStreamScopeSQL(a, b, c string) string {
	return `(cardinality(` + a + `::text[]) = 0 OR e.conversation_id = ANY (` + a + `::text[]))
		AND (cardinality(` + b + `::text[]) = 0 OR e.type = ANY (` + b + `::text[]))
		AND (` + c + `::text = '' OR e.task_id = ` + c + `::text)`
}

// AgentStreamStart is where a stream that starts now begins: the sandbox's
// newest revision and the position of its newest event (nil when it has none).
type AgentStreamStart struct {
	Rev   int64
	After *AgentEventCursor
}

// AgentStreamStartOf reads where a stream of the owner's sandbox starts now, in
// one statement. A sandbox that never had an event starts at revision 0.
func (s *Store) AgentStreamStartOf(ctx context.Context, owner uuid.UUID, sandboxID string) (AgentStreamStart, error) {
	var (
		out AgentStreamStart
		ts  *int64
		id  *string
	)
	err := s.pool.QueryRow(ctx, `
		SELECT k.last_rev, e.ts, e.id FROM agent_event_clocks k
		LEFT JOIN LATERAL (SELECT ts, id FROM agent_events
		                   WHERE sandbox_id = k.sandbox_id ORDER BY ts DESC, id DESC LIMIT 1) e ON true
		WHERE k.sandbox_id = $1 AND k.owner_id = $2`, sandboxID, owner).Scan(&out.Rev, &ts, &id)
	if errors.Is(err, pgx.ErrNoRows) {
		return AgentStreamStart{}, nil
	}
	if err != nil {
		return AgentStreamStart{}, fmtError("read agent stream start", err)
	}
	if ts != nil && id != nil {
		out.After = &AgentEventCursor{TS: *ts, ID: *id}
	}
	return out, nil
}

// AgentStreamEvent is an event as a stream reads it: with its revision, and
// with its data as stored (an event that is still streaming is never sent).
type AgentStreamEvent struct {
	agentwire.SandboxEvent
	Rev int64
}

// Streaming reports whether the event's message is still being written.
func (e *AgentStreamEvent) Streaming() bool {
	return e.Type == agentwire.EventResponse && agentStreaming(e.Data)
}

// agentStreamEventCols are the columns of an [AgentStreamEvent].
const agentStreamEventCols = `e.id, e.type, e.ts, e.task_id, e.conversation_id, e.data::text, e.rev`

func scanAgentStreamEvent(row pgx.CollectableRow) (AgentStreamEvent, error) {
	var (
		e    AgentStreamEvent
		typ  string
		data *string
	)
	err := row.Scan(&e.ID, &typ, &e.Timestamp, &e.TaskID, &e.ConversationID, &data, &e.Rev)
	e.Type = agentwire.EventType(typ)
	if data != nil {
		e.Data = agentCompact(*data)
	}
	return e, err
}

// AgentStreamEventsAfter returns up to limit events of the owner's sandbox in
// scope after the position after (from the first when nil), in cursor order,
// and whether more follow.
func (s *Store) AgentStreamEventsAfter(ctx context.Context, owner uuid.UUID, sandboxID string, after *AgentEventCursor, scope AgentStreamScope, limit int) ([]AgentStreamEvent, bool, error) {
	limit = clamp(limit, 1, MaxAgentEventsLimit, DefaultAgentEventsLimit)
	var (
		afterTS *int64
		afterID string
	)
	if after != nil {
		afterTS, afterID = &after.TS, after.ID
	}
	convs, types, task := scope.args()
	rows, err := s.pool.Query(ctx, `
		SELECT `+agentStreamEventCols+` FROM agent_events e
		WHERE e.sandbox_id = $1 AND e.owner_id = $2
		  AND ($3::bigint IS NULL OR (e.ts, e.id) > ($3::bigint, $4::text))
		  AND `+agentStreamScopeSQL("$5", "$6", "$7")+`
		ORDER BY e.ts, e.id LIMIT $8`,
		sandboxID, owner, afterTS, afterID, convs, types, task, limit+1)
	if err != nil {
		return nil, false, fmtError("list agent stream events", err)
	}
	events, err := pgx.CollectRows(rows, scanAgentStreamEvent)
	if err != nil {
		return nil, false, fmtError("read agent stream events", err)
	}
	if len(events) > limit {
		return events[:limit], true, nil
	}
	return events, false, nil
}

// AgentStreamKey names a changed event: its id, position and revision.
type AgentStreamKey struct {
	ID  string
	TS  int64
	Rev int64
}

// AgentStreamChanges lists, in revision order, up to limit events of the
// owner's sandbox written (inserted or replaced) after revision afterRev,
// without their data: those in scope, and those named in held, in scope or
// not (a stream that holds an event learns that a replacement took it out of
// its scope). upTo is the newest revision of the sandbox as the same
// statement saw it: when no more than limit keys came back, every change up to
// upTo is in the list, and the caller may go on from upTo.
func (s *Store) AgentStreamChanges(ctx context.Context, owner uuid.UUID, sandboxID string, afterRev int64, scope AgentStreamScope, held []string, limit int) (keys []AgentStreamKey, upTo int64, more bool, err error) {
	limit = max(limit, 1)
	convs, types, task := scope.args()
	rows, err := s.pool.Query(ctx, `
		SELECT k.last_rev, e.id, e.ts, e.rev FROM agent_event_clocks k
		LEFT JOIN LATERAL (SELECT e.id, e.ts, e.rev FROM agent_events e
		                   WHERE e.sandbox_id = k.sandbox_id AND e.owner_id = k.owner_id AND e.rev > $3
		                     AND (`+agentStreamScopeSQL("$4", "$5", "$6")+` OR e.id = ANY ($8::text[]))
		                   ORDER BY e.rev LIMIT $7) e ON true
		WHERE k.sandbox_id = $1 AND k.owner_id = $2`,
		sandboxID, owner, afterRev, convs, types, task, limit+1, held)
	if err != nil {
		return nil, 0, false, fmtError("list agent stream changes", err)
	}
	defer rows.Close()
	upTo = afterRev
	for rows.Next() {
		var (
			last int64
			id   *string
			ts   *int64
			rev  *int64
		)
		if err := rows.Scan(&last, &id, &ts, &rev); err != nil {
			return nil, 0, false, fmtError("scan agent stream changes", err)
		}
		upTo = max(upTo, last)
		if id != nil && ts != nil && rev != nil {
			keys = append(keys, AgentStreamKey{ID: *id, TS: *ts, Rev: *rev})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, 0, false, fmtError("read agent stream changes", err)
	}
	if len(keys) > limit {
		keys = keys[:limit]
		upTo = keys[len(keys)-1].Rev
		more = true
	}
	return keys, upTo, more, nil
}

// AgentStreamOldestChange returns the position of the first event in cursor
// order among those of the owner's sandbox in scope written after revision
// afterRev; nil when there is none. A stream too far behind to read its
// changes goes on from before it, so that no replacement is lost.
func (s *Store) AgentStreamOldestChange(ctx context.Context, owner uuid.UUID, sandboxID string, afterRev int64, scope AgentStreamScope) (*AgentEventCursor, error) {
	convs, types, task := scope.args()
	var c AgentEventCursor
	err := s.pool.QueryRow(ctx, `
		SELECT e.ts, e.id FROM agent_events e
		WHERE e.sandbox_id = $1 AND e.owner_id = $2 AND e.rev > $3
		  AND `+agentStreamScopeSQL("$4", "$5", "$6")+`
		ORDER BY e.ts, e.id LIMIT 1`,
		sandboxID, owner, afterRev, convs, types, task).Scan(&c.TS, &c.ID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmtError("read oldest agent stream change", err)
	}
	return &c, nil
}

// AgentStreamStreaming lists the events of the owner's sandbox in scope whose
// message is still being written, in cursor order: a stream holds its cursor
// before them until their final event is sent.
func (s *Store) AgentStreamStreaming(ctx context.Context, owner uuid.UUID, sandboxID string, scope AgentStreamScope) ([]AgentStreamKey, error) {
	convs, types, task := scope.args()
	rows, err := s.pool.Query(ctx, `
		SELECT e.id, e.ts, e.rev FROM agent_events e
		WHERE e.sandbox_id = $1 AND e.owner_id = $2
		  AND e.type = 'response' AND COALESCE(e.data ->> 'is_streaming' = 'true', false)
		  AND `+agentStreamScopeSQL("$3", "$4", "$5")+`
		ORDER BY e.ts, e.id`,
		sandboxID, owner, convs, types, task)
	if err != nil {
		return nil, fmtError("list streaming agent events", err)
	}
	keys, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (AgentStreamKey, error) {
		var k AgentStreamKey
		err := row.Scan(&k.ID, &k.TS, &k.Rev)
		return k, err
	})
	if err != nil {
		return nil, fmtError("read streaming agent events", err)
	}
	return keys, nil
}

// AgentStreamEventsByID returns the events of the owner's sandbox in scope
// with these ids as they are now, in no particular order. An id that names no
// event, or one out of scope, is left out.
func (s *Store) AgentStreamEventsByID(ctx context.Context, owner uuid.UUID, sandboxID string, ids []string, scope AgentStreamScope) ([]AgentStreamEvent, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	convs, types, task := scope.args()
	rows, err := s.pool.Query(ctx, `
		SELECT `+agentStreamEventCols+` FROM agent_events e
		WHERE e.sandbox_id = $1 AND e.owner_id = $2 AND e.id = ANY ($3::text[])
		  AND `+agentStreamScopeSQL("$4", "$5", "$6"),
		sandboxID, owner, ids, convs, types, task)
	if err != nil {
		return nil, fmtError("read agent stream events by id", err)
	}
	events, err := pgx.CollectRows(rows, scanAgentStreamEvent)
	if err != nil {
		return nil, fmtError("read agent stream events by id", err)
	}
	return events, nil
}

// AgentTextMark is how much of an open text a stream has sent: Units in
// UTF-16 code units (the unit of an offset) and Chars in characters (the unit
// of the store's substring).
type AgentTextMark struct {
	EventID   string
	MessageID string
	Units     int64
	Chars     int64
}

// AgentStreamText is the part of an open text after a mark.
type AgentStreamText struct {
	EventID string
	// TS is the position of the event in cursor order, with EventID.
	TS             int64
	MessageID      string
	ConversationID string
	TaskID         string
	// Offset is the mark's Units: where Text starts, in UTF-16 code units.
	Offset int64
	// Text is what follows the mark; never empty.
	Text string
}

// AgentStreamTexts returns, for every open text of the owner's sandbox whose
// event is in scope and still streaming, what lies after the caller's mark for
// it (all of it when the caller has none). A text that has nothing after its
// mark is left out. Text and length are read from the same row, so the part
// returned ends exactly where the stored text ended.
func (s *Store) AgentStreamTexts(ctx context.Context, owner uuid.UUID, sandboxID string, marks []AgentTextMark, scope AgentStreamScope) ([]AgentStreamText, error) {
	events := make([]string, len(marks))
	messages := make([]string, len(marks))
	units := make([]int64, len(marks))
	chars := make([]int64, len(marks))
	for i, m := range marks {
		events[i], messages[i], units[i], chars[i] = m.EventID, m.MessageID, m.Units, m.Chars
	}
	convs, types, task := scope.args()
	rows, err := s.pool.Query(ctx, `
		SELECT t.event_id, e.ts, t.message_id, e.conversation_id, e.task_id, COALESCE(m.units, 0),
		       substr(t.text, COALESCE(m.chars, 0)::int + 1)
		FROM agent_texts t
		JOIN agent_events e ON e.sandbox_id = t.sandbox_id AND e.id = t.event_id
		LEFT JOIN unnest($3::text[], $4::text[], $5::bigint[], $6::bigint[]) AS m (event_id, message_id, units, chars)
		       ON m.event_id = t.event_id AND m.message_id = t.message_id
		WHERE t.sandbox_id = $1 AND t.owner_id = $2 AND e.owner_id = $2
		  AND e.type = 'response' AND COALESCE(e.data ->> 'is_streaming' = 'true', false)
		  AND t.utf16_len > COALESCE(m.units, 0)
		  AND `+agentStreamScopeSQL("$7", "$8", "$9")+`
		ORDER BY e.ts, t.event_id, t.message_id`,
		sandboxID, owner, events, messages, units, chars, convs, types, task)
	if err != nil {
		return nil, fmtError("read agent stream texts", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (AgentStreamText, error) {
		var t AgentStreamText
		err := row.Scan(&t.EventID, &t.TS, &t.MessageID, &t.ConversationID, &t.TaskID, &t.Offset, &t.Text)
		return t, err
	})
	if err != nil {
		return nil, fmtError("read agent stream texts", err)
	}
	// A text shorter than a mark (it started again) has an empty part.
	kept := out[:0]
	for _, t := range out {
		if t.Text != "" {
			kept = append(kept, t)
		}
	}
	return kept, nil
}

// AgentUTF16Len returns the length of s in UTF-16 code units, the unit of a
// delta's offset.
func AgentUTF16Len(s string) int64 { return agentUTF16Len(s) }
