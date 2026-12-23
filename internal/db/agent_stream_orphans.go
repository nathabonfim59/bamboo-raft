package db

// Agent store, part 8: replies whose agent server is gone. A response event
// stays is_streaming until its final event comes, and only the agent server
// that writes it sends that. When its boot ends mid-turn (a crash, a disk stop,
// a reset, a node loss) nothing would: GET /events would show the reply as
// being written forever, and every event stream of the sandbox would hold its
// cursor before it (api events_stream.go). So wherever the server learns that
// the boot is gone, the reply is written final, with the text received so far
// as its content, through the normal event write: it takes a revision and the
// streams are told.
//
// A deleted sandbox is left as it is: its deletion erases every agent row,
// texts included, and its streams end.
//
// Items of the old boot still in its outbox may arrive later: their deltas are
// then refused (the event is no longer streaming) and their final event, when
// the outbox has one, replaces this one.

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// agentFinalizeStreamingTx writes final the sandbox's streaming response
// events of a live sandbox: all of them with all, else those of the prompt
// runs tasks. It
// takes the clock row only when there is one to write (the caller holds the
// sandbox row, which orders every writer of the sandbox) and reports how many
// events changed.
func agentFinalizeStreamingTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string, all bool, tasks []string, now time.Time) (int, error) {
	if !all && len(tasks) == 0 {
		return 0, nil
	}
	var deleted bool
	if err := tx.QueryRow(ctx, `SELECT deleted_at IS NOT NULL FROM sandboxes WHERE id = $1 AND owner_id = $2`,
		sandboxID, owner).Scan(&deleted); err != nil {
		return 0, errNoRows("read agent sandbox", err)
	}
	if deleted {
		return 0, nil
	}
	rows, err := tx.Query(ctx, `
		SELECT id, task_id, conversation_id, data::text FROM agent_events
		WHERE sandbox_id = $1 AND owner_id = $2 AND type = 'response'
		  AND COALESCE(data ->> 'is_streaming' = 'true', false)
		  AND ($3 OR task_id = ANY ($4::text[]))
		ORDER BY ts, id
		FOR UPDATE`, sandboxID, owner, all, tasks)
	if err != nil {
		return 0, fmtError("read streaming agent events", err)
	}
	events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (agentwire.SandboxEvent, error) {
		e := agentwire.SandboxEvent{Type: agentwire.EventResponse}
		var data string
		err := row.Scan(&e.ID, &e.TaskID, &e.ConversationID, &data)
		e.Data = agentCompact(data)
		return e, err
	})
	if err != nil {
		return 0, fmtError("read streaming agent events", err)
	}
	if len(events) == 0 {
		return 0, nil
	}
	clock, err := agentClockTx(ctx, tx, owner, sandboxID)
	if err != nil {
		return 0, err
	}
	ids := make([]string, len(events))
	for i := range events {
		ids[i] = events[i].ID
	}
	textRows, err := tx.Query(ctx, `
		SELECT event_id, message_id, text, utf16_len FROM agent_texts
		WHERE sandbox_id = $1 AND event_id = ANY ($2) ORDER BY event_id, message_id`, sandboxID, ids)
	if err != nil {
		return 0, fmtError("read agent texts", err)
	}
	texts := map[string][]agentTextRow{}
	for textRows.Next() {
		var (
			eventID string
			t       agentTextRow
		)
		if err := textRows.Scan(&eventID, &t.messageID, &t.text, &t.utf16Len); err != nil {
			textRows.Close()
			return 0, fmtError("scan agent texts", err)
		}
		texts[eventID] = append(texts[eventID], t)
	}
	textRows.Close()
	if err := textRows.Err(); err != nil {
		return 0, fmtError("read agent texts", err)
	}
	changed := 0
	for i := range events {
		e := &events[i]
		if pick := agentPickText(e.ID, texts[e.ID]); pick != nil {
			e.Data = agentMergeText(e.Data, pick.text, pick.utf16Len)
		}
		e.Data = agentFinalData(e.Data)
		_, _, ok, err := agentUpsertEventTx(ctx, tx, owner, sandboxID, e, now, &clock)
		if err != nil {
			return 0, err
		}
		if ok {
			changed++
		}
	}
	return changed, nil
}

// agentFinalData returns the data of a streaming event with is_streaming
// false. Data that cannot be read as an object becomes one with only that
// member: the event must end.
func agentFinalData(data jsontext.Value) jsontext.Value {
	var members map[string]jsontext.Value
	if err := json.Unmarshal(data, &members); err != nil || members == nil {
		members = map[string]jsontext.Value{}
	}
	members[agentStreamingKey] = jsontext.Value("false")
	out, err := json.Marshal(members, json.Deterministic(true))
	if err != nil {
		return jsontext.Value(`{"is_streaming":false}`)
	}
	return out
}

// agentRunIDs are the prompt ids of run changes.
func agentRunIDs(changes []AgentRunChange) []string {
	ids := make([]string, len(changes))
	for i, c := range changes {
		ids[i] = c.PromptID
	}
	return ids
}
