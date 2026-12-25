package db

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// EventStatePrefix builds the event type recorded for a state move:
// "state.ready" for a move to ready.
const EventStatePrefix = "state."

// EventDataPreviousState is the member of a state event's data that names the
// state the sandbox left. The events that record a new sandbox have no
// previous state and omit it.
const EventDataPreviousState = "previousState"

// EventSandboxHydrated is recorded when a sandbox restored from an
// object-store manifest has its whole disk local.
const EventSandboxHydrated = "sandbox.hydrated"

// EventInput is one lifecycle event to record with a write.
type EventInput struct {
	Type string
	Data string // JSON object; "" means {}
}

// SandboxEvent is one recorded lifecycle event, a row of sandbox_events.
// Nothing prunes that table. A retention of events must keep every sandbox's
// state.* rows: [Store.SandboxWasReady] reads them to decide whether a disk may
// be deleted.
type SandboxEvent struct {
	ID        int64
	SandboxID string
	OwnerID   uuid.UUID
	Type      string
	Data      string // JSON object
	CreatedAt time.Time
}

// AppendEvent records one event for a live owner-scoped sandbox. The owner
// predicate lives inside the write itself: one INSERT ... SELECT from the
// owner-visible sandbox row, so nothing appends to a foreign or deleted
// sandbox. Writes that already run inside a Store operation get their event
// for free; this method covers agent or operator events outside those paths.
func (s *Store) AppendEvent(ctx context.Context, owner uuid.UUID, sandboxID string, e EventInput) error {
	if e.Data == "" {
		e.Data = "{}"
	}
	tag, err := s.pool.Exec(ctx, `
		INSERT INTO sandbox_events (sandbox_id, owner_id, type, data, private)
		SELECT s.id, s.owner_id, $3, $4::jsonb, `+recordsPrivateSQL+`
		FROM sandboxes s
		WHERE s.id = $1 AND s.owner_id = $2 AND s.deleted_at IS NULL`,
		sandboxID, owner, e.Type, e.Data)
	if err != nil {
		return fmtError("append event", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// insertEventTx writes one event row inside an open transaction.
func insertEventTx(ctx context.Context, tx pgx.Tx, sbx Sandbox, e EventInput) error {
	if e.Data == "" {
		e.Data = "{}"
	}
	_, err := tx.Exec(ctx,
		`INSERT INTO sandbox_events (sandbox_id, owner_id, type, data, private) VALUES ($1, $2, $3, $4::jsonb, $5)`,
		sbx.ID, sbx.OwnerID, e.Type, e.Data, sbx.recordsPrivate())
	if err != nil {
		return fmtError("insert event", err)
	}
	return nil
}

// insertStateEventTx writes the state event of a move that took sbx, the row
// as it is after the move, out of previous. An empty e.Type means
// "state.<sbx.State>". A state event gets [EventDataPreviousState] added to
// its data; an event of any other type, or an empty previous, is written as
// given.
func insertStateEventTx(ctx context.Context, tx pgx.Tx, sbx Sandbox, previous SandboxState, e EventInput) error {
	if e.Type == "" {
		e.Type = EventStatePrefix + string(sbx.State)
	}
	if previous != "" && strings.HasPrefix(e.Type, EventStatePrefix) {
		data, err := withPreviousState(e.Data, previous)
		if err != nil {
			return err
		}
		e.Data = data
	}
	return insertEventTx(ctx, tx, sbx, e)
}

// withPreviousState returns the JSON object data with previousState set.
func withPreviousState(data string, previous SandboxState) (string, error) {
	var members map[string]jsontext.Value
	if data != "" {
		if err := jsonUnmarshal([]byte(data), &members); err != nil {
			return "", fmtError("state event data", err)
		}
	}
	if members == nil {
		members = map[string]jsontext.Value{}
	}
	value, err := jsonMarshal(string(previous))
	if err != nil {
		return "", err
	}
	members[EventDataPreviousState] = value
	out, err := jsonMarshal(members)
	if err != nil {
		return "", err
	}
	return string(out), nil
}

// lockSandboxStateTx locks the owner's sandbox row for the move that follows
// and returns its state. It takes the same row lock as that UPDATE, so it adds
// no lock ordering of its own. A missing or foreign row answers "": the move's
// own guard reports why it cannot happen.
func lockSandboxStateTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string) (SandboxState, error) {
	var state SandboxState
	err := tx.QueryRow(ctx,
		`SELECT state FROM sandboxes WHERE id = $1 AND owner_id = $2 FOR NO KEY UPDATE`,
		sandboxID, owner).Scan(&state)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmtError("lock sandbox state", err)
	}
	return state, nil
}

// SandboxEvents lists a live owner-scoped sandbox's events oldest first, up
// to limit, joining the owner predicate into the query itself.
func (s *Store) SandboxEvents(ctx context.Context, owner uuid.UUID, sandboxID string, limit int) ([]SandboxEvent, error) {
	limit = clamp(limit, 1, 1000, 100)
	rows, err := s.pool.Query(ctx, `
		SELECT e.id, e.sandbox_id, e.owner_id, e.type, e.data, e.created_at
		FROM sandbox_events e
		JOIN sandboxes s ON s.id = e.sandbox_id
		WHERE e.sandbox_id = $1 AND s.owner_id = $2 AND s.deleted_at IS NULL
		ORDER BY e.id LIMIT $3`,
		sandboxID, owner, limit)
	if err != nil {
		return nil, fmtError("list events", err)
	}
	defer rows.Close()
	var out []SandboxEvent
	var n int
	for rows.Next() {
		var (
			e    SandboxEvent
			data []byte
		)
		if err := rows.Scan(&e.ID, &e.SandboxID, &e.OwnerID, &e.Type, &data, &e.CreatedAt); err != nil {
			return nil, fmtError("list events scan", err)
		}
		e.Data = string(data)
		out = append(out, e)
		n++
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("list events", err)
	}
	if n == 0 {
		// Distinguish "no such live sandbox" from "no events yet".
		if _, err := s.Sandbox(ctx, owner, sandboxID); err != nil {
			return nil, err
		}
	}
	return out, nil
}
