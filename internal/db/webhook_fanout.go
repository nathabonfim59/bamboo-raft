package db

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// SandboxEventsChannel is the notification channel the insert trigger on
// sandbox_events writes (migration 00019).
const SandboxEventsChannel = "bbraft_sandbox_events"

// WebhookSourceEvent is a sandbox event that has not been fanned out yet.
type WebhookSourceEvent struct {
	SandboxEvent
	// SandboxName is the sandbox's name at fan-out time.
	SandboxName string
}

// WebhookMessage is what one sandbox event sends to the webhooks subscribed to
// Type.
type WebhookMessage struct {
	Type string
	// Payload returns the request body of the delivery with the given id.
	Payload func(deliveryID string) ([]byte, error)
}

// FanOutResult counts what one [Store.FanOutWebhookEvents] call did.
type FanOutResult struct {
	// Events is how many events were claimed and marked.
	Events int
	// Deliveries is how many delivery rows were queued.
	Deliveries int
}

// FanOutWebhookEvents turns up to limit of the oldest unmarked sandbox events
// into webhook deliveries, in one transaction: it claims the events, asks
// translate what each one sends (false: nothing), queues one delivery per
// webhook of the event's owner subscribed to that type, and marks every
// claimed event. Events another caller has claimed are skipped, so concurrent
// callers never queue the same event twice.
func (s *Store) FanOutWebhookEvents(ctx context.Context, limit int, translate func(WebhookSourceEvent) (WebhookMessage, bool)) (FanOutResult, error) {
	var result FanOutResult
	err := s.runTx(ctx, "fan out webhook events", func(ctx context.Context, tx pgx.Tx) error {
		result = FanOutResult{}
		events, err := claimWebhookEventsTx(ctx, tx, limit)
		if err != nil || len(events) == 0 {
			return err
		}
		ids := make([]int64, 0, len(events))
		for _, e := range events {
			ids = append(ids, e.ID)
			msg, ok := translate(e)
			if !ok {
				continue
			}
			n, err := queueWebhookDeliveriesTx(ctx, tx, e, msg)
			if err != nil {
				return err
			}
			result.Deliveries += n
		}
		if _, err := tx.Exec(ctx,
			`UPDATE sandbox_events SET webhook_fanout_at = now() WHERE id = ANY($1)`, ids); err != nil {
			return fmtError("mark fanned out events", err)
		}
		result.Events = len(ids)
		return nil
	})
	if err != nil {
		return FanOutResult{}, err
	}
	return result, nil
}

// claimWebhookEventsTx locks the oldest unmarked events nobody else holds.
// The claim is by the mark and not by a cursor over ids: identity values can
// commit out of order.
func claimWebhookEventsTx(ctx context.Context, tx pgx.Tx, limit int) ([]WebhookSourceEvent, error) {
	rows, err := tx.Query(ctx, `
		SELECT e.id, e.sandbox_id, e.owner_id, e.type, e.data::text, e.created_at, s.name
		FROM sandbox_events e
		JOIN sandboxes s ON s.id = e.sandbox_id
		WHERE e.webhook_fanout_at IS NULL
		ORDER BY e.id
		LIMIT $1
		FOR UPDATE OF e SKIP LOCKED`, limit)
	if err != nil {
		return nil, fmtError("claim webhook events", err)
	}
	events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (WebhookSourceEvent, error) {
		var e WebhookSourceEvent
		err := row.Scan(&e.ID, &e.SandboxID, &e.OwnerID, &e.Type, &e.Data, &e.CreatedAt, &e.SandboxName)
		return e, err
	})
	if err != nil {
		return nil, fmtError("claim webhook events", err)
	}
	return events, nil
}

// queueWebhookDeliveriesTx inserts one delivery of msg for each subscribed
// webhook. The key share lock makes a concurrent delete of a webhook wait, so
// it cannot break the insert's foreign key.
func queueWebhookDeliveriesTx(ctx context.Context, tx pgx.Tx, e WebhookSourceEvent, msg WebhookMessage) (int, error) {
	rows, err := tx.Query(ctx, `
		SELECT id FROM webhooks
		WHERE owner_id = $1 AND $2 = ANY(events)
		ORDER BY id
		FOR KEY SHARE`, e.OwnerID, msg.Type)
	if err != nil {
		return 0, fmtError("subscribed webhooks", err)
	}
	webhooks, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return 0, fmtError("subscribed webhooks", err)
	}
	queued := 0
	for _, webhookID := range webhooks {
		id, err := randomID("evt_", 16)
		if err != nil {
			return 0, err
		}
		payload, err := msg.Payload(id)
		if err != nil {
			return 0, fmtError("webhook payload", err)
		}
		tag, err := tx.Exec(ctx, `
			INSERT INTO webhook_deliveries (id, webhook_id, owner_id, event_id, event_type, payload)
			VALUES ($1, $2, $3, $4, $5, $6::jsonb)
			ON CONFLICT (webhook_id, event_id) DO NOTHING`,
			id, webhookID, e.OwnerID, e.ID, msg.Type, string(payload))
		if err != nil {
			return 0, fmtError("queue webhook delivery", err)
		}
		queued += int(tag.RowsAffected())
	}
	return queued, nil
}

// ListenSandboxEvents holds one dedicated connection LISTENing on
// [SandboxEventsChannel]. It calls changed once the subscription is in effect
// and then for every notification. It blocks until ctx ends or the connection
// fails and always returns a non-nil error.
func (s *Store) ListenSandboxEvents(ctx context.Context, changed func()) error {
	conn, err := pgx.ConnectConfig(ctx, s.pool.Config().ConnConfig)
	if err != nil {
		return fmtError("listen sandbox events connect", err)
	}
	defer closeConn(conn)
	if _, err := conn.Exec(ctx, "LISTEN "+SandboxEventsChannel); err != nil {
		return fmtError("listen sandbox events", err)
	}
	for {
		changed()
		if _, err := conn.WaitForNotification(ctx); err != nil {
			return fmtError("sandbox event notification", err)
		}
	}
}
