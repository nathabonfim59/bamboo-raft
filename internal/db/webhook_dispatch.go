package db

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// WebhookMaxAttempts is how many times a delivery is sent before it fails for
// good.
const WebhookMaxAttempts = 8

// The terminal and waiting states of a webhook delivery.
const (
	WebhookDeliveryPending   = "pending"
	WebhookDeliveryDelivered = "delivered"
	WebhookDeliveryFailed    = "failed"
)

// ErrWebhookDeliveryNotLeased means a finishing write found the delivery no
// longer held by that lease owner and attempt: another dispatcher claimed it
// again, it was finished already, or its webhook was deleted. The result is
// dropped.
var ErrWebhookDeliveryNotLeased = errors.New("db: webhook delivery is not leased by this attempt")

// errWebhookSecretUnavailable is what [WebhookDelivery.SecretErr] holds when
// the signing secret could not be opened. It carries no key material.
var errWebhookSecretUnavailable = errors.New("db: webhook signing secret is unavailable")

// WebhookDelivery is one claimed attempt of a delivery: the stored payload,
// the attempt number this claim is (1..[WebhookMaxAttempts]) and the webhook's
// URL and signing secret as they are now, so an attempt after a rotation signs
// with the new secret.
//
// Secret and URL must never be logged; the [slog.LogValuer] implementation
// leaves them out.
type WebhookDelivery struct {
	ID        string
	WebhookID string
	OwnerID   uuid.UUID
	EventType string
	// Payload is the request body, exactly as stored.
	Payload []byte
	// Attempt is the number of this attempt, counting from 1.
	Attempt int
	// LeaseOwner is the claimer; finishing writes present it with Attempt.
	LeaseOwner string
	// URL is the webhook's normalized endpoint.
	URL string
	// Secret is the current signing secret. Empty when SecretErr is set.
	Secret string
	// SecretErr is set when the secret could not be opened; the attempt is
	// then recorded as failed without sending anything.
	SecretErr error
}

// LogValue logs the delivery's identity without its URL, secret or payload.
func (d WebhookDelivery) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("id", d.ID),
		slog.String("webhook", d.WebhookID),
		slog.String("event", d.EventType),
		slog.Int("attempt", d.Attempt),
	)
}

// ClaimWebhookDeliveriesParams bounds one [Store.ClaimWebhookDeliveries] call.
type ClaimWebhookDeliveriesParams struct {
	// LeaseOwner names the claimer; it must not be empty.
	LeaseOwner string
	// Limit is the most deliveries to claim.
	Limit int
	// Lease is how long the claim holds the rows; it must be positive.
	Lease time.Duration
	// PerWebhook caps the deliveries of one webhook the caller has in flight,
	// counting InFlight; zero means no cap.
	PerWebhook int
	// InFlight counts, per webhook id, the attempts the caller is still
	// running.
	InFlight map[string]int
}

// WebhookDeliveryResult is the outcome of one attempt.
type WebhookDeliveryResult struct {
	ID         string
	LeaseOwner string
	Attempt    int
	// Status is the new state: [WebhookDeliveryDelivered],
	// [WebhookDeliveryPending] (retry after RetryAfter) or
	// [WebhookDeliveryFailed].
	Status string
	// HTTPStatus is the receiver's response status; zero when there was no
	// response.
	HTTPStatus int
	// Error is a short category of what went wrong ("timeout", "status 500");
	// empty on success. It must not carry a response body or the URL.
	Error string
	// RetryAfter is how long a pending delivery waits before its next
	// attempt.
	RetryAfter time.Duration
}

// claimWebhookScan bounds how many due rows one claim looks at to pick its
// batch after applying the per-webhook cap.
const claimWebhookScan = 200

// ClaimWebhookDeliveries leases up to Limit due deliveries to LeaseOwner: rows
// that are pending, due, below [WebhookMaxAttempts] and not leased (or whose
// lease expired, after a crashed dispatcher). Each claim increments the
// attempt and leases the row for Lease. Rows another caller has locked are
// skipped, so concurrent callers never claim one attempt twice.
//
// PerWebhook is applied against InFlight, the caller's own in-flight count:
// the cap is per caller, not across dispatchers.
//
// The webhook's URL and signing secret are read in the same statement; a
// secret that does not open is reported in SecretErr.
func (s *Store) ClaimWebhookDeliveries(ctx context.Context, p ClaimWebhookDeliveriesParams) ([]WebhookDelivery, error) {
	if p.LeaseOwner == "" {
		return nil, errors.New("db: claim webhook deliveries requires a lease owner")
	}
	if p.Lease <= 0 {
		return nil, errors.New("db: claim webhook deliveries requires a positive lease")
	}
	if p.Limit <= 0 {
		return nil, nil
	}
	perWebhook := p.PerWebhook
	if perWebhook <= 0 {
		perWebhook = p.Limit
	}
	busyIDs := make([]string, 0, len(p.InFlight))
	busyCounts := make([]int32, 0, len(p.InFlight))
	for id, n := range p.InFlight {
		if n > 0 {
			busyIDs = append(busyIDs, id)
			busyCounts = append(busyCounts, int32(n))
		}
	}
	rows, err := s.pool.Query(ctx, `
		WITH due AS (
			SELECT d.id, d.webhook_id, d.next_attempt_at
			FROM webhook_deliveries d
			WHERE d.status = 'pending'
			  AND d.attempt < $1
			  AND d.next_attempt_at <= now()
			  AND (d.lease_expires_at IS NULL OR d.lease_expires_at < now())
			ORDER BY d.next_attempt_at, d.id
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		), busy AS (
			SELECT * FROM unnest($3::text[], $4::int[]) AS b(webhook_id, n)
		), ranked AS (
			SELECT due.id, due.next_attempt_at,
				row_number() OVER (PARTITION BY due.webhook_id ORDER BY due.next_attempt_at, due.id)
					+ COALESCE(busy.n, 0) AS slot
			FROM due LEFT JOIN busy ON busy.webhook_id = due.webhook_id
		), picked AS (
			SELECT id FROM ranked WHERE slot <= $5
			ORDER BY next_attempt_at, id
			LIMIT $6
		)
		UPDATE webhook_deliveries d SET
			attempt = d.attempt + 1,
			lease_owner = $7,
			lease_expires_at = now() + make_interval(secs => $8::float8)
		FROM webhooks w
		WHERE d.id IN (SELECT id FROM picked) AND w.id = d.webhook_id
		RETURNING d.id, d.webhook_id, w.owner_id, d.event_type, d.payload::text, d.attempt,
			w.url, w.secret_sealed`,
		WebhookMaxAttempts, max(claimWebhookScan, p.Limit), busyIDs, busyCounts, perWebhook, p.Limit,
		p.LeaseOwner, secondsOf(p.Lease))
	if err != nil {
		return nil, fmtError("claim webhook deliveries", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (WebhookDelivery, error) {
		var (
			d       WebhookDelivery
			payload string
			sealed  []byte
		)
		err := row.Scan(&d.ID, &d.WebhookID, &d.OwnerID, &d.EventType, &payload, &d.Attempt, &d.URL, &sealed)
		if err != nil {
			return d, err
		}
		d.Payload = []byte(payload)
		d.LeaseOwner = p.LeaseOwner
		d.Secret, d.SecretErr = s.openWebhookSecret(sealed, d.OwnerID, d.WebhookID)
		return d, nil
	})
	if err != nil {
		return nil, fmtError("claim webhook deliveries", err)
	}
	return out, nil
}

// openWebhookSecret decrypts a sealed signing secret.
func (s *Store) openWebhookSecret(sealed []byte, owner uuid.UUID, webhookID string) (string, error) {
	if s.env.gcm == nil {
		return "", errWebhookSecretUnavailable
	}
	plain, err := s.env.open(sealed, aad(owner, webhookID, "webhook_secret"))
	if err != nil {
		return "", errWebhookSecretUnavailable
	}
	return string(plain), nil
}

// FinishWebhookDelivery records the outcome of one attempt. The write is
// fenced by lease owner and attempt on a pending row: a result whose attempt
// was claimed again elsewhere, finished already or deleted with its webhook
// answers [ErrWebhookDeliveryNotLeased] and changes nothing. An expired lease
// nobody reclaimed still records its result, which spares the receiver a
// duplicate.
func (s *Store) FinishWebhookDelivery(ctx context.Context, r WebhookDeliveryResult) error {
	switch r.Status {
	case WebhookDeliveryDelivered, WebhookDeliveryPending, WebhookDeliveryFailed:
	default:
		return errors.New("db: finish webhook delivery: unknown status")
	}
	if r.RetryAfter < 0 {
		return errors.New("db: finish webhook delivery: negative retry delay")
	}
	var httpStatus *int
	if r.HTTPStatus != 0 {
		httpStatus = &r.HTTPStatus
	}
	var lastError *string
	if r.Error != "" {
		lastError = &r.Error
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE webhook_deliveries SET
			status = $4,
			last_status = $5,
			last_error = $6,
			delivered_at = CASE WHEN $4 = 'delivered' THEN now() ELSE delivered_at END,
			next_attempt_at = CASE WHEN $4 = 'pending'
				THEN now() + make_interval(secs => $7::float8) ELSE next_attempt_at END,
			lease_owner = NULL,
			lease_expires_at = NULL
		WHERE id = $1 AND lease_owner = $2 AND attempt = $3 AND status = 'pending'`,
		r.ID, r.LeaseOwner, r.Attempt, r.Status, httpStatus, lastError, secondsOf(r.RetryAfter))
	if err != nil {
		return fmtError("finish webhook delivery", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrWebhookDeliveryNotLeased
	}
	return nil
}

// FailStrandedWebhookDeliveries fails the deliveries whose last allowed
// attempt was claimed by a dispatcher that never finished it (its lease
// expired). Claims skip them, so without this they would stay pending.
// Returns how many it failed.
func (s *Store) FailStrandedWebhookDeliveries(ctx context.Context) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE webhook_deliveries SET
			status = 'failed',
			last_error = 'lease expired',
			lease_owner = NULL,
			lease_expires_at = NULL
		WHERE status = 'pending' AND attempt >= $1 AND lease_expires_at < now()`,
		WebhookMaxAttempts)
	if err != nil {
		return 0, fmtError("fail stranded webhook deliveries", err)
	}
	return tag.RowsAffected(), nil
}

// PruneWebhookDeliveries deletes up to limit delivered or failed deliveries
// created more than age ago and returns how many it deleted. Callers repeat
// it until it returns fewer than limit.
func (s *Store) PruneWebhookDeliveries(ctx context.Context, age time.Duration, limit int) (int64, error) {
	if age <= 0 || limit <= 0 {
		return 0, errors.New("db: prune webhook deliveries requires a positive age and limit")
	}
	tag, err := s.pool.Exec(ctx, `
		DELETE FROM webhook_deliveries WHERE id IN (
			SELECT id FROM webhook_deliveries
			WHERE status IN ('delivered', 'failed')
			  AND created_at < now() - make_interval(secs => $1::float8)
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		)`, secondsOf(age), limit)
	if err != nil {
		return 0, fmtError("prune webhook deliveries", err)
	}
	return tag.RowsAffected(), nil
}
