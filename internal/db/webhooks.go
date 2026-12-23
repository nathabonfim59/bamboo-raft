package db

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// MaxWebhooks is how many webhooks one account can register.
const MaxWebhooks = 10

var (
	// ErrWebhookLimit means the account already has [MaxWebhooks] webhooks.
	ErrWebhookLimit = errors.New("db: account has the maximum number of webhooks")
	// ErrWebhookURLTaken means another webhook of the account already has the
	// URL.
	ErrWebhookURLTaken = errors.New("db: account already has a webhook for this url")
)

// Webhook is one registered endpoint. It never carries the signing secret:
// [Store.WebhookSigningSecret] is the only way to read that.
type Webhook struct {
	ID      string
	OwnerID uuid.UUID
	Name    *string
	// URL is the endpoint in the normalized form the caller stored.
	URL       string
	Events    []string
	CreatedAt time.Time
	UpdatedAt time.Time
}

// CreateWebhookParams describes a new webhook. The caller has validated and
// normalized the URL and validated the event types.
type CreateWebhookParams struct {
	Owner  uuid.UUID
	Name   *string
	URL    string
	Events []string
	// Secret is the signing secret; it is stored sealed.
	Secret string
}

// UpdateWebhookParams changes a webhook. A zero field is left as it is.
type UpdateWebhookParams struct {
	// SetName replaces the name with Name, which may be nil to clear it.
	SetName bool
	Name    *string
	URL     *string
	Events  []string
}

const webhookCols = `id, owner_id, name, url, events, created_at, updated_at`

func scanWebhook(row scanner) (Webhook, error) {
	var w Webhook
	err := row.Scan(&w.ID, &w.OwnerID, &w.Name, &w.URL, &w.Events, &w.CreatedAt, &w.UpdatedAt)
	return w, err
}

// randomID returns prefix followed by n random bytes in hex.
func randomID(prefix string, n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("db: %sid: %w", prefix, err)
	}
	return prefix + hex.EncodeToString(b), nil
}

// sealWebhookSecret encrypts a signing secret, bound to its owner and webhook.
func (s *Store) sealWebhookSecret(secret string, owner uuid.UUID, webhookID string) ([]byte, error) {
	if s.env.gcm == nil {
		return nil, errStoreNotMigrated
	}
	sealed, err := s.env.seal([]byte(secret), aad(owner, webhookID, "webhook_secret"))
	if err != nil {
		return nil, fmt.Errorf("db: seal webhook secret: %w", err)
	}
	return sealed, nil
}

// CreateWebhook registers a webhook. An account at [MaxWebhooks] answers
// [ErrWebhookLimit]; a URL it already registered answers [ErrWebhookURLTaken].
func (s *Store) CreateWebhook(ctx context.Context, p CreateWebhookParams) (Webhook, error) {
	if p.Owner == uuid.Nil() {
		return Webhook{}, ErrNoOwner
	}
	id, err := randomID("wh_", 12)
	if err != nil {
		return Webhook{}, err
	}
	sealed, err := s.sealWebhookSecret(p.Secret, p.Owner, id)
	if err != nil {
		return Webhook{}, err
	}
	var out Webhook
	err = s.runTx(ctx, "create webhook", func(ctx context.Context, tx pgx.Tx) error {
		// Creates of one account run one at a time, so two of them cannot
		// both count nine.
		if _, err := tx.Exec(ctx,
			`SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
			"webhooks:"+p.Owner.String()); err != nil {
			return fmtError("create webhook lock", err)
		}
		var n int
		if err := tx.QueryRow(ctx,
			`SELECT count(*) FROM webhooks WHERE owner_id = $1`, p.Owner).Scan(&n); err != nil {
			return fmtError("count webhooks", err)
		}
		if n >= MaxWebhooks {
			return ErrWebhookLimit
		}
		out, err = scanWebhook(tx.QueryRow(ctx, `
			INSERT INTO webhooks (id, owner_id, name, url, events, secret_sealed)
			VALUES ($1, $2, $3, $4, $5, $6)
			RETURNING `+webhookCols,
			id, p.Owner, p.Name, p.URL, p.Events, sealed))
		if isUniqueViolation(err, "webhooks_owner_url") {
			return ErrWebhookURLTaken
		}
		if err != nil {
			return fmtError("insert webhook", err)
		}
		return nil
	})
	if err != nil {
		return Webhook{}, err
	}
	return out, nil
}

// Webhooks lists the owner's webhooks, oldest first.
func (s *Store) Webhooks(ctx context.Context, owner uuid.UUID) ([]Webhook, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT `+webhookCols+` FROM webhooks WHERE owner_id = $1 ORDER BY created_at, id`, owner)
	if err != nil {
		return nil, fmtError("list webhooks", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Webhook, error) {
		return scanWebhook(row)
	})
	if err != nil {
		return nil, fmtError("list webhooks", err)
	}
	return out, nil
}

// Webhook returns one of the owner's webhooks; an unknown or foreign id
// answers [ErrNotFound].
func (s *Store) Webhook(ctx context.Context, owner uuid.UUID, id string) (Webhook, error) {
	w, err := scanWebhook(s.pool.QueryRow(ctx,
		`SELECT `+webhookCols+` FROM webhooks WHERE id = $1 AND owner_id = $2`, id, owner))
	if err != nil {
		return Webhook{}, errNoRows("select webhook", err)
	}
	return w, nil
}

// UpdateWebhook changes one of the owner's webhooks and keeps its signing
// secret. An unknown or foreign id answers [ErrNotFound]; a URL another of the
// owner's webhooks has answers [ErrWebhookURLTaken].
func (s *Store) UpdateWebhook(ctx context.Context, owner uuid.UUID, id string, p UpdateWebhookParams) (Webhook, error) {
	w, err := scanWebhook(s.pool.QueryRow(ctx, `
		UPDATE webhooks SET
			name = CASE WHEN $3 THEN $4::text ELSE name END,
			url = COALESCE($5::text, url),
			events = COALESCE($6::text[], events),
			updated_at = now()
		WHERE id = $1 AND owner_id = $2
		RETURNING `+webhookCols,
		id, owner, p.SetName, p.Name, p.URL, p.Events))
	if isUniqueViolation(err, "webhooks_owner_url") {
		return Webhook{}, ErrWebhookURLTaken
	}
	if err != nil {
		return Webhook{}, errNoRows("update webhook", err)
	}
	return w, nil
}

// DeleteWebhook removes one of the owner's webhooks and its deliveries. An
// unknown or foreign id answers [ErrNotFound].
func (s *Store) DeleteWebhook(ctx context.Context, owner uuid.UUID, id string) error {
	tag, err := s.pool.Exec(ctx, `DELETE FROM webhooks WHERE id = $1 AND owner_id = $2`, id, owner)
	if err != nil {
		return fmtError("delete webhook", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// RotateWebhookSecret replaces the signing secret of one of the owner's
// webhooks; the old one is not kept. An unknown or foreign id answers
// [ErrNotFound].
func (s *Store) RotateWebhookSecret(ctx context.Context, owner uuid.UUID, id, secret string) (Webhook, error) {
	sealed, err := s.sealWebhookSecret(secret, owner, id)
	if err != nil {
		return Webhook{}, err
	}
	w, err := scanWebhook(s.pool.QueryRow(ctx, `
		UPDATE webhooks SET secret_sealed = $3, updated_at = now()
		WHERE id = $1 AND owner_id = $2
		RETURNING `+webhookCols,
		id, owner, sealed))
	if err != nil {
		return Webhook{}, errNoRows("rotate webhook secret", err)
	}
	return w, nil
}

// WebhookSigningSecret decrypts the current signing secret of one of the
// owner's webhooks, for signing a delivery. API responses never use it.
func (s *Store) WebhookSigningSecret(ctx context.Context, owner uuid.UUID, id string) (string, error) {
	var sealed []byte
	if err := s.pool.QueryRow(ctx,
		`SELECT secret_sealed FROM webhooks WHERE id = $1 AND owner_id = $2`, id, owner).Scan(&sealed); err != nil {
		return "", errNoRows("select webhook secret", err)
	}
	if s.env.gcm == nil {
		return "", errStoreNotMigrated
	}
	plain, err := s.env.open(sealed, aad(owner, id, "webhook_secret"))
	if err != nil {
		return "", err
	}
	return string(plain), nil
}
