-- +goose Up
-- Webhooks: the endpoints an account registered for sandbox lifecycle events.
-- url is stored normalized (lower-case scheme and host, no ":443"), so the
-- unique constraint sees two spellings of one endpoint as one. secret_sealed
-- is the signing secret, encrypted with the install data key.
CREATE TABLE webhooks (
    id            text        PRIMARY KEY CHECK (id ~ '^wh_[a-f0-9]{24}$'),
    owner_id      uuid        NOT NULL REFERENCES accounts (id),
    name          text,
    url           text        NOT NULL,
    events        text[]      NOT NULL,
    secret_sealed bytea       NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT webhooks_owner_url UNIQUE (owner_id, url)
);

-- One row per (webhook, sandbox event) that the webhook subscribes to. id is
-- the delivery's public id; it stays the same across attempts. lease_owner and
-- lease_expires_at belong to the dispatcher that is attempting it.
CREATE TABLE webhook_deliveries (
    id               text        PRIMARY KEY CHECK (id ~ '^evt_[a-f0-9]{32}$'),
    webhook_id       text        NOT NULL REFERENCES webhooks (id) ON DELETE CASCADE,
    owner_id         uuid        NOT NULL,
    event_id         bigint      NOT NULL,
    event_type       text        NOT NULL,
    payload          jsonb       NOT NULL,
    attempt          integer     NOT NULL DEFAULT 0,
    next_attempt_at  timestamptz NOT NULL DEFAULT now(),
    lease_owner      text,
    lease_expires_at timestamptz,
    status           text        NOT NULL DEFAULT 'pending'
                     CHECK (status IN ('pending', 'delivered', 'failed')),
    last_status      integer,
    last_error       text,
    created_at       timestamptz NOT NULL DEFAULT now(),
    delivered_at     timestamptz,
    UNIQUE (webhook_id, event_id)
);
CREATE INDEX webhook_deliveries_due_idx ON webhook_deliveries (status, next_attempt_at);

-- sandbox_events is the outbox: webhook_fanout_at is NULL until the fan-out
-- worker has turned the event into its deliveries. Events that already exist
-- are marked now, so registering a webhook never replays history.
ALTER TABLE sandbox_events ADD COLUMN webhook_fanout_at timestamptz;
UPDATE sandbox_events SET webhook_fanout_at = now();
CREATE INDEX sandbox_events_fanout_idx ON sandbox_events (id) WHERE webhook_fanout_at IS NULL;

-- Wakes the fan-out worker when events commit. It polls too, so a lost
-- notification only delays a delivery.
-- +goose StatementBegin
CREATE FUNCTION bbraft_notify_sandbox_events() RETURNS trigger AS $$
BEGIN
    PERFORM pg_notify('bbraft_sandbox_events', '');
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

CREATE TRIGGER sandbox_events_notify
    AFTER INSERT ON sandbox_events
    FOR EACH STATEMENT
    EXECUTE FUNCTION bbraft_notify_sandbox_events();

-- +goose Down
DROP TRIGGER sandbox_events_notify ON sandbox_events;
DROP FUNCTION bbraft_notify_sandbox_events();
DROP INDEX sandbox_events_fanout_idx;
ALTER TABLE sandbox_events DROP COLUMN webhook_fanout_at;
DROP TABLE webhook_deliveries;
DROP TABLE webhooks;
