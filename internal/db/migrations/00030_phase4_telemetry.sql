-- +goose Up
-- Phase 4 telemetry: an account's one OTLP/HTTP destination, and the queue of
-- the lifecycle events that go to it.
--
-- telemetry_targets
--   One row per account. headers_sealed is one blob, the header map as JSON
--   sealed with the install data key; its AAD names the account and the
--   generation, so a blob copied to another account or an older one put back
--   does not open. header_names is what GET shows. A header value is in no other
--   column. last_error_message holds one of a few fixed texts (never anything the
--   receiver wrote), last_error_status the HTTP status or NULL.
--   metrics_due_at and the events_* columns pace the sends; lease_owner and
--   lease_expires_at make one sender work on a target at a time.
CREATE TABLE telemetry_targets (
    owner_id           uuid PRIMARY KEY REFERENCES accounts (id),
    endpoint           text NOT NULL,
    header_names       text[] NOT NULL DEFAULT '{}',
    headers_sealed     bytea,
    generation         bigint NOT NULL DEFAULT 1,
    created_at         timestamptz NOT NULL DEFAULT now(),
    updated_at         timestamptz NOT NULL DEFAULT now(),
    last_export_at     timestamptz,
    last_error_kind    text CHECK (last_error_kind IN ('metrics', 'events')),
    last_error_message text,
    last_error_status  integer,
    last_error_at      timestamptz,
    metrics_due_at     timestamptz NOT NULL DEFAULT now(),
    metrics_failures   integer NOT NULL DEFAULT 0,
    events_next_at     timestamptz NOT NULL DEFAULT now(),
    events_failures    integer NOT NULL DEFAULT 0,
    events_dropped     bigint NOT NULL DEFAULT 0,
    lease_owner        text,
    lease_expires_at   timestamptz
);

-- telemetry_deliveries: one OTLP log record per sandbox event, until the
-- receiver took it, it ran out of tries or it is a day old. The record holds the
-- sandbox's id and name, the event type, the state and the reason, nothing else.
-- It goes with its target (DELETE /telemetry) and with its sandbox.
CREATE TABLE telemetry_deliveries (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    owner_id   uuid NOT NULL REFERENCES telemetry_targets (owner_id) ON DELETE CASCADE,
    sandbox_id text NOT NULL REFERENCES sandboxes (id) ON DELETE CASCADE,
    event_id   bigint NOT NULL,
    event_type text NOT NULL,
    record     jsonb NOT NULL,
    attempt    integer NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (owner_id, event_id)
);
CREATE INDEX telemetry_deliveries_sandbox_idx ON telemetry_deliveries (sandbox_id);

-- The second outbox mark of sandbox_events, next to webhook_fanout_at. A default
-- that is now() is stable, so PostgreSQL stores it once and rewrites nothing: the
-- rows that exist are marked (a target never replays history), and the default
-- goes at once, so a row inserted later has no mark.
ALTER TABLE sandbox_events ADD COLUMN telemetry_fanout_at timestamptz DEFAULT now();
ALTER TABLE sandbox_events ALTER COLUMN telemetry_fanout_at DROP DEFAULT;
CREATE INDEX sandbox_events_telemetry_idx ON sandbox_events (id) WHERE telemetry_fanout_at IS NULL;

-- +goose Down
-- The sealed headers cannot be rebuilt: whoever set them has to enter them again.
-- A Down that would drop them refuses; with no target it drops everything.
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM telemetry_targets) THEN
        RAISE EXCEPTION 'cannot roll back telemetry: an account has a destination with sealed headers that would be lost';
    END IF;
END $$;
-- +goose StatementEnd

DROP INDEX sandbox_events_telemetry_idx;
ALTER TABLE sandbox_events DROP COLUMN telemetry_fanout_at;
DROP TABLE telemetry_deliveries;
DROP TABLE telemetry_targets;
