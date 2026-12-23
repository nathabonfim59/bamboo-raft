-- +goose Up
-- Phase 6 agent settings: what a prompt uses when the request names no
-- provider or model, one row per account. fast says, per model id, whether the
-- account wants the fast tier for it. A missing row means no setting.
CREATE TABLE agent_settings (
    owner_id         uuid PRIMARY KEY REFERENCES accounts (id),
    -- canonical provider name (claude, codex, ...); empty: not set. The shape
    -- is checked here, the list of providers in the code, so a new harness
    -- needs no migration.
    default_provider text NOT NULL DEFAULT '' CHECK (default_provider ~ '^([a-z][a-z0-9-]{0,31})?$'),
    default_model    text NOT NULL DEFAULT '' CHECK (octet_length(default_model) <= 256),
    -- model id -> boolean
    fast             jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(fast) = 'object'),
    updated_at       timestamptz NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE agent_settings;
