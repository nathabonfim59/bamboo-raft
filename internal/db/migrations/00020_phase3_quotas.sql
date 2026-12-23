-- +goose Up
-- Account quotas. quota_profile names one of the profiles the server is
-- configured with; NULL means its default profile.
ALTER TABLE accounts ADD COLUMN quota_profile text;

-- One row per accepted sandbox start (a create, resume or fork) of an account
-- whose profile limits starts, written in the transaction that accepted it.
-- Rows older than the longest window (a day) are pruned as new ones arrive.
-- sandbox_id is a plain reference: a start still counts after its sandbox is
-- deleted.
CREATE TABLE sandbox_starts (
    owner_id   uuid        NOT NULL REFERENCES accounts (id),
    at         timestamptz NOT NULL DEFAULT now(),
    sandbox_id text        NOT NULL,
    kind       text        NOT NULL CHECK (kind IN ('create', 'resume', 'fork'))
);

CREATE INDEX sandbox_starts_owner_at ON sandbox_starts (owner_id, at);

-- +goose Down
DROP TABLE sandbox_starts;
ALTER TABLE accounts DROP COLUMN quota_profile;
