-- +goose Up
-- Usage of the AI credentials proxy (internal/aiusage writes it, internal/db/ai_usage.go
-- reads it). One row per UTC day, sandbox, wallet owner, profile, credential and
-- model, with the counters the v1 API reports. The proxy keeps counts in memory
-- and adds them here about every 5 seconds, so a crash loses at most that.
-- There is no per-request table, and nothing here holds a prompt, a key, a
-- placeholder or a header. Every row has an owner.
--
-- owner_id is the account of the sandbox (the tenant); wallet_owner_id is the
-- account whose wallet pays (the same one until organizations exist). There is
-- no foreign key to sandboxes: usage is the account's accounting, so the rows
-- of a deleted sandbox stay (the API shows them under a null sandbox) until
-- the retention sweep drops them by age (internal/db/ai_usage.go).
CREATE TABLE ai_usage (
    day             date   NOT NULL,
    sandbox_id      text   NOT NULL,
    owner_id        uuid   NOT NULL REFERENCES accounts (id),
    wallet_owner_id uuid   NOT NULL REFERENCES accounts (id),
    profile_id      uuid   NOT NULL,
    -- an API key id (anthropic-api-key, ...) or custom:<NAME>
    credential      text   NOT NULL CHECK (char_length(credential) <= 80),
    -- the model the provider reported or the request named; '' when none
    model           text   NOT NULL DEFAULT '' CHECK (char_length(model) <= 200),
    requests        bigint NOT NULL DEFAULT 0 CHECK (requests >= 0),
    errors          bigint NOT NULL DEFAULT 0 CHECK (errors >= 0),
    input_tokens    bigint NOT NULL DEFAULT 0 CHECK (input_tokens >= 0),
    output_tokens   bigint NOT NULL DEFAULT 0 CHECK (output_tokens >= 0),
    cache_read_tokens  bigint NOT NULL DEFAULT 0 CHECK (cache_read_tokens >= 0),
    cache_write_tokens bigint NOT NULL DEFAULT 0 CHECK (cache_write_tokens >= 0),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (day, sandbox_id, wallet_owner_id, profile_id, credential, model)
);
-- GET /ai-usage without a profile: the wallet's days.
CREATE INDEX ai_usage_wallet_idx ON ai_usage (wallet_owner_id, day);
-- GET /ai-usage with a profile.
CREATE INDEX ai_usage_profile_idx ON ai_usage (profile_id, day);
-- GET /sandboxes/{id}/ai-usage, and the erase of a deleted sandbox.
CREATE INDEX ai_usage_sandbox_idx ON ai_usage (sandbox_id, day);

-- +goose Down
DROP TABLE ai_usage;
