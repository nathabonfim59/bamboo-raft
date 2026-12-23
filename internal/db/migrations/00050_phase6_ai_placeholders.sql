-- +goose Up
-- Placeholders of the AI credentials proxy (internal/db/ai_placeholders.go).
-- A sandbox in proxy mode gets, for each credential it is given, a placeholder
-- instead of the key. The value is never stored: it is derived with the
-- server's placeholder key (a secret of its own, never in the database) from
-- the owner, the sandbox, the boot, the credential and the row's nonce, so a
-- re-apply within a boot computes it again. The table holds its SHA-256, for
-- the proxy's lookup, and the nonce, which opens nothing without that key.
-- Every row has an owner.
CREATE TABLE ai_placeholders (
    hash        bytea PRIMARY KEY CHECK (octet_length(hash) = 32),
    owner_id    uuid NOT NULL REFERENCES accounts (id),
    sandbox_id  text NOT NULL,
    profile_id  uuid NOT NULL,
    -- an API key id (anthropic-api-key, ...) or custom:<NAME>
    credential  text NOT NULL CHECK (char_length(credential) <= 80),
    -- the lifecycle generation of the disk boot the placeholder was made for
    -- (sandboxes.ai_boot)
    boot        bigint NOT NULL,
    nonce       bytea NOT NULL CHECK (octet_length(nonce) = 16),
    created_at  timestamptz NOT NULL DEFAULT now(),
    revoked_at  timestamptz
);
-- One valid placeholder per (sandbox, boot, credential): two plans of one boot
-- that race insert one row, and both derive its value. It is also the index of
-- "the set of this sandbox and boot".
CREATE UNIQUE INDEX ai_placeholders_valid_idx
    ON ai_placeholders (sandbox_id, boot, credential) WHERE revoked_at IS NULL;
CREATE INDEX ai_placeholders_sandbox_idx ON ai_placeholders (sandbox_id);

-- ai_boot: the lifecycle generation of the sandbox's last disk boot, the boot
-- whose placeholders are valid (a memory resume keeps it). ai_proxy: whether
-- the owner's proxy switch was on at that boot (NULL before the first boot of
-- this build); a switch takes effect at the next disk boot. ai_blocked: the
-- sandbox's placeholders are refused (403), running or stopped.
ALTER TABLE sandboxes
    ADD COLUMN ai_boot bigint NOT NULL DEFAULT 0,
    ADD COLUMN ai_proxy boolean,
    ADD COLUMN ai_blocked boolean NOT NULL DEFAULT false;

-- proxyAiCredentials of an environment version: with safeForThirdParties, the
-- sandbox gets placeholders instead of nothing.
ALTER TABLE environment_versions
    ADD COLUMN proxy_ai_credentials boolean NOT NULL DEFAULT false;

-- +goose Down
ALTER TABLE environment_versions DROP COLUMN proxy_ai_credentials;
ALTER TABLE sandboxes DROP COLUMN ai_blocked, DROP COLUMN ai_proxy, DROP COLUMN ai_boot;
DROP TABLE ai_placeholders;
