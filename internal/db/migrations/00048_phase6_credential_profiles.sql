-- +goose Up
-- Phase 6 AI credential profiles: named sets of API keys and custom APIs an
-- account's sandboxes can get. Every row has an owner (an account id). Secret
-- values are sealed with the install data key (internal/db/credential_profiles.go);
-- the AAD binds the field, the owner, the profile, the credential and the
-- account (or, for a custom API, the profile, the name and the row), so a sealed
-- value moved to another row does not open. No column holds a secret in clear.

CREATE TABLE credential_profiles (
    id         uuid PRIMARY KEY,
    owner_id   uuid NOT NULL REFERENCES accounts (id),
    name       text NOT NULL
        CHECK (name ~ '^[a-zA-Z0-9._-]+$' AND char_length(name) <= 64),
    is_default boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (owner_id, name),
    -- the target of the composite foreign keys below: a child row cannot name
    -- the profile of another owner
    UNIQUE (id, owner_id)
);
-- At most one default per owner. The store keeps it at exactly one (made on
-- first use); this index is the backstop under concurrent first use.
CREATE UNIQUE INDEX credential_profiles_default_idx
    ON credential_profiles (owner_id) WHERE is_default;

-- One account of one credential of a profile. A credential (anthropic-api-key,
-- ...) has one or more accounts and exactly one of them is active. The id stays
-- the same across switches.
CREATE TABLE credential_accounts (
    id            uuid PRIMARY KEY,
    owner_id      uuid NOT NULL,
    profile_id    uuid NOT NULL,
    -- the shape is checked here, the list of ids in the code
    credential    text NOT NULL CHECK (credential ~ '^[a-z][a-z0-9-]{0,63}$'),
    -- nonce (12 bytes) plus tag (16 bytes) at least
    value_sealed  bytea NOT NULL CHECK (octet_length(value_sealed) >= 28),
    -- the last characters of the key, never the key
    label         text NOT NULL CHECK (char_length(label) <= 16),
    active        boolean NOT NULL,
    added_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (profile_id, owner_id) REFERENCES credential_profiles (id, owner_id) ON DELETE CASCADE
);
-- Exactly one active account per (profile, credential): at most one here, and
-- the store never leaves a credential with accounts and none active.
CREATE UNIQUE INDEX credential_accounts_active_idx
    ON credential_accounts (profile_id, credential) WHERE active;
CREATE INDEX credential_accounts_profile_idx
    ON credential_accounts (profile_id, credential, added_at, id);

CREATE TABLE custom_apis (
    id           uuid PRIMARY KEY,
    owner_id     uuid NOT NULL,
    profile_id   uuid NOT NULL,
    name         text NOT NULL CHECK (name ~ '^[A-Z_][A-Z0-9_]{0,63}$'),
    value_sealed bytea NOT NULL CHECK (octet_length(value_sealed) >= 28),
    base_url     text NOT NULL CHECK (char_length(base_url) <= 2048 AND base_url LIKE 'https://%'),
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    UNIQUE (profile_id, name),
    FOREIGN KEY (profile_id, owner_id) REFERENCES credential_profiles (id, owner_id) ON DELETE CASCADE
);

-- The account's switch of the AI credentials proxy (its routes come later).
CREATE TABLE ai_proxy_settings (
    owner_id   uuid PRIMARY KEY REFERENCES accounts (id),
    enabled    boolean NOT NULL DEFAULT false,
    enabled_at timestamptz
);

-- +goose Down
DROP TABLE ai_proxy_settings;
DROP TABLE custom_apis;
DROP TABLE credential_accounts;
DROP TABLE credential_profiles;
