-- +goose Up
-- Phase 7: scoped API keys. A key row carries its scope, so one lookup by
-- digest authenticates a request and loads what it may do.
--
-- public_id is the key's public name: 'sak_' and the Crockford base32
-- (lowercase, no padding) of the row's own uuid, 26 characters. The Go code
-- that inserts a key computes the same encoding (db.APIKeyPublicID). The
-- ids are UUIDv7, so a public id reveals the key's creation time and
-- nothing else; it is not a secret.
-- credential_lane: 'legacy' for a key bootstrapped from the keys file,
-- 'scoped-v1' for a key made through the API. key_last_four is the end of
-- the secret, kept to tell keys apart; a legacy key has none, because only
-- its digest was ever stored. expires_at NULL: never. actions: the key's
-- actions ('*' is every action). sandbox_ids and environment_ids NULL: all
-- of them. org_id: the org an org key is bound to. parent_key_id: the key
-- that created this one. grandfathered: a key that existed before scopes.
ALTER TABLE api_keys
    ADD COLUMN public_id       text,
    ADD COLUMN credential_lane text CHECK (credential_lane IN ('legacy', 'scoped-v1')),
    ADD COLUMN key_last_four   text CHECK (length(key_last_four) = 4),
    ADD COLUMN expires_at      timestamptz,
    ADD COLUMN actions         text[],
    ADD COLUMN sandbox_ids     text[],
    ADD COLUMN environment_ids uuid[],
    ADD COLUMN org_id          uuid REFERENCES accounts (id),
    ADD COLUMN parent_key_id   uuid REFERENCES api_keys (id) ON DELETE SET NULL,
    ADD COLUMN grandfathered   boolean NOT NULL DEFAULT false;

-- Every key that exists now came from the keys file: full access, no
-- expiry, grandfathered, and a public id of its own.
UPDATE api_keys AS k SET
    credential_lane = 'legacy',
    actions = '{*}',
    grandfathered = true,
    public_id = 'sak_' || (
        SELECT string_agg(
                   substr('0123456789abcdefghjkmnpqrstvwxyz',
                          substring(b.bits FROM i * 5 + 1 FOR 5)::bit(5)::integer + 1, 1),
                   '' ORDER BY i)
        FROM (SELECT ('x' || replace(k.id::text, '-', ''))::bit(128) || B'00' AS bits) AS b,
             generate_series(0, 25) AS i);

ALTER TABLE api_keys
    ALTER COLUMN public_id SET NOT NULL,
    ALTER COLUMN credential_lane SET NOT NULL,
    ALTER COLUMN actions SET NOT NULL,
    ADD CONSTRAINT api_keys_public_id_key UNIQUE (public_id),
    ADD CONSTRAINT api_keys_public_id_check CHECK (public_id ~ '^sak_[0-9a-hjkmnp-tv-z]{26}$');

-- Requests per key and UTC day, for the usage window. The api role adds its
-- batched counts here.
CREATE TABLE api_key_usage (
    key_id   uuid   NOT NULL REFERENCES api_keys (id) ON DELETE CASCADE,
    day      date   NOT NULL,
    requests bigint NOT NULL CHECK (requests >= 0),
    PRIMARY KEY (key_id, day)
);

-- The key that created a sandbox; NULL for sandboxes made before this
-- migration and once the key row is gone.
ALTER TABLE sandboxes
    ADD COLUMN created_by_key_id uuid REFERENCES api_keys (id) ON DELETE SET NULL;
CREATE INDEX sandboxes_created_by_key_idx ON sandboxes (created_by_key_id)
    WHERE created_by_key_id IS NOT NULL;

-- +goose Down
DROP INDEX sandboxes_created_by_key_idx;
ALTER TABLE sandboxes DROP COLUMN created_by_key_id;
DROP TABLE api_key_usage;
ALTER TABLE api_keys
    DROP COLUMN grandfathered,
    DROP COLUMN parent_key_id,
    DROP COLUMN org_id,
    DROP COLUMN environment_ids,
    DROP COLUMN sandbox_ids,
    DROP COLUMN actions,
    DROP COLUMN expires_at,
    DROP COLUMN key_last_four,
    DROP COLUMN credential_lane,
    DROP COLUMN public_id;
