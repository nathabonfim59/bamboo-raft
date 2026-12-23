-- +goose Up
-- Phase 5 memory snapshots: a stopped sandbox's guest RAM kept on its node,
-- encrypted with a random key per snapshot. The key is a secret: the server
-- keeps it only sealed with the install data key, in memory_snapshots, and
-- deleting that row makes the node's file unreadable. "Erase" therefore
-- always means: delete the row first, then ask the node to drop the file.

-- The public key a memory snapshot key is sealed to, and its id, as the node
-- last reported them in Info. NULL: the node reports none (no memory snapshots).
ALTER TABLE nodes ADD COLUMN memory_key_public bytea;
ALTER TABLE nodes ADD COLUMN memory_key_id text;

-- One row per kept (or being kept, or being resumed) memory snapshot; at most
-- one per sandbox. key_sealed is nonce || AES-256-GCM ciphertext of the 32
-- key bytes, its AAD binding owner, sandbox, field and memory id. node_key_id
-- is the node key id the snapshot was made under: a resume checks it against
-- the live one.
CREATE TABLE memory_snapshots (
    memory_id              text PRIMARY KEY CHECK (memory_id ~ '^[A-Za-z0-9_-]{1,64}$'),
    owner_id               uuid NOT NULL REFERENCES accounts (id),
    sandbox_id             text NOT NULL UNIQUE REFERENCES sandboxes (id),
    node_id                text NOT NULL REFERENCES nodes (id),
    -- nonce (12 bytes) plus tag (16 bytes) plus the 32 key bytes
    key_sealed             bytea NOT NULL CHECK (octet_length(key_sealed) >= 60),
    node_key_id            text NOT NULL,
    state                  text NOT NULL CHECK (state IN ('pending', 'kept', 'resuming')),
    size_bytes             bigint CHECK (size_bytes >= 0),
    created_at             timestamptz NOT NULL DEFAULT now(),
    kept_at                timestamptz,
    expires_at             timestamptz NOT NULL,
    environment_id         uuid,
    environment_version_id uuid,
    git_access             boolean NOT NULL DEFAULT false,
    stop_operation_id      text REFERENCES stop_operations (id),
    FOREIGN KEY (environment_id, owner_id) REFERENCES environments (id, owner_id),
    FOREIGN KEY (environment_version_id, owner_id) REFERENCES environment_versions (id, owner_id)
);
CREATE INDEX memory_snapshots_owner_idx ON memory_snapshots (owner_id);
CREATE INDEX memory_snapshots_node_idx ON memory_snapshots (node_id);
CREATE INDEX memory_snapshots_environment_idx ON memory_snapshots (environment_id)
    WHERE environment_id IS NOT NULL;
CREATE INDEX memory_snapshots_expires_idx ON memory_snapshots (expires_at);

-- What the sandbox's last resume used, and why the last memory attempt was
-- refused (the contract's reasons plus the server's own). None of it is secret.
ALTER TABLE sandboxes ADD COLUMN memory_restored_from text
    CHECK (memory_restored_from IN ('memory', 'disk'));
ALTER TABLE sandboxes ADD COLUMN memory_refused text;
ALTER TABLE sandboxes ADD COLUMN memory_refused_during text
    CHECK (memory_refused_during IN ('suspend', 'resume', 'node', 'erase'));
ALTER TABLE sandboxes ADD COLUMN memory_refused_at timestamptz;

-- A stop that asked for the memory to be kept.
ALTER TABLE stop_operations ADD COLUMN memory boolean NOT NULL DEFAULT false;

-- +goose Down
-- Refuse while a snapshot row exists: each row is the only key of a file on a
-- node, and it cannot be rebuilt. Erase them first.
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM memory_snapshots) THEN
        RAISE EXCEPTION 'cannot roll back memory snapshots: memory_snapshots still holds keys of snapshots on nodes; erase them first';
    END IF;
END $$;
-- +goose StatementEnd

ALTER TABLE stop_operations DROP COLUMN memory;
ALTER TABLE sandboxes DROP COLUMN memory_refused_at;
ALTER TABLE sandboxes DROP COLUMN memory_refused_during;
ALTER TABLE sandboxes DROP COLUMN memory_refused;
ALTER TABLE sandboxes DROP COLUMN memory_restored_from;
DROP TABLE memory_snapshots;
ALTER TABLE nodes DROP COLUMN memory_key_id;
ALTER TABLE nodes DROP COLUMN memory_key_public;
