-- +goose Up
-- The Cloudflare quick tunnels that people opened (tunnels.go). A row stays until
-- its tunnel was ended in the guest: a sandbox that is resumed from its memory
-- comes back with the tunnels it had.
CREATE TABLE sandbox_tunnels (
    sandbox_id text        NOT NULL REFERENCES sandboxes (id) ON DELETE CASCADE,
    owner_id   uuid        NOT NULL REFERENCES accounts (id),
    port       integer     NOT NULL CHECK (port BETWEEN 1 AND 65535),
    -- Who opened it last: it ends when they may not have it any more.
    added_by   uuid        NOT NULL REFERENCES accounts (id),
    -- Null while it is being opened.
    url        text,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (sandbox_id, port)
);
CREATE INDEX sandbox_tunnels_person_idx ON sandbox_tunnels (added_by);

-- +goose Down
DROP TABLE sandbox_tunnels;
