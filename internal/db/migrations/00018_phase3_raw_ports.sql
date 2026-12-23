-- +goose Up
-- Raw ports: the guest ports a sandbox's owner wants reachable over plain TCP
-- or UDP. A row is the desired publication and survives stops. host, host_port
-- and published_generation describe where the node forwards it during one boot:
-- they are all set or all NULL.
CREATE TABLE raw_ports (
    owner_id             uuid        NOT NULL REFERENCES accounts (id),
    sandbox_id           text        NOT NULL REFERENCES sandboxes (id) ON DELETE CASCADE,
    guest_port           integer     NOT NULL CHECK (guest_port BETWEEN 1 AND 65535),
    protocol             text        NOT NULL CHECK (protocol IN ('tcp', 'udp')),
    host                 text,
    host_port            integer     CHECK (host_port BETWEEN 1 AND 65535),
    published_generation bigint,
    created_at           timestamptz NOT NULL DEFAULT now(),
    updated_at           timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (sandbox_id, guest_port, protocol),
    CHECK ((host IS NULL) = (host_port IS NULL) AND (host IS NULL) = (published_generation IS NULL))
);

-- A node's publications end with the boot, like the SSH forwarding. The
-- trigger forgets them in the transaction of whatever ends the boot: a move
-- out of the running states, a new lifecycle generation, a move to another
-- node or an accepted deletion.
-- +goose StatementBegin
CREATE FUNCTION bbraft_clear_raw_ports() RETURNS trigger AS $$
BEGIN
    UPDATE raw_ports
    SET host = NULL, host_port = NULL, published_generation = NULL, updated_at = now()
    WHERE sandbox_id = NEW.id AND host IS NOT NULL;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

CREATE TRIGGER sandboxes_clear_raw_ports
    AFTER UPDATE ON sandboxes
    FOR EACH ROW
    WHEN ((OLD.state IS DISTINCT FROM NEW.state AND NEW.state NOT IN ('ready', 'idle', 'running'))
        OR OLD.lifecycle_generation IS DISTINCT FROM NEW.lifecycle_generation
        OR OLD.node_id IS DISTINCT FROM NEW.node_id
        OR (OLD.deleted_at IS NULL AND NEW.deleted_at IS NOT NULL))
    EXECUTE FUNCTION bbraft_clear_raw_ports();

-- What a node said it can do in its last Info answer.
ALTER TABLE nodes ADD COLUMN features text[] NOT NULL DEFAULT '{}';

-- +goose Down
ALTER TABLE nodes DROP COLUMN features;
DROP TRIGGER sandboxes_clear_raw_ports ON sandboxes;
DROP FUNCTION bbraft_clear_raw_ports();
DROP TABLE raw_ports;
