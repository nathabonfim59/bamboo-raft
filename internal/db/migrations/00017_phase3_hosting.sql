-- +goose Up
-- Hosted ports: the ports of a sandbox that the edge publishes on a public
-- HTTPS name, <subdomain>-<port>.<edge domain>.
--
-- A port is gated by default. The access token is derived from the
-- installation master key and token_epoch, so it is never stored:
-- token_sha256 is what the edge compares against, and is NULL while the port
-- is public. Making a port public bumps token_epoch, so protecting it again
-- mints a new token. Hiding a port only sets hidden_at: the epoch and hash
-- stay, and hosting it again gives the same URL.
CREATE TABLE hosted_ports (
    owner_id     uuid        NOT NULL REFERENCES accounts (id),
    sandbox_id   text        NOT NULL REFERENCES sandboxes (id) ON DELETE CASCADE,
    port         integer     NOT NULL CHECK (port BETWEEN 1 AND 65535),
    title        text,
    public       boolean     NOT NULL DEFAULT false,
    localhost    boolean     NOT NULL DEFAULT false,
    token_sha256 bytea       CHECK (token_sha256 IS NULL OR length(token_sha256) = 32),
    token_epoch  integer     NOT NULL DEFAULT 0 CHECK (token_epoch >= 0),
    hidden_at    timestamptz,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (sandbox_id, port)
);

-- The desktop is one more gated route of a sandbox,
-- <subdomain>-desktop.<edge domain>, with the same token scheme.
ALTER TABLE sandboxes ADD COLUMN desktop_token_sha256 bytea
    CHECK (desktop_token_sha256 IS NULL OR length(desktop_token_sha256) = 32);
ALTER TABLE sandboxes ADD COLUMN desktop_token_epoch integer NOT NULL DEFAULT 0
    CHECK (desktop_token_epoch >= 0);
ALTER TABLE sandboxes ADD COLUMN desktop_public boolean NOT NULL DEFAULT false;

-- The edge caches routes by subdomain and drops an entry when it is notified.
-- The payload is the sandbox's current subdomain, or '' when it has none.
-- +goose StatementBegin
CREATE FUNCTION bbraft_notify_hosted_port_route() RETURNS trigger AS $$
DECLARE
    target text;
    name   text;
BEGIN
    IF TG_OP = 'DELETE' THEN
        target := OLD.sandbox_id;
    ELSE
        target := NEW.sandbox_id;
    END IF;
    SELECT subdomain INTO name FROM sandboxes WHERE id = target;
    PERFORM pg_notify('bbraft_edge_routes', COALESCE(name, ''));
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

-- A rename also notifies the old name, so its URLs stop resolving at once.
-- +goose StatementBegin
CREATE FUNCTION bbraft_notify_sandbox_route() RETURNS trigger AS $$
BEGIN
    PERFORM pg_notify('bbraft_edge_routes', COALESCE(NEW.subdomain, ''));
    IF OLD.subdomain IS NOT NULL AND OLD.subdomain IS DISTINCT FROM NEW.subdomain THEN
        PERFORM pg_notify('bbraft_edge_routes', OLD.subdomain);
    END IF;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

CREATE TRIGGER hosted_ports_notify_route
    AFTER INSERT OR UPDATE OR DELETE ON hosted_ports
    FOR EACH ROW EXECUTE FUNCTION bbraft_notify_hosted_port_route();

CREATE TRIGGER sandboxes_notify_route
    AFTER UPDATE ON sandboxes
    FOR EACH ROW
    WHEN (OLD.subdomain IS DISTINCT FROM NEW.subdomain
        OR OLD.state IS DISTINCT FROM NEW.state
        OR OLD.node_id IS DISTINCT FROM NEW.node_id
        OR OLD.deleted_at IS DISTINCT FROM NEW.deleted_at
        OR OLD.desktop_token_sha256 IS DISTINCT FROM NEW.desktop_token_sha256
        OR OLD.desktop_token_epoch IS DISTINCT FROM NEW.desktop_token_epoch
        OR OLD.desktop_public IS DISTINCT FROM NEW.desktop_public)
    EXECUTE FUNCTION bbraft_notify_sandbox_route();

-- +goose Down
DROP TRIGGER sandboxes_notify_route ON sandboxes;
DROP TABLE hosted_ports;
DROP FUNCTION bbraft_notify_sandbox_route();
DROP FUNCTION bbraft_notify_hosted_port_route();
ALTER TABLE sandboxes DROP COLUMN desktop_public;
ALTER TABLE sandboxes DROP COLUMN desktop_token_epoch;
ALTER TABLE sandboxes DROP COLUMN desktop_token_sha256;
