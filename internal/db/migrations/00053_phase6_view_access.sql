-- +goose Up
-- The browser-only view is a second gated route of a sandbox,
-- <subdomain>-browser.<edge domain>, beside the desktop's.
--
-- Neither view is gated by a stored token any more. Every call that returns a
-- protected view URL mints a random open ticket and puts it in the URL's
-- fragment. The edge accepts a ticket for opening only within ten minutes of
-- its issue and only while the view's epoch is the one the ticket was issued
-- at, then keeps it as the session cookie, which needs no window. Making a
-- view public moves its epoch, which ends every ticket and session of it.
-- Only the ticket's SHA-256 is stored.
ALTER TABLE sandboxes ADD COLUMN browser_token_epoch integer NOT NULL DEFAULT 0
    CHECK (browser_token_epoch >= 0);
ALTER TABLE sandboxes ADD COLUMN browser_public boolean NOT NULL DEFAULT false;

CREATE TABLE view_open_tickets (
    ticket_sha256 bytea       PRIMARY KEY CHECK (length(ticket_sha256) = 32),
    owner_id      uuid        NOT NULL REFERENCES accounts (id),
    sandbox_id    text        NOT NULL REFERENCES sandboxes (id) ON DELETE CASCADE,
    kind          text        NOT NULL CHECK (kind IN ('desktop', 'browser')),
    epoch         integer     NOT NULL CHECK (epoch >= 0),
    issued_at     timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX view_open_tickets_sandbox_idx ON view_open_tickets (sandbox_id, kind);
CREATE INDEX view_open_tickets_issued_idx ON view_open_tickets (issued_at);

DROP TRIGGER sandboxes_notify_route ON sandboxes;
CREATE TRIGGER sandboxes_notify_route
    AFTER UPDATE ON sandboxes
    FOR EACH ROW
    WHEN (OLD.subdomain IS DISTINCT FROM NEW.subdomain
        OR OLD.state IS DISTINCT FROM NEW.state
        OR OLD.node_id IS DISTINCT FROM NEW.node_id
        OR OLD.deleted_at IS DISTINCT FROM NEW.deleted_at
        OR OLD.desktop_token_sha256 IS DISTINCT FROM NEW.desktop_token_sha256
        OR OLD.desktop_token_epoch IS DISTINCT FROM NEW.desktop_token_epoch
        OR OLD.desktop_public IS DISTINCT FROM NEW.desktop_public
        OR OLD.browser_token_epoch IS DISTINCT FROM NEW.browser_token_epoch
        OR OLD.browser_public IS DISTINCT FROM NEW.browser_public)
    EXECUTE FUNCTION bbraft_notify_sandbox_route();

-- +goose Down
DROP TRIGGER sandboxes_notify_route ON sandboxes;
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
DROP TABLE view_open_tickets;
ALTER TABLE sandboxes DROP COLUMN browser_public;
ALTER TABLE sandboxes DROP COLUMN browser_token_epoch;
