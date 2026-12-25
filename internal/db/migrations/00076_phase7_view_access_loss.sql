-- +goose Up
-- Phase 7: access to the views and the hosted ports ends with the access itself.
--
-- issued_to: the person a desktop or browser-view ticket was issued to. The edge
-- admits a ticket only while that person may still use the sandbox
-- (personUsesSandboxSQL in share.go), on every request and again every few
-- seconds while a stream is open. A ticket from before this migration has none
-- and admits nobody: its user requests a new link.
ALTER TABLE view_open_tickets
    ADD COLUMN issued_to uuid REFERENCES accounts (id) ON DELETE CASCADE;

-- A protected hosted port has one token per epoch, which every member who may
-- use the sandbox can read. When anyone who could read it loses the use of the
-- sandbox, the token retires: the epoch moves and the hash goes, so the edge
-- (whose cache the hosted_ports trigger of 00017 drops) admits no old token. The
-- database cannot compute the next token, which is keyed by the installation
-- master key: the api role stores its hash when it next writes the port's URL.
-- A public port has no token and is left alone; a hidden one retires too.
-- +goose StatementBegin
CREATE FUNCTION bbraft_retire_hosted_tokens(wallet uuid, sandbox text) RETURNS void AS $$
BEGIN
    UPDATE hosted_ports h
    SET token_epoch = h.token_epoch + 1, token_sha256 = NULL, updated_at = now()
    WHERE NOT h.public
      AND h.sandbox_id IN (SELECT s.id FROM sandboxes s
          WHERE s.owner_id = wallet AND (sandbox IS NULL OR s.id = sandbox));
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

-- A member who leaves or is removed could read every protected URL of the org
-- (also of a sandbox unshared before this migration), so all of them retire.
-- +goose StatementBegin
CREATE FUNCTION bbraft_retire_tokens_member_left() RETURNS trigger AS $$
BEGIN
    PERFORM bbraft_retire_hosted_tokens(OLD.org_id, NULL);
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

CREATE TRIGGER org_members_retire_hosted_tokens
    AFTER DELETE ON org_members
    FOR EACH ROW EXECUTE FUNCTION bbraft_retire_tokens_member_left();

-- A person's suspension retires the protected URLs of every org they are in.
-- An org's own suspension needs nothing: the edge refuses its routes while it
-- lasts, and nobody lost the use of them.
-- +goose StatementBegin
CREATE FUNCTION bbraft_retire_tokens_person_suspended() RETURNS trigger AS $$
DECLARE
    org uuid;
BEGIN
    FOR org IN SELECT m.org_id FROM org_members m WHERE m.account_id = NEW.id LOOP
        PERFORM bbraft_retire_hosted_tokens(org, NULL);
    END LOOP;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

-- SetSuspended names suspended_at in every update, also when it stays as it was,
-- so the condition is on the values.
CREATE TRIGGER accounts_retire_hosted_tokens
    AFTER UPDATE OF suspended_at ON accounts
    FOR EACH ROW
    WHEN (OLD.suspended_at IS NULL AND NEW.suspended_at IS NOT NULL AND NEW.kind = 'personal')
    EXECUTE FUNCTION bbraft_retire_tokens_person_suspended();

-- The other members lose the use of a sandbox when it stops being shared without
-- its creator's logins: an unshare, a share with the wipe, and the marking of
-- logins that a start or an upgrade delivers.
-- +goose StatementBegin
CREATE FUNCTION bbraft_retire_tokens_use_shrunk() RETURNS trigger AS $$
BEGIN
    PERFORM bbraft_retire_hosted_tokens(NEW.owner_id, NEW.id);
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

CREATE TRIGGER sandboxes_retire_hosted_tokens
    AFTER UPDATE OF visibility, holds_creator_logins ON sandboxes
    FOR EACH ROW
    WHEN (COALESCE(OLD.visibility = 'shared' AND NOT OLD.holds_creator_logins, false)
        AND NOT COALESCE(NEW.visibility = 'shared' AND NOT NEW.holds_creator_logins, false))
    EXECUTE FUNCTION bbraft_retire_tokens_use_shrunk();

-- +goose Down
DROP TRIGGER sandboxes_retire_hosted_tokens ON sandboxes;
DROP TRIGGER accounts_retire_hosted_tokens ON accounts;
DROP TRIGGER org_members_retire_hosted_tokens ON org_members;
DROP FUNCTION bbraft_retire_tokens_use_shrunk();
DROP FUNCTION bbraft_retire_tokens_person_suspended();
DROP FUNCTION bbraft_retire_tokens_member_left();
DROP FUNCTION bbraft_retire_hosted_tokens(uuid, text);
ALTER TABLE view_open_tickets DROP COLUMN issued_to;
