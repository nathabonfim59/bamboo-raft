-- +goose Up
-- Phase 7: who made a sandbox, and who may see it. owner_id stays the wallet
-- (the tenant); created_by is the person who made the sandbox or saved the
-- snapshot. Every row that exists now is personal, so created_by = owner_id.
--
-- visibility: NULL for a personal sandbox, 'private' or 'shared' for an org's.
-- made_private: the creator took a shared sandbox back. holds_creator_logins:
-- the sandbox received something personal of its creator. wipe_pending: the
-- next start must wipe those logins. Nothing reads these four yet.
-- (created_by_key_id came with 00070.)
ALTER TABLE sandboxes
    ADD COLUMN created_by           uuid REFERENCES accounts (id),
    ADD COLUMN visibility           text CHECK (visibility IN ('private', 'shared')),
    ADD COLUMN made_private         boolean NOT NULL DEFAULT false,
    ADD COLUMN holds_creator_logins boolean NOT NULL DEFAULT false,
    ADD COLUMN wipe_pending         boolean NOT NULL DEFAULT false;

ALTER TABLE saved_snapshots
    ADD COLUMN created_by uuid REFERENCES accounts (id);

UPDATE sandboxes SET created_by = owner_id;
UPDATE saved_snapshots SET created_by = owner_id;

ALTER TABLE sandboxes ALTER COLUMN created_by SET NOT NULL;
ALTER TABLE saved_snapshots ALTER COLUMN created_by SET NOT NULL;

CREATE INDEX sandboxes_owner_created_by_idx ON sandboxes (owner_id, created_by);

-- An insert that names no creator is a personal one: its creator is its owner.
-- The code that makes org sandboxes and snapshots sets created_by itself.
-- +goose StatementBegin
CREATE FUNCTION bbraft_default_created_by() RETURNS trigger AS $$
BEGIN
    IF NEW.created_by IS NULL THEN
        NEW.created_by := NEW.owner_id;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

CREATE TRIGGER sandboxes_default_created_by
    BEFORE INSERT ON sandboxes
    FOR EACH ROW EXECUTE FUNCTION bbraft_default_created_by();
CREATE TRIGGER saved_snapshots_default_created_by
    BEFORE INSERT ON saved_snapshots
    FOR EACH ROW EXECUTE FUNCTION bbraft_default_created_by();

-- What was recorded while a sandbox was private, which teammates never read.
ALTER TABLE command_records ADD COLUMN private boolean NOT NULL DEFAULT false;
ALTER TABLE sandbox_events ADD COLUMN private boolean NOT NULL DEFAULT false;

-- +goose Down
-- Refuse while a sandbox or saved snapshot was made by someone other than its
-- owner, or a sandbox has a visibility: those facts cannot be rebuilt.
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM sandboxes WHERE created_by <> owner_id OR visibility IS NOT NULL)
       OR EXISTS (SELECT 1 FROM saved_snapshots WHERE created_by <> owner_id)
       OR EXISTS (SELECT 1 FROM command_records WHERE private)
       OR EXISTS (SELECT 1 FROM sandbox_events WHERE private) THEN
        RAISE EXCEPTION 'cannot roll back sandbox access: an organization sandbox, snapshot or private record exists';
    END IF;
END $$;
-- +goose StatementEnd

ALTER TABLE sandbox_events DROP COLUMN private;
ALTER TABLE command_records DROP COLUMN private;
DROP TRIGGER saved_snapshots_default_created_by ON saved_snapshots;
DROP TRIGGER sandboxes_default_created_by ON sandboxes;
DROP FUNCTION bbraft_default_created_by();
DROP INDEX sandboxes_owner_created_by_idx;
ALTER TABLE saved_snapshots DROP COLUMN created_by;
ALTER TABLE sandboxes
    DROP COLUMN wipe_pending,
    DROP COLUMN holds_creator_logins,
    DROP COLUMN made_private,
    DROP COLUMN visibility,
    DROP COLUMN created_by;
