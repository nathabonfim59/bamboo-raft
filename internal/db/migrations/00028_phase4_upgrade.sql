-- +goose Up
-- Phase 4 environment upgrade and hot push: the mark that says an
-- ApplyEnvironment call for another version than the pinned one may have put
-- that version in force.
--
-- sandboxes.env_applying_version_id
--   Set in the transaction that commits the revision of an upgrade, before the
--   node is called; cleared by the record of a later outcome (the pin moves in
--   the same statement) or of any new boot. While it is set, the node may hold
--   this version although the pin names another, and the row's revision equals
--   the VM's, so a revision comparison would not see it. It ends with the VM's
--   RAM. No foreign key: a version that is gone means "unknown, apply the pin".
ALTER TABLE sandboxes ADD COLUMN env_applying_version_id uuid;

-- +goose Down
-- A mark that is still set means a VM may hold a version the pin does not name.
-- The build before this one does not know the column, so such rows get a higher
-- revision: its repair sees a VM whose revision differs and applies the pin.
UPDATE sandboxes SET environment_revision = environment_revision + 1
WHERE env_applying_version_id IS NOT NULL;

ALTER TABLE sandboxes DROP COLUMN env_applying_version_id;
