-- +goose Up
-- Phase 7: who added which SSH key to which sandbox. A row is written before the
-- key is sent to the node, so no VM has a key without one, and it outlives the
-- key: a restored disk can bring a removed key back. Which rows are due to be
-- removed is computed (ssh_keys.go), never stored. Keys added before this
-- migration have no row.
CREATE TABLE sandbox_ssh_keys (
    sandbox_id    text        NOT NULL REFERENCES sandboxes (id) ON DELETE CASCADE,
    owner_id      uuid        NOT NULL REFERENCES accounts (id),
    added_by      uuid        NOT NULL REFERENCES accounts (id),
    fingerprint   text        NOT NULL CHECK (fingerprint ~ '^SHA256:[A-Za-z0-9+/]{43}$'),
    -- Until then a call that adds this key may still reach the guest.
    add_deadline  timestamptz NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    removed_at    timestamptz,
    PRIMARY KEY (sandbox_id, added_by, fingerprint),
    CHECK (removed_at IS NULL OR removed_at >= add_deadline)
);
CREATE INDEX sandbox_ssh_keys_person_idx ON sandbox_ssh_keys (owner_id, added_by) WHERE removed_at IS NULL;

-- The keys on the disk of a saved snapshot, which can outlive its sandbox.
CREATE TABLE saved_snapshot_ssh_keys (
    saved_snapshot_id uuid NOT NULL REFERENCES saved_snapshots (id) ON DELETE CASCADE,
    owner_id          uuid NOT NULL REFERENCES accounts (id),
    added_by          uuid NOT NULL REFERENCES accounts (id),
    fingerprint       text NOT NULL CHECK (fingerprint ~ '^SHA256:[A-Za-z0-9+/]{43}$'),
    PRIMARY KEY (saved_snapshot_id, added_by, fingerprint)
);

-- Who stopped the sandbox with its memory kept. An organization's sandbox is
-- resumed from memory only for that person; null is nobody.
ALTER TABLE memory_snapshots ADD COLUMN stopped_by uuid REFERENCES accounts (id);

-- The newest generation that may still hold the logins that a start wiped, and
-- the lifecycle generation of the start whose wipe covers everything the marks
-- stand for: null when logins were found after it had begun. foreign_logins: the
-- disk is a copy whose logins may not be the creator's own, so that a start wipes
-- them also while the sandbox is private.
ALTER TABLE sandboxes
    ADD COLUMN logins_wiped_generation bigint,
    ADD COLUMN logins_wipe_start       bigint,
    ADD COLUMN foreign_logins          boolean NOT NULL DEFAULT false;

-- Nothing set the mark of 00072 until now.
UPDATE command_records c SET private = true FROM sandboxes s
    WHERE s.id = c.sandbox_id AND (s.visibility = 'private' OR s.visibility = 'shared' AND s.holds_creator_logins);
UPDATE sandbox_events e SET private = true FROM sandboxes s
    WHERE s.id = e.sandbox_id AND (s.visibility = 'private' OR s.visibility = 'shared' AND s.holds_creator_logins);

-- +goose Down
-- Refuse while a key is recorded or a sandbox's logins were wiped or are not its
-- creator's: those facts cannot be rebuilt, and without them a removed person's
-- key stays and a disk from before a wipe passes for a clean one. Who stopped a
-- sandbox may go: nobody then resumes it from memory in an organization.
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM sandbox_ssh_keys) THEN
        RAISE EXCEPTION 'cannot roll back the SSH key records: sandbox_ssh_keys has a row';
    END IF;
    IF EXISTS (SELECT 1 FROM saved_snapshot_ssh_keys) THEN
        RAISE EXCEPTION 'cannot roll back the SSH key records: saved_snapshot_ssh_keys has a row';
    END IF;
    IF EXISTS (SELECT 1 FROM sandboxes
        WHERE logins_wiped_generation IS NOT NULL OR logins_wipe_start IS NOT NULL OR foreign_logins) THEN
        RAISE EXCEPTION 'cannot roll back the SSH key records: a row of sandboxes records wiped or foreign logins';
    END IF;
END $$;
-- +goose StatementEnd

ALTER TABLE sandboxes
    DROP COLUMN foreign_logins,
    DROP COLUMN logins_wipe_start,
    DROP COLUMN logins_wiped_generation;
ALTER TABLE memory_snapshots DROP COLUMN stopped_by;
DROP TABLE saved_snapshot_ssh_keys;
DROP TABLE sandbox_ssh_keys;
