-- +goose Up
-- Phase 4 start pipeline: which environment a sandbox is pinned to, which
-- revision of it was last sent to its VM, what its disk may still hold of an
-- environment, and the steps of a start that a restarted worker continues.

-- sandboxes:
--   environment_version_id  the pinned version; NULL for a noEnv sandbox and for
--                           one from before this migration. The environment may
--                           be deleted: its versions stay.
--   no_env                  one-way, see the trigger below.
--   environment_revision    the last revision committed for ApplyEnvironment. It
--                           is committed before the call, so a revision is never
--                           used twice.
--   env_delivery            how variables reach the guest: 'vm' the VM's own env
--                           (a node without the feature), 'applied'
--                           ApplyEnvironment, 'call' with every call (an old
--                           guest agent).
--   disk_env_versions       versions that may have left something on the disk
--                           since its last scrub. NULL: not recorded. '{}':
--                           nothing. Ids without a foreign key: a version that is
--                           gone means "scrub, paths unknown".
--   disk_foreign            the disk came from another account and was not
--                           scrubbed since.
ALTER TABLE sandboxes
    ADD COLUMN environment_version_id uuid,
    ADD COLUMN no_env                 boolean NOT NULL DEFAULT false,
    ADD COLUMN environment_revision   bigint  NOT NULL DEFAULT 0 CHECK (environment_revision >= 0),
    ADD COLUMN env_delivery           text    NOT NULL DEFAULT 'vm'
        CHECK (env_delivery IN ('vm', 'applied', 'call')),
    ADD COLUMN disk_env_versions      uuid[]  CHECK (cardinality(disk_env_versions) <= 32),
    ADD COLUMN disk_foreign           boolean NOT NULL DEFAULT false,
    ADD CONSTRAINT sandboxes_environment_version_fk
        FOREIGN KEY (environment_version_id, owner_id) REFERENCES environment_versions (id, owner_id),
    ADD CONSTRAINT sandboxes_no_env_check CHECK (NOT (no_env AND environment_version_id IS NOT NULL));

CREATE INDEX sandboxes_environment_version_idx
    ON sandboxes (environment_version_id, owner_id)
    WHERE environment_version_id IS NOT NULL;

-- A copy of another account's snapshot that has not booted yet was admitted by
-- the previous build, which did not scrub. One that is already ready is left
-- alone: its owner has worked in it, and a scrub removes files whoever wrote
-- them. So is a copy of the account's own share; a share that is gone counts as
-- another account's.
UPDATE sandboxes SET disk_foreign = true
WHERE from_share_id IS NOT NULL AND state = 'provisioning' AND lifecycle_generation = 0
  AND NOT EXISTS (SELECT 1 FROM snapshot_shares sh
                  WHERE sh.id = sandboxes.from_share_id AND sh.owner_id = sandboxes.owner_id);

-- +goose StatementBegin
CREATE FUNCTION sandboxes_environment_one_way() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.no_env AND NOT NEW.no_env THEN
        RAISE EXCEPTION 'no_env is one-way'
            USING ERRCODE = 'integrity_constraint_violation';
    END IF;
    IF NEW.environment_revision < OLD.environment_revision THEN
        RAISE EXCEPTION 'environment_revision only grows'
            USING ERRCODE = 'integrity_constraint_violation';
    END IF;
    RETURN NEW;
END
$$;
-- +goose StatementEnd

CREATE TRIGGER sandboxes_environment_one_way
    BEFORE UPDATE OF no_env, environment_revision ON sandboxes
    FOR EACH ROW EXECUTE FUNCTION sandboxes_environment_one_way();

-- snapshots and saved_snapshots: the same facts about the disk they hold, copied
-- from the sandbox when the copy is begun. no_env NULL: from before this
-- migration. A saved snapshot that points at a generation reads the
-- generation's; its own columns serve the node-local ones.
ALTER TABLE snapshots
    ADD COLUMN environment_version_id uuid,
    ADD COLUMN no_env                 boolean,
    ADD COLUMN disk_env_versions      uuid[]  CHECK (cardinality(disk_env_versions) <= 32),
    ADD COLUMN disk_foreign           boolean NOT NULL DEFAULT false,
    ADD CONSTRAINT snapshots_environment_version_fk
        FOREIGN KEY (environment_version_id, owner_id) REFERENCES environment_versions (id, owner_id);
CREATE INDEX snapshots_environment_version_idx
    ON snapshots (environment_version_id, owner_id)
    WHERE environment_version_id IS NOT NULL;

ALTER TABLE saved_snapshots
    ADD COLUMN environment_version_id uuid,
    ADD COLUMN no_env                 boolean,
    ADD COLUMN disk_env_versions      uuid[]  CHECK (cardinality(disk_env_versions) <= 32),
    ADD COLUMN disk_foreign           boolean NOT NULL DEFAULT false,
    ADD CONSTRAINT saved_snapshots_environment_version_fk
        FOREIGN KEY (environment_version_id, owner_id) REFERENCES environment_versions (id, owner_id);
CREATE INDEX saved_snapshots_environment_version_idx
    ON saved_snapshots (environment_version_id, owner_id)
    WHERE environment_version_id IS NOT NULL;

-- sandbox_setup: one row per sandbox, the steps of its latest start.
-- results, files and the setup script are sealed with the install data key (AAD
-- binds field, owner and sandbox): results name secret files, whose paths are
-- sealed in the environment too. error_reason is one of the server's fixed
-- reasons, never a node's text.
CREATE TABLE sandbox_setup (
    sandbox_id           text PRIMARY KEY REFERENCES sandboxes (id),
    owner_id             uuid NOT NULL REFERENCES accounts (id),
    lifecycle_generation bigint NOT NULL DEFAULT 0 CHECK (lifecycle_generation >= 0),
    step                 text NOT NULL DEFAULT 'pending'
        CHECK (step IN ('pending', 'applying', 'applied', 'files', 'cloning', 'done', 'failed')),
    error_reason         text NOT NULL DEFAULT '',
    results_sealed       bytea CHECK (octet_length(results_sealed) >= 28),
    files_sealed         bytea CHECK (octet_length(files_sealed) >= 28),
    setup_script_sealed  bytea CHECK (octet_length(setup_script_sealed) >= 28),
    created_at           timestamptz NOT NULL DEFAULT now(),
    updated_at           timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX sandbox_setup_owner_idx ON sandbox_setup (owner_id);

-- +goose Down
-- Refuse while something would be lost that nothing else records: a noEnv
-- sandbox or copy (the previous build would treat it as an ordinary one), a pin
-- to anything but the first version of a default environment with nothing in it,
-- a foreign disk that is not scrubbed yet, and files or a script not used yet.
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM sandboxes WHERE no_env)
       OR EXISTS (SELECT 1 FROM snapshots WHERE no_env)
       OR EXISTS (SELECT 1 FROM saved_snapshots WHERE no_env) THEN
        RAISE EXCEPTION 'cannot roll back phase 4 start: noEnv sandboxes or snapshots exist';
    END IF;
    IF EXISTS (
        SELECT 1 FROM sandboxes s
        JOIN environment_versions v ON v.id = s.environment_version_id
        JOIN environments e ON e.id = v.environment_id
        WHERE NOT (e.is_default AND v.number = 1 AND NOT v.safe_for_third_parties
                   AND v.env_bytes = 0 AND v.file_count = 0 AND v.repo_count = 0)
    ) THEN
        RAISE EXCEPTION 'cannot roll back phase 4 start: sandboxes are pinned to an environment';
    END IF;
    IF EXISTS (SELECT 1 FROM sandboxes WHERE disk_foreign AND deleted_at IS NULL) THEN
        RAISE EXCEPTION 'cannot roll back phase 4 start: a sandbox holds an unscrubbed copy of another account';
    END IF;
    IF EXISTS (SELECT 1 FROM sandbox_setup WHERE files_sealed IS NOT NULL OR setup_script_sealed IS NOT NULL) THEN
        RAISE EXCEPTION 'cannot roll back phase 4 start: files or setup scripts are waiting for a start';
    END IF;
END $$;
-- +goose StatementEnd

DROP TABLE sandbox_setup;

DROP INDEX saved_snapshots_environment_version_idx;
ALTER TABLE saved_snapshots
    DROP CONSTRAINT saved_snapshots_environment_version_fk,
    DROP COLUMN disk_foreign,
    DROP COLUMN disk_env_versions,
    DROP COLUMN no_env,
    DROP COLUMN environment_version_id;

DROP INDEX snapshots_environment_version_idx;
ALTER TABLE snapshots
    DROP CONSTRAINT snapshots_environment_version_fk,
    DROP COLUMN disk_foreign,
    DROP COLUMN disk_env_versions,
    DROP COLUMN no_env,
    DROP COLUMN environment_version_id;

DROP TRIGGER sandboxes_environment_one_way ON sandboxes;
DROP FUNCTION sandboxes_environment_one_way();
DROP INDEX sandboxes_environment_version_idx;
ALTER TABLE sandboxes
    DROP CONSTRAINT sandboxes_no_env_check,
    DROP CONSTRAINT sandboxes_environment_version_fk,
    DROP COLUMN disk_foreign,
    DROP COLUMN disk_env_versions,
    DROP COLUMN env_delivery,
    DROP COLUMN environment_revision,
    DROP COLUMN no_env,
    DROP COLUMN environment_version_id;
