-- +goose Up
-- Phase 4 setup: what a start does once its environment is in force. Every step
-- that may run only once has a mark of its own here; sandbox_setup.step stays a
-- display value and decides nothing.

-- sandbox_setup:
--   files_finished_at    the create's files were written (or failed for good).
--                        Never cleared, except when the disk they are on is
--                        thrown away before the sandbox was ready.
--   setup_status         setupStatus of the create's files and script; NULL when
--                        the create gave neither.
--   setup_reason         one of the server's fixed reasons.
--   setup_error_sealed   the text of setupError, cleaned and sealed.
--   clones_generation    the lifecycle generation the repository rows belong to.
--                        NULL: no start of this build looked at repositories yet.
--   clones_started_at    the start of that generation's time for all clones.
--   clone_temporaries    names of unfinished clones that may be on the disk. A
--                        name whose removal failed is known for this sandbox
--                        only: a fork or a saved copy has the directory on its
--                        disk and no record of it.
--   script_*             the create's setup script: the claim, made before the
--                        process is started and never cleared, the ids it is
--                        started with, and its end. command ids have no foreign
--                        key: command records have a retention of their own.
--   scripts_open         a script of this sandbox waits or runs; script_check_at
--                        is when a server looks at it next.
ALTER TABLE sandbox_setup
    ADD COLUMN files_finished_at  timestamptz,
    ADD COLUMN setup_status       text CHECK (setup_status IN ('pending', 'running', 'done', 'failed')),
    ADD COLUMN setup_reason       text NOT NULL DEFAULT '',
    ADD COLUMN setup_error_sealed bytea CHECK (octet_length(setup_error_sealed) >= 28),
    ADD COLUMN clones_generation  bigint CHECK (clones_generation >= 0),
    ADD COLUMN clones_started_at  timestamptz,
    ADD COLUMN clone_temporaries  text[] NOT NULL DEFAULT '{}' CHECK (cardinality(clone_temporaries) <= 64),
    ADD COLUMN script_generation  bigint CHECK (script_generation >= 0),
    ADD COLUMN script_claimed_at  timestamptz,
    ADD COLUMN script_process_id  bigint CHECK (script_process_id BETWEEN 1 AND 4294967295),
    ADD COLUMN script_command_id  text,
    ADD COLUMN script_started_at  timestamptz,
    ADD COLUMN script_finished_at timestamptz,
    ADD COLUMN script_exit_code   integer,
    ADD COLUMN scripts_open       boolean NOT NULL DEFAULT false,
    ADD COLUMN script_check_at    timestamptz NOT NULL DEFAULT now(),
    ADD CONSTRAINT sandbox_setup_clones_check
        CHECK ((clones_generation IS NULL) = (clones_started_at IS NULL)),
    ADD CONSTRAINT sandbox_setup_script_check
        CHECK (script_claimed_at IS NOT NULL OR (script_started_at IS NULL AND script_finished_at IS NULL));

CREATE INDEX sandbox_setup_scripts_idx ON sandbox_setup (script_check_at) WHERE scripts_open;

-- sandbox_setup_repositories: the repositories of the latest start, one row per
-- selected repository in the environment's order, replaced by the next start.
-- version_id is the version the start was pinned to: its scripts are the ones
-- that run, also when the sandbox is upgraded meanwhile. directory is the name
-- under the home directory. The repository has no foreign key: it may be gone.
CREATE TABLE sandbox_setup_repositories (
    sandbox_id          text NOT NULL REFERENCES sandbox_setup (sandbox_id) ON DELETE CASCADE,
    position            integer NOT NULL CHECK (position BETWEEN 0 AND 19),
    owner_id            uuid NOT NULL REFERENCES accounts (id),
    repository_id       uuid NOT NULL,
    version_id          uuid NOT NULL,
    directory           text NOT NULL,
    clone_status        text NOT NULL DEFAULT 'pending'
        CHECK (clone_status IN ('pending', 'running', 'moving', 'cloned', 'present', 'failed')),
    clone_temporary     text NOT NULL DEFAULT '',
    clone_reason        text NOT NULL DEFAULT '',
    script_status       text CHECK (script_status IN ('pending', 'running', 'done', 'failed')),
    script_reason       text NOT NULL DEFAULT '',
    script_error_sealed bytea CHECK (octet_length(script_error_sealed) >= 28),
    script_claimed_at   timestamptz,
    script_process_id   bigint CHECK (script_process_id BETWEEN 1 AND 4294967295),
    script_command_id   text,
    script_started_at   timestamptz,
    script_finished_at  timestamptz,
    script_exit_code    integer,
    PRIMARY KEY (sandbox_id, position),
    UNIQUE (sandbox_id, repository_id),
    CHECK ((clone_status IN ('running', 'moving')) = (clone_temporary <> '')),
    CHECK ((clone_status = 'failed') = (clone_reason <> '')),
    CHECK (script_claimed_at IS NOT NULL OR (script_started_at IS NULL AND script_finished_at IS NULL))
);
CREATE INDEX sandbox_setup_repositories_owner_idx ON sandbox_setup_repositories (owner_id);

-- What the build before stored and never used. A sandbox that was never ready
-- gets its files and script at its first start. In one that was, weeks-old files
-- would replace the user's work: it is told that they never ran, and its next
-- start empties them. The lifecycle generation alone does not tell: a first start
-- that was stopped has generation 0 and may never have been ready.
UPDATE sandbox_setup u SET setup_status = 'pending', scripts_open = setup_script_sealed IS NOT NULL
WHERE (files_sealed IS NOT NULL OR setup_script_sealed IS NOT NULL);
UPDATE sandbox_setup u SET setup_status = 'failed', setup_reason = 'never_run', scripts_open = false,
    files_finished_at = now(), script_claimed_at = now(), script_finished_at = now()
FROM sandboxes s
WHERE s.id = u.sandbox_id AND u.setup_status = 'pending'
  AND (s.lifecycle_generation > 0 OR s.state IN ('ready', 'idle', 'running')
       OR EXISTS (SELECT 1 FROM sandbox_events e WHERE e.sandbox_id = s.id AND e.type = 'state.ready'));

-- The create's files stay sealed until the sandbox is ready: a first start can
-- lose its disk and write them again on a new one. So does the script that will
-- not run because a file failed. This is a trigger because a sandbox becomes
-- ready in more than one transaction. Every writer of both locks the sandbox
-- first, so it adds no lock order. The scripts that wait are due from then on.
-- +goose StatementBegin
CREATE FUNCTION bbraft_empty_setup_files() RETURNS trigger AS $$
BEGIN
    UPDATE sandbox_setup SET script_check_at = now() WHERE sandbox_id = NEW.id AND scripts_open;
    UPDATE sandbox_setup SET files_sealed = NULL,
        setup_script_sealed = CASE WHEN setup_status = 'failed' THEN NULL ELSE setup_script_sealed END
    WHERE sandbox_id = NEW.id AND files_finished_at IS NOT NULL
      AND (files_sealed IS NOT NULL OR setup_status = 'failed' AND setup_script_sealed IS NOT NULL);
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

CREATE TRIGGER sandboxes_empty_setup_files
    AFTER UPDATE OF state ON sandboxes
    FOR EACH ROW
    WHEN (OLD.state IS DISTINCT FROM NEW.state AND NEW.state = 'ready')
    EXECUTE FUNCTION bbraft_empty_setup_files();

-- +goose Down
-- Refuse while something would be lost that nothing else records: a script that
-- is claimed and has not ended (the previous build would neither watch nor end
-- it), and the outcome of a live sandbox's files and script. never_run is no
-- outcome: the Up wrote it and writes it again. Files and scripts that were not
-- used yet are kept; migration 00026 refuses for them. The
-- repository rows are made again by the next start.
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM sandbox_setup u JOIN sandboxes s ON s.id = u.sandbox_id
               WHERE s.deleted_at IS NULL AND u.script_claimed_at IS NOT NULL AND u.script_finished_at IS NULL)
       OR EXISTS (SELECT 1 FROM sandbox_setup_repositories r JOIN sandboxes s ON s.id = r.sandbox_id
                  WHERE s.deleted_at IS NULL AND r.script_claimed_at IS NOT NULL AND r.script_finished_at IS NULL) THEN
        RAISE EXCEPTION 'cannot roll back phase 4 setup: setup scripts are running';
    END IF;
    IF EXISTS (SELECT 1 FROM sandbox_setup u JOIN sandboxes s ON s.id = u.sandbox_id
               WHERE s.deleted_at IS NULL AND u.setup_status IN ('done', 'failed') AND u.setup_reason <> 'never_run') THEN
        RAISE EXCEPTION 'cannot roll back phase 4 setup: results of setup files or scripts exist';
    END IF;
END $$;
-- +goose StatementEnd

DROP TRIGGER sandboxes_empty_setup_files ON sandboxes;
DROP FUNCTION bbraft_empty_setup_files();
DROP TABLE sandbox_setup_repositories;
DROP INDEX sandbox_setup_scripts_idx;
ALTER TABLE sandbox_setup
    DROP CONSTRAINT sandbox_setup_script_check,
    DROP CONSTRAINT sandbox_setup_clones_check,
    DROP COLUMN script_check_at,
    DROP COLUMN scripts_open,
    DROP COLUMN script_exit_code,
    DROP COLUMN script_finished_at,
    DROP COLUMN script_started_at,
    DROP COLUMN script_command_id,
    DROP COLUMN script_process_id,
    DROP COLUMN script_claimed_at,
    DROP COLUMN script_generation,
    DROP COLUMN clone_temporaries,
    DROP COLUMN clones_started_at,
    DROP COLUMN clones_generation,
    DROP COLUMN setup_error_sealed,
    DROP COLUMN setup_reason,
    DROP COLUMN setup_status,
    DROP COLUMN files_finished_at;
