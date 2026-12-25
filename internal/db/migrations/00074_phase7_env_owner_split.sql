-- +goose Up
-- Phase 7: a sandbox in an organization's wallet may be pinned to an environment
-- of the person who made it, so the owner of a pinned version is no longer always
-- the owner of the row. The keys go to the version (and the environment) alone.
ALTER TABLE sandboxes
    DROP CONSTRAINT sandboxes_environment_version_fk,
    ADD CONSTRAINT sandboxes_environment_version_fk
        FOREIGN KEY (environment_version_id) REFERENCES environment_versions (id);
ALTER TABLE snapshots
    DROP CONSTRAINT snapshots_environment_version_fk,
    ADD CONSTRAINT snapshots_environment_version_fk
        FOREIGN KEY (environment_version_id) REFERENCES environment_versions (id);
ALTER TABLE saved_snapshots
    DROP CONSTRAINT saved_snapshots_environment_version_fk,
    ADD CONSTRAINT saved_snapshots_environment_version_fk
        FOREIGN KEY (environment_version_id) REFERENCES environment_versions (id);
-- Migration 00038 gave these two no name: PostgreSQL named them.
ALTER TABLE memory_snapshots
    DROP CONSTRAINT memory_snapshots_environment_id_owner_id_fkey,
    DROP CONSTRAINT memory_snapshots_environment_version_id_owner_id_fkey,
    ADD CONSTRAINT memory_snapshots_environment_fk
        FOREIGN KEY (environment_id) REFERENCES environments (id),
    ADD CONSTRAINT memory_snapshots_environment_version_fk
        FOREIGN KEY (environment_version_id) REFERENCES environment_versions (id);

-- What the old key also did for a sandbox: its version is its wallet's or its
-- creator's, never a stranger's. The other three tables copy the pin of a sandbox
-- and nothing is opened through them. The trigger's name sorts after
-- sandboxes_default_created_by, which fills created_by.
-- +goose StatementBegin
CREATE FUNCTION sandboxes_environment_owner() RETURNS trigger AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM environment_versions v
                   WHERE v.id = NEW.environment_version_id AND v.owner_id IN (NEW.owner_id, NEW.created_by)) THEN
        RAISE EXCEPTION 'the environment is neither the wallet''s nor the creator''s'
            USING ERRCODE = 'foreign_key_violation';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd
CREATE TRIGGER sandboxes_environment_owner
    BEFORE INSERT OR UPDATE OF environment_version_id, owner_id, created_by ON sandboxes
    FOR EACH ROW WHEN (NEW.environment_version_id IS NOT NULL)
    EXECUTE FUNCTION sandboxes_environment_owner();

-- +goose Down
-- Refuse while a row is pinned to an environment of another owner: the old keys
-- cannot hold it.
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM sandboxes r JOIN environment_versions v ON v.id = r.environment_version_id WHERE v.owner_id <> r.owner_id)
       OR EXISTS (SELECT 1 FROM snapshots r JOIN environment_versions v ON v.id = r.environment_version_id WHERE v.owner_id <> r.owner_id)
       OR EXISTS (SELECT 1 FROM saved_snapshots r JOIN environment_versions v ON v.id = r.environment_version_id WHERE v.owner_id <> r.owner_id)
       OR EXISTS (SELECT 1 FROM memory_snapshots r JOIN environment_versions v ON v.id = r.environment_version_id WHERE v.owner_id <> r.owner_id)
       OR EXISTS (SELECT 1 FROM memory_snapshots r JOIN environments e ON e.id = r.environment_id WHERE e.owner_id <> r.owner_id) THEN
        RAISE EXCEPTION 'cannot roll back the environment owner split: a row is pinned to an environment of another owner';
    END IF;
END $$;
-- +goose StatementEnd

DROP TRIGGER sandboxes_environment_owner ON sandboxes;
DROP FUNCTION sandboxes_environment_owner();
ALTER TABLE memory_snapshots
    DROP CONSTRAINT memory_snapshots_environment_version_fk,
    DROP CONSTRAINT memory_snapshots_environment_fk,
    ADD CONSTRAINT memory_snapshots_environment_id_owner_id_fkey
        FOREIGN KEY (environment_id, owner_id) REFERENCES environments (id, owner_id),
    ADD CONSTRAINT memory_snapshots_environment_version_id_owner_id_fkey
        FOREIGN KEY (environment_version_id, owner_id) REFERENCES environment_versions (id, owner_id);
ALTER TABLE saved_snapshots
    DROP CONSTRAINT saved_snapshots_environment_version_fk,
    ADD CONSTRAINT saved_snapshots_environment_version_fk
        FOREIGN KEY (environment_version_id, owner_id) REFERENCES environment_versions (id, owner_id);
ALTER TABLE snapshots
    DROP CONSTRAINT snapshots_environment_version_fk,
    ADD CONSTRAINT snapshots_environment_version_fk
        FOREIGN KEY (environment_version_id, owner_id) REFERENCES environment_versions (id, owner_id);
ALTER TABLE sandboxes
    DROP CONSTRAINT sandboxes_environment_version_fk,
    ADD CONSTRAINT sandboxes_environment_version_fk
        FOREIGN KEY (environment_version_id, owner_id) REFERENCES environment_versions (id, owner_id);
