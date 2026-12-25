-- +goose Up
-- Usage periods: one row for each stretch during which a sandbox is up (ready,
-- idle or running, and not deleted), with its machine type. The machine time the
-- v1 API reports (include=cost, the usage of a sandbox and of a key) is read
-- from these rows (internal/db/usage_periods.go).
--
-- A trigger on sandboxes writes them, so a period opens and closes in the
-- statement that changes the state: both commit or neither, whatever the code
-- path. There is no foreign key, on purpose: a check from inside the trigger
-- would lock an accounts row in every lifecycle transaction. The ids are copied
-- from the sandbox row, which has the keys. Nothing here is text a user wrote,
-- so the deletion of a sandbox has nothing to erase.
--
-- A closed period is kept for a while and then deleted by the logs role's
-- retention job; usage_retention says how far back that went.
CREATE TABLE sandbox_usage_periods (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sandbox_id   text        NOT NULL,
    -- the wallet of the sandbox: the tenant
    owner_id     uuid        NOT NULL,
    -- the person who is the sandbox's creator during the period
    created_by   uuid        NOT NULL,
    -- the API key that created the sandbox; NULL without one
    api_key_id   uuid,
    machine_type text        NOT NULL,
    started_at   timestamptz NOT NULL,
    -- NULL while the sandbox is up
    ended_at     timestamptz,
    CHECK (ended_at IS NULL OR ended_at >= started_at)
);
CREATE UNIQUE INDEX sandbox_usage_periods_open_uk ON sandbox_usage_periods (sandbox_id) WHERE ended_at IS NULL;
CREATE INDEX sandbox_usage_periods_sandbox_idx ON sandbox_usage_periods (owner_id, sandbox_id);
CREATE INDEX sandbox_usage_periods_owner_idx ON sandbox_usage_periods (owner_id, ended_at);
CREATE INDEX sandbox_usage_periods_key_idx ON sandbox_usage_periods (api_key_id, ended_at) WHERE api_key_id IS NOT NULL;
CREATE INDEX sandbox_usage_periods_ended_idx ON sandbox_usage_periods (ended_at) WHERE ended_at IS NOT NULL;

-- Closed periods that ended before pruned_before may be gone. The retention job
-- moves it forward in the transaction that deletes, and the API raises a
-- window's since to it, whatever the flags of the server that answers say. One
-- row at most, for the install; none until the job first runs.
CREATE TABLE usage_retention (
    one           boolean     PRIMARY KEY DEFAULT true CHECK (one),
    pruned_before timestamptz NOT NULL
);

-- A period lasts while the sandbox is up with one machine type, wallet and
-- creator; a change of any of them while it is up starts the next one. The time
-- is clock_timestamp(), not now(): a transaction that began before the period
-- did may be the one that ends it.
-- +goose StatementBegin
CREATE FUNCTION bbraft_sandbox_usage() RETURNS trigger AS $$
DECLARE
    was_up boolean := false;
    is_up  boolean;
    moment timestamptz;
BEGIN
    IF TG_OP = 'UPDATE' THEN
        was_up := OLD.deleted_at IS NULL AND OLD.state IN ('ready', 'idle', 'running');
    END IF;
    is_up := NEW.deleted_at IS NULL AND NEW.state IN ('ready', 'idle', 'running');
    IF NOT was_up AND NOT is_up THEN
        RETURN NULL;
    END IF;
    IF was_up AND is_up AND OLD.machine_type = NEW.machine_type
        AND OLD.owner_id = NEW.owner_id AND OLD.created_by = NEW.created_by THEN
        RETURN NULL;
    END IF;
    moment := clock_timestamp();
    UPDATE sandbox_usage_periods SET ended_at = GREATEST(started_at, moment)
        WHERE sandbox_id = NEW.id AND ended_at IS NULL;
    IF is_up THEN
        INSERT INTO sandbox_usage_periods (sandbox_id, owner_id, created_by, api_key_id, machine_type, started_at)
        VALUES (NEW.id, NEW.owner_id, NEW.created_by, NEW.created_by_key_id, NEW.machine_type, moment);
    END IF;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

CREATE TRIGGER sandboxes_usage
    AFTER INSERT OR UPDATE OF state, deleted_at, machine_type, owner_id, created_by ON sandboxes
    FOR EACH ROW EXECUTE FUNCTION bbraft_sandbox_usage();

-- The sandboxes that are up now are measured from now: the trigger's creation
-- holds writers off until this commits.
INSERT INTO sandbox_usage_periods (sandbox_id, owner_id, created_by, api_key_id, machine_type, started_at)
SELECT id, owner_id, created_by, created_by_key_id, machine_type, now() FROM sandboxes
WHERE deleted_at IS NULL AND state IN ('ready', 'idle', 'running');

-- +goose Down
DROP TRIGGER sandboxes_usage ON sandboxes;
DROP FUNCTION bbraft_sandbox_usage();
DROP TABLE usage_retention;
DROP TABLE sandbox_usage_periods;
