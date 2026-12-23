-- +goose Up
-- Sandbox health: NULL means healthy. 'degraded' means the machine is alive
-- but the platform cannot fully reach its guest agent; health_reason says why
-- and degraded_since since when.
ALTER TABLE sandboxes
    ADD COLUMN health text CHECK (health IN ('degraded')),
    ADD COLUMN health_reason text,
    ADD COLUMN degraded_since timestamptz;

-- Health describes one boot, like the raw port publications that
-- bbraft_clear_raw_ports (migration 00018) forgets. The trigger clears it in
-- the transaction of whatever ends the boot: a move out of the running states,
-- a new lifecycle generation, a move to another node or an accepted deletion.
-- No event is recorded for that. It runs BEFORE the update because it changes
-- the row being written.
-- +goose StatementBegin
CREATE FUNCTION bbraft_clear_health() RETURNS trigger AS $$
BEGIN
    NEW.health := NULL;
    NEW.health_reason := NULL;
    NEW.degraded_since := NULL;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

CREATE TRIGGER sandboxes_clear_health
    BEFORE UPDATE ON sandboxes
    FOR EACH ROW
    WHEN (NEW.health IS NOT NULL
        AND (NEW.state NOT IN ('ready', 'idle', 'running')
            OR OLD.lifecycle_generation IS DISTINCT FROM NEW.lifecycle_generation
            OR OLD.node_id IS DISTINCT FROM NEW.node_id
            OR NEW.deleted_at IS NOT NULL))
    EXECUTE FUNCTION bbraft_clear_health();

-- +goose Down
DROP TRIGGER sandboxes_clear_health ON sandboxes;
DROP FUNCTION bbraft_clear_health();
ALTER TABLE sandboxes
    DROP COLUMN degraded_since,
    DROP COLUMN health_reason,
    DROP COLUMN health;
