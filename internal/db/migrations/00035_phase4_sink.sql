-- +goose Up
-- Phase 4 optional log sink (a Loki-compatible store, parkana): what was
-- shipped there, so that it is shipped once and a deletion can wait until the
-- copy has aged out (the store has no delete).
--
-- sandbox_events.sink_shipped_at: set when the sink shipper of the logs role
-- has looked at the event (pushed or skipped). The events that exist now are
-- marked as looked at: turning a sink on never replays history. The default
-- is evaluated once here (now() is stable), so the column is added without
-- rewriting the table, and is dropped at once, so that new events are unmarked.
ALTER TABLE sandbox_events ADD COLUMN sink_shipped_at timestamptz DEFAULT now();
ALTER TABLE sandbox_events ALTER COLUMN sink_shipped_at DROP DEFAULT;

-- The shipper reads the oldest unmarked events.
CREATE INDEX sandbox_events_sink_unshipped_idx ON sandbox_events (id) WHERE sink_shipped_at IS NULL;

-- sandboxes.sink_output_until: an upper bound of the last time command output
-- of the sandbox was delivered to the sink (written ahead of time, and kept
-- moving while delivery is pending). sink_retention_us: the largest retention
-- of the store (-logs.loki-retention, microseconds) of a process that shipped
-- output of it. NULL: no output was ever shipped.
ALTER TABLE sandboxes ADD COLUMN sink_output_until timestamptz;
ALTER TABLE sandboxes ADD COLUMN sink_retention_us bigint CHECK (sink_retention_us >= 0);

-- deletion_steps.sink_retention_us: the retention a sink step waits for, fixed
-- when the deletion was accepted, so that a later change of the setting cannot
-- shorten an accepted deletion.
ALTER TABLE deletion_steps ADD COLUMN sink_retention_us bigint CHECK (sink_retention_us >= 0);

-- +goose Down
-- Refuse while a sink step is open or a live sandbox has shipped output: the
-- bound of what is still in the store would be lost, and a later deletion of
-- that sandbox would complete while its copy is still there. It cannot be
-- rebuilt. Which events were shipped can be lost: an Up marks them all again.
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM deletion_steps WHERE step = 'sink' AND status = 'pending')
       OR EXISTS (SELECT 1 FROM sandboxes WHERE sink_output_until IS NOT NULL AND deleted_at IS NULL) THEN
        RAISE EXCEPTION 'cannot roll back the log sink: a deletion waits for shipped output to age out, or a sandbox has shipped output';
    END IF;
END $$;
-- +goose StatementEnd

ALTER TABLE deletion_steps DROP COLUMN sink_retention_us;
ALTER TABLE sandboxes DROP COLUMN sink_retention_us;
ALTER TABLE sandboxes DROP COLUMN sink_output_until;
DROP INDEX sandbox_events_sink_unshipped_idx;
ALTER TABLE sandbox_events DROP COLUMN sink_shipped_at;
