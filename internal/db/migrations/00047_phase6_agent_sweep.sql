-- +goose Up
-- Phase 6 retention of agent data: the sweep that replaces the tool results of
-- a sandbox's events once the sandbox has had no new agent event for the
-- retention period. swept_ts is the clock's last_event_ts at which a sweep
-- found nothing left to replace; a sandbox is a candidate again only when a
-- new event moved last_event_ts past it. NULL: never swept clean. One row per
-- sandbox, so no index.
ALTER TABLE agent_event_clocks ADD COLUMN swept_ts bigint CHECK (swept_ts >= 0);

-- +goose Down
ALTER TABLE agent_event_clocks DROP COLUMN swept_ts;
