-- +goose Up
-- Phase 6 warm pool with harnesses (internal/warmpool, -pool.agents): the set
-- of agent harnesses installed in a pool VM before it became ready, as the
-- canonical provider names sorted and joined by commas ('' for none). A take
-- only hands out a VM whose set equals the server's current one, and a ready
-- VM with another set is replaced like a stale one, so a changed setting never
-- hands out a VM with the old set. Rows from before the column hold none.
ALTER TABLE pool_vms ADD COLUMN agents text NOT NULL DEFAULT '';

-- +goose Down
ALTER TABLE pool_vms DROP COLUMN agents;
