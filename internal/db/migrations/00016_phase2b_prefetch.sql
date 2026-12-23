-- +goose Up
-- Prefetch: the order in which a lazily restored disk was read.
--
-- A read order is a bytea of packed little-endian uint32 chunk indexes (at
-- most 4096, no repeats; internal/db/prefetch.go owns the encoding). The
-- lifecycle role learns it from the node once a restore has hydrated
-- (read_order_final) and sends it as prefetch_chunks on the next restore:
--   * snapshots.read_order: learned by restores of that generation;
--   * saved_snapshots.read_order: learned by the owner's own sandboxes
--     created from that saved snapshot (a share-code deploy uses the list
--     but does not teach it);
--   * sandboxes.read_order: the latest order of the sandbox's disk lineage.
ALTER TABLE snapshots       ADD COLUMN read_order bytea;
ALTER TABLE saved_snapshots ADD COLUMN read_order bytea;
ALTER TABLE sandboxes       ADD COLUMN read_order bytea;

-- read_order_learned_at is the once-per-restore marker: every restore
-- admission resets it to NULL, learning sets it. It never bumps version.
ALTER TABLE sandboxes ADD COLUMN read_order_learned_at timestamptz;

-- Which saved snapshot row a create restored from, and the share code that
-- authorized it (NULL for the owner's own name). The first decides whose
-- list a restore uses, the second whether the restore may teach it. Neither
-- is a foreign key: a purged saved snapshot must never block anything, and
-- a dangling id only loses the list.
ALTER TABLE sandboxes ADD COLUMN from_saved_snapshot_id uuid;
ALTER TABLE sandboxes ADD COLUMN from_share_id text;

-- +goose Down
ALTER TABLE sandboxes DROP COLUMN from_share_id;
ALTER TABLE sandboxes DROP COLUMN from_saved_snapshot_id;
ALTER TABLE sandboxes DROP COLUMN read_order_learned_at;
ALTER TABLE sandboxes DROP COLUMN read_order;
ALTER TABLE saved_snapshots DROP COLUMN read_order;
ALTER TABLE snapshots DROP COLUMN read_order;
