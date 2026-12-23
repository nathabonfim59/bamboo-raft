-- +goose Up
-- Phase 5: a memory snapshot's id and key go to a node at most once. The
-- stop job sets suspend_sent_at before it sends the SuspendVM that carries
-- them; a retry that finds it set asks the node first, and renews the id and
-- the key (a new row) when the VM was not stopped. A key seals one file.
-- NULL: never sent.
ALTER TABLE memory_snapshots ADD COLUMN suspend_sent_at timestamptz;

-- +goose Down
ALTER TABLE memory_snapshots DROP COLUMN suspend_sent_at;
