-- +goose Up
-- Phase 7: what one person made, in every wallet. Turning zero data retention on,
-- its count of what it would delete and an environment upgrade look sandboxes and
-- saved snapshots up by created_by alone, which the (owner_id, created_by) index
-- of 00072 cannot serve.
CREATE INDEX sandboxes_created_by_idx ON sandboxes (created_by) WHERE deleted_at IS NULL;
CREATE INDEX saved_snapshots_created_by_idx ON saved_snapshots (created_by) WHERE deleted_at IS NULL;

-- +goose Down
DROP INDEX saved_snapshots_created_by_idx;
DROP INDEX sandboxes_created_by_idx;
