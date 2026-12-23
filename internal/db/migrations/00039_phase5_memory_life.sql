-- +goose Up
-- Phase 5 memory life cycle: the deletion of a sandbox erases its memory
-- snapshot's key first (docs/data-retention.md), as its own step. A step of
-- kind memory proves that no snapshot row of the sandbox is left.
ALTER TABLE deletion_steps DROP CONSTRAINT deletion_steps_step_check;
ALTER TABLE deletion_steps ADD CONSTRAINT deletion_steps_step_check
    CHECK (step IN ('node', 'memory', 'output', 'records', 'sink', 'snapshots', 'caches'));

-- When the last resume that restored memory happened (restored_from is
-- 'memory' or 'disk'; the time is of whichever it was). The command sweep uses
-- it: commands that were suspended live on after a memory resume.
ALTER TABLE sandboxes ADD COLUMN memory_restored_at timestamptz;
-- When the suspend whose memory that resume restored was accepted (the
-- consumed row's created_at). Set only when memory was restored.
ALTER TABLE sandboxes ADD COLUMN memory_suspended_at timestamptz;

-- A sandbox deletion still open, whose sandbox holds a snapshot row, goes on
-- under the new rules: it gets the step too, due at once.
INSERT INTO deletion_steps (operation_id, owner_id, step, target, expected_by)
SELECT o.id, o.owner_id, 'memory', '', o.requested_at
FROM deletion_operations o
WHERE o.kind = 'sandbox' AND o.status <> 'completed'
  AND EXISTS (SELECT 1 FROM memory_snapshots m WHERE m.sandbox_id = o.target_id)
ON CONFLICT DO NOTHING;

-- +goose Down
-- Refuse while a memory step exists: the previous build does not know the
-- step and would complete a deletion without proving the key is gone.
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM deletion_steps WHERE step = 'memory') THEN
        RAISE EXCEPTION 'cannot roll back the memory deletion step: deletion steps exist of kind memory';
    END IF;
END $$;
-- +goose StatementEnd

ALTER TABLE sandboxes DROP COLUMN memory_suspended_at;
ALTER TABLE sandboxes DROP COLUMN memory_restored_at;
ALTER TABLE deletion_steps DROP CONSTRAINT deletion_steps_step_check;
ALTER TABLE deletion_steps ADD CONSTRAINT deletion_steps_step_check
    CHECK (step IN ('node', 'output', 'records', 'sink', 'snapshots', 'caches'));
