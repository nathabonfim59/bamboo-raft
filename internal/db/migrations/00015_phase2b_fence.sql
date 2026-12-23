-- +goose Up
-- Self-fence and lazy restore, as the node reports them in Info.
--
-- self_fence_seconds is how long the node runs VMs without a server link
-- before it stops them (0: never). lazy_restore is whether the node restores
-- manifests lazily. NULL in either means not reported: a node that predates
-- them, or one not observed since this migration. The lifecycle reaper warns
-- about nodes whose self-fence does not fit the node-loss grace.
ALTER TABLE nodes
    ADD COLUMN self_fence_seconds integer NULL,
    ADD COLUMN lazy_restore boolean NULL;

-- +goose Down
ALTER TABLE nodes
    DROP COLUMN lazy_restore,
    DROP COLUMN self_fence_seconds;
