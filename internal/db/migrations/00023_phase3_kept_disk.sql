-- +goose Up
-- A failed VM keeps its disk.
--
-- good_generation_id is the chain's newest completed generation from before
-- the sandbox's VM failed. The generation a stop cuts after a crash is only
-- crash-consistent, so the collector keeps this older one too until the
-- sandbox is ready again. It references snapshots (id), so code that deletes
-- snapshot rows must clear it first.
--
-- kept_disk_unsaved says that the disk kept on disk_node_id holds writes no
-- completed generation has: while it is set the sandbox only resumes on that
-- node and nothing evicts the disk.
ALTER TABLE sandboxes
    ADD COLUMN good_generation_id uuid REFERENCES snapshots (id),
    ADD COLUMN kept_disk_unsaved boolean NOT NULL DEFAULT false;

CREATE INDEX sandboxes_good_generation_idx
    ON sandboxes (good_generation_id)
    WHERE good_generation_id IS NOT NULL;

-- +goose Down
DROP INDEX sandboxes_good_generation_idx;
ALTER TABLE sandboxes
    DROP COLUMN kept_disk_unsaved,
    DROP COLUMN good_generation_id;
