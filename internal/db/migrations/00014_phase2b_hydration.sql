-- +goose Up
-- Lazy restore: hydration state.
--
-- hydration_pending is true from the admission of a restore from the object
-- store (create from a generation, fork, resume on another node, node-loss
-- move) until the restored disk is fully local: the READY transaction clears
-- it when the node reports the VM hydrated at READY (an eager restore), the
-- lifecycle role's hydration watcher otherwise, when the node reports it
-- later. While it is true the restored VM may still read its restore source
-- from the object store, so the chunk collector keeps that generation live.
ALTER TABLE sandboxes
    ADD COLUMN hydration_pending boolean NOT NULL DEFAULT false;

-- The hydration watcher lists the pending rows by node.
CREATE INDEX sandboxes_hydration_pending_idx
    ON sandboxes (node_id)
    WHERE hydration_pending;

-- +goose Down
DROP INDEX sandboxes_hydration_pending_idx;
ALTER TABLE sandboxes DROP COLUMN hydration_pending;
