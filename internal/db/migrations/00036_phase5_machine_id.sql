-- +goose Up
-- Phase 5 machine id: the id a guest reports as /etc/machine-id, chosen by the
-- server once per sandbox when its row is made (16 random bytes, lowercase
-- hex, never all zeros, never derived from the sandbox id) and sent on every
-- CreateVM of the row, so a resume, a restore or a move keeps it.
-- NULL: a sandbox from before Phase 5, which keeps the machine id and the
-- hostname its disk already has.
ALTER TABLE sandboxes ADD COLUMN machine_id text
    CHECK (machine_id ~ '^[0-9a-f]{32}$' AND machine_id <> repeat('0', 32));

-- +goose Down
ALTER TABLE sandboxes DROP COLUMN machine_id;
