-- +goose Up
-- Phase 6 agent re-delivery (internal/db/agent_redeliver.go): a prompt an
-- earlier boot of the agent server took but never started is held until that
-- boot's outbox is applied, then sent to the new boot. held_at is when the
-- latest new-boot hello held it (the hold's clock: a later new-boot hello
-- restarts it); NULL when the command is not held. Nothing else writes it, so
-- a retry's updated_at does not move the clock. held_seq is the old boot's
-- last outbox seq as that hello stated it: the prompt waits until the runner's
-- acked_seq reaches it (a later same-boot hello does not move it).
ALTER TABLE agent_commands ADD COLUMN held_at timestamptz;
ALTER TABLE agent_commands ADD COLUMN held_seq bigint CHECK (held_seq >= 0);
ALTER TABLE agent_commands ADD CONSTRAINT agent_commands_held_pair CHECK ((held_at IS NULL) = (held_seq IS NULL));
CREATE INDEX agent_commands_held_idx ON agent_commands (sandbox_id) WHERE held_at IS NOT NULL;

-- +goose Down
DROP INDEX agent_commands_held_idx;
ALTER TABLE agent_commands DROP CONSTRAINT agent_commands_held_pair;
ALTER TABLE agent_commands DROP COLUMN held_seq;
ALTER TABLE agent_commands DROP COLUMN held_at;
