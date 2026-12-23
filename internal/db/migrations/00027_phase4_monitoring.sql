-- +goose Up
-- Phase 4 monitoring: the last process sample of each sandbox, the claim that
-- keeps two servers from polling one node in the same round, the trigger that
-- removes what a sandbox without monitoring must not keep, and the setting in the
-- copies of a sandbox.

-- snapshots and saved_snapshots: the monitoring setting the sandbox had when the
-- copy was accepted, next to the facts about its disk (00026). A sandbox made
-- from the copy by the same account takes it, unless its create says otherwise;
-- one of another account (a share code) does not, and is not told. The rows that
-- exist are true: nothing could be switched off before this migration.
ALTER TABLE snapshots ADD COLUMN monitoring boolean NOT NULL DEFAULT true;
ALTER TABLE saved_snapshots ADD COLUMN monitoring boolean NOT NULL DEFAULT true;

-- process_samples: one row per sandbox, the last sample a node reported for it
-- (every 30 s while the VM runs), kept for 7 days. Everything in a row comes
-- from inside a VM, which is not trusted: the checks bound it, and the poller
-- cleans it before it gets here. The processes hold the 12 busiest, each as
-- {pid, cpu, mem, cmd}: cmd is a command line cut at 120 characters and can
-- hold a secret, so nothing but the API answer reads it.
--
-- sampled_at is the node's clock. node_id names the node that answered; a
-- sample of another node replaces this one at once (clocks differ after a move),
-- one of the same node only when it is newer, or when this one was stored 90 s
-- ago or longer (stored_at, the database's clock): then the node's clock was set
-- back. node_id has no foreign key: a forgotten node must not take the last
-- sample of a stopped sandbox with it.
-- The doubles are finite and not negative: a NaN is larger than every number in
-- PostgreSQL, so the upper bounds refuse it too.
CREATE TABLE process_samples (
    sandbox_id          text PRIMARY KEY REFERENCES sandboxes (id),
    owner_id            uuid NOT NULL REFERENCES accounts (id),
    node_id             text NOT NULL,
    sampled_at          timestamptz NOT NULL,
    processes_total     integer NOT NULL CHECK (processes_total BETWEEN 0 AND 4194304),
    processes           jsonb NOT NULL DEFAULT '[]'
        CHECK (jsonb_typeof(processes) = 'array' AND jsonb_array_length(processes) <= 12),
    vcpus               integer NOT NULL CHECK (vcpus BETWEEN 0 AND 4096),
    cpu_percent         double precision NOT NULL CHECK (cpu_percent >= 0 AND cpu_percent <= 409600),
    memory_used_bytes   bigint NOT NULL CHECK (memory_used_bytes >= 0),
    memory_total_bytes  bigint NOT NULL CHECK (memory_total_bytes >= 0),
    disk_used_bytes     bigint NOT NULL CHECK (disk_used_bytes >= 0),
    disk_total_bytes    bigint NOT NULL CHECK (disk_total_bytes >= 0),
    io_pressure_percent double precision NOT NULL CHECK (io_pressure_percent >= 0 AND io_pressure_percent <= 100),
    stored_at           timestamptz NOT NULL DEFAULT now()
);
-- The expiry (oldest first).
CREATE INDEX process_samples_sampled_idx ON process_samples (sampled_at);

-- node_process_polls: the round of each node's poll, in database time. A server
-- polls a node only after it moved claimed_at forward past the interval itself,
-- so of several servers one polls a round. The row stays when the node is
-- unreachable: a claim that is taken and then fails costs that node one round.
CREATE TABLE node_process_polls (
    node_id    text PRIMARY KEY REFERENCES nodes (id) ON DELETE CASCADE,
    claimed_at timestamptz NOT NULL
);

-- A sandbox without monitoring keeps no command text and no history, and its
-- detached rows (kept only to answer by process id while it runs) go when it
-- stops. Those rows are the ones the node did not capture. This is a trigger
-- and not code in the stop path because a sandbox becomes archived in five
-- places (the stop, two node-loss paths, a resume that moved elsewhere and a
-- failed resume), and more later; the state error and a deletion count too,
-- because nothing is kept after them either. Not at archiving: a status by
-- process id still works until the stop is complete. Every writer of
-- sandboxes locks the row before the command rows, so the trigger adds no lock
-- order. The delete finds the rows by the index of (sandbox_id, process_id).
-- The process id counter stays, so an id is never handed out twice.
-- +goose StatementBegin
CREATE FUNCTION bbraft_drop_unmonitored_commands() RETURNS trigger AS $$
BEGIN
    DELETE FROM command_records WHERE sandbox_id = NEW.id AND NOT captured;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

CREATE TRIGGER sandboxes_drop_unmonitored_commands
    AFTER UPDATE ON sandboxes
    FOR EACH ROW
    WHEN (NOT NEW.monitoring
        AND ((OLD.state IS DISTINCT FROM NEW.state AND NEW.state IN ('archived', 'error'))
            OR (OLD.deleted_at IS NULL AND NEW.deleted_at IS NOT NULL)))
    EXECUTE FUNCTION bbraft_drop_unmonitored_commands();

-- +goose Down
-- Allowed without a refusal: a sample is replaced every 30 s while its VM runs
-- and expires after 7 days, so the table is a cache that rebuilds itself (the
-- one loss is the last sample of a sandbox that is stopped, at most 7 days
-- old). The claims hold nothing. The command rows the trigger removed are not
-- restored, and none was kept on purpose. The copies lose the setting; the
-- sandboxes keep theirs (00024, whose Down refuses while one has it off).
DROP TRIGGER sandboxes_drop_unmonitored_commands ON sandboxes;
DROP FUNCTION bbraft_drop_unmonitored_commands();
DROP TABLE node_process_polls;
DROP TABLE process_samples;
ALTER TABLE saved_snapshots DROP COLUMN monitoring;
ALTER TABLE snapshots DROP COLUMN monitoring;
