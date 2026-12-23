-- +goose Up
-- Phase 4: the chunk collector proves deletions. A round is recorded, and only
-- a round that ended without an error proves anything; the chunks a batch
-- deletes are named in an epoch before the first object goes, so that every
-- node can drop its cached copies (DropChunks); a snapshot can be deleted on
-- its own (DELETE /snapshots/{id} and DELETE /sandboxes/{id}/snapshots).

-- snapshots.deleted_at: the owner deleted this generation. It is hidden at
-- once from every list, restore and fork; the collector deletes its data once
-- nothing reads it. Rows are never deleted (the collector only sets
-- purged_at), so references to them (good_generation_id) stay valid.
ALTER TABLE snapshots
    ADD COLUMN deleted_at            timestamptz,
    ADD COLUMN deletion_operation_id text REFERENCES deletion_operations (id),
    ADD CONSTRAINT snapshots_deleted_operation_ck
        CHECK ((deleted_at IS NULL) = (deletion_operation_id IS NULL));
CREATE INDEX snapshots_deleted_idx ON snapshots (chain_id, generation) WHERE deleted_at IS NOT NULL;

-- gc_rounds: one row per collector round. started_at is database time;
-- grace_cut is the collector's own clock minus its grace: every object older
-- than it was a candidate. Only status 'completed' (every listing ran to its
-- end and every batch was swept) proves anything; 'skipped' (another sweep
-- held the fence), 'failed' and 'abandoned' (a round whose process died) do
-- not. error_kind holds fixed words only.
CREATE TABLE gc_rounds (
    id         bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    holder     text        NOT NULL,
    status     text        NOT NULL DEFAULT 'running'
        CHECK (status IN ('running', 'completed', 'failed', 'skipped', 'abandoned')),
    started_at timestamptz NOT NULL DEFAULT now(),
    grace_cut  timestamptz NOT NULL,
    ended_at   timestamptz,
    last_epoch bigint      CHECK (last_epoch >= 0),
    summary    jsonb       CHECK (summary IS NULL OR jsonb_typeof(summary) = 'object'),
    error_kind text
        CHECK (error_kind IN ('list', 'read', 'delete', 'database', 'pending_timeout', 'cancelled')),
    CHECK ((status = 'running') = (ended_at IS NULL)),
    CHECK (status <> 'completed' OR last_epoch IS NOT NULL),
    CHECK ((status = 'failed') = (error_kind IS NOT NULL))
);
CREATE INDEX gc_rounds_completed_idx ON gc_rounds (started_at) WHERE status = 'completed';
CREATE INDEX gc_rounds_running_idx ON gc_rounds (started_at) WHERE status = 'running';

-- gc_epochs: the hashes of the chunks one fenced batch deletes, committed
-- before the batch deletes its first object. Epochs are numbered 1, 2, 3, ...
-- (gc_state.last_epoch) and never reused. A row is kept until every node that
-- is not forgotten reports it, or 7 days; a node behind a missing row is told
-- to drop its whole cache.
CREATE TABLE gc_epochs (
    epoch      bigint      PRIMARY KEY CHECK (epoch > 0),
    round_id   bigint      NOT NULL REFERENCES gc_rounds (id),
    hashes     bytea[]     NOT NULL CHECK (cardinality(hashes) BETWEEN 1 AND 65536),
    created_at timestamptz NOT NULL DEFAULT now()
);

-- gc_generation_sweeps: what a round found in the manifest of a deleted
-- generation (or one of a deleted sandbox) before it deleted that manifest,
-- as counts: the chunks it named, those kept because a live manifest names
-- them too (a fork, a saved snapshot, a newer generation) and those kept
-- because they were written after the round's grace cut.
CREATE TABLE gc_generation_sweeps (
    generation_id uuid        PRIMARY KEY REFERENCES snapshots (id),
    round_id      bigint      NOT NULL REFERENCES gc_rounds (id),
    chunks        bigint      NOT NULL CHECK (chunks >= 0),
    chunks_shared bigint      NOT NULL CHECK (chunks_shared >= 0),
    chunks_young  bigint      NOT NULL CHECK (chunks_young >= 0),
    swept_at      timestamptz NOT NULL DEFAULT now()
);

-- gc_state.last_epoch: the last epoch issued. grace_seconds and
-- interval_seconds: what the collector of the lifecycle role runs with,
-- written at its start, so that an accepting role can say when a deletion is
-- expected to end.
ALTER TABLE gc_state
    ADD COLUMN last_epoch       bigint  NOT NULL DEFAULT 0 CHECK (last_epoch >= 0),
    ADD COLUMN grace_seconds    integer CHECK (grace_seconds >= 0),
    ADD COLUMN interval_seconds integer CHECK (interval_seconds > 0);

-- nodes.cache_epoch: the last DropChunks epoch the node completed, as it
-- reported it (Info when it links, then each DropChunks answer).
ALTER TABLE nodes
    ADD COLUMN cache_epoch    bigint NOT NULL DEFAULT 0 CHECK (cache_epoch >= 0),
    ADD COLUMN cache_epoch_at timestamptz;

-- A sandbox deletion still open goes on with the collector's steps too.
-- Completed ones stay as they are. The expected time uses the collector's
-- defaults (24 h grace, a round every 6 h).
INSERT INTO deletion_steps (operation_id, owner_id, step, target, expected_by)
SELECT o.id, o.owner_id, k.step, '', o.requested_at + interval '30 hours' + k.extra
FROM deletion_operations o
CROSS JOIN (VALUES ('snapshots', interval '0'), ('caches', interval '10 minutes')) AS k (step, extra)
WHERE o.kind = 'sandbox' AND o.status <> 'completed'
ON CONFLICT DO NOTHING;
UPDATE deletion_operations o SET
    expected_by = (SELECT max(GREATEST(d.expected_by, d.not_before)) FROM deletion_steps d WHERE d.operation_id = o.id),
    updated_at = now()
WHERE o.kind = 'sandbox' AND o.status <> 'completed';

-- +goose Down
-- Refuse while a deleted generation is not purged yet: the previous build
-- would list, fork and restore data its owner deleted. Everything else comes
-- back: a node behind a missing epoch drops its whole cache, the epoch
-- numbers continue above what the nodes report, the nodes report their epoch
-- again when they link, and open steps wait for a new round. The step rows
-- stay (deletion_steps' check names their kinds, and the next Down refuses
-- while any step exists).
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM snapshots WHERE deleted_at IS NOT NULL AND purged_at IS NULL) THEN
        RAISE EXCEPTION 'cannot roll back phase 4 gc proof: deleted snapshots are not purged yet';
    END IF;
END $$;
-- +goose StatementEnd

ALTER TABLE nodes
    DROP COLUMN cache_epoch_at,
    DROP COLUMN cache_epoch;
ALTER TABLE gc_state
    DROP COLUMN interval_seconds,
    DROP COLUMN grace_seconds,
    DROP COLUMN last_epoch;
DROP TABLE gc_generation_sweeps;
DROP TABLE gc_epochs;
DROP TABLE gc_rounds;
DROP INDEX snapshots_deleted_idx;
ALTER TABLE snapshots
    DROP CONSTRAINT snapshots_deleted_operation_ck,
    DROP COLUMN deletion_operation_id,
    DROP COLUMN deleted_at;
