-- +goose Up
-- Phase 4 point B of the environment upgrade: one live job per sandbox, target
-- and boot.
--
-- Before this, N concurrent requests of one account queued N jobs for every
-- running sandbox, also when the same target was queued for it already. Now an
-- accept that finds a queued or running sandbox.environment job for the same
-- (sandbox, target version, lifecycle generation) joins it instead of queueing
-- another, and jobs.waiters counts the requests that wait for the job: 1 at
-- insert, plus one for each request that joins. A request that gives up (its
-- start deadline, or its context) releases its own share; only the release of the
-- last one cancels a job no worker has begun. A request that dies never
-- releases: the job then ends at its own NotAfterMs, by the database's clock, as
-- it did before.
--
-- The generation is part of the key: a job of an earlier boot of the sandbox
-- ends as "unavailable" and must not be joined by a request that needs the
-- present boot done.
--
-- Duplicates that exist when this runs (they could only come from concurrent
-- requests of the build before) would stop the unique index, so the later ones
-- of each key are cancelled first; one that runs is kept in preference to one that
-- is queued. A cancelled one that a worker is running finishes its call and
-- writes nothing (its lease no longer names a running job); the kept one does the
-- same work, so the sandbox ends on the target all the same.
UPDATE jobs SET state = 'cancelled', updated_at = now()
WHERE id IN (
    SELECT id FROM (
        SELECT id, row_number() OVER (
                PARTITION BY sandbox_id, payload->>'Target', payload->>'Generation'
                ORDER BY (state = 'running') DESC, created_at, id) AS n
        FROM jobs
        WHERE kind = 'sandbox.environment' AND state IN ('queued', 'running')
          AND payload->>'Target' IS NOT NULL
    ) d WHERE d.n > 1);

-- A constant default: no rewrite of the table.
ALTER TABLE jobs ADD COLUMN waiters integer NOT NULL DEFAULT 1 CHECK (waiters >= 0);

CREATE UNIQUE INDEX jobs_environment_live_idx
    ON jobs (sandbox_id, (payload->>'Target'), (payload->>'Generation'))
    WHERE kind = 'sandbox.environment' AND state IN ('queued', 'running')
      AND payload->>'Target' IS NOT NULL;

-- +goose Down
-- Two requests that share a live job: the build before this one counts no
-- shares, and each of its requests would cancel the job for the other.
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM jobs
               WHERE kind = 'sandbox.environment' AND state IN ('queued', 'running') AND waiters > 1) THEN
        RAISE EXCEPTION 'cannot roll back phase 4 upgrade waiters: a live environment job is shared by several requests';
    END IF;
END
$$;
-- +goose StatementEnd

DROP INDEX jobs_environment_live_idx;
ALTER TABLE jobs DROP COLUMN waiters;
