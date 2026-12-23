-- +goose Up
-- Phase 6 event stream (GET /events/stream): every write of an event, a new
-- one or a replacement that changes it, takes the next revision of its
-- sandbox, given under the lock of the clock row like ts. So the commit order
-- is the rev order, and a stream that missed notifications reads every change
-- after the last rev it saw, replacements of events before its cursor included
-- (they keep their ts).
--
-- A trigger gives the revision, not the writer: a binary older than this
-- migration, still writing during a rolling deploy, inserts and replaces
-- events as before and they get revisions all the same (no collision on the
-- unique index, no write dropped). Such a binary does not notify; the streams
-- read again at every heartbeat, so its writes reach them within 15 s.
--
-- The migration runs in one transaction and holds ACCESS EXCLUSIVE on both
-- tables from the first ALTER to its end, the backfill included: event writes
-- and reads wait meanwhile. At the sizes of an install today that is a moment.
ALTER TABLE agent_event_clocks ADD COLUMN last_rev bigint NOT NULL DEFAULT 0 CHECK (last_rev >= 0);
ALTER TABLE agent_events ADD COLUMN rev bigint NOT NULL DEFAULT 0 CHECK (rev >= 0);
UPDATE agent_events e SET rev = n.rev
FROM (SELECT sandbox_id, id, row_number() OVER (PARTITION BY sandbox_id ORDER BY ts, id) AS rev
      FROM agent_events) n
WHERE e.sandbox_id = n.sandbox_id AND e.id = n.id;
-- Every sandbox with events gets a clock at its highest revision, one that
-- had no clock row included: the trigger below would otherwise start it at 1,
-- a revision a backfilled event holds.
INSERT INTO agent_event_clocks AS k (sandbox_id, owner_id, last_event_ts, last_rev)
SELECT sandbox_id, (array_agg(owner_id))[1], max(ts), max(rev)
FROM agent_events GROUP BY sandbox_id
ON CONFLICT (sandbox_id) DO UPDATE SET last_rev = GREATEST(k.last_rev, EXCLUDED.last_rev);
CREATE UNIQUE INDEX agent_events_rev_idx ON agent_events (sandbox_id, rev);

-- An insert, and an update that leaves rev alone, take the sandbox's next
-- revision. The writers hold the clock row already (they lock it before any
-- event); a write without one makes it, so a revision is always given.
-- +goose StatementBegin
CREATE FUNCTION bbraft_agent_event_rev() RETURNS trigger AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF NEW.rev <> OLD.rev THEN
            RETURN NEW;
        END IF;
    END IF;
    INSERT INTO agent_event_clocks AS k (sandbox_id, owner_id, last_rev)
    VALUES (NEW.sandbox_id, NEW.owner_id, 1)
    ON CONFLICT (sandbox_id) DO UPDATE SET last_rev = k.last_rev + 1
    RETURNING k.last_rev INTO NEW.rev;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

CREATE TRIGGER agent_events_rev
    BEFORE INSERT OR UPDATE ON agent_events
    FOR EACH ROW EXECUTE FUNCTION bbraft_agent_event_rev();

-- +goose Down
DROP TRIGGER agent_events_rev ON agent_events;
DROP FUNCTION bbraft_agent_event_rev();
DROP INDEX agent_events_rev_idx;
ALTER TABLE agent_events DROP COLUMN rev;
ALTER TABLE agent_event_clocks DROP COLUMN last_rev;
