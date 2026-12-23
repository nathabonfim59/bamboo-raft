-- +goose Up
-- Phase 4 deletion that can be proven: an accepted deletion is a list of
-- steps, each done only with evidence, and the operation completes when every
-- step is done. The reservation is returned on its own, as soon as the
-- sandbox's own node proved its erase.

-- sandbox_placements: every node that ever held something of a sandbox (its
-- VM, its disk, a journal of its commands, a quarantined copy). The node step
-- of a deletion asks each of them. node_id has no foreign key: a forgotten node
-- keeps its rows. Written by the triggers below, so that no writer of
-- node_id or disk_node_id can forget it.
CREATE TABLE sandbox_placements (
    sandbox_id text        NOT NULL REFERENCES sandboxes (id),
    owner_id   uuid        NOT NULL REFERENCES accounts (id),
    node_id    text        NOT NULL,
    first_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (sandbox_id, node_id)
);
CREATE INDEX sandbox_placements_node_idx ON sandbox_placements (node_id);

-- What the database knows of earlier placements. It is incomplete: a sandbox
-- that moved and whose old node left no row is not in it.
INSERT INTO sandbox_placements (sandbox_id, owner_id, node_id)
SELECT s.id, s.owner_id, n.node_id
FROM sandboxes s CROSS JOIN LATERAL (VALUES (s.node_id), (s.disk_node_id)) AS n (node_id)
WHERE n.node_id IS NOT NULL
UNION
SELECT g.sandbox_id, g.owner_id, g.node_id FROM snapshots g
UNION
SELECT e.sandbox_id, s.owner_id, e.node_id FROM vm_evictions e JOIN sandboxes s ON s.id = e.sandbox_id
UNION
SELECT c.sandbox_id, c.owner_id, c.node_id FROM command_records c WHERE c.node_id IS NOT NULL
UNION
SELECT o.sandbox_id, o.owner_id, o.node_id FROM stop_operations o WHERE o.node_id IS NOT NULL
UNION
SELECT v.sandbox_id, v.owner_id, v.node_id FROM saved_snapshots v WHERE v.node_id IS NOT NULL
ON CONFLICT DO NOTHING;

-- placements_complete: false for every sandbox that exists now, whose
-- placements may be missing; the node step of its deletion asks every
-- registered node. Every sandbox created from now on has all of them.
ALTER TABLE sandboxes ADD COLUMN placements_complete boolean NOT NULL DEFAULT false;
ALTER TABLE sandboxes ALTER COLUMN placements_complete SET DEFAULT true;

-- The triggers take no row lock: an insert that meets the same key from a
-- concurrent writer waits for it on the primary key only, and the writers of
-- one sandbox already hold its row.
-- +goose StatementBegin
CREATE FUNCTION bbraft_sandbox_placement() RETURNS trigger AS $$
BEGIN
    INSERT INTO sandbox_placements (sandbox_id, owner_id, node_id)
    SELECT NEW.id, NEW.owner_id, n.node_id
    FROM (VALUES (NEW.node_id), (NEW.disk_node_id)) AS n (node_id)
    WHERE n.node_id IS NOT NULL
    ON CONFLICT DO NOTHING;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

CREATE TRIGGER sandboxes_placement
    AFTER INSERT OR UPDATE OF node_id, disk_node_id ON sandboxes
    FOR EACH ROW
    WHEN (NEW.node_id IS NOT NULL OR NEW.disk_node_id IS NOT NULL)
    EXECUTE FUNCTION bbraft_sandbox_placement();

-- +goose StatementBegin
CREATE FUNCTION bbraft_eviction_placement() RETURNS trigger AS $$
BEGIN
    INSERT INTO sandbox_placements (sandbox_id, owner_id, node_id)
    SELECT s.id, s.owner_id, NEW.node_id FROM sandboxes s WHERE s.id = NEW.sandbox_id
    ON CONFLICT DO NOTHING;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

CREATE TRIGGER vm_evictions_placement
    AFTER INSERT ON vm_evictions
    FOR EACH ROW
    EXECUTE FUNCTION bbraft_eviction_placement();

-- nodes.forgotten_at: the operator declared the node destroyed (bbraft-server
-- node forget). It never links again, and the node steps that wait for it end
-- with evidence of that kind, not of an erase. nodes.linked_at: when the node
-- last opened its link; forget is refused while it is recent.
ALTER TABLE nodes
    ADD COLUMN forgotten_at timestamptz,
    ADD COLUMN linked_at    timestamptz;

-- released_at: when the deletion returned the sandbox's reservation.
ALTER TABLE deletion_operations ADD COLUMN released_at timestamptz;

-- deletion_steps: one row per step of an operation and target (the node id for
-- node and caches, '' otherwise). A pending step waits for wait: due (run it
-- now), time (not before not_before), dependency (another step or work of the
-- sandbox), offline (its node is away), upgrade (its node lacks the call),
-- failed (the last attempt failed). evidence holds counts, times and kinds,
-- never names, paths or user text, and exists exactly when the step is done.
-- A runner holds a step through lease_token until lease_expires_at; every
-- write of a runner presents its token. All times are database time.
CREATE TABLE deletion_steps (
    operation_id     text        NOT NULL REFERENCES deletion_operations (id),
    owner_id         uuid        NOT NULL REFERENCES accounts (id),
    step             text        NOT NULL
        CHECK (step IN ('node', 'output', 'records', 'sink', 'snapshots', 'caches')),
    target           text        NOT NULL DEFAULT '',
    status           text        NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'done')),
    wait             text        DEFAULT 'due'
        CHECK (wait IN ('due', 'time', 'dependency', 'offline', 'upgrade', 'failed')),
    evidence         jsonb,
    attempts         integer     NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at  timestamptz NOT NULL DEFAULT now(),
    not_before       timestamptz,
    expected_by      timestamptz,
    lease_owner      text,
    lease_token      uuid,
    lease_expires_at timestamptz,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    done_at          timestamptz,
    PRIMARY KEY (operation_id, step, target),
    CHECK ((status = 'done') = (evidence IS NOT NULL)),
    CHECK ((status = 'done') = (done_at IS NOT NULL)),
    CHECK ((status = 'done') = (wait IS NULL)),
    CHECK (evidence IS NULL OR jsonb_typeof(evidence) = 'object'),
    CHECK (status = 'pending' OR (lease_token IS NULL AND lease_owner IS NULL AND lease_expires_at IS NULL)),
    CHECK ((lease_token IS NULL) = (lease_expires_at IS NULL))
);
-- The runners' claim: pending steps by the time they are due.
CREATE INDEX deletion_steps_due_idx ON deletion_steps (next_attempt_at) WHERE status = 'pending';

-- The records step finds the deliveries of a sandbox's events by event id.
CREATE INDEX webhook_deliveries_event_idx ON webhook_deliveries (event_id);

-- Operations that are completed stay so, without steps and without evidence.
-- A sandbox deletion still open goes on under the new rules: its node step
-- asks every node of its placements and every registered node (its placements
-- are incomplete), then its output and records. 50 seconds is the collector's
-- lease TTL plus its PUT deadline (lifecycle.DeletionQuiet).
INSERT INTO deletion_steps (operation_id, owner_id, step, target, expected_by)
SELECT o.id, o.owner_id, 'node', n.node_id, o.requested_at
FROM deletion_operations o
CROSS JOIN LATERAL (
    SELECT p.node_id FROM sandbox_placements p WHERE p.sandbox_id = o.target_id
    UNION
    SELECT id FROM nodes
) AS n (node_id)
WHERE o.kind = 'sandbox' AND o.status <> 'completed';

INSERT INTO deletion_steps (operation_id, owner_id, step, target, expected_by)
SELECT o.id, o.owner_id, k.step, '', COALESCE(s.deleted_at, o.requested_at) + interval '50 seconds'
FROM deletion_operations o
LEFT JOIN sandboxes s ON s.id = o.target_id
CROSS JOIN (VALUES ('output'), ('records')) AS k (step)
WHERE o.kind = 'sandbox' AND o.status <> 'completed';

-- +goose Down
-- Refuse while there is anything the previous build cannot keep: any step (the
-- evidence of a completed deletion is the proof the API promised and nothing
-- can rebuild it; an open one would be completed without proof), or a
-- forgotten node (the previous build would take its link again).
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM deletion_steps) THEN
        RAISE EXCEPTION 'cannot roll back phase 4 deletion: deletion steps exist';
    END IF;
    IF EXISTS (SELECT 1 FROM nodes WHERE forgotten_at IS NOT NULL) THEN
        RAISE EXCEPTION 'cannot roll back phase 4 deletion: a node is forgotten';
    END IF;
END $$;
-- +goose StatementEnd

DROP INDEX webhook_deliveries_event_idx;
DROP TABLE deletion_steps;
ALTER TABLE deletion_operations DROP COLUMN released_at;
ALTER TABLE nodes
    DROP COLUMN linked_at,
    DROP COLUMN forgotten_at;
DROP TRIGGER vm_evictions_placement ON vm_evictions;
DROP FUNCTION bbraft_eviction_placement();
DROP TRIGGER sandboxes_placement ON sandboxes;
DROP FUNCTION bbraft_sandbox_placement();
ALTER TABLE sandboxes DROP COLUMN placements_complete;
DROP TABLE sandbox_placements;
