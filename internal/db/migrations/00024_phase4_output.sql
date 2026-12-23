-- +goose Up
-- Phase 4 command output: every kind of command gets a durable record, and the
-- bytes a node journals are moved into immutable segments indexed here
-- (inline in Postgres when small, an object otherwise). The collector in the
-- logs role writes them; the history API reads them.

-- command_records: sync, stream and process commands next to detached ones.
-- Only detached commands are addressed by a process id; the others are
-- addressed by their command id. UNIQUE (sandbox_id, process_id) from 00005
-- already is "unique per sandbox where set", since NULLs never collide.
ALTER TABLE command_records DROP CONSTRAINT command_records_mode_check;
ALTER TABLE command_records ADD CONSTRAINT command_records_mode_check
    CHECK (mode IN ('sync', 'stream', 'detached', 'process'));
ALTER TABLE command_records ALTER COLUMN process_id DROP NOT NULL;
ALTER TABLE command_records ADD CONSTRAINT command_records_detached_process_id_check
    CHECK (mode <> 'detached' OR process_id IS NOT NULL);

-- captured: the node journals this command's output, so segments may follow.
-- node_status: the node's exact CommandStatus (NULL until the node reported
-- the end), kept apart from status so the mapping to the API can change.
-- stored_*: how many bytes of each stream the segment index holds (data and
-- gaps), the offset the next segment must start at. output_complete_at: the
-- index holds every byte up to the totals the node reported, or the rest was
-- given up (a gap with reason lost). node_id: the node the command was started
-- on, which holds its journal even after the sandbox moved. Not a foreign
-- key: the record outlives the node.
ALTER TABLE command_records
    ADD COLUMN captured           boolean NOT NULL DEFAULT false,
    ADD COLUMN node_status        text CHECK (node_status IN ('exited', 'killed', 'stopped', 'lost')),
    ADD COLUMN stored_stdout      bigint NOT NULL DEFAULT 0 CHECK (stored_stdout >= 0),
    ADD COLUMN stored_stderr      bigint NOT NULL DEFAULT 0 CHECK (stored_stderr >= 0),
    ADD COLUMN output_complete_at timestamptz,
    ADD COLUMN node_id            text,
    ADD CONSTRAINT command_records_captured_node_check CHECK (NOT captured OR node_id IS NOT NULL);

-- A sandbox's history, newest first. created_at never changes, so a keyset
-- cursor over (created_at, id) stays stable while rows are added or observed.
CREATE INDEX command_records_history_idx
    ON command_records (owner_id, sandbox_id, created_at DESC, id DESC);
-- The retention sweep: by mode (process records live shorter) and finish time.
CREATE INDEX command_records_retention_idx
    ON command_records (mode, finished_at)
    WHERE finished_at IS NOT NULL;
-- The retention sweep's other case: a lost record has no finish time when nobody
-- knows it, so its age counts from updated_at. Rare rows, a small index.
CREATE INDEX command_records_lost_idx
    ON command_records (updated_at)
    WHERE status = 'lost' AND finished_at IS NULL;
-- The sweep for rows nobody will finish walks the open rows in id order every
-- few minutes; without this it reads the whole primary key.
CREATE INDEX command_records_open_idx
    ON command_records (id)
    WHERE status IN ('starting', 'running');
-- The sweep for output that a node will not deliver any more walks one node's
-- captured commands whose output is not complete, in id order.
CREATE INDEX command_records_undelivered_idx
    ON command_records (node_id, id)
    WHERE captured AND output_complete_at IS NULL;

-- Monitoring switch (the API still refuses the field until it is wired up).
ALTER TABLE sandboxes ADD COLUMN monitoring boolean NOT NULL DEFAULT true;

-- One row per run of bytes (or of missing bytes) of one stream of a command,
-- addressed by its start offset. Segments are immutable except that a spooled
-- one moves from Postgres to the object store (UnspoolSegment).
--
-- kind 'data' holds bytes of the outsegment format, in inline_data or in the
-- object object_key; 'gap' says [start_offset, end_offset) was not kept and
-- why: node (the node reported it), budget (hourly budget), spool (spool
-- full), lost (the collector could not recover it).
-- spooled: an object upload kept failing, so the bytes wait in Postgres until
-- a mover uploads them; only inline data can be spooled.
CREATE TABLE command_output_segments (
    owner_id      uuid NOT NULL REFERENCES accounts (id),
    sandbox_id    text NOT NULL REFERENCES sandboxes (id),
    command_id    text NOT NULL REFERENCES command_records (id),
    stream        smallint NOT NULL CHECK (stream IN (1, 2)),
    start_offset  bigint NOT NULL,
    end_offset    bigint NOT NULL,
    kind          text NOT NULL CHECK (kind IN ('data', 'gap')),
    gap_reason    text CHECK (gap_reason IN ('node', 'budget', 'spool', 'lost')),
    object_key    text,
    inline_data   bytea,
    encoded_bytes bigint NOT NULL DEFAULT 0 CHECK (encoded_bytes >= 0),
    spooled       boolean NOT NULL DEFAULT false,
    created_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (command_id, stream, start_offset),
    CHECK (start_offset >= 0 AND end_offset > start_offset),
    CHECK (
        (kind = 'gap'
            AND gap_reason IS NOT NULL
            AND object_key IS NULL AND inline_data IS NULL
            AND encoded_bytes = 0 AND NOT spooled)
        OR
        (kind = 'data'
            AND gap_reason IS NULL
            AND (object_key IS NULL) <> (inline_data IS NULL)
            AND encoded_bytes > 0)
    ),
    CHECK (inline_data IS NULL OR encoded_bytes = octet_length(inline_data)),
    CHECK (NOT spooled OR inline_data IS NOT NULL)
);
-- The segments of one sandbox (deletion and its proof).
CREATE INDEX command_output_segments_sandbox_idx
    ON command_output_segments (sandbox_id);
-- Spooled segments, oldest first (the mover).
CREATE INDEX command_output_segments_spooled_idx
    ON command_output_segments (created_at, command_id, stream, start_offset)
    WHERE spooled;

-- Encoded bytes of data segments charged to an account in one hour (database
-- time, truncated to the hour). Gaps cost nothing.
CREATE TABLE output_usage (
    owner_id      uuid NOT NULL REFERENCES accounts (id),
    hour          timestamptz NOT NULL,
    encoded_bytes bigint NOT NULL DEFAULT 0 CHECK (encoded_bytes >= 0),
    PRIMARY KEY (owner_id, hour)
);

-- Encoded bytes an account currently holds as spooled segments. The triggers
-- below keep it equal to the sum over its spooled segments when a segment is
-- deleted or leaves the spool; AppendSegment charges it when one arrives.
CREATE TABLE output_spool (
    owner_id      uuid PRIMARY KEY REFERENCES accounts (id),
    encoded_bytes bigint NOT NULL DEFAULT 0 CHECK (encoded_bytes >= 0)
);

-- +goose StatementBegin
CREATE FUNCTION output_spool_release() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.spooled AND (TG_OP = 'DELETE' OR NOT NEW.spooled) THEN
        UPDATE output_spool
           SET encoded_bytes = GREATEST(encoded_bytes - OLD.encoded_bytes, 0)
         WHERE owner_id = OLD.owner_id;
    END IF;
    RETURN NULL;
END
$$;
-- +goose StatementEnd

CREATE TRIGGER command_output_segments_spool_delete
    AFTER DELETE ON command_output_segments
    FOR EACH ROW EXECUTE FUNCTION output_spool_release();
CREATE TRIGGER command_output_segments_spool_update
    AFTER UPDATE OF spooled ON command_output_segments
    FOR EACH ROW EXECUTE FUNCTION output_spool_release();

-- The lease of the collector that follows one node's CollectOutput stream.
-- The row stays after the lease ends, so the time of the last lease is known;
-- all times are database time.
CREATE TABLE node_collectors (
    node_id    text PRIMARY KEY REFERENCES nodes (id) ON DELETE CASCADE,
    holder     text NOT NULL,
    token      uuid NOT NULL,
    expires_at timestamptz NOT NULL
);

-- When the node's reported features last gained command_output (NULL while it
-- has not): the clock for "no collector lease for too long" on a node that
-- never had one. command_output_until is the opposite: since when the node has
-- been without command_output, and NULL only while it has it. A node without it
-- can't deliver what it journaled before. A trigger keeps both so the writers
-- of nodes.features need not know about them.
ALTER TABLE nodes
    ADD COLUMN command_output_since timestamptz,
    ADD COLUMN command_output_until timestamptz;
UPDATE nodes SET command_output_since = now() WHERE 'command_output' = ANY (features);
UPDATE nodes SET command_output_until = now() WHERE NOT ('command_output' = ANY (features));

-- +goose StatementBegin
CREATE FUNCTION nodes_command_output_since() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NOT ('command_output' = ANY (NEW.features)) THEN
        NEW.command_output_since := NULL;
        IF TG_OP = 'INSERT' THEN
            NEW.command_output_until := now();
        ELSE -- NULL until now: it had the feature
            NEW.command_output_until := COALESCE(OLD.command_output_until, now());
        END IF;
        RETURN NEW;
    END IF;
    NEW.command_output_until := NULL;
    IF TG_OP = 'INSERT' THEN
        NEW.command_output_since := now();
    ELSIF 'command_output' = ANY (OLD.features) THEN
        NEW.command_output_since := OLD.command_output_since;
    ELSE
        NEW.command_output_since := now();
    END IF;
    RETURN NEW;
END
$$;
-- +goose StatementEnd

CREATE TRIGGER nodes_command_output_since
    BEFORE INSERT OR UPDATE OF features ON nodes
    FOR EACH ROW EXECUTE FUNCTION nodes_command_output_since();

-- +goose Down
-- Refuse while rows exist that the Phase 1 schema cannot hold: records of
-- other modes or without a process id, any stored output, or a sandbox that
-- turned monitoring off.
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM command_records
               WHERE mode <> 'detached' OR process_id IS NULL) THEN
        RAISE EXCEPTION 'cannot roll back phase 4 output: command records of other modes exist';
    END IF;
    IF EXISTS (SELECT 1 FROM command_output_segments) THEN
        RAISE EXCEPTION 'cannot roll back phase 4 output: stored command output exists';
    END IF;
    IF EXISTS (SELECT 1 FROM sandboxes WHERE NOT monitoring) THEN
        RAISE EXCEPTION 'cannot roll back phase 4 output: a sandbox has monitoring off';
    END IF;
END $$;
-- +goose StatementEnd

DROP TRIGGER nodes_command_output_since ON nodes;
DROP FUNCTION nodes_command_output_since();
ALTER TABLE nodes
    DROP COLUMN command_output_until,
    DROP COLUMN command_output_since;

DROP TABLE node_collectors;
DROP TABLE output_spool;
DROP TABLE output_usage;
DROP TABLE command_output_segments;
DROP FUNCTION output_spool_release();

ALTER TABLE sandboxes DROP COLUMN monitoring;

DROP INDEX command_records_undelivered_idx;
DROP INDEX command_records_open_idx;
DROP INDEX command_records_lost_idx;
DROP INDEX command_records_retention_idx;
DROP INDEX command_records_history_idx;
ALTER TABLE command_records
    DROP CONSTRAINT command_records_captured_node_check,
    DROP COLUMN node_id,
    DROP COLUMN output_complete_at,
    DROP COLUMN stored_stderr,
    DROP COLUMN stored_stdout,
    DROP COLUMN node_status,
    DROP COLUMN captured;
ALTER TABLE command_records DROP CONSTRAINT command_records_detached_process_id_check;
ALTER TABLE command_records ALTER COLUMN process_id SET NOT NULL;
ALTER TABLE command_records DROP CONSTRAINT command_records_mode_check;
ALTER TABLE command_records ADD CONSTRAINT command_records_mode_check CHECK (mode = 'detached');
