-- +goose Up
-- Phase 6 agent events: what the agent server of a sandbox reports (prompts,
-- responses, steers), as the events API lists them. The sandbox writes them,
-- so they are display data only: nothing here is a bill, a usage figure or a
-- permission.

-- The clock of a sandbox's events: the newest ts given (milliseconds). A new
-- event gets max(now, last_event_ts + 1) while this row is locked until the
-- writer's transaction ends, so the commit order is the ts order and a reader
-- with a cursor never misses an event. The row is made on first use, by the
-- agent server's batch or by a server-written event.
CREATE TABLE agent_event_clocks (
    sandbox_id    text PRIMARY KEY REFERENCES sandboxes (id),
    owner_id      uuid NOT NULL REFERENCES accounts (id),
    last_event_ts bigint NOT NULL DEFAULT 0 CHECK (last_event_ts >= 0)
);
CREATE INDEX agent_event_clocks_owner_idx ON agent_event_clocks (owner_id);

-- One row per event id of a sandbox. The same id again replaces the event and
-- keeps its ts. ts (milliseconds since the Unix epoch) is given by the server
-- and rises strictly per sandbox, so the events API's cursor (ts, id) is exact:
-- the unique index states the rule. data is NULL when the event has none.
CREATE TABLE agent_events (
    sandbox_id      text NOT NULL REFERENCES sandboxes (id),
    id              text NOT NULL CHECK (id ~ '^[A-Za-z0-9_.:-]{1,128}$'),
    owner_id        uuid NOT NULL REFERENCES accounts (id),
    type            text NOT NULL CHECK (type IN ('prompt', 'response', 'steer', 'usage_limit', 'compaction_complete')),
    ts              bigint NOT NULL CHECK (ts >= 0),
    task_id         text NOT NULL DEFAULT '' CHECK (task_id ~ '^[A-Za-z0-9_.:-]{0,128}$'),
    conversation_id text NOT NULL DEFAULT '' CHECK (conversation_id ~ '^([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})?$'),
    data            jsonb CHECK (jsonb_typeof(data) = 'object'),
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (sandbox_id, id)
);
CREATE UNIQUE INDEX agent_events_ts_idx ON agent_events (sandbox_id, ts);
CREATE INDEX agent_events_conversation_idx ON agent_events (sandbox_id, conversation_id, ts)
    WHERE conversation_id <> '';
CREATE INDEX agent_events_owner_idx ON agent_events (owner_id);

-- The open text of a message that deltas append to. utf16_len is the length of
-- text in UTF-16 code units, the unit of a delta's offset. A reader shows this
-- text in place of the event's content while the event says it is streaming;
-- the row goes when the final event of that id arrives.
CREATE TABLE agent_texts (
    sandbox_id text NOT NULL,
    event_id   text NOT NULL,
    message_id text NOT NULL CHECK (message_id ~ '^[A-Za-z0-9_.:-]{1,128}$'),
    owner_id   uuid NOT NULL REFERENCES accounts (id),
    text       text NOT NULL DEFAULT '' CHECK (octet_length(text) <= 1048576),
    utf16_len  bigint NOT NULL DEFAULT 0 CHECK (utf16_len >= 0),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (sandbox_id, event_id, message_id),
    FOREIGN KEY (sandbox_id, event_id) REFERENCES agent_events (sandbox_id, id) ON DELETE CASCADE
);
CREATE INDEX agent_texts_owner_idx ON agent_texts (owner_id);

-- +goose Down
DROP TABLE agent_texts;
DROP TABLE agent_events;
DROP TABLE agent_event_clocks;
