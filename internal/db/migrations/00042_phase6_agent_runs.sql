-- +goose Up
-- Phase 6 agents: what the control plane keeps of the agent server that runs
-- inside each sandbox (its runner row), the conversations and prompt runs it
-- works on, and the commands the server must deliver to it. Every row has an
-- owner (account id). Conversation and prompt ids are lowercase hyphenated
-- UUIDs (prompt ids UUIDv7). The sandbox's own processes write some of this
-- (see agent_events), so the state machines are enforced in the code and the
-- CHECKs here are the second line.

-- One row per sandbox whose agent server said hello. token_sealed is the
-- runner bearer token, sealed with the install data key (AAD: owner, sandbox
-- and the field name agent_runner_token); nothing else holds it. acked_seq is
-- the highest outbox seq applied and survives the agent server's restarts (its
-- outbox does). Writers of agent state take this row first, so that they cannot
-- deadlock one another.
CREATE TABLE agent_runners (
    sandbox_id    text PRIMARY KEY REFERENCES sandboxes (id),
    owner_id      uuid NOT NULL REFERENCES accounts (id),
    boot_id       text NOT NULL CHECK (boot_id ~ '^[A-Za-z0-9_.:-]{1,128}$'),
    version       text NOT NULL DEFAULT '',
    port          integer NOT NULL CHECK (port BETWEEN 1 AND 65535),
    -- nonce (12 bytes) plus tag (16 bytes) plus a token of at least 32 bytes
    token_sealed  bytea NOT NULL CHECK (octet_length(token_sealed) >= 60),
    acked_seq     bigint NOT NULL DEFAULT 0 CHECK (acked_seq >= 0),
    -- the newest outbox seq the last hello stated (outbox.lastSeq): items of
    -- the boots before it may still arrive up to this seq
    outbox_last_seq bigint NOT NULL DEFAULT 0 CHECK (outbox_last_seq >= 0),
    -- [{provider, installed, version, localLogin}] as the last hello stated
    harnesses     jsonb NOT NULL DEFAULT '[]'::jsonb CHECK (jsonb_typeof(harnesses) = 'array'),
    hello_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX agent_runners_owner_idx ON agent_runners (owner_id);

-- Conversations of a sandbox. The id is the agent server's own, so the same id
-- may exist in a sandbox and in a copy of it: the key is (sandbox, id).
CREATE TABLE agent_conversations (
    sandbox_id          text NOT NULL REFERENCES sandboxes (id),
    id                  text NOT NULL CHECK (id ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'),
    owner_id            uuid NOT NULL REFERENCES accounts (id),
    created_at          timestamptz NOT NULL DEFAULT now(),
    last_prompt_at      timestamptz,
    prompts             integer NOT NULL DEFAULT 0 CHECK (prompts >= 0),
    last_harness        text NOT NULL DEFAULT '' CHECK (last_harness ~ '^([a-z][a-z0-9-]{0,31})?$'),
    last_model          text NOT NULL DEFAULT '' CHECK (octet_length(last_model) <= 256),
    last_prompt_preview text NOT NULL DEFAULT '' CHECK (char_length(last_prompt_preview) <= 80),
    PRIMARY KEY (sandbox_id, id)
);
CREATE INDEX agent_conversations_owner_idx ON agent_conversations (owner_id);
CREATE INDEX agent_conversations_recent_idx
    ON agent_conversations (sandbox_id, last_prompt_at DESC NULLS LAST, created_at DESC, id DESC);

-- Prompt runs. conversation_id has no foreign key on purpose: a prompt to a
-- conversation a copied sandbox has not reported yet is accepted and checked
-- at delivery. status sending is allowed and never written. prompt is stored
-- like command text in command records. boot_id is the agent server boot the
-- prompt was delivered in or went running in; empty until then. restart_seq is
-- set on a run a restart of the agent server interrupted: the outbox seq up to
-- which items of the old boot may still arrive and correct it to its true end;
-- cleared by that correction.
CREATE TABLE prompt_runs (
    id               text PRIMARY KEY CHECK (id ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'),
    owner_id         uuid NOT NULL REFERENCES accounts (id),
    sandbox_id       text NOT NULL REFERENCES sandboxes (id),
    conversation_id  text NOT NULL CHECK (conversation_id ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'),
    status           text NOT NULL CHECK (status IN ('sending', 'queued', 'running', 'finished', 'failed', 'interrupted')),
    prompt           text NOT NULL CHECK (octet_length(prompt) BETWEEN 1 AND 262144),
    provider         text NOT NULL CHECK (provider ~ '^[a-z][a-z0-9-]{0,31}$'),
    model            text NOT NULL DEFAULT '' CHECK (octet_length(model) <= 256),
    reasoning_effort text NOT NULL DEFAULT '' CHECK (octet_length(reasoning_effort) <= 128),
    speed            text NOT NULL DEFAULT '' CHECK (speed IN ('', 'standard', 'fast', 'ultrafast')),
    error            text NOT NULL DEFAULT '' CHECK (octet_length(error) <= 8192),
    created_at       timestamptz NOT NULL DEFAULT now(),
    started_at       timestamptz,
    ended_at         timestamptz,
    boot_id          text NOT NULL DEFAULT '' CHECK (boot_id ~ '^[A-Za-z0-9_.:-]{0,128}$'),
    restart_seq      bigint CHECK (restart_seq >= 0)
);
CREATE INDEX prompt_runs_sandbox_idx ON prompt_runs (sandbox_id, created_at DESC, id DESC);
CREATE INDEX prompt_runs_owner_idx ON prompt_runs (owner_id, created_at DESC);
CREATE INDEX prompt_runs_active_idx ON prompt_runs (sandbox_id, conversation_id)
    WHERE status IN ('sending', 'queued', 'running');

-- Commands the server delivers to the agent server of a sandbox, in seq order.
-- id is the idempotency key the agent server sees: the prompt id of a prompt,
-- the steer id of a steer, a UUIDv7 for the others. payload is the agentwire
-- Command as JSON (a prompt's text is in it: it holds no credential). state:
-- pending (not delivered), delivered (the agent server answered), done, failed.
-- answer is what the agent server answered to a steer or an interrupt.
CREATE TABLE agent_commands (
    sandbox_id        text NOT NULL REFERENCES sandboxes (id),
    id                text NOT NULL CHECK (id ~ '^[A-Za-z0-9_.:-]{1,128}$'),
    seq               bigint GENERATED ALWAYS AS IDENTITY,
    owner_id          uuid NOT NULL REFERENCES accounts (id),
    kind              text NOT NULL CHECK (kind IN ('prompt', 'steer', 'interrupt', 'install')),
    payload           jsonb NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
    state             text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'delivered', 'done', 'failed')),
    attempts          integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at   timestamptz NOT NULL DEFAULT now(),
    delivered_boot_id text CHECK (delivered_boot_id ~ '^[A-Za-z0-9_.:-]{1,128}$'),
    answer            jsonb,
    error             text NOT NULL DEFAULT '' CHECK (octet_length(error) <= 8192),
    created_at        timestamptz NOT NULL DEFAULT now(),
    updated_at        timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (sandbox_id, id)
);
CREATE UNIQUE INDEX agent_commands_seq_idx ON agent_commands (seq);
CREATE INDEX agent_commands_pending_idx ON agent_commands (sandbox_id, seq) WHERE state = 'pending';
CREATE INDEX agent_commands_due_idx ON agent_commands (next_attempt_at) WHERE state = 'pending';
CREATE INDEX agent_commands_delivered_idx ON agent_commands (sandbox_id) WHERE state = 'delivered';
CREATE INDEX agent_commands_owner_idx ON agent_commands (owner_id);

-- +goose Down
DROP TABLE agent_commands;
DROP TABLE prompt_runs;
DROP TABLE agent_conversations;
DROP TABLE agent_runners;
