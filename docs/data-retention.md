# Data retention and deletion

This page says what bamboo-raft keeps, for how long, what a deletion erases and
how each part of it is proven, and what a deletion does not reach. The API
behavior is in [api.md](api.md#deletion-behavior) (deletions) and
[api.md](api.md#account-data-retention) (the account settings); the server's
side is in [server.md](server.md#deletion-steps-and-forgetting-a-node).

## What a delete erases

`DELETE /sandboxes/{id}` (with `X-Ascii-Confirm-Delete` equal to the id) is
accepted at once with `202`: the sandbox is gone from the API and from the list,
and a deletion operation (`bdop_...`) starts. The operation
is `completed` only when every one of its steps has **proved** its part by
reading the result back, not when the work was ordered. A step that cannot prove
its part waits and tries again, without limit.

| Step | What it erases | How it is proven |
|---|---|---|
| `memory` | the sandbox's memory snapshot, if it has one: its row, and with it the sealed key (the key goes first, then the file). The node step deletes the file with the VM | no row of the sandbox is left in the database (read back after the erase). The evidence has kind `memory` and no id. A sandbox that never kept memory has the step done at once |
| `node`, one for each node the sandbox ever ran on | the VM, its disk and overlays, its command journal, and a quarantined copy of anything left in the node's `orphans/` directory | the node scans again after erasing and answers that **0 items** are left (`EraseSandbox`). A node that is away keeps the step open; it is asked again every minute |
| `output` | the stored command output: every segment row and every object under the sandbox's `logs/` prefix in the object store | no row is left, and a listing of the sandbox's prefix, begun at least 50 seconds after the deletion, finds nothing (without an object store: the row count alone) |
| `records` | command records, lifecycle events, queued webhook deliveries and queued telemetry, process samples, setup results (and the repositories of the setup), published ports, the record of who added which SSH key (`sshKeys`: a person and a key's fingerprint), the agent data (the agent server's row with its sealed token, the conversations with the preview of their last prompt, the prompt runs with their prompt texts, the queued and answered commands with the steer messages, the agent events and their open message texts, and the events' clock), the rows of the AI proxy's placeholders, job payloads (except those of the deletion's own job and of a memory snapshot's file drop, which hold only a node, sizes, the operation or a memory id) and stop error texts. The sandbox's name, labels, sealed environment and scripts are cleared | a recount finds none of them. A **tombstone row** stays: the sandbox's id, its account and its times, nothing else |
| `snapshots` | the sandbox's generations of disk snapshots: their manifests, and the chunks that nothing else uses | a complete round of the chunk collector that **started at least one grace after the deletion** (`-gc.grace-seconds`, one day) found every manifest gone, or kept for a fork, a saved snapshot or a job. A round that failed, was cut or was skipped proves nothing |
| `caches` | the copies of those chunks in the nodes' local caches | every node that is not forgotten reports the cache epoch of the round that proved `snapshots` |
| `sink`, only when output of the sandbox was shipped | the copy of the sandbox's command output in the optional [log sink](server.md#log-sink). The store deletes by age only, so a deletion cannot shorten it: the copy ages out under the store's own retention | the time is past the end of what was shipped, plus the store's retention (`-logs.loki-retention`), plus 2 hours for the store's own delays. The evidence has kind `aged` and those times. A sandbox whose output was never shipped gets no such step |

`GET /api/bbraft/deletion-operations/{id}` lists the steps with their evidence:
counts, times and kinds, never a name, a path or user data. A node step holds
`kind`: `erase` (the node answered 0 items left) or `forgotten` (the operator
declared the node destroyed; see
[server.md](server.md#deletion-steps-and-forgetting-a-node)).

The reservation of the sandbox (its CPU, memory and disk on the node) comes back
as soon as the node proved its erase, long before the operation completes.

### How long it takes

With the defaults, **about a day**: the `snapshots` step needs a collector round
that started one grace (one day) after the request and ended without error, and
the `caches` step needs every node to report it. The operation reads `pending`
or `processing` with an `expectedBy` time; when a step has waited past it, the
operation reads `blocked`. The sandbox itself is gone from the API at once.
`bbraft delete --wait` waits until the sandbox is **released**: its VM and disk
are erased from every node, which takes minutes. `bbraft delete --wait=gone`
waits for the operation to be `completed`, every step proved, which takes about a
day with the defaults (give it a `--wait-timeout` to match); a script that does
that must expect `blocked` on the way.
Running the steps with shorter intervals is for tests only.

### What a delete does not erase

- **Forks and saved snapshots** made from the sandbox or its snapshots. They are
  independent: they keep the chunks they read, and the operation completes with
  the number of chunks kept for them in its evidence.
- **The newest snapshot of a sandbox that still has its disk on a node**, a
  running one or a stopped one with its disk kept. The next snapshot builds on its
  chunks without uploading them again, so its data stays as a root of the chunk
  collector until a newer snapshot completes, the disk leaves every node, or the
  sandbox is deleted or its data expires (an archived sandbox that still has a
  kept disk holds it too). The step waits as a
  dependency and the stage reads `removing`; no snapshot is made behind the
  owner's back to end the wait.
- **Backups.** The erase covers the live system. A backup of PostgreSQL or of the
  object store keeps old rows and objects until the backup itself expires, and a
  key destroyed in the live database is still in its backup. Master key rotation
  is not built. For a memory snapshot this has a bound: a backup of PostgreSQL
  taken while the snapshot existed holds its sealed key until **the backup
  itself expires**, whatever the live system did since (an erase, a resume or a
  deletion removes the key only from the live database). With the master key
  and the file from the node's disk, that backup could open the snapshot for as
  long as the file exists: at most until the snapshot's own expiry
  (`-lifecycle.memory-expiry`, capped by the server's stopped-sandbox retention and, with an object store, its data retention), or until
  the `node` step of a deletion has erased the file. After that a restored key
  opens nothing.
- **Lifecycle events and audit lines in the log sink.** With a sink, the
  server also ships a sandbox's lifecycle events and its own audit lines; they
  age out under the store's retention like the output, but no step waits for
  them. No event or output is shipped for a sandbox whose monitoring is off or
  for an account with zero data retention.
- **Anything the sandbox sent out**: a webhook receiver, an OpenTelemetry
  destination and a git host keep what they received. The deletion waits for the
  deliveries still pending for the sandbox, then removes them.
- **The copy a node cache or a replica of the object store made of its own
  accord.** The `caches` step covers the nodes of this install only.

Nothing is encrypted by bamboo-raft at rest except what is sealed on purpose:
environment variables, secret files, setup scripts, telemetry headers and git
tokens are sealed with the install's master key. Disk snapshot chunks and
command output segments are plain in the object store (small segments also in
PostgreSQL); protect the bucket and the database like the disks themselves.

### Deleting a snapshot

`DELETE /snapshots/{id}` and `DELETE /sandboxes/{id}/snapshots` run the last two
steps for a snapshot or for all the snapshots of a live sandbox: it disappears
at once from every list, from forks and from restores, and its data goes with
the next proven collector round. A sandbox whose newest snapshot was deleted
never falls back to an older one: a resume that has no disk on its node answers
`409 snapshot_data_expired`.

## What is kept, and for how long

| Data | Kept | Setting |
|---|---|---|
| A running sandbox's disk and generations | while it runs; a new generation every minute | `-lifecycle.snapshot-interval-seconds` |
| A stopped sandbox's disk, with an object store | `-lifecycle.data-retention-seconds` after the stop, 14 days by default, `0` for ever; then `dataExpiredAt` is set and resume answers `409 snapshot_data_expired` | [server.md](server.md#auto-stop-and-stopped-disk-retention) |
| A stopped sandbox's disk, without an object store | `-lifecycle.stopped-retention-seconds`, 7 days by default | same |
| Saved snapshots | until deleted; they never expire. The record of the SSH keys on their disk (a person and a key's fingerprint) goes when a node confirms that it erased the snapshot; for a snapshot in the object store it stays with the row of the deleted snapshot | [api.md](api.md#saved-snapshot-behavior) |
| Command records and their output, modes `sync`, `stream`, `detached` | `-logs.command-retention-days` after they ended, 90 days by default, at least 1 (there is no "for ever") | [server.md](server.md#logs-role) |
| Records of setup scripts (mode `process`) | `-logs.process-retention-hours`, 72 hours by default | same |
| Process samples | the newest one for each sandbox, at most 7 days old | [api.md](api.md#process-list) |
| Usage rows of the output budget | 48 hours | [server.md](server.md#logs-role) |
| Tool results of the agent events (`data.tools[].result`) over 1 KB | `-logs.agent-result-retention-days` (7 by default, at least 1) after the sandbox's newest **new** agent event; then each result's content is replaced by `[Output deleted after 7 days without activity]` (details in [Agent data](#agent-data)) | [api.md](api.md#agents) |
| Agent data: conversations, prompt runs (with their prompt texts), commands (with the steer messages), agent events and the agent server's row | a live or stopped sandbox: kept until the sandbox is deleted (the `records` step). A stopped sandbox whose stored data expired (`-lifecycle.data-retention-seconds`): erased by the logs role within the hour, and with `-lifecycle.data-retention-seconds 0` the data never expires, so these rows are kept until the sandbox is deleted. Zero data retention: the stop deletes the sandbox, and the `records` step erases them. An open message text is folded into its event when the event's final version arrives | [api.md](api.md#agents) |
| AI proxy usage (counts per day, sandbox, credential and model) | 365 days, whether or not the sandbox still exists; see [Usage of the AI credentials proxy](#usage-of-the-ai-credentials-proxy) | [api.md](api.md#ai-proxy) |
| Usage periods (when each sandbox was up, its size, wallet, creator and the id of the API key that created it; no text a user wrote) | while the sandbox is up, then `-logs.usage-retention-days` (365 by default, at least 31) after the stretch ended, whether or not the sandbox still exists; needs the `logs` role | [api.md](api.md#machine-time) |
| Deleted sandboxes | the tombstone row, for ever; everything else as above | |

A retention sweep deletes in small transactions (at most 200 commands each), and
never a command that is running or whose row another transaction holds at that
moment; the next sweep takes it. The objects that held the deleted output go
afterwards, when the collector's sweep finds them without a row and older than
24 hours.

## Settings of an account

`GET` and `PATCH /account/data-retention` (any API key of the account except one
used from inside a sandbox) hold three settings:

- **Zero data retention.** Needs the exact phrase `delete archived sandbox data`.
  From then on every stop ends in a deletion, the same steps as above, in the
  same transaction that archives the sandbox: a request, the TTL, a stop the
  server makes of a failed VM, a lost node. No final snapshot is cut, saving a
  snapshot is refused (`409 zero_data_retention`), and enabling queues the
  deletion of every archived sandbox and saved snapshot of the account. It is
  irreversible for what it already queued; disabling affects the stops after it.
- **Snapshots off.** A sandbox created or forked from then on has none, and a
  create or fork that asks for them (`snapshots: true`) is refused with `409
  snapshots_off_for_account`; existing sandboxes keep theirs.
- **Monitoring off.** Sandboxes created or forked from then on write no command
  journal and no samples, and answer `409 monitoring_off` to the history and
  process list; `monitoring: true` is refused with `409
  monitoring_off_for_account`. Live output still works.

The settings cover what the person makes, in their own wallet and in an
[organization's](orgs.md#whose-settings-apply): sandboxes they created and
snapshots they saved there. They do not cover a teammate's sandbox the person
works in; that one follows the teammate's settings.

What a person made in an organization they have left stays the organization's,
and their zero data retention does not apply to it any more: a stop of a sandbox
they left there, running or not, keeps its data, and enabling does not delete it.
The impact and the operations below do not show it either: they cover the
person's own wallet and the organizations they are a member of now.
A deletion pass checks both again for each item, so it keeps what it had listed
when the person left, or turned the setting off, before it got there.

`GET /api/bbraft/data-retention/impact` counts what enabling zero data retention
would delete, and `GET /api/bbraft/data-retention/operations` lists the sandbox
deletions it accepted.

## Telemetry and webhooks

[Telemetry](telemetry.md) never carries command output. A deletion removes the
queued events and metrics of the sandbox, after the pending ones are delivered
or given up; what the receiver stores is the receiver's to delete.

## AI credential profiles

An account's credential profiles (their API keys, the labels of the accounts and
the custom APIs, see [AI credentials](ai-credentials.md)) belong to the account,
not to a sandbox: no sandbox deletion erases them, and they have no expiry. They
go when the user removes them: removing a key or an account erases its sealed
value at once, and deleting a profile erases its keys and custom APIs with it, in
the same transaction. There is no account deletion in this server yet, so
nothing erases the profiles of a whole account; the day one exists it has to
erase `credential_profiles`, `credential_accounts`, `custom_apis` and
`ai_proxy_settings` with the account's other rows. A key is stored sealed and is
in no log, event or answer. A copy of a profile (`copyFrom`) is a second sealed
value: removing the source does not remove the copy. Backups of PostgreSQL hold
the sealed values as they were, and are opened only with the install's keys.

### Placeholders of the AI credentials proxy

A sandbox in [proxy mode](ai-credentials.md#proxy-mode) has one row per
credential and boot in `ai_placeholders`: its account, sandbox, profile,
credential, boot, a random nonce, the SHA-256 of the placeholder and the time it
was made and revoked. The placeholder itself is never stored; it is derived from
the nonce with the server's placeholder key, which is not in the database. A new
disk boot, a removed credential and a delete revoke rows, and a stop makes them
invalid while the sandbox is stopped, but none of these deletes them: the rows of a
sandbox are erased by the `records` step of its deletion (counted as
`aiPlaceholders`), with the sandbox's other records. A row that is revoked holds
nothing that opens a provider: the proxy refuses it.

### Usage of the AI credentials proxy

The proxy's usage (`ai_usage`: one row per UTC day, sandbox, account, profile,
credential and model, with the counts of requests, errors and tokens) is the
account's accounting, not sandbox data: **a sandbox's deletion does not erase it**.
`GET /ai-usage` still counts a deleted sandbox's days, in one entry without a
sandbox id, so the account's totals do not shrink when a sandbox goes. The row
keeps the sandbox id as a plain id, with no name, no prompt, no key and no
placeholder. Rows older than 365 days (the longest window of the API,
`db.AIUsageMaxDays`) are dropped by age, by a sweep the proxy's usage buffer runs
about once an hour. There is no account deletion in this server yet; the day one
exists it has to erase `ai_usage` with the account's other rows. A crash of the
proxy loses at most the last 5 seconds of counts.

## Agent data

The agent rows the control plane keeps (the prompts, the events, the
conversations, the commands) are display data and a record for the account;
the conversation itself, the transcript, lives on the sandbox's disk (see
[integrated-agents.md](integrated-agents.md#conversations-and-their-transcript)).

- **The 7-day cut of tool results.** The logs role looks hourly for sandboxes
  whose newest *new* agent event is at least
  `-logs.agent-result-retention-days` old (a later replacement of an older
  event, such as a tool result arriving late, is not activity). In their
  `response` events it replaces the `content` of every tool result whose
  `result` object is longer than 1024 bytes (as PostgreSQL writes the stored
  JSON, `result.content` with its images included) with
  `[Output deleted after 7 days without activity]` (the text is fixed: it
  says 7 days even when the flag is set to another number). Prompts, the agent's text and
  the tool calls (`use`) stay, and so do the result's `type`, `tool_use_id` and
  `is_error`. The event keeps its id, its time and its place in the list, and
  the [event stream](api.md#event-stream) sends it again like any replaced
  event. A sandbox with a prompt queued or running is not swept until the prompt
  ends. The cut is done in small transactions (100 events each), at most
  2000 per run, and a second pass changes nothing; a sandbox that gets a new
  event is looked at again once that event is old enough. A sandbox that
  resumes does not get the results back, with one exception: if the agent
  server sends a swept event again later (a late replacement), the full result
  it carries is stored again, and it is swept again only once the sandbox has
  had a new event and then the retention period without another.
- **What the cut does not reach.** It removes tool results from bbraft's
  records only, the events the server keeps. The agent server's transcript and
  the harnesses' own session files inside the VM still hold them, and the
  marker says "deleted from bbraft's records", not "deleted from the sandbox's
  disk". A conversation handed to another harness after the cut is built from
  that transcript; the handoff goes into the harness's prompt and never into
  the server's events, so the full results do not come back into them.
- **Expired data.** When a stopped sandbox's stored data expires (see above),
  the logs role erases its agent rows (open texts and events, then commands,
  prompt runs, conversations, the event clock and the agent server's row), a
  batch of at most 100 rows of one table per transaction, hourly, and resumes
  after a crash from whatever rows are left. The sandbox row stays, like its
  other tombstone data, until the sandbox is deleted.
