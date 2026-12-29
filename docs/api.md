# API v1

bamboo-raft serves its sandbox API under `/api/v1`. The OpenAPI document is
[`api/bbraft-v1.yaml`](../api/bbraft-v1.yaml); server-specific extensions live
under `/api/bbraft` and are described in
[`api/bbraft-ext.yaml`](../api/bbraft-ext.yaml). This page records how the
operations behave beyond what the schema can say.

## Verification

`internal/compat` is test support, imported only by tests. For every response it
checks the **actual status, media type and body** against `api/bbraft-v1.yaml`
(or `api/bbraft-ext.yaml` for extensions), including required members,
`const`, `enum` and nullability. Streamed commands are checked one NDJSON
`CommandStreamFrame` line at a time. On top of the schema, a per-operation
error-code matrix pins the exact codes each error status may carry (for
example `502` is always `sandbox_direct_failed`, and a `503` must carry a
positive integer `error.details.retryAfterSeconds`). Negative self-tests mutate
required fields, constants, enums, nullability, status codes, media types and
stream frames, and fail if the validator accepts them.

The harness uses `github.com/getkin/kin-openapi` and its OpenAPI 3.1 / JSON
Schema 2020-12 support.

## Operation matrix

Operations implemented today:

| Operation | Method and path | Notes |
|---|---|---|
| `me` | `GET /me` | Same envelope; account fields are a subset: `id`, `login` and `displayName` (both the account's name) and the data-retention members. |
| `listOrganizations` | `GET /orgs` | The personal account, then each organization, with your role and its member count ([Organizations](orgs.md)). |
| `updateOrganization` | `PATCH /orgs/{org}` | The owner renames it; an owner or an admin sets `newSandboxesPrivate` ([Organizations](orgs.md)). |
| `setActiveOrganization` | `PATCH /orgs/active` | The wallet a request that names none bills ([Organizations](orgs.md)). |
| `sandboxes` | `GET /sandboxes` | Cursor pagination, `state`, `name`, `namePrefix`, `label`, `org` (older name `teamId`) and [`include`](#sandbox-members-on-request). In an organization's wallet, every member's sandboxes. |
| `create` | `POST /sandboxes` | Starts provisioning from the node base image or a placed node; with `from` (a saved name or `bsh_` share code), restores a generation on any placed node with an object store (a legacy node-local row restores on the node that holds its artifact); `count` above one creates an all-or-nothing batch spread over the placed nodes; status 202. |
| `usage` | `GET /sandboxes/{sandboxId}/usage` | The sandbox's machine time inside a window ([Machine time](#machine-time)). |
| `get` | `GET /sandboxes/{sandboxId}` | Poll after create, stop, resume or delete. Exports `subdomain`, `sshEndpoint`, `stoppedAt`, `archiveAfter`, the configured `ttlSeconds` and its `stop` metadata (`null` for a sandbox that never had a stop). Also `hydrated` and `hydratedAt`, `health` ([Health](#health)), `desktopAvailable` and, on this operation only, restore progress in `hydration` ([Hydration](#hydration)). |
| `update` | `PATCH /sandboxes/{sandboxId}` | Display name, tri-state `ttlSeconds` and validated globally unique `subdomain`. Empty names are rejected and over-long names are truncated to 120 characters. |
| `deleteSandbox` | `DELETE /sandboxes/{sandboxId}` | Requires `X-Ascii-Confirm-Delete`; status 202 with a deletion operation. |
| `getDeletionOperation` | `GET /deletion-operations/{operationId}` | Owner-scoped poll; `Cache-Control: no-store`. |
| `listCredentialProfiles`, `createCredentialProfile`, `updateCredentialProfile`, `deleteCredentialProfile`, `setCredentialProfileKey`, `deleteCredentialProfileKey`, `listCredentialAccounts`, `addCredentialAccount`, `switchCredentialAccount`, `deleteCredentialAccount`, `setCredentialProfileCustomApi`, `deleteCredentialProfileCustomApi` | `/credential-profiles` and below | AI credential profiles: keys with accounts, custom APIs; secret values never returned ([Credential profiles](#credential-profiles), [AI credentials](ai-credentials.md)). |
| `getAiProxy`, `updateAiProxy`, `getAiUsage`, `getSandboxAiUsage`, `setSandboxAiAccess` | `/ai-proxy`, `/ai-usage`, `/sandboxes/{sandboxId}/ai-usage`, `/sandboxes/{sandboxId}/ai-access` | The AI credentials proxy: the account's switch, proxied usage per day and model, and blocking one sandbox ([AI proxy](#ai-proxy), [AI credentials](ai-credentials.md#usage-and-blocking)). |
| `getDataRetention`, `updateDataRetention` | `GET`, `PATCH /account/data-retention` | The account's zero data retention, snapshots-off and monitoring-off settings ([Account data retention](#account-data-retention)). |
| `deleteSnapshot` | `DELETE /snapshots/{snapshotId}` | Requires `X-Ascii-Confirm-Delete` equal to the snapshot id; status 202 `snapshot.deleting` with a deletion operation (see [Deleting snapshots](#deleting-snapshots)). |
| `deleteSandboxSnapshots` | `DELETE /sandboxes/{sandboxId}/snapshots` | Requires `X-Ascii-Confirm-Delete` equal to the sandbox id; status 202 `snapshot.deleting` with one operation per snapshot. The sandbox and its saved snapshots stay. |
| `stop` | `POST /sandboxes/{sandboxId}/stop` | 202 while archiving with the canonical `operation` and `statusUrl`; 200 with the last completed stop when already archived. `force` escalates a pending stop. |
| `getStop` | `GET /sandboxes/{sandboxId}/stops/{stopId}` | Owner, sandbox and stop id are all bound; old stops stay readable after resume or a later stop. |
| `resume` | `POST /sandboxes/{sandboxId}/resume` | Resume of the retained disk, with optional `type`, `env`, `ttlSeconds` and `failFast`. Same node first; with an object store, another node restores the last completed snapshot when the disk node cannot take it (see [Resume on another node](#resume-on-another-node)). Never an empty disk. |
| `fork` | `POST /sandboxes/{sandboxId}/fork` | New sandbox on a new chain from a fresh (ready source) or the latest (stopped source) generation; optional `type`, `env`, `labels`, `ttlSeconds` and `failFast`. Status 202 `sandbox.forking`; the source keeps running. |
| `recover` | `POST /sandboxes/{sandboxId}/recover` | 200 `sandbox.recovering`; asynchronously power-cycles the VM (`ResetVM`) keeping its disk. Refused while the guest answers a 3-second probe, within 10 minutes of the last recovery, without a running VM, or when the node is unreachable. |
| `command` | `POST /sandboxes/{sandboxId}/commands` | Synchronous, `stream: true` and `detached: true`; sync/stream keep the 7200-second stream cap. A detached start answers its `processId` ([Process ids](#process-ids)). |
| `commandStatus` | `GET /sandboxes/{sandboxId}/commands/{processId}` | Durable detached status and log tails or offset windows; `LOST` and tenant scoping. |
| `attachCommand` | `GET /sandboxes/{sandboxId}/commands/{processId}/stream` | NDJSON `attached`/`stdout`/`stderr`/`heartbeat`/`exit`/`reconnect`/`error`; raw byte offsets, bounded frames and 10-minute reconnect. |
| `stopCommand` | `DELETE /sandboxes/{sandboxId}/commands/{processId}` | SIGTERM then SIGKILL through the node, with the final command record; an already ended process returns 200 with `signaled: false`. |
| `commandHistory` | `GET /sandboxes/{sandboxId}/command-history` | Newest first; `mode`, `q`, `limit`, `cursor` ([Command history](#command-history)). |
| `getCommand` | `GET /sandboxes/{sandboxId}/command-history/{commandId}` | One command record. |
| `commandLogs` | `GET /sandboxes/{sandboxId}/command-history/{commandId}/logs` | A window of one stream's stored output, as UTF-8 or base64. |
| `processes` | `GET /sandboxes/{sandboxId}/processes` | The processes: live from a running sandbox, else the last sample ([Process list](#process-list)). |
| `createUploadUrl` | `POST /sandboxes/{sandboxId}/files/upload-url` | Server-served URL; token-bound and streamed. |
| `readFile` | `GET /sandboxes/{sandboxId}/files` | UTF-8 or base64, 5 MiB inline limit; a starting sandbox is waited for. |
| `writeFile` | `PUT /sandboxes/{sandboxId}/files` | UTF-8 or base64, 5 MiB after decoding; parent directories are created. |
| `deleteFile` | `DELETE /sandboxes/{sandboxId}/files` | `recursive` for non-empty directories; a symlink is removed itself and the roots are refused. |
| `listFiles` | `GET /sandboxes/{sandboxId}/files/list` | One level, sorted, at most 10,000 entries with `truncated`. |
| `getFileInfo` | `GET /sandboxes/{sandboxId}/files/info` | Size, type, symlink flag, four-digit octal mode and modified time. |
| `createFolder` | `POST /sandboxes/{sandboxId}/files/folder` | Missing parents created; an existing directory keeps its mode. |
| `moveFile` | `POST /sandboxes/{sandboxId}/files/move` | `overwrite` replaces a file or empty directory; paths may cross `/home/user` and `/tmp`. |
| `setFilePermissions` | `POST /sandboxes/{sandboxId}/files/permissions` | Permission bits up to `0o7777`, including setuid, setgid and sticky; owner and group do not change. |
| `searchFiles` | `GET /sandboxes/{sandboxId}/files/search` | A glob (`path.Match`: `*`, `?`, `[...]`, `\` escapes) on the last element of every file, directory and symlink under `path`, in walk order (depth first, names in byte order), at most 10,000 with `truncated`. **No symlink is followed**, neither at or on the way to `path` (`400 invalid_path`) nor in the walk (a symlink is a name that can match, never a directory to enter). A folder that cannot be read goes into `errors` (at most 100 lines) and the walk goes on. Each walk stops at 500,000 entries or 30 seconds, with `truncated`. A missing, empty, over-long (1024 bytes) or malformed pattern is `400 invalid_query`. |
| `findInFiles` | `GET /sandboxes/{sandboxId}/files/find` | One match per matching line (`file`, `line` from 1, `content` cut to 500 characters), at most 1,000 with `truncated`. With `regex=true` the pattern is **RE2** (Go's `regexp`: no backreferences or lookaround, linear time), not a full POSIX extended expression; a pattern that does not compile is `400 invalid_query`. Files over 5 MiB, binary files (a NUL byte among the first 8 KiB), symlinks and other entries are skipped without an error; no symlink is followed. The same walk guard and `errors` as search. |
| `replaceInFiles` | `POST /sandboxes/{sandboxId}/files/replace` | Plain text, every occurrence, byte for byte; `paths` (1 to 100), `pattern` and `newValue` (`""` deletes) up to 64 KiB, else `400 invalid_json`. One result per path in request order; a path that fails (`invalid_path`, `not_found`, `is_symlink`, `not_a_file`, `too_large`, `failed`) does not stop the others and leaves its file unchanged. A file with a replacement is written to a new file in the same directory and renamed over the old one, with its mode and owner: **it gets a new inode, so a hard link to it keeps the old contents**. A file without an occurrence is not written. Needs `file.write`. |
| `createDownloadUrl` | `POST /sandboxes/{sandboxId}/files/download-url` | Server-served signed URL; the public receiver streams raw bytes without a bearer header. |
| `artifact` | `GET /sandboxes/{sandboxId}/artifacts` | One file as raw bytes, 50 MiB at most ([Artifacts](#artifacts)). |
| `sshKey` | `POST /sandboxes/{sandboxId}/sshkey` | One OpenSSH public key through `AddSSHKey`; returns `machineIp`, `sshUser`, `sshEndpoint` and the public `hostKey`. The endpoint is durable only for the current boot. |
| `listSavedSnapshots` | `GET /saved-snapshots` | Saved snapshots, newest first, with `name` and `namePrefix` filters. With an object store each row pins a completed generation; legacy node-local rows keep their artifact node. |
| `saveSavedSnapshot` | `POST /saved-snapshots` | Status 202, `saving` until ready or failed. Records a new immutable generation (or a node-local artifact without an object store); a late save never replaces a newer one. |
| `getSavedSnapshot` | `GET /saved-snapshots/{name}` | Poll a save. |
| `deleteSavedSnapshot` | `DELETE /saved-snapshots/{name}` | Revokes the name's share codes; source sandbox deletion does not remove the saved row. |
| `listNamedSnapshots`, `saveNamedSnapshot`, `getNamedSnapshot`, `deleteNamedSnapshot` | `GET`, `POST /named-snapshots`, `GET`, `DELETE /named-snapshots/{name}` | The older spelling of the four saved-snapshot operations above: the same handlers and rows, so the same status, body, errors and quota, answered under the types `snapshot.named.list`, `.info`, `.saving` and `.deleted`. A name saved through one path is read, replaced and deleted through the other. `POST` takes `sandboxId` and `name` only, as on the saved route: `exact` is `400 invalid_json`. Marked `deprecated` in the document. |
| `listSnapshotShares` | `GET /saved-snapshots/{name}/shares` | The name's share codes, active and revoked. The code itself is never returned again. |
| `createSnapshotShare` | `POST /saved-snapshots/{name}/shares` | 201; the full `bsh_` code appears only in this response. The database stores its SHA-256 and a display prefix. |
| `revokeSnapshotShare` | `DELETE /saved-snapshots/{name}/shares/{shareId}` | 200; `shareId` is `shr_` plus 32 lowercase hex. Revoking stops new deployments and leaves existing sandboxes alone. |
| `listSnapshots` | `GET /snapshots` | Completed generations of the account's live sandboxes; `limit`, `cursor`, `sort`; an unknown parameter is `400 invalid_query` naming it. |
| `listSandboxSnapshots` | `GET /sandboxes/{sandboxId}/snapshots` | One sandbox's completed generations; a missing, foreign or deleted sandbox is `404`. |
| `getLatestSandboxSnapshot` | `GET /sandboxes/{sandboxId}/snapshots/latest` | The newest completed generation, or an explicit `snapshot: null`; takes no query parameters. |
| `getSnapshotTree` | `GET /snapshots/{snapshotId}/tree` | The user's files in a snapshot ([Reading the files of a snapshot](#reading-the-files-of-a-snapshot)). |
| `getSnapshotFile` | `GET /snapshots/{snapshotId}/files?path=` | One file's bytes, or a folder as a tar archive. |
| `getSnapshotDownload` | `GET /snapshots/{snapshotId}/download` | Signed object-store URLs of the snapshot's chunks; off by default, `409 download_unavailable` ([Signed URLs of a snapshot](#signed-urls-of-a-snapshot)). |
| `hostPort` | `POST /sandboxes/{sandboxId}/host` | HTTPS URL for a port, gated by a token unless `public` ([Hosted ports](#hosted-ports)). |
| `listHostedPorts` | `GET /sandboxes/{sandboxId}/ports` | The sandbox's hosted ports, oldest first ([Hosted ports](#hosted-ports)). Needs `host`. |
| `unhostPort` | `DELETE /sandboxes/{sandboxId}/ports/{port}` | Stops hosting one port, as the extension's hide does; `404 port_not_hosted` for a port that was never hosted. Needs `host`. |
| `desktop` | `POST /sandboxes/{sandboxId}/desktop` | noVNC URL of the sandbox's desktop, gated by a token unless `publicAccess` ([Desktop](#desktop)). |
| `events` | `GET /sandboxes/{sandboxId}/events` | The agents' events, with the `<timestamp>:<id>` cursor and `ETag` revalidation ([Events](#events)). |
| `eventsStream` | `GET /sandboxes/{sandboxId}/events/stream` | The agents' events and reply text as they happen, NDJSON; `429 rate_limited` over the limit of open streams ([Event stream](#event-stream)). |
| `prompt` | `POST /sandboxes/{sandboxId}/prompt` | Status 202 `prompt.queued`; delivered once the sandbox's agent server is up ([Agents](#agents)). |
| `promptRunStatus` | `GET /sandboxes/{sandboxId}/prompts/{promptId}` | One prompt run. |
| `conversations` | `GET /sandboxes/{sandboxId}/conversations` | Most recently prompted first; the first is `current`. |
| `steer` | `POST /sandboxes/{sandboxId}/steer` | Synchronous, at most about 10 seconds; `409 no_running_turn` with `details.reason`. |
| `interrupt` | `POST /sandboxes/{sandboxId}/interrupt` | Every conversation, or the one named. |
| `limits` | `GET /limits` | The quota profile of the wallet a create would bill and what it uses ([Limits and quotas](#limits-and-quotas)); `teamId` and `teamRole` name an organization wallet. |
| `getCallerAddress` | `GET /caller-address` | The address the server sees the request come from ([Caller address](#caller-address)). |
| `listWebhooks` | `GET /webhooks` | The account's webhooks, without secrets ([Webhooks](#webhooks)). |
| `createWebhook` | `POST /webhooks` | 201; the signing secret appears only here and on rotate. |
| `getWebhook` | `GET /webhooks/{webhookId}` | One webhook, without its secret. |
| `updateWebhook` | `PATCH /webhooks/{webhookId}` | `name`, `url` and `events`; at least one. |
| `deleteWebhook` | `DELETE /webhooks/{webhookId}` | Also drops its pending deliveries. |
| `rotateWebhookSigningSecret` | `POST /webhooks/{webhookId}/rotate` | Returns the new secret; later attempts are signed with it. |
| `apiKeys` | `GET /api-keys` | The account's keys that are not revoked and the catalog of actions and presets; a key limited to sandboxes or environments gets `[]` ([API keys](api-keys.md)). |
| `createScopedApiKey` | `POST /api-keys/scoped` | 201; `preset` or `actions` required, a subset of the creating key; the secret appears only here and on rotate. |
| `revokeApiKey` | `DELETE /api-keys/{apiKeyId}` | Takes effect on the next request; idempotent; answers the keys that remain. |
| `rotateApiKey` | `POST /api-keys/{apiKeyId}/rotate` | New secret, same id, scope and expiry; `409 api_key_expired` for an expired key, `409 conflict` for a key of the keys file. |
| `apiKeyUsage` | `GET /api-keys/{apiKeyId}/usage` | The 30-day request total and the sandboxes the key created; works for a revoked key. |
| `environments` | `GET /environments` | Every environment of the account with its latest version's flags and contents; makes `base` on first use ([Environments, secrets and repositories](#environments-secrets-and-repositories)). |
| `createEnvironment` | `POST /environments` | Status 200 with the full list. |
| `updateEnvironment` | `PUT /environments/{environmentId}` | A partial update, in one transaction. |
| `deleteEnvironment` | `DELETE /environments/{environmentId}` | Soft delete; the default and the last environment are `409 is_default`. |
| `setEnvironmentVar` | `PUT /environments/{environmentId}/vars/{key}` | One variable; writes a version. |
| `deleteEnvironmentVar` | `DELETE /environments/{environmentId}/vars/{key}` | One variable; a missing one is `404`. |
| `setEnvironmentSecretFile` | `PUT /environments/{environmentId}/secret-files` | One secret file by path. |
| `deleteEnvironmentSecretFile` | `DELETE /environments/{environmentId}/secret-files?path=` | One secret file. |
| `addEnvironmentRepo` | `POST /environments/{environmentId}/repos` | Selects a repository, or sets its base branch. |
| `deleteEnvironmentRepo` | `DELETE /environments/{environmentId}/repos/{repositoryId}` | Removes a repository from the selection. |
| `upgradeEnvironment` | `POST /environments/{environmentId}/upgrade` | Moves the caller's sandboxes of the environment to its latest version, running ones in place ([Upgrading sandboxes](environments.md#upgrading-sandboxes-and-pushing-secrets)); counts only; `404` for an unknown, deleted or foreign sandbox id, `503 sandbox_busy` when a lock waited too long. |
| `secrets` | `GET /secrets` | Variables and secret files of the default environment. |
| `updateSecrets` | `POST /secrets` | A full replacement of both. |
| `repos` | `GET /repos` | The repositories the account can select, grouped by owner ([Environments](environments.md#repository-listing)); `409` without a git credential. |
| `selectRepo` | `POST /repos` | Selects a repository on the default environment; `409` without a git credential. |

Not implemented yet: billing, and CI (`/ci`). They are not emulated with fake
success. Organizations and their members are made under `/api/bbraft` ([Organizations](orgs.md)).

## Stop and resume

Stop and resume are local-disk operations. A normal stop keeps the VM disk on
its node, releases compute and archives the sandbox; resume starts that same
disk on the same node. A forced stop persists the escalation on the canonical
stop operation; the worker allows the current stop attempt a one-second grace
before forcing it, so the stop stays asynchronous and queue-backed and keeps
the disk as it is. Force is not a rollback to an older generation, and neither
stop form restores an older point in time.

A stop is a durable operation: a new or pending stop returns `202` with the
canonical `operation` and `statusUrl`, an already archived sandbox returns
`200` with its last completed stop, and a repeat while pending returns the same
id. `force` escalates a pending stop. Stop metadata is exported on `get`/list;
`requestedAt` is null there once the stop ended, while `getStop` keeps it. A
stop whose VM and disk are confirmed missing after the initial boot settles
ends in the fixed `vm_missing` failure (sandbox `error`, stop `failing` with
that error) with no automatic retry; the row remains readable and a normal
`DELETE` still works. Resuming such an error sandbox answers `409`
`sandbox_not_ready` with `retryable: false` and does not admit a new machine.

Resume keeps the retained disk and never falls back to an empty
replacement; it moves to another node only from a snapshot generation, with an
object store configured. `type` may keep or grow the disk but a shrink below it is
`409 type_too_small`; `env` replaces the per-sandbox environment;
`environment` changes to the latest version of the named environment (an unknown
name is `400 unknown_environment`) and, omitted, keeps the version the sandbox
has; `noEnv: true` removes the environment for good
([How a sandbox starts](environments.md#how-a-sandbox-starts)); `ttlSeconds` is tri-state
(omitted keeps it, null disables auto-stop, a value resets the deadline);
`failFast` answers `503 no_ready_machine` when no machine is ready.
Changing type, requesting an environment change or requesting `noEnv` on a
running sandbox is `409 sandbox_running_stop_first`; a resume that cannot take
over an in-flight stop is `409 sandbox_stopping` with its `statusUrl`.
`get`/list report the configured `ttlSeconds` (not the remaining time),
`archiveAfter`, `stoppedAt`, `dataExpiredAt`, `subdomain` and the latest `stop`
object (`null`, never left out, when the sandbox never had a stop).

### When the VM fails

A sandbox whose VM fails (a crash, a reboot of its host, `poweroff` or `reboot`
inside the sandbox, an object store lost during a restore) becomes `archived` by
itself and keeps its disk. Its `error` field and the `sandbox.archived` webhook
give the reason: `vm_failed`, `hydration_failed` or `vm_stopped`, or `node_lost`
when its node is gone and no snapshot exists ([Node loss](#node-loss)). It is
never resumed automatically. `resume` boots the same disk: what was written to disk is
there, processes are not. If the disk does not boot, the sandbox is `archived`
again with `boot_failed`, and the disk is still kept. The same applies with
`snapshots: false`, where only a requested stop or an auto-stop erases the disk.
A sandbox that fails before it was ever `ready` still ends in `error`.

**The last snapshot may be older than the disk.** This is so when the server could
not save the disk after the failure (snapshots are off, a restore was not
complete, the node refused, or the node was lost), and when a resume takes over a
stop before it saved the disk and then fails to boot. Two things follow:

- **The sandbox waits for the node that has its disk.** While that node is full or
  unreachable, `resume` answers `503 no_ready_machine`, with
  `error.details.retryAfterSeconds` and a message that says so, instead of
  restoring an older snapshot without the last writes. If the node never returns, the sandbox never resumes. The way out is a
  `fork`: it starts from the older snapshot, without the newer writes. There is
  none when the sandbox has no completed snapshot of its own: snapshots are off, or
  it was created from another sandbox's snapshot and failed before its first one.
- **A fork or a saved snapshot of the stopped sandbox has the older data**, or is
  refused because there is none. Resume the sandbox first.

A snapshot that was taken after a crash may hold a damaged file system, so the
last one from before the crash is kept until the sandbox is `ready` again. No API
call restores it yet: `fork` and `POST /saved-snapshots` use the latest one, and
`create` takes only a saved snapshot or a share code. `GET
/sandboxes/{sandboxId}/snapshots` lists it. The way back that exists is a snapshot
you saved before the crash.

### Resume on another node

With an object store configured, a stopped sandbox resumes on the node that
keeps its disk whenever that node is connected and has room. Otherwise (the
node is full or unreachable, or the disk is no longer on any node) the resume
restores the sandbox's **last completed snapshot generation** on another node
that has the snapshot's image and a working object store, preferring the node
that wrote it. The snapshot chain continues: later generations keep numbering
from the last one. The disk is never smaller than the snapshot's, whatever
`type` asks for. The restored sandbox is ready before its disk is fully local
and reports `hydrated: false` until it is ([Hydration](#hydration)). The old
node's copy of the disk is deleted, at once or, if that node is away, as soon
as it reconnects; it is never started or snapshotted again.

What is restored is the last completed generation, not the disk the old node
kept. A normal stop takes a final generation, so the two are the same. After a
forced stop whose final generation failed, the stop kept the previous
generation, and writes made after it are lost when the sandbox resumes on
another node (the forced stop already accepted that loss). A sandbox whose disk
holds writes that no generation has, for any other reason, does not resume on
another node ([When the VM fails](#when-the-vm-fails)).

A resume whose stored data expired answers `409 snapshot_data_expired`; one
with neither a disk on any node nor a completed generation answers
`409 resume_failed` (`retryable: false`). When the disk node is only full or
away and there is no generation, the answer stays `503 no_ready_machine`. If
the restore fails for good on the chosen node, the sandbox returns to stopped
with no local disk and the next resume restores the same generation again.
Without an object store, resume stays on the disk's node as described above.

### Hydration

A restore from the object store makes the sandbox `ready` before its whole disk
is local: the node serves reads from the store while the chunks copy in behind
it. Every read and write is correct meanwhile; a read just may be slower. A
sandbox is **not hydrated** after any such restore: a create from a saved
snapshot or share code, a `count` batch, a fork, a resume on another node and a
node-loss move. A sandbox that restored nothing (a create from the base image)
is hydrated from the start, and a resume on the same node keeps the state the
sandbox had: a stopped sandbox that was still hydrating resumes still
hydrating.

| Field | Meaning |
|---|---|
| `hydrated` | `false` while a restore is pending, `true` otherwise. It never turns `true` before the server has recorded the restore as complete. |
| `hydratedAt` | When the last restore finished copying the disk in. `null` while a restore is pending, and for a sandbox that never restored. |
| `hydration` | Restore progress, or `null`. |

`hydration` appears on `GET /sandboxes/{sandboxId}` only, and only while
`hydrated` is `false` and the sandbox is `ready`, `idle` or `running`. It comes
from a live read of the node, bounded at 1.5 seconds; a node that does not
answer in time leaves it `null`, and the detail response is never delayed
longer. It is always `null` in lists and after hydration. It carries
`phase` (always `hydrating`), `entriesDone`, `entriesTotal` and `percent`.
`percent` is `entriesDone` of `entriesTotal` rounded down, stops at `99` and is
`0` when `entriesTotal` is `0`: `hydrated: true` is the end signal, not
`100`.

The server records the end of a restore once per restore, as a
`sandbox.hydrated` event, when the node reports the disk fully local (the
lifecycle role polls for it, see [the hydration watcher](server.md#hydration-watcher)).
It is sent as a [webhook](webhooks.md); there is no events API yet.
When the object store is away for so long that a hydrating sandbox cannot go on,
the sandbox is `archived` with the reason `hydration_failed` and keeps its disk; a
resume continues the hydration ([When the VM fails](#when-the-vm-fails)).

#### Prefetch

A restore learns which chunks the sandbox read first and passes that order to
the next restore of the same disk, so those chunks copy in first. The order is
kept per generation, per saved snapshot and per sandbox lineage. Each restore
merges its order into the stored one: the new order first, then the older
entries it lacks, capped at 4096. This is deliberate: the newest order counts
most, and earlier runs still add to it. Share-code deploys use a
saved snapshot's list but never teach it, and re-saving a name keeps it. The
list is only a hint: a restore never fails because of it. See
[the server's prefetch rules](server.md#prefetch-of-restores).

#### Placement

A restore from a manifest prefers, after the existing locality (the node that
wrote the generation, the source's node), a node that recently restored or
wrote the same manifest, then a node that holds another manifest of the same
chain, because its chunk cache already holds much of the disk. The preference
only orders nodes that fit; capacity still decides.

#### Deliberate differences

`hydration.entriesDone` and `entriesTotal` count 4 MiB disk chunks, not files.
`phase` has the single value `hydrating`.

### Data retention

With an object store configured, an archived sandbox keeps its stored data for
`-lifecycle.data-retention-seconds` (14 days by default, `0` never; see
[the server's retention rules](server.md#auto-stop-and-stopped-disk-retention)).
When that passes, the sandbox stays in `archived` but `dataExpiredAt` is set and
its disk no longer exists on any node or in the object store. `stoppedAt` keeps
the stop time. Resume and fork then answer `409 snapshot_data_expired`, and so
does `POST /saved-snapshots` from the sandbox; the row remains until an explicit
`DELETE`. Saved snapshots are independent and never expire
([Saved snapshot behavior](#saved-snapshot-behavior)). Without an object store
the field is never set and stopped rows are deleted by the stopped-disk
retention instead.

### Node loss

When a node stays unreachable past the server's grace (two minutes by
default, see [the server's node loss rules](server.md#node-loss)), its
sandboxes continue from the object store where they can:

- A running sandbox with a completed snapshot generation is moved: `get`
  shows it `provisioning` on another node and then `ready` again, with the
  disk as of its **last completed generation** (writes made after that
  generation are lost, at most one snapshot interval) and `hydrated: false`
  until the disk is local ([Hydration](#hydration)). The snapshot chain
  continues.
- A running sandbox with nothing to restore from (snapshots off, or no
  generation completed yet) becomes `archived` with the reason `node_lost`. Its
  disk on that node is the only copy and is kept: `resume` answers
  `503 no_ready_machine` until the node returns and then boots that disk, also
  with `snapshots: false`. Its processes are gone by then. There is nothing to
  `fork` meanwhile, and if the node never returns the data is lost. It can be
  deleted as usual.
- A stopped sandbox whose disk was on that node keeps only its last
  generation: the next resume restores it on another node. Without a
  generation it stays as it is, and a resume answers `503 no_ready_machine`
  until the node returns.
- A stopped sandbox whose disk holds writes that no generation has waits for the
  node, even if it has an older generation
  ([When the VM fails](#when-the-vm-fails)).
- A stop in progress on that node completes from the last generation (writes
  after it are lost); without one the stop keeps retrying.

A link that drops and returns within the grace changes nothing. When a lost
node comes back, its old copies of moved sandboxes are deleted; they never
reappear in the API.

A node that is cut off from the server stops its own VMs after its
self-fence time. When that time is set within the server's rule
(`S + 1 <= grace - margin`, see [the self-fence rule](server.md#node-loss)),
the fence fires before the grace ends, so a moved sandbox does not keep
running on the old node. A node without a self-fence (`S = 0`) can still run
a moved copy until it reconnects; the server warns about such a node. A
sandbox that was not moved stays `ready` and restarts in place once the node
returns; commands fail until then, and detached processes report `LOST`, as
after any stop.

## Hostname and machine id

Every sandbox has a hostname and a machine id (`/etc/machine-id`) of its own.

- **Hostname.** A new sandbox has the hostname `bx-…`: its id with `-` in place
  of `_` (`bx_01h…` becomes `bx-01h…`). It is set whether the sandbox booted
  fresh or took a [pool VM](server.md#warm-pool), and is not secret. A sandbox
  created before this release keeps the hostname its disk has.
- **Machine id.** The server draws a random 128-bit id (32 lowercase hex
  digits) when it creates the sandbox's row and sends it with every boot of
  that sandbox. It is the same across stop, resume, a resume on another node
  and a move after a node loss. It is new for every fork, every create from a
  share code or a saved snapshot, and every member of a `count` create, so two
  sandboxes never share one by copying a disk. A sandbox created before this
  release keeps the machine id its disk has.

## Memory snapshots

A stop can keep the guest's memory as well as its disk, so the next resume on
the same machine continues where the guest was instead of booting. The three
operations are extensions under `/api/bbraft` (see `api/bbraft-ext.yaml`); the
v1 stop and resume are unchanged. Nothing here shows a key: a snapshot's key,
its sealed form, the machine's key id and the machine itself are never in an
answer.

### Suspend

`POST /api/bbraft/sandboxes/{sandboxId}/suspend`, with the optional body
`{"force": bool}` of the v1 stop. It is the v1 stop with the memory kept: the
same 202 `sandbox.stopping` (200 `sandbox.stopped` for an archived sandbox),
the same stop object and status URL, the same behavior on a repeat (a pending
suspend is returned again), and the same 404. The two share one code path.

Refused before anything is stopped or written, with 409:

| code | why | what to do |
|---|---|---|
| `memory_snapshots_disabled` | the server's setting `-lifecycle.memory-snapshots` is off | turn it on, or stop without `--memory` |
| `memory_not_allowed` | the account has zero data retention on, or the sandbox was created with snapshots off | stop without `--memory` |

Anything the server cannot know beforehand does **not** fail the stop: the
sandbox stops with its disk only, and `GET .../memory` says why (`refused`).

### Read: `GET /api/bbraft/sandboxes/{sandboxId}/memory`

Answers 200 `sandbox.memory` in every state of a live sandbox; another
account's sandbox is 404 like everywhere.

| member | value |
|---|---|
| `memory` | `null`, or `{memoryId, state, sizeBytes, createdAt, keptAt, expiresAt}`. `state` is `pending` (the stop is still keeping it), `kept` or `resuming` (a resume is using it). `sizeBytes` and `keptAt` are `null` until kept. |
| `lastResume` | `null`, or `{restoredFrom}`, `memory` or `disk`: how the last resume started; every resume sets it, with or without a snapshot (`disk` when none was used), and a resume without one leaves `refused` as it was. There is no time: only the last one is kept. |
| `refused` | `null`, or `{reason, during, at}`: the last time a snapshot was not kept or not used. `during` is `suspend`, `resume`, `node` or `erase`. |
| `suspendedCommands` | always an array: while the sandbox has a snapshot, its open commands as `{commandId, command, startedAt}` (`command` is the text the v1 history shows), oldest first; empty without one. They are not lost while the snapshot exists. After it is erased they get the usual margin, counted from the erase; a resume that restores the memory keeps them running, but only when the suspend it restored was the first time the command's machine went away; a command that went through two memory suspends in a row is counted lost at the first (conservative, for now). |

### Erase: `DELETE /api/bbraft/sandboxes/{sandboxId}/memory`

Erases the snapshot and answers 200 with what `GET` returns after it. The key
is deleted before the answer and the machine is asked to drop the file. The
refusal `erased`, during `erase`, is recorded. It is idempotent: with no
snapshot it is 200 as well and records nothing. A snapshot that is `resuming`
is erased too (the machine erases its file at that start anyway). The next
resume boots from the disk; `bbraft resume --from-disk` does this first.

### When a snapshot is used

A snapshot is used **once**: the resume that takes it deletes its key, and a
second resume boots the disk. It expires at the shorter of
`-lifecycle.memory-expiry` and the server's stopped-sandbox retention and, with an object store, its data retention. A resume boots
from the disk, never from the memory, and records why in `refused`, when any
of these holds: another machine type or size, a change of the environment pin
or of the env (or `noEnv`), a resume on another node, zero data retention
turned on, a sandbox with `snapshots: false`, or the setting turned off. A snapshot past its expiry is refused at the resume
(`expired`) even when the reaper has not erased it yet, and zero data retention
is read again at the resume (`not_allowed`).

### Reasons

`refused.reason` is one of the server's own or the node's. An unknown node
reason is shown as it is.

| reason | during | meaning |
|---|---|---|
| `unsupported` | suspend | the node can't keep memory (no feature or key, or `SuspendVM` not implemented) |
| `disabled` | suspend, resume | the setting was off when the job ran or the resume came |
| `not_allowed` | suspend, resume | zero data retention, or snapshots off, when the job ran |
| `no_key` | suspend | the node's live key is not the one the snapshot was made for; no memory was sent |
| `version` | resume | the node's key or its QEMU, CPU model or machine type changed since; also the node's own, at its start |
| `elsewhere` | resume | the resume runs on another node |
| `resources` | resume | the resume changes the machine type or size |
| `environment` | resume | the resume changes the environment pin or the env, or the sandbox is `noEnv` |
| `other_person` | resume | somebody else than the person who suspended the sandbox resumes it |
| `interrupted` | suspend, resume, node | the suspend or the memory resume did not finish, or a node restart cut a load |
| `not_running` | suspend | the sandbox was not running when the suspend came (stopped already), so there was no memory to keep |
| `not_kept` | suspend | the machine stopped without keeping the memory and said no reason |
| `erased` | erase | the owner erased it |
| `deleted` | erase | the sandbox was deleted |
| `environment_deleted` | erase | an environment the memory had (any version of it) was deleted |
| `git_credential_deleted` | erase | a git credential of the account was deleted and the sandbox had git access |
| `environment` | erase | an `upgrade` moved the stopped sandbox to another environment version |
| `not_allowed` | erase | zero data retention was turned on |
| `sharing_changed` | erase | the sandbox was shared or made private |
| `expired` | erase | the snapshot's expiry passed, or the stopped sandbox's data expired or was deleted for retention |
| `evicted` | erase | the stopped sandbox's disk left its node (disk pressure, rebalance, a lost node) |
| `elsewhere` | erase | the sandbox was moved to another node when its node was lost |
| `node_gone` | erase | the snapshot's node was forgotten |
| `node_disabled` | erase, suspend, resume | the snapshot's node has memory snapshots turned off (it reports no `memory_snapshots`: a budget of 0, its key helper failing, or an older node), so it keeps none; the server records this itself |
| `version` | erase | the node reported another memory key than the one the snapshot was made for |
| `interrupted` | erase | the suspend or the memory resume ended without finishing, or the node no longer holds the snapshot |
| `failed`, `hydrating`, `nested_kvm`, `no_space`, `guest`, `save_failed` | suspend | the node could not keep it: the VM had failed; its disk was not all local; the guest uses KVM; no disk or snapshot budget; the guest agent could not prepare; the save failed |
| `missing`, `epoch`, `corrupt`, `load_failed` | resume | the node had no such snapshot; the disk changed since; the file failed authentication; QEMU did not load it. `resources`, `version` and `guest` also come from the node here. |

### Deliberate differences

A command that was running when the sandbox was suspended shows `running` in
`/api/v1` (history and process status): the closed status enum has no value
for it. The list of suspended commands is under
`/api/bbraft/sandboxes/{sandboxId}/memory`, as `suspendedCommands`.

## Fork

`POST /sandboxes/{sandboxId}/fork` creates a new sandbox on a new snapshot
chain from one generation of the source's. It answers `202` with
`type: sandbox.forking`, `status: forking` and the fork as `sandbox`; the
source is never modified and keeps running.

A fork is a queued job, not a synchronous copy. For a ready source the job
takes a fresh generation under the source's own guard before the fork boots, so
the fork sees every file written before the call (the response can arrive
before that cut finishes). A stopped (archived) source contributes its latest
completed generation and is not snapshotted again; the job records that
generation, so a fork always restores the data the client was answered for.

The fork starts on a placed node, preferring the source node, and its disk is
the larger of the requested type's and the source's, so a fork never shrinks
the disk. It inherits the source's type and env unless the request sets `type`
or `env` (an empty `env` object means no env; the source's env is never
exposed, only copied inside the control plane). It never inherits the source's
labels or TTL: `ttlSeconds` defaults to one hour and `null` disables auto-stop.
`failFast` answers `503 no_ready_machine` when nothing can be placed right now;
without it, an unplaceable fork is `503 out_of_capacity`. An `Idempotency-Key`
makes a retry return the same fork.

Refusals: a source created with `snapshots: false` answers `409
snapshots_disabled` (and so does any fork when the installation has no object
store), stopped data past retention answers `409 snapshot_data_expired`, a
starting source `409 sandbox_resuming`, a stopping one `409 sandbox_stopping`,
a source with no completed generation or a failed one `409 fork_failed`, a
`type` whose disk cannot hold the source's data `409 type_too_small`, and a
foreign or deleted source `404 not_found`. If the fork's own cut or restore
fails, the fork ends in state `error` with reason `fork_failed` and its
reserved capacity is released. `environment` names another environment than
the source's (an unknown name is `400 unknown_environment`). `monitoring: false`
makes the fork a sandbox with monitoring off, `monitoring: true` makes it one with
monitoring on, and omitted it keeps the source's setting (see
[Monitoring](#monitoring)).

### Fork from a snapshot

`POST /api/bbraft/snapshots/{snapshotId}/fork` is the same fork from one named
snapshot (an `id` from the snapshot listings) instead of the sandbox's current
state. It exists to go back to a state from before a crash or a mistake: the
fork restores exactly that snapshot, not the newest one and not a fresh cut of
a running source. The body, `Idempotency-Key`, quota and rate limit headers,
limits and answers are the fork's above; the sandbox the snapshot belongs to is
the source. It is described by `api/bbraft-ext.yaml`.

The state of the source does not matter: a snapshot never changes and the fork
does not touch the source, so it works while the source is running, starting,
stopping, stopped or in `error`. The job pins the snapshot at admission, so
nothing that happens to the source afterwards (a resume, an expiry) changes
what the fork restores, and the chunk collector keeps it until the fork has
restored its whole disk and has a snapshot of its own. The same holds for the v1 fork of a stopped source: if the source is resumed
before the job runs, the fork still restores the generation the client was
answered for, not a fresh cut.

The disk rule is judged by the snapshot alone: `type_too_small` when the type's
disk is smaller than the snapshot's disk, whatever disk the source has grown to
since; an omitted `type` is the source's. The idempotency hash covers the
snapshot id, so one key with another snapshot is `409 idempotency_key_reused`
and a fork from the sandbox and a fork from a snapshot never answer each other.
A retry of an accepted fork answers its first result even after the snapshot
was purged.

Refusals: an unknown, malformed or foreign snapshot id, or one of a deleted
sandbox, is `404 not_found`; a snapshot that was deleted or purged, or whose
sandbox's data expired, is `409 snapshot_data_expired` (also when a purge wins
the race with the admission); a snapshot that is not completed is `409
fork_failed`; no object store or a sandbox created with `snapshots: false` is
`409 snapshots_disabled`.

## Error codes by status

Besides the statuses each operation documents for its own requests, every
operation may answer:

- `429 IP_RATE_LIMIT_EXCEEDED`, with `Retry-After`, when one client address is
  over the [per-address request limit](quotas.md#per-address-request-limit).
  This includes the `/api/bbraft` extensions.
- `500 http_500` for an internal control-plane fault.
- `401 unauthorized` for a missing, unknown or revoked API key (one answer for
  all three), and, for a scoped key, `403 api_key_expired` once the key has
  expired and `403 api_key_action_forbidden` when the key does not hold the
  operation's action. Any authenticated operation may answer these, so the
  per-operation tables do not list them. A key is read on every request: a
  revoke or an expiry applies to the next one.
- `403 api_key_org_forbidden` for an organization key on a route of the
  account itself that is not open to organization keys (see
  [organization keys](api-keys.md#organization-keys): deny by default, with the
  list of open routes), and
  `403 api_key_org_mismatch` for one whose request names another wallet.
- `403 api_key_sandbox_forbidden` on every sandbox and environment route for a
  key whose [limits](api-keys.md#what-a-limited-key-reaches) do not cover the
  target, and on the key routes for a sandbox or environment the creating key
  does not reach.
- On a sandbox of an organization: `403 sandbox_private` or `403 owner_only` for
  a member who sees it and may not do this
  ([who may do what](orgs.md#who-may-do-what-with-a-sandbox)). A sandbox the
  caller cannot see is `404 not_found`. These answers come before the ones about
  the request's body or the sandbox's state.
- Where a request picks a wallet ([which routes do](orgs.md#picking-the-wallet)):
  `403 not_org_member` for an
  organization that does not exist or that the caller does not belong to (one
  answer for both), `409 ambiguous_org` for a name that two of the caller's
  organizations share, and `403 org_suspended` for a suspended organization.
- On an organization's [environments](environments.md#environments-of-an-organization):
  `403 forbidden` for a member who writes one, `404 not_found` for one its access
  list leaves the caller out of, and `403 environment_forbidden` for a create,
  resume, fork or recovery that would use such a one.
- An open command stream, process attach or event stream reads its key again
  every 10 seconds and ends, within 15 seconds of a revoke or an expiry, with an
  `error` frame whose `error` is `api_key_revoked` or `api_key_expired`. In a
  sandbox of an organization, a teammate's command stream or attach ends in the
  same time with `sandbox_private` once they may not use the sandbox any more, or
  the command they follow became private.
- `502 sandbox_direct_failed` when the node or guest did not complete the call
  (commands, detached command status/attach/stop, the eight file operations
  and `sshKey`). For writes and other mutations the call may or may not have
  taken effect, so `retryable` says whether a retry is safe.
- `503 out_of_capacity` (synchronous command only) and
  `503 ssh_host_key_unavailable` (`sshKey`), both with
  `error.details.retryAfterSeconds`.
- `503 sandbox_busy` (`stop`, `resume` and `deleteSandbox`) when other work on
  the sandbox held it for longer than the control plane waits for it. Nothing
  was changed: send the same request again after `Retry-After` seconds (2),
  which `error.details.retryAfterSeconds` repeats; `error.details.retryable` is
  `true`. A resume that finds no machine still answers `503 no_ready_machine`.
  Any other database fault, a deadlock included, stays `500 http_500`.
- For file operations: `401 unauthorized`, `404 not_found`, and `409` with one
  of `machine_not_running`, `sandbox_not_ready` or `sandbox_starting` (the
  latter after a 60-second wait for a starting sandbox).

`create` additionally answers `400` with `invalid_json`, `invalid_env`,
`invalid_name`, `invalid_query`, `unknown_environment`, `invalid_files`,
`invalid_setup_script`, `count_requires_from` (a batch without `from`), `count_with_fail_fast`,
`invalid_hosted_ports`, `count_with_hosted_ports`,
`fail_fast_with_hosted_ports`, `ttl_limit_exceeded`, `not_org_sandbox` (`shared` in
a personal wallet) or `environment_required` (a key limited to several
environments, and none named); `404 snapshot_not_found` for a missing, foreign
or not-ready saved snapshot or share code; and `409 hosting_disabled` for
`hostedPorts` on a server without an edge domain.
`hostPort` answers `400` with `invalid_json` or `invalid_hosted_ports` (the
51st port), `404 not_found` and `409 hosting_disabled`.
`share` and `unshare` ([Sharing a sandbox](orgs.md#sharing-a-sandbox-and-taking-it-back))
read no body and answer `400 not_org_sandbox` for a personal sandbox,
`403 owner_only` for a member who did not create it, `404 not_found` and
`503 sandbox_busy`. A share that wipes nothing says so in its `message`;
`POST /api/bbraft/sandboxes/{sandboxId}/share` with `{"wipe": true}` is the same
share with a wipe, and also answers `400 invalid_json`.
`sshKey` answers `403 forbidden` when a [policy](accounts.md#policies) denies the
caller port forwarding over SSH and the sandbox's guest is too old to refuse it
for the key. It answers `403 sandbox_private` also when the caller loses the use
of the sandbox while the key is being added. The key is removed again both times.
`desktop` answers `400` with `invalid_json` or `invalid_query` (a `vnc`
value other than `1`, an unknown `theme` or any other query parameter),
`404 not_found`, `409` with `sandbox_not_ready` (every state but `ready`,
`idle` and `running`), `hosting_disabled` or `desktop_unavailable`, and
`502 sandbox_direct_failed` (retryable) when the node call fails.
`resume` answers `400` with `invalid_json`, `invalid_env` or
`unknown_environment`, and `409` with one of `conflict`,
`sandbox_not_ready`, `sandbox_resuming`, `sandbox_running_stop_first`,
`sandbox_stopping`, `snapshots_disabled`, `type_too_small`,
`snapshot_data_expired` or `resume_failed`. A starting sandbox is reported as
`409 sandbox_starting`. `recover` answers `404 not_found` for a missing or
foreign sandbox and `409` with one of `no_machine`, `too_soon`,
`sandbox_is_reachable`, `recover_unsupported` or `reset_failed`; an
asynchronous reset that fails for good records `recover.reset_failed` with
the fixed `reset_failed` code. `fork` answers `400` with `invalid_json`, `invalid_env`,
`invalid_query` or `unknown_environment`, `404 not_found` or
`snapshot_not_found`, and `409` with one of `conflict`, `fork_failed`,
`snapshots_disabled`, `snapshot_data_expired`, `type_too_small`,
`sandbox_resuming`, `sandbox_stopping`, `idempotency_in_progress` or
`idempotency_key_reused`; its `503` carries `no_ready_machine` or
`out_of_capacity` with `error.details.retryAfterSeconds`.
The per-sandbox snapshot routes and the three share operations answer `404
not_found` for a missing, foreign or deleted sandbox or name. The two
paginated lists also answer `400 invalid_query` naming an unknown parameter,
and `latest` takes no query parameters. An unknown or revoked share code is
`404 snapshot_not_found` on a create.

`prompt` answers `400` with `invalid_json`, `invalid_request` (`new` with
`conversationId`, an unknown `provider`, an empty `prompt` or a value over a
limit), `machine_not_running` (a stopped or failed sandbox), `invalid_speed`,
`fast_mode_not_supported` or `ultrafast_not_supported` ([Speed](#speed)), `404
not_found` (the sandbox or an unknown `conversationId`) and `409
sandbox_stopping`. The v1 API also allows `409 provider_not_configured`; this
server never answers it. A prompt for a harness with no credential in the
sandbox is accepted (`202`), and its run fails before the harness starts:
`status` `failed`, with the `provider_not_configured` message (`Prompting is
locked until HARNESS is configured: ...`) as the run's `error` and in its
`prompt` event, and no separate code. The agent server decides that when the
run starts, never from its earlier report, so a config written a second
before the prompt counts; a disabled harness gets its own message first (see
[AI credentials](ai-credentials.md#prompting-without-a-credential)). `PUT /api/bbraft/agent-settings` answers `400` with
`invalid_json`, `invalid_request` or `fast_mode_not_supported`, and `404
not_found`; `agents/activity` `400 invalid_query`. `steer`
answers `400` with `invalid_json`, `invalid_request` or `invalid_query`, `404
not_found` and `409 no_running_turn` with `error.details.reason`. `interrupt`
answers `400` with `invalid_json` or `invalid_query` and `404 not_found`. `events`
answers `400 invalid_query`.

With [quotas](#limits-and-quotas) configured, `create`, `resume` and `fork` also
answer `400 ttl_limit_exceeded`, `403 machine_class_plan_required` and `429`
with `rate_limited` or `limit_reached`; `saveSavedSnapshot` answers `429
limit_reached`. Changing a sandbox's auto-stop with `update` is checked against
the same TTL cap.

`createWebhook` and `updateWebhook` answer `400` with `invalid_json`,
`invalid_name`, `invalid_url` or `invalid_events`, and `409 conflict` for a URL
the account already registered; `createWebhook` answers `409 limit_reached` for
an eleventh webhook. A missing or foreign webhook is `404 not_found`.

The environment operations answer `400` with `invalid_json` (a body that is not
a JSON object, has an unknown or null member, a member of the wrong type, is cut
short or over its [size limit](#environments-secrets-and-repositories)),
`invalid_name`, `invalid_environment` (the configuration breaks a limit or a
rule; the message names the field and the rule, never a value), `invalid_access`
or `ai_proxy_off` (`proxyAiCredentials: true` while the server's proxy mode is
off); `404 not_found` for a missing or foreign environment,
variable, secret file or repository (the same answer for both) and
`404 credential_profile_not_found`; and `409` with `conflict` (`createEnvironment`
with a name that is taken, `selectRepo` without a git credential) or `is_default`
(`deleteEnvironment` of the default or the last environment).

## Files and signed downloads

Inline reads stop at 5 MiB and writes accept at most 5 MiB after decoding;
larger files use the signed URLs. `readFile` reports `413 file_too_large` with
`maxBytes` and, when the node stated the size, `sizeBytes`; `writeFile` reports
`413 file_too_large` without inventing a size. A non-empty directory needs
`recursive=true`, a symlink is removed or moved itself, and `/home/user` and
`/tmp` themselves are refused. Listing sends a 10,000-entry limit and reports
`truncated` when the directory holds more.

`createFolder` with an explicit `mode: "0000"` follows this protocol:
an existing path is stat'ed and its mode is preserved, while a missing path is
created with the node default and then chmod'ed to `0`. A failure of either RPC
is surfaced and never cleaned up, because a concurrent creator may own the
path. A concurrent creator between the missing stat and MakeDir can therefore
leave the directory at mode `0000`; that race is accepted.

Known guest limitation: file operations return `400 invalid_path` when the
user removes read permission from their own `/home/user` or `/tmp` (for
example with mode `0111`). Commands still work.

The signed download URL is bound to one owner, sandbox, canonical path and
expiry, and carries a version, purpose, nonce and HMAC-SHA256 signature over
the download domain. Its key is derived from the installation master secret
with a download-specific HKDF context, so an upload token can never verify as
a download token or vice versa. The receiver is public: the token is the only
credential and is never logged. The first node message is validated before any
HTTP header is written, so pre-header failures are normal error envelopes;
after the headers, a node failure aborts the connection so a truncated body is
never mistaken for a complete file. The response is `application/octet-stream`
with an `attachment` filename and `X-Content-Type-Options: nosniff`.

The public receiver is registered for `GET` only. A wrong method is answered by
the server's ServeMux/safe-defaults layer as `405 method_not_allowed` (the same
behavior as the upload receiver), so a token is never usable through another
method. The handlers also keep a direct-dispatch `405 not_found` guard, which
is covered by the core handler tests.

### Artifacts

`GET /sandboxes/{sandboxId}/artifacts?path=` streams one file of a running
sandbox as `application/octet-stream`, with an `attachment` filename,
`X-Content-Type-Options: nosniff` and `Cache-Control: no-store`. It takes the
paths and the access of `readFile`: under `/home/user` (where a relative path
starts) or `/tmp`, with `file.read`. A starting sandbox is waited for up to 60
seconds; a stopped one is `409 machine_not_running` and is not started. A file
over 50 MiB is `413 file_too_large` with `maxBytes` and, when known,
`sizeBytes`: use a signed URL for it.

The answer has no `Content-Length`, because a live file can change while it is
read. A failure after the first byte, a file that grows past the limit, a key
that is revoked meanwhile and a read of more than 15 minutes cut the connection,
so a truncated body is never mistaken for a complete file.

## SSH access

`POST /sandboxes/{sandboxId}/sshkey` installs one OpenSSH public key through
the node's `AddSSHKey` and returns the `ssh_key.configured` envelope:
`machineIp` (native, unbracketed host), `sshUser` (`user`), `sshEndpoint`
(`host:port`, with IPv6 hosts bracketed by `net.JoinHostPort`) and the public
`hostKey`. The guest installs the user's public key in `authorized_keys`;
the control plane forwards it and does not persist user public or private
keys. Private keys, key options and multi-line values are refused with the
declared `400 invalid_json`. Key material never reaches a log or an error
message.

The endpoint and host key are durable metadata of one boot. They are stored
only after `AddSSHKey` succeeded and the node's answer passed structural host
key validation, and only while the owner-scoped row still has the same node
and lifecycle generation. `get` and list export `sshEndpoint` as a
nullable field only in `ready`, `idle` or `running`; it is an explicit `null`
before the first successful call. A stop, resume or terminal error clears the
pair in the same fenced state change, and a late response from the previous
boot cannot restore it. After a resume the endpoint stays null until the next
successful `sshKey` call refreshes it. `DELETE` does not clear the metadata;
it makes the whole owner-scoped row invisible, so later SSH calls and `get`
answer the normal `404`.

A stopped sandbox or a stale boot answers `400 machine_not_running`,
never a `409`. An unavailable host key answers `503
ssh_host_key_unavailable` with `retryAfterSeconds: 5` and stores nothing. A
node failure answers `502 sandbox_direct_failed`, non-retryable
for `RESOURCE_EXHAUSTED` and retryable for idempotent causes.

Nodefake returns fixed reference metadata; the test suite proves the API and
metadata contract, never real SSH reachability.

## bbraft extensions

Extensions live under `/api/bbraft` and never add fields to `/api/v1`.
`GET /api/bbraft/info` is authenticated with the same bearer key and returns
the build version plus the command limits this server actually enforces
(`streamMaxSeconds`, `syncMaxSeconds` 600). It exposes no credential, node,
host or account data. The document is `api/bbraft-ext.yaml`. The CLI reads it
for `--timeout 0`, for a positive timeout above 600 seconds (to decide whether
detached execution is available), and for `run` before create (to choose
rolling or legacy TTL). On a legacy server `--timeout 0` sends the returned
`streamMaxSeconds` exactly, never zero. A `404` falls back to 600 with a note
on stderr (a server without the extensions); any other failure or malformed response is an
error, never a silent fallback.

This server also sets `commands.detached: true`, advertising the
detached command start, status, attach and stop operations. The member is
optional: an old server omits it or sends `false`, and a client must then keep
the legacy synchronous/streamed path. Only an explicit JSON boolean `true`
selects detached execution; an absent member and an explicit `false` mean
legacy, while any other JSON kind is a malformed response and is rejected.
With `true` and `--timeout 0`, the command is unlimited: the detached start
omits a timeout entirely rather than sending zero. The 7200-second streamed
cap is unchanged.

`PUT /api/bbraft/uploads/{token}` and `GET /api/bbraft/downloads/{token}` are
the two public signed-URL receivers. Each token is the only credential; the
routes never use bearer authentication, never consult the request `Host` or
proxy headers and answer every token failure with the same `404`. Both are
documented in `api/bbraft-ext.yaml`.

Hosted ports add two routes and raw ports three:

| Method and path | Does |
|---|---|
| `GET /api/bbraft/sandboxes/{sandboxId}/hosts` | list [hosted ports](#hosted-ports), without tokens |
| `DELETE /api/bbraft/sandboxes/{sandboxId}/hosts/{port}` | hide one |
| `POST /api/bbraft/sandboxes/{sandboxId}/ports` | open a [raw port](#raw-ports) |
| `GET /api/bbraft/sandboxes/{sandboxId}/ports` | list raw ports |
| `DELETE /api/bbraft/sandboxes/{sandboxId}/ports/{protocol}/{port}` | close one |

Git credentials and repositories add these (see
[Environments](environments.md#repositories-and-git-credentials) for what they do,
the limits and the answers):

| Method and path | Does |
|---|---|
| `GET /api/bbraft/git-credentials` | list git credentials, never a token |
| `POST /api/bbraft/git-credentials` | save a credential for a host |
| `DELETE /api/bbraft/git-credentials/{credentialId}` | delete one |
| `POST /api/bbraft/repositories` | register a repository by https URL |
| `POST /api/bbraft/sandboxes/{sandboxId}/git-credential` | a sandbox's git asks for its token; guest calls only |
| `POST /api/bbraft/sandboxes/{sandboxId}/agent/hello`, `.../agent/events` | the agent server's hello and event batches; guest calls only |
| `GET`, `PUT /api/bbraft/agent-settings` | the account's [agent settings](#agent-settings): default harness, model and fast choices |

The setup of a sandbox adds one (see
[Environments](environments.md#reading-the-setup-of-a-sandbox)):

| Method and path | Does |
|---|---|
| `GET /api/bbraft/sandboxes/{sandboxId}/setup` | the latest start's secret files left out, clones and setup scripts, with their reasons; owner only, `no-store` |

`GET /api/v1/repos` lists the account's repositories grouped by owner (operation
`repos`). Its errors beyond the common ones: `409 conflict` (no git credential),
`409 git_credential_rejected`, `502 github_unavailable` and `503
github_rate_limited` with `Retry-After`.

## CLI behavior

The CLI covers sandbox create, list, info, rename, extend, stop, resume, exec,
run, push, snapshot, ssh, scp and delete. The tests validate every captured
success and error response against `api/bbraft-v1.yaml`, and against
`api/bbraft-ext.yaml` for the extension responses; production handlers are not wrapped in a full-spec
validator at runtime.

`stop`, `resume` (also with `--no-wait`) and `delete`, and the delete that ends
a `run`, send their request again when the answer is `503 sandbox_busy`, after
its `retryAfterSeconds`, and only then: `no_ready_machine` and every other
answer are reported at the first try. The repeats stay inside the command's
wait limit (the cleanup limit for `run`); a sandbox that is still busy at the
end is reported as `sandbox_busy`, not as a timeout, and an interrupt ends the
wait at once. A resume that waits for ready keeps one limit for the whole
command, repeats included. Output and JSON events are those of a request
accepted at the first try.

The scripted invocation agent harnesses use keeps working:

```sh
bbraft exec <id> --timeout 0 --stream --json -- bash -lc '<command>'
```

It emits the legacy JSON Lines shapes `{type:"stdout"|"stderr",data}` and
`{type:"exit",exitCode}` and returns the remote process status. A positive
timeout at or below 600 seconds is synchronous unless `--stream` is set; `run`
always requests streamed output. The CLI reads the metadata for `--timeout 0`,
for a positive timeout above 600 seconds and once before a `run` create. On a
server that advertises `commands.detached`, `--timeout 0` is unlimited and the
detached start omits a timeout entirely; above 600 seconds the command uses a
detached start with that local timeout. Either way it is started exactly once
and followed through attach. On a legacy server `--timeout 0` sends the
returned `streamMaxSeconds` exactly. The CLI never re-POSTs a command after an
ambiguous start. A server without the info endpoint falls back to the legacy
600-second stream with one stderr note; a valid response without `detached`
(or with `false`) keeps the legacy streamed path with the returned cap. A
malformed metadata response is an error.

Cancelling a transparent long command stops the known remote process through
`stopCommand` before exiting 1. Cancelling an explicit `exec --attach` exits
130 and leaves the detached process running. A cancelled `run` also exits 130.
`exec --kill` is idempotent: an already ended process answers 200 with
`signaled: false`.

`ssh` and `scp` manage `~/.ssh/bbraft_ed25519` with safe permissions and no
overwrite, install its public key through `sshKey`, pin the returned host key
for one invocation (never a shared `known_hosts`), and execute the local
OpenSSH client with an argument vector. Their CLI tests use a fake API and a
local pseudo-terminal; they prove key handling, host-key pinning, argv
quoting, terminal handoff and subprocess exit codes, but not real SSH
reachability. That remains a node and guest responsibility.

Known limits:

- No CLI command for file search or find/replace (the API has them), and no
  dashboard. Detached commands are reachable through status,
  attach and stop only.
- File operations return `400 invalid_path` when the sandbox user removes read
  permission from their own `/home/user` or `/tmp` (for example mode `0111`);
  commands still work. The `mode: "0000"` createFolder race is
  described under [Files and signed downloads](#files-and-signed-downloads).
- Without an object store, stop and resume keep the retained disk on the
  same node. There is no cross-node or empty-disk fallback; a confirmed
  missing disk ends in the terminal `vm_missing` error. With one, resume may
  move to another node from the last completed snapshot
  ([Resume on another node](#resume-on-another-node)).
- A saved-snapshot restore pin is held until the restore is ready, a confirmed
  outcome proves the retained disk is settled (a confirmed archived stop or a
  terminal missing-disk stop), or cleanup is confirmed. A cancelled or failed
  HTTP request does not release it early; a lease expiry eventually recovers
  it.
- Signed receiver tokens are bearer-equivalent secrets. The API role omits
  them from its logs; any access log in front of the API MUST redact the
  receiver token path segment.

## Behavior notes

1. **Streamed commands may exceed 600 seconds.** Synchronous commands keep the
   1–600 second range. `stream: true` accepts up to
   `commands.stream-max-seconds` (default 7200) so long jobs can run. On a
   server without detached commands `bbraft exec --timeout 0` uses that cap; on
   a server advertising `commands.detached`, `--timeout 0` runs detached with
   no timeout.
2. **Stopped sandboxes are deleted after a configurable retention.** An
   archived sandbox's retained disk is deleted with the sandbox (an ordinary
   explicit deletion through the normal deletion path) once it has been
   stopped longer than `-lifecycle.stopped-retention-seconds`, default seven
   days without an object store and `0` (off) with one, zero never. With an
   object store the data expires first at
   `-lifecycle.data-retention-seconds` (default fourteen days, zero never) and
   the row stays until an explicit `DELETE`
   ([Data retention](#data-retention)). A resume of a sandbox whose retained
   disk the node confirms missing ends in a terminal error; bamboo-raft never
   silently boots an empty replacement disk. Likewise, a stop whose target VM
   and disk are confirmed missing after the initial boot settled ends in the
   fixed `vm_missing` failure instead of retrying forever; the row and stop
   stay queryable and a normal `DELETE` still works.
3. **Reaching `ttlSeconds` archives the sandbox** (a durable stop with the disk
   kept), and `ttlSeconds: null` disables auto-stop.
4. **A create may be faster.** A create from the base image at a standard size
   (`small`, `default`, `large`, `xlarge`) may take a VM the server booted
   ahead of time ([Warm pool](server.md#warm-pool)) instead of booting one. The
   request, the response, the events and the sandbox's state history are the
   same either way; only the time to `ready` changes. Creates from a snapshot,
   forks, share-code creates, creates that host ports and `count` creates
   never take one.

## Command history

`GET /sandboxes/{sandboxId}/command-history` lists the sandbox's commands,
newest first (a command that is still starting is not listed). `mode` takes a
comma-separated list of `sync`, `stream`, `detached`, `process` and
`commands` (`commands` stands for `sync`, `stream` and `detached`); without
`mode`, every mode is listed, process records included. `q`
matches a substring of the command text, case-insensitively (at most 200
characters), `limit` is 1 to 100 (default 20) and `cursor` is the opaque
`nextCursor` of the previous page. A cursor continues after the last row it
named, so rows added meanwhile (they are newer) never move or repeat a row.
An unknown or repeated parameter is `400 invalid_query` naming it. A page is
also bounded by size: it holds at most 1 MiB of the rows' text (command, cwd,
log paths and the like), and at least one row, so it can end before `limit`
rows with a `nextCursor`; follow the cursors until it is `null`. A command's
`cwd` is at most 4096 bytes: a longer one is `400 invalid_json` at the start of
the command (all three modes), before anything is recorded or run. A path a node
reports for a process (its cwd and the two log paths) is held to the same rule
(valid UTF-8, no NUL, at most 4096 bytes): one that is not is left out of the
answers and the record, and the command is still started. The same goes for
the signal name of an exit (storable text of at most 32 bytes, else left out of
the answer; `success` and the status do not depend on it), and the status answer
gives the node's text of the command only when it is at most 1 MiB and agrees
with the command the record holds, otherwise the record's.

A foreign, deleted or unknown sandbox or command, and an id that is not
shaped like one, give the same `404`. A sandbox with monitoring off answers
`409 monitoring_off` for all three operations, before anything is read.

**Logs.** `GET .../command-history/{commandId}/logs` takes `stream`
(`stdout` default, or `stderr`), `offset` (raw bytes, default 0), `limit`
(1 to 1048576 bytes, default 1048576) and `encoding` (`utf8` default, or
`base64`). The answer carries `offset`, `nextOffset`, `size`, `done` and
`data`. A client reads the whole output by sending each `nextOffset` back as
the next `offset` until `done` is true.

- Output is read from what the server has stored first, and only then, for
  the rest, from the node's journal of the running or just ended command. The
  guest is never read. A node that is down or too old gives what is stored,
  with `done: false` unless the stored output is complete.
- `size` is the number of bytes the stream has produced so far as far as the
  server knows, gaps included; it can grow while the command runs.
- `done` is true only when the command has ended, its output is complete and
  `nextOffset` equals `size`. An `offset` past the end of output that is
  complete (or that the node confirms) returns no data, with `nextOffset` at
  the end. While the output is not complete and the node can't be asked (it is
  down, too old, or no longer holds the journal), nothing proves where the end
  is: the answer has no data and `nextOffset` is the offset that was asked, and
  the client asks again later.
- **Gaps.** Output the server could not keep (a cap was reached, a node was
  lost, the output was never captured) is a gap: bytes that exist in the
  numbering but are not readable. A page never spans a gap. A read inside a gap
  continues at the gap's end, so `offset` in the answer can be larger than
  asked; a command that was never captured reads as one gap.
- A stored piece that cannot be read or decoded is `500`, never empty data.
- **Limits on reads.** At most 8 logs reads run at once in the server, and 4
  for one account; a read counts while its bytes are read and decoded, not while
  they are sent to the client. A read that finds no place waits up to 5 seconds
  and then answers `429 rate_limited` with `Retry-After: 1`; one account's
  waiting reads never keep another account's out. The server gives the client
  30 seconds to take each piece of an answer, as for a sync command, and the
  whole answer 10 minutes.
- `base64` is exact: it carries the raw bytes. `utf8` replaces each run of
  invalid bytes with one U+FFFD, so the text can be shorter than the bytes,
  and `nextOffset` counts raw bytes, never characters: continue with it, not
  with the length of `data`. A rune cut by the end of the page, or still
  arriving, is not consumed until it is whole (unless the output is complete);
  a rune that stays cut because of a gap or the end of the output becomes
  U+FFFD. A reader that follows `nextOffset` always progresses, also with
  `limit=1` before a multi-byte character.

**How long records are kept.** A command record and its stored output are
kept for 90 days after the command ended (`sync`, `stream` and `detached`
commands, `-logs.command-retention-days`) or 72 hours (process records, the
sandbox's setup scripts, `-logs.process-retention-hours`). The time counts from
the end of the command, or from the last change of a `lost` record that has no
end time. A command that is still running is never cleaned up. The cleanup runs
hourly in the `logs` role, so a record can outlive its limit by about an hour;
the objects that held its output are deleted by the collector's own sweep up to
a day after that. Once a record is cleaned up its command is `404`, and a gap
never turns into data. Neither retention can be turned off. Command text and
output never appear in server logs.

The server reads stored output objects from the object store, so every role
that serves the API needs the object store settings ([Deploying](deploy.md)).

### How a command becomes a record

- **When the row is written.** A sync or stream command gets its row (status
  `starting`, not listed) before the node is called, and `running` once the
  node says it started. The `commandId` is in the sync answer and in the
  `started` frame of a stream; a detached start answers it with the process id.
  The detached retry after an ambiguous failure keeps both ids.
- **The end.** The row's final state comes from how the command ended: it
  exited (`exited`, or `timed_out` for its timeout, or `killed` when a signal
  ended it), or its caller went away (`killed`), or the machine it ran in
  stopped or died (`lost`). The first final state wins, whether the API or the
  output collector writes it first, and what the API writes still lands when
  the client has already gone.
- **`api` dies during a command.** The command's caller is gone, so the node
  kills it and its record says `killed` with `outputTruncated`. When the node
  process or its VM dies instead, the record says `lost`. (A `kill -9` of the
  `api` role during an Exec therefore reads `killed`, not `lost`.)
- **Output kept.** The sync answer holds the first 8 MiB of each stream; beyond
  that `stdoutTruncated` or `stderrTruncated` is set and the exit code is still
  the command's own. The answer can be cut earlier, when the server's memory
  for sync answers is used up (`-commands.sync-memory-mib`, see the server
  guide): the command is not refused or slowed, the answer is a prefix of the
  output and says so in the same flags. A command that was cut stays cut: later
  output is not added, and its other stream gets no more memory either. The
  history holds the rest on nodes that journal output; a cut by the budget
  alone does not set the record's `outputTruncated`. Each stream of each
  command keeps its first 64 KiB whatever the budget, and one account takes at
  most half of it. The server gives a client 30 seconds to take each piece of
  an answer (up to 16 KiB of output, up to 96 KiB of JSON when every byte is
  escaped) and drops one that takes longer: a client that reads less than about
  3.3 kB/s in that worst case (about 0.55 kB/s for plain text) is cut. The
  whole answer has a limit too, 10 minutes from when it starts to be written
  (whichever comes first), and what it holds is given back to the budget when
  it ends. The frames of a streamed command have the same 30 seconds each (the
  deadline is taken back after each frame, so a quiet stream is not cut); a
  client that stops reading a stream ends the command as one that went away
  does. A node
  that does not journal output (it predates the `command_output` capability)
  gives a record with `outputTruncated: true`: the history has no output for
  it, and the logs read as one gap.
- **Monitoring off.** No history row is listed and no output is captured; the
  command text is not stored. A detached command keeps a row for status by
  process id, without its text, and `stopCommand` answers `command: null`. The
  row has the working directory, because `commandStatus` answers it: the one the
  request named, until the node reports the one the command runs in. It is
  what the answer's `cwd` falls back to when the node reports none that can be
  shown.
- **Rows nobody finishes.** A row would stay `running` for ever when its `api`
  process died before the end was recorded, when its node never came back, or
  when the link to the node broke after the command started and the node does
  not journal output: the caller got an error and nobody else will write the
  end. A periodic sweep marks such a row `lost`: when its sandbox no longer
  runs or came up again after the command started, and, for a command that
  was not captured, also when it is older than the longest timeout a command
  may have (the stream cap, 2 hours by default) plus a margin, not its own
  timeout. A
  captured command is only swept after the sandbox has been in that state for
  24 hours, because its node may still hold the output; the output collector
  can still append to and finish a row the sweep marked `lost`.
- **Output that never arrives.** The logs of every captured command end: `done`
  becomes true even when the node that ran it is gone. A second sweep looks at
  commands that ended 24 hours ago or more (or still read `running` 24 hours
  after the longest timeout) and whose output is not complete. It ends the
  output when the node says that it holds none, when the node has been away (or
  without the `command_output` capability) for 24 hours, or when it was removed
  from the install. What is known to be missing becomes a gap with reason
  `lost` and sets `outputTruncated`; a final status stays as it is, and a row
  that was still open becomes `lost`. Output that arrives after that is
  discarded. A detached command may run for as long as its VM does, so it only
  becomes `lost` when its sandbox stopped or came up again, as above, or when
  its node was removed from the install.

## Process list

`GET /sandboxes/{sandboxId}/processes` answers `process.list` with `live`,
`sampledAt`, `total` and `processes`. It is never cached (`Cache-Control:
no-store`).

| The sandbox | `live` | The list |
|---|---|---|
| running, and its node and guest answer | `true` | every user-space process read now, busiest first, at most 500, all fields; `commandId` is `null` unless the process is one of the sandbox's captured commands |
| not running (stopped, starting, in error) | `false` | the last sample, at most 12 processes |
| running, but the node has no such feature, the guest is too old, nobody answers within 10 seconds or the VM is not ready | `false` | the last sample, as above |
| no sample, or the last one is older than 7 days | `false` | `sampledAt: null`, `total: 0`, `processes: []` |

A stored sample has only `pid`, `cpuPercent`, `memoryMB` and `command` (120
characters); `parentPid`, `user`, `startedAt` and `commandId` are left out. A
sample from an earlier run of a sandbox that is running again, and has not
answered yet, is shown with `live: false` and its own `sampledAt`. A live
`startedAt` is left out when the guest gave a time that cannot be one.
`memoryMB` is the resident memory in MB of 1048576 bytes (a MiB), not
rounded, so 1572864 bytes are `1.5`. A stored `sampledAt` is the node's clock
at most the server's: a node whose clock is ahead has its samples stored with the
server's time (so they can never hold back a later one), and a sample with no
time, or one older than 7 days, is dropped. An older sample never replaces a
newer one of the same node, with one exception: when the node's clock was set
back, its samples are stored again once the last one was stored 90 seconds ago,
and `sampledAt` then goes back with the clock.

The guest is not trusted: names are valid UTF-8 without NUL, numbers are
finite and not negative, and the lists are bounded before they are stored or
sent. A foreign, deleted or unknown sandbox, and an id that is not shaped like
one, give the same `404`. A sandbox with monitoring off answers `409
monitoring_off` before anything is read. The server keeps the last sample of
each sandbox for 7 days and polls every node that supports it every 30 seconds
(see [Monitoring](#monitoring)).

### Monitoring

`monitoring` is a member of create (default `true`) and of fork (omitted: the
source's setting), and the sandbox object shows it. It is set when the sandbox is
created and has no other way to change; a resume keeps it, also on another node.

A copy of a sandbox, a saved snapshot or a generation, has the setting the
sandbox had when the copy was accepted. A create `from` a copy of the same
account that does not name `monitoring` takes that setting, so a sandbox made
from a saved sandbox with monitoring off has it off too; the account's own share
code counts as the same account. An explicit `true` or `false` always wins. A
create from another account's share code gets the default, `true`, whatever the
source had, and no answer tells what that was.

The v1 API's `409 monitoring_off_for_account` (an explicit `true` while the
account default is off) never answers here: there is no account default yet.

A sandbox with monitoring off keeps nothing: no sample, no command history, no
captured output, no command text. The node reports it like any other
sandbox, and the server drops its sample before anything looks at it. The
detached-command row such a sandbox keeps, so that a status by `processId`
works while it runs, has no command text (it has the working directory, see
[Command history](#command-history)) and is removed when the sandbox
stops, fails or is deleted. While the sandbox is stopped a status by
`processId` answers `409 sandbox_not_ready`, as every status of a stopped
sandbox does; after a resume the old `processId` is `404`. A command line
can hold a secret: it is in a sample and in an answer, never in a log, an error
or an event.

## Streamed command UTF-8 boundaries

Node `Exec` events have a frozen frame order. The HTTP stream preserves each
output stream's own chunk order, but not a cross-stream byte order, because a
UTF-8 rune split across node chunks is completed before it can be emitted.
The boundary policy is:

- At most 3 pending bytes are carried per stream (the incomplete suffix of a
  rune). Complete runes are emitted as soon as their final byte arrives.
- `stdout` and `stderr` frames each preserve their own stream's order. A later
  other-stream frame may therefore precede a rune that is still incomplete;
  there is no cross-stream byte-order promise.
- At `exit` or `error`, any remaining invalid or incomplete tail is emitted in
  the original node-event receive order, with invalid bytes replaced by
  U+FFFD.
- The node `Exec` event ordering itself is unchanged; this is only how the
  HTTP decoder handles split UTF-8.

## Process ids

A detached command's `processId` is a positive 32-bit unsigned integer. It is
unique within its sandbox and never used again there, also when the start
failed. It is an identifier, not a count: ids go up, but they are not
consecutive across a sandbox's whole life, and clients must not assume that the
first one is 1 or that an id is small.

A sandbox with a disk of its own begins at 1. One whose disk is a copy (a fork,
or a sandbox created from a saved snapshot or a share code) begins at a large
number, about the unix time of its first detached command. Its disk still holds
the logs of the source's processes under `/home/user/.bbraft/processes`, named
by the source's ids, so the copy uses none of those. A copy made before the
server knew this rule changes from small ids to large ones once. When a sandbox
has used the last id, 4294967295, it starts no more detached commands.

## Attach byte offsets and reconnect

The attach stream uses raw guest log byte offsets, never rune or character
counts. Cursors advance only when a frame has been fully written and flushed.
Until then, complete output already received from the node and any incomplete
trailing rune are replayed from the last flushed offset, so a reconnect or
retry never loses or repeats a byte.

- `stdout`/`stderr` `nextOffset` advances by all raw bytes consumed into that
  frame, including invalid bytes that become U+FFFD. A client must continue
  with the offset, not with the decoded string length.
- A chunk larger than the 1 MiB HTTP frame bound is split on rune boundaries
  into several frames; each frame advances `nextOffset` and only a fully
  flushed frame advances the reconnect offset.
- At a validated `exit`, the remaining incomplete tail is flushed with U+FFFD
  and the exit reports the raw end of both logs.
- At `reconnect`, `error`, or an EOF without the node's exit event, pending
  bytes are preserved and both offsets point at the last emitted byte. Opening
  the stream again at those offsets replays the pending bytes and completes a
  split rune exactly once.
- Heartbeats arrive after 15 seconds without another line. The stream ends
  with one `reconnect` after ten minutes even mid-chunk; a fresh write deadline
  is used for that frame, not an expired frame deadline.

## Current limits

These are omissions, not changes to the operations we do implement:

- **Detached commands and reconnect now ship.** `detached: true`,
  `commandStatus`, `attachCommand` and `stopCommand` are implemented above.
  The legacy synchronous/stream command behavior and its 7200-second stream
  cap are unchanged. `command-history` and the process list have their own sections.
- **Saved snapshots follow the object store.** With an object store a saved
  snapshot pins a completed generation; without one it keeps a frozen disk on
  one node. A source sandbox can be deleted without deleting the saved state,
  and saved snapshots never expire: see
  [Saved snapshot behavior](#saved-snapshot-behavior).
- **No billing; organizations are partial.** Plans, money wallets and spending
  limits are not implemented; `cost`, `deletedCost` and
  `GET /sandboxes/{sandboxId}/usage` report [machine time](#machine-time), kept
  365 days by default, and nothing is charged. Sandboxes and snapshots use an
  organization's wallet ([Organizations](orgs.md)), and so do environments. The
  list parser refuses the `stoppedBefore` and `dataExpired` parameters with
  `400 invalid_query` instead of silently ignoring them.
- **Create accepts the full request shape but rejects unsupported features.**
  The parser recognizes every documented request field, including `environment`,
  `failFast`, `count`, `setupScript`, `visibility`, `hostedPorts`, `files`,
  `org`, `teamId` and `from`. Handlers reject the features bamboo-raft does not
  support with a documented error; they never ignore a requested behavior.
  Labels, env, name, type, TTL, `from` (name or share code), `count` and
  `hostedPorts`, `environment`, `noEnv`, `monitoring`, `org` (and its older name
  `teamId`) and `visibility` are supported. `files` and `setupScript`
  are checked and stored sealed with the sandbox, and not used yet. The other fields
  are accepted only where their effect is implemented.
- **Upload URLs are server-served.** The URL points at the control plane, is
  bound to owner, sandbox, path and expiry, and streams the body to the node in chunks with no
  application size limit. The URL token is secret-bearing and is redacted from
  logs.
- **Block snapshots, not file snapshots.** A snapshot copies the disk; file
  filtering and file-level snapshot reassembly are not implemented.

## Machine time

The server measures the time each sandbox is **up**: `ready`, `idle` or
`running`, and not deleted. Time spent provisioning, stopping and stopped is not
counted. When a node is lost, the time of its sandboxes ends when the node was
last up.

`seconds` are billable machine-seconds everywhere: the up time times the size's
multiplier (`small` 0.5, `default` 1, `large` 2, `xlarge` 50/9), rounded down
once for each figure. `dollars` is `seconds` divided by the server's price,
[`-api.seconds-per-dollar`](server.md), rounded to a millionth. Without a price,
the default, every `dollars` is `0`. The price is applied when the answer is made,
so a new price changes the figures of earlier time too. Nothing is charged: there
is no balance and no spending limit.

| Where | What it answers |
|---|---|
| `GET /sandboxes?include=cost` | `cost` `{since, seconds, dollars}` on each sandbox: this calendar month (UTC) so far |
| `GET /sandboxes?include=deletedCost` | `deletedCost` on the answer: the same month of the wallet's deleted sandboxes, whatever the list's filters; left out for a key limited to sandboxes or environments |
| `GET /sandboxes/{sandboxId}/usage` | one sandbox inside a window, running or stopped; [`bbraft usage`](cli.md#commands) shows it, and `bbraft run` ends with its cost |
| `include=running,cost` on [API keys](api-keys.md#list) | how many sandboxes the key created are up now, and their time this month |
| `GET /api/bbraft/orgs/{org}/usage` | an organization's time by member ([Organizations](orgs.md#machine-time-by-member)) |

The usage of one sandbox takes `since` and `until`, each an ISO 8601 time with its
offset, a date (its first moment in UTC) or Unix epoch seconds; write the `+` of
an offset as `%2B`. `since` defaults to the sandbox's creation; `until` defaults
to now and is never later. Another value, a parameter given twice, an unknown
one, or `since` after `until` is `400 invalid_query`. `running` says whether the
sandbox is up now, whatever the window. Reading needs `sandbox.read` and any
access to the sandbox; a deleted sandbox or another account's is `404`.

Time is measured from the server version that added it: a sandbox that was up at
the upgrade counts from that moment.

A closed stretch of time is deleted `-logs.usage-retention-days` after it ended,
365 by default and at least 31, so this month's figures are never short. The
server remembers how far the deletion reached: a `since` older than that, given or
defaulted, is raised to it, here and on an organization's usage, and the answer's
`since` says so. A window that ends before it answers 0 seconds with `since` equal
to `until`.

## Sandbox members on request

`include` on `GET /sandboxes` and `GET /sandboxes/{sandboxId}` is a
comma-separated list of members to add to each sandbox. Every name the v1 API
defines for the route is accepted. A member this server has no data for is left
out of the answer; it is never sent as `0` or `null`.

| Name | List | One sandbox | Answer |
|---|---|---|---|
| `createdByApiKey`, `environmentId`, `madePrivate`, `variables` | yes | yes | the member |
| `awakeSince`, `dataExpiresAt`, `ipv6`, `keyLocked` | yes | yes | accepted, member left out |
| `cost`, `deletedCost` | yes | `400` | [machine time](#machine-time) |
| `counts` | yes | `400` | accepted on the list, member left out |

Any other name, an empty one, or `include` given twice is `400 invalid_query`.
`variables` are the names of the variables set on the sandbox itself, never
their values. A name can be a secret of its own (`OPENAI_KEY_FOR_ACME_PROD`), so
the names are given only to a caller who may use the sandbox (its creator, and a
teammate of a shared sandbox: they run commands with these variables). A caller
at `view` level, of a private sandbox or of a shared one that still holds its
creator's logins, gets an empty list. The level is the one of the `access`
member, per sandbox, so a list decides for each of its rows; an org's owner or
admin has no other level than a member's here, and an org key has its person's.

`createdByApiKey` names a person's own key, so in an organization it is given to
the sandbox's creator and to the organization's owner and admins only, the rule
of a sandbox's AI usage. Every other member reads `null`, at `use` level too, as
for a sandbox made without a key.

## Deletion behavior

`DELETE /sandboxes/{id}` requires `X-Ascii-Confirm-Delete` to exactly equal the
id, returns `202` with `type: "sandbox.deleting"` and a required `operation`;
polling uses `type: "deletion.operation"`. Only the statuses `pending`,
`processing`, `blocked` and `completed` are emitted. The record is owner-scoped
and the operation response is never cached. An unexpected ALREADY_EXISTS from
a node maps defensively to `409` with code `conflict`; that is a fallback only,
not the normal deletion path.

### Deleting snapshots

`DELETE /snapshots/{snapshotId}` accepts the irreversible deletion of one
completed snapshot of the account; `DELETE /sandboxes/{sandboxId}/snapshots`
accepts it for every completed snapshot of one live sandbox, newest first, with
one operation each (an empty `operations` list when it has none). The
confirmation header is checked first: a missing or wrong one is `409 conflict`
before the target is looked up, then an unknown, foreign or purged snapshot is
`404`. A repeated request for a snapshot answers the same operation. Other
work holding the sandbox for too long answers `503 sandbox_busy` with
`Retry-After`; nothing changed. There is no pin: every snapshot of the account
can be deleted, so `403` is never returned.

The snapshot disappears at once from `GET /snapshots`, the sandbox's list and
`latest`, forks (`409 snapshot_data_expired`) and restores. A sandbox whose
newest snapshot was deleted never falls back to an older one when it resumes
elsewhere or is repaired: a later repair has no good generation to fall back
to, and a resume that has no disk on its node answers `409
snapshot_data_expired`. The sandbox, its other snapshots and its saved
snapshots stay. Forks and saved snapshots made from the deleted snapshot keep
the data they read; the operation still completes, and its evidence counts
what was kept for them.

Its data is removed in the background by the chunk collector, and the
operation completes once that is proven (`GET
/api/bbraft/deletion-operations/{id}` shows two steps, `snapshots` and
`caches`):

- `snapshots`: a collector round that completed (every listing to its end,
  every batch swept), started at least one grace (`-gc.grace-seconds`, one day
  by default) after the request and after the last upload of the snapshot
  could have landed, found its manifest gone. A round that failed, was
  skipped or was cut proves nothing. The collector starts such a round as soon
  as one is due, so with the defaults a deletion takes about one day.
- `caches`: every node that is not forgotten dropped its cached copies of the
  deleted chunks (it reports the epoch of the round that proved the
  `snapshots` step). A node that is away keeps the step retrying until it
  returns or is forgotten.

The newest snapshot of a sandbox whose disk is on a node (running, or stopped
with its disk kept) is what that disk's next snapshot builds on: the node
reuses its chunks without uploading them again. Its data stays until a newer
snapshot completes, the disk leaves the node, or the sandbox is archived or
deleted. Until then the `snapshots` step waits as a dependency (stage
`removing`, never `blocked`). For a stopped sandbox with a kept disk the disk
becomes the only copy and is not evicted under disk pressure; the deletion
completes when the sandbox runs again and cuts a newer snapshot, is archived
or is deleted. No snapshot is ever made behind the owner's back to end the
wait.

Deleting a sandbox runs the same two steps for all its snapshots.

## Saved snapshot behavior

With an object store, `POST /saved-snapshots` pins a generated disk state: a
READY source is captured now (a fresh generation), and a STOPPED source pins
its latest completed generation, which is the final offline generation its
stop took. No node artifact is created; the saved row records the generation
and the machine type, and its `snapshotId` identifies the immutable saved row.
A failed save records the reason on the name and keeps an earlier ready
generation deployable. A completed generation stays addressable while a
replacement saves or fails; re-saving a completed name records a new immutable
generation, so a late save can never replace a newer one.

A saved snapshot pins one completed generation (`generation_id`) and restores
on any placed node that has the object store and the manifest's image,
preferring the node that wrote the generation. A legacy node-local row (an
`artifact_id` and no generation) keeps its pinned-node rule: the save job
checks the durable in-flight/done artifact row and verifies the artifact in
the node's `Info.snapshots`; a retry that finds a verified artifact is a
success, and an unknown artifact collision fails the save as an internal
failure. Without an object store the save and a create with `from` stay on the
node that holds the artifact. A concurrent save of the same name returns `409
save_in_progress`. The boot restores from the manifest; env comes only from the
create request, never from the source sandbox.

Only a ready or confirmed-cleanup restore can release its durable pin; a lease
expiry or an HTTP cancellation does not. `DELETE /saved-snapshots/{name}` is
independent of sandbox deletion: VMs already booted from the artifact keep
working. Saved snapshots never expire: a name saved before its source
sandbox's data expired still restores, and a save *from* an expired sandbox
answers `409 snapshot_data_expired`.

The saved-snapshot list has no pagination: our handler walks every internal page and
only validates the two documented query parameters (`name`, `namePrefix`).
`POST`, `GET` and `DELETE` ignore query parameters, so they never invent
`400 invalid_query` where the API documents no such answer. Every row and lookup is
owner-scoped; a missing name and a foreign name are the same `404`.

`from` takes the name of a saved snapshot in the wallet, or a share code. The id
of a sandbox, of a snapshot or of a saved snapshot is not a name and answers `404
snapshot_not_found`; `POST /api/bbraft/snapshots/{snapshotId}/fork` starts from a
snapshot's id. In an organization a name works only for the member who saved it
([Organizations](orgs.md#who-may-do-what-with-a-sandbox)), and saving under a
teammate's name is `409 name_taken`.

`POST /sandboxes` with `from` first replays the owner's idempotency key, then
resolves the snapshot name or share code. That order is required: a retry returns
the originally accepted generation even after the name was deleted or replaced,
or while its node is offline or full. An omitted `type` inherits the snapshot's
canonical type; an explicit type may keep or grow the disk but never shrink it.
An omitted `name` is the snapshot's name.

`count` above one requires `from` (`400 count_requires_from`) and refuses
`failFast` (`400 count_with_fail_fast`). The batch is all-or-nothing and spread
over the placed nodes; the response lists every sandbox in `sandboxes`, in
creation order, and the first one in `sandbox`. A batch is bounded by `count`
(1 to 1000), node capacity and the account's
[quota](#limits-and-quotas), which accepts or refuses it as a whole.

Share codes (`POST /saved-snapshots/{name}/shares`) are `bsh_` plus 32 random
bytes in base32. The full code appears only in the 201 response; the database
stores its SHA-256 and a display prefix. `from: bsh_...` resolves the sharer's
name to its current generation, so re-saving the name changes what the code
deploys; the new sandbox belongs to the caller and gets no env from the source
and, when the code is another account's, not its `monitoring` setting
([Monitoring](#monitoring)).
A wrong or revoked code is `404 snapshot_not_found`. Deleting the name revokes
its codes. Every create from a code — single or a `count` batch — checks and
counts the use inside the same transaction that creates its sandboxes, so a
code revoked between resolution and the create deploys nothing.
Revoking a code stops new sandboxes; already created ones keep their own copy.

**A share code runs somebody else's disk with your environment.** A create from a
code that names no environment gets the default environment of the account that
makes it, as every create does: its variables, its secret files and its git
access. Whatever is on the disk runs in the same sandbox and can read them, also
a program that somebody planted there to do that. For a code you do not fully
trust, send `noEnv: true`, or name an `environment` that is "safe for third
parties" ([Environments](environments.md#a-disk-from-another-account)).

## Hosted ports

`POST /sandboxes/{sandboxId}/host` gives a port of the sandbox the address
`https://<subdomain>-<port>.<edge domain>/`. The server needs `-edge.domain`
(`-edge.url-port` changes the port written into URLs); without it the call
answers `409 hosting_disabled`. The [edge](edge.md) serves the address, and
[Private and public access](edge.md#private-and-public-access) says how it
checks the token.

A hosted port is protected by default: the returned URL ends in `?_token=...`,
and hosting the same port again returns the same URL. The token is derived from
the installation's master key and is not stored, only its hash. `public: true`
returns the bare URL and retires the token, so protecting the port again
returns a new one. `localhost` (the service listens on loopback only) and
`title` are set again by every call. A sandbox can have 50 ports; one more is
`400 invalid_hosted_ports`.

`hostedPorts` on create hosts ports as part of the create and answers their URLs
in the same order; it cannot be combined with `count` or `failFast`. A retry
with the same `Idempotency-Key` returns the same URLs.

Two extensions under `/api/bbraft` complete it: `GET
/sandboxes/{sandboxId}/hosts` lists the ports, without tokens, and `DELETE
/sandboxes/{sandboxId}/hosts/{port}` hides one. A hidden port stops routing and
does not count against the 50; hosting it again returns the same URL and token.

The v1 spelling of the same two reads and writes the same rows: `GET
/sandboxes/{sandboxId}/ports` and `DELETE /sandboxes/{sandboxId}/ports/{port}`.
They need the `host` action, and a sandbox that is not the caller's is `404
not_found`, as everywhere. (`/api/bbraft/sandboxes/{sandboxId}/ports` is
another feature: [raw ports](#raw-ports).) What the list answers, field by
field:

- `ports` is oldest first (by when the port was first hosted), and leaves out a
  hidden port. On a server without `-edge.domain` it is `[]`: no port has an
  address.
- `url` is the address `POST /host` answers for the port, so a protected port
  carries its `?_token=...` (this is why the route needs `host`, and why the
  extension list, which has no tokens, differs). It is never `null` here: a
  hosted port is routable at once.
- `isProtected` is `true` unless the port is public; `access` is `private` or
  `public` to match; `localhost` is what the last `POST /host` set.
- `title` is `null` when none was set; `createdAt` is when the port was first
  hosted (hiding and hosting it again keeps it).

`DELETE` answers `{"ok":true,"type":"port.unhosted","success":true,"port":N}`.
It takes the port down in the control plane only and needs no edge domain; the
URL stops routing at once and the token stops working. Hiding a port that is
already hidden answers `200` again, as the extension does; a port that was never
hosted is `404 port_not_hosted` (the extension answers `hosted_port_not_found`
on its own path), and a port outside 1 to 65535 is `400 invalid_port`. The v1
API's `409 owned_by_your_key` and `403 inbound_closed` answers need features
this server does not have (keys that own a sandbox, an inbound policy) and are
never sent.

## Caller address

`GET /caller-address` answers `{"ok":true,"type":"caller.address","address":"..."}`:
the address the request comes from, for an allow list. It is the address the
per-address request limit counts (`-server.trusted-proxies`): the TCP peer, or,
when the peer is inside a trusted proxy prefix, the client that proxy forwarded
in `X-Forwarded-For` (walked from the right, skipping trusted hops). The header
of any other peer is ignored, so a caller cannot choose its address. An IPv4
address that arrives in IPv6 form is written as IPv4. `address` is `null` when
the server cannot tell. The route needs `account.read`, as `GET /me` does (the
v1 API lets any key read it).

## Desktop

`POST /sandboxes/{sandboxId}/desktop` starts the sandbox's desktop if needed
and returns its noVNC URL,
`https://<subdomain>-desktop.<edge domain>/vnc.html?autoconnect=1&resize=remote`.
The only streaming mode is `vnc`: `?vnc=1` is accepted, any other `vnc` value
is `400 invalid_query`, and `theme` is accepted and ignored. The call works
only on a `ready`, `idle` or `running` sandbox; every other state is `409
sandbox_not_ready`. A server without `-edge.domain` answers `409
hosting_disabled`; a node or image without a desktop answers `409
desktop_unavailable`.

A starting desktop answers `200` with `desktop.provisioning`
(`provisioning: true`, no URL); the client calls again. A ready desktop
answers `desktop.url` with `desktopUrl`, `mode: "vnc"` and `publicAccess`.

The URL of a protected desktop carries an **open ticket in its fragment**:
`.../vnc.html?autoconnect=1&resize=remote#token=<ticket>`. The ticket is never
in the query string, so it reaches no access log and no `Referer`. Every call
mints a new random ticket (only its hash is stored); it opens the desktop only
within 10 minutes of the call that returned it, and an open session goes on
past that. Calling again returns a URL with a new ticket and does not renew
an earlier one. Going public (`publicAccess: true`, which returns the bare
URL) and then protecting the desktop again ends every earlier ticket and
session. [The edge](edge.md#desktop) explains how the page presents the
ticket. The URL is a credential: it appears only in this response, never in
get or list output and never in logs. `sandbox.desktopAvailable` reports
whether a `ready`-ish sandbox's node supports the desktop; `desktopUrl`
stays `null` outside `POST /desktop`.

**Changed from earlier releases:** the URL used to end in `&_token=<token>`,
the same token on every call. The edge now answers `410` for any `_token`
query on a desktop or browser-view host, with a page saying the link is old;
request a new URL. Hosted ports keep `?_token=`.

### Browser-only view

`POST /api/bbraft/sandboxes/{sandboxId}/browser` (an extension; the v1 API has
no such operation) starts a second screen that shows only Chromium, without the
desktop or a clipboard, and answers like the desktop endpoint:
`browser.provisioning` while it starts, then `browser.url` with `browserUrl`
(`https://<subdomain>-browser.<edge domain>/vnc.html?autoconnect=1&resize=remote#token=<ticket>`)
and `publicAccess`. It follows every rule above: the same state and owner
gates, the `desktop` key action, a ticket per call with the 10-minute opening
window, and its own ticket kind: a desktop ticket opens nothing on the browser
host and the reverse.

The optional body is `{"chromeProfileDir": "/abs/path", "publicAccess": false}`.
`chromeProfileDir` is Chromium's profile directory inside the sandbox: an
absolute, clean path of at most 4096 bytes, without control characters and not
under `/bin`, `/boot`, `/dev`, `/etc`, `/lib`, `/proc`, `/run`, `/sbin`, `/sys`
or `/usr`; anything else is `400 invalid_chrome_profile_dir`, with the field
named in `error.details.field`. A node without the browser-only view answers
`409 browser_view_unsupported` and is never asked, because it would start the
full desktop; a node or image without a desktop answers `409
desktop_unavailable`. A sandbox name ending in `-browser` is refused like one
ending in `-desktop`.

### Starting a view without hosting it

`POST /api/bbraft/sandboxes/{sandboxId}/desktop/start` (an extension) starts the
desktop, or with `{"view": "browser"}` the browser-only view, and answers the port
noVNC listens on **inside** the sandbox, on its loopback: `desktop.started` with
`view` and `port`, or `desktop.provisioning` while it starts (call again). It works
without an edge domain, hosts nothing and issues no ticket; the caller reaches
the port through SSH, as `bbraft desktop ID --forward` does. `chromeProfileDir` is
accepted with the browser view, by the rules above. It answers `400` with
`invalid_json` (an unknown `view` too), `invalid_query` or
`invalid_chrome_profile_dir`, `404 not_found`, `409` with `sandbox_not_ready`,
`desktop_unavailable` or `browser_view_unsupported`, and the retryable `502
sandbox_direct_failed`. It needs the `desktop` key action, and is not among the
calls a sandbox can make.

## Raw ports

A raw port makes a TCP or UDP port of a sandbox reachable on an address of the
machine that runs it. It is a bamboo-raft extension. There is **no
authentication in front of it**: whatever listens on the port answers everyone
who can reach that address. For HTTP, [host the port](#hosted-ports) instead.

`POST /api/bbraft/sandboxes/{sandboxId}/ports` takes `{"port": 5432}` and an
optional `protocol`, `tcp` (default) or `udp`. On a running sandbox the port is
published before the answer, which carries `host` and `hostPort`. On any other
sandbox it is stored and answered with `published: false`. Every boot publishes
the open ports again, until they are closed; the address can change between
boots. Opening and closing are idempotent.

A sandbox can have 32 raw ports (`400 too_many_ports`). Other refusals are `400
invalid_port` and `invalid_protocol`, `409 raw_ports_unavailable` when the
node cannot publish ports, `503 out_of_capacity` when it has no free port, and
a retryable `502 sandbox_direct_failed` when the node call fails.

## Events

`GET /sandboxes/{sandboxId}/events` lists the work of agents on a sandbox
(prompts, responses, steers), not its lifecycle; lifecycle changes are reported
by [webhooks](#webhooks). A sandbox that was never prompted has an empty list.
Newest first, unless `sort=asc`. `type` is one comma-separated list;
`conversation` may repeat and each value may be comma-separated.

Every event gets its `timestamp` from the server when it is stored, rising
strictly per sandbox, so `(timestamp, id)` orders the list exactly. The cursor
is base64url (without padding; padding is accepted) of `<timestamp>:<id>` of the
last event read, and the page starts after it: a client may compute it from any
event. `pageInfo.nextCursor` is set only when more events follow the page; a
poller in ascending order keeps the cursor of the last event it saw. A cursor
that does not decode, or whose id is not an event id, is `400 invalid_query`,
as is a `conversation` that is not a conversation id and an unknown parameter. An
event replaced by the agent server (the same id again) keeps its timestamp and
place; the page's `ETag` changes, and a request whose `If-None-Match` names the
current tag answers `304` with no body. A missing or foreign sandbox is `404`.

The prompt event is written when the prompt is queued (`data.status: queued`)
and replaced by the agent server's as the run moves. Events are written by the
sandbox: they are display data, and nothing (bills, usage, permissions) is
derived from them.

**Response data.** Each message of a reply is two `response` events: its text
(id `<messageId>`; `data.content`, `data.model` when known, `is_streaming`,
`is_reverted`) and its tool calls (id `<messageId>-tools`; `content` empty and
`data.tools`). The schema leaves `data` open; the items of `data.tools` that
bamboo-raft writes have this shape:

```json
{
  "use": { "id": "call_1", "type": "tool_use", "name": "Bash", "input": { "command": "ls" } },
  "result": { "type": "tool_result", "tool_use_id": "call_1", "is_error": false, "content": "..." }
}
```

`use.input` is the JSON value the model gave (normally an object), absent when
there was none. `result` is absent until the tool returned. `result.content`
is text, or, when the tool returned images, an array of blocks: a
`{"type": "text", "text": ...}` block with the text when there is any, then one
`{"type": "image", "source": {"type": "base64", "media_type": ..., "data": ...}}`
per image. The agent server cuts what it keeps:

- a result's text over 256 KiB keeps its first 256 KiB, followed by a line
  `[cut: N bytes not shown]`;
- an image over 256 KiB becomes a text block `[image omitted: N bytes]`;
- an event that would encode to over 900 KiB has its biggest parts cut until it
  fits: a text cut the same way (keeping at least half of it each round), an
  input replaced by the string `"[input cut: N bytes not shown]"`, an image
  replaced by the marker above. If that is not enough, the event keeps the
  first 64 KiB of its `content`, followed by a line `[N tool calls not shown]`
  when it had tools (and `tools` is dropped), else by the `[cut: ...]` line.

Text is valid UTF-8 without NUL (invalid bytes and NUL become U+FFFD).

**Swept tool results.** When a sandbox has had no new agent event for
`-logs.agent-result-retention-days` (7 by default), the server replaces the
`content` of every tool result over 1024 bytes (its stored JSON; images
included) in the sandbox's events with the string
`[Output deleted after 7 days without activity]`, so `result.content` is that
string instead of text or an array of blocks. The result's other fields, the
tool call (`use`), the event's text, its id and its `ts` stay, and a prompt
queued or running keeps the sandbox out of the sweep. A swept event is sent
again on [the event stream](#event-stream) like any replaced event, and
`GET /events` lists it where it was. The results are gone from the server's
records only; a resume does not bring them back (an event the agent server sends
again later stores its full result again, see
[data-retention.md](data-retention.md#agent-data)). The agent rows of a stopped sandbox whose stored data
expired are erased, and then `GET /events` of that sandbox is empty. See
[data-retention.md](data-retention.md#agent-data).

### Event stream

`GET /sandboxes/{sandboxId}/events/stream` answers `application/x-ndjson`, one
`EventStreamFrame` per line. It takes `cursor`, `type` and `conversation` as
`GET /events` reads them, and `promptId`; any other parameter, `tools`
included, is `400 invalid_query`. A missing or foreign sandbox, and a
`promptId` that names no prompt of it, are `404 not_found`. An error before
the first line is a normal JSON error answer; after it, one `error` line ends
the stream.

- **Where it starts.** Without `cursor` and `promptId`: now, with no history.
  With `cursor`: every event after it in cursor order, then live. With
  `promptId` and no `cursor`: that prompt's events from its start; the stream
  ends with `done` (and the prompt run) once the prompt ended and everything
  it wrote was sent.
- **Text.** A response event whose message is still being written is never
  sent; its text goes out as `text_delta` lines instead. `offset` counts
  UTF-16 code units, like a JavaScript string. A stream that opens while a
  message is being written first gets the text stored so far at offset 0, then
  the deltas from there. When the message's final event is stored, the text it
  holds beyond what the stream sent goes out as more deltas, then the
  `event` line names the message in `streamedMessageIds`: the reassembled text
  equals `data.content`, with nothing lost or doubled. An `event` without
  `streamedMessageIds` was not streamed, or its content does not start with
  what was streamed: show its content. A long text goes out in pieces of at
  most 16 KiB.
- **Replaced events.** An event the agent server sends again with the same id
  keeps its position and is sent again as an `event` line. A replacement that
  changes nothing is not sent.
- **Cursors.** Every `cursor` the stream gives is safe to go on from: it never
  passes an event of the stream's scope that the stream did not send as it is
  now, such as a reply still being written or a replacement it read and has
  not sent yet. The `reconnect` line's cursor also lies before every change
  committed after the stream's last read. It can therefore lie before events
  already sent, which a new stream sends again: drop the events you already
  have by `id` (keep the newer one of a replaced event), and the cursor can
  move back within a stream while a reply is being written. An event at or
  before the cursor that is replaced after the last read of a stream that then
  ends without `reconnect` (the connection drops), or while no stream is open,
  is not sent again: read `GET /events`, or follow a prompt with `promptId`,
  whose `done` line carries its end.
- **Scope.** An event replaced out of the stream's `type` or `conversation`
  scope is not sent again, and a reply in scope that moved out of it is no
  longer waited for.
- **Replies of a boot that ended.** When the agent server's boot ends in the
  middle of a reply (a restart, a stop, a reset, a lost node), the server
  writes the reply final with the text it received: its `event` line comes, and
  the cursors move past it.
- **Heartbeat and lifetime.** A `heartbeat` line after 15 seconds without
  another line; the stream also reads the store again then, so a lost wake
  costs 15 seconds at most. After 10 minutes the stream ends with `reconnect`
  and the cursor to go on from.
- **Slow clients.** The stream holds no backlog: it reads from the store what
  changed after the last revision and text offset it sent. A client that took
  more than 5 seconds to accept one line, or that is more than 2000 changes
  behind, gets `reconnect` with a cursor before the first change it did not
  get, and a new stream reads the backlog in cursor order.
- **API key.** Like the command stream, an open event stream reads its key
  again every 10 seconds and ends, within 15 seconds of a revoke or an expiry,
  with an `error` line whose `error` is `api_key_revoked` or `api_key_expired`;
  no line follows it.
- **Limits.** One api instance holds at most 1000 open streams, and an account
  16 on one instance (`-server.event-streams-max`,
  `-server.event-streams-per-account`). One more answers `429 rate_limited`
  with `Retry-After: 5`. The v1 API names no `429` for this operation: a
  deliberate difference.
- **Delivery.** Every writer of events, texts and prompt runs announces a
  change on one PostgreSQL channel with the sandbox id only, once per
  transaction; each api instance listens on one connection and wakes the
  streams of that sandbox, which read what changed from the store. A lost
  notification or a dropped connection delays a stream and loses nothing; the
  listening connection is pinged after 30 seconds without a notification and
  dialed again when the ping does not come back within 10 seconds.

## Agents

The agents run inside the sandbox, under its agent server. `POST /prompt`,
`POST /steer` and `POST /interrupt` queue a command; the lifecycle role
delivers commands in order, once the agent server of the sandbox's current
boot has said hello. The API never reaches the sandbox itself.

- **Prompt.** A prompt is accepted while the sandbox starts or runs. A
  sandbox that is stopping (`archiving`) is `409 sandbox_stopping`, as for a
  fork; a stopped (`archived`) or failed one is `400 machine_not_running`.
  `new` with `conversationId` is `400 invalid_request`. An unknown
  `conversationId` is `404`, except on a sandbox made from another one's disk
  (fork, saved snapshot, share code) before its agent server said hello: its
  conversations are on its disk, and the prompt fails at delivery on a miss.
  The conversation is then forgotten again, so it never becomes the one a
  prompt without a choice continues. A `conversationId` that is not a
  conversation id (a lowercase UUID) is `404` on any sandbox.
  Without `provider`, the default harness of the person who prompts is used (also
  in an organization's sandbox), `claude` when none is set; `fast` and `speed` both omitted use the account's choice for the model
  ([Speed](#speed), [Agent settings](#agent-settings)).
- **Runs and stops.** A disk stop, a reset, the loss of the node (also while
  the sandbox waits for that node) and a delete end the runs that were running
  in that VM as `interrupted` ("sandbox stopped"); runs a new boot already took
  are not touched, and queued runs stay queued and go out after the next boot. A memory stop and its resume change
  nothing. When the agent server starts with a new boot id:
  - a run that had started in the old boot ends `interrupted` ("sandbox
    restarted"), unless what the old boot reported afterwards (its outbox,
    applied after the new boot's hello) says it finished or failed;
  - a prompt the old boot had taken but not started (it waited behind another
    run of its conversation) stays `queued` and goes to the new boot under the
    same prompt id, in order, once the old boot's outbox is applied, so that a
    run it did start is known first: if the outbox says it started, it ends
    `interrupted` as above and is not sent again; if it says it ended, it ends
    so. If the old boot's outbox has not arrived 5 minutes after the hello
    that held the prompt (another new boot's hello while it waits holds it again
    and starts the 5 minutes over), the prompt ends `failed` ("the sandbox
    restarted and its agent server's outbox never arrived; send the prompt
    again") and is not sent; the commands after it go. The server never runs a
    prompt twice. One exception is in the caller's hands: such an expired
    prompt may have run in the old boot (its outbox, arriving later, then
    changes nothing), so sending it again can repeat that turn;
  - a steer or an interrupt is never sent twice: one delivered was answered at
    delivery; one not sent yet is dropped (an interrupt: the restart ended
    every run; a steer fails, the turn it was for is gone);
  - prompts never delivered go out.
- **States.** A sandbox is `running` while a run of it runs, `idle` after,
  and `ready` again at every boot; each move is a `state.running`,
  `state.idle` or `state.ready` event, delivered to webhooks like the others.
  With a TTL, a run start and agent activity (at most once a minute) push
  `archiveAfter` to now plus the TTL. The auto-stop spares a sandbox past its
  deadline while a run runs in it and its agent was active in the last 10
  minutes (an event, message text, a run start); a sandbox whose agent went
  silent is stopped like any other.
- **Steer** is synchronous. A steer the sandbox did not take within 10
  seconds is `409 no_running_turn` with `details.reason: delivery_failed`, and is
  never delivered afterwards; neither is one whose caller went away first. Other reasons: `not_running` (the sandbox is not
  running), `no_turn`, `turn_not_started` (a prompt of the conversation is
  queued but not running yet) and `turn_ended`, with `details.lastTurn`
  (`promptId`, `status`, and `error` for a failed turn). The answer's `mode` is
  `native`, `fallback` or `late`; the `steer` event may settle a `native` steer
  as `native-continued`.
- **Interrupt** stops the running turns of every conversation, or of the one
  named in `conversation`. When nothing runs (in that conversation, or in a
  sandbox that is not running) the answer is the same and nothing is queued, so
  that no interrupt reaches a later turn.
- **Delivery.** A command that the sandbox's agent server refuses with `401`
  waits for that server's next hello (it started again) and is never failed for
  it. Other refusals fail the command (a prompt's run fails); unreachable
  servers and `5xx` answers are retried with a backoff of at most 30 seconds.
  Commands of a sandbox go out in order, and stop while it is not running.
- **Copies.** A fork, a saved snapshot or a share code copies no agent row:
  the copy's history (`GET /events`) starts empty, while the agent's memory on
  its disk continues, and its agent server's hello lists the conversations it
  finds there.

### Speed

A prompt takes `fast` (a boolean) and `speed` (`standard`, `fast`, `ultrafast`
or `null`); `PromptRun` and the prompt's answer carry `speed` too (`null` while
none is set), and `fast` is true for `fast` and `ultrafast`.

- `fast` and `speed` must agree when both are sent: `fast` is true exactly for
  the speeds `fast` and `ultrafast`, otherwise `400 invalid_speed`. So is a
  `speed` that is not one of the four values.
- `fast` or `speed: fast` needs a model whose catalog entry has `fastMode`:
  otherwise `400 fast_mode_not_supported`, and its message lists the harness's
  models that have it. `speed: ultrafast` likewise needs `ultrafastMode`:
  `400 ultrafast_not_supported`.
- **A model that is not in the catalog is forwarded** to its harness (the
  `model` field is not checked), **but fast and ultrafast on it are refused**
  with the same two codes: the server cannot know it has the tier. The model
  checked is the request's, else the account's default model
  ([Agent settings](#agent-settings)), else the `defaultModel` of the harness in
  the operator's catalog; when none is known (the built-in catalog names no
  default) the prompt is refused with the same codes, and the message says how
  to fix it: name a model, set an account default model, or set a `defaultModel`
  for the harness in the catalog. Standard speed is always accepted.
- A `reasoningEffort` outside the model's list is forwarded, not refused.
- With neither `fast` nor `speed`, the account's saved choice for the model
  applies ([Agent settings](#agent-settings)): `false` is `standard`; `true` is
  `fast` while the catalog still gives the model a fast mode, else it is
  ignored (the prompt is not refused for a saved choice).

### Model catalog

`GET /api/v1/provider-models` (`account.read`) returns the server's catalog:
`providers`, each with `provider` (the canonical name), `aliases` (the other
names a request accepts), `defaultModel` (empty when unknown) and `models`
(`id`, `name`, `reasoningEfforts`, `fastMode`, `ultrafastMode`). The catalog is
a file the operator maintains ([server.md](server.md#agent-model-catalog)); the
built-in one is short. The CLI prints it with `bbraft models`.

### Agent settings

`GET` and `PUT /api/bbraft/agent-settings` (`account.read`, `account.admin`)
hold the account's defaults: `defaultProvider`, `defaultModel` and `fast`
(model id to boolean). A prompt without `provider` uses them; the default model
applies when the request names none and its harness is the default one. `PUT`
replaces the whole setting (what is left out, `null` or an empty provider is
unset, and then `claude` and the harness's own model run). The provider is any
accepted name and is stored by its canonical one; an unknown one is
`400 invalid_request`. `fast: true` for a model that has no fast mode in the
catalog, or is not in it, is `400 fast_mode_not_supported`; `false` is accepted
for any model id. A model id is at most 256 bytes and there are at most 256
entries in `fast`.

### Agent activity

`GET /api/v1/agents/activity` (`sandbox.read`, account level) counts, per
harness, the prompts of the last 30 days (`since`), the sandboxes they ran in,
the prompts running now and when the newest was sent, most recently used first,
and lists the running prompts (`working`, newest first) with the first 80
characters (not bytes) of each prompt. It covers the sandboxes `GET /sandboxes`
lists for the caller; in an organization's wallet only those the caller created,
because it shows prompts. Steers, interrupts and the turns the agent server runs by
itself do not count: only prompt runs do. A prompt sent exactly at `since`
counts. `org` (older name `teamId`) picks the wallet; no other query parameter is
accepted.

### Harness names

Three v1 fields name a harness, and for Claude their values differ, as in the
v1 API:

| Field | Value for Claude |
|---|---|
| `PromptResponse.provider` | `claude` (canonical; the v1 API shows no value for Claude) |
| `Conversation.lastHarness` | `claude` (canonical, as the v1 API documents) |
| `agents/activity` `harness` | `claude-code` (the v1 API's example) |

Every other harness has the same name in all three (`codex`, `pi`, `opencode`,
`prime-agent`, `kimi`, `mistral`).

## Webhooks

The six `/webhooks` operations, the events, the payloads, delivery and
signature verification are described in [Webhooks](webhooks.md).

## Account data retention

`GET /account/data-retention` and `PATCH /account/data-retention` (type
`data_retention.info` and `data_retention.updated`) hold three settings of the
account. Every answer is `Cache-Control: no-store`. A key used from inside a
sandbox gets `403 forbidden`; any other API key of the account may change them.
They cover what the person creates and saves in their own wallet and in an
organization's; a sandbox a teammate created follows the teammate's settings,
whoever works in it.

A `PATCH` body names exactly one setting, and only the members of the schema:
`{"enabled": true, "confirmation": "delete archived sandbox data"}`,
`{"enabled": false}`, `{"snapshotsOff": true|false}` or
`{"monitoringOff": true|false}`. A body that is not that is `400 invalid_json`.
Enabling needs the phrase exactly, byte for byte (no trimming, no case folding);
a missing, empty, padded or different phrase is `409 conflict`, and the answer
does not repeat it. Enabling when it is on answers `200` and keeps `enabledAt`.

**Zero data retention.** While it is on:

- A sandbox that stops is deleted, in the same transaction that archives it, with
  a deletion operation of reason `zdr` (a request, the TTL, the server's stop of a
  failed VM, a lost node and a failed resume all end that way, and so does a stop
  or a resume that finds the VM's disk gone and would leave the sandbox in state
  `error`). No final snapshot generation is cut. After the stop `GET /sandboxes/{id}` and the stop
  status answer `404`, and the disk, command output, records and queued deliveries go through
  the steps of the [deletion](#deletion-behavior); the extension
  `GET /api/bbraft/deletion-operations/{operationId}` shows what each proved.
- Saving a snapshot answers `409 zero_data_retention`.
- Enabling queues the deletion of every archived sandbox and saved snapshot of the
  account: `queuedSandboxes` counts the sandbox operations it accepted, and a
  background sweep takes what the request did not reach (or that was busy), so the
  count can be below the number of archived sandboxes. `acceptedDeletionOperationsIrreversible`
  is always `true`. Enabling deletes archived sandboxes and saved snapshots only: a
  sandbox that is already in state `error` at that moment keeps its data until it is
  deleted. Stops that finish after enabling delete the sandbox in every case.
- Disabling affects the stops that come after it; the deletion operations already
  accepted are not cancelled.
- Your webhook receiver and OpenTelemetry destination still get events: the deletion
  waits for the deliveries still pending for the sandbox, then removes them.
  The events and metrics themselves are not stored by this server after that.

**Snapshots off** and **monitoring off** apply to the sandboxes created or forked
from then on; existing sandboxes keep theirs. A create or fork that leaves the
member out gets `false`. One that passes `snapshots: true` is refused with
`409 snapshots_off_for_account` (`monitoring: true` with
`409 monitoring_off_for_account`); `false` is accepted. The account setting beats
the monitoring setting a fork would inherit from its source. The setting is read in the
same transaction that admits the sandbox.

`GET /me` carries `zeroDataRetention` and `zeroDataRetentionEnabledAt`.

Two extensions (`api/bbraft-ext.yaml`) let a client show the effect:
`GET /api/bbraft/data-retention/impact` counts what enabling would delete, and
`GET /api/bbraft/data-retention/operations` lists the sandbox deletions zero data
retention accepted (a saved snapshot's delete is not an operation). Both, and the
enabling itself, cover the person's own wallet and the organizations they are a
member of now; what they made in an organization they have left stays the
organization's.

## Telemetry

The three `/telemetry` operations, what is exported and how it is delivered are
described in [Telemetry](telemetry.md). Two behaviors the schema cannot express:

- A key used from inside a sandbox (the identity of the
  [calls from inside a sandbox](#calls-from-inside-a-sandbox)) gets `403 forbidden` on all
  three operations, and the routes are not on that allowlist at all.
- `PUT` saves the destination and then makes one real metrics export. The result is
  `test: {ok, status, message}`; a failed test does not undo the save. `message` is one of a
  few fixed texts chosen by the class of the failure and `status` is the receiver's HTTP
  status. Unlike the v1 API's description, which speaks of the collector's own text, nothing
  the receiver wrote is kept, logged or returned, in `test` or in `lastError`.
- `PUT` and `DELETE` of one account's destination are serialized. A request that waits more
  than 10 seconds for another one answers `503 sandbox_busy` with the retry hint; nothing was
  changed, and the same request may be sent again.

## Environments, secrets and repositories

The thirteen operations of the table above, and the model behind them (versions,
what a sandbox gets, limits, sealing), are described in
[Environments](environments.md#the-http-api). How they differ from the v1 API:

- **`PUT /environments/{environmentId}` is a partial update.** A member that is
  left out keeps its value; a given `envContents`, `secretFiles` or
  `repositories` replaces the whole stored value. The name, the default flag and
  the contents of one request are one transaction: all of it happens or none.
  Only a change of flags or contents writes a version; a rename or a new default
  alone does not.
- **A name another environment has is `400 invalid_name` on `PUT`**, and `409
  conflict` on `POST`: the v1 document lists no `409` for `PUT`. `isDefault:
  false` on the default environment is `400 invalid_environment` too: make
  another environment the default instead.
- **An unknown member is `400 invalid_json`**, and so is a `null` where the
  document allows none (`credentialProfileId` may be `null`). A `GET
  /environments` answer therefore cannot be sent back to `PUT` as it is: it has
  members (`id`, `versions` and more) that a request does not.
- **`credentialProfileId`** is `null` (the account's default profile) or the id of
  one of its [credential profiles](#credential-profiles); a request takes the id
  or the name, and one that names no profile of the account is `404
  credential_profile_not_found`. An organization has no profiles, so on its
  environments any value but `null` is that `404`.
- **`proxyAiCredentials`** is stored with each version and shown by every answer,
  and `true` is `400 ai_proxy_off` only while the server's proxy mode is off
  (see [AI proxy](#ai-proxy)). `setupRoutineId` and `lastUserCommitAt` are always
  `null`. `orgId` is not read.
- **[Organization environments](environments.md#environments-of-an-organization)
  take only `?org=` or an organization key.** The header, `teamId` and the active
  wallet do not apply. `/secrets`, `GET /repos` and `POST /repos` work on your own
  default environment only.
- **A member who is not an owner or an admin reads `envContents`, the contents of
  secret files and the setup scripts as empty strings.** Every member of the
  answer is present, and sandboxes still get the real values.
- **`access`** is in every environment of an answer (`restricted: false`, no
  members, for your own). `access.members` takes account ids only, and a create
  takes `access` too. It is `400 invalid_access` on your own environment, for
  `null`, without `restricted`, for an id that is not a member or repeats, and for
  members with `restricted: false`. A start with a restricted environment that
  leaves the caller out is `403 environment_forbidden`, a recovery included.
- **A change of an access list does not touch running sandboxes.** A later
  upgrade or push skips a sandbox whose creator may no longer use the
  environment; it keeps its old values until it is stopped.
- **`setupBlocking` is stored and returned and has no effect:** the setup
  scripts of a start run one after another after the sandbox is ready.
- **`versions` lists the newest 100 versions of an environment**, newest first;
  `latestVersionNumber` says how many there have been. `sandboxCount` counts
  the active sandboxes pinned to a version: the ones that count against the
  account's limit, not the stopped ones.
- **A sandbox is `provisioned`, and later `cloning`, between `provisioning` and
  `ready`.** Both are starting states: the sandbox counts as active, a command waits
  for it, and `bbraft list` has it under the filter `p`, not `r`.
- **`environment` in a request is a name**, and takes the latest version of that
  environment. With `noEnv: true` the name is still checked (`400
  unknown_environment`), and then `noEnv` wins. A sandbox that is `noEnv` stays it:
  a later `environment` or `noEnv: false` is accepted and changes nothing.
- **`environment` and `environmentVersion` in an answer** are the name and the
  number of the version the sandbox has. Both are `null` for a `noEnv` sandbox, for
  one from before environments existed, and for one whose environment was deleted;
  that one keeps working with its version.
- **Variables that fit alone and not together with the environment's** are `400
  invalid_env` on create, resume and fork.
- **`files` and `setupScript` exist on create only.** `files` takes 32 files with 256
  KiB together, each under `/home/user` or `/tmp` and none twice (`400
  invalid_files`); `setupScript` takes 64 KiB (`400 invalid_setup_script`).
- **`setupStatus` and `setupError` on the sandbox** are about the create's `files`
  and `setupScript` only; the repositories' clones and scripts are in
  `GET /api/bbraft/sandboxes/{id}/setup`. `setupError` is never set while
  `pending` (a start that is repeated has no error of its own to show), and with
  monitoring off it holds only the exit code or the reason, no output. Only the
  sandbox's creator reads `setupError`: for a teammate it is `null`. A setup
  script is a command record of mode `process` in the command history, not a
  detached command: `GET /sandboxes/{id}/commands/{processId}` answers `404` for
  it. A failed clone has a reason, never git's output.
- **When only nodes without the environment feature have room**, a create or a fork
  that needs the feature is `503 out_of_capacity` (`no_ready_machine` with
  `failFast`), and a resume `503 no_ready_machine`.
- **`POST /secrets`** pushes the new version to the running sandboxes and answers
  `pushed: {updated, failed}`. When the push fails the counts are read from the rows
  (running or starting sandboxes of the environment: on the version or newer and
  running is `updated`, every other one `failed`); when that read fails too, `pushed`
  is **absent**: the server could not find out, which is never "nothing was left
  behind". The version is saved in every case; repeat the request or use the upgrade.
  It replaces both members: one that is left out is empty.
- Every answer of these operations, errors included, is `Cache-Control:
  no-store`: the owner reads the contents back in plain text, and no cache may
  keep them.

## Credential profiles

The twelve operations under `/credential-profiles` and the model behind them
(profiles, API keys with accounts, custom APIs, sealing, what is never returned,
sign-ins) are described in [AI credentials](ai-credentials.md). How they behave
beyond what the schema says:

- **Reads need `account.read`, every change `account.admin`.** The list of
  accounts of a credential is a read.
- **The default profile is made on first use**, by any of these operations and
  by an environment update that names `default`. `GET /credential-profiles` of a
  new account answers one profile.
- **`{profile}` is an id or a name**; an id wins. A profile, an account or a
  custom API that is unknown or another account's is `404 not_found` (a
  `copyFrom` or an environment's `credentialProfileId` that names none is `404
  credential_profile_not_found`). `{account}` that is not a UUID is `404
  not_found`; `{credential}` that is not in the enum is `400 invalid_request`.
- **Errors.** `400 invalid_json` (body not an object, unknown member, wrong type),
  `invalid_name` (a profile name or a custom API name that breaks its rule or is
  reserved), `invalid_request` (a key or value that is empty, over 8192
  characters or has a space or control character; a missing `value` or
  `baseUrl`; a limit reached; a credential id that is not in the enum),
  `invalid_url` (`baseUrl`), `invalid_access` (`access` in an update),
  `not_an_api_key` (a sign-in or Bedrock id on set and add); `403
  not_org_member` (`org` in a create: there are no organizations); `404`; `409`
  `conflict` (a name in use), `is_default` and `in_use` (delete).
- **`isDefault: false` is ignored; `access: null` is accepted.** A rename to the
  name the profile has is not an error.
- **`DELETE .../keys/{credential}` of a credential the profile does not hold, a
  sign-in included, answers `200` and changes nothing.** Deleting a custom API
  that is not there is `404`.
- **`addedAt` of an account** is when it was added, for every account.
- **`owner.name`** is the account's name; `owner.kind` is always `personal`.
- **Every answer is `Cache-Control: no-store`.**

### Response types

The list's `type` is the v1 API's; the other types are this server's, in the
same style, and every operation that returns a profile uses the one type.

| Operations | `type` |
|---|---|
| `listCredentialProfiles` | `credential_profile.list` |
| `createCredentialProfile` | `credential_profile.created` |
| `updateCredentialProfile`, `setCredentialProfileKey`, `deleteCredentialProfileKey`, `setCredentialProfileCustomApi`, `deleteCredentialProfileCustomApi` | `credential_profile.updated` |
| `deleteCredentialProfile` | `credential_profile.deleted` |
| `listCredentialAccounts`, `addCredentialAccount`, `switchCredentialAccount`, `deleteCredentialAccount` | `credential_account.list` |

## Limits and quotas

An installation limits accounts only if its operator configured
[quota profiles](quotas.md); the default profile is `unlimited`. `GET /limits`
reports the profile of the wallet a create would bill either way: the caller's
own account, or an organization when the request names one or the account's
active wallet is one ([Organizations](orgs.md#picking-the-wallet)).

- `429 rate_limited`: too many sandbox starts (creates, resumes, forks) in a
  minute, hour or day.
- `429 limit_reached`: too many active sandboxes or saved snapshots.
- `429 member_limit_reached`: too many active sandboxes of one member of an
  organization ([Organizations](orgs.md#whose-settings-apply)).
- `403 machine_class_plan_required`: the profile does not allow the machine
  type.
- `400 ttl_limit_exceeded`: the auto-stop is longer than the profile allows, or
  disabled. A create that omits `ttlSeconds` asks for 3600.

Successful and `429` answers to create, resume and fork carry `RateLimit-Policy`
and `RateLimit` when starts are limited.

`POST /sandboxes/{sandboxId}/recover` is not a start. It power-cycles a VM
that is already running, so it is neither counted against the per-minute,
per-hour and per-day start limits nor refused by them. Only create (every
sandbox of a `count` batch counts), resume and fork are.

## Health

A sandbox's `health` is `ok`, or `degraded` while its machine is alive but the
platform cannot fully reach its guest agent. `healthReason`
(`network_unreachable`, `guest_agent_unreachable` or `null`) and
`degradedSince` are set only while degraded. The
[health watcher](server.md#health-watcher) records the changes; webhooks report
them as `sandbox.degraded` and `sandbox.recovered`.

## Calls from inside a sandbox

A node can relay requests from processes inside a sandbox to the API, without an
API key: they run as the sandbox's owner and reach only that sandbox. These
routes are allowed, where `{sandboxId}` is `self` or the sandbox's own id:

- `POST /api/v1/sandboxes/{sandboxId}/host`
- `GET /api/v1/sandboxes/{sandboxId}`
- `GET /api/bbraft/sandboxes/{sandboxId}/hosts`
- `DELETE /api/bbraft/sandboxes/{sandboxId}/hosts/{port}`
- `POST /api/bbraft/sandboxes/{sandboxId}/git-credential` (served only when the
  server knows each sandbox's environment; every refusal is the same `404`)
- `POST /api/bbraft/sandboxes/{sandboxId}/agent/hello` and
  `POST /api/bbraft/sandboxes/{sandboxId}/agent/events`: the agent server's
  hello and event batches ([Agents](#agents)); any other caller is `404`.
  While other work holds the sandbox (a start, a stop, an environment being
  applied) for longer than the database lets the call wait, they answer
  `503 sandbox_busy` with `Retry-After`: nothing was applied, and the agent
  server sends the same call again later

Anything else is `404`, and an allowed path with another method `405`. Query
strings are not accepted. Bodies are limited to 1 MiB in each direction (`413`
for a request, `502 guest_call_too_large` for a response) and a call to 30
seconds. These calls do not count against the per-address limit.

## AI proxy

The switch of the [AI credentials proxy](ai-credentials.md#proxy-mode), its usage
and the block of one sandbox. All five answers are `Cache-Control: no-store`.

- **Needs.** The reads need `account.read` (`getAiUsage`) or `sandbox.read`
  (`getSandboxAiUsage`); `updateAiProxy` and `setSandboxAiAccess` need
  `account.admin`, and the sandbox must be the caller's. Another account's
  sandbox is `404 not_found`, as an unknown one is.
- **Response `type` values.** `getAiProxy` is `ai_proxy.info` and
  `updateAiProxy` `ai_proxy.updated`; `getAiUsage` is `ai_usage.info`;
  `getSandboxAiUsage` is `sandbox.ai_usage` and `setSandboxAiAccess`
  `sandbox.ai_access_updated`. Only `ai_proxy.info` and `sandbox.ai_usage` are the
  v1 API's.
- **`proxyUrl` is empty when the server's proxy mode is off** (no
  `-aiproxy.guest-url`, or no placeholder key file). The switch itself can still
  be turned on and off: it is stored, and a sandbox that would get placeholders
  gets nothing and a `sandbox.ai_credentials_withheld` event until the operator
  configures the proxy. `org` is always `false`; `enabledAt` is the time the
  switch was last turned on, `null` while off, and turning on a switch that is on
  keeps it. Running sandboxes switch at their next start that boots the disk.
- **There is no price.** `pricing` and every `dollars` are `0`: this server does
  not charge for the proxy.
- **Usage is by UTC day, credential and model.** `days` is `1` to `365` (default
  30) and counts today as day 1; `since` is the first day included. Another value,
  a repeated `days`, a `profile` on the sandbox route or any other parameter is
  `400 invalid_query`. A sandbox with no usage in the window has `usage: []` and
  zero totals; an account with none has `sandboxes: []`. `credential` is an API
  key id or `custom:NAME`; `model` is what the request or the provider's reply
  named, and empty when neither did. A count the provider's reply did not report
  adds `0`.
- **In an organization, a key is named only to who paid and who manages.** On an
  organization's sandbox, `getSandboxAiUsage` shows a line's `credential` to the
  member whose key it was and to the organization's owner and admins. Anyone else
  reads `creator` there, with such lines summed by day and model. The counts and
  totals are the same for everyone.
- **Deleted sandboxes stay in the account's usage.** The usage is the account's
  accounting, so the days of a sandbox that was deleted still count in `getAiUsage`,
  summed in one entry whose `sandboxId` and `name` are `null`. It is kept for 365
  days, then dropped by age ([Data retention](data-retention.md#usage-of-the-ai-credentials-proxy)).
- **`profile`** (id or name) counts the requests made with that profile's
  credentials: `accountId` is then `null` and `profileId` is its id. A profile the
  account does not have, another account's included, is `404
  credential_profile_not_found`.
- **`getSandboxAiUsage`** says `proxied` (the sandbox holds placeholders for its
  current boot) and `credentialProfileId` (the profile its environment names, `null`
  for the owner's default, and also `null` for a caller who is neither the profile's
  owner nor the organization's owner or an admin). It answers `404` for a deleted
  sandbox.
- **`setSandboxAiAccess`** takes `{"blocked": true|false}` (anything else is `400
  invalid_json`) and works on a running or a stopped sandbox. The proxy reads the
  flag with the placeholder through a cache of at most 5 seconds, so a block is
  refused (`403`) within 5 seconds. It changes nothing for a sandbox that holds
  real keys.
- **Counts are written every 5 seconds.** The proxy adds up in memory and writes
  every 5 seconds and at shutdown, so a crash loses at most the last 5 seconds of
  counts and a request shows in the usage after a few seconds.

## Differences from the v1 API in hosting, webhooks and limits

Deliberate choices a client written for the v1 API may notice:

- Hosting and the desktop need an operator-configured domain; without it they
  answer `409 hosting_disabled`. [An extension](#starting-a-view-without-hosting-it)
  starts the desktop for an SSH tunnel instead.
- **Sandbox fields that are not sent.** The v1 API's sandbox object has
  `lastReboot`, `lastSnapshotAttemptAt`, `lastSnapshotStatus`,
  `snapshotVerifiedAt` and `machineProvider`; none is
  required there and this server sends none of them. The members it has no data
  for are in [Sandbox members on request](#sandbox-members-on-request).
- **Only the creator reads a sandbox's events and history.** In an organization
  the other members get `404` on the events, the event stream, the conversations
  and the command history, also of a shared sandbox.
- **Environment answers** carry the `ok` and `type` members of every answer,
  also the ones that only confirm a change. `latestVersionId` of an environment,
  `environment` in the answers of `PUT` and `DELETE /environments/{id}` and
  `subenvironmentId` of `POST /repos` are never `null` here (a new environment
  has a version 1), and `GET /me` has no `closureContactEmail` (closing an
  account is not built).
- A sandbox can have 50 hosted ports.
- The desktop streams over VNC only; `theme` is ignored.
- The event stream answers `429 rate_limited` with `Retry-After` when too
  many streams are open (see [Event stream](#event-stream)), refuses `tools`
  like `GET /events`, and also ends with `reconnect` a client that is too slow
  or too far behind.
- Webhook deliveries carry the `X-Ascii-*` headers and, with the same values,
  `X-Bbraft-*`. A URL must be public and on port 443.
- `GET /limits` always reports `billingStatus: "active"` and `wallet: null`,
  adds `starts`, `machineTypes` and `unlimited`, and writes `2147483647` where
  a number is required and there is no limit. For an organization wallet it adds
  `teamId` and `teamRole`; an organization has no subscription, so the answer
  has no plan or overage members.
- `GET /orgs` has no `subscriptionStatus`, and `PATCH /orgs/{org}` never answers
  `502`: there is no billing name to update. An organization's name is not unique
  across the install, so two of your organizations can share one; a name then
  answers `409 ambiguous_org` and its id picks one.
- `GET /me` has no email or plan: `login` and `displayName` are the account's
  name, and a failed read of the name leaves them out, as it does the data
  retention members.
- Every operation can answer `429 IP_RATE_LIMIT_EXCEEDED`.
- `ttl_limit_exceeded` and `machine_class_plan_required` come from the
  operator's quota profiles, not from a billing plan.
- Raw ports are an extension under `/api/bbraft`.

## Snapshot lists

`GET /snapshots`, `GET /sandboxes/{sandboxId}/snapshots` and
`GET /sandboxes/{sandboxId}/snapshots/latest` expose the snapshot generations a
sandbox captured. Only `completed` generations of a live, owner-scoped sandbox
are listed: an attempt still pending, an attempt that failed and a generation
whose stored data has been purged never reach the API. The per-sandbox routes
answer `404` for a missing, foreign or deleted sandbox instead of an empty
page. `latest` answers `200` with an explicit `snapshot: null` when the sandbox
has no generation yet, and it takes no query parameters.

Each row is one position in a chain. `generation` is the position (`0` is the
base) and `kind` is `base` for position 0 and `incremental` afterwards.
`sizeBytes` is what that generation uploaded, not the full restored disk;
`contentSizeBytes` is the sandbox's own data it restores, with the base image
excluded. These snapshots are block-level, so they carry no file inventory:
`fileCount` and `contentFileCount` are always `null`. `origin` is always
`captured`. `createdAt` is when the disk was captured and `completedAt` when
the upload finished.

In an organization's wallet only the creator of a sandbox sees its snapshots.

Both paginated lists accept `limit` (1 to 200, default 100), `cursor` and
`sort`, and `GET /snapshots` also `org` (older name `teamId`); any other parameter is `400 invalid_query` naming it. Ordering and
cursor rules are the shared ones in Pagination and filters below.

## Reading the files of a snapshot

`GET /snapshots/{snapshotId}/tree` lists the files a snapshot holds and
`GET /snapshots/{snapshotId}/files?path=` reads them, without starting,
resuming or changing the sandbox. A node opens the snapshot in a small VM of its
own, a [snapshot inspector](node.md#snapshot-inspector); the first request takes
a few seconds, the next ones for the same snapshot reuse it.

Both, and the download below, read the snapshots that the
[snapshot lists](#snapshot-lists) show. A snapshot that is unknown, foreign,
deleted, not completed, or of a deleted sandbox is `404`. So is a saved snapshot
id (`snap-...`): create a sandbox from it to read its files. A key needs only the
`snapshot.read` action. In an organization's wallet only the creator of the
sandbox can read its snapshots.

**What a snapshot holds.** Only what differs from the base image: files the
sandbox created or changed, and symlinks. A file that is still the image's is not
listed, is left out of an archive, and answers `409 base_image_file` when asked
for. Empty folders are not listed, nor are devices, sockets, FIFOs and names that
are not UTF-8.

**Paths.** The tree names what is under `/home/user` relative to it
(`src/main.ts`) and everything else by its absolute path (`/etc/hosts`). `path`
takes both forms. A relative path that leaves `/home/user` is `400
invalid_path`. No `path`, or `/`, is the whole snapshot.

**The tree** lists files, symlinks and the folders on their way. It ends at
100,000 entries (or 32 MiB of paths) with `truncated: true`; `fileCount` and
`totalSizeBytes` then count only what is listed. When no node of the server can
read the snapshot the answer is still `200`, with `treeAvailable: false`, no
entries and a `reason`:

- `inspector_unavailable`: no node can open snapshots.
- `image_unavailable`: no node still has the base image the snapshot was taken
  over.

The files route answers `409 snapshot_unreadable` with the same value in
`error.details.reason`.

**A file** is `application/octet-stream` with its `Content-Length`. One `Range`
(`bytes=0-99`, `bytes=100-` or `bytes=-100`) is answered with `206`; one that
starts past the end is `416 range_not_satisfiable`. A malformed range, several
ranges, or a request with `If-Range` gets the whole file. A symlink, or a path
through one, is `409 is_symlink`: read the target instead.

**A folder** is a tar archive with names relative to that folder. Its headers
come first: `X-Snapshot-File-Count` and `X-Snapshot-Total-Size-Bytes` for what it
holds, and `X-Snapshot-Skipped-Base-Image-Files` for the image's files it leaves
out. `X-Snapshot-Entry-Kind` says `dir` or `file`. A folder of more than 20 GiB
is `413 file_too_large` with `maxBytes` and `sizeBytes`; ask for its parts.
`Range` does not apply to a folder.

**Limits.** An account can have 4 snapshot reads open and one server process 16;
more is `429 rate_limited`. Nodes without room for another inspector are `503
out_of_capacity`. Both carry `Retry-After`. A tree may take 2 minutes and a file
or an archive 15.

**Cut answers.** An error after the first byte closes the connection: a file is
shorter than its `Content-Length` and an archive has no end. Treat such an answer
as failed, never as a smaller file. A read also ends this way when its key is
revoked, and may do so when the snapshot is deleted meanwhile.

### Signed URLs of a snapshot

`GET /snapshots/{snapshotId}/download` answers signed URLs for the stored chunks
of the snapshot's disk and for its manifest (`inventory`). It is for copying a
snapshot in bulk; to get files, use the files route. The chunks are blocks of a
raw disk over the base image, not archives, and `reconstruct` says how to put
them together. `sha256` is the hash of the decompressed chunk, `sizeBytes` is
always `null`, and `r2Key` is the object's key whatever the store is.

The operator turns it on with
[`-api.snapshot-download`](server.md#quotas-and-the-request-limit); it is **off by
default**. While it is off, and on a server without an object store or with one
that cannot sign URLs, the route is `409 download_unavailable`. The answer does
not say which.

Before turning it on, know that whoever can read a snapshot then sees:

- the endpoint host of the object store,
- the name of the bucket,
- the access key id the server uses, which is part of every signature (the
  secret key is not),
- the object keys: `chunks/<sha256>` and `manifests/<chain id>/<number>.json.zst`.

The endpoint must also be reachable from where the tenants are. The URLs name it
exactly as the server is configured, so one that only the server's own network
can reach gives URLs that do not work.

**The URLs are secrets until they expire**, one hour after the answer
(`expiresInSeconds`). Whoever has one can read that object without an API key,
and revoking the key that asked for it, or turning the switch off, does not end
it. Do not log or share them. The server never logs one. A URL can stop working
earlier when the snapshot is deleted or leaves the history and its data is
removed.

## Run auto-stop behavior

`run` uses a rolling 900-second sandbox TTL. A capable
server (one that advertises `commands.detached: true`) creates the run sandbox
with `ttlSeconds: 900`, verifies the timer with an immediate PATCH before the
sandbox is ready and before any push or command, and renews that exact TTL
every five minutes while setup, push and command are still in progress. A
normal completed `--keep` run sends one final PATCH with `ttlSeconds: 900` and
leaves the sandbox; a default run deletes it through the normal deletion path.
Cancellation, setup failure or an unconfirmed command completion with a known
sandbox id still deletes the sandbox when the CLI can. An ambiguous create has
no known id, so the CLI cannot delete it and reports the ambiguity; only the
finite TTL remains. If `--keep` was requested and the final renewal PATCH
cannot be confirmed, the CLI reports the unconfirmed keep and leaves the
sandbox at its last finite expiry instead of deleting it. A command started
with `--timeout 0` on this server is unlimited and is started exactly once
through the preconfirmed detached path, with no second metadata request.

An old server (no `/api/bbraft/info`, or the capability absent/false) keeps the
legacy fixed TTL: `TTL = max(900, effective timeout + 3720)`, no PATCH renewal,
and the legacy streamed command. `run` still performs its one metadata read
before create, even with an explicit positive timeout at or below 600 seconds;
`exec` does not fetch metadata for such a positive timeout. A missing endpoint
falls back to 600 seconds with one stderr note; a valid response without
`detached` uses its `streamMaxSeconds`. On such a server `run --keep` fails
with exit status 1, code `keep_unsupported`, and no sandbox is created. If a
create response is lost, the CLI reports an ambiguous-create error and relies
on the finite TTL; it never guesses an id or retries automatically. The
7200-second streamed cap is unchanged.

## Pagination and filters

`limit` is an integer from 1 to 200, default 100. `cursor` is opaque and comes
from `pageInfo.nextCursor`; `pageInfo.nextCursor` is always present and is an
explicit `null` on the last page. `sort` is `asc` or `desc` (default `desc`).

Lists order by the `(created_at, id)` pair. `created_at` is stored at
PostgreSQL microsecond precision and `id` is the stable tie-break. A cursor is
exclusive in the requested direction: the next page starts strictly after the
pair. The canonical encoding rejects malformed and non-canonical cursors and
binds a cursor to its collection and sort; it is **not** a cryptographic MAC.
Tenant isolation comes from the owner filter on every query, never from the
cursor. A bad cursor or a repeated scalar parameter is `400 invalid_query`,
naming the parameter.

`state` is a comma-separated filter; `name` is exact; `namePrefix` is a literal
prefix; `label` is `key=value` and repeated to require several labels. Unknown
or unsupported query parameters are refused by name, never ignored.

## Errors

Errors use one envelope:

```json
{
  "ok": false,
  "type": "sandbox.error",
  "status": 400,
  "code": "invalid_query",
  "message": "Unknown query parameter: org",
  "error": {"code": "invalid_query", "message": "...", "status": 400},
  "requestId": "req_..."
}
```

`requestId` is present on every error and safe to quote in support requests.
`error.details.retryable` is set where retrying is safe. Error messages never
contain secrets, API keys, node tokens or upload tokens.

## Test configuration

- `BBRAFT_TEST_REQUIRE_ALL=1`: missing required services (PostgreSQL, KVM) are
  failures instead of skips.
- `BBRAFT_TEST_DATABASE_URL=postgres://...`: run PostgreSQL integration tests;
  each test gets its own copy of a migrated database and drops it
  ([details](server.md#testing)).
