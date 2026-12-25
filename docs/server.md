# bbraft-server

`bbraft-server` is the bamboo-raft control plane. One binary runs the public
v1 API, the durable lifecycle workers, the node hub, the edge that serves
hosted ports, the webhook sender and the command output collector. Roles are separable (`-roles`), and every
role opens its own PostgreSQL pool and network clients; roles share only
PostgreSQL, the object store and the network.

## Roles

| Role | Serves |
|---|---|
| `api` | the `/api/v1` API and the `/api/bbraft` extensions, [quotas and the per-address limit](quotas.md), and [calls from inside sandboxes](api.md#calls-from-inside-a-sandbox) |
| `lifecycle` | PostgreSQL job workers, placement provisioning/deletion, TTL reaper, VM reconciliation, the [health watcher](#health-watcher) and [raw port](#raw-ports) publishing |
| `nodehub` | node dial-in listener (`nodelink`), authenticated internal node gateway, inventory poller |
| `edge` | the public HTTPS names of [hosted ports and desktops](edge.md) |
| `webhooks` | [webhook](webhooks.md) and [telemetry](telemetry.md) fan-out and delivery |
| `logs` | the [command output collector](#logs-role): moves output from the nodes into the store, with the sweep of lost command records and the retention of command records |
| `aiproxy` | the [AI credentials proxy](ai-proxy.md): forwards the requests of sandboxes in proxy mode to the AI providers with the real keys |

`-roles all` (the default) runs every role in one process with the same
boundaries as separate processes. It leaves the edge out when no `-edge.domain`
is configured, so an installation without port hosting needs no edge settings;
naming `edge` in `-roles` without a domain is an error. It includes `aiproxy`
only when `-aiproxy.listen` is set; naming `aiproxy` without it is an error.
`-roles` also takes a
comma-separated list. To split the roles, run one process per role:

```sh
bbraft-server -roles nodehub   -database.url-file /etc/bbraft/database-url ...
bbraft-server -roles api       -database.url-file /etc/bbraft/database-url ...
bbraft-server -roles lifecycle -database.url-file /etc/bbraft/database-url ...
bbraft-server -roles webhooks  -database.url-file /etc/bbraft/database-url ...
bbraft-server -roles logs      -database.url-file /etc/bbraft/database-url ...
bbraft-server -roles edge      -database.url-file /etc/bbraft/database-url -edge.domain on.example.com ...
bbraft-server -roles aiproxy   -database.url-file /etc/bbraft/database-url -aiproxy.listen 203.0.113.10:7703 -aiproxy.tls-cert-file ... -aiproxy.tls-key-file ...
```

Startup converges safely in any order: every role migrates the schema under
the accepted PostgreSQL locks, and the API/lifecycle roles dial the gateway
lazily. A node that reconnects replaces its old link.

Migrations are numbered, and a server refuses to start on a database that has a
newer migration but misses an older one. So once a release with migration N is
deployed, every new migration gets a number above N, even one that was written
earlier on another branch. The migrations are in `internal/db/migrations/`; the
next one takes the number after the highest there. How to
try an upgrade on a copy of the database first is in
[deploy.md](deploy.md#upgrading-the-server).

## Logs role

The `logs` role keeps the output of commands. Nodes that report the
`command_output` capability write the output of every captured command (sync,
stream, detached and setup scripts) to a journal on their disk. The role opens
one `CollectOutput` stream to each such node that was seen in the last 90
seconds, takes the node's lease (30 seconds, renewed every 10) in the
database, and stores what arrives as segments: small ones inline in PostgreSQL,
larger ones as objects (`logs/...`) in the object store, and only then
acknowledges them, so the node can release the bytes. The
[history API](api.md#command-history) reads them back. Without an object store
everything stays inline and the hourly budget is smaller. If the object store
fails, segments wait in PostgreSQL (the spool) and a mover uploads them when it
is back; the spool is capped, and the nodes' journals hold what does not fit.

Run it in every install that has nodes with this capability. In `-roles all`
it is included. In a split install, add `logs` to the roles of one process (a
second one is safe: leases keep it to one collector per node). **A split
install that upgrades without a `logs` process leaves the output on the nodes**
until their journal budget is full, then the history has gaps; see
[deploy.md](deploy.md#splitting-roles-and-the-logs-role). The `lifecycle` role
logs one line per node that has been without a collector for five minutes
(repeated at most hourly, and one line when it clears), and the `api` role's
`/healthz` then adds a line `warning: command output is not being collected on
N node(s)` with the number only, still `200`. `/healthz` answers from a value
refreshed every 30 seconds, never from a query, and a database that is away
changes neither its status nor its text.

The role also does three kinds of upkeep:

- **Lost records.** Every five minutes, open command rows that nobody will
  finish (their API process died, their VM is gone) become `lost`, judged by
  `-commands.stream-max-seconds` (see [Commands and limits](#commands-and-limits)),
  or by `-lifecycle.setup-timeout-seconds` when that is larger: a setup script's
  record stays open as long as the script may run. The sweeps judge every command
  by that larger limit, so a setup timeout above stream-max also delays the sweep
  of lost streamed commands (no change with the defaults: 7200 and 3600).
  The role logs one line with the count when it changed any.
- **Output that never arrives.** Every five minutes, the role looks for ended
  commands whose output is still not complete after 24 hours, and asks their
  node through the `nodehub` role whether it holds any. If it holds none, or the
  node has been away for 24 hours or is no longer registered (seen so for 15
  minutes in a row), the output ends there and the missing part is a gap
  (`lost`); a node that comes back later has that output discarded. A node
  counts as away while no `nodehub` process runs, so when only that role is down
  for more than 24 hours, output that the nodes still hold for commands that
  ended that long ago can be given up. The role logs the number of commands it
  ended, and a warning with counts when nodes did not answer.
- **Agent data.** Every hour, in small transactions, the role replaces the
  tool results over 1 KB in the agent events of sandboxes with no new agent
  event for `-logs.agent-result-retention-days`, and erases the agent rows of
  stopped sandboxes whose stored data expired. See
  [data-retention.md](data-retention.md#agent-data). One server does it at a
  time. The role logs counts only.
- **Retention.** Every hour, finished command records and their stored segments
  are deleted in small transactions (at most 200 commands each), once they are
  older than `-logs.command-retention-days` (modes `sync`, `stream` and
  `detached`) or `-logs.process-retention-hours` (mode `process`). A
  command that is running, or whose row another transaction holds at that
  moment, is not touched (the next sweep takes it). Usage rows older than 48
  hours go in the same pass, and closed stretches of
  [machine time](api.md#machine-time) that ended more than
  `-logs.usage-retention-days` ago (at most 200 to a transaction). The objects
  that held the deleted output are not
  deleted here: once their rows are gone, the collector's own sweep deletes the
  objects without a row that are older than 24 hours. One server at a time does
  the retention sweep.

| Flag | Environment | Meaning |
|---|---|---|
| `-logs.hourly-budget-mib` | `BBRAFT_LOGS_HOURLY_BUDGET_MIB` | the most encoded output one account may store per hour, in MiB. `0` (default) is the collector's default, 10 MiB, or 2 MiB without an object store; `-1` is no limit. Output over the budget becomes a gap (`budget`) |
| `-logs.spool-max-mib` | `BBRAFT_LOGS_SPOOL_MAX_MIB` | the most the install keeps in the PostgreSQL spool while the object store cannot take segments, at least 8, default `256`. At the cap nothing is dropped: the collector stops acknowledging and the nodes hold the output |
| `-logs.command-retention-days` | `BBRAFT_LOGS_COMMAND_RETENTION_DAYS` | days a finished record of the modes `sync`, `stream` and `detached` is kept, default `90`, at least 1. There is no "keep for ever" |
| `-logs.process-retention-hours` | `BBRAFT_LOGS_PROCESS_RETENTION_HOURS` | hours a finished record of mode `process` is kept, default `72`, at least 1 |
| `-logs.agent-result-retention-days` | `BBRAFT_LOGS_AGENT_RESULT_RETENTION_DAYS` | days a sandbox goes without a new agent event before its tool results over 1 KB are replaced in the server's events, default `7`, at least 1 |
| `-logs.usage-retention-days` | `BBRAFT_LOGS_USAGE_RETENTION_DAYS` | days a closed stretch of [machine time](api.md#machine-time) is kept after it ended, default `365`, at least 31. What is deleted stays deleted when the number is raised |

**Database connections.** The role opens two handles. The main one may use up
to 32 connections: the collector uses up to 8 per node, and the mover, the
sweeps and the process poller share them. The poller makes at most 4 calls at
once, however many nodes there are (the list of nodes, the claim of a node's
round, which sandboxes keep samples, the write of the samples), each for 10
seconds at most. The other holds only the lease calls, so that a burst of
appends that uses every connection of the main handle cannot keep a renewal
waiting and lose the lease; it may use 4, which is plenty for three short calls
per node every 10 seconds. A `pool_max_conns` in the database URL wins for both
handles. Do not set it small for a `logs` process: with 4 or less, the poller's
calls can hold every connection of the main handle while the database is slow, and
the collector's appends wait for them. The nodes hold output until it is
acknowledged, so it arrives late; a call of the poller that gets no connection
within its 10 seconds costs that node one round of samples. Leave room for the
poller's 4 and for the collector's 8 for each node that is busy at the same time. In
the worst case, without `pool_max_conns`, a `logs` process holds 32 + 4 connections plus 3
dedicated ones (the locks of the spool mover, the object sweep and the retention
sweep), 39 in all: add 39 for each `logs` process to PostgreSQL's
`max_connections`, next to what the other roles use
([Database connections](#database-connections) counts every role).

**Shutdown.** After SIGTERM the role finishes what it has started for up to 6
seconds, acknowledges it, releases its leases and returns, in about 10 seconds
at most. The service's stop timeout must be longer: the systemd default (90
seconds) is, and the Ansible role sets none.

### Log sink

Optionally, the server also copies log entries to a Loki-compatible store
(parkana, see [deploy.md](deploy.md#log-sink)) for searching them across
sandboxes and servers. The copy is best effort: entries wait in a queue in
memory while the store is away and are dropped, oldest first, when the queue is
full or the process ends; nothing the API answers, no acknowledgement to a node
and no stored history waits for it. Without `-logs.loki-url` nothing of this
runs and nothing changes. How the sink queues, retries and repairs entries is
in [logs.md](logs.md#the-log-sink).

| Flag | Environment | Meaning |
|---|---|---|
| `-logs.loki-url` | `BBRAFT_LOGS_LOKI_URL` | the store's base URL (`http` or `https`); entries go to its `/loki/api/v1/push`. A URL with user information, a query or a fragment is refused: secrets never come from flags, and the store has no authentication, so keep it on a private network |
| `-logs.loki-tenant` | `BBRAFT_LOGS_LOKI_TENANT` | sent as `X-Scope-OrgID`, printable ASCII without spaces; empty sends none. Needs the URL |
| `-logs.loki-output` | `BBRAFT_LOGS_LOKI_OUTPUT` | also ship command output (off by default). Needs the URL and the retention |
| `-logs.loki-retention` | `BBRAFT_LOGS_LOKI_RETENTION` | the retention configured in the store, a duration such as `720h`. Required with the output. Set it on every process with the `api` or `lifecycle` role (they accept deletions), with or without the URL: it is what a deletion of shipped output waits for |
| `-logs.loki-queue-mib` | `BBRAFT_LOGS_LOKI_QUEUE_MIB` | the memory the queue may hold, in MiB; `0` (default) is 64 |

Every entry carries the labels `service_name=bbraft-server` and `kind`; ids
(sandbox, owner, command, event) are structured metadata, never labels. The
kinds are:

| `kind` | what | shipped by |
|---|---|---|
| `audit` | a log line of the server marked `audit=true`, as the JSON handler writes it, with a label `role` naming the process's roles | every process with a URL |
| `event` | a sandbox's lifecycle event (`{"type":...,"data":...}`); the type is the one the server records (`state.ready`, `stop.completed`, ...), not the webhook names such as `sandbox.ready` | the `logs` role |
| `command` | the output of a command of the modes `sync`, `stream` and `detached`, one entry per line with a label `stream` (`stdout` or `stderr`) | the `logs` role, with `-logs.loki-output` |
| `setup` | the output of a setup script (mode `process`), the same way | the `logs` role, with `-logs.loki-output` |

**Never shipped:** the events and output of a sandbox whose monitoring is off,
of an account with zero data retention (from the moment it is enabled: output
stored after that commit is never shipped), and of a deleted sandbox; output
when `-logs.loki-output` is not set; any other log line of the server.

**Events** are taken in order by one `logs` process at a time (several may run:
each takes a batch the others skip) and marked as handled in the same step; an
event is pushed after that commit, at most once, and lost if the process dies
before its queue reached the store. An event that was more than an hour old when
it was taken is marked without being pushed, so turning the sink on, or a
`logs` role that was away, does not replay old history.

**Output** is shipped by the collector after the segment is stored, so the
copy never holds output the history lacks. It is a copy for reading (invalid
UTF-8 is replaced); the stored segments stay the record. Each sandbox with
shipped output keeps a bound, a time a little ahead of now that the server
moves forward, at most
about once a minute, while it ships output and until the store accepted it.
With a store that is away, the bound keeps moving, so a deletion waits as long
as the output may still arrive.

**Deletion.** When a sandbox with shipped output is deleted, its deletion gets
a `sink` step ([Deletion steps](#deletion-steps-and-forgetting-a-node)). The
store deletes by age only, so the step waits until the bound, plus the
retention (the larger of the one recorded when its output was shipped and the
`-logs.loki-retention` of the process accepting the deletion), plus 2 hours
for the store's own delays, has passed; it reads the bound again before it
completes. A sandbox whose output was never shipped gets no such step.

The shipper and the bound share the `logs` role's main handle (one call at a
time each), so they add no connection to the count below.

## Database connections

Every role opens its own connection pool, and some hold connections outside
it. PostgreSQL's `max_connections` must cover all of them at once, or a role
fails to connect when it needs one. The Ansible role counts them and refuses
to install when the database allows fewer
([bbraft_server](../infra/ansible/roles/bbraft_server/README.md#connection-check)).

The pool of a role is pgxpool's default: the larger of 4 and the number of CPUs
of the host, written **P** below. Some roles have a pool of a fixed size too, and
the `logs` role has two of 32 and 4 instead. A `pool_max_conns` in the database
URL wins for every pool, the fixed ones included. A connection outside a pool is
a dedicated one that a pool slot never serves: a `LISTEN` session, a session
advisory lock, or a guard that keeps one sandbox to one worker.

| Role | Pool | Outside the pool | Most at once |
|---|---|---|---|
| `api` | P, and 8 for the event streams | 1 `LISTEN` for node changes, 1 for the event streams | P + 10 |
| `nodehub` | P | none | P |
| `lifecycle` | P, and 18 for the agent command dispatcher | 2 job listeners, 1 `LISTEN` for agent commands; 48 sandbox guards: 2 main workers and 32 starts that clone (at most 8 for one account, inside the 32), 8 environment jobs, 4 setup-script looks, 1 reaper and 1 deletion step | P + 69 |
| `edge` | P | 1 `LISTEN` for routes; with `-edge.tls-mode acme` also 1 for certificates and 1 renewal lock | P + 1 (P + 3 with acme) |
| `webhooks` | P | 2 `LISTEN` (webhook and telemetry fan-out) | P + 2 |
| `logs` | 32 + 4 | 4 locks (spool mover, object sweep, retention sweep, agent retention sweep) | 40 |

These are the largest numbers the code allows, not the usual ones: a guard is
held only while a sandbox is being started, stopped, deleted or repaired, and a
quiet install uses a fraction. They are what the check counts, so an install
never finds out at three in the morning that the starts of a busy hour did not
fit. With every role in one process (`-roles all`):

| CPUs of the host | without the edge | with the edge | edge with ACME |
|---|---|---|---|
| 2 or 4 | 137 | 142 | 144 |
| 8 | 153 | 162 | 164 |
| 16 | 185 | 202 | 204 |
| 32 | 249 | 282 | 284 |

The `aiproxy` role is not part of `all`; a process that runs it holds one more
pool of P.

PostgreSQL keeps `superuser_reserved_connections` (3 by default) for itself, and
`psql` sessions, backups and every further server host of the same database
need room too. So `max_connections` is at least the total of all the processes,
plus what else connects, plus 3. PostgreSQL's own default of 100 is **not**
enough for the default install; the `postgres` role sets 300. A host that runs
fewer roles needs the sum of those rows only. A `pool_max_conns` of, say, 6 in
the URL shrinks every pool to 6 (a `logs` process to 6 + 6 + 4), at the cost of
fewer queries at once.

**Upgrading from a build whose tables were lower** (133 at 8 CPUs, the
`postgres` role at 200): the next run of the `postgres` role raises
`max_connections` to 300 and restarts PostgreSQL, a short planned interruption
in which requests that need the database fail. A database you size by hand
(another server, a managed one, your own `postgres_max_connections`) is not
changed: compare its figure with the tables above before you upgrade.

One connection is not counted because the code does not bound it: with
`-lifecycle.rebalance`, a create that frees disk by evicting stopped sandboxes
takes a guard, one dedicated connection, for each sandbox it evicts, one sandbox at a
time, in the `api` role while it deletes the node's copy. Every create that is
rebalancing at that moment holds one, and the number of those is not bounded.
Leave some room when you turn rebalancing on.

## Install admins

`-auth.admin-accounts` (`BBRAFT_AUTH_ADMIN_ACCOUNTS`) is a comma list of
personal account names, empty by default. At every start the `api` role makes
exactly those accounts the install admins, who can create and suspend accounts
([accounts](accounts.md)); an account that left the list loses it. A name that
no account has is logged and no account is created for it, so name the `owner`
of a key in the keys file for the first admin.

## Required inputs

| Input | Flag | Secret source |
|---|---|---|
| PostgreSQL URL | `-database.url-file` | file contents or `BBRAFT_DATABASE_URL` |
| internal gateway credential | `-node.gateway-token-file` | file contents or `BBRAFT_NODE_GATEWAY_TOKEN` |
| installation master key | `-secrets.master-key-file` | exactly 32 raw bytes, or 64 hex characters in `BBRAFT_SECRETS_MASTER_KEY` |
| API keys (`api`) | `-auth.keys-file` | `{"keys":[{"id":"main","owner":"<account>","key":"bmb_..."}]}` |
| node token digests (`nodehub`) | `-node.tokens-file` | `{"nodes":[{"id":"node-example","tokenSha256":"<64 lowercase hex>"}]}` |

Raw keys are hashed when the file is loaded and never stored in `auth.Keys`.
Each configured raw key must start with `-auth.key-prefix` (default `bmb_`);
a configured or presented token without the public prefix is refused before a
digest comparison. A configured bad prefix fails startup with a fixed
record-index error that never echoes the key.

At start the `api` role writes every file key as a `legacy` row of
`api_keys`: every action (`*`), no expiry, grandfathered. A file key that was
revoked in the database stays revoked: the role logs its name and public id
(`sak_...`), never the key, and starts; the key gets `401`. A file key removed
from the file is revoked at the next start (logged the same way), so it
stops working as it did before keys were stored; adding it back does not
revive it. Keys made through the API are not file keys and are never
touched by this. Every request is
then authenticated by one lookup of its key's SHA-256 in `api_keys`, with no
cache, so a revoke or an expiry applies to the next request. The request path
never writes: each `api` process counts last use and requests per key in
memory and writes them every 10 seconds, and once more when it stops; a
failed write is logged and kept for the next one. `-secrets.allow-ephemeral`
generates a throwaway master key and is only for local development and tests;
such a key decrypts nothing after a restart.

## Listeners

| Flag | Default | Env |
|---|---|---|
| `-server.listen` | `127.0.0.1:7700` | `BBRAFT_SERVER_LISTEN` |
| `-server.tls-cert-file` / `-server.tls-key-file` | none | `BBRAFT_SERVER_TLS_CERT_FILE` / `BBRAFT_SERVER_TLS_KEY_FILE` |
| `-server.public-url` | derived from `server.listen` | `BBRAFT_SERVER_PUBLIC_URL` |
| `-node.listen` | `127.0.0.1:7701` | `BBRAFT_NODE_LISTEN` |
| `-node.tls-cert-file` / `-node.tls-key-file` | none | `BBRAFT_NODE_TLS_CERT_FILE` / `BBRAFT_NODE_TLS_KEY_FILE` |
| `-node.gateway-listen` | `127.0.0.1:7702` | `BBRAFT_NODE_GATEWAY_LISTEN` |
| `-node.gateway-tls-cert-file` / `-node.gateway-tls-key-file` | none | `BBRAFT_NODE_GATEWAY_TLS_CERT_FILE` / `BBRAFT_NODE_GATEWAY_TLS_KEY_FILE` |
| `-node.gateway-dial` | `-node.gateway-listen`, wildcard → `127.0.0.1` | `BBRAFT_NODE_GATEWAY_DIAL` |
| `-node.gateway-ca-file` | system roots | `BBRAFT_NODE_GATEWAY_CA_FILE` |
| `-node.gateway-server-name` | dial host | `BBRAFT_NODE_GATEWAY_SERVER_NAME` |
| `-edge.listen` (`edge`) | `127.0.0.1:8443` | `BBRAFT_EDGE_LISTEN` |
| `-aiproxy.listen` (`aiproxy`) | none (no `aiproxy` role) | `BBRAFT_AIPROXY_LISTEN` |
| `-aiproxy.tls-cert-file` / `-aiproxy.tls-key-file` | none | `BBRAFT_AIPROXY_TLS_CERT_FILE` / `BBRAFT_AIPROXY_TLS_KEY_FILE` |
| `-aiproxy.allow-private-custom-apis` (`api`, `aiproxy`) | off | `BBRAFT_AIPROXY_ALLOW_PRIVATE_CUSTOM_APIS` |
| `-aiproxy.test-origins` (`aiproxy`) | none; tests only, never in production | `BBRAFT_AIPROXY_TEST_ORIGINS` |

Transport rules (enforced at startup):

- A plaintext `node.listen` is allowed only on loopback or private addresses.
- The internal gateway needs its TLS pair off loopback.
- The AI credentials proxy needs its TLS pair off loopback: the nodes'
  forwards dial it with TLS.
- The API/lifecycle gateway client uses TLS whenever the gateway TLS pair is
  configured. `InsecureSkipVerify` is never used. `-node.gateway-ca-file` is a
  PEM bundle for a private CA; `-node.gateway-server-name` overrides the
  verified certificate name when it differs from the dial host.
- `-node.gateway-dial` separates the address clients dial from the address the
  gateway binds. A wildcard gateway bind defaults to loopback for dialing.
- `-server.public-url` is the trusted absolute base URL for signed links. It
  is **required** when `server.listen` binds a wildcard address; the daemon
  never advertises `0.0.0.0` or an empty host. Non-wildcard defaults use
  `http` (or `https` with the server TLS pair) and the configured host:port.
  Request `Host` and proxy headers never decide a URL. The URL must be
  absolute `http`/`https`, have a hostname, and carry no userinfo, query or
  fragment.

## Node link TLS

Nodes dial the server, so the certificate that matters is the server's. Give
the `nodehub` listener the pair above with `-node.tls-cert-file` and
`-node.tls-key-file` (Ansible: `bbraft_server_node_tls_cert_file` and
`bbraft_server_node_tls_key_file`). The pair is set together or not at all, and
the certificate must name every address nodes dial, for example
`node-link.example.test` or `203.0.113.10`. A plaintext `node.listen` stays
limited to loopback and private addresses, as the transport rules above say;
any address may bind with the pair.

The operator provides the files (for example from a private CA or an ACME
client); the `bbraft_server` role only checks them: both exist as regular
files owned by the service group, and the key is `0640` or stricter. It fails
before rendering a unit that could not read them.

Each node turns TLS on and trusts the signing CA:

| Node setting | Env | Default |
|---|---|---|
| `-server.tls` | `BBRAFT_SERVER_TLS` | off (plaintext, loopback/private only) |
| `-server.tls-ca-file` | `BBRAFT_SERVER_TLS_CA_FILE` | empty: system roots |
| `-server.tls-server-name` | `BBRAFT_SERVER_TLS_SERVER_NAME` | the host of `-server.addr` |

The `bbraft_node` role passes them as `bbraft_node_server_tls`,
`bbraft_node_server_tls_ca_file` and `bbraft_node_server_tls_server_name`. Use
`-server.tls-ca-file` for a private CA; it is a PEM bundle, not the
certificate itself. `-server.tls-server-name` overrides the verified name when
it differs from the dial host. Verification is never skipped, and a node that
cannot verify the certificate keeps redialing with backoff instead of
connecting. See [node.md](node.md#transport) for the node side.

Nodes dial TLS 1.3; the server listener accepts TLS 1.2 and newer. There are
no client certificates yet: the node token in the link's hello still
authenticates the node, and mTLS is a later phase.

## Phase 2 configuration

These settings turn on the object-store features: snapshots, fork, cross-node
resume, node loss, retention and disk-pressure eviction. Object storage is off
unless `-s3.bucket` (or `BBRAFT_S3_BUCKET`) is set; see
[Object storage](#object-storage) for the secret-file rules and
[Lifecycle](#lifecycle) for when each worker runs.

| Setting | Flag | Env | Default |
|---|---|---|---|
| [Object-store endpoint](#object-storage) | `-s3.endpoint` | `BBRAFT_S3_ENDPOINT` | empty (AWS S3) |
| Object-store region | `-s3.region` | `BBRAFT_S3_REGION` | `us-east-1` on AWS; required with a custom endpoint |
| Bucket | `-s3.bucket` | `BBRAFT_S3_BUCKET` | empty (object store off) |
| Path-style addressing | `-s3.path-style` | `BBRAFT_S3_PATH_STYLE` | `false` |
| Access key id | `-s3.access-key-id` | `BBRAFT_S3_ACCESS_KEY_ID` | none; required with a bucket |
| Secret access key file | `-s3.secret-access-key-file` | `BBRAFT_S3_SECRET_ACCESS_KEY_FILE` (or `BBRAFT_S3_SECRET_ACCESS_KEY`) | none; required with a bucket |
| Create the bucket | `-s3.create-bucket` | `BBRAFT_S3_CREATE_BUCKET` | `false` |
| Created-bucket location hint | `-s3.location-hint` | `BBRAFT_S3_LOCATION_HINT` | empty (R2 only) |
| [Snapshot interval](#lifecycle) | `-lifecycle.snapshot-interval-seconds` | `BBRAFT_LIFECYCLE_SNAPSHOT_INTERVAL_SECONDS` | `60` |
| Snapshot call timeout | `-lifecycle.snapshot-timeout-seconds` | `BBRAFT_LIFECYCLE_SNAPSHOT_TIMEOUT_SECONDS` | `600` |
| [Node-loss grace](#node-loss) | `-lifecycle.node-lost-seconds` | `BBRAFT_LIFECYCLE_NODE_LOST_SECONDS` | `120` (`0` off; else at least `60`) |
| [Data retention](#auto-stop-and-stopped-disk-retention) | `-lifecycle.data-retention-seconds` | `BBRAFT_LIFECYCLE_DATA_RETENTION_SECONDS` | `1209600` (fourteen days; `0` never) |
| [Disk-pressure threshold](#disk-pressure-eviction) | `-lifecycle.disk-low-percent` | `BBRAFT_LIFECYCLE_DISK_LOW_PERCENT` | `10` (`0` off; else `1`-`90`) |
| [Hydration watcher](#hydration-watcher) | `-lifecycle.hydration-poll-seconds` | `BBRAFT_LIFECYCLE_HYDRATION_POLL_SECONDS` | `5` (at least `1`) |
| [Rebalancing](#rebalancing) | `-lifecycle.rebalance` | `BBRAFT_LIFECYCLE_REBALANCE` | `false` (opt in; needs an object store) |
| [Setup scripts](environments.md#setup-scripts) | `-lifecycle.setup-timeout-seconds` | `BBRAFT_LIFECYCLE_SETUP_TIMEOUT_SECONDS` | `3600` (`1`-`7200`) |
| [Stopped-row retention](#auto-stop-and-stopped-disk-retention) | `-lifecycle.stopped-retention-seconds` | `BBRAFT_LIFECYCLE_STOPPED_RETENTION_SECONDS` | `604800` without an object store, `0` with one |

The snapshot worker, node loss, object-store data retention and eviction are
inert without an object store, and so is chunk garbage collection (its `-gc.*`
flags are in [its own section](#chunk-garbage-collection)); the stopped-row
retention still applies.

## Hosting, webhook and limit settings

These settings cover port hosting, webhooks, quotas and the request limit.

### Edge

See [the edge](edge.md) for TLS modes and deployment layouts. The `api` role
reads `-edge.domain` and `-edge.url-port` too, to build URLs; the rest belong
to the `edge` role.

| Flag | Env | Default |
|---|---|---|
| `-edge.domain` | `BBRAFT_EDGE_DOMAIN` | empty (port hosting off) |
| `-edge.url-port` | `BBRAFT_EDGE_URL_PORT` | `443` |
| `-edge.listen` | `BBRAFT_EDGE_LISTEN` | `127.0.0.1:8443` |
| `-edge.api-host` | `BBRAFT_EDGE_API_HOST` | empty (no API passthrough) |
| `-edge.api-upstream` | `BBRAFT_EDGE_API_UPSTREAM` | empty; a loopback address, required with `-edge.api-host` |
| `-edge.tls-mode` | `BBRAFT_EDGE_TLS_MODE` | empty; the `edge` role needs `acme`, `static` or `off` |
| `-edge.tls-cert-file` | `BBRAFT_EDGE_TLS_CERT_FILE` | empty (`static`) |
| `-edge.tls-key-file` | `BBRAFT_EDGE_TLS_KEY_FILE` | empty (`static`) |
| `-edge.acme.directory` | `BBRAFT_EDGE_ACME_DIRECTORY` | empty (`acme`) |
| `-edge.acme.email` | `BBRAFT_EDGE_ACME_EMAIL` | empty (`acme`) |
| `-edge.acme.ca-file` | `BBRAFT_EDGE_ACME_CA_FILE` | empty (system roots) |
| `-edge.dns-provider` | `BBRAFT_EDGE_DNS_PROVIDER` | empty; `dnsimple` or `challtestsrv` |
| `-edge.dnsimple.token-file` | `BBRAFT_EDGE_DNSIMPLE_TOKEN_FILE` | empty |
| `-edge.challtestsrv.url` | `BBRAFT_EDGE_CHALLTESTSRV_URL` | empty (testing) |
| `-edge.dns.nameservers` | `BBRAFT_EDGE_DNS_NAMESERVERS` | empty (the zone's authoritative servers) |

### Webhooks

See [webhooks](webhooks.md#server-settings).

| Flag | Env | Default |
|---|---|---|
| `-webhooks.allow-private-targets` (`api`, `webhooks`) | `BBRAFT_WEBHOOKS_ALLOW_PRIVATE_TARGETS` | `false`; tests and private networks only, also allows ports other than 443 |
| `-webhooks.ca-file` (`webhooks`) | `BBRAFT_WEBHOOKS_CA_FILE` | empty (system roots) |
| `-telemetry.allow-private-targets` (`api`, `webhooks`) | `BBRAFT_TELEMETRY_ALLOW_PRIVATE_TARGETS` | `false`; tests and private networks only, also allows ports other than 443 and 4318 |
| `-telemetry.ca-file` (`api`, `webhooks`) | `BBRAFT_TELEMETRY_CA_FILE` | empty (system roots) |

### Event streams

`GET /sandboxes/{sandboxId}/events/stream` ([api.md](api.md#event-stream))
wakes its streams from one PostgreSQL channel, `bbraft_agent_stream`, with the
sandbox id as the payload. The writers of agent events, texts and prompt runs
send it from inside their transaction, once per transaction and only when the
transaction changed something a stream shows: a batch of the agent server
(text deltas included), a server-written event, a prompt queued, a run that
ended. A `NOTIFY` takes a database-wide lock while its transaction commits,
so these commits queue one after another for that moment; a batch that changed
nothing (an identical replacement, a repeated delta) sends none. Each api
instance holds one `LISTEN` connection for all its streams, pings it after 30
seconds without a notification, and reads from a pool of 8. Both are held only
while streams are open: the instance dials the `LISTEN` connection when its
first stream opens and hangs up a minute after its last one closed, and the
pool opens connections as streams read. Every stream also
reads again at each 15-second heartbeat, so a lost notification, or a writer
that does not notify, costs 15 seconds at most.

The upgrade that brings the streams (migration 00045) numbers every stored
agent event in one transaction and holds an `ACCESS EXCLUSIVE` lock on the
agent event tables until it ends: the agent servers' writes and the event
reads wait meanwhile. At the sizes of an install today that takes a moment; an
install with millions of agent events should plan for a short pause.

### Agent model catalog

The `api` role keeps a catalog of the agent harnesses and their models: for each
harness its models (`id`, `name`), the reasoning efforts each accepts, whether it
has fast and ultrafast mode, and the harness's default model. It is read once at
start and shared read-only. It answers `GET /api/v1/provider-models` and decides
which prompts and saved settings may ask for fast or ultrafast mode
([Agents](api.md#agents)). A model the catalog does not list still runs when a
prompt names it; it just has neither tier.

| Flag | Env | Default |
|---|---|---|
| `-agents.catalog-file` | `BBRAFT_AGENTS_CATALOG_FILE` | empty (the catalog built into the server) |

The built-in catalog is a starting list, not a promise: it holds only model ids
written as ids in the harnesses' published documents (each provider's `sources`
names them) and only the tiers those documents state, so it is short, and
`kimi` and `mistral` have no models in it. The operator maintains the list: copy
`internal/agentcatalog/catalog.json`, edit it and point the flag at the copy,
which replaces the built-in catalog as a whole (nothing is merged). The file is
JSON:

```json
{
  "providers": [
    {
      "provider": "codex",
      "defaultModel": "gpt-6.1-sol",
      "models": [
        {"id": "gpt-6.1-sol", "name": "GPT-6.1 Sol", "reasoningEfforts": ["low", "high"],
         "fastMode": true, "ultrafastMode": true}
      ]
    }
  ]
}
```

`provider` is a canonical harness name (`claude`, `codex`, `pi`, `opencode`,
`prime-agent`, `kimi`, `mistral`; aliases are not accepted in the file) listed
once; model ids are unique within a provider; `reasoningEfforts` are some of
`none`, `low`, `medium`, `high`, `xhigh`, `max`; `defaultModel` is one of the
provider's models, or empty when the harness's own default runs and you do not
want to name it. Members the format does not define are refused, except
`description` (free text), and a provider may carry `sources` (free text for
whoever maintains the file). The server refuses to start, naming the flag, the
file and the first rule broken, when the file cannot be read, is over 1 MiB or
breaks one. A change needs a restart of the `api` role.

### Quotas and the request limit

See [quotas and rate limits](quotas.md). These belong to the `api` role.

| Flag | Env | Default |
|---|---|---|
| `-quota.profiles-file` | `BBRAFT_QUOTA_PROFILES_FILE` | empty (only `unlimited`) |
| `-quota.default-profile` | `BBRAFT_QUOTA_DEFAULT_PROFILE` | `unlimited` |
| `-server.ip-rate-limit` | `BBRAFT_SERVER_IP_RATE_LIMIT` | `10000` requests per address per 60 s; `0` off |
| `-server.ip-rate-limit-tracked` | `BBRAFT_SERVER_IP_RATE_LIMIT_TRACKED` | `100000` addresses |
| `-server.event-streams-per-account` | `BBRAFT_SERVER_EVENT_STREAMS_PER_ACCOUNT` | `16` open event streams per account on one api instance |
| `-server.event-streams-max` | `BBRAFT_SERVER_EVENT_STREAMS_MAX` | `1000` open event streams per api instance |
| `-server.trusted-proxies` | `BBRAFT_SERVER_TRUSTED_PROXIES` | empty (`X-Forwarded-For` ignored) |
| `-api.org-header-aliases` | `BBRAFT_API_ORG_HEADER_ALIASES` | empty (only `X-Bbraft-Org` picks the wallet by header); a comma list of other header names that do |
| `-api.seconds-per-dollar` | `BBRAFT_API_SECONDS_PER_DOLLAR` | `0` (no price); the billable machine-seconds one dollar buys, for the `dollars` of usage and cost ([machine time](api.md#machine-time)) |
| `-api.snapshot-download` | `BBRAFT_API_SNAPSHOT_DOWNLOAD` | `false`; `true` lets `GET /snapshots/{snapshotId}/download` answer signed URLs of the object store, which show tenants its endpoint, bucket, access key id and object keys ([signed URLs of a snapshot](api.md#signed-urls-of-a-snapshot)) |

## Authentication bootstrap

At startup the `api` role loads the key file once, creates or maps every
configured owner name to a durable account UUID (`EnsureAccount`), and
persists every key digest under its configured key id (`EnsureAPIKey`) as a
`legacy` key. On each request the bearer middleware:

1. validates the `Bearer` token and public prefix;
2. reads the key's `api_keys` row by the token's SHA-256 (one `SELECT`, no
   cache) and compares the stored digest in constant time; an unknown or
   revoked key is `401 unauthorized`, an expired one `403 api_key_expired`;
3. puts the key's owner and scope (actions, sandboxes, environments, org,
   expiry, public id) in the request's identity and counts the request for
   the next batched write of key use;
4. checks the key's actions against the route table (below);
5. only then calls a handler.

A storage failure in step 2 is a safe `500 http_500` before any handler
effect, never a silent `401`. Foreign-owner resources answer the same `404`
as missing ones. Open command streams and process attaches read their key
again every 10 seconds by its id and end with an `api_key_revoked` or
`api_key_expired` error frame; a teammate's stream in an organization's sandbox
also reads whether they may still use it. Guest calls have no key: they keep their own
allowlist and are never looked up.

### Route table

`api.AuthzRoutes` (`internal/api/authz_routes.go`) is one table with an entry
for every route the `api` role registers: the exact `http.ServeMux` pattern
(`"GET /api/v1/sandboxes/{sandboxId}"`), the API-key action a request needs
(`sandbox.read`, `exec`, `file.write`, `account.admin`, ...) and the access
level it will need (`account`, `sandbox-view`, `sandbox-use`,
`sandbox-owner`, `public` or `guest-only`). The actions and levels are
defined in `internal/authz`.

- **Checked at startup.** Routes register through an `authz.Recorder`.
  After the last one, `authz.Check` compares the registered patterns with
  the table; a route without a rule, or a rule whose route is gone, stops the
  `api` role, and the log names each pattern. The root entries that only
  hand requests to the `/api/v1` mux (`Recorder.Mount`) are not routes and
  have no rule.
- **Deny by default.** In the bearer stack, after the key lookup,
  `authz.Enforce` finds the pattern a request matches and lets it through
  only when the key holds `*` or the rule's action. Anything else, including
  a route without a rule, answers `403 api_key_action_forbidden`. A request
  that matches no route still gets its `404 not_found` or
  `405 method_not_allowed`.
- **Keys from the key file hold `*`.** A key's actions come from its
  `api_keys` row; file keys have full access. Levels are recorded but not
  checked yet, and a key's sandbox and environment lists are carried in the
  request's identity but not checked yet either.
- **Adding a route.** Register it with its path constant and add one entry
  with the same constant to `api.AuthzRoutes` in the same change: the action
  it needs, and its level. Guest calls do not pass through the check; their
  own allowlist (`internal/server/guestcalls`) decides what they reach.

## HTTP behavior

- Requests under `/api/v1` and `/api/bbraft` are limited per client address
  before authentication; see
  [the request limit](quotas.md#per-address-request-limit).
- Method-pattern `http.ServeMux` routes; unmatched paths and wrong methods
  answer the API error envelope (`not_found` / `method_not_allowed`).
- `apierr.RequestID` adds `X-Request-Id` to every response. Responses are
  `Cache-Control: no-store`.
- `GET /healthz` is unauthenticated liveness only: no build, database, host
  or node details.
- Header time and size are bounded (`ReadHeaderTimeout`, `IdleTimeout`,
  `MaxHeaderBytes`). There is deliberately no short `ReadTimeout` or
  `WriteTimeout`, so streamed commands and uploads can run long.
- `POST /api/v1/sandboxes/{sandboxId}/files/upload-url` issues a signed,
  short-lived upload URL under bearer authentication.
- `POST /api/v1/sandboxes/{sandboxId}/files/download-url` issues a signed,
  short-lived download URL under bearer authentication.
- The eight core file routes are registered on the authenticated `/api/v1`
  mux: `GET`/`PUT`/`DELETE /files`, `GET /files/list`, `GET /files/info`,
  `POST /files/folder`, `POST /files/move` and `POST /files/permissions`.
  They read the owner-scoped sandbox through the same lookup the command
  routes use, wait up to 60 seconds for a starting sandbox, cap inline reads
  and writes at 5 MiB and stream with the frozen node contract.
- `GET /files/search`, `GET /files/find` and `POST /files/replace` are
  registered with them and go to the node's `SearchFiles`, `FindInFiles` and
  `ReplaceInFiles` (the guest runs them in its credential-dropped file helper
  and never follows a symlink). Search and find need `file.read`, replace
  `file.write`; a node that predates them answers `502 sandbox_direct_failed`.
  The server checks the pattern, regex and limits before it looks the sandbox
  up, and checks every answer of the node against the same limits.
- `POST /api/v1/sandboxes/{sandboxId}/sshkey` installs one OpenSSH public key
  through the node's `AddSSHKey` under bearer authentication and returns
  `machineIp`, `sshUser`, `sshEndpoint` and the public `hostKey`. It reads the
  owner-scoped sandbox, refuses a non-running or stale boot with `400
  machine_not_running` (never `409`), and stores the endpoint and host key only
  after a successful installation for the same node and lifecycle generation.
  The API exports the pair as the nullable `sshEndpoint` on `get` and list only
  in `ready`/`idle`/`running`; stop, resume or a terminal error clears it.
  `UNAVAILABLE` from the node is `503 ssh_host_key_unavailable` with
  `retryAfterSeconds: 5` and stores nothing; node failures are `502
  sandbox_direct_failed`. The guest installs the forwarded public key in
  `authorized_keys`; the control plane does not persist user public or private
  keys, and never logs key material. The host key is public by design.
  Nodefake returns reference metadata only: this route makes no real SSH
  reachability promise.
- `PUT /api/bbraft/uploads/{token}` and `GET /api/bbraft/downloads/{token}`
  are the two signed receivers and the only API routes outside bearer
  authentication: the HMAC-signed token is the credential and authorizes one
  owner, sandbox and canonical path. The upload receiver streams the raw
  body to the guest in bounded chunks and answers with the extension-only
  `file.uploaded` envelope (`path`, `size`). The download receiver validates
  the node's first message before writing headers, then streams raw
  `application/octet-stream` bytes with backpressure and an `attachment`
  filename; after the headers a node failure aborts the connection instead
  of appending an error to the file. Invalid tokens answer the same safe
  `404`. Absolute URLs always come from the trusted `server.public-url`,
  never from the request `Host` or proxy headers. Both routes are documented
  in `api/bbraft-ext.yaml`.

The API role omits the public receiver token paths from its logs;
`TestRunReceiverTokensNeverReachRoleLogs` proves an issued and a rejected token
never reach the role's log output for upload or download. The server does not
ship a general access-log redactor. Any access log in front of the API MUST
redact the receiver token path segment or record only the route template.

## Lifecycle

The `lifecycle` role uses its own store and gateway dialer. Intervals:

| Flag | Default | Env |
|---|---|---|
| `-lifecycle.retry-seconds` | `5` | `BBRAFT_LIFECYCLE_RETRY_SECONDS` |
| `-lifecycle.reaper-seconds` | `60` | `BBRAFT_LIFECYCLE_REAPER_SECONDS` |
| `-lifecycle.job-poll-seconds` | `15` | `BBRAFT_LIFECYCLE_JOB_POLL_SECONDS` |
| `-lifecycle.stopped-retention-seconds` | `604800` (seven days) without an object store, `0` (off) with one | `BBRAFT_LIFECYCLE_STOPPED_RETENTION_SECONDS` |
| `-lifecycle.data-retention-seconds` | `1209600` (fourteen days; `0` never) | `BBRAFT_LIFECYCLE_DATA_RETENTION_SECONDS` |
| `-lifecycle.snapshot-interval-seconds` | `60` | `BBRAFT_LIFECYCLE_SNAPSHOT_INTERVAL_SECONDS` |
| `-lifecycle.snapshot-timeout-seconds` | `600` | `BBRAFT_LIFECYCLE_SNAPSHOT_TIMEOUT_SECONDS` |
| `-lifecycle.node-lost-seconds` | `120` (`0` disables, else at least `60`) | `BBRAFT_LIFECYCLE_NODE_LOST_SECONDS` |
| `-lifecycle.disk-low-percent` | `10` (`0` disables, else `1`–`90`) | `BBRAFT_LIFECYCLE_DISK_LOW_PERCENT` |
| `-lifecycle.hydration-poll-seconds` | `5` (at least `1`) | `BBRAFT_LIFECYCLE_HYDRATION_POLL_SECONDS` |
| `-lifecycle.setup-timeout-seconds` | `3600` (`1`–`7200`) | `BBRAFT_LIFECYCLE_SETUP_TIMEOUT_SECONDS` |
| `-lifecycle.rebalance` | `false` (opt in; needs an object store) | `BBRAFT_LIFECYCLE_REBALANCE` |

With an object store configured, every ready sandbox with snapshots on gets a
generation every `-lifecycle.snapshot-interval-seconds` (±10 % jitter): the
lifecycle role enqueues one `sandbox.snapshot` job per due sandbox, and the
job asks the sandbox's node for `SnapshotVM` under the per-sandbox guard,
bounded by `-lifecycle.snapshot-timeout-seconds`. A node that refuses
(`FAILED_PRECONDITION`, for example a node without an object store) is logged
once per sandbox and node and retried after ten intervals; the sandbox is
never failed for it. A stop writes a final generation from the stopped disk
after the VM is off; if that fails the stop is `failing` and retries, unless
`force` was asked, which stops with the previous generation. A sandbox created
with `snapshots: false` is never uploaded: a requested stop or an auto-stop
deletes the VM and its disk, and it cannot be resumed (`409 snapshots_disabled`).
Without an object store the role behaves as in Phase 1: no snapshot jobs, and stops keep only
the node-local disk.

Handlers are fixed at worker construction. The lifecycle role constructs the
saved-snapshot plugin once, passes `plugin.Handlers()` through
`Options.Handlers` and runs the snapshot reconciler beside the worker under the
same role context, joining both on shutdown. No mutable handler registration
exists. The API role registers the four `/api/v1/saved-snapshots` routes and
the create-from restore adapter directly (replay before resolution).

### Auto-stop and stopped-disk retention

Reaching a sandbox's `ttlSeconds` deadline **archives** the sandbox (a durable
stop: the VM is stopped, its disk is kept on the same node, and the vCPU and
memory reservation is released) instead of deleting it. Acceptance is
transactional against the deadline: a concurrent TTL extension or manual stop
wins. `ttlSeconds: null` disables auto-stop.

An archived sandbox keeps its retained disk until one of:

1. a resume boots it again on the same node (capacity is re-reserved
   atomically there),
2. its stored data expires (see below),
3. the stopped-retention reaper deletes it,
4. a disk-pressure eviction gives the disk up (below), or
5. an explicit `DELETE`.

The stopped-retention reaper deletes sandboxes that have been stopped longer
than `-lifecycle.stopped-retention-seconds` (`0` disables retention deletion;
the value must be nonnegative and fit a duration). Without an object store the
default is seven days; with one the default is `0` (off), because the data
itself expires instead and the row should survive so the client can still see
what happened to its sandbox. It records an ordinary explicit deletion and uses
the normal deletion acceptance and delete worker: the acceptance rechecks
state, stopped time and concurrent stop/resume work under the row lock, so an
old candidate can never delete a sandbox that resumed meanwhile, and capacity
is released exactly once. A resume that fails against a missing retained disk
ends in a terminal error without creating a replacement disk.

With an object store configured, the **data-retention reaper** expires the
stored data of an archived sandbox stopped longer than
`-lifecycle.data-retention-seconds` (`BBRAFT_LIFECYCLE_DATA_RETENTION_SECONDS`,
default 14 days; `0` never expires data). Each candidate is accepted in its own
transaction that rechecks state, stopped time, expiry and concurrent
stop/resume work under the row lock, oldest stop first. Acceptance sets
`dataExpiredAt` on the sandbox, releases the retained disk reservation exactly
once, clears the local disk reference and records an eviction so VM
reconciliation deletes the copy on the node that held it. The sandbox row
stays in `archived` with `dataExpiredAt` until an explicit `DELETE`, and an
event `sandbox.data_expired` records the transition. Resume, fork and
`POST /saved-snapshots` from an expired sandbox answer
`409 snapshot_data_expired`. Saved snapshots never expire: they are independent
artifacts, and one taken before the source expired stays restorable.

Without an object store there is no stored data to expire, so data retention is
always off and Phase 1's stopped-disk deletion above is the only reaper
window.

### Failed VMs

The server never deletes the only copy of a disk that nobody asked it to delete.
When the VM of a `ready`, `idle` or `running` sandbox has failed (QEMU crashed
or was killed, the host rebooted, the guest powered itself off, a restore lost
the object store), the reaper stops the sandbox itself. It is an ordinary stop
operation and job: `archiving`, then `archived`, with the VM's vCPUs and memory
released and its disk kept on the node. The sandbox carries the reason in its
`error` field, and so do its events and the `sandbox.archived` webhook:

| Reason | What happened |
|---|---|
| `vm_failed` | the VM failed |
| `hydration_failed` | the object store was unreachable for so long that a restore could not go on |
| `vm_stopped` | the VM was found off |
| `node_lost` | the node was [lost](#node-loss) and no generation of the disk exists |
| `boot_failed`, or another reason of a resume | a resume did not boot the kept disk; it is kept still |

**Nothing resumes it automatically.** A resume boots the kept disk. If the disk
was still hydrating, the resume continues from where it was, so writes made since
the restore are kept.

The same is done for a sandbox in `error` that was ready once and whose VM still
exists, such as one an older server left behind. A sandbox that was never ready
is different: its failed first boot ends in `error` and its VM is deleted. With
`snapshots: false` the disk is kept too, until the next requested stop, the
retention or a delete.

Like every stop, this one takes a final generation, when the disk is complete and
snapshots are on. Two things follow from its being cut after a crash:

- **The last generation from before the failure is kept as well**, beyond
  `-gc.history-seconds`, until the sandbox is ready again, deleted or expired:
  nobody has booted the newer one yet, and its file system may be damaged. No API
  call restores that older generation yet: a fork, a save or a resume on another
  node uses the latest one. The way back that exists is a saved snapshot from
  before the failure.
- **When there is no final generation** (the disk was not fully hydrated,
  snapshots are off, the node refused the snapshot, or the node was lost), the
  kept disk is the only copy of the last writes. The same holds when a resume takes over a stop, anyone's,
  before that stop has saved the disk, and then does not boot. The server marks
  such a disk: the sandbox resumes only on that disk's node, and node loss, disk
  pressure and rebalancing never give the disk up. `ready` clears the mark, and so
  does a later stop that saves the disk. A fork or a save meanwhile uses an older
  generation, or finds none, so resume the sandbox first.

While the object store is unreachable, the stop of a complete disk keeps
retrying its final generation and the sandbox stays `archiving`. A resume takes
that stop over.

If the node cannot prove the VM's QEMU dead, the stop is `failing` and is retried
without limit. It never ends in a delete.

### Node loss

With an object store configured (without one there is nowhere to continue
from, so node loss stays off), a node is **lost** when the inventory has not
observed it connected for
`-lifecycle.node-lost-seconds` (default 120 s; `0` turns node loss off, and any
other value must be at least 60 s, two inventory polls). A link that drops and
comes back within that grace moves nothing. The reaper checks every round and,
for each sandbox of a lost node, decides under the sandbox's guard (so no
snapshot, stop or resume call is in flight for it) and commits in one
transaction that rechecks the row and that the node is still lost, so two
lifecycle workers never act twice on one sandbox:

| Sandbox on the lost node | Snapshot generation | Outcome |
|---|---|---|
| ready / idle / running | completed generation | moved: `provisioning` on another node, which restores the last generation (`sandbox.moved` event, chain continued); writes after that generation are lost |
| ready / idle / running | none, or snapshots off | `archived`, reason `node_lost`: the disk on the lost node is the only copy, so it stays the sandbox's and resume waits for the node |
| archived, disk on the node | completed generation | stays archived with its disk only in the object store; the next resume restores it on another node |
| archived, disk on the node | none, or the disk is marked as the only copy of its last writes ([Failed VMs](#failed-vms)) | unchanged: resume waits for the node |
| archiving (stop in flight) | completed generation | stop completed, archived from that generation; later writes are lost, also when the server stopped the sandbox itself because its VM failed |
| archiving (stop in flight) | none | unchanged: the stop keeps retrying |
| provisioning / provisioned / cloning | | left to its job |

A move places the sandbox like a cross-node resume: never on the lost node or
a node that still holds an evicted copy, only on nodes with the generation's
image and a working object store, with a disk never smaller than the
generation's. When no node has room the sandbox stays where it is (one
warning) and is moved on a later round. If the restore then fails for good,
the sandbox ends stopped with no local disk, like a failed cross-node resume.
Every outcome that continues from the object store releases the lost node's
reservation and records its copy as an eviction: when the node returns, VM
reconciliation deletes that copy before anything else looks at its inventory, so
it is never reported unknown, started or snapshotted, and capacity accounting
never counts it. Until then the old VM may still run on a node that is only cut
off from the control plane; nothing reaches it through the API.

A sandbox archived as `node_lost` has no eviction. Its vCPUs and memory are
released, its disk stays reserved on the lost node, and the disk is marked as the
only copy. When the node returns and the VM still runs there, the reaper stops
it and never deletes it; what it wrote meanwhile is on the disk. A resume that
comes first does the same before it starts the VM. Nothing resumes the sandbox
automatically. If the node never returns, its data is gone. A delete and the
retention windows work meanwhile, and the node deletes the copy when it returns.

A node that is only cut off from the server would keep running its copy of a
moved sandbox, guest network included. The node's **self-fence** prevents
that: a node with a self-fence of S seconds (reported in its `Info`; the node
role defaults to 60) that has heard nothing from the server for S seconds
stops every running VM, keeps the disks and marks the VMs fenced. It checks
once a second, so the fence fires at most S + 1 s after the last contact. It
must fire before node loss can move anything:

    S + 1 <= grace - margin,  margin = inventory poll (30 s) + 15 s

so S <= 74 with the default 120 s grace. The node accepts S = 0 or 30 to
3600, so a self-fence fits only a grace of at least 76 s: with the 60 s
minimum the reaper always warns. The margin covers an inventory
observation up to one poll older than the node's last contact, plus time to
stop the VMs. While node loss is on, the lifecycle reaper logs one warning per
node and value for a node without a self-fence (S is 0, or not reported by an
older node) and for one whose S does not fit, with the node, S, the grace and
the largest S that fits.

When a fenced node returns there are three outcomes:

- **Moved.** Node loss moved the sandbox, so its copy is an eviction:
  reconciliation deletes it first, as above, and anything written to it after
  the last completed generation is lost.
- **Archived.** Node loss archived the sandbox as `node_lost`. Its VM is stopped
  already and stays so, with its disk, until a resume.
- **Not moved.** The sandbox is still ready on that node with a stopped,
  fenced VM. Reconciliation enqueues one `sandbox.unfence` job per fence,
  which starts the VM again in place with StartVM (event
  `sandbox.fence_resumed`). The sandbox stays `ready` throughout, and commands
  fail meanwhile as against any unreachable VM. Detached processes are
  `LOST`, as after any stop. If the VM cannot be started (event
  `sandbox.fence_resume_failed`, code `start_failed`), no second job runs for
  that fence; the reaper logs one warning, and a stop and resume of the
  sandbox recovers it. That is also the outcome on a node that lost the
  [environment feature](environments.md#when-it-does-not-work) meanwhile (an older
  `bbraft-node`), when the sandbox needs something of it; a sandbox that needs
  nothing of it starts there with its own `env`.

Without a self-fence, node loss assumes the lost node is really gone: a node
only cut off keeps running its copy until it reconnects.

Three guards keep an outage of the control plane itself from looking like
node loss:

1. **Startup.** A lifecycle worker does nothing for node loss until it has
   run for the grace, so nodes can reconnect after a server restart.
2. **Observer.** A node counts as lost only while at least one other node was
   observed within the grace. When every node is stale at once, the
   inventory poller (the `nodehub` role) is the likelier failure, and with
   split roles a `nodehub` outage would otherwise move or archive every sandbox
   of the install. A single-node install therefore never declares its node
   lost: its sandboxes wait for that node, which is also the only place they
   could run.
3. **Live probe.** A node whose `Info` still answers through the gateway is
   not lost, whatever its inventory row says.

A `nodehub` restarted alone while the lifecycle role keeps running can still
see a node that reconnects slowly as lost once another node has reconnected;
the live probe narrows that window, and running the roles in one process (the
default) avoids it.

### Deletion steps and forgetting a node

A sandbox deletion is accepted at once (the sandbox is gone from the API) and
completes when each of its steps proved its part, in the lifecycle role (what
each step erases, what a deletion does not reach and the retention settings are on
[Data retention and deletion](data-retention.md)):

| step | proof |
|---|---|
| `node`, one per node the sandbox ever used | `EraseSandbox` on that node answered 0 items left |
| `output` | no output row left, and a listing of the sandbox's object prefix that began at least 50 s after the deletion found nothing (without an object store, the row count alone) |
| `records` | a recount finds no command record, event, webhook or telemetry delivery, process sample, setup row (with its repositories), port, job payload or stop error text of the sandbox left |
| `sink`, only when the sandbox's output was shipped to the [log sink](#log-sink) | the time is past the end of what was shipped plus the store's retention plus 2 hours; evidence of kind `aged` with those times |
| `snapshots` | a completed collector round that started one grace after the deletion (and after the last upload of its snapshots could land) found every manifest of its snapshots gone, or kept for a fork, a saved snapshot or a job ([Chunk garbage collection](#chunk-garbage-collection)) |
| `caches` | every node that is not forgotten reports the cache epoch of that round |

A step that can't prove its part waits and is tried again, without limit: a
node that is away is asked again every minute, an older node without
`EraseSandbox` every ten minutes after its VM was deleted. The reservation
of the sandbox comes back as soon as the node it ran on proved its erase.
The deletion reads `blocked` while a step has been waiting past its expected
time; `GET /api/bbraft/deletion-operations/{id}` lists the steps with their
evidence (counts, times and kinds only).

When a node is destroyed with its disks and will never come back, the
operator declares it so; its node steps then end with evidence of kind
`forgotten`:

```sh
bbraft-server node forget -node.id node-a -database.url-file /etc/bbraft/database-url
```

The command takes `-database.url-file` (or `BBRAFT_DATABASE_URL`/`_FILE`),
`-node.id` (`BBRAFT_NODE_ID`) and `-lifecycle.node-lost-seconds`, the
install's node-loss grace. It is refused while the node's link is connected
and while the node was up within the grace, whatever the grace is set to.
"Connected" is what the database knows: the link opened, or the inventory saw
the node, within the last 90 seconds (the scheduler's fresh window).
Forgetting is for good: the node hub refuses that node's link from then on,
and it refuses every node's link while it cannot record the link in the
database, so a forgotten node never slips in during an outage. The command's log line
holds the node id and the time only.

### Disk-pressure eviction

With an object store configured (without one a stopped sandbox's retained
disk is the only copy, so eviction stays off), each reaper round finds the
nodes whose reported free disk is below `-lifecycle.disk-low-percent` of
their total (default 10; `0` disables, and values above 90 are refused).
On each pressured node it gives up retained stopped disks, least recently
stopped first, until the node's estimated free disk reaches the threshold;
the next inventory poll corrects the estimate.

A disk is only ever given up when it equals the stop's final generation —
the completed generation cut at or after the stop was requested — so the
eviction loses nothing. The eviction commits first: one transaction that
rechecks the row releases the disk reservation, clears the node and
local-disk pointers, records a `sandbox.disk_evicted` event with reason
`disk_pressure` and opens an eviction row for the copy. A resume admitted
after the commit already sees no local disk and restores from the store.
The node's copy is then deleted — right away, or by VM reconciliation when
the first delete fails, before anything else uses that node's inventory. A
stopped sandbox without that generation is never a candidate, and neither is one
whose disk is [marked as the only copy](#failed-vms) of its last writes (logged
once per sandbox). After the
eviction the disk exists only in the object store, and a later resume
restores it through the ordinary resume path, possibly on the same node.

### Rebalancing

A VM must fit on one node, so a create answers `503 out_of_capacity` when the
free vCPUs, memory and disk are spread over several nodes. With
`-lifecycle.rebalance` (off by default, and only with an object store) a
single create, fork or resume that was refused for want of **disk** makes room
first, in the API role: among the nodes whose vCPUs and memory already fit, it
picks the one that needs the fewest evicted GiB (then the fewest sandboxes,
then the lowest id) and gives up the retained disks of stopped sandboxes
there, least recently stopped first, until the request fits. It then deletes
the node's copies, one at a time and each bounded at 30 s, and places the
request once more. The log gets one `rebalanced node for placement` line with
the node, the number of evicted sandboxes and the GiB freed.

Only disks that disk-pressure eviction may give up qualify (the disk equals
the stop's final generation, so nothing is lost), and each is taken under its
per-sandbox guard after a row recheck: a sandbox another job is working on,
or one resumed or deleted meanwhile, is skipped. A vCPU or memory shortfall
never rebalances (stopped sandboxes hold neither), nor does a `failFast`
request or a create with `count`; those answer `503 out_of_capacity` as
before. Rebalancing can only free disk, and live migration of running
sandboxes is out of scope. The evicted sandbox keeps its data in the object
store and resumes from there later (a restore from the object store, lazy where
the node supports it, instead of booting its kept disk). A failed delete leaves
the open eviction row for VM reconciliation. The event reads
`sandbox.disk_evicted` with reason `rebalance`.

### Health watcher

A node that supports health checks probes each of its running VMs. Every 15
seconds the lifecycle role asks each such node for its inventory and records
what changed on its `ready`, `idle` and `running` sandboxes:

- a healthy sandbox reported degraded gets `health: "degraded"`, a
  `healthReason` (`network_unreachable`, `guest_agent_unreachable` or none) and
  `degradedSince`, and a `sandbox.degraded` event;
- a degraded sandbox reported healthy again gets a `sandbox.recovered` event;
- an unknown report changes nothing, and a node that does not answer is skipped
  until the next round.

Both events reach [webhooks](webhooks.md#events). Health describes one boot: a
stop, resume, move or deletion clears it without an event. A recover keeps the
boot, so the sandbox stays degraded until its node reports it healthy. The
watcher only reports; it never restarts or moves a sandbox.

### Warm pool

A **pool VM** is a VM the lifecycle role boots ahead of time from a node's
default image at a standard machine type. It has no
owner, no hostname and no secret, and its SSH ingress is held shut, so nothing
reaches it. A create from the base image at the same type takes a ready pool
VM instead of booting one: the sandbox gets the VM's id, the server assigns it
its hostname and boots its environment, and the create finishes in a fraction
of a boot. Nothing changes on the wire; with the pool off, or no ready VM, the
create boots one as before. A create that restores a snapshot, forks, uses a
share code, hosts ports at create time or makes several sandboxes (`count`)
never takes a pool VM.

The pool is off until a size is set:

| Flag | Environment | Default | Meaning |
|---|---|---|---|
| `-pool.size` | `BBRAFT_POOL_SIZE` | empty (off) | VMs kept per machine type, `small=0,default=2,large=0,xlarge=0`. A type left out is 0. At most 1000 each. |
| `-pool.max-age` | `BBRAFT_POOL_MAX_AGE` | `24h` | A ready pool VM older than this is replaced (1m or more). |
| `-pool.interval` | `BBRAFT_POOL_INTERVAL` | `10s` | Pause between two rounds of the pool's loop (1s or more). |

The loop runs in the `lifecycle` role, any number of replicas of it. Each
round fills every type to its size, counting the VMs that are `creating` or
`ready` on nodes that are fresh, not forgotten and have the `assign` and
`environment` features, and spreads them over nodes. Rows are leased
(`FOR UPDATE SKIP LOCKED`), so replicas never work one VM twice, and a crash
in the middle of a boot is picked up when its lease runs out.

**What counts where.** A pool VM holds capacity: its vCPUs, memory and disk are
reserved on its node like a sandbox's, so the scheduler sees the node as that
much fuller. When a real create finds no room on a node, that node's ready pool
VMs count as free: the create gives up as many as it needs and the provision
job deletes them before it boots its own. A pool VM is billed to nobody and is
never in an account's quota, usage, events or telemetry; no API lists it.

**Replacement.** A ready pool VM is deleted and replaced when it is older than
`-pool.max-age`, when its image is no longer its node's default image (an image
change), when its node loses the `assign` or `environment` feature, or when its
node is forgotten. A stale VM is never handed out. Node reconciliation deletes
a VM the node reports as a pool VM that has no row, and drops a row whose VM is
missing or not ready. A node that is lost, forgotten or short of disk drops its
pool rows and releases their reservations.

**Draining.** Set every size to 0 (or leave `-pool.size` empty) and restart:
the loop deletes the surplus ready VMs, oldest first. VMs already taken are
sandboxes and stay.

**Looking at the pool.** `bbraft-server pool status` reads Postgres and prints,
per node and machine type, the pool VMs by state (`creating`, `ready`,
`taken`, `deleting`), how many ready ones are stale (the ones the replacer
deletes next, by the same condition: older than the max age, from another image
than the node's default, installed for another agent set, or on a node that is
forgotten or lacks the `assign` or `environment` feature) and what they reserve in vCPUs,
MiB and GiB, followed by the configured target per type. It takes
`-database.url-file` (or `BBRAFT_DATABASE_URL_FILE` or the database URL
variable), and `-pool.size`, `-pool.max-age` and `-pool.agents` as the server does, so run it
with the server's environment. `-json` prints one JSON object (`maxAge`,
`targets`, `pools`) for scripts. It writes nothing; a database error exits
non-zero with a message that holds no connection string. There is no HTTP
endpoint.

```
$ bbraft-server pool status
TYPE     TARGET
small    0
default  2
large    0
xlarge   0

max age 24h0m0s

NODE    TYPE     CREATING  READY  STALE  TAKEN  DELETING  VCPUS  MIB    GIB
node-a  default  0         2      0      0      0         8      16384  102
node-b  default  1         0      0      0      1         8      16384  102
```

#### Harnesses in pool VMs

(Overview: [Warm-pool agents](integrated-agents.md#warm-pool-agents).)

By default a sandbox installs an agent harness (pi, OpenCode, ...) the first
time it is prompted. `-pool.agents` moves that work into the pool: each new
pool VM gets the listed harnesses installed before it is ready, so a sandbox
that takes it prompts at once, with no install on the first prompt.

| Flag | Environment | Default | Meaning |
|---|---|---|---|
| `-pool.agents` | `BBRAFT_POOL_AGENTS` | empty (none) | Providers to install, comma-separated: `pi,opencode`. Aliases and any case work (`claude-code` is `claude`, `prime` is `prime-agent`); an unknown provider, or one with no installer (`antigravity`), is a start error. |
| `-pool.agents-timeout` | `BBRAFT_POOL_AGENTS_TIMEOUT` | `10m` | The most all the installs of one pool VM may take (1m to 2h). |

- **How.** After the VM boots, the pool runs `bbraft-agents install <provider>`
  in it as the sandbox user, one provider after another, through the node's
  `Exec`. The installers are pinned and checksummed. No credential of any kind
  goes into the VM: not an API key, not a token; the only environment passed is
  the server's own `BBRAFT_AGENTS_DENY`, as a second guard. The harness lives in
  the sandbox user's home, which assignment keeps.
- **Every role needs the same value.** Each pool row records the set it was
  installed with, and a take only hands out a VM whose set equals the one of
  the server that takes it. Give `-pool.agents` the same value on every
  instance and role (api, lifecycle: the Ansible role renders it from one
  variable, `bbraft_server_pool_agents`). Roles with different values leave
  the pool unusable and replace each other's VMs; `bbraft-server pool status`
  shows the rows of another set in its `OTHERSET` column (`otherSet` in JSON)
  next to the configured `agents`, and takes `-pool.agents` as the server does.
- **Cost.** Installing one harness takes seconds to a minute on a good link
  (measured on x86_64 with the pinned installers: opencode 3 s and 0.26 GB,
  kimi 4 s and 0.19 GB, prime-agent 5 s and 0.53 GB, codex 5 s and 0.57 GB, pi
  6 s and 0.20 GB, mistral/vibe 3 s and 0.56 GB; the network dominates). That
  is about 0.2 to 0.6 GB of the pool VM's disk per harness and about 2.3 GB
  for all six. The installs run apart from the pool's rounds, one provider
  after another in each VM, at most four VMs at once per server instance, so a
  slow install never holds up trimming, replacement or the other rows.
- **Ready only after the installs.** A VM counts as `ready` (and is taken, and
  fills its slot of `-pool.size`) only when every install exited 0. A failed
  install (any other exit code, the timeout, a lost connection) is logged with
  the provider, the exit code and the duration, never the output, and the VM is
  **retired**: deleted and its row dropped, so a half-installed VM is never
  handed out. A failure also puts that node under a **backoff**: no pool VM is
  placed on it for 1 minute, then 2, 4, up to 30 minutes with each further
  failure, until an install succeeds there; each step is one log line, so a
  harness that cannot install does not boot, install and retire VMs in a hot
  loop. The refill of a slot takes the boot plus the installs.
- **Crash recovery.** A `creating` row whose filler died after the boot runs the
  installs again (they are idempotent) before it is ready; a row made for
  another set is retired.
- **Changing the setting.** Each row records the set it was installed with.
  A take only hands out a VM with exactly the server's current set, and a
  ready VM with another set is replaced like a stale one, so after a restart
  with another `-pool.agents` the old VMs are deleted and refilled.
  `bbraft-server pool status` counts a ready VM of another set as stale.
- **The deny guard.** Claude Code is not refused by the product, but a server
  whose own environment has `BBRAFT_AGENTS_DENY` naming a provider of
  `-pool.agents` (aliases and case as there) **refuses to start** with an error
  that names the provider and the variable (the guard is for the roles that run
  the pool, api and lifecycle; `pool status` does not apply it). Machines where
  a harness must never be installed set that variable; the server's value is
  also passed into every install command as a second guard.

### Raw ports

A [raw port](api.md#raw-ports) is stored on the sandbox. Every time the
sandbox's VM starts (create, fork, resume, recover, a move to another node or a
restart after a node was fenced) the lifecycle role asks the node to publish
each of its ports again and records the address it answers.

### Hydration watcher

A lazy restore reaches `ready` before its disk is fully local, so the boot
leaves the sandbox `hydration_pending` and the lifecycle role's hydration
watcher finishes it ([what the API reports](api.md#hydration)). Every restore
admission (create from a generation, fork, resume on another node, node-loss
move) sets the flag and records the restore source; a VM that already reports
itself hydrated at `ready`, such as one restored eagerly, is recorded in the
boot transaction and never waits for the watcher. A resume on the same node
changes neither.

Each round, every `-lifecycle.hydration-poll-seconds` (default 5, at least 1),
the watcher lists the pending `ready`, `idle` and `running` sandboxes and makes
one `ListVMs` call per node that has some, never one call per sandbox. It
accepts a VM only if its sandbox id and restore manifest match the row. For a
VM that reports itself hydrated it sets `hydrated_at` to the time the node
gives, clears the flag and writes `sandbox.hydrated`, in one transaction that
rechecks the row, the node and the lifecycle generation. It does not bump the
row's version, so the watcher never makes a stop or a resume lose its
optimistic lock. A node that does not answer is skipped until the next round.
The same round learns the restore's read order once it is final
([prefetch](#prefetch-of-restores)).

The watcher has no node side effect, so it takes no guard. A VM that fails
with an error naming hydration is handled by VM reconciliation: the sandbox is
archived with the reason `hydration_failed` (any other VM failure is
`vm_failed`) and keeps its disk ([Failed VMs](#failed-vms)). It stays
`hydration_pending`, so the collector keeps the restore source, and a resume
continues the restore.

### Prefetch of restores

A lazy restore reads its disk from the object store on demand. The node
reports the order in which the disk was read (`read_order`, final once the
disk is hydrated, at most 4096 chunk indexes), and the lifecycle role learns
it once per restore, when its hydration watcher sees the order final. It
merges the order into three lists, stored as packed little-endian `uint32`s:
the restored **generation**'s, the **sandbox**'s own (its disk lineage) and,
only for a sandbox its owner created from a saved snapshot without a share
code, that **saved snapshot**'s. A share-code deploy uses the list but never
teaches it. Re-saving a name keeps its list.

The merge is deliberate: the new order first, then the older list's entries
that the new one lacks, cut at 4096, so each run adds to the list and the
newest counts most. (A plain "latest wins" would forget everything an earlier
run learned.) Every restore admission resets
`sandboxes.read_order_learned_at`, so each restore teaches once.

Before every restore from a manifest (create from a saved snapshot, fork,
resume on another node, node-loss move) the job sends the first list present
of: the saved snapshot's (share-code deploys included), the generation's, then
the list of the sandbox that wrote the generation. It first reads the manifest
being restored and keeps only the indexes that are data entries of it, without
repeats, at most 65536, because a later generation or a re-saved name may hold
a different set. It logs `restore prefetch` with the number of entries. A
prefetch is a hint and never fails a restore: a manifest that cannot be read
sends no list (one warning per manifest key), and a node that answers
`INVALID_ARGUMENT` to a create that carried a list is asked once more at once
without it. The job never sets `eager`. The decoded entry sets are cached per
process, keyed by the immutable manifest key, for at most 64 manifests.

## Chunk garbage collection

With an object store configured, the lifecycle role runs a collector that
deletes chunk and manifest objects no generation can restore any more. Only the
server deletes objects.

| Flag | Default | Env |
|---|---|---|
| `-gc.interval-seconds` | `21600` (six hours) | `BBRAFT_GC_INTERVAL_SECONDS` |
| `-gc.grace-seconds` | `86400` (one day) | `BBRAFT_GC_GRACE_SECONDS` |
| `-gc.history-seconds` | `86400` (one day) | `BBRAFT_GC_HISTORY_SECONDS` |
| `-gc.batch` | `1000` | `BBRAFT_GC_BATCH` |

A generation is **live**, and its manifest and chunks are kept, when it is:

1. the latest completed generation of the chain of a sandbox that is neither
   deleted nor expired, or a completed generation of such a sandbox cut within
   `-gc.history-seconds`;
2. the generation such a sandbox was restored from (create from a generation,
   fork, resume on another node, node loss) while its restore is pending
   (a lazily restoring disk still reads that source's chunks, even after a
   newer generation of its own exists), and after that until the sandbox has a
   completed generation of its own cut after it was hydrated;
3. newer than the latest completed generation of such a sandbox, in any status
   (a failed attempt may have written a manifest whose chunks the next attempt
   skips uploading) and its manifest exists;
4. pinned by a saved snapshot that is not deleted or retired, or by a queued or
   running job (a fork, restore or resume reads it);
5. pending, for any sandbox: an attempt may still be writing it;
6. the last one from before the VM of such a sandbox failed, until the sandbox is
   ready again ([Failed VMs](#failed-vms)).

A round marks every manifest in the store that is not a sweep candidate (live,
or younger than `-gc.grace-seconds`) and deletes manifests of generations that
are not live and older than the grace, then chunks that no marked manifest
names and that are older than the grace. A listing or read error aborts the
round: nothing is deleted that the round could not prove dead. A deleted
manifest's generation is marked purged and leaves the listings.

An attempt may skip uploading a chunk that exists, so a sweep must not delete a
chunk an attempt is about to reference. The collector deletes in batches of
`-gc.batch` objects, each under a fence: it sets the `sweeping` flag in the
database (a snapshot attempt does not begin while it is set; the snapshot job
retries a few seconds later), waits until no attempt that could still be writing
remains (pending, or failed by a takeover before its deadline), re-reads the
generations that became live meanwhile, and only then purges the batch and
deletes its objects before clearing the flag. An attempt whose owner died keeps
the sweep waiting until its deadline plus a minute, and so does a failed or
taken-over one while its call may still run: only the attempt's own deadline
proves that call ended. The wait is capped at
`-lifecycle.snapshot-timeout-seconds` plus that minute, after which the batch is
dropped, the flag cleared and the round stops (the next round starts over). Two lifecycle roles never sweep at once: the
second finds the flag set and skips its round.

If a collector dies mid-sweep the flag stays set and snapshot attempts are
refused. The flag records when its sweep started; one older than the wait cap
plus ten minutes is a crashed sweep's. The collector clears such a flag at
start and every minute, and a round that finds one takes it over.

Each round logs one `gc round finished` line at info level with the manifests
and chunks marked, chunks kept, chunks and manifests deleted, bytes freed,
the number of batches, its round id and the epochs it issued. A round that cannot finish (the object store or the
database unreachable, for example while the S3 endpoint moves) logs
`gc round aborted` at warn with the error, and the next round starts on
schedule; a single one needs no action.

A deleted snapshot (`DELETE /snapshots/{id}`) is not live under rules 1 and
5; it stays live under rules 2 and 4 (a fork or a saved snapshot reads it),
and under one more rule: the newest completed generation of a sandbox whose
disk is on a node (running, or stopped with its disk kept) stays until a newer
one completes, because the node's next snapshot reuses its chunks without
uploading them.

**Rounds.** Every round is recorded in `gc_rounds`: its start (database
time), its grace cut (the collector's clock minus the grace) and how it ended:
`completed` (every listing ran to its end and every batch was swept),
`failed` (with the kind of error: `list`, `read`, `delete`, `database`,
`pending_timeout` or `cancelled`, the last one also for a listing that ended
because the round was stopped), `skipped` (another sweep held the fence) or
`abandoned` (left `running` by a process that died, marked after a day). Only
a completed round proves a deletion. Besides its interval, the collector looks
every minute for a deletion waiting for a round and starts one at once; one
that fails or is skipped is tried again after a minute, then two, four and so
on up to the interval. At start it publishes its grace and interval, which
the deletions use for their expected time and their proof.

The proof compares times from three clocks: a round's grace cut is the
collector's (lifecycle process) clock, the time a deletion's last upload
could land is the database's, and an object's age is the object store's. It
holds while those clocks agree within the pending margin (one minute): keep
the database, lifecycle and object-store hosts on NTP.

**Epochs.** Before a batch deletes a chunk, the hashes of the batch's chunks
are committed as a numbered epoch (`gc_epochs`, at most 65536 hashes each).
Every five minutes the lifecycle role brings each linked node's chunk cache to
the last epoch with `DropChunks`: the epochs after the one the node reports,
one call each, or its whole cache when one of them was pruned or the node
answers below what it was asked. A node reporting more than the database ever
issued (a database restored from a backup) moves the numbering above it and
drops its whole cache. An epoch is kept until every node that is not forgotten
reports it, and at most seven days.

Before a round deletes the manifest of a deleted snapshot it reads it, and at
its end records in `gc_generation_sweeps` how many of its chunks stayed
because a live manifest names them or because they were younger than the
grace; the deletion's evidence sums them.

## Object storage

Snapshot data lives in one S3-compatible bucket per installation: Garage
(the default, self-hosted), Cloudflare R2, AWS S3 or another service that
offers the core S3 operations. Configuration selects the service; no other
part of the deployment changes. The `bbraft-server` and `bbraft-node` binaries
share one `-s3.*` flag set, so the same variable names configure both.

| Flag | Env | Notes |
|---|---|---|
| `-s3.endpoint` | `BBRAFT_S3_ENDPOINT` | `http(s)://host[:port]`; empty means AWS S3 |
| `-s3.region` | `BBRAFT_S3_REGION` | the service's configured region, `auto` for R2, the bucket's region on AWS |
| `-s3.bucket` | `BBRAFT_S3_BUCKET` | one bucket per install; key prefixes separate data kinds |
| `-s3.path-style` | `BBRAFT_S3_PATH_STYLE` | `true` for Garage and most self-hosted services |
| `-s3.access-key-id` | `BBRAFT_S3_ACCESS_KEY_ID` | credential identifier |
| `-s3.secret-access-key-file` | `BBRAFT_S3_SECRET_ACCESS_KEY_FILE` | file holding the secret |
| `-s3.location-hint` | `BBRAFT_S3_LOCATION_HINT` | optional, R2 only, applied when the bucket is created |
| `-s3.create-bucket` | `BBRAFT_S3_CREATE_BUCKET` | create the bucket if it does not exist |

A flag given on the command line wins over its `BBRAFT_S3_*` variable. The
secret access key never comes from a flag: it is read from
`BBRAFT_S3_SECRET_ACCESS_KEY` or from the file named by
`-s3.secret-access-key-file`, never both. The file must be a regular file
with mode `0600` or stricter (group read is also accepted for systemd's own
`LoadCredential=` copy, directly inside `$CREDENTIALS_DIRECTORY`), and a
symlink is refused; one trailing newline is ignored. The key is never written to logs, errors or configuration dumps;
startup failures name the object store and never the credential.

Startup rules: a bucket needs an access key id and a secret from one of those
two sources. With no bucket anywhere the object store is off. The endpoint,
region and bucket are then validated by the object-store implementation when
the server connects. A missing bucket or a refused key fails start-up at
once. A store that cannot be reached (no connection, or a 5xx answer) is
tried again for up to a minute, so a server that boots before its object
store (Garage on the same host, say) does not fail; after that minute it
fails start-up.

**Phase 1 mode.** Without `-s3.bucket` the server runs exactly as before: no
snapshot uploads, local stop/resume and node-local saved snapshots. Fork and
cross-node resume are refused until an object store is configured.

**Service notes.** Only core S3 operations are used: PUT, GET with ranges,
HEAD, DELETE, ListObjectsV2 and presigned GET/PUT. There is deliberately no
multipart upload: every object is one PUT (a snapshot chunk is at most a few
MiB compressed, a manifest at most 128 MiB; a single PUT reaches 5 GiB).
Chunk integrity is computed and verified by bamboo-raft, keys are immutable,
and retention belongs to the server, so bucket lifecycle rules, versioning,
tagging and ACLs are never required. Presigned URLs are
signed for the configured endpoint, so a self-hosted endpoint must be
reachable by whoever follows the URL, or the server streams the object
itself.

## Node inventory

The `nodehub` role polls connected nodes, writes healthy info through
`UpsertNodeInfo` with the observation time, and keeps canonical reservation
counters untouched. A disconnected node or a failed `Info` call immediately
marks the row stale (`TouchNodeSeen` with the Unix epoch) so placement cannot
use old capacity. Only a connected observation moves `last_up_at`, the clock
node-loss detection reads, so the stale marker never makes a short blip look
like a lost node. Epoch ordering is enforced by the accepted gateway
inventory poller, not by a second role-local state machine. An offline row
that was never registered is benign.

When a node is new, was marked stale, or was not observed for a minute,
`UpsertNodeInfo` also sends its id on the PostgreSQL channel `bbraft_nodes`.
Roles in other processes hear it with `ListenNodes`, which holds one dedicated
connection and connects again by itself. The `api` role uses it to open the
stream for [calls from inside a sandbox](api.md#calls-from-inside-a-sandbox) as
soon as a node connects. It looks at the nodes at most once a second however
often they come and go, and every 10 s in case a notification was lost.

## URL signing keys

The upload and download URL signing keys are derived once per API instance with
HKDF-SHA256 from the installation master key under the fixed, separate
contexts `bbraft/upload-url-signing/v1` and
`bbraft/download-url-signing/v1`. They are therefore stable across API
instances, isolated from the database encryption key and independent from each
other: an upload token can never verify as a download token even if the master
key is the same. No extra flag, environment variable or configuration secret
exists. Both keys are key material: never log them, and never inject them into
a guest or node.

Every API process in one installation must use the identical master key, which
produces the identical HMAC keys. A process with a different master key issues
tokens the other API processes cannot verify. Rotating the master key (and
therefore both signing keys) invalidates outstanding upload and download URLs
immediately: already-issued links fail verification and must be reissued.

The download token also carries a version, purpose, owner, sandbox, canonical
path, expiry and nonce, and is signed over a download-specific domain with
HMAC-SHA256. The receiver validates every claim before contacting the store or
a node, and never logs the token or a request URI that contains it.

## Commands and limits

`-commands.stream-max-seconds` (default `7200`, env
`BBRAFT_COMMANDS_STREAM_MAX_SECONDS`) is the actual streamed-command cap.
`/api/bbraft/info` reports that cap, the 600-second synchronous cap and the
optional `commands.detached: true` capability. Detached execution is additive:
an old server omits the member or sends `false`, and a client keeps the legacy
synchronous/streamed path. The 7200-second cap is unchanged. The command
handler waits for a starting sandbox for at most 60 seconds and maps only an
owner-scoped missing target to `404 not_found`.

`-commands.sync-memory-mib` (default `256`, from `16` to `1048576`, env
`BBRAFT_COMMANDS_SYNC_MEMORY_MIB`) is the memory that the output of all running
synchronous commands of one `api` process may hold together. A synchronous
command keeps up to 8 MiB of each stream until its answer is written (up to
96 MiB of JSON when every byte needs escaping), and the server shares its
machine with the VMs, so this is the number to size against the host: leave it
at the default on a host with a few GiB to spare, and raise it only when many
commands print megabytes at once and their answers are being cut. It counts
what is allocated for output, in chunks of 128 KiB reserved before they are
allocated, from the moment output arrives until the answer is written. A
command is never refused or slowed when the budget is used up: its answer stops
growing and is flagged `stdoutTruncated` or `stderrTruncated`, while the
history keeps its 8 MiB per stream. One account may take at most half of the
budget, so a noisy one cannot cut everybody else's answers.

On top of the budget, each stream of each running command keeps its first
64 KiB for free, so a small command never notices the budget: a running command
adds up to 128 KiB (two streams), and writing an answer needs about 0.2 MiB of
working memory. With 32 answers of the worst shape (8 MiB per stream, every
byte escaped) in memory at once the process held 273 MiB over its baseline with
the default budget (256 MiB budget, 4 MiB of floors, the rest encoders and
bookkeeping): size the host for the budget plus 128 KiB for each command that
may run at once. The measured peaks of the whole process, and the `GOMEMLIMIT` and
`MemoryMax` the Ansible role derives from this budget, are in
[Planning numbers](deploy.md#planning-numbers). While answers are being cut the server logs at most one
warning a minute (`api: sync command answers cut`) with the budget, how many
commands were cut since the previous line and whether an account's half or the
whole budget was reached; it never logs output or command text.

A client that stops reading an answer holds its memory until the write
deadline: the server has no write timeout of its own, so it gives a client 30
seconds for each piece of an answer, drops one that takes longer and releases
the memory. A piece is up to 16 KiB of output, up to 96 KiB of JSON when every
byte is escaped, so in that worst case a client that reads less than about
3.3 kB/s is cut (about 0.55 kB/s for plain text); the deadline restarts with
each piece.

## Shutdown

On SIGINT/SIGTERM the daemon closes listeners, cancels and joins every role,
gives HTTP a bounded graceful shutdown, then force-closes remaining
connections so slow bodies observe cancellation. Cancellation and force-close
are followed by an unconditional handler join; the graceful bound is never a
promise to abandon a stuck handler. The role's Store is closed only after
that join. A startup or runtime listener failure cancels the role-local
request context, closes the listener and joins the same way. Startup/runtime
errors cross the executable boundary with a fixed classification; driver
text (which can contain a DSN or credential) is never printed.

A role that cannot open or migrate the database says what failed in fixed
text, with the migration number and PostgreSQL's SQLSTATE code where there is
one:

| `server: <role> failed: ...` | Meaning |
|---|---|
| `the database is unreachable` | no connection to the configured address; a host name that does not resolve is named as such |
| `the database connection timed out (deadline_exceeded)` | nothing answered in time, for example behind a firewall |
| `database authentication failed (SQLSTATE 28P01)` | wrong user or password, or no access rule for this host |
| `the configured database does not exist (SQLSTATE 3D000)` | create it, or correct the name in the URL |
| `migration 19 failed (SQLSTATE 42P07)` | that migration was rolled back, the ones before it stay; PostgreSQL's own log has the statement |
| `the database is at migration 22 but lacks 19, 20, 21; ...` | a build with higher numbers migrated this database first; lower numbers are never applied afterwards |

## Testing

Focused unit tests run without a database:

```sh
go test ./internal/server/ ./internal/server/config/ ./internal/auth/
```

PostgreSQL integration tests (one database per test, most of them invoking `Run`
in-process) skip unless the database is provided:

```sh
BBRAFT_TEST_DATABASE_URL=postgres://... go test ./internal/server/
```

The SSH metadata lifecycle and receiver-token log regressions use the same
gate:

```sh
BBRAFT_TEST_DATABASE_URL=postgres://... go test ./internal/server/ -run 'TestRunSSHKey|TestRunReceiverTokens'
```

With `BBRAFT_TEST_REQUIRE_ALL=1`, a missing database is a
failure instead of a skip (the test VM base sets this).

These tests do not migrate by themselves. The first one migrates a template database,
`bbraft_dbtest_template_<fingerprint of the migrations>`, and every test works
in a copy of it that is dropped at its end. So the role in
`BBRAFT_TEST_DATABASE_URL` must be allowed to create databases
(`ALTER ROLE ... CREATEDB`). Tests that open a store with `dbtest.Open` run in
parallel; one that measures time, memory or the state of the whole process uses
`dbtest.OpenAlone` and says why. The tests that run whole server roles take the
connection string of their copy from `dbtest.NewDatabase`. Each of those needs
many connections.

**PostgreSQL's default `max_connections` of 100 is not enough for the suite.**
Five tests of `internal/server` that run whole server roles at once take more on
their own, and other packages run at the same time. Measured on 8 CPUs with the
limit at 500 and no connection refused:

| What ran | Most connections at once |
|---|---|
| those five tests alone, three times each | 106 |
| every package with the race detector, first pass | 107 |
| every package with the race detector, second pass | 105 |

Every pool grows with the number of CPUs, so a larger host takes more. The test
machines set 500, which needs a restart of PostgreSQL. On a throwaway test
machine a script does both when the limit is lower:

```sh
BBRAFT_TEST_DATABASE_URL=postgres://... sh scripts/test-db-connections.sh --test-machine
```

It needs a superuser role, the server on the same machine and `sudo` without a
password. Anywhere else, set `max_connections` yourself and restart PostgreSQL.

With `BBRAFT_TEST_REQUIRE_ALL=1` a server that allows fewer than 300 (about 2.8
times the measured peak) fails at the first test that asks for a database,
instead of at random in the middle of the run with `too many clients`.

The template stays for the next run, about 8 MB for each set of migrations. To
remove the templates, and the copies of runs that were killed, while no tests
run:

```sh
psql "$BBRAFT_TEST_DATABASE_URL" -XAtc "SELECT format('DROP DATABASE %I;', datname)
  FROM pg_database WHERE datname LIKE 'bbraft\_dbtest\_%'" |
  psql "$BBRAFT_TEST_DATABASE_URL" -X
```
