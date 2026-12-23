# Logs

bamboo-raft's services log with `log/slog` to standard error. Under systemd
that is the journal (`journalctl -u bbraft-node`, `-u bbraft-server`). Nothing
in a log holds a token, a key or the content of a command's environment, and
the node never logs command output.

**Command output is not a log.** Its record is the segments the server stores:
the `logs` role moves the output from each node's journal into PostgreSQL and
the object store, and only then lets the node release it
([server.md](server.md#logs-role)). The node's journal is a buffer until that
acknowledgement; the [history API](api.md#command-history) reads the stored
segments.

## The log sink

Optionally, `bbraft-server` copies log entries to a Loki-compatible store
(parkana 1.2.2 is the one it is tested against) for searching them across
sandboxes and servers. The flags `-logs.loki-url`, `-logs.loki-tenant`,
`-logs.loki-output`, `-logs.loki-retention` and `-logs.loki-queue-mib`, what
is shipped and what never is, and how a deletion waits for shipped output to
age out of the store are in [server.md](server.md#log-sink); setting it up is
in [deploy.md](deploy.md#log-sink).

Every entry has the labels `service_name=bbraft-server` and `kind`; ids
(sandbox, owner, command, event) are structured metadata, never labels:

| `kind` | what |
|---|---|
| `audit` | a log line of the server marked `audit=true`, with a label `role` |
| `event` | a sandbox's lifecycle event |
| `command` | the output of a command, one entry per line, with a label `stream` (`stdout` or `stderr`) |
| `setup` | the output of a setup script, the same way |

`command` and `setup` are shipped only with `-logs.loki-output`. The copy is
made from the stored segments after they are committed, so it never holds
output the history lacks; it is a copy for reading, and the stored segments
stay the record.

The rest of this page is how the sink itself (`internal/logsink`) sends,
whatever pushes to it. It speaks the store's HTTP push API
(`POST <url>/loki/api/v1/push`) and sends:

- **Entries.** A line, a time, labels that name the stream and structured
  metadata for ids. The sink repairs what the store would refuse, because one
  bad line rejects a whole push: invalid names and UTF-8 are replaced, a line
  is cut at 200 KiB, a label or metadata value at 1 KiB, an entry with no usable
  label gets `job="bbraft"`, and a zero time becomes the time of the push.
- **Command output.** `OutputEntries` splits a chunk of a command's output
  into one entry per line, each with `command_id`, `stream` and the byte
  `offset` as metadata. The same chunk pushed twice is stored once. The copy is
  for reading: invalid UTF-8 is replaced, so it is not byte-exact. The
  segments the server stored stay the record.

Batches are about 1 MiB or 1 s old, gzip-compressed Loki JSON. A tenant id goes
in `X-Scope-OrgID`. The library sends a URL's user info as basic
authentication and never logs it, but `bbraft-server` refuses such a URL:
secrets never come from flags, so keep the store on a private network.

### A best-effort copy

The sink is a convenience copy. The platform's own store stays the authority,
so the sink never slows, blocks or fails anything else:

- `Push` only appends to a bounded queue in memory (64 MiB by default). It
  does not wait for the network and has no error to return.
- When the queue is full, the oldest entries are dropped and counted.
- One goroutine sends. Nothing that serves a request waits for it.

### When the store is down

The sink keeps what it has and tries again, with a backoff from 0.5 s up to
30 s (a `Retry-After` of the store is respected, up to 5 minutes):

- A network error, `429`, a `5xx`, and any other `4xx` or redirect (a wrong
  URL, a proxy asking for a login) are retried. The batch is kept, so output
  arrives once the operator fixes the setup. Such a status is logged at most
  once a minute, with the target's scheme and host but no URL path, user info
  or response text that could quote a log line.
- `400`, `413` and `422` mean the store looked at the data and refused it. The
  batch is split to find the bad entries, which are dropped and counted as
  rejected.
- While the outage lasts the queue fills and then drops the oldest entries.
  Entries lost that way are not sent later.
- When the service stops, the sink makes one last attempt of up to 5 s.

`Stats` shows what was sent, dropped and rejected, the queue's size, the last
success and whether the sink is failing now.

## Shipping the services' own logs

Of its own log lines, `bbraft-server` pushes only those marked `audit=true`
(kind `audit`, above). Its other lines and all of `bbraft-node`'s are not
pushed: ship them with an agent that reads the journal and pushes to the same
store (any Loki-compatible agent will do, for example Grafana Alloy or Vector).
Read the units `bbraft-server` and `bbraft-node` and label the streams with the
service and the host name; use a `service_name` other than `bbraft-server`, or
a `kind` the server does not use, so they don't mix with the server's own
streams.
