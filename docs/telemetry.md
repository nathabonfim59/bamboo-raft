# Telemetry

Telemetry sends your sandboxes' resource gauges and lifecycle events to an
OpenTelemetry (OTLP over HTTP/JSON) receiver of yours, so you can chart and alert on
them where you already do. One destination per account. The
[`webhooks` role](server.md#roles) of bbraft-server sends it; the `api` role
takes the settings.

## Set a destination

```sh
curl -X PUT "$BBRAFT_API_URL/api/v1/telemetry" \
  -H "Authorization: Bearer $BBRAFT_API_KEY" -H 'Content-Type: application/json' \
  -d '{"endpoint": "https://otlp.example.com", "headers": {"x-api-key": "..."}}'
```

| Operation | Request | Response `type` |
|---|---|---|
| Get | `GET /api/v1/telemetry` | `telemetry.info`; `telemetry` is `null` when none is set |
| Set | `PUT /api/v1/telemetry` with `endpoint` and optionally `headers` | `telemetry.updated`, with the destination and the result of a test export |
| Remove | `DELETE /api/v1/telemetry` | `telemetry.info` with `telemetry: null`; `404 not_found` when none is set |

The answers are `Cache-Control: no-store`. **A key used from inside a sandbox
cannot use these routes** (`403 forbidden`): the headers are the account's, not a
sandbox's, and the [calls from inside a sandbox](api.md#calls-from-inside-a-sandbox)
allowlist does not have them.

`PUT` replaces the whole destination: a header you leave out is gone. It saves the
destination, then makes **one real metrics export** to it with the headers it just
received, and answers `test: {ok, status, message}`. A test that fails does not undo the
save (a receiver that is down for a minute must not lose your settings): fix the
receiver, or `PUT` again. `status` is the receiver's HTTP status, `null` when it did not
answer. Test exports run one at a time per account and eight at a time per process;
over that the destination is saved, `test.ok` is `false`, and `message` says the test
did not run.

### Endpoint

`endpoint` is the receiver's base URL; `/v1/metrics` and `/v1/logs` are added.
A trailing `/v1/metrics`, `/v1/logs` or `/` is removed. Anything else is
`400 invalid_url`:

- `https` only, on port **443** or **4318** (a different port is refused);
- no user name, password, query or fragment;
- not a non-public address, by the same rules, and the same check on every
  request, as [webhook URLs](webhooks.md#url-rules).

Redirects are never followed and no proxy is used.

### Headers

At most 20 headers; a name is an HTTP token of at most 128 characters (it is
lower-cased), a value is 1 to 8192 printable ASCII characters. The headers the
exporter sets itself (`host`, `content-*`, `connection`, `te`, `trailer`,
`upgrade`, `accept-encoding`, `user-agent`, `expect`, `keep-alive`, `proxy-*`) cannot be
given. A refusal is `400 invalid_json` and never repeats a value.

The values are stored sealed with the install key, one blob per destination,
bound to the account and the version of the destination. **No answer, log, event or
error shows a value**, and `GET` shows the names only. If the master key of the
install is replaced, the values cannot be opened: nothing is sent (not even without
the headers), `lastError` says "the headers cannot be read; enter them again", and a
new `PUT` fixes it.

## What is sent

**Metrics**, once a minute, as gauges, for each sandbox that is running (`ready`,
`idle` or `running`), has [monitoring](api.md#monitoring) on and has a sample taken in the
last 10 minutes:

| Name | Unit | Meaning |
|---|---|---|
| `bbraft.sandbox.cpu.percent` | `%` | CPU use, of all vCPUs together |
| `bbraft.sandbox.vcpus` | `{cpu}` | vCPUs |
| `bbraft.sandbox.memory.used`, `.limit` | `By` | memory used and the VM's |
| `bbraft.sandbox.disk.used`, `.limit` | `By` | root disk used and its size |
| `bbraft.sandbox.io.pressure.percent` | `%` | I/O pressure |
| `bbraft.sandbox.processes` | `{process}` | how many processes (the count only) |
| `bbraft.sandboxes` | `{sandbox}` | the account's sandboxes by `state` (not per sandbox) |

Every per-sandbox point has the attributes `sandbox.id` and `sandbox.name`, and the
time of the sample. The resource has `service.name = bbraft` and the server's
`service.version`. One request carries at most 250 sandboxes and one export at most
10 requests, so at most 2,500 sandboxes are exported.

**Logs**: the six events [webhooks](webhooks.md#events) send (`sandbox.ready`,
`sandbox.error`, `sandbox.archived`, `sandbox.degraded`, `sandbox.recovered`,
`sandbox.hydrated`), one log record each, with the body set to the event type and the
attributes `event.name`, `sandbox.id`, `sandbox.name`, `state` and, when the event has
them, `previous_state` and `reason`. A sandbox with monitoring off sends no gauges but
its events still go. Events that happened before the destination was set are not sent.

**Never sent**: command output or history, process command lines or names,
environment variables, secrets, file contents.

## Delivery

- **Metrics are never queued.** Each tick reads the current state. A tick that fails is
  not repeated; the next one is due after 1, 2, 4 and then 5 minutes, or the receiver's
  `Retry-After` when that is longer (at most 10 minutes). The first request of an export
  that fails ends that export.
- **Events are at least once.** They are queued per account and sent in batches of at
  most 200 records, oldest first, so one event can arrive twice (for example when the
  server stops between the receiver's answer and the write that records it). A batch
  that fails waits 5 s, 15 s, 45 s, ... up to 10 minutes, or `Retry-After`. An event is
  **dropped after 8 failed batches or 24 hours, whichever comes first**, and so are
  the events of a batch the receiver refuses for good (see below). At most 10,000
  events wait per account; over that the **newest** event is dropped. Drops are
  counted on the destination.
- What is retried: `408`, `429`, `502`, `503`, `504`, a timeout, a failed connection and a
  failed DNS lookup. What is not (events are dropped, the next tick of metrics tries again):
  other `4xx` (`401`/`403` are reported as refused credentials), other `5xx`, a redirect,
  a TLS failure, and an address or port that is not allowed.
- A `2xx` answer that says it rejected N records is a success; `lastError` says "the receiver
  rejected N records".
- A request is limited to 10 seconds, a claim of a destination to 45 seconds in all, and
  only the first 64 KiB of an answer is read. Eight destinations are served at once per
  process; two servers never serve one destination at the same time.
- A send that is on its way cannot be recalled: removing the destination keeps the receiver
  from getting more, but a request already sent is delivered.

### What `lastError` says

`lastError` is `{kind, message, status, at}`, `kind` being `metrics` or `events`. Its
`message` is one of a few **fixed texts** chosen by the class of the failure, with the
HTTP status when there was one: the receiver's name did not resolve, it could not be
reached, its TLS handshake failed, it did not answer in time, its address is not allowed,
it refused the credentials (`401`/`403`), it refused the request (other `4xx`), it is
limiting requests (`429`), it is not able to take requests now (`502`-`504`), it failed to
process the request (other `5xx`), it answered with a redirect, its answer was not understood,
or it rejected N records. **Nothing the receiver wrote (an error message, a header) is
stored, logged or returned.** This is a deliberate difference from the v1 API's
description, which speaks of the collector's own text: a receiver you do not control must
not be able to put text into your records.

A destination that starts failing is logged once by the server (account, class, status), and
once when it works again.

## Server settings

| Flag | Env | Default |
|---|---|---|
| `-telemetry.allow-private-targets` (`api`, `webhooks`) | `BBRAFT_TELEMETRY_ALLOW_PRIVATE_TARGETS` | `false`; tests and private networks only, also allows ports other than 443 and 4318 |
| `-telemetry.ca-file` (`api`, `webhooks`) | `BBRAFT_TELEMETRY_CA_FILE` | empty (system roots) |

A `webhooks` role process keeps one more database connection than before (the `LISTEN` of
the telemetry fan-out); its senders take short uses of the pool.
