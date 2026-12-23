# Quotas and rate limits

bbraft-server has two independent limits:

- **account quotas**: how many sandboxes an account may run and start, and what
  kind. Off unless you configure them.
- a **per-address request limit** on the API. On by default, and generous.

## Account quotas

A quota **profile** is a named set of limits. Every account has one profile:
the one assigned to it, or else the default profile. The built-in profile
`unlimited` limits nothing and is the default unless you choose another.

### Configure profiles

| Flag | Env | Default |
|---|---|---|
| `-quota.profiles-file` | `BBRAFT_QUOTA_PROFILES_FILE` | empty: only `unlimited` exists |
| `-quota.default-profile` | `BBRAFT_QUOTA_DEFAULT_PROFILE` | `unlimited` |

Both belong to the `api` role. The profiles file is one JSON object that maps a
profile name to its limits:

```json
{
  "trial": {
    "activeSandboxes": 2,
    "startsPerMinute": 3,
    "startsPerHour": 20,
    "startsPerDay": 50,
    "machineTypes": ["small", "default"],
    "maxTTLSeconds": 7200,
    "maxSnapshots": 5
  },
  "team": {
    "activeSandboxes": 20,
    "startsPerMinute": 30
  }
}
```

| Member | Required | Limits |
|---|---|---|
| `activeSandboxes` | yes | sandboxes active at once |
| `startsPerMinute` | yes | sandbox starts in any 60 seconds |
| `startsPerHour` | no | sandbox starts in any hour |
| `startsPerDay` | no | sandbox starts in any 24 hours |
| `machineTypes` | no | the sizes the account may start (`small`, `default`, `large`, `xlarge`); empty or absent allows all |
| `maxTTLSeconds` | no | the longest auto-stop a sandbox may have, at least 1 |
| `maxSnapshots` | no | saved snapshot names the account may keep |

An optional member that is absent or `null` is not limited. The file is read at
start, and the server refuses to start if it is not valid: an unknown member, a
negative number, an unknown machine type, a profile called `unlimited`, a
default profile that is not defined, or a file over 1 MiB.

### Assign a profile

There is no API for this: set `accounts.quota_profile` in the database. An
account is named after the `owner` in the [API keys file](server.md#required-inputs).

```sql
UPDATE accounts SET quota_profile = 'trial' WHERE name = 'ci';

-- back to the default profile
UPDATE accounts SET quota_profile = NULL WHERE name = 'ci';
```

The change applies to the next request. An account whose profile name is not in
the file does not fall back to the default, which could lift its limits: its
requests that need the quota fail with a server error until the name is fixed.

### What counts

A **start** is one accepted create, resume or fork. A create with `count: N` is
N starts, and is accepted or refused as a whole. A request that is refused, for
a quota or for any other reason (no capacity, `no_ready_machine`), counts
nothing. A start still counts after its sandbox is deleted. The windows are
sliding: each start leaves its window exactly one window length after it was
accepted.

An **active** sandbox is one in `init`, `provisioning`, `provisioned`,
`cloning`, `ready`, `idle` or `running`. A sandbox that is being stopped
(`archiving`), is stopped or has failed does not count.

`maxSnapshots` counts distinct saved snapshot names, including ones still being
saved. Saving over a name that exists adds nothing.

### Auto-stop caps and the default TTL

`maxTTLSeconds` applies to create, resume, fork and to changing a sandbox's
auto-stop. A profile that sets it also refuses sandboxes without auto-stop
(`ttlSeconds: null` or `"infinite"`).

A create that omits `ttlSeconds` asks for **3600** seconds. So a cap below 3600
refuses creates that don't set `ttlSeconds` themselves: with such a profile,
clients must pass it (`bbraft new --ttl 1800`).

### Refusals

| Status and `code` | Reason | Retry |
|---|---|---|
| `429 rate_limited` | a start window is full; the error names the `window` and its `limit` | after `Retry-After`, when the window has room |
| `429 limit_reached` | the active sandbox cap, or the saved snapshot cap | `Retry-After: 30`; stop a sandbox or delete a snapshot |
| `403 machine_class_plan_required` | the profile does not allow the machine type | no |
| `400 ttl_limit_exceeded` | the auto-stop is longer than allowed, or absent; the error carries `maxTtlSeconds` | no |

### Headers

For an account with start limits, successful and `429` answers to create, resume
and fork carry the
[RateLimit headers](https://datatracker.ietf.org/doc/draft-ietf-httpapi-ratelimit-headers/):

```
RateLimit-Policy: "starts-minute";q=3;w=60, "starts-hour";q=20;w=3600, "starts-day";q=50;w=86400
RateLimit: "starts-minute";r=2;t=60
```

`RateLimit-Policy` lists every limited window (`q` starts per `w` seconds).
`RateLimit` names the window with the fewest starts left: `r` of them, and `t`
seconds until it takes more. The [per-address limit](#per-address-request-limit)
adds its own `ip` entry to the same two headers.

### Read your limits

`GET /api/v1/limits` reports the profile of the calling account and what it uses
now (`type: limits.info`):

| Member | Meaning |
|---|---|
| `activeSandboxes`, `activeStates` | active sandboxes now, and the states that count |
| `maxActiveSandboxes` | the active cap |
| `canStart`, `startBlockedReason` | whether one more sandbox could start now, and if not, why |
| `currentLimits`, `startLimits` | the configured caps |
| `starts` | per window (`minute`, `hour`, `day`): `limit`, `used`, `remaining`; `null` for a window without a cap |
| `machineTypes` | each size with `available`, and a `reason` when it is not |
| `maxTtlSeconds` | the auto-stop cap, or `null` |
| `maxSnapshots` | the saved snapshot cap, or `null` |
| `unlimited` | `true` for the `unlimited` profile |
| `billingStatus`, `wallet` | always `active` and `null`: there is no billing |

Where the v1 API requires a number and there is no limit, it is `2147483647`.

## Per-address request limit

The `api` role limits how many requests one client address may make: 10 000 in
any 60 seconds by default. It covers everything under `/api/v1` and
`/api/bbraft`, before authentication, so a flood of bad keys is limited too.
`/healthz` is not counted.

| Flag | Env | Default |
|---|---|---|
| `-server.ip-rate-limit` | `BBRAFT_SERVER_IP_RATE_LIMIT` | `10000` per 60 s; `0` turns it off |
| `-server.ip-rate-limit-tracked` | `BBRAFT_SERVER_IP_RATE_LIMIT_TRACKED` | `100000` addresses held in memory |
| `-server.trusted-proxies` | `BBRAFT_SERVER_TRUSTED_PROXIES` | empty |

Over the limit the answer is `429 IP_RATE_LIMIT_EXCEEDED` with `Retry-After`.
Refused requests are not counted. Every limited response carries the headers:

```
RateLimit-Policy: "ip";q=10000;w=60
RateLimit: "ip";r=9999;t=60
```

The counters live in each `api` process: they are not shared between instances
and start empty after a restart. If the address table is full of busy
addresses, new addresses share one overflow entry with the same limit, so a
spray of addresses is limited as a group (and answered `429` like any other),
and the server logs it.

### Trusted proxies

Behind a reverse proxy (including the [edge's API passthrough](edge.md#the-edge-on-port-443))
every request arrives from the proxy's address, so all clients would share one
limit. List the proxies in `-server.trusted-proxies`, as comma-separated CIDRs:

```sh
bbraft-server -server.trusted-proxies 127.0.0.1/32,203.0.113.0/24 ...
```

When the connection comes from one of them, the server reads `X-Forwarded-For`
from right to left, skips every trusted address, and takes the first untrusted
one as the client. From any other peer the header is ignored, so a client cannot
choose its own address. List only proxies you control, and write a single host
as `/32` (or `/128`).
