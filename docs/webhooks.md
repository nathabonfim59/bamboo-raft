# Webhooks

A webhook sends your sandboxes' lifecycle events to an HTTPS endpoint of
yours, so you don't have to poll for them. The
[`webhooks` role](server.md#roles) of bbraft-server delivers them.

## Register an endpoint

```sh
bbraft webhook create https://hooks.example.com/bbraft \
  --event sandbox.ready --event sandbox.error --name ci
```

The answer includes the **signing secret** (`whsec_...`). It is shown on create
and on [rotate](#rotating-the-secret) only; store it then.

```sh
bbraft webhook list
bbraft webhook rotate wh_...
bbraft webhook remove wh_...
```

The API is `/api/v1/webhooks`:

| Operation | Request | Response `type` |
|---|---|---|
| List | `GET /api/v1/webhooks` | `webhook.list` |
| Create | `POST /api/v1/webhooks` with `url`, `events` and optionally `name` | `201 webhook.created`, with `secret` |
| Get | `GET /api/v1/webhooks/{webhookId}` | `webhook.info` |
| Update | `PATCH /api/v1/webhooks/{webhookId}` with any of `name`, `url`, `events` | `webhook.updated` |
| Delete | `DELETE /api/v1/webhooks/{webhookId}` | `webhook.deleted` |
| Rotate the secret | `POST /api/v1/webhooks/{webhookId}/rotate` | `webhook.secret_rotated`, with `secret` |

An account can register 10 webhooks (`409 limit_reached` beyond that), and each
URL once (`409 conflict`). `events` must list one or more distinct types
(`400 invalid_events`). `name` is at most 100 characters.

### URL rules

A URL that breaks one of these answers `400 invalid_url`:

- `https`, on port 443;
- no user name, password or fragment;
- at most 2048 characters, with an ASCII host name or an IP address;
- not a non-public IP address (loopback, private, link-local, site-local,
  carrier-grade NAT, multicast, reserved, benchmarking, discard-only and the
  like), `localhost`, or a name ending in `.localhost`, `.local` or `.internal`.

The address is checked again on every delivery, against the IP actually
dialed, so a name that resolves to a private address is never connected to.
An IPv6 address that embeds an IPv4 one (IPv4-mapped, NAT64 `64:ff9b::/96`,
6to4 `2002::/16`) is judged by the IPv4 address inside it. Always refused are
Teredo addresses (`2001::/32`), the NAT64 prefix for local use
(`64:ff9b:1::/48`, where only the network that uses it knows which bits are the
IPv4 address), and the old IPv4-compatible (`::/96`) and IPv4-translated
(`::ffff:0:0:0/96`) forms.

When a name has several addresses they are tried in turn, each with its share of
the attempt's time. An answer whose header is larger than 64 KiB counts as a
failed attempt.

## Events

| Type | Sent when | `data` besides `sandbox` |
|---|---|---|
| `sandbox.ready` | the sandbox became `ready` | `previousState`, `state` |
| `sandbox.error` | the sandbox failed (`error`) | `previousState`, `state` |
| `sandbox.archived` | the sandbox was stopped (`archived`), including by auto-stop or by the server | `previousState`, `state`, sometimes `reason` |
| `sandbox.hydrated` | a lazily restored disk is fully local | none (no `state`) |
| `sandbox.degraded` | a running sandbox is alive but cannot be fully reached | `state`, `reason` |
| `sandbox.recovered` | a degraded sandbox is healthy again | `state`, `reason` (always `null`) |

`reason` on `sandbox.degraded` is `network_unreachable`,
`guest_agent_unreachable`, or `null` when the node gave none.

`sandbox.archived` carries a `reason` only when nobody asked for the stop: the
server archived the sandbox because its VM failed (`vm_failed`,
`hydration_failed`) or was found off (`vm_stopped`), or because its node was lost
and no snapshot exists (`node_lost`), or a resume did not boot
(`boot_failed`, or the more exact reason the resume has). A sandbox that was in
`error` and whose VM turned out to exist keeps the reason it had. The sandbox
keeps its disk and is not started again by itself
([When the VM fails](api.md#when-the-vm-fails)). After a requested stop or an
auto-stop the member is absent.

Events that happened before a webhook was registered are not sent.

## Payload

The body is one JSON object:

```json
{
  "id": "evt_0123456789abcdef0123456789abcdef",
  "type": "sandbox.ready",
  "createdAt": "2026-01-15T12:00:00Z",
  "data": {
    "sandbox": { "id": "bx_23456789", "name": "demo" },
    "previousState": "provisioned",
    "state": "ready"
  }
}
```

A degraded sandbox:

```json
{
  "id": "evt_fedcba9876543210fedcba9876543210",
  "type": "sandbox.degraded",
  "createdAt": "2026-01-15T12:05:00Z",
  "data": {
    "sandbox": { "id": "bx_23456789", "name": "demo" },
    "state": "ready",
    "reason": "network_unreachable"
  }
}
```

## Headers

Every delivery is a `POST` with `Content-Type: application/json`,
`User-Agent: bbraft-webhooks` and these headers. Each is sent twice, under the
`X-Ascii-` prefix of the v1 API and under `X-Bbraft-`, with the same value:

| Header | Value |
|---|---|
| `X-Ascii-Event`, `X-Bbraft-Event` | the event type |
| `X-Ascii-Delivery`, `X-Bbraft-Delivery` | the delivery id (`evt_...`), equal to the body's `id` |
| `X-Ascii-Timestamp`, `X-Bbraft-Timestamp` | when this attempt was sent, in Unix seconds |
| `X-Ascii-Signature`, `X-Bbraft-Signature` | `v1=<hex>`, see [below](#verify-the-signature) |
| `X-Ascii-Attempt`, `X-Bbraft-Attempt` | the attempt number, from 1 |

## Delivery

- Answer with a `2xx` status within **5 seconds**. The body of your answer is
  ignored. Do slow work after answering.
- Redirects are not followed: a `3xx` is a failed attempt.
- A failed attempt is retried, **8 attempts** in all. The wait after attempt
  `n` is 10 s × 4^(n-1), at most one hour: 10 s, 40 s, 160 s, about 11 and
  43 minutes, then 1 hour twice. After the eighth the delivery is dropped.
- Delivery is **at least once**. A receiver can see the same delivery twice,
  for example when its answer was lost; the `id` stays the same across
  attempts, so use it to ignore repeats.
- Deliveries can arrive **out of order**. Use `createdAt` to order them, or
  fetch the sandbox to learn its current state.

Delivered and failed deliveries are kept for 7 days in the database.

## Verify the signature

The signature is the hex HMAC-SHA256 of

```
<delivery id> "." <timestamp> "." <raw request body>
```

keyed with the **whole secret**, `whsec_` prefix included, and prefixed with
`v1=`. To verify a request:

1. Read the body as raw bytes. Do not parse and re-encode it first.
2. Recompute the signature from the `Delivery` and `Timestamp` headers and the
   body.
3. Compare in constant time.
4. Refuse a timestamp too far from now, such as more than five minutes, so a
   captured request cannot be replayed later. Every retry is signed with a
   fresh timestamp.

In Go:

```go
package receiver

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"strconv"
	"time"
)

// verify returns the body of a delivery signed with secret, or false.
func verify(r *http.Request, secret string) ([]byte, bool) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		return nil, false
	}
	id := r.Header.Get("X-Bbraft-Delivery")
	timestamp := r.Header.Get("X-Bbraft-Timestamp")
	seconds, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil || time.Since(time.Unix(seconds, 0)).Abs() > 5*time.Minute {
		return nil, false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(id + "." + timestamp + "."))
	mac.Write(body)
	want := "v1=" + hex.EncodeToString(mac.Sum(nil))
	if !hmac.Equal([]byte(want), []byte(r.Header.Get("X-Bbraft-Signature"))) {
		return nil, false
	}
	return body, true
}
```

From a shell, with the body saved byte for byte in `body.json`, this prints the
expected header value:

```sh
{ printf '%s.%s.' "$DELIVERY" "$TIMESTAMP"; cat body.json; } | openssl dgst -sha256 -hmac "$WEBHOOK_SECRET" -r | sed 's/^/v1=/; s/ .*//'
```

Use it to debug a receiver, not to run one: it puts the secret on a command
line and does not compare in constant time.

## Rotating the secret

`bbraft webhook rotate ID` replaces the secret and prints the new one. The old
one stops being used at once: **each attempt is signed with the secret that is
current when it is sent**, so a delivery first tried before the rotation and
retried after it carries the new signature. An attempt already on its way when
you rotate was signed with the old secret.

Rotation therefore needs your receiver to be ready for the new secret as soon
as it exists. Update it right after rotating, and have it accept both the old
and the new secret for a short while. Deliveries it refuses in between are
retried on the schedule above.

## Server settings

Flags of bbraft-server; each also reads its `BBRAFT_*` environment variable.

| Flag | Default | Meaning |
|---|---|---|
| `-webhooks.allow-private-targets` | `false` | allow URLs and deliveries to private, loopback and other non-public addresses, local names and **ports other than 443** |
| `-webhooks.ca-file` | empty (system roots) | PEM certificates trusted besides the system roots, for receivers with a private CA |

`-webhooks.allow-private-targets` is for tests and private networks only. The
default refuses those targets so that a webhook cannot be used to reach the
server's own network. The `api` role applies it when a URL is registered and
the `webhooks` role when it delivers, so set it on both. `-webhooks.ca-file` is
read by the `webhooks` role, which refuses to start if the file cannot be read
or holds no certificate. `https` is required in every case.

The signing secrets are stored encrypted with the installation master key, so
the `api` and `webhooks` roles must use the same one.
