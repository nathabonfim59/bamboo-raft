# The edge: hosted ports and desktops

The `edge` role of [bbraft-server](server.md) is the public HTTPS front of the
installation. It gives a service running inside a sandbox its own URL, such as
`https://quiet-amber-otter-3000.on.example.com/`, and relays requests to it.
The sandbox needs no public address and opens no connection of its own: the
edge reaches it through the node's link to the server.

## What the edge serves

| Request host | Goes to |
|---|---|
| `<subdomain>-<port>.<domain>` | that port of the sandbox (a **hosted port**) |
| `<subdomain>-desktop.<domain>` | the sandbox's desktop (H.264 viewer, with noVNC fallback) |
| `<subdomain>-browser.<domain>` | the sandbox's browser-only view (noVNC, only Chromium) |
| the name in `-edge.api-host` | the `api` role, passed through unchanged |
| anything else | `404` |

HTTP/1.1 and HTTP/2 are accepted, and WebSocket upgrades are relayed. Toward
the sandbox the edge speaks plain HTTP/1.1.

## URLs

Every sandbox has a `subdomain`, generated as three words
(`adjective-adjective-noun`) and changeable with `PATCH`. `<domain>` is
`-edge.domain`. A host name is matched without regard to letter case; the port
is written in decimal with no leading zero, from 1 to 65535. Routes follow the
sandbox's current subdomain, so after a change the old URLs stop working.

URLs carry `-edge.url-port` when it is not 443:
`https://<subdomain>-3000.on.example.com:8443/`.

## Hosting a port

```sh
bbraft host bx_23456789 3000                # private URL, with its access token
bbraft host bx_23456789 8000 --public       # anyone with the URL
bbraft host bx_23456789 5173 --localhost    # the service listens on 127.0.0.1 only
bbraft host list bx_23456789
bbraft host hide bx_23456789 3000
```

The same operations are `POST /api/v1/sandboxes/{sandboxId}/host`, the
`hostedPorts` member of a create, and the list and hide extensions under
`/api/bbraft`; see [API behavior](api.md#hosted-ports). The server also accepts
some of these [calls from inside a sandbox](api.md#calls-from-inside-a-sandbox),
without an API key.

By default the edge connects to the sandbox's network address, so the service
has to listen on all interfaces. `localhost` makes it connect to the sandbox's
loopback instead.

The server needs `-edge.domain` for any of this. Without it, asking to host a
port or to open a desktop answers `409 hosting_disabled`. The desktop still opens
through SSH: see [Without an edge domain](#without-an-edge-domain).

## Private and public access

A hosted port is **private** unless it was hosted with `public: true`. A
private port's URL carries an access token:

```
https://quiet-amber-otter-3000.on.example.com/?_token=<token>
```

The token is a credential: anyone who has the URL has access to that port. It
is specific to one sandbox and one port. Hosting the same port again returns
the same URL, also after it was hidden. Making a port public retires its token;
making it private again issues a new one. The server stores only a hash of the
token.

**A loss of access retires the tokens.** Every member who may use a sandbox can
read its private URLs, so when somebody who could read them loses that use, the
tokens of every private port of the sandbox retire at once, hidden ports
included:

| What happens | Whose tokens retire |
|---|---|
| a member leaves or is removed | every private port of every sandbox of the organization |
| a person's account is suspended | every private port of every organization they are in |
| the sandbox is unshared, shared with the wipe, or gets its creator's logins | every private port of that sandbox |

An old URL and its cookie then answer `401`, and an open connection admitted by
the old token (a WebSocket, a long response) is closed within 10 seconds. The
members who still may use the sandbox get the new URL from `GET
/api/v1/sandboxes/{sandboxId}/ports` or `POST /api/v1/sandboxes/{sandboxId}/host`.
A role change retires nothing, because no role takes the use of a sandbox away,
and neither does an organization's own suspension, during which its ports answer
nothing anyway. A connection that a public port let in, without a token, ends
within 10 seconds of the port being made private again.

### What ends when

The edge checks every open connection every 5 seconds, so each of these closes
what it ends within 10 seconds; new requests are refused at once.

| Change | Desktop and browser views | Private hosted ports | Public views and ports |
|---|---|---|---|
| a member leaves or is removed | their links and open views | every token of the organization's sandboxes | nothing |
| a person's account is suspended | their links and open views, in every organization | every token of every organization they are in | nothing |
| a sandbox is unshared, shared with the wipe, or gets its creator's logins | the links and open views of everyone but its creator | every token of that sandbox | nothing |
| a view or port is made private again | nothing else | nothing | every connection it let in |
| a port's token is retired (any row above) | nothing | every connection of that token | nothing |
| a view is made public | every link and session of it (its epoch moves) | nothing | nothing |

What the edge does with a valid `?_token=` depends on the request:

- **A browser navigation** gets a `302` to the same URL without `_token`, and a
  cookie that carries the token from then on:
  `__Host-bbraft_token=...; Secure; HttpOnly; SameSite=Lax; Path=/`. The token
  leaves the address bar, the page's own requests are admitted by the cookie,
  and the `__Host-` prefix makes the browser send it to that one host name
  only.
- **Every other request** (`curl`, a script, a `POST`, a WebSocket) is
  forwarded to the sandbox directly. There is no redirect and no cookie is set,
  so such a client sends the token with each request.

A request is a navigation when it is a `GET` or `HEAD` with
`Sec-Fetch-Mode: navigate`. Only when that header is absent, an `Accept` header
containing `text/html` counts too. Loading a page in an iframe is a navigation.

A request with neither a valid token nor a valid cookie answers `401`.

Either way the sandbox never sees the credential: the edge removes `_token`
from the query and its token cookie from the `Cookie` header before forwarding.
Other query parameters and cookies pass through. The edge's access log records
the host, method, path, status, size and duration, never the query string or a
header.

### The Origin rule

All sandboxes live under one domain, so browsers treat them as the **same
site**. `SameSite=Lax` therefore does not stop a page served by one sandbox from
making a request to another sandbox's private port, and the browser attaches
that port's cookie to it. Since sandboxes run code you may not trust, the edge
checks where such a request comes from.

It applies to a request that could act on the port: a WebSocket (or any other)
upgrade, or any method other than `GET`, `HEAD` and `OPTIONS`. If it carries an
`Origin` header, that origin must be one of the same sandbox's own names, over
`https` and on the URL port: any of its hosted ports, its desktop or its browser view. Anything
else, including `Origin: null` (sandboxed frames, some redirects and local
files), answers `403`. A request with no `Origin` header is allowed: browsers
always send one with these requests, so it does not come from a page.

The rule is the same whether the request was admitted by `?_token=` or by the
cookie. A public port has no gate and no Origin check.

### Give the edge its own domain

Use a domain for the edge that is **not** shared with the API or with anything
else you care about. Code in a sandbox can set cookies for the parent domain
and make same-site requests to every host under it.

The strongest setup is a separate registrable domain, for example the API at
`api.example.com` and the edge at `on.example.test`, so that no sandbox is ever
the same site as your API host. A subdomain such as `on.example.com` works, but
then every sandbox shares a site with `api.example.com`.

## Without an edge domain

The desktop and the browser-only view need no domain when you open them through
SSH:

```sh
bbraft desktop bx_23456789 --forward --open    # http://127.0.0.1:6080/vnc.html?...
bbraft browser bx_23456789 --forward --local 7000
```

The command starts the view (`POST
/api/bbraft/sandboxes/{sandboxId}/desktop/start`), forwards its port to this
machine with the SSH client, like [`bbraft forward`](cli.md#port-forwarding), and
runs until you interrupt it. Nothing is hosted and no ticket is made: the address
answers only on the machine that runs the command, to every user of that
machine, and SSH decides who gets that far. It needs the `desktop` and the `ssh`
key actions, and a server that has the call; an older one answers `404`.

On an older server, start the desktop by hand:

```sh
bbraft exec bx_23456789 -- sudo systemctl start bbraft-desktop.service
bbraft forward bx_23456789 --remote 6080
```

Then open `http://127.0.0.1:6080/vnc.html?autoconnect=1&resize=remote`.

## Desktop and browser-only view

`bbraft desktop ID` (or `POST /api/v1/sandboxes/{sandboxId}/desktop`) starts the
sandbox's desktop and returns its viewer URL. The viewer decodes H.264 with
WebCodecs by default; `?vnc=1` selects noVNC. `bbraft browser ID` (or `POST
/api/bbraft/sandboxes/{sandboxId}/browser`) does the same for the browser-only
view, a noVNC screen with only Chromium:

```
https://<subdomain>-desktop.<domain>/vnc.html?autoconnect=1&resize=remote#token=<ticket>
https://<subdomain>-browser.<domain>/vnc.html?autoconnect=1&resize=remote#token=<ticket>
```

Both need a node and a guest image with the feature; see
[API behavior](api.md#desktop). Their gate differs from a hosted port's:

- The **ticket is in the fragment**, which a browser never sends: it reaches no
  access log, no `Referer` and not the sandbox. Each API call mints a new one.
- A browser opening the URL without the session cookie gets a small page the
  edge serves itself (`Referrer-Policy: no-referrer`, `Cache-Control:
  no-store`, a `Content-Security-Policy` that allows only its own script). The
  script reads the fragment, removes it from the address bar
  (`history.replaceState`), posts the ticket as the body of `POST
  /__bbraft/open` on the same host, and reloads the address without the
  fragment. The ticket is never in a URL after that.
- The edge accepts a ticket there only **within 10 minutes of the call that
  issued it**, only for the host it was issued for (a desktop ticket opens
  nothing on the browser host, nor the reverse) and only while it is current.
  It answers `204` and sets the ticket as a session cookie: `__Host-bbraft_view`
  with `HttpOnly; Secure; SameSite=Strict; Path=/`, host-only and without an
  expiry. On an edge that serves no TLS (development) the cookie is
  `bbraft_view` without `Secure` and the view's own pages are `http`, because
  browsers do not store a `Secure` cookie from plain HTTP.
- The cookie admits every later request, WebSockets included, with no time
  window: an open session and its reconnects continue. It stops working when
  the view's epoch moves (making the view public, then protecting it again),
  when its ticket row is swept (a week after issue, or when the sandbox is
  deleted), or when **the person the ticket was issued to may no longer use the
  sandbox**: they left the organization or were removed, their account was
  suspended, or the sandbox was unshared, shared with the wipe or got its
  creator's logins. The Origin rule applies to its upgrades and writes.
- **An open view ends with the access.** While a desktop or browser-view
  connection is open the edge checks every 5 seconds that the ticket's person
  still may use the view at its epoch, and closes the connection once not:
  within 10 seconds of the change. A check that fails (the database is out of
  reach) is logged and tried again; it closes nothing. All the connections of
  one person to one view share one check.
- A ticket from before migration 00076 names no person and opens nothing:
  request a new URL.
- A request with a `?_token=` query on these hosts is refused with `410` and a
  page saying the link is an old form: request a new URL. It is never relayed.
  Hosted ports keep `?_token=`.
- A `public` view has no gate: no ticket, no cookie. Its open connections end
  within 10 seconds of the view being protected again; whoever may still use it
  reconnects through a new link.

The sandbox never sees the cookie: the edge removes it before forwarding.

### Desktop stream

The desktop's default view is a video stream, not noVNC. In the guest,
`bbraft-guest desktop stream` listens on `127.0.0.1:6082` and serves H.264
over a WebSocket (the protocol is in [the desktop stream](desktop-stream.md)).
The edge adds this on the **desktop host only**:

- **The route.** `/__bbraft/stream` (the WebSocket) and
  `/__bbraft/stream/health` go to guest port **6082**, over the same path as
  every other request. Every other path stays on 6080 (noVNC). The gate above
  applies unchanged: without the view cookie the stream paths answer `401`, and
  a ticket that is old or of an earlier epoch fails as before.
- **The viewer page.** `GET` and `HEAD` of `/vnc.html` (and `/`) on the desktop
  host, once the gate admits the request, answer a page the edge embeds in its
  binary. It decodes with WebCodecs (`avc1`) into a canvas that scales to the
  window, sends keyboard, mouse and wheel input in screen coordinates, and acks
  frames. `?stats=1` shows a small overlay of the stream's numbers. The page
  has no external script, no inline event handler, and a
  `Content-Security-Policy` that allows only its own script and style by hash,
  `connect-src 'self'` and `frame-ancestors 'none'`.
- **noVNC stays one parameter away.** `/vnc.html?vnc=1` is noVNC's own page on
  6080. The viewer goes there by itself (it adds `vnc=1` to its address) when
  the browser lacks WebCodecs or `avc1`, when `/__bbraft/stream/health` is not
  `200` (an image without the streamer: the dial to 6082 fails and the edge
  answers `502`), or when the socket closes with `1011`.

The viewer is served at `/vnc.html` **on purpose**: that is the path of the URL
`POST /sandboxes/{id}/desktop` returns, so the API response and the CLI output
did not change. The URL opens the viewer; `?vnc=1` on it opens noVNC.

Two refusals are the edge's own. On the **browser-only host** the stream paths
are `404` (after the gate, so only someone with access learns it): that view has
no streamer, and a `404` says "no such path" like any other absent path. On the
desktop host the stream's `Origin`, when a request has one, must be **exactly
the desktop host's own origin** (same scheme, host and port as the request):
anything else, the sandbox's other hosts included, is `403`. A request without
`Origin` is not a browser's and passes, but still needs the cookie. The
streamer itself trusts only the loopback.

## Errors

The edge answers its own failures with a short plain-text page that says
nothing about what is behind it:

| Status | Meaning |
|---|---|
| `401` | private port, no valid token or cookie; a view without its cookie that is not a page load; a ticket that is unknown, expired for opening, of another view or no longer current |
| `410` | a `?_token=` query on a desktop or browser-view host (the old link form) |
| `403` | the [Origin rule](#the-origin-rule) refused the request |
| `404` | unknown host, port not hosted, or hidden |
| `502` | nothing is listening on the port; or, for the API host, the `api` role is unreachable |
| `503` | the sandbox is not running, has too many open connections, or the route could not be looked up |
| `504` | the service did not accept the connection in time |

The gate comes before the state check, so only someone with access learns
whether a private sandbox is running.

Route changes (hosting, hiding, making public, stopping, moving) reach every
edge instance through PostgreSQL notifications; without one, a cached route is
trusted for at most two seconds.

## TLS

`-edge.tls-mode` says where the certificate comes from. An edge with no
certificate source refuses to start; it never falls back to plain HTTP on its
own.

| Mode | Certificate |
|---|---|
| `acme` | obtained and renewed by the edge with ACME DNS-01 |
| `static` | a certificate and key file that something else renews |
| `off` | none: plain HTTP, allowed only when `-edge.listen` is a loopback address |

The certificate must cover `*.<domain>`, and the `-edge.api-host` name when that
is set. The edge speaks TLS 1.2 and newer.

### static

```sh
bbraft-server -roles edge \
  -edge.domain on.example.com \
  -edge.tls-mode static \
  -edge.tls-cert-file /etc/bbraft/edge.crt \
  -edge.tls-key-file /etc/bbraft/edge.key \
  ...
```

Both files must load at start. The edge then checks them every 30 seconds and
serves a replaced pair without a restart. A pair that cannot be loaded is
logged and the previous one stays in service.

### acme

The edge orders one wildcard certificate for `*.<domain>` (plus the API host
name when the wildcard does not cover it), proving control of the names with a
DNS-01 challenge.

```sh
bbraft-server -roles edge \
  -edge.domain on.example.com \
  -edge.tls-mode acme \
  -edge.acme.directory https://acme-staging-v02.api.letsencrypt.org/directory \
  -edge.acme.email admin@example.com \
  -edge.dns-provider dnsimple \
  -edge.dnsimple.token-file /etc/bbraft/dnsimple-token \
  ...
```

- **Start with the authority's staging directory**, as above. Production
  authorities limit how often the same certificate can be ordered, and a wrong
  token or zone is cheap to find out about on staging. Switch to
  `https://acme-v02.api.letsencrypt.org/directory` once a staging certificate
  is served.
- **DNSimple needs an account access token**, not a user token. A user token is
  refused with `use an account access token, not a user token`. The token file
  holds the token and nothing else; the account must have a zone that covers
  the domain.
- Before asking the authority to validate, the edge waits until the zone's
  authoritative nameservers serve the record. `-edge.dns.nameservers` asks
  other servers instead.
- The certificate and the ACME account key are kept in PostgreSQL, the private
  keys encrypted with the installation master key. Several edge instances share
  them: one at a time renews, and the others load the result.
- Renewal starts 30 days before expiry (or when a third of the lifetime is
  left, for short-lived certificates). A failed order is retried after one
  minute, doubling up to one hour. Until the first certificate exists, TLS
  handshakes fail.

`challtestsrv` is a DNS provider for testing against a local ACME test server;
do not use it in production.

## Deployment layouts

Both need a DNS wildcard record `*.<domain>` pointing at the edge, and, with the
API passthrough, a record for the API host.

### The edge on port 443

The edge terminates TLS itself and can also serve the API, so one address and
one port carry everything:

```sh
bbraft-server -roles all \
  -server.listen 127.0.0.1:7700 \
  -server.public-url https://api.example.com \
  -server.trusted-proxies 127.0.0.1/32 \
  -edge.domain on.example.com \
  -edge.listen 0.0.0.0:443 \
  -edge.api-host api.example.com \
  -edge.api-upstream 127.0.0.1:7700 \
  -edge.tls-mode acme ...
```

`-edge.api-upstream` is plain HTTP and carries API keys, so it must be a
loopback address. The edge passes the client's address in `X-Forwarded-For`;
set [`-server.trusted-proxies`](quotas.md#trusted-proxies) so the API's
per-address limit counts clients and not the edge. Binding port 443 as an
unprivileged user needs the `CAP_NET_BIND_SERVICE` capability or an equivalent.

### Behind a TLS terminator

When something else already owns port 443, run the edge on another port and
forward to it.

With the terminator on the same host, the edge can serve plain HTTP on
loopback:

```sh
bbraft-server -roles edge \
  -edge.domain on.example.com \
  -edge.listen 127.0.0.1:8443 \
  -edge.tls-mode off ...
```

The terminator must hold a certificate for `*.<domain>` and pass the original
`Host` header through: the edge routes by it. The edge always tells the sandbox
`X-Forwarded-Proto: https`.

The edge replaces any `X-Forwarded-For` it receives with the address of its own
peer. Behind a terminator on the same host, that peer is the terminator, so a
sandbox (and the API behind the passthrough) sees the terminator's address, not
the client's. To keep the per-address API limit meaningful in this layout,
point the terminator at the `api` role directly for the API host.

If clients reach the terminator on a port other than 443, set `-edge.url-port`
to it so that URLs and the Origin rule match.

## Flags

Each flag reads its `BBRAFT_*` environment variable when not given
(`-edge.domain` is `BBRAFT_EDGE_DOMAIN`). The `api` role needs `-edge.domain`
and `-edge.url-port` too, to build URLs, so give them to both when the roles run
separately.

| Flag | Default | Meaning |
|---|---|---|
| `-edge.domain` | empty (hosting off) | domain hosted names live under: lowercase, without scheme, port, wildcard or trailing dot |
| `-edge.url-port` | `443` | port written into URLs (left out when 443) |
| `-edge.listen` | `127.0.0.1:8443` | address the edge listens on |
| `-edge.api-host` | empty | host name under which the edge also serves the API |
| `-edge.api-upstream` | empty | loopback `host:port` of the `api` role; required with `-edge.api-host` |
| `-edge.tls-mode` | empty (the edge refuses to start) | `acme`, `static` or `off` |
| `-edge.tls-cert-file` | empty | certificate chain, PEM (`static`) |
| `-edge.tls-key-file` | empty | private key, PEM (`static`) |
| `-edge.acme.directory` | empty | ACME directory URL, `https` (`acme`) |
| `-edge.acme.email` | empty | ACME account contact address (`acme`) |
| `-edge.acme.ca-file` | empty (system roots) | extra roots trusted for the ACME server, such as a test authority's |
| `-edge.dns-provider` | empty | `dnsimple` or `challtestsrv` (`acme`) |
| `-edge.dnsimple.token-file` | empty | file holding the DNSimple account token |
| `-edge.challtestsrv.url` | empty | management URL of the test DNS server (`challtestsrv`) |
| `-edge.dns.nameservers` | empty (the zone's authoritative servers) | comma-separated `host` or `host:port` asked whether a challenge record is visible |

The edge also needs the database, the master key and the internal node gateway
settings every role uses; see [bbraft-server](server.md#required-inputs).
