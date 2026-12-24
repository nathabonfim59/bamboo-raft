# AI credentials proxy

The `aiproxy` server role forwards the requests of sandboxes in
[proxy mode](ai-credentials.md#proxy-mode) to the AI providers with the real
keys. A sandbox in proxy mode holds placeholders and base URLs that point at
the proxy; the keys stay on the server.

- [Running it](#running-it)
- [Routes](#routes)
- [A request](#a-request)
- [Bodies and the provider's prompt cache](#bodies-and-the-providers-prompt-cache)
- [Usage](#usage)
- [Limits](#limits)
- [Logs](#logs)

## Running it

| Flag | Default | Env |
|---|---|---|
| `-aiproxy.listen` | none: no `aiproxy` role | `BBRAFT_AIPROXY_LISTEN` |
| `-aiproxy.tls-cert-file` / `-aiproxy.tls-key-file` | none | `BBRAFT_AIPROXY_TLS_CERT_FILE` / `BBRAFT_AIPROXY_TLS_KEY_FILE` |
| `-aiproxy.allow-private-custom-apis` | off | `BBRAFT_AIPROXY_ALLOW_PRIVATE_CUSTOM_APIS` |
| `-aiproxy.test-origins` | none; **tests only** | `BBRAFT_AIPROXY_TEST_ORIGINS` |

`-roles all` runs the role when `-aiproxy.listen` is set; `-roles aiproxy`
runs it alone and needs the address. Off loopback the listener needs its TLS
pair: the nodes' forwards dial it with TLS. The role opens its own database
pool (the placeholder lookup and the keys, opened with the install's master
key) and reaches nothing else of the server.

The settings that make sandboxes use the proxy, `-aiproxy.guest-url` and
`-aiproxy.placeholder-key-file`, are described in
[AI credentials](ai-credentials.md#proxy-mode); the proxy role itself does not
need the placeholder key, since it looks placeholders up by their hash.

The HTTP server has no read or write timeout: a streamed answer lasts as long
as the provider streams. Each request is bounded by the idle timeout instead
([Limits](#limits)).

## Routes

The first path segment picks the credential and the provider. A provider
prefix stands for the provider's scheme and host; the rest of the path is the
provider's own, so `<proxy>/openai/v1/chat/completions` goes to
`https://api.openai.com/v1/chat/completions`.

| Prefix | Credential | Upstream | `include_usage` added | `prompt_cache_key` added |
|---|---|---|---|---|
| `/anthropic` | `anthropic-api-key` | `https://api.anthropic.com` | (no Chat Completions) | no |
| `/openai` | `openai-api-key` | `https://api.openai.com` | yes | yes |
| `/openrouter` | `openrouter-api-key` | `https://openrouter.ai` | yes | no |
| `/llmgateway` | `llmgateway-api-key` | `https://api.llmgateway.io` | no | no |
| `/deepseek` | `deepseek-api-key` | `https://api.deepseek.com` | yes | no |
| `/moonshot` | `moonshot-api-key` | `https://api.moonshot.ai` | yes | no |
| `/mistral` | `mistral-api-key` | `https://api.mistral.ai` | no | no |
| `/xai` | `xai-api-key` | `https://api.x.ai` | yes | no |
| `/opencode` | `opencode-api-key` | `https://opencode.ai` | no | no |
| `/custom/<NAME>` | the custom API `NAME` | its registered base URL | no | no |

`include_usage` is added only for providers whose documentation lists
`stream_options` (the table in `internal/aiproxy/providers.go` names the page
of each); Mistral sends usage in the last chunk without it. `prompt_cache_key`
is added only on the OpenAI API itself; another provider gets it once its own
documentation says it accepts the field.

A custom API's base URL is dialed through `internal/outbound`: every address
is checked when it is dialed, so a name that points to a private address after
it was registered is refused (`502`).

### A model on the operator's LAN

With `-aiproxy.allow-private-custom-apis` a custom API may sit on the
operator's own network, for example a model server on a LAN address without
TLS. Registration then accepts an `http` or `https` base URL on any port whose
host is an IP address on a private network (RFC 1918, IPv6 unique-local,
carrier-grade NAT) or a name, and the proxy dials such addresses. **Never
allowed, even with the flag:** loopback (`127.0.0.0/8`, `::1`), link-local and
cloud metadata (`169.254.0.0/16`, `fe80::/10`, `fd00:ec2::254`), the
unspecified address, multicast and broadcast, user information, a query and a
fragment. The address that is dialed is checked, not the name, so a name that
resolves to loopback or metadata is refused (`502`) however it was registered.
The reason: a custom API URL is written by users, and the proxy runs next to
the install's other services; the flag opens the operator's LAN, never the
host itself or its cloud's metadata service. Off (the default), the rules above
apply as they are: public `https` on port 443 only. Such a URL is reachable
only through the proxy: a sandbox given the key directly cannot reach a
private address.

**A plain `http` base URL sends the custom API's key in clear over the LAN.**
Use `https` whenever the model server can; `http` is for a network you trust.

The flag is checked again for every request. A custom API saved as `http` or
on a private address while the flag was on is refused (`502`, error code
`custom_api_needs_private_networks`) once the flag is off. The answer says the
custom API needs `-aiproxy.allow-private-custom-apis`, without the URL or any
secret; the request counts as an error in the usage rows and is not forwarded. The reason is given only where turning the flag on would help (an `http` URL, or a refused private-network address); loopback, link-local, metadata, unspecified and multicast addresses are refused with the flag on too, so they keep the plain `upstream_error`-class refusal (`502`, outcome `address_not_allowed`) that does not name the flag.

### Test origins (tests only)

`-aiproxy.test-origins prefix=URL[,prefix=URL...]` sends the named provider
routes to a test server instead of the provider (the end-to-end tests point
every harness's real route at a mock):

```
-aiproxy.test-origins openai=http://127.0.0.1:18090,deepseek=http://127.0.0.1:18090
```

It is read from the flag or the environment only, never from the database or
an API. Each entry names one route prefix of the [routes](#routes) table; there
is no wildcard and no default, so a route without an entry keeps its real
origin. The URL is `http` or `https` with a host and port and nothing else; an
unknown prefix, a duplicate, an empty value or a URL with a path, query,
fragment or user information stops the server at start, naming the prefix.
**Never set it in production**: the proxy would send real keys to that address.
While it is set the server logs one warning at start (prefixes and host:port
only) and `GET /healthz` on the proxy listener answers

```
ok
warning: -aiproxy.test-origins is set (tests only): deepseek,openai
```

Without it the answer is `ok` alone.

A path that holds a dot segment (`.` or `..`, escaped or not) is refused
(`400`): on a custom API it could leave the registered base path. A WebSocket
upgrade is refused (`400`); harnesses fall back to HTTP.

## A request

1. **The placeholder** comes from `x-api-key`, else from `Authorization:
   Bearer`. On a custom API route it may also be in any other header or in the
   query.
2. **The lookup.** The proxy finds the placeholder by its SHA-256, with a
   cache of at most **5 seconds**: an unknown or revoked placeholder, or one of
   another credential than the route's, answers `401`; a sandbox whose AI
   access is blocked answers `403`. So a revocation or a block takes effect
   within 5 seconds.
3. **The key** of the profile's active account is read with a cache of at most
   **5 seconds** too, so a switch of the active account takes effect within 5
   seconds. A credential added to the profile after its keys were cached is
   read at once. A switch costs the provider's prompt cache of running
   conversations: the cache belongs to the account.
4. **Forwarding.** The real key replaces the placeholder in the header that
   carried it (`x-api-key`, or the token of `Authorization: Bearer`, which
   keeps its scheme as written), and **only there**: a placeholder anywhere
   else (another header, the query, the body) is forwarded as it is. A custom
   API's secret replaces its placeholder in every header value and in the
   query (escaped), never in the path or the body. Hop-by-hop headers, and the
   headers `Connection` names, are not forwarded; nothing is added (no
   `X-Forwarded-*`, no `User-Agent`). `Accept-Encoding` goes as the client sent
   it and the answer comes back as the provider sent it.
5. **No redirects** are followed: a `3xx` goes back to the client as it came.
6. **The answer** streams back unchanged and unbuffered: each read from the
   provider is written and flushed to the client before the next. A stream the
   provider cuts, or that the idle timeout or a server stop ends, is cut for
   the client too (the connection is aborted, so the client never takes a short
   answer for a complete one). This holds even when the provider finishes its
   answer while the proxy is closing the connection to it.

**HTTP/1.1 or later is required.** A request in HTTP/1.0 or older is refused
(`505`) before anything goes to the provider. Such a protocol has no chunked
encoding, so a streamed answer ends where the connection closes and a cut one
would look complete. Nothing that bamboo-raft puts between a sandbox and the
proxy changes the version: the node's [forward](node.md#ai-proxy-forward)
copies bytes and reads no HTTP, so the proxy sees what the harness sent. A
reverse proxy of your own in front of this listener has to speak HTTP/1.1 to
it (nginx: `proxy_http_version 1.1`). `GET /healthz` answers any version.

The proxy's own answers use the provider's error shape: Anthropic's
(`{"type":"error","error":{"type":...,"message":...}}`) on `/anthropic` and on
every `.../v1/messages` path (OpenRouter's and DeepSeek's Anthropic-shaped
endpoints included), OpenAI's (`{"error":{"message","type","param","code"}}`)
everywhere else:

| Status | When | Anthropic `type` | OpenAI `code` |
|---|---|---|---|
| `401` | no placeholder, unknown, revoked, of another credential | `authentication_error` | `invalid_api_key` |
| `403` | the sandbox's AI access is blocked | `permission_error` | `ai_access_blocked` |
| `429` | a [limit](#limits), with `Retry-After: 1` | `rate_limit_error` | `rate_limit_exceeded` |
| `400` | a dot segment, an upgrade | `invalid_request_error` | null |
| `404` | no such route | `not_found_error` | `not_found` |
| `413` | a body over the limit | `request_too_large` | `request_too_large` |
| `502` | the provider did not answer, or a custom API's address is refused | `api_error` | `upstream_error` |
| `503` | the placeholder or the key cannot be read now | `api_error` | null |
| `505` | a request older than HTTP/1.1 | `invalid_request_error` | `http_version_not_supported` |

## Bodies and the provider's prompt cache

Providers cache the prompt by its prefix, and render tools and system blocks
into the prompt in the order and form they are given. So the proxy never
decodes and encodes a body again: request bodies go upstream **byte for byte**.
Every cache-relevant header and field passes unchanged: `anthropic-beta`,
`anthropic-version`, `cache_control`, `prompt_cache_key`,
`prompt_cache_retention`, `prompt_cache_options`, `safety_identifier`,
`metadata`, `user`, session and thread headers. The proxy never adds anything
that varies per request, and never moves a conversation to another account.

The only edits are two **splices** into the top-level JSON object of a
request, each inserted after its last member without touching any other byte:

- `"stream_options":{"include_usage":true}` on a Chat Completions stream
  (`"stream":true`) of a provider in the table above, when `include_usage` is
  not already `true` (absent: added; `false` or `null`: replaced by `true`;
  `stream_options` absent or `null`: added). Without it a Chat stream reports
  no usage.
- `"prompt_cache_key":"bbr1_..."` on Chat Completions and Responses requests to
  the OpenAI API that have no `prompt_cache_key` member (a `null` one counts as
  present). The value is `bbr1_` and 22 base64url characters: the first 128
  bits of a SHA-256, under a fixed label, of the sandbox id and the client's
  session header (`Session-Id`, `session_id` or `X-Session-Id`, the first one
  set; none: the sandbox alone). It holds no secret and no raw id; one
  sandbox's conversations share the provider's cache routing, two sandboxes
  never share a key, and two sessions of one sandbox get two keys. A client
  that sends its own key (Codex does, in every recorded request) keeps it.

Codex goes over plain HTTPS through the proxy. Its built-in OpenAI provider
speaks the Responses WebSocket, which the proxy refuses by design (it forwards
no upgrade), and Codex reports that refusal as the turn's error instead of
falling back. So in proxy mode the config merge gives Codex a custom provider
with `supports_websockets = false`, which sends `POST /responses`; see
[integrated agents](integrated-agents.md). With a real key nothing changes.

A body of the three wire shapes that is not one JSON object (invalid JSON,
invalid UTF-8, duplicate names, anything after the object) goes upstream as it
came, and is counted (a debug log line without content, and a counter). So does
a body whose splice fails in any way: a bug in the splice costs the splice,
never the request.

Request bodies of the three wire shapes (`.../messages`,
`.../chat/completions`, `.../responses`) are read whole, up to 32 MiB (`413`
above); anything else (model lists, file uploads) streams through unread.

## Usage

A copy of each answer feeds a parser per wire shape, streamed and not:
Anthropic Messages (the usage of `message_start`, then the cumulative usage of
`message_delta`, last value of each field wins), OpenAI Chat Completions (the
usage of the last chunk that has one, or of the body) and OpenAI Responses
(`response.completed`, `.incomplete` or `.failed`, or the body). The counts:

| | Anthropic | Chat Completions | Responses |
|---|---|---|---|
| input | `input_tokens` | `prompt_tokens` − cache read − cache write | `input_tokens` − cache read |
| output | `output_tokens` | `completion_tokens` | `output_tokens` |
| cache read | `cache_read_input_tokens` | `prompt_tokens_details.cached_tokens`, else DeepSeek's `prompt_cache_hit_tokens` | `input_tokens_details.cached_tokens` |
| cache write | `cache_creation_input_tokens` | `prompt_tokens_details.cache_write_tokens` (OpenRouter) | not reported |

A count the provider does not report is absent, never 0. The model is the
request's `model`, else the one the answer reports. A request counts as an
error when the provider answers an HTTP error or the answer is cut.

A compressed answer is decoded on the copy: gzip, deflate and zstd. A Brotli
answer (`br`) reaches the client unchanged and **loses its counts**. A parser
that meets anything it cannot read, or an event or body over 8 MiB, stops: the
request's counts are lost, the stream is never touched.

Every forwarded request goes to the usage sink with the sandbox, the owner,
the profile, the credential, the model and the counts.

## Limits

Every refusal is the same `429` in the provider's shape, whichever limit
refused.

| Limit | Default | Why |
|---|---|---|
| requests per placeholder | 10 a second, bursts of 60 | a harness makes a few requests a second at most; parallel sub-agents of one harness share its placeholder |
| requests in flight per placeholder | 32 | streams are long; 32 parallel sub-agents are more than any harness starts |
| requests per sandbox | 20 a second, bursts of 120 | several harnesses in one sandbox, each under its own placeholder |
| requests in flight per sandbox | 64 | two harnesses at their own limit |
| failed lookups per remote address | 2 a second, bursts of 120 | see below |
| idle time of a request | 10 minutes | reasoning models may think for minutes before the first token; Anthropic sends pings, OpenAI streams may be silent |
| request body (the three wire shapes) | 32 MiB | the largest request providers accept |

**Failed lookups.** Only failures take from this bucket: an unknown or revoked
placeholder, or one of another credential. While it is empty, a placeholder the
proxy has not seen valid in the last 10 minutes is refused before it is looked
up, so guessing costs no database queries; a placeholder seen valid is still
looked up and works. Behind the nodes' forwards every guest of a node reaches
the proxy from the node's address, so this bucket is **per node**, not per
guest: one guest that guesses can make the other guests of its node wait for
the bucket only with placeholders the proxy has not seen valid (a harness
started in the last moments). 120 failures at once and 2 a second after that
are far above what normal traffic makes: a revoked placeholder fails a few
times a minute while its harness retries with backoff, and a rotated
placeholder key, the largest normal burst, makes each running harness fail
until its sandbox gets new placeholders.

## Logs

One line per request: the route (the prefix, or `custom`), the wire shape, the
status, the bytes each way, the duration, the sandbox id and an outcome
(`ok`, `unknown_placeholder`, `blocked`, `limit`, `upstream_error`, `cut`,
`idle_timeout`, ...). Nothing of a body, a header, a query, a placeholder or a
key is logged, nor the text of an upstream error (its URL may hold a custom
API's secret in the query).
