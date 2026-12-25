# AI credentials

A **credential profile** is a named set of AI credentials an account keeps on
the server: API keys, and custom APIs (a secret with the base URL it belongs to).
This page describes what a profile holds, the twelve operations that change it,
what is never returned, what the server does not hold (sign-ins), and what a
sandbox gets from its profile.

- [Profiles](#profiles)
- [API keys and accounts](#api-keys-and-accounts)
- [Custom APIs](#custom-apis)
- [What is never returned](#what-is-never-returned)
- [Sign-ins, Bedrock and Gemini](#sign-ins-bedrock-and-gemini)
- [Environments](#environments)
- [What a sandbox gets](#what-a-sandbox-gets)
- [Proxy mode](#proxy-mode)
- [When a change reaches a sandbox](#when-a-change-reaches-a-sandbox)
- [Prompting without a credential](#prompting-without-a-credential)
- [The operations](#the-operations)
- [Limits](#limits)

## Profiles

Every account has at least one profile, and exactly one of them is the
**default**. The default is made the first time anything reads or writes
profiles, with the name `default`, so a new account can set a key at once.

- A profile name is 1 to 64 characters of letters, digits, `.`, `_` and `-`, and
  unique among the account's profiles (`409 conflict` otherwise). In a path
  `{profile}` is the id or the name; an id wins over a name that looks like it.
- `POST /credential-profiles` makes an empty profile, or with `copyFrom` a copy:
  every account of every API key (the active one stays active, each under a new
  id) and every custom API. Sign-ins are never copied, because the server never
  holds one.
- `PUT /credential-profiles/{profile}` renames, or with `isDefault: true` makes
  the profile the default (the old default loses the flag, in the same
  transaction). `isDefault: false` is ignored: make another profile the default.
- `DELETE` removes the profile with its keys and custom APIs. The default
  profile is `409 is_default`. A profile that a live environment names is `409
  in_use`: an environment names a profile when the **latest version** of an
  environment that is not deleted has it as `credentialProfileId`. Point the
  environment at another profile (or `null`) first. A delete and an edit that
  names the profile at the same moment cannot both win: one of them answers
  (`409 in_use` for the delete, `404 credential_profile_not_found` for the edit).
- `owner` is always `{kind: "personal"}` and `canManage` always `true`: there are
  no organizations yet. `org` in a create is `403 not_org_member`, and `access`
  in an update is `400 invalid_access`.

## API keys and accounts

A credential id is one of the v1 enum. These nine hold an API key:
`anthropic-api-key`, `openai-api-key`, `openrouter-api-key`,
`llmgateway-api-key`, `deepseek-api-key`, `moonshot-api-key`,
`mistral-api-key`, `xai-api-key` and `opencode-api-key`.

A credential has one or more **accounts**, exactly one of them **active**. The
active one is the key a sandbox gets. The account's `id` stays the same when you
switch.

- `PUT .../keys/{credential}` sets the key: it becomes the active account. The
  key it replaces is forgotten, or with `keepCurrent: true` kept as another
  account, ready to switch back to.
- `POST .../accounts/{credential}` adds a key as another account. The first key
  of a credential becomes the active one; any later one waits.
- `PUT .../accounts/{credential}/{account}/active` makes an account the active
  one (the previous one stays; switching to the active one changes nothing).
- `DELETE .../accounts/{credential}/{account}` forgets an account. When it was
  the active one the credential switches to the earliest added of the others
  first; when it was the last one the credential is removed.
- `DELETE .../keys/{credential}` removes every account of the credential. A
  credential the profile does not hold is not an error.
- `GET .../accounts/{credential}` lists the accounts in the order they were added.

A **value** is one token: 1 to 8192 printable characters, no space of any kind
(`400 invalid_request` otherwise; the answer never quotes it). The **label** of
an account is the ellipsis and the last four characters of the key (`…wxyz`); a
key shorter than 12 characters has the ellipsis alone, so a short key is never
shown in part.

Changes are visible to the next reader at once, and reach running sandboxes
at once too ([When a change reaches a sandbox](#when-a-change-reaches-a-sandbox)).

## Custom APIs

A custom API is a secret with the base URL it belongs to, for an API the harness
does not know (`PUT .../custom-apis/{name}` with `value` and `baseUrl`). The
sandbox is to get `<NAME>` (the secret) and `<NAME>_BASE_URL`.

- `name` matches `^[A-Z_][A-Z0-9_]{0,63}$`. These are reserved (`400
  invalid_name`): a name that ends in `_BASE_URL`, and a name that starts with
  `ANTHROPIC_`, `OPENAI_`, `AWS_`, `OPENROUTER_`, `DEEPSEEK_`, `MOONSHOT_`,
  `MISTRAL_`, `XAI_`, `GEMINI_`, `GOOGLE_`, `LLMGATEWAY_`, `OPENCODE_`, `CLAUDE_`,
  `CODEX_` or `BBRAFT_`.
- `baseUrl` is a public `https` URL on the default port (443) with a DNS name:
  no IP address, no `localhost` or `.local`/`.internal` name, no user name or
  password, no fragment, no query (`400 invalid_url`). The rules are those of
  `internal/outbound`, which also checks the address of every connection when
  the server (or later the proxy) dials it, so a name that points to a private
  address after it was registered is refused then.
- With `-aiproxy.allow-private-custom-apis` on the server, `baseUrl` may also
  be `http`, use any port, and have a private-network IP address (RFC 1918,
  unique-local, carrier-grade NAT) or a name as its host, for a model on the
  operator's LAN. Loopback, link-local and metadata addresses, the unspecified
  address, multicast, user information, a query and a fragment are still
  refused. Such a URL is reachable only through the [proxy](ai-proxy.md#a-model-on-the-operators-lan):
  a sandbox given the key directly cannot reach a private address. A plain
  `http` URL sends the key in clear over the LAN. If the flag is turned off
  later, the proxy refuses such a custom API (`502`, saying it needs the flag)
  until the flag is on again or the URL is replaced.
- Setting a name again replaces its value and URL. `DELETE` of one that is not
  there is `404 not_found`.

## What is never returned

Secret values are sealed with the server's data key before they are stored, with
a binding to the account, the profile, the credential and the account of the key
(a custom API: the profile, the row and the name), so a sealed value copied to
another row does not open. No operation returns a key or a custom API's value;
lists carry labels, ids, names and times only. A value is not in a log line or an
error text either, and every answer of these routes is `Cache-Control:
no-store`, because the requests carry them.

## Sign-ins, Bedrock and Gemini

The server **never holds, forwards or refreshes a subscription login**: a Claude
or ChatGPT plan's sign-in belongs to the person who owns the plan, and a login
that sits on a server shared by sandboxes is a login that can be used by anything
that reaches it. The ids `claude-subscription`, `chatgpt-subscription`,
`kimi-subscription`, `mistral-vibe-subscription` and `grok-subscription`, and the
Bedrock ids `claude-bedrock` and `codex-bedrock`, are in the enum so that
clients written for the v1 API keep working, with these rules:

- Setting or adding one is `400 not_an_api_key`.
- They never show as `connected` and have no accounts.
- Removing one is accepted and removes nothing.

To use a subscription, do one of these inside your own sandbox:

- pass your own token as a personal environment secret, for example `-e
  CLAUDE_CODE_OAUTH_TOKEN=…` (an environment variable you set yourself, which
  stays in your environment's contents), or
- sign in inside the sandbox with the harness's own command (`claude /login`,
  `codex login`).

This differs from the hosted service, where a sign-in can be connected on its
dashboard and shared with every sandbox of the profile.

A Gemini (Google AI Studio) key is not a credential id of the v1 enum and has no
slot in a profile for now: put it in an environment as the variable
`GEMINI_API_KEY`.

## Environments

An environment names the profile its sandboxes use in `credentialProfileId`:
`null` (the account's default profile), or the id or name of one of the
account's profiles in `PUT /environments/{environmentId}`. The answer carries the
profile's **id**. An unknown profile, or another account's, is `404
credential_profile_not_found`. A version of an environment is immutable, so a
sandbox that is pinned to an older version of an environment that named a profile
which has been deleted since uses the account's default.

Changing an environment's `credentialProfileId` makes a new version of the
environment, like any other change: it follows the rules of versions. A running
sandbox moves to it through the upgrade of its environment (or, for the default
environment, its push); any other sandbox gets it at its next start.

`proxyAiCredentials` (with `safeForThirdParties`) gives a sandbox the
placeholders of the [AI credentials proxy](#proxy-mode) instead of nothing. The
server stores it with every version and shows it in every answer. `true` is `400
ai_proxy_off` only while the server's proxy mode is off (see [Proxy
mode](#proxy-mode)); with the mode on it is stored, whatever the account's proxy
switch says.

## What a sandbox gets

A sandbox gets AI credentials as **environment variables**, applied with the rest
of its environment: in memory inside the VM (never on its disk, never in a
snapshot), and gone when the VM stops. It gets them only when all of these hold:

- it has an environment (not `noEnv`);
- the environment's version has `passAgentsCredentials: true` (the default);
- the environment is not `safeForThirdParties` (a sandbox that is safe for third
  parties never gets a key; with `proxyAiCredentials` it gets placeholders, see
  [Proxy mode](#proxy-mode)).

It then gets the keys of the environment's profile (`credentialProfileId`, or
the account's default profile when that is `null`), and of every key only the
**active account**. Every key goes under its standard name, so one set serves
every harness:

| credential | variable | read by |
|---|---|---|
| `anthropic-api-key` | `ANTHROPIC_API_KEY` | Claude Code, pi, OpenCode, Prime Agent |
| `openai-api-key` | `OPENAI_API_KEY` | Codex, pi, OpenCode, Prime Agent |
| `openrouter-api-key` | `OPENROUTER_API_KEY` | pi, OpenCode, Prime Agent; Claude Code (below) |
| `llmgateway-api-key` | `LLMGATEWAY_API_KEY` | pi, OpenCode, Prime Agent |
| `deepseek-api-key` | `DEEPSEEK_API_KEY` | pi, OpenCode, Prime Agent; Claude Code (below) |
| `xai-api-key` | `XAI_API_KEY` | pi, OpenCode, Prime Agent |
| `mistral-api-key` | `MISTRAL_API_KEY` | Mistral Vibe, pi, OpenCode, Prime Agent |
| `opencode-api-key` | `OPENCODE_API_KEY` | pi, OpenCode, Prime Agent |
| `moonshot-api-key` | `MOONSHOT_API_KEY` | Kimi Code |

Claude Code reads only Anthropic's protocol. Without an Anthropic key, the
sandbox gets an OpenRouter key, or else a DeepSeek key, a second time as
`ANTHROPIC_AUTH_TOKEN`, with `ANTHROPIC_BASE_URL` set to that provider's
Anthropic-compatible endpoint (`https://openrouter.ai/api`,
`https://api.deepseek.com/anthropic`). Codex uses only the OpenAI key.

A custom API named `NAME` gives `NAME` (its secret) and `NAME_BASE_URL` (its
base URL).

**Your own variables win.** A variable that the environment's contents or the
sandbox (`-e`) set is never replaced by a delivered one: the delivered key under
that name is left out. Setting any variable of Claude Code's own group
(`ANTHROPIC_API_KEY`, `ANTHROPIC_AUTH_TOKEN`, `ANTHROPIC_BASE_URL`,
`CLAUDE_CODE_OAUTH_TOKEN`) leaves out the whole group, so that your choice is
not mixed with a delivered key: with your own `CLAUDE_CODE_OAUTH_TOKEN`, pi,
OpenCode and Prime Agent get no delivered Anthropic key either. Setting
`OPENAI_BASE_URL` yourself keeps the delivered `OPENAI_API_KEY`, so you can point
a harness at another endpoint with the key of your profile.

The keys are counted with the sandbox's own variables against the limits of an
environment (1024 variables, 1 MiB). When they would not fit, the sandbox starts
without them, the server logs a warning naming the sandbox (never a key), and the
sandbox gets a `sandbox.ai_credentials_withheld` event with `reason`
`environment_too_large`.

A node too old to apply an environment in place gets the keys only when it boots
the VM: it cannot receive a change while the sandbox runs.

## Proxy mode

In proxy mode a sandbox never gets a key. Each credential it would get is a
**placeholder** instead, with a base URL that points at the AI credentials proxy;
the proxy finds the credential by the placeholder and forwards the request to the
provider with the real key, which stays on the server.
How the proxy forwards a request, keeps the provider's prompt cache and counts
usage is in [AI credentials proxy](ai-proxy.md).

A sandbox is in proxy mode when:

- its environment passes agents credentials (as above) and the account's proxy
  switch was on when the sandbox last **booted its disk** (a switch takes effect
  at the next start that boots the disk; a resume from memory keeps the mode it
  had), or
- its environment is `safeForThirdParties` with `proxyAiCredentials`.

Proxy mode needs two server settings: `-aiproxy.guest-url` (the proxy's URL as
guests reach it, `BBRAFT_AIPROXY_GUEST_URL`) and `-aiproxy.placeholder-key-file`
(a file of exactly 32 random bytes, `BBRAFT_AIPROXY_PLACEHOLDER_KEY_FILE`). With
either missing the server logs once why proxy mode is off. A sandbox that is to
be in proxy mode then gets **nothing** from its profile, never the keys the proxy
was to keep out of it, and a `sandbox.ai_credentials_withheld` event with
`reason` `ai_proxy_off`, so the user can see why its harnesses have no key.

### What a sandbox gets

The same selection as above (the same variable names, the same fallbacks of
Claude Code, the same rule that your own variables win), with a placeholder in
place of every key and custom API secret, and next to each the base URL of the
proxy's route for that provider:

| credential | key variable | base URL variable and value |
|---|---|---|
| `anthropic-api-key` | `ANTHROPIC_API_KEY` | `ANTHROPIC_BASE_URL` = `<guest-url>/anthropic` |
| `openai-api-key` | `OPENAI_API_KEY` | `OPENAI_BASE_URL` = `<guest-url>/openai/v1` |
| `openrouter-api-key` | `OPENROUTER_API_KEY` | `OPENROUTER_BASE_URL` = `<guest-url>/openrouter/api/v1` |
| `llmgateway-api-key` | `LLMGATEWAY_API_KEY` | `LLMGATEWAY_BASE_URL` = `<guest-url>/llmgateway/v1` |
| `deepseek-api-key` | `DEEPSEEK_API_KEY` | `DEEPSEEK_BASE_URL` = `<guest-url>/deepseek` |
| `xai-api-key` | `XAI_API_KEY` | `XAI_BASE_URL` = `<guest-url>/xai/v1` |
| `mistral-api-key` | `MISTRAL_API_KEY` | `MISTRAL_BASE_URL` = `<guest-url>/mistral/v1` |
| `opencode-api-key` | `OPENCODE_API_KEY` | `OPENCODE_BASE_URL` = `<guest-url>/opencode/zen/v1` |
| `moonshot-api-key` | `MOONSHOT_API_KEY` | `MOONSHOT_BASE_URL` = `<guest-url>/moonshot/v1` |
| custom API `NAME` | `NAME` | `NAME_BASE_URL` = `<guest-url>/custom/NAME` |

A route prefix stands for the provider's scheme and host; the rest of the path is
the provider's own. Claude Code's fallback goes through the proxy too:
`ANTHROPIC_BASE_URL` = `<guest-url>/openrouter/api` or
`<guest-url>/deepseek/anthropic`, with the placeholder of that key as
`ANTHROPIC_AUTH_TOKEN`. A placeholder always goes with its base URL: when your own
variables set either name of a pair, neither is delivered, since a placeholder
sent to another endpoint would only fail.

### Placeholders

A placeholder is `bbraft_ai_` and 43 characters (base64url of an HMAC-SHA256).
There is one per credential and **boot** of a sandbox. The server derives it from
the placeholder key (`-aiproxy.placeholder-key-file`, a secret of its own, never
the key that seals the API keys) and the account, the sandbox, the boot, the
credential and a random nonce. The database keeps the nonce and the placeholder's
SHA-256 (for the proxy's lookup, compared in constant time), never the
placeholder: nothing in the database gives it back without the key file.

Because the value is derived, the server can **send the same placeholder again
within its boot**: every time it applies the sandbox's environment (a key change
re-delivered, an environment upgrade, a resume from memory after a change, the
second apply after the repositories are cloned) the whole set is sent, and the
harnesses that already run keep working with the placeholder they hold.

A placeholder is valid while its sandbox runs in its boot:

| event | placeholders |
|---|---|
| a start that boots the disk (a new sandbox, a resume without a memory snapshot, a reset) | the earlier set stops working (as soon as a resume without memory is accepted), a new set is made: new nonces, new values |
| a resume from memory | the same boot: the set works again, with the same values |
| a stop | no placeholder of the sandbox works while it is stopped: a copied placeholder stops working when the sandbox stops |
| a delete | the set stops working at once; the rows go with the sandbox's records (see [Data retention](data-retention.md#placeholders-of-the-ai-credentials-proxy)) |
| a key set again, an account switched or added | nothing changes: the proxy reads the active account on each request |
| a key removed, the last account of a key removed, a custom API or the profile deleted | that credential's placeholders stop working at once; a key added again gets a new placeholder |
| the sandbox's AI access blocked | its placeholders are refused (`403`) while it is blocked, running or stopped |

A placeholder works only while the sandbox is in a state in which its VM runs
code: from the boot of a start (`provisioning`, so that harnesses resumed from
memory go on at once; clones and setup scripts run in `provisioned` and
`cloning`) to `ready`, `idle` and `running`.

**Rotating the placeholder key** (another key file) changes every placeholder:
the next apply of each sandbox's environment makes and sends new ones, and until
then the harnesses of a running sandbox hold placeholders the proxy refuses. Rotate
it with the sandboxes stopped, or accept that running harnesses fail until their
sandbox's environment is applied again (a stop and start does it). Every server of
an install must read the same key file.

## Usage and blocking

The proxy counts what it forwards: for each UTC day, sandbox, credential and
model, the requests, the requests the provider answered with an error (or did not
answer), and the tokens the provider's replies report (input, output, cache read,
cache write). A reply that reports none, or that the proxy could not read, adds a
request and no tokens. Nothing of a prompt, a reply or a header is counted or
stored, and the table holds no key and no placeholder.

```sh
bbraft ai proxy                    # the switch, the price (0) and the URL
bbraft ai proxy on                 # running sandboxes switch at their next start
bbraft ai usage --days 7           # one line per sandbox, deleted ones on one line
bbraft ai usage bx_23456789        # one sandbox, per day, credential and model
bbraft ai usage --profile work     # the requests made with that profile's keys
bbraft ai block bx_23456789        # its placeholders are refused (403) within 5 seconds
bbraft ai unblock bx_23456789
```

- **The switch** is per account (`GET`/`PUT /ai-proxy`). It decides the mode of a
  sandbox at the next start that boots its disk (see [Proxy mode](#proxy-mode)).
  The URL it shows is empty while the server's proxy mode is off.
- **There is no price here.** The pricing and every `dollars` are `0`.
- **Usage belongs to the account.** A deleted sandbox's days stay in
  `GET /ai-usage` (one entry with no sandbox id), for 365 days and then they are
  dropped by age. `days` is 1 to 365 and counts today.
- **After you leave an organization**, `GET /ai-usage` still shows what your own
  keys were used for in its sandboxes, and nothing else of the organization: each
  such sandbox has its id, `name` null and `blocked` false, whether it was
  renamed, blocked or deleted since. It is not folded into the entry of deleted
  sandboxes. If you join again, you read it as a member does.
- **Counts reach the table every 5 seconds** and at shutdown. A crash of the
  proxy loses at most the last 5 seconds of counts; while the database is down the
  proxy keeps them in memory, up to a bound, and drops the keys that do not fit
  after that, so usage is an accounting for the account and not a ledger.
- **Blocking** (`PUT /sandboxes/{id}/ai-access`) refuses the sandbox's
  placeholders, running or stopped, within 5 seconds; unblocking accepts them
  again. It has no effect on a sandbox that holds real keys, and a sandbox's
  boot, its placeholders and its profile are not changed by it.

## When a change reaches a sandbox

These changes reach every **running** sandbox that gets credentials from the
profile at once, without a stop: setting or deleting a key, adding the first
account of a key, switching the active account, deleting the active account,
setting or deleting a custom API, deleting the profile, and making another
profile the default (for the sandboxes whose environment names no profile). The
server queues one job per sandbox (a sandbox that has one queued already is not
queued again) and applies the set in place, as the repair of an environment does;
it is bounded like an environment upgrade, so an account with more queued
environment jobs than the limit gets the rest at their next start. Adding an
account that is not made active changes nothing in a sandbox.

A **stopped** sandbox gets the set as it is at its next start: a sandbox that
resumes from memory applies its environment again instead of keeping the old
one.

When a running sandbox cannot get the change (its node does not answer), the
sandbox records a `sandbox.environment_upgrade_failed` event and keeps running with
what it had.

## Prompting without a credential

A prompt for a harness that has no credential at all in the sandbox is
accepted (`202`), and its run fails before the harness is installed or
started, with the error

```text
Prompting is locked until Kimi Code is configured: add its API key to the
sandbox's credential profile (bbraft ai profile set-key), pass one in the
sandbox's environment, or sign in inside the sandbox.
```

in the run (`GET /prompts/{promptId}`) and in its `prompt` event; `bbraft
prompt` prints it as `prompt failed: ...`. The run carries the message only,
no separate code: the message is the one the v1 API names
`provider_not_configured`. A harness has no credential when:

- no delivered key it reads is in the sandbox's environment (see the table
  above, Claude Code's routed keys included),
- no key of its own is in the sandbox's variables, and
- it is **not logged in or configured inside the sandbox** (its login file, or
  a config that holds a key or names a variable that is set).

The agent server looks at all three when the run starts, not earlier: a
config written or a sign-in made a second before the prompt counts. What it
reported about sign-ins earlier (it looks every 30 seconds) never refuses a
prompt, since it may be that old. A harness disabled in the sandbox (`BBRAFT_AGENTS_DENY`) is refused
first, with "the ... harness is disabled in this sandbox", never with this
message.

A key changed in the profile reaches a running sandbox through a re-delivery
([When a change reaches a sandbox](#when-a-change-reaches-a-sandbox)). A prompt
that starts while that re-delivery is still in flight sees the environment as
it was: when that environment had no key for the harness, the run fails with
this message. Prompt again once the change has arrived.

## The operations

| Operation | Method and path | Action |
|---|---|---|
| `listCredentialProfiles` | `GET /credential-profiles` | `account.read` |
| `createCredentialProfile` | `POST /credential-profiles` | `account.admin` |
| `updateCredentialProfile` | `PUT /credential-profiles/{profile}` | `account.admin` |
| `deleteCredentialProfile` | `DELETE /credential-profiles/{profile}` | `account.admin` |
| `setCredentialProfileKey` | `PUT /credential-profiles/{profile}/keys/{credential}` | `account.admin` |
| `deleteCredentialProfileKey` | `DELETE /credential-profiles/{profile}/keys/{credential}` | `account.admin` |
| `listCredentialAccounts` | `GET /credential-profiles/{profile}/accounts/{credential}` | `account.read` |
| `addCredentialAccount` | `POST /credential-profiles/{profile}/accounts/{credential}` | `account.admin` |
| `switchCredentialAccount` | `PUT /credential-profiles/{profile}/accounts/{credential}/{account}/active` | `account.admin` |
| `deleteCredentialAccount` | `DELETE /credential-profiles/{profile}/accounts/{credential}/{account}` | `account.admin` |
| `setCredentialProfileCustomApi` | `PUT /credential-profiles/{profile}/custom-apis/{name}` | `account.admin` |
| `deleteCredentialProfileCustomApi` | `DELETE /credential-profiles/{profile}/custom-apis/{name}` | `account.admin` |
| `getAiProxy` | `GET /ai-proxy` | `account.read` |
| `updateAiProxy` | `PUT /ai-proxy` | `account.admin` |
| `getAiUsage` | `GET /ai-usage` | `account.read` |
| `getSandboxAiUsage` | `GET /sandboxes/{sandboxId}/ai-usage` | `sandbox.read` |
| `setSandboxAiAccess` | `PUT /sandboxes/{sandboxId}/ai-access` | `account.admin` |

The shapes and the error codes of each are in the
[HTTP API reference](api.md#credential-profiles) and [AI proxy](api.md#ai-proxy). Response `type` values and the
few places this server differs from the v1 document are listed there too.

## The command line

`bbraft ai` covers the twelve operations: `ai profiles`, `ai profile
new|default|rename|rm|set-key|rm-key|set-api|rm-api` and `ai
accounts|switch|add-account|forget-account`. A key is read from standard input,
`--value-file` or a prompt, never from an argument, and no command prints one.
`ai proxy [on|off]`, `ai usage [ID]`, `ai block ID` and `ai unblock ID` cover the
proxy ([Usage and blocking](#usage-and-blocking)).
The commands, with examples, are in [the CLI reference](cli.md#ai-credential-profiles).

## Limits

| Limit | Value | Over it |
|---|---|---|
| Profiles per account | 50 | `400 invalid_request` |
| Accounts per credential | 20 | `400 invalid_request` |
| Custom APIs per profile | 50 | `400 invalid_request` |
| A key or a custom API value | 8192 characters | `400 invalid_request` |
| A request body | 1 MiB | `400 invalid_json` |
