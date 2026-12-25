# Scoped API keys

An API key is how a person, a script or a CI job calls the API. Besides the keys
of the [keys file](accounts.md), the server makes **scoped keys** through the
API: a key holds only some actions, can be limited to some sandboxes and
environments, and expires. A leaked scoped key does less harm and ends by itself.

This page is about the five `/api/v1/api-keys` operations and the
`bbraft api-key` commands. The wire format is in `api/bbraft-v1.yaml`.

| Operation | Needs | What it does |
|---|---|---|
| `GET /api-keys` | `account.read` | Lists the account's keys and the catalog of actions and presets |
| `POST /api-keys/scoped` | `account.admin` | Creates a key; its secret is in the answer, once |
| `DELETE /api-keys/{id}` | `account.admin` | Revokes a key |
| `POST /api-keys/{id}/rotate` | `account.admin` | Replaces a key's secret |
| `GET /api-keys/{id}/usage` | `account.read` | The request total of the last 30 days and what the key created |

The `{id}` of every operation is the key's public id, `sak_` and 26 characters.
It is not the secret. The secret starts with the configured key prefix
(`-auth.key-prefix`, `bmb_` by default).

## Actions

A key can hold these actions. `*` holds all of them, present and future.

`sandbox.create`, `sandbox.read`, `sandbox.update`, `sandbox.stop`,
`sandbox.resume`, `sandbox.fork`, `sandbox.delete`, `sandbox.delete-own`,
`agent.prompt`, `exec`, `file.read`, `file.write`, `ssh`, `desktop`, `host`,
`network.write`, `snapshot.read`, `snapshot.write`, `environment.read`,
`environment.write`, `account.read`, `account.admin`, `billing.write`, `*`.

Each route needs one of them (the route table is `internal/api/authz_routes.go`);
a route whose action a key does not hold is `403 api_key_action_forbidden`.
`network.write` and `billing.write` unlock no route
yet: they are accepted so that keys made now keep working when those routes
exist. `sandbox.delete-own` is accepted too, but the delete route needs
`sandbox.delete` until the keys can tell their own sandboxes apart.

## Presets

A preset is a name for a set of actions. The catalog in the list answer holds
the same sets. `full-sandbox` and `ci` are this server's reading of their
descriptions; `read-only` and `admin` are exact.

| Preset | Actions |
|---|---|
| `read-only` | `sandbox.read`, `file.read`, `snapshot.read`, `environment.read`, `account.read` |
| `full-sandbox` | `read-only` and `sandbox.update`, `sandbox.stop`, `agent.prompt`, `exec`, `file.write`, `desktop`, `host`, `snapshot.write` |
| `ci` | `full-sandbox` and `sandbox.create`, `sandbox.resume`, `sandbox.fork`, `sandbox.delete-own`, `ssh` |
| `evals` | `ci` and `network.write` |
| `admin` | `*` |

A key keeps the actions it was made with: changing a preset never changes a key
that exists. Full account access needs `"preset": "admin"` or `"actions": ["*"]`
on purpose.

## Create

```sh
bbraft api-key create ci-runner --preset ci --ttl 90d --sandbox bx_abcd2345
bbraft api-key create custom --ttl 24h --actions sandbox.read,exec,file.read
```

```sh
curl -sS -X POST "$BBRAFT_API_URL/api/v1/api-keys/scoped" \
  -H "Authorization: Bearer $ADMIN_KEY" -H "Content-Type: application/json" \
  -d '{"name":"ci-runner","ttl":"90d","preset":"ci","sandboxIds":["bx_abcd2345"]}'
```

The body takes `name`, `ttl`, `preset` **or** `actions`, `sandboxIds` and
`environmentIds`. It is strict, so that a typo never makes a key without a
limit:

- An unknown member is `400 invalid_json`. So is a `null` where a value is
  expected: `ttl` and the lists are never `null` (leave a member out to get its
  default), and `"name": null` is `400 invalid_name`.
- `name` is 1 to 100 characters and holds no control character (C0 and C1
  controls, DEL, the line and paragraph separators and the bidirectional
  overrides): it is shown on other people's terminals. Otherwise it is
  `400 invalid_name`. The CLI also prints every name and id it receives with
  such characters written as escapes.
- `preset` or `actions` is required, **also** when `sandboxIds` or
  `environmentIds` is given: a limit says where a key works, not what it can
  do. Giving both is a 400.
- `sandboxIds` and `environmentIds` have at least one item when present (leave
  them out for no limit) and at most 100. Repeats are dropped. An environment
  id is read as a uuid and kept in its lower-case form, so `ABC...` and `abc...`
  are one id for the repeat check and for the subset rule. An unknown preset or
  action is a 400.
- A sandbox or environment that does not exist, or is not the account's, is
  `404 not_found`, as a missing sandbox is.

`ttl` is a number of seconds, or a number with the unit `d`, `h`, `m` or `s`
(`90d`, `24h`), at most `365d`; or `never` for a key that works until revoked.
Without it the key expires after **30 days**. A key that never expires still
ends when it is revoked or rotated, or when the sandbox it is limited to is
deleted.

The answer is `201` with the key, the secret and the keys the caller may list.
The secret is in this answer and in a rotate answer, nowhere else; it is not
stored (only its SHA-256 is), logged or listed. `Cache-Control: no-store` is
set. In scripts:

```sh
secret="$(bbraft api-key create ci-runner --preset ci --json | jq -r .secret)"
```

## Who may create, revoke and rotate: the subset rule

Creating a key needs `account.admin` (or `*`; every key of the keys file holds
it). The new key must be a **subset** of the key that creates it:

1. Its actions are held by the creating key (`*` covers all; only a creating key
   with `*` can make one).
2. Its sandboxes are among the creating key's. A key with no limit covers any.
   A limited key cannot make an unlimited one.
3. Its environments, the same.
4. It expires no later than the creating key. A key that expires cannot make a
   key that never does.

A key that asks for more is refused with `403`: `api_key_action_forbidden` for
actions and expiry (the message says which), `api_key_sandbox_forbidden` for
sandboxes and environments. `error.details.scope` names the dimension
(`actions`, `sandboxes`, `environments` or `expiry`).

**Revoke** and **rotate** work on the key that asks, and on any key it could
create (the same rule). A key that is not the account's is `404 not_found`,
never `403`.

## What a limited key reaches

The limits are checked on every route that acts on a sandbox or an environment,
after the check of what the key's person may do: a limit only narrows. A request
outside them is `403 api_key_sandbox_forbidden`; `error.details.scope` is
`sandboxes` or `environments`.

- **`sandboxIds`** alone decides which sandboxes the key reaches, when it is
  set.
- **`environmentIds`** decides which environments the key reaches. Without
  `sandboxIds` it also limits the key to the sandboxes that run in one of those
  environments; a sandbox without an environment is in none. With both,
  `environmentIds` does not narrow the sandboxes further.

What a route without an id does:

| Route | With a limited key |
|---|---|
| The lists of sandboxes, snapshots, saved snapshots, AI usage, retention operations and agent activity | Show or count only what belongs to sandboxes the key reaches |
| A saved snapshot, its share codes and `from` with its name | Follow the sandbox it was saved from, also after that sandbox is deleted |
| `from` with a share code | Open: the code is its own permission |
| A deletion operation | Follows the sandbox it deletes, or whose snapshot it deletes |
| `POST /sandboxes` | `sandboxIds` does not stop a create, but the key does not reach the new sandbox. `environmentIds` does: see below |
| `GET /environments` | Lists only the environments the key reaches |
| `POST /environments` | Refused for a key with `environmentIds` |
| `/secrets` and `/repos` | Act on the default environment, so `environmentIds` must include it |

A key with `environmentIds` creates only in those environments. Without
`environment` in the body the server uses the default environment when the key
reaches it, else the only environment the key has; with several it answers
`400 environment_required` and lists their names in
`error.details.environments`. `noEnv: true` is refused, also on a resume and a
fork, because the sandbox would leave the key's environments.

The limits do not cover the settings of the account (webhooks, telemetry, data
retention, git credentials, credential profiles, the AI proxy): a limited key
that holds `account.admin` still changes them. Leave that action out of a key
you limit.

## List

```sh
bbraft api-key list
```

The list holds the account's keys that are not revoked: id, name, prefix and the
last four characters, lane (`legacy` for a key of the keys file, `scoped-v1` for
one made through the API), scope, expiry (`expired`, `expiringSoon`, within 7
days), last use, the request total of the last 30 days and how many sandboxes
the key created that still exist. It never holds a secret.

A key **limited to some sandboxes or environments** (`scope.restriction` is
`limited`) gets `apiKeys: []`. Any other key with `account.read` gets the full
list; the preset `read-only` has it. `scope.sandboxes` and `scope.environments`
are `"*"` or the ids.

`lastUsedAt` and the request counts are written in batches every 10 seconds by
each api process, so they can be a few seconds behind.

`?include=running,cost` adds to each key `running`, how many sandboxes it
created are up now, and `cost`, `{since, seconds, dollars}`: their
[machine time](api.md#machine-time) of this calendar month (UTC), in every
wallet, deleted sandboxes included. Time of a sandbox that an organization gave
to another member counts for the key only while the key's person was its creator.
Any other value, and any other query parameter, is `400 invalid_query`. The usage
of one key takes the same `include`.

## Usage

```sh
bbraft api-key usage sak_... --verbose
```

`GET /api-keys/{id}/usage` answers the key as the list does and
`createdResources`: the sandboxes it created that still exist, newest first, at
most 1000. It works for a revoked key of the account. `agents` is always `0`:
this server has no agents. A key limited to sandboxes or environments can read
its own usage and no other key's (`404`).

## Rotate and revoke

**Rotate** gives the key a new secret at once; the old secret is refused on the
next request. The id, scope and expiry stay; rotating does not extend a key. An
expired key is `409 api_key_expired`: make a new one. A revoked key is `404`.

A key of the [keys file](accounts.md) (lane `legacy`) cannot be rotated: its
secret is the file's, and a changed digest would make the next start add a new
working key for the file's secret and revoke the rotated one. The answer is
`409 conflict` and nothing changes. Replace the key in the keys file and restart
the server, or revoke it.

**Revoke** takes effect on the next request (the server reads the key on every
request, with no cache), and an open command stream or attach ends within 15
seconds with `api_key_revoked`. Revoking a revoked key succeeds. It does not
remove SSH keys added to a sandbox, stop running commands, or rotate hosted port
tokens, and the sandboxes the key created stay.

Deleting a sandbox revokes the keys limited to **that sandbox alone**, in the
same transaction. A key limited to two sandboxes, or to none, stays.

## Organization keys

A key made for an organization is bound to it. A request that resolves to
another wallet than the key's organization (another organization, or the
personal account) is `403 api_key_org_mismatch`.

An organization key acts for its person, inside the organization only. It
creates, lists and forks in the organization's wallet without naming it. On a
sandbox of the organization it may do what its person may
([Who may do what](orgs.md#who-may-do-what-with-a-sandbox)). A sandbox outside
the organization, the person's own included, is `404 not_found`, the same answer
as for one that does not exist.

On the routes of the account itself the rule is **deny by default**: an
organization key is refused (`403 api_key_org_forbidden`) on every route that
acts on the account, unless the route is opened to organization keys. Opened
today: `GET /me`, `GET /limits`, `GET /api/bbraft/info`, `GET /caller-address`,
`GET /orgs` (which lists only the key's own organization), the create and the
list of sandboxes, the lists of snapshots and agent activity, the saved
snapshots with their share codes, the two reads of a deletion operation, and the
organization's environments (a person's own `/secrets` and repository routes
are not among them). Everything else of the account is refused, whatever
actions the key holds: webhooks, telemetry, data retention, git credentials,
repositories, secrets, AI credentials and usage, agent settings, the model
catalog, these key routes, the active wallet and an organization's settings.
See [Organizations](orgs.md).

**An organization key cannot be created yet** (organizations arrive in a later
milestone of the phase), so these answers are tested but not reachable from the
API.

## Differences from the v1 API

- No in-sandbox key: `sandboxId` is always `null`, and there is no `--all`.
- No browser session: creating needs a key with `account.admin` or `*`. The
  CLI uses the key it is logged in with.
- `catalog.scopeResources` is not sent (it is for sessions), and
  `scopedCreationEnabled` is always `true`: the `503
  scoped_api_key_creation_disabled` never happens.
- `preset` and `actions` together are a 400.
- A revoked key is not in the list, and rotating one is `404`.

## Error codes

| Status | Code | When |
|---|---|---|
| 400 | `invalid_json` | Unknown member, missing preset and actions, empty list, unknown preset or action, bad `ttl` |
| 400 | `invalid_name` | A name that is empty, longer than 100 characters or holds a control character |
| 400 | `invalid_query` | A bad `include`, or another query parameter |
| 403 | `api_key_action_forbidden` | The caller lacks `account.admin`, or the new key asks for an action or an expiry the caller does not hold |
| 403 | `api_key_sandbox_forbidden` | The new key asks for a sandbox or environment the caller does not reach |
| 403 | `api_key_org_forbidden` | An organization key on a key route |
| 404 | `not_found` | An unknown key, a key of another account, an unknown sandbox or environment |
| 409 | `api_key_expired` | Rotate of an expired key |
| 409 | `conflict` | Rotate of a key of the keys file |

## Tests

The key operations run in the handler tests (`internal/api`, with every answer
checked against `api/bbraft-v1.yaml`) and, against PostgreSQL, in
`internal/server/api_keys_ops_pg_test.go` and `internal/db/api_keys_usage_test.go`.
They skip without `BBRAFT_TEST_DATABASE_URL=postgres://...` (the role needs
`CREATEDB`).
