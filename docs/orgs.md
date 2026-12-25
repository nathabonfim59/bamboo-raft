# Organizations

An **organization** is a wallet with members: the account that a sandbox counts
against, whose quota profile applies and whose storage it uses. A **person** is
an ordinary account, the one a key belongs to. An organization never signs in
and has no key of its own; people act for it.

This page describes what exists today. Sandboxes, snapshots and environments use
an organization's wallet, and people make organizations, invite members and
manage them, and a sandbox can be [shared after it was made](#sharing-a-sandbox-and-taking-it-back).

## What exists

| Operation | Needs | What it does |
|---|---|---|
| `GET /orgs` | `account.read` | The personal account, then each organization the person belongs to |
| `PATCH /orgs/{org}` | `account.admin` | Renames the organization (owner), or sets whether its new sandboxes start private (owner or admin) |
| `PATCH /orgs/active` | `account.admin` | Sets the wallet that a request which names none bills |
| `GET /limits` | `account.read` | The limits of the wallet a create would bill |
| `GET /me` | `account.read` | The account: `id`, `login` and `displayName` (its name) |

The wire format is in `api/bbraft-v1.yaml`. Making organizations and managing
members are [extensions](#members-and-invites) under `/api/bbraft`, described
in `api/bbraft-ext.yaml`.

## Words

| Word | Means |
|---|---|
| person | an account that keys belong to |
| organization | an account with members; its id is `team_` and the account's uuid |
| member | a person in an organization, with a role: `owner`, `admin` or `member` |
| wallet | the account a request counts against: the person's own, or one of their organizations |
| active wallet | the wallet a request that names none bills; personal until the person sets it |

## Naming an organization

Wherever a request names an organization (`org`, `teamId`, the header, the path
of `PATCH /orgs/{org}`, the body of `PATCH /orgs/active`) the value is one of:

| Value | Means |
|---|---|
| `team_<uuid>` | that organization |
| a name | the organization of that name among those you belong to; case does not matter |
| `personal` | your own account (so is your own account id) |

The name of an organization is not unique across the install: two people may
each have one called `acme`, and one person may belong to two. A name that two
of **your** organizations share (in any case) is `409 ambiguous_org`: use the id.
An organization you do not belong to and one that does not exist are the same
answer, `403 not_org_member`, so that a name tells nothing about other people.

A name is trimmed and has at most 80 characters. It is never empty, `personal`
(in any case) or the form of an organization id. Renaming an organization makes
the old name stop resolving at once; its id never changes. An organization
called `active` is named by its id in the path of `PATCH /orgs/{org}`, because
the literal path `/orgs/active` wins.

## Picking the wallet

A request that creates something names its wallet, or the server picks one. The
order is:

1. the `org` member of a create's body (`teamId` is its older name; `org` wins);
2. the `org` query parameter (`teamId` is its older name and in a query it
   **wins**);
3. the org header, `X-Bbraft-Org`, and then the names in `-api.org-header-aliases`
   (empty by default; a comma list of header names that work like it);
4. the organization an [organization key](api-keys.md#organization-keys) is bound to;
5. the person's active wallet (`PATCH /orgs/active`);
6. the person's own account.

The first source that names something decides. `personal` in a source above the
active wallet therefore overrides an active organization. When both the query
and the header name a wallet the query wins.

The errors:

| Status | Code | When |
|---|---|---|
| 403 | `not_org_member` | No organization with that id or name among yours |
| 409 | `ambiguous_org` | Two of your organizations share that name |
| 403 | `org_suspended` | The organization is suspended |
| 403 | `api_key_org_mismatch` | An organization key names another wallet than its own: another organization, or `personal` |

These routes pick a wallet this way:

- `GET /limits`;
- `POST /sandboxes` (in the body) and `GET /sandboxes`;
- `GET /snapshots` and `GET /agents/activity`;
- the saved snapshots by name, with their share codes, and their older
  `/named-snapshots` spelling;
- the two reads of a deletion operation.

A route about one sandbox, or one snapshot by its id, needs no wallet: the
sandbox has one, and a fork stays in its source's. The environment routes take
only the `org` query parameter or an organization key, never the header,
`teamId` or the active wallet: [Environments of an
organization](#environments-of-an-organization).

## Members and invites

| Operation | CLI (`bbraft org …`) | Who | What it does |
|---|---|---|---|
| `POST /api/bbraft/orgs` `{name}` | `create NAME` | anyone | makes an organization; you are its owner |
| `DELETE /api/bbraft/orgs/{org}` | `delete ORG` | owner | deletes an [empty](#deleting-an-organization) organization |
| `POST /api/bbraft/orgs/{org}/transfer` `{member}` | `transfer ORG MEMBER` | owner | makes a member the owner; you become an admin |
| `GET /api/bbraft/orgs/{org}/members` | `members ORG` | any member | lists members, their roles and caps |
| `PATCH /api/bbraft/orgs/{org}/members/{member}` `{role, maxActiveSandboxes}` | `set-member ORG MEMBER` | owner, admin | changes a role or a cap |
| `DELETE /api/bbraft/orgs/{org}/members/{member}` | `remove ORG MEMBER` | owner, admin, or yourself | removes a member, or leaves |
| `POST /api/bbraft/orgs/{org}/invites` `{role}` | `invite ORG` | owner, admin | makes an invite code |
| `GET /api/bbraft/orgs/{org}/invites` | `invites ORG` | owner, admin | lists unused invites |
| `DELETE /api/bbraft/orgs/{org}/invites/{inviteId}` | `revoke-invite ORG ID` | owner, admin | revokes an unused invite |
| `POST /api/bbraft/invites/accept` `{code}` | `accept CODE` | anyone | joins the organization |
| `POST /api/bbraft/orgs/{org}/sandboxes/{sandboxId}/reassign` `{member}` | `reassign ORG SANDBOX MEMBER` | owner, admin | hands the sandbox of someone who left to a member |
| `GET /api/bbraft/orgs/{org}/saved-snapshots` | `snapshots ORG` | owner, admin | lists saved snapshots of people who left |
| `DELETE /api/bbraft/orgs/{org}/saved-snapshots/{name}` | `delete-snapshot ORG NAME` | owner, admin | deletes one of them |
| `GET /api/bbraft/orgs/{org}/usage?since&until` | — | members | [machine time by member](#machine-time-by-member) |

`{org}` is an organization's id or name and `{member}` a member's account id or
name. These operations take `account.admin` (listing members and reading usage
take `account.read`), refuse organization keys, and the ones that change
something, and the usage read, refuse a key limited to some sandboxes or
environments.

**Roles.** There is exactly one owner. An invite gives `admin` or `member`, and
so does a change of role: ownership moves only by transfer. Owners and admins
manage members and invites, but only the owner changes the owner, and the owner
can neither leave nor change their own role.

**Invites.** The code (`bbi_…`) is shown once and the server keeps only its
SHA-256. It works once, for 7 days. A code that is unknown, expired, used or
revoked gets one answer, so that it tells nothing. Accepting an invite to an
organization you are already in is refused and leaves the code unused. An
organization key and a suspended account cannot accept. Removing a member, or
making an admin a plain member, also revokes the invites they made.

**Removing or leaving.** In the same step the person's organization keys are
revoked, share codes of their saved snapshots in the organization stop working,
their next request is refused and their open streams end within 15 seconds.
Their desktop and browser-view links stop working and their open views close
within 10 seconds, and the URLs of every private hosted port of the
organization's sandboxes are replaced: the members who stay read the new ones
from `GET /sandboxes/{sandboxId}/ports` ([Hosted ports](edge.md#private-and-public-access)).
The [SSH keys they added](#ssh-keys-follow-access) to its sandboxes are removed.
Their sandboxes and saved snapshots stay with the organization. A suspended
organization refuses every change of its members except this: a member can still
leave it.

**What a former member left.** Owners and admins can delete a former member's
sandbox (`DELETE /sandboxes/{id}`), and only delete it: it stays private to
everyone on every other route that was the creator's alone. Their saved
snapshots can be listed and deleted, not deployed or shared.

**Reassign.** Only the sandbox of someone who left can be handed over: while its
creator is a member it stays theirs (`creator_is_member`), with its command
history and conversations. Only who created the sandbox changes: its data, state
and wallet stay. The new creator's cap applies if the sandbox is active. A
sandbox that holds its creator's logins (`sandbox_holds_logins`) or has a memory
snapshot (`sandbox_holds_memory`) is refused, so that neither passes to someone
else.

### Machine time by member

`GET /api/bbraft/orgs/{org}/usage` adds up the [machine time](api.md#machine-time)
of the organization's sandboxes, deleted ones included, by the person who was
each sandbox's creator while it ran: after a reassignment the time before stays
with whoever had it. The window runs from the start of this month (UTC) to now;
`since` and `until` change it. Each entry is `{id, name, former, seconds,
dollars}`.

An owner or an admin reads every member, those without time too, then everyone
who left and has time in the window. A `since` older than the
[retention of machine time](api.md#machine-time) is raised as it is for one
sandbox. Of a former member the answer holds the
account id and the figures, with `name` null. A plain member reads only their own
entry. Anyone else gets `403 not_org_member`.

### Deleting an organization

The organization must have no sandbox that is not deleted and no saved snapshot
(`409 org_not_empty`). Its memberships, invites, organization keys, share codes,
environments and their versions go with it, and nothing can be created in it
afterwards. The records of its deleted sandboxes and deletion operations are
kept, reachable by nobody.

### Errors of these operations

| Status | Code | When |
|---|---|---|
| 400 | `invalid_role` | a role that is not `admin` or `member` |
| 403 | `forbidden` | your role does not allow it |
| 404 | `invite_invalid` | the invite code does not work |
| 409 | `already_member` | you accept an invite to an organization you are in |
| 409 | `owner_cannot_leave` | the owner leaves or changes their own role |
| 409 | `org_not_empty` | deleting an organization that still has sandboxes or saved snapshots |
| 409 | `creator_is_member` | reassigning a sandbox whose creator has not left |
| 409 | `sandbox_holds_logins` | reassigning a sandbox that holds its creator's logins |
| 409 | `sandbox_holds_memory` | reassigning a sandbox that has a memory snapshot |
| 429 | `member_limit_reached` | reassigning an active sandbox to a member at their cap |

## Who may do what with a sandbox

A personal sandbox is its owner's alone. Every member sees the sandboxes of the
organization, and `access` in the answer says what the caller may do:

| `access` | Who | May |
|---|---|---|
| `owner` | the member who created it | everything |
| `use` | every other member, while it is `shared` | see it, stop it, resume and recover it, run commands, read and write files, use SSH, the desktop and ports, prompt its agent |
| `view` | every other member, while it is `private` | see it and its AI usage, and stop it |

The refusals:

| Status | Code | When |
|---|---|---|
| 404 | `not_found` | The caller is not in the sandbox's organization, or the route shows what only the creator sees |
| 403 | `sandbox_private` | A `view` caller on a route that needs `use` |
| 403 | `owner_only` | Another member on what only the creator does: share, unshare, rename, change the auto-stop, fork, delete, erase the memory snapshot, save a snapshot, delete snapshots, block AI access |

**Visibility.** A new sandbox takes the `visibility` of the create, else the
organization's default (`newSandboxesPrivate`). `shared` in a personal wallet is
`400 not_org_sandbox`. A sandbox that may hold its creator's own credentials
(`holdsCreatorLogins`) is `private` to the others whatever was asked. A fork of
a private sandbox is private.

**Stopping.** A member may stop any sandbox of the organization, except:

- a stop that deletes data is the creator's or the organization owner's: `force`,
  any stop of a sandbox with snapshots off, and any stop while the creator has
  zero data retention on;
- a sandbox its creator made private is stopped by the creator, an owner or an
  admin.

**Only the creator sees** a sandbox's snapshots, saved snapshots, deletion
operations, events, event stream, conversations and the output of its setup
(`setupError`, `GET .../setup`), also while the sandbox is shared. In a shared
sandbox a teammate can send a prompt and read that prompt's status, but not the
conversation.

**Command history.** With `use`, a teammate reads the commands, their output and
their status, except the **private** ones: those recorded while only the creator
could use the sandbox, and those that still ran when it was made private. For a
teammate a private command is not in any list, and naming it is `404`. That does
not change when the sandbox is shared later.

**Saved snapshots** belong to the organization's wallet and to the member who
saved them. Their names are unique per wallet, so saving under a teammate's name
is `409 name_taken`. A create `from` a name works only for the member who saved
it. To let others deploy it, give them a share code.

**Idempotency keys** are per member: two members who send the same key each get
their own sandbox.

**Machine time** of an organization's sandbox is the organization's:
`include=cost` and `include=deletedCost` on the list in its wallet cover every
member's sandboxes, and every member who can see a sandbox can read
`GET /sandboxes/{sandboxId}/usage` ([Machine time](api.md#machine-time)).

### Sharing a sandbox and taking it back

| Request | Answer |
|---|---|
| `POST /api/v1/sandboxes/{sandboxId}/share` | `sandbox.shared` with the `sandbox`, `restartRequired` and a `message` |
| `POST /api/bbraft/sandboxes/{sandboxId}/share` with `{"wipe": true}` | the same, and the next start [wipes logins](#wiping-logins-that-you-typed-in) |
| `POST /api/v1/sandboxes/{sandboxId}/unshare` | `sandbox.unshared` with the `sandbox` and a `message` |

On the command line they are `bbraft share ID`, `bbraft share ID --wipe` and
`bbraft unshare ID`. Only the sandbox's creator may do any of them. All may be
repeated. On a personal sandbox they are `400 not_org_sandbox`.

**Sharing a sandbox without your logins** takes effect at once, and wipes
nothing. The server only knows of the logins that it delivered itself: an
environment, the sandbox's own `env`, git credentials. If you signed in to
something by hand, the others can read that login. The answer's `message` warns
of this.

**Sharing one that holds them** (`holdsCreatorLogins`) needs a restart:

1. The share takes the sandbox's environment and its own `env` away for good: it
   is `noEnv` from then on. Files you wrote yourself stay.
2. Until its next start the sandbox has `wipePendingUntilRestart`, and the others
   can only view and stop it. Its `visibility` reads `private` until that start,
   in the share's answer too. While it runs, the answer says
   `restartRequired: true`.
3. Once it is stopped, you **or a teammate** can resume it. Before anybody gets
   in, that start removes the logins it finds in the usual places of
   `/home/user`: git credentials, the GitHub CLI's login, `.netrc`, SSH private
   keys (`.ssh/id_*`), AWS and Google Cloud credentials, tokens in `.npmrc`,
   logins in `.docker/config.json`, credential sections of the git
   configuration, and the secret files of the environment. It also signs you out
   of the Azure CLI, Codex, Claude Code, the Gemini CLI, OpenCode, pi and Prime
   Agent. Their settings stay.
4. Then every member can use it.

**OpenCode's sessions are lost.** OpenCode keeps its logins and its sessions in
one database, `~/.local/share/opencode/opencode.db`, and the wipe removes it
whole. Export the sessions you want to keep before you share.

**It cannot find a login that you put anywhere else**: in a script, in a
project's `.env`, in a shell history or a database. Look before you share. It does
not find these either:

- a key that you wrote into a tool's settings, for example in
  `~/.claude/settings.json`, `~/.codex/config.toml`, `~/.gemini/.env` or
  `~/.config/opencode/`;
- the login of a tool that you told to keep its files elsewhere, with a variable
  such as `CODEX_HOME`, `CLAUDE_CONFIG_DIR` or `XDG_DATA_HOME`;
- the logins of Kimi Code and Mistral Vibe, and those in a desktop keyring.

A start that cannot prove the wipe does not open the sandbox: it is stopped, its
disk is kept, and the reason is `logins_not_wiped`. This is what happens when the
node or the guest agent in the sandbox is too old to do it. The way out is to
make the sandbox private again: it then starts for you. With an old guest agent
the refused start may have removed some of the logins already (git credentials,
the GitHub CLI's login, `.ssh/id_*`); the others are still on its disk.

A sandbox made from a snapshot that is older than the wipe has the logins again.
It is marked and wiped in the same way before anybody else gets in.

#### Wiping logins that you typed in

Share with the wipe option (`bbraft share ID --wipe`) when you signed in to
something by hand. The sandbox's next start then wipes the usual places listed
above, although the server delivered nothing. It works on a sandbox that is still
private and on one that is shared already:

- A running sandbox answers `restartRequired: true`: stop it and resume it. A
  stopped one has `wipePendingUntilRestart`, and its next start does it.
- **Until that start only you can use the sandbox.** If it was shared already, the
  other members lose the use of it at once and their SSH keys are removed. They
  add their keys again afterwards.
- **The wipe does not ask whose login it is.** It also takes the ones that other
  members typed in.
- An environment that passes no logins stays, and is applied after the wipe. It
  goes too if you unshare the sandbox and share it again before that start.

**What somebody has read already is theirs.** If the sandbox was shared while your
login was in it, also replace the login where it came from.

#### Making it private again

**Unsharing** makes the sandbox yours alone for every new request, and removes the
others' SSH keys. What a teammate streams then, their own command or the output of
a detached one, ends within 15 seconds with a `sandbox_private` error; their
streamed command ends with it, a detached one keeps running. Their desktop and
browser views close within 10 seconds, and the URLs of the sandbox's private hosted
ports are replaced, so the ones they kept stop working: yours come back from `GET
/sandboxes/{sandboxId}/ports`. A share with the wipe, and a sandbox that gets its
creator's logins, do the same. An SSH session that
is already open goes on until it closes or the sandbox stops: restart the sandbox
to end it. The environment that a share took away does not come back.

**Memory.** Sharing and unsharing erase the sandbox's
[memory snapshot](memory-snapshots.md#what-erases-a-snapshot). In a shared
sandbox only the person who suspended it resumes it from memory: for anybody else
the resume boots the disk, and the memory is erased.

### SSH keys follow access

The server records who added which key. When a person loses the use of a sandbox
(they leave or are removed, their account is suspended, the sandbox is made
private), their keys go:

- **running**: at once, by a job that is repeated until it worked;
- **stopped**: at its next start, before anybody can connect.

A key that somebody who may still use the sandbox also added stays. Being invited
back, or a lifted suspension, does not put a removed key back: add it again.

**When the guest cannot remove one key** (an older node or guest agent, or a
`~/.ssh` that is a symbolic link), the whole `~/.ssh/authorized_keys` is removed,
with everybody's keys: those who may use the sandbox add theirs again. When that
fails too, the sandbox is stopped with its disk kept, and does not start while
the key is due. The reason is `ssh_keys_not_removed`.

What this does **not** end:

- **An SSH session that is already open.** It lasts until it closes or the sandbox
  stops. After removing somebody, an owner who wants them out now stops or
  restarts the sandboxes they could use.
- **Access that somebody made for themselves.** Whoever can use a sandbox can run
  anything in it, so they can leave a key, a process or a tunnel that the server
  does not know of. This is part of sharing a machine. Move the work to a new
  sandbox if you no longer trust somebody who used the old one.
- **Keys added before the server recorded them** (before migration 00075).

### A suspended organization

Its API requests are refused, its hosted ports answer nothing and its raw ports
are taken back from the nodes. Raw ports come back when the suspension is lifted;
a node that does not answer is asked again until it does. SSH keys stay, but
**SSH into its sandboxes is closed**, open sessions included, and opened again
when the suspension is lifted. On a node too old to close it, SSH stays open. See
[Suspension](accounts.md#install-admins).

## Environments of an organization

An organization has its own [environments](environments.md#environments-of-an-organization),
which its owner and admins write and its members use. An environment can be
restricted to the owner, the admins and listed members. Git credentials,
repositories and AI credential profiles belong to people only for now, so an
organization's environment passes variables and secret files and nothing else.
The role of who writes one is read again inside the write, so a change of an
environment never lands after its writer lost the role.

**A change of the list, or a member leaving, does not touch running sandboxes.**
An upgrade or a push after it skips a sandbox whose creator may no longer use
the environment, so the sandbox keeps its old values until it is stopped.

### Which environment a name means

In the organization's wallet the environment of a create is the first of:

1. your own environment of that name;
2. the organization's environment of that name: `403 environment_forbidden` when
   its list leaves you out;
3. otherwise `400 unknown_environment`.

A create that names none gets the organization's default. `base` is a name like
any other: named in a request, it means your own `base`; left out, the default of
the organization.

- **An organization key never means a personal environment.** It gets the
  organization's of that name, or `400 unknown_environment`.
- A key limited to some environments is judged by the environment that was found.
  When that is your own and the key does not have it, the request is refused: it
  does not fall back to the organization's of the same name.
- **A resume that names no environment keeps the one the sandbox has**, whoever
  asks. Your own environments are names for you only, on the sandboxes you
  created: a teammate who resumes or recovers your sandbox and names one gets the
  organization's of that name, or `400 unknown_environment`.

### Your own environment in an organization's sandbox

The sandbox gets what that environment passes: your variables and secret files,
your repositories and git access, your AI keys. Nobody else can read them:

- **The sandbox is marked `holdsCreatorLogins`, and so is `private`, from its
  create.** The mark follows what the environment is set to pass, not what you
  have at that moment: one that passes git or AI credentials marks the sandbox
  even if you add the first credential weeks later. A new environment passes
  everything, so expect most sandboxes that you start from your own environments
  to be private. An environment that passes no secrets, git or AI credentials
  leaves the sandbox shareable, and then your credentials never reach it.
- An upgrade or a push of your environment, and a changed AI key, reach the
  sandboxes **you** created in the organization, and nobody else's. An upgrade to
  a version that passes your logins marks a shared sandbox: teammates lose it
  then, but a process that one of them left running in it stays.
- Those updates count in the organization's allowance of queued and running
  [upgrade jobs](environments.md#upgrading-sandboxes-and-pushing-secrets), not in
  yours.
- **When you leave the organization**, your git credentials, AI keys and their
  placeholders stop working for those sandboxes, and upgrades of your environment
  skip them. What a running sandbox already holds stays in it until it stops. One
  that holds none of your logins can be handed to a member, and is then left
  without an environment.
- AI usage through your keys counts as yours, and the sandbox still shows it.
  Everyone who can see the sandbox reads the counts. Which key and which
  credential profile they were is shown to you and to the organization's owner
  and admins; other members read `creator` for the key.

## Whose settings apply

| Setting | In an organization's sandbox |
|---|---|
| Quota profile, active sandboxes, saved snapshots | the organization's |
| Agent defaults (`/api/bbraft/agent-settings`) | those of the person who prompts |
| [Data retention](data-retention.md#settings-of-an-account): zero data retention, snapshots off, monitoring off | those of the person who created the sandbox |
| Webhooks, telemetry | none: nothing is delivered for it, not even to its creator's own endpoints |

**Data retention follows the creator, not who uses the sandbox.** A member with
zero data retention who works in a teammate's sandbox is covered by the
teammate's setting, not by their own: if the teammate keeps data, what the
member does there is kept. Members who need zero data retention should work in
sandboxes they created.

What a member made stays the organization's when they leave, and their zero data
retention stops applying to it, whether they turned it on before or after: a
sandbox of theirs that stops later is kept, and their archived sandboxes and saved
snapshots in the organization are not deleted.

Webhook, telemetry and data retention settings of an organization itself are not
built yet.

**Member cap.** An organization can limit how many active sandboxes each member
has. A sandbox counts for its creator, also when a teammate resumes it. Over the
cap a create, a resume or a fork is `429 member_limit_reached`. Lowering a cap
stops nothing that runs.

## `GET /orgs`

```json
{
  "ok": true,
  "type": "org.list",
  "activeWalletChosen": true,
  "orgs": [
    {"id": "0199a000-0000-7000-8000-00000000a001", "name": "alice", "type": "personal", "role": "owner", "memberCount": 1, "active": false},
    {"id": "team_0199a000-0000-7000-8000-00000000b001", "name": "acme", "type": "org", "role": "admin", "memberCount": 3, "active": true}
  ]
}
```

The personal row is first and its id is the account id; its name is the
account's name. The organizations follow, by name and then id. `active` is true
for the wallet a request that names none bills. `activeWalletChosen` is false
until the person first sets the active wallet: personal by default, not by
choice. There is no `subscriptionStatus`.

**An organization key** lists only its own organization, as `active`, and
`activeWalletChosen` is `true`: the key fixes the wallet. It does not learn of
the person's other organizations or of the personal row.

## `PATCH /orgs/{org}`

The body has `name` and/or `newSandboxesPrivate` (an empty object, a `null` or an
unknown member is `400 invalid_json`). The answer holds each field the request
changed:

```json
{"ok": true, "type": "org.updated", "success": true, "name": "Acme Robotics"}
```

| Field | Who | Rules |
|---|---|---|
| `name` | the owner | trimmed; 1 to 80 characters; not `personal`; not an organization id; else `400 invalid_name` |
| `newSandboxesPrivate` | the owner or an admin | the default visibility of the organization's new sandboxes: `true` starts them private |

A member who may not make the change is `403 forbidden`; a person who does not
belong to the organization is `403 not_org_member`; a suspended organization is
`403 org_suspended`. An organization key is refused (`403 api_key_org_forbidden`), and so is a key
limited to some sandboxes or environments (`403 api_key_sandbox_forbidden`), here
and on `PATCH /orgs/active`. There is no `502`: nothing outside the server holds
the name.

## `PATCH /orgs/active`

The body is `{"org": "acme"}`, with an id, a name, `personal`, the person's own
account id or `null` (the last three mean the personal account). The member is
required. The answer names the wallet that is now active:

```json
{"ok": true, "type": "org.active_updated", "active": {"id": "team_0199a000-0000-7000-8000-00000000b001", "name": "acme", "type": "org"}}
```

Sandboxes that already exist keep the wallet they were made with. When a person
leaves an organization that was their active wallet, the active wallet goes back
to personal (a database trigger does it, wherever the membership is removed
from); `activeWalletChosen` stays as it was.

## `GET /limits`

The limits are those of the wallet a request would bill, picked as above. The
answer is the usual one, for that wallet's quota profile (an organization is an
account and has its own profile, which the operator sets in
[quota profiles](quotas.md)), and for an organization wallet it adds:

| Member | Is |
|---|---|
| `teamId` | the organization's id, `team_...` |
| `teamRole` | the caller's role in it |

The counts are the wallet's: in an organization, every member's sandboxes.

## `GET /me`

`login` and `displayName` are the account's name. The account has no email,
plan or other profile data, and none is invented.

## Organization keys

An organization key is bound to its organization: it creates, lists and forks
sandboxes there without naming it, and a sandbox anywhere else is `404` to it.
The routes of the account itself that are not opened to such keys are
`403 api_key_org_forbidden`. See
[Scoped API keys](api-keys.md#organization-keys).

## Data

Organizations and members are rows of `accounts` (`kind = 'org'`) and
`org_members`, and `org_invites` for invites. Migration 00071 adds them; 00072 adds `created_by` to sandboxes and saved snapshots
(the person who made them; `owner_id` stays the wallet), and the columns the
sharing of sandboxes will use. Every account and sandbox that exists when the
migrations run is personal, and `created_by` is its owner. Rolling 00071 back is
refused while an organization exists, and 00072's while any sandbox, snapshot or
record is organization-made or private: those facts cannot be rebuilt.
