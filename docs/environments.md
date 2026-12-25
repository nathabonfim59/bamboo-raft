# Environments

An **environment** is a named configuration an account's sandboxes start with:
variables, secret files and repositories to clone, plus flags that say what a
sandbox gets. This page describes what the server stores and the rules it
checks, [git credentials and the repository listing](#repositories-and-git-credentials),
[how a sandbox starts](#how-a-sandbox-starts) with an environment, and
[the HTTP API](#the-http-api) that reads and writes environments.

## Environments and versions

Every account has at least one environment. `base` is made the first time an
account's environments are listed (or its default is needed): every pass flag
on, `safeForThirdParties` off, no contents. One environment is the **default**:
the one a sandbox gets when its creation names none. The default cannot be
deleted, and neither can the last environment; every other one can be renamed,
made the default, and soft-deleted. Names are 1 to 64 characters of letters,
digits, dot, hyphen and underscore, and unique among the environments that are
not deleted.

An environment's configuration is kept as **versions**. A version is immutable
and numbered from 1. Changing anything in the configuration (a flag, the
variables, a file, a repository) writes a new version; the database refuses
every `UPDATE` of an existing one. Renaming an environment and making it the
default write no version. A sandbox stays on the version it started with until a
resume names an environment, so the versions of a deleted environment stay in the database
and stay readable.

A change of one variable, one secret file or one repository always writes a
version, even when nothing differs. A change of the whole configuration writes
one only when the result differs from the latest version.

A version holds:

| What | Kept as |
|---|---|
| the five flags: `safeForThirdParties`, `passGithub`, `passSecrets`, `passSandboxCredentials`, `passAgentsCredentials` | in clear |
| the variables, a dotenv text | sealed |
| the secret files: path and contents | sealed |
| the selected repositories: the repository, the base branch, the setup script and `setupBlocking` | sealed (a setup script is a secret like any other contents) |
| the sizes of the three | in clear: bytes of the text, number of files, number of repositories |

**What a sandbox gets.** `safeForThirdParties` withholds everything. Otherwise
`passSecrets` attaches the variables and the secret files, `passGithub` the
repositories and git access, and `passAgentsCredentials` the AI keys of the
environment's credential profile ([AI credentials](ai-credentials.md#what-a-sandbox-gets));
`passSandboxCredentials` is stored for a later phase. One function decides this,
`Config.Effective` in `internal/environments`; nothing else reads the flags.

## Environments of an organization

An [organization](orgs.md) has environments of its own, apart from its members'.
It gets its `base` like any account. The environment routes act on them with
`?org=` (the organization's id or name) or with an organization key, and with
nothing else: the `X-Bbraft-Org` header, `teamId` and the active wallet do not
apply there, so that a change meant for your own environments never reaches a
team's. A sandbox in the organization's wallet may use either: `environment` names
[your own environment first](orgs.md#which-environment-a-name-means), then the
organization's, and without a name it gets the organization's default. One that
uses your own and may pass your logins is
[private to your teammates](orgs.md#your-own-environment-in-an-organizations-sandbox).
`/secrets`, `GET /repos` and `POST /repos` always work on your own default
environment.

| | owner, admin | a member who may use it | a member the list leaves out |
|---|---|---|---|
| `GET /environments` | listed with its contents | listed, contents empty | not listed |
| create, change, delete, variables, files, repositories | yes | `403 forbidden` | `404 not_found` (create is `403 forbidden`) |
| upgrade their own sandboxes | yes | yes | `404 not_found` |
| start a sandbox with it | yes | yes | `403 environment_forbidden` |

**What a member reads.** `envContents`, the contents of the secret files and the
setup scripts come back as empty strings; every member of the answer and every
path is there. The sandboxes they start still get the real values, so a member
can read in a sandbox what the API does not show them: the list decides who may
use a secret, not who can find it out.

**Access lists.** `access` is `{"restricted": false, "members": []}` by default:
every member may use the environment. With `restricted: true` only the owner, the
admins and the listed members (account ids) may. Owners and admins set it with
`PUT /environments/{id}` or with the create; a given `members` replaces the list,
`restricted: false` drops it, and neither writes a version. A member who leaves
or is removed is taken off every list. The list is checked when a sandbox starts,
resumes, is forked or recovered; a create that names no environment is judged by
the default. **A change of a list does not touch running sandboxes**: they keep
what they have. From then on an upgrade or a push skips a sandbox whose creator
may no longer use the environment (off the list, or no longer a member), so it
keeps its old values until it is stopped. An upgrade already under way when the
list changes still finishes.

An organization has no git credentials, repositories or credential profiles of
its own yet, so its environments pass variables and secret files only, and
`credentialProfileId` is always `null`.

Deleting an organization deletes its environments and their versions.

## The variables: dotenv text

The variables are the text of a `.env` file, kept byte for byte as it was
written. The server reads it with these rules:

- One assignment per statement: `NAME=VALUE`. Blanks (spaces and tabs) may come
  before the name, around the equal sign and after the value. `export` followed
  by blanks may come before the name. A name matches `[A-Za-z_][A-Za-z0-9_]*`.
- Blank lines and lines that start with `#` are skipped. Lines end with LF or
  CRLF. A leading byte order mark is ignored.
- An unquoted value runs to the end of the line, or to the first blank followed
  by `#`, and is trimmed. Quotes and backslashes inside it are plain characters,
  and `A=b#c` is the value `b#c`.
- A single-quoted value is literal up to the next single quote, and may span
  lines. A double-quoted value knows `\n \r \t \" \\ \$` (any other backslash
  sequence is an error) and may span lines. Line ends inside quotes are kept as
  they are. After the closing quote only blanks and a comment may follow.
- Nothing is expanded: `$X` and `${X}` are text.
- When a name occurs twice, the last assignment wins.

A text that does not parse is refused with the line number and a fixed reason,
never a piece of the line.

Changing one variable edits the text and leaves every other byte alone:
comments, order and line ends of the other lines stay. Setting a name replaces
its last assignment (the earlier ones are removed, and a trailing comment or
`export` on that line goes) or appends a line at the end; the value is written
unquoted when it reads back the same and double-quoted otherwise. Removing a
name removes every assignment of it. Editing a text that does not parse is an
error: the server does not guess.

## Limits

The limits are those of the node, checked when the configuration is saved so
that a start cannot fail on them.

| | Limit |
|---|---|
| the dotenv text | 1 MiB |
| variables | 1024 different names; a value has no NUL byte; name plus value at most 128 KiB - 2 bytes; names and values together at most 1 MiB |
| secret files | 128; contents together at most 2 MiB; contents are UTF-8 text |
| a secret file path | relative to `/home/user`, 1 to 1024 bytes, no name in it over 255 bytes, no NUL, not `/home/user` itself, not absolute, must not leave `/home/user` by `..`; no path twice after cleaning (`a/b` and `a/./b` are the same file), and no file inside another (`a` and `a/b`, in either order: the node cannot make `a` both a file and a directory); `a` and `ab/c`, or `a/b` and `a/c`, are fine |
| repositories | 20, none twice, and no two of the same name (`acme/web` and `other/web` would both be cloned to `/home/user/web`; `web` and `Web` are two directories); a name of at most 255 bytes that begins with neither `-` nor `.`, except `.github`; a base branch that git accepts and that cannot be read as an option (no leading `-`), at most 255 bytes, `main` when none is given; a setup script of at most 64 KiB without NUL |
| an environment's name | 1 to 64 characters of `[a-zA-Z0-9._-]` |

An error names the field and the rule, for a variable also its name, and never a
value or contents.

## Repositories and git credentials

A **repository** is registered by its https URL (a/b and a/b.git, a trailing
slash, an upper case host or the port 443 are one repository; a name that still
ends in `.git` after one `.git` is cut, as in `a/b.git.git`, is refused). The URL is kept
as given, for cloning; the canonical form is the unique key. A URL with user
info, a query, a fragment, or a scheme other than https is refused: a token in a
URL ends up in logs. An environment may only select repositories of its own
account.

A **git credential** is a user name and a token for one host of one account. The
host is `host[:port]`, lower case, with `:443` dropped, because that is how
git names it. The token is sealed; listing credentials never returns it (nor
its length or first characters), and a single store method decrypts it, for the
two readers described below.

### Managing credentials and repositories

| Method and path | Does |
|---|---|
| `GET /api/bbraft/git-credentials` | list the account's credentials: id, host, user name, dates |
| `POST /api/bbraft/git-credentials` | save one: `{"host", "token"}` and optionally `"username"` (default `x-access-token`); a second one for the same host replaces the first |
| `DELETE /api/bbraft/git-credentials/{credentialId}` | delete one |
| `POST /api/bbraft/repositories` | register a repository by its https URL: `{"url"}` |
| `GET /api/v1/repos` | list the account's repositories, grouped by owner |

Every answer is `Cache-Control: no-store`. The token is 1 to 4096 printable ASCII
characters without spaces. Use a token with the **smallest rights** that do the
work (read access to the repositories a sandbox needs, nothing else): see the
warning below.

### Repository listing

`GET /api/v1/repos` returns the repositories the account knows, in groups. A
group is a GitHub owner (an organization or a user), or a host other than
github.com, named by the host. Repositories registered by URL join the group of
the same login; a login never mixes with a host of the same name. Pages are cut
by repository, so a group can continue on the next page, and `limit` is 1 to 200
(default 100). `sort` is `desc` (default) or `asc` over owner and name, `q`
filters on the name or full name (at most 200 bytes), `selected=true|false` keeps the
repositories the default environment selects or does not, and `selectedRepositories`
is always the whole selection, unpaged and unfiltered (a repository that is gone
is skipped).

The first call of an account that has a github.com credential and no stored
GitHub listing asks GitHub; after that GitHub is asked only with `sync=true`, and
at most once every **10 seconds** per credential (a replaced token is a new
credential and is not held back by the old one). An account without a github.com
credential never makes GitHub a request, `sync=true` included, and one with no
git credential at all gets `409`. A failed sync changes nothing. A failure of GitHub
is **remembered** for the credential whose token was used, so that one account
cannot make the server ask GitHub again for every call (all accounts leave from
one address): a rate limit until its `Retry-After` is over, a refused token and
an unavailable GitHub for **30 seconds**. During that time the same error is
answered from memory, with the **rest** of the wait in `Retry-After` (rounded
up, at least 1 second); a storage error of the server is not remembered. A
replaced token is a new credential and is tried at once (so every save of a
credential allows one new request, also of the same token). At most **one** sync
of an account runs at any time, and at most **8** in the server: a call that
finds no place waits, and the time it waits does not count against the 60
seconds. A call that comes after the credential was replaced does not get the
result of the old token: the old sync is cancelled and the new one runs after it
(`409 conflict` if the credential changes again and again under one call). A
`403` whose text says "rate limit" is a rate limit (GitHub's secondary one), not
a refused token. The `cursor` is at most 4096 characters. Saving, replacing and
deleting a credential writes an audit record (`audit=true`: account, credential
id, host, what happened; never the token or the user name). The sync asks for the repositories
the token can see, most recently pushed first, with these limits: 100 per page,
**50 pages, 5000 repositories** (the least recently pushed are the ones cut off),
15 seconds per request, 60 seconds in all, 4 MiB per answer; it follows no
redirect and never waits for a rate limit.

A github.com token that GitHub refuses makes the first `GET /repos` fail
(`409 git_credential_rejected`) even when repositories of other hosts are
registered; the way out is to replace or delete that credential.

Repositories that vanish or are renamed on GitHub **stay listed**: a sync adds
and updates, it never deletes. A renamed repository appears under its new name
next to the old one.

| Answer | When |
|---|---|
| `409 conflict` | the account has no git credential |
| `409 git_credential_rejected` | GitHub refused the token (revoked, expired, not enough rights) |
| `503 github_rate_limited` | GitHub's rate limit; `Retry-After` and `details.retryAfterSeconds` say when |
| `502 github_unavailable` | GitHub unreachable, too slow, an error, or an answer past the limits |

### Git inside a sandbox

A sandbox whose environment passes git access (`passGithub`, and not "safe for
third parties", and not `noEnv`) can ask the server for the token of the host
it is cloning from. The VM's git helper calls
`POST /api/bbraft/sandboxes/self/git-credential` with
`{"protocol":"https","host":"github.com","path":"owner/repo.git"}` and gets
`{"ok":true,"type":"git_credential","username":"...","password":"..."}`. The
route is reachable only through the calls a sandbox makes about itself (not with
an API key, not from outside), and the host is compared exactly after the same
normalization as the stored one: `GitHub.com` and `github.com:443` are the same
host, `github.com:444`, a trailing dot, user info or spaces are not.

**Giving is pinned, taking away acts at once.** The token is handed out only when the
version the sandbox is pinned to passes git, the latest version of the same
environment passes it too, and that environment is not deleted. So an owner who turns
`passGithub` off, turns "safe for third parties" on or deletes the environment ends
git access for the sandboxes that already run, with their next call and without a
restart; turning it on again gives it back to them. A sandbox pinned to a version
without git gets none from a later version until a resume names the environment.

**What this means.** Any code that runs in that sandbox can make the same call
and use the token outside git (push to every repository the token reaches).
Save a token with the smallest rights, give git access only to environments that
need it, and use `noEnv` or "safe for third parties" for sandboxes that run code
you do not trust: both withhold the token. Two things the server cannot do:

- **A token that was handed out is out.** Only its host can revoke it; taking git
  access away stops the next call, not a copy that the sandbox kept.
- **The repositories an environment selects do not limit the token.** It reaches
  every repository its host lets it reach.

Every refusal is the same `404 not found`, whatever the reason (another
protocol or host, no environment, a deleted one, git withheld, not a guest call, a
credential that was deleted), so the route does not tell what an account holds. A sandbox
may call at most **5 times a second with a burst of 100**; past that the answer
is `429 rate_limited` with `error.details.retryAfterSeconds` (1) in the body; a call
from a sandbox gets no headers. Refused calls count too. git asks
once or twice per remote, and a module download or submodules ask dozens of times
at once, hence the burst. Each credential handed out is logged (sandbox, host,
credential id, never the token).

## How a sandbox starts

Every start of a VM (a create, a fork, a resume on the same or another node, the
restart of a VM that its node had fenced) goes through the same steps, so that
nobody is in the sandbox before its environment is:

1. The VM boots with its SSH ingress **held** and without any variable: what a
   node is told at the boot it keeps on its disk. [Raw ports](api.md#raw-ports) are
   not part of the hold; none is open at that moment, because a stop ends them and
   the server publishes them again only after step 3.
2. The server sends the environment to the guest's memory: variables, secret
   files and whether git may ask for a token. If the disk needs a
   [scrub](#the-scrub), the same call does it first. The state is then
   `provisioned`.
3. The environment's repositories that are not on the disk yet are cloned
   (state `cloning`, only when there is one to clone), and the environment is
   sent again with the secret files that belong inside them. See
   [Repositories, files and setup scripts](#repositories-files-and-setup-scripts).
4. The `files` of the create are written, on its first start only.
5. The ingress opens, and the sandbox becomes `ready`. The setup scripts run
   after that, in the background.

`provisioned` and `cloning` are states of their own between `provisioning` and
`ready`; a client waits through them as it does through `provisioning`. The
`previousState` of the event and the webhook `sandbox.ready` is therefore
`provisioned` or `cloning`, and `provisioning` only when a server of an older
build finished the start.

A create without `environment` takes the account's default, at its latest
version. A resume keeps the version the sandbox has, unless it names an
environment: then it takes the latest version of that one, also when it is the
same environment. A fork inherits the version. A sandbox made from a share code
gets the default environment of the account that makes it, and nothing of the
sharer's, not its per-sandbox `env` either: see
[below](#a-disk-from-another-account) what that means. A sandbox from before
environments existed has none, and gets one when a resume names it.

**`noEnv` is one-way.** Such a sandbox gets no variable and no file of an
environment and no git token, and neither do its forks and the sandboxes made from its saved copies. The
per-sandbox `env` it had is dropped when it enters `noEnv`; one passed with that
request or later is kept. A later `environment` changes nothing: the name is
checked and `noEnv` wins. The database refuses the way back too.

**Precedence of variables**, the last one wins: the guest image's own, the
environment's, the per-sandbox `env` of the create, resume or fork, the `env` of
one command. The middle two together must fit the node's [limits](#limits): a
request that would pass them is `400 invalid_env`.

### A disk from another account

A sandbox made from another account's share code runs **their disk with your
environment**. When the create names none, that is your default environment: its
variables, its secret files and its git access are in the sandbox, next to whatever
the other account left on the disk. A program planted there (in a shell profile, a
service, a replaced `git`) can read all of them and send them away. The
[scrub](#the-scrub) does not help here: it protects the other account's secrets from
you, not yours from the disk.

So for a code from somebody you do not trust with those secrets, choose one of these
in the create:

- `noEnv: true`: the sandbox gets nothing of an environment, now or later;
- `environment` with one that has `safeForThirdParties` on: nothing is passed, and a
  resume can name another environment later, when you know what is on the disk.

The CLI prints a warning on standard error when a command creates from a share code
without either.

### When it does not work

| What happens | Result |
|---|---|
| the node or the guest does not answer | the step is repeated, by the same job and by its next deliveries |
| the node answers three times that it cannot apply the environment | a first start ends in `error` and its VM is deleted; a resume, and a running sandbox that needed it again, ends `archived` and keeps its disk. The reason is `environment_failed`, or `scrub_failed` when a scrub was part of the call |
| the logins of the creator of a [shared sandbox](orgs.md#sharing-a-sandbox-and-taking-it-back) are not proved wiped, or an SSH key of [someone who may not use it any more](orgs.md#ssh-keys-follow-access) cannot be removed | the start ends as above and does not open the sandbox. The reason is `logins_not_wiped` or `ssh_keys_not_removed` |
| a secret file cannot be put at its path, for example because a file of the user's is there | the start goes on without that file; the user's file stays |
| a secret file cannot be written because the file system at its path is read-only, full or failing (`not_writable`) | the start goes on without that file; the variables and the other files are there. Make room or mount the path writable, then stop and resume the sandbox: every start tries again |
| the node has no environment feature (an older `bbraft-node`) | it only takes sandboxes that need nothing of it: no variable or file from an environment, no git credential to pass, no scrub. The others go to another node; with none, a create or fork answers `503 out_of_capacity` and a resume `503 no_ready_machine` |

Which secret files a start left out and why is in
[`GET /api/bbraft/sandboxes/{id}/setup`](#reading-the-setup-of-a-sandbox).

The need for the feature is asked before a node is chosen, and the environment's
version is fixed when the request is accepted. An edit of the environment between
the two can send a sandbox to a node that cannot do it: that start ends with the
reason `environment_unsupported`, and nothing leaks. So does the first start of a
copy of another account's disk that a server from before environments accepted,
when its node cannot scrub.

### When the VM loses its memory

The environment lives in the guest's memory and ends with it. That is on purpose:
the guest keeps the variables and the contents of the secret files in a tmpfs that
is never swapped, and only links to them on its disk, so a snapshot of the disk (all
there is today) holds none of them. A **memory snapshot** would hold them, on disk and in every fork made from
it: memory snapshots are not built (Phase 5), and the design must solve that
before it builds them.

- **Reset** (`recover`): the ingress of a reset VM is not held again. The
  environment follows within seconds, and a login in that moment does not have
  the variables yet. Nothing is waiting for a scrub then, so a login finds nothing
  it should not.
- **A guest that reboots itself** (`sudo reboot`), or a VM whose server died in the
  middle of a start: each round of VM reconciliation (every
  `-lifecycle.reaper-seconds`, 60 by default) compares what the node reports with
  what the server sent last, and applies the environment again. Until then the
  sandbox runs without it. An unreachable node never stops a sandbox for this; the
  round after it is back does the repair.
- **A node that gets the feature** by an upgrade while sandboxes run on it: the same
  round gives them their environment. It does not stop them and does not scrub.

Right before the server opens an ingress it checks that the start is still the
sandbox's newest and that no stop was accepted. A stop and a new start that both
fall between that check and the arrival at the node could have their hold ended by
the older call; the call is given up after **5 seconds**, which bounds that gap.

### The scrub

A disk can hold what another environment left: the links of its secret files, and
credentials that programs wrote. A scrub removes, under `/home/user`:

- `.git-credentials`, `.config/gh/hosts.yml` and every `.ssh/id_*`
  (`authorized_keys` stays);
- the path of every secret file of the environment versions the disk was used with.

**It removes them whoever wrote them, the user's own included.** So it only runs
when it has a reason:

- the disk is a copy of another account's (a share code);
- the disk was used with another environment than the one the sandbox gets now;
- the disk was used with secrets, and the environment's latest version, which the
  sandbox gets now, is "safe for third parties";
- the sandbox becomes `noEnv`.

A resume or a fork in the same environment, a newer version of it included, removes
nothing. Neither does a disk of the same account from before environments existed.
A copy of another account's disk that was already in use then is left alone too:
its owner has worked in it.

**What a scrub does not do:**

- It deletes files, not disk blocks. Somebody with root in the sandbox can read
  **old blocks of the disk**, and find there what was once written and deleted.
  Secret files are never written to the disk by the server, but a program may have
  copied one.
- It knows the paths above and no other. A token in a shell history, in `.netrc` or
  in a build directory stays. To hand out a disk, make it from a sandbox that never
  had the secrets.
- It removes no directories. One that was made for a secret file can stay behind,
  empty, and its name can be seen in a copy made through a share code.

### Sandboxes with an old guest image

A sandbox keeps the guest agent of the image it was made from. One that is too old to
hold an environment works with limits:

- The server sends the variables with every command, stream and detached process.
  **SSH logins and the desktop do not get them.** A command that is sent in the moment
  of a stop and a resume in another environment can still carry the variables from
  before.
- **Secret files are not supported**; none is written.
- A scrub runs as a command in the guest while the ingress is held, and the start
  fails with `scrub_failed` if something could not be removed.

A new sandbox has the current guest.

## Repositories, files and setup scripts

A start does three things of its own with what the environment and the create give
it, each once and with a durable mark of its own, so that a crash of the server
repeats nothing that is done and skips nothing that is not:

| what | when | where | if it fails |
|---|---|---|---|
| the environment's **repositories** | every start, before anyone gets in, for each one whose directory is not there | `/home/user/<name>` | the start goes on; the clone has a reason |
| the create's **`files`** | the first start, before anyone gets in | their paths | the rest is not written, `setupStatus: failed`, and the `setupScript` does not run; the sandbox becomes `ready` anyway |
| the repositories' **setup scripts** | every start, after `ready`, in the order of the environment, each in its repository's directory | `/home/user/<name>` | the next one runs |
| the create's **`setupScript`** | once per sandbox, after the repositories' scripts | `/home/user` | `setupStatus: failed` |

A repair of the environment, a reset (`recover`), a node that ends its fence and a
guest that reboots itself run none of them again: they are not a start. A fork and a
sandbox made from a share code do not inherit the create's `files` and
`setupScript`.

### Clones

`git clone` runs as `user` in the sandbox, of the base branch of the selection, one
repository after the other: at most 10 minutes each and 15 minutes for all of a
start together. The token of the account's git credential for the host reaches git
through the [credential helper](#git-inside-a-sandbox), as for any git call in the
sandbox. A clone goes into a temporary directory beside its target and is renamed
when it is complete, so `/home/user/web` is either a whole clone or not there.

A directory that is there already is left as it is: `present` when it is a clone (of
an earlier start, or the user's own), `failed` with `exists` when it is something
else. A clone that fails has one of these reasons: `auth`, `not_found`,
`branch_not_found`, `timeout`, `network`, `disk_full`, `exists`, `invalid_name` or
`unknown`. **git's own output is never stored or shown**: it can hold a URL with
credentials. To see what git says, run the same clone by hand in the sandbox:

```sh
git clone --branch main https://git.example.com/acme/web /home/user/web
```

### Secret files inside a repository

A secret file whose path is inside a repository's directory (`web/.env`) waits for
the repository:

- While the repository is not there, the file is **left out** (`not_cloned`): writing
  it would make the directory, and the clone would then find a directory that is
  not a clone. The start that clones it writes the file. An
  [upgrade](#upgrading-sandboxes-and-pushing-secrets) to a version with a new
  repository leaves its files out the same way; the next start clones it and writes
  them.
- **A file the repository already has wins** over a secret file of the same path:
  the secret file is not written (`exists`), and the repository's file stays.
- **A directory on the way that is a link** leaves the file out
  (`linked_directory`): a repository can bring a link that would lead the file
  somewhere else.

### Setup scripts

A script runs with `bash -lc` as `user`, with the sandbox's variables, in the
background after `ready`. One script of a sandbox runs at a time; no job and no
worker waits for it, so a sandbox that is ready is ready, also while its scripts
run. The script's text reaches the guest in the call's environment and leaves it
before it runs; the command that the history shows is `setup script of acme/web` or
`setup script`, never the script. `set -e` is on: the first command that fails
ends the script.

- **Once.** A script that has begun is never begun again, also when the server dies
  at any moment of its start. A repository's script runs again at the next start,
  the `setupScript` of the create never.
- **Limit.** A script that runs longer than `-lifecycle.setup-timeout-seconds`
  (default 3600, at most 7200; see [server.md](server.md)) is killed: `failed`,
  `timed_out`.
- **Interrupted.** A stop, a delete, a TTL or the loss of the node while a script
  runs ends it with the VM: `failed`, `interrupted`. It is not begun again in that
  boot.
- **Too large.** A script that does not fit in one call together with the sandbox's
  variables (the node takes 128 KiB per variable and 1 MiB in all) fails before
  anything is started: `too_large`.
- **The version of the start.** An upgrade while the scripts run does not change
  them: a start runs the scripts of the version it began with.
- **The error.** `setupError` and a repository script's `error` are the exit code
  and the end of stderr: at most 2 KiB of valid UTF-8, without the values of the
  sandbox's variables (of 8 bytes and more), GitHub tokens, the user part of URLs and
  the lines in which bash quotes the script. **A sandbox with monitoring off keeps
  nothing of an output**: its scripts have no record in the command history and no
  error text, only the status, the reason and the exit code.
- **Where to watch it.** With monitoring on, a script is in the
  [command history](api.md#command-history) (`GET /sandboxes/{id}/command-history`,
  mode `process`) with its logs. It is not a detached command: the routes of
  [process ids](api.md#process-ids) and the [process list](api.md#process-list) do
  not show it.

### When the attempts run out

A start that fails three times ends as any start does (see
[When it does not work](#when-it-does-not-work)): a first start in `error`, its VM
deleted; a resume `archived` with its disk. The marks of the clones and the files of
a disk that goes are taken back before it goes, so the next start of a new disk
does them again. The create's `files` and `setupScript` of a sandbox that was never
ready stay for its next start; those of a sandbox that was ready are kept or used.

### Reading the setup of a sandbox

`setupStatus` and `setupError` of the v1 sandbox are about the create's `files` and
`setupScript` only: `pending`, `running`, `done`, `failed`, or null when the create
gave neither. Everything of the latest start is in the extension
`GET /api/bbraft/sandboxes/{id}/setup` ([api/bbraft-ext.yaml](../api/bbraft-ext.yaml)):

```json
{"ok": true, "type": "sandbox.setup", "sandboxId": "bx_2k7m9p4q", "step": "done",
 "setupStatus": "done", "setupError": null,
 "secretFiles": [{"path": "api/.env", "reason": "not_cloned"}],
 "repositories": [
   {"repositoryId": "...", "fullName": "acme/web", "directory": "/home/user/web",
    "clone": {"status": "cloned", "reason": null},
    "script": {"status": "done", "exitCode": 0, "commandId": "cmd_4k8m2p9q7r3s", "reason": null, "error": null}},
   {"repositoryId": "...", "fullName": "acme/api", "directory": "/home/user/api",
    "clone": {"status": "failed", "reason": "auth"}, "script": null}]}
```

A reason that this build does not know shows as `unknown`.

## Upgrading sandboxes and pushing secrets

A sandbox keeps the version of its environment that it was pinned to when it was
made or last started, also when the environment has a newer one. Two things move
it without a restart.

**`POST /environments/{id}/upgrade`** moves the caller's sandboxes of that
environment (of an [organization's](#environments-of-an-organization), those they
created; of your own, also those you created in an organization you are a member
of) that are on an older version to its **latest version, read when the
request is accepted** (an edit made meanwhile changes nothing). The optional body
`{agentIds}` limits it to at most 1000 sandboxes: an id that is unknown, deleted or
another account's is `404 not_found` for the whole request, before anything
changes, and looks the same in every case; a sandbox that is `noEnv`, on another
environment or already on the target is skipped and not counted; `[]` selects
nothing. The answer has numbers only:

```json
{"ok": true, "type": "environment.upgraded", "success": true,
 "upgraded": 5, "upgradedLive": 3, "upgradedStopped": 2, "failed": 1,
 "latestVersionId": "..."}
```

- **Running sandboxes** (`ready`, `idle`, `running`) get the new set in place, by a
  `sandbox.environment` job each: the node replaces the whole set (variables, secret
  files, git helper) in the running guest. **The sandbox is never stopped, started or
  reset, and its ingress stays open.** What the new version no longer passes is gone
  from what the server wrote: a removed variable, the link of a removed secret file, the
  git helper when git is switched off. **What the user's own tools saved stays**: the
  upgrade runs no scrub, so a token that `gh auth login` wrote is still there (the rules
  of [the scrub](#the-scrub) are unchanged). Processes that are already running keep
  the variables they started with.
- **Stopped sandboxes** move their pin at once, in the accept's transaction, if the
  version's variables and the sandbox's own `env` still fit the limits together. The next
  resume applies the new set and scrubs by the rules of [the scrub](#the-scrub).
- **Sandboxes that are starting or stopping** are not touched and count as `failed`;
  repeat the request when they are running.
- A sandbox that cannot take the version stays on its own and counts as `failed`: over
  the limits together with its own `env`, a node without the feature, a node or guest
  that does not answer in time, a sandbox that other work holds. Its event list gets
  one `sandbox.environment_upgrade_failed` with `{"reason", "version"}` and a fixed
  reason: `environment_too_large`, `environment_unsupported`, `environment_failed`,
  `scrub_failed`, `unavailable` or `busy`. The event never holds a variable, a path or
  contents, and no webhook is sent for it.
- A guest too old to apply an environment (see above) moves its pin, and the next
  command carries the new variables.
- **`upgraded`** is `upgradedLive + upgradedStopped`: the selected sandboxes that are on
  the target (or newer) and running or stopped when the answer was counted. **`failed`**
  is every other selected one. The pin never moves backwards.

**The pin moves only after the node confirmed.** The server writes the next revision
and a mark (`env_applying_version_id`) before it calls the node, and moves the pin in
the same statement that records the answer, and only if that happens within the
budget. A failed call puts the old set back with a higher revision; when that cannot
be done (the node is gone) the mark stays, the sandbox keeps running, and the repair
that the reconciliation queues applies the pin's set, **also when the node's revision
equals the row's**: a lost answer leaves them equal, and the mark is what tells. The
mark ends with the VM's memory, every start clears it. The Down of the migration does
not refuse: it raises the revision of a row that still has the mark, so the build
before sees a VM that is behind and applies the set again.

**Time.** A job begins within **50 s** of the accept, or it is withdrawn; its node call
has **20 s**, the way back **15 s**, and the job **40 s** from its begin. The request
answers at the latest after about 95 s. A job that comes later is a repair, not an
upgrade. Every deciding time is the database's. With no lifecycle process alive, every
running sandbox of the request counts as `failed` after 50 s and none is touched
later.

**Load.** Upgrade and repair jobs run in a pool of their own, so a thousand of them
never take a worker from stops, resumes or deletes: `DefaultEnvironmentWorkers` (8)
jobs at once per lifecycle process, at most `DefaultEnvironmentAccountMax` (6) of one
account across the installation, picked so that the account with the fewest running
ones is next. Each running job holds one connection outside the pool (the sandbox's
guard), and the pool has one extra `LISTEN` connection: a lifecycle process can open
at most **9 more connections** than before, all of them only while jobs run (an idle
pool asks the database as rarely as one idle worker). A sandbox that other work holds
for longer than a reconciliation item waits (10 s) is `busy`, so a held sandbox never
holds a place. A job that ends wakes the pool, so a full allowance is refilled at once.

**How many sandboxes one request can manage.** An account has at most 6 jobs running at
once and a request waits 50 s for jobs to begin. A job takes about a second (the lock, one
call to the node, one commit), so one request upgrades roughly 6 × 50 / 1 ≈ **300 running
sandboxes** at the most; with several lifecycle processes the allowance of 6 is still the
account's, not the process's. The jobs that no worker has begun by then are withdrawn,
their sandboxes count as `failed` and get a `sandbox.environment_upgrade_failed` event with
the reason `unavailable`. **Repeating the request does the rest**: it selects only what is
still older.

**Requests at the same time.** There is at most one queued or running job for a
sandbox, a target version and a boot of the sandbox. A request that finds one **joins it**
instead of queueing another: the job counts the requests that wait for it, and its
start deadline is the latest of theirs. A request that gives up (its 50 s are over, or its
caller went away) releases only its own share; the job is withdrawn, with the
`unavailable` event, when the last request releases it and no worker has begun it. A job
that a worker has begun is never withdrawn. A request that is killed releases nothing, and
its job ends at its own deadline, as before. So a hundred requests for one version cost the
jobs of one, and every one of them counts the same outcome. An account has at most
**2,000** queued and running upgrade and repair jobs, where a job counts for the wallet of
its sandbox, also when it applies the environment of the member who created it; a sandbox that has no room for its
job is `failed` with the reason `unavailable` and its event, and repeating the request does
the rest. A job for an older target is not cancelled by a newer one: it ends as already
done (the sandbox is not older than it).

**`POST /secrets`** pushes the version it wrote the same way, to the **running**
sandboxes pinned to the default environment: `pushed` is `{updated, failed}`, the
sandboxes that now hold the version and those that do not. Stopped sandboxes keep their
version (an upgrade moves them). The request waits for the push, at most 2 minutes.
When the push itself fails, the answer is still `200` (the version is saved) and `pushed`
is what one read of the rows says: the running and starting sandboxes of the environment
on the version or newer and running are `updated`, every other one is `failed`. **When even
that read fails, `pushed` is absent**: the server could not find out. Absent is never
"nothing was left behind": the version is saved and newly started sandboxes have it;
repeat the request or use the upgrade to reach the running ones.

## The HTTP API

The operations are in `api/bbraft-v1.yaml` (tag *Environments*) and in the
[operation table](api.md#operation-matrix); how they differ from the v1 API is in
[Environments, secrets and repositories](api.md#environments-secrets-and-repositories).
All of them take the account's bearer key and work on the account's own
environments, or on an [organization's](#environments-of-an-organization); an
environment, repository, variable or file of another account is `404`, exactly
the answer for one that does not exist.

| Operation | What it does |
|---|---|
| `GET /environments` | The environments that are not deleted, oldest first, each with its latest version's flags and contents, its selected repositories and its newest 100 versions. Makes `base` for an account that has none. |
| `POST /environments` | `{name}`; answers 200 with the same full list. A name that is taken is `409 conflict`. |
| `PUT /environments/{id}` | Rename, make default, change flags and contents: see below. Answers `{success, environment}`. |
| `POST /environments/{id}/upgrade` | Move the caller's sandboxes of the environment to its latest version: [Upgrading sandboxes](#upgrading-sandboxes-and-pushing-secrets). Answers `{success, upgraded, upgradedLive, upgradedStopped, failed, latestVersionId}`. |
| `DELETE /environments/{id}` | Soft delete (see [Environments and versions](#environments-and-versions)); the default and the last one are `409 is_default`. |
| `PUT` and `DELETE /environments/{id}/vars/{key}` | One variable: the rest of the dotenv text, comments included, stays as it was. A variable that is not there is `404` on delete. |
| `PUT` and `DELETE /environments/{id}/secret-files` | One secret file by path (`?path=` on delete); a file at the same cleaned path is replaced. |
| `POST /environments/{id}/repos`, `DELETE .../repos/{repositoryId}` | Select a repository of the account (`repositoryId` is the `databaseId` that the repository listing returns), or set its base branch; its setup script stays. |
| `GET /secrets`, `POST /secrets` | The variables and secret files of the **default** environment (made as `base` when needed). `POST` replaces both: a member that is left out is empty. The default is chosen in the transaction of the edit, so a request that moves the default meanwhile cannot send the change to the old one. |
| `POST /repos` | Select a repository on the default environment. The account needs a git credential (`409 conflict` otherwise). |

Each of the single-item changes writes a version, also when nothing differs, and
answers `{success, versionId, versionNumber}`. Twenty at once make twenty
versions and lose none.

### `PUT /environments/{id}` is a partial update

An omitted member keeps its value. A given `envContents`, `secretFiles` or
`repositories` replaces that whole list (`[]` empties it). The name, the default
flag, the answer to the safety question and the contents of one request are **one
transaction**: a request that renames and also sends invalid contents changes
nothing, and neither does one with a name that is taken.

- `safeForThirdParties` in the body records, as `safetyAnsweredAt`, that the owner
  answered the question, also when the value does not change.
- A version is written only when a flag or a content changes. A rename or a new
  default writes none.
- `credentialProfileId` is the id or name of one of the account's [credential
  profiles](ai-credentials.md#environments), or `null` for the default; a version
  keeps the profile it named. `proxyAiCredentials` is stored with the version and shown
  by every answer (with `safeForThirdParties`, the sandbox gets placeholders of the
  [AI credentials proxy](ai-credentials.md#proxy-mode) instead of nothing); `true`
  is `400 ai_proxy_off` only while the server's proxy mode is off (no
  `-aiproxy.guest-url` or no placeholder key file). `access` changes who in an
  [organization](#environments-of-an-organization) may use the environment; on
  your own environment it is `400 invalid_access`.
- An unknown member, a `null` and a value of the wrong type are `400
  invalid_json`; a limit of [Limits](#limits) is `400 invalid_environment` whose
  message names the field (`secretFiles[1].path`) and the rule, and for a variable
  its name, never a value.
- A repository that is not one of the account's is `404`, as in the single-item
  routes.
- More than 20 repositories or 128 secret files are `400 invalid_environment` as soon as
  the list is read, before any repository is looked up.

### What leaves the server

The owner reads the contents back in plain text (that is what the routes are
for), so every answer of these routes, errors included, is `Cache-Control:
no-store`. The contents are never in a log line, an error message or an audit
record: the audit record of a change (a structured log record with `audit=true`)
names the account, the environment, the version number and the kind of change
(`variable.set`, `file.delete`, `repository.add`, `secrets.replace`, ...) and, for
a variable, its name; for a file or a repository nothing but the kind.

### Size

An environment can hold 1 MiB of variables, 2 MiB of files and 20 setup scripts
of 64 KiB, and an account can have many. The list is therefore written **one
environment at a time**: it reads the ids first, opens each environment by the
version id it read there (so that its flags, number and contents belong together,
and an environment deleted meanwhile is not a failure), encodes it, writes it and
lets it go. Everything that can fail with an error answer (the identity, the list
of ids, the first environment) comes before the status line. A failure after the
status line closes the connection, so that a client sees a broken answer and never
a short one that looks whole.

Request bodies are read whole and decoded, which takes about three times their
size in memory while the request runs. The limits, from what a valid configuration
needs as JSON (a newline, a quote, a backslash or a tab is two bytes; text of
control characters, six bytes each, can exceed them):

| Route | Body limit | Why |
|---|---|---|
| `PUT /environments/{id}` | 10 MiB | 1 MiB of variables, 2 MiB of files, 20 scripts of 64 KiB and the paths are 4.4 MiB of text, twice that with every byte escaped as two |
| `PUT .../secret-files` | 5 MiB | one file of 2 MiB and a path, twice over |
| `POST /secrets` | 7 MiB | 3 MiB of text and the paths, twice over |
| every other route | 1 MiB | |

A body over its limit is `400 invalid_json` that does not repeat it. The `versions`
of an answer are bounded to the newest 100, since every change adds one.

### How the push and the upgrade are wired

The push of `POST /secrets` and the upgrade go through small interfaces
(`SecretsPusher` and `EnvironmentUpgrader` in `internal/api`); the `api` role gives
them both. An `api` handler built without a pusher answers `pushed` as absent (not
known), and one built without an upgrader answers `404` on the upgrade route: that
is for tests, an install always has both.

## How the contents are protected

The variables, the secret files, the setup scripts and the git tokens are
sealed with AES-256-GCM under the installation's data key, which is itself
wrapped by the master key (`-secrets.master-key-file`, see
[server.md](server.md)). Every seal uses a fresh random nonce, and the sealed
value is bound to where it belongs: the field, the account, the environment and
the version (for a token: the field, the account, the credential and the host).
A sealed value that is copied to another version, environment, account or
field does not open. Nothing prints contents: not an error, not a log line, not
a test output.

### If the master key is lost or replaced

The master key is the only thing that opens the sealed contents.

- **Lost** (the key file is gone and there is no copy): the environments' contents,
  the git tokens and the telemetry headers are **unreadable for good**. The
  server cannot recover them and does not try. Start with a new key on a new
  database, or accept that every environment, git credential and telemetry
  header has to be entered again.
- **Replaced** (another key than the one the database was first used with): the
  server **refuses to start** with `ErrMasterKeyMismatch` and changes nothing;
  it does not re-encrypt. There is **no key rotation** yet. Put the old key
  back, or enter the contents again on a new database.

Backups of the database hold the sealed values, and so a backup is only as
useful as the key that goes with it. Keep the key and the database backups in
different places.

## Storage and cost

Every change adds a version row; nothing is overwritten. A version's sealed
contents do not compress (they are encrypted) and nothing is shared between
versions, so an environment with 1 MiB of variables takes about 1.06 MiB of
database space per change, and as much write-ahead log. A cleanup of versions no
sandbox uses is planned; until it exists the number of versions of an
environment only grows.
