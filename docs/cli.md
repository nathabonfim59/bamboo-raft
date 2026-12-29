# bbraft CLI

`bbraft` is the command-line client for bamboo-raft. It speaks the
`/api/v1` API and the small `/api/bbraft` extensions described
in [api.md](api.md). Install it with the one-line installer or from a
[release](https://github.com/nathabonfim59/bamboo-raft/releases) (see
[Install the CLI](../README.md#install-the-cli)), or build it with
`make build`; `bin/bbraft` is the binary used by the compiled tests and the
examples below. New users: [Get started](get-started.md).

## Sign in

```sh
# In a terminal: asks for the API URL and the key (not shown as you type),
# checks them against the server and saves them in
# ~/.config/bbraft/config.json with mode 0600.
bin/bbraft login

# Scripts and agents: the key on stdin.
bin/bbraft login --api-url https://bbraft.example.ts.net --key-stdin <api-key

# Or select the endpoint and key explicitly. BBRAFT_API_URL and
# BBRAFT_API_KEY override the saved configuration; --api-url overrides the URL again.
export BBRAFT_API_URL=http://127.0.0.1:7700
printf '%s\n' "$BBRAFT_API_KEY" | bin/bbraft login --key-stdin
```

### Tailnet names and the static binary

The release `bbraft` is a static build (`CGO_ENABLED=0`), so Go uses its own
resolver: it reads `/etc/hosts`, then asks the nameservers in
`/etc/resolv.conf`, and never goes through the system's NSS or
systemd-resolved. A server reached by its tailnet name
(`<host>.<tailnet>.ts.net`, [infra/README.md](../infra/README.md#api-access-https-or-http))
then fails to resolve on any machine whose `/etc/resolv.conf` points at a
resolver that does not know tailnet names, even though `getent hosts`, `curl`
and browsers resolve it fine. Cloudflare WARP is the common case: it owns
`/etc/resolv.conf` (`nameserver 127.0.2.2` / `127.0.2.3`). The symptom is:

```json
{"event":"error","error":"GET /api/v1/me: request failed: GET: request failed"}
```

while `curl http://<host>.<tailnet>.ts.net/api/v1/me` from the same machine
answers `401` (reached, no key). Fixes, best first:

1. **Make the resolver forward tailnet names.** For WARP: add `ts.net` to its
   *Local Domain Fallback* (Zero Trust dashboard, device profile), so names
   under it go to Tailscale's resolver (`100.100.100.100`). Fixes every
   static Go tool on the machine.
2. **A hosts entry**, which Go's resolver reads first:
   `echo "<tailnet-ip> <host>.<tailnet>.ts.net" | sudo tee -a /etc/hosts`.
   The tailnet IP (`tailscale ip -4` on the server) stays with the machine,
   but remove the line once fix 1 is in.
3. **A cgo build** of the CLI, which resolves through the system like `curl`:
   `CGO_ENABLED=1 go build -trimpath -o bbraft ./cmd/bbraft` at the release
   tag.

`--api-url` with the tailnet IP instead of the name does not work:
`tailscale serve` routes by host name and answers `404` for the bare IP.

`--api-url` selects the server for one invocation. `BBRAFT_API_URL` /
`BBRAFT_API_KEY` override the saved configuration. The saved configuration is used by
later invocations; do not export an API key in scripts that already logged in.

## Quickstart

```sh
id="$(bin/bbraft new --json --type small --ttl 600 --name demo \
  | jq -r 'select(.event == "ready") | .id')"

bin/bbraft exec "$id" --timeout 0 --stream --json -- bash -lc 'printf "hello\n"; exit 0'

bin/bbraft stop "$id" --json
bin/bbraft resume "$id" --json
bin/bbraft info "$id" --json

bin/bbraft delete "$id" --yes --wait --json
```

`new --json` emits one `created` event and then one `ready` event. `stop` is
asynchronous: it returns the accepted stop operation, and `info` or
`stop --status` reports progress. `resume` waits for the same retained disk to
boot on the same node and then runs a small readiness command.

## Output and exit status

| Output | Behavior |
|---|---|
| human | Readable text on stdout; progress and diagnostics on stderr. |
| `--json` | One JSON value or JSON Lines event per command, as documented by the pinned API. |
| pipe | Non-terminal stdout selects JSON automatically for most commands; `--json` makes it explicit. |
| `exec` | Prints JSON frames when `--json` is set or stdout is not a terminal; raw passthrough is the terminal mode. |
| `run` | Prints the command's raw output unless `--json` is set, even when its stdout is a pipe. |
| `ssh`, `scp` | Output belongs to the local OpenSSH client and is always raw; an explicit `--json` is a usage error. |

Exit status is `0` for success, the remote command's status for `exec`/`run`,
`124` for a command timeout, `1` for an API or local failure, and `2` for
invalid usage. Cancellation is transport-specific: a foreground `exec`
(synchronous or transparent detached) stops the known remote process and exits
`1`; an explicit `exec --attach`, a cancelled `run`, and a cancelled `ssh` or
`scp` exit `130`. API failures carry a safe JSON error event in JSON mode.

## Commands

| Command | Purpose |
|---|---|
| `login [--key-stdin]` | Verify and save the API URL and key: asked in a terminal, or the key read from stdin. |
| `new [--type small\|default\|large\|xlarge] [--ttl N] [--name NAME] [--from NAME\|CODE] [--fail-fast] [--environment ENV \| --no-env] [--monitoring=false] [--snapshots=false] [--setup-script-file F] [--file REMOTE=LOCAL ...]` | Create a sandbox, or restore a saved snapshot or share code (`bsh_...`). A share code prints a [warning](#share-codes). The environment, script and file flags are described under [Environments](#environments-secrets-and-git-credentials). |
| `new --from NAME\|CODE --count N [...]` | Create `N` sandboxes (`1` to `1000`) from a saved snapshot or share code in one batch and print each id without waiting; cannot be combined with `--fail-fast`. |
| `list [--all] [--json]` | List owner-scoped sandboxes. |
| `info ID` | Show one sandbox, including `ttlSeconds`, `archiveAfter`, `stoppedAt`, stop metadata and `sshEndpoint` when known. It prints a `hydrated:` line: `yes`, `no (412/1024 chunks, 40%)` while the API returns restore progress, or plain `no` when it does not (see [Hydration](api.md#hydration)). `--json` passes the API through. |
| `usage ID [--since T] [--until T]` | The [machine time](api.md#machine-time) one sandbox used, running or stopped, and its cost: for its whole life, or inside a window. A time is ISO 8601, a date or Unix epoch seconds. A server without a price shows `$0` and says so. `--json` passes the API through. |
| `rename ID NAME` | PATCH the display name. |
| `extend ID (--hours H \| --ttl N \| --no-auto-stop)` | Set the remaining auto-stop time from now. |
| `stop ID [--force] [--memory]` | Stop a sandbox, keep its disk and return the stop operation. `--memory` also keeps its memory (see [Memory snapshots](api.md#memory-snapshots)): it waits for the stop to end and prints `memory kept: <size>, expires <time>` or `memory not kept: <reason> (during <during>)`. It cannot be used with `--status`. A server that keeps no memory (or an account that may not) answers 409 with the message and nothing is stopped. |
| `stop ID --status STOP_ID` | Read one stop operation. |
| `resume ID [--no-wait] [--fail-fast] [--type T] [--ttl N \| --no-auto-stop] [--env K=V ...] [--environment ENV \| --no-env] [--from-disk]` | Boot the retained disk on its node (or, when it has one that can be used, from its kept memory). `--from-disk` erases the sandbox's memory snapshot first, so it boots from the disk; a server without memory snapshots says so and resumes from the disk. `--environment` moves the sandbox to that environment at its latest version; `--no-env` removes the environment and scrubs the disk, cannot be undone and cannot be combined with `--environment`. |
| `fork ID [--type T] [-e K=V ...] [--ttl N \| --no-auto-stop] [--fail-fast] [--label K=V ...] [--wait] [--snapshot SNAPSHOT] [--environment ENV \| --no-env] [--monitoring=false]` | Fork a sandbox into a new sandbox (a ready source is snapshotted first, a stopped one uses its last snapshot); `--wait` polls until ready. `--snapshot` forks from that older snapshot of the sandbox instead, to go back to a state from before a crash or a mistake: list the ids with `snapshots ID`. It checks first that the snapshot belongs to the sandbox ID and says so when it does not. |
| `recover ID` | Power-cycle an unresponsive running sandbox without modifying its disk. |
| `share ID [--wipe]` | Let every member of the organization use the sandbox (see [Sharing a sandbox](orgs.md#sharing-a-sandbox-and-taking-it-back)). It prints what the server answers: whether a restart is needed first, or that no logins were wiped. `--wipe` makes the next start wipe the logins in the usual places, also those typed in by hand. |
| `unshare ID` | Make a shared sandbox private to its creator again and remove the others' SSH keys. |
| `exec ID [COMMAND...]` | Run a command; see transports below. |
| `exec ID --detach COMMAND` | Start a detached command and print its process id. |
| `exec ID --status PID` | Read a detached process state and log tails. |
| `exec ID --attach PID` | Follow a detached process from the start. |
| `exec ID --kill PID` | Stop a detached process and every process it started. |
| `run [--push DIR] [--cwd DIR] [--keep] [--environment ENV \| --no-env] [--monitoring=false] [--setup-script-file F] [--file REMOTE=LOCAL ...] -- COMMAND...` | Create a temporary sandbox, optionally push a directory, run the command and delete the sandbox. `--keep` leaves it with a renewed 900-second auto-stop timer. It ends with a [summary line](#run-lifetime). |
| `push ID DIR [--to PATH]` | Upload a directory as a tar archive to the sandbox. |
| `snapshot ID NAME` | Save a snapshot of the sandbox and poll until it is ready. |
| `snapshot rm NAME` | Delete a saved snapshot name. |
| `snapshot share NAME` | Create a share code (`bsh_...`) for a saved snapshot; the full code is printed once. |
| `snapshot shares NAME` | List share codes for a saved snapshot with their prefix, status, uses and timestamps. |
| `snapshot unshare NAME SHARE_ID` | Revoke one share code of a saved snapshot. |
| `snapshot latest SANDBOX_ID` | Show the newest captured snapshot of a sandbox, or say it has none. |
| `snapshot delete SNAPSHOT_ID [--yes]` | Permanently delete one captured snapshot (an id `snapshots` lists); see [Deletions and data retention](#deletions-and-data-retention). Not `snapshot rm`, which removes a saved name. |
| `snapshot delete --all SANDBOX_ID [--yes]` | Permanently delete every captured snapshot of a sandbox; the sandbox and its saved snapshots stay. |
| `snapshots [SANDBOX_ID] [--all] [--limit N]` | List captured snapshot generations for the account or one sandbox; `--all` follows pagination to the last page. |
| `ssh [-t] ID [COMMAND...]` | Open an SSH session or run one remote command. |
| `scp [-r] SRC... DST` | Copy files to or from a sandbox. |
| `delete ID [--yes] [--wait[=released\|gone]] [--wait-timeout D]` | Delete a sandbox. `--wait` waits until its VM and disk are erased from every node (`released`); `--wait=gone` until every step of the deletion is proved, which takes about a day with the defaults ([Deletions and data retention](#deletions-and-data-retention)). |
| `deletion status OPERATION` | A deletion with its steps, what each proved and why one waits. |
| `data-retention [show\|enable [--confirm PHRASE]\|disable\|snapshots-off on\|off\|monitoring-off on\|off\|operations [--limit N] [--cursor C] [--all]]` | The account's zero data retention, snapshots-off and monitoring-off settings. |
| `host ID PORT [--public] [--localhost] [--title T]` | Give a port an HTTPS URL; also `host list ID` and `host hide ID PORT` ([Hosted ports](#hosted-ports)). |
| `desktop ID [--public] [--open] [--wait 2m]` | Print the URL of the sandbox's desktop ([Desktop](#desktop)). |
| `desktop ID --forward [--local PORT] [--open] [--wait 2m]` | Open the desktop on this machine through SSH, without an edge domain; `browser` takes the same flags ([Desktop](#desktop)). |
| `browser ID [--profile PATH] [--public] [--open] [--wait 2m]` | Print the URL of the sandbox's browser-only view ([Desktop](#desktop)). |
| `port open\|list\|close ID [PORT] [--udp]` | Raw TCP or UDP ports ([Raw ports](#raw-ports)). |
| `forward ID --remote PORT [--local PORT] [--bind ADDR] [--reverse]` | Forward a TCP port over SSH ([Port forwarding](#port-forwarding)). |
| `events ID [--follow [--prompt P]] [--convo C]... [--since CURSOR]` | Show what agents did on a sandbox ([Events](#events)). |
| `prompt ID TEXT\|- [--provider P] [--model M] [--reasoning-effort E] [--fast] [--ultrafast] [--speed S] [--new] [--resume C] [--attach FILE]... [--detach]` | Send a prompt to an agent in a sandbox and follow its work ([Agents](#agents)). |
| `models [--provider P]` | The server's model catalog: harnesses, models, reasoning efforts, fast and ultrafast mode ([Agents](#agents)). |
| `shell-init bash\|zsh\|fish` | Print the line that gives each shell its own `current` sandbox and conversation ([Agents](#current-sandbox-and-conversation-per-shell)). |
| `agents install ID PROVIDER` | Run `bbraft-agents install PROVIDER` in the sandbox ([Agents](#installing-a-harness)). |
| `agents settings get\|set` | The account's default harness, model and fast choices. |
| `conversations ID` (alias `convos`) | List a sandbox's agent conversations. |
| `steer ID TEXT\|- [--convo C]` | Add a message to the turn an agent is running. |
| `interrupt ID [--convo C\|--all]` | Interrupt the running agent turns. |
| `ai profiles` / `ai profile new\|default\|rename\|rm\|set-key\|rm-key\|set-api\|rm-api` / `ai accounts\|switch\|add-account\|forget-account` | Manage [AI credential profiles](#ai-credential-profiles): API keys, accounts and custom APIs. |
| `ai proxy [on\|off]` / `ai usage [ID]` / `ai block ID` / `ai unblock ID` | The [AI credentials proxy](#ai-credentials-proxy): its switch, proxied usage and blocking one sandbox. |
| `webhook create\|list\|rotate\|remove` | Manage [webhooks](#webhooks). |
| `api-key create\|list\|usage\|rotate\|revoke` | Manage scoped [API keys](#api-keys). |
| `org list\|create\|delete\|transfer\|members\|set-member\|remove\|invite\|invites\|revoke-invite\|accept\|reassign\|snapshots\|delete-snapshot` | Manage [organizations](#organizations). |
| `tunnel open\|list\|close ID [PORT]` | Public addresses with [Cloudflare quick tunnels](#quick-tunnels). |
| `policy list` / `policy set FEATURE allow\|deny\|inherit [--account A]` | Allow or deny a feature for the install, an organization or a person; install admins only ([Policies](accounts.md#policies)). |
| `env list\|show\|create\|rename\|default\|delete\|flags\|var\|secret-file\|repo\|upgrade` | Manage [environments](#environments-secrets-and-git-credentials). |
| `secrets show\|set` | The default environment's variables and secret files, pushed to running sandboxes. |
| `git credential add\|list\|rm` | The git tokens sandboxes use to clone and push. |
| `repo list\|register` | The repositories an environment can select. |
| `limits [--all]` | Show the account's [limits](#limits). |
| `completion bash\|zsh\|fish\|powershell` | Print a [shell completion](#shell-completion) script. |

## exec transports

A positive timeout at or below 600 seconds is a synchronous command, unless
`--stream` is set. A positive timeout above 600 seconds streams. `run` always
requests streamed output and may select the detached transport on a capable
server.

The CLI reads `/api/bbraft/info` for three dispatch decisions: `--timeout 0`,
a positive timeout above 600 seconds (to decide whether detached is
available), and `run` before create (to choose rolling or legacy TTL). The
shipped `streamMaxSeconds` default is 7200. On a legacy server, `--timeout 0`
sends that returned value exactly, never zero. On a server that advertises
`commands.detached: true`, `--timeout 0` is unlimited: the detached start
omits a timeout entirely and the command is followed through attach.

When the info response contains `commands.detached: true`, a long exec
(`--timeout 0` or above 600) is started once with `detached: true` and
followed through the attach stream. The CLI keeps the legacy
`started`/`stdout`/`stderr`/`exit` JSON shapes, so existing scripts do not
change. A server that omits the member, sends `false`, or has no info endpoint
keeps the legacy streamed path. A missing endpoint falls back to 600 seconds
with one stderr note; a valid response without `detached` uses its
`streamMaxSeconds`; a malformed metadata response is an error, never a silent
fallback. There is no re-POST after an ambiguous start.

`Ctrl-C` on a transparent long command stops the known remote process through
`stopCommand` before exiting with status 1. Cancelling an explicit
`--attach` exits 130 and leaves the detached process running. Use
`exec ID --kill PID` to stop it.

## run lifetime

On a capable server, `run` creates its sandbox with `ttlSeconds: 900`, PATCHes
that exact timer immediately, and renews it every five minutes while setup,
push and the command are in progress. It pushes a directory only when `--push`
is supplied. A completed default run deletes the sandbox; `--keep` sends a
final 900-second PATCH and leaves it. Cancellation, setup failure or an
unconfirmed command result with a known sandbox still deletes it; an ambiguous
create has no id to delete and leaves only the finite TTL. If a final keep
renewal cannot be confirmed, the CLI reports it and leaves the sandbox at its
last finite expiry. On an old server without the detached capability, `run`
keeps the legacy fixed TTL derived from the command timeout and `--keep` exits
1 with `keep_unsupported` before creating a sandbox.

The last line, on stderr, has the exit status, the time, the size, the cost and
what became of the sandbox:

```text
exit 0 · 4m 12s · xlarge · $0.0140 · bx_f7k2q9hd deleted
```

The cost is the sandbox's [machine time](api.md#machine-time), read just before
the delete (with `--keep`, what it has cost so far). On a server without a price
it is `$0 (no price set)`. When the server does not say within 5 seconds, or has
no usage route, it is `cost unknown`; the run's exit status and the delete do not
depend on it. With `--json` the summary line has the same members as before, and
`dollars` is always a number: it is `0` without a price and also when the cost
could not be read, which only the text line tells apart.

## SSH and SCP

`ssh` and `scp` manage `~/.ssh/bbraft_ed25519`, create it with safe
permissions when missing, and never overwrite an existing key. They install
its public key through the `sshKey` API, pin the returned host key for this
invocation only (not in a shared `known_hosts`), and execute the local OpenSSH
client with an argument vector rather than a shell. `ssh -t` allocates a
terminal; `scp -r` copies directories. One `ssh` command argument is a remote
shell command line; several arguments are quoted as argv before the remote
shell sees them.

These commands require the local OpenSSH client. The CLI tests use a fake API
and a local pseudo-terminal; they prove argument construction, key handling,
host-key pinning and terminal restoration, but they do not prove SSH
reachability. Real network reachability and SSH host-key generation belong to
the node and guest.

## Hosted ports

```sh
bbraft host bx_23456789 3000                             # private: the URL carries a token
bbraft host bx_23456789 5173 --localhost --title vite    # the service listens on loopback only
bbraft host bx_23456789 8080 --public                    # no token
bbraft host list bx_23456789
bbraft host hide bx_23456789 3000
```

`host` prints the URL. A private URL ends in `?_token=...` and is a password:
anyone who has it reaches the port. Running the command again for a private port
prints the same URL; each run sets `--public`, `--localhost` and `--title`
anew. `--private` is the default and cannot be combined with `--public`.

`host list` prints `PORT`, `ACCESS`, `LOCALHOST`, `TITLE` and `URL`, never a
token. `host hide` stops routing the port; hosting it again brings back the same
URL. The server must have [an edge domain](edge.md), or the command fails with
`hosting_disabled`.

## Desktop

```sh
bbraft desktop bx_23456789            # wait for the desktop and print its URL
bbraft desktop bx_23456789 --open     # also open it in the browser
bbraft desktop bx_23456789 --wait 5m
```

The sandbox must be running. The command waits up to `--wait` (two minutes by
default) for the desktop to start, then fails with `desktop_not_ready`. The URL
carries an open ticket in its fragment (`#token=...`) unless you pass
`--public`: open it within 10 minutes. Every call prints a new ticket. `--open`
uses `xdg-open` or `open` (Linux and macOS).

```sh
bbraft browser bx_23456789                       # only Chromium, no desktop
bbraft browser bx_23456789 --profile /home/user/chrome-profile --open
bbraft browser bx_23456789 --json
```

`browser` starts the browser-only view: a second screen with only Chromium, and
no clipboard. It behaves like `desktop` (the same `--public`, `--open` and
`--wait`; it fails with `browser_not_ready`). `--profile` is Chromium's profile
directory inside the sandbox, an absolute path outside the system directories
(`invalid_chrome_profile_dir` otherwise). A server whose node has no browser
view answers `browser_view_unsupported`. With `--json` the answer has
`browserUrl`, `publicAccess` and `provisioning`.

Both URLs need a server with [an edge domain](edge.md); without one the commands
fail with `hosting_disabled`. `--forward` needs none:

```sh
bbraft desktop bx_23456789 --forward --open
bbraft browser bx_23456789 --forward --local 7000
```

It starts the view, prints `http://127.0.0.1:PORT/vnc.html?...` and forwards the
port through SSH until you interrupt it, with the redials of
[`forward`](#port-forwarding). `--local` picks this machine's port (6080 for the
desktop, 6081 for the browser view otherwise), and `--open` waits for the tunnel
before it opens the browser. There is no ticket, so `--public` is refused: other
users of this machine can open the address while the command runs. After the
sandbox was stopped and resumed, run the command again: the view does not start
by itself. With `--json` the first line is
`{"event":"view","id":...,"view":"desktop","url":...}`, then the events of `forward`.

## Raw ports

```sh
bbraft port open bx_23456789 5432        # tcp 5432 -> <host>:<port>
bbraft port open bx_23456789 53 --udp
bbraft port list bx_23456789             # PROTO, PORT, ADDRESS
bbraft port close bx_23456789 5432
```

A raw port is reachable on the address of the machine that runs the sandbox,
with **no authentication** in front of it; use `host` for HTTP. On a sandbox
that is not running the port is stored and published at the next start, and the
address can change between starts. Closing is idempotent.

## Quick tunnels

```sh
bbraft tunnel open bx_23456789 3000      # https://<words>.trycloudflare.com
bbraft tunnel list bx_23456789           # PORT, ADDRESS
bbraft tunnel close bx_23456789 3000
```

A [quick tunnel](https://try.cloudflare.com/) gives a port of the sandbox a public
https address through Cloudflare, without an account, a domain or an edge on your
install. The sandbox runs `cloudflared`, which it downloads from GitHub the first
time (a pinned release, checked against its SHA-256).

- **Everybody who has the address reaches the port.** There is no authentication in
  front of it.
- It is for tests and demos. Cloudflare gives no guarantee, answers `429` above 200
  requests at once, does not carry server-sent events, and its terms apply.
- The address can take some seconds to work, and is a new one for each tunnel.
- The sandbox has to run, and its tunnels end when it stops: open them again after a
  resume. `list` shows a dash for one that does not run.
- A sandbox can have 8.
- `cloudflared` logs to `~/.cache/bbraft/tunnels/PORT/cloudflared.log` in the sandbox
  and rotates it at 1 MB, with five old files, so about 6 MB for each tunnel at most.
  Closing the tunnel deletes its log.

An install admin can deny quick tunnels for the install, an organization or a person
([policies](accounts.md#policies)).

## Port forwarding

```sh
# 127.0.0.1:8080 on this machine reaches port 3000 in the sandbox (ssh -L)
bbraft forward bx_23456789 --remote 3000 --local 8080

# port 5432 in the sandbox reaches the Postgres on this machine's port 5433 (ssh -R)
bbraft forward bx_23456789 --reverse --remote 5432 --local 5433
```

`--remote` is always the sandbox's port and `--local` always this machine's, in
both directions. An omitted one takes the other's number; at least one is
needed, and ports are 1 to 65535. Without `--reverse` the command listens on
this machine at `BIND:local` and connects to the sandbox's loopback at
`remote`. With `--reverse` it listens in the sandbox at `BIND:remote` and
connects to this machine's loopback at `local`.

`--bind` is the listen address and defaults to `127.0.0.1`. It takes an IPv4
address, an IPv6 address with or without brackets (no zone), `localhost` or
`'*'`; quote the star, or the shell expands it. A bind address that is not
loopback (`0.0.0.0`, `::` and `'*'` are not; all of `127.0.0.0/8` and `::1`
are) prints one warning on standard error and the command goes on. Without
`--reverse` the warning says that other machines can reach the port. With
`--reverse` it says that the sandbox's SSH server normally refuses it: the image
sets `GatewayPorts no` and a `PermitListen` that lists only `127.0.0.1` and
`localhost`. So with `--reverse` those two are the addresses the image accepts;
`::1` and other `127.x` addresses are refused too, without our warning.

One command makes one forward, and a flag given twice is a usage error. The
`[bind:]port:host:hostport` syntax of `ssh -L` is not accepted: a value with a
colon exits 2 and shows the equivalent flags, so
`--local 8080:localhost:3000` becomes `--remote 3000 --local 8080` and
`--remote 5432:localhost:5433` becomes `--reverse --remote 5432 --local 5433`.
A spec with another target host has no equivalent.

`forward` runs the local OpenSSH client with the same key and host-key pinning
as `ssh`, until you press Ctrl-C. The sandbox must be running, from an image
that allows SSH forwarding. A lost connection is dialed again up to 5 times,
after 1, 2, 4, 8 and 16 seconds, and then the command fails with
`connection_lost`; a connection that lasted over a minute starts the count
again. With `--json` it reports `forwarding` and `redial` events; the
`forwarding` event has `event`, `id`, `reverse`, `listen` (such as
`127.0.0.1:8080`), `localPort` and `remotePort`.

An install admin can deny port forwarding for the install, an organization or a
person ([policies](accounts.md#policies)). `forward`, `desktop --forward` and
`browser --forward` then fail with `forwarding_denied`, which says whose setting it
is.

Without `--reverse`, a listen address that cannot be bound on this machine (in
use, permission denied, cannot assign requested address) fails at once with
`local_bind_failed` and no redial. With `--reverse`, a port the sandbox refuses
is still dialed again, because it may be freed later.

## Events

```sh
bbraft events bx_23456789
bbraft events bx_23456789 --follow
bbraft events bx_23456789 --follow --prompt 0190c3a4-1b2c-7d3e-8f40-000000000001
```

Prints the newest events of what agents did on a sandbox, oldest first;
`--follow` (`-f`) then prints new ones as the server's event stream sends them
(see [api.md](api.md#event-stream)), each event once (a replaced event is not
printed again), opening the stream again
from its cursor when the server asks; against a server without the stream it
polls. `--follow --prompt ID` prints one prompt's events from its start and
exits when the prompt ends. A sandbox that was never prompted
has none and the command says `no events`. `--convo ID` limits the events to
one conversation (repeat it for several; `current` is the one `prompt`
remembered, see [Agents](#agents)); `--since CURSOR` first prints every event
after a cursor (base64url of `<timestamp>:<id>`). For lifecycle changes use
[webhooks](#webhooks); for the output of a command, `exec --attach`.

## Agents

```sh
bbraft prompt bx_23456789 "Fix the failing tests"
bbraft prompt bx_23456789 --provider codex --new - < task.txt
bbraft conversations bx_23456789
bbraft steer bx_23456789 --convo current "Skip the integration tests"
bbraft interrupt bx_23456789
```

`prompt` queues the text for an agent harness in the sandbox (`-` reads it from
standard input), prints `queued: <promptId>` and `conversation: <id>` (with
`(new)` after `--new`), then follows the turn by polling the events, printing
the reply text and the tool calls as they appear. It ends when the prompt does:
status 0 when it finished, 1 when it failed (the error is printed) or was
interrupted. `--detach` prints the same two lines and exits. With `--json` each
event is one JSON line, once, when it is whole. Ctrl-C only stops following: the
agent keeps working, and the command says how to follow it again (`events
--follow --convo ID`) or stop it (`interrupt`), with status 130. The prompt text
never appears in a message or a log line.

Without `--new` and `--resume`, a prompt continues the conversation this shell
prompted last on the sandbox ([Current sandbox and conversation](#current-sandbox-and-conversation-per-shell)),
or the sandbox's most recently prompted one when none is. If the server no
longer knows the remembered conversation (deleted, or a copied sandbox), the
command says so and asks for `--new`; it never retries by itself. `--new`
replaces the remembered one, and `--resume current`,
`steer`/`interrupt`/`events --convo current` read it (`steer` without `--convo`
uses it too). With nothing remembered, `current` fails with a message.

### Attachments

`prompt --attach FILE` (repeatable; `--image` is the same flag) uploads each
file to `/home/user/attachments/` on the sandbox, as the sandbox user, through
the same upload `push` makes (one tar, so `push`'s limits apply: there is no
size limit of the CLI's own, only the server's). The file is stored as
`<UTC time>-<random>-<name>`, where `<name>` is the local base name cut to
letters, digits, `.`, `-` and `_` (no directory part, no leading dot), so two
files with the same name, or the same file attached twice, never collide and
nothing can reach outside the directory. The prompt text then ends with the
paths:

```
Fix the layout

Attached files (on this sandbox):
- /home/user/attachments/20261218T103000-1f3a9c2e-shot.png
```

At most 20 files; a path that is not a readable regular file (a link is
followed) is refused before anything is sent; if the upload fails, no prompt is
queued. No API field carries the files: an image reaches a vision model only if
the harness reads the file when the agent opens that path, which the text only
suggests.

### Current sandbox and conversation per shell

`bbraft shell-init bash|zsh|fish` prints one line for your shell's startup file
that gives every shell an id of its own (the `BBRAFT_SHELL` variable):

```sh
eval "$(bbraft shell-init bash)"      # ~/.bashrc, ~/.zshrc (use zsh for zsh)
bbraft shell-init fish | source       # ~/.config/fish/config.fish
```

With it, each shell keeps its state in `shells/<id>.json` next to the saved
sign-in (directory 0700, files 0600):

- **`current`** in the sandbox position of any command that takes a sandbox id
  (`exec`, `stop`, `resume`, `fork`, `recover`, `share`, `unshare`, `extend`,
  `rename`, `info`, `delete`, `snapshot`, `snapshots`, `push`, `ssh`, `events`, `desktop`, `browser`,
  `forward`, `ps`, `host`, `port`, `history`, `prompt`, `conversations`,
  `steer`, `interrupt`, `agents install`) means the sandbox last created or
  forked in this shell (`new` and `fork`; `resume` does not change it, and
  after `new --count N` it is the last one printed). Not yet: `scp`'s `current:PATH` and the
  `--sandbox` flag of `env upgrade`.
- **The conversation** `prompt` used last on each sandbox is remembered per
  shell: two shells prompting the same sandbox keep their own threads, and a new
  shell starts without one (its first prompt continues the server's most recent
  conversation, or use `--new`).

The id must be what `shell-init` prints (16 to 64 lower-case letters and
digits); any other value of `BBRAFT_SHELL` is ignored with a warning, never used
as a path. A shell's file is removed when it was not used for 14 days, and at
most 200 files are kept (the least recently used go first).

Without the setup (a script, CI), `current` is refused with a message that says
to pass the id, and the conversation is remembered per user and sandbox in
`agent-state.json` instead, as before. The two stores are separate: nothing is
migrated from `agent-state.json`, and a shell with the setup does not read it.
There is no `self`: nothing inside a sandbox names its own id to the CLI today,
and the guest holds no platform credentials to ask with.

### Installing a harness

```sh
bbraft agents install bx_23456789 codex
```

runs `bbraft-agents install codex` in the sandbox, as the sandbox user, over the
exec API (no new route), prints its output as it comes and exits with its
status: 0 installed, 2 unknown provider, 3 refused by the sandbox's own
`BBRAFT_AGENTS_DENY`. It stops after 600 seconds.

`steer` adds a message to the running turn without stopping it. When no turn
runs, the refusal says why in words (the turn ended, has not started, the
sandbox is not running, or the sandbox did not take the message in time) and the
status is 1. `interrupt` stops every conversation's running turn, or only
`--convo`'s; queued prompts stay queued.

`prompt --fast` asks for fast mode (`--fast=false` for standard speed),
`--ultrafast` for ultrafast mode and `--speed standard|fast|ultrafast` for a
tier by name (`--ultrafast` and `--speed` exclude each other; the server refuses
a `--fast`/`--speed` pair that disagrees, and a tier the model does not have, see
[Speed](api.md#speed)). `bbraft models` prints what the server's catalog says
each harness's models offer (`--provider` limits it, `--json` prints one line per
harness; a `*` marks a harness's default model). `bbraft agents settings get`
shows the defaults a prompt without `--provider` uses; `set` changes only what
its flags name on top of the stored setting (`--provider`, `--model`, `--fast
MODEL`, `--no-fast MODEL`, all repeatable where it makes sense; an empty
`--provider ""` unsets it; `--reset` clears the rest first).

## Webhooks

```sh
bbraft webhook create https://example.com/hooks --name ci \
  --event sandbox.ready --event sandbox.error
bbraft webhook list                  # ID, NAME, EVENTS, URL
bbraft webhook rotate WEBHOOK_ID
bbraft webhook remove WEBHOOK_ID
```

`create` and `rotate` print the signing secret **once**: store it then. `rotate`
takes effect with the next delivery attempt, so see
[rotating the secret](webhooks.md#rotating-the-secret) first. The event types
and how to verify a delivery are in [Webhooks](webhooks.md).

## API keys

```sh
bbraft api-key create ci-runner --preset ci --ttl 90d --sandbox SANDBOX_ID
bbraft api-key create custom --ttl 24h --actions sandbox.read,exec,file.read
bbraft api-key list                  # ID, NAME, SCOPE, EXPIRES, REQUESTS(30D), RESOURCES
bbraft api-key usage KEY_ID --verbose
bbraft api-key rotate KEY_ID
bbraft api-key revoke KEY_ID
```

`create` and `rotate` print the secret **once**, on stdout (`--json`: the whole
answer is one line with `secret`). `--preset` or `--actions` is required, one of
the two, also with `--sandbox` or `--environment`. A key can hold only what the
key that makes it holds. The presets, the subset rule and the TTLs are in
[API keys](api-keys.md).

## Organizations

```sh
bbraft org create acme
bbraft org invite acme --role member     # prints the code once
bbraft org accept - <invite-code         # the invited person
bbraft org members acme
bbraft org set-member acme bob --role admin --max-active 3
bbraft org remove acme bob               # or yourself, to leave
bbraft org reassign acme SANDBOX_ID carol   # a sandbox of someone who left
```

The roles and what each operation needs are in
[Members and invites](orgs.md#members-and-invites). `accept -` reads the code
from standard input, which keeps it out of the shell history. Install admins
manage accounts [through the API](accounts.md#install-admins); there is no
command for it.

## Environments, secrets and git credentials

An [environment](environments.md) is a named set of variables, secret files and
repositories that sandboxes start with. `ENV` below is an environment name or its
id; an id saves one request. Nothing here changes a sandbox that is running unless
you ask: `env upgrade` and `secrets set` push, and nothing else does.

```sh
bbraft env list                                  # name, version, counts, flags: no values
bbraft env show base                             # names and sizes; --reveal prints the contents
bbraft env create staging
bbraft env var set base API_TOKEN --from-file token.txt
printf %s "$TOKEN" | bbraft env var set base API_TOKEN --from-file -
bbraft env var rm base API_TOKEN
bbraft env var replace base --from-file .env     # the whole .env text
bbraft env secret-file set base .config/sa.json --from-file ./sa.json
bbraft env flags base --pass-github=false        # only the flags you name change
bbraft git credential add github.com --token-file token.txt
bbraft repo list -q web
bbraft env repo add base acme/web --branch main
bbraft env repo set base acme/web --setup-script-file setup.sh
bbraft env upgrade base                          # move sandboxes to the latest version
bbraft new --environment staging --setup-script-file setup.sh --file /home/user/.npmrc=./npmrc
```

**Secret values never come from a flag or an argument.** A variable value, secret
file contents, a git token and a setup script are read from a file
(`--from-file`, `--token-file`, `--setup-script-file`, `--env-file`; `-` is
standard input) or, for one variable or a token, from a prompt that does not echo
it (in a terminal). There is no `--value` or `--token`, so a secret stays out of
the process list and the shell history. One trailing line ending of a variable
value is not part of the value, and standard input can serve one option per
command. The limits are the server's (1 MiB of `.env` text, 2 MiB of secret
files, 4096 bytes of token, 64 KiB per setup script, 32 files and 256 KiB for
`--file`); the CLI refuses what the server would refuse, before any request.

**Values are not printed unless you ask.** The server returns an environment's
contents in plain text; the CLI prints names, paths and sizes, and `--json` has
`"redacted": true` and the same names and sizes. `--reveal` on `env show`,
`env var list`, `env secret-file list`, `env repo list` and `secrets show` prints
what the server holds. Every command that changes an environment prints the
redacted result, never the answer.

| Command | Notes |
|---|---|
| `env var set\|rm\|list\|replace ENV ...` | One variable at a time; `replace` takes the whole `.env` text. Every change writes a version. |
| `env secret-file set\|rm\|list ENV PATH` | `PATH` is relative to `/home/user`; contents must be UTF-8 text. |
| `env repo add\|set\|rm\|list ENV REPO` | `REPO` is a repository id or `owner/name`. `set` changes the base branch, the setup script (`--setup-script-file`, `--no-setup-script`) and `--setup-blocking`. The server takes setup scripts only with the whole list, so `set` reads the environment's repositories and sends them all back: an edit made to them in between is overwritten. |
| `env upgrade ENV [--sandbox ID ...]` | Moves sandboxes on an older version to the latest; running ones get it in place and are not restarted. Waits up to about two minutes. |
| `secrets set [--env-file F] [--secret-file REMOTE=LOCAL ...] [--clear-env] [--clear-secret-files]` | Replaces the default environment's variables and/or files and pushes them to running sandboxes. The server replaces both at once; **a member you do not give is read and sent back, so an edit made to it between the read and the write is overwritten.** Give both members and nothing is read. |
| `git credential add HOST [--username U] [--token-file F]` | One credential per host; a second one replaces the first. The token is stored sealed and no command returns it. |
| `repo list [--sync] [--selected] [-q TEXT] [--all]` / `repo register URL` | List the repositories the account can select (needs a git credential); register one by `https://host/owner/name` for hosts without a listing. |

`env upgrade` and `secrets set` exit `1` with the code `incomplete` (after
printing the result) when a running sandbox did not get the new version, or the
server could not tell: the version is saved, and repeating the command is safe.
`env delete` asks for confirmation in a terminal and needs `--yes` otherwise.
`--no-env` and `--environment` cannot be used together on `new`, `fork`, `run` and
`resume`.

## AI credential profiles

A [credential profile](ai-credentials.md) is a named set of AI API keys and custom
APIs that sandboxes can get. `PROFILE` is an id or a name. `CREDENTIAL` is one of
the ids the API lists (`anthropic-api-key`, `openai-api-key`, ...); the sign-ins
and cloud credentials are refused, as the server never holds them.

```sh
bbraft ai profiles                                    # name, default, keys, custom APIs: no values
bbraft ai profile new work --copy-from default
bbraft ai profile default work                        # sandboxes get it at their next start
bbraft ai profile rename work team
echo "$ANTHROPIC_API_KEY" | bbraft ai profile set-key work anthropic-api-key
bbraft ai profile set-key work openai-api-key --value-file key.txt --keep-current
echo "$STRIPE_KEY" | bbraft ai profile set-api work STRIPE_KEY --base-url https://api.stripe.com/v1
bbraft ai profile rm-key work openai-api-key
bbraft ai profile rm-api work STRIPE_KEY
bbraft ai profile rm work
bbraft ai accounts anthropic-api-key --profile work   # numbered, the one in use marked
echo "$KEY_2" | bbraft ai add-account anthropic-api-key --profile work
bbraft ai switch anthropic-api-key 2 --profile work   # or the last characters of the key
bbraft ai forget-account anthropic-api-key 2 --profile work
```

| Command | Notes |
|---|---|
| `ai profiles` | The profiles you can use, with the credentials they hold and which is your default. |
| `ai profile new NAME [--copy-from PROFILE]` | A name is 1 to 64 letters, digits, dots, underscores or hyphens. `--copy-from` copies the API keys (every account) and custom APIs. |
| `ai profile default PROFILE` / `rename PROFILE NEWNAME` / `rm PROFILE` | `rm` refuses the default profile (`is_default`) and one an environment names (`in_use`). |
| `ai profile set-key PROFILE CREDENTIAL [--keep-current]` | Replaces the key in use. With `--keep-current` the old key stays as another account you can switch back to. |
| `ai profile rm-key PROFILE CREDENTIAL` | Removes the key and its accounts. |
| `ai profile set-api PROFILE NAME --base-url URL` | A custom API: the sandbox gets `NAME` (the secret) and `NAME_BASE_URL`. The URL is public https on the default port with a DNS name. |
| `ai profile rm-api PROFILE NAME` | Removes a custom API. |
| `ai accounts CREDENTIAL [--profile P]` | The accounts of one credential, numbered, with the last characters of each key. |
| `ai switch CREDENTIAL ACCOUNT [--profile P]` | Makes an account the one in use, at once for every sandbox on the profile. `ACCOUNT` is its number, its id or the last characters of its key. |
| `ai add-account CREDENTIAL [--profile P]` | Adds another key without switching to it. |
| `ai forget-account CREDENTIAL ACCOUNT [--profile P]` | Deletes an account. Forgetting the one in use switches to another, or removes the credential when it was the last. |

Without `--profile` the accounts commands use your default profile.

**A secret value never comes from an argument or a flag.** `set-key`, `set-api`
and `add-account` read it from standard input, from `--value-file PATH` (`-` is
standard input) or, in a terminal, from a prompt that does not echo it. A value
on the command line is refused with a message that says so, whatever it holds. One
trailing line ending is not part of the value, and the value must be one token of
printable characters, at most 8192, as the server requires.

**Values are never printed.** The API never returns a key; the lists show only the
last four characters of each (`…1234`; a short key shows none). `--json` prints the
API's answer. The refusals of the server have messages that say what to do:
`not_an_api_key` (a sign-in id), `in_use` and `is_default` (a profile delete) and
`credential_profile_not_found`.

### AI credentials proxy

With the [proxy](ai-credentials.md#proxy-mode) on, sandboxes that pass agent
credentials get placeholders and the proxy's URL, never your keys. These commands
switch it, show what it forwarded and block one sandbox.

```sh
bbraft ai proxy                       # on or off, the price (0) and the URL
bbraft ai proxy on                    # running sandboxes switch at their next start
bbraft ai usage --days 7              # one line per sandbox in the last 7 days
bbraft ai usage bx_23456789           # one sandbox, per day, credential and model
bbraft ai usage --profile work        # the requests made with a profile's keys
bbraft ai block bx_23456789           # refuse its placeholders (403)
bbraft ai unblock bx_23456789
```

| Command | Notes |
|---|---|
| `ai proxy [on\|off]` | Without an argument, shows the switch, the price and the proxy URL; with one, changes the switch. The URL reads "none" while the server's proxy mode is off. |
| `ai usage [--days N] [--profile P]` | Proxied usage of your account, one line per sandbox (deleted ones on one line) with a total. `--days` is 1 to 365 (default 30) and counts today; `--profile` counts the requests made with that profile's credentials. |
| `ai usage ID [--days N]` | One sandbox: whether it holds placeholders, its profile and whether it is blocked, then its usage per UTC day, credential and model. |
| `ai block ID` / `ai unblock ID` | Refuse or accept the sandbox's placeholders, running or stopped, within 5 seconds. No effect on a sandbox with real keys. |

Token counts are what the providers report; a reply that reports none counts a
request and no tokens. `--json` prints the API's answer. A sandbox that is not
yours or does not exist answers `no such sandbox`; a `--profile` you do not have
answers `no such credential profile`.

## Command history, processes and telemetry

```sh
bbraft history list bx_abc12345                      # newest first, 20 a page
bbraft history list bx_abc12345 --mode commands -q make --limit 50
bbraft history list bx_abc12345 --all --json         # every page, one answer
bbraft history show bx_abc12345 cmd_abcdefghjkmn     # the whole record
bbraft history output bx_abc12345 cmd_abcdefghjkmn >build.log
bbraft history output bx_abc12345 cmd_abcdefghjkmn --stream stderr
bbraft ps bx_abc12345                                # processes, busiest first
printf 'x-api-key: %s\n' "$KEY" | bbraft telemetry set https://otlp.example.com --header-file -
bbraft telemetry show
bbraft telemetry delete --yes
```

| Command | Notes |
|---|---|
| `history list SANDBOX [--mode M] [-q TEXT] [--limit N] [--cursor C] [--all]` | The commands and processes of a sandbox, newest first; readable while it is stopped. `--mode` is `sync`, `stream`, `detached`, `process` or `commands` (the first three), repeated or comma-separated. `-q` keeps the command lines that contain the text, in any case (200 characters at most). A page is `--limit` records (1 to 100, default 20); a line on standard error gives the `--cursor` of the next one, `--all` follows them to the last. Fails with `monitoring_off` for a sandbox made with monitoring off. |
| `history show SANDBOX COMMAND` | One record: the whole command line, status, exit code or signal, times and the size of both streams; `output truncated: yes` when part of the output was not kept. |
| `history output SANDBOX COMMAND [--stream stdout\|stderr] [--offset N]` (alias `logs`) | What the command wrote, from the stored output. |
| `ps SANDBOX [--full]` | A running sandbox is asked now (up to 500 processes); a stopped one, or one that cannot answer, gives the last sample kept (the 12 busiest processes, at most 7 days old) and a note on standard error. `HISTORY` is the id of the record that holds a process's output. |
| `telemetry show` | The destination, the **names** of its headers, the last export and the last failure. |
| `telemetry set ENDPOINT [--header-file PATH]... [--header NAME]... [--no-headers]` | Sets the account's one OpenTelemetry destination and tests it ([Telemetry](telemetry.md)). |
| `telemetry delete [--yes]` | Removes the destination and its queued events; `not_found` when none is set. Asks in a terminal, needs `--yes` otherwise. |

**`history output` prints the user's own bytes, as stored.** It asks for the bytes
in base64, so nothing is re-encoded, and writes them to standard output as they
come, with no added newline and nothing else on that stream, also in a pipe or a
file (an error is text on standard error, never a JSON line in the output).
`--json` is the only exception: it prints one `command.logs` answer per page, the
data in base64. The command exits `1` with the code `incomplete`, after printing
what there was, when the output cannot be given whole: part of it was not kept
(the message says how many bytes and where), its last bytes are missing, or the
command is still running (the output so far is printed). The message never holds
output. A read that the server turned away with `rate_limited` is repeated up to
10 times, after the wait the server asks for. `Ctrl-C` ends it with the code
`cancelled`; what was printed stays.

**Command lines and process names are shown with their control characters
escaped** (`\x1b`, `\n`, `\u{202e}`) in every text view, so a name cannot move the
cursor or retitle your terminal. `--json` prints them as the server sent them.

**Telemetry header values are secrets.** They are read from a file of
`Name: value` lines (`--header-file PATH`, `-` is standard input, repeatable;
blank lines and lines that start with `#` are ignored) or, in a terminal, from a
prompt that does not echo (`--header NAME`). There is no flag that takes a value,
so a key stays out of the process list and the shell history, and no command
prints one: the server never returns them, and `show` lists names. The server
replaces all headers at each `set`, so every header the destination should have is
given each time; when none is given and the destination has headers, `set`
refuses (it reads the destination once first, and does not see a change made by
someone else in between) and names them; `--no-headers` drops them on purpose.
`set` prints the saved destination and the result of the test export the server
makes. **A failed test does not undo the save**: the result is printed and the
command exits `1` with the code `test_failed`, the message saying the destination
is saved. A key used from inside a sandbox cannot use these commands (`forbidden`).

## Deletions and data retention

```sh
bbraft snapshot delete 0190a5f0-7c3e-7d2a-9b1e-4f6a8c2d1e30 --yes
bbraft snapshot delete --all bx_abc12345 --yes
bbraft delete bx_abc12345 --yes --wait                # until the VM and disk are erased
bbraft delete bx_abc12345 --yes --wait=gone --wait-timeout 30h
bbraft deletion status bdop_0123456789abcdef0123456789abcdef
bbraft data-retention                                 # show the settings
bbraft data-retention enable                          # counts first, then asks for the phrase
bbraft data-retention snapshots-off on
bbraft data-retention operations --all
```

**Deletions are proved, step by step.** A deleted sandbox or snapshot is gone from the
API at once; its data is erased in the background, and the operation completes only when
every step has proved its part ([Deletion behavior](api.md#deletion-behavior)).
`deletion status OPERATION` prints the operation (`target`, `reason`, `status` and
`stage`, `expected by`, `attempts`) and one row for each step: `memory`, `node` (one per node that
held the sandbox), `output`, `records`, `snapshots`, `caches` and, with a log sink,
`sink`; its `STATUS`, `WAITING` (why a pending step waits: `due`, `time`, `dependency`,
`offline`, `upgrade` or `failed`), `ATTEMPTS`, when it was `DONE` and its `EVIDENCE`:
counts, times and kinds as sorted `key=value` pairs, never a name or a file. `--json`
prints the answer as the server gave it. Only an id of the form `bdop_` and 32 hex digits
is accepted, and the command exits `0` whatever the status: it is a read.

**`delete --wait`.** Plain `--wait` (or `--wait=released`) ends when every `node` step is
done: the VM and its disk are erased from every node that held the sandbox and its place
is free again. This takes minutes; the other steps go on, and the line it prints says
how many are still open. `--wait=gone` ends when the operation is completed, that is,
when every step is proved; the `snapshots` step waits for a collector round, so with the
default grace this takes **about a day**. While it waits the command prints, on standard
error, the time the server expects the deletion to be done and each step that changes.
`--wait-timeout DURATION` (a Go duration such as `90m`) replaces the limit: 30 minutes
for `released`, 48 hours for `gone`. A wait that ends first leaves the deletion running:
a timeout exits `124` with the code `timeout` and a message that names the operation,
Ctrl-C exits `1` with `cancelled`, and `bbraft deletion status OPERATION` shows where it
is. A `blocked` operation (a step waits past its expected time; the server tries it
again by itself) exits `1` with `deletion_blocked`. `--json` prints the last
`deletion.steps` answer. Against a server without the steps route the command says so
once, on standard error, and `--wait` then ends when the operation is completed.
`run` waits for `released` when it deletes its temporary sandbox.

**`snapshot delete`.** One argument: a snapshot id, or with `--all` a sandbox id; an
argument of the wrong kind is refused (exit `2`) before anything is sent. The
confirmation header is always exactly that id. A terminal is asked to confirm; without
one, `--yes` is needed (exit `2` otherwise). It prints one `deleting snapshot ID
(operation ..., status)` line for each snapshot, newest first, or `no snapshots to
delete for SANDBOX`. Forks and saved snapshots made from a deleted snapshot keep the
data they read.

**`data-retention`.** Without a subcommand it shows the three settings. `snapshots-off
on|off` and `monitoring-off on|off` set whether sandboxes created from then on have
snapshots or monitoring off; `disable` turns zero data retention off for the stops that
follow. None of them deletes anything. `enable` does: it deletes every archived sandbox
and saved snapshot of the account now and every sandbox when it stops from then on, and
the deletions accepted stay accepted if it is turned off. It first reads and prints, on
standard error, how many archived sandboxes and saved snapshots that is, and then needs
the phrase `delete archived sandbox data`, typed when it asks (a terminal) or given as
`--confirm "delete archived sandbox data"` (scripts; without a terminal and without
`--confirm` it exits `2` and sends nothing). The phrase must be exact, byte for byte:
no added space, no other case. A typed phrase that is not exact ends with `aborted`
(exit `1`), a `--confirm` that is not exact with a usage error (exit `2`), and in both
nothing at all is sent to the server. `operations` lists the deletions zero data
retention accepted (`--limit` 1 to 200, `--all` follows the pages). A key used from
inside a sandbox cannot use `data-retention` (`forbidden`).

## Limits

```sh
bbraft limits
bbraft limits --all
bbraft limits --json
```

`limits` shows what the account may run, from `GET /api/v1/limits`
([quotas](quotas.md)):

```
ACTIVE SANDBOXES  STARTS LEFT MINUTE  STARTS LEFT HOUR  STARTS LEFT DAY  MACHINE TYPES  MAX TTL  MAX SNAPSHOTS
1/2               3                   19                -                small,default  2h       5
```

A `-` means there is no such cap, and an account without an active cap shows
`1/unlimited`. When a start would be refused now, a `starts blocked:` line says
why. `MAX TTL` and `MAX SNAPSHOTS` are the response's `maxTtlSeconds` and
`maxSnapshots`.

`--all` prints every member of the response as `key: value` lines, with dotted
keys such as `starts.minute.remaining`. `--json` prints the response itself, and
wins over `--all`.

## Shell completion

```sh
source <(bbraft completion bash)                              # bash, this shell
bbraft completion zsh > "${fpath[1]}/_bbraft"                 # zsh
bbraft completion fish > ~/.config/fish/completions/bbraft.fish
```

`bbraft completion SHELL --help` explains how to install each script for good.
Besides commands and flags, completion offers:

- sandbox ids, with their state and name, for `host` (also `list` and `hide`),
  `desktop`, `port open|list|close`, `forward`, `events`, `prompt`,
  `conversations`, `steer`, `interrupt` and `agents install`;
- webhook ids, with their URL, for `webhook rotate` and `webhook remove`;
- event types for `webhook create --event`.
- profile names for `ai profile ...` and `--profile` (and `--copy-from`), credential ids for
  `ai profile set-key|rm-key`, `ai accounts|switch|add-account|forget-account`, and the account
  numbers for `ai switch` and `ai forget-account`.

The ids are read from the API with your saved sign-in; if that fails, nothing is
offered.

## Share codes

`new --from CODE` and `run --from CODE` with a share code (`bsh_...`) print one
line on standard error before the sandbox is created, also with `--json`
(standard output stays pure JSON). It says that the sandbox runs somebody else's
disk with the variables, secret files and git access of your account's default
environment, so code on that disk can read them (see
[Environments](environments.md#a-disk-from-another-account)). The line
names neither the code nor an account. It is not printed when the request names
an environment or asks for `noEnv`; these two commands have no flag for either
yet, so a create that needs one goes through the API.

## Known limits

- No dashboard panel (Phase 1b), and no command for file search or find/replace.
  Detached commands are exposed through status, attach and stop only; what a past
  command printed is read with `history output`, which does not follow a running
  command.
- File reads and writes are limited to 5 MiB inline; use the signed download
  URL for larger files. If the sandbox user removes read permission from
  their own `/home/user` or `/tmp` (for example mode `0111`), file operations
  answer `400 invalid_path`; commands still work.
- `createFolder` with mode `0000` uses a StatFile preflight. A concurrent
  creator between that stat and MakeDir can leave the directory at mode `0000`;
  this race is accepted.
- Stop and resume keep the disk on the same node. There is no cross-node or
  empty-disk fallback. A resume whose retained disk is missing ends in a
  terminal `error` sandbox instead of booting a replacement.
- A saved-snapshot restore pin is held until the restore is ready, a confirmed
  outcome proves the retained disk is settled (a confirmed archived stop or a
  terminal missing-disk stop), or cleanup is confirmed. A cancelled or failed
  HTTP request does not release it early; a lease expiry eventually recovers
  it.
- Signed download and upload tokens are bearer-equivalent secrets. The API role
  omits them from its logs; any access log in front of the API MUST redact the
  receiver token path segment.
