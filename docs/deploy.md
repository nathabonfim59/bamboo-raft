# Deploying several nodes

A bamboo-raft install is **one control plane and any number of KVM nodes**.
This page shows how the pieces fit together and how to add a node on another
host. The Ansible roles and their variables are in
[infra/README.md](../infra/README.md); every flag is in
[server.md](server.md) and [node.md](node.md).

## What runs where

| Piece | Where | Notes |
|---|---|---|
| `bbraft-server` | the control host (inventory group `control`) | the API, the node hub, the lifecycle workers and the command output collector (`logs`) |
| PostgreSQL | the control host only, on loopback | the only database. Nodes never touch it |
| Object store (S3) | anywhere every node and the server can reach | Garage on the control host (`garage` role) or an external service (R2, AWS S3, MinIO, ...) |
| `bbraft-node` | every KVM host (group `nodes`); the control host may be one too | runs the VMs, keeps their disks, uploads and downloads snapshot chunks |

There is one control plane. The server does not run in a primary/secondary
pair (no control-plane HA yet), and nodes have no roles among themselves:
every node is equal and talks only to the server.

### Splitting roles and the logs role

With `-roles all` (the default) one `bbraft-server` process runs everything,
the `logs` role included. If you run the roles as separate processes
([server.md](server.md#roles)), a process with `-roles logs` must exist: it
moves the output of commands from the nodes into the server's store, which is
what the [command history](api.md#command-history) reads.

**An install that splits its roles and upgrades must add `-roles logs`** to
one of its processes (or a new one). Without it the install still runs, but
nobody collects: the output of captured commands stays in the journals on the
nodes, which keep it until their own journal budget is full, and from then on
the history has gaps for the output that was written after that. Output that
is still on a node is not lost until then: starting the `logs` role later
moves it. The `lifecycle` role logs a line per node that has had no collector
for five minutes, and `/healthz` of the `api` role adds a warning line with
a number of nodes (still `200`), so this does not go unnoticed.

The role needs the same database and node gateway settings as the `lifecycle`
role, the object store settings, and room in PostgreSQL's `max_connections` for
its two pools and its three locks, 39 connections in all
([server.md](server.md#logs-role)). Every role's share is in
[Planning numbers](#planning-numbers).

## How nodes and the server talk

- **Nodes dial the server**, on `-node.listen` (default `127.0.0.1:7701`).
  The server never opens a connection to a node, so a node needs no inbound
  port for the control link.
- **Every node has its own token.** The node reads its raw token from a
  0600 file (`-node.token-file`). The server holds only its SHA-256 digest,
  keyed by node id, in the node tokens file (`-node.tokens-file`, role
  variable `bbraft_server_node_tokens`). A node whose id or token is not in
  that file is refused.
- **That tokens file is the node catalog.** There is no other list of nodes
  to edit. Once a node connects, the server polls its capacity (vCPUs,
  memory, disk, images) and stores it in Postgres. That is how placement
  knows which node has room. A changed node setting (a bigger capacity, say)
  reaches the server at the next poll; nodes never share state with each
  other.
- **Data between nodes goes through the object store.** A snapshot taken on
  one node is uploaded as deduplicated 4 MiB chunks; a resume, fork or
  node-loss move on another node downloads them. Nodes never copy disks to
  each other directly.
- **The api role reads command output from the object store.** In a
  split-role install the api role needs the same object store settings as the
  others, or the logs of larger command outputs cannot be read.

### Encryption on the node link

By default the node link carries the token and every RPC **in plain TCP**.
Both binaries therefore refuse a plaintext link address that is not
`localhost`, a loopback IP or a private IP (RFC 1918 or IPv6 ULA).

The link can run over **TLS 1.3** instead, and then any address is allowed:
give the server a certificate with `-node.tls-cert-file` and
`-node.tls-key-file`, and turn `-server.tls` on at every node (with
`-server.tls-ca-file` for a private CA and `-server.tls-server-name` when the
certificate names another host). Turn it on for the server and all its nodes
together: a node speaks either TLS or plaintext, never both. The details are in
[server.md, Node link TLS](server.md#node-link-tls).

Without TLS, a node on another host needs a private, encrypted path to the
server. Pick one of the three below.

## Connecting a node on another host

The examples use `<server>` for the control host and `<node2>` for the new
node.

### Option 1: an SSH tunnel (works anywhere, no extra software)

The node keeps dialing `127.0.0.1:7701`, its own loopback, and an SSH local
forward carries the connection to the server's loopback listener. The
server's `-node.listen` stays at its default `127.0.0.1:7701`.

1. **On `<server>`:** create a user only for the tunnel, with a key that can
   do nothing but forward to the node port. In its `~/.ssh/authorized_keys`:

   ```text
   restrict,port-forwarding,permitopen="127.0.0.1:7701" ssh-ed25519 AAAA... bbraft-tunnel@node2
   ```

   With the `hardening` role, add that user to `hardening_ssh_allow_users`.

2. **On `<node2>`:** a systemd unit that keeps the tunnel up, as a dedicated
   user that owns the key (mode 0600). Pin the server's host key in that
   user's `known_hosts` first.

   ```ini
   # /etc/systemd/system/bbraft-tunnel.service
   [Unit]
   Description=SSH tunnel from bbraft-node to bbraft-server
   After=network-online.target
   Wants=network-online.target
   Before=bbraft-node.service

   [Service]
   User=bbraft-tunnel
   ExecStart=/usr/bin/ssh -N -o ExitOnForwardFailure=yes \
       -o ServerAliveInterval=15 -o ServerAliveCountMax=3 \
       -o StrictHostKeyChecking=yes \
       -L 127.0.0.1:7701:127.0.0.1:7701 bbraft-tunnel@<server>
   Restart=always
   RestartSec=5

   [Install]
   WantedBy=multi-user.target
   ```

3. **The node** keeps `bbraft_node_server_addr: 127.0.0.1:7701`, the default.

If the tunnel drops, the node reconnects by itself once it is back. A drop
shorter than `-lifecycle.node-lost-seconds` (120 s) changes nothing. A
longer one counts as a node loss (see [Node loss](#node-loss-and-partitions)).

**The object store over the same tunnel.** With Garage on the control host
listening on loopback (`garage_s3_bind: 127.0.0.1:3900`), add a second
forward, `-L 127.0.0.1:3900:127.0.0.1:3900`, and a second
`permitopen="127.0.0.1:3900"`. Then give the node the remote S3 settings with
`endpoint: http://127.0.0.1:3900`. An external S3 service needs no tunnel.

### Option 2: Tailscale (the roles' default access path)

The `tailscale` and `hardening` roles already put every host on a tailnet and
admit traffic only from it. A tailnet's IPv4 addresses (100.64.0.0/10) are
**not** private addresses in the sense of the link rule, so they are refused.
Its IPv6 addresses (`tailscale ip -6`, in `fd7a:115c:a1e0::/48`) are ULA and
are accepted. Traffic between tailnet hosts is encrypted by WireGuard.

```yaml
# control host
bbraft_server_node_listen: "[<server tailnet IPv6>]:7701"
# every node, the control host's node included
bbraft_node_server_addr: "[<server tailnet IPv6>]:7701"
```

Allow `tcp:7701` from `tag:bbraft` to `tag:bbraft` in the tailnet policy. For
Garage on the control host, set `garage_s3_bind` to the same IPv6 address
(port 3900), allow `tcp:3900`, and use that endpoint in the nodes' S3
settings.

tailscaled sets up the tailnet address some time after the network is up. When
a listener is on a tailnet address, the `bbraft_server` and `garage` roles
order their unit after `tailscaled.service` and add an `ExecStartPre=` that
waits up to 80 seconds for the address, so a reboot does not start with a
failed bind. Moving Garage to a new address while the server still uses the
old endpoint can log one `gc round aborted` warning; the next round runs
normally.

### Option 3: a private network you already have

A provider's private network (a VLAN or vRack with RFC 1918 addresses) or
your own WireGuard mesh works the same way: bind `-node.listen` to the
server's private address and point `-server.addr` at it. A plain provider
VLAN is not encrypted; use it only if you trust that network.

## Adding a node, step by step

1. **Inventory** (private, gitignored): add the host under `nodes` in
   `inventory/hosts.yml` and give it `host_vars` (see
   [infra/README.md](../infra/README.md#adding-a-node)).
2. **Token:** generate a random token, store it in
   `inventory/secrets/`, give it to the node (`bbraft_node_token_src`), and
   add `{id: <node id>, tokenSha256: <sha256 of the token>}` to
   `bbraft_server_node_tokens`. Set `bbraft_node_id` to that id (it defaults
   to the hostname).
3. **Link:** pick an option above and set `bbraft_node_server_addr`.
4. **Object store:** give the node the same bucket as the server. The
   colocated Garage mode (`bbraft_node_s3_env_file`) works only on the
   Garage host itself. Every other node uses the remote mode:

   ```yaml
   bbraft_node_s3:
     endpoint: http://127.0.0.1:3900   # through the tunnel; or your S3 URL
     region: garage
     bucket: bbraft
     path_style: true
     access_key_id: <key id>
   bbraft_node_s3_secret_access_key: "{{ lookup('file', 'secrets/s3-secret') }}"
   ```

5. **Guest images:** the node needs the same image versions as the others.
   The role installs them from your build.
6. **Apply:** `ansible-playbook site.yml --limit <node2> --tags bbraft`
   (after `--check --diff`). Then redeploy the server
   (`--limit <server> --tags bbraft_server`) so it loads the new token
   digest.
7. **Check:** the server's log shows the node connecting, and placement
   starts using it at once.

## SSH into sandboxes on several nodes

`bbraft ssh` connects straight to the node that runs the sandbox, on that
node's `-node.ssh-ingress-addr` and a port from its `-node.ssh-port-range`
(`bbraft_node_ssh_port_range`, for example `22000-22999`). Each node therefore needs its own reachable ingress address, its
tailnet address with the roles, and the port range allowed in the tailnet
policy.

## Capacity and placement

- Each node reports what it offers: detected CPUs, memory and free disk,
  minus a reserve, or the explicit `-node.capacity-*` values. See
  [node.md, Capacity](node.md#capacity).
- A create or resume goes to one node that has room for the whole sandbox.
  **A VM never spans nodes**: if no single node has the memory, the request
  fails with `503 out_of_capacity`, even when the nodes together have enough.
- A resume prefers the node that still holds the sandbox's disk. Otherwise
  it restores the last snapshot from the object store on another node. A
  fork prefers the source's node.

## Node loss and partitions

A node silent for longer than `-lifecycle.node-lost-seconds` (120 s) is
treated as lost, as long as the server still sees another node. A running
sandbox with a completed snapshot restarts on another node from the last one,
so the work since then is lost: up to about one snapshot interval (60 s by
default). When no other node has room it waits. A running sandbox without any
completed snapshot is `archived` with the reason `node_lost`. Its disk on the lost
node is the only copy, so it can be resumed once that node is back, and only
there. With a single node nothing is ever declared lost: its sandboxes wait for
it.

A node that was only cut off, not dead, would keep running its VMs until it
reconnects. The node's [self-fence](node.md#self-fence)
(`-node.self-fence-seconds`) makes it stop them first. It is off by default in
`bbraft-node`; the Ansible role sets it to 60 when the node has an object
store. Keep it at 74 s or less with the default 120 s
([the rule](server.md#node-loss)).

When the node comes back, the server deletes its copies of the sandboxes that
moved, and anything written to them after their last snapshot is lost. A
sandbox archived as `node_lost` keeps its disk there; if its VM still runs, the
server stops it, and it stays stopped until somebody resumes it. Any other
sandbox that did not move is started again in place if the fence stopped it.
So do not wipe or reinstall a lost node before you have looked at what is still
archived on it.
Keep the link reliable all the same: run the tunnel under systemd as above, and
prefer a stable network to a laptop-grade one.

## Backups

- **Postgres** on the control host holds every account, key, sandbox and
  snapshot record. Back it up.
- **The master key** (`inventory/secrets/master-key`) encrypts secrets in
  Postgres. Without it a restored database is unreadable.
- **The object store** holds the snapshot data. Garage with one node has no
  replication; use an external service or back up its data directory.
- Node disks are working copies. A sandbox with snapshots on can be restored
  from the object store.

## Getting the programs

An install needs `bbraft-server`, `bbraft-node` and a guest image.

- **From a release** (0.6.2 or later; the ones before have only the CLI). The files
  `bbraft-server_<version>_linux_amd64`, `bbraft-node_<version>_linux_amd64` and
  `bbraft-guest_<version>_linux_amd64` are the programs themselves, and `checksums.txt` has their sha256.
  The node role downloads its own:

  ```yaml
  bbraft_node_binary_url: https://github.com/nathabonfim59/bamboo-raft/releases/download/v<version>/bbraft-node_<version>_linux_amd64
  bbraft_node_binary_sha256: "<its line in checksums.txt>"
  ```

  Download the server's file to the machine you run Ansible on, check it with
  `sha256sum -c --ignore-missing checksums.txt` and name it in `bbraft_server_binary_src`. The guest program
  is only for those who build an image of their own; the image has it.
- **From source:** `make configure` and `make build` in a checkout of the release's tag put the programs into
  `bin/`; `sha256sum bin/bbraft-node` is the sum the role asks for.
- **The guest image** is built from source ([Guest image](guest-image.md#host-requirements)), unless the
  release has a `bbraft-image_<id>` file ([Publishing an image](guest-image.md#publishing-an-image) shows how to
  unpack it). Build it once and use the same directory for every node: two builds with one id can differ.

`-version` on each program prints the release it is from.

## Upgrading the server

`bbraft-server` migrates its database by itself: every start applies the
migrations the database does not have yet, in number order, under a PostgreSQL
lock. **Stop every old server process, on every host and in every role, before the
first new one starts and migrates the database**: an old one that goes on working
does not know the new columns, and would start a copy of another account's snapshot
without the [scrub](environments.md#the-scrub) that removes what the other account
left.

**The next redeploy restarts PostgreSQL.** The `postgres` role now sets
`max_connections` to 300 (it was 200): the server's connection budget is larger
than earlier builds counted. Run it before or with the server role
(`--tags bbraft` runs both, in order). PostgreSQL restarts once, a short planned
interruption in which requests that need the database fail. A database you size
by hand is not changed: compare its `max_connections` with the
[budget](#connections-to-postgresql) first.

There is no way back to an older release except a backup. So before an
upgrade that brings new migrations (new files in `internal/db/migrations/`),
try them on a copy:

1. **Back up** the database and keep the master key with it (see
   [Backups](#backups)).
2. **Restore** the backup into a separate, empty database. Put its URL into a
   file with mode 0600.
3. **Run the new version's migrations on the copy**, as below.
4. **Only then upgrade** the live server. Coming from 0.3.1, follow
   [Upgrading from 0.3.1](#upgrading-from-the-previous-release); from 0.1.0,
   [Upgrading from the first release](#upgrading-from-the-first-release).

[`infra/rehearse-upgrade.sh`](../infra/rehearse-upgrade.sh) does steps 1 to 3 in one
go, compares the data before and after, and cleans up. Copy it and the new binary to
the control host, and run it as root with the migration numbers you come from and go
to (0.3.1 is at 13, 0.5.0 and 0.5.1 at 70, 0.6.2 at 78, 0.7.0 at 80):

```sh
./rehearse-upgrade.sh --server-binary /root/bbraft-server.new --from 13 --to 80
```

It only reads the live database. The [upgrade checklist](upgrade-checklist.md) explains
its results. The rest of this section is the same by hand, without the comparison.

The copy gets a PostgreSQL role of its own, which has no rights in the live database:
a rehearsal that reached it by mistake would fail instead of migrating it. (Before
PostgreSQL 15 every role may create tables there, and this protection is missing.)
With the `postgres` role's names (database `bbraft`), as root on the control host:

```sh
umask 077
mkdir /root/rehearsal
cd /root/rehearsal
openssl rand -hex 24 > password
openssl rand -hex 32 > gateway-token
printf "CREATE ROLE bbraft_rehearsal LOGIN PASSWORD '%s';\n" "$(cat password)" | sudo -u postgres psql
printf 'postgres://bbraft_rehearsal:%s@127.0.0.1:5432/bbraft_rehearsal?sslmode=disable\n' "$(cat password)" > database-url
sudo -u postgres pg_dump -Fc bbraft > bbraft.dump
sudo -u postgres createdb -O bbraft_rehearsal bbraft_rehearsal
sudo -u postgres pg_restore --exit-on-error --no-owner --no-acl --role=bbraft_rehearsal -d bbraft_rehearsal < bbraft.dump
```

(`could not change directory` warnings from the `sudo -u postgres` commands are
harmless.)

The `edge` role is the one to start on a copy. Like every role it applies the
migrations at start, and it has no work of its own on the database. Never start
`api`, `lifecycle` or `webhooks` on a copy: they would act on the sandboxes,
snapshots and webhooks the copy lists. With the new version's binary:

```sh
bbraft-server -roles edge \
  -edge.domain on.example.com \
  -edge.listen 127.0.0.1:18443 \
  -edge.tls-mode off \
  -node.gateway-dial 127.0.0.1:1 \
  -node.gateway-token-file /root/rehearsal/gateway-token \
  -database.url-file /root/rehearsal/database-url \
  -secrets.master-key-file /etc/bbraft-server/secrets-master-key
```

- The role refuses to start without `-edge.domain`. Any name does: with
  `-edge.tls-mode off` it asks for no certificate and serves plain HTTP on
  loopback only.
- The gateway address leads nowhere on purpose, and the gateway token is a
  throwaway.
- The master key is the **real** one, and is only read. With another key the start
  fails, as it would on the live database.
- Give it no `-s3.*` flag, and run it in a shell without the server's
  `BBRAFT_*` variables.

The migrations are finished when the process listens on `-edge.listen`. Connect
to the copy with `psql` and ask which one it is at. It must be the newest file's
number:

```sql
SELECT max(version_id) FROM goose_db_version WHERE is_applied;
```

If the process exits with an error instead, find the cause before you upgrade,
and keep the old version running until the rehearsal passes. The server's
message names the migration and PostgreSQL's error code, but not the error text,
because that can hold secrets. The full error is in the PostgreSQL log, and the
query above shows the last migration that was applied.

When you are done, stop the process with Ctrl-C, drop the copy and its role
(`sudo -u postgres dropdb bbraft_rehearsal`, then
`sudo -u postgres dropuser bbraft_rehearsal`) and delete the rehearsal directory
(`/root/rehearsal` above): it holds a dump of the database.

## Upgrading a node

Running VMs survive an upgrade of `bbraft-node`: stopping the service leaves them
running, and the new node takes each one over after it has proven that the VM is
its own ([Restart](node.md#restart)). While the service restarts, commands, file
transfers and attached streams through it break; detached commands keep running.

**A VM that the node cannot take over stops, and keeps its disk.** The node
reports it as failed, and the server archives its sandbox with the reason
`vm_failed` ([Failed VMs](server.md#failed-vms)). The same happens to every
running sandbox when the host reboots. Its processes are gone, and so is what
they had not yet written to disk, as after a power cut. The server does not
start it again by itself: `bbraft resume ID` boots the same disk.

**This needs a server of 0.5.0 or newer.** An older one sets such a sandbox to
`error` and deletes the VM with its disk. Upgrade the server before the node, and
until then treat every running sandbox as one you can lose.

- **Stop the sandboxes whose work must not be cut off** (`bbraft stop ID`). A
  stopped sandbox has no process to take over, and its disk is written out
  cleanly. Resume it afterwards. Without an object store a stopped sandbox is
  deleted after seven days, and so is one the server archived
  ([retention](server.md#auto-stop-and-stopped-disk-retention)).
- **Use tags.** `ansible-playbook site.yml` without `--tags` also runs the host
  baseline, which reboots the host when a newer kernel is installed. Run
  `--tags bbraft_server` and `--tags bbraft_node`.
- **Keep every installed guest image.** The node refuses to start when the image
  of a running VM is missing. The role never removes one; don't do it by hand.
- **Don't go back to an older node version** while VMs started by the newer one
  are running: the older one may not recognize them. Fix forward instead. If you
  have to go back, first stop every sandbox on the node and wait until none is
  starting there. An older build opens the network of a VM that still waits for its
  [environment](environments.md) or for the removal of what another one left on its
  disk, and a VM that the newer build started has no variables there. Stopping and
  resuming a sandbox repairs it. One whose environment passes something needs a node
  of the newer build for that.

A sandbox that stays in `archiving` afterwards has a VM the node could not prove
stopped. When the reason is a jail record of another attempt on the node, the
server's retries keep failing, and the sandbox stays in its stop, until an
operator resolves that record ([Operator cleanup](node.md#operator-cleanup)).

## Upgrading from the previous release

This is the way to 0.7.0, whose database is at migration 80, from 0.2.0, 0.3.0 or 0.3.1 (all at 13)
from 0.5.0 or 0.5.1 (both at 70) and from 0.6.2 (78). An inventory from any of them still works: every
new role variable has a default, and the new parts stay off until you set them. Work through the
[upgrade checklist](upgrade-checklist.md): it has these steps with what to see after each, and
when to stop. In short:

1. **Rehearse** the migrations on a copy of the database, `--from 13 --to 80`, `--from 70 --to 80` or
   `--from 78 --to 80`
   ([Upgrading the server](#upgrading-the-server)).
2. **Give PostgreSQL 300 connections or more.** That is the `postgres` role's default now; raise
   `postgres_max_connections` if your inventory sets less. Run
   `ansible-playbook site.yml --tags postgres` (it restarts PostgreSQL). 0.6.2 and later hold more database
   connections than 0.3.1: the `bbraft_server` role adds up what its roles can open and
   **stops the play before installing** when PostgreSQL allows fewer (the old
   default of 200 is not enough on large hosts that run every role). `psql` must be installed on the control host
   for that check, or give `bbraft_server_postgres_max_connections` yourself
   ([Connections to PostgreSQL](#connections-to-postgresql)).
3. **Get** the new binaries ([Getting the programs](#getting-the-programs)), build the
   `ubuntu-24.04-v8` guest image, add it to
   `bbraft_node_images` next to the one you have, and name the default:

   ```yaml
   bbraft_node_images:
     - "{{ (playbook_dir ~ '/../../images/out/ubuntu-24.04-v1') | realpath }}"
     - "{{ (playbook_dir ~ '/../../images/out/ubuntu-24.04-v8') | realpath }}"
   bbraft_node_default_image: ubuntu-24.04-v8
   ```

   Keep every image a sandbox still uses (the node refuses to start without it). The role refuses
   a path with `..`, so write one relative to the playbook with `| realpath`.
4. **Upgrade the server first** (`--tags bbraft_server`), **then each node**
   (`--tags bbraft_node`), always with tags: without them the host baseline can reboot the host.
   A newer node under an older server is not supported, and a server from 0.5.0 on keeps the disk
   of a VM its node could not take over ([Upgrading a node](#upgrading-a-node)).
5. **The way back** is the same as from 0.1.0: until the node is upgraded, restore the dump of step 7
   of the checklist ([The way back](upgrade-checklist.md#the-way-back)).

Nothing in the roles asks an upgrading install for a new required variable. Sandboxes made before
the upgrade keep their old image (no agent server, desktop or `bbraft prompt` in them): create new
ones.

What is different for an install at 0.5.0, 0.5.1 or 0.6.2, and what 0.7.0 adds, is in
[What this version adds](upgrade-checklist.md#what-this-version-adds).

### New settings since the previous release

The table is for an install at 0.3.1. One at 0.5.0 or later has all of it already; the four settings
0.6.2 added are in [What this version adds](upgrade-checklist.md#what-this-version-adds).

Role variables are in the roles' `defaults/main.yml` and READMEs; each renders the flag next to it
(every flag also reads `BBRAFT_*`: dots and dashes become underscores, upper-cased). **Must set** says
whether an upgrading install has to set it.

| Role variable | Flag | Default | Must set |
|---|---|---|---|
| `postgres_max_connections` | (PostgreSQL's `max_connections`) | `300` (was `200`) | **Yes, if your inventory sets less than 300** |
| `bbraft_server_roles` | `-roles` | `all`; also `edge`, `webhooks`, `logs` (the collector, in `all`) | No |
| `bbraft_server_connections_check`, `_postgres_max_connections`, `_postgres_reserved_connections`, `_connections_other`, `_pool_cpus` | none (the role's check) | check on; read with `psql`; reserve 3; other 0; CPUs from `nproc` | No; set the second one when the control host has no `psql` |
| `bbraft_server_nodes`, `_gomemlimit_mib`, `_memory_max_mib`, `_sync_memory_mib` | `-commands.sync-memory-mib`, `GOMEMLIMIT` and `MemoryMax` of the unit | 4 nodes, 256 MiB sync memory, limits computed (896 and 1152 MiB) | No; the unit now has a memory limit, check it against your server's size |
| `bbraft_server_logs_hourly_budget_mib`, `_spool_max_mib`, `_command_retention_days`, `_process_retention_hours`, `_agent_result_retention_days` | `-logs.*` | 0 (the collector's own: 10 MiB, 2 without an object store), 256, 90, 72, 7 | No |
| `bbraft_server_logs_loki_url`, `_tenant`, `_output`, `_retention`, `_queue_mib` | `-logs.loki-*` | off | No |
| `bbraft_server_setup_timeout_seconds` | `-lifecycle.setup-timeout-seconds` | `3600` | No |
| `bbraft_server_lifecycle_rebalance` | `-lifecycle.rebalance` | `false` | No |
| `bbraft_server_api_snapshot_download` | `-api.snapshot-download` | `false` | No; read [what it shows tenants](api.md#signed-urls-of-a-snapshot) first |
| `bbraft_server_lifecycle_memory_snapshots`, `_memory_expiry` | `-lifecycle.memory-snapshots`, `-lifecycle.memory-expiry` | `false`, `72h` | No |
| `bbraft_server_pool_size`, `_pool_max_age`, `_pool_interval`, `_pool_agents`, `_pool_agents_timeout` | `-pool.*` | off, `24h`, `10s`, none, `10m` | No |
| `bbraft_server_edge_*` (domain, url port, listen, api host and upstream, TLS mode, certificate and key, ACME directory, email and CA, DNS provider, DNSimple token, challenge server URL, nameservers) | `-edge.*` | all empty: edge off | No; needed only for hosted ports and the desktop |
| `bbraft_server_webhooks_allow_private_targets`, `_webhooks_ca_src` | `-webhooks.allow-private-targets`, `-webhooks.ca-file` | `false`, none | No |
| `bbraft_server_quota_profiles_src`, `_quota_default_profile` | `-quota.profiles-file`, `-quota.default-profile` | none, `unlimited` | No |
| `bbraft_server_agents_catalog_src` | `-agents.catalog-file` | the catalog built in | No |
| `bbraft_server_telemetry_allow_private_targets`, `_telemetry_ca_src` | `-telemetry.allow-private-targets`, `-telemetry.ca-file` | `false`, none | No |
| `bbraft_server_trusted_proxies`, `_ip_rate_limit`, `_ip_rate_limit_tracked` | `-server.trusted-proxies`, `-server.ip-rate-limit`, `-server.ip-rate-limit-tracked` | none, `10000` a minute, `100000` | Only behind `tailscale serve` or another proxy on the host: set `["127.0.0.1/32"]` |
| none | `-server.event-streams-per-account`, `-server.event-streams-max` | the server's own | No (not rendered by the role) |
| none | `-aiproxy.listen`, `-aiproxy.tls-cert-file`, `-aiproxy.tls-key-file`, `-aiproxy.guest-url`, `-aiproxy.placeholder-key-file`, `-aiproxy.allow-private-custom-apis`, `-aiproxy.test-origins` (`BBRAFT_AIPROXY_*`) | off | No; the credentials proxy is a server role the Ansible role does not install: [ai-proxy.md](ai-proxy.md) |
| none | `BBRAFT_AGENTS_DENY` (server environment) | none | No; the server refuses to start when it names a harness `-pool.agents` installs |
| `bbraft_node_server_tls`, `_server_tls_ca_file`, `_server_tls_server_name` | `-server.tls`, `-server.tls-ca-file`, `-server.tls-server-name` | `false`, system roots, host of the address | No |
| `bbraft_node_raw_port_range` | `-node.raw-port-range` | empty: raw ports off | No |
| `bbraft_node_port_streams_per_vm`, `_port_streams`, `_port_mark`, `_health_interval` | `-node.port-streams-per-vm`, `-node.port-streams`, `-node.port-mark`, `-node.health-interval` | `256`, `4096`, `0x6262`, `15s` | No |
| `bbraft_node_self_fence_seconds` | `-node.self-fence-seconds` | `60` with an object store, else `0` | **Check it** if you have an object store and one node ([below](#turning-on-new-parts-afterwards)) |
| `bbraft_node_lazy_fetch_parallel`, `_lazy_fetch_timeout`, `_read_order_window`, `_lazy_reconnect_seconds` | `-node.lazy-fetch-parallel`, `-node.lazy-fetch-timeout`, `-node.read-order-window`, `-node.lazy-reconnect-seconds` | `8`, `2m`, `30s`, `60` | No |
| `bbraft_node_output_journal_max`, `_output_journal_max_per_sandbox` | `-node.output-journal-max`, `-node.output-journal-max-per-sandbox` | 4 GiB, 0 (a quarter of the total) | No; leave the disk room |
| `bbraft_node_memory_snapshots_max`, `_memory_dir`, `_swap`, `_allow_plain_swap` | `-node.memory-snapshots-max` | `0`: off | No |
| `bbraft_node_aiproxy_forward`, `_aiproxy_port`, `_aiproxy_server_name`, `_aiproxy_ca_file`, `_aiproxy_max_conns`, `_aiproxy_max_conns_per_source`, `_aiproxy_idle_timeout`, `_aiproxy_dial_timeout` | `-node.aiproxy-*` | empty: off; port `8480`, 256, 16, `5m`, `10s` | No |
| `hardening_vm_forward_ports` | none (an nftables accept per entry) | `[]` | Only with `bbraft_node_aiproxy_forward` on a hardened host |
| `swap_encrypt`, `swap_convert_with_running_vms`, `swap_reserve_mib` | none (the `swap` role) | `true`, `false`, `0` | No; applies only when you run the host baseline |

The first row is the only one the upgrade cannot skip: run the `postgres` role also when you change nothing.

## Upgrading from the first release

0.1.0 is the single-node release, with the database at migration 6. You can go
straight to the current version. An inventory from 0.1.0 still works: every new
role variable has a default, and the object store, the edge, raw ports and TLS
on the node link stay off until you set them. **Upgrade first and turn new parts
on later**, one at a time. Work through the [upgrade checklist](upgrade-checklist.md):
it has these steps with what to see after each, and when to stop.

The migrations are tested on a database a 0.1.0 server created, filled with made-up
rows. Only a rehearsal shows that they work on yours. Taking over VMs
that a real 0.1.0 node started is covered by unit tests of the old command line,
not by a run with both versions. Once the server is upgraded (step 6), a VM that
is not taken over keeps its disk and loses only its processes. Until then the old
server still deletes it, so do stop what you cannot lose.

1. **Rehearse** the migrations on a copy of the database
   ([Upgrading the server](#upgrading-the-server)).
2. **Build** the new binaries and the `ubuntu-24.04-v8` guest image
   ([Guest image](guest-image.md)). In the node's inventory add the new image,
   keep the old one, and name the default. Without a name the first id in
   alphabetical order is the default, which is still `v1`:

   ```yaml
   bbraft_node_images:
     - "{{ (playbook_dir ~ '/../../images/out/ubuntu-24.04-v1') | realpath }}"
     - "{{ (playbook_dir ~ '/../../images/out/ubuntu-24.04-v8') | realpath }}"
   bbraft_node_default_image: ubuntu-24.04-v8
   ```

   Install the node binary and the `v8` image together, from the same build. A node
   from before `v7` skips that image, and a node of this version needs the agent in
   it to read snapshots, remove SSH keys, wipe a creator's logins and refuse a key
   port forwarding.

3. **Preview** both roles:
   `ansible-playbook site.yml --tags bbraft_server,bbraft_node --check --diff`.
4. **Wait for running work to end**, and stop the sandboxes you cannot lose. This
   query lists the running ones of every account:

   ```sql
   SELECT id, name, state FROM sandboxes
   WHERE deleted_at IS NULL AND state IN ('provisioning', 'ready', 'idle', 'running', 'archiving');
   ```

5. **Save the old server, stop it and take the final backup.** The role replaces the
   binary, the unit and the configuration, and going back needs them. After the stop
   nothing changes the database. A 0.1.0 node keeps its VMs running meanwhile.

   ```sh
   umask 077
   mkdir /root/before-upgrade
   cp -a /usr/local/bin/bbraft-server /etc/systemd/system/bbraft-server.service /root/before-upgrade/
   cp -a /etc/bbraft-server /root/before-upgrade/config
   systemctl stop bbraft-server
   sudo -u postgres pg_dump -Fc bbraft > /root/bbraft-before-upgrade.dump
   ```

   Rehearse this dump too (`--dump`, with a `--time-limit`) before you go on: it is what
   going back depends on.

6. **Upgrade the server:** `ansible-playbook site.yml --tags bbraft_server`. It
   migrates the database and starts. Check `journalctl -u bbraft-server`, and that
   `SELECT max(version_id) FROM goose_db_version WHERE is_applied;` answers the
   newest file's number. The old node reconnects and keeps working; what needs the
   new node is refused until step 7.
7. **Upgrade the node:** `ansible-playbook site.yml --tags bbraft_node`. The first
   run copies the new image, which takes a while; the restart comes at the end. If
   the new node does not start, its VMs keep running and the server leaves them
   alone while the node is away: read the node's log, fix the cause and start it.
8. **Check the node.** `journalctl -u bbraft-node` shows `node: manager ready` with
   the number of VMs and `default_image`, then `bbraft-node ready`. No line may say
   `jailed vm process failed verification`.
9. **Check the sandboxes** after two minutes, when the server has compared its list
   with the node's: the query of step 4 lists the same ones, and
   `bbraft exec ID -- true` works on one that kept running. One that is missing
   was not taken over: it is `archived` with the reason `vm_failed`. Resume it and
   the ones you stopped, and create a new one.

If the server does not start in step 6, its message says why
([the messages](server.md#shutdown)). Up to that point you can go back: restore
the dump of step 5 into a new, empty database, and install the old server's files
again with that database's URL ([The way back](upgrade-checklist.md#the-way-back)). The
node was not touched yet.

**Sandboxes made before the upgrade keep their old image**, also after a stop and
resume, and so do their snapshots and forks. They have no desktop, no
`bbraft forward`, no `host` command inside, and hosted ports only reach services
that listen on all interfaces, not `--localhost` ones. Create a new sandbox to
get these.

### Turning on new parts afterwards

- **The request limit is on from the start:** 10000 requests per minute for each
  client address. Behind `tailscale serve` or another proxy on the same host, all
  clients share one address and so one limit. Set
  `bbraft_server_trusted_proxies: ["127.0.0.1/32"]`
  ([Trusted proxies](quotas.md#trusted-proxies)).
- **Object store:** give the server and every node the same bucket
  ([Object storage](../infra/README.md#object-storage)). It changes two things:
  - Stopped sandboxes are no longer deleted after seven days. Their **disks expire
    14 days after the stop** instead, also when no snapshot of them was ever
    stored. If you had turned the old deletion off, set
    `bbraft_server_data_retention_seconds: 0` before you turn the store on, or
    everything stopped for longer than that goes in the first minutes.
  - The node role turns the [self-fence](node.md#self-fence) on: a node that does
    not hear from the server for 60 seconds kills its running VMs. They start again
    by themselves when the server is back, but their processes are gone. With one
    node nothing could be moved anyway, so set `bbraft_node_self_fence_seconds: 0`
    until you add a second one. Otherwise keep server restarts short.
- **Hosted ports and the desktop** need the edge, a domain and a certificate:
  [edge.md](edge.md#deployment-layouts).
- **Raw ports** need `bbraft_node_raw_port_range`, outside the SSH range, and the
  same range open in your firewall or tailnet policy.
- **A log sink** to search logs across sandboxes and servers: see below.

### Log sink

The server can copy its audit lines, the sandboxes' lifecycle events and,
if you choose, the output of commands to a Loki-compatible store. parkana is
the one it is tested against: a single binary that keeps its data as files on
a local disk (or in a bucket) and deletes it by age. Run it on the control host
or on a private network next to it, never on a public address (its default,
`-http.addr :3100`, listens on every interface: give it a loopback or private
address): it has no authentication, and the server refuses a URL with user
information. Configure
the retention in parkana, then give the server the same value:

```yaml
bbraft_server_logs_loki_url: "http://127.0.0.1:3100"
bbraft_server_logs_loki_retention: "720h"   # the same as the store's retention
bbraft_server_logs_loki_output: true        # also command output (optional)
```

Set the retention on every server process that runs the `api` or `lifecycle`
role, even one without the URL: a deletion of a sandbox whose output was shipped
waits until that copy has aged out of the store (the retention plus two hours
after the last output), so with output shipped, a deletion takes at least that
long to complete. A deletion waits for the larger of the retention set when the
output was shipped and the one set when the deletion was accepted. To raise the
store's retention, raise the setting first; deletions accepted before still
complete under the old value, while the store keeps their copy longer. The copy is best effort: entries wait in
the server's memory (64 MiB by default, `bbraft_server_logs_loki_queue_mib`,
on top of the numbers below) while the store is away, and a restart drops what
was waiting. What is shipped and what never is: [server.md](server.md#log-sink).

## Planning numbers

Two things are sized once for the control host and then forgotten until the
install grows: the memory of the `bbraft-server` process and the connections it
opens to PostgreSQL. The Ansible role takes defaults from the numbers below and
checks the second one before it installs
([bbraft_server](../infra/ansible/roles/bbraft_server/README.md)).

### Memory of the server process

The largest consumer is the **log collector** (`logs` role), which holds the
output of commands that it moves from the nodes into the store, and next to it
the answers of synchronous commands in the `api` role
([`-commands.sync-memory-mib`](server.md#commands-and-limits)). Peak resident
memory of one `-roles all` process, measured on a host with 8 CPUs with 16
commands at a time on every node, each writing output that does not compress. Every
figure is **one run**, in MiB; a different host, object store or output may
differ by a fifth or more, so treat them as the order of magnitude:

| Situation | 1 node | 4 nodes | 8 nodes |
|---|---|---|---|
| idle | 31 | 33 | 35 |
| collecting output | 129 | 209 | 340 |
| collecting, the object store hangs for 100 s | 140 | 271 | 357 |
| collecting, catching up on a backlog | 150 | 285 | 431 |
| collecting, and 32 sync answers of 8 MiB at once | 413 | 583 | 914 |
| the 32 sync answers alone, no collector | 460 | | |

The rule that comes out of it: about 100 MiB plus 30 MiB for each node that has
commands running, for the collector, and the answers' budget (256 MiB by
default) on top of it when many commands print megabytes at once. A server whose
nodes are idle uses a few tens of MiB.

The role turns this into two limits of the unit, unless you set them:

- `GOMEMLIMIT`: `128 + 40 × nodes + 2.25 × sync` MiB, rounded up to 64. It makes
  the Go runtime collect harder before the limit instead of growing to it. It is
  not a hard limit.
- `MemoryMax`: 1.25 × that, rounded up to 64. systemd's hard limit, above which
  the kernel kills the process. A kill is the last resort, and the units restart.

| Nodes | `-commands.sync-memory-mib` | `GOMEMLIMIT` | `MemoryMax` |
|---|---|---|---|
| 1 | 256 | 768 | 960 |
| 4 (default) | 256 | 896 | 1152 |
| 8 | 256 | 1024 | 1280 |
| 4 | 512 | 1472 | 1856 |

Every figure of the first table is below its row of this one. If the server runs
on a host with the VMs, remember that the VMs' memory is on top of this, and that
`MemoryMax` of the server is not a limit on them. Set
`bbraft_server_nodes`, `bbraft_server_sync_memory_mib` and, to override the
formula, `bbraft_server_gomemlimit_mib` and `bbraft_server_memory_max_mib`.

### Connections to PostgreSQL

Each role has a pool of the larger of 4 and the CPUs of the host, some have a
second pool of a fixed size, and some hold more connections outside them.
`-roles all` on 8 CPUs may hold **153** connections (162 with the edge, 164 with
ACME), more than PostgreSQL's default `max_connections` of 100. The `postgres`
role sets 300; a split install adds the
rows of [server.md](server.md#database-connections) for the roles of each
process and, for several processes, adds the processes. Add 3 for PostgreSQL's
own reserve and whatever else connects (backups, `psql`, other tools). The
`bbraft_server` role reads `max_connections` before it installs and refuses
when the roles it enables do not fit, naming every role's count. To make it fit
without raising the limit, put `pool_max_conns=N` in the database URL.

## What has been tested

The two-node end-to-end test (`deploy/dev/e2e-p2.sh`) runs the server, Garage
and two nodes on one KVM host, linked over loopback. It covers resume on
another node, fork, saved snapshots, `count`, node loss and eviction. The
link options above use only the address rules and the standard tools
described here. The tunnel and Tailscale setups are not part of that test.

The memory table was measured once, one run for each figure, on a test host
with 8 CPUs; the connection counts are read from the code and checked by the
role's tests, with a stand-in for `psql`. Neither has been checked on a
production-sized install. The role's tests never touch a real host.
