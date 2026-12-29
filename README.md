# bamboo-raft

Self-hosted persistent Linux VMs for AI agents. bamboo-raft runs each sandbox
as a jailed QEMU/KVM virtual machine and gives agents an HTTP API and a CLI to
create sandboxes, run commands, move files, SSH in, stop, resume and snapshot
them.

**Status: 0.7.0, several nodes.** One control plane, any number of KVM nodes,
an S3-compatible object store for snapshots, HTTPS URLs for what runs inside a
sandbox, and coding agents that run in it. See
[What works](#what-works) and [Not yet](#not-yet).

## Components

| binary | role |
|---|---|
| `bbraft-server` | control plane: `/api/v1` and `/api/bbraft`, PostgreSQL, node hub |
| `bbraft-node` | one per KVM host: runs QEMU VMs and dials the server |
| `bbraft-guest` | inside every VM: exec, files, freeze/thaw, over gRPC on vsock |
| `bbraft` | the CLI |

Nodes dial the server; the server never opens connections to nodes. Guests
never hold platform credentials.

## Install the CLI

Linux and macOS:

```sh
curl -fsSL https://github.com/nathabonfim59/bamboo-raft/releases/latest/download/install.sh | sh
```

Windows (PowerShell):

```powershell
irm https://github.com/nathabonfim59/bamboo-raft/releases/latest/download/install.ps1 | iex
```

Then `bbraft login` asks for the API URL and key your admin gave you; see
[Get started](docs/get-started.md). The installers check the download against
the release's `checksums.txt` and put one file in place: `~/.local/bin/bbraft`
(`/usr/local/bin` as root; `--dir` and `--version X.Y.Z` after `sh -s --`), or
`%LOCALAPPDATA%\Programs\bbraft\bbraft.exe`, added to your PATH. Read them
first if you prefer: they are short, in
[scripts/install](scripts/install/install.sh). They need a release of 0.3.1 or later, which 0.7.0 is.

Or pick a file from a
[release](https://github.com/nathabonfim59/bamboo-raft/releases) yourself:

| platform | file |
|---|---|
| Linux, any distribution | `bbraft_<version>_linux_amd64.tar.gz`, `_arm64.tar.gz`: one static binary |
| Debian, Ubuntu | `bbraft_<version>_amd64.deb`, `_arm64.deb`: `sudo apt install ./bbraft_*.deb` |
| Fedora, RHEL | `bbraft-<version>-1.x86_64.rpm`, `.aarch64.rpm`: `sudo dnf install ./bbraft-*.rpm` |
| Arch Linux | `bbraft-<version>-1-x86_64.pkg.tar.zst`, `-aarch64`: `sudo pacman -U bbraft-*.pkg.tar.zst` |
| macOS | `bbraft_<version>_macos_universal.tar.gz`: one binary for Intel and Apple silicon |
| Windows | `bbraft_<version>_windows_amd64.zip`, `_arm64.zip` |

`checksums.txt` holds the SHA-256 of every file. The macOS and Windows
binaries are not signed: on macOS, clear the download quarantine with
`xattr -d com.apple.quarantine bbraft`. The server and node are installed with the
[Ansible roles](infra/README.md); releases from 0.6.2 on carry their programs too
([Getting the programs](docs/deploy.md#getting-the-programs)).

## Build

```sh
make configure # Go, protoc and Ansible, pinned; needs mise
make build     # every cmd/* into bin/
make check     # gofmt, go mod tidy, go vet, staticcheck, go test -race
```

The guest image is built with mkosi (`make -C images image`, see
[docs/guest-image.md](docs/guest-image.md)).

## Documentation

The documentation site is **[nathabonfim59.github.io/bamboo-raft](https://nathabonfim59.github.io/bamboo-raft/)**,
with the [HTTP API reference](https://nathabonfim59.github.io/bamboo-raft/api-reference/http/). It is
built from the Markdown below, read in place:

- [docs/server.md](docs/server.md): running `bbraft-server`
- [docs/node.md](docs/node.md): running `bbraft-node` on a KVM host
- [docs/deploy.md](docs/deploy.md): several nodes, the node link (SSH
  tunnel, Tailscale or a private network), tokens, backups, upgrades
- [docs/upgrade-checklist.md](docs/upgrade-checklist.md): from 0.2.0, 0.3.x, 0.5.x or 0.6.2
  to 0.7.0 (0.1.0 too), with a rehearsal on a copy of the database
- [docs/edge.md](docs/edge.md): hosted ports and desktops over HTTPS
- [docs/webhooks.md](docs/webhooks.md): webhooks and how to verify them
- [docs/quotas.md](docs/quotas.md): account quotas and the request limit
- [docs/environments.md](docs/environments.md): environments, their versions
  and the dotenv rules, git credentials, and what the master key protects
- [docs/telemetry.md](docs/telemetry.md): sending metrics and events to an
  OpenTelemetry receiver
- [docs/data-retention.md](docs/data-retention.md): what is kept, what a
  deletion erases and proves, and the account's retention settings
- [docs/memory-snapshots.md](docs/memory-snapshots.md): keeping a sandbox's
  memory at a stop, its rules and what it cannot protect
- [docs/guest-image.md](docs/guest-image.md): the guest image
- [docs/integrated-agents.md](docs/integrated-agents.md): coding agents in a
  sandbox, with [docs/ai-proxy.md](docs/ai-proxy.md) and
  [docs/computer-use.md](docs/computer-use.md)
- [docs/api-keys.md](docs/api-keys.md): scoped API keys
- [docs/cli.md](docs/cli.md): the `bbraft` CLI
- [docs/api.md](docs/api.md): API behavior; the schemas are
  [api/bbraft-v1.yaml](api/bbraft-v1.yaml) and
  [api/bbraft-ext.yaml](api/bbraft-ext.yaml)
- [docs/windows-hyperv-node.md](docs/windows-hyperv-node.md): a development
  node in Hyper-V
- [infra/](infra/README.md): Ansible roles for hosts
- [infra/usb/](infra/usb/README.md): the install stick, Debian 13 on a new
  node and onto the tailnet with no typing (one pick from a list when the stick holds several nodes)
- [docs/e2e-smoke.md](docs/e2e-smoke.md): end-to-end tests

## What works

- **Sandboxes on several KVM nodes**: create from the base image, a saved
  snapshot or a share code, list (filters, cursor), info, rename, extend,
  delete, auto-stop. `new --from <snapshot> --count <n>` creates a batch
  spread over the nodes. Placement ranks nodes by free capacity and disk.
- **Stop and resume**: the disk is kept on its node and grown on resume.
  With an object store, a resume restores the last snapshot on another node
  when the disk's node is full or gone. Stopped sandboxes free their CPU and
  memory.
- **Crashes keep the disk**: a sandbox whose VM fails or whose host reboots is
  stopped with a reason and keeps its disk; a resume boots it again.
- **Lazy restore**: a sandbox restored on another node boots at once and
  fetches its disk from the object store in the background (`hydrated`,
  `hydratedAt` and `hydration` in the API). The order the guest first reads
  its disk is learned and prefetched on the next restore, and placement
  prefers nodes whose cache already holds the snapshot.
- **Object-store snapshots**: running sandboxes snapshot periodically into an
  S3-compatible store (Garage has an Ansible role), deduplicated in 4 MiB
  chunks; a stop writes a final snapshot. Snapshot lists in the API and CLI.
- **Fork and recover**: fork a running or stopped sandbox into a new one;
  power-cycle a sandbox whose guest agent stopped answering, keeping its disk.
- **Node loss**: the sandboxes of a node unreachable past a grace period move
  to other nodes from their last snapshot. A node cut off from the server
  stops its own VMs first (self-fence), so a moved sandbox never runs twice.
- **TLS on the node link**: nodes can dial the server over TLS, so a node
  may reach the control plane over any network.
- **Rebalancing (opt-in)**: a create that fits no single node can make room
  by moving stopped sandboxes.
- **Retention and cleanup**: stored data of archived sandboxes expires after a
  configurable period, unreachable chunks are garbage collected, and a node
  low on disk evicts stopped disks that are safe in the store.
- **Commands**: synchronous, streamed and detached (status, attach with
  heartbeats and reconnect, kill).
- **Files**: read/write (5 MiB inline), list, info, mkdir, move, chmod,
  delete, raw reads up to 50 MiB, signed upload and download URLs, `bbraft push`. Search by name,
  find text and replace text across files are in the API
  ([docs/api.md](docs/api.md)); the CLI has no command for them yet.
- **SSH**: `bbraft ssh` and `bbraft scp`, with a managed key and a pinned host
  key.
- **Hosted ports**: `bbraft host ID PORT` gives a service in a sandbox an HTTPS
  URL, private by default (access link and cookie) or public, WebSockets
  included. It needs the `edge` role, a domain of your own with a wildcard DNS
  record, and a certificate: your own, or from an ACME authority through
  DNSimple. The ACME path is tested only against a test authority so far. A
  process inside a sandbox can host and list its own ports, and `/api/v1` lists and
  unhosts them ([docs/edge.md](docs/edge.md)).
- **Desktop and browser views**: `bbraft desktop ID` opens the sandbox's Linux
  desktop in your browser as an H.264 video stream (WebCodecs), with noVNC at
  `?vnc=1` and as an automatic fallback ([docs/desktop-stream.md](docs/desktop-stream.md)).
  The desktop has a window manager, a terminal and Chromium; `bbraft browser ID`
  shows Chromium alone. Hosting them needs the edge; with `--forward` they open
  through SSH without a domain ([docs/edge.md](docs/edge.md#without-an-edge-domain)).
- **Integrated agents**: `bbraft prompt` runs a coding agent (Claude Code,
  Codex, OpenCode, pi, Kimi Code, Mistral Vibe or Prime Agent) inside the
  sandbox. Conversations persist, can run in parallel, and can switch harness;
  you can steer and interrupt them, and follow their events as a stream
  ([docs/integrated-agents.md](docs/integrated-agents.md), recipes in
  [docs/recipes/](docs/recipes/agent-on-your-repo.md)).
- **Credentials proxy**: agents reach model providers through the `aiproxy`
  role, which swaps placeholder keys for your real ones, so provider keys stay
  out of the VM. It also records usage per sandbox
  ([docs/ai-proxy.md](docs/ai-proxy.md)).
- **Computer use**: an MCP server in the guest gives every harness screenshots
  and input on the sandbox desktop ([docs/computer-use.md](docs/computer-use.md)).
- **Port forwarding and raw ports**: `bbraft forward` links a port of your machine
  and one of the sandbox over SSH, in either direction; `bbraft port` publishes a
  TCP or UDP port on the node's address.
- **Webhooks**: signed, retried deliveries when a sandbox becomes ready, stops,
  fails, finishes restoring, or stops and starts answering health checks
  ([docs/webhooks.md](docs/webhooks.md)).
- **Command history and output**: the output of every synchronous, streamed
  and detached command is kept byte for byte, also after a stop, and is read
  back with `bbraft history list|show|output`; `bbraft ps` lists a sandbox's
  processes ([docs/cli.md](docs/cli.md#command-history-processes-and-telemetry)).
- **Environments**: variables, secret files, repositories cloned at start and
  setup scripts, applied when a sandbox starts; git credentials for private
  repositories; `bbraft env upgrade` moves running and stopped sandboxes to a
  newer version ([docs/environments.md](docs/environments.md)).
- **Monitoring and OpenTelemetry export**: resource samples and the process
  list per sandbox (off per sandbox or per account), and metrics and lifecycle
  events sent to an OTLP receiver of yours, never with command output
  ([docs/telemetry.md](docs/telemetry.md)).
- **Warm pool**: with `-pool.size` set, booted VMs wait for the next create from
  the base image, so it takes one instead of booting
  ([docs/server.md](docs/server.md#warm-pool)). Off by default.
- **Hostname and machine id**: every sandbox has its own, kept across stop and
  resume and new for every fork ([docs/api.md](docs/api.md#hostname-and-machine-id)).
- **Memory snapshots**: `bbraft stop --memory` keeps the RAM with the disk, and
  the next resume on the same node continues where the guest was, once; every
  other resume boots the disk. Off by default, encrypted with a key per snapshot
  ([docs/memory-snapshots.md](docs/memory-snapshots.md)).
- **Provable deletion**: a deleted sandbox is gone from the API at once and its
  deletion completes when each step has shown evidence (node erase, output,
  records, snapshots, node caches): `bbraft deletion status`, and
  `bbraft delete --wait` until the VM and disk are erased
  ([docs/data-retention.md](docs/data-retention.md)).
- **Data retention**: per account, zero data retention (every stop deletes),
  snapshots off and monitoring off ([docs/data-retention.md](docs/data-retention.md)).
- **Log sink (optional)**: audit lines, lifecycle events and, if you ask,
  command output are copied to a Loki-compatible store such as parkana; a
  deletion then waits until the copy has aged out of the store
  ([docs/server.md](docs/server.md#log-sink)).
- **Quotas and limits**: how many sandboxes an account may start and run, and a
  request limit per client address ([docs/quotas.md](docs/quotas.md)).
- **Health**: every running sandbox is probed; `health` and the reason are in the
  API.
- **Saved snapshots**: save, list, get, delete, create from a snapshot, and
  share codes another account can deploy (`bbraft snapshot share`). With an
  object store they restore on any node. The API also answers under the
  older `named-snapshots` paths.
- **Reading a snapshot**: list the files of a snapshot, read one or a folder as
  a tar, or get signed URLs for all of its data, without starting its sandbox
  ([docs/api.md](docs/api.md#reading-the-files-of-a-snapshot)).
- **Scoped API keys**: besides the keys file, an account makes keys through the
  API and `bbraft api-key create|list|usage|rotate|revoke`. A key holds only
  some actions (or a preset: `read-only`, `full-sandbox`, `ci`, `evals`,
  `admin`), can be limited to some sandboxes and environments, expires, can be
  rotated and revoked, and reports its usage. A leaked one does less harm
  ([docs/api-keys.md](docs/api-keys.md)). The keys file still defines the
  accounts.
- **Organizations**: people make organizations, invite members with codes, give
  them roles, share a sandbox after it was made and take it back; sandboxes,
  snapshots and environments of an organization use its wallet
  ([docs/orgs.md](docs/orgs.md)).
- **Quick tunnels**: `bbraft tunnel open` gives a sandbox's port a public address
  with a Cloudflare quick tunnel, without an account
  ([docs/cli.md](docs/cli.md#quick-tunnels)).
- **Policies**: an install admin allows or denies SSH port forwarding and quick
  tunnels for the whole install, an organization or a person
  ([docs/accounts.md](docs/accounts.md#policies)).
- **Machine time**: the server records how long each sandbox is up, by size.
  The API reports it per sandbox, per key and per organization member, and
  `bbraft usage` shows it; nothing is charged
  ([docs/api.md](docs/api.md#machine-time)).
- **Caller address**: `GET /caller-address` tells a client which address the
  server sees ([docs/api.md](docs/api.md#caller-address)).
- **`bbraft run --push . -- <cmd>`**: a fresh VM per run.
- **The CLI on Linux, macOS and Windows**: release packages for Debian,
  Fedora/RHEL and Arch, a universal macOS binary and Windows builds for amd64
  and arm64. On Windows, `bbraft ssh` and `scp` need the OpenSSH client
  (included in Windows 10 and 11). The Windows build is new and less tested
  than Linux; please report problems.
- **Install stick for nodes**: a USB stick that installs Debian 13 on a new
  node and joins it to the tailnet on first boot, with a single-use auth key
  per node ([infra/usb](infra/usb/README.md)).
- **Isolation**: every VM runs jailed (own uid, no capabilities,
  no_new_privs, seccomp, private mount/PID/IPC namespaces, read-only chroot,
  cgroup v2 limits) on a TAP with NAT egress. No VM reaches the host, the
  host's management networks, metadata addresses or another VM.

## Not yet

- A web panel.
- Mutual TLS on the node link.
- Custom domains per hosted port, and more than one edge.
- Billing.
- A command for file search and find/replace in the CLI (the API has them).

## Contributing

Read [AGENTS.md](AGENTS.md) for the conventions, layout and the contracts the
code keeps.

## License

MIT, see [LICENSE](LICENSE).
