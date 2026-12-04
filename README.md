# bamboo-raft

Self-hosted persistent Linux VMs for AI agents. bamboo-raft runs each sandbox
as a jailed QEMU/KVM virtual machine and gives agents an HTTP API and a CLI to
create sandboxes, run commands, move files, SSH in, stop, resume and snapshot
them.

**Status: 0.3.1, several nodes.** One control plane, any number of KVM
nodes, and an S3-compatible object store for snapshots. See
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
[scripts/install](scripts/install/install.sh). They need v0.3.1 or later.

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
`xattr -d com.apple.quarantine bbraft`. The server, node and guest are
installed with the [Ansible roles](infra/README.md).

## Build

```sh
mise install   # Go and protoc, pinned in mise.toml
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
  tunnel, Tailscale or a private network), tokens, backups
- [docs/guest-image.md](docs/guest-image.md): the guest image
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
- **Object-store snapshots**: running sandboxes snapshot periodically into an
  S3-compatible store (Garage has an Ansible role), deduplicated in 4 MiB
  chunks; a stop writes a final snapshot. Snapshot lists in the API and CLI.
- **Fork and recover**: fork a running or stopped sandbox into a new one;
  power-cycle a sandbox whose guest agent stopped answering, keeping its disk.
- **Node loss**: the sandboxes of a node unreachable past a grace period move
  to other nodes from their last snapshot.
- **Retention and cleanup**: stored data of archived sandboxes expires after a
  configurable period, unreachable chunks are garbage collected, and a node
  low on disk evicts stopped disks that are safe in the store.
- **Commands**: synchronous, streamed and detached (status, attach with
  heartbeats and reconnect, kill).
- **Files**: read/write (5 MiB inline), list, info, mkdir, move, chmod,
  delete, signed upload and download URLs, `bbraft push`.
- **SSH**: `bbraft ssh` and `bbraft scp`, with a managed key and a pinned host
  key.
- **Saved snapshots**: save, list, get, delete, create from a snapshot, and
  share codes another account can deploy (`bbraft snapshot share`). With an
  object store they restore on any node.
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
- Lazy restore (a restore on another node copies the whole disk before the
  sandbox boots), TLS on the node link, a node-side self-fence.
- Edge proxy and hosted ports, port forwarding, desktop, webhooks and events,
  quotas.
- Environments and secrets, command history.
- Memory snapshots and warm pools.
- Teams, organizations, API key management and billing.

## Contributing

Read [AGENTS.md](AGENTS.md) for the conventions, layout and the contracts the
code keeps.

## License

MIT, see [LICENSE](LICENSE).
