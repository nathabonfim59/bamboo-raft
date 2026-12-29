# Guest image

The guest image is an Ubuntu 24.04 (noble) amd64 image for direct kernel boot:
a kernel, an initrd and a whole-disk ext4 `root.qcow2`. It contains the
toolchain our test jobs need (Go, Node 24, a C toolchain, Podman), an sshd
with a per-boot ed25519 host key, and the `bbraft-guest` agent, and nothing
else that needs a credential. The current content version is `v7` (see
[Pins](#pins) for what each version added); every
version directory is immutable, so content changes bump `images/version`
(never rebuild a published version in place).

Build entry points live in `images/` and stay separate from the repository
root Makefile:

```sh
make -C images image    # build images/out/<version>/
make -C images smoke    # unprivileged QEMU + vhost-vsock acceptance run
make -C images check    # shell syntax, publish/pin/manifest regressions, smoke tests
make -C images mkosi-config-check  # pinned mkosi's real workspace/source check
make -C images cpu-probe  # cheap unprivileged CPU-only QEMU probe
make -C images review   # root check, image check, CPU probe, image build, smoke
make -C images review-node  # A2 gate: prereqs, KVM test presence gate, build/smoke, non-snapshot KVM tests
make -C images review-all  # full A3 gate: prereqs, presence gate, node binary + role gate, build/smoke, full KVM incl. Snapshot
make -C images image-unpinned-test  # TEST-ONLY unpinned archive build (VM only)
make -C images smoke-unpinned-test  # boot the disposable test image explicitly
```

Artifacts are gitignored under `images/out/` and `images/.cache/`. The
test-only unpinned mode of "Test-only unpinned archive mode" below uses the
separate `images/out-unpinned-test/` and `images/.cache-unpinned-test/`.

## Host requirements

**The image is built on the host, as root; only the smoke test needs KVM.** Run
both on a machine you can throw away. `make -C images image` installs nothing on
it, but mkosi and the steps after it run as root there.

The approved test VM base already has
`qemu-system-x86 qemu-utils passt debootstrap squashfs-tools e2fsprogs cpio
zstd postgresql`; the base setup adds `sudo git curl ca-certificates jq make
xz-utils util-linux gdisk dosfstools systemd-container`. The image build adds
exactly three packages: `python3` (mkosi 27.1 needs Python >= 3.9),
`python3-pefile` (mkosi's `KernelType.identify` imports `pefile` in the host
Python sandbox even with `Bootable=no`, because the default `SplitArtifacts`
copies the kernel out of the directory image), and `mtools` (part of mkosi's
disk/ESP tooling; this config uses `Format=directory`, so it is not normally
exercised). An audit of mkosi 27.1's modules found no other non-stdlib Python
import reached by this build. The image runner does not install host packages.
`build.sh` preflights `import pefile` with the exact interpreter mkosi's
`python_binary` will use, before sudo, downloads or any build work. It pins
that interpreter via `MKOSI_INTERPRETER` (must resolve under `/usr`, matching
mkosi's fallback rule) and preserves it across sudo; a drifted base fails
immediately with the `python3-pefile` install hint.

On a host whose tools come from a version manager or another distribution, two
variables name what the build uses:

- `MKOSI_INTERPRETER`: the system's Python, `/usr/bin/python3`. A `python3` that
  is a shim of mise, pyenv or asdf is refused with this hint.
- `GO`: the Go toolchain of `go.mod`. The build asks it for its GOROOT, so a
  wrapper works too.

On Arch Linux, with Go from mise:

```sh
sudo pacman -S --needed python python-pefile apt dpkg ubuntu-keyring debootstrap \
  qemu-base qemu-img passt squashfs-tools e2fsprogs cpio zstd jq make xz \
  gptfdisk dosfstools mtools gnupg
sudo -v
GO="$(mise which go)" MKOSI_INTERPRETER=/usr/bin/python3 make -C images image
GO="$(mise which go)" make -C images smoke
```

The build deliberately does **not** use the distribution's mkosi package. It
downloads the pinned mkosi source tarball, verifies its sha256 and runs
`bin/mkosi` from `images/.cache/`. Nothing is installed system-wide.

The build must run as root (or through passwordless `sudo`): `mkfs.ext4 -d`
must preserve `uid/gid 1000` inside `root.qcow2`, and the published artifacts
are chowned back to the invoking user. The QEMU smoke test runs unprivileged
and is the only part that touches `/dev/kvm` and `/dev/vhost-vsock`.

## Pins

`images/pins.sh` is the place tool and input pins live; `build.sh` asserts
that the duplicate `Snapshot=` in `images/mkosi.conf` matches it.
`images/version` names the output directory and the manifest id; bump it when
content changes (current content: `ubuntu-24.04-v8`: an agent that
can add an SSH key without port forwarding, for the `ssh_forwarding`
[policy](accounts.md#policies); `ubuntu-24.04-v7`, Phase 7: the fifth
artifact `inspector.cpio.zst`, whose agent lists and reads a snapshot's files, see
[Inspector initramfs](#inspector-initramfs), an agent that answers
`RemoveSSHKeys` and wipes a creator's logins (see
[Logins before a sandbox is shared](node.md#logins-before-a-sandbox-is-shared)),
and Chromium moved to 159.0.8154.112 (`images/chromium/sums.txt`); `ubuntu-24.04-v6`, Phase 6: the
[agent server](#agent-server) unit, `bbraft-agents` and the harness
installers; `ubuntu-24.04-v5`, Phase 5: an agent that
answers `PrepareSuspend` and `Resumed` and starts commands in a cgroup of their
own; `ubuntu-24.04-v4` added `virtio_balloon` with free page reporting, and an
agent that listens on any vsock CID and answers `SetHostname`; `ubuntu-24.04-v3` added the session wrapper, the
profile script and the git credential helper to `ubuntu-24.04-v2`;
`ubuntu-24.04-v1` is the published Phase 2 image, without the Phase 3
packages, the `host` command and the desktop). A published directory is
never replaced: `build.sh` refuses an existing version and `publish.sh` uses an
atomic no-clobber rename.

| Input | Version | Upstream | sha256 |
|---|---|---|---|
| mkosi | 27.1 | `https://github.com/systemd/mkosi/archive/refs/tags/v27.1.tar.gz` | `33520d662e151d6c43e910c3840ac971fd6023e4488d9c10599e199a07f77d8b` |
| Ubuntu snapshot | `20261108T182718Z` | `https://snapshot.ubuntu.com` | recorded in `packages.json` |
| Go | 1.27.3 (from `go.mod`) | `https://go.dev/dl/go1.27.3.linux-amd64.tar.gz` | `65efbc80fdc1fa2cd2631cad5b481777a68e8725f34e89f50fc6ac714e379b40` |
| Node.js | 24.22.2 | `https://nodejs.org/dist/v24.22.2/node-v24.22.2-linux-x64.tar.xz` | `48cc0e21e048790e54c0cf5749c2725005313d652651c40b7a21feb9697aaf75` |

Ubuntu packages come from a pinned `snapshot.ubuntu.com` snapshot
(`UBUNTU_SNAPSHOT` in `images/pins.sh`, also `Snapshot=` in
`images/mkosi.conf`; Ubuntu 24.04's apt enables snapshots automatically).
`noble`, `noble-updates`, `noble-security` and `universe` are used. The exact
installed package set and versions are recorded in `packages.json` (mkosi's
package manifest) next to every image.

## Agent server

The image runs the integrated agents' server as the unit
`bbraft-agent-server.service` (`bbraft-guest agent-server`, as the sandbox
user `user`, started after the guest agent and restarted whenever it ends).

- **Listens only on the guest's loopback address, `127.0.0.1:7999`.** Every
  request needs a token the server makes at each start. The control plane
  reaches it through a localhost port stream; the agent server reaches the
  platform through the guest agent's socket, and says hello again whenever
  that socket answers.
- **Holds no platform credential.**
- **Its harness processes live in the unit's cgroup**, so a stop or a restart
  of the unit ends them too.
- **Harnesses are not in the image.** `bbraft-agents install <provider>`
  (`/usr/local/bin/bbraft-agents`) runs the installer of that harness from
  `/usr/local/share/bbraft/agents/` (`images/agents/` in the repository) when
  a sandbox first uses it. Every installer fetches exact artifacts of a pinned
  version and checks them against a sum recorded in the repository before
  anything is unpacked or run; a mismatch fails the install and leaves no
  new binary (an older verified install stays). No vendor install script is
  executed.
  - **How, per harness** (the pins are in `images/agents/sums/` as
    `sha256sum` files, and in `images/agents/locks/`):

    | harness | what is fetched | checked against |
    |---|---|---|
    | codex 0.178.0, pi 1.10.0 | the npm packages of a committed lockfile, installed with `npm ci --ignore-scripts` | the sha512 `integrity` of every package in `locks/<harness>/package-lock.json` (codex's platform binary is an optional dependency, in the lock) |
    | opencode 2.6.0 | the npm tarball of the platform package (`@opencode/cli-linux-x64`, `-x64-baseline` for a CPU without AVX2, `-arm64`) | `sums/opencode.txt` |
    | kimi 2.10.1 | `kimi-code-linux-<cpu>.tar.gz` from the vendor's download host | `sums/kimi.txt`, and the `kimi` binary inside against `sums/kimi-binary.txt` (the sum in the vendor's manifest) |
    | prime-agent 0.10.8 | the release archive `prime-agent-<version>-linux-<cpu>.tar.gz` | `sums/prime.txt`; the pinned uv (`sums/uv.txt`) is installed first |
    | mistral (Vibe 3.2.4) | uv 0.14.0 (its release tarball), a pinned Python build, and the wheels of `locks/mistral/requirements-<cpu>.txt` | `sums/uv.txt`, `sums/python.txt`, and `uv pip install --require-hashes --no-deps --only-binary :all:` against the hashes `uv pip compile --generate-hashes` wrote |
    | claude 2.1.352 | the npm packages of a committed lockfile (`locks/claude/`: the launcher `@anthropic-ai/claude-code` and its eight platform builds, 10 packages), installed with `npm ci --ignore-scripts`; then `npm rebuild @anthropic-ai/claude-code`, which runs only that package's own install script (the one package with an install script; it makes the launcher's `bin/claude.exe` a program that runs) | the sha512 `integrity` of every package in `locks/claude/package-lock.json`, checked by `npm ci` before the install script runs; the script is not downloaded or checked separately, it is in the verified tarball. The lock was made from the registry's metadata only |

  - **"Already installed" means installed by us and verified.** A harness of
    the right version that something else put there is replaced. kimi: the
    sha256 of the installed binary equals its line in `sums/kimi-binary.txt`.
    codex, pi, claude, vibe: `~/.local/bin/<bin>` resolves into
    `~/.local/share/bbraft-agents/<harness>` and that directory's lock or
    requirements file is byte-equal to the committed one. opencode, prime-agent
    and uv: a stamp in `~/.local/share/bbraft-agents/stamps/` written after a
    verified install, holding the verified archive's sum line, equal to the
    committed one. A second install of a verified harness fetches nothing.
  - **Stage, check, then swap.** A new install is built beside the old one,
    its `--version` is compared with the pin, and only then does it replace
    the old one; a failure at any point leaves the old working install (or
    nothing). prime-agent installs uv first, then its payload; if anything
    fails, nothing of prime-agent remains. INT, TERM and HUP end an install
    and remove its scratch directory.
  - **The environment does not steer an installer.** Versions are written in
    the scripts (no `*_VERSION` or prefix variable is read); `UV_*`, `PIP_*`
    and `NPM_CONFIG_*` variables are dropped; npm runs with empty config
    files of its own (two different ones: npm refuses one file as both) for
    `--userconfig` and `--globalconfig`, `--include=optional --ignore-scripts`
    and the public registry, never a fallback to `npm install`; uv runs with
    `UV_NO_CONFIG=1`. curl runs with `-q`, `--proto =https --tlsv1.2`,
    `--connect-timeout 30`, `--retry 2` and `--max-time` of 900 s (opencode,
    127 MB), 600 s (kimi, 65 MB) and 300 s (prime-agent, uv, Python).
  - **Why the Python build is fetched by the script.** It is not established
    that uv checks the hash of a Python build it downloads, so the installer
    downloads the build itself and checks its sha256 against `sums/python.txt`.
    uv then gets a committed list of downloads
    (`locks/mistral/python-downloads-<cpu>.json`, via
    `UV_PYTHON_DOWNLOADS_JSON_URL`) that holds only that build (its `url` has the
    `github.com/astral-sh/python-build-standalone` form, which uv rewrites to the mirror), a `file://`
    mirror (`UV_PYTHON_INSTALL_MIRROR`) holding only that file, and
    `UV_PYTHON_DOWNLOADS=manual`; `uv python install --no-bin` keeps uv from
    linking `python` into `~/.local/bin`. uv's embedded list is not used.
  - **What is not pinned.** prime-agent's first-run setup (its Python
    kernel) downloads through the product the first time prime-agent runs; the
    installer no longer pre-warms it (`--prime-agent-bootstrap` is not run),
    so that download is not checked by us. As far as the vendor scripts and
    fixtures show, opencode may ask `opencode.ai/update/api/latest/cli/npm` for
    a newer version, and prime-agent has `prime-agent update` (and `/update`
    in its TUI) that runs the vendor installer; no run-time download was found
    for codex, pi, kimi or vibe in what was read. opencode's legacy `opencode2`
    shim and kimi's shell `PATH` line are not installed. Updating a pin means a
    new version, new sums or lock, and a new image.
  - **Measured install** (first install on a fresh sandbox, x86_64, KVM run
    of `m2-install`): opencode 2.9 s, 262140 KB added to the home; kimi 3.8 s,
    191188 KB; prime-agent 1.7 s, 109520 KB (including uv, no bootstrap); codex 4.7 s,
    574004 KB; pi 6.1 s, 204548 KB; mistral (vibe) 3.0 s, 619340 KB. With a
    changed sum or lock, each fails with a checksum or `EINTEGRITY` message
    and leaves no binary.
  - **How each harness's updates are turned off.** The agent server starts
    harnesses with the settings below; `m2-install` records the facts behind
    each row (update flags in `--help`, update names in the files, the hosts a
    `--version` run reaches for with an empty home through a refusing proxy).

    | harness | how its updates are turned off | set by the agent server | could not be stopped |
    |---|---|---|---|
    | codex | the config key `check_for_update_on_startup = false` (the binary also holds `autoUpdateEnabled` and `checkForUpdateOnStartup`, the app-server names); `codex update` exists and is never run by the agent server | `-c check_for_update_on_startup=false` before `app-server` on the command line (a config override; the user's `~/.codex/config.toml` is not written) | no environment variable found |
    | pi | `PI_SKIP_VERSION_CHECK=1` for the version check; `pi update` (and `PI_SELF_UPDATE_COMMAND`) only run when the command is run, which the agent server never does | `PI_SKIP_VERSION_CHECK=1` in the process's environment | no |
    | opencode | `OPENCODE_DISABLE_AUTOUPDATE=1` or the `autoupdate` config key set to `false`; `opencode upgrade` (alias `update`) is never run by the agent server | `OPENCODE_DISABLE_AUTOUPDATE=1` in the process's environment (over any value the sandbox gives); `opencode.json` is not written | no (the binary also names `DISABLE_AUTOUPDATER` and `DISABLE_UPDATES`, which were not exercised) |
    | kimi | the `checkForUpdates` setting and the check `isAutoUpdateDisabledByEnv`; `kimi upgrade` (alias `update`) is never run by the agent server | `KIMI_CODE_NO_AUTO_UPDATE=1` and `KIMI_CLI_NO_AUTO_UPDATE=1` in its environment: both names come from the binary, and the body of the function that reads them was not seen, so both are set | which variable kimi reads is not proven; the live check that no update is fetched waits for a run with network access (with the network refused, `kimi --version` reached no host with or without either) |
    | prime-agent | no setting found; the harness has an update command (`prime-agent update [--check]`, `/update` in the TUI) that the agent server never runs | nothing (no switch found) | no setting found |
    | claude | `DISABLE_AUTOUPDATER=1` (Claude Code's documented environment variable, from the vendor docs, **not measured here**: Claude Code is never run on test machines). The installer sets it for its own `--version` runs | `DISABLE_AUTOUPDATER=1` in the process's environment, unless the sandbox sets the variable | not measured |
    | mistral (vibe) | no setting found in the binary; `vibe update` / `--check-upgrade` is an explicit command the agent server never runs (the binary has an `update_notifier` that asks PyPI) | nothing (no switch found) | the notifier's switch was not identified; the install is a pinned venv, so an update would replace the pin |

    claude's one allowed install script, read from the verified tarball
    (not run on a test machine): `node install.cjs` (about 15 KB). It makes no
    network call. It picks the platform key (linux-x64 or linux-arm64, with the
    musl variant detected), finds that optional platform package (the one in
    our lock, already checked by `npm ci` against its integrity) and hardlinks
    or copies its native binary over `bin/claude.exe` (a 1078-byte placeholder
    in the launcher package), then sets mode 0755. It fails the install when the
    platform package is missing unless optional dependencies were omitted (we
    pass `--include=optional`), and it spawns only `sysctl`, and only on macOS.
    The native binary is about 650 MB of disk, per the script's own message.

    claude is not part of those facts. Its live install test (`m2-install` for
    claude, which today only asserts that `bbraft-agents install claude` is
    denied with exit 3 where the deny list says so) runs only on the
    maintainers' home network, never on a cloud or datacenter machine; until
    then the real install of claude is unproven, and the offline test
    (`images/agents_test.sh`) covers it with stand-ins.

    The facts come from a `--version` run with no config in an empty home and
    every connection sent to a refusing local proxy: **no harness tried to
    reach any host** (`none` for all six), and none reached for an update URL
    in that run. They say nothing about what a long-running session does with
    no setting changed; the knobs above are the ones the facts show, not yet
    verified to stop a long-running session's checks.

- **`BBRAFT_AGENTS_DENY`** (comma-separated providers, from the process or the
  sandbox environment) keeps a harness from ever being installed or started
  in that sandbox.

## What v3 changes

`ubuntu-24.04-v3` is the Phase 4 image. Against `ubuntu-24.04-v2` (the Phase 3
content: desktop, nftables, socat, the `host` command) it adds three files and
a newer agent:

- **`/etc/profile.d/30-bbraft-env.sh`** loads the sandbox environment into
  login shells nothing else started.
- **The session wrapper in `/etc/ssh/sshd_config`.** sshd's
  `AuthorizedKeysCommand` runs `bbraft-guest authorized-keys`, and every key
  without a `command=` of its own goes through `bbraft-guest session`, which
  sets the environment and starts the user's shell. It works without the
  agent running.
- **`/etc/gitconfig`** names `bbraft-guest git-credential` as the system
  credential helper.

The environment itself lives in guest RAM and never on the disk; see
[Sandbox environment and git access](#sandbox-environment-and-git-access).
The agent in the image (`/usr/local/bin/bbraft-guest`) also answers the Phase 4
process calls: it lists processes and takes the VM's samples by reading
`/proc` ([Processes and stats](node.md#processes-and-stats) describes what the
node does with them). A v1 or v2 image still boots on a Phase 4 node, with
these limits (its agent predates the environment and the process calls):

- `ApplyEnvironment` with a revision answers `UNIMPLEMENTED` (the node passes
  the guest's answer on) and changes nothing in the VM.
- `ApplyEnvironment` with revision 0 and `open_ingress` is answered by the node
  itself: it opens the SSH ingress, which a new VM holds until then, and the
  VM stays at revision 0.
- `ListProcesses` answers `UNIMPLEMENTED`.
- `SandboxStats` leaves such a VM out of its samples; it does not fail for the
  others.
- Output capture of `Exec` and of detached processes works as on a v3 image.

Apart from that, the manifest, the layout and the boot are unchanged.

## Layout

`images/out/<version>/` contains exactly these fixed filenames, never host
paths:

| File | Meaning |
|---|---|
| `kernel` | Ubuntu `vmlinuz-<kver>` for direct boot |
| `initrd` | Ubuntu `initrd.img-<kver>`, gzip, `MODULES=most` |
| `inspector.cpio.zst` | initramfs of the snapshot inspector, for the same `kernel` (from v7 on) |
| `root.qcow2` | whole-disk ext4 image, no partition table, virtual size 10 GiB by default |
| `manifest.json` | id, distribution, toolchain, disk metadata and artifact hashes |
| `packages.json` | mkosi package manifest (JSON) for reproducibility records |

`manifest.json` schema (version 1):

```json
{
  "schemaVersion": 1,
  "id": "ubuntu-24.04-v8",
  "features": ["desktop"],
  "createdAt": "2026-11-08T00:00:00Z",
  "sourceDateEpoch": 1735689600,
  "distribution": {"id": "ubuntu", "version": "24.04", "codename": "noble", "architecture": "amd64",
                   "snapshot": "20261108T182718Z"},
  "kernel": {"version": "6.8.0-147-generic"},
  "root": {"filesystem": "ext4", "format": "qcow2", "diskGiB": 10,
           "virtualSizeBytes": 10737418240,
           "growth": "whole-disk ext4 resized online by bbraft-grow-root.service before bbraft-guest.service (growpart first when root is a partition)"},
  "toolchain": {"go": "1.27.3", "node": "24.22.2", "podmanPackage": "4.9.3+ds1-1ubuntu0.1"},
  "build": {"mkosi": "mkosi 27.1", "durationSeconds": 300},
  "artifacts": {
    "kernel": {"sha256": "...", "size": 123},
    "initrd": {"sha256": "...", "size": 123},
    "inspector.cpio.zst": {"sha256": "...", "size": 123},
    "root.qcow2": {"sha256": "...", "size": 123},
    "packages.json": {"sha256": "...", "size": 123}
  }
}
```

The SSH identity and growth contract is expressed by the image contents and
the in-guest check, not by required manifest fields: schema version 1 and
the node/verifier's required fields are unchanged. The manifest adds one
optional top-level `features` list (see "Desktop and forwarding (Phase 3)"
below); unknown features are ignored, so an existing node accepts an image
v1 directory and an older published image still verifies. SSH paths for
`AddSSHKey` consumers are recorded in "SSH host identity and access" below.
A test-only unpinned manifest additionally carries
`"snapshot": "unpinned"` and an informational `"mirror"` URL in
`distribution`; the node decodes neither field, and the release publisher
refuses either test marker ("Test-only unpinned archive mode" below).

`toolchain.podmanPackage` is the dpkg package version read from the guest
`/var/lib/dpkg/status` at build time, not a runtime `podman --version` query
(the post-mkosi chroot may not have `/proc`).

`images/verify.sh <image-dir>` checks the schema, the exact artifact set, every
hash and size, that `packages.json` is JSON, and that `root.qcow2` reports
`format: qcow2` with no backing file and a virtual size matching the manifest.
For a test-marked image it also requires both reserved markers (the id suffix
and `distribution.snapshot: "unpinned"`) plus a non-empty http(s)
`distribution.mirror`; ordinary and legacy manifests are unchanged. The node
repeats the integrity checks when it installs an image (A2). On a machine without
`qemu-img`, such as an Ansible controller, `--no-qemu-img` checks everything but
the inside of `root.qcow2`.
`make -C images check-manifests` verifies every built image directory under
`out/` (`OUT=<dir>` overrides it, including paths containing spaces), skips a
missing/empty/non-image output directory successfully, and stops at the first
verify failure so a later good directory cannot mask it.
`images/check_manifests_test.sh` reproduces both pre-fix failures with
fixtures and rejects a non-qcow2 root.

### Inspector initramfs

From `ubuntu-24.04-v7` on an image has a fifth artifact, `inspector.cpio.zst`:
the initramfs with which the node boots the image's `kernel` as a
[snapshot inspector](node.md#snapshot-inspector). It is optional in the
manifest, so the verifier and the node accept images with and without it, but
the manifest and the directory must agree. `root.qcow2` knows nothing of it.

`images/build_inspector.sh` makes it from the built root file system:

- `/init` is the image's own `bbraft-guest`. It runs as an inspector only when
  it is PID 1 under that name, which it never is in a sandbox.
- `/modules` holds the kernel modules for virtio disks, vsock and ext4 with
  everything `modules.dep` says they need, decompressed, and `/modules.list`
  their order. A module that is neither a file of this kernel nor built into it
  fails the build.
- `/proc`, `/sys`, `/dev`, `/base` and `/snap` are empty mount points. There is
  no shell and no other program.

The same inputs give the same bytes: sorted names, owner `0:0`, fixed modes,
every time `SOURCE_DATE_EPOCH`, one compression thread.
`images/build_inspector_test.sh` checks that, the module order and the failure
on a missing module.

A `bbraft-node` from before v7 knows four artifacts only: it logs `image failed
verification; skipping` for such an image and starts without it. Upgrade the
node binary before you install the image, or together with it.

## Disk and root growth

`root.qcow2` is a whole-disk ext4 filesystem with no partition table:

- QEMU attaches it as a virtio-blk disk; the recommended kernel command line
  is `console=ttyS0,115200 root=/dev/vda rootfstype=ext4 rw rootwait=1`.
- The base virtual size is 10 GiB (`BBRAFT_IMAGE_DISK_GIB`), which is exactly
  `nodetest`'s default 10 GiB disk. A2 may therefore keep the suite defaults.
- A node creates a per-VM qcow2 overlay whose virtual size is the requested
  disk size and grows it with `qemu-img resize` when the sandbox asks for more
  than the base. The guest runs `bbraft-grow-root.service` at every boot, so
  the filesystem fills the overlay before the guest agent is ready.
- Growth handles both layouts. If the root device is a partition (e.g.
  `/dev/vda1`), the service runs `growpart` on the parent disk first; growpart
  reports `NOCHANGE` (exit 1) when the partition already fills the disk, which
  is not an error. It then runs `resize2fs` on the root device, which is an
  online grow for ext4 and a no-op on an already-full filesystem. A whole-disk
  root (this image) has no parent, so growpart is skipped and only
  `resize2fs` runs. A real growpart or resize2fs failure fails the unit.
- `bbraft-guest.service` has `Requires=bbraft-grow-root.service` and `After=`
  that unit, so guest readiness cannot precede growth; a failed grow is a
  failed boot rather than a smaller filesystem.
- The smoke test boots a 12 GiB overlay, grows the stopped overlay to 14 GiB
  and boots it again; each boot fails unless the guest filesystem is within 5%
  of the current device size (ext4 metadata) and the second boot's device is
  at least the grown size, so the grow path is exercised end to end and after
  resume.

## SSH host identity and access

The image ships `openssh-server`, `openssh-client` (for `ssh-keygen` and
`ssh-keyscan`) and `openssh-sftp-server` (SFTP/SCP), but **no host key**:

- `bbraft-ssh-host-key.service` (`Before=ssh.service ssh.socket ssh@.service
  bbraft-guest.service`, enabled) runs `/usr/local/sbin/bbraft-ssh-host-key`
  at every boot, so the key exists before sshd starts **and before the guest
  agent can report readiness**. The guest agent orders after the key unit and
  wants it, but does not require it: a key-generation failure leaves
  `AddSSHKey` UNAVAILABLE while Exec/files keep working. The
  script removes any stale key in `/run/ssh`
  or `/etc/ssh`, generates a fresh ed25519 key at
  `/run/ssh/ssh_host_ed25519_key` (0600 root) with its public part at the
  canonical `/run/ssh/ssh_host_ed25519_key.pub` (0644), and leaves `/run/sshd`
  for privilege separation. `/run` is tmpfs, so the private key never reaches
  the image, the sandbox disk or a snapshot.
- **Canonical paths for `AddSSHKey` consumers (A8):** the guest returns the
  contents of `/run/ssh/ssh_host_ed25519_key.pub`; the private key is
  `/run/ssh/ssh_host_ed25519_key` and must never be read out. Both paths are
  fixed; `BBRAFT_SSH_KEY_DIR`, `BBRAFT_SSH_PRIVSEP_DIR` and
  `BBRAFT_SSH_ETC_DIR` exist only for the fast shell test.
- `/etc/ssh/sshd_config` names exactly that one `HostKey` (which disables
  sshd's compiled-in `/etc/ssh/ssh_host_*` defaults), sets
  `HostKeyAlgorithms ssh-ed25519`, public-key authentication only
  (`PasswordAuthentication no`, `KbdInteractiveAuthentication no`,
  `PermitRootLogin no`, `AllowUsers user`), and `StrictModes yes`. `ssh.service` is enabled and
  `ssh.socket` is disabled so every sshd entry point is ordered after the key
  unit.
- **`AuthorizedKeysFile` is `none`, and the keys still come from
  `~/.ssh/authorized_keys`.** sshd reads them through `AuthorizedKeysCommand`:
  `bbraft-guest authorized-keys`, as `user`, prints the file. In front of a line
  without a `command=` it puts one that runs the session wrapper, which is how
  a session gets the sandbox environment, and `environment="SHLVL=1"`, which
  keeps bash from reading `~/.bashrc` twice. It never removes or changes
  anything, so `restrict`, `from=`, `expiry-time=`, `cert-authority` and
  `principals=` are sshd's to enforce as always. The file itself has to be
  off, because sshd takes its lines before those of the command.
- **Keys with a command of their own.** A key with `command=` runs that command
  and nothing else, as does a certificate with a `force-command`. Such a session
  starts as under a plain sshd: without the sandbox variables. The same goes
  for a line whose options can't be read with certainty; sshd decides what it
  is worth. Each such login is in the system log, with the line number and the
  reason (`sudo journalctl -t bbraft-guest`).
- **Which file counts.** As with `StrictModes` in Ubuntu's sshd, the file and
  the directories up to the home directory must belong to the user or root, and
  nobody else may write to them. A group may, if the user is its only member:
  with Ubuntu's umask of 002, files made by hand have mode 664 and directories
  775. Otherwise no key in the file works, and the log says why. Of a file above
  16 MiB only the lines up to there count, also with a log line.
- Who sets `AuthorizedKeysFile` in `sshd_config` goes around the wrapper: the
  sessions of the keys in that file start without the sandbox variables.
  `PermitUserEnvironment` lets in `SHLVL` and no other name, from a key's
  `environment=` as from `~/.ssh/environment`.
- The user's `~/.ssh/authorized_keys` is not baked in. The node installs one
  key through `AddSSHKey` (A8), which writes to the sandbox disk; it survives
  stop/start because `/home/user` is on the disk. The node supplies the
  externally reachable host and port, and publishes the current host key
  through the API.
- **Client-visible change on resume:** because the key is generated per boot,
  a stopped sandbox started again (resumed from its disk) presents a different
  ed25519 host key. Clients must not pin the old key; they should trust the
  key published by the API for the current boot (the frozen proto keeps
  `SSHAccess.host/port` as the reachable endpoint). Until the key exists the
  `AddSSHKey` response reports `503 ssh_host_key_unavailable`/UNAVAILABLE
 , so a client never caches a key from a previous boot.
- The in-guest `bbraft-toolchain-check` proves sshd is enabled and active, the
  key is valid ed25519 with 0600 root ownership, no key exists in `/etc/ssh`,
  the effective `sshd -T` config matches the contract, port 22 advertises the
  same fingerprint (via `ssh-keyscan` on loopback), an sshd restart within the
  boot keeps the key, the live systemd graph shows the guest agent Requires
  growth and is ordered after the key unit while the key unit is Before sshd
  and the agent, and `growpart` is installed. It prints
  `PASS sshd host key ED25519 <SHA256 fingerprint>`, which the smoke harness
  compares across two boots to prove rotation. The image contains no
  authorized key, so the listening check cannot authenticate.

## Desktop and forwarding (Phase 3)

- The image ships the desktop packages (`xvfb`, `openbox`, `x11vnc`,
  `novnc`, `websockify`, `xterm`, plus `nftables` for the guest firewall)
  but nothing runs at boot: `bbraft-desktop.service` (`User=user`,
  `Group=user`, `Restart=on-failure`, **not enabled**) runs
  `/usr/local/libexec/bbraft-desktop`, which the guest agent starts on
  demand for the platform's desktop route. The script removes a stale
  `/tmp/.X0-lock`/`/tmp/.X11-unix/X0` pair (only when the lock's pid is
  dead or the file is unreadable), launches
  `Xvfb :0` (**1920x1080x24**, `-nolisten tcp`), waits for
  `/tmp/.X11-unix/X0` (bounded, 10 s), then starts `openbox`, one `xterm`,
  `x11vnc -localhost -rfbport 5901` and
  `websockify --web /usr/share/novnc` as the unit's main process. Ports
  **6080** (noVNC, the port `EnsureDesktop` reports) and **5901** (VNC) are
  guest loopback only; the platform's edge gate is the authentication.
- `bbraft-desktop-stream.service` (`User=user`, **not enabled**; the desktop
  unit `Wants=` it and it `BindsTo=` the desktop) runs
  `bbraft-guest desktop stream`, the H.264 video stream of `:0` on
  **127.0.0.1:6082** ([desktop-stream.md](desktop-stream.md)).
- The display is `:0`, so upstream examples with `DISPLAY=:0` work. Login
  shells of the sandbox user get `DISPLAY=:0`
  (`/etc/profile.d/35-bbraft-display.sh`), so `bbraft exec` and the harnesses
  see it; setting the variable starts nothing. Display `:1` stays free for the
  browser-only view.
- Computer-use and recording tools, from the pinned Ubuntu set: `ffmpeg`
  (x11grab, libx264), `xdotool`, `xclip`, `wmctrl` and `x11-utils`.
- **Browser-only view.** `bbraft-browser.service` (`User=user`, **not
  enabled**) runs `/usr/local/libexec/bbraft-browser`, which the guest agent
  starts for `EnsureDesktop` with view `BROWSER`; both views can run at
  once. It is a second display, `Xvfb :1` at 1920x1080x24 (`-nolisten tcp`,
  the same stale-lock rule as the desktop), with **no window manager** and
  nothing on it but Chromium (`chromium` on `DISPLAY=:1`, window at 0,0 sized
  to the screen, `--no-first-run`, never `--no-sandbox`, no remote debugging
  port: agents drive the full desktop's Chromium). `x11vnc` listens on
  `127.0.0.1:5902` with **no clipboard in either direction**
  (`-noclipboard -nosetclipboard -noprimary -nosetprimary`; x11vnc exits on
  an option it does not know, so a build that lacked them would fail the
  unit instead of leaking the clipboard) and `websockify`/noVNC on
  `127.0.0.1:6081`, the port `EnsureDesktop(BROWSER)` reports. If the user
  closes Chromium or it crashes it is relaunched after a doubling backoff
  (1 s, 2 s, ... up to 30 s); 5 exits within 60 s end the unit with status
  70, and an unusable profile directory with 78; neither is restarted by
  systemd (`RestartPreventExitStatus=70 78`), the unit reads `failed` and the
  next `EnsureDesktop` reports "previous start failed" with a pointer to the
  unit's journal and starts it again. Any other component dying ends the
  unit (status 1, retried by `Restart=on-failure` within a start limit of 5
  per minute).
  The **profile directory** is the request's `chrome_profile_dir`, default
  `~/.config/bbraft-browser`. The root guest agent writes it, raw and alone,
  to `/run/bbraft-browser/profile` (root-owned 0644, temp file and rename)
  before starting the unit; the script reads that file verbatim (never split,
  expanded or evaluated) and creates the directory as the sandbox user, not
  the agent. The unit has no `EnvironmentFile`. A request with another
  profile than the file holds rewrites it and restarts the view
  (`ready=false`, message "restarting the browser view on the new profile
  directory"); the same profile is a no-op, and an empty request and the
  default's explicit path count as different profiles. `/run` is tmpfs, so a
  boot starts without the file. The guest reports
  `PingResponse.desktop_views` exactly when the image has this unit file; the
  node never sends `BROWSER` to a guest that does not (`UNIMPLEMENTED`), and
  a guest without the unit answers `UNIMPLEMENTED` itself.
- `host` alias: `/usr/local/bin/host` is a symlink to `bbraft-guest`;
  under that argv0 the binary runs the in-VM hosted-port CLI instead of
  the agent.
- sshd forwarding for `bbraft forward`: `AllowTcpForwarding yes`,
  `GatewayPorts no`, `PermitListen 127.0.0.1:* localhost:*` (remote `-R`
  listens stay on guest loopback), `PermitOpen any`; agent, stream-local,
  TUN and X11 forwarding stay off. A key that the server adds for somebody whom a
  [policy](accounts.md#policies) denies forwarding has `no-port-forwarding` on its
  line, and a comment that says so.
- `manifest.json` gains an optional top-level `features` list; this image
  writes `"features": ["desktop"]`. The node decodes it into
  `storage.Image.Desktop`; unknown features are ignored and a manifest
  without the field has no desktop. Schema version stays 1.

### Chromium

- **Source.** Chromium is not the snap of Ubuntu 24.04's `chromium-browser`
  and not Google Chrome. The image unpacks the open-source `chromium` .deb
  from Linux Mint's archive (suite `zena` = Mint 22.3, component `upstream`;
  Mint 22 is built on Ubuntu 24.04, so the libraries match) into
  `/opt/chromium`. `images/chromium/sums.txt` pins it: version
  `159.0.8154.112~linuxmint1+mint22.3`, the file name, its
  sha256 and the archive key's fingerprint
  (`302F0738F465C1535761F965A6616109451BBBF2`, "Linux Mint Repository Signing
  Key", confirmed from the keyserver and from Mint's `linuxmint-keyring`).
  There is one package; `chromium-dbg` is not shipped. Licence: BSD-3-Clause
  for Chromium plus third-party licences; the package's `copyright` is
  installed at `/usr/share/doc/chromium/copyright` and the full credits are in
  the browser at `chrome://credits`. If the Mint package stops fitting (a
  dependency missing on noble, no maintained updates), the fallback is Debian
  bookworm's `chromium` (glibc 2.36, under the image's 2.39) through the same
  file and script: one edit of `sums.txt`.
- **Pinning.** The archive is plain http and serves `Release` +
  `Release.gpg` (detached); trust comes only from the signature chain.
  `images/chromium_fetch.sh install` (run by `build.sh`) accepts the archive
  key only if its fingerprint (the primary's, or listed among the key's) is the
  pinned one, verifies `Release.gpg` against `Release` with `gpgv`, takes the
  `Packages` index only if `Release` names its hash, requires the index's entry
  to agree with `sums.txt`, and checks the downloaded .deb's sha256 against the
  pinned one **before** unpacking. Anything empty or different fails the build,
  and a version Mint has replaced fails with `the pinned chromium VERSION is
  gone from the archive; run chromium_fetch.sh pin chromium and review`. No apt
  source is added to the image. `images/chromium_fetch.sh pin chromium` (on a
  build machine) does the same checks and prints the line to commit, the
  package's `Depends`, its launcher script and its maintainer scripts.
- **A pin outlives the archive only through a copy.** Mint's pool keeps the newest
  build alone, so the pin of a release tag stops working within days. The build
  therefore looks for the pinned bytes in its cache first, then in a mirror
  (`MIRROR` in `sums.txt`, or `CHROMIUM_MIRROR`: the URL of a directory, `file://`
  included, that holds `<sha256>.deb`), and only then in the archive. The sha256 in
  `sums.txt` was checked against the signed index when the pin was made and
  decides for every source, so a mirror needs no trust. To make a copy while the
  archive still has the build, and to use it later:

  ```sh
  images/chromium_fetch.sh mirror /srv/chromium
  CHROMIUM_MIRROR=file:///srv/chromium make -C images image
  ```

  Without a copy, move the pin as the message says and build the image from that.
- **Maintainer scripts.** The build runs none. Reviewed: the `postinst` makes
  `chrome-sandbox` root-owned and setuid (4555) and the trigger is `ldconfig`.
  We do **not** replicate the setuid: the build deletes `chrome-sandbox` and
  fails if any setuid or setgid file is left under `/opt/chromium`, so no
  setuid-root helper exists and Chromium cannot fall back to it. No
  `ldconfig` is needed: Chromium's own libraries load from its directory.
- **Libraries.** The package's `Depends` (python3, perl, libgbm1, libgl1,
  libglx-mesa0, libgtk-3-0, libnss3, libsecret-1-0, libxss1, shared-mime-info,
  libxshmfence1) must be satisfied by the image, a virtual name counting when
  an installed package provides it (on noble `libgtk-3-0` is provided by
  `libgtk-3-0t64`); a miss fails the build and lists the packages to add. The
  build then runs `ldd` inside the image root on the browser, its crashpad
  handler and its `.so` files and fails on any "not found", naming the
  sonames, so the list is proven. Added to `mkosi.conf` for the browser:
  `python3` and `perl` (Depends; `perl` came with `git` already),
  `libgl1`, `libglx-mesa0`, `libsecret-1-0`, `libxss1`, `shared-mime-info`,
  `libxshmfence1`, `libasound2t64`, `libatk-bridge2.0-0t64`,
  `libatk1.0-0t64`, `libcairo2`, `libcups2t64`, `libdbus-1-3`, `libdrm2`,
  `libgbm1`, `libglib2.0-0t64`, `libgtk-3-0t64`, `libnspr4`, `libnss3`,
  `libpango-1.0-0`, `libx11-6`, `libxcb1`, `libxcomposite1`, `libxdamage1`,
  `libxext6`, `libxfixes3`, `libxkbcommon0`, `libxrandr2`, `fonts-liberation`
  and `fonts-noto-color-emoji` (text and emoji), and `apparmor` and
  `apparmor-utils` (the profile below).
- **Entry points.** `/usr/local/bin/chromium` starts
  `/opt/chromium/usr/lib/chromium/chromium`; `google-chrome-stable` is a link
  to it, only so upstream examples work. The desktop starts no browser by
  itself.
- **Sandbox.** Chromium's own sandbox stays on: no `--no-sandbox`, no setuid
  helper. It needs unprivileged user namespaces, which Ubuntu 24.04 grants
  only to a program an AppArmor profile names
  (`kernel.apparmor_restrict_unprivileged_userns=1`). The image ships
  `/etc/apparmor.d/bbraft-chromium` (`userns` for that one binary, otherwise
  unconfined; `apparmor.service` loads it at boot) and keeps the restriction
  on for everything else. `images/chromium_sandbox_test.sh` (run as the user
  inside a guest, in the KVM round) starts Chromium headless, checks it is
  sandboxed and that its zygote and renderers are in a user namespace of their own
  (it prints each process's type and `ns/user`, `ns/pid`, `ns/net`). Without AppArmor in the guest kernel the profile
  does nothing and namespaces are not restricted either.
- **DevTools (CDP).** Start Chromium with `--remote-debugging-port=9222` and
  the DevTools endpoint is on `127.0.0.1` only: the wrapper appends
  `--remote-debugging-address=127.0.0.1` after the caller's arguments and
  refuses (exit 2) any `--remote-debugging-address` other than `127.0.0.1` or
  `::1`. Nothing publishes the port outside the guest.

### Recording the desktop

`bbraft-record-desktop start <path.mp4> | stop | status` (also
`ascii-record-desktop`) records display `:0` with ffmpeg x11grab at 30 fps,
libx264 `ultrafast`, `yuv420p`, as a fragmented MP4 (`frag_keyframe+empty_moov`,
a keyframe every second): a file that was cut (a crashed VM, a missed `stop`)
still plays up to the last second. One recording at a time per user (a pid file
under `$XDG_RUNTIME_DIR/bbraft-record-desktop`, or
`~/.cache/bbraft-record-desktop`). `stop` asks ffmpeg to finish (`q` on its
stdin) and waits up to 13 s (TERM at 10 s, KILL at 13 s). The file is yours, an
existing file is overwritten, and it is downloaded through the ordinary file
routes: there is no API route for recording. The desktop is not started for
you: `sudo systemctl start bbraft-desktop.service`.

| exit | meaning |
|---|---|
| 0 | done (`status` is 0 whether running or stopped; it prints `stopped` or `running <path> <seconds>s`) |
| 1 | ffmpeg did not start, or had to be killed on `stop` |
| 2 | usage error |
| 3 | the desktop is not running |
| 4 | the path is unusable: its directory is missing or not writable, it names a directory, or it does not end in `.mp4` |
| 5 | a recording is already running |
| 6 | `stop` with no recording running |

The Phase 3 packages (desktop stack, nftables, socat) grow the image but not
its boot, since the desktop starts on demand. Measured on one KVM test VM with
`images/smoke.sh --single-boot` (QEMU start to a clean poweroff after the
guest smoke client):

| image | root.qcow2 | packages | smoke boot |
|---|---|---|---|
| `ubuntu-24.04-v1` | 2.14 GB | 300 | 39.6 s |
| `ubuntu-24.04-v2` | 2.70 GB | 515 | 28.6 s |

## Sandbox environment and git access

Variables, secret files and git access that the platform sets for a sandbox
live in guest RAM, never on the disk, so a snapshot or a copy holds none of
them.

- **Where.** The guest agent keeps the revision in force under
  `/run/bbraft/env` (a tmpfs only root writes): a `manifest` with names and
  sizes, the variables as `env` and `env.sh`, and the secret files, which
  appear as symlinks under the home directory.
  The tmpfs holds 32 MiB. A process can keep that space occupied through a
  secret file it filled and holds open, also after the file is gone; applying
  an environment then fails for lack of space until the process closes it.
- **What can't be placed.** A secret file whose path can't be used, for
  example on a full or read-only file system, is skipped and reported; the
  variables and the other files are in force. Variables alone need nothing
  from the home directory.
- **Who gets them.** Commands the agent runs and SSH sessions (command, login
  shell, script on stdin) start with the variables. For SSH, sshd runs
  `bbraft-guest session` for every key without a `command=` of its own (see
  [SSH host identity and access](#ssh-host-identity-and-access)): it reads the
  store, sets the variables and starts the user's shell as sshd would have, so
  what a session sees is the same with or without a set. Login shells that
  nothing started through those paths read `/etc/profile.d/30-bbraft-env.sh`, which sets a
  variable only if it is not set yet, so a value given with a command wins.
  `sftp`, `scp` and port forwarding need no variables and keep working.
- **A broken set.** If applying a revision failed, or the store can't be read
  as a whole, there is an environment and none of it can be used. Nothing is
  set from it: SSH commands and scripts are refused with a line on stderr
  saying so (exit 70), a login shell starts without the variables and shows a
  warning, and file transfers go on.
- **Git access.** `/etc/gitconfig` names one system credential helper,
  `bbraft-guest git-credential`. For an `https` remote git asks it, and it
  asks the platform over the guest-call channel every time; it stores
  nothing (`store` and `erase` do nothing), so the token is never on the disk.
  It asks only when the environment in force has git access; otherwise it
  answers nothing and makes no call, and git goes on to the next helper or
  asks. The server decides about every request: the helper is no protection
  by itself.

What to know about git access:

- Code running in a sandbox with git access can ask for the token the same
  way git does (`git credential fill`, or `bbraft-guest git-credential get`).
  Give git access only to sandboxes whose code you trust with it.
- The system helper is asked before the helpers in `~/.gitconfig`. A line
  `helper =` (empty) there turns it off, and with it git access for that user.
- A user who sets up git's own `store` helper makes git write the token to
  `~/.git-credentials`: git hands a credential that worked to every helper.
  A scrub removes that file; a snapshot taken before keeps it.

## Guest networking (TAP mode vs user-mode)

The image configures its NIC in exactly one of two ways, chosen by the node's
kernel command line; nothing in the image changes between them.

- **QEMU user-mode networking** (the explicit dev/test fallback,
  `-node.network-mode=user`): no `ip=` parameter. The image's
  `20-bbraft.network` DHCP configuration is unchanged, which is what the
  unprivileged KVM tests and QEMU slirp need.
- **TAP mode** (production): the node passes the static form
  `ip=<guest>::<gateway>:<netmask>:::<off>[:<dns0>[:<dns1>]]`.
  `bbraft-network-config.service` runs before `systemd-networkd.service` and
  writes `/run/systemd/network/10-bbraft-static.network`, ordered before
  `20-bbraft.network`, with `DHCP=no`, the address, the gateway and the
  configured public resolvers (networkd publishes them to
  `systemd-resolved`). The kernel `ip=` parameter and networkd therefore agree
  on the same address, and networkd keeps it rather than running a DHCP client
  for a server the node never chose.
  - The parser is strict and shell-only: kernel data is never evaluated,
    globbed or passed through `sh -c`. Exactly one `ip=` is accepted with an
    empty server/hostname/device, `autoconf=off`, plain IPv4 addresses, a
    contiguous `/8`..`/30` netmask, distinct usable unicast guest and gateway
    addresses (never loopback, unspecified, multicast, reserved or the limited
    broadcast address, and never the network/broadcast address of the subnet),
    and at most two unicast resolvers outside the guest subnet.
  - Malformed input **fails closed**: the generator writes a matching unit
    with `DHCP=no`, `IPv6AcceptRA=no` and `LinkLocalAddressing=no`, so networkd
    configures no address, DHCP or RA of its own instead of guessing or falling
    back to DHCP, and it logs the reason to the journal. The boot still
    completes, so the node can report and an operator can inspect the sandbox.
  - A **real failure** (unreadable command line, an unwritable
    `/run/systemd/network`, a failed atomic replace) is different: the unit
    exits non-zero and the `systemd-networkd.service.d` drop-in makes networkd
    `Requires=`+`After=` it, so networkd is not started and the image's DHCP
    unit cannot take over. The failed generator unit is visible in the journal,
    and the guest agent keeps serving over vsock, so the sandbox remains
    observable.
  - The stock `systemd-network-generator.service` is masked in the image, and
    the mask is not best-effort: two components parsing `ip=` could disagree
    about the address, gateway or DNS, so the build fails rather than leave
    both enabled. Exactly one component owns the kernel command line.
  - The generated unit contains no secret: only the guest address, gateway and
    the public resolvers the node already passes on the kernel command line.
  - **After a memory resume** the guest has a new address while
    `/proc/cmdline` still names the old one. The agent's `Resumed` writes the
    new address in the same `ip=` form to `/run/bbraft/network-ip` and runs
    the generator again; that file, when present, wins over `/proc/cmdline`,
    so a later networkd restart keeps the new address. It goes through the
    same strict parser: a malformed file fails closed exactly as a malformed
    `ip=` does (the no-address unit, exit 0). `/run` is a tmpfs, so a reboot
    drops the file and the boot's own command line applies again.
- Fast regressions: `images/net_config_test.sh` runs the real generator with
  injected command lines (`BBRAFT_CMDLINE_FILE`, `BBRAFT_NETWORK_DIR` and
  `BBRAFT_NETWORK_IP_FILE` are test-only overrides) and covers both modes plus the malformed table. The
  real boot path is exercised by the TAP-mode KVM acceptance run.

## Build steps (`images/build.sh`)

1. Validate host tools and every input that later feeds privileged arithmetic
   or deletion: image id is one safe component (`[a-z0-9][a-z0-9._-]`, max 64),
   `BBRAFT_IMAGE_DISK_GIB` is canonical digits 1..1024, `SOURCE_DATE_EPOCH` is
   canonical digits 1..4102444800, and the output/cache roots are not `/`.
   Length is checked before any shell integer comparison, so huge or
   leading-zero values fail cleanly. Refuse an existing
   `images/out/<version>/` before any expensive work; published versions are
   immutable. `BBRAFT_BUILD_START`, when supplied, is canonical digits and
   bounded before the duration arithmetic. Before sudo, `build.sh` asserts
   `pins.sh` `GO_VERSION` equals the `go` directive in `go.mod`, resolves
   `GO` (bare name, mise shim or explicit path) through its `GOROOT` to the
   real absolute `bin/go`, and requires `GOTOOLCHAIN=local go env GOVERSION`
   to match; it preserves that absolute path across sudo so secure_path cannot
   select an older Go. After the sudo re-exec it re-validates the inputs and
   re-runs both preflights. It also prints the host
   `qemu-system-x86_64 --version` and `qemu-img --version` read-only (no QEMU
   launch) for review-log evidence.
2. Fetch the pinned mkosi tarball into `images/.cache/`, verify sha256 and run
   `bin/mkosi` with `Format=directory`, the pinned `Snapshot=` and
   `images/mkosi.conf`. `mkosi.conf` sets `BuildSources=` to the empty string:
   the build does not mount the host source tree into the sandbox (the
   `.chroot` postinstall script is bound explicitly), which also keeps the
   workspace/cache under `images/.cache/` outside any configured source
   directory. Before `mkosi build`, `images/mkosi_config_check.py` imports the
   pinned mkosi source and calls its own
   `check_workspace_directory()` on the parsed exact build argv, so a
   workspace/source regression fails before packages or image files are
   touched. `make -C images mkosi-config-check` runs the same check when the
   pinned mkosi is cached (`MKOSI_BIN=` overrides the path).
3. Run `images/mkosi.postinst.chroot` inside the image (the `.chroot` suffix is
   required by mkosi 27.1): create `user` (uid/gid 1000, HOME `/home/user`,
   passwordless sudo), `/home/user/.ssh` (0700, empty), subuid/subgid, DHCP via
   systemd-networkd/resolved plus `systemd-networkd-wait-online`, VC/adapter
   modules, guest/grow/SSH-key units, timezone UTC, then explicitly
   `update-initramfs -c` for the installed kernel with `MODULES=most`. It also
   removes any package-generated `/etc/ssh/ssh_host_*`, enables
   `bbraft-ssh-host-key.service` and `ssh.service`, disables `ssh.socket`, and
   validates the committed `sshd_config` with `sshd -t` against a throwaway key
   that it then deletes.
4. Build `cmd/bbraft-guest` with the host Go (`CGO_ENABLED=0`) and install it
   as `/usr/local/bin/bbraft-guest`, driven by the unit in
   `images/mkosi.extra/`.
5. Install the pinned Go and Node tarballs after checking their sha256, add
   `/etc/profile.d` PATH entries and `/usr/local/bin` symlinks.
6. Verify the boot-critical drivers with `check_kernel_modules.sh`: a driver
   must be a real module in the initrd/modules tree or proven builtin by
   `CONFIG_<symbol>=y`/exact `modules.builtin`; absent everywhere fails. On
   Ubuntu `6.8.0-149-generic`, `CONFIG_VIRTIO_BLK/PCI/NET=y` while vsock and
   its virtio transport are modules. `check_kernel_modules_test.sh` covers
   module, config-builtin, modules.builtin-builtin and missing cases,
   including the old initrd-only rejection. It also requires `virtio_balloon`
   (module or builtin) and `CONFIG_PAGE_REPORTING=y` in the kernel config: the
   balloon's free page reporting lets the host reclaim what the guest freed.
7. `truncate` + `mkfs.ext4 -d` the image root, `e2fsck -fn`, convert to qcow2
   with `qemu-img`, check it, write `manifest.json`, run `verify.sh`, then
   `publish.sh` renames the staged version directory into place. Before mkfs,
   `build.sh` rejects any `/etc/ssh/ssh_host_*` file or a baked
   `authorized_keys` and requires sshd, ssh-keygen, the sftp server, the sshd
   config and all three new unit/script files. The stage leaf is the image id
   (inside a temporary parent) so the verifier's basename/id check is
   exercised on the real publish path. `publish.sh` takes an atomic `mkdir`
   lock, re-checks that the destination does not exist and only then performs
   a same-filesystem `mv`; an existing version and its sentinel contents are
   never touched. `images/publish_test.sh` covers no-clobber, sentinel
   survival, unsafe ids, mismatched manifest ids and lock serialization
   without root or QEMU.

Environment knobs: `BBRAFT_IMAGE_OUT`, `BBRAFT_IMAGE_CACHE`,
`BBRAFT_IMAGE_VERSION`, `BBRAFT_IMAGE_DISK_GIB`, `SOURCE_DATE_EPOCH`.
The test-only mode adds `BBRAFT_IMAGE_TEST_UNPINNED`,
`BBRAFT_IMAGE_TEST_OUT` and `BBRAFT_IMAGE_TEST_CACHE` (see its section).

## Guest contents

- Ubuntu 24.04, systemd, `bash -lc` as `user` (uid/gid 1000), HOME
  `/home/user`, passwordless sudo. The image includes the real `apt` package
  (mkosi itself uses the host apt, so the guest needs it explicitly for
  postinst cleanup and later use) and `tzdata` for UTC.
- `bbraft-guest.service`, enabled, root (Freeze/Thaw need `CAP_SYS_ADMIN`),
  AF_VSOCK port 10789 with the approved A1.1 defaults (`-guest.uid/gid 1000`,
  `-guest.home /home/user`, `-guest.tmp /tmp`, `-guest.freeze-lease 2m`,
  `BBRAFT_GUEST_*` fallbacks). The agent always listens on any vsock CID
  (`VMADDR_CID_ANY`), so a VM answers whatever CID the node gave it; a
  `-guest.vsock-cid` left in an old image's settings is ignored with a warning.
  It requires and is
  ordered after `bbraft-grow-root.service`, is ordered after
  `bbraft-ssh-host-key.service`, and is ordered after
  `systemd-tmpfiles-setup.service` and `network-online.target` (the network
  ordering is best-effort so a guest without a route still serves vsock). A
  failed grow therefore prevents readiness; the smoke test additionally
  asserts the root grew to the requested disk and that DHCP and DNS work.
  `/etc/bbraft/guest.env` sets
  `BBRAFT_GUEST_ARGS=-guest.vsock-port 10789`; other arguments can be appended
  there. The guest holds no platform credentials.
  The agent also answers `SetHostname` (the node's `AssignVM`): it validates
  the name, calls `sethostname(2)` and rewrites `/etc/hostname` atomically;
  `systemd-hostnamed` reads `/etc/hostname` and the kernel hostname, so
  `hostnamectl` reports the new name without further work.
- AF_VSOCK port 10790 is reserved, and nothing in an image may listen on it. The
  node connects to it when a guest falls silent after its VM was paused: the
  guest's kernel refuses each connection, and those answers get it heard again
  ([A guest that falls silent](node.md#a-guest-that-falls-silent-after-a-pause)).
  The smoke test fails when something listens there.
- `virtio_balloon` is loaded at boot (`modules-load.d/bbraft.conf`); with
  `CONFIG_PAGE_REPORTING` the host reclaims memory the guest has freed. The
  build's kernel check requires both.
- `bbraft-grow-root.service` (oneshot, enabled) grows a partition with
  `growpart` when needed, then resizes the root filesystem to the block
  device. `bbraft-guest.service` has `Requires=` and `After=` this unit.
- `bbraft-ssh-host-key.service` (oneshot, enabled) generates the per-boot
  ed25519 host key in `/run/ssh`; `ssh.service` (openssh-server) is enabled
  with `ssh.socket` disabled. See "SSH host identity and access" above.
- systemd-networkd DHCP on `en*`/`eth*`, systemd-resolved, systemd-timesyncd,
  with `systemd-networkd-wait-online.service` enabled.
- `virtio_blk`, `virtio_pci`, `virtio_net`, `vsock` and
  `vmw_vsock_virtio_transport` available; the first two are in the initrd.
- Go 1.27.3 (`GOTOOLCHAIN=local`), Node.js 24.22.2, `build-essential` (gcc,
  make), git, curl, ca-certificates, jq, Podman 4.9.x with uidmap,
  slirp4netns, fuse-overlayfs and passt for rootless operation, OpenSSH server
  and client with sftp-server, and `cloud-guest-utils` for growpart.
- `bbraft-toolchain-check` runs the in-guest acceptance checks below.
- First boot is clean: `/etc/machine-id` empty, `/var/lib/dbus/machine-id`
  symlinked, systemd random seed removed, hostname `bbraft-guest`, timezone
  UTC, no SSH host key, and no `authorized_keys`. No coding agents and no
  credentials are preinstalled.

The in-guest check, `bbraft-toolchain-check`, verifies uid/gid/HOME,
passwordless sudo, Go/Node/gcc/make/git/curl/jq versions, the five modules,
a DHCP address (bounded 60 s retry) and DNS resolution, that ext4 fills the
block device within 5% (ext4 inode/group metadata), sshd's enabled/active
units, the per-boot ed25519 host key (0600 root, no `/etc` key, effective
`sshd -T` policy, loopback `ssh-keyscan` fingerprint equal to the key file,
key stable across an sshd restart), `growpart` availability, rootless Podman,
and an offline `podman import` + `podman run --network=none` using the image's
static busybox. Geometry is read as uid 1000 via `statfs` and
`/sys/class/block/<dev>/size`, not root-only `blockdev`/`dumpe2fs`. It prints
versions and paths only, never the caller's environment or a private key; the
host key fingerprint it prints is public and is what the node publishes.

## Smoke test (`images/smoke.sh`)

Runs unprivileged and starts QEMU directly (no libvirt):

```sh
make -C images smoke
images/smoke.sh --image-dir images/out/ubuntu-24.04-v2 --disk-gib 12 --cid 42 --keep
make -C images smoke-unpinned-test  # explicit disposable test image selection
```

The default selection is always the pinned `images/out/<version>` image; the
test target passes `--image-dir images/out-unpinned-test/<version>-unpinned-test`
explicitly. It verifies the manifest first, creates a 12 GiB qcow2 overlay on
`root.qcow2`, then boots that same overlay **twice** with `q35,accel=kvm`,
`-cpu Haswell-noTSX[,+vmx],enforce`, `-nodefaults`, 2 vCPU / 2 GiB,
virtio-blk, virtio-net (QEMU user networking), virtio-rng, a unique
`vhost-vsock-pci` CID, serial to a file, and `-sandbox on`. `--single-boot`
skips the second boot for quick manual runs; the acceptance run uses both.
The Go client at `images/smoke/` connects over AF_VSOCK
(`github.com/mdlayher/vsock` v1.4.0) and exercises Ping, Exec echo and
uid/HOME, cwd/env override, PutFile + Exec read + ownership + sha256, timeout
and explicit RPC cancellation (the setup must write an exact child-ready
marker and a canonical numeric PID; a spawned background child must die with
the group and must never write its completion marker, and a missing/malformed
setup is a failure, never a pass; a separate Exec checks this), and the
in-guest toolchain/rootless-Podman/root-growth/SSH script. Each boot ends with
`sync` and a clean guest `systemctl poweroff`; both must exit 0, and only
transport loss while the VM is actually going down is tolerated (the harness
still waits for QEMU to exit with status 0). SIGTERM/SIGKILL are only the
failure-path cleanup, so the next boot starts from a consistent disk. Boot
labels 1 and 2 gate the cross-boot checks: boot 1 seeds a test
`authorized_keys` as the sandbox user, the harness grows the stopped overlay
from 12 to 14 GiB, boot 2 requires the key to persist unchanged with
`user 0600`, the root device/filesystem to have grown, and then removes the
test key; the two boots must print different ed25519 host key fingerprints.
The Ping line
includes `boot_ready_ms` measured from QEMU start for milestone evidence
(observational only). The cancel path
waits for the exact `bbraft-smoke-child-ready` line, not arbitrary stdout.
The client strictly enforces the nodev1 frame contract: one started(pid>0),
stdout/stderr only between started and exit, one final exit, no unknown
frames, and never treats a nil exit code as success. `images/smoke/stream_test.go`
has scripted-stream regressions for each violation and cancels the
per-command context on early stream errors. The client uses
`guestv1.NewGuestClient`; its module additions are coordinated by the lead
with the guest package.

Cleanup uses the exact QEMU PID it started for each boot: SIGTERM, ten
seconds, then SIGKILL. On failure it prints the last 200 serial lines and
QEMU stderr for every boot and keeps the temporary directory; on success it
removes it unless `--keep` is given. Missing `/dev/kvm`, `/dev/vhost-vsock`
or their write permission is a hard failure, not a skipped pass.

The CPU policy is the node's, not an image-local one: `images/smoke.sh`
builds the smoke client and runs its `-resolve-cpu` mode, which calls the
shared `internal/node/qemu` helpers (`DetectHostCPU` + `ResolveCPU`,
`DefaultCPUModel = Haswell-noTSX`). The production model is fixed with
`enforce` always (QEMU's default policy would warn/filter an unsupported
feature and still boot), and the harness never falls back to `-cpu host`,
`-cpu max` or TCG. A test-only test override is explicit: the rebuilt base
exports `BBRAFT_TEST_CPU_MODEL=host`, each wrapper reads it once at the entry
boundary, and forwards `-cpu-model host` plus the deliberate internal
`-cpu-model-test-host` opt-in to the Go client. The client then calls
`qemu.ResolveTestCPU`, which accepts exactly `host` and otherwise shares the
policy; the override applies to both the early CPU-only probe and the real
smoke QEMU argv. `max` is always rejected, an unset variable keeps the
production default, and `host` without the opt-in is refused. With the test
host model the guest CPUID vendor and features follow the host, not the fixed
Intel model; the policy still appends no `+svm` on an AMD host. Nested mode is
separate: `auto|on|off`, default `auto` through
`--cpu-nested`/`BBRAFT_SMOKE_CPU_NESTED`. In phase 0.5 the fixed model is an
Intel model, so `auto` adds `+vmx` only on a GenuineIntel host where every
CPU advertises vmx; an AMD host gets no nested feature (no `+svm` — the
Intel CPUID vendor would make in-guest `kvm_amd` refuse nested
virtualization), `on` fails clearly on AMD or vmx-less Intel, and `off` never
adds one. `off` needs no host facts at all, and an `auto` detection failure
clears the partial facts and resolves with none (matching the node's
`qemu.Start`); the reason always goes to stderr so stdout stays
machine-parseable. The resolved feature is passed to the guest toolchain
check via `-expect-nested`, which proves it in `/proc/cpuinfo` and does not
hard-require vmx. Vsock CIDs must be
3..4294967294 (0xffffffff is the reserved `VMADDR_CID_ANY`) and ports must be
nonzero; both the shell wrapper and the Go client reject invalid values before
QEMU starts. The client waits for Ping with gRPC `WaitForReady` for the whole
timeout, and the in-guest check retries DHCP/DNS, so QEMU boot timing does not
race the assertions.

## CPU probe (`images/cpu_probe.sh`)

`make review` gates the expensive mkosi build behind a cheap, unprivileged,
CPU-only QEMU probe. The thin wrapper builds the smoke client and runs its
`-probe-cpu` mode, which:

1. resolves the CPU with the same shared helpers as smoke (above) and
   requires read-write access to `/dev/kvm` before launching anything;
2. starts `qemu-system-x86_64` with `-machine q35,accel=kvm`, the resolved
   enforced `-cpu`, `-S` (paused, nothing boots: no kernel, initrd or disk),
   `-nodefaults`, `-sandbox on`, and a private QMP unix socket, in its own
   process group;
3. proves real readiness through the shared `internal/node/qmp` client: a
   full greeting/capabilities handshake, a `SO_PEERCRED` check that the
   socket's peer PID is exactly the child it started, `query-status`
   accepting only `prelaunch` or `paused` with `running=false` and both
   fields present (QEMU 8.2.2 `qapi/run-state.json` semantics), and
   `query-cpus-fast` reporting exactly one fully-realized CPU (cpu-index,
   positive thread-id and qom-path all present) for the probe's `-smp 1`;
4. stops the child only through the verified peer: QMP `quit`, a bounded
   wait, then SIGTERM and SIGKILL to the child's process group, and proves
   the whole group is gone (`kill(-pgid, 0)` = `ESRCH`) — a reaped leader
   with a surviving descendant (one holding the inherited stderr past
   `cmd.WaitDelay`) is a cleanup failure, not a success. `quit` is never sent
   to a socket whose peer was not proven to be the child; a mismatched peer
   is only closed, and the probe fails.

The wrapper only parses arguments and builds the client into the gitignored
`images/.cache/cpu-probe/` cache, then `exec`s it, so the wrapper PID is the
Go process itself: `SIGINT`/`SIGTERM` reaches the client's
`signal.NotifyContext` directly (installed before QEMU starts), and the exit
status propagates unchanged. Cleanup uses its own context, so an interrupt
cancels readiness but still quit/kills/reaps the child; a signal that arrives
during cleanup is reported as an interruption, never as a success.

`PASS` is printed only after readiness is proven AND cleanup succeeded AND the
run was not interrupted. `images/cpu_probe_test.sh` exercises all of this with
a fake QMP server
(`images/fake_qmp.py`) and fake QEMU binaries: resolver matrix (Intel vmx,
AMD none-with-reason, on/off/degradation), argv shape, rejected states and
malformed replies, fatal child, alive-but-no-QMP timeout, wrong socket peer,
quit/TERM-ignoring escalation with reaping, the leader-exits-descendant
case, and SIGTERM during readiness and during cleanup (a Python driver starts
the wrapper in its own session and signals exactly that PID); the test's exit
trap independently kills exactly the recorded fake process groups. No real
QEMU is needed.

## Review targets and the KVM presence gate

`review-node` and `review-all` both build on `review-prereqs` (the repository
`make check`, the image-local `make check` and the CPU probe, each run
exactly once) and gate the expensive image build behind
`images/kvm_gate.sh`: every required top-level test name must appear as an
exact line in `go test -list` of `./internal/node` (whose exit status is
checked, so a compile failure also fails the gate) before `build.sh` runs —
a renamed or not-yet-published test fails the review instead of silently
matching nothing, because `go test -run` would otherwise exit 0 on an empty
match (and `go test -list` cannot match subtest patterns at all).
`kvm_gate_test.sh` verifies the gate itself with a fake `go` binary
(empty listing, ok-summary-only, partial match, similar-name prefix and
compile failure).

`review-node` (the A2 gate, no role tests) then builds the image, boots the
smoke, and runs the non-snapshot conformance subset plus the ownership and
reconnect regressions, verbosely. `review-all` (the full A3 gate) adds, all
before the image build: a freshly built `bbraft-node` binary and the
mandatory `bbraft_node` role review wrapper
(`infra/ansible/roles/bbraft_node/tests/controller.sh`), then after
build/smoke runs the full direct+link conformance including Snapshot and the
focused regressions (`TestKVMOwnershipAndDiskGrowth`, `TestKVMLinkReconnect`,
`TestKVMSnapshotIntegrityAndGrowth`, `TestKVMGuestAgentCrashDuringFreeze`,
`TestKVMNodeManagerRestartDuringFreeze`), verbosely. Exactly one root check
and one image build happen per invocation.

`review-node` (in `images/Makefile`) depends on `review-prereqs`, so the
image is built and smoke-tested once, then runs A2's real-KVM conformance and
ownership/reconnect tests in the same VM. Those tests use
`BBRAFT_TEST_KVM=1`, `BBRAFT_TEST_IMAGE_DIR=<images>/out`, and a short
large-disk temporary directory for both `TMPDIR` and `GOTMPDIR`
(`KVM_TMP`, default `$HOME/.bbk`) to stay clear of tmpfs and the 107-byte
Unix socket path limit even after `t.TempDir`'s per-test suffix and the VM
work directory. `review` remains usable on its own.

## Publishing an image

An image is large, needs root to build and is not the same bit for bit when it is
built again, so a release can carry the one that was tested. `images/pack.sh` packs
a built directory, in parts that a GitHub release accepts, and uploads nothing:

```sh
images/pack.sh images/out/ubuntu-24.04-v8 /srv/release
images/chromium_fetch.sh mirror /srv/release     # the pinned Chromium, for those who build
```

Who publishes the files passes on Ubuntu's packages and Chromium: their licence
texts are in the image under `/usr/share/doc`, and `packages.json` lists every
package with its version.

To use a packed image, download its files into an empty directory and:

```sh
sha256sum -c bbraft-image_ubuntu-24.04-v8.sha256
cat bbraft-image_ubuntu-24.04-v8.tar.zst* | tar --zstd -xf -
images/verify.sh --no-qemu-img ubuntu-24.04-v8    # from a checkout
```

Then name the directory in `bbraft_node_images`.

## Test-only unpinned archive mode

The orchestrator authorized a test-only build from the live Ubuntu archive
while the pinned snapshot is unavailable, to unblock Milestone 2 image/KVM
gates. It is for throwaway VM builds only and is never a release path: the
pinned version, snapshot, mkosi/Go/Node pins, checksums, signature/keyring
verification and `SOURCE_DATE_EPOCH` are unchanged, and only the Ubuntu apt
snapshot selection differs for that one build.

- **Opt-in.** `BBRAFT_IMAGE_TEST_UNPINNED=1`; only unset or exactly `1` is
  accepted. The value is in build.sh's `sudo --preserve-env` list, so the
  re-exec keeps the explicit choice, and there is no flag or implicit path
  into this mode.
- **Id.** The normal id plus `-unpinned-test`
  (`ubuntu-24.04-v1-unpinned-test`). Suffixing is idempotent across the sudo
  re-exec, so an explicit `BBRAFT_IMAGE_VERSION` that already carries the
  suffix is not doubled. A pinned build refuses an id with the marker, and a
  mid-string marker, a second marker before the suffix, or an id longer than
  64 characters fails before preflight and before any download.
- **Roots.** `images/out-unpinned-test` and
  `images/.cache-unpinned-test`, overridable with `BBRAFT_IMAGE_TEST_OUT` and
  `BBRAFT_IMAGE_TEST_CACHE`. build.sh canonicalizes existing symlink
  components (`readlink -m`) and rejects roots that equal or overlap either
  pinned root (or each other). The caches are isolated by mode, not only by
  image id, so an unpinned apt/mkosi cache can never steer a pinned build.
- **mkosi input.** The build passes `--snapshot ""` plus
  `--mirror http://archive.ubuntu.com/ubuntu`. In mkosi 27.1,
  `ConfigAction` records a CLI empty value by setting `<dest>_was_none`, and
  `ParseContext.finalize_value` then skips the value from `mkosi.conf` and
  treats the optional setting as explicitly reset; the resolved
  `Config.snapshot` is `None`. build.sh does not trust that by inspection:
  before `mkosi build` it runs `mkosi_config_check.py
  --expect-snapshot none --expect-mirror <mirror>` on the exact argv, which
  imports the pinned mkosi and asserts the resolved `Config` objects.
  `make mkosi-config-check` runs the same check for the pinned and test modes
  when the pinned mkosi is cached. The mirror is the primary archive mirror;
  mkosi keeps its normal `security.ubuntu.com` endpoint for security updates.
- **Manifest.** Schema version 1, `id`, `root` and the exact four-artifact set
  are unchanged. A test manifest adds
  `distribution.snapshot: "unpinned"` and `distribution.mirror`. The node
  image loader (`internal/node/storage`) decodes only `schemaVersion`, `id`,
  `root` and `artifacts`, so it installs the test image without a contract
  change; `images/unpinned_manifest_test.go` builds a genuine qcow2 with real
  artifact hashes and asserts the image actually appears in
  `storage.VerifyImages`.
- **Verification and release.** `images/verify.sh` accepts a test-marked image
  only when the id suffix and unpinned snapshot are both present and the
  mirror is a non-empty http(s) URL; ordinary/legacy manifests are unchanged.
  `images/publish.sh` refuses either reserved marker independently, with no
  environment bypass, and keeps publishing ordinary/legacy manifests.
- **Materialization.** `images/stage_test.sh` is the only mover for test
  images. It enforces the same safe id grammar and 64-byte bound as
  build/publish, requires the suffixed id and both markers, requires the
  destination parent to be exactly `IMAGE_TEST_OUT`, and performs a
  no-clobber same-filesystem rename under a `.lock`. Its canonical path
  policy is symmetric with build.sh: the test output must not equal or overlap
  the release output, the pinned cache or the test cache in either direction,
  and symlink aliases are resolved first; an ancestor of `images/out` can no
  longer receive a destination. There is no allow-unpinned option in
  `publish.sh`.
- **Smoke selection.** `make smoke` still boots `images/out/<pinned version>`;
  `make smoke-unpinned-test` sources pins.sh inside the recipe and passes the
  test directory as one shell variable, so spaces, quotes or shell-looking
  text in a legitimate override stay argv data rather than recipe code.

Exact repeatable VM commands (`VM_HOME` is the throwaway VM user's home;
nothing is retained on a real host):

```sh
VM_HOME=<throwaway-VM-user-home>
cd "$VM_HOME/bamboo-raft"
make -C images check
make -C images mkosi-config-check
BBRAFT_IMAGE_TEST_UNPINNED=1 make -C images image-unpinned-test
make -C images smoke-unpinned-test
BBRAFT_TEST_KVM=1 \
  BBRAFT_TEST_IMAGE_DIR="$PWD/images/out-unpinned-test" \
  TMPDIR="$VM_HOME/.bbk" GOTMPDIR="$VM_HOME/.bbk" \
  go test -race -v ./internal/node -run 'TestKVMConformance(Direct|Link)$' -timeout 60m
```

The test output is disposable: it is never uploaded, published or retained as
a shared base, and `make -C images clean`/removing `out-unpinned-test` and
`.cache-unpinned-test` removes it.

## Reproducibility and limits

- mkosi, Go, Node and the Ubuntu archive snapshot are pinned by version and
  sha256/ID. `Snapshot=20261108T182718Z` (also in the manifest and documented
  in the pins table) fixes repository contents; `packages.json` records the
  exact installed package versions.
- `SOURCE_DATE_EPOCH` fixes file timestamps inside the root tree, but the
  ext4 superblock/UUID and qcow2 metadata carry build time. Do not claim
  bit-for-bit reproducibility until two builds produce matching hashes.
- `Format=directory` deliberately avoids a partition table and bootloader;
  this image is for direct kernel boot only.
- Phase 0.5 has no jailer, image signing, object-store upload or inbound
  networking. The node verifies hashes locally; artifacts are published as a
  local directory.
- Rootless Podman on ext4 uses `fuse-overlayfs`; the acceptance check is
  offline by design. General outbound container networking still relies on
  slirp4netns/passt.

## Memory snapshots: suspend and resume (Phase 5)

`bbraft-guest.service` has `Delegate=yes`. At start the agent moves itself
into `<unit>/agent` and creates `<unit>/commands` (cgroup v2 allows no process
in a group that delegates to children); every command it starts (Exec and
detached processes) is born in `commands` through `clone3`'s
`CLONE_INTO_CGROUP`. If that setup fails the agent logs it and runs as before,
and `PrepareSuspend` then refuses, so the node keeps no memory snapshot of that
guest. `-guest.cgroup-root` (default `/sys/fs/cgroup`, the cgroup v2 mount)
disables it only when set empty.

`PrepareSuspend` freezes, through `cgroup.freeze` and a bounded wait for
`frozen 1` in `cgroup.events`, the **freeze set**: the `commands` group, every
top-level cgroup except `init.scope` (PID 1), `system.slice` itself and the
groups that hold the agent, and every unit under `system.slice` except the
allowlist below. The top-level groups include `user.slice` (SSH sessions, user
services), `machine.slice` (rootful Podman and nspawn containers: their
processes are outside `system.slice` and `user.slice`, so without it a
container keeps running, and writing, while the snapshot is taken), a user's
own slices and groups such as Docker's under `/docker`. Naming slices one by
one would leave a group that is none of them running, so the set is "all but
what the resume needs". The allowlist keeps running what `Resumed` needs:

| Unit | Why it keeps running |
|---|---|
| `bbraft-guest.service` | serves `PrepareSuspend`, `Resumed` and `Thaw` (its `commands` group is frozen) |
| `systemd-journald.service` | every unit logs through it; frozen, it blocks them |
| `systemd-networkd.service` | `Resumed` reloads it and reconfigures the link |
| `systemd-resolved.service` | takes the new resolvers from networkd |
| `systemd-logind.service` | session bookkeeping systemd and `networkctl` go through |
| `dbus.service` | `networkctl` and the hostname change talk over D-Bus |

`PrepareSuspend` then syncs and drops the page cache when asked. It **looks at
the freeze set again** right before the file system freeze and freezes what
appeared meanwhile: a unit that started while the first groups were freezing,
or while the caches dropped, is frozen too. Then it freezes the root file
system as `Freeze` does and reports whether any process has `/dev/kvm` open.
The frozen groups are listed in `/run/bbraft/frozen-cgroups` (a tmpfs the file
system freeze never touches), so an agent that restarts while they are frozen
thaws them. `Thaw` with the token, or the watchdog when the lease ends, undoes
all of it (file system first, then the cgroups); the lease runs on the
monotonic clock, which does not count the VM's pause. A failure part way
undoes what was done, in reverse.

`Resumed` runs, in this order: the wall clock (`clock_settime`, first, so
every later step and file stamp sees the real time, not the snapshot's), the
file system thaw (the freeze only served the disk side of the snapshot, and
journald, networkd and the hostname file would block on it), 32 fresh bytes
into the kernel's pool (`RNDADDENTROPY`, then `RNDRESEEDCRNG`; before the
network, so nothing that connects draws from the pool a fork shares with its
siblings), the network
(the address file above, the generator, `ip link` down / new MAC / up, then
`networkctl reload` and `reconfigure`: networkd alone changes the addresses
and routes, applying the rewritten unit, and the agent never runs `ip addr` or
`ip route` itself, since two actors on them raced; the step ends only once the
NIC holds the new address alone and its default route goes via the new
gateway, waiting up to 10 s for networkd, and fails otherwise),
the sockets bound to the old address
and only those (`ss -K '( src <old> or src [::ffff:<old>] )'`, never loopback
or another address; after the network, so the new address is already there
for them to reconnect to), the hostname, and last the thaw of the cgroups:
nothing of the user runs before that, so no process sees the old clock,
randomness, address or hostname.

The wall-clock step is also the dangerous one: it jumps the clock forward, and
a systemd timer that was due during the pause fires and starts a unit in
`system.slice` before the network has moved. So `Resumed` **rescans the freeze
set** before the first step and again after the clock, the file system thaw,
the randomness and the network move. Every rescan freezes any group that
appeared unfrozen and goes on; the new group is thawed with the rest at the
end. The rescan after the network move comes before the old address's sockets
are closed, so a socket such a unit opened is closed with the others. `Resumed`
refuses only when a freeze fails (a group that does not report frozen in time);
its request fields are validated before the first step.

**Any `Resumed` failure leaves the groups frozen** (the file system thaw, once
done, stays done): the node discards that guest and boots the disk, and the
lease's watchdog, or a `Thaw` with the token, thaws what is left.

**What is left, plainly.** Rescans are polls, not a lock. A unit that started
after `PrepareSuspend`'s last rescan, or that starts between two `Resumed`
steps, runs until the next rescan: milliseconds, in which it may still see the
old network address or hostname, and, if it ran before the clock step, the old
time. A unit that starts after a rescan is frozen until the end of `Resumed`.
The first rescan freezes what it finds and goes on; the names of the groups it
froze are logged at debug level once the file system is thawed.

The memory helper on the node (not the guest) locks its pages with
`MCL_ONFAULT`; see "Memory helper" in [node.md](node.md#memory-helper).

## Guest agent integration

The guest API is approved: service `bbraft.guest.v1.Guest`, with Ping, Exec
(streaming `nodev1.ExecEvent`), PutFile (streamed header/data, response
`nodev1.PutFileResponse`), and token-bound Freeze/Thaw. `/etc/bbraft/guest.env`
contains `BBRAFT_GUEST_ARGS`, empty because the approved defaults are exactly
what the image needs (AF_VSOCK port 10789, uid/gid 1000, HOME `/home/user`,
tmp `/tmp`, 2-minute freeze lease). The host smoke client in `images/smoke/`
uses `guestv1.NewGuestClient` over `github.com/mdlayher/vsock`; it compiles and
runs once the guest runner's generated `internal/proto/guestv1` stubs are
merged into this worktree. No other image change is needed for that merge.

The file API requires the sandbox user to be able to open both configured
roots (`/home/user` and `/tmp`) as directories. If a root is search-only (for
example mode `0111`), Exec keeps working for known paths — traversal needs only
`x` — but every file RPC fails with `INVALID_ARGUMENT` naming the logical root
and `permission denied`; the guest never runs file operations as root or falls
back to another inode. Keep both roots readable by the sandbox user (`0755`,
and `1777` for `/tmp`).
