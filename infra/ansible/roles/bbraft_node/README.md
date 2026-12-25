# bbraft_node

Installs `bbraft-node`, the agent on one Debian 13 KVM host, from a
caller-built binary and a caller-supplied node token. The role installs QEMU,
the QEMU disk tools, `iproute2` and `nftables`, loads and persists the `tun`,
`vhost_net` and `vhost_vsock` modules (a module neither loaded nor built in
fails the play) and checks that `/dev/kvm`, `/dev/vhost-vsock`,
`/dev/vhost-net` and `/dev/net/tun` are character devices, prepares the root-owned directories of a **fresh v1
data root** and read-only image directories, installs verified guest image
versions, and renders a hardened systemd unit for the **root jail
supervisor**: every QEMU and `qemu-img` it starts runs jailed on its own uid
(docs/node.md, "Jailed QEMU").

The role is **not wired into `site.yml`** here: the shared playbook, inventory
and collection list belong to the lead. It never contacts a real host when run
through its tests.

Dependencies: `ansible-core` (2.22.0 tested) and `ansible.builtin` only. The
role-local filters use the Python standard library.

## Required variables

| Variable | Meaning |
|---|---|
| `bbraft_node_binary_src` **or** `bbraft_node_binary_url` | exactly one: a controller path to the built binary or a checksum-pinned HTTP(S) URL |
| `bbraft_node_binary_sha256` | required in both cases; 64 lowercase hex characters |
| `bbraft_node_token` **or** `bbraft_node_token_src` | exactly one: the raw token value or a controller file holding it |
| `bbraft_node_images` | nonempty list of controller paths to image version directories |
| `bbraft_node_network_prefix` | private guest IPv4 range (`/8` to `/30`), for example `10.42.0.0/16` |
| `bbraft_node_network_gateway` | the node's address inside that range; guests' default gateway |
| `bbraft_node_ssh_ingress_addr` | node address SSH ingress ports are published on (may be a tailnet address) |
| `bbraft_node_ssh_ingress_iface` | host interface ingress is bound to; must differ from the VM bridge |
| `bbraft_node_ssh_port_range` | inclusive SSH ingress port pool `min-max`, ports `1024` and above |
| `bbraft_node_jail_uid_range` | jail uid=gid pool `min-max`, `0 < min < max < 2^31`, used by no host account or group |
| `bbraft_node_jail_io_device` | `MAJ:MIN` of the whole disk holding the data and image dirs |
| one of `bbraft_node_jail_io_{read,write}_{bps,iops}` | at least one positive per-VM `io.max` rate; no hardware default is guessed |
| `hardening_vm_bridge_interfaces` (inventory) | the hardening role's forward allowance: must contain `bbraft_node_network_bridge` and must not contain `bbraft_node_ssh_ingress_iface` |

Optional jail inputs: `bbraft_node_jail_qemu_binary`
(`/usr/bin/qemu-system-x86_64`), `bbraft_node_jail_tool_binary`
(`/usr/bin/qemu-img`), `bbraft_node_jail_firmware` (Debian 13's
`/usr/share/seabios/bios-256k.bin`, `/usr/share/qemu/linuxboot_dma.bin`,
`/usr/share/qemu/kvmvapic.bin`) and `bbraft_node_jail_library_dirs` (`[]`,
the binary's Debian multiarch default).

There is no repository default for the binary, its checksum or the token. A
local source is checked before anything is copied, so a missing file or a
checksum mismatch leaves an installed binary untouched. An HTTP download uses
`get_url` with `checksum: sha256:<value>`. The installed copy is checked again
before the unit is written.

The token is written byte-for-byte (no added newline) to a regular file owned
by root, mode `0600` or `0400`, and at most 8192 UTF-8 bytes; its
task and assertions use `no_log`. `bbraft_node_token_src` is copied
byte-for-byte and must contain one nonempty token line after trimming. Both
secrets belong in a vault or the gitignored inventory, never in the repository
or the inventory example.

## Files and permissions

| Path (default) | Mode / owner | Content |
|---|---|---|
| `/usr/local/bin/bbraft-node` | `0755` root:root | caller-built binary |
| `/etc/bbraft-node-v1` | `0750` root:root | configuration |
| `/etc/bbraft-node-v1/node.token` | `0600` root:root | raw node token |
| `/etc/bbraft-node-v1/server-ca.pem` | `0644` root:root | copy of the controller CA bundle (only with TLS and a CA source) |
| `/var/lib/bbraft-node-v1` | `0700` root:root | lock, jail state, VM disks, QMP and console sockets, console logs |
| `/var/lib/bbraft-node-v1/.bbraft-node-data-v1` | `0600` root:root | v1 data-root marker (`bbraft-node data root v1`) |
| `/var/lib/bbraft-node-v1/images` | `0555` root:root | published image versions |
| `/var/lib/bbraft-node-v1/images/<id>` | `0555` root:root | exactly the five files below, `0444` |
| `/etc/systemd/system/<service>.service` | `0644` root:root | hardened unit; `bbraft_node_unit_path` must be named `<bbraft_node_service>.service` |
| `/etc/udev/rules.d/60-bbraft-kvm.rules` | `0644` root:root | Debian's `kvm` group and `0660` on `/dev/kvm` and `/dev/vhost-vsock` (not relied on by the root supervisor) |
| `/etc/modules-load.d/bbraft-vhost-vsock.conf` | `0644` root:root | loads `tun`, `vhost_net` and `vhost_vsock` at boot |
| `/etc/bbraft/s3.env` | `0600` root:root | colocated Garage's non-secret S3 settings (written by the `garage` role) |
| `/etc/bbraft/s3-secret-access-key` | `0600` root:root | colocated Garage's secret; systemd copies it as a credential |
| `/etc/bbraft-node-v1/s3.env` | `0600` root:root | remote-mode non-secret S3 settings (written by this role) |
| `/etc/bbraft-node-v1/s3-secret-access-key` | `0600` root:root | remote-mode secret (written by this role, `no_log`) |

An image version directory contains exactly `kernel`, `initrd`, `root.qcow2`,
`packages.json` and `manifest.json`; from image v7 on also
`inspector.cpio.zst`. Each first install uses a unique hidden
`.staging-*` directory at the image root, outside the version directory; the
node ignores invalid image ids. Staging and binary candidates are removed in
an `always` block, and image publication uses `mv -nT` so a concurrent apply
can never replace a version that won first. Verification markers are never
written inside a version.

The role refuses weaker or class-shadowed modes: token `0600`/`0400`, config
`0750`, data `0700`, image directories `0555`, image files `0444`, the binary
`0755`, and unit/udev/module/TLS-CA files `0644`. The service is not the image
owner or group, so exact world-readable/traversable masks are required rather
than a mode whose owner/group class shadows a missing world bit.

## Fresh v1 data root (Phase 0.5 upgrade)

Phase 1 never reuses a Phase 0.5 data dir. Before any task that changes the
host, `tasks/data-dir-check.yml` reads `bbraft_node_data_dir` without
following a symlink and accepts only:

- an absent path (created `0700` root:root, then the marker is written);
- the supervisor's own `0700` directory that is empty (the marker is
  written);
- the supervisor's own `0700` directory holding the exact marker
  `.bbraft-node-data-v1`: a regular, single-link, `0600` root:root file
  whose bytes are exactly `bbraft-node data root v1\n` (nothing changes).

The role-owned module `library/bbraft_node_data_root.py` does this on
descriptors without following a final symlink. `observe` (read-only) records
the state with the parent, root and marker identities; `acquire` acts only on
exactly that observation: an absent root is created by an exclusive `mkdirat`
(anything that appeared meanwhile is refused and never chowned or chmod'ed),
an empty root is marked by an exclusive `O_EXCL` no-follow create (a planted or
wrong marker is refused, never skipped), a current root is re-proven by root
and marker identity, and every path fsyncs the marker, the root and its
existing configured parent again so an earlier failed barrier is repaid.
`verify`, the last task before the service starts, re-proves the same
identities. An uncertain marker publication is preserved and refused; nothing
is ever removed.

Everything else is refused unchanged: a non-empty directory without the
marker (including root-owned legacy data), a foreign owner, group or mode, a
symlink, a non-directory, and a marker of any other bytes, type, mode, owner
or link count. The role never chowns, copies, migrates or deletes old data,
and it neither creates nor removes the old `bbraft-node` account. See
docs/node.md, "Upgrading from Phase 0.5".

On a real host (`bbraft_node_manage_service`) `tasks/host-checks.yml` also
reads, before the unit is written: systemd `>= 254` (`bbraft_node_systemd_min_version`
may raise that floor, never lower it); that no `getent` passwd or group id
lies inside the jail uid range; that the mount holding the data root (the
data dir itself when it exists, else its existing configured parent) is not
`nodev`, `nosuid` or `noexec`; and that the QEMU binary, `qemu-img` and
each firmware file are root-owned regular files only root can write. The
binary re-proves each at startup and fails closed.

## Object store (Phase 2, optional)

Snapshots need an S3-compatible store. The role is off by default and turns
the object store on in exactly one of two ways:

| Mode | Variables | Files |
|---|---|---|
| colocated Garage | `bbraft_node_s3_env_file: "{{ garage_credentials_file }}"` (default `/etc/bbraft/s3.env`); `bbraft_node_s3_secret_file` (`/etc/bbraft/s3-secret-access-key`) | the `garage` role writes both: an env file with exactly `BBRAFT_S3_ENDPOINT`, `_REGION`, `_BUCKET`, `_PATH_STYLE` and `_ACCESS_KEY_ID`, and a separate secret file. If the inventory overrides `garage_secret_file`, set `bbraft_node_s3_secret_file` to the same path |
| remote S3 | `bbraft_node_s3: {endpoint, region, bucket, path_style, access_key_id}` plus `bbraft_node_s3_secret_access_key` (inventory/vault) | the role writes `/etc/bbraft-node-v1/s3.env` and `/etc/bbraft-node-v1/s3-secret-access-key` (`bbraft_node_s3_managed_{env,secret}_file`), never logging the secret |

Setting both modes, setting `bbraft_node_s3_secret_access_key` in colocated
mode, or leaving the remote secret empty is a validation error. The endpoint
must be an `http(s)` URL without userinfo or a query; the bucket is a
lowercase S3 name; the region and access key id are nonempty tokens; the
secret is one nonempty line of at most 8192 bytes without surrounding
whitespace. In both modes the configured env and secret files must already be
regular files owned by the service (root on a host), mode `0600` or `0400`, or
the play refuses before the unit is written.

The unit then renders, in this order:

```ini
EnvironmentFile=<env file>
LoadCredential=s3-secret-access-key:<secret file>
Environment=BBRAFT_S3_SECRET_ACCESS_KEY_FILE=%d/s3-secret-access-key
```

`Environment=` comes after `EnvironmentFile=` so the credential path wins.
systemd copies the secret to the unit's credential directory as a `0400`
file owned by the service (root), which the node's
`BBRAFT_S3_SECRET_ACCESS_KEY_FILE` opens: a regular file, mode `0600` or
stricter, no symlink. (A unit with a non-root `User=` gets its copy as `0440`,
read granted through an ACL; the check accepts that only inside the
`CREDENTIALS_DIRECTORY` systemd sets for the service.) No secret value is ever placed in an environment file,
the unit, or a log.

`bbraft_node_chunk_cache_bytes` (default `8589934592`, 8 GiB; binary default)
renders `-node.chunk-cache-bytes` only when the object store is configured;
`0` disables the local chunk cache under the data dir. Phase 2 off renders
none of these directives or the flag, keeping Phase 1's unit unchanged.

## Server link TLS (Phase 2b)

D13: the node dials the server over TLS 1.3 (no client certificate; the node
authenticates with its token) when `bbraft_node_server_tls: true`. The three
variable names are a contract with the server side.

| Variable | Meaning |
|---|---|
| `bbraft_node_server_tls` | boolean, default `false`; on renders `-server.tls` (as one `-server.tls=true` token, so Go's flag parser keeps reading) |
| `bbraft_node_server_tls_ca_file` | controller path to the PEM CA bundle; empty uses the system roots; must be a regular file of at most 1 MiB holding at least one `-----BEGIN CERTIFICATE-----` |
| `bbraft_node_server_tls_server_name` | certificate name verified against the server; empty uses the host part of `server.addr` (the binary's default) |
| `bbraft_node_server_tls_ca_path` | installed copy, default `{{ bbraft_node_config_dir }}/server-ca.pem`, `0644` root:root |

With TLS on, `bbraft_node_server_addr` may name any host the node can resolve:
DNS names and public IPs are allowed because the certificate authenticates the
server. The wildcard address is still refused (it names no server), and the
`host:port` syntax and port range are still checked. With TLS off the phase 2a
rule stays: `localhost`, a loopback or a private (RFC 1918 / ULA) literal IP
only, because the link is plaintext. Setting the CA source or the server name
without TLS is a validation error, and so is a CA source that is missing,
empty, over 1 MiB or holds no PEM certificate.

The role installs the CA bundle at the fixed config path and renders exactly
that path in the unit; the controller path never reaches the host. The bundle
is public material (a certificate, no key), so it is `0644` root:root like the
unit; the token remains the only credential. An install without TLS renders
none of the three flags and installs no CA file.

## Self-fence and lazy restore (Phase 2b)

`bbraft_node_self_fence_seconds` is `0` (off) or `30..3600`: after that many
seconds without a byte read from the server the node hard-stops every
READY/BOOTING VM at once (boots canceled, QEMU killed through the jailer, no
final snapshot, disk kept), marks each STOPPED with `fenced_at_unix_ms`,
persists it and pauses hydration. A check every second bounds the lateness to
one second; StartVM clears the marker. The flag is always rendered, `0`
included, so the unit states the setting.

The role default is **60 when an object store is configured** (either S3 mode)
and `0` otherwise, because only an object store lets a lost node's sandboxes
move. The timing rule: the server moves a lost node's sandboxes
`grace − (30 s inventory poll + 15 s)` after the last contact, so with the
default 120 s grace the fence must fire within 75 s of the last healthy
contact; 60 s plus the node's 1 s check fits. An idle healthy link is heard
about every 20 s (the hub's 20 s keepalive plus a 10 s read timeout), which is
why the node refuses anything below 30 and the role mirrors that bound.

The lazy restore knobs are the binary's defaults, rendered explicitly:

| Variable | Default | Flag | Bounds |
|---|---|---|---|
| `bbraft_node_lazy_fetch_parallel` | `8` | `-node.lazy-fetch-parallel` | `1..64` background chunk fetches |
| `bbraft_node_lazy_fetch_timeout` | `2m` | `-node.lazy-fetch-timeout` | `10s..1h` a guest waits for one chunk |
| `bbraft_node_read_order_window` | `30s` | `-node.read-order-window` | `0s..10m` how long a lazy restore records the guest's first reads (its read order) before the background copy starts; `0` records nothing |
| `bbraft_node_lazy_reconnect_seconds` | `60` | `-node.lazy-reconnect-seconds` | `1..3600` QEMU NBD reconnect delay while the node restarts its export |

Durations are validated as Go durations in exact nanoseconds and within those
bounds, so a malformed or out-of-range value never reaches the unit.

## Memory snapshots (Phase 5, optional)

`bbraft_node_memory_snapshots_max` is the disk budget, in bytes, of the memory
snapshots the node may hold; `0` (the default) leaves the capability off and
the unit exactly as before. Above `0` (at most 9223372036854775807, the node's int64 limit) the role:

- renders `-node.memory-snapshots-max <bytes>` (env fallback
  `BBRAFT_NODE_MEMORY_SNAPSHOTS_MAX`);
- adds `CAP_IPC_LOCK` to `CapabilityBoundingSet=`. It is **required**: the
  memory helper (`bbraft-node` re-executed, docs/node.md "Memory helper")
  calls `mlockall` so neither the snapshot key nor guest RAM can reach swap,
  and without the capability the kernel checks `mlockall(MCL_CURRENT)` against
  the helper's whole virtual size, Go's reservations included, so it fails.
  The node runs as root, so the bound is enough; `AmbientCapabilities=` stays
  empty;
- sets `LimitMEMLOCK=167772160` (160 MiB). The helper's ceiling is
  `max(WriterMemory, ReaderMemory)` of the snapshot format at its 8-worker
  maximum plus a 64 MiB runtime reserve, about 148 MiB; the limit is that
  rounded up to the next 10 MiB. The helper only raises its own limit, never
  past this hard limit;
- creates `<data dir>/memory` (`bbraft_node_memory_dir`) at `0700`, owned by
  the data root's owner (root), before the node starts. It holds only the
  helper's key file (`node-key`); the snapshot files are under
  `<data dir>/vms/<id>/memory/`, made by the node.

**Swap.** Guest RAM that reaches swap would be on disk in the clear, so the
helper's locked pages are backed by a second line: encrypted swap (the
[`swap` role](../swap/README.md)) or none. `bbraft_node_swap` says which the
host has: `encrypted`, `none` or `plain`. It follows the swap role's own
`swap_encrypt` when the inventory defines it (`true` is `encrypted`, `false`
is `plain`), so the two cannot disagree silently; otherwise it is `plain`, and
a host without any swap sets it to `none` explicitly. A budget above `0` with
`plain` swap stops the run in `validate.yml` before anything changes, unless
`bbraft_node_allow_plain_swap: true` accepts the risk. With a budget of `0`
any swap state passes. The role does not probe the host: this is the state the
operator declares.

## Output journals (Phase 4)

The node keeps the raw output of captured commands in journals under
`<data dir>/output` until the server has collected and acknowledged it. Two
variables bound the disk they use; both are rendered always, with the binary's
defaults:

| Variable | Default | Flag | Bounds |
|---|---|---|---|
| `bbraft_node_output_journal_max` | `4294967296` (4 GiB) | `-node.output-journal-max` | bytes for all journals together: `1..2^60`; at least `524288` (512 KiB) while the per-sandbox bound is `0` |
| `bbraft_node_output_journal_max_per_sandbox` | `0` | `-node.output-journal-max-per-sandbox` | one sandbox's share: `0` (a quarter of the total), else `131072` (128 KiB) or more and not above the total |

The role refuses what the node refuses (`tasks/validate.yml`), so a bad value
never reaches the unit. Output over a bound is not kept (the server sees a gap);
the command is never slowed. See [node.md](../../../../docs/node.md#the-output-journal).

The role creates and checks nothing for the journals: the node makes
`<data dir>/output` itself (mode `0700`) inside the data dir the role already
creates, so there is no new directory task. Leave room for the bound beside the
chunk cache and the VM disks.

## Console logs

What a guest prints on its serial console is kept in a bounded log in the VM's
directory. The bound is rendered always, with the binary's default:

| Variable | Default | Flag | Bounds |
|---|---|---|---|
| `bbraft_node_console_log_max` | `2097152` (2 MiB) | `-node.console-log-max` | bytes for each VM: `65536` (64 KiB) to `1073741824` (1 GiB) |

See [node.md](../../../../docs/node.md#the-serial-console).

## Unit and flags

`ExecStart` contains only the exact typed flags from
`cmd/bbraft-node/config.go`; every argv element is quoted by
`bbraft_node_systemd_exec_quote`. There is no `-node.id` line when
`bbraft_node_id` is empty: the binary uses the hostname, as A2.3 requires.

| Flag | Env fallback | Role default | Meaning |
|---|---|---|---|
| `-server.addr` | `BBRAFT_SERVER_ADDR` | `127.0.0.1:7701` | server node port; plaintext keeps the host to localhost, a loopback or a private IP, TLS allows any non-wildcard host |
| `-server.tls` | `BBRAFT_SERVER_TLS` | `false` (rendered only when on, as `-server.tls=true`) | dial the server over TLS 1.3 |
| `-server.tls-ca-file` | `BBRAFT_SERVER_TLS_CA_FILE` | installed `server-ca.pem` path (omitted; system roots when no CA source) | CA bundle that signed the server certificate |
| `-server.tls-server-name` | `BBRAFT_SERVER_TLS_SERVER_NAME` | empty (omitted; host of `server.addr`) | certificate name verified against the server |
| `-node.id` | `BBRAFT_NODE_ID` | empty (omitted; hostname) | node identity |
| `-node.token-file` | `BBRAFT_NODE_TOKEN_FILE` | `/etc/bbraft/node.token` | raw token file |
| `-node.data-dir` | `BBRAFT_NODE_DATA_DIR` | `/var/lib/bbraft` | writable state root |
| `-node.image-dir` | `BBRAFT_NODE_IMAGE_DIR` | `/var/lib/bbraft/images` | read-only image root |
| `-node.default-image` | `BBRAFT_NODE_DEFAULT_IMAGE` | empty (omitted) | first verified image when empty |
| `-node.cpu-model` | `BBRAFT_NODE_CPU_MODEL` | `Haswell-noTSX` | fixed named model; `host`/`max` refused |
| `-node.cpu-nested` | `BBRAFT_NODE_CPU_NESTED` | `auto` | `auto` adds `+vmx` only on Intel+vmx and is off on AMD (no `+svm` in phase 0.5); `on` on an unsupported host is a startup error; `off` disables it |
| `-node.boot-timeout` | `BBRAFT_NODE_BOOT_TIMEOUT` | `2m` | bound from create or start to guest Ping, not counting a snapshot copy or restore |
| `-node.capacity-vcpus` | `BBRAFT_NODE_CAPACITY_VCPUS` | `0` | `0` detects host CPUs scaled by the CPU overcommit ratio minus reserve |
| `-node.capacity-memory-mib` | `BBRAFT_NODE_CAPACITY_MEMORY_MIB` | `0` | `0` detects `MemTotal` scaled by the memory overcommit ratio minus reserve |
| `-node.capacity-disk-gib` | `BBRAFT_NODE_CAPACITY_DISK_GIB` | `0` | `0` detects free data-dir space scaled by the disk overcommit ratio minus reserve |
| `-node.cpu-overcommit` | `BBRAFT_NODE_CPU_OVERCOMMIT` | `1.0` | finite positive multiplier on detected host CPUs |
| `-node.memory-overcommit` | `BBRAFT_NODE_MEMORY_OVERCOMMIT` | `1.0` | finite positive multiplier on detected `MemTotal` |
| `-node.disk-overcommit` | `BBRAFT_NODE_DISK_OVERCOMMIT` | `1.0` | finite positive multiplier on the detected free space used by logical disk admission |
| `-node.reserve-vcpus` | `BBRAFT_NODE_RESERVE_VCPUS` | `1` | host vCPUs reserved |
| `-node.reserve-memory-mib` | `BBRAFT_NODE_RESERVE_MEMORY_MIB` | `1024` | host MiB reserved |
| `-node.reserve-disk-gib` | `BBRAFT_NODE_RESERVE_DISK_GIB` | `1` | host GiB reserved |
| `-node.network-mode` | `BBRAFT_NODE_NETWORK_MODE` | `tap` (validated; `user` refused) | production TAP networking |
| `-node.network-bridge` | `BBRAFT_NODE_NETWORK_BRIDGE` | `bbraft0` | per-node bridge carrying every VM TAP |
| `-node.network-prefix` | `BBRAFT_NODE_NETWORK_PREFIX` | required | private guest IPv4 range |
| `-node.network-gateway` | `BBRAFT_NODE_NETWORK_GATEWAY` | required | node address and guests' default gateway |
| `-node.network-resolvers` | `BBRAFT_NODE_NETWORK_RESOLVERS` | `1.1.1.1,9.9.9.9` | public IPv4 resolvers, at most two |
| `-node.network-management` | `BBRAFT_NODE_NETWORK_MANAGEMENT` | empty (omitted) | networks guests must never reach |
| `-node.ssh-ingress-addr` | `BBRAFT_NODE_SSH_INGRESS_ADDR` | required | address SSH ingress ports are published on |
| `-node.ssh-ingress-iface` | `BBRAFT_NODE_SSH_INGRESS_IFACE` | required | interface SSH ingress is bound to |
| `-node.ssh-port-range` | `BBRAFT_NODE_SSH_PORT_RANGE` | required | inclusive DNAT port pool `min-max` |
| `-node.raw-port-range` | `BBRAFT_NODE_RAW_PORT_RANGE` | empty (omitted) | optional PublishPort pool `min-max` on the SSH ingress; the SSH port rules apply and it must not overlap `bbraft_node_ssh_port_range` |
| `-node.port-streams-per-vm` | `BBRAFT_NODE_PORT_STREAMS_PER_VM` | `256` | open port streams allowed per VM, `1..65535` |
| `-node.port-streams` | `BBRAFT_NODE_PORT_STREAMS` | `4096` | open port streams allowed per node; at least the per-VM bound, at most `2147483647` |
| `-node.port-mark` | `BBRAFT_NODE_PORT_MARK` | `0x6262` | non-zero firewall mark (SO_MARK and conntrack mark) of the node's own connections to guests, decimal or `0x` hex text |
| `-node.health-interval` | `BBRAFT_NODE_HEALTH_INTERVAL` | `15s` | per-VM health probe period, a Go duration `1s`..`5m` |
| `-node.jail-uid-range` | `BBRAFT_NODE_JAIL_UID_RANGE` | required | jail uid pool |
| `-node.jail-cgroup` | `BBRAFT_NODE_JAIL_CGROUP` | `/sys/fs/cgroup/system.slice/<service>.service/vms` (derived) | delegated jail cgroup |
| `-node.jail-qemu-binary` | `BBRAFT_NODE_JAIL_QEMU_BINARY` | `/usr/bin/qemu-system-x86_64` | trusted QEMU |
| `-node.jail-tool-binary` | `BBRAFT_NODE_JAIL_TOOL_BINARY` | `/usr/bin/qemu-img` | trusted qemu-img |
| `-node.jail-firmware` | `BBRAFT_NODE_JAIL_FIRMWARE` | the three Debian 13 files | trusted firmware |
| `-node.jail-library-dirs` | `BBRAFT_NODE_JAIL_LIBRARY_DIRS` | empty (omitted) | trusted library dirs |
| `-node.jail-io-device` | `BBRAFT_NODE_JAIL_IO_DEVICE` | required | whole disk `MAJ:MIN` |
| `-node.jail-io-{read,write}-{bps,iops}` | `BBRAFT_NODE_JAIL_IO_*` | `0` (omitted) | per-VM `io.max`; at least one positive |
| `-node.chunk-cache-bytes` | `BBRAFT_NODE_CHUNK_CACHE_BYTES` | `8589934592` (omitted unless S3 is configured) | local chunk cache cap under the data dir; `0` disables it |
| `-node.self-fence-seconds` | `BBRAFT_NODE_SELF_FENCE_SECONDS` | `60` with an object store, else `0` (always rendered, `0` included) | stop every READY/BOOTING VM after this much server-link silence; `0` off, `30..3600` |
| `-node.read-order-window` | `BBRAFT_NODE_READ_ORDER_WINDOW` | `30s` | how long a lazy restore records the guest's first reads before the background copy starts; `0s..10m` |
| `-node.lazy-fetch-parallel` | `BBRAFT_NODE_LAZY_FETCH_PARALLEL` | `8` | background chunk fetch parallelism; `1..64` |
| `-node.lazy-fetch-timeout` | `BBRAFT_NODE_LAZY_FETCH_TIMEOUT` | `2m` | bound a guest waits for one chunk; `10s..1h` |
| `-node.lazy-reconnect-seconds` | `BBRAFT_NODE_LAZY_RECONNECT_SECONDS` | `60` | QEMU NBD reconnect delay; `1..3600` |
| `-node.inspectors-max` | `BBRAFT_NODE_INSPECTORS_MAX` | `4` (`bbraft_node_inspectors_max`, always rendered) | inspector VMs open at once, `0..64`; `0` turns snapshot inspection off |
| `-node.vsock-kick-fix` | `BBRAFT_NODE_VSOCK_KICK_FIX` | `auto` (`bbraft_node_vsock_kick_fix`, always rendered) | whether the host kernel has Linux commit bb52825eddec (vhost_vsock, first in Linux 7.4): `auto` reads it from the kernel release, `present` or `absent` is your word for a distribution kernel; only reported (the node's connect line in the server log), the ring fill covers a host without it |

`bbraft_node_cpu_features` (default `[]`) renders `-node.cpu-features` as a
comma-joined list of `+name`/`-name` QEMU feature toggles; `vmx`/`svm` are
refused (they belong to `bbraft_node_cpu_nested`). The node already turns off
nested VMX features the host lacks, but never a feature of the model itself.
The common case is **AMD Zen hosts without PCID** (some Zen 3 laptop and
client CPUs: `/proc/cpuinfo` lists `invpcid` but not `pcid`). The node then
stops at startup with `host doesn't support requested feature:
CPUID.01H:ECX.pcid` and names the toggle; set
`bbraft_node_cpu_features: ["-pcid"]`. Guests run without PCID, which only
costs some TLB-flush speed.

Quote `on` and `off` in YAML (`bbraft_node_cpu_nested: "on"`); unquoted YAML
1.1 booleans are rejected because the binary flag expects the literal strings.

`bbraft_node_server_addr` is validated like `checkServerAddr`: on a plaintext
link wildcard, public, link-local and non-literal hosts are rejected; with
TLS any non-wildcard host is allowed and the certificate authenticates the
server. Capacities are non-negative integers no larger than the binary's
resource types; `bbraft_node_boot_timeout` is validated as a positive Go
duration with int64 nanosecond range and then also parsed by the real CLI in
the tests. The Phase 2b self-fence and lazy restore values are checked against
`cmd/bbraft-node/config.go`'s own bounds.

Each overcommit ratio multiplies the detected host resource before capacity
is resolved: a capacity of `0` offers `floor(detected * ratio) - reserve`
and an explicit capacity must be `<= floor(detected * ratio)` instead of the
raw detection. `1.0` keeps strict no-overcommit behavior. At any ratio a
single VM's vCPUs never exceed the host CPU count, and the disk ratio scales
the logical-size bound live admission charges outstanding VM disks against.
Ratios must be finite positive numbers: booleans, `NaN`, infinities, zero,
negatives and non-numeric values are rejected rather than coerced. The
dev/test `-node.cpu-allow-host` flag is never emitted by this role.

The unit runs the root jail supervisor inside an exact boundary:

- No `User=`: root, with `CapabilityBoundingSet=` exactly `CAP_SYS_ADMIN
  CAP_SYS_CHROOT CAP_MKNOD CAP_SETUID CAP_SETGID CAP_SETPCAP CAP_CHOWN
  CAP_FOWNER CAP_DAC_OVERRIDE CAP_KILL CAP_SYS_PTRACE CAP_NET_ADMIN` (each
  tied to jail code; docs/node.md) plus `CAP_IPC_LOCK` and `LimitMEMLOCK=` only
  with a memory snapshot budget above 0 (see above), empty `AmbientCapabilities=`,
  `NoNewPrivileges=true` and `SystemCallArchitectures=native`. QEMU and
  `qemu-img` inherit none of them: each jail drops all five sets.
- `Delegate=yes` and `DelegateSubgroup=supervisor` (systemd `>= 254`): the
  node lives in `<service>/supervisor` and owns `<service>/vms`.
  `ProtectControlGroups=false` with `ReadOnlyPaths=/sys/fs/cgroup` and
  `ReadWritePaths=<data dir> /sys/fs/cgroup/system.slice/<service>.service`
  make the delegated subtree the only writable cgroup path.
- `DevicePolicy=closed` with exactly `DeviceAllow=` `/dev/kvm rwm`,
  `/dev/vhost-vsock rw`, `/dev/vhost-net rw`, `/dev/net/tun rw`,
  `/dev/null rwm`, `/dev/urandom rwm` and `/dev/vsock r`. `/dev/vsock` is
  read-only for the node's one startup `VM_SOCKETS_GET_LOCAL_CID` ioctl,
  which keeps the host's own vsock CID out of guest CIDs (a missing device
  means nothing to exclude; any other probe error fails startup).
  `ProtectClock=true` makes systemd add a read-only `char-rtc r` of its own.
  The policy sits on the service cgroup, so it also bounds every jail; no
  jail's private `/dev` holds `/dev/vsock`.
- `KillMode=process` and `TimeoutStopSec=30` (longer than the node's own 20 s
  bounded shutdown) signal the node only. Jailed QEMUs survive a restart and
  are adopted by the next node process by their jail identity.
- No namespace restriction and no system-call filter: systemd's namespace
  filter answers `clone3` with `ENOSYS` (startup admission would fail), and
  QEMU would inherit a syscall filter on top of its own `-sandbox`.
  `ProtectSystem=strict`, `ProtectHome`, `PrivateTmp`, kernel/clock
  protections, `RestrictSUIDSGID`, `LockPersonality` and the
  `AF_UNIX AF_INET AF_INET6 AF_NETLINK AF_VSOCK` family list remain.
- `TasksMax=infinity` allows the node and its QEMU threads/children.

A changed unit reloads systemd and restarts the node; a changed binary, token or
new image restarts it. Unchanged runs do neither.

`net.ipv4.ip_forward=1` is a host requirement the node verifies at startup and
fails closed on. With `bbraft_node_manage_service` the role persists it in
`/etc/sysctl.d/60-bbraft-node.conf` (`root:root`, `0644`) and applies it with
`sysctl --load=` of exactly that file, but only while the **live** ruleset
(`nft -j list ruleset`) proves the hardening role's forward filter. That
means exactly one `inet bbraft_filter` table whose only forward-hook chain is
`forward` (`type filter`, priority 0, `policy drop`), containing exactly one
`meta nfproto ipv4 iifname <bridge> accept` and one `oifname <bridge> accept`
per bridge in `hardening_vm_bridge_interfaces`, and nothing else. The list
must be nonempty, unique and valid, contain `bbraft_node_network_bridge` and
exclude `bbraft_node_ssh_ingress_iface`; it is never extended or repaired.
Input-chain rules, other tables and other families are not inspected.

The guard runs before the file is written, and again just before the apply.
A refusal (missing or different forward filter, extra or generic accept rule,
IPv6, wrong policy or priority, malformed or oversized nft output) fails the
run without touching the conf or calling `sysctl`; only a rule change between
the two reads can leave a conf written but unapplied. An unchanged conf is
reapplied when the runtime value is not `1` (drift), and the runtime value is
verified after every apply. Check mode reads and changes nothing.

## Images

`bbraft_node_images` lists controller directories. Before the first install the
role verifies the manifest (`schemaVersion` 1, id equal to the directory
basename, exactly the four artifacts or those and `inspector.cpio.zst`,
`qcow2`/`ext4` root metadata whose `diskGiB` and `virtualSizeBytes` agree) and
every artifact's size and sha256. It copies into a unique hidden staging
directory, re-hashes every staged artifact and compares the staged manifest to the intended version, makes the
files `0444` and the directory `0555`, and publishes with `mv -nT`. A failed
check, copy, target re-hash or concurrent winner leaves an existing version
intact.

Published versions are immutable. An existing id is reused only when its
manifest matches the supplied one and every published artifact still matches
its declared sha256 and size; same-size corruption stops the run without
rewriting anything. A different manifest stops the run instead of replacing a
version that VM disks may depend on. The role never deletes an image version.

A `bbraft-node` from before image v7 skips an image with `inspector.cpio.zst`
(it logs `image failed verification; skipping`), so deploy the node binary
first or in the same run: the service restarts after both are in place. Going
back to such a binary leaves the sandboxes made from a v7 image without it.

## Example (private inventory, never committed)

```yaml
# The role refuses a path with "..": realpath turns it into a clean one.
bbraft_node_binary_src: "{{ (playbook_dir ~ '/../../bin/bbraft-node') | realpath }}"
bbraft_node_binary_sha256: "<sha256 of bin/bbraft-node>"
bbraft_node_token: "<token from the vault>"
bbraft_node_server_addr: "127.0.0.1:7701"    # default; use a private address for a remote server
bbraft_node_images:
  - "{{ (playbook_dir ~ '/../../images/out/ubuntu-24.04-v7') | realpath }}"
# Required production networking; placeholders below, real values in the
# private inventory:
bbraft_node_network_prefix: 10.42.0.0/16
bbraft_node_network_gateway: 10.42.0.1
bbraft_node_ssh_ingress_addr: 203.0.113.10   # documentation address
bbraft_node_ssh_ingress_iface: example0
bbraft_node_ssh_port_range: 22000-22999
# Required jail inputs (placeholders):
bbraft_node_jail_uid_range: 900000-900999       # must not overlap host accounts
bbraft_node_jail_io_device: "MAJ:MIN"           # whole disk under data and image dirs
bbraft_node_jail_io_write_bps: 104857600        # at least one positive rate
hardening_vm_bridge_interfaces: ["{{ bbraft_node_network_bridge }}"]
# Optional:
# bbraft_node_default_image: ubuntu-24.04-v1
# bbraft_node_capacity_vcpus: 12
# bbraft_node_capacity_memory_mib: 49152
# bbraft_node_network_management: ["100.64.0.0/10"]
# Phase 2 object store, colocated Garage (run --tags garage first):
# bbraft_node_s3_env_file: "{{ garage_credentials_file }}"
# Phase 2 object store, remote service:
# bbraft_node_s3:
#   endpoint: http://203.0.113.20:3900   # documentation address
#   region: garage
#   bucket: bbraft
#   path_style: true
#   access_key_id: GK<access key id>
# bbraft_node_s3_secret_access_key: "{{ lookup('file', bbraft_secrets + '/s3-secret') }}"
# Phase 2b server link TLS (any non-wildcard host is then allowed for
# bbraft_node_server_addr; the CA bundle comes from the controller):
# bbraft_node_server_tls: true
# bbraft_node_server_tls_ca_file: "{{ bbraft_secrets }}/server-ca.pem"
# bbraft_node_server_tls_server_name: bbraft.example.com   # empty: host of server.addr
# Phase 2b self-fence: 0 disables it, 30..3600 enables it. The default is 60
# when an object store is configured and 0 otherwise.
# bbraft_node_self_fence_seconds: 60
# Phase 5 memory snapshots: a disk budget in bytes (0 = off). Needs encrypted
# or no swap (bbraft_node_swap follows the swap role's swap_encrypt).
# bbraft_node_memory_snapshots_max: 68719476736
# bbraft_node_swap: none   # a host without swap
```

## Tests

Local only, localhost connection, temporary directories; no system package,
user, directory, unit or service is changed and no real host is touched:

```sh
cd infra/ansible
mise exec -- sh roles/bbraft_node/tests/run.sh
# A10 subset only (jail inputs, hardening pairing, root ownership policy,
# legacy/foreign data roots); run.sh includes it:
mise exec -- sh roles/bbraft_node/tests/run-a10.sh
```

The `garage` role has its own render test for the two credential files:
`cd infra/ansible && mise exec -- sh roles/garage/tests/run.sh`. The
`bbraft_node` render test covers Phase 2 off, colocated Garage and remote S3,
including the directive order and that no secret reaches the unit, env file or
verbose output. `tests/test_forward_guard.py` unit-tests the forward guard filter and
`tests/ip-forward.sh` drives `tasks/ip-forward.yml` with fake `nft` and
`sysctl` programs first in `PATH` and a temporary conf (fresh, idempotent,
runtime drift, conf and mode drift, check mode, every refusal leaving a prior
conf byte-identical with no `sysctl` call, a changed second read, a failed
verify). It also renders the hardening role's real nftables template and loads
it with the real `nft` inside `unshare -rn` (an unprivileged user and network
namespace, never the host firewall), then runs the task against that live
ruleset; that part skips when such a namespace is unavailable unless
`BBRAFT_TEST_REQUIRE_ALL=1`, and the skip or failure names the cause. It
needs `nft` and unprivileged user and network namespaces (`unshare -rn`); on
Ubuntu 24.04 and later that means
`kernel.apparmor_restrict_unprivileged_userns=0`, which the test never sets
itself. With root on a disposable VM the same task can
also use the real `sysctl`, whose `net.ipv4.ip_forward` is per network
namespace:

```sh
cd infra/ansible
mise exec -- ansible-playbook -i roles/bbraft_node/tests/inventory.yml \
    roles/bbraft_node/tests/ip-forward-render.yml -e out=/tmp/ipf.nft -e '{"bridges": ["bbraft0"]}'
sudo unshare -n sh -c 'nft -f /tmp/ipf.nft && sysctl -n net.ipv4.ip_forward \
    && '"$(mise exec -- which ansible-playbook)"' -i roles/bbraft_node/tests/inventory.yml \
        roles/bbraft_node/tests/ip-forward.yml -e ipf_conf=/tmp/ipf-test.conf \
        -e ipf_owner=root -e ipf_group=root && sysctl -n net.ipv4.ip_forward'
```

`tests/legacy-data.yml` builds each data-dir case in a fresh temporary
parent, runs the read-only recognition and the creation step, and compares
a no-follow snapshot of the whole parent (`tests/tree_snapshot.py`: inode,
uid, gid, mode, link count, size and byte or link-target sha256) before and
after: every refusal leaves it identical.

On a controller without Python >=3.13 or Ansible (for example a minimal
test VM), `tests/controller.sh <bbraft-node>` provisions a user-space pinned
uv 0.13.7, uv-managed CPython 3.13.12 and ansible-core 2.22.0 under
`~/.cache/bbraft-node-role/controller`, verifies each version, then runs
`run.sh` with `BBRAFT_NODE_BIN` set. It never uses apt/sudo, does not modify
the shared `infra/ansible/mise.toml`, and supports `--dry-run` for review.
`tests/controller-fake.sh` is an offline, bounded regression for that
provisioning flow and its relative-path/version handoff; `run.sh` includes it.

It runs the filter unit tests, `--syntax-check` for the full role and its
plays, a full render with exact flags/modes/hardening/image-install assertions,
`systemd-analyze verify` plus a check that it reports no "ignoring" line (and a
deliberately bad fixture proving that check is not vacuous), idempotence and
immutability checks, staged and
published corruption/checksum-swap regressions, the device policy task with
synthetic stat fixtures, no-clobber image publication with a concurrent-winner
fixture, and rejection cases asserting the intended failing stage
(public/link-local/wildcard addresses, aliased/`..`/`/` paths, conflicting
destinations, weak/class-shadowed modes, bad durations/capacities/manifests/
hashes, TLS settings without TLS, a CA source with no certificate, self-fence
`5`/`29`/`3601`/`"60s"`/`true`, out-of-range lazy restore knobs,
invalid overcommit ratios (boolean, NaN, infinity, zero, negative,
overflow, underflow, padded and non-numeric forms), token newline/byte
boundaries and duplicate image ids). Network checks cover a complete TAP
deployment, every missing required input, an attempted `user`-mode override,
non-private/narrow prefixes, dotted-netmask CIDR suffixes, gateways outside
or on prefix edges, too many/private/resolver-in-prefix addresses, management
overlap, loopback/unspecified/multicast/link-local/broadcast ingress
addresses, a bridge-equal ingress interface, invalid interface names, and
privileged/malformed/descending port ranges. Two release-guard negatives prove
that a disposable `-unpinned-test` image id and a `distribution.snapshot:
unpinned` manifest are each refused independently during validation, before
any image or unit target is touched; a pinned distribution block stays valid
and legacy manifests need no distribution field. It also checks
that verbose invalid-secret output never echoes a sentinel. When
`BBRAFT_NODE_BIN` points at a real built `bbraft-node`, the rendered
`ExecStart` argv is passed to that binary with `-h` at the end, so every emitted
flag name and value is parsed by the actual nodecli `flag` set rather than
compared with a handwritten list.

Not covered locally: installing packages on a real host, creating the system
user, applying udev rules to real devices and starting/restarting the service.
Those need a disposable Debian 13 host or test VM, run by the lead. Never run
this role in apply or check mode against a real inventory from here.
