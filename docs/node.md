# bbraft-node

`bbraft-node` is the agent on one KVM host. It owns QEMU VMs under
`-node.data-dir`, dials `bbraft-server` and serves `nodev1.Node` over that
connection. Nodes dial out: the server never opens connections to a node
and never holds node credentials. When the link drops
the node redials with backoff; running VMs are unaffected by reconnects
(unless the optional [self-fence](#self-fence) is on and the silence lasts
past its bound).

A `PutFile` canceled after the client half-closes its upload may still commit;
callers that need certainty should re-stat the path.

## Requirements

Production (`-node.network-mode=tap`, what the Ansible role deploys) runs
the node as the **root jail supervisor**: every QEMU and every `qemu-img`
run happens in a jail on its own uid (see [Jailed QEMU](#jailed-qemu)). The
host needs:

- Linux x86-64 with KVM and these device nodes: `/dev/kvm`,
  `/dev/vhost-vsock`, `/dev/vhost-net` and `/dev/net/tun`.
- systemd 254 or newer (`DelegateSubgroup=`), cgroup v2 mounted unified at
  `/sys/fs/cgroup`, and no cgroup namespace around the node. The node proves
  at startup that it runs in `<service cgroup>/supervisor` of a
  systemd-delegated service cgroup and owns `<service cgroup>/vms`.
- `qemu-system-x86_64` and `qemu-img` (Debian `qemu-system-x86` and
  `qemu-utils`), root-owned and writable only by root, with the firmware
  files named by `-node.jail-firmware`.
- A jail uid range (`-node.jail-uid-range`) that no host account or group
  uses. The node parses `/etc/passwd` and `/etc/group` and refuses any
  overlap; accounts served only by other NSS sources are not seen, so keep
  the range outside every id your directory services hand out.
- The data dir on a filesystem mounted without `nodev`, `nosuid` or
  `noexec` (the jailer stages device nodes and the QEMU runtime under it),
  and the data and image dirs on **one whole disk**: `-node.jail-io-device`
  is that disk, bounded per VM by `io.max`. Multi-disk layouts are not
  supported in Phase 1.
- A CPU that supports the fixed `Haswell-noTSX` model; another fixed named
  model may be configured, but `host` and `max` are rejected because they
  tie a VM to one machine. Some AMD Zen CPUs (Zen 3 laptop and client parts)
  lack its PCID: `/proc/cpuinfo` shows `invpcid` but no `pcid`. Such a host
  needs `-node.cpu-features=-pcid` (role: `bbraft_node_cpu_features:
  ["-pcid"]`); the startup error names the toggle. Nested virtualization is exposed to guests on
  Intel hosts only; see `-node.cpu-nested`.
- `net.ipv4.ip_forward=1`: the node creates the bridge and TAPs, owns its
  nftables tables and NATs guest egress. It verifies IPv4 forwarding at
  startup and fails closed. The Ansible role persists it in
  `/etc/sysctl.d/60-bbraft-node.conf` and applies it only after the live
  ruleset proves the hardening role's drop-by-default forward filter for the
  configured bridges; without that filter it refuses before writing the file
  or applying the setting.
- Enough headroom for the configured reserve (see Capacity).

At startup, before it touches the network or offers capacity, the node runs
a fixed sequence and fails on any step: the read-only host proofs (root
supervisor, delegation, account range, IO device), the jail cgroup
preparation, **functional admission** (a real `clone3` with
`CLONE_INTO_CGROUP` and `CLONE_PIDFD` into an attempt-owned cgroup, and the
detached mount APIs in a fresh namespace; a kernel version string is not
evidence), and a **jailed CPU probe**: a bounded CPU-only QEMU in a real
jail proves the resolved `-cpu` option. The probe boots no guest and fails
startup with QEMU's own stderr, for example a missing
`CPUID.01H:ECX.pcid [bit 17]`. Root never runs an unjailed QEMU; the
unjailed host check and probe exist only in the dev/test user mode.

The dev/test user mode (`-node.network-mode=user`) still runs unprivileged
with QEMU unjailed; it refuses every jail flag (see
[Dev/test user mode](#devtest-user-mode)).

## Install with Ansible

The [bbraft_node role](../infra/ansible/roles/bbraft_node/README.md) provisions
Debian 13 for the root jail supervisor: a fresh v1 data root, the token,
verified image versions and a hardened systemd unit with exactly the
supervisor's capabilities, `Delegate=yes`, `DelegateSubgroup=supervisor` and
a closed device policy. Supply a built node binary and its SHA-256, a raw
node token, verified image version directories, the jail uid range, the IO
device and at least one IO rate. The role publishes images without
replacing an existing version. It is not wired into `site.yml`; the role
README lists its variables. Upgrading a Phase 0.5 node: see
[Upgrading from Phase 0.5](#upgrading-from-phase-05).

Phase 2 object storage in the
[bbraft_node role](../infra/ansible/roles/bbraft_node/README.md) is optional
and off by default. It enables S3 in one of two mutually exclusive modes:
**colocated Garage** (`bbraft_node_s3_env_file`, typically pointing at the
`garage` role's `/etc/bbraft/s3.env`, plus `bbraft_node_s3_secret_file`,
default `/etc/bbraft/s3-secret-access-key`) or **remote S3** (`bbraft_node_s3`
with `endpoint`, `region`, `bucket`, `path_style` and `access_key_id`, plus
`bbraft_node_s3_secret_access_key` from inventory or vault, written by the
role to `/etc/bbraft-node-v1/s3.env` and
`/etc/bbraft-node-v1/s3-secret-access-key` with `no_log`). In both modes the
unit loads non-secret settings with `EnvironmentFile=`, reads the secret
through `LoadCredential=s3-secret-access-key:<secret file>` (systemd exposes
a private copy under `%d`: `0400` for the root node; `0440` through an ACL
for a unit with a non-root `User=`, which the check accepts only inside
systemd's `CREDENTIALS_DIRECTORY`) and sets
`Environment=BBRAFT_S3_SECRET_ACCESS_KEY_FILE=%d/s3-secret-access-key` after
`EnvironmentFile=`, so the secret never appears in an environment file, the
unit or a log. When S3 is enabled, the unit also renders
`-node.chunk-cache-bytes` (`bbraft_node_chunk_cache_bytes`, default 8 GiB).

## Flags and environment

Every flag has a `BBRAFT_*` fallback: dots and dashes become underscores,
upper-cased (`-node.data-dir` ⇄ `BBRAFT_NODE_DATA_DIR`). An explicit flag
always wins; a malformed numeric or duration env value is a startup error
unless the matching flag is set. `bbraft-node -version`, alone on the command
line, prints the version and exits (so do `bbraft-server` and
`bbraft-guest`); it reads no flag or environment.

| Flag | Env | Default | Meaning |
|---|---|---|---|
| `-server.addr` | `BBRAFT_SERVER_ADDR` | `127.0.0.1:7701` | Control-plane node port, `host:port`. In plaintext the host must be `localhost`, a loopback IP or a private IP; with `-server.tls` any host but the wildcard (see [Transport](#transport)). |
| `-server.tls` | `BBRAFT_SERVER_TLS` | `false` | Dial the server over TLS 1.3. |
| `-server.tls-ca-file` | `BBRAFT_SERVER_TLS_CA_FILE` | empty (system roots) | PEM CA bundle that signed the server certificate: a regular file (no symlink), at most 1 MiB, with at least one certificate, read once at startup. Needs `-server.tls`. |
| `-server.tls-server-name` | `BBRAFT_SERVER_TLS_SERVER_NAME` | host of `-server.addr` | Name the server certificate is verified against. Needs `-server.tls`. |
| `-node.id` | `BBRAFT_NODE_ID` | hostname | Node identity reported to the server. |
| `-node.token-file` | `BBRAFT_NODE_TOKEN_FILE` | empty | File holding the raw token; see Authentication. |
| `-node.data-dir` | `BBRAFT_NODE_DATA_DIR` | `/var/lib/bbraft` | Writable state root: lock, VM disks, sockets. |
| `-node.image-dir` | `BBRAFT_NODE_IMAGE_DIR` | `/var/lib/bbraft/images` | Read-only root of verified image versions. |
| `-node.default-image` | `BBRAFT_NODE_DEFAULT_IMAGE` | first verified image | Image id used when a create request names none. |
| `-node.cpu-model` | `BBRAFT_NODE_CPU_MODEL` | `Haswell-noTSX` | Fixed named QEMU CPU model, reported in `Info.cpu_model`. `max` refused; `host` only with `-node.cpu-allow-host`. |
| `-node.cpu-features` | `BBRAFT_NODE_CPU_FEATURES` | empty | Extra QEMU CPU feature toggles, comma-separated `+name`/`-name` (for example `-vmx-apicv-vid`), appended before `enforce`. At most 32; `vmx`/`svm` are refused (see `-node.cpu-nested`). |
| `-node.cpu-nested` | `BBRAFT_NODE_CPU_NESTED` | `auto` | Nested virtualization exposed to guests. `auto`: `vmx` only on GenuineIntel hosts exposing the required feature set, off otherwise (reason logged). `on`: requires it; a startup error when the host lacks it or is AMD. `off`: suppresses it. |
| `-node.cpu-allow-host` | `BBRAFT_NODE_CPU_ALLOW_HOST` | `false` | Dev/test-only opt-in: permits `-node.cpu-model=host` exactly; `max` and other casings stay refused. See below. |
| `-node.boot-timeout` | `BBRAFT_NODE_BOOT_TIMEOUT` | `2m` | Bound on one `CreateVM` or `StartVM` boot until the guest answers Ping, not counting a snapshot copy, an eager restore or a start waiting for a stopped-disk snapshot (it starts again after them). An expired boot fails with `DEADLINE_EXCEEDED` naming the phase, and the VM stays FAILED until `DeleteVM`. |
| `-node.capacity-vcpus` | `BBRAFT_NODE_CAPACITY_VCPUS` | `0` | Offered vCPUs; `0` detects host CPUs minus the reserve. |
| `-node.capacity-memory-mib` | `BBRAFT_NODE_CAPACITY_MEMORY_MIB` | `0` | Offered MiB; `0` detects `MemTotal` minus the reserve. |
| `-node.capacity-disk-gib` | `BBRAFT_NODE_CAPACITY_DISK_GIB` | `0` | Offered GiB; `0` measures free space under the data dir minus the reserve. |
| `-node.reserve-vcpus` | `BBRAFT_NODE_RESERVE_VCPUS` | `1` | vCPUs kept for the host. |
| `-node.reserve-memory-mib` | `BBRAFT_NODE_RESERVE_MEMORY_MIB` | `1024` | MiB kept for the host. |
| `-node.reserve-disk-gib` | `BBRAFT_NODE_RESERVE_DISK_GIB` | `1` | GiB kept for the host. |
| `-node.cpu-overcommit` | `BBRAFT_NODE_CPU_OVERCOMMIT` | `1` | Multiplier for detected host vCPUs before the reserve. Finite and greater than zero. |
| `-node.memory-overcommit` | `BBRAFT_NODE_MEMORY_OVERCOMMIT` | `1` | Multiplier for detected host memory before the reserve. Finite and greater than zero. |
| `-node.disk-overcommit` | `BBRAFT_NODE_DISK_OVERCOMMIT` | `1` | Multiplier for detected free disk and the live disk promise. Finite and greater than zero. |
| `-node.network-mode` | `BBRAFT_NODE_NETWORK_MODE` | `tap` | VM networking. `tap` is production and requires the complete configuration below. `user` is the explicit dev/test fallback and refuses every operator-supplied TAP or SSH setting. |
| `-node.network-bridge` | `BBRAFT_NODE_NETWORK_BRIDGE` | `bbraft0` | Per-node bridge that carries every VM TAP; created when absent. |
| `-node.network-prefix` | `BBRAFT_NODE_NETWORK_PREFIX` | empty (required in tap) | Private IPv4 range guests are allocated from, `/8` to `/30`. |
| `-node.network-gateway` | `BBRAFT_NODE_NETWORK_GATEWAY` | empty (required in tap) | The node's address inside the prefix and the guests' default gateway. |
| `-node.network-resolvers` | `BBRAFT_NODE_NETWORK_RESOLVERS` | `1.1.1.1,9.9.9.9` | Public unicast IPv4 DNS resolvers for guests, comma-separated, at most two. |
| `-node.network-management` | `BBRAFT_NODE_NETWORK_MANAGEMENT` | empty | Networks guests must never reach, comma-separated IPv4 prefixes (the host's management or tailnet network). |
| `-node.ssh-ingress-addr` | `BBRAFT_NODE_SSH_INGRESS_ADDR` | empty (required in tap) | Node address SSH ingress ports are published on. |
| `-node.ssh-ingress-iface` | `BBRAFT_NODE_SSH_INGRESS_IFACE` | empty (the production role requires it) | Host interface SSH ingress is bound to; must differ from the VM bridge. |
| `-node.ssh-port-range` | `BBRAFT_NODE_SSH_PORT_RANGE` | empty (required in tap) | Inclusive SSH ingress port pool, `min-max`, for example `22000-22999`; ports start at 1024. |
| `-node.aiproxy-forward` | `BBRAFT_NODE_AIPROXY_FORWARD` | empty (off) | AI proxy `host:port` the node relays guests to over TLS; the other `-node.aiproxy-*` flags (`-port`, `-server-name`, `-ca-file`, `-max-conns`, `-max-conns-per-source`, `-idle-timeout`, `-dial-timeout`) are in [AI proxy forward](#ai-proxy-forward). Tap mode only. |
| `-node.port-streams-per-vm` | `BBRAFT_NODE_PORT_STREAMS_PER_VM` | `256` | Open port streams (`OpenPort`) allowed per VM, `1..65535`; more are `RESOURCE_EXHAUSTED`. |
| `-node.port-streams` | `BBRAFT_NODE_PORT_STREAMS` | `4096` | Open port streams allowed on the whole node; at least the per-VM limit. |
| `-node.port-mark` | `BBRAFT_NODE_PORT_MARK` | `0x6262` | Socket mark on the node's own connections to guests, decimal or `0x` hex, not zero; the TAP rules admit only their replies. |
| `-node.health-interval` | `BBRAFT_NODE_HEALTH_INTERVAL` | `15s` | Time between health probes of a READY VM (`VM.health`), `1s..5m`; two failed probes in a row make it `DEGRADED`. |
| `-node.raw-port-range` | `BBRAFT_NODE_RAW_PORT_RANGE` | empty (raw ports off) | Inclusive pool of host ports for raw TCP/UDP publications on the SSH ingress address, `min-max`, for example `23000-23999`; tap mode only; ports start at 1024 and must not overlap the SSH pool. |
| `-node.vsock-cid-range` | `BBRAFT_NODE_VSOCK_CID_RANGE` | empty (CIDs 3 to 2^32-2) | Inclusive guest vsock CID pool `min-max`, `3 <= min <= max <= 2^32-2`, for new VMs only (existing VMs keep their CIDs). CIDs are host-global: two node processes on one host need disjoint ranges. |
| `-node.jail-uid-range` | `BBRAFT_NODE_JAIL_UID_RANGE` | empty (required in tap) | Inclusive host uid=gid pool `min-max`, `0 < min < max < 2^31`: one uid per jailed VM, CPU probe or `qemu-img` attempt. No host account or group may use an id in it. |
| `-node.jail-cgroup` | `BBRAFT_NODE_JAIL_CGROUP` | empty (required in tap) | `<service cgroup>/vms`, for example `/sys/fs/cgroup/system.slice/bbraft-node.service/vms`. |
| `-node.jail-qemu-binary` | `BBRAFT_NODE_JAIL_QEMU_BINARY` | `/usr/bin/qemu-system-x86_64` | Trusted root-owned QEMU staged into every VM jail. |
| `-node.jail-tool-binary` | `BBRAFT_NODE_JAIL_TOOL_BINARY` | `/usr/bin/qemu-img` | Trusted root-owned `qemu-img` staged into every image-tool jail. |
| `-node.jail-firmware` | `BBRAFT_NODE_JAIL_FIRMWARE` | empty | Comma-separated trusted firmware files staged read-only into every jail. The role uses Debian 13's `bios-256k.bin` (seabios), `linuxboot_dma.bin` and `kvmvapic.bin`; no option ROM (`romfile=`). |
| `-node.jail-library-dirs` | `BBRAFT_NODE_JAIL_LIBRARY_DIRS` | empty (Debian multiarch) | Comma-separated trusted directories searched for QEMU's ELF libraries. |
| `-node.jail-io-device` | `BBRAFT_NODE_JAIL_IO_DEVICE` | empty (required in tap) | `MAJ:MIN` of the whole disk holding the data and image dirs. |
| `-node.jail-io-read-bps`, `-node.jail-io-write-bps`, `-node.jail-io-read-iops`, `-node.jail-io-write-iops` | `BBRAFT_NODE_JAIL_IO_READ_BPS` and so on | `0` (omitted) | Per-VM `io.max` limits. At least one must be positive in tap mode; no hardware default is assumed. |
| `-node.chunk-cache-bytes` | `BBRAFT_NODE_CHUNK_CACHE_BYTES` | `8589934592` (8 GiB) | Local chunk cache cap in bytes under `<data>/chunks` when an object store is configured; `0` disables disk caching. Must fit in `int64`. Below 1 GiB, every restore is eager (see [Lazy restore](#lazy-restore-and-hydration)). |
| `-node.output-journal-max` | `BBRAFT_NODE_OUTPUT_JOURNAL_MAX` | `4294967296` (4 GiB) | Disk space under `<data>/output` for command output the server has not collected and acknowledged yet, in total over all sandboxes. At least 512 KiB. Leave room for it beside the chunk cache (`-node.chunk-cache-bytes`) and the VM disks: the journals are not part of the cache cap. Each journal also costs a fixed 16 KiB, bounded apart at a quarter of this value on top of it. |
| `-node.output-journal-max-per-sandbox` | `BBRAFT_NODE_OUTPUT_JOURNAL_MAX_PER_SANDBOX` | `0` (a quarter of `-node.output-journal-max`) | One sandbox's share of that space, counted the same way, so that one sandbox cannot use it all. At least 128 KiB and not above `-node.output-journal-max`. |
| `-node.console-log-max` | `BBRAFT_NODE_CONSOLE_LOG_MAX` | `2097152` (2 MiB) | Disk space in bytes of each VM's serial console log, `65536` (64 KiB) to `1073741824` (1 GiB). The oldest output goes first. See [The serial console](#the-serial-console). |
| `-node.memory-snapshots-max` | `BBRAFT_NODE_MEMORY_SNAPSHOTS_MAX` | `0` (off) | The disk space in **bytes** the memory snapshot files of suspended sandboxes may hold in all, under `<data>/vms`. `0` turns memory snapshots off: `Info` reports `memory_snapshots: false` and `SuspendVM` and `DropMemory` answer `UNIMPLEMENTED`. See [Memory snapshots](#memory-snapshots) for what counts against it. |
| `-node.lazy-fetch-parallel` | `BBRAFT_NODE_LAZY_FETCH_PARALLEL` | `8` | Background chunk fetches one lazy restore runs at once, `1` to `64`. |
| `-node.lazy-fetch-timeout` | `BBRAFT_NODE_LAZY_FETCH_TIMEOUT` | `2m` | How long a lazy restore retries a chunk the VM is waiting for before the VM fails, `10s` to `1h`. |
| `-node.read-order-window` | `BBRAFT_NODE_READ_ORDER_WINDOW` | `30s` | How long a lazy restore records the guest's first reads before the background copy into the disk starts, `0` to `10m`; `0` records nothing and starts it at once. |
| `-node.lazy-reconnect-seconds` | `BBRAFT_NODE_LAZY_RECONNECT_SECONDS` | `60` | How long QEMU keeps reconnecting a lost lazy restore export, for example across a node restart, `1` to `3600`. |
| `-node.inspectors-max` | `BBRAFT_NODE_INSPECTORS_MAX` | `4` | [Snapshot inspectors](#snapshot-inspector) open at once, `0` to `64`; `0` turns them off. Each takes 1 vCPU and 512 MiB of the node's capacity while it is open. |
| `-node.vsock-kick-fix` | `BBRAFT_NODE_VSOCK_KICK_FIX` | `auto` | What the node says of its host kernel's `vhost_vsock`: `auto` reads it from the kernel release, `present` or `absent` is your word, for a distribution kernel you know. Only reported: see [A guest that falls silent after a pause](#a-guest-that-falls-silent-after-a-pause). Any other value stops the node at start. |
| `-node.self-fence-seconds` | `BBRAFT_NODE_SELF_FENCE_SECONDS` | `0` (off) | Stop every running VM after this many seconds without hearing from the server: `0`, or `30` to `3600` (see [Self-fence](#self-fence)). |
| `-s3.endpoint` | `BBRAFT_S3_ENDPOINT` | empty | S3 endpoint URL such as `http://127.0.0.1:3900`; empty uses AWS S3. |
| `-s3.region` | `BBRAFT_S3_REGION` | empty | Bucket region: the service's configured region, `auto` on R2, or the AWS region. |
| `-s3.bucket` | `BBRAFT_S3_BUCKET` | empty | Bucket holding snapshot chunks and manifests; empty disables the object store (Phase 2 off). |
| `-s3.path-style` | `BBRAFT_S3_PATH_STYLE` | `false` | Address the bucket in the URL path instead of a virtual host. |
| `-s3.access-key-id` | `BBRAFT_S3_ACCESS_KEY_ID` | empty | Access key id (required when `-s3.bucket` is set). The secret never comes from a flag. |
| `-s3.create-bucket` | `BBRAFT_S3_CREATE_BUCKET` | `false` | Create the bucket when it does not exist. |
| `-s3.location-hint` | `BBRAFT_S3_LOCATION_HINT` | empty | Location hint when creating a bucket (R2 only). |
| `-s3.secret-access-key-file` | `BBRAFT_S3_SECRET_ACCESS_KEY_FILE` | empty | File holding the S3 secret access key: a regular file (no symlink), mode `0600` or stricter, at most 8192 bytes. |

With no `-s3.*` flag and no non-empty `BBRAFT_S3_*` variable at all, the
object store is off: Phase 2 snapshot and manifest-restore RPCs fail with
`FAILED_PRECONDITION`. Any S3 setting without `-s3.bucket`
(`BBRAFT_S3_BUCKET`) is a half-applied configuration (for example an
environment file systemd ignored) and the node refuses to start, naming the
settings that are set (never their values). When a bucket is set,
`-s3.access-key-id` (`BBRAFT_S3_ACCESS_KEY_ID`) is required, and the secret
access key comes **only** from `-s3.secret-access-key-file`
(`BBRAFT_S3_SECRET_ACCESS_KEY_FILE`, a regular file with mode `0600` or
stricter, symlinks refused, at most 8192 bytes, one trailing newline
trimmed) **or** `BBRAFT_S3_SECRET_ACCESS_KEY`, never from a flag value.
Setting both, setting neither, or supplying an empty, oversized or
permissive secret is a startup error; the secret never appears in logs or
errors.

Every jail flag is required or validated in tap mode and **refused** in the
dev/test user mode, by flag or variable, even when equal to its default.

Nested virtualization is Intel-only in phase 0.5. Adding `+svm` to
`Haswell-noTSX` leaves the guest CPUID vendor as GenuineIntel, which Linux
`kvm_amd` rejects. This release therefore exposes no AMD nested feature.
`auto` resolves to off on AMD hosts and logs the reason.
`-node.cpu-nested=on` is a startup error on an AMD host or any host lacking
the required feature set. `-node.cpu-model` explicit
values are honored as given and reported verbatim in `Info.cpu_model`.
The resolved `-cpu` option always carries `enforce` (for example
`Haswell-noTSX,+vmx,enforce`), so a VM fails to boot on a host that
cannot provide the fixed model or the requested nesting instead of
silently dropping features.

**Nested VMX fallback.** Some Intel hosts have VMX but not every VMX
capability the model asks for under `+vmx`; many desktop CPUs
lack APICv and posted interrupts. When the startup probe is refused
and every feature QEMU names as missing is a VMX capability (`vmx-...`) the
operator did not request explicitly, the node appends `-<name>` for each,
logs a `WARN` naming them (`dropped=vmx-apicv-register,...`) and probes
once more. Guests keep nested virtualization, only without those
accelerations. A missing feature of the fixed model itself (for example
`pcid`) is never dropped: the node stops, and its error names the features
and the `-node.cpu-features` toggle that runs without them (`-pcid`). Setting
it is the operator's choice: guests on that node then see the model without
the feature, which matters to nothing that moves by disk (resume, fork), only
to software that checks for it. The resulting toggles
are used for every VM this node process launches.

`-node.cpu-allow-host` is a dev/test-only opt-in for test runs that must
match the host CPU feature set (for example covering the varied CPU
support of VM test hosts). When set it lifts the `host`/`max` refusal for
exactly `-node.cpu-model=host` — `max` and every other casing or spelling
stay refused, and the node logs a startup warning whenever the opt-in
is enabled. With `host`, the node resolves through the same
shared test policy as the `BBRAFT_TEST_CPU_MODEL=host` KVM harness
(`host,enforce`, `+vmx` on Intel under `cpu-nested=auto`, nothing extra
on AMD) and `Info.cpu_model` reports `host`. Production configuration is
unchanged: the flag defaults to false and the Ansible role never sets it.

### Capacity

A capacity flag of `0` autodetects that resource, scales it by the matching
overcommit ratio, floors the exact decimal product, and deducts its reserve:

- vCPUs: `floor(runtime.NumCPU() * -node.cpu-overcommit)` minus
  `-node.reserve-vcpus`.
- Memory: `floor(MemTotal * -node.memory-overcommit)` from `/proc/meminfo`
  minus `-node.reserve-memory-mib`.
- Disk: `floor(available space * -node.disk-overcommit)` using `statfs`
  `Bavail` (what unprivileged processes may use) on the filesystem holding
  the data dir (or its deepest existing ancestor when the dir does not exist
  yet), minus `-node.reserve-disk-gib`.

A non-zero capacity flag is the operator's offer: no reserve is deducted,
but it must fit the same scaled detected promise. Ratios are decimal
shortest-round-trip values parsed as exact rationals, so `1.2` means 12/10,
not its binary approximation. Ratios must be finite and greater than zero;
zero, negative, NaN and infinite values are startup errors. The node logs
the detected facts, ratios and effective offer at startup.

Overcommit is soft for memory and disk, not for a single VM's CPU: every
create request still requires `vcpus <= detected host CPUs` even when the
aggregate offered vCPU count is larger, otherwise it is refused with
`RESOURCE_EXHAUSTED`. Memory and disk are logical promises. Disk admission
and `Info` share the same checked promise `floor(live free bytes * ratio)`
minus outstanding full logical reservations; `ratio=1` is the previous
behavior. Physical `statfs` errors and arithmetic overflow remain hard
failures, and sparse guest usage never weakens the reservation accounting.

### Sizing a node

Every sandbox type asks the node for a fixed reservation
(`internal/machinetype`):

| Type | vCPUs | Memory | Disk (logical) |
|---|---|---|---|
| `small` | 2 | 4 GiB | 51 GiB |
| `default` | 4 | 8 GiB | 51 GiB |
| `large` | 8 | 16 GiB | 111 GiB |
| `xlarge` | 16 | 32 GiB | 251 GiB |

A create is admitted only if **all three** fit what the node still offers
(see Capacity above), so the scarcest resource sets how many sandboxes run
at once. On most hosts that is **memory**. Worked example, a node with 20
host CPUs, 20 GiB of memory and 192 GiB free on the data dir, ratios
`cpu 2`, `memory 1.5`, `disk 4` (the startup line
`capacity resolved ... vcpus= memory_mib= disk_gib=` shows the real offer):

| Offer | `small` | `default` | `large` |
|---|---|---|---|
| vCPUs 39 | 19 | 9 | 4 |
| Memory ~28 GiB | **7** | **3** | **1** |
| Disk 767 GiB | 15 | 15 | 6 |

That node runs about 7 `small` or 3 `default` sandboxes at a time.

- **Disks are thin.** A sandbox disk is a sparse qcow2 overlay on the
  shared base image and takes on the host only what the guest writes; a
  fresh sandbox uses a few hundred MiB, not 51 GiB. Admission still charges
  the full logical size, so `disk_overcommit` is what lets more disks be
  promised than physically fit.
- **Stopped sandboxes** free their vCPUs and memory and keep only their disk
  reservation, so far more sandboxes can exist than run at once.
- **Memory overcommit is the risky ratio.** Above `1`, the node promises
  more RAM than the host has. That holds while guests stay below their
  size; when several fill their memory together, the host swaps and then
  the kernel's OOM killer picks a QEMU. Keep `memory_overcommit` at `1` where
  sandboxes run memory-heavy jobs (builds, tests with databases), or give the
  host more RAM.
- **Size swap with `memory_overcommit`.** Swap is what absorbs the promise
  beyond RAM before the OOM killer acts, and capacity does not count it.
  Give the host at least `MemTotal * (memory_overcommit - 1)` of swap: about
  10 GiB for the 20 GiB example above (28 GiB promised), 16 GiB for a 32 GiB
  host at `1.5`. It must be swap partitions: swap files cannot be encrypted (see
  below). The install stick lays out one of a fixed 4 GiB, so before you raise
  the ratio on such a node, add a swap partition on another disk and run the
  `swap` role. Busy guests in swap are slow; the point is to survive a burst,
  not to run in it.
- **Swap holds guest memory, so it must be encrypted.** The host can write
  any page of a guest to swap, with the keys, tokens and data in it, and in
  plain swap those pages stay readable on the disk after the sandbox is
  deleted. The `swap` role encrypts every swap partition of `/etc/fstab` with a
  random key that is made at each boot and never stored
  ([how](../infra/README.md#encrypted-swap)). While any active swap is
  neither encrypted nor zram, `bbraft-node` logs the warning
  `the host's swap is not encrypted` with its names: at start, and within an
  hour after that changes. Until you can run the role, `swapoff -a` protects
  the guests, if free memory holds what is in swap; overcommit then has
  nothing to fall back on. A partition from the install stick, or one you
  made by hand, is plain until the role has run. Don't use a swap file: the
  kernel can encrypt one only through a loop device, and a host that runs out
  of memory hangs on that.
- **Disk overcommit bets on usage.** With ratio `4`, the data filesystem
  fills before admission refuses anything if guests write more than about a
  quarter of their logical size on average (large builds, container images,
  caches). Watch `df` on the data dir; a full filesystem fails writes in
  every guest, not only the one that filled it.
- **CPU overcommit is the safe one**: vCPUs are time-shared, so an
  oversubscribed node gets slower, not unstable. A single sandbox never
  gets more vCPUs than the host has.

### Authentication

The node authenticates with one token per node id; the server stores only
its sha256.

- `-node.token-file` / `BBRAFT_NODE_TOKEN_FILE`: a regular file (symlinks
  are refused) with mode `0600` or stricter, at most 8192 bytes, contents
  trimmed before use. An explicitly configured file that is missing,
  malformed or permissive is a startup error; there is no silent
  fallback.
- `BBRAFT_NODE_TOKEN`: the raw token as a fallback when no token file is
  configured. Set-but-empty or over 8192 bytes is an error.

The token never appears in flags, logs or error messages.

## Transport

The link is plain TCP unless `-server.tls` is set.

**TLS.** With `-server.tls` the node dials TLS 1.3 or newer and verifies the
server certificate against the system roots, or against the bundle in
`-server.tls-ca-file` for a private CA. The name it expects is the host of
`-server.addr` unless `-server.tls-server-name` gives another one.
Verification cannot be turned off. The node presents no client certificate
(no mTLS yet): it authenticates with its [token](#authentication). With TLS,
`-server.addr` may be any host, DNS names and public addresses included; only
the wildcard address is refused. The server side is enabled with
`bbraft-server`'s `-node.tls-cert-file` and `-node.tls-key-file`. Setting
either `-server.tls-*` flag without `-server.tls` is a config error. The
[Ansible role](../infra/ansible/roles/bbraft_node/README.md) sets these with
`bbraft_node_server_tls`, `bbraft_node_server_tls_ca_file` (a CA bundle on the
controller, which the role installs on the node) and
`bbraft_node_server_tls_server_name`.

**Plaintext.** To keep the token and RPC traffic off the open network,
`-server.addr` is restricted to:

- `localhost`, or
- a literal loopback IP (`127.0.0.0/8`, `::1`), or
- a literal private IP (RFC 1918 / ULA).

Wildcard (`0.0.0.0`, `::`), public, link-local and 4-in-6-mapped public
addresses and non-`localhost` hostnames are rejected with a config error.
Without TLS, a node and server on different hosts need a private network
between them: [deploy.md](deploy.md#connecting-a-node-on-another-host) shows
three ways to get one (an SSH tunnel, Tailscale's IPv6 addresses, or a
private network). With TLS the link may cross any network.

## VM networking

Production uses **TAP mode** (`-node.network-mode=tap`, the default). Each VM
gets one TAP on the node's bridge (`-node.network-bridge`, default `bbraft0`)
with vhost-net, a static IPv4 address from `-node.network-prefix` and
`-node.network-gateway` (passed to the kernel with QEMU's direct-boot `ip=`),
and NAT for IPv4 egress. The node owns isolation in its own nftables tables:

- no guest → host traffic, including loopback services and the tailnet,
- no guest → guest traffic, and no spoofed source address or MAC,
- no guest → management networks (`-node.network-management`) or to private,
  link-local, loopback, CGNAT and multicast destinations,
- IPv6 from a guest is dropped,
- DNS only to the configured resolvers.

Tap mode fails closed before the manager exists. The node requires the
operator's `-node.network-prefix`, `-node.network-gateway`,
`-node.ssh-ingress-addr` and `-node.ssh-port-range`, then validates the whole
configuration, including the allocation state directory below the node data
dir (`<node.data-dir>/net`). Values that cannot be used safely are a startup
error: a public or too-narrow guest prefix, a gateway outside the prefix or
on its network/broadcast address, a resolver that is not public unicast, a
resolver or management network inside the guest prefix, an ingress address
inside the guest prefix, an ingress interface equal to the bridge, and ports
below 1024. `-node.network-resolvers` takes at most **two** addresses because
QEMU's direct-boot `ip=` parameter carries two nameservers; the defaults are
the public resolvers `1.1.1.1` and `9.9.9.9`, never the host's own resolvers.

The startup host check also lists the host's IPv4 addresses and refuses to
start when any interface other than the node's bridge holds an address inside
the guest prefix, or sits on a network that overlaps it: a guest could
otherwise be given a host address, and an SSH ingress port would reach a host
service. A node running inside a bamboo-raft sandbox needs a guest prefix
(`-node.network-prefix`, gateway and resolvers) different from its parent
sandbox's network (the parent's guest default is `10.42.0.0/16`).

### SSH ingress

Each READY sandbox's SSH is reachable at the configured ingress address and an
allocated port from `-node.ssh-port-range`: the node DNATs that port to the
guest's port 22 and reports `SSHAccess{host, port}` to the server. The pool is
bounded, and exhaustion is a clean failure, not a fallback. Setting
`-node.ssh-ingress-iface` binds the DNAT and its inbound accept to that
interface, so a packet addressed to the ingress address that arrives on
another interface cannot reach a guest; the production role requires the
interface. The ingress address may be private (a tailnet address is the
normal first deployment) and must be outside the guest prefix.

Enable strict reverse-path filtering on the node's public interface
(`net.ipv4.conf.<iface>.rp_filter=1`), whether or not SSH ingress is published
there: with a private or tunnel ingress interface, the public interface still
carries guest egress and unrelated traffic. Strict `rp_filter` drops traffic
whose return route would leave through a different interface; it is not a
general defence against spoofed sources that route back the same way, and
isolation does not depend on it.

### AI proxy forward

Guests have NAT egress but no route to private, CGNAT, link-local or loopback
addresses, and an install's AI proxy is often on one of them. With
`-node.aiproxy-forward=<host:port>` (`BBRAFT_NODE_AIPROXY_FORWARD`) the node
relays instead: it listens on its bridge gateway address at
`-node.aiproxy-port` and copies every TCP connection to the proxy over TLS.
Empty (the default) turns the feature off completely: no listener, no firewall
rule, and the `-node.aiproxy-*` flags below are refused without it.

| flag | default | meaning |
|---|---|---|
| `-node.aiproxy-forward` | empty (off) | proxy `host:port`, reached over TLS |
| `-node.aiproxy-port` | `8480` | TCP port on the gateway address, 1024..65535 |
| `-node.aiproxy-server-name` | host of the forward | name verified against the certificate and sent as SNI; required when the forward is an IP address |
| `-node.aiproxy-ca-file` | system roots | PEM CA bundle for a private CA |
| `-node.aiproxy-max-conns` | `256` | concurrent relayed connections per node |
| `-node.aiproxy-max-conns-per-source` | `16` | concurrent relayed connections per guest address |
| `-node.aiproxy-idle-timeout` | `5m` | no byte in either direction this long closes the connection |
| `-node.aiproxy-dial-timeout` | `10s` | connect plus TLS handshake to the proxy |

How it behaves:

- **Firewall.** One line in the node's own `inet bbraft_net` input chain, just
  before the bridge drop: a guest address (`@vm_addrs`) may open TCP to the
  gateway address at the forward port. No other port of the gateway, no other
  address of the host. It is part of the same table the node replaces
  atomically and deletes at teardown, so nothing is left behind. The listener
  is opened with `IP_FREEBIND`: the gateway address exists only once the first
  sandbox has set up the bridge, and the relay is listening before that.
- **TLS leg.** The proxy's certificate is always verified, against the system
  roots or `-node.aiproxy-ca-file`, for the host part of the forward or
  `-node.aiproxy-server-name`; TLS 1.2 is the minimum. There is no switch to
  skip verification.
- **Bounds.** A connection over either cap is closed at once, never queued. A
  connection whose proxy leg fails to dial within the dial timeout is closed.
  Either end closing closes both.
- **Streaming.** Bytes are written as soon as they are read in both
  directions, so a stream of tokens is never held back. The relay parses and
  stores nothing. It logs counts (accepted, refused, dial failures) and errors,
  never bytes.
- **Defaults.** 256 connections: each costs two 32 KiB copy buffers and the
  TLS state, about 100 KiB, so the cap bounds the relay near 25 MiB and covers
  dozens of sandboxes with several streaming requests in flight each. 16 per
  guest: an agent runs a handful of parallel requests, and one guest cannot
  take more than a sixteenth of the node. 5 minutes idle: it is longer than a
  model pauses between tokens and a stalled connection is freed; idle means no
  byte either way, so a response that is still being sent is never cut. 10
  seconds to dial: a healthy proxy answers in well under a second, and 10 s
  covers a lost SYN or two while a dead proxy shows the guest a close quickly.
  Port 8480 is outside the node's SSH and raw ports pools.

Security note: the guest-to-gateway leg is plain TCP on the guest's own TAP
link, which no other guest can see (bridge ports are isolated and the source
MAC and address are enforced). A guest with root can read its own requests
anyway, including any placeholder credentials in them, so the cleartext leg
adds no exposure. The TLS leg carries the traffic off the node.

The forward needs the TAP network: `-node.network-mode=user` with
`-node.aiproxy-forward` is refused at startup, because the dev/test user
network has no bridge gateway to listen on (QEMU's own forwarding would be
per VM and bypasses these caps).

On a host hardened with the `hardening` role, the host's own `inet
bbraft_filter` input chain has policy drop, and an accept in the node's table
does not override it. Set the hardening role's `hardening_vm_forward_ports`
(empty by default) when the forward is on; each entry renders exactly one
accept line, scoped to the bridge, the gateway address and one TCP port:

```yaml
# same values as bbraft_node_network_bridge, bbraft_node_network_gateway
# and bbraft_node_aiproxy_port
hardening_vm_forward_ports:
  - {interface: bbraft0, address: 10.42.0.1, port: 8480}
```

The two roles share no variables, so the playbook sets both. The
`bbraft_node` role renders the node flags (`bbraft_node_aiproxy_*`, empty by
default) and never edits the hardening table.

### Dev/test user mode

`-node.network-mode=user` (`BBRAFT_NODE_NETWORK_MODE=user`) selects the
Phase 0.5 QEMU user-mode network for unprivileged KVM tests. It is explicit,
never a silent fallback, and refuses any operator-supplied TAP or SSH
setting: bridge, prefix, gateway, resolvers, management networks, ingress
address, ingress interface and port range, and the AI proxy forward. The built-in bridge and resolver
defaults do not count as operator input. The Ansible role validates
`bbraft_node_network_mode` as `tap` and renders the complete production
configuration, so a deployed node can never select user mode.

### Allocation and restart

The node persists one allocation record per sandbox under
`<node.data-dir>/net`, holding the guest address, MAC, TAP name, ingress
address/interface and SSH port. Reconciliation adopts live allocations and
re-renders its rules; a record that disagrees with the configuration is a
hard error rather than a silent re-addressing of a running guest. Network
resources follow the VM lifecycle: stopping a sandbox releases its TAP and
published SSH port, and resuming it allocates an address and port again. The
allocator may reuse the same numeric endpoint, so clients must use the
endpoint the API returns for the resumed sandbox; it may be unchanged. The
durable record is the restart identity for a running VM.

## Storage layout

```
<data>/                        # -node.data-dir; the role uses /var/lib/bbraft-node-v1
  .bbraft-node-data-v1         # v1 data-root marker written by the role
  node.lock                    # exclusive manager lock (flock)
  net/                         # network allocation records, one per sandbox
  jailer/                      # durable jail records, admission and staged runtime
  toolcheck/                   # qemu-img self-check fixtures (empty between runs)
  vms/<sandbox-id>/            # one dir per VM, mode 0700
    vm.json                    # durable manifest, mode 0600 (holds the VM env)
    disk.qcow2                 # writable overlay on the verified base image
    phase2.json                # Phase 2 snapshot state, mode 0600
    last-manifest              # local copy of the last snapshot manifest, mode 0600
    lazy.json                  # lazy restores only: hydration state, mode 0600
    lazy-manifest              # lazy restores only: the manifest being restored, mode 0600
    control/lazy.sock          # lazy restore export in jailed mode (/control/lazy.sock; only until hydrated)
    lazy.sock                  # lazy restore export in dev/test user mode (only until hydrated)
    fleece.qcow2               # temporary fleece image (only during a live snapshot)
    control/qmp.sock           # QEMU control socket, /control/qmp.sock in the jail
    control/tty.sock           # guest serial console, /control/tty.sock in the jail
    qmp.sock, tty.sock         # the same two in dev/test user mode
    control/nbd.sock           # QEMU NBD socket in jailed mode (/control/nbd.sock; only during an NBD session)
    nbd.sock                   # QEMU NBD socket in dev/test user mode (only during an NBD session)
    console.log, console.log.1 # bounded console log, written by the node (serial.log in dev/test user mode)
  inspector/                   # snapshot inspectors' scratch, mode 0700; empty when none is open
    <attempt>.control/         # sockets of one inspector: qmp.sock, tty.sock (its serial console), lazy.sock
    <attempt>.serial           # its serial console's first 256 KiB, written by the node
  phase2/
    fleece-<size>.qcow2        # standalone empty qcow2 fleece templates, one per virtual size in bytes
    recent-manifests.json      # manifests this node restored or wrote recently, mode 0600
  chunks/                      # content-addressed LRU chunk cache (<first 2 hex>/<64 hex>, tmp/)
  chunk-epoch.json             # the last DropChunks the cache has done, mode 0600
  orphans/<name>-<unix>-<random>/  # quarantined VM dirs; only EraseSandbox of <name> removes them
  removing/<id>-<unix>-<random>/   # a VM dir set aside to be removed; only EraseSandbox of <id> removes a leftover
<data>/images/
  <image-id>/                  # id: [a-z0-9][a-z0-9._-]{0,63}
    kernel                     # direct-boot kernel
    initrd                     # matching initramfs
    inspector.cpio.zst         # the snapshot inspector's initramfs (images from v7 on)
    root.qcow2                 # immutable standalone base disk
    packages.json              # installed package record
    manifest.json              # schemaVersion/id/root/artifacts{sha256,size}
```

Every image version directory is verified against its manifest before use:
the entry set is exactly the files above (`inspector.cpio.zst` if and only if
the manifest names it), `root.qcow2` must be a standalone
qcow2 of the manifest's virtual size, and every artifact's sha256 and size
must match. The manifest names fixed filenames, never host paths, and image
ids never become unchecked path components. `-node.default-image` must name
an installed image id; when empty the first verified image id (sorted) is
the default and is reported as `Info.default_image`.

That check is paid at every node start, before the node is ready: it reads
every artifact of every image directory in full to hash it, and runs
`qemu-img info` and `qemu-img check` on `root.qcow2`, which take
milliseconds. The node logs one Info line `image verified` per image, with
`image`, `bytes`, `hash_duration`, `qemu_img_duration` and `duration`. On an
8 vCPU test VM with a general-purpose network SSD volume, 2.78 GB of
artifacts took 1.74 s from the page cache (hashing runs at about 1.6 GB/s),
16.5 s from a cold disk (about 168 MB/s, where a 1 GiB direct read of the raw
device ran at 617 MB/s), and more than 120 s on a volume freshly restored
from a snapshot, whose blocks are fetched on first read. Size start timeouts
and readiness checks for one cold read of every installed image, and remove
the image versions you no longer need.

`lazy.json` and `lazy-manifest` live as long as the VM directory. `lazy.json`
records the manifest key, the prefetch list, which chunks have been fetched,
the read order and whether the disk is hydrated; `lazy-manifest` is checked
against that key every time it is loaded. `phase2/recent-manifests.json`
holds up to 64 manifest keys, most recent first, reported as
`Info.recent_manifests`: a manifest is added when a restore from it reaches
`READY` and when `SnapshotVM` writes it. Each key is kept with the sandbox
that noted it last (schema 2), so that the erase of that sandbox takes it out;
a key a fork noted after its source stays the fork's. The list is advisory; an
unreadable file is logged and replaced, and a file of schema 1 (keys without
a sandbox) is read as an empty list.

`DeleteVM` removes a VM directory in two steps: it renames `vms/<id>` to
`removing/<id>-<unix>-<random>` in one step, then removes that. A crash leaves
either the whole VM under `vms/`, which the next start recovers as usual, or a
leftover under `removing/`, which no start reads and the sandbox's erase
removes. A half-removed `vms/<id>` without its `vm.json` (which a start would
take for a corrupt VM, and with a jail reservation refuse to start over) no
longer occurs.

### The serial console

Everything the guest prints on `/dev/ttyS0` (the kernel's messages, and
whatever root in the guest writes there) goes to a log in the VM's directory,
for the operator. No API returns it.

QEMU doesn't write that log. Its console is a unix socket (`tty.sock`), and the
node reads it and writes the log. The node checks with `SO_PEERCRED` that the
socket belongs to the VM's own QEMU, by pid and uid, before it reads a byte.
The log is two files of at most half of `-node.console-log-max` each:
`console.log`, and `console.log.1` with what came before.

The guest doesn't wait for the node's disk. When the node can't write fast
enough, or can't write at all, output is dropped. The node logs `console output
dropped` with the VM's id and the number of bytes, at most once a minute for
each VM and once more when its QEMU ends. It never logs the output itself.
While the node is down or restarting nobody reads the socket: QEMU drops the
output and the guest goes on. The next node process attaches again.

**A node that is alive but doesn't run makes the console wait.** When the node
process is stopped (`SIGSTOP`, a debugger) or gets no CPU time at all, the
socket stays connected and fills up. From then on, whatever writes to
`/dev/ttyS0` in the guest waits until the node runs again or ends. The guest's
CPUs, commands and disk go on, but its kernel prints its own messages slowly
in that time, because it waits a moment for the console at every character.

**A memory resume makes the console wait, on purpose.** The rule: during a memory
resume, from the `cont` until `Resumed` answers and at most 30 s, the node may
let the guest's console wait. `Resumed` thaws the user's processes as its last
step. One of them that floods the console could otherwise keep the guest agent
from answering in time, and the VM would lose its RAM. Nothing written in that
time is lost: the node reads it as soon as the guest has answered.

**A guest that floods its console can stall one of its own CPUs.** Every byte
costs the VM an exit to QEMU, and the guest's kernel sends the bytes in the
serial port's interrupt. When a program on another of its CPUs writes to
`/dev/ttyS0` without a pause, that interrupt hardly ends: commands in the guest
can hang, its kernel reports a `soft lockup`, and freezing its filesystem (which
a snapshot needs) can take as long as the writer runs. The snapshot then fails
and the VM stays `READY`, up to a bound (see [Snapshots](#snapshots)). The stall
ends when the writer stops. Other VMs are not affected, and a node restart takes
the VM over as usual.

A VM starts only with its console attached: when the node can't attach within
10 seconds, the start fails. Taking over a running VM after a node restart
never fails for that. The node logs it and tries again.

A VM that an older node launched has a QEMU that writes the log itself, without
a bound, until its next start. The node cuts that log when it starts and then
every 5 seconds, so it can pass the bound by what the guest writes in 5
seconds. Logs of stopped and failed VMs are cut when the node starts.

## Lifecycle

- `CreateVM` is idempotent on sandbox id: a call for an id that already
  exists joins the same boot and returns that VM whatever its other fields
  say. Capacity (vCPUs, memory, disk) and a unique vsock CID are reserved
  before the record is written. A reservation is released only after the
  VM's runtime absence and required cleanup are proven; a failed stop or
  a failed disk removal keeps the record and its reservation protected.
- A VM whose QEMU ends without a `StopVM` becomes `FAILED`: QEMU crashed or was
  killed, or the guest ran `poweroff` or `reboot` (QEMU runs with `-no-reboot`).
  If it had been `READY` once, or was starting from a kept disk, it keeps its
  disk and the disk's reservation and releases only vCPUs and memory, so no new
  VM takes the room it needs to start again. `StopVM` and then `StartVM` boot
  the same disk. A create that never became `READY` releases everything.
- Disk accounting is conservative. VM disks are sparse qcow2 overlays, but
  the full requested logical size of every outstanding reservation, the
  new VM included, is charged against live free space on the data-dir
  filesystem. Sparse files may look small today, yet promising the same
  free bytes to two disks is overcommit, so the check refuses with
  `RESOURCE_EXHAUSTED`.
- A boot outlives its caller. Only the last caller still waiting on a boot
  cancels it; once it does, the VM ends in a visible READY or FAILED
  record with its private disk preserved, or it is fully removed. A
  half-built disk is never left behind and a canceled boot can never
  resurrect a VM.
- `DeleteVM` cancels an in-flight boot and waits for the boot worker's
  cleanup before the process is stopped and the disk removed. Duplicate
  deletes join the single cleanup owner of that VM generation and report
  its outcome. A `CreateVM` for the same id during a delete is refused
  with ABORTED, so a recreate can start only after the previous generation
  is fully gone; earlier boot waiters observe ABORTED, never a resurrected
  VM. A VM whose process ownership could not be proven keeps its disk: the
  delete resolves it first or fails.
- On SIGINT/SIGTERM the link loop stops and the manager shuts down on an
  independent bounded (20 s) context: boot workers stop, guest connections
  close, the lock is released. Running VMs are left running so the next
  node process can adopt them; a VM that never reached READY is cleaned
  up.

`ResetVM` power-cycles a `READY` VM (or a `FAILED` VM whose QEMU process is
still running) with a hardware reset while keeping its disk, QEMU process,
network allocation and reservations. Because every QEMU runs with
`-no-reboot` (so a guest reboot shuts QEMU down), the node temporarily arms
QMP `set-action` with `reboot=reset` before issuing `system_reset`, and
restores `reboot=shutdown` on every exit path while QEMU is alive. The VM
record moves to `BOOTING` for the duration of the reset and guest wait
(bounded by `-node.boot-timeout`; the VM operation gate covers only the
machine reset so `DeleteVM` can fence the wait immediately, and a joining
`CreateVM` waits on the reset like a boot). Once `system_reset` runs, the
previous guest connection is closed, the node dials a fresh one and waits
for `Ping`, ending in `READY` or `FAILED` (QEMU kept); if the last caller
cancels before the reset runs, the record returns to its prior state.
Detached guest processes become `LOST` because the guest agent rebuilds its
registry when the machine reboots.

## Restart

- The node takes an exclusive lock (`node.lock`, flock) on the data dir; a
  second node process on the same dir fails.
- The unit uses `KillMode=process`: stopping or restarting the service
  signals only the node, and jailed QEMUs keep running. On startup a jailed
  VM is adopted only when its durable jail record matches the live process:
  boot id and start ticks, its pool uid, its owned cgroup, the staged
  executable and the exact argv digest. A STOPPED VM stays stopped. A
  record of another attempt, or one no manifest claims, is never released
  or adopted; that VM stays FAILED until resolved.
- On startup it reconciles only directories named like sandbox ids. A VM
  whose process is provably still alive, meaning pidfd-pinned identity,
  the exact owned argv, the QMP peer pid and the guest name, is adopted
  and appears in `ListVMs` again. The pidfd pins one process incarnation,
  so pid reuse cannot trick recovery into adopting or killing the wrong
  process. Death is accepted only when a pidfd poll reports the exit or an
  explicit ESRCH is returned; unknown poll results and other errors never
  prove death. A stop of an adopted VM (`DeleteVM`, a kill after a failed
  recovery, also while the node shuts down) decides the exit from the
  process itself through that pidfd poll, with or without the node's
  watcher of the process.
- A record written before QEMU launch intent, of a VM that was never `READY`,
  is a safe owned orphan and is removed. Anything else readable becomes a FAILED
  record with its private disk and the disk's reservation kept until `DeleteVM`;
  that is what a reboot of the host leaves of a running VM. The server then stops
  it and keeps the disk ([Failed VMs](server.md#failed-vms)); one older than
  0.5.0 deletes it. A stale PID alone never justifies a
  kill, and a VM whose process cannot be proven owned or dead is kept
  unresolved, never killed or deleted. Foreign names are left in place
  untouched.
- A corrupt manifest is handled conservatively: before the record is set
  aside, the node proves that no live QEMU still uses the VM's paths. If a
  live owner is found or ownership cannot be disproven, startup fails
  rather than offer a running guest's CID or disk to new VMs. Only when no
  live owner is found is the directory moved to `orphans/` under a unique
  `<name>-<unix>-<random>` name. Only `EraseSandbox` of that sandbox removes
  it, after proving again that no process uses it; nothing else reads it.
- Before an adopted VM becomes READY, the node resumes paused execution
  and discovers and thaws any surviving guest freeze lease. Ping alone does
  not prove that the filesystem is writable. The node asks with a thaw that
  names no lease and doesn't freeze a guest that isn't frozen. A freeze that
  the old node had begun is found too: the guest answers only after it. The
  node knows only its own freezes: when root in the guest froze the filesystem
  itself (`fsfreeze`), the VM becomes READY and stays frozen until root thaws
  it. Failed recovery leaves a FAILED
  record; process ownership and cleanup must be resolved before its resources
  can be reused.
- An adopted VM that is still hydrating gets its export served again before
  any of that (see
  [Lifecycle during hydration](#lifecycle-during-hydration)).
- Phase 2 live cuts interrupted by a restart (`snapshotInProgress` in
  `phase2.json`) are settled during reconciliation: on a live adopted QEMU,
  the node tears down any leftover export, NBD server, backup job, fleece
  node and fd set, merges `bbraft-cut` back into `bbraft-dirty`, removes
  scratch files (`fleece.qcow2`, stale `nbd.sock`) and clears the marker; if
  the merge cannot be proven, it sets `fullScanNext`. If the VM's QEMU is
  proven gone, the non-persistent `bbraft-cut` was lost with the process, so
  scratch is removed, the marker cleared and `fullScanNext` set. An adopted
  QEMU still in `prelaunch` ensures `bbraft-dirty` before `cont` (failing
  verification on error); an already-running or paused QEMU ensures it best
  effort and sets `fullScanNext` on failure.
- A surviving [maintenance launch](#maintenance-launch) QEMU (identified by
  the `-maint` suffix in `-name`) is verified, quit over QMP (or killed with
  `SIGKILL` after the quit timeout) and never continued, adopted or booted.
  Once it exits and its scratch and jail attempt are released, a stopped VM
  returns to `STOPPED` and a creating VM becomes `FAILED` with its disk
  kept.
- A memory step cut by a restart is never continued. A VM whose `vm.json`
  carries a loading mark (a memory resume in flight) or a saving mark (a
  suspend's save in flight) has its QEMU killed if it still runs, its
  snapshot file removed, and is left `STOPPED` without memory with
  `memory_refused` `interrupted` (load) or `save_failed` (save); its
  suspended commands end `LOST`. See [Memory snapshots](#restarts-and-the-version-check).
- A VM record whose QEMU ownership could not be resolved after a restart
  refuses every operation that acts on or commits state for it (`StopVM`,
  `StartVM`, `ResetVM`, `SnapshotVM` and maintenance sessions) with
  `UNAVAILABLE` after re-checking whether ownership can now be resolved;
  only `DeleteVM` can clear it, and only once absence is proven.

## Snapshots

`SaveSnapshot` captures a READY VM under an opaque id chosen by the server.
A duplicate id returns AlreadyExists. Snapshot ids are hashed for directory
names and never become unchecked paths. Committed snapshots survive node
restarts and appear in `Info.snapshots`. Startup verifies their manifests,
disk checksums, qcow2 structure and verified immutable image backing.

The node freezes the guest with a bounded lease, stops QEMU, copies and
validates the stopped disk, resumes QEMU and thaws the guest before publishing
the snapshot. It uses the guest's remaining lease to bound the copy and
publication; retries never extend that deadline. Cancellation triggers
independent, bounded resume and thaw cleanup. If the guest answers the cleanup
with an error, or the VM's CPUs can't be resumed, the VM becomes FAILED and
unavailable to Exec. Its process, disk and reservations remain protected
until cleanup proves that they can be released.

**A guest that is slow to freeze fails only the snapshot.** The first freeze
ends with its lease (2 minutes for `SaveSnapshot`, 5 seconds for a live
`SnapshotVM`). When the guest then doesn't answer the cleanup within 30
seconds, the VM stays `READY` and the node goes on asking whether the guest is
thawed. A freeze that began can't be called back: it takes effect when it is
done, and the node then finds and thaws it. Programs that write to the guest's
disk can wait until then.

- The node logs one WARN when it starts to wait (`node: a snapshot failed while
  its guest froze; waiting for the guest to thaw`) and one INFO when the guest
  is thawed (`node: the guest is thawed after a failed snapshot`).
- After about 10 minutes without a proof the VM becomes `FAILED`.
- Until the proof, `SaveSnapshot` and `SnapshotVM` answer `UNAVAILABLE`. A
  `SnapshotVM` with `freeze=false` works.
- `StopVM`, `ResetVM` and `DeleteVM` don't wait for the guest.
- A node restart ends the wait. The next node asks the guest again when it takes
  the VM over, for at most 30 seconds.

A `SaveSnapshot` or `SnapshotVM` that fails after its work began logs one
WARN, `node: snapshot failed`, with `rpc`, `sandbox`, `snapshot` (the
snapshot id, or the manifest key), `step` (`stage`, `freeze`, `pause`,
`copy`, `resume`, `verify-lease`, `thaw`, `publish`, `prepare`, `cut`,
`export`, `upload` or `finish`), `elapsed` and `error` (as returned to the
caller). A request refused before any work (its arguments, an unknown
sandbox, the VM's state, an id already taken, QEMU without Phase 2 support)
logs none.

`CreateVM` with `from_snapshot` makes a private copy before boot. The copy
and its verification are not bounded by `-node.boot-timeout` (which starts
once they finish), only by the last waiter leaving, `DeleteVM` or node
shutdown; a copy that fails (out of space, say) removes the half-built VM and
`CreateVM` reports that cause. Its disk
must be at least as large as the saved disk. A larger request grows both the
private qcow2 disk and the guest root filesystem; shrinking is rejected.
`DeleteSnapshot` is idempotent and waits for a copy using the same snapshot.
Deleting the source VM or the saved snapshot cannot break an existing child.
Saves and VM deletion also serialize, so deletion waits for snapshot cleanup
and still fences earlier creates.

### A guest that falls silent after a pause

A pause can cost a guest its connection to the node. The guest tells the host's
`vhost_vsock` once that it has sent something. If QEMU pauses the VM at that
moment, a host kernel before Linux 7.4 loses the message, and doesn't look for
the guest's packets when the VM continues. The guest runs, but nothing it
answers arrives.

**The lasting fix is the host's kernel:** Linux 7.4 or newer, or a `vhost_vsock`
with commit `bb52825eddec` ("vhost/vsock: re-scan TX virtqueue on device
start"). Without it the node works around the bug:

- When a guest doesn't answer its first call within half a second after its VM
  continued, the node connects to vsock port 10790 of the guest, at most 128
  times. Nothing listens there. The guest refuses each connection, and once its
  queue is full of refusals it tells the host again. The node then closes all
  these connections. The call that waited gets its answer, and the snapshot
  succeeds.
- It does this after the pause of a `SaveSnapshot`, after a suspend to memory
  that failed, after a resume from memory, and when a restarted node takes a
  running VM over. A live `SnapshotVM` doesn't pause the VM.
- It does this at most once for each pause and three times an hour for each VM.
  After that the snapshot fails as described above.

| WARN line | meaning |
|---|---|
| `node: the guest fell silent after its VM continued; filled its vsock ring` | The node did this. `healed` says whether the guest answered after it, `call` which call waited. `vm_fills` and `node_fills` count since the node started. |
| `node: the guest fell silent after its VM continued; its vsock ring is not filled again` | The VM had its three in the last hour. |

If you see either line, update the host's kernel.

**What the node reports.** `Info` carries four fields, and the server logs them
when a node connects:

| `Info` field | meaning |
|---|---|
| `host_kernel` | the host's `uname -r`, for example `7.0.0-1021-aws` |
| `vsock_kick_fix` | `present`: Linux 7.4 or newer. `absent`: a mainline kernel before 7.4. `unknown`: a distribution kernel before 7.4, which may carry `bb52825eddec` as a backport, or a release the node cannot read. `-node.vsock-kick-fix=present` or `absent` overrides what the release says. |
| `ring_fills` | the fills above since the node process started, for all its VMs |
| `ring_fills_capped` | the times a silent guest was **not** filled because its VM had had its three of the hour |

The counters never go down while the node runs; a restart starts them at 0. A
node from before these fields reports no kernel, and the server shows it as
`unknown`. Nothing depends on them: **a host that is `absent` or `unknown` is
covered by the ring fill**, which is why those two only get a WARN, not a
refusal. The WARN is there so you plan the kernel update.

The server (`bbraft-server`, role `nodehub`) writes one line for each connection
of a node, with `node`, `host_kernel`, `vsock_kick_fix`, `ring_fills` and
`ring_fills_capped`:

| Server log line | level | meaning |
|---|---|---|
| `node: host kernel` | INFO | The first `Info` after a node connected. |
| `node: host kernel may lack the vsock kick fix; the ring fill covers it; the lasting fix is a host kernel with bb52825eddec` | WARN | The same node, when `vsock_kick_fix` is `absent` or `unknown`. |
| `node: vsock ring fills grew` | INFO | A later `Info` of the same connection had a higher counter. It carries both counters and `ring_fills_delta` and `ring_fills_capped_delta`. The server reads `Info` every 30 seconds, so a line says that fills happened in that time; nothing is logged while the counters stand still. |
| `node: vsock ring fill counters went down within one connection; counting again from here` | WARN | A counter went down. It should not happen; the next growth is measured from the new value. |

## Snapshots in the object store (Phase 2)

When `-s3.bucket` is configured and QEMU passes the capability gate below,
`SnapshotVM` writes content-addressed 4 MiB zstd-compressed chunks
(`chunks/<sha256>`) and a self-contained whole-disk manifest
(`manifests/<chain-id>/<generation>.json.zst`) to the object store, and
`CreateVM` with `from_manifest` restores a VM from a manifest. Without an
object store, both RPCs fail with `FAILED_PRECONDITION`.

**Dirty bitmap and paused launch.** Every QEMU starts paused (`-S`, status
`prelaunch`). Before sending `cont`, when the node's QEMU supports Phase 2,
the node ensures a persistent dirty bitmap named `bbraft-dirty` exists on
`rootdisk` with 4 MiB granularity and is recording, so no guest write
predates it. If the bitmap is missing, inconsistent (for example after a
crash or `SIGKILL`), non-persistent, of the wrong granularity or stored
disabled, the node durably sets `fullScanNext` in `vms/<id>/phase2.json`
before repairing the bitmap. The next `SnapshotVM` scans every allocated
chunk in the sandbox overlay instead of only dirty chunks whenever
`fullScanNext` is set, no valid local `vms/<id>/last-manifest` matches the
current image, disk size and chunk size, or a previous cut failed to merge
back.

**Live and stopped `SnapshotVM`.** Calls for one VM serialize through the VM
operation gate (with `StopVM`, `StartVM`'s disk phase, `ResetVM` and
`DeleteVM`). On a `READY` VM, the node copies `vms/<id>/fleece.qcow2` from
`phase2/fleece-<size>.qcow2`, passes it to QEMU (`add-fd` and `blockdev-add`
backed by `rootdisk`), marks `snapshotInProgress`, and (unless
`freeze=false`) freezes the guest with a 5 s lease. One atomic QMP
`transaction` creates a temporary non-persistent disabled bitmap
`bbraft-cut`, merges `bbraft-dirty` into `bbraft-cut`, clears
`bbraft-dirty`, and starts a copy-before-write `blockdev-backup`
(`sync=none`) job into the fleece node. After proving the same freeze lease
held through the transaction and thawing the guest (for an unproven thaw see
[Snapshots](#snapshots)), QEMU exports the fleece node read-only over
NBD with `bbraft-cut` and `allocation-depth`. Four parallel workers read
dirty (or allocated) chunks, upload missing chunks with `PutIfAbsent`, and
write the manifest last. On success the node tears down the export, NBD
server, backup job, fleece node and fd set, persists `last-manifest`, clears
`fullScanNext`, removes `bbraft-cut`, clears `snapshotInProgress`, and drops
the fleece file and reservation. On any failure (or cancellation, or
`DeleteVM` fencing which returns `ABORTED`), the node tears down the cut and
merges `bbraft-cut` back into `bbraft-dirty` (setting `fullScanNext` if the
merge cannot be proven) and releases the fleece reservation only once QEMU
holds no fleece node or fd set; already-uploaded chunks remain valid and no
manifest is written. On a `STOPPED` VM, `SnapshotVM` runs inside a
[maintenance launch](#maintenance-launch) with no fleece image or backup
job: it runs the bitmap cut transaction, exports `rootdisk` read-only over
NBD, uploads chunks and the manifest, persists `last-manifest`, removes
`bbraft-cut` and quits QEMU cleanly so `bbraft-dirty` is stored in the
qcow2. An existing manifest returns `ALREADY_EXISTS` and object-store
outages return `UNAVAILABLE`.

**Fleece reservation and free-space floor.** Before a live cut starts, the
node reserves `min(disk_gib, max(1, ceil(disk_gib / 8)))` GiB of disk
capacity for `fleece.qcow2` so concurrent `CreateVM` calls cannot promise
the same space. Before every chunk read, the node checks both the fleece
file's allocated size (`st_blocks * 512`) against that reservation and live
free space on the data directory filesystem against the free-space floor
(`DefaultSnapshotFreeFloor`, 2 GiB). Exceeding the reservation or dropping
below the floor aborts the snapshot with `RESOURCE_EXHAUSTED`, tears down
the cut and merges `bbraft-cut` back into `bbraft-dirty`.

**Restore and chunk cache.** `CreateVM` with `from_manifest` (mutually
exclusive with `from_snapshot`) fetches and validates the manifest (chain
and generation match, image installed on this node with matching SHA-256
when recorded, disk large enough for `DiskBytes`) before reserving capacity
or creating a VM record, so a refused request leaves no VM behind. The
restore is then [lazy](#lazy-restore-and-hydration) when the node supports it
and the request does not set `eager`, and eager otherwise. For an eager
restore, after creating the overlay, the boot worker runs it inside a
[maintenance launch](#maintenance-launch): QEMU exports `rootdisk` writable
over NBD and four parallel workers write every manifest entry (zero entries
with `WriteZeroes`, data entries fetched through the chunk cache); unlisted
chunks read from the base image. Restore is not bounded by
`-node.boot-timeout` (which starts once restore finishes), only by the last
waiter leaving, `DeleteVM` or node shutdown. After flushing and stopping
NBD, the node clears `bbraft-dirty`, records `last-manifest` and clears
`fullScanNext` so the first `SnapshotVM` after boot is incremental, then
boots the VM normally. Fetches go through the bounded content-addressed LRU
chunk cache under `<data>/chunks` (`-node.chunk-cache-bytes`, default 8 GiB;
`0` disables disk caching), which stores compressed chunk objects under
`<first 2 hex>/<64 hex>`, verifies every read against its SHA-256 (removing
and refetching corrupt files), coalesces concurrent misses, and rebuilds its
LRU order from modification times on restart.

**Dropping chunks.** `DropChunks` removes chunks from the cache after the
server deleted them from the object store. When it answers, their files are
gone and the directories synced, and no fetch that began earlier can put one
back; such a fetch still answers its restore. A restore that has a file open
finishes with it. The call numbers itself with an epoch, which the node records
in `<data>/chunk-epoch.json` only after the removal is durable and reports as
`Info.cache_epoch`. A removal that fails is an error and leaves the epoch, so
the server tries again. A node without an object store or with a disabled cache
does the same: it empties what an earlier configuration left in
`<data>/chunks`, and records the epoch.

Without the file the epoch is 0 and the cache stays, as after an upgrade. With
a file that cannot be read or understood the node cannot know what should be
gone: it logs one error, drops the whole cache and starts at 0. If that fails
too, the node does not start; the error names the cause. Do not delete the file
to get past it: that would keep chunks the server believes are gone. Stop the
node and delete `<data>/chunks` together with it.

**Failed restore.** Once the VM record and disk exist, an eager restore that
fails
(for example a missing or corrupt chunk, reported as `INTERNAL`, or an
object-store outage, reported as `UNAVAILABLE`) fails the boot and leaves a
`FAILED` VM record with its private disk preserved until `DeleteVM` removes
it (whereas an abort from the last caller canceling or `DeleteVM` fencing
cleans up per the normal boot policy). Store failures during a lazy restore
are described under [Store failures](#store-failures).

### QEMU capability gate and tested versions

During the startup CPU probe (jailed or unjailed), the node calls
`query-qmp-schema` on the probe QEMU and checks every QMP command, argument,
transaction action and enum value Phase 2 uses (`query-named-block-nodes`,
`transaction`, `blockdev-backup` with `sync=none`, `block-dirty-bitmap-*`,
`add-fd`/`remove-fd`, `blockdev-add`/`blockdev-del`, `nbd-server-start`/
`nbd-server-stop`, `block-export-add`/`block-export-del` with `nbd`,
`bitmaps` and `allocation-depth`, `block-job-cancel`, `query-jobs`,
`set-action` with `reboot=reset` and `system_reset`). If the probe cannot
read the schema, the check runs on the first VM's QMP connection instead,
and the result is cached for the node's lifetime.

If any required command or argument is missing, the node logs a warning
listing the missing items and still starts: normal VMs launch without dirty
bitmaps (Phase 1 behavior), while `SnapshotVM` and `CreateVM` with
`from_manifest` fail with `FAILED_PRECONDITION` naming the QEMU version and
missing capabilities.

Lazy restore has a second gate over the same schema: `block-stream` with
`base-node`, `backing-file` and `on-error`, and the `nbd` blockdev driver
with `reconnect-delay` and a `unix` server address. A QEMU that fails only
this gate still takes snapshots and restores eagerly.

- **QEMU 8.2.2** (Ubuntu 24.04, the test VMs): passes the capability gate
  and the Phase 2 KVM suite.
- **QEMU 10.0.13**, an upstream build (`internal/node/qemu10.sh`, used by the
  KVM tests through `BBRAFT_TEST_QEMU_PREFIX`): passes the capability gate and
  the Phase 2 KVM suite. Production runs Debian 13's QEMU 10.0, whose distro
  build may carry patches; the gate is the safety net there.

### Machine type

A memory snapshot loads only into the machine type it was saved from, and
`q35` is an alias that names a different machine after a QEMU upgrade. At
start the node therefore asks the CPU probe's QEMU (`query-machines`, on the
connection it already holds, jailed or not) which versioned type the `q35`
alias names (`pc-q35-8.2`, `pc-q35-10.0`, ...). A QEMU that lists no such
type, or a name that is not `pc-q35-` followed by digits and dots, stops the
node from starting. Every guest boot then passes `-machine <type>,accel=kvm`
(`qemu.Config.Machine`), the jailer accepts exactly that value for guest
launches (and no longer the alias), and the type is written to the VM's
`vm.json` (`machine`) in the same write as the launch intent, so a crash
cannot leave a record that differs from the QEMU that ran. A VM whose record
has no `machine` (booted before the field existed) is recovered against the
`q35` alias. The CPU probe and the maintenance QEMU, which hold no guest
state, keep the alias. After a QEMU upgrade a stopped VM boots with the new
type; its record then changes with that boot.

### Rolling back

A node built before the versioned machine type cannot take over a VM booted
with one: its restart recovery accepts only `-machine q35,accel=kvm` in a live
QEMU's argv. It also reads `vm.json` through a shorter record, and any write
of its own drops the fields it does not know (`machine`, `diskEpoch`,
`restoredFrom`, the memory snapshot's record and the others). So `vm.json` has
two versions. Version 2 is written in the same write as the launch intent of
a boot with a versioned machine, before QEMU starts, and stays until the write
that records the QEMU gone (a stop, a fence, a suspend). Version 1 covers
everything else: a stopped VM, a VM that never booted, a boot with the `q35`
alias. This node reads both.

An older node takes a version 2 record for an unreadable manifest and never
rewrites it. While the VM's jail reservation is there it refuses to start,
with `node: corrupt vm <id> (manifest: storage: vm <id>: schemaVersion 2, want 1)
has a retained jail reservation (attempt <attempt>); resolve it before
starting` in its journal. It touches neither the QEMU nor the VM's directory,
and the server treats the node as away. Start this build again and it takes
over the VM as it was. An older node that happens to find a version 2 record
whose jail reservation is already gone (a crash between the launch intent and
the launch, or between the end of QEMU and the stop's commit) sets that VM's
directory aside under `orphans/` like any unreadable record. Nothing is
deleted, but this build doesn't take it back by itself.

**No rollback below this version while VMs booted by a newer node run.** To
roll back the node:

1. Stop every running sandbox on it (`bbraft stop`), or let the server
   archive them, and wait until `ListVMs` shows no `READY` VM. Stopped VMs
   keep version 1 records, which an older node reads and boots.
2. Stop the node, install the older build and start it.

The same rule covers the serial console. An older node takes a running QEMU
whose console is a socket for a foreign process, and it preserves a jail's
control directory that still holds a `tty.sock` instead of releasing it. After
a clean stop there is none. An older node doesn't know `console.log.1`, which
goes with the VM's directory, and it has no bound on the console log.

An older node that rewrites a stopped VM's record drops its memory snapshot's
record, its disk epoch and its machine. This build copes with that on its
next start. The memory snapshot's file has no record any more and is erased,
so no RAM can load over a disk whose boot count was lost. The next boot uses
the node's resolved machine and records it again, with a disk epoch above
zero. A live VM whose record an older node already rewrote this way (a
rollback before this version) is recognized as well: no `machine` and no
`restoredFrom`. The argv digest proves its launch argv, so this build checks
the argv against the versioned machine it names, takes the VM over and
records that machine again. A memory-resumed VM (`-incoming defer`) whose
loading mark was dropped can't be told from one still loading; it stays
unresolved for the operator.

## Lazy restore and hydration

A lazy restore boots the VM before its disk is local: chunks come from the
object store when the guest first reads them, and the rest follows in the
background. `CreateVM` still blocks until the VM is `READY`; a `READY` VM may
then be not yet **hydrated**.

`CreateVM` with `from_manifest` is lazy when `Info.lazy_restore` is true,
which needs all of:

- an object store,
- a chunk cache of at least 1 GiB (`-node.chunk-cache-bytes`),
- a QEMU that passes both
  [capability gates](#qemu-capability-gate-and-tested-versions). While the
  node has not been able to check them yet, restores are eager.

Otherwise, or when the request sets `eager`, the whole disk is restored
before boot and the VM is hydrated at `READY`.

### Disk graph and export

Until it is hydrated, the VM runs on three layers:

```
base (read-only image)  ←  lazy (read-only qcow2 over NBD)  ←  rootdisk (writable overlay)
```

`lazy` is a qcow2 image the node generates in memory from the manifest and
serves over NBD. Data chunks of the manifest are mapped to bytes fetched on
demand, zero chunks read as zeroes, and chunks the manifest does not list fall
through to the base image. Guest writes go to `rootdisk` as usual.

The node serves the export on one unix socket per VM,
`vms/<id>/control/lazy.sock` in jailed mode (`/control/lazy.sock` inside the
jail) and `vms/<id>/lazy.sock` in user mode. It exists before QEMU starts, has
mode `0600` and is owned by the VM's jail uid (the node's uid in user mode).
The node also checks the peer credentials of every connection and accepts only
that uid: another VM's QEMU, or an earlier jail attempt of the same VM, is
refused.

### Fetching and hydration

A read of a chunk that is not local fetches it through the
[chunk cache](#snapshots-in-the-object-store-phase-2) and never waits behind
background work. At the same time, up to `-node.lazy-fetch-parallel` (default
8) background fetches fill the cache: the request's prefetch list first, then
the manifest's chunks from the highest one read so far, then those before it.
Background fetching stays at most a quarter of the cache (never more than 256
chunks) ahead of what has been read, so a disk larger than the cache does not
evict data before it is used.

When the [read-order window](#prefetch-and-read-order-recording) ends, QEMU's
`block-stream` job (`bbraft-stream`) copies the manifest's chunks from `lazy`
into `rootdisk`, leaving the base image as the backing file. A failed job is
restarted with backoff. When it completes, the node deletes the `lazy` block
node (`blockdev-del`), closes the export and removes its socket, and records
the VM as hydrated. From then on it launches with the ordinary two-layer
graph and no longer needs the object store to run.

`GetVM` and `ListVMs` report the progress in `VM.hydration`:

| Field | Meaning |
|---|---|
| `hydrated` | The disk is fully local. Never goes back to false. |
| `hydrated_at_unix_ms` | When that happened; `0` before. |
| `chunks_total` | Data chunks of the manifest (zero chunks need no fetch). |
| `chunks_done` | Data chunks fetched to this node so far; equals `chunks_total` once hydrated. |
| `read_order` | Chunk indexes in the order the guest first read them. |
| `read_order_final` | Recording has ended; `read_order` no longer changes. |

A VM that was not restored lazily is hydrated, with an empty, final read
order.

### Prefetch and read-order recording

The node records which chunks a restored guest reads first, so that a later
restore of the same manifest can fetch them before they are asked for. Pass a
recorded `VM.hydration.read_order` as `CreateVM`'s `prefetch_chunks`. The list
changes only the fetch order, never the data. It needs `from_manifest`, takes
at most 65536 indexes, and an index that is not in the manifest or appears
twice is `INVALID_ARGUMENT`. An eager restore validates it and has no use for
it.

Recording starts when the guest first runs and covers the manifest's data
chunks, each once, up to 4096. It ends, and `read_order_final` becomes true,
at the first of:

- `-node.read-order-window` (default 30 s) has passed,
- 4096 chunks, or every data chunk of the manifest, have been recorded,
- the VM stops (`StopVM`, a [self-fence](#self-fence), a failure), or
- the node restarts.

Reads made while a snapshot is being cut are not recorded. The
`block-stream` copy starts only after recording ends, so its reads never
appear in the order; background fetches do not either.

### Lifecycle during hydration

- **`StopVM`** pauses hydration. The VM is `STOPPED` with `hydrated=false`,
  its export is closed and its progress is kept.
- **`StartVM`** serves the export again and continues where it left off. The
  read order is already final, so `block-stream` starts at once. It needs the
  object store; without one the start fails and the VM stays `STOPPED`.
- **`ResetVM`** resets the guest only; hydration carries on.
- **`DeleteVM`** ends it.
- **`SnapshotVM`** works on a `READY` or `STOPPED` VM and writes a complete
  manifest. On a `READY` VM the node cancels `block-stream` for the cut and
  starts it again afterwards. The manifest being restored counts as the VM's
  last snapshot from the start, so the first snapshot is incremental; when a
  full scan is needed anyway, chunks the VM has not copied or overwritten are
  taken from that manifest without being read. A `STOPPED` VM's snapshot
  serves the export to its [maintenance launch](#maintenance-launch); if the
  store cannot deliver a chunk it needs, the call fails with `UNAVAILABLE` and
  the VM stays `STOPPED`.

**Node restart.** The export is served by the node process, so it disappears
while the node is down. Reads of what is already in `rootdisk` or the base
image keep working; QEMU holds those that need the export and keeps
reconnecting for `-node.lazy-reconnect-seconds` (default 60). After that such a
read fails and QEMU pauses the VM instead of passing the error to the guest.
On startup the node serves the export again and follows or restarts
`block-stream`. Resuming a VM paused that way retries the failed read, which
fails again until QEMU has reconnected to the export, so the node resumes it as
soon as QEMU opens the export, and about once a second until then, for up to
45 s. A VM that finished hydrating while the node was away is marked
hydrated. If the export cannot be served again, or the VM does not resume in
time, the node kills the QEMU, keeps the disk and reports the VM `FAILED` with
an error starting `lazy export:`.

### Store failures

A lazy VM depends on the object store until it is hydrated. A read the VM is
waiting for is retried with backoff (100 ms doubling to 5 s); the guest sees a
slow disk, never wrong data or an I/O error. If a chunk still cannot be
fetched `-node.lazy-fetch-timeout` (default 2 min) after its first failure,
the node kills the QEMU, keeps the disk and marks the VM `FAILED` with the
error `hydration: chunk <i>: <cause>`. Once the store is back, `StopVM`
followed by `StartVM` continues the hydration of a VM that failed this way
after it was `READY`. Failed background fetches are only retried; they do not
fail the VM by themselves.

## Self-fence

When the server loses a node, it can move that node's sandboxes elsewhere,
restoring them from the object store. The self-fence makes a cut-off node stop
its own VMs first, so the same sandbox does not keep running in two places. It
is off by default; `-node.self-fence-seconds` turns it on and is reported as
`Info.self_fence_seconds`.

**What counts as contact.** The clock restarts whenever the node reads
anything from the server on an accepted link: RPCs and keepalive traffic. A
link that looks open but delivers nothing does not count. A node that has
never connected counts from process start.

**The bound.** `0`, or 30 to 3600 seconds. An idle but healthy link is heard
only about every 20 s (the server's keepalive ping: every 20 s, with a 10 s
timeout), so a bound shorter than 30 s would fence a healthy node. The Ansible
role sets it with `bbraft_node_self_fence_seconds`, by default 60 when an
object store is configured and 0 otherwise.

**What a fence does.** The node checks once a second. When the silence reaches
the bound, it kills the QEMU of every `READY` or `BOOTING` VM at once: no
guest shutdown and no final snapshot. Disks are kept. Each VM becomes
`STOPPED` with `VM.fenced_at_unix_ms` set (also saved in `vm.json`, so it
survives a node restart), and hydration pauses. A create whose disk was not
complete yet is removed instead. `STOPPED` and `FAILED` VMs are left alone. A
VM whose QEMU cannot be proven dead, or whose stop cannot be recorded, is
reported `FAILED` without a fence time. `StartVM` clears `fenced_at_unix_ms`.
One uninterrupted silence fences once.

Each VM it stops is logged with one line at `WARN`, with the message
`self-fence stopped VM`:

```
level=WARN msg="self-fence stopped VM" sandbox_id=<id> fenced_at_unix_ms=<ms> silent_seconds=<seconds>
```

**Timing.** The node must fence before the server moves anything. The server
treats a node as lost after `-lifecycle.node-lost-seconds` (default 120 s)
without observing it. It observes nodes with an inventory poll every 30 s, so
its last observation may already be old when the link drops: allow 45 s for
that (the poll interval plus 15 s of margin). So the fence must fire within
**75 s of the last contact** with the default grace, and in general within the
grace minus 45 s. A bound of 60 s fires by 61 s and leaves
a margin. If you shorten the server's grace, shorten the bound with it.

## KVM test CPU selection

On test VMs, set `BBRAFT_TEST_CPU_MODEL=host` for the KVM test harness and
image smoke/probe. Test-VM hosts expose different CPU features. This explicit
test override uses `host,enforce` on AMD and reports `host` in
`Info.cpu_model`; the shared nested policy may add `vmx` on Intel.
The normal node CLI and Ansible role do not enable this override. With the
variable unset, tests use the production `Haswell-noTSX,enforce` default.
The same shared policy is reachable on the node itself via the dev/test
`-node.cpu-allow-host` opt-in (see Flags and environment); the role never
sets that either.
A focused process test retains the default-model refusal error and verifies
that a rejected QEMU child is reaped. See [the image review commands](guest-image.md).

## Jailed QEMU

Phase 1 isolation. The node is a root supervisor with only
these capabilities, each tied to jail code: `CAP_SYS_ADMIN` (clone3,
namespaces, detached mounts), `CAP_SYS_CHROOT` (the jail chroot),
`CAP_MKNOD` (the jail's private device nodes), `CAP_SETUID`, `CAP_SETGID`
and `CAP_SETPCAP` (the per-attempt credential and bounding-set drop),
`CAP_CHOWN`, `CAP_FOWNER` and `CAP_DAC_OVERRIDE` (per-attempt ownership of
disks, the control directory and the QMP socket), `CAP_KILL` and
`CAP_SYS_PTRACE` (signalling and proving a different-uid QEMU) and
`CAP_NET_ADMIN` (bridge, TAPs, nftables). No ambient capabilities.

The unit's closed device policy (on the service cgroup, so it bounds every
jail too) allows exactly `/dev/kvm rwm`, `/dev/vhost-vsock rw`,
`/dev/vhost-net rw`, `/dev/net/tun rw`, `/dev/null rwm`, `/dev/urandom rwm`
and `/dev/vsock r`, plus the `char-rtc r` that systemd adds for
`ProtectClock=true`. `/dev/vsock` is read-only and only for the node's one
startup `VM_SOCKETS_GET_LOCAL_CID` ioctl: when the host's own vsock CID
(on a nested host, its guest CID) falls in the allocation range it is
logged and never given to a VM. A missing `/dev/vsock` means nothing to
exclude; every other probe error fails startup. No jail's private `/dev`
holds `/dev/vsock`.

Each QEMU and each `qemu-img` attempt:

- runs on its own uid=gid from `-node.jail-uid-range`, with no
  supplementary groups, all five capability sets empty and
  `NoNewPrivs=1`;
- lives in its own mount, PID and IPC namespaces with a chroot holding
  only the staged trusted binary, its libraries, the firmware files and a
  private `/dev` (`null`, `urandom`, and `kvm` for VMs);
- is born into its own cgroup under `-node.jail-cgroup`
  (`CLONE_INTO_CGROUP`) with `cpu.max`, `memory.max`, `pids.max` and
  `io.max`;
- reaches its disks only through descriptors: every disk graph names
  `/proc/self/fd/N`, the trusted base read-only and the overlay writable,
  and a qcow2's stored backing name is never opened. The QMP socket is
  `/control/qmp.sock` and the console `/control/tty.sock`, in a directory the
  node pinned. The console log belongs to the node: the VM's uid can't open it.

The node is the only waiter of every jailed process. Its durable jail
records under `<data>/jailer` hold each attempt's uid, cgroup, boot id,
start ticks and staged executable, so a restarted node proves a live QEMU
before adopting it and proves a dead one before freeing its uid or disk.

### qemu-img self-check

After image verification and before snapshot recovery, the node runs the
installed `qemu-img` through the real jail on fixtures over the default
image's verified base: create an overlay, `info` (which must report the
stored backing name while opening no backing), `check` and `resize` with
the explicit base descriptor, and `info` of an overlay whose stored backing
name does not exist (it must succeed: an `info` that opened stored names
would fail). Any mismatch fails startup; there is no fallback. Tested
against qemu-img 8.2.2 (Ubuntu 24.04's package) and an upstream 10.0.13
build; Debian 13's own package has not been run yet: it will be checked at
deployment, when the node's startup self-check runs against it.

The fixtures live in `<data>/toolcheck/`, which the node owns. Every name
there is recorded by inode in an intent before it exists, and the node
removes only recorded inodes no tool still holds. A foreign, mismatched or
still-held entry is **preserved** and startup fails, naming it.

## Maintenance launch

A maintenance launch is a second, explicit QEMU launch form used to work on
a VM disk when no guest is running: `SnapshotVM` on a `STOPPED` VM and eager
restore (`CreateVM` with `from_manifest`) before first boot. In production
it runs jailed on its own uid and cgroup, holds the VM operation gate
throughout (serialized with `StartVM`, `StopVM`, `DeleteVM` and other disk
operations; `DeleteVM` fences it with `ABORTED`), and quits cleanly over QMP
(10 s timeout, `SIGKILL` fallback which sets `fullScanNext` because the
dirty bitmap is left inconsistent).

Its argv and descriptors are strictly narrower than a normal VM launch:

- Starts paused (`-S`) and is **never continued**; QEMU only serves the
  explicit disk graph (`base` read-only and `rootdisk` overlay, with the
  [`lazy` layer](#disk-graph-and-export) between them for a VM that is not
  hydrated) over QMP and its Unix NBD server (`/control/nbd.sock` in the
  jail, `vms/<id>/nbd.sock` in user mode).
- No network, no vsock and no guest devices: `-netdev`, `-device` and
  `-object` are refused by the jailer (no `virtio-blk`, `virtio-net`,
  `vhost-vsock`, `rng`, `balloon` or `vmgenid`), and no TAP, `vhost-net` or
  `vhost-vsock` descriptors are inherited. Only `kernel`, `initrd`, `base`
  and `overlay` descriptors are passed.
- Sized to 1 vCPU (`-smp 1`) and `min(256 MiB, VM memory)` (`-m` and cgroup
  `memory.max`). For a `STOPPED` VM (which holds no compute reservation),
  that memory is admitted against node capacity for the session (refused
  with `UNAVAILABLE` when full) and released when it ends; a creating VM
  already holds its full reservation.
- Named with the fixed marker `-name guest=<id>,process=<id>-maint`. Because
  normal VMs also start with `-S`, a restarted node uses this `-maint`
  process-name marker to distinguish a maintenance QEMU from a VM launch,
  proves it (jailer identity, argv digest and maintenance grammar, pins and
  QMP peer in jailed mode), quits it (or kills it after timeout) and never
  continues, adopts or boots it. After cleanup, a stopped VM returns to
  `STOPPED` and a creating VM becomes `FAILED` with its disk kept; an
  unsettled maintenance QEMU leaves the VM unresolved (`FAILED`).

## Snapshot inspector

An inspector is a small VM that reads one snapshot, so that its files can be
listed and read without a sandbox and without the host ever parsing a disk a sandbox
wrote. `OpenInspector` boots it from a manifest, `InspectTree` lists what the
snapshot changed against its image, `InspectRead` reads one file (or a range of
it) or a directory as a tar archive, `CloseInspector` ends it. It is not a
sandbox: `ListVMs` does not show it and a restarted node does not adopt it.

`Info` reports `inspector` when the node can run one; otherwise all four calls
answer `UNIMPLEMENTED`. An inspector needs what a [lazy restore](#lazy-restore-and-hydration) needs, the
jailed launch and an image with `inspector.cpio.zst`. The manifest's own image
must be on the node, because the snapshot is compared with it. If that image
is from before v7, the kernel and the initramfs come from the default image,
or else from the first image that has them; the disk compared with stays the
manifest's.

### What it can reach

- **Two disks, both read-only twice.** The image's `root.qcow2` and the
  snapshot's disk over the chunk store are read-only in QEMU, and the guest
  mounts them read-only without replaying the journal. It refuses a disk
  that QEMU left writable. Nothing is copied: the node fetches the chunks
  the guest reads, through the chunk cache.
- **No network.** It has no network device; the node reaches its agent over
  vsock, and the guest sees only `lo`.
- **The jail of a VM.** Its own uid, cgroup, namespaces and chroot, a fixed
  command line that the jailer builds itself, 1 vCPU and 512 MiB. The VM and
  maintenance launches refuse an inspector's command line.
- **A bounded log.** The node reads the serial console from a socket, as it
  does [a sandbox's](#the-serial-console), and writes it to
  `inspector/<attempt>.serial`. That log keeps the first 256 KiB; the node ends
  an inspector that writes more. `-node.console-log-max` does not apply to it.
  QEMU itself has no file to write to, and could not write one past 1 MiB
  (`RLIMIT_FSIZE`; core dumps are off). The guest silences the kernel before it
  mounts a disk, because file system errors can name files, and writes nothing
  itself but one line for a fatal error.

`InspectRead` serves only what the snapshot changed: a file of the image is
refused, and a directory's archive leaves the image's files out and counts them.
It follows no symlink, neither at the path nor on the way to it. An image whose
inspector predates it answers `UNIMPLEMENTED`.

The node checks everything the guest answers: paths, their order, sizes, kinds,
link targets and the totals. The first answer that breaks a rule ends the call
with `INTERNAL` and is not passed on. The guest's own error texts are not
passed on either.

### Time, room and restarts

An inspector ends when it was idle for the time its caller asked for (5 minutes
by default, at most 30), and in any case 30 minutes after it was ready. It also
ends when its QEMU dies, when its serial log is full or when a chunk cannot be
fetched within `-node.lazy-fetch-timeout`: a failed read is never handed to the
guest, which could take it for a damaged disk and report files as missing. Calls
in flight then get `UNAVAILABLE`.

At most `-node.inspectors-max` are open at once, and each takes its vCPU and
memory from the node's capacity; beyond either, `OpenInspector` answers
`RESOURCE_EXHAUSTED`. Both come back only once the process is proven dead
and its jail is gone. If that fails, the capacity stays held, `CloseInspector`
answers `INTERNAL` and the node keeps trying.

A stopping node ends its inspectors. After a crash, the next start removes what
is left of them before it takes over any VM. If it cannot prove one gone, it
refuses to start with
`retained inspector jail reservation <id> attempt <attempt> could not be released`,
as it does for a VM's jail without a record.
A foreign entry in `inspector/` also stops the start, and is left alone.

### Operator notes for inspectors

- **An erase does not reach an open inspector.** `EraseSandbox` and
  `DropChunks` remove data from the store and the chunk cache, but an open
  inspector of that sandbox's snapshot keeps what it has read in its memory
  until it ends, 30 minutes at most. The server has to close the inspectors
  of a snapshot before it erases it.
- **Update order.** A node from before image v7 skips an image with
  `inspector.cpio.zst`; upgrade the node first (see
  [Inspector initramfs](guest-image.md#inspector-initramfs)).
- **Rolling back after a crash.** An older node does not know the jail record of
  an inspector and refuses to start over one. Records are left only by a node
  that did not stop cleanly: start this build once and stop it with
  `systemctl stop`, then install the older one.

`TestKVMJailInspector` covers this in the jailed production unit: the
`inspector` stage of `internal/node/phase5-kvm-round.sh`.

## Upgrading from Phase 0.5

Phase 1 starts from a **fresh data dir**. Nothing from a Phase 0.5 node is
reused, migrated or chowned:

- The role's default paths are new: data `/var/lib/bbraft-node-v1`, config
  `/etc/bbraft-node-v1`. The role refuses an existing data dir unless it is
  an empty root-owned 0700 directory or already holds the v1 marker
  (`.bbraft-node-data-v1`), and it refuses **before** changing anything, so
  a Phase 0.5 data dir (owned by `bbraft-node`, or root-owned without the
  marker) is left byte for byte as it was.
- Phase 0.5 VMs and snapshots do **not** carry over. The control plane's
  rows for them reach `vm_missing` once the new node reports its (empty)
  inventory; recreate what you need from images.
- The binary itself refuses to start while a live Phase 0.5 (unjailed) QEMU
  is recorded in its data dir, so point it at the fresh dir.

Deploying and draining a real node is an operator decision. After you have
verified that the old node is stopped and no old QEMU runs
(`pgrep -u bbraft-node qemu-system` prints nothing):

1. Inspect the old data dir (`/var/lib/bbraft-node`) and keep anything you
   need; it holds VM disks and manifests that the new node never reads.
2. Remove it by hand when you are sure (`rm -rf -- /var/lib/bbraft-node`).
3. The role no longer creates the `bbraft-node` account and never deletes
   it; remove it with `userdel bbraft-node` once nothing references it.
4. The old token under `/etc/bbraft-node` can be removed the same way.

## Operator cleanup

The node never deletes state it cannot prove it owns. Two kinds of
preserved state behave differently.

**Per-VM: startup continues.** One VM whose state cannot be proven is
recovered as a FAILED (unresolved) record, and the node still starts and
serves every other VM:

- **A retained jail reservation of the VM's own attempt** (`<data>/jailer`):
  its QEMU's death or ownership could not be proven. The VM stays FAILED
  with its disk, uid and reservation protected. Once no process of the
  named uid remains, a later restart or `DeleteVM` retries the release by
  proof.
- **A jail record of another or unclaimed attempt** (one the VM's manifest
  does not name): the VM stays FAILED and conflicted, and this is never
  released automatically, neither by a restart nor by `DeleteVM`. It needs
  operator inspection, with the node stopped: identify the named attempt,
  uid and cgroup; prove that no process of it remains and that its owned
  cgroup is empty; and finish the recorded resource and caller-file
  reclaim (return every file still owned by that uid, such as the overlay,
  control dir and console log, to root) before removing the record by
  hand. Deleting the record alone does not make the uid safe: a uid is
  never reused while files of the old attempt are still owned by it.
- **A FAILED VM whose process is gone** keeps its private disk until
  `DeleteVM`; see [Restart](#restart).

**Global: startup stops.** These fail startup with an error naming the
entry, and the entry is left as it was:

- **A live Phase 0.5 (unjailed) QEMU** recorded in the data dir: stop it
  with the old version, or use a fresh data dir.
- **A corrupt manifest whose paths a live QEMU may still use**: startup
  refuses rather than offer that VM's CID or disk again.
- **A retained CPU-probe record that may still be live**, and a **recorded
  admission cgroup that is not empty**: a startup probe that did not
  finish. Make sure no process remains in the named cgroup, then restart.
  An admission cgroup or scratch directory that no record names is never
  touched: it fails startup when it is non-empty and is only logged when
  it is an empty inert directory; remove it by hand once you are sure.
- **`<data>/toolcheck/`** entries that are foreign, swapped, hard-linked or
  still held by a tool (the qemu-img self-check fails): remove only the
  named entries after checking that no `qemu-img` of the jail uid range
  runs.

## Phase 3 capabilities

Phase 3 adds port streams (`OpenPort`), the guest-call channel
(`GuestCalls`), raw port publications (`PublishPort`, `UnpublishPort`), the
desktop (`EnsureDesktop`) and health probes (`VM.health`) to the node
contract; `proto/bbraft/node/v1/node.proto` is the spec. Each is announced
by an `Info` capability (`port_streams`, `guest_calls`, `raw_ports`,
`desktop`, `health`, plus `max_port_streams_per_vm`). A node that does not
report a capability answers the matching RPCs with `UNIMPLEMENTED` and the
control plane leaves the feature off for its sandboxes.

This node reports `guest_calls`; `desktop` when a loaded image declares the
`desktop` feature; `port_streams` in TAP networking; and `raw_ports` in TAP
mode when it has an ingress address (`-node.ssh-ingress-addr`) and a raw port
range (`-node.raw-port-range`); and `health` in both network modes.
It also reports `desktop_views`: `EnsureDesktop` honours `view` and
`chrome_profile_dir` (`DESKTOP`, the full desktop, or `BROWSER`, the
browser-only view of [the image](guest-image.md)). The node checks both with
`internal/desktopview` before it looks at the VM (`INVALID_ARGUMENT`: a
relative, unclean, over-long, non-UTF-8 or control-character profile
directory, one under a system directory, one with `DESKTOP`, an unknown
view) and forwards them as they are. For `BROWSER` it first pings the guest:
a guest whose `PingResponse.desktop_views` is false (an older image or
agent, which would start the full desktop) is `UNIMPLEMENTED` and never
asked; the ping and the forward share one 5 s bound.
`PublishPort` forwards the lowest free port of that range on the ingress
address to one TCP or UDP guest port;
both protocols share the pool, and an empty pool is `RESOURCE_EXHAUSTED`.
`-node.ssh-ingress-iface` binds these forwards the same way it binds SSH.
Publications end when the VM stops or is deleted; `ResetVM` and a node
restart keep them.

The [dev/test user mode](#devtest-user-mode) has no path from the node to a
guest's address, so there `port_streams=false` and `raw_ports=false`, and
health is checked over vsock only.

### Port stream throughput

Measured on one KVM test VM (nested virtualization, node and guest on the same
machine) with `TestKVMPortThroughput`: one `OpenPort` stream downloads 1 GiB
from the guest and checks its SHA-256. "Direct" is a gRPC client connected
straight to the node; "node link" goes through the link the node dials to a
server. Both run over a local Unix socket, so no network is in the numbers.

| client | guest address | guest loopback (relay in the guest) |
|---|---|---|
| direct | 233 MB/s | 199 MB/s |
| node link | 228 MB/s | 207 MB/s |

`TestKVMPortStreams` holds 200 streams open at once over the node link, 100 on
each of two VMs, and echoes 256 KiB on each: 98 MB/s each way in total. These
are single runs on a shared test machine, so read them as an order of
magnitude, not as a limit.

## Phase 4 capabilities

Phase 4 adds command output journals (`Capture`, `CollectOutput`,
`ReadCommandOutput`), environments in guest RAM (`ApplyEnvironment`,
`hold_ingress`), process lists and samples (`ListProcesses`, `SandboxStats`),
and erasure (`EraseSandbox`, `DropChunks`) to the node contract;
`proto/bbraft/node/v1/node.proto` is the spec. Each group is announced by an
`Info` capability (`command_output`, `environment`, `processes`, `erase`). A
node that does not report one answers its RPCs with `UNIMPLEMENTED` and
ignores its request fields.

This node reports all four. `DropChunks` is described under **Dropping
chunks** in [Snapshots in the object store](#snapshots-in-the-object-store-phase-2).

**What an erase removes.** After the fence (below) and `DeleteVM`'s own steps,
the erase proves that no process uses the sandbox's files: a jail reservation
of the id is released, which proves its QEMU dead and its cgroup empty, and no
process in `/proc` may have a command line that names a path of the sandbox
under the data directory. A process it can't read is an error. Then it
removes, in this order: the jailer's temporary record files of the id (it
refuses while the id has a record, a jail directory or a cgroup the jailer
can't release), the network allocation with its rules, TAP and state file,
the copies (`vms/<id>` if one is left without a VM, `orphans/<id>-*`,
`removing/<id>-*`), abandoned snapshot stages, the output journals, and the
id's keys in the recent manifests. Names match the id exactly: a name under
`orphans/` or `removing/` is the id's when it is the id or the id followed by
`-`. A name there that names no sandbox stays and is logged once. A symlink
is removed, never followed.

What stays: committed snapshots (`SaveSnapshot`), the chunk cache
(`DropChunks`), other sandboxes, and a fork's own files even where they name
a manifest of the erased sandbox. A snapshot stage stays when its
`snapshot.json` names another sandbox, or while a `SaveSnapshot` owns it;
the erase claims the stages it removes, so a `SaveSnapshot` of the same
snapshot id answers `ALREADY_EXISTS` until the removal is done, as it would
for the abandoned stage. A copy or stage that a jailed tool still holds
stays and is counted.

**The second look.** Then the erase looks again, from the disk and the kernel,
with nothing from the removal but the id: it walks the data directory (and
the jailer's directory, if that lies elsewhere) and counts every name that
contains the id as a whole word and every file of up to 1 MiB whose content
does. It skips only the chunk cache, the committed snapshots and what is
another valid sandbox's: its directory under `vms/`, `output/` and
`jailer/jails/`, its copies under `orphans/` and `removing/`. It follows no
symlink, crosses no mount point and ends with the call's context. It also
asks the jailer whether the id's cgroup exists, and the network whether a TAP
of the id's name, its state file or a temporary file of it exist. That count
is `remaining_items`; any read that fails makes the call an error, never a 0.
A count above 0 is logged once per call with the kinds of what is left (vm
directory, copy, journal, jail, network, stage, recent manifests, other), and
the next erase tries again. Only after a 0 does the node forget that the id
was quarantined.

An erase is safe to repeat at any point: a crash between two of its steps
leaves a node that starts, and the next erase finishes. Its logs name the
sandbox id and, for names it leaves alone, those names; never a path's
content or the VM's environment.

**What an erase waits for.** Before it removes anything, an erase fences the
sandbox id: `CreateVM` and `StartVM` of the id answer `ABORTED`, every other
call that would write something of the sandbox (`SnapshotVM`, `SaveSnapshot`,
`StopVM`, `ResetVM`, `ApplyEnvironment`, `PublishPort`, `UnpublishPort`, a
captured `Exec` or `StartProcess`) answers `NOT_FOUND`, as for a VM being
deleted. Such calls that are already running are cancelled and waited for.
`ABORTED` is the answer of `CreateVM` and `StartVM` in node.proto's table; one
more case answers it, here as under `DeleteVM`: a `SnapshotVM` cut off in the
middle of its cut. The
self-fence is never refused: it waits for the erase and stops a VM that is
still there afterwards. Calls that write only through the guest (`PutFile`,
an `Exec` without capture) are not waited for: the VM's QEMU is proven gone
before anything is removed, and they could otherwise hold the erase for as
long as their caller does not read or send. Every wait ends with the erase's
own context, as an error, and the fence goes with it.

`CollectOutput` sends no event of the sandbox once the erase has answered:
the erase waits for an event it is sending. Sent means handed to gRPC, not
received, so on the same connection the server can still read such an event
after `EraseSandbox`'s OK. It names an id the server has erased, and the
server drops it.

An upload to the object store that ended without an answer (cancelled, a
transport error, or an error after a try whose answer was lost) may still be
carried out by the store. The erase of that sandbox therefore waits until
30 seconds have passed since the last such upload, also when a `DeleteVM`
cut it off before. The 30 seconds are a bound we chose, not a proof: S3
promises nothing about a request that was cut off. The server's garbage
collection round after its grace period is the second net. A node restart
notes such an upload for every VM whose phase 2 state says a snapshot was
running, or can't be read, so an erase right after a restart waits too. What a
restart cannot know: a VM that `DeleteVM` removed just before the old process
ended left no state behind, and the erase of its id does not wait.

## Environments and the SSH hold

`ApplyEnvironment` goes to the guest agent, which checks the limits and keeps
the variables and secret files in its RAM. The node adds only the rules of
revision 0 (open the ingress, nothing else; it never involves the guest) and
the revision it reports as `VM.environment_revision`. That revision belongs to
one READY period: it starts as the revision of the Ping that made the VM READY
after a boot or a node restart (the guest's value), and as 0 after a reset,
whatever that Ping says: `system_reset` is asynchronous in QEMU, so the agent
from before the reset can still answer it, changes
only in `ApplyEnvironment`, and is 0 for a VM that is not READY. After a
failure that is not a refusal the node asks the guest, with a bounded Ping,
and reports what it says, or 0 when the guest does not answer. Nothing of a
request is logged or written to disk.

`hold_ingress` keeps SSH from outside out of a VM from before the guest boots:

- With a network the hold is `ingressHeld` in the sandbox's allocation under
  the network state directory (omitted when false, so records from before read
  as open). The ruleset leaves out the three SSH rules of a held sandbox (DNAT,
  forward accept, reply accept); raw ports are not held. `AddSSHKey` works
  meanwhile. A start sets it to the value of its request; stop, delete and the
  fence release the allocation and with it the hold; `ResetVM` leaves it.
- Without a network (`Config.Network` nil, development and tests) there is
  nothing to hold, but `VM.ingress_held` is still reported and survives a
  restart: it is `ingressHeld` in the VM's manifest, set by a start and cleared
  by the open or a stop.
- The open (`open_ingress`, after the guest applied exactly that revision, or
  alone with revision 0) changes the ruleset first and the record second. If
  the record cannot be written the ruleset is closed again and the call fails,
  so a crash in between comes back closed and the server repeats the call.
  Without a hold it touches nothing.

Calls of one VM are serialized by a lock that is also a barrier. Every path
that ends the READY period and then changes the VM's network or its RAM (stop,
delete, fence, the exit watcher, a failed boot, a start's network setup, a
reset) passes through the lock once, after the session ended and holding no
other lock. An `ApplyEnvironment` still running ends quickly, because its
guest call ends with the session, and it opens the ingress only after
checking, under the lock, that its session is still the VM's live one: a late
open can never reach the next boot. The barrier waits for at most one ruleset,
never for the guest and never for the operation gate a snapshot holds.

### Logins before a sandbox is shared

A sandbox can hold logins of the account that created it. A node whose `Info`
reports `logins` has two calls for that; the guest agent does the work.

**`RemoveSSHKeys`** takes keys out of `~/.ssh/authorized_keys` by fingerprint. A
line that can't be read as a key stays. A `~/.ssh` or `authorized_keys` that is a
symlink is `INVALID_ARGUMENT` and nothing changes. After any error of this call
take the key as still there. SSH sessions that are already open go on.

**`ApplyEnvironment` with `wipe_creator_logins`** removes the logins listed in
`node.proto`, and the variables the node keeps from `CreateVM` and `StartVM`,
before it opens the ingress. If something on the list can't be removed or
rewritten, the call fails and the ingress stays held. A guest agent from before
v7 does not know the wipe; the call is then `UNIMPLEMENTED` although the revision
is in force. **Stop such a VM and do not repeat the call:** the same revision
again is answered with its first result, without a wipe, and opens the ingress.

**Deploy the node and image v7 together.** The node can tell that a guest agent
wiped, but not which list of files that agent knows.

The list has the login files of AI and dev tools in their default places. OpenCode
keeps its logins in the database that also holds its sessions, so
`~/.local/share/opencode/opencode.db` goes whole and the sessions with it.

The git configuration of repositories loses its logins too:

- **Always:** of every repository directly under `/home/user`, bare ones
  included, with its worktrees and submodules. Every repository of an environment
  is one of these. A symlink directly under `/home/user` is not followed.
- **Best effort:** of repositories deeper than that. The agent looks for them
  nearest first, for at most 100,000 directory entries, 5 seconds and 16 levels,
  without following symlinks or entering other mounts. A bound that is hit does
  not fail the call; one line of the guest agent's log names it, without a path
  (`not every deeper directory was searched for repositories`). A configuration
  that is found and can't be rewritten does fail it.

**Not covered**, so a login there stays: files that a git configuration names
with `include.path`, proxy URLs with a login, HTTP headers other than
`Authorization`, other hard links to a rewritten file, `.gitmodules`, tool logins
that a variable such as `CODEX_HOME` or `XDG_DATA_HOME` moved to another place,
keys written into a tool's settings, and every other file that is not on the
list.

### Closing the SSH ingress

A node whose `Info` reports `ssh_ingress` can close a running VM's SSH ingress
and open it again with `SetSSHIngress`. The setting belongs to the VM on that
node (`VM.ssh_ingress_closed`). It is kept across stop, start, reset, suspend and
node restarts until a `SetSSHIngress` opens it. `DeleteVM` ends it, so a VM
created again from the same sandbox, on this node or another (a recovery, a
fork), starts open. The hold is a separate thing: `open_ingress` ends a hold
and leaves a closed ingress closed.

While closed:

- A new connection to the forwarded port is refused with a TCP reset.
- Every packet of a connection made before is reset too, in either direction.
  An SSH session that was open ends at the next packet it sends or receives.
- A connection that sends nothing while closed is reset when it next sends,
  after an open too. It never reaches the VM again.
- `Exec`, files, `OpenPort`, published and raw ports, and `AddSSHKey` work as
  before.

How the node does it:

- **Ruleset.** A closed sandbox keeps its DNAT. Its forward and reply accepts
  become two `reject with tcp reset` rules. They match the flow by its original
  destination (the ingress address and port), so they also catch connections
  opened before the close.
- **Opening.** The open first deletes the port's conntrack entries over
  ctnetlink, while the closed rules still reset each of their packets. Then it
  renders the open ruleset. A packet of an old connection then arrives without
  a conntrack entry. A rule placed before the SSH accepts resets every new SSH
  ingress flow that does not start with a SYN.
- **State.** The VM's manifest (`sshIngressClosed` in `vm.json`) is the
  master copy. The network allocation's `ingressClosed` follows it. A close
  writes the manifest first and then the allocation and ruleset. An open
  changes the allocation and ruleset first and writes the manifest last. If
  that last write fails, the ruleset is closed again.
- **Restarts.** Before its first ruleset, a restarting node closes every
  allocation whose manifest says closed. It also closes the manifest of every
  allocation that is closed. A crash at any point therefore comes back closed,
  never open under a closed record.
- **Concurrency.** The call holds the VM's environment lock, which a start's
  network setup, a stop and a delete pass as a barrier. So none of them runs
  between its record and its ruleset.
- **Limit.** The open deletes conntrack entries while it holds the network
  manager's lock, so on a host with a large conntrack table the other VMs'
  network calls wait for that dump.

The call takes READY, STOPPED and FAILED VMs. A BOOTING or STOPPING VM gets
`FAILED_PRECONDITION`; repeat the call once the boot or stop has ended. A
repeated call is harmless and redoes its part. When it returns OK the state is
in force. After any other result the state is unknown: repeat the call.

**Fallback on an older node.** A node without `ssh_ingress` answers
`UNIMPLEMENTED` and cannot close a running VM's ingress. The control plane
then has two choices: leave the ingress open and drop the sandbox's keys
(`RemoveSSHKeys`, which ends no open session), or stop the VM, which ends every
session. Upgrading the node is the real fix. An upgraded node knows nothing
of a close it never received, so its VMs are open: the control plane sends
`SetSSHIngress` for them before it starts one or opens its ingress.

## Warm pool and machine id

`Info.assign` is true. Two things hang on it: pool VMs and the machine id.

**Pool VMs.** `CreateVM` with `pool` boots an ordinary VM from the base image
with no hostname (a hostname with `pool` is `INVALID_ARGUMENT`) and with its
SSH ingress held, whatever `hold_ingress` says: no one's code runs in it and
it holds no secret. `VM.pool` is true in every view of it (`CreateVM`, `GetVM`,
`ListVMs`, `StartVM`, `StopVM`) until `AssignVM`, across stop, start and node
restarts. A `StartVM` of a stopped pool VM holds the ingress whatever its
`hold_ingress` says, and with a hostname it is `INVALID_ARGUMENT` before
anything changes. The flag is `pool` in `vm.json`, and a `vm.json` written before
Phase 5 reads as a plain VM. An existing VM ignores `pool`.

`AssignVM` gives a pool VM the hostname of the sandbox that takes it. The VM
must be READY; the guest agent's `SetHostname` runs before the call returns,
and only after it succeeded `vm.json` gets the hostname, `pool` false and
`assigned` true, in one write. A crash in between leaves a pool VM that can be
assigned again (`SetHostname` is idempotent). The same hostname again returns
the VM; another hostname, a VM that never was a pool VM (even one created with
that hostname) and a VM that is not READY are `FAILED_PRECONDITION`; a guest
agent without `SetHostname` makes the call `UNIMPLEMENTED` and the VM stays a
pool VM. The ingress stays held until `ApplyEnvironment` opens it. Every later
boot passes the assigned hostname on the kernel command line.

`AssignVM` takes the VM's environment lock (the lock of `ApplyEnvironment`)
for the whole call, so two assignments of one VM run one after the other: the
first wins, the second sees its result. A stop, start or delete ends the READY
session first and waits for that lock before it touches the VM's record, so
an assignment either finishes first or its guest call is cut off and nothing
is written. One edge: when the guest's `SetHostname` succeeded and the session
is then cut, the VM stays a pool VM although its `/etc/hostname` already holds
the name; a later boot from disk without `systemd.hostname=` comes up with it
until `AssignVM` runs again.

**Machine id.** `CreateVMRequest.machine_id` is 32 lowercase hex digits, not
all zeros, else `INVALID_ARGUMENT` (the error does not quote it); empty means
none. The node keeps it in `vm.json` (`machineId`) and every boot of the VM
adds `systemd.machine_id=<id>` to the kernel command line (direct, jailed, lazy
and restore launches alike), so systemd writes it to `/etc/machine-id` before
any unit starts. A VM that already exists keeps the id it has; a fork or a
restore gets the id of its own request.

## Memory snapshots

A memory snapshot is the RAM and device state of one stopped sandbox, kept on
the node that took it, encrypted, so that a later `StartVM` with `memory`
brings the guest back where it was: its processes, their memory and their open
files. It is one sandbox, one node and **one resume**: the snapshot opens only
on this node, only into the same QEMU, and only once. Everything else is the
disk boot of any `StartVM`.

A node reports `memory_snapshots` in `Info` when its budget is above 0
(`-node.memory-snapshots-max`, see [Budget and space](#budget-and-space)) and
its key pair is available (the memory helper's `keygen` worked at the start).
`Info` then also carries the key pair's public key and id, and
`memory_snapshot_bytes`. Without them `SuspendVM` and `DropMemory` answer
`UNIMPLEMENTED` and VM views leave the memory fields out (`restored_from`
unspecified). A node that lost the feature but still holds snapshot files is
described under [Restarts](#restarts-and-the-version-check).

Sections: [files and records](#files-and-records), [suspend](#suspend),
[refusal reasons](#refusal-reasons), [resume](#resume),
[restarts and the version check](#restarts-and-the-version-check),
[budget and space](#budget-and-space),
[snapshot times](#memory-snapshot-times),
[command output across a suspend](#command-output-across-a-suspend),
[the memory helper and the key pair](#memory-helper) and
[operator notes](#operator-notes).

### Files and records

A snapshot is `<data-dir>/vms/<id>/memory/<memory_id>.bbmem` (mode 0600,
directory 0700), in the format of `internal/memsnap`: a plain header, then the
RAM stream cut into 1 MiB pieces, each compressed and sealed with AES-256-GCM
under a fresh key per snapshot; every piece authenticates the header, its
index and whether it is the last, so a header changed, a piece swapped,
dropped or duplicated, or a file cut or extended, fails to open. The header
is readable without the key, so the node can refuse a snapshot before it
decrypts a byte. It holds, and the node compares each against its own records:

| Header field | Checked because |
|---|---|
| `sandbox_id`, `memory_id` | the file is the snapshot the record names, not another sandbox's or an older one |
| `disk_epoch` | the VM's disk has not booted since: the RAM describes the disk exactly as it was saved |
| `qemu_version`, `machine`, `cpu_model` | the device state loads only into the same QEMU, versioned machine type and CPU model (see [Machine type](#machine-type)) |
| `vcpus`, `memory_mib`, `disk_gib` | the VM still has the size the RAM was saved with |
| `key_id` | the key pair that sealed the snapshot's key is the node's current one |
| `format`, `created_at_unix_ms` | the node knows the format; when it was taken |

`vm.json` records the snapshot (`memory`), or why the last suspend kept none
(`memoryRefused`), and also `diskEpoch`, raised by one in the launch intent of
every guest boot, before QEMU starts, and `restoredFrom`. A VM holds at most
one snapshot: a new suspend removes the old file first. `DropMemory` and
`DeleteVM` remove it, and the erase's look counts any `.bbmem` file left whose
header names the sandbox. The key pair is elsewhere: `<data-dir>/memory/node-key`
(see [Memory helper](#memory-helper)).

### Suspend

`SuspendVM` is a stop that keeps the RAM. It holds the VM's stop for its whole
length, so a `StopVM` or another `SuspendVM` that arrives meanwhile waits for
it and returns the same STOPPED VM. Once begun it belongs to the node: the
caller's context ends nothing in it. In order:

1. Checks that keep nothing and stop the VM plainly, each with its
   [reason](#refusal-reasons): `failed`, `hydrating`, `no_key`, `no_space`.
   The last is a **reservation**: the VM's whole RAM plus 256 MiB is claimed
   against the budget and the disk before anything else (see
   [Budget and space](#budget-and-space)).
2. The **saving mark** in `vm.json`, then the guest's `PrepareSuspend` with a
   lease and `drop_caches: true`. The mark comes first, so a node that dies
   while the guest prepares still knows the suspend was in flight (see
   [Restarts](#restarts-and-the-version-check)). The agent freezes the user's
   commands and services, syncs, drops the page cache and freezes the file
   systems ([the guest side](guest-image.md#memory-snapshots-suspend-and-resume-phase-5)); the
   freed pages go back to the host through the balloon's free page reporting
   (`virtio-balloon-pci,free-page-reporting=on` in every launch), and the
   snapshot does not carry them. An error or an old agent is `guest`; a guest
   that runs its own KVM VMs is `nested_kvm`.
3. Command output: an `Exec` in flight ends LOST. A captured detached process
   has its output drained to its journal up to the freeze, and the journal is
   synced and marked `suspended`: no end, the process not LOST, because it
   lives on in the saved RAM (see [Command output](#command-output-across-a-suspend)).
4. A bounded wait (30 s at most) for QEMU's RSS to hold still, so the guest's
   freed-page reports land before the save reads the RAM. The guest kernel
   reports freed memory in passes: it waits 2 s after the free, reports a
   part of it, and runs the next pass 2 s later, so the RSS falls in steps
   with flat pauses between them. The RSS counts as still when it stays
   within 1 % for 5 s, longer than such a pause; a 2 s window could end
   inside one and save gigabytes the guest had already freed. Measured on an
   8 GiB guest (a test machine, nested KVM) after it freed about 7 GiB: the RSS went from
   8206 MiB to 1044 MiB in steps over 22 s, and the wait ended after 26 s.
   When reporting is not done after 30 s (more memory freed, or a busy host),
   the suspend does not fail: it saves at that point, and the snapshot file
   holds the pages not yet reported, so it is bigger than it needs to be.
   A suspend that follows a memory resume and the same workload comes out
   65-70 MiB bigger than the first suspend of a fresh guest (8 GiB guest:
   173 and 183 MiB first, 238 and 251 MiB after a resume, in two runs),
   whatever the wait. It does not grow further: ten suspend and resume
   rounds of one VM stayed between 122 and 148 MiB.
5. The save: QMP `stop`, the snapshot file created (`O_EXCL`, 0600), a pipe
   handed to QEMU (`getfd`), the memory helper started on the read end, the
   migration's rate limit lifted (`migrate-set-parameters` `max-bandwidth`,
   128 MiB/s by default in QEMU; the VM is paused, so nothing competes),
   `migrate` to the descriptor and `query-migrate` polled to the end. The
   `vm suspended` log line has the save's duration (`save_ms`) and rates
   (`stream_bytes_per_second` for the guest RAM, `file_bytes_per_second` for
   the file). The snapshot is committed only when the helper reports OK **and**
   the migration completed: the helper seals whatever stream it gets, so a
   QEMU that died mid-save leaves a well-formed but cut file.
6. The memory directory is synced, QEMU (paused) is quit without a guest
   shutdown, the jail and network are torn down as by `StopVM`, and the
   STOPPED record is written with `memory` set.

A failure after the guest prepared (`save_failed`, or `no_key` when the sealed
key does not open) removes the file (and `fsync`s the directory), resumes QEMU
and thaws the guest if QEMU still lives, unmarks the journals, and stops the VM
the plain way, with the saving mark cleared. The node never commits a record
whose file is not complete. The sealed key is never formatted, logged or put in
an error.

### Refusal reasons

`VM.memory_refused` says why the RAM was not kept or not used. It is set by
the latest of a suspend that kept none, a `StartVM` that booted the disk
anyway, and a snapshot the node erased by itself; `DropMemory`, `DeleteVM` and
`EraseSandbox` do not set it, and it is empty after a suspend that kept the RAM
or a memory resume.

| Value | Where | When |
|---|---|---|
| `failed` | `SuspendVM` | the VM was FAILED |
| `hydrating` | `SuspendVM` | a lazy restore's disk is not all local yet |
| `no_key` | `SuspendVM` | `key_id` is not the node's, or the sealed key does not open |
| `no_space` | `SuspendVM` | the budget or the data disk cannot hold the RAM plus the margin |
| `guest` | `SuspendVM` | the agent could not prepare, or predates `PrepareSuspend` |
| `nested_kvm` | `SuspendVM` | the guest has `/dev/kvm` open |
| `save_failed` | `SuspendVM`; a restart | the save failed; or a restart found a saving mark |
| `missing` | `StartVM` | no snapshot with that `memory_id`, or its file is gone |
| `version` | `StartVM`; a node start | the key pair, QEMU version, CPU model or machine type differs; also at a node start for every snapshot the node can no longer open |
| `resources` | `StartVM` | the vCPUs, memory or disk size differ |
| `epoch` | `StartVM` | the disk booted since the save |
| `corrupt` | `StartVM` | the header names another snapshot or is cut; the sealed key does not open; the file failed authentication (wrong key, cut or altered) |
| `load_failed` | `StartVM` | QEMU did not load the RAM, or the end of the resume could not be recorded |
| `guest` | `StartVM` | the guest did not finish `Resumed` |
| `interrupted` | a restart | a node restart cut a load |

A node may add values; the server shows an unknown one as it is.

### Resume

`StartVM` with `memory` resumes a VM from the snapshot its `SuspendVM` kept;
without `memory` it boots the disk and erases the snapshot. A snapshot is used
once: its file is gone before its first byte reaches QEMU, so no crash or
retry can run the same RAM twice. The boot worker decides once, before
anything launches. In order:

1. **Prechecks without the key.** The file is opened (`O_NOFOLLOW`) and its
   header read. Refuse, before anything runs, when the file or record is
   missing (`missing`), the header names another snapshot (`corrupt`), the key
   id, QEMU version, CPU model or machine type differs (`version`), the size
   differs (`resources`) or the disk changed since the save (`epoch`). A
   refusal erases the snapshot (file and record) and the VM boots its disk.
2. **The launch intent**, in one `vm.json` write: raise the disk epoch, mark the
   VM **loading**, drop the memory record. From here on the snapshot cannot
   load again: its record is gone and its epoch is old.
3. QEMU starts paused with `-incoming defer` (the jailer accepts that option
   only for this launch); it boots nothing.
4. **Single use**: the file is unlinked and its directory `fsync`ed before the
   first byte is loaded. The open descriptor keeps the data.
5. The helper decrypts the open file into a pipe whose read end QEMU got by
   `getfd`, and `migrate-incoming` runs on it. Both the helper's OK and the
   migration's `completed` are needed: a helper that refused the file is
   `corrupt`, anything else `load_failed`.
6. The dirty bitmap is made healthy as after any paused launch (it covers every
   write from here on), then QMP `cont`.
7. **`Resumed`** to the guest agent: the node's time, 32 random bytes for the
   guest's random generator, this boot's network and the hostname. The dial and
   the call have 30 s after `cont`, and `Resumed` is **never retried**: a lost
   answer leaves no preparation to repeat. Any error is `guest`.
8. The loading mark goes, the suspended journals are unmarked and the VM is
   READY like after any boot; the commands the snapshot kept running go on,
   their output in the same journals, from each journal's end.

The loading mark goes after `Resumed`, not right after `cont`: between the two
the guest still has its old clock and address, and only a guest that finished
`Resumed` may be adopted by a restarted node.

Any failure after step 2 kills that QEMU, tears its jail and network down as a
failed boot does, ends the snapshot's commands LOST (truncated), and **boots
the disk in the same `StartVM`** with the reason in `memory_refused`
(`corrupt`, `load_failed`, `guest`). That boot raises the epoch again. The
random seed and the guest's lease token never reach a log line or an error.

### Restarts and the version check

**Marks.** `vm.json` carries a **saving mark** from before the guest prepares
until the suspend ends, and a **loading mark** from the launch intent of a
resume until `Resumed` has finished. A restarted node that finds either never
adopts or continues that QEMU: it kills it if it still runs, removes the
snapshot file it finds, and leaves the VM STOPPED without memory, refused
`interrupted` (loading) or `save_failed` (saving). Its suspended commands end
LOST, truncated. There is no safe way to continue half a save or half a resume:
a half-written file is not a snapshot, and a half-loaded guest has the old
clock, address and hostname.

**The version check.** After recovery and before it serves, the node compares
each snapshot's recorded QEMU version, guest machine type, CPU model and key
id with its own. A snapshot that differs is erased (file, then record, one
manifest write) and its VM is STOPPED with `memory_refused: "version"`; one log
line per VM names the field that changed (`changed=` `qemu_version`, `machine`,
`cpu_model`, `key_id`), never a key. A new key pair (the key file missing or
replaced) has a new key id, so it erases every snapshot. If the node stops in
the middle (file gone, record still there) the next start finishes the erase,
and a `StartVM` meanwhile says `missing`.

When the node has memory snapshots off at a start that finds records:

- budget 0 (`-node.memory-snapshots-max 0`): every snapshot is erased, as above
  (`changed=budget_zero`);
- the helper failed but the key file is still on disk (a fault, not a lost
  key): the snapshots stay untouched. `Info` reports `memory_snapshots: false`
  but still counts their bytes in `memory_snapshot_bytes`; `DropMemory` answers
  `UNIMPLEMENTED` while it lasts; one WARN per start names the cause. A
  `StartVM` of such a VM boots its disk and erases that snapshot, as any start
  without memory; the next start with a working helper owns them again;
- the helper failed and the key file is missing (`changed=key_file_missing`):
  the pair is lost, every snapshot is erased.

### Budget and space

`-node.memory-snapshots-max` (`BBRAFT_NODE_MEMORY_SNAPSHOTS_MAX`, role variable
`bbraft_node_memory_snapshots_max`) is the disk space in **bytes** that the
memory snapshot files of all suspended sandboxes may hold under `<data>/vms`.
The default `0` turns memory snapshots off. Above 0 the node needs the helper's
privileges (see [Operator notes](#operator-notes)).

A suspend claims its space before it asks the guest to prepare: the VM's whole
RAM plus 256 MiB against both the budget (snapshot bytes held plus reservations
in flight) and the data disk (free space, net of the disk promised to VMs and
of other reservations in flight). A disk that cannot be read refuses. Two
suspends that together do not fit cannot both start; one gets `no_space`.
After the save the file's real size stays reserved until its record is
committed, then the reservation is gone (any failure gives all of it back).
Between the commit and that release the same bytes count twice, which can only
refuse early.

`Info` reports `memory_snapshot_bytes`, the recorded snapshots only, and
`disk_free_mib`, which also takes off the reservations in flight (the snapshot
files themselves are already off the disk's free space). The held bytes come
from the VMs' records, never a second counter.

### Memory snapshot times

What a memory snapshot costs against the disk boot of the same VM, by the RAM
the guest uses. `TestKVMMemoryTimes` measures it: the guest fills a tmpfs file
with random bytes, then five passes of suspend, resume (`StartVM` with the
memory until `READY`), stop and disk boot (`StartVM` without memory until
`READY`) on one VM per size. The times are the node's own, from the call to its
answer. Each cell is the median of five runs, with the lowest and the highest
in brackets; the test logs one `KVM-MEMORY-TIMES` line per size, from which
the cells are copied. Marked rough until the real host type runs (design
section 15). Measured on an 8-vCPU test machine with nested KVM, QEMU 8.2.2;
the guest's own use was 731, 2348 and 4412 MiB (its system on top of
the file).

| Used RAM | Snapshot file | Suspend | Resume | Stop | Disk boot |
|---|---|---|---|---|---|
| 0.5 GiB | 628 MiB [617-637] | 6.4 s [6.2-7.2] | 0.61 s [0.60-1.61] | 0.87 s [0.80-0.89] | 7.8 s [7.3-7.9] |
| 2 GiB | 2166 MiB [2157-2183] | 9.7 s [9.6-9.7] | 1.60 s [1.59-1.61] | 0.98 s [0.96-0.99] | 7.4 s [6.8-7.9] |
| 4 GiB | 4222 MiB [4215-4233] | 13.7 s [13.7-13.8] | 2.89 s [2.87-3.00] | 1.14 s [1.09-1.24] | 7.8 s [7.3-7.9] |

The goal for the resume is under 1 s with at most 512 MiB in use, and faster
than the disk boot above that. It is end to end, from the API call to a ready
sandbox, which the node's times above are only part of: see
[Measured resume times](memory-snapshots.md#measured-resume-times). On this
test machine with nested KVM the end-to-end resume took 1.29 s at 0.3 GiB
used, so the 1 s goal is **not** met there. The node's own resume is 0.61 s
at 0.5 GiB (one run of five took 1.6 s); at 4 GiB it takes 2.9 s against
7.8 s for the disk boot. The snapshot file is about the RAM the guest uses.

The whole stack's end-to-end test (`deploy/dev/e2e-p5.sh`) splits that
resume at 0.3 GiB used. The node's share is about 940 ms of the 1.29 s, from
the sandbox's network allocation to its open ingress:

| Step | Time |
|---|---|
| QEMU start and memory load | ~750 ms |
| the guest's `Resumed` (agent, network move) | ~160 ms |
| ingress open | ~30 ms |

That is more than the 0.61 s above, which `TestKVMMemoryTimes` measures from
`StartVM` to its answer, without the sandbox's network and ingress. Nothing
is tuned yet.

An idle warm-pool VM (2 vCPUs, 2 GiB) holds on the host, as the resident set
of its QEMU process (`TestKVMPoolIdleRAM`, `BBRAFT_TEST_POOL_IDLE`, one
`KVM-POOL-IDLE` line per sample):

| After | QEMU resident set |
|---|---|
| 1 min | 504 MiB |
| 20 min | 503 MiB |
| 1 h | 503 MiB |

It stays flat: after an hour the guest itself uses 225 MiB (`used` in its
`free`), but its QEMU process keeps about 500 MiB. Shrinking idle pool VMs (dropping the guest's page cache,
or a balloon) is later work.

`internal/node/phase5-kvm-round.sh` runs both (the `measure` and `poolidle`
stages).

### Command output across a suspend

A suspended VM is STOPPED, but the commands it held are not over: the saved RAM
holds their processes. So a detached command's journal stays **open**, marked
`suspended`, with no end and `finished` unset, for as long as its snapshot
exists:

- A node restart, even after a host reboot, keeps such a journal open while the
  VM is STOPPED and still holds the snapshot's record. A resume then follows on
  from the journal's end, with no gap and no repeat.
- Every other way the snapshot goes away ends its suspended journals LOST,
  truncated, at that moment: `DropMemory`, a `StartVM` that boots the disk
  (with or without `memory`), the version erase at a node start, a cut save
  (`save_failed`), a cut load (`interrupted`) and `DeleteVM`. The processes
  then report as lost; the bytes already in the journal stay readable.
- A journal ends once: the first end wins.
- `CollectOutput` has no end to move for a suspended journal, and what is already
  journaled stays readable through it. `GetProcess` goes to the guest, so on the
  STOPPED VM it answers `FAILED_PRECONDITION` (`sandbox <id> is STOPPED`); the
  process is RUNNING again only after a resume.

### Memory helper

A memory snapshot is encrypted with a key the server sends sealed to the
node's memory key pair. `bbraft-node` never holds that key, the node's private
key or the guest's plain RAM: a garbage-collected process copies buffers and
can't reliably wipe them, so the stream (encrypt on save, decrypt on load)
runs in a short-lived helper process that handles one stream and exits.

The helper is `bbraft-node` itself, re-executed with a private selector
(`internal/node/memhelper`), so there is no other binary to install. It has
three modes: `keygen` (make or read the key pair; it returns only the public
key and its id, which `Info` reports), `save` (QEMU's stream to the encrypted
snapshot file, then `fsync`) and `load` (the snapshot file to QEMU). The node
passes it a request (mode, ids, the sealed key) over a pipe, and the stream's
source and sink as open descriptors; the result comes back on a second pipe.
Nothing secret is on its command line, which holds only the selector and the
node's pid.

**Key file.** The private key is `<data-dir>/memory/node-key`: 32 raw bytes,
mode 0600, in a directory of mode 0700, both owned by the node's user. Only
the helper opens it, never through a symlink. `keygen` makes it when it is
missing (temporary file, `fsync`, a rename that never replaces a file,
`fsync` of the directory) and otherwise reads it. A key file with another
owner, another mode or contents that are not a key is refused and never
overwritten: the node then has no memory snapshots until an operator fixes or
removes it. Removing it makes a new pair at the next start, which erases
every memory snapshot of the node.

**What the key protects, and what it does not.** The key file is readable by
the node's own user, and the helper is the same binary run by the same user:
only the node's code keeps `bbraft-node` itself from opening the file. The
guest and the server never see the private key, and a snapshot file read off
the disk, copied out or recovered from a backup is useless without it. But an
attacker who runs code as the node's user or as root on the node, **and** has
the sealed keys (which the server relays at every `SuspendVM` and `StartVM`),
can open every snapshot. That is consistent with the rest of the trust model:
whoever is root on the node sees every guest's RAM through QEMU anyway.

**Hardening.** Before it reads the request, the helper:

- makes itself not dumpable (`PR_SET_DUMPABLE 0`) and sets `RLIMIT_CORE` to
  0, so no core file and no ptrace by the same user without
  `CAP_SYS_PTRACE`. Root with `CAP_SYS_PTRACE` can still read it: whoever is
  root on the node sees everything, as before;
- dies with the node (`PR_SET_PDEATHSIG`, also set by the node at the start),
  and exits if the node is already gone;
- locks its memory: `mlockall(MCL_CURRENT|MCL_FUTURE|MCL_ONFAULT)`, so no page
  that holds the key or guest RAM can reach swap. `MCL_ONFAULT` locks a page
  when it is first touched instead of faulting in everything mapped now: the
  Go runtime reserves large address ranges (heap arenas, allocator metadata)
  that it never touches, and locking those at once would cost far more than
  the process uses. What the helper writes into is still locked before it
  can be swapped. It raises `RLIMIT_MEMLOCK` to what it needs (about 148 MiB:
  the snapshot format's buffers at eight workers plus 64 MiB for the Go
  runtime), never lowering it, and sets its soft memory limit to the same.

Any of these failing aborts the helper with the code `harden`, before it
reads anything secret: there is no fallback and no flag to skip it.

**Empty environment.** The node starts the helper with no environment at
all: the node's environment holds object-store and node credentials, and the
helper needs none of them. It runs in its own process group, which the node
kills when the operation is canceled.

### Operator notes

With a budget above 0 the host must allow the helper to lock its memory and
must not write guest RAM to plain swap. The `bbraft_node` role does both and
refuses a budget above 0 on plain swap; see
[`infra/ansible/roles/bbraft_node/README.md`](../infra/ansible/roles/bbraft_node/README.md)
for the variables.

- **`CAP_IPC_LOCK` is required.** Without it the kernel checks
  `mlockall(MCL_CURRENT)` against the helper's whole virtual size, Go's
  reservations included (far more than it uses), and the call fails whatever
  `RLIMIT_MEMLOCK` is, or passes for one helper and fails for the next. The
  role adds it to the unit's bounding set (the node runs as root, so nothing
  becomes ambient). The node checks it once at
  start: the helper gets the capability through its exec from the bounding
  set when the node runs as root, otherwise only as an ambient capability.
  Without it the node starts without memory snapshots and logs
  `memory snapshots need CAP_IPC_LOCK ... memory snapshots are off`, so a
  node is never left to fail a save now and then.
- **`LimitMEMLOCK=160M`** (167772160 bytes) is the helper's ceiling: the larger
  of the snapshot format's writer and reader buffers at eight workers plus
  the 64 MiB runtime reserve (about 148 MiB), rounded up to the next 10 MiB.
  The helper only raises its limit up to that.
- **Not PID 1.** `bbraft-node` must not run as PID 1 of a pid namespace.
  The helper refuses a parent pid of 1: once it asks to die with its parent
  (`PR_SET_PDEATHSIG`), a parent pid of 1 is how it learns that the parent
  already died. A node that is PID 1 starts without memory snapshots and
  logs `memory key pair unavailable; memory snapshots are off` with the
  cause `bbraft-node runs as PID 1 of its pid namespace`. Under systemd this
  never happens; in a container, run an init process first (for example
  `docker run --init`) and the node as its child.
- **Swap** is the second line. The role refuses a budget above 0 on plain
  swap unless `bbraft_node_allow_plain_swap` is true.
- **Disk.** Budget the data disk for the snapshots on top of the sandboxes'
  disks: a snapshot is about the size of the guest's RAM that is in use,
  at most the VM's RAM plus a little.
- **Upgrades** of QEMU, a changed CPU model or a replaced key file erase every
  snapshot at the next start ([the version check](#restarts-and-the-version-check)):
  suspended sandboxes then boot their disk.

## The output journal

A command started with capture (`Exec` or `StartProcess`) has a journal under
`<data>/output/<sandbox>/<command>/`. The node makes `<data>/output` itself
(mode 0700, `internal/node/outjournal`), so there is nothing to prepare. A
journal holds the raw bytes of stdout and stderr, each addressed by offset from
0, and how the command ended. It never holds the command text (only its
SHA-256, to recognize a repeated start) and never appears in a log. The files
are append-only segments of up to 8 MiB with a checksum on every record.

**Collection.** The server opens `CollectOutput` and keeps it open. The node
sends every journal it holds, a chunk once 1 MiB of a stream waits or 30 s have
passed since its first waiting byte, and the server acknowledges offsets. Only
output that is already synced is sent, so after any crash the journal holds at
least what the server saw. At most 8 MiB of chunk data are unacknowledged at
once. Delivery is at least once and the server compares offsets. A journal goes
away when the server acknowledged its end, discarded it, or the sandbox was
erased; before that the node releases the segments that were acknowledged,
except the newest, which stays until a later one has taken its place.

**The two bounds.** `-node.output-journal-max` (default 4 GiB) is the space of
all journals together; `-node.output-journal-max-per-sandbox` (default 0, a
quarter of the total) is one sandbox's share. Space is counted in blocks of
4 KiB. Each journal also costs a fixed 16 KiB, counted apart and bounded at a
quarter of each bound on top of it. What happens at each:

- Output over a bound is not kept: it becomes a gap, which the server receives
  as a `gap` event and the command's end carries `truncated`. The command and
  its live stream go on; a slow or absent collector never slows a command.
- A detached process is treated better: the node stops following it while
  there is no room, because its guest log still holds the bytes, and goes on
  when acknowledgements made room. It makes a gap only if the process ends
  before there is room.
- When there are so many journals that their fixed cost reaches its ceiling,
  a new capture is refused: the call answers `UNAVAILABLE` ("did not start")
  and the node logs a warning. It works again once journals are collected.

The node refuses to start with a total of 0, above 2^60, or with a per-sandbox
share above the total or below 128 KiB. With the share at 0 the total must be
at least 512 KiB (a quarter is 128 KiB). The Ansible role checks the same
rules before it renders the unit. The journals are not part of
`-node.chunk-cache-bytes`: leave room for both and for the VM disks.

**What a host crash loses.** Output is *written* once the node has appended it:
it then survives the node process, which can be killed at any moment. It is
*synced* once it also survives the host. The node syncs a journal with output
that is not synced yet once a second (`syncEvery`), and at once when a command
ends (also after a failed write, which the syncer repairs at once). So after a host crash:

- Up to the last second of output is gone, also output a client already saw
  through the live stream. The server never received any of it (it receives
  only synced output).
- A journal made less than a second before the crash can be gone with its
  command, because `Create` syncs nothing. A command that never started is
  dropped.
- Every command that had started and not ended ends `LOST` and truncated, with
  what verifiably reached the disk: records are checksummed, so a damaged tail
  is cut at the last good record, and a segment the disk kept without an
  earlier one makes a gap, never wrong bytes.
- If a sync fails (the disk answers an error), the node does not trust what
  it wrote after the last synced position: that part becomes a gap and output
  goes on in a new segment.

The rest of the node's restarts are described next.

## Command output across restarts

Output of a captured command is written to a journal under `<data>/output`
before anything is sent to the server, and it stays there until the server
acknowledges it. What a restart does to a journal that has no end yet:

- A node restart (the process is killed or the service restarted) keeps the
  VMs running and adopts them. A detached process of an adopted, ready VM
  goes on being followed, also one whose start the node never recorded; its
  output continues without a gap or a repeat. A command started by `Exec`
  lost its stream with the node: it ends `LOST` and truncated, with the bytes
  already in the journal.
- A detached process whose VM may still be running, because the node could
  not yet prove who owns it or that it stopped, stays open until it is proven
  gone: by its watcher, by `StopVM` or by `DeleteVM`. Nothing ends it before,
  except that a detached process whose start is still not confirmed ten
  minutes after its journal was made ends `LOST` and truncated, whether its
  guest never answers or its VM's ownership stays unresolved; the process, if
  it runs after all, runs without capture.
- A detached process of a VM that is failed, stopped, quarantined or unknown
  ends `LOST` and truncated.
- After a host crash (another boot id) the journals hold what had reached the
  disk, which can be less than what the node had appended. The server never
  received more than the synced part; the commands end `LOST` and truncated,
  and the output the server already holds is a prefix of what the journal
  keeps. A command that never started is dropped. The details are under
  **What a host crash loses** above.

A journal ends once: the first end wins.

`ReadCommandOutput` answers `NOT_FOUND` only when the output is gone for good.
A journal the node could not read when it started (an I/O error, or a sandbox
directory it could not list) answers `UNAVAILABLE` instead, and so does one
whose start is not confirmed yet: the bytes may still be on the disk. The next
node start reads them again, and `EraseSandbox`, once it removed the files,
ends the answer; an unconfirmed start ends as described above.

## Processes and stats

`ListProcesses` makes one call to the guest of a READY VM; `SandboxStats`
makes one call to the guest of every READY VM, all at once, with 5 s for each.
A VM whose guest is slow, broken or too old to answer (`UNIMPLEMENTED`) is left
out and fails nothing. A caller that leaves, and the end of a VM's READY
period, end the guest calls. `ListProcesses` of an old guest passes its
`UNIMPLEMENTED` on.

The guest agent reads `/proc` itself (`internal/guest/procstat`):

- One sample reads each `/proc/<pid>/stat` once, leaves out kernel threads
  (flag `PF_KTHREAD`) and processes that end during the scan, and sorts by CPU,
  then resident memory, then pid. Only the processes the call returns get
  their command line (at most 4 bytes per wanted character are read) and owner
  looked up, so the cost follows the limit.
- CPU is the ticks since a baseline sample over the time since it, or since the
  process started if it is newer. A process is identified by pid and start
  time, so a reused pid never inherits ticks. A baseline is at least 1 s old: a
  call a few milliseconds after another uses the sample before that one. The
  state holds only processes that live. `ListProcesses` and `Stats` share it.
- One scan runs at a time and a waiting caller leaves with its context. No
  other call of the agent (`Ping`, `Exec`, `Freeze`, `Thaw`) waits for a scan,
  even when a stuck process blocks the read of its command line.
- `Stats` adds the CPU of the whole VM from `/proc/stat` (without idle, I/O
  wait and steal), memory used as `MemTotal - MemAvailable`, the root file
  system as `df` counts it, `avg60` of "some" in `/proc/pressure/io` (0, with
  one log line per agent run, on a kernel without PSI) and the 12 busiest
  processes with commands cut to 120 characters.

The node does not trust the guest. It bounds the size of the message (3 MiB for
a list, 256 KiB for a sample), the number of entries (the limit; 12), the
length of every string, sorts again, turns a CPU value that is not a number or
is negative into 0 and caps it at 100 per vCPU, and keeps `total` at or above
the entries and used at or below total. `sandbox_id`, `command_id`, `vcpus` and
`sampled_at_unix_ms` are the node's, whatever the guest says.

`command_id` names the captured command whose process group leader a process
is. The node knows it from the `Started` frame of an Exec until its RPC
returns, and for a detached process from the moment its `StartProcess` has the
pid, before the RPC returns, and then from the RUNNING record its follower
reads (about once a second) until the journal gets its end or the follower
stops. It is kept in memory, so after a node restart a detached process gets its
`command_id` back about a second after the node adopted its VM. The leader of
a group stays a zombie, and so keeps its pid, until the group is empty, so the
pid of a running command is not another process's; the time between the end of
a command and the removal of its entry is below a second and would need a full
pid wrap to matter.

The conformance suite's `Processes` group runs on KVM only (`TestKVMConformance*`
demand it): on the fake launcher the guest is the host, whose processes belong
to the test user and can number more than 500.
`TestProcessesOfTheFakeLauncherGuest` goes through the same steps there, with
the host's user name and `total` as it is.

## Detached processes and the agent's stop

All detached processes of an agent share one scan of `/proc` for the process
groups that are still alive (`internal/guest/groupwatch.go`), instead of one
scan each. It runs only while some process is watched. A group is over after
three scans in a row that found no live member and began after its watch did;
a `/proc` that cannot be read counts as alive.

When the agent stops it first thaws the guest and refuses new freezes and
detached processes (`StartProcess` answers `UNAVAILABLE` before it creates
anything), then stops the gRPC server, then closes the service's roots, so a
start that was running when the stop began finishes completely.

## Phase 1 and Phase 2 limits

- No mTLS: with `-server.tls` only the server presents a certificate, and the
  CA bundle is read only at startup.
- A lazily restored VM cannot run without the object store until it is
  hydrated, and `block-stream` does not start before the read-order window
  ends.
- A restarted node does not resume read-order recording; the order recorded
  until then is final.
- The self-fence takes no final snapshot: changes since the last snapshot stay
  only on the fenced node's disk.
- Images are installed under `-node.image-dir` by the operator (or the
  Ansible role); the node verifies but does not yet pull them.
- The guest agent is reached over vhost-vsock only; the guest holds no
  platform credentials.
- One whole disk for the data and image dirs (`-node.jail-io-device`).
