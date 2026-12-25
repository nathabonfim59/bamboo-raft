# infra

Everything done to bamboo-raft hosts is done from here, so a node can be
rebuilt or a new one added by running the same code. Nothing is changed on a
host by hand.

## Ansible

`ansible/` holds the host baseline for nodes (`site.yml`):

| Role | Does |
|---|---|
| `kvm` | persists `nested=1` for `kvm_intel`/`kvm_amd` and checks it is on |
| `swap` | [encrypts](#encrypted-swap) every swap partition in `/etc/fstab` with a random key at each boot, and gives them the same `pri=` so swap is spread over both disks |
| `bulk_disk` | partitions and formats the bulk HDD as XFS (`bbraft-bulk`) and mounts it at `/srv/bulk`; refuses any disk that holds something else |
| `garage` | **optional** (tag `never`): Garage as the local S3 object store, see [Object storage](#object-storage) |
| `kernel_reboot` | reboots when a newer kernel is installed than the one running (`kernel_reboot_allowed`) |
| `tailscale` | installs a pinned Tailscale from its signed apt repo, joins the tailnet once with a single-use auth key, and publishes the API on the tailnet (`tailscale serve`, HTTPS or HTTP: see "API access") |
| `hardening` | nftables inbound filter (tailnet, loopback, WireGuard UDP, DHCP, ICMP only), OpenSSH limited to listed users with no root login, LLMNR/mDNS off |
| `postgres` | PostgreSQL 17 on loopback for `bbraft-server` |
| `bbraft_server` | the control plane binary, credential files and a hardened unit, as `bbraft-server` |
| `bbraft_node` | QEMU, the node binary, verified guest images and a hardened unit, as `bbraft-node` |

### Setup (on your machine)

Tools come from [mise](https://mise.jdx.dev), pinned in
`ansible/mise.toml`, so the setup is the same on any distro and needs no sudo.
In the repository root:

```sh
make configure   # also installs the build tools; Ansible's collections go into ansible/.collections
```

The pinned ansible-core needs Python 3.13 or newer on this machine, not on the
hosts. mise brings one; without mise, `uv venv --python 3.13` does, also where the
distribution's Python is older.

Inside `infra/ansible`, mise puts `ansible` and `ansible-playbook` on the
`PATH` (with mise activated in your shell; otherwise prefix commands with
`mise exec --`).

### Inventory (private)

Real hosts live in `ansible/inventory/`, which is **gitignored**: addresses,
SSH key paths and disk serials never enter the repository. Start from the
template:

```sh
cd infra/ansible
cp -r inventory.example inventory   # then edit inventory/hosts.yml and host_vars/
```

Each node is reached as a sudo user with its own SSH key, both set in
`inventory/hosts.yml`.

### Run

```sh
cd infra/ansible
ansible nodes -m ping                      # reach every node
ansible-playbook site.yml --check --diff   # preview
ansible-playbook site.yml                  # apply
ansible-playbook site.yml -e kernel_reboot_allowed=false   # no reboot
ansible-playbook site.yml --limit node1 --tags swap   # one node, one role
ansible-playbook site.yml --tags all,garage          # baseline + Garage
```

Every role can run again with no change. A second run reporting `changed`
is a bug.

### Encrypted swap

Guest memory can reach the host's swap, so the `swap` role turns each swap
partition of `/etc/fstab` into a dm-crypt device with a new random key at each
boot. The key is never stored: after a power-off nobody can read the old
pages, and the host cannot hibernate.

```sh
ansible-playbook site.yml --limit node1 --tags swap --check   # what it would do, and every refusal
ansible-playbook site.yml --limit node1 --tags swap
```

- **A host where VMs run is left as it is**, and the run says so. Convert it
  when it is empty, or with `-e swap_convert_with_running_vms=true`: swapped
  pages then go back into RAM first, which can take minutes and slows the
  guests.
- **It refuses before it changes anything** when available memory doesn't hold
  everything in swap plus a reserve (`swap_reserve_mib`, by default the larger
  of 1 GiB and 10% of RAM), when a VM's swapped pages would not fit below its
  memory limit, when a device holds anything but the swap named in `fstab`, or
  when active swap is missing from `fstab`.
- **It refuses a swap file** that is not on an encrypted file system. dm-crypt
  needs a loop device for a file, and a host that runs out of memory hangs on
  that. Use a swap partition, and remove the file so that its content goes too:
  `swapoff /swapfile && shred -n 0 -z -u /swapfile`, then delete its line in
  `fstab`. With `-e swap_encrypt=false` the role leaves all swap plain.
- **A marker protects the partition.** systemd formats the device named in
  `crypttab` at every boot without looking at it. So the first MiB stays plain
  and holds an empty file system with the old swap's UUID, and `crypttab`
  names that. If you use the partition for something else, the marker is gone
  and nothing is formatted.
- **A missing disk doesn't stop the boot.** systemd waits 10 s for it, and the
  host runs with less swap; `swapon --show` lists what is active.
- `fstab.before-bbraft-swap` and `crypttab.before-bbraft-swap` in `/etc` are
  the old files. The first run after a reboot with the new swap removes them.
- **Back to plain swap:** `-e swap_encrypt=false`, with the same checks.

The old plain content is overwritten once with zeros, and discarded where the
disk supports it. Nobody who reads the disk the usual way finds it again.
**On an SSD that is no guarantee**: it can keep old copies in spare blocks
that no write reaches. Only the drive's own sanitize command, or destroying the
drive, removes those. Rotate secrets that were in guests while swap was plain
if the disk leaves your hands.

The role's checks run without a host
(`mise exec -- sh roles/swap/tests/run.sh`). The conversion, with reboots and
crashes, is tested on VMs (`roles/swap/tests/vm.py`, needs `/dev/kvm`).

### Adding a node

1. Add it under `nodes` in `inventory/hosts.yml` (the private copy).
2. Create `inventory/host_vars/<name>.yml` with its `kvm_module` and, if it
   has one, the bulk disk's `/dev/disk/by-id/…` path (`ls -l /dev/disk/by-id/`).
3. Preview with `--check --diff --limit <name>`, then apply.

To install Debian on a new machine and bring it onto the tailnet with no
typing beyond its name, use the [install stick](usb/README.md).

## Deploying bamboo-raft (tailnet only)

A bamboo-raft host is reachable **only over Tailscale**. Nothing listens
on its public interface: the API, node link, gateway, Postgres and Garage
stay on loopback, the API reaches clients through `tailscale serve`
(`https://<host>.<tailnet>.ts.net`, or `http://` with
`tailscale_serve_scheme: http`: see [API access](#api-access-https-or-http)),
and SSH is admitted only from the tailnet.

This section sets up one host that runs everything. To add nodes on other
hosts (the node link over an SSH tunnel or the tailnet, per-node tokens, the
object store for remote nodes), see
[docs/deploy.md](../docs/deploy.md).

### Before the first run

- **Tailnet policy** (admin console): the tags and grants in
  [Tailnet policy](#tailnet-policy) below. Turn on MagicDNS. For HTTPS also
  turn on HTTPS certificates (DNS settings); the role refuses to publish
  over HTTPS without them, because `tailscale serve --https` would otherwise
  wait forever.
- **Auth key**: tagged with the host's tags (`tag:bbraft`, plus
  `tag:bbraft-user` on a host users reach; match `tailscale_tags`),
  pre-approved, single-use, not ephemeral. Store it in a mode-600 file on
  your machine and set `tailscale_authkey_file` to its path. It is used
  once, on the host only through a root-only temporary file that is deleted
  right after.
- **Secrets** live as mode-600 files in the gitignored
  `inventory/secrets/` and are read by lookups in `host_vars`: the Postgres
  password, gateway token, node token, API key (`bmb_…`) and the 32-byte
  master key. The server stores only the node token's SHA-256. **Back up
  `master-key`**: it wraps the install data key, and without it encrypted
  data in Postgres cannot be read.
- **Artifacts** on the controller: `make build` binaries, and a guest image
  directory from `make -C images image` (needs root; built on a KVM VM).
- **Inventory**: hosts in `nodes`; the host that runs Postgres and
  `bbraft-server` also in `control`.

### Tailnet policy

The tailnet policy is the outer wall: it decides who can even open a
connection to a bamboo-raft host. Keep two audiences apart:

- **Admins** operate the hosts: OpenSSH on `tcp:22`, Ansible, debugging.
- **Users** only use bamboo-raft: the API (through `tailscale serve`) and
  `bbraft ssh` into their own sandboxes. They never need a shell on a host.

Two tags express that. A machine can carry both.

| Tag | Meaning | Who reaches it |
|---|---|---|
| `tag:bbraft` | a bamboo-raft host; talks to other bamboo-raft hosts | admins (any port), other `tag:bbraft` hosts (internal ports only) |
| `tag:bbraft-user` | a user-facing host: the API host, and nodes users `bbraft ssh` into | `group:bbraft` on the API port and the SSH ingress range only |

Users see only machines tagged `tag:bbraft-user` in their machine list. A
host tagged only `tag:bbraft` stays invisible to them. Users don't see each
other either: no grant goes from `group:bbraft` to `group:bbraft`.

```jsonc
"groups": {
  "group:bbraft": ["alice@example.com", "bob@example.com"],
},

"tagOwners": {
  "tag:bbraft":      ["autogroup:admin"],
  "tag:bbraft-user": ["autogroup:admin"],
},

"grants": [
  // Users: the API and SSH into sandboxes, nothing else.
  {
    "src": ["group:bbraft"],
    "dst": ["tag:bbraft-user"],
    "ip":  ["tcp:443", "tcp:22000-22999"],
  },
  // Admins: everything on bamboo-raft hosts.
  {
    "src": ["autogroup:admin"],
    "dst": ["tag:bbraft", "tag:bbraft-user"],
    "ip":  ["*"],
  },
  // Hosts among themselves: the node link (and Garage, see below).
  {
    "src": ["tag:bbraft"],
    "dst": ["tag:bbraft"],
    "ip":  ["tcp:7701"],
  },
],

"tests": [
  {
    "src":    "alice@example.com",
    "accept": ["tag:bbraft-user:443", "tag:bbraft-user:22000"],
    "deny":   ["tag:bbraft-user:22", "tag:bbraft-user:7701", "tag:bbraft-user:5432"],
  },
],
```

Adapt it to your install:

- **API port**: `tcp:443` with `tailscale_serve_scheme: https`, `tcp:80`
  with `http` ([API access](#api-access-https-or-http)). Change it in the
  grant and the test.
- **SSH range**: your `bbraft_node_ssh_port_range`, not the example. It only
  works if `bbraft_node_ssh_ingress_addr` is the node's tailnet address.
  Leave the range out if nobody uses `bbraft ssh`.
- **Admins**: `autogroup:admin` is every tailnet admin. Use a group of your
  own (`group:bbraft-admins`) to narrow it.
- **Hosts among themselves**: on a single host every component talks over
  loopback and this grant allows nothing; keep it for when you add nodes.
  Nodes that dial the server over the tailnet need `tcp:7701` (your
  `bbraft_server_node_listen` port), and `tcp:3900` too if they read Garage
  on the control host over the tailnet. Nodes that reach the server through
  an SSH tunnel need `tcp:22` instead. See
  [docs/deploy.md](../docs/deploy.md).
- **Tags on hosts**: set `tailscale_tags` to the host's tags, for example
  `["tag:bbraft", "tag:bbraft-user"]` on the single host of this section,
  and use an auth key allowed to set them. The role applies the tags only
  when the host first joins. To change the tags of a host already on the
  tailnet, use the admin console (Machines, Edit ACL tags), not
  `tailscale set --advertise-tags`, which replaces the whole list.

**Changing an existing policy without locking users out.** Apply it in
three saves, so users always have a working path:

1. Add the `tagOwners` entries and the new grants. Keep the old rule. Save.
2. Add `tag:bbraft-user` to the user-facing hosts (admin console).
3. Delete the old, broader rule. Save. Then use **Preview rules** on one of
   the users: only the API port and the SSH range on `tag:bbraft-user`
   hosts should show.

**What the policy does not do.** Every user can reach the whole SSH
ingress range of a node, so a user can reach the port of another user's
sandbox. What keeps them out is the sandbox itself: its sshd accepts only
public keys, and a key reaches its `authorized_keys` only through
`POST /api/v1/sandboxes/{id}/sshkey`, which finds the sandbox by the caller's
account. Likewise, every user reaches the same API; each API key acts for
one account, and sandboxes, snapshots and keys are scoped to it. Give each
person their own key, with their own `owner`: see
[Accounts and API keys](../docs/accounts.md) for the steps and the limits of
this model.

### Order

Run each step with `--check --diff` first, then apply. Use tags: a plain
`ansible-playbook site.yml` also runs the baseline, which may reboot.

```sh
ansible-playbook site.yml --tags tailscale   # 1. join the tailnet (public SSH still open)
# 2. set ansible_host to the tailnet name it printed; `ansible nodes -m ping`
ansible-playbook site.yml --tags hardening   # 3. close the public interface
ansible-playbook site.yml --tags bbraft      # 4. Postgres, bbraft-server, bbraft-node
```

**Tailscale as the primary resolver** (tag `tailscale_dns`, on by default
in a full `tailscale` run): a resolved drop-in sends every name to
Tailscale's resolver (`100.100.100.100`, `Domains=~.`), not only the
tailnet domain. Tailscale forwards public names only to the tailnet's
**global nameservers**, so add them first (admin console, DNS,
Nameservers). The role asks Tailscale's resolver for
`tailscale_dns_check_names` before changing anything and refuses if it
cannot answer; afterwards it checks those names and the host's tailnet
name again. `-e tailscale_dns_primary=false` removes the drop-in.

```sh
ansible-playbook site.yml --tags tailscale_dns
```

Step 3 refuses to run unless Ansible is already connected through a tailnet
address. It arms a `systemd-run` timer that deletes the filter again after
`hardening_firewall_rollback_seconds` (300), loads the filter, reconnects,
and only then disarms the timer. If the reconnect fails, wait for the
timer; failing that, the provider's rescue system. Never
`systemctl stop nftables`: Debian's unit flushes the whole ruleset,
tailscaled's tables included.

Database migrations need no step: every `bbraft-server` start applies the
embedded migrations under a Postgres lock. Before an upgrade that brings new
ones, try them on a copy of the database with
[`rehearse-upgrade.sh`](rehearse-upgrade.sh): see
[Upgrading the server](../docs/deploy.md#upgrading-the-server). Coming from 0.1.0,
follow the [upgrade checklist](../docs/upgrade-checklist.md).

### API access: HTTPS or HTTP

`bbraft-server` always listens on loopback; `tailscale serve` is the only way
in, and only devices on the tailnet that the ACLs allow can reach it. Nothing
is published to the internet in either mode (that would be `tailscale
funnel`, which the role never runs). `tailscale_serve_scheme` picks how the
API appears on the tailnet:

| | `https` (default) | `http` |
|---|---|---|
| URL | `https://<host>.<tailnet>.ts.net` | `http://<host>.<tailnet>.ts.net` |
| Listener | 443, tailnet certificate (Let's Encrypt) | 80, no certificate |
| Encryption in transit | TLS inside WireGuard | WireGuard (end to end between tailnet devices) |
| Tailnet setting | MagicDNS + HTTPS certificates | MagicDNS |
| Public trace | the name is in the **Certificate Transparency logs** | none |
| ACL grant | `tcp:443` | `tcp:80` |

**The Certificate Transparency trade-off.** Every certificate Let's Encrypt
issues is published, permanently, in public CT logs that anyone can search
(crt.sh, for example). A tailnet certificate is issued for
`<machine>.<tailnet>.ts.net`, so with `https` the world learns that this
machine name exists in this tailnet. Nothing becomes reachable (the name
resolves only on the tailnet), but the names themselves leak: machine names
often carry a person's or company's name, a username or a role (`bbraft`,
`ci-runner`), and a tailnet's custom DNS name may carry the organisation's
name. Every machine in the tailnet that requests a certificate shows up,
not only this one, and an entry cannot be removed later. Pick neutral
machine names before turning HTTPS certificates on, or use `http`.

**When to use `http`.** The API traffic is still encrypted between tailnet
devices, so `http` loses no confidentiality on the tailnet itself. It gives
up the certificate: clients must accept an `http://` base URL (the `bbraft`
CLI does), browsers mark the page "not secure" and refuse `Secure` cookies,
and a future web panel would need HTTPS. It is the right choice for a
tailnet that should stay out of the CT logs, or where HTTPS certificates
cannot be turned on. Set it with the matching public URL:

```yaml
tailscale_serve_scheme: http
bbraft_server_public_url: http://<host>.<tailnet>.ts.net
```

Switching the scheme on a running host is one `--tags tailscale` run: the
role publishes the new listener and turns the other one off.

**Clients behind Cloudflare WARP** (or any resolver that does not know
tailnet names) reach the API with `curl` but not with the static `bbraft`
CLI, which reads only `/etc/resolv.conf`. See
[docs/cli.md, "Tailnet names and the static binary"](../docs/cli.md#tailnet-names-and-the-static-binary).

### Security notes

- Every VM runs jailed with its own uid on a TAP (see
  [docs/node.md, Jailed QEMU](../docs/node.md#jailed-qemu)); a guest cannot
  reach the host's services, its management networks (the tailnet included)
  or another VM. Configuring `hardening_vm_bridge_interfaces` permits IPv4
  forwarding only; the input chain still drops bridge access to host
  services.
- `debian` keeps passwordless sudo; it is reachable only from the tailnet.

## Object storage

bbraft stores snapshots and images in **any S3-compatible object store**
. Pick one of the two options below. Either way, bbraft reads
its settings from these variables (on a node installed by the `garage` role
they are in `/etc/bbraft/s3.env`, mode 600, root only):

| Variable | Meaning |
|---|---|
| `BBRAFT_S3_ENDPOINT` | `http(s)://host:port`; empty means AWS S3 |
| `BBRAFT_S3_REGION` | the service's region name |
| `BBRAFT_S3_BUCKET` | one bucket per install |
| `BBRAFT_S3_PATH_STYLE` | `true` for Garage and most self-hosted services |
| `BBRAFT_S3_ACCESS_KEY_ID` | access key id |
| `BBRAFT_S3_SECRET_ACCESS_KEY` | secret key |

Credentials never go into the repository or the inventory examples, and the
guest VMs never see them.

### Option 1: Garage on the node (self-hosted, the default)

[Garage](https://garagehq.deuxfleurs.fr) runs on the node itself, with
blocks on the bulk disk and metadata on NVMe. It is enough on its own. The
role is tagged `never`, so it runs only when asked for:

```sh
ansible-playbook site.yml --tags all,garage   # baseline + Garage
ansible-playbook site.yml --tags garage       # Garage only
```

What it sets up:

- the official static Garage binary (version and SHA-256 pinned in
  `roles/garage/defaults/main.yml`), run as the `garage` user under a
  hardened systemd unit
- a one-node cluster (replication factor 1, fsync on, no compression
  because bbraft compresses its own chunks)
- RPC, S3 and admin secrets generated **on the host** under
  `/etc/garage/secrets/`
- the bucket `bbraft` and an access key `bbraft` that may read, write and own it
- `/etc/bbraft/s3.env` with the values above

Every port (S3 `3900`, RPC `3901`, admin `3903`) listens on loopback only.
Settings that may need changing per node, set in that node's
`inventory/host_vars/<name>.yml`:

| Variable | Default |
|---|---|
| `garage_data_dir` | `/srv/bulk/garage/data` (needs the `bulk_disk` role, or point it elsewhere) |
| `garage_meta_dir` | `/var/lib/garage/meta` |
| `garage_capacity` | `3T` |
| `garage_s3_bind` | `127.0.0.1:3900` |

To check it works, on the node: `sudo garage -c /etc/garage/garage.toml status`.

### Option 2: an external S3 service (R2, AWS S3, others)

Skip the `garage` tag, create a bucket and a key that may read and write it
with your provider, and give bbraft the values:

| Provider | `BBRAFT_S3_ENDPOINT` | `BBRAFT_S3_REGION` | `BBRAFT_S3_PATH_STYLE` |
|---|---|---|---|
| Cloudflare R2 | `https://<account-id>.r2.cloudflarestorage.com` | `auto` | `true` or `false` |
| AWS S3 | empty | the bucket's region, e.g. `us-east-1` | `false` |
| MinIO, Ceph RGW, others | the service URL | its region | usually `true` |

For R2, create the bucket with the location hint nearest your nodes. bbraft
uses only core S3 operations (PUT, GET with Range, HEAD, DELETE,
ListObjectsV2, multipart, presigned URLs), so any service that implements
those works. No lifecycle rules, versioning or object lock are needed.
