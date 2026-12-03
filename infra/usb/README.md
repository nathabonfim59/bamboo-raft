# Install stick for nodes

A USB stick that installs Debian 13 on a new node with no typing beyond its
name, and brings it onto the tailnet on first boot. From there the node is
an ordinary Ansible host ([infra/README.md](../README.md)).

The stick has two parts:

- **The installer**: the Debian 13 netinst ISO, with a preseed and a few
  scripts added to its initrd. Read only.
- **`BBRAFT-CFG`**: a writable FAT32 partition after it, which you edit on
  any computer: your SSH keys and one slot per node, each holding that
  node's single-use Tailscale auth key.

## What an install does

1. You boot the stick and pick **Install** (or Graphical install).
2. The installer asks for the **hostname**. Type the node's slot name: the
   name of a folder in `nodes/`.
3. Before touching any disk it checks the slot: it exists, it holds a valid
   auth key, it was not used before, `authorized_keys` holds a key, and the
   slot's `disk` (if set) exists and is not the stick. Any problem stops the
   install with a message, and no disk is changed.
4. If the slot names no `disk`, the installer asks which disk to use. **That
   disk is erased** and laid out as:

   | Partition | Size | Mount |
   |---|---|---|
   | EFI | 512 MiB | `/boot/efi` |
   | ext4 | 64 GiB | `/` |
   | swap | 4 GiB | |
   | ext4 | the rest | `/var/lib/bbraft` (node data and guest images) |

5. It installs Debian with SSH, sudo and Python, then:
   - creates the user `debian` with your SSH keys, passwordless sudo and no
     password (unless the stick has `debian-password-hash`);
   - sets sshd to keys only and no root login;
   - installs Tailscale from its signed repository at the version pinned in
     the `tailscale` role, and holds it;
   - copies the slot's auth key to the node (`/var/lib/bbraft-firstboot`,
     root only) and adds a first-boot service;
   - **consumes the slot**: deletes the auth key from the stick and writes
     `nodes/<name>/installed`. A stick left in a machine cannot install it
     twice.
6. It reboots. On first boot the node joins the tailnet with the slot's tags,
   deletes the key and disables the service. The console login screen shows
   its tailnet name and address. If the tailnet is unreachable, the service
   keeps retrying every 30 seconds.

The machine must boot in **UEFI** mode.

## Make the stick

On a Linux machine with `xorriso`, `cpio`, `sfdisk`, `dosfstools` and
`mtools`. Get the netinst ISO and `SHA512SUMS` from
<https://www.debian.org/CD/netinst/> (amd64), then:

```sh
sudo infra/usb/make-stick.sh \
  --iso debian-13.x.y-amd64-netinst.iso --sums SHA512SUMS \
  --device /dev/sdX \
  --authorized-keys ~/.ssh/id_ed25519.pub \
  --node node2 --node node3
```

| Option | Meaning |
|---|---|
| `--device /dev/sdX` | the stick. It must be removable or USB; the script shows its model and serial and asks you to type the name before erasing it |
| `--image FILE [--size 2G]` | write an image file instead (no root needed) |
| `--authorized-keys FILE` | SSH public keys for `debian` (or add them to the stick later) |
| `--node NAME` | create the slot `nodes/NAME/` (repeat it; or create folders later) |
| `--tags LIST` | default Tailscale tags, `tag:bbraft` unless set |
| `--keymap NAME` | console keyboard layout, `us` unless set |

## Fill in the stick

Plug it into any computer and open the `BBRAFT-CFG` partition:

```text
authorized_keys          SSH public keys for debian (required)
tailscale-tags           default tags for every node: tag:bbraft
debian-password-hash     optional console password (mkpasswd -m yescrypt)
nodes/
  node2/
    tailscale-authkey    one tskey-auth-... key (required)
    disk                 optional: /dev/disk/by-id/... of the target disk
    tailscale-tags       optional: tags for this node only
```

For each node, create an auth key in the Tailscale admin console (Settings,
Keys): **single-use, pre-approved, tagged** with the node's tags, not
ephemeral, with a short expiry. Paste it into `nodes/<name>/tailscale-authkey`.

**Tags.** A node users `bbraft ssh` into needs `tag:bbraft,tag:bbraft-user`
(see [Tailnet policy](../README.md#tailnet-policy)); a node only the server
talks to keeps `tag:bbraft`. The auth key must allow the same tags.

**Disk.** Without `disk`, the installer lists the disks and you pick one. To
name it in advance, boot the installer once, switch to a shell (Alt+F2) and
run `ls -l /dev/disk/by-id/`; use the whole-disk path, not a `-part` one.

**The stick holds secrets** until each slot is used: the auth keys. Keep it
like a key. A used slot keeps only the `installed` note; an unused key can
be revoked in the admin console at any time.

To install a machine again, delete `nodes/<name>/installed` and put a new
auth key in the slot.

## After the install

The node is on the tailnet as `<name>`. Remove the stick, then follow
[Adding a node](../README.md#adding-a-node) with:

```yaml
# inventory/hosts.yml, under nodes:
node2:
  ansible_host: node2.<tailnet>.ts.net
  ansible_user: debian
  ansible_become: true
  ansible_ssh_private_key_file: ~/.ssh/id_ed25519   # the key from authorized_keys

# inventory/host_vars/node2.yml
bbraft_node_data_dir: /var/lib/bbraft/node-v1   # on the stick's data partition
bbraft_node_jail_io_device: "MAJ:MIN"           # the target disk: lsblk -dno MAJ:MIN /dev/<disk>
```

The `tailscale` role finds the node already joined and leaves it as it is.
Then add the node's token to the server
([docs/deploy.md, Adding a node](../../docs/deploy.md#adding-a-node-step-by-step)).

## Testing the stick

[`test/e2e.sh`](test/e2e.sh) builds a stick image from the current Debian
ISO, installs a UEFI QEMU VM from it with a fake auth key, boots the result
and checks SSH, sudo, sshd, the mounts, the pinned Tailscale and the
first-boot attempt, then checks that a second install on the used slot
stops before touching the disk. It needs root, `/dev/kvm` and internet on
a throwaway Debian VM:

```sh
bbraft run --push . -- sudo sh infra/usb/test/e2e.sh
```
