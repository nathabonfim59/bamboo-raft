# Install stick for nodes

A USB stick that installs Debian 13 on a new node with no typing (or, with
several nodes on one stick, one pick from a list), and brings it onto the
tailnet on first boot. From there the node is
an ordinary Ansible host ([infra/README.md](../README.md)).

The stick has two parts:

- **The installer**: the Debian 13 netinst ISO, with a preseed and a few
  scripts added to its initrd. Read only.
- **`BBRAFT-CFG`**: a writable FAT32 partition after it, which you edit on
  any computer: your SSH keys and one slot per node, each holding that
  node's single-use Tailscale auth key.

## What an install does

1. You boot the stick and pick **Install** (or Graphical install). A stick
   made with `--boot-timeout SECONDS` starts Graphical install by itself.
2. The installer picks the node's **slot**, a folder in `nodes/`: the only
   one not used yet, or the one you pick from a list when there are
   several. To name it in advance, add `bbraft.slot=<name>` to the boot
   line (press `e` at the boot menu). The machine is named after the slot;
   whatever name the network's DHCP offers is ignored.
3. Before touching any disk it checks the slot: it exists, it holds a valid
   auth key, it was not used before, `authorized_keys` holds a key, and the
   slot's `disk` (if set) exists and is not the stick. Any problem stops the
   install on a **bamboo-raft: install stopped** screen that comes back
   until you restart the machine: no disk is changed, and there is no way
   on to partitioning. Fix the stick, restart and boot it again.
4. If the slot names no `disk`, the installer asks which disk to use. The
   stick is in that list too: **don't pick it**. **The disk you pick is
   erased** and laid out as:

   | Partition | Size | Mount |
   |---|---|---|
   | EFI | 512 MiB | `/boot/efi` |
   | ext4 | 64 GiB | `/` |
   | swap | 4 GiB | plain until the [`swap` role](../README.md#encrypted-swap) has run |
   | ext4 | the rest | `/var/lib/bbraft` (node data and guest images) |

5. It installs Debian with SSH, sudo and Python, then:
   - names the machine after the slot, and installs systemd-resolved (the
     `tailscale` and `hardening` roles configure it);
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

The machine must boot in **UEFI** mode, and the installer needs the internet
(the Debian mirror and `pkgs.tailscale.com`) through a network with DHCP. On
a direct cable with no DHCP server, provide DHCP, a gateway and DNS first.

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
| `--authorized-keys FILE` | SSH public keys for `debian` (or create `authorized_keys` on the stick later: the install stops without it) |
| `--node NAME` | create the slot `nodes/NAME/` (repeat it; or create folders later) |
| `--tags LIST` | default Tailscale tags, `tag:bbraft` unless set |
| `--keymap NAME` | console keyboard layout, `us` unless set |
| `--boot-timeout SECONDS` | boot Graphical install after SECONDS without a key press. With one unused slot and a `disk` file, the install then needs no one at the console; a machine that boots the stick by mistake installs too, so use it only on a stick you keep track of |

## Fill in the stick

Plug it into any computer and open the `BBRAFT-CFG` partition:

```text
authorized_keys          SSH public keys for debian (required)
tailscale-tags           default tags for every node: tag:bbraft
debian-password-hash     optional console password (mkpasswd -m yescrypt)
nodes/
  node2/
    tailscale-authkey    one tskey-auth-... key (required)
    disk                 optional: /dev/disk/by-id/... of the target disk,
                         or auto for the only disk besides the stick
    tailscale-tags       optional: tags for this node only
```

For each node, create an auth key in the Tailscale admin console (Settings,
Keys): **single-use, pre-approved, tagged** with the node's tags, not
ephemeral, with a short expiry. Paste it into `nodes/<name>/tailscale-authkey`.

**Tags.** A node users `bbraft ssh` into needs `tag:bbraft,tag:bbraft-user`
(see [Tailnet policy](../README.md#tailnet-policy)); a node only the server
talks to keeps `tag:bbraft`. The auth key must allow the same tags.

**Disk.** Without `disk`, the installer lists the disks and you pick one.
`auto` takes the only disk besides the stick, and stops the install if
there are more. To name the disk exactly, use its `/dev/disk/by-id/` path
(the whole disk, not a `-part` one). A stopped install lists the disks it
found by id, and so does the installer's log (Alt+F4) on every run; or boot
the installer, switch to a shell (Alt+F2) and run `ls -l /dev/disk/by-id/`.

**The stick holds secrets** until each slot is used: the auth keys. Keep it
like a key. A used slot keeps only the `installed` note; an unused key can
be revoked in the admin console at any time.

To install a machine again, delete `nodes/<name>/installed` and put a new
auth key in the slot.

## Recovering a failed install

**Restart the installer** (Ctrl+Alt+Del) and boot the stick again. Don't try
to fix the installer from its shell: `debconf-set` there changes the
database but not the values the running installer already holds, and the
check before partitioning runs only once per boot. To look at the stick by
hand from the installer shell (Alt+F2), mount it as FAT:
`mount -t vfat /dev/sdX3 /mnt` (`ls -l /dev/disk/by-label/` shows which
partition is `BBRAFT-CFG`).

If an install stopped after Debian was installed (a **setup after the install
failed** screen), the slot may already be consumed; check for
`nodes/<name>/installed` and the auth key on the stick before trying again.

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
stops for good before touching the disk, and that a slot with no `disk`
asks for one. [`test/early-test.sh`](test/early-test.sh) checks the slot
rules of the check before partitioning in a second, without a VM. It needs root, `/dev/kvm` and internet on
a throwaway Debian VM:

```sh
bbraft run --push . -- sudo sh infra/usb/test/e2e.sh
```
