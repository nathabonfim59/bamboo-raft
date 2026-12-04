#!/bin/sh
# Make a bamboo-raft node install stick from a Debian 13 netinst ISO:
#   partition 1-2  the netinst image, with installer/ added to its initrds
#   last partition BBRAFT-CFG (FAT32, writable): SSH keys and one slot per
#                  node, nodes/<hostname>/tailscale-authkey
#
#   make-stick.sh --iso debian-13.x.y-amd64-netinst.iso --device /dev/sdX \
#       --authorized-keys ~/.ssh/id_ed25519.pub --node node2 --node node3
#   make-stick.sh --iso ... --image stick.img [--size 2G]   # a file, no root
#
# See infra/usb/README.md.

set -eu

here=$(cd "$(dirname "$0")" && pwd)
roles=$here/../ansible/roles

usage() {
	cat <<'EOF'
usage: make-stick.sh --iso FILE (--device /dev/sdX | --image FILE [--size SIZE])
                     [--sums SHA512SUMS] [--authorized-keys FILE] [--node NAME]...
                     [--tags tag:bbraft[,tag:...]] [--keymap us] [--boot-timeout SECONDS] [--yes]

  --iso FILE             Debian 13 amd64 netinst ISO
  --sums FILE            Debian's SHA512SUMS for that ISO (verified if given)
  --device DEV           write a USB stick (needs root; asks before wiping)
  --image FILE           write an image file instead (default size 2G)
  --authorized-keys FILE SSH public keys for the `debian` user
  --node NAME            create the slot nodes/NAME/ (repeatable)
  --tags LIST            default Tailscale tags for every node (tag:bbraft)
  --keymap NAME          console keyboard layout (us)
  --boot-timeout SECONDS boot the first menu entry (Graphical install) after
                         SECONDS with no key pressed (default: wait for a key)
  --yes                  do not ask before wiping --device
EOF
	exit 2
}

die() { echo "make-stick: $*" >&2; exit 1; }

iso="" sums="" device="" image="" size=2G keys="" tags="tag:bbraft" keymap=us yes=0 nodes="" timeout=""
while [ $# -gt 0 ]; do
	case $1 in
	--iso) iso=${2:?}; shift ;;
	--sums) sums=${2:?}; shift ;;
	--device) device=${2:?}; shift ;;
	--image) image=${2:?}; shift ;;
	--size) size=${2:?}; shift ;;
	--authorized-keys) keys=${2:?}; shift ;;
	--node) nodes="$nodes ${2:?}"; shift ;;
	--tags) tags=${2:?}; shift ;;
	--keymap) keymap=${2:?}; shift ;;
	--boot-timeout) timeout=${2:?}; shift ;;
	--yes) yes=1 ;;
	-h | --help) usage ;;
	*) usage ;;
	esac
	shift
done

[ -n "$iso" ] || usage
[ -f "$iso" ] || die "no ISO at $iso"
if [ -n "$device" ] && [ -n "$image" ]; then usage; fi
if [ -z "$device" ] && [ -z "$image" ]; then usage; fi
echo "$keymap" | grep -Eq '^[a-z0-9_-]+$' || die "bad --keymap $keymap"
[ -z "$timeout" ] || echo "$timeout" | grep -Eq '^[1-9][0-9]{0,3}$' || die "bad --boot-timeout $timeout: 1 to 9999 seconds"
echo "$tags" | grep -Eq '^tag:[A-Za-z0-9-]+(,tag:[A-Za-z0-9-]+)*$' || die "bad --tags $tags"
for n in $nodes; do
	echo "$n" | grep -Eq '^[a-z0-9]([a-z0-9-]*[a-z0-9])?$' || die "bad --node $n: lowercase letters, digits and dashes"
done
[ -z "$keys" ] || grep -Eq '^(ssh-|ecdsa-|sk-)' "$keys" || die "$keys holds no SSH public key"

for tool in xorriso cpio gzip sfdisk mkfs.fat mcopy mmd sha256sum sha512sum md5sum; do
	command -v "$tool" >/dev/null || die "needs $tool (packages: xorriso cpio sfdisk/util-linux dosfstools mtools)"
done

# --- Pins from the tailscale role ----------------------------------------
pin() { sed -n "s/^$1:[[:space:]]*\"\{0,1\}\([^\"#[:space:]]*\)\"\{0,1\}.*/\1/p" "$roles/tailscale/defaults/main.yml"; }
ts_version=$(pin tailscale_version)
ts_keyring_sha=$(pin tailscale_keyring_sha256)
keyring=$roles/tailscale/files/tailscale-archive-keyring.gpg
[ -n "$ts_version" ] && [ -n "$ts_keyring_sha" ] || die "cannot read the pins from roles/tailscale/defaults/main.yml"
[ "$(sha256sum "$keyring" | cut -d' ' -f1)" = "$ts_keyring_sha" ] || die "$keyring does not match tailscale_keyring_sha256"

# --- The ISO -------------------------------------------------------------
isosum=$(sha512sum "$iso" | cut -d' ' -f1)
if [ -n "$sums" ]; then
	grep -q "^$isosum  $(basename "$iso")\$" "$sums" || die "$(basename "$iso") is not in $sums with this checksum"
	echo "ISO verified against $sums"
else
	echo "warning: ISO not verified (pass --sums SHA512SUMS); sha512 $isosum" >&2
fi

work=$(mktemp -d "${TMPDIR:-/tmp}/bbraft-stick.XXXXXX")
trap 'rm -rf "$work"' EXIT INT TERM

xorriso -osirrox on -indev "$iso" \
	-extract /install.amd/initrd.gz "$work/initrd.gz" \
	-extract /install.amd/gtk/initrd.gz "$work/gtk-initrd.gz" \
	-extract /md5sum.txt "$work/md5sum.txt" \
	-extract /boot/grub/grub.cfg "$work/grub.cfg" 2>"$work/xorriso.log" ||
	{ cat "$work/xorriso.log" >&2; die "$iso does not look like a Debian amd64 netinst ISO"; }
chmod u+w "$work"/*

# Files added to the installer: preseed.cfg at the initrd root (loaded on
# its own), the rest under /bbraft.
ov=$work/overlay
mkdir -p "$ov/bbraft"
sed "s/@KEYMAP@/$keymap/" "$here/installer/preseed.cfg" >"$ov/preseed.cfg"
cp "$here/installer/early.sh" "$here/installer/late.sh" "$here/installer/firstboot.sh" \
	"$here/installer/bbraft-firstboot.service" "$here/installer/templates" "$keyring" "$ov/bbraft/"
printf 'TAILSCALE_VERSION=%s\nTAILSCALE_KEYRING_SHA256=%s\n' "$ts_version" "$ts_keyring_sha" >"$ov/bbraft/tailscale.env"

for rd in initrd.gz gtk-initrd.gz; do
	gzip -dc "$work/$rd" >"$work/initrd"
	(cd "$ov" && find . -mindepth 1 | LC_ALL=C sort | cpio -o -A -H newc -R 0:0 --quiet -F "$work/initrd")
	gzip -9n <"$work/initrd" >"$work/$rd"
	rm "$work/initrd"
done
# UEFI boots through GRUB, which reads timeout and default after the whole
# file, so appending is enough. Without --boot-timeout the menu waits.
if [ -n "$timeout" ]; then
	printf '\n# bamboo-raft install stick: boot the first entry unattended.\nset default=0\nset timeout=%s\n' "$timeout" >>"$work/grub.cfg"
fi
for f in ./install.amd/initrd.gz:initrd.gz ./install.amd/gtk/initrd.gz:gtk-initrd.gz ./boot/grub/grub.cfg:grub.cfg; do
	path=${f%%:*} file=${f#*:}
	sum=$(md5sum "$work/$file" | cut -d' ' -f1)
	awk -v p="$path" -v s="$sum" '$2 == p { $0 = s "  " p } { print }' "$work/md5sum.txt" >"$work/md5sum.new"
	mv "$work/md5sum.new" "$work/md5sum.txt"
done

xorriso -indev "$iso" -outdev "$work/stick.iso" \
	-map "$work/initrd.gz" /install.amd/initrd.gz \
	-map "$work/gtk-initrd.gz" /install.amd/gtk/initrd.gz \
	-map "$work/md5sum.txt" /md5sum.txt \
	-map "$work/grub.cfg" /boot/grub/grub.cfg \
	-boot_image any replay 2>"$work/xorriso.log" ||
	{ cat "$work/xorriso.log" >&2; die "xorriso could not write the new ISO"; }
isobytes=$(wc -c <"$work/stick.iso")

# --- The target ----------------------------------------------------------
if [ -n "$device" ]; then
	[ -b "$device" ] || die "$device is not a block device"
	[ "$(lsblk -dno TYPE "$device")" = disk ] || die "$device is not a whole disk"
	[ "$(id -u)" = 0 ] || die "writing $device needs root"
	if lsblk -no MOUNTPOINTS "$device" | grep -q .; then die "$device has mounted partitions; unmount them first"; fi
	rm=$(lsblk -dno RM "$device" | tr -d ' ') tran=$(lsblk -dno TRAN "$device" | tr -d ' ')
	[ "$rm" = 1 ] || [ "$tran" = usb ] || die "$device is not removable or USB; refusing"
	lsblk -o NAME,SIZE,MODEL,SERIAL,TRAN "$device"
	if [ "$yes" != 1 ]; then
		printf 'Everything on %s will be erased. Type the device name to continue: ' "$device"
		read -r answer
		[ "$answer" = "$device" ] || die "not confirmed"
	fi
	wipefs -aq "$device"
	dd if="$work/stick.iso" of="$device" bs=4M conv=fsync status=progress
	target=$device
else
	[ ! -e "$image" ] || die "$image exists; remove it first"
	cp "$work/stick.iso" "$image"
	truncate -s "$size" "$image"
	target=$(cd "$(dirname "$image")" && pwd)/$(basename "$image")
fi

# The ISO's partition table describes only the ISO; add BBRAFT-CFG after it,
# 1 MiB aligned, to the end of the stick.
start=$(((isobytes + 1048575) / 1048576 * 2048))
total=$(($(blockdev --getsize64 "$target" 2>/dev/null || wc -c <"$target") / 512))
[ $((total - start)) -ge $((64 * 2048)) ] || die "no room after the ISO for BBRAFT-CFG (need 64 MiB)"
echo "start=$start, type=c" | sfdisk --append --no-reread --quiet "$target"
sectors=$((total - start))
# -I: formatting by offset on the whole disk is intended; without it
# mkfs.fat refuses a device that has a partition table (an image file has
# none to check, so only a real stick hits this).
mkfs.fat -I -F 32 -n BBRAFT-CFG --offset "$start" "$target" $((sectors / 2)) >/dev/null

# --- The skeleton of BBRAFT-CFG ------------------------------------------
cfg=$work/cfg
mkdir -p "$cfg/nodes"
printf 'bamboo-raft install config, format 1\n' >"$cfg/.bbraft-cfg"
printf '%s\n' "$tags" >"$cfg/tailscale-tags"
# Without --authorized-keys the file is left out, so the installer's check
# says it is missing rather than empty.
[ -z "$keys" ] || cp "$keys" "$cfg/authorized_keys"
cat >"$cfg/README.txt" <<'EOF'
bamboo-raft node install stick: this partition (BBRAFT-CFG) is read by the
installer. Details: infra/usb/README.md in the bamboo-raft repository.

authorized_keys        SSH public keys for the `debian` user (required)
tailscale-tags         default tags for every node, e.g. tag:bbraft
debian-password-hash   optional console password: output of `mkpasswd -m yescrypt`
nodes/<name>/          one slot per machine; the machine is named <name>.
                       With one unused slot the installer takes it; with
                       several it asks (or boot with bbraft.slot=<name>)
  tailscale-authkey    required: one single-use, pre-approved, tagged auth key
                       (tskey-auth-...). The install moves it to the node and
                       deletes it here.
  disk                 optional: the target disk, /dev/disk/by-id/..., or
                       auto for the only disk besides the stick (absent:
                       the installer asks). It is erased.
  tailscale-tags       optional: tags for this node only
  installed            written by the install; delete it to reuse the slot
EOF
for n in $nodes; do mkdir -p "$cfg/nodes/$n"; done
offset=$((start * 512))
(cd "$cfg" && for d in $(find . -mindepth 1 -type d | LC_ALL=C sort); do mmd -i "$target@@$offset" "::${d#.}"; done)
(cd "$cfg" && for f in $(find . -type f | LC_ALL=C sort); do mcopy -i "$target@@$offset" "$f" "::${f#.}"; done)
sync

echo
echo "Stick ready: $target"
echo "  installer: Debian netinst + bamboo-raft preseed (Tailscale $ts_version)"
echo "  BBRAFT-CFG: $((sectors / 2048)) MiB, slots:${nodes:- none yet}"
[ -n "$keys" ] || echo "  warning: no --authorized-keys; create authorized_keys on BBRAFT-CFG with your SSH public keys, or the install stops" >&2
echo "  next: put each node's auth key in nodes/<name>/tailscale-authkey"
