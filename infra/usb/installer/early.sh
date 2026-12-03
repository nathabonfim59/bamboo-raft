#!/bin/sh
# partman/early_command (debian-installer, busybox sh): find the BBRAFT-CFG
# partition, take this machine's node slot (nodes/<hostname>/), copy what the
# install needs to /tmp/bbraft and, if the slot names a disk, preseed it as
# the target. Nothing on the stick changes here; late.sh consumes the slot.
#
# Any problem stops the install before a disk is touched.

set -u

state=/tmp/bbraft
mnt=/tmp/bbraft-cfg-mnt

log() { logger -t bbraft "$*"; }

fail() {
	log "stop: $*"
	if [ -f /bbraft/templates ] && debconf-loadtemplate bbraft /bbraft/templates 2>/dev/null; then
		# shellcheck disable=SC1091
		. /usr/share/debconf/confmodule
		db_subst bbraft/error MESSAGE "$*"
		db_input critical bbraft/error || true
		db_go || true
	fi
	umount "$mnt" 2>/dev/null
	exit 1
}

# clean FILE: the file's first line, without CR (Windows editors) or
# surrounding blanks.
clean() { head -n 1 "$1" | tr -d '\r' | sed 's/^[[:space:]]*//; s/[[:space:]]*$//'; }

# The cfg partition is FAT; the module is on the installer by now (anna has
# unpacked every udeb before partman starts).
modprobe vfat 2>/dev/null || true
mkdir -p "$mnt"

cfgdev=""
if [ -e /dev/disk/by-label/BBRAFT-CFG ]; then
	cfgdev=$(readlink -f /dev/disk/by-label/BBRAFT-CFG)
	mount -t vfat -o ro "$cfgdev" "$mnt" 2>/dev/null || cfgdev=""
	[ -n "$cfgdev" ] && [ ! -f "$mnt/.bbraft-cfg" ] && { umount "$mnt"; cfgdev=""; }
fi
if [ -z "$cfgdev" ]; then
	for dev in $(list-devices partition); do
		mount -t vfat -o ro "$dev" "$mnt" 2>/dev/null || continue
		if [ -f "$mnt/.bbraft-cfg" ]; then cfgdev=$dev; break; fi
		umount "$mnt"
	done
fi
[ -n "$cfgdev" ] || fail "No BBRAFT-CFG partition found. Plug in the stick made by infra/usb/make-stick.sh."
log "config partition: $cfgdev"

host=$(debconf-get netcfg/get_hostname)
echo "$host" | grep -Eq '^[a-z0-9]([a-z0-9-]*[a-z0-9])?$' ||
	fail "Hostname '$host' is not a plain lowercase name. Go back and enter the node's name, as in nodes/<name>/ on the stick."
slot="$mnt/nodes/$host"

[ -d "$slot" ] || fail "The stick has no slot for '$host' (nodes/$host/). Enter one of: $(ls "$mnt/nodes" 2>/dev/null | tr '\n' ' ')"
[ ! -e "$slot/installed" ] || fail "nodes/$host/installed exists: this slot was already used ($(clean "$slot/installed")). Delete that file and put a new tailscale-authkey to install again."
[ -f "$slot/tailscale-authkey" ] || fail "nodes/$host/tailscale-authkey is missing. Put a single-use, pre-approved, tagged Tailscale auth key in it."
authkey=$(clean "$slot/tailscale-authkey")
echo "$authkey" | grep -Eq '^tskey-auth-[A-Za-z0-9-]+$' ||
	fail "nodes/$host/tailscale-authkey must hold one tskey-auth-... key."

[ -f "$mnt/authorized_keys" ] || fail "authorized_keys is missing at the root of the stick."
tr -d '\r' <"$mnt/authorized_keys" | grep -E '^(ssh-|ecdsa-|sk-)' >"$state.keys" 2>/dev/null || true
mkdir -p "$state"
chmod 700 "$state"
mv "$state.keys" "$state/authorized_keys"
[ -s "$state/authorized_keys" ] || fail "authorized_keys at the root of the stick holds no SSH public key."

tags="tag:bbraft"
[ -f "$mnt/tailscale-tags" ] && tags=$(clean "$mnt/tailscale-tags")
[ -f "$slot/tailscale-tags" ] && tags=$(clean "$slot/tailscale-tags")
echo "$tags" | grep -Eq '^tag:[A-Za-z0-9-]+(,tag:[A-Za-z0-9-]+)*$' ||
	fail "tailscale-tags must be a comma-separated list like tag:bbraft,tag:bbraft-user (got '$tags')."

umask 077
printf '%s\n' "$authkey" >"$state/tailscale-authkey"
printf '%s\n' "$tags" >"$state/tailscale-tags"
printf '%s\n' "$host" >"$state/host"
printf '%s\n' "$cfgdev" >"$state/cfgdev"
if [ -f "$mnt/debian-password-hash" ]; then
	clean "$mnt/debian-password-hash" >"$state/debian-password-hash"
fi

# The stick's own disk is never a target.
cfgdisk=/dev/$(basename "$(readlink -f "/sys/class/block/$(basename "$cfgdev")/..")")

if [ -f "$slot/disk" ]; then
	want=$(clean "$slot/disk")
	disk=$(readlink -f "$want")
	[ -b "$disk" ] || fail "nodes/$host/disk names $want, which is not a disk on this machine. Use a /dev/disk/by-id/ path (see the installer shell: ls -l /dev/disk/by-id/)."
	[ "$disk" != "$cfgdisk" ] || fail "nodes/$host/disk names the install stick itself."
	debconf-set partman-auto/disk "$disk"
	log "target disk: $disk ($want)"
else
	log "no nodes/$host/disk: the installer asks for the target disk"
fi

umount "$mnt"
log "node slot $host ready (tags $tags)"
exit 0
