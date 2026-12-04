#!/bin/sh
# partman/early_command (debian-installer, busybox sh): find the BBRAFT-CFG
# partition, pick this machine's node slot (nodes/<name>/), copy what the
# install needs to /tmp/bbraft and, if the slot names a disk, preseed it as
# the target. Nothing on the stick changes here; late.sh consumes the slot
# and names the machine after it.
#
# The slot is, in order: the bbraft.slot=<name> boot parameter, the only
# unused slot on the stick, or the one picked from a list. The installer's
# hostname is not used: DHCP can fill it in with an old name.
#
# Any problem stops the install before a disk is touched, for good: the
# error screen comes back until the machine is restarted. partman runs this
# script only once per installer boot, so letting the installer go on after
# a failure would reach manual partitioning with the check never repeated.
#
# test/early-test.sh runs this script outside the installer; the BBRAFT_*
# variables below exist for it and the installer sets none of them.

set -u

root=${BBRAFT_INSTALLER_ROOT:-}
tmp=${BBRAFT_TMP:-/tmp}
state=$tmp/bbraft
mnt=$tmp/bbraft-cfg-mnt

log() { logger -t bbraft "$*"; }

debconf_ready=0
# debconf: load the stick's templates and the confmodule, once.
debconf() {
	[ "$debconf_ready" = 1 ] && return 0
	[ -f "$root/bbraft/templates" ] || return 1
	debconf-loadtemplate bbraft "$root/bbraft/templates" 2>/dev/null || return 1
	# shellcheck disable=SC1090,SC1091
	. "${BBRAFT_CONFMODULE:-/usr/share/debconf/confmodule}"
	debconf_ready=1
}

fail() {
	log "stop: $*"
	umount "$mnt" 2>/dev/null
	rm -rf "$state"
	# Also on the console, in case a frontend does not show the screen below.
	printf '\nbamboo-raft: install stopped\n%s\nRestart the machine to try again.\n' "$*" \
		>"${BBRAFT_CONSOLE:-/dev/console}" 2>/dev/null || true
	if debconf; then
		db_subst bbraft/error MESSAGE "$*"
		# Halt: the screen comes back after Continue or Go Back, so no
		# partitioning step can be reached. The sleep keeps a frontend that
		# cannot show it from spinning.
		while :; do
			db_fset bbraft/error seen false
			db_input critical bbraft/error || true
			db_go || true
			[ -n "${BBRAFT_TEST_ONCE:-}" ] && break
			sleep 1
		done
	fi
	exit 1
}

# clean FILE: the file's first line, without CR (Windows editors) or
# surrounding blanks.
clean() { head -n 1 "$1" | tr -d '\r' | sed 's/^[[:space:]]*//; s/[[:space:]]*$//'; }

validname() { echo "$1" | grep -Eq '^[a-z0-9]([a-z0-9-]*[a-z0-9])?$'; }

# A slot left by an earlier run in this installer (or a manual one) is never
# used: start empty.
rm -rf "$state"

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

# The slots on the stick, and the ones not used yet.
all="" free=""
for d in "$mnt"/nodes/*/; do
	[ -d "$d" ] || continue
	n=$(basename "$d")
	validname "$n" || continue
	all="$all $n"
	[ -e "$d/installed" ] || free="$free $n"
done
all=${all# } free=${free# }
[ -n "$all" ] || fail "The stick has no node slots. Create the folder nodes/<name>/ on BBRAFT-CFG and put the node's tailscale-authkey in it."

host=""
# shellcheck disable=SC2013 # words, not lines: /proc/cmdline is one line
for w in $(cat "${BBRAFT_CMDLINE:-/proc/cmdline}"); do
	case $w in bbraft.slot=*) host=${w#bbraft.slot=} ;; esac
done
if [ -n "$host" ]; then
	validname "$host" || fail "bbraft.slot=$host is not a plain lowercase name."
	log "slot from the boot parameter: $host"
elif [ -z "$free" ]; then
	fail "Every slot on the stick was already used ($all): each has an installed file. Delete nodes/<name>/installed and put a new tailscale-authkey to install again."
elif [ "$free" = "${free%% *}" ]; then
	host=$free
	log "slot: $host, the only unused one"
else
	debconf || fail "Cannot ask which slot to use. Boot with bbraft.slot=<name> (one of: $free)."
	db_subst bbraft/slot CHOICES "$(echo "$free" | sed 's/ /, /g')"
	while :; do
		db_fset bbraft/slot seen false
		db_input critical bbraft/slot || true
		db_go && break
	done
	db_get bbraft/slot
	host=$RET
	log "slot picked: $host"
fi
slot="$mnt/nodes/$host"

[ -d "$slot" ] || fail "The stick has no slot '$host' (nodes/$host/). Its slots: $all"
[ ! -e "$slot/installed" ] || fail "nodes/$host/installed exists: this slot was already used ($(clean "$slot/installed")). Delete that file and put a new tailscale-authkey to install again."
[ -f "$slot/tailscale-authkey" ] || fail "nodes/$host/tailscale-authkey is missing. Put a single-use, pre-approved, tagged Tailscale auth key in it."
authkey=$(clean "$slot/tailscale-authkey")
echo "$authkey" | grep -Eq '^tskey-auth-[A-Za-z0-9-]+$' ||
	fail "nodes/$host/tailscale-authkey must hold one tskey-auth-... key."

[ -f "$mnt/authorized_keys" ] || fail "authorized_keys is missing at the root of the stick."
mkdir -p "$state"
chmod 700 "$state"
tr -d '\r' <"$mnt/authorized_keys" | grep -E '^(ssh-|ecdsa-|sk-)' >"$state/authorized_keys" 2>/dev/null || true
[ -s "$state/authorized_keys" ] || fail "authorized_keys at the root of the stick holds no SSH public key. Add yours, one per line."

tags="tag:bbraft"
[ -f "$mnt/tailscale-tags" ] && tags=$(clean "$mnt/tailscale-tags")
[ -f "$slot/tailscale-tags" ] && tags=$(clean "$slot/tailscale-tags")
echo "$tags" | grep -Eq '^tag:[A-Za-z0-9-]+(,tag:[A-Za-z0-9-]+)*$' ||
	fail "tailscale-tags must be a comma-separated list like tag:bbraft,tag:bbraft-user (got '$tags')."

# The stick's own disk is never a target.
cfgdisk=/dev/$(basename "$(readlink -f "/sys/class/block/$(basename "$cfgdev")/..")")

# candidates: the whole disks besides the stick, by their /dev/disk/by-id/
# path when they have one.
candidates() {
	for dev in $(list-devices disk); do
		[ "$dev" = "$cfgdisk" ] && continue
		id=""
		for l in /dev/disk/by-id/*; do
			case $l in *-part[0-9]*) continue ;; esac
			[ "$(readlink -f "$l")" = "$dev" ] && { id=$l; break; }
		done
		echo "${id:-$dev}"
	done
}

disk=""
if [ -f "$slot/disk" ]; then
	want=$(clean "$slot/disk")
	if [ "$want" = auto ]; then
		# shellcheck disable=SC2046
		set -- $(candidates)
		[ $# -eq 1 ] || fail "nodes/$host/disk says auto, but this machine has $# disks besides the stick: ${*:-none}. Put one of them in nodes/$host/disk."
		want=$1
	fi
	disk=$(readlink -f "$want")
	[ -b "$disk" ] || fail "nodes/$host/disk names $want, which is not a disk on this machine. Disks here: $(candidates | tr '\n' ' ')"
	[ "$disk" != "$cfgdisk" ] || fail "nodes/$host/disk names the install stick itself."
	log "target disk: $disk ($want)"
else
	log "no nodes/$host/disk: the installer asks for the target disk. Disks here: $(candidates | tr '\n' ' ')"
fi

umask 077
printf '%s\n' "$authkey" >"$state/tailscale-authkey"
printf '%s\n' "$tags" >"$state/tailscale-tags"
printf '%s\n' "$cfgdev" >"$state/cfgdev"
if [ -f "$mnt/debian-password-hash" ]; then
	clean "$mnt/debian-password-hash" >"$state/debian-password-hash"
fi
umount "$mnt"

# Only a passed check answers partman's last questions. Preseeding them for
# every run loops on "No root file system is defined" when no recipe was
# applied.
debconf || fail "Cannot load the installer's templates from /bbraft/templates."
if [ -n "$disk" ]; then
	db_set partman-auto/disk "$disk"
	db_fset partman-auto/disk seen true
else
	# Skip the "Partitioning method" screen (whose Manual entry would never
	# get the recipe): guided, whole disk; only the disk is asked.
	db_set partman-auto/init_automatically_partition some_device
	db_fset partman-auto/init_automatically_partition seen true
fi
for qa in partman/choose_partition=finish partman/confirm=true partman/confirm_nooverwrite=true; do
	db_set "${qa%%=*}" "${qa#*=}"
	db_fset "${qa%%=*}" seen true
done

# Written last: late.sh installs only with a slot this run checked.
printf '%s\n' "$host" >"$state/host"
log "node slot $host ready (tags $tags)"
exit 0
