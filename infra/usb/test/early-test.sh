#!/bin/sh
# Fast test of installer/early.sh, the check before partitioning, outside the
# installer: the installer commands it calls (mount, list-devices, debconf)
# are stubs, BBRAFT-CFG is a directory, and each case checks the slot it
# picks, the state it leaves for late.sh and the debconf answers it gives.
# No root, no VM:
#
#   sh infra/usb/test/early-test.sh          # SH=busybox\ sh to use busybox
#
# test/e2e.sh runs the real installer.

set -u

here=$(cd "$(dirname "$0")/.." && pwd)
sh=${SH:-sh}
t=$(mktemp -d "${TMPDIR:-/tmp}/bbraft-early-test.XXXXXX")
trap 'rm -rf "$t"' EXIT INT TERM

# --- Stubs ----------------------------------------------------------------
mkdir -p "$t/bin" "$t/root/bbraft"
cp "$here/installer/templates" "$t/root/bbraft/templates"
# shellcheck disable=SC2016 # the stubs expand their own arguments
stub() { printf '#!/bin/sh\n%s\n' "$2" >"$t/bin/$1"; chmod +x "$t/bin/$1"; }
stub logger 'shift 2; echo "$*" >>"$BBRAFT_TEST_DIR/syslog"'
stub modprobe 'exit 0'
stub debconf-loadtemplate 'exit 0'
# mount -t vfat -o ro DEV DIR: only /dev/fakecfg mounts, as a copy of cfg/.
stub mount '[ "$5" = /dev/fakecfg ] || exit 32; cp -a "$BBRAFT_TEST_DIR/cfg/." "$6/"'
stub umount 'find "$1" -mindepth 1 -delete 2>/dev/null; exit 0'
stub list-devices 'case $1 in partition) echo /dev/fakecfg ;; disk) echo $BBRAFT_TEST_DISKS ;; esac'
cat >"$t/confmodule" <<'CONF'
db() { echo "$*" >>"$BBRAFT_TEST_DIR/debconf"; }
db_subst() { db subst "$@"; }
db_fset() { db fset "$@"; }
db_input() { db input "$@"; }
db_go() { db go; }
db_set() { db set "$@"; }
db_get() { db get "$@"; RET=$(cat "$BBRAFT_TEST_DIR/answer"); }
CONF

fails=0
pass() { echo "ok   $case"; }
bad() { echo "FAIL $case: $*"; fails=$((fails + 1)); }

# setup: a fresh stick with authorized_keys and the given free slots.
setup() {
	rm -rf "$t/cfg" "$t/tmp" "$t/syslog" "$t/debconf" "$t/answer" "$t/console"
	mkdir -p "$t/cfg/nodes" "$t/tmp"
	: >"$t/cfg/.bbraft-cfg"
	echo 'ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIEarlyTestKeyNotReal test' >"$t/cfg/authorized_keys"
	for n in "$@"; do
		mkdir -p "$t/cfg/nodes/$n"
		printf 'tskey-auth-kTEST-notarealkey\r\n' >"$t/cfg/nodes/$n/tailscale-authkey"
	done
	: >"$t/cmdline"
}

# run: early.sh with the stubs; sets rc.
run() {
	BBRAFT_TEST_DIR=$t BBRAFT_INSTALLER_ROOT=$t/root BBRAFT_TMP=$t/tmp BBRAFT_CONSOLE=$t/console \
		BBRAFT_CONFMODULE=$t/confmodule BBRAFT_CMDLINE=$t/cmdline BBRAFT_TEST_ONCE=1 \
		BBRAFT_TEST_DISKS=${disks:-} PATH="$t/bin:$PATH" $sh "$here/installer/early.sh" >"$t/out" 2>&1
	rc=$?
}

# picked NAME: the run passed, took slot NAME and answered partman.
picked() {
	[ "$rc" = 0 ] || { bad "exit $rc: $(cat "$t/syslog" "$t/out" 2>/dev/null)"; return; }
	[ "$(cat "$t/tmp/bbraft/host" 2>/dev/null)" = "$1" ] || { bad "host is '$(cat "$t/tmp/bbraft/host" 2>/dev/null)', want $1"; return; }
	grep -qx 'tskey-auth-kTEST-notarealkey' "$t/tmp/bbraft/tailscale-authkey" || { bad "auth key not copied"; return; }
	grep -qx 'set partman/choose_partition finish' "$t/debconf" || { bad "partman/choose_partition not answered"; return; }
	grep -qx 'fset partman/choose_partition seen true' "$t/debconf" || { bad "partman/choose_partition not marked seen"; return; }
	pass
}

# stopped TEXT: the run failed with TEXT on the error screen, left no state
# and answered nothing for partman.
stopped() {
	[ "$rc" != 0 ] || { bad "passed, want a stop with '$1'"; return; }
	grep -q "stop: .*$1" "$t/syslog" || { bad "no stop with '$1': $(cat "$t/syslog")"; return; }
	grep -q 'subst bbraft/error MESSAGE' "$t/debconf" || { bad "no error screen"; return; }
	grep -qx 'fset bbraft/error seen false' "$t/debconf" || { bad "error screen not reset for the halt loop"; return; }
	grep -qx 'input critical bbraft/error' "$t/debconf" || { bad "error screen not shown"; return; }
	grep -q "$1" "$t/console" 2>/dev/null || { bad "message not on the console"; return; }
	[ ! -e "$t/tmp/bbraft" ] || { bad "state left in /tmp/bbraft: $(ls "$t/tmp/bbraft")"; return; }
	if grep -q '^set partman' "$t/debconf"; then bad "answered partman after a stop"; return; fi
	pass
}

case="one unused slot is taken without a question"
setup node2; run; picked node2
grep -q 'input critical bbraft/slot' "$t/debconf" && bad "asked for the slot"

case="a used slot is skipped when another is unused"
setup node2 node3; echo installed >"$t/cfg/nodes/node2/installed"; run; picked node3

case="several unused slots: the installer asks"
setup node2 node3; echo node3 >"$t/answer"; run; picked node3
grep -qx 'subst bbraft/slot CHOICES node2, node3' "$t/debconf" || bad "choices: $(grep CHOICES "$t/debconf")"

case="bbraft.slot= on the boot line wins"
setup node2 node3; echo 'quiet bbraft.slot=node3 ---' >"$t/cmdline"; run; picked node3
grep -q 'input critical bbraft/slot' "$t/debconf" && bad "asked for the slot"

case="bbraft.slot= naming no slot stops"
setup node2; echo 'bbraft.slot=sxgrupo' >"$t/cmdline"; run; stopped "no slot 'sxgrupo'"

case="bbraft.slot= naming a used slot stops"
setup node2; echo x >"$t/cfg/nodes/node2/installed"; echo 'bbraft.slot=node2' >"$t/cmdline"; run; stopped "already used"

case="every slot used stops"
setup node2 node3; echo x >"$t/cfg/nodes/node2/installed"; echo x >"$t/cfg/nodes/node3/installed"; run; stopped "already used"

case="no slots stops"
setup; run; stopped "no node slots"

case="stale state from an earlier run is removed by a stop"
setup; mkdir -p "$t/tmp/bbraft"; echo node9 >"$t/tmp/bbraft/host"; run; stopped "no node slots"

case="stale state from an earlier run is replaced by a pass"
setup node2; mkdir -p "$t/tmp/bbraft"; echo stale >"$t/tmp/bbraft/debian-password-hash"; run; picked node2
[ ! -e "$t/tmp/bbraft/debian-password-hash" ] || bad "stale debian-password-hash kept"

case="no BBRAFT-CFG partition stops"
setup node2; rm "$t/cfg/.bbraft-cfg"; run; stopped "No BBRAFT-CFG"

case="missing authorized_keys stops"
setup node2; rm "$t/cfg/authorized_keys"; run; stopped "authorized_keys is missing"

case="empty authorized_keys stops"
setup node2; : >"$t/cfg/authorized_keys"; run; stopped "holds no SSH public key"

case="bad auth key stops"
setup node2; echo nope >"$t/cfg/nodes/node2/tailscale-authkey"; run; stopped "must hold one tskey-auth"

case="missing auth key stops"
setup node2; rm "$t/cfg/nodes/node2/tailscale-authkey"; run; stopped "tailscale-authkey is missing"

case="bad tags stop"
setup node2; echo 'bbraft' >"$t/cfg/tailscale-tags"; run; stopped "tailscale-tags must be"

case="a disk that does not exist stops and names the disks"
setup node2; echo /dev/disk/by-id/nope >"$t/cfg/nodes/node2/disk"; disks="/dev/fakea /dev/fakeb" run; stopped "Disks here: /dev/fakea /dev/fakeb"

case="disk auto with two disks stops"
setup node2; echo auto >"$t/cfg/nodes/node2/disk"; disks="/dev/fakea /dev/fakeb" run; stopped "has 2 disks besides the stick"

case="no disk file passes and leaves the disk to the installer"
setup node2; disks="/dev/fakea" run; picked node2
grep -q '^set partman-auto/disk' "$t/debconf" && bad "preseeded a disk"
grep -qx 'set partman-auto/init_automatically_partition some_device' "$t/debconf" || bad "partitioning method not set to guided"
grep -q 'Disks here: /dev/fakea' "$t/syslog" || bad "disks not logged"

[ "$fails" = 0 ] || { echo "$fails failed"; exit 1; }
echo "PASS: early.sh"
