#!/bin/sh
# End-to-end test of the install stick, for a throwaway Debian VM with
# /dev/kvm (e.g. a bamboo-raft sandbox) and internet access. Needs root.
#
#   sudo sh infra/usb/test/e2e.sh
#
# 1. Downloads the current Debian 13 netinst ISO and its SHA512SUMS.
# 2. Builds a stick image with make-stick.sh and one slot, node-test, with a
#    fake auth key and a target disk by id.
# 3. Installs a UEFI QEMU VM from it (the kernel is booted directly so the
#    test can pass hostname=; everything else is the stick's).
# 4. Checks the stick: auth key gone, installed written.
# 5. Boots the installed disk and checks SSH as debian with the test key,
#    sudo, sshd, the mounts, Tailscale pinned and held, and that the
#    first-boot unit tried to join with the slot's tags (the fake key fails).
# 6. Boots the installer again on the used slot: it must stop before
#    partitioning.
#
# E2E_ACCEL (kvm), E2E_CPU (host) and E2E_SMP (2) set the test VM; nested
# KVM that corrupts guest memory needs E2E_ACCEL=tcg E2E_CPU=max, with
# E2E_INSTALL_TIMEOUT=10800 (seconds per VM run). E2E_FROM=boot reruns
# only steps 5 and 6 on the disk and stick a previous run left in E2E_WORK.

set -eu

here=$(cd "$(dirname "$0")/.." && pwd)
w=${E2E_WORK:-/var/tmp/bbraft-usb-e2e}
from=${E2E_FROM:-}
if [ "$from" != boot ]; then rm -rf "$w"; fi
mkdir -p "$w"
cd "$w"

# Every test VM is named, so no QEMU outlives the test however it ends.
stopvms() { pkill -f -- '-name bbraft-usb-e2e' 2>/dev/null || true; }
stopvms
trap stopvms EXIT INT TERM

step() { printf '\n=== %s\n' "$*"; }
die() { echo "FAIL: $*" >&2; exit 1; }

if [ "$from" != boot ]; then
step "packages"
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq xorriso cpio dosfstools mtools fdisk qemu-system-x86 qemu-utils ovmf openssh-client curl >/dev/null

step "Debian netinst"
base=https://cdimage.debian.org/debian-cd/current/amd64/iso-cd
curl -fsSLo SHA512SUMS "$base/SHA512SUMS"
iso=$(awk '/-amd64-netinst\.iso$/ { print $2; exit }' SHA512SUMS)
[ -n "$iso" ] || die "no netinst ISO in SHA512SUMS"
curl -fsSLo "$iso" "$base/$iso"
echo "$iso"

step "stick"
ssh-keygen -q -t ed25519 -N '' -C bbraft-usb-e2e -f key
sh "$here/make-stick.sh" --iso "$iso" --sums SHA512SUMS --image stick.img --size 1G \
	--authorized-keys key.pub --node node-test
start=$(sfdisk -d stick.img | awk -F'[=,]' '/stick.img3/ { gsub(/ /, "", $2); print $2 }')
[ -n "$start" ] || { sfdisk -d stick.img; die "no third partition on the stick"; }
m="stick.img@@$((start * 512))"
printf 'tskey-auth-kE2ETEST11CNTRL-notarealkeynotarealkey\r\n' >authkey
mcopy -i "$m" authkey ::/nodes/node-test/tailscale-authkey
printf '/dev/disk/by-id/virtio-bbtarget\n' >disk
mcopy -i "$m" disk ::/nodes/node-test/disk
mdir -i "$m" ::/nodes/node-test
xorriso -osirrox on -indev stick.img -extract /install.amd/vmlinuz vmlinuz -extract /install.amd/initrd.gz initrd.gz 2>/dev/null
gzip -dc initrd.gz | cpio -it --quiet | grep -qx preseed.cfg || die "preseed.cfg is not in the stick's initrd"

cp /usr/share/OVMF/OVMF_VARS_4M.fd vars.fd
qemu-img create -q -f qcow2 target.qcow2 120G
fi
start=$(sfdisk -d stick.img | awk -F'[=,]' '/stick.img3/ { gsub(/ /, "", $2); print $2 }')
m="stick.img@@$((start * 512))"

vm() {
	t=$1
	shift
	timeout "$t" qemu-system-x86_64 -machine "q35,accel=${E2E_ACCEL:-kvm}" -cpu "${E2E_CPU:-host}" -m 2048 -smp "${E2E_SMP:-2}" -name bbraft-usb-e2e \
		-drive if=pflash,format=raw,readonly=on,file=/usr/share/OVMF/OVMF_CODE_4M.fd \
		-drive if=pflash,format=raw,file=vars.fd \
		-device qemu-xhci -drive if=none,id=stick,format=raw,file=stick.img -device usb-storage,drive=stick \
		-drive if=none,id=t,file=target.qcow2 -device virtio-blk-pci,drive=t,serial=bbtarget \
		-netdev user,id=n,hostfwd=tcp:127.0.0.1:2222-:22 -device virtio-net-pci,netdev=n \
		-display none -monitor none -no-reboot "$@"
}
installer() {
	t=$1 log=$2
	shift 2
	vm "$t" -serial "file:$log" -kernel vmlinuz -initrd initrd.gz \
		-append "hostname=node-test DEBIAN_FRONTEND=text console=ttyS0,115200n8 ---"
}

# screen LOG: the readable end of a serial log.
screen() { sed 's/\x1b\[[0-9;?]*[A-Za-z]//g' "$1" | tr -cd '[:print:]\n' | grep -av '[0-9]-* *start' | tail -n 25; }

if [ "$from" != boot ]; then
step "install (serial log: $w/install.log)"
installer "${E2E_INSTALL_TIMEOUT:-3600}" install.log &
ipid=$!
# Fail fast: the text frontend prints "Prompt:" at any question the preseed
# did not answer, and the kernel prints Oops/BUG on a crash.
while kill -0 "$ipid" 2>/dev/null; do
	if grep -aq 'Prompt:\|Press enter to continue\|Oops\|kernel BUG' install.log 2>/dev/null; then
		sleep 2
		stopvms
		wait "$ipid" 2>/dev/null || true
		screen install.log
		die "the installer stopped at a question or crashed (screen above)"
	fi
	sleep 10
done
wait "$ipid" || { screen install.log; die "installer did not finish"; }
fi

step "stick after install"
mdir -i "$m" ::/nodes/node-test
if mtype -i "$m" ::/nodes/node-test/tailscale-authkey >/dev/null 2>&1; then die "auth key still on the stick"; fi
mtype -i "$m" ::/nodes/node-test/installed | grep -q '^installed ' || die "no installed marker"

step "first boot (serial log: $w/boot.log)"
vm "${E2E_INSTALL_TIMEOUT:-3600}" -serial file:boot.log &
qpid=$!
s() { ssh -q -i key -p 2222 -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=5 debian@127.0.0.1 "$@"; }
for _ in $(seq 360); do s true 2>/dev/null && break; sleep 5; done
s true || die "no SSH as debian with the test key"
s 'hostname' | grep -qx node-test || die "hostname"
s 'sudo -n true' || die "passwordless sudo"
s 'sudo sshd -T' | grep -qx 'passwordauthentication no' || die "sshd allows passwords"
s 'sudo sshd -T' | grep -qx 'permitrootlogin no' || die "sshd allows root"
s 'findmnt -no FSTYPE,OPTIONS /var/lib/bbraft' | tee /dev/stderr | grep -q '^ext4' || die "/var/lib/bbraft not its own ext4"
s 'findmnt -no OPTIONS /var/lib/bbraft' | grep -Eq 'nodev|nosuid|noexec' && die "/var/lib/bbraft mounted nodev/nosuid/noexec"
s 'test -d /sys/firmware/efi' || die "not booted with UEFI"
want=$(sed -n 's/^tailscale_version:[[:space:]]*"\{0,1\}\([^"#[:space:]]*\).*/\1/p' "$here/../ansible/roles/tailscale/defaults/main.yml")
s "dpkg-query -W -f='\${Version}' tailscale" | grep -qx "$want" || die "tailscale is not $want"
s 'apt-mark showhold' | grep -qx tailscale || die "tailscale not held"
s 'sudo test -s /var/lib/bbraft-firstboot/tailscale-authkey' || die "auth key not on the node"
s 'sudo stat -c %a /var/lib/bbraft-firstboot/tailscale-authkey' | grep -qx 600 || die "auth key mode"
s 'sudo cat /var/lib/bbraft-firstboot/tailscale-authkey' | tr -d '\r' | grep -qx 'tskey-auth-kE2ETEST11CNTRL-notarealkeynotarealkey' || die "auth key content"
for _ in $(seq 60); do
	s 'sudo journalctl -u bbraft-firstboot --no-pager' | grep -q 'joining the tailnet with tags tag:bbraft' && break
	sleep 5
done
s 'sudo journalctl -u bbraft-firstboot --no-pager' | tail -n 20
s 'sudo journalctl -u bbraft-firstboot --no-pager' | grep -q 'joining the tailnet with tags tag:bbraft' || die "first boot did not try to join"
# The fake key fails; the unit must keep retrying (RestartSec=30s).
for _ in $(seq 60); do
	[ "$(s 'sudo journalctl -b -u bbraft-firstboot --no-pager' | grep -c 'joining the tailnet')" -ge 2 ] && break
	sleep 5
done
[ "$(s 'sudo journalctl -b -u bbraft-firstboot --no-pager' | grep -c 'joining the tailnet')" -ge 2 ] || die "first boot did not retry"
s 'sudo grep -h bbraft /var/log/installer/syslog' | tail -n 20
s 'sudo poweroff' || true
wait "$qpid" || true

step "second install on the used slot must stop"
sum=$(qemu-img info -U --output=json target.qcow2 | grep -o '"actual-size": [0-9]*')
installer "${E2E_INSTALL_TIMEOUT:-3600}" again.log &
apid=$!
for _ in $(seq 720); do grep -q 'already used' again.log 2>/dev/null && break; sleep 5; done
stopvms
wait "$apid" 2>/dev/null || true
sleep 2
grep -q 'already used' again.log || die "the installer did not refuse the used slot; tail: $(tail -c 2000 again.log)"
[ "$(qemu-img info -U --output=json target.qcow2 | grep -o '"actual-size": [0-9]*')" = "$sum" ] || die "target disk changed"

printf '\nPASS: bamboo-raft install stick end to end\n'
