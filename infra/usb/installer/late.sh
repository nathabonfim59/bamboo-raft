#!/bin/sh
# preseed/late_command (debian-installer, busybox sh; the new system is at
# /target): SSH access for `debian`, the pinned Tailscale package, the
# first-boot service that joins the tailnet, and then the stick's slot is
# consumed: its auth key is deleted and nodes/<host>/installed written.

set -u

state=/tmp/bbraft
mnt=/tmp/bbraft-cfg-mnt

log() { logger -t bbraft "$*"; }

fail() {
	log "late: $*"
	if [ -f /bbraft/templates ] && debconf-loadtemplate bbraft /bbraft/templates 2>/dev/null; then
		# shellcheck disable=SC1091
		. /usr/share/debconf/confmodule
		db_subst bbraft/late-error MESSAGE "$*"
		db_input critical bbraft/late-error || true
		db_go || true
	fi
	exit 1
}

[ -s "$state/host" ] || fail "no node slot (early.sh did not run)"
host=$(cat "$state/host")
# shellcheck disable=SC1091
. /bbraft/tailscale.env

# --- SSH, sudo -----------------------------------------------------------
install -d -m 0700 /target/home/debian/.ssh
cp "$state/authorized_keys" /target/home/debian/.ssh/authorized_keys
chmod 0600 /target/home/debian/.ssh/authorized_keys
in-target chown -R debian:debian /home/debian/.ssh || fail "chown .ssh"

printf '%s\n' '# bamboo-raft install (infra/usb): Ansible runs as debian with sudo.' \
	'debian ALL=(ALL:ALL) NOPASSWD: ALL' >/target/etc/sudoers.d/90-bbraft-debian
chmod 0440 /target/etc/sudoers.d/90-bbraft-debian
in-target visudo -cf /etc/sudoers.d/90-bbraft-debian || fail "sudoers drop-in does not parse"

# Keys only. The hardening role later adds 05-bbraft.conf, read first.
printf '%s\n' '# bamboo-raft install (infra/usb).' \
	'PasswordAuthentication no' 'KbdInteractiveAuthentication no' 'PermitRootLogin no' \
	>/target/etc/ssh/sshd_config.d/10-bbraft-install.conf

if [ -s "$state/debian-password-hash" ]; then
	printf 'debian:%s\n' "$(cat "$state/debian-password-hash")" | chroot /target chpasswd -e ||
		fail "debian-password-hash is not a valid crypt hash"
	log "console password set for debian"
fi

# --- Tailscale, as the tailscale role installs it ------------------------
cp /bbraft/tailscale-archive-keyring.gpg /target/usr/share/keyrings/tailscale-archive-keyring.gpg
chmod 0644 /target/usr/share/keyrings/tailscale-archive-keyring.gpg
sum=$(chroot /target sha256sum /usr/share/keyrings/tailscale-archive-keyring.gpg | cut -d' ' -f1)
[ "$sum" = "$TAILSCALE_KEYRING_SHA256" ] || fail "Tailscale keyring checksum mismatch"
codename=$(. /target/etc/os-release && echo "$VERSION_CODENAME")
printf '%s\n' '# Managed by bamboo-raft infra/ansible (role tailscale).' \
	"deb [signed-by=/usr/share/keyrings/tailscale-archive-keyring.gpg] https://pkgs.tailscale.com/stable/debian $codename main" \
	>/target/etc/apt/sources.list.d/tailscale.list
chmod 0644 /target/etc/apt/sources.list.d/tailscale.list
# The netinst's cdrom: entry is still active here (the installer comments it
# out only after this script), and apt-get update fails on it.
sed -i 's/^deb cdrom:/# deb cdrom:/' /target/etc/apt/sources.list
in-target apt-get update || fail "apt-get update failed (Tailscale repository or Debian mirror unreachable?)"
in-target apt-get install -y "tailscale=$TAILSCALE_VERSION" || fail "install tailscale=$TAILSCALE_VERSION"
in-target apt-mark hold tailscale || fail "hold tailscale"

# --- First boot: join the tailnet ----------------------------------------
install -d -m 0700 /target/var/lib/bbraft-firstboot
install -m 0600 "$state/tailscale-authkey" /target/var/lib/bbraft-firstboot/tailscale-authkey
install -m 0600 "$state/tailscale-tags" /target/var/lib/bbraft-firstboot/tailscale-tags
install -d -m 0755 /target/usr/local/libexec
install -m 0755 /bbraft/firstboot.sh /target/usr/local/libexec/bbraft-firstboot
install -m 0644 /bbraft/bbraft-firstboot.service /target/etc/systemd/system/bbraft-firstboot.service
in-target systemctl enable bbraft-firstboot.service || fail "enable bbraft-firstboot.service"

# --- Consume the slot on the stick ---------------------------------------
# The key now lives only on the new system (until first boot uses and
# deletes it). Leaving the stick in cannot install a second machine.
cfgdev=$(cat "$state/cfgdev")
mkdir -p "$mnt"
mount -t vfat -o rw "$cfgdev" "$mnt" || fail "mount $cfgdev read-write to consume the slot"
rm -f "$mnt/nodes/$host/tailscale-authkey"
[ ! -e "$mnt/nodes/$host/tailscale-authkey" ] || fail "cannot delete the auth key from the stick"
printf '%s\n' "installed $(date -u +%Y-%m-%dT%H:%M:%SZ); its Tailscale key moved to the node" \
	>"$mnt/nodes/$host/installed"
sync
umount "$mnt" || fail "unmount $cfgdev"

rm -rf "$state"
log "node $host installed; it joins the tailnet on first boot"
exit 0
