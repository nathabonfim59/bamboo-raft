#!/bin/sh
# bbraft-firstboot.service: join the tailnet once with the auth key the
# installer copied from the stick, then delete the key and disable this unit.
# Ansible (infra/ansible) takes over from there, over the tailnet.

set -eu

dir=/var/lib/bbraft-firstboot
key=$dir/tailscale-authkey

if [ ! -s "$key" ]; then
	echo "bbraft-firstboot: no auth key, nothing to do"
	exit 0
fi
tags=$(cat "$dir/tailscale-tags")

state=$(tailscale status --json --peers=false 2>/dev/null | sed -n 's/^[[:space:]]*"BackendState":[[:space:]]*"\([A-Za-z]*\)".*/\1/p' | head -n 1)
if [ "$state" != "Running" ]; then
	echo "bbraft-firstboot: joining the tailnet with tags $tags"
	tailscale up --auth-key="file:$key" --advertise-tags="$tags" --ssh=false --timeout=120s
fi

rm -f "$key"
name=$(tailscale status --json --peers=false | sed -n 's/^[[:space:]]*"DNSName":[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1)
addr=$(tailscale ip -4 2>/dev/null | head -n 1)
echo "bbraft-firstboot: on the tailnet as ${name%.} ($addr)"
mkdir -p /etc/issue.d
printf 'bamboo-raft node %s: tailnet %s (%s)\n\n' "$(hostname)" "${name%.}" "$addr" >/etc/issue.d/bbraft.issue
systemctl disable bbraft-firstboot.service
