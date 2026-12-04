#!/bin/sh
# Role-local checks for the tailscale role, on the controller: nothing is
# installed or changed. Run from infra/ansible:
#
#   mise exec -- sh roles/tailscale/tests/run.sh
set -eu

export PYTHONDONTWRITEBYTECODE=1
here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
ansible_dir=$(CDPATH= cd -- "$here/../../.." && pwd)
cd "$ansible_dir"
command -v ansible-playbook >/dev/null 2>&1 || {
	echo "ansible-playbook not found; run through: cd infra/ansible && mise exec -- sh roles/tailscale/tests/run.sh" >&2
	exit 2
}
export ANSIBLE_CONFIG="$ansible_dir/ansible.cfg"

t=$(mktemp -d "${TMPDIR:-/tmp}/bbraft-tailscale-test.XXXXXX")
trap 'rm -rf "$t"' EXIT INT TERM
mkdir "$t/bin"
for c in tailscale resolvectl; do
	printf '#!/bin/sh\necho "%s $*" >>"%s/calls"\n' "$c" "$t" >"$t/bin/$c"
done
printf '#!/bin/sh\n[ -n "${TAILSCALE_TEST_INSTALLED:-}" ] || exit 1\nprintf %%s "$TAILSCALE_TEST_INSTALLED"\n' >"$t/bin/dpkg-query"
chmod +x "$t/bin"/*
export PATH="$t/bin:$PATH"

play() { ansible-playbook -i "$here/inventory.yml" "$@"; }

echo "== syntax check =="
play "$here/dns.yml" --syntax-check
play "$here/version.yml" --syntax-check

echo "== DNS without systemd-resolved =="
nostub="tailscale_resolved_stub_path=$t/no-stub-resolv.conf"
play "$here/dns.yml" -e "$nostub" -e tailscale_dns_primary=false >"$t/out" ||
	{ cat "$t/out"; echo "FAIL: tailscale_dns_primary=false must pass without resolved"; exit 1; }
[ ! -e "$t/calls" ] || { cat "$t/calls"; echo "FAIL: DNS commands ran without resolved"; exit 1; }
grep -A1 'Skip Tailscale DNS on a host without systemd-resolved' "$t/out" | grep -q '^ok:' || { cat "$t/out"; echo "FAIL: no skip message"; exit 1; }
echo "ok: tailscale_dns_primary=false leaves a host without resolved alone"

if play "$here/dns.yml" -e "$nostub" -e tailscale_dns_primary=true >"$t/out"; then
	cat "$t/out"; echo "FAIL: tailscale_dns_primary=true must stop without resolved"; exit 1
fi
grep -q 'tailscale_dns_primary' "$t/out" || { cat "$t/out"; echo "FAIL: the stop does not name the setting"; exit 1; }
[ ! -e "$t/calls" ] || { cat "$t/calls"; echo "FAIL: DNS commands ran without resolved"; exit 1; }
echo "ok: tailscale_dns_primary=true stops without resolved, before any change"

echo "== version pin is a minimum =="
for c in ":false:not installed" "1.104.5:false:the pin" "1.104.3:false:older" "1.104.7:true:newer patch" "1.106.0:true:newer minor"; do
	inst=${c%%:*} rest=${c#*:}
	want=${rest%%:*} what=${rest#*:}
	TAILSCALE_TEST_INSTALLED=$inst play "$here/version.yml" -e "want=$want" >"$t/out" ||
		{ cat "$t/out"; echo "FAIL: $what"; exit 1; }
	echo "ok: $what (${inst:-none}): keep installed = $want"
done

echo "PASS: tailscale role"
