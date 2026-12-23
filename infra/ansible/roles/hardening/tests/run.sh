#!/bin/sh
# Role-local checks for the hardening role, on the controller, in check mode:
# nothing is changed. Run from infra/ansible:
#
#   mise exec -- sh roles/hardening/tests/run.sh
set -eu

export PYTHONDONTWRITEBYTECODE=1
here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
ansible_dir=$(CDPATH= cd -- "$here/../../.." && pwd)
cd "$ansible_dir"
command -v ansible-playbook >/dev/null 2>&1 || {
	echo "ansible-playbook not found; run through: cd infra/ansible && mise exec -- sh roles/hardening/tests/run.sh" >&2
	exit 2
}
export ANSIBLE_CONFIG="$ansible_dir/ansible.cfg"

t=$(mktemp -d "${TMPDIR:-/tmp}/bbraft-hardening-test.XXXXXX")
trap 'rm -rf "$t"' EXIT INT TERM

play() { ansible-playbook -i "$here/inventory.yml" "$@"; }

echo "== syntax check =="
play "$here/resolver.yml" --syntax-check
play "$here/forward.yml" --syntax-check

echo "== forward ports =="
HARDENING_TEST_DIR=$t play "$here/forward.yml" >"$t/out" ||
	{ cat "$t/out"; echo "FAIL: forward port rendering"; exit 1; }
echo "ok: no forward accept by default, one scoped line per port"

echo "== resolver =="
play "$here/resolver.yml" --check -e "hardening_resolved_stub_path=$t/no-stub" >"$t/out" ||
	{ cat "$t/out"; echo "FAIL: must pass without systemd-resolved"; exit 1; }
grep -q 'changed=0' "$t/out" || { cat "$t/out"; echo "FAIL: changed something without resolved"; exit 1; }
if grep -q 'RUNNING HANDLER' "$t/out"; then cat "$t/out"; echo "FAIL: restarted resolved without resolved"; exit 1; fi
echo "ok: a host without systemd-resolved is left alone"

: >"$t/stub"
# Only the drop-in's would-be change matters here, not the restart: a test
# controller may not run resolved either.
play "$here/resolver.yml" --check -e "hardening_resolved_stub_path=$t/stub" >"$t/out" || true
grep -q 'TASK \[hardening : Turn off the LLMNR and mDNS responders\]' "$t/out" ||
	{ cat "$t/out"; echo "FAIL: the drop-in task did not run with resolved"; exit 1; }
echo "ok: with systemd-resolved the drop-in is written"

echo "PASS: hardening role"
