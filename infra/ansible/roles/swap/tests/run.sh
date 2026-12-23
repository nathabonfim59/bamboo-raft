#!/bin/sh
# Role-local checks for the swap role, on the controller: no swap, device or
# file of it is touched. Run from infra/ansible:
#
#   mise exec -- sh roles/swap/tests/run.sh
#
# The conversion itself, with reboots, is tested on VMs: vm.py.
set -eu

export PYTHONDONTWRITEBYTECODE=1
here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
ansible_dir=$(CDPATH= cd -- "$here/../../.." && pwd)
cd "$ansible_dir"
command -v ansible-playbook >/dev/null 2>&1 || {
	echo "ansible-playbook not found; run through: cd infra/ansible && mise exec -- sh roles/swap/tests/run.sh" >&2
	exit 2
}
export ANSIBLE_CONFIG="$ansible_dir/ansible.cfg"

echo "== module unit tests =="
python3 "$here/test_bbraft_swap.py"

echo "== syntax check =="
ansible-playbook -i "$here/inventory.yml" "$here/role.yml" --syntax-check

echo "== the check runs before any change =="
tasks=$(ansible-playbook -i "$here/inventory.yml" "$here/role.yml" --list-tasks)
line() { printf '%s\n' "$tasks" | grep -nF -- "$1" | head -n1 | cut -d: -f1; }
check=$(line 'Check each swap entry') install=$(line "Install systemd's crypttab support") convert=$(line 'Encrypt swap')
priority=$(line 'on each swap entry')
if [ -z "$check" ] || [ -z "$install" ] || [ -z "$convert" ] || [ -z "$priority" ] ||
	[ "$check" -ge "$install" ] || [ "$install" -ge "$convert" ] || [ "$convert" -ge "$priority" ]; then
	echo "FAIL: order is check=$check install=$install convert=$convert priority=$priority" >&2
	exit 1
fi
echo "PASS: swap role"
