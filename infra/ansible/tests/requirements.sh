#!/bin/sh
# Every collection a role or playbook calls (namespace.collection.module) is
# in the shared requirements.yml, the one file the install docs name. No
# Ansible needed:
#
#   sh infra/ansible/tests/requirements.sh
set -eu

here=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$here"

used=$(grep -rhoE '^[[:space:]]*-?[[:space:]]*[a-z0-9_]+\.[a-z0-9_]+\.[a-z0-9_]+:' roles site.yml |
	sed -E 's/^[[:space:]]*-?[[:space:]]*//; s/\.[a-z0-9_]+:$//' | grep -v '^ansible\.builtin$' | sort -u)
listed=$(sed -n 's/^[[:space:]]*- name:[[:space:]]*\([a-z0-9_]*\.[a-z0-9_]*\).*/\1/p' requirements.yml | sort -u)
missing=$(printf '%s\n' "$used" | while read -r c; do
	[ -n "$c" ] || continue
	printf '%s\n' "$listed" | grep -qx "$c" || echo "$c"
done)
[ -z "$missing" ] || { echo "FAIL: used but not in requirements.yml: $missing"; exit 1; }
echo "ok: requirements.yml lists $(echo $used)"
echo "PASS: requirements"
