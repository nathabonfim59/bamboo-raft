#!/bin/sh
# Installs the pi coding agent into the sandbox user's home, checks that it
# runs and prints its version. Run by `bbraft-agents install pi`.
#
# THIS SCRIPT DOWNLOADS AND INSTALLS THE REAL pi. It is only an install
# definition: image builds copy it and never run it, and no test, check or e2e
# script calls it with the network (tests/agents_test.sh runs it against
# stand-ins for npm).
#
# THE VERSION AND EVERY BYTE ARE PINNED: locks/pi/ holds the package.json and
# package-lock.json of @earendil-works/pi-coding-agent (1.10.0, 122 packages,
# every one with its sha512 integrity). The install is
# `npm ci --ignore-scripts` (as M0 installed it; the one install script in the
# lock, protobufjs's, is not needed), into
# $HOME/.local/share/bbraft-agents/pi.d/<new> (staged, checked, then linked in
# as $HOME/.local/share/bbraft-agents/pi), and links $HOME/.local/bin/pi. An
# install of that version that is not ours (it does not resolve into that
# directory, or its lock differs from the committed one) is replaced.
PI_VERSION=1.10.0

set -eu
here=$(cd "$(dirname "$0")" && pwd)
. "$here/lib/common.sh"

bin=$AGENTS_BIN/pi

# current prints the version of the installed pi, or nothing: the first word
# of the output of `pi --version` that starts with a digit after an optional
# "v", as the agent server reads it (a fresh home prints a warning first).
current() {
	[ -x "$1" ] || return 0
	"$1" --version 2>/dev/null | awk '
		{
			for (i = 1; i <= NF; i++) {
				v = $i
				sub(/^[vV]+/, "", v)
				if (v ~ /^[0-9]/) { print v; exit }
			}
		}'
}

if [ "$(current "$bin")" = "$PI_VERSION" ] && agents_npm_ok pi pi; then
	echo "pi $PI_VERSION is already installed (ours, verified)"
	exit 0
fi

# Stage, check the staged program, and only then replace what is installed.
agents_npm_stage pi pi
staged=$(current "$AGENTS_STAGED/node_modules/.bin/pi")
if [ "$staged" != "$PI_VERSION" ]; then
	rm -rf "${AGENTS_STAGED:?}"
	agents_die pi "the staged program says '${staged:-nothing}', wanted $PI_VERSION"
fi
agents_npm_commit pi pi

version=$(current "$bin")
if [ "$version" != "$PI_VERSION" ]; then
	agents_remove_install pi pi
	agents_die pi "installed '${version:-nothing}', wanted $PI_VERSION"
fi
echo "pi $version"
