#!/bin/sh
# Installs the OpenAI Codex CLI into the sandbox user's home, checks that it
# runs and prints its version. Run by `bbraft-agents install codex`.
#
# THIS SCRIPT DOWNLOADS AND INSTALLS THE REAL codex. It is only an install
# definition: image builds copy it and never run it, and no test, check or e2e
# script calls it with the network (tests/agents_test.sh runs it against
# stand-ins for npm).
#
# THE VERSION AND EVERY BYTE ARE PINNED: locks/codex/ holds the package.json
# and package-lock.json of @openai/codex (0.178.0; its platform binary is an
# optional dependency, an npm alias of @openai/codex, and is in the lock with
# its integrity). The install is `npm ci --ignore-scripts`, which checks the
# sha512 integrity of every package, into
# $HOME/.local/share/bbraft-agents/codex.d/<new> (staged, checked, then linked in
# as $HOME/.local/share/bbraft-agents/codex), and links $HOME/.local/bin/codex. An
# install of that version that is not ours (it does not resolve into that
# directory, or its lock differs from the committed one) is replaced.
CODEX_VERSION=0.178.0

set -eu
here=$(cd "$(dirname "$0")" && pwd)
. "$here/lib/common.sh"

bin=$AGENTS_BIN/codex

# current prints the version of the installed codex, or nothing: the first
# word of `codex --version` that starts with a digit after an optional "v"
# ("codex-cli 0.178.0"), as the agent server reads it.
current() {
	[ -x "$1" ] || return 0
	"$1" --version 2>/dev/null | awk '
		NR == 1 {
			for (i = 1; i <= NF; i++) {
				v = $i
				sub(/^[vV]+/, "", v)
				if (v ~ /^[0-9]/) { print v; exit }
			}
		}'
}

if [ "$(current "$bin")" = "$CODEX_VERSION" ] && agents_npm_ok codex codex; then
	echo "codex $CODEX_VERSION is already installed (ours, verified)"
	exit 0
fi

# Stage, check the staged program, and only then replace what is installed.
agents_npm_stage codex codex
staged=$(current "$AGENTS_STAGED/node_modules/.bin/codex")
if [ "$staged" != "$CODEX_VERSION" ]; then
	rm -rf "${AGENTS_STAGED:?}"
	agents_die codex "the staged program says '${staged:-nothing}', wanted $CODEX_VERSION"
fi
agents_npm_commit codex codex

version=$(current "$bin")
if [ "$version" != "$CODEX_VERSION" ]; then
	agents_remove_install codex codex
	agents_die codex "installed '${version:-nothing}', wanted $CODEX_VERSION"
fi
echo "codex $version"
