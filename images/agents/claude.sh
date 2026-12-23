#!/bin/sh
# Installs Claude Code into the sandbox user's home, checks that it runs and
# prints its version. Run by `bbraft-agents install claude`.
#
# THIS SCRIPT DOWNLOADS AND INSTALLS THE REAL claude. It is only an install
# definition: image builds copy it and never run it, and no test, check or e2e
# script calls it with the network (tests/agents_test.sh runs it against
# stand-ins for npm). Never run it on a cloud or datacenter machine.
#
# THE VERSION AND EVERY BYTE ARE PINNED: locks/claude/ holds the package.json
# and package-lock.json of @anthropic-ai/claude-code (2.1.352, 10 packages: the
# launcher and the eight platform builds that are its optional dependencies,
# every one with its sha512 integrity, all from registry.npmjs.org). The
# lock was made from the registry's metadata only. The install is
# `npm ci --ignore-scripts` into $HOME/.local/share/bbraft-agents/claude.d/<new>
# (staged, checked, then linked in as $HOME/.local/share/bbraft-agents/claude),
# and links $HOME/.local/bin/claude. An install of that version that is not
# ours (it does not resolve into that directory, or its lock differs from the
# committed one) is replaced.
#
# THE ONE INSTALL SCRIPT: the launcher package has an install script (it puts
# the platform build in place of bin/claude.exe), which --ignore-scripts skips.
# CLAUDE_POSTINSTALL says what to do about it (a constant here, never read from
# the environment):
#   yes  run that one package's install script after npm ci, `npm rebuild` of
#        @anthropic-ai/claude-code only, on the staged copy and before the
#        check; no other package's script ever runs;
#   no   run nothing; the staged program is checked as it is, and the install
#        fails when it does not run.
CLAUDE_VERSION=2.1.352
CLAUDE_POSTINSTALL=yes

set -eu
here=$(cd "$(dirname "$0")" && pwd)
. "$here/lib/common.sh"

bin=$AGENTS_BIN/claude

# Only our own runs of claude: the vendor's update switch is off, so that
# neither the version check nor the install changes what was pinned.
DISABLE_AUTOUPDATER=1
export DISABLE_AUTOUPDATER

# current BIN prints the version of that claude, or nothing.
current() {
	[ -x "$1" ] || return 0
	"$1" --version 2>/dev/null | awk 'NR == 1 { print $1 }'
}

if [ "$(current "$bin")" = "$CLAUDE_VERSION" ] && agents_npm_ok claude claude; then
	echo "claude $CLAUDE_VERSION is already installed (ours, verified)"
	exit 0
fi

# Stage, run the one install script if wanted, check the staged program, and
# only then replace what is installed.
agents_npm_stage claude claude
if [ "$CLAUDE_POSTINSTALL" = yes ]; then
	echo "claude install: running the install script of @anthropic-ai/claude-code only (npm rebuild)"
	if ! (cd "$AGENTS_STAGED" && npm rebuild @anthropic-ai/claude-code --userconfig "$AGENTS_TMP/npmrc-user" --globalconfig "$AGENTS_TMP/npmrc-global" \
		--no-fund --no-audit --loglevel=error); then
		rm -rf "${AGENTS_STAGED:?}"
		agents_die claude "the install script of @anthropic-ai/claude-code failed; nothing was installed"
	fi
fi
staged=$(current "$AGENTS_STAGED/node_modules/.bin/claude")
if [ "$staged" != "$CLAUDE_VERSION" ]; then
	rm -rf "${AGENTS_STAGED:?}"
	agents_die claude "the staged program says '${staged:-nothing}', wanted $CLAUDE_VERSION"
fi
agents_npm_commit claude claude

version=$(current "$bin")
if [ "$version" != "$CLAUDE_VERSION" ]; then
	agents_remove_install claude claude
	agents_die claude "installed '${version:-nothing}', wanted $CLAUDE_VERSION"
fi
echo "claude $version"
