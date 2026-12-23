#!/bin/sh
# Installs Prime Agent into the sandbox user's home (the payload under
# ~/.local/share/prime-agent and a launcher in ~/.local/bin), checks that it
# runs and prints its version. Run by `bbraft-agents install prime`.
#
# THIS SCRIPT DOWNLOADS AND INSTALLS THE REAL Prime Agent. It is only an
# install definition: image builds copy it and never run it, and no test,
# check or e2e script calls it with the network (tests/agents_test.sh runs it
# against stand-ins for curl).
#
# THE VERSION AND THE BYTES ARE PINNED. The vendor's installer is not run (it
# is 165 KB of takeover logic, and it installs an unpinned uv and pre-warms a
# Python kernel from unpinned downloads). This script first installs the pinned
# uv of sums/uv.txt into ~/.local/bin, where the product looks for it, then
# downloads the release archive the installer would,
#   <base>/releases/v<version>/prime-agent-<version>-linux-<cpu>.tar.gz
# (cpu x64 or arm64), checks it against the sha256 in sums/prime.txt, extracts
# it to a stage, checks the payload's own --version, swaps the stage in for
# ~/.local/share/prime-agent (an old one is put back if anything after that
# fails) and writes the launcher the installer writes (without its npm-bridge
# branch). The installer's kernel pre-warm (`prime-agent --prime-agent-bootstrap`)
# is NOT run: it downloads a uv-chosen Python and unhashed PyPI packages. What
# prime-agent fetches when it runs is its own behavior (docs/guest-image.md,
# "What is not pinned"). An install is "ours" when its stamp matches the
# committed sum of the archive; one by the vendor's installer has none and is
# replaced.
PRIME_VERSION=0.10.8
PRIME_BASE_URL=https://pub-728493de92a943e2a9b2d17b4719f318.r2.dev

set -eu
here=$(cd "$(dirname "$0")" && pwd)
. "$here/lib/common.sh"

bin=$AGENTS_BIN/prime-agent

# current BIN prints the version of that prime-agent, or nothing: the first
# word of `prime-agent --version` that starts with a digit after an optional
# "v", as the agent server reads it.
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

agents_need prime curl tar sha256sum
arch=$(agents_arch) || agents_die prime "no build for $(uname -m)"
file=prime-agent-$PRIME_VERSION-linux-$arch.tar.gz

# The pinned uv first: when it fails nothing of prime is installed.
agents_install_uv prime

if [ "$(current "$bin")" = "$PRIME_VERSION" ] && agents_stamp_ok prime "$here/sums/prime.txt" "$file"; then
	echo "prime-agent $PRIME_VERSION is already installed (ours, verified)"
	exit 0
fi

echo "prime install: $file (checked against sums/prime.txt)"
# 25 MB: 300 s
agents_fetch_verified prime "$PRIME_BASE_URL/releases/v$PRIME_VERSION/$file" "$here/sums/prime.txt" "$AGENTS_TMP" "$file" 300

share=$HOME/.local/share
stage=$share/prime-agent.stage.$$
mkdir -p "$stage" "$AGENTS_BIN"
tar -xzf "$AGENTS_TMP/$file" -C "$stage" || {
	rm -rf "${stage:?}"
	agents_die prime "could not unpack $file"
}
if [ ! -x "$stage/prime-agent" ]; then
	rm -rf "${stage:?}"
	agents_die prime "$file holds no executable prime-agent"
fi
staged=$(current "$stage/prime-agent")
if [ "$staged" != "$PRIME_VERSION" ]; then
	rm -rf "${stage:?}"
	agents_die prime "the payload says '${staged:-nothing}', wanted $PRIME_VERSION"
fi
printf 'install-rust.sh channel stable\nversion %s\n' "$PRIME_VERSION" >"$stage/.prime-agent-install"

launcher=$AGENTS_TMP/prime-agent.launcher
cat >"$launcher" <<'LAUNCHER'
#!/bin/sh
# prime-agent — launcher written by install-rust.sh (bbraft-agents: pinned install).
# The session store is shared by design: $HOME/.prime/agent.
export PRIME_AGENT_CODING_AGENT_DIR="${PRIME_AGENT_CODING_AGENT_DIR:-$HOME/.prime/agent}"
# This daemon's own socket, per user.
if [ -z "${PRIME_AGENT_DAEMON_SOCKET:-}" ]; then
	PRIME_AGENT_DAEMON_SOCKET="${TMPDIR:-/tmp}/prime-agent-rust-$(id -u)/daemon.sock"
	export PRIME_AGENT_DAEMON_SOCKET
fi
exec "$(dirname "$0")/../share/prime-agent/prime-agent" "$@"
LAUNCHER

# Swap: the old payload is kept aside until the new one answers.
old=$share/prime-agent.old.$$
had_old=no
if [ -e "$share/prime-agent" ]; then
	mv "$share/prime-agent" "$old"
	had_old=yes
fi
mv "$stage" "$share/prime-agent"
install -m 0755 "$launcher" "$AGENTS_BIN/.prime-agent.new.$$"
mv -f "$AGENTS_BIN/.prime-agent.new.$$" "$bin"

version=$(current "$bin")
if [ "$version" != "$PRIME_VERSION" ]; then
	rm -rf "${share:?}/prime-agent"
	if [ "$had_old" = yes ]; then
		mv "$old" "$share/prime-agent"
	else
		rm -f "${bin:?}"
	fi
	agents_die prime "installed '${version:-nothing}', wanted $PRIME_VERSION"
fi
[ "$had_old" = no ] || rm -rf "${old:?}"
agents_stamp_write prime "$here/sums/prime.txt" "$file"
echo "prime-agent $version"
