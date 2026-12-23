#!/bin/sh
# Installs OpenCode into the sandbox user's home ($HOME/.opencode/bin), checks
# that it runs and prints its version. Run by `bbraft-agents install opencode`.
#
# THIS SCRIPT DOWNLOADS AND INSTALLS THE REAL opencode. It is only an install
# definition: image builds copy it and never run it, and no test, check or e2e
# script calls it with the network (tests/agents_test.sh runs it against
# stand-ins for curl).
#
# THE VERSION AND THE BYTES ARE PINNED. The vendor's installer is not run: it
# downloads the npm tarball of the platform package and moves
# package/bin/opencode into $HOME/.opencode/bin, and so does this script, after
# checking the tarball against the sha256 in sums/opencode.txt:
#   https://registry.npmjs.org/@opencode/cli-<target>/-/cli-<target>-<version>.tgz
# <target> is linux-x64, linux-x64-baseline (a CPU without AVX2) or
# linux-arm64. The vendor's legacy `opencode2` shim is not installed.
OPENCODE_VERSION=2.6.0

set -eu
here=$(cd "$(dirname "$0")" && pwd)
. "$here/lib/common.sh"

dir=$HOME/.opencode/bin
bin=$dir/opencode

# current BIN prints the version of that opencode, or nothing. It reads
# `opencode --version` like the agent server does: the first word that starts
# with a digit after an optional "v" ("2.6.0", "v2.6.0", "opencode 2.6.0").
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

arch=$(agents_arch) || agents_die opencode "no build for $(uname -m)"
target=linux-$arch
if [ "$arch" = x64 ] && ! grep -qwi avx2 /proc/cpuinfo 2>/dev/null; then
	target=$target-baseline
fi
if [ -f /etc/alpine-release ]; then
	agents_die opencode "musl Linux is not supported by this installer"
fi
file=cli-$target-$OPENCODE_VERSION.tgz

# Ours and verified: the stamp of a verified install from this archive, whose
# committed sum has not changed. An opencode put there by the vendor's
# installer has no stamp and is replaced.
if [ "$(current "$bin")" = "$OPENCODE_VERSION" ] && agents_stamp_ok opencode "$here/sums/opencode.txt" "$file"; then
	echo "opencode $OPENCODE_VERSION is already installed (ours, verified)"
	exit 0
fi

agents_need opencode curl tar sha256sum
echo "opencode install: $file (checked against sums/opencode.txt)"
# 127 MB: 900 s
agents_fetch_verified opencode "https://registry.npmjs.org/@opencode/cli-$target/-/$file" "$here/sums/opencode.txt" "$AGENTS_TMP" "$file" 900
mkdir -p "$AGENTS_TMP/x" "$dir"
tar -xzf "$AGENTS_TMP/$file" -C "$AGENTS_TMP/x" || agents_die opencode "could not unpack $file"
[ -f "$AGENTS_TMP/x/package/bin/opencode" ] || agents_die opencode "$file has no package/bin/opencode"
chmod 0755 "$AGENTS_TMP/x/package/bin/opencode"
# The program is checked where it is, before it replaces anything.
staged=$(current "$AGENTS_TMP/x/package/bin/opencode")
if [ "$staged" != "$OPENCODE_VERSION" ]; then
	agents_die opencode "the staged program says '${staged:-nothing}', wanted $OPENCODE_VERSION"
fi
install -m 0755 "$AGENTS_TMP/x/package/bin/opencode" "$dir/.opencode.new.$$"
mv -f "$dir/.opencode.new.$$" "$bin"
agents_stamp_write opencode "$here/sums/opencode.txt" "$file"

version=$(current "$bin")
if [ "$version" != "$OPENCODE_VERSION" ]; then
	rm -f "${bin:?}" "${AGENTS_STATE:?}/stamps/opencode"
	agents_die opencode "installed '${version:-nothing}', wanted $OPENCODE_VERSION"
fi
echo "opencode $version"
