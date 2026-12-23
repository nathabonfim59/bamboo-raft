#!/bin/sh
# Installs Kimi Code into the sandbox user's home ($HOME/.kimi-code/bin),
# checks that it runs and prints its version. Run by `bbraft-agents install
# kimi`.
#
# THIS SCRIPT DOWNLOADS AND INSTALLS THE REAL Kimi Code. It is only an install
# definition: image builds copy it and never run it, and no test, check or e2e
# script calls it with the network (tests/agents_test.sh runs it against
# stand-ins for curl).
#
# THE VERSION AND THE BYTES ARE PINNED. The vendor's installer is not run (it
# takes the latest release and moves shell startup files around); this script
# does what it needs: it downloads
#   https://code.kimi.com/kimi-code/binaries/<version>/kimi-code-<target>.tar.gz
# (target linux-x64 or linux-arm64), checks it against the sha256 in
# sums/kimi.txt (and the binary inside against sums/kimi-binary.txt, the sum
# of the vendor's manifest), puts the `kimi` binary it holds into $HOME/.kimi-code/bin and
# writes the region marker the installer writes ($HOME/.kimi-code/region,
# mainland-cn for this download host) when there is none. The PATH line and
# the migration of an older Python kimi-cli are not done.
KIMI_VERSION=2.10.1

set -eu
here=$(cd "$(dirname "$0")" && pwd)
. "$here/lib/common.sh"

bin=$HOME/.kimi-code/bin/kimi

# current BIN prints the version of that kimi, or nothing: the first word of
# the output of `kimi --version` that starts with a digit after an optional
# "v", as the agent server reads it.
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

arch=$(agents_arch) || agents_die kimi "no build for $(uname -m)"
if [ -f /etc/alpine-release ]; then
	agents_die kimi "musl Linux is not supported by Kimi Code"
fi
inner=kimi-linux-$arch-$KIMI_VERSION

# Ours and verified: the sha256 of the installed binary is the recorded one. A
# kimi put there by the vendor's installer (same version, other bytes unless it
# is the very same binary) is checked the same way and replaced when it differs.
if [ -x "$bin" ] && [ "$(current "$bin")" = "$KIMI_VERSION" ] &&
	[ "$(sha256sum "$bin" | cut -d' ' -f1)" = "$(agents_sum_line "$here/sums/kimi-binary.txt" "$inner" | cut -d' ' -f1)" ]; then
	echo "kimi $KIMI_VERSION is already installed (ours, verified)"
	exit 0
fi

agents_need kimi curl tar sha256sum
file=kimi-code-linux-$arch-$KIMI_VERSION.tar.gz
echo "kimi install: $file (checked against sums/kimi.txt)"
# 65 MB: 600 s
agents_fetch_verified kimi "https://code.kimi.com/kimi-code/binaries/$KIMI_VERSION/kimi-code-linux-$arch.tar.gz" "$here/sums/kimi.txt" "$AGENTS_TMP" "$file" 600
mkdir -p "$AGENTS_TMP/x" "$HOME/.kimi-code/bin"
tar -xzf "$AGENTS_TMP/$file" -C "$AGENTS_TMP/x" || agents_die kimi "could not unpack $file"
[ -f "$AGENTS_TMP/x/kimi" ] || agents_die kimi "$file has no kimi binary"
# The binary inside is checked too (its sum is the one in the vendor's manifest).
cp "$AGENTS_TMP/x/kimi" "$AGENTS_TMP/$inner"
agents_check kimi "$here/sums/kimi-binary.txt" "$AGENTS_TMP" "$inner"
chmod 0755 "$AGENTS_TMP/x/kimi"
staged=$(current "$AGENTS_TMP/x/kimi")
if [ "$staged" != "$KIMI_VERSION" ]; then
	agents_die kimi "the staged program says '${staged:-nothing}', wanted $KIMI_VERSION"
fi
install -m 0755 "$AGENTS_TMP/x/kimi" "$HOME/.kimi-code/bin/.kimi.new.$$"
mv -f "$HOME/.kimi-code/bin/.kimi.new.$$" "$bin"
if [ ! -f "$HOME/.kimi-code/region" ]; then
	echo mainland-cn >"$HOME/.kimi-code/region"
fi

version=$(current "$bin")
if [ "$version" != "$KIMI_VERSION" ]; then
	rm -f "${bin:?}"
	agents_die kimi "installed '${version:-nothing}', wanted $KIMI_VERSION"
fi
echo "kimi $version"
