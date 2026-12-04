#!/bin/sh
# Install the bbraft CLI on Linux or macOS from a bamboo-raft release.
#
#   curl -fsSL https://github.com/nathabonfim59/bamboo-raft/releases/latest/download/install.sh | sh
#   curl -fsSL .../install.sh | sh -s -- --version 0.3.1 --dir /usr/local/bin
#
# It downloads checksums.txt and the archive for this OS and CPU, checks the
# archive's SHA-256, and puts the bbraft binary in --dir: /usr/local/bin when
# run as root, ~/.local/bin otherwise. Nothing else is changed; to remove it,
# delete that one file. Needs curl or wget, tar, and sha256sum or shasum.
#
# Environment: BBRAFT_VERSION and BBRAFT_INSTALL_DIR stand for the options;
# BBRAFT_INSTALL_BASE replaces the releases URL (for tests and mirrors).
set -eu

base=${BBRAFT_INSTALL_BASE:-https://github.com/nathabonfim59/bamboo-raft/releases}
version=${BBRAFT_VERSION:-}
dir=${BBRAFT_INSTALL_DIR:-}

say() { printf 'bbraft install: %s\n' "$*" >&2; }
die() { say "$*"; exit 1; }

usage() {
	cat <<'USAGE'
Usage: install.sh [--version X.Y.Z] [--dir DIR]

  --version X.Y.Z  release to install (default: the latest)
  --dir DIR        where to put bbraft (default: /usr/local/bin as root,
                   ~/.local/bin otherwise)
USAGE
}

while [ $# -gt 0 ]; do
	case $1 in
	--version) [ $# -ge 2 ] || die "--version needs a value"; version=$2; shift 2 ;;
	--version=*) version=${1#*=}; shift ;;
	--dir) [ $# -ge 2 ] || die "--dir needs a value"; dir=$2; shift 2 ;;
	--dir=*) dir=${1#*=}; shift ;;
	-h | --help) usage; exit 0 ;;
	*) usage >&2; die "unknown option: $1" ;;
	esac
done

version=${version#v}
case $version in
'' | [0-9]*.[0-9]*.[0-9]*) ;;
*) die "--version wants X.Y.Z, got '$version'" ;;
esac
case $version in *[!0-9A-Za-z.+-]*) die "--version wants X.Y.Z, got '$version'" ;; esac

if [ -z "$dir" ]; then
	if [ "$(id -u)" = 0 ]; then
		dir=/usr/local/bin
	else
		[ -n "${HOME:-}" ] || die "HOME is not set; pass --dir"
		dir=$HOME/.local/bin
	fi
fi

case $(uname -s) in
Linux) os=linux ;;
Darwin) os=macos ;;
MINGW* | MSYS* | CYGWIN*) die "on Windows, use install.ps1 (see the README)" ;;
*) die "no release build for $(uname -s); build from source with make build" ;;
esac
if [ "$os" = macos ]; then
	suffix=macos_universal.tar.gz
else
	case $(uname -m) in
	x86_64 | amd64) arch=amd64 ;;
	aarch64 | arm64) arch=arm64 ;;
	*) die "no Linux build for $(uname -m); build from source with make build" ;;
	esac
	suffix=linux_$arch.tar.gz
fi

if command -v curl >/dev/null 2>&1; then
	fetch() { curl -fsSL --proto '=https,http' -o "$2" "$1"; }
elif command -v wget >/dev/null 2>&1; then
	fetch() { wget -q -O "$2" "$1"; }
else
	die "needs curl or wget"
fi
if command -v sha256sum >/dev/null 2>&1; then
	sha256() { sha256sum "$1" | cut -d' ' -f1; }
elif command -v shasum >/dev/null 2>&1; then
	sha256() { shasum -a 256 "$1" | cut -d' ' -f1; }
else
	die "needs sha256sum or shasum to check the download"
fi

if [ -n "$version" ]; then
	url=$base/download/v$version
else
	url=$base/latest/download
fi

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT INT TERM

fetch "$url/checksums.txt" "$tmp/checksums.txt" ||
	die "cannot download $url/checksums.txt${version:+ (is v$version a release?)}"

# A line is "<sha256>  bbraft_<version>_<suffix>".
line=$(grep -E "^[0-9a-f]{64}  bbraft_[0-9A-Za-z.+-]+_$suffix\$" "$tmp/checksums.txt" | head -n 1) || true
[ -n "$line" ] || die "the release has no bbraft_*_$suffix (the one-line install needs v0.3.1 or later; older releases have packages, see the README)"
want=${line%% *}
file=${line##* }

say "downloading $file"
fetch "$url/$file" "$tmp/$file" || die "cannot download $url/$file"
got=$(sha256 "$tmp/$file")
[ "$got" = "$want" ] || die "$file: SHA-256 $got does not match checksums.txt ($want); nothing installed"

mkdir "$tmp/x"
tar -xzf "$tmp/$file" -C "$tmp/x" bbraft || die "$file holds no bbraft binary"

mkdir -p "$dir" 2>/dev/null || die "cannot create $dir; pass --dir, or run as root"
[ -w "$dir" ] || die "cannot write to $dir; pass --dir, or run as root"
# Copy next to the target, then rename: a running bbraft keeps its file.
cp "$tmp/x/bbraft" "$dir/.bbraft.new"
chmod 755 "$dir/.bbraft.new"
mv -f "$dir/.bbraft.new" "$dir/bbraft"

installed=$("$dir/bbraft" --version 2>&1) || die "$dir/bbraft does not run: $installed"
say "installed $dir/bbraft ($installed)"

case ":${PATH:-}:" in
*":$dir:"*)
	found=$(command -v bbraft 2>/dev/null || true)
	if [ -n "$found" ] && [ "$found" != "$dir/bbraft" ]; then
		say "note: $found comes first in PATH; remove it or put $dir before it"
	fi
	;;
*) say "note: $dir is not in PATH; add it, for example: export PATH=\"$dir:\$PATH\"" ;;
esac
say "next: bbraft login   (with the API URL and key your admin gave you)"
