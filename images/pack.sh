#!/usr/bin/env bash
# Pack a built image directory for a release.
#
#   images/pack.sh <image-dir> <out-dir>
#
# Writes bbraft-image_<id>.tar.zst, in parts of at most BBRAFT_PACK_PART_BYTES
# (default 1.9 GB: a GitHub release refuses files of 2 GiB) named .part-00,
# .part-01 and so on when it is larger, and bbraft-image_<id>.sha256 with the
# sha256 of every file. To unpack, in an empty directory:
#
#   sha256sum -c bbraft-image_<id>.sha256
#   cat bbraft-image_<id>.tar.zst* | tar --zstd -xf -
#   images/verify.sh --no-qemu-img <id>
#
# It uploads nothing. Set VERIFY_ARGS=--no-qemu-img on a machine without
# qemu-img.
set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)

die() {
	printf 'pack: %s\n' "$*" >&2
	exit 1
}

[ $# -eq 2 ] || {
	printf 'usage: images/pack.sh <image-dir> <out-dir>\n' >&2
	exit 2
}
[ -d "$1" ] || die "'$1' is not a directory"
image=$(cd -- "$1" && pwd -P)
id=$(basename -- "$image")
part_bytes=${BBRAFT_PACK_PART_BYTES:-1900000000}
case "$part_bytes" in
'' | 0* | *[!0-9]*) die "BBRAFT_PACK_PART_BYTES must be a positive integer" ;;
esac
# A test-only image must not leave the machine it was built on (publish.sh has
# the same rule).
case "$id" in
*-unpinned-test) die "'$id' is a test-only image" ;;
esac
# shellcheck disable=SC2086 # VERIFY_ARGS is a list of flags
"$script_dir/verify.sh" ${VERIFY_ARGS:-} "$image" >&2

mkdir -p "$2"
out=$(cd -- "$2" && pwd -P)
name=bbraft-image_$id
for old in "$out/$name".*; do
	[ ! -e "$old" ] || die "$old exists; remove it or choose another directory"
done
work=$(mktemp -d "$out/.pack.XXXXXX")
trap 'rm -rf "$work"' EXIT

# The same image makes the same bytes: fixed owner, order and time, and one
# compression thread count that does not depend on the machine.
tar -C "$(dirname -- "$image")" --format=gnu --sort=name --owner=0 --group=0 --numeric-owner --mtime=@0 -cf - "$id" |
	zstd -q -10 -T4 -c |
	split -b "$part_bytes" -d -a 2 - "$work/$name.tar.zst.part-"
if [ ! -e "$work/$name.tar.zst.part-01" ]; then
	mv "$work/$name.tar.zst.part-00" "$work/$name.tar.zst"
fi
(cd "$work" && sha256sum "$name".tar.zst* >"$name.sha256")
mv "$work/$name".* "$out/"
printf 'pack: %s\n' "$out/$name".* >&2
