#!/usr/bin/env bash
# Build the snapshot inspector's initramfs (inspector.cpio.zst).
#
#   build_inspector.sh <image-root> <kver> <guest-binary> <out-file>
#
# The inspector is a small VM the node starts to read a snapshot: it boots the
# image's own kernel with this archive and nothing else (docs/guest-image.md).
# The archive holds:
#
#   /init                 the static bbraft-guest (inspector mode, as PID 1)
#   /modules/NN-<name>.ko the kernel modules it loads, decompressed
#   /modules.list         their file names, in load order
#   /proc /sys /dev /base /snap   empty mount points
#
# Every module below is either a file of this kernel (then it and everything
# modules.dep says it needs go in, dependencies first) or built in
# (modules.builtin). One that is neither fails the build: the inspector could
# not find its disks or its vsock.
#
# The same inputs give the same bytes: sorted names, owner 0:0, fixed modes,
# every mtime SOURCE_DATE_EPOCH, no device or inode numbers, one zstd thread.
set -euo pipefail

die() {
	printf 'build_inspector: %s\n' "$*" >&2
	exit 1
}

[ $# -eq 4 ] || die "usage: build_inspector.sh <image-root> <kver> <guest-binary> <out-file>"
root=$1
kver=$2
guest=$3
out=$4
epoch=${SOURCE_DATE_EPOCH:-}
case "$epoch" in
"" | *[!0-9]*) die "SOURCE_DATE_EPOCH must be set to a number of seconds" ;;
esac

wanted=(
	virtio virtio_ring virtio_pci_legacy_dev virtio_pci_modern_dev virtio_pci virtio_blk
	vsock vmw_vsock_virtio_transport_common vmw_vsock_virtio_transport
	crc16 crc32c_generic mbcache jbd2 ext4
)

moddir="$root/usr/lib/modules/$kver"
[ -d "$moddir" ] || die "kernel modules for $kver are missing ($moddir)"
[ -f "$moddir/modules.dep" ] || die "modules.dep for $kver is missing"
[ -f "$moddir/modules.builtin" ] || die "modules.builtin for $kver is missing"
[ -f "$guest" ] && [ -s "$guest" ] || die "guest binary $guest is missing"
for tool in cpio zstd xz gzip find sort touch; do
	command -v "$tool" >/dev/null 2>&1 || die "missing host tool '$tool'"
done

# module_name <path>: the module's name, with '-' as '_' like the kernel's.
module_name() {
	local name=${1##*/}
	name=${name%%.ko*}
	printf '%s\n' "${name//-/_}"
}

declare -A path_of=() deps_of=() builtin=() placed=()
while IFS= read -r line; do
	[ -n "$line" ] || continue
	module=${line%%:*}
	path_of[$(module_name "$module")]=$module
	deps_of[$module]=${line#*:}
done <"$moddir/modules.dep"
while IFS= read -r line; do
	[ -n "$line" ] || continue
	builtin[$(module_name "$line")]=1
done <"$moddir/modules.builtin"

ordered=()
# place <path>: append a module after everything it depends on.
place() {
	local module=$1 dep
	local -a deps
	[ -z "${placed[$module]:-}" ] || return 0
	placed[$module]=1
	[ -n "${deps_of[$module]+set}" ] || die "modules.dep does not describe $module"
	read -r -a deps <<<"${deps_of[$module]}"
	for dep in ${deps[@]+"${deps[@]}"}; do
		place "$dep"
	done
	ordered+=("$module")
}
for name in "${wanted[@]}"; do
	if [ -n "${path_of[$name]:-}" ]; then
		place "${path_of[$name]}"
	elif [ -n "${builtin[$name]:-}" ]; then
		printf 'build_inspector: %s is built in\n' "$name" >&2
	else
		die "kernel module $name of $kver is neither a module nor built in"
	fi
done

work=$(mktemp -d "${TMPDIR:-/tmp}/bbraft-inspector.XXXXXX")
trap 'rm -rf "$work"' EXIT
tree="$work/tree"
install -d -m 0755 "$tree" "$tree/proc" "$tree/sys" "$tree/dev" "$tree/base" "$tree/snap" "$tree/modules"
install -m 0755 "$guest" "$tree/init"
: >"$tree/modules.list"
n=0
for module in ${ordered[@]+"${ordered[@]}"}; do
	file="$moddir/$module"
	[ -f "$file" ] || die "module file $module of $kver is missing"
	n=$((n + 1))
	name=$(printf '%02d-%s.ko' "$n" "$(module_name "$module")")
	case "$module" in
	*.ko) cat "$file" >"$tree/modules/$name" ;;
	*.ko.zst) zstd -dqc "$file" >"$tree/modules/$name" ;;
	*.ko.xz) xz -dc "$file" >"$tree/modules/$name" ;;
	*.ko.gz) gzip -dc "$file" >"$tree/modules/$name" ;;
	*) die "module $module has an unknown compression" ;;
	esac
	[ -s "$tree/modules/$name" ] || die "module $module is empty"
	printf '%s\n' "$name" >>"$tree/modules.list"
	printf 'build_inspector: module %s\n' "$name" >&2
done
find "$tree" -type f ! -name init -exec chmod 0644 {} +
find "$tree" -exec touch -h -d "@$epoch" {} +

(
	cd "$tree"
	find . -mindepth 1 -print0 | LC_ALL=C sort -z |
		cpio --null -o -H newc -R 0:0 --reproducible --quiet
) >"$work/inspector.cpio"
zstd -q -19 -T1 -c "$work/inspector.cpio" >"$work/inspector.cpio.zst"
install -m 0644 "$work/inspector.cpio.zst" "$out"
printf 'build_inspector: %s, %s modules, %s bytes\n' "$kver" "$n" "$(stat -c %s "$out")" >&2
