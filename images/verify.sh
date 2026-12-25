#!/usr/bin/env bash
# Verify a built image directory against its manifest.
#
#   images/verify.sh [--no-qemu-img] images/out/ubuntu-24.04-v2
#
# Checks: manifest schema/id, exactly the four fixed artifact filenames plus,
# from ubuntu-24.04-v7 on, inspector.cpio.zst (the manifest and the directory
# must agree on it), every sha256 and size, that packages.json is JSON, and
# that root.qcow2 is a standalone qcow2 whose virtual size matches the
# manifest. Exit nonzero on any mismatch. The node performs the same checks in
# internal/node (A2).
#
# --no-qemu-img is for a machine without QEMU, such as an Ansible controller. It
# skips only the look inside root.qcow2 (format, virtual size, backing file,
# qemu-img check); the file's sha256 and size are still checked.
set -euo pipefail

usage() {
	cat <<'EOF'
usage: images/verify.sh [--no-qemu-img] <image-dir>
EOF
}

qemu_img=1
if [ "${1:-}" = --no-qemu-img ]; then
	qemu_img=0
	shift
fi
case "${1:-}" in
--help | -h)
	usage
	exit 0
	;;
"") usage >&2; exit 2 ;;
esac

dir=$1
[ -d "$dir" ] || {
	printf 'verify: %s is not a directory\n' "$dir" >&2
	exit 1
}
manifest="$dir/manifest.json"
[ -s "$manifest" ] || {
	printf 'verify: %s/manifest.json is missing\n' "$dir" >&2
	exit 1
}
tools=(jq sha256sum stat)
[ "$qemu_img" = 0 ] || tools+=(qemu-img)
for tool in "${tools[@]}"; do
	command -v "$tool" >/dev/null 2>&1 || {
		printf 'verify: missing tool %s\n' "$tool" >&2
		exit 1
	}
done

die() {
	printf 'verify: %s\n' "$*" >&2
	exit 1
}

jq empty "$manifest" || die "manifest.json is not valid JSON"
schema=$(jq -r '.schemaVersion' "$manifest")
[ "$schema" = "1" ] || die "unsupported schemaVersion '$schema'"
id=$(jq -r '.id' "$manifest")
[ -n "$id" ] && [ "$id" != "null" ] || die "manifest has no id"
[ "$(basename "$dir")" = "$id" ] || die "directory name does not match manifest id '$id'"

# BEGIN UNPINNED TEST IMAGE CONSISTENCY
# A test-marked image is identified by either reserved marker (the id suffix
# or distribution.snapshot=unpinned). Both must be present together and the
# manifest must record a usable archive mirror; a lone marker is a corrupt
# or hand-edited test image. Ordinary/legacy manifests are unaffected.
manifest_snapshot=$(jq -r '.distribution.snapshot // empty' "$manifest")
test_id=0
case "$id" in
*-unpinned-test) test_id=1 ;;
esac
test_snapshot=0
if [ "$manifest_snapshot" = "unpinned" ]; then
	test_snapshot=1
fi
if [ "$test_id" = 1 ] || [ "$test_snapshot" = 1 ]; then
	[ "$test_id" = 1 ] ||
		die "manifest snapshot is unpinned but id '$id' lacks the test-only suffix"
	[ "$test_snapshot" = 1 ] ||
		die "test-only id '$id' must declare distribution.snapshot=unpinned"
	manifest_mirror=$(jq -r '.distribution.mirror // empty' "$manifest")
	[ -n "$manifest_mirror" ] ||
		die "unpinned test image '$id' has no distribution.mirror"
	case "$manifest_mirror" in
	http://?* | https://?*) ;;
	*) die "unpinned test image '$id' has invalid distribution.mirror '$manifest_mirror'" ;;
	esac
fi
# END UNPINNED TEST IMAGE CONSISTENCY

# Fixed filenames only: no host paths and no surprises in the version directory.
# inspector.cpio.zst is optional: images before ubuntu-24.04-v7 have none.
names=(initrd kernel packages.json root.qcow2)
if [ "$(jq -r '.artifacts | has("inspector.cpio.zst")' "$manifest")" = true ]; then
	names=(initrd inspector.cpio.zst kernel packages.json root.qcow2)
elif [ -e "$dir/inspector.cpio.zst" ]; then
	die "inspector.cpio.zst is not in the manifest"
fi
expected=$(printf '%s\n' "${names[@]}")
actual=$(jq -r '.artifacts | keys[]' "$manifest" | LC_ALL=C sort)
[ "$actual" = "$expected" ] || die "artifact set is
$actual
want
$expected"

for name in "${names[@]}"; do
	file="$dir/$name"
	[ -f "$file" ] || die "missing artifact $name"
	want_size=$(jq -r --arg name "$name" '.artifacts[$name].size' "$manifest")
	got_size=$(stat -c %s "$file")
	[ "$want_size" = "$got_size" ] || die "$name size is $got_size, manifest says $want_size"
	want_sha=$(jq -r --arg name "$name" '.artifacts[$name].sha256' "$manifest")
	got_sha=$(sha256sum "$file" | cut -d' ' -f1)
	[ "$want_sha" = "$got_sha" ] || die "$name sha256 is $got_sha, manifest says $want_sha"
done

[ -s "$dir/kernel" ] || die "kernel is empty"
[ -s "$dir/initrd" ] || die "initrd is empty"
[ ! -e "$dir/inspector.cpio.zst" ] || [ -s "$dir/inspector.cpio.zst" ] || die "inspector.cpio.zst is empty"
jq empty "$dir/packages.json" || die "packages.json is not valid JSON"

if [ "$qemu_img" = 0 ]; then
	printf 'verify: %s ok (%s); root.qcow2 was not opened (--no-qemu-img)\n' "$id" "$dir"
	exit 0
fi

want_virtual=$(jq -r '.root.virtualSizeBytes' "$manifest")
info=$(qemu-img info --output=json "$dir/root.qcow2") || die "qemu-img info failed"
format=$(printf '%s\n' "$info" | jq -r '.format // empty')
[ "$format" = "qcow2" ] || die "root.qcow2 format is '${format:-<unset>}', want qcow2"
got_virtual=$(printf '%s\n' "$info" | jq -r '."virtual-size"')
[ "$want_virtual" = "$got_virtual" ] || die "root.qcow2 virtual size is $got_virtual, manifest says $want_virtual"
backing=$(printf '%s\n' "$info" | jq -r '."backing-filename" // empty')
[ -z "$backing" ] || die "root.qcow2 has backing file '$backing'"
qemu-img check "$dir/root.qcow2" >/dev/null || die "qemu-img check failed"

printf 'verify: %s ok (%s)\n' "$id" "$dir"
