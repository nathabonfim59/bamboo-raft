#!/usr/bin/env bash
# Checks of build_inspector.sh with a made-up module tree: no kernel, no
# image build, no root.
set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
builder="$script_dir/build_inspector.sh"
tmp=$(mktemp -d "${TMPDIR:-/tmp}/bbraft-inspector-test.XXXXXX")
trap 'rm -rf "$tmp"' EXIT

failures=0
pass() { printf 'PASS %s\n' "$*"; }
fail() {
	printf 'FAIL %s\n' "$*" >&2
	failures=$((failures + 1))
}

for tool in cpio zstd xz gzip; do
	if ! command -v "$tool" >/dev/null 2>&1; then
		if [ -n "${BBRAFT_TEST_REQUIRE_ALL:-}" ]; then
			printf 'build_inspector_test: %s is required\n' "$tool" >&2
			exit 1
		fi
		printf 'skip build_inspector_test: %s is not installed\n' "$tool"
		exit 0
	fi
done

kver=6.8.0-test
export SOURCE_DATE_EPOCH=1735689600
printf 'static guest\n' >"$tmp/guest"

# new_root <dir>: the shape of Ubuntu's 6.8 kernel. virtio and ext4 are built
# in; the vsock transport is a module that needs two others, and modules.dep
# names the direct dependency only, so the order comes from the walk.
new_root() {
	local dir="$1/usr/lib/modules/$kver"
	mkdir -p "$dir/kernel/net/vmw_vsock"
	printf 'vsock code\n' | zstd -q -c >"$dir/kernel/net/vmw_vsock/vsock.ko.zst"
	printf 'common code\n' | xz -c >"$dir/kernel/net/vmw_vsock/vmw_vsock_virtio_transport_common.ko.xz"
	printf 'transport code\n' | gzip -c >"$dir/kernel/net/vmw_vsock/vmw_vsock_virtio_transport.ko.gz"
	cat >"$dir/modules.dep" <<'EOF'
kernel/net/vmw_vsock/vmw_vsock_virtio_transport.ko.gz: kernel/net/vmw_vsock/vmw_vsock_virtio_transport_common.ko.xz
kernel/net/vmw_vsock/vmw_vsock_virtio_transport_common.ko.xz: kernel/net/vmw_vsock/vsock.ko.zst
kernel/net/vmw_vsock/vsock.ko.zst:
EOF
	cat >"$dir/modules.builtin" <<'EOF'
kernel/drivers/virtio/virtio.ko
kernel/drivers/virtio/virtio_ring.ko
kernel/drivers/virtio/virtio_pci_legacy_dev.ko
kernel/drivers/virtio/virtio_pci_modern_dev.ko
kernel/drivers/virtio/virtio_pci.ko
kernel/drivers/block/virtio_blk.ko
kernel/lib/crc16.ko
kernel/crypto/crc32c_generic.ko
kernel/fs/mbcache.ko
kernel/fs/jbd2/jbd2.ko
kernel/fs/ext4/ext4.ko
EOF
}

build() { # <root> <out>
	"$builder" "$1" "$kver" "$tmp/guest" "$2" >"$tmp/build.log" 2>&1
}

root="$tmp/root"
new_root "$root"
if build "$root" "$tmp/one.cpio.zst"; then
	pass "the archive builds"
else
	fail "the archive does not build: $(tail -n 2 "$tmp/build.log" | tr '\n' ' ')"
	exit 1
fi

mkdir "$tmp/unpacked"
(cd "$tmp/unpacked" && zstd -dqc "$tmp/one.cpio.zst" | cpio -id --quiet --no-absolute-filenames)
want_list=$(printf '%s\n' 01-vsock.ko 02-vmw_vsock_virtio_transport_common.ko 03-vmw_vsock_virtio_transport.ko)
if [ "$(cat "$tmp/unpacked/modules.list")" = "$want_list" ]; then
	pass "modules.list names each module after its dependencies"
else
	fail "modules.list is $(tr '\n' ' ' <"$tmp/unpacked/modules.list")"
fi
if [ "$(cat "$tmp/unpacked/modules/01-vsock.ko")" = "vsock code" ] &&
	[ "$(cat "$tmp/unpacked/modules/02-vmw_vsock_virtio_transport_common.ko")" = "common code" ] &&
	[ "$(cat "$tmp/unpacked/modules/03-vmw_vsock_virtio_transport.ko")" = "transport code" ]; then
	pass "modules are decompressed (zst, xz, gz)"
else
	fail "a module is not its decompressed file"
fi
if cmp -s "$tmp/guest" "$tmp/unpacked/init" && [ -x "$tmp/unpacked/init" ]; then
	pass "/init is the guest binary"
else
	fail "/init is not the guest binary"
fi
want_names=$(printf '%s\n' base dev init modules modules.list \
	modules/01-vsock.ko modules/02-vmw_vsock_virtio_transport_common.ko \
	modules/03-vmw_vsock_virtio_transport.ko proc snap sys)
got_names=$(cd "$tmp/unpacked" && find . -mindepth 1 -printf '%P\n' | LC_ALL=C sort)
if [ "$got_names" = "$(printf '%s\n' "$want_names" | LC_ALL=C sort)" ]; then
	pass "the archive holds exactly the documented entries"
else
	fail "the archive holds $(printf '%s' "$got_names" | tr '\n' ' ')"
fi

# The same inputs, later and in another place: the same bytes.
sleep 1
cp -r "$root" "$tmp/again"
touch "$tmp/guest"
if build "$tmp/again" "$tmp/two.cpio.zst" && cmp -s "$tmp/one.cpio.zst" "$tmp/two.cpio.zst"; then
	pass "two builds are byte-identical"
else
	fail "two builds of the same inputs differ"
fi

# A driver that is neither a module nor built in fails, and is named.
missing="$tmp/missing"
new_root "$missing"
grep -v 'virtio_blk' "$root/usr/lib/modules/$kver/modules.builtin" >"$missing/usr/lib/modules/$kver/modules.builtin"
if build "$missing" "$tmp/missing.cpio.zst"; then
	fail "a kernel without virtio_blk was accepted"
elif grep -q 'virtio_blk of .* is neither a module nor built in' "$tmp/build.log" && [ ! -e "$tmp/missing.cpio.zst" ]; then
	pass "a missing driver fails the build and is named"
else
	fail "the missing driver error is '$(tail -n 1 "$tmp/build.log")'"
fi

# A module modules.dep names but the tree lacks fails too.
gone="$tmp/gone"
new_root "$gone"
rm "$gone/usr/lib/modules/$kver/kernel/net/vmw_vsock/vsock.ko.zst"
if build "$gone" "$tmp/gone.cpio.zst"; then
	fail "a missing module file was accepted"
elif grep -q 'module file .*vsock.ko.zst .* is missing' "$tmp/build.log"; then
	pass "a missing module file fails the build and is named"
else
	fail "the missing module file error is '$(tail -n 1 "$tmp/build.log")'"
fi

if [ "$failures" -ne 0 ]; then
	printf 'build_inspector_test: %d failure(s)\n' "$failures" >&2
	exit 1
fi
printf 'build_inspector_test: all checks passed\n'
