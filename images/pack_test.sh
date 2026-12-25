#!/usr/bin/env bash
# Tests of pack.sh with a small made-up image: the documented commands unpack
# to an image that verifies, a large one is split, packing twice gives the same
# bytes, and a broken or test-only image is refused.
set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
tmp=$(mktemp -d "${TMPDIR:-/tmp}/bbraft-pack.XXXXXX")
trap 'rm -rf "$tmp"' EXIT
export VERIFY_ARGS=--no-qemu-img

failures=0
pass() { printf 'PASS %s\n' "$*"; }
fail() {
	printf 'FAIL %s\n' "$*" >&2
	failures=$((failures + 1))
}

make_image() { # DIR
	local f entries='{}'
	mkdir -p "$1"
	printf 'kernel\n' >"$1/kernel"
	printf 'initrd\n' >"$1/initrd"
	head -c 300000 /dev/urandom >"$1/root.qcow2"
	printf '{}\n' >"$1/packages.json"
	for f in kernel initrd root.qcow2 packages.json; do
		entries=$(jq -c --arg f "$f" --arg s "$(sha256sum "$1/$f" | cut -d' ' -f1)" --argjson n "$(stat -c %s "$1/$f")" \
			'.[$f] = {sha256: $s, size: $n}' <<<"$entries")
	done
	jq -n --arg id "$(basename "$1")" --argjson a "$entries" \
		'{schemaVersion: 1, id: $id, artifacts: $a, root: {virtualSizeBytes: 16777216}}' >"$1/manifest.json"
}

unpack() { # PACKED-DIR DIR ID: the commands of pack.sh's header
	mkdir "$2"
	cp "$1"/* "$2/"
	(cd "$2" && sha256sum -c --quiet "bbraft-image_$3.sha256" &&
		cat "bbraft-image_$3.tar.zst"* | tar --zstd -xf - && "$script_dir/verify.sh" --no-qemu-img "$3") >"$tmp/log" 2>&1
}

make_image "$tmp/img/test-v1"
if "$script_dir/pack.sh" "$tmp/img/test-v1" "$tmp/one" 2>"$tmp/log" && [ -f "$tmp/one/bbraft-image_test-v1.tar.zst" ] &&
	unpack "$tmp/one" "$tmp/un-one" test-v1 && diff -r "$tmp/img/test-v1" "$tmp/un-one/test-v1" >/dev/null; then
	pass "one file unpacks to the same image"
else
	fail "one file: $(cat "$tmp/log")"
fi
if BBRAFT_PACK_PART_BYTES=100000 "$script_dir/pack.sh" "$tmp/img/test-v1" "$tmp/parts" 2>"$tmp/log" &&
	[ -f "$tmp/parts/bbraft-image_test-v1.tar.zst.part-02" ] && [ ! -e "$tmp/parts/bbraft-image_test-v1.tar.zst" ] &&
	unpack "$tmp/parts" "$tmp/un-parts" test-v1 && diff -r "$tmp/img/test-v1" "$tmp/un-parts/test-v1" >/dev/null; then
	pass "parts unpack to the same image"
else
	fail "parts: $(cat "$tmp/log")"
fi
touch "$tmp/img/test-v1/kernel"
if "$script_dir/pack.sh" "$tmp/img/test-v1" "$tmp/two" 2>"$tmp/log" && diff -r "$tmp/one" "$tmp/two" >/dev/null; then
	pass "packing again gives the same bytes"
else
	fail "packing again differs: $(cat "$tmp/log")"
fi
if "$script_dir/pack.sh" "$tmp/img/test-v1" "$tmp/one" 2>"$tmp/log"; then
	fail "an earlier package was overwritten"
else
	pass "an earlier package is not overwritten"
fi
printf 'KERNEL\n' >"$tmp/img/test-v1/kernel"
if "$script_dir/pack.sh" "$tmp/img/test-v1" "$tmp/broken" 2>"$tmp/log" || [ -e "$tmp/broken" ]; then
	fail "an image that does not verify was packed"
else
	pass "an image that does not verify is refused"
fi
make_image "$tmp/img/test-v1-unpinned-test"
if "$script_dir/pack.sh" "$tmp/img/test-v1-unpinned-test" "$tmp/unpinned" 2>"$tmp/log"; then
	fail "a test-only image was packed"
elif grep -q 'test-only image' "$tmp/log"; then
	pass "a test-only image is refused"
else
	fail "a test-only image: $(cat "$tmp/log")"
fi

if [ "$failures" -ne 0 ]; then
	printf 'pack_test: %d failure(s)\n' "$failures" >&2
	exit 1
fi
printf 'pack_test: all checks passed\n'
