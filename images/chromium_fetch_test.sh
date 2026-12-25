#!/usr/bin/env bash
# Tests of chromium_fetch.sh against a small signed archive made here, read
# through file:// URLs: nothing is downloaded and no root is needed (chroot is a
# stand-in). It covers the caller's GnuPG settings, a pin the archive has
# already deleted, and the mirror that outlives it.
set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
fetch=$script_dir/chromium_fetch.sh
for tool in gpg gpgv gpgconf dpkg-deb xz curl sha256sum; do
	command -v "$tool" >/dev/null 2>&1 && continue
	if [ "${BBRAFT_TEST_REQUIRE_ALL:-}" = 1 ]; then
		printf 'chromium_fetch_test: missing %s\n' "$tool" >&2
		exit 1
	fi
	printf 'skip chromium_fetch_test: missing %s\n' "$tool"
	exit 0
done

tmp=$(mktemp -d "${TMPDIR:-/tmp}/bbraft-chromium-fetch.XXXXXX")
trap 'GNUPGHOME=$tmp/signer gpgconf --kill all 2>/dev/null || :; GNUPGHOME=$tmp/keyboxd gpgconf --kill all 2>/dev/null || :; rm -rf "$tmp"' EXIT

failures=0
pass() { printf 'PASS %s\n' "$*"; }
fail() {
	printf 'FAIL %s\n' "$*" >&2
	failures=$((failures + 1))
}

# make_deb VERSION FILE: a package with the few files install looks for.
make_deb() {
	local d=$tmp/deb-$1
	mkdir -p "$d/DEBIAN" "$d/usr/lib/chromium" "$d/usr/share/doc/chromium"
	printf 'Package: chromium\nVersion: %s\nArchitecture: amd64\nMaintainer: test <test@example.invalid>\nDepends: libfoo (>= 1), libbar | libbaz\nDescription: test\n' "$1" >"$d/DEBIAN/control"
	printf '#!/bin/sh\necho %s\n' "$1" >"$d/usr/lib/chromium/chromium"
	chmod 0755 "$d/usr/lib/chromium/chromium"
	printf 'licence\n' >"$d/usr/share/doc/chromium/copyright"
	dpkg-deb --root-owner-group -b "$d" "$2" >/dev/null
}

# The archive: a signing key, version 1 of the package, the index and Release.
mkdir -m 700 "$tmp/signer"
export GNUPGHOME=$tmp/signer
: >"$GNUPGHOME/common.conf"
gpg --batch --quiet --pinentry-mode loopback --passphrase '' --quick-gen-key 'test archive <test@example.invalid>' ed25519 sign never 2>"$tmp/gen.log" ||
	{ cat "$tmp/gen.log" >&2; exit 1; }
fpr=$(gpg --batch --list-keys --with-colons 2>/dev/null | awk -F: '$1 == "fpr" { print $10; exit }')
repo=$tmp/repo
pool=pool/upstream/c/chromium
idx=dists/test/upstream/binary-amd64
mkdir -p "$repo/$pool" "$repo/$idx"
gpg --batch --armor --export "$fpr" >"$repo/key.asc"
unset GNUPGHOME

# publish VERSION: the archive holds this version alone, as the real one does.
publish() {
	local deb=$pool/chromium_$1_amd64.deb
	rm -f "$repo/$pool"/*.deb
	make_deb "$1" "$repo/$deb"
	printf 'Package: chromium\nVersion: %s\nFilename: %s\nSHA256: %s\nDepends: libfoo (>= 1), libbar | libbaz\n\n' \
		"$1" "$deb" "$(sha256sum "$repo/$deb" | cut -d' ' -f1)" | xz -c >"$repo/$idx/Packages.xz"
	printf 'Suite: test\nSHA256:\n %s %s upstream/binary-amd64/Packages.xz\n' \
		"$(sha256sum "$repo/$idx/Packages.xz" | cut -d' ' -f1)" "$(stat -c %s "$repo/$idx/Packages.xz")" >"$repo/dists/test/Release"
	rm -f "$repo/dists/test/Release.gpg"
	GNUPGHOME=$tmp/signer gpg --batch --quiet --detach-sign -o "$repo/dists/test/Release.gpg" "$repo/dists/test/Release"
}

publish 1
sum=$(sha256sum "$repo/$pool/chromium_1_amd64.deb" | cut -d' ' -f1)
lock() { # MIRROR
	printf 'REPO=file://%s\nSUITE=test\nCOMPONENT=upstream\nKEY_URL=file://%s/key.asc\nKEY_FPR=%s\nDEB=chromium 1 %s/chromium_1_amd64.deb %s\nMIRROR=%s\nMAINTAINER_SCRIPTS=reviewed\n' \
		"$repo" "$repo" "$fpr" "$pool" "$sum" "$1" >"$tmp/sums.txt"
}

# chroot ROOT COMMAND...: the image has the packages of $tmp/have; ldd finds
# every library.
mkdir "$tmp/bin"
cat >"$tmp/bin/chroot" <<EOF
#!/bin/sh
case "\$2" in
dpkg-query) sed 's/^/installed /' "$tmp/have" ;;
esac
EOF
chmod 0755 "$tmp/bin/chroot"
printf 'libfoo\nlibbaz\n' >"$tmp/have"

run() { # NAME ARGS...: the script with the lock file; output in $tmp/log
	CHROMIUM_SUMS=$tmp/sums.txt PATH="$tmp/bin:$PATH" "$fetch" "$@" >"$tmp/log" 2>&1
}
installed() { [ "$("$1/opt/chromium/usr/lib/chromium/chromium" 2>/dev/null)" = 1 ]; }

# 1. The caller's GnuPG home stores keys with keyboxd, as new homes of recent
# GnuPG do (root's, in a build).
lock ''
mkdir -m 700 "$tmp/keyboxd"
echo use-keyboxd >"$tmp/keyboxd/common.conf"
if GNUPGHOME=$tmp/keyboxd run install "$tmp/root1" "$tmp/cache1" && installed "$tmp/root1"; then
	pass "installs from the archive when the caller's GnuPG uses keyboxd"
else
	fail "a GnuPG home with use-keyboxd: $(cat "$tmp/log")"
fi

# 2. A key that is not the pinned one is still refused.
sed -i "s/^KEY_FPR=.*/KEY_FPR=0123456789ABCDEF0123456789ABCDEF01234567/" "$tmp/sums.txt"
if run install "$tmp/root2" "$tmp/cache2"; then
	fail "an archive key with another fingerprint was accepted"
elif grep -q 'fingerprint is not the pinned' "$tmp/log" && [ ! -e "$tmp/root2/opt" ]; then
	pass "another archive key is refused before anything is unpacked"
else
	fail "another archive key: $(cat "$tmp/log")"
fi

# 3. `mirror` copies the pinned file under the name the mirror wants.
lock ''
if run mirror "$tmp/mirror" && [ "$(sha256sum "$tmp/mirror/$sum.deb" | cut -d' ' -f1)" = "$sum" ]; then
	pass "mirror DIR writes <sha256>.deb"
else
	fail "mirror: $(cat "$tmp/log")"
fi

# 4. The archive moves on and deletes the pinned build. Without a copy the
# build fails and says what helps.
publish 2
if run install "$tmp/root4" "$tmp/cache4"; then
	fail "a pin the archive deleted was installed"
elif grep -q 'gone from the archive' "$tmp/log" && grep -q CHROMIUM_MIRROR "$tmp/log"; then
	pass "a deleted pin without a mirror fails and names CHROMIUM_MIRROR"
else
	fail "a deleted pin: $(cat "$tmp/log")"
fi

# 5. With a copy it installs, from sums.txt's MIRROR or the environment.
lock "file://$tmp/mirror"
if run install "$tmp/root5" "$tmp/cache5" && installed "$tmp/root5"; then
	pass "a deleted pin installs from MIRROR"
else
	fail "MIRROR: $(cat "$tmp/log")"
fi
lock ''
if CHROMIUM_MIRROR=file://$tmp/mirror/ run install "$tmp/root6" "$tmp/cache6" && installed "$tmp/root6"; then
	pass "a deleted pin installs from CHROMIUM_MIRROR"
else
	fail "CHROMIUM_MIRROR: $(cat "$tmp/log")"
fi

# 6. The .deb's own Depends are checked against the image, whatever its source.
printf 'libfoo\n' >"$tmp/have"
if CHROMIUM_MIRROR=file://$tmp/mirror run install "$tmp/root7" "$tmp/cache7"; then
	fail "an image without libbar and libbaz was accepted"
elif grep -q 'libbar | libbaz' "$tmp/log"; then
	pass "a missing dependency of a mirrored .deb fails the build"
else
	fail "a missing dependency: $(cat "$tmp/log")"
fi
printf 'libfoo\nlibbaz\n' >"$tmp/have"

# 7. A mirror with other bytes is never installed: the archive is asked, and
# here it has nothing either.
mkdir "$tmp/bad-mirror"
make_deb 3 "$tmp/bad-mirror/$sum.deb"
if CHROMIUM_MIRROR=file://$tmp/bad-mirror run install "$tmp/root8" "$tmp/cache8"; then
	fail "a mirror's other file was installed"
elif grep -q 'is not the pinned file' "$tmp/log" && grep -q 'gone from the archive' "$tmp/log" &&
	[ ! -e "$tmp/root8/opt" ] && [ -z "$(ls -A "$tmp/cache8")" ]; then
	pass "a mirror's other file is refused and not kept"
else
	fail "a mirror with other bytes: $(cat "$tmp/log")"
fi

if [ "$failures" -ne 0 ]; then
	printf 'chromium_fetch_test: %d failure(s)\n' "$failures" >&2
	exit 1
fi
printf 'chromium_fetch_test: all checks passed\n'
