#!/usr/bin/env bash
# Fast regressions for the guest image's Chromium: the pin file, the fail-closed
# fetch script, the wrapper and its CDP rule, the AppArmor profile. Nothing is
# downloaded: chromium_fetch.sh runs only against lock files that make it stop
# before any network use.
#
# sums.txt must be pinned: a key fingerprint, well-formed DEB lines and the
# maintainer scripts marked reviewed.
# shellcheck disable=SC2016 # single quotes are meant: the strings are literal patterns and file contents
set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
tmp=$(mktemp -d "${TMPDIR:-/tmp}/bbraft-chromium-test.XXXXXX")
trap 'rm -rf "$tmp"' EXIT

failures=0
pass() { printf 'PASS %s\n' "$*"; }
fail() {
	printf 'FAIL %s\n' "$*" >&2
	failures=$((failures + 1))
}

lock=$script_dir/chromium/sums.txt
wrapper=$script_dir/mkosi.extra/usr/local/bin/chromium
profile=$script_dir/mkosi.extra/etc/apparmor.d/bbraft-chromium
binary=/opt/chromium/usr/lib/chromium/chromium

# 1. The pin file: the source's keys exist; every DEB line is well formed
# (name, version, pool path, 64 lowercase hex); the key fingerprint, if set, is
# 40 hex. Unset values are allowed here (the build fails closed on them).
for k in REPO SUITE COMPONENT KEY_URL KEY_FPR MAINTAINER_SCRIPTS; do
	if grep -q "^$k=" "$lock"; then pass "sums.txt has $k="; else fail "sums.txt has no $k="; fi
done
fpr=$(sed -n 's/^KEY_FPR=//p' "$lock")
if [ -z "$fpr" ] || printf '%s' "$fpr" | grep -Eq '^[0-9A-Fa-f]{40}$'; then
	pass "KEY_FPR is empty or 40 hex digits"
else
	fail "KEY_FPR is not 40 hex digits"
fi
deb_lines=0
while read -r name version filename sum extra; do
	deb_lines=$((deb_lines + 1))
	if [ -n "$name" ] && [ -n "$version" ] && [ -z "${extra:-}" ] &&
		printf '%s' "$filename" | grep -Eq '^pool/.+\.deb$' &&
		printf '%s' "$sum" | grep -Eq '^[0-9a-f]{64}$'; then
		pass "DEB $name $version is well formed"
	else
		fail "a DEB line in sums.txt is malformed: $name"
	fi
done < <(sed -n 's/^DEB=//p' "$lock")
if [ "$deb_lines" -gt 0 ] && [ -n "$fpr" ] && [ "$(sed -n 's/^MAINTAINER_SCRIPTS=//p' "$lock")" = reviewed ]; then
	pass "the pin is complete (key, DEB line, maintainer scripts reviewed)"
else
	fail "sums.txt is not pinned (no DEB line, no KEY_FPR, or maintainer scripts not reviewed)"
fi
if grep -qx 'SUITE=zena' "$lock" && grep -qx 'COMPONENT=upstream' "$lock"; then
	pass "the pin names suite zena, component upstream"
else
	fail "sums.txt names another suite"
fi
fetch=$script_dir/chromium_fetch.sh
for want in 'gpgv --keyring' 'Release.gpg' 'rm -f "$dest/usr/lib/chromium/chrome-sandbox"' 'ldd' 'is gone from the archive; run chromium_fetch.sh pin' 'usr/share/doc/chromium/copyright'; do
	if grep -qF -- "$want" "$fetch"; then
		pass "chromium_fetch.sh: $want"
	else
		fail "chromium_fetch.sh lacks '$want'"
	fi
done
if grep -hv '^[[:space:]]*#' "$wrapper" | grep -q -- '--no-sandbox'; then
	fail "the wrapper mentions --no-sandbox outside comments"
else
	pass "the wrapper never adds --no-sandbox"
fi

# 2. The fetch script fails closed: no key, no DEB lines, a malformed key.
base=$(grep -E '^(REPO|SUITE|COMPONENT)=' "$lock")
run_fetch() { # LOCK-BODY -> status; message in $tmp/err
	printf '%s\n' "$1" >"$tmp/lock"
	if CHROMIUM_SUMS=$tmp/lock "$script_dir/chromium_fetch.sh" install "$tmp/root" "$tmp/cache" 2>"$tmp/err"; then
		return 0
	fi
	return 1
}
if run_fetch "$base"; then fail "install succeeded with no key"; else
	if grep -q 'KEY_URL/KEY_FPR' "$tmp/err"; then
		pass "install refuses a lock with no archive key"
	else
		fail "wrong message for a missing key: $(cat "$tmp/err")"
	fi
fi
if run_fetch "$base
KEY_URL=https://example.invalid/key.gpg
KEY_FPR=zz"; then fail "install succeeded with a bad fingerprint"; else
	if grep -q 'KEY_FPR is not hex' "$tmp/err"; then
		pass "install refuses a bad fingerprint"
	else
		fail "wrong message for a bad fingerprint: $(cat "$tmp/err")"
	fi
fi
if run_fetch "$base
KEY_URL=https://example.invalid/key.gpg
KEY_FPR=0123456789ABCDEF0123456789ABCDEF01234567"; then fail "install succeeded with no DEB"; else
	if grep -q 'pins no .deb' "$tmp/err"; then
		pass "install refuses a lock with no DEB line"
	else
		fail "wrong message for no DEB: $(cat "$tmp/err")"
	fi
fi

# 3. The wrapper, with a stand-in for the browser: arguments pass through; a
# debugging port gets the loopback address after the caller's arguments; any
# other debugging address is refused; a missing browser is exit 127.
mkdir -p "$tmp/opt"
sed "s#^chrome=.*#chrome=$tmp/opt/chromium#" "$wrapper" >"$tmp/wrapper"
chmod +x "$tmp/wrapper"
printf '#!/bin/sh\nprintf "%%s\\n" "$@"\n' >"$tmp/opt/chromium"
chmod +x "$tmp/opt/chromium"
if [ "$("$tmp/wrapper" --headless about:blank | tr '\n' ' ')" = "--headless about:blank " ]; then
	pass "wrapper passes arguments through unchanged"
else fail "wrapper changed plain arguments"; fi
if [ "$("$tmp/wrapper" --remote-debugging-port=9222 | tr '\n' ' ')" = "--remote-debugging-port=9222 --remote-debugging-address=127.0.0.1 " ]; then
	pass "wrapper forces 127.0.0.1 with a debugging port"
else fail "wrapper did not force the loopback address"; fi
rc=0
"$tmp/wrapper" --remote-debugging-port=9222 --remote-debugging-address=0.0.0.0 >/dev/null 2>"$tmp/err" || rc=$?
if [ "$rc" -eq 2 ]; then
	pass "wrapper refuses a non-loopback debugging address (exit 2)"
else
	fail "wrapper exited $rc for --remote-debugging-address=0.0.0.0, want 2"
fi
if "$tmp/wrapper" --remote-debugging-address=::1 --remote-debugging-port=9222 >/dev/null 2>&1; then
	pass "wrapper accepts ::1"
else fail "wrapper refused ::1"; fi
rm "$tmp/opt/chromium"
rc=0
"$tmp/wrapper" >/dev/null 2>&1 || rc=$?
if [ "$rc" -eq 127 ]; then
	pass "wrapper exits 127 without the browser"
else
	fail "wrapper exited $rc without the browser, want 127"
fi
if grep -qF "chrome=$binary" "$wrapper"; then pass "wrapper points at $binary"; else fail "wrapper does not point at $binary"; fi

# 4. The AppArmor profile: userns for the pinned binary only.
for want in 'abi <abi/4.0>,' 'include <tunables/global>' "profile bbraft-chromium $binary flags=(unconfined) {" '  userns,' '  include if exists <local/bbraft-chromium>'; do
	if grep -qxF -- "$want" "$profile"; then pass "apparmor profile: $want"; else fail "apparmor profile lacks '$want'"; fi
done
if [ "$(grep -c '^profile ' "$profile")" -eq 1 ]; then pass "exactly one profile"; else fail "more than one profile"; fi
sysctl_files=()
for d in "$script_dir/mkosi.extra/etc/sysctl.d" "$script_dir/mkosi.extra/usr/lib/sysctl.d"; do
	if [ -d "$d" ]; then
		sysctl_files+=("$d"/*)
	fi
done
if [ "${#sysctl_files[@]}" -gt 0 ] && grep -hv '^[[:space:]]*[#;]' "${sysctl_files[@]}" | grep -q 'apparmor_restrict_unprivileged_userns'; then
	fail "the image sets the userns sysctl (the profile is the way)"
else pass "the image leaves the userns restriction on"; fi
if grep -q 'systemctl enable apparmor.service' "$script_dir/mkosi.postinst.chroot"; then pass "postinst enables apparmor.service"; else fail "postinst does not enable apparmor.service"; fi

if [ "$failures" -ne 0 ]; then
	printf 'chromium_test: %d failure(s)\n' "$failures" >&2
	exit 1
fi
printf 'chromium_test: all checks passed\n'
