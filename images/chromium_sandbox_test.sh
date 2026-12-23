#!/usr/bin/env bash
# Runs INSIDE a guest VM, as the sandbox user (the KVM round runs it, never a
# laptop): the pinned Chromium starts headless under the AppArmor profile and
# is sandboxed, without --no-sandbox. Skips (exit 0) when the browser is not
# installed, fails when run as root (the profile and the sandbox are about the
# unprivileged user).
# shellcheck disable=SC2016 # single quotes are meant: the strings are literal patterns and file contents
set -euo pipefail

chromium=/opt/chromium/usr/lib/chromium/chromium
failures=0
pass() { printf 'PASS %s\n' "$*"; }
fail() {
	printf 'FAIL %s\n' "$*" >&2
	failures=$((failures + 1))
}

if [ ! -x "$chromium" ]; then
	printf 'SKIP %s is not installed\n' "$chromium"
	exit 0
fi
[ "$(id -u)" -ne 0 ] || {
	echo "chromium_sandbox_test: run as the sandbox user, not root" >&2
	exit 2
}
tmp=$(mktemp -d "${TMPDIR:-/tmp}/bbraft-chromium-sandbox.XXXXXX")
trap 'rm -rf "$tmp"' EXIT

# no setuid helper exists
if [ ! -e /opt/chromium/usr/lib/chromium/chrome-sandbox ]; then
	pass "chrome-sandbox is not installed"
else
	fail "chrome-sandbox is installed"
fi
if [ -n "$(find /opt/chromium -type f -perm -4000 -print -quit)" ]; then fail "a setuid file is in /opt/chromium"; else pass "no setuid file in /opt/chromium"; fi

# the profile is loaded (the list is root-only: the round that runs this as
# root checks it; as the sandbox user it is skipped)
# The file's mode bits say readable, but the read is denied to a user: try it.
if profiles=$({ cat /sys/kernel/security/apparmor/profiles; } 2>/dev/null); then
	if printf '%s\n' "$profiles" | grep -q '^bbraft-chromium '; then
		pass "the bbraft-chromium profile is loaded"
	else
		fail "the bbraft-chromium profile is not loaded"
	fi
else
	printf 'SKIP the loaded AppArmor profiles cannot be read here (root only, or no AppArmor)\n'
fi

# headless, sandboxed: the wrapper adds nothing that weakens it
if timeout 60 chromium --headless=new --disable-gpu --user-data-dir="$tmp/profile" \
	--dump-dom about:blank >"$tmp/dom" 2>"$tmp/err"; then
	pass "chromium --headless=new --dump-dom about:blank succeeds"
else
	fail "chromium did not run: $(head -c 400 "$tmp/err")"
fi
if grep -qi 'No usable sandbox' "$tmp/err"; then fail "chromium reports no usable sandbox"; else pass "no 'No usable sandbox' error"; fi

# The sandbox is the namespace one. While a headless browser runs (found by its
# own --user-data-dir, so no other browser counts), every renderer and at least
# one zygote must be in a user namespace of their own: their world-readable
# /proc/<pid>/uid_map differs from this shell's and NSpid has more than one
# field (a pid namespace of their own). No process may carry --no-sandbox.
# Chromium rewrites its argv into one space-joined string, so the type comes
# from the whole cmdline. Every process is printed with its type, uid_map,
# NSpid and ns/user, ns/pid, ns/net.
profile=$tmp/profile2
norm() { tr -s ' \t\n' ' ' | sed 's/^ //; s/ $//; s/ /,/g'; }
mine=$(norm </proc/self/uid_map)
printf 'INFO this shell: uid_map %s user %s pid %s net %s\n' "$mine" "$(readlink /proc/self/ns/user)" "$(readlink /proc/self/ns/pid)" "$(readlink /proc/self/ns/net)"
chromium --headless=new --disable-gpu --user-data-dir="$profile" about:blank >"$tmp/run.out" 2>&1 &
browser=$!
cleanup_browser() {
	kill "$browser" 2>/dev/null || :
	wait "$browser" 2>/dev/null || :
}
trap 'cleanup_browser; rm -rf "$tmp"' EXIT
# list_processes prints "pid type uid_map nspid-count nosandbox user-ns pid-ns
# net-ns" for every process of this test's browser. A process that exits while
# it is read is skipped.
list_processes() {
	local d pid cmd type map nspid nosb
	for d in /proc/[0-9]*; do
		pid=${d#/proc/}
		cmd=$({ tr '\0' ' ' <"$d/cmdline"; } 2>/dev/null) || continue
		case "$cmd" in
		*"--user-data-dir=$profile"*) ;;
		*) continue ;;
		esac
		type=$(printf '%s' "$cmd" | grep -o -- '--type=[a-z-]*' | head -n 1 || :)
		type=${type#--type=}
		map=$({ norm <"$d/uid_map"; } 2>/dev/null) || continue
		nspid=$({ awk '/^NSpid:/ { print NF - 1 }' "$d/status"; } 2>/dev/null) || continue
		nosb=0
		case "$cmd" in
		*--no-sandbox*) nosb=1 ;;
		esac
		printf '%s %s %s %s %s %s %s %s\n' "$pid" "${type:-browser}" "$map" "${nspid:-0}" "$nosb" \
			"$(readlink "$d/ns/user" 2>/dev/null || echo -)" "$(readlink "$d/ns/pid" 2>/dev/null || echo -)" "$(readlink "$d/ns/net" 2>/dev/null || echo -)"
	done
}
tries=0
procs=
while [ "$tries" -lt 150 ]; do
	procs=$(list_processes)
	if printf '%s\n' "$procs" | grep -q '^[0-9]* renderer ' && printf '%s\n' "$procs" | grep -q '^[0-9]* zygote '; then
		break
	fi
	sleep 0.2
	tries=$((tries + 1))
done
printf '%s\n' "$procs" | while read -r pid type map nspid nosb u p n; do
	[ -n "$pid" ] || continue
	printf 'INFO chromium pid %s type %s uid_map %s nspid-fields %s no-sandbox %s user %s pid-ns %s net-ns %s\n' "$pid" "$type" "$map" "$nspid" "$nosb" "$u" "$p" "$n"
done
zy=$(printf '%s\n' "$procs" | awk '$2 == "zygote" { n++ } END { print n + 0 }')
rd=$(printf '%s\n' "$procs" | awk '$2 == "renderer" { n++ } END { print n + 0 }')
zy_ok=$(printf '%s\n' "$procs" | awk -v m="$mine" '$2 == "zygote" && $3 != m && $4 > 1 { n++ } END { print n + 0 }')
rd_bad=$(printf '%s\n' "$procs" | awk -v m="$mine" '$2 == "renderer" && ($3 == m || $4 <= 1) { n++ } END { print n + 0 }')
nosb=$(printf '%s\n' "$procs" | awk '$5 == 1 { n++ } END { print n + 0 }')
if [ "$zy" -eq 0 ] || [ "$rd" -eq 0 ]; then
	fail "no zygote ($zy) or renderer ($rd) process of the test's browser was found in 30 s"
else
	if [ "$zy_ok" -ge 1 ]; then
		pass "a zygote is in a user and pid namespace of its own"
	else
		fail "no zygote has a uid_map other than the shell's ($mine) and a nested NSpid"
	fi
	if [ "$rd_bad" -eq 0 ]; then
		pass "every renderer ($rd) is in a user and pid namespace of its own"
	else
		fail "$rd_bad of $rd renderer(s) share the shell's uid_map ($mine) or have no nested NSpid"
	fi
fi
if [ "$nosb" -eq 0 ]; then
	pass "no process of the browser has --no-sandbox"
else
	fail "$nosb process(es) of the browser have --no-sandbox"
fi
cleanup_browser

if [ "$failures" -ne 0 ]; then
	printf 'chromium_sandbox_test: %d failure(s)\n' "$failures" >&2
	exit 1
fi
printf 'chromium_sandbox_test: all checks passed\n'
