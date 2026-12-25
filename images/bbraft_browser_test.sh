#!/usr/bin/env bash
# Tests mkosi.extra/usr/local/libexec/bbraft-browser with fake Xvfb, x11vnc,
# websockify and chromium on PATH (python3 stands in only to bind the X
# socket). Every fake is idle (exec sleep) and the script runs in a process
# group of its own that the test kills on exit.
set -uo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
script="$script_dir/mkosi.extra/usr/local/libexec/bbraft-browser"
unit="$script_dir/mkosi.extra/usr/lib/systemd/system/bbraft-browser.service"
failures=0
pass() { printf 'PASS %s\n' "$*"; }
fail() {
	printf 'FAIL %s\n' "$*" >&2
	failures=$((failures + 1))
}

# The interpreter the fake Xvfb runs. A python3 on PATH can be a version
# manager's shim, which writes its cache into the HOME this test inspects (and
# finds no interpreter there); the interpreter names itself.
python=$(python3 -c 'import sys; print(sys.executable)') || python=
[ -x "$python" ] || {
	printf 'bbraft_browser_test: no usable python3\n' >&2
	exit 1
}

root=$(mktemp -d)
pgids=()
cleanup() {
	for g in "${pgids[@]}"; do kill -- "-$g" 2>/dev/null || :; done
	rm -rf "$root"
}
trap cleanup EXIT

# new_case NAME: a fresh sandbox dir with the fakes; sets $T.
new_case() {
	T="$root/$1"
	mkdir -p "$T/bin" "$T/home" "$T/x11" "$T/run"
	: >"$T/log"
	for tool in Xvfb x11vnc websockify; do
		cat >"$T/bin/$tool" <<FAKE
#!/bin/sh
echo "$tool \$*" >>"$T/log"
if [ "$tool" = Xvfb ]; then
	mkdir -p "$T/x11/.X11-unix"
	exec "$python" -c 'import socket,sys,time; s=socket.socket(socket.AF_UNIX); s.bind(sys.argv[1]); time.sleep(300)' "$T/x11/.X11-unix/X1"
fi
if [ -e "$T/$tool.die" ]; then exit 3; fi
exec sleep 300
FAKE
		chmod +x "$T/bin/$tool"
	done
	# chromium: mode file "crash" exits 1 at once, "close" exits 0 on its first
	# run only, anything else runs idle.
	cat >"$T/bin/chromium" <<FAKE
#!/bin/sh
n=\$(cat "$T/chromium.count" 2>/dev/null || echo 0)
n=\$((n + 1))
echo \$n >"$T/chromium.count"
echo "chromium DISPLAY=\$DISPLAY \$*" >>"$T/log"
mode=\$(cat "$T/chromium.mode" 2>/dev/null || echo run)
case "\$mode" in
crash) exit 1 ;;
close) if [ "\$n" -eq 1 ]; then exit 0; fi ;;
esac
exec sleep 300
FAKE
	chmod +x "$T/bin/chromium"
}

# start_script [VAR=value ...]: runs the script in its own process group,
# sets $pid; the group is killed at exit.
start_script() {
	env -i PATH="$T/bin:$PATH" HOME="$T/home" \
		BBRAFT_BROWSER_X11DIR="$T/x11" BBRAFT_BROWSER_PROFILE_FILE="$T/run/profile" \
		BBRAFT_BROWSER_POLL=0.1 BBRAFT_BROWSER_BACKOFF=0 "$@" \
		setsid "$script" >"$T/out" 2>"$T/err" &
	pid=$!
	pgids+=("$pid")
}

# wait_for SECONDS COMMAND...: polls until COMMAND succeeds.
wait_for() {
	local n=$(($1 * 10))
	shift
	while [ "$n" -gt 0 ]; do
		"$@" && return 0
		sleep 0.1
		n=$((n - 1))
	done
	return 1
}
logged() { grep -q -- "$1" "$T/log"; }
# gone: the script has exited (a zombie not yet waited for counts).
gone() { [ ! -r "/proc/$pid/status" ] || grep -q '^State:[[:space:]]*[ZX]' "/proc/$pid/status"; }
chromium_twice() { [ "$(cat "$T/chromium.count" 2>/dev/null || echo 0)" -ge 2 ]; }
# group_empty: no process of the script's group is left.
group_empty() { ! pgrep -g "$pid" >/dev/null 2>&1; }
stop_script() {
	kill -- "-$pid" 2>/dev/null || :
	wait "$pid" 2>/dev/null || :
}

# 1. The unit: sandbox user, not enabled, no restart for the final exits.
for want in 'User=user' 'Group=user' 'ExecStart=/usr/local/libexec/bbraft-browser' 'Restart=on-failure' 'RestartPreventExitStatus=70 78'; do
	if grep -qxF -- "$want" "$unit"; then pass "unit: $want"; else fail "unit is missing '$want'"; fi
done
if grep -q 'WantedBy\|EnvironmentFile' "$unit"; then fail "unit is enabled or reads an environment file"; else pass "unit is not enabled and has no environment file"; fi

# 2. The processes and their flags.
new_case flags
start_script
if wait_for 10 logged '^chromium'; then
	pass "chromium started"
else
	fail "chromium never started: $(cat "$T/err")"
fi
for want in \
	'^Xvfb :1 -screen 0 1920x1080x24 -nolisten tcp$' \
	'^x11vnc -display :1 -localhost -rfbport 5902 ' \
	'^websockify --web /usr/share/novnc 127.0.0.1:6081 127.0.0.1:5902$'; do
	if grep -q -- "$want" "$T/log"; then pass "started: $want"; else fail "not started as '$want': $(cat "$T/log")"; fi
done
vnc=$(grep '^x11vnc' "$T/log")
for flag in -noclipboard -nosetclipboard -noprimary -nosetprimary -localhost -nopw; do
	case " $vnc " in
	*" $flag "*) pass "x11vnc has $flag" ;;
	*) fail "x11vnc lacks $flag: $vnc" ;;
	esac
done
chrome=$(grep '^chromium' "$T/log" | head -1)
case "$chrome" in
"chromium DISPLAY=:1 "*) pass "chromium runs on DISPLAY=:1" ;;
*) fail "chromium display: $chrome" ;;
esac
case "$chrome" in
*"--user-data-dir=$T/home/.config/bbraft-browser "*) pass "default profile under the user's home" ;;
*) fail "default profile: $chrome" ;;
esac
case "$chrome" in
*--no-sandbox* | *--remote-debugging*) fail "chromium has a forbidden flag: $chrome" ;;
*) pass "chromium has neither --no-sandbox nor a debugging port" ;;
esac
case "$chrome" in
*--window-position=0,0*--window-size=1920,1080*) pass "chromium window at 0,0 sized to the screen" ;;
*) fail "chromium window: $chrome" ;;
esac
if [ -d "$T/home/.config/bbraft-browser" ]; then pass "the script created the default profile directory"; else fail "no default profile directory"; fi
if grep -qE 'openbox|xterm' "$T/log"; then fail "a window manager or terminal started"; else pass "no window manager"; fi
stop_script

# 3. The profile file is read verbatim: a newline, an equals sign, quotes, a
# dollar and spaces make one literal directory name.
new_case profile
name=$'p\nBBRAFT_X=1 "q" $HOME \\n z'
printf '%s' "$T/home/$name" >"$T/run/profile"
start_script
if wait_for 10 logged '^chromium'; then pass "started with the profile file"; else fail "no start: $(cat "$T/err")"; fi
if [ -d "$T/home/$name" ]; then pass "the profile directory is the one literal name"; else fail "no literal directory; home has: $(ls -A "$T/home")"; fi
# Count with NUL separators: the name itself holds a newline.
if [ "$(find "$T/home" -mindepth 1 -maxdepth 1 -print0 | tr -cd '\0' | wc -c)" -eq 1 ]; then pass "nothing else was created"; else fail "extra entries: $(ls -A "$T/home")"; fi
stop_script

# 4. An unusable profile directory: exit 78 before anything starts, with a
# journal line that names it.
new_case badprofile
: >"$T/home/afile"
printf '%s' "$T/home/afile/sub" >"$T/run/profile"
start_script
wait_for 5 gone || stop_script
wait "$pid"
rc=$?
if [ "$rc" -eq 78 ]; then pass "an unusable profile directory exits 78"; else fail "exit $rc, want 78"; fi
if grep -q 'profile directory .*afile/sub.* cannot be created or written' "$T/err"; then pass "the journal line names the directory"; else fail "stderr: $(cat "$T/err")"; fi
if [ -s "$T/log" ]; then fail "something started before the profile check: $(cat "$T/log")"; else pass "nothing started"; fi

# 5. The relaunch: the user closing Chromium relaunches it; a crash loop is
# bounded and fails the unit (70) with everything stopped.
new_case close
echo close >"$T/chromium.mode"
start_script
if wait_for 10 chromium_twice; then pass "chromium relaunched after the user closed it"; else fail "no relaunch (count $(cat "$T/chromium.count" 2>/dev/null))"; fi
if gone; then fail "the unit ended when chromium was closed"; else pass "the unit keeps running"; fi
stop_script

new_case loop
echo crash >"$T/chromium.mode"
start_script BBRAFT_BROWSER_MAX_CRASHES=4 BBRAFT_BROWSER_CRASH_WINDOW=60
wait_for 15 gone || stop_script
wait "$pid"
rc=$?
if [ "$rc" -eq 70 ]; then pass "a crash loop ends the unit with 70"; else fail "exit $rc, want 70; stderr: $(cat "$T/err")"; fi
if [ "$(cat "$T/chromium.count")" -eq 4 ]; then pass "chromium was started exactly 4 times"; else fail "chromium started $(cat "$T/chromium.count") times, want 4"; fi
if wait_for 5 group_empty; then pass "no process left behind"; else fail "processes of the crash-looped unit are still running"; fi

# 6. A component that dies ends the unit.
new_case dies
touch "$T/x11vnc.die"
start_script
wait_for 10 gone || stop_script
wait "$pid"
rc=$?
if [ "$rc" -eq 1 ]; then pass "a dead x11vnc ends the unit with 1"; else fail "exit $rc, want 1"; fi
if grep -q 'x11vnc' "$T/err"; then pass "the journal names the component"; else fail "stderr: $(cat "$T/err")"; fi

# 7. The stale lock of :1: removed when it names a dead pid, kept (and the
# unit fails) when the pid lives.
new_case stale
mkdir -p "$T/x11/.X11-unix"
echo 999999 >"$T/x11/.X1-lock"
: >"$T/x11/.X11-unix/X1"
start_script
if wait_for 10 logged '^chromium'; then pass "a stale lock does not stop the start"; else fail "stale lock blocked the start: $(cat "$T/err")"; fi
stop_script

new_case live
mkdir -p "$T/x11/.X11-unix"
sleep 60 &
holder=$!
echo "$holder" >"$T/x11/.X1-lock"
start_script
wait_for 5 gone || stop_script
wait "$pid"
rc=$?
kill "$holder" 2>/dev/null
if [ "$rc" -eq 1 ] && grep -q "locked by live pid $holder" "$T/err"; then pass "a live lock fails the unit and is not removed"; else fail "exit $rc; stderr: $(cat "$T/err")"; fi

# 8. The x11vnc line is the only place the clipboard flags live: guard that a
# patch dropping them is noticed (the mutation control relies on this).
if grep -qF -- '-noclipboard -nosetclipboard' "$script"; then pass "script carries the clipboard flags"; else fail "script lost the clipboard flags"; fi

if [ "$failures" -ne 0 ]; then
	printf 'bbraft_browser_test: %d failure(s)\n' "$failures" >&2
	exit 1
fi
printf 'bbraft_browser_test: all checks passed\n'
