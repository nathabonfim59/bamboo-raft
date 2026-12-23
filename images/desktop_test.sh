#!/usr/bin/env bash
# Fast regressions for the guest desktop (display :0 at 1920x1080) and the
# recorder bbraft-record-desktop, run with a fake ffmpeg and a fake X socket:
# no X server, no ffmpeg and no VM are needed. The argument handling, the exit
# codes (documented in the script's header), the ffmpeg command line, a clean
# stop and the single-recording rule are all checked.
# shellcheck disable=SC2016 # single quotes are meant: the strings are literal patterns and file contents
set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
extra=$script_dir/mkosi.extra
recorder=$extra/usr/local/bin/bbraft-record-desktop
tmp=$(mktemp -d "${TMPDIR:-/tmp}/bbraft-desktop-test.XXXXXX")
cleanup() {
	# a test that failed half way must not leave a fake ffmpeg behind
	[ ! -f "$tmp/run/bbraft-record-desktop/pid" ] || kill "$(cat "$tmp/run/bbraft-record-desktop/pid")" 2>/dev/null || :
	rm -rf "$tmp"
}
trap cleanup EXIT
trap 'exit 1' INT TERM HUP

failures=0
pass() { printf 'PASS %s\n' "$*"; }
fail() {
	printf 'FAIL %s\n' "$*" >&2
	failures=$((failures + 1))
}

# 1. The display, in the unit's script, the login environment and the guest.
script=$extra/usr/local/libexec/bbraft-desktop
unit=$extra/usr/lib/systemd/system/bbraft-desktop.service
for want in 'Xvfb :0 -screen 0 1920x1080x24 -nolisten tcp &' 'DISPLAY=:0 openbox &' 'x11vnc -display :0 -localhost -rfbport 5901' '127.0.0.1:6080 127.0.0.1:5901'; do
	if grep -qF -- "$want" "$script"; then
		pass "desktop script: $want"
	else
		fail "desktop script lacks '$want'"
	fi
done
if grep -Eq 'X1-lock|X11-unix/X1([^0-9]|$)|:1([^0-9]|$)|1280' "$script" "$unit"; then
	fail "the desktop still names display :1 or 1280 (:1 is kept free for the browser-only view)"
else pass "the desktop names neither :1 nor 1280"; fi
if grep -q '1920x1080' "$unit"; then
	pass "unit description names 1920x1080"
else
	fail "unit description lacks 1920x1080"
fi
env=$extra/etc/profile.d/35-bbraft-display.sh
if grep -qx 'DISPLAY=${DISPLAY:-:0}' "$env" && grep -qx 'export DISPLAY' "$env"; then
	pass "login shells get DISPLAY=:0"
else fail "35-bbraft-display.sh does not set DISPLAY=:0"; fi
if grep -Ev '^[[:space:]]*#' "$env" | grep -Eq 'systemctl|Xvfb|bbraft-desktop'; then
	fail "the DISPLAY file starts something"
else pass "the DISPLAY file starts nothing"; fi

# 2. The recorder, against a fake ffmpeg and a fake X socket.
mkdir -p "$tmp/bin" "$tmp/x11" "$tmp/run" "$tmp/out"
cat >"$tmp/bin/ffmpeg" <<'FAKE'
#!/bin/sh
# stand-in: records its arguments, writes the output file, ends on "q".
echo "$@" >"$FAKE_FFMPEG_LOG"
for last; do :; done
: >"$last"
while read -r line; do
	[ "$line" = q ] && break
done
echo finalized >>"$last"
FAKE
chmod +x "$tmp/bin/ffmpeg"
export PATH="$tmp/bin:$PATH"
export FAKE_FFMPEG_LOG=$tmp/ffmpeg.args
export XDG_RUNTIME_DIR=$tmp/run
export BBRAFT_RECORD_X11_DIR=$tmp/x11

rec() { "$recorder" "$@"; }
# expect NAME STATUS CMD...: CMD exits with STATUS
expect() {
	local name=$1 want=$2 got=0
	shift 2
	"$@" >"$tmp/stdout" 2>"$tmp/stderr" || got=$?
	if [ "$got" -eq "$want" ]; then pass "$name (exit $want)"; else fail "$name: exit $got, want $want ($(cat "$tmp/stderr"))"; fi
}

expect "no arguments" 2 rec
expect "unknown command" 2 rec frobnicate
expect "start without a path" 2 rec start
expect "status when stopped" 0 rec status
if grep -qx stopped "$tmp/stdout"; then
	pass "status says stopped"
else
	fail "status when stopped printed '$(cat "$tmp/stdout")'"
fi
expect "stop when stopped" 6 rec stop
expect "start without a running desktop" 3 rec start "$tmp/out/a.mp4"
if grep -q 'systemctl start bbraft-desktop.service' "$tmp/stderr"; then
	pass "the refusal says how to start the desktop"
else
	fail "the refusal does not say how to start the desktop"
fi

python3 -c 'import socket,sys; s=socket.socket(socket.AF_UNIX); s.bind(sys.argv[1])' "$tmp/x11/X0"
expect "start in a directory that does not exist" 4 rec start "$tmp/nope/a.mp4"
expect "start on a directory" 4 rec start "$tmp/out"
expect "start with a name that is not .mp4" 4 rec start "$tmp/out/a.mkv"

expect "start" 0 rec start "$tmp/out/a.mp4"
for want in x11grab '-framerate 30' '-i :0' libx264 ultrafast yuv420p 'frag_keyframe+empty_moov'; do
	if grep -qF -- "$want" "$FAKE_FFMPEG_LOG"; then
		pass "ffmpeg got $want"
	else
		fail "ffmpeg did not get $want: $(cat "$FAKE_FFMPEG_LOG" 2>/dev/null)"
	fi
done
expect "status while recording" 0 rec status
if grep -Eq "^running $tmp/out/a.mp4 [0-9]+s$" "$tmp/stdout"; then
	pass "status prints running, path and seconds"
else
	fail "status printed '$(cat "$tmp/stdout")'"
fi
expect "a second start" 5 rec start "$tmp/out/b.mp4"
if [ ! -e "$tmp/out/b.mp4" ]; then
	pass "the second start created nothing"
else
	fail "the second start created a file"
fi
expect "stop" 0 rec stop
if grep -qx finalized "$tmp/out/a.mp4"; then
	pass "stop let ffmpeg finish the file"
else
	fail "the file was not finalized by a clean stop"
fi
expect "status after stop" 0 rec status
if grep -qx stopped "$tmp/stdout"; then
	pass "status says stopped after stop"
else
	fail "status after stop printed '$(cat "$tmp/stdout")'"
fi
expect "a start after a stop" 0 rec start "$tmp/out/c.mp4"
expect "stop again" 0 rec stop

# a recorder that died leaves a stale state: status says stopped, start works
expect "start before the stale check" 0 rec start "$tmp/out/d.mp4"
kill -KILL "$(cat "$tmp/run/bbraft-record-desktop/pid")"
sleep 0.2
expect "status after the recorder died" 0 rec status
if grep -qx stopped "$tmp/stdout"; then
	pass "a dead recorder reads as stopped"
else
	fail "status after a kill printed '$(cat "$tmp/stdout")'"
fi
expect "start after the recorder died" 0 rec start "$tmp/out/e.mp4"
expect "final stop" 0 rec stop

# 3. The install: the names and links.
for want in "ln -sfn bbraft-record-desktop \"\$root/usr/local/bin/ascii-record-desktop\"" "ln -sfn chromium \"\$root/usr/local/bin/google-chrome-stable\""; do
	if grep -qF -- "$want" "$script_dir/build.sh"; then
		pass "build.sh: $want"
	else
		fail "build.sh lacks '$want'"
	fi
done

# 4. Every script of this area is shellcheck clean, when shellcheck is here.
if command -v shellcheck >/dev/null 2>&1; then
	if shellcheck "$recorder" "$extra/usr/local/bin/chromium" "$script" "$script_dir/chromium_fetch.sh" "$script_dir/chromium_test.sh" "$script_dir/desktop_test.sh"; then
		pass "shellcheck is clean"
	else fail "shellcheck found problems"; fi
else
	printf 'SKIP shellcheck is not installed\n'
fi

if [ "$failures" -ne 0 ]; then
	printf 'desktop_test: %d failure(s)\n' "$failures" >&2
	exit 1
fi
printf 'desktop_test: all checks passed\n'
