# shellcheck shell=bash
# Phase 6, milestone 6: the desktop video stream, end to end through the real edge and the real viewer page. Sourced by
# e2e-p6.sh (never run on its own): it uses that script's helpers (m1_*), those of the m4 and m5 stages (the node's
# forward, the desktop URL and ticket helpers) and those of the libraries it sources (e2e3_edge, e2e5_new, ...).
#
# m6-stream (bound 3300 s, the sum of its steps' limits; m6-stream-restore, always run, 600). Two sandboxes of their own,
# both with BBRAFT_AGENTS_DENY=claude (Claude Code never runs; nothing here installs an agent):
#   S, the streaming sandbox (type default): the desktop started by POST /sandboxes/{id}/desktop, a Chromium app window
#      that animates the whole screen (the load), and a "flipper" in the middle of the screen: a 180x180 Chromium app window
#      (flip.html) whose colour turns red or green on every printable key and blue on a mouse press (the photon).
#   C, the client (type small): headless Chromium that opens the REAL desktop URL the API returned (fragment ticket, the
#      edge's bootstrap page, the view cookie, the viewer page at /vnc.html). A browser in a guest reaches the edge only
#      through the node's forward (the m4 mechanism, pointed at the edge), which is plain TCP on the guest's side and TLS
#      on the edge's. So the client runs a tiny python TLS terminator on 127.0.0.1:<the URL's port> (a throwaway
#      self-signed certificate for the desktop host, http/1.1 only) that relays every connection to the forward, and
#      Chromium resolves the desktop host to 127.0.0.1 and ignores the certificate error. THE CLIENT'S LEG (the
#      terminator, the host rule and the certificate flag) IS THE ONLY TEST-ONLY PART: the edge sees an ordinary HTTPS
#      browser: the Secure __Host- cookie, the Origin rule (https://<host:port> exactly) and the viewer page are the
#      production code, and the viewer.js is unmodified.
#   What the stage reads from the page: it is driven over the DevTools protocol on the client's loopback (a small python
#      client, no library). A script injected before each document (Page.addScriptToEvaluateOnNewDocument) wraps
#      WebSocket (open, config message, frame count and size, stats, close codes) and drawImage (decoded frames, the
#      pixel at the flipper's centre). Trusted Input.dispatchKeyEvent and Input.dispatchMouseEvent make the key and the
#      click; the latency samples are made inside the page.
#   set-up (900): C and the node's forward (the node restarted), S, the kit pushed to both, the desktop URL, the load and
#      the flipper in S, the relay in C and the edge's answer through it, the first red ends the stage.
#   1 gates (300), curl from the host through the edge: /__bbraft/stream without a cookie 401 (and its health);
#      with a valid cookie and a foreign Origin 403; with the cookie and its own Origin the health answers 200
#      (the cap, the size, the encoder's start counts are facts); on the browser-only host (its own cookie) 404, the
#      desktop's cookie there 401.
#   2 viewer (400): the client's Chromium ends on /vnc.html with the viewer (canvas #screen, no noVNC, no vnc=1 in its
#      address), VideoDecoder exists, the stream socket opened, a config message arrived (its width, height, fps and kbps
#      and the health's cap are facts), at least 100 frames decoded, and over 10 s the decoded frame rate is within 10 %
#      of the cap the health reports (the type's cap).
#   3 input (400): one trusted key makes the flipper change colour at the page's canvas and one trusted click makes it
#      blue (the key goes as a text message, the click as a screen-space button message); then 30 input-to-photon samples
#      with a random gap of 0.3 to 1.2 s between them (a fixed period would phase-lock to the capture tick). t0 is taken
#      INSIDE THE PAGE just before the keydown is dispatched to the viewer's own handler (which runs synchronously in
#      it), t1 is the first drawImage whose centre pixel has the new colour: the DevTools round trip is in neither. p50
#      and p95 are facts; p95 must be under 100 ms on the clean link.
#   4 restart (60): restartMs of the health and of the last stats message as facts; a FLAG fact (not a failure) when over
#      300 ms.
#   5 loss (400): netem on the client's default interface (and its ifb for the downstream), 25 ms and 0.5 % each way, that is 50 ms and
#      1 % on the round trip, for 60 s with 30 samples at a gap of 1 to 3 s; the stats count drops (drops > 0) and the
#      input-to-photon p95 is under 500 ms (a sample that sees no change in 3 s counts as 3000); netem off, and the
#      decoded frame rate is back within 10 % under the cap in 10 s.
#   6 fallback (400): GET /vnc.html?vnc=1 is noVNC and GET /vnc.html is the viewer (curl); a Chromium opening the view
#      with the streamer unit stopped (health no longer 200) ends on /vnc.html?vnc=1 by itself, and noVNC is in the page;
#      the unit is started again and the health answers 200.
#   7 loopback (60): in S, ss -ltn lists port 6082 on 127.0.0.1 only.
#   delete (300): both sandboxes, and the node back on its own unit (no forward drop-in, no CA file); the restore
#      stage and the exit path of a failed run do the same.
# No ticket, cookie or key is printed: the URL goes into the client as a file, curl reads its config from files, and the
# facts hold numbers only.

M6_KIT=/home/user/m6skit
M6_C=""
M6_S=""
M6_PORT0=""
M6_NAME0=""

# m6s_red WHAT: the first red check: a failure line; the caller returns 1 and the stage ends there.
m6s_red() {
  m1_bad m6-stream "FIRST RED: $*"
}

# m6s_g SECS SUB ARGS...: m6g.sh in S; returns its status, an M6FAIL line is printed by the script and shown here.
m6s_g() { m6s_run "$M6_S" "$M6_KIT/m6g.sh" "$@"; }
# m6s_c SECS SUB ARGS...: m6c.sh in the client.
m6s_c() { m6s_run "$M6_C" "$M6_KIT/m6c.sh" "$@"; }
m6s_run() { # ID SCRIPT SECS SUB ARGS...
  local id=$1 script=$2 secs=$3 rc=0
  shift 3
  M1_TARGET=$id
  m1_x "$secs" bash "$script" "$@" || rc=$?
  M1_TARGET=""
  # M1_CALL holds one JSON frame a line: the decoded standard output (a line split over frames made whole) is what the
  # helpers below read.
  m3r_call_stdout >"$(m6s_out)" 2>/dev/null || true
  return "$rc"
}
m6s_out() { printf '%s/secrets/m6-last.out\n' "$work"; }
# m6s_fail: the guest script's own reason of the last call.
m6s_fail() { { grep -m1 '^M6FAIL ' "$(m6s_out)" || true; } | cut -c8-; }
# m6s_j: the JSON of the last call's M6J line.
m6s_j() { { grep -m1 '^M6J ' "$(m6s_out)" || true; } | cut -c5-; }
# m6s_pct ARRAY P: the P quantile of a JSON array of numbers (null counts as 3000).
m6s_pct() { jq -r --argjson p "$2" 'map(. // 3000) | sort | if length == 0 then "null" else .[((length * $p) | ceil) - 1] end' <<<"$1"; }

# m6s_cdp SECS SUB ARGS...: the DevTools client in C; fills the JSON of its M6J line in M6_J, true when it ran.
M6_J=""
m6s_cdp() {
  local secs=$1 rc=0
  shift
  m6s_c "$secs" cdp "$@" || rc=$?
  M6_J=$(m6s_j)
  [ "$rc" = 0 ] && [ -n "$M6_J" ]
}

# m6s_url: a fresh desktop URL (a new ticket) into the client's file; prints nothing secret.
m6s_url_to_client() {
  local url d=$work/secrets/m6url
  url=$(m5_view_url desktop "")
  rm -rf "$d"
  mkdir -p "$d"
  (umask 077 && printf '%s\n' "$url" >"$d/url.txt")
  BBRAFT_API_KEY=$api_key "$B" push "$M6_C" "$d" --to /home/user/m6url >"$work/logs/m6-push-url.out" 2>&1 ||
    e2e_fail "push the desktop URL to the client: $(tail -c 300 "$work/logs/m6-push-url.out" | e2e_redact)"
  rm -rf "$d"
  M6_LAST_URL=$url
}
M6_LAST_URL=""

# ---------------------------------------------------------------------------
# The kit.
# ---------------------------------------------------------------------------
m6s_emit_kit() { # DIR
  local d=$1
  cat >"$d/m6g.sh" <<'M6KIT_G'
#!/usr/bin/env bash
# m6g.sh: runs in the streaming sandbox, as its user.
#   m6g.sh prep | load-start | flip-start | flip-check | stop | streamer-stop | streamer-start | listen
set -uo pipefail
HOME=${HOME:-/home/user}
KIT=$HOME/m6skit
OUT=$HOME/m6out
export DISPLAY=:0
say() { printf 'M6 %s\n' "$*"; }
die() { printf 'M6FAIL %s\n' "$*"; exit 1; }

cmd_prep() {
  mkdir -p "$OUT"
  local t i
  for t in xdotool chromium python3 ffmpeg curl ss; do
    command -v "$t" >/dev/null 2>&1 || die "the image has no $t"
  done
  for i in $(seq 1 120); do
    [ -S /tmp/.X11-unix/X0 ] && ss -ltn 'sport = :6082' 2>/dev/null | grep -q LISTEN && break
    sleep 0.5
  done
  [ -S /tmp/.X11-unix/X0 ] || die "no X display :0 after 60 s"
  ss -ltn 'sport = :6082' 2>/dev/null | grep -q LISTEN || die "nothing listens on 6082 after 60 s: the image has no streamer, or its unit is not running"
  say "vcpus=$(nproc) streamer_unit=$(systemctl is-active bbraft-desktop-stream.service 2>/dev/null | head -n 1)"
}

cmd_load_start() {
  pkill -u "$(id -u)" -f 'user-data-dir=/tmp/m6load' 2>/dev/null
  sleep 1
  setsid nohup chromium --user-data-dir=/tmp/m6load --no-first-run --no-default-browser-check \
    --window-position=0,0 --window-size=1920,1080 --disable-features=Translate,InfiniteSessionRestore \
    --app="file://$KIT/load.html" >"$OUT/chromium-load.log" 2>&1 </dev/null &
  sleep 8
  pgrep -f 'user-data-dir=/tmp/m6load' >/dev/null || die "the load Chromium is not running: $(tail -n 3 "$OUT/chromium-load.log" | tr '\n' '|' | cut -c1-300)"
  say "load=chromium app window (not fullscreen) on :0 animating the screen"
}

pxat() { ffmpeg -nostdin -loglevel error -f x11grab -video_size 2x2 -grab_x "$1" -grab_y "$2" -i :0 -frames:v 1 -f rawvideo -pix_fmt rgb24 - 2>/dev/null | head -c 3 | od -An -tu1 | tr -s ' '; }
px() { pxat 900 600; } # inside the flipper (about 871,468, 180x180), away from the pointer, whose cursor the grab draws
# under_pointer: the id of the window under the pointer, and whether it is the flipper (or its child: same top-level).
under_pointer() { xdotool getmouselocation 2>/dev/null | sed -n 's/.*window:\([0-9]*\).*/\1/p'; }
# flip_diag: what the next failure needs to be told apart: the focused window, the flipper's, who is on top, the flipper's log.
flip_diag() {
  say "diag focus=$(xdotool getwindowfocus 2>/dev/null) flipper=${WID:-none} wm=$(pgrep -x openbox >/dev/null && echo openbox || echo none) pointer=$(xdotool getmouselocation 2>/dev/null | cut -c1-40)"
  local pw
  pw=$(under_pointer)
  say "diag pointer_window=${pw:-none} name=$(xdotool getwindowname "${pw:-0}" 2>/dev/null | cut -c1-60) corner_pixel=[$(pxat 4 4) ] centre_pixel=[$(px) ]"
  say "diag windows=$(xdotool search --onlyvisible --name '.*' 2>/dev/null | tr '\n' ' ' | cut -c1-200)"
  tail -n 5 "$OUT/flip.log" 2>/dev/null | cut -c1-200 | sed 's/^/M6 diag flip.log: /'
}
# flip_focus: the pointer over the flipper, the flipper raised and focused, and checked to hold the focus.
flip_focus() {
  xdotool mousemove 960 540
  xdotool windowmove "$WID" 870 450
  xdotool windowraise "$WID"
  # The ABOVE layer: a fullscreen window would still cover it, which is why the load page is not fullscreen.
  xdotool windowstate --add ABOVE "$WID" 2>/dev/null
  xdotool windowfocus --sync "$WID" 2>/dev/null
  sleep 0.3
  xdotool mousemove 960 540
  # Chromium may hold the X focus on a window of its own inside the top-level one: the gate is the pixel check, the
  # ids are printed by the diag.
  return 0
}

# A 180x180 Chromium app window around the centre showing flip.html (green at once).
cmd_flip_start() {
  pkill -u "$(id -u)" -f 'user-data-dir=/tmp/m6flip' 2>/dev/null
  sleep 0.5
  setsid nohup chromium --user-data-dir=/tmp/m6flip --no-first-run --no-default-browser-check \
    --window-position=870,450 --window-size=180,180 --disable-features=Translate,InfiniteSessionRestore \
    --app="file://$KIT/flip.html" >"$OUT/flip.log" 2>&1 </dev/null &
  WID=""
  local i a
  for i in $(seq 1 50); do
    WID=$(xdotool search --onlyvisible --name m6flip 2>/dev/null | head -n 1)
    [ -n "$WID" ] && break
    sleep 0.2
  done
  [ -n "$WID" ] || { flip_diag; die "the flipper window never appeared"; }
  flip_focus || { flip_diag; die "the flipper cannot take the keyboard focus (focus is $(xdotool getwindowfocus 2>/dev/null), the flipper is $WID)"; }
  # The first pixel check: green means the window is on top at the centre and the page is painted.
  for i in $(seq 1 25); do
    a=$(px)
    set -- $a
    [ "${2:-0}" -gt 150 ] && [ "${1:-255}" -lt 100 ] && break
    sleep 0.2
  done
  say "flipper=window $WID raised and focused, first pixel [$a ]"
  set -- $a
  [ "${2:-0}" -gt 150 ] && [ "${1:-255}" -lt 100 ] || { flip_diag; die "the flipper's centre is [$a ], not green: flip.html did not paint, or another window is on top at (960,540)"; }
}

# Two keys: the centre pixel is red, then green (read back with a 2x2 grab).
cmd_flip_check() {
  local a b
  WID=$(xdotool search --onlyvisible --name m6flip 2>/dev/null | head -n 1)
  [ -n "$WID" ] || { flip_diag; die "the flipper window is gone"; }
  flip_focus || { flip_diag; die "the flipper lost the keyboard focus"; }
  xdotool key a
  sleep 0.7
  a=$(px)
  xdotool key a
  sleep 0.7
  b=$(px)
  say "flip-check first=[$a ] second=[$b ]"
  # The stream keeps the cursor (a person needs to see it): x11grab draws it. At the pointer (960,540) the grab shows the
  # arrow, not the flipper's colour.
  say "cursor_probe at_pointer=[$(pxat 962 546) ] flipper=[$b ] pointer_at=$(xdotool getmouselocation 2>/dev/null | cut -c1-20)"
  set -- $a
  [ "${1:-0}" -gt 150 ] && [ "${2:-255}" -lt 100 ] || { flip_diag; die "the first key did not make the centre red (got $a): the key did not reach flip.html"; }
  set -- $b
  [ "${2:-0}" -gt 150 ] && [ "${1:-255}" -lt 100 ] || { flip_diag; die "the second key did not make the centre green (got $b)"; }
}

# pointer: where the pointer is, which window is under it, and the flipper's geometry (diagnostics for a click).
cmd_pointer() {
  local wid
  say "pointer=$(xdotool getmouselocation 2>/dev/null | cut -c1-80)"
  wid=$(xdotool search --onlyvisible --name m6flip 2>/dev/null | head -n 1)
  say "flipper=${wid:-none} geometry=$(xdotool getwindowgeometry "${wid:-0}" 2>/dev/null | tr '\n' ' ' | cut -c1-120) focus=$(xdotool getwindowfocus 2>/dev/null)"
  say "centre_pixel=[$(px) ]"
}

# click-test: the centre pixel, a plain `xdotool click 1` at the pointer (over the flipper), the pixel again. If xdotool turns
# it blue the flipper and the window manager are fine and the streamer's button injection is what is wrong.
cmd_click_test() {
  local a b
  xdotool mousemove 960 540
  sleep 0.3
  a=$(px)
  xdotool mousedown 1
  sleep 0.05
  xdotool mouseup 1
  sleep 0.7
  b=$(px)
  say "click-test xdotool before=[$a ] after=[$b ]"
}

cmd_stop() {
  pkill -u "$(id -u)" -f 'user-data-dir=/tmp/m6flip' 2>/dev/null
  pkill -u "$(id -u)" -f 'user-data-dir=/tmp/m6load' 2>/dev/null
  say "stopped"
}

cmd_streamer_stop() {
  sudo -n systemctl stop bbraft-desktop-stream.service || die "cannot stop the streamer unit"
  say "streamer_unit=$(systemctl is-active bbraft-desktop-stream.service 2>/dev/null | head -n 1)"
}
cmd_streamer_start() {
  local i
  sudo -n systemctl start bbraft-desktop-stream.service || die "cannot start the streamer unit"
  for i in $(seq 1 60); do
    ss -ltn 'sport = :6082' 2>/dev/null | grep -q LISTEN && break
    sleep 0.5
  done
  ss -ltn 'sport = :6082' 2>/dev/null | grep -q LISTEN || die "the streamer does not listen again within 30 s"
  say "streamer_unit=$(systemctl is-active bbraft-desktop-stream.service 2>/dev/null | head -n 1)"
}

# listen: every local address that listens on 6082, one "M6LISTEN addr" line each.
cmd_listen() {
  local n=0 a
  while read -r a; do
    [ -n "$a" ] || continue
    printf 'M6LISTEN %s\n' "$a"
    n=$((n + 1))
  done < <(ss -ltnH 'sport = :6082' 2>/dev/null | awk '{print $4}')
  say "listeners_6082=$n"
}

c=${1:-}
shift || true
case $c in
  prep) cmd_prep ;;
  load-start) cmd_load_start ;;
  flip-start) cmd_flip_start ;;
  flip-check) cmd_flip_check ;;
  stop) cmd_stop ;;
  pointer) cmd_pointer ;;
  click-test) cmd_click_test ;;
  streamer-stop) cmd_streamer_stop ;;
  streamer-start) cmd_streamer_start ;;
  listen) cmd_listen ;;
  *) echo "m6g.sh: unknown command '$c'" >&2; exit 2 ;;
esac
M6KIT_G
  cat >"$d/load.html" <<'M6KIT_LOAD'
<!doctype html><meta charset=utf-8><title>m6 load</title>
<body style="margin:0;background:#222;overflow:hidden"><div id=a style="position:absolute;inset:0"></div>
<script>
var a=document.getElementById("a"),n=0;
for(var i=0;i<24;i++){var d=document.createElement("div");d.style.cssText="position:absolute;width:300px;height:300px;left:"+((i%8)*240)+"px;top:"+(Math.floor(i/8)*360)+"px";a.appendChild(d)}
function f(){n++;var c=a.children;for(var i=0;i<c.length;i++){c[i].style.background="hsl("+((n*3+i*37)%360)+",70%,"+(35+(i%5)*8)+"%)";c[i].style.transform="rotate("+((n+i*9)%360)+"deg)"}requestAnimationFrame(f)}
requestAnimationFrame(f);
</script>
M6KIT_LOAD
  cat >"$d/flip.html" <<'M6KIT_FLIP'
<!doctype html><meta charset=utf-8><title>m6flip</title>
<body style="margin:0;background:#00ff00;overflow:hidden"><script>
// A printable key turns the page red, then green, then red...; a mouse press turns it blue; the next key turns it red.
var cur = "green", colors = { red: "#ff0000", green: "#00ff00", blue: "#0000ff" };
function paint(c) { cur = c; document.body.style.background = colors[c]; }
document.addEventListener("keydown", function (e) {
  if (e.ctrlKey || e.altKey || e.metaKey || e.key.length !== 1) { return; }
  paint(cur === "red" ? "green" : "red");
});
document.addEventListener("mousedown", function () { paint("blue"); });
</script>
M6KIT_FLIP
  cat >"$d/m6c.sh" <<'M6KIT_C'
#!/usr/bin/env bash
# m6c.sh: runs in the client sandbox, as its user.
#   m6c.sh check [nonetem] | relay-start HOST PORT GW | browser-start HOST | browser-stop | cdp SUB ARGS... | netem-on | netem-off
set -uo pipefail
HOME=${HOME:-/home/user}
KIT=$HOME/m6skit
OUT=$HOME/m6cout
mkdir -p "$OUT"
say() { printf 'M6 %s\n' "$*"; }
die() { printf 'M6FAIL %s\n' "$*"; exit 1; }
DEV=$(ip -4 route show default 2>/dev/null | awk '{ for (i = 1; i < NF; i++) if ($i == "dev") { print $(i + 1); exit } }')

cmd_check() {
  local t
  for t in chromium curl ip python3 openssl ss; do command -v "$t" >/dev/null 2>&1 || die "the image has no $t"; done
  say "chromium=$(timeout 30 chromium --version 2>&1 | head -n 1 | cut -c1-60) default_dev=${DEV:-none} vcpus=$(nproc)"
  [ -n "$DEV" ] || die "no default route device"
  if command -v tc >/dev/null 2>&1 && sudo -n tc qdisc add dev "$DEV" root netem delay 1ms 2>/dev/null; then
    sudo -n tc qdisc del dev "$DEV" root 2>/dev/null
    say "netem=egress works on $DEV"
  else
    die "no tc netem in the client sandbox (tc missing or no sch_netem in the guest kernel)"
  fi
  if sudo -n ip link add m6ifbtest type ifb 2>/dev/null; then
    sudo -n ip link del m6ifbtest 2>/dev/null
    say "ifb=available (downstream shaping on ingress)"
  else
    say "ifb=UNAVAILABLE (the loss check would shape the upstream only)"
  fi
}

# relay-start HOST PORT GW: the TLS terminator on 127.0.0.1:PORT relaying to the node's forward on GW:8480.
cmd_relay_start() {
  local host=$1 port=$2 gw=$3 pre="" i
  pkill -u "$(id -u)" -f 'm6relay.py' 2>/dev/null
  mkdir -p "$OUT/tls"
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -keyout "$OUT/tls/k.pem" -out "$OUT/tls/c.pem" \
    -days 2 -subj "/CN=$host" -addext "subjectAltName=DNS:$host" >"$OUT/openssl.log" 2>&1 || die "openssl: $(tail -n 2 "$OUT/openssl.log" | tr '\n' '|')"
  [ "$port" -ge 1024 ] || pre="sudo -n"
  # shellcheck disable=SC2086
  setsid nohup $pre python3 -I "$KIT/m6relay.py" "$port" "$gw" 8480 "$OUT/tls/c.pem" "$OUT/tls/k.pem" >"$OUT/relay.log" 2>&1 </dev/null &
  for i in $(seq 1 50); do
    ss -ltn "sport = :$port" 2>/dev/null | grep -q LISTEN && break
    sleep 0.2
  done
  ss -ltn "sport = :$port" 2>/dev/null | grep -q LISTEN || die "the relay does not listen on $port: $(tail -n 3 "$OUT/relay.log" | tr '\n' '|' | cut -c1-200)"
  # The edge answers a GET of its open path on a desktop host with 405 (POST only): the whole chain works.
  code=$(curl -sSk --max-time 15 --resolve "$host:$port:127.0.0.1" -o /dev/null -w '%{http_code}' "https://$host:$port/__bbraft/open" 2>"$OUT/curl.err")
  say "relay_chain_status=$code"
  if [ "$code" != 405 ]; then
    # Which leg: curl's own error, the relay's log, whether it listens, and the forward probed directly (plain HTTP with the
    # desktop's Host header; the edge answers 405 on its open path, nothing secret is sent).
    say "diag curl: $(head -c 300 "$OUT/curl.err" | tr '\n' ' ')"
    say "diag relay.log: $(tail -n 5 "$OUT/relay.log" 2>/dev/null | tr '\n' '|' | cut -c1-300)"
    say "diag relay_listening=$(ss -ltn "sport = :$port" 2>/dev/null | grep -c LISTEN) process=$(pgrep -fc m6relay.py)"
    say "diag forward_direct=$(curl -sS --max-time 10 -H "Host: $host:$port" -o /dev/null -w '%{http_code}' "http://$gw:8480/__bbraft/open" 2>&1 | tail -n 1 | cut -c1-200)"
    die "https://<desktop host>/__bbraft/open through the relay and the node's forward answered $code, want 405: see the diag lines (curl's error, the relay's log, the forward probed directly)"
  fi
}

cmd_browser_start() {
  local host=$1 i
  pkill -u "$(id -u)" -f 'user-data-dir=/tmp/m6c' 2>/dev/null
  sleep 0.5
  rm -rf /tmp/m6c
  setsid nohup chromium --headless=new --user-data-dir=/tmp/m6c --no-first-run --no-default-browser-check \
    --disable-gpu --window-size=1920,1080 --autoplay-policy=no-user-gesture-required \
    --remote-debugging-port=9333 --remote-debugging-address=127.0.0.1 \
    --disable-background-timer-throttling --disable-renderer-backgrounding --disable-backgrounding-occluded-windows \
    --ignore-certificate-errors --host-resolver-rules="MAP $host 127.0.0.1" \
    about:blank >"$OUT/chromium.log" 2>&1 </dev/null &
  for i in $(seq 1 60); do
    curl -s --max-time 2 http://127.0.0.1:9333/json/list 2>/dev/null | grep -q webSocketDebuggerUrl && break
    sleep 0.5
  done
  curl -s --max-time 2 http://127.0.0.1:9333/json/list 2>/dev/null | grep -q webSocketDebuggerUrl ||
    die "Chromium's DevTools do not answer: $(tail -n 3 "$OUT/chromium.log" | tr '\n' '|' | cut -c1-300)"
  say "browser=headless chromium up"
}
cmd_browser_stop() {
  pkill -u "$(id -u)" -f 'user-data-dir=/tmp/m6c' 2>/dev/null
  say "browser=stopped"
}

# 50 ms and 1 % loss on the round trip: 25 ms and 0.5 % each way, the downstream through an ifb device.
cmd_netem_on() {
  [ -n "$DEV" ] || die "no default route device"
  sudo -n tc qdisc replace dev "$DEV" root netem delay 25ms loss 0.5% || die "tc netem on $DEV"
  if sudo -n ip link add ifb0 type ifb 2>/dev/null || ip link show ifb0 >/dev/null 2>&1; then
    sudo -n ip link set ifb0 up &&
      sudo -n tc qdisc replace dev "$DEV" handle ffff: ingress &&
      sudo -n tc filter replace dev "$DEV" parent ffff: protocol ip u32 match u32 0 0 action mirred egress redirect dev ifb0 &&
      sudo -n tc qdisc replace dev ifb0 root netem delay 25ms loss 0.5% || die "tc ifb on $DEV"
    say "netem=on both ways on $DEV (25 ms + 0.5 % each, downstream through ifb0)"
  else
    sudo -n tc qdisc replace dev "$DEV" root netem delay 50ms loss 1% || die "tc netem on $DEV"
    say "netem=on UPSTREAM ONLY on $DEV (50 ms + 1 %): no ifb in this kernel, so the video's direction is untouched"
  fi
}
cmd_netem_off() {
  sudo -n tc qdisc del dev "$DEV" root 2>/dev/null
  sudo -n tc qdisc del dev "$DEV" ingress 2>/dev/null
  sudo -n tc qdisc del dev ifb0 root 2>/dev/null
  sudo -n ip link del ifb0 2>/dev/null
  say "netem=off"
}

c=${1:-}
shift || true
case $c in
  check) cmd_check "$@" ;;
  relay-start) cmd_relay_start "$@" ;;
  browser-start) cmd_browser_start "$@" ;;
  browser-stop) cmd_browser_stop ;;
  cdp) exec python3 -I "$KIT/m6cdp.py" "$@" ;;
  netem-on) cmd_netem_on ;;
  netem-off) cmd_netem_off ;;
  *) echo "m6c.sh: unknown command '$c'" >&2; exit 2 ;;
esac
M6KIT_C
  cat >"$d/m6relay.py" <<'M6KIT_RELAY'
"""m6relay.py PORT GW GWPORT CERT KEY: a TLS terminator on 127.0.0.1:PORT (http/1.1) that copies every connection, as plain
bytes, to GW:GWPORT (the node's forward, which wraps it in TLS toward the edge). TEST-ONLY: it is the client's leg."""
import socket
import ssl
import sys
import threading

port, gw, gwport, cert, key = int(sys.argv[1]), sys.argv[2], int(sys.argv[3]), sys.argv[4], sys.argv[5]
ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
ctx.load_cert_chain(cert, key)
ctx.set_alpn_protocols(["http/1.1"])


def pump(a, b):
    try:
        while True:
            d = a.recv(65536)
            if not d:
                break
            b.sendall(d)
    except OSError:
        pass
    finally:
        for s in (a, b):
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


def handle(raw):
    up = None
    c = None
    try:
        c = ctx.wrap_socket(raw, server_side=True)
        up = socket.create_connection((gw, gwport), timeout=10)
        up.settimeout(None)
        # c, not raw: wrap_socket detached raw's descriptor.
        for s in (c, up):
            s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        threading.Thread(target=pump, args=(up, c), daemon=True).start()
        pump(c, up)
    except OSError as e:
        sys.stderr.write("m6relay: a connection failed before it was relayed: %s\n" % type(e).__name__)
        sys.stderr.flush()
    finally:
        for s in (c, raw, up):
            try:
                if s is not None:
                    s.close()
            except OSError:
                pass


srv = socket.socket()
srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
srv.bind(("127.0.0.1", port))
srv.listen(64)
while True:
    conn, _ = srv.accept()
    threading.Thread(target=handle, args=(conn,), daemon=True).start()
M6KIT_RELAY
  cat >"$d/m6hook.js" <<'M6KIT_HOOK'
(function () {
  if (window.__m6) { return; }
  var S = window.__m6 = { ws: [], frames: 0, bytes: 0, keyframes: 0, discont: 0, configs: [], stats: null, closes: [], draws: 0, lastSend: 0, wait: null, sent: [] };
  var RW = window.WebSocket;
  function W(url, protocols) {
    var w = protocols === undefined ? new RW(url) : new RW(url, protocols);
    var rec = { url: String(url).replace(/\?.*$/, ""), opened: false, closed: null };
    S.ws.push(rec);
    w.addEventListener("open", function () { rec.opened = true; });
    w.addEventListener("message", function (ev) {
      if (typeof ev.data === "string") {
        try {
          var m = JSON.parse(ev.data);
          if (m.t === "config") { S.configs.push(m); } else if (m.t === "stats") { S.stats = m; }
        } catch (e) { /* not ours */ }
      } else {
        S.frames++;
        S.bytes += ev.data.byteLength;
        var f = new DataView(ev.data).getUint8(1);
        if (f & 1) { S.keyframes++; }
        if (f & 2) { S.discont++; }
      }
    });
    w.addEventListener("close", function (ev) { rec.closed = ev.code; S.closes.push(ev.code); });
    var send = w.send.bind(w);
    w.send = function (d) {
      if (typeof d === "string") {
        // The last 10 messages the viewer sent, but not the acks and pings (they are the noise): a diagnostic.
        if (d.indexOf('"ack"') < 0 && d.indexOf('"ping"') < 0) { S.sent.push(Math.round(performance.now()) + " " + d.slice(0, 120)); if (S.sent.length > 10) { S.sent.shift(); } }
        if (d.indexOf('"text"') > 0) { S.lastSend = performance.now(); }
      }
      return send(d);
    };
    return w;
  }
  W.prototype = RW.prototype;
  W.CONNECTING = 0; W.OPEN = 1; W.CLOSING = 2; W.CLOSED = 3;
  window.WebSocket = W;

  // The sample point: inside the flipper (it sits near 871,468, 180x180) and away from the pointer, which the stream draws
  // (x11grab's cursor) at 960,540 after the click.
  var SX = 900, SY = 600;
  function classify(d) {
    if (d[0] > 150 && d[1] < 100 && d[2] < 100) { return "red"; }
    if (d[1] > 150 && d[0] < 100 && d[2] < 100) { return "green"; }
    if (d[2] > 150 && d[0] < 100 && d[1] < 100) { return "blue"; }
    return "other";
  }
  S.rgb = function () {
    var c = document.getElementById("screen");
    if (!c) { return null; }
    var d = c.getContext("2d").getImageData(SX, SY, 1, 1).data;
    return [d[0], d[1], d[2]];
  };
  S.kind = function () {
    var c = document.getElementById("screen");
    if (!c) { return "none"; }
    return classify(c.getContext("2d").getImageData(SX, SY, 1, 1).data);
  };
  var DI = CanvasRenderingContext2D.prototype.drawImage;
  CanvasRenderingContext2D.prototype.drawImage = function () {
    var r = DI.apply(this, arguments);
    S.draws++;
    var w = S.wait;
    if (w && classify(this.getImageData(SX, SY, 1, 1).data) === w.kind) {
      S.wait = null;
      w.done(performance.now());
    }
    return r;
  };
  // expect(kind, ms, t0): resolves with the time from t0 to the first drawn frame whose centre pixel is kind, or null.
  S.expect = function (kind, ms, t0) {
    return new Promise(function (res) {
      var start = t0 === undefined ? performance.now() : t0;
      var timer = setTimeout(function () { S.wait = null; res(null); }, ms);
      S.wait = { kind: kind, done: function (t1) { clearTimeout(timer); res(t1 - start); } };
    });
  };
  S.pos = function (x, y) {
    var c = document.getElementById("screen");
    if (!c) { return null; }
    var r = c.getBoundingClientRect();
    var scale = Math.min(r.width / c.width, r.height / c.height);
    return { x: r.left + (r.width - c.width * scale) / 2 + x * scale, y: r.top + (r.height - c.height * scale) / 2 + y * scale };
  };
  function sleep(ms) { return new Promise(function (r) { setTimeout(r, ms); }); }
  // i2p(n, minGap, maxGap): n samples; t0 is taken just before the keydown goes to the viewer's own handler, which runs
  // synchronously in dispatchEvent; t1 is the first drawn frame with the new colour. Nothing of DevTools is in it.
  S.i2p = async function (n, minGap, maxGap) {
    var samples = [], sends = [];
    for (var i = 0; i < n; i++) {
      await sleep(minGap + Math.random() * (maxGap - minGap));
      var next = S.kind() === "red" ? "green" : "red";
      S.lastSend = 0;
      var t0 = performance.now();
      var p = S.expect(next, 3000, t0);
      document.dispatchEvent(new KeyboardEvent("keydown", { key: "a", code: "KeyA", bubbles: true, cancelable: true }));
      samples.push(await p);
      sends.push(S.lastSend ? S.lastSend - t0 : null);
    }
    return { samples: samples, sends: sends, stats: S.stats };
  };
  // recover(cap, maxS): seconds until the decoded rate over the last 2 s is at least 90 % of cap.
  S.recover = function (cap, maxS) {
    return new Promise(function (res) {
      var t0 = performance.now(), hist = [];
      (function tick() {
        var now = performance.now();
        hist.push([now, S.draws]);
        while (hist.length > 1 && now - hist[0][0] > 2000) { hist.shift(); }
        var span = (now - hist[0][0]) / 1000;
        var fps = span >= 1.5 ? (S.draws - hist[0][1]) / span : 0;
        if (fps >= cap * 0.9) { res({ secs: (now - t0) / 1000, fps: fps }); return; }
        if (now - t0 > maxS * 1000) { res({ secs: null, fps: fps }); return; }
        setTimeout(tick, 250);
      })();
    });
  };
  S.fps = function (secs) {
    return new Promise(function (res) {
      var d0 = S.draws, f0 = S.frames, t0 = performance.now();
      setTimeout(function () {
        var t = (performance.now() - t0) / 1000;
        res({ secs: t, draws: S.draws - d0, frames: S.frames - f0, fps: (S.draws - d0) / t, wsfps: (S.frames - f0) / t, stats: S.stats });
      }, secs * 1000);
    });
  };
  S.state = function () {
    var c = document.getElementById("screen");
    return {
      href: location.pathname + location.search, screen: !!c, novnc: !!document.getElementById("noVNC_container"),
      webcodecs: typeof VideoDecoder, ws: S.ws, configs: S.configs.length, config: S.configs[0] || null,
      frames: S.frames, keyframes: S.keyframes, discont: S.discont, bytes: S.bytes, draws: S.draws,
      stats: S.stats, closes: S.closes, size: c ? [c.width, c.height] : null
    };
  };
})();
M6KIT_HOOK
  cat >"$d/m6cdp.py" <<'M6KIT_CDP'
"""m6cdp.py SUB ARGS...: drives the client's Chromium over the DevTools protocol on 127.0.0.1:9333 (loopback only).
  open URLFILE WAITSECS | state | fps SECS | key | click | i2p N MINGAP MAXGAP | recover CAP MAXSECS
Prints one "M6J <json>" line; a failure is "M6FAIL why" and exit 1."""
import base64
import json
import os
import socket
import struct
import sys
import time
import urllib.request

HOST, PORT = "127.0.0.1", 9333
KIT = os.path.expanduser("~/m6skit")


class Fail(Exception):
    pass


class WS:
    def __init__(self, url):
        path = "/" + url.split("://", 1)[1].split("/", 1)[1]
        self.s = socket.create_connection((HOST, PORT), timeout=10)
        key = base64.b64encode(os.urandom(16)).decode()
        self.s.sendall(("GET %s HTTP/1.1\r\nHost: %s:%d\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                        "Sec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\n\r\n" % (path, HOST, PORT, key)).encode())
        buf = b""
        while b"\r\n\r\n" not in buf:
            d = self.s.recv(4096)
            if not d:
                raise Fail("DevTools closed the handshake")
            buf += d
        head, self.buf = buf.split(b"\r\n\r\n", 1)
        if b" 101 " not in head.split(b"\r\n")[0]:
            raise Fail("DevTools refused the websocket: " + head.split(b"\r\n")[0].decode()[:80])

    def readn(self, n):
        while len(self.buf) < n:
            d = self.s.recv(65536)
            if not d:
                raise Fail("DevTools closed the socket")
            self.buf += d
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def send(self, text):
        data = text.encode()
        n = len(data)
        mask = os.urandom(4)
        hdr = bytearray([0x81])
        if n < 126:
            hdr.append(0x80 | n)
        elif n < 65536:
            hdr.append(0x80 | 126)
            hdr += struct.pack(">H", n)
        else:
            hdr.append(0x80 | 127)
            hdr += struct.pack(">Q", n)
        self.s.sendall(bytes(hdr) + mask + bytes(b ^ mask[i % 4] for i, b in enumerate(data)))

    def recv(self, timeout):
        self.s.settimeout(timeout)
        msg = b""
        try:
            while True:
                b1, b2 = self.readn(2)
                n = b2 & 0x7F
                if n == 126:
                    n = struct.unpack(">H", self.readn(2))[0]
                elif n == 127:
                    n = struct.unpack(">Q", self.readn(8))[0]
                data = self.readn(n)
                op = b1 & 0x0F
                if op == 8:
                    raise Fail("DevTools closed the socket")
                if op in (0, 1):
                    msg += data
                    if b1 & 0x80:
                        return msg.decode()
        except socket.timeout:
            raise Fail("no answer from DevTools in time")


class Page:
    def __init__(self):
        with urllib.request.urlopen("http://%s:%d/json/list" % (HOST, PORT), timeout=10) as r:
            pages = [t for t in json.load(r) if t.get("type") == "page"]
        if not pages:
            raise Fail("Chromium has no page")
        self.ws = WS(pages[0]["webSocketDebuggerUrl"])
        self.n = 0
        self.replies = {}

    def start(self, method, params=None):
        self.n += 1
        self.ws.send(json.dumps({"id": self.n, "method": method, "params": params or {}}))
        return self.n

    def wait(self, i, timeout):
        end = time.time() + timeout
        while i not in self.replies:
            if time.time() > end:
                raise Fail("no answer from DevTools in time")
            m = json.loads(self.ws.recv(max(1.0, end - time.time())))
            if "id" in m:
                self.replies[m["id"]] = m
        m = self.replies.pop(i)
        if "error" in m:
            raise Fail("DevTools: " + str(m["error"].get("message"))[:120])
        return m.get("result", {})

    def call(self, method, params=None, timeout=30):
        return self.wait(self.start(method, params), timeout)

    def eval_start(self, expr):
        return self.start("Runtime.evaluate", {"expression": expr, "awaitPromise": True, "returnByValue": True})

    def eval_wait(self, i, timeout):
        r = self.wait(i, timeout)
        if "exceptionDetails" in r:
            raise Fail("the page script failed: " + str(r["exceptionDetails"].get("exception", {}).get("description", ""))[:160])
        return r["result"].get("value")

    def js(self, expr, timeout=30):
        return self.eval_wait(self.eval_start(expr), timeout)


def out(obj):
    print("M6J " + json.dumps(obj, separators=(",", ":")))


def cmd_open(p, urlfile, wait):
    url = open(urlfile).read().strip()
    p.call("Page.enable")
    p.call("Runtime.enable")
    p.call("Page.addScriptToEvaluateOnNewDocument", {"source": open(os.path.join(KIT, "m6hook.js")).read()})
    p.call("Page.navigate", {"url": url})
    end = time.time() + float(wait)
    last = None
    while time.time() < end:
        time.sleep(0.5)
        try:
            st = p.js("window.__m6 ? __m6.state() : null", 10)
        except Fail as e:
            last = str(e)
            continue
        if st and (st["screen"] or st["novnc"]):
            out(st)
            return
    raise Fail("the page never became the viewer or noVNC in %ss (%s)" % (wait, last or "still on the bootstrap page"))


def cmd_key(p):
    i = p.eval_start("(function(){var k=__m6.kind(); return __m6.expect(k==='red'?'green':'red', 3000).then(function(ms){return {from:k,ms:ms}})})()")
    for t in ("keyDown", "keyUp"):
        p.call("Input.dispatchKeyEvent", {"type": t, "key": "a", "code": "KeyA", "text": "a" if t == "keyDown" else "", "windowsVirtualKeyCode": 65})
    out(p.eval_wait(i, 10))


def cmd_click(p):
    pos = p.js("__m6.pos(960, 540)")
    if not pos:
        raise Fail("no canvas to click on")
    i = p.eval_start("__m6.expect('blue', 3000).then(function(ms){return {ms:ms}})")
    for t, extra in (("mouseMoved", {}), ("mousePressed", {"button": "left", "clickCount": 1}), ("mouseReleased", {"button": "left", "clickCount": 1})):
        if t == "mouseReleased":
            time.sleep(0.05)  # held a moment, as a person does
        p.call("Input.dispatchMouseEvent", dict({"type": t, "x": pos["x"], "y": pos["y"]}, **extra))
    res = p.eval_wait(i, 10)
    res["click"] = {"x": round(pos["x"], 1), "y": round(pos["y"], 1)}
    res["diag"] = p.js("(function(){var c=document.getElementById('screen'),r=c.getBoundingClientRect();return {rect:[r.left,r.top,r.width,r.height],canvas:[c.width,c.height],win:[innerWidth,innerHeight],kind:__m6.kind(),rgb:__m6.rgb(),sent:__m6.sent}})()")
    out(res)


def main():
    sub = sys.argv[1] if len(sys.argv) > 1 else ""
    a = sys.argv[2:]
    p = Page()
    if sub == "open":
        cmd_open(p, a[0], a[1])
    elif sub == "state":
        out(p.js("__m6.state()"))
    elif sub == "fps":
        out(p.js("__m6.fps(%s)" % float(a[0]), float(a[0]) + 20))
    elif sub == "key":
        cmd_key(p)
    elif sub == "click":
        cmd_click(p)
    elif sub == "i2p":
        n, lo, hi = int(a[0]), float(a[1]), float(a[2])
        out(p.js("__m6.i2p(%d, %s, %s)" % (n, lo, hi), n * (hi + 3500) / 1000.0 + 30))
    elif sub == "recover":
        out(p.js("__m6.recover(%s, %s)" % (float(a[0]), float(a[1])), float(a[1]) + 20))
    else:
        raise Fail("unknown sub-command " + sub)


try:
    main()
except Fail as e:
    print("M6FAIL " + str(e))
    sys.exit(1)
M6KIT_CDP
}

# ---------------------------------------------------------------------------
# The node's forward, to the edge (the m4 mechanism), and its cleanup.
# ---------------------------------------------------------------------------
m6s_forward_on() {
  M6_PORT0=$M4_PORT_PROXY
  M6_NAME0=$M4_NAME
  M4_PORT_PROXY=$E2E3_EDGE_PORT
  M4_NAME=m6fwd.$E2E3_DOMAIN
  mkdir -p "$(m4_dir)/tls"
  cp "$tls_dir/ca.pem" "$(m4_dir)/tls/ca.pem" || e2e_fail "the edge CA is missing"
  : >"$work/m6.changed"
  m4_node_forward_on 127.0.0.1
  e2e3_node_load
}

# m6s_cleanup: both sandboxes deleted, the node back on its own unit. Idempotent; the stage's end, the restore stage and
# the exit path of a failed run all use it.
m6s_cleanup() {
  local id
  for id in "$M6_S" "$M6_C"; do
    [ -z "$id" ] || (e2e2_delete "$id") || echo "m6 cleanup: could not delete $id"
  done
  M6_S=""
  M6_C=""
  if [ -f "$work/m6.changed" ]; then
    m4_node_forward_off
    [ -z "$M6_PORT0" ] || M4_PORT_PROXY=$M6_PORT0
    [ -z "$M6_NAME0" ] || M4_NAME=$M6_NAME0
    rm -f "$work/m6.changed"
  fi
}
stage_m6_stream_restore() {
  [ -f "$work/m6.changed" ] || [ -n "$M6_S$M6_C" ] || return 0
  e2e_stage "m6-stream-restore"
  m6s_cleanup
  ! e2e4_node_prop ExecStart | grep -q aiproxy-forward || e2e_fail "the node still runs with -node.aiproxy-forward"
  echo "both sandboxes are deleted and the node runs from its own unit (no forward drop-in)"
  e2e_pass
}
eval "$(declare -f e2e_teardown | sed '1s/^e2e_teardown/m6s_teardown_prev/')"
e2e_teardown() { # a failed run: the sandboxes and the forward go first, so that the node's own proof finds a clean host
  if [ -f "${work:-/nonexistent}/m6.changed" ] || [ -n "${M6_S:-}${M6_C:-}" ]; then
    (m6s_cleanup) || echo "TEARDOWN LEAK: m6 cleanup failed"
  fi
  m6s_teardown_prev "$@"
}

# ---------------------------------------------------------------------------
# The checks; each returns 1 at its first red (after m6s_red).
# ---------------------------------------------------------------------------
m6s_gates() {
  local url origin cookie bcookie burl borigin f=$work/secrets/m6-body.req code
  url=$(m5_view_url desktop "")
  origin=$(e2e3_url_origin "$url")
  cookie=$(e2e3_view_cookie "$url")
  code=$(e2e3_edge m6-g1 "$origin/__bbraft/stream")
  [ "$code" = 401 ] || { m6s_red "gates: /__bbraft/stream without a cookie: HTTP $code, want 401"; return 1; }
  code=$(e2e3_edge m6-g1h "$origin/__bbraft/stream/health")
  [ "$code" = 401 ] || { m6s_red "gates: /__bbraft/stream/health without a cookie: HTTP $code, want 401"; return 1; }
  code=$(e2e3_edge m6-g2 "$origin/__bbraft/stream" "header = \"Cookie: $cookie\"" 'header = "Origin: https://www.example.com"')
  [ "$code" = 403 ] || { m6s_red "gates: the stream with the cookie and a foreign Origin: HTTP $code, want 403"; return 1; }
  code=$(e2e3_edge m6-g2b "$origin/__bbraft/stream/health" "header = \"Cookie: $cookie\"" "header = \"Origin: ${origin/-desktop./-browser.}\"")
  [ "$code" = 403 ] || { m6s_red "gates: the health with the browser host's Origin: HTTP $code, want 403"; return 1; }
  code=$(e2e3_edge m6-health "$origin/__bbraft/stream/health" "header = \"Cookie: $cookie\"" "header = \"Origin: $origin\"")
  [ "$code" = 200 ] || { m6s_red "gates: the health with the cookie and its own Origin: HTTP $code, want 200 (is the streamer unit up?): $(head -c 200 "$work/secrets/m6-health.body" | e2e_redact)"; return 1; }
  jq -e '.capFps > 0 and .maxViewers > 0' "$work/secrets/m6-health.body" >/dev/null || { m6s_red "gates: the health is not the streamer's document"; return 1; }
  M6_HEALTH=$(jq -c . "$work/secrets/m6-health.body")
  M6_CAP=$(jq -r '.capFps' <<<"$M6_HEALTH")
  m1_fact m6-stream "gates=401 without a cookie, 403 foreign Origin, 200 health with its own Origin"
  m1_fact m6-stream "health=$(jq -r 'to_entries | map("\(.key)=\(.value)") | join(" ")' <<<"$M6_HEALTH")"
  # The browser-only host has no streamer: 404 for someone admitted, 401 for the desktop's cookie.
  echo '{}' >"$f"
  burl=$(m5_view_url browser "$f")
  borigin=$(e2e3_url_origin "$burl")
  bcookie=$(e2e3_view_cookie "$burl")
  code=$(e2e3_edge m6-g3 "$borigin/__bbraft/stream" "header = \"Cookie: $bcookie\"")
  [ "$code" = 404 ] || { m6s_red "gates: /__bbraft/stream on the browser-only host with its cookie: HTTP $code, want 404"; return 1; }
  code=$(e2e3_edge m6-g3h "$borigin/__bbraft/stream/health" "header = \"Cookie: $bcookie\"")
  [ "$code" = 404 ] || { m6s_red "gates: the health on the browser-only host with its cookie: HTTP $code, want 404"; return 1; }
  code=$(e2e3_edge m6-g4 "$borigin/__bbraft/stream" "header = \"Cookie: $cookie\"")
  [ "$code" = 401 ] || { m6s_red "gates: the stream on the browser-only host with the desktop's cookie: HTTP $code, want 401"; return 1; }
  m1_fact m6-stream "browser-host-stream=404 with its cookie, 401 with the desktop's"
}

# m6s_open: a fresh ticket, a fresh Chromium, the real URL; prints the page's state in M6_J.
m6s_open() {
  local host=$1 wait=${2:-60}
  m6s_url_to_client
  m6s_c 60 browser-start "$host" || { m6s_red "the client's Chromium did not start: $(m6s_fail)"; return 1; }
  m6s_cdp $((wait + 40)) open /home/user/m6url/url.txt "$wait" || { m6s_red "open the desktop URL in the client: $(m6s_fail)"; return 1; }
}

m6s_viewer() {
  local st w h fps kbps n secs draws dfps lo hi
  m6s_open "$M6_HOST" 60 || return 1
  st=$M6_J
  jq -e '.screen == true and .novnc == false' <<<"$st" >/dev/null ||
    { m6s_red "viewer: the page is not the viewer (href $(jq -r '.href' <<<"$st" | sed 's/?.*/?.../'), noVNC=$(jq -r '.novnc' <<<"$st"), webcodecs=$(jq -r '.webcodecs' <<<"$st")): it fell back or never loaded"; return 1; }
  jq -e '.href | test("vnc=1") | not' <<<"$st" >/dev/null || { m6s_red "viewer: the address carries vnc=1: the viewer fell back to noVNC"; return 1; }
  [ "$(jq -r '.webcodecs' <<<"$st")" = function ] || { m6s_red "viewer: the client's Chromium has no VideoDecoder"; return 1; }
  m1_fact m6-stream "viewer=served at /vnc.html (canvas #screen, no vnc=1), VideoDecoder=function"
  # The socket opens and the first config arrives.
  for ((n = 0; n < 30; n++)); do
    m6s_cdp 40 state || { m6s_red "viewer: state: $(m6s_fail)"; return 1; }
    jq -e '.configs >= 1 and .frames >= 1' <<<"$M6_J" >/dev/null && break
    sleep 1
  done
  jq -e '[.ws[] | select(.url | endswith("/__bbraft/stream")) | .opened] | any' <<<"$M6_J" >/dev/null ||
    { m6s_red "viewer: the stream socket never opened (sockets: $(jq -c '.ws' <<<"$M6_J"), close codes $(jq -c '.closes' <<<"$M6_J"))"; return 1; }
  jq -e '.configs >= 1' <<<"$M6_J" >/dev/null || { m6s_red "viewer: no config message in 30 s"; return 1; }
  w=$(jq -r '.config.width' <<<"$M6_J")
  h=$(jq -r '.config.height' <<<"$M6_J")
  fps=$(jq -r '.config.fps' <<<"$M6_J")
  kbps=$(jq -r '.config.kbps' <<<"$M6_J")
  m1_fact m6-stream "config=${w}x${h} fps=$fps kbps=$kbps codec=$(jq -r '.config.codec' <<<"$M6_J") cap_fps=$M6_CAP cap_kbps=$(jq -r '.capKbps' <<<"$M6_HEALTH") vcpus=$(m6s_vcpus)"
  # At least 100 frames, at the cap.
  m6s_cdp 60 fps 10 || { m6s_red "viewer: fps: $(m6s_fail)"; return 1; }
  draws=$(jq -r '.draws' <<<"$M6_J")
  dfps=$(jq -r '.fps' <<<"$M6_J")
  secs=$(jq -r '.secs' <<<"$M6_J")
  m1_fact m6-stream "decoded=$draws frames in ${secs}s fps=$dfps websocket_fps=$(jq -r '.wsfps' <<<"$M6_J") cap_fps=$M6_CAP stats_fps=$(jq -r '.stats.fps // "?"' <<<"$M6_J") stats_kbps=$(jq -r '.stats.kbps // "?"' <<<"$M6_J")"
  [ "$draws" -ge 100 ] || { m6s_red "viewer: only $draws frames decoded in 10 s, want at least 100 (decoder errors, or the stream stalled)"; return 1; }
  jq -e --argjson cap "$M6_CAP" '(.fps >= $cap * 0.9) and (.fps <= $cap * 1.1)' <<<"$M6_J" >/dev/null ||
    { m6s_red "viewer: the decoded frame rate $dfps is not within 10% of the cap $M6_CAP"; return 1; }
}
m6s_vcpus() { { grep -m1 -o 'vcpus=[0-9]*' "$work/secrets/m6-vcpus" 2>/dev/null || true; } | cut -d= -f2; }

m6s_input() {
  local r ms p50 p95 s50 miss
  m6s_cdp 40 key || { m6s_red "input: the key: $(m6s_fail)"; return 1; }
  jq -e '.ms != null' <<<"$M6_J" >/dev/null || { m6s_red "input: a key typed in the viewer did not change the screen (the flipper stayed $(jq -r '.from' <<<"$M6_J") for 3 s)"; return 1; }
  m1_fact m6-stream "input-key=text message turned the flipper (was $(jq -r '.from' <<<"$M6_J")) in $(jq -r '.ms | floor' <<<"$M6_J") ms"
  m6s_cdp 40 click || { m6s_red "input: the click: $(m6s_fail)"; return 1; }
  if ! jq -e '.ms != null' <<<"$M6_J" >/dev/null; then
    # Which half failed: the page (where the click landed, what the viewer sent) or the guest (where the pointer is).
    m1_fact m6-stream "click-diag click=$(jq -c '.click' <<<"$M6_J") rect_canvas_window=$(jq -c '[.diag.rect, .diag.canvas, .diag.win]' <<<"$M6_J") centre_colour=$(jq -r '.diag.kind' <<<"$M6_J") centre_rgb=$(jq -c '.diag.rgb' <<<"$M6_J")"
    m1_fact m6-stream "click-diag viewer_sent=$(jq -c '.diag.sent' <<<"$M6_J")"
    m6s_g 40 pointer || true
    m6s_g 40 click-test || true
    m6s_red "input: a click in the viewer did not turn the flipper blue in 3 s: see the click-diag facts (the viewer's last messages, where the click landed) and the pointer lines of the guest"
    return 1
  fi
  m1_fact m6-stream "input-click=button message turned the flipper blue in $(jq -r '.ms | floor' <<<"$M6_J") ms"
  m1_fact m6-stream "i2p_t0=in the page, just before the keydown is dispatched to the viewer's own handler (synchronous); t1=the first drawImage whose centre pixel has the new colour; the DevTools round trip is in neither"
  m6s_cdp 200 i2p 30 300 1200 || { m6s_red "input: the latency samples: $(m6s_fail)"; return 1; }
  r=$(jq -c '.samples' <<<"$M6_J")
  miss=$(jq '[.[] | select(. == null)] | length' <<<"$r")
  p50=$(m6s_pct "$r" 0.5)
  p95=$(m6s_pct "$r" 0.95)
  s50=$(jq -r '[.sends[] | select(. != null)] | sort | if length == 0 then "null" else .[(length / 2 | floor)] end' <<<"$M6_J")
  m1_fact m6-stream "i2p_clean n=30 missed=$miss p50=${p50}ms p95=${p95}ms handler_to_send_p50=${s50}ms"
  [ "$miss" -le 2 ] || { m6s_red "input: $miss of 30 samples saw no change within 3 s"; return 1; }
  awk -v p="$p95" 'BEGIN { exit !(p + 0 < 100) }' || { m6s_red "input: input-to-photon p95 ${p95} ms is not under 100 ms on the clean link"; return 1; }
}

m6s_restart() {
  local hs
  hs=$(m6s_health)
  m6s_cdp 40 state || { m6s_red "restart: state: $(m6s_fail)"; return 1; }
  m1_fact m6-stream "restartMs health=$(jq -r '.restartMs // "?"' <<<"$hs") stats=$(jq -r '.stats.restartMs // "?"' <<<"$M6_J") starts=$(jq -r '.starts // "?"' <<<"$hs") queueMs=$(jq -r '.stats.queueMs // "?"' <<<"$M6_J") rttMs=$(jq -r '.stats.rttMs // "?"' <<<"$M6_J") drops=$(jq -r '.stats.drops // "?"' <<<"$M6_J")"
  if awk -v a="$(jq -r '.restartMs // 0' <<<"$hs")" -v b="$(jq -r '.stats.restartMs // 0' <<<"$M6_J")" 'BEGIN { exit !(a + 0 > 300 || b + 0 > 300) }'; then
    m1_fact m6-stream "FLAG restartMs is over 300 ms (a keyframe request costs that long on this machine); not a failure"
  fi
}
# m6s_health: the health document through the edge (the stage's cookie and its own Origin), as JSON; {} when it fails.
m6s_health() {
  local code
  code=$(e2e3_edge m6-health2 "$M6_ORIGIN/__bbraft/stream/health" "header = \"Cookie: $M6_COOKIE\"" "header = \"Origin: $M6_ORIGIN\"")
  if [ "$code" = 200 ]; then jq -c . "$work/secrets/m6-health2.body"; else echo '{}'; fi
}

m6s_loss() {
  local r miss p50 p95 drops dropped rec
  m6s_c 60 netem-on || { m6s_red "loss: netem on: $(m6s_fail)"; return 1; }
  m1_fact m6-stream "loss=$({ grep -m1 -o 'netem=on.*' "$(m6s_out)" || true; } | cut -c1-120), 50 ms and 1% on the round trip, about 60 s"
  m6s_cdp 200 i2p 30 1000 3000 || { m6s_c 40 netem-off || true; m6s_red "loss: the latency samples: $(m6s_fail)"; return 1; }
  r=$(jq -c '.samples' <<<"$M6_J")
  miss=$(jq '[.[] | select(. == null)] | length' <<<"$r")
  p50=$(m6s_pct "$r" 0.5)
  p95=$(m6s_pct "$r" 0.95)
  drops=$(jq -r '.stats.drops // 0' <<<"$M6_J")
  dropped=$(jq -r '.stats.droppedFrames // 0' <<<"$M6_J")
  m1_fact m6-stream "i2p_loss n=30 missed=$miss p50=${p50}ms p95=${p95}ms drops=$drops droppedFrames=$dropped queueMs=$(jq -r '.stats.queueMs // "?"' <<<"$M6_J") targetKbps=$(jq -r '.stats.targetKbps // "?"' <<<"$M6_J") kbps=$(jq -r '.stats.kbps // "?"' <<<"$M6_J")"
  m6s_c 40 netem-off || { m6s_red "loss: netem off: $(m6s_fail)"; return 1; }
  [ "$drops" -gt 0 ] || { m6s_red "loss: no drops counted in the stats under 50 ms and 1% loss (drops=$drops droppedFrames=$dropped): the backpressure rule never fired"; return 1; }
  awk -v p="$p95" 'BEGIN { exit !(p + 0 < 500) }' || { m6s_red "loss: input-to-photon p95 ${p95} ms is not under 500 ms"; return 1; }
  m6s_cdp 60 recover "$M6_CAP" 12 || { m6s_red "loss: the recovery: $(m6s_fail)"; return 1; }
  rec=$(jq -r '.secs' <<<"$M6_J")
  m1_fact m6-stream "recovery=${rec}s to a decoded rate of $(jq -r '.fps | floor' <<<"$M6_J") fps (cap $M6_CAP) after netem off"
  [ "$rec" != null ] && awk -v s="$rec" 'BEGIN { exit !(s + 0 <= 10) }' ||
    { m6s_red "loss: the decoded rate was not back at 90% of the cap $M6_CAP within 10 s of netem off (last $(jq -r '.fps | floor' <<<"$M6_J") fps)"; return 1; }
}

# m6s_title NAME: the first bytes of the <title> of a saved answer (no ticket or cookie is ever in a page).
m6s_title() { { grep -o '<title>[^<]*' "$work/secrets/$1.body" 2>/dev/null | head -n 1 | cut -c8-60; } || true; }

m6s_fallback() {
  local code body
  # The two views, by curl: /vnc.html is the viewer, ?vnc=1 is noVNC.
  code=$(e2e3_edge m6-v1 "$M6_ORIGIN/vnc.html?autoconnect=1&resize=remote" "header = \"Cookie: $M6_COOKIE\"" "header = \"Origin: $M6_ORIGIN\"")
  # The viewer's own script mentions noVNC in a comment, so the marker of noVNC's page is its container id.
  { [ "$code" = 200 ] && grep -q 'id="screen"' "$work/secrets/m6-v1.body" && ! grep -q 'noVNC_container' "$work/secrets/m6-v1.body"; } ||
    { m6s_red "fallback: /vnc.html is not the viewer page (HTTP $code, title '$(m6s_title m6-v1)')"; return 1; }
  code=$(e2e3_edge m6-v2 "$M6_ORIGIN/vnc.html?vnc=1&autoconnect=1&resize=remote" "header = \"Cookie: $M6_COOKIE\"" "header = \"Origin: $M6_ORIGIN\"")
  { [ "$code" = 200 ] && grep -q 'noVNC_container' "$work/secrets/m6-v2.body" && ! grep -q 'id="screen"' "$work/secrets/m6-v2.body"; } ||
    { m6s_red "fallback: /vnc.html?vnc=1 is not noVNC (HTTP $code, title '$(m6s_title m6-v2)')"; return 1; }
  m1_fact m6-stream "vnc.html=viewer by default (canvas #screen), noVNC with ?vnc=1 (curl)"
  # The streamer stopped: the viewer lands on noVNC by itself.
  m6s_g 60 streamer-stop || { m6s_red "fallback: $(m6s_fail)"; return 1; }
  code=$(e2e3_edge m6-v3 "$M6_ORIGIN/__bbraft/stream/health" "header = \"Cookie: $M6_COOKIE\"" "header = \"Origin: $M6_ORIGIN\"")
  m1_fact m6-stream "health-with-the-streamer-stopped=$code"
  [ "$code" != 200 ] || { m6s_red "fallback: the health still answers 200 with the streamer unit stopped"; return 1; }
  m6s_open "$M6_HOST" 90 || { m6s_g 60 streamer-start || true; return 1; }
  if ! jq -e '.novnc == true and .screen == false and (.href | test("vnc=1"))' <<<"$M6_J" >/dev/null; then
    m6s_g 60 streamer-start || true
    m6s_red "fallback: with the streamer stopped the page is $(jq -c '{href: (.href | sub("\\?.*"; "?...")), screen, novnc}' <<<"$M6_J"), want noVNC at /vnc.html?vnc=1"
    return 1
  fi
  m1_fact m6-stream "fallback=with the streamer stopped the viewer went to /vnc.html?vnc=1 by itself and noVNC loaded"
  m6s_g 60 streamer-start || { m6s_red "fallback: $(m6s_fail)"; return 1; }
  code=$(e2e3_edge m6-v4 "$M6_ORIGIN/__bbraft/stream/health" "header = \"Cookie: $M6_COOKIE\"" "header = \"Origin: $M6_ORIGIN\"")
  [ "$code" = 200 ] || { m6s_red "fallback: the health after the streamer unit started again: HTTP $code, want 200"; return 1; }
}

m6s_loopback() {
  local n bad
  m6s_g 40 listen || { m6s_red "loopback: $(m6s_fail)"; return 1; }
  n=$(grep -c '^M6LISTEN ' "$(m6s_out)" || true)
  bad=$(grep '^M6LISTEN ' "$(m6s_out)" | grep -vc '^M6LISTEN 127\.0\.0\.1:6082' || true)
  m1_fact m6-stream "loopback=$n listener(s) on 6082, $bad not on 127.0.0.1"
  { [ "$n" -ge 1 ] && [ "$bad" = 0 ]; } || { m6s_red "loopback: 6082 listens on more than 127.0.0.1 ($(grep '^M6LISTEN ' "$(m6s_out)" | tr '\n' ' '))"; return 1; }
}

M6_HEALTH=""
M6_CAP=""
M6_HOST=""
M6_ORIGIN=""
M6_COOKIE=""

# ---------------------------------------------------------------------------
stage_m6_stream() {
  e2e_stage "m6-stream"
  m1_begin
  local kit=$M1_OUT/m6skit url hostport
  # --- set-up: the client first (the node is restarted with the forward), then S.
  M6_C=$(e2e5_new m6c small "$(jq -cn --arg d "$M1_DENY" '{ttlSeconds: 14400, env: {BBRAFT_AGENTS_DENY: $d}}')")
  [[ $M6_C == bx_* ]] || e2e_fail "no sandbox id for the client"
  echo "client sandbox $M6_C (small)"
  m6s_forward_on
  e2e2_poll 180 e2e4_answers "$api_key" "$M6_C" || e2e_fail "the client sandbox answers no exec within 180s of the node's restart"
  M6_S=$(e2e5_new m6s "$M1_TYPE" "$(jq -cn --arg d "$M1_DENY" '{ttlSeconds: 14400, env: {BBRAFT_AGENTS_DENY: $d}}')")
  [[ $M6_S == bx_* ]] || e2e_fail "no sandbox id for the streaming sandbox"
  echo "streaming sandbox $M6_S ($M1_TYPE)"
  rm -rf "$kit"
  mkdir -p "$kit"
  m6s_emit_kit "$kit"
  local id
  for id in "$M6_S" "$M6_C"; do
    BBRAFT_API_KEY=$api_key "$B" push "$id" "$kit" --to "$M6_KIT" >"$work/logs/m6-push.out" 2>&1 ||
      e2e_fail "push the kit to $id: $(tail -c 300 "$work/logs/m6-push.out" | e2e_redact)"
  done
  # The desktop of S: the first call starts it, then the URL.
  M5_ID=$M6_S
  m5_view_post m6-first desktop "" >/dev/null
  url=$(m5_view_url desktop "")
  M6_ORIGIN=$(e2e3_url_origin "$url")
  hostport=${M6_ORIGIN#https://}
  M6_HOST=${hostport%%:*}
  [[ $M6_HOST == *-desktop.* ]] || e2e_fail "the desktop URL has an unexpected host name"
  M6_COOKIE=$(e2e3_view_cookie "$url")
  m6s_g 240 prep || e2e_fail "the streaming sandbox's prep: $(m6s_fail)"
  cp "$(m6s_out)" "$work/secrets/m6-vcpus"
  m6s_g 90 load-start || e2e_fail "the load page: $(m6s_fail)"
  m6s_g 60 flip-start || e2e_fail "the flipper: $(m6s_fail)"
  m6s_g 60 flip-check || e2e_fail "the flipper check: $(m6s_fail)"
  m1_fact m6-stream "cursor=the stream draws the pointer (ffmpeg x11grab draw_mouse default): $(grep -m1 '^M6 cursor_probe' "$(m6s_out)" | cut -c4-); samples of the flipper's colour are taken at (900,600), inside the flipper and away from the pointer"
  m6s_c 60 check || e2e_fail "the client's tools: $(m6s_fail)"
  local port=443
  [ "$hostport" = "$M6_HOST" ] || port=${hostport##*:}
  m6s_c 90 relay-start "$M6_HOST" "$port" "$M4_GW" || e2e_fail "the client's relay: $(m6s_fail)"
  m1_fact m6-stream "set-up=client leg: a TLS terminator on 127.0.0.1:$port to the node's forward (the only test-only part), the desktop URL opened as a browser opens it"
  # --- the checks, cheap first; the first red ends the stage.
  if m6s_gates && m6s_viewer && m6s_input && m6s_restart && m6s_loss && m6s_fallback && m6s_loopback; then
    echo "every m6-stream check is green"
  fi
  m6s_c 30 browser-stop || true
  m6s_g 40 stop || true
  m6s_cleanup
  m1_end
}
