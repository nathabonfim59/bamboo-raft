# shellcheck shell=bash
# Phase 6, milestone 5: the desktop, the browser-only view, the recorder and computer use in every harness, end to
# end. Sourced by e2e-p6.sh (never run on its own): it uses that script's helpers (m1_*, m2c_http) and those of the
# libraries it sources (e2e3_curl, e2e3_edge, e2e3_view_cookie, e2e3_wsprobe, e2e5_new, ...).
#
# m5-desktop (bound 11210 s, the sum of its steps' limits). One sandbox of its own (BBRAFT_AGENTS_DENY=claude, the
# kit, a scripted mock unit on 127.0.0.1:18095 and a page server on 18096, both in the sandbox); Claude Code never runs.
#   set-up (480): the sandbox, the kit (llmmock, the guest scripts, images/chromium_sandbox_test.sh), the mock unit.
#   1 image (300): /opt/chromium's binary, no chrome-sandbox, no setuid or setgid file under /opt/chromium, the
#     bbraft-chromium AppArmor profile loaded (read as root), images/chromium_sandbox_test.sh as the user (PASS lines,
#     no FAIL or SKIP), chromium --version, DISPLAY=:0 in a login shell, and the desktop unit not running before any
#     request.
#   2 desktop (450): POST desktop -> provisioning, then a URL with #token= and no _token; through the edge the
#     bootstrap page (no-store, no-referrer, a CSP), POST /__bbraft/open with the ticket -> 204 and a __Host-
#     bbraft_view cookie (HttpOnly, SameSite=Strict, Secure, no Domain), vnc.html with the cookie 200 and without 401,
#     the websocket upgrade with the cookie 101 (RFB banner); a ticket older than 10 minutes is refused for opening
#     (the edge's window is a constant with no flag, so the stage ages ONE ticket in Postgres: view_open_tickets.
#     issued_at set 11 minutes back, one row asserted, then POST open -> 401); ?_token= 410; a desktop ticket
#     posted to the browser host 401.
#   3 browser (600): POST /api/bbraft/sandboxes/ID/browser with no profile, then with chromeProfileDir
#     /home/user/profiles/a, both opened through the edge as above; in the guest Xvfb :1, chromium on DISPLAY=:1 with
#     --user-data-dir=/home/user/profiles/a, x11vnc with -noclipboard -nosetclipboard, port 6081 on 127.0.0.1 only,
#     both views at once; a bad profile (/etc/x, relative, a newline) 400 invalid_chrome_profile_dir; bbraft browser
#     ID --json.
#   4 recorder (240): bbraft-record-desktop start/status/stop over 5 s; the file is read back through
#     GET /files (base64) and equals the guest's copy by sha256; ffprobe in the guest says h264 and about 5 s;
#     ascii-record-desktop status works.
#   5 computer use (8720): for each harness of M5_HARNESSES (default: codex opencode pi prime kimi mistral; Claude Code
#     never): bbraft-agents install (900 s), one that does not install gets a SKIP line with the reason; the harness's
#     provider config pointed at the stage's mock (the m0 library's setup_h), the desktop stopped, a prompt that makes
#     the mock call get_screen_size (the tool is picked from the request's tools array by name, so a wrong wire name
#     shows as "not offered" with the offered names, never a hang; Prime Agent runs a python_repl that speaks MCP to
#     the server). Asserted: the tool result (1568 and 882) is in the next request, the tool is offered exactly once
#     (a harness that loads the server twice fails), the desktop unit is active afterwards, and the harness's
#     registration file has one `computer` entry that runs /usr/local/bin/bbraft-guest mcp computer. Then, on one
#     harness (opencode, else the first that ran): get_desktop_state (a PNG or the window list in the result),
#     launch_app xterm, type_text and press_key Return (the typed command makes a file), clipboard_write and
#     clipboard_read (xclip agrees), browser_navigate to a loopback page and get_browser_state (its title), port 9222
#     listening on 127.0.0.1 only, kill_app chromium (the 9222 browser is gone).
#   6 local route (120): as the user POST /local/desktop on the guest socket 200, as nobody 403, bbraft-guest mcp
#     computer as root exits 1; afterwards no xdotool or ffmpeg is left running.
#   delete (300).

M5_KIT=/home/user/m5kit
M5_MOCK_PORT=18095
M5_WWW_PORT=18096
M5_TITLE=m5-page-title-q7x2
M5_CLIP=m5-clip-5d1e
M5_HARNESSES_DEFAULT="codex opencode pi prime kimi mistral"
M5_ID=""

m5_g() { # SECONDS SUB ARGS...: m5g.sh in the stage's sandbox; its M1FAIL lines and a bad exit count as failures
  local secs=$1 rc=0 n
  shift
  m1_x "$secs" bash "$M5_KIT/m5g.sh" "$@" || rc=$?
  n=$(grep -c 'M1FAIL ' "$M1_CALL" || true)
  M1_FAILS=$((M1_FAILS + n))
  if [ "$rc" != 0 ]; then
    M1_FAILS=$((M1_FAILS + 1))
    m1_say "M1FAIL m5-desktop m5g.sh $1 exited $rc"
  fi
}
m5_in() { m1_in bash "$M5_KIT/m5g.sh" "$@"; } # SUB ARGS...: m5g.sh's standard output (for values)
m5_v() { { grep '^M5V ' || true; } | tr ' ' '\n' | sed -n "s/^$1=//p" | tail -n 1; } # KEY < OUTPUT

# m5_view_post NAME KIND BODYFILE: asks for the view; prints the status. The answer stays in secrets/NAME.body.
m5_view_post() {
  case $2 in
    desktop) m2c_http "$1" POST "/api/v1/sandboxes/$M5_ID/desktop?vnc=1" ;;
    browser) m2c_http "$1" POST "/api/bbraft/sandboxes/$M5_ID/browser" "$3" ;;
  esac
}
# m5_view_ready KIND BODYFILE: the view answers its URL (secrets/m5-url.body).
m5_view_ready() {
  [ "$(m5_view_post m5-url "$1" "${2:-}")" = 200 ] &&
    jq -e --arg t "$1.url" --arg k "$1Url" '.type == $t and ((.[$k] // "") != "")' "$work/secrets/m5-url.body" >/dev/null
}
# m5_view_url KIND BODYFILE: a fresh URL of the view (a new ticket); the stage ends when there is none in 180 s.
m5_view_url() {
  local url
  e2e2_poll 180 m5_view_ready "$1" "${2:-}" || e2e_fail "POST $1 gave no URL within 180s"
  url=$(jq -r --arg k "$1Url" '.[$k]' "$work/secrets/m5-url.body")
  [[ $url == *"#token="* && $url != *_token* ]] || e2e_fail "the $1 URL has no ticket in its fragment, or has a _token"
  e2e3_secret "$(e2e3_url_ticket "$url")" 40
  printf '%s\n' "$url"
}
# m5_open ORIGIN TICKET NAME: POST /__bbraft/open as the bootstrap page does; prints the status.
m5_open() {
  e2e3_edge "$3" "$1/__bbraft/open" 'request = "POST"' "data = \"$2\"" 'header = "Content-Type: text/plain"' \
    "header = \"Origin: $1\""
}

# m5_view_checks KIND URL: the gate of a view through the edge, as a browser meets it.
m5_view_checks() {
  local kind=$1 url=$2 base origin host cookie hdr log=$work/logs/m5-ws-$1
  base=$(e2e3_url_base "$url")
  origin=$(e2e3_url_origin "$url")
  host=${origin#https://}
  e2e3_expect 200 m5-boot "$base" 'header = "Sec-Fetch-Mode: navigate"' 'header = "Accept: text/html"'
  e2e3_body_has m5-boot "/__bbraft/open"
  [ "$(e2e3_header m5-boot referrer-policy)" = no-referrer ] || m1_bad m5-desktop "$kind: the bootstrap page sets no Referrer-Policy: no-referrer"
  [[ $(e2e3_header m5-boot cache-control) == *no-store* ]] || m1_bad m5-desktop "$kind: the bootstrap page is not Cache-Control: no-store"
  [ -n "$(e2e3_header m5-boot content-security-policy)" ] || m1_bad m5-desktop "$kind: the bootstrap page has no Content-Security-Policy"
  cookie=$(e2e3_view_cookie "$url")
  hdr=$(e2e3_header open set-cookie)
  [[ $hdr != *[Dd]omain=* ]] || m1_bad m5-desktop "$kind: the view cookie has a Domain attribute (not host-only)"
  m1_fact m5-desktop "$kind-cookie=__Host-bbraft_view HttpOnly SameSite=Strict Secure host-only"
  e2e3_expect 200 m5-vnc "$base" "header = \"Cookie: $cookie\""
  grep -qi novnc "$work/secrets/m5-vnc.body" || m1_bad m5-desktop "$kind: vnc.html is not noVNC"
  e2e3_expect 401 m5-vnc-nocookie "$base"
  printf '/websockify\n' >"$work/secrets/ws.request"
  printf '%s\n' "$cookie" >"$work/secrets/ws.cookie"
  if e2e3_wsprobe "$host" "$origin" -cookie-file "$work/secrets/ws.cookie" -banner $'RFB 003.008\n' -timeout 15s \
    >"$log.out" 2>"$log.err" && grep -q '^101 ' "$log.out" && grep -q '^banner "RFB 003.008' "$log.out"; then
    m1_fact m5-desktop "$kind-websocket=101 banner RFB 003.008"
  else
    m1_bad m5-desktop "$kind: the websocket with the cookie: no 101 and RFB banner ($(head -c 200 "$log.err" | e2e_redact))"
  fi
  m1_fact m5-desktop "$kind-vnc=200 with the cookie, 401 without"
}

# m5_age_ticket TICKET: the ticket's row issued 11 minutes ago; exactly one row must change.
m5_age_ticket() {
  local h n
  h=$(printf %s "$1" | sha256sum | cut -d' ' -f1)
  n=$(e2e2_sql "WITH u AS (UPDATE public.view_open_tickets SET issued_at = now() - interval '11 minutes' WHERE ticket_sha256 = decode(:'h', 'hex') AND sandbox_id = :'id' RETURNING 1) SELECT count(*) FROM u" -v h="$h" -v id="$M5_ID")
  [ "$n" = 1 ] || e2e_fail "aging the ticket changed $n rows, want 1 (is the ticket's row not the sha256 of the ticket string?)"
}

# m5_bad_profile NAME PATH: the browser endpoint refuses the profile directory (400 invalid_chrome_profile_dir).
m5_bad_profile() {
  local f=$work/secrets/m5-bad.req code
  jq -cn --arg p "$2" '{chromeProfileDir: $p}' >"$f"
  code=$(m5_view_post "m5-bad-$1" browser "$f")
  if [ "$code" = 400 ] && [ "$(jq -r '.code // empty' "$work/secrets/m5-bad-$1.body")" = invalid_chrome_profile_dir ]; then
    m1_fact m5-desktop "bad-profile[$1]=400 invalid_chrome_profile_dir"
  else
    m1_bad m5-desktop "bad profile ($1): HTTP $code $(jq -r '.code // empty' "$work/secrets/m5-bad-$1.body" 2>/dev/null), want 400 invalid_chrome_profile_dir"
  fi
}

# m5_prompt MARKER TEXT PROVIDER MODEL: a new conversation; the run must finish. Sets M5_PROMPT to its id.
M5_PROMPT=""
m5_prompt() {
  local rc=0
  local -a model=()
  [ -z "$4" ] || model=(--model "$4")
  m1_cli 300 prompt "$M5_ID" --provider "$3" "${model[@]}" --new --json "$1 $2" || rc=$?
  M5_PROMPT=$(m1_queued promptId)
  if [ "$rc" != 0 ]; then
    m1_bad m5-desktop "$3: the prompt $1 did not finish (exit $rc)"
    [ -z "$M5_PROMPT" ] || m1_diag_run "$M5_ID" "$M5_PROMPT" || true
    return 1
  fi
}

m5_model() {
  case $1 in
    opencode | pi) printf '%s\n' "$M1_MODEL" ;;
    kimi | mistral) echo "" ;; # the merge's default model
    *) echo mock-model ;;
  esac
}

# m5_harness H: install, point at the mock, one get_screen_size prompt, its checks.
m5_harness() {
  local h=$1 mark n rec reason out fails0=$M1_FAILS
  mark=M5GSS-${h^^}
  m1_x 900 bash "$M5_KIT/m5g.sh" install "$h" || true
  # M1_CALL is the exec's NDJSON: the guest's lines are inside JSON strings, so they are read decoded.
  out=$(m3r_call_stdout || true)
  if ! grep -q '^M5V installed=yes' <<<"$out"; then
    reason=$({ grep '^M5V reason=' <<<"$out" || true; } | tail -n 1 | cut -c1-300)
    m1_fact m5-desktop "SKIP $h: not installed (${reason:-no reason printed})"
    return 0
  fi
  m5_g 120 cfg "$h"
  m5_g 60 desktop-stop
  rec=$(m5_in reccount | tr -d '\n ')
  m5_prompt "$mark" "call the get_screen_size tool of the computer server and report its answer." "$h" "$(m5_model "$h")" || return 0
  n=$(m5_in seen "$rec" "+$mark" +1568 +882 | tr -d '\n ')
  m1_fact m5-desktop "$h-screen_size_results=$n"
  if [ "${n:-0}" -lt 1 ]; then
    m1_bad m5-desktop "$h: no request after the tool call holds the 1568x882 result"
    m5_g 30 shape "$mark"
  fi
  case $h in
    prime) ;;
    mistral)
      # Vibe cannot declare MCP tools: it reaches them from run_typescript programs (tools.<group>.<function>), so the
      # result is programmatic. The names search_tool_functions returned are printed so the log shows the real group.
      m1_fact m5-desktop "mistral-mode=programmatic (search_tool_functions, then run_typescript: tools.mcp_computer.get_screen_size)"
      m5_g 60 vibe-offered "$mark"
      ;;
    *) m5_g 60 offered "$mark" "$h" ;;
  esac
  m5_g 30 desktop-active
  m5_g 30 reg "$h"
  [ "$M1_FAILS" != "$fails0" ] || M5_OK+=("$h")
}

# m5_chain H: get_desktop_state ... kill_app on one harness.
m5_chain() {
  local h=$1 rec n typed clip mark=M5FULL-${1^^}
  m5_g 60 desktop-stop
  rec=$(m5_in reccount | tr -d '\n ')
  m5_prompt "$mark" "drive the desktop with the computer server's tools, one after the other." "$h" "$(m5_model "$h")" || return 0
  n=$(m5_in seen "$rec" "+$mark" +iVBORw0KGgo | tr -d '\n ')
  [ "${n:-0}" -ge 1 ] || n=$(m5_in seen "$rec" "+$mark" +windows | tr -d '\n ')
  m1_fact m5-desktop "chain-desktop_state_results=$n"
  [ "${n:-0}" -ge 1 ] || m1_bad m5-desktop "chain: no request holds a PNG or the window list of get_desktop_state"
  n=$(m5_in seen "$rec" "+$mark" "+$M5_TITLE" | tr -d '\n ')
  m1_fact m5-desktop "chain-browser_title_results=$n"
  [ "${n:-0}" -ge 1 ] || m1_bad m5-desktop "chain: no request holds the page title $M5_TITLE (browser_navigate, get_browser_state)"
  m5_g 60 chain-checks
  # The browser tools started Chromium on 9222; it is gone after kill_app.
  m5_prompt M5KILL "kill the chromium process." "$h" "$(m5_model "$h")" || return 0
  m5_g 60 chromium-gone
}

# m5_check_download CODE BODYFILE: the recording read back through GET /files equals the guest's file.
m5_check_download() {
  local code=$1 body=$2 mp4=$work/secrets/m5-rec.mp4 gsha gsize dsha dsize head12 want
  want=$(m5_in rec-sha)
  gsha=$(m5_v sha <<<"$want")
  gsize=$(m5_v size <<<"$want")
  if [ "$code" != 200 ]; then
    m1_bad m5-desktop "GET /files of the recording: HTTP $code, code=$(jq -r '.code // empty' "$body" 2>/dev/null | head -c 60), the guest's file has $gsize bytes"
    return 0
  fi
  jq -r '.content // empty' "$body" 2>/dev/null | base64 -d >"$mp4" 2>/dev/null || true
  dsha=$(sha256sum <"$mp4" | cut -d' ' -f1)
  dsize=$(stat -c %s "$mp4")
  head12=$(od -An -tx1 -N12 "$mp4" | tr -d '\n')
  m1_fact m5-desktop "recording-download: answer type=$(jq -r '.type // "?"' "$body" 2>/dev/null) encoding=$(jq -r '.encoding // "?"' "$body" 2>/dev/null) size_field=$(jq -r '.size // "?"' "$body" 2>/dev/null) decoded_bytes=$dsize guest_bytes=$gsize sha256 download=${dsha:0:12} guest=${gsha:0:12} first12=$head12"
  # An MP4 starts with a box: 4 size bytes, then "ftyp" (66 74 79 70).
  if [ "$dsha" = "$gsha" ] && [ "$dsize" = "$gsize" ] && [[ $head12 == *" 66 74 79 70"* ]]; then
    m1_fact m5-desktop "recording-download=$dsize bytes, the guest's sha256, an MP4"
  else
    m1_bad m5-desktop "the downloaded recording is not the guest's file or not an MP4 (see recording-download above)"
  fi
  rm -f "$mp4"
}

stage_m5_desktop() {
  e2e_stage "m5-desktop"
  m1_begin
  local id i h url url2 url3 ticket origin code f=$work/secrets/m5-body.req
  local -a want
  M5_OK=()
  # --- set-up
  # The credentials of codex, kimi and mistral are the sandbox's own variables (the way docs/integrated-agents.md
  # configures a harness without a profile): the agent server's config merge turns each key and base URL into the
  # harness's provider. Codex's key has the shape of a proxy placeholder, so that the merge gives it the custom
  # provider without websockets (plain POST /responses, which the mock serves). All values are dummies.
  local mockurl=http://127.0.0.1:$M5_MOCK_PORT/openai/v1 phkey="bbraft_ai_$(printf 'A%.0s' {1..43})"
  id=$(e2e5_new m5 "$M1_TYPE" "$(jq -cn --arg d "$M1_DENY" --arg u "$mockurl" --arg ph "$phkey" \
    '{ttlSeconds: 21600, env: {BBRAFT_AGENTS_DENY: $d, OPENAI_API_KEY: $ph, OPENAI_BASE_URL: $u,
      MOONSHOT_API_KEY: "sk-m5-moonshot-dummy", MOONSHOT_BASE_URL: $u, MISTRAL_API_KEY: "sk-m5-mistral-dummy", MISTRAL_BASE_URL: $u}}')")
  [[ $id == bx_* ]] || e2e_fail "no sandbox id"
  M5_ID=$id
  echo "sandbox $id for the desktop, created with BBRAFT_AGENTS_DENY=$M1_DENY"
  mkdir -p "$M1_OUT/m5kit"
  m5_emit_kit "$M1_OUT/m5kit"
  BBRAFT_API_KEY=$api_key "$B" push "$id" "$M1_OUT/kit" --to "$M1_GUEST" >"$work/logs/m5-push.out" 2>&1 ||
    e2e_fail "push the kit: $(tail -c 300 "$work/logs/m5-push.out" | e2e_redact)"
  BBRAFT_API_KEY=$api_key "$B" push "$id" "$M1_OUT/m5kit" --to "$M5_KIT" >"$work/logs/m5-push2.out" 2>&1 ||
    e2e_fail "push the m5 kit: $(tail -c 300 "$work/logs/m5-push2.out" | e2e_redact)"
  M1_TARGET=$id
  m1_x 60 chmod +x "$M1_GUEST/llmmock" "$M5_KIT/m5g.sh" "$M5_KIT/m5mcp.py" "$M5_KIT/chromium_sandbox_test.sh" || e2e_fail "chmod in the sandbox"
  m5_g 120 mock-prepare
  [ "$M1_FAILS" = 0 ] || e2e_fail "the set-up inside the sandbox failed: see the M1FAIL lines above"
  for ((i = 0; i < 120; i++)); do
    [ "$(e2e2_sql "SELECT count(*) FROM public.agent_runners WHERE sandbox_id=:'id'" -v id="$id")" = 1 ] && break
    sleep 1
  done
  [ "$(e2e2_sql "SELECT count(*) FROM public.agent_runners WHERE sandbox_id=:'id'" -v id="$id")" = 1 ] ||
    e2e_fail "the agent server of $id did not say hello within 120s"

  # --- 1 image
  m5_g 300 image

  # --- 2 desktop. The first call starts it and answers provisioning, always.
  code=$(m5_view_post m5-desktop-first desktop "")
  [ "$code" = 200 ] || e2e_fail "the first POST desktop: HTTP $code"
  jq -e '.type == "desktop.provisioning" and .provisioning == true and (has("desktopUrl") | not)' "$work/secrets/m5-desktop-first.body" >/dev/null ||
    m1_bad m5-desktop "the first desktop answer is not desktop.provisioning without a URL"
  url=$(m5_view_url desktop "")
  m1_fact m5-desktop "desktop-url=fragment ticket (len $(e2e3_url_ticket "$url" | tr -d '\n' | wc -c)), no _token"
  m5_view_checks desktop "$url"
  origin=$(e2e3_url_origin "$url")
  e2e3_expect 410 m5-old-token "$(e2e3_url_base "$url")?_token=0123456789abcdef"
  m1_fact m5-desktop "desktop-old-token-form=410"
  # A desktop ticket opens nothing on the browser host.
  url3=$(m5_view_url desktop "")
  ticket=$(e2e3_url_ticket "$url3")
  code=$(m5_open "${origin/-desktop./-browser.}" "$ticket" m5-cross)
  m1_fact m5-desktop "desktop-ticket-on-browser-host=$code"
  [ "$code" = 401 ] || m1_bad m5-desktop "a desktop ticket on the browser host: HTTP $code, want 401"
  # The 10 minutes: no flag moves the edge's window, so one ticket is aged in the database.
  url2=$(m5_view_url desktop "")
  ticket=$(e2e3_url_ticket "$url2")
  m5_age_ticket "$ticket"
  code=$(m5_open "$origin" "$ticket" m5-aged)
  m1_fact m5-desktop "desktop-ticket-aged-11min-open=$code"
  [ "$code" = 401 ] || m1_bad m5-desktop "a ticket 11 minutes old opened the desktop: HTTP $code, want 401"

  # --- 3 browser
  echo '{}' >"$f"
  url=$(m5_view_url browser "$f")
  m5_view_checks browser "$url"
  jq -cn '{chromeProfileDir: "/home/user/profiles/a"}' >"$f"
  m1_say "wait: the browser view restarts on the profile /home/user/profiles/a"
  url=$(m5_view_url browser "$f")
  m5_view_checks browser "$url"
  m5_g 120 browser-facts
  m5_bad_profile etc /etc/x
  m5_bad_profile relative profiles/a
  m5_bad_profile newline $'/home/user/a\nb'
  m1_cli 200 browser "$id" --json --wait 3m || m1_bad m5-desktop "bbraft browser --json exited $?"
  url=$(jq -r 'select(.browserUrl != null) | .browserUrl' "$M1_CALL" | tail -n 1)
  if [[ $url == *"#token="* && $url != *_token* ]]; then
    e2e3_secret "$(e2e3_url_ticket "$url")" 40
    m1_fact m5-desktop "cli-browser-url=fragment ticket"
  else
    m1_bad m5-desktop "bbraft browser --json printed no browser URL with a fragment ticket"
  fi

  # --- 4 recorder
  m5_g 120 record
  code=$(m2c_http m5-rec GET "/api/v1/sandboxes/$id/files?path=/home/user/rec.mp4&encoding=base64")
  m5_check_download "$code" "$work/secrets/m5-rec.body"

  # --- 5 computer use
  read -ra want <<<"${M5_HARNESSES:-$M5_HARNESSES_DEFAULT}"
  for h in "${want[@]}"; do
    case $h in
      codex | opencode | pi | prime | kimi | mistral) m5_harness "$h" ;;
      *) m1_bad m5-desktop "M5_HARNESSES names '$h': the values are codex opencode pi prime kimi mistral" ;;
    esac
  done
  # The chain needs a harness whose tool calls reach every tool; Prime's python_repl path covers get_screen_size only.
  h=""
  for i in "${M5_OK[@]}"; do
    [ "$i" != prime ] || continue
    h=$i
    break
  done
  if [ -z "$h" ]; then
    m1_fact m5-desktop "SKIP chain: no harness other than Prime passed the get_screen_size check (passed: ${M5_OK[*]:-none})"
  else
    m1_fact m5-desktop "chain-harness=$h"
    m5_chain "$h"
  fi

  # --- 6 local route
  m5_g 120 local-route

  M1_TARGET=""
  e2e2_delete "$id"
  m1_end
}

# ---------------------------------------------------------------------------
# The kit: m5g.sh runs inside the sandbox as its user.
# ---------------------------------------------------------------------------
m5_emit_kit() { # DIR
  cp "$m1_here/../../images/chromium_sandbox_test.sh" "$1/chromium_sandbox_test.sh" ||
    e2e_fail "images/chromium_sandbox_test.sh is missing"
  cat >"$1/m5mcp.py" <<'M5KIT_MCP'
#!/usr/bin/env python3
"""m5mcp.py TOOL: calls one tool (no arguments) of `bbraft-guest mcp computer` over stdio and prints the JSON-RPC answer."""
import json
import subprocess
import sys

p = subprocess.Popen(["/usr/local/bin/bbraft-guest", "mcp", "computer"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)


def send(msg):
    p.stdin.write(json.dumps(msg) + "\n")
    p.stdin.flush()


send({"jsonrpc": "2.0", "id": 1, "method": "initialize",
      "params": {"protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": {"name": "m5", "version": "0"}}})
p.stdout.readline()
send({"jsonrpc": "2.0", "method": "notifications/initialized"})
send({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": sys.argv[1], "arguments": {}}})
print(p.stdout.readline().strip())
p.stdin.close()
p.wait(10)
M5KIT_MCP
  cat >"$1/m5g.sh" <<'M5KIT_GUEST'
#!/usr/bin/env bash
# m5g.sh: the part of e2e-p6-m5.sh that runs inside the sandbox, as its normal user.
#   m5g.sh mock-prepare | image | install H | cfg H | desktop-stop | desktop-active | reccount | seen SINCE +MARK... |
#          offered MARK | reg H | browser-facts | record | rec-sha | chain-checks | chromium-gone | local-route
# A fact is "M1 m5-desktop key=value" (values for the host: "M5V key=value"); a failed check is "M1FAIL m5-desktop why".
set -uo pipefail

HOME=${HOME:-/home/user}
export HOME
KIT=$HOME/m5kit
# p6-m0.sh's library: find_bin, bin_of, setup_h (the harnesses' provider config), do_repo.
# shellcheck source=/dev/null
. "$HOME/m0kit/m0lib.sh"
MOCK=http://127.0.0.1:18095
M5REC=$KIT/m5.rec
TITLE=m5-page-title-q7x2
CLIP=m5-clip-5d1e

p() { printf 'M1 m5-desktop %s\n' "$*"; }
f() { printf 'M1FAIL m5-desktop %s\n' "$*"; }
v() { printf 'M5V %s\n' "$*"; }
chk() { # DESC CMD...
  local d=$1
  shift
  if "$@" >/dev/null 2>&1; then p "check[$d]=ok"; else f "$d"; fi
}
listen_addrs() { ss -ltnH "sport = :$1" 2>/dev/null | awk '{ print $4 }' | sort -u | tr '\n' ' '; } # PORT

do_mock_prepare() {
  mkdir -p "$KIT/www"
  printf '<!doctype html><html><head><title>%s</title></head><body>m5 page</body></html>\n' "$TITLE" >"$KIT/www/m5.html"
  cat >"$KIT/m5.json" <<EOF
{"matchAnyUser": true, "scripts": [
  {"match": "M5GSS-PRIME", "steps": [
    {"tool": "python_repl", "input": {"code": "import subprocess\nprint(subprocess.run(['python3', '$KIT/m5mcp.py', 'get_screen_size'], capture_output=True, text=True, timeout=120).stdout)"}},
    {"text": "m5 prime done"}]},
  {"match": "M5GSS-MISTRAL", "steps": [
    {"tool": "search_tool_functions", "input": {"mode": "best_match", "query": "screen size"}, "fallbackText": "M5-NOT-OFFERED"},
    {"tool": "run_typescript", "input": {"code": "return await tools.mcp_computer.get_screen_size({});"}},
    {"text": "m5 vibe done"}]},
  {"match": "M5GSS", "steps": [
    {"computer": "get_screen_size", "fallbackText": "M5-NOT-OFFERED"},
    {"text": "m5 get_screen_size done"}]},
  {"match": "M5FULL", "steps": [
    {"computer": "get_desktop_state", "fallbackText": "M5-NOT-OFFERED"},
    {"computer": "launch_app", "input": {"app": "xterm"}},
    {"computer": "type_text", "input": {"text": "touch $HOME/m5-typed"}, "sleepMs": 4000},
    {"computer": "press_key", "input": {"key": "Return"}},
    {"computer": "clipboard_write", "input": {"text": "$CLIP"}, "sleepMs": 3000},
    {"computer": "clipboard_read"},
    {"computer": "browser_navigate", "input": {"url": "http://127.0.0.1:18096/m5.html"}},
    {"computer": "get_browser_state"},
    {"text": "m5 chain done"}]},
  {"match": "M5KILL", "steps": [
    {"computer": "kill_app", "input": {"name": "chromium"}, "fallbackText": "M5-NOT-OFFERED"},
    {"text": "m5 kill done"}]},
  {"steps": [{"text": "m5 plain answer"}]}
]}
EOF
  : >"$M5REC"
  sudo tee /etc/systemd/system/m5mock.service >/dev/null <<EOF
[Unit]
Description=e2e-p6 m5 scripted mock LLM

[Service]
User=$(id -un)
ExecStart=$HOME/m0kit/llmmock -addr 127.0.0.1:18095 -script $KIT/m5.json -record $M5REC -record-bodies
Restart=always
RestartSec=1

[Install]
WantedBy=multi-user.target
EOF
  sudo tee /etc/systemd/system/m5www.service >/dev/null <<EOF
[Unit]
Description=e2e-p6 m5 page server

[Service]
User=$(id -un)
ExecStart=/usr/bin/python3 -I -m http.server 18096 --bind 127.0.0.1 --directory $KIT/www
Restart=always

[Install]
WantedBy=multi-user.target
EOF
  sudo systemctl daemon-reload || { f "systemctl daemon-reload failed"; return 0; }
  sudo systemctl enable --now m5mock.service m5www.service >/dev/null 2>&1 || { f "the mock or page unit does not start"; return 0; }
  local i code=000
  for i in $(seq 1 50); do
    code=$(curl -s -o /dev/null --max-time 2 -w '%{http_code}' -H "Authorization: Bearer $KEY" "$MOCK/openai/v1/models" 2>/dev/null) || code=000
    [ "$code" = 200 ] && break
    sleep 0.2
  done
  p "mock_unit_models_status=$code"
  [ "$code" = 200 ] || f "the mock answers $code, not 200"
  code=000
  for i in $(seq 1 50); do
    code=$(curl -s -o "$KIT/m5.page" --max-time 2 -w '%{http_code}' http://127.0.0.1:18096/m5.html 2>/dev/null) || code=000
    [ "$code" = 200 ] && break
    sleep 0.2
  done
  p "page_server_status=$code"
  if [ "$code" = 200 ] && grep -q "$TITLE" "$KIT/m5.page"; then
    p "check[the page server serves the title]=ok"
  else
    f "the page server serves the title: HTTP $code, m5www is $(systemctl is-active m5www.service 2>&1); journal: $(sudo journalctl -u m5www.service -n 8 --no-pager 2>&1 | tail -n 8 | cut -c1-160 | tr '\n' '|')"
  fi
  # The claude rule's second line, as the m1 stages have it.
  if [ -f /usr/local/share/bbraft/agents/claude.sh ] && ! grep -q 'e2e-p6 stub' /usr/local/share/bbraft/agents/claude.sh; then
    sudo tee /usr/local/share/bbraft/agents/claude.sh >/dev/null <<'EOF'
#!/bin/sh
# e2e-p6 stub: the claude install is refused on test machines.
echo "e2e-p6 stub: the claude install is refused on test machines" >&2
touch /tmp/m1-claude-install-attempted
exit 1
EOF
    sudo chmod 0755 /usr/local/share/bbraft/agents/claude.sh
  fi
  rm -f /tmp/m1-claude-install-attempted
  do_repo >/dev/null 2>&1
}

do_image() {
  local out rc=0 st disp
  chk "/opt/chromium's binary is executable" test -x /opt/chromium/usr/lib/chromium/chromium
  chk "no chrome-sandbox" test ! -e /opt/chromium/usr/lib/chromium/chrome-sandbox
  chk "no setuid or setgid file under /opt/chromium" test -z "$(find /opt/chromium \( -perm -4000 -o -perm -2000 \) -print -quit 2>/dev/null)"
  chk "the bbraft-chromium AppArmor profile is loaded" sudo grep -q 'bbraft-chromium' /sys/kernel/security/apparmor/profiles
  out=$(timeout 120 bash "$KIT/chromium_sandbox_test.sh" 2>&1) || rc=$?
  p "chromium_sandbox_test exit=$rc passes=$(printf '%s\n' "$out" | grep -c '^PASS') last=$(printf '%s\n' "$out" | tail -n 2 | tr '\n' '|' | cut -c1-200)"
  # SKIP of the root-only profile list is expected as the user (the profile is checked above, as root).
  if [ "$rc" != 0 ] || ! printf '%s\n' "$out" | grep -q 'all checks passed' || printf '%s\n' "$out" | grep -q '^FAIL\|^SKIP .* is not installed'; then
    f "images/chromium_sandbox_test.sh did not pass (exit $rc): $(printf '%s\n' "$out" | tail -n 5 | tr '\n' '|' | cut -c1-300)"
  fi
  p "chromium_version=$(timeout 30 chromium --version 2>&1 | head -n 1 | cut -c1-80)"
  disp=$(bash -lc 'printf %s "${DISPLAY-unset}"' 2>/dev/null)
  p "login_shell_DISPLAY=$disp"
  [ "$disp" = ":0" ] || f "DISPLAY in a login shell is '$disp', want :0"
  st=$(systemctl is-active bbraft-desktop.service 2>/dev/null || true)
  p "desktop_unit_before_any_request=$st"
  [ "$st" != active ] && [ "$st" != activating ] || f "the desktop unit is $st before anyone asked for it"
  chk "ffprobe, xdotool, xclip and ffmpeg are in the image" bash -c 'command -v ffprobe xdotool xclip ffmpeg'
}

# h0 H: the name p6-m0.sh's library knows the harness by (Mistral's binary is vibe).
h0() { if [ "$1" = mistral ]; then echo vibe; else echo "$1"; fi; }

do_install() {
  local h=$1 rc=0 log=$HOME/m5-install-$1.log
  if find_bin "$(h0 "$h")" >/dev/null 2>&1; then
    p "$h-install=already there"
    v "installed=yes"
    return 0
  fi
  timeout --kill-after=10 880 bbraft-agents install "$h" >"$log" 2>&1 || rc=$?
  if find_bin "$(h0 "$h")" >/dev/null 2>&1; then
    p "$h-install=exit $rc, binary found"
    v "installed=yes"
  else
    v "reason=bbraft-agents install $h exit $rc: $(tail -n 3 "$log" | tr '\n' '|' | cut -c1-200)"
    v "installed=no"
  fi
}

# cfg H: the harness's provider config pointed at the stage's mock (the m0 library's, kimi's protocol as the m1 stages have it).
do_cfg() {
  local h=$1
  case $h in
    codex | kimi | mistral)
      # Nothing is written here: the agent server's merge builds the provider from the sandbox's own key and base URL.
      p "$h-config=from the sandbox environment through the agent server's merge (no file written by the stage)"
      return 0
      ;;
  esac
  setup_h "$h" || { f "$h: setup_h found no binary"; return 0; }
  p "$h-config=pointed at the stage mock ($CFG_NOTE)"
}

do_desktop_stop() {
  local i st
  sudo systemctl stop bbraft-desktop.service 2>/dev/null
  for i in 1 2 3 4 5 6 7 8 9 10; do
    st=$(systemctl is-active bbraft-desktop.service 2>/dev/null || true)
    [ "$st" = inactive ] || [ "$st" = failed ] && break
    sleep 1
  done
  pkill -u "$(id -u)" -x xterm 2>/dev/null
  [ "$st" = inactive ] || [ "$st" = failed ] || f "the desktop unit is '$st' after the stop, want inactive"
  p "desktop_stopped=$st"
}
do_desktop_active() {
  local st
  st=$(systemctl is-active bbraft-desktop.service 2>/dev/null || true)
  p "desktop_unit_after_the_tool=$st"
  [ "$st" = active ] || f "the desktop unit is '$st' after the tool call, want active (the server must start it on demand)"
}

do_reccount() { if [ -f "$M5REC" ]; then wc -l <"$M5REC" | tr -d ' '; else echo 0; fi; }

# seen SINCE +MARK...: the answered (200) requests after line SINCE whose body holds every MARK.
do_seen() {
  local since=$1 a
  local -a want=()
  shift
  for a in "$@"; do want+=("${a#+}"); done
  [ -f "$M5REC" ] || { echo 0; return 0; }
  tail -n +$((since + 1)) "$M5REC" | jq -s --argjson w "$(printf '%s\n' "${want[@]}" | jq -R . | jq -s -c .)" \
    '[.[] | select(.status == 200 and ((.body // "") as $b | all($w[]; . as $m | $b | contains($m))))] | length'
}

# offered MARK: the computer tools the requests carrying MARK offered; the tool must be offered exactly once.
do_offered() {
  local out n h=${2:-}
  out=$(jq -s -r --arg m "$1" '
    [.[] | select((.body // "") | contains($m))] as $r
    | ([$r[] | (.tools // [])[] | select(test("computer|get_screen_size"; "i"))] | unique | join(",")) as $names
    | ([$r[] | [(.tools // [])[] | select(test("get_screen_size$"; "i"))] | length] | max // 0) as $n
    | "\($n)|\($r | length)|\($names)"' "$M5REC" 2>/dev/null)
  n=${out%%|*}
  p "offered[$1]=$out"
  case $n in
    1) ;;
    0) do_diag "$1" "$h"
       f "get_screen_size was not offered (requests|offered computer tools: ${out#*|}): the harness's wire name for the computer server is not what the mock expects, or it did not register the server" ;;
    *) f "get_screen_size was offered $n times in one request: the harness loads the computer server more than once" ;;
  esac
}

# vibe-offered MARK: Vibe's requests offer search_tool_functions and run_typescript; prints the computer names the
# requests after search_tool_functions carry (what the search returned), as names only.
do_vibe_offered() {
  local out
  out=$(jq -s -r --arg m "$1" '
    [.[] | select((.body // "") | contains($m))] as $r
    | ([$r[] | (.tools // [])[] | select(test("search_tool_functions|run_typescript"))] | unique | join(",")) as $names
    | "\($r | length)|\($names)"' "$M5REC" 2>/dev/null)
  p "offered[$1]=$out"
  case ${out#*|} in
    *run_typescript*search_tool_functions* | *search_tool_functions*run_typescript*) ;;
    *) f "Vibe did not offer both search_tool_functions and run_typescript (requests|names: $out)" ;;
  esac
  p "vibe: names in the requests after the search (computer, get_screen_size, mcp_ tokens):"
  jq -s -r --arg m "$1" '.[] | select((.body // "") | contains($m)) | .body // ""' "$M5REC" 2>/dev/null \
    | grep -o '[A-Za-z_.]*\(mcp_computer\|get_screen_size\)[A-Za-z_.]*' | sort | uniq -c | sort -rn | head -n 20 | sed 's/^/  /' || true
}

# diag MARK H: why no computer tool was offered, from the harness itself: the names every request of the mark offered,
# its own MCP status, its log lines about mcp or computer. Names and status lines only.
do_diag() {
  local mark=$1 h=$2 bin pkg d cfgout
  p "diag[$h]: tools offered per request of $mark:"
  jq -s -r --arg m "$mark" '.[] | select((.body // "") | contains($m)) | "  status=\(.status) family=\(.family // "") tools=\((.tools // []) | join(","))"' "$M5REC" 2>/dev/null | cut -c1-600 | head -n 12
  bin=$(find_bin "$(h0 "$h")" 2>/dev/null)
  case $h in
    opencode)
      p "diag[opencode]: the runner starts it as: opencode run --format json --standalone --auto"
      p "diag[opencode]: opencode mcp list:"
      timeout 60 "$bin" mcp list 2>&1 | head -n 20 | cut -c1-200 | sed 's/^/  /'
      p "diag[opencode]: opencode debug config (keys mcp, agent, permission, tools):"
      cfgout=$(timeout 60 "$bin" debug config 2>&1)
      { printf '%s\n' "$cfgout" | jq '{mcp, agent, permission, tools}' 2>/dev/null || printf '%s\n' "$cfgout" | head -n 20; } | head -n 60 | cut -c1-200 | sed 's/^/  /'
      p "diag[opencode]: log files, newest first, and their lines about mcp, tool or permission (this run's):"
      ls -t "$HOME"/.local/share/opencode/log/* 2>/dev/null | head -n 3 | sed 's/^/  /'
      ls -t "$HOME"/.local/share/opencode/log/* 2>/dev/null | head -n 2 | xargs -r grep -ih 'mcp\|tool\|permission' 2>/dev/null | tail -n 80 | cut -c1-260 | sed 's/^/  /'
      ;;
    pi | prime)
      p "diag[$h]: help lines about mcp:"
      timeout 30 "$bin" --help 2>&1 | grep -i 'mcp' | head -n 10 | cut -c1-200 | sed 's/^/  /'
      pkg=$(readlink -f "$bin")
      d=${pkg%%/node_modules/*}/node_modules/${pkg#*/node_modules/}
      while [ "$d" != / ] && [ ! -f "$d/package.json" ]; do d=$(dirname "$d"); done
      p "diag[$h]: package $d: README and docs lines about mcp:"
      grep -rin 'mcp' "$d"/README* "$d"/docs 2>/dev/null | head -n 15 | cut -c1-220 | sed 's/^/  /'
      p "diag[$h]: files under ~/.pi/agent:"
      ls -la "$HOME/.pi/agent" 2>&1 | head -n 12 | sed 's/^/  /'
      if [ "$h" = pi ]; then
        p "diag[pi]: the package's docs/mcp.md in full:"
        if [ -f "$d/docs/mcp.md" ]; then cat "$d/docs/mcp.md" | sed 's/^/  /'; else echo "  (no $d/docs/mcp.md; docs: $(ls "$d/docs" 2>&1 | tr '\n' ' ' | cut -c1-300))"; fi
        p "diag[pi]: ~/.pi/agent/settings.json (keys that look like secrets blanked):"
        sed 's/\("[A-Za-z_]*\([Kk]ey\|[Tt]oken\|[Ss]ecret\)"\)[ ]*:[ ]*"[^"]*"/\1: "..."/' "$HOME/.pi/agent/settings.json" 2>&1 | head -n 60 | cut -c1-200 | sed 's/^/  /'
      fi
      ;;
    mistral)
      p "diag[mistral]: vibe mcp list:"
      timeout 60 "$bin" mcp list 2>&1 | head -n 20 | cut -c1-200 | sed 's/^/  /'
      p "diag[mistral]: vibe --help lines about mcp:"
      timeout 30 "$bin" --help 2>&1 | grep -i 'mcp' | head -n 10 | cut -c1-200 | sed 's/^/  /'
      p "diag[mistral]: ~/.vibe/config.toml, the computer entry and the managed block around it:"
      grep -n -i -B3 -A10 'computer\|bbraft' "$HOME/.vibe/config.toml" 2>&1 | head -n 60 | cut -c1-200 | sed 's/^/  /'
      p "diag[mistral]: the registration check:"
      do_reg mistral 2>&1 | sed 's/^/  /'
      ;;
    *)
      p "diag[$h]: help lines about mcp:"
      timeout 30 "$bin" --help 2>&1 | grep -i 'mcp' | head -n 10 | cut -c1-200 | sed 's/^/  /'
      ;;
  esac
}

# shape MARK: the structure of every request of the mark: its members, each message's role, type and content kind and
# whether the mark is in it, each tool's type, name and members (and those of the tools inside a namespace tool). No text.
do_shape() {
  jq -s -r --arg m "$1" '
    .[] | select((.body // "") | contains($m)) | (.body | fromjson? // {}) as $b
    | "shape: family=\(.family // "") path=\(.path) status=\(.status) members=\($b | keys | join(","))",
      (($b.messages // $b.input // []) | if type == "array"
         then to_entries[] | "  message[\(.key)] role=\(.value.role? // "-") type=\(.value.type? // "-") content=\(.value.content? | type) has_mark=\(.value | tojson | contains($m))"
         else "  input is a \(type)" end),
      (($b.tools // [])[] | "  tool type=\(.type? // "-") name=\(.name? // (.function? | .name?) // "-") members=\(keys | join(","))",
         ((.tools? // .functions? // [])[]? | "      inner type=\(.type? // "-") name=\(.name? // "-") members=\(keys | join(","))"))' "$M5REC" 2>&1 | cut -c1-300 | head -n 150
}

# reg H: the harness's registration file has one `computer` entry that runs /usr/local/bin/bbraft-guest mcp computer.
do_reg() {
  local file out rc=0
  case $1 in
    codex) file=$HOME/.codex/config.toml ;;
    pi) file=$HOME/.pi/agent/mcp.json ;;
    prime) file=$HOME/.prime/agent/settings.json ;;
    opencode) file=$HOME/.config/opencode/opencode.json ;;
    kimi) file=$HOME/.kimi-code/mcp.json ;;
    mistral) file=$HOME/.vibe/config.toml ;;
    *) f "reg: no registration file known for $1"; return 0 ;;
  esac
  out=$(python3 -I - "$file" <<'PY'
import json, sys, tomllib
path = sys.argv[1]
try:
    raw = open(path, "rb").read()
except OSError as e:
    print("NOFILE", e.strerror)
    sys.exit(2)
try:
    doc = tomllib.loads(raw.decode()) if path.endswith(".toml") else json.loads(raw)
except Exception as e:
    print("PARSE", type(e).__name__)
    sys.exit(3)
found = []
def walk(x):
    if isinstance(x, dict):
        for k, val in x.items():
            if k == "computer" and isinstance(val, (dict, list)):
                found.append(val)
            walk(val)
    elif isinstance(x, list):
        for val in x:
            if isinstance(val, dict) and val.get("name") == "computer":
                found.append(val)
            walk(val)
walk(doc)
flat = [json.dumps(val, sort_keys=True) for val in found]
good = [s for s in flat if "/usr/local/bin/bbraft-guest" in s and '"mcp"' in s and '"computer"' in s]
print("ENTRIES", len(found), "RUNNING-THE-SERVER", len(good), (flat[0] if flat else "")[:200])
sys.exit(0 if len(found) == 1 and len(good) == 1 else 1)
PY
  ) || rc=$?
  p "$1-registration[${file#"$HOME"/}]=$out"
  [ "$rc" = 0 ] || f "$1: ${file#"$HOME"/} does not hold exactly one computer entry that runs /usr/local/bin/bbraft-guest mcp computer ($out)"
}

do_browser_facts() {
  local ps u
  ps=$(ps -eo args)
  printf '%s\n' "$ps" | grep -q '^Xvfb :1 ' && p "browser-Xvfb=:1" || f "no Xvfb :1"
  printf '%s\n' "$ps" | grep -q '^Xvfb :0 ' && p "desktop-Xvfb=:0" || f "no Xvfb :0 (both views must run at once)"
  u=$(pgrep -af '/opt/chromium/.*--user-data-dir=/home/user/profiles/a' | head -n 1 | cut -c1-40)
  [ -n "$u" ] && p "browser-chromium=--user-data-dir=/home/user/profiles/a" || f "no chromium with --user-data-dir=/home/user/profiles/a"
  pid=$(pgrep -f '/opt/chromium/.*--user-data-dir=/home/user/profiles/a' | head -n 1)
  [ -n "$pid" ] && tr '\0' '\n' <"/proc/$pid/environ" 2>/dev/null | grep -qx 'DISPLAY=:1' && p "browser-chromium-DISPLAY=:1" || f "that chromium does not run on DISPLAY=:1"
  printf '%s\n' "$ps" | grep '^x11vnc ' | grep -q -- '-display :1' &&
    printf '%s\n' "$ps" | grep '^x11vnc .*-display :1' | grep -q -- '-noclipboard' &&
    printf '%s\n' "$ps" | grep '^x11vnc .*-display :1' | grep -q -- '-nosetclipboard' &&
    p "browser-x11vnc=-noclipboard -nosetclipboard" || f "no x11vnc on :1 with -noclipboard and -nosetclipboard"
  for port in 6081 6080; do
    a=$(listen_addrs $port)
    p "port-$port=${a:-none}"
    [ "$a" = "127.0.0.1:$port " ] || f "port $port listens on '${a:-nothing}', want 127.0.0.1:$port only"
  done
  for u in bbraft-desktop bbraft-browser; do
    [ "$(systemctl is-active $u.service 2>/dev/null)" = active ] || f "$u.service is not active (both views at once)"
  done
}

do_record() {
  local out rc d
  rm -f "$HOME/rec.mp4"
  chk "the recorder starts" bbraft-record-desktop start "$HOME/rec.mp4"
  sleep 5
  out=$(bbraft-record-desktop status 2>&1) || true
  p "record-status-running=$out"
  case $out in running*) ;; *) f "status while recording says '$out'" ;; esac
  bbraft-record-desktop stop >/dev/null 2>&1 || f "bbraft-record-desktop stop failed"
  out=$(bbraft-record-desktop status 2>&1) || true
  [ "$out" = stopped ] || f "status after stop says '$out', want stopped"
  out=$(ascii-record-desktop status 2>&1) && p "ascii-record-desktop-status=$out" || f "ascii-record-desktop status failed: $out"
  out=$(ffprobe -v error -select_streams v:0 -show_entries stream=codec_name:format=duration -of default=nw=1 "$HOME/rec.mp4" 2>&1 | tr '\n' ' ')
  p "ffprobe=$out"
  case $out in *codec_name=h264*) ;; *) f "the recording is not h264: $out" ;; esac
  d=$(printf '%s' "$out" | sed -n 's/.*duration=\([0-9.]*\).*/\1/p')
  awk -v d="${d:-0}" 'BEGIN { exit !(d >= 3.5 && d <= 9) }' && p "record-duration=$d" || f "the recording lasts '${d:-?}' s, want about 5"
}
do_rec_sha() { v "sha=$(sha256sum "$HOME/rec.mp4" | cut -d' ' -f1) size=$(stat -c %s "$HOME/rec.mp4")"; }

do_chain_checks() {
  local i got
  for i in 1 2 3 4 5 6 7 8 9 10; do [ -e "$HOME/m5-typed" ] && break; sleep 1; done
  [ -e "$HOME/m5-typed" ] && p "chain-typed=the command typed into xterm ran (m5-typed exists)" || f "xterm did not run the typed command: $HOME/m5-typed is missing (launch_app, type_text, press_key Return)"
  got=$(DISPLAY=:0 timeout 10 xclip -o -selection clipboard 2>/dev/null)
  [ "$got" = "$CLIP" ] && p "chain-clipboard=xclip reads what clipboard_write wrote" || f "the clipboard holds '$(printf %s "$got" | cut -c1-40)', want what clipboard_write wrote"
  a=$(listen_addrs 9222)
  p "port-9222=${a:-none}"
  [ "$a" = "127.0.0.1:9222 " ] || f "port 9222 listens on '${a:-nothing}', want 127.0.0.1:9222 only"
}

do_chromium_gone() {
  local i
  for i in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15; do
    pgrep -f 'remote-debugging-port=9222' >/dev/null || { p "chain-kill_app=the 9222 chromium is gone"; return 0; }
    sleep 1
  done
  f "kill_app chromium: the chromium on 9222 is still running after 15 s"
}

do_local_route() {
  local c rc=0
  c=$(curl -s -o /dev/null -w '%{http_code}' --max-time 60 --unix-socket /run/bbraft/guest.sock -X POST http://g/local/desktop)
  p "local-desktop-as-user=$c"
  [ "$c" = 200 ] || f "POST /local/desktop as the user: HTTP $c, want 200"
  c=$(sudo runuser -u nobody -- curl -s -o /dev/null -w '%{http_code}' --max-time 20 --unix-socket /run/bbraft/guest.sock -X POST http://g/local/desktop)
  p "local-desktop-as-nobody=$c"
  [ "$c" = 403 ] || f "POST /local/desktop as nobody: HTTP $c, want 403"
  sudo timeout 20 /usr/local/bin/bbraft-guest mcp computer </dev/null >/dev/null 2>&1 || rc=$?
  p "mcp-computer-as-root-exit=$rc"
  [ "$rc" = 1 ] || f "bbraft-guest mcp computer as root exited $rc, want 1"
  sleep 3
  if pgrep -x xdotool >/dev/null || pgrep -x ffmpeg >/dev/null; then
    f "xdotool or ffmpeg is still running: $(pgrep -ax 'xdotool|ffmpeg' | cut -c1-120 | tr '\n' '|')"
  else
    p "no-xdotool-or-ffmpeg-left=yes"
  fi
}

cmd=${1:-}
shift || true
case $cmd in
  mock-prepare) do_mock_prepare ;;
  image) do_image ;;
  install) do_install "$@" ;;
  cfg) do_cfg "$@" ;;
  desktop-stop) do_desktop_stop ;;
  desktop-active) do_desktop_active ;;
  reccount) do_reccount ;;
  seen) do_seen "$@" ;;
  offered) do_offered "$@" ;;
  vibe-offered) do_vibe_offered "$@" ;;
  shape) do_shape "$@" ;;
  reg) do_reg "$@" ;;
  browser-facts) do_browser_facts ;;
  record) do_record ;;
  rec-sha) do_rec_sha ;;
  chain-checks) do_chain_checks ;;
  chromium-gone) do_chromium_gone ;;
  local-route) do_local_route ;;
  *) echo "m5g.sh: unknown command '$cmd'" >&2; exit 2 ;;
esac
M5KIT_GUEST
}
