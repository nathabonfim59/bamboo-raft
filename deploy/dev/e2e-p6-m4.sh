# shellcheck shell=bash
# Phase 6, milestone 4: harnesses through the AI credentials proxy, end to end. Sourced by e2e-p6.sh (never run on its
# own): it uses that script's helpers (m1_*, m2c_http, m3r_call_stdout) and those of the libraries it sources.
#
# m4-proxy (bound 9910 s, the sum of its steps' limits):
#   set-up (300) on the HOST, never in the repository: a second llmmock (127.0.0.1, its own record file with bodies,
#     usage answered with input, output and cache read/write counts; the kimi prompts' variant reports cache 0), a key
#     spy in front of it (one listener per route: openai and moonshot on loopback, the custom API on the host's private
#     address and on loopback), a throwaway CA and a certificate for the aiproxy listener, a placeholder key (32 random
#     bytes, 0600). THE SPY LOGS ONLY HASHES AND ANALYSIS: for each request the sha256 of its key and the header it came
#     in, whether "bbraft_ai_" was in a header, the query or the body, and what the body's top-level members say (model,
#     stream, include_usage, prompt_cache_key kind and place); never a key, a placeholder or a body (the host mock's
#     record keeps the bodies, which hold neither). Every server role is restarted with -aiproxy.listen (TLS),
#     -aiproxy.guest-url http://<bridge gateway>:8480, -aiproxy.placeholder-key-file, -aiproxy.test-origins (openai and
#     moonshot to the spy) and -aiproxy.allow-private-custom-apis, a -roles aiproxy process is started, and the node is
#     restarted through a drop-in with -node.aiproxy-forward, -node.aiproxy-server-name and -node.aiproxy-ca-file.
#   1 health (30): the aiproxy /healthz answers ok and carries the test-origins warning.
#   2 sandbox (930): bbraft ai proxy on; a profile with dummy openai and moonshot keys (unique to the run, of a shape a
#     grep finds); an environment naming it (passAgentsCredentials, the claude deny); a fresh sandbox, the kit, the hello.
#   3 no key in the sandbox (120): the keys of exec and of every process are placeholders, the base URLs the forward's;
#     a scan of the disk and of /proc for the keys' SHAPE finds nothing (the keys never enter the sandbox, not even as a
#     pattern).
#   installs (3300): opencode 900, pi 600, codex 900, kimi 900 (bbraft-agents, as the user).
#   4 harnesses (2460): opencode (Responses), pi (Chat), codex (Responses) on the openai route, kimi (Chat) on the moonshot
#     route, two turns each in one conversation, to finished. No anthropic key exists: the Anthropic route is never used.
#     Over the spy's log and the mock's record: the profile's key in a Bearer header on each request and a placeholder
#     nowhere; include_usage true on every Chat stream of both routes and spliced nowhere else; prompt_cache_key on every
#     openai request, the proxy's bbr1_ one only at the end, once, never next to the harness's own, none on moonshot; turn
#     2's body starts with turn 1's bytes up to the close of the conversation array. The merged configs name the forward
#     (codex: model_provider bbraft-openai, whose base_url is the forward's and supports_websockets false).
#   5 usage (120): within 15 s GET /sandboxes/ID/ai-usage matches, per credential and model, the requests the spy saw
#     and the usage the mock sent in each answer (the spy reads its counts from the answer's bytes), counted per wire
#     (Chat: input = prompt_tokens - cached - cache_write; Responses: input = input_tokens - cached, no cache write);
#     GET /ai-usage holds the same entry, bbraft ai usage ID --json the same rows and bbraft ai usage the sandbox.
#   On a failed run, the aiproxy role's log lines of it (time, route, wire, status, outcome only); on any failure the
#     stage's counts of them by route, status and outcome.
#   6 block (700): bbraft ai block; within 6 s the guest gets 403 ai_access_blocked; a pi prompt then fails with the
#     refusal and the spy gets nothing; unblock; within 6 s a pi prompt finishes through the proxy again.
#   7 boots (720): the placeholder from the sandbox works from the host (the test CA); after bbraft stop it is 401; the
#     start is asserted a disk boot (boot id, and lastResume disk with memory snapshots); the new placeholder differs and
#     works; the old one stays 401.
#   8 forward (120): from the guest the gateway's forward port reaches the proxy (its own 401), the aiproxy listener's
#     address and another listening port of the gateway do not.
#   9 custom API (300): a custom API on the host's private address reaches the spy with its own secret through
#     /custom/NAME; one on 127.0.0.1 is 400 at PUT.
#   10 no-claude (180): the sandbox's own mock got nothing in the stage, the host mock no /anthropic path, and the
#     no-claude guard passes in the stage's sandbox.
#   delete and put back (630): the sandbox, the environment, the profile, the switch off; servers and node as before;
#     the run's main sandbox answers an exec within 180 s of the node's restart (the always-run no-claude execs in it).
# m4-proxy-restore (always run, 600): when the stage ran, the server roles without -aiproxy.*, no aiproxy process, the
#   main sandbox answering an exec (180 s at most), the node from its own unit (no drop-in, no CA file), the placeholder key and the host processes gone, the switch off.

M4_ON=0                       # the -aiproxy.* flags are in e2e3_flags (set in the stage's own shell only)
M4_KIT=/home/user/m4kit       # the guest kit
M4_NAME=m4-aiproxy.e2e.test   # the name on the aiproxy certificate, which the node verifies
M4_PORT_PROXY=18490           # the aiproxy listener, on the host's private address
M4_PORT_MOCK=18491            # the host llmmock, on 127.0.0.1
M4_PORT_SPY_OPENAI=18492      # the spy's openai listener (a test origin), on 127.0.0.1
M4_PORT_SPY_MOON=18493        # its moonshot listener (a test origin), on 127.0.0.1
M4_PORT_SPY_CUSTOM=18494      # its custom API listener, on the host's private address and on 127.0.0.1
M4_PORT_GW=8482               # a listener on the bridge gateway that guests must not reach
M4_FWD_PORT=8480              # the node's forward on the gateway (its default)
M4_GW=${_E2E_NODE_GUEST_GATEWAY:-10.88.0.1}
M4_GURL=http://$M4_GW:$M4_FWD_PORT
M4_KEY_RE='sk-m4proxy-[a-z]+-[0-9a-f]{32}' # the shape of the stage's dummy keys
M4_U='{"input":1200,"output":34,"cacheRead":560,"cacheWrite":78}' # the host mock's usage
M4_UK='{"input":900,"output":21,"cacheRead":0,"cacheWrite":0}'    # its usage for the kimi prompts
# harness:model asked:model the provider sees:route
M4_HARNESSES=("opencode:openai/m4-oc:m4-oc:openai" "pi:openai/m4-pi:m4-pi:openai" "codex:m4-codex:m4-codex:openai"
  "kimi::kimi-k2-turbo-preview:moonshot")
M4_INSTALL_S=("opencode 900" "pi 600" "codex 900" "kimi 900")
M4_ID=""

m4_dir() { printf '%s/m4\n' "$work"; }            # TLS material, the host address, the host kit
m4_rec() { printf '%s/m4\n' "$M1_OUT"; }          # the spy's log and the mock's record, kept with the run's output
m4_addr() { cat "$(m4_dir)/host.addr"; }
m4_keyfile() { printf '%s/secrets/m4-placeholder.key\n' "$work"; }
m4_dropin_file() { printf '%s/e2e6-m4.conf\n' "$(e2e5_dropin)"; }
m4_ca_path() { printf '/etc/%s/m4-aiproxy-ca.pem\n' "${_e2e_node_service:?}"; }
m4_lines() { if [ -f "$1" ]; then wc -l <"$1" | tr -d ' '; else echo 0; fi; }
m4_port_open() { timeout 3 bash -c 'exec 3<>"/dev/tcp/$1/$2"' _ "$1" "$2" 2>/dev/null; } # HOST PORT

# The -aiproxy.* flags join every role's while M4_ON is 1.
eval "$(declare -f e2e3_server_flags | sed '1s/^e2e3_server_flags/m4_server_flags_prev/')"
e2e3_server_flags() {
  m4_server_flags_prev
  [ "$M4_ON" = 1 ] || return 0
  e2e3_flags+=(-aiproxy.listen "$(m4_addr):$M4_PORT_PROXY"
    -aiproxy.tls-cert-file "$(m4_dir)/tls/server.pem" -aiproxy.tls-key-file "$(m4_dir)/tls/server.key"
    -aiproxy.guest-url "$M4_GURL" -aiproxy.placeholder-key-file "$(m4_keyfile)"
    -aiproxy.test-origins "openai=http://127.0.0.1:$M4_PORT_SPY_OPENAI,moonshot=http://127.0.0.1:$M4_PORT_SPY_MOON"
    -aiproxy.allow-private-custom-apis)
}

# m4_host_addr prints the host's private IPv4 address (RFC 1918 or CGNAT, outside the guest prefix), or the bridge
# gateway when the host has none. It is never printed by the stage.
m4_host_addr() {
  local a
  a=$(ip -4 -o route get 192.0.2.10 2>/dev/null | awk '{for (i = 1; i < NF; i++) if ($i == "src") { print $(i + 1); exit }}')
  if [ -n "$a" ] && python3 -I -c '
import ipaddress, sys
a = ipaddress.ip_address(sys.argv[1])
nets = [ipaddress.ip_network(n) for n in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "100.64.0.0/10")]
sys.exit(0 if any(a in n for n in nets) and a not in ipaddress.ip_network(sys.argv[2]) else 1)' "$a" "${_E2E_NODE_GUEST_PREFIX:-10.88.0.0/16}"; then
    echo "m4-proxy: the aiproxy listener and the custom API use the host's private address" >&2
    printf '%s\n' "$a"
  else
    echo "m4-proxy: the host has no private address outside the guest prefix: the bridge gateway stands in" >&2
    printf '%s\n' "$M4_GW"
  fi
}

# m4_tls_make DIR ADDR: a throwaway CA and the aiproxy's pair (its name, ADDR and 127.0.0.1).
m4_tls_make() {
  local d=$1 a=$2
  mkdir -p "$d" && chmod 700 "$d" || e2e_fail "mkdir $d"
  (
    umask 077
    openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
      -keyout "$d/ca.key" -out "$d/ca.pem" -days 2 -subj "/CN=bbraft e2e m4 throwaway CA" \
      -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" &&
      openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
        -keyout "$d/server.key" -out "$d/server.csr" -subj "/CN=$M4_NAME" &&
      printf 'subjectAltName=DNS:%s,IP:%s,IP:127.0.0.1\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\n' \
        "$M4_NAME" "$a" >"$d/server.ext" &&
      openssl x509 -req -in "$d/server.csr" -CA "$d/ca.pem" -CAkey "$d/ca.key" -set_serial "0x$(e2e3_hex 15)" \
        -days 2 -extfile "$d/server.ext" -out "$d/server.pem"
  ) >"$d/openssl.log" 2>&1 || e2e_fail "openssl failed (see $d/openssl.log)"
  chmod 644 "$d/ca.pem"
  rm -f "$d/server.csr"
}

# m4_bg NAME CMD...: a host process of the stage in a session of its own; its pid in $work/pids/m4-NAME.
m4_bg() {
  local name=$1
  shift
  setsid "$@" >>"$work/logs/m4-$name.log" 2>&1 &
  printf '%s\n' "$!" >"$work/pids/m4-$name"
}
# m4_kill NAME: TERM to its group, KILL after 10 s; never fails.
m4_kill() {
  local f=$work/pids/m4-$1 pid i
  [ -s "$f" ] || return 0
  pid=$(cat "$f")
  kill -TERM -- "-$pid" 2>/dev/null || true
  for ((i = 0; i < 20; i++)); do
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.5
  done
  kill -KILL -- "-$pid" 2>/dev/null || true
  rm -f "$f"
}
m4_aiproxy_procs() { pgrep -f "^$repo/bin/bbraft-server -roles aiproxy( |$)" || true; }

# m4_node_exec FLAGS < UNIT prints a drop-in whose ExecStart is the unit's with FLAGS appended.
m4_node_exec() {
  echo "[Service]"
  echo "ExecStart="
  awk -v add="$1" '
    /^ExecStart=/ { on = 1 }
    on {
      if (!/\\$/) { print $0 " \\"; print "    " add; on = 0; done = 1; next }
      print
    }
    END { exit !done }'
}

# m4_node_forward_on ADDR: the node restarted with the AI proxy forward to ADDR's aiproxy listener.
m4_node_forward_on() {
  local unit dir
  unit=$(m4_dir)/node.dropin
  dir=$(e2e5_dropin)
  e2e_priv cat "$_e2e_node_unit_path" |
    m4_node_exec "-node.aiproxy-forward $1:$M4_PORT_PROXY -node.aiproxy-server-name $M4_NAME -node.aiproxy-ca-file $(m4_ca_path)" >"$unit" ||
    e2e_fail "the node's unit has no ExecStart to add the forward to"
  e2e4_node_kill9
  e2e_priv install -o root -g root -m 0644 "$(m4_dir)/tls/ca.pem" "$(m4_ca_path)" || e2e_fail "install the CA for the node"
  e2e_priv mkdir -p "$dir"
  e2e_priv install -o root -g root -m 0644 "$unit" "$(m4_dropin_file)" || e2e_fail "install the node's drop-in"
  e2e_priv systemctl daemon-reload || e2e_fail "daemon-reload"
  e2e4_node_start
  e2e2_poll 60 m4_port_open "$M4_GW" "$M4_FWD_PORT" ||
    e2e_fail "the node's forward does not listen on the gateway at $M4_FWD_PORT within 60s of its start"
  echo "node a runs with the AI proxy forward on $M4_GURL"
}

# m4_node_forward_off: the node back on its own unit (no drop-in, no CA file).
m4_node_forward_off() {
  if e2e_priv test -e "$(m4_dropin_file)"; then
    e2e4_node_kill9
    e2e_priv rm -f "$(m4_dropin_file)" || e2e_fail "remove the node's drop-in"
    e2e_priv rmdir "$(e2e5_dropin)" 2>/dev/null || true
    e2e_priv rm -f "$(m4_ca_path)" || e2e_fail "remove the node's CA file"
    e2e_priv systemctl daemon-reload || e2e_fail "daemon-reload"
    e2e4_node_start
  fi
  e2e_priv rm -f "$(m4_ca_path)" || true
}

# m4_health_up: the aiproxy listener answers /healthz 200 over TLS with the test CA.
m4_health_up() { [ "$(e2e3_curl m4-health "https://$(m4_addr):$M4_PORT_PROXY/healthz" "cacert = \"$(m4_dir)/tls/ca.pem\"")" = 200 ]; }

# m4_put_back: the server roles and the node as the run had them, the host processes and the key gone, the switch off.
# It runs in a subshell of its caller (an e2e_fail ends only it) and removes its marker when everything is back.
m4_put_back() {
  [ -f "$work/p5/m4.changed" ] || return 0
  echo "m4-proxy: putting the servers and the node back"
  M4_ON=0
  printf '{"enabled":false}' >"$work/secrets/m4-proxy-off.req"
  m1_api m4-proxy-off PUT /ai-proxy "$work/secrets/m4-proxy-off.req" >/dev/null || true
  m4_kill aiproxy
  e2e5_reflag "${E2E3_ROLES[@]}"
  m4_node_forward_off
  m4_kill spy
  m4_kill mock
  m4_kill gw
  rm -f "$(m4_keyfile)"
  rm -f "$work/p5/m4.changed"
  echo "m4-proxy: the servers run without -aiproxy.*, no aiproxy process, the node from its own unit"
}

# m4_m1_answers: the run's main sandbox (the one the always-run no-claude stage execs in) answers an exec within
# 180 s of the node's restarts; a sandbox the run deleted or archived needs nothing. Prints what it found.
M4_M1_WAIT_S=180
m4_m1_answers() {
  local st t0=$SECONDS
  [ -n "${M1_ID:-}" ] || { echo "m4-proxy: no main sandbox to check"; return 0; }
  [ "$(e2e2_sql "SELECT count(*) FROM public.sandboxes WHERE id=:'id' AND deleted_at IS NULL" -v id="$M1_ID")" = 1 ] ||
    { echo "m4-proxy: the main sandbox is deleted: nothing to check"; return 0; }
  st=$(e2e5_state "$M1_ID" 2>/dev/null || echo "?")
  [ "$st" != archived ] || { echo "m4-proxy: the main sandbox is archived: nothing to check"; return 0; }
  if e2e2_poll "$M4_M1_WAIT_S" e2e4_answers "$api_key" "$M1_ID" >/dev/null 2>&1; then
    echo "m4-proxy: the main sandbox $M1_ID answers an exec $((SECONDS - t0))s after the node's restart (state $st)"
    return 0
  fi
  echo "m4-proxy: the main sandbox $M1_ID answers no exec within ${M4_M1_WAIT_S}s of the node's restart (state $(e2e5_state "$M1_ID" 2>/dev/null || echo "?")): $(BBRAFT_API_KEY=$api_key "$B" exec "$M1_ID" --timeout 10 -- true 2>&1 | tail -c 200 | e2e_redact | tr '\n' ' ')"
  return 1
}

# m4_teardown (from e2e_teardown, best effort): the host processes and the node's files of the stage.
m4_teardown() {
  local n
  [ -d "${work:-/nonexistent}/pids" ] || return 0
  for n in aiproxy spy mock gw; do m4_kill "$n"; done
  if [ -n "${_e2e_node_service:-}" ] && e2e_priv test -e "$(m4_dropin_file)" 2>/dev/null; then
    e2e_priv rm -f "$(m4_dropin_file)" "$(m4_ca_path)" || echo "TEARDOWN LEAK: the node's drop-in $(m4_dropin_file) could not be removed"
    e2e_priv systemctl daemon-reload || true
  fi
  rm -f "$(m4_keyfile)" 2>/dev/null || true
}

# m4_api NAME METHOD PATH [JSON]: /api/v1 through the recording proxy (m2c_http); prints the status. A JSON body is
# written 0600 under secrets and removed after the call (it may hold a key).
m4_api() {
  local name=$1 method=$2 path=$3 f code
  if [ $# -ge 4 ]; then
    f=$work/secrets/$name.req
    (umask 077; printf '%s' "$4" >"$f")
    code=$(m2c_http "$name" "$method" "/api/v1$path" "$f")
    rm -f "$f"
  else
    code=$(m2c_http "$name" "$method" "/api/v1$path")
  fi
  printf '%s\n' "$code"
}

# m4_g SECONDS SUB ARGS...: m4g.sh in the stage's sandbox; its M1FAIL lines and a bad exit count as failures.
m4_g() {
  local secs=$1 rc=0 n
  shift
  m1_x "$secs" bash "$M4_KIT/m4g.sh" "$@" || rc=$?
  n=$(grep -c 'M1FAIL ' "$M1_CALL" || true)
  M1_FAILS=$((M1_FAILS + n))
  if [ "$rc" != 0 ]; then
    M1_FAILS=$((M1_FAILS + 1))
    m1_say "M1FAIL m4-proxy m4g.sh $1 exited $rc"
  fi
}
# m4_in SUB ARGS...: m4g.sh's standard output (no failure counting: for values).
m4_in() { m1_in bash "$M4_KIT/m4g.sh" "$@"; }
m4_v() { grep '^M4V ' | tr ' ' '\n' | sed -n "s/^$1=//p" | tail -n 1; } # KEY < OUTPUT: its value on the last M4V line holding it
m4_vline() { grep '^M4V ' | tail -n 1 | cut -c5-; }                      # < OUTPUT: the last M4V line without its tag

# m4_py SUB ARGS...: m4check.py on the host; its lines go to the log, its M1FAIL lines count.
m4_py() {
  local out=$M1_OUT/state/m4check.out rc=0
  python3 -I "$(m4_dir)/m4check.py" "$@" >"$out" 2>&1 || rc=$?
  tee -a "$M1_LOG" <"$out"
  M1_FAILS=$((M1_FAILS + $(grep -c '^M1FAIL ' "$out" || true)))
  if [ "$rc" -gt 1 ]; then m1_bad m4-proxy "m4check.py $1 ended with exit $rc"; fi
}

# m4_aiplog SINCE [lines|summary]: the aiproxy role's request lines from line SINCE of its log (never a header, a
# body or a placeholder: the role logs none).
m4_aiplog() { m4_py aiplog "$work/logs/m4-aiproxy.log" "$1" "${2:-lines}" "${3:-}"; } # SINCE [MODE] [LABEL]
m4_now() { date -u +%H:%M:%S.%3N; }
M4_AIPLOG_FROM=0

# m4_prompt NAME JSON prints "PROMPT_ID CONVERSATION_ID"; the stage ends unless the answer is 202.
m4_prompt() {
  local code
  code=$(m4_api "$1" POST "/sandboxes/$M4_ID/prompt" "$2")
  [ "$code" = 202 ] || e2e_fail "prompt $1: HTTP $code, want 202: $(jq -r '.code // empty' "$work/secrets/$1.body" 2>/dev/null | head -c 60)"
  jq -r '"\(.promptId // "-") \(.conversationId // "-")"' "$work/secrets/$1.body"
}

# m4_ended NAME PROMPT_ID SECONDS: waits for the run to end (not fatal); its status in M4_STATUS, its error in
# $work/secrets/NAME-run.body.
M4_STATUS=""
m4_ended() {
  local secs code
  secs=$(m1_cap "$3") || e2e_fail "out of time before $1"
  m1_say "wait: the run of $1 to end (up to ${secs}s)"
  e2e2_poll "$secs" m2c_ended "$M4_ID" "$2" || true
  code=$(m4_api "$1-run" GET "/sandboxes/$M4_ID/prompts/$2")
  [ "$code" = 200 ] || e2e_fail "GET /prompts/$2: HTTP $code"
  M4_STATUS=$(jq -r '.promptRun.status // "none"' "$work/secrets/$1-run.body")
  m4_run_error "$2" >"$work/secrets/$1-run.error"
  m1_fact m4-proxy "${1}_status=$M4_STATUS error=$(head -c 300 "$work/secrets/$1-run.error" | e2e_redact | tr '\n' ' ')"
}

# m4_run_error PROMPT_ID: the run's error as the database holds it (the API's promptRun carries none), at most 400
# bytes; base64 through psql so that e2e2_sql's trimming keeps its spaces.
m4_run_error() {
  e2e2_sql "SELECT encode(convert_to(left(coalesce(error, ''), 400), 'UTF8'), 'base64') FROM public.prompt_runs WHERE id=:'p'" -v p="$1" |
    base64 -d 2>/dev/null || true
}

# m4_finished NAME PROMPT_ID SECONDS: the run must end finished.
m4_finished() {
  m4_ended "$@"
  [ "$M4_STATUS" = finished ] && return 0
  m1_diag_run "$M4_ID" "$2" || true
  m4_aiplog "${M4_AIPLOG_FROM:-0}"
  m1_bad m4-proxy "the run of $1 is $M4_STATUS, want finished"
  return 1
}

# m4_hcall NAME PLACEHOLDER: GET /openai/v1/models from the host on the aiproxy listener with the test CA; prints the status.
m4_hcall() {
  e2e3_curl "$1" "https://$(m4_addr):$M4_PORT_PROXY/openai/v1/models" "cacert = \"$(m4_dir)/tls/ca.pem\"" \
    "header = \"Authorization: Bearer $2\""
}
m4_hcall_is() { [ "$(m4_hcall m4-hcall "$2")" = "$1" ]; } # STATUS PLACEHOLDER

# m4_guest_status URL VAR|-: the status the guest gets for GET URL with VAR's value as its Bearer token (not fatal).
m4_guest_status() { e2e4_in_ok "$api_key" "$M4_ID" bash "$M4_KIT/m4g.sh" call "$1" "$2" | m4_v status; }
m4_guest_status_is() { [ "$(m4_guest_status "$2" "$3")" = "$1" ]; } # STATUS URL VAR

# m4_placeholder: the OPENAI_API_KEY a command in the sandbox sees (never printed).
m4_placeholder() { e2e4_in_ok "$api_key" "$M4_ID" bash -c 'printf %s "${OPENAI_API_KEY:-}"'; }
# m4_new_placeholder OLD: a placeholder that is not OLD is in the sandbox; it is written to secrets/m4-p2.
m4_new_placeholder() {
  local p
  p=$(m4_placeholder) || return 1
  [[ $p =~ ^bbraft_ai_[A-Za-z0-9_-]{43}$ ]] && [ "$p" != "$1" ] || return 1
  (umask 077; printf '%s' "$p" >"$work/secrets/m4-p2")
}
m4_guest_has() { [ "$(e2e4_in_ok "$api_key" "$M4_ID" bash "$M4_KIT/m4g.sh" has "$1" | m4_v has)" = yes ]; } # VAR

# m4_hello ID: the agent server's hello row is there.
m4_hello() { [ "$(e2e2_sql "SELECT count(*) FROM public.agent_runners WHERE sandbox_id=:'id'" -v id="$1")" = 1 ]; }

# ---------------------------------------------------------------------------
# The host kit: the key spy, the checks, the mock's script.
# ---------------------------------------------------------------------------
m4_emit_host() { # DIR
  cat >"$1/m4.json" <<EOF
{"usage": $M4_U,
 "scripts": [
  {"match": "M4H-KIMI", "steps": [{"text": "kimi answers through the proxy.", "chunks": 3, "chunkDelayMs": 50, "usage": $M4_UK}]},
  {"steps": [{"text": "an answer through the proxy.", "chunks": 3, "chunkDelayMs": 50}]}
]}
EOF
  cat >"$1/m4spy.py" <<'M4KIT_SPY'
#!/usr/bin/env python3
"""m4spy.py LOG UPSTREAM LABEL=HOST:PORT...: a forwarding proxy in front of the host mock, one listener per LABEL (the
route it stands for). For every request it appends one JSON line to LOG: the route, the method and path, the sha256 of
the key (Authorization: Bearer, else x-api-key) and the header it came in, its length, whether "bbraft_ai_" (a
placeholder) is in a header, the query or the body, and what the body's top-level members say. It never writes a key, a
placeholder or a body. A path that does not start with /openai/ or /anthropic/ (a test origin is an origin only) is sent
to the mock under /openai. The answer streams back as it comes."""
import hashlib
import http.client
import http.server
import json
import re
import socketserver
import sys
import threading
import time

LOG, UPSTREAM = sys.argv[1:3]
LISTENS = [a.split("=", 1) for a in sys.argv[3:]]
LOCK = threading.Lock()
HOP = {"connection", "content-length", "transfer-encoding", "keep-alive", "host", "proxy-connection", "te", "trailer", "upgrade"}
PH = "bbraft_ai_"
IU = b',"stream_options":{"include_usage":true}'
PCK = re.compile(rb',"prompt_cache_key":"bbr1_[A-Za-z0-9_-]{22}"$')
PCK_VALUE = re.compile(r"bbr1_[A-Za-z0-9_-]{22}")
USAGE_KEYS = ("prompt_tokens", "completion_tokens", "input_tokens", "output_tokens", "cached_tokens", "cache_write_tokens")


def usage_sent(tail):
    """The token counts of the last usage object in the answer's bytes (a stream's last chunk or a JSON body): only
    the integer counts, flattened by name."""
    dec = json.JSONDecoder()
    text = tail.decode("utf-8", "replace")
    i = text.rfind('"usage"')
    while i >= 0:
        j = text.find(":", i) + 1
        while j < len(text) and text[j] in " \t":
            j += 1
        try:
            u = dec.raw_decode(text, j)[0]
        except ValueError:
            u = None
        if isinstance(u, dict):
            out = {}

            def walk(d):
                for k, v in d.items():
                    if isinstance(v, dict):
                        walk(v)
                    elif k in USAGE_KEYS and isinstance(v, int):
                        out[k] = v
            walk(u)
            return out
        i = text.rfind('"usage"', 0, i)
    return None


def last_user_marks(path, body):
    """The M4H marks of the last user message with text, as the mock picks its variant."""
    try:
        doc = json.loads(body)
    except ValueError:
        return []
    if not isinstance(doc, dict):
        return []
    items = doc.get("messages") if path.endswith("/chat/completions") else doc.get("input")
    if isinstance(items, str):
        items = [{"role": "user", "content": items}]
    last = ""
    for m in items if isinstance(items, list) else []:
        if not isinstance(m, dict) or m.get("role") != "user":
            continue
        c = m.get("content")
        if isinstance(c, list):
            c = "".join(p.get("text", "") for p in c if isinstance(p, dict) and isinstance(p.get("text"), str))
        if isinstance(c, str) and c:
            last = c
    return sorted(set(re.findall(r"M4H-[A-Z]+", last)))


def pairs(items):
    keys = [k for k, _ in items]
    d = dict(items)
    if len(set(keys)) != len(keys):
        d["\x00dup"] = True
    return d


def analyse(path, body):
    fam = ("responses" if path.endswith("/responses") else "chat" if path.endswith("/chat/completions")
           else "anthropic" if path.endswith("/messages") else "")
    out = {"family": fam, "model": "", "marks": sorted({m.decode() for m in re.findall(rb"M4H-[A-Z]+", body)})}
    if not fam:
        return out
    try:
        doc = json.loads(body, object_pairs_hook=pairs)
    except ValueError:
        doc = None
    if not isinstance(doc, dict):
        out["json"] = False
        return out
    out["json"] = True
    out["dup_keys"] = bool(doc.get("\x00dup"))
    out["model"] = doc.get("model") if isinstance(doc.get("model"), str) else ""
    out["stream"] = doc.get("stream") is True
    so = doc.get("stream_options")
    out["include_usage"] = isinstance(so, dict) and so.get("include_usage") is True
    if "prompt_cache_key" not in doc:
        out["pck"] = "none"
    else:
        v = doc.get("prompt_cache_key")
        out["pck"] = "bbr1" if isinstance(v, str) and PCK_VALUE.fullmatch(v) else "own"
    out["pck_count"] = body.count(b'"prompt_cache_key"')
    s = body.rstrip()
    iu = pk = False
    if s.endswith(b"}"):
        s = s[:-1]
        for _ in range(2):
            if s.endswith(IU):
                s, iu = s[: -len(IU)], True
            elif PCK.search(s):
                s, pk = PCK.sub(b"", s), True
        try:
            out["rest_ok"] = isinstance(json.loads(s + b"}"), dict)
        except ValueError:
            out["rest_ok"] = False
    else:
        out["rest_ok"] = False
    out["iu_at_end"], out["pck_at_end"] = iu, pk
    return out


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    label = ""

    def read_body(self):
        if self.headers.get("Transfer-Encoding", "").lower() == "chunked":
            data = b""
            while True:
                n = int(self.rfile.readline().split(b";")[0].strip() or b"0", 16)
                if n == 0:
                    while self.rfile.readline() not in (b"\r\n", b"\n", b""):
                        pass
                    return data
                data += self.rfile.read(n)
                self.rfile.readline()
        n = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(n) if n else b""

    def forward(self):
        body = self.read_body()
        path, _, query = self.path.partition("?")
        auth = self.headers.get("Authorization", "")
        if auth[:7].lower() == "bearer ":
            key, source = auth[7:], "bearer"
        else:
            key, source = self.headers.get("x-api-key", ""), "x-api-key"
        if not key:
            source = "none"
        rec = {"t": round(time.time(), 3), "route": self.label, "method": self.command, "path": path,
               "key_sha": hashlib.sha256(key.encode()).hexdigest() if key else "none", "key_source": source,
               "key_len": len(key), "ph_headers": any(PH in v for v in self.headers.values()),
               "ph_query": PH in query, "ph_body": PH.encode() in body}
        rec.update(analyse(path, body))
        if rec.get("family") in ("chat", "responses"):
            rec["last_user_marks"] = last_user_marks(path, body)
        tail = b""
        up_path = self.path if path.startswith(("/openai/", "/anthropic/")) else "/openai" + self.path
        host, port = UPSTREAM.rsplit(":", 1)
        status = 0
        try:
            up = http.client.HTTPConnection(host, int(port), timeout=600)
            headers = {k: v for k, v in self.headers.items() if k.lower() not in HOP}
            up.request(self.command, up_path, body=body if (body or self.command == "POST") else None, headers=headers)
            r = up.getresponse()
            status = r.status
            self.send_response(r.status)
            for k, v in r.getheaders():
                if k.lower() not in HOP:
                    self.send_header(k, v)
            self.send_header("Connection", "close")
            self.end_headers()
            while True:
                chunk = r.read1(65536)
                if not chunk:
                    break
                self.wfile.write(chunk)
                self.wfile.flush()
                tail = (tail + chunk)[-262144:]
            up.close()
            rec["usage_sent"] = usage_sent(tail)
        except Exception as e:  # recorded, never raised
            rec["error"] = type(e).__name__
            if not status:
                try:
                    self.send_error(502)
                except Exception:
                    pass
        finally:
            rec["status"] = status
            with LOCK, open(LOG, "a") as f:
                f.write(json.dumps(rec, sort_keys=True) + "\n")
        self.close_connection = True

    do_GET = do_POST = do_PUT = do_DELETE = forward

    def log_message(self, *args):
        pass


class Server(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


for label, addr in LISTENS:
    h, p = addr.rsplit(":", 1)
    srv = Server((h, int(p)), type("Handler_" + label.replace("-", "_"), (Handler,), {"label": label}))
    threading.Thread(target=srv.serve_forever, daemon=True).start()
print("m4spy: listening", flush=True)
threading.Event().wait()
M4KIT_SPY
  cat >"$1/m4check.py" <<'M4KIT_CHECK'
#!/usr/bin/env python3
"""m4check.py: the host-side checks of the m4-proxy stage over the key spy's log and the host mock's record.
  records SPY MOCK EXPECT SPY_SINCE MOCK_SINCE   keys, placeholders, splices, the cache prefix
  usage SPY UPTO API_BODY U UK [quiet]           the sandbox's ai-usage against the spy's requests
  custom SPY SINCE KEY_SHA                       the custom API's requests
  aiplog LOG SINCE [lines|summary|upgrade] [LABEL]  the aiproxy role's request lines (route, wire, status, outcome)
Prints "M1 m4-proxy k=v" and "M1FAIL m4-proxy why"; never a key, a placeholder or a body. Exit 0, or 1 on a failure."""
import json
import sys
from collections import Counter, defaultdict

FAILS = 0
FIELDS = ("requests", "errors", "inputTokens", "outputTokens", "cacheReadTokens", "cacheWriteTokens")


def fact(k, v):
    print("M1 m4-proxy %s=%s" % (k, v))


def bad(m):
    global FAILS
    FAILS += 1
    print("M1FAIL m4-proxy " + m)


def lines(path, since=0, upto=None):
    out = []
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            for i, line in enumerate(f):
                if i < since:
                    continue
                if upto is not None and i >= upto:
                    break
                try:
                    out.append(json.loads(line))
                except ValueError:
                    out.append({"unparsed": True})
    except FileNotFoundError:
        pass
    return out


def conv_end(body, family):
    """The index just after the closing ] of the conversation array (messages or input), or None."""
    key = '"messages"' if family == "chat" else '"input"'
    i = body.find(key)
    while i >= 0:
        j = i + len(key)
        while j < len(body) and body[j] in " \t\r\n":
            j += 1
        if j < len(body) and body[j] == ":":
            j += 1
            while j < len(body) and body[j] in " \t\r\n":
                j += 1
            if j < len(body) and body[j] == "[":
                try:
                    return json.JSONDecoder().raw_decode(body, j)[1]
                except ValueError:
                    return None
        i = body.find(key, i + 1)
    return None


def records(spy, mock, expect, s0, m0):
    with open(expect) as f:
        exp = json.load(f)
    keys = exp["keys"]
    allspy = lines(spy, int(s0))
    S = [r for r in allspy if r.get("route") in keys]
    M = lines(mock, int(m0))
    fact("spy_requests", "%d (routes %s)" % (len(allspy), dict(Counter(r.get("route") for r in allspy))))
    fact("mock_records", "%d (families %s)" % (len(M), dict(Counter(r.get("family", "") for r in M))))
    forwarded = [r for r in allspy if r.get("status")]
    if len(forwarded) != len(M):
        bad("the spy forwarded %d request(s) and the host mock recorded %d" % (len(forwarded), len(M)))
    for route in sorted(keys):
        rs = [r for r in S if r["route"] == route]
        fact("route_" + route, "requests=%d sources=%s families=%s iu_spliced=%d pck=%s statuses=%s" % (
            len(rs), dict(Counter(r.get("key_source") for r in rs)), dict(Counter(r.get("family") for r in rs)),
            sum(1 for r in rs if r.get("iu_at_end")), dict(Counter(r.get("pck", "-") for r in rs)),
            dict(Counter(r.get("status") for r in rs))))
    for r in S:
        route = r["route"]
        tag = "%s %s %s (model %s)" % (route, r.get("method"), r.get("path"), r.get("model") or "-")
        if r.get("key_sha") != keys[route]:
            bad("%s: the key is not the profile's %s key (header %s, length %s)" % (tag, route, r.get("key_source"), r.get("key_len")))
        if r.get("key_source") != "bearer":
            bad("%s: the key came in %s, want an Authorization Bearer header as the harness sent it" % (tag, r.get("key_source")))
        if r.get("ph_headers") or r.get("ph_query") or r.get("ph_body"):
            bad("%s: a placeholder reached the provider (header %s, query %s, body %s)" % (
                tag, r.get("ph_headers"), r.get("ph_query"), r.get("ph_body")))
        fam = r.get("family")
        if not fam:
            continue
        if not r.get("json"):
            bad("%s: the body is not one JSON object" % tag)
            continue
        if r.get("dup_keys"):
            bad("%s: the body has a duplicate member name (a splice beside the harness's own member?)" % tag)
        if not r.get("rest_ok"):
            bad("%s: the body without what the proxy adds at its end is not a JSON object: a splice is not after the last member" % tag)
        if fam == "chat" and r.get("stream"):
            if not r.get("include_usage"):
                bad("%s: a Chat stream without stream_options.include_usage true" % tag)
        elif r.get("iu_at_end"):
            bad("%s: include_usage was added to a request that is not a Chat stream" % tag)
        if route == "openai":
            if r.get("pck") == "none":
                bad("%s: no prompt_cache_key on an OpenAI request (the proxy adds one when the harness sends none)" % tag)
            if r.get("pck") == "bbr1" and not r.get("pck_at_end"):
                bad("%s: the proxy's prompt_cache_key is not after the last member" % tag)
            if r.get("pck_count") != 1:
                bad("%s: prompt_cache_key is named %s times in the body" % (tag, r.get("pck_count")))
        elif r.get("pck") == "bbr1" or r.get("pck_at_end"):
            bad("%s: the proxy's prompt_cache_key on a route that is not OpenAI's" % tag)
    # Each harness: its requests on its route, and its turn 2 keeps turn 1's bytes.
    bodies = [r for r in M if r.get("body")]
    for h in exp["harness"]:
        name, model, route, mark = h["name"], h["model"], h["route"], h["marker"]
        rs = [r for r in S if r.get("model") == model]
        fact(name + "_requests", "%d on %s pck=%s" % (len(rs), dict(Counter(r["route"] for r in rs)), dict(Counter(r.get("pck") for r in rs))))
        if len(rs) < 2:
            bad("%s: %d request(s) of model %s reached the provider, want one a turn at least" % (name, len(rs), model))
        if any(r["route"] != route for r in rs):
            bad("%s: a request of model %s went through another route than %s" % (name, model, route))
        t1 = [r for r in bodies if r.get("model") == model and mark + "-T1" in r["body"] and mark + "-T2" not in r["body"]]
        t2 = [r for r in bodies if r.get("model") == model and mark + "-T2" in r["body"]]
        if not t1 or not t2:
            bad("%s: the mock has %d turn-1 and %d turn-2 bodies of model %s" % (name, len(t1), len(t2), model))
            continue
        b = t2[0]["body"]
        best, why = None, ""
        for a in t1:
            e = conv_end(a["body"], a.get("family"))
            if e is None:
                why = "no conversation array in turn 1's body"
                continue
            head = a["body"][: e - 1]
            if b.startswith(head) and b[e - 1:].lstrip().startswith(","):
                best = e - 1
                break
            n = 0
            while n < min(len(b), len(head)) and b[n] == head[n]:
                n += 1
            why = "turn 2 shares %d bytes with turn 1, whose conversation array closes at byte %d" % (n, e - 1)
        if best is None:
            bad("%s: turn 2's body does not start with turn 1's bytes up to its new message (%s)" % (name, why))
        else:
            fact(name + "_cache_prefix", "kept %d bytes of turn 1 (%d turn-1 bodies)" % (best, len(t1)))
    hosts = [r.get("path", "") for r in M if str(r.get("path", "")).startswith("/anthropic")]
    fact("host_mock_anthropic_paths", len(hosts))
    if hosts:
        bad("the host mock got %d request(s) on /anthropic" % len(hosts))


def usage(spy, upto, api, u, uk, quiet=""):
    """The want side is the usage the mock SENT on each answer (the spy reads it from the answer's bytes), counted
    with the proxy's rules: Chat input = prompt_tokens - cached - cache_write, Responses input = input_tokens -
    cached and no cache write. The script's intent (u, uk and the last user message's marks) is only printed."""
    u, uk = json.loads(u), json.loads(uk)
    creds = {"openai": "openai-api-key", "moonshot": "moonshot-api-key"}
    want = defaultdict(Counter)
    for r in lines(spy, 0, int(upto)):
        c = creds.get(r.get("route"))
        if not c:
            continue
        w = want[(c, r.get("model") or "")]
        w["requests"] += 1
        st = r.get("status") or 0
        if st == 0 or st >= 400:
            w["errors"] += 1
            continue
        fam, us = r.get("family"), r.get("usage_sent")
        if fam not in ("chat", "responses"):
            continue
        if not quiet and r["route"] == "moonshot":
            meant = uk if "M4H-KIMI" in r.get("last_user_marks", []) else u
            fact("moonshot_reply_usage", "sent %s last_user_marks=%s script_meant=%s" % (
                json.dumps(us, sort_keys=True), ",".join(r.get("last_user_marks", [])) or "none", json.dumps(meant, sort_keys=True)))
        if not isinstance(us, dict):
            if not quiet:
                bad("%s %s (model %s): the spy found no usage in the answer" % (r["route"], r.get("path"), r.get("model")))
            continue
        cached, cw = us.get("cached_tokens", 0), us.get("cache_write_tokens", 0)
        if fam == "chat":
            w["inputTokens"] += us.get("prompt_tokens", 0) - cached - cw
            w["cacheReadTokens"] += cached
            w["cacheWriteTokens"] += cw
            w["outputTokens"] += us.get("completion_tokens", 0)
        else:
            w["inputTokens"] += us.get("input_tokens", 0) - cached
            w["cacheReadTokens"] += cached
            w["outputTokens"] += us.get("output_tokens", 0)
    with open(api) as f:
        doc = json.load(f)
    got = defaultdict(Counter)
    for row in doc.get("usage") or []:
        g = got[(row.get("credential", ""), row.get("model") or "")]
        for k in FIELDS:
            g[k] += row.get(k, 0) or 0
    W = {k: {f: v[f] for f in FIELDS} for k, v in want.items()}
    G = {k: {f: v[f] for f in FIELDS} for k, v in got.items()}
    if quiet:
        sys.exit(0 if W == G else 1)
    fact("usage_proxied", doc.get("proxied"))
    if doc.get("proxied") is not True:
        bad("GET /sandboxes/ID/ai-usage says proxied %s, want true" % doc.get("proxied"))
    for k in sorted(set(W) | set(G)):
        fact("usage[%s|%s]" % k, "want %s got %s" % (json.dumps(W.get(k), sort_keys=True), json.dumps(G.get(k), sort_keys=True)))
        if W.get(k) != G.get(k):
            bad("the usage of %s, model '%s' is %s, the spy's requests make %s" % (k[0], k[1], G.get(k), W.get(k)))
    tot = Counter()
    for v in G.values():
        tot.update(v)
    if {f: tot[f] for f in FIELDS} != {f: (doc.get("totals") or {}).get(f, 0) for f in FIELDS}:
        bad("the totals %s are not the sum of the rows %s" % (doc.get("totals"), dict(tot)))


def custom(spy, since, sha):
    S = [r for r in lines(spy, int(since)) if r.get("route") == "custom"]
    fact("custom_requests", "%d statuses=%s" % (len(S), dict(Counter(r.get("status") for r in S))))
    if not S:
        bad("no request reached the custom API's listener on the private address")
    for r in S:
        if r.get("key_sha") != sha:
            bad("a custom API request carried another value than the custom API's secret (header %s)" % r.get("key_source"))
        if r.get("ph_headers") or r.get("ph_query") or r.get("ph_body"):
            bad("a placeholder reached the custom API")
        if r.get("status") != 200:
            bad("the custom API's mock answered %s" % r.get("status"))


def aiplog(log, since, what="lines", label=""):
    """The aiproxy role's request log lines from line SINCE: time, route, wire, status, outcome, duration only (the
    role logs no header, body or placeholder; nothing else of a line is printed)."""
    n, outcomes = 0, Counter()
    try:
        with open(log, encoding="utf-8", errors="replace") as f:
            for i, line in enumerate(f):
                if i < int(since):
                    continue
                try:
                    d = json.loads(line)
                except ValueError:
                    continue
                if not isinstance(d, dict) or d.get("msg") != "aiproxy: request":
                    continue
                n += 1
                outcomes["%s %s %s" % (d.get("route") or "-", d.get("status"), d.get("outcome"))] += 1
                if what == "lines" or (what == "upgrade" and d.get("outcome") == "upgrade"):
                    print("M1 m4-proxy aiproxy_log=time=%s route=%s wire=%s status=%s outcome=%s duration=%s" % (
                        str(d.get("time", ""))[11:23], d.get("route") or "-", d.get("wire") or "-", d.get("status"),
                        d.get("outcome"), d.get("duration")))
    except FileNotFoundError:
        pass
    fact("aiproxy_log_requests" + ("_" + label if label else ""), "%d by route/status/outcome %s" % (n, dict(outcomes)))


def main():
    cmd, args = sys.argv[1], sys.argv[2:]
    {"records": records, "usage": usage, "custom": custom, "aiplog": aiplog}[cmd](*args)
    sys.exit(1 if FAILS else 0)


if __name__ == "__main__":
    try:
        main()
    except SystemExit:
        raise
    except Exception as e:  # a crash is a failure of the check, with no content
        print("M1FAIL m4-proxy m4check.py crashed: %s" % type(e).__name__)
        sys.exit(3)
M4KIT_CHECK
}

# ---------------------------------------------------------------------------
# The guest kit: m4g.sh.
# ---------------------------------------------------------------------------
m4_emit_guest() { # DIR
  mkdir -p "$1"
  cat >"$1/m4g.sh" <<'M4KIT_GUEST'
#!/usr/bin/env bash
# m4g.sh: the guest side of the m4-proxy stage of e2e-p6.sh, as the sandbox's normal user.
#   m4g.sh setup OC_MODEL PI_MODEL | install H SECONDS | envcheck GURL | scan REGEX | files | configs GURL |
#          call URL VAR|- | reach HOST PORT | has VAR | custom NAME GURL MARK
# Facts "M1 m4-proxy k=v", failed checks "M1FAIL m4-proxy why", values "M4V k=v". It never prints a key or a
# placeholder: a value is only classified (placeholder, other, unset).
set -uo pipefail
HOME=${HOME:-/home/user}
export HOME
f() { printf 'M1 m4-proxy %s\n' "$1"; }
bad() { printf 'M1FAIL m4-proxy %s\n' "$1"; }
PH_RE='^bbraft_ai_[A-Za-z0-9_-]{43}$'
shape() { local v=${!1:-}; if [ -z "$v" ]; then echo unset; elif [[ $v =~ $PH_RE ]]; then echo placeholder; else echo other; fi; }
cmd=${1:-}
shift || true
case $cmd in
setup)
  python3 - "$HOME/.config/opencode/opencode.json" "$HOME/.pi/agent/models.json" "$1" "$2" <<'EOF'
import json, os, sys
oc, pi, ocm, pim = sys.argv[1:5]
def load(p):
    if os.path.exists(p):
        with open(p) as f:
            return json.load(f)
    return {}
def save(p, d):
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p + ".tmp", "w") as f:
        json.dump(d, f, indent=2)
    os.replace(p + ".tmp", p)
d = load(oc)
d.setdefault("provider", {}).setdefault("openai", {}).setdefault("models", {})[ocm] = {"name": ocm}
save(oc, d)
d = load(pi)
p = d.setdefault("providers", {}).setdefault("openai", {})
p["api"] = "openai-completions"
p["models"] = [{"id": pim, "name": pim, "input": ["text"], "contextWindow": 128000, "maxTokens": 8192}]
save(pi, d)
EOF
  f "guest_setup=opencode openai model $1, pi openai model $2 (openai-completions)"
  ;;
install)
  t0=$(date +%s)
  timeout --kill-after=10 "$2" bbraft-agents install "$1" >"/tmp/m4-install-$1.log" 2>&1
  rc=$?
  f "install_$1=exit $rc s=$(($(date +%s) - t0))"
  [ "$rc" = 0 ] || bad "bbraft-agents install $1 exited $rc: $(tail -n 3 "/tmp/m4-install-$1.log" | tr '\n' '|' | cut -c1-300)"
  ;;
envcheck)
  g=$1
  for row in OPENAI_API_KEY:OPENAI_BASE_URL:/openai/v1 MOONSHOT_API_KEY:MOONSHOT_BASE_URL:/moonshot/v1; do
    IFS=: read -r k b s <<<"$row"
    sh=$(shape "$k")
    f "env_$k=$sh"
    [ "$sh" = placeholder ] || bad "$k in the sandbox is $sh, want a placeholder (bbraft_ai_...)"
    if [ "${!b:-}" = "$g$s" ]; then f "env_$b=the forward + $s"; else bad "$b is '${!b:-unset}', want the forward's $g$s"; fi
  done
  [ "${OPENAI_API_KEY:-}" != "${MOONSHOT_API_KEY:-}" ] || bad "the openai and moonshot placeholders are the same"
  for v in ANTHROPIC_API_KEY ANTHROPIC_AUTH_TOKEN ANTHROPIC_BASE_URL; do
    if [ -n "${!v:-}" ]; then bad "$v is set: the profile has no anthropic credential"; fi
  done
  sudo python3 - <<'EOF'
import os, re
ph = re.compile(r"^bbraft_ai_[A-Za-z0-9_-]{43}$")
names = ("OPENAI_API_KEY", "MOONSHOT_API_KEY")
kinds = {"placeholder": 0, "other": 0}
comms = set()
for pid in os.listdir("/proc"):
    if not pid.isdigit():
        continue
    try:
        with open("/proc/%s/environ" % pid, "rb") as f:
            env = f.read().split(b"\0")
        with open("/proc/%s/comm" % pid) as f:
            comm = f.read().strip()
    except OSError:
        continue
    for e in env:
        k, _, v = e.decode("utf-8", "replace").partition("=")
        if k in names:
            kinds["placeholder" if ph.match(v) else "other"] += 1
            comms.add(comm)
print("M1 m4-proxy process_env_keys=placeholder:%d other:%d processes=%s" % (kinds["placeholder"], kinds["other"], ",".join(sorted(comms))[:300]))
if kinds["other"]:
    print("M1FAIL m4-proxy %d process environment value(s) of OPENAI_API_KEY or MOONSHOT_API_KEY are not placeholders" % kinds["other"])
EOF
  ;;
scan)
  out=$(sudo timeout 100 bash -c 'grep -rlaE -- "$1" /home /etc /tmp /run /var /root /opt 2>/dev/null
    for p in /proc/[0-9]*; do for x in environ cmdline; do grep -qaE -- "$1" "$p/$x" 2>/dev/null && echo "$p/$x"; done; done; true' _ "$1")
  rc=$?
  n=$(printf '%s' "$out" | grep -c . || true)
  f "key_shape_hits=$n scan_exit=$rc"
  [ "$rc" = 0 ] || bad "the scan for the dummy keys' shape did not complete (exit $rc)"
  [ "$n" = 0 ] || bad "a value of the dummy keys' shape is in the sandbox: $(printf '%s' "$out" | head -n 5 | tr '\n' ' ' | cut -c1-300)"
  ;;
files)
  for k in OPENAI_API_KEY MOONSHOT_API_KEY; do
    v=${!k:-}
    [ -n "$v" ] || continue
    out=$(printf '%s\n' "$v" | sudo timeout 100 grep -rlsF -f - /home /etc /tmp /run /var /root 2>/dev/null || true)
    f "files_holding_the_${k}_placeholder=$(printf '%s' "$out" | grep -c . || true) $(printf '%s' "$out" | head -n 8 | tr '\n' ',' | cut -c1-300)"
  done
  ;;
configs)
  python3 - "$1" <<'EOF'
import json, os, re, sys
g, H = sys.argv[1], os.path.expanduser("~")
def say(k, v): print("M1 m4-proxy %s=%s" % (k, v))
def bad(m): print("M1FAIL m4-proxy " + m)
def text(p):
    try:
        with open(p) as f:
            return f.read()
    except OSError:
        return ""
files = {"opencode": H + "/.config/opencode/opencode.json", "pi": H + "/.pi/agent/models.json",
         "codex": H + "/.codex/config.toml", "kimi": H + "/.kimi-code/config.toml"}
for name, p in files.items():
    if "bbraft_ai_" in text(p):
        bad("%s's config file holds a placeholder value: the merge must name the variable" % name)
try:
    o = json.loads(text(files["opencode"]))["provider"]["openai"]["options"]
except (ValueError, KeyError, TypeError):
    o = {}
say("opencode_openai_options", json.dumps(o, sort_keys=True))
if o.get("baseURL") != "{env:OPENAI_BASE_URL}" or o.get("apiKey") != "{env:OPENAI_API_KEY}":
    bad("opencode.json's openai options do not name OPENAI_BASE_URL and OPENAI_API_KEY")
try:
    p = json.loads(text(files["pi"]))["providers"]["openai"]
except (ValueError, KeyError, TypeError):
    p = {}
say("pi_openai", json.dumps({k: p.get(k) for k in ("baseUrl", "apiKey", "api")}, sort_keys=True))
if p.get("baseUrl") != g + "/openai/v1" or p.get("apiKey") != "$OPENAI_API_KEY":
    bad("pi's models.json openai entry is not the forward with $OPENAI_API_KEY")
c = text(files["codex"])
mp = re.search(r'^model_provider\s*=\s*"([^"]*)"', c, re.M)
blk = re.search(r'^\[model_providers\.bbraft-openai\]\s*$(.*?)(?=^\[|\Z)', c, re.M | re.S)
def key(b, k):
    m = re.search(r'^%s\s*=\s*("([^"]*)"|\S+)' % k, b, re.M) if b else None
    return (m.group(2) if m.group(2) is not None else m.group(1)) if m else None
cb = blk.group(1) if blk else ""
cv = {k: key(cb, k) for k in ("base_url", "env_key", "wire_api", "supports_websockets")}
say("codex_provider", "model_provider=%s %s openai_base_url=%s" % (mp.group(1) if mp else "none",
    " ".join("%s=%s" % kv for kv in cv.items()), "set" if re.search(r'^openai_base_url\s*=', c, re.M) else "unset"))
if not mp or mp.group(1) != "bbraft-openai" or not blk:
    bad("codex's config.toml does not select a [model_providers.bbraft-openai] provider")
elif cv["base_url"] != g + "/openai/v1" or cv["supports_websockets"] != "false" or cv["env_key"] != "OPENAI_API_KEY":
    bad("codex's bbraft-openai provider is not the forward's /openai/v1 with env_key OPENAI_API_KEY and supports_websockets = false")
k = text(files["kimi"])
blk = re.search(r'\[providers\.bbraft-moonshot\]([^\[]*)', k)
b = re.search(r'base_url\s*=\s*"([^"]*)"', blk.group(1)) if blk else None
e = re.search(r'api_key_env\s*=\s*"([^"]*)"', blk.group(1)) if blk else None
say("kimi_provider", "base_url=%s api_key_env=%s" % (b.group(1) if b else "none", e.group(1) if e else "none"))
if not b or b.group(1) != g + "/moonshot/v1" or not e or e.group(1) != "MOONSHOT_API_KEY":
    bad("kimi's config.toml has no bbraft-moonshot provider on the forward naming MOONSHOT_API_KEY")
EOF
  ;;
call)
  # Python, not curl or jq: the answer's status and error code whatever the image carries.
  M4_URL=$1 M4_VAR=${2:--} python3 - <<'EOF'
import json, os, urllib.error, urllib.request
url, var = os.environ["M4_URL"], os.environ["M4_VAR"]
req = urllib.request.Request(url)
if var != "-":
    req.add_header("Authorization", "Bearer " + os.environ.get(var, ""))
status, body = 0, b""
try:
    with urllib.request.urlopen(req, timeout=20) as r:
        status, body = r.status, r.read(65536)
except urllib.error.HTTPError as e:
    status, body = e.code, e.read(65536)
except Exception as e:
    print("M1 m4-proxy call_error=%s" % type(e).__name__)
code = "none"
try:
    err = json.loads(body).get("error") or {}
    code = str(err.get("code") or err.get("type") or "none")[:60].replace(" ", "_")
except Exception:
    pass
print("M4V status=%03d code=%s" % (status, code))
EOF
  ;;
reach)
  if timeout 6 bash -c 'exec 3<>"/dev/tcp/$1/$2"' _ "$1" "$2" 2>/dev/null; then echo "M4V reach=open"; else echo "M4V reach=closed"; fi
  ;;
has)
  if [ -n "${!1:-}" ]; then echo "M4V has=yes"; else echo "M4V has=no"; fi
  ;;
custom)
  n=$1 g=$2 mark=$3 b=${1}_BASE_URL
  f "env_$n=$(shape "$n")"
  [ "$(shape "$n")" = placeholder ] || bad "the custom API's $n is $(shape "$n"), want a placeholder"
  [ "${!b:-}" = "$g/custom/$n" ] || bad "$b is '${!b:-unset}', want $g/custom/$n"
  body=$(jq -cn --arg m "$mark" '{model: "m4-custom", messages: [{role: "user", content: $m}]}')
  code=$(curl -sS -o /tmp/m4custom.body --max-time 30 -w '%{http_code}' -H "Authorization: Bearer ${!n:-}" \
    -H 'Content-Type: application/json' --data-binary "$body" "${!b:-http://unset}/chat/completions" 2>/dev/null) || true
  f "custom_call_status=${code:-000}"
  echo "M4V status=${code:-000}"
  ;;
*)
  echo "m4g.sh: unknown command '$cmd'" >&2
  exit 2
  ;;
esac
exit 0
M4KIT_GUEST
}

# ---------------------------------------------------------------------------
# The stage.
# ---------------------------------------------------------------------------
stage_m4_proxy() {
  e2e_stage "m4-proxy"
  m1_begin
  local d=$work/secrets dir rec addr f code id prof_id env_id ko km kc sha_o sha_m sha_c row h model rmodel route mark
  local out pid conv i t0 s0 m0 rec0 spyb up p1 p2 boot0 boot1 ms n body
  local -A conv_of=()
  dir=$(m4_dir)
  rec=$(m4_rec)

  mkdir -p "$dir" "$rec" "$dir/empty"
  chmod 700 "$dir"
  # The build has what the stage needs. The server's -h does not list every
  # flag, so ask the flag parser, as e2e-p3.sh does.
  for f in -aiproxy.listen -aiproxy.guest-url -aiproxy.placeholder-key-file -aiproxy.test-origins -aiproxy.allow-private-custom-apis; do
    "$repo/bin/bbraft-server" "$f=x" -h >"$dir/server-help.out" 2>&1 || true
    ! grep -q "flag provided but not defined" "$dir/server-help.out" ||
      e2e_fail "this bbraft-server has no $f: the M4 build is not here"
  done
  "$B" ai --help >/dev/null 2>&1 || e2e_fail "this bbraft has no 'ai' command"
  : >"$work/p5/m4.ran"

  # Set-up on the host.
  addr=$(m4_host_addr)
  printf '%s\n' "$addr" >"$dir/host.addr"
  m1_fact m4-proxy "listener_addr=$([ "$addr" = "$M4_GW" ] && echo bridge-gateway || echo host-private)"
  m4_tls_make "$dir/tls" "$addr"
  (umask 077; head -c 32 /dev/urandom >"$(m4_keyfile)")
  chmod 600 "$(m4_keyfile)"
  ko=sk-m4proxy-openai-$(e2e3_hex 16)
  km=sk-m4proxy-moonshot-$(e2e3_hex 16)
  kc=sk-m4proxy-custom-$(e2e3_hex 16)
  for f in "$ko" "$km" "$kc"; do e2e3_secret "$f"; done
  sha_o=$(m3r_sha "$ko")
  sha_m=$(m3r_sha "$km")
  sha_c=$(m3r_sha "$kc")
  m4_emit_host "$dir"
  m4_emit_guest "$M1_OUT/m4kit"
  : >"$work/p5/m4.changed"
  trap '(m4_put_back) || echo "m4-proxy: the put-back failed; m4-proxy-restore tries again"' EXIT
  m4_bg mock "$M1_OUT/kit/llmmock" -addr "127.0.0.1:$M4_PORT_MOCK" -script "$dir/m4.json" -record "$rec/mock.jsonl" -record-bodies
  m4_bg spy python3 -I "$dir/m4spy.py" "$rec/spy.jsonl" "127.0.0.1:$M4_PORT_MOCK" "openai=127.0.0.1:$M4_PORT_SPY_OPENAI" \
    "moonshot=127.0.0.1:$M4_PORT_SPY_MOON" "custom=$addr:$M4_PORT_SPY_CUSTOM" "custom-lo=127.0.0.1:$M4_PORT_SPY_CUSTOM"
  for f in "127.0.0.1 $M4_PORT_MOCK" "127.0.0.1 $M4_PORT_SPY_OPENAI" "127.0.0.1 $M4_PORT_SPY_MOON" "$addr $M4_PORT_SPY_CUSTOM" "127.0.0.1 $M4_PORT_SPY_CUSTOM"; do
    # shellcheck disable=SC2086 # host and port
    e2e2_poll 30 m4_port_open $f || e2e_fail "the host mock or the key spy does not listen within 30s (see $work/logs/m4-*.log)"
  done
  M4_ON=1
  e2e5_reflag "${E2E3_ROLES[@]}"
  m4_bg aiproxy "$repo/bin/bbraft-server" -roles aiproxy "${e2e3_flags[@]}"
  e2e2_poll 60 m4_health_up || e2e_fail "the aiproxy role does not answer /healthz within 60s (see $work/logs/m4-aiproxy.log)"
  m4_node_forward_on "$addr"
  m4_bg gw python3 -I -m http.server --bind "$M4_GW" --directory "$dir/empty" "$M4_PORT_GW"
  e2e2_poll 30 m4_port_open "$M4_GW" "$M4_PORT_GW" || e2e_fail "the gateway listener does not listen within 30s"
  m1_fact m4-proxy "hardening_filter_on_host=$(if e2e_priv nft list table inet bbraft_filter >/dev/null 2>&1; then echo yes; else echo no; fi)"

  # 1. Health.
  code=$(e2e3_curl m4-health "https://$addr:$M4_PORT_PROXY/healthz" "cacert = \"$dir/tls/ca.pem\"")
  m1_fact m4-proxy "health_status=$code body=$(tr '\n' '|' <"$d/m4-health.body" | head -c 200)"
  [ "$code" = 200 ] || m1_bad m4-proxy "the aiproxy /healthz answers $code"
  grep -qiw ok "$d/m4-health.body" || m1_bad m4-proxy "the aiproxy /healthz does not say ok"
  grep -q 'warning: -aiproxy.test-origins is set (tests only):.*openai' "$d/m4-health.body" && grep -q 'moonshot' "$d/m4-health.body" ||
    m1_bad m4-proxy "the aiproxy /healthz does not carry the test-origins warning naming openai and moonshot"

  # 2. The switch, the profile, the environment, the sandbox.
  m1_cli 60 ai proxy on || m1_bad m4-proxy "bbraft ai proxy on failed"
  code=$(m4_api m4-proxy-get GET /ai-proxy)
  [ "$code" = 200 ] || m1_bad m4-proxy "GET /ai-proxy: HTTP $code"
  m1_jq m4-proxy "the switch is on and proxyUrl is the forward" "$d/m4-proxy-get.body" '.enabled == true and .proxyUrl == $u' --arg u "$M4_GURL"
  code=$(m4_api m4-prof POST /credential-profiles '{"name":"m4-proxy"}')
  [ "$code" = 201 ] || e2e_fail "POST /credential-profiles: HTTP $code, want 201"
  prof_id=$(jq -r '.profile.id // empty' "$d/m4-prof.body")
  [ -n "$prof_id" ] || e2e_fail "the new profile has no id"
  code=$(m4_api m4-key-openai PUT /credential-profiles/m4-proxy/keys/openai-api-key "$(jq -cn --arg v "$ko" '{value: $v}')")
  [ "$code" = 200 ] || e2e_fail "PUT .../keys/openai-api-key: HTTP $code"
  code=$(m4_api m4-key-moonshot PUT /credential-profiles/m4-proxy/keys/moonshot-api-key "$(jq -cn --arg v "$km" '{value: $v}')")
  [ "$code" = 200 ] || e2e_fail "PUT .../keys/moonshot-api-key: HTTP $code"
  code=$(m4_api m4-env-new POST /environments '{"name":"m4-proxy"}')
  [ "$code" = 200 ] || e2e_fail "POST /environments: HTTP $code"
  env_id=$(jq -r '.environments[]? | select(.name == "m4-proxy") | .id' "$d/m4-env-new.body")
  [ -n "$env_id" ] || e2e_fail "the new environment m4-proxy is not in the answer"
  code=$(m4_api m4-env PUT "/environments/$env_id" "$(jq -cn --arg p "$prof_id" --arg d "$M1_DENY" '{safeForThirdParties: false,
    passAgentsCredentials: true, credentialProfileId: $p, envContents: ("BBRAFT_AGENTS_DENY=" + $d + "\n")}')")
  [ "$code" = 200 ] || e2e_fail "PUT /environments/$env_id: HTTP $code: $(jq -r '.code // empty' "$d/m4-env.body" 2>/dev/null)"
  id=$(e2e5_new m4 "$M1_TYPE" "$(jq -cn --arg d "$M1_DENY" '{ttlSeconds: 14400, environment: "m4-proxy", env: {BBRAFT_AGENTS_DENY: $d}}')")
  [[ $id == bx_* ]] || e2e_fail "no sandbox id"
  M4_ID=$id
  M1_TARGET=$id
  echo "sandbox $id in the environment m4-proxy (profile m4-proxy), created with BBRAFT_AGENTS_DENY=$M1_DENY"
  BBRAFT_API_KEY=$api_key "$B" push "$id" "$M1_OUT/kit" --to "$M1_GUEST" >"$work/logs/m4-push.out" 2>&1 ||
    e2e_fail "push the kit: $(tail -c 300 "$work/logs/m4-push.out" | e2e_redact)"
  BBRAFT_API_KEY=$api_key "$B" push "$id" "$M1_OUT/m4kit" --to "$M4_KIT" >>"$work/logs/m4-push.out" 2>&1 ||
    e2e_fail "push the m4 kit: $(tail -c 300 "$work/logs/m4-push.out" | e2e_redact)"
  m1_x 60 chmod +x "$M1_GUEST/llmmock" "$M1_GUEST/m1g.sh" "$M1_GUEST/m0drive.py" "$M1_GUEST/m1sleep.py" "$M4_KIT/m4g.sh" ||
    e2e_fail "chmod in the sandbox"
  m1_g 240 prepare
  m4_g 60 setup m4-oc m4-pi
  [ "$M1_FAILS" = 0 ] || e2e_fail "the set-up inside the sandbox failed: see the M1FAIL lines above"
  m1_say "wait: the agent server's hello (up to 120s)"
  e2e2_poll 120 m4_hello "$id" || e2e_fail "the agent server of $id did not say hello within 120s"
  rec0=$(m1_recn)
  code=$(m4_api m4-sbx-usage0 GET "/sandboxes/$id/ai-usage")
  [ "$code" = 200 ] || m1_bad m4-proxy "GET /sandboxes/$id/ai-usage: HTTP $code"
  m1_jq m4-proxy "the sandbox holds placeholders for its boot and names the profile" "$d/m4-sbx-usage0.body" \
    '.proxied == true and .credentialProfileId == $p and .blocked == false' --arg p "$prof_id"

  # 3. No real key in the sandbox.
  m4_g 120 envcheck "$M4_GURL"
  m4_g 120 scan "$M4_KEY_RE"
  m4_g 120 files

  # Installs, so that the turns below measure the proxy and not the network.
  for row in "${M4_INSTALL_S[@]}"; do
    read -r h n <<<"$row"
    m4_g "$n" install "$h" $((n - 30))
  done

  # 4. Two turns of each harness through the proxy.
  s0=$(m4_lines "$rec/spy.jsonl")
  m0=$(m4_lines "$rec/mock.jsonl")
  for row in "${M4_HARNESSES[@]}"; do
    IFS=: read -r h model rmodel route <<<"$row"
    mark=M4H-${h^^}
    body=$(jq -cn --arg h "$h" --arg m "$model" --arg p "$mark-T1 say hello through the proxy." \
      '{provider: $h, new: true, prompt: $p} + (if $m == "" then {} else {model: $m} end)')
    M4_AIPLOG_FROM=$(m4_lines "$work/logs/m4-aiproxy.log")
    m1_fact m4-proxy "${h}_turns_from=$(m4_now)"
    out=$(m4_prompt "m4-$h-t1" "$body")
    read -r pid conv <<<"$out"
    m1_fact m4-proxy "${h}_conversation=$conv"
    m4_finished "m4-$h-t1" "$pid" 300 || continue
    conv_of[$h]=$conv
    body=$(jq -cn --arg h "$h" --arg m "$model" --arg c "$conv" --arg p "$mark-T2 say hello again." \
      '{provider: $h, conversationId: $c, prompt: $p} + (if $m == "" then {} else {model: $m} end)')
    out=$(m4_prompt "m4-$h-t2" "$body")
    read -r pid conv <<<"$out"
    [ "$conv" = "${conv_of[$h]}" ] || m1_bad m4-proxy "$h's second turn is in conversation $conv, want ${conv_of[$h]}"
    m4_finished "m4-$h-t2" "$pid" 300 || true
    m1_fact m4-proxy "${h}_turns_to=$(m4_now)"
    m4_aiplog "$M4_AIPLOG_FROM" summary "$h"
  done
  : >"$dir/harness.ndjson"
  for row in "${M4_HARNESSES[@]}"; do
    IFS=: read -r h model rmodel route <<<"$row"
    jq -cn --arg n "$h" --arg m "$rmodel" --arg r "$route" --arg k "M4H-${h^^}" '{name: $n, model: $m, route: $r, marker: $k}' >>"$dir/harness.ndjson"
  done
  jq -s --arg o "$sha_o" --arg m "$sha_m" '{keys: {openai: $o, moonshot: $m}, harness: .}' "$dir/harness.ndjson" >"$dir/expect.json"
  m4_py records "$rec/spy.jsonl" "$rec/mock.jsonl" "$dir/expect.json" "$s0" "$m0"
  m4_g 60 configs "$M4_GURL"
  m4_g 120 scan "$M4_KEY_RE"

  # 5. Usage within 15 s.
  up=$(m4_lines "$rec/spy.jsonl")
  t0=$SECONDS
  for ((i = 0; i < 15; i++)); do
    code=$(m4_api m4-sbx-usage GET "/sandboxes/$id/ai-usage")
    if [ "$code" = 200 ] && python3 -I "$dir/m4check.py" usage "$rec/spy.jsonl" "$up" "$d/m4-sbx-usage.body" "$M4_U" "$M4_UK" quiet >/dev/null 2>&1; then
      break
    fi
    sleep 1
  done
  m1_fact m4-proxy "usage_matched_after_s=$((SECONDS - t0)) (want within 15)"
  [ "$code" = 200 ] || m1_bad m4-proxy "GET /sandboxes/$id/ai-usage: HTTP $code"
  m4_py usage "$rec/spy.jsonl" "$up" "$d/m4-sbx-usage.body" "$M4_U" "$M4_UK"
  code=$(m4_api m4-acct-usage GET /ai-usage)
  [ "$code" = 200 ] || m1_bad m4-proxy "GET /ai-usage: HTTP $code"
  m1_jq m4-proxy "GET /ai-usage holds the sandbox with the same rows" "$d/m4-acct-usage.body" \
    '([.sandboxes[] | select(.sandboxId == $id)] | length == 1) and
     ([.sandboxes[] | select(.sandboxId == $id)][0].usage | sort_by(.day, .credential, .model)) == ($s[0].usage | sort_by(.day, .credential, .model))' \
    --arg id "$id" --slurpfile s "$d/m4-sbx-usage.body"
  m1_cli 60 ai usage "$id" --json || m1_bad m4-proxy "bbraft ai usage $id --json failed"
  cp "$M1_CALL" "$d/m4-cli-usage.json"
  m1_jq m4-proxy "bbraft ai usage ID --json has the API's rows" "$d/m4-cli-usage.json" \
    '(.usage | sort_by(.day, .credential, .model)) == ($s[0].usage | sort_by(.day, .credential, .model))' --slurpfile s "$d/m4-sbx-usage.body"
  m1_cli 60 ai usage || m1_bad m4-proxy "bbraft ai usage failed"
  grep -qF "$id" "$M1_CALL" || m1_bad m4-proxy "bbraft ai usage does not list $id"

  # 6. Block and unblock.
  if [ -n "${conv_of[pi]:-}" ]; then
    m1_cli 60 ai block "$id" || m1_bad m4-proxy "bbraft ai block failed"
    t0=$SECONDS
    e2e2_poll 6 m4_guest_status_is 403 "$M4_GURL/openai/v1/models" OPENAI_API_KEY ||
      m1_bad m4-proxy "the guest's placeholder is not refused 403 within 6s of the block"
    out=$(e2e4_in_ok "$api_key" "$id" bash "$M4_KIT/m4g.sh" call "$M4_GURL/openai/v1/models" OPENAI_API_KEY || true)
    m1_fact m4-proxy "blocked_after_s=$((SECONDS - t0)) guest=$(printf '%s\n' "$out" | m4_vline)"
    [ "$(printf '%s\n' "$out" | m4_v status)" = 403 ] && [ "$(printf '%s\n' "$out" | m4_v code)" = ai_access_blocked ] ||
      m1_bad m4-proxy "the guest's refusal is not 403 in OpenAI's shape with code ai_access_blocked"
    while [ $((SECONDS - t0)) -lt 6 ]; do sleep 1; done
    spyb=$(m4_lines "$rec/spy.jsonl")
    out=$(m4_prompt m4-pi-blocked "$(jq -cn --arg c "${conv_of[pi]}" '{provider: "pi", model: "openai/m4-pi", conversationId: $c, prompt: "M4H-PI-BLOCKED say hello while blocked."}')")
    read -r pid conv <<<"$out"
    m4_ended m4-pi-blocked "$pid" 300
    [ "$M4_STATUS" = failed ] || m1_bad m4-proxy "the prompt while blocked is $M4_STATUS, want failed"
    grep -qiE '403|ai_access_blocked|blocked' "$d/m4-pi-blocked-run.error" ||
      m1_bad m4-proxy "the failed run's error does not carry the proxy's refusal: '$(head -c 200 "$d/m4-pi-blocked-run.error" | e2e_redact | tr '\n' ' ')'"
    n=$(($(m4_lines "$rec/spy.jsonl") - spyb))
    m1_fact m4-proxy "spy_requests_while_blocked=$n"
    [ "$n" = 0 ] || m1_bad m4-proxy "the host mock got $n request(s) while the sandbox was blocked"
    m1_cli 60 ai unblock "$id" || m1_bad m4-proxy "bbraft ai unblock failed"
    t0=$SECONDS
    e2e2_poll 6 m4_guest_status_is 200 "$M4_GURL/openai/v1/models" OPENAI_API_KEY ||
      m1_bad m4-proxy "the guest's placeholder is not accepted again within 6s of the unblock"
    m1_fact m4-proxy "unblocked_after_s=$((SECONDS - t0))"
    while [ $((SECONDS - t0)) -lt 6 ]; do sleep 1; done
    spyb=$(m4_lines "$rec/spy.jsonl")
    out=$(m4_prompt m4-pi-again "$(jq -cn --arg c "${conv_of[pi]}" '{provider: "pi", model: "openai/m4-pi", conversationId: $c, prompt: "M4H-PI-AGAIN say hello after the unblock."}')")
    read -r pid conv <<<"$out"
    m4_finished m4-pi-again "$pid" 300 || true
    n=$(tail -n +$((spyb + 1)) "$rec/spy.jsonl" | jq -s --arg s "$sha_o" '[.[] | select(.route == "openai" and .key_sha == $s and .status == 200)] | length')
    m1_fact m4-proxy "spy_requests_after_unblock=$n"
    [ "${n:-0}" -ge 1 ] || m1_bad m4-proxy "the prompt after the unblock did not reach the host mock with the profile's key"
  else
    m1_bad m4-proxy "the block step needs pi's conversation, which did not finish"
  fi

  # 7. The placeholder dies with the boot.
  p1=$(m4_placeholder)
  [[ $p1 =~ ^bbraft_ai_[A-Za-z0-9_-]{43}$ ]] || e2e_fail "the sandbox's OPENAI_API_KEY is not a placeholder"
  code=$(m4_hcall m4-p1-before "$p1")
  m1_fact m4-proxy "placeholder_from_host_before_stop=$code"
  [ "$code" = 200 ] || m1_bad m4-proxy "the sandbox's placeholder, sent from the host, answers $code, want 200"
  boot0=$(e2e5_boot_id "$id")
  e2e4_stopped "$id"
  e2e2_poll 10 m4_hcall_is 401 "$p1" || m1_bad m4-proxy "the placeholder of a stopped sandbox is not 401 within 10s (it is $(m4_hcall m4-hcall "$p1"))"
  m1_jq m4-proxy "the stopped sandbox's placeholder gets the OpenAI 401 shape" "$d/m4-hcall.body" '.error.code == "invalid_api_key"'
  ms=$(e2e5_resume "$id" '{}')
  e2e2_poll 90 e2e4_answers "$api_key" "$id" || e2e_fail "$id runs no commands within 90s of the start"
  boot1=$(e2e5_boot_id "$id")
  m1_fact m4-proxy "start_ms=$ms boot_changed=$([ -n "$boot1" ] && [ "$boot1" != "$boot0" ] && echo yes || echo no)"
  [ -n "$boot1" ] && [ "$boot1" != "$boot0" ] || m1_bad m4-proxy "the boot id did not change: the start was not a disk boot"
  if [ "$M1_MEM_ON" = 1 ]; then
    e2e5_mem "$id"
    m1_jq m4-proxy "the start restored from disk (lastResume)" "$work/secrets/p5-mem.body" '.lastResume.restoredFrom == "disk"'
  else
    m1_fact m4-proxy "disk_boot_evidence=boot id (the node has no memory snapshots)"
  fi
  m1_say "wait: a new placeholder in the sandbox (up to 120s)"
  e2e2_poll 120 m4_new_placeholder "$p1" || e2e_fail "no new placeholder in the sandbox within 120s of the start"
  p2=$(cat "$d/m4-p2")
  rm -f "$d/m4-p2"
  m1_fact m4-proxy "placeholder_changed_over_the_boot=$([ "$p2" != "$p1" ] && echo yes || echo no)"
  e2e2_poll 10 m4_hcall_is 200 "$p2" || m1_bad m4-proxy "the new placeholder does not work from the host within 10s"
  code=$(m4_hcall m4-p1-after "$p1")
  m1_fact m4-proxy "old_placeholder_after_the_boot=$code"
  [ "$code" = 401 ] || m1_bad m4-proxy "the old placeholder answers $code after the disk boot, want 401"
  p1="" p2=""

  # 8. The node's forward, and nothing else of the host.
  out=$(m4_in reach "$M4_GW" "$M4_FWD_PORT" | m4_v reach)
  m1_fact m4-proxy "guest_to_forward_port=$out"
  [ "$out" = open ] || m1_bad m4-proxy "the guest cannot open the forward port on the gateway"
  out=$(m4_in call "$M4_GURL/openai/v1/models" -)
  m1_fact m4-proxy "guest_through_forward_without_key=$(printf '%s\n' "$out" | m4_vline)"
  [ "$(printf '%s\n' "$out" | m4_v status)" = 401 ] && [ "$(printf '%s\n' "$out" | m4_v code)" = invalid_api_key ] ||
    m1_bad m4-proxy "a request through the forward without a key does not get the proxy's 401 invalid_api_key"
  out=$(m4_in reach "$addr" "$M4_PORT_PROXY" | m4_v reach)
  m1_fact m4-proxy "guest_to_aiproxy_listener=$out"
  [ "$out" = closed ] || m1_bad m4-proxy "the guest reaches the aiproxy listener's own address"
  code=$(e2e3_curl m4-gw "http://$M4_GW:$M4_PORT_GW/")
  m1_fact m4-proxy "host_to_gateway_listener=$code"
  [ "$code" = 200 ] || m1_bad m4-proxy "the host does not reach its own listener on the gateway ($code): the next check would prove nothing"
  out=$(m4_in reach "$M4_GW" "$M4_PORT_GW" | m4_v reach)
  m1_fact m4-proxy "guest_to_other_gateway_port=$out"
  [ "$out" = closed ] || m1_bad m4-proxy "the guest reaches another listening port of the gateway"

  # 9. A custom API on a private address; loopback refused.
  code=$(m4_api m4-custom PUT /credential-profiles/m4-proxy/custom-apis/M4CUSTOM \
    "$(jq -cn --arg v "$kc" --arg u "http://$addr:$M4_PORT_SPY_CUSTOM/openai/v1" '{value: $v, baseUrl: $u}')")
  m1_fact m4-proxy "custom_api_private_put=$code"
  if [ "$code" = 200 ]; then
    m1_say "wait: the custom API in the running sandbox (up to 120s)"
    if e2e2_poll 120 m4_guest_has M4CUSTOM_BASE_URL; then
      s0=$(m4_lines "$rec/spy.jsonl")
      m4_g 60 custom M4CUSTOM "$M4_GURL" M4H-CUSTOM
      [ "$(m3r_call_stdout | m4_v status)" = 200 ] || m1_bad m4-proxy "the guest's call through /custom/M4CUSTOM did not answer 200"
      m4_py custom "$rec/spy.jsonl" "$s0" "$sha_c"
    else
      m1_bad m4-proxy "the custom API did not reach the running sandbox within 120s"
    fi
  else
    m1_bad m4-proxy "PUT a custom API on the host's private address: HTTP $code, want 200 ($(jq -r '.code // empty' "$d/m4-custom.body" 2>/dev/null))"
  fi
  code=$(e2e3_curl m4-lo "http://127.0.0.1:$M4_PORT_SPY_CUSTOM/openai/v1/models" 'header = "Authorization: Bearer m4-probe-not-a-key"')
  m1_fact m4-proxy "host_to_custom_loopback_listener=$code"
  code=$(m4_api m4-custom-lo PUT /credential-profiles/m4-proxy/custom-apis/M4LOOP \
    "$(jq -cn --arg v "$kc" --arg u "http://127.0.0.1:$M4_PORT_SPY_CUSTOM/openai/v1" '{value: $v, baseUrl: $u}')")
  m1_fact m4-proxy "custom_api_loopback_put=$code code=$(jq -r '.code // "none"' "$d/m4-custom-lo.body" 2>/dev/null | head -c 60)"
  [ "$code" = 400 ] || m1_bad m4-proxy "PUT a custom API on 127.0.0.1: HTTP $code, want 400"

  # 10. The no-claude stage keeps its meaning.
  n=$(m1_recn)
  m1_fact m4-proxy "sandbox_mock_requests_in_the_stage=$((n - rec0)) host_mock_records=$(m4_lines "$rec/mock.jsonl")"
  [ "$n" = "$rec0" ] || m1_bad m4-proxy "the sandbox's own mock got $((n - rec0)) request(s): a harness did not go through the proxy"
  n=$(grep -c '"path":"/anthropic' "$rec/mock.jsonl" || true)
  [ "$n" = 0 ] || m1_bad m4-proxy "the host mock got $n request(s) on /anthropic"
  m1_g 180 noclaude

  # No dummy key in the run's output, its logs or the recording proxy's records.
  e2e_barrier || e2e_fail "capture barrier after the stage"
  for f in "$ko" "$km" "$kc"; do
    m3r_files_holding "$f" -r "$work/capture" "$M1_OUT" "$work/logs"
    [ "$M3R_HELD" = 0 ] || m1_bad m4-proxy "a dummy key is in $M3R_HELD file(s) of the run's output, logs or records"
  done
  m1_fact m4-proxy "secret_scan_of_the_output=done"

  # What the aiproxy role saw over the whole stage (counts), and every refused upgrade with its time (the windows of
  # each harness's turns are the *_turns_from/_to facts above).
  m4_aiplog 0 upgrade

  # Delete and put back.
  M1_TARGET=""
  M4_ID=""
  e2e2_delete "$id"
  code=$(m1_api m4-env-del DELETE "/environments/$env_id" "")
  [ "$code" = 200 ] || m1_bad m4-proxy "DELETE /environments/$env_id: HTTP $code, want 200"
  code=$(m1_api m4-prof-del DELETE /credential-profiles/m4-proxy "")
  [ "$code" = 200 ] || m1_bad m4-proxy "DELETE /credential-profiles/m4-proxy: HTTP $code, want 200"
  m1_cli 60 ai proxy off || m1_bad m4-proxy "bbraft ai proxy off failed"
  trap - EXIT
  (m4_put_back) || m1_bad m4-proxy "the servers and the node could not be put back (m4-proxy-restore tries again)"
  m4_m1_answers || m1_bad m4-proxy "the main sandbox does not answer after the node is put back (no-claude needs it)"
  m1_end
}

# m4-proxy-restore (always run, silent when the stage did not run): the put-back if the stage could not do it, then
# the proof that everything is as the run had it.
stage_m4_proxy_restore() {
  [ -f "$work/p5/m4.ran" ] || return 0
  e2e_stage "m4-proxy-restore"
  local role pid left=""
  m4_put_back
  [ -z "$(m4_aiproxy_procs)" ] || e2e_fail "an aiproxy process is left"
  m4_m1_answers || e2e_fail "the main sandbox does not answer an exec after the node is put back: no-claude could not look inside it"
  e2e3_roles_load
  for role in "${E2E3_ROLES[@]}"; do
    pid=${e2e3_role_pid[$role]:-}
    [ -n "$pid" ] || e2e_fail "role $role has no process"
    ! tr '\0' ' ' <"/proc/$pid/cmdline" | grep -q -- '-aiproxy\.' || left="$left $role"
  done
  [ -z "$left" ] || e2e_fail "roles still run with -aiproxy.* flags:$left"
  ! e2e_priv test -e "$(m4_dropin_file)" || e2e_fail "the node's drop-in is left"
  ! e2e_priv test -e "$(m4_ca_path)" || e2e_fail "the node's CA file is left"
  ! e2e4_node_prop ExecStart | grep -q aiproxy-forward || e2e_fail "the node still runs with -node.aiproxy-forward"
  ! m4_port_open "$M4_GW" "$M4_FWD_PORT" || e2e_fail "the forward port on the gateway still listens"
  [ ! -e "$(m4_keyfile)" ] || e2e_fail "the placeholder key file is left"
  for role in aiproxy spy mock gw; do [ ! -e "$work/pids/m4-$role" ] || e2e_fail "the stage's $role process is left"; done
  [ "$(m1_api m4-proxy-final GET /ai-proxy "")" = 200 ] || e2e_fail "GET /ai-proxy"
  e2e_jq '.enabled == false and .proxyUrl == ""' "$work/secrets/m4-proxy-final.body" ||
    e2e_fail "the switch is not off or proxy mode is still on: $(jq -c '{enabled, proxyUrl}' "$work/secrets/m4-proxy-final.body")"
  rm -f "$work/p5/m4.ran"
  echo "the servers run without -aiproxy.*, no aiproxy process, the node from its own unit, the key and the switch gone"
  e2e_pass
}
