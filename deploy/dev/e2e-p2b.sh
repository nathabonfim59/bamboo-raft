#!/usr/bin/env bash
# bamboo-raft two-node end-to-end for Phase 2b: lazy restore, hydration,
# prefetch, cache-aware placement, self-fence and the TLS node link. Run on one
# large throwaway KVM VM with everything e2e-p2.sh needs plus openssl:
#
#   BBRAFT_TEST_DATABASE_URL=postgres://... bash deploy/dev/e2e-p2b.sh
#
# Needs the integrated Phase 2b branch: a node binary with the TLS dial flags
# (-server.tls, -server.tls-ca-file, -server.tls-server-name), the self-fence
# (-node.self-fence-seconds) and lazy restore (Info lazy_restore), and the
# bbraft_node role's TLS and self-fence variables. On anything older the
# build and node-b stages refuse with a clear message.
#
# Topology: the one of e2e-p2.sh (see there), with these differences:
#   - Every node dials the server's node listener over TLS. The run makes a
#     throwaway CA and a server certificate (openssl) for the listener in
#     $work/tls (0700, keys 0600); the server gets -node.tls-cert-file/-key-file.
#     Node a (the role-rendered unit) gets bbraft_node_server_tls,
#     bbraft_node_server_tls_ca_file and bbraft_node_server_tls_server_name;
#     node b (a user process) gets the flags. No key material is ever printed:
#     every line of both keys joins the redaction list.
#   - Node b dials through a cuttable TCP proxy (deploy/dev/cutproxy) the
#     script controls: a cut stops forwarding and holds the connections open,
#     so only keepalive and the node's self-fence notice. TLS passes through
#     it untouched, so node b dials the proxy with -server.tls-server-name set
#     to the certificate's name.
#   - Short server intervals: node-lost grace 90 s, hydration poll 1 s,
#     reaper 10 s, snapshot interval 20 s. The server's rule is
#     S + 1 <= grace - 45 s and the node accepts S = 0 or 30..3600, so the
#     60 s minimum grace fits no self-fence: the run uses 90 s, node b runs
#     with S = 30 (the most 90 s allows is 44) and node a with S = 0, which
#     the server must warn about exactly once.
#   - Node b is sized for twenty small sandboxes (count-20), with higher
#     overcommit ceilings than e2e-p2.sh: the guests idle and the disks are
#     thin overlays of the base image.
#
# Stages (one PASS/FAIL line each; every /api/v1 response goes through the
# recording proxy and is validated by internal/compat):
#   preflight preflight-p2b build image helpers+baseline tls+cutproxy services
#   node-a lazy-write node-b tls-links lazy-resume prefetch cache-placement
#   fence-short fence-partition count-20 validate-api-v1-live
#   delete-all+leaks cutproxy+tls-teardown
#
# Optional environment: E2E_NODEB_EXTRA_FLAGS, E2E2_DIAG_ON_FAIL=1 and
# E2E_REUSE_IMAGE=1 as in e2e-p2.sh.
#
# Expected wall time on a fresh VM with a cached image: about 50-60 minutes
# (two node-loss graces, two 2 GiB restores, twenty sandboxes at the end).
#
# Self-test (no VM, server, node, Garage, Postgres or sudo; under a minute):
#
#   E2E_SELFTEST=1 bash deploy/dev/e2e-p2b.sh
#
# This script sources deploy/dev/e2e-p2.sh as a library (E2E_P2_LIB=1), which
# sources e2e-p1.sh (E2E_HELPERS_ONLY=1). It overrides only what differs.
set -euo pipefail
set -E

E2E_OUT=${E2E_OUT:-$HOME/.cache/bamboo-raft/p2b}
export E2E_OUT
e2e2b_here=$(dirname -- "${BASH_SOURCE[0]}")
# shellcheck source=deploy/dev/e2e-p2.sh
E2E_P2_LIB=1 source "$e2e2b_here/e2e-p2.sh"

# ---------------------------------------------------------------------------
# Constants and state (this script's own; the p2 library keeps its own).
# ---------------------------------------------------------------------------
E2E2_SNAPSHOT_INTERVAL=20      # -lifecycle.snapshot-interval-seconds
E2E2_NODE_LOST=90              # -lifecycle.node-lost-seconds: the smallest grace a node self-fence (>= 30 s) fits is 76 s
E2E2B_HYDRATION_POLL=1         # -lifecycle.hydration-poll-seconds
E2E2B_REAPER=10                # -lifecycle.reaper-seconds
E2E2B_FENCE_MARGIN=45          # the server's selfFenceMargin: inventory interval 30 s + 15 s
E2E2B_B_SELF_FENCE=30          # node b: the node's minimum; fits the 90 s grace (largest that fits: 44)
E2E2B_A_SELF_FENCE=0           # node a: no self-fence, the server must warn once
E2E2B_NODE_FENCE_MIN=30        # the node accepts 0 or 30..3600 (node.MinSelfFenceSeconds)
E2E2B_NODE_FENCE_MAX=3600      # node.MaxSelfFenceSeconds
# Names owned by part A (the node), CONFIRMED by part A on 2026-11-22:
E2E_NODEA_SELF_FENCE_VAR=bbraft_node_self_fence_seconds   # bbraft_node role variable
E2E_NODEB_SELF_FENCE_FLAG=-node.self-fence-seconds        # bbraft-node flag (env BBRAFT_NODE_SELF_FENCE_SECONDS)
E2E2B_FENCE_LOG_MSG='self-fence stopped VM'               # node WARN line per fenced VM
E2E2B_TLS_FLAGS=(-server.tls -server.tls-ca-file -server.tls-server-name)
E2E2B_TLS_NAME='node-link.e2e.invalid'   # the certificate's DNS name (never resolved)
E2E2B_BIG_MIB=2048                     # random data written in lazy-resume
E2E2B_EXEC_TIMEOUT=600                 # bbraft exec --timeout for the 2 GiB write and checksums (the sync maximum; the default is 30 s)
E2E2B_BIG_FILE=/home/user/e2e-big.bin
E2E2B_HYDRATE_BUDGET=900               # restore READY -> hydrated, seconds
E2E2B_COUNT=20
# Node b holds count-20 alone (a keeps one slot), so twenty small slots, and
# higher ceilings than e2e-p2.sh: on an 8 vCPU / 16 GiB VM with about 97 GiB
# free that is cpu 8.34, memory 9.41 and disk 21.04 (idle guests, thin disks).
E2E2_B_SLOTS=$E2E2B_COUNT
E2E2_MAX_CPU_OVERCOMMIT=12
E2E2_MAX_MEMORY_OVERCOMMIT=12
E2E2_MAX_DISK_OVERCOMMIT=30
E2E2_STAGES=(
  stage_preflight stage_preflight_p2b stage_build_p2b stage_image stage_helpers
  stage_tls_cut stage_services stage_node_a stage_lazy_write stage_node_b_p2b
  stage_tls_links stage_lazy_resume stage_prefetch stage_cache_placement
  stage_fence_short stage_fence_partition stage_count20 stage_validate_live
  stage_teardown_proof stage_cut_tls_teardown
)
tls_dir=""            # $work/tls: CA and server pair
cut_pid=""            # setsid leader of the cut proxy
cut_bin=""
cut_sock=""           # its control socket (0600, in a 0700 directory)
cut_addr=""           # the address node b dials
cut_state=""          # open | cut, as last confirmed by the proxy
sbig="" scache="" sfence="" spart=""
big_sha=""
e2e2b_count_ids=()

# ---------------------------------------------------------------------------
# Pure helpers (self-tested).
# ---------------------------------------------------------------------------
# e2e2b_fence_fits S GRACE: the server's rule, 0 < S and S + 1 <= GRACE - margin
# (internal/lifecycle/fence.go checkSelfFence; the fence fires at most S + 1 s
# after the last contact).
e2e2b_fence_fits() {
  local s=$1 grace=$2
  [ "$s" -gt 0 ] && [ $((s + 1)) -le $((grace - E2E2B_FENCE_MARGIN)) ]
}
# e2e2b_fence_max GRACE prints the largest S that fits GRACE.
e2e2b_fence_max() { echo $(($1 - E2E2B_FENCE_MARGIN - 1)); }
# e2e2b_fence_node_valid S: the node accepts S (-node.self-fence-seconds is 0
# or E2E2B_NODE_FENCE_MIN..E2E2B_NODE_FENCE_MAX; internal/node/fence.go).
e2e2b_fence_node_valid() {
  local s=$1
  [ "$s" -eq 0 ] || { [ "$s" -ge "$E2E2B_NODE_FENCE_MIN" ] && [ "$s" -le "$E2E2B_NODE_FENCE_MAX" ]; }
}

# e2e2b_node_flags_check HELP_TEXT: every node flag this script uses is in
# the node's -h output. Prints the refusal and returns 1 otherwise.
e2e2b_node_flags_check() {
  local help=$1 flag
  local -a old=(-node.vsock-cid-range -node.cpu-overcommit -node.memory-overcommit -node.disk-overcommit)
  e2e2b_help_has "$help" -s3.bucket || { echo "bbraft-node has no object-store flags (-s3.*): this script needs the integrated branch"; return 1; }
  for flag in "${old[@]}"; do
    e2e2b_help_has "$help" "$flag" || { echo "bbraft-node does not know node b's flag $flag: this script needs the integrated branch"; return 1; }
  done
  for flag in "${E2E2B_TLS_FLAGS[@]}" "$E2E_NODEB_SELF_FENCE_FLAG"; do
    e2e2b_help_has "$help" "$flag" || { echo "bbraft-node lacks $flag: this script needs the integrated Phase 2b node (part A)"; return 1; }
  done
}
# e2e2b_help_has HELP FLAG: FLAG is a whole flag name in Go's -h layout
# ("  -name" or "  -name type"), so -server.tls does not match -server.tls-ca-file.
e2e2b_help_has() {
  local re
  re="^[[:space:]]+${2//./\\.}([[:space:]]|\$)"
  grep -E -q -- "$re" <<<"$1"
}

# e2e2b_node_phase2b_check NODE LAZY FENCE WANT_FENCE: the inventory row of a
# registered node (nodes.lazy_restore, nodes.self_fence_seconds as text,
# "null" when not reported) shows a part A node with the configured fence.
e2e2b_node_phase2b_check() {
  local node=$1 lazy=$2 fence=$3 want=$4
  [ "$lazy" = true ] || { echo "node $node reports lazy_restore=$lazy: this script needs the integrated Phase 2b node (part A)"; return 1; }
  [ "$fence" = "$want" ] || { echo "node $node reports self_fence_seconds=$fence, want $want: this script needs the integrated Phase 2b node (part A) and its self-fence setting"; return 1; }
}

# e2e2b_require_tools TOOL...: refuses the first missing program.
e2e2b_require_tools() {
  local t
  for t in "$@"; do
    command -v "$t" >/dev/null 2>&1 || { echo "required program '$t' is not installed (openssl: the TLS material of the run)"; return 1; }
  done
}

# e2e2b_fenced_at SANDBOX < LOG prints fenced_at_unix_ms of the last
# "self-fence stopped VM" WARN line of the node (slog text) for SANDBOX; it
# returns 1 when there is none or the line lacks the field.
e2e2b_fenced_at() {
  awk -v id="$1" -v msg="msg=\"$E2E2B_FENCE_LOG_MSG\"" '
    index($0, "level=WARN") && index($0, msg) {
      sid = ""; at = ""
      if (match($0, / sandbox_id=[^ ]+/)) { sid = substr($0, RSTART + 12, RLENGTH - 12); gsub(/"/, "", sid) }
      if (match($0, / fenced_at_unix_ms=[0-9]+/)) at = substr($0, RSTART + 19, RLENGTH - 19)
      if (sid == id && at != "") last = at
    }
    END { if (last == "") exit 1; print last }'
}

# e2e2b_fence_warn_count NODE < SERVER_LOG: the server's self-fence warnings
# (slog JSON) about NODE.
e2e2b_fence_warn_count() {
  jq -R -r --arg n "$1" 'fromjson? | select(type == "object" and .level == "WARN" and .node == $n
    and ((.msg // "") | startswith("node has no self-fence") or startswith("self-fence fires after"))) | .msg' |
    wc -l | tr -d ' '
}

# e2e2b_prefetch_max SANDBOX < SERVER_LOG prints the largest entry count of
# the server's "restore prefetch" lines for SANDBOX (0 when there is none).
e2e2b_prefetch_max() {
  jq -R -r --arg s "$1" 'fromjson? | select(type == "object" and .msg == "restore prefetch" and .sandbox == $s) | (.entries // 0)' |
    sort -n | tail -1 | grep . || echo 0
}

# The GET /sandboxes/{id} shapes of a restore: still hydrating, with progress;
# and done.
E2E2B_JQ_HYDRATING='.sandbox.hydrated == false and .sandbox.hydratedAt == null
  and (.sandbox.hydration | type) == "object" and .sandbox.hydration.phase == "hydrating"
  and (.sandbox.hydration.entriesDone | type) == "number" and (.sandbox.hydration.entriesTotal | type) == "number"
  and .sandbox.hydration.percent <= 99'
E2E2B_JQ_HYDRATED='.sandbox.hydrated == true and .sandbox.hydratedAt != null and .sandbox.hydration == null'

# e2e2b_log_mark FILE prints its line count (0 when absent);
# e2e2b_log_since FILE MARK prints the lines after it.
e2e2b_log_mark() { if [ -f "$1" ]; then wc -l <"$1" | tr -d ' '; else echo 0; fi; }
e2e2b_log_since() { [ -f "$1" ] || return 0; tail -n "+$(($2 + 1))" "$1"; }

e2e2b_now_ms() { echo $(($(date +%s%N) / 1000000)); }

# ---------------------------------------------------------------------------
# TLS material.
# ---------------------------------------------------------------------------
# e2e2b_tls_make DIR NAME [REDACT_LIST]: a throwaway CA and a server pair for
# NAME and 127.0.0.1 in DIR (0700; keys 0600, certificates 0644). Every line
# of both keys is appended to REDACT_LIST. Nothing is printed.
e2e2b_tls_make() {
  local d=$1 name=$2 list=${3:-} serial
  mkdir -p "$d" && chmod 700 "$d" || return 1
  serial=0x$(head -c 16 /dev/urandom | od -An -tx1 | tr -d ' \n')
  (
    umask 077
    openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
      -keyout "$d/ca.key" -out "$d/ca.pem" -days 2 -subj "/CN=bbraft e2e throwaway CA" \
      -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" &&
      openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
        -keyout "$d/server.key" -out "$d/server.csr" -subj "/CN=$name" &&
      printf 'subjectAltName=DNS:%s,IP:127.0.0.1\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\n' "$name" >"$d/server.ext" &&
      openssl x509 -req -in "$d/server.csr" -CA "$d/ca.pem" -CAkey "$d/ca.key" -set_serial "$serial" \
        -days 2 -extfile "$d/server.ext" -out "$d/server.pem"
  ) >"$d/openssl.log" 2>&1 || { echo "openssl failed (see $d/openssl.log)"; return 1; }
  rm -f "$d/server.csr"
  chmod 600 "$d/ca.key" "$d/server.key" && chmod 644 "$d/ca.pem" "$d/server.pem" || return 1
  if [ -n "$list" ]; then
    grep -h -v -e '^-----' "$d/ca.key" "$d/server.key" >>"$list" || return 1
    chmod 600 "$list"
  fi
}

e2e2b_tls_remove() {
  [ -n "$tls_dir" ] || return 0
  case $tls_dir in "$work"/tls) ;; *) echo "TEARDOWN LEAK: refusing to remove $tls_dir"; return 1 ;; esac
  rm -rf -- "$tls_dir"
  [ ! -e "$tls_dir" ] || { echo "TEARDOWN LEAK: $tls_dir still exists"; return 1; }
  tls_dir=""
}

# ---------------------------------------------------------------------------
# The cut proxy in front of node b's link.
# ---------------------------------------------------------------------------
# e2e2b_cut_start UPSTREAM: starts $cut_bin under setsid with its control
# socket in $work/ctl (0700) and waits for its bound address.
e2e2b_cut_start() {
  local ctl=$work/ctl i
  mkdir -p "$ctl" && chmod 700 "$ctl" || return 1
  cut_sock=$ctl/cut.sock
  [ "${#cut_sock}" -lt 100 ] || { echo "cut proxy control socket path too long for a unix socket: $cut_sock"; return 1; }
  rm -f "$ctl/cut.addr"
  setsid "$cut_bin" -listen 127.0.0.1:0 -upstream "$1" -control "$cut_sock" -addr-file "$ctl/cut.addr" \
    >>"$work/logs/cutproxy.log" 2>&1 &
  cut_pid=$!
  for ((i = 0; i < 100; i++)); do
    if [ -s "$ctl/cut.addr" ] && [ -S "$cut_sock" ]; then
      cut_addr=$(head -1 "$ctl/cut.addr")
      [ "$(stat -c %a "$cut_sock")" = 600 ] || { echo "cut proxy control socket is not 0600"; return 1; }
      cut_state=open
      return 0
    fi
    kill -0 "$cut_pid" 2>/dev/null || { echo "cut proxy exited: $(tail -3 "$work/logs/cutproxy.log")"; return 1; }
    sleep 0.1
  done
  echo "cut proxy did not report its address within 10s"
  return 1
}

# e2e2b_cut_ctl METHOD VERB prints the proxy's JSON status after VERB.
e2e2b_cut_ctl() {
  curl -fsS --max-time 5 --unix-socket "$cut_sock" -X "$1" "http://cutproxy/$2"
}

# e2e2b_cut / e2e2b_restore switch the link and confirm the new state.
e2e2b_cut() { e2e2b_cut_set cut cut; }
e2e2b_restore() { e2e2b_cut_set restore open; }
e2e2b_cut_set() {
  local st
  st=$(e2e2b_cut_ctl POST "$1") || { echo "cut proxy control: $1 failed"; return 1; }
  [ "$(jq -r .state <<<"$st")" = "$2" ] || { echo "cut proxy state after $1: $st"; return 1; }
  cut_state=$2
}
e2e2b_cut_status() { e2e2b_cut_ctl GET status; }

# e2e2b_cut_stop: SIGTERM to its group, exit status 0, nothing of it left.
e2e2b_cut_stop() {
  local rc
  [ -n "$cut_pid" ] || return 0
  if ! e2e_reap_daemon "$cut_pid" 15; then
    echo "TEARDOWN LEAK: cut proxy process group survived"
    return 1
  fi
  rc=$E2E_DAEMON_RC
  cut_pid="" cut_state=""
  if [ -n "$cut_bin" ] && pgrep -f -- "^$cut_bin " >/dev/null 2>&1; then
    echo "TEARDOWN LEAK: a cut proxy process still runs"
    return 1
  fi
  [ -z "$cut_sock" ] || rm -f "$cut_sock"
  [ "$rc" = 0 ] || { echo "cut proxy exited with status $rc"; return 1; }
}

# ---------------------------------------------------------------------------
# Overrides of the p2 library.
# ---------------------------------------------------------------------------
# Node b: through the cut proxy, over TLS, with its self-fence. The default
# CID range unless E2E_NODEB_EXTRA_FLAGS is set (as in e2e-p2.sh).
# e2e2_nodeb_start puts these after its own -server.addr 127.0.0.1:7701, and
# Go's flag package keeps the last value of a repeated flag, so node b dials
# the cut proxy.
e2e2_nodeb_flags() {
  local -n _e2e2b_out=$1
  local -a _e2e2b_words
  read -r -a _e2e2b_words <<<"${E2E_NODEB_EXTRA_FLAGS-"-node.vsock-cid-range $E2E2_NODEB_CID_RANGE"}"
  _e2e2b_out=(${_e2e2b_words[@]+"${_e2e2b_words[@]}"}
    -server.addr "${cut_addr:-unset}" -server.tls -server.tls-ca-file "${tls_dir:-unset}/ca.pem"
    -server.tls-server-name "$E2E2B_TLS_NAME" "$E2E_NODEB_SELF_FENCE_FLAG" "$E2E2B_B_SELF_FENCE")
}

# Node a: the p2 object-store staging, plus the TLS and self-fence role
# variables. bbraft_node_server_tls_ca_file is a CONTROLLER path: the role
# stats and slurps it with become: false, as the invoking user, then installs
# its own root-owned copy on the node. So it points at the run's CA in
# $tls_dir (the user's 0700 directory), never into the root-only s3_root.
eval "$(declare -f e2e2_s3_stage | sed '1s/^e2e2_s3_stage/e2e2_s3_stage_p2/')"
e2e2_s3_stage() {
  e2e2_s3_stage_p2 || return 1
  e2e2b_nodea_vars "$a_vars" "$tls_dir/ca.pem" || return 1
}
# e2e2b_nodea_vars FILE CA_PATH adds node a's TLS and self-fence role
# variables to the extra-vars FILE.
e2e2b_nodea_vars() {
  local tmp=$1.tmp
  jq --arg ca "$2" --arg name "$E2E2B_TLS_NAME" --arg fvar "$E2E_NODEA_SELF_FENCE_VAR" \
    --argjson fence "$E2E2B_A_SELF_FENCE" \
    '. + {bbraft_node_server_tls: true, bbraft_node_server_tls_ca_file: $ca,
          bbraft_node_server_tls_server_name: $name} + {($fvar): $fence}' "$1" >"$tmp" || return 1
  chmod 600 "$tmp" && mv "$tmp" "$1"
}

# The sandboxes a failing stage touched, for the opt-in diagnostics.
e2e2_diag_ids() {
  local id seen=" " n=0 cand
  cand=("${sbig:-}" "${filler:-}" "${scache:-}" "${sfence:-}" "${spart:-}")
  cand+=("${e2e_ids[@]:$e2e2_stage_ids_from}")
  for id in "${cand[@]}"; do
    [[ $id == bx_* ]] || continue
    case $seen in *" $id "*) continue ;; esac
    seen="$seen$id "
    n=$((n + 1))
    [ "$n" -le "$E2E2_DIAG_MAX_SANDBOXES" ] || break
    printf '%s\n' "$id"
  done
}

# Failure dumps also show the cut proxy's log and state (redacted).
eval "$(declare -f e2e_dump | sed '1s/^e2e_dump/e2e2_dump_p2/')"
e2e_dump() {
  e2e2_dump_p2
  if [ -f "${work:-}/logs/cutproxy.log" ]; then
    echo "--- tail logs/cutproxy.log"; tail -20 "$work/logs/cutproxy.log" | e2e_redact | cut -c1-300
  fi
  if [ -n "$cut_pid" ]; then
    echo "--- cut proxy status: $(e2e2b_cut_status 2>&1 | e2e_redact | cut -c1-200)"
  fi
}

# Teardown: the link is restored first (node b must be reachable for the
# sweep), then the whole p2 teardown, then the cut proxy and the TLS
# directory (removed on every path, also when the work dir is kept).
eval "$(declare -f e2e_teardown | sed '1s/^e2e_teardown/e2e2_teardown/')"
e2e_teardown() { # $1 = original rc
  local rc=$1 leaks=0 msg
  set +e; trap - ERR
  if [ -n "$cut_pid" ] && [ "$cut_state" != open ]; then
    msg=$(e2e2b_restore 2>&1) || echo "TEARDOWN: could not restore node b's link before the sweep: $msg"
  fi
  e2e2_teardown "$rc" || leaks=1
  set +e; trap - ERR
  e2e2b_cut_stop || leaks=1
  e2e2b_tls_remove || leaks=1
  [ "$leaks" = 0 ]
}

# ---------------------------------------------------------------------------
# Database and log probes used by the stages.
# ---------------------------------------------------------------------------
e2e2b_events() { # ID TYPE [SINCE_EPOCH] -> count
  e2e2_sql "SELECT count(*) FROM public.sandbox_events WHERE sandbox_id=:'id' AND type=:'t'
    AND created_at >= to_timestamp(:'since'::bigint)" -v id="$1" -v t="$2" -v since="${3:-0}"
}
e2e2b_event_ms() { # ID TYPE -> created_at of the latest one, unix ms
  e2e2_sql "SELECT coalesce((extract(epoch FROM max(created_at)) * 1000)::bigint::text, '')
    FROM public.sandbox_events WHERE sandbox_id=:'id' AND type=:'t'" -v id="$1" -v t="$2"
}
e2e2b_has_event() { [ "$(e2e2b_events "$@")" -ge 1 ]; }
e2e2b_pending() { # ID -> true | false
  e2e2_sql "SELECT hydration_pending::text FROM public.sandboxes WHERE id=:'id'" -v id="$1"
}
e2e2b_hydrated() { [ "$(e2e2b_pending "$1")" = false ]; }
e2e2b_node_row() { # NODE -> "lazy fence"
  e2e2_sql "SELECT coalesce(lazy_restore::text,'null')||':'||coalesce(self_fence_seconds::text,'null')
    FROM public.nodes WHERE id=:'n'" -v n="$1"
}
e2e2b_warned() { [ "$(e2e2b_fence_warn_count "$1" <"$work/logs/server.log")" -ge 1 ]; }
e2e2b_more_free() { [ "$(e2e2b_free_mib "$1")" -gt "$(e2e2b_free_mib "$2")" ]; } # NODE1 NODE2
e2e2b_free_mib() { # NODE
  e2e2_sql "SELECT total_memory_mib - reserved_memory_mib FROM public.nodes WHERE id=:'n'" -v n="$1"
}
# e2e2b_observed_since NODE EPOCH: the inventory observed NODE at or after EPOCH.
e2e2b_observed_since() {
  local n
  n=$(e2e2_sql "SELECT count(*) FROM public.nodes WHERE id=:'n' AND last_up_at >= to_timestamp(:'t'::bigint)" \
    -v n="$1" -v t="$2") || return 1
  [ "$n" = 1 ]
}
# e2e2b_wait_fresh NODE: wait (bounded) for an inventory observation of NODE
# that is at most 2 s old, so a cut starts right after one.
e2e2b_wait_fresh() {
  e2e2_poll 45 e2e2b_observed_since "$1" "$(($(date +%s) - 2))" || e2e_fail "no fresh inventory observation of $1 within 45s"
}
e2e2b_fence_lines() { # a | b: the node's own log
  case $1 in
    a) e2e_priv timeout 30 journalctl -u "${_e2e_node_service:?}" -o cat --no-pager ;;
    b) cat "$(e2e2_node_dir b)/node.log" ;;
  esac
}
e2e2b_b_fenced() { e2e2b_fence_lines b | e2e2b_fenced_at "$1" >/dev/null; }
e2e2b_saved_ready() { # NAME
  local n
  n=$(e2e2_sql "SELECT count(*) FROM public.saved_snapshots WHERE owner_id=:'o'::uuid AND name=:'n'
    AND is_current AND deleted_at IS NULL AND status='ready'" -v o="$owner_uuid" -v n="$1") || return 1
  [ "$n" = 1 ]
}
e2e2b_save() { # ID NAME: saved snapshot, ready
  e2e_ok "$B" snapshot "$1" "$2"
  e2e2_poll 300 e2e2b_saved_ready "$2" || e2e_fail "saved snapshot $2 not ready within 300s"
}
e2e2b_get() { # ID: GET through the recording proxy into last-api.out
  local code
  code=$(api_curl GET "/sandboxes/$1")
  [ "$code" = 200 ] || e2e_fail "GET /sandboxes/$1: HTTP $code"
}
e2e2b_sha() { # ID -> sha256 of the big file inside the guest
  # The CLI's stdout is a file, so it prints the JSON envelope (JSON when
  # stdout is not a TTY); the sum is in .stdout. Reading 2 GiB, lazily while
  # hydrating, needs more than exec's 30 s default.
  e2e_ok "$B" exec "$1" --timeout "$E2E2B_EXEC_TIMEOUT" -- sha256sum "$E2E2B_BIG_FILE"
  jq -r '.stdout // empty' "$work/logs/last.out" | awk 'NF >= 2 && length($1) == 64 { print $1; exit }'
}
e2e2b_b_qemu_of() { # ID: QEMU processes of node b for this sandbox
  pgrep -f "qemu-system.*$(e2e2_node_dir b)/data/vms/$1" 2>/dev/null | wc -l | tr -d ' '
}
e2e2b_create_from() { # SAVED -> id
  local code id
  code=$(api_curl POST /sandboxes "{\"from\":\"$1\",\"type\":\"small\",\"ttlSeconds\":7200}")
  [ "$code" = 202 ] || e2e_fail "create from $1: HTTP $code"
  id=$(jq -r '.id // .sandbox.id // empty' "$work/logs/last-api.out")
  [[ $id == bx_* ]] || e2e_fail "create from $1: no bx_ id"
  e2e_ids+=("$id")
  printf '%s\n' "$id"
}

# ---------------------------------------------------------------------------
# Stages. Each is called at top level by e2e2_run_stages (never under
# if/&&/||), so errexit stays active inside.
# ---------------------------------------------------------------------------
stage_preflight_p2b() {
  e2e_stage "preflight-p2b"
  local msg
  msg=$(e2e2b_require_tools openssl) || e2e_fail "$msg"
  e2e2b_fence_node_valid "$E2E2B_B_SELF_FENCE" \
    || e2e_fail "node b's self-fence $E2E2B_B_SELF_FENCE is refused by the node (0 or $E2E2B_NODE_FENCE_MIN..$E2E2B_NODE_FENCE_MAX)"
  e2e2b_fence_node_valid "$E2E2B_A_SELF_FENCE" \
    || e2e_fail "node a's self-fence $E2E2B_A_SELF_FENCE is refused by the node (0 or $E2E2B_NODE_FENCE_MIN..$E2E2B_NODE_FENCE_MAX)"
  e2e2b_fence_fits "$E2E2B_B_SELF_FENCE" "$E2E2_NODE_LOST" \
    || e2e_fail "node b's self-fence $E2E2B_B_SELF_FENCE does not fit the ${E2E2_NODE_LOST}s grace (at most $(e2e2b_fence_max "$E2E2_NODE_LOST"))"
  if e2e2b_fence_fits "$E2E2B_A_SELF_FENCE" "$E2E2_NODE_LOST"; then
    e2e_fail "node a's self-fence $E2E2B_A_SELF_FENCE fits the grace: the warning check needs one that does not"
  fi
  echo "self-fence: b S=$E2E2B_B_SELF_FENCE fits grace ${E2E2_NODE_LOST}s (max $(e2e2b_fence_max "$E2E2_NODE_LOST")); a S=$E2E2B_A_SELF_FENCE must warn"
  e2e_pass
}

stage_build_p2b() {
  e2e_stage "build"
  make build >"$work/logs/build.log" 2>&1 || e2e_fail "make build (see logs/build.log)"
  local b help msg
  for b in bbraft bbraft-server bbraft-node; do
    [ -x "$repo/bin/$b" ] || e2e_fail "bin/$b missing"
  done
  help=$("$repo/bin/bbraft-node" -h 2>&1 || true)
  msg=$(e2e2b_node_flags_check "$help") || e2e_fail "$msg"
  e2e_pass
}

stage_tls_cut() {
  e2e_stage "tls+cutproxy"
  local msg
  cut_bin=$work/cutproxy
  go build -o "$cut_bin" ./deploy/dev/cutproxy >"$work/logs/cutproxy-build.log" 2>&1 || e2e_fail "cut proxy build (see logs/cutproxy-build.log)"
  tls_dir=$work/tls
  msg=$(e2e2b_tls_make "$tls_dir" "$E2E2B_TLS_NAME" "$work/secrets/redact.list") || e2e_fail "TLS material: $msg"
  openssl verify -CAfile "$tls_dir/ca.pem" "$tls_dir/server.pem" >"$work/logs/tls-verify.log" 2>&1 \
    || e2e_fail "the server certificate does not verify against the run's CA"
  # Not in $(...): e2e2b_cut_start sets cut_addr, cut_pid, cut_sock and
  # cut_state, which node b's flags and the teardown read in this shell.
  e2e2b_cut_start 127.0.0.1:7701 >"$work/logs/cutproxy-start.out" 2>&1 \
    || e2e_fail "cut proxy: $(cat "$work/logs/cutproxy-start.out")"
  [ -n "$cut_pid" ] && [ -n "$cut_addr" ] || e2e_fail "cut proxy: started but its address or pid is unknown"
  echo "TLS material in $tls_dir (keys 0600, never printed); node b dials $cut_addr (cut proxy -> 127.0.0.1:7701) as $E2E2B_TLS_NAME"
  e2e_pass
}

# Copied from e2e-p2.sh stage_services: the server command line differs (the
# node listener's TLS pair, hydration poll, reaper), and the p2 stage takes no
# extra server flags.
stage_services() {
  e2e_stage "services"
  umask 077
  head -c 32 /dev/urandom >"$work/secrets/master.key"
  head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n' >"$work/secrets/gateway.token"
  local inst token sha nodes_json=""
  for inst in a b; do
    token=$(head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n')
    printf %s "$token" >"$(e2e2_node_token_file "$inst")"
    sha=$(printf %s "$token" | sha256sum | cut -d' ' -f1)
    nodes_json="${nodes_json:+$nodes_json,}{\"id\":\"$(e2e2_node_id "$inst")\",\"tokenSha256\":\"$sha\"}"
    printf '%s\n' "$token" >>"$work/secrets/redact.list"
  done
  unset token
  printf '{"nodes":[%s]}' "$nodes_json" >"$work/secrets/nodes.json"
  api_key="bmb_$(head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n')"
  local owner
  owner="e2e-$(date +%s)-$RANDOM"
  printf '{"keys":[{"id":"main","owner":"%s","key":"%s"}]}' "$owner" "$api_key" >"$work/secrets/keys.json"
  printf %s "$BBRAFT_TEST_DATABASE_URL" >"$work/secrets/database-url-base"
  local master_hex
  master_hex=$(od -An -tx1 <"$work/secrets/master.key" | tr -d ' \n')
  { printf '%s\n' "$api_key" "$(cat "$work/secrets/gateway.token")" \
      "$BBRAFT_TEST_DATABASE_URL" "$master_hex"; } >>"$work/secrets/redact.list"
  chmod 600 "$work/secrets/redact.list"
  export E2E_REDACT_FILE=$work/secrets/redact.list
  unset master_hex
  e2e_new_database || e2e_fail "owned database creation"
  e2e2_garage_start

  setsid "$repo/bin/bbraft-server" -roles all \
    -server.listen 127.0.0.1:7710 -node.listen 127.0.0.1:7701 \
    -node.tls-cert-file "$tls_dir/server.pem" -node.tls-key-file "$tls_dir/server.key" \
    -server.public-url "$api_veth" \
    -database.url-file "$work/secrets/database-url" \
    -secrets.master-key-file "$work/secrets/master.key" \
    -node.gateway-token-file "$work/secrets/gateway.token" \
    -auth.keys-file "$work/secrets/keys.json" \
    -node.tokens-file "$work/secrets/nodes.json" \
    -s3.endpoint "$s3_endpoint" -s3.region "$E2E2_GARAGE_REGION" -s3.bucket "$E2E2_GARAGE_BUCKET" \
    -s3.path-style -s3.access-key-id "$s3_key_id" \
    -s3.secret-access-key-file "$work/secrets/s3-secret" \
    -lifecycle.snapshot-interval-seconds "$E2E2_SNAPSHOT_INTERVAL" \
    -lifecycle.node-lost-seconds "$E2E2_NODE_LOST" \
    -lifecycle.hydration-poll-seconds "$E2E2B_HYDRATION_POLL" \
    -lifecycle.reaper-seconds "$E2E2B_REAPER" -lifecycle.retry-seconds 2 -lifecycle.job-poll-seconds 5 \
    >"$work/logs/server.log" 2>&1 &
  server_pid=$!
  setsid "$work/e2e-p1-proxy" -listen "0.0.0.0:$E2E_PROXY_PORT" -upstream 127.0.0.1:7710 \
    -capture "$work/capture" >"$work/logs/proxy.log" 2>&1 &
  proxy_pid=$!
  e2e_wait_for 60 "server answers /me (direct)" \
    curl -fsS -o /dev/null "http://127.0.0.1:7710/api/v1/me" -H "Authorization: Bearer $api_key"
  e2e_wait_for 60 "proxy answers /me on loopback" \
    curl -fsS -o /dev/null "$api_local/api/v1/me" -H "Authorization: Bearer $api_key"
  e2e_wait_for 60 "node-link listener answers on 127.0.0.1:7701" \
    bash -c 'exec 3<>/dev/tcp/127.0.0.1/7701'
  printf %s "$api_key" | e2e_ok "$B" login --key-stdin --json
  local code
  code=$(api_curl GET /me)
  [ "$code" = 200 ] || e2e_fail "GET /me: HTTP $code"
  owner_uuid=$(jq -r '.user.id // empty' "$work/logs/last-api.out")
  [ -n "$owner_uuid" ] || e2e_fail "no .user.id from /me"
  api_started=1
  e2e_pass
}

# Node a exists alone: the 2 GiB sandbox is written there, then a filler
# takes a's one running slot so the resume must go to b.
stage_lazy_write() {
  e2e_stage "lazy-write"
  local a wrote
  a=$(e2e2_node_id a)
  sbig=$(e2e2_create e2e-big)
  e2e2_wait_ready "$sbig" "$a" 240
  e2e_ok "$B" exec "$sbig" --timeout "$E2E2B_EXEC_TIMEOUT" -- bash -lc "head -c $((E2E2B_BIG_MIB * 1024 * 1024)) /dev/urandom > '$E2E2B_BIG_FILE' && sync"
  big_sha=$(e2e2b_sha "$sbig")
  [ ${#big_sha} = 64 ] || e2e_fail "no sha256 of the big file"
  e2e2_write "$sbig" "$E2E2_FILE" file-big
  wrote=$(date +%s)
  e2e2_wait_gen_after "$sbig" "$wrote" 600
  e2e_ok "$B" stop "$sbig" --json
  e2e2_wait_stopped "$sbig"
  [ "$(e2e2_disk_node_of "$sbig")" = "$a" ] || e2e_fail "stopped $sbig's disk is not on node a"
  filler=$(e2e2_create e2e-filler)
  e2e2_wait_ready "$filler" "$a" 240
  echo "$sbig: ${E2E2B_BIG_MIB} MiB random data (sha256 ${big_sha:0:16}...), stopped on a; filler $filler holds a's slot"
  e2e_pass
}

stage_node_b_p2b() {
  e2e_stage "node-b"
  local row msg b
  b=$(e2e2_node_id b)
  e2e2_nodeb_start
  e2e2_poll 180 e2e2_nodeb_registered \
    || e2e_fail "node b did not register within 180s (tail: $(tail -3 "$(e2e2_node_dir b)/node.log" | e2e_redact | cut -c1-300))"
  row=$(e2e2b_node_row "$b") || e2e_fail "node b's inventory row"
  msg=$(e2e2b_node_phase2b_check "$b" "${row%%:*}" "${row#*:}" "$E2E2B_B_SELF_FENCE") || e2e_fail "$msg"
  row=$(e2e2b_node_row "$(e2e2_node_id a)") || e2e_fail "node a's inventory row"
  msg=$(e2e2b_node_phase2b_check "$(e2e2_node_id a)" "${row%%:*}" "${row#*:}" "$E2E2B_A_SELF_FENCE") || e2e_fail "$msg"
  e2e_pass
}

stage_tls_links() {
  e2e_stage "tls-links"
  local a b n rc
  a=$(e2e2_node_id a); b=$(e2e2_node_id b)
  # The one node listener speaks TLS with the run's certificate ...
  timeout 20 openssl s_client -connect 127.0.0.1:7701 -servername "$E2E2B_TLS_NAME" \
    -CAfile "$tls_dir/ca.pem" -verify_return_error -brief </dev/null >"$work/logs/tls-s_client.log" 2>&1 \
    || e2e_fail "TLS handshake with the node listener failed (see logs/tls-s_client.log)"
  # ... and refuses a plaintext gRPC (h2c) dial, so both registered links are TLS.
  if curl -sS --max-time 5 --http2-prior-knowledge -o /dev/null "http://127.0.0.1:7701/" >"$work/logs/plaintext-dial.log" 2>&1; then
    e2e_fail "a plaintext h2c dial to the node listener got an HTTP answer"
  else
    rc=$?
  fi
  echo "node listener: TLS handshake verified with the run's CA; plaintext h2c dial refused (curl exit $rc)"
  grep -i -h -E 'tls' "$work/logs/server.log" "$(e2e2_node_dir b)/node.log" 2>/dev/null | e2e_redact | cut -c1-200 | head -5 \
    | sed 's/^/informational log line: /' || true
  e2e2_nodeb_registered || e2e_fail "node b is not registered (through the cut proxy)"
  [ "$(jq -r .active <<<"$(e2e2b_cut_status)")" -ge 1 ] || e2e_fail "node b's link does not pass through the cut proxy"
  # The fence warning: exactly one for a (S=0), none for b (S=30 fits).
  e2e2_poll $((3 * E2E2B_REAPER + 10)) e2e2b_warned "$a" || true
  n=$(e2e2b_fence_warn_count "$a" <"$work/logs/server.log")
  [ "$n" = 1 ] || e2e_fail "the server logged $n self-fence warnings for node a (S=$E2E2B_A_SELF_FENCE), want exactly 1"
  n=$(e2e2b_fence_warn_count "$b" <"$work/logs/server.log")
  [ "$n" = 0 ] || e2e_fail "the server logged $n self-fence warnings for node b (S=$E2E2B_B_SELF_FENCE fits), want 0"
  e2e_pass
}

stage_lazy_resume() {
  e2e_stage "lazy-resume"
  local b t0 i sha during
  b=$(e2e2_node_id b)
  t0=$(date +%s)
  e2e_ok "$B" resume "$sbig" --json
  e2e2_wait_ready "$sbig" "$b" 600
  echo "$sbig ready on node b $(( $(date +%s) - t0 ))s after the resume (a is full)"
  # Ready while not hydrated, with progress. The live progress read is
  # bounded at 1.5 s on the server, so a null object is retried while the
  # restore is still pending.
  for ((i = 0; i < 10; i++)); do
    e2e2b_get "$sbig"
    jq -e "$E2E2B_JQ_HYDRATING" "$work/logs/last-api.out" >/dev/null && break
    jq -e '.sandbox.hydrated == false' "$work/logs/last-api.out" >/dev/null \
      || e2e_fail "$sbig was already hydrated at the first GET after READY: the lazy restore was not observable"
    sleep 0.5
  done
  jq -e "$E2E2B_JQ_HYDRATING" "$work/logs/last-api.out" >/dev/null \
    || e2e_fail "GET $sbig while pending never showed a hydration object: $(jq -c '.sandbox | {hydrated, hydratedAt, hydration}' "$work/logs/last-api.out")"
  echo "hydrating: $(jq -c '.sandbox.hydration' "$work/logs/last-api.out")"
  # The data while still unhydrated (the read itself pulls chunks in).
  if [ "$(e2e2b_pending "$sbig")" = true ]; then
    sha=$(e2e2b_sha "$sbig")
    [ "$sha" = "$big_sha" ] || e2e_fail "sha256 of the big file while hydrating: $sha, want $big_sha"
    during=$(e2e2b_pending "$sbig")
    if [ "$during" = true ]; then
      echo "sha256 matches WHILE unhydrated"
    else
      echo "INFORMATIONAL: sha256 matches, but hydration finished during the read"
    fi
  else
    echo "INFORMATIONAL: hydration finished before the in-flight checksum could start"
  fi
  e2e2_poll "$E2E2B_HYDRATE_BUDGET" e2e2b_hydrated "$sbig" || e2e_fail "$sbig not hydrated within ${E2E2B_HYDRATE_BUDGET}s"
  echo "$sbig hydrated $(( $(date +%s) - t0 ))s after the resume"
  e2e2b_get "$sbig"
  e2e_jq "$E2E2B_JQ_HYDRATED" "$work/logs/last-api.out"
  sha=$(e2e2b_sha "$sbig")
  [ "$sha" = "$big_sha" ] || e2e_fail "sha256 of the big file after hydration: $sha, want $big_sha"
  [ "$(e2e2b_events "$sbig" sandbox.hydrated "$t0")" = 1 ] \
    || e2e_fail "want exactly one sandbox.hydrated event for this restore, have $(e2e2b_events "$sbig" sandbox.hydrated "$t0")"
  e2e_pass
}

# The read order learned by that hydration is stored, and the next
# cross-node restore of the same disk sends it. Node b stops cleanly and
# becomes lost, so the stopped disk is released and the resume lands on a.
stage_prefetch() {
  e2e_stage "prefetch"
  local a b mark entries t0
  a=$(e2e2_node_id a); b=$(e2e2_node_id b)
  e2e2_poll 60 e2e2b_read_order_stored "$sbig" || e2e_fail "no learned read order for $sbig (snapshots.read_order of its restore source, sandboxes.read_order)"
  echo "read order stored: $(e2e2_sql "SELECT 'generation ' || coalesce(length(g.read_order)/4, 0) || ' entries, lineage ' || coalesce(length(s.read_order)/4, 0)
    FROM public.sandboxes s LEFT JOIN public.snapshots g ON g.id = s.restore_source_generation_id WHERE s.id=:'id'" -v id="$sbig")"
  e2e_ok "$B" stop "$sbig" --json
  e2e2_wait_stopped "$sbig"
  [ "$(e2e2_disk_node_of "$sbig")" = "$b" ] || e2e_fail "stopped $sbig's disk is not on node b"
  e2e2_nodeb_stop || e2e_fail "node b did not stop cleanly"
  t0=$(date +%s)
  e2e2_poll "$E2E2_MOVE_BUDGET" e2e2_disk_released "$sbig" \
    || e2e_fail "$sbig's disk was not released from node b within ${E2E2_MOVE_BUDGET}s"
  echo "$sbig's disk released from node b $(( $(date +%s) - t0 ))s after its stop"
  e2e2_delete "$filler"
  mark=$(e2e2b_log_mark "$work/logs/server.log")
  e2e_ok "$B" resume "$sbig" --json
  e2e2_wait_ready "$sbig" "$a" 600
  entries=$(e2e2b_log_since "$work/logs/server.log" "$mark" | e2e2b_prefetch_max "$sbig")
  [ "$entries" -gt 0 ] || e2e_fail "no 'restore prefetch' line with entries > 0 for $sbig's restore on node a"
  echo "restore prefetch for $sbig on node a: $entries entries"
  e2e2_tap_check "$sbig"
  e2e2_nodeb_start
  e2e2_poll 180 e2e2_nodeb_registered || e2e_fail "node b did not register again within 180s"
  e2e2_poll 240 e2e2_eviction_done "$b" "$sbig" \
    || e2e_fail "the stale copy of $sbig on node b was not deleted (eviction state: $(e2e2_eviction_state "$b" "$sbig"))"
  e2e_pass
}
e2e2b_read_order_stored() { # ID
  local n
  n=$(e2e2_sql "SELECT count(*) FROM public.sandboxes s LEFT JOIN public.snapshots g ON g.id = s.restore_source_generation_id
    WHERE s.id=:'id' AND (s.read_order IS NOT NULL OR g.read_order IS NOT NULL)" -v id="$1") || return 1
  [ "$n" = 1 ]
}

# A saved snapshot written on a: a new sandbox from it lands on a although b
# has far more free memory. Node a offers one small slot and it is free at
# the create (the source is deleted first), so a fits; b ranks first on
# memory alone. (The saved snapshot's locality and the cache score both name
# a here; the scheduler tests separate the two.)
stage_cache_placement() {
  e2e_stage "cache-placement"
  local a b writer fa fb
  a=$(e2e2_node_id a); b=$(e2e2_node_id b)
  e2e2b_save "$sbig" e2e-cache
  writer=$(e2e2_sql "SELECT g.node_id FROM public.saved_snapshots v JOIN public.snapshots g ON g.id = v.generation_id
    WHERE v.owner_id=:'o'::uuid AND v.name='e2e-cache' AND v.is_current AND v.deleted_at IS NULL" -v o="$owner_uuid")
  [ "$writer" = "$a" ] || e2e_fail "the saved snapshot's manifest was written by '$writer', want node a"
  e2e2_delete "$sbig"
  e2e2_poll 60 e2e2b_more_free "$b" "$a" || true
  fa=$(e2e2b_free_mib "$a"); fb=$(e2e2b_free_mib "$b")
  [ "$fb" -gt "$fa" ] || e2e_fail "node b must have more free memory than node a (b $fb MiB, a $fa MiB)"
  [ "$fa" -ge "$E2E2_SMALL_MEMORY_MIB" ] || e2e_fail "node a has no room for a small sandbox ($fa MiB free)"
  scache=$(e2e2b_create_from e2e-cache)
  e2e2_wait_ready "$scache" "" 600
  [ "$(e2e2_node_of "$scache")" = "$a" ] || e2e_fail "$scache from e2e-cache landed on '$(e2e2_node_of "$scache")', want node a (free memory: a $fa MiB, b $fb MiB)"
  echo "$scache from e2e-cache on node a (the manifest's writer), free memory a $fa MiB < b $fb MiB"
  e2e2_expect_file "$scache" "$E2E2_FILE" file-big
  e2e_pass
}

# A cut longer than the fence and shorter than the grace: b fences, the link
# returns, the sandbox runs again on b, never moved.
stage_fence_short() {
  e2e_stage "fence-short"
  local b cut_s t_cut t_restore at n
  b=$(e2e2_node_id b)
  cut_s=$((E2E2B_B_SELF_FENCE + 15))
  sfence=$(e2e2_create e2e-fence)
  e2e2_wait_ready "$sfence" "$b" 240
  e2e2_write "$sfence" "$E2E2_FILE" file-fence
  e2e2_wait_gen_after "$sfence" "$(date +%s)" 180
  e2e2b_wait_fresh "$b"
  e2e2b_cut || e2e_fail "cut of node b's link failed"
  t_cut=$(e2e2b_now_ms)
  e2e2_poll "$cut_s" e2e2b_b_fenced "$sfence" || true
  while [ $(($(e2e2b_now_ms) - t_cut)) -lt $((cut_s * 1000)) ]; do sleep 0.5; done
  e2e2b_restore || e2e_fail "restore of node b's link failed"
  t_restore=$(e2e2b_now_ms)
  echo "node b's link was cut for $(((t_restore - t_cut) / 1000))s (fence ${E2E2B_B_SELF_FENCE}s, grace ${E2E2_NODE_LOST}s)"
  at=$(e2e2b_fence_lines b | e2e2b_fenced_at "$sfence") || e2e_fail "node b logged no '$E2E2B_FENCE_LOG_MSG' line for $sfence"
  [ "$at" -ge "$t_cut" ] && [ "$at" -le "$t_restore" ] || e2e_fail "fenced_at $at is outside the cut [$t_cut, $t_restore]"
  echo "node b fenced $sfence $(((at - t_cut) / 1000))s into the cut"
  e2e2_poll 240 e2e2b_has_event "$sfence" sandbox.fence_resumed || e2e_fail "no sandbox.fence_resumed event for $sfence within 240s of the restore"
  n=$(e2e2b_events "$sfence" sandbox.fence_resumed); [ "$n" = 1 ] || e2e_fail "$n sandbox.fence_resumed events for $sfence, want 1"
  n=$(e2e2b_events "$sfence" sandbox.moved); [ "$n" = 0 ] || e2e_fail "$sfence moved ($n sandbox.moved events) during a cut shorter than the grace"
  e2e2_ready_on "$sfence" "$b" || e2e_fail "$sfence is not ready on node b after the unfence"
  e2e2_expect_file "$sfence" "$E2E2_FILE" file-fence
  [ "$(e2e2b_b_qemu_of "$sfence")" -ge 1 ] || e2e_fail "no QEMU of $sfence runs on node b after the unfence"
  e2e_pass
}

# A cut longer than the grace plus a reaper round: the server moves the
# sandbox to a, b fenced its VM before the move, and b's copy is deleted
# (never started) when the link returns.
stage_fence_partition() {
  e2e_stage "fence-partition"
  local a b t_cut t_move at moved t_restore seen=0 i
  a=$(e2e2_node_id a); b=$(e2e2_node_id b)
  # Node loss moves b's sandboxes in id order and a fits one small sandbox:
  # b must hold only spart at the cut, or fence-short's sfence (still ready
  # on b) could take a's slot. a's one slot is the destination.
  e2e2_delete "$sfence"
  e2e2_delete "$scache"
  spart=$(e2e2_create e2e-part)
  e2e2_wait_ready "$spart" "$b" 240
  e2e2_write "$spart" "$E2E2_FILE" file-part
  e2e2_wait_gen_after "$spart" "$(date +%s)" 180
  e2e2b_wait_fresh "$b"
  e2e2b_cut || e2e_fail "cut of node b's link failed"
  t_cut=$(e2e2b_now_ms)
  e2e2_wait_ready "$spart" "$a" "$E2E2_MOVE_BUDGET"
  e2e2_poll 30 e2e2b_has_event "$spart" sandbox.moved || e2e_fail "$spart is on node a without a sandbox.moved event"
  t_move=$(e2e2b_now_ms)
  [ $((t_move - t_cut)) -ge $((E2E2_NODE_LOST * 1000)) ] || e2e_fail "$spart moved $(((t_move - t_cut) / 1000))s into the cut, before the ${E2E2_NODE_LOST}s grace"
  while [ $(($(e2e2b_now_ms) - t_cut)) -lt $(((E2E2_NODE_LOST + E2E2B_REAPER + 5) * 1000)) ]; do sleep 0.5; done
  # No double run: b fenced its copy before the server moved it.
  at=$(e2e2b_fence_lines b | e2e2b_fenced_at "$spart") || e2e_fail "node b logged no '$E2E2B_FENCE_LOG_MSG' line for $spart"
  moved=$(e2e2b_event_ms "$spart" sandbox.moved)
  [ -n "$moved" ] || e2e_fail "no sandbox.moved time for $spart"
  [ "$at" -lt "$moved" ] || e2e_fail "node b fenced $spart at $at ms, not before the move at $moved ms (double run)"
  echo "node b fenced $spart $(((moved - at) / 1000))s before the move; $spart ready on node a $(((t_move - t_cut) / 1000))s into the cut"
  e2e2_expect_file "$spart" "$E2E2_FILE" file-part
  e2e2_tap_check "$spart"
  e2e2b_restore || e2e_fail "restore of node b's link failed"
  t_restore=$(date +%s)
  for ((i = 0; i < 240; i++)); do
    [ "$(e2e2b_b_qemu_of "$spart")" = 0 ] || seen=1
    if e2e2b_observed_since "$b" "$t_restore" && e2e2_eviction_done "$b" "$spart"; then break; fi
    sleep 1
  done
  e2e2b_observed_since "$b" "$t_restore" || e2e_fail "node b was not observed again within 240s of the restore"
  e2e2_eviction_done "$b" "$spart" || e2e_fail "b's copy of $spart was not deleted (eviction state: $(e2e2_eviction_state "$b" "$spart"))"
  [ "$seen" = 0 ] && [ "$(e2e2b_b_qemu_of "$spart")" = 0 ] || e2e_fail "a QEMU of $spart ran on node b after the link returned"
  [ "$(e2e2b_events "$spart" sandbox.fence_resumed)" = 0 ] || e2e_fail "the fenced copy of $spart on b was started again"
  [ "$(e2e2_node_of "$spart")" = "$a" ] || e2e_fail "$spart left node a"
  e2e_pass
}

stage_count20() {
  e2e_stage "count-20"
  local code id n_a n_b a b n t0
  a=$(e2e2_node_id a); b=$(e2e2_node_id b)
  e2e2b_save "$spart" e2e-count
  e2e2_delete "$spart"
  t0=$(date +%s)
  code=$(api_curl POST /sandboxes "{\"from\":\"e2e-count\",\"count\":$E2E2B_COUNT,\"type\":\"small\",\"ttlSeconds\":7200}")
  [ "$code" = 202 ] || e2e_fail "create from e2e-count count $E2E2B_COUNT: HTTP $code"
  mapfile -t e2e2b_count_ids < <(jq -r '.sandboxes[]?.id' "$work/logs/last-api.out")
  [ "${#e2e2b_count_ids[@]}" = "$E2E2B_COUNT" ] || e2e_fail "count $E2E2B_COUNT returned ${#e2e2b_count_ids[@]} sandboxes"
  for id in "${e2e2b_count_ids[@]}"; do e2e_ids+=("$id"); done
  for id in "${e2e2b_count_ids[@]}"; do e2e2_wait_ready "$id" "" 900; done
  echo "$E2E2B_COUNT ready $(( $(date +%s) - t0 ))s after the create"
  for id in "${e2e2b_count_ids[@]}"; do
    e2e2_poll "$E2E2B_HYDRATE_BUDGET" e2e2b_hydrated "$id" || e2e_fail "$id not hydrated within ${E2E2B_HYDRATE_BUDGET}s"
  done
  echo "$E2E2B_COUNT hydrated $(( $(date +%s) - t0 ))s after the create"
  n_a=0; n_b=0
  for id in "${e2e2b_count_ids[@]}"; do
    n=$(e2e2b_events "$id" sandbox.hydrated)
    [ "$n" = 1 ] || e2e_fail "$id has $n sandbox.hydrated events, want 1"
    e2e2_expect_file "$id" "$E2E2_FILE" file-part
    case $(e2e2_node_of "$id") in
      "$a") n_a=$((n_a + 1)) ;;
      "$b") n_b=$((n_b + 1)) ;;
      *) e2e_fail "$id is on neither node" ;;
    esac
  done
  e2e2b_get "${e2e2b_count_ids[0]}"
  e2e_jq "$E2E2B_JQ_HYDRATED" "$work/logs/last-api.out"
  echo "$E2E2B_COUNT sandboxes from e2e-count: $n_a on node a, $n_b on node b; one sandbox.hydrated event each"
  e2e_pass
}

stage_cut_tls_teardown() {
  e2e_stage "cutproxy+tls-teardown"
  e2e2b_cut_stop || e2e_fail "cut proxy did not stop cleanly"
  e2e2b_tls_remove || e2e_fail "TLS directory not removed"
  e2e_pass
}

# ---------------------------------------------------------------------------
# Self-test. Children source this script as a library with fakes; nothing
# here starts a server, a node, Garage, Postgres or uses sudo. The only real
# processes are the cut proxy (built here) and a loopback echo server.
# ---------------------------------------------------------------------------
e2e2b_selftest() {
  local out self=${BASH_SOURCE[0]} child repo_root
  repo_root=$(cd "$e2e2b_here/../.." && pwd)
  mkdir -p "$E2E_OUT"
  out=$E2E_OUT/e2e-p2b-selftest
  rm -rf "$out"; mkdir -p "$out"
  echo "selftest artifacts: $out"
  fail() { echo "SELFTEST FAIL: $*"; exit 1; }

  # 1. Syntax.
  bash -n "$self" || fail "syntax of e2e-p2b.sh"
  bash -n "$e2e2b_here/e2e-p2.sh" || fail "syntax of e2e-p2.sh"
  echo "PASS syntax"

  # 2. Stage order and the runner.
  child=$out/order.sh
  cat >"$child" <<'CHILD'
set -euo pipefail; set -E
E2E_P2B_LIB=1 source "$1"
want="stage_preflight stage_preflight_p2b stage_build_p2b stage_image stage_helpers stage_tls_cut stage_services stage_node_a stage_lazy_write stage_node_b_p2b stage_tls_links stage_lazy_resume stage_prefetch stage_cache_placement stage_fence_short stage_fence_partition stage_count20 stage_validate_live stage_teardown_proof stage_cut_tls_teardown"
[ "${E2E2_STAGES[*]}" = "$want" ] || { echo "order: ${E2E2_STAGES[*]}"; exit 3; }
for s in "${E2E2_STAGES[@]}"; do declare -F "$s" >/dev/null || { echo "no function $s"; exit 4; }; done
calls=""
for s in "${E2E2_STAGES[@]}"; do eval "$s() { calls=\"\$calls $s\"; }"; done
e2e2_run_stages
[ "${calls# }" = "$want" ] || { echo "ran: $calls"; exit 5; }
CHILD
  e2e_run_rc "$out/order.out" bash "$child" "$self"
  [ "$E2E_RC" = 0 ] || { cat "$out/order.out"; fail "stage order (rc $E2E_RC)"; }
  echo "PASS stage-order"

  # 3. Preflight refusals: node flags, lazy restore and self-fence of the
  #    registered nodes, openssl.
  child=$out/preflight.sh
  cat >"$child" <<'CHILD'
set -euo pipefail; set -E
E2E_P2B_LIB=1 source "$1"
help_full=$'Usage of bbraft-node:\n  -node.cpu-overcommit float\n    \tx\n  -node.disk-overcommit float\n    \tx\n  -node.memory-overcommit float\n    \tx\n  -node.self-fence-seconds uint\n    \tx\n  -node.vsock-cid-range string\n    \tx\n  -s3.bucket string\n    \tx\n  -server.tls\n    \tdial TLS\n  -server.tls-ca-file string\n    \tx\n  -server.tls-server-name string\n    \tx'
fake=$2/fake-node; mkdir -p "$2"
mkfake() { printf '#!/usr/bin/env bash\ncat <<"EOF" >&2\n%s\nEOF\nexit 2\n' "$1" >"$fake"; chmod +x "$fake"; }
check() { local help; help=$("$fake" -h 2>&1 || true); e2e2b_node_flags_check "$help"; }
mkfake "$help_full"; check >/dev/null || { echo "a full Phase 2b node was refused: $(check)"; exit 3; }
# Today's node: no TLS dial flags, no self-fence.
mkfake "$(grep -v -e '-server.tls' -e 'self-fence' -e 'dial TLS' <<<"$help_full")"
rc=0; msg=$(check) || rc=$?
[ "$rc" = 1 ] && [ "$msg" = "bbraft-node lacks -server.tls: this script needs the integrated Phase 2b node (part A)" ] || { echo "no -server.tls: rc $rc: $msg"; exit 4; }
echo "refused: $msg"
# -server.tls alone must not be satisfied by -server.tls-ca-file.
mkfake "$(awk '/^  -server.tls$/ { skip = 2 } skip > 0 { skip--; next } { print }' <<<"$help_full")"
rc=0; msg=$(check) || rc=$?
[ "$rc" = 1 ] && case $msg in *"lacks -server.tls:"*) true ;; *) false ;; esac || { echo "-server.tls matched by a longer flag: rc $rc: $msg"; exit 5; }
for f in -server.tls-ca-file -server.tls-server-name -node.self-fence-seconds; do
  mkfake "$(grep -v -e "^  $f " <<<"$help_full")"
  rc=0; msg=$(check) || rc=$?
  [ "$rc" = 1 ] && [ "$msg" = "bbraft-node lacks $f: this script needs the integrated Phase 2b node (part A)" ] || { echo "no $f: rc $rc: $msg"; exit 6; }
done
mkfake "$(grep -v -e '-s3.bucket' <<<"$help_full")"
rc=0; msg=$(check) || rc=$?; [ "$rc" = 1 ] && case $msg in *object-store*) true ;; *) false ;; esac || { echo "no -s3.bucket: $msg"; exit 7; }
# lazy_restore and self_fence_seconds of a registered node.
e2e2b_node_phase2b_check e2e-node-b true 10 10 || exit 8
rc=0; msg=$(e2e2b_node_phase2b_check e2e-node-b false 10 10) || rc=$?
[ "$rc" = 1 ] && [ "$msg" = "node e2e-node-b reports lazy_restore=false: this script needs the integrated Phase 2b node (part A)" ] || { echo "lazy false: rc $rc: $msg"; exit 9; }
echo "refused: $msg"
rc=0; msg=$(e2e2b_node_phase2b_check e2e-node-b null null 10) || rc=$?
[ "$rc" = 1 ] && case $msg in *"lazy_restore=null"*"part A"*) true ;; *) false ;; esac || { echo "lazy null: $msg"; exit 10; }
rc=0; msg=$(e2e2b_node_phase2b_check e2e-node-b true null 10) || rc=$?
[ "$rc" = 1 ] && case $msg in *"self_fence_seconds=null, want 10"*) true ;; *) false ;; esac || { echo "fence null: $msg"; exit 11; }
# The probe reads the inventory row through e2e2_sql.
e2e2_sql() { echo "false:10"; }
row=$(e2e2b_node_row e2e-node-b); rc=0; msg=$(e2e2b_node_phase2b_check e2e-node-b "${row%%:*}" "${row#*:}" 10) || rc=$?
[ "$rc" = 1 ] || { echo "row false:10 accepted"; exit 12; }
# openssl missing.
e2e2b_require_tools jq || exit 13
rc=0; msg=$(PATH=/nonexistent e2e2b_require_tools openssl) || rc=$?
[ "$rc" = 1 ] && case $msg in "required program 'openssl' is not installed"*) true ;; *) false ;; esac || { echo "openssl missing: rc $rc: $msg"; exit 14; }
echo "refused: $msg"
# The stages use exactly these checks.
declare -f stage_build_p2b | grep -q 'e2e2b_node_flags_check "\$help"' || exit 15
declare -f stage_node_b_p2b | grep -q 'e2e2b_node_phase2b_check "\$b"' || exit 16
declare -f stage_preflight_p2b | grep -q 'e2e2b_require_tools openssl' || exit 17
CHILD
  e2e_run_rc "$out/preflight.out" bash "$child" "$self" "$out/preflight"
  [ "$E2E_RC" = 0 ] || { cat "$out/preflight.out"; fail "preflight refusals (rc $E2E_RC)"; }
  sed 's/^/  /' "$out/preflight.out"
  echo "PASS preflight-refusals"

  # 4. Self-fence arithmetic, and the names part A owns.
  child=$out/fence.sh
  cat >"$child" <<'CHILD'
set -euo pipefail; set -E
E2E_P2B_LIB=1 source "$1"
e2e2b_fence_fits 10 60 || { echo "S=10 refused for grace 60"; exit 3; }
e2e2b_fence_fits 14 60 || { echo "S=14 refused for grace 60"; exit 4; }
if e2e2b_fence_fits 15 60; then echo "S=15 accepted for grace 60"; exit 5; fi
if e2e2b_fence_fits 0 60; then echo "S=0 accepted"; exit 6; fi
e2e2b_fence_fits 60 120 || exit 7
if e2e2b_fence_fits 75 120; then echo "S=75 accepted for grace 120"; exit 8; fi
[ "$(e2e2b_fence_max 60)" = 14 ] && [ "$(e2e2b_fence_max 120)" = 74 ] || exit 9
e2e2b_fence_fits "$E2E2B_B_SELF_FENCE" "$E2E2_NODE_LOST" || exit 10
if e2e2b_fence_fits "$E2E2B_A_SELF_FENCE" "$E2E2_NODE_LOST"; then exit 11; fi
# The node accepts 0 or 30..3600, and both nodes' values are ones it accepts.
e2e2b_fence_node_valid 0 && e2e2b_fence_node_valid 30 && e2e2b_fence_node_valid 3600 || { echo "node range refuses 0, 30 or 3600"; exit 21; }
for v in 1 10 29 3601; do if e2e2b_fence_node_valid "$v"; then echo "node range accepts S=$v"; exit 22; fi; done
e2e2b_fence_node_valid "$E2E2B_B_SELF_FENCE" || { echo "node b's S=$E2E2B_B_SELF_FENCE is refused by the node (0 or 30..3600)"; exit 23; }
e2e2b_fence_node_valid "$E2E2B_A_SELF_FENCE" || { echo "node a's S=$E2E2B_A_SELF_FENCE is refused by the node"; exit 24; }
[ "$E2E_NODEA_SELF_FENCE_VAR" = bbraft_node_self_fence_seconds ] && [ "$E2E_NODEB_SELF_FENCE_FLAG" = -node.self-fence-seconds ] || exit 12
# Node b's flags and node a's role variables carry them.
work=$2; mkdir -p "$work"; cut_addr=127.0.0.1:40001; tls_dir=$work/tls
unset E2E_NODEB_EXTRA_FLAGS
e2e2_nodeb_flags f
want="-node.vsock-cid-range $E2E2_NODEB_CID_RANGE -server.addr 127.0.0.1:40001 -server.tls -server.tls-ca-file $work/tls/ca.pem -server.tls-server-name $E2E2B_TLS_NAME -node.self-fence-seconds 30"
[ "${f[*]}" = "$want" ] || { echo "node b flags: ${f[*]}"; exit 13; }
printf '{"bbraft_node_capacity_vcpus":2}' >"$work/vars.json"
e2e2b_nodea_vars "$work/vars.json" /etc/bbraft-e2e-s3-x/ca.pem
jq -e '.bbraft_node_server_tls == true and .bbraft_node_server_tls_ca_file == "/etc/bbraft-e2e-s3-x/ca.pem"
  and .bbraft_node_server_tls_server_name == "node-link.e2e.invalid" and .bbraft_node_self_fence_seconds == 0
  and .bbraft_node_capacity_vcpus == 2' "$work/vars.json" >/dev/null || { cat "$work/vars.json"; exit 14; }
[ "$(stat -c %a "$work/vars.json")" = 600 ] || exit 15
# Node a's role reads the CA source on the controller as the invoking user
# (validate.yml stats and slurps it with become: false), so the staged
# path must be readable without root: never inside the root-only s3_root.
e2e2_s3_stage_p2() { return 0; }
e2e_priv() { echo "priv $*" >>"$work/priv.calls"; }
s3_root=/etc/bbraft-e2e-s3-x; a_vars=$work/a-vars.json; printf '{}' >"$a_vars"
mkdir -p "$tls_dir"; chmod 700 "$tls_dir"; printf 'CA\n' >"$tls_dir/ca.pem"
e2e2_s3_stage || { echo "node a staging failed"; exit 25; }
ca=$(jq -r .bbraft_node_server_tls_ca_file "$a_vars")
[ -r "$ca" ] || { echo "node a's CA source $ca is not readable by the controller user"; exit 26; }
CHILD
  e2e_run_rc "$out/fence.out" bash "$child" "$self" "$out/fence"
  [ "$E2E_RC" = 0 ] || { cat "$out/fence.out"; fail "self-fence arithmetic (rc $E2E_RC)"; }
  echo "PASS self-fence-arithmetic+names"

  # 5. TLS material: modes, SAN, chain, and the keys join the redaction list.
  child=$out/tls.sh
  cat >"$child" <<'CHILD'
set -euo pipefail; set -E
E2E_P2B_LIB=1 source "$1"
mkdir -p "$2"; d=$2/tls; list=$2/redact.list; : >"$list"
e2e2b_tls_make "$d" node-link.e2e.invalid "$list"
[ "$(stat -c %a "$d")" = 700 ] || { echo "dir mode $(stat -c %a "$d")"; exit 3; }
for k in ca.key server.key; do [ "$(stat -c %a "$d/$k")" = 600 ] || { echo "$k mode $(stat -c %a "$d/$k")"; exit 4; }; done
san=$(openssl x509 -in "$d/server.pem" -noout -ext subjectAltName)
grep -q 'DNS:node-link.e2e.invalid' <<<"$san" && grep -q 'IP Address:127.0.0.1' <<<"$san" || { echo "SAN: $san"; exit 5; }
echo "$san" | tail -1 | sed 's/^ */SAN: /'
openssl verify -CAfile "$d/ca.pem" "$d/server.pem" >/dev/null || exit 6
openssl x509 -in "$d/ca.pem" -noout -ext basicConstraints | grep -q 'CA:TRUE' || exit 7
[ ! -e "$d/server.csr" ] || exit 8
n=$(grep -c . "$list"); [ "$n" -ge 4 ] || { echo "redaction list has $n key lines"; exit 9; }
grep -v -e '^-----' "$d/server.key" | while read -r l; do grep -qxF -- "$l" "$list" || exit 10; done
CHILD
  e2e_run_rc "$out/tls.out" bash "$child" "$self" "$out/tlsdir"
  [ "$E2E_RC" = 0 ] || { cat "$out/tls.out"; fail "TLS material (rc $E2E_RC)"; }
  rm -rf "$out/tlsdir"   # throwaway keys: never kept
  sed 's/^/  /' "$out/tls.out"
  echo "PASS tls-material"

  # 6. The cut proxy: built, started, cut (open connections stay open and
  #    silent, a new one is held), restored (held bytes flow), stopped with
  #    exit 0 and nothing left; tested against a loopback echo server.
  mkdir -p "$out/cut"
  go build -C "$repo_root" -o "$out/cut/cutproxy" ./deploy/dev/cutproxy >"$out/cut/build.log" 2>&1 || { cat "$out/cut/build.log"; fail "cut proxy build"; }
  child=$out/cut.sh
  cat >"$child" <<'CHILD'
set -euo pipefail; set -E
E2E_P2B_LIB=1 source "$1"
# A short work directory: unix socket paths stay under 108 bytes.
keep=$2
work=$(mktemp -d "${TMPDIR:-/tmp}/e2e2b-cut.XXXXXX"); mkdir -p "$work/logs"; cut_bin=$keep/cutproxy
echo_pid=""
cleanup() {
  [ -z "$echo_pid" ] || kill -KILL -- "-$echo_pid" 2>/dev/null || true
  [ -z "$cut_pid" ] || kill -KILL -- "-$cut_pid" 2>/dev/null || true
  cp -r "$work/logs" "$keep/" 2>/dev/null || true
  rm -rf -- "$work"
}
trap cleanup EXIT
setsid python3 -I -c '
import socket, sys, threading
s = socket.socket(); s.bind(("127.0.0.1", 0)); s.listen(8)
open(sys.argv[1] + ".tmp", "w").write(str(s.getsockname()[1])); __import__("os").rename(sys.argv[1] + ".tmp", sys.argv[1])
def serve(c):
    while True:
        b = c.recv(4096)
        if not b: c.close(); return
        c.sendall(b)
while True:
    c, _ = s.accept(); threading.Thread(target=serve, args=(c,), daemon=True).start()
' "$work/echo.port" >"$work/logs/echo.log" 2>&1 &
echo_pid=$!
for _ in $(seq 50); do [ -s "$work/echo.port" ] && break; sleep 0.1; done
e2e2b_cut_start "127.0.0.1:$(cat "$work/echo.port")"
[ "$cut_state" = open ] && [[ $cut_addr == 127.0.0.1:* ]] || { echo "start: state $cut_state addr $cut_addr"; exit 3; }
[ "$(stat -c %a "$cut_sock")" = 600 ] || exit 4
cat >"$work/ctl.sh" <<EOF
set -euo pipefail
E2E_P2B_LIB=1 source "$1"
cut_sock=$cut_sock
"\$1"
EOF
timeout 60 python3 -I - "$cut_addr" "$work/ctl.sh" <<'PY'
import json, socket, subprocess, sys
host, port = sys.argv[1].rsplit(":", 1)
ctl = sys.argv[2]
def conn():
    c = socket.create_connection((host, int(port)), timeout=5); return c
def expect(c, want, t=3):
    c.settimeout(t); got = b""
    while len(got) < len(want):
        b = c.recv(4096)
        if not b: raise SystemExit("EOF while expecting %r" % want)
        got += b
    if got != want: raise SystemExit("got %r want %r" % (got, want))
def silent(c, t):
    c.settimeout(t)
    try:
        b = c.recv(4096)
    except socket.timeout:
        return
    raise SystemExit("data or EOF during the cut: %r" % b)
def run(fn):
    out = subprocess.run(["bash", ctl, fn], capture_output=True, text=True, timeout=20)
    if out.returncode != 0: raise SystemExit("%s failed: %s %s" % (fn, out.stdout, out.stderr))
    return out.stdout
c1 = conn(); c1.sendall(b"one"); expect(c1, b"one")
run("e2e2b_cut")
st = json.loads(run("e2e2b_cut_status"))
assert st["state"] == "cut" and st["cuts"] == 1, st
c1.sendall(b"two"); silent(c1, 1.5)
c2 = conn(); c2.sendall(b"held"); silent(c2, 1.0)
st = json.loads(run("e2e2b_cut_status"))
assert st["active"] == 2 and st["accepted"] == 2, st
run("e2e2b_restore")
expect(c1, b"two"); expect(c2, b"held")
c1.sendall(b"three"); expect(c1, b"three")
st = json.loads(run("e2e2b_cut_status"))
assert st["state"] == "open" and st["cuts"] == 1, st
c1.close(); c2.close()
print("cut proxy: open -> cut (silent, held) -> restored (held bytes delivered)")
PY
e2e2b_cut_stop || { echo "stop failed"; exit 5; }
[ -z "$cut_pid" ] || exit 6
pgrep -f -- "^$cut_bin " >/dev/null && { echo "cut proxy left running"; exit 7; }
[ ! -e "$cut_sock" ] || { echo "control socket left behind"; exit 8; }
grep -q 'link state' "$work/logs/cutproxy.log" || exit 9
grep -q -e one -e held "$work/logs/cutproxy.log" && { echo "forwarded bytes in the proxy log"; exit 10; }
kill -KILL -- "-$echo_pid" 2>/dev/null; wait "$echo_pid" 2>/dev/null || true; echo_pid=""
echo "stopped: exit 0, no process, no socket"
CHILD
  e2e_run_rc "$out/cut.out" timeout 90 bash "$child" "$self" "$out/cut"
  [ "$E2E_RC" = 0 ] || { cat "$out/cut.out"; tail -5 "$out/cut/logs/cutproxy.log" 2>/dev/null; fail "cut proxy (rc $E2E_RC)"; }
  # The tls+cutproxy stage itself leaves the proxy's address, pid and state
  # in the script's own shell (node b dials cut_addr; teardown stops cut_pid).
  child=$out/cutstage.sh
  cat >"$child" <<'CHILD'
set -euo pipefail; set -E
E2E_P2B_LIB=1 source "$1"
cd "$3"
work=$(mktemp -d "${TMPDIR:-/tmp}/e2e2b-cst.XXXXXX"); mkdir -p "$work/logs" "$work/secrets"; : >"$work/secrets/redact.list"
cleanup() { [ -z "$cut_pid" ] || kill -KILL -- "-$cut_pid" 2>/dev/null || true; rm -rf -- "$work"; }
trap cleanup EXIT
e2e_stage() { stage_name=$1; }
e2e_pass() { echo "stage passed"; }
e2e_fail() { echo "stage failed: $*"; exit 3; }
stage_tls_cut
[ -n "$cut_pid" ] && kill -0 "$cut_pid" 2>/dev/null || { echo "the stage left no cut proxy pid in the script's shell (cut_pid='$cut_pid')"; exit 4; }
[[ $cut_addr == 127.0.0.1:* ]] && [ "$cut_state" = open ] && [ -S "$cut_sock" ] || { echo "the stage left addr '$cut_addr' state '$cut_state' sock '$cut_sock'"; exit 5; }
e2e2b_cut_stop || exit 6
echo "stage: cut proxy $cut_addr known to the script, stopped"
CHILD
  e2e_run_rc "$out/cutstage.out" timeout 90 bash "$child" "$self" "$out/cutstage" "$repo_root"
  [ "$E2E_RC" = 0 ] || { cat "$out/cutstage.out"; fail "tls+cutproxy stage state (rc $E2E_RC)"; }
  pgrep -f -- "^$out/cut/cutproxy " >/dev/null && fail "the cut proxy test leaked a process"
  pgrep -f -- "/e2e2b-cst\.[A-Za-z0-9]+/cutproxy " >/dev/null && fail "the tls+cutproxy stage test leaked a process"
  sed 's/^/  /' "$out/cut.out" "$out/cutstage.out"
  echo "PASS cut-proxy"

  # 6b. Node a's CA reaches the node. The node helper renders the unit with
  #     the role but stages the files itself, so the CA the extra variables
  #     name must land at the path the unit passes (<config>/server-ca.pem),
  #     root's 0644 copy, recorded for teardown. The staging step runs here
  #     without sudo inside a temp tree: the root wrapper is stubbed with an
  #     unprivileged user namespace (unshare -r), since staging makes
  #     read-only directories and then fills them. Where user namespaces are
  #     not allowed the check is skipped (the real node-a stage covers it).
  child=$out/castage.sh
  cat >"$child" <<'CHILD'
set -euo pipefail; set -E
E2E_P2B_LIB=1 source "$1"
source "$2"
t=$3
# Staging makes read-only directories (as root would); clear them with write back.
wipe() { local p; for p; do [ ! -e "$p" ] || chmod -R u+w -- "$p"; done; rm -rf -- "$@"; }
wipe "$t"; mkdir -p "$t/in/img/ubuntu-x"
_e2e_node_root() { shift; unshare -r "$@"; }
printf 'bin' >"$t/in/node"; printf 'tok' >"$t/in/token"; printf 'unit' >"$t/in/unit"
# An image as images/build.sh writes it from v7 on: five files, all in the manifest.
for n in kernel initrd inspector.cpio.zst root.qcow2 packages.json; do
  printf '%s' "$n" >"$t/in/img/ubuntu-x/$n"
  jq -n --arg n "$n" --arg sha "$(printf '%s' "$n" | sha256sum | cut -d' ' -f1)" --argjson size "${#n}" \
    '{($n): {sha256: $sha, size: $size}}'
done | jq -s '{id: "ubuntu-x", artifacts: add}' >"$t/in/manifest.json"
mv "$t/in/manifest.json" "$t/in/img/ubuntu-x/manifest.json"
printf -- '-----BEGIN CERTIFICATE-----\nCA\n-----END CERTIFICATE-----\n' >"$t/in/ca.pem"
jq -n --arg ca "$t/in/ca.pem" '{bbraft_node_server_tls: true, bbraft_node_server_tls_ca_file: $ca}' >"$t/in/vars.json"
_e2e_node_stage_dir=$t/stage _e2e_node_config_dir=$t/config _e2e_node_data_dir=$t/data
_e2e_node_image_root=$t/images _e2e_node_binary_path=$t/stage/bin/bbraft-node _e2e_node_unit_path=$t/unit.service
_e2e_node_rendered_unit=$t/in/unit _e2e_node_input_binary=$t/in/node _e2e_node_input_token=$t/in/token
_e2e_node_input_image=$t/in/img/ubuntu-x
E2E_NODE_EXTRA_VARS_FILE=$t/in/vars.json _e2e_node_stage || { echo "staging failed"; exit 3; }
[ -f "$t/config/server-ca.pem" ] || { echo "the CA was not staged at <config>/server-ca.pem"; exit 4; }
cmp -s "$t/in/ca.pem" "$t/config/server-ca.pem" || exit 5
[ "$(stat -c %a "$t/config/server-ca.pem")" = 644 ] || { echo "CA mode $(stat -c %a "$t/config/server-ca.pem")"; exit 6; }
grep -q "\"path\": \"$t/config/server-ca.pem\"" "$t/stage/state/ownership.ndjson" || { echo "the CA is not in the ownership log"; exit 7; }
cmp -s "$t/in/img/ubuntu-x/inspector.cpio.zst" "$t/images/ubuntu-x/inspector.cpio.zst" || { echo "the image's inspector file was not staged"; exit 12; }
# Without TLS in the extra variables nothing extra is staged.
wipe "$t/stage" "$t/config" "$t/data" "$t/images" "$t/unit.service"
jq -n '{bbraft_node_capacity_vcpus: 2}' >"$t/in/vars.json"
E2E_NODE_EXTRA_VARS_FILE=$t/in/vars.json _e2e_node_stage || { echo "staging without TLS failed"; exit 8; }
[ ! -e "$t/config/server-ca.pem" ] || { echo "a CA was staged without TLS"; exit 9; }
wipe "$t/stage" "$t/config" "$t/data" "$t/images" "$t/unit.service"
unset E2E_NODE_EXTRA_VARS_FILE
_e2e_node_stage || { echo "staging without extra variables failed"; exit 10; }
[ ! -e "$t/config/server-ca.pem" ] || exit 11
wipe "$t"
echo "node a: the CA lands at <config>/server-ca.pem (0644, in the ownership log); nothing without TLS"
CHILD
  if unshare -r true 2>/dev/null; then
    e2e_run_rc "$out/castage.out" timeout 60 bash "$child" "$self" "$e2e2b_here/e2e-p1-node.sh" "$out/castage"
    [ "$E2E_RC" = 0 ] || { cat "$out/castage.out"; fail "node a CA staging (rc $E2E_RC)"; }
    sed 's/^/  /' "$out/castage.out"
    echo "PASS node-a-ca-staging"
  else
    echo "SKIP node-a-ca-staging (no unprivileged user namespace here; the node-a stage covers it)"
  fi

  # 6c. fence-partition: when b's link is cut, b holds only spart and a is
  #     empty. Node loss moves a lost node's sandboxes in id order and a
  #     fits one small sandbox, so a second sandbox left on b (sfence from
  #     fence-short) could take a's slot instead of spart. The stage runs
  #     here against a stub ledger of where each sandbox is, up to the cut.
  child=$out/partition.sh
  cat >"$child" <<'CHILD'
set -euo pipefail; set -E
E2E_P2B_LIB=1 source "$1"
declare -A on=([sc1]=a [sf1]=b)   # what cache-placement and fence-short leave
scache=sc1 sfence=sf1 spart=""
e2e_stage() { :; }
e2e_fail() { echo "stage failed: $*"; exit 3; }
e2e2_node_id() { echo "$1"; }
e2e2_delete() { [ -n "$1" ] && [ -n "${on[$1]+x}" ] || { echo "delete of unknown sandbox '$1'"; exit 4; }; unset "on[$1]"; }
e2e2_create() { echo sp1; }   # runs in $(...): placement is recorded by the wait below
e2e2_wait_ready() { if [ "$1" = sp1 ] && [ "$2" = b ]; then on[sp1]=b; fi; }
e2e2_write() { :; }
e2e2_wait_gen_after() { :; }
e2e2b_wait_fresh() { :; }
e2e2b_cut() {
  local id on_a="" on_b=""
  for id in "${!on[@]}"; do
    if [ "${on[$id]}" = a ]; then on_a+=" $id"; else on_b+=" $id"; fi
  done
  [ -z "$on_a" ] || { echo "node a is not empty at the cut:$on_a"; exit 5; }
  [ "$on_b" = " sp1" ] || { echo "node b holds$on_b at the cut, want only spart (sp1): another sandbox can take a's one slot"; exit 6; }
  echo "at the cut: a empty, b holds only spart"
  exit 0
}
stage_fence_partition
echo "the stage never cut the link"; exit 7
CHILD
  e2e_run_rc "$out/partition.out" timeout 30 bash "$child" "$self"
  [ "$E2E_RC" = 0 ] || { cat "$out/partition.out"; fail "fence-partition placement (rc $E2E_RC)"; }
  sed 's/^/  /' "$out/partition.out"
  echo "PASS fence-partition-placement"

  # 7. The runner: a failing stage still runs the whole teardown (link
  #    restored first, p2 teardown, cut proxy stopped, TLS dir removed),
  #    the diagnostics collector runs before it, E2E PASS only after a
  #    clean flow, and no CA key, server key or API key reaches the output.
  child=$out/flow.sh
  cat >"$child" <<'CHILD'
set -euo pipefail; set -E
E2E_P2B_LIB=1 source "$1"
d=$2; MODE=$3; CALLS=$d/calls; export CALLS; : >"$CALLS"
work=$d/work; mkdir -p "$work/logs" "$work/secrets" "$work/n-b"
helpers=$d/helpers
api_key=bmb_0123456789abcdef0123456789abcdef
printf '%s\n' "$api_key" >"$work/secrets/redact.list"
tls_dir=$work/tls
e2e2b_tls_make "$tls_dir" node-link.e2e.invalid "$work/secrets/redact.list"
export E2E_REDACT_FILE=$work/secrets/redact.list
E2E_ERRLOG=$work/logs/err.log; : >"$E2E_ERRLOG"
# The key bodies, kept beside the run (the teardown removes the TLS dir) so
# the parent can prove none reached the output.
(umask 077; grep -h -v -e '^-----' "$tls_dir/server.key" "$tls_dir/ca.key" >"$d/key-lines")
# Logs that hold every secret: the dump must redact them.
{ echo '{"level":"INFO","msg":"boot"}'; cat "$tls_dir/server.key" "$tls_dir/ca.key"; echo "Authorization: Bearer $api_key key=$api_key"; } >"$work/logs/server.log"
cp "$work/logs/server.log" "$work/n-b/node.log"
cp "$work/logs/server.log" "$work/logs/cutproxy.log"
nodeb_started=1; node_started=1; garage_pid=4242424; s3_root=/etc/bbraft-e2e-s3-fake
nodeb_pid=""; cut_pid=4343434; cut_state=cut
e2e_node_stop() { echo node-stop >>"$CALLS"; }
e2e_node_leak_proof() { echo leak-proof >>"$CALLS"; }
e2e2_nodeb_stop() { echo nodeb-stop >>"$CALLS"; nodeb_started=0; }
e2e2_garage_stop() { echo garage-stop >>"$CALLS"; garage_pid=""; }
e2e2_s3_unstage() { echo s3-unstage >>"$CALLS"; s3_root=""; }
e2e_leak_scan() { echo leak-scan >>"$CALLS"; }
e2e2b_cut_set() { echo "cut-$1" >>"$CALLS"; cut_state=$2; }
e2e2b_cut_status() { echo '{"state":"cut","active":1}'; }
e2e2b_cut_stop() { echo cut-stop >>"$CALLS"; cut_pid=""; }
e2e2_diag_collect() { echo diag-collect >>"$CALLS"; e2e2b_tls_seen=$(cat "$tls_dir/server.key"); echo "diag view: $e2e2b_tls_seen" | e2e_redact; }
trap e2e_cleanup EXIT
stage_a() { e2e_stage first; echo "stage a ran" >>"$CALLS"; e2e_pass; }
stage_b() {
  e2e_stage second
  if [ "$MODE" = fail ]; then e2e_fail "boom with $api_key inside"; fi
  e2e_pass
}
stage_c() { e2e_stage third; echo "stage c ran" >>"$CALLS"; e2e_pass; }
E2E2_STAGES=(stage_a stage_b stage_c)
e2e2_run_stages
e2e_pass_pending=1
CHILD
  mkdir -p "$out/flow-fail" "$out/flow-ok"
  E2E2_DIAG_ON_FAIL=1 e2e_run_rc "$out/flow-fail.out" bash "$child" "$self" "$out/flow-fail" fail
  [ "$E2E_RC" = 1 ] || { cat "$out/flow-fail.out"; fail "failing stage exit $E2E_RC, want 1"; }
  grep -q 'FAIL second' "$out/flow-fail.out" || fail "no FAIL line for the failing stage"
  grep -q 'E2E PASS' "$out/flow-fail.out" && fail "E2E PASS printed after a failure"
  grep -q 'stage c ran' "$out/flow-fail/calls" && fail "a stage ran after the failing one"
  local call ln_prev ln
  ln_prev=0
  for call in diag-collect cut-restore nodeb-stop node-stop garage-stop s3-unstage cut-stop; do
    ln=$(grep -n "^$call\$" "$out/flow-fail/calls" | head -1 | cut -d: -f1 || true)
    [ -n "$ln" ] || fail "the failing flow did not call $call"
    [ "$ln" -gt "$ln_prev" ] || fail "$call is out of order (diag, link restore, node b, node a, Garage, S3 files, cut proxy)"
    ln_prev=$ln
  done
  [ ! -e "$out/flow-fail/work/tls" ] || fail "the TLS directory survived a failing run's teardown"
  grep -q 'work dir kept for post-mortem' "$out/flow-fail.out" || fail "the failing run did not keep its work dir"
  echo "PASS teardown-on-failing-stage (diag first, link restored, cut proxy and TLS dir after the p2 teardown)"
  # Redaction: neither key nor the API key appears in the output, though the
  # logs the dump tails carry all three.
  local keyline
  [ -s "$out/flow-fail/calls" ] || fail "no calls"
  grep -q 'REDACTED' "$out/flow-fail.out" || fail "the dump redacted nothing"
  grep -q 'bmb_0123456789abcdef' "$out/flow-fail.out" && fail "the API key reached the output"
  # The keys were removed with the TLS dir: compare against their saved bodies.
  [ -s "$out/flow-fail/key-lines" ] || fail "no saved key lines (test is vacuous)"
  while read -r keyline; do
    [ -n "$keyline" ] || continue
    grep -qF -- "$keyline" "$out/flow-fail.out" && fail "TLS key material reached the output"
  done <"$out/flow-fail/key-lines"
  rm -f "$out/flow-fail/key-lines" "$out/flow-ok/key-lines"
  grep -q 'BEGIN PRIVATE KEY' "$out/flow-fail.out" || fail "the dump did not include the planted key log (test is vacuous)"
  echo "PASS redaction (CA key, server key, API key)"
  E2E2_DIAG_ON_FAIL='' e2e_run_rc "$out/flow-ok.out" bash "$child" "$self" "$out/flow-ok" ok
  [ "$E2E_RC" = 0 ] || { cat "$out/flow-ok.out"; fail "passing flow exit $E2E_RC, want 0"; }
  grep -q 'E2E PASS' "$out/flow-ok.out" || fail "no E2E PASS after a passing flow"
  grep -q '^diag-collect$' "$out/flow-ok/calls" && fail "the collector ran on a passing flow"
  for call in cut-restore nodeb-stop node-stop garage-stop s3-unstage cut-stop; do
    grep -q "^$call\$" "$out/flow-ok/calls" || fail "teardown of a passing flow did not call $call"
  done
  [ ! -e "$out/flow-ok/work/tls" ] || fail "the TLS directory survived a passing run"
  echo "PASS pass-only-after-teardown"

  # 8. Log parsers: the node's fence line, the server's fence warnings and
  #    prefetch lines, the GET shapes of a restore.
  child=$out/parse.sh
  cat >"$child" <<'CHILD'
set -euo pipefail; set -E
E2E_P2B_LIB=1 source "$1"
L=$'time=2026-11-22T10:00:00.000Z level=INFO msg="vm ready" sandbox_id=bx_one\n'
L+=$'time=2026-11-22T10:00:01.000Z level=WARN msg="self-fence stopped VM" sandbox_id=bx_one fenced_at_unix_ms=1795000001000 silent_seconds=11\n'
L+=$'time=2026-11-22T10:00:01.000Z level=WARN msg="self-fence stopped VM" sandbox_id=bx_two fenced_at_unix_ms=1795000002000 silent_seconds=11\n'
L+=$'time=2026-11-22T10:00:01.000Z level=WARN msg="self-fence stopped VM" sandbox_id=bx_three silent_seconds=11\n'
L+=$'time=2026-11-22T10:00:01.000Z level=INFO msg="self-fence stopped VM" sandbox_id=bx_four fenced_at_unix_ms=1795000004000\n'
L+=$'time=2026-11-22T10:00:01.000Z level=WARN msg="self-fence stopped VM" sandbox_id=bx_onex fenced_at_unix_ms=1795000009000 silent_seconds=11\n'
[ "$(printf '%s' "$L" | e2e2b_fenced_at bx_one)" = 1795000001000 ] || { echo "one match"; exit 3; }
[ "$(printf '%s' "$L" | e2e2b_fenced_at bx_two)" = 1795000002000 ] || { echo "second sandbox"; exit 4; }
if printf '%s' "$L" | e2e2b_fenced_at bx_none >/dev/null; then echo "wrong sandbox matched"; exit 5; fi
if printf '%s' "$L" | e2e2b_fenced_at bx_three >/dev/null; then echo "a line without fenced_at_unix_ms matched"; exit 6; fi
if printf '%s' "$L" | e2e2b_fenced_at bx_four >/dev/null; then echo "an INFO line matched"; exit 7; fi
if printf '%s' 'level=WARN msg="vm stopped" sandbox_id=bx_one fenced_at_unix_ms=1' | e2e2b_fenced_at bx_one >/dev/null; then echo "another message matched"; exit 8; fi
q=$(printf '%s\n' 'time=x level=WARN msg="self-fence stopped VM" sandbox_id="bx_q" fenced_at_unix_ms=42 silent_seconds=10' | e2e2b_fenced_at bx_q) && [ "$q" = 42 ] || { echo "quoted id"; exit 9; }
S='{"time":"t","level":"WARN","msg":"node has no self-fence: a node cut off from the server keeps running copies that node loss moves elsewhere","node":"e2e-node-a","self_fence_seconds":0,"grace":90000000000,"limit":44}
not json at all
{"time":"t","level":"INFO","msg":"restore prefetch","sandbox":"bx_big","entries":0}
{"time":"t","level":"INFO","msg":"restore prefetch","sandbox":"bx_big","entries":512}
{"time":"t","level":"INFO","msg":"restore prefetch","sandbox":"bx_other","entries":9999}
{"time":"t","level":"WARN","msg":"self-fence fires after node loss may move its sandboxes","node":"e2e-node-c","self_fence_seconds":30}
{"time":"t","level":"WARN","msg":"unrelated","node":"e2e-node-b"}'
[ "$(e2e2b_fence_warn_count e2e-node-a <<<"$S")" = 1 ] || exit 10
[ "$(e2e2b_fence_warn_count e2e-node-b <<<"$S")" = 0 ] || exit 11
[ "$(e2e2b_fence_warn_count e2e-node-c <<<"$S")" = 1 ] || exit 12
[ "$(e2e2b_prefetch_max bx_big <<<"$S")" = 512 ] || exit 13
[ "$(e2e2b_prefetch_max bx_none <<<"$S")" = 0 ] || exit 14
f=$2/log; printf 'a\nb\n' >"$f"; m=$(e2e2b_log_mark "$f"); printf 'c\n' >>"$f"
[ "$(e2e2b_log_since "$f" "$m")" = c ] && [ "$(e2e2b_log_mark "$2/none")" = 0 ] || exit 15
h='{"ok":true,"type":"sandbox","sandbox":{"id":"bx_big","hydrated":false,"hydratedAt":null,"hydration":{"phase":"hydrating","entriesDone":41,"entriesTotal":512,"percent":8}}}'
jq -e "$E2E2B_JQ_HYDRATING" <<<"$h" >/dev/null || exit 16
jq -e "$E2E2B_JQ_HYDRATED" <<<"$h" >/dev/null && exit 17
jq -e "$E2E2B_JQ_HYDRATING" <<<'{"sandbox":{"hydrated":false,"hydratedAt":null,"hydration":null}}' >/dev/null && exit 18
done_='{"sandbox":{"hydrated":true,"hydratedAt":"2026-11-22T10:00:00Z","hydration":null}}'
jq -e "$E2E2B_JQ_HYDRATED" <<<"$done_" >/dev/null || exit 19
jq -e "$E2E2B_JQ_HYDRATING" <<<"$done_" >/dev/null && exit 20
# The guest checksum: the CLI's stdout is a file, so it prints the JSON
# envelope (internal/cli/app.go: JSON when stdout is not a TTY), and the
# 2 GiB read (lazily, while hydrating) needs more than the 30 s default.
work=$2/w; mkdir -p "$work/logs"; B=bbraft-stub
hex=$(printf 'a%.0s' {1..64})
e2e_ok() {
  printf '%s\n' "$*" >"$work/logs/args"
  printf '{"ok":true,"type":"command.finished","success":true,"exitCode":0,"stdout":"%s  /home/user/e2e-big.bin\\n","stderr":"","timedOut":false}\n' "$hex" >"$work/logs/last.out"
}
got=$(e2e2b_sha bx_big)
[ "$got" = "$hex" ] || { echo "e2e2b_sha read '$got' from the CLI's JSON envelope, want the 64-hex sum"; exit 21; }
grep -q -- "--timeout $E2E2B_EXEC_TIMEOUT" "$work/logs/args" || { echo "e2e2b_sha runs exec without --timeout $E2E2B_EXEC_TIMEOUT: $(cat "$work/logs/args")"; exit 22; }
echo "fence line: one match, wrong sandbox, missing field, INFO and other messages refused; warnings, prefetch, GET shapes; guest checksum from the CLI's JSON"
CHILD
  mkdir -p "$out/parse"
  e2e_run_rc "$out/parse.out" bash "$child" "$self" "$out/parse"
  [ "$E2E_RC" = 0 ] || { cat "$out/parse.out"; fail "log parsers (rc $E2E_RC)"; }
  sed 's/^/  /' "$out/parse.out"
  echo "PASS parsers"

  # 9. Node b sized for count-20 on a large VM (8 vCPU, 16 GiB, 97 GiB free
  #    on one filesystem) within this script's ceilings.
  child=$out/capacity.sh
  cat >"$child" <<'CHILD'
set -euo pipefail; set -E
E2E_P2B_LIB=1 source "$1"
plan=$(e2e2_capacity_plan 8 16008 97 97 1) || { echo "large VM refused: $plan"; exit 3; }
e2e2_capacity_plan 8 16008 97 97 1 >/dev/null
[ "$E2E2_B_VCPUS" -ge $((E2E2B_COUNT * E2E2_SMALL_VCPUS)) ] && [ "$E2E2_B_MEMORY_MIB" -ge $((E2E2B_COUNT * E2E2_SMALL_MEMORY_MIB)) ] || exit 4
echo "$plan" | sed -n 's/^node b offers/node b offers/p'
CHILD
  e2e_run_rc "$out/capacity.out" bash "$child" "$self"
  [ "$E2E_RC" = 0 ] || { cat "$out/capacity.out"; fail "count-20 capacity (rc $E2E_RC)"; }
  sed 's/^/  /' "$out/capacity.out"
  echo "PASS count-20-capacity"
  echo "SELFTEST OK"
}

# shellcheck disable=SC2317 # exit only runs when executed, not sourced
if [ "${E2E_P2B_LIB:-}" = 1 ]; then return 0 2>/dev/null || exit 0; fi
if [ "${E2E_SELFTEST:-}" = 1 ]; then e2e2b_selftest; exit 0; fi

# ===========================================================================
# Main run.
# ===========================================================================
e2e2_run_stages

# All stages passed. The summary and E2E PASS itself are printed by the EXIT
# trap, only after the teardown verifies clean.
printf '\nall stages passed; tearing down for the final leak proof\n'
e2e_pass_pending=1
