#!/usr/bin/env bash
# Phase 4 end-to-end, the exit part: the output of every command reads back
# byte for byte while it runs and after it ended, after the stop, after the
# node process or the log collector or the API was killed, and on another node,
# against real VMs. Milestone 1 of Phase 4 passes when this script does.
#
# Run it from the repository root, only on a THROWAWAY KVM host, like
# e2e-p3.sh, whose stages, runner, teardown and secret scan it reuses:
#
#   BBRAFT_TEST_DATABASE_URL=postgres://... bash deploy/dev/e2e-p4.sh
#
# Needs what e2e-p3.sh needs, a node whose journal keeps command output (the
# command_output feature: a node without it fails the preparation with a clear
# message), a server with the logs role and the POST /api/bbraft/snapshots/
# {snapshotId}/fork route. About 60 GiB are promised to guests and at least
# 30 GiB must be really free under /var/lib.
#
# The server runs as six processes, one per role: api, lifecycle, nodehub, edge,
# webhooks and logs. Stages, each ending in one PASS or FAIL line:
#
#   set-up (a failure stops the run):
#     preflight build image helpers+baseline services tokens node p4-prepare
#   features (a failure is counted and the run goes on):
#     p4-output-running p4-output-stopped p4-output-node-down
#     p4-output-other-node p4-output-no-store p4-output-cap p4-output-crash
#     p4-output-qemu-killed p4-output-guest-log p4-fork-older
#     env-start env-held env-noenv env-share env-root-environ env-old-node
#     env-restart monitor copy-process-ids (deploy/dev/e2e-p4-env.sh)
#     env-secret-scan env-old-guest clone setup env-upgrade (deploy/dev/e2e-p4-start.sh)
#     delete-proof delete-offline monitoring-off zdr telemetry (deploy/dev/e2e-p4-data.sh)
#     sink (deploy/dev/e2e-p4-sink.sh; needs BBRAFT_TEST_PARKANA=<a parkana 1.2.2 binary>)
#     validate-api-v1-live secret-scan
#   delete-all+leaks
#
# What each stage compares is printed by the stage: bytes, SHA-256 and commands.
# The expected size and SHA-256 of every output come from the host copy of
# deploy/dev/outputgen (run with -dry), never from what the guest says. The
# output of a command is read with GET .../command-history/{id}/logs in base64
# pages (deploy/dev/e2e-p4-reader.sh): pages of 1, 4095 and 1 MiB, joined by
# offset, failing on a hole, an overlap or a gap that was not declared.
#
# The logs role runs with -logs.hourly-budget-mib -1 (no hourly limit): the
# outputs here are larger than the default budget and the budget itself is
# proven by the collector's tests, not by this script. Every stage header says
# so.
#
# The exit status is the number of FAIL lines (0 means E2E PASS, printed only
# after a teardown without leaks). Environment: E2E_OUT (default
# ~/.cache/bamboo-raft/p4), E2E_REUSE_IMAGE=1, E2E_BREAK=<stage>,
# E2E_ONLY=<stage>,<stage> (only these features; the set-up, the secret scan and
# the teardown always run) and E2E_OLD_NODE=<path of a bbraft-node without the
# environment feature>, which env-old-node needs, and E2E_OLD_IMAGE=<directory of
# a guest image built before Phase 4>, which env-old-guest needs.
# deploy/dev/e2e-old-prep.sh builds both from a git archive of an older commit
# (.x1-old/ccd8a53.tar, never committed) and runs its arguments with them set:
#
#   bash deploy/dev/e2e-old-prep.sh bash deploy/dev/e2e-p4.sh
#
# Rules kept here: idle stand-ins only (the commands are outputgen runs at a
# rate, never yes or /dev/zero); every wait has a time limit and a message that
# says what it waited for; a stage that could not run is a FAIL, never a skip;
# a process is killed by the id this script recorded, after checking that it is
# the one it started; no key, token or secret reaches argv, the log or the
# output (curl reads them from 0600 files), and the secret scan covers the logs
# role's log like every other.#
# Stage bounds, seconds (e2e-p4.sh, set-up included). Worst case, every wait at its limit; a run takes a fraction.
# Derived by reading each stage: the sum of the time limits written in its code (polls, wait_ready,
# timeout, max-time, sleep, wait_for), 300 s for each create/start/stop/snapshot/run/delete without
# a limit of its own and 60 s for any other CLI call; helpers a stage uses are counted where they sit in
# the file; limits kept in variables were read from their definition and added by hand (see below);
# a stage with less than 120 s is raised to 120; each bound is rounded up to 60. A step with no limit
# in the code (builds, the image, the dogfood check) gets an allowance, marked *.
# The old image and node stages (env-old-guest, env-old-node) are counted with the rest; their prep
# (deploy/dev/e2e-old-prep.sh, about 10 minutes, once) is outside: add 1200 when it runs first.
#   preflight 120*, build 900*, image 1800*, helpers 300*, services 300, p4-tokens 120, node 420, p4-prepare 120
#   p4-output-running 300, p4-output-stopped 1560, p4-output-node-down 480, p4-output-other-node 1800
#   p4-output-no-store 840, p4-output-cap 420, p4-output-crash 300, p4-output-qemu-killed 360
#   p4-output-guest-log 480, p4-fork-older 3060, p4-env-start 1440, p4-env-held 840, p4-env-noenv 900
#   p4-env-share 120, p4-env-root-environ 1800, p4-env-old-node 1440, p4-env-restart 600, p4-monitor 840
#   p4-copy-process-ids 900, p4-env-secret-scan 2820, p4-env-old-guest 900, p4-clone 300, p4-setup 840
#   p4-env-upgrade 780, p4-delete-proof 3120, p4-delete-offline 660, p4-monitoring-off 1860, p4-zdr 1080
#   p4-telemetry 2460, p4-sink 1560, stage-validate-live 300*, p4-secret-scan 120, delete-all+leaks 420
#   total of the stages above: 39780 s

set -euo pipefail
set -E

E2E_OUT=${E2E_OUT:-$HOME/.cache/bamboo-raft/p4}
export E2E_OUT
e2e4_here=$(dirname -- "${BASH_SOURCE[0]}")
# shellcheck source=deploy/dev/e2e-p3.sh
E2E_P3_LIB=1 source "$e2e4_here/e2e-p3.sh"
# shellcheck source=deploy/dev/e2e-p4-reader.sh
source "$e2e4_here/e2e-p4-reader.sh"

# ---------------------------------------------------------------------------
# Constants and state.
# ---------------------------------------------------------------------------
E2E4_GUEST_DIR=/home/user/gen     # bbraft push copies directories only
E2E4_GUEST_GEN=$E2E4_GUEST_DIR/outputgen
E2E4_INST2_API_PORT=7720        # the install without an object store
E2E4_INST2_NODE_PORT=7721
E2E4_INST2_GATEWAY_PORT=7722
E2E4_NODEC_CIDS=2000000-2999999 # node c's vsock CIDs: apart from a's and b's
E2E4_MAX_READS=400              # most requests one verification spends on one stream
E2E4_BUDGET_NOTE="logs role: -logs.hourly-budget-mib -1 (no hourly limit; the budget is proven by the collector's tests, not here)"

E2E3_ROLES=(nodehub api lifecycle edge webhooks logs)
E2E3_SERVER_FLAGS+=(-logs.hourly-budget-mib -telemetry.allow-private-targets -telemetry.ca-file)
E2E4_SETUP_STAGES=(
  stage_p3_preflight stage_p3_build stage_image stage_helpers
  stage_p3_services stage_p4_tokens stage_p3_node stage_p4_prepare
)
E2E4_STAGES=(
  stage_p4_output_running stage_p4_output_stopped stage_p4_output_node_down
  stage_p4_output_other_node stage_p4_output_no_store stage_p4_output_cap
  stage_p4_output_crash stage_p4_output_qemu_killed stage_p4_output_guest_log
  stage_p4_fork_older
)
# shellcheck source=deploy/dev/e2e-p4-env.sh
source "$e2e4_here/e2e-p4-env.sh"
# shellcheck source=deploy/dev/e2e-p4-start.sh
source "$e2e4_here/e2e-p4-start.sh"
# shellcheck source=deploy/dev/e2e-p4-data.sh
source "$e2e4_here/e2e-p4-data.sh"
# shellcheck source=deploy/dev/e2e-p4-sink.sh
source "$e2e4_here/e2e-p4-sink.sh"
E2E4_STAGES+=("${E2E4_ENV_STAGES[@]}" "${E2E4_START_STAGES[@]}" "${E2E4_DATA_STAGES[@]}" "${E2E4_SINK_STAGES[@]}" stage_validate_live stage_p4_secret_scan)
E2E3_SETUP_STAGES=("${E2E4_SETUP_STAGES[@]}")
E2E3_STAGES=("${E2E4_STAGES[@]}")
if [ -n "${E2E_ONLY:-}" ]; then
  e2e4_picked=$(e2e4_pick "$E2E_ONLY") || exit 2
  mapfile -t E2E3_STAGES <<<"$e2e4_picked"
fi

E2E4_GEN=""
E2E4_API=""
E2E4_EXT_API=""    # where /api/bbraft calls go: the recording proxy for the main install (its records are validated against api/bbraft-ext.yaml), else E2E4_API
E2E4_CURLRC=""
E2E4_TMP=""
E2E4_KEY=""
E2E4_CMDID=""
E2E4_SQL=e2e2_sql
zdr_key="" # the third account's key (p4-tokens)

# The logs role's flags join the ones every role gets, and the telemetry
# exporter may reach the run's receiver on loopback, which has the run's CA.
eval "$(declare -f e2e3_server_flags | sed '1s/^e2e3_server_flags/e2e3_server_flags_p3/')"
e2e3_server_flags() {
  e2e3_server_flags_p3
  e2e3_flags+=(-logs.hourly-budget-mib -1 -telemetry.allow-private-targets -telemetry.ca-file "$tls_dir/ca.pem")
}

e2e4_stage() {
  e2e_stage "$1"
  echo "$E2E4_BUDGET_NOTE"
  e2e4_leftovers
}

# e2e4_leftovers deletes the sandboxes a failed stage left behind, so that they
# do not take the next stage's room on the node. Nothing to do while every stage
# passed: each deletes its own.
e2e4_leftovers() {
  local id
  [ "${e2e3_failures:-0}" != 0 ] || return 0
  for id in $(timeout 30 "$B" list --all --json 2>/dev/null | jq -r '.sandboxes[]?.id' 2>/dev/null); do
    if timeout 120 "$B" delete "$id" --yes --wait >/dev/null 2>&1; then
      echo "removed $id, left by a failed stage"
    else
      echo "could not remove $id, left by a failed stage"
    fi
  done
}

# e2e4_deletion_dump FILE: when the output of a failed command names a deletion
# operation (a wait that timed out), prints the whole step list of it, with each
# step's status, wait reason, attempts and evidence, so the failure names the
# step that stays open. Never fails.
e2e4_deletion_dump() {
  local op out=$work/logs/deletion-dump.json
  op=$(grep -o -m1 'bdop_[a-f0-9]\{32\}' "$1" 2>/dev/null) || return 0
  echo "  deletion $op, every step:" >&2
  if timeout 30 "$B" deletion status "$op" --json >"$out" 2>&1; then
    tr -cd '[:print:]\n' <"$out" | e2e_redact | head -c 8000 | sed 's/^/  | /' >&2
  else
    echo "  | bbraft deletion status failed: $(tail -c 300 "$out" | tr -cd '[:print:]' | e2e_redact)" >&2
  fi
  echo >&2
}

# e2e4_holders_format reads the rows of e2e4_holders_query ("|" apart: sandbox id,
# state, node, deleted (t/f), reserved vcpus, memory, disk, deletion id, its
# status, released (held/released), its open steps) and prints one line each.
e2e4_holders_format() {
  awk -F'|' 'NF >= 11 { printf "  %s state=%s node=%s deleted=%s reserved=%s/%s/%s deletion=%s status=%s %s open-steps=%s\n",
    $1, $2, $3, ($4 == "t" ? "yes" : "no"), $5, $6, $7, $8, $9, $10, $11 }'
}
# e2e4_holders_query prints the rows that still hold a reservation, "|" apart.
e2e4_holders_query() {
  e2e_pg_env || return 1
  pg_query "SELECT s.id, s.state, coalesce(s.node_id, '-'), s.deleted_at IS NOT NULL, s.reserved_vcpus, s.reserved_memory_mib, s.reserved_disk_gib,
      coalesce(op.id, 'none'), coalesce(op.status, '-'), CASE WHEN op.released_at IS NULL THEN 'held' ELSE 'released' END,
      coalesce((SELECT string_agg(st.step || ':' || st.status || ':' || coalesce(st.wait, '-'), ',' ORDER BY st.step)
                FROM public.deletion_steps st WHERE st.operation_id = op.id AND st.status <> 'done'), '-')
    FROM public.sandboxes s
    LEFT JOIN LATERAL (SELECT d.id, d.status, d.released_at FROM public.deletion_operations d
                       WHERE d.kind = 'sandbox' AND d.target_id = s.id ORDER BY d.requested_at DESC LIMIT 1) op ON true
    WHERE s.reserved_vcpus > 0 OR s.reserved_memory_mib > 0 OR s.reserved_disk_gib > 0 ORDER BY s.id" -F'|'
}
# e2e2_reservation_proof (e2e-p3.sh) with the rows that hold a reservation named
# when it fails: sandbox, state, node, deletion and the steps still open. A
# deletion that is released has given its reservation back, so a row that
# still holds one with a released deletion is a bug, not a wait.
eval "$(declare -f e2e2_reservation_proof | sed '1s/^e2e2_reservation_proof/e2e4_reservation_proof_p3/')"
e2e2_reservation_proof() {
  local rc=0 rows
  e2e4_reservation_proof_p3 || rc=$?
  if [ "$rc" != 0 ]; then
    echo "rows that hold a reservation (reserved vcpus/memory MiB/disk GiB):"
    if rows=$(e2e4_holders_query 2>&1); then
      e2e4_holders_format <<<"$rows"
      [ -n "$rows" ] || echo "  none: the node's counters are the cause"
    else
      echo "  the query failed: $(printf '%s' "$rows" | tr -cd '[:print:]' | cut -c1-200 | e2e_redact)"
    fi
  fi
  return "$rc"
}

# e2e4_exit_note PID STATE sets E2E4_EXIT_NOTE (a suffix for a line, empty for a
# live process) to how a process ended; no $(...) around it, which would make
# the caller a subshell. It tells the exit status
# only when PID is a child of this shell (wait works then). A
# stage runs in a subshell where node b is not a child: wait would answer 127,
# which says nothing about node b, so that is never printed as a status.
e2e4_exit_note() {
  local pid=$1 st=$2 rc=0
  E2E4_EXIT_NOTE=""
  case $st in
    Z | gone) ;;
    *) return 0 ;;
  esac
  # bash reaps an ended child at once (ps no longer shows it) but keeps its
  # status for wait; wait answers 127 for a pid that is not its child, so a
  # 127 is never printed as an exit status (a child that really exited 127
  # reads as unknown too).
  wait "$pid" 2>/dev/null || rc=$?
  if [ "$rc" != 127 ]; then
    E2E4_EXIT_NOTE=" exit status $rc (it ended by itself)"
    return 0
  fi
  E2E4_EXIT_NOTE=" (it ended by itself; not a child of this shell, exit status unknown)"
}

# e2e4_nodeb_diag prints what tells how node b ended, at the moment a stage
# fails (the stage's own cleanup then stops it, which would look like a crash):
# its process state and exit status, the last 80 lines of its log (stdout and
# stderr go there), the lines of the node hub and the api about it, and the
# kernel's OOM lines. Best effort; never fails.
e2e4_nodeb_diag() {
  local pid st f=${work:-/nonexistent}/n-b/node.log
  [ -s "${work:-/nonexistent}/pids/nodeb" ] || return 0
  pid=$(cat "$work/pids/nodeb")
  [[ $pid =~ ^[0-9]+$ ]] || return 0
  st=$(e2e_proc_state "$pid")
  e2e4_exit_note "$pid" "$st"
  echo "--- node b when the stage failed: pid $pid state $st$E2E4_EXIT_NOTE" >&2
  [ ! -f "$f" ] || { echo "--- node b: last 80 lines of its log" >&2; tail -n 80 "$f" | e2e_redact | cut -c1-400 >&2; }
  for f in server-nodehub server-api; do
    [ -f "$work/logs/$f.log" ] || continue
    echo "--- $f.log: lines about node b" >&2
    grep -F e2e-node-b "$work/logs/$f.log" | tail -n 20 | e2e_redact | cut -c1-400 >&2 || true
  done
  echo "--- kernel: out-of-memory kills" >&2
  e2e_priv timeout 20 journalctl -k --no-pager -n 2000 2>/dev/null | grep -i -E 'out of memory|oom-kill|killed process' | tail -n 10 >&2 || true
}

eval "$(declare -f e2e_fail | sed '1s/^e2e_fail/e2e4_fail_p1/')"
# A failing stage first records how node b stands (once), then fails as before.
e2e_fail() {
  if [ -z "${E2E4_DIAGED:-}" ]; then
    E2E4_DIAGED=1
    e2e4_nodeb_diag || true
  fi
  e2e4_fail_p1 "$@"
}

# e2e_ok as in e2e-p1.sh, and the end of what the failed command printed.
e2e_ok() {
  e2e_run_rc "$work/logs/last.out" "$@"
  [ "$E2E_RC" != 0 ] || return 0
  tail -n 5 "$work/logs/last.out" | tr -cd '[:print:]\n' | e2e_redact | cut -c1-300 | sed 's/^/  | /' >&2
  e2e4_deletion_dump "$work/logs/last.out"
  e2e_fail "exit $E2E_RC, want 0: $(printf '%s ' "$@" | e2e_redact | cut -c1-160)"
}

# ---------------------------------------------------------------------------
# Small helpers.
# ---------------------------------------------------------------------------
e2e4_id_ok() { [[ ${1:-} =~ ^[A-Za-z0-9_-]{1,64}$ ]]; }
e2e4_sql() { "$E2E4_SQL" "$@"; }

# e2e4_use KEY API [CURLRC] points the API calls and the reader at one install.
e2e4_use() {
  E2E4_KEY=$1
  E2E4_API=$2
  E2E4_EXT_API=$2
  [ "$2" != "http://127.0.0.1:$E2E3_API_PORT" ] || E2E4_EXT_API=${BBRAFT_API_URL:-$2}
  E2E4_CURLRC=${3:-$work/secrets/p4.curlrc}
  (umask 077; printf 'header = "Authorization: Bearer %s"\n' "$E2E4_KEY" >"$E2E4_CURLRC")
}

# e2e4_api NAME METHOD PATH [BODYFILE] prints the status; the answer stays in
# $work/secrets/NAME.body. Slow answers (a sync command) get 700 s.
e2e4_api() {
  local name=$1 method=$2 path=$3 body=${4:-}
  local -a cfg=("request = \"$method\"" 'max-time = 700')
  if [ -n "$body" ]; then
    cfg+=('header = "Content-Type: application/json"' "data-binary = \"@$body\"")
  fi
  e2e3_curl "$name" "$E2E4_API/api/v1$path" "header = \"Authorization: Bearer $E2E4_KEY\"" "${cfg[@]}"
}

# e2e4_want STREAM OUTSEL SPEC: "SIZE SHA" of what outputgen writes to STREAM.
e2e4_want() { # STREAM OUTSEL SPEC
  local stream=$1 outsel=$2 spec=$3
  case $outsel in
    both | "$stream") ;;
    *) printf '0 e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\n'; return 0 ;;
  esac
  # SPEC is flags, split on purpose.
  # shellcheck disable=SC2086
  "$E2E4_GEN" $spec -out "$stream" -dry -sha-out "$E2E4_TMP/want.sha" || return 1
  awk '{ print $3, $2 }' "$E2E4_TMP/want.sha"
}

# The checks the reader runs on a joined output.
E2E4_CHECK_SPEC=""
E2E4_CHECK_STREAM=""
e2e4_check_full() {
  # shellcheck disable=SC2086
  "$E2E4_GEN" $E2E4_CHECK_SPEC -out "$E2E4_CHECK_STREAM" -check "$1"
}
e2e4_check_prefix() {
  # shellcheck disable=SC2086
  "$E2E4_GEN" $E2E4_CHECK_SPEC -out "$E2E4_CHECK_STREAM" -check "$1" -prefix
}

e2e4_bg_kill() {
  local f pid
  for f in "${work:-/nonexistent}"/p4/bg.*.pid; do
    [ -f "$f" ] || continue
    pid=$(cat "$f")
    # The pid file names a curl this script started.
    if [ "$(cat "/proc/$pid/comm" 2>/dev/null)" = curl ]; then kill "$pid" 2>/dev/null || true; fi
    rm -f "$f"
  done
}

# e2e4_new_sandbox NAME prints the id of a new sandbox that has outputgen.
e2e4_new_sandbox() {
  local id
  id=$(e2e2_create "$1")
  e2e2_wait_ready "$id" "" 240
  e2e_ok "$B" push "$id" "$work/gen" --to "$E2E4_GUEST_DIR"
  e2e_ok "$B" exec "$id" -- chmod +x "$E2E4_GUEST_GEN"
  e2e_ok "$B" exec "$id" -- "$E2E4_GUEST_GEN" -n 3 -out stdout
  printf '%s\n' "$id"
}

# ---------------------------------------------------------------------------
# Running a command and writing down what it must read back as.
# The manifest has one line per command, tab separated:
#   sandbox label mode commandId outsel spec exit gapOut gapErr
# where gapOut and gapErr are "-" or START-END, and spec is outputgen's flags
# without -out and -exit.
# ---------------------------------------------------------------------------
e2e4_manifest_add() { # SBX LABEL MODE ID OUTSEL SPEC EXIT [GAPOUT GAPERR]
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" "$6" "$7" "${8:--}" "${9:--}" \
    >>"$work/p4/manifest.tsv"
}

# e2e4_body_for COMMAND MODE prints the file of a command request.
e2e4_body_for() {
  local f=$work/p4/body.$$.$RANDOM
  case $2 in
    stream) jq -n --arg c "$1" '{command: $c, stream: true, timeoutSeconds: 600}' >"$f" ;;
    detached) jq -n --arg c "$1" '{command: $c, detached: true}' >"$f" ;;
    *) jq -n --arg c "$1" '{command: $c, timeoutSeconds: 600}' >"$f" ;;
  esac
  printf '%s\n' "$f"
}

# e2e4_wait_record SBX ID SECONDS leaves the finished record in
# $work/secrets/p4-record.body and fails when it is still running.
e2e4_wait_record() {
  local i code
  e2e4_id_ok "$2" || e2e_fail "not a command id: '$2'"
  for ((i = 0; i < $3; i++)); do
    code=$(e2e4_api p4-record GET "/sandboxes/$1/command-history/$2")
    if [ "$code" = 200 ] && jq -e '.command.status != "running"' "$work/secrets/p4-record.body" >/dev/null; then return 0; fi
    sleep 1
  done
  e2e_fail "command $2 of $1 is still running or unreadable ${3}s after it should have ended (HTTP $code)"
}

# e2e4_record_has SBX ID WHAT JQFILTER [--arg...]: the record satisfies the filter.
e2e4_record_has() {
  local sbx=$1 id=$2 what=$3 filter=$4
  shift 4
  local code
  code=$(e2e4_api p4-record GET "/sandboxes/$sbx/command-history/$id")
  [ "$code" = 200 ] || e2e_fail "$id: GET command-history: HTTP $code"
  jq -e "$@" "$filter" "$work/secrets/p4-record.body" >/dev/null ||
    e2e_fail "$id: the record does not say $what: $(jq -c '.command | del(.command, .cwd)' "$work/secrets/p4-record.body" 2>/dev/null | cut -c1-400)"
}

# e2e4_run SBX MODE LABEL OUTSEL SPEC EXIT: runs outputgen as a sync, stream or
# detached command, waits until it ended, checks the answer and the record, and
# adds it to the manifest. E2E4_CMDID is its command id.
e2e4_run() {
  local sbx=$1 mode=$2 label=$3 outsel=$4 spec=$5 exit_code=$6
  local cmd body code id="" pid="" i size_o sha_o size_e sha_e
  cmd="$E2E4_GUEST_GEN $spec -out $outsel -exit $exit_code"
  body=$(e2e4_body_for "$cmd" "$mode")
  code=$(e2e4_api "p4-run-$mode" POST "/sandboxes/$sbx/commands" "$body")
  rm -f "$body"
  [ "$code" = 200 ] || e2e_fail "$label ($mode): POST commands: HTTP $code: $(head -c 300 "$work/secrets/p4-run-$mode.body" | e2e_redact)"
  case $mode in
    sync)
      jq -e --argjson x "$exit_code" '.exitCode == $x' "$work/secrets/p4-run-sync.body" >/dev/null ||
        e2e_fail "$label: the sync answer has another exit code than $exit_code"
      id=$(jq -r '.commandId // empty' "$work/secrets/p4-run-sync.body")
      ;;
    stream)
      id=$(head -n 1 "$work/secrets/p4-run-stream.body" | jq -r 'select(.type == "started") | .commandId // empty')
      jq -s -e --argjson x "$exit_code" '[.[] | select(.type == "exit")] | length == 1 and .[0].exitCode == $x' \
        "$work/secrets/p4-run-stream.body" >/dev/null ||
        e2e_fail "$label: the stream has no single exit frame with code $exit_code"
      ;;
    detached)
      id=$(jq -r '.commandId // empty' "$work/secrets/p4-run-detached.body")
      pid=$(jq -r '.processId // empty' "$work/secrets/p4-run-detached.body")
      [[ $pid =~ ^[0-9]+$ ]] || e2e_fail "$label: no processId in the detached answer"
      for ((i = 0; i < 180; i++)); do
        code=$(e2e4_api p4-status GET "/sandboxes/$sbx/commands/$pid?tailBytes=1")
        if [ "$code" = 200 ] && jq -e '.status == "exited"' "$work/secrets/p4-status.body" >/dev/null; then break; fi
        sleep 1
      done
      jq -e --argjson x "$exit_code" '.status == "exited" and .exitCode == $x' "$work/secrets/p4-status.body" >/dev/null ||
        e2e_fail "$label: the detached command did not exit with $exit_code within 180s"
      ;;
  esac
  e2e4_id_ok "$id" || e2e_fail "$label ($mode): no usable commandId ('$id'): the sandbox keeps no history?"
  e2e4_wait_record "$sbx" "$id" 60
  size_o=$(e2e4_want stdout "$outsel" "$spec") || e2e_fail "$label: expected stdout"
  size_e=$(e2e4_want stderr "$outsel" "$spec") || e2e_fail "$label: expected stderr"
  sha_o=${size_o#* } size_o=${size_o% *}
  sha_e=${size_e#* } size_e=${size_e% *}
  : "$sha_o" "$sha_e"
  e2e4_record_has "$sbx" "$id" "mode $mode, exited $exit_code, $size_o/$size_e bytes, not truncated" \
    '.command.mode == $m and .command.status == "exited" and .command.exitCode == $x and .command.stdoutBytes == $o
      and .command.stderrBytes == $e and .command.outputTruncated == false' \
    --arg m "$mode" --argjson x "$exit_code" --argjson o "$size_o" --argjson e "$size_e"
  E2E4_CMDID=$id
  e2e4_manifest_add "$sbx" "$label" "$mode" "$id" "$outsel" "$spec" "$exit_code"
}

# e2e4_matrix SBX PREFIX: the commands every mode runs: no output, one byte, all
# 256 byte values, 5 MiB on each stream with an exit code, and a text without a
# final newline.
e2e4_matrix() {
  local sbx=$1 pfx=$2 mode
  for mode in sync stream detached; do
    e2e4_run "$sbx" "$mode" "$pfx-empty-$mode" both "-n 0" 0
    e2e4_run "$sbx" "$mode" "$pfx-one-$mode" stdout "-n 1 -end none" 0
    e2e4_run "$sbx" "$mode" "$pfx-bytes-$mode" both "-pattern seq -n 256 -write 1,3,255 -end none" 0
    e2e4_run "$sbx" "$mode" "$pfx-big-$mode" both "-n 5242880 -write 1,7,4096,65536,1000003" 7
    e2e4_run "$sbx" "$mode" "$pfx-nonl-$mode" both "-n 100000 -write 997 -end none" 0
  done
}

# e2e4_verify_stream SBX ID STREAM PAGE SIZE SHA SPEC [GAP...]
e2e4_verify_stream() {
  local sbx=$1 id=$2 stream=$3 page=$4 size=$5 sha=$6 spec=$7
  shift 7
  E2E4_CHECK_SPEC=$spec E2E4_CHECK_STREAM=$stream E2E4_CHECK=e2e4_check_full
  e2e4_logs_verify "$sbx" "$id" "$stream" "$page" "$size" "$sha" "$@" || e2e_fail "$(e2e4_why)"
}

# e2e4_verify_all SBX [PAGE...] reads every command of SBX in the manifest, both
# streams, in each page size that needs at most E2E4_MAX_READS requests, and
# fails unless size and SHA-256 are the expected ones. A page of 1 MiB is always
# used. It prints what it compared.
e2e4_verify_all() {
  local sbx=$1 page line stream n=0 reads=0 bytes=0
  local -a pages=("${@:2}")
  local label mode id outsel spec exit_code gapo gape size sha want gap
  [[ " ${pages[*]} " == *" 1048576 "* ]] || pages+=(1048576)
  while IFS=$'\t' read -r _ label mode id outsel spec exit_code gapo gape; do
    : "$exit_code"
    n=$((n + 1))
    for stream in stdout stderr; do
      want=$(e2e4_want "$stream" "$outsel" "$spec") || e2e_fail "$label: expected $stream"
      size=${want% *} sha=${want#* }
      gap=$gapo
      [ "$stream" = stdout ] || gap=$gape
      for page in "${pages[@]}"; do
        if [ $((size / page)) -gt "$E2E4_MAX_READS" ]; then continue; fi
        if [ "$gap" = - ]; then
          e2e4_verify_stream "$sbx" "$id" "$stream" "$page" "$size" "$sha" "$spec"
        else
          e2e4_verify_stream "$sbx" "$id" "$stream" "$page" "$size" "$sha" "$spec" "$gap"
        fi
        reads=$((reads + 1))
        bytes=$((bytes + size))
      done
    done
    : "$mode"
  done < <(awk -F'\t' -v s="$sbx" -v x="${E2E4_LABEL_SUFFIX:-}" \
    '$1 == s && substr($2, length($2) - length(x) + 1) == x' "$work/p4/manifest.tsv")
  [ "$n" -gt 0 ] || e2e_fail "no command of $sbx in the manifest: nothing was compared"
  echo "compared $n commands of $sbx: $reads stream reads (pages ${pages[*]}), $bytes bytes, size and SHA-256 equal to outputgen's"
}

# e2e4_complete SBX SECONDS: every command of SBX is fully collected (the
# record says so), so what is read next comes from the store.
e2e4_complete() {
  local sbx=$1 secs=$2 id i done_n n=0
  while IFS=$'\t' read -r _ _ _ id _; do
    e2e4_id_ok "$id" || e2e_fail "bad command id in the manifest: '$id'"
    done_n=f
    for ((i = 0; i < secs; i++)); do
      done_n=$(e4_collected "$id") || true
      [ "$done_n" = t ] && break
      sleep 1
    done
    [ "$done_n" = t ] || e2e_fail "command $id of $sbx was not collected within ${secs}s (output_complete_at is not set): is the logs role following the node?"
    n=$((n + 1))
  done < <(awk -F'\t' -v s="$sbx" '$1 == s' "$work/p4/manifest.tsv")
  echo "$n commands of $sbx are fully collected (output_complete_at set)"
}
e4_collected() { # ID
  e4_q "SELECT coalesce(output_complete_at IS NOT NULL, false)::text FROM public.command_records WHERE id='$1'" | cut -c1
}
e4_q() { e2e4_sql "$1"; }

# ---------------------------------------------------------------------------
# Slow commands for the stages that cut a command short or look at it running.
# ---------------------------------------------------------------------------
# e2e4_slow_start SBX MODE LABEL SPEC EXIT starts a command that goes on for a
# while and returns at once; E2E4_CMDID is its id.
e2e4_slow_start() {
  local sbx=$1 mode=$2 label=$3 spec=$4 exit_code=$5 body cmd i code tag
  tag=$label.$RANDOM
  cmd="$E2E4_GUEST_GEN $spec -out both -exit $exit_code # $tag"
  body=$(e2e4_body_for "$cmd" "$mode")
  E2E4_CMDID=""
  case $mode in
    detached)
      code=$(e2e4_api "p4-slow-$label" POST "/sandboxes/$sbx/commands" "$body")
      [ "$code" = 200 ] || e2e_fail "$label: start: HTTP $code"
      E2E4_CMDID=$(jq -r '.commandId // empty' "$work/secrets/p4-slow-$label.body")
      ;;
    *)
      (
        umask 077
        {
          printf 'header = "Authorization: Bearer %s"\n' "$E2E4_KEY"
          printf 'header = "Content-Type: application/json"\n'
          printf 'url = "%s/api/v1/sandboxes/%s/commands"\n' "$E2E4_API" "$sbx"
          printf 'data-binary = "@%s"\nrequest = "POST"\nmax-time = 700\nno-buffer\n' "$body"
        } >"$work/secrets/p4-bg-$label.curlrc"
      )
      curl -sS -K "$work/secrets/p4-bg-$label.curlrc" -o "$work/secrets/p4-bg-$label.body" \
        -w '%{http_code}\n' >"$work/secrets/p4-bg-$label.code" 2>>"$work/secrets/curl.err" &
      printf '%s\n' "$!" >"$work/p4/bg.$label.pid"
      if [ "$mode" = stream ]; then
        for ((i = 0; i < 60; i++)); do
          E2E4_CMDID=$(head -n 1 "$work/secrets/p4-bg-$label.body" 2>/dev/null | jq -r 'select(.type == "started") | .commandId // empty' 2>/dev/null) || true
          [ -z "$E2E4_CMDID" ] || break
          sleep 0.5
        done
      else
        # A sync command's answer comes at its end: find it by its text.
        for ((i = 0; i < 60; i++)); do
          code=$(e2e4_api p4-find GET "/sandboxes/$sbx/command-history?mode=sync&limit=5&q=$tag")
          if [ "$code" = 200 ]; then
            E2E4_CMDID=$(jq -r '.commands[0].commandId // empty' "$work/secrets/p4-find.body")
          fi
          [ -z "$E2E4_CMDID" ] || break
          sleep 1
        done
      fi
      ;;
  esac
  rm -f "$body"
  e2e4_id_ok "$E2E4_CMDID" || e2e_fail "$label ($mode): no command id after the start"
}

# e2e4_status SBX ID prints the record's status.
e2e4_status() {
  local code
  code=$(e2e4_api p4-record GET "/sandboxes/$1/command-history/$2")
  [ "$code" = 200 ] || { echo "http-$code"; return 0; }
  jq -r '.command.status' "$work/secrets/p4-record.body"
}

# e2e4_prefix_now SBX ID STREAM SPEC prints "BYTES DONE": what the history holds
# now, which must be a correct prefix of what the command writes.
e2e4_prefix_now() {
  local sbx=$1 id=$2 stream=$3
  E2E4_CHECK_SPEC=$4 E2E4_CHECK_STREAM=$stream E2E4_CHECK=e2e4_check_prefix
  e2e4_logs_prefix "$sbx" "$id" "$stream" 1048576 || e2e_fail "$(e2e4_why)"
  printf '%s %s\n' "$E2E4_GOT" "$E2E4_DONE"
}

# e2e4_prefix_final SBX ID STREAM SPEC MIN: the command is over; the history
# reads to its end (done), is a correct prefix of at least MIN bytes, and has no
# gap in it. Prints the byte count.
e2e4_prefix_final() {
  local sbx=$1 id=$2 stream=$3 file=$E2E4_TMP/final.bin
  E2E4_CHECK_SPEC=$4 E2E4_CHECK_STREAM=$stream E2E4_CHECK=e2e4_check_prefix
  E2E4_UNTIL="done"
  e2e4_read_logs "$sbx" "$id" "$stream" 1048576 "$file" || e2e_fail "$(e2e4_why)"
  [ "$E2E4_DONE" = true ] || e2e_fail "$id $stream: done is $E2E4_DONE for a command that ended"
  [ "$E2E4_GOT" = "$E2E4_SIZE" ] || e2e_fail "$id $stream: $E2E4_GOT bytes of data in a stream of size $E2E4_SIZE (a gap or a hole)"
  [ "$E2E4_GOT" -ge "$5" ] || e2e_fail "$id $stream: only $E2E4_GOT bytes kept, at least $5 were written before the cut"
  e2e4_check_prefix "$file" >"$E2E4_TMP/prefix.say" 2>&1 ||
    e2e_fail "$id $stream: the $E2E4_GOT bytes are not a correct prefix: $(cat "$E2E4_TMP/prefix.say")"
  printf '%s\n' "$E2E4_GOT"
}

# ---------------------------------------------------------------------------
# The node process, the roles and the extra processes.
# ---------------------------------------------------------------------------
e2e4_node_prop() { _e2e_node_show "$_e2e_node_service" -p "$1" | sed "s/^$1=//"; }

e2e4_node_seen() { # the node's inventory is fresh
  [ "$(e2e2_sql "SELECT count(*) FROM public.nodes WHERE id=:'id' AND last_seen_at > now() - interval '60 seconds'" -v id="$(e2e2_node_id a)")" = 1 ]
}

# e2e4_node_kill9 kills the node process by the pid systemd has for the unit this
# script pinned, then starts a fresh instance (the unit would restart itself in
# 5 s and count a restart, which the helper's final proof refuses).
e2e4_node_kill9() {
  local pid inv comm
  e2e3_node_load
  inv=$(e2e4_node_prop InvocationID)
  [ "$inv" = "$_e2e_node_invocation" ] || e2e_fail "the node unit runs another invocation than the one this script started"
  pid=$(e2e4_node_prop MainPID)
  [[ $pid =~ ^[1-9][0-9]*$ ]] || e2e_fail "the node unit has no main process"
  comm=$(e2e_priv cat "/proc/$pid/comm") || e2e_fail "read the node process"
  case $comm in bbraft-node*) ;; *) e2e_fail "MainPID $pid is '$comm', not the node" ;; esac
  e2e_priv kill -KILL "$pid" || e2e_fail "kill -9 of the node process"
  e2e2_poll 20 e4_pid_gone "$pid" "$comm" || e2e_fail "the node process $pid survived kill -9"
  e2e_priv systemctl stop "$_e2e_node_service.service" || e2e_fail "stop the node unit after its kill"
  e2e_priv systemctl reset-failed "$_e2e_node_service.service" 2>/dev/null || true
}
e4_pid_gone() { [ "$(e2e_priv cat "/proc/$1/comm" 2>/dev/null)" != "$2" ]; }
e2e4_node_start() {
  e2e_priv systemctl start "$_e2e_node_service.service" || e2e_fail "start the node unit"
  e2e3_node_pin || e2e_fail "identify the restarted node's unit"
  e2e2_poll 120 e2e4_node_seen || e2e_fail "the node did not register again within 120s of its start"
}
e2e4_node_gone() { # the node process is gone: stopped unit, no main pid, no bbraft-node in its cgroup
  local p
  case $(e2e4_node_prop ActiveState) in active | activating | deactivating | reloading) return 1 ;; esac
  [ "$(e2e4_node_prop MainPID)" = 0 ] || return 1
  for p in $(e2e_priv cat "$_e2e_node_cgroup_dir/cgroup.procs" 2>/dev/null); do
    case $(e2e_priv cat "/proc/$p/comm" 2>/dev/null) in bbraft-node*) return 1 ;; esac
  done
  return 0
}

# e2e4_role_kill9 ROLE: kill -9 of a role by its recorded group leader, after
# checking that it is the process this script started for that role.
e2e4_role_kill9() {
  local role=$1 pid
  e2e3_roles_load
  pid=${e2e3_role_pid[$role]:-}
  [ -n "$pid" ] || e2e_fail "role $role has no recorded process"
  grep -qx "$pid" <<<"$(e2e3_role_procs "$role")" || e2e_fail "recorded pid $pid is not a live $role role of this run"
  e2e3_roles_kill9 "$role"
}
e2e4_role_start() {
  e2e3_role_start "$1"
  e2e2_poll 90 e2e3_roles_up || e2e_fail "the roles do not answer within 90s of the start of $1"
}

e2e4_state_load() {
  [ ! -s "${work:-/nonexistent}/pids/nodeb" ] || { nodeb_pid=$(cat "$work/pids/nodeb"); nodeb_started=1; }
}

# --- node b (the same install) ---------------------------------------------
e2e4_nodeb_up() {
  local hv hm bfree afree same cv cm cd
  read -r hv hm bfree afree same < <(e2e2_host_facts)
  : "$afree" "$same"
  cv=$(e2e2_overcommit_centi "$E2E2_SMALL_VCPUS" "$hv")
  cm=$(e2e2_overcommit_centi "$E2E2_SMALL_MEMORY_MIB" "$hm")
  cd=$(e2e2_overcommit_centi "$E2E2_SMALL_DISK_GIB" "$bfree" "$E2E2_DISK_MARGIN_PCT")
  E2E2_B_VCPUS=$E2E2_SMALL_VCPUS E2E2_B_MEMORY_MIB=$E2E2_SMALL_MEMORY_MIB E2E2_B_DISK_GIB=$E2E2_SMALL_DISK_GIB
  E2E2_B_CPU_OC=$(e2e2_centi_fmt "$cv") E2E2_B_MEMORY_OC=$(e2e2_centi_fmt "$cm") E2E2_B_DISK_OC=$(e2e2_centi_fmt "$cd")
  e2e2_nodeb_start
  printf '%s\n' "$nodeb_pid" >"$work/pids/nodeb"
  e2e2_poll 180 e2e2_nodeb_registered ||
    e2e_fail "node b did not register within 180s (tail: $(tail -3 "$(e2e2_node_dir b)/node.log" | e2e_redact | cut -c1-300))"
  case ,$(e2e2_sql "SELECT array_to_string(features, ',') FROM public.nodes WHERE id=:'id'" -v id="$(e2e2_node_id b)"), in
    *,command_output,*) ;;
    *) e2e_fail "node b does not report command_output" ;;
  esac
}
e2e4_nodeb_down() {
  e2e2_nodeb_stop || e2e_fail "node b did not stop cleanly"
  rm -f "$work/pids/nodeb"
}

# --- the install without an object store -----------------------------------
e2e4_inst2_flags() {
  e2e4_inst2=(-roles "nodehub,api,lifecycle,logs"
    -server.listen "127.0.0.1:$E2E4_INST2_API_PORT" -server.public-url "http://127.0.0.1:$E2E4_INST2_API_PORT"
    -node.listen "127.0.0.1:$E2E4_INST2_NODE_PORT" -node.gateway-listen "127.0.0.1:$E2E4_INST2_GATEWAY_PORT"
    -database.url-file "$work/secrets/database-url-copy"
    -secrets.master-key-file "$work/secrets/master2.key"
    -node.gateway-token-file "$work/secrets/gateway2.token"
    -node.tokens-file "$work/secrets/nodes2.json"
    -auth.keys-file "$work/secrets/keys2.json"
    -lifecycle.reaper-seconds 5 -lifecycle.retry-seconds 2 -lifecycle.job-poll-seconds 5
    -logs.hourly-budget-mib -1)
}
e2e4_nodec_dir() { printf '%s/n-c\n' "$work"; }
e2e4_nodec_qemus() { pgrep -f "qemu-system.*$(e2e4_nodec_dir)/" 2>/dev/null | wc -l | tr -d ' '; }

e2e4_extras_down() { # node c, then the second install; the pid files name them
  local pid rc=0
  if [ -s "${work:-/nonexistent}/pids/nodec" ]; then
    pid=$(cat "$work/pids/nodec")
    e2e_reap_daemon "$pid" 25 || { echo "TEARDOWN LEAK: node c survived"; rc=1; }
    rm -f "$work/pids/nodec"
  fi
  if [ -d "${work:-/nonexistent}/n-c" ] && [ "$(e2e4_nodec_qemus)" != 0 ]; then
    pkill -KILL -f "qemu-system.*$(e2e4_nodec_dir)/" 2>/dev/null || true
    sleep 1
    [ "$(e2e4_nodec_qemus)" = 0 ] || { echo "TEARDOWN LEAK: QEMU of node c still runs"; rc=1; }
  fi
  if [ -s "${work:-/nonexistent}/pids/inst2" ]; then
    pid=$(cat "$work/pids/inst2")
    e2e_reap_daemon "$pid" 25 || { echo "TEARDOWN LEAK: the second install's server survived"; rc=1; }
    rm -f "$work/pids/inst2"
  fi
  return "$rc"
}

eval "$(declare -f e2e3_log_tails | sed '1s/^e2e3_log_tails/e2e4_log_tails_p3/')"
# The failure dump also shows the tails of node b's and node c's logs.
e2e3_log_tails() { # LINES
  local f
  e2e4_log_tails_p3 "$1"
  for f in "${work:-/nonexistent}/n-b/node.log" "${work:-/nonexistent}/n-c/node.log"; do
    [ -f "$f" ] || continue
    echo "--- tail ${f#"$work"/}"; tail -n "$1" "$f" | e2e_redact | cut -c1-400
  done
}

eval "$(declare -f e2e_teardown | sed '1s/^e2e_teardown/e2e4_teardown_p3/')"
# The extra processes first (their pids are in files: the stages ran in
# subshells), then the p3 teardown, which also drops the second database.
e2e_teardown() { # $1 = original rc
  local leaks=0
  set +e; trap - ERR
  e2e4_bg_kill
  e2e4_state_load
  e2e4_extras_down || leaks=1
  e2e4_teardown_p3 "$1" || leaks=1
  [ "$leaks" = 0 ]
}

# ---------------------------------------------------------------------------
# The secret scan: the logs of every process this run started, node b and node c
# included (they handle command output and tokens), the node a journal and Garage.
# ---------------------------------------------------------------------------
# e2e4_scan_paths prints the log paths of this run that exist.
e2e4_scan_paths() {
  local f
  printf '%s\n' "$work/logs"
  for f in "$work/n-b/node.log" "$work/n-c/node.log"; do
    [ ! -f "$f" ] || printf '%s\n' "$f"
  done
}

stage_p4_secret_scan() {
  e2e4_stage "secret-scan"
  local journal=$work/secrets/node-journal.txt found n
  local -a paths
  e2e_priv journalctl --no-pager -u "${_e2e_node_service:?}" >"$journal" || e2e_fail "read the node journal"
  mapfile -t paths < <(e2e4_scan_paths)
  found=$(e2e3_scan "$work/secrets/scan.list" "${paths[@]}" "$journal" "$work/garage/garage.log") || e2e_fail "the scan itself failed"
  [ -z "$found" ] ||
    e2e_fail "a secret appears in: $(printf '%s\n' "$found" | sed "s|^$work/||" | sort -u | tr '\n' ' ')"
  n=$(grep -c . "$work/secrets/scan.list")
  echo "none of $n secrets is in ${#paths[@]} log paths (every server role's log including logs and the second install, the CLI, node b, node c), the node journal or Garage's log"
  e2e_pass
}

# ---------------------------------------------------------------------------
# Set-up stages.
# ---------------------------------------------------------------------------
# Tokens for the other nodes this run starts, and a nodehub that knows them
# (the token file is read when the role starts; nothing is connected yet).
stage_p4_tokens() {
  e2e4_stage "p4-tokens"
  local tb sha_a sha_b
  tb=$(e2e3_hex 32)
  printf %s "$tb" >"$(e2e2_node_token_file b)"
  e2e3_secret "$tb"
  sha_a=$(sha256sum <"$(e2e2_node_token_file a)" | cut -d' ' -f1)
  sha_b=$(printf %s "$tb" | sha256sum | cut -d' ' -f1)
  printf '{"nodes":[{"id":"%s","tokenSha256":"%s"},{"id":"%s","tokenSha256":"%s"}]}' \
    "$(e2e2_node_id a)" "$sha_a" "$(e2e2_node_id b)" "$sha_b" >"$work/secrets/nodes.json"
  e2e4_role_kill9 nodehub
  e2e3_role_start nodehub
  e2e2_poll 60 e2e3_roles_up || e2e_fail "the nodehub role did not come back within 60s"
  echo "tokens of node b added to the node hub's file; nodehub restarted"
  # A third account for the account settings (monitoring-off, zdr): enabling
  # zero data retention deletes every archived sandbox of its account.
  zdr_key="bmb_$(e2e3_hex 24)"
  e2e3_secret "$zdr_key"
  (umask 077; jq --arg k "$zdr_key" '.keys += [{id: "zdr", owner: (.keys[0].owner + "-zdr"), key: $k}]' \
    "$work/secrets/keys.json" >"$work/secrets/keys.json.new")
  mv "$work/secrets/keys.json.new" "$work/secrets/keys.json"
  e2e4_role_kill9 api
  e2e3_role_start api
  server_pid=${e2e3_role_pid[api]}
  e2e2_poll 60 e2e3_roles_up || e2e_fail "the api role did not come back within 60s"
  [ "$(e2e3_curl zdr-me "http://127.0.0.1:$E2E3_API_PORT/api/v1/me" "header = \"Authorization: Bearer $zdr_key\"")" = 200 ] ||
    e2e_fail "the third account's key is refused after the api restart"
  rm -f "$work/secrets/zdr-me.body"
  echo "a third account's key added to the keys file; api restarted, the key answers /me"
  e2e_pass
}

stage_p4_prepare() {
  e2e4_stage "p4-prepare"
  mkdir -p "$work/p4" "$work/p4tmp"
  : >"$work/p4/manifest.tsv"
  E2E4_TMP=$work/p4tmp
  case ,$(e2e3_node_features), in
    *,command_output,*) ;;
    *) e2e_fail "the node does not report command_output (it reports: $(e2e3_node_features)): its journal is not in this build; merge part A (the node journal) first" ;;
  esac
  grep -q '/snapshots/{snapshotId}/fork' "$repo/api/bbraft-ext.yaml" ||
    e2e_fail "api/bbraft-ext.yaml has no POST /snapshots/{snapshotId}/fork: the fork-from-an-older-snapshot package is not in this build"
  mkdir -p "$work/gen"
  CGO_ENABLED=0 go build -o "$work/gen/outputgen" ./deploy/dev/outputgen || e2e_fail "build deploy/dev/outputgen"
  E2E4_GEN=$work/gen/outputgen
  mkdir -p "$work/bin"
  go build -o "$work/bin/gitsrv" ./deploy/dev/gitsrv || e2e_fail "build deploy/dev/gitsrv"
  go build -o "$work/bin/snapprobe" ./deploy/dev/snapprobe || e2e_fail "build deploy/dev/snapprobe"
  e2e4_use "$api_key" "http://127.0.0.1:$E2E3_API_PORT"
  e2e2_poll 90 e4_lease || e2e_fail "no collector holds a lease on node a within 90s: is the logs role running, and does it reach the node?"
  echo "outputgen built (static, the same binary on the host and in the guests), gitsrv and snapprobe built; a collector follows node a"
  e2e_pass
}
e4_lease() {
  [ "$(e2e2_sql "SELECT count(*) FROM public.node_collectors WHERE node_id=:'id' AND expires_at > now()" -v id="$(e2e2_node_id a)")" = 1 ]
}

# ---------------------------------------------------------------------------
# Stages.
# ---------------------------------------------------------------------------
# While a slow command runs, every read is a correct prefix and the output
# grows; the finished commands of every mode read back exactly in pages of 1
# (on small outputs), 4095 and 1 MiB.
e2e4_running_prefix() { # SBX
  local sbx=$1 spec="-n 2097152 -write 4096,65536 -rate 131072" i n stream id label res bytes done_flag grew=0 first=-1 last=0 st
  local -A prev=()
  local -a ids=() labels=()
  e2e4_slow_start "$sbx" detached slowd "$spec" 0
  ids+=("$E2E4_CMDID") labels+=(slowd)
  e2e4_slow_start "$sbx" stream slows "$spec" 0
  ids+=("$E2E4_CMDID") labels+=(slows)
  for ((i = 0; i < 80; i++)); do
    st=$(e2e4_status "$sbx" "${ids[0]}")
    [ "$st" = running ] || break
    for n in 0 1; do
      id=${ids[$n]} label=${labels[$n]}
      for stream in stdout stderr; do
        res=$(e2e4_prefix_now "$sbx" "$id" "$stream" "$spec")
        bytes=${res% *} done_flag=${res#* }
        [ "$done_flag" = false ] || [ "$(e2e4_status "$sbx" "$id")" != running ] ||
          e2e_fail "$label $stream: done is true while the command runs"
        [ "$bytes" -ge "${prev[$label$stream]:-0}" ] ||
          e2e_fail "$label $stream: $bytes bytes now, ${prev[$label$stream]:-0} a moment ago: the output shrank"
        if [ "$bytes" -gt "${prev[$label$stream]:-0}" ]; then grew=$((grew + 1)); fi
        prev[$label$stream]=$bytes
        if [ "$label$stream" = slowdstdout ]; then
          [ "$first" -ge 0 ] || first=$bytes
          last=$bytes
        fi
      done
    done
    sleep 2
  done
  [ "$grew" -ge 6 ] || e2e_fail "the output grew in only $grew of the reads while the commands ran: it did not follow them"
  [ "$last" -gt "$first" ] || e2e_fail "stdout of the running detached command went from $first to $last bytes: no growth"
  e2e4_wait_record "$sbx" "${ids[0]}" 120
  e2e4_wait_record "$sbx" "${ids[1]}" 120
  e2e4_manifest_add "$sbx" slowd detached "${ids[0]}" both "$spec" 0
  e2e4_manifest_add "$sbx" slows stream "${ids[1]}" both "$spec" 0
  echo "while two slow commands ran: $grew growing reads, every one a correct prefix; the detached stdout went $first -> $last bytes and ended at 2 MiB"
}

# Reads through the validating proxy, so the compat check covers the new
# operations (list, one command, logs in both encodings).
e2e4_proxy_sample() { # SBX ID
  local code base="$BBRAFT_API_URL/api/v1/sandboxes/$1" bearer="header = \"Authorization: Bearer $api_key\""
  code=$(e2e3_curl p4-px "$base/command-history?limit=5" "$bearer")
  [ "$code" = 200 ] || e2e_fail "list through the proxy: HTTP $code"
  code=$(e2e3_curl p4-px "$base/command-history/$2" "$bearer")
  [ "$code" = 200 ] || e2e_fail "get through the proxy: HTTP $code"
  code=$(e2e3_curl p4-px "$base/command-history/$2/logs?stream=stdout&offset=0&limit=64&encoding=base64" "$bearer")
  [ "$code" = 200 ] || e2e_fail "logs (base64) through the proxy: HTTP $code"
  code=$(e2e3_curl p4-px "$base/command-history/$2/logs?stream=stderr&offset=0&limit=64" "$bearer")
  [ "$code" = 200 ] || e2e_fail "logs (utf8) through the proxy: HTTP $code"
}

stage_p4_output_running() {
  e2e4_stage "p4-output-running"
  trap 'e2e4_bg_kill' EXIT
  local sbx id
  sbx=$(e2e4_new_sandbox e2e-p4-run)
  e2e4_matrix "$sbx" r
  id=$(awk -F'\t' -v s="$sbx" '$1 == s && $2 == "r-big-sync" { print $4 }' "$work/p4/manifest.tsv")
  e2e4_verify_all "$sbx" 1 4095 1048576 1048573
  # One long read in pages of 4095 over 5 MiB (1281 requests), on the sync command.
  e2e4_verify_stream "$sbx" "$id" stdout 4095 5242880 "$(e2e4_want stdout both "-n 5242880 -write 1,7,4096,65536,1000003" | cut -d' ' -f2)" \
    "-n 5242880 -write 1,7,4096,65536,1000003"
  echo "5 MiB of stdout of $id read in 1281 pages of 4095 bytes"
  e2e4_proxy_sample "$sbx" "$id"
  e2e4_running_prefix "$sbx"
  e2e4_verify_all "$sbx" 4095 1048576
  e2e2_delete "$sbx"
  e2e_pass
}

stage_p4_output_stopped() {
  e2e4_stage "p4-output-stopped"
  trap 'e2e4_bg_kill' EXIT
  local sbx spec="-n 4194304 -write 4096,65536 -rate 262144" d_id n0 n1
  sbx=$(e2e4_new_sandbox e2e-p4-stop)
  e2e4_matrix "$sbx" s
  e2e4_verify_all "$sbx" 4095 1048576
  # A slow command that is still running when the VM stops: StopVM drains what
  # it wrote and ends it; the history keeps a correct prefix.
  e2e4_slow_start "$sbx" detached slowd "$spec" 0
  d_id=$E2E4_CMDID
  sleep 8
  n0=$(e2e4_prefix_now "$sbx" "$d_id" stdout "$spec")
  n0=${n0% *}
  [ "$n0" -gt 0 ] || e2e_fail "the running command has no output after 8s"
  cp "$E2E4_TMP/prefix.bin" "$E2E4_TMP/before-stop.bin"
  sleep 3 # it goes on writing, so the history must end past what was read above
  e2e_ok "$B" stop "$sbx" --json
  e2e2_wait_stopped "$sbx"
  ! e2e3_vm_alive "$sbx" || e2e_fail "the QEMU of $sbx still runs after the stop"
  echo "stopped: $sbx is archived and its QEMU is gone"
  e2e4_verify_all "$sbx" 4095 1048576
  e2e4_wait_record "$sbx" "$d_id" 60
  n1=$(e2e4_prefix_final "$sbx" "$d_id" stdout "$spec" $((n0 + 131072)))
  cmp -s -n "$n0" "$E2E4_TMP/before-stop.bin" "$E2E4_TMP/final.bin" || e2e_fail "the first $n0 bytes of the cut command changed after the stop"
  echo "the command running at the stop ended with $n1 bytes of stdout (had $n0), a correct prefix, the first $n0 unchanged"
  e2e4_complete "$sbx" 120
  e2e4_verify_all "$sbx" 4095 1048576
  # Resume: old commands still read back, new ones too.
  e2e_ok "$B" resume "$sbx" --json
  e2e2_wait_ready "$sbx" "" 300
  e2e2_poll 90 e2e3_guest_up "$sbx" || e2e_fail "the resumed sandbox runs no commands within 90s"
  e2e4_run "$sbx" sync s-after-sync both "-n 70000 -write 333" 0
  e2e4_run "$sbx" detached s-after-detached both "-n 70000 -write 333" 0
  e2e4_verify_all "$sbx" 4095 1048576
  e2e2_delete "$sbx"
  e2e_pass
}

stage_p4_output_node_down() {
  e2e4_stage "p4-output-node-down"
  trap 'e2e3_node_restore' EXIT
  local sbx
  sbx=$(e2e4_new_sandbox e2e-p4-down)
  e2e4_matrix "$sbx" d
  e2e4_complete "$sbx" 180
  e2e_priv systemctl stop "$_e2e_node_service.service" || e2e_fail "stop the node"
  e2e2_poll 60 e2e4_node_gone || e2e_fail "the node process is still there 60s after its stop (state $(e2e4_node_prop ActiveState), pid $(e2e4_node_prop MainPID))"
  echo "the node process is gone (unit inactive, no main process, none in its cgroup)"
  e2e4_verify_all "$sbx" 4095 1048576
  e2e3_node_restore
  e2e2_poll 120 e2e4_node_seen || e2e_fail "the node did not register again within 120s"
  e2e4_verify_all "$sbx" 1048576
  e2e2_delete "$sbx"
  e2e_pass
}

stage_p4_output_other_node() {
  e2e4_stage "p4-output-other-node"
  trap 'e2e3_node_restore; e2e2_nodeb_stop >/dev/null 2>&1 || true' EXIT
  local sbx a b where
  a=$(e2e2_node_id a) b=$(e2e2_node_id b)
  sbx=$(e2e4_new_sandbox e2e-p4-other)
  [ "$(e2e2_node_of "$sbx")" = "$a" ] || e2e_fail "$sbx did not start on node a"
  e2e4_matrix "$sbx" o
  e2e_ok "$B" stop "$sbx" --json
  e2e2_wait_stopped "$sbx"
  e2e4_verify_all "$sbx" 1048576
  e2e4_nodeb_up
  # Node a out of the way, so the resume can only land on node b.
  e2e_priv systemctl stop "$_e2e_node_service.service" || e2e_fail "stop node a"
  e2e2_poll 150 e2e2_node_stale "$a" || e2e_fail "node a was not marked stale within 150s of its stop"
  e2e_ok "$B" resume "$sbx" --json
  e2e2_wait_ready "$sbx" "$b" 300
  where=$(e2e2_node_of "$sbx")
  [ "$where" = "$b" ] || e2e_fail "$sbx runs on '$where', not on node b: the stage does not test another node"
  e2e2_poll 90 e2e3_guest_up "$sbx" || e2e_fail "the sandbox on node b runs no commands within 90s"
  echo "$sbx runs on node b ($b); node a is down"
  e2e4_verify_all "$sbx" 4095 1048576
  e2e4_run "$sbx" sync n-sync both "-n 300000 -write 4000" 2
  e2e4_run "$sbx" stream n-stream both "-n 300000 -write 4000" 0
  e2e4_run "$sbx" detached n-detached both "-n 300000 -write 4000" 0
  e2e4_complete "$sbx" 180
  e2e4_verify_all "$sbx" 4095 1048576
  e2e3_node_restore
  e2e2_poll 120 e2e4_node_seen || e2e_fail "node a did not register again within 120s"
  e2e4_verify_all "$sbx" 1048576
  e2e2_delete "$sbx"
  e2e4_nodeb_down
  e2e_pass
}

# A second install without an object store (own database, own server, own node
# c): the output is kept inline in Postgres and reads back all the same.
stage_p4_output_no_store() {
  e2e4_stage "p4-output-no-store"
  trap 'e2e4_bg_kill; e2e4_extras_down' EXIT
  local tok sha key2 sbx i hv hm bfree afree same cv cm cd n_obj n_inline
  e2e3_copydb_create || e2e_fail "the second database"
  (umask 077
    head -c 32 /dev/urandom >"$work/secrets/master2.key"
    e2e3_hex 32 >"$work/secrets/gateway2.token")
  e2e3_secret "$(od -An -tx1 <"$work/secrets/master2.key" | tr -d ' \n')"
  e2e3_secret "$(cat "$work/secrets/gateway2.token")"
  tok=$(e2e3_hex 32)
  printf %s "$tok" >"$work/secrets/node-c.token"
  e2e3_secret "$tok"
  sha=$(printf %s "$tok" | sha256sum | cut -d' ' -f1)
  printf '{"nodes":[{"id":"e2e-node-c","tokenSha256":"%s"}]}' "$sha" >"$work/secrets/nodes2.json"
  key2="bmb_$(e2e3_hex 24)"
  e2e3_secret "$key2"
  printf '{"keys":[{"id":"main","owner":"e2e-%s-nostore","key":"%s"}]}' "$RANDOM" "$key2" >"$work/secrets/keys2.json"
  e2e4_inst2_flags
  setsid "$repo/bin/bbraft-server" "${e2e4_inst2[@]}" >>"$work/logs/server-inst2.log" 2>&1 &
  printf '%s\n' "$!" >"$work/pids/inst2"
  e2e2_poll 60 curl -fsS -o /dev/null "http://127.0.0.1:$E2E4_INST2_API_PORT/healthz" ||
    e2e_fail "the second install's api does not answer /healthz within 60s (log: $(e4_tail "$work/logs/server-inst2.log"))"
  e2e2_poll 60 bash -c "exec 3<>/dev/tcp/127.0.0.1/$E2E4_INST2_NODE_PORT" ||
    e2e_fail "the second install's node hub does not listen within 60s (log: $(e4_tail "$work/logs/server-inst2.log"))"
  # Node c: user-mode network, no object store, a CID range of its own.
  read -r hv hm bfree afree same < <(e2e2_host_facts)
  : "$afree" "$same"
  cv=$(e2e2_centi_fmt "$(e2e2_overcommit_centi "$E2E2_SMALL_VCPUS" "$hv")")
  cm=$(e2e2_centi_fmt "$(e2e2_overcommit_centi "$E2E2_SMALL_MEMORY_MIB" "$hm")")
  cd=$(e2e2_centi_fmt "$(e2e2_overcommit_centi "$E2E2_SMALL_DISK_GIB" "$bfree" "$E2E2_DISK_MARGIN_PCT")")
  mkdir -p "$(e2e4_nodec_dir)/data"
  setsid "$repo/bin/bbraft-node" -server.addr "127.0.0.1:$E2E4_INST2_NODE_PORT" -node.id e2e-node-c \
    -node.token-file "$work/secrets/node-c.token" -node.data-dir "$(e2e4_nodec_dir)/data" \
    -node.image-dir "$repo/images/out" -node.default-image "$IMAGE_VERSION" -node.network-mode user \
    -node.capacity-vcpus "$E2E2_SMALL_VCPUS" -node.capacity-memory-mib "$E2E2_SMALL_MEMORY_MIB" \
    -node.capacity-disk-gib "$E2E2_SMALL_DISK_GIB" -node.cpu-overcommit "$cv" -node.memory-overcommit "$cm" \
    -node.disk-overcommit "$cd" -node.vsock-cid-range "$E2E4_NODEC_CIDS" \
    >>"$(e2e4_nodec_dir)/node.log" 2>&1 &
  printf '%s\n' "$!" >"$work/pids/nodec"
  E2E4_SQL=e2e3_copydb_sql
  e2e2_poll 180 e4_nodec_registered || e2e_fail "node c did not register within 180s (node: $(e4_tail "$(e2e4_nodec_dir)/node.log"); server: $(e4_tail "$work/logs/server-inst2.log"))"
  case ,$(e2e3_copydb_sql "SELECT array_to_string(features, ',') FROM public.nodes WHERE id='e2e-node-c'"), in
    *,command_output,*) ;;
    *) e2e_fail "node c does not report command_output" ;;
  esac
  e2e4_use "$key2" "http://127.0.0.1:$E2E4_INST2_API_PORT" "$work/secrets/p4-2.curlrc"
  e2e2_poll 90 e4_collector2 ||
    e2e_fail "no collector follows node c in the second install within 90s (server: $(e4_tail "$work/logs/server-inst2.log"); node: $(e4_tail "$(e2e4_nodec_dir)/node.log"))"
  # A sandbox on node c; the CLI of this install is a config directory of its own.
  mkdir -p "$work/cfg2"
  printf %s "$key2" | env "XDG_CONFIG_HOME=$work/cfg2" "BBRAFT_API_URL=$E2E4_API" "$B" login --key-stdin --json >/dev/null ||
    e2e_fail "login to the second install"
  printf '{"type":"small","ttlSeconds":7200}' >"$work/p4/create2.json"
  [ "$(e2e4_api p4-create2 POST /sandboxes "$work/p4/create2.json")" = 202 ] || e2e_fail "create a sandbox in the second install"
  sbx=$(jq -r '.id // .sandbox.id // empty' "$work/secrets/p4-create2.body")
  [[ $sbx == bx_* ]] || e2e_fail "no bx_ id from the second install"
  for ((i = 0; i < 300; i++)); do
    case $(e4_state2 "$sbx") in ready | running | idle) break ;; esac
    sleep 1
  done
  case $(e4_state2 "$sbx") in ready | running | idle) ;; *) false ;; esac || e2e_fail "$sbx is not ready in the second install after 300s (state $(e4_state2 "$sbx"))"
  e2e4_cli2() { env "XDG_CONFIG_HOME=$work/cfg2" "BBRAFT_API_URL=$E2E4_API" "$B" "$@"; }
  e2e_ok e2e4_cli2 push "$sbx" "$work/gen" --to "$E2E4_GUEST_DIR"
  e2e_ok e2e4_cli2 exec "$sbx" -- chmod +x "$E2E4_GUEST_GEN"
  e2e4_matrix "$sbx" ns
  e2e4_complete "$sbx" 180
  e2e4_verify_all "$sbx" 4095 1048576
  n_obj=$(e2e3_copydb_sql "SELECT count(*) FROM public.command_output_segments WHERE object_key IS NOT NULL")
  n_inline=$(e2e3_copydb_sql "SELECT count(*) FROM public.command_output_segments WHERE kind='data' AND inline_data IS NOT NULL")
  [ "$n_obj" = 0 ] || e2e_fail "$n_obj segments name an object in an install without an object store"
  [ "$n_inline" -gt 0 ] || e2e_fail "no inline segment: the output of the second install was not stored"
  echo "install without an object store: $n_inline inline segments, none in an object"
  e2e_ok e2e4_cli2 delete "$sbx" --yes --wait
  e2e_pass
}
# e4_tail FILE: its last lines, redacted, on one line, for a failure message.
e4_tail() { tail -n 3 "$1" 2>/dev/null | e2e_redact | cut -c1-300 | tr '\n' '|'; }
e4_nodec_registered() {
  [ "$(e2e3_copydb_sql "SELECT count(*) FROM public.nodes WHERE id='e2e-node-c' AND last_seen_at > now() - interval '60 seconds' AND total_disk_gib > 0")" = 1 ]
}
e4_collector2() {
  [ "$(e2e3_copydb_sql "SELECT count(*) FROM public.node_collectors WHERE node_id='e2e-node-c' AND expires_at > now()")" = 1 ]
}
e4_state2() { # ID
  local code
  code=$(e2e4_api p4-view2 GET "/sandboxes/$1")
  [ "$code" = 200 ] || { echo "http-$code"; return 0; }
  jq -r '.sandbox.state' "$work/secrets/p4-view2.body"
}

# 9 MiB on a sync command: the answer keeps 8 MiB, the history 8 MiB and a gap,
# the command's own exit code stays.
stage_p4_output_cap() {
  e2e4_stage "p4-output-cap"
  local sbx id spec="-pattern text -n 9437184 -write 65536" want_size want_sha cmd body code
  sbx=$(e2e4_new_sandbox e2e-p4-cap)
  cmd="$E2E4_GUEST_GEN $spec -out stdout -exit 3"
  body=$(e2e4_body_for "$cmd" sync)
  code=$(e2e4_api p4-cap POST "/sandboxes/$sbx/commands" "$body")
  rm -f "$body"
  [ "$code" = 200 ] || e2e_fail "the 9 MiB sync command: HTTP $code"
  jq -e '.exitCode == 3 and .stdoutTruncated == true and (.stdout | length) == 8388608
    and ((.stderrTruncated // false) == false)' "$work/secrets/p4-cap.body" >/dev/null ||
    e2e_fail "the sync answer is not exit 3 with 8 MiB of stdout and stdoutTruncated: $(jq -c 'del(.stdout, .stderr)' "$work/secrets/p4-cap.body" | cut -c1-300)"
  id=$(jq -r '.commandId // empty' "$work/secrets/p4-cap.body")
  e2e4_id_ok "$id" || e2e_fail "no commandId in the 9 MiB answer"
  # The answer's 8 MiB are the first 8 MiB of the pattern (text: UTF-8 safe).
  # shellcheck disable=SC2086
  jq -j '.stdout' "$work/secrets/p4-cap.body" >"$E2E4_TMP/cap.answer"
  "$E2E4_GEN" -pattern text -n 8388608 -out stdout -check "$E2E4_TMP/cap.answer" >"$E2E4_TMP/cap.say" 2>&1 ||
    e2e_fail "the 8 MiB of the sync answer are not the first 8 MiB of the output: $(cat "$E2E4_TMP/cap.say")"
  e2e4_wait_record "$sbx" "$id" 60
  e2e4_record_has "$sbx" "$id" "exit 3, 9437184 bytes on stdout, outputTruncated" \
    '.command.status == "exited" and .command.exitCode == 3 and .command.stdoutBytes == 9437184
      and .command.stderrBytes == 0 and .command.outputTruncated == true'
  e2e4_complete_one "$id" 180
  want_size=$(e2e4_want stdout stdout "-pattern text -n 8388608 -write 65536")
  want_sha=${want_size#* }
  e2e4_cap_check "$sbx" "$id" "$spec" "$want_sha"
  e2e2_delete "$sbx"
  e2e_pass
}
e2e4_complete_one() { # ID SECONDS
  local i
  e2e4_id_ok "$1" || e2e_fail "bad command id '$1'"
  for ((i = 0; i < $2; i++)); do
    [ "$(e4_collected "$1")" = t ] && return 0
    sleep 1
  done
  e2e_fail "command $1 was not collected within ${2}s"
}
e2e4_cap_check() { # SBX ID SPEC SHA
  local sbx=$1 id=$2 page row
  for page in 1048576 300007; do
    # The first 8 MiB are data, then one gap to 9 MiB; the data does not equal
    # the pattern as a whole, so the check compares the SHA-256 of the data.
    E2E4_CHECK=""
    e2e4_logs_verify "$sbx" "$id" stdout "$page" 9437184 "$4" 8388608-9437184 ||
      e2e_fail "pages of $page: $(e2e4_why)"
    echo "pages of $page: 8388608 bytes of data with SHA-256 equal to the first 8 MiB, one gap 8388608-9437184, size 9437184, done"
  done
  row=$(e4_q "SELECT string_agg(gap_reason || ':' || start_offset || '-' || end_offset, ',' ORDER BY stream, start_offset)
    FROM public.command_output_segments WHERE command_id='$id' AND kind='gap'")
  [ "$row" = node:8388608-9437184 ] || e2e_fail "the gaps of $id in the segment index are '$row', want exactly node:8388608-9437184"
  E2E4_UNTIL="done"
  e2e4_read_logs "$sbx" "$id" stderr 1048576 "$E2E4_TMP/cap.err" || e2e_fail "$(e2e4_why)"
  [ "$E2E4_SIZE" = 0 ] && [ "$E2E4_DONE" = true ] || e2e_fail "stderr of the cap command is size $E2E4_SIZE done $E2E4_DONE, want 0 true"
  echo "gap reason node, from 8388608 to 9437184, in the segment index; the answer kept 8 MiB with stdoutTruncated; exit code 3"
}

# kill -9 of the node, then the logs role, then the api, each while commands
# write: no gap and no repeat; what a kill must cut reads lost or killed with a
# correct prefix; detached commands complete.
e2e4_crash_round() { # SBX TARGET
  local sbx=$1 target=$2 spec="-n 3145728 -write 4096,65536 -rate 262144"
  local d x y want_status id stream n
  e2e4_slow_start "$sbx" detached "d-$target" "$spec" 0
  d=$E2E4_CMDID
  e2e4_slow_start "$sbx" stream "x-$target" "$spec" 5
  x=$E2E4_CMDID
  e2e4_slow_start "$sbx" sync "y-$target" "$spec" 6
  y=$E2E4_CMDID
  sleep 7
  [ "$(e2e4_status "$sbx" "$d")" = running ] || e2e_fail "the detached command is not running before the kill of $target"
  case $target in
    node) e2e4_node_kill9; sleep 2; e2e4_node_start; want_status=lost ;;
    logs) e2e4_role_kill9 logs; sleep 3; e2e4_role_start logs; want_status=exited ;;
    api) e2e4_role_kill9 api; sleep 3; e2e4_role_start api; want_status=killed ;;
    *) e2e_fail "unknown crash target $target" ;;
  esac
  e2e2_poll 90 e2e3_guest_up "$sbx" || e2e_fail "no command runs in $sbx 90s after the kill of $target"
  # The detached command completes, exact: no gap, no repeat.
  e2e4_wait_record "$sbx" "$d" 120
  e2e4_record_has "$sbx" "$d" "exited 0" '.command.status == "exited" and .command.exitCode == 0'
  e2e4_manifest_add "$sbx" "d-$target" detached "$d" both "$spec" 0
  e2e4_wait_record "$sbx" "$x" 180
  e2e4_wait_record "$sbx" "$y" 180
  if [ "$want_status" = exited ]; then
    # The collector's death does not touch a command: both end by themselves.
    for id in "$x" "$y"; do
      [ "$(e2e4_status "$sbx" "$id")" = exited ] ||
        e2e_fail "after the kill of the logs role command $id is '$(e2e4_status "$sbx" "$id")', want exited"
    done
    e2e4_manifest_add "$sbx" "x-$target" stream "$x" both "$spec" 5
    e2e4_manifest_add "$sbx" "y-$target" sync "$y" both "$spec" 6
  else
    for id in "$x" "$y"; do
      [ "$(e2e4_status "$sbx" "$id")" = "$want_status" ] ||
        e2e_fail "after the kill of $target command $id is '$(e2e4_status "$sbx" "$id")', want $want_status"
      e2e4_record_has "$sbx" "$id" "outputTruncated after the kill of $target" '.command.outputTruncated == true'
      for stream in stdout stderr; do
        n=$(e2e4_prefix_final "$sbx" "$id" "$stream" "$spec" 65536)
        echo "kill -9 of $target: command $id $stream is $want_status with $n bytes, a correct prefix, no gap"
      done
    done
  fi
  e2e4_complete "$sbx" 240
  E2E4_LABEL_SUFFIX="-$target" e2e4_verify_all "$sbx" 4095 1048576
  echo "kill -9 of $target: the detached command ended exited with all 6 MiB; nothing repeated or missing"
}

stage_p4_output_crash() {
  e2e4_stage "p4-output-crash"
  trap 'e2e4_bg_kill; e2e3_node_restore; e2e3_roles_restore' EXIT
  local sbx target
  sbx=$(e2e4_new_sandbox e2e-p4-crash)
  for target in node logs api; do
    e2e4_crash_round "$sbx" "$target"
  done
  e2e4_verify_all "$sbx" 1048576
  e2e2_delete "$sbx"
  e2e_pass
}

stage_p4_output_qemu_killed() {
  e2e4_stage "p4-output-qemu-killed"
  trap 'e2e4_bg_kill' EXIT
  local sbx spec="-n 2097152 -write 4096,65536 -rate 131072" d x y id stream n
  sbx=$(e2e4_new_sandbox e2e-p4-qemu)
  e2e4_slow_start "$sbx" detached d "$spec" 0
  d=$E2E4_CMDID
  e2e4_slow_start "$sbx" stream x "$spec" 0
  x=$E2E4_CMDID
  e2e4_slow_start "$sbx" sync y "$spec" 0
  y=$E2E4_CMDID
  sleep 8
  e2e3_vm_alive "$sbx" || e2e_fail "no QEMU of $sbx in the node's cgroup"
  e2e3_vm_kill9 "$sbx" || e2e_fail "kill -9 of the sandbox's QEMU"
  for id in "$d" "$x" "$y"; do
    e2e4_wait_record "$sbx" "$id" 180
    [ "$(e2e4_status "$sbx" "$id")" = lost ] || e2e_fail "command $id is '$(e2e4_status "$sbx" "$id")' after its QEMU was killed, want lost"
    e2e4_record_has "$sbx" "$id" "outputTruncated" '.command.outputTruncated == true'
    for stream in stdout stderr; do
      n=$(e2e4_prefix_final "$sbx" "$id" "$stream" "$spec" 131072)
      echo "QEMU killed: command $id $stream is lost with $n bytes, a correct prefix, no gap"
    done
  done
  e2e2_delete "$sbx"
  e2e_pass
}

# The sandbox truncates one process log and deletes the other: what was captured
# stays, the record says truncated.
stage_p4_output_guest_log() {
  e2e4_stage "p4-output-guest-log"
  trap 'e2e4_bg_kill' EXIT
  local sbx spec="-n 2097152 -write 4096,65536 -rate 262144" d logp errp n0 n0e n1 n1e
  sbx=$(e2e4_new_sandbox e2e-p4-glog)
  e2e4_slow_start "$sbx" detached d "$spec" 0
  d=$E2E4_CMDID
  logp=$(jq -r '.logPath // empty' "$work/secrets/p4-slow-d.body")
  errp=$(jq -r '.errLogPath // empty' "$work/secrets/p4-slow-d.body")
  [ -n "$logp" ] && [ -n "$errp" ] || e2e_fail "the detached answer names no log files"
  sleep 6
  n0=$(e2e4_prefix_now "$sbx" "$d" stdout "$spec")
  n0=${n0% *}
  cp "$E2E4_TMP/prefix.bin" "$E2E4_TMP/glog.out"
  n0e=$(e2e4_prefix_now "$sbx" "$d" stderr "$spec")
  n0e=${n0e% *}
  cp "$E2E4_TMP/prefix.bin" "$E2E4_TMP/glog.err"
  [ "$n0" -gt 0 ] && [ "$n0e" -gt 0 ] || e2e_fail "nothing captured yet ($n0, $n0e bytes) before the logs were cut"
  e2e_ok "$B" exec "$sbx" -- sudo truncate -s 0 "$logp"
  e2e_ok "$B" exec "$sbx" -- sudo rm -f "$errp"
  e2e4_wait_record "$sbx" "$d" 120
  e2e4_record_has "$sbx" "$d" "outputTruncated" '.command.outputTruncated == true'
  n1=$(e2e4_prefix_final "$sbx" "$d" stdout "$spec" "$n0")
  cmp -s -n "$n0" "$E2E4_TMP/glog.out" "$E2E4_TMP/final.bin" || e2e_fail "the first $n0 bytes of stdout changed after the log was truncated"
  n1e=$(e2e4_prefix_final "$sbx" "$d" stderr "$spec" "$n0e")
  cmp -s -n "$n0e" "$E2E4_TMP/glog.err" "$E2E4_TMP/final.bin" || e2e_fail "the first $n0e bytes of stderr changed after the log was deleted"
  [ "$n1" -lt 2097152 ] || [ "$n1e" -lt 2097152 ] || e2e_fail "both streams are complete after the sandbox cut its logs: the cut was not noticed"
  echo "stdout log truncated at $n0 bytes: $n1 kept, a correct prefix; stderr log deleted at $n0e bytes: $n1e kept; record outputTruncated"
  e2e2_delete "$sbx"
  e2e_pass
}

# The damaged source: after the crash the reaper archives it, a resume is
# accepted, and the start ends again in archived or error without the guest ever
# answering. The hooks are variables so the selftest can stub them.
E2E4_STATE_FN=e4_state_of      # ID -> prints the sandbox's state
E2E4_RESUME_FN=e4_resume_post  # ID -> prints the HTTP status of POST /resume
E2E4_EVIDENCE_FN=e4_evidence   # ID -> prints the fixed reasons the failure left
E2E4_ARCHIVE_LIMIT=240         # seconds for the reaper to archive the crashed VM
E2E4_RESUME_LIMIT=600          # seconds for the accepted resume to end (2 min boot limit, a second attempt)

e4_state_of() { e2e2_sql "SELECT state FROM public.sandboxes WHERE id=:'id'" -v id="$1"; }
e4_resume_post() {
  printf '{}' >"$work/p4/resume.json"
  e2e4_api p4-resume POST "/sandboxes/$1/resume" "$work/p4/resume.json"
}
e4_evidence() {
  local r j
  r=$(e2e2_sql "SELECT error_reason FROM public.sandboxes WHERE id=:'id'" -v id="$1") || r="?"
  j=$(e2e2_sql "SELECT coalesce((SELECT last_error FROM public.jobs WHERE sandbox_id=:'id' AND kind='sandbox.resume'
    ORDER BY created_at DESC LIMIT 1), '')" -v id="$1") || j="?"
  printf 'error_reason=%s resume job last_error=%s\n' "$r" "$j" | e2e_redact | cut -c1-400
}

# e4_wait_archived ID: exactly archived within E2E4_ARCHIVE_LIMIT; error or
# cancelled FAIL at once, anything else is waited out.
e4_wait_archived() {
  local id=$1 i state=""
  for ((i = 0; i < E2E4_ARCHIVE_LIMIT; i++)); do
    state=$("$E2E4_STATE_FN" "$id")
    case $state in
      archived) return 0 ;;
      error | cancelled) e2e_fail "the crashed source is '$state', not archived ($("$E2E4_EVIDENCE_FN" "$id"))" ;;
    esac
    sleep 1
  done
  e2e_fail "the crashed source is '$state' ${E2E4_ARCHIVE_LIMIT}s after its QEMU was killed, want archived"
}

# e4_resume_must_fail ID: the resume must be accepted (2xx); a refusal says
# nothing about the disk and FAILS. Then the state must reach archived or error
# again within E2E4_RESUME_LIMIT and never be ready, idle or running: the guest
# answered if it was, so the damage was no damage.
e4_resume_must_fail() {
  local id=$1 code i state=""
  code=$("$E2E4_RESUME_FN" "$id")
  case $code in
    2??) ;;
    *) e2e_fail "the resume of the damaged source was refused (HTTP $code), so it says nothing about the disk" ;;
  esac
  for ((i = 0; i < E2E4_RESUME_LIMIT; i++)); do
    state=$("$E2E4_STATE_FN" "$id")
    case $state in
      ready | idle | running)
        e2e_fail "the damaged source came back '$state' after the resume: the filesystem damage was no damage" ;;
      cancelled) e2e_fail "the resume of the damaged source ended in '$state'" ;;
      archived | error)
        echo "the resume was accepted (HTTP $code) and ended in state '$state' after ${i}s: $("$E2E4_EVIDENCE_FN" "$id")"
        return 0 ;;
    esac
    sleep 1
  done
  e2e_fail "the accepted resume of the damaged source is still '$state' after ${E2E4_RESUME_LIMIT}s ($("$E2E4_EVIDENCE_FN" "$id"))"
}

# A sandbox whose filesystem was damaged and whose VM crashed is forked from the
# snapshot taken before the damage: the checksummed file is intact in the fork.
stage_p4_fork_older() {
  e2e4_stage "p4-fork-older"
  local sbx dev t_good t_damage snap fork code f_ok state
  sbx=$(e2e2_create e2e-p4-fork)
  e2e2_wait_ready "$sbx" "" 240
  e_fork_guest() { e2e_ok "$B" exec "$sbx" -- "$@"; }
  e_fork_guest bash -c 'head -c 4194304 /dev/urandom >/home/user/good.bin && sha256sum /home/user/good.bin >/home/user/good.sha && sync'
  t_good=$(date +%s)
  sleep 2
  # A stop cuts a generation that holds the file; the resume goes on from it.
  e2e_ok "$B" stop "$sbx" --json
  e2e2_wait_stopped "$sbx"
  e2e_ok "$B" resume "$sbx" --json
  e2e2_wait_ready "$sbx" "" 300
  e2e2_poll 90 e2e3_guest_up "$sbx" || e2e_fail "the resumed sandbox runs no commands within 90s"
  e_fork_guest sha256sum -c /home/user/good.sha
  e_fork_guest findmnt -no SOURCE /
  dev=$(jq -r '.stdout' "$work/logs/last.out" | tr -d '[:space:]') # exec prints JSON when no terminal reads it
  [[ $dev == /dev/* ]] || e2e_fail "the guest's root device is '$dev'"
  sleep 2
  t_damage=$(date +%s)
  # Over the first 32 MiB of the root device: superblock, group descriptors and
  # inode tables. The guest goes on from its caches; the crash ends it.
  e2e_run_rc "$work/logs/damage.out" "$B" exec "$sbx" --timeout 60 -- sudo dd if=/dev/urandom "of=$dev" bs=1M count=32 conv=notrunc,fsync
  echo "damage written (dd exit $E2E_RC); the crash follows"
  e2e3_vm_alive "$sbx" || e2e_fail "no QEMU of $sbx in the node's cgroup"
  e2e3_vm_kill9 "$sbx" || e2e_fail "kill -9 of the sandbox's QEMU"
  # The reaper archives the crashed source; then it must not resume.
  e4_wait_archived "$sbx"
  echo "after the crash the source is archived"
  e4_resume_must_fail "$sbx"
  state=$("$E2E4_STATE_FN" "$sbx")
  echo "the source is '$state' and not usable: forking from the snapshot before the damage"
  # The snapshot is chosen by time: completed, and completedAt (not createdAt) is
  # before the damage, so one that began earlier and was cut after it is never
  # taken. It must have been created after the checksum file.
  code=$(e2e4_api p4-snaps GET "/sandboxes/$sbx/snapshots?sort=asc&limit=100")
  [ "$code" = 200 ] || e2e_fail "list the snapshots: HTTP $code"
  snap=$(jq -r --argjson t "$t_damage" '[.snapshots[] | select(.status == "completed" and .completedAt != null)
    | . + {at: (.completedAt | sub("(\\.[0-9]+)?(Z|[+]00:00)$"; "Z") | fromdateiso8601)}
    | select(.at < $t)] | sort_by(.at) | last | .id // empty' "$work/secrets/p4-snaps.body")
  [ -n "$snap" ] || e2e_fail "no completed snapshot of $sbx finished before the damage"
  jq -e --arg id "$snap" --argjson t "$t_good" '.snapshots[] | select(.id == $id)
    | (.createdAt | sub("(\\.[0-9]+)?(Z|[+]00:00)$"; "Z") | fromdateiso8601) > $t' "$work/secrets/p4-snaps.body" >/dev/null ||
    e2e_fail "the newest snapshot completed before the damage was created before the checksum file: the file is not in it"
  printf '{}' >"$work/p4/fork.json"
  code=$(e2e3_curl p4-fork "${E2E4_EXT_API:-$E2E4_API}/api/bbraft/snapshots/$snap/fork" "header = \"Authorization: Bearer $api_key\"" \
    'header = "Content-Type: application/json"' "data-binary = \"@$work/p4/fork.json\"")
  [ "$code" = 202 ] || e2e_fail "fork from snapshot $snap: HTTP $code: $(head -c 300 "$work/secrets/p4-fork.body" | e2e_redact)"
  fork=$(jq -r '.id // .sandbox.id // empty' "$work/secrets/p4-fork.body")
  [[ $fork == bx_* ]] || e2e_fail "the fork answer has no bx_ id"
  e2e_ids+=("$fork")
  [ "$fork" != "$sbx" ] || e2e_fail "the fork is the source"
  e2e2_wait_ready "$fork" "" 300
  e2e2_poll 90 e2e3_guest_up "$fork" || e2e_fail "the fork runs no commands within 90s"
  e2e_ok "$B" exec "$fork" -- sha256sum -c /home/user/good.sha
  f_ok=$(jq -r '.stdout' "$work/logs/last.out" | tr -d '\n')
  e2e_ok "$B" exec "$fork" -- bash -c 'echo fork-writes-fine >/home/user/after.txt && sync'
  echo "fork $fork of snapshot $snap (the newest from before the damage, newer than the file): $f_ok"
  e2e2_delete "$fork"
  e2e2_delete "$sbx"
  e2e_pass
}

# shellcheck disable=SC2317 # "exit" runs only when the script is not sourced
if [ "${E2E_P4_LIB:-}" = 1 ]; then return 0 2>/dev/null || exit 0; fi
e2e3_main
exit "$e2e3_failures"
