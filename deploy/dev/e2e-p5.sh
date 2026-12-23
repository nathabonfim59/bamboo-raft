#!/usr/bin/env bash
# Phase 5 end-to-end, the exit part: every new sandbox has a machine id and a
# hostname of its own, a create from the warm pool is ready in under a second,
# a pool VM of an old image is never handed out, a memory stop resumes the very
# processes it stopped, a detached command's output reads back byte for byte
# across it, every refusal of a memory snapshot ends in a clean disk boot with
# its reason, and no planted secret is in a Postgres dump, a log or the object
# store. Milestone 4 of Phase 5 (part B) passes when this script does.
#
# Run it from the repository root, only on a THROWAWAY KVM host, like
# e2e-p4.sh, whose set-up, runner, helpers, teardown and secret scan it reuses
# (it sources e2e-p4.sh as a library, and through it e2e-p3.sh and the rest):
#
#   BBRAFT_TEST_DATABASE_URL=postgres://... bash deploy/dev/e2e-p5.sh
#
# Needs what e2e-p4.sh needs, pg_dump, and a node and guest image of Phase 5
# (image v5 or newer). A node or a server without what follows fails p5-prepare
# with a message that names what is missing:
#
# - The node reports assign, environment and command_output, and
#   memory_snapshots, which it does only with -node.memory-snapshots-max above
#   0 and a memory helper that can lock its pages. Node a's unit is rendered by
#   the role with bbraft_node_memory_snapshots_max E2E5_NODE_MEMORY_MAX (20 GiB:
#   a suspend needs the guest's RAM plus 256 MiB free under the budget, so four
#   small guests), so the run proves the role's flag, lock limit and capability
#   together. The role refuses the budget on a host with plain swap; the script
#   tells the role the host has none when /proc/swaps lists none.
# - A pool VM gets its machine id at its CreateVM, with the id and machine id of
#   the sandbox that will take it (which the sandbox inherits from the pool row);
#   AssignVM only sets the hostname. So in every sandbox, taken or booted,
#   /etc/machine-id equals sandboxes.machine_id and the hostname is bx-<id>.
# - vm.json of a VM keeps its "image". A second image version works when its
#   directory is named after its manifest id and -node.default-image names it;
#   Info.default_image is the configured one (p5-pool-stale relies on both).
# - A memory resume keeps the guest's pids and boot id, and a detached command
#   and its output journal go on across it.
# - Free-page reporting (the balloon) is in the node and image v5 but not proven
#   on KVM yet: p5-memory-resume prints whether the guest has the balloon driver
#   bound and the file size against the memory in use, and does not fail on it.
#
# The server runs as six processes, one per role (api, lifecycle, nodehub, edge,
# webhooks, logs), every one with these flags on top of e2e-p4.sh's:
#
#   -pool.size default=2 -pool.max-age 30m -pool.interval 2s
#   -lifecycle.memory-snapshots=true
#
# A stage that needs another setting (the memory setting off, a short
# -lifecycle.memory-expiry, the pool drained) restarts the api and lifecycle
# roles with it and puts the run's flags back when it ends, failed or not.
#
# Stages, each ending in one PASS or FAIL line:
#
#   set-up (a failure stops the run):
#     preflight build image helpers+baseline services node p4-prepare p5-prepare
#   features (a failure is counted and the run goes on):
#     p5-machine-id      two creates (one from the pool, one booted), a fork and
#                        a stop and resume: /etc/machine-id and the hostname in
#                        each; the three sandboxes differ, the resume keeps its
#                        own, each equals the server's row, the hostname is bx-<id>
#     p5-pool-create     10 creates of the pooled type, each from a ready pool VM:
#                        POST to ready, median and max printed, max under 1 s;
#                        the pool is back at its target after; a create with a
#                        hosted port takes no pool VM and is still right
#     p5-pool-stale      the node's default image changes: bbraft-server pool
#                        status counts the old pool VMs stale, a create does not
#                        get one (its VM is on the new image), they are replaced
#     p5-memory-resume   a process with a counter in RAM: after stop --memory and
#                        resume it is the same process with its counter going on,
#                        lastResume memory; resume and disk boot times printed
#     p5-memory-detached a detached command writes a known stream across a memory
#                        stop: suspendedCommands lists it, /api/v1 says running,
#                        and the output reads back with no gap and no repeat
#     p5-memory-refusals a disk boot with its reason for each: another machine
#                        type, another env, resume --from-disk, the environment
#                        deleted while stopped, an expired snapshot; with the
#                        setting off a suspend is 409 and writes nothing
#     p5-secret-scan     a planted env value is in no pg_dump (with and without
#                        the snapshot row), log, journal or object of the store,
#                        raw, hex or base64; the sealed key is only in
#                        memory_snapshots, and gone after the erase; a value
#                        written plainly on purpose is found (mutation control)
#     p5-pool-drain      the pool set to 0: every pool VM is deleted, so that
#                        the teardown proves no reservation is left
#     secret-scan        as in e2e-p4.sh: no secret of the run in any log
#   delete-all+leaks
#
# Node disk and node memory scans of the memory file (design D6, the helper
# process) are part A's KVM tests, not this script's.
#
# What each stage compares is printed by the stage: times in ms, ids, counts,
# sizes and SHA-256; never a planted value or a key. A time is measured by this
# script, from before the request until GET /api/v1/sandboxes/{id} first says
# ready, idle or running, polled every E2E5_POLL_S seconds.
#
# The exit status is the number of FAIL lines (0 means E2E PASS, printed only
# after a teardown without leaks). Environment: E2E_OUT (default
# ~/.cache/bamboo-raft/p5), E2E_REUSE_IMAGE=1, E2E_BREAK=<stage>,
# E2E_ONLY=<stage>,<stage> (only these features; the set-up, p5-pool-drain,
# secret-scan and the teardown always run) and E2E_REQUIRE_ALL=1 (accepted for
# the other scripts' sake: no stage here is ever skipped, so it changes nothing)
# and E2E5_NODE_MEMORY_MAX (node a's bbraft_node_memory_snapshots_max, 20 GiB).
#
# Rules kept here: idle stand-ins only (a counter that sleeps, outputgen at a
# rate, sleep); every wait has a time limit and a message that says what it
# waited for; a stage that could not run is a FAIL, never a skip; a process is
# killed by the id this script recorded; no key, token or planted value reaches
# argv, the log or the output (curl and psql read them from 0600 files, the
# searches from pattern files), and every planted value is on the list of the
# final secret scan.#
# Stage bounds, seconds (e2e-p5.sh, set-up included). Worst case, every wait at its limit; a run takes a fraction.
# Derived by reading each stage: the sum of the time limits written in its code (polls, wait_ready,
# timeout, max-time, sleep, wait_for), 300 s for each create/start/stop/snapshot/run/delete without
# a limit of its own and 60 s for any other CLI call; helpers a stage uses are counted where they sit in
# the file; limits kept in variables were read from their definition and added by hand (see below);
# a stage with less than 120 s is raised to 120; each bound is rounded up to 60. A step with no limit
# in the code (builds, the image, the dogfood check) gets an allowance, marked *.
#   preflight 120*, build 900*, image 1800*, helpers 300*, services 300, p4-tokens 120, node 420, p4-prepare 120
#   p5-prepare 120, p5-machine-id 1020, p5-pool-create 1500, p5-pool-stale 780, p5-memory-resume 540
#   p5-memory-detached 480, p5-memory-refusals 1380, p5-secret-scan 660, p5-pool-drain 120, p4-secret-scan 120
#   delete-all+leaks 420
#   total of the stages above: 11220 s

set -euo pipefail
set -E

E2E_OUT=${E2E_OUT:-$HOME/.cache/bamboo-raft/p5}
export E2E_OUT
e2e5_here=$(dirname -- "${BASH_SOURCE[0]}")
# e2e-p4.sh would read E2E_ONLY with its own stage names: it gets none, and the
# choice is made below with this script's names.
e2e5_only=${E2E_ONLY:-}
unset E2E_ONLY
# shellcheck source=deploy/dev/e2e-p4.sh
E2E_P4_LIB=1 source "$e2e5_here/e2e-p4.sh"

# ---------------------------------------------------------------------------
# Constants and state.
# ---------------------------------------------------------------------------
E2E5_POOL_TYPE=default          # the pooled machine type
E2E5_POOL_TARGET=2              # pool VMs of it
E2E5_POOL_SIZE="$E2E5_POOL_TYPE=$E2E5_POOL_TARGET"
E2E5_POOL_MAX_AGE=30m           # no pool VM is replaced for age during the run
E2E5_POOL_INTERVAL=2s           # the pool's loop
E2E5_MEM=true                   # -lifecycle.memory-snapshots
E2E5_MEM_EXPIRY=72h             # -lifecycle.memory-expiry (its default)
E2E5_SHORT_EXPIRY=40s           # p5-memory-refusals: the expiry case
E2E5_CREATES=10                 # p5-pool-create
E2E5_POOL_GOAL_MS=1000          # design section 12: a create from the pool
E2E5_RESUME_GOAL_MS=1000        # design section 8: a memory resume of a small guest
E2E5_RESUME_GOAL_USED_MIB=512   # ... with at most this much in use
E2E5_POLL_S=0.05                # the poll of a timed wait
E2E5_REFILL_S=300               # the pool is back at its target within
E2E5_GUEST_LOOP=/home/user/e2e5-loop.sh
E2E5_STREAM_SPEC="-n 1048576 -write 4096 -rate 32768" # 2 MiB over both streams in 64 s
# Node a's memory snapshot budget in bytes: four small guests (4 GiB + 256 MiB
# each). The role renders it (stage_p3_node reads E2E3_NODE_A_VARS), with the
# host's swap as /proc/swaps shows it: none, or plain, which the role refuses.
E2E5_NODE_MEMORY_MAX=${E2E5_NODE_MEMORY_MAX:-21474836480}
[[ $E2E5_NODE_MEMORY_MAX =~ ^[1-9][0-9]*$ ]] || { echo "E2E5_NODE_MEMORY_MAX must be a byte count above 0" >&2; exit 2; }
e2e5_swap=plain
[ "$(awk 'NR > 1' /proc/swaps | wc -l)" != 0 ] || e2e5_swap=none
E2E3_NODE_A_VARS=$(jq -cn --argjson max "$E2E5_NODE_MEMORY_MAX" --arg swap "$e2e5_swap" \
  '{bbraft_node_memory_snapshots_max: $max, bbraft_node_swap: $swap}')

E2E3_SERVER_FLAGS+=(-pool.size -pool.max-age -pool.interval -lifecycle.memory-snapshots -lifecycle.memory-expiry)
E2E5_SETUP_STAGES=(stage_p3_preflight stage_p3_build stage_image stage_helpers
  stage_p3_services stage_p3_node stage_p4_prepare stage_p5_prepare)
E2E5_STAGES=(
  stage_p5_machine_id stage_p5_pool_create stage_p5_pool_stale
  stage_p5_memory_resume stage_p5_memory_detached stage_p5_memory_refusals
  stage_p5_secret_scan stage_p5_pool_drain stage_p4_secret_scan
)

# e2e5_pick LIST prints the stage functions of a comma or space separated list
# of stage names (p5-machine-id or machine-id), in the order of E2E5_STAGES.
# p5-pool-drain and secret-scan always run. An unknown name is an error: a run
# that tests nothing must not pass.
e2e5_pick() {
  local name fn wanted=" " s
  for name in ${1//,/ }; do
    fn=${name#p5-} fn=stage_p5_${fn//-/_}
    [ "$name" != secret-scan ] || fn=stage_p4_secret_scan
    [[ " ${E2E5_STAGES[*]} " == *" $fn "* ]] || { echo "E2E_ONLY: there is no stage '$name'" >&2; return 1; }
    wanted="$wanted$fn "
  done
  [ "$wanted" != " " ] || { echo "E2E_ONLY names no stage" >&2; return 1; }
  for s in "${E2E5_STAGES[@]}"; do
    case $s in stage_p5_pool_drain | stage_p4_secret_scan) printf '%s\n' "$s"; continue ;; esac
    if [[ $wanted == *" $s "* ]]; then printf '%s\n' "$s"; fi
  done
}

E2E3_SETUP_STAGES=("${E2E5_SETUP_STAGES[@]}")
E2E3_STAGES=("${E2E5_STAGES[@]}")
if [ -n "$e2e5_only" ]; then
  e2e5_picked=$(e2e5_pick "$e2e5_only") || exit 2
  mapfile -t E2E3_STAGES <<<"$e2e5_picked"
fi

# The pool and memory flags join the ones every role gets.
eval "$(declare -f e2e3_server_flags | sed '1s/^e2e3_server_flags/e2e5_server_flags_p4/')"
e2e3_server_flags() {
  e2e5_server_flags_p4
  e2e3_flags+=(-pool.size "$E2E5_POOL_SIZE" -pool.max-age "$E2E5_POOL_MAX_AGE" -pool.interval "$E2E5_POOL_INTERVAL"
    "-lifecycle.memory-snapshots=$E2E5_MEM" -lifecycle.memory-expiry "$E2E5_MEM_EXPIRY")
}

e2e5_stage() {
  e2e_stage "$1"
  echo "server: -pool.size $E2E5_POOL_SIZE -pool.max-age $E2E5_POOL_MAX_AGE -pool.interval $E2E5_POOL_INTERVAL -lifecycle.memory-snapshots=$E2E5_MEM -lifecycle.memory-expiry $E2E5_MEM_EXPIRY"
  e2e4_leftovers
}

# ---------------------------------------------------------------------------
# Server flags of a stage.
# ---------------------------------------------------------------------------
# e2e5_reflag ROLE... restarts the roles with the E2E5_* settings as they are
# now (kill -9 and start, as other stages restart roles).
e2e5_reflag() {
  local role
  e2e3_server_flags
  for role in "$@"; do
    e2e4_role_kill9 "$role"
    e2e3_role_start "$role"
  done
  e2e2_poll 90 e2e3_roles_up || e2e_fail "the roles do not answer within 90s of the restart of $*"
  echo "restarted $* with -lifecycle.memory-snapshots=$E2E5_MEM -lifecycle.memory-expiry $E2E5_MEM_EXPIRY -pool.size ${E2E5_POOL_SIZE:-<empty>}"
}

# e2e5_flags_back puts the run's settings back and restarts api and lifecycle
# with them when a stage changed them. For an EXIT trap: it never fails.
e2e5_flags_back() {
  [ -f "$work/p5/flags.changed" ] || return 0
  E2E5_MEM=true E2E5_MEM_EXPIRY=72h E2E5_POOL_SIZE="$E2E5_POOL_TYPE=$E2E5_POOL_TARGET"
  if (e2e5_reflag api lifecycle) >/dev/null 2>&1; then
    rm -f "$work/p5/flags.changed"
    echo "api and lifecycle run with the run's flags again"
  else
    echo "api and lifecycle could not be restarted with the run's flags; starting what is missing"
    e2e3_roles_restore
  fi
}
e2e5_flags_set() { # MEM EXPIRY: api and lifecycle with these
  E2E5_MEM=$1 E2E5_MEM_EXPIRY=$2
  : >"$work/p5/flags.changed"
  e2e5_reflag api lifecycle
}

# ---------------------------------------------------------------------------
# Sandboxes and the API.
# ---------------------------------------------------------------------------
e2e5_ms() { echo $(($(date +%s%N) / 1000000)); }

# e2e5_body NAME JSON writes a request body (0600) and prints its path.
e2e5_body() {
  local f=$work/secrets/p5-$1.json
  (umask 077; printf '%s' "$2" >"$f")
  printf '%s\n' "$f"
}

# e2e5_state ID prints the state GET /api/v1/sandboxes/{id} answers, or http-N.
e2e5_state() {
  local code
  code=$(e2e4_api p5-view GET "/sandboxes/$1")
  [ "$code" = 200 ] || { echo "http-$code"; return 0; }
  jq -r '.sandbox.state // "none"' "$work/secrets/p5-view.body"
}

# e2e5_until_up ID T0_MS SECONDS prints the ms from T0 until the sandbox is
# ready, idle or running. error and cancelled fail it at once.
e2e5_until_up() {
  local id=$1 t0=$2 secs=$3 st="" end
  end=$((t0 + secs * 1000))
  while [ "$(e2e5_ms)" -lt "$end" ]; do
    st=$(e2e5_state "$id")
    case $st in
      ready | idle | running) echo $(($(e2e5_ms) - t0)); return 0 ;;
      error | cancelled) e2e_fail "$id became '$st' on the way to ready ($(e4_evidence "$id"))" ;;
    esac
    sleep "$E2E5_POLL_S"
  done
  e2e_fail "$id is '$st' ${secs}s after the request, not ready"
}

# e2e5_create NAME JSON prints the id of an accepted create (202).
e2e5_create() {
  local f
  f=$(e2e5_body "create-$1" "$2")
  e2e4_new "$api_key" "p5-$1" "$f"
}

# e2e5_new NAME TYPE [EXTRA_JSON] prints the id of a sandbox that runs commands.
e2e5_new() {
  local id x=${3:-}
  [ -n "$x" ] || x='{}'
  id=$(e2e5_create "$1" "$(jq -cn --arg n "e2e5-$1" --arg t "$2" --argjson x "$x" '{type: $t, ttlSeconds: 7200, name: $n} + $x')")
  e2e4_up "$api_key" "$id"
  printf '%s\n' "$id"
}

e2e5_in() { e2e4_in "$api_key" "$@"; } # ID CMD...: its standard output
e2e5_boot_id() { e2e5_in "$1" cat /proc/sys/kernel/random/boot_id | tr -d '\n'; }

# e2e5_ident ID prints "MACHINE_ID HOSTNAME" as the guest has them.
e2e5_ident() {
  # shellcheck disable=SC2016 # expanded in the guest
  e2e5_in "$1" bash -c 'printf "%s %s\n" "$(tr -d "\n" </etc/machine-id)" "$(hostname)"'
}

# e2e5_ident_ok ID WHERE prints the machine id after checking it against the
# server's row and the hostname against the id.
e2e5_ident_ok() {
  local id=$1 where=$2 mid host row
  read -r mid host < <(e2e5_ident "$id")
  [[ $mid =~ ^[0-9a-f]{32}$ ]] && [ "$mid" != 00000000000000000000000000000000 ] ||
    e2e_fail "$where ($id): /etc/machine-id is '$mid', not 32 lowercase hex digits"
  [ "$host" = "${id//_/-}" ] || e2e_fail "$where ($id): the hostname is '$host', want ${id//_/-}"
  row=$(e2e2_sql "SELECT coalesce(machine_id, '') FROM public.sandboxes WHERE id=:'id'" -v id="$id")
  [ "$row" = "$mid" ] || e2e_fail "$where ($id): the guest's machine id is not the one the server chose (${row:-none})"
  printf '%s\n' "$mid"
}

# e2e5_suspend ID: the memory stop, until the sandbox is archived and its memory
# kept. Prints the size in bytes.
e2e5_suspend() {
  local id=$1 i st size
  e2e4_xcall "$api_key" 202 p5-suspend POST "/sandboxes/$id/suspend" "$(e2e5_body suspend '{}')"
  e2e2_poll 300 e2e2_state_is "$id" archived || e2e_fail "$id is not archived within 300s of the suspend (now $(e4_state_of "$id"))"
  for ((i = 0; i < 120; i++)); do
    e2e5_mem "$id"
    st=$(jq -r '.memory.state // "none"' "$work/secrets/p5-mem.body")
    [ "$st" != kept ] || break
    [ "$st" != none ] || e2e_fail "$id stopped without its memory: refused $(jq -c '.refused' "$work/secrets/p5-mem.body")"
    sleep 1
  done
  [ "$st" = kept ] || e2e_fail "the memory of $id is '$st' 120s after the stop, not kept"
  size=$(jq -r '.memory.sizeBytes // 0' "$work/secrets/p5-mem.body")
  [[ $size =~ ^[0-9]+$ ]] && [ "$size" -gt 0 ] || e2e_fail "the kept memory of $id has no size ($size)"
  printf '%s\n' "$size"
}

e2e5_mem() { e2e4_xcall "$api_key" 200 p5-mem GET "/sandboxes/$1/memory"; } # ID: into p5-mem.body
e2e5_mem_is() { # ID JQ_FILTER: the memory view satisfies it now
  e2e5_mem "$1" >/dev/null 2>&1 && jq -e "$2" "$work/secrets/p5-mem.body" >/dev/null
}
e2e5_mem_say() { jq -c '{memory: (.memory | if . then {state, sizeBytes} else null end), lastResume, refused}' "$work/secrets/p5-mem.body" 2>/dev/null; }

# e2e5_resume ID JSON: POST resume (202) and prints the ms until it is up.
e2e5_resume() {
  local f t0
  f=$(e2e5_body resume "$2")
  t0=$(e2e5_ms)
  e2e4_call "$api_key" 202 p5-resume POST "/sandboxes/$1/resume" "$f"
  printf '%s %s\n' "$t0" "$(e2e5_ms)" >"$work/p5/resume.times"
  e2e5_until_up "$1" "$t0" 300
}

# e2e5_resume_diag ID MS (E2E5_RESUME_DIAG=1 only; it changes nothing): where
# the last e2e5_resume's MS went, in ms after its POST: the 202, the resume
# job's created_at and updated_at (its end), the node's journal lines and the
# lifecycle role's log lines about ID, and the cost of one state poll.
e2e5_resume_diag() {
  local id=$1 ms=$2 t0 acc row p0 jc ju ja js
  [ "${E2E5_RESUME_DIAG:-}" = 1 ] || return 0
  read -r t0 acc <"$work/p5/resume.times"
  echo "RESUME-DIAG $id: POST at 0, 202 at $((acc - t0)) ms, ready seen at $ms ms (poll every ${E2E5_POLL_S}s)"
  row=$(e2e2_sql "SELECT round(extract(epoch FROM created_at) * 1000)::bigint || ',' || round(extract(epoch FROM updated_at) * 1000)::bigint
      || ',' || attempts || ',' || state FROM public.jobs WHERE sandbox_id = :'id' AND kind = 'sandbox.resume'
      ORDER BY created_at DESC LIMIT 1" -v id="$id") || row=
  IFS=, read -r jc ju ja js <<<"$row"
  [ -z "$jc" ] || echo "RESUME-DIAG job: created $((jc - t0)) ms, last update $((ju - t0)) ms, attempts $ja, state $js"
  e2e_priv journalctl --no-pager -o short-unix -u "${_e2e_node_service:?}" --since "@$((t0 / 1000 - 1))" 2>/dev/null |
    grep -F -- "$id" | awk -v t0="$t0" '{
      m = "?"
      if (match($0, /msg="[^"]*"/) || match($0, /msg=[^ ]+/)) m = substr($0, RSTART, RLENGTH)
      print "RESUME-DIAG node " (int($1 * 1000) - t0) " ms: " m
    }' | sed -n 1,30p | e2e_redact || true
  jq -r --arg id "$id" --argjson t0 "$t0" 'select(tostring | contains($id)) |
      "RESUME-DIAG lifecycle \(((.time | sub("\\.[0-9]+Z$"; "Z") | fromdate) * 1000 + ((.time | capture("\\.(?<f>[0-9]{3})").f | tonumber)) - $t0)) ms: \(.msg)"' \
    "$work/logs/server-lifecycle.log" 2>/dev/null | awk '$3 + 0 >= -1000' | sed -n 1,30p | e2e_redact || true
  p0=$(e2e5_ms); e2e5_state "$id" >/dev/null; echo "RESUME-DIAG one state poll: $(($(e2e5_ms) - p0)) ms"
}

# e2e5_disk_boot ID BOOT_BEFORE REASON DURING WHAT: the last resume booted the
# disk, the guest's boot id changed, no memory is left, and refused says why.
e2e5_disk_boot() {
  local id=$1 before=$2 reason=$3 during=$4 what=$5 after
  e2e2_poll 90 e2e4_answers "$api_key" "$id" || e2e_fail "$what: $id runs no commands within 90s of the resume"
  e2e5_mem "$id"
  jq -e --arg r "$reason" --arg d "$during" '.memory == null and .lastResume.restoredFrom == "disk"
      and .refused.reason == $r and .refused.during == $d' "$work/secrets/p5-mem.body" >/dev/null ||
    e2e_fail "$what: want a disk boot with refused $reason during $during, GET memory says $(e2e5_mem_say)"
  after=$(e2e5_boot_id "$id")
  [ -n "$after" ] && [ "$after" != "$before" ] || e2e_fail "$what: the boot id did not change: the guest was not booted from its disk"
  echo "$what: disk boot, refused $reason during $during, boot id changed"
}

# ---------------------------------------------------------------------------
# The warm pool.
# ---------------------------------------------------------------------------
# e2e5_pool_status writes bbraft-server pool status -json to p5/pool.json.
e2e5_pool_status() {
  "$repo/bin/bbraft-server" pool status -json -database.url-file "$work/secrets/database-url" \
    -pool.size "$E2E5_POOL_SIZE" -pool.max-age "$E2E5_POOL_MAX_AGE" >"$work/p5/pool.json" 2>"$work/p5/pool.err"
}
# e2e5_pool_n FIELD: that count of node a's pool of the pooled type (0 without a row).
e2e5_pool_n() {
  jq -r --arg n "$(e2e2_node_id a)" --arg t "$E2E5_POOL_TYPE" --arg f "$1" \
    '[.pools[]? | select(.node == $n and .machineType == $t) | .[$f]] | add // 0' "$work/p5/pool.json"
}
e2e5_pool_say() {
  printf 'pool of %s on node a: creating %s ready %s stale %s taken %s deleting %s (target %s)\n' "$E2E5_POOL_TYPE" \
    "$(e2e5_pool_n creating)" "$(e2e5_pool_n ready)" "$(e2e5_pool_n stale)" "$(e2e5_pool_n taken)" "$(e2e5_pool_n deleting)" \
    "$(jq -r --arg t "$E2E5_POOL_TYPE" '.targets[$t] // "?"' "$work/p5/pool.json")"
}
# e2e5_pool_full: ready at the target, none of them stale.
e2e5_pool_full() {
  e2e5_pool_status || return 1
  [ "$(e2e5_pool_n ready)" -ge "$E2E5_POOL_TARGET" ] && [ "$(e2e5_pool_n stale)" = 0 ]
}
e2e5_pool_has_ready() { e2e5_pool_status && [ "$(e2e5_pool_n ready)" -ge 1 ] && [ "$(e2e5_pool_n stale)" = 0 ]; }
e2e5_pool_stale_ge() { e2e5_pool_status && [ "$(e2e5_pool_n stale)" -ge "$1" ]; }
e2e5_pool_empty() { # no pool row of any state but taken
  [ "$(e2e2_sql "SELECT count(*) FROM public.pool_vms WHERE state <> 'taken'")" = 0 ]
}
# e2e5_ready_ids prints the ids of node a's ready pool VMs of the pooled type,
# comma separated (e2e2_sql deletes every blank of its answer). It fails on an
# answer that is not such a list, so no membership test below can pass on a
# list that went wrong.
e2e5_ready_ids() {
  local ids
  ids=$(e2e2_sql "SELECT coalesce(string_agg(id, ',' ORDER BY id), '') FROM public.pool_vms
    WHERE state = 'ready' AND machine_type = :'t' AND node_id = :'n'" -v t="$E2E5_POOL_TYPE" -v n="$(e2e2_node_id a)") || return 1
  [[ $ids =~ ^(bx_[a-z0-9]+(,bx_[a-z0-9]+)*)?$ ]] || { echo "the ready pool VMs are not a list of ids: '$ids'" >&2; return 1; }
  printf '%s\n' "$ids"
}
# e2e5_in_list ID LIST: ID is one of the comma separated LIST.
e2e5_in_list() { [[ ",$2," == *",$1,"* ]]; }
e2e5_wait_pool_full() { # SECONDS WHAT
  e2e2_poll "$1" e2e5_pool_full || { e2e5_pool_status || true; e2e_fail "$2: the pool is not at its target within ${1}s: $(e2e5_pool_say)"; }
}

# ---------------------------------------------------------------------------
# Set-up.
# ---------------------------------------------------------------------------
stage_p5_prepare() {
  e2e5_stage "p5-prepare"
  local f
  mkdir -p "$work/p5"
  chmod 700 "$work/p5"
  f=$("$repo/bin/bbraft-node" -h 2>&1 || true)
  grep -q -- -node.memory-snapshots-max <<<"$f" ||
    e2e_fail "bbraft-node has no -node.memory-snapshots-max: merge part A of Phase 5 first"
  f=$(e2e5_default_image)
  [[ $f =~ ^[a-z0-9][a-z0-9._-]{0,57}$ ]] || e2e_fail "node a reports the default image '$f'"
  printf '%s\n' "$f" >"$work/p5/image.first"
  e2e_priv grep -q -- -node.memory-snapshots-max "$_e2e_node_unit_path" ||
    e2e_fail "the role rendered node a's unit without -node.memory-snapshots-max (E2E3_NODE_A_VARS: $E2E3_NODE_A_VARS)"
  for f in assign memory_snapshots environment command_output; do
    e2e2_poll 60 e5_feature "$f" ||
      e2e_fail "the node does not report $f within 60s (it reports: $(e2e3_node_features); its memory log: $(e5_node_memory_log)): merge part A of Phase 5 (warm pool and memory snapshots) first"
  done
  echo "node a: $(e5_node_memory_log)"
  for f in /suspend: /memory:; do
    grep -q "/sandboxes/{sandboxId}$f" "$repo/api/bbraft-ext.yaml" ||
      e2e_fail "api/bbraft-ext.yaml has no /sandboxes/{sandboxId}$f: the memory snapshot routes are not in this build"
  done
  command -v pg_dump >/dev/null || e2e_fail "pg_dump is not installed"
  e2e5_pool_status || e2e_fail "bbraft-server pool status -json failed: $(head -c 300 "$work/p5/pool.err" | e2e_redact)"
  jq -e --arg t "$E2E5_POOL_TYPE" --argjson n "$E2E5_POOL_TARGET" '.targets[$t] == $n' "$work/p5/pool.json" >/dev/null ||
    e2e_fail "pool status does not show the target $E2E5_POOL_SIZE: $(head -c 300 "$work/p5/pool.json")"
  e2e5_wait_pool_full 600 "after the start"
  e2e5_pool_say
  echo "node features: $(e2e3_node_features); the pool is full"
  e2e_pass
}
e5_feature() { case ,$(e2e3_node_features), in *",$1,"*) return 0 ;; *) return 1 ;; esac; }
# e5_node_memory_log prints the node's last line about its memory snapshots
# (on, with its key id and budget, or off, with the helper's error), redacted.
e5_node_memory_log() {
  local l
  l=$(e2e_priv journalctl --no-pager -o cat -n 5000 -u "${_e2e_node_service:?}" 2>/dev/null |
    grep -E 'node: memory (snapshots on|key pair unavailable)|memory helper returned' | tail -n 1 | cut -c1-400 | e2e_redact) || true
  printf '%s\n' "${l:-no memory line in its journal}"
}

# ---------------------------------------------------------------------------
# p5-machine-id
# ---------------------------------------------------------------------------
stage_p5_machine_id() {
  e2e5_stage "p5-machine-id"
  local a b fork ma mb mf ma2 code f
  a=$(e2e5_new mid-a "$E2E5_POOL_TYPE")
  b=$(e2e5_new mid-b small)
  ma=$(e2e5_ident_ok "$a" "create of $E2E5_POOL_TYPE")
  mb=$(e2e5_ident_ok "$b" "create of small")
  f=$(e2e5_body fork '{}')
  code=$(e2e4_api p5-fork POST "/sandboxes/$a/fork" "$f")
  [ "$code" = 202 ] || e2e_fail "fork of $a: HTTP $code: $(head -c 300 "$work/secrets/p5-fork.body" | e2e_redact)"
  fork=$(jq -r '.sandbox.id // .id // empty' "$work/secrets/p5-fork.body")
  [[ $fork == bx_* ]] || e2e_fail "the fork answer has no bx_ id"
  e2e4_up "$api_key" "$fork"
  mf=$(e2e5_ident_ok "$fork" "fork")
  [ "$ma" != "$mb" ] || e2e_fail "the two creates have the same machine id"
  [ "$mf" != "$ma" ] || e2e_fail "the fork has its source's machine id"
  [ "$mf" != "$mb" ] || e2e_fail "the fork has the other create's machine id"
  echo "three machine ids, all different, each the server's: $a ${ma:0:8}..., $b ${mb:0:8}..., fork $fork ${mf:0:8}..."
  e2e4_stopped "$a"
  e2e5_resume "$a" '{}' >/dev/null
  e2e2_poll 90 e2e4_answers "$api_key" "$a" || e2e_fail "$a runs no commands within 90s of the resume"
  ma2=$(e2e5_ident_ok "$a" "after stop and resume")
  [ "$ma2" = "$ma" ] || e2e_fail "$a has another machine id after stop and resume"
  echo "after stop and resume $a keeps its machine id and hostname ${a//_/-}"
  e2e2_delete "$fork"
  e2e2_delete "$b"
  e2e2_delete "$a"
  e2e_pass
}

# ---------------------------------------------------------------------------
# p5-pool-create
# ---------------------------------------------------------------------------
stage_p5_pool_create() {
  e2e5_stage "p5-pool-create"
  local i id ms ready f med max n mid host url t0
  local -a times=()
  e2e5_wait_pool_full "$E2E5_REFILL_S" "before the creates"
  f=$(e2e5_body pooled "$(jq -cn --arg t "$E2E5_POOL_TYPE" '{type: $t, ttlSeconds: 7200}')")
  for ((i = 1; i <= E2E5_CREATES; i++)); do
    e2e2_poll "$E2E5_REFILL_S" e2e5_pool_has_ready ||
      e2e_fail "create $i: no ready pool VM within ${E2E5_REFILL_S}s: $(e2e5_pool_say)"
    ready=$(e2e5_ready_ids) || e2e_fail "create $i: read the ready pool VMs"
    t0=$(e2e5_ms)
    id=$(e2e4_new "$api_key" p5-pooled "$f")
    ms=$(e2e5_until_up "$id" "$t0" 300)
    e2e5_in_list "$id" "$ready" || e2e_fail "create $i ($id) did not take one of the ready pool VMs ($ready): the time is a boot's"
    e2e2_poll 90 e4_answers_any "$id" || e2e_fail "create $i ($id) runs no commands within 90s of being ready"
    e2e5_ident_ok "$id" "create $i from the pool" >/dev/null
    times+=("$ms")
    echo "create $i: $id from the pool, POST to ready ${ms} ms"
    e2e2_delete "$id"
  done
  n=${#times[@]}
  read -r med max < <(printf '%s\n' "${times[@]}" | sort -n | awk '{ v[NR] = $1 } END { m = (NR % 2) ? v[(NR + 1) / 2] : int((v[NR / 2] + v[NR / 2 + 1]) / 2); print m, v[NR] }')
  echo "$n creates from the pool: median ${med} ms, max ${max} ms (goal: max under $E2E5_POOL_GOAL_MS ms)"
  t0=$(e2e5_ms)
  e2e5_wait_pool_full "$E2E5_REFILL_S" "after the creates"
  echo "the pool was back at $E2E5_POOL_TARGET ready $((($(e2e5_ms) - t0) / 1000)) s after the last create: $(e2e5_pool_say)"

  # A create with a hosted port never takes a pool VM, and is right all the same.
  ready=$(e2e5_ready_ids) || e2e_fail "read the ready pool VMs before the create with a hosted port"
  f=$(e2e5_body hosted "$(jq -cn --arg t "$E2E5_POOL_TYPE" '{type: $t, ttlSeconds: 7200, hostedPorts: [{port: 8000}]}')")
  t0=$(e2e5_ms)
  id=$(e2e4_new "$api_key" p5-hosted "$f")
  url=$(jq -r '[.. | objects | .url? // empty | select(type == "string" and test("^https://"))] | first // empty' "$work/secrets/p5-hosted.body")
  ms=$(e2e5_until_up "$id" "$t0" 300)
  ! e2e5_in_list "$id" "$ready" || e2e_fail "the create with a hosted port ($id) took a pool VM"
  e2e2_poll 90 e4_answers_any "$id" || e2e_fail "the create with a hosted port ($id) runs no commands within 90s"
  read -r mid host < <(e2e5_ident "$id")
  e2e5_ident_ok "$id" "the create with a hosted port" >/dev/null
  [ -n "$url" ] || e2e_fail "the create with a hosted port answered no https URL for it"
  echo "a create with a hosted port: $id, booted (no pool VM), ready in ${ms} ms, hostname $host, its own machine id, a URL for port 8000"
  : "$mid"
  e2e2_delete "$id"
  [ "$max" -lt "$E2E5_POOL_GOAL_MS" ] || e2e_fail "the slowest create from the pool took $max ms, not under $E2E5_POOL_GOAL_MS ms (median $med ms)"
  e2e_pass
}
e4_answers_any() { e2e4_answers "$api_key" "$1"; }

# ---------------------------------------------------------------------------
# p5-pool-stale
# ---------------------------------------------------------------------------
# The node's default image is changed the way an operator changes it: a second
# image version in the image directory (a copy of the first under another id:
# the manifest names no host path and its digests stay right) and the node
# restarted with -node.default-image naming it, through a drop-in of systemd in
# /run like e2e-p4-env.sh's. The undo puts the first back, waits until the pool
# has none of the copy's VMs and removes the copy.
e2e5_image_root() { printf '%s\n' "${_e2e_node_image_root:?the node helper did not say where its images are}"; }
e2e5_dropin() { printf '/run/systemd/system/%s.service.d\n' "$_e2e_node_service"; }
e2e5_default_image() { e2e2_sql "SELECT default_image FROM public.nodes WHERE id=:'id'" -v id="$(e2e2_node_id a)"; }
e2e5_default_is() { [ "$(e2e5_default_image)" = "$1" ]; }

# e2e5_node_exec OLD NEW < UNIT prints a drop-in whose ExecStart is the unit's
# with -node.default-image OLD changed to NEW (when they differ). Everything
# else, the memory snapshot budget included, stays as the role rendered it.
e2e5_node_exec() {
  echo "[Service]"
  echo "ExecStart="
  awk -v old="$1" -v new="$2" '
    /^ExecStart=/ { on = 1 }
    on {
      i = index($0, "-node.default-image")
      if (i && old != new) {
        rest = substr($0, i); j = index(rest, old)
        if (j) { $0 = substr($0, 1, i - 1) substr(rest, 1, j - 1) new substr(rest, j + length(old)); swapped = 1 }
      }
      if (!/\\$/) { on = 0; done = 1 }
      print
    }
    END { exit !(done && (old == new || swapped)) }'
}

# e2e5_node_restart IMAGE: the node restarted through this script's drop-in,
# with IMAGE as its default image, registered and reporting IMAGE. The first
# image is in p5/image.first.
e2e5_node_restart() {
  local want=$1 first d unit=$work/p5/unit.dropin
  first=$(cat "$work/p5/image.first")
  d=$(e2e5_dropin)
  e2e_priv cat "$_e2e_node_unit_path" | e2e5_node_exec "$first" "$want" >"$unit" ||
    e2e_fail "the node's unit has no ExecStart with -node.default-image $first"
  e2e4_node_kill9
  e2e_priv mkdir -p "$d"
  e2e_priv install -o root -g root -m 0644 "$unit" "$d/e2e5-node.conf" || e2e_fail "install the drop-in"
  e2e_priv systemctl daemon-reload || e2e_fail "daemon-reload"
  e2e4_node_start
  e2e2_poll 120 e2e5_default_is "$want" || e2e_fail "the node does not report $want as its default image within 120s (it reports '$(e5_default_image_say)')"
  echo "node a runs with default image $want"
}
e5_default_image_say() { e2e5_default_image 2>/dev/null || echo "?"; }
e2e5_dropin_there() { e2e_priv test -e "$(e2e5_dropin)/e2e5-node.conf"; }

# e2e5_dropin_remove takes the drop-in away (the node helper's final proof wants
# its own unit as it installed it). With RESTART the node then runs without it.
e2e5_dropin_remove() {
  local d
  d=$(e2e5_dropin)
  e2e5_dropin_there || return 0
  [ "${1:-}" != restart ] || e2e4_node_kill9
  e2e_priv rm -f "$d/e2e5-node.conf" || return 1
  e2e_priv rmdir "$d" 2>/dev/null || true
  e2e_priv systemctl daemon-reload || return 1
  [ "${1:-}" != restart ] || e2e4_node_start
}

# e2e5_image_copy_gone: no pool row and no VM directory of node a is on the copy.
e2e5_image_unused() {
  local new=$1
  [ "$(e2e2_sql "SELECT count(*) FROM public.pool_vms WHERE image=:'i'" -v i="$new")" = 0 ] || return 1
  ! e2e_priv grep -lsF "\"image\":\"$new\"" -r --include=vm.json "$_e2e_node_data_dir/vms" >/dev/null 2>&1
}

# e2e5_stale_undo: the first image is the default again and the copy is gone.
# For the EXIT trap and the teardown: it never fails, it says what is left.
e2e5_stale_undo() {
  local old new id
  [ -s "${work:-/nonexistent}/p5/images" ] || return 0
  read -r old new <"$work/p5/images"
  e2e3_roles_restore
  if [ "$(e5_default_image_say)" != "$old" ]; then
    echo "putting the node's first default image $old back"
    (e2e5_node_restart "$old") || echo "the node did not come back with $old as its default image"
  fi
  if [ -s "$work/p5/stale.ids" ]; then
    while read -r id; do timeout 300 "$B" delete "$id" --yes --wait >/dev/null 2>&1 || true; done <"$work/p5/stale.ids"
    rm -f "$work/p5/stale.ids"
  fi
  if e2e2_poll 300 e2e5_image_unused "$new"; then
    e2e_priv rm -rf -- "$(e2e5_image_root)/$new" || echo "the image copy $new could not be removed"
    rm -f "$work/p5/images"
    echo "the image copy $new is removed"
  else
    echo "the image copy $new is still used by a pool VM or a VM 300s later: it stays for the teardown"
  fi
}

stage_p5_pool_stale() {
  e2e5_stage "p5-pool-stale"
  trap 'e2e5_stale_undo' EXIT
  local old new root id stale ready img n t0
  e2e5_wait_pool_full "$E2E5_REFILL_S" "before the image change"
  old=$(e2e5_default_image)
  [[ $old =~ ^[a-z0-9][a-z0-9._-]{0,57}$ ]] || e2e_fail "node a reports the default image '$old'"
  new=$old-e2e5
  root=$(e2e5_image_root)
  e2e_priv test -f "$root/$old/manifest.json" || e2e_fail "no image $old under the node's image directory"
  e2e_priv test ! -e "$root/$new" || e2e_fail "$root/$new is there already: a run before this one left it"
  printf '%s %s\n' "$old" "$new" >"$work/p5/images"
  e2e_priv cp -a --reflink=auto "$root/$old" "$root/$new" || e2e_fail "copy the image $old"
  e2e_priv python3 -I -c 'import json, sys
p, new = sys.argv[1], sys.argv[2]
m = json.load(open(p))
m["id"] = new
open(p, "w").write(json.dumps(m))' "$root/$new/manifest.json" "$new" || e2e_fail "rewrite the copy's manifest id"
  ready=$(e2e5_ready_ids) || e2e_fail "read the ready pool VMs before the image change"
  [ -n "$ready" ] || e2e_fail "no ready pool VM before the image change: nothing can go stale"
  echo "image $new: a copy of $old; the pool's ready VMs before the change: $ready"

  # With the lifecycle role down nothing replaces the old VMs, so pool status
  # shows them stale; the take of a create is in the api role, which still runs.
  e2e4_role_kill9 lifecycle
  e2e5_node_restart "$new"
  e2e2_poll 60 e2e5_pool_stale_ge 1 || { e2e5_pool_status || true; e2e_fail "pool status counts no stale pool VM 60s after the image change: $(e2e5_pool_say)"; }
  e2e5_pool_say
  stale=$(e2e5_pool_n stale)
  id=$(e2e5_create stale "$(jq -cn --arg t "$E2E5_POOL_TYPE" '{type: $t, ttlSeconds: 7200}')")
  printf '%s\n' "$id" >>"$work/p5/stale.ids"
  ! e2e5_in_list "$id" "$ready" || e2e_fail "the create after the image change ($id) took a stale pool VM"
  e2e3_role_start lifecycle
  e2e2_poll 90 e2e3_roles_up || e2e_fail "the lifecycle role did not come back within 90s"
  e2e4_up "$api_key" "$id"
  img=$(e2e_priv jq -r '.image // empty' "$_e2e_node_data_dir/vms/$id/vm.json") || e2e_fail "read the vm.json of $id"
  [ "$img" = "$new" ] || e2e_fail "the create after the image change runs image '$img', not $new"
  echo "a create after the image change: $id, not one of the stale VMs, booted on $new"

  t0=$(e2e5_ms)
  e2e5_wait_pool_full "$E2E5_REFILL_S" "after the image change"
  n=$(e2e2_sql "SELECT count(*) FROM public.pool_vms WHERE state IN ('creating', 'ready') AND image IS DISTINCT FROM :'i'" -v i="$new")
  [ "$n" = 0 ] || e2e_fail "$n pool VMs are not on the new image though pool status counts none stale"
  for id in ${ready//,/ }; do
    [ "$(e2e2_sql "SELECT count(*) FROM public.pool_vms WHERE id=:'id'" -v id="$id")" = 0 ] ||
      e2e_fail "the stale pool VM $id is still there"
  done
  echo "$stale stale pool VMs counted and replaced; the pool is full on $new $((($(e2e5_ms) - t0) / 1000)) s after the lifecycle role came back: $(e2e5_pool_say)"

  # Back to the first image: the pool rolls back the same way, then the copy goes.
  e2e2_delete "$(head -n 1 "$work/p5/stale.ids")"
  rm -f "$work/p5/stale.ids"
  e2e5_node_restart "$old"
  e2e5_wait_pool_full "$E2E5_REFILL_S" "after the image change back"
  e2e2_poll 300 e2e5_image_unused "$new" || e2e_fail "a pool VM or a VM is still on $new 300s after the change back"
  e2e_priv rm -rf -- "$root/$new" || e2e_fail "remove the image copy"
  rm -f "$work/p5/images"
  echo "back on $old: $(e2e5_pool_say); the copy is removed"
  e2e_pass
}

# ---------------------------------------------------------------------------
# p5-memory-resume
# ---------------------------------------------------------------------------
# The counter: one bash process that counts in RAM every 0.2 s and writes
# "PID COUNT BOOT_ID STARTTIME" to a file only when it gets SIGUSR1.
e2e5_loop_install() { # ID
  local b64
  b64=$(base64 -w0 <<'EOF'
#!/bin/bash
n=0
report() {
  printf '%s %s %s %s\n' "$$" "$n" "$(cat /proc/sys/kernel/random/boot_id)" "$(cut -d' ' -f22 /proc/$$/stat)" >/tmp/e2e5-loop.tmp
  mv /tmp/e2e5-loop.tmp /tmp/e2e5-loop.report
}
trap report USR1
echo "$$" >/tmp/e2e5-loop.pid
while :; do
  sleep 0.2 &
  wait "$!"
  n=$((n + 1))
done
EOF
)
  e2e5_in "$1" bash -c "echo $b64 | base64 -d >$E2E5_GUEST_LOOP && chmod +x $E2E5_GUEST_LOOP" >/dev/null
  printf '{"command":"%s","detached":true}' "$E2E5_GUEST_LOOP" >"$work/p5/loop.json"
  e2e4_call "$api_key" 200 p5-loop POST "/sandboxes/$1/commands" "$work/p5/loop.json"
  e2e2_poll 30 e2e4_in_ok "$api_key" "$1" test -s /tmp/e2e5-loop.pid || e2e_fail "the counter of $1 did not start within 30s"
}
# e2e5_loop_ask ID prints "PID COUNT BOOT_ID STARTTIME" from the counter.
e2e5_loop_ask() {
  local out
  # shellcheck disable=SC2016 # expanded in the guest
  out=$(e2e5_in "$1" bash -c 'rm -f /tmp/e2e5-loop.report; kill -USR1 "$(cat /tmp/e2e5-loop.pid)" || exit 3
    for i in $(seq 50); do [ -s /tmp/e2e5-loop.report ] && break; sleep 0.1; done; cat /tmp/e2e5-loop.report')
  [[ $out =~ ^[0-9]+\ [0-9]+\ [0-9a-f-]{36}\ [0-9]+$ ]] || e2e_fail "the counter of $1 answered '$out'"
  printf '%s\n' "$out"
}
# e2e5_used_mib ID: the guest's memory in use (MemTotal - MemAvailable), MiB.
e2e5_used_mib() {
  # shellcheck disable=SC2016 # awk's own variables
  e2e5_in "$1" awk '/^MemTotal:/ { t = $2 } /^MemAvailable:/ { a = $2 } END { print int((t - a) / 1024) }' /proc/meminfo | tr -d '\n'
}

stage_p5_memory_resume() {
  e2e5_stage "p5-memory-resume"
  local id p1 n1 b1 s1 p2 n2 b2 s2 size used mem_ms disk_ms mid mid2 balloon ask why=""
  id=$(e2e5_new memres small)
  mid=$(e2e5_ident_ok "$id" "before the memory stop")
  e2e5_loop_install "$id"
  sleep 5 # an idle guest
  ask=$(e2e5_loop_ask "$id")
  read -r p1 n1 b1 s1 <<<"$ask"
  used=$(e2e5_used_mib "$id")
  balloon=$(e2e5_in "$id" bash -c 'ls /sys/bus/virtio/drivers/virtio_balloon 2>/dev/null | grep -c "^virtio" || true' | tr -d '\n')
  size=$(e2e5_suspend "$id")
  echo "stop --memory of $id: kept, $size bytes; the guest had $used MiB in use; the counter was at $n1 in process $p1"
  mem_ms=$(e2e5_resume "$id" '{}')
  e2e5_resume_diag "$id" "$mem_ms"
  e2e5_mem "$id"
  jq -e '.lastResume.restoredFrom == "memory" and .memory == null' "$work/secrets/p5-mem.body" >/dev/null ||
    e2e_fail "the resume of $id did not use its memory: $(e2e5_mem_say)"
  e2e2_poll 90 e4_answers_any "$id" || e2e_fail "$id runs no commands within 90s of the memory resume"
  ask=$(e2e5_loop_ask "$id")
  read -r p2 n2 b2 s2 <<<"$ask"
  [ "$p2" = "$p1" ] && [ "$s2" = "$s1" ] || e2e_fail "the counter is process $p2 (start $s2) after the resume, was $p1 (start $s1)"
  [ "$b2" = "$b1" ] || e2e_fail "the guest's boot id changed: it booted"
  [ "$n2" -gt "$n1" ] || e2e_fail "the counter went from $n1 to $n2: it did not go on"
  mid2=$(e2e5_ident_ok "$id" "after the memory resume")
  [ "$mid2" = "$mid" ] || e2e_fail "the machine id changed across the memory resume"
  echo "memory resume of $id in $mem_ms ms: the same process $p1, counter $n1 -> $n2, same boot id and machine id, lastResume memory"

  # The disk boot of the same sandbox, measured the same way.
  e2e4_stopped "$id"
  disk_ms=$(e2e5_resume "$id" '{}')
  e2e5_mem "$id"
  jq -e '.lastResume.restoredFrom == "disk"' "$work/secrets/p5-mem.body" >/dev/null ||
    e2e_fail "the resume after a plain stop is not a disk boot: $(e2e5_mem_say)"
  e2e2_poll 90 e4_answers_any "$id" || e2e_fail "$id runs no commands within 90s of the disk boot"
  [ "$(e2e5_boot_id "$id")" != "$b1" ] || e2e_fail "the boot id did not change on the disk boot"
  echo "TABLE memory-resume type=small used_mib=$used file_bytes=$size memory_resume_ms=$mem_ms disk_boot_ms=$disk_ms (POST resume to ready)"
  echo "free-page reporting (printed, not judged): balloon devices bound in the guest: ${balloon:-0}; file $((size / 1048576)) MiB for $used MiB in use"
  e2e2_delete "$id"
  [ "$mem_ms" -lt "$disk_ms" ] || why="the memory resume ($mem_ms ms) is not faster than the disk boot ($disk_ms ms)"
  if [ "$used" -le "$E2E5_RESUME_GOAL_USED_MIB" ] && [ "$mem_ms" -ge "$E2E5_RESUME_GOAL_MS" ]; then
    why="${why:+$why; }with $used MiB in use the memory resume took $mem_ms ms, not under $E2E5_RESUME_GOAL_MS ms"
  fi
  [ -z "$why" ] || e2e_fail "the resume goal of the design (section 8) is not met: $why"
  echo "goal met: under $E2E5_RESUME_GOAL_MS ms with at most $E2E5_RESUME_GOAL_USED_MIB MiB in use, and faster than the disk boot"
  e2e_pass
}

# ---------------------------------------------------------------------------
# p5-memory-detached
# ---------------------------------------------------------------------------
stage_p5_memory_detached() {
  e2e5_stage "p5-memory-detached"
  local id cmd st want_o
  id=$(e2e5_new memdet small)
  e2e_ok "$B" push "$id" "$work/gen" --to "$E2E4_GUEST_DIR"
  e2e_ok "$B" exec "$id" -- chmod +x "$E2E4_GUEST_GEN"
  e2e4_slow_start "$id" detached memdet "$E2E5_STREAM_SPEC" 0
  cmd=$E2E4_CMDID
  e2e4_manifest_add "$id" memdet detached "$cmd" both "$E2E5_STREAM_SPEC" 0
  sleep 8 # some output before the stop, most of it after
  [ "$(e2e4_status "$id" "$cmd")" = running ] || e2e_fail "the command $cmd is not running 8s after its start"
  e2e5_suspend "$id" >/dev/null
  e2e5_mem "$id"
  jq -e --arg c "$cmd" '[.suspendedCommands[]? | .commandId] | index($c) != null' "$work/secrets/p5-mem.body" >/dev/null ||
    e2e_fail "while stopped, suspendedCommands does not list $cmd: $(jq -c '.suspendedCommands' "$work/secrets/p5-mem.body" | cut -c1-300)"
  st=$(e2e4_status "$id" "$cmd")
  [ "$st" = running ] || e2e_fail "while stopped, /api/v1 says the command is '$st', want running"
  echo "while $id is stopped with its memory: suspendedCommands lists $cmd, /api/v1 says running"
  sleep 10 # stopped for a while
  e2e5_resume "$id" '{}' >/dev/null
  e2e5_mem "$id"
  jq -e '.lastResume.restoredFrom == "memory"' "$work/secrets/p5-mem.body" >/dev/null ||
    e2e_fail "the resume of $id did not use its memory: $(e2e5_mem_say)"
  e2e4_wait_record "$id" "$cmd" 600
  want_o=$(e2e4_want stdout both "$E2E5_STREAM_SPEC") || e2e_fail "expected stdout"
  # shellcheck disable=SC2016 # jq's own variables
  e2e4_record_has "$id" "$cmd" "exited 0 with ${want_o% *} bytes on stdout, not truncated" \
    '.command.status == "exited" and .command.exitCode == 0 and .command.stdoutBytes == $o and .command.outputTruncated == false' \
    --argjson o "${want_o% *}"
  e2e4_complete "$id" 300
  e2e4_verify_all "$id" 4095
  e2e2_delete "$id"
  e2e_pass
}

# ---------------------------------------------------------------------------
# p5-memory-refusals
# ---------------------------------------------------------------------------
stage_p5_memory_refusals() {
  e2e5_stage "p5-memory-refusals"
  trap 'e2e5_flags_back' EXIT
  local id eid boot code ops envid i f
  id=$(e2e5_new refuse small)

  # Another machine type.
  boot=$(e2e5_boot_id "$id")
  e2e5_suspend "$id" >/dev/null
  e2e5_resume "$id" "$(jq -cn --arg t "$E2E5_POOL_TYPE" '{type: $t}')" >/dev/null
  e2e5_disk_boot "$id" "$boot" resources resume "resume with type $E2E5_POOL_TYPE"

  # Another env.
  boot=$(e2e5_boot_id "$id")
  e2e5_suspend "$id" >/dev/null
  e2e5_resume "$id" "$(jq -cn --arg v "$(e2e3_hex 8)" '{env: {E2E5_CHANGED: $v}}')" >/dev/null
  e2e5_disk_boot "$id" "$boot" environment resume "resume with another env"

  # resume --from-disk.
  boot=$(e2e5_boot_id "$id")
  e2e5_suspend "$id" >/dev/null
  e2e_ok "$B" resume "$id" --from-disk
  e2e4_up "$api_key" "$id"
  e2e5_disk_boot "$id" "$boot" erased erase "bbraft resume --from-disk"

  # The environment deleted while stopped.
  e2e4_env_make "$api_key" p5gone
  envid=$(cat "$work/secrets/env-p5gone/id")
  eid=$(e2e5_new refuse-env small '{"environment":"e2e-p5gone"}')
  boot=$(e2e5_boot_id "$eid")
  e2e5_suspend "$eid" >/dev/null
  code=$(e2e4_api p5-envdel DELETE "/environments/$envid")
  case $code in 2??) ;; *) e2e_fail "delete the environment e2e-p5gone: HTTP $code: $(head -c 300 "$work/secrets/p5-envdel.body" | e2e_redact)" ;; esac
  e2e2_poll 120 e2e5_mem_is "$eid" '.memory == null and .refused.reason == "environment_deleted" and .refused.during == "erase"' ||
    e2e_fail "120s after the environment was deleted the memory of $eid is not erased for it: $(e2e5_mem_say)"
  e2e5_resume "$eid" '{}' >/dev/null
  e2e5_disk_boot "$eid" "$boot" environment_deleted erase "the environment deleted while stopped"
  e2e2_delete "$eid"

  # The setting off: a suspend is refused before anything is stopped or written.
  e2e5_flags_set false "$E2E5_MEM_EXPIRY"
  ops=$(e2e2_sql "SELECT count(*) FROM public.stop_operations WHERE sandbox_id=:'id'" -v id="$id")
  f=$(e2e5_body suspend '{}')
  code=$(e2e3_curl p5-off "${E2E4_EXT_API:-$E2E4_API}/api/bbraft/sandboxes/$id/suspend" "header = \"Authorization: Bearer $api_key\"" \
    'request = "POST"' 'header = "Content-Type: application/json"' "data-binary = \"@$f\"")
  if [ "$code" != 409 ] || ! jq -e '.code == "memory_snapshots_disabled"' "$work/secrets/p5-off.body" >/dev/null; then
    e2e_fail "with the setting off a suspend answered HTTP $code: $(head -c 300 "$work/secrets/p5-off.body" | e2e_redact)"
  fi
  sleep 3
  [ "$(e2e2_sql "SELECT count(*) FROM public.stop_operations WHERE sandbox_id=:'id'" -v id="$id")" = "$ops" ] ||
    e2e_fail "the refused suspend wrote a stop operation"
  [ "$(e2e2_sql "SELECT count(*) FROM public.memory_snapshots WHERE sandbox_id=:'id'" -v id="$id")" = 0 ] ||
    e2e_fail "the refused suspend wrote a memory snapshot row"
  e2e2_ready_on "$id" "" || e2e_fail "the refused suspend stopped $id (state $(e4_state_of "$id"))"
  echo "setting off: suspend 409 memory_snapshots_disabled, no stop operation, no row, $id still running"

  # A short expiry: the snapshot is erased as expired, the resume boots the disk.
  e2e5_flags_set true "$E2E5_SHORT_EXPIRY"
  boot=$(e2e5_boot_id "$id")
  e2e5_suspend "$id" >/dev/null
  echo "suspended with -lifecycle.memory-expiry $E2E5_SHORT_EXPIRY; expires at $(jq -r '.memory.expiresAt' "$work/secrets/p5-mem.body")"
  for ((i = 0; i < 240; i++)); do
    e2e5_mem_is "$id" '.memory == null and .refused.reason == "expired"' && break
    sleep 1
  done
  [ "$i" -lt 240 ] || e2e_fail "the memory of $id is not erased as expired 240s after its stop: $(e2e5_mem_say)"
  echo "the snapshot was erased as expired $i s after it was kept"
  e2e5_resume "$id" '{}' >/dev/null
  e2e5_disk_boot "$id" "$boot" expired erase "an expired snapshot"
  e2e5_flags_back
  e2e2_delete "$id"
  e2e_pass
}

# ---------------------------------------------------------------------------
# p5-secret-scan
# ---------------------------------------------------------------------------
# e2e5_forms LABEL FILE prints pattern lines (LABEL<TAB>TEXT) of the value in
# FILE: raw, hex in both cases, and base64 at the three byte offsets (each cut
# to its whole groups, so that it matches whatever surrounds the value), in the
# standard and the URL alphabet.
e2e5_forms() {
  local label=$1 v k s b
  v=$(cat "$2")
  printf '%s-raw\t%s\n' "$label" "$v"
  printf '%s-hex\t%s\n' "$label" "$(printf %s "$v" | od -An -tx1 | tr -d ' \n')"
  printf '%s-hex\t%s\n' "$label" "$(printf %s "$v" | od -An -tx1 | tr -d ' \n' | tr a-f A-F)"
  for k in 0 1 2; do
    s=${v:$k}
    b=$(printf %s "$s" | base64 -w0)
    # shellcheck disable=SC2017 # whole groups only: the division is meant to floor
    b=${b:0:$((${#s} / 3 * 4))}
    printf '%s-b64\t%s\n' "$label" "$b"
    printf '%s-b64\t%s\n' "$label" "$(tr '+/' '-_' <<<"$b")"
  done
}

# e2e5_found_none WHERE OUT: no label of the planted forms was found, and every
# control- label was. Prints what it compared.
e2e5_found_none() { e2e4_found_ok "$1" "$2"; }

# e2e5_found_all WHERE OUT LABEL...: each label was found at least once (the
# mutation control: the search is strong enough).
e2e5_found_all() {
  local where=$1 out=$2 label
  shift 2
  for label; do
    awk -v l="$label" '$1 == "found" && $2 == l && $3 + 0 > 0 { ok = 1 } END { exit !ok }' <<<"$out" ||
      e2e_fail "$where: the value written plainly on purpose was not found as $label: the search is too weak"
  done
  echo "$where: $(grep -E '^found ' <<<"$out" | awk '{ printf "%s%s=%s", (NR > 1 ? " " : ""), $2, $3 }')"
}

e2e5_find() { python3 -I -B "$E2E4_TOOL" find --patterns "$@"; } # PATTERNS PATH...

# e2e5_dump FILE: pg_dump of the run's database, 0600.
e2e5_dump() {
  e2e_pg_env || e2e_fail "the database settings"
  (umask 077; timeout 300 pg_dump --no-owner -f "$1") || e2e_fail "pg_dump"
}

# e2e5_sealed_tables KEYFILE DUMP prints, per COPY block of the dump that holds
# the hex text in KEYFILE, the table's name ("outside" for a line of no block).
e2e5_sealed_tables() {
  awk 'NR == FNR { k = $0; next }
    /^COPY / { t = $2; next }
    /^\\\.$/ { t = ""; next }
    k != "" && index($0, k) { print (t == "" ? "outside" : t) }' "$1" "$2" | sort | uniq -c | awk '{ printf "%s%s=%s", (NR > 1 ? " " : ""), $2, $1 }'
}

# e2e5_sealed ID FILE: the sealed key of the sandbox's snapshot row as hex, into
# FILE (0600), never printed; it joins the redaction and the final log scan.
e2e5_sealed() {
  local hex
  hex=$(e2e2_sql "SELECT encode(key_sealed, 'hex') FROM public.memory_snapshots WHERE sandbox_id=:'id'" -v id="$1") ||
    e2e_fail "read the sealed key of $1"
  [[ $hex =~ ^[0-9a-f]{120,}$ ]] || e2e_fail "the memory snapshot row of $1 has no sealed key of 60 bytes or more"
  (umask 077; printf '%s\n' "$hex" >"$2")
  e2e3_secret "$hex"
}

# e2e5_s3_get NAME KEY: an object, or a listing (KEY is then "?..."), into NAME.body.
e2e5_s3_get() { e2e3_s3 "$1" "$2"; }

# e2e5_s3_put KEY FILE puts one object (the control).
e2e5_s3_put() {
  local sha
  sha=$(sha256sum <"$2" | cut -d' ' -f1)
  e2e3_curl p5-s3put "$s3_endpoint/$E2E2_GARAGE_BUCKET/$1" \
    "aws-sigv4 = \"aws:amz:$E2E2_GARAGE_REGION:s3\"" "user = \"$s3_key_id:$(cat "$work/secrets/s3-secret")\"" \
    "header = \"x-amz-content-sha256: $sha\"" 'request = "PUT"' "data-binary = \"@$2\""
}
e2e5_s3_delete() {
  e2e3_curl p5-s3del "$s3_endpoint/$E2E2_GARAGE_BUCKET/$1" \
    "aws-sigv4 = \"aws:amz:$E2E2_GARAGE_REGION:s3\"" "user = \"$s3_key_id:$(cat "$work/secrets/s3-secret")\"" \
    'header = "x-amz-content-sha256: e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"' 'request = "DELETE"'
}

# e2e5_store_scan PATTERNS DIR prints "found LABEL N" summed over every object
# of the bucket (fetched 200 at a time into DIR) and over the listing itself,
# then "searched objects N bytes M listing pages P gone G". The system runs on
# during the scan: an object listed and then 404 was deleted meanwhile (a
# deleted object cannot leak); its key goes to stderr and it counts as gone.
# Any other answer fails the scan.
e2e5_store_scan() {
  local pats=$1 dir=$2 token="" q code key n=0 gone=0 bytes=0 i=0 sum=$2.sum
  rm -rf "$dir"
  mkdir -p "$dir/list" "$dir/obj"
  : >"$sum"
  while :; do
    q="?list-type=2&max-keys=1000"
    [ -z "$token" ] || q="$q&continuation-token=$(jq -rn --arg t "$token" '$t | @uri')"
    code=$(e2e5_s3_get p5-list "$q")
    [ "$code" = 200 ] || { echo "list the bucket: HTTP $code" >&2; return 1; }
    i=$((i + 1))
    cp "$work/secrets/p5-list.body" "$dir/list/page-$i.xml"
    while read -r key; do
      [ -n "$key" ] || continue
      key=$(sed -e 's/&lt;/</g' -e 's/&gt;/>/g' -e 's/&quot;/"/g' -e "s/&apos;/'/g" -e 's/&amp;/\&/g' <<<"$key")
      code=$(e2e5_s3_get p5-obj "$(jq -rn --arg k "$key" '$k | @uri | gsub("%2F"; "/")')")
      if [ "$code" = 404 ]; then
        echo "deleted since the listing: $key" >&2
        gone=$((gone + 1))
        continue
      fi
      [ "$code" = 200 ] || { echo "get an object of the bucket ($key): HTTP $code" >&2; return 1; }
      n=$((n + 1))
      bytes=$((bytes + $(stat -c %s "$work/secrets/p5-obj.body")))
      mv "$work/secrets/p5-obj.body" "$dir/obj/$n"
      if [ $((n % 200)) = 0 ]; then
        e2e5_find "$pats" "$dir/obj" >>"$sum" || return 1
        rm -f "$dir"/obj/*
      fi
    done < <(grep -o '<Key>[^<]*</Key>' "$dir/list/page-$i.xml" | sed -e 's/^<Key>//' -e 's/<\/Key>$//')
    if grep -q '<IsTruncated>true</IsTruncated>' "$dir/list/page-$i.xml"; then
      token=$(sed -n 's/.*<NextContinuationToken>\([^<]*\)<\/NextContinuationToken>.*/\1/p' "$dir/list/page-$i.xml")
      [ -n "$token" ] || { echo "a truncated listing without a continuation token" >&2; return 1; }
    else
      break
    fi
  done
  if [ -n "$(ls -A "$dir/obj")" ]; then e2e5_find "$pats" "$dir/obj" >>"$sum" || return 1; fi
  e2e5_find "$pats" "$dir/list" >>"$sum" || return 1
  awk '$1 == "found" { c[$2] += $3; seen[$2] = 1 } END { for (l in seen) print "found", l, c[l] }' "$sum" | sort
  echo "searched objects $n bytes $bytes listing pages $i gone $gone"
  rm -rf "$dir"
}

stage_p5_secret_scan() {
  e2e5_stage "p5-secret-scan"
  local d=$work/secrets/p5scan
  trap 'e2e2_sql "DROP TABLE IF EXISTS public.e2e5_scratch" >/dev/null 2>&1 || true; rm -rf "$work/secrets/p5scan"' EXIT
  local id ctl ctlkey disk out tables n f sealed_ok=0 journal
  local -a man logs
  mkdir -p "$d"
  chmod 700 "$d"
  (umask 077; e2e3_hex 24 >"$d/planted")
  e2e3_secret "$(cat "$d/planted")"
  (umask 077; e2e5_forms planted "$d/planted" >"$d/forms")
  disk=e2e5-scan-disk-$(e2e3_hex 12)
  (
    umask 077
    jq -n --rawfile v "$d/planted" '{type: "small", ttlSeconds: 7200, name: "e2e5-scan", env: {E2E5_PLANT: ($v | rtrimstr("\n"))}}' >"$d/create.json"
  )
  id=$(e2e4_new "$api_key" p5-scan "$d/create.json")
  e2e4_up "$api_key" "$id"
  # A process that holds the value in RAM; only its hash and a control are printed.
  # shellcheck disable=SC2016 # expanded in the guest
  [ "$(e2e5_in "$id" bash -c 'printf %s "$E2E5_PLANT" | sha256sum | cut -d" " -f1')" = "$(tr -d '\n' <"$d/planted" | sha256sum | cut -d' ' -f1)" ] ||
    e2e_fail "the sandbox does not have the planted variable"
  # shellcheck disable=SC2016 # expanded in the guest
  jq -n --arg c 'bash -c '\''v="$E2E5_PLANT"; while :; do sleep 60; done'\''' '{command: $c, detached: true}' >"$work/p5/hold.json"
  e2e4_call "$api_key" 200 p5-hold POST "/sandboxes/$id/commands" "$work/p5/hold.json"
  e2e5_in "$id" bash -c "echo $disk >/home/user/e2e5-scan-control.txt && sync" >/dev/null

  # 1. Suspended: the sealed key is in the dump, in memory_snapshots only; the
  # planted value is nowhere.
  e2e5_suspend "$id" >/dev/null
  e2e5_sealed "$id" "$d/sealed1"
  e2e5_dump "$d/dump1.sql"
  tables=$(e2e5_sealed_tables "$d/sealed1" "$d/dump1.sql")
  [ "$tables" = "public.memory_snapshots=1" ] ||
    e2e_fail "the sealed key of the kept snapshot is in the dump as: ${tables:-nowhere} (want public.memory_snapshots=1)"
  echo "dump while the snapshot is kept: the sealed key only in public.memory_snapshots"
  (umask 077; { cat "$d/forms"; printf 'control-id\t%s\n' "$id"; } >"$d/dump.patterns")
  out=$(e2e5_find "$d/dump.patterns" "$d/dump1.sql") || e2e_fail "the search of the dump failed"
  e2e5_found_none "pg_dump while kept" "$out"

  # Mutation control: the value written plainly (text, bytea, base64 text) is found.
  f=$d/scratch.sql
  (
    umask 077
    {
      echo "CREATE TABLE public.e2e5_scratch (plain text, raw bytea, b64 text);"
      printf "INSERT INTO public.e2e5_scratch SELECT v, convert_to(v, 'UTF8'), encode(convert_to(v, 'UTF8'), 'base64') FROM (SELECT '%s'::text AS v) s;\n" "$(tr -d '\n' <"$d/planted")"
    } >"$f"
  )
  e2e_pg_env || e2e_fail "the database settings"
  psql -X -q -v ON_ERROR_STOP=1 -f "$f" >/dev/null 2>&1 || e2e_fail "write the scratch table"
  rm -f "$f"
  e2e5_dump "$d/dump-control.sql"
  e2e2_sql "DROP TABLE public.e2e5_scratch" >/dev/null || e2e_fail "drop the scratch table"
  out=$(e2e5_find "$d/dump.patterns" "$d/dump-control.sql") || e2e_fail "the search of the control dump failed"
  rm -f "$d/dump-control.sql"
  e2e5_found_all "pg_dump with the value written plainly (mutation control)" "$out" planted-raw planted-hex planted-b64
  echo "the scratch table is dropped"

  # 2. Resume from memory, suspend again, erase.
  e2e5_resume "$id" '{}' >/dev/null
  e2e5_mem "$id"
  jq -e '.lastResume.restoredFrom == "memory"' "$work/secrets/p5-mem.body" >/dev/null ||
    e2e_fail "the resume of $id did not use its memory: $(e2e5_mem_say)"
  e2e5_suspend "$id" >/dev/null
  e2e5_sealed "$id" "$d/sealed2"
  e2e4_xcall "$api_key" 200 p5-erase DELETE "/sandboxes/$id/memory"
  jq -e '.memory == null and .refused.reason == "erased" and .refused.during == "erase"' "$work/secrets/p5-erase.body" >/dev/null ||
    e2e_fail "DELETE .../memory answered $(jq -c '{memory, refused}' "$work/secrets/p5-erase.body")"
  [ "$(e2e2_sql "SELECT count(*) FROM public.memory_snapshots WHERE sandbox_id=:'id'" -v id="$id")" = 0 ] ||
    e2e_fail "the snapshot row of $id is still there after DELETE .../memory"
  echo "resumed from memory, suspended again, erased: no row is left"

  # 3. After the erase: neither sealed key nor the value in the dump.
  e2e5_dump "$d/dump2.sql"
  for f in sealed1 sealed2; do
    tables=$(e2e5_sealed_tables "$d/$f" "$d/dump2.sql")
    [ -z "$tables" ] || e2e_fail "after the erase the sealed key ($f) is still in the dump: $tables"
  done
  out=$(e2e5_find "$d/dump.patterns" "$d/dump2.sql") || e2e_fail "the search of the dump failed"
  e2e5_found_none "pg_dump after the erase" "$out"
  rm -f "$d/dump1.sql" "$d/dump2.sql"
  sealed_ok=1

  # 4. The server roles' logs and the node's journal.
  journal=$d/node-journal.txt
  (umask 077; e2e_priv journalctl --no-pager -u "${_e2e_node_service:?}" >"$journal") || e2e_fail "read the node journal"
  mapfile -t logs < <(ls "$work"/logs/server-*.log)
  [ "${#logs[@]}" -ge 6 ] || e2e_fail "only ${#logs[@]} server role logs"
  (umask 077; { cat "$d/forms"; printf 'control-id\t%s\n' "$id"; sed 's/^/sealed\t/' "$d/sealed1" "$d/sealed2"; } >"$d/logs.patterns")
  out=$(e2e5_find "$d/logs.patterns" "${logs[@]}" "$journal") || e2e_fail "the search of the logs failed"
  e2e5_found_none "${#logs[@]} server role logs and the node journal" "$out"

  # 5. The object store: the listing and every object as stored, with a control
  # object put there on purpose; and the decoded chunks of the sandbox's
  # snapshots, with the control file of its disk.
  ctl=e2e5-store-control-$(e2e3_hex 12)
  (umask 077; printf 'an object of the control: %s\n' "$ctl" >"$d/control.obj")
  ctlkey=e2e5-control/$(e2e3_hex 6)
  [ "$(e2e5_s3_put "$ctlkey" "$d/control.obj")" = 200 ] || e2e_fail "put the control object"
  (umask 077; { cat "$d/forms"; printf 'control-object\t%s\n' "$ctl"; printf 'control-listing\t%s\n' "e2e5-control/"; } >"$d/store.patterns")
  out=$(e2e5_store_scan "$d/store.patterns" "$d/store") || e2e_fail "the search of the object store failed"
  e2e5_found_none "the object store (listing and objects as stored)" "$out"
  case $(e2e5_s3_delete "$ctlkey") in 2??) ;; *) e2e_fail "delete the control object $ctlkey" ;; esac
  mapfile -t man < <(e2e4_manifests "$id")
  [ "${#man[@]}" -ge 1 ] || e2e_fail "no completed snapshot of $id to decode"
  (umask 077; { cat "$d/forms"; printf 'control-disk\t%s\n' "$disk"; } >"$d/chunks.patterns")
  out=$(e2e4_snap search -patterns "$d/chunks.patterns" "${man[@]}") || e2e_fail "the search of the chunks failed"
  e2e5_found_none "decoded chunks of ${#man[@]} snapshots of $id" "$out"
  n=$(grep -c . "$work/secrets/scan.list")
  echo "the planted value and both sealed keys are among the $n values secret-scan looks for in every log at the end"
  : "$sealed_ok"
  e2e2_delete "$id"
  e2e_pass
}

# ---------------------------------------------------------------------------
# p5-pool-drain
# ---------------------------------------------------------------------------
# e2e5_drain: api and lifecycle with every pool size 0, until no pool VM is left.
e2e5_drain() {
  E2E5_POOL_SIZE="$E2E5_POOL_TYPE=0"
  : >"$work/p5/flags.changed"
  e2e5_reflag api lifecycle
  e2e2_poll 300 e2e5_pool_empty || e2e_fail "pool VMs are left 300s after the pool was set to 0: $(e2e2_sql "SELECT string_agg(id || ':' || state, ',' ORDER BY id) FROM public.pool_vms")"
  # The pool is drained for the rest of the run: the teardown counts every
  # reservation, and this is the last change of flags.
  rm -f "$work/p5/flags.changed"
}

stage_p5_pool_drain() {
  e2e5_stage "p5-pool-drain"
  local n
  e2e5_drain
  e2e5_stale_undo
  [ ! -s "$work/p5/images" ] || e2e_fail "the image copy of p5-pool-stale is still there"
  e2e5_dropin_remove restart || e2e_fail "remove the node's drop-in"
  echo "the node runs from its own unit again (no drop-in)"
  n=$(e2e2_sql "SELECT count(*) FROM public.nodes WHERE id=:'id' AND reserved_vcpus=0 AND reserved_memory_mib=0" -v id="$(e2e2_node_id a)")
  echo "pool set to 0 and restarted: no pool VM is left (node a reservations zero only when no sandbox is left: $n)"
  e2e_pass
}

# The teardown drains the pool first when the run did not (a set-up failure, or
# a run stopped early), so that the node's VMs and reservations can go.
eval "$(declare -f e2e_teardown | sed '1s/^e2e_teardown/e2e5_teardown_p4/')"
e2e_teardown() { # $1 = original rc
  set +e; trap - ERR
  if [ "${api_started:-0}" = 1 ] && [ -d "${work:-/nonexistent}/p5" ] && ! e2e5_pool_empty >/dev/null 2>&1; then
    echo "draining the pool before the teardown"
    (e2e5_drain) || echo "the pool could not be drained"
  fi
  if [ -d "${work:-/nonexistent}/p5" ]; then
    e2e5_stale_undo
    e2e5_dropin_remove || echo "TEARDOWN LEAK: the node's drop-in $(e2e5_dropin)/e2e5-node.conf could not be removed"
  fi
  e2e5_teardown_p4 "$1"
}

# shellcheck disable=SC2317 # "exit" runs only when the script is not sourced
if [ "${E2E_P5_LIB:-}" = 1 ]; then return 0 2>/dev/null || exit 0; fi
e2e3_main
exit "$e2e3_failures"
