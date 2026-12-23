# shellcheck shell=bash
# shellcheck disable=SC2034,SC2154 # names shared with e2e-p1.sh to e2e-p4-start.sh, which come before this file
# The stages of e2e-p4.sh about what the server keeps and what a deletion
# erases. e2e-p4.sh sources this file after e2e-p4-start.sh; it runs nothing by
# itself.
#
#   delete-proof     a deletion completes, and every kind of trace of the
#                    sandbox is gone: its manifests, the chunks only it had, its
#                    command output objects and rows, records and events, its
#                    journal, its VM directory, an orphan of it and the node
#                    caches of its chunks; a fork and a saved snapshot of it still
#                    boot with their data
#   delete-offline   the node step of a sandbox whose node is down waits as
#                    offline, the deletion is not released and the reservation
#                    stays; with the node back it is erased, released, completed
#   monitoring-off   an account with monitoring off: monitoring:true refused,
#                    no history, no row, and no journal of its commands on the
#                    node, while a monitored sandbox of another account has one
#   zdr              zero data retention: a wrong phrase refused; the history
#                    readable while it runs; a stop deletes the sandbox (404, an
#                    operation of reason zdr, no new generation); its rows,
#                    objects, VM directory and journal go
#   telemetry        an OpenTelemetry receiver that answers 503 twice per path:
#                    metrics and events arrive after the retries, lastError said
#                    503, no command output in any body, the header by SHA only
#
# The deletion stages restart the lifecycle role with a short chunk collector
# (-gc.grace-seconds 60 -gc.interval-seconds 15), check gc_state shows it, and
# restore the defaults when they end, also on a failure. Every probe runs once
# before the action and must find something (it is the control), and once after
# it. Counts only are printed: no value, no output, no key.

E2E4_GC_GRACE=60
E2E4_GC_INTERVAL=15
# The collector's defaults (internal/server/config: DefaultGCGraceSeconds,
# DefaultGCIntervalSeconds), as gc_state shows them.
E2E4_GC_DEFAULT="86400/21600"
E2E4_GONE_LIMIT=900 # seconds a deletion gets to complete with the short collector
E2E4_GC_SAVED=()
E2E4_GC_SHORT=0

E2E4_DATA_STAGES=(
  stage_p4_delete_proof stage_p4_delete_offline stage_p4_monitoring_off stage_p4_zdr stage_p4_telemetry
)

# ---------------------------------------------------------------------------
# The chunk collector's settings.
# ---------------------------------------------------------------------------
e2e4_gc_state() { e2e2_sql "SELECT coalesce(grace_seconds::text, '-') || '/' || coalesce(interval_seconds::text, '-') FROM public.gc_state WHERE id"; }
e2e4_gc_is() { [ "$(e2e4_gc_state)" = "$1" ]; }

# e2e4_gc_short restarts the lifecycle role with the short collector. It runs in
# the stage's subshell, whose trap calls e2e4_gc_restore.
e2e4_gc_short() {
  E2E4_GC_SAVED=("${e2e3_flags[@]}")
  e2e4_role_kill9 lifecycle
  E2E4_GC_SHORT=1
  e2e3_flags+=(-gc.grace-seconds "$E2E4_GC_GRACE" -gc.interval-seconds "$E2E4_GC_INTERVAL")
  e2e4_role_start lifecycle
  e2e2_poll 60 e2e4_gc_is "$E2E4_GC_GRACE/$E2E4_GC_INTERVAL" ||
    e2e_fail "gc_state shows '$(e2e4_gc_state)' within 60s of the restart, want '$E2E4_GC_GRACE/$E2E4_GC_INTERVAL'"
  echo "lifecycle restarted with -gc.grace-seconds $E2E4_GC_GRACE -gc.interval-seconds $E2E4_GC_INTERVAL; gc_state shows them"
}

# e2e4_gc_restore puts the lifecycle role back on the default flags. It never
# exits: a trap calls it. It prints what gc_state shows and fails (returns 1)
# when that is not the defaults.
e2e4_gc_restore() {
  local pid
  [ "$E2E4_GC_SHORT" = 1 ] || return 0
  e2e3_flags=("${E2E4_GC_SAVED[@]}")
  e2e3_roles_load
  pid=${e2e3_role_pid[lifecycle]:-}
  if [ -n "$pid" ] && ! e2e3_exited "$pid"; then
    kill -KILL -- "-$pid" 2>/dev/null || true
    e2e2_poll 10 e2e3_exited "$pid" || echo "the short lifecycle role did not end"
  fi
  rm -f "$work/pids/lifecycle"
  e2e3_role_start lifecycle
  E2E4_GC_SHORT=0
  if e2e2_poll 60 e2e4_gc_is "$E2E4_GC_DEFAULT"; then
    echo "lifecycle back on the default collector; gc_state shows $E2E4_GC_DEFAULT"
  else
    echo "gc_state shows '$(e2e4_gc_state)' after the restore, want '$E2E4_GC_DEFAULT'"
    return 1
  fi
}

# ---------------------------------------------------------------------------
# Small helpers.
# ---------------------------------------------------------------------------
e2e4_data_of() { # NODE_ID: its data directory
  case $1 in
    "$(e2e2_node_id a)") printf '%s\n' "$_e2e_node_data_dir" ;;
    "$(e2e2_node_id b)") printf '%s/data\n' "$(e2e2_node_dir b)" ;;
    *) e2e_fail "no data directory for node '$1'" ;;
  esac
}
e2e4_data_dirs() { # the data directories of the nodes that run now
  printf '%s\n' "$_e2e_node_data_dir"
  ! e2e2_nodeb_alive || printf '%s/data\n' "$(e2e2_node_dir b)"
}
e2e4_owner_of() { e2e2_sql "SELECT owner_id FROM public.sandboxes WHERE id=:'id'" -v id="$1"; }
e2e4_op_of() { # SANDBOX: its deletion operation
  e2e2_sql "SELECT id FROM public.deletion_operations WHERE kind='sandbox' AND target_id=:'id' ORDER BY requested_at DESC LIMIT 1" -v id="$1"
}
e2e4_op_status() { e2e2_sql "SELECT status FROM public.deletion_operations WHERE id=:'op'" -v op="$1"; }
e2e4_op_completed() { [ "$(e2e4_op_status "$1")" = completed ]; }
# e2e4_op_release OPID [KEY] prints what GET /api/bbraft/deletion-operations/{id}
# says: "released" or "held" (e2e_released_json of e2e-p1.sh), or "error HTTP
# <code>" when the call did not answer 200 with an operation: a failed call
# proves neither. The answer stays in secrets/deletion.body.
e2e4_op_release() {
  local code
  code=$(e2e3_curl deletion "${E2E4_EXT_API:-$E2E4_API}/api/bbraft/deletion-operations/$1" \
    "header = \"Authorization: Bearer ${2:-$api_key}\"" 'max-time = 30')
  if [ "$code" != 200 ] || ! jq -e '.operation.status | type == "string"' "$work/secrets/deletion.body" >/dev/null 2>&1; then
    echo "error HTTP $code"
  elif e2e_released_json "$work/secrets/deletion.body"; then
    echo released
  else
    echo held
  fi
}
e2e4_op_released() { [ "$(e2e4_op_release "$@")" = released ]; }
# e2e4_api_held OPID WHERE fails the stage unless the API answered and says the
# deletion is not released.
e2e4_api_held() {
  local r
  r=$(e2e4_op_release "$1")
  [ "$r" = held ] || e2e_fail "$2: the API says '$r' about $1, want held"
}
e2e4_op_steps() { # OPID [KEY]: one line per step: step status kind
  e2e4_xcall "${2:-$api_key}" 200 deletion GET "/deletion-operations/$1"
  jq -r '.steps[] | "\(.step)\(if .target != "" and .target != null then "@" + .target else "" end) \(.status) \(.evidence.kind // .wait // "-")"' "$work/secrets/deletion.body" | tr '\n' ';'
}
e2e4_wait_gone() { # OPID [KEY]
  e2e2_poll "$E2E4_GONE_LIMIT" e2e4_op_completed "$1" ||
    e2e_fail "deletion $1 not completed within ${E2E4_GONE_LIMIT}s with the short collector (status $(e2e4_op_status "$1"); steps $(e2e4_op_steps "$1" "${2:-}"))"
}
e2e4_fork() { # KEY SOURCE NAME: a small fork, its id
  printf '{"type":"small","ttlSeconds":7200}' >"$work/p4/fork.json"
  e2e4_call "$1" 202 "$3" POST "/sandboxes/$2/fork" "$work/p4/fork.json"
  e2e4_new_id "$3" "$1" || e2e_fail "the fork answered no bx_ id"
}
e2e4_count_files() { # DIR FIND_ARGS...: how many, 0 when DIR is not there
  local dir=$1
  shift
  e2e_priv bash -c 'd=$1; shift; [ -d "$d" ] || { echo 0; exit 0; }; find "$d" "$@" | wc -l' _ "$dir" "$@"
}
e2e4_journals() { # SANDBOX DATA_DIR...: journals of the sandbox under output/
  local id=$1 d n=0
  shift
  for d; do
    n=$((n + $(e2e_priv bash -c '[ -d "$1/output" ] || { echo 0; exit 0; }; grep -rlF --include=meta.json -- "\"sandbox\":\"$2\"" "$1/output" | wc -l' _ "$d" "$id")))
  done
  echo "$n"
}
e2e4_cached() { # KEYFILE DATA_DIR...: how many of the chunks are in the caches
  local keys=$1 d n=0
  shift
  for d; do
    n=$((n + $(e2e_priv bash -c 'n=0; while read -r k; do h=${k#chunks/}; [ -f "$2/chunks/${h:0:2}/$h" ] && n=$((n + 1)); done <"$1"; echo $n' _ "$keys" "$d")))
  done
  echo "$n"
}

# e2e4_traces_why before|after LINES: LINES are "KIND COUNT". Before the delete
# every count must be above 0 (a probe that finds nothing proves nothing),
# after it every count must be 0. Prints what is wrong, or nothing.
e2e4_traces_why() {
  awk -v when="$1" 'NF == 2 { n++
      if (when == "before" && $2 + 0 < 1) bad = bad " " $1 " 0 before the delete (the probe finds nothing);"
      if (when == "after" && $2 + 0 > 0) bad = bad " " $1 " " $2 " left;" }
    END { if (!n) bad = " no probe ran;"; printf "%s", bad }' <<<"$2"
}

# ---------------------------------------------------------------------------
# delete-proof
# ---------------------------------------------------------------------------
# e2e4_doomed SANDBOX: the manifests of the sandbox that nothing else keeps (a
# saved snapshot's generation, the source of a sandbox that is not deleted).
e2e4_doomed() {
  e2e2_sql "SELECT string_agg(manifest_key, ',' ORDER BY generation) FROM public.snapshots
    WHERE sandbox_id=:'id' AND status='completed' AND manifest_key NOT IN (
      SELECT sn.manifest_key FROM public.saved_snapshots sv JOIN public.snapshots sn ON sn.id = sv.generation_id
      UNION SELECT from_manifest_key FROM public.sandboxes WHERE from_manifest_key <> '' AND deleted_at IS NULL AND id <> :'id')" -v id="$1"
}

# e2e4_delete_traces S OWNER: one "KIND COUNT" line per kind of trace.
e2e4_delete_traces() {
  local s=$1 owner=$2 p=$work/p4/del d
  local -a dirs
  mapfile -t dirs < <(e2e4_data_dirs)
  printf 'manifests %s\n' "$(e2e4_snap present "$p/doomed.keys" | awk '{ print $2 }')"
  printf 'chunks-only-of-it %s\n' "$(e2e4_snap present "$p/u.keys" | awk '{ print $2 }')"
  printf 'output-objects %s\n' "$(e2e4_snap count "logs/$owner/$s/" | awk '{ print $2 }')"
  # One query per line: e2e2_sql strips every space and newline from its answer.
  printf 'output-rows %s\n' "$(e2e2_sql "SELECT count(*) FROM public.command_output_segments WHERE sandbox_id=:'id'" -v id="$s")"
  printf 'command-records %s\n' "$(e2e2_sql "SELECT count(*) FROM public.command_records WHERE sandbox_id=:'id'" -v id="$s")"
  printf 'events %s\n' "$(e2e2_sql "SELECT count(*) FROM public.sandbox_events WHERE sandbox_id=:'id'" -v id="$s")"
  printf 'journals %s\n' "$(e2e4_journals "$s" "${dirs[@]}")"
  local vm=0 orphan=0
  for d in "${dirs[@]}"; do
    vm=$((vm + $(e2e4_count_files "$d/vms" -maxdepth 1 -name "$s")))
    orphan=$((orphan + $(e2e4_count_files "$d/orphans" -maxdepth 1 -name "$s-*")))
  done
  printf 'vm-directory %s\norphan %s\n' "$vm" "$orphan"
  printf 'cached-chunks %s\n' "$(e2e4_cached "$p/u.keys" "${dirs[@]}")"
}

e2e4_boots_with_a() { # KEY ID WHERE: the file A is there and checks
  e2e4_up "$1" "$2"
  [ "$(e2e4_in "$1" "$2" bash -c 'cd /home/user && sha256sum -c --quiet e2e-a.sha && echo ok')" = ok ] ||
    e2e_fail "$3: the file A does not check"
}

stage_p4_delete_proof() {
  e2e4_stage "delete-proof"
  trap 'e2e4_gc_restore; e2e4_nodeb_down_quiet' EXIT
  local s f x v v_copy owner op p=$work/p4/del before after why a_sha doomed node line orph code x_node
  mkdir -p "$p"
  e2e4_gc_short
  e2e2_nodeb_alive || e2e4_nodeb_up
  echo "node b runs: the caches step waits for every node"
  printf '{"type":"small","ttlSeconds":7200}' >"$work/p4/create.json"
  printf '{}' >"$work/p4/empty.json"
  # S with the file A, then a fork F and a saved snapshot V of that generation.
  s=$(e2e4_new "$api_key" del-s "$work/p4/create.json")
  e2e4_up "$api_key" "$s"
  e2e4_in "$api_key" "$s" bash -c 'cd /home/user && head -c 12582912 /dev/urandom >e2e-a.bin && sha256sum e2e-a.bin >e2e-a.sha && sync' >/dev/null
  a_sha=$(e2e4_in "$api_key" "$s" cut -c1-12 /home/user/e2e-a.sha)
  e2e4_stopped "$s"
  f=$(e2e4_fork "$api_key" "$s" del-f)
  e2e4_up "$api_key" "$f"
  e2e4_stopped "$f"
  v=e2e-del-v-$(e3_hex6)
  e2e3_save "$s" "$v"
  echo "S $s with a file A of 12 MiB (SHA-256 $a_sha...); fork F $f and saved snapshot $v of it"
  # S again: a file U of 64 MiB that only S has, and command output.
  e2e4_resume "$api_key" "$s" "$work/p4/empty.json"
  e2e4_up "$api_key" "$s"
  e2e4_in "$api_key" "$s" bash -c 'head -c 67108864 /dev/urandom >/home/user/e2e-u.bin && sync' >/dev/null
  BBRAFT_API_KEY=$api_key e2e_ok "$B" push "$s" "$work/gen" --to "$E2E4_GUEST_DIR"
  e2e4_in "$api_key" "$s" chmod +x "$E2E4_GUEST_GEN" >/dev/null
  e2e4_in "$api_key" "$s" "$E2E4_GUEST_GEN" -n 5242880 -write 65536 -out stdout >/dev/null
  e2e2_poll 180 e4_objects_of "$s" || e2e_fail "the output of S is not in the object store within 180s"
  e2e4_stopped "$s"
  # X: a fork of that generation that reads U, so the node caches its chunks;
  # deleted to the end first, so that U is S's alone.
  x=$(e2e4_fork "$api_key" "$s" del-x)
  e2e4_up "$api_key" "$x"
  e2e4_in "$api_key" "$x" sha256sum /home/user/e2e-u.bin >/dev/null
  x_node=$(e2e2_node_of "$x")
  e2e2_delete "$x"
  e2e4_wait_gone "$(e2e4_op_of "$x")"
  echo "fork X $x read U on $x_node and is deleted to the end"
  # S runs a command while it is deleted: its journal is on the node.
  e2e4_resume "$api_key" "$s" "$work/p4/empty.json"
  e2e4_up "$api_key" "$s"
  printf '{"command":"%s -n 4096 -out stdout; sleep 1200","detached":true}' "$E2E4_GUEST_GEN" >"$work/p4/del-detached.json"
  e2e4_call "$api_key" 200 del-detached POST "/sandboxes/$s/commands" "$work/p4/del-detached.json"
  node=$(e2e2_node_of "$s")
  # An orphan of S as the node names one (storage.Quarantine: <id>-<unix>-<hex>).
  orph=$(e2e4_data_of "$node")/orphans/$s-$(date +%s)-$(e3_hex6)
  e2e_priv mkdir -p "$orph/disk" || e2e_fail "plant the orphan"
  e2e_priv bash -c 'echo e2e-orphan >"$1/disk/x"' _ "$orph" || e2e_fail "plant the orphan"
  owner=$(e4_owner "$s")
  doomed=$(e2e4_doomed "$s")
  [ -n "$doomed" ] || e2e_fail "S has no manifest that only it keeps: nothing to prove"
  tr ',' '\n' <<<"$doomed" >"$p/doomed.keys"
  e2e4_snap unshared -doomed "$doomed" >"$p/u.keys" || e2e_fail "snapprobe unshared"
  [ "$(wc -l <"$p/u.keys")" -ge 16 ] || e2e_fail "only $(wc -l <"$p/u.keys") chunks are S's alone; U (64 MiB) alone is 16"
  e2e2_poll 60 e4_journal_there "$s" || e2e_fail "S's running command has no journal on the node"
  before=$(e2e4_delete_traces "$s" "$owner")
  echo "before the delete: $(tr '\n' ' ' <<<"$before")($(wc -l <"$p/doomed.keys") manifests of S that nothing else keeps)"
  why=$(e2e4_traces_why before "$before")
  [ -z "$why" ] || e2e_fail "before the delete:$why"

  e2e2_delete "$s"
  op=$(e2e4_op_of "$s")
  e2e4_op_released "$op" || e2e_fail "bbraft delete --wait returned before $op was released"
  echo "deletion $op released: $(e2e4_op_steps "$op")"
  e2e4_wait_gone "$op"
  echo "deletion $op completed: $(e2e4_op_steps "$op")"
  after=$(e2e4_delete_traces "$s" "$owner")
  echo "after the deletion: $(tr '\n' ' ' <<<"$after")"
  why=$(e2e4_traces_why after "$after")
  [ -z "$why" ] || e2e_fail "after the completed deletion:$why"
  line=$(e2e2_sql "SELECT count(*) FROM public.sandboxes WHERE id=:'id' AND name = '' AND env_sealed IS NULL" -v id="$s")
  [ "$line" = 1 ] || e2e_fail "the tombstone of S is not there or still has its name or environment"
  # What was made from S stays: F and a sandbox from V boot with A.
  e2e4_snap chunks "$(e2e2_sql "SELECT sn.manifest_key FROM public.saved_snapshots sv JOIN public.snapshots sn ON sn.id = sv.generation_id WHERE sv.name=:'n'" -v n="$v")" >"$p/a.keys" ||
    e2e_fail "the chunks of the saved snapshot"
  line=$(e2e4_snap present "$p/a.keys")
  [[ $line == "present "*" absent 0" ]] && [ "$(wc -l <"$p/a.keys")" -ge 1 ] || e2e_fail "the saved snapshot's chunks: $line"
  e2e4_resume "$api_key" "$f" "$work/p4/empty.json"
  e2e4_boots_with_a "$api_key" "$f" "the fork F after the deletion of S"
  printf '{"from":"%s","type":"small","ttlSeconds":7200}' "$v" >"$work/p4/create.json"
  v_copy=$(e2e4_new "$api_key" del-v "$work/p4/create.json")
  e2e4_boots_with_a "$api_key" "$v_copy" "a sandbox from the saved snapshot after the deletion of S"
  echo "kept: the saved snapshot's $(wc -l <"$p/a.keys") chunks are all there; F and a sandbox from $v boot and A checks"
  e2e2_delete "$f"
  e2e2_delete "$v_copy"
  code=$(E2E4_KEY=$api_key e2e4_api del-saved DELETE "/saved-snapshots/$v")
  [[ $code == 20? ]] || e2e_fail "removing the saved snapshot $v: HTTP $code"
  e2e4_gc_restore || e2e_fail "the lifecycle role is not back on the default collector"
  e2e_pass
}
e3_hex6() { e2e3_hex 6; }
e4_owner() { e2e4_owner_of "$1"; }
e4_objects_of() { [ "$(e2e2_sql "SELECT count(*) FROM public.command_output_segments WHERE sandbox_id=:'id' AND object_key IS NOT NULL" -v id="$1")" -ge 1 ]; }
e4_journal_there() { local -a dirs; mapfile -t dirs < <(e2e4_data_dirs); [ "$(e2e4_journals "$1" "${dirs[@]}")" -ge 1 ]; }
e2e4_nodeb_down_quiet() { ! e2e2_nodeb_alive || e2e2_nodeb_stop >/dev/null 2>&1 || true; }

# ---------------------------------------------------------------------------
# delete-offline
# ---------------------------------------------------------------------------
e2e4_node_stop() { # NODE_ID
  if [ "$1" = "$(e2e2_node_id a)" ]; then
    e2e_priv systemctl stop "$_e2e_node_service.service" || e2e_fail "stop node a"
  else
    e2e2_nodeb_stop || e2e_fail "stop node b"
  fi
}
e2e4_node_start() { # NODE_ID
  if [ "$1" = "$(e2e2_node_id a)" ]; then
    e2e3_node_restore
    e2e2_poll 120 e2e4_node_seen || e2e_fail "node a did not register again within 120s"
  else
    e2e4_nodeb_up
  fi
}
e2e4_offline_state() { # OPID SANDBOX: "node-step wait/released/reserved"
  e2e2_sql "SELECT coalesce((SELECT status || ':' || coalesce(wait, '-') FROM public.deletion_steps WHERE operation_id=:'op' AND step='node' LIMIT 1), 'none')
    || '/' || (SELECT CASE WHEN released_at IS NULL THEN 'held' ELSE 'released' END FROM public.deletion_operations WHERE id=:'op')
    || '/' || (SELECT CASE WHEN reserved_vcpus > 0 OR reserved_memory_mib > 0 OR reserved_disk_gib > 0 THEN 'reserved' ELSE 'free' END
               FROM public.sandboxes WHERE id=:'id')" -v op="$1" -v id="$2"
}

stage_p4_delete_offline() {
  e2e4_stage "delete-offline"
  trap 'e2e3_node_restore; e2e4_gc_restore; e2e4_nodeb_down_quiet' EXIT
  local s node op state i
  e2e4_gc_short
  e2e2_nodeb_alive || e2e4_nodeb_up
  printf '{"type":"small","ttlSeconds":7200}' >"$work/p4/create.json"
  s=$(e2e4_new "$api_key" off-s "$work/p4/create.json")
  e2e4_up "$api_key" "$s"
  e2e4_stopped "$s"
  node=$(e2e2_disk_node_of "$s")
  [ -n "$node" ] || e2e_fail "the stopped sandbox has no disk node"
  e2e4_node_stop "$node"
  echo "node $node, which holds the disk of $s, is stopped"
  e2e_ok "$B" delete "$s" --yes
  op=$(e2e4_op_of "$s")
  [ -n "$op" ] || e2e_fail "the delete made no operation"
  # For 90 s: the node step waits as offline, the deletion is not released, the
  # reservation is held (polled every 5 s).
  e2e2_poll 120 e4_offline_is "$op" "$s" || e2e_fail "the node step does not wait as offline: $(e2e4_offline_state "$op" "$s")"
  for ((i = 0; i < 18; i++)); do
    state=$(e2e4_offline_state "$op" "$s")
    [ "$state" = "pending:offline/held/reserved" ] || e2e_fail "while node $node is down: '$state', want 'pending:offline/held/reserved'"
    e2e4_api_held "$op" "while node $node is down"
    sleep 5
  done
  echo "for 90s with node $node down: node step pending:offline, not released (database and API), reservation held"
  e2e4_node_start "$node"
  e2e2_poll 180 e4_offline_is_done "$op" "$s" || e2e_fail "with node $node back the erase did not end within 180s: $(e2e4_offline_state "$op" "$s")"
  e2e4_op_released "$op" || e2e_fail "the API does not say $op is released after the erase"
  jq -e '[.steps[] | select(.step == "node") | .evidence.kind == "erase"] | (length > 0 and all)' "$work/secrets/deletion.body" >/dev/null ||
    e2e_fail "the node step's evidence is not an erase: $(e2e4_op_steps "$op")"
  echo "node $node back: node step done (erase), released, reservation free"
  e2e4_wait_gone "$op"
  echo "deletion $op completed: $(e2e4_op_steps "$op")"
  e2e4_gc_restore || e2e_fail "the lifecycle role is not back on the default collector"
  e2e_pass
}
e4_offline_is() { [ "$(e2e4_offline_state "$1" "$2")" = "pending:offline/held/reserved" ]; }
e4_offline_is_done() { [ "$(e2e4_offline_state "$1" "$2")" = "done:-/released/free" ]; }

# ---------------------------------------------------------------------------
# The third account (zdr_key, made in p4-tokens): its settings and sandboxes.
# ---------------------------------------------------------------------------
e2e4_retention() { # BODY_JSON WANT_STATUS
  printf '%s' "$1" >"$work/p4/retention.json"
  e2e4_call "$zdr_key" "$2" retention PATCH /account/data-retention "$work/p4/retention.json"
}
e2e4_third_reset() { # the third account as it was: everything off, its sandboxes deleted
  local id
  printf '{"enabled":false}' >"$work/p4/retention.json"
  (E2E4_KEY=$zdr_key e2e4_api retention PATCH /account/data-retention "$work/p4/retention.json") >/dev/null 2>&1 || true
  printf '{"monitoringOff":false}' >"$work/p4/retention.json"
  (E2E4_KEY=$zdr_key e2e4_api retention PATCH /account/data-retention "$work/p4/retention.json") >/dev/null 2>&1 || true
  for id in $(BBRAFT_API_KEY=$zdr_key timeout 30 "$B" list --all --json 2>/dev/null | jq -r '.sandboxes[]?.id' 2>/dev/null); do
    BBRAFT_API_KEY=$zdr_key timeout 240 "$B" delete "$id" --yes --wait >/dev/null 2>&1 || echo "the third account's $id was not deleted"
  done
}

# ---------------------------------------------------------------------------
# monitoring-off
# ---------------------------------------------------------------------------
stage_p4_monitoring_off() {
  e2e4_stage "monitoring-off"
  trap 'e2e4_third_reset' EXIT
  local off on t_off t_on code out pid x d=$work/secrets/monoff
  local -a dirs roots
  [ -n "${zdr_key:-}" ] || e2e_fail "the third account's key was not made (p4-tokens)"
  mkdir -p "$d"
  t_off=e2e-off-$(e2e3_hex 12) t_on=e2e-on-$(e2e3_hex 12)
  e2e4_retention '{"monitoringOff":true}' 200
  jq -e '.monitoringOff == true' "$work/secrets/retention.body" >/dev/null || e2e_fail "the answer does not say monitoringOff"
  printf '{"type":"small","ttlSeconds":7200,"monitoring":true}' >"$work/p4/create.json"
  code=$(E2E4_KEY=$zdr_key e2e4_api mon-create POST /sandboxes "$work/p4/create.json")
  [ "$code" = 409 ] && jq -e '.code == "monitoring_off_for_account"' "$work/secrets/mon-create.body" >/dev/null ||
    e2e_fail "monitoring:true with the account's monitoring off: HTTP $code $(jq -r '.code // empty' "$work/secrets/mon-create.body"), want 409 monitoring_off_for_account"
  printf '{"type":"small","ttlSeconds":7200}' >"$work/p4/create.json"
  off=$(e2e4_new "$zdr_key" mon-off "$work/p4/create.json")
  on=$(e2e4_new "$api_key" mon-on "$work/p4/create.json")
  e2e4_up "$zdr_key" "$off"
  e2e4_up "$api_key" "$on"
  e2e4_monitoring "$zdr_key" "$off" false "a sandbox of the account with monitoring off"
  # Commands of every kind in both, each printing its planted text; the
  # detached ones still run while the nodes are searched.
  for pid in sync stream detached; do
    case $pid in
      sync) printf '{"command":"echo %s","timeoutSeconds":20}' "$t_off" >"$work/p4/cmd.json" ;;
      stream) printf '{"command":"echo %s","stream":true,"timeoutSeconds":20}' "$t_off" >"$work/p4/cmd.json" ;;
      detached) printf '{"command":"echo %s; sleep 600","detached":true}' "$t_off" >"$work/p4/cmd.json" ;;
    esac
    e2e4_call "$zdr_key" 200 "mon-off-$pid" POST "/sandboxes/$off/commands" "$work/p4/cmd.json"
  done
  printf '{"command":"echo %s; sleep 600","detached":true}' "$t_on" >"$work/p4/cmd.json"
  e2e4_call "$api_key" 200 mon-on-detached POST "/sandboxes/$on/commands" "$work/p4/cmd.json"
  for pid in history processes; do
    case $pid in history) code=$(E2E4_KEY=$zdr_key e2e4_api mon-h GET "/sandboxes/$off/command-history") ;;
      processes) code=$(E2E4_KEY=$zdr_key e2e4_api mon-h GET "/sandboxes/$off/processes") ;; esac
    [ "$code" = 409 ] && jq -e '.code == "monitoring_off"' "$work/secrets/mon-h.body" >/dev/null ||
      e2e_fail "monitoring off: the $pid answers HTTP $code, want 409 monitoring_off"
  done
  e2e4_off_keeps "$off" "an account with monitoring off" "captured OR command <> ''"
  mapfile -t dirs < <(e2e4_data_dirs)
  e2e2_poll 60 e4_journal_there "$on" || e2e_fail "the monitored sandbox's running command has no journal: the search would prove nothing"
  [ "$(e2e4_journals "$off" "${dirs[@]}")" = 0 ] || e2e_fail "the sandbox with monitoring off has a journal on its node"
  (umask 077; printf 'off\t%s\ncontrol-on\t%s\n' "$t_off" "$t_on" >"$d/patterns")
  roots=()
  for x in "${dirs[@]}"; do if e2e_priv test -d "$x/output"; then roots+=("$x/output"); fi; done
  [ "${#roots[@]}" -ge 1 ] || e2e_fail "no node has an output directory"
  out=$(e2e_priv python3 -I -B "$E2E4_TOOL" find --patterns "$d/patterns" "${roots[@]}") ||
    e2e_fail "the search of the nodes' output directories failed"
  e2e4_found_ok "the nodes' output directories" "$out"
  echo "monitoring off: monitoring:true refused (409 monitoring_off_for_account), 409 for the history and the processes, no row, no journal; the monitored sandbox's journal and output are found"
  e2e4_retention '{"monitoringOff":false}' 200
  jq -e '.monitoringOff == false' "$work/secrets/retention.body" >/dev/null || e2e_fail "monitoringOff did not go back to false"
  e2e2_delete "$on"
  BBRAFT_API_KEY=$zdr_key e2e_ok "$B" delete "$off" --yes --wait
  e2e_pass
}

# ---------------------------------------------------------------------------
# zdr
# ---------------------------------------------------------------------------
e2e4_zdr_rows() { # ID: "records segments objects vm journals"
  local owner dirs vm=0 d
  owner=$(e4_owner "$1")
  mapfile -t dirs < <(e2e4_data_dirs)
  for d in "${dirs[@]}"; do vm=$((vm + $(e2e4_count_files "$d/vms" -maxdepth 1 -name "$1"))); done
  printf 'command-records %s\noutput-rows %s\noutput-objects %s\nvm-directory %s\njournals %s\n' \
    "$(e2e2_sql "SELECT count(*) FROM public.command_records WHERE sandbox_id=:'id'" -v id="$1")" \
    "$(e2e2_sql "SELECT count(*) FROM public.command_output_segments WHERE sandbox_id=:'id'" -v id="$1")" \
    "$(e2e4_snap count "logs/$owner/$1/" | awk '{ print $2 }')" "$vm" "$(e2e4_journals "$1" "${dirs[@]}")"
}
e4_zdr_steps_done() { # OPID: node, output and records proved
  [ "$(e2e2_sql "SELECT count(*) FROM public.deletion_steps WHERE operation_id=:'op' AND step IN ('node', 'output', 'records') AND status='pending'" -v op="$1")" = 0 ]
}

# e2e4_history_why FILE MARKER: prints nothing when a command of the history
# answer in FILE has MARKER in its text; else why not, with the commands the
# page held (80 characters each, at most 20).
e2e4_history_why() {
  local f=$1 m=$2 held
  jq -e --arg m "$m" '[(.commands // [])[].command | select(type == "string" and contains($m))] | length >= 1' "$f" >/dev/null 2>&1 && return 0
  held=$(jq -r '[(.commands // [])[:20][] | (.command // "" | .[:80])] | if length == 0 then "none" else join(" | ") end' "$f" 2>/dev/null) ||
    held="an answer that is not JSON"
  printf 'no command of the history holds %s; the page held: %s\n' "$m" "$held"
}

stage_p4_zdr() {
  e2e4_stage "zdr"
  trap 'e2e4_gc_restore; e2e4_third_reset' EXIT
  local z m spec want cmd code op gens before after why marker
  [ -n "${zdr_key:-}" ] || e2e_fail "the third account's key was not made (p4-tokens)"
  printf '{}' >"$work/p4/empty.json"
  e2e4_gc_short
  e2e4_retention '{"enabled":true,"confirmation":"delete archived sandbox data "}' 409
  e2e4_retention '{"enabled":true,"confirmation":"Delete archived sandbox data"}' 409
  e2e4_retention '{"enabled":true,"confirmation":"delete archived sandbox data"}' 200
  echo "zero data retention: a padded and a capitalized phrase refused (409), the exact one accepted"
  printf '{"type":"small","ttlSeconds":7200}' >"$work/p4/create.json"
  z=$(e2e4_new "$zdr_key" zdr-z "$work/p4/create.json")
  m=$(e2e4_new "$api_key" zdr-m "$work/p4/create.json")
  e2e4_up "$zdr_key" "$z"
  e2e4_up "$api_key" "$m"
  BBRAFT_API_KEY=$zdr_key e2e_ok "$B" push "$z" "$work/gen" --to "$E2E4_GUEST_DIR"
  e2e4_in "$zdr_key" "$z" chmod +x "$E2E4_GUEST_GEN" >/dev/null
  # While it runs: the history has the record and the output reads back by SHA.
  spec="-n 5242880 -write 65536"
  jq -n --arg c "$E2E4_GUEST_GEN $spec -out stdout" '{command: $c, timeoutSeconds: 120}' >"$work/p4/zdr-cmd.json"
  e2e4_call "$zdr_key" 200 zdr-cmd POST "/sandboxes/$z/commands" "$work/p4/zdr-cmd.json"
  cmd=$(jq -r '.commandId // empty' "$work/secrets/zdr-cmd.body")
  [ -n "$cmd" ] || e2e_fail "the command of the zdr sandbox has no commandId"
  want=$(e2e4_want stdout stdout "$spec") || e2e_fail "outputgen -dry"
  e2e4_use "$zdr_key" "$E2E4_API" "$work/secrets/zdr.curlrc"
  e2e2_poll 120 e4_zdr_read "$z" "$cmd" "$want" || e2e_fail "the output of the zdr sandbox does not read back by SHA while it runs: $(e2e4_why)"
  e2e4_use "$api_key" "$E2E4_API"
  e2e2_poll 180 e4_objects_of "$z" || e2e_fail "the output of the zdr sandbox is not in the object store within 180s"
  echo "while it runs: the record is there and its ${want%% *} bytes read back with SHA-256 ${want#* }"
  # Saving is refused.
  jq -n --arg id "$z" '{sandboxId: $id, name: "e2e-zdr-save"}' >"$work/p4/zdr-save.json"
  code=$(E2E4_KEY=$zdr_key e2e4_api zdr-save POST /saved-snapshots "$work/p4/zdr-save.json")
  [ "$code" = 409 ] && jq -e '.code == "zero_data_retention"' "$work/secrets/zdr-save.body" >/dev/null ||
    e2e_fail "saving a snapshot with zero data retention: HTTP $code $(jq -r '.code // empty' "$work/secrets/zdr-save.body" 2>/dev/null), want 409 zero_data_retention"
  # The CLI shell-quotes a command of several words ('echo' 'MARKER'), so the
  # history is searched for the marker, unique to this run, not for the line.
  marker=e2e-kept-$(e2e3_hex 6)
  e2e4_in "$api_key" "$m" echo "$marker" >/dev/null
  before=$(e2e4_zdr_rows "$z")
  why=$(e2e4_traces_why before "$(grep -v '^journals ' <<<"$before")")
  [ -z "$why" ] || e2e_fail "before the stop:$why"
  gens=$(e2e2_sql "SELECT count(*) FROM public.snapshots WHERE sandbox_id=:'id'" -v id="$z")
  echo "before the stop: $(tr '\n' ' ' <<<"$before")generations $gens"
  # The stop deletes it.
  # Through the API: the CLI would wait for a sandbox that is then gone.
  code=$(E2E4_KEY=$zdr_key e2e4_api zdr-stop POST "/sandboxes/$z/stop" "$work/p4/empty.json")
  [[ $code == 20? ]] || e2e_fail "the stop of the zdr sandbox: HTTP $code"
  e2e2_poll 120 e4_gone_404 "$z" || e2e_fail "GET of the stopped zdr sandbox does not answer 404 within 120s"
  op=$(e2e2_sql "SELECT id FROM public.deletion_operations WHERE target_id=:'id' AND reason='zdr'" -v id="$z")
  [ -n "$op" ] || e2e_fail "the stop made no deletion operation of reason zdr"
  [ "$(e2e2_sql "SELECT count(*) FROM public.snapshots WHERE sandbox_id=:'id'" -v id="$z")" = "$gens" ] ||
    e2e_fail "the stop of a zdr sandbox cut a generation"
  e2e2_poll 300 e4_zdr_steps_done "$op" || e2e_fail "the node, output and records steps of $op are not done within 300s: $(e2e4_op_steps "$op" "$zdr_key")"
  after=$(e2e4_zdr_rows "$z")
  why=$(e2e4_traces_why after "$after")
  [ -z "$why" ] || e2e_fail "after the zdr deletion:$why"
  echo "the stop deleted it: 404, operation $op of reason zdr, no new generation; $(tr '\n' ' ' <<<"$after")"
  # A plain stop of another account keeps its history.
  e2e4_stopped "$m"
  # The API filters on the marker (q), so the page does not depend on how many
  # commands the sandbox ran.
  code=$(E2E4_KEY=$api_key e2e4_api zdr-m-h GET "/sandboxes/$m/command-history?q=$marker")
  [ "$code" = 200 ] || e2e_fail "the stopped sandbox of the main account lost its history (HTTP $code)"
  why=$(e2e4_history_why "$work/secrets/zdr-m-h.body" "$marker")
  [ -z "$why" ] || e2e_fail "the stopped sandbox of the main account lost its history (HTTP $code): $why"
  echo "control: a stopped sandbox of the main account keeps its history"
  e2e4_wait_gone "$op" "$zdr_key"
  echo "deletion $op completed: $(e2e4_op_steps "$op" "$zdr_key")"
  e2e2_delete "$m"
  e2e4_retention '{"enabled":false}' 200
  e2e4_gc_restore || e2e_fail "the lifecycle role is not back on the default collector"
  e2e_pass
}
e4_zdr_read() { (e2e4_logs_verify "$1" "$2" stdout 1048576 "${3%% *}" "${3#* }") >/dev/null 2>&1; }
e4_gone_404() { [ "$(E2E4_KEY=$zdr_key e2e4_api zdr-get GET "/sandboxes/$1")" = 404 ]; }

# ---------------------------------------------------------------------------
# telemetry
# ---------------------------------------------------------------------------
# e2e4_otlp_why DIR SANDBOX NAME OUTPUT_TEXT HEADER_SHA: what the receiver kept
# is wrong when metrics with the sandbox's id and name or the sandbox.ready
# event did not arrive after the retries, a body holds the command's output, or
# a request came without the header's value. Prints the reason, or nothing.
e2e4_otlp_why() {
  local dir=$1 id=$2 name=$3 text=$4 sha=$5 idx=$1/index.tsv n f
  [ -s "$idx" ] || { echo "no request arrived"; return 0; }
  for f in /v1/metrics /v1/logs; do
    n=$(awk -F'\t' -v p="$f" '$2 == p && $3 == 503' "$idx" | wc -l)
    [ "$n" -ge 2 ] || { echo "$f was answered 503 $n times, want 2 (the retries were not tested)"; return 0; }
  done
  n=0
  while IFS=$'\t' read -r num path status _ _ hsha _; do
    [ "$hsha" = "$sha" ] || { echo "request $num ($path) came without the header's value"; return 0; }
    if grep -qF -- "$text" "$dir/$num.body"; then echo "request $num ($path) holds the command's output"; return 0; fi
    [ "$status" = 200 ] || continue
    case $path in
      /v1/metrics) grep -qF -- "$id" "$dir/$num.body" && grep -qF -- "$name" "$dir/$num.body" && n=$((n | 1)) ;;
      /v1/logs) grep -qF -- "$id" "$dir/$num.body" && grep -qF sandbox.ready "$dir/$num.body" && n=$((n | 2)) ;;
    esac
  done <"$idx"
  [ $((n & 1)) = 1 ] || { echo "no metrics with the sandbox's id and name were taken"; return 0; }
  [ $((n & 2)) = 2 ] || echo "no sandbox.ready event of the sandbox was taken"
}

stage_p4_telemetry() {
  e2e4_stage "telemetry"
  trap 'e2e4_probes_stop; e4_telemetry_off' EXIT
  local id name text hv hsha d=$work/p4/otlp why last="" i
  rm -rf "$d"
  mkdir -p "$d"
  e2e4_probes_new
  e2e4_probe timeout 1500 python3 -I -B "$E2E4_TOOL" otlp --dir "$d" --addr-file "$d/addr" --cert "$tls_dir/server.pem" \
    --key "$tls_dir/server.key" --header x-e2e-key --fail 2 --stop "$E2E4_PROBES/stop" --max 1450
  e2e2_poll 20 test -s "$d/addr" || e2e_fail "the receiver did not start"
  hv=$(e2e3_hex 24)
  e2e3_secret "$hv"
  hsha=$(printf %s "$hv" | sha256sum | cut -d' ' -f1)
  (umask 077; jq -n --arg e "https://$(cat "$d/addr")" --arg v "$hv" '{endpoint: $e, headers: {"x-e2e-key": $v}}' >"$work/secrets/telemetry.json")
  e2e4_call "$api_key" 200 telemetry PUT /telemetry "$work/secrets/telemetry.json"
  jq -e '.test.ok == false and .test.status == 503' "$work/secrets/telemetry.body" >/dev/null ||
    e2e_fail "the test export: $(jq -c '.test | {ok, status}' "$work/secrets/telemetry.body"), want ok false with 503 (the first answer)"
  ! grep -qF -- "$hv" "$work/secrets/telemetry.body" || e2e_fail "the answer of the PUT repeats the header's value"
  echo "destination set; its test export got the receiver's 503"
  name=e2e-otlp-$(e2e3_hex 6)
  text=e2e-otlp-output-$(e2e3_hex 12)
  jq -n --arg n "$name" '{type: "small", ttlSeconds: 7200, name: $n}' >"$work/p4/create.json"
  id=$(e2e4_new "$api_key" otlp "$work/p4/create.json")
  e2e4_up "$api_key" "$id"
  e2e4_in "$api_key" "$id" echo "$text" >/dev/null
  printf '{"command":"echo %s; sleep 600","detached":true}' "$text" >"$work/p4/cmd.json"
  e2e4_call "$api_key" 200 otlp-detached POST "/sandboxes/$id/commands" "$work/p4/cmd.json"
  # Until both arrived (metrics come after a backoff of 1 and 2 minutes),
  # noting whether lastError ever said 503.
  for ((i = 0; i < 180; i++)); do
    why=$(e2e4_otlp_why "$d" "$id" "$name" "$text" "$hsha")
    if [ -z "$last" ] && (E2E4_KEY=$api_key e2e4_api telemetry-get GET /telemetry) >/dev/null 2>&1 &&
      jq -e '.telemetry.lastError.status == 503' "$work/secrets/telemetry-get.body" >/dev/null 2>&1; then
      last=$(jq -r '.telemetry.lastError.message' "$work/secrets/telemetry-get.body")
    fi
    [ -n "$why" ] || break
    case $why in *"holds the command's output"* | *"without the header's value"*) break ;; esac
    sleep 5
  done
  [ -z "$why" ] || e2e_fail "telemetry: $why ($(wc -l <"$d/index.tsv" 2>/dev/null || echo 0) requests)"
  [ "$last" = "the receiver is not able to take requests now" ] ||
    e2e_fail "lastError never said the fixed text of a 503 (saw '${last:-nothing}')"
  ! grep -rqF -- "$hv" "$d" || e2e_fail "the receiver's files hold the header's value"
  echo "telemetry: $(wc -l <"$d/index.tsv") requests, 503 twice per path then 200; metrics with the sandbox's id and name and its sandbox.ready event arrived; lastError said '$last'; no body holds the command's output; every request had the header (by SHA-256)"
  e4_telemetry_off
  e2e2_delete "$id"
  e2e_pass
}
e4_telemetry_off() {
  (E2E4_KEY=$api_key e2e4_api telemetry-del DELETE /telemetry) >/dev/null 2>&1 || true
  rm -f "$work/secrets/telemetry.json"
}
