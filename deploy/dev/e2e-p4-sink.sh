# shellcheck shell=bash
# shellcheck disable=SC2034,SC2154 # names shared with e2e-p1.sh to e2e-p4-data.sh, which come before this file
# The stage of e2e-p4.sh about the optional log sink, against a real parkana.
# e2e-p4.sh sources this file after e2e-p4-data.sh; it runs nothing by itself.
#
#   sink   a parkana 1.2.2 (BBRAFT_TEST_PARKANA) on loopback; the api, lifecycle
#          and logs roles restart with -logs.loki-url, -logs.loki-output and
#          -logs.loki-retention 1h, and go back to their flags at the end
#          a) a sandbox of the main account runs sync, stream and detached
#             commands that print planted lines: they are in parkana with
#             kind=command and the sandbox id; its ready event is there with
#             kind=event (the line has the type as the server records it,
#             "state.ready", not the webhook name sandbox.ready); the audit line
#             of a change of the account's data retention is there with
#             kind=audit
#          b) a sandbox of an account with zero data retention and a sandbox
#             with monitoring off run commands with other planted lines: after
#             a) arrived (the controls) and a later marker of the main account
#             arrived, nothing of them is in parkana, no line, no event
#          c) parkana stopped: sync and detached commands still answer in
#             time, their output reads back byte for byte from the history, the
#             logs role keeps collecting (output_complete_at); parkana started
#             again: a line written while it was down arrives
#          d) the main sandbox is deleted: its deletion has a sink step, pending
#             with wait time, due more than three hours after what was shipped
#             (an hour of retention and two hours); the deletion is released
#             and not completed. The stage does not wait for it. A sandbox whose
#             output was never shipped has no such step.
#
# BBRAFT_TEST_PARKANA missing or not an executable: the stage fails when
# E2E_REQUIRE_ALL or BBRAFT_TEST_REQUIRE_ALL is 1, else it prints one SKIP line.
# Every absence is checked only after something of the same kind was seen. The
# lines in parkana are read with its query API; counts only are printed. A wait
# that fails prints what parkana and the database hold for the sandbox
# (e2e4_sink_diag).

E2E4_SINK_RETENTION=1h
E2E4_PK_LIMIT=5000 # entries one query asks for; an answer that has them all may be cut
E2E4_SINK_WAIT=300 # seconds parkana gets to show a line that was pushed
E2E4_SINK_ANSWER=15 # seconds a command may take with parkana away
E2E4_SINK_PID=""
E2E4_SINK_URL=""
E2E4_SINK_DIR=""
E2E4_SINK_SAVED=()
E2E4_SINK_ROLES=0

E2E4_SINK_STAGES=(stage_p4_sink)

# e2e4_sink_need prints why the stage cannot run and returns 1 when it is to be
# skipped, 2 when it must fail (E2E_REQUIRE_ALL or BBRAFT_TEST_REQUIRE_ALL is 1),
# 0 (printing nothing) when parkana is there.
e2e4_sink_need() {
  local bin=${BBRAFT_TEST_PARKANA:-} why=""
  if [ -z "$bin" ]; then
    why="BBRAFT_TEST_PARKANA is not set (it names a parkana 1.2.2 binary)"
  elif [ ! -f "$bin" ] || [ ! -x "$bin" ]; then
    why="BBRAFT_TEST_PARKANA does not name an executable file"
  fi
  [ -n "$why" ] || return 0
  printf '%s\n' "$why"
  [ "${E2E_REQUIRE_ALL:-${BBRAFT_TEST_REQUIRE_ALL:-}}" = 1 ] && return 2
  return 1
}

# ---------------------------------------------------------------------------
# parkana
# ---------------------------------------------------------------------------
# e2e4_sink_run starts parkana in the background in its own session, with its
# data under $E2E4_SINK_DIR, a clean environment and a time limit, and records
# its process group leader in E2E4_SINK_PID.
e2e4_sink_run() {
  local d=$E2E4_SINK_DIR addr=${E2E4_SINK_URL#http://}
  (
    cd "$d" || exit 1
    exec env -i PATH="$PATH" HOME="$d" setsid timeout 3300 "$BBRAFT_TEST_PARKANA" \
      -http.addr "$addr" -data.dir "$d/data" \
      -ingest.flush-interval 1s -ingest.upload-interval 1s -ingest.upload-max-age 1s \
      >>"$d/parkana.log" 2>&1
  ) &
  E2E4_SINK_PID=$!
  printf '%s\n' "$E2E4_SINK_PID" >"$d/pid"
}
e2e4_sink_ready() { curl -fsS --max-time 3 -o /dev/null "$E2E4_SINK_URL/ready"; }

# e2e4_sink_halt stops parkana by its group, TERM first. It never exits: traps
# call it.
e2e4_sink_halt() {
  local pid=${E2E4_SINK_PID:-}
  [ -n "$pid" ] || return 0
  if ! e2e3_exited "$pid"; then
    kill -TERM -- "-$pid" 2>/dev/null || true
    e2e2_poll 20 e2e3_exited "$pid" || kill -KILL -- "-$pid" 2>/dev/null || true
    e2e2_poll 10 e2e3_exited "$pid" || echo "parkana did not end"
  fi
  E2E4_SINK_PID=""
  rm -f "${E2E4_SINK_DIR:-/nonexistent}/pid"
}

# ---------------------------------------------------------------------------
# The roles with the sink flags.
# ---------------------------------------------------------------------------
# e2e4_sink_roles_on restarts api, lifecycle and logs with the sink flags; the
# stage's trap calls e2e4_sink_roles_off.
e2e4_sink_roles_on() {
  local role
  E2E4_SINK_SAVED=("${e2e3_flags[@]}")
  for role in api lifecycle logs; do e2e4_role_kill9 "$role"; done
  E2E4_SINK_ROLES=1
  e2e3_flags+=(-logs.loki-url "$E2E4_SINK_URL" -logs.loki-output -logs.loki-retention "$E2E4_SINK_RETENTION")
  for role in api lifecycle logs; do e2e4_role_start "$role"; done
  echo "api, lifecycle and logs restarted with -logs.loki-url, -logs.loki-output and -logs.loki-retention $E2E4_SINK_RETENTION"
}

# e2e4_sink_roles_off puts the three roles back on the flags they had. It never
# exits: a trap calls it. Returns 1 when the roles do not answer again.
e2e4_sink_roles_off() {
  local role pid
  [ "$E2E4_SINK_ROLES" = 1 ] || return 0
  e2e3_flags=("${E2E4_SINK_SAVED[@]}")
  e2e3_roles_load
  for role in api lifecycle logs; do
    pid=${e2e3_role_pid[$role]:-}
    if [ -n "$pid" ] && ! e2e3_exited "$pid"; then
      kill -KILL -- "-$pid" 2>/dev/null || true
      e2e2_poll 10 e2e3_exited "$pid" || echo "the sink $role role did not end"
    fi
    rm -f "$work/pids/$role"
    e2e3_role_start "$role"
  done
  E2E4_SINK_ROLES=0
  if e2e2_poll 90 e2e3_roles_up; then
    echo "api, lifecycle and logs back on their own flags"
  else
    echo "the roles do not answer within 90s of the restore"
    return 1
  fi
}

# ---------------------------------------------------------------------------
# Reading parkana back.
# ---------------------------------------------------------------------------
# e2e4_pk_query LOGQL FILE: the streams of the last two hours that match, as
# parkana's query API answers (its stream labels hold the entry's structured
# metadata too).
e2e4_pk_query() {
  local now
  now=$(date +%s)
  curl -fsS --max-time 60 -G "$E2E4_SINK_URL/loki/api/v1/query_range" -o "$2" \
    --data-urlencode "query=$1" \
    --data-urlencode "start=$((now - 7200))000000000" --data-urlencode "end=$((now + 3600))000000000" \
    --data-urlencode "limit=$E2E4_PK_LIMIT" --data-urlencode "direction=forward"
}

# e2e4_pk_n KIND SANDBOX TEXT prints how many entries of the sink's service have
# that kind, that sandbox id and a line with that text; an empty argument is any.
# A kind is also put in the stream selector, so the answer holds that kind only,
# and a text in a line filter (`{...} |= "text"`), so it holds those lines only.
# It fails, printing nothing, when parkana did not answer with a result, and
# when it found none in an answer with E2E4_PK_LIMIT entries (the oldest come
# first: the one looked for may be past the cut). Either proves nothing;
# e2e4_pk_why says which it was.
e2e4_pk_n() {
  local f=$E2E4_SINK_DIR/q.json sel='{service_name="bbraft-server"}' n total
  [ -z "$1" ] || sel="{service_name=\"bbraft-server\", kind=\"$1\"}"
  # A text is also a LogQL line filter, so the answer holds the lines with it
  # and a long run of the same sandbox cannot push them past the limit. The jq
  # test below stays as the exact second check. A double quote is escaped; a
  # backslash or a line break has no meaning here and is refused.
  if [ -n "$3" ]; then
    case $3 in
      *\\* | *$'\n'* | *$'\r'*)
        printf 'the text %q cannot go into a LogQL line filter (a backslash or a line break)\n' "$3" >"$E2E4_SINK_DIR/q.why"
        return 1
        ;;
    esac
    sel="$sel |= \"${3//\"/\\\"}\""
  fi
  printf 'parkana did not answer\n' >"$E2E4_SINK_DIR/q.why"
  e2e4_pk_query "$sel" "$f" || return 1
  n=$(jq -e --arg k "$1" --arg s "$2" --arg t "$3" '[.data.result[] | .stream as $m | .values[]
      | select(($k == "" or $m.kind == $k) and ($s == "" or $m.sandbox_id == $s) and ($t == "" or (.[1] | contains($t))))] | length' "$f") || return 1
  total=$(jq -e '[.data.result[].values | length] | add // 0' "$f") || return 1
  if [ "$n" = 0 ] && [ "$total" -ge "$E2E4_PK_LIMIT" ]; then
    printf "parkana's answer was cut at %s entries\n" "$E2E4_PK_LIMIT" >"$E2E4_SINK_DIR/q.why"
    return 1
  fi
  : >"$E2E4_SINK_DIR/q.why"
  printf '%s\n' "$n"
}
e2e4_pk_seen() { local n; n=$(e2e4_pk_n "$@") && [ "$n" -ge 1 ]; }
# e2e4_pk_why: why the last e2e4_pk_n proved nothing ("" when it did).
e2e4_pk_why() { cat "$E2E4_SINK_DIR/q.why" 2>/dev/null; }

# e2e4_pk_wait WHAT KIND SANDBOX TEXT: the entry is in parkana within the bound;
# if not, what parkana and the database hold is printed before the failure.
e2e4_pk_wait() {
  local why
  e2e2_poll "$E2E4_SINK_WAIT" e2e4_pk_seen "$2" "$3" "$4" && return 0
  why=$(e2e4_pk_why)
  e2e4_sink_diag "$3"
  e2e_fail "$1 is not in parkana within ${E2E4_SINK_WAIT}s (kind '${2:-any}', sandbox '${3:-any}')${why:+: $why}"
}

# e2e4_sink_diag [SANDBOX] prints, counts and names only, where an entry may
# have stopped: parkana's entries by kind (and, of the sandbox, by kind and by
# event type), whether the answer was cut; the sandbox's events in the database
# with their sink mark (marked: a logs process took them), its monitoring and
# its account's retention row (no row, or zero data retention: nothing is
# shipped); how many events no logs process took yet; the sink's lines of the
# logs role (the server exposes no counters of the sink). It never exits.
e2e4_sink_diag() {
  local id=${1:-} f=$E2E4_SINK_DIR/diag.json
  echo "--- sink: what parkana and the database hold${id:+ for $id}"
  if e2e4_pk_query '{service_name="bbraft-server"}' "$f" 2>/dev/null && jq -e '.data.result' "$f" >/dev/null 2>&1; then
    echo "parkana, all entries by kind: $(jq -r '[.data.result[] | {k: (.stream.kind // "-"), n: (.values | length)}]
      | group_by(.k) | map("\(.[0].k)=\(map(.n) | add)") | join(" ") | if . == "" then "none" else . end' "$f")"
    jq -r --arg l "$E2E4_PK_LIMIT" '[.data.result[].values | length] | add // 0
      | if . >= ($l | tonumber) then "parkana: the answer has \(.) entries, the limit: it may be cut (oldest first)" else "parkana: \(.) entries in all" end' "$f"
    if [ -n "$id" ]; then
      echo "parkana, entries of $id by kind: $(jq -r --arg s "$id" '[.data.result[] | select(.stream.sandbox_id == $s)
        | {k: (.stream.kind // "-"), n: (.values | length)}] | group_by(.k) | map("\(.[0].k)=\(map(.n) | add)") | join(" ")
        | if . == "" then "none" else . end' "$f")"
      echo "parkana, events of $id by type: $(jq -r --arg s "$id" '[.data.result[] | select(.stream.sandbox_id == $s and .stream.kind == "event")
        | {k: (.stream.event_type // "-"), n: (.values | length)}] | group_by(.k) | map("\(.[0].k)=\(map(.n) | add)") | join(" ")
        | if . == "" then "none" else . end' "$f")"
    fi
  else
    echo "parkana: no answer to {service_name=\"bbraft-server\"}"
  fi
  if [ -n "$id" ]; then
    # e2e2_sql removes every blank: the values are joined without any.
    echo "database, events of $id (type:sink mark): $(e2e2_sql "SELECT coalesce(string_agg(type || ':'
        || CASE WHEN sink_shipped_at IS NULL THEN 'unmarked' ELSE 'marked' END, ',' ORDER BY id), 'none')
      FROM public.sandbox_events WHERE sandbox_id=:'id'" -v id="$id" 2>/dev/null || echo '(query failed)')"
    echo "database, $id: $(e2e2_sql "SELECT 'monitoring=' || s.monitoring || ',retention_row=' || (r.owner_id IS NOT NULL)
        || ',zero_data_retention=' || (r.zdr_enabled_at IS NOT NULL) || ',deleted=' || (s.deleted_at IS NOT NULL)
      FROM public.sandboxes s LEFT JOIN public.account_retention r ON r.owner_id = s.owner_id
      WHERE s.id=:'id'" -v id="$id" 2>/dev/null || echo '(query failed)')"
  fi
  echo "database, events no logs process took yet: $(e2e2_sql "SELECT count(*) FROM public.sandbox_events WHERE sink_shipped_at IS NULL" 2>/dev/null || echo '(query failed)')"
  echo "logs role, its last sink lines: $(grep -E 'logsink|sink' "$work/logs/server-logs.log" 2>/dev/null | tail -n 5 | e2e_redact | cut -c1-300 | tr '\n' '|')"
}

# e2e4_sink_line LABEL COUNT...: "found" lines for e2e4_found_ok.
e2e4_sink_found() { printf 'found %s %s\n' "$1" "$2"; }

# ---------------------------------------------------------------------------
# What the stage runs.
# ---------------------------------------------------------------------------
e2e4_sink_cmd() { # KEY ID MODE TEXT: a command that prints TEXT
  case $3 in
    sync) printf '{"command":"echo %s","timeoutSeconds":30}' "$4" >"$work/p4/sink-cmd.json" ;;
    stream) printf '{"command":"echo %s","stream":true,"timeoutSeconds":30}' "$4" >"$work/p4/sink-cmd.json" ;;
    detached) printf '{"command":"echo %s; sleep 3","detached":true}' "$4" >"$work/p4/sink-cmd.json" ;;
  esac
  e2e4_call "$1" 200 "sink-$3" POST "/sandboxes/$2/commands" "$work/p4/sink-cmd.json"
}

# e2e4_sink_step OP BOUND: "status:wait:after-bound:far" of the sink step of the
# deletion, or "none:-::" when it has none. after-bound: due at least three hours
# after BOUND (the shipped-until time in epoch seconds; an hour of retention and two more); far:
# and more than two hours from now.
e2e4_sink_step() {
  e2e2_sql "SELECT coalesce(s.status, 'none') || ':' || coalesce(s.wait, '-')
      || ':' || coalesce((coalesce(s.not_before, s.expected_by, o.expected_by) >= to_timestamp(:'bound'::double precision) + interval '3 hours')::text, '')
      || ':' || coalesce((coalesce(s.not_before, s.expected_by, o.expected_by) > now() + interval '2 hours')::text, '')
    FROM public.deletion_operations o LEFT JOIN public.deletion_steps s ON s.operation_id = o.id AND s.step = 'sink'
    WHERE o.id = :'op'" -v op="$1" -v bound="$2"
}

e2e4_sink_node_steps_done() { # OP: it has node steps and none is open
  [ "$(e2e2_sql "SELECT count(*) FILTER (WHERE status = 'done') || ':' || count(*) FILTER (WHERE status <> 'done')
    FROM public.deletion_steps WHERE operation_id = :'op' AND step = 'node'" -v op="$1" | sed -E 's/^[1-9][0-9]*:0$/ok/')" = ok ]
}

stage_p4_sink() {
  e2e4_stage "sink"
  local why rc=0 d=$work/p4/sink bin=${BBRAFT_TEST_PARKANA:-}
  why=$(e2e4_sink_need) || rc=$?
  case $rc in
    1)
      echo "SKIP sink: $why"
      printf '%s\n' "$why" >"$work/p4/sink.skip" # e2e3_soft below reads it: the summary says SKIP, not PASS
      return 0
      ;;
    2) e2e_fail "sink: $why (E2E_REQUIRE_ALL or BBRAFT_TEST_REQUIRE_ALL is 1)" ;;
  esac
  [ -n "${zdr_key:-}" ] || e2e_fail "the third account's key was not made (p4-tokens)"
  trap 'e2e4_sink_cleanup' EXIT
  E2E4_SINK_IDS=()
  local spool0 spool1 z n s port t_sync t_stream t_det t_z t_n t_mark t_down t_down2 line codeop op_n t0 t1 t_halt t_up bound step
  rm -rf "$d"
  mkdir -p "$d/data"
  E2E4_SINK_DIR=$d
  port=$(e2e2_free_ports 1)
  E2E4_SINK_URL=http://127.0.0.1:$port
  e2e4_use "$api_key" "$E2E4_API"
  e2e4_sink_run
  e2e2_poll 60 e2e4_sink_ready || e2e_fail "parkana was not ready within 60s (log tail: $(tail -n 3 "$d/parkana.log" 2>/dev/null | cut -c1-200))"
  line=$(curl -fsS --max-time 10 "$E2E4_SINK_URL/loki/api/v1/status/buildinfo" | jq -r '.parkanaVersion // empty')
  [[ $line == *1.2.2* ]] || e2e_fail "parkana reports version '$line', want 1.2.2"
  echo "parkana $line on 127.0.0.1:$port, data under the run's work directory, upload every second"
  e2e4_sink_roles_on

  # ---- a) ----
  t_sync=e2e-sink-sync-$(e2e3_hex 8) t_stream=e2e-sink-stream-$(e2e3_hex 8) t_det=e2e-sink-det-$(e2e3_hex 8)
  t_z=e2e-sink-zdr-$(e2e3_hex 8) t_n=e2e-sink-nomon-$(e2e3_hex 8) t_mark=e2e-sink-mark-$(e2e3_hex 8)
  t_down=e2e-sink-down-$(e2e3_hex 8) t_down2=e2e-sink-down2-$(e2e3_hex 8)
  e2e4_retention '{"enabled":true,"confirmation":"delete archived sandbox data"}' 200
  printf '{"type":"small","ttlSeconds":7200}' >"$work/p4/create.json"
  z=$(e2e4_new "$zdr_key" sink-z "$work/p4/create.json")
  printf '{"type":"small","ttlSeconds":7200,"monitoring":false}' >"$work/p4/create.json"
  n=$(e2e4_new "$api_key" sink-n "$work/p4/create.json")
  printf '{"type":"small","ttlSeconds":7200}' >"$work/p4/create.json"
  s=$(e2e4_new "$api_key" sink-s "$work/p4/create.json")
  E2E4_SINK_IDS=("$n" "$s")
  e2e4_up "$zdr_key" "$z"
  e2e4_up "$api_key" "$n"
  e2e4_up "$api_key" "$s"
  e2e4_monitoring "$api_key" "$n" false "the sandbox created with monitoring false"
  e2e4_monitoring "$api_key" "$s" true "the sandbox of the main account"
  # The sandboxes of b) first, so that their events and output come before the
  # main sandbox's.
  e2e4_sink_cmd "$zdr_key" "$z" sync "$t_z"
  e2e4_sink_cmd "$zdr_key" "$z" detached "$t_z"
  e2e4_sink_cmd "$api_key" "$n" sync "$t_n"
  e2e4_sink_cmd "$api_key" "$n" detached "$t_n"
  e2e2_poll 180 e4_has_output "$z" || e2e_fail "the output of the zero-data-retention sandbox is not stored within 180s: the collector never looked at it, so its absence in parkana would prove nothing"
  e2e4_sink_cmd "$api_key" "$s" sync "$t_sync"
  e2e4_sink_cmd "$api_key" "$s" stream "$t_stream"
  e2e4_sink_cmd "$api_key" "$s" detached "$t_det"
  e2e4_pk_wait "the line of the sync command" command "$s" "$t_sync"
  e2e4_pk_wait "the line of the stream command" command "$s" "$t_stream"
  e2e4_pk_wait "the line of the detached command" command "$s" "$t_det"
  e2e4_pk_wait "the ready event (state.ready)" event "$s" '"type":"state.ready"'
  e2e4_pk_wait "the audit line of the retention change" audit "" "api: data retention changed"
  echo "a) in parkana: the lines of a sync, a stream and a detached command (kind command, with the sandbox id), the state.ready event (kind event), an audit line (kind audit)"

  # ---- b) ----
  e2e4_sink_cmd "$api_key" "$s" sync "$t_mark"
  e2e4_pk_wait "the marker of the main account" command "$s" "$t_mark"
  sleep 5
  why=$(e2e4_sink_absent "$s" "$z" "$n" "$t_sync $t_stream $t_det $t_mark" "$t_z $t_n")
  [ -z "$why" ] || e2e_fail "$why"
  echo "b) controls arrived ($(e2e4_sink_absent_summary)); nothing of the zero-data-retention sandbox or of the sandbox with monitoring off is in parkana"

  # ---- c) ----
  e2e4_use "$api_key" "$E2E4_API"
  printf '{"command":"echo %s","timeoutSeconds":30}' "$t_down" >"$work/p4/sink-cmd.json"
  spool0=$(e4_spooled_rows)
  e2e4_sink_halt
  t_halt=$(e2e4_ms)
  e2e4_sink_ready && e2e_fail "parkana still answers after it was stopped"
  t0=$(e2e4_ms)
  e2e4_call "$api_key" 200 sink-down POST "/sandboxes/$s/commands" "$work/p4/sink-cmd.json"
  t1=$(e2e4_ms)
  [ $((t1 - t0)) -le $((E2E4_SINK_ANSWER * 1000)) ] || e2e_fail "a sync command took $((t1 - t0)) ms with parkana stopped, want at most $((E2E4_SINK_ANSWER * 1000))"
  e2e4_sink_cmd "$api_key" "$s" detached "$t_down2"
  E2E4_LABEL_SUFFIX=-sinkdown
  BBRAFT_API_KEY=$api_key e2e_ok "$B" push "$s" "$work/gen" --to "$E2E4_GUEST_DIR"
  e2e4_in "$api_key" "$s" chmod +x "$E2E4_GUEST_GEN" >/dev/null
  t0=$(e2e4_ms)
  e2e4_run "$s" sync "sink-sync$E2E4_LABEL_SUFFIX" both "-n 1048576 -write 65536" 0
  t1=$(e2e4_ms)
  [ $((t1 - t0)) -le $((E2E4_SINK_ANSWER * 1000 * 4)) ] || e2e_fail "a sync command with output took $((t1 - t0)) ms with parkana stopped, want at most $((E2E4_SINK_ANSWER * 4000))"
  e2e4_run "$s" detached "sink-detached$E2E4_LABEL_SUFFIX" both "-n 1048576 -write 65536" 0
  e2e4_complete "$s" 180
  e2e4_verify_all "$s" 4096
  E2E4_LABEL_SUFFIX=""
  spool1=$(e4_spooled_rows)
  [ "$spool1" -le "$spool0" ] || e2e_fail "the logs role's spool grew while parkana was down: $spool0 spooled segments before, $spool1 after"
  echo "c) with parkana stopped: commands answered in time, the history reads back byte for byte, the logs role collected every output, spooled segments $spool0 before and $spool1 after"
  e2e4_sink_run
  t_up=$(e2e4_ms)
  echo "c) parkana was down for $(((t_up - t_halt) / 1000))s (from its stop to its start)"
  e2e2_poll 60 e2e4_sink_ready || e2e_fail "parkana did not come back within 60s"
  e2e4_pk_wait "the line written while parkana was down (a sync command)" command "$s" "$t_down"
  e2e4_pk_wait "the line written while parkana was down (a detached command)" command "$s" "$t_down2"
  echo "c) parkana started again: the lines written while it was down arrived"

  # ---- d) ----
  e2e4_use "$api_key" "$E2E4_API"
  # In epoch seconds: e2e2_sql removes every space, so a timestamp's text
  # ("2026-12-17 06:15:43+00") would not parse again.
  bound=$(e2e2_sql "SELECT coalesce(extract(epoch FROM sink_output_until)::text, '') FROM public.sandboxes WHERE id=:'id'" -v id="$s")
  [ -n "$bound" ] || e2e_fail "the main sandbox has no shipped-until time: nothing of it was recorded as shipped"
  e2e2_delete "$s"
  op=$(e2e4_op_of "$s")
  [ -n "$op" ] || e2e_fail "the delete made no operation"
  step=$(e2e4_sink_step "$op" "$bound")
  [ "$step" = "pending:time:true:true" ] ||
    e2e_fail "the sink step of $op reads '$step', want pending:time:true:true (pending, waiting for time, due 3 hours after what was shipped and more than 2 hours from now): $(e2e4_op_steps "$op")"
  e2e4_sink_node_steps_done "$op" || e2e_fail "the node steps of $op are not done: $(e2e4_op_steps "$op")"
  e2e4_op_released "$op" || e2e_fail "the API does not say $op is released"
  [ "$(e2e4_op_status "$op")" != completed ] || e2e_fail "the deletion $op completed with a sink step that waits for hours"
  echo "d) the deletion of the main sandbox: $(e2e4_op_steps "$op") released, not completed; the sink step is due 3+ hours after what was shipped (not waited for)"
  # Nothing shipped for the other two: their deletions have no sink step.
  e2e2_delete "$n"
  op_n=$(e2e4_op_of "$n")
  [ "$(e2e4_sink_step "$op_n" "$bound" | cut -d: -f1)" = none ] || e2e_fail "the sandbox with monitoring off got a sink step"
  BBRAFT_API_KEY=$zdr_key e2e_ok "$B" delete "$z" --yes --wait
  code=$(e2e2_sql "SELECT count(*) FROM public.deletion_steps WHERE step='sink' AND operation_id=(SELECT id FROM public.deletion_operations WHERE target_id=:'id' ORDER BY requested_at DESC LIMIT 1)" -v id="$z")
  [ "$code" = 0 ] || e2e_fail "the zero-data-retention sandbox got a sink step"
  echo "d) control: the deletions of the sandbox with monitoring off and of the zero-data-retention sandbox have no sink step"
  e2e4_retention '{"enabled":false}' 200
  e2e4_sink_roles_off || e2e_fail "the roles are not back on their flags"
  e2e4_sink_halt
  e2e_pass
}
e4_spooled_rows() { e2e2_sql "SELECT count(*) FROM public.command_output_segments WHERE spooled"; }

# e2e4_sink_cleanup is the stage's EXIT trap, also after a failure: the roles
# back on their flags, parkana stopped, the sandboxes of the main account that
# are still there deleted, and the third account as it was (zero data
# retention off, its sandboxes deleted), so that every other stage starts clean.
# It never exits.
e2e4_sink_cleanup() {
  local id
  e2e4_sink_roles_off || true
  e2e4_sink_halt
  for id in "${E2E4_SINK_IDS[@]}"; do
    [ "$(e2e2_sql "SELECT count(*) FROM public.sandboxes WHERE id=:'id' AND deleted_at IS NULL" -v id="$id" 2>/dev/null)" = 1 ] || continue
    BBRAFT_API_KEY=$api_key timeout 240 "$B" delete "$id" --yes --wait >/dev/null 2>&1 || echo "$id was not deleted"
  done
  e2e4_third_reset
}

# A skipped sink stage is a PASS to e2e3_soft; the summary says SKIP and why.
eval "$(declare -f e2e3_soft | sed '1s/^e2e3_soft/e2e3_soft_p4_base/')"
e2e3_soft() {
  local n
  e2e3_soft_p4_base "$@"
  if [ "$1" = stage_p4_sink ] && [ -s "${work:-/nonexistent}/p4/sink.skip" ]; then
    n=$((${#e2e_results[@]} - 1))
    if [[ ${e2e_results[n]} == "PASS sink "* ]]; then
      e2e_results[n]="SKIP sink (1 stage skipped, nothing of it ran): $(cat "$work/p4/sink.skip")"
    fi
  fi
}
e4_has_output() { [ "$(e2e2_sql "SELECT count(*) FROM public.command_output_segments WHERE sandbox_id=:'id'" -v id="$1")" -ge 1 ]; }

# e2e4_sink_absent MAIN ZDR NOMON CONTROL_TEXTS ABSENT_TEXTS prints what is wrong
# with what parkana holds, or nothing: every control must have been seen (the
# main sandbox's entries of every kind, its planted lines), and no entry of the
# other two sandboxes or with their planted text may be there. The counts are
# kept for e2e4_sink_absent_summary.
e2e4_sink_absent() {
  local main=$1 zdr=$2 nomon=$3 t out="" n
  for t in $4; do
    n=$(e2e4_pk_n "" "$main" "$t") || { echo "parkana proved nothing for $t: $(e2e4_pk_why)"; return 0; }
    out+=$(e2e4_sink_found "control-$t" "$n")$'\n'
  done
  n=$(e2e4_pk_n command "$main" "") || { echo "parkana proved nothing for the main sandbox's output: $(e2e4_pk_why)"; return 0; }
  out+=$(e2e4_sink_found control-main-command "$n")$'\n'
  n=$(e2e4_pk_n event "$main" "") || { echo "parkana proved nothing for the main sandbox's events: $(e2e4_pk_why)"; return 0; }
  out+=$(e2e4_sink_found control-main-event "$n")$'\n'
  for t in $5; do
    n=$(e2e4_pk_n "" "" "$t") || { echo "parkana proved nothing for $t: $(e2e4_pk_why)"; return 0; }
    out+=$(e2e4_sink_found "text-$t" "$n")$'\n'
  done
  n=$(e2e4_pk_n "" "$zdr" "") || { echo "parkana proved nothing for the zero-data-retention sandbox: $(e2e4_pk_why)"; return 0; }
  out+=$(e2e4_sink_found entries-of-zdr "$n")$'\n'
  n=$(e2e4_pk_n "" "$nomon" "") || { echo "parkana proved nothing for the sandbox with monitoring off: $(e2e4_pk_why)"; return 0; }
  out+=$(e2e4_sink_found entries-of-nomon "$n")$'\n'
  printf '%s' "$out" >"$E2E4_SINK_DIR/found"
  e2e4_found_why "$out"
}
# e2e4_sink_absent_summary: the controls' counts of the last e2e4_sink_absent
# (the planted texts' random part is left out).
e2e4_sink_absent_summary() {
  awk '$2 ~ /^control-/ { n++; sub(/-[0-9a-f]+$/, "", $2); printf "%s%s=%s", (n > 1 ? " " : ""), $2, $3 }' "$E2E4_SINK_DIR/found"
}
