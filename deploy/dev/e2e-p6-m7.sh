# shellcheck shell=bash
# Phase 6, milestone 7: the recipe "many agents in parallel" (docs/recipes/parallel-agents.md), end to end. Sourced by
# e2e-p6.sh (never run on its own): it uses that script's helpers (m1_*, m3r_call_stdout) and those of the libraries it
# sources (e2e5_new, e2e2_delete, ...). Every command of the page is run here as the page has it; what differs is
# only what a mock needs (a marker word at the start of each prompt, and --model for the harnesses whose provider the
# stage points at the mock). No real key; Claude Code never runs (every sandbox has BBRAFT_AGENTS_DENY=claude and the
# stub of its install definition, as in the other stages).
#
# m7-parallel (bound 7000 s, the sum of its steps' limits). Two sandboxes of their own, a scripted mock unit
# (m7mock, 127.0.0.1:18097) in each, the harnesses codex, pi and opencode.
#   Part 1, sandbox A (BBRAFT_MAX_PARALLEL_CONVERSATIONS=3):
#     set-up (480): the sandbox, the kit, the mock unit, the agent server's hello.
#     install (1800): bbraft agents install for codex, pi and opencode (600 each); pi's and opencode's provider config
#       pointed at the mock; codex gets its provider from the sandbox environment through the agent server's merge.
#     burst (360): four prompts sent before the sandbox's first run (a fact only, no check): how many of them run at
#       once (M1 m7-parallel burst_before_any_run=N_of_4_at_once; the agent server reads the cap at its hello).
#     three at once (780): three detached prompts (codex, pi, opencode, one conversation each) whose answers wait 60 s
#       in the mock; checks: the mock's request times (arrival, taken from its record) of the three lie within 55 s of
#       each other, so all three were in flight together; the conversations list shows three running; a fourth prompt
#       is accepted and its run is "queued" or "sending" (not running) while the three run; its request reaches the mock
#       only after the first of the three answered (>= 59 s after the earliest arrival); every run finishes; each
#       conversation's events hold its own answer and no other conversation's, every event carries the conversation's id,
#       and `bbraft events ID --follow --convo C` prints that conversation's events only.
#     delete (300).
#   Part 2, sandbox B:
#     set-up (480), pi install (600), the repository made by the page's exec command (60), the prepared conversation
#       (300) and `bbraft conversations --json`'s first id (60).
#     fork (2 x 300) with --wait --json: the copy's history starts empty (no row copied), its disk brings the
#       conversation back (listed after the hello), a prompt with --resume runs in each copy (2 x 300), each
#       writes a different branch (task-a, task-b): the page's diff command prints each diff (2 x 60) and they differ as scripted.
#     the source: no task-* branch, the same HEAD, one prompt in its history (120).
#     delete the copies and B (3 x 300) and prove they are gone.

M7_KIT=/home/user/m7kit
M7_PORT=18097
M7_SLOW_MS=60000
M7_BURST_MS=15000
M7_A=""
M7_B=""

m7_g() { # SECONDS SUB ARGS...: m7g.sh in the target sandbox; its M1FAIL lines and a bad exit count as failures
  local secs=$1 rc=0 n
  shift
  m1_x "$secs" bash "$M7_KIT/m7g.sh" "$@" || rc=$?
  n=$(grep -c 'M1FAIL ' "$M1_CALL" || true)
  M1_FAILS=$((M1_FAILS + n))
  if [ "$rc" != 0 ]; then
    M1_FAILS=$((M1_FAILS + 1))
    m1_say "M1FAIL m7-parallel m7g.sh $1 exited $rc"
  fi
}

# m7_model H: the model flag the stage adds (the page names none: a real harness has its default).
m7_model() {
  case $1 in
    pi | opencode) printf '%s\n' "$M1_MODEL" ;;
    *) echo mock-model ;;
  esac
}

# m7_t MARK: the arrival time (epoch seconds) of the earliest answered request whose body holds MARK, in the target.
m7_t() { m1_in bash "$M7_KIT/m7g.sh" times "$1" | sed -n "s/^M7T $1=//p" | head -n 1; }

# m7_send H TEXT [FLAGS...]: bbraft prompt on the target, detached, as a JSON line; sets M7_PID and M7_CONV.
M7_PID=""
M7_CONV=""
m7_send() {
  local h=$1 text=$2 rc=0
  shift 2
  m1_cli 90 prompt "${M1_TARGET:-$M1_ID}" --provider "$h" --model "$(m7_model "$h")" --detach --json "$@" "$text" || rc=$?
  M7_PID=$(m1_queued promptId)
  M7_CONV=$(m1_queued conversationId)
  if [ "$rc" != 0 ] || [ -z "$M7_PID" ] || [ -z "$M7_CONV" ]; then
    m1_bad m7-parallel "the prompt '${text%% *}' was not accepted (exit $rc)"
    return 1
  fi
}

# m7_up NAME EXTRA_ENV_JSON: a sandbox with the claude deny and the mock's address, the kit pushed, the mock unit (not in a subshell: it prints; the id is M7_UP_ID)
# running and the agent server's hello seen; prints its id.
m7_up() {
  local id i mockurl=http://127.0.0.1:$M7_PORT/openai/v1 phkey="bbraft_ai_$(printf 'A%.0s' {1..43})"
  id=$(e2e5_new "$1" "$M1_TYPE" "$(jq -cn --arg d "$M1_DENY" --arg u "$mockurl" --arg ph "$phkey" --argjson x "$2" \
    '{ttlSeconds: 21600, env: ({BBRAFT_AGENTS_DENY: $d, OPENAI_API_KEY: $ph, OPENAI_BASE_URL: $u} + $x)}')")
  [[ $id == bx_* ]] || e2e_fail "no sandbox id"
  mkdir -p "$M1_OUT/m7kit"
  m7_emit_kit "$M1_OUT/m7kit"
  BBRAFT_API_KEY=$api_key "$B" push "$id" "$M1_OUT/kit" --to "$M1_GUEST" >"$work/logs/m7-push.out" 2>&1 ||
    e2e_fail "push the kit: $(tail -c 300 "$work/logs/m7-push.out" | e2e_redact)"
  BBRAFT_API_KEY=$api_key "$B" push "$id" "$M1_OUT/m7kit" --to "$M7_KIT" >"$work/logs/m7-push2.out" 2>&1 ||
    e2e_fail "push the m7 kit: $(tail -c 300 "$work/logs/m7-push2.out" | e2e_redact)"
  M1_TARGET=$id
  m1_x 60 chmod +x "$M1_GUEST/llmmock" "$M7_KIT/m7g.sh" || e2e_fail "chmod in the sandbox"
  m7_g 120 mock-prepare
  [ "$M1_FAILS" = 0 ] || e2e_fail "the set-up inside the sandbox failed: see the M1FAIL lines above"
  for ((i = 0; i < 120; i++)); do
    [ "$(e2e2_sql "SELECT count(*) FROM public.agent_runners WHERE sandbox_id=:'id'" -v id="$id")" = 1 ] && break
    sleep 1
  done
  [ "$(e2e2_sql "SELECT count(*) FROM public.agent_runners WHERE sandbox_id=:'id'" -v id="$id")" = 1 ] ||
    e2e_fail "the agent server of $id did not say hello within 120s"
  M7_UP_ID=$id
}

# m7_install H: the page's `bbraft agents install ID H` on the target, then the provider config for the mock.
m7_install() {
  local rc=0
  m1_cli 700 agents install "$M1_TARGET" "$1" || rc=$?
  [ "$rc" = 0 ] || e2e_fail "bbraft agents install $1 exited $rc"
  m7_g 60 cfg "$1"
}

# m7_answer ID CONV TEXT: the events of the conversation hold a response with TEXT.
m7_answer() {
  m1_all_events "$1" "conversation=$2"
  jq -e --arg t "$3" '[.events[] | select(.type == "response" and ((.data.content // "") | tostring | contains($t)))] | length >= 1' \
    "$work/secrets/m1-events.body" >/dev/null
}

stage_m7_parallel() {
  e2e_stage "m7-parallel"
  m1_begin
  local a b i h marks line n t tmin tmax t4 up pids
  local -a hs=(codex pi opencode) convs=() prompts=() fpid=() copies=() cconv=() cprompt=()

  # ---------------- Part 1: one sandbox, several tasks at once
  m7_up m7a '{"BBRAFT_MAX_PARALLEL_CONVERSATIONS": "3"}'
  a=$M7_UP_ID
  M7_A=$a
  M1_TARGET=$a
  echo "sandbox $a for part 1, created with BBRAFT_AGENTS_DENY=$M1_DENY and BBRAFT_MAX_PARALLEL_CONVERSATIONS=3"
  for h in "${hs[@]}"; do m7_install "$h"; done
  m7_gate

  # The burst before any run (a fact only): four prompts, then how many of them were in flight together.
  local -a bh=(codex pi opencode pi) bp=()
  for i in 1 2 3 4; do
    m7_send "${bh[$((i - 1))]}" "M7BURST-$i a burst task" --new || e2e_fail "the burst prompt $i was refused"
    bp+=("$M7_PID")
  done
  for i in 0 1 2 3; do m1_poll 300 "burst prompt $((i + 1)) finished" m1_run_is "$a" "${bp[$i]}" finished; done
  tmin=""
  local -a bt=()
  for i in 1 2 3 4; do
    t=$(m7_t "M7BURST-$i")
    [ -n "$t" ] || { m1_bad m7-parallel "the mock saw no request of M7BURST-$i"; continue; }
    bt+=("$t")
  done
  n=$(printf '%s\n' "${bt[@]}" | sort -n | awk -v s="$((M7_BURST_MS / 1000))" 'NR == 1 { m = $1 } $1 - m < s - 1 { c++ } END { print c + 0 }')
  m1_fact m7-parallel "burst_before_any_run=${n}_of_4_at_once (the environment's cap is 3, read at the agent server's hello; the burst's answers wait $((M7_BURST_MS / 1000)) s)"

  # Three at once, one conversation each, on three harnesses.
  local -a slow=(M7SLOW-CODEX M7SLOW-PI M7SLOW-OPENCODE) ans=(M7ANSWER-CODEX M7ANSWER-PI M7ANSWER-OPENCODE)
  for i in 0 1 2; do
    m7_send "${hs[$i]}" "${slow[$i]} the task of ${hs[$i]}" --new || e2e_fail "the prompt of ${hs[$i]} was refused"
    convs+=("$M7_CONV")
    prompts+=("$M7_PID")
  done
  m1_fact m7-parallel "three conversations: ${convs[*]}"
  # The capture proxy must know that this stream is abandoned by the client on purpose (the Ctrl-C below).
  printf "%s" "/api/v1/sandboxes/$a/events/stream" >"$work/capture/arm-cancel"
  m1_follow_start pi 400 "$a" --follow --convo "${convs[1]}"
  fpid=("$M1_STREAM_PID")
  m1_poll 180 "three conversations running" m7_running_is "$a" 3
  # The fourth, over the cap of three: accepted, waits, does not run.
  m7_send pi "M7QUEUED the fourth task" --new || e2e_fail "the fourth prompt was refused"
  local p4=$M7_PID c4=$M7_CONV st4
  st4=$(m1_run_status "$a" "$p4")
  m1_fact m7-parallel "fourth_prompt_status_while_three_run=$st4"
  case $st4 in
    queued | sending) ;;
    *) m1_bad m7-parallel "the fourth prompt's run is '$st4' while three run, want queued or sending" ;;
  esac
  m7_gate
  m1_get m1-convs "/sandboxes/$a/conversations"
  m1_fact m7-parallel "conversations_while_three_run=$(jq -c '[.conversations[] | {id, running}]' "$work/secrets/m1-convs.body")"
  m1_jq m7-parallel "the three conversations run" "$work/secrets/m1-convs.body" \
    '[.conversations[] | select(.running) | .id] as $r | all($ids[]; . as $i | $r | index($i) != null)' \
    --argjson ids "$(printf '%s\n' "${convs[@]}" | jq -R . | jq -sc .)"
  m1_fact m7-parallel "fourth_conversation_running_flag=$(jq -r --arg c "$c4" '[.conversations[] | select(.id == $c) | .running] | first // "unlisted"' "$work/secrets/m1-convs.body")"
  m7_gate
  for i in 0 1 2; do m1_poll 400 "${hs[$i]}'s prompt finished" m1_run_is "$a" "${prompts[$i]}" finished; done
  m1_poll 400 "the fourth prompt finished" m1_run_is "$a" "$p4" finished
  m1_follow_stop "${fpid[0]}"
  rm -f "$work/capture/arm-cancel"
  m1_fact m7-parallel "events_follow_convo_exit=$M1_STOP_RC"

  # Overlap and waiting, from the mock's own record of when each request arrived.
  local -a at=()
  for i in 0 1 2; do
    t=$(m7_t "${slow[$i]}")
    [ -n "$t" ] || m1_bad m7-parallel "the mock saw no request of ${slow[$i]}"
    at+=("$t")
  done
  t4=$(m7_t M7QUEUED)
  if [ "${#at[@]}" = 3 ] && [ -n "${at[0]}" ] && [ -n "${at[1]}" ] && [ -n "${at[2]}" ] && [ -n "$t4" ]; then
    tmin=$(printf '%s\n' "${at[@]}" | sort -n | head -n 1)
    tmax=$(printf '%s\n' "${at[@]}" | sort -n | tail -n 1)
    m1_fact m7-parallel "arrival_spread_of_the_three=$(awk -v a="$tmin" -v b="$tmax" 'BEGIN { printf "%.1f", b - a }')s (each answer waits $((M7_SLOW_MS / 1000))s), fourth_after_first=$(awk -v a="$tmin" -v b="$t4" 'BEGIN { printf "%.1f", b - a }')s"
    awk -v a="$tmin" -v b="$tmax" -v s="$((M7_SLOW_MS / 1000))" 'BEGIN { exit !(b - a < s - 5) }' ||
      m1_bad m7-parallel "the three requests arrived more than $((M7_SLOW_MS / 1000 - 5)) s apart: the turns did not overlap"
    awk -v a="$tmin" -v b="$t4" -v s="$((M7_SLOW_MS / 1000))" 'BEGIN { exit !(b - a >= s - 1) }' ||
      m1_bad m7-parallel "the fourth request reached the mock before any of the three had answered: it did not wait for a slot"
  else
    m1_bad m7-parallel "the mock's record lacks a request of the three or of the fourth"
  fi

  m7_gate
  # Each conversation finished with its own answer; the events are per conversation.
  convs+=("$c4")
  ans+=(M7ANSWER-QUEUED)
  for i in 0 1 2 3; do
    m7_answer "$a" "${convs[$i]}" "${ans[$i]}" || m1_bad m7-parallel "conversation $((i + 1)) has no response with ${ans[$i]}"
    for n in 0 1 2 3; do
      [ "$n" != "$i" ] || continue
      jq -e --arg t "${ans[$n]}" '[.events[] | tostring | select(contains($t))] | length == 0' "$work/secrets/m1-events.body" >/dev/null ||
        m1_bad m7-parallel "conversation $((i + 1)) holds the answer ${ans[$n]} of another conversation"
    done
    m1_jq m7-parallel "conversation $((i + 1)): every event carries its own conversation id" "$work/secrets/m1-events.body" \
      '(.events | length) >= 2 and all(.events[]; .conversationId == $c)' --arg c "${convs[$i]}"
  done
  m1_follow_events pi
  jq -e --arg c "${convs[1]}" --arg t M7ANSWER-PI \
    'length >= 2 and all(.[]; .conversationId == $c) and ([.[] | select(.type == "response" and ((.data.content // "") | tostring | contains($t)))] | length >= 1)' \
    "$M1_OUT/state/follow-pi.json" >/dev/null ||
    m1_bad m7-parallel "events --follow --convo printed events of another conversation, or not the answer"
  m1_get m1-convs "/sandboxes/$a/conversations"
  m1_jq m7-parallel "all four conversations are listed and none runs" "$work/secrets/m1-convs.body" \
    '[.conversations[] | select(.id as $i | $ids | index($i))] | length == 4 and all(.[]; .running == false)' \
    --argjson ids "$(printf '%s\n' "${convs[@]}" | jq -R . | jq -sc .)"
  m7_gate
  M1_TARGET=""
  e2e2_delete "$a"
  M7_A=""

  # ---------------- Part 2: fan out with copies
  m7_up m7b '{}'
  b=$M7_UP_ID
  M7_B=$b
  M1_TARGET=$b
  echo "sandbox $b for part 2, created with BBRAFT_AGENTS_DENY=$M1_DENY"
  m7_install pi
  [ "$M1_FAILS" = 0 ] || e2e_fail "the set-up failed: see the M1FAIL lines above"
  # The page's command makes the repository.
  m1_x 60 bash -c 'mkdir -p /home/user/web && cd /home/user/web && git init -q -b main && git config user.name agent &&
  git config user.email agent@example.com && echo "# web" > README.md && git add -A && git commit -qm start' ||
    m1_bad m7-parallel "the page's repository command failed"
  m1_cli 300 prompt "$b" --provider pi --model "$M1_MODEL" --new --json "M7PREP Read the repository and remember its layout." ||
    m1_bad m7-parallel "the prepared conversation's prompt did not finish"
  m7_gate
  local conv head0 head1 events0
  conv=$(m1_queued conversationId)
  m1_cli 60 conversations "$b" --json || m1_bad m7-parallel "bbraft conversations --json failed"
  [ "$(jq -rs '.[0].id // empty' "$M1_CALL")" = "$conv" ] ||
    m1_bad m7-parallel "the page's conversation lookup (conversations --json | jq -rs '.[0].id') is not the prepared conversation"
  head0=$(m1_in git -C /home/user/web rev-parse HEAD | tr -d '\n')
  m1_events "$b"
  events0=$(jq -r '.events | length' "$work/secrets/m1-events.body")

  local -a ns=(a b)
  for n in "${ns[@]}"; do
    m1_cli 600 fork "$b" --wait --json || m1_bad m7-parallel "bbraft fork --wait --json failed"
    local c
    c=$(jq -Rr 'fromjson? | select(type == "object" and .event == "ready") | .id // empty' "$M1_CALL" | head -n 1)
    [[ $c == bx_* ]] || e2e_fail "the fork printed no ready event with an id"
    e2e_ids+=("$c")
    copies+=("$c")
    m1_events "$c"
    m1_jq m7-parallel "copy $n: its history starts empty (a fork copies no rows)" "$work/secrets/m1-events.body" '.events | length == 0'
    m1_poll 180 "copy $n lists the conversation its disk brought" m7_lists_conv "$c" "$conv"
    M1_TARGET=$c
    m7_send pi "M7TASK-${n^^} On a new branch task-$n in /home/user/web, implement approach $n and commit it." --resume "$conv" ||
      e2e_fail "the prompt of copy $n was refused"
    cprompt+=("$M7_PID")
    M1_TARGET=$b
  done
  for i in 0 1; do m1_poll 400 "copy ${ns[$i]}'s prompt finished" m1_run_is "${copies[$i]}" "${cprompt[$i]}" finished; done
  local -a diffs=()
  for i in 0 1; do
    M1_TARGET=${copies[$i]}
    m1_x 60 git -C /home/user/web diff "main..task-${ns[$i]}" || m1_bad m7-parallel "the page's diff command failed in copy ${ns[$i]}"
    diffs+=("$(m3r_call_stdout)")
  done
  [[ ${diffs[0]} == *approach-a* && ${diffs[0]} != *approach-b* ]] || m1_bad m7-parallel "copy a's diff is not its own"
  [[ ${diffs[1]} == *approach-b* && ${diffs[1]} != *approach-a* ]] || m1_bad m7-parallel "copy b's diff is not its own"
  [ "${diffs[0]}" != "${diffs[1]}" ] || m1_bad m7-parallel "the two diffs are the same"
  m7_gate
  m1_fact m7-parallel "diffs: copy a has approach-a, copy b has approach-b, they differ"

  m7_gate
  # The source is untouched.
  M1_TARGET=$b
  head1=$(m1_in git -C /home/user/web rev-parse HEAD | tr -d '\n')
  [ "$head0" = "$head1" ] || m1_bad m7-parallel "the source's HEAD moved"
  [ -z "$(m1_in git -C /home/user/web branch --list 'task-*' | tr -d ' \n')" ] || m1_bad m7-parallel "the source has a task-* branch"
  m1_events "$b"
  [ "$(jq -r '.events | length' "$work/secrets/m1-events.body")" = "$events0" ] || m1_bad m7-parallel "the source's history changed"
  m1_fact m7-parallel "source untouched: same HEAD, no task branch, history of $events0 events"

  # Delete the copies and the source; they are gone.
  M1_TARGET=""
  for c in "${copies[@]}"; do e2e2_delete "$c"; done
  e2e2_delete "$b"
  M7_B=""
  "$B" list --all --json >"$work/secrets/m7-list.json" || e2e_fail "bbraft list"
  for c in "${copies[@]}" "$b"; do
    [ "$(jq -r --arg i "$c" '[.sandboxes[]?.id | select(. == $i)] | length' "$work/secrets/m7-list.json")" = 0 ] ||
      m1_bad m7-parallel "$c is still listed after its deletion"
  done
  m1_fact m7-parallel "the copies and the source are deleted"
  m1_end
}

# m7_gate: a failed check ends the stage at once, with its own message (the first red stops).
m7_gate() { [ "$M1_FAILS" = 0 ] || m1_end; }

m7_running_is() { # ID N: exactly N conversations run
  m1_get_ok m1-convs "/sandboxes/$1/conversations" &&
    [ "$(jq -r '[.conversations[] | select(.running)] | length' "$work/secrets/m1-convs.body")" = "$2" ]
}
m7_lists_conv() { # ID CONV: the sandbox lists the conversation
  m1_get_ok m1-convs "/sandboxes/$1/conversations" &&
    jq -e --arg c "$2" '[.conversations[] | select(.id == $c)] | length == 1' "$work/secrets/m1-convs.body" >/dev/null
}

# m7-parallel-restore (always run, silent when the stage did not run): a stage that ended early leaves its sandboxes to
# m1-cleanup, which deletes every sandbox of the run; nothing else of the host is changed by the stage.

m7_emit_kit() { # DIR
  cat >"$1/m7g.sh" <<'M7KIT_GUEST'
#!/usr/bin/env bash
# m7g.sh: the part of e2e-p6-m7.sh that runs inside the sandbox, as its normal user.
#   m7g.sh mock-prepare | cfg H | times MARK...
# A fact is "M1 m7-parallel key=value"; a failed check is "M1FAIL m7-parallel why".
set -uo pipefail

HOME=${HOME:-/home/user}
export HOME
KIT=$HOME/m7kit
# p6-m0.sh's library: find_bin, bin_of, setup_h (the harnesses' provider config).
# shellcheck source=/dev/null
. "$HOME/m0kit/m0lib.sh"
MOCK=http://127.0.0.1:18097
M7REC=$KIT/m7.rec

p() { printf 'M1 m7-parallel %s\n' "$*"; }
f() { printf 'M1FAIL m7-parallel %s\n' "$*"; }

do_mock_prepare() {
  local slow=60000 burst=15000 git="cd /home/user/web && git switch -q -c task-%s && echo approach-%s > %s.txt && git add -A && git commit -qm task-%s"
  local ta tb
  ta=$(printf "$git" a a a a)
  tb=$(printf "$git" b b b b)
  cat >"$KIT/m7.json" <<EOF
{"matchAnyUser": true, "scripts": [
  {"match": "M7BURST-1", "steps": [{"text": "M7ANSWER-BURST-1 done", "sleepMs": $burst}]},
  {"match": "M7BURST-2", "steps": [{"text": "M7ANSWER-BURST-2 done", "sleepMs": $burst}]},
  {"match": "M7BURST-3", "steps": [{"text": "M7ANSWER-BURST-3 done", "sleepMs": $burst}]},
  {"match": "M7BURST-4", "steps": [{"text": "M7ANSWER-BURST-4 done", "sleepMs": $burst}]},
  {"match": "M7SLOW-CODEX", "steps": [{"text": "M7ANSWER-CODEX done", "sleepMs": $slow}]},
  {"match": "M7SLOW-PI", "steps": [{"text": "M7ANSWER-PI done", "sleepMs": $slow}]},
  {"match": "M7SLOW-OPENCODE", "steps": [{"text": "M7ANSWER-OPENCODE done", "sleepMs": $slow}]},
  {"match": "M7QUEUED", "steps": [{"text": "M7ANSWER-QUEUED done"}]},
  {"match": "M7PREP", "steps": [{"text": "M7ANSWER-PREP the layout is README.md only"}]},
  {"match": "M7TASK-A", "steps": [
    {"tool": "shell", "command": "$ta"},
    {"text": "M7ANSWER-TASK-A done"}]},
  {"match": "M7TASK-B", "steps": [
    {"tool": "shell", "command": "$tb"},
    {"text": "M7ANSWER-TASK-B done"}]},
  {"steps": [{"text": "ready"}]}
]}
EOF
  : >"$M7REC"
  sudo tee /etc/systemd/system/m7mock.service >/dev/null <<EOF
[Unit]
Description=e2e-p6 m7 scripted mock LLM

[Service]
User=$(id -un)
ExecStart=$HOME/m0kit/llmmock -addr 127.0.0.1:18097 -script $KIT/m7.json -record $M7REC -record-bodies
Restart=always
RestartSec=1

[Install]
WantedBy=multi-user.target
EOF
  sudo systemctl daemon-reload || { f "systemctl daemon-reload failed"; return 0; }
  sudo systemctl enable --now m7mock.service >/dev/null 2>&1 || { f "the mock unit does not start"; return 0; }
  local i code=000
  for i in $(seq 1 50); do
    code=$(curl -s -o /dev/null --max-time 2 -w '%{http_code}' -H "Authorization: Bearer $KEY" "$MOCK/openai/v1/models" 2>/dev/null) || code=000
    [ "$code" = 200 ] && break
    sleep 0.2
  done
  p "mock_unit_models_status=$code"
  [ "$code" = 200 ] || f "the mock answers $code, not 200"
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
}

# cfg H: the harness's provider config pointed at the mock (codex gets its provider from the sandbox environment).
do_cfg() {
  case $1 in
    codex)
      p "codex-config=from the sandbox environment through the agent server's merge (no file written by the stage)"
      return 0
      ;;
  esac
  setup_h "$1" || { f "$1: setup_h found no binary"; return 0; }
  p "$1-config=pointed at the stage mock ($CFG_NOTE)"
}

# times MARK...: for each, the arrival time (epoch seconds, fractions kept) of the earliest answered request whose body
# holds the mark: "M7T MARK=TIME". A mark with no request prints nothing.
do_times() {
  local m
  [ -f "$M7REC" ] || return 0
  for m in "$@"; do
    jq -s -r --arg m "$m" '
      [.[] | select(.status == 200 and ((.body // "") | contains($m))) | .time] | sort | first // empty
      | (sub("\\.[0-9]+Z$"; "Z") | fromdate) as $s
      | ((capture("\\.(?<f>[0-9]+)Z$").f // "0") | ("0." + .) | tonumber) as $f
      | "M7T \($m)=\($s + $f)"' "$M7REC"
  done
}

cmd=${1:-}
shift || true
case $cmd in
  mock-prepare) do_mock_prepare ;;
  cfg) do_cfg "$@" ;;
  times) do_times "$@" ;;
  *) echo "m7g.sh: unknown command '$cmd'" >&2; exit 2 ;;
esac
M7KIT_GUEST
}
