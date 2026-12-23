#!/usr/bin/env bash
# Phase 6, milestone 1: the agent API, the agent server and the OpenCode adapter,
# end to end on a THROWAWAY KVM host.
#
# Like p6-m0.sh (whose set-up, kit pieces and decoding it reuses) this sources
# e2e-p5.sh, and through it e2e-p4.sh, as a library:
#
#   BBRAFT_TEST_DATABASE_URL=postgres://... bash deploy/dev/e2e-p6.sh \
#     2>&1 | tee ~/p6-m1.out
#
# It needs what e2e-p5.sh needs (KVM, vhost-vsock, Postgres, QEMU, Go, garage,
# jq, ...), a guest image that has the agent server (Phase 6 part B), and
# outbound network from the sandbox (the OpenCode installer, npm, the Kimi and
# Prime installers). No real API key is used anywhere: every harness gets the
# dummy key sk-mock-not-a-key and a base URL that points at internal/llmmock, a
# static binary this script builds on the host, uploads into the sandbox and
# runs there as a systemd unit (m1mock) on 127.0.0.1:18080, so that it is up
# again after every boot.
#
# CLAUDE CODE IS NEVER INSTALLED, DOWNLOADED OR STARTED HERE (the user's rule),
# not even against the mock:
#   - every sandbox of the run is created with BBRAFT_AGENTS_DENY=claude in its
#     environment, and every prompt names provider opencode, except the one of
#     m1-deny, which must fail at once;
#   - as a second line, the sandbox's claude install definition
#     (/usr/local/share/bbraft/agents/claude.sh) is replaced by a stub that
#     refuses and leaves a marker, so that a deny that did not apply could not
#     download anything; m1-deny is not sent unless the stub is in place;
#   - the no-claude stage (always run) fails the whole run loudly when a
#     claude binary, a ~/.claude, a marker of the stub, a request to the mock's
#     /anthropic routes or a mention of the claude/anthropic hosts is found in
#     the sandboxes (and in the host's logs).
#
# Stages (each ends in one PASS or FAIL line; a failed stage is counted and the
# run goes on; only a set-up failure stops it). Bounds are seconds, the sum of
# the time limits of the stage's steps; a run's overall time limit is sized from them (the
# set-up stages before m1-prepare are the ones of every e2e run and not
# counted):
#
#   m2-pool-agents 3400  (B5p) the server restarted with -pool.agents pi,opencode and a pool of one: a ready pool VM
#                        (agents=opencode,pi on its row), a sandbox that takes it has pi and opencode on the user's
#                        path before any prompt, a pi prompt's time to its first event with no install tool call, and
#                        the deny guard (a start with BBRAFT_AGENTS_DENY=claude and -pool.agents claude exits with the
#                        error). m2-pool-agents-restore (always run) puts the pool and the flags back.
#   m4-proxy       9910  (M4) harnesses through the AI credentials proxy (deploy/dev/e2e-p6-m4.sh, whose header has the
#                        steps and their limits): the server roles restarted with -aiproxy.* and a -roles aiproxy process,
#                        the node with its AI proxy forward, a host mock behind a key spy (it logs hashes and analysis
#                        only, never a key, a placeholder or a body), a profile with dummy keys, a fresh sandbox (the
#                        claude deny, the kit) that holds placeholders only; opencode, pi, codex and kimi two turns each
#                        (keys swapped, placeholders kept out, include_usage and prompt_cache_key splices, the cache
#                        prefix), the usage within 15 s, block and unblock, the placeholder dead after a stop and new
#                        after a disk boot, the forward and nothing else of the host, a custom API on a private address
#                        and one on loopback refused, the no-claude rule kept. It runs before m2-pool-agents (its
#                        restarts never touch the pool) and puts the servers and the node back at its end;
#                        m4-proxy-restore (always run, 600) does it when the stage could not and proves it.
#   m5-desktop    11210  (M5) the desktop, the browser-only view, the recorder and computer use in every non-Claude harness
#                        (deploy/dev/e2e-p6-m5.sh, whose header has the steps and their limits): image facts (Chromium, its
#                        sandbox and AppArmor profile), the desktop and browser views through the edge (fragment ticket,
#                        bootstrap page, view cookie, websocket 101, an aged ticket refused, _token 410, a desktop ticket
#                        on the browser host refused), bad profile directories 400, the recorder, get_screen_size through
#                        each harness (a SKIP line for one that does not install), one harness driving the whole tool set,
#                        and the local route's callers. It runs in a sandbox of its own, before m2-pool-agents.
#   m6-stream      3300  (M6) the desktop video stream (deploy/dev/e2e-p6-m6.sh, whose header has the steps and their limits):
#                        through the real edge and the real viewer page, opened in a client sandbox's Chromium from the URL
#                        the API returns (the client's TLS terminator to the node's forward is the only test-only part):
#                        gate refusals (no cookie 401, foreign Origin 403, the browser-only host 404), the viewer with at
#                        least 100 frames at the type's cap fps, a key and a click through the viewer, input-to-photon p50
#                        and p95 over 30 samples (p95 under 100 ms), restartMs as a fact (flagged over 300 ms), 50 ms and 1 %
#                        loss for 60 s (drops counted, p95 under 500 ms, the rate back within 10 s), the fall back to noVNC
#                        (?vnc=1, and by itself with the streamer stopped), 6082 on 127.0.0.1 only. It runs in two sandboxes
#                        of its own, after m5-desktop; m6-stream-restore (always run, 600) deletes them and puts the node's
#                        forward back when the stage could not.
#   m7-parallel    7000  (M7) the recipe docs/recipes/parallel-agents.md (deploy/dev/e2e-p6-m7.sh, whose header has the steps
#                        and their limits): three conversations on three harnesses at once in one sandbox (the mock's request
#                        times overlap), a fourth over a cap of three waits queued, per-conversation events and follow, then
#                        two forks of a prepared sandbox each run a different task, differ as scripted, leave the source
#                        untouched and are deleted. It runs in sandboxes of its own, before m2-pool-agents.
#   set-up:    preflight build image helpers services node p4-prepare m1-prepare
#                m1-prepare 1500  the rendered node unit checked (as
#                                  p5-prepare, no pool), llmmock built, one
#                                  default sandbox (BBRAFT_AGENTS_DENY=claude),
#                                  the kit pushed, the mock unit, the OpenCode
#                                  config, the claude stub; waits for the agent
#                                  server's hello
#   features:
#     m0b-sums       900  facts, no harness installed and none run: the
#                         sizes and sha256 of the pinned Python builds that
#                         vibe's installer hands to uv (runs 1 and 2, the
#                         vendor scripts, lockfiles and artifact sums, are kept
#                         in the p6-a6i cache). Then claude-lock-facts: the
#                         lockfile of Claude Code from the registry's metadata
#                         only (npm view, npm install --package-lock-only
#                         --ignore-scripts; no tarball, no install, no run),
#                         asserting no .tgz request, no node_modules and no
#                         claude program. SUMS_ONLY=claude runs only that step.
#     m2-install    6000  the pinned installers (images/agents), in a sandbox of
#                         their own with the claude deny and stub: for each of
#                         opencode, kimi, prime, codex, pi and mistral,
#                         `bbraft-agents install <h>` through the CLI's exec as
#                         the user, its time and the disk it adds, the version
#                         against the pin, a second install that must find the
#                         first one verified, facts on how the harness updates
#                         itself (--help, names in its files, the hosts a
#                         --version run reaches for through a refusing proxy); then the same
#                         install against a copy of the agents directory with
#                         one sum (or one lockfile integrity) changed, which
#                         must fail with a checksum message and leave no
#                         binary. `bbraft-agents install claude` must exit 3.
#     m2-switch     2400  a harness switch in one conversation, in a fresh
#                         sandbox of its own (the claude deny, the kit, the
#                         mock): prompt 1 on opencode, prompt 2 on pi, prompt 3
#                         on opencode, each to finished. The mock's request
#                         bodies: pi's request holds the handoff header and
#                         prompt 1; opencode's third request holds prompt 1
#                         (its resumed session) and pi's turn as handoff text,
#                         never prompt 1 as handoff text; no event holds the
#                         handoff. In the sandbox, the conversation's
#                         meta.json has two handoffs (opencode->pi,
#                         pi->opencode resumed) with turns and cutTurns, and
#                         runs.jsonl lists the 3 runs and their harnesses.
#                         The bound is mostly the two installs (opencode 900,
#                         pi by the agent server inside prompt 2's 600).
#     m2-catalog    2400  (B5) the catalog routes on the real server, in a sandbox
#                         of their own (the claude deny, the kit, the mock), every
#                         call through the recording proxy so that internal/compat
#                         validates each /api/v1 answer at the end of the run (a
#                         fact counts the stage's records): GET /provider-models
#                         (codex lists gpt-6.1-sol, fastMode true); GET, PUT, GET
#                         of /api/bbraft/agent-settings, then what was there put
#                         back; prompts refused with 400 fast_mode_not_supported
#                         (a model without the tier; no model and no default,
#                         the message naming the fix) and invalid_speed (ultrafast
#                         with fast false), none leaving a run; a pi prompt with
#                         speed standard (the 202 and GET /prompts/{id} say
#                         standard, the run finishes); GET /agents/activity (pi
#                         with prompts >= 1; the harness names listed); bbraft
#                         models (lists codex) and bbraft agents settings get.
#                         No prompt names claude. The bound: set-up 480, 12
#                         calls of 60, the pi run 750, the CLI 120, the delete 300.
#     m3-recipe     4680  (B8) an agent on your repository with the AI key of a
#                         credential profile (docs/recipes/agent-on-your-repo.md),
#                         every API call of the stage through the recording proxy:
#                         a profile with a dummy OpenAI key, an environment with
#                         acme/good (the git server of e2e-p4), the profile,
#                         passAgentsCredentials and its own OPENAI_BASE_URL (a
#                         spy that records the sha256 of each request's key, in
#                         front of a mock of the recipe); proxyAiCredentials true
#                         is 400 ai_proxy_off; a sandbox from the snapshot that
#                         trusts the git CA sees the key as OPENAI_API_KEY; a pi
#                         prompt changes README through a scripted tool call (git
#                         status ' M README') and the mock got the first key; an
#                         added account made active reaches the RUNNING sandbox
#                         and the next pi prompt sends the second key, never the
#                         first; a kimi prompt (no key, no sign-in) is accepted
#                         (202) and its run fails before the harness starts,
#                         with the provider_not_configured message in its
#                         prompt event and no other event; neither key
#                         is in a file of the sandbox, an answer of the stage or
#                         the run's output. The bound: git servers 60, the git
#                         snapshot 1200 (once per run), 10 calls of 60, the
#                         create 390, pushes and set-up 420, the hello 120, the
#                         first pi run 750 (its install 600), the switch 300,
#                         the second run 300, kimi 120, the scans 120, the
#                         delete 300.
#     m0b-opencode  1200  facts with the installed opencode (installed by the
#                         image's own bbraft-agents): (1) run --format json takes
#                         the prompt from stdin with no message argument; (2) the
#                         exact `opencode --version`; (3) opencode serve: its auth
#                         (--help, the 401, OPENCODE_*PASS|AUTH|TOKEN names in
#                         the binary) and the routes of its openapi document;
#                         (4) a tool that runs `sleep 300`: SIGINT the process,
#                         5 s later is the sleep alive and is it in the
#                         process's group/session; (5) an error turn (the mock
#                         answers 500) and the NDJSON it prints
#     m0b-kimi       900  M0's mock run of kimi again, the config now with the
#                         model's wire protocol (several values tried): facts
#     m0b-prime      900  M0's mock run of prime again, with a script whose tool
#                         call fits python_repl: facts
#     m0b-stdin     1800  a prompt that is not on argv, against the mock unit:
#                         kimi in print mode with the prompt on stdin (no -p,
#                         -p "", -p -), its -S resume, SIGINT and SIGTERM while
#                         a tool runs; kimi acp (initialize, session/new, a
#                         prompt, session/cancel while a tool runs, session/load
#                         on a fresh process); vibe with a bare -p and stdin
#                         under --session-id, then --resume, SIGTERM while a
#                         tool runs: facts
#     m1-prompt      480  bbraft prompt ... --provider opencode with a 2-step
#                         script (shell tool writes a file, then text in
#                         chunks): the CLI follows to finished and exits 0, the
#                         file exists; GET /events holds the prompt event (final
#                         status), the response events with the whole text, the
#                         tool call; GET /prompts/{id} finished; GET
#                         /conversations one row; the sandbox went running then
#                         idle (sandbox_events)
#     m1-cursor      300  GET /events limit=1 paged to the end: every event once,
#                         in order, strictly rising timestamps; the same cursor
#                         twice gives the same page; a cursor computed by the
#                         client (base64url of timestamp:id) gives the same page
#                         as nextCursor; If-None-Match with the ETag is 304
#     m1-continue    420  a second bbraft prompt without flags continues the
#                         remembered conversation: same conversationId, the
#                         conversation has 2 prompts, and the mock's request of
#                         the second turn holds the first turn's messages
#                         (the session was reused)
#   The event stream (GET /events/stream; each stage prompts with --new, so they come
#   after m1-continue, whose remembered conversation they must not move):
#     m1-stream     1020  (600 s of it for the install of pi, which streams its text; the stream stages use pi, not OpenCode)
#                         a stream opened with curl BEFORE a slow prompt: every line is
#                         a JSON frame of a known type; at least 3 text_delta frames;
#                         their text, applied by offset, is the final event's content,
#                         which names the message in streamedMessageIds and has
#                         is_streaming false; no response event is sent while it is
#                         still written; the prompt event ends finished; the event
#                         frames carry cursors; no done (that comes only
#                         with promptId); the same events and final data as GET
#                         /events; then a stream with promptId ends by itself with one
#                         done (the finished run), holding the prompt and the response
#     m1-stream-resume 1080 the first stream is cut (curl killed) after 2 deltas, a
#                         second one opens with the last cursor, a few chunks later:
#                         its text starts at offset 0, the text of both applied by
#                         offset is the final content (no gap, no double), and an
#                         event the first stream had as final is not sent again with
#                         other content
#     m1-stream-follow 1080 bbraft events --follow --json (until SIGINT, exit 0) and
#                         --follow --prompt (ends by itself, exit 0) during a prompt:
#                         each event id on one line, the response printed whole
#     m1-stream-heartbeat 120 an idle stream gets a heartbeat within 20 s
#     m1-stream-limit 360 as many streams as the per-account limit (the flag the run
#                         sets, else 16) are open, one more is 429 rate_limited with
#                         Retry-After 5, one closed and the next open is 200, every
#                         curl closed and none left
#     m1-stream-orphan 1860 a reply cut off by a disk stop: the open stream (and a new
#                         one from the cursor before the reply) sends the response as
#                         final (is_streaming false) with the text stored so far, a
#                         prefix of the whole answer; GET /events agrees; the run is
#                         interrupted; the sandbox is resumed at the end
#     m1-steer       600  a prompt whose second mock step streams slowly, and
#                         bbraft steer during it: mode fallback (OpenCode has no
#                         native steer), the run ends finished, the mock's next
#                         request holds the steer text and the original prompt, a
#                         steer event exists; a steer with no running run is 409
#                         no_running_turn
#     m1-interrupt  1100  a stalled prompt and bbraft interrupt: the run ends
#                         interrupted and the sandbox goes idle; then again with
#                         a second prompt queued behind it: it still runs, ends
#                         finished, and the sandbox ends idle
#     m1-stop-resume 2400 a finished conversation, a memory stop and resume: the
#                         same boot id, lastResume memory, a prompt without
#                         flags continues the conversation and the mock sees the
#                         earlier messages; then a disk stop with a run running
#                         and a prompt queued behind it: the run ends
#                         interrupted, the queued prompt stays queued, and after
#                         the resume (another boot id) it runs and finishes
#     m1-fork       1200  the source forked; before the fork is ready, GET
#                         /events of the fork is empty and a prompt with the
#                         source's conversationId is accepted; it runs after the
#                         fork's hello and continues the copied transcript (the
#                         mock sees the source's first prompt); the fork's
#                         history holds only its own prompt; the fork keeps the
#                         claude deny and passes the no-claude check
#     m1-deny        300  a prompt with provider claude fails with "the claude
#                         harness is disabled in this sandbox", nothing is
#                         installed, the stub was never run
#   always (also with E2E_ONLY):
#     no-claude      300  the guard above
#     m1-cleanup     900  every sandbox of the run deleted
#     m1-summary      60  the facts decoded (M1 <stage> k=v and M0 <harness>
#                         k=v) as facts.tsv and facts.json; the fixtures cut into
#                         files
#     secret-scan    120  as in e2e-p4.sh, with the dummy key; no Bearer token of
#                         the shape of the runner token in any log; the dummy key
#                         is in no file of this run's output
#   delete-all+leaks      the p3 teardown proof, plus: no agent_* or prompt_runs
#                         row is left (SandboxRecordsLeft zero for every sandbox)
#
#   total of the stages above: 63600 s (the 600 s are the wait of delete-all+leaks for the records step of the deletions), the sum of the limits of every step (a
#   normal run takes about an hour); with E2E_ONLY and no m0b-opencode, the
#   first prompt installs opencode (900 s more).
#
# Output. Every fact is one line "M1 <stage> <key>=<value>" (M0 <harness> ... for
# the lines of p6-m0.sh's functions, which the m0b stages reuse). A failed check
# prints "M1FAIL <stage> <why>" and fails its stage. Fixtures are printed between
# "=== FIXTURE <name> BEGIN" and "=== FIXTURE <name> END" as in p6-m0.sh. The
# whole output of the sandbox is also in $E2E_OUT/m1-<time>/guest.log, and
# m1-summary decodes it into facts.tsv, facts.json and fixtures/<name>.
#
# Environment: E2E_OUT (default ~/.cache/bamboo-raft/p6-m1), E2E_REUSE_IMAGE=1,
# E2E_BREAK=<stage>, E2E_ONLY=<stage>,<stage> (any of the feature stages above;
# the set-up, no-claude, m1-cleanup, m1-summary, secret-scan and the teardown
# always run; each m1 stage makes what it needs, but m0b-opencode installs
# opencode for the others), M1_BUDGET_S (the whole guest part, default 57490).
# M1_MEMORY=auto|on|off (default auto): auto is on when the node has -node.memory-snapshots-max, else
# off with the fact 'memory=off (node without memory snapshots)'; off skips only the memory stop and
# resume half of m1-stop-resume and never fails on it; on keeps the hard gate.
#
# Rules kept here: idle stand-ins only (sleep, the mock); every wait has a time
# limit that is printed; a stage that could not run is a FAIL, never a skip; no
# real key; the environment is never printed; no host details in what is
# printed; Claude Code never runs.
set -euo pipefail
set -E

E2E_OUT=${E2E_OUT:-$HOME/.cache/bamboo-raft/p6-m1}
export E2E_OUT
# The recording proxy records /api/bbraft by default (not the guest agent routes nor uploads and downloads), and the
# compat validation at the end checks those records against api/bbraft-ext.yaml (m2-catalog needs agent-settings in it).
m1_here=$(dirname -- "${BASH_SOURCE[0]}")
# e2e-p5.sh would read E2E_ONLY with its own stage names: it gets none.
m1_only=${E2E_ONLY:-}
unset E2E_ONLY
# shellcheck source=deploy/dev/e2e-p5.sh
E2E_P5_LIB=1 source "$m1_here/e2e-p5.sh"

# ---------------------------------------------------------------------------
# Constants and state.
# ---------------------------------------------------------------------------
E2E5_POOL_SIZE="$E2E5_POOL_TYPE=0" # no warm pool: it would take the RAM of the sandboxes
E2E5_MEM=true                      # memory snapshots: m1-stop-resume stops and resumes with them
# M1_MEMORY is decided here, before the set-up runs: the role renders node a's unit from E2E3_NODE_A_VARS (e2e-p5.sh
# sets it with the memory snapshot budget, which the role turns into the flag, the lock limit and the capability).
M1_MEM_ON=1
case ${M1_MEMORY:-auto} in
  on) M1_MEM_ON=1 ;;
  off) M1_MEM_ON=0 ;;
  auto) if grep -rqs -- memory-snapshots-max "$m1_here/../../cmd/bbraft-node"; then M1_MEM_ON=1; else M1_MEM_ON=0; fi ;;
  *) echo "M1_MEMORY is '$M1_MEMORY': want auto, on or off" >&2; exit 2 ;;
esac
if [ "$M1_MEM_ON" = 0 ]; then
  E2E5_MEM=false
  E2E3_NODE_A_VARS='{}' # node a's unit is rendered without a memory snapshot budget
fi
M1_TYPE=default
M1_GUEST=/home/user/m0kit # the kit's folder keeps p6-m0.sh's name: its library looks there
M1_KEY=sk-mock-not-a-key  # the dummy key of every harness
M1_MODEL=mock/mock-model  # provider/model as OpenCode reads it
M1_DENY=claude            # BBRAFT_AGENTS_DENY of every sandbox
M1_OUT=""                 # set by m1-prepare
M1_LOG=""
M1_CALL=""
M1_ID=""                  # the main sandbox
M1_TARGET=""              # the sandbox m1_x and m1_in talk to; empty is M1_ID
M1_FAILS=0
M1_BUDGET_S=${M1_BUDGET_S:-68390} # the stages' guest parts, m2-pool-agents, m2-switch, m2-catalog, m3-recipe, m4-proxy, m5-desktop, m6-stream and m7-parallel included
M1_DEADLINE=0

# The stage bounds, "name seconds" (the sum of the time limits of its steps).
M1_BOUNDS=(
  "m1-prepare 1500" "m0b-sums 900" "m2-install 6000" "m2-switch 2400" "m2-catalog 2400" "m3-recipe 4680" "m0b-opencode 1200" "m0b-kimi 900" "m0b-prime 900" "m0b-stdin 1800" "m1-prompt 480" "m1-cursor 300"
  "m1-continue 420" "m1-stream 1020" "m1-stream-resume 1080" "m1-stream-follow 1080" "m1-stream-heartbeat 120"
  "m1-stream-limit 360" "m1-stream-orphan 1860" "m1-steer 600" "m1-interrupt 1100" "m1-stop-resume 2400" "m1-fork 1200" "m1-deny 300"
  "m4-proxy 9910" "m5-desktop 11210" "m6-stream 3300" "m7-parallel 7000" "m2-pool-agents 3400" "m2-pool-agents-restore 1500" "m4-proxy-restore 600" "m6-stream-restore 600"
  "no-claude 300" "m1-cleanup 900" "m1-summary 60" "secret-scan 120" "delete-all+leaks 600"
)

M1_STAGE_NAMES=(m0b-sums m2-install m2-switch m2-catalog m3-recipe m0b-opencode m0b-kimi m0b-prime m0b-stdin m1-prompt m1-cursor m1-continue m1-stream m1-stream-resume m1-stream-follow m1-stream-heartbeat m1-stream-limit m1-stream-orphan
  m1-steer m1-interrupt m1-stop-resume m1-fork m1-deny m4-proxy m5-desktop m6-stream m7-parallel m2-pool-agents)
M1_STAGE_FUNCS=(stage_m1_m0b_sums stage_m1_m2_install stage_m1_m2_switch stage_m1_m2_catalog stage_m3_recipe stage_m1_m0b_opencode stage_m1_m0b_kimi stage_m1_m0b_prime stage_m1_m0b_stdin stage_m1_prompt stage_m1_cursor stage_m1_continue
  stage_m1_stream stage_m1_stream_resume stage_m1_stream_follow stage_m1_stream_heartbeat stage_m1_stream_limit stage_m1_stream_orphan
  stage_m1_steer stage_m1_interrupt stage_m1_stop_resume stage_m1_fork stage_m1_deny stage_m4_proxy stage_m5_desktop stage_m6_stream stage_m7_parallel stage_m2_pool_agents)
M1_ALWAYS_FUNCS=(stage_m2_pool_agents_restore stage_m4_proxy_restore stage_m6_stream_restore stage_m1_no_claude stage_m1_cleanup stage_m1_summary stage_m1_secret_scan)
E2E3_SETUP_STAGES=(stage_p3_preflight stage_p3_build stage_image stage_helpers stage_p3_services stage_p3_node
  stage_p4_prepare stage_m1_prepare)

# m1_pick LIST prints the stage functions of a comma or space separated list of
# stage names, in the order of M1_STAGE_NAMES. An unknown name is an error: a run
# that tests nothing must not pass.
m1_pick() {
  local name i wanted=" "
  for name in ${1//,/ }; do
    [[ " ${M1_STAGE_NAMES[*]} " == *" $name "* ]] || { echo "E2E_ONLY: there is no stage '$name'" >&2; return 1; }
    for i in "${!M1_STAGE_NAMES[@]}"; do
      [ "${M1_STAGE_NAMES[$i]}" != "$name" ] || wanted="$wanted${M1_STAGE_FUNCS[$i]} "
    done
  done
  [ "$wanted" != " " ] || { echo "E2E_ONLY names no stage" >&2; return 1; }
  for i in "${!M1_STAGE_FUNCS[@]}"; do
    if [[ $wanted == *" ${M1_STAGE_FUNCS[$i]} "* ]]; then printf '%s\n' "${M1_STAGE_FUNCS[$i]}"; fi
  done
}
E2E3_STAGES=("${M1_STAGE_FUNCS[@]}" "${M1_ALWAYS_FUNCS[@]}")
if [ -n "$m1_only" ]; then
  m1_picked=$(m1_pick "$m1_only") || exit 2
  mapfile -t E2E3_STAGES <<<"$m1_picked"
  E2E3_STAGES+=("${M1_ALWAYS_FUNCS[@]}")
fi

# ---------------------------------------------------------------------------
# The kit: what is uploaded into the sandbox. Most of it is p6-m0.sh's own
# library, cut out of that file here, so that there is one copy of it.
# ---------------------------------------------------------------------------
# m1_extract MARKER FILE prints the lines of the heredoc that p6-m0.sh opens
# with <<'MARKER'.
m1_extract() {
  awk -v m="$1" -v q="'" '
    f && $0 == m { exit }
    f { print }
    !f && index($0, "<<" q m q) { f = 1 }' "$2"
}

m1_emit_kit() { # DIR
  local d=$1 m0=$m1_here/p6-m0.sh
  [ -f "$m0" ] || e2e_fail "deploy/dev/p6-m0.sh is missing: the kit is built from its guest library"
  # m0lib.sh is m0g.sh up to its command dispatch: the helpers, the harness table, run_h.
  m1_extract M0KIT_GUEST "$m0" | awk '$0 == "cmd=${1:-}" { exit } { print }' >"$d/m0lib.sh"
  m1_extract M0KIT_DRIVE "$m0" >"$d/m0drive.py"
  m1_extract M0KIT_RSS "$m0" >"$d/m0rss.py"
  [ -s "$d/m0lib.sh" ] && [ -s "$d/m0drive.py" ] && [ -s "$d/m0rss.py" ] ||
    e2e_fail "could not cut the kit's library out of p6-m0.sh"
  grep -q '^run_h()' "$d/m0lib.sh" && grep -q '^do_install()' "$d/m0lib.sh" ||
    e2e_fail "p6-m0.sh's guest library has no run_h or do_install: this script and that one are out of step"
  m1_emit_guest "$d"
  m1_emit_sleep "$d"
  m1_emit_probe "$d"
  m1_emit_connect "$d"
}

m1_emit_connect() { # DIR: a proxy that refuses everything and logs the hosts asked for
  cat >"$1/m1connect.py" <<'M1KIT_CONNECT'
#!/usr/bin/env python3
"""m1connect.py PORT OUTFILE SECONDS: listens on 127.0.0.1:PORT for SECONDS, answers every request 403 and writes the
sorted hosts asked for (a CONNECT target or the host of an absolute URL) to OUTFILE."""
import socket
import sys
import time
import urllib.parse

port, out, secs = int(sys.argv[1]), sys.argv[2], float(sys.argv[3])
srv = socket.socket()
srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
srv.bind(("127.0.0.1", port))
srv.listen(16)
srv.settimeout(0.5)
end = time.time() + secs
hosts = set()
while time.time() < end:
    try:
        c, _ = srv.accept()
    except socket.timeout:
        continue
    try:
        c.settimeout(2)
        line = c.recv(4096).decode("latin1", "replace").split("\r\n", 1)[0].split()
        if len(line) > 1:
            target = line[1]
            hosts.add(urllib.parse.urlsplit(target).netloc if "://" in target else target)
        c.sendall(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
    except Exception:
        pass
    finally:
        c.close()
with open(out, "w") as f:
    f.write("".join(h + "\n" for h in sorted(hosts)))
M1KIT_CONNECT
}

m1_emit_guest() { # DIR: the script that runs inside the sandbox
  cat >"$1/m1g.sh" <<'M1KIT_GUEST'
#!/usr/bin/env bash
# m1g.sh: the part of e2e-p6.sh that runs inside the sandbox, as its normal user.
#   m1g.sh prepare | ensure-opencode | prepare-pi | pi-present | reqx SINCE +MARK|-MARK... | sums-facts | claude-lock-facts | claude-script-facts | install-facts | opencode-facts | kimi-facts | prime-facts | stdin-facts |
#          recn | req SINCE MARK... | denycheck | noclaude
# A fact is "M1 <stage> key=value"; a failed check is "M1FAIL <stage> why".
set -uo pipefail

HOME=${HOME:-/home/user}
export HOME
# p6-m0.sh's library: the helpers, fixture(), the harness table, setup_h, run_h, do_install, do_repo.
# shellcheck source=/dev/null
. "$HOME/m0kit/m0lib.sh"

# The runs of the library's own mock (kimi and prime) use another port, so that they do not meet the unit's.
PORT=18090
MOCK_ADDR=127.0.0.1:$PORT
MOCK=http://$MOCK_ADDR

M1OUT=$HOME/m1out
M1REC=$M1OUT/requests.jsonl
UADDR=127.0.0.1:18080
UMOCK=http://$UADDR
OCMODEL=mock/$MODEL
PROTOCOLS="openai_chat openai_responses openai_legacy chat_completions openai"
mkdir -p "$M1OUT/scripts"

m1() { printf 'M1 %s %s\n' "$1" "$2"; }
m1fail() { printf 'M1FAIL %s %s\n' "$1" "$2"; }

# The key never reaches an output: the config notes of the library are cleaned.
eval "$(declare -f write_cfg_note | sed '1s/^write_cfg_note/m0_write_cfg_note/')"
write_cfg_note() {
  m0_write_cfg_note "$@"
  sed -i "s|$KEY|<dummy-key>|g" "$1/config.txt"
}

# kimi: the model must declare its wire protocol (M0's finding): KIMI_PROTOCOL says which.
KIMI_PROTOCOL=${KIMI_PROTOCOL:-openai_chat}
eval "$(declare -f setup_h | sed '1s/^setup_h/m0_setup_h/')"
setup_h() {
  m0_setup_h "$@" || return 1
  if [ "$1" = kimi ]; then
    cat >"$HOME/.kimi-code/config.toml" <<EOF
default_model = "mock"

[providers.mock]
type = "openai_legacy"
base_url = "$MOCK/openai/v1"
api_key = "$KEY"

[models.mock]
provider = "mock"
model = "$MODEL"
max_context_size = 128000
protocol = "$KIMI_PROTOCOL"
EOF
  fi
}

# prime: its only tool is python_repl, so its script calls that.
eval "$(declare -f write_scripts | sed '1s/^write_scripts/m0_write_scripts/')"
write_scripts() {
  m0_write_scripts
  cat >"$OUT/scripts/run-prime.json" <<EOF
{"steps": [
  {"tool": "python_repl", "input": {"code": "open('$HOME/m0-step1.txt', 'w').write('m0-step1\\\\n')"}},
  {"text": "Step two: the file is written, and this answer arrives in five chunks.", "chunks": 5, "chunkDelayMs": 200}
]}
EOF
}

# The one script of the mock unit: which answer a request gets is chosen by a marker in the last user message.
write_m1_script() {
  cat >"$M1OUT/scripts/m1.json" <<EOF
{"scripts": [
  {"match": "M1ERR", "steps": [{"status": 500, "text": "m1 mock error"}]},
  {"match": "M1SLEEP", "steps": [{"tool": "shell", "command": "sleep 300"}, {"text": "after the sleep"}]},
  {"match": "M1STDIN", "steps": [{"text": "the prompt came on standard input"}]},
  {"match": "M1STEER-FOLLOW", "steps": [{"text": "The steer arrived; this is the final answer after it.", "chunks": 3, "chunkDelayMs": 200}]},
  {"match": "M1STEER-BASE", "steps": [
    {"tool": "shell", "command": "echo m1-steer-base > $HOME/m1-steer.txt"},
    {"text": "Step two streams slowly so that a steer can arrive while it does: one chunk each second and a half, for a long time, so that the steer is in time.", "chunks": 24, "chunkDelayMs": 1500}]},
  {"match": "M1STREAM-LONG", "steps": [{"text": "Orphan check: this answer is long on purpose. It is written in one hundred and twenty chunks, one second apart, so that the sandbox can be stopped while it is still being written. The text stored so far must then become the final reply, whole, with nothing cut in the middle of what the stream already sent. Nothing is written to it after the stop, and the stream that watched it must say that the reply is final. This sentence only makes the answer longer, so that a hundred and twenty chunks are not mostly empty ones. Another sentence follows, and one more after it, until the stop arrives and the sandbox goes quiet at last.", "chunks": 120, "chunkDelayMs": 1000}]},
  {"match": "M1STREAM-SLOW", "steps": [{"text": "Stream check: this answer is written slowly, in sixteen chunks one second apart, so that a stream open beside it sees the text arrive piece by piece and a reconnect can pick it up in the middle.", "chunks": 16, "chunkDelayMs": 1000}]},
  {"match": "M1STALL", "steps": [{"text": "this answer starts only after two minutes", "chunks": 2, "chunkDelayMs": 500, "sleepMs": 120000}]},
  {"match": "M1PROMPT", "steps": [
    {"tool": "shell", "command": "echo m1-step1 > $HOME/m1-step1.txt"},
    {"text": "Step two: the file is written, and this answer arrives in five chunks.", "chunks": 5, "chunkDelayMs": 200}]},
  {"steps": [{"text": "plain mock answer", "chunks": 3, "chunkDelayMs": 100}]}
]}
EOF
}

do_recn() { # the number of requests the mock unit has recorded
  if [ -f "$M1REC" ]; then wc -l <"$M1REC" | tr -d ' '; else echo 0; fi
}

# do_req SINCE MARK...: how many answered (status 200) model requests after line SINCE of the record have every MARK
# in their body. Prints the number; exits 0 whatever it is.
do_req() {
  local since=$1 marks
  shift
  [ -f "$M1REC" ] || { echo 0; return 0; }
  marks=$(printf '%s\n' "$@" | jq -R . | jq -s -c .)
  tail -n +$((since + 1)) "$M1REC" | jq -s --argjson marks "$marks" \
    '[.[] | select(.status == 200 and ((.body // "") as $b | all($marks[]; . as $m | $b | contains($m))))] | length'
}

# do_reqx SINCE ARG...: how many answered (status 200) model requests after line SINCE of the record have, in their
# body, every +MARK and no -MARK. Prints the number; exits 0 whatever it is.
do_reqx() {
  local since=$1 a
  local -a want=() not=()
  shift
  for a in "$@"; do
    case $a in
      +*) want+=("${a#+}") ;;
      -*) not+=("${a#-}") ;;
    esac
  done
  [ -f "$M1REC" ] || { echo 0; return 0; }
  tail -n +$((since + 1)) "$M1REC" | jq -s --argjson w "$(jarr "${want[@]}")" --argjson n "$(jarr "${not[@]}")" \
    '[.[] | select(.status == 200 and ((.body // "") as $b | all($w[]; . as $m | $b | contains($m))
       and all($n[]; . as $m | $b | contains($m) | not)))] | length'
}
jarr() { if [ $# = 0 ]; then echo '[]'; else printf '%s\n' "$@" | jq -R . | jq -s -c .; fi; } # ARGS: a JSON array of strings

do_prepare() {
  local code i
  write_m1_script
  do_repo >/dev/null
  mkdir -p "$HOME/.config/opencode"
  cat >"$HOME/.config/opencode/opencode.json" <<EOF
{"\$schema": "https://opencode.ai/config.json", "model": "$OCMODEL",
 "provider": {"mock": {"npm": "@ai-sdk/openai-compatible", "name": "mock",
   "options": {"baseURL": "$UMOCK/openai/v1", "apiKey": "$KEY"},
   "models": {"$MODEL": {"name": "$MODEL"}}}},
 "permission": {"bash": "allow", "edit": "allow", "write": "allow"}}
EOF
  m1 prepare "opencode_config=$HOME/.config/opencode/opencode.json (provider mock, base URL $UMOCK/openai/v1, dummy key)"
  # The mock is a unit: it is up again after every boot, and the record file (appended to) goes on.
  sudo tee /etc/systemd/system/m1mock.service >/dev/null <<EOF
[Unit]
Description=e2e-p6 scripted mock LLM
After=network.target

[Service]
User=$(id -un)
ExecStart=$M0/llmmock -addr $UADDR -script $M1OUT/scripts/m1.json -record $M1REC -record-bodies
Restart=always
RestartSec=1

[Install]
WantedBy=multi-user.target
EOF
  sudo systemctl daemon-reload || { m1fail prepare "systemctl daemon-reload failed"; return 0; }
  sudo systemctl enable --now m1mock.service >/dev/null 2>&1 || { m1fail prepare "the mock unit does not start"; return 0; }
  code=000
  for i in $(seq 1 50); do
    code=$(curl -s -o /dev/null --max-time 2 -w '%{http_code}' -H "Authorization: Bearer $KEY" "$UMOCK/openai/v1/models" 2>/dev/null) || code=000
    [ "$code" = 200 ] && break
    sleep 0.2
  done
  m1 prepare "mock_unit_models_status=$code"
  [ "$code" = 200 ] || m1fail prepare "the mock unit answers $code, not 200"
  # The second line of the claude rule: the install definition is a stub that refuses and leaves a marker.
  sudo cp /usr/local/share/bbraft/agents/claude.sh "$M1OUT/claude.sh.original" 2>/dev/null || true
  sudo tee /usr/local/share/bbraft/agents/claude.sh >/dev/null <<'EOF'
#!/bin/sh
# e2e-p6 stub: the claude install is refused on test machines.
echo "e2e-p6 stub: the claude install is refused on test machines" >&2
touch /tmp/m1-claude-install-attempted
exit 1
EOF
  sudo chmod 0755 /usr/local/share/bbraft/agents/claude.sh
  rm -f /tmp/m1-claude-install-attempted
  do_denycheck
  m1 prepare "user=$(id -un) home=$HOME"
  do_facts
}

# do_denycheck: the stub is in place and was not run.
do_denycheck() {
  if grep -q 'e2e-p6 stub' /usr/local/share/bbraft/agents/claude.sh 2>/dev/null; then
    m1 deny "claude_install_stub=in place"
  else
    m1fail deny "the claude install stub is not in place: no prompt for claude may be sent"
  fi
  if [ -e /tmp/m1-claude-install-attempted ]; then
    m1fail deny "THE CLAUDE INSTALL WAS ATTEMPTED (the stub left its marker)"
  fi
}

do_ensure_opencode() {
  local t0 t1 rc log=$M1OUT/install-opencode.log
  if find_bin opencode >/dev/null; then return 0; fi
  t0=$(now)
  timeout --kill-after=10 840 bbraft-agents install opencode >"$log" 2>&1
  rc=$?
  t1=$(now)
  m1 m0b-opencode "install_via=bbraft-agents install opencode exit=$rc s=$(elapsed "$t0" "$t1")"
  tail -n 200 "$log" >"$log.tail"
  fixture m0b-opencode install-log "$log.tail"
  find_bin opencode >/dev/null || { m1fail m0b-opencode "opencode is not installed (exit $rc; $(tail -n 3 "$log" | tr '\n' '|' | cut -c1-300))"; return 1; }
}

# do_prepare_pi: pi's model list, as p6-m0.sh's setup_h writes it but with the mock unit (so that the M1STREAM-* markers
# answer). pi itself is installed by the agent server when the first prompt for it arrives.
do_prepare_pi() {
  mkdir -p "$HOME/.pi/agent"
  cat >"$HOME/.pi/agent/models.json" <<EOF
{"providers": {"mock": {"baseUrl": "$UMOCK/openai/v1", "api": "openai-completions", "apiKey": "$KEY",
  "models": [{"id": "$MODEL", "name": "$MODEL", "input": ["text"], "contextWindow": 128000, "maxTokens": 8192}]}}}
EOF
  m1 m1-stream "pi_models_json=written"
}
do_pi_present() { find_bin pi >/dev/null; }

# ---------------------------------------------------------------------------
# m0b-opencode
# ---------------------------------------------------------------------------
oc_run() { # NAME PROMPT_TEXT: opencode run as the adapter calls it, the prompt on stdin only
  local name=$1 text=$2 d=$M1OUT/m0b-opencode rc
  printf '%s\n' "$text" >"$d/$name-stdin.txt"
  (cd "$REPO" && timeout --kill-after=5 150 "$BP" run --format json --standalone --auto --model "$OCMODEL" \
    <"$d/$name-stdin.txt" >"$d/$name-stdout.jsonl" 2>"$d/$name-stderr.txt")
  rc=$?
  m1 m0b-opencode "${name}_exit=$rc"
  return "$rc"
}

oc_serve_try() { # LABEL ENV_ASSIGNMENT_OR_EMPTY: serve with that environment, and what its /doc answers to each kind of credential
  local label=$1 envspec=$2 d=$M1OUT/m0b-opencode port=14096 pid i code mode www pass=m1-serve-not-a-password
  : >"$d/serve-$label.out"
  if [ -n "$envspec" ]; then
    setsid env "$envspec" "$BP" serve --port "$port" --hostname 127.0.0.1 >"$d/serve-$label.out" 2>&1 </dev/null &
  else
    setsid "$BP" serve --port "$port" --hostname 127.0.0.1 >"$d/serve-$label.out" 2>&1 </dev/null &
  fi
  pid=$!
  for i in $(seq 1 60); do
    curl -s -o /dev/null --max-time 2 "http://127.0.0.1:$port/" && break
    sleep 0.5
  done
  # opencode serve prints a password it made up; it never reaches the log or the kept files.
  sed -i -E 's/(password[^A-Za-z0-9]*)[A-Za-z0-9_+\/=-]{8,}/\1<redacted>/Ig' "$d/serve-$label.out"
  m1 m0b-opencode "serve_${label}_log=$(head -c 400 "$d/serve-$label.out" | tr '\n' '|')"
  for mode in none basic bearer; do
    case $mode in
      none) code=$(curl -s --max-time 5 -D "$d/h.txt" -o "$d/b.txt" -w '%{http_code}' "http://127.0.0.1:$port/doc") || code=error ;;
      basic) code=$(curl -s --max-time 5 -u "opencode:$pass" -D "$d/h.txt" -o "$d/b.txt" -w '%{http_code}' "http://127.0.0.1:$port/doc") || code=error ;;
      bearer) code=$(curl -s --max-time 5 -H "Authorization: Bearer $pass" -D "$d/h.txt" -o "$d/b.txt" -w '%{http_code}' "http://127.0.0.1:$port/doc") || code=error ;;
    esac
    m1 m0b-opencode "serve_${label}_doc_${mode}=$code"
    if [ "$code" = 401 ] || [ "$code" = 403 ]; then
      www=$(grep -i '^www-authenticate:' "$d/h.txt" | tr -d '\r' | head -n 1)
      m1 m0b-opencode "serve_${label}_${mode}_denied_header=${www:-none}"
      m1 m0b-opencode "serve_${label}_${mode}_denied_body=$(head -c 200 "$d/b.txt" | tr '\n' ' ')"
    fi
    if [ "$code" = 200 ] && jq -e '.paths' "$d/b.txt" >/dev/null 2>&1; then
      m1 m0b-opencode "serve_${label}_${mode}_routes=$(jq -r '.paths | keys[]' "$d/b.txt" | grep -i -E 'session|prompt|abort|event|message' | head -n 40 | tr '\n' ' ')"
      cp "$d/b.txt" "$d/openapi-$label-$mode.json"
    fi
  done
  kill -TERM -- "-$pid" 2>/dev/null
  wait "$pid" 2>/dev/null
  pkill -KILL -u "$(id -u)" -f 'serve --port 14096' 2>/dev/null
  return 0
}

do_opencode_facts() {
  local d=$M1OUT/m0b-opencode rec0 n v names name count=0 f
  mkdir -p "$d"
  do_repo >/dev/null
  do_ensure_opencode || return 0
  BP=$(find_bin opencode)
  m1 m0b-opencode "bin=$BP"

  # (2) the exact version output
  v=$(timeout 30 "$BP" --version 2>&1 | head -c 400)
  m1 m0b-opencode "version_output=$(printf '%q' "$v")"

  # (1) the prompt on standard input only
  rec0=$(do_recn)
  oc_run stdin "M1STDIN prompt on standard input only" || true
  n=$(do_req "$rec0" M1STDIN)
  m1 m0b-opencode "stdin_prompt_reached_mock=$([ "${n:-0}" -ge 1 ] && echo yes || echo no) requests=${n:-0}"
  [ "${n:-0}" -ge 1 ] || m1fail m0b-opencode "the mock never got the prompt that was sent on standard input only (stderr: $(head -c 300 "$d/stdin-stderr.txt" | tr '\n' ' '))"
  fixture m0b-opencode stdin-stdout "$d/stdin-stdout.jsonl"
  fixture m0b-opencode stdin-stderr "$d/stdin-stderr.txt"

  # (3) serve: its auth and its routes
  { timeout 30 "$BP" serve --help 2>&1 | head -c 40000; } >"$d/help-serve.txt"
  fixture m0b-opencode help-serve "$d/help-serve.txt"
  m1 m0b-opencode "serve_help_auth_words=$(grep -o -i -E 'password|username|auth|token|basic' "$d/help-serve.txt" | tr 'A-Z' 'a-z' | sort -u | tr '\n' ',')"
  names=$(grep -a -o -E 'OPENCODE_[A-Z_]*(PASS|AUTH|TOKEN)[A-Z_]*' "$(readlink -f "$BP")" 2>/dev/null | sort -u | tr '\n' ' ')
  m1 m0b-opencode "binary_auth_env_names=${names:-none}"
  oc_serve_try plain ""
  for name in $names; do
    case $name in *PASS*) ;; *) continue ;; esac
    count=$((count + 1))
    [ "$count" -le 3 ] || break
    oc_serve_try "$name" "$name=m1-serve-not-a-password"
  done
  for f in "$d"/openapi-*.json; do
    [ -f "$f" ] || continue
    fixture m0b-opencode "serve-$(basename "$f" .json)" "$f"
    break
  done

  # (4) SIGINT while a tool runs sleep 300
  rec0=$(do_recn)
  python3 -I -B "$M0/m1sleep.py" "$BP" "$REPO" "$d" "$OCMODEL" 2>"$d/sleep.err" | sed 's/^KV /M1 m0b-opencode /'
  [ ! -s "$d/sleep.err" ] || m1 m0b-opencode "sleep_helper_stderr=$(head -c 300 "$d/sleep.err" | tr '\n' '|')"
  fixture m0b-opencode sleep-stdout "$d/sleep-stdout.jsonl"
  fixture m0b-opencode sleep-stderr "$d/sleep-stderr.txt"

  # (5) an error turn: the mock answers 500
  oc_run error "M1ERR make the mock answer an error" || true
  m1 m0b-opencode "error_event_types=$(jq -r '.type' "$d/error-stdout.jsonl" 2>/dev/null | sort | uniq -c | tr -s ' ' | tr '\n' ';')"
  m1 m0b-opencode "error_events=$(jq -c 'select(.type == "error")' "$d/error-stdout.jsonl" 2>/dev/null | head -n 3 | cut -c1-600 | tr '\n' ' ')"
  m1 m0b-opencode "error_stderr_head=$(head -c 300 "$d/error-stderr.txt" | tr '\n' '|')"
  fixture m0b-opencode error-stdout "$d/error-stdout.jsonl"
  fixture m0b-opencode error-stderr "$d/error-stderr.txt"
}

# ---------------------------------------------------------------------------
# m0b-kimi, m0b-prime: M0's mock run again.
# ---------------------------------------------------------------------------
do_kimi_facts() {
  local p tried="" winner=""
  write_scripts
  do_repo >/dev/null
  do_install kimi
  if ! find_bin kimi >/dev/null; then
    m1fail m0b-kimi "kimi is not installed"
    return 0
  fi
  for p in $PROTOCOLS; do
    KIMI_PROTOCOL=$p
    tried="$tried $p"
    if run_h kimi "try-$p" run brief; then
      winner=$p
      break
    fi
  done
  m1 m0b-kimi "protocols_tried=${tried# }"
  if [ -z "$winner" ]; then
    m1fail m0b-kimi "no wire protocol value made the mock run complete (see the try-* facts)"
    return 0
  fi
  m1 m0b-kimi "protocol_that_works=$winner"
  KIMI_PROTOCOL=$winner
  run_h kimi run run full || m1fail m0b-kimi "the mock run with protocol $winner did not complete as expected"
}

do_prime_facts() {
  write_scripts
  do_repo >/dev/null
  do_install prime
  if ! find_bin prime >/dev/null; then
    m1fail m0b-prime "prime is not installed"
    return 0
  fi
  run_h prime run run-prime full || m1fail m0b-prime "the mock run did not complete as expected (see the lines above)"
}

# ---------------------------------------------------------------------------
# m0b-stdin: how kimi and vibe take a prompt that is not on argv (a prompt never goes on argv). Both talk to the
# mock unit, so do_req counts the requests that carry each probe's own marker. Facts only: a way that does not work
# is a fact, not a failure.
# ---------------------------------------------------------------------------
st_cfg() {
  mkdir -p "$HOME/.kimi-code" "$HOME/.vibe"
  cat >"$HOME/.kimi-code/config.toml" <<EOF
default_model = "mock"

[providers.mock]
type = "openai_legacy"
base_url = "$UMOCK/openai/v1"
api_key = "$KEY"

[models.mock]
provider = "mock"
model = "$MODEL"
max_context_size = 128000
protocol = "openai_responses"
EOF
  cat >"$HOME/.vibe/config.toml" <<EOF
active_model = "mock"

[[providers]]
name = "mock"
api_base = "$UMOCK/openai/v1"
api_key_env_var = "MOCK_API_KEY"
api_style = "openai"
backend = "generic"

[[models]]
name = "$MODEL"
provider = "mock"
alias = "mock"
EOF
}

# st_run LABEL MARK SECONDS CMD...: CMD with "M1STDIN MARK" on standard input only. Facts: the exit code and how many
# answered model requests carry that text. Succeeds when at least one does.
st_run() {
  local label=$1 mark=$2 t=$3 d=$M1OUT/m0b-stdin rec0 rc n
  shift 3
  rec0=$(do_recn)
  printf 'M1STDIN %s\n' "$mark" >"$d/$label-stdin.txt"
  (cd "$REPO" && timeout --kill-after=5 "$t" env MOCK_API_KEY="$KEY" "$@" \
    <"$d/$label-stdin.txt" >"$d/$label-stdout.jsonl" 2>"$d/$label-stderr.txt")
  rc=$?
  n=$(do_req "$rec0" "M1STDIN $mark")
  m1 m0b-stdin "${label}_exit=$rc ${label}_requests_with_the_prompt=${n:-0} ${label}_stdout_lines=$(wc -l <"$d/$label-stdout.jsonl" | tr -d ' ')"
  m1 m0b-stdin "${label}_stderr_head=$(head -c 300 "$d/$label-stderr.txt" | tr '\n' '|')"
  fixture m0b-stdin "$label-stdout" "$d/$label-stdout.jsonl"
  fixture m0b-stdin "$label-stderr" "$d/$label-stderr.txt"
  [ "${n:-0}" -ge 1 ]
}

# st_probe LABEL ARGS...: m1probe.py, its KV lines as facts named LABEL_*.
st_probe() {
  local label=$1 d=$M1OUT/m0b-stdin
  shift
  python3 -I -B "$M0/m1probe.py" "$@" 2>"$d/$label-probe.err" | tee "$d/$label-probe.out" | sed "s/^KV /M1 m0b-stdin ${label}_/"
  [ ! -s "$d/$label-probe.err" ] || m1 m0b-stdin "${label}_probe_stderr=$(head -c 300 "$d/$label-probe.err" | tr '\n' '|')"
}

do_stdin_facts() {
  local d=$M1OUT/m0b-stdin kb vb way="" wmark="" sid vsid rec0 n f
  local -a kargs=()
  mkdir -p "$d"
  do_repo >/dev/null
  do_install kimi
  do_install vibe
  st_cfg

  if kb=$(find_bin kimi); then
    m1 m0b-stdin "kimi_version_output=$(timeout 30 "$kb" --version 2>&1 | head -c 200 | tr '\n' ' ')"
    # (1) -p with the prompt on standard input: no -p at all, an empty -p, and -p -.
    if st_run kimi-noflag k1 90 "$kb" --output-format stream-json; then
      way=noflag wmark=k1
      kargs=(--output-format stream-json)
    fi
    if st_run kimi-empty k2 90 "$kb" -p "" --output-format stream-json && [ -z "$way" ]; then
      way=empty wmark=k2
      kargs=(-p "" --output-format stream-json)
    fi
    if st_run kimi-dash k3 90 "$kb" -p - --output-format stream-json && [ -z "$way" ]; then
      way=dash wmark=k3
      kargs=(-p - --output-format stream-json)
    fi
    m1 m0b-stdin "kimi_print_mode_stdin_way=${way:-none}"
    if [ -n "$way" ]; then
      # (2) its session resumed with -S, the prompt still on standard input; (3) SIGINT and SIGTERM while a tool runs.
      sid=$(jq -r 'select(.type == "session.resume_hint") | .session_id' "$d/kimi-$way-stdout.jsonl" 2>/dev/null | head -n 1)
      m1 m0b-stdin "kimi_session_id=${sid:-none}"
      if [ -n "$sid" ]; then
        rec0=$(do_recn)
        st_run kimi-resume k4 90 "$kb" "${kargs[@]}" -S "$sid" || true
        n=$(do_req "$rec0" "M1STDIN $wmark" "M1STDIN k4")
        m1 m0b-stdin "kimi_resume_kept_the_history=$([ "${n:-0}" -ge 1 ] && echo yes || echo no)"
      fi
      st_probe kimi_sigint sig SIGINT "$d" kimi-sigint "$REPO" "M1SLEEP kimi sigint" -- env MOCK_API_KEY="$KEY" "$kb" "${kargs[@]}"
      st_probe kimi_sigterm sig SIGTERM "$d" kimi-sigterm "$REPO" "M1SLEEP kimi sigterm" -- env MOCK_API_KEY="$KEY" "$kb" "${kargs[@]}"
      for f in kimi-sigint kimi-sigterm; do fixture m0b-stdin "$f-stdout" "$d/$f-stdout.jsonl"; done
    fi
    # (4) kimi acp: a prompt, a cancelled prompt, then session/load of that session on a fresh process.
    rec0=$(do_recn)
    st_probe kimi_acp acp "$d" kimi "$REPO" - "M1STDIN acp-one" "M1SLEEP acp-cancel" -- env MOCK_API_KEY="$KEY" "$kb" acp
    n=$(do_req "$rec0" "M1STDIN acp-one")
    m1 m0b-stdin "kimi_acp_prompt_reached_mock=$([ "${n:-0}" -ge 1 ] && echo yes || echo no)"
    sid=$(sed -n 's/^KV session_id=//p' "$d/kimi_acp-probe.out" | head -n 1)
    if [ -n "$sid" ] && [ "$sid" != None ]; then
      rec0=$(do_recn)
      st_probe kimi_acp_load acp "$d" kimi-load "$REPO" "$sid" "M1STDIN acp-load" - -- env MOCK_API_KEY="$KEY" "$kb" acp
      n=$(do_req "$rec0" "M1STDIN acp-one" "M1STDIN acp-load")
      m1 m0b-stdin "kimi_acp_load_kept_the_history=$([ "${n:-0}" -ge 1 ] && echo yes || echo no)"
    fi
    for f in kimi-acp kimi-load-acp; do
      fixture m0b-stdin "$f-stdout" "$d/$f-stdout.jsonl"
      fixture m0b-stdin "$f-stdin" "$d/$f-stdin.jsonl"
      fixture m0b-stdin "$f-stderr" "$d/$f-stderr.txt"
    done
    pkill -KILL -u "$(id -u)" -f "$kb" 2>/dev/null || true
  else
    m1fail m0b-stdin "kimi is not installed"
  fi

  if vb=$(find_bin vibe); then
    m1 m0b-stdin "vibe_version_output=$(timeout 30 "$vb" --version 2>&1 | head -c 200 | tr '\n' ' ')"
    # (5) a bare -p with the prompt on standard input, under a session id we choose; then --resume of it.
    vsid=$(cat /proc/sys/kernel/random/uuid)
    if st_run vibe-stdin v1 120 "$vb" -p --output streaming --auto-approve --trust --session-id "$vsid"; then
      m1 m0b-stdin "vibe_stdin=yes"
      m1 m0b-stdin "vibe_output_session_ids=$(jq -r '.sessionId // empty' "$d/vibe-stdin-stdout.jsonl" 2>/dev/null | sort -u | tr '\n' ' ') set=$vsid"
      rec0=$(do_recn)
      st_run vibe-resume v2 120 "$vb" -p --output streaming --auto-approve --trust --resume "$vsid" || true
      n=$(do_req "$rec0" "M1STDIN v1" "M1STDIN v2")
      m1 m0b-stdin "vibe_resume_kept_the_history=$([ "${n:-0}" -ge 1 ] && echo yes || echo no)"
    else
      m1 m0b-stdin "vibe_stdin=no"
      # (6) then --prompt-file, standard input empty
      printf 'M1STDIN v3\n' >"$d/vibe-prompt.txt"
      rec0=$(do_recn)
      (cd "$REPO" && timeout --kill-after=5 120 env MOCK_API_KEY="$KEY" "$vb" --prompt-file "$d/vibe-prompt.txt" --output streaming \
        --auto-approve --trust </dev/null >"$d/vibe-file-stdout.jsonl" 2>"$d/vibe-file-stderr.txt")
      m1 m0b-stdin "vibe_prompt_file_exit=$? vibe_prompt_file_requests_with_the_prompt=$(do_req "$rec0" "M1STDIN v3")"
      fixture m0b-stdin vibe-file-stdout "$d/vibe-file-stdout.jsonl"
    fi
    # (7) SIGTERM while a tool runs (its help: it stops the run, writes the export and exits 3).
    st_probe vibe_sigterm sig SIGTERM "$d" vibe-sigterm "$REPO" "M1SLEEP vibe sigterm" -- env MOCK_API_KEY="$KEY" "$vb" -p --output streaming --auto-approve --trust
    fixture m0b-stdin vibe-sigterm-stdout "$d/vibe-sigterm-stdout.jsonl"
    pkill -KILL -u "$(id -u)" -f "$vb" 2>/dev/null || true
  else
    m1fail m0b-stdin "vibe is not installed"
  fi
}

# ---------------------------------------------------------------------------
# m0b-sums: the exact artifacts of every harness but claude, their URLs and sums, for the lock and sum files of
# images/agents/. Facts and fixtures only: a vendor install script is fetched to be printed and read, never run;
# nothing is installed, except uv into a temp directory (to compile the hashes of vibe) and the Python it needs.
# ---------------------------------------------------------------------------
SUMS_CODEX=${SUMS_CODEX:-0.178.0}
SUMS_PI=${SUMS_PI:-1.10.0}
SUMS_OPENCODE=${SUMS_OPENCODE:-2.6.0}
SUMS_KIMI=${SUMS_KIMI:-2.10.1}
SUMS_PRIME=${SUMS_PRIME:-0.10.8}
SUMS_VIBE=${SUMS_VIBE:-3.2.4}

sums_get() { # URL FILE: as the installers will fetch
  curl -fsSL --proto '=https' --tlsv1.2 --max-time 600 --max-filesize 600000000 -o "$2" "$1"
}

# sums_script NAME URL: the vendor's install script, kept as a fixture and read for its URLs. It is not run.
sums_script() {
  local n=$1 u=$2 f=$M1OUT/m0b-sums/$1-install.sh
  if ! sums_get "$u" "$f"; then
    m1fail m0b-sums "$n: the install script could not be fetched from $u"
    return 1
  fi
  m1 m0b-sums "${n}_script=$u bytes=$(stat -c %s "$f") sha256=$(sha256sum "$f" | cut -d' ' -f1)"
  m1 m0b-sums "${n}_script_urls=$(grep -a -o -E 'https?://[A-Za-z0-9._~:/?#@!$&()*+,;=%{}-]+' "$f" | sort -u | head -n 40 | tr '\n' ' ')"
  fixture m0b-sums "$n-install-script" "$f"
}

# sums_artifact NAME URL: one artifact: its status, size and sha256 and sha512; with a published sum next to it, that.
sums_artifact() {
  local n=$1 u=$2 f=$M1OUT/m0b-sums/artifact.tmp code side
  code=$(curl -sL --proto '=https' --tlsv1.2 --max-time 60 -o /dev/null -w '%{http_code}' -I "$u" 2>/dev/null) || code=000
  if [ "$code" != 200 ]; then
    m1 m0b-sums "${n}_url=$u status=$code"
    return 1
  fi
  if ! sums_get "$u" "$f"; then
    m1 m0b-sums "${n}_url=$u status=200 download=failed"
    return 1
  fi
  m1 m0b-sums "${n}_url=$u bytes=$(stat -c %s "$f") sha256=$(sha256sum "$f" | cut -d' ' -f1) sha512=$(sha512sum "$f" | cut -d' ' -f1)"
  for side in "$u.sha256" "$u.sha256sum" "$u.sha512"; do
    if sums_get "$side" "$f.side" 2>/dev/null; then
      m1 m0b-sums "${n}_published_sum[${side##*.}]=$(head -c 300 "$f.side" | tr '\n' ' ')"
    fi
  done
  rm -f "$f" "$f.side"
}

# sums_follow NAME FILE VERSION: the https URLs in a script or manifest that name a linux build or an archive, with the
# vendor's version variable replaced by VERSION, tried as artifacts. A URL that still has a variable is only listed.
sums_follow() {
  local n=$1 f=$2 v=$3 u i=0
  while IFS= read -r u; do
    u=$(printf '%s' "$u" | sed -E 's/\$\{?[A-Za-z_]*VERSION\}?/'"$v"'/g; s/[.,;)"'"'"']+$//')
    case $u in *'$'* | *'{'*) m1 m0b-sums "${n}_url_with_a_variable=$u"; continue ;; esac
    i=$((i + 1))
    [ "$i" -le 12 ] || break
    sums_artifact "$n-follow-$i" "$u" || true
  done < <(grep -a -o -E 'https://[A-Za-z0-9._~:/?#@!$&()*+,;=%{}-]+' "$f" |
    grep -E -i 'linux|x86_64|x64|amd64|\.tar|\.tgz|\.zip|\.sha|manifest|latest|releases' | grep -v -E '\.(sh|html|md)$' | sort -u)
}

# sums_lock NAME PACKAGE VERSION: the lockfile of an npm harness, made with the install's own flags.
sums_lock() {
  local n=$1 pkg=$2 v=$3 d=$M1OUT/m0b-sums/lock-$1
  mkdir -p "$d"
  (cd "$d" && printf '{"name":"bbraft-agent-%s","version":"0.0.0","private":true}\n' "$n" >package.json &&
    timeout --kill-after=10 300 npm install --package-lock-only --ignore-scripts --no-fund --no-audit --save-exact \
      --loglevel=error "$pkg@$v" >npm.out 2>&1)
  m1 m0b-sums "${n}_npm_lock_exit=$? npm=$(npm --version) node=$(node --version)"
  if [ ! -s "$d/package-lock.json" ]; then
    m1fail m0b-sums "$n: no package-lock.json ($(head -c 300 "$d/npm.out" | tr '\n' '|'))"
    return 1
  fi
  m1 m0b-sums "${n}_lock_packages=$(jq -r '.packages | length' "$d/package-lock.json") lockfileVersion=$(jq -r .lockfileVersion "$d/package-lock.json")"
  m1 m0b-sums "${n}_lock_entries_without_integrity=$(jq -r '[.packages | to_entries[] | select(.key != "" and .value.integrity == null)] | map(.key) | join(",") | if . == "" then "none" else . end' "$d/package-lock.json")"
  m1 m0b-sums "${n}_lock_platform_packages=$(jq -r '[.packages | keys[] | select(test("linux|darwin|win32|musl|arm64|x64"))] | join(",")' "$d/package-lock.json" | head -c 600)"
  m1 m0b-sums "${n}_lock_optional_of_root_dep=$(jq -r --arg p "node_modules/$pkg" '.packages[$p].optionalDependencies // {} | to_entries | map(.key + "=" + .value) | join(",")' "$d/package-lock.json" | head -c 600)"
  m1 m0b-sums "${n}_lock_install_scripts=$(jq -r '[.packages | to_entries[] | select(.value.hasInstallScript == true) | .key] | join(",") | if . == "" then "none" else . end' "$d/package-lock.json")"
  m1 m0b-sums "${n}_lock_bins=$(jq -r --arg p "node_modules/$pkg" '.packages[$p].bin // {} | to_entries | map(.key + "=" + .value) | join(",")' "$d/package-lock.json")"
  fixture m0b-sums "$n-package-json" "$d/package.json"
  fixture m0b-sums "$n-package-lock" "$d/package-lock.json"
}

# sums_list NAME FILE: the entries of a tarball, as a fact.
sums_list() {
  m1 m0b-sums "$1_tar_listing=$(tar -tzvf "$2" 2>&1 | head -n 20 | awk '{print $1, $3, $6}' | tr '\n' ';')"
}

# sums_npm NAME PACKAGE VERSION: the registry's record of one package version, and its tarball.
sums_npm() {
  local n=$1 pkg=$2 v=$3 d=$M1OUT/m0b-sums meta tgz url code
  meta=$d/$n.json
  url=https://registry.npmjs.org/${pkg/\//%2f}/$v
  code=$(curl -sL --proto '=https' --tlsv1.2 --max-time 60 -o "$meta" -w '%{http_code}' "$url") || code=000
  if [ "$code" != 200 ]; then
    m1 m0b-sums "${n}_registry=$url status=$code"
    return 1
  fi
  m1 m0b-sums "${n}_registry=$url version=$(jq -r .version "$meta") integrity=$(jq -r .dist.integrity "$meta") shasum_sha1=$(jq -r .dist.shasum "$meta") tarball=$(jq -r .dist.tarball "$meta")"
  m1 m0b-sums "${n}_package_json=bin=$(jq -c '.bin // "none"' "$meta") os=$(jq -c '.os // "none"' "$meta") cpu=$(jq -c '.cpu // "none"' "$meta") scripts=$(jq -c '.scripts // "none"' "$meta") deps=$(jq -c '.dependencies // "none"' "$meta")"
  tgz=$d/$n.tgz
  if sums_get "$(jq -r .dist.tarball "$meta")" "$tgz"; then
    m1 m0b-sums "${n}_tgz bytes=$(stat -c %s "$tgz") sha256=$(sha256sum "$tgz" | cut -d' ' -f1) sha512_base64=sha512-$(openssl dgst -sha512 -binary "$tgz" | base64 -w0)"
    sums_list "$n" "$tgz"
    rm -f "$tgz"
  else
    m1 m0b-sums "${n}_tgz=download-failed"
  fi
}

# do_claude_lock_facts: the lockfile of Claude Code for images/agents/locks/claude/, from the registry's metadata ONLY.
# Claude Code is never downloaded, installed or run here: `npm view` and `npm install --package-lock-only` read
# packuments (each version's integrity) and fetch no tarball. The stage asserts it: no .tgz URL in npm's http log, no
# node_modules in the temp directory, no claude program under HOME or on PATH. Nothing here calls npx, npm ci, or an
# npm install without --package-lock-only, and nothing runs a file of the package.
do_claude_lock_facts() {
  local pkg=@anthropic-ai/claude-code d v log p n tgz nm hit=0 dir reqs ce ct
  mkdir -p "$M1OUT/m0b-sums"
  d=$(mktemp -d "$M1OUT/m0b-sums/claude-lock.XXXXXX") || { m1fail m0b-sums "claude-lock: no temp directory"; return 1; }
  log=$d/npm-http.log
  m1 m0b-sums "claude_lock_run=metadata only (npm view and npm install --package-lock-only --ignore-scripts); no tarball, no install, no run"
  v=${SUMS_CLAUDE:-}
  if [ -z "$v" ]; then
    v=$(cd "$d" && timeout --kill-after=10 120 npm view "$pkg" dist-tags.latest --loglevel=http --cache "$d/cache" --no-fund --no-audit 2>>"$log" | tail -n 1)
  fi
  case $v in
    [0-9]*.[0-9]*.[0-9]*) ;;
    *)
      m1fail m0b-sums "claude-lock: the latest dist-tag is not a plain version: '${v:0:60}'"
      return 1
      ;;
  esac
  case $v in *-*) m1fail m0b-sums "claude-lock: '$v' is a pre-release, not a stable version"; return 1 ;; esac
  m1 m0b-sums "claude_version=$v npm=$(npm --version) node=$(node --version)"
  mkdir -p "$d/work"
  printf '{"name":"bbraft-agent-claude","version":"0.0.0","private":true}\n' >"$d/work/package.json"
  (cd "$d/work" && timeout --kill-after=10 300 npm install --package-lock-only --ignore-scripts --no-audit --no-fund \
    --save-exact --loglevel=http --cache "$d/cache" "$pkg@$v" >"$d/npm.out" 2>>"$log")
  m1 m0b-sums "claude_npm_lock_exit=$?"
  if [ ! -s "$d/work/package-lock.json" ]; then
    m1fail m0b-sums "claude-lock: no package-lock.json ($(head -c 300 "$d/npm.out" "$log" | tr '\n' '|'))"
    return 1
  fi
  # The assertions that Claude Code was not fetched or put on this machine.
  tgz=$(grep -c -E '\.tgz' "$log" || true)
  reqs=$(grep -c -E 'http fetch' "$log" || true)
  m1 m0b-sums "claude_http_requests=${reqs:-0} tgz_requests=${tgz:-0}"
  if [ "${reqs:-0}" = 0 ]; then
    m1fail m0b-sums "claude-lock: the http log captured no request: it proves nothing"
    hit=1
  fi
  if [ "${tgz:-0}" != 0 ]; then
    m1fail m0b-sums "claude-lock: npm requested $tgz .tgz URL(s): a tarball was fetched"
    hit=1
  fi
  # A second proof, from npm's own cache (fresh, in $d/cache): no index entry may name a tarball.
  ce=$(find "$d/cache/_cacache/index-v5" -type f 2>/dev/null | wc -l)
  ct=$(grep -r -l -E '\.tgz' "$d/cache/_cacache/index-v5" 2>/dev/null | wc -l)
  m1 m0b-sums "claude_cache_entries=${ce:-0} claude_cache_tgz_entries=${ct:-0}"
  if [ "${ce:-0}" = 0 ]; then
    m1fail m0b-sums "claude-lock: the npm cache index is empty: the cache proof proves nothing"
    hit=1
  fi
  if [ "${ct:-0}" != 0 ]; then
    m1fail m0b-sums "claude-lock: $ct npm cache index entr(ies) name a .tgz: a tarball was fetched"
    hit=1
  fi
  nm=$(find "$d" -name node_modules -print 2>/dev/null | head -n 3 | tr '\n' ' ')
  m1 m0b-sums "claude_node_modules_in_temp=${nm:-none}"
  if [ -n "$nm" ]; then
    m1fail m0b-sums "claude-lock: a node_modules directory exists: $nm"
    hit=1
  fi
  n=$(find "$HOME" \( -type f -o -type l \) -name claude -print 2>/dev/null | head -n 3 | tr '\n' ' ')
  for dir in $(printf '%s' "$PATH" | tr ':' ' '); do
    [ -e "$dir/claude" ] && n="$n$dir/claude "
  done
  m1 m0b-sums "claude_program_in_home_or_path=${n:-none}"
  if [ -n "$n" ]; then
    m1fail m0b-sums "claude-lock: a claude program exists: $n"
    hit=1
  fi
  [ "$hit" = 0 ] || return 1
  p=$d/work/package-lock.json
  m1 m0b-sums "claude_lock_packages=$(jq -r '.packages | length' "$p") lockfileVersion=$(jq -r .lockfileVersion "$p")"
  m1 m0b-sums "claude_lock_entries_without_integrity=$(jq -r '[.packages | to_entries[] | select(.key != "" and .value.integrity == null)] | map(.key) | join(",") | if . == "" then "none" else . end' "$p")"
  m1 m0b-sums "claude_lock_entries_not_from_registry=$(jq -r '[.packages | to_entries[] | select(.key != "" and ((.value.resolved // "") | startswith("https://registry.npmjs.org/") | not)) | .key] | join(",") | if . == "" then "none" else . end' "$p")"
  m1 m0b-sums "claude_lock_platform_packages=$(jq -r '[.packages | keys[] | select(test("linux|darwin|win32|musl|arm64|x64"))] | join(",")' "$p" | head -c 800)"
  m1 m0b-sums "claude_lock_optional_of_root_dep=$(jq -r --arg p "node_modules/$pkg" '.packages[$p].optionalDependencies // {} | to_entries | map(.key + "=" + .value) | join(",")' "$p" | head -c 800)"
  m1 m0b-sums "claude_lock_install_scripts=$(jq -r '[.packages | to_entries[] | select(.value.hasInstallScript == true) | .key] | join(",") | if . == "" then "none" else . end' "$p")"
  m1 m0b-sums "claude_lock_bins=$(jq -r --arg p "node_modules/$pkg" '.packages[$p].bin // {} | to_entries | map(.key + "=" + .value) | join(",")' "$p")"
  fixture m0b-sums "claude-package-json" "$d/work/package.json"
  fixture m0b-sums "claude-package-lock" "$p"
  m1 m0b-sums "claude_lock_done=yes"
}

# do_claude_script_facts: what the install script of the Claude Code launcher package is, read without installing.
# The ONE tarball that the committed lock (locks/claude/package-lock.json) names for the root package is downloaded
# from registry.npmjs.org to a scratch file, checked against the lock's sha512, and READ with tar to stdout: its listing,
# its package.json and the file its install script names are printed as fixtures. Nothing is extracted to a directory,
# installed or run; the scratch directory is deleted and the sandbox is checked for node_modules and a claude program.
# URL and integrity are the values of the committed lock (this function cannot read the repository).
do_claude_script_facts() {
  local url=https://registry.npmjs.org/@anthropic-ai/claude-code/-/claude-code-2.1.352.tgz
  local want='sha512-SJ3an3uMjSlPEeon8Gwn1y0fv8/tyV8KJue8NJyrY8OvsSZEodkoBW4C7I2M6d/PJhxRI20U8Kv5O1Bf0XA9xQ=='
  local d tgz got scripts f i=0 n hit=0 nm dir lock
  mkdir -p "$M1OUT/m0b-sums"
  case $url in
    https://registry.npmjs.org/*) ;;
    *) m1fail m0b-sums "claude-script: the URL is not on registry.npmjs.org"; return 1 ;;
  esac
  lock=/usr/local/share/bbraft/agents/locks/claude/package-lock.json
  if [ -r "$lock" ]; then
    m1 m0b-sums "claude_script_lock_in_image=$(jq -r '.packages["node_modules/@anthropic-ai/claude-code"] | (.resolved == "'"$url"'" and .integrity == "'"$want"'")' "$lock")"
  fi
  d=$(mktemp -d "$M1OUT/m0b-sums/claude-script.XXXXXX") || { m1fail m0b-sums "claude-script: no temp directory"; return 1; }
  tgz=$d/one.tgz
  m1 m0b-sums "claude_script_run=one tarball from registry.npmjs.org, checked against the lock's sha512, read with tar to stdout; never extracted, installed or run"
  if ! curl -q -fsSL --proto '=https' --tlsv1.2 --connect-timeout 30 --max-time 300 --max-filesize 300000000 -o "$tgz" "$url"; then
    rm -rf "$d"
    m1fail m0b-sums "claude-script: the download failed"
    return 1
  fi
  got=sha512-$(openssl dgst -sha512 -binary "$tgz" | base64 -w0)
  if [ "$got" != "$want" ]; then
    rm -rf "$d"
    m1fail m0b-sums "claude-script: the tarball does not match the lock's integrity"
    return 1
  fi
  m1 m0b-sums "claude_script_tgz bytes=$(stat -c %s "$tgz") integrity=matches the lock"
  tar -tvzf "$tgz" 2>&1 | awk '{print $1, $3, $6}' | head -n 200 >"$d/listing.txt"
  m1 m0b-sums "claude_script_entries=$(wc -l <"$d/listing.txt") exe_entry=$(grep -E ' package/bin/claude\.exe$' "$d/listing.txt" | tr '\n' ';')"
  fixture m0b-sums "claude-launcher-listing" "$d/listing.txt"
  tar -xzOf "$tgz" package/package.json >"$d/package.json" 2>/dev/null
  m1 m0b-sums "claude_script_package_json=bin=$(jq -c '.bin // "none"' "$d/package.json") scripts=$(jq -c '.scripts // "none"' "$d/package.json") optionalDependencies=$(jq -c '.optionalDependencies // "none"' "$d/package.json") files=$(jq -c '.files // "none"' "$d/package.json")"
  fixture m0b-sums "claude-launcher-package-json" "$d/package.json"
  scripts=$(jq -r '.scripts // {} | to_entries[] | select(.key | test("install")) | .value' "$d/package.json")
  m1 m0b-sums "claude_script_install_commands=$(printf '%s' "$scripts" | tr '\n' ';')"
  for f in $(printf '%s\n' "$scripts" | grep -o -E '[A-Za-z0-9_./-]+\.(cjs|mjs|js|sh)' | sort -u | head -n 5); do
    i=$((i + 1))
    f=${f#./}
    if tar -xzOf "$tgz" "package/$f" >"$d/script.$i" 2>/dev/null && [ -s "$d/script.$i" ]; then
      m1 m0b-sums "claude_script_file[$i]=$f bytes=$(stat -c %s "$d/script.$i")"
      fixture m0b-sums "claude-launcher-script-$i" "$d/script.$i"
    else
      m1 m0b-sums "claude_script_file[$i]=$f not-in-the-tarball"
    fi
  done
  rm -rf "$d"
  # Nothing of the package is left, and Claude Code is not on this machine.
  [ ! -e "$d" ] || { m1fail m0b-sums "claude-script: the scratch directory is still there"; hit=1; }
  nm=$(find "$M1OUT" "$HOME" -maxdepth 6 -name node_modules -print 2>/dev/null | head -n 3 | tr '\n' ' ')
  m1 m0b-sums "claude_script_node_modules=${nm:-none}"
  [ -z "$nm" ] || { m1fail m0b-sums "claude-script: node_modules exists: $nm"; hit=1; }
  n=$(find "$HOME" \( -type f -o -type l \) \( -name claude -o -name 'claude.exe' \) -print 2>/dev/null | head -n 3 | tr '\n' ' ')
  for dir in $(printf '%s' "$PATH" | tr ':' ' '); do
    [ -e "$dir/claude" ] && n="$n$dir/claude "
  done
  m1 m0b-sums "claude_script_program_in_home_or_path=${n:-none}"
  [ -z "$n" ] || { m1fail m0b-sums "claude-script: a claude program exists: $n"; hit=1; }
  [ "$hit" = 0 ] || return 1
  m1 m0b-sums "claude_script_done=yes"
}

do_sums_facts() {
  local d=$M1OUT/m0b-sums c build=20261215 pyver=3.14.11 name f u
  mkdir -p "$d"
  m1 m0b-sums "run=3 (the pinned Python builds of vibe: sizes and sums)"
  for c in x86_64 aarch64; do
    name=cpython-$pyver+$build-$c-unknown-linux-gnu-install_only_stripped.tar.gz
    f=$d/$name
    for u in "https://releases.astral.sh/github/python-build-standalone/releases/download/$build/cpython-$pyver%2B$build-$c-unknown-linux-gnu-install_only_stripped.tar.gz" \
      "https://github.com/astral-sh/python-build-standalone/releases/download/$build/cpython-$pyver%2B$build-$c-unknown-linux-gnu-install_only_stripped.tar.gz"; do
      if sums_get "$u" "$f"; then
        m1 m0b-sums "python_${c}_url=$u bytes=$(stat -c %s "$f") sha256=$(sha256sum "$f" | cut -d' ' -f1)"
        sums_list "python_$c" "$f"
        rm -f "$f"
      else
        m1 m0b-sums "python_${c}_url=$u download=failed"
      fi
    done
  done
  m1 m0b-sums "done disk_free_mib=$(disk_free_mib)"
}

# ---------------------------------------------------------------------------
# m2-install: every pinned installer, in a sandbox of its own: the install through bbraft-agents, its time and disk,
# the version against the pin, then a run against a copy of the agents directory with one sum (or one integrity)
# changed, which must fail with the checksum message and leave no binary. Claude is only asked to install, and must be
# denied (exit 3). Facts; a failed expectation is an M1FAIL.
# ---------------------------------------------------------------------------
AGENTS_SHARE=/usr/local/share/bbraft/agents

# do_claude_stub: the second line of the claude rule in this sandbox too.
do_claude_stub() {
  sudo tee "$AGENTS_SHARE/claude.sh" >/dev/null <<'STUB'
#!/bin/sh
# e2e-p6 stub: the claude install is refused on test machines.
echo "e2e-p6 stub: the claude install is refused on test machines" >&2
touch /tmp/m1-claude-install-attempted
exit 1
STUB
  sudo chmod 0755 "$AGENTS_SHARE/claude.sh"
  rm -f /tmp/m1-claude-install-attempted
  do_denycheck
}

# in_bin H: where the harness's program lands, and its pinned version.
in_bin() {
  case $1 in
    opencode) echo "$HOME/.opencode/bin/opencode 2.6.0" ;;
    kimi) echo "$HOME/.kimi-code/bin/kimi 2.10.1" ;;
    prime) echo "$HOME/.local/bin/prime-agent 0.10.8" ;;
    codex) echo "$HOME/.local/bin/codex 0.178.0" ;;
    pi) echo "$HOME/.local/bin/pi 1.10.0" ;;
    mistral) echo "$HOME/.local/bin/vibe 3.2.4" ;;
  esac
}

# in_remove H: what an install of H put into the home, removed (the tampered run must start from nothing).
in_remove() {
  case $1 in
    opencode) rm -rf "${HOME:?}/.opencode" ;;
    kimi) rm -rf "${HOME:?}/.kimi-code" ;;
    prime) rm -rf "${HOME:?}/.local/share/prime-agent" "${HOME:?}/.local/bin/prime-agent" ;;
    codex | pi) rm -rf "${HOME:?}/.local/bin/$1" ;;
    mistral) rm -rf "${HOME:?}/.local/bin/vibe" ;;
  esac
  # every stamp and every npm or venv install of ours: the next install starts from nothing (uv goes too)
  rm -rf "${HOME:?}/.local/share/bbraft-agents" "${HOME:?}/.local/bin/uv" "${HOME:?}/.local/bin/uvx"
}

# in_tamper H DIR: a copy of the agents directory in DIR with one thing changed that the install of H checks.
in_tamper() {
  local h=$1 d=$2 f
  rm -rf "${d:?}"
  cp -r "$AGENTS_SHARE" "$d"
  case $h in
    opencode | kimi | prime) f=$d/sums/$h.txt ;;
    mistral) f=$d/sums/python.txt ;;
    codex | pi) f=$d/locks/$h/package-lock.json ;;
  esac
  if [ "$h" = codex ] || [ "$h" = pi ]; then
    # every integrity of the lock: its first characters changed (only the packages npm fetches are checked)
    sed -i -E 's/"integrity": "sha512-[A-Za-z0-9+\/=]{4}/"integrity": "sha512-AAAA/g' "$f"
  else
    sed -i -e 's/^0/1/;t' -e 's/^./0/' "$f"
  fi
}

# in_update_facts H BIN: what the installed harness says about updating itself (facts, never a failure): the update
# flags of its --help, the names its files hold, and the hosts a `--version` run reaches for with an empty home
# (every connection goes to a local proxy that answers 403 and logs the host).
in_update_facts() {
  local h=$1 bin=$2 d=$M1OUT/m2-install/update-$1 target port=18911 empty hosts i
  mkdir -p "$d"
  timeout 30 "$bin" --help >"$d/help.txt" 2>&1 </dev/null || true
  m1 m2-install "${h}_update_flags_in_help=$(grep -a -i -E 'update|upgrade|auto-?update|version.?check' "$d/help.txt" | head -n 8 | cut -c1-160 | tr '\n' '|')"
  for i in 1 2 3; do timeout 30 "$bin" update --help >"$d/update-help.txt" 2>&1 </dev/null && break; done
  m1 m2-install "${h}_update_subcommand_help=$(head -n 4 "$d/update-help.txt" | cut -c1-160 | tr '\n' '|')"
  case $h in
    codex | pi | mistral) target=$(readlink -f "$HOME/.local/share/bbraft-agents/$h") ;;
    *) target=$(readlink -f "$bin") ;;
  esac
  [ -n "$target" ] || target=$(readlink -f "$bin")
  m1 m2-install "${h}_update_names_in_files=$(timeout 180 grep -r -a -o -h -i -E '[A-Za-z0-9_.-]{0,30}(auto-?update|update[_-]?check|check[_-]?for[_-]?update|self-?update|no[_-]?update|disable[_-]?update|update[_-]?notifier|version[_-]?check|autoupgrade)[A-Za-z0-9_.-]{0,30}' "$target" 2>/dev/null | sort -u | head -n 30 | tr '\n' ' ' | cut -c1-900)"
  m1 m2-install "${h}_update_env_names_in_files=$(timeout 180 grep -r -a -o -h -E '[A-Z][A-Z0-9_]{2,40}(UPDATE|UPGRADE)[A-Z0-9_]{0,30}|(UPDATE|UPGRADE)[A-Z0-9_]{2,40}' "$target" 2>/dev/null | sort -u | head -n 30 | tr '\n' ' ' | cut -c1-900)"
  # The hosts a `--version` run with an empty home reaches for.
  empty=$(mktemp -d)
  python3 -I -B "$M0/m1connect.py" "$port" "$d/hosts.txt" 25 &
  sleep 1
  (cd "$empty" && HOME=$empty XDG_CONFIG_HOME=$empty/.config XDG_DATA_HOME=$empty/.local/share HTTPS_PROXY=http://127.0.0.1:$port HTTP_PROXY=http://127.0.0.1:$port \
    ALL_PROXY=http://127.0.0.1:$port NODE_USE_ENV_PROXY=1 NO_PROXY= PATH="$HOME/.local/bin:$PATH" timeout 20 "$bin" --version >"$d/version-proxied.txt" 2>&1 </dev/null) || true
  wait
  hosts=$(sort -u "$d/hosts.txt" 2>/dev/null | tr '\n' ' ')
  m1 m2-install "${h}_version_run_hosts_tried=${hosts:-none}"
  rm -rf "${empty:?}"
}

# in_proxied_hosts D BIN TAG [NAME=VALUE...]: the hosts a `--version` run with an empty home and the variables given
# reaches for (every connection goes to a local proxy that answers 403 and logs the host), on one line.
in_proxied_hosts() {
  local d=$1 bin=$2 tag=$3 port=18911 empty
  shift 3
  empty=$(mktemp -d)
  : >"$d/hosts-$tag.txt"
  python3 -I -B "$M0/m1connect.py" "$port" "$d/hosts-$tag.txt" 25 &
  sleep 1
  (cd "$empty" && env "$@" HOME="$empty" XDG_CONFIG_HOME="$empty/.config" XDG_DATA_HOME="$empty/.local/share" \
    HTTPS_PROXY="http://127.0.0.1:$port" HTTP_PROXY="http://127.0.0.1:$port" ALL_PROXY="http://127.0.0.1:$port" \
    NODE_USE_ENV_PROXY=1 NO_PROXY= PATH="$HOME/.local/bin:$PATH" timeout 20 "$bin" --version >"$d/version-$tag.txt" 2>&1 </dev/null) || true
  wait
  sort -u "$d/hosts-$tag.txt" 2>/dev/null | tr '\n' ' '
  rm -rf "${empty:?}"
}

# in_switch_facts H BIN PIN: the update switches the agent server uses, checked against the installed harness (facts;
# a codex override that does not parse is a failure, since the agent server passes it on every start).
in_switch_facts() {
  local h=$1 bin=$2 want=$3 d=$M1OUT/m2-install/update-$1 target out rc name hosts
  mkdir -p "$d"
  case $h in
    codex)
      # The agent server starts `codex -c check_for_update_on_startup=false app-server`: the override must parse.
      timeout 30 "$bin" -c check_for_update_on_startup=false --version >"$d/override-version.txt" 2>&1 </dev/null
      rc=$?
      out=$(head -n 2 "$d/override-version.txt" | tr '\n' ' ')
      m1 m2-install "codex_update_override_version_exit=$rc output=$(printf '%s' "$out" | cut -c1-200)"
      case $rc:$out in
        0:*"$want"*) m1 m2-install "codex_update_override_parses=yes" ;;
        *) m1fail m2-install "codex: -c check_for_update_on_startup=false --version exited $rc or lacks the pin $want" ;;
      esac
      ;;
    kimi)
      target=$(readlink -f "$bin")
      m1 m2-install "kimi_update_names_matching=$(timeout 180 grep -r -a -o -h -i -E '[A-Za-z0-9_.-]{0,40}(auto.?update|update.?check|disable[A-Za-z0-9_.-]{0,20}update)[A-Za-z0-9_.-]{0,40}' "$target" 2>/dev/null | sort -u | head -n 30 | cut -c1-120 | tr '\n' ' ' | cut -c1-1200)"
      m1 m2-install "kimi_isAutoUpdateDisabledByEnv_context=$(timeout 180 grep -r -a -o -h -E '.{0,400}isAutoUpdateDisabledByEnv.{0,400}' "$target" 2>/dev/null | head -n 3 | tr -c '[:print:]\n' ' ' | cut -c1-800 | tr '\n' '|')"
      m1 m2-install "kimi_checkForUpdates_context=$(timeout 180 grep -r -a -o -h -E '.{0,400}checkForUpdates.{0,400}' "$target" 2>/dev/null | head -n 2 | tr -c '[:print:]\n' ' ' | cut -c1-800 | tr '\n' '|')"
      timeout 180 grep -r -a -o -h -E '[A-Z][A-Z0-9_]*(AUTO_?UPDATE|UPDATE_CHECK|NO_UPDATE)[A-Z0-9_]*' "$target" 2>/dev/null | sort -u | head -n 8 >"$d/env-candidates.txt"
      m1 m2-install "kimi_update_env_candidates=$(tr '\n' ' ' <"$d/env-candidates.txt" | cut -c1-400)"
      # One proxied --version run per candidate, set to 1: a candidate that is the switch drops the update host.
      while read -r name; do
        [ -n "$name" ] || continue
        hosts=$(in_proxied_hosts "$d" "$bin" "env-$name" "$name=1")
        m1 m2-install "kimi_version_run_hosts_tried_with_${name}_1=${hosts:-none}"
      done <"$d/env-candidates.txt"
      ;;
  esac
}

in_one() { # H
  local h=$1 bv bin want t0 t1 d0 d1 rc log=$M1OUT/m2-install/$1.log tdir=$M1OUT/m2-install/agents-$1 out
  bv=$(in_bin "$h")
  bin=${bv% *}
  want=${bv#* }
  d0=$(home_kb)
  t0=$(now)
  timeout --kill-after=10 600 bbraft-agents install "$h" >"$log" 2>&1
  rc=$?
  t1=$(now)
  d1=$(home_kb)
  m1 m2-install "${h}_install_exit=$rc s=$(elapsed "$t0" "$t1") disk_added_home_kb=$((d1 - d0)) pin=$want"
  m1 m2-install "${h}_install_log_tail=$(tail -n 4 "$log" | tr '\n' '|' | cut -c1-400)"
  if [ "$rc" != 0 ] || [ ! -x "$bin" ]; then
    m1fail m2-install "$h: the install failed (exit $rc, $bin $([ -x "$bin" ] && echo present || echo missing))"
    return 0
  fi
  out=$(timeout 30 "$bin" --version 2>&1 | head -n 2 | tr '\n' ' ')
  m1 m2-install "${h}_version_output=$out"
  case $out in
    *"$want"*) m1 m2-install "${h}_version_matches_pin=yes" ;;
    *) m1fail m2-install "$h: the version output '$out' does not hold the pin $want" ;;
  esac
  fixture m2-install "$h-install-log" "$log"
  in_update_facts "$h" "$bin"
  in_switch_facts "$h" "$bin" "$want"
  # An install of what is installed is a no-op that says so.
  timeout 120 bbraft-agents install "$h" >"$log.again" 2>&1 || m1fail m2-install "$h: the second install failed: $(tail -n 2 "$log.again" | tr '\n' '|')"
  grep -q 'already installed (ours, verified)' "$log.again" || m1fail m2-install "$h: the second install did not find the first one verified: $(tail -n 2 "$log.again" | tr '\n' '|')"
  # The tampered run.
  in_remove "$h"
  in_tamper "$h" "$tdir"
  BBRAFT_AGENTS_DIR=$tdir timeout --kill-after=10 600 bbraft-agents install "$h" >"$log.tampered" 2>&1
  rc=$?
  m1 m2-install "${h}_tampered_exit=$rc message=$(grep -a -i -E 'checksum mismatch|EINTEGRITY|integrity|hash' "$log.tampered" | head -n 2 | cut -c1-240 | tr '\n' '|')"
  [ "$rc" != 0 ] || m1fail m2-install "$h: the install with a changed sum succeeded"
  grep -a -q -i -E 'checksum mismatch|EINTEGRITY|integrity|hash' "$log.tampered" ||
    m1fail m2-install "$h: the tampered install did not say why: $(tail -n 3 "$log.tampered" | tr '\n' '|' | cut -c1-300)"
  if [ -e "$bin" ]; then m1fail m2-install "$h: the binary is there after a failed (tampered) install"; else m1 m2-install "${h}_no_binary_after_tampered=yes"; fi
  rm -rf "${tdir:?}"
}

do_install_facts() {
  local h rc
  mkdir -p "$M1OUT/m2-install"
  do_claude_stub
  if [ ! -d "$AGENTS_SHARE/sums" ] || [ ! -d "$AGENTS_SHARE/locks" ]; then
    m1fail m2-install "this image has no $AGENTS_SHARE/sums or locks: its installers are not the pinned ones"
    return 0
  fi
  m1 m2-install "tools: node=$(node --version 2>&1) npm=$(npm --version 2>&1) curl=$(curl --version | head -n 1 | cut -d' ' -f2) disk_free_mib=$(disk_free_mib) cpu=$(uname -m) avx2=$(grep -c -w avx2 /proc/cpuinfo | head -n 1)"
  for h in opencode kimi prime codex pi mistral; do
    in_one "$h"
  done
  # Claude: asked to install, denied before anything runs.
  bbraft-agents install claude >"$M1OUT/m2-install/claude.log" 2>&1
  rc=$?
  m1 m2-install "claude_install_exit=$rc"
  [ "$rc" = 3 ] || m1fail m2-install "bbraft-agents install claude exited $rc, want 3 (denied)"
  do_denycheck
  m1 m2-install "disk_free_mib_at_the_end=$(disk_free_mib)"
}

# ---------------------------------------------------------------------------
# The claude guard.
# ---------------------------------------------------------------------------
do_noclaude() {
  local hit=0 p f n pat a=clau b=de c=anthr d=opic
  if command -v claude >/dev/null 2>&1; then
    m1fail no-claude "claude is on the PATH: $(command -v claude)"
    hit=1
  fi
  for p in "$HOME/.local/bin/claude" "$HOME/.claude" "$HOME/.claude.json" "$HOME/.npm-global/bin/claude" /usr/local/bin/claude /usr/bin/claude; do
    if [ -e "$p" ] || [ -L "$p" ]; then
      m1fail no-claude "$p exists"
      hit=1
    fi
  done
  f=$(find "$HOME" /usr/local /opt -xdev -maxdepth 7 \( -type f -o -type l \) -name claude 2>/dev/null | head -n 3 | tr '\n' ' ')
  if [ -n "$f" ]; then
    m1fail no-claude "a file named claude: $f"
    hit=1
  fi
  f=$(npm ls -g --depth=0 2>/dev/null | grep -i -E 'claude|anthropic' | head -n 3 | tr '\n' ' ')
  if [ -n "$f" ]; then
    m1fail no-claude "npm global list: $f"
    hit=1
  fi
  if [ -e /tmp/m1-claude-install-attempted ]; then
    m1fail no-claude "the claude install stub was run (its marker is there)"
    hit=1
  fi
  grep -q 'e2e-p6 stub' /usr/local/share/bbraft/agents/claude.sh 2>/dev/null || m1 no-claude "note=the stub is not in this sandbox's claude.sh (a fork or a copy that was not prepared)"
  # The mock's record: not one request on its anthropic routes.
  if [ -f "$M1REC" ]; then
    n=$(jq -s '[.[] | select(((.path // "") | startswith("/anthropic")) or ((.family // "") == "anthropic"))] | length' "$M1REC" 2>/dev/null || echo "?")
    m1 no-claude "mock_requests_on_anthropic_routes=$n"
    if [ "$n" != 0 ]; then
      m1fail no-claude "the mock got $n request(s) on its anthropic routes"
      hit=1
    fi
  fi
  # Logs: the hosts of claude and anthropic. The names are put together here so that this file does not match itself.
  pat="${a}${b}\\.(ai|com)|${c}${d}\\.com|@${c}${d}-ai"
  n=$( { sudo journalctl --no-pager 2>/dev/null; cat "$HOME"/.local/share/opencode/log/*.log "$M1OUT"/*.out "$M1OUT"/*.log 2>/dev/null; } | grep -c -E "$pat" || true)
  m1 no-claude "log_lines_naming_the_hosts=${n:-0}"
  if [ "${n:-0}" != 0 ]; then
    m1fail no-claude "the sandbox's logs name the claude or anthropic hosts ($n line(s))"
    hit=1
  fi
  [ "$hit" = 0 ] || printf 'M1FAIL no-claude !!! CLAUDE GUARD HIT: Claude Code left a trace in this sandbox !!!\n'
  m1 no-claude "guard=$([ "$hit" = 0 ] && echo clean || echo HIT)"
}

# ---------------------------------------------------------------------------
cmd=${1:-}
shift || true
case $cmd in
  prepare) do_prepare ;;
  ensure-opencode) do_ensure_opencode ;;
  prepare-pi) do_prepare_pi ;;
  pi-present) do_pi_present ;;
  sums-facts) do_sums_facts ;;
  claude-lock-facts) do_claude_lock_facts ;;
  claude-script-facts) do_claude_script_facts ;;
  install-facts) do_install_facts ;;
  opencode-facts) do_opencode_facts ;;
  kimi-facts) do_kimi_facts ;;
  prime-facts) do_prime_facts ;;
  stdin-facts) do_stdin_facts ;;
  recn) do_recn ;;
  req) do_req "$@" ;;
  reqx) do_reqx "$@" ;;
  denycheck) do_denycheck ;;
  noclaude) do_noclaude ;;
  *)
    echo "m1g.sh: unknown command '$cmd'" >&2
    exit 2
    ;;
esac
M1KIT_GUEST
}

m1_emit_sleep() { # DIR: SIGINT while a tool runs `sleep 300`
  cat >"$1/m1sleep.py" <<'M1KIT_SLEEP'
#!/usr/bin/env python3
"""m1sleep.py OPENCODE REPO OUTDIR MODEL

Starts opencode as the agent server does (one process, its own process group, the prompt on standard input), waits for
the tool it runs (`sleep 300`), sends SIGINT to the opencode process only, and says, 5 s later, whether the sleep is
still alive and whether it is in opencode's process group or session. Prints "KV key=value" lines. Everything it
started is killed before it returns."""
import os
import signal
import subprocess
import sys
import time


def stat(pid):
    try:
        with open("/proc/%d/stat" % pid) as f:
            s = f.read()
    except OSError:
        return None
    rp = s.rfind(")")
    if rp < 0:
        return None
    f = s[rp + 2:].split()
    return {"state": f[0], "ppid": int(f[1]), "pgrp": int(f[2]), "sid": int(f[3]), "comm": s[s.find("(") + 1:rp]}


def sleepers():
    found = []
    for d in os.listdir("/proc"):
        if not d.isdigit():
            continue
        try:
            with open("/proc/%s/cmdline" % d, "rb") as f:
                cmd = f.read()
        except OSError:
            continue
        if cmd == b"sleep\x00300\x00":
            found.append(int(d))
    return found


def alive(pid):
    st = stat(pid)
    return st is not None and st["state"] != "Z"


def kv(k, v):
    print("KV %s=%s" % (k, str(v).replace("\n", " ")[:400]))
    sys.stdout.flush()


def main():
    oc, repo, out, model = sys.argv[1:5]
    so = open(os.path.join(out, "sleep-stdout.jsonl"), "wb")
    se = open(os.path.join(out, "sleep-stderr.txt"), "wb")
    p = subprocess.Popen([oc, "run", "--format", "json", "--standalone", "--auto", "--model", model],
                         stdin=subprocess.PIPE, stdout=so, stderr=se, cwd=repo,
                         preexec_fn=lambda: os.setpgid(0, 0))
    sl = None
    try:
        p.stdin.write(b"M1SLEEP run the long tool\n")
        p.stdin.close()
        end = time.time() + 120
        while time.time() < end and p.poll() is None:
            f = sleepers()
            if f:
                sl = f[0]
                break
            time.sleep(0.2)
        if sl is None:
            kv("sleep_tool_started", "no (opencode exit %s)" % p.poll())
            return
        kv("sleep_tool_started", "yes")
        time.sleep(0.5)
        ss = stat(sl)
        os_ = stat(p.pid)
        chain = []
        x = sl
        for _ in range(8):
            st = stat(x)
            if st is None:
                break
            chain.append("%d(%s)" % (x, st["comm"]))
            if x == p.pid or st["ppid"] <= 1:
                break
            x = st["ppid"]
        kv("sleep_parent_chain", " <- ".join(chain))
        kv("opencode_pid_pgrp_sid", "%d %d %d" % (p.pid, os_["pgrp"], os_["sid"]) if os_ else p.pid)
        kv("sleep_pid_pgrp_sid", "%d %d %d" % (sl, ss["pgrp"], ss["sid"]) if ss else sl)
        kv("sleep_in_opencode_process_group", "yes" if ss and ss["pgrp"] == p.pid else "no")
        kv("sleep_in_opencode_session", "yes" if ss and os_ and ss["sid"] == os_["sid"] else "no")
        os.kill(p.pid, signal.SIGINT)
        t0 = time.time()
        time.sleep(5)
        kv("sleep_alive_5s_after_sigint", "yes" if alive(sl) else "no")
        kv("opencode_alive_5s_after_sigint", "yes" if p.poll() is None else "no (exit %s)" % p.returncode)
        while p.poll() is None and time.time() - t0 < 25:
            time.sleep(0.2)
        kv("opencode_exit_after_sigint_s", "%.1f" % (time.time() - t0) if p.poll() is not None else "still running after 25")
        if p.poll() is not None:
            kv("opencode_exit_code", p.returncode)
        kv("sleep_alive_at_the_end", "yes" if alive(sl) else "no")
    finally:
        # Whatever this started: the sleep by its pid, opencode's group.
        if sl is not None:
            try:
                os.kill(sl, signal.SIGKILL)
            except OSError:
                pass
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except OSError:
            pass
        try:
            p.wait(10)
        except subprocess.TimeoutExpired:
            pass


if __name__ == "__main__":
    main()
M1KIT_SLEEP
}

m1_emit_probe() { # DIR: m0b-stdin's driver: a signal while a tool runs, and an ACP session
  cat >"$1/m1probe.py" <<'M1KIT_PROBE'
#!/usr/bin/env python3
"""m1probe.py, for m0b-stdin. Prints "KV key=value" lines; kills everything it started before it returns.

  m1probe.py sig SIGNAME OUTDIR TAG REPO PROMPT -- CMD...
      CMD in its own process group with PROMPT on standard input; once the tool's `sleep 300` runs, SIGNAME to the
      leader only; then the exit code, the time it took, and whether the sleep outlived it.
  m1probe.py acp OUTDIR TAG REPO SESSION_OR_- PROMPT CANCEL_PROMPT_OR_- -- CMD...
      An Agent Client Protocol session over CMD's stdio: initialize, session/new (or session/load of SESSION),
      session/prompt with PROMPT; with CANCEL_PROMPT, a second prompt whose tool is `sleep 300`, cancelled with
      session/cancel once the sleep runs. Permission requests are allowed; other requests from the agent are
      refused. Every line both ways goes to OUTDIR/TAG-acp-{stdout,stdin}.jsonl."""
import json
import os
import queue
import signal
import subprocess
import sys
import threading
import time


def stat(pid):
    try:
        with open("/proc/%d/stat" % pid) as f:
            s = f.read()
    except OSError:
        return None
    rp = s.rfind(")")
    if rp < 0:
        return None
    f = s[rp + 2:].split()
    return {"state": f[0], "ppid": int(f[1]), "pgrp": int(f[2]), "sid": int(f[3])}


def sleepers():
    found = []
    for d in os.listdir("/proc"):
        if not d.isdigit():
            continue
        try:
            with open("/proc/%s/cmdline" % d, "rb") as f:
                cmd = f.read()
        except OSError:
            continue
        if cmd.endswith(b"sleep\x00300\x00") or cmd == b"sleep 300\x00":
            found.append(int(d))
    return found


def alive(pid):
    st = stat(pid)
    return st is not None and st["state"] != "Z"


def kv(k, v):
    print("KV %s=%s" % (k, str(v).replace("\n", " ")[:400]))
    sys.stdout.flush()


def place(sl, leader):
    ss, ls = stat(sl), stat(leader)
    if not ss or not ls:
        return "gone"
    return "group=%s session=%s" % ("same" if ss["pgrp"] == ls["pgrp"] else "other",
                                   "same" if ss["sid"] == ls["sid"] else "other")


def reap(p, sl):
    for pid in sl:
        try:
            os.kill(pid, signal.SIGKILL)
        except OSError:
            pass
    try:
        os.killpg(p.pid, signal.SIGKILL)
    except OSError:
        pass
    try:
        p.wait(10)
    except subprocess.TimeoutExpired:
        pass


def sig(argv):
    signame, out, tag, repo, prompt = argv[:5]
    cmd = argv[argv.index("--") + 1:]
    so = open(os.path.join(out, tag + "-stdout.jsonl"), "wb")
    se = open(os.path.join(out, tag + "-stderr.txt"), "wb")
    p = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=so, stderr=se, cwd=repo,
                         preexec_fn=lambda: os.setpgid(0, 0))
    found = []
    try:
        p.stdin.write(prompt.encode() + b"\n")
        p.stdin.close()
        end = time.time() + 120
        while time.time() < end and p.poll() is None and not found:
            found = sleepers()
            time.sleep(0.2)
        if not found:
            kv("tool_started", "no (exit %s)" % p.poll())
            return
        kv("tool_started", "yes")
        time.sleep(0.5)
        kv("sleep_place", place(found[0], p.pid))
        os.kill(p.pid, getattr(signal, signame))
        t0 = time.time()
        while p.poll() is None and time.time() - t0 < 30:
            time.sleep(0.1)
        kv("exit_after_signal", "%s in %.1fs" % (p.returncode, time.time() - t0) if p.poll() is not None
           else "still running after 30s")
        time.sleep(2)
        kv("sleep_alive_after", "yes" if alive(found[0]) else "no")
    finally:
        reap(p, found)


class Peer:
    def __init__(self, cmd, repo, out, tag):
        self.log = open(os.path.join(out, tag + "-acp-stdout.jsonl"), "ab")
        self.sent = open(os.path.join(out, tag + "-acp-stdin.jsonl"), "ab")
        self.err = open(os.path.join(out, tag + "-acp-stderr.txt"), "ab")
        self.p = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self.err, cwd=repo,
                                  preexec_fn=lambda: os.setpgid(0, 0))
        self.q = queue.Queue()
        self.next = 0
        self.updates = {}
        self.perms = 0
        self.refused = set()
        threading.Thread(target=self.read, daemon=True).start()

    def read(self):
        for line in self.p.stdout:
            self.log.write(line)
            self.log.flush()
            self.q.put(line)
        self.q.put(None)

    def send(self, obj):
        b = (json.dumps(obj) + "\n").encode()
        self.sent.write(b)
        self.sent.flush()
        self.p.stdin.write(b)
        self.p.stdin.flush()

    def handle(self, m):
        meth = m.get("method")
        if meth == "session/update":
            k = ((m.get("params") or {}).get("update") or {}).get("sessionUpdate", "?")
            self.updates[k] = self.updates.get(k, 0) + 1
        elif meth == "session/request_permission" and "id" in m:
            opts = (m.get("params") or {}).get("options") or []
            pick = next((o for o in opts if str(o.get("kind", "")).startswith("allow")), opts[0] if opts else None)
            self.perms += 1
            if pick:
                self.send({"jsonrpc": "2.0", "id": m["id"],
                           "result": {"outcome": {"outcome": "selected", "optionId": pick.get("optionId")}}})
            else:
                self.send({"jsonrpc": "2.0", "id": m["id"], "result": {"outcome": {"outcome": "cancelled"}}})
        elif meth and "id" in m:
            self.refused.add(meth)
            self.send({"jsonrpc": "2.0", "id": m["id"], "error": {"code": -32601, "message": "not supported"}})

    def request(self, method, params, timeout, tick=None):
        self.next += 1
        rid = self.next
        self.send({"jsonrpc": "2.0", "id": rid, "method": method, "params": params})
        end = time.time() + timeout
        while time.time() < end:
            if tick:
                tick()
            try:
                line = self.q.get(timeout=0.2)
            except queue.Empty:
                continue
            if line is None:
                return None, "the process ended (exit %s)" % self.p.poll()
            try:
                m = json.loads(line)
            except ValueError:
                continue
            if not isinstance(m, dict):
                continue
            if m.get("id") == rid and "method" not in m:
                if "error" in m:
                    return None, "error " + json.dumps(m["error"])[:300]
                return m.get("result") or {}, None
            self.handle(m)
        return None, "no answer in %ds" % timeout


def acp(argv):
    out, tag, repo, session, prompt, cancel_prompt = argv[:6]
    cmd = argv[argv.index("--") + 1:]
    peer = Peer(cmd, repo, out, tag)
    found = []
    try:
        res, err = peer.request("initialize", {"protocolVersion": 1, "clientCapabilities": {
            "fs": {"readTextFile": False, "writeTextFile": False}, "terminal": False}}, 60)
        if err:
            kv("initialize", err)
            return
        caps = res.get("agentCapabilities") or {}
        kv("protocol_version", res.get("protocolVersion"))
        kv("agent_capabilities", json.dumps(caps)[:300])
        kv("auth_methods", ",".join(str(a.get("id")) for a in (res.get("authMethods") or [])) or "none")
        if session == "-":
            res, err = peer.request("session/new", {"cwd": repo, "mcpServers": []}, 60)
            if err:
                kv("session_new", err)
                return
            sid = res.get("sessionId")
            kv("session_id", sid)
        else:
            sid = session
            res, err = peer.request("session/load", {"sessionId": sid, "cwd": repo, "mcpServers": []}, 60)
            kv("session_load", err or "ok")
            if err:
                return
        t0 = time.time()
        res, err = peer.request("session/prompt", {"sessionId": sid, "prompt": [{"type": "text", "text": prompt}]}, 180)
        kv("prompt", err or "stopReason %s in %.1fs" % (res.get("stopReason"), time.time() - t0))
        kv("updates", json.dumps(peer.updates, sort_keys=True))
        kv("permission_requests", peer.perms)
        if cancel_prompt == "-":
            return
        peer.updates = {}
        state = {"sent": 0.0}

        def tick():
            if state["sent"] or not sleepers():
                return
            found.extend(sleepers())
            kv("cancel_sleep_place", place(found[0], peer.p.pid))
            peer.send({"jsonrpc": "2.0", "method": "session/cancel", "params": {"sessionId": sid}})
            state["sent"] = time.time()

        res, err = peer.request("session/prompt",
                                {"sessionId": sid, "prompt": [{"type": "text", "text": cancel_prompt}]}, 180, tick)
        if not state["sent"]:
            kv("cancel", "the sleep never ran (%s)" % (err or "stopReason %s" % res.get("stopReason")))
            return
        kv("cancel", err or "stopReason %s %.1fs after session/cancel" % (res.get("stopReason"),
                                                                          time.time() - state["sent"]))
        time.sleep(3)
        kv("cancel_sleep_alive_3s_after", "yes" if alive(found[0]) else "no")
        kv("cancel_process_alive", "yes" if peer.p.poll() is None else "no (exit %s)" % peer.p.returncode)
        kv("cancel_updates", json.dumps(peer.updates, sort_keys=True))
    finally:
        kv("refused_requests", ",".join(sorted(peer.refused)) or "none")
        try:
            peer.p.stdin.close()
        except OSError:
            pass
        t0 = time.time()
        while peer.p.poll() is None and time.time() - t0 < 5:
            time.sleep(0.1)
        kv("exit_on_stdin_close", peer.p.returncode if peer.p.poll() is not None else "still running after 5s")
        reap(peer.p, found)


if __name__ == "__main__":
    {"sig": sig, "acp": acp}[sys.argv[1]](sys.argv[2:])
M1KIT_PROBE
}

# ---------------------------------------------------------------------------
# Host helpers.
# ---------------------------------------------------------------------------
m1_say() { printf '%s\n' "$*" | tee -a "$M1_LOG"; }
m1_fact() { m1_say "M1 $1 $2"; }
m1_bad() {
  M1_FAILS=$((M1_FAILS + 1))
  m1_say "M1FAIL $1 $2"
}
m1_begin() { M1_FAILS=0; }
m1_end() {
  [ "$M1_FAILS" = 0 ] || e2e_fail "$M1_FAILS check(s) failed: see the M1FAIL lines above"
  e2e_pass
}

m1_state_set() { printf '%s\n' "$2" >"$M1_OUT/state/$1"; }
m1_state_get() { cat "$M1_OUT/state/$1" 2>/dev/null || true; }

# m1_cap SECONDS prints the wait a step may have: its own bound, cut to what is left of the run's budget.
m1_cap() {
  local left=$((M1_DEADLINE - $(date +%s)))
  if [ "$left" -lt 30 ]; then
    m1_say "M1FAIL host out of time (the ${M1_BUDGET_S}s budget of the guest part is used up)" >&2
    return 1
  fi
  if [ "$1" -le "$left" ]; then echo "$1"; else echo "$left"; fi
}

# m1_x SECONDS ARGS...: a command in the sandbox (M1_TARGET, else the main one). Its output goes to the screen, to
# M1_CALL (this call) and to M1_LOG (all calls); returns its exit code.
m1_x() {
  local secs rc=0
  secs=$(m1_cap "$1") || { M1_FAILS=$((M1_FAILS + 1)); return 0; }
  shift
  m1_say "STEP exec ${*:1:3} ... timeout=${secs}s"
  set +e
  BBRAFT_API_KEY=$api_key "$B" exec "${M1_TARGET:-$M1_ID}" --timeout "$secs" --stream -- "$@" 2>&1 | tee "$M1_CALL"
  rc=${PIPESTATUS[0]}
  set -e
  cat "$M1_CALL" >>"$M1_LOG"
  return "$rc"
}

# m1_g SECONDS COMMAND...: m1g.sh in the sandbox. Its M1FAIL lines and a bad exit status count as failures.
m1_g() {
  local secs=$1 rc=0 n
  shift
  m1_x "$secs" bash "$M1_GUEST/m1g.sh" "$@" || rc=$?
  n=$(grep -c 'M1FAIL ' "$M1_CALL" || true)
  M1_FAILS=$((M1_FAILS + n))
  if [ "$rc" != 0 ]; then
    M1_FAILS=$((M1_FAILS + 1))
    m1_say "M1FAIL host the sandbox command exited $rc: m1g.sh $*"
  fi
}

m1_in() { e2e4_in "$api_key" "${M1_TARGET:-$M1_ID}" "$@"; } # CMD...: its standard output; a failure ends the stage
m1_recn() { m1_in bash "$M1_GUEST/m1g.sh" recn; }          # how many requests the mock has recorded
m1_req() { m1_in bash "$M1_GUEST/m1g.sh" req "$@"; }       # SINCE MARK...: how many requests hold every MARK

# m1_cli SECONDS ARGS...: the CLI as the run's account. Standard output and error go to M1_CALL; returns its status.
m1_cli() {
  local secs rc=0
  secs=$(m1_cap "$1") || return 99
  shift
  m1_say "STEP bbraft $1 timeout=${secs}s"
  set +e
  BBRAFT_API_KEY=$api_key timeout --kill-after=10 "$secs" "$B" "$@" >"$M1_CALL" 2>&1
  rc=$?
  set -e
  { e2e_redact <"$M1_CALL" | cut -c1-300 | head -n 40 | sed 's/^/  | /' | tee -a "$M1_LOG"; } || true
  m1_say "  bbraft $1 exit $rc"
  return "$rc"
}

# m1_queued FIELD: a field of the {"event":"queued"} line of the last m1_cli output.
m1_queued() {
  jq -Rr --arg f "$1" 'fromjson? | select(type == "object" and .event == "queued") | .[$f] // empty' "$M1_CALL" | head -n 1
}

# m1_api NAME METHOD PATH BODYFILE [CURL_CONFIG_LINE...] prints the status; the answer stays in
# $work/secrets/NAME.body and .hdr.
m1_api() {
  local name=$1 method=$2 path=$3 body=${4:-}
  local -a cfg=("request = \"$method\"" 'max-time = 60')
  if [ -n "$body" ]; then
    cfg+=('header = "Content-Type: application/json"' "data-binary = \"@$body\"")
  fi
  e2e3_curl "$name" "$E2E4_API/api/v1$path" "header = \"Authorization: Bearer $E2E4_KEY\"" "${cfg[@]}" "${@:5}"
}

# m1_get NAME PATH: GET; the stage ends unless the answer is 200. The body is $work/secrets/NAME.body.
m1_get() {
  local code
  code=$(m1_api "$1" GET "$2" "")
  [ "$code" = 200 ] || e2e_fail "GET $2: HTTP $code: $(head -c 300 "$work/secrets/$1.body" 2>/dev/null | e2e_redact)"
}
m1_get_ok() { [ "$(m1_api "$1" GET "$2" "")" = 200 ]; } # as a condition

# m1_events ID [QUERY]: GET /events into $work/secrets/m1-events.body
m1_events() { m1_get m1-events "/sandboxes/$1/events${2:+?$2}"; }
m1_events_ok() { m1_get_ok m1-events "/sandboxes/$1/events${2:+?$2}"; }
m1_all_events() { m1_events "$1" "${2:+$2&}sort=asc&limit=200"; } # ID [QUERY]

# m1_run_status ID PROMPT_ID prints the status of the run, or http-N.
m1_run_status() {
  local code
  code=$(m1_api m1-run GET "/sandboxes/$1/prompts/$2" "")
  [ "$code" = 200 ] || { echo "http-$code"; return 0; }
  jq -r '.promptRun.status // "none"' "$work/secrets/m1-run.body"
}
m1_run_is() { [ "$(m1_run_status "$1" "$2")" = "$3" ]; } # ID PROMPT_ID STATUS

# m1_poll SECONDS WHAT CMD...: waits for CMD; the stage ends when it never succeeds.
m1_poll() {
  local secs=$1 what=$2
  shift 2
  m1_say "wait: $what (up to ${secs}s)"
  e2e2_poll "$secs" "$@" || e2e_fail "$what: not within ${secs}s"
}

# m1_jq STAGE DESC FILE FILTER [JQ_ARGS...]: a check; a filter that is not true counts a failure.
m1_jq() {
  local stage=$1 desc=$2 file=$3 filter=$4
  shift 4
  if jq -e "$@" "$filter" "$file" >/dev/null 2>&1; then
    m1_fact "$stage" "check[$desc]=ok"
  else
    m1_bad "$stage" "$desc (the filter says: $(jq -c "$@" "$filter" "$file" 2>&1 | head -c 200))"
  fi
}

# m1_keep NAME FILE: a JSON answer kept with the fixtures.
m1_keep() { cp "$2" "$M1_OUT/fixtures/api__$1.json" 2>/dev/null || true; }

# m1_prompt SECONDS ARGS...: bbraft prompt ID ... --json on the main sandbox (M1_TARGET), the account's flags added.
# Prints nothing; the output is in M1_CALL, m1_queued reads it.
m1_prompt() {
  local secs=$1
  shift
  m1_cli "$secs" prompt "${M1_TARGET:-$M1_ID}" --provider opencode --model "$M1_MODEL" --json "$@"
}

# m1_ensure_conv1 sets M1_CONV1 to the first conversation (made by m1-prompt, or by this when that stage did not run).
M1_CONV1=""
m1_ensure_conv1() {
  M1_CONV1=$(m1_state_get conv1)
  [ -z "$M1_CONV1" ] || return 0
  m1_g 900 ensure-opencode
  m1_prompt 300 --new "M1PROMPT write the file the script wants, then report." || e2e_fail "the first prompt of the run failed"
  M1_CONV1=$(m1_queued conversationId)
  [ -n "$M1_CONV1" ] || e2e_fail "the first prompt answered no conversation id"
  m1_state_set conv1 "$M1_CONV1"
}

# m1_bounds prints the stage bounds and their sum.
m1_bounds() {
  local e total=0 name secs
  echo "stage bounds in seconds (their sum is what a run's time limit is sized from; a normal run takes a third):"
  for e in "${M1_BOUNDS[@]}"; do
    name=${e% *}
    secs=${e#* }
    printf '  %-16s %5s\n' "$name" "$secs"
    total=$((total + secs))
  done
  printf '  %-16s %5s   (the guest part is cut at M1_BUDGET_S=%s)\n' "total" "$total" "$M1_BUDGET_S"
}

# ---------------------------------------------------------------------------
# Set-up stage.
# ---------------------------------------------------------------------------
stage_m1_prepare() {
  e2e_stage "m1-prepare"
  local f i
  M1_OUT=$E2E_OUT/m1-$(date +%Y%m%d-%H%M%S)
  mkdir -p "$M1_OUT/kit" "$M1_OUT/fixtures" "$M1_OUT/state"
  M1_LOG=$M1_OUT/guest.log
  M1_CALL=$M1_OUT/call.out
  : >"$M1_LOG"
  m1_bounds
  # Node a's unit is rendered by the role from E2E3_NODE_A_VARS (the memory snapshot budget included, or not with
  # M1_MEMORY=off): no drop-in and no restart. Without a pool, as p5-prepare.
  mkdir -p "$work/p5"
  chmod 700 "$work/p5"
  f=$(e2e5_default_image)
  [[ $f =~ ^[a-z0-9][a-z0-9._-]{0,57}$ ]] || e2e_fail "node a reports the default image '$f'"
  printf '%s\n' "$f" >"$work/p5/image.first"
  m1_state_set memory "$M1_MEM_ON"
  local feats="assign environment command_output"
  if [ "$M1_MEM_ON" = 1 ]; then
    feats="assign memory_snapshots environment command_output"
    e2e_priv grep -q -- -node.memory-snapshots-max "$_e2e_node_unit_path" ||
      e2e_fail "the role rendered node a's unit without -node.memory-snapshots-max (E2E3_NODE_A_VARS: $E2E3_NODE_A_VARS)"
  else
    m1_fact prepare "memory=off (node without memory snapshots)"
  fi
  for f in $feats; do
    e2e2_poll 60 e5_feature "$f" ||
      e2e_fail "the node does not report $f within 60s (it reports: $(e2e3_node_features); its memory log: $(e5_node_memory_log))"
  done
  [ "$M1_MEM_ON" = 0 ] || m1_fact prepare "memory=on node_log=$(e5_node_memory_log)"
  for f in /suspend: /memory:; do
    [ "$M1_MEM_ON" = 1 ] || break
    grep -q "/sandboxes/{sandboxId}$f" "$repo/api/bbraft-ext.yaml" ||
      e2e_fail "api/bbraft-ext.yaml has no /sandboxes/{sandboxId}$f: the memory snapshot routes are not in this build"
  done
  for f in /prompt: /events: /conversations: '/prompts/{promptId}:' /steer: /interrupt:; do
    grep -q "/sandboxes/{sandboxId}$f" "$repo/api/bbraft-v1.yaml" ||
      e2e_fail "api/bbraft-v1.yaml has no /sandboxes/{sandboxId}$f: the agent API is not in this build"
  done
  for f in prompt steer interrupt conversations events; do
    "$B" "$f" --help >/dev/null 2>&1 || e2e_fail "this bbraft has no '$f' command: the agent CLI is not in this build"
  done
  e2e3_secret "$M1_KEY" # the dummy key must be in no log of the run
  CGO_ENABLED=0 go build -o "$M1_OUT/kit/llmmock" ./internal/llmmock/cmd/llmmock ||
    e2e_fail "build internal/llmmock/cmd/llmmock"
  echo "llmmock: $(stat -c %s "$M1_OUT/kit/llmmock") bytes, sha256 $(sha256sum "$M1_OUT/kit/llmmock" | cut -c1-16)..."
  m1_emit_kit "$M1_OUT/kit"
  M1_ID=$(e2e5_new m1 "$M1_TYPE" "$(jq -cn --arg d "$M1_DENY" '{ttlSeconds: 21600, env: {BBRAFT_AGENTS_DENY: $d}}')")
  [[ $M1_ID == bx_* ]] || e2e_fail "no sandbox id"
  echo "sandbox $M1_ID of type $M1_TYPE, created with BBRAFT_AGENTS_DENY=$M1_DENY"
  BBRAFT_API_KEY=$api_key "$B" push "$M1_ID" "$M1_OUT/kit" --to "$M1_GUEST" >"$work/logs/m1-push.out" 2>&1 ||
    e2e_fail "push the kit: $(tail -c 300 "$work/logs/m1-push.out" | e2e_redact)"
  M1_DEADLINE=$(($(date +%s) + M1_BUDGET_S))
  M1_FAILS=0
  m1_x 60 chmod +x "$M1_GUEST/llmmock" "$M1_GUEST/m1g.sh" "$M1_GUEST/m0drive.py" "$M1_GUEST/m1sleep.py" || e2e_fail "chmod in the sandbox"
  m1_g 400 prepare
  [ "$M1_FAILS" = 0 ] || e2e_fail "the set-up inside the sandbox failed: see the M1FAIL lines above"
  f=$(m1_in bash -c 'printf "%s" "${BBRAFT_AGENTS_DENY-unset}"')
  m1_fact prepare "sandbox_env_BBRAFT_AGENTS_DENY_seen_by_exec=$f"
  m1_state_set deny_env_main "$f"
  # The agent server of the image says hello once the guest agent answers: without a row there is no agent API.
  for ((i = 0; i < 120; i++)); do
    [ "$(e2e2_sql "SELECT count(*) FROM public.agent_runners WHERE sandbox_id=:'id'" -v id="$M1_ID")" = 1 ] && break
    sleep 1
  done
  [ "$(e2e2_sql "SELECT count(*) FROM public.agent_runners WHERE sandbox_id=:'id'" -v id="$M1_ID")" = 1 ] ||
    e2e_fail "the agent server of $M1_ID did not say hello within 120s: this guest image has no agent server (or it cannot reach the platform)"
  m1_fact prepare "agent_server_hello=yes harnesses=$(e2e2_sql "SELECT harnesses::text FROM public.agent_runners WHERE sandbox_id=:'id'" -v id="$M1_ID" | cut -c1-300)"
  echo "INFO m1: output in $M1_OUT (guest.log, fixtures/); the guest part has ${M1_BUDGET_S}s"
  e2e_pass
}

# ---------------------------------------------------------------------------
# m0b: facts about the harnesses (no assertion beyond "ran").
# ---------------------------------------------------------------------------
stage_m1_m0b_sums() {
  e2e_stage "m0b-sums"
  m1_begin
  case ${SUMS_ONLY:-} in
    "") m1_g 900 sums-facts; m1_g 400 claude-lock-facts ;;
    claude) m1_g 400 claude-lock-facts ;;
    claude-script) m1_g 400 claude-script-facts ;;
    *) m1_say "M1FAIL m0b-sums SUMS_ONLY='$SUMS_ONLY': the values are claude and claude-script" ;;
  esac
  m1_end
}

stage_m1_m2_install() {
  e2e_stage "m2-install"
  m1_begin
  local id rc=0
  id=$(e2e5_new m2 "$M1_TYPE" "$(jq -cn --arg d "$M1_DENY" '{ttlSeconds: 14400, env: {BBRAFT_AGENTS_DENY: $d}}')")
  [[ $id == bx_* ]] || e2e_fail "no sandbox id"
  echo "sandbox $id for the installs, created with BBRAFT_AGENTS_DENY=$M1_DENY"
  BBRAFT_API_KEY=$api_key "$B" push "$id" "$M1_OUT/kit" --to "$M1_GUEST" >"$work/logs/m2-push.out" 2>&1 ||
    e2e_fail "push the kit: $(tail -c 300 "$work/logs/m2-push.out" | e2e_redact)"
  M1_TARGET=$id
  m1_x 60 chmod +x "$M1_GUEST/m1g.sh" || rc=$?
  m1_g 5400 install-facts
  M1_TARGET=""
  e2e2_delete "$id"
  m1_end
}

# ---------------------------------------------------------------------------
# m2-switch: one conversation goes opencode -> pi -> opencode.
# ---------------------------------------------------------------------------
M2SW_HEADER="This conversation started on other agent harnesses" # the start of the agent server's handoff header

stage_m1_m2_switch() {
  e2e_stage "m2-switch"
  m1_begin
  local id i rc conv p1 p2 p3 rec1 rec2 n st dir meta=$M1_OUT/state/m2-switch-meta.json runs=$M1_OUT/state/m2-switch-runs.jsonl
  id=$(e2e5_new m2sw "$M1_TYPE" "$(jq -cn --arg d "$M1_DENY" '{ttlSeconds: 7200, env: {BBRAFT_AGENTS_DENY: $d}}')")
  [[ $id == bx_* ]] || e2e_fail "no sandbox id"
  echo "sandbox $id for the switch, created with BBRAFT_AGENTS_DENY=$M1_DENY"
  BBRAFT_API_KEY=$api_key "$B" push "$id" "$M1_OUT/kit" --to "$M1_GUEST" >"$work/logs/m2sw-push.out" 2>&1 ||
    e2e_fail "push the kit: $(tail -c 300 "$work/logs/m2sw-push.out" | e2e_redact)"
  M1_TARGET=$id
  m1_x 60 chmod +x "$M1_GUEST/llmmock" "$M1_GUEST/m1g.sh" "$M1_GUEST/m0drive.py" "$M1_GUEST/m1sleep.py" || e2e_fail "chmod in the sandbox"
  m1_g 240 prepare
  m1_g 60 prepare-pi
  [ "$M1_FAILS" = 0 ] || e2e_fail "the set-up inside the sandbox failed: see the M1FAIL lines above"
  for ((i = 0; i < 120; i++)); do
    [ "$(e2e2_sql "SELECT count(*) FROM public.agent_runners WHERE sandbox_id=:'id'" -v id="$id")" = 1 ] && break
    sleep 1
  done
  [ "$(e2e2_sql "SELECT count(*) FROM public.agent_runners WHERE sandbox_id=:'id'" -v id="$id")" = 1 ] ||
    e2e_fail "the agent server of $id did not say hello within 120s"
  m1_g 900 ensure-opencode
  [ "$M1_FAILS" = 0 ] || e2e_fail "opencode is not installed in the sandbox"

  # Prompt 1: opencode, a new conversation.
  rc=0
  m1_cli 150 prompt "$id" --provider opencode --model "$M1_MODEL" --new --json "M2SWITCH-ONE first turn, on opencode." || rc=$?
  [ "$rc" = 0 ] || e2e_fail "prompt 1 (opencode) did not finish: exit $rc"
  p1=$(m1_queued promptId)
  conv=$(m1_queued conversationId)
  [ -n "$p1" ] && [ -n "$conv" ] || e2e_fail "prompt 1: no queued line with a promptId and a conversationId"
  m1_fact m2-switch "conversation=$conv prompt1=$p1"
  rec1=$(m1_recn)

  # Prompt 2: pi, the same conversation (the agent server installs pi first).
  rc=0
  m1_cli 600 prompt "$id" --provider pi --model "$M1_MODEL" --resume "$conv" --json "M2SWITCH-TWO second turn, on pi." || rc=$?
  [ "$rc" = 0 ] || e2e_fail "prompt 2 (pi) did not finish: exit $rc"
  p2=$(m1_queued promptId)
  [ "$(m1_queued conversationId)" = "$conv" ] || m1_bad m2-switch "prompt 2 went to conversation '$(m1_queued conversationId)', not $conv"
  rec2=$(m1_recn)
  n=$(m1_in bash "$M1_GUEST/m1g.sh" reqx "$rec1" +M2SWITCH-TWO "+$M2SW_HEADER" "+User: M2SWITCH-ONE")
  m1_fact m2-switch "pi_requests_with_handoff_and_prompt1=$n"
  [ "${n:-0}" -ge 1 ] || m1_bad m2-switch "no request of pi's turn holds the handoff header and prompt 1"

  # Prompt 3: opencode again; its session is resumed with pi's turn handed over.
  rc=0
  m1_cli 150 prompt "$id" --provider opencode --model "$M1_MODEL" --resume "$conv" --json "M2SWITCH-THREE third turn, back on opencode." || rc=$?
  [ "$rc" = 0 ] || e2e_fail "prompt 3 (opencode) did not finish: exit $rc"
  p3=$(m1_queued promptId)
  n=$(m1_in bash "$M1_GUEST/m1g.sh" reqx "$rec2" +M2SWITCH-THREE "+$M2SW_HEADER" "+User: M2SWITCH-TWO" +M2SWITCH-ONE "-User: M2SWITCH-ONE")
  m1_fact m2-switch "opencode_resumed_requests_with_pi_turn_only=$n"
  [ "${n:-0}" -ge 1 ] ||
    m1_bad m2-switch "no request of opencode's third turn holds prompt 1 (its resumed session) and pi's turn as handoff text without prompt 1 as handoff text"
  n=$(m1_in bash "$M1_GUEST/m1g.sh" reqx "$rec2" +M2SWITCH-THREE "+User: M2SWITCH-ONE")
  m1_fact m2-switch "opencode_requests_with_prompt1_handed_again=$n"
  [ "${n:-0}" = 0 ] || m1_bad m2-switch "opencode's third turn got prompt 1 again as handoff text ($n request(s))"
  for st in "$p1" "$p2" "$p3"; do
    m1_run_is "$id" "$st" finished || m1_bad m2-switch "prompt $st is '$(m1_run_status "$id" "$st")', not finished"
  done

  # No event holds the handoff (it is the harness's input, not the user's prompt).
  m1_all_events "$id" "conversation=$conv"
  m1_jq m2-switch "no event holds the handoff header" "$work/secrets/m1-events.body" \
    '[.events[] | tostring | select(contains($h))] | length == 0' --arg h "$M2SW_HEADER"

  # The agent server's own record.
  dir=".bbraft/agents/conversations/$conv"
  m1_in bash -c 'cat "$HOME/$1/meta.json"' _ "$dir" >"$meta" || m1_bad m2-switch "meta.json of the conversation not read"
  m1_in bash -c 'cat "$HOME/$1/runs.jsonl"' _ "$dir" >"$runs" || m1_bad m2-switch "runs.jsonl of the conversation not read"
  cp "$meta" "$M1_OUT/fixtures/m2-switch__meta.json" 2>/dev/null || true
  m1_fact m2-switch "handoffs=$(jq -c '[.handoffs[]? | {runId, fromHarness, toHarness, turns, cutTurns, resumed}]' "$meta" 2>/dev/null | head -c 600)"
  m1_jq m2-switch "meta.json has two handoffs: opencode->pi (p2, 1 turn) and pi->opencode (p3, resumed, 1 turn)" "$meta" \
    '(.handoffs | length) == 2
     and .handoffs[0].runId == $p2 and .handoffs[0].fromHarness == "opencode" and .handoffs[0].toHarness == "pi"
       and .handoffs[0].turns == 1 and .handoffs[0].cutTurns == 0 and (.handoffs[0].resumed // false) == false
     and .handoffs[1].runId == $p3 and .handoffs[1].fromHarness == "pi" and .handoffs[1].toHarness == "opencode"
       and .handoffs[1].turns == 1 and .handoffs[1].cutTurns == 0 and .handoffs[1].resumed == true' \
    --arg p2 "$p2" --arg p3 "$p3"
  m1_jq m2-switch "meta.json: each harness's session saw its last run (opencode p3, pi p2)" "$meta" \
    '.seen.opencode.turn == $p3 and .seen.pi.turn == $p2 and .seen.opencode.session == .sessions.opencode and .seen.pi.session == .sessions.pi' \
    --arg p2 "$p2" --arg p3 "$p3"
  m1_fact m2-switch "runs=$(jq -s -c '[.[] | select(.harness) | .harness]' "$runs" 2>/dev/null)"
  m1_jq m2-switch "runs.jsonl lists the 3 runs in order with their harnesses" "$runs" \
    '[.[] | select(.harness) | [.run, .harness]] == [[$p1, "opencode"], [$p2, "pi"], [$p3, "opencode"]]' \
    -s --arg p1 "$p1" --arg p2 "$p2" --arg p3 "$p3"
  M1_TARGET=""
  e2e2_delete "$id"
  m1_end
}

# ---------------------------------------------------------------------------
# m2-catalog: the model catalog, the speed rules, the account's agent settings and the activity, on the real server.
# ---------------------------------------------------------------------------
# m2c_http NAME METHOD PATH [BODYFILE] prints the status; the answer stays in $work/secrets/NAME.body. Unlike m1_api
# (which talks to the API directly) it goes through the recording proxy (BBRAFT_API_URL), so every /api/v1 call of this
# stage is a record that internal/compat validates against api/bbraft-v1.yaml at the end of the run. PATH is complete.
m2c_http() {
  local name=$1 method=$2 path=$3 body=${4:-}
  local -a cfg=("request = \"$method\"" 'max-time = 60')
  if [ -n "$body" ]; then
    cfg+=('header = "Content-Type: application/json"' "data-binary = \"@$body\"")
  fi
  e2e3_curl "$name" "$BBRAFT_API_URL$path" "header = \"Authorization: Bearer $api_key\"" "${cfg[@]}"
}

# m2c_ended ID PROMPT_ID: the run is over (a direct read: only the last read of the stage goes through the proxy).
m2c_ended() {
  case $(m1_run_status "$1" "$2") in finished | failed | interrupted | cancelled) return 0 ;; *) return 1 ;; esac
}

# m2c_refused STAGE-LABEL NAME BODYFILE WANT_CODE: POST /prompt answers 400 with that code; the body stays in NAME.body.
m2c_refused() {
  local label=$1 name=$2 body=$3 want=$4 code
  code=$(m2c_http "$name" POST "/api/v1/sandboxes/$M2C_ID/prompt" "$body")
  if [ "$code" != 400 ]; then
    m1_bad m2-catalog "$label: HTTP $code, want 400 $want"
    return 0
  fi
  m1_jq m2-catalog "$label: 400 $want" "$work/secrets/$name.body" \
    '.ok == false and .status == 400 and .code == $c and (.message | type == "string" and length > 0)' --arg c "$want"
  m1_fact m2-catalog "refusal_${name#m2c-}_code=$(jq -r '.code // "none"' "$work/secrets/$name.body" 2>/dev/null | head -c 60)"
}

M2C_ID=""

stage_m1_m2_catalog() {
  e2e_stage "m2-catalog"
  m1_begin
  local id i rc code pid s0 s1 n d=$work/secrets
  local orig=$d/m2c-orig.req put=$d/m2c-put.req
  id=$(e2e5_new m2cat "$M1_TYPE" "$(jq -cn --arg d "$M1_DENY" '{ttlSeconds: 7200, env: {BBRAFT_AGENTS_DENY: $d}}')")
  [[ $id == bx_* ]] || e2e_fail "no sandbox id"
  M2C_ID=$id
  echo "sandbox $id for the catalog stage, created with BBRAFT_AGENTS_DENY=$M1_DENY"
  BBRAFT_API_KEY=$api_key "$B" push "$id" "$M1_OUT/kit" --to "$M1_GUEST" >"$work/logs/m2cat-push.out" 2>&1 ||
    e2e_fail "push the kit: $(tail -c 300 "$work/logs/m2cat-push.out" | e2e_redact)"
  M1_TARGET=$id
  m1_x 60 chmod +x "$M1_GUEST/llmmock" "$M1_GUEST/m1g.sh" "$M1_GUEST/m0drive.py" "$M1_GUEST/m1sleep.py" || e2e_fail "chmod in the sandbox"
  m1_g 240 prepare
  m1_g 60 prepare-pi
  [ "$M1_FAILS" = 0 ] || e2e_fail "the set-up inside the sandbox failed: see the M1FAIL lines above"
  for ((i = 0; i < 120; i++)); do
    [ "$(e2e2_sql "SELECT count(*) FROM public.agent_runners WHERE sandbox_id=:'id'" -v id="$id")" = 1 ] && break
    sleep 1
  done
  [ "$(e2e2_sql "SELECT count(*) FROM public.agent_runners WHERE sandbox_id=:'id'" -v id="$id")" = 1 ] ||
    e2e_fail "the agent server of $id did not say hello within 120s"
  # The records of this stage are the ones after this mark: the proxy numbers every /api/v1 call it records, and the
  # compat validation of the end of the run reads all of them (the barrier waits for the proxy to have written them).
  e2e_barrier || e2e_fail "capture barrier before the stage"
  s0=$E2E_BARRIER_SEQ

  # 1. The catalog.
  code=$(m2c_http m2c-models GET /api/v1/provider-models)
  if [ "$code" != 200 ]; then
    m1_bad m2-catalog "GET /provider-models: HTTP $code"
  else
    m1_jq m2-catalog "provider-models: 200 provider.models, codex lists gpt-6.1-sol with fastMode true" "$d/m2c-models.body" \
      '.ok == true and .type == "provider.models" and ([.providers[] | select(.provider == "codex") | .models[] | select(.id == "gpt-6.1-sol" and .fastMode == true)] | length) == 1'
    m1_fact m2-catalog "providers=$(jq -r '[.providers[].provider] | join(",")' "$d/m2c-models.body" 2>/dev/null | head -c 200)"
  fi

  # 2. The account's agent settings: read, change, read, put back what was there.
  code=$(m2c_http m2c-set0 GET /api/bbraft/agent-settings)
  if [ "$code" != 200 ] || ! jq -e '.ok == true and .type == "agent.settings"' "$d/m2c-set0.body" >/dev/null 2>&1; then
    m1_bad m2-catalog "GET agent-settings: HTTP $code (want 200 agent.settings)"
  else
    jq -cS '{defaultProvider, defaultModel, fast}' "$d/m2c-set0.body" >"$orig"
    jq -cn --arg m "$M1_MODEL" '{defaultProvider: "pi", defaultModel: $m, fast: {"gpt-6.1-sol": true}}' >"$put"
    code=$(m2c_http m2c-set1 PUT /api/bbraft/agent-settings "$put")
    [ "$code" = 200 ] || m1_bad m2-catalog "PUT agent-settings: HTTP $code"
    code=$(m2c_http m2c-set2 GET /api/bbraft/agent-settings)
    [ "$code" = 200 ] || m1_bad m2-catalog "GET agent-settings after the PUT: HTTP $code"
    m1_jq m2-catalog "agent-settings: the GET after the PUT holds defaultProvider pi, the model, and fast for gpt-6.1-sol" "$d/m2c-set2.body" \
      '.type == "agent.settings" and .defaultProvider == "pi" and .defaultModel == $m and .fast["gpt-6.1-sol"] == true' --arg m "$M1_MODEL"
    code=$(m2c_http m2c-set3 PUT /api/bbraft/agent-settings "$orig")
    [ "$code" = 200 ] || m1_bad m2-catalog "PUT agent-settings (put back): HTTP $code"
    code=$(m2c_http m2c-set4 GET /api/bbraft/agent-settings)
    [ "$code" = 200 ] || m1_bad m2-catalog "GET agent-settings after putting back: HTTP $code"
    if [ "$(jq -cS '{defaultProvider, defaultModel, fast}' "$d/m2c-set4.body" 2>/dev/null)" = "$(cat "$orig")" ]; then
      m1_fact m2-catalog "check[agent-settings: what was there is back]=ok"
    else
      m1_bad m2-catalog "agent-settings: the settings after putting back differ from the ones read first"
    fi
    m1_fact m2-catalog "settings_before_default_provider_set=$(jq -r '.defaultProvider != null' "$orig") default_model_set=$(jq -r '.defaultModel != null' "$orig") fast_models=$(jq -r '.fast | length' "$orig")"
  fi

  # 3. Refusals: none of them reaches the sandbox (a refused prompt makes no run).
  jq -cn --arg m "$M1_MODEL" '{provider: "pi", model: $m, fast: true, new: true, prompt: "M2CATALOG fast on a model without the tier."}' >"$d/m2c-b1.req"
  m2c_refused "fast on a model without the tier" m2c-r1 "$d/m2c-b1.req" fast_mode_not_supported
  m1_jq m2-catalog "the tier refusal says the model does not have fast mode" "$d/m2c-r1.body" '.message | test("does not have fast mode")'
  jq -cn '{provider: "pi", fast: true, new: true, prompt: "M2CATALOG fast with no model and no default."}' >"$d/m2c-b2.req"
  m2c_refused "fast with no model and no default" m2c-r2 "$d/m2c-b2.req" fast_mode_not_supported
  m1_jq m2-catalog "the no-model refusal names the fix: name a model, the account default (PUT agent-settings), the catalog's defaultModel" "$d/m2c-r2.body" \
    '.message | test("name a model") and test("agent-settings") and test("defaultModel")'
  jq -cn --arg m "$M1_MODEL" '{provider: "pi", model: $m, speed: "ultrafast", fast: false, new: true, prompt: "M2CATALOG speed and fast disagree."}' >"$d/m2c-b3.req"
  m2c_refused "speed ultrafast with fast false" m2c-r3 "$d/m2c-b3.req" invalid_speed
  n=$(e2e2_sql "SELECT count(*) FROM public.prompt_runs WHERE sandbox_id=:'id'" -v id="$id")
  m1_fact m2-catalog "prompt_runs_after_the_refusals=$n"
  [ "$n" = 0 ] || m1_bad m2-catalog "a refused prompt left $n prompt run(s) in the sandbox"

  # 4. A prompt that runs, with speed standard (pi against the mock; the agent server installs pi on the first prompt).
  jq -cn --arg m "$M1_MODEL" '{provider: "pi", model: $m, speed: "standard", new: true, prompt: "M2CATALOG say hello, standard speed."}' >"$d/m2c-b4.req"
  code=$(m2c_http m2c-run0 POST "/api/v1/sandboxes/$id/prompt" "$d/m2c-b4.req")
  [ "$code" = 202 ] || e2e_fail "the prompt with speed standard: HTTP $code, want 202: $(jq -r '.code // empty' "$d/m2c-run0.body" 2>/dev/null | head -c 60)"
  m1_jq m2-catalog "the 202 carries speed standard (fast false, in the run too)" "$d/m2c-run0.body" \
    '.speed == "standard" and .fast == false and .promptRun.speed == "standard" and .promptRun.fast == false'
  pid=$(jq -r '.promptId // empty' "$d/m2c-run0.body")
  [[ $pid =~ ^[A-Za-z0-9_-]{1,64}$ ]] || e2e_fail "the 202 has no promptId"
  m1_fact m2-catalog "prompt=$pid"
  m1_poll 750 "the prompt run $pid ends (pi is installed first, up to 600s)" m2c_ended "$id" "$pid"
  code=$(m2c_http m2c-run1 GET "/api/v1/sandboxes/$id/prompts/$pid")
  [ "$code" = 200 ] || m1_bad m2-catalog "GET /prompts/$pid: HTTP $code"
  m1_jq m2-catalog "GET /prompts/{id}: finished, speed standard, fast false" "$d/m2c-run1.body" \
    '.promptRun.status == "finished" and .promptRun.done == true and .promptRun.speed == "standard" and .promptRun.fast == false'

  # 5. The activity of the account.
  code=$(m2c_http m2c-act GET /api/v1/agents/activity)
  if [ "$code" != 200 ]; then
    m1_bad m2-catalog "GET /agents/activity: HTTP $code"
  else
    m1_jq m2-catalog "agents/activity: 200 agent.activity, pi listed with prompts >= 1" "$d/m2c-act.body" \
      '.ok == true and .type == "agent.activity" and ([.harnesses[] | select(.harness == "pi" and .prompts >= 1)] | length) == 1'
    # Claude Code is never prompted here: whether it is listed is only a fact.
    m1_fact m2-catalog "activity_harnesses=$(jq -c '[.harnesses[] | {harness, prompts, sandboxes, working}]' "$d/m2c-act.body" 2>/dev/null | head -c 400)"
    m1_fact m2-catalog "activity_claude_code_listed=$(jq -r '[.harnesses[] | select(.harness == "claude-code")] | length' "$d/m2c-act.body" 2>/dev/null)"
  fi

  # 6. The CLI.
  rc=0
  m1_cli 60 models || rc=$?
  [ "$rc" = 0 ] || m1_bad m2-catalog "bbraft models exited $rc"
  grep -q codex "$M1_CALL" || m1_bad m2-catalog "bbraft models does not list codex"
  rc=0
  m1_cli 60 agents settings get || rc=$?
  [ "$rc" = 0 ] || m1_bad m2-catalog "bbraft agents settings get exited $rc"

  # The records of this stage, for the compat validation at the end of the run (it reads every record of the capture).
  e2e_barrier || e2e_fail "capture barrier after the stage"
  s1=$E2E_BARRIER_SEQ
  n=$(jq -s --argjson a "$s0" --argjson b "$s1" \
    'map(select(.seq > $a and .seq <= $b and (.path | startswith("/api/v1")))) | length' "$work/capture/index.ndjson" 2>/dev/null || echo 0)
  m1_fact m2-catalog "records_for_the_compat_validation=$n (seq $s0..$s1)"
  for i in "models:/provider-models$:2" "activity:/agents/activity$:1" "prompt:/prompt$:4" "prompt_run:/prompts/[^/]+$:1"; do
    local label=${i%%:*} want=${i##*:} frag
    frag=${i#*:}
    frag=${frag%:*}
    n=$(jq -s --argjson a "$s0" --argjson b "$s1" --arg f "$frag" \
      'map(select(.seq > $a and .seq <= $b and (.path | split("?")[0] | test($f)))) | length' "$work/capture/index.ndjson" 2>/dev/null || echo 0)
    m1_fact m2-catalog "records_$label=$n"
    [ "${n:-0}" -ge "$want" ] || m1_bad m2-catalog "the proxy recorded $n call(s) of '$frag' in the stage, want at least $want: the validation would not cover them"
  done
  n=$(jq -s --argjson a "$s0" --argjson b "$s1" \
    'map(select(.seq > $a and .seq <= $b and (.path | startswith("/api/bbraft")))) | length' "$work/capture/index.ndjson" 2>/dev/null || echo 0)
  m1_fact m2-catalog "bbraft_ext_records=$n"
  [ "${n:-0}" -ge 3 ] || m1_bad m2-catalog "the proxy recorded $n /api/bbraft call(s) in the stage, want at least 3 (agent-settings: get, put, get): E2E_RECORD_EXT=0 is set or the proxy is not in the path"
  M1_TARGET=""
  M2C_ID=""
  e2e2_delete "$id"
  m1_end
}

# ---------------------------------------------------------------------------
# m3-recipe: an agent on your repository, with the AI key of a credential profile (docs/recipes/agent-on-your-repo.md).
# ---------------------------------------------------------------------------
M3R_MODEL=openai/mock-model # pi's built-in openai provider, with the model the recipe declares
M3R_SPY=127.0.0.1:18081     # the key spy: records the sha256 of each request's key, forwards to the mock
M3R_MOCK=127.0.0.1:18082    # the recipe's own mock, with the recipe's script
M3R_KIT=/home/user/m3kit

# m3r_emit_kit DIR: the spy, the mock's script and the set-up that runs inside the sandbox.
m3r_emit_kit() {
  mkdir -p "$1"
  cat >"$1/m3spy.py" <<'M3KIT_SPY'
#!/usr/bin/env python3
"""m3spy.py LISTEN UPSTREAM LOG: a forwarding proxy that writes, for every request, one line
"SHA256 METHOD PATH SOURCE LENGTH" to LOG, SHA256 being the hash of the request's key, SOURCE the header it came in
(bearer for Authorization: Bearer, x-api-key, or none) and LENGTH its length ("none" and 0 without one). The key itself
is never written anywhere. The answer is streamed back as it comes."""
import hashlib
import http.client
import http.server
import socketserver
import sys
import threading

LISTEN, UPSTREAM, LOG = sys.argv[1:4]
LOCK = threading.Lock()
HOP = {"connection", "content-length", "transfer-encoding", "keep-alive", "host"}


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def forward(self):
        n = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(n) if n else None
        auth = self.headers.get("Authorization", "")
        if auth[:7].lower() == "bearer ":
            key, source = auth[7:], "bearer"
        else:
            key, source = self.headers.get("x-api-key", ""), "x-api-key"
        if not key:
            source = "none"
        digest = hashlib.sha256(key.encode()).hexdigest() if key else "none"
        with LOCK, open(LOG, "a") as f:
            f.write("%s %s %s %s %d\n" % (digest, self.command, self.path.split("?")[0], source, len(key)))
        host, port = UPSTREAM.rsplit(":", 1)
        up = http.client.HTTPConnection(host, int(port), timeout=600)
        headers = {k: v for k, v in self.headers.items() if k.lower() not in HOP}
        up.request(self.command, self.path, body=body, headers=headers)
        r = up.getresponse()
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
        self.close_connection = True
        up.close()

    do_GET = do_POST = forward

    def log_message(self, *args):
        pass


class Server(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True


host, port = LISTEN.rsplit(":", 1)
Server((host, int(port)), Handler).serve_forever()
M3KIT_SPY
  # The edit is a shell tool call; the second prompt only answers.
  jq -n '{scripts: [
    {match: "M3RECIPE-EDIT", steps: [
      {tool: "shell", command: "printf \"edited by the agent M3RECIPE\\n\" >>/home/user/good/README"},
      {text: "I added a line to README."}]},
    {match: "M3RECIPE-AGAIN", steps: [{text: "Hello again."}]},
    {steps: [{text: "ok"}]}]}' >"$1/m3.json"
  cat >"$1/m3setup.sh" <<'M3KIT_SETUP'
#!/bin/bash
# m3setup.sh M1KIT SPY MOCK: the recipe's mock and spy as units, and pi's declaration of the mock's model.
set -u
kit=$(cd "$(dirname "$0")" && pwd)
m1kit=$1 spy=$2 mock=$3
unit() { # NAME EXECSTART
  sudo tee "/etc/systemd/system/$1.service" >/dev/null <<EOF
[Unit]
Description=e2e-p6 m3-recipe $1
After=network.target

[Service]
User=$(id -un)
ExecStart=$2
Restart=always
RestartSec=1

[Install]
WantedBy=multi-user.target
EOF
}
unit m3mock "$m1kit/llmmock -addr $mock -script $kit/m3.json -record $kit/m3.rec -record-bodies"
unit m3spy "/usr/bin/python3 $kit/m3spy.py $spy $mock $kit/m3spy.log"
sudo systemctl daemon-reload || { echo "M1FAIL m3-recipe daemon-reload failed"; exit 1; }
sudo systemctl enable --now m3mock.service m3spy.service >/dev/null 2>&1 || { echo "M1FAIL m3-recipe the units do not start"; exit 1; }
code=000
for _ in $(seq 1 100); do
  code=$(curl -s -o /dev/null --max-time 2 -w '%{http_code}' -H "Authorization: Bearer m3-probe-not-a-key" "http://$spy/openai/v1/models") || code=000
  [ "$code" = 200 ] && break
  sleep 0.2
done
echo "M1 m3-recipe spy_models_status=$code"
[ "$code" = 200 ] || { echo "M1FAIL m3-recipe the spy answers $code, not 200"; exit 1; }
# pi's openai provider gets the mock's model; the agent server's config merge adds its baseUrl (OPENAI_BASE_URL) and
# its apiKey ("$OPENAI_API_KEY", which pi reads from its environment) to the same entry, member by member.
mkdir -p "$HOME/.pi/agent"
python3 - "$HOME/.pi/agent/models.json" <<'EOF'
import json, os, sys
p = sys.argv[1]
doc = {}
if os.path.exists(p):
    with open(p) as f:
        doc = json.load(f)
prov = doc.setdefault("providers", {}).setdefault("openai", {})
prov["api"] = "openai-completions"
prov["models"] = [{"id": "mock-model", "name": "mock-model", "input": ["text"], "contextWindow": 128000, "maxTokens": 8192}]
with open(p + ".tmp", "w") as f:
    json.dump(doc, f, indent=2)
os.replace(p + ".tmp", p)
EOF
echo "M1 m3-recipe pi_models_json=written"
echo "M3 ok"
M3KIT_SETUP
}

# m3r_files_holding VALUE [-r] PATH...: sets M3R_HELD to how many files hold VALUE (a fixed string; -r searches
# folders). It runs in the stage's shell, not in $(...), so that its e2e_fail ends the stage. grep's
# "nothing found" (exit 1) is the expected answer, not a failure (under pipefail a bare grep | wc -l would end the
# stage without a word); a path that cannot be read (exit 2) ends the stage, saying which grep failed.
m3r_files_holding() {
  local value=$1 rc=0 out
  local -a opt=(-lF)
  shift
  if [ "${1:-}" = -r ]; then
    opt+=(-r)
    shift
  fi
  out=$(grep "${opt[@]}" -e "$value" -- "$@" 2>"$work/secrets/m3r-grep.err") || rc=$?
  [ "$rc" -le 1 ] || e2e_fail "the scan for a dummy key failed (grep exit $rc over $*): $(head -c 300 "$work/secrets/m3r-grep.err" | e2e_redact)"
  M3R_HELD=$(printf '%s' "$out" | grep -c . || true)
}

# m3r_sha VALUE: its sha256 in hex (the spy's log holds these, never a key).
m3r_sha() { printf '%s' "$1" | sha256sum | cut -d' ' -f1; }
# m3r_spy_count SINCE SHA: how many requests after the first SINCE lines of the spy's log carried the key of SHA.
m3r_spy_count() { m1_in bash -c 'tail -n +$(($1 + 1)) "$2" 2>/dev/null | grep -c "^$3 " || true' _ "$1" "$M3R_KIT/m3spy.log" "$2"; }
m3r_spy_lines() { m1_in bash -c 'wc -l <"$1" 2>/dev/null || echo 0' _ "$M3R_KIT/m3spy.log" | tr -d ' \n'; }
# m3r_marks: "SPY M3 M1", the lines so far of the spy's log, of the recipe mock's record and of the m1 mock's record.
m3r_marks() {
  m1_in bash -c 'for f in "$@"; do if [ -f "$f" ]; then wc -l <"$f"; else echo 0; fi; done' _ \
    "$M3R_KIT/m3spy.log" "$M3R_KIT/m3.rec" /home/user/m1out/requests.jsonl | tr '\n' ' ' | sed 's/ *$//'
}
# m3r_traffic NAME "SPY M3 M1": facts on the requests after those marks: through the spy (18081) by the key they
# carried (first, second, the literal name OPENAI_API_KEY, the set-up's probe, none, other), the header and length of
# the key, the paths; and how many the recipe's mock (18082) and the m1 mock (18080) recorded, with the prompt's marker.
m3r_traffic() {
  local spy m3 m1
  read -r spy m3 m1 <<<"$2"
  m1_fact m3-recipe "${1}_via_spy_18081=$(m1_in bash -c 'tail -n +$(($1 + 1)) "$2" 2>/dev/null | awk -v a="$3" -v b="$4" -v n="$5" -v p="$6" '"'"'
    { c = "other"; if ($1 == a) c = "first"; else if ($1 == b) c = "second"; else if ($1 == n) c = "key_name"; else if ($1 == p) c = "probe"; else if ($1 == "none") c = "none"
      k[c]++; t++; s[$4 ":" $5]++; q[$2 " " $3]++ }
    END { printf "total=%d", t; for (c in k) printf " %s=%d", c, k[c]; printf " key_header_length="; for (x in s) printf "%s,", x; printf " paths="; for (x in q) printf "%s:%d,", x, q[x] }'"'"'' \
    _ "$spy" "$M3R_KIT/m3spy.log" "$sha1" "$sha2" "$(m3r_sha OPENAI_API_KEY)" "$(m3r_sha m3-probe-not-a-key)" | head -c 600)"
  m1_fact m3-recipe "${1}_recipe_mock_18082=$(m1_in bash -c 'if [ -f "$2" ]; then tail -n +$(($1 + 1)) "$2" | jq -s -c "{requests: length, ok: [.[] | select(.status == 200)] | length, with_marker: [.[] | select((.body // \"\") | contains(\"M3RECIPE\"))] | length}"; else echo no-record; fi' _ "$m3" "$M3R_KIT/m3.rec" | head -c 300)"
  m1_fact m3-recipe "${1}_m1_mock_18080=$(m1_in bash -c 'if [ -f "$2" ]; then tail -n +$(($1 + 1)) "$2" | jq -s -c "{requests: length, with_marker: [.[] | select((.body // \"\") | contains(\"M3RECIPE\"))] | length}"; else echo no-record; fi' _ "$m1" /home/user/m1out/requests.jsonl | head -c 300)"
}
# m3r_key_sha: the sha256 of OPENAI_API_KEY as a command in the sandbox sees it ("unset" when it is not set).
m3r_key_sha() { m1_in bash -c 'if [ -n "${OPENAI_API_KEY:-}" ]; then printf %s "$OPENAI_API_KEY" | sha256sum | cut -d" " -f1; else echo unset; fi' | tr -d '\n'; }
m3r_key_is() { [ "$( (m3r_key_sha) 2>/dev/null)" = "$1" ]; }
# m3r_call_stdout: the standard output of the last m1_x, read out of its stream (M1_CALL holds one JSON frame a line;
# the data of the stdout frames joined, so a line split over two frames is whole again).
m3r_call_stdout() { jq -Rj 'fromjson? | select(type == "object" and .type == "stdout") | .data // empty' "$M1_CALL"; }

# m3r_prompt NAME BODYFILE: POST /prompt through the proxy; prints the prompt id; the stage ends unless it is 202.
m3r_prompt() {
  local code pid
  code=$(m2c_http "$1" POST "/api/v1/sandboxes/$M2C_ID/prompt" "$2")
  [ "$code" = 202 ] || e2e_fail "prompt $1: HTTP $code, want 202: $(jq -r '.code // empty' "$work/secrets/$1.body" 2>/dev/null | head -c 60)"
  pid=$(jq -r '.promptId // empty' "$work/secrets/$1.body")
  [[ $pid =~ ^[A-Za-z0-9_-]{1,64}$ ]] || e2e_fail "prompt $1: the 202 has no promptId"
  printf '%s\n' "$pid"
}

# m3r_finished NAME PROMPT_ID SECONDS: waits for the run to end, then reads it through the proxy: it must be finished.
m3r_finished() {
  local secs code
  secs=$(m1_cap "$3") || e2e_fail "out of time before $1"
  m1_poll "$secs" "the run of $1 to end" m2c_ended "$M2C_ID" "$2"
  code=$(m2c_http "$1-run" GET "/api/v1/sandboxes/$M2C_ID/prompts/$2")
  [ "$code" = 200 ] || e2e_fail "GET /prompts/$2: HTTP $code"
  m1_jq m3-recipe "$1 finished" "$work/secrets/$1-run.body" '.promptRun.status == "finished"'
  m1_fact m3-recipe "${1}_status=$(jq -r '.promptRun.status // "none"' "$work/secrets/$1-run.body") error=$(jq -r '.promptRun.error // ""' "$work/secrets/$1-run.body" | head -c 200 | e2e_redact | tr '\n' ' ')"
}

stage_m3_recipe() {
  e2e_stage "m3-recipe"
  trap 'e2e4_git_down' EXIT
  m1_begin
  local id i code pid1 pid2 pid3 conv3 secs aid env_id prof_id good s0 s1 n n2 mark marks sha1 sha2 got t0 d=$work/secrets
  local k1 k2 kit=$M1_OUT/m3kit
  # Two dummy keys of the profile: the scan of the run's logs and output must find neither.
  k1=sk-m3recipe-one-$(e2e3_hex 16)
  k2=sk-m3recipe-two-$(e2e3_hex 16)
  e2e3_secret "$k1"
  e2e3_secret "$k2"
  sha1=$(m3r_sha "$k1")
  sha2=$(m3r_sha "$k2")

  # The repository: the git server of e2e-p4 and the saved snapshot whose system trusts its CA.
  e2e4_git_repos >/dev/null
  e2e4_git_up
  e2e4_git_source
  env_id=$(e2e4_git_env m3-recipe)
  good=$(cat "$work/p4/repo-good.id")
  e2e_barrier || e2e_fail "capture barrier before the stage"
  s0=$E2E_BARRIER_SEQ

  # The credential profile, with the first key.
  printf '{"name":"m3-recipe"}' >"$d/m3r-prof.req"
  code=$(m2c_http m3r-prof POST /api/v1/credential-profiles "$d/m3r-prof.req")
  [ "$code" = 201 ] || e2e_fail "POST /credential-profiles: HTTP $code, want 201"
  prof_id=$(jq -r '.profile.id // empty' "$d/m3r-prof.body")
  [ -n "$prof_id" ] || e2e_fail "the new profile has no id"
  (umask 077; jq -cn --arg v "$k1" '{value: $v}' >"$d/m3r-key1.req")
  code=$(m2c_http m3r-key1 PUT /api/v1/credential-profiles/m3-recipe/keys/openai-api-key "$d/m3r-key1.req")
  rm -f "$d/m3r-key1.req"
  [ "$code" = 200 ] || e2e_fail "PUT .../keys/openai-api-key: HTTP $code"
  m1_jq m3-recipe "the profile has openai-api-key connected, one active account" "$d/m3r-key1.body" \
    '(.profile.connected | index("openai-api-key")) != null and ([.profile.accounts["openai-api-key"][] | select(.active)] | length) == 1'

  # The environment: acme/good, the profile, its own base URL for the OpenAI family, the claude deny.
  jq -n --arg g "$good" --arg p "$prof_id" --arg d "$M1_DENY" --arg u "http://$M3R_SPY/openai/v1" '{
    safeForThirdParties: false, passGithub: true, passSecrets: true, passAgentsCredentials: true, credentialProfileId: $p,
    envContents: ("OPENAI_BASE_URL=" + $u + "\nBBRAFT_AGENTS_DENY=" + $d + "\n"),
    repositories: [{repositoryId: $g, baseBranch: "main"}]}' >"$d/m3r-env.req"
  code=$(m2c_http m3r-env PUT "/api/v1/environments/$env_id" "$d/m3r-env.req")
  [ "$code" = 200 ] || e2e_fail "PUT /environments/$env_id: HTTP $code: $(jq -r '.code // empty' "$d/m3r-env.body" 2>/dev/null)"
  m1_jq m3-recipe "the environment names the profile and passes AI credentials" "$d/m3r-env.body" \
    '[.. | objects | select(has("credentialProfileId"))][0] | .credentialProfileId == $p and .passAgentsCredentials == true' --arg p "$prof_id"
  # The AI proxy does not exist yet.
  printf '{"proxyAiCredentials":true}' >"$d/m3r-proxy.req"
  code=$(m2c_http m3r-proxy PUT "/api/v1/environments/$env_id" "$d/m3r-proxy.req")
  [ "$code" = 400 ] || m1_bad m3-recipe "proxyAiCredentials true: HTTP $code, want 400 ai_proxy_off"
  m1_jq m3-recipe "proxyAiCredentials true is 400 ai_proxy_off" "$d/m3r-proxy.body" '.code == "ai_proxy_off"'

  # The sandbox, from the snapshot that trusts the git CA, in that environment.
  id=$(e2e5_new m3r "$M1_TYPE" "$(jq -cn --arg f "$E2E4_GIT_SAVED" --arg d "$M1_DENY" \
    '{from: $f, ttlSeconds: 7200, environment: "m3-recipe", env: {BBRAFT_AGENTS_DENY: $d}}')")
  [[ $id == bx_* ]] || e2e_fail "no sandbox id"
  M2C_ID=$id
  M1_TARGET=$id
  echo "sandbox $id in the environment m3-recipe (profile m3-recipe), created with BBRAFT_AGENTS_DENY=$M1_DENY"
  m1_poll 180 "acme/good cloned into /home/user/good" e2e4_in_ok "$api_key" "$id" test -d /home/user/good/.git
  got=$(m3r_key_sha)
  m1_fact m3-recipe "key_in_the_sandbox=$([ "$got" = "$sha1" ] && echo first || echo "$got" | head -c 12)"
  [ "$got" = "$sha1" ] || m1_bad m3-recipe "a command in the sandbox does not see the profile's key as OPENAI_API_KEY"

  # The kits: the claude stub and the run's mock unit (m1g.sh prepare), then the recipe's spy and mock.
  m3r_emit_kit "$kit"
  BBRAFT_API_KEY=$api_key "$B" push "$id" "$M1_OUT/kit" --to "$M1_GUEST" >"$work/logs/m3r-push.out" 2>&1 ||
    e2e_fail "push the kit: $(tail -c 300 "$work/logs/m3r-push.out" | e2e_redact)"
  BBRAFT_API_KEY=$api_key "$B" push "$id" "$kit" --to "$M3R_KIT" >>"$work/logs/m3r-push.out" 2>&1 ||
    e2e_fail "push the recipe kit: $(tail -c 300 "$work/logs/m3r-push.out" | e2e_redact)"
  m1_x 60 chmod +x "$M1_GUEST/llmmock" "$M1_GUEST/m1g.sh" "$M1_GUEST/m0drive.py" "$M1_GUEST/m1sleep.py" "$M3R_KIT/m3spy.py" "$M3R_KIT/m3setup.sh" ||
    e2e_fail "chmod in the sandbox"
  m1_g 240 prepare
  m1_x 120 bash "$M3R_KIT/m3setup.sh" "$M1_GUEST" "$M3R_SPY" "$M3R_MOCK" || m1_bad m3-recipe "m3setup.sh exited non-zero"
  m3r_call_stdout >"$M1_OUT/state/m3setup.out"
  M1_FAILS=$((M1_FAILS + $(grep -c '^M1FAIL ' "$M1_OUT/state/m3setup.out" || true)))
  grep -q '^M3 ok' "$M1_OUT/state/m3setup.out" || m1_bad m3-recipe "the recipe's mock and spy are not up"
  [ "$M1_FAILS" = 0 ] || e2e_fail "the set-up inside the sandbox failed: see the M1FAIL lines above"
  for ((i = 0; i < 120; i++)); do
    [ "$(e2e2_sql "SELECT count(*) FROM public.agent_runners WHERE sandbox_id=:'id'" -v id="$id")" = 1 ] && break
    sleep 1
  done
  [ "$(e2e2_sql "SELECT count(*) FROM public.agent_runners WHERE sandbox_id=:'id'" -v id="$id")" = 1 ] ||
    e2e_fail "the agent server of $id did not say hello within 120s"
  # The hello is sent before pi is installed (the agent server installs it at the first prompt): installed false is right.
  m1_fact m3-recipe "hello_pi=$(e2e2_sql "SELECT harnesses::text FROM public.agent_runners WHERE sandbox_id=:'id'" -v id="$id" | jq -c '.[] | select(.provider == "pi")' 2>/dev/null | head -c 200)"

  # 1. pi changes the repository with the profile's key (the agent server installs pi first).
  mark=$(m3r_spy_lines)
  marks=$(m3r_marks)
  jq -cn --arg m "$M3R_MODEL" '{provider: "pi", model: $m, new: true, prompt: "M3RECIPE-EDIT add a line to the README of acme/good."}' >"$d/m3r-p1.req"
  pid1=$(m3r_prompt m3r-p1 "$d/m3r-p1.req")
  m1_fact m3-recipe "prompt1=$pid1"
  m3r_finished m3r-p1 "$pid1" 750
  got=$(m1_in bash -c 'grep -c "^edited by the agent M3RECIPE$" /home/user/good/README || true')
  m1_fact m3-recipe "readme_lines_added=$got"
  [ "$got" = 1 ] || m1_bad m3-recipe "README of acme/good has $got line(s) of the agent's edit, want 1"
  got=$(m1_in git -C /home/user/good status --porcelain)
  m1_fact m3-recipe "git_status=$(printf '%s' "$got" | tr '\n' ' ' | head -c 120)"
  [ "$got" = " M README" ] || m1_bad m3-recipe "git status of acme/good is '$got', want ' M README'"
  n=$(m3r_spy_count "$mark" "$sha1")
  m1_fact m3-recipe "mock_requests_with_the_first_key=$n"
  m3r_traffic prompt1 "$marks"
  # pi itself (pi --print), with OPENAI_API_KEY in its environment and a copy of models.json whose apiKey is, in turn,
  # "$OPENAI_API_KEY" (the merge's form: the spy should see the first key) and the bare name (the spy should see
  # key_name: pi sends it as the key). Facts only.
  for i in dollar bare; do
    marks=$(m3r_marks)
    # The apiKey form is built inside the sandbox from a plain word.
    m1_fact m3-recipe "probe_${i}_name_exit=$(m1_in bash -c 'pi=$(command -v pi || echo "$HOME/.local/bin/pi"); d=$HOME/m3kit/probe-agent; rm -rf "$d"; mkdir -p "$d"
      k=OPENAI_API_KEY; [ "$1" = dollar ] && k="\$$k"
      jq --arg k "$k" ".providers.openai.apiKey = \$k" "$HOME/.pi/agent/models.json" >"$d/models.json"
      PI_CODING_AGENT_DIR=$d timeout 120 "$pi" --print --model openai/mock-model "M3RECIPE-PROBE $1" </dev/null >/dev/null 2>&1; rc=$?; rm -rf "$d"; echo $rc' _ "$i")"
    m3r_traffic "probe_${i}_name" "$marks"
  done
  [ "${n:-0}" -ge 2 ] || m1_bad m3-recipe "the mock got $n request(s) with the profile's key, want at least 2 (the tool call and the answer)"
  n=$(m3r_spy_count "$mark" "$sha2")
  [ "${n:-0}" = 0 ] || m1_bad m3-recipe "the mock got the second key before the switch"
  m1_fact m3-recipe "pi_models_json=$(m1_in bash -c 'jq -c ".providers.openai | {baseUrl, apiKey, api}" "$HOME/.pi/agent/models.json"' | head -c 300)"
  # pi prefers a stored login (auth.json) to the environment: its provider names (never a value) say whether one is there.
  m1_fact m3-recipe "pi_auth_json_providers=$(m1_in bash -c 'if [ -f "$HOME/.pi/agent/auth.json" ]; then jq -c "keys" "$HOME/.pi/agent/auth.json" 2>/dev/null || echo unreadable; else echo none; fi' | head -c 200)"

  # 2. A key switch reaches the running sandbox: an added account made active.
  (umask 077; jq -cn --arg v "$k2" '{value: $v}' >"$d/m3r-key2.req")
  code=$(m2c_http m3r-add POST /api/v1/credential-profiles/m3-recipe/accounts/openai-api-key "$d/m3r-key2.req")
  rm -f "$d/m3r-key2.req"
  [ "$code" = 201 ] || e2e_fail "POST .../accounts/openai-api-key: HTTP $code, want 201"
  aid=$(jq -r '[.accounts[] | select(.active | not)][0].id // empty' "$d/m3r-add.body")
  [ -n "$aid" ] || e2e_fail "the added account is not listed as a waiting one"
  got=$(m3r_key_sha)
  [ "$got" = "$sha1" ] || m1_bad m3-recipe "adding an account that is not active changed the key in the sandbox"
  t0=$SECONDS
  code=$(m2c_http m3r-switch PUT "/api/v1/credential-profiles/m3-recipe/accounts/openai-api-key/$aid/active")
  [ "$code" = 200 ] || e2e_fail "PUT .../accounts/openai-api-key/{account}/active: HTTP $code"
  m1_jq m3-recipe "the switch answers the added account as the active one" "$d/m3r-switch.body" \
    '[.accounts[] | select(.active) | .id] == [$a]' --arg a "$aid"
  m1_poll 120 "the second key in the running sandbox" m3r_key_is "$sha2"
  m1_fact m3-recipe "switch_reached_the_running_sandbox_s=$((SECONDS - t0))"
  mark=$(m3r_spy_lines)
  marks=$(m3r_marks)
  jq -cn --arg m "$M3R_MODEL" '{provider: "pi", model: $m, new: true, prompt: "M3RECIPE-AGAIN say hello."}' >"$d/m3r-p2.req"
  pid2=$(m3r_prompt m3r-p2 "$d/m3r-p2.req")
  m3r_finished m3r-p2 "$pid2" 300
  n=$(m3r_spy_count "$mark" "$sha2")
  m1_fact m3-recipe "mock_requests_with_the_second_key=$n"
  m3r_traffic prompt2 "$marks"
  [ "${n:-0}" -ge 1 ] || m1_bad m3-recipe "the prompt after the switch did not reach the mock with the second key"
  n=$(m3r_spy_count "$mark" "$sha1")
  [ "${n:-0}" = 0 ] || m1_bad m3-recipe "the prompt after the switch sent the first key $n time(s)"

  # 3. A harness with no credential: kimi has no key in the profile or the environment and no sign-in.
  # The prompt is accepted; the agent server fails the run when it starts, before the harness runs,
  # with the provider_not_configured message in the run's prompt event (the run has no code field).
  jq -cn '{provider: "kimi", new: true, prompt: "M3RECIPE-KIMI hello."}' >"$d/m3r-kimi.req"
  code=$(m2c_http m3r-kimi POST "/api/v1/sandboxes/$id/prompt" "$d/m3r-kimi.req")
  if [ "$code" != 202 ]; then
    m1_bad m3-recipe "a kimi prompt: HTTP $code, want 202 (the run fails at its start)"
  else
    pid3=$(jq -r '.promptId // empty' "$d/m3r-kimi.body")
    conv3=$(jq -r '.conversationId // empty' "$d/m3r-kimi.body")
    secs=$(m1_cap 120) || e2e_fail "out of time before the kimi run"
    m1_poll "$secs" "the kimi run to end" m2c_ended "$id" "$pid3"
    m1_fact m3-recipe "kimi_run_status=$(m1_run_status "$id" "$pid3")"
    m1_run_is "$id" "$pid3" failed || m1_bad m3-recipe "the kimi run is $(m1_run_status "$id" "$pid3"), want failed"
    m1_all_events "$id" "conversation=$conv3"
    m1_jq m3-recipe "the kimi run's prompt event has the provider_not_configured message, naming the harness and the ways to configure it" \
      "$work/secrets/m1-events.body" \
      '[.events[] | select(.type == "prompt" and .id == $p)] | length == 1 and .[0].data.status == "failed"
         and (.[0].data.error | test("^Prompting is locked until Kimi Code is configured") and test("credential profile") and test("sign in"))' \
      --arg p "$pid3"
    m1_jq m3-recipe "the kimi harness never started: the conversation holds its prompt event and nothing else" \
      "$work/secrets/m1-events.body" '[.events[] | select(.type != "prompt")] | length == 0'
  fi

  # 4. Secrets: neither key on the sandbox's disk, in an API answer of the stage, or in the run's output.
  # The key is the pattern on standard input (printf is a builtin): it is in no command line of the sandbox.
  got=$(m1_in bash -c '[ -n "${OPENAI_API_KEY:-}" ] || { echo no-key-to-scan-for; exit 0; }; printf "%s\n" "$OPENAI_API_KEY" | sudo grep -rlsF -f - /home /etc /var/lib /var/log /tmp /root 2>/dev/null | head -n 5; true')
  m1_fact m3-recipe "files_with_the_key_in_the_sandbox=$(printf '%s' "$got" | grep -c . || true)"
  [ -z "$got" ] || m1_bad m3-recipe "the delivered key is in a file of the sandbox: $(printf '%s' "$got" | tr '\n' ' ' | head -c 200)"
  m1_events "$id" "limit=200"
  code=$(m2c_http m3r-events GET "/api/v1/sandboxes/$id/events?limit=200")
  [ "$code" = 200 ] || m1_bad m3-recipe "GET /events through the proxy: HTTP $code"
  code=$(m2c_http m3r-profile GET /api/v1/credential-profiles)
  [ "$code" = 200 ] || m1_bad m3-recipe "GET /credential-profiles: HTTP $code"
  e2e_barrier || e2e_fail "capture barrier after the stage"
  s1=$E2E_BARRIER_SEQ
  for i in "$k1" "$k2"; do
    m3r_files_holding "$i" -r "$work/capture" "$M1_OUT" "$work/logs"
    n=$M3R_HELD
    m3r_files_holding "$i" "$d"/m3r-*.body "$d/m1-events.body"
    n2=$M3R_HELD
    [ "$n" = 0 ] && [ "$n2" = 0 ] || m1_bad m3-recipe "a dummy key is in $n file(s) of the run's output and $n2 answer(s) of the stage"
  done
  m1_fact m3-recipe "secret_scan_of_the_answers=done"

  # The records of this stage, for the compat validation at the end of the run.
  n=$(jq -s --argjson a "$s0" --argjson b "$s1" \
    'map(select(.seq > $a and .seq <= $b and (.path | startswith("/api/v1")))) | length' "$work/capture/index.ndjson" 2>/dev/null || echo 0)
  m1_fact m3-recipe "records_for_the_compat_validation=$n (seq $s0..$s1)"
  for i in "profiles:/credential-profiles:5" "environment:/environments/[^/]+$:2" "prompt:/prompt$:3" "prompt_run:/prompts/[^/]+$:2" "events:/events$:1"; do
    local label=${i%%:*} want=${i##*:} frag
    frag=${i#*:}
    frag=${frag%:*}
    n=$(jq -s --argjson a "$s0" --argjson b "$s1" --arg f "$frag" \
      'map(select(.seq > $a and .seq <= $b and (.path | split("?")[0] | test($f)))) | length' "$work/capture/index.ndjson" 2>/dev/null || echo 0)
    m1_fact m3-recipe "records_$label=$n"
    [ "${n:-0}" -ge "$want" ] || m1_bad m3-recipe "the proxy recorded $n call(s) of '$frag' in the stage, want at least $want"
  done

  M1_TARGET=""
  M2C_ID=""
  e2e2_delete "$id"
  # The environment and the profile go too (the profile cannot go while an environment names it).
  code=$(m1_api m3r-env-del DELETE "/environments/$env_id" "")
  m1_fact m3-recipe "environment_deleted=$code"
  [ "$code" = 200 ] || m1_bad m3-recipe "DELETE /environments/$env_id: HTTP $code, want 200"
  code=$(m1_api m3r-prof-del DELETE /credential-profiles/m3-recipe "")
  m1_fact m3-recipe "profile_deleted=$code"
  [ "$code" = 200 ] || m1_bad m3-recipe "DELETE /credential-profiles/m3-recipe: HTTP $code, want 200"
  m1_end
}

stage_m1_m0b_opencode() {
  e2e_stage "m0b-opencode"
  m1_begin
  m1_g 1200 opencode-facts
  m1_end
}

stage_m1_m0b_kimi() {
  e2e_stage "m0b-kimi"
  m1_begin
  m1_g 900 kimi-facts
  m1_end
}

stage_m1_m0b_prime() {
  e2e_stage "m0b-prime"
  m1_begin
  m1_g 900 prime-facts
  m1_end
}

stage_m1_m0b_stdin() {
  e2e_stage "m0b-stdin"
  m1_begin
  m1_g 1800 stdin-facts
  m1_end
}

# ---------------------------------------------------------------------------
# m1-prompt
# ---------------------------------------------------------------------------
stage_m1_prompt() {
  e2e_stage "m1-prompt"
  m1_begin
  local id=$M1_ID mark rc=0 pid conv text="Step two: the file is written, and this answer arrives in five chunks."
  m1_g 900 ensure-opencode
  [ "$M1_FAILS" = 0 ] || e2e_fail "opencode is not installed in the sandbox"
  mark=$(e2e3_event_mark)
  m1_state_set mark_prompt "$mark"
  m1_cli 300 prompt "$id" --provider opencode --model "$M1_MODEL" --new --json \
    "M1PROMPT write the file the script wants, then report." || rc=$?
  [ "$rc" = 0 ] || { m1_bad m1-prompt "the CLI did not follow the prompt to finished: exit $rc (want 0)"; m1_end; }
  pid=$(m1_queued promptId)
  conv=$(m1_queued conversationId)
  [ -n "$pid" ] && [ -n "$conv" ] || e2e_fail "the CLI printed no queued line with a promptId and a conversationId"
  m1_state_set conv1 "$conv"
  m1_state_set prompt1 "$pid"
  m1_fact m1-prompt "prompt_id=$pid conversation=$conv"
  m1_in test -s /home/user/m1-step1.txt || true
  [ "$(m1_in bash -c 'cat /home/user/m1-step1.txt 2>/dev/null || true')" = m1-step1 ] ||
    m1_bad m1-prompt "the file the tool call should have written is missing or wrong"
  m1_all_events "$id"
  m1_keep prompt-events "$work/secrets/m1-events.body"
  m1_jq m1-prompt "the events rise strictly in time" "$work/secrets/m1-events.body" \
    '[.events[].timestamp] as $t | all(range(1; ($t | length)); $t[.] > $t[. - 1])'
  m1_jq m1-prompt "one prompt event with the final status finished" "$work/secrets/m1-events.body" \
    '[.events[] | select(.type == "prompt" and .id == $p)] | length == 1 and .[0].data.status == "finished"
       and (.[0].data.prompt | contains("M1PROMPT")) and .[0].conversationId == $c' --arg p "$pid" --arg c "$conv"
  m1_jq m1-prompt "the response events hold the whole text" "$work/secrets/m1-events.body" \
    '[.events[] | select(.type == "response" and .conversationId == $c and (.id | endswith("-tools") | not)) | .data.content] | join("") | contains($t)' \
    --arg c "$conv" --arg t "$text"
  m1_jq m1-prompt "a response event holds the tool call and its result" "$work/secrets/m1-events.body" \
    '[.events[] | select(.type == "response" and (.id | endswith("-tools"))) | .data.tools[]?] | length >= 1 and all(.[]; .result != null)'
  m1_fact m1-prompt "events=$(jq -r '[.events[] | .type] | join(",")' "$work/secrets/m1-events.body")"
  m1_fact m1-prompt "tool_names=$(jq -r '[.events[] | select(.type == "response") | .data.tools[]? | .use.name] | unique | join(",")' "$work/secrets/m1-events.body")"
  m1_get m1-run "/sandboxes/$id/prompts/$pid"
  m1_keep prompt-run "$work/secrets/m1-run.body"
  m1_jq m1-prompt "GET /prompts/{id} says finished and done" "$work/secrets/m1-run.body" \
    '.promptRun.status == "finished" and .promptRun.done == true and .promptRun.conversationId == $c' --arg c "$conv"
  m1_get m1-convs "/sandboxes/$id/conversations"
  m1_keep prompt-conversations "$work/secrets/m1-convs.body"
  m1_jq m1-prompt "GET /conversations has one row, the conversation, 1 prompt, not running" "$work/secrets/m1-convs.body" \
    '(.conversations | length) == 1 and .conversations[0].id == $c and .conversations[0].prompts == 1
       and .conversations[0].running == false and .conversations[0].current == true' --arg c "$conv"
  m1_poll 30 "the sandbox's lifecycle events go running, then idle" m1_lifecycle_ran "$id" "$mark"
  m1_fact m1-prompt "lifecycle=$(m1_lifecycle "$id" "$mark")"
  [ "$(e2e5_state "$id")" = idle ] || m1_bad m1-prompt "the sandbox is '$(e2e5_state "$id")' after the prompt, not idle"
  m1_end
}

# m1_lifecycle ID MARK prints the state events of the sandbox after the event mark, in order.
m1_lifecycle() {
  e2e2_sql "SELECT coalesce(string_agg(type, ',' ORDER BY id), '') FROM public.sandbox_events
    WHERE sandbox_id=:'id' AND id > (:'mark')::bigint AND type IN ('state.running', 'state.idle', 'state.ready')" -v id="$1" -v mark="$2"
}
m1_lifecycle_ran() { [[ $(m1_lifecycle "$1" "$2") =~ state\.running.*state\.idle ]]; } # ID MARK

# ---------------------------------------------------------------------------
# m1-cursor
# ---------------------------------------------------------------------------
# m1_cursor_of TIMESTAMP ID: the cursor a client computes: base64url without padding of "<timestamp>:<id>".
m1_cursor_of() { printf '%s:%s' "$1" "$2" | base64 -w0 | tr '+/' '-_' | tr -d '='; }

stage_m1_cursor() {
  e2e_stage "m1-cursor"
  m1_begin
  local id=$M1_ID n i cursor="" ids seen="" total etag code first second
  m1_ensure_conv1
  m1_all_events "$id"
  total=$(jq -r '.events | length' "$work/secrets/m1-events.body")
  jq -r '[.events[].id] | join(" ")' "$work/secrets/m1-events.body" >"$M1_OUT/state/cursor-want"
  [ "$total" -ge 3 ] || e2e_fail "the sandbox has $total event(s): want at least the prompt, a response and its tool call"
  # Page to the end, one event at a time.
  for ((i = 0; i < total + 5; i++)); do
    m1_events "$id" "sort=asc&limit=1${cursor:+&cursor=$cursor}"
    n=$(jq -r '.events | length' "$work/secrets/m1-events.body")
    [ "$n" -le 1 ] || e2e_fail "a page with limit=1 holds $n events"
    [ "$n" = 0 ] || seen="$seen$(jq -r '.events[0].id' "$work/secrets/m1-events.body") "
    cursor=$(jq -r '.pageInfo.nextCursor // empty' "$work/secrets/m1-events.body")
    [ -n "$cursor" ] || break
  done
  [ -z "$cursor" ] || m1_bad m1-cursor "the last page still has a nextCursor after ${i} pages"
  [ "${seen% }" = "$(cat "$M1_OUT/state/cursor-want")" ] ||
    m1_bad m1-cursor "paging by one gave a different list than one page: '${seen% }' against '$(cat "$M1_OUT/state/cursor-want")'"
  m1_fact m1-cursor "events=$total pages=$((i + 1)) every_event_once_in_order=$([ "${seen% }" = "$(cat "$M1_OUT/state/cursor-want")" ] && echo yes || echo no)"
  # The same cursor twice, and a cursor the client computed.
  m1_events "$id" "sort=asc&limit=1"
  cursor=$(jq -r '.pageInfo.nextCursor // empty' "$work/secrets/m1-events.body")
  first=$(jq -r '.events[0] | .timestamp | tostring' "$work/secrets/m1-events.body")
  ids=$(jq -r '.events[0].id' "$work/secrets/m1-events.body")
  [ -n "$cursor" ] || e2e_fail "the first page has no nextCursor"
  m1_events "$id" "sort=asc&limit=2&cursor=$cursor"
  jq -S -c '.events' "$work/secrets/m1-events.body" >"$M1_OUT/state/page-a"
  m1_events "$id" "sort=asc&limit=2&cursor=$cursor"
  jq -S -c '.events' "$work/secrets/m1-events.body" >"$M1_OUT/state/page-b"
  cmp -s "$M1_OUT/state/page-a" "$M1_OUT/state/page-b" || m1_bad m1-cursor "the same cursor gave two different pages"
  m1_events "$id" "sort=asc&limit=2&cursor=$(m1_cursor_of "$first" "$ids")"
  jq -S -c '.events' "$work/secrets/m1-events.body" >"$M1_OUT/state/page-c"
  cmp -s "$M1_OUT/state/page-a" "$M1_OUT/state/page-c" || m1_bad m1-cursor "a cursor computed from timestamp:id gave another page than nextCursor"
  [ "$(m1_cursor_of "$first" "$ids")" = "$cursor" ] || m1_fact m1-cursor "note=the computed cursor differs from nextCursor in spelling: $(m1_cursor_of "$first" "$ids") against $cursor"
  # ETag revalidation.
  code=$(m1_api m1-page GET "/sandboxes/$id/events?sort=asc&limit=200" "")
  [ "$code" = 200 ] || e2e_fail "GET /events: HTTP $code"
  etag=$(grep -i '^etag:' "$work/secrets/m1-page.hdr" | tr -d '\r' | sed 's/^[^:]*: *//' | head -n 1)
  [ -n "$etag" ] || { m1_bad m1-cursor "the events answer has no ETag"; m1_end; }
  etag=${etag//\"/\\\"} # curl's config file wants the quotes of the tag escaped
  code=$(m1_api m1-page304 GET "/sandboxes/$id/events?sort=asc&limit=200" "" "header = \"If-None-Match: $etag\"")
  [ "$code" = 304 ] || m1_bad m1-cursor "If-None-Match with the ETag answered $code, want 304"
  [ ! -s "$work/secrets/m1-page304.body" ] || m1_bad m1-cursor "the 304 has a body"
  code=$(m1_api m1-pagenew GET "/sandboxes/$id/events?sort=asc&limit=200" "" 'header = "If-None-Match: \"not-the-tag\""')
  [ "$code" = 200 ] || m1_bad m1-cursor "If-None-Match with another tag answered $code, want 200"
  m1_fact m1-cursor "etag_304=$([ "$code" = 200 ] && echo ok || echo no)"
  m1_end
}

# ---------------------------------------------------------------------------
# m1-continue
# ---------------------------------------------------------------------------
stage_m1_continue() {
  e2e_stage "m1-continue"
  m1_begin
  local id=$M1_ID conv rec0 rc=0 pid conv2
  m1_ensure_conv1
  conv=$M1_CONV1
  rec0=$(m1_recn)
  m1_cli 300 prompt "$id" --provider opencode --model "$M1_MODEL" --json "M1CONT what did I ask you first?" || rc=$?
  [ "$rc" = 0 ] || { m1_bad m1-continue "the second prompt did not finish: exit $rc"; m1_end; }
  pid=$(m1_queued promptId)
  conv2=$(m1_queued conversationId)
  [ "$conv2" = "$conv" ] || m1_bad m1-continue "the prompt without flags used conversation '$conv2', want the remembered $conv"
  m1_fact m1-continue "conversation_first=$conv conversation_second=$conv2"
  [ "$(m1_req "$rec0" M1CONT M1PROMPT)" -ge 1 ] ||
    m1_bad m1-continue "no request of the second turn holds the first turn's prompt: the OpenCode session was not reused"
  m1_fact m1-continue "second_turn_requests_with_first_turn_messages=$(m1_req "$rec0" M1CONT M1PROMPT)"
  m1_get m1-convs "/sandboxes/$id/conversations"
  m1_jq m1-continue "still one conversation, now with 2 prompts" "$work/secrets/m1-convs.body" \
    '(.conversations | length) >= 1 and (.conversations[] | select(.id == $c) | .prompts) == 2' --arg c "$conv"
  m1_all_events "$id" "conversation=$conv"
  m1_jq m1-continue "the second prompt's response is in the events" "$work/secrets/m1-events.body" \
    '[.events[] | select(.type == "response" and .taskId == $p and (.id | endswith("-tools") | not)) | .data.content] | join("") | contains("plain mock answer")' \
    --arg p "$pid"
  m1_end
}

# ---------------------------------------------------------------------------
# The event stream stages (m1-stream, m1-stream-resume, m1-stream-follow, m1-stream-heartbeat, m1-stream-limit,
# m1-stream-orphan): helpers. They sit after m1-continue on purpose: each of them prompts with --new, and m1-continue
# wants the remembered conversation to be the first one with exactly 2 prompts.
# ---------------------------------------------------------------------------
# The texts of the mock's M1STREAM-SLOW and M1STREAM-LONG answers (the same words as in write_m1_script).
M1_SLOW_TEXT="Stream check: this answer is written slowly, in sixteen chunks one second apart, so that a stream open beside it sees the text arrive piece by piece and a reconnect can pick it up in the middle."
M1_LONG_TEXT="Orphan check: this answer is long on purpose. It is written in one hundred and twenty chunks, one second apart, so that the sandbox can be stopped while it is still being written. The text stored so far must then become the final reply, whole, with nothing cut in the middle of what the stream already sent. Nothing is written to it after the stop, and the stream that watched it must say that the reply is final. This sentence only makes the answer longer, so that a hundred and twenty chunks are not mostly empty ones. Another sentence follows, and one more after it, until the stop arrives and the sandbox goes quiet at last."

# The curl processes and bbraft followers of a stage. They are killed at the stage's end, and by the run's teardown when
# a stage fails (the e2e_teardown wrapper at the end of this file).
M1_STREAM_PIDS=()
M1_STREAM_PID=""
M1_STOP_RC=""

# jq definitions the checks share (every call that uses them passes --arg c CONVERSATION):
#   resp           a frame that carries the conversation's response event (not its tool-call event)
#   curtext        a cursor as the text "<timestamp>:<id>" (base64url, padding added)
#   applyd(D; S)   the text deltas D applied by offset, per message: {bufs: {messageId: text}, ok}. A delta may start
#                  inside what is there only when it repeats it (a stream that opens in the middle of a reply sends the
#                  text so far from offset 0), and never after it with a gap. With S true, each must start exactly
#                  where the last one ended. Offsets count UTF-16 units and jq counts characters: the mock's text is ASCII.
M1_JQ_DEFS='def resp: .type == "event" and .event.type == "response" and (.event.id | endswith("-tools") | not) and .event.conversationId == $c;
def curtext: gsub("-"; "+") | gsub("_"; "/") | (. + ([range((4 - (length % 4)) % 4) | "="] | join(""))) | @base64d;
def applyd($d; $strict): reduce $d[] as $x ({bufs: {}, ok: true};
    ($x.messageId) as $m | (.bufs[$m] // "") as $b | ($x.offset) as $o | ($x.text) as $t
    | if (if $strict then $o == ($b | length) else $o <= ($b | length) and (($b[$o:]) as $tail | (($t | startswith($tail)) or ($tail | startswith($t)))) end)
      then .bufs[$m] = (if ($o + ($t | length)) > ($b | length) then $b[:$o] + $t else $b end)
      else .ok = false end);
'

# m1_stream_open ID NAME SECONDS [QUERY]: GET /events/stream with curl in the background, every line into
# $M1_OUT/state/stream-NAME.ndjson and the answer's headers into stream-NAME.hdr. The key is only in a 0600 curl config
# file. The process is bounded by SECONDS (timeout) and its pid is M1_STREAM_PID.
m1_stream_open() {
  local id=$1 name=$2 secs=$3 query=${4:-} rc=$work/secrets/m1s-$2.curlrc d=$M1_OUT/state
  : >"$d/stream-$name.ndjson"
  : >"$d/stream-$name.hdr"
  (
    umask 077
    {
      printf 'url = "%s/api/v1/sandboxes/%s/events/stream%s"\n' "$E2E4_API" "$id" "${query:+?$query}"
      printf 'header = "Authorization: Bearer %s"\n' "$E2E4_KEY"
    } >"$rc"
  )
  timeout --kill-after=5 "$secs" curl -sS --no-buffer -K "$rc" -D "$d/stream-$name.hdr" -o "$d/stream-$name.ndjson" 2>>"$work/secrets/curl.err" &
  M1_STREAM_PID=$!
  M1_STREAM_PIDS+=("$M1_STREAM_PID")
  m1_say "STEP stream $name on $id (pid $M1_STREAM_PID, at most ${secs}s${query:+, with a query})"
}

# m1_stream_status NAME prints the HTTP status the stream's answer had, or nothing before the headers came.
m1_stream_status() { awk 'toupper($1) ~ /^HTTP\// { c = $2 } END { if (c != "") print c }' "$M1_OUT/state/stream-$1.hdr"; }
m1_stream_answered() { [ -n "$(m1_stream_status "$1")" ]; }

# m1_stream_wait_open NAME SECONDS: the stream answers 200 (the server subscribes before it answers, so a prompt sent
# after this is seen from its first event).
m1_stream_wait_open() {
  m1_poll "$2" "the stream $1 answers" m1_stream_answered "$1"
  [ "$(m1_stream_status "$1")" = 200 ] ||
    e2e_fail "the stream $1 answered HTTP $(m1_stream_status "$1"), want 200: $(head -c 300 "$M1_OUT/state/stream-$1.ndjson" | e2e_redact)"
}

# m1_stream_kill PID: ends a stream or a follower and reaps it; it never fails.
m1_stream_kill() {
  local pid=$1 i
  kill -TERM "$pid" 2>/dev/null || true
  for ((i = 0; i < 20; i++)); do
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.5
  done
  if kill -0 "$pid" 2>/dev/null; then
    pkill -KILL -P "$pid" 2>/dev/null || true
    kill -KILL "$pid" 2>/dev/null || true
  fi
  wait "$pid" 2>/dev/null || true
}

# m1_stream_killall ends every stream and follower of the stage (also from the teardown); it never fails.
m1_stream_killall() {
  local pid
  for pid in ${M1_STREAM_PIDS[@]+"${M1_STREAM_PIDS[@]}"}; do m1_stream_kill "$pid"; done
  M1_STREAM_PIDS=()
  return 0
}

m1_stream_ended() { ! kill -0 "$1" 2>/dev/null; } # PID: the process is over

# m1_frames NAME: the lines the stream received as a JSON array, into stream-NAME.frames. A last line without its
# newline (a stream killed in the middle of one) is left out; a line that is not a JSON object with a string "type"
# becomes {"type": "INVALID"}.
m1_frames() {
  jq -Rs '[split("\n")[:-1][] | (try fromjson catch null) | if type == "object" and (.type | type) == "string" then . else {type: "INVALID"} end]' \
    "$M1_OUT/state/stream-$1.ndjson" >"$M1_OUT/state/stream-$1.frames"
}
m1_frames_of() { printf '%s\n' "$M1_OUT/state/stream-$1.frames"; }

# m1_stream_has NAME TYPE N: the stream holds at least N frames of that type.
m1_stream_has() {
  m1_frames "$1" || return 1
  jq -e --arg t "$2" --argjson n "$3" '[.[] | select(.type == $t)] | length >= $n' "$(m1_frames_of "$1")" >/dev/null
}

# m1_stream_final NAME CONV: the stream holds the conversation's response event as a final one.
m1_stream_final() {
  m1_frames "$1" || return 1
  jq -e --arg c "$2" "$M1_JQ_DEFS"'[.[] | select(resp and .event.data.is_streaming == false)] | length >= 1' "$(m1_frames_of "$1")" >/dev/null
}

# m1_stream_summary NAME prints "frames=N text_delta=N event=N ...".
m1_stream_summary() {
  m1_frames "$1"
  jq -r '. as $a | "frames=\($a | length) " + (["text_delta", "event", "heartbeat", "done", "reconnect", "error", "INVALID"]
    | map(. as $t | "\($t)=\([$a[] | select(.type == $t)] | length)") | join(" "))' "$(m1_frames_of "$1")"
}

# m1_stream_cursor NAME prints the cursor of the last event frame that has one.
m1_stream_cursor() {
  m1_frames "$1"
  jq -r '[.[] | select(.type == "event" and (.cursor | type) == "string")] | last | .cursor // empty' "$(m1_frames_of "$1")"
}

# m1_check STAGE DESC FILE [JQ_ARGS...] FILTER: m1_jq with the filter last, so that the arguments stay next to the
# conversation they name.
m1_check() {
  local stage=$1 desc=$2 file=$3 filter=${*: -1}
  local -a args=("${@:4:$#-4}")
  m1_jq "$stage" "$desc" "$file" "$filter" ${args[@]+"${args[@]}"}
}

# m1_slow_prompt MARKER WORDS: a detached prompt on a new conversation; sets M1_SPID and M1_SCONV.
M1_SPID=""
M1_SCONV=""
# m1_quiet ID: the sandbox is up (ready, idle or running) and no prompt run of it is sending, queued or running. A fresh
# sandbox is never idle before its first prompt, so the stream stages (which may run alone) ask for this, not for idle.
m1_quiet() {
  case $(e2e5_state "$1") in ready | idle | running) ;; *) return 1 ;; esac
  [ "$(e2e2_sql "SELECT count(*) FROM public.prompt_runs WHERE sandbox_id=:'id' AND status IN ('sending', 'queued', 'running')" -v id="$1")" = 0 ]
}
m1_pi_there() { e2e4_in_ok "$api_key" "${M1_TARGET:-$M1_ID}" bash "$M1_GUEST/m1g.sh" pi-present; }
# The stream stages use pi, which streams its text (OpenCode prints only whole text parts). Its model list is written
# once; the agent server installs pi (npm) when the first prompt for it arrives, which can take a few minutes.
m1_slow_prompt() { # MARKER WORDS
  local rc=0
  if [ "$(m1_state_get pi_prepared)" != 1 ]; then
    m1_g 60 prepare-pi
    [ "$M1_FAILS" = 0 ] || e2e_fail "pi's model list could not be written in the sandbox"
    m1_state_set pi_prepared 1
  fi
  m1_cli 60 prompt "${M1_TARGET:-$M1_ID}" --provider pi --model "$M1_MODEL" --json --new --detach "$1 $2" || rc=$?
  [ "$rc" = 0 ] || e2e_fail "the prompt was not accepted: exit $rc"
  M1_SPID=$(m1_queued promptId)
  M1_SCONV=$(m1_queued conversationId)
  [ -n "$M1_SPID" ] && [ -n "$M1_SCONV" ] || e2e_fail "no queued line"
  if ! m1_pi_there; then
    m1_say "wait: pi is installed by the agent server (up to 600s)"
    e2e2_poll 600 m1_pi_there || {
      m1_fact m1-stream "pi_installed=no"
      e2e_fail "pi is not in the sandbox 600s after the first prompt for it: the stream stages need it (OpenCode does not stream)"
    }
  fi
  [ "$(m1_state_get pi_fact)" = 1 ] || { m1_fact m1-stream "pi_installed=yes"; m1_state_set pi_fact 1; }
}

# m1_poll_events ID CONV: the conversation's events from the polling route, into m1-events.body; kept as
# state/poll-events.json (id, type and data of each, sorted by id), the form the streams are compared with.
m1_poll_events() {
  m1_all_events "$1" "conversation=$2"
  jq -S -c '[.events[] | {id, type, data}] | sort_by(.id)' "$work/secrets/m1-events.body" >"$M1_OUT/state/poll-events.json"
}

# ---------------------------------------------------------------------------
# m1-stream
# ---------------------------------------------------------------------------
stage_m1_stream() {
  e2e_stage "m1-stream"
  m1_begin
  local id=$M1_ID pid conv sp f pf mids
  m1_poll 120 "no prompt run is in flight" m1_quiet "$id"
  # The stream first, so that it sees the prompt from its first event.
  m1_stream_open "$id" a 300
  sp=$M1_STREAM_PID
  m1_stream_wait_open a 25
  m1_slow_prompt M1STREAM-SLOW "write the slow answer"
  pid=$M1_SPID
  conv=$M1_SCONV
  m1_state_set stream_conv "$conv"
  m1_fact m1-stream "prompt_id=$pid conversation=$conv"
  m1_poll 180 "the run ends finished" m1_run_is "$id" "$pid" finished
  m1_poll 30 "the stream holds the final response" m1_stream_final a "$conv"
  m1_stream_kill "$sp"
  f=$(m1_frames_of a)
  m1_frames a
  m1_keep stream-frames "$f"
  m1_fact m1-stream "$(m1_stream_summary a)"
  m1_check m1-stream "every line is a JSON frame of a known type" "$f" \
    'all(.[]; .type | IN("text_delta", "event", "heartbeat", "done", "reconnect", "error"))'
  m1_check m1-stream "no done and no error line (done comes only with promptId)" "$f" \
    '[.[] | select(.type == "done" or .type == "error")] | length == 0'
  m1_check m1-stream "at least 3 text_delta frames for the response's message" "$f" \
    --arg c "$conv" "$M1_JQ_DEFS"'[.[] | select(.type == "text_delta" and .conversationId == $c)] | length >= 3 and (map(.messageId) | unique | length) >= 1'
  m1_check m1-stream "the deltas, applied by offset (each from where the last ended), are the final event's whole content, which names the message" "$f" \
    --arg c "$conv" "$M1_JQ_DEFS"'. as $all | applyd([.[] | select(.type == "text_delta" and .conversationId == $c)]; true) as $r
      | $r.ok and ($r.bufs | length) >= 1 and all($r.bufs | to_entries[]; . as $b
          | ([$all[] | select(.type == "event" and .event.id == $b.key)] | last) as $e
          | $e != null and $e.event.data.content == $b.value and $e.event.data.is_streaming == false
            and (($e.streamedMessageIds // []) | contains([$b.key])))'
  m1_check m1-stream "the response is never sent as an event while it is still being written" "$f" \
    --arg c "$conv" "$M1_JQ_DEFS"'[.[] | select(resp and .event.data.is_streaming == true)] | length == 0'
  m1_check m1-stream "the final response event has is_streaming false and the whole text" "$f" \
    --arg c "$conv" --arg t "$M1_SLOW_TEXT" "$M1_JQ_DEFS"'[.[] | select(resp)] | last | .event.data.is_streaming == false and (.event.data.content | contains($t))'
  m1_check m1-stream "the prompt event comes with its final status finished" "$f" \
    --arg p "$pid" '[.[] | select(.type == "event" and .event.type == "prompt" and .event.id == $p)] | length >= 1 and (last | .event.data.status) == "finished"'
  m1_check m1-stream "every event frame carries a cursor (it may move back while a reply is written: only a fact)" "$f" \
    '[.[] | select(.type == "event")] | length >= 1 and all(.[]; (.cursor | type) == "string")'
  m1_fact m1-stream "cursor_moved_back=$(jq -r --arg c "$conv" "$M1_JQ_DEFS"'[.[] | select(.type == "event") | .cursor | curtext] as $c2 | any(range(1; ($c2 | length)); $c2[.] < $c2[. - 1]) | if . then "yes" else "no" end' "$f" 2>/dev/null || echo unknown)"
  # The same events as the polling route holds, with the same final contents.
  m1_poll_events "$id" "$conv"
  jq -S -c --arg c "$conv" '[.[] | select(.type == "event" and .event.conversationId == $c) | .event] | group_by(.id) | map(last | {id, type, data}) | sort_by(.id)' \
    "$f" >"$M1_OUT/state/stream-events.json"
  if cmp -s "$M1_OUT/state/stream-events.json" "$M1_OUT/state/poll-events.json"; then
    m1_fact m1-stream "same_events_as_polling=yes events=$(jq -r 'length' "$M1_OUT/state/poll-events.json")"
  else
    m1_bad m1-stream "the stream's last frame of each event differs from GET /events: stream $(head -c 400 "$M1_OUT/state/stream-events.json") against poll $(head -c 400 "$M1_OUT/state/poll-events.json")"
  fi
  # promptId without a cursor: the prompt's events from its start, then done, and the connection ends by itself.
  mids=$(jq -c --arg c "$conv" "$M1_JQ_DEFS"'[.[] | select(resp and .event.data.is_streaming == false) | .event.id] | unique' "$f")
  m1_stream_open "$id" p 150 "promptId=$pid"
  pf=$M1_STREAM_PID
  m1_poll 90 "the stream with promptId ends by itself" m1_stream_ended "$pf"
  m1_frames p
  m1_fact m1-stream "promptId_stream: $(m1_stream_summary p)"
  m1_check m1-stream "promptId stream: the last line is the one done, with the finished run" "$(m1_frames_of p)" \
    --arg p "$pid" '([.[] | select(.type == "done")] | length) == 1 and (last | .type == "done" and .promptRun.status == "finished" and .promptRun.done == true and .promptRun.promptId == $p)'
  m1_check m1-stream "promptId stream: the prompt event and the final response event are in it, and only known frame types" "$(m1_frames_of p)" \
    --argjson m "$mids" --arg p "$pid" '([.[] | select(.type == "event") | .event.id] | unique) as $ids | ($ids | index($p)) != null and (($m - $ids) | length == 0)
      and all(.[]; .type | IN("text_delta", "event", "heartbeat", "done", "reconnect", "error"))'
  m1_stream_killall
  m1_end
}

# ---------------------------------------------------------------------------
# m1-stream-resume
# ---------------------------------------------------------------------------
stage_m1_stream_resume() {
  e2e_stage "m1-stream-resume"
  m1_begin
  local id=$M1_ID pid conv cur p1 p2 f finals all
  m1_poll 120 "no prompt run is in flight" m1_quiet "$id"
  m1_stream_open "$id" r1 300
  p1=$M1_STREAM_PID
  m1_stream_wait_open r1 25
  m1_slow_prompt M1STREAM-SLOW "a stream that the connection drops"
  pid=$M1_SPID
  conv=$M1_SCONV
  m1_poll 90 "the first stream has 2 text_delta frames" m1_stream_has r1 text_delta 2
  m1_poll 30 "the first stream has an event frame (a cursor)" m1_stream_has r1 event 1
  m1_stream_kill "$p1"
  m1_frames r1
  cur=$(m1_stream_cursor r1)
  [ -n "$cur" ] || e2e_fail "the first stream sent no event frame with a cursor before it was cut"
  m1_fact m1-stream-resume "first_stream: $(m1_stream_summary r1)"
  sleep 4 # a few chunks go by with no stream open
  m1_stream_open "$id" r2 300 "cursor=$cur"
  p2=$M1_STREAM_PID
  m1_stream_wait_open r2 25
  m1_poll 180 "the run ends finished" m1_run_is "$id" "$pid" finished
  m1_poll 40 "the second stream holds the final response" m1_stream_final r2 "$conv"
  m1_stream_kill "$p2"
  m1_frames r2
  m1_fact m1-stream-resume "second_stream: $(m1_stream_summary r2)"
  m1_poll_events "$id" "$conv"
  m1_keep stream-resume-events "$work/secrets/m1-events.body"
  finals=$(jq -c '[.events[] | select(.type == "response" and (.id | endswith("-tools") | not)) | {key: .id, value: .data.content}] | from_entries' "$work/secrets/m1-events.body")
  all=$(jq -c 'map({key: .id, value: .data}) | from_entries' "$M1_OUT/state/poll-events.json")
  jq -s '{a: .[0], b: .[1]}' "$(m1_frames_of r1)" "$(m1_frames_of r2)" >"$M1_OUT/state/stream-resume.json"
  f=$M1_OUT/state/stream-resume.json
  m1_check m1-stream-resume "the first stream was cut in the middle of the reply (it knew less text than the end result)" "$f" \
    --arg c "$conv" --argjson fin "$finals" "$M1_JQ_DEFS"'applyd([.a[] | select(.type == "text_delta" and .conversationId == $c)]; true) as $r
      | $r.ok and ($r.bufs | length) >= 1 and all($r.bufs | to_entries[]; (.value | length) < ($fin[.key] | length))'
  m1_check m1-stream-resume "the second stream's text starts at offset 0 for each message (the text so far), then goes on" "$f" \
    --arg c "$conv" '[.b[] | select(.type == "text_delta" and .conversationId == $c)] | group_by(.messageId) | length >= 1 and all(.[]; .[0].offset == 0)'
  m1_check m1-stream-resume "the text known from the first stream plus the second stream's, applied by offset, is the final content: no gap, no double" "$f" \
    --arg c "$conv" --argjson fin "$finals" "$M1_JQ_DEFS"'applyd([(.a + .b)[] | select(.type == "text_delta" and .conversationId == $c)]; false) as $r
      | $r.ok and ($r.bufs | length) >= 1 and ($r.bufs == ($fin | with_entries(select(.key as $k | $r.bufs | has($k)))))'
  m1_check m1-stream-resume "the second stream's final response event is the whole content and names the message" "$f" \
    --arg c "$conv" --argjson fin "$finals" "$M1_JQ_DEFS"'[.b[] | select(resp)] | last as $e | $e != null and $e.event.data.is_streaming == false
      and $e.event.data.content == $fin[$e.event.id] and (($e.streamedMessageIds // []) | contains([$e.event.id]))'
  m1_check m1-stream-resume "no event the first stream had as final is sent again with other content" "$f" \
    --arg c "$conv" --argjson all "$all" '([.a[] | select(.type == "event") | .event] | group_by(.id) | map(last)
      | map(select(.data == $all[.id]) | .id)) as $final_a
      | [.b[] | select(.type == "event") | .event | select(.id as $i | $final_a | index($i) != null) | select(.data != $all[.id])] | length == 0'
  m1_stream_killall
  m1_end
}

# ---------------------------------------------------------------------------
# m1-stream-follow
# ---------------------------------------------------------------------------
# m1_follow_start NAME SECONDS ARGS...: bbraft events ARGS --json in the background, bounded by SECONDS (SIGINT, then
# SIGKILL 10 s later); the lines into state/follow-NAME.out. The pid of the timeout process is M1_STREAM_PID.
m1_follow_start() {
  local name=$1 secs=$2
  shift 2
  BBRAFT_API_KEY=$api_key timeout --preserve-status --signal=INT --kill-after=10 "$secs" "$B" events "$@" --json \
    >"$M1_OUT/state/follow-$name.out" 2>"$M1_OUT/state/follow-$name.err" &
  M1_STREAM_PID=$!
  M1_STREAM_PIDS+=("$M1_STREAM_PID")
  m1_say "STEP bbraft events $name (pid $M1_STREAM_PID, at most ${secs}s)"
}

# m1_follow_stop PID: Ctrl-C, as a user does; M1_STOP_RC is the exit status (or "killed" when it did not end).
m1_follow_stop() {
  local pid=$1 i
  M1_STOP_RC=""
  kill -INT "$pid" 2>/dev/null || true
  for ((i = 0; i < 20; i++)); do
    kill -0 "$pid" 2>/dev/null || break
    sleep 1
  done
  if kill -0 "$pid" 2>/dev/null; then # the timeout wrapper may not pass an ignored SIGINT on: tell the command itself
    pkill -INT -P "$pid" 2>/dev/null || true
    for ((i = 0; i < 10; i++)); do
      kill -0 "$pid" 2>/dev/null || break
      sleep 1
    done
  fi
  if kill -0 "$pid" 2>/dev/null; then
    m1_stream_kill "$pid"
    M1_STOP_RC=killed
    return 0
  fi
  M1_STOP_RC=0
  wait "$pid" || M1_STOP_RC=$?
}

# m1_follow_events NAME: the event lines the command printed as a JSON array, into state/follow-NAME.json.
m1_follow_events() {
  jq -Rs '[split("\n")[:-1][] | (try fromjson catch null) | select(type == "object")]' "$M1_OUT/state/follow-$1.out" >"$M1_OUT/state/follow-$1.json"
}

# m1_follow_has NAME CONV: the command printed the conversation's response whole.
m1_follow_has() {
  m1_follow_events "$1" || return 1
  jq -e --arg c "$2" --arg t "$M1_SLOW_TEXT" '[.[] | select(.type == "response" and .conversationId == $c and (.id | endswith("-tools") | not)
    and (.data.content | contains($t)))] | length >= 1' "$M1_OUT/state/follow-$1.json" >/dev/null
}

stage_m1_stream_follow() {
  e2e_stage "m1-stream-follow"
  m1_begin
  local id=$M1_ID pid conv fa fp rc=0 ids
  m1_poll 120 "no prompt run is in flight" m1_quiet "$id"
  # Two followers: bbraft events --follow (until Ctrl-C), started before the prompt, and --follow --prompt (until the
  # prompt ends).
  # The capture proxy must know that this stream is abandoned by the client on purpose (the Ctrl-C below).
  printf "%s" "/api/v1/sandboxes/$id/events/stream" >"$work/capture/arm-cancel"
  m1_follow_start all 400 "$id" --follow
  fa=$M1_STREAM_PID
  sleep 4
  m1_stream_ended "$fa" && m1_bad m1-stream-follow "bbraft events --follow ended by itself before the prompt: $(head -c 300 "$M1_OUT/state/follow-all.err" | e2e_redact)"
  m1_slow_prompt M1STREAM-SLOW "followed by the CLI"
  pid=$M1_SPID
  conv=$M1_SCONV
  m1_follow_start prompt 200 "$id" --follow --prompt "$pid"
  fp=$M1_STREAM_PID
  m1_poll 180 "bbraft events --follow --prompt ends by itself" m1_stream_ended "$fp"
  wait "$fp" || rc=$?
  m1_fact m1-stream-follow "follow_prompt_exit=$rc"
  [ "$rc" = 0 ] || m1_bad m1-stream-follow "bbraft events --follow --prompt exited $rc after the prompt ended, want 0"
  m1_poll 120 "the run ends finished" m1_run_is "$id" "$pid" finished
  m1_follow_events prompt
  m1_keep follow-prompt-events "$M1_OUT/state/follow-prompt.json"
  m1_check m1-stream-follow "--follow --prompt: each event once, all of this prompt, the prompt event and the response whole" "$M1_OUT/state/follow-prompt.json" \
    --arg c "$conv" --arg p "$pid" --arg t "$M1_SLOW_TEXT" '([.[].id] | length) == ([.[].id] | unique | length) and all(.[]; .conversationId == $c)
      and ([.[] | select(.type == "prompt" and .id == $p)] | length) == 1
      and ([.[] | select(.type == "response" and (.id | endswith("-tools") | not) and (.data.content | contains($t)))] | length) == 1'
  m1_poll 40 "bbraft events --follow printed the response whole" m1_follow_has all "$conv"
  m1_follow_stop "$fa"
  rm -f "$work/capture/arm-cancel"
  m1_fact m1-stream-follow "follow_all_exit=$M1_STOP_RC"
  [ "$M1_STOP_RC" = 0 ] || m1_bad m1-stream-follow "bbraft events --follow ended with '$M1_STOP_RC' after SIGINT, want exit 0"
  m1_follow_events all
  m1_keep follow-all-events "$M1_OUT/state/follow-all.json"
  m1_poll_events "$id" "$conv"
  ids=$(jq -c 'map(.id)' "$M1_OUT/state/poll-events.json")
  m1_check m1-stream-follow "--follow: each event id on one line only, every event of the conversation printed, the response whole" "$M1_OUT/state/follow-all.json" \
    --arg c "$conv" --argjson ids "$ids" --arg t "$M1_SLOW_TEXT" '([.[].id] | length) == ([.[].id] | unique | length) and (($ids - [.[].id]) | length == 0)
      and ([.[] | select(.type == "response" and .conversationId == $c and (.id | endswith("-tools") | not) and (.data.content | contains($t)))] | length) == 1'
  m1_fact m1-stream-follow "lines_all=$(jq -r 'length' "$M1_OUT/state/follow-all.json") lines_prompt=$(jq -r 'length' "$M1_OUT/state/follow-prompt.json")"
  m1_stream_killall
  m1_end
}

# ---------------------------------------------------------------------------
# m1-stream-heartbeat
# ---------------------------------------------------------------------------
stage_m1_stream_heartbeat() {
  e2e_stage "m1-stream-heartbeat"
  m1_begin
  local id=$M1_ID i t0 secs=none
  m1_poll 120 "no prompt run is in flight" m1_quiet "$id"
  t0=$(date +%s)
  m1_stream_open "$id" h 120
  for ((i = 0; i < 20; i++)); do
    if m1_stream_has h heartbeat 1; then
      secs=$(($(date +%s) - t0))
      break
    fi
    sleep 1
  done
  m1_fact m1-stream-heartbeat "seconds_to_first_heartbeat=$secs status=$(m1_stream_status h) $(m1_stream_summary h)"
  [ "$(m1_stream_status h)" = 200 ] || m1_bad m1-stream-heartbeat "the idle stream answered HTTP '$(m1_stream_status h)', want 200"
  [ "$secs" != none ] || m1_bad m1-stream-heartbeat "no heartbeat frame within 20s of the stream's start (docs: after 15 s without another line)"
  m1_check m1-stream-heartbeat "every line is a frame of a known type" "$(m1_frames_of h)" \
    'all(.[]; .type | IN("text_delta", "event", "heartbeat", "done", "reconnect", "error"))'
  m1_stream_killall
  m1_end
}

# ---------------------------------------------------------------------------
# m1-stream-limit
# ---------------------------------------------------------------------------
# m1_stream_limit_value prints the open streams one account may have: -server.event-streams-per-account of the flags the
# roles run with when the run sets it, else the documented default, 16.
m1_stream_limit_value() {
  local i v=16
  declare -p e2e3_flags >/dev/null 2>&1 || e2e3_server_flags
  for ((i = 0; i + 1 < ${#e2e3_flags[@]}; i++)); do
    [ "${e2e3_flags[$i]}" != -server.event-streams-per-account ] || v=${e2e3_flags[$((i + 1))]}
  done
  printf '%s\n' "$v"
}

stage_m1_stream_limit() {
  e2e_stage "m1-stream-limit"
  m1_begin
  local id=$M1_ID limit i t code ra ok=0 px left
  limit=$(m1_stream_limit_value)
  [[ $limit =~ ^[0-9]+$ ]] && [ "$limit" -ge 1 ] && [ "$limit" -le 200 ] || e2e_fail "the per-account limit of event streams reads '$limit'"
  m1_fact m1-stream-limit "limit=$limit"
  local -a first=()
  for ((i = 1; i <= limit; i++)); do
    m1_stream_open "$id" "l$i" 300
    first+=("$M1_STREAM_PID")
    m1_stream_wait_open "l$i" 20
  done
  m1_fact m1-stream-limit "open_streams=${#first[@]}"
  # One more: 429 rate_limited with Retry-After.
  code=$(m1_api m1-streamlimit GET "/sandboxes/$id/events/stream" "")
  ra=$(grep -i '^retry-after:' "$work/secrets/m1-streamlimit.hdr" | tr -d '\r' | awk '{ print $2 }' | head -n 1) || ra=""
  m1_fact m1-stream-limit "over_limit_status=$code retry_after=${ra:-none} code=$(jq -r '.code // .error.code // "none"' "$work/secrets/m1-streamlimit.body" 2>/dev/null | head -c 40)"
  [ "$code" = 429 ] || m1_bad m1-stream-limit "stream number $((limit + 1)) answered HTTP $code, want 429"
  [ "$ra" = 5 ] || m1_bad m1-stream-limit "the 429 has Retry-After '${ra:-none}', want 5"
  m1_check m1-stream-limit "the 429 is rate_limited" "$work/secrets/m1-streamlimit.body" '(.code // .error.code) == "rate_limited"'
  # Close one: the next open succeeds (the server frees the place when it sees the connection end).
  m1_stream_kill "${first[0]}"
  for ((t = 0; t < 15; t++)); do
    m1_stream_open "$id" "again$t" 60
    px=$M1_STREAM_PID
    for ((i = 0; i < 8; i++)); do
      m1_stream_answered "again$t" && break
      sleep 0.5
    done
    if [ "$(m1_stream_status "again$t")" = 200 ]; then
      ok=1
      break
    fi
    m1_stream_kill "$px"
    sleep 1
  done
  m1_fact m1-stream-limit "reopened_after_one_closed=$([ "$ok" = 1 ] && echo yes || echo no) tries=$((t + 1))"
  [ "$ok" = 1 ] || m1_bad m1-stream-limit "no stream could be opened within 15 tries after one was closed"
  # Close everything; none of the curls may be left.
  m1_stream_killall
  for ((i = 0; i < 10; i++)); do
    left=$(pgrep -u "$(id -u)" -f 'm1s-[A-Za-z0-9]+\.curlrc' | wc -l) || left=0
    [ "$left" = 0 ] && break
    sleep 1
  done
  m1_fact m1-stream-limit "curls_left=$left"
  [ "$left" = 0 ] || m1_bad m1-stream-limit "$left curl process(es) of the streams are still running after they were closed"
  m1_end
}

# ---------------------------------------------------------------------------
# m1-stream-orphan (last among the stream stages: it stops the sandbox, and resumes it at its end)
# ---------------------------------------------------------------------------
stage_m1_stream_orphan() {
  e2e_stage "m1-stream-orphan"
  m1_begin
  local id=$M1_ID pid conv so cursor ts f content ms note
  m1_poll 120 "no prompt run is in flight" m1_quiet "$id"
  m1_slow_prompt M1STREAM-LONG "a reply that a stop cuts off"
  pid=$M1_SPID
  conv=$M1_SCONV
  m1_poll 120 "the run is running" m1_run_is "$id" "$pid" running
  # A stream that opens in the middle of the reply: the text so far at offset 0, then the deltas.
  m1_stream_open "$id" o1 900
  so=$M1_STREAM_PID
  m1_stream_wait_open o1 25
  m1_poll 90 "the stream has 2 text_delta frames" m1_stream_has o1 text_delta 2
  m1_fact m1-stream-orphan "before_the_stop: $(m1_stream_summary o1)"
  # The cursor a client has from before the reply: just after the prompt event.
  m1_poll_events "$id" "$conv"
  ts=$(jq -r --arg p "$pid" '.events[] | select(.type == "prompt" and .id == $p) | .timestamp | tostring' "$work/secrets/m1-events.body")
  [ -n "$ts" ] || e2e_fail "the prompt event of $pid has no timestamp"
  cursor=$(m1_cursor_of "$ts" "$pid")
  e2e4_stopped "$id"
  m1_fact m1-stream-orphan "run_after_the_stop=$(m1_run_status "$id" "$pid")"
  [ "$(m1_run_status "$id" "$pid")" = interrupted ] || m1_bad m1-stream-orphan "the run is '$(m1_run_status "$id" "$pid")' after the disk stop, want interrupted"
  m1_poll 120 "the open stream sends the response event as final" m1_stream_final o1 "$conv"
  note=$(m1_stream_ended "$so" && echo ended || echo open)
  m1_fact m1-stream-orphan "after_the_stop: $(m1_stream_summary o1) stream=$note"
  f=$(m1_frames_of o1)
  m1_check m1-stream-orphan "the open stream: deltas applied by offset are the final content, is_streaming false, the message named" "$f" \
    --arg c "$conv" "$M1_JQ_DEFS"'. as $all | applyd([.[] | select(.type == "text_delta" and .conversationId == $c)]; true) as $r
      | $r.ok and ($r.bufs | length) == 1 and all($r.bufs | to_entries[]; . as $b
          | ([$all[] | select(.type == "event" and .event.id == $b.key)] | last) as $e
          | $e != null and $e.event.data.content == $b.value and $e.event.data.is_streaming == false and ($b.value | length) > 0
            and (($e.streamedMessageIds // []) | contains([$b.key])))'
  m1_check m1-stream-orphan "the final reply is the text stored so far: shorter than the whole answer" "$f" \
    --arg c "$conv" --arg t "$M1_LONG_TEXT" "$M1_JQ_DEFS"'[.[] | select(resp and .event.data.is_streaming == false)] | last | .event.data.content as $x
      | ($x | length) > 0 and ($x | length) < ($t | length) and ($t | startswith($x))'
  content=$(jq -r --arg c "$conv" "$M1_JQ_DEFS"'[.[] | select(resp and .event.data.is_streaming == false)] | last | .event.data.content' "$f")
  m1_stream_kill "$so"
  # GET /events says the same.
  m1_poll_events "$id" "$conv"
  m1_check m1-stream-orphan "GET /events: the response is final with the same content" "$work/secrets/m1-events.body" \
    --arg t "$content" '[.events[] | select(.type == "response" and (.id | endswith("-tools") | not))] | length == 1 and .[0].data.is_streaming == false and .[0].data.content == $t'
  m1_keep orphan-events "$work/secrets/m1-events.body"
  # A new stream from the old cursor sends the final event as well.
  m1_stream_open "$id" o2 120 "cursor=$cursor"
  m1_stream_wait_open o2 25
  m1_poll 60 "the new stream from the old cursor sends the final response" m1_stream_final o2 "$conv"
  m1_stream_kill "$M1_STREAM_PID"
  m1_check m1-stream-orphan "the new stream: the final response event has the same content" "$(m1_frames_of o2)" \
    --arg c "$conv" --arg t "$content" "$M1_JQ_DEFS"'[.[] | select(resp and .event.data.is_streaming == false)] | last | .event.data.content == $t'
  # The sandbox goes on for the stages after this one.
  ms=$(e2e5_resume "$id" '{}')
  e2e2_poll 90 e2e4_answers "$api_key" "$id" || e2e_fail "$id runs no commands within 90s of the resume"
  m1_fact m1-stream-orphan "resumed_in_ms=$ms"
  m1_stream_killall
  m1_end
}

# ---------------------------------------------------------------------------
# m1-steer
# ---------------------------------------------------------------------------
m1_streaming() { # ID CONV: a response of the conversation is streaming text now
  m1_events_ok "$1" "conversation=$2&sort=asc&limit=200" &&
    jq -e '[.events[] | select(.type == "response" and (.id | endswith("-tools") | not) and .data.is_streaming == true and (.data.content | length) > 0)] | length >= 1' \
      "$work/secrets/m1-events.body" >/dev/null
}

stage_m1_steer() {
  e2e_stage "m1-steer"
  m1_begin
  local id=$M1_ID rc=0 pid conv rec0 mode native code
  rec0=$(m1_recn)
  m1_prompt 60 --new --detach "M1STEER-BASE a long answer that a steer will interrupt" || rc=$?
  [ "$rc" = 0 ] || e2e_fail "the prompt was not accepted: exit $rc"
  pid=$(m1_queued promptId)
  conv=$(m1_queued conversationId)
  [ -n "$pid" ] && [ -n "$conv" ] || e2e_fail "no queued line"
  # OpenCode prints a text part only when it is whole: a streaming event may never be visible, so only the run's
  # running is awaited, and whether a streaming event was seen is a fact.
  m1_poll 120 "the run is running" m1_run_is "$id" "$pid" running
  sleep 3
  m1_fact m1-steer "streaming_event_seen_before_steer=$(m1_streaming "$id" "$conv" && echo yes || echo no)"
  rc=0
  m1_cli 60 steer "$id" --convo "$conv" --json "M1STEER-FOLLOW please also say the word pineapple" || rc=$?
  [ "$rc" = 0 ] || m1_bad m1-steer "bbraft steer during the run exited $rc"
  mode=$(jq -Rr 'fromjson? | select(type == "object" and .event == "steered") | .mode' "$M1_CALL" | head -n 1)
  native=$(jq -Rr 'fromjson? | select(type == "object" and .event == "steered") | .native' "$M1_CALL" | head -n 1)
  m1_fact m1-steer "steer_mode=${mode:-none} native=${native:-none}"
  [ "$mode" = fallback ] && [ "$native" = false ] || m1_bad m1-steer "the steer answered mode '$mode' native '$native', want fallback and false (OpenCode has no native steer)"
  m1_poll 300 "the run ends finished after the steer" m1_run_is "$id" "$pid" finished
  [ "$(m1_req "$rec0" M1STEER-FOLLOW M1STEER-BASE)" -ge 1 ] ||
    m1_bad m1-steer "no request holds both the steer text and the original prompt"
  m1_fact m1-steer "requests_with_steer_and_original_prompt=$(m1_req "$rec0" M1STEER-FOLLOW M1STEER-BASE)"
  m1_all_events "$id" "conversation=$conv"
  m1_keep steer-events "$work/secrets/m1-events.body"
  m1_jq m1-steer "a steer event with mode fallback" "$work/secrets/m1-events.body" \
    '[.events[] | select(.type == "steer")] | length >= 1 and .[0].data.mode == "fallback" and .[0].data.native == false'
  m1_jq m1-steer "the run's final answer is the one after the steer" "$work/secrets/m1-events.body" \
    '[.events[] | select(.type == "response" and (.id | endswith("-tools") | not)) | .data.content] | join(" ") | contains("The steer arrived")'
  # No run is running now: a steer is refused. More than 5 s after the end, so that it is no late turn.
  sleep 8
  printf '%s' "$(jq -cn --arg c "$conv" '{message: "M1STEER-NONE there is nothing to steer", conversation: $c}')" >"$work/secrets/m1-steer-none.json"
  code=$(m1_api m1-steer-none POST "/sandboxes/$id/steer" "$work/secrets/m1-steer-none.json")
  m1_fact m1-steer "steer_without_a_run_status=$code reason=$(jq -r '.error.details.reason // "none"' "$work/secrets/m1-steer-none.body" 2>/dev/null)"
  [ "$code" = 409 ] || m1_bad m1-steer "a steer with no running run answered HTTP $code, want 409"
  m1_jq m1-steer "the refusal is no_running_turn" "$work/secrets/m1-steer-none.body" \
    '(.code // .error.code) == "no_running_turn" and .error.details.reason != null'
  m1_end
}

# ---------------------------------------------------------------------------
# m1-interrupt
# ---------------------------------------------------------------------------
stage_m1_interrupt() {
  e2e_stage "m1-interrupt"
  m1_begin
  local id=$M1_ID rc=0 pa pb conv
  m1_prompt 60 --new --detach "M1STALL first stalled prompt" || rc=$?
  [ "$rc" = 0 ] || e2e_fail "the prompt was not accepted: exit $rc"
  pa=$(m1_queued promptId)
  conv=$(m1_queued conversationId)
  [ -n "$pa" ] && [ -n "$conv" ] || e2e_fail "no queued line"
  m1_state_set conv_interrupt "$conv"
  m1_poll 120 "the run is running" m1_run_is "$id" "$pa" running
  rc=0
  m1_cli 60 interrupt "$id" --convo "$conv" --json || rc=$?
  [ "$rc" = 0 ] || m1_bad m1-interrupt "bbraft interrupt exited $rc"
  m1_poll 120 "the run ends interrupted" m1_run_is "$id" "$pa" interrupted
  m1_poll 60 "the sandbox goes idle" m1_state_is "$id" idle
  m1_fact m1-interrupt "first_run=interrupted sandbox=idle"
  # A prompt queued behind a stalled one still runs after the interrupt.
  rc=0
  m1_prompt 60 --resume "$conv" --detach "M1STALL second stalled prompt" || rc=$?
  [ "$rc" = 0 ] || e2e_fail "the second stalled prompt was not accepted: exit $rc"
  pa=$(m1_queued promptId)
  m1_poll 120 "the second stalled run is running" m1_run_is "$id" "$pa" running
  rc=0
  m1_prompt 60 --resume "$conv" --detach "M1AFTER the prompt that waits behind the stalled one" || rc=$?
  [ "$rc" = 0 ] || e2e_fail "the queued prompt was not accepted: exit $rc"
  pb=$(m1_queued promptId)
  m1_fact m1-interrupt "queued_prompt_status_while_waiting=$(m1_run_status "$id" "$pb")"
  [ "$(m1_run_status "$id" "$pb")" != finished ] || m1_bad m1-interrupt "the queued prompt finished before the one in front of it"
  rc=0
  m1_cli 60 interrupt "$id" --convo "$conv" --json || rc=$?
  [ "$rc" = 0 ] || m1_bad m1-interrupt "the second bbraft interrupt exited $rc"
  m1_poll 120 "the stalled run ends interrupted" m1_run_is "$id" "$pa" interrupted
  m1_poll 180 "the queued prompt runs and finishes" m1_run_is "$id" "$pb" finished
  m1_poll 60 "the sandbox ends idle" m1_state_is "$id" idle
  m1_all_events "$id" "conversation=$conv"
  m1_keep interrupt-events "$work/secrets/m1-events.body"
  m1_jq m1-interrupt "the events show the two interrupted prompts and the finished one" "$work/secrets/m1-events.body" \
    '[.events[] | select(.type == "prompt") | .data.status] | (map(select(. == "interrupted")) | length) == 2 and (map(select(. == "finished")) | length) == 1'
  m1_end
}
m1_state_is() { [ "$(e2e5_state "$1")" = "$2" ]; } # ID STATE

# ---------------------------------------------------------------------------
# m1-stop-resume
# ---------------------------------------------------------------------------
# m1_diag_run ID PROMPT_ID: what the database says about a run that did not go on: the run, its command, the runner.
m1_diag_run() {
  echo "DIAG prompt run (status, created, started, ended, boot_id, restart_seq, error):"
  e2e2_sql "SELECT status, created_at, started_at, ended_at, boot_id, restart_seq, left(error, 200) FROM public.prompt_runs WHERE id=:'p'" -v p="$2" | e2e_redact || true
  echo "DIAG agent_commands rows of the sandbox (id, kind, state, attempts, delivered_boot_id, next_attempt_at, error):"
  e2e2_sql "SELECT id, kind, state, attempts, delivered_boot_id, next_attempt_at, left(error, 200) FROM public.agent_commands WHERE sandbox_id=:'id' ORDER BY seq DESC LIMIT 6" -v id="$1" | e2e_redact || true
  echo "DIAG runner (boot_id, hello_at, acked_seq, outbox_last_seq, now):"
  e2e2_sql "SELECT boot_id, hello_at, acked_seq, outbox_last_seq, now() FROM public.agent_runners WHERE sandbox_id=:'id'" -v id="$1" | e2e_redact || true
}

stage_m1_stop_resume() {
  e2e_stage "m1-stop-resume"
  m1_begin
  local id=$M1_ID rc=0 conv rec0 boot0 boot1 boot2 size ms pa pb conv2
  # A finished conversation of its own.
  m1_prompt 300 --new "M1TEXT-before-stop the words that must survive the stop" || rc=$?
  [ "$rc" = 0 ] || e2e_fail "the first prompt did not finish: exit $rc"
  conv=$(m1_queued conversationId)
  [ -n "$conv" ] || e2e_fail "no conversation id"
  boot0=$(e2e5_boot_id "$id")
  [ -n "$boot0" ] || e2e_fail "no boot id"
  boot1=$boot0
  if [ "$M1_MEM_ON" = 1 ]; then
    # The memory stop and resume: the very processes (the mock, the agent server) go on.
    size=$(e2e5_suspend "$id")
    ms=$(e2e5_resume "$id" '{}')
    e2e2_poll 90 e2e4_answers "$api_key" "$id" || e2e_fail "$id runs no commands within 90s of the resume"
    boot1=$(e2e5_boot_id "$id")
    m1_fact m1-stop-resume "memory_stop_bytes=$size memory_resume_ms=$ms boot_before=${boot0:0:8} boot_after=${boot1:0:8}"
    [ "$boot1" = "$boot0" ] || m1_bad m1-stop-resume "the boot id changed over a memory stop and resume"
    e2e5_mem "$id"
    m1_jq m1-stop-resume "the resume restored from memory" "$work/secrets/p5-mem.body" '.lastResume.restoredFrom == "memory"'
    rec0=$(m1_recn)
    rc=0
    m1_cli 300 prompt "$id" --provider opencode --model "$M1_MODEL" --json "M1TEXT-after-memory-resume do you remember?" || rc=$?
    [ "$rc" = 0 ] || { m1_bad m1-stop-resume "the prompt after the memory resume did not finish: exit $rc"; m1_end; }
    conv2=$(m1_queued conversationId)
    [ "$conv2" = "$conv" ] || m1_bad m1-stop-resume "the prompt without flags used conversation '$conv2' after the resume, want $conv"
    [ "$(m1_req "$rec0" M1TEXT-after-memory-resume M1TEXT-before-stop)" -ge 1 ] ||
      m1_bad m1-stop-resume "the mock's request after the memory resume does not hold the earlier messages"
  else
    m1_fact m1-stop-resume "memory=off (node without memory snapshots): the memory stop and resume half is skipped"
  fi
  # The disk stop: a run running, a prompt queued behind it.
  rc=0
  m1_prompt 60 --resume "$conv" --detach "M1STALL a run that the stop interrupts" || rc=$?
  [ "$rc" = 0 ] || e2e_fail "the stalled prompt was not accepted: exit $rc"
  pa=$(m1_queued promptId)
  m1_poll 120 "the stalled run is running" m1_run_is "$id" "$pa" running
  rc=0
  m1_prompt 60 --resume "$conv" --detach "M1TEXT-queued-over-the-stop runs after the boot" || rc=$?
  [ "$rc" = 0 ] || e2e_fail "the queued prompt was not accepted: exit $rc"
  pb=$(m1_queued promptId)
  m1_fact m1-stop-resume "before_the_disk_stop run=$(m1_run_status "$id" "$pa") queued=$(m1_run_status "$id" "$pb")"
  e2e4_stopped "$id"
  m1_fact m1-stop-resume "after_the_disk_stop run=$(m1_run_status "$id" "$pa") queued=$(m1_run_status "$id" "$pb")"
  [ "$(m1_run_status "$id" "$pa")" = interrupted ] || m1_bad m1-stop-resume "the running run is '$(m1_run_status "$id" "$pa")' after the disk stop, want interrupted"
  [ "$(m1_run_status "$id" "$pb")" = queued ] || m1_bad m1-stop-resume "the queued prompt is '$(m1_run_status "$id" "$pb")' after the disk stop, want queued"
  ms=$(e2e5_resume "$id" '{}')
  e2e2_poll 90 e2e4_answers "$api_key" "$id" || e2e_fail "$id runs no commands within 90s of the disk resume"
  boot2=$(e2e5_boot_id "$id")
  m1_fact m1-stop-resume "disk_resume_ms=$ms boot_after_disk=${boot2:0:8}"
  [ "$boot2" != "$boot1" ] || m1_bad m1-stop-resume "the boot id did not change over a disk stop and resume"
  m1_say "wait: the prompt queued over the stop runs after the boot (up to 300s)"
  e2e2_poll 300 m1_run_is "$id" "$pb" finished || {
    m1_diag_run "$id" "$pb"
    e2e_fail "the prompt queued over the stop never ran after the boot (status '$(m1_run_status "$id" "$pb")')"
  }
  [ "$(m1_run_status "$id" "$pa")" = interrupted ] || m1_bad m1-stop-resume "the interrupted run changed its end after the boot: '$(m1_run_status "$id" "$pa")'"
  m1_get m1-convs "/sandboxes/$id/conversations"
  m1_jq m1-stop-resume "the conversation survived both stops" "$work/secrets/m1-convs.body" \
    '[.conversations[] | select(.id == $c)] | length == 1 and .[0].prompts >= $n' --arg c "$conv" --argjson n "$([ "$M1_MEM_ON" = 1 ] && echo 4 || echo 3)"
  m1_poll 60 "the sandbox ends idle" m1_state_is "$id" idle
  m1_end
}

# ---------------------------------------------------------------------------
# m1-fork
# ---------------------------------------------------------------------------
stage_m1_fork() {
  e2e_stage "m1-fork"
  m1_begin
  local id=$M1_ID conv rec0 rc=0 fork pid st first="" now_status denied
  m1_ensure_conv1
  conv=$M1_CONV1
  m1_in sync
  rec0=$(m1_recn)
  printf '%s' '{}' >"$work/secrets/m1-fork.json"
  st=$(m1_api m1-fork POST "/sandboxes/$id/fork" "$work/secrets/m1-fork.json")
  [ "$st" = 202 ] || e2e_fail "fork of $id: HTTP $st: $(head -c 300 "$work/secrets/m1-fork.body" | e2e_redact)"
  fork=$(jq -r '.sandbox.id // .id // empty' "$work/secrets/m1-fork.body")
  [[ $fork == bx_* ]] || e2e_fail "the fork answer has no bx_ id"
  e2e_ids+=("$fork")
  m1_fact m1-fork "fork=$fork source=$id"
  # Before the fork is ready: its history is empty, and a prompt with the source's conversation is accepted.
  m1_events "$fork"
  m1_jq m1-fork "the fork's history starts empty" "$work/secrets/m1-events.body" '.events | length == 0'
  now_status=$(e2e5_state "$fork")
  m1_fact m1-fork "fork_state_at_the_prompt=$now_status"
  case $now_status in
    ready | idle | running) m1_bad m1-fork "the fork was already '$now_status' when the prompt went out: the window before its hello was missed" ;;
  esac
  M1_TARGET=$fork
  m1_prompt 60 --resume "$conv" --detach "M1TEXT-fork keep going in the copy" || rc=$?
  if [ "$rc" != 0 ]; then
    m1_bad m1-fork "the prompt to the fork before it was ready was refused: exit $rc ($(e2e_redact <"$M1_CALL" | head -c 300))"
    M1_TARGET=""
    e2e2_delete "$fork"
    m1_end
  fi
  pid=$(m1_queued promptId)
  m1_fact m1-fork "prompt=$pid status_when_accepted=$(m1_run_status "$fork" "$pid")"
  e2e4_up "$api_key" "$fork"
  m1_poll 300 "the prompt runs after the fork's hello and finishes" m1_run_is "$fork" "$pid" finished
  M1_TARGET=$fork
  [ "$(m1_req "$rec0" M1TEXT-fork M1PROMPT)" -ge 1 ] ||
    m1_bad m1-fork "no request in the fork holds the source's first prompt: the transcript was not continued"
  M1_TARGET=""
  m1_all_events "$fork"
  m1_keep fork-events "$work/secrets/m1-events.body"
  m1_jq m1-fork "the fork's history holds only its own prompt" "$work/secrets/m1-events.body" \
    '[.events[] | select(.type == "prompt")] | length == 1 and .[0].id == $p and .[0].conversationId == $c' --arg p "$pid" --arg c "$conv"
  m1_get m1-convs "/sandboxes/$fork/conversations"
  m1_jq m1-fork "the fork lists the copied conversation" "$work/secrets/m1-convs.body" \
    '[.conversations[] | select(.id == $c)] | length == 1' --arg c "$conv"
  denied=$(e2e4_in "$api_key" "$fork" bash -c 'printf "%s" "${BBRAFT_AGENTS_DENY-unset}"')
  m1_fact m1-fork "fork_env_BBRAFT_AGENTS_DENY=$denied"
  [ "$denied" = "$(m1_state_get deny_env_main)" ] ||
    m1_bad m1-fork "the fork's BBRAFT_AGENTS_DENY is '$denied', not what the source's was ('$(m1_state_get deny_env_main)')"
  M1_TARGET=$fork
  m1_g 180 noclaude
  M1_TARGET=""
  e2e2_delete "$fork"
  m1_end
}

# ---------------------------------------------------------------------------
# m1-deny
# ---------------------------------------------------------------------------
stage_m1_deny() {
  e2e_stage "m1-deny"
  m1_begin
  local id=$M1_ID rc=0 pid conv out
  # Nothing is sent unless the stub that refuses the claude install is in place.
  m1_g 60 denycheck
  [ "$M1_FAILS" = 0 ] || e2e_fail "the claude stub is not in place: the claude prompt is NOT sent"
  m1_cli 120 prompt "$id" --provider claude --new --json "M1DENY this prompt must fail at once" || rc=$?
  out=$(e2e_redact <"$M1_CALL")
  [ "$rc" != 0 ] || m1_bad m1-deny "the prompt for claude ended with exit 0"
  grep -q "the claude harness is disabled in this sandbox" <<<"$out" ||
    m1_bad m1-deny "the CLI's output lacks 'the claude harness is disabled in this sandbox': $(head -c 300 <<<"$out" | tr '\n' ' ')"
  pid=$(m1_queued promptId)
  conv=$(m1_queued conversationId)
  if [ -n "$pid" ]; then
    m1_get m1-run "/sandboxes/$id/prompts/$pid"
    m1_jq m1-deny "the run is failed" "$work/secrets/m1-run.body" '.promptRun.status == "failed"'
    m1_all_events "$id" "conversation=$conv"
    m1_jq m1-deny "the prompt event says why" "$work/secrets/m1-events.body" \
      '[.events[] | select(.type == "prompt" and .id == $p)] | length == 1 and .[0].data.status == "failed"
         and (.[0].data.error | contains("the claude harness is disabled in this sandbox"))' --arg p "$pid"
  else
    m1_bad m1-deny "the CLI printed no queued line"
  fi
  m1_g 60 denycheck
  out=$(m1_in bash -c 'if command -v claude >/dev/null 2>&1 || [ -e "$HOME/.local/bin/claude" ] || [ -e /tmp/m1-claude-install-attempted ]; then echo hit; else echo clean; fi')
  [ "$out" = clean ] || m1_bad m1-deny "something of claude is installed or its install was tried"
  m1_fact m1-deny "exit=$rc"
  m1_end
}

# ---------------------------------------------------------------------------
# no-claude: the guard (always run).
# ---------------------------------------------------------------------------
m1_claude_hosts() { # the hosts of claude and anthropic, put together so that this file does not match itself
  local a=clau b=de c=anthr d=opic
  printf '%s%s\\.(ai|com)|%s%s\\.com|@%s%s-ai' "$a" "$b" "$c" "$d" "$c" "$d"
}

stage_m1_no_claude() {
  e2e_stage "no-claude"
  m1_begin
  local pat journal=$work/secrets/m1-node-journal.txt found
  if [ -n "$M1_ID" ] && [ "$(e2e2_sql "SELECT count(*) FROM public.sandboxes WHERE id=:'id' AND deleted_at IS NULL" -v id="$M1_ID")" = 1 ] &&
    [ "$(e2e5_state "$M1_ID")" != archived ]; then
    m1_g 180 noclaude
  else
    m1_bad no-claude "the main sandbox is not running: the guard could not look inside it"
  fi
  # The host: this run's logs and the node's journal never name the hosts either.
  pat=$(m1_claude_hosts)
  e2e_priv journalctl --no-pager -u "${_e2e_node_service:?}" >"$journal" 2>/dev/null || true
  found=$(grep -rlE "$pat" "$work/logs" "$journal" 2>/dev/null | sed "s|^$work/||" | sort -u | tr '\n' ' ' || true)
  m1_fact no-claude "host_files_naming_the_hosts=${found:-none}"
  [ -z "$found" ] || m1_bad no-claude "a host log names the claude or anthropic hosts: $found"
  if [ "$M1_FAILS" != 0 ]; then
    echo "!!! NO-CLAUDE GUARD HIT: Claude Code (or a request for it) was found; this run is void !!!"
  fi
  m1_end
}

# ---------------------------------------------------------------------------
# m2-pool-agents (Phase 6, B5p): harnesses preinstalled in warm-pool VMs
# (-pool.agents). Its own block; the settings it changes are put back by
# m2-pool-agents-restore, an always-run stage.
#
# The server is restarted with -pool.agents pi,opencode and a pool of one
# default VM. Waits for a ready pool VM (its row says agents=opencode,pi, so it
# was installed before it was ready), creates a sandbox that takes it, checks
# pi and opencode are there as the sandbox user before any prompt, prompts with
# pi and records the time to the first event (no install tool call may show
# in the conversation), then shows the deny guard: a server started with
# BBRAFT_AGENTS_DENY=claude and -pool.agents claude exits at once, naming the
# provider and the variable. Claude is never installed here: that start is the
# api role (it installs nothing), with no pool size, and only in the failing
# form; the deny is never unset for it.
# ---------------------------------------------------------------------------
E2E3_SERVER_FLAGS+=(-pool.agents -pool.agents-timeout) # the preflight asks the built server for them
M2_POOL_AGENTS=""         # -pool.agents of the servers this run starts; empty leaves the flag out
M2_POOL_AGENTS_SET=pi,opencode
M2_POOL_READY_S=900       # a pool VM with its installs is ready within
M2_FIRST_EVENT_S=120      # the first event of a prompt arrives within
eval "$(declare -f e2e3_server_flags | sed '1s/^e2e3_server_flags/m2_server_flags_prev/')"
e2e3_server_flags() {
  m2_server_flags_prev
  [ -z "$M2_POOL_AGENTS" ] || e2e3_flags+=(-pool.agents "$M2_POOL_AGENTS")
}

# m2_pool_ready_n: ready pool VMs of the pooled type that were installed with the pool's set.
m2_pool_ready_n() {
  e2e2_sql "SELECT count(*) FROM public.pool_vms WHERE state='ready' AND machine_type=:'t' AND agents=:'a'" \
    -v t="$E2E5_POOL_TYPE" -v a="opencode,pi"
}
m2_pool_ready() { [ "$(m2_pool_ready_n)" -ge 1 ]; }

stage_m2_pool_agents() {
  e2e_stage "m2-pool-agents"
  m1_begin
  local id row t0 t1 conv pid ms st n
  # Settings first: a pool of one, with the harnesses, and the servers with the machine's deny list in their own
  # environment (the second guard: the pool passes it on to the install commands). The marker tells the restore
  # stage to put them back.
  : >"$work/p5/m2.changed"
  M2_POOL_AGENTS=$M2_POOL_AGENTS_SET
  E2E5_POOL_SIZE="$E2E5_POOL_TYPE=1"
  export BBRAFT_AGENTS_DENY=$M1_DENY
  e2e5_reflag api lifecycle
  m2_server_deny_fact
  t0=$(date +%s)
  m1_poll "$M2_POOL_READY_S" "a ready pool VM with pi and opencode installed" m2_pool_ready
  m1_fact m2-pool-agents "pool_vm_ready_after_s=$(($(date +%s) - t0)) agents=opencode,pi"
  row=$(e2e2_sql "SELECT id FROM public.pool_vms WHERE state='ready' AND agents='opencode,pi' ORDER BY ready_at LIMIT 1")
  [[ $row == bx_* ]] || e2e_fail "no ready pool VM id"
  # A sandbox that takes it (the deny of every sandbox of the run is kept).
  id=$(e2e5_new m2 "$M1_TYPE" "$(jq -cn --arg d "$M1_DENY" '{ttlSeconds: 7200, env: {BBRAFT_AGENTS_DENY: $d}}')")
  [[ $id == bx_* ]] || e2e_fail "no sandbox id"
  [ "$id" = "$row" ] || m1_bad m2-pool-agents "the sandbox $id is not the ready pool VM $row: it did not take it"
  # The id equal to the ready pool VM's proves the take. The provision job drops a taken row once it has assigned
  # the VM, so the row is "taken" or gone; what must never remain is a creating or ready row with this id.
  [ "$(e2e2_sql "SELECT count(*) FROM public.pool_vms WHERE id=:'id' AND state IN ('creating', 'ready')" -v id="$id")" = 0 ] ||
    m1_bad m2-pool-agents "a creating or ready pool row of $id remains after the take"
  m1_fact m2-pool-agents "pool_row_after_take=$(e2e2_sql "SELECT coalesce(string_agg(state, ','), 'none') FROM public.pool_vms WHERE id=:'id'" -v id="$id")"
  M1_TARGET=$id
  # Before any prompt: both harnesses are there, as the sandbox user.
  # Where the agent server looks for them (internal/agentrunner: pi in ~/.local/bin, opencode in ~/.opencode/bin);
  # the pinned installers put them there, and opencode is not on the login PATH.
  m1_x 60 bash -c 'test -x "$HOME/.local/bin/pi" && test -x "$HOME/.opencode/bin/opencode"' ||
    m1_bad m2-pool-agents "pi (~/.local/bin/pi) and opencode (~/.opencode/bin/opencode) are not both executable before any prompt"
  m1_fact m2-pool-agents "installed_before_prompt=$(m1_in bash -c 'for f in "$HOME/.local/bin/pi" "$HOME/.opencode/bin/opencode"; do if [ -x "$f" ]; then printf "%s=yes " "${f#"$HOME"/}"; else printf "%s=no " "${f#"$HOME"/}"; fi; done' | cut -c1-200)"
  # The kit and the mock (as m1-prepare does), then a prompt with pi.
  BBRAFT_API_KEY=$api_key "$B" push "$id" "$M1_OUT/kit" --to "$M1_GUEST" >"$work/logs/m2-push.out" 2>&1 ||
    e2e_fail "push the kit: $(tail -c 300 "$work/logs/m2-push.out" | e2e_redact)"
  m1_x 60 chmod +x "$M1_GUEST/llmmock" "$M1_GUEST/m1g.sh" "$M1_GUEST/m0drive.py" "$M1_GUEST/m1sleep.py" || e2e_fail "chmod in the sandbox"
  m1_g 400 prepare
  m1_g 60 prepare-pi
  [ "$M1_FAILS" = 0 ] || e2e_fail "the set-up inside the sandbox failed: see the M1FAIL lines above"
  t0=$(date +%s%N)
  m1_cli 60 prompt "$id" --provider pi --model "$M1_MODEL" --json --new --detach "M1PROMPT say hello." ||
    e2e_fail "the prompt was not accepted"
  pid=$(m1_queued promptId)
  conv=$(m1_queued conversationId)
  [ -n "$pid" ] && [ -n "$conv" ] || e2e_fail "no queued line"
  n=0
  while [ "$n" = 0 ]; do
    t1=$(date +%s%N)
    [ $(((t1 - t0) / 1000000000)) -lt "$M2_FIRST_EVENT_S" ] || e2e_fail "no event within ${M2_FIRST_EVENT_S}s of the prompt"
    m1_events "$id" "conversation=$conv&sort=asc&limit=200"
    n=$(jq -r '.events | length' "$work/secrets/m1-events.body")
    [ "$n" != 0 ] || sleep 0.5
  done
  ms=$(((t1 - t0) / 1000000))
  m1_fact m2-pool-agents "first_event_ms=$ms events=$n"
  # The turn ends (finished or failed: the mock's answer is not the point), and nothing in it installed anything.
  for ((n = 0; n < 300; n++)); do
    st=$(m1_run_status "$id" "$pid")
    case $st in finished | failed | interrupted) break ;; esac
    sleep 1
  done
  m1_fact m2-pool-agents "run_status=$st"
  m1_all_events "$id" "conversation=$conv"
  m1_jq m2-pool-agents "no install tool call in the conversation" "$work/secrets/m1-events.body" \
    '[.events[] | select(.type == "response") | .data.tools[]? | .use.name | ascii_downcase | select(. == "install")] | length == 0'
  # The deny guard: the failing form only.
  m2_deny_guard
  M1_TARGET=""
  # The refill of the taken slot boots and installs too: wait for it before the restore stops the servers, so that
  # no row is left creating under a killed lifecycle.
  t0=$(date +%s)
  m1_poll "$M2_POOL_READY_S" "the pool refilled with a new VM that has its installs" m2_pool_ready
  m1_fact m2-pool-agents "refill_ready_after_s=$(($(date +%s) - t0))"
  m1_end
}

# m2_server_deny_fact: the api and lifecycle processes run with BBRAFT_AGENTS_DENY in their own environment, which
# the pool hands to every install command (unit-tested: the install request carries it and nothing else). Their
# environment is read from /proc; only the variable's name and whether its value is the run's deny list are printed.
m2_server_deny_fact() {
  local role pid seen
  e2e3_roles_load
  for role in api lifecycle; do
    pid=$(e2e3_role_procs "$role" | head -n 1)
    [ -n "$pid" ] || { m1_bad m2-pool-agents "no $role process"; continue; }
    seen=$(tr '\0' '\n' <"/proc/$pid/environ" 2>/dev/null | grep -c "^BBRAFT_AGENTS_DENY=$M1_DENY\$" || true)
    m1_fact m2-pool-agents "server_${role}_has_BBRAFT_AGENTS_DENY=$([ "$seen" = 1 ] && echo yes || echo no)"
    [ "$seen" = 1 ] || m1_bad m2-pool-agents "the $role process does not have BBRAFT_AGENTS_DENY=$M1_DENY in its environment"
  done
}

# m2_deny_guard: a server started with BBRAFT_AGENTS_DENY=claude and -pool.agents claude exits non-zero at once
# with an error that names the provider and the variable. It is the api role with no pool size: it installs nothing
# even if the guard did not hold (and the guard not holding fails the stage).
m2_deny_guard() {
  local out=$work/logs/m2-deny.out rc=0
  e2e3_server_flags
  env BBRAFT_AGENTS_DENY=claude timeout 30 "$repo/bin/bbraft-server" -roles api "${e2e3_flags[@]}" \
    -pool.size "$E2E5_POOL_TYPE=0" -pool.agents claude >"$out" 2>&1 || rc=$?
  m1_fact m2-pool-agents "deny_guard_exit=$rc output=$(head -c 300 "$out" | tr '\n' '|' | e2e_redact)"
  if [ "$rc" = 0 ] || [ "$rc" = 124 ]; then
    m1_bad m2-pool-agents "the server did not refuse to start with -pool.agents claude and BBRAFT_AGENTS_DENY=claude (exit $rc)"
  fi
  grep -q 'BBRAFT_AGENTS_DENY' "$out" && grep -q 'claude' "$out" ||
    m1_bad m2-pool-agents "the refusal does not name the provider and the variable"
}

# m2-pool-agents-restore (always run, silent when the stage did not run): the pool and the flags as the run had
# them (no pool, no -pool.agents), the surplus pool VMs deleted.
m2_no_creating() { [ "$(e2e2_sql "SELECT count(*) FROM public.pool_vms WHERE state='creating'")" = 0 ]; }
stage_m2_pool_agents_restore() {
  [ -f "$work/p5/m2.changed" ] || return 0
  e2e_stage "m2-pool-agents-restore"
  M2_POOL_AGENTS=""
  # A refill may be mid-install (the stage can have failed early): the restart of the drain would leave its row
  # creating until the lease runs out. Let it end first.
  e2e2_poll "$M2_POOL_READY_S" m2_no_creating || echo "a pool row is still creating after ${M2_POOL_READY_S}s; draining anyway"
  e2e5_drain
  rm -f "$work/p5/m2.changed"
  # BBRAFT_AGENTS_DENY stays exported: every server this run starts has the machine's deny list.
  echo "the pool is 0 again and the servers run without -pool.agents"
  e2e_pass
}

# m4-proxy and m4-proxy-restore (Phase 6, M4): the harnesses through the AI credentials proxy.
# shellcheck source=deploy/dev/e2e-p6-m4.sh
source "$m1_here/e2e-p6-m4.sh"

# m5-desktop (Phase 6, M5): the desktop, the browser-only view, the recorder and computer use in every harness.
# shellcheck source=deploy/dev/e2e-p6-m5.sh
source "$m1_here/e2e-p6-m5.sh"

# m6-stream (Phase 6, M6): the desktop video stream through the real edge and the real viewer page.
# shellcheck source=deploy/dev/e2e-p6-m6.sh
source "$m1_here/e2e-p6-m6.sh"

# m7-parallel (Phase 6, M7): the recipe "many agents in parallel".
# shellcheck source=deploy/dev/e2e-p6-m7.sh
source "$m1_here/e2e-p6-m7.sh"

# ---------------------------------------------------------------------------
# m1-cleanup (always run): every sandbox deleted, the node from its own unit.
# ---------------------------------------------------------------------------
stage_m1_cleanup() {
  e2e_stage "m1-cleanup"
  local id list=$work/secrets/m1-list.json
  "$B" list --all --json >"$list" || e2e_fail "bbraft list"
  for id in $(jq -r '.sandboxes[]?.id' "$list"); do
    e2e2_delete "$id"
  done
  "$B" list --all --json >"$list" || e2e_fail "bbraft list"
  e2e_jq '(.sandboxes | length) == 0' "$list" || e2e_fail "sandboxes are left"
  echo "every sandbox is deleted"
  e2e_pass
}

# ---------------------------------------------------------------------------
# m1-summary (always run): the facts decoded, the fixtures cut into files.
# ---------------------------------------------------------------------------
stage_m1_summary() {
  e2e_stage "m1-summary"
  local n decoded=$M1_OUT/decoded.txt
  python3 -I - "$M1_LOG" "$decoded" "$M1_OUT/facts.tsv" "$M1_OUT/facts.json" <<'M1KIT_DECODE'
import json
import sys

log, decoded, tsv, js = sys.argv[1:5]
out = []
for line in open(log, encoding="utf-8", errors="replace"):
    if line.startswith("{"):
        try:
            frame = json.loads(line)
        except ValueError:
            frame = None
        if isinstance(frame, dict) and "type" in frame:
            if frame.get("type") == "stdout" and isinstance(frame.get("data"), str):
                out.append(frame["data"])
            continue
    out.append(line)
text = "".join(out)
with open(decoded, "w", encoding="utf-8") as f:
    f.write(text)
facts, rows = {}, []
for line in text.splitlines():
    parts = line.split(" ", 2)
    if len(parts) < 3 or parts[0] not in ("M0", "M1"):
        continue
    h, kv = parts[1], parts[2]
    key, sep, value = kv.partition("=")
    if not sep:
        key, value = "note", kv
    rows.append("%s\t%s\t%s" % (h, key, value.replace("\t", " ")))
    facts.setdefault(h, {})[key] = value
with open(tsv, "w", encoding="utf-8") as f:
    f.write("\n".join(rows) + ("\n" if rows else ""))
with open(js, "w", encoding="utf-8") as f:
    json.dump(facts, f, indent=1, sort_keys=True)
print("facts: %d rows for %d stages and harnesses in %s and %s" % (len(rows), len(facts), tsv, js))
M1KIT_DECODE
  python3 -I - "$decoded" "$M1_OUT/fixtures" <<'M1KIT_EXTRACT'
import base64
import gzip
import os
import re
import sys

log, outdir = sys.argv[1], sys.argv[2]
os.makedirs(outdir, exist_ok=True)
cur, body, n, total = None, [], 0, 0
for line in open(log, encoding="utf-8", errors="replace"):
    line = line.rstrip("\n")
    m = re.match(r"=== FIXTURE (\S+) BEGIN$", line)
    if m:
        cur, body = m.group(1), []
        continue
    if cur is not None and re.match(r"=== FIXTURE \S+ END$", line):
        enc = "raw"
        if body and body[0].startswith("#M0-ENCODING "):
            enc = body[0].split()[1]
            body = body[1:]
        try:
            if enc == "gzip+base64":
                data = gzip.decompress(base64.b64decode("".join(body)))
            else:
                data = ("\n".join(body) + ("\n" if body else "")).encode()
        except Exception as e:  # a cut or damaged fixture is reported, not fatal
            data = ("fixture could not be decoded: %r\n" % (e,)).encode()
        with open(os.path.join(outdir, cur.replace("/", "__")), "wb") as f:
            f.write(data)
        n += 1
        total += len(data)
        cur = None
        continue
    if cur is not None:
        body.append(line)
print("fixtures written: %d files, %d bytes, in %s" % (n, total, outdir))
M1KIT_EXTRACT
  echo "=== M1 SUMMARY BEGIN"
  grep -E '^M[01] ' "$decoded" | sort -s -k2,2 || true
  echo "=== M1 SUMMARY END"
  n=$(grep -c '^M1FAIL ' "$decoded" || true)
  echo "M1FAIL lines: $n"
  grep '^M1FAIL ' "$decoded" || true
  echo "INFO m1: the log, the facts and the decoded fixtures are in $M1_OUT"
  e2e_pass
}

# ---------------------------------------------------------------------------
# secret-scan (always run): as in e2e-p4.sh, with the dummy key, plus the runner token's shape.
# ---------------------------------------------------------------------------
stage_m1_secret_scan() {
  e2e_stage "secret-scan"
  local journal=$work/secrets/node-journal.txt found n shaped own
  local -a paths
  e2e_priv journalctl --no-pager -u "${_e2e_node_service:?}" >"$journal" || e2e_fail "read the node journal"
  mapfile -t paths < <(e2e4_scan_paths)
  found=$(e2e3_scan "$work/secrets/scan.list" "${paths[@]}" "$journal" "$work/garage/garage.log") || e2e_fail "the scan itself failed"
  [ -z "$found" ] ||
    e2e_fail "a secret appears in: $(printf '%s\n' "$found" | sed "s|^$work/||" | sort -u | tr '\n' ' ')"
  n=$(grep -c . "$work/secrets/scan.list")
  echo "none of $n secrets (the dummy key $M1_KEY among them) is in ${#paths[@]} log paths, the node journal or Garage's log"
  # The runner token is made inside the sandbox at every start (32 random bytes, base64url, 43 characters) and the
  # platform holds it only sealed: the run cannot look it up, so the scan is for its shape in an Authorization header.
  shaped=$(grep -rlE 'Bearer [A-Za-z0-9_-]{43}([^A-Za-z0-9_-]|$)' "${paths[@]}" "$journal" "$work/garage/garage.log" 2>/dev/null |
    sed "s|^$work/||" | sort -u | tr '\n' ' ' || true)
  [ -z "$shaped" ] || e2e_fail "a bearer token of the shape of the runner token (43 base64url characters) is in: $shaped"
  echo "no bearer token of the shape of the runner token (43 base64url characters) is in those logs"
  # This run's own output (the kit's log and fixtures) never holds the dummy key either.
  own=$(grep -rlF "$M1_KEY" "$M1_OUT" --exclude-dir=kit 2>/dev/null | sed "s|^$M1_OUT/||" | tr '\n' ' ' || true)
  [ -z "$own" ] || e2e_fail "the dummy key is in the run's own output: $own"
  echo "the dummy key is in no file of $M1_OUT (the kit, which carries the configs, is left out)"
  e2e_pass
}

# ---------------------------------------------------------------------------
# delete-all+leaks: the p3 teardown proof, plus no agent row left.
# ---------------------------------------------------------------------------
# m1_agent_rows_left: every sandbox of the run is deleted, so no row of an agent table may be left (the deletion's last
# step counts them for each sandbox: SandboxRecordsLeft; this counts them for all).
m1_agent_rows_diag() {
  local t
  echo "DIAG sandboxes that still have agent rows (table, sandbox, rows):"
  for t in agent_runners agent_conversations prompt_runs agent_commands agent_event_clocks agent_events agent_texts; do
    e2e2_sql "SELECT '$t', sandbox_id, count(*) FROM public.$t GROUP BY sandbox_id" | e2e_redact || true
  done
  echo "DIAG deletion operations of sandboxes (id, target, status, stage, attempts, requested, completed):"
  e2e2_sql "SELECT id, target_id, status, stage, attempt_count, requested_at, completed_at FROM public.deletion_operations WHERE kind='sandbox' ORDER BY requested_at" | e2e_redact || true
  echo "DIAG their steps (target sandbox, step, target, status, wait, attempts, next_attempt_at, evidence):"
  e2e2_sql "SELECT o.target_id, d.step, d.target, d.status, d.wait, d.attempts, d.next_attempt_at, left(coalesce(d.evidence::text, ''), 300)
    FROM public.deletion_steps d JOIN public.deletion_operations o ON o.id = d.operation_id WHERE o.kind='sandbox' ORDER BY o.requested_at, d.step" | e2e_redact || true
}

# m1_records_done: the records step of every sandbox deletion is done (it erases the agent rows, the events and the
# command records; 'bbraft delete --wait' returns before it: it runs after the quiet period of the deletion).
m1_records_done() {
  [ "$(e2e2_sql "SELECT count(*) FROM public.deletion_steps d JOIN public.deletion_operations o ON o.id = d.operation_id
    WHERE o.kind='sandbox' AND d.step='records' AND d.status <> 'done'")" = 0 ]
}
m1_agent_rows_left() {
  local t n total=0 line="" held
  echo "waiting up to 600s for the records step of every sandbox deletion (it runs after the deletion's quiet period)"
  if ! e2e2_poll 600 m1_records_done; then
    held=$(e2e2_sql "SELECT coalesce(string_agg(o.target_id || ' wait=' || coalesce(d.wait, '-') || ' attempts=' || d.attempts
      || ' not_before=' || coalesce(d.not_before::text, '-') || ' expected_by=' || coalesce(d.expected_by::text, '-'), '; '), '')
      FROM public.deletion_steps d JOIN public.deletion_operations o ON o.id = d.operation_id
      WHERE o.kind='sandbox' AND d.step='records' AND d.status <> 'done'" | e2e_redact) || held="?"
    echo "M1 delete-all records_step_not_done_within_600s=$held"
    case $held in
      *wait=time* | *wait=dependency*) echo "M1 delete-all cause=the records step is waiting (time or dependency): a webhook of the owner whose events are not fanned out may hold it up to 1 h" ;;
    esac
    m1_agent_rows_diag
    e2e_fail "the records step of a sandbox deletion was not done within 600s: $held"
  fi
  for t in agent_runners agent_conversations prompt_runs agent_commands agent_event_clocks agent_events agent_texts; do
    n=$(e2e2_sql "SELECT count(*) FROM public.$t") || e2e_fail "count the rows of $t"
    total=$((total + n))
    line="$line $t=$n"
  done
  echo "agent rows left after the deletions:$line"
  if [ "$total" != 0 ]; then
    m1_agent_rows_diag
    e2e_fail "agent rows are left after every sandbox was deleted:$line"
  fi
}
# The proof runs it after the reservations, while the database is still up.
eval "$(declare -f stage_p3_teardown_proof | sed '/e2e2_reservation_proof ||/a\    m1_agent_rows_left')"
declare -f stage_p3_teardown_proof | grep -q m1_agent_rows_left ||
  { echo "e2e-p6.sh: could not add the agent-row check to the teardown proof of e2e-p3.sh" >&2; exit 2; }

# A curl or a bbraft follower of an event stream stage that failed is ended first by the teardown (each is also
# bounded by its own timeout).
eval "$(declare -f e2e_teardown | sed '1s/^e2e_teardown/e2e6_teardown_p5/')"
declare -f e2e6_teardown_p5 >/dev/null || { echo "e2e-p6.sh: could not wrap the teardown of e2e-p5.sh" >&2; exit 2; }
e2e_teardown() { # $1 = original rc
  m1_stream_killall >/dev/null 2>&1 || true
  (m4_teardown) || true
  e2e6_teardown_p5 "$@"
}

e2e3_main
exit "$e2e3_failures"
