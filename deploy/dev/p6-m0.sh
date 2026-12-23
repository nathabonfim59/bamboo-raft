#!/usr/bin/env bash
# Phase 6, milestone 0: what do the coding-agent harnesses do on OUR guest image?
#
# One run on a THROWAWAY KVM host (like e2e-p5.sh, whose set-up, runner,
# helpers and teardown it reuses: it sources e2e-p5.sh, and through it
# e2e-p4.sh, as a library) answers the six questions of the Phase 6 design,
# section 11, against one sandbox of the large type:
#
#   BBRAFT_TEST_DATABASE_URL=postgres://... bash deploy/dev/p6-m0.sh \
#     2>&1 | tee ~/p6-m0.out
#
# It needs what e2e-p5.sh needs (KVM, vhost-vsock, Postgres, QEMU, Go, garage,
# jq, ...), the guest image of the pinned version (a build, or
# E2E_REUSE_IMAGE=1), and outbound network from the sandbox (installers,
# npm, PyPI, apt). No real API key is used anywhere: every harness gets the
# dummy key sk-mock-not-a-key and a base URL that points at internal/llmmock,
# a static binary this script builds on the host, uploads into the sandbox and
# starts there on 127.0.0.1:18080 (a guest cannot reach the host's private
# addresses). Harnesses run as the sandbox's normal user in a git repository
# in its home folder.
#
# What is different from e2e-p5.sh's set-up: no warm pool and no memory
# snapshots (-pool.size default=0), and no p5-prepare. Node a keeps the
# capacity it autodetects, with the overcommit factors of e2e-p3.sh, which
# take one sandbox of the large type (8 vCPUs, 16 GiB) on a host with at
# least 8 vCPUs and 8 GiB.
#
# Stages, each ending in one PASS or FAIL line (a failed one is counted and
# the run goes on; only a set-up failure stops it):
#
#   set-up:    preflight build image helpers services node p4-prepare m0-prepare
#   features:  m0-install        Q1: per harness (codex, pi, opencode, kimi,
#                                vibe, prime; never claude) the install, wall
#                                time, disk added, version, binary path,
#                                missing prerequisites; antigravity probed only
#              m0-mock-run       Q2: each installed harness in its machine mode
#                                against llmmock: 2 steps (a shell tool call
#                                writing a file, then text in 5 chunks), stdout
#                                events, the mock's request log with bodies,
#                                the file written, session files, base-URL hook
#              m0-steer          Q3: codex (turn/steer), opencode,
#                                pi and prime (rpc steer), twice each: while the
#                                text streams and while a tool call runs
#              m0-offline        Q4: codex, with and without the
#                                nonessential-traffic switches, alone in a
#                                network namespace (loopback only), strace of
#                                connect() and a DNS name logger
#              m0-idle-rss       Q5: RSS of each long-lived harness 15 s after
#                                its start, and 15 s after one turn
#              m0-desktop-prereq Q6: ffmpeg with libx264, Playwright's Chromium
#                                and its libraries, free RAM and disk around
#              m0-summary        every M0 line, sorted by harness; the fixtures
#                                are cut out of the output into files
#              secret-scan       as in e2e-p4.sh
#   delete-all+leaks
#
# Output. Every measured fact is one line "M0 <harness> <key>=<value>" (the
# harness is image, desktop, offline, ... for facts about the image). A step
# that failed prints "M0FAIL <harness> <why>" and fails its stage. Fixtures are
# printed between
#
#   === FIXTURE <harness>/<name> BEGIN
#   #M0-ENCODING raw|gzip+base64 [truncated=...]
#   ...
#   === FIXTURE <harness>/<name> END
#
# (text up to 256 KiB raw, anything else gzip+base64; the sum of all fixtures
# is capped at 20 MiB). The whole output of the sandbox is also in
# $E2E_OUT/m0-<time>/guest.log, and m0-summary decodes every fixture into
# $E2E_OUT/m0-<time>/fixtures/<harness>__<name> next to it.
#
# Environment: E2E_OUT (default ~/.cache/bamboo-raft/p6-m0), E2E_REUSE_IMAGE=1,
# E2E_BREAK=<stage>, E2E_ONLY=<stage>,<stage> (install, mock-run, steer,
# offline, idle-rss, desktop-prereq; the set-up, m0-summary, secret-scan and the
# teardown always run; later stages need the installs of an earlier one in the
# SAME run, so E2E_ONLY must start with install), M0_USE="claude codex ..." (the
# harnesses to look at, default all seven) and M0_TYPE (default large).
#
# Rules kept here: idle stand-ins only (sleep, the mock); every wait has a time
# limit; a stage that could not run is a FAIL, never a skip; no real key; the
# environment is never printed (only the variables this script sets, by name);
# no host details in what is printed.
set -euo pipefail
set -E

E2E_OUT=${E2E_OUT:-$HOME/.cache/bamboo-raft/p6-m0}
export E2E_OUT
m0_here=$(dirname -- "${BASH_SOURCE[0]}")
# e2e-p5.sh would read E2E_ONLY with its own stage names: it gets none.
m0_only=${E2E_ONLY:-}
unset E2E_ONLY
# shellcheck source=deploy/dev/e2e-p5.sh
E2E_P5_LIB=1 source "$m0_here/e2e-p5.sh"

# ---------------------------------------------------------------------------
# Constants and state.
# ---------------------------------------------------------------------------
E2E5_POOL_SIZE="$E2E5_POOL_TYPE=0" # no warm pool: it would take the RAM of the large sandbox
E2E5_MEM=false                     # no memory snapshots
M0_TYPE=${M0_TYPE:-default} # large (16 GiB) does not start on a 16 GiB test machine
# Claude Code never runs on a datacenter machine (the user's rule): it is not
# installed or started here, not even against llmmock, and M0_USE cannot add it.
read -r -a M0_HARNESSES <<<"${M0_USE:-codex pi opencode kimi vibe prime}"
for m0_h in "${M0_HARNESSES[@]}"; do
  if [ "$m0_h" = claude ]; then
    echo "p6-m0: claude is never run on a test machine; remove it from M0_USE" >&2
    exit 2
  fi
done
unset m0_h
M0_GUEST=/home/user/m0kit
M0_OUT=""   # set by m0-prepare
M0_LOG=""
M0_CALL=""
M0_ID=""
M0_FAILS=0
M0_BUDGET_S=${M0_BUDGET_S:-4500} # the whole guest part: 75 minutes
M0_DEADLINE=0                    # epoch seconds, set at the end of m0-prepare

M0_STAGE_NAMES=(install mock-run steer offline idle-rss desktop-prereq)
M0_STAGE_FUNCS=(stage_m0_install stage_m0_mock_run stage_m0_steer stage_m0_offline stage_m0_idle_rss stage_m0_desktop_prereq)
E2E3_SETUP_STAGES=(stage_p3_preflight stage_p3_build stage_image stage_helpers stage_p3_services stage_p3_node
  stage_p4_prepare stage_m0_prepare)

# m0_pick LIST prints the stage functions of a comma or space separated list of
# stage names, in the order of M0_STAGE_NAMES. An unknown name is an error: a
# run that tests nothing must not pass.
m0_pick() {
  local name i wanted=" "
  for name in ${1//,/ }; do
    for i in "${!M0_STAGE_NAMES[@]}"; do
      [ "${M0_STAGE_NAMES[$i]}" != "$name" ] || wanted="$wanted${M0_STAGE_FUNCS[$i]} "
    done
    [[ " ${M0_STAGE_NAMES[*]} " == *" $name "* ]] || { echo "E2E_ONLY: there is no stage '$name'" >&2; return 1; }
  done
  [ "$wanted" != " " ] || { echo "E2E_ONLY names no stage" >&2; return 1; }
  for i in "${!M0_STAGE_FUNCS[@]}"; do
    if [[ $wanted == *" ${M0_STAGE_FUNCS[$i]} "* ]]; then printf '%s\n' "${M0_STAGE_FUNCS[$i]}"; fi
  done
}
E2E3_STAGES=("${M0_STAGE_FUNCS[@]}" stage_m0_summary stage_p4_secret_scan)
if [ -n "$m0_only" ]; then
  m0_picked=$(m0_pick "$m0_only") || exit 2
  mapfile -t E2E3_STAGES <<<"$m0_picked"
  E2E3_STAGES+=(stage_m0_summary stage_p4_secret_scan)
fi

# ---------------------------------------------------------------------------
# The kit: what is uploaded into the sandbox. Written by m0-prepare.
# ---------------------------------------------------------------------------
m0_emit_guest() { # DIR: the script that runs inside the sandbox
  cat >"$1/m0g.sh" <<'M0KIT_GUEST'
#!/usr/bin/env bash
# m0g.sh: the part of p6-m0.sh that runs inside the sandbox, as its normal user.
#   m0g.sh facts | repo | install H | antigravity | mockrun H | steer H |
#          prep-offline | offline H | idle H | desktop
# One fact is one line "M0 <harness> key=value"; a failed step is "M0FAIL <harness> why";
# fixtures go between "=== FIXTURE h/name BEGIN" and "=== FIXTURE h/name END".
set -uo pipefail

HOME=${HOME:-/home/user}
export HOME
M0=$HOME/m0kit
OUT=$HOME/m0out
REPO=$HOME/m0repo
PORT=18080
MOCK_ADDR=127.0.0.1:$PORT
MOCK=http://$MOCK_ADDR
KEY=sk-mock-not-a-key
MODEL=mock-model
FIXTURE_CAP=$((20 * 1024 * 1024))
STEER_MARK=M0STEER-7f3a
STEER_TEXT="$STEER_MARK please also say the word pineapple"
PROMPT="M0 task: write the file the script wants, then report."
export PATH="$HOME/.local/bin:$HOME/.opencode/bin:$HOME/.kimi-code/bin:$HOME/.kimi/bin:$HOME/.prime/bin:$HOME/.bun/bin:$HOME/.cargo/bin:$PATH"
mkdir -p "$OUT"

m0() { printf 'M0 %s %s\n' "$1" "$2"; }
m0fail() { printf 'M0FAIL %s %s\n' "$1" "$2"; }
now() { date +%s.%N; }
elapsed() { awk -v a="$1" -v b="$2" 'BEGIN { printf "%.1f", b - a }'; }
home_kb() { du -sk --exclude=m0kit --exclude=m0out --exclude=m0repo --exclude=m0pw "$HOME" 2>/dev/null | cut -f1; }
root_kb() { df -k --output=used / | tail -n 1 | tr -d ' '; }
mem_avail_mib() { free -m | awk '/^Mem:/ { print $7 }'; }
mem_free_mib() { free -m | awk '/^Mem:/ { print $4 }'; }
disk_free_mib() { df -m --output=avail / | tail -n 1 | tr -d ' '; }

# fixture H NAME FILE prints a file between the markers: text up to 256 KiB as it is, anything else
# (or more) as gzip+base64 of its first 4 MiB. The sum of all fixtures is capped.
fixture() {
  local h=$1 name=$2 f=$3 tmp=$OUT/fx.tmp enc size bytes used trunc=""
  if [ ! -s "$f" ]; then m0 "$h" "fixture_${name}=none"; return 0; fi
  size=$(stat -c %s "$f")
  if [ "$size" -le 262144 ] && grep -qI . "$f"; then
    enc=raw
    cp "$f" "$tmp"
    [ -z "$(tail -c 1 "$tmp")" ] || echo >>"$tmp"
  else
    enc=gzip+base64
    { head -c 4194304 "$f" | gzip -9 | base64 -w 0; echo; } >"$tmp"
    [ "$size" -le 4194304 ] || trunc=" truncated=4194304-of-$size"
  fi
  bytes=$(stat -c %s "$tmp")
  used=$(cat "$OUT/fixture.bytes" 2>/dev/null || echo 0)
  if [ $((used + bytes)) -gt "$FIXTURE_CAP" ]; then
    m0 "$h" "fixture_${name}=skipped-over-the-20MiB-cap"
    return 0
  fi
  echo $((used + bytes)) >"$OUT/fixture.bytes"
  printf '=== FIXTURE %s/%s BEGIN\n#M0-ENCODING %s%s\n' "$h" "$name" "$enc" "$trunc"
  cat "$tmp"
  printf '=== FIXTURE %s/%s END\n' "$h" "$name"
  m0 "$h" "fixture_${name}=${enc} bytes=${bytes}"
}

# ---------------------------------------------------------------------------
# The mock, the scripts it plays, the repository.
# ---------------------------------------------------------------------------
MOCK_PID=""
mock_stop() {
  if [ -n "$MOCK_PID" ]; then
    kill "$MOCK_PID" 2>/dev/null
    wait "$MOCK_PID" 2>/dev/null
    MOCK_PID=""
  fi
}
trap mock_stop EXIT
mock_start() { # SCRIPT_FILE RECORD_FILE
  local i
  mock_stop
  : >"$2"
  "$M0/llmmock" -addr "$MOCK_ADDR" -script "$1" -record "$2" -record-bodies >"$OUT/mock.addr" 2>"$OUT/mock.err" &
  MOCK_PID=$!
  for i in $(seq 1 50); do
    [ ! -s "$OUT/mock.addr" ] || return 0
    sleep 0.1
  done
  m0fail mock "llmmock printed no address: $(head -c 300 "$OUT/mock.err" | tr '\n' ' ')"
  return 1
}

write_scripts() {
  mkdir -p "$OUT/scripts"
  cat >"$OUT/scripts/run.json" <<EOF
{"steps": [
  {"tool": "shell", "command": "echo m0-step1 > $HOME/m0-step1.txt"},
  {"text": "Step two: the file is written, and this answer arrives in five chunks.", "chunks": 5, "chunkDelayMs": 200}
]}
EOF
  cat >"$OUT/scripts/steer-stream.json" <<EOF
{"steps": [
  {"tool": "shell", "command": "echo m0-step1 > $HOME/m0-step1.txt"},
  {"text": "Step two streams slowly so that a second message can arrive while it does, one chunk each second.", "chunks": 8, "chunkDelayMs": 1000}
]}
EOF
  cat >"$OUT/scripts/steer-tool.json" <<EOF
{"steps": [
  {"tool": "shell", "command": "sleep 6; echo m0-step1 > $HOME/m0-step1.txt"},
  {"text": "Step two: done after the slow tool call.", "chunks": 3, "chunkDelayMs": 200}
]}
EOF
}

do_repo() {
  if [ ! -d "$REPO/.git" ]; then
    mkdir -p "$REPO"
    git -C "$REPO" init -q
    printf '# m0 repo\n\nA tiny repository for the harness runs.\n' >"$REPO/README.md"
    git -C "$REPO" add README.md
    git -C "$REPO" -c user.name=m0 -c user.email=m0@example.invalid commit -q -m "m0 start"
  fi
  m0 repo "path=$REPO head=$(git -C "$REPO" rev-parse --short HEAD)"
}

# ---------------------------------------------------------------------------
# facts
# ---------------------------------------------------------------------------
do_facts() {
  local t v code
  m0 image "kernel=$(uname -r)"
  m0 image "os=$(. /etc/os-release && echo "$PRETTY_NAME")"
  m0 image "user=$(id -un) uid=$(id -u)"
  m0 image "vcpus=$(nproc)"
  m0 image "mem_total_mib=$(free -m | awk '/^Mem:/ { print $2 }')"
  m0 image "mem_avail_mib=$(mem_avail_mib)"
  m0 image "disk_free_mib=$(disk_free_mib)"
  for t in node npm python3 git curl jq unshare setpriv strace ffmpeg uv sudo tar gzip base64 ip; do
    if command -v "$t" >/dev/null 2>&1; then
      case $t in
        node | npm) v=$("$t" -v 2>&1 | head -n 1) ;;
        python3) v=$(python3 -V 2>&1) ;;
        git | jq) v=$("$t" --version 2>&1 | head -n 1) ;;
        *) v=present ;;
      esac
    else
      v=missing
    fi
    m0 image "tool_$t=$v"
  done
  for t in https://registry.npmjs.org/ https://github.com/ https://pypi.org/ https://astral.sh/; do
    code=$(curl -sS -o /dev/null -L --max-time 15 -w '%{http_code}' "$t" 2>/dev/null) || code=error
    m0 image "egress[$t]=$code"
  done
}

# ---------------------------------------------------------------------------
# Harness table.
# ---------------------------------------------------------------------------
bin_of() {
  case $1 in
    claude) echo claude ;;
    codex) echo codex ;;
    pi) echo pi ;;
    opencode) echo opencode ;;
    kimi) echo kimi ;;
    vibe) echo vibe ;;
    prime) echo prime-agent ;;
  esac
}

# find_bin H prints the path of the installed binary: on PATH, else anywhere in the home folder.
find_bin() {
  local b p
  b=$(bin_of "$1")
  if p=$(command -v "$b" 2>/dev/null) && [ -n "$p" ]; then
    echo "$p"
    return 0
  fi
  p=$(find "$HOME" -maxdepth 6 \( -type f -o -type l \) -name "$b" -perm -u+x -not -path "$HOME/m0*" 2>/dev/null | head -n 1)
  [ -n "$p" ] || return 1
  echo "$p"
}

install_cmd() {
  case $1 in
    claude) echo 'curl -fsSL https://claude.ai/install.sh | bash' ;;
    codex) echo 'npm install -g --prefix "$HOME/.local" @openai/codex' ;;
    pi) echo 'npm install -g --prefix "$HOME/.local" --ignore-scripts @earendil-works/pi-coding-agent' ;;
    opencode) echo 'curl -fsSL https://opencode.ai/v2/install | bash' ;;
    kimi) echo 'curl -fsSL https://code.kimi.com/kimi-code/install.sh | bash' ;;
    vibe) echo 'uv tool install --python 3.14 mistral-vibe' ;;
    prime) echo 'curl -fsSL https://app.primeintellect.ai/prime-agent/install.sh | sh' ;;
  esac
}
install_fallback() {
  case $1 in
    opencode) echo 'npm install -g --prefix "$HOME/.local" @opencode/cli' ;;
    vibe) echo 'uv tool install mistral-vibe' ;;
  esac
}

need_cmd() { # H CMD
  command -v "$2" >/dev/null 2>&1 && return 0
  m0 "$1" "missing=$2"
  return 1
}

# prereqs H checks what an install needs, installs what it can (uv) and times it.
prereqs() {
  local h=$1 t0 t1 have
  case $h in
    codex | pi)
      need_cmd "$h" node || return 1
      need_cmd "$h" npm || return 1
      ;;
  esac
  case $h in
    claude | opencode | kimi | prime | vibe) need_cmd "$h" curl || return 1 ;;
  esac
  if [ "$h" = pi ]; then
    have=$(node -p 'process.versions.node')
    m0 pi "node_required=>=22.19"
    m0 pi "node_have=$have"
    if [ "$(printf '%s\n%s\n' 22.19 "$have" | sort -V | head -n 1)" != 22.19 ]; then
      m0 pi "missing=node>=22.19"
      return 1
    fi
  fi
  if [ "$h" = vibe ]; then
    need_cmd vibe python3 || return 1
    m0 vibe "python3=$(python3 -V 2>&1)"
    if ! command -v uv >/dev/null 2>&1; then
      m0 vibe "missing=uv"
      t0=$(now)
      timeout --kill-after=10 180 bash -c 'set -o pipefail; curl -LsSf https://astral.sh/uv/install.sh | sh' >"$OUT/uv-install.log" 2>&1
      t1=$(now)
      m0 vibe "prereq_uv_install_s=$(elapsed "$t0" "$t1")"
      command -v uv >/dev/null 2>&1 || { m0 vibe "uv_install_failed=$(tail -n 3 "$OUT/uv-install.log" | tr '\n' '|' | cut -c1-300)"; return 1; }
    fi
    m0 vibe "uv_version=$(uv --version 2>&1 | head -n 1)"
  fi
  return 0
}

# payload_kb BIN: the size of what the installer put there (the npm package, or the folder of the binary).
payload_kb() {
  local rp dir rest
  rp=$(readlink -f "$1")
  case $rp in
    */node_modules/*)
      rest=${rp#*/node_modules/}
      case $rest in
        @*) rest=$(echo "$rest" | cut -d/ -f1,2) ;;
        *) rest=$(echo "$rest" | cut -d/ -f1) ;;
      esac
      dir=${rp%%/node_modules/*}/node_modules/$rest
      ;;
    *) dir=$(dirname "$rp") ;;
  esac
  du -sk "$dir" 2>/dev/null | cut -f1
}

help_probe() { # H BIN: --help as a fixture, and which interesting words it has
  local h=$1 bp=$2 f=$OUT/help-$1.txt
  { timeout 30 "$bp" --help 2>&1 | head -c 60000; } >"$f"
  fixture "$h" help "$f"
  m0 "$h" "help_mentions=$(grep -o -i -E 'steer|rpc|app-server|serve|acp|stream-json|json' "$f" | tr 'A-Z' 'a-z' | sort -u | tr '\n' ',')"
  case $h in
    codex)
      { timeout 30 "$bp" app-server --help 2>&1 | head -c 60000; } >"$OUT/help-codex-app-server.txt"
      fixture codex help-app-server "$OUT/help-codex-app-server.txt"
      rm -rf "$OUT/codex-schema"
      if timeout 60 "$bp" app-server generate-json-schema --out "$OUT/codex-schema" >"$OUT/codex-schema.log" 2>&1; then
        tar -C "$OUT" -czf "$OUT/codex-schema.tgz" codex-schema
        fixture codex app-server-json-schema "$OUT/codex-schema.tgz"
      else
        m0 codex "generate_json_schema=failed: $(head -c 200 "$OUT/codex-schema.log" | tr '\n' ' ')"
      fi
      ;;
    pi | prime)
      { timeout 30 "$bp" --mode rpc --help 2>&1 | head -c 20000; } >"$OUT/help-$h-rpc.txt"
      fixture "$h" help-rpc "$OUT/help-$h-rpc.txt"
      ;;
  esac
}

# ---------------------------------------------------------------------------
# install
# ---------------------------------------------------------------------------
do_install() {
  local h=$1 cmd fb rc t0 t1 d0 d1 r0 r1 log=$OUT/install-$1.log bp ver
  cmd=$(install_cmd "$h")
  m0 "$h" "install_cmd=$cmd"
  m0 "$h" "disk_free_mib_before_install=$(disk_free_mib)"
  if [ "$(disk_free_mib)" -lt 3072 ]; then
    m0fail "$h" "install not started: under 3 GiB free on /"
    return 0
  fi
  if ! prereqs "$h"; then
    m0fail "$h" "a prerequisite is missing and could not be installed"
    return 0
  fi
  d0=$(home_kb)
  r0=$(root_kb)
  t0=$(now)
  # An install has 15 minutes in all (124 = cut off), the fallback what is left of them.
  timeout --kill-after=10 840 bash -c "set -o pipefail; $cmd" >"$log" 2>&1
  rc=$?
  if [ "$rc" != 0 ] && fb=$(install_fallback "$h") && [ -n "$fb" ] && [ "$rc" != 124 ] && [ "$(disk_free_mib)" -ge 3072 ]; then
    m0 "$h" "install_first_attempt_exit=$rc"
    m0 "$h" "install_fallback_cmd=$fb"
    timeout --kill-after=10 $((840 - $(awk -v a="$t0" -v b="$(now)" 'BEGIN { printf "%d", b - a }'))) bash -c "set -o pipefail; $fb" >>"$log" 2>&1
    rc=$?
  fi
  t1=$(now)
  d1=$(home_kb)
  r1=$(root_kb)
  m0 "$h" "install_exit=$rc"
  m0 "$h" "install_s=$(elapsed "$t0" "$t1")"
  m0 "$h" "disk_added_home_kb=$((d1 - d0))"
  m0 "$h" "disk_added_root_kb=$((r1 - r0))"
  tail -n 200 "$log" >"$log.tail"
  fixture "$h" install-log "$log.tail"
  if ! bp=$(find_bin "$h"); then
    m0fail "$h" "install exited $rc and there is no $(bin_of "$h") binary; last lines: $(tail -n 5 "$log" | tr '\n' '|' | cut -c1-400)"
    return 0
  fi
  [ "$rc" = 0 ] || m0 "$h" "install_note=the installer exited $rc but a binary exists"
  m0 "$h" "bin=$bp"
  m0 "$h" "bin_real=$(readlink -f "$bp")"
  ver=$(timeout 30 "$bp" --version 2>&1 | head -n 3 | tr '\n' ' ')
  m0 "$h" "version=$ver"
  m0 "$h" "payload_kb=$(payload_kb "$bp")"
  help_probe "$h" "$bp"
}

do_antigravity() {
  local u code p r
  for u in https://antigravity.google/ https://antigravity.google/download https://antigravity.google/docs; do
    code=$(curl -sS -o /dev/null -L --max-time 15 -w '%{http_code}' "$u" 2>/dev/null) || code=error
    m0 antigravity "url[$u]=$code"
  done
  for p in antigravity @google/antigravity @google/antigravity-cli agy; do
    r=$(timeout 40 npm view "$p" name version description 2>&1 | head -n 5 | tr '\n' ' ' | cut -c1-300)
    m0 antigravity "npm_view[$p]=$r"
  done
  m0 antigravity "npm_search=$(timeout 60 npm search antigravity --json 2>/dev/null | jq -r '[.[:8][] | .name + "@" + .version] | join(", ")' 2>/dev/null)"
  m0 antigravity "installed=no (probe only)"
}

# ---------------------------------------------------------------------------
# Running a harness against the mock. setup_h H writes the harness's config (the
# base URL and the dummy key), and sets PROTO (the driver's protocol, or "" for a
# harness that runs one prompt and exits), HENV (its environment), HCMD (its
# command), CFG_NOTE (what points it at the mock) and CFG_FILES.
# ---------------------------------------------------------------------------
help_has() { # FLAG CMD...: the --help text of CMD has FLAG
  local flag=$1
  shift
  timeout 30 "$@" 2>&1 | grep -q -e "$flag"
}

PROTO="" DIRECT=0 CFG_NOTE="" HCMD=() HENV=() CFG_FILES=()
setup_h() {
  local h=$1 bp
  bp=$(find_bin "$h") || return 1
  PROTO="" DIRECT=0 CFG_NOTE="" HCMD=() CFG_FILES=()
  HENV=("HOME=$HOME" "PATH=$PATH")
  case $h in
    claude)
      PROTO=claude
      CFG_NOTE="environment variable ANTHROPIC_BASE_URL (the dummy key in ANTHROPIC_API_KEY)"
      HENV+=("ANTHROPIC_BASE_URL=$MOCK/anthropic" "ANTHROPIC_API_KEY=$KEY")
      if [ "${M0_SWITCHES:-0}" = 1 ]; then
        HENV+=(CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1 DISABLE_TELEMETRY=1 DISABLE_ERROR_REPORTING=1
          DISABLE_AUTOUPDATER=1 DISABLE_BUG_COMMAND=1)
      fi
      if [ ! -e "$HOME/.claude.json" ]; then
        printf '{"hasCompletedOnboarding":true,"numStartups":1,"customApiKeyResponses":{"approved":["%s"],"rejected":[]}}\n' "$KEY" >"$HOME/.claude.json"
      fi
      CFG_FILES=("$HOME/.claude.json")
      HCMD=("$bp" -p --input-format stream-json --output-format stream-json --verbose --include-partial-messages
        --dangerously-skip-permissions)
      ;;
    codex)
      PROTO=codex
      CFG_NOTE="~/.codex/config.toml: model_provider mock, [model_providers.mock] base_url, env_key OPENAI_API_KEY"
      mkdir -p "$HOME/.codex"
      cat >"$HOME/.codex/config.toml" <<EOF
model = "$MODEL"
model_provider = "mock"
approval_policy = "never"
sandbox_mode = "danger-full-access"
EOF
      if [ "${M0_SWITCHES:-0}" = 1 ]; then
        cat >>"$HOME/.codex/config.toml" <<EOF
check_for_update_on_startup = false

[analytics]
enabled = false

[feedback]
enabled = false
EOF
      fi
      cat >>"$HOME/.codex/config.toml" <<EOF

[model_providers.mock]
name = "mock"
base_url = "$MOCK/openai/v1"
env_key = "OPENAI_API_KEY"
wire_api = "responses"
EOF
      CFG_FILES=("$HOME/.codex/config.toml")
      HENV+=("OPENAI_API_KEY=$KEY" "CODEX_HOME=$HOME/.codex")
      HCMD=("$bp" app-server)
      ;;
    pi | prime)
      PROTO=pi
      local dir=$HOME/.pi/agent
      [ "$h" = prime ] && dir=$HOME/.prime/agent
      CFG_NOTE="$dir/models.json: providers.mock.baseUrl (api openai-completions, apiKey literal)"
      mkdir -p "$dir"
      cat >"$dir/models.json" <<EOF
{"providers": {"mock": {"baseUrl": "$MOCK/openai/v1", "api": "openai-completions", "apiKey": "$KEY",
  "models": [{"id": "$MODEL", "name": "$MODEL", "input": ["text"], "contextWindow": 128000, "maxTokens": 8192}]}}}
EOF
      CFG_FILES=("$dir/models.json")
      HCMD=("$bp" --mode rpc --provider mock --model "$MODEL")
      ;;
    opencode)
      DIRECT=1
      CFG_NOTE="~/.config/opencode/opencode.json: provider.mock.options.baseURL (openai-compatible)"
      mkdir -p "$HOME/.config/opencode"
      cat >"$HOME/.config/opencode/opencode.json" <<EOF
{"\$schema": "https://opencode.ai/config.json", "model": "mock/$MODEL",
 "provider": {"mock": {"npm": "@ai-sdk/openai-compatible", "name": "mock",
   "options": {"baseURL": "$MOCK/openai/v1", "apiKey": "$KEY"},
   "models": {"$MODEL": {"name": "$MODEL"}}}},
 "permission": {"bash": "allow", "edit": "allow", "write": "allow"}}
EOF
      CFG_FILES=("$HOME/.config/opencode/opencode.json")
      HCMD=("$bp" run --format json --model "mock/$MODEL")
      if help_has --standalone "$bp" run --help; then HCMD+=(--standalone); fi
      if help_has --auto "$bp" run --help; then HCMD+=(--auto); fi
      HCMD+=("$PROMPT")
      ;;
    kimi)
      DIRECT=1
      CFG_NOTE="~/.kimi-code/config.toml: [providers.mock] base_url and api_key"
      mkdir -p "$HOME/.kimi-code"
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
EOF
      CFG_FILES=("$HOME/.kimi-code/config.toml")
      HCMD=("$bp" -p "$PROMPT" --output-format stream-json)
      ;;
    vibe)
      DIRECT=1
      CFG_NOTE="~/.vibe/config.toml: [[providers]] api_base, key from the variable named api_key_env_var (MOCK_API_KEY)"
      mkdir -p "$HOME/.vibe"
      cat >"$HOME/.vibe/config.toml" <<EOF
active_model = "mock"

[[providers]]
name = "mock"
api_base = "$MOCK/openai/v1"
api_key_env_var = "MOCK_API_KEY"
api_style = "openai"
backend = "generic"

[[models]]
name = "$MODEL"
provider = "mock"
alias = "mock"
EOF
      printf 'trusted = ["%s"]\n' "$REPO" >"$HOME/.vibe/trusted_folders.toml"
      CFG_FILES=("$HOME/.vibe/config.toml" "$HOME/.vibe/trusted_folders.toml")
      HENV+=("MOCK_API_KEY=$KEY" "MISTRAL_API_KEY=$KEY")
      HCMD=("$bp" -p "$PROMPT" --output streaming)
      if help_has --auto-approve "$bp" --help; then HCMD+=(--auto-approve); fi
      ;;
  esac
}

write_cfg_note() { # DIR
  local f
  {
    echo "# base URL set through: $CFG_NOTE"
    for f in "${CFG_FILES[@]}"; do
      echo "# --- $f (after the run)"
      cat "$f" 2>/dev/null
    done
    echo "# environment set for the run (the key is a dummy):"
    printf '#   %s\n' "${HENV[@]}" | grep -v -e '^#   PATH=' -e '^#   HOME='
    echo "# command: ${HCMD[*]}"
  } >"$1/config.txt"
}

# new_files STAMP: files created or changed since STAMP, "size path", that look like state of an agent.
new_files() {
  find "$HOME" -xdev -type f -newer "$1" -not -path '*/node_modules/*' -not -path "$HOME/m0*" \
    -not -path '*/.npm/*' -printf '%s %p\n' 2>/dev/null | sort -k2 | head -n 80
}

# run_h H TAG SCRIPT MODE [driver args...] runs the harness once against a fresh mock playing SCRIPT, files in
# $OUT/H/TAG. MODE full also prints the fixtures and the files it left; brief only the numbers. It returns 0 when the
# turn completed, the file was written and the mock answered at least two model calls.
run_h() {
  local h=$1 tag=$2 script=$3 mode=$4 d rc t0 t1 n completed=no fileok=no ok=1 bp
  shift 4
  d=$OUT/$h/$tag
  rm -rf "$d"
  mkdir -p "$d"
  if ! setup_h "$h"; then
    m0fail "$h" "$tag: not installed"
    return 1
  fi
  bp=$(find_bin "$h")
  write_cfg_note "$d"
  if [ "${WRAP_STRACE:-0}" = 1 ]; then
    HCMD=(strace -f -qq -e trace=connect -s 100 -o "$d/strace.txt" "${HCMD[@]}")
  fi
  rm -f "$HOME/m0-step1.txt"
  mock_start "$OUT/scripts/$script.json" "$d/requests.jsonl" || return 1
  touch "$OUT/stamp"
  sleep 0.3
  t0=$(now)
  if [ "$DIRECT" = 1 ]; then
    printf '%s\n' "$PROMPT" >"$d/stdin.jsonl"
    (cd "$REPO" && timeout --kill-after=5 200 env "${HENV[@]}" "${HCMD[@]}" >"$d/stdout.jsonl" 2>"$d/stderr.txt" </dev/null)
    rc=$?
  else
    (cd "$REPO" && timeout --kill-after=10 240 env "${HENV[@]}" python3 "$M0/m0drive.py" "$PROTO" "$d" --tag "$tag" --requests "$d/requests.jsonl" \
      --steer-marker "$STEER_MARK" --cwd "$REPO" --prompt "$PROMPT" "$@" -- "${HCMD[@]}") >"$d/driver.out" 2>"$d/driver.err"
    rc=$?
  fi
  t1=$(now)
  mock_stop
  pkill -KILL -u "$(id -u)" -f "$bp" 2>/dev/null
  m0 "$h" "${tag}_exit_code=$rc"
  m0 "$h" "${tag}_wall_s=$(elapsed "$t0" "$t1")"
  if [ -s "$d/driver.out" ]; then sed -n "s/^KV /M0 $h /p" "$d/driver.out"; fi
  if [ "$DIRECT" = 1 ]; then
    [ "$rc" != 0 ] || completed=yes
  elif grep -q "^KV $tag\.completed=yes" "$d/driver.out" 2>/dev/null; then
    completed=yes
  fi
  [ ! -s "$HOME/m0-step1.txt" ] || fileok=yes
  m0 "$h" "${tag}_file_written=$fileok"
  n=$(jq -s '[.[] | select(.status == 200 and ((.family // "") != ""))] | length' "$d/requests.jsonl" 2>/dev/null) || n=0
  m0 "$h" "${tag}_model_requests_ok=${n:-0}"
  m0 "$h" "${tag}_requests=$(jq -rs 'group_by(.method + " " + .path + " " + (.status | tostring)) | map(.[0].method + " " + .[0].path + " " + (.[0].status | tostring) + " x" + (length | tostring)) | join("; ")' "$d/requests.jsonl" 2>/dev/null)"
  m0 "$h" "${tag}_mock_unserved=$(jq -rs '[.[] | select(.status >= 400) | .method + " " + .path + " " + (.status | tostring)] | unique | join("; ")' "$d/requests.jsonl" 2>/dev/null)"
  if [ "$mode" = full ]; then
    m0 "$h" "${tag}_baseurl_via=$CFG_NOTE"
    m0 "$h" "${tag}_auth_header=$(jq -rs '[.[].authHeader // empty] | unique | join(",")' "$d/requests.jsonl" 2>/dev/null)"
    m0 "$h" "${tag}_user_agent=$(jq -rs '[.[].userAgent // empty] | unique | join(" | ")' "$d/requests.jsonl" 2>/dev/null)"
    m0 "$h" "${tag}_models_requested=$(jq -rs '[.[].model // empty] | unique | join(",")' "$d/requests.jsonl" 2>/dev/null)"
    m0 "$h" "${tag}_tools_offered=$(jq -rs '[.[].tools // [] | .[]] | unique | join(",")' "$d/requests.jsonl" 2>/dev/null | cut -c1-400)"
    new_files "$OUT/stamp" >"$d/files.txt"
    m0 "$h" "${tag}_files_changed=$(grep -c . "$d/files.txt")"
    m0 "$h" "${tag}_state_files=$(grep -E 'session|\.jsonl|rollout|\.db$|\.sqlite|history|transcript' "$d/files.txt" | head -n 8 | awk '{ printf "%s(%s) ", $2, $1 }')"
    fixture "$h" "$tag-stdout" "$d/stdout.jsonl"
    fixture "$h" "$tag-stdin" "$d/stdin.jsonl"
    fixture "$h" "$tag-requests" "$d/requests.jsonl"
    fixture "$h" "$tag-config" "$d/config.txt"
    fixture "$h" "$tag-stderr" "$d/stderr.txt"
    fixture "$h" "$tag-timeline" "$d/timeline.tsv"
    fixture "$h" "$tag-files" "$d/files.txt"
  fi
  if [ "$completed" != yes ] || [ "$fileok" != yes ] || [ "${n:-0}" -lt 2 ]; then
    ok=0
    m0 "$h" "${tag}_problem=completed=$completed file=$fileok model_requests=${n:-0}; stderr: $(tail -c 300 "$d/stderr.txt" 2>/dev/null | tr '\n' ' '); driver: $(tail -c 300 "$d/driver.err" 2>/dev/null | tr '\n' ' ')"
  fi
  [ "$ok" = 1 ]
}

# ---------------------------------------------------------------------------
# mock-run, steer, idle
# ---------------------------------------------------------------------------
do_mockrun() {
  local h=$1
  write_scripts
  do_repo >/dev/null
  if ! find_bin "$h" >/dev/null; then
    m0fail "$h" "mock run: not installed"
    return 0
  fi
  run_h "$h" run run full || m0fail "$h" "the mock run did not complete as expected (see the lines above)"
}

# steer_class H TAG prints the driver's classification of a steer run.
steer_class() { sed -n "s/^KV $2\.steer_class=//p" "$OUT/$1/$2/driver.out" 2>/dev/null | head -n 1; }

probe_opencode() {
  local bp d=$OUT/opencode/server pid i p code port=14096 rc
  bp=$(find_bin opencode) || return 0
  mkdir -p "$d"
  { timeout 30 "$bp" run --help 2>&1 | head -c 40000; } >"$d/help-run.txt"
  { timeout 30 "$bp" serve --help 2>&1 | head -c 40000; } >"$d/help-serve.txt"
  fixture opencode help-run "$d/help-run.txt"
  fixture opencode help-serve "$d/help-serve.txt"
  m0 opencode "serve_help_mentions=$(grep -o -i -E 'steer|inbox|interrupt|prompt|session|port|hostname|password' "$d/help-serve.txt" | tr 'A-Z' 'a-z' | sort -u | tr '\n' ',')"
  setsid "$bp" serve --port "$port" --hostname 127.0.0.1 >"$d/serve.out" 2>&1 &
  pid=$!
  for i in $(seq 1 40); do
    curl -s -o /dev/null --max-time 2 "http://127.0.0.1:$port/" && break
    sleep 0.5
  done
  for p in /doc /openapi.json /api/doc /api/openapi.json /api/health /health /api/event; do
    code=$(curl -s --max-time 5 -o "$d/probe.out" -w '%{http_code}' "http://127.0.0.1:$port$p" 2>/dev/null) || code=error
    m0 opencode "serve_probe[$p]=$code"
    if [ "$code" = 200 ] && jq -e '.paths' "$d/probe.out" >/dev/null 2>&1; then
      m0 opencode "serve_routes=$(jq -r '.paths | keys[]' "$d/probe.out" | grep -i -E 'session|prompt|steer|interrupt|inbox|event' | head -n 30 | tr '\n' ' ')"
      cp "$d/probe.out" "$d/openapi.json"
    fi
  done
  fixture opencode serve-openapi "$d/openapi.json"
  m0 opencode "serve_idle_$(python3 "$M0/m0rss.py" "$pid" | head -n 1)"
  kill -TERM -- "-$pid" 2>/dev/null
  rc=$?
  wait "$pid" 2>/dev/null
  : "$rc"
  # pkill exits 1 when nothing is left to kill: that is the normal case.
  pkill -KILL -u "$(id -u)" -f "$bp" 2>/dev/null || true
}

do_steer() {
  local h=$1 c1 c2 res=unknown
  write_scripts
  do_repo >/dev/null
  if ! find_bin "$h" >/dev/null; then
    m0fail "$h" "steer: not installed"
    return 0
  fi
  case $h in
    claude | codex | pi | prime)
      run_h "$h" steer-stream steer-stream full --steer "$STEER_TEXT" --steer-on stream || true
      run_h "$h" steer-tool steer-tool full --steer "$STEER_TEXT" --steer-on tool || true
      c1=$(steer_class "$h" steer-stream)
      c2=$(steer_class "$h" steer-tool)
      m0 "$h" "steer_while_text_streams=${c1:-none}"
      m0 "$h" "steer_while_tool_runs=${c2:-none}"
      case " $c1 $c2 " in
        *" native "*) res=native ;;
        *" queued "*) res=queued ;;
        *" refused "*) res=refused ;;
      esac
      m0 "$h" "steer=$res"
      [ "$res" != unknown ] || m0fail "$h" "steer: could not tell (see the steer-stream and steer-tool fixtures)"
      ;;
    opencode)
      m0 opencode "steer=server-probe-only"
      probe_opencode
      ;;
    kimi | vibe)
      m0 "$h" "steer_in_help=$(grep -o -i -E 'steer|wire|acp|run-server|rpc' "$OUT/help-$h.txt" 2>/dev/null | tr 'A-Z' 'a-z' | sort -u | tr '\n' ',')"
      ;;
  esac
}

do_idle() {
  local h=$1 bp pid
  write_scripts
  do_repo >/dev/null
  if ! bp=$(find_bin "$h"); then
    m0fail "$h" "idle: not installed"
    return 0
  fi
  case $h in
    claude | codex | pi | prime)
      run_h "$h" idle-fresh run brief --no-turn --idle 15 || true
      run_h "$h" idle-turn run brief --idle 15 || true
      ;;
    opencode)
      m0 opencode "idle=measured by the server probe of the steer stage (serve_idle_*)"
      ;;
    *)
      m0 "$h" "idle=n/a (one process per turn, nothing long-lived to measure)"
      ;;
  esac
  : "$bp" "${pid:-}"
}

# ---------------------------------------------------------------------------
# offline
# ---------------------------------------------------------------------------
do_prep_offline() {
  local t0 t1
  if command -v strace >/dev/null 2>&1; then
    m0 offline "strace=present"
  else
    t0=$(now)
    timeout 120 sudo apt-get update -qq >"$OUT/apt-strace.log" 2>&1
    timeout 200 sudo env DEBIAN_FRONTEND=noninteractive apt-get install -y strace >>"$OUT/apt-strace.log" 2>&1
    t1=$(now)
    m0 offline "strace_install_s=$(elapsed "$t0" "$t1")"
  fi
  command -v strace >/dev/null 2>&1 || { m0fail offline "strace is not installed: $(tail -n 3 "$OUT/apt-strace.log" | tr '\n' '|' | cut -c1-300)"; return 0; }
  m0 offline "strace_version=$(strace -V 2>&1 | head -n 1)"
  if unshare -rn true 2>"$OUT/unshare.err"; then
    m0 offline "unshare_rn=ok"
  else
    m0 offline "unshare_rn=denied: $(head -c 200 "$OUT/unshare.err" | tr '\n' ' ')"
  fi
  m0 offline "apparmor_restrict_userns=$(sysctl -n kernel.apparmor_restrict_unprivileged_userns 2>/dev/null || echo n/a)"
  m0 offline "resolv_conf=$(grep -h '^nameserver' /etc/resolv.conf | tr '\n' ' ')"
  m0 offline "method=sudo unshare -n, then setpriv to the normal user (claude refuses bypass permissions as uid 0)"
}

conn_report() { # H TAG: the connect() attempts of one run
  local h=$1 tag=$2 d=$OUT/$1/$2 line
  if [ ! -s "$d/strace.txt" ]; then
    m0 "$h" "${tag}_connect=no strace output"
    return 0
  fi
  python3 "$M0/m0connect.py" "$d/strace.txt" | while IFS= read -r line; do
    m0 "$h" "${tag}_$line"
  done
}

do_offline() {
  local h=$1
  write_scripts
  do_repo >/dev/null
  if ! find_bin "$h" >/dev/null; then
    m0fail "$h" "offline: not installed"
    return 0
  fi
  mkdir -p "$OUT/$h"
  M0_SWITCHES=0 WRAP_STRACE=1 run_h "$h" conn-default run brief || true
  conn_report "$h" conn-default
  sudo env "HOME=$HOME" "PATH=$PATH" "M0_UID=$(id -u)" "M0_GID=$(id -g)" unshare -n -- bash "$M0/m0g.sh" ns-root "$h"
  conn_report "$h" conn-offline
  if grep -q "^KV conn-offline\.completed=yes" "$OUT/$h/conn-offline/driver.out" 2>/dev/null; then
    m0 "$h" "offline_turn_completed=yes"
  else
    m0 "$h" "offline_turn_completed=no"
    m0fail "$h" "the turn did not complete with only loopback and the nonessential-traffic switches"
  fi
}

# ns_root runs as root inside the new network namespace: loopback up, a DNS stub that logs the names, then the
# real work as the normal user.
ns_root() {
  local h=$1 dnspid
  if ! ip link set lo up; then
    m0fail "$h" "cannot bring lo up in the namespace"
    return 0
  fi
  m0 "$h" "ns_links=$(ip -o link show | awk -F': ' '{ print $2 }' | tr '\n' ',')"
  : >"$OUT/$h/dns.log"
  python3 "$M0/m0dns.py" "$OUT/$h/dns.log" &
  dnspid=$!
  sleep 0.5
  setpriv --reuid="$M0_UID" --regid="$M0_GID" --init-groups \
    env "HOME=$HOME" "PATH=$PATH" M0_SWITCHES=1 WRAP_STRACE=1 bash "$M0/m0g.sh" ns-user "$h"
  kill "$dnspid" 2>/dev/null
  wait "$dnspid" 2>/dev/null
  m0 "$h" "conn-offline_dns_names=$(cut -d' ' -f1 "$OUT/$h/dns.log" | sort -u | tr '\n' ',')"
}

ns_user() {
  write_scripts
  run_h "$1" conn-offline run brief || true
}

# ---------------------------------------------------------------------------
# desktop prerequisites
# ---------------------------------------------------------------------------
desk_snap() { # LABEL
  m0 desktop "$1_mem_avail_mib=$(mem_avail_mib)"
  m0 desktop "$1_mem_free_mib=$(mem_free_mib)"
  m0 desktop "$1_disk_free_mib=$(disk_free_mib)"
}

do_desktop() {
  local t0 t1 r0 r1 chrome rc lines
  desk_snap before
  # ffmpeg
  r0=$(root_kb)
  t0=$(now)
  timeout 120 sudo apt-get update -qq >"$OUT/apt-ffmpeg.log" 2>&1
  timeout 300 sudo env DEBIAN_FRONTEND=noninteractive apt-get install -y ffmpeg >>"$OUT/apt-ffmpeg.log" 2>&1
  rc=$?
  t1=$(now)
  r1=$(root_kb)
  m0 desktop "ffmpeg_install_exit=$rc"
  m0 desktop "ffmpeg_install_s=$(elapsed "$t0" "$t1")"
  m0 desktop "ffmpeg_disk_added_kb=$((r1 - r0))"
  if ! command -v ffmpeg >/dev/null 2>&1; then
    m0fail desktop "ffmpeg did not install: $(tail -n 3 "$OUT/apt-ffmpeg.log" | tr '\n' '|' | cut -c1-300)"
  else
    m0 desktop "ffmpeg_version=$(ffmpeg -version 2>&1 | head -n 1)"
    lines=$(ffmpeg -hide_banner -encoders 2>/dev/null | grep -c libx264)
    m0 desktop "ffmpeg_libx264=$lines"
    [ "$lines" -ge 1 ] || m0fail desktop "ffmpeg -encoders lists no libx264"
    m0 desktop "ffmpeg_x11grab=$(ffmpeg -hide_banner -devices 2>/dev/null | grep -c x11grab)"
    if ffmpeg -hide_banner -loglevel error -f lavfi -i testsrc=duration=2:size=640x360:rate=10 -c:v libx264 -preset ultrafast \
      -pix_fmt yuv420p -y "$OUT/x264.mp4" 2>"$OUT/x264.err"; then
      m0 desktop "x264_test_encode=ok bytes=$(stat -c %s "$OUT/x264.mp4")"
    else
      m0fail desktop "x264 test encode failed: $(head -c 200 "$OUT/x264.err" | tr '\n' ' ')"
    fi
  fi
  desk_snap after_ffmpeg

  # Playwright's Chromium
  mkdir -p "$HOME/m0pw"
  r0=$(root_kb)
  t0=$(now)
  m0 desktop "chromium_install_cmd=npx --yes playwright install --with-deps chromium"
  (cd "$HOME/m0pw" && timeout --kill-after=10 540 npx --yes playwright install --with-deps chromium) >"$OUT/playwright.log" 2>&1
  rc=$?
  if [ "$rc" != 0 ]; then
    m0 desktop "chromium_first_attempt_exit=$rc: $(tail -n 3 "$OUT/playwright.log" | tr '\n' '|' | cut -c1-300)"
    m0 desktop "chromium_install_cmd_2=sudo npx playwright install-deps chromium, then npx playwright install chromium"
    (cd "$HOME/m0pw" && timeout 300 sudo env "PATH=$PATH" "HOME=$HOME" npx --yes playwright install-deps chromium \
      && timeout --kill-after=10 240 npx --yes playwright install chromium) >>"$OUT/playwright.log" 2>&1
    rc=$?
  fi
  t1=$(now)
  r1=$(root_kb)
  m0 desktop "chromium_install_exit=$rc"
  m0 desktop "chromium_install_s=$(elapsed "$t0" "$t1")"
  m0 desktop "chromium_disk_added_root_kb=$((r1 - r0))"
  m0 desktop "chromium_browsers_dir_mib=$(du -sm "$HOME/.cache/ms-playwright" 2>/dev/null | cut -f1)"
  tail -n 100 "$OUT/playwright.log" >"$OUT/playwright.tail"
  fixture desktop playwright-log "$OUT/playwright.tail"
  chrome=$(find "$HOME/.cache/ms-playwright" -type f -name chrome -perm -u+x 2>/dev/null | head -n 1)
  [ -n "$chrome" ] || chrome=$(find "$HOME/.cache/ms-playwright" -type f -name headless_shell -perm -u+x 2>/dev/null | head -n 1)
  if [ -z "$chrome" ]; then
    m0fail desktop "no Chromium binary under ~/.cache/ms-playwright"
  else
    m0 desktop "chromium_bin=$chrome"
    m0 desktop "chromium_version=$("$chrome" --version 2>&1 | head -n 1)"
    m0 desktop "chromium_missing_libs=$(ldd "$chrome" 2>/dev/null | grep -c 'not found')"
    if timeout 60 "$chrome" --headless=new --disable-gpu --dump-dom about:blank >"$OUT/chrome.out" 2>"$OUT/chrome.err" </dev/null \
      && grep -q '<html' "$OUT/chrome.out"; then
      m0 desktop "chromium_headless_dump_dom=ok (without --no-sandbox)"
    elif timeout 60 "$chrome" --headless=new --disable-gpu --no-sandbox --dump-dom about:blank >"$OUT/chrome.out" 2>"$OUT/chrome.err" </dev/null \
      && grep -q '<html' "$OUT/chrome.out"; then
      m0 desktop "chromium_headless_dump_dom=ok only with --no-sandbox"
    else
      m0fail desktop "Chromium --headless --dump-dom about:blank failed: $(tail -n 3 "$OUT/chrome.err" | tr '\n' '|' | cut -c1-300)"
    fi
    m0 desktop "chromium_dump_dom_output=$(head -c 200 "$OUT/chrome.out" | tr '\n' ' ')"
    # RSS of an idle headless Chromium with its helper processes (desktop sizing).
    "$chrome" --headless=new --disable-gpu --no-sandbox --remote-debugging-port=9222 about:blank >/dev/null 2>&1 </dev/null &
    local cpid=$!
    sleep 8
    m0 desktop "chromium_idle_$(python3 "$M0/m0rss.py" "$cpid" | head -n 1)"
    m0 desktop "chromium_idle_$(python3 "$M0/m0rss.py" "$cpid" | sed -n 3p)"
    kill -TERM "$cpid" 2>/dev/null
    wait "$cpid" 2>/dev/null
    pkill -KILL -u "$(id -u)" -f "$chrome" 2>/dev/null
  fi
  desk_snap after_chromium
}

# ---------------------------------------------------------------------------
cmd=${1:-}
shift || true
case $cmd in
  facts) do_facts ;;
  repo) do_repo ;;
  install) do_install "$1" ;;
  antigravity) do_antigravity ;;
  mockrun) do_mockrun "$1" ;;
  steer) do_steer "$1" ;;
  prep-offline) do_prep_offline ;;
  offline) do_offline "$1" ;;
  ns-root) ns_root "$1" ;;
  ns-user) ns_user "$1" ;;
  idle) do_idle "$1" ;;
  desktop) do_desktop ;;
  *)
    echo "m0g.sh: unknown command '$cmd'" >&2
    exit 2
    ;;
esac
M0KIT_GUEST
}

m0_emit_drive() { # DIR: the driver of the long-lived machine modes
  cat >"$1/m0drive.py" <<'M0KIT_DRIVE'
#!/usr/bin/env python3
"""m0drive.py PROTO OUTDIR [options] -- COMMAND...

Runs one coding-agent harness in its long-lived machine mode, sends one prompt (and maybe a steer) and records what
happens. PROTO is claude (stream-json on stdio), codex (app-server JSON-RPC on stdio) or pi (rpc mode; prime-agent
speaks it too).

  OUTDIR/stdout.jsonl   the harness's stdout, byte for byte
  OUTDIR/stdin.jsonl    what this driver wrote to its stdin
  OUTDIR/stderr.txt     its stderr
  OUTDIR/timeline.tsv   seconds since start, direction (< out, > in), a short label

It prints "KV <tag>.<key>=<value>" lines for the shell script around it.
"""
import argparse
import datetime
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time

from m0rss import tree_rss


def short(x, n=300):
    try:
        s = json.dumps(x, separators=(",", ":"), default=str)
    except (TypeError, ValueError):
        s = str(x)
    return s[:n]


def dig(o, *keys):
    for k in keys:
        if not isinstance(o, dict):
            return None
        o = o.get(k)
    return o


def label(o, text):
    if o is None:
        return text[:100].replace("\t", " ")
    if "method" in o:
        return "%s%s" % (o["method"], (" id=%s" % o["id"]) if "id" in o else "")
    if "type" not in o and ("result" in o or "error" in o):
        return "response id=%s%s" % (o.get("id"), " ERROR" if "error" in o else "")
    parts = [str(o.get("type", "?"))]
    if isinstance(o.get("subtype"), str):
        parts.append(o["subtype"])
    ev = o.get("event")
    if isinstance(ev, dict):
        parts.append(str(ev.get("type", "")))
        d = ev.get("delta")
        if isinstance(d, dict):
            parts.append(str(d.get("type", "")))
    ame = o.get("assistantMessageEvent")
    if isinstance(ame, dict):
        parts.append(str(ame.get("type", "")))
    if o.get("type") == "response" and "command" in o:
        parts.append(str(o["command"]))
    return "/".join(p for p in parts if p)


class Harness:
    def __init__(self, cmd, outdir, cwd):
        self.t0 = time.time()
        self.lines = []  # (seconds since start, epoch, text, object or None)
        self.cv = threading.Condition()
        self.eof = False
        self.wlock = threading.Lock()
        self.on_line = None
        self.err = open(os.path.join(outdir, "stderr.txt"), "wb")
        self.out = open(os.path.join(outdir, "stdout.jsonl"), "wb")
        self.inf = open(os.path.join(outdir, "stdin.jsonl"), "wb")
        self.tl = open(os.path.join(outdir, "timeline.tsv"), "w")
        self.p = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self.err,
                                  cwd=cwd, start_new_session=True)
        threading.Thread(target=self._read, daemon=True).start()

    def _tl(self, direction, text, now):
        with self.wlock:
            self.tl.write("%.3f\t%s\t%s\n" % (now - self.t0, direction, text))
            self.tl.flush()

    def _read(self):
        for raw in self.p.stdout:
            now = time.time()
            self.out.write(raw)
            self.out.flush()
            text = raw.decode("utf-8", "replace").rstrip("\r\n")
            try:
                obj = json.loads(text)
            except ValueError:
                obj = None
            if not isinstance(obj, dict):
                obj = None
            with self.cv:
                self.lines.append((now - self.t0, now, text, obj))
                self.cv.notify_all()
            self._tl("<", label(obj, text), now)
            if self.on_line is not None and obj is not None:
                try:
                    self.on_line(obj)
                except Exception as e:  # keep reading whatever happens
                    self._tl("!", "on_line: %r" % (e,), now)
        with self.cv:
            self.eof = True
            self.cv.notify_all()

    def send(self, obj):
        """Writes one JSON line to the harness; returns the epoch time, or None when the pipe is closed."""
        data = (json.dumps(obj, separators=(",", ":")) + "\n").encode()
        now = time.time()
        with self.wlock:
            self.inf.write(data)
            self.inf.flush()
            try:
                self.p.stdin.write(data)
                self.p.stdin.flush()
            except (BrokenPipeError, ValueError, OSError):
                return None
        self._tl(">", label(obj, ""), now)
        return now

    def wait(self, pred, timeout, start=0):
        """Index of the first line at or after start whose object satisfies pred; None on timeout or end of output."""
        end = time.time() + timeout
        i = start
        with self.cv:
            while True:
                while i < len(self.lines):
                    obj = self.lines[i][3]
                    if obj is not None and pred(obj):
                        return i
                    i += 1
                if self.eof:
                    return None
                left = end - time.time()
                if left <= 0:
                    return None
                self.cv.wait(min(left, 1.0))

    def kill(self, sig):
        try:
            os.killpg(self.p.pid, sig)
        except (ProcessLookupError, PermissionError):
            pass

    def close(self, grace=10):
        try:
            self.p.stdin.close()
        except Exception:
            pass
        try:
            self.p.wait(grace)
        except subprocess.TimeoutExpired:
            self.kill(signal.SIGTERM)
            try:
                self.p.wait(5)
            except subprocess.TimeoutExpired:
                self.kill(signal.SIGKILL)
                self.p.wait()
        self.kill(signal.SIGKILL)  # whatever the harness left running
        return self.p.returncode


def count(h, pred):
    return sum(1 for ln in h.lines if ln[3] is not None and pred(ln[3]))


def run_claude(h, a, kv, st):
    def user(text):
        return {"type": "user", "message": {"role": "user", "content": text}, "parent_tool_use_id": None}

    if a.no_turn:
        i = h.wait(lambda o: o.get("type") == "system", 10)
        kv("init_before_any_input", "yes" if i is not None else "no")
        return
    h.send(user(a.prompt))
    i = h.wait(lambda o: o.get("type") == "system" and o.get("subtype") == "init", 60)
    if i is not None:
        kv("session_id", h.lines[i][3].get("session_id"))
        kv("init_model", h.lines[i][3].get("model"))
    if a.steer:
        if a.steer_on == "tool":
            def pred(o):
                return o.get("type") == "assistant" and "tool_use" in json.dumps(o.get("message", {}))
        else:
            def pred(o):
                return o.get("type") == "stream_event" and "text_delta" in json.dumps(o.get("event", {}))
        i = h.wait(pred, a.timeout)
        if i is None:
            kv("steer_trigger", "never seen")
        else:
            st["steer_abs"] = h.send(user(a.steer))
            kv("steer_sent_s", round(time.time() - h.t0, 2))
    first = h.wait(lambda o: o.get("type") == "result", a.timeout)
    if first is None:
        kv("completed", "no (no result event)")
        return
    st["first_result_abs"] = h.lines[first][1]
    r = h.lines[first][3]
    if a.steer and st.get("steer_abs"):
        h.wait(lambda o: o.get("type") == "result", 20, first + 1)
    kv("results", count(h, lambda o: o.get("type") == "result"))
    kv("first_result_s", round(h.lines[first][0], 2))
    kv("result_text", str(r.get("result"))[:120])
    kv("completed", "yes" if not r.get("is_error") else "error %s" % r.get("subtype"))


def run_codex(h, a, kv, st):
    ids = [0]

    def request(method, params, timeout=30):
        ids[0] += 1
        rid = ids[0]
        start = len(h.lines)
        h.send({"id": rid, "method": method, "params": params})
        j = h.wait(lambda o: o.get("id") == rid and "method" not in o, timeout, start)
        return None if j is None else h.lines[j][3]

    def on_line(o):  # a request from the server (an approval): accept
        if "method" in o and "id" in o:
            h.send({"id": o["id"], "result": {"decision": "accept"}})
            kv("server_request", o["method"])

    h.on_line = on_line
    r = request("initialize", {"clientInfo": {"name": "m0", "title": "m0", "version": "0.0.0"}})
    if not r or "error" in r:
        kv("initialize", "FAILED " + short(r))
        return
    kv("initialize", "ok " + short(r.get("result"), 200))
    h.send({"method": "initialized", "params": {}})
    r = request("thread/start", {"cwd": a.cwd, "approvalPolicy": "never", "sandbox": "danger-full-access"})
    tid = dig(r, "result", "thread", "id")
    if not tid:
        kv("thread_start", "FAILED " + short(r))
        return
    kv("thread_id", tid)
    if a.no_turn:
        return
    r = request("turn/start", {"threadId": tid, "input": [{"type": "text", "text": a.prompt}]})
    turn = dig(r, "result", "turn", "id")
    if not turn:
        kv("turn_start", "FAILED " + short(r))
        return
    if a.steer:
        if a.steer_on == "tool":
            def pred(o):
                return o.get("method") == "item/started" and "ommandExecution" in json.dumps(o.get("params", {}))
        else:
            def pred(o):
                return o.get("method") == "item/agentMessage/delta"
        i = h.wait(pred, a.timeout)
        if i is None:
            kv("steer_trigger", "never seen")
        else:
            st["steer_abs"] = time.time()
            r = request("turn/steer", {"threadId": tid, "input": [{"type": "text", "text": a.steer}],
                                       "expectedTurnId": turn})
            kv("steer_response", short(r))
            if r is None or "error" in r:
                st["refused"] = True
    first = h.wait(lambda o: o.get("method") == "turn/completed", a.timeout)
    if first is None:
        kv("completed", "no (no turn/completed)")
        return
    st["first_result_abs"] = h.lines[first][1]
    status = dig(h.lines[first][3], "params", "turn", "status")
    if a.steer and st.get("steer_abs") and not st.get("refused"):
        h.wait(lambda o: o.get("method") == "turn/completed", 20, first + 1)
    kv("results", count(h, lambda o: o.get("method") == "turn/completed"))
    kv("turn_statuses", ",".join(str(dig(ln[3], "params", "turn", "status")) for ln in h.lines
                                 if ln[3] is not None and ln[3].get("method") == "turn/completed"))
    kv("first_result_s", round(h.lines[first][0], 2))
    kv("completed", "yes" if status == "completed" else str(status))


def run_pi(h, a, kv, st):
    ids = [0]

    def command(c, timeout=30):
        ids[0] += 1
        rid = "m0-%d" % ids[0]
        c = dict(c)
        c["id"] = rid
        start = len(h.lines)
        h.send(c)
        j = h.wait(lambda o: o.get("type") == "response" and o.get("command") == c["type"]
                   and o.get("id") in (rid, None), timeout, start)
        return None if j is None else h.lines[j][3]

    r = command({"type": "get_state"})
    kv("get_state_before", short(r))
    if a.no_turn:
        return
    r = command({"type": "prompt", "message": a.prompt})
    if r is None or r.get("success") is False:
        kv("prompt", "FAILED " + short(r))
        return
    if a.steer:
        if a.steer_on == "tool":
            def pred(o):
                return o.get("type") == "tool_execution_start"
        else:
            def pred(o):
                return o.get("type") == "message_update" and "text_delta" in json.dumps(o)
        i = h.wait(pred, a.timeout)
        if i is None:
            kv("steer_trigger", "never seen")
        else:
            st["steer_abs"] = time.time()
            r = command({"type": "steer", "message": a.steer})
            kv("steer_response", short(r))
            if r is None or r.get("success") is False:
                st["refused"] = True
    end = h.wait(lambda o: o.get("type") == "agent_settled", a.timeout)
    first = h.wait(lambda o: o.get("type") == "agent_end", 1)
    if first is None:
        kv("completed", "no (no agent_end)")
        return
    st["first_result_abs"] = h.lines[first][1]
    kv("agent_settled", "yes" if end is not None else "no")
    kv("results", count(h, lambda o: o.get("type") == "agent_end"))
    kv("first_result_s", round(h.lines[first][0], 2))
    err = [ln[2][:160] for ln in h.lines if ln[3] is not None and ln[3].get("type") == "agent_end"
           and '"errorMessage"' in ln[2]]
    kv("completed", "yes" if not err else "error " + err[0])
    r = command({"type": "get_state"})
    kv("get_state_after", short(r, 500))


def parse_ts(s):
    s = re.sub(r"(\.\d{6})\d+", r"\1", s)
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    return datetime.datetime.fromisoformat(s).timestamp()


def classify(a, st):
    """native: the steer text reached the model before the turn's first end; queued: after it."""
    if not a.steer:
        return None
    if not st.get("steer_abs"):
        return "unknown"
    if st.get("refused"):
        return "refused"
    seen = None
    try:
        with open(a.requests, encoding="utf-8", errors="replace") as f:
            for line in f:
                try:
                    r = json.loads(line)
                except ValueError:
                    continue
                if a.steer_marker in (r.get("body") or ""):
                    seen = parse_ts(r["time"])
                    break
    except OSError:
        return "unknown"
    if seen is None:
        return "unknown"
    first = st.get("first_result_abs")
    if first is not None and seen < first:
        return "native"
    return "queued"


def main():
    argv = sys.argv[1:]
    cmd = []
    if "--" in argv:
        i = argv.index("--")
        argv, cmd = argv[:i], argv[i + 1:]
    ap = argparse.ArgumentParser()
    ap.add_argument("proto", choices=["claude", "codex", "pi"])
    ap.add_argument("outdir")
    ap.add_argument("--tag", default="run")
    ap.add_argument("--prompt", default="Write the file as instructed, then report.")
    ap.add_argument("--steer", default="")
    ap.add_argument("--steer-on", default="stream", choices=["stream", "tool"])
    ap.add_argument("--steer-marker", default="M0STEER")
    ap.add_argument("--requests", default="")
    ap.add_argument("--no-turn", action="store_true")
    ap.add_argument("--idle", type=float, default=0)
    ap.add_argument("--timeout", type=float, default=120)
    ap.add_argument("--cwd", default=os.getcwd())
    a = ap.parse_args(argv)
    if not cmd:
        print("m0drive: no command after --", file=sys.stderr)
        return 2
    os.makedirs(a.outdir, exist_ok=True)

    def kv(k, v):
        print("KV %s.%s=%s" % (a.tag, k, str(v).replace("\n", " ")[:600]))
        sys.stdout.flush()

    t0 = time.time()
    st = {}
    h = Harness(cmd, a.outdir, a.cwd)
    try:
        {"claude": run_claude, "codex": run_codex, "pi": run_pi}[a.proto](h, a, kv, st)
        if a.idle > 0:
            time.sleep(a.idle)
            rss, pss, procs = tree_rss(h.p.pid)
            kv("rss_mib", round(rss / 1024.0, 1))
            kv("pss_mib", round(pss / 1024.0, 1))
            kv("rss_processes", len(procs))
            top = sorted(procs, key=lambda p: -p[2])[:5]
            kv("rss_top", ", ".join("%s:%.0f" % (p[1], p[2] / 1024.0) for p in top))
    except Exception as e:  # report it, and still stop the harness
        kv("driver_error", repr(e))
    rc = h.close()
    kv("exit_code_of_harness", rc)
    kv("elapsed_s", round(time.time() - t0, 1))
    c = classify(a, st)
    if c is not None:
        kv("steer_class", c)
    return 0


if __name__ == "__main__":
    sys.exit(main())
M0KIT_DRIVE
}

m0_emit_helpers() { # DIR: RSS of a process tree, the DNS name logger, the connect() summary
  cat >"$1/m0rss.py" <<'M0KIT_RSS'
#!/usr/bin/env python3
"""m0rss.py PID: resident memory of a process and everything below it (RSS counts shared pages once per process,
PSS shares them out)."""
import os
import sys


def tree_rss(root):
    kids = {}
    names = {}
    for d in os.listdir("/proc"):
        if not d.isdigit():
            continue
        try:
            with open("/proc/%s/stat" % d) as f:
                stat = f.read()
        except OSError:
            continue
        lp, rp = stat.find("("), stat.rfind(")")
        if lp < 0 or rp < 0:
            continue
        rest = stat[rp + 2:].split()
        try:
            ppid = int(rest[1])
        except (IndexError, ValueError):
            continue
        names[int(d)] = stat[lp + 1:rp]
        kids.setdefault(ppid, []).append(int(d))
    todo, seen = [root], []
    while todo:
        p = todo.pop()
        if p in seen:
            continue
        seen.append(p)
        todo.extend(kids.get(p, []))
    rss = pss = 0
    procs = []
    for p in seen:
        r = 0
        try:
            with open("/proc/%d/status" % p) as f:
                for line in f:
                    if line.startswith("VmRSS:"):
                        r = int(line.split()[1])
                        break
        except OSError:
            continue
        ps = 0
        try:
            with open("/proc/%d/smaps_rollup" % p) as f:
                for line in f:
                    if line.startswith("Pss:"):
                        ps = int(line.split()[1])
                        break
        except OSError:
            pass
        rss += r
        pss += ps
        procs.append((p, names.get(p, "?"), r))
    return rss, pss, procs


if __name__ == "__main__":
    rss, pss, procs = tree_rss(int(sys.argv[1]))
    print("rss_mib=%.1f" % (rss / 1024.0))
    print("pss_mib=%.1f" % (pss / 1024.0))
    print("processes=%d" % len(procs))
M0KIT_RSS
  cat >"$1/m0dns.py" <<'M0KIT_DNS'
#!/usr/bin/env python3
"""m0dns.py LOGFILE: answers every DNS query on 127.0.0.53:53 with NXDOMAIN and logs "name qtype", so that the names a
harness looks up are known when it has no network."""
import socket
import sys

log = open(sys.argv[1], "a", buffering=1)
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.bind(("127.0.0.53", 53))
while True:
    data, addr = s.recvfrom(2048)
    if len(data) < 17:
        continue
    i = 12
    labels = []
    while i < len(data) and data[i] != 0:
        n = data[i]
        labels.append(data[i + 1:i + 1 + n].decode("ascii", "replace"))
        i += 1 + n
    qtype = int.from_bytes(data[i + 1:i + 3], "big") if i + 3 <= len(data) else 0
    log.write("%s %d\n" % (".".join(labels), qtype))
    s.sendto(data[:2] + b"\x81\x83" + data[4:6] + b"\x00\x00\x00\x00\x00\x00" + data[12:i + 5], addr)
M0KIT_DNS
  cat >"$1/m0connect.py" <<'M0KIT_CONNECT'
#!/usr/bin/env python3
"""m0connect.py STRACE_FILE: the distinct addresses a traced process tree tried to connect to."""
import re
import sys

pat = re.compile(r'connect\(\d+, \{sa_family=(AF_INET6?|AF_UNIX)(.*?)\}, \d+\)\s+=\s+(-?\d+)(?: (\w+))?')
seen = {}
total = 0
for line in open(sys.argv[1], errors="replace"):
    m = pat.search(line)
    if not m:
        continue
    fam, rest, rc, err = m.groups()
    total += 1
    if fam == "AF_UNIX":
        mm = re.search(r'sun_path=@?"([^"]*)"', rest)
        addr = "unix:" + (mm.group(1) if mm else "?")
    else:
        port = re.search(r'sin6?_port=htons\((\d+)\)', rest)
        a = re.search(r'inet_addr\("([^"]+)"\)', rest) or re.search(r'inet_pton\(AF_INET6, "([^"]+)"', rest)
        addr = "%s:%s" % (a.group(1) if a else "?", port.group(1) if port else "?")
    seen.setdefault(addr, set()).add(err or ("ok" if int(rc) >= 0 else rc))


def local(a):
    return a.startswith("unix:") or a.startswith("127.") or a.startswith("::1:")


def fmt(items):
    return ",".join("%s(%s)" % (a, "/".join(sorted(seen[a]))) for a in items)


print("connect_attempts=%d" % total)
print("connect_external=%s" % (fmt(sorted(a for a in seen if not local(a))) or "none"))
print("connect_loopback=%s" % (fmt(sorted(a for a in seen if a.startswith(("127.", "::1:")))) or "none"))
print("connect_unix=%s" % (fmt(sorted(a for a in seen if a.startswith("unix:")))[:300] or "none"))
M0KIT_CONNECT
}

m0_emit_kit() { # DIR
  m0_emit_guest "$1"
  m0_emit_drive "$1"
  m0_emit_helpers "$1"
}

# ---------------------------------------------------------------------------
# Running something in the sandbox.
# ---------------------------------------------------------------------------
# m0_x SECONDS ARGS...: a command in the sandbox. Its output goes to the screen,
# to $M0_CALL (this call) and to $M0_LOG (all calls); returns its exit code.
m0_x() {
  local secs=$1 rc=0
  shift
  set +e
  BBRAFT_API_KEY=$api_key "$B" exec "$M0_ID" --timeout "$secs" --stream -- "$@" 2>&1 | tee "$M0_CALL"
  rc=${PIPESTATUS[0]}
  set -e
  cat "$M0_CALL" >>"$M0_LOG"
  return "$rc"
}

# m0_step SECONDS ARGS...: m0_x, then the M0FAIL lines of its output (and a bad
# exit status) are added to M0_FAILS.
m0_step() {
  local rc=0 n left secs=$1
  shift
  # The whole guest part has M0_BUDGET_S seconds (75 min) from the end of m0-prepare: a step that
  # would start after that is a FAIL, one that would run past it is cut short.
  left=$((M0_DEADLINE - $(date +%s)))
  if [ "$left" -lt 30 ]; then
    M0_FAILS=$((M0_FAILS + 1))
    printf 'M0FAIL host out of time (the %ss budget of the guest part is used up): %s\n' "$M0_BUDGET_S" "${*:2}" | tee -a "$M0_LOG"
    return 0
  fi
  [ "$secs" -le "$left" ] || secs=$left
  set -- "$secs" "$@"
  m0_x "$@" || rc=$?
  n=$(grep -c '^M0FAIL ' "$M0_CALL" || true)
  M0_FAILS=$((M0_FAILS + n))
  if [ "$rc" != 0 ]; then
    M0_FAILS=$((M0_FAILS + 1))
    printf 'M0FAIL host the sandbox command exited %s: %s\n' "$rc" "${*:2}" | tee -a "$M0_LOG"
  fi
}

# m0_end ends a stage: FAIL when any step failed.
m0_end() {
  [ "$M0_FAILS" = 0 ] || e2e_fail "$M0_FAILS step(s) failed: see the M0FAIL lines above"
  e2e_pass
}

m0_g() { printf '%s/m0g.sh\n' "$M0_GUEST"; }

# ---------------------------------------------------------------------------
# Set-up stage.
# ---------------------------------------------------------------------------
stage_m0_prepare() {
  e2e_stage "m0-prepare"
  M0_OUT=$E2E_OUT/m0-$(date +%Y%m%d-%H%M%S)
  mkdir -p "$M0_OUT/kit" "$M0_OUT/fixtures"
  M0_LOG=$M0_OUT/guest.log
  M0_CALL=$M0_OUT/call.out
  : >"$M0_LOG"
  CGO_ENABLED=0 go build -o "$M0_OUT/kit/llmmock" ./internal/llmmock/cmd/llmmock ||
    e2e_fail "build internal/llmmock/cmd/llmmock"
  echo "llmmock: $(stat -c %s "$M0_OUT/kit/llmmock") bytes, sha256 $(sha256sum "$M0_OUT/kit/llmmock" | cut -c1-16)..., $(ldd "$M0_OUT/kit/llmmock" 2>&1 | head -n 1)"
  m0_emit_kit "$M0_OUT/kit"
  M0_ID=$(e2e5_new m0 "$M0_TYPE" '{"ttlSeconds": 21600}')
  [[ $M0_ID == bx_* ]] || e2e_fail "no sandbox id"
  echo "sandbox $M0_ID of type $M0_TYPE"
  BBRAFT_API_KEY=$api_key "$B" push "$M0_ID" "$M0_OUT/kit" --to "$M0_GUEST" >"$work/logs/m0-push.out" 2>&1 ||
    e2e_fail "push the kit: $(tail -c 300 "$work/logs/m0-push.out" | e2e_redact)"
  m0_x 60 chmod +x "$M0_GUEST/llmmock" "$(m0_g)" "$M0_GUEST/m0drive.py" || e2e_fail "chmod in the sandbox"
  m0_x 180 bash "$(m0_g)" facts || e2e_fail "the facts step failed in the sandbox"
  m0_x 60 bash "$(m0_g)" repo || e2e_fail "the repo step failed in the sandbox"
  M0_DEADLINE=$(($(date +%s) + M0_BUDGET_S))
  echo "INFO m0: output in $M0_OUT (guest.log, fixtures/); the guest part has ${M0_BUDGET_S}s"
  e2e_pass
}

# ---------------------------------------------------------------------------
# Feature stages.
# ---------------------------------------------------------------------------
stage_m0_install() {
  e2e_stage "m0-install"
  local h
  M0_FAILS=0
  for h in "${M0_HARNESSES[@]}"; do
    m0_step 900 bash "$(m0_g)" install "$h"
  done
  m0_step 300 bash "$(m0_g)" antigravity
  m0_end
}

stage_m0_mock_run() {
  e2e_stage "m0-mock-run"
  local h
  M0_FAILS=0
  for h in "${M0_HARNESSES[@]}"; do
    m0_step 300 bash "$(m0_g)" mockrun "$h"
  done
  m0_end
}

stage_m0_steer() {
  e2e_stage "m0-steer"
  local h
  M0_FAILS=0
  for h in "${M0_HARNESSES[@]}"; do
    m0_step 600 bash "$(m0_g)" steer "$h"
  done
  m0_end
}

stage_m0_offline() {
  e2e_stage "m0-offline"
  local h
  M0_FAILS=0
  m0_step 300 bash "$(m0_g)" prep-offline
  for h in codex; do
    m0_step 540 bash "$(m0_g)" offline "$h"
  done
  m0_end
}

stage_m0_idle_rss() {
  e2e_stage "m0-idle-rss"
  local h
  M0_FAILS=0
  for h in "${M0_HARNESSES[@]}"; do
    m0_step 300 bash "$(m0_g)" idle "$h"
  done
  m0_end
}

stage_m0_desktop_prereq() {
  e2e_stage "m0-desktop-prereq"
  M0_FAILS=0
  m0_step 1200 bash "$(m0_g)" desktop
  m0_end
}

# stage_m0_summary decodes the sandbox's output, prints every M0 line grouped
# by harness, writes the facts machine-readable and cuts the fixtures out into
# files. It never fails the run.
#
# The log holds the command stream's NDJSON frames ({"type":"stdout","data":
# ...}) next to the host's own lines: the stdout data of the frames is joined
# into decoded.txt first (one guest line may span frames), host lines are kept
# as they are, and everything below reads decoded.txt. facts.tsv has one
# "harness<TAB>key<TAB>value" row per M0 line; facts.json maps harness to
# {key: value} (a repeated key keeps its last value).
stage_m0_summary() {
  e2e_stage "m0-summary"
  local n decoded=$M0_OUT/decoded.txt
  python3 - "$M0_LOG" "$decoded" "$M0_OUT/facts.tsv" "$M0_OUT/facts.json" <<'M0KIT_DECODE'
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
    if len(parts) < 3 or parts[0] != "M0":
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
print("facts: %d rows for %d harnesses in %s and %s" % (len(rows), len(facts), tsv, js))
M0KIT_DECODE
  python3 - "$decoded" "$M0_OUT/fixtures" <<'M0KIT_EXTRACT'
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
M0KIT_EXTRACT
  echo "=== M0 SUMMARY BEGIN"
  grep '^M0 ' "$decoded" | sort -s -k2,2 || true
  echo "=== M0 SUMMARY END"
  n=$(grep -c '^M0FAIL ' "$decoded" || true)
  echo "M0FAIL lines: $n"
  grep '^M0FAIL ' "$decoded" || true
  echo "INFO m0: the log and the decoded fixtures are in $M0_OUT"
  e2e_pass
}

e2e3_main
exit "$e2e3_failures"
