#!/usr/bin/env bash
# Local checks of e2e-p4.sh that need no VM, no Postgres and no root:
#
#   bash deploy/dev/e2e-p4-selftest.sh
#
#  1. bash -n on the scripts, and shellcheck when it is installed;
#  2. the reader against deploy/dev/logsfake: good pages in several sizes must
#     pass, and a hole, an overlap, an unexpected gap, a wrong hash and the
#     other bad answers must each FAIL (a declared gap passes, an undeclared or
#     a missing one fails);
#  3. outputgen's own check on the joined output, as the script uses it;
#  4. e2e-p4.sh sourced as a library: every stage it lists is a function;
#  5. the helpers of e2e-p4-env.sh and e2e-p4-tool.py against stand-ins on
#     loopback and planted files: each check must pass on good input and FAIL on
#     the fault it is there for;
#  6. the verdicts of e2e-p4-start.sh and of the released deletion (e2e-p1.sh),
#     each with a fake that passes and one that fails, and the tests of the
#     helpers deploy/dev/gitsrv and deploy/dev/snapprobe.
#
# Needs go, curl, jq, base64, python3 and sha256sum. Run it from the repository root.
set -euo pipefail
export PYTHONDONTWRITEBYTECODE=1 # no __pycache__ in the tree

here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
repo=$(cd -- "$here/../.." && pwd)
cd "$repo"
tmp=$(mktemp -d)
fake_pid=""
cleanup() {
  [ -z "$fake_pid" ] || kill "$fake_pid" 2>/dev/null || true
  rm -rf -- "$tmp"
}
trap cleanup EXIT

passed=0
failed=0
ok() { passed=$((passed + 1)); printf 'ok   %s\n' "$1"; }
bad() { failed=$((failed + 1)); printf 'FAIL %s\n' "$1"; }

# --- 1. syntax --------------------------------------------------------------
scripts=(e2e-p4.sh e2e-p4-reader.sh e2e-p4-env.sh e2e-p4-start.sh e2e-p4-data.sh e2e-p4-sink.sh e2e-p4-selftest.sh)
for f in "${scripts[@]}"; do
  if bash -n "$here/$f"; then ok "bash -n $f"; else bad "bash -n $f"; fi
done
if command -v shellcheck >/dev/null 2>&1 && shellcheck --version >/dev/null 2>&1; then
  if shellcheck -x -S warning "$here/e2e-p4.sh" "$here/e2e-p4-reader.sh" "$here/e2e-p4-selftest.sh"; then
    ok "shellcheck"
  else
    bad "shellcheck"
  fi
  for f in e2e-p4-env.sh e2e-p4-start.sh e2e-p4-data.sh e2e-p4-sink.sh; do
    if shellcheck -S warning "$here/$f"; then ok "shellcheck $f"; else bad "shellcheck $f"; fi
  done
else
  echo "skip shellcheck is not installed"
fi

# --- 2. the reader against the stand-in --------------------------------------
go build -o "$tmp/logsfake" ./deploy/dev/logsfake
go build -o "$tmp/outputgen" ./deploy/dev/outputgen
setsid "$tmp/logsfake" -addr-file "$tmp/addr" >"$tmp/logsfake.log" 2>&1 &
fake_pid=$!
for _ in $(seq 100); do [ -s "$tmp/addr" ] && break; sleep 0.1; done
[ -s "$tmp/addr" ] || { echo "logsfake did not start"; exit 1; }

E2E4_API="http://$(cat "$tmp/addr")"
export E2E4_API
export E2E4_TMP=$tmp/work
mkdir -p "$E2E4_TMP"
E2E4_CURLRC=$tmp/curlrc
printf 'header = "Authorization: Bearer selftest-not-a-key"\n' >"$E2E4_CURLRC"
chmod 600 "$E2E4_CURLRC"
# shellcheck source=deploy/dev/e2e-p4-reader.sh
source "$here/e2e-p4-reader.sh"

curl -fsS "$E2E4_API/blob" -o "$tmp/blob"
size=$(stat -c %s "$tmp/blob")
sha=$(sha256sum "$tmp/blob" | cut -d' ' -f1)
{ head -c 100 "$tmp/blob"; tail -c +201 "$tmp/blob"; } >"$tmp/blob-gapped"
sha_gapped=$(sha256sum "$tmp/blob-gapped" | cut -d' ' -f1)

# expect_pass NAME CMD...: the reader must succeed (it runs in a subshell, as the
# stages call it).
expect_pass() {
  local name=$1
  shift
  if ("$@") >"$tmp/out" 2>&1; then ok "$name"; else bad "$name: $(tr '\n' ' ' <"$tmp/out" | cut -c1-300)"; fi
}
# expect_fail NAME WORDS CMD...: it must fail, and say WORDS.
expect_fail() {
  local name=$1 words=$2
  shift 2
  if ("$@") >"$tmp/out" 2>&1; then
    bad "$name: the reader accepted it"
  elif grep -q -- "$words" "$tmp/out"; then
    ok "$name"
  else
    bad "$name: failed, but not with '$words': $(tr '\n' ' ' <"$tmp/out" | cut -c1-300)"
  fi
}

for page in 1 7 4095 4096 9999 10000 1048576; do
  # Page 1 over 10000 bytes is 10000 requests: keep it for a short read.
  if [ "$page" = 1 ]; then continue; fi
  expect_pass "good, pages of $page" e2e4_logs_verify sbx good stdout "$page" "$size" "$sha"
done
curl -fsS "$E2E4_API/blob?small=1" -o "$tmp/blob-small"
small_sha=$(sha256sum "$tmp/blob-small" | cut -d' ' -f1)
expect_pass "good, pages of 1 over a 300-byte output" e2e4_logs_verify sbx small stdout 1 300 "$small_sha"
expect_fail "pages of 1 over a 300-byte output, wrong hash" "SHA-256" e2e4_logs_verify sbx small stdout 1 300 "$sha"
expect_pass "gapped with the gap declared" e2e4_logs_verify sbx gapped stdout 4096 "$size" "$sha_gapped" 100-200
expect_pass "gapped with the gap declared, pages of 7" e2e4_logs_verify sbx gapped stdout 7 "$size" "$sha_gapped" 100-200
expect_fail "gapped without a declaration" "not a declared gap" e2e4_logs_verify sbx gapped stdout 4096 "$size" "$sha_gapped"
expect_fail "a declared gap that is not there" "declared gap 100-200 was not in the output" \
  e2e4_logs_verify sbx good stdout 4096 "$size" "$sha" 100-200
expect_fail "a declared gap with the wrong end" "not a declared gap" \
  e2e4_logs_verify sbx gapped stdout 4096 "$size" "$sha_gapped" 100-201
expect_fail "hole inside a page" "a hole inside the page" e2e4_logs_verify sbx hole stdout 4096 "$size" "$sha"
expect_fail "overlap" "an overlap of 5 bytes" e2e4_logs_verify sbx overlap stdout 4096 "$size" "$sha"
expect_fail "unexpected gap" "not a declared gap" e2e4_logs_verify sbx skip stdout 4096 "$size" "$sha"
expect_fail "wrong hash" "SHA-256" e2e4_logs_verify sbx badhash stdout 4096 "$size" "$sha"
expect_fail "wrong size wanted" "size $size, want" e2e4_logs_verify sbx good stdout 4096 $((size + 1)) "$sha"
expect_fail "stuck reader" "no progress" e2e4_logs_verify sbx stuck stdout 4096 "$size" "$sha"
expect_fail "done too early" "done at nextOffset" e2e4_logs_verify sbx earlydone stdout 4096 "$size" "$sha"
expect_fail "never done" "no progress and not done" e2e4_logs_verify sbx live stdout 4096 "$size" "$sha"
expect_fail "HTTP 500" "HTTP 500" e2e4_logs_verify sbx err500 stdout 4096 "$size" "$sha"
expect_fail "not JSON" "not the expected JSON" e2e4_logs_verify sbx notjson stdout 4096 "$size" "$sha"
expect_fail "not base64" "not base64" e2e4_logs_verify sbx badbase64 stdout 4096 "$size" "$sha"
expect_fail "another command's answer" "someone-else" e2e4_logs_verify sbx wrongid stdout 4096 "$size" "$sha"
expect_fail "utf8 instead of base64" "encoding 'utf8'" e2e4_logs_verify sbx utf8 stdout 4096 "$size" "$sha"
expect_fail "bad page size" "bad page size" e2e4_logs_verify sbx good stdout 0 "$size" "$sha"
expect_fail "page size over the limit" "bad page size" e2e4_logs_verify sbx good stdout 1048577 "$size" "$sha"

# The running case: a command that is not done yet reads as far as it goes.
live_prefix() {
  E2E4_UNTIL=caught-up
  e2e4_read_logs sbx live stdout 4096 "$tmp/live.bin" || return 1
  [ "$E2E4_GOT" = "$size" ] && [ "$E2E4_DONE" = false ] || { echo "got $E2E4_GOT done $E2E4_DONE"; return 1; }
  cmp -s "$tmp/live.bin" "$tmp/blob"
}
expect_pass "a running command: all it has, not done" live_prefix

# --- 3. outputgen's check as the script uses it -----------------------------
E2E4_GEN=$tmp/outputgen
spec="-n 100000 -pattern mix -write 7,4096"
"$E2E4_GEN" $spec -out stdout >"$tmp/gen.out" 2>/dev/null
check_full() { "$E2E4_GEN" $spec -out stdout -check "$1"; }
if check_full "$tmp/gen.out" >/dev/null; then ok "outputgen -check accepts its own output"; else bad "outputgen -check accepts its own output"; fi
head -c 50000 "$tmp/gen.out" >"$tmp/half"
if "$E2E4_GEN" $spec -out stdout -check "$tmp/half" -prefix >/dev/null; then ok "outputgen -check -prefix accepts a half"; else bad "outputgen -check -prefix accepts a half"; fi
if check_full "$tmp/half" >/dev/null; then bad "outputgen -check accepted a half as the whole"; else ok "outputgen -check refuses a half as the whole"; fi
# The failure message of a wrong hash names the offset.
cp "$tmp/gen.out" "$tmp/flip"
printf '\x00\x00' | dd of="$tmp/flip" bs=1 seek=777 conv=notrunc status=none
want_sha=$("$E2E4_GEN" $spec -out stdout -dry -sha-out "$tmp/sums" && awk '{print $2}' "$tmp/sums")
sha_flip=$(sha256sum "$tmp/flip" | cut -d' ' -f1)
if [ "$sha_flip" != "$want_sha" ]; then ok "the flipped copy hashes differently"; else bad "the flipped copy hashes the same"; fi
out=$(check_full "$tmp/flip" || true)
case $out in "differs at offset 777"*) ok "outputgen names the offset of the first difference" ;; *) bad "outputgen said '$out'" ;; esac

# --- 3b. the script's own verification against real outputgen bytes ---------
# logsfake serves NAME.stdout and NAME.stderr from a directory; the manifest
# says what the commands were, e2e4_verify_all derives the expected size and
# SHA-256 from outputgen and reads every stream in each page size.
files=$tmp/files
mkdir -p "$files" "$tmp/w/p4" "$tmp/w/secrets" "$tmp/w/logs"
spec_a="-n 100000 -write 997 -end none"
spec_b="-n 1 -end none"
"$E2E4_GEN" $spec_a -out stdout >"$files/cmdA.stdout"
"$E2E4_GEN" $spec_a -out stderr 2>"$files/cmdA.stderr" >/dev/null
"$E2E4_GEN" $spec_b -out stdout >"$files/cmdB.stdout"
: >"$files/cmdB.stderr"
kill "$fake_pid" 2>/dev/null || true
rm -f "$tmp/addr"
setsid "$tmp/logsfake" -addr-file "$tmp/addr" -dir "$files" >"$tmp/logsfake2.log" 2>&1 &
fake_pid=$!
for _ in $(seq 100); do [ -s "$tmp/addr" ] && break; sleep 0.1; done
printf 'sbx\tlabelA\tsync\tcmdA\tboth\t%s\t0\t-\t-\nsbx\tlabelB\tstream\tcmdB\tstdout\t%s\t0\t-\t-\n' \
  "$spec_a" "$spec_b" >"$tmp/w/p4/manifest.tsv"
verify_manifest() {
  (
    set -euo pipefail
    export E2E_REDACT_FILE=$tmp/w/redact
    : >"$E2E_REDACT_FILE"
    E2E_P4_LIB=1 source "$here/e2e-p4.sh" >/dev/null 2>&1
    work=$tmp/w E2E4_GEN=$tmp/outputgen E2E4_TMP=$tmp/work stage_name=selftest e2e_results=()
    E2E4_API="http://$(cat "$tmp/addr")" E2E4_CURLRC=$tmp/curlrc
    e2e4_verify_all sbx 1 4095 1048576
  )
}
expect_pass "e2e4_verify_all: two commands, every stream, pages of 1, 4095 and 1 MiB" verify_manifest
if verify_manifest 2>&1 | grep -q "compared 2 commands of sbx"; then ok "e2e4_verify_all says what it compared"; else bad "e2e4_verify_all says what it compared"; fi
cp "$files/cmdA.stderr" "$tmp/cmdA.stderr.good"
printf 'X' | dd of="$files/cmdA.stderr" bs=1 seek=54321 conv=notrunc status=none
expect_fail "e2e4_verify_all: one wrong byte in stderr names its offset" "differs at offset 54321" verify_manifest
cp "$tmp/cmdA.stderr.good" "$files/cmdA.stderr"
head -c 99999 "$tmp/cmdA.stderr.good" >"$files/cmdA.stderr"
expect_fail "e2e4_verify_all: a missing last byte" "SHA-256\|size" verify_manifest
cp "$tmp/cmdA.stderr.good" "$files/cmdA.stderr"
expect_pass "e2e4_verify_all: restored, passes again" verify_manifest

# --- 3c. the secret scan reaches every log of the run -----------------------
scanw=$tmp/scan
planted="planted-secret-$(head -c 8 /dev/urandom | od -An -tx1 | tr -d ' \n')"
scan_run() { # prints what the scan names
  (
    set -euo pipefail
    export E2E_REDACT_FILE=$tmp/w/redact
    E2E_P4_LIB=1 source "$here/e2e-p4.sh" >/dev/null 2>&1
    work=$scanw
    mapfile -t paths < <(e2e4_scan_paths)
    e2e3_scan "$work/secrets/scan.list" "${paths[@]}" "$work/secrets/node-journal.txt"
  )
}
for rel in logs/server-logs.log logs/server-inst2.log n-b/node.log n-c/node.log logs/server-api.log; do
  rm -rf "$scanw"
  mkdir -p "$scanw/secrets" "$scanw/logs" "$scanw/n-b" "$scanw/n-c"
  printf '%s\n' "$planted" >"$scanw/secrets/scan.list"
  : >"$scanw/secrets/node-journal.txt"
  for f in logs/server-logs.log logs/server-inst2.log logs/server-api.log n-b/node.log n-c/node.log; do
    echo "an ordinary line" >"$scanw/$f"
  done
  got=$(scan_run || true)
  [ -z "$got" ] && ok "scan: clean logs name nothing ($rel)" || bad "scan: clean logs named '$got'"
  echo "token=$planted" >>"$scanw/$rel"
  got=$(scan_run || true)
  case $got in *"$scanw/$rel"*) ok "scan names $rel" ;; *) bad "scan did not name $rel (said '$got')" ;; esac
done
# Without node b's or node c's directory the scan still runs.
rm -rf "$scanw/n-b" "$scanw/n-c"
if scan_run >/dev/null 2>&1 || [ $? -le 1 ]; then ok "scan: runs when node b and node c never existed"; else bad "scan: fails without node b and c"; fi

# --- 3d. the damaged-source proof against stubs of the API and the database ---
# stub_run SEQUENCE... runs e4_resume_must_fail (or e4_wait_archived with
# WAIT=1) with a state query that answers the words in turn (the last one for
# ever) and a resume that answers $RESUME_CODE.
stub_run() {
  (
    set -euo pipefail
    export E2E_REDACT_FILE=$tmp/w/redact
    E2E_P4_LIB=1 source "$here/e2e-p4.sh" >/dev/null 2>&1
    stage_name=selftest e2e_results=()
    printf '%s\n' "$@" >"$tmp/seq"
    stub_state() {
      local first
      first=$(head -n 1 "$tmp/seq")
      [ "$(wc -l <"$tmp/seq")" -le 1 ] || sed -i 1d "$tmp/seq"
      printf '%s\n' "$first"
    }
    stub_resume() { printf '%s\n' "${RESUME_CODE:-202}"; }
    stub_evidence() { echo "error_reason=stub resume job last_error=stub"; }
    # shellcheck disable=SC2034 # read by the functions of e2e-p4.sh called below
    E2E4_STATE_FN=stub_state E2E4_RESUME_FN=stub_resume E2E4_EVIDENCE_FN=stub_evidence
    # shellcheck disable=SC2034 # the same
    E2E4_ARCHIVE_LIMIT=3 E2E4_RESUME_LIMIT=3
    if [ "${WAIT:-}" = 1 ]; then e4_wait_archived sbx; else e4_resume_must_fail sbx; fi
  )
}
RESUME_CODE=409 expect_fail "resume refused: FAILS, not proof of damage" "was refused (HTTP 409)" stub_run provisioning archived
RESUME_CODE=503 expect_fail "resume refused with 503: FAILS" "was refused (HTTP 503)" stub_run archived
expect_pass "accepted, provisioning, then archived: passes" stub_run provisioning cloning archived
expect_pass "accepted, then error: passes" stub_run provisioning error
expect_fail "accepted, then ready: FAILS at once" "damage was no damage" stub_run provisioning ready
expect_fail "accepted, then running: FAILS" "damage was no damage" stub_run provisioning running
expect_fail "accepted, then idle: FAILS" "damage was no damage" stub_run idle
expect_fail "accepted, never ending: FAILS" "still 'provisioning' after 3s" stub_run provisioning
expect_fail "accepted, then cancelled: FAILS" "ended in 'cancelled'" stub_run provisioning cancelled
WAIT=1 expect_pass "crashed source: archived after a while" stub_run running running archived
WAIT=1 expect_fail "crashed source: never archived" "want archived" stub_run running
WAIT=1 expect_fail "crashed source: error instead of archived" "not archived" stub_run running error

# --- 4. the script as a library ---------------------------------------------
if listed=$(E2E_P4_LIB=1 bash -c 'set +e; source "$1" 2>&1; printf "%s\n" "${E2E4_SETUP_STAGES[@]}" "${E2E3_STAGES[@]}"' _ "$here/e2e-p4.sh"); then
  missing=""
  for fn in $(printf '%s\n' "$listed" | grep '^stage_'); do
    E2E_P4_LIB=1 bash -c 'source "$1" >/dev/null 2>&1; declare -F "$2" >/dev/null' _ "$here/e2e-p4.sh" "$fn" || missing="$missing $fn"
  done
  if [ -z "$missing" ]; then ok "every listed stage is a function"; else bad "stages without a function:$missing"; fi
  for want in stage_p4_output_running stage_p4_output_stopped stage_p4_output_node_down stage_p4_output_other_node \
    stage_p4_output_no_store stage_p4_output_cap stage_p4_output_crash stage_p4_output_qemu_killed \
    stage_p4_output_guest_log stage_p4_fork_older stage_p4_env_start stage_p4_env_held stage_p4_env_noenv \
    stage_p4_env_share stage_p4_env_root_environ stage_p4_env_old_node stage_p4_env_restart stage_p4_monitor \
    stage_p4_copy_process_ids stage_p4_env_secret_scan stage_p4_env_old_guest stage_p4_clone \
    stage_p4_setup stage_p4_env_upgrade stage_p4_delete_proof stage_p4_delete_offline stage_p4_monitoring_off \
    stage_p4_zdr stage_p4_telemetry stage_p4_sink; do
    case $'\n'$listed$'\n' in *$'\n'"$want"$'\n'*) ;; *) bad "stage $want is not run"; missing=x ;; esac
  done
  [ -n "${missing:-}" ] || ok "the 30 stages of the plan are all run"
else
  bad "sourcing e2e-p4.sh as a library failed"
fi

# --- 5. the stages about environments, monitoring and copies ------------------
tool=$here/e2e-p4-tool.py
ew=$tmp/env
mkdir -p "$ew/secrets" "$ew/p4" "$ew/logs" "$ew/probes"
env_lib() { # CMD...: a command with the script's functions, its files under $ew
  (
    set -euo pipefail
    export E2E_REDACT_FILE=$ew/redact
    : >"$E2E_REDACT_FILE"
    E2E_P4_LIB=1 source "$here/e2e-p4.sh" >/dev/null 2>&1
    # shellcheck disable=SC2034 # read by the sourced functions
    work=$ew stage_name=selftest e2e_results=() api_key=selftest-key quota_key=selftest-quota E2E4_PROBES=$ew/probes
    "$@"
  )
}
until_ok() { # CMD...: waits for an event, at most 30 s, however busy the machine is
  local i
  for ((i = 0; i < 300; i++)); do
    if "$@" >/dev/null 2>&1; then return 0; fi
    sleep 0.1
  done
  echo "not within 30 s: $*"
  return 1
}
lines() { [ "$(wc -l <"$1")" -ge "$2" ]; } # FILE COUNT
same() { [ "$1" = "$2" ] || { echo "got '$1', want '$2'"; return 1; }; }

# Choosing stages.
pick_is() { same "$(env_lib e2e4_pick "$1" | tr '\n' ' ')" "$2"; }
expect_pass "E2E_ONLY: in the script's order, the secret scan always" pick_is monitor,env-held \
  "stage_p4_env_held stage_p4_monitor stage_p4_secret_scan "
expect_pass "E2E_ONLY: the names the stages print" pick_is "p4-output-cap validate-api-v1-live secret-scan" \
  "stage_p4_output_cap stage_validate_live stage_p4_secret_scan "
expect_pass "E2E_ONLY: the stages of the P24 run" pick_is \
  env-root-environ,env-noenv,env-secret-scan,env-old-guest,clone,setup,env-upgrade,delete-proof,delete-offline,monitoring-off,zdr,telemetry \
  "stage_p4_env_noenv stage_p4_env_root_environ stage_p4_env_secret_scan stage_p4_env_old_guest stage_p4_clone stage_p4_setup stage_p4_env_upgrade stage_p4_delete_proof stage_p4_delete_offline stage_p4_monitoring_off stage_p4_zdr stage_p4_telemetry stage_p4_secret_scan "
expect_fail "E2E_ONLY: an unknown stage" "there is no stage 'env-hold'" env_lib e2e4_pick env-held,env-hold
expect_fail "E2E_ONLY: no stage at all" "names no stage" env_lib e2e4_pick ,
only_lib() { E2E_ONLY=$1 E2E_P4_LIB=1 bash -c 'source "$1"; echo "stages: ${E2E3_STAGES[*]}"' _ "$here/e2e-p4.sh"; }
expect_fail "E2E_ONLY: the script stops at an unknown stage" "there is no stage" only_lib nothing
expect_pass "E2E_ONLY: the script runs what was chosen" \
  bash -c '[[ $1 == *"stages: stage_p4_env_start stage_p4_secret_scan" ]]' _ "$(only_lib env-start 2>&1)"

# A planted environment, with an API that only keeps what it is sent.
env_make() {
  e2e4_call() {
    printf '%s\n' "$*" >>"$ew/calls"
    if [ "$3" = env-create ]; then echo '{"environments":[{"id":"env-1","name":"base"},{"id":"env-2","name":"e2e-one"}]}' >"$ew/secrets/env-create.body"; fi
  }
  rm -rf "$ew/secrets/env-one" "$ew/calls"
  e2e4_env_make key one "$@"
  same "$(grep -c '' "$ew/calls")" 2
  grep -q "PUT /environments/env-2 $ew/secrets/env-one/put.json" "$ew/calls"
}
env_make_default() { env_make "$@" && jq -e --argjson d "$([ "${1:-}" = default ] && echo true || echo null)" '.isDefault == $d' "$ew/secrets/env-one/put.json"; }
expect_pass "environment: made with two calls, not the default" env_lib env_make_default
expect_pass "environment: made as the default" env_lib env_make_default default
env_body() {
  python3 -I - "$ew/secrets/env-one" <<'EOF'
import hashlib, json, re, sys
d = sys.argv[1]
body = json.load(open(d + "/put.json"))
want = dict(line.split() for line in open(d + "/want"))
got = {}
for line in body["envContents"].splitlines():
    name, _, v = line.partition("=")
    if v.startswith('"'):
        v = re.sub(r"\\(.)", lambda m: {"n": "\n"}.get(m[1], m[1]), v[1:-1])
    got[name] = hashlib.sha256(v.encode()).hexdigest()
assert got == want, "the dotenv text is not the values that are compared"
files = {f["path"]: hashlib.sha256(f["contents"].encode()).hexdigest() for f in body["secretFiles"]}
assert files == dict(line.split() for line in open(d + "/files")), "files"
assert body["safeForThirdParties"] is False
patterns = [line.rstrip("\n").split("\t")[1] for line in open(d + "/patterns")]
assert len(patterns) == 6 and all(p in json.dumps(body) for p in patterns), "patterns"
assert sorted(patterns) == sorted(open(d + "/../scan.list").read().split()[-6:]), "not all on the scan list"
EOF
}
expect_pass "environment: what is sent is what is compared and scanned for" env_body

# Variables and files of a process.
env_run() { # runs a command with environment one
  E2E_ONE_ONE=$(cat "$ew/secrets/env-one/ONE") E2E_ONE_TWO=$(cat "$ew/secrets/env-one/TWO") \
    E2E_ONE_THREE=$(cat "$ew/secrets/env-one/THREE") "$@"
}
names=(E2E_ONE_ONE E2E_ONE_THREE E2E_ONE_TWO)
env_run python3 -B "$tool" vars "${names[@]}" >"$ew/vars.there"
python3 -B "$tool" vars "${names[@]}" >"$ew/vars.gone"
E2E_ONE_ONE=x env_run env E2E_ONE_TWO=x python3 -B "$tool" vars "${names[@]}" >"$ew/vars.changed"
{
  printf '\033[?2004huser@host:~$ python3 tool.py vars %s\r\n' "${names[*]}"
  sed 's/$/\r/' "$ew/vars.there"
  printf 'user@host:~$ exit\r\nlogout\r\n'
} >"$ew/vars.terminal"
expect_pass "variables: there" env_lib e2e4_vars_are here one there "$ew/vars.there"
expect_pass "variables: there, read from a terminal" env_lib e2e4_vars_are here one there "$ew/vars.terminal"
expect_pass "variables: gone" env_lib e2e4_vars_are here one gone "$ew/vars.gone"
expect_fail "variables: one has another value" "are not there: E2E_ONE_TWO" env_lib e2e4_vars_are here one there "$ew/vars.changed"
expect_fail "variables: none where they should be" "are not there: E2E_ONE_ONE" env_lib e2e4_vars_are here one there "$ew/vars.gone"
expect_fail "variables: there where they should be gone" "are not gone: E2E_ONE_ONE" env_lib e2e4_vars_are here one gone "$ew/vars.there"
expect_fail "variables: no answer is not gone" "are not gone" env_lib e2e4_vars_are here one gone /dev/null
echo contents >"$ew/real"
ln -s "$ew/real" "$ew/link"
ln -s "$ew/nowhere" "$ew/dangling"
files_tool() {
  python3 -B "$tool" files "$ew/real" "$ew/link" "$ew/dangling" "$ew/absent" >"$ew/files.out"
  grep -q "^$ew/real $(sha256sum <"$ew/real" | cut -d' ' -f1) - [a-z]" "$ew/files.out" &&
    grep -q "^$ew/link $(sha256sum <"$ew/real" | cut -d' ' -f1) $ew/real [a-z]" "$ew/files.out" &&
    grep -q "^$ew/dangling unreadable $ew/nowhere " "$ew/files.out" &&
    grep -qx "$ew/absent missing - -" "$ew/files.out" || { cat "$ew/files.out"; return 1; }
}
expect_pass "files: contents, link, dangling link, nothing" files_tool

# The search of a disk.
mkdir -p "$ew/disk/skipped"
printf 'variable\tplanted-aaaa\nvariable\tplanted-bbbb\ncontrol\tcontrol-cccc\n' >"$ew/patterns"
printf 'x control-cccc x' >"$ew/disk/control"
found_is() { # WANT [ARGUMENT...]
  local want=$1
  shift
  same "$(python3 -B "$tool" find --patterns "$ew/patterns" "$@" "$ew/disk" | sed '$d; s/ *$//' | tr '\n' ';')" "$want"
}
expect_pass "search: only the control" found_is "found variable 0;found control 1 $ew/disk/control;"
# Over the end of the first 4 MiB read, after a hole.
truncate -s $((3 << 30)) "$ew/disk/sparse"
printf 'planted-bbbb' | dd of="$ew/disk/sparse" bs=1 seek=$(((2 << 30) + (4 << 20) - 5)) conv=notrunc status=none
head -c $((4 << 20)) /dev/zero | tr '\0' 'z' | dd of="$ew/disk/sparse" bs=1M seek=$(((2 << 30) - (4 << 20))) oflag=seek_bytes conv=notrunc status=none
expect_pass "search: a text across two reads of a sparse file" found_is "found variable 1 $ew/disk/sparse;found control 1 $ew/disk/control;"
rm "$ew/disk/sparse"
echo planted-aaaa >"$ew/disk/skipped/file"
expect_pass "search: a directory left out" found_is "found variable 0;found control 1 $ew/disk/control;" --skip "$ew/disk/skipped"
expect_pass "search: and not left out" found_is "found variable 1 $ew/disk/skipped/file;found control 1 $ew/disk/control;"
base64 <"$ew/patterns" >"$ew/patterns.b64"
expect_pass "search: patterns in base64" bash -c \
  'python3 -B "$1" find --b64 --patterns "$2/patterns.b64" "$2/disk" | grep -q "^found variable 1 "' _ "$tool" "$ew"
: >"$ew/patterns.none"
printf 'variable\tshort\n' >"$ew/patterns.short"
expect_fail "search: nothing to look for" "no patterns" python3 -B "$tool" find --patterns "$ew/patterns.none" "$ew/disk"
expect_fail "search: a text too short" "too short" python3 -B "$tool" find --patterns "$ew/patterns.short" "$ew/disk"
expect_fail "search: nothing to search" "nothing at" python3 -B "$tool" find --patterns "$ew/patterns" "$ew/nowhere"

# The processes of root, with this user taken for root.
environ_is() { # UID WORDS
  local out pid i rc=0
  E2E_ONE_ONE=$(cat "$ew/secrets/env-one/ONE") sleep 30 &
  pid=$!
  E2E_CONTROL=1 sleep 30 &
  pid="$pid $!"
  for i in $pid; do until_ok grep -qx sleep "/proc/$i/comm" || return 1; done
  out=$({ cat "$ew/secrets/env-one/ONE"; printf '\0'; } | python3 -B "$tool" environ --uid "$1" --control E2E_CONTROL E2E_ONE_ONE) || rc=1
  # KILL: a shell may hand its children a blocked TERM.
  # shellcheck disable=SC2086 # two pids
  kill -KILL $pid
  # shellcheck disable=SC2086
  wait $pid 2>/dev/null || true
  ! grep -qF "$(cat "$ew/secrets/env-one/ONE")" <<<"$out" || { echo "the value was printed"; return 1; }
  grep -qE "$2" <<<"$out" || { echo "$out"; rc=1; }
  return "$rc"
}
expect_pass "root's processes: one that has the variable is named" environ_is "$(id -u)" '^root-matches 1 sleep$'
expect_pass "root's processes: the control is named" environ_is "$(id -u)" '^control-matches 1 sleep$'
expect_pass "root's processes: another user's are only counted" environ_is 54321 '^user-processes [0-9]+ user-matches 1$'
expect_fail "root's processes: a value per name" "got 0 values for 1 names" bash -c \
  'python3 -B "$1" environ --control C E2E_ONE_ONE </dev/null' _ "$tool"

many_run() {
  local pid n
  timeout 60 python3 -B "$tool" many --ready "$ew/many.ready" 20 4000 8 &
  pid=$!
  until_ok test -s "$ew/many.ready" || return 1
  n=$(cat /proc/[0-9]*/cmdline 2>/dev/null | tr '\0' '\n' | grep -cxE 'e2e-long-name-x{3986}' || true)
  wait "$pid" || return 1
  same "$n" 20
}
expect_pass "many: 20 processes with names of 4000 characters, then none" many_run

# Doors: refused, then open; a server that says nothing is not open.
cat >"$ew/servers.py" <<'EOF'
import http.server, socket, sys, threading, time
mode, out = sys.argv[1:]
class Answer(http.server.BaseHTTPRequestHandler):
    seen = 0
    def log_message(self, *args): pass
    def do_POST(self):
        self.rfile.read(int(self.headers["Content-Length"]))
        Answer.seen += 1
        good = self.headers["Authorization"] == "Bearer selftest-key"
        code, text = [(409, "starting"), (200, "other"), (200, "let-in")][min(Answer.seen, 3) - 1]
        if not good: code = 401
        self.send_response(code); self.end_headers(); self.wfile.write(text.encode())
if mode == "http":
    s = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Answer)
    port = s.server_address[1]
    threading.Thread(target=s.serve_forever, daemon=True).start()
else:
    s = socket.create_server(("127.0.0.1", 0))
    port = s.getsockname()[1]
    def serve():
        n = 0
        while True:
            c, _ = s.accept()
            n += 1
            if mode == "ssh" and n > 3: c.sendall(b"SSH-2.0-selftest\r\n")
            threading.Timer(1, c.close).start()
    threading.Thread(target=serve, daemon=True).start()
open(out, "w").write(str(port))
time.sleep(40)
EOF
door_run() { # MODE RC RESULTS: the results of the tries, each once, in order
  local pid rc=0
  rm -f "$ew/port" "$ew/stop"
  python3 "$ew/servers.py" "$1" "$ew/port" & # ends by itself after 40 s
  pid=$!
  until_ok test -s "$ew/port" || return 1
  if [ "$1" = http ]; then
    printf '{"url":"http://sandbox.example.test/x","connect":["127.0.0.1",%s],"method":"POST","body":"{}","headers":{"Authorization":"Bearer selftest-key"},"status":200,"text":"let-in"}' \
      "$(cat "$ew/port")" >"$ew/door.json"
    python3 -B "$tool" door-http --max 20 --timeout 5 --stop "$ew/stop" --out "$ew/probes/try.door" "$ew/door.json" || rc=$?
  else
    python3 -B "$tool" door-tcp --timeout 0.1 --max 2 --stop "$ew/stop" --out "$ew/probes/try.door" 127.0.0.1 "$(cat "$ew/port")" || rc=$?
  fi
  kill -KILL "$pid"
  wait "$pid" 2>/dev/null || true
  same "$rc $(cut -d' ' -f3 "$ew/probes/try.door" | uniq | tr '\n' ' ')" "$2 $3"
}
expect_pass "door: SSH opens after a few tries" door_run ssh 0 "no-banner open "
expect_pass "door: a server without a banner never opens" door_run silent 4 "no-banner "
expect_pass "door: HTTP opens only with the right status and text" door_run http 0 "http-409 http-200-other-text open "
door_closed() {
  local rc=0 port
  port=$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
  rm -f "$ew/stop" "$ew/probes/try.door"
  (until_ok lines "$ew/probes/try.door" 3; : >"$ew/stop") &
  python3 -B "$tool" door-tcp --max 40 --stop "$ew/stop" --out "$ew/probes/try.door" 127.0.0.1 "$port" || rc=$?
  same "$rc $(cut -d' ' -f3 "$ew/probes/try.door" | sort -u)" "3 connect-errno-111"
}
expect_pass "door: refused until the stop file" door_closed

# The node's records.
vm_records() {
  local d=$ew/node pid
  mkdir -p "$d/vms/bx_a" "$d/net"
  rm -f "$ew/stop" "$ew/probes/vm"
  python3 -B "$tool" vmwatch --max 60 --stop "$ew/stop" --out "$ew/probes/vm" --data "$d" --id bx_a &
  pid=$!
  until_ok lines "$ew/probes/vm" 1 || return 1
  echo '{"guestIp":"203.0.113.5","sshPort":2201,"ingressHeld":true}' >"$d/net/bx_a.json"
  echo '{"env":{"SECRET":"never-shown"},"qemu":{"pid":41},"startedAtUnixMs":0}' >"$d/vms/bx_a/vm.json"
  until_ok grep -q ' 41 0 0 held 2201 ' "$ew/probes/vm" || return 1
  echo '{"env":{"SECRET":"never-shown"},"qemu":{"pid":42},"startedAtUnixMs":1700}' >"$d/vms/bx_a/vm.json"
  until_ok grep -q ' 42 1700 0 held 2201 ' "$ew/probes/vm" || return 1
  echo '{"guestIp":"203.0.113.5","sshPort":2201}' >"$d/net/bx_a.json"
  until_ok grep -q ' 42 1700 0 open 2201 ' "$ew/probes/vm" || return 1
  : >"$ew/stop"
  wait "$pid"
  ! grep -q never-shown "$ew/probes/vm" || { echo "a variable was copied"; return 1; }
  same "$(sed -n '1p;$p' "$ew/probes/vm" | cut -d' ' -f2- | tr '\n' ';')" "0 0 0 - 0 -;42 1700 0 open 2201 203.0.113.5;"
}
expect_pass "vmwatch: changes, and nothing else of vm.json" vm_records
vm_reads() {
  e2e4_vm_is 'pid == 42 && ready >= 1700 && held == "open"' && ! e2e4_vm_is 'held == "held"' &&
    same "$(e2e4_vm_get port) $(e2e4_vm_get ip) $(e2e4_vm_pids 0) $(e2e4_vm_pids 99999999999999)" "2201 203.0.113.5 2 0"
}
expect_pass "the record: last line, and QEMU processes since a time" env_lib vm_reads
expect_fail "the record: a wait has an end and says what is there" "not within 1s: fenced" env_lib e2e4_vm_until 1 fenced "fenced > 0"

# The verdict over a round: QEMU 1100, READY 5000, sshd 6000, recorded 11500 to
# 11550, doors open 12000.
held_files() {
  local i p=$ew/probes
  printf '%s\n' "1000 0 0 0 - 0 -" "1100 7 0 0 held 2201 203.0.113.5" "5000 7 5000 0 held 2201 203.0.113.5" "11900 7 5000 0 open 2201 203.0.113.5" >"$p/vm"
  printf '%s\n' "1010|init|0" "1060|provisioning|0" "11500|provisioning|1" "11550|provisioned|1" "11990|ready|1" >"$p/row"
  for ((i = 1200; i < 11900; i += 400)); do echo "$i $((i + 300)) connect-timeout"; done | tee "$p/ssh.door" "$p/exec.door" >"$p/hosted.door"
  for i in ssh exec hosted; do echo "11950 12000 open" >>"$p/$i.door"; done
  printf '%s\n' "5500 5800 connect-errno-111" "5900 6000 open" >"$p/inside.door"
}
verdict() { # [FILE SED]: the verdict with one file changed
  held_files
  [ "$#" = 0 ] || sed -i "$2" "$ew/probes/$1"
  env_lib e2e4_held_verdict round 1000 5000 6500
}
expect_pass "hold: nobody before the record" verdict
expect_fail "hold: SSH 1.2 s too early" "ssh let someone in 1200 ms before" verdict ssh.door 's/^10000 10300 .*/10000 10300 open/'
expect_fail "hold: a command too early" "exec let someone in" verdict exec.door 's/^10000 10300 .*/10000 10300 open/'
expect_fail "hold: the hosted port too early" "hosted let someone in" verdict hosted.door 's/^10000 10300 .*/10000 10300 open/'
expect_fail "hold: a door that never opens" "exec never let anyone in" verdict exec.door '$d'
expect_fail "hold: sshd up too late for a proof" "SSH tries were refused while sshd was up" verdict inside.door 's/^5900 6000/11000 11100/'
expect_fail "hold: sshd never up" "sshd never answered" verdict inside.door '$d'
expect_fail "hold: the node opened before the record" "the ingress was open before" verdict vm 's/^11900/11000/'
expect_fail "hold: the record was not seen" "never seen before and after" verdict row '/provisioning/d'
expect_fail "hold: no QEMU" "never named a QEMU" verdict vm '2,$d'

# The row lock, with a psql that answers as the database does.
mkdir -p "$ew/bin"
cat >"$ew/bin/psql" <<'EOF'
#!/usr/bin/env bash
while IFS= read -r line; do
  case $line in
    *"FOR UPDATE"*) [ -n "${NO_LOCK:-}" ] || echo locked ;;
    *pg_sleep*) line=${line#*(}; sleep "${line%%)*}" ;;
    *released*) echo "released|$(($(date +%s%N) / 1000000))" ;;
  esac
done
echo ended >"$0.ended"
EOF
chmod +x "$ew/bin/psql"
row_lock() { # SECONDS
  local ready
  PATH=$ew/bin:$PATH
  e2e_pg_env() { :; }
  e2e4_probes_new
  trap e2e4_probes_stop EXIT
  rm -f "$ew/bin/psql.ended"
  e2e4_row_lock bx_a
  e2e4_probe sleep 6 # started while the lock's input is open
  ready=$(e2e4_ms)
  e2e4_row_release "$1"
  e2e4_window "$ready"
  e2e2_poll 3 test -s "$ew/bin/psql.ended" || { echo "a probe keeps the lock's input open"; return 1; }
}
expect_pass "row lock: held by its own timer, ended with its input" env_lib row_lock 3.2
expect_fail "row lock: a short window proves nothing" "it proved nothing" env_lib row_lock 0.2
NO_LOCK=1 expect_fail "row lock: not taken" "could not be locked" env_lib row_lock 1

# The features of a node: no answer is not "without the feature".
lacks() { e2e2_sql() { printf '%s' "$FEATURES"; }; e2e4_lacks_feature a environment || { echo "has it or unknown"; return 1; }; }
FEATURES=command_output,processes expect_pass "features: an older build" env_lib lacks
FEATURES=command_output,environment expect_fail "features: this build" "has it or unknown" env_lib lacks
FEATURES='' expect_fail "features: no answer" "has it or unknown" env_lib lacks

# A failure inside a polled check must not end the stage.
polled() { e2e4_in() { e2e_fail "not yet"; }; ! e2e2_poll 1 e2e4_in_ok k id true; echo "the stage goes on"; }
expect_pass "a poll goes on after a failed command" bash -c '[ "$1" = "the stage goes on" ]' _ "$(env_lib polled 2>&1)"

# The unit of the older node.
printf '[Unit]\nDescription=x\n[Service]\nExecStart="/opt/e2e/bin/bbraft-node" \\\n  -node.data-dir /var/lib/x \\\n  -node.id a\nRestart=on-failure\n' >"$ew/unit"
old_unit() {
  same "$(e2e4_old_exec /opt/e2e/bin/bbraft-node /opt/e2e/bin/bbraft-node-old <"$ew/unit" | tr '\n' '|')" \
    '[Service]|ExecStart=|ExecStart="/opt/e2e/bin/bbraft-node-old" \|  -node.data-dir /var/lib/x \|  -node.id a|'
}
expect_pass "older node: the unit's command with the other binary" env_lib old_unit
other_unit() { e2e4_old_exec /opt/other /opt/other-old <"$ew/unit" >/dev/null || { echo refused; return 1; }; }
expect_fail "older node: a unit that does not start the binary" refused env_lib other_unit

# The first command of a copy.
copy_is() { same "$(env_lib e2e4_copy_verdict "${@:2}")" "$1"; }
expect_pass "copy: it ran here" copy_is "" 200 "ran-1 here" $'ran-1 source\nran-1 here' 1 here source
expect_pass "copy: refused" copy_is "HTTP 502" 502 "" "" new here source
expect_pass "copy: the source's output" copy_is "answered with the output of the source's command" \
  200 "ran-1 source" "ran-1 source" 1 here source
expect_pass "copy: an answer without a run" copy_is "it wrote nothing to its file" 200 "ran-1 here" "ran-1 source" 1 here source
expect_pass "copy: another output" copy_is "its output is 'x'" 200 x "ran-1 here" 1 here source
ran_text() { same "$(cd "$ew" && bash -c "$(env_lib e2e4_ran_text new | sed "s|/home/user|$ew|")")" "ran-new $(cat /proc/sys/kernel/random/boot_id)" && grep -q '^ran-new ' "$ew/e2e-ran-new.txt"; }
expect_pass "copy: the command writes its boot id to both" ran_text

# --- 6. verdicts of the start stages and of a released deletion ---------------
# One deletion operation of each shape, as E2E_DELETION_SHAPES_SQL prints them:
# id, status, steps, open node steps, kind, target.
shapes=$'bdop_nosteps pending 0 0 sandbox bx_nosteps
bdop_nodeopen processing 6 1 sandbox bx_nodeopen
bdop_released processing 6 0 sandbox bx_released
bdop_done completed 6 0 sandbox bx_done
bdop_snap processing 2 0 snapshot sn_x'
unreleased_is() { same "$(env_lib e2e_unreleased "${@:3}" <<<"$1" | tr '\n' ' ')" "$2"; } # SHAPES WANT [sandbox]
expect_pass "released: no steps yet and an open node step are not released" unreleased_is "$shapes" "bdop_nosteps bdop_nodeopen "
expect_pass "released: the sandboxes whose deletion is not released" unreleased_is "$shapes" "bx_nosteps bx_nodeopen " sandbox
expect_pass "released: nothing left is nothing unreleased" unreleased_is "" ""
released_json() { # JSON: e2e_released_json on it
  printf '%s' "$1" >"$ew/deletion.json"
  env_lib e2e_released_json "$ew/deletion.json" || { echo "not released"; return 1; }
}
expect_fail "released (API): no steps" "not released" released_json \
  '{"operation":{"status":"pending"},"steps":[]}'
expect_fail "released (API): the node step pending" "not released" released_json \
  '{"operation":{"status":"processing"},"steps":[{"step":"node","status":"pending"},{"step":"records","status":"done"}]}'
expect_pass "released (API): the node step done, the others pending" released_json \
  '{"operation":{"status":"processing"},"steps":[{"step":"node","status":"done"},{"step":"snapshots","status":"pending"},{"step":"caches","status":"pending"}]}'
expect_pass "released (API): completed" released_json '{"operation":{"status":"completed"},"steps":[]}'
expect_pass "released (API): steps without a node step (a snapshot's)" released_json \
  '{"operation":{"status":"processing"},"steps":[{"step":"snapshots","status":"pending"}]}'

# A 503 with retryAfterSeconds is tried again, for at most 60 s; the stage that
# stops the share-code copy uses the key of its account; a deletion wait that
# fails prints every step.
body503='{"ok":false,"status":503,"code":"ssh_host_key_unavailable","error":{"code":"ssh_host_key_unavailable","status":503,"details":{"retryAfterSeconds":5}}}'
retry_after_is() { # WANT CODE WANT_CODE BODY ELAPSED
  printf '%s' "$4" >"$ew/ra.body"
  same "$(env_lib e2e4_retry_after "$2" "$3" "$ew/ra.body" "$5" || echo none)" "$1"
}
expect_pass "503 retry: a 503 with retryAfterSeconds waits that long" retry_after_is 5 503 200 "$body503" 0
expect_pass "503 retry: not past the 60 s bound" retry_after_is none 503 200 "$body503" 56
expect_pass "503 retry: exactly at the bound" retry_after_is 5 503 200 "$body503" 55
expect_pass "503 retry: not when 503 is what the stage wants" retry_after_is none 503 503 "$body503" 0
expect_pass "503 retry: not for another status" retry_after_is none 404 200 "$body503" 0
expect_pass "503 retry: not without retryAfterSeconds" retry_after_is none 503 200 '{"error":{"details":{}}}' 0
expect_pass "503 retry: not for a body that is no JSON" retry_after_is none 503 200 'upstream down' 0
call_retry() { # N: e2e4_call whose first N answers are 503; prints the number of waits
  : >"$ew/calls"
  e2e4_api() {
    echo x >>"$ew/calls"
    if [ "$(grep -c '^x' "$ew/calls")" -le "$N503" ]; then printf '%s' "$body503" >"$work/secrets/rt.body"; echo 503; return 0; fi
    echo 200
  }
  sleep() { SECONDS=$((SECONDS + $1)); echo "slept $1" >>"$ew/calls"; }
  e2e4_call k 200 rt POST /sandboxes/bx_1/sshkey
  grep -c '^slept' "$ew/calls" || true
}
always_503() { N503=100 call_retry; }
two_503() { N503=2 call_retry; }
expect_pass "503 retry: e2e4_call tries again after two 503s" same "$(env_lib two_503)" 2
expect_fail "503 retry: a 503 that stays fails after the bound" "HTTP 503, want 200" env_lib always_503
fakeb=$ew/fakeb
cat >"$fakeb" <<'EOF'
#!/usr/bin/env bash
# A stand-in for bbraft: records the key and the arguments; a delete times out.
printf '%s %s\n' "${BBRAFT_API_KEY:-nokey}" "$*" >>"$FAKEB_LOG"
case $1 in
  deletion) echo '{"operation":{"status":"processing"},"steps":[{"step":"node","status":"pending","wait":"offline"},{"step":"output","status":"done"},{"step":"caches","status":"pending","wait":"dependency"}]}' ;;
  delete) echo '{"event":"error","error":"timed out waiting for deletion bdop_0123456789abcdef0123456789abcdef; the deletion continues","code":"timeout"}'; exit 124 ;;
esac
EOF
chmod +x "$fakeb"
export FAKEB_LOG=$ew/fakeb.log
stopped_with() { # [KEY]: the key the stop was made with
  : >"$FAKEB_LOG"
  e2e2_wait_stopped() { :; }
  B=$fakeb e2e4_stopped bx_1 "$@"
  cut -d' ' -f1,2,3 "$FAKEB_LOG"
}
expect_pass "stop: the key of the other account is used" same "$(env_lib stopped_with quota-k)" "quota-k stop bx_1"
expect_pass "stop: the main key by default" same "$(env_lib stopped_with)" "selftest-key stop bx_1"
expect_pass "env-secret-scan stops the share-code copy with the second account's key" \
  grep -qF 'e2e4_stopped "$copy" "$quota_key"' "$here/e2e-p4-start.sh"
delete_fails() { B=$fakeb e2e_ok "$fakeb" delete bx_1 --yes --wait; }
expect_fail "deletion wait: a timeout prints every step of the operation" '"step":"caches","status":"pending","wait":"dependency"' env_lib delete_fails
expect_fail "deletion wait: the dump names the operation" 'deletion bdop_0123456789abcdef0123456789abcdef, every step' env_lib delete_fails

# What the search for the environment's variables in root's processes printed.
environ_good=$'root-processes 40\nroot-matches 0 \ncontrol-matches 1 sleep\nunreadable 0\nuser-processes 12 user-matches 3\nhelper-seen 7 helper-matches 0\npasses 900'
environ_why_is() { # WANT SED: the good output changed by SED
  same "$(env_lib e2e4_environ_why "$(sed -E "$2" <<<"$environ_good")")" "$1"
}
expect_pass "root's processes: the verdict passes good output" environ_why_is "" ''
expect_pass "root's processes: a variable in a process of root" environ_why_is \
  "processes of root have a variable of the environment: root-matches 1 sshd" 's/^root-matches 0 $/root-matches 1 sshd/'
expect_pass "root's processes: a variable in a file helper" environ_why_is \
  "a file helper has a variable of the environment" 's/helper-matches 0/helper-matches 1/'
expect_pass "root's processes: no file helper seen" environ_why_is \
  "no file helper was seen during the transfers: the search is too slow to see short processes" 's/helper-seen 7/helper-seen 0/'
expect_pass "root's processes: no control" environ_why_is "the control process was not found" 's/control-matches 1 sleep/control-matches 0 /'
expect_pass "root's processes: one pass" environ_why_is "only 1 passes over /proc: the loop did not run" 's/passes 900/passes 1/'
expect_pass "root's processes: unreadable ones" environ_why_is "the search could not read every process" 's/unreadable 0/unreadable 2/'
expect_pass "root's processes: not even in the user's" environ_why_is \
  "the variables are not even in the processes of the user (0)" 's/user-matches 3/user-matches 0/'

# The loop sees a short process with the helper's marker, once by its pid.
helper_loop() { # HAS_VALUE: a helper that has the variable or not
  local out pid
  (
    for _ in 1 2 3; do
      if [ "$1" = yes ]; then
        BBRAFT_GUEST_FILE_HELPER=1 E2E_ONE_ONE=$(cat "$ew/secrets/env-one/ONE") sleep 0.3
      else
        env -u E2E_ONE_ONE BBRAFT_GUEST_FILE_HELPER=1 sleep 0.3
      fi
    done
  ) &
  pid=$!
  out=$({ cat "$ew/secrets/env-one/ONE"; printf '\0'; } | python3 -B "$tool" environ --uid 54321 --loop 1.5 --control C E2E_ONE_ONE)
  wait "$pid"
  ! grep -qF "$(cat "$ew/secrets/env-one/ONE")" <<<"$out" || { echo "the value was printed"; return 1; }
  grep -E '^(helper-seen|passes) ' <<<"$out" | tr '\n' ' '
}
expect_pass "root's processes: three short helpers seen, none has the variable" \
  bash -c '[[ $1 =~ helper-seen\ ([3-9]|[1-9][0-9])\ helper-matches\ 0\ passes\ ([1-9][0-9]+) ]] || { echo "$1"; exit 1; }' _ "$(helper_loop no)"
expect_pass "root's processes: a helper with the variable is counted" \
  bash -c '[[ $1 =~ helper-matches\ [1-9] ]] || { echo "$1"; exit 1; }' _ "$(helper_loop yes)"

# A search's "found" lines: a planted value found, or a control not found, fails.
found_why_is() { same "$(env_lib e2e4_found_why "$2")" "$1"; }
expect_pass "found: values absent, control found" found_why_is "" \
  $'found variable 0\nfound file 0\nfound control-disk 2\nsearched chunks 9 bytes 4096'
expect_pass "found: a value found" found_why_is " variable found 3 times;" \
  $'found variable 3\nfound control-disk 1'
expect_pass "found: the control not found" found_why_is " control-disk not found (the search proves nothing);" \
  $'found variable 0\nfound control-disk 0'
expect_pass "found: no control searched for" found_why_is " no control was searched for;" $'found variable 0'
expect_pass "found: an empty answer" found_why_is " the search printed nothing;" ''
found_ok_fails() { e2e4_found_ok "a place" $'found variable 1\nfound control-x 1'; }
expect_fail "found: the stage fails on a value found" "a place: variable found 1 times;" env_lib found_ok_fails
found_ok_quiet() { e2e4_found_ok "a place" $'found variable 0\nfound control-x 1\nsearched chunks 2 bytes 8'; }
expect_pass "found: the stage prints labels and counts only" \
  bash -c '[ "$1" = "a place: variable=0 control-x=1; searched chunks 2 bytes 8" ] || { echo "$1"; exit 1; }' _ "$(env_lib found_ok_quiet)"

# The clone's verdict on the setup answer.
clone_is() { # STATUS REASON
  printf '%s' '{"repositories":[{"fullName":"acme/good","clone":{"status":"cloned","reason":null}},
    {"fullName":"acme/missing","clone":{"status":"failed","reason":"not_found"}}]}' >"$ew/secrets/setup.body"
  e2e4_clone_is "$@"
}
expect_pass "clone: cloned" env_lib clone_is good cloned ""
expect_pass "clone: not_found" env_lib clone_is missing failed not_found
expect_fail "clone: another reason" "is not failed (auth)" env_lib clone_is missing failed auth
expect_fail "clone: a repository that is not there" "is not failed (auth)" env_lib clone_is locked failed auth

# Node a with the older image as its default: the unit's command with the flag
# added after -node.image-dir, or its value replaced.
printf '[Unit]\nDescription=x\n[Service]\nExecStart="/opt/e2e/bin/bbraft-node" \\\n  -node.data-dir /var/lib/x \\\n  -node.image-dir /var/lib/x/images \\\n  -node.id a\nRestart=on-failure\n' >"$ew/unit-img"
default_added() {
  same "$(e2e4_default_image_exec ubuntu-old-v1 <"$ew/unit-img" | tr '\n' '|')" \
    '[Service]|ExecStart=|ExecStart="/opt/e2e/bin/bbraft-node" \|  -node.data-dir /var/lib/x \|  -node.image-dir /var/lib/x/images \|    -node.default-image ubuntu-old-v1 \|  -node.id a|'
}
expect_pass "old guest: the unit's command gets -node.default-image" env_lib default_added
default_replaced() {
  sed 's|^  -node.id a$|  -node.default-image "ubuntu-new-v9" \\\n  -node.id a|' "$ew/unit-img" >"$ew/unit-img2"
  same "$(e2e4_default_image_exec ubuntu-old-v1 <"$ew/unit-img2" | grep -c -- '-node.default-image')" 1 &&
    e2e4_default_image_exec ubuntu-old-v1 <"$ew/unit-img2" | grep -qx -- '  -node.default-image ubuntu-old-v1 \\'
}
expect_pass "old guest: a -node.default-image of the unit is replaced, not doubled" env_lib default_replaced
default_nowhere() { e2e4_default_image_exec ubuntu-old-v1 <"$ew/unit" >/dev/null || { echo refused; return 1; }; }
expect_fail "old guest: a unit without -node.image-dir is refused" refused env_lib default_nowhere

# Version 2 of e2e-up: what a sandbox must have and must not have, and the PUT.
upgrade_v2() {
  e2e4_call() {
    printf '%s\n' "$*" >>"$ew/calls"
    if [ "$3" = env-create ]; then echo '{"environments":[{"id":"env-2","name":"e2e-up"}]}' >"$ew/secrets/env-create.body"; fi
  }
  e2e3_secret() { :; }
  rm -rf "$ew/secrets/env-up" "$ew/secrets/env-up2" "$ew/secrets/env-up2x"
  e2e4_env_make k up
  e2e4_upgrade_v2
  local d=$ew/secrets
  same "$(cut -d' ' -f1 "$d/env-up2/want" | tr '\n' ' ')" "E2E_UP_ONE E2E_UP_THREE E2E_UP_TWO " || return 1
  ! grep -qF "$(cut -d' ' -f2 <(grep '^E2E_UP_ONE ' "$d/env-up/want"))" "$d/env-up2/want" || { echo "ONE kept its value"; return 1; }
  grep -qxF "$(grep '^E2E_UP_THREE ' "$d/env-up/want")" "$d/env-up2/want" || { echo "THREE changed"; return 1; }
  grep -qx 'E2E_UP_TWO unset' "$d/env-up2/want" || { echo "TWO not unset"; return 1; }
  same "$(cut -d' ' -f1 "$d/env-up2/files")" ".config/e2e-up/app.token" || return 1
  same "$(cut -d' ' -f1 "$d/env-up2x/files")" "e2e-up.txt" || return 1
  same "$(jq -r '.secretFiles | map(.path) | join(",")' "$d/env-up2/put.json")" ".config/e2e-up/app.token" || return 1
  jq -r .envContents "$d/env-up2/put.json" | grep -q '^E2E_UP_TWO=' && { echo "TWO still sent"; return 1; }
  same "$(jq -r .envContents "$d/env-up2/put.json" | grep -c '^E2E_UP_')" 2 || return 1
  grep -q "PUT /environments/env-2 $d/env-up2/put.json" "$ew/calls" || { echo "no PUT of version 2"; return 1; }
}
expect_pass "upgrade: version 2 changes ONE, drops TWO and the second file, keeps the rest" env_lib upgrade_v2

# The traces of a deletion: before, every probe finds something; after, none.
traces=$'manifests 2\nchunks-only-of-it 17\noutput-objects 3\noutput-rows 4\ncommand-records 2\nevents 9\njournals 1\nvm-directory 1\norphan 1\ncached-chunks 16'
traces_why_is() { same "$(env_lib e2e4_traces_why "$1" "$(sed -E "$3" <<<"$traces")")" "$2"; } # WHEN WANT SED
expect_pass "delete traces: all there before" traces_why_is before "" ''
expect_pass "delete traces: a probe that finds nothing before" traces_why_is before \
  " journals 0 before the delete (the probe finds nothing);" 's/^journals 1/journals 0/'
expect_pass "delete traces: all gone after" traces_why_is after "" 's/ [0-9]+$/ 0/'
expect_pass "delete traces: one kind left after" traces_why_is after " cached-chunks 3 left;" 's/ [0-9]+$/ 0/; s/^cached-chunks 0/cached-chunks 3/'
expect_pass "delete traces: no probe" traces_why_is after " no probe ran;" 's/.*//'

# "Not released" needs an answer: a failed call proves nothing and fails.
api_held() { # CODE BODY
  e2e3_curl() { printf '%s' "$API_BODY" >"$ew/secrets/deletion.body"; printf '%s' "$API_CODE"; }
  e2e4_api_held bdop_selftest "while the node is down"
  echo "held, as wanted"
}
held_body='{"operation":{"status":"processing"},"steps":[{"step":"node","status":"pending"}]}'
API_CODE=200 API_BODY=$held_body expect_pass "deletion held: the API answered not released" \
  bash -c '[[ $1 == *"held, as wanted" ]] || { echo "$1"; exit 1; }' _ "$(API_CODE=200 API_BODY=$held_body env_lib api_held 2>&1)"
API_CODE=500 API_BODY='{"ok":false}' expect_fail "deletion held: the call failed (500)" "the API says 'error HTTP 500'" env_lib api_held
API_CODE=000 API_BODY='' expect_fail "deletion held: no answer" "the API says 'error HTTP 000'" env_lib api_held
API_CODE=200 API_BODY='not json' expect_fail "deletion held: a 200 without an operation" "the API says 'error HTTP 200'" env_lib api_held
API_CODE=200 API_BODY='{"operation":{"status":"processing"},"steps":[{"step":"node","status":"done"}]}' \
  expect_fail "deletion held: the API says released" "the API says 'released'" env_lib api_held

# The key of a deletion check is the one of that call, not of an earlier one.
fresh_key() {
  curl() { local a; for a; do case $a in @*) cat "${a#@}" >>"$ew/hdr.seen" ;; esac; done; return 22; }
  rm -f "$ew/hdr.seen"
  api_key=selftest-key-one e2e_deletion_released "bdop_$(printf '%032d' 1)" || true
  api_key=selftest-key-two e2e_deletion_released "bdop_$(printf '%032d' 1)" || true
  same "$(tr '\n' '|' <"$ew/hdr.seen")" "Authorization: Bearer selftest-key-one|Authorization: Bearer selftest-key-two|" &&
    same "$(stat -c %a "$ew/secrets/deletion-auth.hdr")" 600
}
expect_pass "deletion check: each call sends the key it has now, from a 0600 file" env_lib fresh_key

# e2e2_sql strips every space and newline of its answer: an answer that holds
# two values keeps a separator that survives that, and several rows come from
# pg_query, not from e2e2_sql.
sql_sep_gc() { # the stub answers with the separator the query itself puts between the two numbers
  e2e_pg_env() { :; }
  pg_query() { printf ' 60%s15 \n' "$(sed -n "s/.*|| '\([^']*\)' || coalesce.*/\1/p" <<<"$1")"; }
  same "$(e2e4_gc_state)" "60/15" || return 1
  e2e4_gc_is "60/15" || { echo "gc_is does not match 60/15"; return 1; }
  [[ $E2E4_GC_DEFAULT == [0-9]*/[0-9]* ]] || { echo "default '$E2E4_GC_DEFAULT' has no separator that survives the trim"; return 1; }
}
expect_pass "gc_state: grace and interval stay apart after the trim" env_lib sql_sep_gc
sql_no_space_sep() { # the query of the offline state joins its fields with a space
  e2e_pg_env() { :; }
  pg_query() { printf '%s' "$1" >"$ew/offline.sql"; echo x; }
  e2e4_offline_state bdop_x bx_x >/dev/null
  ! grep -q "|| ' ' ||" "$ew/offline.sql" || { echo "the offline state joins with a space"; return 1; }
  grep -q "'/'" "$ew/offline.sql"
}
expect_pass "offline state: the fields are joined by a separator the trim keeps" env_lib sql_no_space_sep

exit_note_is() { # PID_KIND STATE WANT_GLOB
  local p
  case $1 in
    child) true & p=$!; sleep 0.3 ;;
    child3) (exit 3) & p=$!; sleep 0.3 ;;
    subshell) true & p=$!; sleep 0.3; (e2e4_exit_note "$p" "$2"; echo "$E2E4_EXIT_NOTE" >"$ew/exit-note"); E2E4_EXIT_NOTE=$(cat "$ew/exit-note"); p="" ;;
    other) p=1 ;;
  esac
  [ -z "$p" ] || e2e4_exit_note "$p" "$2"
  # shellcheck disable=SC2053 # a glob on purpose
  [[ $E2E4_EXIT_NOTE == $3 ]] || { echo "note '$E2E4_EXIT_NOTE', want '$3'"; return 1; }
  [[ $E2E4_EXIT_NOTE != *127* ]] || { echo "127 printed"; return 1; }
}
expect_pass "node b diag: a child that ended says its exit status" env_lib exit_note_is child Z " exit status 0*"
expect_pass "node b diag: a child already reaped by bash still says its own status" env_lib exit_note_is child3 gone " exit status 3*"
expect_pass "node b diag: not a child (a subshell) says unknown, not 127" env_lib exit_note_is subshell Z "*not a child of this shell*exit status unknown*"
expect_pass "node b diag: a pid that is gone and not ours says unknown" env_lib exit_note_is other gone "*exit status unknown*"
expect_pass "node b diag: a process that still runs gets no note" env_lib exit_note_is other S ""

manifests_run() {
  e2e_pg_env() { :; }
  pg_query() { local id=${3#id=}; printf 'm1-%s\nm2-%s\n' "$id" "$id"; }
  local -a man
  mapfile -t man < <(e2e4_manifests bx_a bx_b)
  same "${#man[@]}:${man[0]}:${man[3]}" "4:m1-bx_a:m2-bx_b"
}
expect_pass "manifests: one key per line for every sandbox" env_lib manifests_run

setup_why_run() {
  e2e4_in() { printf 'begin BOOT-1\nend\n\n'; }
  same "$(e2e4_setup_seen bx_1 e2e-setup-once.txt)" "begin BOOT-1 end" || return 1
  same "$(e2e4_setup_why "begin BOOT-1 end" BOOT-1 '{}')" "" || return 1
  local w
  w=$(e2e4_setup_why "begin BOOT-2 end" BOOT-1 '{"setupStatus":"done"}')
  [[ $w == *"reads 'begin BOOT-2 end'"*"want 'begin BOOT-1 end'"*'"setupStatus":"done"'* ]] || { echo "message: $w"; return 1; }
}
expect_pass "setup: trailing newlines do not matter; the message names the lines, the boot and the status" env_lib setup_why_run

holders_run() {
  same "$(e2e4_holders_format <<<'bx_1|archived|e2e-node-b|t|2|4096|10|bdop_x|processing|held|node:pending:offline')" \
    "  bx_1 state=archived node=e2e-node-b deleted=yes reserved=2/4096/10 deletion=bdop_x status=processing held open-steps=node:pending:offline" || return 1
  e2e4_reservation_proof_p3() { echo "1 sandbox rows still hold reservations"; return 1; }
  e2e4_holders_query() { echo 'bx_1|archived|e2e-node-b|t|2|4096|10|bdop_x|processing|held|node:pending:offline'; }
  e2e2_reservation_proof
}
expect_fail "reservation proof: names each row that holds one, with its deletion" "deletion=bdop_x status=processing held open-steps=node:pending:offline" env_lib holders_run

# The telemetry receiver, live: 503 twice per path, then 200; gzip; the header
# by SHA-256 only. Then the verdict on what it kept.
otlp_run() {
  local d=$ew/otlp pid hv=selftest-header-value-0123 ca=$ew/otlp-ca
  rm -rf "$d" "$ca"
  mkdir -p "$d" "$ca"
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 -subj /CN=127.0.0.1 \
    -addext subjectAltName=IP:127.0.0.1 -keyout "$ca/key.pem" -out "$ca/cert.pem" >/dev/null 2>&1 || { echo "openssl"; return 1; }
  timeout 60 python3 -B "$tool" otlp --dir "$d" --addr-file "$d/addr" --cert "$ca/cert.pem" --key "$ca/key.pem" \
    --header x-e2e-key --fail 2 --stop "$d/stop" --max 50 &
  pid=$!
  until_ok test -s "$d/addr" || return 1
  local i path codes=""
  for i in 1 2 3; do
    for path in /v1/metrics /v1/logs; do
      codes="$codes $(printf 'bx_selftest e2e-name sandbox.ready e2e-%s' "$path" | gzip | curl -sS --cacert "$ca/cert.pem" \
        -H 'Content-Encoding: gzip' -H "x-e2e-key: $hv" --data-binary @- -o /dev/null -w '%{http_code}' "https://$(cat "$d/addr")$path")"
    done
  done
  : >"$d/stop"
  wait "$pid"
  same "$codes" " 503 503 503 503 200 200" || return 1
  ! grep -rqF "$hv" "$d" || { echo "the header's value was kept"; return 1; }
  same "$(cut -f6 "$d/index.tsv" | sort -u)" "$(printf %s "$hv" | sha256sum | cut -d' ' -f1)" || return 1
  grep -qx 'bx_selftest e2e-name sandbox.ready e2e-/v1/logs' "$d/6.body" || { echo "the body was not gunzipped"; return 1; }
  same "$(env_lib e2e4_otlp_why "$d" bx_selftest e2e-name e2e-output-text "$(printf %s "$hv" | sha256sum | cut -d' ' -f1)")" "" || return 1
  same "$(env_lib e2e4_otlp_why "$d" bx_selftest e2e-name e2e-output-text "$(printf other | sha256sum | cut -d' ' -f1)")" \
    "request 1 (/v1/metrics) came without the header's value" || return 1
  same "$(env_lib e2e4_otlp_why "$d" bx_selftest e2e-name sandbox.ready "$(printf %s "$hv" | sha256sum | cut -d' ' -f1)")" \
    "request 1 (/v1/metrics) holds the command's output" || return 1
  same "$(env_lib e2e4_otlp_why "$d" bx_other e2e-name e2e-output-text "$(printf %s "$hv" | sha256sum | cut -d' ' -f1)")" \
    "no metrics with the sandbox's id and name were taken" || return 1
  sed -i '/\t503\t/d' "$d/index.tsv"
  same "$(env_lib e2e4_otlp_why "$d" bx_selftest e2e-name e2e-output-text "$(printf %s "$hv" | sha256sum | cut -d' ' -f1)")" \
    "/v1/metrics was answered 503 0 times, want 2 (the retries were not tested)"
}
if command -v openssl >/dev/null 2>&1; then
  expect_pass "telemetry: the receiver and the verdict on what it kept" otlp_run
else
  echo "skip telemetry receiver: openssl is not installed"
fi

# The sink stage: when it runs, what it reads back from parkana, and when an
# absence proves something.
sink_need() { # PARKANA REQUIRE: prints "RC reason"
  local rc=0 out
  out=$(BBRAFT_TEST_PARKANA=$1 BBRAFT_TEST_REQUIRE_ALL=$2 E2E_REQUIRE_ALL="${3:-}" e2e4_sink_need) || rc=$?
  echo "$rc $out"
}
sink_need_is() { same "$(env_lib sink_need "$1" "$2" "${4:-}")" "$3"; } # PARKANA REQUIRE WANT [E2E_REQUIRE_ALL]
printf '#!/bin/sh\n' >"$ew/fake-parkana"
chmod 755 "$ew/fake-parkana"
: >"$ew/plain-file"
expect_pass "sink: a binary that is there runs the stage" sink_need_is "$ew/fake-parkana" 0 "0 "
expect_pass "sink: no binary is a skip with one line" sink_need_is "" "" "1 BBRAFT_TEST_PARKANA is not set (it names a parkana 1.2.2 binary)"
expect_pass "sink: no binary FAILS with BBRAFT_TEST_REQUIRE_ALL=1" sink_need_is "" 1 "2 BBRAFT_TEST_PARKANA is not set (it names a parkana 1.2.2 binary)"
expect_pass "sink: no binary FAILS with E2E_REQUIRE_ALL=1" sink_need_is "" "" "2 BBRAFT_TEST_PARKANA is not set (it names a parkana 1.2.2 binary)" 1
expect_pass "sink: a file that does not run is a skip" sink_need_is "$ew/plain-file" 0 "1 BBRAFT_TEST_PARKANA does not name an executable file"
expect_pass "sink: a missing path FAILS with REQUIRE_ALL" sink_need_is "$ew/nothing" 1 "2 BBRAFT_TEST_PARKANA does not name an executable file"

soft_says() { # SKIPFILE_TEXT STAGE WANT: the summary line of a stage that "passed"
  e2e3_soft_p4_base() { e2e_results+=("PASS ${stage_name:-sink} 0s"); }
  mkdir -p "$ew/p4"
  rm -f "$ew/p4/sink.skip"
  [ -z "$1" ] || printf '%s\n' "$1" >"$ew/p4/sink.skip"
  stage_name=sink
  e2e_results=()
  e2e3_soft "$2"
  same "${e2e_results[0]}" "$3"
}
expect_pass "sink: a skipped stage reads SKIP in the summary, with the reason" env_lib soft_says "no binary" stage_p4_sink \
  "SKIP sink (1 stage skipped, nothing of it ran): no binary"
expect_pass "sink: a stage that ran reads PASS" env_lib soft_says "" stage_p4_sink "PASS sink 0s"
expect_pass "sink: another stage is left alone" env_lib soft_says "no binary" stage_p4_zdr "PASS sink 0s"

cat >"$ew/pk.json" <<'EOF'
{"status":"success","data":{"resultType":"streams","result":[
 {"stream":{"service_name":"bbraft-server","kind":"command","sandbox_id":"bx_main","stream":"stdout"},"values":[["1","planted one"],["2","planted two"],["3","marker"]]},
 {"stream":{"service_name":"bbraft-server","kind":"event","sandbox_id":"bx_main","event_type":"state.ready"},"values":[["4","{\"type\":\"state.ready\",\"data\":{}}"]]},
 {"stream":{"service_name":"bbraft-server","kind":"audit"},"values":[["5","{\"msg\":\"api: data retention changed\"}"]]}]}}
EOF
sink_fake() { # [fail]: parkana's answer is $ew/pk.json, or none
  # shellcheck disable=SC2034 # read by the sourced functions
  E2E4_SINK_DIR=$ew
  if [ "${1:-}" = fail ]; then e2e4_pk_query() { return 22; }; else e2e4_pk_query() { printf '%s\n' "$1" >"$ew/pk.query"; cp "$ew/pk.json" "$2"; }; fi
}
pk_n_is() { sink_fake; same "$(e2e4_pk_n "$1" "$2" "$3")" "$4"; } # KIND SANDBOX TEXT WANT
expect_pass "sink read-back: a command line of the sandbox" env_lib pk_n_is command bx_main "planted one" 1
expect_pass "sink read-back: every line of the sandbox" env_lib pk_n_is "" bx_main "" 4
expect_pass "sink read-back: the event, as the server records its type" env_lib pk_n_is event bx_main '"type":"state.ready"' 1
expect_pass "sink read-back: no event has the webhook name" env_lib pk_n_is event bx_main sandbox.ready 0
expect_pass "sink read-back: the audit line has no sandbox" env_lib pk_n_is audit "" "data retention changed" 1
expect_pass "sink read-back: another sandbox has nothing" env_lib pk_n_is "" bx_other "" 0
expect_pass "sink read-back: a text that is not there" env_lib pk_n_is "" "" "planted three" 0
pk_n_fails() { sink_fake fail; ! e2e4_pk_n "" "" "x" >"$ew/pk.out" && [ ! -s "$ew/pk.out" ]; }
expect_pass "sink read-back: no answer is a failure, not a zero" env_lib pk_n_fails
absent_says() { sink_fake; same "$(e2e4_sink_absent "$1" "$2" "$3" "$4" "$5")" "$6"; } # MAIN ZDR NOMON CONTROLS ABSENT WANT
expect_pass "sink absence: the controls arrived and the others have nothing" env_lib absent_says bx_main bx_z bx_n "marker" "zzz-text yyy-text" ""
expect_pass "sink absence: a control that never arrived proves nothing" env_lib absent_says bx_main bx_z bx_n "marker never-came" "zzz-text" " control-never-came not found (the search proves nothing);"
expect_pass "sink absence: an entry of the zdr sandbox" env_lib absent_says bx_main bx_main bx_n "marker" "zzz-text" " entries-of-zdr found 4 times;"
expect_pass "sink absence: the text found" env_lib absent_says bx_main bx_z bx_n "marker" "planted" " text-planted found 2 times;"
expect_pass "sink absence: no entry of the main sandbox at all" env_lib absent_says bx_nobody bx_z bx_n "" "zzz" " control-main-command not found (the search proves nothing); control-main-event not found (the search proves nothing);"
absent_nothing() { sink_fake fail; same "$(e2e4_sink_absent bx_main bx_z bx_n marker zzz)" "parkana proved nothing for marker: parkana did not answer"; }
expect_pass "sink absence: a query without an answer proves nothing" env_lib absent_nothing
absent_summary() { sink_fake; e2e4_sink_absent bx_main bx_z bx_n "marker planted" "zzz" >/dev/null; same "$(e2e4_sink_absent_summary)" "control-marker=1 control-planted=2 control-main-command=3 control-main-event=1"; }
expect_pass "sink absence: the summary names the controls" env_lib absent_summary

# --- p4-b-oldsink: the sink's read-back and diagnosis, the old guest on node a ---
# A full answer (as many entries as the limit) that lacks the entry proves nothing.
pk_cut_is() { sink_fake; E2E4_PK_LIMIT=5; if n=$(e2e4_pk_n "" "$1" ""); then echo "$n"; else echo "none: $(e2e4_pk_why)"; fi; }
expect_pass "sink read-back: a full answer without the entry is cut" \
  bash -c '[ "$1" = "none: parkana'"'"'s answer was cut at 5 entries" ] || { echo "$1"; exit 1; }' _ "$(env_lib pk_cut_is bx_other 2>&1)"
expect_pass "sink read-back: a full answer with the entry counts" \
  bash -c '[ "$1" = 4 ] || { echo "$1"; exit 1; }' _ "$(env_lib pk_cut_is bx_main 2>&1)"
# The diagnosis of a failed wait: counts by kind and by event type, the
# database's marks, the logs role's sink lines.
sink_diag_fake() {
  sink_fake
  e2e2_sql() {
    case $1 in
      *string_agg*) echo "state.provisioning:marked,state.ready:unmarked" ;;
      *monitoring*) echo "monitoring=true,retention_row=true,zero_data_retention=false,deleted=false" ;;
      *) echo 7 ;;
    esac
  }
  mkdir -p "$ew/logs"
  printf '%s\n' '{"level":"WARN","msg":"log store rejected entries, dropped","component":"logsink"}' >"$ew/logs/server-logs.log"
}
sink_diag_has() { # WANT_LINE: a line of e2e4_sink_diag bx_main
  sink_diag_fake
  e2e4_sink_diag bx_main >"$ew/diag.out" 2>&1
  grep -qxF -- "$1" "$ew/diag.out" || { cat "$ew/diag.out"; return 1; }
}
expect_pass "sink diag: all entries by kind" env_lib sink_diag_has "parkana, all entries by kind: audit=1 command=3 event=1"
expect_pass "sink diag: the sandbox's entries by kind" env_lib sink_diag_has "parkana, entries of bx_main by kind: command=3 event=1"
expect_pass "sink diag: the sandbox's events by type" env_lib sink_diag_has "parkana, events of bx_main by type: state.ready=1"
expect_pass "sink diag: the database's marks" env_lib sink_diag_has \
  "database, events of bx_main (type:sink mark): state.provisioning:marked,state.ready:unmarked"
expect_pass "sink diag: what the sink depends on" env_lib sink_diag_has \
  "database, bx_main: monitoring=true,retention_row=true,zero_data_retention=false,deleted=false"
expect_pass "sink diag: the events not taken yet" env_lib sink_diag_has "database, events no logs process took yet: 7"
expect_pass "sink diag: the logs role's sink lines" env_lib sink_diag_has \
  'logs role, its last sink lines: {"level":"WARN","msg":"log store rejected entries, dropped","component":"logsink"}|'
# p4-b-zdrsink: the history of a stopped sandbox is matched on a marker, not on
# the whole command text (the CLI shell-quotes several words: 'echo' 'MARKER').
cat >"$ew/hist.json" <<'EOF'
{"ok":true,"commands":[{"command":"'echo' 'e2e-kept-0a1b2c3d4e5f'"},{"command":"ls"}]}
EOF
hist_ok() { same "$(e2e4_history_why "$ew/hist.json" e2e-kept-0a1b2c3d4e5f)" ""; }
expect_pass "zdr history: a shell-quoted command holds the marker" env_lib hist_ok
hist_other() { # the marker of another run is not found, and the page is named
  same "$(e2e4_history_why "$ew/hist.json" e2e-kept-ffffffffffff)" \
    "no command of the history holds e2e-kept-ffffffffffff; the page held: 'echo' 'e2e-kept-0a1b2c3d4e5f' | ls"
}
expect_pass "zdr history: another run's marker is not found; the commands are printed" env_lib hist_other
hist_long() { # at most 20 commands, 80 characters each
  local long
  long=$(printf 'x%.0s' {1..100})
  jq -n --arg l "$long" '{commands: [range(25) | {command: $l}]}' >"$ew/hist-long.json"
  e2e4_history_why "$ew/hist-long.json" nope >"$ew/hist-long.out"
  same "$(grep -o 'x\{80,\}' "$ew/hist-long.out" | awk '{ print length($0) }' | sort -u)" 80 || return 1
  same "$(grep -o 'x\{80\}' "$ew/hist-long.out" | wc -l)" 20
}
expect_pass "zdr history: the failure lists at most 20 commands, cut to 80 characters" env_lib hist_long
hist_none() { printf '{"commands":[]}' >"$ew/hist-none.json"; same "$(e2e4_history_why "$ew/hist-none.json" m)" "no command of the history holds m; the page held: none"; }
expect_pass "zdr history: an empty page is named" env_lib hist_none
hist_nonjson() { printf 'oops' >"$ew/hist-bad.json"; same "$(e2e4_history_why "$ew/hist-bad.json" m)" "no command of the history holds m; the page held: an answer that is not JSON"; }
expect_pass "zdr history: an answer that is not JSON is named" env_lib hist_nonjson

# p4-b-zdrsink: a text goes into the query as a LogQL line filter, so a long
# run of the same sandbox cannot push the line past the limit.
pk_query_is() { # KIND SANDBOX TEXT WANT_QUERY
  sink_fake
  rm -f "$ew/pk.query"
  e2e4_pk_n "$1" "$2" "$3" >/dev/null || true
  same "$(cat "$ew/pk.query" 2>/dev/null)" "$4"
}
expect_pass "sink query: a text is a line filter after the kind's selector" env_lib pk_query_is command bx_main "planted one" \
  '{service_name="bbraft-server", kind="command"} |= "planted one"'
expect_pass "sink query: a text without a kind filters the whole service" env_lib pk_query_is "" "" e2e-sink-mark-0123abcd \
  '{service_name="bbraft-server"} |= "e2e-sink-mark-0123abcd"'
expect_pass "sink query: a double quote in the text is escaped" env_lib pk_query_is event bx_main '"type":"state.ready"' \
  '{service_name="bbraft-server", kind="event"} |= "\"type\":\"state.ready\""'
expect_pass "sink query: no text, no filter" env_lib pk_query_is command bx_main "" '{service_name="bbraft-server", kind="command"}'
pk_text_refused() { # TEXT: refused without a query, and says why
  sink_fake
  rm -f "$ew/pk.query"
  if e2e4_pk_n "" "" "$1" >"$ew/pk.out"; then echo "answered"; return 1; fi
  [ ! -e "$ew/pk.query" ] && [ ! -s "$ew/pk.out" ] || { echo "a query was sent"; return 1; }
  case $(e2e4_pk_why) in *"cannot go into a LogQL line filter"*) ;; *) echo "no reason: $(e2e4_pk_why)"; return 1 ;; esac
}
expect_pass "sink query: a backslash in the text is refused" env_lib pk_text_refused 'a\b'
expect_pass "sink query: a line break in the text is refused" env_lib pk_text_refused $'a\nb'
pk_wait_fails() {
  sink_diag_fake
  E2E4_SINK_WAIT=1
  e2e4_pk_wait "the ready event" event bx_other '"type":"state.ready"'
}
expect_fail "sink wait: a missing entry fails with the diagnosis first" "parkana, entries of bx_other by kind: none" env_lib pk_wait_fails
expect_fail "sink wait: and says what was waited for" "the ready event is not in parkana within 1s (kind 'event', sandbox 'bx_other')" env_lib pk_wait_fails

# The copy of the older image into node a's image root: a fake root under $ew,
# with a current image published read-only as the role does.
oi_fake() { # [cp-fails]
  local r=$ew/oi
  [ ! -d "$r" ] || chmod -R u+w "$r"
  rm -rf "$r"
  mkdir -p "$r/images/cur-v9" "$r/src/ubuntu-old-v1" "$ew/p4"
  printf '{}\n' >"$r/images/cur-v9/manifest.json"
  chmod 0444 "$r/images/cur-v9/manifest.json"
  chmod 0555 "$r/images/cur-v9"
  printf 'manifest\n' >"$r/src/ubuntu-old-v1/manifest.json"
  printf 'disk\n' >"$r/src/ubuntu-old-v1/root.qcow2"
  rm -f "$ew/p4/old-image.ver"
  _e2e_node_image_root=$r/images E2E_OLD_IMAGE=$r/src/ubuntu-old-v1 E2E4_OLD_IMAGE_MARGIN=0
  if [ "${1:-}" = cp-fails ]; then
    e2e_priv() {
      if [ "$1" = cp ]; then mkdir -p "${*: -1}" && printf 'half\n' >"${*: -1}/root.qcow2"; return 1; fi
      if [ "$1" = rm ]; then chmod -R u+w "${*: -1}" 2>/dev/null || true; fi
      "$@"
    }
  else
    e2e_priv() { if [ "$1" = rm ]; then chmod -R u+w "${*: -1}" 2>/dev/null || true; fi; "$@"; }
  fi
}
oi_done() { [ ! -d "$ew/oi" ] || chmod -R u+w "$ew/oi"; }
oi_put() {
  oi_fake
  e2e4_old_image_put ubuntu-old-v1 cur-v9
  local r=$ew/oi/images rc=0
  same "$(stat -c %a "$r/ubuntu-old-v1") $(stat -c %a "$r/ubuntu-old-v1/root.qcow2") $(cat "$r/ubuntu-old-v1/root.qcow2")" "555 444 disk" || rc=1
  [ ! -e "$(e2e4_old_image_part)" ] || { echo "the partial copy is left"; rc=1; }
  same "$(cat "$ew/p4/old-image.ver")" ubuntu-old-v1 || rc=1
  oi_done
  return "$rc"
}
expect_pass "old guest: the older image is published beside node a's, with its modes" env_lib oi_put
oi_cp_fails() {
  oi_fake cp-fails
  local out rc=0
  out=$( (e2e4_old_image_put ubuntu-old-v1 cur-v9) 2>&1) && rc=1
  grep -q "copy ubuntu-old-v1 into node a's image root" <<<"$out" || { echo "$out"; rc=1; }
  [ ! -e "$(e2e4_old_image_part)" ] || { echo "the partial copy is left"; rc=1; }
  [ ! -e "$ew/oi/images/ubuntu-old-v1" ] || { echo "a copy is in place"; rc=1; }
  oi_done
  return "$rc"
}
expect_pass "old guest: a copy that fails half way leaves nothing behind" env_lib oi_cp_fails
oi_there() {
  oi_fake
  mkdir -p "$ew/oi/images/ubuntu-old-v1"
  local out rc=0
  out=$( (e2e4_old_image_put ubuntu-old-v1 cur-v9) 2>&1) && rc=1
  grep -q "has ubuntu-old-v1 already" <<<"$out" || { echo "$out"; rc=1; }
  [ ! -e "$ew/p4/old-image.ver" ] || { echo "the trap would remove what was there before"; rc=1; }
  oi_done
  return "$rc"
}
expect_pass "old guest: an image that is there already is not replaced, nor removed by the trap" env_lib oi_there
oi_full() {
  oi_fake
  E2E4_OLD_IMAGE_MARGIN=$((1 << 62))
  local out rc=0
  out=$( (e2e4_old_image_put ubuntu-old-v1 cur-v9) 2>&1) && rc=1
  grep -q "MiB free; the copy of ubuntu-old-v1 needs" <<<"$out" || { echo "$out"; rc=1; }
  [ ! -e "$(e2e4_old_image_part)" ] && [ ! -e "$ew/oi/images/ubuntu-old-v1" ] || { echo "something was copied"; rc=1; }
  oi_done
  return "$rc"
}
expect_pass "old guest: no copy without the room for it" env_lib oi_full

# The undo: the copy and the drop-in go while node a is down, before its start.
oi_undo_fake() { # CALLS: every privileged step, the node's restore, a delete
  oi_fake
  _e2e_node_service=e2e-fake-node
  e2e_priv() { # records every call; systemctl only pretends
    printf '%s\n' "$*" >>"$ew/undo.calls"
    [ "$1" != systemctl ] || return 0
    if [ "$1" = rm ]; then chmod -R u+w "${@: -1}" 2>/dev/null || true; fi
    "$@"
  }
  e2e4_dropin() { printf '%s\n' "$ew/oi/dropin"; }
  e2e3_node_restore() { echo restore >>"$ew/undo.calls"; }
  e2e2_poll() { shift; "$@"; }
  e2e4_node_default_is() { [ "$1" = cur-v9 ]; }
  e2e2_sql() { echo 1; }
  mkdir -p "$ew/bin" "$ew/oi/dropin"
  printf '#!/bin/sh\necho "delete $2" >>"%s"\n' "$ew/undo.calls" >"$ew/bin/fakeb"
  chmod +x "$ew/bin/fakeb"
  B=$ew/bin/fakeb
  rm -f "$ew/undo.calls"
  printf 'cur-v9\n' >"$ew/p4/old-image.cur"
}
oi_undo() {
  oi_undo_fake
  e2e4_old_image_put ubuntu-old-v1 cur-v9
  : >"$ew/oi/dropin/$E2E4_OLD_IMAGE_DROPIN"
  E2E4_OLD_ID=bx_old
  rm -f "$ew/undo.calls"
  local rc=0 stop rmimg reload restore
  e2e4_old_image_undo || { echo "undo returned 1"; rc=1; }
  stop=$(grep -n '^systemctl stop ' "$ew/undo.calls" | cut -d: -f1) || true
  rmimg=$(grep -nxF "rm -rf -- $ew/oi/images/ubuntu-old-v1" "$ew/undo.calls" | cut -d: -f1) || true
  reload=$(grep -n '^systemctl daemon-reload' "$ew/undo.calls" | cut -d: -f1) || true
  restore=$(grep -nx 'restore' "$ew/undo.calls" | cut -d: -f1) || true
  grep -qx 'delete bx_old' "$ew/undo.calls" || { echo "the sandbox was not deleted"; rc=1; }
  [ -n "$stop" ] && [ -n "$rmimg" ] && [ -n "$reload" ] && [ -n "$restore" ] &&
    [ "$stop" -lt "$rmimg" ] && [ "$rmimg" -lt "$reload" ] && [ "$reload" -lt "$restore" ] ||
    { echo "order: $(tr '\n' '|' <"$ew/undo.calls")"; rc=1; }
  [ ! -e "$ew/oi/images/ubuntu-old-v1" ] && [ -d "$ew/oi/images/cur-v9" ] || { echo "the images are not as before"; rc=1; }
  [ ! -e "$ew/oi/dropin" ] || { echo "the drop-in is left"; rc=1; }
  [ ! -e "$ew/p4/old-image.ver" ] || { echo "the marker is left"; rc=1; }
  oi_done
  return "$rc"
}
expect_pass "old guest: the undo deletes the sandbox, then removes copy and drop-in with node a down, then starts it" env_lib oi_undo
oi_undo_nothing() {
  oi_undo_fake
  E2E4_OLD_ID=""
  local rc=0
  e2e4_old_image_undo || { echo "undo returned 1"; rc=1; }
  same "$(tr '\n' '|' <"$ew/undo.calls")" "test -e $ew/oi/dropin/$E2E4_OLD_IMAGE_DROPIN|test -e $ew/oi/images/.e2e-old-image.part|restore|" || rc=1
  oi_done
  return "$rc"
}
expect_pass "old guest: an undo before anything changed only checks and restores" env_lib oi_undo_nothing
oi_undo_away() {
  oi_undo_fake
  e2e4_node_default_is() { return 1; }
  local out rc=0
  out=$(e2e4_old_image_undo 2>&1) && { echo "undo returned 0"; rc=1; }
  grep -q "not seen with its own default image cur-v9" <<<"$out" || { echo "$out"; rc=1; }
  oi_done
  return "$rc"
}
expect_pass "old guest: node a not back with its default image fails the undo" env_lib oi_undo_away

# The helpers' own tests.
if go test -count=1 ./deploy/dev/gitsrv/ ./deploy/dev/snapprobe/ >"$tmp/helpers-test.out" 2>&1; then
  ok "go test gitsrv snapprobe"
else
  bad "go test gitsrv snapprobe: $(tail -n 20 "$tmp/helpers-test.out")"
fi

printf '\n%d passed, %d failed\n' "$passed" "$failed"
[ "$failed" = 0 ]
