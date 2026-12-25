#!/usr/bin/env bash
# Phase 7, sharing a sandbox of an organization, end to end on a real node and
# guest: a person who loses the use of a sandbox can no longer log in with the SSH
# key they added, and the creator's logins are wiped before anyone else gets in.
#
# Run it from the repository root, only on a THROWAWAY KVM host, like e2e-p4.sh,
# whose set-up, runner, helpers, teardown and secret scan it reuses (it sources
# e2e-p4.sh as a library, and through it e2e-p3.sh and the rest):
#
#   BBRAFT_TEST_DATABASE_URL=postgres://... bash deploy/dev/e2e-p7-b8.sh
#
# Needs what e2e-p4.sh needs, a node that reports the feature "logins" and a guest
# image built from this tree. E2E_ONLY takes a comma separated list of the b8
# stages (b8-wipe or wipe); b8-cleanup and secret-scan always run.
#
# Two people take part. The creator is the run's main account and owns the
# organization; the member has an account of their own, and an SSH key of their own.
#
# Stages, each ending in one PASS or FAIL line:
#
#   set-up (a failure stops the run):
#     preflight build image helpers+baseline services p4-tokens node p4-prepare
#     b8-prepare            the member's account, the organization, two SSH keys, the
#                           planted texts, the stand-in for an old guest agent
#   features (a failure is counted and the run goes on):
#     b8-removed-running    private: the member can't add a key; shared: both people
#                           log in; the member is removed from the organization while
#                           the sandbox runs: their login is refused
#     b8-removed-stopped    the same with the sandbox stopped at the removal: the
#                           member is refused from the first try after the next start
#     b8-unshared-running   as b8-removed-running, with an unshare
#     b8-unshared-stopped   as b8-removed-stopped, with an unshare
#     b8-wipe               a private sandbox with an AI key in its env and logins
#                           planted by hand is shared, stopped, and started by the
#                           member: none of them is left. Then a login typed in by
#                           hand after that: a plain share warns and leaves it, a
#                           share with the wipe option takes the member's SSH key out
#                           at once and removes the login at the next start
#     b8-old-guest-keys     an agent without RemoveSSHKeys: the whole key file goes
#     b8-old-guest-wipe     an agent that can't prove the wipe: the start is refused
#                           with logins_not_wiped and the ingress never opens; made
#                           private again, the sandbox starts for its creator
#     b8-cleanup            the organization's sandboxes are deleted (the teardown of
#                           the library lists the personal wallet only)
#     secret-scan
#
# "Refused" means that ssh exits 255 with "Permission denied" while, in the same
# step, the creator's key logs in at the same address: a dead port, a stopped VM or
# a wrong host key can't pass for a refusal.
#
# The two old-guest stages run a STAND-IN, not a real old agent: this tree's agent
# built from a copy in which RemoveSSHKeys is not served and the wipe is ignored.
# Their PASS lines say so, and each proves first that the stand-in is what runs.
#
# No secret in the output: planted values are random texts of this run, handed over
# in files and never in argv; only names, counts and SHA-256 are printed.
#
# Bounds, seconds. Every b8 stage has a deadline, and no step of it gets more time
# than is left, so a stage ends within its bound (and a few seconds):
#   set-up of the library 4080 (image 1800 of it), b8-prepare 600
#   b8-removed-running 720, b8-removed-stopped 960, b8-unshared-running 720
#   b8-unshared-stopped 960, b8-wipe 1560, b8-old-guest-keys 1200
#   b8-old-guest-wipe 1080, b8-cleanup 840, secret-scan 120, delete-all+leaks 420
#   total 13260 s (221 min)
# After a failed stage the next one first deletes its sandbox, at most 180 s more,
# which b8-cleanup then does not need.

set -euo pipefail
set -E

E2E_OUT=${E2E_OUT:-$HOME/.cache/bamboo-raft/p7}
export E2E_OUT
b8_here=$(dirname -- "${BASH_SOURCE[0]}")
# The library would read E2E_ONLY with its own stage names.
b8_only=${E2E_ONLY:-}
unset E2E_ONLY
# shellcheck source=deploy/dev/e2e-p4.sh
E2E_P4_LIB=1 source "$b8_here/e2e-p4.sh"

# ---------------------------------------------------------------------------
# Constants and state.
# ---------------------------------------------------------------------------
B8_MARKER="b8 creator, kept by the wipe" # user.name in .gitconfig: the control text of every search
B8_REMOTE=https://git.example.com/team/repo.git
# The labels of the texts planted in files under the home directory.
B8_IN_HOME=(git-store git-section git-header remote-url remote-push npm netrc)
B8_AGENT=/usr/local/bin/bbraft-guest
# Prints the SHA-256 of the variable that holds the AI key, or "unset".
# shellcheck disable=SC2016 # expanded in the guest
B8_VAR='if [ -n "${B8_AI_KEY+x}" ]; then printf %s "$B8_AI_KEY" | sha256sum | cut -c1-64; else echo unset; fi'

b8_mate_key="" # the member's API key
b8_mate_id=""  # and account id
b8_org=""      # the organization's id
B8_ID=""       # the sandbox of the stage
B8_CODE=""     # the HTTP status of the last b8_call
B8_DEADLINE=0  # of the stage, in $SECONDS

B8_STAGES=(
  stage_b8_removed_running stage_b8_removed_stopped
  stage_b8_unshared_running stage_b8_unshared_stopped
  stage_b8_wipe stage_b8_old_guest_keys stage_b8_old_guest_wipe
  stage_b8_cleanup stage_p4_secret_scan
)

# b8_pick LIST prints the stage functions of a comma or space separated list of
# stage names, in the order of B8_STAGES. An unknown name is an error: a run that
# tests nothing must not pass.
b8_pick() {
  local name fn s wanted=" "
  for name in ${1//,/ }; do
    fn=${name#b8-} fn=stage_b8_${fn//-/_}
    [ "$name" != secret-scan ] || fn=stage_p4_secret_scan
    [[ " ${B8_STAGES[*]} " == *" $fn "* ]] || { echo "E2E_ONLY: there is no stage '$name'" >&2; return 1; }
    wanted="$wanted$fn "
  done
  [ "$wanted" != " " ] || { echo "E2E_ONLY names no stage" >&2; return 1; }
  for s in "${B8_STAGES[@]}"; do
    case $s in stage_b8_cleanup | stage_p4_secret_scan) printf '%s\n' "$s"; continue ;; esac
    if [[ $wanted == *" $s "* ]]; then printf '%s\n' "$s"; fi
  done
}

E2E3_SETUP_STAGES=("${E2E4_SETUP_STAGES[@]}" stage_b8_prepare)
E2E3_STAGES=("${B8_STAGES[@]}")
if [ -n "$b8_only" ]; then
  b8_picked=$(b8_pick "$b8_only") || exit 2
  mapfile -t E2E3_STAGES <<<"$b8_picked"
fi

# ---------------------------------------------------------------------------
# Time.
# ---------------------------------------------------------------------------
# b8_stage NAME BOUND starts a stage that ends within BOUND seconds.
b8_stage() {
  e2e_stage "$1"
  if [ "${e2e3_failures:-0}" != 0 ]; then
    B8_DEADLINE=$((SECONDS + 180))
    b8_sweep || echo "a sandbox that a failed stage left is not deleted yet"
  fi
  B8_DEADLINE=$((SECONDS + $2))
}

# b8_secs WANT prints the seconds a step may take: WANT, or what the stage has left.
b8_secs() {
  local left=$((B8_DEADLINE - SECONDS))
  [ "$left" -le "$1" ] || left=$1
  [ "$left" -ge 1 ] || left=1
  printf '%s\n' "$left"
}

# b8_within SECONDS CMD... tries CMD once a second until it succeeds, by the clock.
# CMD must not end the stage.
b8_within() {
  local end
  end=$((SECONDS + $(b8_secs "$1")))
  shift
  while :; do
    if "$@" >/dev/null 2>&1; then return 0; fi
    [ "$SECONDS" -lt "$end" ] || return 1
    sleep 1
  done
}

# ---------------------------------------------------------------------------
# The API and the CLI as one of the two people: creator or mate.
# ---------------------------------------------------------------------------
b8_key() {
  case $1 in
    creator) printf '%s\n' "$api_key" ;;
    mate) printf '%s\n' "$b8_mate_key" ;;
    *) echo "b8_key: nobody is called '$1'" >&2; return 1 ;;
  esac
}

# b8_json NAME JQ_ARGUMENT... writes a request body (0600) and prints its path.
b8_json() {
  local f=$work/secrets/b8-$1.json
  shift
  (umask 077; jq -n "$@" >"$f") || return 1
  printf '%s\n' "$f"
}

# b8_api WHO NAME METHOD PATH [BODYFILE] prints the status; the answer stays in
# $work/secrets/b8-NAME.body.
b8_api() {
  local key body=${5:-}
  local -a cfg
  key=$(b8_key "$1") || return 1
  cfg=("header = \"Authorization: Bearer $key\"" "request = \"$3\"" "max-time = $(b8_secs 30)")
  [ -z "$body" ] || cfg+=('header = "Content-Type: application/json"' "data-binary = \"@$body\"")
  e2e3_curl "b8-$2" "http://127.0.0.1:$E2E3_API_PORT$4" "${cfg[@]}"
}

# b8_call WHO WANT NAME METHOD PATH [BODYFILE] fails unless the status matches the
# pattern WANT, and leaves it in B8_CODE. A 503 that names a time to wait is tried
# again within 30 s, as any client must.
b8_call() {
  local who=$1 want=$2 t0=$SECONDS wait
  shift 2
  while :; do
    B8_CODE=$(b8_api "$who" "$@")
    wait=$(E2E4_RETRY_LIMIT=30 e2e4_retry_after "$B8_CODE" "$want" "$work/secrets/b8-$1.body" $((SECONDS - t0))) || break
    echo "$2 $3: HTTP 503, again in ${wait}s as the answer says"
    sleep "$wait"
  done
  [[ $B8_CODE =~ ^($want)$ ]] ||
    e2e_fail "$2 $3 as the $who: HTTP $B8_CODE, want $want: $(head -c 300 "$work/secrets/b8-$1.body" 2>/dev/null | e2e_redact)"
}
b8_answer() { jq -r "$2" "$work/secrets/b8-$1.body"; } # NAME JQ_FILTER

# b8_in WHO ID SCRIPT prints the standard output of a bash script in the sandbox.
b8_in() {
  local key n rc=0 d=$work/secrets
  key=$(b8_key "$1")
  n=$(b8_secs 60)
  BBRAFT_API_KEY=$key timeout -k 5 $((n + 15)) "$B" exec "$2" --timeout "$n" --json -- bash -c "$3" \
    >"$d/b8-in.json" 2>"$d/b8-in.err" </dev/null || rc=$?
  [ "$rc" = 0 ] ||
    e2e_fail "in $2 as the $1 (exit $rc): $(printf '%s' "$3" | tr '\n' ' ' | cut -c1-120): $(cat "$d/b8-in.json" "$d/b8-in.err" | tail -c 300 | e2e_redact)"
  jq -r '.stdout // empty' "$d/b8-in.json"
}
b8_runs() { # WHO ID: a command runs (a condition: it never ends the stage)
  local key
  key=$(b8_key "$1") || return 1
  BBRAFT_API_KEY=$key timeout 20 "$B" exec "$2" --timeout 10 -- true </dev/null
}
b8_push() { # WHO ID DIR DESTINATION
  local key
  key=$(b8_key "$1")
  BBRAFT_API_KEY=$key e2e_ok timeout -k 5 "$(b8_secs 90)" "$B" push "$2" "$3" --to "$4"
}

# ---------------------------------------------------------------------------
# The organization and its sandboxes.
# ---------------------------------------------------------------------------
# b8_join makes the member one of the organization, if they are not (a stage before
# may have removed them).
b8_join() {
  local f n
  n=$(e2e2_sql "SELECT count(*) FROM public.org_members WHERE account_id=:'who'::uuid" -v who="$b8_mate_id")
  [ "$n" = 0 ] || return 0
  f=$(b8_json invite '{role: "member"}')
  b8_call creator 201 invite POST "/api/bbraft/orgs/$b8_org/invites" "$f"
  e2e3_secret "$(b8_answer invite .code)"
  (umask 077; jq '{code: .code}' "$work/secrets/b8-invite.body" >"$work/secrets/b8-accept.json")
  b8_call mate 200 accept POST /api/bbraft/invites/accept "$work/secrets/b8-accept.json"
  rm -f "$work/secrets/b8-invite.body" "$work/secrets/b8-accept.json"
  echo "the member joined the organization with an invite"
}

b8_up() { # WHO ID: ready, and it runs their commands
  b8_within 180 e2e2_ready_on "$2" "" || e2e_fail "$2 is '$(e4_state_of "$2")', not ready within its limit ($(e4_evidence "$2"))"
  b8_within 60 b8_runs "$1" "$2" || e2e_fail "$2 is ready but runs no command of the $1 within its limit"
}

# b8_new NAME [env] makes a private sandbox of the organization, with the AI key as
# a variable when asked, and leaves its id in B8_ID.
b8_new() {
  local f
  # shellcheck disable=SC2016 # jq variables
  if [ "${2:-}" = env ]; then
    f=$(b8_json new --arg org "$b8_org" --arg name "b8-$1" --rawfile ai "$work/secrets/b8-plant/ai" \
      '{type: "small", ttlSeconds: 7200, org: $org, name: $name, visibility: "private", env: {B8_AI_KEY: $ai}}')
  else
    f=$(b8_json new --arg org "$b8_org" --arg name "b8-$1" \
      '{type: "small", ttlSeconds: 7200, org: $org, name: $name, visibility: "private"}')
  fi
  b8_call creator 202 new POST /api/v1/sandboxes "$f"
  B8_ID=$(b8_answer new '.id // .sandbox.id // empty')
  [[ $B8_ID == bx_* ]] || e2e_fail "the create answered no bx_ id"
  b8_up creator "$B8_ID"
  echo "$B8_ID: a private sandbox of the organization${2:+ with an AI key in its env}"
}

b8_stop() { # ID, by its creator
  b8_call creator '2..' stop POST "/api/v1/sandboxes/$1/stop" "$work/secrets/b8-empty.json"
  b8_within 120 e2e2_state_is "$1" archived || e2e_fail "$1 is '$(e4_state_of "$1")', not archived within its limit"
}
b8_resume() { # WHO ID: asks for the start and does not wait
  b8_call "$1" '2..' resume POST "/api/v1/sandboxes/$2/resume" "$work/secrets/b8-empty.json"
}

# b8_share ID RESTART [wipe] shares a running sandbox and checks what the answer says
# of a restart. One that needs it reads as private until then: the others can't use it.
b8_share() {
  local want="shared false false" got
  [ "$2" = false ] || want="private true true"
  if [ "${3:-}" = wipe ]; then
    b8_call creator 200 share POST "/api/bbraft/sandboxes/$1/share" "$(b8_json share '{wipe: true}')"
  else
    b8_call creator 200 share POST "/api/v1/sandboxes/$1/share"
  fi
  got=$(b8_answer share '"\(.sandbox.visibility) \(.sandbox.wipePendingUntilRestart) \(.restartRequired)"')
  [ "$got" = "$want" ] ||
    e2e_fail "the share answered visibility, wipePendingUntilRestart and restartRequired '$got', want '$want'"
  if [ "$2" = true ]; then
    [ "$(b8_answer share '.message | contains("Until then its visibility reads private") and contains("every member of the organization can use it")')" = true ] ||
      e2e_fail "the share does not say that it reads private until the restart and that every member can use it then: $(b8_answer share .message)"
  fi
  echo "shared${3:+ with the wipe option}: visibility, wipePendingUntilRestart and restartRequired are $got"
}

# b8_no_use WHO ID CODES WHERE: the API refuses them a command with one of CODES.
b8_no_use() {
  b8_call "$1" "$3" no-use POST "/api/v1/sandboxes/$2/commands" "$work/secrets/b8-true.json"
  echo "$4: a command of the $1 is HTTP $B8_CODE $(b8_answer no-use '.code // "without a code"')"
}
b8_private_to() { # WHO ID WHERE: ... because the sandbox is private
  b8_no_use "$1" "$2" 403 "$3"
  [ "$(b8_answer no-use .code)" = sandbox_private ] || e2e_fail "$3: the refusal is '$(b8_answer no-use .code)', not sandbox_private"
}

# b8_take_away removed|unshared ID ends the member's use of it.
b8_take_away() {
  if [ "$1" = removed ]; then
    b8_call creator 200 remove DELETE "/api/bbraft/orgs/$b8_org/members/$b8_mate_id"
    b8_no_use mate "$2" '403|404' "removed from the organization"
  else
    b8_call creator 200 unshare POST "/api/v1/sandboxes/$2/unshare"
    [ "$(b8_answer unshare .sandbox.visibility)" = private ] || e2e_fail "the unshare left the sandbox '$(b8_answer unshare .sandbox.visibility)'"
    b8_private_to mate "$2" "made private again"
  fi
}

b8_delete() { # ID: asks for it (a condition: it never ends the stage)
  BBRAFT_API_KEY=$api_key timeout "$(b8_secs 60)" "$B" delete "$1" --yes --json >"$work/logs/b8-delete.out" 2>&1 </dev/null
}
b8_drop() { # ID
  b8_delete "$1" || e2e_fail "delete $1: $(tail -n 3 "$work/logs/b8-delete.out" | e2e_redact)"
  b8_within 120 e2e4_deletion_released "$1" || e2e_fail "the deletion of $1 is $(e2e4_deletion_state "$1") at the end of its limit"
}

# b8_left prints the ids, "," apart, of the organization's sandboxes that are not
# deleted or still hold a reservation.
b8_left() {
  e2e2_sql "SELECT coalesce(string_agg(s.id, ',' ORDER BY s.id), '') FROM public.sandboxes s
    WHERE s.owner_id IN (SELECT org_id FROM public.org_members WHERE account_id=:'who'::uuid)
      AND (s.deleted_at IS NULL OR s.reserved_vcpus > 0 OR s.reserved_memory_mib > 0 OR s.reserved_disk_gib > 0)" -v who="$owner_uuid"
}
b8_none_left() { local ids; ids=$(b8_left) && [ -z "$ids" ]; }
# b8_sweep deletes them all, within what the stage has left. It never ends the stage.
b8_sweep() {
  local ids id
  ids=$(b8_left) || return 1
  [ -n "$ids" ] || return 0
  for id in ${ids//,/ }; do
    echo "deleting $id, left by a failed stage"
    b8_delete "$id" || echo "delete $id: $(tail -n 1 "$work/logs/b8-delete.out" | e2e_redact | cut -c1-200)"
  done
  b8_within 600 b8_none_left
}

# ---------------------------------------------------------------------------
# SSH, from the client network namespace, with a key per person.
# ---------------------------------------------------------------------------
# b8_ssh_to WHO HOST PORT USER KNOWN_HOSTS CMD; without KNOWN_HOSTS any host key is
# taken, which only a login that must be refused may do.
b8_ssh_to() {
  local d=$work/secrets
  local -a host_key=(-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null)
  [ -z "$5" ] || host_key=(-o StrictHostKeyChecking=yes -o "UserKnownHostsFile=$5")
  e2e_client timeout "$(b8_secs 30)" ssh -F /dev/null -i "$d/b8-ssh-$1" -o IdentitiesOnly=yes -o BatchMode=yes \
    "${host_key[@]}" -o ConnectTimeout=10 -o ServerAliveInterval=5 -o ServerAliveCountMax=2 \
    -p "$3" "$4@$2" "$6" </dev/null
}
b8_ssh() { # WHO ID CMD: at the address the last b8_ssh_add of the sandbox got
  local host port user
  read -r host port user <"$work/secrets/b8-$2.to"
  b8_ssh_to "$1" "$host" "$port" "$user" "$work/secrets/b8-$2.known" "$3"
}

# b8_ssh_add WHO ID authorizes their key and notes the address and the host key.
b8_ssh_add() {
  local d=$work/secrets endpoint host_key
  b8_call "$1" 200 sshkey POST "/api/v1/sandboxes/$2/sshkey" "$d/b8-ssh-$1.json"
  endpoint=$(b8_answer sshkey '.sshEndpoint // empty')
  host_key=$(b8_answer sshkey '.hostKey // empty')
  [[ $endpoint == *:* ]] && [ -n "$host_key" ] || e2e_fail "the sshkey answer has no endpoint or host key"
  printf '[%s]:%s %s\n' "${endpoint%:*}" "${endpoint##*:}" "$host_key" >"$d/b8-$2.known"
  printf '%s %s %s\n' "${endpoint%:*}" "${endpoint##*:}" "$(b8_answer sshkey .sshUser)" >"$d/b8-$2.to"
}

b8_logs_in() { [ "$(b8_ssh "$1" "$2" 'echo b8-in' 2>"$work/logs/b8-ssh.err")" = b8-in ]; } # WHO ID, a condition
b8_is_denied() { # WHO ID, a condition: sshd itself says no
  local rc=0
  b8_ssh "$1" "$2" true >/dev/null 2>"$work/logs/b8-ssh.err" || rc=$?
  [ "$rc" = 255 ] && grep -q 'Permission denied' "$work/logs/b8-ssh.err"
}
b8_ssh_said() { tail -n 2 "$work/logs/b8-ssh.err" | tr '\n' ' ' | e2e_redact | cut -c1-300; }
b8_login() { # WHO ID WHERE
  b8_within 30 b8_logs_in "$1" "$2" || e2e_fail "$3: the $1 can't log in over SSH: $(b8_ssh_said)"
  echo "$3: the $1 logs in over SSH"
}
b8_denied() { # WHO ID SECONDS WHERE
  b8_within "$3" b8_is_denied "$1" "$2" || e2e_fail "$4: SSH does not refuse the $1's key within ${3}s: $(b8_ssh_said)"
  echo "$4: SSH refuses the $1's key (exit 255, Permission denied)"
}

# b8_keys_are ID WANT WHERE compares whose keys the guest's own file has: "creator
# mate", "creator", or "absent" when there is no file.
b8_keys_are() {
  local raw who got=""
  # shellcheck disable=SC2016 # expanded in the guest
  raw=$(b8_in creator "$1" 'set -o pipefail; f=/home/user/.ssh/authorized_keys
    if [ ! -e "$f" ] && [ ! -L "$f" ]; then echo absent; elif [ -s "$f" ]; then ssh-keygen -lf "$f" | cut -d" " -f2; fi')
  [ "$raw" != absent ] || got=absent
  for who in creator mate; do
    if grep -qxF -- "$(cat "$work/secrets/b8-ssh-$who.fpr")" <<<"$raw"; then got="$got${got:+ }$who"; fi
  done
  [ "${got:-empty}" = "$2" ] || e2e_fail "$3: the guest's authorized_keys has the keys of: ${got:-nobody}; want: $2"
  echo "$3: the guest's authorized_keys: $got"
}

# b8_both_in NAME: a new sandbox, private and then shared, that both people log in to.
b8_both_in() {
  b8_join
  [ -n "$B8_ID" ] || b8_new "$1"
  b8_call mate 403 sshkey-private POST "/api/v1/sandboxes/$B8_ID/sshkey" "$work/secrets/b8-ssh-mate.json"
  echo "private: the member adding an SSH key is HTTP 403 $(b8_answer sshkey-private .code)"
  b8_share "$B8_ID" false
  b8_ssh_add creator "$B8_ID"
  b8_ssh_add mate "$B8_ID"
  b8_login creator "$B8_ID" shared
  b8_login mate "$B8_ID" shared
  b8_keys_are "$B8_ID" "creator mate" shared
}

# ---------------------------------------------------------------------------
# What the creator leaves in a sandbox.
# ---------------------------------------------------------------------------
# b8_plant_make writes the texts, the files that hold them and the search patterns
# to $work/secrets/b8-plant, b8-late and b8-search.
b8_plant_make() {
  local d=$work/secrets/b8-plant n
  mkdir -p "$d/push" "$work/secrets/b8-late" "$work/secrets/b8-search"
  (
    umask 077
    for n in ai late "${B8_IN_HOME[@]}"; do
      e2e3_hex 20 >"$d/$n"
      printf '%s\t%s\n' "$n" "$(cat "$d/$n")"
    done >"$d/patterns"
    printf 'control\t%s\n' "$B8_MARKER" >>"$d/patterns"
    base64 <"$d/patterns" >"$work/secrets/b8-search/patterns.b64"
    printf 'https://b8:%s@git.example.com\n' "$(cat "$d/git-store")" >"$d/push/git-credentials"
    printf 'https://b8:%s@git.example.com\n' "$(cat "$d/late")" >"$work/secrets/b8-late/git-credentials"
    {
      printf '[user]\n\tname = %s\n' "$B8_MARKER"
      printf '[credential "https://git.example.com"]\n\thelper = "!f() { echo password=%s; }; f"\n' "$(cat "$d/git-section")"
      printf '[http "https://git.example.com/"]\n\textraHeader = Authorization: Bearer %s\n' "$(cat "$d/git-header")"
    } >"$d/push/gitconfig"
    {
      printf '[remote "origin"]\n\turl = https://b8:%s@%s\n' "$(cat "$d/remote-url")" "${B8_REMOTE#https://}"
      printf '\tpushurl = https://b8:%s@%s\n' "$(cat "$d/remote-push")" "${B8_REMOTE#https://}"
    } >"$d/push/repo-config"
    printf '//registry.example.com/:_authToken=%s\n' "$(cat "$d/npm")" >"$d/push/npmrc"
    printf 'machine git.example.com login b8 password %s\n' "$(cat "$d/netrc")" >"$d/push/netrc"
  ) || e2e_fail "write the planted files"
  for n in ai late "${B8_IN_HOME[@]}"; do e2e3_secret "$(cat "$d/$n")"; done
  cp "$E2E4_TOOL" "$work/secrets/b8-search/tool.py"
}

b8_plant() { # ID: the creator signs in to everything
  b8_push creator "$1" "$work/secrets/b8-plant/push" /tmp/b8plant
  b8_in creator "$1" 'set -e; cd /home/user; git init -q repo; cat /tmp/b8plant/repo-config >>repo/.git/config
    for f in git-credentials gitconfig npmrc netrc; do mv -f "/tmp/b8plant/$f" ".$f"; chmod 600 ".$f"; done
    rm -rf /tmp/b8plant; sync' >/dev/null
  echo "planted: a git credential file, a credential section and an Authorization header in .gitconfig, a login in the url and pushurl of repo, .npmrc, .netrc"
}

# b8_found WHO ID WHERE LABEL... searches every file under the home directory: the
# texts of exactly these labels are there, and the control text.
b8_found() {
  local who=$1 id=$2 where=$3 out got want
  shift 3
  b8_push "$who" "$id" "$work/secrets/b8-search" /tmp/b8search
  out=$(b8_in "$who" "$id" 'set -e; sudo python3 -I -B /tmp/b8search/tool.py find --b64 --patterns /tmp/b8search/patterns.b64 /home/user
    sudo rm -rf /tmp/b8search')
  grep -q '^searched .* 0 unreadable$' <<<"$out" || e2e_fail "$where: the search did not read every file: $(tail -n 1 <<<"$out")"
  got=$(awk '$1 == "found" && $3 > 0 { print $2 }' <<<"$out" | sort | tr '\n' ' ')
  want=$(printf '%s\n' control "$@" | sort | tr '\n' ' ')
  [ "$got" = "$want" ] || e2e_fail "$where: a search of the home directory finds: ${got:-nothing}; want: $want"
  echo "$where: a search of the home directory ($(tail -n 1 <<<"$out")) finds: $got"
}

b8_ai_is() { # WHO ID there|gone WHERE: the AI key, in a command
  local got want=unset
  [ "$3" = gone ] || want=$(e2e4_sum "$work/secrets/b8-plant/ai")
  got=$(b8_in "$1" "$2" "$B8_VAR")
  [ "$got" = "$want" ] || e2e_fail "$4: the AI key's variable is ${got:0:12} in a command, want ${want:0:12}"
  echo "$4: the AI key's variable is $3 in a command"
}
b8_ai_ssh_is() { # WHO ID there|gone WHERE: the same over SSH
  local got want=unset
  [ "$3" = gone ] || want=$(e2e4_sum "$work/secrets/b8-plant/ai")
  got=$(b8_ssh "$1" "$2" "$B8_VAR" 2>"$work/logs/b8-ssh.err") || e2e_fail "$4: SSH: $(b8_ssh_said)"
  [ "$got" = "$want" ] || e2e_fail "$4: the AI key's variable is ${got:0:12} over SSH, want ${want:0:12}"
  echo "$4: the AI key's variable is $3 over SSH"
}

# ---------------------------------------------------------------------------
# The stand-in for an agent that is too old.
# ---------------------------------------------------------------------------
# b8_edit FILE COUNT PATTERN REPLACEMENT edits the copy; another number of matches
# means that the source moved on and the stand-in would be this tree's agent.
b8_edit() {
  local n
  n=$(grep -c -- "$3" "$1" || true)
  [ "$n" = "$2" ] || e2e_fail "the stand-in: ${1##*/} has $n lines with '$3', want $2: the agent's source changed, adapt b8_stand_in_build"
  sed -i "s/$3/$4/g" "$1"
}
b8_stand_in_build() {
  local src=$work/b8-src
  mkdir -p "$src" "$work/b8-agent"
  tar -C "$repo" -cf - go.mod go.sum cmd/bbraft-guest internal | tar -C "$src" -xf - || e2e_fail "copy the source of the agent"
  # Not served: the Unimplemented server that the service embeds answers.
  b8_edit "$src/internal/guest/sshkeys.go" 1 '^func (s \*Service) RemoveSSHKeys(' 'func (s *Service) b8NotServed('
  # An old agent does not know the field: it wipes nothing and says so nowhere.
  b8_edit "$src/internal/guest/environ.go" 3 'req\.GetWipeCreatorLogins()' 'false'
  (cd "$src" && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 timeout "$(b8_secs 300)" go build -trimpath -buildvcs=false \
    -o "$work/b8-agent/bbraft-guest" ./cmd/bbraft-guest) || e2e_fail "build the stand-in"
  rm -rf "$src"
}

# b8_agent_sum ID prints the SHA-256 of the program that the agent's unit runs.
b8_agent_sum() {
  b8_in creator "$1" 'set -eo pipefail; pid=$(systemctl show -p MainPID --value bbraft-guest.service)
    [ "$pid" -gt 1 ]; sudo sha256sum "/proc/$pid/exe" | cut -d" " -f1'
}
b8_stand_in() { # ID: replaces the agent, restarts the sandbox and proves what runs
  local old new want
  want=$(e2e4_sum "$work/b8-agent/bbraft-guest")
  old=$(b8_agent_sum "$1")
  [ "$old" != "$want" ] || e2e_fail "the image's agent is the stand-in already: the check would prove nothing"
  b8_push creator "$1" "$work/b8-agent" /tmp/b8agent
  b8_in creator "$1" "set -e; sudo install -o root -g root -m 0755 /tmp/b8agent/bbraft-guest $B8_AGENT; rm -rf /tmp/b8agent; sync" >/dev/null
  b8_stop "$1"
  b8_resume creator "$1"
  b8_up creator "$1"
  new=$(b8_agent_sum "$1")
  [ "$new" = "$want" ] || e2e_fail "the running agent is ${new:0:16}, not the stand-in ${want:0:16}"
  echo "CHECK the running agent is the stand-in: /proc/MainPID/exe is ${new:0:16}, as built; the image's was ${old:0:16}"
}

# ---------------------------------------------------------------------------
# Set-up.
# ---------------------------------------------------------------------------
stage_b8_prepare() {
  b8_stage "b8-prepare" 600
  local d=$work/secrets who
  case ,$(e2e3_node_features), in
    *,logins,*) ;;
    *) e2e_fail "the node does not report logins (it reports: $(e2e3_node_features)): this build can't wipe a creator's logins" ;;
  esac
  printf '{}' >"$d/b8-empty.json"
  printf '{"command":"true"}' >"$d/b8-true.json"

  b8_mate_key="bmb_$(e2e3_hex 24)"
  e2e3_secret "$b8_mate_key"
  printf '%s' "$b8_mate_key" >"$d/b8-mate.key"
  (umask 077; jq --rawfile k "$d/b8-mate.key" '.keys += [{id: "b8mate", owner: (.keys[0].owner + "-b8mate"), key: $k}]' \
    "$d/keys.json" >"$d/keys.json.new")
  mv "$d/keys.json.new" "$d/keys.json"
  e2e4_role_kill9 api
  e2e3_role_start api
  server_pid=${e2e3_role_pid[api]}
  b8_within 60 e2e3_roles_up || e2e_fail "the api role did not come back within 60s"
  b8_call mate 200 me GET /api/v1/me
  b8_mate_id=$(b8_answer me '.user.id // empty')
  [ -n "$b8_mate_id" ] && [ "$b8_mate_id" != "$owner_uuid" ] || e2e_fail "the member has no account of their own"
  echo "the member's key added to the keys file; api restarted, the key answers /me with an account of its own"

  b8_call creator 201 org POST /api/bbraft/orgs "$(b8_json org '{name: "e2e-b8"}')"
  b8_org=$(b8_answer org '.org.id // empty')
  [ -n "$b8_org" ] || e2e_fail "the new organization has no id"
  b8_join

  for who in creator mate; do
    ssh-keygen -q -t ed25519 -N '' -C "b8-$who" -f "$d/b8-ssh-$who" || e2e_fail "ssh-keygen"
    ssh-keygen -lf "$d/b8-ssh-$who.pub" | cut -d' ' -f2 >"$d/b8-ssh-$who.fpr"
    # shellcheck disable=SC2016 # a jq variable
    b8_json "ssh-$who" --rawfile k "$d/b8-ssh-$who.pub" '{key: ($k | rtrimstr("\n"))}' >/dev/null
  done
  b8_plant_make
  b8_stand_in_build
  echo "two SSH keys, $((${#B8_IN_HOME[@]} + 2)) planted texts and a stand-in for an old guest agent ($(e2e4_sum "$work/b8-agent/bbraft-guest" | cut -c1-16)) made"
  e2e_pass
}

# ---------------------------------------------------------------------------
# The member loses the use of the sandbox.
# ---------------------------------------------------------------------------
b8_case_running() { # NAME removed|unshared
  b8_both_in "$1"
  b8_take_away "$2" "$B8_ID"
  b8_denied mate "$B8_ID" 60 "$2, still running"
  b8_login creator "$B8_ID" "$2, still running"
  b8_keys_are "$B8_ID" creator "$2, still running"
  b8_drop "$B8_ID"
  e2e_pass
}

# b8_first_tries ID T0: from the moment the node opens the ingress of the start
# asked for at T0, the member's tries are refused, the first one included.
b8_first_tries() {
  local host user port n=0 rc end err=$work/logs/b8-ssh.err
  e2e4_vm_until "$(b8_secs 180)" "the ingress of $1 opens" "ready >= $2 && pid > 0 && port > 0 && held == \"open\""
  port=$(e2e4_vm_get port)
  read -r host _ user <"$work/secrets/b8-$1.to"
  end=$((SECONDS + $(b8_secs 60)))
  while [ "$n" -lt 3 ]; do
    rc=0
    b8_ssh_to mate "$host" "$port" "$user" "" true >/dev/null 2>"$err" || rc=$?
    [ "$rc" != 0 ] || e2e_fail "the member's key logged in right after the start"
    # Anything else is an sshd that does not listen yet.
    if grep -q 'Permission denied' "$err"; then n=$((n + 1)); fi
    [ "$SECONDS" -lt "$end" ] || e2e_fail "sshd refused only $n tries within 60s of the open ingress: $(b8_ssh_said)"
    sleep 0.2
  done
  echo "started again: the member was refused $n times in a row from the moment the ingress opened, and never let in"
}

b8_case_stopped() { # NAME removed|unshared
  local t0
  trap 'e2e4_probes_stop' EXIT
  b8_both_in "$1"
  b8_stop "$B8_ID"
  b8_take_away "$2" "$B8_ID"
  e2e4_probes_new
  e2e4_vm_watch "$B8_ID"
  t0=$(e2e4_ms)
  b8_resume creator "$B8_ID"
  b8_first_tries "$B8_ID" "$t0"
  e2e4_probes_stop
  b8_up creator "$B8_ID"
  # Before the creator adds their key again, which only tells the new address.
  b8_keys_are "$B8_ID" creator "$2 while stopped, started again"
  b8_ssh_add creator "$B8_ID"
  b8_denied mate "$B8_ID" 10 "$2 while stopped, started again"
  b8_login creator "$B8_ID" "$2 while stopped, started again"
  b8_drop "$B8_ID"
  e2e_pass
}

stage_b8_removed_running() { b8_stage "b8-removed-running" 720; b8_case_running removed-running removed; }
stage_b8_removed_stopped() { b8_stage "b8-removed-stopped" 960; b8_case_stopped removed-stopped removed; }
stage_b8_unshared_running() { b8_stage "b8-unshared-running" 720; b8_case_running unshared-running unshared; }
stage_b8_unshared_stopped() { b8_stage "b8-unshared-stopped" 960; b8_case_stopped unshared-stopped unshared; }

# ---------------------------------------------------------------------------
# The creator's logins.
# ---------------------------------------------------------------------------
# b8_member_starts ID: the creator stops it, the member starts it and can use it.
b8_member_starts() {
  b8_stop "$1"
  b8_resume mate "$1"
  b8_up mate "$1"
  echo "stopped by the creator; the member started it and runs commands in it"
}

stage_b8_wipe() {
  b8_stage "b8-wipe" 1560
  local out want
  b8_join
  b8_new wipe env
  b8_plant "$B8_ID"
  b8_found creator "$B8_ID" "before the share" "${B8_IN_HOME[@]}"
  b8_ai_is creator "$B8_ID" there "before the share"
  b8_ssh_add creator "$B8_ID"
  b8_login creator "$B8_ID" "before the share"
  b8_ai_ssh_is creator "$B8_ID" there "before the share"

  b8_share "$B8_ID" true
  b8_no_use mate "$B8_ID" 403 "shared, not restarted"
  b8_member_starts "$B8_ID"
  b8_found mate "$B8_ID" "after the wipe"
  b8_ai_is mate "$B8_ID" gone "after the wipe"
  b8_ssh_add mate "$B8_ID"
  b8_login mate "$B8_ID" "after the wipe"
  b8_ai_ssh_is mate "$B8_ID" gone "after the wipe"
  out=$(b8_in mate "$B8_ID" 'set -e; git config --global user.name; cd /home/user/repo; git remote get-url origin; git remote get-url --push origin')
  want=$(printf '%s\n%s\n%s' "$B8_MARKER" "$B8_REMOTE" "$B8_REMOTE")
  [ "$out" = "$want" ] || e2e_fail "after the wipe: user.name and the two urls of the repository are not what they were without the login"
  b8_call mate 200 view GET "/api/v1/sandboxes/$B8_ID"
  [ "$(b8_answer view '.sandbox | "\(.holdsCreatorLogins) \(.wipePendingUntilRestart)"')" = "false false" ] ||
    e2e_fail "after the wipe the API says holdsCreatorLogins and wipePendingUntilRestart $(b8_answer view '.sandbox | "\(.holdsCreatorLogins) \(.wipePendingUntilRestart)"')"
  echo "after the wipe: user.name and the repository's urls stay, without the login; holdsCreatorLogins is false"

  # The wipe option, for a login that the server knows nothing of.
  b8_push creator "$B8_ID" "$work/secrets/b8-late" /tmp/b8late
  b8_in creator "$B8_ID" 'set -e; cd /home/user; mv /tmp/b8late/git-credentials .git-credentials; chmod 600 .git-credentials; rm -rf /tmp/b8late; sync' >/dev/null
  b8_share "$B8_ID" false
  [ "$(b8_answer share '.message | contains("This share wiped no logins")')" = true ] || e2e_fail "the share does not warn that it wiped no logins"
  [ "$(b8_in mate "$B8_ID" 'sha256sum </home/user/.git-credentials | cut -d" " -f1')" = "$(e2e4_sum "$work/secrets/b8-late/git-credentials")" ] ||
    e2e_fail "the member can't read the login typed in by hand: the wipe below would prove nothing"
  echo "a git credential typed in by hand: a plain share warns that it wiped no logins, and the member can read the file"
  b8_share "$B8_ID" true wipe
  b8_no_use mate "$B8_ID" 403 "the wipe option, not restarted"
  # They could use it until now, and their key is in it.
  b8_denied mate "$B8_ID" 60 "the wipe option, not restarted"
  b8_login creator "$B8_ID" "the wipe option, not restarted"
  b8_member_starts "$B8_ID"
  b8_found mate "$B8_ID" "after the wipe option"
  b8_in mate "$B8_ID" '[ ! -e /home/user/.git-credentials ] && [ ! -L /home/user/.git-credentials ]' >/dev/null
  echo "after the wipe option: the credential file is gone"
  b8_drop "$B8_ID"
  e2e_pass
}

# ---------------------------------------------------------------------------
# An agent that is too old.
# ---------------------------------------------------------------------------
stage_b8_old_guest_keys() {
  b8_stage "b8-old-guest-keys (a stand-in for an old agent)" 1200
  b8_join
  b8_new old-guest-keys
  b8_stand_in "$B8_ID"
  b8_both_in old-guest-keys
  b8_take_away unshared "$B8_ID"
  b8_denied mate "$B8_ID" 60 "unshared, old agent"
  b8_keys_are "$B8_ID" absent "unshared, old agent"
  b8_denied creator "$B8_ID" 10 "unshared, old agent"
  b8_ssh_add creator "$B8_ID"
  b8_login creator "$B8_ID" "unshared, their key added again"
  b8_denied mate "$B8_ID" 10 "unshared, the creator's key added again"
  b8_keys_are "$B8_ID" creator "unshared, the creator's key added again"
  b8_drop "$B8_ID"
  e2e_pass
}

b8_resume_job() { # ID: "STATE/REASON" of the latest start
  e2e2_sql "SELECT coalesce((SELECT state || '/' || last_error FROM public.jobs
    WHERE sandbox_id=:'id' AND kind='sandbox.resume' ORDER BY created_at DESC LIMIT 1), 'no start')" -v id="$1"
}
b8_resume_over() { case $(b8_resume_job "$1") in failed/* | done/* | cancelled/*) ;; *) return 1 ;; esac; }

stage_b8_old_guest_wipe() {
  b8_stage "b8-old-guest-wipe (a stand-in for an old agent)" 1080
  local t0 job held open
  trap 'e2e4_probes_stop' EXIT
  b8_join
  b8_new old-guest-wipe env
  b8_stand_in "$B8_ID"
  b8_plant "$B8_ID"
  b8_ai_is creator "$B8_ID" there "before the share"
  b8_share "$B8_ID" true
  b8_stop "$B8_ID"
  e2e4_probes_new
  e2e4_vm_watch "$B8_ID"
  t0=$(e2e4_ms)
  b8_resume mate "$B8_ID"
  b8_within 180 b8_resume_over "$B8_ID" || e2e_fail "the member's start did not end within its limit: $(b8_resume_job "$B8_ID")"
  job=$(b8_resume_job "$B8_ID")
  [ "$job" = failed/logins_not_wiped ] || e2e_fail "the member's start ended $job, want failed/logins_not_wiped"
  b8_within 30 e2e2_state_is "$B8_ID" archived || e2e_fail "after the refused start $B8_ID is '$(e4_state_of "$B8_ID")', not archived"
  # Only lines of this start: READY after T0. The hold must have been seen.
  read -r held open < <(awk -v t0="$t0" '$2 > 0 && $3 >= t0 { n[$5]++ } END { print n["held"] + 0, n["open"] + 0 }' "$E2E4_PROBES/vm")
  [ "$held" -ge 1 ] && [ "$open" = 0 ] || e2e_fail "the node's record of the refused start has $held lines with the ingress held and $open with it open, want some and none"
  e2e4_probes_stop
  echo "the member's start ended with logins_not_wiped, the sandbox is archived, and the node never opened its ingress"
  b8_no_use mate "$B8_ID" '403|409' "after the refused start"

  b8_call creator 200 unshare POST "/api/v1/sandboxes/$B8_ID/unshare"
  b8_resume creator "$B8_ID"
  b8_up creator "$B8_ID"
  # The refused start scrubbed, as every agent can: that takes the credential file.
  b8_found creator "$B8_ID" "private again, started by the creator" git-section git-header remote-url remote-push npm netrc
  b8_ai_is creator "$B8_ID" gone "private again, started by the creator"
  b8_private_to mate "$B8_ID" "private again, started by the creator"
  b8_drop "$B8_ID"
  e2e_pass
}

# ---------------------------------------------------------------------------
# The end.
# ---------------------------------------------------------------------------
stage_b8_cleanup() {
  e2e_stage "b8-cleanup"
  B8_DEADLINE=$((SECONDS + 840))
  b8_sweep || e2e_fail "sandboxes of the organization are left: $(b8_left)"
  echo "no sandbox of the organization is left, and none holds a reservation"
  e2e_pass
}

# Sourced with E2E_P7_B8_LIB=1 (e2e-p7-a4.sh), it is a library: nothing runs.
if [ "${E2E_P7_B8_LIB:-}" = 1 ]; then return 0 2>/dev/null || exit 0; fi
e2e3_main
exit "$e2e3_failures"
