#!/usr/bin/env bash
# Phase 7, the SSH ingress of a suspended account, end to end on a real node and
# guest: a suspension closes SSH into the sandboxes of the suspended wallet, which
# ends the sessions that are open, and the lift opens it again.
#
# Run it from the repository root, only on a THROWAWAY KVM host, like e2e-p4.sh. It
# sources e2e-p7-b8.sh as a library (E2E_P7_B8_LIB=1), and through it e2e-p4.sh and
# the rest, for their set-up, b8-prepare, helpers, teardown and secret scan:
#
#   BBRAFT_TEST_DATABASE_URL=postgres://... bash deploy/dev/e2e-p7-a4.sh
#
# Needs what e2e-p7-b8.sh needs, and a node that reports the feature "ssh_ingress".
# E2E_ONLY takes a comma separated list of stage names: a4-suspend-ssh, and any b8
# stage (b8-wipe, b8-removed-running, ...), so one run shares one set-up and one
# b8-prepare; a4-cleanup, b8-cleanup and secret-scan always run. Without it, only
# the a4 stages run.
#
# Two people take part, as in b8: the creator is the run's main account, an install
# admin here, and owns the organization; the member has an account of their own.
#
# Stages, each ending in one PASS or FAIL line:
#
#   set-up (a failure stops the run):
#     preflight build image helpers+baseline services p4-tokens node p4-prepare
#     b8-prepare        the member, the organization, two SSH keys (see e2e-p7-b8.sh)
#     a4-prepare        the node reports ssh_ingress; the api role restarted with the
#                       creator as install admin (-auth.admin-accounts); the control
#                       sandbox: the creator's own, which they log in to
#   features (a failure is counted and the run goes on):
#     a4-suspend-ssh    1. The organization's wallet. The member makes a shared
#                       sandbox of the organization; both people log in and the member
#                       keeps an idle session open. The organization is suspended: the
#                       session ends, new logins with either key are refused. The node
#                       is killed and started again: still refused, from the first
#                       try. The VM's QEMU is killed: the sandbox is archived. Lifted,
#                       started again by the member: their first login works.
#                       2. A creator-only suspension. The member, who made that
#                       sandbox, is suspended, not the organization: their key leaves
#                       the guest and they are denied, the creator still logs in and
#                       the ingress never closes. Lifted; the sandbox is deleted.
#                       3. A person's wallet. The member's own sandbox, with an idle
#                       session. The member is suspended: the session ends, a login is
#                       refused. Lifted: they log in again.
#     a4-cleanup        both suspensions lifted, even after a failure, then the
#                       sandboxes of a4 deleted (some are the member's, whom the
#                       teardown of the library does not know)
#     b8-cleanup, secret-scan
#
# The API refuses every start of a suspended account, an install admin's included,
# so no start WHILE suspended can be asked for here: that one (recover, unfence, a
# start elsewhere) is covered by the server tests against the fake node, not by this
# stage. Here the closed ingress outlives a restart of the node and an internal stop,
# and the lift opens it at the next start.
#
# What the client sees, asserted as such and never as just any failure:
#   - the idle session: nothing is typed into it after the suspension; its own
#     keepalive (every 5 s) meets the closed ingress, which resets it. It must end
#     within 30 s of the suspension's answer with exit 255 and "Connection reset by
#     peer" or "Broken pipe"; ending with "Timeout, server ... not responding" (the
#     keepalives ran out: no reset) fails the stage;
#   - a new login while closed: its SYN is reset, ssh exits 255 with "Connection
#     refused"; three tries in a row, each refused;
#   - the creator-only suspension: B8's refusal, exit 255 with "Permission denied".
# In the same step as each failure: the creator logs in to the control sandbox on
# the same node; the suspended sandbox's row is ready, its QEMU runs, the node
# forwards its SSH at the port the client dials, and the node's record says the
# ingress is closed. A dead port, a stopped VM or a wrong address can't pass.
# Every such step, and a failure in full, prints an evidence block of the sandbox:
# its row, the node's record, the recorded QEMU pid's status (Name, State, PPid,
# NSpid) and comm, its children, every process with its -name argument, and the
# node's log lines for the id; a failure adds the node's log since the stage began.
#
# No secret in the output: only names, counts and SHA-256. The sessions' output stays
# in their files; their stderr is printed redacted.
#
# Bounds, seconds. Every a4 stage has a deadline, and no step of it gets more time
# than is left, so a stage ends within its bound (and a few seconds):
#   set-up of the library 4080 (image 1800 of it), b8-prepare 600, a4-prepare 300
#   a4-suspend-ssh 2400, a4-cleanup 420, b8-cleanup 840, secret-scan 120
#   delete-all+leaks 420
#   total 9180 s (153 min)
# The combined round (E2E_ONLY=a4-suspend-ssh,b8-wipe,b8-removed-running): set-up
# 4080, b8-prepare 600, a4-prepare 300, a4-suspend-ssh 2400, a4-cleanup 420,
# b8-removed-running 720, b8-wipe 1560, b8-cleanup 840, secret-scan 120, delete-all
# 420: total 11460 s (191 min).

set -euo pipefail
set -E

a4_here=$(dirname -- "${BASH_SOURCE[0]}")
# b8 would read E2E_ONLY with its own stage names.
a4_only=${E2E_ONLY:-}
unset E2E_ONLY
# shellcheck source=deploy/dev/e2e-p7-b8.sh
E2E_P7_B8_LIB=1 source "$a4_here/e2e-p7-b8.sh"

# ---------------------------------------------------------------------------
# Constants and state.
# ---------------------------------------------------------------------------
A4_SESSION_MAX=1170 # seconds an idle session may live at most; it also names it
A4_CHAFF=()         # ssh's option that turns keystroke chaff off, when it has one
A4_CONTROL=""       # the creator's own sandbox, the control of every failure
A4_NEW=""           # the sandbox a4_new made
A4_ORG=""           # the organization's sandbox of a4-suspend-ssh
A4_FD=""            # the writing end of the idle session's input
A4_SESSION_PID=""   # and its process
# Succeeds when something listens on TCP port 22 in the guest (tcp6 may be absent).
# shellcheck disable=SC2016 # expanded in the guest
A4_LISTENS='cat /proc/net/tcp /proc/net/tcp6 2>/dev/null | awk '\''$4 == "0A" && $2 ~ /:0016$/ { f = 1 } END { exit !f }'\'

# a4_pick LIST prints the stage functions of a comma or space separated list of stage
# names: a4-suspend-ssh, a4-cleanup, then the b8 ones in b8's order. An unknown name
# is an error: a run that tests nothing must not pass.
a4_pick() {
  local name a4="" b8=""
  for name in ${1//,/ }; do
    case $name in
      a4-suspend-ssh | suspend-ssh) a4=stage_a4_suspend_ssh ;;
      a4-cleanup) ;;
      *) b8="$b8${b8:+,}$name" ;;
    esac
  done
  [ -n "$a4$b8" ] || { echo "E2E_ONLY names no stage" >&2; return 1; }
  [ -z "$a4" ] || printf '%s\n' "$a4"
  printf '%s\n' stage_a4_cleanup
  if [ -n "$b8" ]; then
    b8_pick "$b8" || return 1
  else
    printf '%s\n' stage_b8_cleanup stage_p4_secret_scan
  fi
}

E2E3_SETUP_STAGES=("${E2E4_SETUP_STAGES[@]}" stage_b8_prepare stage_a4_prepare)
E2E3_STAGES=(stage_a4_suspend_ssh stage_a4_cleanup stage_b8_cleanup stage_p4_secret_scan)
if [ -n "$a4_only" ]; then
  a4_picked=$(a4_pick "$a4_only") || exit 2
  mapfile -t E2E3_STAGES <<<"$a4_picked"
fi

# ---------------------------------------------------------------------------
# Accounts and sandboxes.
# ---------------------------------------------------------------------------
# a4_suspend org|mate on|off suspends or lifts the organization or the member, as
# the install admin.
a4_suspend() {
  local ref action=suspend want=true
  case $1 in
    org) ref=$b8_org ;;
    mate) ref=$b8_mate_id ;;
    *) e2e_fail "a4_suspend: no account '$1'" ;;
  esac
  [ "$2" = on ] || action=unsuspend want=false
  b8_call creator 200 "a4-$action" POST "/api/bbraft/admin/accounts/$ref/$action" "$work/secrets/b8-empty.json"
  [ "$(b8_answer "a4-$action" '.account.suspended')" = "$want" ] ||
    e2e_fail "the $action of the $1 answered suspended=$(b8_answer "a4-$action" '.account.suspended')"
  echo "the $1 is $([ "$2" = on ] && echo suspended || echo "no longer suspended")"
}

# a4_new WHO NAME [org] makes a small sandbox, personal or a shared one of the
# organization, waits until it runs their commands, leaves its id in A4_NEW and
# notes it for a4-cleanup.
a4_new() {
  local f
  # shellcheck disable=SC2016 # jq variables
  if [ "${3:-}" = org ]; then
    f=$(b8_json "a4-$2" --arg org "$b8_org" --arg name "a4-$2" \
      '{type: "small", ttlSeconds: 7200, org: $org, name: $name, visibility: "shared"}')
  else
    f=$(b8_json "a4-$2" --arg name "a4-$2" '{type: "small", ttlSeconds: 7200, name: $name}')
  fi
  b8_call "$1" 202 a4-new POST /api/v1/sandboxes "$f"
  A4_NEW=$(b8_answer a4-new '.id // .sandbox.id // empty')
  [[ $A4_NEW == bx_* ]] || e2e_fail "the create of a4-$2 answered no bx_ id"
  printf '%s %s\n' "$1" "$A4_NEW" >>"$work/a4-ids"
  b8_up "$1" "$A4_NEW"
  echo "$A4_NEW: a4-$2, ${3:+a shared sandbox of the organization }made by the $1"
}

a4_delete() { # WHO ID: asks for it (a condition: it never ends the stage)
  local key
  key=$(b8_key "$1") || return 1
  BBRAFT_API_KEY=$key timeout "$(b8_secs 60)" "$B" delete "$2" --yes --json >"$work/logs/a4-delete.out" 2>&1 </dev/null
}
a4_drop() { # WHO ID
  a4_delete "$1" "$2" || e2e_fail "delete $2 as the $1: $(tail -n 3 "$work/logs/a4-delete.out" | e2e_redact)"
  b8_within 120 e2e4_deletion_released "$2" || e2e_fail "the deletion of $2 is $(e2e4_deletion_state "$2") at the end of its limit"
  echo "$2 deleted by the $1"
}

# a4_left prints the ids, "," apart, of the sandboxes of a4 that are not deleted or
# still hold a reservation.
a4_left() {
  local ids
  ids=$(awk '{ print $2 }' "$work/a4-ids" 2>/dev/null | paste -sd, -)
  [ -n "$ids" ] || return 0
  e2e2_sql "SELECT coalesce(string_agg(id, ',' ORDER BY id), '') FROM public.sandboxes
    WHERE id = ANY(string_to_array(:'ids', ','))
      AND (deleted_at IS NULL OR reserved_vcpus > 0 OR reserved_memory_mib > 0 OR reserved_disk_gib > 0)" -v ids="$ids"
}
a4_none_left() { local ids; ids=$(a4_left) && [ -z "$ids" ]; }

# ---------------------------------------------------------------------------
# The node's records. vm.json holds variables: only single fields are read out.
# ---------------------------------------------------------------------------
a4_vm_get() { # ID JQ_FILTER (a scalar)
  e2e_priv jq -r "$2" "$_e2e_node_data_dir/vms/$1/vm.json" 2>/dev/null
}
# a4_vm_closed ID prints true or false, whether the node's record says the SSH
# ingress is closed, or absent when there is no record.
a4_vm_closed() {
  if ! e2e_priv test -e "$_e2e_node_data_dir/vms/$1/vm.json"; then
    echo absent
    return 0
  fi
  a4_vm_get "$1" 'if .sshIngressClosed == true then "true" else "false" end'
}
a4_closed_is() { # ID WANT WHERE
  local got
  got=$(a4_vm_closed "$1")
  [ "$got" = "$2" ] || e2e_fail "$3: the node's record of $1 says the SSH ingress closed=$got, want $2"
  echo "$3: the node's record of $1 says the SSH ingress closed=$got"
}
a4_net_port() { # ID: the port at which the node forwards the sandbox's SSH
  e2e_priv jq -r '.sshPort // 0' "$_e2e_node_data_dir/net/$1.json" 2>/dev/null
}

# The command line of a process is read one element at a time and never printed:
# only its first element's name and the argument of -name.
a4_argv() { # PID: one element a line
  e2e_priv cat "/proc/$1/cmdline" 2>/dev/null | tr '\0' '\n'
}
a4_name_arg() { # PID: the argument after -name
  local -a argv
  local i
  mapfile -t argv < <(a4_argv "$1")
  for ((i = 0; i + 1 < ${#argv[@]}; i++)); do
    if [ "${argv[i]}" = -name ]; then
      printf '%s\n' "${argv[i + 1]}"
      return 0
    fi
  done
  return 1
}
a4_argv0() { # PID: the name of the program, without its directory
  local first
  first=$(a4_argv "$1" | awk 'NR == 1')
  printf '%s\n' "${first##*/}"
}

# a4_qemu_is ID PID: PID is a live QEMU of the sandbox: its program is a QEMU and
# its -name argument is the one the node gives it (qemu/args.go, jailer/argv.go).
# Not comm: the jailer's helper execs QEMU itself in its pid namespace, so the
# recorded pid is QEMU's, and QEMU's -name process=ID names its thread after the
# sandbox: comm is the id, not qemu-system-*.
a4_qemu_is() {
  [[ $2 =~ ^[1-9][0-9]*$ ]] || return 1
  case $(a4_argv0 "$2") in qemu-system-*) ;; *) return 1 ;; esac
  [ "$(a4_name_arg "$2")" = "guest=$1,process=$1" ]
}
a4_qemu_gone() { ! a4_qemu_is "$2" "$1"; } # PID ID
a4_qemu_said() { # PID: what a failed check saw, names only
  printf 'program=%s comm=%s -name=%s' "$(a4_argv0 "$1" | e2e_redact)" \
    "$(e2e_priv cat "/proc/$1/comm" 2>/dev/null | e2e_redact)" "$(a4_name_arg "$1" | e2e_redact)"
}

# ---------------------------------------------------------------------------
# Evidence: the sandbox's VM as the server, the node and the host see it. Names,
# pids and states only, never a command line or an environment.
# ---------------------------------------------------------------------------
A4_T0=0       # the start of the stage, in epoch seconds, for the node's log
A4_CUR=""     # the sandbox the step is about
a4_proc() { # PID: one line of /proc/PID/status fields and comm
  local s
  s=$(e2e_priv cat "/proc/$1/status" 2>/dev/null) || { echo "pid=$1 gone"; return 0; }
  awk -v p="$1" -v c="$(e2e_priv cat "/proc/$1/comm" 2>/dev/null)" '
    $1 == "Name:" { n = $2 } $1 == "State:" { st = $2 } $1 == "PPid:" { pp = $2 }
    $1 == "NSpid:" { ns = $2; for (i = 3; i <= NF; i++) ns = ns "," $i }
    END { printf "pid=%s Name=%s State=%s PPid=%s NSpid=%s comm=%s\n", p, n, st, pp, ns, c }' <<<"$s" | e2e_redact
}
a4_vm_line() { # ID: the line vmwatch would write now
  local f=$work/logs/a4-vm.line
  e2e_priv rm -f "$f"
  e2e_priv timeout 10 python3 -I -B "$E2E4_TOOL" vmwatch --max 0.1 --stop "$work/a4-no-stop" \
    --out "$f" --data "$_e2e_node_data_dir" --id "$1" 2>/dev/null || true
  e2e_priv cat "$f" 2>/dev/null | tail -n 1
}
a4_node_log() { # [PATTERN]: the node's log since the stage began, redacted
  e2e_priv journalctl -u "$_e2e_node_service" -o cat --no-pager --since "@$A4_T0" 2>/dev/null |
    { if [ -n "${1:-}" ]; then grep -F -- "$1" || true; else cat; fi; } | e2e_redact | cut -c1-300
}
# a4_evidence ID WHERE [full]: one block; full adds every node log line of ID and the
# node log's tail since the stage began.
a4_evidence() {
  local id=$1 pid p n=5
  [ "${3:-}" != full ] || n=40
  echo "--- evidence $2: $id"
  echo "  row: state=$(e4_state_of "$id" 2>/dev/null) node=$(e2e2_node_of "$id" 2>/dev/null)"
  echo "  node record (ms qemu-pid ready-since fenced ingress ssh-port guest-ip): $(a4_vm_line "$id")"
  echo "  vm.json: closed=$(a4_vm_closed "$id") qemu.state=$(a4_vm_get "$id" '.qemu.state // "-"')"
  pid=$(a4_vm_get "$id" '.qemu.pid // 0') || pid=0
  if [[ $pid =~ ^[1-9][0-9]*$ ]]; then
    echo "  vm.json pid: $(a4_proc "$pid") $(a4_qemu_said "$pid")"
    for p in $(e2e_priv pgrep -P "$pid" 2>/dev/null); do echo "    child: $(a4_proc "$p")"; done
  else
    echo "  vm.json pid: none"
  fi
  for p in $(e2e_priv pgrep -f -- "-name guest=$id,process=$id" 2>/dev/null); do
    case $(e2e_priv cat "/proc/$p/comm" 2>/dev/null) in sudo | pgrep) continue ;; esac
    echo "  -name $id: $(a4_proc "$p")"
  done
  echo "  node log lines with $id (last $n):"
  a4_node_log "$id" | tail -n "$n" | sed 's/^/    /' || true
  if [ "${3:-}" = full ]; then
    echo "  node log since the stage began (last 60):"
    a4_node_log | tail -n 60 | sed 's/^/    /' || true
  fi
}
# a4_stage_end RC: on a failure, the full evidence of the step's sandbox and of the
# control; then the probes and the sessions end.
a4_stage_end() {
  if [ "$1" != 0 ]; then
    [ -z "$A4_CUR" ] || a4_evidence "$A4_CUR" "at the failure" full || true
    [ -z "$A4_CONTROL" ] || a4_evidence "$A4_CONTROL" "of the control at the failure" || true
  fi
  e2e4_probes_stop || true
  a4_sessions_kill
}

# a4_qemu_kill ID kills the sandbox's QEMU, after checking that the pid the node
# recorded is a QEMU whose -name argument names that sandbox.
a4_qemu_kill() {
  local pid
  pid=$(a4_vm_get "$1" '.qemu.pid // 0')
  a4_qemu_is "$1" "$pid" || e2e_fail "pid $pid of the node's record is not a QEMU of $1 ($(a4_qemu_said "$pid")): nothing is killed"
  e2e_priv kill -KILL "$pid" || e2e_fail "kill -9 of the QEMU of $1"
  b8_within 20 a4_qemu_gone "$pid" "$1" || e2e_fail "the QEMU $pid of $1 survived kill -9"
  echo "the QEMU of $1 (pid $pid, its command line names the sandbox) killed with SIGKILL"
}

# ---------------------------------------------------------------------------
# SSH.
# ---------------------------------------------------------------------------
a4_listens() { # WHO ID: sshd listens in the guest (a condition)
  local key
  key=$(b8_key "$1") || return 1
  BBRAFT_API_KEY=$key timeout 20 "$B" exec "$2" --timeout 10 -- bash -c "$A4_LISTENS" </dev/null
}

# a4_refused WHO ID WHERE: three logins in a row, the first included, are refused:
# exit 255 with Connection refused, the answer of the closed ingress to a SYN.
a4_refused() {
  local n rc
  for n in 1 2 3; do
    rc=0
    b8_ssh "$1" "$2" true >/dev/null 2>"$work/logs/b8-ssh.err" || rc=$?
    [ "$rc" = 255 ] && grep -q 'Connection refused' "$work/logs/b8-ssh.err" ||
      e2e_fail "$3: try $n of the $1's login to $2 ended with exit $rc, want 255 with Connection refused: $(b8_ssh_said)"
  done
  echo "$3: the $1's login to $2 is refused 3 times in a row, the first included (exit 255, Connection refused)"
}

# a4_path_alive ID WHERE: the failure of this step is not a dead path. The creator
# logs in to the control sandbox on the same node; ID's row is ready, the node's
# QEMU of it runs, the node forwards its SSH at the port the client dials, and the
# node's record says its ingress is closed.
a4_path_alive() {
  local id=$1 where=$2 pid port to_port
  a4_evidence "$id" "$where"
  e2e2_ready_on "$id" "" || e2e_fail "$where: $id is '$(e4_state_of "$id")', not ready"
  [ "$(e2e2_node_of "$id")" = "$(e2e2_node_of "$A4_CONTROL")" ] || e2e_fail "$where: $id and the control sandbox are not on the same node"
  pid=$(a4_vm_get "$id" '.qemu.pid // 0')
  a4_qemu_is "$id" "$pid" || e2e_fail "$where: the node's QEMU of $id (pid $pid) does not run ($(a4_qemu_said "$pid"))"
  port=$(a4_net_port "$id")
  read -r _ to_port _ <"$work/secrets/b8-$id.to"
  [ "$port" = "$to_port" ] || e2e_fail "$where: the node forwards the SSH of $id at port $port, the client dials $to_port"
  a4_closed_is "$id" true "$where" >/dev/null
  b8_login creator "$A4_CONTROL" "$where, the control sandbox on the same node"
  echo "$where: $id is ready, its QEMU $pid runs, its SSH is forwarded at the port the client dials, the node's record says closed"
}

# a4_keys ID prints whose keys the guest's own file has, as b8_keys_are reads them.
a4_keys() {
  local raw who got=""
  # shellcheck disable=SC2016 # expanded in the guest
  raw=$(b8_in creator "$1" 'set -o pipefail; f=/home/user/.ssh/authorized_keys
    if [ ! -e "$f" ] && [ ! -L "$f" ]; then echo absent; elif [ -s "$f" ]; then ssh-keygen -lf "$f" | cut -d" " -f2; fi')
  [ "$raw" != absent ] || got=absent
  for who in creator mate; do
    if grep -qxF -- "$(cat "$work/secrets/b8-ssh-$who.fpr")" <<<"$raw"; then got="$got${got:+ }$who"; fi
  done
  printf '%s\n' "${got:-empty}"
}
a4_keys_within() { # ID WANT SECONDS WHERE
  local got end
  end=$((SECONDS + $(b8_secs "$3")))
  while :; do
    got=$(a4_keys "$1")
    [ "$got" != "$2" ] || break
    [ "$SECONDS" -lt "$end" ] || e2e_fail "$4: the guest's authorized_keys has the keys of: $got; want: $2, within ${3}s"
    sleep 2
  done
  echo "$4: the guest's authorized_keys: $got"
}

# ---------------------------------------------------------------------------
# The member's idle session.
# ---------------------------------------------------------------------------
a4_said() { tail -n 2 "$1" 2>/dev/null | tr '\n' ' ' | tr -cd '[:print:]' | e2e_redact | cut -c1-300; }
a4_quiet() { # FILE: no output for 2 s
  local a b
  a=$(stat -c %s "$1") && sleep 2 && b=$(stat -c %s "$1") && [ "$a" = "$b" ]
}
a4_session_live() { # NAME
  [ ! -e "$work/logs/a4-sess-$1.rc" ] && kill -0 "$A4_SESSION_PID" 2>/dev/null
}

# a4_session_open NAME ID opens the member's interactive session to the sandbox, in
# the background: ssh -tt with its input a FIFO this shell holds open, keepalives
# every 5 s and keystroke chaff off. It is alive when a marker it is sent comes back,
# and idle when nothing more comes for 2 s.
a4_session_open() {
  local d=$work/logs/a4-sess-$1 host port user
  read -r host port user <"$work/secrets/b8-$2.to"
  rm -f "$d.in" "$d.out" "$d.err" "$d.rc"
  mkfifo -m 600 "$d.in" || e2e_fail "make the input of the session"
  exec {A4_FD}<>"$d.in"
  (
    rc=0
    e2e_client timeout -k 5 "$A4_SESSION_MAX" ssh -tt -F /dev/null -i "$work/secrets/b8-ssh-mate" \
      -o IdentitiesOnly=yes -o BatchMode=yes -o StrictHostKeyChecking=yes -o "UserKnownHostsFile=$work/secrets/b8-$2.known" \
      -o ConnectTimeout=10 -o ServerAliveInterval=5 -o ServerAliveCountMax=3 "${A4_CHAFF[@]}" \
      -p "$port" "$user@$host" <"$d.in" >"$d.out" 2>"$d.err" || rc=$?
    printf '%s\n' "$rc" >"$d.rc"
  ) 7>&- &
  A4_SESSION_PID=$!
  # shellcheck disable=SC2016 # expanded in the guest: only the answer has 42
  printf 'echo a4-alive-$((6*7))\n' >&"$A4_FD"
  b8_within 60 grep -q a4-alive-42 "$d.out" ||
    e2e_fail "the member's session to $2 did not answer its marker within 60s: $(a4_said "$d.err")"
  b8_within 30 a4_quiet "$d.out" || e2e_fail "the member's session to $2 is not quiet within 30s"
  a4_session_live "$1" || e2e_fail "the member's session to $2 ended before the suspension: $(a4_said "$d.err")"
  local chaff="not in this client"
  [ "${#A4_CHAFF[@]}" = 0 ] || chaff=off
  echo "the member's idle session to $2 is open: its marker came back, then 2s without output; keystroke chaff $chaff"
}

a4_session_close() { # closes the input this shell holds
  if [ -n "$A4_FD" ]; then
    exec {A4_FD}>&- || true
    A4_FD=""
  fi
  # Never an unbounded wait: a session that does not end is left to its time limit.
  if [ -n "$A4_SESSION_PID" ] && e2e2_poll 10 a4_pid_gone "$A4_SESSION_PID"; then
    wait "$A4_SESSION_PID" 2>/dev/null || true
  fi
  A4_SESSION_PID=""
}
a4_pid_gone() { ! kill -0 "$1" 2>/dev/null; }
# a4_sessions_kill ends every session of a4 that is left, by the time limit that
# names them: timeout passes the TERM on to its ssh. It never ends the stage.
a4_sessions_kill() {
  e2e_priv pkill -TERM -f "^timeout -k 5 $A4_SESSION_MAX ssh " 2>/dev/null || true
  a4_session_close
}

# a4_session_ended NAME WHERE: the idle session ends within 30 s of this call, by a
# reset; the keepalive timeout of a dead path does not count.
a4_session_ended() {
  local d=$work/logs/a4-sess-$1 rc said t0=$SECONDS
  b8_within 30 test -s "$d.rc" || e2e_fail "$2: the member's idle session is still open 30s after the suspension answered"
  rc=$(cat "$d.rc")
  if grep -qE 'Timeout, server .* not responding' "$d.err"; then
    e2e_fail "$2: the idle session ended by its keepalive timeout, not by a reset: a dead path, not a closed ingress"
  fi
  said=$(grep -oE 'Connection reset by peer|Broken pipe' "$d.err" | head -n 1 || true)
  [ "$rc" = 255 ] && [ -n "$said" ] ||
    e2e_fail "$2: the idle session ended with exit $rc ($(a4_said "$d.err")), want 255 with Connection reset by peer or Broken pipe"
  a4_session_close
  echo "$2: the member's idle session ended $((SECONDS - t0))s after the suspension answered: exit 255, $said"
}

# ---------------------------------------------------------------------------
# Set-up.
# ---------------------------------------------------------------------------
stage_a4_prepare() {
  b8_stage "a4-prepare" 300
  local name
  case ,$(e2e3_node_features), in
    *,ssh_ingress,*) ;;
    *) e2e_fail "the node does not report ssh_ingress (it reports: $(e2e3_node_features)): this build can't close a sandbox's SSH ingress" ;;
  esac
  name=$(e2e2_sql "SELECT name FROM public.accounts WHERE id=:'id'::uuid" -v id="$owner_uuid")
  [ -n "$name" ] || e2e_fail "the run's account has no name"
  # The admin routes are an install admin's; every later start of a role keeps it.
  export BBRAFT_AUTH_ADMIN_ACCOUNTS=$name
  e2e4_role_kill9 api
  e2e3_role_start api
  server_pid=${e2e3_role_pid[api]}
  b8_within 60 e2e3_roles_up || e2e_fail "the api role did not come back within 60s"
  b8_call creator 200 a4-admin GET /api/bbraft/admin/accounts
  echo "api restarted with the creator as install admin: the admin's list of accounts answers"

  if ssh -G -F /dev/null -o ObscureKeystrokeTiming=no a4.invalid >/dev/null 2>&1; then
    A4_CHAFF=(-o ObscureKeystrokeTiming=no)
    echo "this ssh client sends keystroke chaff: the idle sessions turn it off"
  else
    echo "this ssh client has no ObscureKeystrokeTiming: it sends no keystroke chaff"
  fi

  : >"$work/a4-ids"
  a4_new creator control
  A4_CONTROL=$A4_NEW
  b8_ssh_add creator "$A4_CONTROL"
  b8_login creator "$A4_CONTROL" "the control sandbox"
  e2e_pass
}

# ---------------------------------------------------------------------------
# a4-suspend-ssh.
# ---------------------------------------------------------------------------
# a4_org_wallet: the organization is suspended. Leaves the sandbox in A4_ORG.
a4_org_wallet() {
  local id pid t0 closed
  b8_join
  a4_new mate org org
  id=$A4_NEW
  A4_CUR=$id
  A4_ORG=$id
  b8_ssh_add mate "$id"
  b8_ssh_add creator "$id"
  b8_login mate "$id" "the organization's sandbox"
  b8_login creator "$id" "the organization's sandbox"
  a4_closed_is "$id" false "the organization's sandbox"
  a4_session_open org "$id"

  a4_suspend org on
  a4_session_ended org "the organization suspended"
  a4_refused mate "$id" "the organization suspended"
  a4_refused creator "$id" "the organization suspended"
  a4_path_alive "$id" "the organization suspended"

  pid=$(a4_vm_get "$id" '.qemu.pid // 0')
  e2e4_node_kill9
  a4_refused mate "$id" "the organization suspended, the node killed"
  e2e4_node_start
  # The node serves again: a command of the control sandbox runs through it.
  b8_within 120 b8_runs creator "$A4_CONTROL" || e2e_fail "the node started again but runs no command of the control sandbox within 120s"
  a4_refused mate "$id" "the organization suspended, the node started again"
  a4_refused creator "$id" "the organization suspended, the node started again"
  [ "$(a4_vm_get "$id" '.qemu.pid // 0')" = "$pid" ] || e2e_fail "the node started again with another QEMU for $id: it was meant to adopt it"
  a4_path_alive "$id" "the organization suspended, the node started again"

  a4_qemu_kill "$id"
  b8_within 240 e2e2_state_is "$id" archived || e2e_fail "$id is '$(e4_state_of "$id")', not archived within 240s of its QEMU's death ($(e4_evidence "$id"))"
  a4_evidence "$id" "archived while suspended"
  closed=$(a4_vm_closed "$id")
  case $closed in
    true) echo "archived while suspended: the node's record of the stopped $id still says closed" ;;
    absent) echo "archived while suspended: the node keeps no record of the stopped $id" ;;
    *) e2e_fail "archived while suspended: the node's record of $id says closed=$closed, want true" ;;
  esac

  a4_suspend org off
  echo "lifted while archived: the node's record of $id says closed=$(a4_vm_closed "$id") (nothing opens it before a start)"
  e2e4_probes_new
  e2e4_vm_watch "$id"
  t0=$(e2e4_ms)
  b8_resume mate "$id"
  e2e4_vm_until "$(b8_secs 240)" "the ingress of $id opens" "ready >= $t0 && pid > 0 && port > 0 && held == \"open\""
  e2e4_probes_stop
  b8_up mate "$id"
  b8_within 60 a4_listens mate "$id" || e2e_fail "started again: sshd does not listen in $id within 60s"
  # The start may have moved the address; adding the key again tells the new one.
  b8_ssh_add mate "$id"
  b8_logs_in mate "$id" || e2e_fail "lifted and started again: the member's first login, with sshd listening, failed: $(b8_ssh_said)"
  echo "lifted and started again by the member: their first login works"
  a4_evidence "$id" "lifted and started again"
  a4_closed_is "$id" false "lifted and started again"
  b8_ssh_add creator "$id"
  b8_login creator "$id" "lifted and started again"
}

# a4_creator_only ID: the member, who made ID, is suspended; the organization is not.
a4_creator_only() {
  local id=$1
  a4_suspend mate on
  a4_keys_within "$id" creator 60 "the member suspended, not the organization"
  b8_denied mate "$id" 60 "the member suspended, not the organization"
  b8_login creator "$id" "the member suspended, not the organization"
  a4_evidence "$id" "the member suspended, not the organization"
  a4_closed_is "$id" false "the member suspended, not the organization"
  a4_suspend mate off
  a4_drop mate "$id"
}

# a4_person_wallet: the member's own sandbox; the member is suspended.
a4_person_wallet() {
  local id
  a4_new mate own
  id=$A4_NEW
  A4_CUR=$id
  b8_ssh_add mate "$id"
  b8_login mate "$id" "the member's own sandbox"
  a4_closed_is "$id" false "the member's own sandbox"
  a4_session_open own "$id"

  a4_suspend mate on
  a4_session_ended own "the member suspended, their own sandbox"
  a4_refused mate "$id" "the member suspended, their own sandbox"
  a4_path_alive "$id" "the member suspended, their own sandbox"

  a4_suspend mate off
  b8_within 60 b8_logs_in mate "$id" || e2e_fail "lifted: the member can't log in to their own sandbox within 60s: $(b8_ssh_said)"
  echo "lifted: the member logs in to their own sandbox"
  a4_closed_is "$id" false "lifted"
}

stage_a4_suspend_ssh() {
  b8_stage "a4-suspend-ssh" 2400
  A4_T0=$(date +%s)
  trap 'a4_stage_end "$?"' EXIT
  [ -n "$A4_CONTROL" ] || e2e_fail "a4-prepare made no control sandbox"
  A4_ORG=""
  a4_org_wallet
  a4_creator_only "$A4_ORG"
  a4_person_wallet
  e2e_pass
}

# ---------------------------------------------------------------------------
# The end.
# ---------------------------------------------------------------------------
stage_a4_cleanup() {
  e2e_stage "a4-cleanup"
  B8_DEADLINE=$((SECONDS + 420))
  local who id code
  a4_sessions_kill
  # Lifted first: a suspended member can't delete what they made.
  for who in org mate; do
    case $who in org) id=$b8_org ;; *) id=$b8_mate_id ;; esac
    [ -n "$id" ] || continue
    code=$(b8_api creator "a4-lift" POST "/api/bbraft/admin/accounts/$id/unsuspend" "$work/secrets/b8-empty.json") || code=000
    [ "$code" = 200 ] || echo "the lift of the $who answered HTTP $code"
  done
  [ -e "$work/a4-ids" ] || : >"$work/a4-ids"
  # On fd 3: what the loop runs must not read the list as its input.
  while read -r -u 3 who id; do
    [ -n "${id:-}" ] || continue
    case ,$(a4_left), in *",$id,"*) ;; *) continue ;; esac
    a4_delete "$who" "$id" || echo "delete $id as the $who: $(tail -n 1 "$work/logs/a4-delete.out" | e2e_redact | cut -c1-200)"
  done 3<"$work/a4-ids"
  b8_within 300 a4_none_left || e2e_fail "sandboxes of a4 are left: $(a4_left)"
  echo "both suspensions lifted; no sandbox of a4 is left, and none holds a reservation"
  e2e_pass
}

e2e3_main
exit "$e2e3_failures"
