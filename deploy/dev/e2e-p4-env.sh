# shellcheck shell=bash
# shellcheck disable=SC2034,SC2154 # names shared with e2e-p1.sh to e2e-p4.sh, which source this file
# The stages of e2e-p4.sh about environments, monitoring and the process ids of
# copied disks. e2e-p4.sh sources this file; it runs nothing by itself.
#
#   env-start         variables and secret files of an environment: in a command,
#                     in a login over SSH and in "ssh host cmd"; the files are
#                     links into a tmpfs, and the disk of the stopped VM holds none
#                     of it (a control text written to the disk is found there)
#   env-held          a copy, and then a resume, whose disk has the credential files
#                     of another environment: no way in before the scrub is recorded
#   env-noenv         a noEnv copy and a noEnv fork see nothing of the source's environment
#   env-share         a copy by another account's share code: the same, and its own
#                     default environment is there
#   env-root-environ  no process of root has a planted variable in its environment,
#                     scanned in a loop during commands, SSH and file transfers
#   env-old-node      a fenced VM boots on this node build, the lifecycle process
#                     dies, an older build refuses at its start and touches neither
#                     the QEMU nor the VM's files, then this build takes it over and
#                     the deletion ends with nothing left
#   env-restart       the environment after every kind of restart, one boot each
#   monitor           process list, last sample, 3000 processes, monitoring off
#   copy-process-ids  the first detached command of every kind of copy really runs
#
# What the stages of environments need beyond the others: a node that reports the
# environment and processes features, ssh-keygen, and for env-old-node
# E2E_OLD_NODE, the path of a bbraft-node built from a commit without the
# environment feature. The stage FAILS without it.
#
# How a hold is watched. Between the moment a held VM is up and the moment its
# environment is recorded only milliseconds pass, too few to prove anything. So the
# stage holds the sandbox's row lock: the server's next step for that sandbox, the
# one that begins the environment, waits for it. The lock is taken when QEMU
# starts, and released E2E4_HOLD_SECONDS after the node says the VM is ready. That
# is under the server's lock timeout of 10 s, which runs from there: during the
# boot nothing waits for the row. psql runs under timeout, its transaction has an
# idle limit, and it rolls back when its input ends, so a killed script leaves no
# lock. A window shorter than E2E4_MIN_WINDOW_MS fails the stage.
#
# Secrets are planted random values. They reach the API and the sandboxes in files,
# are masked in all output and are on the list of the secret scan. Values are
# compared by SHA-256.

E2E4_HOLD_SECONDS=6.5      # the row lock after READY; the server gives up after 10 s
E2E4_MIN_WINDOW_MS=3000    # a shorter window proved nothing
E2E4_MIN_REFUSED=5         # tries over SSH that met a running sshd and were refused
E2E4_MANY=3000             # processes of the monitor stage
E2E4_MANY_NAME=4000        # characters of their names
E2E4_SAVED=e2e-env-src     # the saved snapshot env-held, env-noenv and env-share copy
E2E4_TOOL=$e2e4_here/e2e-p4-tool.py
# tool.py runs with -B too: no __pycache__ beside it, whoever runs it (sudo drops the variable).
export PYTHONDONTWRITEBYTECODE=1
E2E4_KIT=/home/user/e2ekit
E2E4_GUEST_TOOL=$E2E4_KIT/tool.py
E2E4_WEB_PORT=8000
E2E4_WEB_MARKER=hosted-by-e2e-p4
E2E4_PORT_MARK=0x6262      # the role's bbraft_node_port_mark
E2E4_PROBES=""

E2E4_ENV_STAGES=(
  stage_p4_env_start stage_p4_env_held stage_p4_env_noenv stage_p4_env_share
  stage_p4_env_root_environ stage_p4_env_old_node stage_p4_env_restart
  stage_p4_monitor stage_p4_copy_process_ids
)

# ---------------------------------------------------------------------------
# Choosing stages.
# ---------------------------------------------------------------------------
# e2e4_pick LIST prints the stage functions of a comma or space separated list of
# stage names, in the order of E2E4_STAGES. The set-up stages, secret-scan and the
# teardown always run. An unknown name is an error: a run that tests nothing must
# not pass.
e2e4_pick() {
  local name fn wanted=" " s
  for name in ${1//,/ }; do
    case $name in
      validate-api-v1-live) fn=stage_validate_live ;;
      *) fn=${name#p4-} fn=stage_p4_${fn//-/_} ;;
    esac
    [[ " ${E2E4_STAGES[*]} " == *" $fn "* ]] || { echo "E2E_ONLY: there is no stage '$name'" >&2; return 1; }
    wanted="$wanted$fn "
  done
  [ "$wanted" != " " ] || { echo "E2E_ONLY names no stage" >&2; return 1; }
  for s in "${E2E4_STAGES[@]}"; do
    if [[ $wanted == *" $s "* ]] || [ "$s" = stage_p4_secret_scan ]; then printf '%s\n' "$s"; fi
  done
}

# ---------------------------------------------------------------------------
# The API, for either account.
# ---------------------------------------------------------------------------
e2e4_features() { # a|b
  e2e2_sql "SELECT array_to_string(features, ',') FROM public.nodes WHERE id=:'id'" -v id="$(e2e2_node_id "$1")"
}
e2e4_has_feature() { # a|b FEATURE
  case ,$(e2e4_features "$1"), in *",$2,"*) return 0 ;; *) return 1 ;; esac
}
# A node that reports nothing, or a database that does not answer, is no proof
# that the feature is absent.
e2e4_lacks_feature() {
  local all
  all=$(e2e4_features "$1") && [ -n "$all" ] || return 1
  case ,$all, in *",$2,"*) return 1 ;; *) return 0 ;; esac
}
e2e4_need_feature() { # a|b FEATURE
  e2e4_has_feature "$1" "$2" || e2e_fail "node $1 does not report $2 (it reports: $(e2e4_features "$1")): this build can't run the stage"
}

# e2e4_retry_after CODE WANT BODYFILE ELAPSED prints the seconds to wait and
# succeeds when the call answered 503 (and 503 is not what the stage wants) with
# error.details.retryAfterSeconds, as any client must wait, and the wait ends
# within E2E4_RETRY_LIMIT (60) seconds of the first try; else it fails, and
# the caller reports the 503.
e2e4_retry_after() {
  local s
  [ "$1" = 503 ] && [ "$2" != 503 ] || return 1
  s=$(jq -r '.error.details.retryAfterSeconds // empty' "$3" 2>/dev/null) || return 1
  [[ $s =~ ^[0-9]{1,3}$ ]] && [ "$s" -ge 1 ] && [ $(($4 + s)) -le "${E2E4_RETRY_LIMIT:-60}" ] || return 1
  printf '%s\n' "$s"
}

# e2e4_call KEY WANT NAME METHOD PATH [BODYFILE] fails unless the status is WANT.
# An answer of 503 with retryAfterSeconds is tried again after that time, for at
# most 60 s.
# The answer stays in $work/secrets/NAME.body.
e2e4_call() {
  local key=$1 want=$2 code t0=$SECONDS wait
  shift 2
  while :; do
    code=$(E2E4_KEY=$key e2e4_api "$@")
    wait=$(e2e4_retry_after "$code" "$want" "$work/secrets/$1.body" $((SECONDS - t0))) || break
    echo "$2 $3: HTTP 503, again in ${wait}s as the answer says" >&2
    sleep "$wait"
  done
  [ "$code" = "$want" ] ||
    e2e_fail "$2 $3: HTTP $code, want $want: $(head -c 300 "$work/secrets/$1.body" 2>/dev/null | e2e_redact)"
}

# e2e4_new KEY NAME BODYFILE creates a sandbox and prints its id as soon as it is
# accepted. The answer stays in $work/secrets/NAME.body.
e2e4_new() {
  local id
  e2e4_call "$1" 202 "$2" POST /sandboxes "$3"
  id=$(e2e4_new_id "$2" "$1") || e2e_fail "the create answered no bx_ id"
  printf '%s\n' "$id"
}
e2e4_new_id() { # NAME KEY: the id in an answer, noted for the sweep of its account
  local id
  id=$(jq -r '.id // .sandbox.id // empty' "$work/secrets/$1.body")
  [[ $id == bx_* ]] || return 1
  [ "$2" != "$quota_key" ] || printf '%s\n' "$id" >>"$work/quota.ids"
  printf '%s\n' "$id"
}

e2e4_up() { # KEY ID [NODE]: ready, and it runs commands
  e2e2_wait_ready "$2" "${3:-}" 300
  e2e2_poll 90 e2e4_answers "$1" "$2" || e2e_fail "$2 runs no commands within 90s of being ready"
}
e2e4_answers() { BBRAFT_API_KEY=$1 "$B" exec "$2" --timeout 10 -- true; }

# e2e4_in KEY ID CMD... prints the standard output of a command in the sandbox.
e2e4_in() {
  local key=$1 id=$2 rc=0 d=$work/secrets
  shift 2
  BBRAFT_API_KEY=$key "$B" exec "$id" --timeout 120 --json -- "$@" >"$d/in.json" 2>"$d/in.err" || rc=$?
  [ "$rc" = 0 ] ||
    e2e_fail "in $id (exit $rc): $(printf '%s ' "$@" | cut -c1-120): $(cat "$d/in.json" "$d/in.err" | tail -c 300 | e2e_redact)"
  jq -r '.stdout // empty' "$d/in.json"
}

# e2e4_in_ok is e2e4_in as a condition: its failure does not end the stage, which
# e2e2_poll needs.
e2e4_in_ok() { (e2e4_in "$@") 2>/dev/null; }

e2e4_remove() { # KEY ID
  if [ "$1" = "$quota_key" ]; then
    e2e3_quota_sweep || e2e_fail "delete the second account's sandboxes"
  else
    e2e2_delete "$2"
  fi
}

# e2e4_kit KEY ID puts the tool and two units into the sandbox: a web server, and
# one that writes a line per boot. Both are enabled, so a copy and a later boot
# have them too.
e2e4_kit() {
  local d=$work/kit
  if [ ! -d "$d" ]; then
    mkdir -p "$d/web"
    cp "$E2E4_TOOL" "$d/tool.py"
    echo "$E2E4_WEB_MARKER" >"$d/web/index.html"
    cat >"$d/e2e-web.service" <<EOF
[Service]
User=user
ExecStart=/usr/bin/python3 -m http.server $E2E4_WEB_PORT --directory $E2E4_KIT/web
[Install]
WantedBy=multi-user.target
EOF
    cat >"$d/e2e-boots.service" <<'EOF'
[Service]
Type=oneshot
RemainAfterExit=yes
User=user
ExecStart=/bin/sh -c 'cat /proc/sys/kernel/random/boot_id >>/home/user/e2e-boots.log && sync'
[Install]
WantedBy=multi-user.target
EOF
  fi
  BBRAFT_API_KEY=$1 e2e_ok "$B" push "$2" "$d" --to "$E2E4_KIT"
  e2e4_in "$1" "$2" bash -c "sudo cp $E2E4_KIT/e2e-web.service $E2E4_KIT/e2e-boots.service /etc/systemd/system/ &&
    sudo systemctl daemon-reload && sudo systemctl enable --now e2e-web.service e2e-boots.service" >/dev/null
}

# e2e4_boots KEY ID prints how many boots wrote their line; each line is another boot id.
e2e4_boots() {
  local out
  # A boot writes its line a moment after the sandbox answers.
  e2e2_poll 60 e2e4_in_ok "$1" "$2" systemctl is-active --quiet e2e-boots.service || e2e_fail "the boot of $2 did not write its line within 60s"
  out=$(e2e4_in "$1" "$2" bash -c 'wc -l </home/user/e2e-boots.log; sort -u /home/user/e2e-boots.log | wc -l')
  # shellcheck disable=SC2086 # two numbers
  set -- $out
  [ "$1" = "$2" ] || e2e_fail "$1 lines of boots but $2 boot ids"
  printf '%s\n' "$1"
}

# ---------------------------------------------------------------------------
# Planted environments. Everything about environment e2e-TAG is in
# $work/secrets/env-TAG: names, want ("NAME SHA"), files ("PATH SHA"), patterns
# ("LABEL<TAB>TEXT"). A repeat finds it and does nothing.
# ---------------------------------------------------------------------------
e2e4_sum() { sha256sum <"$1" | cut -d' ' -f1; }

e2e4_env_make() { # KEY TAG [default]
  local key=$1 tag=$2 d=$work/secrets/env-$2 up=${2^^} default=false one two three_a three_b f1 f2 n id
  [ ! -s "$d/id" ] || return 0
  mkdir -p "$d"
  one=$(e2e3_hex 20) two=$(e2e3_hex 20) three_a=$(e2e3_hex 20) three_b=$(e2e3_hex 20) f1=$(e2e3_hex 20) f2=$(e2e3_hex 20)
  for n in "$one" "$two" "$three_a" "$three_b" "$f1" "$f2"; do e2e3_secret "$n"; done
  # A plain value, one with everything a shell would change, one of two lines.
  # shellcheck disable=SC2016 # the dollar sign is part of the value
  (
    umask 077
    printf '%s' "$one" >"$d/ONE"
    printf '%s with "quotes", $HOME and a \\' "$two" >"$d/TWO"
    printf '%s\n%s' "$three_a" "$three_b" >"$d/THREE"
    printf 'token=%s\n' "$f1" >"$d/file1"
    printf 'line one\n%s\n' "$f2" >"$d/file2"
    {
      printf 'E2E_%s_ONE=%s\n' "$up" "$one"
      printf 'E2E_%s_TWO="%s with \\"quotes\\", \\$HOME and a \\\\"\n' "$up" "$two"
      printf 'E2E_%s_THREE="%s\\n%s"\n' "$up" "$three_a" "$three_b"
    } >"$d/dotenv"
    {
      printf 'variable\t%s\nvariable\t%s\n' "$one" "$two"
      printf 'variable\t%s\nvariable\t%s\n' "$three_a" "$three_b"
      printf 'file\t%s\nfile\t%s\n' "$f1" "$f2"
    } >"$d/patterns"
  )
  for n in ONE THREE TWO; do printf 'E2E_%s_%s %s\n' "$up" "$n" "$(e2e4_sum "$d/$n")"; done >"$d/want"
  printf '%s %s\n' ".config/e2e-$tag/app.token" "$(e2e4_sum "$d/file1")" "e2e-$tag.txt" "$(e2e4_sum "$d/file2")" >"$d/files"

  printf '{"name":"e2e-%s"}' "$tag" >"$work/p4/env-name.json"
  e2e4_call "$key" 200 env-create POST /environments "$work/p4/env-name.json"
  id=$(jq -r --arg n "e2e-$tag" '.environments[] | select(.name == $n) | .id' "$work/secrets/env-create.body")
  [ -n "$id" ] || e2e_fail "the new environment e2e-$tag is not in the answer"
  [ "${3:-}" != default ] || default=true
  (
    umask 077
    jq -n --rawfile env "$d/dotenv" --rawfile f1 "$d/file1" --rawfile f2 "$d/file2" --arg tag "$tag" \
      --argjson default "$default" '{envContents: $env, safeForThirdParties: false, passSecrets: true,
        secretFiles: [{path: ".config/e2e-\($tag)/app.token", contents: $f1}, {path: "e2e-\($tag).txt", contents: $f2}]}
        + (if $default then {isDefault: true} else {} end)' >"$d/put.json"
  )
  e2e4_call "$key" 200 env-put PUT "/environments/$id" "$d/put.json"
  rm -f "$work/secrets/env-create.body" "$work/secrets/env-put.body"
  printf '%s\n' "$id" >"$d/id"
  echo "environment e2e-$tag: 3 variables, 2 secret files, safe for third parties off"
}
e2e4_names() { cut -d' ' -f1 "$work/secrets/env-$1/want" | tr '\n' ' '; }
e2e4_paths() { cut -d' ' -f1 "$work/secrets/env-$1/files" | tr '\n' ' '; }

# e2e4_vars_are WHERE TAG there|gone FILE compares what "tool.py vars" printed,
# through a terminal or not, with the environment's values by SHA-256.
e2e4_vars_are() {
  local where=$1 tag=$2 how=$3 raw=$4 d=$work/p4 bad
  sed 's/\x1b\[[?0-9;]*[a-zA-Z]//g' "$raw" | tr '\r' '\n' |
    grep -E '^E2E_[A-Z0-9_]+ ([0-9a-f]{64}|unset)$' | sort -u >"$d/vars.got" || true
  if [ "$how" = there ]; then
    sort "$work/secrets/env-$tag/want" >"$d/vars.want"
  else
    sed 's/ .*/ unset/' "$work/secrets/env-$tag/want" | sort >"$d/vars.want"
  fi
  [ -s "$d/vars.want" ] || e2e_fail "$where: no variables to compare"
  cmp -s "$d/vars.got" "$d/vars.want" && return 0
  bad=$(comm -13 "$d/vars.got" "$d/vars.want" | cut -d' ' -f1 | tr '\n' ' ')
  e2e_fail "$where: variables of e2e-$tag are not $how: ${bad:-none missing, but more than expected} (got $(wc -l <"$d/vars.got") lines, $(grep -c ' unset$' "$d/vars.got" || true) unset)"
}

e2e4_vars_in() { # KEY ID TAG there|gone WHERE: in a command through the API
  local out=$work/p4/vars.raw names
  names=$(e2e4_names "$3")
  # shellcheck disable=SC2086 # names
  e2e4_in "$1" "$2" python3 "$E2E4_GUEST_TOOL" vars $names >"$out"
  e2e4_vars_are "$5, in a command" "$3" "$4" "$out"
}

# e2e4_files_in KEY ID TAG there|gone WHERE: each secret file is a link into the
# tmpfs of the guest agent with the right contents, or nothing at all is there.
e2e4_files_in() {
  local path sha got target fs line out=$work/p4/files.raw paths
  paths=$(e2e4_paths "$3")
  # shellcheck disable=SC2086 # paths without blanks
  e2e4_in "$1" "$2" python3 "$E2E4_GUEST_TOOL" files $paths >"$out"
  while read -r path sha; do
    line=$(grep -F -- "$path " "$out") || e2e_fail "$5: nothing said about $path"
    read -r _ got target fs <<<"$line"
    if [ "$4" = gone ]; then
      [ "$got $target" = "missing -" ] || e2e_fail "$5: $path is still there ($target on $fs)"
      continue
    fi
    [ "$got" = "$sha" ] || e2e_fail "$5: $path does not have its contents (${got:0:12}, link $target)"
    [[ $target == /run/bbraft/env/current/files/* ]] || e2e_fail "$5: $path links to '$target', not into /run/bbraft/env"
    [ "$fs" = tmpfs ] || e2e_fail "$5: the contents of $path are on $fs, not on a tmpfs"
  done <"$work/secrets/env-$3/files"
}

e2e4_env_there() { # KEY ID TAG WHERE
  e2e4_vars_in "$1" "$2" "$3" there "$4"
  e2e4_files_in "$1" "$2" "$3" there "$4"
}

# ---------------------------------------------------------------------------
# SSH with a key of this run, from the client network namespace.
# ---------------------------------------------------------------------------
e2e4_ssh_setup() { # KEY ID: authorizes the key and pins the host key
  local d=$work/secrets endpoint host_key
  [ -s "$d/e2e-ssh" ] || ssh-keygen -q -t ed25519 -N '' -C e2e-p4 -f "$d/e2e-ssh" || e2e_fail "ssh-keygen"
  jq -n --rawfile k "$d/e2e-ssh.pub" '{key: ($k | rtrimstr("\n"))}' >"$work/p4/sshkey.json"
  e2e4_call "$1" 200 sshkey POST "/sandboxes/$2/sshkey" "$work/p4/sshkey.json"
  endpoint=$(jq -r '.sshEndpoint // empty' "$d/sshkey.body")
  host_key=$(jq -r '.hostKey // empty' "$d/sshkey.body")
  [[ $endpoint == *:* ]] && [ -n "$host_key" ] || e2e_fail "the sshkey answer has no endpoint or host key"
  printf '[%s]:%s %s\n' "${endpoint%:*}" "${endpoint##*:}" "$host_key" >"$d/ssh-$2.known"
  printf '%s %s %s\n' "${endpoint%:*}" "${endpoint##*:}" "$(jq -r '.sshUser' "$d/sshkey.body")" >"$d/ssh-$2.to"
}

e2e4_ssh() { # ID SSH_OPTION... -- [COMMAND]
  local id=$1 d=$work/secrets host port user
  local -a opts=()
  shift
  while [ "$1" != -- ]; do opts+=("$1"); shift; done
  shift
  read -r host port user <"$d/ssh-$id.to"
  e2e_client timeout "${E2E4_SSH_SECONDS:-60}" ssh -F /dev/null -i "$d/e2e-ssh" -o IdentitiesOnly=yes -o BatchMode=yes \
    -o StrictHostKeyChecking=yes -o "UserKnownHostsFile=$d/ssh-$id.known" -o ConnectTimeout=10 \
    -o ServerAliveInterval=5 -o ServerAliveCountMax=2 \
    ${opts[@]+"${opts[@]}"} -p "$port" "$user@$host" "$@"
}

# e2e4_vars_ssh KEY ID TAG there|gone WHERE: in "ssh host cmd", and in a login
# shell with a terminal that is typed into.
e2e4_vars_ssh() {
  local out=$work/p4/ssh.raw line names
  names=$(e2e4_names "$3")
  line="python3 $E2E4_GUEST_TOOL vars $names"
  e2e4_ssh_setup "$1" "$2"
  e2e4_ssh "$2" -- "$line" >"$out" 2>"$out.err" ||
    e2e_fail "$5: ssh host cmd: $(tail -n 2 "$out.err" | e2e_redact)"
  e2e4_vars_are "$5, in ssh host cmd" "$3" "$4" "$out"
  printf '%s\nexit\n' "$line" | e2e4_ssh "$2" -tt -- >"$out" 2>"$out.err" ||
    e2e_fail "$5: a login over SSH: $(tail -n 2 "$out.err" | e2e_redact)"
  e2e4_vars_are "$5, in a login over SSH" "$3" "$4" "$out"
}

# ---------------------------------------------------------------------------
# Probes: background processes of one round, with their files in $E2E4_PROBES.
# The stop file ends the ones that run as root; every one has a time limit.
# ---------------------------------------------------------------------------
e2e4_probes_new() {
  E2E4_PROBES=$(mktemp -d "$work/p4/probes.XXXXXX")
  : >"$E2E4_PROBES/pids"
}
e2e4_probe() { # CMD...
  # Not fd 7: the row lock ends when the last holder of its input is gone.
  "$@" 2>>"$E2E4_PROBES/err" 7>&- &
  printf '%s\n' "$!" >>"$E2E4_PROBES/pids"
}
# e2e4_probes_ended: every probe of this round has exited on its own.
e2e4_probes_ended() {
  local pid
  [ -n "$E2E4_PROBES" ] && [ -s "$E2E4_PROBES/pids" ] || return 0
  while read -r pid; do
    ! kill -0 "$pid" 2>/dev/null || return 1
  done <"$E2E4_PROBES/pids"
}
e2e4_probes_stop() {
  local pid
  [ -n "$E2E4_PROBES" ] && [ -d "$E2E4_PROBES" ] || return 0
  : >"$E2E4_PROBES/stop"
  exec 7>&- || true # the row lock's transaction ends with its input
  # The pids are children of this shell; the ones behind sudo end by the file.
  while read -r pid; do
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  done <"$E2E4_PROBES/pids"
  E2E4_PROBES=""
}

# e2e4_vm_watch ID follows the node's record of the VM (see tool.py vmwatch).
e2e4_vm_watch() {
  e2e4_probe e2e_priv timeout 900 python3 -I -B "$E2E4_TOOL" vmwatch --max 890 --stop "$E2E4_PROBES/stop" \
    --out "$E2E4_PROBES/vm" --data "$_e2e_node_data_dir" --id "$1"
}
# The columns of its lines.
E2E4_VM_AWK='{ ms = $1; pid = $2; ready = $3; fenced = $4; held = $5; port = $6; ip = $7 }'
e2e4_vm_is() { # AWK_CONDITION, true for the last line
  tail -n 1 "$E2E4_PROBES/vm" 2>/dev/null | awk "$E2E4_VM_AWK END { exit !(NR > 0 && ($1)) }"
}
e2e4_vm_get() { tail -n 1 "$E2E4_PROBES/vm" | awk "$E2E4_VM_AWK END { print $1 }"; }
e2e4_vm_until() { # SECONDS WHAT AWK_CONDITION
  local i
  for ((i = 0; i < $1 * 10; i++)); do
    if e2e4_vm_is "$3"; then return 0; fi
    sleep 0.1
  done
  e2e_fail "not within ${1}s: $2 (the node's record says: $(tail -n 1 "$E2E4_PROBES/vm" 2>/dev/null))"
}
# e2e4_vm_pids T0 prints the different QEMU processes the record named after T0.
e2e4_vm_pids() { awk -v t0="$1" '$1 >= t0 && $2 > 0 && !seen[$2]++ { n++ } END { print n + 0 }' "$E2E4_PROBES/vm"; }

# e2e4_row_watch ID writes "MS|STATE|REVISION" of the sandbox's row every 50 ms.
e2e4_row_watch() {
  e2e_pg_env || e2e_fail "the database settings"
  cat >"$E2E4_PROBES/row.sql" <<'EOF'
SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint, state, environment_revision
  FROM public.sandboxes WHERE id = :'id'
\watch 0.05
EOF
  e2e4_probe timeout 900 stdbuf -oL psql -X -A -t -q -v ON_ERROR_STOP=1 -v id="$1" -f "$E2E4_PROBES/row.sql" \
    >"$E2E4_PROBES/row"
}
# e2e4_row_recorded prints "LAST_BEFORE FIRST_AFTER": the last moment the start was
# seen without its environment recorded, and the first one with it.
e2e4_row_recorded() {
  awk -F'|' '$2 == "provisioning" && !after { before = $1; next }
    before && !after && $2 ~ /^(provisioned|cloning|ready|idle|running)$/ { after = $1 }
    END { if (!before || !after) exit 1; print before, after }' "$E2E4_PROBES/row"
}

# e2e4_row_lock ID takes the sandbox's row lock; e2e4_row_release SECONDS gives it
# back after that time, by a timer of the database, and returns at once.
e2e4_row_lock() {
  local p=$E2E4_PROBES i
  e2e_pg_env || e2e_fail "the database settings"
  mkfifo "$p/lock.in"
  : >"$p/lock.out"
  timeout 150 stdbuf -oL psql -X -A -t -q -v ON_ERROR_STOP=1 -v id="$1" <"$p/lock.in" >"$p/lock.out" 2>"$p/lock.err" 7>&- &
  printf '%s\n' "$!" >>"$p/pids"
  exec 7>"$p/lock.in"
  cat >&7 <<'EOF'
BEGIN;
SET LOCAL idle_in_transaction_session_timeout = '120s';
SET LOCAL statement_timeout = '20s';
SELECT 'locked' FROM public.sandboxes WHERE id = :'id' FOR UPDATE;
EOF
  for ((i = 0; i < 50; i++)); do
    if grep -qx locked "$p/lock.out"; then return 0; fi
    sleep 0.1
  done
  e2e_fail "the sandbox's row could not be locked: $(tail -n 2 "$p/lock.err" | e2e_redact)"
}
e2e4_row_release() {
  printf "SELECT pg_sleep(%s);\nSELECT 'released|' || floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint;\nCOMMIT;\n" "$1" >&7
  exec 7>&-
}
# e2e4_window READY_MS prints how long the lock outlived READY, and fails when that
# is too short to have shown anything.
e2e4_window() {
  local i released=""
  for ((i = 0; i < 200; i++)); do
    released=$(sed -n 's/^released|//p' "$E2E4_PROBES/lock.out")
    [ -z "$released" ] || break
    sleep 0.1
  done
  [ -n "$released" ] || e2e_fail "the row lock was not given back by its timer: $(tail -n 2 "$E2E4_PROBES/lock.err" | e2e_redact)"
  [ $((released - $1)) -ge "$E2E4_MIN_WINDOW_MS" ] ||
    e2e_fail "the window between READY and the end of the row lock was $((released - $1)) ms, under $E2E4_MIN_WINDOW_MS: it proved nothing"
  printf '%s\n' $((released - $1))
}

e2e4_door() { # NAME KIND [ARGUMENT...] (not as root)
  local name=$1 kind=$2
  shift 2
  e2e4_probe python3 -I -B "$E2E4_TOOL" "$kind" --max 300 --stop "$E2E4_PROBES/stop" --out "$E2E4_PROBES/$name.door" "$@"
}
e2e4_door_exec() { # ID: a command, which the API keeps waiting while the sandbox starts
  (
    umask 077
    jq -n --rawfile k <(printf '%s' "$api_key") --arg id "$1" --argjson port "$E2E3_API_PORT" '{
      url: "http://127.0.0.1:\($port)/api/v1/sandboxes/\($id)/commands", connect: ["127.0.0.1", $port], method: "POST",
      headers: {Authorization: "Bearer \($k)", "Content-Type": "application/json"},
      body: "{\"command\":\"echo let-in\",\"timeoutSeconds\":20}", status: 200, text: "let-in"}' >"$work/secrets/door-exec.json"
  )
  e2e4_door exec door-http --timeout 1.2 "$work/secrets/door-exec.json"
}
e2e4_door_hosted() { # URL
  (
    umask 077
    jq -n --arg url "$1" --arg ca "$tls_dir/ca.pem" --argjson port "$E2E3_EDGE_PORT" --arg text "$E2E4_WEB_MARKER" \
      '{url: $url, connect: ["127.0.0.1", $port], ca: $ca, status: 200, text: $text}' >"$work/secrets/door-hosted.json"
  )
  e2e4_door hosted door-http --timeout 1 "$work/secrets/door-hosted.json"
}
e2e4_door_ssh() { # PORT GUEST_IP: from outside, and from the node around the hold
  e2e4_probe e2e_client python3 -I -B "$E2E4_TOOL" door-tcp --max 300 --stop "$E2E4_PROBES/stop" \
    --out "$E2E4_PROBES/ssh.door" "$E2E_NODE_SSH_INGRESS_ADDR" "$1"
  e2e4_probe e2e_priv timeout 310 python3 -I -B "$E2E4_TOOL" door-tcp --max 300 --stop "$E2E4_PROBES/stop" \
    --out "$E2E4_PROBES/inside.door" --mark "$E2E4_PORT_MARK" "$2" 22
}
e2e4_door_open() { awk '$3 == "open" { print $2; found = 1; exit } END { exit !found }' "$E2E4_PROBES/$1.door"; }
# e2e4_door_refused NAME FROM TO prints how many tries that ran inside the time
# were refused, and how: "COUNT RESULT=N,...".
e2e4_door_refused() {
  awk -v from="$2" -v to="$3" '$1 >= from && $2 <= to && $3 != "open" { n++; c[$3]++ }
    END { s = ""; for (r in c) s = s (s == "" ? "" : ",") r "=" c[r]; printf "%d %s\n", n, s }' "$E2E4_PROBES/$1.door"
}

# e2e4_held_verdict WHAT T0 READY WINDOW judges the files of a round: no door
# opened before the environment was recorded, and the SSH tries met a running sshd.
e2e4_held_verdict() {
  local what=$1 t0=$2 ready=$3 window=$4 before after door at qemu inside refused n
  read -r before after < <(e2e4_row_recorded) || e2e_fail "$what: the row was never seen before and after its environment was recorded"
  qemu=$(awk -v t0="$t0" '$1 >= t0 && $2 > 0 { print $1; exit }' "$E2E4_PROBES/vm")
  [ -n "$qemu" ] || e2e_fail "$what: the node's record never named a QEMU"
  echo "$what: QEMU runs at +$((qemu - t0)) ms, READY at +$((ready - t0)), environment recorded between +$((before - t0)) and +$((after - t0)); row lock $window ms past READY"
  n=$(awk -v from="$ready" -v to="$before" '$1 >= from && $1 <= to && $5 != "held" { n++ } END { print n + 0 }' "$E2E4_PROBES/vm")
  [ "$n" = 0 ] || e2e_fail "$what: the node's record says that the ingress was open before the environment was recorded"
  for door in ssh exec hosted; do
    at=$(e2e4_door_open "$door") || e2e_fail "$what: $door never let anyone in, also not afterwards: the probe proves nothing"
    refused=$(e2e4_door_refused "$door" "$qemu" "$before")
    echo "  $door: first entry at +$((at - t0)) ms, $((at - after)) ms after the record; refused before: $refused"
    [ "$at" -gt "$before" ] || e2e_fail "$what: $door let someone in $((before - at)) ms before the environment was recorded"
    [ "${refused%% *}" -ge 1 ] || e2e_fail "$what: no try of $door fell between the start of the VM and the record"
  done
  inside=$(e2e4_door_open inside) || e2e_fail "$what: sshd never answered on the guest's own address"
  refused=$(e2e4_door_refused ssh "$inside" "$before")
  [ "$inside" -lt "$before" ] && [ "${refused%% *}" -ge "$E2E4_MIN_REFUSED" ] ||
    e2e_fail "$what: only ${refused%% *} SSH tries were refused while sshd was up, want $E2E4_MIN_REFUSED: the hold was not tested"
  echo "  sshd answered the node at +$((inside - t0)) ms; after that ${refused%% *} tries from outside were refused"
}

# e2e4_held_round ID WHAT URL T0: the start was just asked for (at T0). Every door
# is tried until it opens.
e2e4_held_round() {
  local id=$1 what=$2 url=$3 t0=$4 i door left ready window
  e2e4_door_exec "$id"
  e2e4_door_hosted "$url"
  e2e4_vm_until 240 "$what: QEMU runs" "pid > 0 && port > 0 && ready < $t0"
  e2e4_row_lock "$id"
  e2e4_door_ssh "$(e2e4_vm_get port)" "$(e2e4_vm_get ip)"
  e2e4_vm_until 100 "$what: READY" "ready >= $t0"
  e2e4_row_release "$E2E4_HOLD_SECONDS"
  ready=$(e2e4_vm_get ready)
  window=$(e2e4_window "$ready")
  for ((i = 0; i < 120; i++)); do
    left=""
    for door in ssh exec hosted inside; do e2e4_door_open "$door" >/dev/null 2>&1 || left="$left $door"; done
    [ -n "$left" ] || break
    sleep 0.5
  done
  e2e4_held_verdict "$what" "$t0" "$ready" "$window"
}

# ---------------------------------------------------------------------------
# The sandbox that is copied.
# ---------------------------------------------------------------------------
# e2e4_plant KEY ID plants what programs leave on a disk: credentials where the
# scrub looks, and a file of the user's own, which must stay.
e2e4_plant() {
  local d=$work/secrets/plant n
  if [ ! -s "$d/patterns" ]; then
    mkdir -p "$d/push"
    for n in git gh ssh; do
      printf '%s\n' "$(e2e3_hex 20)" >"$d/$n"
      e2e3_secret "$(cat "$d/$n")"
    done
    (
      umask 077
      printf 'https://e2e:%s@git.example.com\n' "$(cat "$d/git")" >"$d/push/git-credentials"
      printf 'git.example.com:\n  oauth_token: %s\n' "$(cat "$d/gh")" >"$d/push/hosts.yml"
      printf 'not a key, a planted text: %s\n' "$(cat "$d/ssh")" >"$d/push/id_ed25519"
      for n in git gh ssh; do printf 'credential\t%s\n' "$(cat "$d/$n")"; done >"$d/patterns"
    )
  fi
  BBRAFT_API_KEY=$1 e2e_ok "$B" push "$2" "$d/push" --to /tmp/e2eplant
  e2e4_in "$1" "$2" bash -c 'set -e; cd /home/user; mkdir -p .config/gh .ssh; chmod 700 .ssh
    mv /tmp/e2eplant/git-credentials .git-credentials; mv /tmp/e2eplant/hosts.yml .config/gh/hosts.yml
    mv /tmp/e2eplant/id_ed25519 .ssh/id_ed25519; chmod 600 .git-credentials .config/gh/hosts.yml .ssh/id_ed25519
    echo mine >e2e-own.txt; rm -rf /tmp/e2eplant; sync' >/dev/null
}
E2E4_PLANTED='.git-credentials .config/gh/hosts.yml .ssh/id_ed25519'

e2e4_scrubbed() { # KEY ID TAG WHERE: the credentials and e2e-TAG's files are gone, the rest stays
  local out
  out=$(e2e4_in "$1" "$2" bash -c "cd /home/user; for f in $E2E4_PLANTED; do if [ -e \$f ] || [ -L \$f ]; then echo still \$f; fi; done
    grep -q e2e-p4 .ssh/authorized_keys && echo authorized; cat e2e-own.txt")
  [ "$out" = $'authorized\nmine' ] || e2e_fail "$4: want no credential file, the authorized key and the user's file, got: $(tr '\n' ' ' <<<"$out")"
  e2e4_files_in "$1" "$2" "$3" gone "$4"
}

# e2e4_source makes the saved snapshot the copies come from, once per run: a
# sandbox with monitoring off, in environment e2e-one, with a variable of its own,
# planted credentials and an authorized key.
e2e4_source() {
  local id box d=$work/secrets/source
  e2e4_need_feature a environment
  [ ! -s "$d/done" ] || return 0
  mkdir -p "$d"
  e2e4_env_make "$api_key" one
  box=$(e2e3_hex 20)
  e2e3_secret "$box"
  (
    umask 077
    printf '%s' "$box" >"$d/box"
    printf 'own-variable\t%s\n' "$box" >"$d/patterns"
    jq -n --rawfile box "$d/box" '{type: "small", ttlSeconds: 7200, environment: "e2e-one", monitoring: false,
      env: {E2E_BOX_OWN: $box}}' >"$d/create.json"
  )
  id=$(e2e4_new "$api_key" source "$d/create.json")
  e2e4_up "$api_key" "$id"
  e2e4_kit "$api_key" "$id"
  e2e4_env_there "$api_key" "$id" one "the source"
  [ "$(e2e4_in "$api_key" "$id" python3 "$E2E4_GUEST_TOOL" vars E2E_BOX_OWN)" = "E2E_BOX_OWN $(e2e4_sum "$d/box")" ] ||
    e2e_fail "the source does not have its own variable"
  e2e4_ssh_setup "$api_key" "$id"
  e2e4_plant "$api_key" "$id"
  e2e3_save "$id" "$E2E4_SAVED"
  e2e2_delete "$id"
  echo yes >"$d/done"
  echo "source: environment e2e-one, a variable of its own, 3 credential files, an authorized key, monitoring off; saved as $E2E4_SAVED and deleted"
}

# e2e4_nothing_of_source KEY ID WHERE: no variable, no file, and a search of the
# sandbox for every planted text of the source finds none. The search is told what
# to look for in a file, base64 so that it does not find itself.
e2e4_nothing_of_source() {
  local key=$1 id=$2 where=$3 d=$work/secrets/search out found s=$work/secrets
  e2e4_vars_in "$key" "$id" one gone "$where"
  e2e4_vars_ssh "$key" "$id" one gone "$where"
  [ "$(e2e4_in "$key" "$id" python3 "$E2E4_GUEST_TOOL" vars E2E_BOX_OWN)" = "E2E_BOX_OWN unset" ] ||
    e2e_fail "$where: the source's own variable is there"
  e2e4_scrubbed "$key" "$id" one "$where"
  rm -rf "$d"
  mkdir -p "$d"
  { cat "$s/env-one/patterns" "$s/source/patterns" "$s/plant/patterns"; printf 'control\t%s\n' "$E2E4_WEB_MARKER"; } | base64 >"$d/patterns.b64"
  BBRAFT_API_KEY=$key e2e_ok "$B" push "$id" "$d" --to /tmp/e2esearch
  out=$(e2e4_in "$key" "$id" sudo python3 "$E2E4_GUEST_TOOL" find --b64 --patterns /tmp/e2esearch/patterns.b64 \
    --skip /tmp/e2esearch /home/user /run/bbraft /tmp /etc /root /var/lib /var/log /var/tmp)
  grep -qE '^found control [1-9]' <<<"$out" || e2e_fail "$where: the search did not find the control text: $out"
  found=$(grep -vE '^found control [1-9]|^searched |^found [a-z-]+ 0 *$' <<<"$out" || true)
  [ -z "$found" ] || e2e_fail "$where: something of the source is in the sandbox: $(tr '\n' ';' <<<"$found")"
  echo "$where: 4 variables unset in a command and over SSH, files and credentials gone; $(tail -n 1 <<<"$out"), only the control text found"
}

# ---------------------------------------------------------------------------
# Stages.
# ---------------------------------------------------------------------------
stage_p4_env_start() {
  e2e4_stage "env-start"
  e2e4_need_feature a environment
  local id dir out control swaps found
  e2e4_env_make "$api_key" one
  printf '{"type":"small","ttlSeconds":7200,"environment":"e2e-one"}' >"$work/p4/create.json"
  id=$(e2e4_new "$api_key" env-start "$work/p4/create.json")
  e2e4_up "$api_key" "$id" "$(e2e2_node_id a)"
  e2e4_kit "$api_key" "$id"
  e2e4_env_there "$api_key" "$id" one "a create"
  e2e4_vars_ssh "$api_key" "$id" one there "a create"
  echo "3 variables (one with quotes, \$ and \\, one of two lines) equal by SHA-256 in a command, in ssh host cmd and in a login over SSH"
  echo "2 secret files: contents equal, each a link to /run/bbraft/env/current/files/ on a tmpfs"
  swaps=$(e2e4_in "$api_key" "$id" bash -c 'tail -n +2 /proc/swaps | wc -l')
  [ "$swaps" = 0 ] || e2e_fail "the guest has $swaps swap areas: memory can reach its disk"
  # The disk. The control is a text the user wrote to a file: a search that does
  # not find it would prove nothing about the others.
  control=e2e-control-$(e2e3_hex 12)
  e2e4_in "$api_key" "$id" bash -c "echo $control >/home/user/e2e-control.txt && sync" >/dev/null
  e2e_ok "$B" stop "$id" --json
  e2e2_wait_stopped "$id"
  dir=$_e2e_node_data_dir/vms/$id
  (umask 077; { cat "$work/secrets/env-one/patterns"; printf 'control\t%s\n' "$control"; } >"$work/secrets/disk.patterns")
  out=$(e2e4_disk_search "$dir")
  found=$(grep -vE '^found (variable|file) 0 *$|^found control [1-9]|^searched .* 0 unreadable$' <<<"$out" || true)
  [ -z "$found" ] || e2e_fail "the disk of the stopped VM holds contents of the environment, or was not read whole: $(tr '\n' ';' <<<"$found" | sed "s|$dir/||g")"
  echo "disk of the stopped VM: control text found, no variable and no secret file ($(tail -n 1 <<<"$out")); the guest has no swap"
  e2e2_delete "$id"
  e2e_pass
}

# e2e4_disk_search DIR searches the files the node keeps of a stopped VM. If the
# control text is not in them as they are (compressed clusters), the disk is read
# through qemu-img, as the node does, and searched then.
e2e4_disk_search() {
  local dir=$1 out raw=$work/p4/disk.raw
  e2e_priv test -f "$dir/disk.qcow2" || e2e_fail "the node keeps no disk.qcow2 of the stopped VM"
  out=$(e2e_priv python3 -I -B "$E2E4_TOOL" find --patterns "$work/secrets/disk.patterns" "$dir") || e2e_fail "the search of the VM's directory failed"
  if ! grep -qE '^found control [1-9]' <<<"$out"; then
    echo "the control text is not in the files as they are: reading the disk with qemu-img" >&2
    e2e_priv timeout 600 qemu-img convert -U -O raw "$dir/disk.qcow2" "$raw" || e2e_fail "qemu-img convert"
    out=$(e2e_priv python3 -I -B "$E2E4_TOOL" find --patterns "$work/secrets/disk.patterns" "$raw" "$dir") || { e2e_priv rm -f "$raw"; e2e_fail "the search of the disk failed"; }
    e2e_priv rm -f "$raw"
    grep -qE '^found control [1-9]' <<<"$out" || e2e_fail "the control text is not on the disk either: the search proves nothing"
  fi
  printf '%s\n' "$out"
}

stage_p4_env_held() {
  e2e4_stage "env-held"
  trap 'e2e4_probes_stop' EXIT
  local id url t0
  e2e4_source
  e2e4_env_make "$api_key" two
  # 1. A copy, created into another environment.
  jq -n --arg from "$E2E4_SAVED" --argjson port "$E2E4_WEB_PORT" '{from: $from, type: "small", ttlSeconds: 7200,
    environment: "e2e-two", hostedPorts: [{port: $port, public: true}]}' >"$work/p4/create.json"
  t0=$(e2e4_ms)
  id=$(e2e4_new "$api_key" env-held "$work/p4/create.json")
  url=$(jq -r '.hostedPorts[0].url // empty' "$work/secrets/env-held.body")
  [[ $url == https://* ]] || e2e_fail "the create answered no URL for the hosted port"
  e2e4_probes_new
  e2e4_vm_watch "$id"
  e2e4_row_watch "$id"
  e2e4_held_round "$id" "a copy" "$url" "$t0"
  e2e4_probes_stop
  e2e4_up "$api_key" "$id"
  e2e4_scrubbed "$api_key" "$id" one "a copy"
  e2e4_env_there "$api_key" "$id" two "a copy"
  e2e4_vars_in "$api_key" "$id" one gone "a copy"
  echo "a copy: credential files and e2e-one's files gone, authorized_keys and the user's file there, e2e-two in force"
  # 2. A resume of that sandbox back into the first environment. Its raw ports, if
  # it had any, are not part of the hold (docs/environments.md).
  e2e4_plant "$api_key" "$id"
  e2e_ok "$B" stop "$id" --json
  e2e2_wait_stopped "$id"
  e2e4_probes_new
  e2e4_vm_watch "$id"
  e2e4_row_watch "$id"
  printf '{"environment":"e2e-one"}' >"$work/p4/resume.json"
  t0=$(e2e4_ms)
  e2e4_resume "$api_key" "$id" "$work/p4/resume.json"
  e2e4_held_round "$id" "a resume" "$url" "$t0"
  e2e4_probes_stop
  e2e4_up "$api_key" "$id"
  e2e4_scrubbed "$api_key" "$id" two "a resume"
  e2e4_env_there "$api_key" "$id" one "a resume"
  echo "a resume into another environment: the same, the other way round"
  e2e2_delete "$id"
  e2e_pass
}
e2e4_ms() { echo $(($(date +%s%N) / 1000000)); }
e2e4_resume() { # KEY ID BODYFILE
  local code
  code=$(E2E4_KEY=$1 e2e4_api p4-resume POST "/sandboxes/$2/resume" "$3")
  [[ $code == 2?? ]] || e2e_fail "resume of $2: HTTP $code: $(head -c 300 "$work/secrets/p4-resume.body" | e2e_redact)"
}

# e2e4_monitoring KEY ID true|false WHERE: the setting, as the sandbox object and the
# process list tell it.
e2e4_monitoring() {
  local code
  e2e4_call "$1" 200 view GET "/sandboxes/$2"
  [ "$(jq -r '.sandbox.monitoring' "$work/secrets/view.body")" = "$3" ] || e2e_fail "$4: monitoring is not $3"
  code=$(E2E4_KEY=$1 e2e4_api processes GET "/sandboxes/$2/processes")
  if [ "$3" = true ]; then
    [ "$code" = 200 ] && jq -e '.live and .total > 0 and (.processes | length) > 0' "$work/secrets/processes.body" >/dev/null ||
      e2e_fail "$4: the process list of a running sandbox is not live (HTTP $code)"
  else
    [ "$code" = 409 ] && jq -e '.code == "monitoring_off"' "$work/secrets/processes.body" >/dev/null ||
      e2e_fail "$4: the process list answers HTTP $code, want 409 monitoring_off"
  fi
}

stage_p4_env_noenv() {
  e2e4_stage "env-noenv"
  local id src
  e2e4_source
  printf '{"from":"%s","type":"small","ttlSeconds":7200,"noEnv":true}' "$E2E4_SAVED" >"$work/p4/create.json"
  id=$(e2e4_new "$api_key" env-noenv "$work/p4/create.json")
  e2e4_up "$api_key" "$id"
  e2e4_nothing_of_source "$api_key" "$id" "a noEnv copy"
  e2e4_monitoring "$api_key" "$id" false "a noEnv copy"
  echo "a noEnv copy of the same account: monitoring is off, as it was in the source"
  e2e2_delete "$id"
  # A noEnv fork of a running sandbox that has all of it.
  src=$(e2e4_live_source)
  printf '{"type":"small","ttlSeconds":7200,"noEnv":true}' >"$work/p4/fork.json"
  e2e4_call "$api_key" 202 noenv-fork POST "/sandboxes/$src/fork" "$work/p4/fork.json"
  id=$(e2e4_new_id noenv-fork "$api_key") || e2e_fail "the fork answered no bx_ id"
  e2e4_up "$api_key" "$id"
  e2e4_nothing_of_source "$api_key" "$id" "a noEnv fork"
  e2e2_delete "$id"
  e2e2_delete "$src"
  e2e_pass
}

# e2e4_live_source prints the id of a running sandbox like the saved source: in
# environment e2e-one, with the source's own variable, the kit, planted
# credentials and an authorized key.
e2e4_live_source() {
  local id d=$work/secrets/source
  [ -s "$d/box" ] || e2e_fail "the source's own variable was not made"
  (umask 077; jq -n --rawfile box "$d/box" '{type: "small", ttlSeconds: 7200, environment: "e2e-one",
    env: {E2E_BOX_OWN: $box}}' >"$d/create-live.json")
  id=$(e2e4_new "$api_key" live-source "$d/create-live.json")
  e2e4_up "$api_key" "$id" >&2
  e2e4_kit "$api_key" "$id" >&2
  e2e4_env_there "$api_key" "$id" one "the live source" >&2
  e2e4_ssh_setup "$api_key" "$id" >&2
  e2e4_plant "$api_key" "$id" >&2
  printf '%s\n' "$id"
}

# e2e4_share_code NAME prints a new share code of a saved snapshot.
e2e4_share_code() {
  local code
  e2e4_call "$api_key" 201 share POST "/saved-snapshots/$1/shares"
  code=$(jq -r '.shareCode // empty' "$work/secrets/share.body")
  [[ $code == bsh_* ]] || e2e_fail "the share answer has no code"
  e2e3_secret "$code"
  printf '%s\n' "$code"
}
e2e4_from_share() { # CODE BODYFILE: a create of a small sandbox from the code
  (umask 077; printf '%s' "$1" >"$work/secrets/share.code"
    jq -n --rawfile c "$work/secrets/share.code" '{from: $c, type: "small", ttlSeconds: 7200}' >"$2")
}

stage_p4_env_share() {
  e2e4_stage "env-share"
  trap 'e2e3_quota_sweep || true' EXIT
  local id code
  e2e4_source
  e2e4_env_make "$quota_key" guest default
  code=$(e2e4_share_code "$E2E4_SAVED")
  e2e4_from_share "$code" "$work/secrets/share-create.json"
  id=$(e2e4_new "$quota_key" env-share "$work/secrets/share-create.json")
  e2e4_up "$quota_key" "$id"
  e2e4_nothing_of_source "$quota_key" "$id" "a copy by share code"
  e2e4_env_there "$quota_key" "$id" guest "a copy by share code"
  echo "a copy by share code: the second account's own default environment is in force"
  e2e4_monitoring "$quota_key" "$id" true "a copy by share code"
  echo "a copy by share code: monitoring is on, though the source had it off"
  e2e4_remove "$quota_key" "$id"
  e2e_pass
}

stage_p4_env_root_environ() {
  e2e4_stage "env-root-environ"
  trap 'e2e4_probes_stop' EXIT
  e2e4_need_feature a environment
  local id i out names
  e2e4_env_make "$api_key" one
  printf '{"type":"small","ttlSeconds":7200,"environment":"e2e-one"}' >"$work/p4/create.json"
  id=$(e2e4_new "$api_key" env-root "$work/p4/create.json")
  e2e4_up "$api_key" "$id"
  e2e4_kit "$api_key" "$id"
  e2e4_ssh_setup "$api_key" "$id"
  # What has the variables while the search runs: a detached command, an SSH
  # session and file transfers (the guest agent's file helper, one short process
  # per file), with everything of root that stands behind them. And the control:
  # a process of root that really has a variable.
  printf '{"command":"sleep 240","detached":true}' >"$work/p4/detached.json"
  e2e4_call "$api_key" 200 detached POST "/sandboxes/$id/commands" "$work/p4/detached.json"
  e2e4_probes_new
  E2E4_SSH_SECONDS=240 e2e4_probe e2e4_ssh "$id" -- 'echo in; sleep 240' >"$E2E4_PROBES/session"
  e2e2_poll 30 grep -qx in "$E2E4_PROBES/session" || e2e_fail "the SSH session did not begin"
  e2e4_push_loop "$id"
  e2e4_in "$api_key" "$id" sudo systemd-run --unit=e2e-control --setenv=E2E_CONTROL=planted-for-the-control sleep 240 >/dev/null
  e2e2_poll 60 test -s "$E2E4_PROBES/pushes" || e2e_fail "no file transfer finished within 60s"
  names=$(e2e4_names one)
  for ((i = 1; i <= 3; i++)); do
    out=$(e2e4_environ_scan "$id" "$names" "$E2E4_ENVIRON_LOOP")
    e2e4_environ_verdict "$out" || e2e_fail "search $i: $(e2e4_environ_why "$out")"
    echo "search $i (${E2E4_ENVIRON_LOOP}s, $(wc -l <"$E2E4_PROBES/pushes") pushes so far): $(tr '\n' ';' <<<"$out")"
  done
  e2e4_probes_stop
  e2e2_delete "$id"
  e2e_pass
}

E2E4_ENVIRON_LOOP=20     # seconds of one search in a loop
E2E4_PUSH_FILES=500      # small files of one push: one file helper each

# e2e4_push_loop ID pushes a directory of small files into the sandbox again and
# again until the probes stop; each finished push adds a line to pushes.
e2e4_push_loop() {
  local d=$work/p4/push-many n
  if [ ! -d "$d" ]; then
    mkdir -p "$d"
    for ((n = 0; n < E2E4_PUSH_FILES; n++)); do printf 'e2e push file %s\n' "$n" >"$d/f$n.txt"; done
  fi
  e2e4_probe timeout 600 bash -c 'while [ ! -e "$1/stop" ]; do
      "$2" push "$3" "$4" --to /tmp/e2e-push >/dev/null 2>&1 && echo pushed >>"$1/pushes"; done' \
    _ "$E2E4_PROBES" "$B" "$1" "$d"
}

# e2e4_environ_scan ID NAMES SECONDS: the search of tool.py environ as root in the
# sandbox, in a loop. sudo starts with an empty environment, so that it is no
# match itself; the values go on its standard input.
e2e4_environ_scan() {
  # shellcheck disable=SC2016 # expanded in the sandbox
  # shellcheck disable=SC2086 # names
  e2e4_in "$api_key" "$1" bash -c 'tool=$1 secs=$2; shift 2; for n; do printf "%s\0" "${!n}"; done |
    env -i /usr/bin/sudo -n /usr/bin/python3 -B "$tool" environ --control E2E_CONTROL --loop "$secs" "$@"' \
    _ "$E2E4_GUEST_TOOL" "$3" $2
}

# e2e4_environ_verdict OUT: what tool.py environ printed shows that it looked
# (root processes, the control, the variables in a process of the user, the file
# helper at least once, more than one pass) and found no variable in a process of
# root or in a file helper.
e2e4_environ_verdict() { [ -z "$(e2e4_environ_why "$1")" ]; }
e2e4_environ_why() {
  local out=$1 n
  n=$(sed -n 's/^root-processes //p' <<<"$out")
  [ "${n:-0}" -ge 5 ] || { echo "the search saw only ${n:-0} processes of root"; return 0; }
  grep -qx 'unreadable 0' <<<"$out" || { echo "the search could not read every process"; return 0; }
  grep -qx 'control-matches 1 sleep' <<<"$out" || { echo "the control process was not found"; return 0; }
  n=$(sed -n 's/^user-processes .* user-matches //p' <<<"$out")
  [ "${n:-0}" -ge 2 ] || { echo "the variables are not even in the processes of the user (${n:-0})"; return 0; }
  n=$(sed -n 's/^passes //p' <<<"$out")
  [ "${n:-0}" -ge 10 ] || { echo "only ${n:-0} passes over /proc: the loop did not run"; return 0; }
  n=$(sed -n 's/^helper-seen \([0-9]*\) .*/\1/p' <<<"$out")
  [ "${n:-0}" -ge 1 ] || { echo "no file helper was seen during the transfers: the search is too slow to see short processes"; return 0; }
  grep -qE '^helper-seen [0-9]+ helper-matches 0$' <<<"$out" || { echo "a file helper has a variable of the environment"; return 0; }
  grep -qE '^root-matches 0 *$' <<<"$out" || { echo "processes of root have a variable of the environment: $(grep root-matches <<<"$out")"; return 0; }
}

# --- the node as an older build --------------------------------------------
# A drop-in of systemd in /run starts another binary with the unit's own
# arguments. It is gone after the stage, and the helper's final proof checks the
# unit and the binary it installed.
e2e4_dropin() { printf '/run/systemd/system/%s.service.d\n' "$_e2e_node_service"; }
e2e4_old_binary() { printf '%s-old\n' "$_e2e_node_binary_path"; }

# e2e4_old_exec NEW OLD [KNOWN] < UNIT prints a drop-in with the unit's ExecStart on
# OLD. With KNOWN, a file of the flag names OLD lists in its -h output (one per
# line, without the dash), it leaves out every flag of the unit OLD does not know
# (a node refuses an unknown flag and exits at once: the flags added since the
# commit OLD is built from), each on a line of its own in the unit, and names them
# on stderr. Without KNOWN nothing is left out.
e2e4_old_exec() {
  echo "[Service]"
  echo "ExecStart="
  awk -v new="$1" -v old="$2" -v kf="${3:-}" '
    BEGIN { if (kf != "") { while ((getline l < kf) > 0) known[l] = 1; close(kf); have = 1 } }
    /^ExecStart=/ { on = 1; i = index($0, new); if (!i) exit 1; $0 = substr($0, 1, i - 1) old substr($0, i + length(new)); done = 1 }
    on && have && match($0, /^[ \t]*-[A-Za-z0-9._-]+/) {
      name = substr($0, RSTART, RLENGTH); sub(/^[ \t]*-/, "", name)
      if (!(name in known)) { print "dropped from the older node'"'"'s command line: -" name > "/dev/stderr"; if (!/\\$/) on = 0; next }
    }
    on { print; if (!/\\$/) on = 0 }
    END { exit !done }'
}

# e2e4_old_flags prints the flag names E2E_OLD_NODE lists in -h (the flag package
# prints "  -name type" for each), one per line.
e2e4_old_flags() {
  # -h ends with a non-zero status (the node reports flag.ErrHelp as an error):
  # under pipefail that must not end the stage, the usage text is what we want.
  { "$E2E_OLD_NODE" -h 2>&1 || true; } | sed -n 's/^[ \t]*-\([A-Za-z0-9._-][A-Za-z0-9._-]*\).*/\1/p'
}

# e2e4_dropin_old puts the older build and the drop-in that runs it in place,
# with only the flags the older build lists in -h.
e2e4_dropin_old() {
  local d unit=$work/p4/unit.dropin
  d=$(e2e4_dropin)
  e2e_priv install -o root -g root -m 0755 "$E2E_OLD_NODE" "$(e2e4_old_binary)" || e2e_fail "install the older node"
  e2e4_old_flags >"$work/p4/old-flags" 2>/dev/null
  [ -s "$work/p4/old-flags" ] || e2e_fail "the older node lists no flags in -h"
  e2e_priv cat "$_e2e_node_unit_path" | e2e4_old_exec "$_e2e_node_binary_path" "$(e2e4_old_binary)" "$work/p4/old-flags" >"$unit" ||
    e2e_fail "the node's unit has no ExecStart with $_e2e_node_binary_path"
  e2e_priv mkdir -p "$d"
  e2e_priv install -o root -g root -m 0644 "$unit" "$d/e2e-old.conf" || e2e_fail "install the drop-in"
}

e2e4_node_becomes() { # old|this: kills the node process and starts the other build
  e2e4_node_kill9
  if [ "$1" = old ]; then
    e2e4_dropin_old
  else
    e2e4_dropin_remove || e2e_fail "remove the drop-in"
  fi
  e2e_priv systemctl daemon-reload || e2e_fail "daemon-reload"
  e2e_priv systemctl start "$_e2e_node_service.service" || e2e_fail "start the node as $1 build: $(e4_journal 3)"
  e2e3_node_pin || e2e_fail "identify the node's unit as $1 build: $(e4_journal 5)"
  echo "the node process runs as $1 build"
}
# e2e4_old_refuses SINCE: the older build, started while a VM of this build runs,
# refuses at its start: it ends with the refusal docs/node.md ("Rolling back")
# quotes for the VM ($id of the stage) in its journal since SINCE (unix seconds),
# and its unit is not active. Nothing else is proof: a node that started would
# be a node that may touch the VM.
e2e4_old_refused() { # ID SINCE
  e2e_priv journalctl -u "$_e2e_node_service" -o cat --no-pager --since "@$2" 2>/dev/null |
    grep -F "corrupt vm $1 (manifest: storage: vm $1: schemaVersion 2, want 1) has a retained jail reservation" >/dev/null &&
    [ "$(e2e4_node_prop ActiveState)" != active ]
}
# e2e4_vmdir_digest ID prints one digest of the VM's directory: every entry's
# path, type, mode, owner and inode, and the bytes of every JSON file (vm.json
# among them). The disk and the console log change while the guest runs: their
# bytes are not in it, their inodes are.
e2e4_vmdir_digest() {
  e2e_priv python3 -I - "$_e2e_node_data_dir/vms/$1" <<'PY'
import hashlib, os, stat, sys
root = sys.argv[1]
if not os.path.isdir(root):
    sys.exit("no vm directory")
h = hashlib.sha256()
for dirpath, dirs, files in os.walk(root):
    dirs.sort()
    for name in sorted(dirs + files):
        p = os.path.join(dirpath, name)
        st = os.lstat(p)
        h.update(f"{os.path.relpath(p, root)}\0{stat.S_IFMT(st.st_mode)}\0{stat.S_IMODE(st.st_mode)}\0{st.st_uid}\0{st.st_ino}\n".encode())
        if stat.S_ISREG(st.st_mode) and name.endswith(".json"):
            with open(p, "rb") as f:
                h.update(hashlib.sha256(f.read()).digest())
print(h.hexdigest())
PY
}
e2e4_vmjson_sum() { e2e_priv sha256sum "$_e2e_node_data_dir/vms/$1/vm.json" | cut -d' ' -f1; }
e2e4_vmjson_schema() { e2e_priv python3 -I -c 'import json, sys; print(json.load(open(sys.argv[1]))["schemaVersion"])' "$_e2e_node_data_dir/vms/$1/vm.json"; }
# e2e4_live_v2 prints the VMs of node a whose vm.json is version 2: a QEMU of this
# build may run for them, and an older node refuses to start beside them.
e2e4_live_v2() {
  e2e_priv python3 -I - "$_e2e_node_data_dir/vms" <<'PY'
import json, os, sys
d = sys.argv[1]
for name in sorted(os.listdir(d)) if os.path.isdir(d) else []:
    try:
        with open(os.path.join(d, name, "vm.json")) as f:
            if json.load(f).get("schemaVersion") == 2:
                print(name)
    except (OSError, ValueError):
        pass
PY
}
# e2e4_deletion_released ID: the sandbox's latest deletion released its
# reservation (every node step done; the operation completes only after a later
# collector round, so "completed" is not waited for) and the row holds none.
e2e4_deletion_released() {
  [ "$(e2e2_sql "SELECT count(*) FROM public.deletion_operations d JOIN public.sandboxes s ON s.id = d.target_id
      WHERE d.kind = 'sandbox' AND d.target_id = :'id' AND d.released_at IS NOT NULL
        AND d.requested_at = (SELECT max(requested_at) FROM public.deletion_operations WHERE kind = 'sandbox' AND target_id = :'id')
        AND s.reserved_vcpus = 0 AND s.reserved_memory_mib = 0 AND s.reserved_disk_gib = 0" -v id="$1")" = 1 ]
}
e2e4_deletion_state() { # ID: "status/held|released" of the latest deletion, for a failure
  e2e2_sql "SELECT coalesce((SELECT status || '/' || CASE WHEN released_at IS NULL THEN 'held' ELSE 'released' END
      FROM public.deletion_operations WHERE kind = 'sandbox' AND target_id = :'id' ORDER BY requested_at DESC LIMIT 1), 'no deletion')" -v id="$1"
}
e2e4_qemu_gone() { [ "$(e2e4_proc_start "$1")" != "$2" ]; } # PID START_TICKS
e2e4_proc_start() { e2e_priv awk '{ print $22 }' "/proc/$1/stat" 2>/dev/null; }
e2e4_nodehub_connects() { grep -c '"msg":"node connected"' "$work/logs/server-nodehub.log" 2>/dev/null || true; }

e4_journal() { e2e_priv journalctl -u "$_e2e_node_service" -o cat --no-pager -n "$1" 2>/dev/null | e2e_redact | cut -c1-300 | tr '\n' '|'; }
e2e4_dropin_remove() {
  local d
  d=$(e2e4_dropin)
  e2e_priv rm -f "$d/e2e-old.conf" "$(e2e4_old_binary)" || return 1
  e2e_priv test ! -d "$d" || e2e_priv rmdir "$d"
}
e2e4_old_node_undo() {
  if e2e_priv test -e "$(e2e4_dropin)/e2e-old.conf"; then
    echo "putting this build of the node back"
    e2e_priv systemctl stop "$_e2e_node_service.service" || true
    e2e4_dropin_remove || echo "the drop-in was not removed"
    e2e_priv systemctl daemon-reload || true
  fi
  e2e3_node_restore
}

e2e4_events() { # ID TYPE
  e2e2_sql "SELECT count(*) FROM public.sandbox_events WHERE sandbox_id=:'id' AND type=:'t'" -v id="$1" -v t="$2"
}
e2e4_event_seen() { [ "$(e2e4_events "$1" "$2")" -ge 1 ]; }
e2e4_vars_back() { (e2e4_vars_in "$1" "$2" "$3" there "back") 2>/dev/null; }
e2e4_revision() { e2e2_sql "SELECT environment_revision FROM public.sandboxes WHERE id=:'id'" -v id="$1"; }

stage_p4_env_old_node() {
  e2e4_stage "env-old-node"
  trap 'e2e4_probes_stop; e2e4_old_node_undo; e2e3_roles_restore' EXIT
  local id t t0 pid0 pid1 ready killed window rev boots dig0 sum0 ticks conns since
  e2e4_need_feature a environment
  [ -n "${E2E_OLD_NODE:-}" ] && [ -x "$E2E_OLD_NODE" ] ||
    e2e_fail "E2E_OLD_NODE is not the path of an older bbraft-node (one built before the environment feature)"
  # That it is older is shown, not assumed, before anything depends on it. An
  # older node starts only beside no VM booted by this build (docs/node.md,
  # "Rolling back").
  t=$(e2e4_live_v2) || e2e_fail "read node a's VM records"
  [ -z "$t" ] || e2e_fail "VMs booted by this build run on node a ($t): the older build would refuse to start"
  e2e4_node_becomes old
  e2e2_poll 120 e2e4_lacks_feature a environment ||
    e2e_fail "120s after its start with E2E_OLD_NODE the node still reports environment: that build has the feature, or it did not connect ($(e4_journal 3))"
  echo "the older build connects and reports: $(e2e4_features a)"
  e2e4_node_becomes this
  e2e2_poll 120 e2e4_has_feature a environment || e2e_fail "this build of the node did not report environment within 120s"

  e2e4_env_make "$api_key" one
  printf '{"type":"small","ttlSeconds":7200,"environment":"e2e-one"}' >"$work/p4/create.json"
  id=$(e2e4_new "$api_key" env-old "$work/p4/create.json")
  e2e4_up "$api_key" "$id" "$(e2e2_node_id a)"
  e2e4_kit "$api_key" "$id"
  e2e4_env_there "$api_key" "$id" one "before the fence"
  rev=$(e2e4_revision "$id")
  e2e4_probes_new
  e2e4_vm_watch "$id"
  e2e4_vm_until 10 "the node's record of $id" "pid > 0"
  pid0=$(e2e4_vm_get pid)
  # The node hears nothing from the server and fences its VM (60 s by default with
  # an object store). The lifecycle role is down too, so that it can't see an
  # unreachable node and move the sandbox.
  t0=$(e2e4_ms)
  e2e4_role_kill9 lifecycle
  e2e4_role_kill9 nodehub
  e2e4_vm_until 150 "the node fences $id" "fenced >= $t0 && pid == 0"
  echo "server roles nodehub and lifecycle killed; the node fenced $id after $((($(e2e4_vm_get fenced) - t0) / 1000)) s"
  e2e3_role_start nodehub
  e2e2_poll 60 e2e3_roles_up || e2e_fail "the nodehub role did not come back within 60s"
  sleep 5 # the node dials again
  t0=$(e2e4_ms)
  e2e3_role_start lifecycle
  # The server restarts the VM with its ingress held. It must not get to the
  # environment, so the row is locked from the moment QEMU runs.
  e2e4_vm_until 240 "the fenced VM boots again" "pid > 0 && pid != $pid0"
  e2e4_row_lock "$id"
  pid1=$(e2e4_vm_get pid)
  e2e4_vm_until 100 "the VM is READY again" "ready >= $t0"
  e2e4_row_release "$E2E4_HOLD_SECONDS"
  ready=$(e2e4_vm_get ready)
  e2e4_role_kill9 lifecycle
  killed=$(e2e4_ms)
  window=$(e2e4_window "$ready")
  [ $((killed - ready)) -lt "$window" ] || e2e_fail "the lifecycle role died $((killed - ready)) ms after READY, after the window of $window ms: it may have begun the environment"
  e2e4_vm_is 'held == "held"' || e2e_fail "the restarted VM is not held: the stage does not test the fault"
  [ "$(e2e4_revision "$id")" = "$rev" ] || e2e_fail "the environment was begun before the lifecycle role died"
  echo "the VM is READY again and held; lifecycle killed $((killed - ready)) ms after READY, window $window ms; revision still $rev"

  # The older build can't take over a VM booted with a versioned machine type. It
  # must refuse at its start and touch nothing: not the QEMU, not the VM's
  # directory, not vm.json. The lifecycle role stays down meanwhile, so the
  # server changes nothing either.
  [ "$(e2e4_vmjson_schema "$id")" = 2 ] || e2e_fail "the running VM's vm.json is not version 2: an older node could rewrite it"
  dig0=$(e2e4_vmdir_digest "$id") || e2e_fail "digest of the VM's directory"
  sum0=$(e2e4_vmjson_sum "$id") || e2e_fail "digest of vm.json"
  ticks=$(e2e4_proc_start "$pid1")
  [ -n "$ticks" ] || e2e_fail "the VM's QEMU $pid1 is not running before the older build starts"
  conns=$(e2e4_nodehub_connects)
  e2e4_node_kill9
  e2e4_dropin_old
  e2e_priv systemctl daemon-reload || e2e_fail "daemon-reload"
  since=$(date +%s)
  e2e_priv systemctl start "$_e2e_node_service.service" || true # it starts, then refuses
  e2e2_poll 60 e2e4_old_refused "$id" "$since" ||
    e2e_fail "60s after its start the older build did not refuse with the documented message and stop ($(e4_journal 3); unit $(e2e4_node_prop ActiveState))"
  echo "the older build refused at its start: $(e2e_priv journalctl -u "$_e2e_node_service" -o cat --no-pager --since "@$since" 2>/dev/null |
    grep -F -m1 "corrupt vm $id" | cut -c1-200 | e2e_redact)"
  # The unit would start it again in a few seconds, to refuse again: stop it
  # (and reset-failed, as after a kill, so those restarts are not counted).
  e2e_priv systemctl stop "$_e2e_node_service.service" || e2e_fail "stop the refusing older build"
  e2e_priv systemctl reset-failed "$_e2e_node_service.service" 2>/dev/null || true
  [ "$(e2e4_nodehub_connects)" = "$conns" ] || e2e_fail "the older build connected to the server: it may have acted on the VM"
  [ "$(e2e4_proc_start "$pid1")" = "$ticks" ] || e2e_fail "the VM's QEMU $pid1 did not survive the older build untouched"
  [ "$(e2e4_vmdir_digest "$id")" = "$dig0" ] || e2e_fail "the older build changed the VM's directory"
  [ "$(e2e4_vmjson_sum "$id")" = "$sum0" ] || e2e_fail "the older build changed vm.json"
  echo "the older build left the QEMU ($pid1), the VM's directory and vm.json as they were, and never connected"

  # This build again: it takes the same QEMU over, and the restart of the fenced
  # VM the dead lifecycle process left goes on when that role comes back.
  e2e4_dropin_remove || e2e_fail "remove the drop-in"
  e2e_priv systemctl daemon-reload || e2e_fail "daemon-reload"
  e2e4_node_start
  echo "the node process runs as this build"
  e2e2_poll 120 e2e4_has_feature a environment || e2e_fail "this build of the node did not report environment within 120s"
  [ "$(e2e4_proc_start "$pid1")" = "$ticks" ] || e2e_fail "this build replaced the VM's QEMU $pid1"
  e2e4_vm_until 30 "this build adopts the VM" "pid == $pid1"
  e2e3_role_start lifecycle
  e2e2_poll 180 e2e4_event_seen "$id" sandbox.fence_resumed ||
    e2e_fail "180s after this build came back the restart of the fenced VM is not finished (state $(e4_state_of "$id"))"
  e2e4_up "$api_key" "$id"
  e2e4_env_there "$api_key" "$id" one "at the end"
  e2e4_vars_ssh "$api_key" "$id" one there "at the end"
  [ "$(e2e4_vm_get pid)" = "$pid1" ] || e2e_fail "the VM was restarted on the way"
  boots=$(e2e4_boots "$api_key" "$id")
  [ "$boots" = 2 ] || e2e_fail "$boots boots, want 2: the create and the restart after the fence"
  echo "this build took the same QEMU over and finished the restart: variables and files in a command and over SSH, 2 boots"
  e2e4_probes_stop
  # The delete's --wait returns once the deletion released the reservation, so
  # the proof needs no wait of its own: a short one covers the database read.
  e2e2_delete "$id"
  e2e2_poll 10 e2e4_deletion_released "$id" ||
    e2e_fail "the deletion of $id returned but did not release (deletion $(e2e4_deletion_state "$id"); holders:$(e2e4_holders_query 2>&1 | e2e4_holders_format))"
  e2e2_poll 60 e2e4_qemu_gone "$pid1" "$ticks" || e2e_fail "the VM's QEMU $pid1 still runs after the deletion"
  echo "deleted: the operation completed, no reservation and no QEMU left"
  e2e_pass
}

# ---------------------------------------------------------------------------
# env-restart.
# ---------------------------------------------------------------------------
E2E4_BOOTED=0 # boots of the sandbox so far

# e2e4_after KEY ID WHAT MIN MAX: the environment is there, and the sandbox booted
# MIN to MAX times since the last check.
e2e4_after() {
  local n
  e2e4_env_there "$1" "$2" one "$3"
  n=$(($(e2e4_boots "$1" "$2") - E2E4_BOOTED))
  E2E4_BOOTED=$((E2E4_BOOTED + n))
  [ "$n" -ge "$4" ] && [ "$n" -le "$5" ] || e2e_fail "$3: $n boots, want $4 to $5"
  echo "$3: environment there, boots: $n"
}

# e2e4_stopped ID [KEY]: stops the sandbox with the key of its account (the main
# one unless KEY is given) and waits for it to be archived.
e2e4_stopped() { BBRAFT_API_KEY=${2:-$api_key} e2e_ok "$B" stop "$1" --json; e2e2_wait_stopped "$1"; }

# e2e4_kill_in_start ID booting|ready kills the lifecycle role in the middle of a
# resume: while the guest boots, or after READY and before the environment.
e2e4_kill_in_start() {
  local id=$1 when=$2 t0 killed ready window pids
  e2e4_stopped "$id"
  e2e4_probes_new
  e2e4_vm_watch "$id"
  t0=$(e2e4_ms)
  e2e4_resume "$api_key" "$id" "$work/p4/empty.json"
  e2e4_vm_until 240 "QEMU runs" "pid > 0 && ready < $t0"
  if [ "$when" = ready ]; then
    e2e4_row_lock "$id"
    e2e4_vm_until 100 "READY" "ready >= $t0"
    e2e4_row_release "$E2E4_HOLD_SECONDS"
  fi
  e2e4_role_kill9 lifecycle
  killed=$(e2e4_ms)
  if [ "$when" = ready ]; then
    ready=$(e2e4_vm_get ready)
    window=$(e2e4_window "$ready")
    [ $((killed - ready)) -lt "$window" ] || e2e_fail "the kill came after the window of $window ms"
    echo "lifecycle killed $((killed - ready)) ms after READY; window $window ms"
  else
    ! e2e4_vm_is "ready >= $t0 && ready <= $killed" || e2e_fail "the VM was READY before the lifecycle role died: the kill came too late to test a boot"
    echo "lifecycle killed $((killed - t0)) ms after the resume, before READY"
  fi
  e2e3_role_start lifecycle
  e2e4_up "$api_key" "$id"
  pids=$(e2e4_vm_pids "$t0")
  e2e4_probes_stop
  case $when in
    ready)
      [ "$pids" = 1 ] || e2e_fail "killed after READY: $pids QEMU processes for one start, want 1"
      e2e4_after "$api_key" "$id" "lifecycle killed after READY ($pids QEMU process)" 1 1
      ;;
    *)
      [ "$pids" -ge 1 ] && [ "$pids" -le 2 ] || e2e_fail "killed during the boot: $pids QEMU processes for one start, want at most 2"
      e2e4_after "$api_key" "$id" "lifecycle killed during the boot ($pids QEMU processes)" 1 2
      ;;
  esac
}

stage_p4_env_restart() {
  e2e4_stage "env-restart"
  trap 'e2e4_probes_stop; e2e3_roles_restore; e2e3_node_restore; e2e2_nodeb_stop >/dev/null 2>&1 || true' EXIT
  local id a b
  a=$(e2e2_node_id a) b=$(e2e2_node_id b)
  e2e4_need_feature a environment
  e2e4_env_make "$api_key" one
  printf '{}' >"$work/p4/empty.json"
  printf '{"type":"small","ttlSeconds":7200,"environment":"e2e-one"}' >"$work/p4/create.json"
  id=$(e2e4_new "$api_key" env-restart "$work/p4/create.json")
  e2e4_up "$api_key" "$id" "$a"
  e2e4_kit "$api_key" "$id"
  e2e4_after "$api_key" "$id" "create" 1 1

  e2e4_stopped "$id"
  e2e4_resume "$api_key" "$id" "$work/p4/empty.json"
  e2e4_up "$api_key" "$id" "$a"
  e2e4_vars_ssh "$api_key" "$id" one there "stop and resume"
  e2e4_after "$api_key" "$id" "stop and resume" 1 1

  e2e4_node_kill9
  e2e4_node_start
  e2e4_up "$api_key" "$id" "$a"
  e2e4_vars_ssh "$api_key" "$id" one there "node process killed"
  e2e4_after "$api_key" "$id" "node process killed while it runs" 0 0

  e2e4_stopped "$id"
  e2e4_resume "$api_key" "$id" "$work/p4/empty.json"
  e2e4_role_kill9 api
  e2e4_role_start api
  e2e4_up "$api_key" "$id" "$a"
  e2e4_after "$api_key" "$id" "api killed during a resume" 1 1

  e2e4_kill_in_start "$id" ready
  e2e4_vars_ssh "$api_key" "$id" one there "lifecycle killed after READY"
  e2e4_kill_in_start "$id" booting

  # The other node last: node a is down meanwhile.
  e2e4_stopped "$id"
  e2e4_nodeb_up
  e2e4_need_feature b environment
  e2e_priv systemctl stop "$_e2e_node_service.service" || e2e_fail "stop node a"
  e2e2_poll 150 e2e2_node_stale "$a" || e2e_fail "node a was not marked stale within 150s of its stop"
  e2e4_resume "$api_key" "$id" "$work/p4/empty.json"
  e2e4_up "$api_key" "$id" "$b"
  e2e4_after "$api_key" "$id" "resume on the other node" 1 1
  e2e3_node_restore
  e2e2_poll 120 e2e4_node_seen || e2e_fail "node a did not register again within 120s"
  e2e2_delete "$id"
  e2e4_nodeb_down
  e2e_pass
}

# ---------------------------------------------------------------------------
# monitor.
# ---------------------------------------------------------------------------
e2e4_sample() { # ID EXPRESSION: of the stored sample
  e2e2_sql "SELECT $2 FROM public.process_samples WHERE sandbox_id=:'id'" -v id="$1"
}
e2e4_sample_many() { [ "$(e2e4_sample "$1" "(processes_total >= $E2E4_MANY)::text")" = true ]; }

stage_p4_monitor() {
  e2e4_stage "monitor"
  local id off t0 ms code n pid
  e2e4_need_feature a processes
  printf '{"type":"small","ttlSeconds":7200,"noEnv":true}' >"$work/p4/create.json"
  id=$(e2e4_new "$api_key" monitor-on "$work/p4/create.json")
  printf '{"type":"small","ttlSeconds":7200,"noEnv":true,"monitoring":false}' >"$work/p4/create.json"
  off=$(e2e4_new "$api_key" monitor-off "$work/p4/create.json")
  e2e4_up "$api_key" "$id"
  e2e4_up "$api_key" "$off"
  e2e4_kit "$api_key" "$id"
  e2e4_monitoring "$api_key" "$id" true "a running sandbox"
  echo "live list: $(jq -c '{live, total, listed: (.processes | length)}' "$work/secrets/processes.body")"
  # The same through the recording proxy, for the check against the API document.
  code=$(e2e3_curl processes "$BBRAFT_API_URL/api/v1/sandboxes/$id/processes" "header = \"Authorization: Bearer $api_key\"")
  [ "$code" = 200 ] || e2e_fail "the process list through the proxy: HTTP $code"

  e2e4_in "$api_key" "$id" sudo systemd-run --unit=e2e-many --uid=user --property=TasksMax=infinity \
    python3 "$E2E4_GUEST_TOOL" many --ready /home/user/e2e-many.ready "$E2E4_MANY" "$E2E4_MANY_NAME" 900 >/dev/null
  e2e2_poll 120 e2e4_in_ok "$api_key" "$id" test -s /home/user/e2e-many.ready || e2e_fail "the $E2E4_MANY processes were not started within 120s"
  t0=$(e2e4_ms)
  e2e4_call "$api_key" 200 processes GET "/sandboxes/$id/processes"
  ms=$(($(e2e4_ms) - t0))
  jq -e --argjson n "$E2E4_MANY" '.live and .total >= $n and (.processes | length) == 500
    and ([.processes[].command | length] | max) == 1000 and ([.processes[].command | startswith("e2e-long-name-")] | any)' \
    "$work/secrets/processes.body" >/dev/null ||
    e2e_fail "live list with $E2E4_MANY processes: $(jq -c '{live, total, listed: (.processes | length), longest: ([.processes[].command | length] | max)}' "$work/secrets/processes.body")"
  echo "live list with $E2E4_MANY processes of $E2E4_MANY_NAME characters: total $(jq .total "$work/secrets/processes.body"), 500 listed, the longest command 1000 characters, $(stat -c %s "$work/secrets/processes.body") bytes in $ms ms"
  e2e2_poll 100 e2e4_sample_many "$id" ||
    e2e_fail "no sample with $E2E4_MANY processes within 100s (three polls): the node's SandboxStats does not get through (last total: $(e2e4_sample "$id" processes_total))"
  n=$(e2e4_sample "$id" "jsonb_array_length(processes) || ':' || (SELECT max(length(p->>'cmd')) FROM jsonb_array_elements(processes) p)")
  [[ $n =~ ^([0-9]+):([0-9]+)$ ]] && [ "${BASH_REMATCH[1]}" -le 12 ] && [ "${BASH_REMATCH[1]}" -ge 1 ] && [ "${BASH_REMATCH[2]}" -le 120 ] ||
    e2e_fail "the stored sample has processes:longest command '$n', want at most 12:120"
  echo "SandboxStats with $E2E4_MANY processes: sample stored, total $(e2e4_sample "$id" processes_total), processes:longest command $n"

  # Monitoring off, while the other sandbox's sample shows that the node is polled.
  printf '{"command":"echo e2e-unmonitored","timeoutSeconds":20}' >"$work/p4/cmd.json"
  e2e4_call "$api_key" 200 off-sync POST "/sandboxes/$off/commands" "$work/p4/cmd.json"
  printf '{"command":"echo e2e-unmonitored; sleep 2","detached":true}' >"$work/p4/cmd.json"
  e2e4_call "$api_key" 200 off-detached POST "/sandboxes/$off/commands" "$work/p4/cmd.json"
  pid=$(jq -r '.processId // empty' "$work/secrets/off-detached.body")
  e2e4_call "$api_key" 200 off-status GET "/sandboxes/$off/commands/$pid"
  e2e4_monitoring "$api_key" "$off" false "monitoring off"
  code=$(e2e4_api off-history GET "/sandboxes/$off/command-history")
  [ "$code" = 409 ] && jq -e '.code == "monitoring_off"' "$work/secrets/off-history.body" >/dev/null ||
    e2e_fail "monitoring off: the history answers HTTP $code, want 409 monitoring_off"
  e2e4_off_keeps "$off" "while it runs" "captured OR command <> ''"

  e2e4_stopped "$id"
  e2e4_stopped "$off"
  e2e4_call "$api_key" 200 processes GET "/sandboxes/$id/processes"
  jq -e --argjson n "$E2E4_MANY" '.live == false and .sampledAt != null and .total >= $n
    and (.processes | length) >= 1 and (.processes | length) <= 12 and ([.processes[].command | length] | max) <= 120' \
    "$work/secrets/processes.body" >/dev/null ||
    e2e_fail "the last sample of the stopped sandbox: $(jq -c '{live, sampledAt, total, listed: (.processes | length)}' "$work/secrets/processes.body")"
  echo "stopped: $(jq -c '{live, total, listed: (.processes | length)}' "$work/secrets/processes.body") is the last sample"
  e2e4_off_keeps "$off" "after its stop" true
  # A stopped sandbox answers every status as not ready; the row is gone, which
  # the resume shows: the old process id is then unknown.
  code=$(e2e4_api off-status GET "/sandboxes/$off/commands/$pid")
  [ "$code" = 409 ] && jq -e '.code == "sandbox_not_ready"' "$work/secrets/off-status.body" >/dev/null ||
    e2e_fail "monitoring off: the status of a command of the stopped sandbox answers HTTP $code, want 409 sandbox_not_ready"
  printf '{}' >"$work/p4/empty.json"
  e2e4_resume "$api_key" "$off" "$work/p4/empty.json"
  e2e4_up "$api_key" "$off"
  code=$(e2e4_api off-status GET "/sandboxes/$off/commands/$pid")
  [ "$code" = 404 ] || e2e_fail "monitoring off: after the resume the status of the old process id answers HTTP $code, want 404"
  e2e4_off_keeps "$off" "after its resume" true
  echo "monitoring off: 409 for the list and the history, no sample, no command text or output; stopped: 409 sandbox_not_ready for a status, no command row; resumed: 404 for the old process id, still no row"
  e2e2_delete "$id"
  e2e2_delete "$off"
  e2e_pass
}

e2e4_off_keeps() { # ID WHEN SQL_CONDITION: no sample, no output, and no command row that matches
  local n
  n=$(e2e2_sql "SELECT (SELECT count(*) FROM public.process_samples WHERE sandbox_id=:'id')
    || ':' || (SELECT count(*) FROM public.command_output_segments WHERE sandbox_id=:'id')
    || ':' || (SELECT count(*) FROM public.command_records WHERE sandbox_id=:'id' AND ($3))" -v id="$1")
  [ "$n" = 0:0:0 ] || e2e_fail "monitoring off, $2: samples:output segments:command rows $n, want 0:0:0"
}

# ---------------------------------------------------------------------------
# copy-process-ids. Nothing here looks at the ids themselves, and no check but
# those of the six commands depends on how the server numbers them, so the stage
# fails on a server with the old numbering for that reason alone.
# ---------------------------------------------------------------------------
# e2e4_ran_text N prints a command that writes a line with the boot id of the
# sandbox it runs in, to its output and to a file.
e2e4_ran_text() { printf 'echo "ran-%s $(cat /proc/sys/kernel/random/boot_id)" | tee -a /home/user/e2e-ran-%s.txt; sync' "$1" "$1"; }

e2e4_detached() { # KEY ID N: prints the status; the answer stays in secrets/ran.body
  jq -n --arg c "$(e2e4_ran_text "$3")" '{command: $c, detached: true}' >"$work/p4/ran.json"
  E2E4_KEY=$1 e2e4_api ran POST "/sandboxes/$2/commands" "$work/p4/ran.json"
}

# e2e4_exited KEY ID PID waits for a detached command and leaves its status answer
# in secrets/ran-status.body.
e2e4_exited() {
  local i code
  for ((i = 0; i < 60; i++)); do
    code=$(E2E4_KEY=$1 e2e4_api ran-status GET "/sandboxes/$2/commands/$3")
    if [ "$code" = 200 ] && jq -e '.status == "exited"' "$work/secrets/ran-status.body" >/dev/null; then return 0; fi
    sleep 0.5
  done
  return 1
}

# e2e4_copy_verdict CODE STDOUT FILE N BOOT SOURCE_BOOT prints what is wrong with
# the first detached command of a copy, or nothing. FILE is what the sandbox has in
# the file the command writes.
e2e4_copy_verdict() {
  local code=$1 stdout=$2 file=$3 want="ran-$4 $5" source="ran-$4 $6"
  [ "$code" = 200 ] || { echo "HTTP $code"; return 0; }
  [ "$stdout" != "$source" ] || { echo "answered with the output of the source's command"; return 0; }
  [ "$stdout" = "$want" ] || { echo "its output is '${stdout:0:80}'"; return 0; }
  grep -qxF -- "$want" <<<"$file" || echo "it wrote nothing to its file"
}

e2e4_copy_case() { # KEY ID WAY TEXT N SOURCE_BOOT: adds a line to p4/copies.bad when wrong
  local key=$1 id=$2 way=$3 text=$4 n=$5 source=$6 boot code pid="-" stdout="" file="" wrong
  e2e4_up "$key" "$id"
  boot=$(e2e4_in "$key" "$id" cat /proc/sys/kernel/random/boot_id)
  [ "$boot" != "$source" ] || e2e_fail "$way: the copy has the source's boot id"
  code=$(e2e4_detached "$key" "$id" "$n")
  if [ "$code" = 200 ]; then
    pid=$(jq -r '.processId // empty' "$work/secrets/ran.body")
    if e2e4_exited "$key" "$id" "$pid"; then stdout=$(jq -r '.stdout' "$work/secrets/ran-status.body"); else stdout="not finished within 30s"; fi
    file=$(e2e4_in "$key" "$id" bash -c "cat /home/user/e2e-ran-$n.txt 2>/dev/null || true")
  fi
  wrong=$(e2e4_copy_verdict "$code" "$stdout" "$file" "$n" "$boot" "$source")
  printf '  %-15s %-9s HTTP %s, processId %s: %s\n' "$way" "$text" "$code" "$pid" "${wrong:-ran here, own output and file}"
  [ -z "$wrong" ] || printf '%s with %s text: %s\n' "$way" "$text" "$wrong" >>"$work/p4/copies.bad"
}

stage_p4_copy_process_ids() {
  e2e4_stage "copy-process-ids"
  trap 'e2e3_quota_sweep || true' EXIT
  local src boot n code id text pid share saved=e2e-ids-src
  rm -f "$work/p4/copies.bad"
  printf '{"type":"small","ttlSeconds":7200,"noEnv":true}' >"$work/p4/create.json"
  src=$(e2e4_new "$api_key" ids-source "$work/p4/create.json")
  e2e4_up "$api_key" "$src"
  boot=$(e2e4_in "$api_key" "$src" cat /proc/sys/kernel/random/boot_id)
  for n in 1 2 3; do
    code=$(e2e4_detached "$api_key" "$src" "$n")
    [ "$code" = 200 ] || e2e_fail "detached command $n of the source: HTTP $code"
    pid=$(jq -r '.processId // empty' "$work/secrets/ran.body")
    e2e4_exited "$api_key" "$src" "$pid" || e2e_fail "detached command $n of the source did not exit within 30s"
    [ "$(jq -r '.stdout' "$work/secrets/ran-status.body")" = "ran-$n $boot" ] || e2e_fail "detached command $n of the source has another output"
  done
  e2e4_in "$api_key" "$src" sync >/dev/null
  e2e3_save "$src" "$saved"
  share=$(e2e4_share_code "$saved")
  echo "the source ran 3 detached commands; each copy now starts its first:"
  # The same text is that of the source's first command, whose id a copy with the
  # old numbering uses again.
  for text in new:new same:1; do
    n=${text#*:} text=${text%:*}
    printf '{"type":"small","ttlSeconds":7200}' >"$work/p4/fork.json"
    e2e4_call "$api_key" 202 ids-fork POST "/sandboxes/$src/fork" "$work/p4/fork.json"
    id=$(e2e4_new_id ids-fork "$api_key") || e2e_fail "the fork answered no bx_ id"
    e2e4_copy_case "$api_key" "$id" fork "$text" "$n" "$boot"
    e2e2_delete "$id"
    printf '{"from":"%s","type":"small","ttlSeconds":7200,"noEnv":true}' "$saved" >"$work/p4/create.json"
    id=$(e2e4_new "$api_key" ids-saved "$work/p4/create.json")
    e2e4_copy_case "$api_key" "$id" "saved snapshot" "$text" "$n" "$boot"
    e2e2_delete "$id"
    e2e4_from_share "$share" "$work/secrets/share-create.json"
    id=$(e2e4_new "$quota_key" ids-share "$work/secrets/share-create.json")
    e2e4_copy_case "$quota_key" "$id" "share code" "$text" "$n" "$boot"
    e2e4_remove "$quota_key" "$id"
  done
  e2e2_delete "$src"
  [ ! -s "$work/p4/copies.bad" ] ||
    e2e_fail "$(wc -l <"$work/p4/copies.bad") of 6 first commands did not really run: $(tr '\n' ';' <"$work/p4/copies.bad")"
  echo "all 6 ran: each has the copy's boot id in its output and in its file"
  e2e_pass
}
