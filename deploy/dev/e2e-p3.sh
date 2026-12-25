#!/usr/bin/env bash
# Phase 3 end-to-end: hosted ports through the edge, the desktop, raw ports,
# SSH forwarding, guest calls, webhooks (through crashes of the server too),
# quotas, health, the per-IP limit and the disk of a failed VM, against real VMs.
#
# Run it from the repository root, only on a THROWAWAY KVM host: it installs a
# node (the bbraft_node Ansible role) under systemd, edits nftables and
# net.ipv4.ip_forward, and removes everything again.
#
#   BBRAFT_TEST_DATABASE_URL=postgres://... bash deploy/dev/e2e-p3.sh
#
# The vite and acme stages need pebble and Vite, which deploy/dev/e2e-p3-prep.sh
# installs and pins (BBRAFT_TEST_PEBBLE_DIR, BBRAFT_TEST_VITE_VERSION,
# BBRAFT_TEST_VITE_CACHE); run the script through it:
#
#   BBRAFT_TEST_DATABASE_URL=postgres://... bash deploy/dev/e2e-p3-prep.sh bash deploy/dev/e2e-p3.sh
#
# Needs: passwordless sudo, /dev/kvm, /dev/vhost-vsock, a Postgres role that
# may CREATE DATABASE, curl, jq, openssl, ssh, python3, garage and the Go
# toolchain; an image of version ubuntu-24.04-v2 or newer (built if absent) and
# a node with the Phase 3 features. About 60 GiB of disk are promised to guests
# and at least 30 GiB must be really free under /var/lib.
#
# Nothing leaves the host. The edge serves the made-up domain on.example.test on
# loopback with a certificate from a throwaway CA, and curl is pointed at it
# with --connect-to. The webhook receiver (deploy/dev/webhookrecv) and Garage,
# the object store of saved snapshots and restores, listen on loopback.
# deploy/dev/edgeprobe is the load and datagram client and its server in the
# sandbox; deploy/dev/wsprobe opens WebSockets. Snapshots are cut only after a
# sandbox's first start, by saves and by stops: the run does not cover periodic
# ones. The acme stage starts pebble and pebble-challtestsrv on loopback and a
# second edge whose certificate comes from them. The acme and vite stages need
# what the VM base provides (BBRAFT_TEST_PEBBLE_DIR, pebble,
# BBRAFT_TEST_VITE_VERSION and a vite cache) and FAIL, not skip, without it.
#
# The server runs as five processes, one per role: api, lifecycle, nodehub,
# edge and webhooks. Stages, each ending in one PASS or FAIL line:
#
#   set-up (a failure stops the run):
#     preflight build image helpers+baseline services node sandbox
#   features (a failure is counted and the run goes on):
#     host-private host-public host-hide rename origin-rule desktop desktop-rfb
#     raw-port raw-port-udp forward forward-reverse desktop-forward guest-calls
#     throughput concurrency webhooks webhook-rotate webhook-hydrated webhook-error
#     webhook-crash failfast quotas health ip-limit migration-rehearsal vite
#     acme kept-disk validate-api-v1-live secret-scan
#   delete-all+leaks
#
# The exit status is the number of FAIL lines (0 means E2E PASS, which is
# printed only after a teardown without leaks).
#
# Environment: E2E_OUT (default ~/.cache/bamboo-raft/p3), E2E_REUSE_IMAGE=1
# (never build the image), E2E_BREAK=<stage> (fail that stage on purpose).
#
# This script sources deploy/dev/e2e-p2.sh as a library (and through it
# e2e-p1.sh: recording proxy, validator, redaction, database and teardown) and
# deploy/dev/e2e-p1-node.sh (the node). Secrets (API keys, port tokens, the
# webhook and object-store secrets) travel in files under the 0700 secrets
# directory and in curl config files, never in argv or logs; secret-scan checks
# that no log has one.#
# Stage bounds, seconds (e2e-p3.sh). Worst case, every wait at its limit; a run takes a fraction.
# Derived by reading each stage: the sum of the time limits written in its code (polls, wait_ready,
# timeout, max-time, sleep, wait_for), 300 s for each create/start/stop/snapshot/run/delete without
# a limit of its own and 60 s for any other CLI call; helpers a stage uses are counted where they sit in
# the file; limits kept in variables were read from their definition and added by hand (see below);
# a stage with less than 120 s is raised to 120; each bound is rounded up to 60. A step with no limit
# in the code (builds, the image, the dogfood check) gets an allowance, marked *.
# By hand: health +360 (the bounce polls 60+60 and 75+165), kept-disk +300 (the store outage wait).
#   preflight 120*, build 900*, image 1800*, helpers+baseline 300*, services 300, node 420, sandbox 540
#   host-private 120, host-public 120, host-hide 120, rename 120, origin-rule 120, desktop 240, desktop-rfb 180
#   raw-port 300, raw-port-udp 240, forward 120, forward-reverse 120, desktop-forward 420, guest-calls 120, throughput 120
#   concurrency 120, webhooks 1140, webhook-rotate 1260, webhook-hydrated 780, webhook-error 1740
#   webhook-crash 480, failfast 120, quotas 300, health 540+, ip-limit 120, migration-rehearsal 120, vite 1980
#   acme 720, kept-disk 2520+, secret-scan 120, delete-all+leaks 420
#   total of the stages above: 19320 s

set -euo pipefail
set -E

E2E_OUT=${E2E_OUT:-$HOME/.cache/bamboo-raft/p3}
export E2E_OUT
e2e3_here=$(dirname -- "${BASH_SOURCE[0]}")
# shellcheck source=deploy/dev/e2e-p2.sh
E2E_P2_LIB=1 source "$e2e3_here/e2e-p2.sh"

# ---------------------------------------------------------------------------
# Constants and state.
# ---------------------------------------------------------------------------
E2E_PROC_RE='qemu-system|bbraft-server|bbraft-node|e2e-p1-proxy|e2e-p3-webhookrecv|e2e-p3-edgeprobe|garage -c|pebble'
E2E3_DOMAIN=on.example.test
E2E3_API_PORT=7710
E2E3_NODE_PORT=7701
E2E3_GATEWAY_PORT=7702
E2E3_LIMITED_API_PORT=7712      # the second api role of ip-limit
E2E3_EDGE_PORT=8443
E2E3_WEB_PORT=8000              # python3 -m http.server in the main sandbox
E2E3_GUEST_PORT=8001            # hosted from inside the sandbox
E2E3_ECHO_PORT=7000             # socat echo in the main sandbox
E2E3_SERVE_PORT=8100            # edgeprobe/serve.py on every address of the main sandbox
E2E3_SERVE_LO_PORT=8101         # and on its loopback only
E2E3_UDP_PORT=7001              # and its UDP echo
E2E3_FORWARD_PORT=18000         # bbraft forward's local end, in the client netns
E2E3_REVERSE_PORT=18001         # bbraft forward --reverse's end in the main sandbox
E2E3_CLIENT_PORT=18002          # the service it leads to, in the client netns
E2E3_REHEARSAL_PORT=18443       # the edge listener of migration-rehearsal
E2E3_RAW_RANGE=30020-30030      # node raw port pool, beside the SSH pool
E2E3_IP_LIMIT=5                 # -server.ip-rate-limit of the second api role
E2E3_QUOTA_PROFILE=e2e-tight
E2E3_STARTS_PER_MINUTE=2
E2E3_AGENT_DOWN=75              # seconds the guest agent stays stopped
E2E3_HEALTH_ROUND=20            # longer than one round of the server's health watcher (15 s)
E2E3_HUB_OUTAGE=45              # most seconds failfast may keep the node hub down
E2E3_BIG_BYTES=1073741824       # throughput: 1 GiB
E2E3_CONNECTIONS=200            # concurrency; the node allows 256 streams per VM
E2E3_SNAPSHOT_INTERVAL=86400    # no periodic snapshot falls into the run after a sandbox's first
E2E3_RENAMED=e2e-renamed        # the subdomain rename gives the main sandbox
E2E3_CLIENT_MARKER=client-side-e2e-p3
E2E3_MARKER=hosted-by-e2e-p3
E2E3_VITE_PORT=5173             # Vite's default, in the vite sandbox
E2E3_VITE_APP=/home/user/vite-app
E2E3_VITE_MARKER=vite-e2e-p3
E2E3_ACME_EDGE_PORT=8444        # the second edge, whose certificate is from pebble
E2E3_ACME_WAIT=120              # seconds from the edge's start to its first certificate
E2E3_ACME_EMAIL=admin@example.test
E2E3_CHALL_API_PORT=8055        # pebble-challtestsrv: management API
E2E3_CHALL_DNS_PORT=8053        # and its DNS server
E2E3_PEBBLE_PORT=14000          # pebble: ACME directory
E2E3_PEBBLE_MGMT_PORT=15000     # and management API
E2E3_KEPT_BALLAST_MIB=512       # kept-disk: more than the node reads ahead of a restore (256 MiB)
E2E3_KEPT_OUTAGE=300            # most seconds until a lost store fails the hydration (30 s + 2 min)
E2E3_MIN_FREE_DISK_GIB=30
E2E3_ROLES=(nodehub api lifecycle edge webhooks)
E2E3_FEATURES=(desktop guest_calls health port_streams raw_ports)
E2E3_NODE_FLAGS=(-node.raw-port-range -node.health-interval)
E2E3_SERVER_FLAGS=(-edge.domain -edge.tls-mode -webhooks.allow-private-targets
  -webhooks.ca-file -quota.profiles-file -server.ip-rate-limit
  -lifecycle.snapshot-interval-seconds -lifecycle.hydration-poll-seconds
  -node.gateway-dial -s3.bucket)

E2E3_SETUP_STAGES=(
  stage_p3_preflight stage_p3_build stage_image stage_helpers
  stage_p3_services stage_p3_node stage_p3_sandbox
)
E2E3_STAGES=(
  stage_p3_host_private stage_p3_host_public stage_p3_host_hide stage_p3_rename
  stage_p3_origin_rule stage_p3_desktop stage_p3_desktop_rfb stage_p3_raw_port
  stage_p3_raw_port_udp stage_p3_forward stage_p3_forward_reverse
  stage_p3_desktop_forward stage_p3_guest_calls stage_p3_throughput stage_p3_concurrency
  stage_p3_webhooks stage_p3_webhook_rotate stage_p3_webhook_hydrated
  stage_p3_webhook_error stage_p3_webhook_crash stage_p3_failfast
  stage_p3_quotas stage_p3_health stage_p3_ip_limit
  stage_p3_migration_rehearsal stage_p3_vite stage_p3_acme stage_p3_kept_disk
  stage_validate_live stage_p3_secret_scan
)

declare -A e2e3_role_pid=()
e2e3_flags=()
e2e3_failures=0
e2e3_limited_pid=""
tls_dir=""
recv_pid=""
recv_url=""
main_id=""
quota_key=""

# ---------------------------------------------------------------------------
# Redaction and secrets.
# ---------------------------------------------------------------------------
eval "$(declare -f e2e_redact | sed '1s/^e2e_redact/e2e3_redact_base/')"
# e2e_redact also masks access tokens, port cookies and webhook secrets by
# shape, for the ones not yet in the literal list.
e2e_redact() {
  e2e3_redact_base | sed -E \
    -e 's/(_token=)[^&;"[:space:]]+/\1REDACTED/g' \
    -e 's/whsec_[A-Za-z0-9_-]+/whsec_REDACTED/g'
}

# e2e3_secret VALUE [MIN]: VALUE is masked in all output from now on, and
# secret-scan requires it to be in no log. Values under MIN bytes (16 unless the
# caller knows a random value is shorter) are refused: they would match
# ordinary text.
e2e3_secret() {
  [ "${#1}" -ge "${2:-16}" ] || { echo "e2e3_secret: value too short to scan for" >&2; return 1; }
  printf '%s\n' "$1" >>"$work/secrets/redact.list"
  printf '%s\n' "$1" >>"$work/secrets/scan.list"
}

e2e3_hex() { head -c "$1" /dev/urandom | od -An -tx1 | tr -d ' \n'; }

# e2e3_scan LIST PATH...: prints the files under PATH that contain a line of
# LIST, or anything shaped like a webhook secret or an access token. It fails
# on an empty list, which would prove nothing.
e2e3_scan() {
  local list=$1 patterns rc=0
  shift
  patterns=$list.patterns
  grep -v '^$' "$list" >"$patterns" || { echo "e2e3_scan: no secrets to look for" >&2; return 1; }
  grep -rlF -f "$patterns" -- "$@" || rc=$?
  [ "$rc" -le 1 ] || return 1
  rc=0
  grep -rlE 'whsec_[A-Za-z0-9_-]{16,}|_token=[A-Za-z0-9._~-]{16,}' -- "$@" || rc=$?
  [ "$rc" -le 1 ] || return 1
}

# ---------------------------------------------------------------------------
# TLS material: one throwaway CA and one pair for the edge's wildcard name and
# the webhook receiver on 127.0.0.1.
# ---------------------------------------------------------------------------
e2e3_tls_make() { # DIR DOMAIN
  local d=$1 domain=$2 serial
  mkdir -p "$d" && chmod 700 "$d" || return 1
  serial=0x$(e2e3_hex 16)
  (
    umask 077
    openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
      -keyout "$d/ca.key" -out "$d/ca.pem" -days 2 -subj "/CN=bbraft e2e throwaway CA" \
      -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" &&
      openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
        -keyout "$d/server.key" -out "$d/server.csr" -subj "/CN=$domain" &&
      printf 'subjectAltName=DNS:*.%s,DNS:%s,IP:127.0.0.1\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\n' "$domain" "$domain" >"$d/server.ext" &&
      openssl x509 -req -in "$d/server.csr" -CA "$d/ca.pem" -CAkey "$d/ca.key" -set_serial "$serial" \
        -days 2 -extfile "$d/server.ext" -out "$d/server.pem"
  ) >"$d/openssl.log" 2>&1 || { echo "openssl failed (see $d/openssl.log)"; return 1; }
  rm -f "$d/server.csr"
}

# ---------------------------------------------------------------------------
# HTTP. URLs and headers carry tokens and keys, so they go to curl in a 0600
# config file, and the answers stay under the secrets directory.
# ---------------------------------------------------------------------------
# e2e3_curl NAME URL [CONFIG_LINE...] prints the status (000: no response) and
# leaves the response in $work/secrets/NAME.hdr and NAME.body.
e2e3_curl() {
  local name=$1 url=$2 d=$work/secrets
  shift 2
  rm -f "$d/$name.hdr" "$d/$name.body" "$d/$name.curlrc"
  (
    umask 077
    {
      printf 'url = "%s"\n' "$url"
      [ "$#" = 0 ] || printf '%s\n' "$@"
    } >"$d/$name.curlrc"
  )
  curl -sS --max-time 30 -K "$d/$name.curlrc" -D "$d/$name.hdr" -o "$d/$name.body" \
    -w '%{http_code}' 2>>"$d/curl.err" || true
}

# e2e3_edge NAME URL [CONFIG_LINE...] is e2e3_curl through the edge: any hosted
# name connects to its loopback listener and is verified with the e2e CA.
e2e3_edge() {
  local name=$1 url=$2
  shift 2
  e2e3_curl "$name" "$url" "cacert = \"$tls_dir/ca.pem\"" \
    "connect-to = \"::127.0.0.1:$E2E3_EDGE_PORT\"" "$@"
}

# e2e3_expect STATUS NAME URL [CONFIG_LINE...] polls the edge until it answers
# STATUS: a new or changed route takes a moment to be seen.
e2e3_expect() {
  local want=$1 i code=""
  shift
  for ((i = 0; i < 30; i++)); do
    code=$(e2e3_edge "$@")
    [ "$code" != "$want" ] || return 0
    sleep 1
  done
  e2e_fail "$1: HTTP $code through the edge, want $want: $(head -c 200 "$work/secrets/$1.body" 2>/dev/null)"
}

e2e3_body_has() { # NAME TEXT
  grep -qF -- "$2" "$work/secrets/$1.body" || e2e_fail "$1: the response does not contain '$2'"
}

e2e3_header() { # NAME HEADER -> its last value in the response
  awk -v want="${2,,}:" '
    tolower($1) == want { sub(/^[^:]*:[ \t]*/, ""); sub(/\r$/, ""); v = $0 }
    END { print v }' "$work/secrets/$1.hdr"
}

e2e3_url_token() { local t=${1#*_token=}; printf '%s\n' "${t%%&*}"; }
# The desktop's URL carries an open ticket in its fragment, never in the query.
e2e3_url_ticket() { printf '%s\n' "${1#*#token=}"; }
e2e3_url_base() { printf '%s\n' "${1%%\?*}"; }
e2e3_url_origin() { local rest=${1#https://}; rest=${rest%%\?*}; printf 'https://%s\n' "${rest%%/*}"; }

# e2e3_host ID PORT FLAG... hosts the port and prints its URL. The answer stays
# in secrets/host.json.
e2e3_host() {
  local out=$work/secrets/host.json url id=$1 port=$2
  shift 2
  "$B" host "$id" "$port" "$@" --json >"$out" 2>"$work/secrets/host.err" \
    || e2e_fail "bbraft host $port $*: $(tail -3 "$work/secrets/host.err" | e2e_redact)"
  url=$(jq -er '.url' "$out") || e2e_fail "bbraft host $port $* returned no url"
  [[ $url != *_token=* ]] || e2e3_secret "$(e2e3_url_token "$url")"
  printf '%s\n' "$url"
}

# e2e3_cookie URL opens the access link as a browser navigation and prints the
# name=value cookie its redirect sets. The response stays under the name "nav".
e2e3_cookie() {
  local code cookie
  code=$(e2e3_edge nav "$1" 'header = "Sec-Fetch-Mode: navigate"' 'header = "Accept: text/html"')
  [ "$code" = 302 ] || e2e_fail "a browser navigation to the access link: HTTP $code, want 302"
  cookie=$(e2e3_header nav set-cookie)
  [[ $cookie == __Host-bbraft_token=* ]] || e2e_fail "the redirect set no __Host-bbraft_token cookie"
  cookie=${cookie%%;*}
  e2e3_secret "${cookie#*=}"
  printf '%s\n' "$cookie"
}

# e2e3_view_cookie URL presents the open ticket of a desktop or browser URL the
# way the edge's bootstrap page does (a POST with the ticket in the body) and
# prints the name=value cookie it answers with. The response stays under the
# name "open".
e2e3_view_cookie() {
  local code cookie origin
  origin=$(e2e3_url_origin "$1")
  code=$(e2e3_edge open "$origin/__bbraft/open" 'request = "POST"' "data = \"$(e2e3_url_ticket "$1")\"" \
    'header = "Content-Type: text/plain"' "header = \"Origin: $origin\"")
  [ "$code" = 204 ] || e2e_fail "presenting the open ticket: HTTP $code, want 204"
  cookie=$(e2e3_header open set-cookie)
  [[ $cookie == __Host-bbraft_view=* ]] || e2e_fail "the open endpoint set no __Host-bbraft_view cookie"
  [[ $cookie == *HttpOnly* && $cookie == *SameSite=Strict* && $cookie == *Secure* ]] ||
    e2e_fail "the view cookie lacks HttpOnly, SameSite=Strict or Secure"
  cookie=${cookie%%;*}
  e2e3_secret "${cookie#*=}"
  printf '%s\n' "$cookie"
}

# ---------------------------------------------------------------------------
# The server roles and the webhook receiver.
# ---------------------------------------------------------------------------
e2e3_server_flags() { # fills e2e3_flags: the same flags for every role
  e2e3_flags=(
    -server.listen "127.0.0.1:$E2E3_API_PORT"
    -server.public-url "$api_veth"
    -node.listen "127.0.0.1:$E2E3_NODE_PORT"
    -node.gateway-listen "127.0.0.1:$E2E3_GATEWAY_PORT"
    -database.url-file "$work/secrets/database-url"
    -secrets.master-key-file "$work/secrets/master.key"
    -node.gateway-token-file "$work/secrets/gateway.token"
    -node.tokens-file "$work/secrets/nodes.json"
    -auth.keys-file "$work/secrets/keys.json"
    -edge.domain "$E2E3_DOMAIN"
    -edge.listen "127.0.0.1:$E2E3_EDGE_PORT"
    -edge.url-port "$E2E3_EDGE_PORT"
    -edge.tls-mode static
    -edge.tls-cert-file "$tls_dir/server.pem"
    -edge.tls-key-file "$tls_dir/server.key"
    -webhooks.allow-private-targets
    -webhooks.ca-file "$tls_dir/ca.pem"
    -quota.profiles-file "$work/quota-profiles.json"
    -lifecycle.reaper-seconds 5 -lifecycle.retry-seconds 2 -lifecycle.job-poll-seconds 5
    -lifecycle.snapshot-interval-seconds "$E2E3_SNAPSHOT_INTERVAL"
    -lifecycle.hydration-poll-seconds 2
    -s3.endpoint "$s3_endpoint"
    -s3.region "$E2E2_GARAGE_REGION"
    -s3.bucket "$E2E2_GARAGE_BUCKET"
    -s3.path-style
    -s3.access-key-id "$s3_key_id"
    -s3.secret-access-key-file "$work/secrets/s3-secret"
  )
}

# e2e3_role_start ROLE starts one role. Feature stages run in subshells, where a
# change of e2e3_role_pid is invisible to the parent, so the pid also goes into
# a file under $work/pids: the file is what counts, the array is a copy of it.
e2e3_role_start() {
  setsid "$repo/bin/bbraft-server" -roles "$1" "${e2e3_flags[@]}" \
    >>"$work/logs/server-$1.log" 2>&1 &
  e2e3_role_pid[$1]=$!
  printf '%s\n' "$!" >"$work/pids/$1"
}

# e2e3_roles_load reads the pid files into e2e3_role_pid.
e2e3_roles_load() {
  local role
  for role in "${E2E3_ROLES[@]}"; do
    unset "e2e3_role_pid[$role]"
    [ ! -s "${work:-/nonexistent}/pids/$role" ] || e2e3_role_pid[$role]=$(cat "$work/pids/$role")
  done
}

# e2e3_role_procs ROLE prints the live processes of a role, whoever started them.
e2e3_role_procs() { pgrep -f "^$repo/bin/bbraft-server -roles $1( |$)" || true; }

# e2e3_roles_kill9 ROLE... kills the roles at once, without a chance to finish
# anything, and returns only when every one is proven gone.
e2e3_roles_kill9() {
  local role pid left
  e2e3_roles_load
  for role in "$@"; do
    pid=${e2e3_role_pid[$role]:-}
    if [ -z "$pid" ] || e2e3_exited "$pid"; then e2e_fail "server role $role is not running before the kill"; fi
  done
  for role in "$@"; do kill -KILL -- "-${e2e3_role_pid[$role]}" || e2e_fail "kill -9 of role $role"; done
  for role in "$@"; do
    e2e2_poll 10 e2e3_exited "${e2e3_role_pid[$role]}" || e2e_fail "role $role survived kill -9"
    left=$(e2e3_role_procs "$role")
    [ -z "$left" ] || e2e_fail "role $role still has a process after kill -9: $(tr '\n' ' ' <<<"$left")"
    rm -f "$work/pids/$role"
    unset "e2e3_role_pid[$role]"
  done
}

e2e3_port_open() { bash -c "exec 3<>/dev/tcp/127.0.0.1/$1" 2>/dev/null; }

# e2e3_roles_up succeeds once every role answers: no request goes through the
# recording proxy before that, which would record a dead upstream.
e2e3_roles_up() {
  curl -fsS --max-time 3 -o /dev/null "http://127.0.0.1:$E2E3_API_PORT/healthz" &&
    e2e3_port_open "$E2E3_NODE_PORT" && e2e3_port_open "$E2E3_GATEWAY_PORT" && e2e3_port_open "$E2E3_EDGE_PORT"
}

# e2e3_roles_restore starts the roles a stage left dead, so that the stages
# after a failed one, and the teardown, find a server.
e2e3_roles_restore() {
  local role restarted=0
  e2e3_roles_load
  for role in "${E2E3_ROLES[@]}"; do
    if [ -z "${e2e3_role_pid[$role]:-}" ] || e2e3_exited "${e2e3_role_pid[$role]}"; then
      echo "starting server role $role again"
      e2e3_role_start "$role"
      restarted=1
    fi
  done
  [ "$restarted" = 0 ] || e2e2_poll 60 e2e3_roles_up || echo "the server roles did not come back within 60s"
}

# e2e3_node_back waits until a command runs in the main sandbox again, which
# needs the api role, the gateway, the node hub and the node's link.
e2e3_node_back() {
  e2e2_poll 90 e2e3_roles_up || e2e_fail "the server roles do not answer within 90s of their start"
  e2e2_poll 90 e2e3_guest_up "$main_id" || e2e_fail "the node did not reconnect: no command runs in $main_id within 90s"
}

# The node helper stops and removes only the very unit instance it started, which
# it knows by its InvocationID and the inode of its cgroup. e2e3_node_pin makes
# the running instance that one, in a file because stages run in subshells;
# e2e3_node_load reads it back.
e2e3_node_pin() {
  local inv ino
  inv=$(_e2e_node_show "$_e2e_node_service" -p InvocationID) || return 1
  inv=${inv#InvocationID=}
  ino=$(e2e_priv stat -c %i "$_e2e_node_cgroup_dir") || return 1
  [[ $inv =~ ^[0-9a-f]{32}$ ]] && [[ $ino =~ ^[1-9][0-9]*$ ]] || return 1
  printf '%s %s\n' "$inv" "$ino" >"$work/node.pin"
  e2e3_node_load
}
# shellcheck disable=SC2034 # read by the node helper
e2e3_node_load() {
  [ ! -s "${work:-/nonexistent}/node.pin" ] ||
    read -r _e2e_node_invocation _e2e_node_cgroup_ino <"$work/node.pin"
}

# e2e3_node_restore starts the node again if a stage left it stopped.
e2e3_node_restore() {
  [ "$(_e2e_node_show "$_e2e_node_service" -p ActiveState)" != ActiveState=active ] || return 0
  echo "starting the node again"
  e2e_priv systemctl start "$_e2e_node_service.service" || { echo "the node did not start"; return 0; }
  e2e3_node_pin || echo "the restarted node's unit could not be identified"
}

# e2e3_health_events counts the health events of every sandbox.
e2e3_health_events() {
  e2e2_sql "SELECT count(*) FROM public.sandbox_events WHERE type IN ('sandbox.degraded','sandbox.recovered')"
}

# e2e3_health_quiet COUNT: an outage of the control plane must not look like a
# sick sandbox. It lets one round of the health watcher pass and wants as many
# health events as before.
e2e3_health_quiet() {
  local now
  sleep "$E2E3_HEALTH_ROUND"
  now=$(e2e3_health_events) || e2e_fail "count the health events"
  [ "$now" = "$1" ] || e2e_fail "the outage recorded degraded or recovered events: $1 before, $now after"
}

e2e3_roles_alive() {
  local role
  e2e3_roles_load
  for role in "${E2E3_ROLES[@]}"; do
    case $(e2e_proc_state "${e2e3_role_pid[$role]}") in
      Z | gone) e2e_fail "server role $role exited: $(tail -3 "$work/logs/server-$role.log" | e2e_redact | cut -c1-300)" ;;
    esac
  done
}

# The p1 teardown knows one server process; this one stops every role. The api
# role stops first so the others outlive its last requests. A role this run does
# not have (logs, before Phase 4) is skipped.
e2e_stop_server() {
  local role rc=0
  e2e3_roles_load
  for role in api edge webhooks logs lifecycle nodehub; do
    [ -n "${e2e3_role_pid[$role]:-}" ] || continue
    if e2e_reap_daemon "${e2e3_role_pid[$role]}" 25; then
      rm -f "$work/pids/$role"
      unset "e2e3_role_pid[$role]"
    else
      echo "TEARDOWN LEAK: server role $role survived"
      rc=1
    fi
  done
  [ "$rc" != 0 ] || server_pid=""
  return "$rc"
}

e2e3_recv_start() {
  setsid "$work/e2e-p3-webhookrecv" -dir "$work/hooks" -listen 127.0.0.1:0 \
    -addr-file "$work/recv.addr" -tls-cert "$tls_dir/server.pem" -tls-key "$tls_dir/server.key" \
    >"$work/logs/webhookrecv.log" 2>&1 &
  recv_pid=$!
  e2e_wait_for 15 "the webhook receiver listens" grep -q ':[0-9]' "$work/recv.addr"
  recv_url=https://$(cat "$work/recv.addr")
}

e2e3_recv_stop() {
  [ -n "$recv_pid" ] || return 0
  e2e_reap_daemon "$recv_pid" 10 || { echo "TEARDOWN LEAK: the webhook receiver survived"; return 1; }
  recv_pid=""
}

# e2e3_recv_check OUT NAME PATH EVENT SANDBOX ARG... verifies the deliveries of
# EVENT about SANDBOX on PATH with the secret in NAME.secret. Status in E2E_RC.
e2e3_recv_check() {
  local out=$1 name=$2 path=$3 event=$4 sandbox=$5
  shift 5
  e2e_run_rc "$out" "$work/e2e-p3-webhookrecv" -check -dir "$work/hooks" -path "$path" \
    -secret-file "$work/secrets/$name.secret" -event "$event" -sandbox "$sandbox" "$@"
}

# e2e3_wait_delivery EVENT SANDBOX SECONDS [NAME PATH] waits for a delivery of
# EVENT about SANDBOX whose signature and both header families verify.
e2e3_wait_delivery() {
  local i out=$work/logs/delivery-$1.out
  for ((i = 0; i < $3; i++)); do
    e2e3_recv_check "$out" "${4:-webhook}" "${5:-/hook}" "$1" "$2"
    case $E2E_RC in
      0) cat "$out"; return 0 ;;
      3) sleep 1 ;;
      *) e2e_fail "the $1 delivery does not verify: $(tail -1 "$out")" ;;
    esac
  done
  e2e_fail "no $1 delivery for $2 within $3s"
}

# e2e3_webhook_create NAME PATH EVENT... registers a webhook on the receiver's
# PATH. The answer stays in secrets/NAME.json and its secret in NAME.secret.
e2e3_webhook_create() {
  local name=$1 path=$2 event
  local -a events=()
  shift 2
  for event in "$@"; do events+=(--event "$event"); done
  "$B" webhook create "$recv_url$path" --name "e2e-p3-$name" "${events[@]}" --json \
    >"$work/secrets/$name.json" 2>"$work/secrets/$name.err" ||
    e2e_fail "bbraft webhook create: $(tail -3 "$work/secrets/$name.err" | e2e_redact)"
  e2e3_webhook_secret "$name.json" "$name"
}

e2e3_webhook_secret() { # JSON_FILE NAME: keeps the secret in NAME.secret
  local secret
  secret=$(jq -er '.secret' "$work/secrets/$1") || e2e_fail "the webhook answer in $1 has no secret"
  e2e3_secret "$secret"
  (umask 077; printf %s "$secret" >"$work/secrets/$2.secret")
}

e2e3_webhook_id() { jq -er '.webhook.id' "$work/secrets/$1.json"; } # NAME

# e2e3_event_mark prints the id of the newest sandbox event: later ones are
# greater. A stage takes it first, to tell its own events from older ones.
e2e3_event_mark() { e2e2_sql "SELECT coalesce(max(id), 0) FROM public.sandbox_events"; }

# e2e3_delivery_row NAME EVENT SANDBOX MARK prints the first delivery of webhook
# NAME after MARK: ID:STATUS:ATTEMPT:LAST_STATUS:SECONDS_TO_THE_NEXT_ATTEMPT.
e2e3_delivery_row() {
  local hook
  hook=$(e2e3_webhook_id "$1") || return 1
  e2e2_sql "SELECT concat_ws(':', d.id, d.status, d.attempt, coalesce(d.last_status, 0),
      floor(extract(epoch FROM d.next_attempt_at - now()))::bigint)
    FROM public.webhook_deliveries d JOIN public.sandbox_events e ON e.id = d.event_id
    WHERE d.webhook_id=:'w' AND d.event_type=:'t' AND e.sandbox_id=:'s' AND d.event_id > :'m'::bigint
    ORDER BY d.event_id LIMIT 1" -v w="$hook" -v t="$2" -v s="$3" -v m="$4"
}

delivery_row="" # what the last e2e3_delivery_is saw

# e2e3_delivery_is STATUS ATTEMPT LAST_STATUS MIN_WAIT NAME EVENT SANDBOX MARK:
# the delivery is in that state, with at least MIN_WAIT seconds to its next
# attempt ("-" for a state without a next one).
e2e3_delivery_is() {
  local id status attempt last wait
  delivery_row=$(e2e3_delivery_row "$5" "$6" "$7" "$8") || return 1
  IFS=: read -r id status attempt last wait <<<"$delivery_row"
  [[ $id == evt_* ]] && [ "$status" = "$1" ] && [ "$attempt" = "$2" ] && [ "$last" = "$3" ] || return 1
  [ "$4" = - ] || [ "$wait" -ge "$4" ]
}

e2e3_delivered() { # NAME EVENT SANDBOX MARK: whatever the attempt
  delivery_row=$(e2e3_delivery_row "$@") && [[ $delivery_row == evt_*:delivered:* ]]
}

# e2e3_wait_new_delivery EVENT SANDBOX MARK SECONDS waits until the main webhook
# delivered the event recorded after MARK, and finds that very delivery, by its
# evt_ id, among the verified ones.
e2e3_wait_new_delivery() {
  local out=$work/logs/delivery-$1.out
  e2e2_poll "$4" e2e3_delivered webhook "$1" "$2" "$3" ||
    e2e_fail "no $1 delivery for $2 within $4s (row: ${delivery_row:-none})"
  e2e3_recv_check "$out" webhook /hook "$1" "$2"
  [ "$E2E_RC" = 0 ] || e2e_fail "the $1 delivery does not verify: $(tail -1 "$out")"
  grep -F "id=${delivery_row%%:*} " "$out" || e2e_fail "delivery ${delivery_row%%:*} is not among the verified $1 ones"
}

# ---------------------------------------------------------------------------
# Stage helpers.
# ---------------------------------------------------------------------------
e2e3_image_ok() { # IMAGE_VERSION: ubuntu-24.04-v2 or newer
  [[ $1 =~ ^ubuntu-24\.04-v([0-9]+)$ ]] && ((BASH_REMATCH[1] >= 2))
}

# Comma separated: e2e2_sql strips all whitespace from a result.
e2e3_node_features() {
  e2e2_sql "SELECT array_to_string(features, ',') FROM public.nodes WHERE id=:'id'" -v id="$(e2e2_node_id a)"
}

e2e3_missing_features() { # "HAVE,HAVE..." -> the required ones not among them
  local f missing=()
  for f in "${E2E3_FEATURES[@]}"; do
    case ",$1," in *",$f,"*) ;; *) missing+=("$f") ;; esac
  done
  printf '%s\n' "${missing[*]:-}"
}

e2e3_features_ok() {
  local have
  have=$(e2e3_node_features) || return 1
  [ -z "$(e2e3_missing_features "$have")" ]
}

# e2e3_guest ID CMD... runs CMD in the sandbox. Its output can carry access
# links, so the JSON result stays under the secrets directory.
e2e3_guest() {
  local id=$1
  shift
  "$B" exec "$id" --json -- "$@" >"$work/secrets/guest.json" 2>"$work/secrets/guest.err" ||
    e2e_fail "'$*' inside the sandbox: $(cat "$work/secrets/guest.json" "$work/secrets/guest.err" | tail -c 400 | e2e_redact)"
}
e2e3_guest_stdout() { jq -r '.stdout // empty' "$work/secrets/guest.json"; }

# e2e3_echo HOST PORT: a line sent from the client netns comes back.
e2e3_echo() {
  local got
  # shellcheck disable=SC2016 # expanded by the inner bash
  got=$(e2e_client timeout 8 bash -c \
    'exec 3<>"/dev/tcp/$1/$2" && printf "%s\n" "$3" >&3 && IFS= read -r -t 5 line <&3 && printf %s "$line"' \
    _ "$1" "$2" e2e-raw-bytes 2>/dev/null) || return 1
  [ "$got" = e2e-raw-bytes ]
}
e2e3_echo_gone() { ! e2e3_echo "$@"; }

e2e3_forward_get() {
  e2e_client curl -fsS --max-time 3 "http://127.0.0.1:$E2E3_FORWARD_PORT/" 2>/dev/null |
    grep -qF "$E2E3_MARKER"
}

# The CLI itself, not the sudo wrapper in front of it (whose argv starts
# differently).
e2e3_forward_pids() { pgrep -u "$(id -u)" -f "^${B:-/nonexistent} (forward|desktop|browser) "; }

# e2e3_forward_start LOG REMOTE LOCAL [--reverse] starts `bbraft forward` for the
# main sandbox and sets fwd_pid. --remote is always the sandbox's port, --local
# always the client's. The ssh ingress is reachable only from the client netns,
# so it runs there. The only place that knows the command's flags.
fwd_pid=""
e2e3_forward_start() {
  local log=$1 remote=$2 local=$3
  shift 3
  e2e_cli forward "$main_id" --remote "$remote" --local "$local" --json "$@" >"$log" 2>&1 &
  fwd_pid=$!
}

# e2e3_forward_announced LOG REVERSE LISTEN_PORT: the command said what it
# forwards, with the ports on the right sides.
e2e3_forward_announced() {
  grep '"event":"forwarding"' "$1" | jq -e --arg id "$main_id" --argjson reverse "$2" --argjson port "$3" '
    .id == $id and .reverse == $reverse and .listen == "127.0.0.1:\($port)"
    and $port == (if $reverse then .remotePort else .localPort end)' >/dev/null ||
    e2e_fail "bbraft forward announced something else: $(head -3 "$1" | e2e_redact)"
}

# e2e3_forward_interrupt LOG does what Ctrl-C does and wants status 0.
e2e3_forward_interrupt() {
  local cli rc
  cli=$(e2e3_forward_pids) || e2e_fail "no bbraft forward process found"
  kill -INT "$cli"
  e2e2_poll 20 e2e3_exited "$fwd_pid" || e2e_fail "bbraft forward still runs 20s after SIGINT"
  if wait "$fwd_pid"; then rc=0; else rc=$?; fi
  [ "$rc" = 0 ] || e2e_fail "bbraft forward exited $rc after SIGINT, want 0: $(tail -3 "$1" | e2e_redact)"
}

e2e3_forward_kill() { # ends a forward left behind, its ssh and the client's server
  local pid
  for pid in $(e2e3_forward_pids); do kill -KILL "$pid" 2>/dev/null || true; done
  pkill -KILL -u "$(id -u)" -f "^ssh -N -T .*:($E2E3_FORWARD_PORT|$E2E3_REVERSE_PORT):" 2>/dev/null || true
  pkill -KILL -u "$(id -u)" -f "^python3 -m http.server $E2E3_CLIENT_PORT " 2>/dev/null || true
}

# e2e3_reverse_listeners prints how many sockets listen on the reverse port in
# the main sandbox.
e2e3_reverse_listeners() {
  e2e3_guest "$main_id" bash -c "ss -H -ltn 'sport = :$E2E3_REVERSE_PORT' | wc -l"
  e2e3_guest_stdout | tr -d '[:space:]'
}
e2e3_reverse_closed() { [ "$(e2e3_reverse_listeners)" = 0 ]; }
e2e3_reverse_get() {
  "$B" exec "$main_id" --timeout 10 --json -- curl -fsS --max-time 5 "http://127.0.0.1:$E2E3_REVERSE_PORT/" |
    jq -r '.stdout // empty' | grep -qF "$E2E3_CLIENT_MARKER"
}

# e2e3_serve starts edgeprobe/serve.py in the main sandbox unless it runs.
e2e3_serve() {
  if "$B" exec "$main_id" -- systemctl is-active --quiet e2e-serve.service >/dev/null 2>&1; then return 0; fi
  rm -rf "$work/e2e-serve"
  mkdir -p "$work/e2e-serve"
  cp "$repo/deploy/dev/edgeprobe/serve.py" "$work/e2e-serve/"
  e2e_ok "$B" push "$main_id" "$work/e2e-serve" --to /home/user/e2e-serve
  e2e_ok "$B" exec "$main_id" -- sudo systemd-run --unit=e2e-serve --uid=user --property=LimitNOFILE=4096 \
    python3 /home/user/e2e-serve/serve.py "$E2E3_SERVE_PORT" "$E2E3_SERVE_LO_PORT" "$E2E3_UDP_PORT"
  e2e_ok "$B" exec "$main_id" -- curl -fsS --max-time 5 --retry 20 --retry-delay 1 \
    --retry-connrefused "http://127.0.0.1:$E2E3_SERVE_LO_PORT/ping"
  e2e_have pong "$work/logs/last.out"
}

# e2e3_edgeprobe OUT MODE URL TARGET ARG...: the load client, aimed at the edge.
# TARGET is the path and query.
e2e3_edgeprobe() {
  local out=$1 mode=$2 host=${3#https://} target=$4
  shift 4
  printf '%s\n' "$target" >"$work/secrets/edgeprobe.request"
  e2e_run_rc "$out" "$work/e2e-p3-edgeprobe" "$mode" -connect "127.0.0.1:$E2E3_EDGE_PORT" \
    -host "${host%%/*}" -ca "$tls_dir/ca.pem" -request-file "$work/secrets/edgeprobe.request" "$@"
}

e2e3_exited() { case $(e2e_proc_state "$1") in Z | gone) return 0 ;; *) return 1 ;; esac; }

# e2e3_quota_sweep deletes the quota account's sandboxes still listed in
# $work/quota.ids; the ones that fail stay listed.
e2e3_quota_sweep() {
  local id rc=0 left=()
  [ -s "${work:-/nonexistent}/quota.ids" ] || return 0
  while read -r id; do
    BBRAFT_API_KEY=$quota_key timeout 240 "$B" delete "$id" --yes --wait \
      >"$work/logs/quota-delete.out" 2>&1 </dev/null ||
      { echo "quota sandbox $id not deleted"; left+=("$id"); rc=1; }
  done <"$work/quota.ids"
  : >"$work/quota.ids"
  [ "${#left[@]}" = 0 ] || printf '%s\n' "${left[@]}" >"$work/quota.ids"
  return "$rc"
}

quota_auth=""

# e2e3_quota_account assigns the tight profile to the second key's account and
# waits until its minute window is empty. Assigning a profile is an operator's
# SQL statement. An UPDATE of no row succeeds, so it returns the id; the outer
# SELECT keeps psql's "UPDATE 1" tag out of the result.
e2e3_quota_account() {
  local account assigned code
  quota_auth="header = \"Authorization: Bearer $quota_key\""
  code=$(e2e3_curl quota-me "$BBRAFT_API_URL/api/v1/me" "$quota_auth")
  [ "$code" = 200 ] || e2e_fail "GET /me with the second key: HTTP $code"
  account=$(jq -er '.user.id' "$work/secrets/quota-me.body") || e2e_fail "no .user.id for the second key"
  assigned=$(e2e2_sql "WITH assigned AS (
      UPDATE public.accounts SET quota_profile=:'p' WHERE id=:'id'::uuid RETURNING id
    ) SELECT id FROM assigned" -v p="$E2E3_QUOTA_PROFILE" -v id="$account") ||
    e2e_fail "assign the quota profile"
  [ "$assigned" = "$account" ] || e2e_fail "assigning the quota profile matched no account row for $account"
  e2e2_poll 75 e2e3_quota_used_is 0 || e2e_fail "the start window of the second account did not empty within 75s"
}

# e2e3_quota_used_is N: bbraft limits counts N starts in the minute window.
e2e3_quota_used_is() {
  BBRAFT_API_KEY=$quota_key "$B" limits --json >"$work/logs/quota-limits.out" 2>&1 &&
    jq -e --argjson n "$1" --argjson q "$E2E3_STARTS_PER_MINUTE" \
      '.starts.minute.limit == $q and .starts.minute.used == $n' "$work/logs/quota-limits.out" >/dev/null
}

# e2e3_quota_create NAME JSON posts a create for the second account and prints
# the status; an accepted sandbox is registered for the sweep.
e2e3_quota_create() {
  local code id
  printf '%s' "$2" >"$work/create.json"
  code=$(e2e3_curl "$1" "$BBRAFT_API_URL/api/v1/sandboxes" "$quota_auth" \
    'header = "Content-Type: application/json"' "data = \"@$work/create.json\"")
  if [ "$code" = 202 ]; then
    id=$(jq -r '.id // .sandbox.id // empty' "$work/secrets/$1.body")
    [[ $id == bx_* ]] || return 1
    printf '%s\n' "$id" >>"$work/quota.ids"
  fi
  printf '%s\n' "$code"
}

# e2e3_list_member HEADER MEMBER: the comma-separated HEADER has that member.
e2e3_list_member() { case ", $1, " in *", $2, "*) return 0 ;; *) return 1 ;; esac; }

# e2e3_ratelimit_check POLICY LIMIT RETRY_AFTER QUOTA prints what is wrong with
# the headers of a 429 on the minute window, or nothing. RateLimit's t and
# Retry-After are computed one after the other, so they may be a second apart.
e2e3_ratelimit_check() {
  local policy=$1 limit=$2 retry=$3 want="\"starts-minute\";q=$4;w=60" t
  [[ $retry =~ ^[0-9]+$ ]] && [ "$retry" -ge 1 ] && [ "$retry" -le 60 ] ||
    { echo "Retry-After is '$retry', want 1..60 seconds"; return 0; }
  e2e3_list_member "$policy" "$want" || { echo "RateLimit-Policy is '$policy', want $want in it"; return 0; }
  [[ ", $limit, " =~ ,\ \"starts-minute\"\;r=0\;t=([0-9]+),\  ]] ||
    { echo "RateLimit is '$limit', want \"starts-minute\";r=0;t=N in it"; return 0; }
  t=${BASH_REMATCH[1]}
  [ $((t - retry)) -ge -1 ] && [ $((t - retry)) -le 1 ] ||
    echo "RateLimit says $t s and Retry-After $retry s"
}

# e2e3_view NAME ID: GET the sandbox. The view can carry the desktop URL, so it
# stays under the secrets directory.
e2e3_view() {
  local code
  code=$(e2e3_curl "$1" "$BBRAFT_API_URL/api/v1/sandboxes/$2" "header = \"Authorization: Bearer $api_key\"")
  [ "$code" = 200 ]
}

e2e3_health_is() { # STATE: the main sandbox's health through the API
  e2e3_view health "$main_id" && jq -e --arg h "$1" '.sandbox.health == $h' "$work/secrets/health.body" >/dev/null
}

# ---------------------------------------------------------------------------
# Saved snapshots and the object store.
# ---------------------------------------------------------------------------
e2e3_saved_ready() { # NAME
  [ "$(e2e2_sql "SELECT count(*) FROM public.saved_snapshots WHERE owner_id=:'o'::uuid AND name=:'n'
    AND is_current AND deleted_at IS NULL AND status='ready' AND generation_id IS NOT NULL" \
    -v o="$owner_uuid" -v n="$1")" = 1 ]
}

e2e3_save() { # ID NAME: a saved snapshot in the object store
  e2e_ok "$B" snapshot "$1" "$2"
  e2e2_poll 300 e2e3_saved_ready "$2" || e2e_fail "saved snapshot $2 not ready within 300s"
}

# e2e3_create JSON posts a create and prints the id as soon as it is accepted.
e2e3_create() {
  local code id
  printf '%s' "$1" >"$work/create-async.json"
  code=$(e2e3_curl create-async "$BBRAFT_API_URL/api/v1/sandboxes" "header = \"Authorization: Bearer $api_key\"" \
    'header = "Content-Type: application/json"' "data = \"@$work/create-async.json\"")
  [ "$code" = 202 ] || e2e_fail "create $1: HTTP $code"
  id=$(jq -r '.id // .sandbox.id // empty' "$work/secrets/create-async.body")
  [[ $id == bx_* ]] || e2e_fail "create $1: no bx_ id"
  printf '%s\n' "$id"
}
e2e3_create_from() { e2e3_create "{\"from\":\"$1\",\"type\":\"small\",\"ttlSeconds\":7200}"; } # SAVED_NAME

# e2e3_s3 NAME KEY CONFIG_LINE... is e2e3_curl for one object of this run's
# bucket, signed with this run's key.
e2e3_s3() {
  local name=$1 key=$2
  shift 2
  e2e3_curl "$name" "$s3_endpoint/$E2E2_GARAGE_BUCKET/$key" \
    "aws-sigv4 = \"aws:amz:$E2E2_GARAGE_REGION:s3\"" "user = \"$s3_key_id:$(cat "$work/secrets/s3-secret")\"" \
    'header = "x-amz-content-sha256: e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"' "$@"
}

# ---------------------------------------------------------------------------
# migration-rehearsal: a second, empty database of this run. Its name is in
# $work/copydb.name from before CREATE until after DROP.
# ---------------------------------------------------------------------------
e2e3_copydb_create() {
  local name
  name=bbraft_e2e_$(e2e3_hex 6)
  [[ $name =~ ^bbraft_e2e_[0-9a-f]{12}$ ]] || return 1
  e2e_pg_env "$work/secrets/database-url-base" || return 1
  printf '%s\n' "$name" >"$work/copydb.name"
  PGOPTIONS="$PGOPTIONS -c statement_timeout=120000" \
    pg_query 'CREATE DATABASE :"newdb"' -v newdb="$name" >/dev/null || return 1
  "$work/pgenv" -dsn-file "$work/secrets/database-url-base" -dbname "$name" \
    -dsn-out "$work/secrets/database-url-copy" -out "$work/secrets" || return 1
  cat "$work/secrets/database-url-copy" >>"$work/secrets/redact.list"
}

e2e3_copydb_sql() { # SQL -> trimmed value from the second database
  local out
  e2e_pg_env "$work/secrets/database-url-copy" || return 1
  out=$(pg_query "$1") || return 1
  trim "$out"
}

e2e3_copydb_drop() {
  local name
  [ -s "${work:-/nonexistent}/copydb.name" ] || return 0
  name=$(cat "$work/copydb.name")
  [[ $name =~ ^bbraft_e2e_[0-9a-f]{12}$ ]] || return 1
  e2e_pg_env "$work/secrets/database-url-base" || return 1
  PGOPTIONS="$PGOPTIONS -c statement_timeout=120000" \
    pg_query 'DROP DATABASE IF EXISTS :"newdb" WITH (FORCE)' -v newdb="$name" >/dev/null || return 1
  rm -f "$work/copydb.name"
}

rehearsal_pid=""
e2e3_rehearsal_cleanup() {
  [ -z "$rehearsal_pid" ] || e2e_reap_daemon "$rehearsal_pid" 10 || echo "TEARDOWN LEAK: the rehearsal process survived"
  e2e3_copydb_drop || echo "TEARDOWN LEAK: could not drop the rehearsal database"
}

# e2e3_doc_flags FILE prints the flags, in order, of the rehearsal command FILE
# documents: the one code block line that starts with "bbraft-server -roles edge"
# and its continuation lines.
e2e3_doc_flags() {
  awk '/^bbraft-server -roles edge/ { on = 1 } on { print } on && !/\\$/ { exit }' "$1" |
    grep -oE '(^| )-[a-z][a-z0-9.-]*' | tr -d ' ' | tr '\n' ' '
}

# ---------------------------------------------------------------------------
# The vite stage: a dev server in a sandbox of its own (stopping and resuming it
# must not disturb the main sandbox's units), hosted from inside with
# `host --localhost`, its HMR socket opened through the edge.
# ---------------------------------------------------------------------------
vite_id=""
probe_pid=""

e2e3_vite_need() { # VERSION CACHE
  [ -n "$1" ] || e2e_fail "BBRAFT_TEST_VITE_VERSION is not set: the VM base provides vite"
  [ "$(jq -r '.version // empty' "$2/node_modules/vite/package.json" 2>/dev/null)" = "$1" ] ||
    e2e_fail "$2/node_modules does not hold vite $1: the VM base provides it (BBRAFT_TEST_VITE_CACHE moves the directory)"
  command -v tar >/dev/null 2>&1 || e2e_fail "tar is not installed"
  [ -x "$work/e2e-p3-wsprobe" ] || e2e_fail "the WebSocket probe was not built"
}

# e2e3_vite_files DIR writes the project: a page, a module that accepts its own
# updates, and a config that puts the HMR client on the edge's port. Vite 8
# names that option server.ws.clientPort (server.hmr.clientPort is deprecated).
e2e3_vite_files() {
  local d=$1
  rm -rf "$d"
  mkdir -p "$d"
  printf '{"name":"e2e-vite","private":true,"type":"module"}\n' >"$d/package.json"
  printf '<!doctype html>\n<html><head><meta charset="utf-8"><title>e2e</title></head>\n<body><div id="app">%s</div><script type="module" src="/main.js"></script></body></html>\n' \
    "$E2E3_VITE_MARKER" >"$d/index.html"
  printf "document.getElementById('app').textContent = '%s-v1'\nif (import.meta.hot) import.meta.hot.accept()\n" \
    "$E2E3_VITE_MARKER" >"$d/main.js"
  cat >"$d/vite.config.js" <<EOF
export default {
  server: {
    host: '127.0.0.1',
    port: $E2E3_VITE_PORT,
    strictPort: true,
    allowedHosts: ['.$E2E3_DOMAIN'],
    ws: { clientPort: $E2E3_EDGE_PORT },
  },
}
EOF
}

# e2e3_guest_path ID PROGRAM prints PROGRAM's absolute path as the sandbox's
# user sees it.
e2e3_guest_path() {
  local out
  "$B" exec "$1" --json -- bash -lc "command -v $2" >"$work/secrets/guest.json" 2>"$work/secrets/guest.err" ||
    return 1
  out=$(e2e3_guest_stdout | head -n 1)
  [[ $out == /* ]] || return 1
  printf '%s\n' "$out"
}

# e2e3_vite_install ID VERSION CACHE puts vite into the project: from the npm
# registry if the guest reaches it within a short limit, else from the host's
# node_modules, pushed as one archive (a signed upload, not an argument).
e2e3_vite_install() {
  local id=$1 ver=$2 cache=$3 stage=$work/vite-stage app=$E2E3_VITE_APP rc=0
  "$B" exec "$id" --timeout 40 --json -- bash -lc \
    "cd $app && timeout 20 npm install --no-audit --no-fund --no-progress --ignore-scripts vite@$ver" \
    >"$work/logs/vite-npm.out" 2>&1 || rc=$?
  if [ "$rc" = 0 ]; then
    echo "vite $ver installed from the registry inside the sandbox"
  else
    echo "no registry for the guest (npm install exit $rc): pushing the host's node_modules"
    rm -rf "$stage"
    mkdir -p "$stage"
    tar -C "$cache" -czf "$stage/vite-node-modules.tgz" node_modules || e2e_fail "archive of $cache/node_modules"
    e2e_ok "$B" push "$id" "$stage" --to /home/user/vite-stage
    e2e_ok "$B" exec "$id" --timeout 120 -- bash -c \
      "rm -rf $app/node_modules && tar -xzf /home/user/vite-stage/vite-node-modules.tgz -C $app && rm -rf /home/user/vite-stage"
    rm -rf "$stage"
  fi
  e2e_ok "$B" exec "$id" -- bash -lc "cd $app && node node_modules/vite/bin/vite.js --version"
  e2e_have "vite/$ver" "$work/logs/last.out"
}

e2e3_vite_up() { "$B" exec "$1" --timeout 10 -- curl -fsS --max-time 5 -o /dev/null "http://127.0.0.1:$E2E3_VITE_PORT/"; }

e2e3_vite_log() { # ID: the unit's last lines, for a failure message
  "$B" exec "$1" --timeout 15 --json -- sudo journalctl -u e2e-vite --no-pager -n 8 2>/dev/null |
    jq -r '.stdout // empty' 2>/dev/null | e2e_redact | cut -c1-200 | tr '\n' '|'
}

# e2e3_vite_start ID NODE starts the dev server as a unit of its own. The
# units of a sandbox that was stopped are gone, so the stage starts it again
# after the resume.
e2e3_vite_start() {
  e2e_ok "$B" exec "$1" -- bash -c "sudo systemctl stop e2e-vite.service 2>/dev/null; sudo systemctl reset-failed e2e-vite.service 2>/dev/null; true"
  e2e_ok "$B" exec "$1" -- sudo systemd-run --unit=e2e-vite --uid=user --working-directory="$E2E3_VITE_APP" \
    --setenv=HOME=/home/user "$2" node_modules/vite/bin/vite.js
  e2e2_poll 90 e2e3_vite_up "$1" || e2e_fail "vite does not answer inside the sandbox: $(e2e3_vite_log "$1")"
}

# e2e3_vite_host ID prints the access link of the dev server, hosted from inside
# the sandbox: the dev server listens on loopback only.
e2e3_vite_host() {
  local url
  e2e3_guest "$1" host "$E2E3_VITE_PORT" --localhost --json
  url=$(e2e3_guest_stdout | jq -er '.url') || e2e_fail "host inside the sandbox printed no url"
  [[ $url == *_token=* ]] || e2e_fail "the URL hosted from inside the sandbox is not an access link"
  e2e3_secret "$(e2e3_url_token "$url")"
  printf '%s\n' "$url"
}

# e2e3_vite_wstoken FILE prints the HMR token the served /@vite/client carries
# (const wsToken = "..."), or nothing.
e2e3_vite_wstoken() {
  grep -oE "const wsToken = ['\"][^'\"]+['\"]" "$1" | head -n 1 | sed -E "s/.*= ['\"](.*)['\"]/\1/" || true
}

# e2e3_wsprobe HOST ORIGIN ARG...: the WebSocket probe, aimed at the edge. The
# request target (with the token) is read from $work/secrets/ws.request.
e2e3_wsprobe() {
  local host=$1 origin=$2
  shift 2
  "$work/e2e-p3-wsprobe" -connect "127.0.0.1:$E2E3_EDGE_PORT" -host "$host" -ca "$tls_dir/ca.pem" \
    -request-file "$work/secrets/ws.request" -origin "$origin" "$@"
}

e2e3_probe_ready() { [ -f "$work/secrets/ws.ready" ] || e2e3_exited "$probe_pid"; }

e2e3_guest_up() { "$B" exec "$1" --timeout 10 -- true; }

e2e3_vite_cleanup() {
  [ -z "$probe_pid" ] || kill "$probe_pid" 2>/dev/null || true
  [ -z "$vite_id" ] ||
    timeout 240 "$B" delete "$vite_id" --yes --wait >"$work/logs/vite-delete.out" 2>&1 </dev/null ||
    echo "the vite sandbox $vite_id was not deleted"
}

# ---------------------------------------------------------------------------
# The acme stage: pebble (a test ACME authority) and its DNS server, and a
# second edge process that gets its certificate from it by DNS-01.
# ---------------------------------------------------------------------------
pebble_bin=""
chall_bin=""
pebble_pid=""
chall_pid=""
acme_edge_pid=""
e2e3_acme_args=()

# e2e3_tool NAME prints the path of an executable of ~/bin or of PATH.
e2e3_tool() {
  local p
  for p in "$HOME/bin/$1" "$(command -v "$1" 2>/dev/null || true)"; do
    if [ -n "$p" ] && [ -x "$p" ]; then
      printf '%s\n' "$p"
      return 0
    fi
  done
  return 1
}

e2e3_acme_need() {
  local dir=${BBRAFT_TEST_PEBBLE_DIR:-} f flag help
  [ -n "$dir" ] || e2e_fail "BBRAFT_TEST_PEBBLE_DIR is not set: the VM base provides pebble's test directory"
  for f in test/certs/pebble.minica.pem test/config/pebble-config.json; do
    [ -s "$dir/$f" ] || e2e_fail "$dir/$f is missing: BBRAFT_TEST_PEBBLE_DIR is not pebble's checkout"
  done
  jq -e '.pebble' "$dir/test/config/pebble-config.json" >/dev/null 2>&1 ||
    e2e_fail "pebble's test config has no .pebble object"
  pebble_bin=$(e2e3_tool pebble) || e2e_fail "pebble is not installed (the VM base puts it in ~/bin)"
  chall_bin=$(e2e3_tool pebble-challtestsrv) || e2e_fail "pebble-challtestsrv is not installed (the VM base puts it in ~/bin)"
  help=$("$chall_bin" -h 2>&1 || true)
  for flag in -management -dnsserver -http01 -https01 -tlsalpn01; do
    grep -q -- "$flag" <<<"$help" || e2e_fail "pebble-challtestsrv has no $flag"
  done
  # Same test as the build stage's: ask the flag parser.
  for flag in -edge.acme.directory -edge.acme.email -edge.acme.ca-file -edge.dns-provider \
    -edge.challtestsrv.url -edge.dns.nameservers; do
    help=$("$repo/bin/bbraft-server" "$flag=x" -h 2>&1 || true)
    [[ $help != *"flag provided but not defined"* ]] ||
      e2e_fail "bbraft-server has no $flag: build from the integrated branch"
  done
  command -v openssl >/dev/null 2>&1 || e2e_fail "openssl is not installed"
}

# e2e3_acme_start starts pebble-challtestsrv and pebble and fetches pebble's
# roots. Wildcard names are only ever validated by DNS-01, so nothing listens
# for HTTP-01 or TLS-ALPN-01. challtestsrv's DNS-over-HTTPS listener defaults
# to port 8443, the edge's, so it is switched off where the program has it.
e2e3_acme_start() {
  local d=$work/acme minica=$BBRAFT_TEST_PEBBLE_DIR/test/certs/pebble.minica.pem help
  local -a doh=()
  mkdir -p "$d"
  jq --arg dir "$BBRAFT_TEST_PEBBLE_DIR" --arg listen "127.0.0.1:$E2E3_PEBBLE_PORT" \
    --arg mgmt "127.0.0.1:$E2E3_PEBBLE_MGMT_PORT" '
    .pebble.listenAddress = $listen | .pebble.managementListenAddress = $mgmt
    | .pebble.certificate = $dir + "/test/certs/localhost/cert.pem"
    | .pebble.privateKey = $dir + "/test/certs/localhost/key.pem"' \
    "$BBRAFT_TEST_PEBBLE_DIR/test/config/pebble-config.json" >"$d/pebble-config.json" ||
    e2e_fail "pebble config"
  help=$("$chall_bin" -h 2>&1 || true)
  if grep -q -- '-doh' <<<"$help"; then doh=(-doh ""); fi
  setsid "$chall_bin" -management "127.0.0.1:$E2E3_CHALL_API_PORT" -dnsserver "127.0.0.1:$E2E3_CHALL_DNS_PORT" \
    -http01 "" -https01 "" -tlsalpn01 "" ${doh[@]+"${doh[@]}"} >"$work/logs/acme-challtestsrv.log" 2>&1 &
  chall_pid=$!
  e2e_wait_for 30 "pebble-challtestsrv listens" bash -c "exec 3<>/dev/tcp/127.0.0.1/$E2E3_CHALL_API_PORT"
  # No sleeps in the validation authority, and no random badNonce answers.
  PEBBLE_VA_NOSLEEP=1 PEBBLE_WFE_NONCEREJECT=0 setsid "$pebble_bin" -config "$d/pebble-config.json" \
    -dnsserver "127.0.0.1:$E2E3_CHALL_DNS_PORT" >"$work/logs/acme-pebble.log" 2>&1 &
  pebble_pid=$!
  e2e_wait_for 30 "pebble answers its directory" \
    curl -fsS --cacert "$minica" -o /dev/null "https://127.0.0.1:$E2E3_PEBBLE_PORT/dir"
  local what
  for what in root:roots intermediate:intermediates; do
    curl -fsS --max-time 10 --cacert "$minica" -o "$d/${what%%:*}.pem" \
      "https://127.0.0.1:$E2E3_PEBBLE_MGMT_PORT/${what#*:}/0" ||
      e2e_fail "pebble's management API gave no ${what%%:*} certificate"
  done
  cat "$d/root.pem" "$d/intermediate.pem" >"$d/roots.pem"
  [ "$(grep -c 'BEGIN CERTIFICATE' "$d/roots.pem")" -ge 2 ] || e2e_fail "pebble's roots are not two certificates"
}

# e2e3_acme_flags fills e2e3_acme_args: the roles' flags, except the static
# certificate's and the listener's, plus the second edge's own.
e2e3_acme_flags() {
  local i
  e2e3_acme_args=()
  for ((i = 0; i < ${#e2e3_flags[@]}; i++)); do
    case ${e2e3_flags[i]} in
      -edge.listen | -edge.tls-mode | -edge.tls-cert-file | -edge.tls-key-file) i=$((i + 1)) ;;
      *) e2e3_acme_args+=("${e2e3_flags[i]}") ;;
    esac
  done
  e2e3_acme_args+=(
    -edge.listen "127.0.0.1:$E2E3_ACME_EDGE_PORT"
    -edge.tls-mode acme
    -edge.acme.directory "https://127.0.0.1:$E2E3_PEBBLE_PORT/dir"
    -edge.acme.email "$E2E3_ACME_EMAIL"
    -edge.acme.ca-file "$BBRAFT_TEST_PEBBLE_DIR/test/certs/pebble.minica.pem"
    -edge.dns-provider challtestsrv
    -edge.challtestsrv.url "http://127.0.0.1:$E2E3_CHALL_API_PORT"
    -edge.dns.nameservers "127.0.0.1:$E2E3_CHALL_DNS_PORT"
  )
}

# e2e3_acme_get NAME URL [CONFIG_LINE...] is e2e3_curl through the second edge,
# verified with pebble's roots.
e2e3_acme_get() {
  local name=$1 url=$2
  shift 2
  e2e3_curl "$name" "$url" "cacert = \"$work/acme/roots.pem\"" \
    "connect-to = \"::127.0.0.1:$E2E3_ACME_EDGE_PORT\"" "$@"
}

e2e3_acme_stop() {
  local pid
  for pid in "$acme_edge_pid" "$pebble_pid" "$chall_pid"; do
    [ -z "$pid" ] || e2e_reap_daemon "$pid" 10 || echo "TEARDOWN LEAK: process $pid of the acme stage survived"
  done
}

# ---------------------------------------------------------------------------
# Reporting and teardown.
# ---------------------------------------------------------------------------
eval "$(declare -f e2e_stage | sed '1s/^e2e_stage/e2e3_stage_base/')"
# e2e_stage also records the name where the parent of a feature stage reads it.
e2e_stage() {
  [ -z "${work:-}" ] || printf '%s' "$1" >"$work/stage.name"
  e2e3_stage_base "$1"
}

e2e3_log_tails() { # LINES
  local f
  for f in "${work:-/nonexistent}"/logs/server-*.log "${work:-/nonexistent}"/logs/webhookrecv.log \
    "${work:-/nonexistent}"/logs/acme-*.log; do
    [ -f "$f" ] || continue
    echo "--- tail logs/${f##*/}"; tail -n "$1" "$f" | e2e_redact | cut -c1-400
  done
}

e2e_dump() {
  e2e1_dump
  e2e3_log_tails 40
  [ ! -f "${work:-/nonexistent}/garage/garage.log" ] ||
    { echo "--- tail garage/garage.log"; tail -n 20 "$work/garage/garage.log" | e2e_redact | cut -c1-400; }
}

# e2e3_soft STAGE_FUNCTION runs a feature stage in a subshell, with errexit
# active inside it, and records its result without ending the run.
e2e3_soft() {
  local rc name t0=$SECONDS
  set +e
  (set -e; "$1")
  rc=$?
  set -e
  e2e3_roles_load # the stage may have restarted some
  e2e3_node_load  # or the node
  name=$(cat "$work/stage.name")
  if [ "$rc" = 0 ]; then
    e2e_results+=("PASS $name $((SECONDS - t0))s")
  else
    e2e_results+=("FAIL $name")
    e2e3_failures=$((e2e3_failures + 1))
    e2e3_log_tails 15
  fi
}

# One node and a database of its own: every counter must be back to zero.
e2e2_reservation_proof() {
  local n
  n=$(e2e2_sql "SELECT count(*) FROM public.nodes WHERE id='e2e-node-a'
    AND reserved_vcpus=0 AND reserved_memory_mib=0 AND reserved_disk_gib=0") || return 1
  [ "$n" = 1 ] || { echo "node reservations not zero"; return 1; }
  n=$(e2e2_sql "SELECT count(*) FROM public.sandboxes
    WHERE reserved_vcpus>0 OR reserved_memory_mib>0 OR reserved_disk_gib>0") || return 1
  [ "$n" = 0 ] || { echo "$n sandbox rows still hold reservations"; return 1; }
}

eval "$(declare -f e2e_teardown | sed '1s/^e2e_teardown/e2e3_teardown_p2/')"
# This script's own processes and sandboxes first (the p2 teardown ends with a
# leak scan), then the p2 teardown, then the TLS keys, removed on every path.
e2e_teardown() { # $1 = original rc
  local rc=$1 leaks=0
  set +e; trap - ERR
  e2e3_forward_kill
  if [ "$api_started" = 1 ] && [ "$e2e_body_complete" != 1 ]; then e2e3_roles_restore; fi
  if [ -n "$e2e3_limited_pid" ]; then e2e_reap_daemon "$e2e3_limited_pid" 10 || leaks=1; fi
  if [ "$api_started" = 1 ] && [ "$e2e_body_complete" != 1 ]; then
    e2e3_quota_sweep || leaks=1
  fi
  e2e3_recv_stop || leaks=1
  e2e3_copydb_drop || { echo "TEARDOWN LEAK: could not drop the rehearsal database"; leaks=1; }
  e2e3_teardown_p2 "$rc" || leaks=1
  set +e; trap - ERR
  # The p2 sweep lists sandboxes into the kept logs, desktop URLs included.
  rm -f "${work:-/nonexistent}/logs/sweep.out"
  [ -z "$tls_dir" ] || rm -rf -- "$tls_dir"
  [ "$leaks" = 0 ]
}

# e2e_cleanup prints the summary after the teardown and exits with the number of
# FAIL lines.
e2e_cleanup() {
  local rc=$? line failures=0
  trap - EXIT
  [ "$rc" = 0 ] || e2e_dump
  e2e_teardown "$rc" || e2e_results+=("FAIL teardown (leaks reported above)")
  printf '\n'
  for line in "${e2e_results[@]:-}"; do
    printf '%s\n' "$line"
    [[ $line != FAIL* ]] || failures=$((failures + 1))
  done
  # A run that stopped early without a FAIL line still failed.
  if [ "$failures" = 0 ] && { [ "$rc" != 0 ] || [ "${e2e_pass_pending:-0}" != 1 ]; }; then
    failures=1
  fi
  if [ "$failures" = 0 ]; then echo "E2E PASS"; else echo "E2E FAIL: $failures failure(s)"; fi
  exit "$failures"
}

# ---------------------------------------------------------------------------
# Set-up stages. A failure ends the run.
# ---------------------------------------------------------------------------
stage_p3_preflight() {
  e2e_stage "preflight"
  repo=$PWD
  [ -f "$repo/go.mod" ] || { echo "run e2e-p3.sh from the repository root" >&2; exit 2; }
  B=$repo/bin/bbraft
  mkdir -p "$HOME/.bbk"
  work=$(mktemp -d "$HOME/.bbk/e2e-p3.XXXXXXXX") # short: QMP socket paths < 107 bytes
  trap e2e_cleanup EXIT
  printf preflight >"$work/stage.name"
  mkdir -p "$repo/.cache"
  helpers=$(mktemp -d "$repo/.cache/e2e-p3.XXXXXXXX")
  mkdir -p "$work"/{secrets,logs,capture,cfg,hooks,pids}
  chmod 700 "$work" "$work/secrets" "$work/capture" "$work/hooks"
  (umask 077; : >"$work/secrets/redact.list"; : >"$work/secrets/scan.list")
  export E2E_REDACT_FILE=$work/secrets/redact.list
  E2E_ERRLOG=$work/logs/err.log
  export E2E_ERRLOG
  : >"$E2E_ERRLOG"
  export XDG_CONFIG_HOME=$work/cfg

  local version
  # shellcheck source=/dev/null
  version=$(source "$repo/images/pins.sh" && printf %s "${IMAGE_VERSION:-}") || e2e_fail "cannot read images/pins.sh"
  e2e3_image_ok "$version" ||
    e2e_fail "images/pins.sh pins '$version': this script needs ubuntu-24.04-v2 or newer (desktop, SSH forwarding); merge the branch that builds it"

  node_helper=$repo/deploy/dev/e2e-p1-node.sh
  [ -f "$node_helper" ] || e2e_fail "node helper $node_helper missing"
  # shellcheck source=deploy/dev/e2e-p1-node.sh
  source "$node_helper"
  local fn tool ev
  for fn in e2e_node_start e2e_node_wait_registered e2e_node_wait_ready e2e_client e2e_node_stop e2e_node_leak_proof; do
    declare -F "$fn" >/dev/null || e2e_fail "node helper lacks $fn"
  done
  for tool in ssh timeout jq curl openssl psql python3 go make pgrep pkill setsid sha256sum garage; do
    command -v "$tool" >/dev/null 2>&1 || e2e_fail "required program '$tool' is not installed"
  done
  for ev in E2E_NODE_HOST_VETH_ADDR E2E_NODE_SSH_INGRESS_ADDR E2E_NODE_SSH_INGRESS_IFACE \
    E2E_NODE_CLIENT_ADDR E2E_NODE_CLIENT_NETNS E2E_NODE_GUEST_PREFIX E2E_NODE_GUEST_GATEWAY; do
    [ -n "${!ev:-}" ] || e2e_fail "node helper did not export planned-topology $ev at source time"
  done
  local chk
  chk=$(e2e_node_guest_prefix_preflight 2>&1) || e2e_fail "$chk"
  # shellcheck disable=SC2034 # read by the p1 teardown
  node_helper_sourced=1
  [ -e /dev/kvm ] && [ -e /dev/vhost-vsock ] || e2e_fail "/dev/kvm and /dev/vhost-vsock are required"
  [ -n "${BBRAFT_TEST_DATABASE_URL:-}" ] || e2e_fail "BBRAFT_TEST_DATABASE_URL not set"
  [ "$(nproc)" -ge 2 ] || e2e_fail "at least 2 CPUs are required"
  local free
  free=$(df -B1 --output=avail /var/lib | awk 'NR == 2 { printf "%d", $1 / 1073741824 }')
  [ "$free" -ge "$E2E3_MIN_FREE_DISK_GIB" ] ||
    e2e_fail "only $free GiB free under /var/lib; at least $E2E3_MIN_FREE_DISK_GIB GiB are required"
  api_local=http://127.0.0.1:$E2E_PROXY_PORT
  api_veth=http://${E2E_NODE_HOST_VETH_ADDR:?}:$E2E_PROXY_PORT
  export BBRAFT_API_URL=$api_local
  api_url=$api_veth
  echo "image $version, $(nproc) CPUs, $free GiB free under /var/lib"
  e2e_pass
}

stage_p3_build() {
  e2e_stage "build"
  make build >"$work/logs/build.log" 2>&1 || e2e_fail "make build (see logs/build.log)"
  local b help flag
  for b in bbraft bbraft-server bbraft-node; do
    [ -x "$repo/bin/$b" ] || e2e_fail "bin/$b missing"
  done
  go build -o "$work/e2e-p3-webhookrecv" ./deploy/dev/webhookrecv || e2e_fail "webhook receiver build"
  go build -o "$work/e2e-p3-wsprobe" ./deploy/dev/wsprobe || e2e_fail "WebSocket probe build"
  go build -o "$work/e2e-p3-edgeprobe" ./deploy/dev/edgeprobe || e2e_fail "edge probe build"
  help=$("$repo/bin/bbraft-node" -h 2>&1 || true)
  for flag in "${E2E3_NODE_FLAGS[@]}"; do
    grep -q -- "$flag" <<<"$help" ||
      e2e_fail "bbraft-node has no $flag: this node lacks the Phase 3 features; build from the integrated branch"
  done
  # The server's -h is a short summary without these, so ask its flag parser.
  # "x" is a bad value for some of them, which is a different error.
  for flag in "${E2E3_SERVER_FLAGS[@]}"; do
    help=$("$repo/bin/bbraft-server" "$flag=x" -h 2>&1 || true)
    [[ $help != *"flag provided but not defined"* ]] ||
      e2e_fail "bbraft-server has no $flag: build from the integrated branch"
  done
  help=$("$B" limits --help 2>&1 || true)
  grep -q 'bbraft limits' <<<"$help" || e2e_fail "bbraft has no limits command: build from the integrated branch"
  e2e_pass
}

stage_p3_services() {
  e2e_stage "services"
  umask 077
  head -c 32 /dev/urandom >"$work/secrets/master.key"
  e2e3_secret "$(od -An -tx1 <"$work/secrets/master.key" | tr -d ' \n')"
  local gateway token sha owner line
  gateway=$(e2e3_hex 32)
  printf %s "$gateway" >"$work/secrets/gateway.token"
  e2e3_secret "$gateway"
  token=$(e2e3_hex 32)
  printf %s "$token" >"$(e2e2_node_token_file a)"
  e2e3_secret "$token"
  sha=$(printf %s "$token" | sha256sum | cut -d' ' -f1)
  printf '{"nodes":[{"id":"%s","tokenSha256":"%s"}]}' "$(e2e2_node_id a)" "$sha" >"$work/secrets/nodes.json"
  api_key="bmb_$(e2e3_hex 24)"
  quota_key="bmb_$(e2e3_hex 24)"
  e2e3_secret "$api_key"
  e2e3_secret "$quota_key"
  owner="e2e-$(date +%s)-$RANDOM"
  printf '{"keys":[{"id":"main","owner":"%s","key":"%s"},{"id":"quota","owner":"%s-quota","key":"%s"}]}' \
    "$owner" "$api_key" "$owner" "$quota_key" >"$work/secrets/keys.json"
  printf %s "$BBRAFT_TEST_DATABASE_URL" >"$work/secrets/database-url-base"
  printf '%s\n' "$BBRAFT_TEST_DATABASE_URL" >>"$work/secrets/redact.list"
  # activeSandboxes is far above what the stage creates: only the per-minute
  # start limit refuses.
  printf '{"%s":{"activeSandboxes":10,"startsPerMinute":%d}}\n' \
    "$E2E3_QUOTA_PROFILE" "$E2E3_STARTS_PER_MINUTE" >"$work/quota-profiles.json"
  tls_dir=$work/tls
  e2e3_tls_make "$tls_dir" "$E2E3_DOMAIN" || e2e_fail "TLS material"
  while read -r line; do
    e2e3_secret "$line"
  done < <(grep -h -v -e '^-----' "$tls_dir/ca.key" "$tls_dir/server.key" | awk 'length($0) >= 16')
  e2e_new_database || e2e_fail "owned database creation"
  e2e2_garage_start
  # The secret key only: the key id is no secret, and Garage may log it.
  e2e3_secret "$(cat "$work/secrets/s3-secret")"
  echo "object store: Garage on loopback, bucket $E2E2_GARAGE_BUCKET"

  e2e3_server_flags
  local role
  for role in "${E2E3_ROLES[@]}"; do e2e3_role_start "$role"; done
  server_pid=${e2e3_role_pid[api]} # tells the p2 teardown there is a server
  setsid "$work/e2e-p1-proxy" -listen "0.0.0.0:$E2E_PROXY_PORT" -upstream "127.0.0.1:$E2E3_API_PORT" \
    -capture "$work/capture" >"$work/logs/proxy.log" 2>&1 &
  proxy_pid=$!
  e2e3_recv_start
  e2e_wait_for 60 "the api role answers /healthz" \
    curl -fsS -o /dev/null "http://127.0.0.1:$E2E3_API_PORT/healthz"
  e2e_wait_for 60 "the proxy forwards to the api role" curl -fsS -o /dev/null "$api_local/healthz"
  e2e_wait_for 60 "the nodehub role listens for nodes" \
    bash -c "exec 3<>/dev/tcp/127.0.0.1/$E2E3_NODE_PORT"
  e2e_wait_for 60 "the nodehub role's gateway listens" \
    bash -c "exec 3<>/dev/tcp/127.0.0.1/$E2E3_GATEWAY_PORT"
  e2e3_expect 404 edge-up "https://nobody-$E2E3_WEB_PORT.$E2E3_DOMAIN:$E2E3_EDGE_PORT/"
  printf %s "$api_key" | e2e_ok "$B" login --key-stdin --json
  local code
  code=$(e2e3_curl me "$BBRAFT_API_URL/api/v1/me" "header = \"Authorization: Bearer $api_key\"")
  [ "$code" = 200 ] || e2e_fail "GET /me: HTTP $code"
  owner_uuid=$(jq -r '.user.id // empty' "$work/secrets/me.body")
  [ -n "$owner_uuid" ] || e2e_fail "no .user.id from /me"
  api_started=1
  e2e3_roles_alive
  echo "server roles running as separate processes: ${E2E3_ROLES[*]}"
  e2e_pass
}

stage_p3_node() {
  e2e_stage "node"
  # The p2 helper writes the root-owned S3 files; its capacity plan is for two
  # nodes on one host, so the variables are written again here. Capacity stays
  # autodetected; the factors make room for three small guests. Lazy restore
  # needs a chunk cache of 1 GiB. A script that sources this one adds role
  # variables of its own for node a as a JSON object in E2E3_NODE_A_VARS
  # (e2e-p5.sh: the memory snapshot budget, which the role turns into the
  # flag, the lock limit and the capability together).
  E2E2_A_DISK_OC=8.0 e2e2_s3_stage || e2e_fail "the node's object-store files"
  jq -n --arg raw "$E2E3_RAW_RANGE" --arg env "$s3_root/s3.env" --arg secret "$s3_root/s3-secret-access-key" \
    --argjson more "${E2E3_NODE_A_VARS:-null}" '{
    bbraft_node_s3_env_file: $env, bbraft_node_s3_secret_file: $secret,
    bbraft_node_chunk_cache_bytes: 1073741824,
    bbraft_node_raw_port_range: $raw, bbraft_node_health_interval: "1s",
    bbraft_node_cpu_overcommit: "4.0", bbraft_node_memory_overcommit: "3.0",
    bbraft_node_disk_overcommit: "8.0"} + $more' >"$a_vars" || e2e_fail "write node a's role variables"
  chmod 600 "$a_vars"
  ip_forward_prev=$(e2e_ipf_read) || e2e_fail "read net.ipv4.ip_forward"
  ip_forward_set=1
  e2e_ipf_write 1 || e2e_fail "enable net.ipv4.ip_forward"
  echo "ip_forward: prior=$ip_forward_prev enabled=1 (restored and verified in teardown)"
  node_parent=$(mktemp -d "$work/node-parent.XXXXXXXX")
  export BBRAFT_TEST_VM_SETUP=1
  export E2E_NODE_EXTRA_VARS_FILE=$a_vars
  node_started=1
  e2e_node_start "$repo/bin/bbraft-node" "$img_dir" "$(e2e2_node_id a)" \
    "127.0.0.1:$E2E3_NODE_PORT" "$(e2e2_node_token_file a)" "$node_parent/node"
  e2e_node_wait_ready 300
  e2e_node_wait_registered e2e_node_ready_cb
  jq -e '(.features // []) | index("desktop")' "$img_dir/manifest.json" >/dev/null ||
    e2e_fail "the image manifest has no 'desktop' feature: rebuild ubuntu-24.04-v2 or newer"
  e2e2_poll 90 e2e3_features_ok ||
    e2e_fail "the node lacks Phase 3 features: $(e2e3_missing_features "$(e2e3_node_features)") (it reports: $(e2e3_node_features))"
  echo "node features: $(e2e3_node_features)"
  e2e_pass
}

# The one sandbox most stages use, with a web server and an echo server that
# run as units of their own, so stopping the guest agent does not stop them.
stage_p3_sandbox() {
  e2e_stage "sandbox"
  main_id=$(e2e2_create e2e-main)
  e2e_ids+=("$main_id")
  e2e2_wait_ready "$main_id" "$(e2e2_node_id a)" 240
  e2e_ok "$B" exec "$main_id" -- bash -c \
    "mkdir -p /home/user/e2e-web && echo $E2E3_MARKER >/home/user/e2e-web/index.html"
  e2e_ok "$B" exec "$main_id" -- sudo systemd-run --unit=e2e-web --uid=user \
    python3 -m http.server "$E2E3_WEB_PORT" --directory /home/user/e2e-web
  e2e_ok "$B" exec "$main_id" -- sudo systemd-run --unit=e2e-echo --uid=user \
    socat "TCP-LISTEN:$E2E3_ECHO_PORT,fork,reuseaddr" EXEC:cat
  e2e_ok "$B" exec "$main_id" -- curl -fsS --max-time 5 --retry 20 --retry-delay 1 \
    --retry-connrefused "http://127.0.0.1:$E2E3_WEB_PORT/"
  e2e_have "$E2E3_MARKER" "$work/logs/last.out"
  e2e_pass
}

# ---------------------------------------------------------------------------
# Feature stages. Each runs in its own subshell (e2e3_soft): what it sets is
# gone afterwards, and it cleans up after itself with an EXIT trap.
# ---------------------------------------------------------------------------
stage_p3_host_private() {
  e2e_stage "host-private"
  local url base cookie attrs attr location
  url=$(e2e3_host "$main_id" "$E2E3_WEB_PORT" --private)
  [[ $url == https://*".$E2E3_DOMAIN:$E2E3_EDGE_PORT"*_token=* ]] ||
    e2e_fail "the private URL is not an access link on $E2E3_DOMAIN:$E2E3_EDGE_PORT: $url"
  base=$(e2e3_url_base "$url")
  e2e3_expect 401 no-token "$base"
  e2e3_body_has no-token 'This port is private'
  e2e3_expect 401 forged-token "$base?_token=forged-0000000000000000"
  # Not a browser navigation: admitted directly, no redirect.
  e2e3_expect 200 access-link "$url"
  e2e3_body_has access-link "$E2E3_MARKER"
  cookie=$(e2e3_cookie "$url")
  attrs=$(e2e3_header nav set-cookie)
  for attr in Secure HttpOnly; do
    grep -qi "; *$attr" <<<"$attrs" || e2e_fail "the cookie is not $attr"
  done
  location=$(e2e3_header nav location)
  [[ -n $location && $location != *_token=* ]] || e2e_fail "the redirect has no Location, or it keeps the token"
  e2e3_expect 200 with-cookie "$base" "header = \"Cookie: $cookie\""
  e2e3_body_has with-cookie "$E2E3_MARKER"
  echo "no token 401, forged token 401, access link 200, browser navigation 302 + cookie, cookie 200"
  e2e_pass
}

stage_p3_host_public() {
  e2e_stage "host-public"
  local url
  url=$(e2e3_host "$main_id" "$E2E3_WEB_PORT" --public)
  [[ $url != *_token=* ]] || e2e_fail "a public URL carries a token"
  e2e3_expect 200 public "$url"
  e2e3_body_has public "$E2E3_MARKER"
  e2e_pass
}

stage_p3_host_hide() {
  e2e_stage "host-hide"
  local url list=$work/secrets/hosts.json
  url=$(e2e3_host "$main_id" "$E2E3_WEB_PORT" --public)
  e2e3_expect 200 shown "$url"
  e2e_ok "$B" host hide "$main_id" "$E2E3_WEB_PORT"
  e2e3_expect 404 hidden "$url"
  e2e3_body_has hidden 'Not found'
  "$B" host list "$main_id" --json >"$list" || e2e_fail "bbraft host list"
  jq -e --argjson p "$E2E3_WEB_PORT" '[.. | objects | select(.port? == $p)] | length == 0' "$list" >/dev/null ||
    e2e_fail "the hidden port is still listed"
  e2e_pass
}

# The public name of a sandbox is its subdomain, which PATCH changes; `bbraft
# rename` changes the display name and must leave the URL alone.
stage_p3_rename() {
  e2e_stage "rename"
  local old new code auth="header = \"Authorization: Bearer $api_key\""
  old=$(e2e3_host "$main_id" "$E2E3_WEB_PORT" --public)
  new=https://$E2E3_RENAMED-$E2E3_WEB_PORT.$E2E3_DOMAIN:$E2E3_EDGE_PORT/
  e2e3_expect 200 rename-old "$old"
  # The control: the new name is nobody's yet.
  e2e3_expect 404 rename-new-before "$new"
  "$B" rename "$main_id" e2e-main-renamed --json >"$work/secrets/rename.out" 2>&1 || e2e_fail "bbraft rename"
  e2e3_view rename-view "$main_id" || e2e_fail "GET the renamed sandbox"
  jq -e --arg host "${old#https://}" '.sandbox.name == "e2e-main-renamed"
    and (.sandbox.subdomain as $s | $host | startswith($s + "-"))' "$work/secrets/rename-view.body" >/dev/null ||
    e2e_fail "bbraft rename did not change the name, or it changed the subdomain"
  e2e3_expect 200 rename-cli "$old"
  e2e3_body_has rename-cli "$E2E3_MARKER"

  printf '{"subdomain":"%s"}' "$E2E3_RENAMED" >"$work/rename.json"
  code=$(e2e3_curl rename-patch "$BBRAFT_API_URL/api/v1/sandboxes/$main_id" "$auth" \
    'request = "PATCH"' 'header = "Content-Type: application/json"' "data = \"@$work/rename.json\"")
  [ "$code" = 200 ] || e2e_fail "PATCH subdomain: HTTP $code"
  e2e3_expect 200 rename-new "$new"
  e2e3_body_has rename-new "$E2E3_MARKER"
  e2e3_expect 404 rename-old-after "$old"
  e2e3_body_has rename-old-after 'Not found'
  echo "bbraft rename keeps the URL; after PATCH subdomain the new name is 200 and the old one 404"
  e2e_pass
}

stage_p3_origin_rule() {
  e2e_stage "origin-rule"
  local url base cookie foreign
  url=$(e2e3_host "$main_id" "$E2E3_WEB_PORT" --private)
  base=$(e2e3_url_base "$url")
  e2e3_expect 200 route-up "$url"
  cookie=$(e2e3_cookie "$url")
  local -a upgrade=(
    http1.1
    'header = "Connection: Upgrade"'
    'header = "Upgrade: websocket"'
    'header = "Sec-WebSocket-Version: 13"'
    'header = "Sec-WebSocket-Key: AAAAAAAAAAAAAAAAAAAAAA=="'
    "header = \"Cookie: $cookie\""
  )
  foreign=https://other-sandbox-$E2E3_WEB_PORT.$E2E3_DOMAIN:$E2E3_EDGE_PORT
  e2e3_expect 403 foreign-origin "$base" "${upgrade[@]}" "header = \"Origin: $foreign\""
  e2e3_body_has foreign-origin 'Another site may not make this request'
  # The control: the port's own origin passes (the web server ignores the
  # upgrade and answers 200).
  e2e3_expect 200 own-origin "$base" "${upgrade[@]}" "header = \"Origin: $(e2e3_url_origin "$url")\""
  echo "WebSocket upgrade: another sandbox's Origin 403, own Origin 200"
  e2e_pass
}

# e2e3_desktop_post NAME asks for the main sandbox's desktop in its ?vnc=1 form
# and prints the status.
e2e3_desktop_post() {
  e2e3_curl "$1" "$BBRAFT_API_URL/api/v1/sandboxes/$main_id/desktop?vnc=1" \
    "header = \"Authorization: Bearer $api_key\"" 'request = "POST"'
}

e2e3_desktop_url_ready() {
  [ "$(e2e3_desktop_post desktop-url)" = 200 ] &&
    jq -e '.type == "desktop.url" and .provisioning == false and .desktopUrl != ""' \
      "$work/secrets/desktop-url.body" >/dev/null
}

# Nothing but this route starts the desktop, and the answer of the call that
# starts it is always "provisioning": no race.
stage_p3_desktop() {
  e2e_stage "desktop"
  local out=$work/secrets/desktop.json url code state cookie
  e2e3_guest "$main_id" bash -c "systemctl is-active bbraft-desktop.service; true"
  state=$(e2e3_guest_stdout | tr -d '[:space:]')
  [ "$state" = inactive ] || e2e_fail "the desktop unit is '$state' before anyone asked for it, want inactive"
  code=$(e2e3_desktop_post desktop-first)
  [ "$code" = 200 ] || e2e_fail "the first POST desktop?vnc=1: HTTP $code"
  jq -e '.type == "desktop.provisioning" and .provisioning == true and (has("desktopUrl") | not)' \
    "$work/secrets/desktop-first.body" >/dev/null || e2e_fail "the first answer is not desktop.provisioning without a URL"
  e2e2_poll 180 e2e3_desktop_url_ready || e2e_fail "POST desktop?vnc=1 gave no URL within 180s"
  url=$(jq -r '.desktopUrl' "$work/secrets/desktop-url.body")
  [[ $url == *"#token="* && $url != *_token* ]] || e2e_fail "POST desktop?vnc=1 gave a URL without a ticket in its fragment"
  e2e3_secret "$(e2e3_url_ticket "$url")" 40
  "$B" desktop "$main_id" --wait 3m --json >"$out" 2>"$work/secrets/desktop.err" ||
    e2e_fail "bbraft desktop: $(tail -3 "$work/secrets/desktop.err" | e2e_redact)"
  url=$(jq -r 'select(.desktopUrl != null and .desktopUrl != "") | .desktopUrl' "$out" | tail -n 1)
  [[ $url == *"#token="* && $url != *_token* ]] || e2e_fail "bbraft desktop printed no private desktop URL with a fragment ticket"
  e2e3_secret "$(e2e3_url_ticket "$url")" 40
  # A browser navigation without the cookie gets the edge's bootstrap page, not noVNC.
  e2e3_expect 200 novnc-bootstrap "$(e2e3_url_base "$url")" 'header = "Sec-Fetch-Mode: navigate"' 'header = "Accept: text/html"'
  e2e3_body_has novnc-bootstrap "/__bbraft/open"
  [ "$(e2e3_header novnc-bootstrap referrer-policy)" = no-referrer ] || e2e_fail "the bootstrap page sets no Referrer-Policy: no-referrer"
  cookie=$(e2e3_view_cookie "$url")
  e2e3_expect 200 novnc "$(e2e3_url_base "$url")" "header = \"Cookie: $cookie\""
  grep -qi novnc "$work/secrets/novnc.body" || e2e_fail "the desktop page is not noVNC"
  e2e3_expect 401 novnc-no-cookie "$(e2e3_url_base "$url")"
  e2e3_expect 410 novnc-old-token "$(e2e3_url_base "$url")?_token=0123456789abcdef"
  echo "never started: provisioning, then a URL with the ticket in the fragment; bootstrap page, open, noVNC 200 with the cookie, 401 without, 410 for the old _token form"
  e2e_pass
}

# The WebSocket noVNC opens: the bytes of the VNC server itself come through.
stage_p3_desktop_rfb() {
  e2e_stage "desktop-rfb"
  local url cookie host origin rc log=$work/logs/wsprobe-rfb
  e2e2_poll 180 e2e3_desktop_url_ready || e2e_fail "no desktop URL within 180s"
  url=$(jq -r '.desktopUrl' "$work/secrets/desktop-url.body")
  e2e3_secret "$(e2e3_url_ticket "$url")" 40
  cookie=$(e2e3_view_cookie "$url")
  origin=$(e2e3_url_origin "$url")
  host=${origin#https://}
  printf '/websockify\n' >"$work/secrets/ws.request"
  printf '%s\n' "$cookie" >"$work/secrets/ws.cookie"
  rc=0
  e2e3_wsprobe "$host" "$origin" >"$log-nocookie.out" 2>"$log-nocookie.err" || rc=$?
  if [ "$rc" != 1 ] || ! grep -q 'HTTP 401' "$log-nocookie.err"; then
    e2e_fail "the desktop's WebSocket without the cookie: exit $rc, want a 401 refusal: $(head -c 200 "$log-nocookie.err")"
  fi
  rc=0
  e2e3_wsprobe "$host" "$origin" -cookie-file "$work/secrets/ws.cookie" -banner $'RFB 003.008\n' -timeout 15s \
    >"$log.out" 2>"$log.err" || rc=$?
  [ "$rc" = 0 ] || e2e_fail "the desktop's WebSocket: exit $rc, want 101 and the RFB 003.008 banner: $(head -c 200 "$log.err")"
  if ! grep -q '^101 ' "$log.out" || ! grep -q '^banner "RFB 003.008' "$log.out"; then
    e2e_fail "the probe reported no 101 and banner"
  fi
  echo "WebSocket with the cookie and its own Origin: 101, first bytes RFB 003.008; without the cookie 401"
  e2e_pass
}

stage_p3_raw_port() {
  e2e_stage "raw-port"
  local i published="" host port
  e2e_ok "$B" port open "$main_id" "$E2E3_ECHO_PORT" --json
  for ((i = 0; i < 60; i++)); do
    e2e_ok "$B" port list "$main_id" --json
    published=$(jq -r --argjson p "$E2E3_ECHO_PORT" \
      'first(.. | objects | select(.port? == $p and .published? == true)) | "\(.host) \(.hostPort)"' \
      "$work/logs/last.out")
    [ -z "$published" ] || break
    sleep 1
  done
  [ -n "$published" ] || e2e_fail "port $E2E3_ECHO_PORT was not published within 60s"
  read -r host port <<<"$published"
  [ "$port" -ge "${E2E3_RAW_RANGE%-*}" ] && [ "$port" -le "${E2E3_RAW_RANGE#*-}" ] ||
    e2e_fail "published port $port is outside the node's raw range $E2E3_RAW_RANGE"
  e2e2_poll 30 e2e3_echo "$host" "$port" || e2e_fail "no echo through $host:$port"
  e2e_ok "$B" port close "$main_id" "$E2E3_ECHO_PORT"
  e2e2_poll 30 e2e3_echo_gone "$host" "$port" || e2e_fail "$host:$port still answers after close"
  echo "bytes round-tripped through the published address; closed port no longer answers"
  e2e_pass
}

e2e3_udp_echo() { # HOST PORT: exit 0 echoed, 3 nothing came back
  e2e_client "$work/e2e-p3-edgeprobe" udp -connect "$1:$2" -prefix echo: -timeout 3s
}
e2e3_udp_gone() { # only "nothing came back" counts, not a failure of the probe
  e2e_run_rc "$work/logs/udp-gone.out" e2e3_udp_echo "$@"
  [ "$E2E_RC" = 3 ]
}

stage_p3_raw_port_udp() {
  e2e_stage "raw-port-udp"
  local i published="" host port
  e2e3_serve
  e2e_ok "$B" port open "$main_id" "$E2E3_UDP_PORT" --udp --json
  for ((i = 0; i < 60; i++)); do
    e2e_ok "$B" port list "$main_id" --json
    published=$(jq -r --argjson p "$E2E3_UDP_PORT" \
      'first(.ports[] | select(.port == $p and .protocol == "udp" and .published == true)) | "\(.host) \(.hostPort)"' \
      "$work/logs/last.out")
    [ -z "$published" ] || break
    sleep 1
  done
  [ -n "$published" ] || e2e_fail "UDP port $E2E3_UDP_PORT was not published within 60s"
  read -r host port <<<"$published"
  [ "$port" -ge "${E2E3_RAW_RANGE%-*}" ] && [ "$port" -le "${E2E3_RAW_RANGE#*-}" ] ||
    e2e_fail "published port $port is outside the node's raw range $E2E3_RAW_RANGE"
  e2e2_poll 20 e2e3_udp_echo "$host" "$port" || e2e_fail "no datagram came back through $host:$port"
  e2e_ok "$B" port close "$main_id" "$E2E3_UDP_PORT" --udp
  e2e2_poll 20 e2e3_udp_gone "$host" "$port" || e2e_fail "$host:$port still echoes after close: $(tail -1 "$work/logs/udp-gone.out")"
  echo "a random datagram came back from the sandbox through the published address; after close nothing does"
  e2e_pass
}

stage_p3_forward() {
  e2e_stage "forward"
  local log=$work/logs/forward.log
  trap e2e3_forward_kill EXIT
  ! e2e3_forward_get || e2e_fail "something answers on the local port before bbraft forward runs"
  e2e3_forward_start "$log" "$E2E3_WEB_PORT" "$E2E3_FORWARD_PORT"
  e2e2_poll 60 e2e3_forward_get ||
    e2e_fail "nothing answered through the forward: $(tail -3 "$log" | e2e_redact)"
  e2e3_forward_announced "$log" false "$E2E3_FORWARD_PORT"
  e2e3_forward_interrupt "$log"
  ! e2e3_forward_get || e2e_fail "the local port still answers after bbraft forward exited"
  echo "curl to the local port reached the sandbox; SIGINT ended the command with status 0"
  e2e_pass
}

# The other direction: a process in the sandbox reaches a service that listens
# on the client's loopback only.
stage_p3_forward_reverse() {
  e2e_stage "forward-reverse"
  local log=$work/logs/forward-reverse.log
  trap e2e3_forward_kill EXIT
  mkdir -p "$work/client-web"
  echo "$E2E3_CLIENT_MARKER" >"$work/client-web/index.html"
  e2e_client python3 -m http.server "$E2E3_CLIENT_PORT" --bind 127.0.0.1 --directory "$work/client-web" \
    >"$work/logs/client-web.log" 2>&1 &
  e2e_wait_for 20 "the client-side service answers" \
    e2e_client curl -fsS --max-time 3 -o /dev/null "http://127.0.0.1:$E2E3_CLIENT_PORT/"
  e2e3_reverse_closed || e2e_fail "port $E2E3_REVERSE_PORT is open in the sandbox before bbraft forward runs"
  e2e3_forward_start "$log" "$E2E3_REVERSE_PORT" "$E2E3_CLIENT_PORT" --reverse
  e2e2_poll 60 e2e3_reverse_get ||
    e2e_fail "the sandbox did not reach the client-side service: $(tail -3 "$log" | e2e_redact)"
  e2e3_forward_announced "$log" true "$E2E3_REVERSE_PORT"
  e2e3_forward_interrupt "$log"
  e2e2_poll 20 e2e3_reverse_closed || e2e_fail "port $E2E3_REVERSE_PORT is still open in the sandbox after bbraft forward exited"
  echo "a process in the sandbox reached the client-side service; SIGINT: status 0, and the sandbox's port closed"
  e2e_pass
}

# e2e3_view_forward VIEW: `bbraft VIEW --forward` starts the view and serves it on
# the client's loopback: noVNC's page, and through its WebSocket the bytes of the
# VNC server itself. No URL of the edge and no ticket is involved.
e2e3_view_page() {
  e2e_client curl -fsS --max-time 5 "http://127.0.0.1:$E2E3_FORWARD_PORT/vnc.html" 2>/dev/null | grep -qi novnc
}
e2e3_view_forward() {
  local log=$work/logs/$1-forward.log
  ! e2e3_view_page || e2e_fail "something answers on the local port before bbraft $1 --forward runs"
  e2e_cli "$1" "$main_id" --forward --local "$E2E3_FORWARD_PORT" --wait 3m --json >"$log" 2>&1 &
  fwd_pid=$!
  e2e2_poll 200 e2e3_view_page || e2e_fail "no noVNC page through bbraft $1 --forward: $(tail -3 "$log" | e2e_redact)"
  head -1 "$log" | jq -e --arg id "$main_id" --arg view "$1" --arg url "http://127.0.0.1:$E2E3_FORWARD_PORT/vnc.html?autoconnect=1&resize=remote" \
    '.event == "view" and .id == $id and .view == $view and .url == $url' >/dev/null ||
    e2e_fail "bbraft $1 --forward announced something else: $(head -1 "$log" | e2e_redact)"
  e2e3_forward_announced "$log" false "$E2E3_FORWARD_PORT"
  e2e_client python3 -c '
import socket, sys
s = socket.create_connection(("127.0.0.1", int(sys.argv[1])), 15)
s.sendall(b"GET /websockify HTTP/1.1\r\nHost: 127.0.0.1\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
          b"Sec-WebSocket-Key: MDEyMzQ1Njc4OWFiY2RlZg==\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: binary\r\n\r\n")
got = b""
while b"RFB 003.008\n" not in got:
    piece = s.recv(4096)
    if not piece:
        sys.exit("the connection ended after %d bytes: %r" % (len(got), got[:80]))
    got += piece
sys.exit(0 if got.startswith(b"HTTP/1.1 101 ") else "no 101: %r" % got[:80])
' "$E2E3_FORWARD_PORT" || e2e_fail "no RFB banner through bbraft $1 --forward"
  e2e3_forward_interrupt "$log"
  ! e2e3_view_page || e2e_fail "the local port still answers after bbraft $1 --forward exited"
}
stage_p3_desktop_forward() {
  e2e_stage "desktop-forward"
  trap e2e3_forward_kill EXIT
  e2e3_view_forward desktop
  e2e3_view_forward browser
  echo "desktop and browser: noVNC's page and the RFB 003.008 banner through SSH; SIGINT ended each with status 0"
  e2e_pass
}

# The in-VM command is `host`; its calls reach the server through the guest
# call pump of the api role.
stage_p3_guest_calls() {
  e2e_stage "guest-calls"
  local list=$work/secrets/hosts.json
  e2e3_host "$main_id" "$E2E3_WEB_PORT" --private >/dev/null
  e2e3_guest "$main_id" host list
  e2e3_guest_stdout | grep -qE "^${E2E3_WEB_PORT}[[:space:]]" ||
    e2e_fail "host list inside the sandbox does not show port $E2E3_WEB_PORT"
  e2e3_guest "$main_id" host "$E2E3_GUEST_PORT" --public
  "$B" host list "$main_id" --json >"$list" || e2e_fail "bbraft host list"
  jq -e --argjson p "$E2E3_GUEST_PORT" '[.. | objects | select(.port? == $p)] | length >= 1' "$list" >/dev/null ||
    e2e_fail "the port hosted from inside is not listed outside"
  e2e3_guest "$main_id" host hide "$E2E3_GUEST_PORT"
  echo "in-VM host list, host and host hide worked through the guest call pump"
  e2e_pass
}

# e2e3_throughput PATH_NAME PORT URL downloads 1 GiB of random bytes, made while
# they are sent, and prints a line of results. The same download over the
# sandbox's own loopback shows what the source can do.
e2e3_throughput() {
  local out=$work/logs/throughput-$1.out id=big-$1 source sha rate guest
  e2e3_guest "$main_id" curl -fsS -o /dev/null -w '%{speed_download}' \
    "http://127.0.0.1:$2/big?id=source-$1&bytes=268435456"
  source=$(e2e3_guest_stdout | awk '{ printf "%.1f", $1 / 1e6 }')
  e2e3_edgeprobe "$out" fetch "$3" "/big?id=$id&bytes=$E2E3_BIG_BYTES" -timeout 15m
  [ "$E2E_RC" = 0 ] || e2e_fail "the $1 download failed: $(tail -1 "$out")"
  grep -q "^bytes=$E2E3_BIG_BYTES " "$out" || e2e_fail "the $1 download has the wrong size: $(tail -1 "$out")"
  sha=$(sed -nE 's/.* sha256=([0-9a-f]{64}) .*/\1/p' "$out")
  rate=$(sed -nE 's/.* mb_per_s=([0-9.]+)$/\1/p' "$out")
  e2e3_guest "$main_id" curl -fsS "http://127.0.0.1:$2/sha?id=$id"
  guest=$(e2e3_guest_stdout | tr -d '[:space:]')
  [ -n "$sha" ] && [ "$guest" = "$sha" ] || e2e_fail "the $1 download: sha256 '$guest' sent, '$sha' received"
  # The control: another download is other bytes, so equal sums mean something.
  e2e3_guest "$main_id" curl -fsS "http://127.0.0.1:$2/sha?id=source-$1"
  [ "$(e2e3_guest_stdout | tr -d '[:space:]')" != "$sha" ] || e2e_fail "two random downloads have one sha256"
  echo "throughput $1: $rate MB/s through the edge (the source alone: $source MB/s), 1 GiB, sha256 equal"
}

stage_p3_throughput() {
  e2e_stage "throughput"
  local url
  e2e3_serve
  url=$(e2e3_host "$main_id" "$E2E3_SERVE_PORT" --public)
  jq -e '.localhost == false' "$work/secrets/host.json" >/dev/null || e2e_fail "the port is hosted with localhost"
  e2e3_expect 200 ping "${url%/}/ping"
  e2e3_throughput address "$E2E3_SERVE_PORT" "$url"
  # The loopback-only service is out of reach of the first path, so the second
  # download really takes the other one, through the guest agent.
  url=$(e2e3_host "$main_id" "$E2E3_SERVE_LO_PORT" --public)
  e2e3_expect 502 ping-lo-address "${url%/}/ping"
  url=$(e2e3_host "$main_id" "$E2E3_SERVE_LO_PORT" --public --localhost)
  jq -e '.localhost == true' "$work/secrets/host.json" >/dev/null || e2e_fail "the port is hosted without localhost"
  e2e3_expect 200 ping-lo "${url%/}/ping"
  e2e3_throughput localhost "$E2E3_SERVE_LO_PORT" "$url"
  e2e_pass
}

# 200 TCP connections of their own to the edge. The server in the sandbox holds
# every request until all 200 are there, so all are served at the same time or
# none is.
stage_p3_concurrency() {
  e2e_stage "concurrency"
  local url out=$work/logs/concurrency.out n=$E2E3_CONNECTIONS
  e2e3_serve
  url=$(e2e3_host "$main_id" "$E2E3_SERVE_PORT" --public)
  e2e3_expect 200 conns-ping "${url%/}/ping"
  e2e3_edgeprobe "$out" conns "$url" "/wait?group=all&size=$n&limit=45" -n "$n" -timeout 90s
  [ "$E2E_RC" = 0 ] || e2e_fail "$n connections at once: $(tail -1 "$out")"
  if ! grep -qx "open=$n" "$out" || ! grep -qx "served=$n" "$out"; then
    e2e_fail "the probe did not open and serve $n connections"
  fi
  # The control: with one connection too few the server answers nobody.
  sleep 5
  e2e3_edgeprobe "$out" conns "$url" "/wait?group=short&size=$((n + 1))&limit=5" -n "$n" -timeout 60s
  if [ "$E2E_RC" != 1 ] || ! grep -q "$n of $n connections failed" "$out"; then
    e2e_fail "the server answered $n requests while it waited for $((n + 1)): exit $E2E_RC, $(tail -1 "$out")"
  fi
  echo "$n TCP connections open at once, each request held until all $n were in the sandbox, each got its own answer"
  e2e_pass
}

stage_p3_webhooks() {
  e2e_stage "webhooks"
  local hook
  e2e3_webhook_create webhook /hook sandbox.ready sandbox.archived sandbox.degraded \
    sandbox.recovered sandbox.hydrated sandbox.error
  hook=$(e2e2_create e2e-hook)
  e2e3_wait_delivery sandbox.ready "$hook" 60
  e2e_ok "$B" stop "$hook" --json
  e2e2_wait_stopped "$hook"
  e2e3_wait_delivery sandbox.archived "$hook" 60
  e2e2_delete "$hook"
  echo "ready and archived delivered, signature verified, X-Ascii-* and X-Bbraft-* headers equal"
  e2e_pass
}

# A webhook of its own. A delivery made before the rotation verifies with the
# old secret only, one made after it with the new one only.
stage_p3_webhook_rotate() {
  e2e_stage "webhook-rotate"
  local id hook out=$work/logs/rotate.out
  e2e3_webhook_create rotate-old /rotate sandbox.ready sandbox.archived
  hook=$(e2e3_webhook_id rotate-old) || e2e_fail "webhook create returned no id"
  id=$(e2e2_create e2e-rotate)
  e2e3_wait_delivery sandbox.ready "$id" 60 rotate-old /rotate
  "$B" webhook rotate "$hook" --json >"$work/secrets/rotate-new.json" 2>"$work/secrets/rotate-new.err" ||
    e2e_fail "bbraft webhook rotate: $(tail -3 "$work/secrets/rotate-new.err" | e2e_redact)"
  e2e3_webhook_secret rotate-new.json rotate-new
  ! cmp -s "$work/secrets/rotate-old.secret" "$work/secrets/rotate-new.secret" || e2e_fail "the rotation kept the secret"
  e2e_ok "$B" stop "$id" --json
  e2e2_wait_stopped "$id"
  e2e3_wait_delivery sandbox.archived "$id" 60 rotate-new /rotate
  local pair
  for pair in "rotate-old sandbox.archived" "rotate-new sandbox.ready"; do
    e2e3_recv_check "$out" "${pair% *}" /rotate "${pair#* }" "$id"
    if [ "$E2E_RC" != 1 ] || ! grep -q 'the signature does not verify' "$out"; then
      e2e_fail "the ${pair#* } delivery with the ${pair% *} secret: exit $E2E_RC, want a signature that does not verify"
    fi
  done
  e2e_ok "$B" webhook remove "$hook" --json
  e2e2_delete "$id"
  echo "after webhook rotate a new delivery verifies with the new secret and not with the old one"
  e2e_pass
}

# e2e3_hydrated_after_ready ID: the hydrated event is a later transaction than
# the ready one. An eager restore writes both in one, with one timestamp.
e2e3_hydrated_after_ready() {
  [ "$(e2e2_sql "SELECT count(*) FROM public.sandbox_events h JOIN public.sandbox_events r USING (sandbox_id)
    WHERE h.sandbox_id=:'id' AND h.type='sandbox.hydrated' AND r.type='state.ready'
      AND h.created_at > r.created_at" -v id="$1")" = 1 ]
}

stage_p3_webhook_hydrated() {
  e2e_stage "webhook-hydrated"
  local id mark
  [ -s "$work/secrets/webhook.secret" ] || e2e_fail "no webhook registered (the webhooks stage failed)"
  [ "$(e2e2_sql "SELECT lazy_restore::text FROM public.nodes WHERE id=:'n'" -v n="$(e2e2_node_id a)")" = true ] ||
    e2e_fail "the node does not restore lazily (it needs the object store, a 1 GiB chunk cache and a capable QEMU)"
  # Data no boot reads. The node starts to copy the disk when every chunk was
  # read or after 30 s, so this keeps the copy from ending before ready.
  e2e_ok "$B" exec "$main_id" -- bash -c "head -c 67108864 /dev/urandom >/home/user/e2e-ballast && sync"
  e2e3_save "$main_id" e2e-p3-hydrate
  e2e_ok "$B" exec "$main_id" -- rm /home/user/e2e-ballast
  mark=$(e2e3_event_mark)
  id=$(e2e3_create_from e2e-p3-hydrate)
  e2e2_wait_ready "$id" "$(e2e2_node_id a)" 240
  e2e3_wait_new_delivery sandbox.hydrated "$id" "$mark" 240
  e2e3_hydrated_after_ready "$id" || e2e_fail "sandbox.hydrated was recorded together with state.ready: the restore was not lazy"
  e2e_ok "$B" exec "$id" -- cat /home/user/e2e-web/index.html
  e2e_have "$E2E3_MARKER" "$work/logs/last.out"
  # The control: a sandbox that was not restored has no such delivery.
  e2e3_recv_check "$work/logs/hydrated-none.out" webhook /hook sandbox.hydrated "$main_id"
  [ "$E2E_RC" = 3 ] || e2e_fail "the main sandbox, never restored, has a sandbox.hydrated delivery (exit $E2E_RC)"
  e2e2_delete "$id"
  e2e_ok "$B" snapshot rm e2e-p3-hydrate
  echo "a lazily restored sandbox was ready first and delivered sandbox.hydrated later, signature verified"
  e2e_pass
}

# The fault is in the object store: the manifest of a saved snapshot is deleted
# from this run's bucket, so the restore fails for good.
stage_p3_webhook_error() {
  e2e_stage "webhook-error"
  local src id mark key chain code reason
  [ -s "$work/secrets/webhook.secret" ] || e2e_fail "no webhook registered (the webhooks stage failed)"
  src=$(e2e2_create e2e-error-source)
  e2e3_save "$src" e2e-p3-gone
  # The control: until the manifest is gone, the snapshot restores.
  id=$(e2e3_create_from e2e-p3-gone)
  e2e2_wait_ready "$id" "$(e2e2_node_id a)" 240
  e2e2_delete "$id"
  key=$(e2e2_sql "SELECT s.manifest_key FROM public.saved_snapshots v JOIN public.snapshots s ON s.id=v.generation_id
    WHERE v.owner_id=:'o'::uuid AND v.name='e2e-p3-gone' AND v.is_current AND v.deleted_at IS NULL" -v o="$owner_uuid")
  chain=$(e2e2_sql "SELECT chain_id FROM public.sandboxes WHERE id=:'id'" -v id="$src")
  [ -n "$chain" ] && [[ $key == "manifests/$chain/"* ]] || e2e_fail "the manifest key '$key' is not of the source's chain '$chain'"
  code=$(e2e3_s3 manifest-head "$key" head)
  [ "$code" = 200 ] || e2e_fail "the manifest is not in this run's bucket: HTTP $code"
  code=$(e2e3_s3 manifest-delete "$key" 'request = "DELETE"')
  [ "$code" = 204 ] || [ "$code" = 200 ] || e2e_fail "delete the manifest: HTTP $code"
  code=$(e2e3_s3 manifest-gone "$key" head)
  [ "$code" = 404 ] || e2e_fail "the manifest is still there after the delete: HTTP $code"
  mark=$(e2e3_event_mark)
  id=$(e2e3_create_from e2e-p3-gone)
  e2e2_poll 240 e2e2_state_is "$id" error || e2e_fail "a restore without its manifest did not end in state error within 240s"
  e2e3_view error-view "$id" || e2e_fail "GET the failed sandbox"
  reason=$(jq -r '.sandbox.error // empty' "$work/secrets/error-view.body")
  [ "$reason" = snapshot_not_found ] || e2e_fail "the sandbox's error is '$reason', want snapshot_not_found"
  e2e3_wait_new_delivery sandbox.error "$id" "$mark" 60 >"$work/logs/error-delivery.out"
  cat "$work/logs/error-delivery.out"
  grep -q ' state=error ' "$work/logs/error-delivery.out" || e2e_fail "the sandbox.error delivery does not say state error"
  e2e2_delete "$id"
  e2e_ok "$B" snapshot rm e2e-p3-gone
  e2e2_delete "$src"
  echo "manifest deleted from the bucket: the restore ends in error, snapshot_not_found, and sandbox.error is delivered"
  e2e_pass
}

# e2e3_crash_wait ATTEMPT SECONDS SANDBOX MARK waits until that attempt was
# refused with 500 and the next one is at least four seconds away.
e2e3_crash_wait() {
  e2e2_poll "$2" e2e3_delivery_is pending "$1" 500 4 flaky sandbox.ready "$3" "$4" ||
    e2e_fail "the delivery is not waiting after attempt $1 (row: ${delivery_row:-none})"
}

# e2e3_crash_kept ATTEMPT SANDBOX MARK ID: with the processes gone, the same
# delivery is still waiting, so the kill fell into the backoff.
e2e3_crash_kept() {
  e2e3_delivery_is pending "$1" 500 1 flaky sandbox.ready "$2" "$3" && [ "${delivery_row%%:*}" = "$4" ] ||
    e2e_fail "after the kill the delivery is not waiting for attempt $(($1 + 1)) any more (row: ${delivery_row:-none}); want $4"
}

# The receiver refuses the first two attempts with 500. The webhooks role is
# killed with -9 while the delivery waits for attempt 2, then every role while
# it waits for attempt 3. The waits are the real ones, 10 s and 40 s.
stage_p3_webhook_crash() {
  e2e_stage "webhook-crash"
  local id mark evt events boot out=$work/logs/crash-check.out role
  trap e2e3_roles_restore EXIT
  events=$(e2e3_health_events) || e2e_fail "count the health events"
  e2e3_guest "$main_id" cat /proc/sys/kernel/random/boot_id
  boot=$(e2e3_guest_stdout)
  [ -n "$boot" ] || e2e_fail "no boot id of the main sandbox"
  e2e3_webhook_create flaky /flaky sandbox.ready
  mark=$(e2e3_event_mark)
  # Not `bbraft new`, which returns some time after ready: the first wait is
  # only 10 s long and starts with the ready event.
  id=$(e2e3_create '{"type":"small","name":"e2e-crash","ttlSeconds":7200}')

  e2e3_crash_wait 1 240 "$id" "$mark"
  evt=${delivery_row%%:*}
  echo "attempt 1 refused, waiting: $delivery_row"
  e2e3_roles_kill9 webhooks
  e2e3_crash_kept 1 "$id" "$mark" "$evt"
  echo "webhooks role killed and gone, still waiting: $delivery_row"
  e2e3_role_start webhooks

  e2e3_crash_wait 2 90 "$id" "$mark"
  [ "${delivery_row%%:*}" = "$evt" ] || e2e_fail "attempt 2 belongs to ${delivery_row%%:*}, not to $evt"
  echo "attempt 2 refused, waiting: $delivery_row"
  e2e3_roles_kill9 "${E2E3_ROLES[@]}"
  ! e2e3_port_open "$E2E3_API_PORT" || e2e_fail "the api port is open with every role killed"
  e2e3_crash_kept 2 "$id" "$mark" "$evt"
  echo "every role killed and gone, still waiting: $delivery_row"
  for role in "${E2E3_ROLES[@]}"; do e2e3_role_start "$role"; done
  e2e3_node_back

  e2e2_poll 120 e2e3_delivered flaky sandbox.ready "$id" "$mark" ||
    e2e_fail "not delivered within 120s of the restart (row: ${delivery_row:-none})"
  [ "${delivery_row%%:*}" = "$evt" ] || e2e_fail "delivered ${delivery_row%%:*}, not $evt"
  e2e3_recv_check "$out" flaky /flaky sandbox.ready "$id" -retried
  [ "$E2E_RC" = 0 ] || e2e_fail "the receiver's record is not 500, 500, 204 of one delivery: $(tail -1 "$out")"
  [ "$(grep -cF "id=$evt " "$out")" = 3 ] || e2e_fail "not all three attempts carry $evt"
  cat "$out"

  e2e3_roles_alive
  e2e3_guest "$main_id" cat /proc/sys/kernel/random/boot_id
  [ "$(e2e3_guest_stdout)" = "$boot" ] || e2e_fail "the main sandbox was restarted by the outage"
  e2e3_health_quiet "$events"
  e2e_ok "$B" webhook remove "$(e2e3_webhook_id flaky)" --json
  e2e2_delete "$id"
  echo "same evt_ id on all attempts, final attempt 3 or more, every signature valid; the node reconnected and the sandbox kept running"
  e2e_pass
}

# With the node hub down no node can be probed, so a failFast create is refused.
# The refusal must not use up one of the account's two starts per minute.
stage_p3_failfast() {
  e2e_stage "failfast"
  local code t0 took events rows
  local create='{"type":"small","ttlSeconds":3600,"failFast":true}'
  trap 'e2e3_roles_restore; e2e3_quota_sweep' EXIT
  events=$(e2e3_health_events) || e2e_fail "count the health events"
  e2e3_quota_account
  rows=$(e2e2_sql "SELECT count(*) FROM public.sandboxes")
  t0=$SECONDS
  e2e3_roles_kill9 nodehub
  code=$(e2e3_quota_create failfast-refused "$create")
  [ "$code" = 503 ] || e2e_fail "a failFast create without a reachable node: HTTP $code, want 503"
  jq -e '.ok == false and .code == "no_ready_machine"' "$work/secrets/failfast-refused.body" >/dev/null ||
    e2e_fail "the refusal's code is not no_ready_machine"
  e2e3_quota_used_is 0 || e2e_fail "bbraft limits counts the refused create as a start: $(jq -c '.starts.minute' "$work/logs/quota-limits.out")"
  [ "$(e2e2_sql "SELECT count(*) FROM public.sandboxes")" = "$rows" ] || e2e_fail "the refused create left a sandbox row"
  e2e3_role_start nodehub
  e2e3_node_back
  took=$((SECONDS - t0))
  [ "$took" -le "$E2E3_HUB_OUTAGE" ] || e2e_fail "the node was away for ${took}s, want at most ${E2E3_HUB_OUTAGE}s"
  # The control: the same create, with the node back, is accepted and counted.
  code=$(e2e3_quota_create failfast-accepted "$create")
  [ "$code" = 202 ] || e2e_fail "the same create with the node back: HTTP $code, want 202"
  e2e3_quota_used_is 1 || e2e_fail "bbraft limits does not count the accepted create: $(jq -c '.starts.minute' "$work/logs/quota-limits.out")"
  e2e3_health_quiet "$events"
  e2e3_quota_sweep || e2e_fail "delete the quota account's sandboxes"
  echo "failFast refused 503 no_ready_machine: 0 starts used; the same create accepted: 1 (node away ${took}s)"
  e2e_pass
}

stage_p3_quotas() {
  e2e_stage "quotas"
  local code retry i problem policy limit create='{"type":"small","ttlSeconds":3600}'
  trap e2e3_quota_sweep EXIT
  # activeSandboxes is far above what the stage creates: only the per-minute
  # start limit refuses.
  e2e3_quota_account
  for ((i = 1; i <= E2E3_STARTS_PER_MINUTE; i++)); do
    code=$(e2e3_quota_create quota-create "$create")
    [ "$code" = 202 ] || e2e_fail "create $i within the limit: HTTP $code"
  done
  code=$(e2e3_quota_create quota-refused "$create")
  [ "$code" = 429 ] || e2e_fail "create $i, over the limit: HTTP $code, want 429"
  jq -e '.ok == false and .code == "rate_limited"' "$work/secrets/quota-refused.body" >/dev/null ||
    e2e_fail "the refusal's code is not rate_limited"
  retry=$(e2e3_header quota-refused retry-after)
  policy=$(e2e3_header quota-refused ratelimit-policy)
  limit=$(e2e3_header quota-refused ratelimit)
  problem=$(e2e3_ratelimit_check "$policy" "$limit" "$retry" "$E2E3_STARTS_PER_MINUTE")
  [ -z "$problem" ] || e2e_fail "the 429's headers: $problem"
  BBRAFT_API_KEY=$quota_key e2e_ok "$B" limits --json
  jq -e --argjson n "$E2E3_STARTS_PER_MINUTE" \
    '.starts.minute.limit == $n and .starts.minute.remaining == 0 and .canStart == false' \
    "$work/logs/last.out" >/dev/null || e2e_fail "bbraft limits does not show the exhausted minute window"
  e2e3_quota_sweep || e2e_fail "delete the quota account's sandboxes"
  echo "$E2E3_STARTS_PER_MINUTE creates accepted, the next 429 rate_limited (Retry-After: $retry; RateLimit: $limit; RateLimit-Policy: $policy); bbraft limits shows 0 left"
  e2e_pass
}

# e2e3_health_drop makes the main sandbox drop what arrives on the guest agent's
# health port. The agent picks the port at start, so it is read in the guest: the
# listener of the main process of bbraft-guest.service (the agent server is the same
# binary, bbraft-agent-server.service, and listens too: a lookup by name finds both).
e2e3_health_drop() {
  local port
  e2e3_guest "$main_id" bash -c "p=\$(systemctl show -p MainPID --value bbraft-guest.service); sudo ss -H -ltnp | awk -v p=\"\$p\" 'index(\$0, \"pid=\" p \",\") { n = split(\$4, a, \":\"); print a[n] }' | sort -u"
  port=$(e2e3_guest_stdout) # drops the newlines at the end; one between two ports stays and is refused
  [[ $port =~ ^[0-9]+$ ]] || e2e_fail "the guest agent's health port is '$port', want one port"
  e2e_ok "$B" exec "$main_id" -- sudo nft "add table inet e2e_health; add chain inet e2e_health input { type filter hook input priority -10; }; add rule inet e2e_health input tcp dport $port counter drop"
}
e2e3_health_undrop() { "$B" exec "$main_id" -- sudo nft delete table inet e2e_health >/dev/null 2>&1 || true; }

# e2e3_health_bounce REASON DEGRADE_SECONDS RECOVER_SECONDS MARK UNDO...: the
# fault is already there; wants degraded with REASON, runs UNDO, wants ok, and
# the deliveries of both events of this very round.
e2e3_health_bounce() {
  local reason=$1 down=$2 up=$3 mark=$4
  shift 4
  e2e2_poll "$down" e2e3_health_is degraded || e2e_fail "health did not become degraded ($reason) within ${down}s"
  jq -e --arg r "$reason" '.sandbox.healthReason == $r and .sandbox.degradedSince != null' \
    "$work/secrets/health.body" >/dev/null || e2e_fail "degraded without reason $reason and degradedSince"
  e2e3_wait_new_delivery sandbox.degraded "$main_id" "$mark" 30
  "$@"
  e2e2_poll "$up" e2e3_health_is ok || e2e_fail "health did not recover from $reason within ${up}s"
  e2e3_wait_new_delivery sandbox.recovered "$main_id" "$mark" 30
}

e2e3_health_dropped() { # commands still run, and the rule did drop packets; then it goes
  e2e_ok "$B" exec "$main_id" -- sudo nft list table inet e2e_health
  grep -qE 'counter packets [1-9]' "$work/logs/last.out" || e2e_fail "the rule in the sandbox dropped nothing"
  e2e_ok "$B" exec "$main_id" -- sudo nft delete table inet e2e_health
}

stage_p3_health() {
  e2e_stage "health"
  local mark
  [ -s "$work/secrets/webhook.secret" ] || e2e_fail "no webhook registered (the webhooks stage failed)"
  e2e2_poll 60 e2e3_health_is ok || e2e_fail "the sandbox is not healthy to begin with"
  trap e2e3_health_undrop EXIT
  mark=$(e2e3_event_mark)
  e2e3_health_drop
  e2e3_health_bounce network_unreachable 60 60 "$mark" e2e3_health_dropped
  # The other reason. A transient unit stops the agent and starts it again:
  # nothing can be run in the sandbox while it is down.
  mark=$(e2e3_event_mark)
  e2e_ok "$B" exec "$main_id" -- sudo systemd-run --unit=e2e-agent-bounce sh -c \
    "sleep 2; systemctl stop bbraft-guest; sleep $E2E3_AGENT_DOWN; systemctl start bbraft-guest"
  e2e3_health_bounce guest_agent_unreachable "$E2E3_AGENT_DOWN" $((E2E3_AGENT_DOWN + 90)) "$mark" true
  echo "health port dropped in the guest, then the agent stopped: degraded with each reason, then ok; all four deliveries verified"
  e2e_pass
}

# A second api role with a tiny limit, so the one the other stages use keeps
# its default.
stage_p3_ip_limit() {
  e2e_stage "ip-limit"
  local base=http://127.0.0.1:$E2E3_LIMITED_API_PORT auth code i
  setsid "$repo/bin/bbraft-server" -roles api "${e2e3_flags[@]}" \
    -server.listen "127.0.0.1:$E2E3_LIMITED_API_PORT" -server.ip-rate-limit "$E2E3_IP_LIMIT" \
    >"$work/logs/server-api-limited.log" 2>&1 &
  e2e3_limited_pid=$!
  trap 'e2e_reap_daemon "$e2e3_limited_pid" 25' EXIT
  e2e_wait_for 60 "the second api role answers /healthz" curl -fsS -o /dev/null "$base/healthz"
  auth="header = \"Authorization: Bearer $api_key\""
  for ((i = 1; i <= E2E3_IP_LIMIT; i++)); do
    code=$(e2e3_curl ip-limit "$base/api/v1/me" "$auth")
    [ "$code" = 200 ] || e2e_fail "request $i of $E2E3_IP_LIMIT: HTTP $code, want 200"
  done
  code=$(e2e3_curl ip-limit "$base/api/v1/me" "$auth")
  [ "$code" = 429 ] || e2e_fail "request $i, over the limit: HTTP $code, want 429"
  jq -e '.ok == false and .code == "IP_RATE_LIMIT_EXCEEDED"' "$work/secrets/ip-limit.body" >/dev/null ||
    e2e_fail "the refusal's code is not IP_RATE_LIMIT_EXCEEDED"
  code=$(e2e3_curl ip-limit-health "$base/healthz")
  [ "$code" = 200 ] || e2e_fail "/healthz is limited too: HTTP $code"
  echo "$E2E3_IP_LIMIT requests answered, the next 429 IP_RATE_LIMIT_EXCEEDED; /healthz not counted"
  e2e_pass
}

# The command docs/deploy.md gives for trying an upgrade's migrations on a copy
# of the database, run with the documented flags on an empty database. It proves
# the command, not the upgrade of a filled database.
stage_p3_migration_rehearsal() {
  e2e_stage "migration-rehearsal"
  local newest files version log=$work/logs/server-rehearsal.log flags have
  trap e2e3_rehearsal_cleanup EXIT
  files=$(find "$repo/internal/db/migrations" -name '[0-9]*.sql' | wc -l)
  newest=$(find "$repo/internal/db/migrations" -name '[0-9]*.sql' -printf '%f\n' | sort | tail -n 1)
  newest=$((10#${newest%%_*}))
  e2e3_copydb_create || e2e_fail "create the rehearsal database"
  # The control: nothing is there before the command runs.
  [ "$(e2e3_copydb_sql "SELECT to_regclass('public.goose_db_version') IS NULL")" = t ] ||
    e2e_fail "the rehearsal database is not empty"
  (umask 077; e2e3_hex 32 >"$work/secrets/rehearsal-gateway.token")
  e2e3_secret "$(cat "$work/secrets/rehearsal-gateway.token")"
  local -a args=(
    -roles edge
    -edge.domain on.example.com
    -edge.listen "127.0.0.1:$E2E3_REHEARSAL_PORT"
    -edge.tls-mode off
    -node.gateway-dial 127.0.0.1:1
    -node.gateway-token-file "$work/secrets/rehearsal-gateway.token"
    -database.url-file "$work/secrets/database-url-copy"
    -secrets.master-key-file "$work/secrets/master.key"
  )
  flags=$(printf '%s\n' "${args[@]}" | grep -E '^-' | tr '\n' ' ')
  have=$(e2e3_doc_flags "$repo/docs/deploy.md")
  [ "$have" = "$flags" ] || e2e_fail "docs/deploy.md documents the flags '$have', this stage runs '$flags'"
  setsid "$repo/bin/bbraft-server" "${args[@]}" >"$log" 2>&1 &
  rehearsal_pid=$!
  e2e2_poll 60 e2e3_port_open "$E2E3_REHEARSAL_PORT" ||
    e2e_fail "the rehearsal does not listen within 60s: $(tail -3 "$log" | e2e_redact | cut -c1-300)"
  version=$(e2e3_copydb_sql "SELECT max(version_id) FROM goose_db_version WHERE is_applied")
  [ "$version" = "$newest" ] || e2e_fail "the schema is at migration $version, want $newest"
  [ "$(e2e3_copydb_sql "SELECT count(DISTINCT version_id) FROM goose_db_version WHERE is_applied AND version_id > 0")" = "$files" ] ||
    e2e_fail "not all $files migrations are recorded"
  e2e_reap_daemon "$rehearsal_pid" 20 || e2e_fail "the rehearsal does not stop"
  rehearsal_pid=""
  [ "$E2E_DAEMON_RC" = 0 ] || e2e_fail "the rehearsal exited $E2E_DAEMON_RC after SIGTERM: $(tail -3 "$log" | e2e_redact | cut -c1-300)"
  e2e3_copydb_drop || e2e_fail "drop the rehearsal database"
  echo "the documented command took an empty database to migration $newest ($files of $files) and stopped cleanly"
  e2e_pass
}

# A Vite dev server, hosted from inside its sandbox with `host --localhost` and
# opened the way a browser does: the access link, the cookie, the page, and the
# HMR socket through the edge. Then the sandbox stops (503) and resumes (200).
stage_p3_vite() {
  e2e_stage "vite"
  local ver=${BBRAFT_TEST_VITE_VERSION:-} cache=${BBRAFT_TEST_VITE_CACHE:-$HOME/vite-cache}
  local node url base page cookie wstoken host rc=0 saw
  local -a auth
  trap e2e3_vite_cleanup EXIT
  e2e3_vite_need "$ver" "$cache"
  vite_id=$(e2e2_create e2e-vite)
  e2e2_wait_ready "$vite_id" "$(e2e2_node_id a)" 240
  node=$(e2e3_guest_path "$vite_id" node) || e2e_fail "node is not installed in the guest image"
  e2e3_vite_files "$work/vite-app"
  e2e_ok "$B" push "$vite_id" "$work/vite-app" --to "$E2E3_VITE_APP"
  e2e3_vite_install "$vite_id" "$ver" "$cache"
  e2e3_vite_start "$vite_id" "$node"

  url=$(e2e3_vite_host "$vite_id")
  [[ $url == https://*".$E2E3_DOMAIN:$E2E3_EDGE_PORT"*_token=* ]] ||
    e2e_fail "the URL hosted from inside is not an access link on $E2E3_DOMAIN:$E2E3_EDGE_PORT"
  base=$(e2e3_url_base "$url")
  page=${base%/}/
  e2e3_expect 401 vite-no-token "$page"
  e2e3_body_has vite-no-token 'This port is private'
  cookie=$(e2e3_cookie "$url")
  auth=("header = \"Cookie: $cookie\"")
  e2e3_expect 200 vite-page "$page" "${auth[@]}"
  e2e3_body_has vite-page '/@vite/client'
  e2e3_body_has vite-page "$E2E3_VITE_MARKER"
  # Not a browser navigation: the access link answers directly.
  e2e3_expect 200 vite-link "$url"
  e2e3_body_has vite-link '/@vite/client'

  # The HMR client the page loads: it dials the edge's port, and carries the
  # token the dev server's socket asks for.
  e2e3_expect 200 vite-client "${page}@vite/client" "${auth[@]}"
  e2e3_body_has vite-client "const hmrPort = $E2E3_EDGE_PORT;"
  wstoken=$(e2e3_vite_wstoken "$work/secrets/vite-client.body")
  [[ $wstoken =~ ^[A-Za-z0-9_-]{8,}$ ]] || e2e_fail "the served /@vite/client has no HMR token"
  e2e3_secret "$wstoken" 12
  # The dev server only sends updates for modules a client has loaded.
  e2e3_expect 200 vite-main "${page}main.js" "${auth[@]}"
  e2e3_body_has vite-main "$E2E3_VITE_MARKER-v1"

  host=${base#https://}
  host=${host%%/*}
  printf '/?token=%s\n' "$wstoken" >"$work/secrets/ws.request"
  printf '%s\n' "$cookie" >"$work/secrets/ws.cookie"
  # Without the cookie the edge's gate refuses the upgrade.
  rc=0
  e2e3_wsprobe "$host" "$(e2e3_url_origin "$url")" -subprotocol vite-hmr \
    >"$work/logs/wsprobe-nocookie.out" 2>"$work/logs/wsprobe-nocookie.err" || rc=$?
  if [ "$rc" != 1 ] || ! grep -q 'HTTP 401' "$work/logs/wsprobe-nocookie.err"; then
    e2e_fail "the HMR socket without the cookie: exit $rc, want a 401 refusal: $(head -c 200 "$work/logs/wsprobe-nocookie.err")"
  fi
  # With it, and the page's own Origin, it upgrades; then an edit made inside
  # the sandbox arrives as a message within 10 s.
  rm -f "$work/secrets/ws.ready"
  e2e3_wsprobe "$host" "$(e2e3_url_origin "$url")" -subprotocol vite-hmr -cookie-file "$work/secrets/ws.cookie" \
    -ready-file "$work/secrets/ws.ready" -types update,full-reload -timeout 10s \
    >"$work/logs/wsprobe.out" 2>"$work/logs/wsprobe.err" &
  probe_pid=$!
  e2e2_poll 20 e2e3_probe_ready || e2e_fail "the HMR socket did not open within 20s"
  [ -f "$work/secrets/ws.ready" ] ||
    e2e_fail "the HMR socket was refused: $(head -c 300 "$work/logs/wsprobe.err")"
  e2e_ok "$B" exec "$vite_id" -- bash -c "echo '// e2e edit' >> $E2E3_VITE_APP/main.js"
  rc=0
  wait "$probe_pid" || rc=$?
  probe_pid=""
  saw=$(tr '\n' ' ' <"$work/logs/wsprobe.out")
  [ "$rc" != 3 ] || e2e_fail "no update or full-reload message within 10s of the edit (probe saw: $saw)"
  [ "$rc" = 0 ] || e2e_fail "the HMR probe failed (exit $rc): $(head -c 300 "$work/logs/wsprobe.err")"
  grep -qx '101 vite-hmr' "$work/logs/wsprobe.out" || e2e_fail "the probe did not report a 101 with the vite-hmr subprotocol"

  # Stopped: the edge says so. Resumed: the same URL works once the dev server
  # runs again (a unit of the old boot is gone).
  e2e_ok "$B" stop "$vite_id" --json
  e2e2_wait_stopped "$vite_id"
  e2e3_expect 503 vite-stopped "$url"
  e2e3_body_has vite-stopped 'This sandbox is not running'
  e2e_ok "$B" resume "$vite_id" --json
  e2e2_wait_ready "$vite_id" "" 300
  e2e2_poll 90 e2e3_guest_up "$vite_id" || e2e_fail "the resumed sandbox runs no commands within 90s"
  e2e3_vite_start "$vite_id" "$node"
  e2e3_expect 200 vite-resumed "$url"
  e2e3_body_has vite-resumed '/@vite/client'
  e2e2_delete "$vite_id"
  vite_id=""
  echo "access link 200, no token 401, navigation 302 + cookie, page 200 with /@vite/client, HMR socket 101 (401 without the cookie) and an in-sandbox edit arrived ($saw); stopped 503, resumed 200"
  e2e_pass
}

# A second edge process whose certificate for *.on.example.test comes from
# pebble by DNS-01, while every other stage keeps the throwaway-CA edge. A
# wildcard name can only be validated by DNS-01, so a certificate here proves
# that path. The first request through it waits for the issuance.
stage_p3_acme() {
  e2e_stage "acme"
  local url d=$work/acme code i out names rc
  trap e2e3_acme_stop EXIT
  e2e3_acme_need
  e2e3_acme_start
  url=$(e2e3_host "$main_id" "$E2E3_WEB_PORT" --public)
  [[ $url != *_token=* ]] || e2e_fail "a public URL carries a token"
  e2e3_acme_flags
  setsid "$repo/bin/bbraft-server" -roles edge "${e2e3_acme_args[@]}" \
    >"$work/logs/server-edge-acme.log" 2>&1 &
  acme_edge_pid=$!
  code=000
  for ((i = 0; i < E2E3_ACME_WAIT; i++)); do
    code=$(e2e3_acme_get acme-first "$url")
    [ "$code" != 200 ] || break
    if e2e3_exited "$acme_edge_pid"; then e2e_fail "the ACME edge exited: $(e2e3_acme_tails)"; fi
    sleep 1
  done
  [ "$code" = 200 ] ||
    e2e_fail "no certificate and answer through the ACME edge within ${E2E3_ACME_WAIT}s (HTTP $code): $(e2e3_acme_tails)"
  e2e3_body_has acme-first "$E2E3_MARKER"
  # The control: pebble's certificate does not verify against the throwaway CA.
  code=$(e2e3_curl acme-wrong-ca "$url" "cacert = \"$tls_dir/ca.pem\"" \
    "connect-to = \"::127.0.0.1:$E2E3_ACME_EDGE_PORT\"")
  [ "$code" = 000 ] || e2e_fail "the ACME edge's certificate verifies against the throwaway CA (HTTP $code)"
  out=$(timeout 20 openssl s_client -connect "127.0.0.1:$E2E3_ACME_EDGE_PORT" \
    -servername "x-$E2E3_WEB_PORT.$E2E3_DOMAIN" -CAfile "$d/roots.pem" </dev/null 2>/dev/null |
    openssl x509 -noout -issuer -ext subjectAltName 2>/dev/null) || true
  grep -q 'Pebble' <<<"$out" || e2e_fail "the certificate's issuer is not pebble's: $(head -c 200 <<<"$out")"
  grep -qF "DNS:*.$E2E3_DOMAIN" <<<"$out" || e2e_fail "the certificate does not name *.$E2E3_DOMAIN"
  # The certificate and the account are in the database, keys sealed.
  names="*.$E2E3_DOMAIN"
  [ "$(e2e2_sql "SELECT count(*) FROM public.edge_certificates WHERE name=:'n'
      AND not_after > now() + interval '1 day' AND chain_pem LIKE '%BEGIN CERTIFICATE%'
      AND length(key_sealed) > 0 AND position('-----BEGIN'::bytea in key_sealed) = 0" -v n="$names")" = 1 ] ||
    e2e_fail "public.edge_certificates has no valid row for $names with a sealed key"
  [ "$(e2e2_sql "SELECT count(*) FROM public.acme_accounts WHERE directory_url=:'d'
      AND length(key_sealed) > 0 AND account_uri <> '' AND position('-----BEGIN'::bytea in key_sealed) = 0" \
    -v d="https://127.0.0.1:$E2E3_PEBBLE_PORT/dir")" = 1 ] ||
    e2e_fail "public.acme_accounts has no sealed account for pebble's directory"
  # No private key of the ACME flow in any log.
  rc=0
  grep -rlE -e '-----BEGIN [A-Z ]*PRIVATE KEY-----' -- "$work/logs" >"$work/secrets/acme-key-scan.txt" || rc=$?
  [ "$rc" = 1 ] || e2e_fail "the scan for private keys in the logs: exit $rc, found in: $(sed "s|^$work/||" "$work/secrets/acme-key-scan.txt" | tr '\n' ' ')"
  echo "certificate for $names issued by pebble through DNS-01 for the second edge; TLS verifies with pebble's roots (not the throwaway CA); account and certificate stored with sealed keys"
  e2e_pass
}

e2e3_acme_tails() { # what to look at when the second edge got no certificate
  local f
  for f in server-edge-acme acme-pebble acme-challtestsrv; do
    [ -f "$work/logs/$f.log" ] || continue
    printf '%s: ' "$f"
    tail -n 6 "$work/logs/$f.log" | e2e_redact | cut -c1-240 | tr '\n' '|'
    printf ' '
  done
}

# e2e3_vm_alive ID: the sandbox's QEMU runs, in the cgroup the node gave it.
e2e3_vm_alive() { [ -n "$(e2e_priv cat "$_e2e_node_cgroup_dir/vms/qemu-$1/cgroup.procs")" ]; }

# e2e3_vm_kill9 [ID] kills a sandbox's QEMU, or every QEMU of the node.
e2e3_vm_kill9() {
  # shellcheck disable=SC2016 # expanded by the inner shell
  e2e_priv sh -c 'for f in "$1"/vms/qemu-${2:-*}/cgroup.kill; do echo 1 >"$f" || exit 1; done' \
    _ "$_e2e_node_cgroup_dir" "${1:-}"
}
e2e3_vms_gone() {
  # shellcheck disable=SC2016 # expanded by the inner shell
  [ -z "$(e2e_priv sh -c 'cat "$1"/vms/qemu-*/cgroup.procs 2>/dev/null; true' _ "$_e2e_node_cgroup_dir")" ]
}

# e2e3_kept_sums ID FILE...: the SHA-256 of files in the sandbox.
e2e3_kept_sums() {
  e2e3_guest "$1" sha256sum "${@:2}"
  e2e3_guest_stdout
}

# e2e3_kept_write ID FILE: random bytes, synced, so a crash may not lose them.
e2e3_kept_write() {
  e2e_ok "$B" exec "$1" -- bash -c "head -c 8388608 /dev/urandom >$2 && sync $2 && sync"
}

# e2e3_kept_archived ID REASON UNSAVED MARK: the sandbox whose VM failed is
# archived with REASON, its disk still on the node and (UNSAVED) marked or not as
# the only copy of its writes, and sandbox.archived was delivered with REASON.
e2e3_kept_archived() {
  local row out=$work/logs/kept-delivery.out
  e2e2_poll 240 e2e2_state_is "$1" archived ||
    e2e_fail "$1 is not archived 240s after its VM failed (now: $(e2e2_sql "SELECT state||':'||error_reason FROM public.sandboxes WHERE id=:'id'" -v id="$1"))"
  row=$(e2e2_sql "SELECT concat_ws(':', error_reason, coalesce(disk_node_id,''), kept_disk_unsaved::text)
    FROM public.sandboxes WHERE id=:'id'" -v id="$1")
  [ "$row" = "$2:$(e2e2_node_id a):$3" ] ||
    e2e_fail "$1 is archived with reason:disk node:unsaved '$row', want '$2:$(e2e2_node_id a):$3'"
  e2e3_wait_new_delivery sandbox.archived "$1" "$4" 60 >"$out"
  cat "$out"
  grep -q " state=archived reason=$2 " "$out" || e2e_fail "the sandbox.archived delivery does not say reason $2"
}

# e2e3_kept_back ID SUMS FILE...: a resume boots the kept disk.
e2e3_kept_back() {
  local now
  e2e_ok "$B" resume "$1" --json
  e2e2_wait_ready "$1" "$(e2e2_node_id a)" 300
  e2e2_poll 90 e2e3_guest_up "$1" || e2e_fail "the resumed sandbox runs no commands within 90s"
  now=$(e2e3_kept_sums "$1" "${@:3}")
  [ "$now" = "$2" ] || e2e_fail "the files changed: '$2' before, '$now' after the resume"
}

# e2e3_store_cut refuses every connection to the object store; the store itself
# keeps running. e2e3_store_back undoes it.
e2e3_store_cut() {
  e2e_priv nft "add table inet e2e_store; add chain inet e2e_store input { type filter hook input priority -10; }; add rule inet e2e_store input tcp dport ${s3_endpoint##*:} counter reject with tcp reset" ||
    e2e_fail "the rule that cuts the object store"
  ! curl -s --max-time 5 -o /dev/null "$s3_endpoint/" || e2e_fail "the object store still answers"
}
e2e3_store_back() { e2e_priv nft delete table inet e2e_store 2>/dev/null || true; }

e2e3_hydration_is() { # ID true|false: its restore is still pending
  [ "$(e2e2_sql "SELECT hydration_pending::text FROM public.sandboxes WHERE id=:'id'" -v id="$1")" = "$2" ]
}

# A VM that fails keeps its disk: QEMU killed, the node stopped with all its VMs
# and started again, a poweroff in the guest, and the object store lost in the
# middle of a lazy restore. Each ends archived and a resume brings the files
# back. The restart stands in for a reboot of the host, whose boot id can't
# change here (a test of internal/node changes it). It ends every VM, the main
# sandbox's too, so this stage comes after the ones that use it.
stage_p3_kept_disk() {
  e2e_stage "kept-disk"
  local id copy mark sums file=/home/user/kept ballast=/home/user/kept-ballast
  [ -s "$work/secrets/webhook.secret" ] || e2e_fail "no webhook registered (the webhooks stage failed)"
  trap 'e2e3_store_back; e2e3_node_restore' EXIT
  id=$(e2e2_create e2e-kept)

  e2e3_kept_write "$id" "$file"
  sums=$(e2e3_kept_sums "$id" "$file")
  mark=$(e2e3_event_mark)
  e2e3_vm_alive "$id" || e2e_fail "no QEMU of $id in the node's cgroup"
  e2e3_vm_kill9 "$id" || e2e_fail "kill -9 of the sandbox's QEMU"
  e2e3_kept_archived "$id" vm_failed false "$mark"
  sleep 12 # two rounds of the reaper (5 s)
  e2e2_state_is "$id" archived || e2e_fail "the sandbox did not stay archived"
  e2e3_kept_back "$id" "$sums" "$file"
  echo "QEMU killed: archived, not resumed by itself, same file after a resume"

  e2e3_kept_write "$id" "$file"
  sums=$(e2e3_kept_sums "$id" "$file")
  e2e_ok "$B" exec "$main_id" -- sync
  mark=$(e2e3_event_mark)
  e2e_priv systemctl stop "$_e2e_node_service.service" || e2e_fail "stop the node"
  # The service leaves its VMs running: what ends them is the kill.
  e2e3_vm_alive "$id" || e2e_fail "the sandbox's QEMU did not outlive the node's stop"
  e2e3_vm_kill9 || e2e_fail "kill -9 of the node's VMs"
  e2e2_poll 30 e2e3_vms_gone || e2e_fail "a QEMU survived kill -9"
  e2e_priv systemctl start "$_e2e_node_service.service" || e2e_fail "start the node"
  e2e3_node_pin || e2e_fail "identify the restarted node's unit"
  e2e3_kept_archived "$id" vm_failed false "$mark"
  e2e3_kept_archived "$main_id" vm_failed false "$mark"
  e2e3_kept_back "$id" "$sums" "$file"
  e2e_ok "$B" resume "$main_id" --json
  e2e2_wait_ready "$main_id" "$(e2e2_node_id a)" 300
  e2e2_expect_file "$main_id" /home/user/e2e-web/index.html "$E2E3_MARKER"
  echo "node restarted with every VM dead: both sandboxes archived, same files after a resume"

  e2e3_kept_write "$id" "$file"
  sums=$(e2e3_kept_sums "$id" "$file")
  mark=$(e2e3_event_mark)
  e2e_ok "$B" exec "$id" -- sudo systemd-run --on-active=2 systemctl poweroff
  e2e3_kept_archived "$id" vm_failed false "$mark"
  e2e3_kept_back "$id" "$sums" "$file"
  echo "poweroff in the guest: archived, same file after a resume"

  # The ballast exists only in the store: nothing reads it before the outage.
  e2e_ok "$B" exec "$id" --timeout 300 -- bash -c "head -c $((E2E3_KEPT_BALLAST_MIB * 1048576)) /dev/urandom >$ballast && sync"
  e2e3_save "$id" e2e-p3-kept
  sums=$(e2e3_kept_sums "$id" "$ballast")
  e2e2_delete "$id"
  copy=$(e2e3_create_from e2e-p3-kept)
  e2e2_wait_ready "$copy" "$(e2e2_node_id a)" 240
  e2e3_kept_write "$copy" "$file"
  sums="$(e2e3_kept_sums "$copy" "$file")"$'\n'"$sums"
  mark=$(e2e3_event_mark)
  e2e3_store_cut
  e2e3_hydration_is "$copy" true || e2e_fail "the restore was complete before the store was cut"
  e2e2_poll "$E2E3_KEPT_OUTAGE" e2e2_state_is "$copy" archived ||
    e2e_fail "the sandbox is not archived ${E2E3_KEPT_OUTAGE}s after the object store went away"
  e2e3_kept_archived "$copy" hydration_failed true "$mark"
  e2e3_hydration_is "$copy" true || e2e_fail "the archived sandbox no longer knows that its disk is incomplete"
  e2e3_store_back
  e2e3_kept_back "$copy" "$sums" "$file" "$ballast"
  e2e2_poll 240 e2e3_hydration_is "$copy" false || e2e_fail "the resumed restore did not complete within 240s"
  e2e2_delete "$copy"
  e2e_ok "$B" snapshot rm e2e-p3-kept
  echo "object store lost during a restore: archived, and after a resume the file written since and the one only in the store are the same"
  e2e_pass
}

stage_p3_secret_scan() {
  e2e_stage "secret-scan"
  local journal=$work/secrets/node-journal.txt found n
  e2e_priv journalctl --no-pager -u "${_e2e_node_service:?}" >"$journal" || e2e_fail "read the node journal"
  found=$(e2e3_scan "$work/secrets/scan.list" "$work/logs" "$journal" "$work/garage/garage.log") || e2e_fail "the scan itself failed"
  [ -z "$found" ] ||
    e2e_fail "a secret appears in: $(printf '%s\n' "$found" | sed "s|^$work/||" | sort -u | tr '\n' ' ')"
  n=$(grep -c . "$work/secrets/scan.list")
  echo "none of $n secrets (keys, tokens, cookies, webhook and object-store secrets) is in the server, CLI, Garage or node logs"
  e2e_pass
}

stage_p3_teardown_proof() {
  e2e_stage "delete-all+leaks"
  local id list=$work/secrets/list.json
  e2e3_quota_sweep || e2e_fail "delete the quota account's sandboxes"
  # The list carries desktop URLs: it stays under the secrets directory.
  "$B" list --all --json >"$list" || e2e_fail "bbraft list"
  for id in $(jq -r '.sandboxes[]?.id' "$list"); do
    e2e_ok "$B" delete "$id" --yes --wait
  done
  "$B" list --all --json >"$list" || e2e_fail "bbraft list"
  e2e_jq '(.sandboxes | length) == 0' "$list" || e2e_fail "sandboxes are left"
  e2e2_reservation_proof || e2e_fail "reservation proof"
  e2e_node_stop
  e2e_node_leak_proof
  node_started=0
  e2e3_recv_stop || e2e_fail "the webhook receiver did not stop"
  e2e_stop_proxy || e2e_fail "proxy drain"
  e2e_validate final "$work/logs/validate-final.log" || e2e_fail "compat validation (final; see validate-final.log)"
  e2e_stop_server || e2e_fail "a server role did not stop"
  e2e2_garage_stop || e2e_fail "Garage did not stop"
  e2e2_s3_unstage || e2e_fail "the node's object-store files"
  e2e_leak_scan || e2e_fail "leaks found (see above)"
  e2e_body_complete=1
  e2e_pass
}

e2e3_main() {
  local s
  for s in "${E2E3_SETUP_STAGES[@]}"; do "$s"; done
  for s in "${E2E3_STAGES[@]}"; do e2e3_soft "$s"; done
  stage_p3_teardown_proof
  e2e_pass_pending=1
}

# shellcheck disable=SC2317 # "exit" runs only when the script is not sourced
if [ "${E2E_P3_LIB:-}" = 1 ]; then return 0 2>/dev/null || exit 0; fi
e2e3_main
exit "$e2e3_failures"
