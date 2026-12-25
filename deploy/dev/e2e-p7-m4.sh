#!/usr/bin/env bash
# Phase 7, the end: an organization of two people on a real node and guest. A person
# who is removed loses what they had open at once, machine time is counted by member,
# and the files of a sandbox are read without a shell, running or stopped.
#
# Run it from the repository root, only on a THROWAWAY KVM host, like e2e-p4.sh. It
# sources e2e-p7-b8.sh as a library (E2E_P7_B8_LIB=1), and through it e2e-p4.sh and
# the rest, for their set-up, b8-prepare, helpers, teardown and secret scan:
#
#   BBRAFT_TEST_DATABASE_URL=postgres://... bash deploy/dev/e2e-p7-m4.sh
#
# Needs what e2e-p7-b8.sh needs, and an image that can inspect snapshots
# (ubuntu-24.04-v7 or newer).
#
# Stages, each ending in one PASS or FAIL line:
#
#   set-up (a failure stops the run): e2e-p7-b8.sh's, b8-prepare included
#   features (a failure is counted and the run goes on):
#     m4-node-report   the server's log has the node's host kernel, as uname -r says
#                      it, and whether it has the vsock fix
#     m4-artifact      the member reads a small and a 20 MiB file of the shared
#                      sandbox as raw bytes; one over 50 MiB is refused
#     m4-removed       the member has a hosted URL, a desktop open and an unused
#                      desktop link of the shared sandbox, and made a sandbox of
#                      their own there. They are removed: their stream is closed
#                      within 10 s, and their cookie, link, URL, artifact and API
#                      calls are refused. The creator's desktop stream, opened at
#                      the same moment, stays open, and a new URL and link work.
#     m4-usage         machine time: per sandbox, and by member, the one who left
#                      included, without a name
#     m4-snapshot      the shared sandbox is stopped; its snapshot's tree lists the
#                      planted file, the file and its folder read back, and a signed
#                      URL of the manifest and of a chunk answers
#     m4-inspector     the VM that read the snapshot ends by itself after its idle
#                      minute: the node can't be drained before
#     b8-cleanup, secret-scan
#
# No secret in the output: only names, counts, statuses and SHA-256.
#
# Bounds, seconds, on top of e2e-p7-b8.sh's set-up and end: m4-node-report 60,
# m4-artifact 480, m4-removed 900, m4-usage 120, m4-snapshot 600, m4-inspector 420.

set -euo pipefail
set -E

m4_here=$(dirname -- "${BASH_SOURCE[0]}")
unset E2E_ONLY
# Every start of a role reads it: signed URLs of a snapshot are off by default.
export BBRAFT_API_SNAPSHOT_DOWNLOAD=true
# shellcheck source=deploy/dev/e2e-p7-b8.sh
E2E_P7_B8_LIB=1 source "$m4_here/e2e-p7-b8.sh"

M4_PORT=8000
M4_MARKER="m4 kept in the snapshot"

E2E3_SETUP_STAGES=("${E2E4_SETUP_STAGES[@]}" stage_b8_prepare)
E2E3_STAGES=(stage_m4_node_report stage_m4_artifact stage_m4_removed stage_m4_usage stage_m4_snapshot
  stage_m4_inspector stage_b8_cleanup stage_p4_secret_scan)

# Stages run in subshells: what one leaves for the next is in files.
m4_keep() { printf '%s\n' "$2" >"$work/m4-$1"; }
m4_kept() {
  [ -s "$work/m4-$1" ] || e2e_fail "an earlier stage left no $1"
  cat "$work/m4-$1"
}

# m4_new WHO NAME makes a shared sandbox of the organization that WHO created, and
# leaves its id in B8_ID.
m4_new() {
  # shellcheck disable=SC2016 # jq variables
  b8_call "$1" 202 new POST /api/v1/sandboxes "$(b8_json new --arg org "$b8_org" --arg name "m4-$2" \
    '{type: "small", ttlSeconds: 7200, org: $org, name: $name, visibility: "shared"}')"
  B8_ID=$(b8_answer new '.id // .sandbox.id // empty')
  [[ $B8_ID == bx_* ]] || e2e_fail "the create of m4-$2 answered no bx_ id"
  b8_up "$1" "$B8_ID"
  echo "$B8_ID: m4-$2, a shared sandbox of the organization made by the $1"
}

m4_sum() { sha256sum "$1" | cut -d' ' -f1; }

# m4_url WHO ID prints the URL of the hosted port for them.
m4_url() {
  local url
  # shellcheck disable=SC2016 # a jq variable
  b8_call "$1" 200 m4-host POST "/api/v1/sandboxes/$2/host" "$(b8_json m4-host-body --argjson p "$M4_PORT" '{port: $p}')"
  url=$(b8_answer m4-host .url)
  [[ $url == https://*_token=* ]] || e2e_fail "the $1's hosted URL carries no token"
  e2e3_secret "$(e2e3_url_token "$url")"
  printf '%s\n' "$url"
}

m4_page() { # URL: the planted file behind it, with its token
  local base=${1%%\?*}
  printf '%s/note.txt?%s\n' "${base%/}" "${1#*\?}"
}

# m4_desktop WHO ID prints a new desktop URL of theirs, once the desktop is up.
m4_desktop_ready() {
  [ "$(b8_api "$1" m4-desktop POST "/api/v1/sandboxes/$2/desktop?vnc=1")" = 200 ] &&
    jq -e '.type == "desktop.url" and .desktopUrl != ""' "$work/secrets/b8-m4-desktop.body"
}
m4_desktop() {
  local url
  b8_within 180 m4_desktop_ready "$1" "$2" || e2e_fail "no desktop URL for the $1 within its limit"
  url=$(b8_answer m4-desktop .desktopUrl)
  [[ $url == *"#token="* ]] || e2e_fail "the $1's desktop URL has no ticket in its fragment"
  e2e3_secret "$(e2e3_url_ticket "$url")" 40
  printf '%s\n' "$url"
}

# m4_present NAME URL prints the status of presenting the ticket of a desktop URL.
m4_present() {
  local origin
  origin=$(e2e3_url_origin "$2")
  e2e3_edge "$1" "$origin/__bbraft/open" 'request = "POST"' "data = \"$(e2e3_url_ticket "$2")\"" \
    'header = "Content-Type: text/plain"' "header = \"Origin: $origin\""
}

# m4_stream WHO URL COOKIE opens the desktop's WebSocket and keeps it open: it waits
# for a message that never comes. Its exit code goes to a file: 3 is its own time
# limit, 1 a connection that ended.
m4_stream() {
  local d=$work/secrets/m4-ws-$1 origin
  origin=$(e2e3_url_origin "$2")
  printf '/websockify\n' >"$d.request"
  printf '%s\n' "$3" >"$d.cookie"
  rm -f "$d.ready" "$d.rc"
  (
    rc=0
    "$work/e2e-p3-wsprobe" -connect "127.0.0.1:$E2E3_EDGE_PORT" -host "${origin#https://}" -ca "$tls_dir/ca.pem" \
      -request-file "$d.request" -cookie-file "$d.cookie" -origin "$origin" -ready-file "$d.ready" \
      -types m4-never -timeout 120s >"$work/logs/m4-ws-$1.out" 2>"$work/logs/m4-ws-$1.err" || rc=$?
    printf '%s\n' "$rc" >"$d.rc"
  ) 7>&- &
  b8_within 20 test -e "$d.ready" ||
    e2e_fail "the $1's desktop stream did not open: $(head -c 200 "$work/logs/m4-ws-$1.err" | e2e_redact)"
}

m4_org_usage() { # WHO: the organization's machine time, in secrets/b8-m4-org-usage.body
  b8_call "$1" 200 m4-org-usage GET "/api/bbraft/orgs/$b8_org/usage"
}
m4_member() { # ID JQ_FILTER: one member's entry
  jq -r --arg id "$1" "[.members[] | select(.id == \$id)] | if length == 1 then .[0] | $2 else \"no single entry\" end" \
    "$work/secrets/b8-m4-org-usage.body"
}

# ---------------------------------------------------------------------------
stage_m4_node_report() {
  b8_stage "m4-node-report" 60
  local line
  line=$(cat "$work"/logs/server-*.log | grep -F 'node: host kernel' | grep -vF 'may lack' | head -n 1 || true)
  [ -n "$line" ] || e2e_fail "the server logged no host kernel of the node"
  grep -qF -- "$(uname -r)" <<<"$line" || e2e_fail "the logged kernel is not this host's: $(e2e_redact <<<"$line" | cut -c1-300)"
  grep -qE 'vsock_kick_fix"?[=:]"?(present|absent|unknown)' <<<"$line" || e2e_fail "the line has no vsock_kick_fix"
  echo "the server logged this host's kernel for the node, $(grep -oE 'vsock_kick_fix"?[=:]"?[a-z]+' <<<"$line" | tr -d '"')"
  e2e_pass
}

stage_m4_artifact() {
  b8_stage "m4-artifact" 480
  local small big
  b8_join
  m4_new creator shared
  m4_keep shared "$B8_ID"
  b8_in creator "$B8_ID" "mkdir -p ~/m4/sub && printf '%s\n' '$M4_MARKER' >~/m4/note.txt && printf two >~/m4/sub/two.txt &&
    head -c 20971520 /dev/urandom >~/m4/big.bin && truncate -s 52428801 ~/over.bin &&
    sudo systemd-run --unit=m4-web --uid=user python3 -m http.server $M4_PORT --directory /home/user/m4 2>&1"
  small=$(b8_in creator "$B8_ID" 'sha256sum ~/m4/note.txt | cut -d" " -f1')
  big=$(b8_in creator "$B8_ID" 'sha256sum ~/m4/big.bin | cut -d" " -f1')
  m4_keep note "$small"
  b8_call mate 200 m4-note GET "/api/v1/sandboxes/$B8_ID/artifacts?path=m4/note.txt"
  [ "$(m4_sum "$work/secrets/b8-m4-note.body")" = "$small" ] || e2e_fail "the small artifact differs from the file"
  b8_call mate 200 m4-big GET "/api/v1/sandboxes/$B8_ID/artifacts?path=/home/user/m4/big.bin"
  [ "$(m4_sum "$work/secrets/b8-m4-big.body")" = "$big" ] || e2e_fail "the 20 MiB artifact differs from the file"
  b8_call mate 413 m4-over GET "/api/v1/sandboxes/$B8_ID/artifacts?path=over.bin"
  [ "$(b8_answer m4-over '"\(.code) \(.error.details.maxBytes // .error.maxBytes) \(.error.details.sizeBytes // .error.sizeBytes)"')" = "file_too_large 52428800 52428801" ] ||
    e2e_fail "the refusal of a file over 50 MiB: $(head -c 300 "$work/secrets/b8-m4-over.body" | e2e_redact)"
  rm -f "$work/secrets/b8-m4-big.body"
  echo "the member read a small and a 20 MiB file, same SHA-256 as in the guest; one byte over 50 MiB is HTTP 413"
  e2e_pass
}

stage_m4_removed() {
  b8_stage "m4-removed" 900
  local id url mate_url mate_spare creator_url mate_cookie creator_cookie t0 code d=$work/secrets
  id=$(m4_kept shared)
  b8_join
  m4_new mate own
  m4_keep own "$B8_ID"

  url=$(m4_url mate "$id")
  e2e3_expect 200 m4-page "$(m4_page "$url")"
  e2e3_body_has m4-page "$M4_MARKER"
  mate_url=$(m4_desktop mate "$id")
  mate_spare=$(m4_desktop mate "$id")
  creator_url=$(m4_desktop creator "$id")
  mate_cookie=$(e2e3_view_cookie "$mate_url")
  creator_cookie=$(e2e3_view_cookie "$creator_url")
  e2e3_expect 200 m4-view "$(e2e3_url_base "${mate_url%%#*}")" "header = \"Cookie: $mate_cookie\""
  m4_stream creator "$creator_url" "$creator_cookie"
  m4_stream mate "$mate_url" "$mate_cookie"
  sleep 6 # longer than one check of the open streams: they stay open while allowed
  [ ! -e "$d/m4-ws-mate.rc" ] && [ ! -e "$d/m4-ws-creator.rc" ] || e2e_fail "a desktop stream ended before the removal"
  echo "before: the member's hosted URL answers, and the desktop streams of both people are open"

  t0=$(e2e4_ms)
  b8_call creator 200 remove DELETE "/api/bbraft/orgs/$b8_org/members/$b8_mate_id"
  b8_within 10 test -s "$d/m4-ws-mate.rc" || e2e_fail "the member's desktop stream is still open 10 s after the removal"
  echo "removed: the member's desktop stream ended after $(($(e2e4_ms) - t0)) ms"
  [ "$(cat "$d/m4-ws-mate.rc")" = 1 ] || e2e_fail "the member's stream ended with exit $(cat "$d/m4-ws-mate.rc"), want 1, a connection closed by the server"

  e2e3_expect 401 m4-view-after "$(e2e3_url_base "${mate_url%%#*}")" "header = \"Cookie: $mate_cookie\""
  code=$(m4_present m4-spare "$mate_spare")
  [[ $code =~ ^40[134]$ ]] || e2e_fail "the member's unused desktop link: HTTP $code, want a refusal"
  e2e3_expect 401 m4-page-after "$(m4_page "$url")"
  b8_call mate '403|404' m4-artifact-after GET "/api/v1/sandboxes/$id/artifacts?path=m4/note.txt"
  b8_no_use mate "$id" '403|404' "removed"
  echo "removed: the cookie is HTTP 401, the unused link HTTP $code, the hosted URL HTTP 401"

  # The same requests as the creator, on the same sandbox: nothing is just broken.
  url=$(m4_url creator "$id")
  e2e3_expect 200 m4-page-creator "$(m4_page "$url")"
  code=$(m4_present m4-fresh "$(m4_desktop creator "$id")")
  [ "$code" = 204 ] || e2e_fail "the creator's new desktop link: HTTP $code, want 204"
  [ ! -e "$d/m4-ws-creator.rc" ] || e2e_fail "the creator's desktop stream ended too: $(head -c 200 "$work/logs/m4-ws-creator.err" | e2e_redact)"
  echo "the creator: the stream opened before is still open, a new hosted URL and a new desktop link work"
  e2e_pass
}

stage_m4_usage() {
  b8_stage "m4-usage" 120
  local id own seconds
  id=$(m4_kept shared)
  own=$(m4_kept own)
  b8_call creator 200 m4-usage GET "/api/v1/sandboxes/$id/usage"
  seconds=$(b8_answer m4-usage .seconds)
  [ "$seconds" -gt 0 ] && [ "$(b8_answer m4-usage .running)" = true ] || e2e_fail "the shared sandbox has $seconds seconds, or does not count as running"
  b8_call creator 200 m4-usage-own GET "/api/v1/sandboxes/$own/usage"
  m4_org_usage creator
  [ "$(m4_member "$owner_uuid" '"\(.former) \(.seconds >= '"$seconds"')"')" = "false true" ] ||
    e2e_fail "the creator's entry: $(m4_member "$owner_uuid" '"former=\(.former) seconds=\(.seconds)"'), want at least the $seconds seconds of their sandbox"
  # The entry is read after the sandbox's own: it can only have grown.
  [ "$(m4_member "$b8_mate_id" '"\(.former) \(.name) \(.seconds >= '"$(b8_answer m4-usage-own .seconds)"' and .seconds > 0)"')" = "true null true" ] ||
    e2e_fail "the former member's entry: $(m4_member "$b8_mate_id" '"former=\(.former) named=\(.name != null) seconds=\(.seconds)"')"
  b8_call mate 403 m4-org-usage-mate GET "/api/bbraft/orgs/$b8_org/usage"
  echo "machine time: the shared sandbox $seconds s; by member: the creator $(m4_member "$owner_uuid" .seconds) s, the former member $(m4_member "$b8_mate_id" .seconds) s without a name; the former member may not read it"
  e2e_pass
}

m4_has_snapshot() { # ID: a completed snapshot is listed; its id in secrets/b8-m4-list.body
  [ "$(b8_api creator m4-list GET "/api/v1/sandboxes/$1/snapshots?limit=1")" = 200 ] &&
    jq -e '.snapshots[0].id // .snapshots[0].snapshotId' "$work/secrets/b8-m4-list.body"
}

stage_m4_snapshot() {
  b8_stage "m4-snapshot" 600
  local id snap d=$work/secrets n
  id=$(m4_kept shared)
  b8_stop "$id"
  b8_within 120 m4_has_snapshot "$id" || e2e_fail "the stopped sandbox lists no snapshot"
  snap=$(b8_answer m4-list '.snapshots[0].id // .snapshots[0].snapshotId')

  b8_call creator 200 m4-tree GET "/api/v1/snapshots/$snap/tree"
  [ "$(b8_answer m4-tree '"\(.treeAvailable) \(.truncated)"')" = "true false" ] ||
    e2e_fail "the tree: available=$(b8_answer m4-tree .treeAvailable) reason=$(b8_answer m4-tree .reason)"
  n=$(jq -r --argjson size $((${#M4_MARKER} + 1)) \
    '[.entries[] | select((.path == "m4/note.txt" and .kind == "file" and .size == $size) or (.path == "m4/sub" and .kind == "dir"))] | length' "$d/b8-m4-tree.body")
  [ "$n" = 2 ] || e2e_fail "the tree lists $n of the planted file and folder, want both"
  b8_call creator 200 m4-file GET "/api/v1/snapshots/$snap/files?path=m4/note.txt"
  [ "$(m4_sum "$d/b8-m4-file.body")" = "$(m4_kept note)" ] || e2e_fail "the file read from the snapshot differs"
  b8_call creator 200 m4-folder GET "/api/v1/snapshots/$snap/files?path=m4"
  [ "$(tar -xOf "$d/b8-m4-folder.body" --wildcards '*note.txt' | sha256sum | cut -d' ' -f1)" = "$(m4_kept note)" ] ||
    e2e_fail "the folder's archive does not hold the file"
  echo "the snapshot of the stopped sandbox: $(b8_answer m4-tree .fileCount) files listed, one file and a folder read back, same SHA-256"

  b8_call creator 200 m4-download GET "/api/v1/snapshots/$snap/download"
  local what url
  for what in .inventory.signedUrl '.chunks[0].signedUrl'; do
    url=$(b8_answer m4-download "$what // empty")
    [[ $url == http* ]] || e2e_fail "the download has no $what"
    [ "$(e2e3_curl m4-signed "$url")" = 200 ] || e2e_fail "the signed URL $what does not answer 200"
    [ -s "$d/m4-signed.body" ] || e2e_fail "the signed URL $what answers nothing"
  done
  echo "the download: $(b8_answer m4-download '.chunks | length') chunks; the signed URLs of the manifest and of the first chunk answer"
  b8_call mate 404 m4-tree-mate GET "/api/v1/snapshots/$snap/tree"
  [ "$(e4_state_of "$id")" = archived ] || e2e_fail "reading the snapshot changed the sandbox: it is $(e4_state_of "$id")"
  e2e_pass
}

m4_inspectors() { # the inspector VMs the node has a record of
  e2e_priv find "$_e2e_node_data_dir/jailer/records" -name 'inspector_*' -printf '%f\n'
}
m4_no_inspector() {
  local got
  got=$(m4_inspectors) && [ -z "$got" ]
}
stage_m4_inspector() {
  b8_stage "m4-inspector" 420
  local t0=$SECONDS
  [ "$(m4_inspectors | wc -l)" = 1 ] || e2e_fail "the node has $(m4_inspectors | wc -l) inspectors after the snapshot was read, want the one that is kept for the next read"
  b8_within 360 m4_no_inspector || e2e_fail "the idle inspector is still there after 360 s"
  echo "the one inspector was kept, and ended by itself after $((SECONDS - t0)) s"
  e2e_pass
}

e2e3_main
exit "$e2e3_failures"
