# shellcheck shell=bash
# shellcheck disable=SC2034,SC2154 # names shared with e2e-p1.sh to e2e-p4-env.sh, which come before this file
# The stages of e2e-p4.sh about what a start puts into a sandbox and where its
# secrets must not be. e2e-p4.sh sources this file after e2e-p4-env.sh; it runs
# nothing by itself.
#
#   env-secret-scan   the planted values of an environment are in no vm.json, in
#                     no file of the node's data directory, in no decoded chunk
#                     of the sandbox's snapshots, nowhere in a copy made by a
#                     share code, and not in a pg_dump of the database
#   env-old-guest     a sandbox of a guest image from before environments (node a
#                     with a copy of E2E_OLD_IMAGE as its default, node b down):
#                     variables with every call, no secret file (not_supported),
#                     POST sshkey and an SSH login from outside without them, a
#                     scrub through Exec, ready at the end; node a back as it was
#   clone             repositories of a private https git server (a test CA and a
#                     token): one cloned, one not_found, one refused (auth)
#   setup             the repositories' setup scripts on every start, the create's
#                     setupScript once, also when the lifecycle role dies in it
#   env-upgrade       an upgrade changes a running sandbox in place and a stopped
#                     one at its resume
#
# Every search here has a control: a text that must be found where the values
# must not be, so that a search that reads nothing fails. Values are planted
# random texts, on the list of the run's secret scan; only labels, counts and
# SHA-256 are printed.
#
# Needs beyond the other stages: deploy/dev/gitsrv and deploy/dev/snapprobe
# (built by p4-prepare), pg_dump, git on the host, and for env-old-guest
# E2E_OLD_IMAGE, the directory of a guest image built before Phase 4 (for
# example .../out/ubuntu-24.04-v2). The stage FAILS without it.

E2E4_GIT_PORT=8443          # the git server that knows the token
E2E4_GIT_PORT_LOCKED=8444   # the one that wants another token
E2E4_GIT_SAVED=e2e-git-src  # the saved snapshot whose system trusts the git CA
E2E4_GIT_FDS=()

E2E4_START_STAGES=(
  stage_p4_env_secret_scan stage_p4_env_old_guest stage_p4_clone stage_p4_setup stage_p4_env_upgrade
)

# ---------------------------------------------------------------------------
# Small helpers.
# ---------------------------------------------------------------------------
# e2e4_xcall KEY WANT NAME METHOD PATH [BODYFILE]: e2e4_call for /api/bbraft.
e2e4_xcall() {
  local key=$1 want=$2 name=$3 method=$4 path=$5 body=${6:-} code t0=$SECONDS wait
  local -a cfg=("request = \"$method\"" 'max-time = 120')
  [ -z "$body" ] || cfg+=('header = "Content-Type: application/json"' "data-binary = \"@$body\"")
  while :; do
    code=$(e2e3_curl "$name" "${E2E4_EXT_API:-$E2E4_API}/api/bbraft$path" "header = \"Authorization: Bearer $key\"" "${cfg[@]}")
    wait=$(e2e4_retry_after "$code" "$want" "$work/secrets/$name.body" $((SECONDS - t0))) || break
    echo "$method /api/bbraft$path: HTTP 503, again in ${wait}s as the answer says" >&2
    sleep "$wait"
  done
  [ "$code" = "$want" ] ||
    e2e_fail "$method /api/bbraft$path: HTTP $code, want $want: $(head -c 300 "$work/secrets/$name.body" 2>/dev/null | e2e_redact)"
}

# e2e4_snap ARG... runs snapprobe against this run's bucket.
e2e4_snap() {
  "$work/bin/snapprobe" -s3.endpoint "$s3_endpoint" -s3.region "$E2E2_GARAGE_REGION" -s3.bucket "$E2E2_GARAGE_BUCKET" \
    -s3.path-style -s3.access-key-id "$s3_key_id" -s3.secret-access-key-file "$work/secrets/s3-secret" "$@"
}

# e2e4_manifests ID... prints the manifest keys of the completed snapshots of
# the sandboxes, one key per line. Not through e2e2_sql: it strips every space
# and newline of its answer, which would join the keys into one.
e2e4_manifests() {
  local id
  e2e_pg_env || return 1
  for id; do
    pg_query "SELECT manifest_key FROM public.snapshots WHERE sandbox_id=:'id' AND status='completed' ORDER BY generation" -v id="$id"
  done
}
# e2e4_snapshot_rows ID... prints, per sandbox, its snapshot rows as
# "ID generation:status" (no key, no secret), for a failure message.
e2e4_snapshot_rows() {
  local id rows
  e2e_pg_env || return 1
  for id; do
    rows=$(pg_query "SELECT generation || ':' || status FROM public.snapshots WHERE sandbox_id=:'id' ORDER BY generation" -v id="$id" 2>&1 | tr '\n' ' ') || true
    printf '%s %s; ' "$id" "${rows:-no rows}"
  done
}

# e2e4_found_why OUT: what a search printed ("found LABEL N ..." lines, as
# tool.py find and snapprobe search print them) is wrong when a label of a
# planted value was found, or a control (a label that begins with control-)
# was not. Prints the reason, or nothing.
e2e4_found_why() {
  awk '$1 == "found" { n++
      if ($2 ~ /^control-/) { if ($3 + 0 < 1) bad = bad " " $2 " not found (the search proves nothing);" }
      else if ($3 + 0 > 0) bad = bad " " $2 " found " $3 " times;"
      if ($2 ~ /^control-/) controls++ }
    END { if (!n) bad = " the search printed nothing;"; else if (!controls) bad = bad " no control was searched for;"
      printf "%s", bad }' <<<"$1"
}

# e2e4_found_ok WHERE OUT fails the stage on what e2e4_found_why finds.
e2e4_found_ok() {
  local why
  why=$(e2e4_found_why "$2")
  [ -z "$why" ] || e2e_fail "$1:$why"
  echo "$1: $(grep -E '^found ' <<<"$2" | awk '{ printf "%s%s=%s", (NR > 1 ? " " : ""), $2, $3 }'); $(grep -E '^searched' <<<"$2" | tail -n 1)"
}

# e2e4_patterns FILE LINE...: the value patterns plus control lines, mode 0600.
e2e4_patterns() {
  local f=$1
  shift
  (umask 077; { cat "$work/secrets/scan/values"; printf '%s\n' "$@"; } >"$f")
}

# ---------------------------------------------------------------------------
# env-secret-scan
# ---------------------------------------------------------------------------
stage_p4_env_secret_scan() {
  e2e4_stage "env-secret-scan"
  trap 'e2e3_quota_sweep || true; e2e_priv rm -f "$work/secrets/scan/dump.sql" "$work/p4/scan-disk.raw"' EXIT
  e2e4_need_feature a environment
  local d=$work/secrets/scan id copy own name disk outctl code saved=e2e-scan-src out data=$_e2e_node_data_dir
  local -a man
  e2e4_env_make "$api_key" one
  mkdir -p "$d"
  own=$(e2e3_hex 20)
  e2e3_secret "$own"
  name=e2e-scan-$(e2e3_hex 6)
  disk=e2e-scan-disk-$(e2e3_hex 12)
  outctl=e2e-scan-output-$(e2e3_hex 12)
  (
    umask 077
    printf '%s' "$own" >"$d/own"
    jq -n --rawfile own "$d/own" --arg name "$name" '{type: "small", ttlSeconds: 7200, environment: "e2e-one",
      name: $name, env: {E2E_SCAN_OWN: $own}}' >"$d/create.json"
    { cat "$work/secrets/env-one/patterns"; printf 'own-variable\t%s\n' "$own"; } >"$d/values"
  )
  id=$(e2e4_new "$api_key" scan "$d/create.json")
  e2e4_up "$api_key" "$id"
  e2e4_kit "$api_key" "$id"
  e2e4_env_there "$api_key" "$id" one "the scanned sandbox"
  [ "$(e2e4_in "$api_key" "$id" python3 "$E2E4_GUEST_TOOL" vars E2E_SCAN_OWN)" = "E2E_SCAN_OWN $(e2e4_sum "$d/own")" ] ||
    e2e_fail "the scanned sandbox does not have its own variable"
  # Commands that read every value, and print hashes and a control text only;
  # the detached one still runs during the search, so its journal is there.
  e2e4_in "$api_key" "$id" bash -c 'env | sha256sum; cat .config/e2e-one/app.token e2e-one.txt | sha256sum' >/dev/null
  printf '{"command":"env | sha256sum; echo %s; sleep 900","detached":true}' "$outctl" >"$work/p4/scan-detached.json"
  e2e4_call "$api_key" 200 scan-detached POST "/sandboxes/$id/commands" "$work/p4/scan-detached.json"
  e2e4_in "$api_key" "$id" bash -c "echo $disk >/home/user/e2e-scan-control.txt && sync" >/dev/null
  e2e3_save "$id" "$saved"
  code=$(e2e4_share_code "$saved")
  e2e4_from_share "$code" "$work/secrets/share-create.json"
  copy=$(e2e4_new "$quota_key" scan-share "$work/secrets/share-create.json")
  e2e4_up "$quota_key" "$copy"

  # 1. The copy made by a share code, searched from inside.
  e2e4_patterns "$d/copy.patterns" "control-disk	$disk"
  e2e4_scan_inside "$quota_key" "$copy" "$d/copy.patterns" "a copy by share code"

  # 2. vm.json of both VMs; the sandbox ids are the controls.
  e2e4_patterns "$d/vmjson.patterns" "control-id	$id" "control-copy-id	$copy"
  out=$(e2e_priv python3 -I -B "$E2E4_TOOL" find --patterns "$d/vmjson.patterns" "$data/vms/$id/vm.json" "$data/vms/$copy/vm.json") ||
    e2e_fail "the search of vm.json failed"
  e2e4_found_ok "vm.json of both VMs" "$out"

  # 3. The node's whole data directory while both run: disks, journals (the
  # running command's control), records, caches.
  e2e4_patterns "$d/data.patterns" "control-disk	$disk" "control-output	$outctl"
  out=$(e2e_priv python3 -I -B "$E2E4_TOOL" find --patterns "$d/data.patterns" "$data") || e2e_fail "the search of the node's data directory failed"
  if grep -qE '^found control-disk 0' <<<"$out"; then
    echo "the disk control is not in the files as they are: reading the scanned disk with qemu-img" >&2
    e2e_priv timeout 600 qemu-img convert -U -O raw "$data/vms/$id/disk.qcow2" "$work/p4/scan-disk.raw" || e2e_fail "qemu-img convert"
    out=$(e2e_priv python3 -I -B "$E2E4_TOOL" find --patterns "$d/data.patterns" "$data" "$work/p4/scan-disk.raw") ||
      e2e_fail "the search of the node's data directory failed"
    e2e_priv rm -f "$work/p4/scan-disk.raw"
  fi
  e2e4_found_ok "node a's data directory" "$out"

  # 4. The decoded chunks of every snapshot of both (the copy's after its stop).
  e2e4_stopped "$copy" "$quota_key"
  e2e4_stopped "$id"
  mapfile -t man < <(e2e4_manifests "$id" "$copy")
  [ "${#man[@]}" -ge 2 ] || e2e_fail "only ${#man[@]} completed snapshots of the two sandboxes; snapshot rows (generation:status): $(e2e4_snapshot_rows "$id" "$copy")"
  e2e4_patterns "$d/chunks.patterns" "control-disk	$disk"
  out=$(e2e4_snap search -patterns "$d/chunks.patterns" "${man[@]}") || e2e_fail "the search of the chunks failed"
  e2e4_found_ok "decoded chunks of ${#man[@]} snapshots" "$out"

  # 5. pg_dump of the run's database; the sandbox's name is the control.
  e2e4_patterns "$d/dump.patterns" "control-name	$name"
  e2e_pg_env || e2e_fail "the database settings"
  (umask 077; timeout 300 pg_dump --no-owner -f "$d/dump.sql") || e2e_fail "pg_dump"
  out=$(python3 -I -B "$E2E4_TOOL" find --patterns "$d/dump.patterns" "$d/dump.sql") || e2e_fail "the search of the dump failed"
  rm -f "$d/dump.sql"
  e2e4_found_ok "pg_dump" "$out"
  echo "the run's logs are searched for every value by secret-scan, at the end"
  e2e4_remove "$quota_key" "$copy"
  e2e2_delete "$id"
  e2e_pass
}

# e2e4_scan_inside KEY ID PATTERNS WHERE searches the sandbox as root for the
# patterns (base64 on the way, so that the search does not find itself).
e2e4_scan_inside() {
  local key=$1 id=$2 dir=$work/secrets/scan-in out
  rm -rf "$dir"
  mkdir -p "$dir"
  base64 <"$3" >"$dir/patterns.b64"
  BBRAFT_API_KEY=$key e2e_ok "$B" push "$id" "$dir" --to /tmp/e2esearch
  out=$(e2e4_in "$key" "$id" sudo python3 "$E2E4_GUEST_TOOL" find --b64 --patterns /tmp/e2esearch/patterns.b64 \
    --skip /tmp/e2esearch /home/user /run/bbraft /tmp /etc /root /var/lib /var/log /var/tmp)
  e2e4_in "$key" "$id" rm -rf /tmp/e2esearch >/dev/null
  e2e4_found_ok "$4" "$out"
}

# ---------------------------------------------------------------------------
# env-old-guest
# ---------------------------------------------------------------------------
# The sandbox runs on node a with E2E_OLD_IMAGE as the node's default image: it
# keeps that image's guest agent and has SSH ingress. Node b runs QEMU's
# user-mode network, which has none: there POST sshkey is UNAVAILABLE
# (503 ssh_host_key_unavailable) for any image. No create field picks an image;
# the node's -node.default-image does. For the stage node a gets a copy of the
# older image in its image root, published as the role publishes one, and a
# drop-in of systemd in /run with the unit's ExecStart plus -node.default-image;
# node b stays down. e2e4_old_image_undo puts all of it back, also after a
# failure half way.
E2E4_OLD_IMAGE_DROPIN=e2e-old-image.conf          # beside env-old-node's e2e-old.conf, never the same file
E2E4_OLD_IMAGE_MARGIN=$((2 * 1024 * 1024 * 1024)) # bytes that stay free beside the copy
E2E4_OLD_ID=""                                    # the stage's sandbox, for its trap
# The copy is made here first: not an image id, so a node never reads it.
e2e4_old_image_part() { printf '%s/.e2e-old-image.part\n' "$_e2e_node_image_root"; }

# e2e4_default_image_exec IMAGE < UNIT prints a drop-in with the unit's
# ExecStart and -node.default-image IMAGE: the flag's value replaced when the
# unit has it, else the flag added after the line with -node.image-dir (which
# must go on on the next line). It fails when it can do neither.
e2e4_default_image_exec() {
  local unit has=0
  unit=$(cat)
  ! grep -qE -- '-node\.default-image[[:space:]]' <<<"$unit" || has=1
  echo "[Service]"
  echo "ExecStart="
  awk -v img="$1" -v has="$has" '
    /^ExecStart=/ { on = 1 }
    on {
      if (has && sub(/-node\.default-image[ \t]+("[^"]*"|[^ \t\\]+)/, "-node.default-image " img)) done = 1
      print
      if (!has && !done && /-node\.image-dir[ \t]/ && /\\$/) { print "    -node.default-image " img " \\"; done = 1 }
      if (!/\\$/) on = 0
    }
    END { exit !done }' <<<"$unit"
}

# e2e4_old_image_put VER CUR copies E2E_OLD_IMAGE into node a's image root as
# VER, with the owner and modes of the image CUR there: first into a hidden
# directory, which a failed copy leaves nothing of, then renamed into place.
# $work/p4/old-image.ver says the trap may remove VER: it is written only once
# VER is known not to be there before.
e2e4_old_image_put() {
  local ver=$1 cur=$2 root=$_e2e_node_image_root part own dmode fmode need avail
  part=$(e2e4_old_image_part)
  [ -n "$cur" ] && e2e_priv test -f "$root/$cur/manifest.json" || e2e_fail "node a's image root has no image '$cur'"
  ! e2e_priv test -e "$root/$ver" || e2e_fail "node a's image root has $ver already: this stage does not replace it"
  printf '%s\n' "$ver" >"$work/p4/old-image.ver"
  own=$(e2e_priv stat -c '%u:%g' "$root/$cur") && dmode=$(e2e_priv stat -c '%a' "$root/$cur") &&
    fmode=$(e2e_priv stat -c '%a' "$root/$cur/manifest.json") || e2e_fail "read the owner and modes of $cur"
  need=$(du -sb -- "$E2E_OLD_IMAGE" | cut -f1) || e2e_fail "measure E2E_OLD_IMAGE"
  avail=$(e2e_priv df --output=avail -B1 -- "$root" | tail -n 1 | tr -d ' ') || e2e_fail "read the free space of node a's image root"
  [ "$avail" -ge $((need + E2E4_OLD_IMAGE_MARGIN)) ] ||
    e2e_fail "node a's image root has $((avail >> 20)) MiB free; the copy of $ver needs $((need >> 20)) MiB and $((E2E4_OLD_IMAGE_MARGIN >> 20)) MiB more"
  e2e_priv rm -rf -- "$part" || e2e_fail "remove an old partial copy"
  if ! { e2e_priv cp -R --reflink=auto -- "$E2E_OLD_IMAGE" "$part" &&
    e2e_priv chown -R -- "$own" "$part" &&
    e2e_priv find "$part" -type f -exec chmod "$fmode" {} + &&
    e2e_priv chmod -- "$dmode" "$part" &&
    e2e_priv mv -T -- "$part" "$root/$ver"; }; then
    e2e_priv rm -rf -- "$part" || echo "the partial copy $part was not removed"
    e2e_fail "copy $ver into node a's image root"
  fi
}

# e2e4_node_default_is IMAGE: node a was seen lately with IMAGE as its default.
e2e4_node_default_is() {
  [ "$(e2e2_sql "SELECT count(*) FROM public.nodes WHERE id=:'id' AND default_image=:'img'
    AND last_seen_at > now() - interval '60 seconds'" -v id="$(e2e2_node_id a)" -v img="$1")" = 1 ]
}
# e4_node_away NODE: not seen in the scheduler's 90 s, so nothing is placed there.
e4_node_away() {
  [ "$(e2e2_sql "SELECT count(*) FROM public.nodes WHERE id=:'id' AND last_seen_at > now() - interval '90 seconds'" -v id="$1")" = 0 ]
}

# e2e4_old_image_on VER CUR: node a stopped, the copy and the drop-in put in
# place, node a started on them, pinned, and registered with VER as its default.
e2e4_old_image_on() {
  local ver=$1 cur=$2 unit=$work/p4/old-image.dropin d
  d=$(e2e4_dropin)
  e2e_priv cat "$_e2e_node_unit_path" | e2e4_default_image_exec "$ver" >"$unit" ||
    e2e_fail "the node's unit has no ExecStart with -node.default-image or a -node.image-dir line that goes on"
  e2e_priv systemctl stop "$_e2e_node_service.service" || e2e_fail "stop node a"
  e2e4_old_image_put "$ver" "$cur"
  e2e_priv mkdir -p "$d" || e2e_fail "make the drop-in directory"
  e2e_priv install -o root -g root -m 0644 "$unit" "$d/$E2E4_OLD_IMAGE_DROPIN" || e2e_fail "install the drop-in"
  e2e_priv systemctl daemon-reload || e2e_fail "daemon-reload"
  e2e_priv systemctl start "$_e2e_node_service.service" || e2e_fail "start node a with the older image: $(e4_journal 3)"
  e2e3_node_pin || e2e_fail "identify node a's unit"
  e2e2_poll 180 e2e4_node_default_is "$ver" ||
    e2e_fail "node a did not register with $ver as its default image within 180s ($(e4_journal 3))"
  echo "node a runs with the older image $ver as its default, a copy beside $cur"
}

# e2e4_old_image_undo is the stage's EXIT trap, also after a failure half way,
# and the stage's own last step: the stage's sandbox deleted if it is still
# there; node a stopped, the drop-in and the copy removed while it is down (a
# node without -node.default-image takes the first image by id, which may be
# the older one), node a started on its own flags and pinned, and seen again
# with the default image it had. Node b was down before and is not touched. It
# never exits, and returns 1 when something is not as before.
e2e4_old_image_undo() {
  local rc=0 d ver cur
  d=$(e2e4_dropin)
  ver=$(cat "$work/p4/old-image.ver" 2>/dev/null) || ver=""
  cur=$(cat "$work/p4/old-image.cur" 2>/dev/null) || cur=""
  if [ -n "$E2E4_OLD_ID" ] &&
    [ "$(e2e2_sql "SELECT count(*) FROM public.sandboxes WHERE id=:'id' AND deleted_at IS NULL" -v id="$E2E4_OLD_ID" 2>/dev/null)" = 1 ]; then
    BBRAFT_API_KEY=$api_key timeout 240 "$B" delete "$E2E4_OLD_ID" --yes --wait >/dev/null 2>&1 ||
      { echo "$E2E4_OLD_ID was not deleted"; rc=1; }
  fi
  if [ -n "$ver" ] || e2e_priv test -e "$d/$E2E4_OLD_IMAGE_DROPIN" || e2e_priv test -e "$(e2e4_old_image_part)"; then
    echo "putting node a back on its own flags and images"
    e2e_priv systemctl stop "$_e2e_node_service.service" || { echo "node a did not stop"; rc=1; }
    e2e_priv rm -f -- "$d/$E2E4_OLD_IMAGE_DROPIN" || { echo "the drop-in was not removed"; rc=1; }
    ! e2e_priv test -d "$d" || e2e_priv rmdir -- "$d" 2>/dev/null || true # only when empty
    e2e_priv rm -rf -- "$(e2e4_old_image_part)" || { echo "the partial copy was not removed"; rc=1; }
    if [ -n "$ver" ]; then
      if e2e_priv rm -rf -- "$_e2e_node_image_root/$ver"; then rm -f "$work/p4/old-image.ver"; else
        echo "the copy of $ver was not removed"
        rc=1
      fi
    fi
    e2e_priv systemctl daemon-reload || { echo "daemon-reload failed"; rc=1; }
  fi
  e2e3_node_restore
  if [ -n "$cur" ] && ! e2e2_poll 180 e2e4_node_default_is "$cur"; then
    echo "node a was not seen with its own default image $cur within 180s"
    rc=1
  fi
  return "$rc"
}

# e2e4_setup_of KEY ID: GET /api/bbraft/sandboxes/{id}/setup into secrets/setup.body.
e2e4_setup_of() { e2e4_xcall "$1" 200 setup GET "/sandboxes/$2/setup"; }

# e2e4_old_vars_modes KEY ID TAG: the variables reach a sync, a stream and a
# detached command (the server sends them with each call).
e2e4_old_vars_modes() {
  local key=$1 id=$2 tag=$3 names cmd pid
  names=$(e2e4_names "$tag")
  e2e4_vars_in "$key" "$id" "$tag" there "an old guest, sync"
  cmd="python3 $E2E4_GUEST_TOOL vars $names"
  jq -n --arg c "$cmd" '{command: $c, stream: true, timeoutSeconds: 60}' >"$work/p4/old-stream.json"
  e2e4_call "$key" 200 old-stream POST "/sandboxes/$id/commands" "$work/p4/old-stream.json"
  jq -j 'select(.type == "stdout") | .data // empty' "$work/secrets/old-stream.body" >"$work/p4/old-stream.out"
  e2e4_vars_are "an old guest, stream" "$tag" there "$work/p4/old-stream.out"
  jq -n --arg c "$cmd" '{command: $c, detached: true}' >"$work/p4/old-detached.json"
  e2e4_call "$key" 200 old-detached POST "/sandboxes/$id/commands" "$work/p4/old-detached.json"
  pid=$(jq -r '.processId // empty' "$work/secrets/old-detached.body")
  [ -n "$pid" ] || e2e_fail "an old guest: the detached command answered no processId"
  e2e4_exited "$key" "$id" "$pid" || e2e_fail "an old guest: the detached command did not exit within 30s"
  jq -r '.stdout // empty' "$work/secrets/ran-status.body" >"$work/p4/old-detached.out"
  e2e4_vars_are "an old guest, detached" "$tag" there "$work/p4/old-detached.out"
}

# e2e4_old_files_unsupported KEY ID TAG: no secret file is there, and the setup
# says not_supported for each.
e2e4_old_files_unsupported() {
  local path n
  e2e4_files_in "$1" "$2" "$3" gone "an old guest"
  e2e4_setup_of "$1" "$2"
  n=0
  while read -r path _; do
    jq -e --arg p "$path" '[.secretFiles[]? | select(.path == $p and .reason == "not_supported")] | length == 1' \
      "$work/secrets/setup.body" >/dev/null || e2e_fail "an old guest: the setup does not say not_supported for $path: $(jq -c '.secretFiles' "$work/secrets/setup.body" | e2e_redact)"
    n=$((n + 1))
  done <"$work/secrets/env-$3/files"
  echo "an old guest: no secret file, and the setup says not_supported for all $n"
}

# e2e4_ingress_of_a ID prints node a's record of the VM's ingress: held, open,
# or - when the node keeps none.
e2e4_ingress_of_a() {
  local f=$work/p4/old-vm.line
  e2e_priv timeout 20 python3 -I -B "$E2E4_TOOL" vmwatch --max 1 --stop "$work/p4/never" --out "$f" \
    --data "$_e2e_node_data_dir" --id "$1" || e2e_fail "read node a's record of $1"
  e2e_priv tail -n 1 "$f" | awk "$E2E4_VM_AWK END { print held }"
}

stage_p4_env_old_guest() {
  e2e4_stage "env-old-guest"
  local id a b ver cur held delivery
  a=$(e2e2_node_id a) b=$(e2e2_node_id b)
  [ -n "${E2E_OLD_IMAGE:-}" ] && [ -d "$E2E_OLD_IMAGE" ] ||
    e2e_fail "E2E_OLD_IMAGE is not the directory of a guest image built before Phase 4 (images/out/<version> of an older tree)"
  ver=$(basename -- "$E2E_OLD_IMAGE")
  cur=$(e2e2_sql "SELECT default_image FROM public.nodes WHERE id=:'id'" -v id="$a")
  [ -n "$cur" ] || e2e_fail "node a reports no default image"
  [ "$ver" != "$cur" ] && [ "$ver" != "$IMAGE_VERSION" ] || e2e_fail "E2E_OLD_IMAGE is the current image $ver, not an older one"
  ! e2e2_nodeb_alive || e2e_fail "node b runs: this stage needs node a alone, and leaves node b as it finds it (down)"
  # What the trap puts back: nothing is changed before it is set.
  rm -f "$work/p4/old-image.ver"
  printf '%s\n' "$cur" >"$work/p4/old-image.cur"
  E2E4_OLD_ID=""
  trap 'e2e4_old_image_undo || true' EXIT
  e2e4_env_make "$api_key" one
  e2e4_env_make "$api_key" two
  # Node b out of the way, so the sandbox can only land on node a.
  e2e2_poll 150 e4_node_away "$b" || e2e_fail "node b was seen in the last 90s, 150s into the stage: a create could be placed there"
  e2e4_old_image_on "$ver" "$cur"
  printf '{"type":"small","ttlSeconds":7200,"environment":"e2e-one"}' >"$work/p4/create.json"
  id=$(e2e4_new "$api_key" old-guest "$work/p4/create.json")
  E2E4_OLD_ID=$id
  e2e4_up "$api_key" "$id" "$a"
  e2e4_kit "$api_key" "$id"
  # The proof that the guest is old: a current guest would have the files.
  e2e4_old_files_unsupported "$api_key" "$id" one
  e2e4_old_vars_modes "$api_key" "$id" one
  echo "an old guest: 3 variables equal by SHA-256 in a sync, a stream and a detached command"
  # env_delivery: 'call' (db.EnvDeliveryCall) is what the lifecycle role writes
  # when the guest answers ApplyEnvironment with Unimplemented.
  delivery=$(e2e2_sql "SELECT env_delivery FROM public.sandboxes WHERE id=:'id'" -v id="$id")
  [ "$delivery" = call ] || e2e_fail "an old guest: env_delivery '$delivery', want call (the guest took ApplyEnvironment: E2E_OLD_IMAGE is not old enough)"
  held=$(e2e4_ingress_of_a "$id")
  [ "$held" = open ] || e2e_fail "an old guest: node a's record of the ingress after the start is '$held', want open"
  echo "an old guest: env_delivery call, node a's record of the ingress: $held"
  # An old guest with this server hands out a working host key: POST sshkey
  # answers an endpoint and the host key, and the SSH login from outside pins it.
  # A resume into another environment needs a scrub, which runs through Exec
  # while the ingress is held; the key it authorizes must stay.
  e2e4_ssh_setup "$api_key" "$id"
  # The guard that the image is old: its variables reach the API's commands
  # only, never a login.
  e2e4_vars_ssh "$api_key" "$id" one gone "an old guest, an SSH login"
  echo "an old guest: POST sshkey answered an endpoint and a host key; ssh host cmd and a login over SSH work and have none of the variables"
  e2e4_plant "$api_key" "$id"
  e2e4_stopped "$id"
  printf '{"environment":"e2e-two"}' >"$work/p4/resume.json"
  e2e4_resume "$api_key" "$id" "$work/p4/resume.json"
  e2e4_up "$api_key" "$id" "$a"
  e2e4_scrubbed "$api_key" "$id" one "an old guest resumed into e2e-two"
  e2e4_vars_in "$api_key" "$id" two there "an old guest resumed into e2e-two"
  e2e4_vars_in "$api_key" "$id" one gone "an old guest resumed into e2e-two"
  held=$(e2e4_ingress_of_a "$id")
  [ "$held" = open ] || e2e_fail "an old guest: node a's record of the ingress after the resume is '$held', want open"
  echo "an old guest resumed into e2e-two: credentials scrubbed through Exec, the user's file and key kept, e2e-two's variables in a command, ingress $held"
  e2e2_delete "$id"
  e2e4_old_image_undo || e2e_fail "node a is not back on its own flags and images"
  trap - EXIT
  echo "node a back on its own flags with $cur as its default; the copy of $ver and the drop-in are gone; node b left down"
  e2e_pass
}

# ---------------------------------------------------------------------------
# The git servers (clone, setup). They run in the client network namespace, on
# its address, as this user; each ends when the stage's end closes its input.
# ---------------------------------------------------------------------------
e2e4_git_repos() { # makes the bare repositories once; prints the good one's commit
  local d=$work/git w
  if [ ! -s "$d/head" ]; then
    w=$d/work
    mkdir -p "$w" "$d/repos/acme" "$d/ca"
    e4_git -C "$w" init -q
    printf 'e2e repository\n' >"$w/README"
    e4_git -C "$w" add README
    e4_git -C "$w" commit -q -m one
    e4_git -C "$d/repos/acme" init -q --bare good.git
    e4_git -C "$d/repos/acme" init -q --bare locked.git
    e4_git -C "$w" push -q "$d/repos/acme/good.git" main
    e4_git -C "$w" push -q "$d/repos/acme/locked.git" main
    e4_git -C "$w" rev-parse HEAD >"$d/head"
  fi
  cat "$d/head"
}
e4_git() {
  env -i PATH="$PATH" HOME="$work/git" GIT_CONFIG_NOSYSTEM=1 git -c user.name=e2e -c user.email=e2e@example.test \
    -c init.defaultBranch=main "$@" || e2e_fail "git $*"
}

e2e4_git_tokens() { # the right token and the one only the locked server knows
  local d=$work/secrets/git n
  [ -s "$d/token" ] && return 0
  mkdir -p "$d"
  for n in token locked-token; do
    (umask 077; e2e3_hex 24 >"$d/$n")
    e2e3_secret "$(cat "$d/$n")"
  done
}

# e2e4_git_serve NAME PORT TOKENFILE
e2e4_git_serve() {
  local d=$work/git n=$1 fd
  rm -f "$d/$n.in" "$d/$n.ready"
  mkfifo "$d/$n.in"
  e2e_client "$work/bin/gitsrv" -root "$d/repos" -listen "$E2E_NODE_CLIENT_ADDR:$2" -token-file "$3" \
    -ca-dir "$d/ca" -ready-file "$d/$n.ready" -max 2400 <"$d/$n.in" >>"$work/logs/gitsrv-$n.log" 2>&1 &
  exec {fd}>"$d/$n.in"
  E2E4_GIT_FDS+=("$fd")
  e2e2_poll 30 test -s "$d/$n.ready" || e2e_fail "the git server $n did not start (log: $(e4_tail "$work/logs/gitsrv-$n.log"))"
}

e2e4_git_down() {
  local fd
  for fd in "${E2E4_GIT_FDS[@]}"; do exec {fd}>&-; done
  E2E4_GIT_FDS=()
}

# e2e4_git_up starts both servers (one after the other: the first makes the CA).
e2e4_git_up() {
  e2e4_git_repos >/dev/null
  e2e4_git_tokens
  e2e4_git_serve good "$E2E4_GIT_PORT" "$work/secrets/git/token"
  e2e4_git_serve locked "$E2E4_GIT_PORT_LOCKED" "$work/secrets/git/locked-token"
  echo "git servers on $E2E_NODE_CLIENT_ADDR:$E2E4_GIT_PORT and :$E2E4_GIT_PORT_LOCKED, with a CA of their own"
}
e2e4_git_url() { printf 'https://%s:%s/acme/%s.git\n' "$E2E_NODE_CLIENT_ADDR" "$1" "$2"; } # PORT NAME

# e2e4_git_source makes, once per run, the saved snapshot whose system trusts
# the git CA. A sandbox made from it reaches the server: an anonymous request is
# refused with 401, which proves address, route and TLS.
e2e4_git_source() {
  local id out
  [ ! -s "$work/git/source.done" ] || return 0
  printf '{"type":"small","ttlSeconds":7200}' >"$work/p4/create.json"
  id=$(e2e4_new "$api_key" git-source "$work/p4/create.json")
  e2e4_up "$api_key" "$id"
  mkdir -p "$work/p4/gitca"
  cp "$work/git/ca/ca.pem" "$work/p4/gitca/e2e-git.crt"
  e2e_ok "$B" push "$id" "$work/p4/gitca" --to /tmp/e2e-gitca
  e2e4_in "$api_key" "$id" bash -c 'sudo cp /tmp/e2e-gitca/e2e-git.crt /usr/local/share/ca-certificates/ &&
    sudo update-ca-certificates >/dev/null && rm -rf /tmp/e2e-gitca && sync' >/dev/null
  out=$(e2e4_in "$api_key" "$id" bash -c "curl -sS -o /dev/null -w '%{http_code}' --max-time 20 $(e2e4_git_url "$E2E4_GIT_PORT" good)/info/refs?service=git-upload-pack 2>&1 || true")
  [ "$out" = 401 ] || e2e_fail "a sandbox does not reach the git server over TLS with the CA (got '$(e2e_redact <<<"$out" | cut -c1-200)', want 401)"
  e3_save_quiet "$id" "$E2E4_GIT_SAVED"
  e2e2_delete "$id"
  echo yes >"$work/git/source.done"
  echo "saved snapshot $E2E4_GIT_SAVED: its system trusts the git CA; an anonymous request from it got 401"
}
e3_save_quiet() { e2e3_save "$1" "$2" >/dev/null; }

# e2e4_git_env NAME [SETUP_SCRIPT_OF_GOOD]: an environment that selects acme/good
# (with the script), acme/missing and acme/locked, passes git, and an account
# credential for both servers' hosts (the token of the first; the second wants
# another). Prints the environment's id.
e2e4_git_env() {
  local name=$1 script=${2:-} d=$work/secrets/git id good missing locked host
  for host in "$E2E_NODE_CLIENT_ADDR:$E2E4_GIT_PORT" "$E2E_NODE_CLIENT_ADDR:$E2E4_GIT_PORT_LOCKED"; do
    (umask 077; jq -n --rawfile t "$d/token" --arg h "$host" '{host: $h, token: ($t | rtrimstr("\n"))}' >"$d/cred.json")
    e2e4_xcall "$api_key" 200 git-cred POST /git-credentials "$d/cred.json"
  done
  rm -f "$d/cred.json" "$work/secrets/git-cred.body"
  for n in good:"$E2E4_GIT_PORT" missing:"$E2E4_GIT_PORT" locked:"$E2E4_GIT_PORT_LOCKED"; do
    jq -n --arg u "$(e2e4_git_url "${n#*:}" "${n%%:*}")" '{url: $u}' >"$work/p4/repo.json"
    e2e4_xcall "$api_key" 200 repo POST /repositories "$work/p4/repo.json"
    jq -r '.repository.databaseId // empty' "$work/secrets/repo.body" >"$work/p4/repo-${n%%:*}.id"
    [ -s "$work/p4/repo-${n%%:*}.id" ] || e2e_fail "registering ${n%%:*}: no databaseId"
  done
  good=$(cat "$work/p4/repo-good.id") missing=$(cat "$work/p4/repo-missing.id") locked=$(cat "$work/p4/repo-locked.id")
  printf '{"name":"%s"}' "$name" >"$work/p4/env-name.json"
  e2e4_call "$api_key" 200 env-create POST /environments "$work/p4/env-name.json"
  id=$(jq -r --arg n "$name" '.environments[] | select(.name == $n) | .id' "$work/secrets/env-create.body")
  [ -n "$id" ] || e2e_fail "the new environment $name is not in the answer"
  jq -n --arg g "$good" --arg m "$missing" --arg l "$locked" --arg s "$script" '{safeForThirdParties: false, passGithub: true,
    repositories: [{repositoryId: $g, baseBranch: "main"} + (if $s == "" then {} else {setupScript: $s} end),
      {repositoryId: $m, baseBranch: "main"}, {repositoryId: $l, baseBranch: "main"}]}' >"$work/p4/env-git.json"
  e2e4_call "$api_key" 200 env-put PUT "/environments/$id" "$work/p4/env-git.json"
  printf '%s\n' "$id"
}

# e2e4_clone_is NAME STATUS REASON: in secrets/setup.body.
e2e4_clone_is() {
  jq -e --arg n "acme/$1" --arg s "$2" --arg r "$3" '[.repositories[]? | select(.fullName == $n)
    | select(.clone.status == $s and ((.clone.reason // "") == $r))] | length == 1' "$work/secrets/setup.body" >/dev/null ||
    e2e_fail "the clone of acme/$1 is not $2${3:+ ($3)}: $(jq -c --arg n "acme/$1" '[.repositories[]? | select(.fullName == $n) | .clone]' "$work/secrets/setup.body")"
}

stage_p4_clone() {
  e2e4_stage "clone"
  trap 'e2e4_git_down' EXIT
  e2e4_need_feature a environment
  local id head got n_auth
  head=$(e2e4_git_repos)
  e2e4_git_up
  e2e4_git_source
  e2e4_git_env e2e-git >/dev/null
  printf '{"from":"%s","type":"small","ttlSeconds":7200,"environment":"e2e-git"}' "$E2E4_GIT_SAVED" >"$work/p4/create.json"
  id=$(e2e4_new "$api_key" clone "$work/p4/create.json")
  e2e4_up "$api_key" "$id"
  e2e4_setup_of "$api_key" "$id"
  e2e4_clone_is good cloned ""
  e2e4_clone_is missing failed not_found
  e2e4_clone_is locked failed auth
  got=$(e2e4_in "$api_key" "$id" git -C /home/user/good rev-parse HEAD)
  [ "$got" = "$head" ] || e2e_fail "/home/user/good is at '${got:0:12}', the server's commit is ${head:0:12}"
  # shellcheck disable=SC2016 # expanded in the sandbox
  [ "$(e2e4_in "$api_key" "$id" bash -c 'for d in missing locked; do [ -e /home/user/$d ] && echo $d; done; true')" = "" ] ||
    e2e_fail "a failed clone left its directory"
  n_auth=$(grep -c 'authorized=true' "$work/logs/gitsrv-good.log" || true)
  [ "$n_auth" -ge 1 ] || e2e_fail "the git server never saw the token"
  ! grep -q 'authorized=true' "$work/logs/gitsrv-locked.log" || e2e_fail "the locked server took a token it does not know"
  echo "acme/good cloned at ${head:0:12} (the server took the token $n_auth times); acme/missing not_found; acme/locked auth (the token is not its own); no directory of a failed clone"
  e2e2_delete "$id"
  e2e_pass
}

# ---------------------------------------------------------------------------
# setup
# ---------------------------------------------------------------------------
# e2e4_setup_lines ID FILE prints the lines of a marker file in the sandbox (none
# when it is not there).
e2e4_setup_lines() { e2e4_in "$api_key" "$1" bash -c "cat /home/user/$2 2>/dev/null || true"; }
# e2e4_setup_seen ID FILE prints the lines of the marker file as one line, words
# apart by one space, no space at the end (whatever trailing newlines the answer
# had).
e2e4_setup_seen() { e2e4_setup_lines "$1" "$2" | tr '\n' ' ' | tr -s '[:space:]' ' ' | sed 's/ $//'; }
# e2e4_setup_why SEEN BOOT1 STATUS prints why the setupScript's marker file is not
# "begin BOOT1 end" (once, in the first boot), or nothing when it is.
e2e4_setup_why() {
  [ "$1" = "begin $2 end" ] ||
    printf "the setupScript's marker file reads '%s', want 'begin %s end' (once, in the first boot); setup: %s" "$1" "$2" "$3"
}
e2e4_setup_count() { e2e4_setup_lines "$1" "$2" | grep -c "^$3" || true; } # ID FILE WORD
e2e4_setup_is() { # ID STATUS: the create's files and setupScript, by /setup
  (e2e4_setup_of "$api_key" "$1") >/dev/null 2>&1 && jq -e --arg s "$2" '.setupStatus == $s' "$work/secrets/setup.body" >/dev/null
}
e2e4_repo_script_done() { # ID BOOT: acme/good's script of the start of BOOT has run
  (e2e4_setup_of "$api_key" "$1") >/dev/null 2>&1 &&
    jq -e '[.repositories[]? | select(.fullName == "acme/good") | .script.status == "done"] == [true]' "$work/secrets/setup.body" >/dev/null &&
    [ "$(e2e4_in_ok "$api_key" "$1" bash -c 'grep -c "^repo $(cat /proc/sys/kernel/random/boot_id)$" /home/user/e2e-setup-repo.txt')" = 1 ]
}
e2e4_boot() { e2e4_in "$api_key" "$1" cat /proc/sys/kernel/random/boot_id; }

stage_p4_setup() {
  e2e4_stage "setup"
  trap 'e2e4_git_down; e2e3_roles_restore' EXIT
  e2e4_need_feature a environment
  local id text files_ctl boot1 boot2 hist n seen why
  e2e4_git_repos >/dev/null
  e2e4_git_up
  e2e4_git_source
  text=e2e-setup-text-$(e2e3_hex 12)
  files_ctl=e2e-files-$(e2e3_hex 12)
  # shellcheck disable=SC2016 # run in the sandbox
  e2e4_git_env e2e-setup 'echo "repo $(cat /proc/sys/kernel/random/boot_id)" >>/home/user/e2e-setup-repo.txt' >/dev/null
  # The create's script: one "begin" when it begins, one "end" when it ends, 20 s
  # apart, so that the lifecycle role can die in between. The text names itself
  # in a comment that the command history must never show.
  # shellcheck disable=SC2016 # run in the sandbox
  jq -n --arg from "$E2E4_GIT_SAVED" --arg ctl "$files_ctl" --arg s "# $text
echo \"begin \$(cat /proc/sys/kernel/random/boot_id)\" >>/home/user/e2e-setup-once.txt
sleep 20
echo end >>/home/user/e2e-setup-once.txt" '{from: $from, type: "small", ttlSeconds: 7200, environment: "e2e-setup",
    files: [{path: "/home/user/e2e-files/one.txt", content: $ctl}], setupScript: $s}' >"$work/p4/create.json"
  id=$(e2e4_new "$api_key" setup "$work/p4/create.json")
  e2e4_up "$api_key" "$id"
  boot1=$(e2e4_boot "$id")
  [ "$(e2e4_in "$api_key" "$id" cat /home/user/e2e-files/one.txt)" = "$files_ctl" ] || e2e_fail "the create's file is not there with its contents"
  e2e2_poll 120 e4_setup_begun "$id" || e2e_fail "the create's setupScript did not begin within 120s of ready"
  [ "$(e2e4_setup_count "$id" e2e-setup-once.txt end)" = 0 ] || e2e_fail "the setupScript had ended before the kill: nothing would be proven"
  e2e4_role_kill9 lifecycle
  echo "lifecycle killed while the setupScript runs"
  sleep 3
  e2e3_role_start lifecycle
  e2e2_poll 180 e2e4_setup_is "$id" "done" || e2e_fail "setupStatus is not done within 180s of the restart: $(jq -c '{setupStatus, setupError}' "$work/secrets/setup.body" 2>/dev/null)"
  seen=$(e2e4_setup_seen "$id" e2e-setup-once.txt)
  why=$(e2e4_setup_why "$seen" "$boot1" "$(jq -c '{setupStatus, setupError}' "$work/secrets/setup.body" 2>/dev/null)")
  [ -z "$why" ] || e2e_fail "$why"
  e2e2_poll 60 e2e4_repo_script_done "$id" "$boot1" || e2e_fail "acme/good's script did not run once in the first start"
  echo "first start: the file written, acme/good's script ran once, the setupScript began once and ended once across the kill of the lifecycle role"
  # Another start: the repository's script again, the create's never.
  e2e4_stopped "$id"
  printf '{}' >"$work/p4/empty.json"
  e2e4_resume "$api_key" "$id" "$work/p4/empty.json"
  e2e4_up "$api_key" "$id"
  boot2=$(e2e4_boot "$id")
  [ "$boot2" != "$boot1" ] || e2e_fail "the resume did not boot again"
  e2e2_poll 120 e2e4_repo_script_done "$id" "$boot2" || e2e_fail "acme/good's script did not run in the second start"
  n=$(e2e4_setup_count "$id" e2e-setup-repo.txt repo)
  [ "$n" = 2 ] || e2e_fail "acme/good's script ran $n times in two starts, want 2"
  e2e4_setup_is "$id" "done" || e2e_fail "setupStatus is not done after the second start"
  [ "$(e2e4_setup_count "$id" e2e-setup-once.txt begin)" = 1 ] || e2e_fail "the create's setupScript ran again in the second start"
  echo "second start: acme/good's script again (2 lines, one per boot), the setupScript not again"
  # The history names the scripts, never their text.
  e2e4_call "$api_key" 200 setup-history GET "/sandboxes/$id/command-history?mode=process&limit=100"
  hist=$work/secrets/setup-history.body
  jq -e '[.commands[].command] | index("setup script") != null' "$hist" >/dev/null || e2e_fail "the history has no 'setup script'"
  jq -e '[.commands[].command] | index("setup script of acme/good") != null' "$hist" >/dev/null || e2e_fail "the history has no 'setup script of acme/good'"
  ! grep -qF -- "$text" "$hist" || e2e_fail "the history holds the text of the setupScript"
  ! grep -qF -- "boot_id" "$hist" || e2e_fail "the history holds the text of a repository's script"
  echo "the history shows 'setup script' and 'setup script of acme/good' ($(jq '[.commands[] | select(.command | startswith("setup script"))] | length' "$hist") records), never their text"
  e2e2_delete "$id"
  e2e_pass
}
e4_setup_begun() { local n; n=$( (e2e4_setup_count "$1" e2e-setup-once.txt begin) 2>/dev/null) && [ "${n:-0}" -ge 1 ]; }

# ---------------------------------------------------------------------------
# env-upgrade
# ---------------------------------------------------------------------------
# e2e4_upgrade_v2 makes version 2 of e2e-up: ONE has another value, TWO is gone,
# THREE stays; the first file stays, the second is gone. env-up2 holds what a
# sandbox on version 2 must have, env-up2x what it must not.
e2e4_upgrade_v2() {
  local d=$work/secrets/env-up n=$work/secrets/env-up2 x=$work/secrets/env-up2x one
  mkdir -p "$n" "$x"
  one=$(e2e3_hex 20)
  e2e3_secret "$one"
  (
    umask 077
    printf '%s' "$one" >"$n/ONE"
    {
      printf 'E2E_UP_ONE=%s\n' "$one"
      grep '^E2E_UP_THREE=' "$d/dotenv"
    } >"$n/dotenv"
    jq --rawfile env "$n/dotenv" '.envContents = $env | .secretFiles = [.secretFiles[0]]' "$d/put.json" >"$n/put.json"
  )
  {
    printf 'E2E_UP_ONE %s\n' "$(e2e4_sum "$n/ONE")"
    grep '^E2E_UP_THREE ' "$d/want"
    printf 'E2E_UP_TWO unset\n'
  } >"$n/want"
  head -n 1 "$d/files" >"$n/files"
  tail -n 1 "$d/files" >"$x/files"
  grep '^E2E_UP_TWO ' "$d/want" >"$x/want"
  e2e4_call "$api_key" 200 env-put PUT "/environments/$(cat "$d/id")" "$n/put.json"
  rm -f "$work/secrets/env-put.body"
}

e2e4_pin() { e2e2_sql "SELECT environment_version_id FROM public.sandboxes WHERE id=:'id'" -v id="$1"; }
e2e4_vars_now() { (e2e4_vars_in "$@") >/dev/null 2>&1; } # KEY ID TAG there|gone WHERE, as a condition

stage_p4_env_upgrade() {
  e2e4_stage "env-upgrade"
  trap 'e2e4_probes_stop' EXIT
  e2e4_need_feature a environment
  local live stopped boot pin1 pin_stopped latest ticks1 ticks2 up
  e2e4_env_make "$api_key" up
  printf '{"type":"small","ttlSeconds":7200,"environment":"e2e-up"}' >"$work/p4/create.json"
  live=$(e2e4_new "$api_key" up-live "$work/p4/create.json")
  stopped=$(e2e4_new "$api_key" up-stopped "$work/p4/create.json")
  e2e4_up "$api_key" "$live"
  e2e4_up "$api_key" "$stopped"
  e2e4_kit "$api_key" "$live"
  e2e4_kit "$api_key" "$stopped"
  e2e4_env_there "$api_key" "$live" up "before the upgrade, running"
  e2e4_env_there "$api_key" "$stopped" up "before the upgrade, to be stopped"
  e2e4_stopped "$stopped"
  boot=$(e2e4_boot "$live")
  pin1=$(e2e4_pin "$live")
  [ "$(e2e4_pin "$stopped")" = "$pin1" ] || e2e_fail "the two sandboxes are on different versions"
  # An SSH session opened before, which must stay up.
  e2e4_ssh_setup "$api_key" "$live"
  e2e4_probes_new
  E2E4_SSH_SECONDS=600 e2e4_probe e2e4_ssh "$live" -- 'while sleep 1; do echo tick; done' >"$E2E4_PROBES/ssh-session"
  e2e2_poll 30 grep -q tick "$E2E4_PROBES/ssh-session" || e2e_fail "the SSH session did not start"
  e2e4_upgrade_v2
  [ "$(e2e4_pin "$stopped")" = "$pin1" ] || e2e_fail "the stopped sandbox moved before the upgrade"
  e2e4_vars_in "$api_key" "$live" up there "after the new version, before the upgrade"
  printf '{}' >"$work/p4/upgrade.json"
  e2e4_call "$api_key" 200 upgrade POST "/environments/$(cat "$work/secrets/env-up/id")/upgrade" "$work/p4/upgrade.json"
  up=$(jq -c '{upgraded, upgradedLive, upgradedStopped, failed}' "$work/secrets/upgrade.body")
  [ "$up" = '{"upgraded":2,"upgradedLive":1,"upgradedStopped":1,"failed":0}' ] || e2e_fail "the upgrade answered $up"
  latest=$(jq -r '.latestVersionId' "$work/secrets/upgrade.body")
  [ "$latest" != "$pin1" ] || e2e_fail "the latest version is the old one"
  pin_stopped=$(e2e4_pin "$stopped")
  [ "$pin_stopped" = "$latest" ] || e2e_fail "the stopped sandbox is pinned to $pin_stopped after the upgrade, want $latest"
  echo "upgrade: $up; the stopped sandbox's pin moved at once"
  # The running one, in place.
  e2e2_poll 120 e2e4_vars_now "$api_key" "$live" up2 there x || e2e_fail "the running sandbox does not have version 2's variables within 120s"
  e2e4_vars_in "$api_key" "$live" up2 there "running, after the upgrade"
  e2e4_files_in "$api_key" "$live" up2 there "running, after the upgrade"
  e2e4_files_in "$api_key" "$live" up2x gone "running, after the upgrade"
  e2e4_vars_ssh "$api_key" "$live" up2 there "running, a new SSH login after the upgrade"
  [ "$(e2e4_pin "$live")" = "$latest" ] || e2e_fail "the running sandbox is not pinned to the latest version"
  [ "$(e2e4_boot "$live")" = "$boot" ] || e2e_fail "the running sandbox booted again"
  ticks1=$(grep -c tick "$E2E4_PROBES/ssh-session" || true)
  sleep 3
  ticks2=$(grep -c tick "$E2E4_PROBES/ssh-session" || true)
  [ "$ticks2" -gt "$ticks1" ] || e2e_fail "the SSH session opened before the upgrade is not up any more"
  echo "running: ONE new, TWO gone, THREE kept, the second file gone, in commands and a new SSH login; same boot; the session from before still ticks ($ticks2)"
  # The stopped one, at its resume.
  printf '{}' >"$work/p4/empty.json"
  e2e4_resume "$api_key" "$stopped" "$work/p4/empty.json"
  e2e4_up "$api_key" "$stopped"
  e2e4_vars_in "$api_key" "$stopped" up2 there "stopped, resumed after the upgrade"
  e2e4_files_in "$api_key" "$stopped" up2 there "stopped, resumed after the upgrade"
  e2e4_files_in "$api_key" "$stopped" up2x gone "stopped, resumed after the upgrade"
  echo "stopped: old pin until the upgrade, version 2's set at its resume"
  # End the session opened before the upgrade from inside the sandbox, and wait
  # for its client to exit: the client runs behind sudo in the client network
  # namespace, where killing the probe's shell does not reach it, and the
  # teardown proves that namespace empty. (The pattern does not match its own
  # command line.)
  e2e4_ssh "$live" -- 'pkill -f "do echo t[i]ck"' >/dev/null 2>&1 || true
  e2e2_poll 30 e2e4_probes_ended || e2e_fail "the SSH session opened before the upgrade did not end"
  e2e4_probes_stop
  e2e2_delete "$live"
  e2e2_delete "$stopped"
  e2e_pass
}
