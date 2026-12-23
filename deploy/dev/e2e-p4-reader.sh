#!/usr/bin/env bash
# The reader of e2e-p4.sh: it fetches the stored output of one command with
# GET .../command-history/{commandId}/logs in pages of a given size, joins the
# pages by their offset and fails on anything it did not expect. Sourced by
# e2e-p4.sh and by e2e-p4-selftest.sh, which runs it against a stand-in server
# (deploy/dev/logsfake) whose bad answers must each fail.
#
# It needs curl, jq, base64 and sha256sum, and these variables:
#   E2E4_API     base URL of the API, without /api/v1
#   E2E4_CURLRC  a curl config file with the Authorization header (0600); the
#                key never travels in argv
#   E2E4_TMP     a directory for the page bodies and the joined output
# Every function returns 1 and prints why on stderr; it never exits, so the
# caller decides what a failure means (e2e_fail in the script).
#
# What it checks on every page: HTTP 200; the answer is for the command and
# stream asked; offset, nextOffset and size are integers; data is base64; the
# decoded data is exactly nextOffset - offset bytes and at most the page size;
# offset is the next expected offset (an overlap or a hole in it fails), unless
# the skip is exactly one of the gaps the caller declared; done is true only
# with nextOffset equal to size; a page makes progress. A declared gap that was
# not seen fails as well: expected truncation is checked as strictly as its
# absence.

# Results of the last e2e4_read_logs.
E2E4_SIZE=""   # size the last page reported
E2E4_DONE=""   # done of the last page
E2E4_PAGES=0   # pages fetched
E2E4_SHA=""    # SHA-256 of the joined data (gaps are not in it)
E2E4_GOT=0     # bytes of joined data
E2E4_UNTIL="done" # done: read until done; caught-up: stop at the end of what exists

# e2e4_say prints a reason on stderr and keeps it in $E2E4_TMP/reader.err, where
# the caller finds it for the failure message (e2e4_why).
e2e4_say() { printf '%s\n' "$*" >&2; printf '%s\n' "$*" >>"$E2E4_TMP/reader.err"; }
e2e4_why() { tail -n 3 "$E2E4_TMP/reader.err" 2>/dev/null | cut -c1-600; }

# e2e4_logs_get SANDBOX COMMAND STREAM OFFSET LIMIT BODYFILE prints the status.
e2e4_logs_get() {
  curl -sS --max-time 120 -K "$E2E4_CURLRC" -o "$6" -w '%{http_code}' \
    "$E2E4_API/api/v1/sandboxes/$1/command-history/$2/logs?stream=$3&offset=$4&limit=$5&encoding=base64" \
    2>>"$E2E4_TMP/reader-curl.err" || true
}

# e2e4_read_logs SANDBOX COMMAND STREAM PAGE OUTFILE [GAP...]: GAP is START-END,
# a range of raw offsets the output is expected not to have kept.
e2e4_read_logs() {
  local sbx=$1 cmd=$2 stream=$3 page=$4 out=$5
  shift 5
  local -a gaps=("$@")
  local next=0 pages=0 code body=$E2E4_TMP/page.body chunk=$E2E4_TMP/page.bin
  local off nxt size "done" enc rcmd rstream n i seen=0 g gs ge matched maxpages
  [[ $page =~ ^[0-9]+$ ]] && [ "$page" -ge 1 ] && [ "$page" -le 1048576 ] || { e2e4_say "reader: bad page size '$page'"; return 1; }
  : >"$out"
  : >"$E2E4_TMP/reader.err"
  E2E4_SIZE="" E2E4_DONE="" E2E4_PAGES=0 E2E4_SHA="" E2E4_GOT=0
  while :; do
    code=$(e2e4_logs_get "$sbx" "$cmd" "$stream" "$next" "$page" "$body")
    [ "$code" = 200 ] || { e2e4_say "reader: $cmd $stream offset $next: HTTP $code: $(head -c 200 "$body" 2>/dev/null)"; return 1; }
    IFS=$'\t' read -r off nxt size "done" enc rcmd rstream < <(
      jq -r '[.offset, .nextOffset, .size, .done, .encoding, .commandId, .stream] | map(if . == null then "" else tostring end) | join("\t")' "$body" 2>/dev/null
    ) || { e2e4_say "reader: $cmd $stream offset $next: the answer is not the expected JSON"; return 1; }
    [ "$enc" = base64 ] || { e2e4_say "reader: $cmd $stream offset $next: encoding '$enc', want base64"; return 1; }
    [ "$rcmd" = "$cmd" ] && [ "$rstream" = "$stream" ] || { e2e4_say "reader: the answer is for '$rcmd' '$rstream', asked '$cmd' '$stream'"; return 1; }
    for n in "$off" "$nxt" "$size"; do
      [[ $n =~ ^[0-9]+$ ]] || { e2e4_say "reader: $cmd $stream offset $next: offset, nextOffset or size is not an integer ('$off' '$nxt' '$size')"; return 1; }
    done
    [ "$done" = true ] || [ "$done" = false ] || { e2e4_say "reader: $cmd $stream offset $next: done is '$done'"; return 1; }
    jq -j '.data // empty' "$body" 2>/dev/null | base64 -d >"$chunk" 2>/dev/null ||
      { e2e4_say "reader: $cmd $stream offset $next: data is not base64"; return 1; }
    n=$(stat -c %s "$chunk")
    [ "$nxt" -ge "$off" ] || { e2e4_say "reader: $cmd $stream: nextOffset $nxt below offset $off"; return 1; }
    [ "$n" = $((nxt - off)) ] ||
      { e2e4_say "reader: $cmd $stream offset $off: $n data bytes for $((nxt - off)) bytes of offsets (a hole inside the page)"; return 1; }
    [ "$n" -le "$page" ] || { e2e4_say "reader: $cmd $stream offset $off: $n bytes in a page of at most $page"; return 1; }
    if [ "$off" -lt "$next" ]; then
      e2e4_say "reader: $cmd $stream: a page starts at $off, expected $next (an overlap of $((next - off)) bytes)"
      return 1
    fi
    if [ "$off" -gt "$next" ]; then
      matched=0
      for i in "${!gaps[@]}"; do
        g=${gaps[$i]}
        [ -n "$g" ] || continue
        gs=${g%-*} ge=${g#*-}
        if [ "$gs" = "$next" ] && [ "$ge" = "$off" ]; then
          matched=1
          gaps[i]=""
          seen=$((seen + 1))
          break
        fi
      done
      [ "$matched" = 1 ] ||
        { e2e4_say "reader: $cmd $stream: expected offset $next, the page starts at $off (a hole of $((off - next)) bytes that is not a declared gap)"; return 1; }
    fi
    cat "$chunk" >>"$out"
    E2E4_GOT=$((E2E4_GOT + n))
    pages=$((pages + 1))
    # shellcheck disable=SC2034 # E2E4_DONE is a result, read by the callers in other files
    E2E4_PAGES=$pages E2E4_SIZE=$size E2E4_DONE=$done
    if [ "$done" = true ]; then
      [ "$nxt" = "$size" ] || { e2e4_say "reader: $cmd $stream: done at nextOffset $nxt but size $size"; return 1; }
      break
    fi
    if [ "$nxt" = "$next" ] && [ "$n" = 0 ] && [ "$off" = "$next" ]; then
      [ "$E2E4_UNTIL" = caught-up ] && [ "$nxt" -ge "$size" ] && break
      e2e4_say "reader: $cmd $stream offset $next: no progress and not done (size $size)"
      return 1
    fi
    [ "$nxt" -gt "$next" ] || { e2e4_say "reader: $cmd $stream offset $next: nextOffset $nxt does not advance"; return 1; }
    next=$nxt
    if [ "$E2E4_UNTIL" = caught-up ] && [ "$next" -ge "$size" ]; then break; fi
    maxpages=$((size / page + ${#gaps[@]} + 4096))
    [ "$pages" -le "$maxpages" ] || { e2e4_say "reader: $cmd $stream: more than $maxpages pages for $size bytes"; return 1; }
  done
  for g in "${gaps[@]}"; do
    [ -z "$g" ] || { e2e4_say "reader: $cmd $stream: the declared gap $g was not in the output"; return 1; }
  done
  E2E4_SHA=$(sha256sum "$out" | cut -d' ' -f1)
  return 0
}

# e2e4_logs_verify SANDBOX COMMAND STREAM PAGE SIZE SHA [GAP...]: the stream is
# read to its end and is SIZE bytes in all (gaps included), its data hashes to
# SHA, and the last page said done. GAPs are as in e2e4_read_logs. E2E4_CHECK, if
# set, is a command that is given the joined file and prints where it first
# differs from what was expected, for the failure message.
E2E4_CHECK=""
e2e4_logs_verify() {
  local sbx=$1 cmd=$2 stream=$3 page=$4 want_size=$5 want_sha=$6 file=$E2E4_TMP/joined.bin
  shift 6
  E2E4_UNTIL="done"
  e2e4_read_logs "$sbx" "$cmd" "$stream" "$page" "$file" "$@" || return 1
  [ "$E2E4_SIZE" = "$want_size" ] ||
    { e2e4_say "reader: $cmd $stream: size $E2E4_SIZE, want $want_size"; return 1; }
  if [ "$E2E4_SHA" != "$want_sha" ]; then
    e2e4_say "reader: $cmd $stream: SHA-256 of $E2E4_GOT bytes read in $E2E4_PAGES pages of $page differs from the expected one${E2E4_CHECK:+: $($E2E4_CHECK "$file" 2>&1)}"
    return 1
  fi
  return 0
}

# e2e4_logs_prefix SANDBOX COMMAND STREAM PAGE CHECK_ARGS...: for a command that
# is still running: reads what exists now and fails unless it is a correct
# prefix. CHECK is E2E4_CHECK, called with the joined file; it must exit 0 for a
# correct prefix. Sets E2E4_GOT to the number of bytes read.
e2e4_logs_prefix() {
  local sbx=$1 cmd=$2 stream=$3 page=$4 file=$E2E4_TMP/prefix.bin
  [ -n "$E2E4_CHECK" ] || { e2e4_say "reader: no prefix check configured"; return 1; }
  E2E4_UNTIL=caught-up
  e2e4_read_logs "$sbx" "$cmd" "$stream" "$page" "$file" || { E2E4_UNTIL="done"; return 1; }
  E2E4_UNTIL="done"
  "$E2E4_CHECK" "$file" >"$E2E4_TMP/prefix.say" 2>&1 ||
    { e2e4_say "reader: $cmd $stream: what was read ($E2E4_GOT bytes) is not a correct prefix: $(cat "$E2E4_TMP/prefix.say")"; return 1; }
  return 0
}
