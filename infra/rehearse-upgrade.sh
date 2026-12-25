#!/usr/bin/env bash
# Rehearse the database part of a bbraft-server upgrade on a copy of the
# database: restore a dump into a database of its own, let the new server
# migrate it, and compare the data before and after. The live database is only
# read. Run it as root on the control host:
#
#   rehearse-upgrade.sh --server-binary /root/bbraft-server.new --from 6 --to 23
#
# See docs/upgrade-checklist.md. Exit code: 0 passed, 1 a check failed,
# 2 refused before anything was tried, 3 stopped (time limit or a signal).
set -uo pipefail
umask 077

# The copy's database and the role that owns it. Fixed, so that no option can
# point the rehearsal at another database.
readonly copy=bbraft_rehearsal

usage() {
	cat <<'EOF'
usage: rehearse-upgrade.sh --server-binary FILE --from N --to N [options]

  --server-binary FILE   the NEW bbraft-server
  --from N               migration the database is at now (0.1.0: 6)
  --to N                 migration the new server brings: the highest number in
                         internal/db/migrations/
  --dump FILE            rehearse this pg_dump -Fc file (only read); without it
                         the script dumps the live database first
  --time-limit SECONDS   stop and clean up after this long (default 3600)
  --master-key FILE      (default /etc/bbraft-server/secrets-master-key)
  --live-database NAME   (default bbraft)
  --pg-socket DIR        PostgreSQL's socket directory (default /var/run/postgresql)
  --pg-port PORT         (default 5432)
  --listen-port PORT     free loopback port for the rehearsed server (default 18443)
  --work-dir DIR         where the dump goes (default /var/tmp)
EOF
	exit 2
}

say() { printf '%s\n' "$*"; }
refuse() {
	result="REFUSED: $*"
	exit 2
}
stop() {
	result="STOP: $*"
	exit 3
}
failures=0
ok() { say "ok    $*"; }
bad() {
	failures=$((failures + 1))
	say "FAIL  $*"
}
give_up() { # a failed step the later ones depend on
	bad "$*"
	exit 1
}

result="" child="" dir="" made_role=0 made_db=0
binary="" from="" to="" dump="" limit=3600 master_key=/etc/bbraft-server/secrets-master-key
live=bbraft socket=/var/run/postgresql port=5432 listen_port=18443 work_dir=/var/tmp
while [ $# -gt 0 ]; do
	case $1 in
	--server-binary | --from | --to | --dump | --time-limit | --master-key | --live-database | --pg-socket | --pg-port | --listen-port | --work-dir)
		[ $# -ge 2 ] || usage
		;;
	*) usage ;;
	esac
	case $1 in
	--server-binary) binary=$2 ;;
	--from) from=$2 ;;
	--to) to=$2 ;;
	--dump) dump=$2 ;;
	--time-limit) limit=$2 ;;
	--master-key) master_key=$2 ;;
	--live-database) live=$2 ;;
	--pg-socket) socket=$2 ;;
	--pg-port) port=$2 ;;
	--listen-port) listen_port=$2 ;;
	--work-dir) work_dir=$2 ;;
	esac
	shift 2
done
[ -n "$binary" ] && [ -n "$from" ] && [ -n "$to" ] || usage

# --- Running things ----------------------------------------------------------

base_env=(env -i PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin LC_ALL=C HOME=/)
# PostgreSQL's superuser over the local socket. The fixed output settings make
# the digests before and after comparable.
pg=(setpriv --reuid=postgres --regid=postgres --init-groups "${base_env[@]}"
	PGHOST="$socket" PGPORT="$port" PGCONNECT_TIMEOUT=10)
pg_settings='-c timezone=UTC -c datestyle=ISO -c intervalstyle=postgres -c bytea_output=hex -c extra_float_digits=1'

# sql DATABASE: run the statements on stdin, bounded. Values come out as a|b.
sql() {
	timeout --foreground -k 5 120 "${pg[@]}" PGOPTIONS="$pg_settings -c statement_timeout=60s -c lock_timeout=20s" \
		psql -XAtq -v ON_ERROR_STOP=1 -d "$1" 2>/dev/null
}

check_time() { ((SECONDS < limit)) || stop "the time limit of $limit s is over"; }

# run IN OUT COMMAND: a step that may take long. It runs in the background in
# its own session, because bash handles a signal only between commands: this
# way the time limit and Ctrl-C end a restore that hangs. Standard error goes
# to $dir/step.err.
run() {
	local in=$1 out=$2
	shift 2
	setsid "$@" <"$in" >"$out" 2>"$dir/step.err" &
	child=$!
	while kill -0 "$child" 2>/dev/null; do
		check_time
		sleep 0.1
	done
	local rc=0
	wait "$child" || rc=$?
	child=""
	return "$rc"
}

# The first error of the last step. What follows "ERROR:" can quote the
# database's rows, so it stays in PostgreSQL's log.
step_error() {
	local line
	line=$(grep -m 1 -E 'error:' "$dir/step.err" | sed "s/ERROR:.*/(the rest is in PostgreSQL's log)/" | cut -c 1-200)
	say "      ${line:-no message}"
}

# end_child SECONDS: end the running child and its group, by force after that
# long. Returns its exit code, 137 when it had to be killed.
end_child() {
	local pid=$child rc=0 deadline=$((SECONDS + $1))
	[ -n "$pid" ] || return 0
	kill -TERM -- "-$pid" 2>/dev/null || kill -TERM "$pid" 2>/dev/null
	while kill -0 "$pid" 2>/dev/null && ((SECONDS < deadline)); do sleep 0.1; done
	kill -KILL -- "-$pid" 2>/dev/null
	wait "$pid" 2>/dev/null || rc=$?
	child=""
	return "$rc"
}

# finish runs on every exit: it removes what this run made, and nothing else,
# then prints the result.
finish() {
	local code=$? left=()
	trap - EXIT
	trap '' INT TERM HUP
	end_child 10
	if [ "$made_db" = 1 ]; then
		sql postgres <<<"DROP DATABASE IF EXISTS $copy WITH (FORCE)" >/dev/null
		[ "$(sql postgres <<<"SELECT count(*) FROM pg_database WHERE datname = '$copy'")" = 0 ] ||
			left+=("the database $copy")
	fi
	if [ "$made_role" = 1 ]; then
		sql postgres <<<"DROP ROLE IF EXISTS $copy" >/dev/null
		[ "$(sql postgres <<<"SELECT count(*) FROM pg_roles WHERE rolname = '$copy'")" = 0 ] ||
			left+=("the role $copy")
	fi
	if [ -n "$dir" ]; then
		rm -rf -- "$dir"
		[ ! -e "$dir" ] || left+=("the directory $dir")
	fi
	if ((${#left[@]} > 0)); then
		bad "clean up: this is left, remove it by hand:"
		printf '        %s\n' "${left[@]}"
		[ "$code" != 0 ] || code=1
	elif [ -n "$dir" ]; then
		ok "cleaned up: the copy, its role and the work directory are gone"
	fi
	if [ -z "$result" ]; then
		if [ "$code" = 0 ]; then
			result="PASS: migration $from to $to on the copy"
		else
			result="FAIL: $failures failed; do not upgrade"
		fi
	fi
	say "$result"
	exit "$code"
}
trap finish EXIT
trap 'stop "interrupted"' INT TERM HUP
trap '' PIPE # a closed terminal must not skip the clean-up

# --- Preflight: nothing is created before the last of these passed -----------

whole() { [[ $1 =~ ^[1-9][0-9]{0,8}$ ]]; }
{ whole "$from" && whole "$to" && ((from < to)); } || refuse "--from and --to are migration numbers, --from the lower one"
whole "$limit" || refuse "--time-limit is a number of seconds"
{ whole "$port" && whole "$listen_port"; } || refuse "--pg-port and --listen-port are port numbers"
[[ $live =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] || refuse "--live-database is not a plain database name"
[ "$live" != "$copy" ] || refuse "--live-database is the rehearsal's own name"
[ "$(id -u)" = 0 ] || refuse "run it as root: it becomes the postgres user and reads the master key"
for tool in psql pg_dump pg_restore setpriv setsid timeout flock od df stat realpath; do
	command -v "$tool" >/dev/null || refuse "needs $tool"
done
[ -f "$binary" ] && [ -x "$binary" ] || refuse "no program at $binary"
binary=$(realpath "$binary")
version=$(timeout --foreground 10 "${base_env[@]}" "$binary" -version 2>/dev/null) || refuse "$binary -version fails"
[[ $version == "bbraft-server "* ]] || refuse "$binary is not a bbraft-server"
[ -f "$master_key" ] && [ -r "$master_key" ] || refuse "no master key at $master_key"
master_key=$(realpath "$master_key")
if [ -n "$dump" ]; then
	[ -f "$dump" ] && [ -r "$dump" ] || refuse "no dump at $dump"
	dump=$(realpath "$dump")
fi
[ -d "$work_dir" ] || refuse "no directory $work_dir"
work_dir=$(realpath "$work_dir")
cd / || refuse "cannot change to /" # the postgres user cannot enter /root

exec 9>/run/bbraft-rehearsal.lock || refuse "cannot open /run/bbraft-rehearsal.lock"
flock -n 9 || refuse "another rehearsal is running"

listening() { (exec 3<>"/dev/tcp/127.0.0.1/$listen_port") 2>/dev/null; }
! listening || refuse "port $listen_port is in use; pick another with --listen-port"

[ "$(sql postgres <<<"SELECT rolsuper FROM pg_roles WHERE rolname = current_user")" = t ] ||
	refuse "cannot reach PostgreSQL as its superuser at $socket, port $port"
[ "$(sql postgres <<<"SELECT current_setting('server_version_num')::int >= 130000")" = t ] ||
	refuse "PostgreSQL is older than 13"
[ "$(sql postgres <<<"SELECT count(*) FROM pg_database WHERE datname = '$live'")" = 1 ] ||
	refuse "there is no database $live here; name the live one with --live-database"
[ "$(sql postgres <<<"SELECT (SELECT count(*) FROM pg_database WHERE datname = '$copy') + (SELECT count(*) FROM pg_roles WHERE rolname = '$copy')")" = 0 ] ||
	refuse "a database or role $copy exists already. If it is left from an earlier rehearsal, remove it: DROP DATABASE $copy; DROP ROLE $copy;"

# migration DATABASE prints the migration it is at.
migration() {
	sql "$1" <<<"SELECT coalesce(max(version_id), 0) FROM public.goose_db_version WHERE is_applied"
}
live_before=$(migration "$live") || refuse "$live is not a bbraft database: it has no goose_db_version table"
[ -n "$dump" ] || [ "$live_before" = "$from" ] || refuse "$live is at migration $live_before, not at $from"

# The copy needs room for itself and for what the migrations rewrite; the dump
# is smaller than the database.
size=$(sql postgres <<<"SELECT pg_database_size('$live')")
data_dir=$(sql postgres <<<"SHOW data_directory")
[[ $size =~ ^[0-9]+$ ]] && [ -d "$data_dir" ] || refuse "cannot read the size of $live"
available() { df -B1 --output=avail "$1" | tail -n 1 | tr -d ' '; }
need_copy=$((size * 2 + 268435456))
need_dump=0
[ -n "$dump" ] || need_dump=$size
[ "$(stat -c %d "$data_dir")" != "$(stat -c %d "$work_dir")" ] || need_copy=$((need_copy + need_dump))
[ "$(available "$data_dir")" -ge "$need_copy" ] || refuse "not enough room on the disk of $data_dir: needs $((need_copy / 1048576)) MiB"
[ "$(available "$work_dir")" -ge "$need_dump" ] || refuse "not enough room in $work_dir: needs $((need_dump / 1048576)) MiB"

say "rehearsal of migrations $from to $to with $version"
say "time limit $limit s; the live database $live is only read"

# --- The throwaway role ------------------------------------------------------

dir=$(mktemp -d "$work_dir/bbraft-rehearsal.XXXXXXXX") || refuse "cannot create a directory in $work_dir"
random() { od -An -v -N 24 -tx1 /dev/urandom | tr -d ' \n'; }
password=$(random)
random >"$dir/gateway-token"
# The password goes in through a pipe, and not into PostgreSQL's log.
made_role=1
printf "SET log_statement = 'none'; SET log_min_duration_statement = -1; SET log_min_error_statement = 'panic'; CREATE ROLE %s LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD '%s';\n" \
	"$copy" "$password" | sql postgres || refuse "cannot create the role $copy"

# The role must be unable to change anything in the live database, so that even
# a rehearsal that reached it would fail there. Before PostgreSQL 15, and in a
# database upgraded from there, every role may create tables in schema public.
rights=$(
	sql "$live" <<EOF
SELECT 'CREATE in schema ' || nspname FROM pg_namespace
WHERE nspname !~ '^pg_' AND nspname <> 'information_schema' AND has_schema_privilege('$copy', oid, 'CREATE')
UNION ALL
SELECT 'CREATE in the database' WHERE has_database_privilege('$copy', current_database(), 'CREATE')
UNION ALL
SELECT 'write to table ' || c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname !~ '^pg_' AND n.nspname <> 'information_schema' AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
  AND has_table_privilege('$copy', c.oid, 'INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER')
ORDER BY 1 LIMIT 5;
EOF
) || refuse "cannot read the rights on $live"
if [ -n "$rights" ]; then
	say "Every PostgreSQL role, also one made a moment ago, has these rights in $live:"
	while IFS= read -r line; do say "  $line"; done <<<"$rights"
	say "The rehearsal relies on a role that can change nothing there, and it does not"
	say "change rights on a live database. See docs/upgrade-checklist.md."
	refuse "a new role can change the live database $live"
fi
ok "the role $copy can change nothing in $live"

# --- The copy ----------------------------------------------------------------

if [ -z "$dump" ]; then
	dump=$dir/live.dump
	taken=$(date -u '+%Y-%m-%d %H:%M:%S UTC')
	run /dev/null "$dump" "${pg[@]}" pg_dump -Fc --lock-wait-timeout=30s -d "$live" || {
		step_error
		give_up "dump of $live"
	}
	ok "dump of $live: $(($(stat -c %s "$dump") / 1024)) KiB"
	say "      It is one consistent snapshot, taken at $taken. What the live server"
	say "      has written since then is not in it."
else
	ok "dump $dump: $(($(stat -c %s "$dump") / 1024)) KiB, opened read-only"
	say "      Its file is from $(date -u -r "$dump" '+%Y-%m-%d %H:%M:%S UTC'). What was written to the database after"
	say "      the dump began is not in it."
fi

made_db=1
sql postgres <<<"CREATE DATABASE $copy OWNER $copy" || give_up "create the database $copy"
run "$dump" /dev/null "${pg[@]}" pg_restore --exit-on-error --no-owner --no-acl --role="$copy" -d "$copy" || {
	step_error
	give_up "restore into $copy"
}
now=$(migration "$copy") || give_up "the dump holds no bbraft database"
[ "$now" = "$from" ] || give_up "the dump is at migration $now, not at $from"
ok "restored into $copy, at migration $now"

# digests.sql has one query per table: its rows and two sums over a hash of
# each row, with the columns the table has now. The same file runs again after
# the migrations, so it compares exactly the old columns.
sql "$copy" >"$dir/digests.sql" <<EOF || give_up "read the tables of the copy"
SELECT format(
	'SELECT %L, count(*), coalesce(sum((''x'' || substr(h, 1, 16))::bit(64)::bigint::numeric), 0), coalesce(sum((''x'' || substr(h, 17, 16))::bit(64)::bigint::numeric), 0) FROM (SELECT md5(ROW(%s)::text) AS h FROM public.%I%s) AS t;',
	c.relname, string_agg(quote_ident(a.attname), ', ' ORDER BY a.attnum), c.relname,
	CASE WHEN c.relname = 'goose_db_version' THEN ' WHERE version_id <= $from' ELSE '' END)
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p')
GROUP BY c.relname ORDER BY c.relname;
EOF
digests() { # digests FILE: a query that fails leaves its table out
	run "$dir/digests.sql" "$1" "${pg[@]}" PGOPTIONS="$pg_settings" psql -XAtq -d "$copy"
}
digests "$dir/before" || give_up "read the copy"
[ -s "$dir/before" ] && [ "$(wc -l <"$dir/before")" = "$(wc -l <"$dir/digests.sql")" ] || give_up "read every table of the copy"

say "      state: live sandboxes, deleted ones"
sql "$copy" <<<"SELECT '      ' || state || ': ' || count(*) FILTER (WHERE deleted_at IS NULL) || ', ' || count(*) FILTER (WHERE deleted_at IS NOT NULL) FROM sandboxes GROUP BY state ORDER BY state"
[ "$(sql "$copy" <<<"SELECT count(*) FROM sandboxes")" != 0 ] || say "      none: this database proves little"

# compare FILE WHEN: the old data is what it was before the migrations.
compare() {
	local -A count sums
	local table rows one two tables=0 total=0 wrong=0
	while IFS='|' read -r table rows one two; do
		count[$table]=$rows
		sums[$table]="$one $two"
	done <"$1"
	while IFS='|' read -r table rows one two; do
		tables=$((tables + 1))
		total=$((total + rows))
		if [ -z "${count[$table]+set}" ]; then
			bad "$2: $table cannot be read with its old columns"
		elif [ "${count[$table]}" != "$rows" ]; then
			bad "$2: $table had $rows rows, now ${count[$table]}"
		elif [ "${sums[$table]}" != "$one $two" ]; then
			bad "$2: $table has as many rows, but an old column changed"
		else
			continue
		fi
		wrong=1
	done <"$dir/before"
	[ "$wrong" = 1 ] || ok "$2: all old columns unchanged, $tables tables, $total rows"
}

# --- The migrations ----------------------------------------------------------

printf 'postgres://%s:%s@127.0.0.1:%s/%s?sslmode=disable\n' "$copy" "$password" "$port" "$copy" >"$dir/database-url"

# The command of docs/deploy.md, "Upgrading the server". Only the edge role:
# the others would act on the sandboxes the copy lists.
server_args=(
	-roles edge
	-edge.domain on.example.com
	-edge.listen "127.0.0.1:$listen_port"
	-edge.tls-mode off
	-node.gateway-dial 127.0.0.1:1
	-node.gateway-token-file "$dir/gateway-token"
	-database.url-file "$dir/database-url"
	-secrets.master-key-file "$master_key"
)

# serve WHAT: start the server on the copy, wait until it listens, stop it.
serve() {
	local begin end code=0
	[[ $(<"$dir/database-url") =~ ^postgres://bbraft_rehearsal:[0-9a-f]{48}@127\.0\.0\.1:"$port"/bbraft_rehearsal\?sslmode=disable$ ]] ||
		refuse "the URL does not name the database bbraft_rehearsal"
	begin=${EPOCHREALTIME/[.,]/}
	setsid "${base_env[@]}" "$binary" "${server_args[@]}" </dev/null >"$dir/server.log" 2>&1 &
	child=$!
	until listening; do
		check_time
		if ! kill -0 "$child" 2>/dev/null; then
			child=""
			say "      $(grep '^bbraft-server: ' "$dir/server.log" | tail -n 1 | cut -c 1-300)"
			say "      PostgreSQL's log has the full error. The copy is at migration $(migration "$copy")."
			give_up "$1: the server ended instead of listening"
		fi
		sleep 0.05
	done
	end=${EPOCHREALTIME/[.,]/}
	kill -0 "$child" 2>/dev/null || give_up "$1: something else listens on port $listen_port"
	end_child 20 || code=$?
	[ "$code" = 0 ] || give_up "$1: the server did not stop cleanly (exit code $code)"
	ok "$1: listening after $(((end - begin) / 1000)) ms, stopped cleanly"
}

say "migrating the copy"
serve "migrations $from to $to"
now=$(migration "$copy")
if [ "$now" = "$to" ]; then
	ok "the copy is at migration $now"
else
	bad "the copy is at migration $now, not at $to"
fi
# The numbers 54 to 69 were never used.
wrong=$(
	sql "$copy" <<EOF
SELECT string_agg(n || ' (' || records || ' times)', ', ' ORDER BY n) FROM (
	SELECT n, count(g.version_id) AS records FROM generate_series(1, $now) n
	LEFT JOIN goose_db_version g ON g.version_id = n AND g.is_applied GROUP BY n) r
WHERE records <> CASE WHEN n BETWEEN 54 AND 69 THEN 0 ELSE 1 END;
EOF
) || wrong="cannot read"
[ -z "$wrong" ] || bad "not every migration is recorded exactly once: $wrong"
digests "$dir/after"
compare "$dir/after" "after the migrations"

# --- What the migrations fill in ---------------------------------------------

# none WHAT QUERY: the query counts wrong rows.
none() {
	local n
	n=$(sql "$copy" <<<"$2") || n="cannot read"
	if [ "$n" = 0 ]; then ok "$1"; else bad "$1: wrong in ${n:-no answer} rows"; fi
}
brings() { ((from < $1 && to >= $1)); }
! brings 7 || {
	none "every sandbox with a disk knows its node" "
		SELECT count(*) FROM sandboxes WHERE disk_node_id IS DISTINCT FROM
			CASE WHEN deleted_at IS NULL AND state NOT IN ('error', 'cancelled') THEN node_id END"
	none "every sandbox has a snapshot chain of its own" "SELECT count(*) - count(DISTINCT chain_id) FROM sandboxes"
	none "the garbage collector's row is there and idle" "SELECT abs(1 - count(*)) FROM gc_state WHERE NOT sweeping"
}
! brings 12 || none "node loss counts from the last contact" "
	SELECT count(*) FROM nodes WHERE last_seen_at > 'epoch'::timestamptz AND last_up_at <> last_seen_at"
! brings 19 || none "no old event is sent to a webhook" "SELECT count(*) FROM sandbox_events WHERE webhook_fanout_at IS NULL"
! brings 23 || none "no sandbox is marked as a failed VM's" "
	SELECT count(*) FROM sandboxes WHERE kept_disk_unsaved OR good_generation_id IS NOT NULL"
! brings 72 || none "every sandbox and saved snapshot has its owner as creator" "
	SELECT (SELECT count(*) FROM sandboxes WHERE created_by IS DISTINCT FROM owner_id)
		+ (SELECT count(*) FROM saved_snapshots WHERE created_by IS DISTINCT FROM owner_id)"
! brings 76 || none "no old desktop or browser link names a person" "
	SELECT count(*) FROM view_open_tickets WHERE issued_to IS NOT NULL"
! brings 77 || none "machine time is measured for the sandboxes that are up, and no other" "
	SELECT count(*) FROM (SELECT id, owner_id, machine_type FROM sandboxes
			WHERE deleted_at IS NULL AND state IN ('ready', 'idle', 'running')) s
		FULL JOIN sandbox_usage_periods p ON p.sandbox_id = s.id
	WHERE s.id IS NULL OR p.id IS NULL OR p.ended_at IS NOT NULL
		OR p.owner_id <> s.owner_id OR p.created_by <> s.owner_id OR p.machine_type <> s.machine_type"

# --- Again, on the migrated copy ---------------------------------------------

serve "second start"
[ "$(migration "$copy")" = "$now" ] || bad "the second start changed the migration number"
digests "$dir/again"
compare "$dir/again" "after the second start"

if [ "$(migration "$live")" = "$live_before" ]; then
	ok "the live database $live is still at migration $live_before"
else
	bad "the live database $live is no longer at migration $live_before"
fi
say "took $SECONDS s in all"
[ "$failures" = 0 ] || exit 1
