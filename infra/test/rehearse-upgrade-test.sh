#!/usr/bin/env bash
# Tests infra/rehearse-upgrade.sh against a database a real 0.1.0 server
# created, filled with rows of every kind. For a throwaway machine: it runs as
# root and starts a PostgreSQL cluster of its own in a temporary directory.
#
#   sudo infra/test/rehearse-upgrade-test.sh
#
# Needs Go, git and PostgreSQL's server programs. The 0.1.0 server is built
# from the tag v0.1.0, or BBRAFT_TEST_OLD_SERVER names a built one.
# shellcheck disable=SC2016 # text for the patched script and the wrappers
set -uo pipefail

repo=$(cd "$(dirname "$0")/../.." && pwd)
script=$repo/infra/rehearse-upgrade.sh
[ "$(id -u)" = 0 ] || { echo "run it as root on a throwaway machine" >&2; exit 2; }

work=$(mktemp -d /var/tmp/rehearse-test.XXXXXXXX)
chmod 755 "$work"
mkdir "$work/out" "$work/run" "$work/mutant" "$work/pg"
pgport=15439 old_port=17710 listen=18453
old_pid="" pgbin=""
failed=0 passed=0
pass() { passed=$((passed + 1)); echo "ok    $*"; }
fail() { failed=$((failed + 1)); echo "FAIL  $*"; }
die() { echo "FAIL  $*"; exit 1; }

as_postgres() { (cd / && setpriv --reuid=postgres --regid=postgres --init-groups env -i PATH="$pgbin:$PATH" LC_ALL=C PGHOST="$work/pg" PGPORT=$pgport "$@"); }
q() { as_postgres psql -XAtq -v ON_ERROR_STOP=1 -d "$1" -c "$2"; }

cleanup() {
	trap - EXIT
	[ -z "$old_pid" ] || kill "$old_pid" 2>/dev/null
	[ ! -d "$work/pg/data" ] || as_postgres pg_ctl -D "$work/pg/data" -m immediate stop >/dev/null 2>&1
	rm -rf "$work"
}
trap cleanup EXIT
trap 'exit 1' INT TERM HUP

# --- Programs ----------------------------------------------------------------

pgbin=$(find /usr/lib/postgresql /usr/local/pgsql /usr/pgsql* -name initdb -type f 2>/dev/null | sort -V | tail -n 1)
pgbin=$(dirname "${pgbin:-$(command -v initdb)}")
[ -x "$pgbin/initdb" ] || die "no PostgreSQL server programs"
(cd "$repo" && go build -trimpath -buildvcs=false -o "$work/new-server" ./cmd/bbraft-server) || die "build the new server"
if [ -n "${BBRAFT_TEST_OLD_SERVER:-}" ]; then
	install -m 755 "$BBRAFT_TEST_OLD_SERVER" "$work/old-server" || die "no 0.1.0 server"
else
	mkdir "$work/old"
	git -C "$repo" -c safe.directory="$repo" archive v0.1.0 | tar -x -C "$work/old" || die "no tag v0.1.0; set BBRAFT_TEST_OLD_SERVER"
	(cd "$work/old" && go build -trimpath -buildvcs=false -o "$work/old-server" ./cmd/bbraft-server) || die "build the 0.1.0 server"
fi
newest=$(find "$repo/internal/db/migrations" -name '[0-9]*.sql' -printf '%f\n' | sort | tail -n 1)
newest=$((10#${newest%%_*}))

# --- A live database of 0.1.0 ------------------------------------------------

chown postgres "$work/pg"
as_postgres initdb -D "$work/pg/data" -U postgres -E UTF8 --auth-local=peer --auth-host=scram-sha-256 >"$work/initdb.log" 2>&1 || die "initdb: $(tail -n 2 "$work/initdb.log")"
# Everything is logged, so that a secret in a statement would show.
as_postgres pg_ctl -D "$work/pg/data" -w -l "$work/pg/log" \
	-o "-p $pgport -k $work/pg -c listen_addresses=127.0.0.1 -c log_statement=all" start >/dev/null || die "start PostgreSQL"
q postgres "CREATE ROLE bbraft LOGIN PASSWORD 'live-password-7f3a'" || die "role bbraft"
q postgres "CREATE DATABASE bbraft OWNER bbraft" || die "database bbraft"

umask 077
# 32 printable bytes, so that the test can search for them.
printf 'planted-master-key-0123456789abc' >"$work/master-key"
printf 'another-master-key-0123456789abc' >"$work/wrong-key"
echo 'planted-gateway-token-0123456789abcdef' >"$work/gateway-token"
echo "postgres://bbraft:live-password-7f3a@127.0.0.1:$pgport/bbraft?sslmode=disable" >"$work/live-url"
echo '{"keys":[{"id":"main","owner":"acct_main","key":"bmb_planted0123456789abcdef"}]}' >"$work/keys.json"
# The api role alone: it creates the schema and the install key, and stays up
# as the live server without acting on the rows below.
"$work/old-server" -roles api -server.listen "127.0.0.1:$old_port" -auth.keys-file "$work/keys.json" \
	-node.gateway-token-file "$work/gateway-token" -database.url-file "$work/live-url" \
	-secrets.master-key-file "$work/master-key" >"$work/old.log" 2>&1 &
old_pid=$!
for _ in $(seq 100); do
	(exec 3<>"/dev/tcp/127.0.0.1/$old_port") 2>/dev/null && break
	sleep 0.2
done
kill -0 "$old_pid" 2>/dev/null || die "the 0.1.0 server: $(tail -n 1 "$work/old.log")"
[ "$(q bbraft "SELECT max(version_id) FROM goose_db_version")" = 6 ] || die "the 0.1.0 server did not leave the database at migration 6"
[ "$(q bbraft "SELECT count(*) FROM install_keys")" = 1 ] || die "the 0.1.0 server made no install key"

cat >"$work/fill.sql" <<'EOF'
BEGIN;
SET ROLE bbraft;
INSERT INTO accounts (id, name) SELECT gen_random_uuid(), 'fill-' || i FROM generate_series(1, 3) i;
INSERT INTO api_keys (id, account_id, name, prefix, key_sha256, revoked_at)
SELECT gen_random_uuid(), a.id, 'key ' || i, 'bmb_', sha256((a.name || i)::bytea), CASE WHEN i = 2 THEN now() END
FROM accounts a, generate_series(1, 2) i WHERE a.name LIKE 'fill-%';
INSERT INTO nodes (id, cpu_model, total_vcpus, total_memory_mib, total_disk_gib, last_seen_at)
VALUES ('node-a', 'cpu', 16, 65536, 1000, now() - interval '3 minutes'), ('node-b', '', 0, 0, 0, 'epoch');
-- Every state, live and deleted, with and without a node.
INSERT INTO sandboxes (id, owner_id, state, name, labels, env_sealed, node_id, reserved_disk_gib,
	expires_at, ttl_seconds, subdomain, stopped_at, lifecycle_generation, ssh_endpoint, ssh_host_key, deleted_at)
SELECT format('bx_fill_%s_%s%s', s, d, n), (SELECT id FROM accounts WHERE name = 'fill-' || 1 + d), s,
	E'na"me\\ with, (odd)\nthings é ' || s, jsonb_build_object('k', s, 'ü', '"'),
	CASE WHEN n = 1 THEN sha256(s::bytea) END, CASE WHEN n = 1 THEN 'node-a' END, 51,
	CASE WHEN n = 1 THEN now() + interval '1 hour' END, CASE WHEN n = 1 THEN 3600 END,
	CASE WHEN n = 1 AND d = 0 THEN 'fill-' || s || '-x' END, CASE WHEN s = 'archived' THEN now() - interval '9 days' END,
	n * 3, CASE WHEN s = 'ready' THEN '203.0.113.7:22001' END, CASE WHEN s = 'ready' THEN 'ssh-ed25519 AAAA' END,
	CASE WHEN d = 1 THEN now() END
FROM unnest(ARRAY['init', 'provisioning', 'provisioned', 'cloning', 'ready', 'idle', 'running', 'archiving',
	'archived', 'error', 'cancelled']) s, generate_series(0, 1) d, generate_series(0, 1) n;
INSERT INTO stop_operations (id, owner_id, sandbox_id, status, ended_at)
SELECT 'stop_' || substr(md5(id), 1, 16), owner_id, id, CASE state WHEN 'archived' THEN 'completed' ELSE 'pending' END,
	CASE state WHEN 'archived' THEN now() END
FROM sandboxes WHERE state IN ('archived', 'archiving');
UPDATE sandboxes s SET stop_operation_id = o.id FROM stop_operations o WHERE o.sandbox_id = s.id;
INSERT INTO sandbox_events (sandbox_id, owner_id, type, data)
SELECT s.id, s.owner_id, 'sandbox.ready', jsonb_build_object('i', i) FROM sandboxes s, generate_series(1, 200) i;
INSERT INTO saved_snapshots (id, owner_id, name, sandbox_id, status, artifact_id, node_id, disk_gib, is_current, deleted_at)
SELECT gen_random_uuid(), owner_id, 'save ' || id, id, 'ready', 'snap-' || md5(id), 'node-a', 51,
	deleted_at IS NULL, deleted_at
FROM sandboxes WHERE node_id IS NOT NULL;
UPDATE sandboxes s SET snapshot_id = v.id, from_snapshot_id = v.artifact_id
FROM saved_snapshots v WHERE v.sandbox_id = s.id AND s.state = 'ready';
INSERT INTO jobs (id, kind, owner_id, sandbox_id, payload, state, lease_token, leased_until)
SELECT gen_random_uuid(), 'sandbox.stop', b.owner_id, b.id, '{"generation": 3}', j,
	CASE j WHEN 'running' THEN gen_random_uuid() END, CASE j WHEN 'running' THEN now() END
FROM sandboxes b, unnest(ARRAY['queued', 'running', 'done', 'failed', 'cancelled']) j WHERE b.state = 'archiving';
INSERT INTO idempotency_keys (owner_id, key, request_sha256, sandbox_id, response, expires_at)
SELECT owner_id, 'key-' || id, sha256(id::bytea), id, '{"ok": true}', now() + interval '1 day' FROM sandboxes;
INSERT INTO deletion_operations (id, owner_id, kind, target_id, reason, status, stage)
SELECT 'bdop_' || md5(id), owner_id, 'sandbox', id, 'explicit', 'completed', 'completed'
FROM sandboxes WHERE deleted_at IS NOT NULL;
INSERT INTO command_process_counters SELECT id, 4294967295 FROM sandboxes WHERE state = 'ready';
INSERT INTO command_records (id, owner_id, sandbox_id, process_id, mode, command, status, finished_at, exit_code)
SELECT 'cmd_' || translate(substr(md5(id), 1, 12), '01', 'gh'), owner_id, id, 4294967295, 'detached', E'echo "\t|"',
	'exited', now(), 0
FROM sandboxes WHERE state = 'ready';
COMMIT;
EOF
as_postgres psql -XAtq -v ON_ERROR_STOP=1 -d bbraft <"$work/fill.sql" || die "fill the live database"
empty=$(q bbraft "SELECT string_agg(relname, ' ') FROM pg_class WHERE relkind = 'r' AND relnamespace = 'public'::regnamespace
	AND (xpath('/row/n/text()', query_to_xml('SELECT count(*) AS n FROM public.' || quote_ident(relname), false, true, '')))[1]::text = '0'")
[ -z "$empty" ] || die "the test data has no rows in: $empty"

# Newer pg_dump versions write a random \restrict token.
live_digest() { as_postgres pg_dump -d bbraft | grep -vE '^\\(un)?restrict ' | sha256sum; }
live_before=$(live_digest)

# --- Running the rehearsal ---------------------------------------------------

# What the operator's shell may hold. None of it may reach the rehearsal.
noise=(env BBRAFT_ROLES=all "BBRAFT_DATABASE_URL=$(cat "$work/live-url")" BBRAFT_S3_BUCKET=live PGDATABASE=bbraft PGUSER=bbraft PGOPTIONS="-c search_path=nowhere")
common=(--master-key "$work/master-key" --pg-socket "$work/pg" --pg-port "$pgport" --listen-port "$listen" --work-dir "$work/run")

leftovers() {
	local n
	n=$(q postgres "SELECT (SELECT count(*) FROM pg_database WHERE datname = 'bbraft_rehearsal') + (SELECT count(*) FROM pg_roles WHERE rolname = 'bbraft_rehearsal')")
	[ "$n" = 0 ] || echo "database or role"
	[ -z "$(ls -A "$work/run")" ] || echo "work directory"
	! pgrep -f -- "-edge.listen 127.0.0.1:$listen" >/dev/null || echo "server process"
}

# expect NAME CODE REGEX...: run it with $args, check the exit code and that
# every REGEX matches a line; then nothing is left and the live data is as before.
rehearsal=$script server=$work/new-server args=()
expect() {
	local name=$1 want=$2 code=0 out re problems=()
	shift 2
	out=$work/out/$name
	"${noise[@]}" bash "$rehearsal" --server-binary "$server" "${common[@]}" "${args[@]}" >"$out" 2>&1 || code=$?
	[ "$code" = "$want" ] || problems+=("exit code $code, want $want")
	for re in "$@"; do
		grep -qE -- "$re" "$out" || problems+=("no line matches: $re")
	done
	finish_case "$name" "$out" "${problems[@]}"
}
finish_case() {
	local name=$1 out=$2 left
	shift 2
	local problems=("$@")
	left=$(leftovers | tr '\n' ' ')
	[ -z "$left" ] || problems+=("left behind: $left")
	[ "$(live_digest)" = "$live_before" ] || problems+=("the live database changed")
	if grep -qF -e planted- -e live-password -e 'postgres://' -e bx_fill "$out"; then problems+=("the output holds a secret or a row"); fi
	if ((${#problems[@]} == 0)); then pass "$name"; return; fi
	fail "$name"
	printf '        %s\n' "${problems[@]}"
	sed 's/^/      | /' "$out"
}
range=(--from 6 --to "$newest")

# patched FROM TO NAME: a copy of the script with one text replaced.
patched() {
	rehearsal=$work/$3.sh
	FROM=$1 TO=$2 perl -0pe 's/\Q$ENV{FROM}\E/$ENV{TO}/' "$script" >"$rehearsal"
	! cmp -s "$script" "$rehearsal" || die "patch $3 changed nothing"
}

echo "##### it passes"
args=("${range[@]}")
expect pass 0 '^PASS: ' 'is at migration '"$newest" 'written since then is not in it' 'ready: 2, 2' \
	'after the migrations: all old columns unchanged, 14 tables' 'after the second start: all old' 'cleaned up'
[ "$(grep -c '^FAIL' "$work/out/pass")" = 0 ] || fail "pass: it passed with a failed check"
cat "$work/out/pass"

as_postgres pg_dump -Fc bbraft >"$work/final.dump"
chmod 400 "$work/final.dump"
dump_state() { stat -c '%i %s %Y %a %u' "$work/final.dump"; sha256sum <"$work/final.dump"; }
dump_before=$(dump_state)
args=("${range[@]}" --dump "$work/final.dump" --time-limit 600)
expect given-dump 0 '^PASS: ' 'opened read-only' 'the dump began is not in it'

echo "##### it refuses"
args=(--from 7 --to "$newest"); expect wrong-from 2 'at migration 6, not at 7'
args=(--from 7 --to "$newest" --dump "$work/final.dump"); expect wrong-from-dump 1 'the dump is at migration 6, not at 7'
args=(--from 6 --to 6); expect same-number 2 '^REFUSED'
args=("${range[@]}" --live-database nothere); expect no-live 2 'there is no database nothere'
args=("${range[@]}" --live-database bbraft_rehearsal); expect live-is-copy 2 "rehearsal's own name"
args=("${range[@]}" --listen-port "$old_port"); expect port-taken 2 "port $old_port is in use"
args=("${range[@]}" --dump "$work/none.dump"); expect no-dump 2 'no dump at'
args=("${range[@]}" --time-limit 0); expect no-limit 2 'time-limit'
server=/bin/true; args=("${range[@]}"); expect not-a-server 2 'is not a bbraft-server'
server=$work/new-server

q bbraft "GRANT CREATE ON SCHEMA public TO PUBLIC"
live_kept=$live_before live_before=$(live_digest)
expect public-create 2 'CREATE in schema public' 'a new role can change the live database'
q bbraft "REVOKE CREATE ON SCHEMA public FROM PUBLIC"
live_before=$(live_digest)
q bbraft "GRANT UPDATE ON sandboxes TO PUBLIC"
granted=$(live_digest)
live_before=$granted
expect public-write 2 'write to table sandboxes'
q bbraft "REVOKE UPDATE ON sandboxes FROM PUBLIC"
live_before=$(live_digest)
[ "$(q bbraft "SELECT count(*) FROM sandboxes")" = 44 ] || fail "the test's own rows are gone"
[ "$live_before" = "$live_kept" ] || echo "      (the revoked rights leave a trace in the dump; the rows are compared from here on)"

# What another run left, or something of that name, is not the script's.
q postgres "CREATE DATABASE bbraft_rehearsal"
"${noise[@]}" bash "$script" --server-binary "$server" "${common[@]}" "${range[@]}" >"$work/out/leftover" 2>&1
code=$?
if [ "$code" = 2 ] && grep -q 'exists already' "$work/out/leftover" && [ "$(q postgres "SELECT count(*) FROM pg_database WHERE datname = 'bbraft_rehearsal'")" = 1 ]; then
	pass "leftover: refused, and not dropped"
else
	fail "leftover: exit code $code"; cat "$work/out/leftover"
fi
q postgres "DROP DATABASE IF EXISTS bbraft_rehearsal"

echo "##### it cannot reach the live database"
# The URL names the live database: the check of the name stops it.
url_from='"$copy" "$password" "$port" "$copy" >"$dir/database-url"'
url_to='"$copy" "$password" "$port" "$live" >"$dir/database-url"'
patched "$url_from" "$url_to" live-url
expect live-url 2 'does not name the database bbraft_rehearsal'
# Without that check, PostgreSQL stops it: the role has no rights there.
perl -0pi -e 's/refuse "the URL does not name[^\n]*/true/' "$rehearsal"
grep -q 'the URL does not name' "$rehearsal" && die "patch live-url-unchecked changed nothing"
expect live-url-unchecked 1 'ended instead of listening' 'SQLSTATE 42501'
rehearsal=$script

echo "##### a failure shows"
args=("${range[@]}" --master-key "$work/wrong-key"); expect wrong-key 1 'master_key_mismatch' '^FAIL: '
args=(--from 6 --to $((newest - 1))); expect wrong-to 1 "is at migration $newest, not at $((newest - 1))"
head -c $(($(stat -c %s "$work/final.dump") * 2 / 3)) "$work/final.dump" >"$work/cut.dump"
args=("${range[@]}" --dump "$work/cut.dump"); expect cut-dump 1 'FAIL  restore into'
echo "not a dump" >"$work/text.dump"
args=("${range[@]}" --dump "$work/text.dump"); expect text-dump 1 'FAIL  restore into'

# A server with one faulty migration each.
tar -C "$repo" --exclude=.git --exclude=node_modules --exclude=./bin --exclude=.cache --exclude=.tty59 -cf - . | tar -x -C "$work/mutant"
args=("${range[@]}")
mutant() { # mutant NAME MIGRATION SQL CODE REGEX...
	local name=$1 file original
	file=$(find "$work/mutant/internal/db/migrations" -name "$2_*.sql")
	original=$(basename "$file")
	SQL=$3 perl -pi -e 'print "$ENV{SQL}\n" if /^-- \+goose Down/' "$file"
	(cd "$work/mutant" && go build -trimpath -buildvcs=false -o "$work/$name-server" ./cmd/bbraft-server) || die "build $name"
	cp "$repo/internal/db/migrations/$original" "$file"
	server=$work/$name-server
	shift 3
	expect "$name" "$@"
	server=$work/new-server
	[ "$name" = hang ] || rm -f "$work/$name-server"
}
mutant old-column 00012 "UPDATE sandboxes SET name = name || '!' WHERE id = 'bx_fill_ready_01';" 1 'sandboxes has as many rows, but an old column changed'
mutant null-to-empty 00012 "UPDATE saved_snapshots SET cleanup_error = ' ' WHERE name = 'save bx_fill_ready_01';" 1 'saved_snapshots has as many rows, but an old'
mutant row-deleted 00009 "DELETE FROM sandbox_events WHERE id = 1;" 1 'sandbox_events had 8800 rows, now 8799'
mutant row-added 00010 "INSERT INTO accounts (id, name) VALUES (gen_random_uuid(), 'x');" 1 'accounts had . rows, now'
mutant column-dropped 00020 "ALTER TABLE sandboxes DROP COLUMN labels;" 1 'sandboxes cannot be read with its old columns'
mutant half-way 00019 "SELECT 1/0;" 1 'migration 19 failed \(SQLSTATE 22012\)' 'The copy is at migration 18'
mutant disk-node 00023 "UPDATE sandboxes SET disk_node_id = node_id;" 1 'FAIL  every sandbox with a disk'
mutant chain 00023 "UPDATE sandboxes SET chain_id = '00000000-0000-0000-0000-000000000001' WHERE state = 'idle';" 1 'FAIL  every sandbox has a snapshot chain'
mutant collector 00023 "DELETE FROM gc_state;" 1 "FAIL  the garbage collector's row"
mutant last-contact 00023 "UPDATE nodes SET last_up_at = now();" 1 'FAIL  node loss counts'
mutant old-events 00023 "UPDATE sandbox_events SET webhook_fanout_at = NULL WHERE id = 2;" 1 'FAIL  no old event'
mutant kept-disk 00023 "UPDATE sandboxes SET kept_disk_unsaved = true WHERE state = 'error';" 1 'FAIL  no sandbox is marked'

# Servers that behave badly around correct migrations.
wrapper() { # wrapper NAME BODY: $n counts the starts
	server=$work/$1-server
	rm -f "$work/starts"
	{
		echo '#!/bin/bash'
		echo "[ \"\$1\" != -version ] || exec $work/new-server -version"
		echo "echo x >>$work/starts; n=\$(wc -l <$work/starts)"
		echo "copy() { setpriv --reuid=postgres --regid=postgres --init-groups psql -X -h $work/pg -p $pgport -d \"\$1\" -c \"\$2\"; }"
		echo "$2"
		echo "exec $work/new-server \"\$@\""
	} >"$server"
	chmod 755 "$server"
}
wrapper second-start '[ $n != 2 ] || copy bbraft_rehearsal "UPDATE nodes SET qemu_version = 1"'
expect second-start 1 'ok    after the migrations: all old' 'after the second start: nodes has as many rows, but'
wrapper exit-code 'trap "kill \$pid; wait \$pid; exit 7" TERM; '"$work"'/new-server "$@" & pid=$!; wait $pid; exit 8'
expect exit-code 1 'did not stop cleanly \(exit code 7\)'
wrapper ignores-term 'trap "" TERM; '"$work"'/new-server "$@" & while :; do sleep 1; done'
expect ignores-term 1 'did not stop cleanly \(exit code 137\)'
wrapper touches-live 'copy bbraft "INSERT INTO goose_db_version (version_id, is_applied) VALUES (7, true)"'
"${noise[@]}" bash "$script" --server-binary "$server" "${common[@]}" "${range[@]}" >"$work/out/touches-live" 2>&1
code=$?
q bbraft "DELETE FROM goose_db_version WHERE version_id = 7"
if [ "$code" = 1 ] && grep -q 'is no longer at migration 6' "$work/out/touches-live"; then pass touches-live; else fail "touches-live: exit code $code"; cat "$work/out/touches-live"; fi
live_before=$(live_digest)
server=$work/new-server

echo "##### it stops"
begin=$SECONDS
args=("${range[@]}" --dump "$work/final.dump" --time-limit 15)
mutant hang 00018 "SELECT pg_sleep(600);" 3 '^STOP: the time limit of 15 s is over'
took=$((SECONDS - begin))
[ "$took" -lt 90 ] || fail "hang: the time limit took $took s"

# During a migration that hangs: look for secrets, then interrupt.
for signal in INT TERM HUP; do
	out=$work/out/signal-$signal problems=()
	# A background job ignores SIGINT; a terminal's does not.
	env --default-signal=INT,TERM,HUP "${noise[@]}" bash "$script" --server-binary "$work/hang-server" "${common[@]}" "${range[@]}" >"$out" 2>&1 &
	pid=$!
	for _ in $(seq 300); do
		[ "$(q postgres "SELECT count(*) FROM pg_stat_activity WHERE datname = 'bbraft_rehearsal' AND query LIKE '%pg_sleep(600)%'")" = 0 ] || break
		sleep 0.1
	done
	url=$(cat "$work"/run/bbraft-rehearsal.*/database-url) || problems+=("it was not running")
	password=${url#*rehearsal:} password=${password%%@*}
	[ "${#password}" = 48 ] || problems+=("no password of 48 characters")
	[ "$(stat -c %a "$work"/run/bbraft-rehearsal.*)" = 700 ] || problems+=("the work directory is open to others")
	[ -z "$(find "$work/run" -type f -perm /077)" ] || problems+=("a file is open to others")
	# The patterns come from a file, or grep would find its own arguments, and
	# it counts: one that ends at the first match kills ps and hides the hit.
	printf '%s\n' "$password" planted- live-password >"$work/secrets"
	ps -eo args= >"$work/processes"
	[ "$(grep -cF -f "$work/secrets" "$work/processes")" = 0 ] || problems+=("a secret is in a process's arguments")
	grep -qF "$work/hang-server" "$work/processes" || problems+=("the process list lacks the rehearsed server")
	! grep -qF "$password" "$work/pg/log" || problems+=("the password is in PostgreSQL's log")
	kill -s "$signal" "$pid"
	code=0
	wait "$pid" || code=$?
	[ "$code" = 3 ] || problems+=("exit code $code, want 3")
	grep -q '^STOP: interrupted' "$out" || problems+=("it does not say STOP")
	! grep -qF "$password" "$out" || problems+=("the password is in the output")
	finish_case "signal-$signal" "$out" "${problems[@]}"
done

echo "##### the script and the guide run one command"
flags() { grep -oE '(^|[[:space:]])-[a-z][a-z0-9.-]*' | tr -d '[:blank:]' | tr '\n' ' '; }
in_script=$(sed -n '/^server_args=(/,/^)/p' "$script" | flags)
in_guide=$(awk '/^bbraft-server -roles edge/ { on = 1 } on { print } on && !/\\$/ { exit }' "$repo/docs/deploy.md" | flags)
if [ -n "$in_script" ] && [ "$in_script" = "$in_guide" ]; then pass "documented flags"; else fail "docs/deploy.md has '$in_guide', the script '$in_script'"; fi
if [ "$(dump_state)" = "$dump_before" ]; then pass "the given dump is untouched"; else fail "the given dump changed"; fi

kill -0 "$old_pid" 2>/dev/null || fail "the 0.1.0 server did not survive the rehearsals"
echo "passed $passed, failed $failed"
[ "$failed" = 0 ]
