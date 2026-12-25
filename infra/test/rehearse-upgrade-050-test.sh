#!/usr/bin/env bash
# Tests the upgrade from 0.5 to this tree: infra/rehearse-upgrade.sh on a
# database a real 0.5 server created, then the upgrade itself, read with the old
# API key. rehearse-upgrade-test.sh covers the script's refusals and its
# clean-up. For a throwaway machine: it runs as root and starts a PostgreSQL
# cluster of its own in a temporary directory.
#
#   sudo infra/test/rehearse-upgrade-050-test.sh
#
# Needs Go, git, curl and PostgreSQL's server programs. The 0.5 server is built
# from the tag v0.5.1, or BBRAFT_TEST_OLD_SERVER names a built one.
set -uo pipefail

repo=$(cd "$(dirname "$0")/../.." && pwd)
script=$repo/infra/rehearse-upgrade.sh
[ "$(id -u)" = 0 ] || { echo "run it as root on a throwaway machine" >&2; exit 2; }

work=$(mktemp -d /var/tmp/rehearse-050.XXXXXXXX)
chmod 755 "$work"
mkdir "$work/run" "$work/mutant" "$work/pg"
pgport=15440 port=17711 listen=18454
server_pid="" pgbin="" failed=0 passed=0
pass() { passed=$((passed + 1)); echo "ok    $*"; }
fail() { failed=$((failed + 1)); echo "FAIL  $*"; }
die() { echo "FAIL  $*"; exit 1; }

as_postgres() { (cd / && setpriv --reuid=postgres --regid=postgres --init-groups env -i PATH="$pgbin:$PATH" LC_ALL=C PGHOST="$work/pg" PGPORT=$pgport "$@"); }
q() { as_postgres psql -XAtq -v ON_ERROR_STOP=1 -d bbraft -c "$1"; }

cleanup() {
	trap - EXIT
	[ -z "$server_pid" ] || kill "$server_pid" 2>/dev/null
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
	install -m 755 "$BBRAFT_TEST_OLD_SERVER" "$work/old-server" || die "no 0.5 server"
else
	mkdir "$work/old"
	git -C "$repo" -c safe.directory="$repo" archive v0.5.1 | tar -x -C "$work/old" || die "no tag v0.5.1; set BBRAFT_TEST_OLD_SERVER"
	(cd "$work/old" && go build -trimpath -buildvcs=false -o "$work/old-server" ./cmd/bbraft-server) || die "build the 0.5 server"
fi
newest_file=$(find "$repo/internal/db/migrations" -name '[0-9]*.sql' -printf '%f\n' | sort | tail -n 1)
newest=$((10#${newest_file%%_*}))

# --- A live database of 0.5 --------------------------------------------------

chown postgres "$work/pg"
as_postgres initdb -D "$work/pg/data" -U postgres -E UTF8 --auth-local=peer --auth-host=scram-sha-256 >"$work/initdb.log" 2>&1 || die "initdb: $(tail -n 2 "$work/initdb.log")"
as_postgres pg_ctl -D "$work/pg/data" -w -l "$work/pg/log" -o "-p $pgport -k $work/pg -c listen_addresses=127.0.0.1" start >/dev/null || die "start PostgreSQL"
as_postgres psql -XAtq -v ON_ERROR_STOP=1 -d postgres -c "CREATE ROLE bbraft LOGIN PASSWORD 'live-password-7f3a'" -c "CREATE DATABASE bbraft OWNER bbraft" || die "create the database"

umask 077
key=bmb_planted0123456789abcdef
printf 'planted-master-key-0123456789abc' >"$work/master-key"
echo 'planted-gateway-token-0123456789abcdef' >"$work/gateway-token"
echo "postgres://bbraft:live-password-7f3a@127.0.0.1:$pgport/bbraft?sslmode=disable" >"$work/live-url"
echo "{\"keys\":[{\"id\":\"main\",\"owner\":\"acct_main\",\"key\":\"$key\"}]}" >"$work/keys.json"
printf 'header = "Authorization: Bearer %s"\n' "$key" >"$work/curl"

# start PROGRAM: the api role alone, which acts on no sandbox.
start() {
	"$1" -roles api -server.listen "127.0.0.1:$port" -auth.keys-file "$work/keys.json" \
		-node.gateway-token-file "$work/gateway-token" -database.url-file "$work/live-url" \
		-secrets.master-key-file "$work/master-key" >"$work/server.log" 2>&1 &
	server_pid=$!
	for _ in $(seq 150); do
		! (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null || return 0
		kill -0 "$server_pid" 2>/dev/null || break
		sleep 0.2
	done
	die "$1 does not listen: $(tail -n 1 "$work/server.log")"
}
stop() {
	kill "$server_pid"
	wait "$server_pid" || die "the server did not stop cleanly"
	server_pid=""
}
# The ids GET /api/v1/sandboxes lists for the old API key.
listed() {
	curl -sS --fail-with-body -m 30 -K "$work/curl" "http://127.0.0.1:$port/api/v1/sandboxes?limit=100" >"$work/list.json" || return 1
	grep -oE '"bx_fill_[a-z0-9_]+"' "$work/list.json" | sort -u
}

start "$work/old-server"
[ "$(q "SELECT max(version_id) FROM goose_db_version")" = 70 ] || die "the 0.5 server did not leave the database at migration 70"
main=$(q "SELECT id FROM accounts")
[[ $main =~ ^[0-9a-f-]{36}$ ]] || die "the 0.5 server did not make exactly one account"

cat >"$work/fill.sql" <<'EOF'
BEGIN;
SET ROLE bbraft;
INSERT INTO accounts (id, name) SELECT gen_random_uuid(), 'fill-' || i FROM generate_series(1, 2) i;
INSERT INTO nodes (id, cpu_model, total_vcpus, total_memory_mib, total_disk_gib, last_seen_at)
VALUES ('node-a', 'cpu', 16, 65536, 1000, now() - interval '3 minutes');
-- Every state, live and deleted, of two owners.
INSERT INTO sandboxes (id, owner_id, state, name, node_id, reserved_disk_gib, subdomain, stopped_at,
	desktop_token_epoch, browser_token_epoch, deleted_at)
SELECT format('bx_fill_%s_%s%s', s, d, n), CASE n WHEN 0 THEN :'main'::uuid ELSE (SELECT id FROM accounts WHERE name = 'fill-1') END,
	s, 'fill ' || s, 'node-a', 51,
	CASE WHEN d = 0 THEN format('fill-%s-%s-x', s, n) END, CASE WHEN s = 'archived' THEN now() - interval '9 days' END,
	2, 2, CASE WHEN d = 1 THEN now() END
FROM unnest(ARRAY['init', 'provisioning', 'provisioned', 'cloning', 'ready', 'idle', 'running', 'archiving',
	'archived', 'error', 'cancelled']) s, generate_series(0, 1) d, generate_series(0, 1) n;
INSERT INTO saved_snapshots (id, owner_id, name, sandbox_id, status, artifact_id, node_id, disk_gib, is_current, deleted_at)
SELECT gen_random_uuid(), owner_id, 'save ' || id, id, 'ready', 'snap-' || md5(id), 'node-a', 51, deleted_at IS NULL, deleted_at
FROM sandboxes;
INSERT INTO sandbox_events (sandbox_id, owner_id, type, data)
SELECT s.id, s.owner_id, 'sandbox.ready', jsonb_build_object('i', i) FROM sandboxes s, generate_series(1, 20) i;
INSERT INTO command_process_counters SELECT id, 1 FROM sandboxes WHERE state = 'ready';
INSERT INTO command_records (id, owner_id, sandbox_id, process_id, mode, command, status, finished_at, exit_code)
SELECT 'cmd_' || translate(substr(md5(id), 1, 12), '01', 'gh'), owner_id, id, 1, 'detached', 'true', 'exited', now(), 0
FROM sandboxes WHERE state = 'ready';
-- Hosted ports, protected and public, and a link to each view.
INSERT INTO hosted_ports (owner_id, sandbox_id, port, public, token_sha256, token_epoch)
SELECT owner_id, id, p, p = 8080, CASE WHEN p = 3000 THEN sha256(id::bytea) END, 4
FROM sandboxes, unnest(ARRAY[3000, 8080]) p WHERE deleted_at IS NULL;
INSERT INTO view_open_tickets (ticket_sha256, owner_id, sandbox_id, kind, epoch)
SELECT sha256((id || k)::bytea), owner_id, id, k, 2 FROM sandboxes, unnest(ARRAY['desktop', 'browser']) k
WHERE deleted_at IS NULL;
INSERT INTO environments (id, owner_id, name, is_default) SELECT gen_random_uuid(), id, 'env', true FROM accounts
WHERE name LIKE 'fill-%';
INSERT INTO ai_usage (day, sandbox_id, owner_id, wallet_owner_id, profile_id, credential, model, requests, input_tokens)
SELECT current_date - i, id, owner_id, owner_id, gen_random_uuid(), 'anthropic-api-key', 'model', 7, 1000
FROM sandboxes, generate_series(0, 2) i WHERE state = 'running';
COMMIT;
EOF
as_postgres psql -XAtq -v ON_ERROR_STOP=1 -v "main=$main" -d bbraft <"$work/fill.sql" || die "fill the live database"
listed >"$work/listed-old" || die "the 0.5 server does not list the sandboxes: $(head -c 300 "$work/list.json")"
[ -s "$work/listed-old" ] || die "the 0.5 server lists none of the sandboxes"

# --- The rehearsal -----------------------------------------------------------

# expect NAME SERVER CODE REGEX...
expect() {
	local name=$1 server=$2 want=$3 code=0 re before=$failed
	shift 3
	bash "$script" --server-binary "$server" --from 70 --to "$newest" --master-key "$work/master-key" \
		--pg-socket "$work/pg" --pg-port "$pgport" --listen-port "$listen" --work-dir "$work/run" >"$work/out" 2>&1 || code=$?
	[ "$code" = "$want" ] || fail "$name: exit code $code, want $want"
	for re in "$@"; do grep -qE -- "$re" "$work/out" || fail "$name: no line matches: $re"; done
	[ "$(q "SELECT max(version_id) FROM goose_db_version")" = 70 ] || fail "$name: the live database is not at 70 any more"
	if [ "$failed" = "$before" ]; then pass "$name"; else sed 's/^/      | /' "$work/out"; fi
}
expect pass "$work/new-server" 0 '^PASS: ' 'after the migrations: all old columns unchanged' \
	'after the second start: all old columns unchanged' 'ok    every sandbox and saved snapshot has its owner' \
	'ok    no old desktop or browser link' 'ok    machine time is measured'
cat "$work/out"

# Each check fails on the fault it is for, put at the end of the newest migration.
tar -C "$repo" --exclude=.git --exclude=node_modules --exclude=./bin --exclude=.cache --exclude=.tty59 -cf - . | tar -x -C "$work/mutant"
mutant() { # mutant NAME SQL REGEX
	local file=$work/mutant/internal/db/migrations/$newest_file
	SQL=$2 perl -pi -e 'print "$ENV{SQL}\n" if /^-- \+goose Down/' "$file"
	! cmp -s "$file" "$repo/internal/db/migrations/$newest_file" || die "mutant $1 changed nothing"
	(cd "$work/mutant" && go build -trimpath -buildvcs=false -o "$work/bad-server" ./cmd/bbraft-server) || die "build $1"
	cp "$repo/internal/db/migrations/$newest_file" "$file"
	expect "$1" "$work/bad-server" 1 "$3"
}
mutant creator "UPDATE saved_snapshots SET created_by = (SELECT id FROM accounts WHERE name = 'fill-2') WHERE name = 'save bx_fill_idle_00';" \
	'FAIL  every sandbox and saved snapshot has its owner as creator: wrong in 1 rows'
mutant link "UPDATE view_open_tickets SET issued_to = owner_id WHERE sandbox_id = 'bx_fill_ready_00' AND kind = 'desktop';" \
	'FAIL  no old desktop or browser link names a person: wrong in 1 rows'
mutant usage-lost "DELETE FROM sandbox_usage_periods WHERE sandbox_id = 'bx_fill_ready_00';" \
	'FAIL  machine time is measured .*: wrong in 1 rows'
mutant usage-extra "INSERT INTO sandbox_usage_periods (sandbox_id, owner_id, created_by, machine_type, started_at) SELECT id, owner_id, owner_id, machine_type, now() FROM sandboxes WHERE id = 'bx_fill_archived_00';" \
	'FAIL  machine time is measured .*: wrong in 1 rows'
mutant record-lost "DELETE FROM goose_db_version WHERE version_id = 74;" \
	'FAIL  not every migration is recorded exactly once: 74 \(0 times\)$'
mutant record-twice "INSERT INTO goose_db_version (version_id, is_applied) VALUES (75, true);" \
	'FAIL  not every migration is recorded exactly once: 75 \(2 times\)$'
mutant url-token "UPDATE hosted_ports SET token_epoch = token_epoch + 1 WHERE NOT public;" \
	'hosted_ports has as many rows, but an old column changed'

# --- The upgrade -------------------------------------------------------------

stop
start "$work/new-server"
if [ "$(q "SELECT max(version_id) FROM goose_db_version")" = "$newest" ]; then pass "upgraded to migration $newest"; else fail "not at migration $newest"; fi
if listed >"$work/listed-new" && cmp -s "$work/listed-old" "$work/listed-new"; then
	pass "the old API key lists the same $(wc -l <"$work/listed-new") sandboxes"
else
	fail "the old API key does not list the same sandboxes"
	diff "$work/listed-old" "$work/listed-new" | head -20
fi
stop

echo "passed $passed, failed $failed"
[ "$failed" = 0 ]
