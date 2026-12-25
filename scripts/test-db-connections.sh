#!/bin/sh
# Raises max_connections of the test database's PostgreSQL to 500 when it is
# lower, and restarts PostgreSQL. The test suite needs it: see docs/server.md,
# "Testing".
#
#   sh scripts/test-db-connections.sh --test-machine
#
# THROWAWAY TEST MACHINES ONLY: it changes a server setting and restarts
# PostgreSQL, which cuts every connection. It refuses to run without
# --test-machine.
#
# It reads BBRAFT_TEST_DATABASE_URL (unset: nothing to do, exit 0). The role of
# the URL must be a superuser, the server must be this machine's (the systemd
# service "postgresql"), and sudo must not ask for a password. The URL is an
# argument of psql, so it is visible to this machine's other users while psql
# runs. Neither the URL nor anything psql says is printed.
set -eu

wanted=500
tries=60

say() {
	echo "test-db-connections: $*"
}

fail() {
	echo "test-db-connections: $*" >&2
	exit 1
}

if [ $# -ne 1 ] || [ "$1" != --test-machine ]; then
	echo 'test-db-connections: refused: this restarts PostgreSQL; run it with --test-machine on a throwaway test machine' >&2
	exit 2
fi
if [ -z "${BBRAFT_TEST_DATABASE_URL:-}" ]; then
	say 'BBRAFT_TEST_DATABASE_URL is not set, nothing to do'
	exit 0
fi

# sql STATEMENT: run it and print its result. psql's messages can name the
# server and the role, so none is shown.
sql() {
	PGCONNECT_TIMEOUT=5 psql -X -w -q -t -A -v ON_ERROR_STOP=1 \
		-d "$BBRAFT_TEST_DATABASE_URL" -c "$1" 2>/dev/null </dev/null
}

limit() {
	sql "SELECT current_setting('max_connections')"
}

before=$(limit) || fail 'cannot read max_connections from the test database'
case $before in
'' | *[!0-9]*) fail 'cannot read max_connections from the test database' ;;
esac
if [ "$before" -ge "$wanted" ]; then
	say "max_connections is $before, kept"
	exit 0
fi

sql "ALTER SYSTEM SET max_connections = $wanted" >/dev/null ||
	fail 'cannot set max_connections (the role must be a superuser)'
sudo -n systemctl restart postgresql >/dev/null 2>&1 ||
	fail 'cannot restart PostgreSQL (sudo -n systemctl restart postgresql)'

tried=0
while :; do
	now=$(limit) || now=
	if [ "$now" = "$wanted" ]; then
		break
	fi
	tried=$((tried + 1))
	[ "$tried" -lt "$tries" ] ||
		fail "PostgreSQL did not come back with max_connections $wanted after $tries tries"
	sleep 1
done
say "max_connections raised from $before to $wanted"
