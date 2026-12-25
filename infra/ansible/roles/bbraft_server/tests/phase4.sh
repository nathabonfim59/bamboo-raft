# Phase 4 tests of the bbraft_server role: the memory limits, the command and
# logs flags, the setup timeout, telemetry and the connection check. Sourced by
# run.sh, which provides $here (this directory), $inventory and play
# (ansible-playbook -i $inventory), and check_no_leak.

echo '== phase 4 =='

p4_log=$(mktemp)
p4_psql_log=$(mktemp)
p4_bare=$(mktemp -d)
trap 'rm -rf "$p4_log" "$p4_psql_log" "$p4_bare"' EXIT

if ! python3 "$here/test_filters_budget.py" >"$p4_log" 2>&1; then
	cat "$p4_log"
	echo 'FAIL: budget filter unit tests' >&2
	exit 1
fi
echo 'ok: budget filter unit tests (memory formula above every measured point)'
if ! python3 "$here/test_filters_budget_code.py" >"$p4_log" 2>&1; then
	cat "$p4_log"
	echo 'FAIL: connection budget unit tests' >&2
	exit 1
fi
echo 'ok: connection budget unit tests (153 for the default roles at 8 CPUs)'

p4_fail() {
	echo "FAIL: $1" >&2
	exit 1
}

# p4_ok <what> <play> <args...>: the play must succeed.
p4_ok() {
	p4_what=$1
	p4_play=$2
	shift 2
	if ! play "$here/$p4_play" "$@" >"$p4_log" 2>&1; then
		cat "$p4_log"
		p4_fail "$p4_what"
	fi
	echo "ok: $p4_what"
}

# p4_reject <what> <message> <play> <args...>: the play must fail, saying the
# message. JSON results keep each message on one line.
p4_reject() {
	p4_what=$1
	p4_message=$2
	p4_play=$3
	shift 3
	if (
		export ANSIBLE_CALLBACK_RESULT_FORMAT=json
		play "$here/$p4_play" "$@"
	) >"$p4_log" 2>&1; then
		cat "$p4_log"
		p4_fail "accepted $p4_what"
	fi
	if ! grep -qF -- "$p4_message" "$p4_log"; then
		cat "$p4_log"
		p4_fail "$p4_what was rejected without saying: $p4_message"
	fi
	echo "ok: rejected $p4_what"
}

# --- Memory, flags and the unit ---------------------------------------------

p4_ok 'default limits render' render.yml

p4_ok 'flags, GOMEMLIMIT and MemoryMax in the unit' render-phase4.yml
p4_ok 'an explicit GOMEMLIMIT with a larger MemoryMax' render-phase4.yml \
	-e bbraft_server_gomemlimit_mib=2048 -e bbraft_server_memory_max_mib=3000 \
	-e bbraft_server_expect_gomemlimit=2048 -e bbraft_server_expect_memory_max=3000
p4_ok 'MemoryMax follows an explicit GOMEMLIMIT' render-phase4.yml \
	-e bbraft_server_gomemlimit_mib=1000 \
	-e bbraft_server_expect_gomemlimit=1000 -e bbraft_server_expect_memory_max=1280
p4_ok 'nodes and the sync budget size the limits' render-phase4.yml \
	-e bbraft_server_nodes=8 -e bbraft_server_sync_memory_mib=256 \
	-e bbraft_server_expect_gomemlimit=1024 -e bbraft_server_expect_memory_max=1280
p4_ok 'logs, sync memory, setup timeout and telemetry flags with their values' render-phase4.yml \
	-e bbraft_server_sync_memory_mib=512 -e bbraft_server_logs_hourly_budget_mib=-1 \
	-e bbraft_server_logs_spool_max_mib=64 -e bbraft_server_logs_command_retention_days=30 \
	-e bbraft_server_logs_process_retention_hours=24 -e bbraft_server_logs_agent_result_retention_days=3 -e bbraft_server_setup_timeout_seconds=600 \
	-e bbraft_server_logs_usage_retention_days=31 \
	-e bbraft_server_telemetry_allow_private_targets=true \
	-e bbraft_server_expect_flags=1 -e bbraft_server_expect_gomemlimit=1472 -e bbraft_server_expect_memory_max=1856

p4_validate() { # <what> <message> <args...>
	p4_what=$1
	p4_message=$2
	shift 2
	p4_reject "$p4_what" "$p4_message" validate.yml "$@"
}
p4_validate 'sync memory below 16 MiB' 'bbraft_server_sync_memory_mib must be between 16 and 1048576' -e bbraft_server_sync_memory_mib=15
p4_validate 'sync memory above the bound' 'bbraft_server_sync_memory_mib must be between 16 and 1048576' -e bbraft_server_sync_memory_mib=1048577
p4_validate 'a float sync memory' 'bbraft_server_sync_memory_mib must be a decimal integer' -e bbraft_server_sync_memory_mib=1.5
p4_validate 'logs hourly budget below -1' 'bbraft_server_logs_hourly_budget_mib must be between -1' -e bbraft_server_logs_hourly_budget_mib=-2
p4_validate 'a spool below 8 MiB' 'bbraft_server_logs_spool_max_mib must be between 8' -e bbraft_server_logs_spool_max_mib=7
p4_validate 'zero command retention' 'bbraft_server_logs_command_retention_days must be between 1' -e bbraft_server_logs_command_retention_days=0
p4_validate 'zero agent result retention' 'bbraft_server_logs_agent_result_retention_days must be between 1' -e bbraft_server_logs_agent_result_retention_days=0
p4_validate 'usage retention below a month' 'bbraft_server_logs_usage_retention_days must be between 31' -e bbraft_server_logs_usage_retention_days=30
p4_validate 'zero process retention' 'bbraft_server_logs_process_retention_hours must be between 1' -e bbraft_server_logs_process_retention_hours=0
p4_validate 'a setup timeout above 7200' 'bbraft_server_setup_timeout_seconds must be between 1 and 7200' -e bbraft_server_setup_timeout_seconds=7201
p4_validate 'zero nodes' 'bbraft_server_nodes must be between 1' -e bbraft_server_nodes=0
p4_validate 'a GOMEMLIMIT below 128 MiB' 'bbraft_server_gomemlimit_mib must be between 128' -e bbraft_server_gomemlimit_mib=100
p4_validate 'a MemoryMax equal to GOMEMLIMIT' 'bbraft_server_memory_max_mib must be above bbraft_server_gomemlimit_mib' \
	-e bbraft_server_gomemlimit_mib=1024 -e bbraft_server_memory_max_mib=1024
p4_validate 'a MemoryMax below the computed GOMEMLIMIT' 'bbraft_server_memory_max_mib must be above bbraft_server_gomemlimit_mib' \
	-e bbraft_server_memory_max_mib=500
p4_validate 'a non-boolean telemetry setting' 'bbraft_server_telemetry_allow_private_targets must be true or false' \
	-e bbraft_server_telemetry_allow_private_targets=maybe
p4_validate 'a non-boolean connection check switch' 'bbraft_server_connections_check is true or false' \
	-e bbraft_server_connections_check=maybe
p4_validate 'zero CPUs' 'bbraft_server_pool_cpus must be between 1' -e bbraft_server_pool_cpus=0
p4_validate 'zero max_connections' 'bbraft_server_postgres_max_connections must be between 1' -e bbraft_server_postgres_max_connections=0
p4_validate 'a negative count of other connections' 'bbraft_server_connections_other must be a decimal integer' -e bbraft_server_connections_other=-1

# --- The optional log sink ---------------------------------------------------

p4_ok 'the pool agents and their timeout are rendered with the pool' render-phase4.yml \
	-e bbraft_server_pool_size=default=1 -e bbraft_server_pool_agents=pi,opencode \
	-e bbraft_server_pool_agents_timeout=15m -e bbraft_server_expect_pool_agents=1
p4_ok 'agents without a pool render no pool flag' render-phase4.yml \
	-e bbraft_server_pool_agents=pi,opencode -e bbraft_server_expect_pool_agents=2
p4_ok 'the log sink flags with their values' render-phase4.yml \
	-e bbraft_server_logs_loki_url=http://logs.example.test:3100 -e bbraft_server_logs_loki_tenant=bbraft \
	-e bbraft_server_logs_loki_output=true -e bbraft_server_logs_loki_retention=720h \
	-e bbraft_server_logs_loki_queue_mib=32 -e bbraft_server_expect_loki=1
p4_ok 'a retention alone (a server that only accepts deletions)' validate.yml -e bbraft_server_logs_loki_retention=24h
p4_validate 'a sink URL with user information' 'without user' \
	-e bbraft_server_logs_loki_url=http://user:plantedSinkSecret42@logs.example.test
if grep -qF plantedSinkSecret42 "$p4_log"; then
	p4_fail 'the refusal of a sink URL repeated its user information'
fi
p4_validate 'a sink URL with a query' 'without user' -e 'bbraft_server_logs_loki_url=http://logs.example.test/?a=b'
p4_validate 'sink output without a retention' 'needs bbraft_server_logs_loki_retention' \
	-e bbraft_server_logs_loki_url=http://logs.example.test -e bbraft_server_logs_loki_output=true
p4_validate 'sink output with a zero retention' 'needs bbraft_server_logs_loki_retention' \
	-e bbraft_server_logs_loki_url=http://logs.example.test -e bbraft_server_logs_loki_output=true \
	-e bbraft_server_logs_loki_retention=0s
p4_validate 'sink output without a URL' 'need bbraft_server_logs_loki_url' \
	-e bbraft_server_logs_loki_output=true -e bbraft_server_logs_loki_retention=1h
p4_validate 'a retention that is not a duration' 'a Go duration' -e '{"bbraft_server_logs_loki_retention": "30 days"}'
p4_validate 'a tenant with a space' 'printable ASCII' \
	-e bbraft_server_logs_loki_url=http://logs.example.test -e '{"bbraft_server_logs_loki_tenant": "a b"}'
p4_validate 'a negative sink queue' 'bbraft_server_logs_loki_queue_mib must be a decimal integer' -e bbraft_server_logs_loki_queue_mib=-1

# --- The connection check ----------------------------------------------------

p4_fake="$here/fixtures/psql-bin"
ap=$(command -v ansible-playbook)
# A PATH that has every tool of /usr/bin but psql, for the host without it.
for tool in /usr/bin/*; do
	case ${tool##*/} in
	psql*) ;;
	*) ln -s "$tool" "$p4_bare/${tool##*/}" ;;
	esac
done

p4_conn() { # <env pairs...> -- <args...>: the connection play with the fake psql first in PATH
	: >"$p4_psql_log"
	(
		export BBRAFT_FAKE_PSQL_LOG="$p4_psql_log"
		export ANSIBLE_CALLBACK_RESULT_FORMAT=json
		"$@"
	) >"$p4_log" 2>&1
}

p4_conn_ok() { # <what> <fake out> <args...>
	p4_what=$1
	p4_out=$2
	shift 2
	if ! p4_conn env "PATH=$p4_fake:$PATH" "BBRAFT_FAKE_PSQL_OUT=$p4_out" \
		"$ap" -i "$inventory" "$here/connections.yml" -e bbraft_server_pool_cpus=8 "$@"; then
		cat "$p4_log"
		p4_fail "$p4_what"
	fi
	echo "ok: $p4_what"
}

p4_conn_reject() { # <what> <message> <fake out> <args...>
	p4_what=$1
	p4_message=$2
	p4_out=$3
	shift 3
	if p4_conn env "PATH=$p4_fake:$PATH" "BBRAFT_FAKE_PSQL_OUT=$p4_out" \
		"$ap" -i "$inventory" "$here/connections.yml" -e bbraft_server_pool_cpus=8 "$@"; then
		cat "$p4_log"
		p4_fail "accepted $p4_what"
	fi
	if ! grep -qF -- "$p4_message" "$p4_log"; then
		cat "$p4_log"
		p4_fail "$p4_what was rejected without saying: $p4_message"
	fi
	echo "ok: rejected $p4_what"
}

# Every role at 8 CPUs: api 18, nodehub 8, lifecycle 77, webhooks 10, logs 40 = 153.
p4_conn_ok 'every default role fits 200 connections (153 needed)' '200|3'
if ! grep -qF 'the roles can hold 153' "$p4_log"; then
	cat "$p4_log"
	p4_fail 'the check did not count 153 connections for the default roles at 8 CPUs'
fi
echo 'ok: the default roles count 153 connections at 8 CPUs'

# psql got no secret: only service=bbraft in its arguments, the service file
# private and holding the password, and the directory gone afterwards.
if grep -q 'placeholder' "$p4_psql_log" && grep -q '^arg=.*placeholder' "$p4_psql_log"; then
	p4_fail 'psql was given the database URL as an argument'
fi
grep -qx 'arg=service=bbraft' "$p4_psql_log" || p4_fail 'psql was not given service=bbraft'
grep -qx 'service_file_mode=600' "$p4_psql_log" || p4_fail 'the service file was not 0600'
grep -qx 'dir_mode=700' "$p4_psql_log" || p4_fail 'the service file directory was not 0700'
grep -qx 'service_file_has_password=yes' "$p4_psql_log" || p4_fail 'the service file did not carry the password'
p4_dir=$(sed -n 's/^dir=//p' "$p4_psql_log" | head -n 1)
if [ -e "$p4_dir" ]; then
	p4_fail 'the service file directory was left behind'
fi
echo 'ok: psql got service=bbraft only, a 0600 service file in a 0700 directory, removed afterwards'
if grep -qF -e placeholder-password -e placeholder-gateway-token-not-real "$p4_log"; then
	p4_fail 'the connection check printed a secret'
fi
echo 'ok: the connection check printed no secret'

p4_conn_ok 'the default roles fit exactly 156 connections minus 3 reserved' '156|3'
p4_conn_reject 'the default roles with PostgreSQL'"'"'s default of 100' "PostgreSQL's max_connections is too small" '100|3'
for needle in 'api: 18' 'lifecycle: 77' 'nodehub: 8' 'webhooks: 10' 'logs: 40' 'allows 97' 'pool_max_conns' 'postgres_max_connections'; do
	if ! grep -qF -- "$needle" "$p4_log"; then
		cat "$p4_log"
		p4_fail "the refusal does not say: $needle"
	fi
done
echo 'ok: the refusal names every role, the total, what is allowed and the ways out'
p4_conn_reject 'one connection short (152 usable for 153)' "allows 152" '155|3'
p4_conn_reject 'other clients taking the room' 'other clients 80' '200|3' -e bbraft_server_connections_other=80
p4_conn_ok 'other clients that still leave room' '200|3' -e bbraft_server_connections_other=70 -e bbraft_server_roles=api,nodehub
p4_conn_ok 'the logs role alone (40) fits 43 minus 3 reserved' '43|3' -e bbraft_server_roles=logs
p4_conn_reject 'the logs role alone one short' "allows 39" '42|3' -e bbraft_server_roles=logs
p4_conn_ok 'a pool_max_conns in the URL shrinks every pool, logs too (91 needed)' '100|3' \
	-e 'bbraft_server_database_url=postgresql://bbraft:placeholder-password@127.0.0.1:5432/bbraft?sslmode=disable&pool_max_conns=4' \
	-e bbraft_server_pool_cpus=64
p4_conn_ok 'the edge counts when a domain is set (162 at 8 CPUs; acme would make it 164)' '200|3' -e bbraft_server_edge_domain=on.example.test -e bbraft_server_edge_tls_mode=off -e bbraft_server_edge_listen=127.0.0.1:8443
if ! grep -qF 'the roles can hold 162' "$p4_log"; then
	cat "$p4_log"
	p4_fail 'the check did not count 162 connections with the edge'
fi

# psql that fails: one clear message, no output of psql, no secret.
if p4_conn env "PATH=$p4_fake:$PATH" BBRAFT_FAKE_PSQL_RC=2 \
	"$ap" -i "$inventory" "$here/connections.yml" -e bbraft_server_pool_cpus=8; then
	cat "$p4_log"
	p4_fail 'accepted a psql that could not connect'
fi
grep -qF 'psql could not read max_connections' "$p4_log" || p4_fail 'a failing psql was not explained'
if grep -qF -e host.example.test -e placeholder-password "$p4_log"; then
	p4_fail 'a failing psql leaked its output or the URL'
fi
p4_dir=$(sed -n 's/^dir=//p' "$p4_psql_log" | head -n 1)
if [ -n "$p4_dir" ] && [ -e "$p4_dir" ]; then
	p4_fail 'the service file directory was left behind after a failing psql'
fi
echo 'ok: a failing psql is explained without its output, and nothing is left behind'

# No psql on the target: never a silent pass.
p4_nopsql() { # <args...>
	: >"$p4_psql_log"
	env "PATH=$p4_bare" "$ap" -i "$inventory" "$here/connections.yml" "$@"
}
if (
	export ANSIBLE_CALLBACK_RESULT_FORMAT=json
	p4_nopsql -e bbraft_server_pool_cpus=8
) >"$p4_log" 2>&1; then
	cat "$p4_log"
	p4_fail 'passed the connection check without psql'
fi
for needle in 'needs psql on the target' 'postgres_max_connections' 'bbraft_server_connections_check'; do
	if ! grep -qF -- "$needle" "$p4_log"; then
		cat "$p4_log"
		p4_fail "the missing-psql message does not say: $needle"
	fi
done
echo 'ok: no psql fails the check and names the override and the switch'
if ! p4_nopsql -e bbraft_server_pool_cpus=8 -e bbraft_server_postgres_max_connections=200 >"$p4_log" 2>&1; then
	cat "$p4_log"
	p4_fail 'the max_connections override needed psql'
fi
echo 'ok: bbraft_server_postgres_max_connections works without psql'
if (
	export ANSIBLE_CALLBACK_RESULT_FORMAT=json
	p4_nopsql -e bbraft_server_pool_cpus=8 -e bbraft_server_postgres_max_connections=100
) >"$p4_log" 2>&1; then
	cat "$p4_log"
	p4_fail 'accepted an override that is too small'
fi
grep -qF "allows 97" "$p4_log" || p4_fail 'the override was not compared (reserved connections default 3)'
echo 'ok: the override is compared like a value read from the database'
if ! p4_nopsql -e bbraft_server_connections_check=false >"$p4_log" 2>&1; then
	cat "$p4_log"
	p4_fail 'the switch did not skip the check'
fi
echo 'ok: bbraft_server_connections_check=false skips the check without psql or nproc'
# nproc is in the bare PATH: read the CPU count of the target when none is given.
if ! p4_nopsql -e bbraft_server_postgres_max_connections=1000 >"$p4_log" 2>&1; then
	cat "$p4_log"
	p4_fail 'the CPU count of the target could not be read'
fi
echo 'ok: the CPU count is read with nproc when it is not given'

log=$(mktemp)
if ! (
	export BBRAFT_FAKE_PSQL_LOG="$p4_psql_log" PATH="$p4_fake:$PATH"
	play "$here/connections.yml" -vvv -e bbraft_server_pool_cpus=8
) >"$log" 2>&1; then
	cat "$log"
	rm -f "$log"
	p4_fail 'the verbose connection check failed'
fi
check_no_leak "$log"
echo 'ok: the verbose connection check printed no credential placeholder'
