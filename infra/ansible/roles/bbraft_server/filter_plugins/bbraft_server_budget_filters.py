"""Jinja filters for the bbraft_server role's memory and connection budgets.

Standard library only, so the filters also load in the role-local unit test
(tests/test_filters_budget.py and test_filters_budget_code.py) without Ansible.

* ``bbraft_memory_defaults`` turns the number of nodes and the synchronous
  command memory into the unit's ``GOMEMLIMIT`` and ``MemoryMax``.
* ``bbraft_connection_budget`` counts the PostgreSQL connections the enabled
  roles of one ``bbraft-server`` process can hold at once, and
  ``bbraft_connection_message`` words the failure.
* ``bbraft_url_pool_max_conns`` and ``bbraft_pg_service_file`` read the
  database URL. The service file lets ``psql`` connect without the URL (a
  secret) ever being an argument of a process.
* ``bbraft_int_in`` validates integers without Jinja's silent truncation.

The connection numbers are in ../files/connections.json; a test of
internal/server fails when the server's code no longer matches them. The memory
numbers below are measurements.
"""

from __future__ import annotations

import json
import pathlib
from urllib.parse import parse_qsl, unquote, urlsplit

# ---------------------------------------------------------------------------
# Memory (docs/deploy.md "Planning numbers")
# ---------------------------------------------------------------------------

# GOMEMLIMIT_MiB = roundup64(BASE + PER_NODE * nodes + SYNC_FACTOR * sync_mib).
# The measured peak RSS of a server with every role (8 CPUs, 16 commands per
# node writing incompressible output as fast as they can, one run each) is in
# tests/test_filters_budget.py; the unit test fails if the formula is below any
# measured point. 100 MiB + 30 MiB per busy node is what the collector costs;
# the rest is headroom for the sync answers of 8 MiB (-commands.sync-memory-mib)
# and the encoder, which grows faster than the collector does.
MEMORY_BASE_MIB = 128
MEMORY_PER_NODE_MIB = 40
# 9/4 = 2.25 times the sync budget.
MEMORY_SYNC_NUM, MEMORY_SYNC_DEN = 9, 4
# MemoryMax = roundup64(5/4 * GOMEMLIMIT): the Go limit is soft and does not see
# stacks or the C runtime, so the cgroup limit must be above it.
MEMORY_MAX_NUM, MEMORY_MAX_DEN = 5, 4
MEMORY_ROUND_MIB = 64
GOMEMLIMIT_MIN_MIB = 128


def _ceil_div(a, b):
    return -(-a // b)


def _round_up(value, step):
    return _ceil_div(value, step) * step


def bbraft_memory_defaults(nodes, sync_memory_mib):
    """Return ``{"gomemlimit_mib", "memory_max_mib"}`` for a node count and a
    sync memory budget (both positive integers)."""
    nodes = bbraft_int_in(nodes, 1, 1 << 20)
    sync = bbraft_int_in(sync_memory_mib, 1, 1 << 20)
    gomemlimit = _round_up(
        _ceil_div(
            MEMORY_BASE_MIB * MEMORY_SYNC_DEN
            + MEMORY_PER_NODE_MIB * MEMORY_SYNC_DEN * nodes
            + MEMORY_SYNC_NUM * sync,
            MEMORY_SYNC_DEN,
        ),
        MEMORY_ROUND_MIB,
    )
    memory_max = _round_up(
        _ceil_div(gomemlimit * MEMORY_MAX_NUM, MEMORY_MAX_DEN), MEMORY_ROUND_MIB
    )
    return {"gomemlimit_mib": gomemlimit, "memory_max_mib": memory_max}


# ---------------------------------------------------------------------------
# PostgreSQL connections (docs/server.md "Database connections")
# ---------------------------------------------------------------------------

# What each role holds is data, in files/connections.json: the server's code is
# the source, and internal/server/connbudget_test.go holds the file to it. Only
# the arithmetic is here.
#
# Not counted: db.Store.AcquireEvictionGuard, one connection for each create
# that is evicting for room, only with -lifecycle.rebalance (no bound in code).
_CONNECTIONS = json.loads(
    (pathlib.Path(__file__).resolve().parent.parent / "files" / "connections.json")
    .read_text(encoding="utf-8")
)
POOL_MIN = _CONNECTIONS["pool_min"]
ROLES = _CONNECTIONS["roles"]
ROLE_NAMES = tuple(ROLES)


def bbraft_url_pool_max_conns(url):
    """Return the ``pool_max_conns`` of a database URL, or None when it names
    none. A value that is not a positive decimal integer is an error (the
    binary would not start); the URL is never echoed."""
    try:
        query = urlsplit(url).query
    except ValueError:
        raise ValueError("the database URL is not a valid URL") from None
    for key, value in parse_qsl(query, keep_blank_values=True):
        if key == "pool_max_conns":
            return bbraft_int_in(value, 1, 1 << 20, name="pool_max_conns")
    return None


def bbraft_connection_budget(roles, cpus, pool_max_conns=None, acme=False):
    """Count the connections the roles of one process can hold at once.

    ``roles`` is the list of roles that run (already resolved: "all" is the
    five or six roles, the edge only with a domain), ``cpus`` the CPU count of
    the host, ``pool_max_conns`` the URL's value or None, ``acme`` whether the
    edge uses ``-edge.tls-mode acme``. Returns ``{"pool", "roles": [...],
    "total"}``; each role entry has ``role``, ``pool``, ``outside`` and
    ``total``, plus ``detail`` in words.
    """
    cpus = bbraft_int_in(cpus, 1, 1 << 20)
    unknown = [r for r in roles if r not in ROLE_NAMES]
    if unknown:
        raise ValueError(f"unknown role {unknown[0]!r}")
    if pool_max_conns in ("", None):
        pool_max_conns = None
    else:
        pool_max_conns = bbraft_int_in(pool_max_conns, 1, 1 << 20)
    pool = pool_max_conns or max(POOL_MIN, cpus)
    entries = []
    for role in ROLE_NAMES:
        if role not in roles:
            continue
        spec = ROLES[role]
        pools = [pool_max_conns or (pool if size == "P" else size) for size in spec["pools"]]
        dedicated = dict(spec["dedicated"])
        if acme:
            dedicated.update(spec.get("acme", {}))
        detail = ("pool " if len(pools) == 1 else "pools ") + " + ".join(map(str, pools))
        detail += "".join(f", {count} {name}" for name, count in dedicated.items())
        entries.append(
            {
                "role": role,
                "pool": sum(pools),
                "outside": sum(dedicated.values()),
                "detail": detail,
            }
        )
    for entry in entries:
        entry["total"] = entry["pool"] + entry["outside"]
    return {
        "pool": pool,
        "roles": entries,
        "total": sum(e["total"] for e in entries),
    }


def bbraft_connection_message(budget, max_connections, reserved, other):
    """Word the failure of the connection check. Numbers only."""
    max_connections = bbraft_int_in(max_connections, 1, 1 << 30)
    reserved = bbraft_int_in(reserved, 0, 1 << 30)
    other = bbraft_int_in(other, 0, 1 << 30)
    usable = max_connections - reserved
    lines = [
        f"  {e['role']}: {e['total']} ({e['detail']})" for e in budget["roles"]
    ]
    return (
        "PostgreSQL's max_connections is too small for the enabled roles. "
        f"They can hold {budget['total']} connections at once"
        + (f", other clients {other}" if other else "")
        + f"; the database allows {usable} "
        f"(max_connections {max_connections} minus superuser_reserved_connections {reserved}).\n"
        + "\n".join(lines)
        + "\nRaise max_connections (the postgres role's postgres_max_connections), "
        "run fewer roles on this host, or put a smaller pool_max_conns in the "
        "database URL. See docs/server.md, Database connections."
    )


def bbraft_connection_fits(budget, max_connections, reserved, other):
    """True when the budget plus other clients fits the usable connections."""
    max_connections = bbraft_int_in(max_connections, 1, 1 << 30)
    reserved = bbraft_int_in(reserved, 0, 1 << 30)
    other = bbraft_int_in(other, 0, 1 << 30)
    return budget["total"] + other <= max_connections - reserved


# ---------------------------------------------------------------------------
# libpq service file
# ---------------------------------------------------------------------------

# The libpq connection parameters a URL query may carry that a service file
# accepts. Everything else (pool_*, runtime parameters of the driver) is not
# needed to read two settings and would make libpq refuse the file.
_LIBPQ_KEYS = frozenset(
    {
        "sslmode",
        "sslrootcert",
        "sslcert",
        "sslkey",
        "sslcrl",
        "sslsni",
        "sslpassword",
        "connect_timeout",
        "application_name",
        "target_session_attrs",
        "channel_binding",
        "gssencmode",
        "krbsrvname",
        "hostaddr",
        "host",
        "port",
        "options",
    }
)


def _service_value(value):
    if not value or any(ch in value for ch in "\n\r\x00"):
        raise ValueError("a value of the database URL cannot be written to a service file")
    return value


def _split_hosts(hostpart):
    hosts, ports = [], []
    for item in hostpart.split(","):
        if item.startswith("["):
            host, _, rest = item[1:].partition("]")
            port = rest[1:] if rest.startswith(":") else ""
        else:
            host, _, port = item.partition(":")
        hosts.append(unquote(host))
        ports.append(port)
    return hosts, ports


def bbraft_pg_service_file(url, name="bbraft"):
    """Return the text of a libpq service file that connects like ``url``.

    The URL is a secret: it must not become an argument of ``psql``. The file
    is written 0600 into a private directory and named by PGSERVICEFILE; the
    command line is only ``psql service=<name>``. A URL that cannot be
    expressed is an error that does not echo it.
    """
    try:
        parts = urlsplit(url)
    except ValueError:
        raise ValueError("the database URL is not a valid URL") from None
    if parts.scheme not in ("postgres", "postgresql"):
        raise ValueError("the database URL must start with postgres:// or postgresql://")
    userinfo, _, hostpart = parts.netloc.rpartition("@")
    settings = []
    if hostpart:
        hosts, ports = _split_hosts(hostpart)
        if any(hosts):
            settings.append(("host", ",".join(hosts)))
        if any(ports):
            settings.append(("port", ",".join(p or "5432" for p in ports)))
    if userinfo:
        user, _, password = userinfo.partition(":")
        if user:
            settings.append(("user", unquote(user)))
        if password:
            settings.append(("password", unquote(password)))
    database = unquote(parts.path.lstrip("/"))
    if database:
        settings.append(("dbname", database))
    seen = {key for key, _ in settings}
    for key, value in parse_qsl(parts.query, keep_blank_values=False):
        if key in _LIBPQ_KEYS and key not in seen:
            settings.append((key, value))
            seen.add(key)
    lines = [f"[{name}]"] + [f"{k}={_service_value(v)}" for k, v in settings]
    return "\n".join(lines) + "\n"


# ---------------------------------------------------------------------------
# Integers
# ---------------------------------------------------------------------------


def bbraft_int_in(value, low, high, name="value"):
    """Return an integer within [low, high] without truncating input.

    YAML integers and ASCII-decimal strings (with a leading minus only when
    ``low`` is negative) are accepted; floats, bools, other strings and
    non-ASCII digits are rejected.
    """
    if isinstance(value, bool):
        raise ValueError(f"{name} must be an integer, not a boolean")
    if isinstance(value, int):
        number = value
    elif isinstance(value, str) and value:
        text = value[1:] if low < 0 and value.startswith("-") else value
        if not text or not all(ch in "0123456789" for ch in text):
            raise ValueError(f"{name} must be a decimal integer")
        number = int(value)
    else:
        raise ValueError(f"{name} must be a decimal integer")
    if number < low or number > high:
        raise ValueError(f"{name} must be between {low} and {high}")
    return number


class FilterModule:
    """Expose the filters to Jinja."""

    def filters(self):
        return {
            "bbraft_memory_defaults": bbraft_memory_defaults,
            "bbraft_url_pool_max_conns": bbraft_url_pool_max_conns,
            "bbraft_connection_budget": bbraft_connection_budget,
            "bbraft_connection_message": bbraft_connection_message,
            "bbraft_connection_fits": bbraft_connection_fits,
            "bbraft_pg_service_file": bbraft_pg_service_file,
            "bbraft_int_in": bbraft_int_in,
        }
