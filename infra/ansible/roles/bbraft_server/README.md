# bbraft_server

Installs `bbraft-server`, the bamboo-raft control plane, on Debian 13. The
caller supplies a **built binary** and every credential; there is no download,
no generated secret and no real default password or key in this role.

The role creates a system user, the configuration/state directories, the
credential files and a hardened systemd unit whose `ExecStart` contains only
flags and file paths. Flag names and defaults come from the accepted
`internal/server/config` package. The role is not wired into `site.yml` yet:
the shared playbook, inventory and `requirements.yml` belong to the lead.

Dependencies: none beyond `ansible-core` (2.22.0 tested). Everything is
`ansible.builtin`; the role-local filters use the Python standard library only.

## Required variables

| Variable | Meaning |
|---|---|
| `bbraft_server_binary_src` | path on the controller to the built `bbraft-server` binary |
| `bbraft_server_database_url` | `postgres://` or `postgresql://` URL; written to a protected file |
| `bbraft_server_gateway_token` | shared internal node-gateway credential, single line |
| `bbraft_server_master_key_source` | path on the controller to a file of exactly 32 **raw** bytes |
| `bbraft_server_api_keys` | list of `{id, owner, key}`; `key` is the raw API key; required for `roles: api` / `all` |
| `bbraft_server_node_tokens` | list of `{id, tokenSha256}`; digest only, 64 lowercase hex; ids unique, digests may repeat; required for `roles: nodehub` / `all` |

There is no default for the four required scalar secrets, and the optional
object-store secret below has none either. The role stops before
creating a user or a unit when one is empty. An empty API-key or node-token
list stops the run when its role is selected. The master key is copied
byte-for-byte (`remote_src: false` by default; set
`bbraft_server_master_key_remote_src: true` when the source already exists on
the target), then the **copied** file is checked with `stat` for exactly 32
bytes. `-secrets.allow-ephemeral` is never rendered: production always needs a
real master key.

Place the raw secrets in a vault or the gitignored inventory. Placeholders in
`tests/vars.yml` are for the local render test only.

## Files and formats

| File (default) | Mode | Content |
|---|---|---|
| `/usr/local/bin/bbraft-server` | `0755` | caller-built binary |
| `/etc/bbraft-server/database-url` | `0640` root:bbraft-server | the URL, one line |
| `/etc/bbraft-server/gateway-token` | `0640` root:bbraft-server | the gateway token, one line |
| `/etc/bbraft-server/secrets-master-key` | `0640` root:bbraft-server | exactly 32 raw bytes, no trailing newline |
| `/etc/bbraft-server/api-keys.json` | `0640` root:bbraft-server | `{"keys":[{"id":"main","owner":"acct_...","key":"bmb_..."}]}` |
| `/etc/bbraft-server/node-tokens.json` | `0640` root:bbraft-server | `{"nodes":[{"id":"node-example","tokenSha256":"<64 lowercase hex>"}]}` |
| `/etc/bbraft/s3.env` | `0600` root:root | only when the object store is enabled: the five non-secret `BBRAFT_S3_*` settings |
| `/etc/bbraft/s3-secret-access-key` | `0600` root:root | only when the object store is enabled: the secret access key alone |
| `/etc/systemd/system/bbraft-server.service` | `0644` root:root | hardened unit |
| `/etc/bbraft-server/edge-tls.crt` | `0640` root:bbraft-server | only with `bbraft_server_edge_tls_cert` |
| `/etc/bbraft-server/edge-tls.key` | `0600` bbraft-server | only with `bbraft_server_edge_tls_key` |
| `/etc/bbraft-server/edge-dnsimple-token` | `0600` bbraft-server | only with `bbraft_server_edge_dnsimple_token` |
| `/etc/bbraft-server/edge-acme-ca.pem` | `0640` root:bbraft-server | only with `bbraft_server_edge_acme_ca_src` |
| `/etc/bbraft-server/webhooks-ca.pem` | `0640` root:bbraft-server | only with `bbraft_server_webhooks_ca_src` |
| `/etc/bbraft-server/quota-profiles.json` | `0640` root:bbraft-server | only with `bbraft_server_quota_profiles_src` |
| `/etc/bbraft-server/agents-catalog.json` | `0640` root:bbraft-server | only with `bbraft_server_agents_catalog_src` |

The JSON shapes match `auth.LoadKeysFile` and `auth.LoadNodeTokensFile`, which
reject unknown members. A node-token entry with a raw `token` field is
rejected by the role before it can reach a file; store only the SHA-256 digest
of the token the node presents. Node ids must be unique; the loader permits two
ids to share a digest. `/etc/bbraft-server` is `0750` root:bbraft-server and
`/var/lib/bbraft-server` is `0750` bbraft-server:bbraft-server.

## Unit and flags

Default listeners are the accepted Phase 0.5 values:

| Flag | Default |
|---|---|
| `-roles` | `all` (or a comma-separated subset of `api,lifecycle,nodehub,edge,webhooks,logs`) |
| `-server.listen` | `127.0.0.1:7700` |
| `-node.listen` | `127.0.0.1:7701` |
| `-node.gateway-listen` | `127.0.0.1:7702` |
| `-commands.stream-max-seconds` | `7200` |
| `-lifecycle.retry-seconds` / `-reaper-seconds` / `-job-poll-seconds` | `5` / `60` / `15` |
| `-lifecycle.snapshot-interval-seconds` / `-snapshot-timeout-seconds` | `60` / `600` |
| `-lifecycle.node-lost-seconds` | `120` (`0` disables, else at least `60`) |
| `-lifecycle.data-retention-seconds` | `1209600` (fourteen days; `0` never expires) |
| `-lifecycle.disk-low-percent` | `10` (`0` disables, else `1`-`90`) |
| `-lifecycle.rebalance` (`bbraft_server_lifecycle_rebalance`) | `false`: rendered only when `true` (opt in; needs an object store) |
| `-api.snapshot-download` (`bbraft_server_api_snapshot_download`) | `false`: rendered only when `true` (opt in; shows tenants the object store's endpoint, bucket, access key id and object keys) |
| `-auth.key-prefix` | `bmb_` |

Credential flags point at the files above: `-database.url-file`,
`-node.gateway-token-file`, `-secrets.master-key-file`, and (when supplied)
`-auth.keys-file` and `-node.tokens-file`. The API-key and node-token flags
are omitted when their lists are empty, so a lifecycle-only server never points
at a file it does not write.

Optional TLS pairs: `bbraft_server_tls_cert_file` / `_key_file`,
`bbraft_server_node_tls_cert_file` / `_key_file`,
`bbraft_server_gateway_tls_cert_file` / `_key_file`. Each pair must be set
together or not at all. The role mirrors the binary's transport rules:

- a plaintext node listener is accepted only on loopback or private
  (RFC 1918 / fc00::/7) addresses and link-local; a public address needs the
  node TLS pair;
- the internal gateway must stay on loopback unless it has its TLS pair.

All three listeners are syntax-checked even when TLS is enabled:
`server.listen`, `node.listen` and `node.gateway-listen` must be `host:port`
with ASCII decimal digits in 1-65535. IPv6 must be bracketed; an unbracketed
`::1:7701` is rejected, as Go's `net.SplitHostPort` rejects it. IPv4-mapped
IPv6 addresses are classified by their IPv4 address
(`[::ffff:127.0.0.1]` is loopback, `[::ffff:10.0.0.1]` is private), matching
`netip`.

## Logs, memory and connections

The first six flags are always rendered, so that the unit shows what the install
keeps; the two telemetry ones only when they are set:

| Variable | Flag | Default |
|---|---|---|
| `bbraft_server_sync_memory_mib` | `-commands.sync-memory-mib` | `256` (16 to 1048576) |
| `bbraft_server_setup_timeout_seconds` | `-lifecycle.setup-timeout-seconds` | `3600` (1 to 7200) |
| `bbraft_server_logs_hourly_budget_mib` | `-logs.hourly-budget-mib` | `0` (the collector's default; `-1` no limit) |
| `bbraft_server_logs_spool_max_mib` | `-logs.spool-max-mib` | `256` (at least 8) |
| `bbraft_server_logs_command_retention_days` | `-logs.command-retention-days` | `90` (at least 1) |
| `bbraft_server_logs_process_retention_hours` | `-logs.process-retention-hours` | `72` (at least 1) |
| `bbraft_server_logs_agent_result_retention_days` | `-logs.agent-result-retention-days` | `7` (at least 1) |
| `bbraft_server_logs_usage_retention_days` | `-logs.usage-retention-days` | `365` (at least 31) |
| `bbraft_server_pool_size` | `-pool.size` | empty (no warm pool; e.g. `default=2`) |
| `bbraft_server_pool_max_age` | `-pool.max-age` | `24h` (at least 1m) |
| `bbraft_server_pool_interval` | `-pool.interval` | `10s` (at least 1s) |
| `bbraft_server_pool_agents` | `-pool.agents` | empty (no harness installed in pool VMs; e.g. `pi,opencode`) |
| `bbraft_server_pool_agents_timeout` | `-pool.agents-timeout` | `10m` (1m to 2h; rendered with `-pool.agents`) |
| `bbraft_server_lifecycle_memory_snapshots` | `-lifecycle.memory-snapshots` | `false` (flag left out; memory snapshots off) |
| `bbraft_server_lifecycle_memory_expiry` | `-lifecycle.memory-expiry` | `72h` (longer than zero; rendered only when the snapshots are on) |
| `bbraft_server_telemetry_allow_private_targets` | `-telemetry.allow-private-targets` | `false` (flag left out) |
| `bbraft_server_telemetry_ca_src` | `-telemetry.ca-file` (the file is installed at `bbraft_server_telemetry_ca_file`) | empty (flag left out) |

The three `pool` flags are rendered together, only when `bbraft_server_pool_size`
is not empty; with it empty no VM is held in advance. The two agent flags are
rendered with them only when `bbraft_server_pool_agents` is not empty
([what they do](../../../../docs/server.md#harnesses-in-pool-vms)). The role
renders one unit from one variable, so every role of the host gets the same
value; with several hosts keep `bbraft_server_pool_agents` identical on all of
them (a pool row of another set is never taken and is replaced). Run
`bbraft-server pool status` on the host to see the pool
([Warm pool](../../../../docs/server.md#warm-pool)).

The two `lifecycle.memory-*` flags are rendered together, only when
`bbraft_server_lifecycle_memory_snapshots` is true. The nodes need the memory
feature too ([Memory snapshots](../../../../docs/memory-snapshots.md)).

A flag with a value outside its range fails the play with the range in the message.

### Log sink

The optional copy of logs to a Loki-compatible store such as
parkana (`docs/server.md`, "Log
sink"). It is off by default and each flag is rendered only when set:

| Variable | Flag | Default |
|---|---|---|
| `bbraft_server_logs_loki_url` | `-logs.loki-url` | empty: no sink (http or https, no user information, query or fragment) |
| `bbraft_server_logs_loki_tenant` | `-logs.loki-tenant` | empty (no `X-Scope-OrgID`) |
| `bbraft_server_logs_loki_output` | `-logs.loki-output` | `false`: command output is not shipped |
| `bbraft_server_logs_loki_retention` | `-logs.loki-retention` | empty; a Go duration such as `720h`, required with the output |
| `bbraft_server_logs_loki_queue_mib` | `-logs.loki-queue-mib` | `0` (the sink's default, 64) |

Set `bbraft_server_logs_loki_retention` to the retention of the store, on every
server that accepts deletions too: a deletion of a sandbox whose output was
shipped waits until that output has aged out of the store. The memory formula
below does not count the sink's queue; with a large queue, raise
`bbraft_server_gomemlimit_mib` by its size.

### Memory limits

The unit gets `Environment=GOMEMLIMIT=<n>MiB` and `MemoryMax=<m>M`. Unless you set
`bbraft_server_gomemlimit_mib` and `bbraft_server_memory_max_mib` they are

    GOMEMLIMIT = roundup64(128 + 40 x nodes + 2.25 x sync budget)   MiB
    MemoryMax  = roundup64(1.25 x GOMEMLIMIT)                        MiB

with `bbraft_server_nodes` (default 4) and `bbraft_server_sync_memory_mib`. The
defaults are 768/960 for 1 node, 896/1152 for 4 and 1024/1280 for 8, with 256 MiB;
512 MiB and 4 nodes give 1472/1856. The formula is at or above every peak measured
once on 8 CPUs, which the filter's unit test holds as a table
(`tests/test_filters_budget.py`); the numbers and their limits are in
[docs/deploy.md](../../../../docs/deploy.md#planning-numbers). `MemoryMax` must be
above `GOMEMLIMIT`, which must be at least 128 MiB.

### Connection check

Before the role touches the host it adds up what the roles of `bbraft_server_roles`
can open at once (every pool, and every connection outside a pool: listeners,
guards and locks, listed in `files/connections.json`, which a test of
`internal/server` holds to the server's code) and compares it with what
PostgreSQL allows: `max_connections` minus `superuser_reserved_connections` minus
`bbraft_server_connections_other`. A role count that does not fit fails the play
with the counts of every role and the numbers to compare. The table and the
formula are in [docs/server.md](../../../../docs/server.md#database-connections);
with the default roles on an 8-CPU host the total is 153 (162 with the edge).

- The numbers are read with `psql service=bbraft` on the target host. The database
  URL goes to a libpq service file of mode 0600 in a private directory that is
  removed afterwards, never to an argument or to the log, and the tasks that touch
  it have `no_log`. If `psql` is not installed there the play **fails** and names
  the two ways out below; it never passes in silence.
- `bbraft_server_postgres_max_connections` (with
  `bbraft_server_postgres_reserved_connections`, default 3) says the numbers
  instead of reading them, for a database the role cannot reach with `psql`.
- `bbraft_server_connections_check: false` turns the check off, for a pooler in
  front of the database or a role test.
- `bbraft_server_pool_cpus` sets the CPU count when it should not be read with
  `nproc`; a `pool_max_conns` in the database URL is honoured for every pool.
- One connection is not counted: with `-lifecycle.rebalance`, each create that
  evicts disks holds one guard connection per eviction in the API process.
  Leave headroom with `bbraft_server_connections_other`.
- The `postgres` role sets `max_connections` to 300 (`postgres_max_connections`),
  since PostgreSQL's 100 does not hold the default roles; a change needs a restart
  of PostgreSQL, which this role does not do for you.
- **Upgrading from a build that counted 124** (the `postgres` role at 200): the
  next run of the `postgres` role raises the limit to 300 and restarts
  PostgreSQL, a short planned interruption. Run it before or with this role
  (`--tags bbraft` runs both, in order). A database you size by hand is not
  changed: compare its `max_connections` with the counts this check prints.

## Public URL and gateway client settings

These optional inputs mirror `server.public-url`, `node.gateway-dial`,
`node.gateway-ca-file` and `node.gateway-server-name` in the accepted
`internal/server/config`. Their role defaults are empty and the flags are
omitted from `ExecStart` when unset, so the binary's own defaults stay
authoritative.

| Variable | Meaning |
|---|---|
| `bbraft_server_public_url` | trusted absolute base URL clients use for the API; signed upload URLs are built from it, never from request `Host` or proxy headers |
| `bbraft_server_gateway_dial` | client target the api and lifecycle roles dial for the internal gateway |
| `bbraft_server_gateway_ca_file` | target path to an optional PEM CA bundle that verifies the gateway certificate |
| `bbraft_server_gateway_server_name` | optional certificate name to verify instead of the dial host |

`bbraft_server_public_url` must be an absolute `http` or `https` URL with a
nonempty host and no userinfo, query or fragment; a base path is allowed.
When empty, the binary derives `http(s)://<server.listen>` with the scheme from
the server TLS pair. A wildcard `server.listen` (`0.0.0.0`, `::` or empty host)
has no trusted host, so the `api` role (`all` or any subset containing `api`)
requires an explicit public URL; a `nodehub`-only server does not. Validation
diagnostics name the setting only and never echo a rejected URL, which may
carry credentials or a secret query.

`bbraft_server_gateway_dial` must be `host:port` with a nonempty host and an
ASCII decimal port in 1-65535. When empty, the binary derives it from
`node.gateway-listen`, mapping a wildcard bind to `127.0.0.1`. A plaintext
gateway requires both a loopback `gateway.listen` and a loopback (or
`localhost`) dial target; `[::ffff:127.0.0.1]` counts as loopback, matching
`netip`.

`bbraft_server_gateway_ca_file` and `bbraft_server_gateway_server_name` need
the gateway TLS pair. Without a CA bundle the binary uses the system roots, so
a private CA must already be installed there. The role does not copy the CA
bundle: like the TLS certificate and key paths, this is a target path the
caller provisions. The certificate name must contain no whitespace or NUL.

The intervals (`bbraft_server_stream_max_seconds`, `..._retry_seconds`,
`..._reaper_seconds`, `..._job_poll_seconds`) must be positive decimal
integers. Floats, fractions, exponents, spaces and Unicode digits are rejected
rather than truncated; the validated value is what reaches `ExecStart`.

`ExecStart` values are rendered through `bbraft_systemd_exec_quote`: spaces
stay inside one argument, `%` and `$` become `%%` and `$$`, quotes and
backslashes are escaped, and a value with a line break or NUL is rejected.
`ReadWritePaths` uses `bbraft_systemd_unit_quote`, which escapes `%` the same
way but keeps a literal `$` because systemd does not expand environment
variables outside `ExecStart`. `ExecStart` never contains a secret, only file
paths.

The unit sets `NoNewPrivileges=true`, `ProtectSystem=strict`,
`ProtectHome=true`, `PrivateTmp=true`, `PrivateDevices=true`,
`ProtectKernelTunables/Modules/Logs`, `ProtectControlGroups`, `ProtectClock`,
`RestrictSUIDSGID`, `RestrictNamespaces`, `RestrictRealtime`,
`LockPersonality`, an empty capability bounding set (except for an edge on a
port below 1024, see "Edge") and
`RestrictAddressFamilies=AF_UNIX AF_INET AF_INET6 AF_NETLINK`.
`ReadWritePaths` is the state directory; `/etc/bbraft-server` stays readable but
read-only to the service. A changed unit reloads systemd; a changed binary,
credential file or unit restarts the service. Unchanged runs do neither.

## Object storage (optional)

`bbraft_server_s3_enabled` defaults to `false`. When the inventory sets it to
`true`, the role writes:

- `bbraft_server_s3_env_file` (default `/etc/bbraft/s3.env`, mode `0600`)
  with exactly `BBRAFT_S3_ENDPOINT`, `BBRAFT_S3_REGION`, `BBRAFT_S3_BUCKET`,
  `BBRAFT_S3_PATH_STYLE` and `BBRAFT_S3_ACCESS_KEY_ID`;
- `bbraft_server_s3_secret_file` (default
  `/etc/bbraft/s3-secret-access-key`, mode `0600`) with the secret access key
  alone. Every task that reads or writes the secret sets `no_log: true`.

The unit then carries:

```ini
EnvironmentFile=/etc/bbraft/s3.env
LoadCredential=s3-secret-access-key:/etc/bbraft/s3-secret-access-key
Environment=BBRAFT_S3_SECRET_ACCESS_KEY_FILE=%d/s3-secret-access-key
```

systemd reads the environment file and the source secret as root, then hands
the service a private copy of the secret under `%d`. Because the unit runs
with `User=bbraft-server`, systemd grants that user read through a POSIX ACL,
so `stat` shows the copy as `0440` (the group bits are the ACL mask); a chmod
on the host cannot change it, since systemd recreates the copy on every
start. The binary's `-s3.secret-access-key-file` check accepts group read
only for a file directly inside the `CREDENTIALS_DIRECTORY` systemd sets for
the service, and still refuses group write and any bit for others; anywhere
else it requires `0600` or stricter. The secret value never appears in
`ExecStart`, the environment file or the unit.

systemd does **not** unquote `EnvironmentFile=` or `LoadCredential=`: a quoted
path is logged as `path is not absolute, ignoring` or `Credential source ...
not valid, ignoring`, and the unit starts without the object store. Both lines
therefore render through `bbraft_systemd_abs_path`, which writes the path
verbatim, doubles `%`, and refuses a path that is relative, contains
whitespace, a quote, a backslash, a line break or NUL, has a `.`/`..` element,
or ends with `/`.

| Variable | Meaning |
|---|---|
| `bbraft_server_s3_enabled` | write the files and unit lines (`false` by default) |
| `bbraft_server_s3_endpoint` | `http(s)://host[:port]`; empty means AWS S3 |
| `bbraft_server_s3_region` | the service's configured region (`garage`, `auto` on R2, the AWS region); empty defaults to `us-east-1` only without a custom endpoint |
| `bbraft_server_s3_bucket` | one bucket per installation |
| `bbraft_server_s3_path_style` | `true` for Garage and most self-hosted services |
| `bbraft_server_s3_access_key_id` | credential identifier |
| `bbraft_server_s3_secret_access_key` | the secret access key; supply it from the vault or the gitignored inventory |
| `bbraft_server_s3_dir` | directory for both files, default `/etc/bbraft` |
| `bbraft_server_s3_env_file` / `_secret_file` | target paths; both must stay under `bbraft_server_s3_dir` |

`/etc/bbraft/s3.env` and `/etc/bbraft/s3-secret-access-key` are also the names
a colocated Garage uses (`garage_credentials_file` and `garage_secret_file`),
so the server and node roles can share one set: keep the default paths and
supply the same values in the inventory. The role never creates the bucket:
`-s3.create-bucket` stays at the binary default (`false`), and the bucket
belongs to the object-store deployment.

The lifecycle settings in the table above come from `internal/server/config`
and are rendered as ordinary `ExecStart` flags. The role has no `-gc.*`
variables: chunk garbage collection runs with the server defaults
(`docs/server.md`, "Chunk garbage collection").

## Edge: public names of hosted ports (optional)

The `edge` role serves each hosted port at
`https://<subdomain>-<port>.<domain>`. It is off until
`bbraft_server_edge_domain` is set: with `roles: all` the domain turns it on,
and a `roles` list that names `edge` requires it. The `api` role uses the same
domain to build the URLs, so a split installation sets it on both hosts. Give
the edge a domain of its own, with a wildcard DNS record `*.<domain>` pointing
at the host.

Every variable is empty by default and adds no flag until set. Names below
drop the `bbraft_server_edge_` prefix.

| Variable | Flag | Rules the role checks |
|---|---|---|
| `domain` | `-edge.domain` | lowercase DNS name; no scheme, port, wildcard or trailing dot |
| `url_port` | `-edge.url-port` | 1-65535; empty means 443 |
| `listen` | `-edge.listen` | `host:port`; empty means `127.0.0.1:8443` |
| `api_host` | `-edge.api-host` | lowercase DNS name; needs `api_upstream` |
| `api_upstream` | `-edge.api-upstream` | loopback `host:port` of the API's plain HTTP listener |
| `tls_mode` | `-edge.tls-mode` | `"off"`, `"static"` or `"acme"`; required where the edge runs; `"off"` needs a loopback `listen` |
| `tls_cert`, `tls_key` | `-edge.tls-cert-file`, `-edge.tls-key-file` | PEM **values**, from the vault; both or neither; required for `static` |
| `acme_directory` | `-edge.acme.directory` | https URL without credentials; required for `acme` |
| `acme_email` | `-edge.acme.email` | one address; required for `acme` |
| `acme_ca_src` | `-edge.acme.ca-file` | path on the controller to extra roots for the ACME server |
| `dns_provider` | `-edge.dns-provider` | `dnsimple` or `challtestsrv` (testing); required for `acme` |
| `dnsimple_token` | `-edge.dnsimple.token-file` | account API token **value**, from the vault; required for `dnsimple` |
| `challtestsrv_url` | `-edge.challtestsrv.url` | http(s) URL; required for `challtestsrv` |
| `dns_nameservers` | `-edge.dns.nameservers` | comma-separated `host` or `host:port` |

Quote `"off"`: YAML reads a bare `off` as `false`, which the role rejects.

The certificate key and the DNSimple token are written to their own `0600`
files owned by the service user; the unit holds only the paths.

### Layout (a): the edge listens on :443

The edge terminates TLS itself and, with `api_host`, also serves the API under
its own name, so one port serves everything. The API listener stays plain HTTP
on loopback (leave `bbraft_server_tls_cert_file` empty).

```yaml
bbraft_server_edge_domain: on.example.com
bbraft_server_edge_listen: ":443"
bbraft_server_edge_api_host: api.example.com
bbraft_server_edge_api_upstream: 127.0.0.1:7700
bbraft_server_public_url: https://api.example.com
bbraft_server_trusted_proxies: ["127.0.0.1/32"]   # the edge reports the client address

bbraft_server_edge_tls_mode: acme
bbraft_server_edge_acme_directory: https://acme-v02.api.letsencrypt.org/directory
bbraft_server_edge_acme_email: admin@example.com
bbraft_server_edge_dns_provider: dnsimple
bbraft_server_edge_dnsimple_token: "{{ vault_dnsimple_token }}"
```

ACME obtains one certificate for `*.<domain>` and `api_host` by DNS-01. With
your own certificate, which must cover both names, use instead:

```yaml
bbraft_server_edge_tls_mode: static
bbraft_server_edge_tls_cert: "{{ vault_edge_tls_cert }}"
bbraft_server_edge_tls_key: "{{ vault_edge_tls_key }}"
```

Binding a port below 1024 as the unprivileged service user needs a capability.
Only when the edge runs on this host and its port is below 1024, the unit sets
`CapabilityBoundingSet=CAP_NET_BIND_SERVICE` and
`AmbientCapabilities=CAP_NET_BIND_SERVICE`; otherwise both stay empty. Nothing
else may already be listening on that port.

### Layout (b): a TLS terminator stays in front

The terminator (a reverse proxy on the same host) keeps :443 and the
certificates, and forwards plain HTTP to the edge on loopback.

```yaml
bbraft_server_edge_domain: on.example.com
bbraft_server_edge_listen: 127.0.0.1:8443
bbraft_server_edge_tls_mode: "off"
bbraft_server_public_url: https://api.example.com
bbraft_server_trusted_proxies: ["127.0.0.1/32"]
```

The terminator needs a certificate for `*.<domain>`, must forward those names
to `127.0.0.1:8443` with the `Host` header unchanged, and should forward the
API name straight to `127.0.0.1:7700`, adding `X-Forwarded-For`. (The edge
replaces that header with its own peer's address, so an API reached through
the terminator and then the edge would see every client as the terminator.) If
the terminator listens on a port other than 443, set
`bbraft_server_edge_url_port` to it so hosted URLs carry it.

## Webhooks, quotas and rate limit (optional)

| Variable (`bbraft_server_` prefix) | Flag | Meaning |
|---|---|---|
| `webhooks_allow_private_targets` | `-webhooks.allow-private-targets` | `true` allows private targets and ports other than 443; for tests and private networks only |
| `webhooks_ca_src` | `-webhooks.ca-file` | path on the controller to extra roots that deliveries trust |
| `quota_profiles_src` | `-quota.profiles-file` | path on the controller to the JSON profiles file |
| `quota_default_profile` | `-quota.default-profile` | empty or `unlimited` need no file; any other name needs `quota_profiles_src` |
| `agents_catalog_src` | `-agents.catalog-file` | path on the controller to the agent model catalog (JSON); empty keeps the catalog built into the server ([docs/server.md](../../../../docs/server.md#agent-model-catalog)) |
| `trusted_proxies` | `-server.trusted-proxies` | list of CIDR prefixes whose `X-Forwarded-For` the API believes |
| `ip_rate_limit` | `-server.ip-rate-limit` | requests per client address per minute; empty means 10000, `0` disables |
| `ip_rate_limit_tracked` | `-server.ip-rate-limit-tracked` | addresses tracked at once, at least 1; empty means 100000 |

The `webhooks` role delivers webhooks and runs as part of `roles: all`. The
role copies the profiles file without parsing it: the server checks its
contents at start and refuses to start if the default profile is not defined.

## Example (private inventory, never committed)

```yaml
# host_vars/control1.yml, values from a vault or an ignored file
bbraft_server_binary_src: "{{ (playbook_dir ~ '/../../bin/bbraft-server') | realpath }}"
bbraft_server_database_url: "postgresql://bbraft:<url-encoded-password>@127.0.0.1:5432/bbraft?sslmode=disable"
bbraft_server_gateway_token: "<token from the vault>"
bbraft_server_master_key_source: "{{ vault_dir }}/bbraft-master-key"   # 32 raw bytes
bbraft_server_api_keys:
  - id: main
    owner: "<account id>"
    key: "bmb_<raw key>"
bbraft_server_node_tokens:
  - id: node-example
    tokenSha256: "<sha256 of the node token>"
```

The role does not run PostgreSQL; use the `postgres` role (or an external
database) and pass its URL. `sslmode=disable` is suitable only for loopback.
The master key file must have no trailing newline: `printf`/`head -c 32`, not
an editor that appends one.

## Tests

Local only, localhost connection, temporary directories; no user, unit or
service is touched:

```sh
cd infra/ansible
mise exec -- sh roles/bbraft_server/tests/run.sh
```

It runs the filter unit tests; `--syntax-check` for the full role and both
plays; a full render with assertions on exact flags, formats, modes, quoting,
hardening and no-secret-in-ExecStart; `systemd-analyze verify` on the rendered
unit before cleanup (API requires it; set `bbraft_server_verify_unit=false`
only in a documented non-systemd test container); lifecycle-only, TLS-pair,
wildcard-API-with-public-URL-gateway-trust and nodehub-only-wildcard renders;
one object-store render asserting the three unit lines, the `0600` file
modes, the five-variable environment file, that the secret never reaches the
unit or the environment file, and that `systemd-analyze verify` reports no
setting it ignored, plus the absence of every S3 line when disabled; a verbose
validation/render pass asserting no credential placeholder
is printed; and rejections for every required input, malformed digest, raw
token,
duplicate effective API key id (empty id defaulting to the owner),
float/non-decimal intervals, unbracketed IPv6, float/Unicode digit ports,
IPv4-mapped public plaintext listeners, invalid listeners even with TLS
enabled, duplicate node ids, one-sided TLS pair, public plaintext node
listener, off-loopback plaintext gateway and dial, duplicate/unknown role,
wildcard API bind without a public URL, relative/non-http/empty-host or
credential/query/fragment public URLs, leading-space, malformed percent
escapes and IPv6 authorities, signed or Unicode-digit dial and URL ports, CA
bundle or
certificate name without the gateway TLS pair, and whitespace (including
line/paragraph separators) or NUL certificate names. It also accepts two node
ids sharing one digest, a wildcard API listener with an explicit public URL, a
nodehub-only wildcard listener without one, a wildcard gateway bind that still
dials loopback, a separate TLS gateway target with its own CA bundle and
certificate name, and `localhost`/IPv4-mapped loopback dial targets.

`tests/phase3.sh`, sourced by `run.sh`, covers the edge, webhooks, quota and
rate limit settings: their filter unit tests; one render per layout and feature
(ACME with DNSimple and with the test DNS server, static TLS, behind a
terminator, webhooks with a CA file, quotas, trusted proxies) checking flags,
capability lines, file modes, that each secret is only in its own file, and
`systemd-analyze verify`; a verbose pass asserting no secret is printed; and a
rejection, with its message, for every new validation rule.

`tests/golden.yml` renders an inventory that sets none of those variables, with
and without the object store, and compares the unit, the environment file and
the list of files written against `tests/golden/`. Regenerate them only for a
deliberate change of the default output, with
`-e bbraft_server_golden_update=true`.

`tests/phase4.sh`, sourced by `run.sh`, covers this section: the budget and memory
filter unit tests (`tests/test_filters_budget.py`, with the measured table and a
mutation control by hand: the old constants fail it, and
`tests/test_filters_budget_code.py`, the connection totals); `render-phase4.yml` (the
flags, `GOMEMLIMIT` and `MemoryMax` at their defaults and set, the telemetry CA
file), with the golden units regenerated for the new default lines; and
`connections.yml` against a
stand-in `psql` in `tests/fixtures/psql-bin/` that records how it was called: 153
connections of the default roles at 8 CPUs, 162 with the edge, 40 for `logs`
alone, `pool_max_conns` honoured, a refusal at PostgreSQL's 100 that names every
role, a `psql` that fails without leaking the URL, no `psql` at all (fails naming the
override and the switch), the override without `psql`, the switch, `nproc`, and a
verbose pass asserting no URL or password is printed.

Not covered locally: installing the binary on a real host, creating the
system user, starting the service and restarting it through handlers. Those
need a disposable Debian 13 host or test VM, run by the lead. Never run this
role in apply or check mode against a real inventory from here.
