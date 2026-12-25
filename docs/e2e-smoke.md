# Compiled CLI/server end-to-end smoke

This document describes `internal/server/e2e_compiled_test.go` and
`internal/server/e2e_node_test.go` (package `server_test`). The test drives the
real `bbraft` CLI as an OS subprocess against a real `bbraft-server` process
over TCP. It is a PostgreSQL integration test: it skips unless
`BBRAFT_TEST_DATABASE_URL` is set, and `BBRAFT_TEST_REQUIRE_ALL=1` turns a
missing database or pinned spec into a failure. Both binaries are built only
after that gate.

## What the test proves

- `login --key-stdin` persists a 0600 `config.json` in a 0700 directory and
  never prints the key. Later CLI invocations run with `BBRAFT_API_URL` but
  **no** `BBRAFT_API_KEY`, so the persisted configuration is what
  authenticates them.
- `new --json` emits exactly one `ready` event whose `id` is parsed like
  an agent harness does, followed by `list`/`info` through the real API.
- `exec --stream` raw output (through a PTY), explicit `--json --stream`
  frames, the exact agent-harness argv form
  `exec ID --timeout 0 --stream --json -- bash -lc CMD`, a remote exit 7 and a
  remote timeout exit 124.
- `--timeout 0` discovers the server's actual `streamMaxSeconds` through one
  `/api/bbraft/info` request per command; no duplicate metadata requests.
- `push --to` of a directory larger than 5 MiB through a cross-origin signed
  upload URL, with no bearer or cookie on the raw PUT. The uploaded tar is
  inspected in the fake node's confined root for executable bits, a symbolic
  link and unusual filenames. Absolute and relative `--to` destinations are
  covered.
- Saved snapshot save/wait, same-name replacement with a new artifact id, the
  old generation retiring and being purged, and `new --from` with an omitted
  type (inherited), an explicit equal type, an explicit larger type, and a
  smaller type rejected with 400 `invalid_json`.
- Deleting the source sandbox only after its VM deletion job is durably done,
  then restoring from the saved snapshot and reading a file that was pushed
  before the save.
- `delete --yes --wait` sends `X-Ascii-Confirm-Delete`, returns a completed
  operation, and releases the sandbox row, node reservation and VM directory.
- `run --push .` uses the pushed directory as the default remote cwd, reports
  real remote output/exit and a truthful `deleted` summary, cleans up after a
  remote nonzero exit, and cleans up after SIGINT (exit 130) with the remote
  shell and child process group gone. A successful human-mode run with an
  explicit `--cwd`, raw stdout, an `exit 0` stderr summary and completed
  deletion is also covered.
- Unsupported `run` flags (`--personal`, `--environment`, `--no-env`) fail
  before any request or sandbox effect. On the legacy harness `run --keep` is
  valid syntax but exits 1 with `keep_unsupported` after its one metadata GET
  and before create, because that server has no TTL renewal.
- A second configured key logs in with its own isolated config and cannot see
  the first owner's sandbox.

The legacy compatibility harness deliberately removes `commands.detached` from
the info response before the CLI sees it. That keeps the old fixed run TTL,
legacy streamed command body, command counts and remote-exit assertions as
explicit old-server coverage; the compiled phase-exit test below reads the real
`commands.detached: true` response.

## Phase-exit compiled flow

`TestPhaseExitCompiledCLI` in `internal/server/phase_exit*_test.go` covers the
accepted Phase 1 surface through the same real binaries:

- the real info response advertises `commands.detached: true` and the
  unchanged 7200-second stream cap;
- create, rename and all three extend selectors (including a null TTL) through
  the CLI, with exact PATCH bodies;
- representative core file operations (folder, write, read, info, list,
  permissions, move, recursive delete) and a server-signed download fetched
  without a bearer credential;
- sync exec, the exact dogfood argv through one detached start plus attach,
  explicit detach/status/attach, idempotent kill, explicit attach cancellation
  with exit 130, and a controlled HTTP cut whose reconnect must reproduce the
  output byte-for-byte;
- stop, stop-status polling, resume on the same retained disk, and a terminal
  delete with released reservations and removed VM directory;
- `run` cleanup and `--keep` through the real CLI: create TTL 900, an immediate
  PATCH, one preconfirmed detached timeout-0 start, default deletion, and a
  final keep PATCH with an explicit delete afterwards;
- the exact dogfood argv against a shim that omits `detached` and against one
  that answers 404, proving the legacy stream path sends the returned cap or
  the 600-second fallback and never re-POSTs.

Every captured success, error and NDJSON frame validates against the pinned
document, the subset document and `api/bbraft-ext.yaml`. Captured bodies,
tokens and logs are never printed on failure.

The test records request/response fields through two bounded reverse proxies.
Captured request and response bodies are swept for platform credentials,
database URLs, the master key and environment sentinels before any validator
or diagnostic runs. Responses are validated against the v1 API document
and the accepted subset, and extension responses against `api/bbraft-ext.yaml`.
Validation uses the normal `IncludeResponseStatus` path; there is no broad
exception. Failure messages are field-only: request bodies, environment values,
credentials, signed URLs and decoder text are never printed. A legitimate
upload-URL response may contain its signed URL; that token is tracked
separately and never printed by CLI output or logs.

## What nodefake cannot prove

The node is `nodefake` behind the real `nodelink` transport, not a KVM guest.
The test therefore does **not** prove:

- QEMU/KVM boot, guest kernel, vsock, real disk images or real disk shrink;
- guest-absolute path semantics or real filesystem isolation;
- a real guest agent's tar extraction (the test wrapper emulates only the exact
  internal push extraction/cleanup script with a confined `os.Root`);
- real SSH reachability or a real guest sshd; the SSH/scp CLI tests use a fake
  API and a local pseudo-terminal, so they prove key management, host-key
  pinning and argv/terminal handling only;
- real network isolation, real node capacity accounting or real snapshot
  artifact storage.

Normal user commands delegate to nodefake through an explicit allowlist of the
fixture commands and keep their real remote exit status. The wrapper never
executes a CLI-generated guest-absolute script on the host: an internal push
script that does not match its exact validated form is refused, not delegated.

## Running it

Focused local compile/skip (no database, no binaries built):

```sh
go test ./internal/server -run 'TestE2ECompiledCLI|TestPhaseExitCompiledCLI' -count=1 -v
```

Full run on a test VM with PostgreSQL and KVM not
required for this fake-node test:

```sh
BBRAFT_TEST_DATABASE_URL=postgres://... \
BBRAFT_TEST_REQUIRE_ALL=1 \
go test ./internal/server -run 'TestE2ECompiledCLI|TestPhaseExitCompiledCLI' -count=1 -v
```

The test creates one throwaway
PostgreSQL schema and drops it on cleanup. It builds `cmd/bbraft-server` and
`cmd/bbraft` into temporary paths; it never installs or deploys anything.

## Repeatable KVM smoke for orchestrator integration

This is a procedure only; it is not permission to deploy, and it never uses
real inventory or host details.

1. Start the control plane roles on the target host with the documented
   `bbraft-server` flags and `BBRAFT_*` secrets from files. Wait for
   `/healthz` and a fresh node inventory row.
2. Configure one real `bbraft-node` with its token file and confirm the node
   appears in the inventory. Do not put platform API keys or object-store keys
   in the node or guest.
3. From a client with an isolated `XDG_CONFIG_HOME`, run:
   - `bbraft login --key-stdin` (no `BBRAFT_API_KEY` afterwards);
   - `bbraft new --json --type large` and parse the `ready` id;
   - `bbraft push ID . --to /home/user/target`;
   - `bbraft exec --timeout 0 --stream --json ID 'cat target/<file>'`;
   - `bbraft snapshot ID base`;
   - `bbraft new --from base --type large`;
   - `bbraft delete ID --yes --wait` and confirm the operation completes and
     the VM directory is gone;
   - `bbraft run --push . --json -- 'make check'`.
4. Confirm the durable deletion jobs, released node reservations and removed
   VM/snapshot artifacts before treating the run as clean.
5. Run the same `bbraft run --push . -- make check` for bamboo-raft and for
   parkana once the node is accepted.

The fake-node test above covers the CLI/control-plane contract. The KVM smoke
is the remaining acceptance step for real guest execution, real snapshots and
real capacity.

## Two-node end-to-end with the object store

`deploy/dev/e2e-p2.sh` is the real-node counterpart for snapshots in the
object store, node loss and moving sandboxes between nodes. Run it on one
large throwaway KVM VM (`/dev/kvm`, `/dev/vhost-vsock`, `sudo -n`, QEMU,
Postgres, `openssh-client`, the pinned `garage` binary in `PATH`) from the
repository root, on a branch whose node has object-store support, the
`bbraft_node` role's S3 variables and the `-node.vsock-cid-range` flag:

```sh
BBRAFT_TEST_DATABASE_URL=postgres://... bash deploy/dev/e2e-p2.sh
```

It builds everything and the pinned image, starts Garage (bucket and key
created by the script, the secret only in `0600` files), a fresh Postgres
database and `bbraft-server -roles all` with the object store and short
lifecycle intervals (snapshot interval 10 s, node-lost grace 60 s, reaper
5 s), then two nodes:

- **node a** is the production path of `e2e-p1.sh`: the root supervisor under
  the unit the `bbraft_node` role renders, jailed QEMU, TAP networking and SSH
  ingress. It offers one running small sandbox and two small disks, so
  capacity decides every placement in the script.
- **node b** is a plain process of the calling user in
  `-node.network-mode=user` (QEMU unjailed, no guest networking). It offers
  ten small sandboxes' worth (20 vCPU, 40960 MiB, 510 GiB), so `count 10`
  puts nine of them on b. The script kills it with `SIGKILL` and restarts it.

Node b is user-mode because two real tap nodes on one host collide on the
nft tables, the bridge, the guest subnet and the SSH ingress (per-node network
naming is a later item). Guest networking is therefore checked on node a (ssh
through the SSH ingress, and an address inside the node a guest prefix) whenever a sandbox
lands there; on node b only the data is checked. Both nodes share the host's
vsock CID space, so node b gets its own range through
`E2E_NODEB_EXTRA_FLAGS` (default `-node.vsock-cid-range 1000000-1999999`); the
build stage fails with a clear message when the node binary does not know the
flag.

Node b is sized from the host at run time: `nproc`, `MemTotal` and the free
disk, minus node a's offer (2 vCPU, 4096 MiB) and 1 GiB of memory for the
host. The node refuses an explicit capacity above the detected host times its
overcommit factor, so b gets its own `-node.cpu-overcommit`,
`-node.memory-overcommit` and `-node.disk-overcommit`, computed so the offer
fits with a 25% margin (disk: 100%, since free space shrinks as guests write)
and printed by the preflight. Node a keeps its 110 GiB offer and gets only a
disk overcommit, through the role variable `bbraft_node_disk_overcommit`,
computed from the free space under `/var/lib`. On an 8 vCPU / 16 GiB VM with
about 97 GiB free on one filesystem this gives b 4.17 / 4.71 / 10.52 and a
2.27 for disk. Offers are promises; what must be real is free space, so the
preflight refuses a host with less than 30 GiB actually free under either data
directory (a shared filesystem counts once), and also when even the ceilings
(cpu 8, memory 8, disk 20) cannot fit ten small sandboxes across both nodes,
for example on a 2 vCPU host. Overcommit is fine for this test: the guests
idle, a small idle guest touches a few hundred MiB of the 4 GiB it reserves,
and the disks are thin.

The guest prefix of node a is `10.88.0.0/16` (gateway `10.88.0.1`), set once
in `e2e-p1-node.sh` and exported as `E2E_NODE_GUEST_PREFIX` /
`E2E_NODE_GUEST_GATEWAY`; the tap check derives its expected address pattern
from it. The preflight refuses a host that holds an address inside the prefix
(the disposable VM may itself be a sandbox on a private prefix: a guest would
be handed the host's own address and SSH would reach the host), naming the
address.

Every `/api/v1` response goes through a recording proxy and is validated
against `api/bbraft-v1.yaml` by `internal/compat`, as in `e2e-p1.sh`. One
`PASS`/`FAIL` line per stage; logs are dumped redacted on failure; the
teardown deletes every sandbox, stops both nodes and Garage, drops the
database, proves nothing leaked and restores `net.ipv4.ip_forward`; `E2E PASS`
is printed only after that.

| Stage | What it proves |
|---|---|
| `write-snapshot` | a sandbox created while only node b exists (its disk is written on b) takes a file; a snapshot generation captured after the write appears within the interval |
| `node-a` | node a starts through the role with the object store and registers |
| `node-loss` | `kill -9` of node b: within the grace (plus inventory polls) the sandbox is ready on node a with the file, guest networking works there, at most one interval of writes is lost (a write right before the kill is reported, not required), the stale VM copy on b has an eviction row |
| `node-returns` | b restarts: its stale copy is deleted, no QEMU of it runs, the API shows one sandbox |
| `stop-resume-lost-disk-node` | a sandbox stopped on b whose node is then lost resumes on node a with its file (guest networking checked) |
| `stop-resume-a-to-b` | a sandbox stopped on a, with a made unable to run it (a filler sandbox takes its one running slot while b is stopped cleanly), resumes on node b with both files |
| `fork` | fork of a ready sandbox is ready, has the file, the source is unchanged and does not see the fork's writes |
| `saved-count` | the sandbox saved as `e2e-base`; creating 10 from it gives 10 ready sandboxes on both nodes, each with the file |

The image stage builds the pinned image when `images/out/<version>` is
absent. When it is present it is reused only if `images/verify.sh` passes
(manifest, sha256 and size of every artifact) and the manifest records the
pinned id, Ubuntu snapshot (no mirror override), Go and Node versions; any
other image there is refused with the reason (a published version is never
overwritten, so remove it by hand). `E2E_REUSE_IMAGE=1` forces reuse and never
builds.

Expected wall time: about 25 minutes with the image already present, about
35-45 minutes with the image build. The two node
losses dominate (each at least the 60 s grace plus up to two 30 s inventory
polls, then a restore), then ten sandboxes boot at the end.

Debugging a failed run: `E2E2_DIAG_ON_FAIL=1` makes a failing stage collect,
before the teardown, what tells where guest networking or the SSH path broke,
for the sandboxes the stage touched: `bbraft info` and the raw API view (with
`sshEndpoint`), node a's nft ruleset and the DNAT lines for the endpoint
port, its journal, the VM directory and serial console, probes run inside the
guest through exec (not ssh: kernel command line, addresses and routes,
netplan, `networkctl`, the network units, cloud-init status, authorized keys),
one `ssh -vvv` attempt with the CLI's own endpoint and key, and a fresh control
sandbox on node a when its one running slot is free. The text is printed and
saved under `$E2E_OUT/diag-<run>/`. Nothing secret is collected: every text
goes through the same redaction as the rest of the script, and cloud-init data
is only listed, never read. Without the variable nothing changes.

Self-test, no VM, server, node or network (stage order, teardown after a
failing stage, redaction, distinct names for the two node instances, node b's
capacity from the host, the pinned-image check, the diagnostics hook with its no-secret check, the guest prefix):

```sh
E2E_SELFTEST=1 bash deploy/dev/e2e-p2.sh
```

The script sources `e2e-p1.sh` as a library (`E2E_HELPERS_ONLY=1`) and the
node driver `e2e-p1-node.sh`, which gained one optional input,
`E2E_NODE_EXTRA_VARS_FILE` (a JSON file of extra role variables, here the
object-store files and node a's capacity); unset, the driver behaves as
before.

## Phase 2b end-to-end

`deploy/dev/e2e-p2b.sh` is the real-node run for lazy restore, hydration,
prefetch, cache-aware placement, the self-fence and the TLS node link. It needs
everything `e2e-p2.sh` needs plus `openssl`, on a branch whose node has the TLS
dial flags (`-server.tls`, `-server.tls-ca-file`, `-server.tls-server-name`),
`-node.self-fence-seconds`, lazy restore, and the `bbraft_node` role variables
`bbraft_node_server_tls`, `bbraft_node_server_tls_ca_file`,
`bbraft_node_server_tls_server_name` and `bbraft_node_self_fence_seconds`:

```sh
BBRAFT_TEST_DATABASE_URL=postgres://... bash deploy/dev/e2e-p2b.sh
```

The topology is the one of `e2e-p2.sh` (node a the role-rendered TAP unit, node
b a user process in user-mode networking with its own vsock CID range), with
these differences:

- **Every node dials TLS.** The run makes a throwaway CA and a server
  certificate for the node listener (`127.0.0.1` and the name
  `node-link.e2e.invalid`) with `openssl` in `$work/tls` (mode `0700`, keys
  `0600`). The server gets `-node.tls-cert-file`/`-node.tls-key-file`; node a
  gets the role variables, node b the flags. Every line of both keys joins the
  redaction list, and the directory is removed on every exit path.
- **Node b's link goes through a cuttable TCP proxy**
  (`deploy/dev/cutproxy`, built by the run). It forwards bytes untouched, so
  TLS passes through, and its control socket (`0600`, inside the work
  directory) takes `POST /cut`, `POST /restore` and `GET /status`. A cut
  forwards nothing and holds every connection open, so only the keepalive and
  the node's self-fence notice; a connection made during the cut is held, not
  dialed. A restore delivers what was held, as TCP would after a partition.
- **Short intervals:** node-lost grace 90 s, hydration poll 1 s, reaper 10 s,
  snapshot interval 20 s. The server's rule is S + 1 ≤ grace − 45 s and the
  node accepts S = 0 or 30 to 3600, so the 60 s minimum grace fits no
  self-fence. Node b runs with S = 30 (the most a 90 s grace allows is 44) and
  node a with S = 0, which the server must warn about.
- **Node b holds twenty small sandboxes** for `count-20`, with overcommit
  ceilings of 12 (cpu, memory) and 30 (disk). On an 8 vCPU / 16 GiB VM with
  about 97 GiB free this gives b 8.34 / 9.41 / 21.04. The guests idle and the
  disks are thin overlays, so this is fine for the test.

| Stage | What it proves |
|---|---|
| `preflight-p2b`, `build` | `openssl` is present; both nodes' S are values the node accepts, node b's fits the grace and node a's does not; the node binary's `-h` lists every flag above. Otherwise the stage refuses with "bbraft-node lacks `<flag>`: this script needs the integrated Phase 2b node (part A)" |
| `lazy-write` | while only node a exists, a sandbox gets 2 GiB of random data (sha256 recorded), a generation after the write and a stop; a filler takes a's one running slot |
| `node-b` | node b registers through the cut proxy; its inventory row reports `lazy_restore` true and `self_fence_seconds` 30, node a's 0. Otherwise the stage refuses the same way |
| `tls-links` | the node listener completes a TLS handshake verified with the run's CA and refuses a plaintext h2c dial, so both registered links are TLS; node b's link passes through the proxy; the server logs exactly one self-fence warning for node a and none for b |
| `lazy-resume` | the resume lands on b (a is full); right after READY, `GET` shows `hydrated: false` with a `hydration` object; the checksum is taken while still unhydrated when the timing allows (if hydration finished first, the log says so: informational); then `hydrated: true`, the same checksum, and exactly one `sandbox.hydrated` event for that restore |
| `prefetch` | a learned read order is stored for the restore source generation or the sandbox lineage; after a stop, node b's clean stop and the node-lost grace, the resume lands on a, and the server logs `restore prefetch` for that sandbox with entries > 0; b's stale copy is deleted when it returns |
| `cache-placement` | a saved snapshot whose manifest node a wrote; with b holding more free memory than a, `new` from it lands on a |
| `fence-short` | a sandbox on b; b's link cut for S + 15 s, starting right after an inventory observation; b logs `self-fence stopped VM` for it inside the cut; after the restore it runs again on b (`sandbox.fence_resumed`, once), never moved, with its file |
| `fence-partition` | a sandbox on b; the cut lasts past the grace plus a reaper round; the server moves it to a (`sandbox.moved`, not before the grace) where it is ready with its file and guest networking; b's `fenced_at_unix_ms` is earlier than the move's event time (no double run); after the restore b's copy is deleted and no QEMU of it starts on b |
| `count-20` | `count: 20` from a saved snapshot: all ready, all hydrated, one `sandbox.hydrated` event each, each with the file |
| `delete-all+leaks`, `cutproxy+tls-teardown` | `e2e-p2.sh`'s teardown and leak proof, then the cut proxy (exit 0, nothing left) and the TLS directory |

The node's fence time comes from its log, one `level=WARN` line per fenced VM:
`msg="self-fence stopped VM" sandbox_id=<id> fenced_at_unix_ms=<ms>
silent_seconds=<n>` (node b's log file; node a's unit journal).

Expected wall time with a cached image: about 50-60 minutes (two node-loss
graces, two 2 GiB restores, twenty sandboxes at the end). `E2E2_DIAG_ON_FAIL=1`,
`E2E_REUSE_IMAGE=1` and `E2E_NODEB_EXTRA_FLAGS` work as in `e2e-p2.sh`.

Self-test, without a VM, server, node, Garage, Postgres or sudo, in a few
seconds: the stage order, the preflight refusals (a node without
`-server.tls`, `lazy_restore` false, no `openssl`), the self-fence arithmetic,
the TLS material (modes, SAN, chain), the cut proxy against a loopback echo
server (start, cut, held connection, restore, stop, nothing left), the
teardown after a failing stage (diagnostics first, link restored, the
`e2e-p2.sh` teardown, then the proxy and the TLS directory), the redaction of
both keys and the API key, and the log parsers:

```sh
E2E_SELFTEST=1 bash deploy/dev/e2e-p2b.sh
```

The script sources `e2e-p2.sh` as a library (`E2E_P2_LIB=1`) and overrides
only what differs: node b's flags, node a's extra role variables, the server's
command line (the `services` stage is a copy with the TLS pair and the
intervals), the build stage's flag checks, the teardown and the failure dump.

## Phase 3 end-to-end

`deploy/dev/e2e-p3.sh` proves hosted ports, the desktop, raw ports, SSH
forwarding, guest calls, webhooks (through crashes of the server too), quotas,
health, the per-IP limit, a Vite dev server with live reload through the edge,
the edge's certificate from an ACME authority (pebble) and that a failed VM keeps
its disk, against real VMs. It took 12 minutes on a large test VM, 3 of them for
the guest image, before the `kept-disk` stage, which waits about 3 minutes for a
lost object store to fail a restore. Run it from the repository root, only on a
throwaway KVM VM:

```sh
BBRAFT_TEST_DATABASE_URL=postgres://... bash deploy/dev/e2e-p3.sh
```

It needs passwordless sudo, `/dev/kvm`, `/dev/vhost-vsock`, a Postgres role
that may create databases, `curl`, `jq`, `openssl`, `ssh`, `python3`, the
`garage` binary in `PATH`, the Go toolchain and 30 GiB free under `/var/lib`. The
guest image must be `ubuntu-24.04-v2` or newer; with an older image, or a node without
the Phase 3 features, it stops with a message saying which is missing.
`E2E_REUSE_IMAGE=1` and `E2E_BREAK=<stage>` work as in the other scripts.

Two stages need programs the VM base provides, and fail (they are not skipped)
with a message naming what is missing:

- `vite`: `BBRAFT_TEST_VITE_VERSION` and a host npm cache with that Vite
  installed under `~/vite-cache/node_modules` (`BBRAFT_TEST_VITE_CACHE` moves
  it), and `node` in the guest image.
- `acme`: `pebble` and `pebble-challtestsrv` (in `~/bin` or on `PATH`) and
  `BBRAFT_TEST_PEBBLE_DIR`, pebble's checkout with its `test/` directory.

On a VM without pebble and Vite, `deploy/dev/e2e-p3-prep.sh` installs the
pinned versions under `$HOME` (it needs the internet, `jq` and `xz`) and then
runs the command it is given with these variables set and `~/bin` on `PATH`. It
does not install `garage`, and stops if that is missing:

```sh
BBRAFT_TEST_DATABASE_URL=postgres://... bash deploy/dev/e2e-p3-prep.sh bash deploy/dev/e2e-p3.sh
```

The setup:

- **The server is five processes**, one per role: `api`, `lifecycle`,
  `nodehub`, `edge` and `webhooks`. One node, installed by the Ansible role,
  with a raw port range and a 1 s health probe interval.
- **No real domain or certificate.** The edge serves `on.example.test` on
  `127.0.0.1:8443` (`-edge.tls-mode=static`) with a certificate from a
  throwaway CA; `curl --connect-to` points every hosted name at it.
- **A webhook receiver** (`deploy/dev/webhookrecv`, built by the run) listens
  on loopback with the same CA's certificate, so the `webhooks` and `api` roles
  run with `-webhooks.allow-private-targets` and `-webhooks.ca-file`. Its path
  `/flaky` answers 500 to the first two attempts of every delivery.
- **An object store**: Garage on loopback, with a bucket and a key made for the
  run. The server and the node use it for saved snapshots and lazy restores.
- **No periodic snapshots.** `-lifecycle.snapshot-interval-seconds` is a day, so
  snapshots are cut only after a sandbox's first start, by a save and by a stop.
  The run does not cover periodic ones; `e2e-p2.sh` does.

The set-up stages (`preflight`, `build`, `image`, `helpers+baseline`,
`services`, `node`, `sandbox`) stop the run when they fail. A failing stage in
the table below is counted and the run goes on. The exit status is the number
of `FAIL` lines; `E2E PASS` is printed only when there are none and the
teardown left nothing behind.

| Stage | What it proves |
|---|---|
| `host-private` | a hosted port without its token is 401, and so is a forged token; `curl` with the access link is answered 200 without a redirect; a browser navigation to it is 302 with a `Secure`, `HttpOnly` cookie and a `Location` without the token; the cookie alone is 200 |
| `host-public` | a public port is 200 without a token |
| `host-hide` | a hidden port is the 404 page and leaves the host list |
| `rename` | `bbraft rename` changes the name and leaves the URL working; after `PATCH` of the sandbox's `subdomain` the new URL (404 before) is 200 and the old one 404 |
| `origin-rule` | a WebSocket upgrade carrying the cookie and another sandbox's `Origin` is 403; with the port's own `Origin` it passes |
| `desktop` | with the desktop never started, the first `POST /desktop?vnc=1` answers `desktop.provisioning` and later ones a URL; `bbraft desktop` returns a private URL; the noVNC page is 200 through the edge with it and 401 without the token |
| `desktop-rfb` | the desktop's WebSocket upgrades 101 with the cookie and its own `Origin`, and its first bytes are the VNC server's `RFB 003.008`; without the cookie it is 401 |
| `raw-port` | `bbraft port open` publishes an address in the node's raw range; bytes sent there from another network namespace come back; after `port close` nothing answers |
| `raw-port-udp` | the same for `--udp`: a random datagram comes back from a server in the sandbox, and nothing does after `port close --udp` |
| `forward` | `bbraft forward --remote 8000 --local 18000` reaches a server in the sandbox; Ctrl-C (SIGINT) ends it with status 0 and the local port closes |
| `forward-reverse` | with `--reverse --remote 18001 --local 18002` a process in the sandbox reaches a server on the client's loopback; Ctrl-C ends it with status 0 and the port in the sandbox closes |
| `guest-calls` | inside the sandbox, `host list`, `host <port>` and `host hide` work, and the port hosted from inside is visible outside |
| `throughput` | 1 GiB of random bytes through a hosted port, once to a service on every address and once with `--localhost` to one on loopback only (502 without the flag): the SHA-256 is the same in the sandbox and at the client. It prints MB/s for both, and for the source alone; the numbers are recorded, not judged |
| `concurrency` | 200 TCP connections to the edge are open at the same time; a server in the sandbox holds every request until all 200 are there, and each gets its own answer. While it waits for 201, none does |
| `webhooks` | a new sandbox delivers `sandbox.ready` and, after a stop, `sandbox.archived`; each signature verifies with the secret and every header arrives under both `X-Ascii-` and `X-Bbraft-` |
| `webhook-rotate` | after `bbraft webhook rotate` a new delivery verifies with the new secret and not with the old one |
| `webhook-hydrated` | a sandbox created from a saved snapshot is ready first and records `sandbox.hydrated` later, which is delivered |
| `webhook-error` | with the saved snapshot's manifest deleted from the bucket, the same create ends in `error` with the reason `snapshot_not_found`, and `sandbox.error` is delivered |
| `webhook-crash` | a delivery is refused twice with 500. The `webhooks` role is killed with `kill -9` while it waits for attempt 2, and every role while it waits for attempt 3. After the restart it arrives: the same `evt_` id on all attempts, every signature valid. The node reconnects, the running sandbox kept running, and the outage records no health event |
| `failfast` | with the node hub down, a `failFast` create is 503 `no_ready_machine` and `bbraft limits` counts no start; with it back, the same create is accepted and counted |
| `quotas` | an account with a profile of 2 starts per minute: the third create is 429 `rate_limited` with `Retry-After`, `RateLimit` and `RateLimit-Policy` that match the profile, and `bbraft limits` shows no start left |
| `health` | twice: with the agent's health port dropped by an nftables rule in the guest (`network_unreachable`), and with the guest agent stopped (`guest_agent_unreachable`), the sandbox turns `degraded` and `sandbox.degraded` is delivered; with the fault gone, `ok` and `sandbox.recovered` |
| `ip-limit` | a second `api` process with `-server.ip-rate-limit 5` answers five requests and refuses the sixth with 429 `IP_RATE_LIMIT_EXCEEDED`; `/healthz` is not counted |
| `migration-rehearsal` | the command of [Upgrading the server](deploy.md#upgrading-the-server), with the documented flags, takes an empty database to the newest migration and stops cleanly. It proves the command, not the upgrade of a filled database: `infra/test/rehearse-upgrade-test.sh` and `infra/test/rehearse-upgrade-050-test.sh` do that, on databases a 0.1.0 and a 0.5 server created |
| `vite` | in a sandbox of its own, a Vite dev server on loopback is hosted from inside with `host 5173 --localhost`: no token is 401, a browser navigation is 302 with a cookie, the page is 200 and loads `/@vite/client` (which dials the edge's port), the access link is 200 for `curl`; the HMR WebSocket (`deploy/dev/wsprobe`) is refused 401 without the cookie and upgrades 101 with the cookie, the page's own `Origin` and the client's token; an edit made inside the sandbox arrives as an `update` or `full-reload` message within 10 s; after `bbraft stop` the same URL is 503, and after `bbraft resume` and a restart of the dev server it is 200 again. Vite comes from the npm registry if the guest reaches it within 20 s, else from the host's `node_modules` pushed as one archive |
| `acme` | a second edge process on `127.0.0.1:8444` with `-edge.tls-mode=acme` gets a certificate for `*.on.example.test` from pebble by DNS-01 (`pebble-challtestsrv` serves the challenge records), within 120 s; a hosted URL answers through it, verified with pebble's root and intermediate (and not with the throwaway CA); `edge_certificates` and `acme_accounts` hold the rows with sealed keys; no private key is in the logs. Every other stage keeps the throwaway-CA edge |
| `kept-disk` | a sandbox whose VM failed is `archived` with a reason, `sandbox.archived` carries that reason, and after `bbraft resume` a file written and synced before the failure has the same SHA-256. Four failures: QEMU killed with `kill -9` (and the sandbox stays archived until it is resumed); the node stopped, every QEMU killed and the node started, which stands in for a reboot of the host; `poweroff` in the guest; and the object store cut off during a lazy restore (`hydration_failed`), where a 512 MiB file that was still only in the store is the same too |
| `validate-api-v1-live` | every `/api/v1` response of the run matches `api/bbraft-v1.yaml` |
| `secret-scan` | no API key, node or gateway token, port token, cookie, webhook or object-store secret or private key is in the server, CLI, receiver, Garage or node logs |
| `delete-all+leaks` | every sandbox is deleted, no reservation is left, and no process, link, nft table or unit remains |

## Phase 5 end-to-end

`deploy/dev/e2e-p5.sh` proves the machine id, the warm pool and memory snapshots
against real VMs (its header lists the stages and what a node of Phase 5 needs):
`BBRAFT_TEST_DATABASE_URL=postgres://... bash deploy/dev/e2e-p5.sh` on a
throwaway KVM VM, with the same variables as `e2e-p4.sh`.
