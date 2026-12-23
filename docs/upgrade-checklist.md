# Upgrade checklist: 0.3.1 to 0.5.0

For one control host with its node, installed from 0.3.1 with the Ansible roles.
[Upgrading from 0.3.1](deploy.md#upgrading-from-the-previous-release) explains the steps; this page is the list to
work through. Steps 2 to 10 say what you must see to go on (**GO**). If you see anything else, stop,
and do what the step says after **STOP**.

**The numbers.** 0.3.1's database is at migration **13**; 0.5.0's is at **70** (the files from 54 to
69 do not exist, on purpose). The rehearsal takes `--from 13 --to 70`. An install from 0.1.0 (migration
6) follows the same steps with `--from 6`; where a step below says 0.3.1, read 0.1.0, and read
[Upgrading from the first release](deploy.md#upgrading-from-the-first-release) for what 0.1.0 lacks.

**What is new for an upgrading install**, before you start:

- **PostgreSQL needs room for more connections.** Set `postgres_max_connections: 300` or more
  (the role's default is 200, which is not enough on large hosts that run every role), and apply it
  with `ansible-playbook site.yml --tags postgres`: it restarts PostgreSQL. A PostgreSQL left at its
  own 100 is refused by the new `bbraft_server` role: it counts the connections of the roles it
  enables and **fails the play before it installs anything** when PostgreSQL allows fewer. Step 6
  does it. The check reads `max_connections` with `psql` on the control host, so `psql` must be
  installed there ([connections](deploy.md#connections-to-postgresql)).
- **A new guest image**, `ubuntu-24.04-v6`: build it, add it to `bbraft_node_images` next to the old
  one and name the default in `bbraft_node_default_image` ([the deploy guide](deploy.md#upgrading-from-the-previous-release)).
- **Every other new variable has a default and needs no change**, and the new parts (TLS on the node
  link, the edge, raw ports, the credentials proxy, memory snapshots, the warm pool, the log sink)
  stay off until you set them. [The list](deploy.md#new-settings-since-the-previous-release) says what each one is.
- **The `bbraft_server_roles` default `all` now also runs the command-output collector (`logs`)**
  in the same process. It needs nothing of you, and it adds connections: they are in the count above.
- **Encrypted swap is a role default** (`swap_encrypt: true`), but the `swap` role is part of the
  host baseline, which the tagged runs below do not touch. Nothing changes on the host until you
  run it ([Encrypted swap](../infra/README.md#encrypted-swap)).

The commands use the roles' names: database and user `bbraft`, service `bbraft-server`, files in
`/etc/bbraft-server`. They run as root on the control host, unless they start with
`ansible-playbook`, which runs on your machine.

## Days before: the rehearsal

`infra/rehearse-upgrade.sh` restores a dump of your database into a second one, lets the new server
migrate that copy, and compares all old data before and after. It only reads the live database,
which can stay in use.

1. **Build** the new binaries and the guest image, and copy the new server and the script to the
   host, next to the running ones:

   ```sh
   scp bin/bbraft-server root@control.example.com:/root/bbraft-server.new
   scp infra/rehearse-upgrade.sh root@control.example.com:/root/
   ```

2. **Rehearse.** `--from` is the number the live database is at (`13` on 0.3.1), `--to` the highest
   number in `internal/db/migrations/` of the version you built (`70`):

   ```sh
   /root/rehearse-upgrade.sh --server-binary /root/bbraft-server.new --from 13 --to 70
   ```

   **GO** when the last line starts with `PASS`. Note how many seconds it took in all: step 8 does the
   same while the server is down.
   **STOP** on `FAIL`, `REFUSED` or `STOP`: keep 0.3.1 running and read
   [what the results mean](#what-the-results-mean).

3. **Preview the roles:**
   `ansible-playbook site.yml --tags postgres,bbraft_server,bbraft_node --check --diff`.
   **GO** when the only changes are the ones you expect: the PostgreSQL drop-in, the new unit
   flags, the new image. The edge, raw ports, memory snapshots, the warm pool and the log sink
   stay off.

## Right before

4. **Tell the users, and empty the host as far as you can.** Until step 9 is done, a virtual machine
   that fails is deleted with its disk. List the sandboxes and keep the list:

   ```sh
   sudo -u postgres psql -d bbraft -c "SELECT id, name, state FROM sandboxes WHERE deleted_at IS NULL ORDER BY id" > /root/sandboxes-before.txt
   ```

   **GO** when every sandbox that must not be lost is `archived`.

5. **Save what the way back needs.** The role overwrites all of it:

   ```sh
   umask 077
   mkdir /root/before-upgrade
   cp -a /usr/local/bin/bbraft-server /etc/systemd/system/bbraft-server.service /root/before-upgrade/
   cp -a /etc/bbraft-server /root/before-upgrade/config
   ```

   **GO** when `ls /root/before-upgrade` shows `bbraft-server`, `bbraft-server.service` and `config`, and
   `cmp /usr/local/bin/bbraft-server /root/before-upgrade/bbraft-server` prints nothing. The directory
   holds the master key and the database URL: delete it when the upgrade is over.

## The server

6. **Stop the server, and raise PostgreSQL's limit.** The outage begins. Virtual machines keep
   running. Put `postgres_max_connections: 300` (or more) into the inventory, then:

   ```sh
   systemctl stop bbraft-server
   ansible-playbook site.yml --tags postgres
   sudo -u postgres psql -At -c "SHOW max_connections"
   ```

   **GO** when the answer is `300` or more. The role restarts PostgreSQL. **STOP** when it is lower
   or the playbook failed: `systemctl start bbraft-server` brings 0.3.1 back, nothing else has
   changed (a higher limit does it no harm). With many CPUs or several server processes, take the
   figure from [Database connections](server.md#database-connections) plus 3 and whatever else
   connects: 300 is a floor, not a calculation.

7. **Take the final dump:**

   ```sh
   umask 077
   sudo -u postgres pg_dump -Fc bbraft > /root/bbraft-before-upgrade.dump
   ```

   **GO** when the command ends without an error. **STOP** otherwise: `systemctl start bbraft-server`
   brings 0.3.1 back, nothing has changed.

8. **Rehearse that dump.** It is what the way back depends on, and this shows that it restores. Set
   the time limit, in seconds, to what you accept as additional outage, well above the time step 2
   took:

   ```sh
   /root/rehearse-upgrade.sh --server-binary /root/bbraft-server.new --from 13 --to 70 \
     --dump /root/bbraft-before-upgrade.dump --time-limit 600
   ```

   **GO** on `PASS`. **STOP** on anything else, also when the time limit ended it:
   `systemctl start bbraft-server` brings 0.3.1 back, nothing has changed.

9. **Upgrade the server:** `ansible-playbook site.yml --tags bbraft_server`. Then:

   ```sh
   systemctl is-active bbraft-server
   sudo -u postgres psql -At -d bbraft -c "SELECT max(version_id) FROM goose_db_version WHERE is_applied"
   ```

   **GO** when they answer `active` and `70`. **STOP** otherwise: take the [way back](#the-way-back).

**This is the last point to go back.** The next step changes the node.

## The node

10. **Upgrade the node:** `ansible-playbook site.yml --tags bbraft_node`, always with the tag: without
    it the host can reboot. Then read `journalctl -u bbraft-node`.

    **GO** when it shows `node: manager ready` with the number of virtual machines you expect, then
    `bbraft-node ready`, and no line says `failed verification`. **STOP** otherwise, and fix it
    forward: read the log, correct the cause, start the node again. Its virtual machines keep
    running meanwhile, and the server leaves them alone. Don't install the old node again: an
    older node cannot take over a VM booted by this one
    ([Rolling back](node.md#rolling-back)).

## Afterwards

11. **Compare the sandboxes** after two minutes: run the query of step 4 again, into another file, and
    `diff` the two. A sandbox that was running and is now `archived` was not taken over. It kept its
    disk; resume it.
12. **Try it:** `bbraft exec ID -- true` in a sandbox that kept running, `bbraft resume ID` of one you
    stopped, and a new sandbox.
13. **Clean up** after a few days: `/root/before-upgrade`, `/root/bbraft-before-upgrade.dump`,
    `/root/sandboxes-before.txt`, `/root/bbraft-server.new` and `/root/rehearse-upgrade.sh`.

Sandboxes made before the upgrade keep their old image: they have no agent server, desktop or `bbraft prompt`; create new ones. The object store, the edge, raw ports, TLS on the node link, the credentials proxy, memory snapshots, the warm pool and the log sink are not part of the upgrade. Turn them on
later, one at a time: [Turning on new parts afterwards](deploy.md#turning-on-new-parts-afterwards).

## The way back

Only from step 9, before the node is upgraded. The higher `max_connections` can stay. What was done in sandboxes or through the API after the
new server started is not in the dump.

```sh
systemctl stop bbraft-server
sudo -u postgres createdb -O bbraft bbraft_before
sudo -u postgres pg_restore --exit-on-error -d bbraft_before < /root/bbraft-before-upgrade.dump
install -m 0755 /root/before-upgrade/bbraft-server /usr/local/bin/bbraft-server
cp -a /root/before-upgrade/bbraft-server.service /etc/systemd/system/
cp -a /root/before-upgrade/config/. /etc/bbraft-server/
```

Then change the database name at the end of the URL in `/etc/bbraft-server/database-url` to
`bbraft_before`, and run `systemctl daemon-reload` and `systemctl start bbraft-server`. Keep the migrated
database `bbraft` until you know what went wrong.

Step 8 shows that your dump restores. These commands, with a 0.3.1 server starting on the restored
database, were tried with made-up rows only: an old server has no role that is safe to start on a copy of yours.

## What the results mean

| last line | exit code | meaning |
|---|---|---|
| `PASS` | 0 | every check passed |
| `FAIL` | 1 | a check failed; the lines that start with `FAIL` say which |
| `REFUSED` | 2 | something is not as the script needs it; the line says what |
| `STOP` | 3 | the time limit was reached, or you interrupted it |

After each of them the copy, its role and its files are gone, and the live database is as it was. When
something could not be removed, the script names it. Ending the script can take another minute.

- **The dump is one consistent snapshot** of the moment it began. What the live server writes
  afterwards is not in it, so the rehearsal of step 2 says nothing about later rows. Step 8 covers
  them.
- **`a new role can change the live database`.** The copy belongs to a PostgreSQL role made for the
  rehearsal. It has no rights in the live database, so a mistake could not change it. Before
  PostgreSQL 15, and in a database brought over from there, every role may create tables in the
  schema `public`. The script refuses then, and does not change rights in a live database. Whether
  to run `REVOKE CREATE ON SCHEMA public FROM PUBLIC` there is your decision: bamboo-raft does not
  need that right, but another program with a role of its own in this database might.
- **`master_key_mismatch`:** the key in `--master-key` is not the one this database was set up with. The
  new server would not start either.
- **`migration N failed (SQLSTATE ...)`:** the full error is in PostgreSQL's log. It is not printed,
  because it can quote rows.
- **An old column changed, or rows are missing:** none of the migrations should do that. Don't upgrade,
  and report it.

**What the rehearsal does not show:** it starts only the `edge` role, because every other role would
act on the sandboxes the copy lists. What those do with your data after the upgrade, and whether the new
node takes over virtual machines of a 0.3.1 node, is not rehearsed.
