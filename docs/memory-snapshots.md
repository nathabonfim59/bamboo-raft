# Memory snapshots

A **memory snapshot** is the sandbox's RAM, kept with its disk at a stop. The
next resume of that sandbox, on the same node, loads it and continues where the
guest was: the same processes, the same open files, no boot. It is **off by
default**, in two ways: the server's setting is off, and every stop asks for the
memory explicitly. A stop by the auto-stop timer, a node drain or a self-fence,
and a plain `stop`, never keep memory.

A memory snapshot is a secret, whole. It holds every environment variable,
secret file and token the guest had, and every key its programs held, and it
cannot be cleaned. So it gets the narrowest use that is still useful: **one
sandbox, one node, one resume**. It is encrypted with a random key of its own;
the key is kept in the database, sealed with the install's master key, and
deleting that row makes the file unreadable even while the node is offline.

## Use it

```sh
bbraft stop --memory ID          # stop and keep the memory; prints the size and expiry, or the reason it was not kept
bbraft resume ID                 # uses the memory when it can, otherwise boots the disk
bbraft resume --from-disk ID     # erases the memory first, so the resume boots the disk
```

The same through the API, all under `/api/bbraft` (see
[Memory snapshots in the API notes](api.md#memory-snapshots) for the shapes):

| call | does |
|---|---|
| `POST /api/bbraft/sandboxes/{id}/suspend` | the v1 stop, with the memory kept |
| `GET /api/bbraft/sandboxes/{id}/memory` | the snapshot (state, size, expiry), how the last resume started, why a snapshot was not kept or not used, and the suspended commands |
| `DELETE /api/bbraft/sandboxes/{id}/memory` | erases it now |

The v1 resume is unchanged: it uses a usable snapshot by itself.

A suspend is refused with `409` before anything stops when the server will never
keep memory: `memory_snapshots_disabled` (the setting is off) or
`memory_not_allowed` (the account has zero data retention, or the sandbox was
created with snapshots off). A suspend of a sandbox that is not running does
not keep anything; it records the reason `not_running`. Everything the server
cannot know beforehand does not fail the stop: the sandbox stops with its disk
only, and `GET .../memory` says why.

## The rules

- **Same sandbox.** A memory snapshot belongs to the sandbox that made it, and
  any API key of its owner may resume it.
- **Same node.** It never leaves the node that wrote it.
- **Used once.** The node unlinks the file before it loads it, so no
  crash can load it twice. The server deletes the key row right after the
  node reports the resumed VM ready. A second resume boots the disk. If a
  resume fails at any step, the snapshot is erased and the sandbox boots from
  its disk; the RAM is lost, the disk is untouched.
- **One key, one file.** A key seals one file, so every suspend request that
  may reach a node carries a memory id and a key of its own. A suspend that
  is retried after its request went out asks the node first: a stopped VM is
  that request's result (kept or not); a VM that was not stopped gets a new
  id and a new key, and the old id is dropped. A retry that arrives while the
  node is still saving the first request's RAM waits for that save and then
  drops it: that snapshot is lost and the next resume boots the disk
  (`not_kept`). Losing a snapshot is preferred to sealing two files with one
  key.
- **RAM and disk belong together.** Loading RAM over a disk that changed since
  would destroy the disk, so the snapshot records the disk it was made with and
  is refused (and erased) when the disk is not that one.
- **Every other resume boots the disk.** The refusal is recorded and read
  from `GET .../memory` as `refused`. A resume boots the disk, with the reason
  in the brackets, when:

| what happened | recorded reason |
|---|---|
| the resume changes the machine type or size | `resources` |
| the environment pin changed, the env changed, or the resume uses `--no-env` | `environment` |
| the resume runs on another node | `elsewhere` |
| the snapshot expired (it is refused at the resume even when the reaper has not run yet) | `expired` |
| the account turned on zero data retention (read again at the resume), or the sandbox has `snapshots: false` | `not_allowed` |
| the server's setting is off | `disabled` |
| somebody else than the person who suspended the sandbox resumes it (in an [organization](orgs.md#sharing-a-sandbox-and-taking-it-back)) | `other_person` |
| the node's memory key, QEMU, CPU model or machine type changed since | `version` |
| the node does not have the file, the disk changed, the file failed authentication, or QEMU could not load it | `missing`, `epoch`, `corrupt`, `load_failed` |
| the suspend or the load did not finish, or the node restarted during a load | `interrupted` |

The full list of reasons, with where each can happen, is in
[the API notes](api.md#reasons). A node that cannot keep memory at all
(no feature, an old node, a disk or budget that is full, a guest that uses
nested KVM, a disk still hydrating) stops the sandbox normally and says why.

## What a fork gets

A fork gets **the disk and nothing else**, as every fork does. The snapshot's
RAM is never copied to a fork, a saved snapshot, a share code or another
sandbox. A fork from RAM would be two guests with the same SSH session keys,
tokens, random state in programs and open database sessions; the kernel can be
reseeded, but programs cannot be told reliably that they were copied, and a
scrub of RAM is not real. A fork also gets a machine id and hostname of its own.

## What erases a snapshot

"Erase" means: delete the key row first (from then on the file cannot be read),
then ask the node to delete the file. Each erase records a reason, shown by
`GET .../memory`.

| event | reason |
|---|---|
| the owner calls `DELETE .../memory`, or resumes with `--from-disk` | `erased` |
| the sandbox is deleted (the deletion has a `memory` step, [proved](data-retention.md#what-a-delete-erases)) | `deleted` |
| an environment the memory had, any version of it, is deleted | `environment_deleted` |
| a git credential of the account is deleted and the sandbox had git access | `git_credential_deleted` |
| `upgrade` moves the stopped sandbox to another environment version | `environment` |
| zero data retention is turned on | `not_allowed` |
| an organization's sandbox is shared or made private | `sharing_changed` |
| the snapshot's expiry passes (`-lifecycle.memory-expiry`, capped by the server's stopped-sandbox retention and, with an object store, its data retention), or the stopped sandbox's data expires | `expired` |
| the stopped sandbox's disk leaves its node (disk pressure, rebalance) | `evicted` |
| the sandbox is moved to another node after its node was lost | `elsewhere` |
| the snapshot's node is forgotten | `node_gone` |
| the node reports memory snapshots off and holds none (budget 0 erased them) | `node_disabled` |
| the node reports another memory key, or no longer holds the snapshot, or a suspend or resume did not finish | `version`, `interrupted` |
| a node start finds that its QEMU, CPU model or machine settings changed | `version` |

Changing an environment does not erase: a sandbox keeps its version until
`upgrade`. A running sandbox keeps what it has when its environment is deleted,
as before. The cost of these strict rules is, at worst, a disk boot and the loss
of what was only in RAM.

## What it cannot protect

Say these plainly to your users:

1. **Whoever has root on the node sees everything**, while the guest runs and
   while a snapshot is written or loaded. This is true of every sandbox.
2. **Backups.** A backup of PostgreSQL holds the sealed key until the backup
   itself expires. With the install's master key and the file from the node's
   disk it could open the snapshot. See
   [Data retention](data-retention.md).
3. **Old disk blocks.** An SSD may keep the blocks of a deleted file. They are
   ciphertext, and the key is gone.
4. **A withdrawn secret still works elsewhere.** Erasing a snapshot does not
   revoke a token at its provider; revoke it there.
5. **We cannot tell which secrets are inside**, so we cannot show a list.
6. **The size of the file shows about how much RAM was in use.**
7. **Programs notice.** Connections are gone (the guest's network address
   changes), the clock jumped, and locks or leases held elsewhere may have
   expired. SSH sessions, the desktop and port forwards end and must be
   reconnected. The clock is set before anything runs.

A resume from memory does not run the environment's clones or setup scripts
again: the programs they started are still running.

## Suspended commands

A detached command that was running at the memory stop keeps running after a
memory resume, with its output continuing from the same offset: no gap, no
repeat. While the snapshot exists the command shows `running` in `/api/v1`
(history and process status; the closed status list has no other value), and
`GET .../memory` lists it under `suspendedCommands`. It is not counted lost
while the snapshot exists. When the snapshot is erased, or the resume boots the
disk, the command ends `LOST` as after any stop, with the usual margin counted
from the erase. A command that went through two memory suspends in a row is
counted lost at the first (conservative, for now). A streamed or synchronous
command ends `LOST` at the stop, as always.

## Settings

| flag | environment | default | |
|---|---|---|---|
| `-lifecycle.memory-snapshots` | `BBRAFT_LIFECYCLE_MEMORY_SNAPSHOTS` | off | turns the feature on |
| `-lifecycle.memory-expiry` | `BBRAFT_LIFECYCLE_MEMORY_EXPIRY` | `72h` | how long a kept snapshot waits for its resume; longer than zero; never longer than the server's stopped-sandbox retention and, with an object store, its data retention |

With Ansible, `bbraft_server_lifecycle_memory_snapshots` and
`bbraft_server_lifecycle_memory_expiry`
([role README](../infra/ansible/roles/bbraft_server/README.md)). The node needs
the feature as well; a node without it stops the sandbox normally and records
`unsupported`.

## Measured resume times

Resume time follows the RAM the guest has really used, not the size of its
type. These are the figures the end-to-end stage `p5-memory-resume` records:
a `small` guest, timed from the resume request until the v1 API first says
the sandbox is ready. They were measured on a test machine with nested KVM (a
VM inside a cloud VM, 8 vCPUs), in two runs.

| guest RAM in use | snapshot file | memory resume | disk boot of the same sandbox |
|---|---|---|---|
| 313 MiB | 118 MiB | 1.29 s | 6.0 s |
| 315 MiB | 129 MiB | 1.42 s | 6.0 s |

**The design's goal, a memory resume under 1 s with at most 512 MiB in use, is
not met on nested KVM.** It has not been measured on bare metal yet. Where the
1.29 s went:

| step | time |
|---|---|
| the API accepts the resume (202) | 20 ms |
| the lifecycle role takes the job and prepares the resume, until the node's first step (its network) | about 300 ms |
| the node: start QEMU, load the snapshot, the guest's own resume step, open the network | about 940 ms |
| the job is done until the API's answer says ready (the test polls every 50 ms) | about 40 ms |

A memory resume is still more than four times faster than booting the disk.
