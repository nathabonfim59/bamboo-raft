# Accounts and API keys

How people get access to a bamboo-raft install today, and what that access
does and does not allow. There is no sign-up: accounts come from the server's
keys file or from an [install admin](#install-admins).

## The model

- **The admin** is whoever holds the SSH key Ansible uses for the hosts and
  the private inventory (`infra/ansible/inventory/`). The admin is not an
  account in bamboo-raft. They create and revoke access by editing the
  inventory and running the `bbraft_server` role.
- **An account** is one owner name in the server's API key list. It is
  created the first time the server starts with that owner, and it owns
  every sandbox, snapshot and SSH key created with its API keys.
- **An API key** (`bmb_...`) acts for exactly one account. One person
  normally has one account. They can hold several keys for it, for example
  one per laptop, so each can be revoked alone.

## Create an account

1. Generate a key into the inventory's secrets directory (mode 600). The
   prefix must be the server's `-auth.key-prefix`, `bmb_` unless changed:

   ```sh
   cd infra/ansible
   umask 077
   printf 'bmb_%s' "$(openssl rand -hex 32)" >inventory/secrets/api-key-alice
   ```

2. Add the key to `bbraft_server_api_keys` in the control host's
   `host_vars`. `owner` names the account and `id` names this key; ids must
   be unique across the whole list:

   ```yaml
   bbraft_server_api_keys:
     - { id: main, owner: main, key: "{{ lookup('file', bbraft_secrets + '/api-key') }}" }
     - { id: alice-laptop, owner: alice, key: "{{ lookup('file', bbraft_secrets + '/api-key-alice') }}" }
   ```

3. Apply it. The role rewrites `/etc/bbraft-server/api-keys.json` and
   restarts the server, which creates the `alice` account on start:

   ```sh
   ansible-playbook site.yml --tags bbraft_server --check --diff
   ansible-playbook site.yml --tags bbraft_server
   ```

4. Hand the API URL and the key to the person, the key over a private
   channel, never in a chat history or a ticket. Point them at
   [Get started](get-started.md): they install the CLI and run
   `bbraft login`, which asks for both.

   They also need to reach the API and the nodes' SSH range on the tailnet:
   see [Tailnet policy](../infra/README.md#tailnet-policy).

**Owner names are permanent.** The server maps each owner name to a durable
account the first time it sees it. Renaming `alice` to `alice2` in the list
creates a new, empty account; the old one keeps its sandboxes and
snapshots, which are then unreachable until a key with the old name returns.

## Install admins

An install admin is an account that may create and suspend accounts through the
API. Name them in `-auth.admin-accounts`
(`BBRAFT_AUTH_ADMIN_ACCOUNTS`), a comma list of account names that is empty by
default; [the server](server.md#install-admins) makes the database agree with it
at every start. The name must be an account that exists, such as the `owner` of
a key in the keys file.

| Operation | What it does |
|---|---|
| `POST /api/bbraft/admin/accounts` `{name}` | makes an account and its first key, shown once |
| `GET /api/bbraft/admin/accounts` | lists accounts and organizations |
| `POST /api/bbraft/admin/accounts/{account}/suspend` | suspends an account or an organization |
| `POST /api/bbraft/admin/accounts/{account}/unsuspend` | lifts the suspension |

They need an install admin's key with `account.admin` that is limited to no
sandbox or environment; anything else is `403`, and an organization key is
always refused. `{account}` is an account id, a `team_` id or an account name.
An account name is unique (`409 name_taken`) and follows the rules of an
organization's name.

**Suspension.** Every later request of a suspended account's keys is
`403 org_suspended`, as is every request that names a suspended organization
(except a member [leaving it](orgs.md#members-and-invites)), and open streams
end within 15 seconds. Guest calls from its sandboxes are
refused too. Nothing is deleted and running sandboxes keep running until they
stop on their own.

What it closes on the sandboxes that keep running:

- **Hosted ports** stop answering.
- **Raw ports** are taken back from the nodes, and published again when the
  suspension is lifted, possibly on another public port. A job does both, and it
  is repeated while a node does not answer.
- **A suspended person's SSH keys** are removed from the sandboxes of
  organizations ([SSH keys follow access](orgs.md#ssh-keys-follow-access)).
  Lifting the suspension does not put them back.
- **SSH into the account's own sandboxes is closed**, and so is SSH into
  those of a suspended organization, whoever made them. The sessions that are
  open end at their next packet, and a new login is refused. The node keeps
  SSH closed over stops, starts and its own restarts. A sandbox that starts
  while its account is suspended, on its node or on another, has SSH closed
  before anyone can log in. Lifting the suspension opens it again: at once on
  the running sandboxes, and at the next start on the stopped ones. A
  suspended member of an organization does not close SSH into the
  organization's sandboxes; their own keys leave them, as above.
  On a node that cannot close SSH (one that is older than this), SSH stays
  open, and the server logs a warning that names the sandbox and the node.
  Stop the sandboxes to close it there.

An install admin cannot be suspended: take them out of the
list first.

### Policies

A policy allows or denies one feature. An install admin sets it for the whole
install, for an organization or for a person:

```sh
bbraft policy set ssh_forwarding deny                              # everybody
bbraft policy set ssh_forwarding allow --account team_0190c3a4-1b2c-7d3e-8f40-000000000001
bbraft policy set ssh_forwarding deny --account alice
bbraft policy set ssh_forwarding inherit --account alice           # take it away
bbraft policy list
```

The narrowest setting there is decides: the person's own, then that of the
organization whose sandbox it is, then the install's. So an allowed person may
use the feature in the sandboxes of a denied organization too. Without any setting
a feature is allowed.

| Operation | What it does |
|---|---|
| `GET /api/bbraft/admin/policies` | lists the features and their settings |
| `PUT /api/bbraft/admin/policies/{feature}` `{policy}` | sets the install's: `allow`, `deny` or `inherit` |
| `PUT /api/bbraft/admin/policies/{feature}/accounts/{account}` `{policy}` | sets a person's or an organization's |
| `GET /api/bbraft/sandboxes/{sandboxId}/policies` | what the caller may use with a sandbox, and which setting says so; for anybody who may use the sandbox |

**`ssh_forwarding`** is port forwarding over SSH: `bbraft forward`,
`bbraft desktop --forward`, `bbraft browser --forward`, and `ssh -L`, `-R` and
`-D`. SSH itself, `scp` and hosted ports go on.

- A denied person's key is added with `no-port-forwarding`, so the sandbox's SSH
  server refuses their forwards.
- Denying takes the keys that allow forwarding off the running sandboxes at once,
  and off a stopped one at its next start. `bbraft ssh` adds the key again by
  itself; somebody who uses plain `ssh` runs it once.
- After allowing it again, a key forwards once it was added again.
- A session that is open, and its forwards, go on until it closes or the sandbox
  stops.
- A sandbox whose guest agent is older than this cannot refuse forwarding. A denied
  person's key is then not kept (`403 forbidden`): make the sandbox from a newer
  image.

**`quick_tunnels`** is opening [Cloudflare quick tunnels](cli.md#quick-tunnels),
which give a port a public address. Denying it refuses new ones (`403 forbidden`)
and ends those that run. A sandbox that is stopped and later resumed from its
memory can have its tunnel back for a moment, until the server ends it.

A policy is a rule for how people connect, not a wall around the sandbox. Whoever has a
shell in a sandbox can carry data through it by other means, or edit
`~/.ssh/authorized_keys`, or run a tunnel program of their own.

## Revoke a key

Remove its entry from `bbraft_server_api_keys` and run the role again. After
the restart that key gets `401`. The account and everything it owns stay:
running sandboxes keep running (and keep taking node capacity) until they
auto-stop, and nothing is deleted. To remove a person's machines, delete
them with their key before you revoke it, or keep one key for the account
until the cleanup is done.

To rotate a key, add the new key under a new `id`, apply, let the person
switch, then remove the old entry and apply again.

## What every account can do

Every key has the same rights over its own account: create, start, stop,
resume and delete sandboxes, run commands, read and write files, add SSH
keys, take and restore snapshots, save names and create share codes.

**Nobody sees anybody else's machines.** Sandboxes, snapshots, saved names,
share codes and SSH keys are scoped to the account. A request for another
account's sandbox answers the same `404` as a sandbox that does not exist,
and `list` shows only the caller's. A sandbox's sshd takes only public keys,
and a key reaches it only through the owning account's API.

## Limitations of the current model

- **One install role.** Apart from the [install admins](#install-admins), no
  account can act for another. A key of the keys file can do everything for its
  account; [scoped keys](api-keys.md) limit what a key can do.
- **Teams are [organizations](orgs.md).** Without one, two people cannot both
  manage the same sandbox or see each other's lists.
- **No shared snapshot library.** Snapshots and saved names are private to
  their account. The one way across accounts is a share code: the owner runs
  `bbraft snapshot share NAME` and gives the printed `bsh_...` code to
  someone, who creates *their own* sandbox from it with `bbraft new --from
  bsh_...`. Anyone who holds the code can do that until the owner revokes it
  (`bbraft snapshot unshare`); the copy belongs to the person who made it.
- **No quotas.** Accounts are not limited per person: any account can use
  all free capacity on the nodes. Keep the number of people within what the
  nodes can hold, and use auto-stop.
- **Keys of the keys file** change through the admin and a server restart;
  keys made through the API are [self-service](api-keys.md).
- **No per-person admin view.** An install admin can list accounts, not look
  into one.

## What the admin can see

The admin is trusted with everything. With SSH to the hosts, the admin can
read PostgreSQL (every account, key digest, sandbox and snapshot record),
the nodes' data directories (every guest disk) and the object store (every
snapshot chunk). Raw API keys are not stored on the server, only their
SHA-256, but the admin generated them and has them in the inventory. Tell
people that a sandbox is private from other users, not from the admin.
