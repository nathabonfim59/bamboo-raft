# Accounts and API keys

How people get access to a bamboo-raft install today, and what that access
does and does not allow. This is the current model, kept simple on purpose:
there is no sign-up, no admin API and no roles yet.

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

- **One role.** There is no admin, read-only or operator account in the API.
  Every key can do everything for its account and nothing for any other.
- **No scoped keys.** A key cannot be limited to some sandboxes, some
  operations or a time window. Treat each key as full access to its account.
- **No teams or shared ownership.** Two people cannot both manage the same
  sandbox or see each other's lists. To work on one machine together, they
  share one account (one owner name, a key each); then both see and control
  everything in it.
- **No shared snapshot library.** Snapshots and saved names are private to
  their account. The one way across accounts is a share code: the owner runs
  `bbraft snapshot share NAME` and gives the printed `bsh_...` code to
  someone, who creates *their own* sandbox from it with `bbraft new --from
  bsh_...`. Anyone who holds the code can do that until the owner revokes it
  (`bbraft snapshot unshare`); the copy belongs to the person who made it.
- **No quotas.** Accounts are not limited per person: any account can use
  all free capacity on the nodes. Keep the number of people within what the
  nodes can hold, and use auto-stop.
- **No self-service.** People cannot create, list or rotate their own keys;
  every change goes through the admin and a server restart.
- **No per-person admin view.** The API offers no way to list accounts or
  look into another account. The admin sees the server's own data instead.

## What the admin can see

The admin is trusted with everything. With SSH to the hosts, the admin can
read PostgreSQL (every account, key digest, sandbox and snapshot record),
the nodes' data directories (every guest disk) and the object store (every
snapshot chunk). Raw API keys are not stored on the server, only their
SHA-256, but the admin generated them and has them in the inventory. Tell
people that a sandbox is private from other users, not from the admin.
