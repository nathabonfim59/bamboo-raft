# Get started

For someone who was just given access to a bamboo-raft install: from nothing
to a shell in your first sandbox in a few minutes. A sandbox is a Linux
virtual machine of your own that keeps its disk when it stops, so you can
come back to it later.

## What you need from your admin

- **The API URL**, for example `https://bbraft.example.ts.net`.
- **An API key** (`bmb_...`). Keep it like a password: anyone with it acts as
  you. Your admin should send it over a private channel.
- **Access to the tailnet** the install runs on, if it runs on one (most
  do): an invitation to the Tailscale network, then Tailscale installed and
  signed in on your machine.

Your sandboxes are yours: other users cannot see or reach them. The admin
runs the hosts and can see everything on them. See
[Accounts and API keys](accounts.md) for what an account can do.

## 1. Install the CLI

Linux and macOS:

```sh
curl -fsSL https://github.com/nathabonfim59/bamboo-raft/releases/latest/download/install.sh | sh
```

Windows (PowerShell):

```powershell
irm https://github.com/nathabonfim59/bamboo-raft/releases/latest/download/install.ps1 | iex
```

On Linux and macOS it lands in `~/.local/bin`; if the installer says that
directory is not in your PATH, add it as it shows. On Windows, open a new
terminal afterwards. Other ways to install:
[Install the CLI](../README.md#install-the-cli).

## 2. Sign in

```text
$ bbraft login
Sign in to bamboo-raft with the API URL and API key (bmb_...) your admin gave you.
API URL [http://127.0.0.1:7700]: https://bbraft.example.ts.net
API key (not shown):
logged in as alice (https://bbraft.example.ts.net)
```

Paste the key at the second question; nothing appears as you type, which is
on purpose. The CLI checks both with the server before it saves them, so a
wrong URL or key is caught here:

- **`cannot reach ...`**: check the URL, and that Tailscale is up on this
  machine (`tailscale status`). If the name ends in `.ts.net` and `curl` can
  reach it but `bbraft` cannot, see
  [Tailnet names](cli.md#tailnet-names-and-the-static-binary).
- **`refused this API key`**: the key is wrong or was revoked; ask your
  admin.

## 3. Your first sandbox

```sh
bbraft new --name first     # waits, then prints: ready bx_...
bbraft list                 # your sandboxes
bbraft ssh bx_...           # a shell inside it
```

`bbraft ssh` needs the OpenSSH client (`ssh`), which macOS, Windows 10 and
later, and most Linux desktops have. The CLI makes its own SSH key the first
time and installs it in the sandbox for you.

Without a shell:

```sh
bbraft exec bx_... -- uname -a          # run one command
bbraft push bx_... ./myproject          # copy a directory in
bbraft scp bx_...:/etc/os-release .     # copy a file out
```

`bbraft new --type large` asks for a bigger machine: `small` (2 CPUs,
4 GiB), `default` (4 CPUs, 8 GiB), `large` (8 CPUs, 16 GiB) or `xlarge`
(16 CPUs, 32 GiB).

## 4. Stop, resume, clean up

A sandbox **stops by itself** after an hour (`--ttl SECONDS` on `new`
changes that; `bbraft extend ID --hours 4` gives a running one more time).
Stopping keeps its disk and frees the node for others:

```sh
bbraft stop bx_...          # stop now; the disk is kept
bbraft resume bx_...        # boot it again, files as you left them
bbraft delete bx_...        # remove it and its disk for good
```

Stop or delete what you are not using: every running sandbox takes memory
and CPU that the other users of the install share.

## 5. Snapshots

If your install has an object store (ask your admin), you can save a
sandbox's state and start new sandboxes from it:

```sh
bbraft snapshot bx_... base         # save the sandbox's state as "base"
bbraft new --from base              # a new sandbox from that state
bbraft snapshot share base          # a bsh_... code someone else can start from
```

## Next

- `bbraft --help`, and `bbraft <command> --help` for each command.
- [CLI reference](cli.md): every command, JSON output for scripts and agents,
  exit codes.
- [Accounts and API keys](accounts.md): what your key can and cannot do.
