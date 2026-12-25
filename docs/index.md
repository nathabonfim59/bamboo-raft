---
layout: home
hero:
  name: bamboo-raft
  text: Persistent Linux VMs for AI agents
  tagline: Self-hosted. Every sandbox is a jailed QEMU/KVM virtual machine that agents create, run commands in, SSH into, stop, resume and snapshot over one HTTP API and CLI.
  actions:
    - theme: brand
      text: Run a server
      link: /server
    - theme: alt
      text: HTTP API
      link: /api-reference/http/
  command: bbraft run --push . -- make check
  commandNote: A new sandbox, this directory copied in, one command run, the sandbox deleted.
features:
  - title: Real VMs
    art: vm
    details: Each sandbox is its own QEMU/KVM machine with a persistent disk, not a container. Stop frees CPU and memory; resume boots the same disk.
  - title: Jailed on the host
    art: jail
    details: Own uid, no capabilities, seccomp, private namespaces, a read-only chroot and cgroup v2 limits per VM. No VM reaches the host, its networks or another VM.
    link: /node#jailed-qemu
    linkText: How the jail works
  - title: Agents inside, keys outside
    art: agents
    details: bbraft prompt runs Claude Code, Codex, OpenCode and other coding agents in a sandbox. With the credentials proxy, they hold placeholders while your provider keys stay on the server.
    link: /integrated-agents
    linkText: Integrated agents
  - title: A desktop you can watch
    art: desktop
    details: Agents see and drive the sandbox's Linux desktop and Chromium. Open the same screen in your browser, through SSH if you have no domain.
    link: /computer-use
    linkText: Computer use
  - title: Share with your team
    art: team
    details: An organization's sandboxes count against one account. Share one with every member and take it back later. Scoped keys hold only the actions you pick, and expire.
    link: /orgs
    linkText: Organizations and roles
  - title: One API, one CLI
    art: api
    details: Commands (sync, streamed, detached with reconnect), files, signed upload and download URLs, SSH and saved snapshots over /api/v1 and the bbraft CLI. Read a snapshot's files without starting its sandbox.
    link: /cli
    linkText: CLI reference
  - title: Know what each run used
    art: usage
    details: Machine time per sandbox, API key and member, at the price you set. bbraft run ends with the cost of the run. It is a measurement; nothing is charged.
    link: /api#machine-time
    linkText: How machine time is counted
  - title: Nodes dial in
    art: nodes
    details: A KVM host runs bbraft-node, which dials the control plane. The server never connects to nodes or holds their credentials.
    link: /deploy
    linkText: Run several nodes
pathsTitle: Where do you want to start?
paths:
  - title: Use a sandbox
    details: Someone gave you an API key. Install the CLI and open a shell in your first VM.
    link: /get-started
  - title: Run a server
    details: Set up the control plane, PostgreSQL and a KVM host of your own.
    link: /server
  - title: Put agents to work
    details: Give a coding agent a VM with your repository in it, or run many side by side.
    link: /recipes/agent-on-your-repo
  - title: Build on the API
    details: Every operation and schema, generated from the OpenAPI documents.
    link: /api-reference/http/
---
