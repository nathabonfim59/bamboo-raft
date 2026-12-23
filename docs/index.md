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
      icon: api
  command: bbraft run --push . -- make check
  commandNote: A new sandbox, this directory copied in, one command run, the sandbox deleted.
features:
  - title: Real VMs
    icon: sandbox
    details: Each sandbox is its own QEMU/KVM machine with a persistent disk, not a container. Stop frees CPU and memory; resume boots the same disk.
  - title: Jailed on the host
    icon: key
    details: Own uid, no capabilities, seccomp, private namespaces, a read-only chroot and cgroup v2 limits per VM. No VM reaches the host, its networks or another VM.
  - title: One API, one CLI
    icon: terminal
    details: Commands (sync, streamed, detached with reconnect), files, signed upload and download URLs, SSH and saved snapshots over /api/v1 and the bbraft CLI.
  - title: Agents inside
    icon: terminal
    details: Run Claude Code, Codex, OpenCode and other coding agents in a sandbox with bbraft prompt. Provider keys stay out of the VM, and the agent has a desktop and browser it can see and drive.
  - title: Scoped keys
    icon: key
    details: Keys that hold only some actions, are limited to some sandboxes and expire, made through the API or bbraft api-key.
  - title: Nodes dial in
    icon: nodes
    details: A KVM host runs bbraft-node, which dials the control plane. The server never connects to nodes or holds their credentials.
---
