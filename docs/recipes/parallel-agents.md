# Recipe: many agents in parallel

This walkthrough runs several agents at once, in two ways: several tasks in one
sandbox, each in its own conversation and harness, and one task per copy of a
sandbox, each copy forked from the same prepared state. It takes about ten
minutes. You need the `bbraft` CLI signed in ([Get started](../get-started.md))
and an AI key for each harness you use in a [credential profile](../ai-credentials.md)
(the [first recipe](agent-on-your-repo.md) sets one up). The examples use the
codex, pi and opencode harnesses; any harness of the
[table](../ai-credentials.md#what-a-sandbox-gets) works the same way.

Which of the two to use: tasks in one sandbox share its files, its CPU and its
memory, so they suit work that reads the same checkout or touches different
files. Copies share nothing after the fork: each has its own disk, so they suit
work that changes the same files in different ways, such as trying three
solutions to one problem and keeping the best.

## 1. One sandbox, several tasks at once

Each prompt belongs to a conversation, and each conversation runs its own
harness process, so conversations do not wait for each other. A sandbox runs at
most a **cap** of them at once: three for each GiB of the sandbox's memory, and
never fewer than two. To choose another cap, set `BBRAFT_MAX_PARALLEL_CONVERSATIONS`
in the sandbox's environment. The example sets three, so that the fourth prompt
below shows what a prompt over the cap does:

```sh
id=$(bbraft new --json --env BBRAFT_MAX_PARALLEL_CONVERSATIONS=3 | jq -r 'select(.event == "ready") | .id')
bbraft agents install "$id" codex
bbraft agents install "$id" pi
bbraft agents install "$id" opencode
```

Install before you prompt: a harness that is being installed holds back the
prompts for it. The cap you set is read when the sandbox's agent server starts
and again at each run, so it holds for the first prompt too.

Now send three tasks, one conversation each (`--new`), without waiting for
their answers (`--detach` prints the prompt and conversation ids and exits).
Each line prints `queued: <promptId>` and `conversation: <id>`; keep the
conversation ids:

```sh
bbraft prompt "$id" --provider codex    --new --detach "Write a unit test for the parser."
bbraft prompt "$id" --provider pi       --new --detach "Document the public functions of the cache."
bbraft prompt "$id" --provider opencode --new --detach "Find the slowest query in the report job."
```

Follow all of them in one stream, or one conversation at a time:

```sh
bbraft events "$id" --follow
bbraft events "$id" --follow --convo "$conv_pi"
bbraft conversations "$id"
```

Every event carries its conversation, and `--convo` (repeatable) shows only the
ones you name; Ctrl-C stops following and never stops an agent. Steer one with
`bbraft steer "$id" --convo "$conv_pi" "..."`, or stop one with
`bbraft interrupt "$id" --convo "$conv_pi"`. A finished conversation shows
`no` in the RUNNING column of `bbraft conversations`, with its own transcript, and you can send it
another prompt later with `--resume`.

**Past the cap.** A fourth prompt while three conversations run is accepted, not
refused: its run stays `queued` (not `running`) and its harness starts when one of the three runs ends. The
prompts of one conversation also run one at a time, in the order they came.

```sh
bbraft prompt "$id" --provider pi --new --detach "Rename the helper in util.go."
# queued: ... ; its events begin when a slot frees
```

## 2. Fan out with copies

Prepare one sandbox with everything the copies share: the repository, the
profile's keys, the harness installed and a conversation that has read the
code. Here the repository is made in the sandbox; a real one comes from an
[environment](../environments.md) as in the first recipe:

```sh
src=$(bbraft new --json | jq -r 'select(.event == "ready") | .id')
bbraft exec "$src" -- bash -c 'mkdir -p /home/user/web && cd /home/user/web && git init -q -b main && git config user.name agent &&
  git config user.email agent@example.com && echo "# web" > README.md && git add -A && git commit -qm start'
bbraft agents install "$src" pi
bbraft prompt "$src" --provider pi --new "Read the repository and remember its layout."
conv=$(bbraft conversations "$src" --json | jq -rs ".[0].id")
```

Fork it once for each approach, and send each copy a different task. The copy
continues the prepared conversation (`--resume`), so the agent already knows the
code; ask for a branch, so that each result is easy to collect:

```sh
for n in a b; do
  copy=$(bbraft fork "$src" --wait --json | jq -r 'select(.event == "ready") | .id')
  bbraft prompt "$copy" --provider pi --resume "$conv" --detach \
    "On a new branch task-$n in /home/user/web, implement approach $n and commit it."
  echo "$n $copy" >> copies.txt
done
```

A fork is a full copy of the disk, so the copies bring the prepared
conversation, the installed harness and the repository with them, and each runs
and changes its own files. What a fork does **not** copy is the history the
server keeps: `bbraft events` of a copy starts empty and shows only what happens
in the copy, while the conversations on its disk continue.

When the copies' runs end (`bbraft events "$copy" --follow` shows it, or
`bbraft conversations "$copy"` says `no` under RUNNING), collect each result as a diff and
look at it:

```sh
while read -r n copy; do
  bbraft exec "$copy" -- git -C /home/user/web diff main..task-$n > "approach-$n.diff"
done < copies.txt
```

The source is untouched: it has no `task-*` branch and its history holds only
its own prompt. Keep the best diff (apply it with `git apply`, or fetch the
branch from the copy with `bbraft ssh`), then delete every copy:

```sh
while read -r n copy; do bbraft delete "$copy" --yes --wait; done < copies.txt
```

## 3. Stop and clean up

`bbraft interrupt "$id"` stops every conversation's running turn of a sandbox;
queued prompts stay queued, so interrupt before you delete or the next one
starts. Delete what you no longer need, the copies and the sandboxes:

```sh
bbraft interrupt "$id"
bbraft delete "$id" --yes --wait
bbraft delete "$src" --yes --wait
```

Deleting a sandbox deletes its conversations on disk; its history follows
the [retention](../data-retention.md#agent-data).
