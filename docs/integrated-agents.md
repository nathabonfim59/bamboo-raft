# Integrated agents

Every sandbox can run agent harnesses (Claude Code, Codex, opencode, pi,
Prime Agent, Kimi, Mistral Vibe) for you: a prompt sent to the API runs in the
sandbox, and what the agent does comes back as events. This page says how the
part inside the sandbox keeps conversations, what happens when a conversation
moves from one harness to another, how harness updates are kept off and how
an install keeps harnesses ready in its warm pool.

## The agent server

Inside the sandbox, `bbraft-guest agent-server` runs as the sandbox user (the
unit and its network rules are in [Guest image](guest-image.md#agent-server)).
It takes commands from the control plane (prompt, steer, interrupt, install),
starts the harness of each prompt through an adapter, and sends what the
harness does back as events. It holds no platform credential: the harness gets
the sandbox's environment, as the user's shell would, with the AI keys of the
sandbox's credential profile in it ([AI credentials](ai-credentials.md#what-a-sandbox-gets)).
When it starts it reports, for each harness, whether it is logged in or
configured inside the sandbox, and reports again when that changes. That
report never refuses a prompt: when a run starts the agent server looks again,
right after its check of a disabled harness, and a harness with no credential
at all fails the run before it is installed or started, with the
`provider_not_configured` message
([details](ai-credentials.md#prompting-without-a-credential)). Its full behavior (turn
queue, steers, interrupts, the outbox) is the package doc of
`internal/agentrunner`, in the Go API reference.

## Conversations and their transcript

A prompt belongs to a conversation. The agent server keeps each conversation
in a directory of its own, `~/.bbraft/agents/conversations/<id>/`:

- `transcript.jsonl`: the conversation's events in their final form (prompts,
  steers, the assistant's text and tool calls with their results), one JSON
  line each; a later line with the same event id replaces an earlier one.
- `runs.jsonl`: the conversation's runs in the order they started, with the
  harness of each, and the run each steer belongs to.
- `meta.json`: counters, the last harness and model, the native session id of
  each harness, what each of those sessions has seen, and the last handoffs.

The transcript **is** the conversation. A harness's own session (its thread,
its session file) is only a cache of it, kept per conversation and harness.
Conversations stay on the sandbox's disk: they survive a restart of the agent
server and a stop and start of the sandbox.

Tool results older than the retention (7 days without a new agent event, see
[data-retention.md](data-retention.md#agent-data)) are removed from bbraft's
records only, the events the control plane serves. This transcript and the
harnesses' own session files still hold them: the marker `[Output deleted after
7 days without activity]` in an event means deleted from bbraft's records, not
from the sandbox's disk.

## Conversations at once

Each conversation runs its own harness process, and a sandbox runs at most a
**cap** of them at once: `max(2, 3 × RAM in GiB)`, or the positive integer in
the sandbox's own `BBRAFT_MAX_PARALLEL_CONVERSATIONS` (the server can also be
given a fixed cap). The prompts of one conversation run one at a time, in the
order they came. A prompt over the cap is **accepted**, not refused: its run stays
`queued` until a run ends and it can start. A harness that is being installed also
holds back its prompts.

The sandbox's environment is read when the agent server starts and says hello,
and again at the start of each run, so a cap set at creation holds for the
first prompt, and one changed later holds from the next run. The
[recipe for many agents in parallel](recipes/parallel-agents.md) shows three
conversations at once and the same task in forked copies.

## Switching harnesses

A prompt names its harness, and the next prompt of the same conversation may
name another. The agent server keeps, beside the transcript, the list of runs
in the order they started with the harness of each (`runs.jsonl`), and in
`meta.json` the last run each harness's session has seen: a run counts as seen
once the harness produced an event for it (it took the prompt), not when it
failed before that. Then:

- **Nothing new from another harness:** when every turn the session has not
  seen ran on this same harness (for example a first prompt that failed before
  a session existed), the session is resumed, or started, with the prompt
  alone, as before.
- **Another harness ran, and this one has no session:** a new session starts
  with a **handoff**: the turns of the conversation as plain text, then the new
  prompt.
- **Another harness ran, and this one's session is stale:** its session is
  resumed and the handoff holds only the turns it has not seen. The harness
  keeps what it has natively (full tool results, its own context) and reads
  only what is new. Should the harness refuse the resume and start a new
  session, that session gets the handoff of every turn instead.
- **What the session saw is unknown** (no record of it, or a run that was never
  listed because the agent server stopped first): the session is dropped and a
  new one gets every turn, so that nothing is handed over twice.

The handoff starts with a short header saying the conversation began on other
harnesses, then each turn, oldest first: the user's prompt and the steers sent
during that turn, the assistant's last text, and each tool call as one line
(its name, a short summary of its arguments, ok or error) with at most three
lines of its result. Images are a marker. A separator and the new prompt
follow. It is the same plain text for every harness, and holds nothing the
transcript does not.

The handoff (header, turns and separator) is cut to a budget of about 24,000
tokens (estimated as bytes / 4), which leaves room in a 128k context window for
the harness's own system prompt, tools and work. The oldest turns are left out
first, and the handoff says how many; a single turn over the budget loses its
middle, marked. A switch never drops another harness's session: switching back
resumes it with the turns it missed. A harness's own session is dropped only in
the unknown case above. The handoff goes into the harness's prompt only: the
`prompt` event the agent server reports carries the user's own prompt, and no
event holds the handoff or the full tool results it summarizes.

**Where a handoff is recorded.** In the conversation's `meta.json`, under
`handoffs` (the last 32): the run id, the harness it went to and came from,
the turns handed over and those left out, and whether a session was resumed;
and in one line of the agent server's log (`agent handoff`, with the same
figures and no prompt text). Events carry no marker of it: a view of the
handoff record through `/api/bbraft` is later work.

## Harness updates

The agent server runs the version the installer pinned: when it starts a
harness, it turns off that harness's own update check or auto-update where one
is known (an environment variable, or a setting on its command line; none
needs the configuration merge below). The switches, and the harnesses
where none was found, are in the table under
[Agent server](guest-image.md#agent-server) in the guest image page.

## Harness configuration

Each harness finds the keys and the base URLs of the sandbox's environment
through a configuration file that the agent server keeps current: when it
starts, at each hello answer and **before each harness start** (the last is the
one that matters; the others keep the files right for a user who runs the
harness by hand). It reads only the variable names of the table below, plus
the matching `<PREFIX>_BASE_URL`.

**No key is ever written to a file.** A file names the variable (`api_key_env`,
`api_key_env_var`, `env_key`, `{env:VAR}`, `$VAR` in pi's `apiKey`, or the
variable's name in Prime Agent's); the
key stays in the environment of the harness process. A base URL is not a
secret and is written where the harness cannot name a variable for it, but only
a plain `http` or `https` URL (no user, query or fragment, printable ASCII
without quotes); anything else is left out.

| Harness | File | What it gets |
|---|---|---|
| Claude Code | none | Nothing: it reads `ANTHROPIC_API_KEY`, `ANTHROPIC_AUTH_TOKEN` and `ANTHROPIC_BASE_URL` by itself. |
| Codex | `~/.codex/config.toml` | `openai_base_url` when `OPENAI_BASE_URL` is set. `OPENAI_API_KEY` itself is read by Codex. When that key is a proxy placeholder (`bbraft_ai_...`), Codex goes over plain HTTPS instead: a custom provider `bbraft-openai` (`model_provider`, `base_url`, `env_key = "OPENAI_API_KEY"`, `wire_api = "responses"`, `supports_websockets = false`) and `responses_websockets = false` in `[features]`, because the built-in provider speaks the Responses WebSocket, which the AI proxy refuses, and Codex shows that refusal as the turn's error instead of falling back to `POST /responses`. A `model_provider` of your own wins and nothing is written; your own `[features]` table is kept whole. Codex uses only an OpenAI key: Codex 0.178 has no chat wire API (it refuses `wire_api = "chat"`: "no longer supported; set responses") and DeepSeek offers chat completions only, so DeepSeek reaches Claude Code through `ANTHROPIC_BASE_URL` and the multi-vendor harnesses (pi, OpenCode, Prime Agent) instead. |
| pi | `~/.pi/agent/models.json` | For each provider whose `<PREFIX>_BASE_URL` is set: `providers.<id>.baseUrl` and `providers.<id>.apiKey` = `$<PREFIX>_API_KEY`. pi reads only `$NAME` and `${NAME}` as variables, at each request; a bare name would be sent as the key itself. A key without a base URL needs nothing: pi reads it. |
| Prime Agent | `~/.prime/agent/models.json` | The same entries as pi, but `apiKey` = `<PREFIX>_API_KEY`, the bare name: Prime Agent looks a bare value up as a variable and has no `$` form. |
| OpenCode | `~/.config/opencode/opencode.json` | For each provider whose base URL is set: `provider.<id>.options.baseURL` = `{env:<PREFIX>_BASE_URL}` and `options.apiKey` = `{env:<PREFIX>_API_KEY}`. No value is written at all. OpenCode 2.6.0 reads only `provider.<id>.options`: a `settings` block is ignored, and `ANTHROPIC_BASE_URL` alone in the environment is too. |
| Kimi Code | `~/.kimi-code/config.toml` | With `MOONSHOT_API_KEY`: a provider `bbraft-moonshot` with `api_key_env = "MOONSHOT_API_KEY"` and `base_url` (`MOONSHOT_BASE_URL`, else the vendor's), its model, and `default_model`. Kimi reads no key variable by itself, and never `api_key`: this field is the only form that names a variable. |
| Mistral Vibe | `~/.vibe/config.toml` | With `MISTRAL_BASE_URL` (a proxy) and `MISTRAL_API_KEY`: a provider `bbraft-mistral` with `api_base` and `api_key_env_var = "MISTRAL_API_KEY"`, its model and `active_model`. Without a base URL Vibe reads the key itself. |

pi, Prime Agent and OpenCode know `ANTHROPIC`, `OPENAI`, `OPENROUTER`,
`MISTRAL`, `XAI`, `OPENCODE`, `DEEPSEEK` and Google (`GEMINI`; OpenCode also
`GOOGLE_GENERATIVE_AI`); `LLMGATEWAY_*` has no built-in provider in them and
gets nothing.

On an image with the desktop the same merge also registers the computer-use
MCP server, `computer` (`/usr/local/bin/bbraft-guest mcp computer`), in every
harness: `mcpServers.computer` in Claude Code's `~/.claude.json`, pi's
`~/.pi/agent/mcp.json`, Prime Agent's `~/.prime/agent/settings.json` and Kimi
Code's `~/.kimi-code/mcp.json`; `[mcp_servers.computer]` in Codex's managed
block; `mcp.computer` in `opencode.json`; a `[[mcp_servers]]` entry named
`computer` in Vibe's managed block. The Kimi adapter also names it in each ACP
session it opens. A `computer` entry of your own wins. The tools, their limits
and how to turn them off are in [Computer use](computer-use.md).

### Signed in or configured inside the sandbox

The hello's `localLogin` of a harness means *logged in or configured inside the
sandbox*. It is true when any of these holds, and only names and presence are
read, never a value (nothing of a key reaches the hello or a log):

- the harness's login file exists: Claude Code `~/.claude/.credentials.json`,
  Codex `~/.codex/auth.json`, OpenCode 1.x `~/.local/share/opencode/auth.json`,
  pi and Prime Agent `~/.pi/agent/auth.json` and `~/.prime/agent/auth.json`.
  Kimi Code and Mistral Vibe have no recorded login file, so none counts for
  them;
- OpenCode 2.x keeps its logins in a database (`opencode.db` in its data
  directory, `~/.local/share/opencode` or under `XDG_DATA_HOME`; another release
  channel `opencode-<channel>.db`, or the file `OPENCODE_DB` names), not in
  `auth.json` (it imports a 1.x `auth.json` into the database at its first
  start and keeps the file, so that file alone still counts, and a 2.x login can
  exist with no file). The agent server does not read the database: when one
  exists it runs `opencode auth list --standalone` (without the flag the program
  starts its background service and leaves it running) and counts a **stored**
  row in its text, whose columns are separated by two or more spaces (a key
  variable of the environment, an `environment` row, is not a login). The program runs in
  its own process group, at most ten seconds, with an environment of the search
  path, the locale, the data-directory variables and the no-update variable, and
  never a credential; its output is not logged. The answer is kept until the
  program or a database file (or its write-ahead file) changes in size or time. A
  program that fails, takes too long or prints something else counts as not
  signed in;
- its own config names a key variable that is **set and not empty** in the
  environment the harness starts with: Codex `env_key`, Kimi `api_key_env`,
  Vibe `api_key_env_var`, OpenCode `{env:VAR}` in `options.apiKey`, pi
  `$VAR` or `${VAR}` in `apiKey` (to pi a bare name is the key itself), Prime
  Agent `apiKey` written as a name in capitals and underscores (Prime Agent has
  no `$` form; this comes from reading its binary, not yet from a run). A named
  variable that is unset or empty is not configured. Entries our merge wrote
  count like the user's;
- its own config holds a key inline: a non-empty Kimi `api_key`, Codex
  `experimental_bearer_token`, a pi, Prime Agent or OpenCode `apiKey` that
  names no variable (OpenCode's `{file:...}` and the `!command` of pi and
  Prime Agent included);
- the environment has one of its standard key variables (those of the table
  above, plus `ANTHROPIC_AUTH_TOKEN` and `CLAUDE_CODE_OAUTH_TOKEN` for Claude
  Code, `CODEX_API_KEY`, `KIMI_API_KEY`).

A harness the sandbox disables is never configured. The answer is looked at
again before each prompt's harness start and every 30 seconds (config files are
read again only when their size or time changed); when it changes, the agent
server says hello again, at most once every 10 seconds however often it flips.

**User entries are kept.** JSON files are edited member by member: members we
do not touch keep their bytes (the file is laid out with two-space indentation
and a JSON file with comments is read as malformed). What we wrote is recorded in
`~/.bbraft/agents/configmerge.json` (paths only, never a value of a key): an
entry is replaced or removed only while it still holds what we wrote, so a
value the user put there or changed is theirs and wins. TOML files get two marked
blocks, one for top-level keys at the start of the file
(`# >>> bbraft (managed, top level) >>>`) and one for tables at its end
(`# >>> bbraft (managed) >>>`, both closed by `# <<< bbraft <<<`); everything
outside is the user's, byte for byte, and a key or table the user defines is
not written a second time. A variable that is gone leaves the blocks and the
entries at the next merge; a TOML file with nothing else in it is removed.

Files are written through a temporary file renamed in the same directory,
as the sandbox user and under its home directory only. An existing file keeps
its mode; a new one is 0600. A file that is a relative link inside the home
directory (a dotfiles checkout) stays a link and its target is written; a link
that is absolute or leads out of the home directory is not followed, and the
file is left alone. A file that does not parse is left alone and logged
without its content; the harness then starts with what the user has.

## Warm-pool agents

An install that serves agents can keep harnesses ready in its warm pool VMs, so the first prompt of a new sandbox
does not wait for an install: set `-pool.agents pi,opencode` on the server (Ansible: `bbraft_server_pool_agents`).
Each new pool VM then gets those harnesses installed, as the sandbox user and with no credentials, before it counts
as ready. A VM whose install fails is retired and its node pauses for a while (1 minute, doubling to 30), so a
harness that cannot install never loops. Installing one harness takes seconds to a minute on a good link and about
0.2 to 0.6 GB of the pool VM's disk. Every role and host must use the same value; a server whose own
`BBRAFT_AGENTS_DENY` names one of the providers refuses to start.

The settings, the retire and backoff rules, the cost per harness and `bbraft-server pool status` are in
[Harnesses in pool VMs](server.md#harnesses-in-pool-vms).
