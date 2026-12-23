# Computer use

Every harness the agent server runs in a sandbox can see and drive the
sandbox's Linux desktop through one MCP server named `computer`. You do not
install or register anything: on an image with the desktop, the agent server
writes the entry into each harness's own config file (see
[Registration](#registration)).

```sh
bbraft prompt bx_23456789 "Open example.com in the browser and tell me the page title"
```

The server is part of the guest agent's binary and runs as

```sh
/usr/local/bin/bbraft-guest mcp computer
```

over stdio (MCP, JSON-RPC 2.0, one message per line). The harness starts it,
so it runs as the sandbox user, never as root (it refuses to), and it holds no
credential of any kind. It acts on the X display named by `DISPLAY`, `:0` when
unset, which is the desktop the platform's desktop route streams: open the
desktop and watch the agent work.

## Tools

The names are the usual ones of computer-use servers registered as
`computer`, so prompts written for them work unchanged.

| Group | Tools |
|---|---|
| Look | `get_screen_size`, `get_desktop_state` (a screenshot and the window list), `get_window_state` (one window), `list_windows`, `list_apps` |
| Point and type | `click` (`button`: left, middle, right), `double_click`, `right_click`, `drag`, `scroll` (`direction`, `amount` 1-50), `move_cursor`, `type_text`, `press_key` (a key or a combination such as `ctrl+l`, with `repeat`), `hotkey` (keys pressed together, such as `["ctrl", "shift", "t"]`) |
| Apps and windows | `launch_app` (a command name on `PATH` or an absolute path, with arguments; no shell), `kill_app` (by process id or exact process name, the sandbox user's processes only, SIGTERM), `bring_to_front`, `set_window_frame` |
| Browser | `browser_navigate`, `browser_click`, `browser_type`, `get_browser_state` |
| Clipboard | `clipboard_read`, `clipboard_write` |

A harness shows the tools with its own prefix: Claude Code and Kimi Code
`mcp__computer__click`, Codex `mcp:computer/click`.

Not in this version: an accessibility tree, `set_value`, `invoke_menu`,
`browser_download` and background delivery (`delivery_mode`). Input goes to
the focused window, as a person's would: `bring_to_front` first when it
matters.

Every failure (a bad argument, a window that is gone, a program that fails)
is an MCP tool error with a short text the model can act on; the server itself
does not stop.

## Coordinates

A screenshot is scaled so that its long side is at most **1568 pixels**: the
1920x1080 desktop gives 1568x882 screenshots. **Every coordinate a tool takes
or returns is in screenshot space**: points for `click` and the other pointer
tools, window frames from `list_windows`, and the frame `set_window_frame`
takes. `get_screen_size` gives that space's size (`width`, `height`) and the
real screen's (`screen_width`, `screen_height`).

The server maps a screenshot pixel to the screen pixel under its center, so a
coordinate read off a screenshot lands on the pixel the model saw, and a
window's position read back maps to the same screenshot coordinates. A point
outside the screenshot is refused, not clamped.

`get_window_state` returns the visible part of one window, cut from the screen
at the same scale as the desktop screenshot, with its top-left corner in
screenshot space (`image_x`, `image_y`): add it to a point in that image to
click there.

## Limits

| What | Limit |
|---|---|
| `type_text` | 8 KiB of UTF-8, no NUL; typed at about 80 characters a second |
| `clipboard_write` | 1 MiB of UTF-8, no NUL |
| `press_key`, `hotkey` | key names of letters, digits and `_` (X keysyms such as `Return`, `F5`, `ctrl`; `cmd` and `win` mean `super`), at most 6 keys at once, `repeat` up to 50 |
| `launch_app` | 32 arguments of at most 4 KiB each |
| `browser_navigate` | `http`, `https` or `about:blank` URLs, 8 KiB |
| `get_browser_state` | the page's visible text, up to 20000 characters |
| One message | 4 MiB; a longer line is answered with a parse error |

Each tool program runs with a timeout (seconds; `type_text` scales with the
text) in a process group of its own, and the whole group is killed when the
time is up or the call is cancelled. Text and arguments always travel as argv
strings or on stdin, never through a shell, and typed text comes after `--`,
so it is never read as an option. Apps from `launch_app` and the Chromium the
browser tools start run in a session of their own and outlive the call.

Tools run one at a time per server: two harnesses that drive the desktop at the
same time still interfere, since there is one screen. Give each parallel GUI
task its own sandbox.

## Desktop on demand

The desktop starts on demand, as it does for the platform's desktop route.
When a tool needs the display and nothing answers on its X socket
(`/tmp/.X11-unix/X0`), the server asks the guest agent to start the desktop
(`POST /local/desktop` on the agent's unix socket `/run/bbraft/guest.sock`)
and waits up to 30 seconds for the X socket. Paths under `/local/` are answered
by the agent itself and never forwarded to the platform; only root and the
sandbox user may call them (the agent checks the caller's credentials on the
socket), and an image without the desktop answers 501, which the tool reports
as "this image has no desktop".

Only display `:0` is started on demand. With `DISPLAY` set to another local
display, the tools use it if it runs and fail otherwise.

## Browser

The browser tools drive Chromium over the DevTools protocol on guest loopback,
`127.0.0.1:9222`:

- When something answers there (a Chromium you started with
  `--remote-debugging-port=9222`, for example), the tools attach to it and use
  its most recently used tab.
- When nothing does, the server starts the desktop's Chromium itself (on the
  desktop, which it starts on demand), with
  `--remote-debugging-port=9222 --user-data-dir=~/.config/bbraft-computer`, and
  waits up to 20 seconds for the port. That profile lives in the home
  directory, so logins the agent makes persist across stop, resume and fork.

The server connects only to the WebSocket URL that the local `/json/list`
endpoint returns for a page, and only when that URL is `ws://` on `127.0.0.1`
or `::1` and the same port; anything else is refused before any connection.
It sends no `Origin` header, so a Chromium started without
`--remote-allow-origins` accepts it. The Chromium wrapper keeps the debugging
port on loopback whatever its caller asks.

`browser_click` and `browser_type` take a CSS selector (the first match);
`browser_type` can empty the field first (`clear`) and press Enter after
(`submit`). The selector reaches the page as a string, never as code.

## Registration

The agent server's [configuration merge](integrated-agents.md#harness-configuration)
writes the entry at its start, at each hello answer and before each harness
start, **only on an image with the desktop** (the image has
`/usr/lib/systemd/system/bbraft-desktop.service`). The command is always the
absolute `/usr/local/bin/bbraft-guest` with the arguments `mcp computer`.
A harness that `BBRAFT_AGENTS_DENY` disables gets nothing. Claude Code's
file is written only before a Claude Code run, never at the agent server's
start or at a hello answer: the sandbox environment, with its deny list,
can reach the guest after the agent server has started.

| Harness | File | Entry |
|---|---|---|
| Claude Code | `~/.claude.json` | `mcpServers.computer` (`type: stdio`) |
| Codex | `~/.codex/config.toml` | `[mcp_servers.computer]`, in the managed block |
| pi | `~/.pi/agent/mcp.json` | `mcpServers.computer` with `exposure: direct` (pi's default, `codemode`, would reach the tools only from codemode scripts and not declare them to the model) |
| Prime Agent | `~/.prime/agent/settings.json` | `mcpServers.computer` |
| OpenCode | `~/.config/opencode/opencode.json` | `mcp.computer` (`type: local`) with `codemode: false` (OpenCode's default, Code Mode, would reach the tools only from scripts of its `execute` tool and not declare them to the model; Code Mode stays on for every other tool) |
| Kimi Code | `~/.kimi-code/mcp.json`, and every ACP session the agent server opens | `mcpServers.computer`; `session/new` and `session/load` name it in `mcpServers` |
| Mistral Vibe | `~/.vibe/config.toml` | a `[[mcp_servers]]` entry named `computer`, in the managed block (reached from `run_typescript` programs, see below) |

Your own MCP servers in those files are kept as they are. **Your own entry
named `computer` wins**: the merge never overwrites it, in any format (a TOML
table, an inline table, a dotted key, a Vibe entry with that name). An entry
the merge wrote stays the merge's even when the harness re-indents its file,
and an entry an earlier version of the merge wrote is replaced by the current
form (for pi, the one with `exposure: direct`; for OpenCode, the one with
`codemode: false`).

### Mistral Vibe: through `run_typescript`

Mistral Vibe (3.2.4) declares no MCP server's tools to the model: it offers
them only to programs of its `run_typescript` tool, and the model finds them
with `search_tool_functions`. Its configuration has no setting that changes
this for one server (an `[[mcp_servers]]` entry has no such key, and a
per-tool `[tools.<name>]` table does not change it), and a user plugin that
declares the server with direct tools did not start the server. The model
therefore uses the computer tools from a program. Vibe lists the server in
its system prompt as `mcp_computer`; the call below assumes that is the
group of its tools (`search_tool_functions` gives the exact path):

```ts
return await tools.mcp_computer.get_screen_size({});
```

**Not proven:** whether a screenshot (an image block in a tool result) that
a program receives reaches the model as an image.

### Turning it off

- For one harness: write your own `computer` entry (for example one that runs
  `/bin/false`, or a server of your choice); the merge leaves it alone.
- Removing the merge's entry is not enough: it is written again at the next
  merge.
- On an image without the desktop nothing is registered, and an entry the merge
  wrote earlier is removed while it still holds what the merge wrote.
