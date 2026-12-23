// Package llmmock is a scripted mock LLM provider for tests. It speaks enough
// of three wire formats (Anthropic Messages, OpenAI Chat Completions and
// OpenAI Responses) for unmodified agent harnesses to run against it without
// a real API key, and it records what each harness sent.
//
// It is test-only: nothing under cmd/ ships it, and it accepts any non-empty
// key. A [Server] is an [http.Handler] (see [Server.Handler]) used with
// httptest in Go tests, or run on its own by internal/llmmock/cmd/llmmock.
//
// # Base URLs
//
// One server serves every family, each under its own prefix. With the server
// at http://127.0.0.1:PORT a harness gets:
//
//	ANTHROPIC_BASE_URL=http://127.0.0.1:PORT/anthropic
//	OPENAI_BASE_URL=http://127.0.0.1:PORT/openai/v1
//
// The routes are:
//
//	POST /anthropic/v1/messages               stream and non-stream
//	POST /anthropic/v1/messages/count_tokens
//	GET  /anthropic/v1/models
//	POST /openai/v1/chat/completions          stream and non-stream
//	POST /openai/v1/responses                 stream and non-stream
//	GET  /openai/v1/models
//
// Any other path answers 404 and is still recorded, so a harness that calls
// an endpoint we do not serve shows up in [Server.Requests].
//
// # Keys
//
// A request must carry a non-empty key in x-api-key or in an
// "Authorization: Bearer" header; otherwise it gets a 401 in the family's
// own error shape. The recorder keeps only which header carried the key,
// never its value.
//
// # Script
//
// A [Script] is JSON, usually a list of steps:
//
//	{"steps": [
//	  {"tool": "shell", "command": "echo hello > ~/mock-step1.txt"},
//	  {"text": "Done. I wrote the file.", "chunks": 5, "chunkDelayMs": 200}
//	]}
//
// The step a request gets is the number of tool results already in its
// conversation (Anthropic tool_result blocks, Chat messages with role tool,
// Responses function_call_output items), capped at the last step. The mock
// keeps no state between requests, so parallel conversations do not
// interfere. A second prompt in a resumed session already carries the first
// turn's tool results and so lands on the last step; use match scripts to
// tell conversations apart:
//
//	{"scripts": [
//	  {"match": "second task", "steps": [{"text": "second"}]},
//	  {"steps": [{"text": "default"}]}
//	]}
//
// A script is chosen by the first entry whose match occurs in the text of
// the last user message that has text; failing that, the first entry without
// a match; failing that, the top-level steps. With "matchAnyUser": true at
// the top level an entry's match also hits an earlier user message when the
// last one holds no match (a harness that adds a user message of its own after
// the prompt); the latest message with a hit wins.
//
// A step is one of:
//
//   - text: answer text, split into chunks stream deltas chunkDelayMs apart;
//   - tool: call a tool the request offers. "shell" picks the first offered
//     tool named bash, shell, exec_command, execute, run_command or terminal
//     (any case) and puts command in its command or cmd property (a string,
//     or ["bash","-lc",command] when the schema says array). Any other value
//     is an exact tool name and input is used as is. When no such tool is
//     offered the step answers fallbackText (default "no shell tool
//     offered") as text, so a recording still completes;
//   - computer: call a tool of the "computer" MCP server by its short name
//     (get_screen_size, type_text, ...), as the harness spells it: the first
//     offered tool whose name is "computer", one or two separator characters
//     ("_", "/", ".", ":", "-") and the short name, behind any prefix
//     (mcp__computer__x, computer__x, computer_x, computer/x). input is its
//     arguments. On the Responses wire a function inside a namespace tool
//     (an MCP server's tools, as Codex sends them: type "namespace", its
//     functions in tools) is called with the namespace as its namespace member
//     and the function's own name; the record lists such a function as
//     "namespace.name". A tool that is not offered answers fallbackText, so a wrong
//     guess of a harness's spelling shows in the record's tools list;
//   - status: an error status (401, 429, 500, ...) answered instead, with text
//     as its message.
//
// sleepMs on any step delays the start of the answer. usage (on the script or
// a step) sets token counts; the defaults are input 100, output 20, cache read
// 0, cache write 0. The counts are non-cached input, output, cache read and
// cache write; each family reports them in its own fields. Anthropic fields
// map one to one. OpenAI prompt_tokens and input_tokens are
// input+cacheRead+cacheWrite, with cached_tokens = cacheRead.
//
// # Not confirmed
//
// Things the research notes could not settle; check them against each pinned
// harness in milestone M0 and fix the mock then.
//
//   - TODO: Codex may call GET {base}/models and expect its own models
//     document; we answer the plain OpenAI list. It may also prefer a
//     WebSocket transport for Responses; only HTTP SSE is served.
//   - TODO: a request that offers a local_shell tool (or a custom freeform
//     one) but no function shell is recorded and answered with the step's
//     fallback text: the call shape of those tool types is not confirmed.
//     Only function tools are called.
//   - TODO: Responses requests that continue with previous_response_id carry
//     no earlier tool results, so they count 0.
//   - TODO: the Responses event set follows the public reference; whether
//     Codex needs more fields on response.completed (for example
//     response.id use for compaction) is untested.
//   - TODO: only the command argument of a shell tool is filled; other
//     required properties are left out.
//   - TODO: match looks at the last user message that has text. A harness
//     that appends its own context after the prompt (Codex environment
//     context) may need a different rule.
//   - TODO: pi, OpenCode, Kimi Code and Mistral Vibe are expected to work
//     through the Chat or Anthropic routes; none was checked.
//   - TODO: scripted errors carry no retry hints (no x-should-retry or
//     Retry-After), so each harness applies its own retry policy.
package llmmock
