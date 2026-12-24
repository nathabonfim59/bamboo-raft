// Package aiproxy is the AI credentials proxy: the aiproxy server role. A
// sandbox in proxy mode holds placeholders instead of API keys
// (internal/credprofiles, proxy.go); its harnesses send their requests here,
// and the proxy forwards each one to the provider with the real key, which
// never enters the VM.
//
// # A request
//
// The first path segment is the route: one prefix per provider
// (/anthropic, /openai, ...; [providers]) or /custom/<NAME> for a custom API.
// A provider prefix stands for the provider's scheme and host and the rest of
// the path is the provider's own; a custom API's prefix stands for its whole
// registered base URL, which is dialed through internal/outbound (every
// address checked when it is dialed).
//
// The placeholder comes from x-api-key, else from "Authorization: Bearer".
// It is looked up per request ([Store.AIPlaceholder]) with a cache of at most
// 5 seconds: unknown or revoked answers 401 and a blocked sandbox 403, in the
// provider's error shape. The active account's key is read per request with a
// cache of at most 5 seconds too ([Store.CredentialSecrets]), so a switch of
// the active account takes effect within 5 seconds. The real key replaces the
// placeholder in the header that carried it, and only there: a placeholder
// anywhere else (another header, the query, the body) is forwarded as it is.
// A custom API's secret replaces its placeholder in every header value and
// query value, never in the path or the body.
//
// # Bodies and the provider's prompt cache
//
// Request bodies go upstream byte for byte. The proxy never decodes and
// encodes a body again: providers render tools and system blocks into the
// prompt in the order and form given, so any change would move the cached
// prefix. The only edits are splices into the top-level object ([splice]),
// each made only when the field is absent (or, for include_usage, not true):
//
//   - stream_options.include_usage: true on Chat Completions streams, for the
//     providers that document the field, so that the stream reports usage;
//   - prompt_cache_key on Chat Completions and Responses requests to the
//     OpenAI API itself, a hash of the sandbox and the client's session
//     header ([promptCacheKey]).
//
// A body that is not one JSON object, or does not decode, is forwarded
// untouched and counted ([Proxy.Stats]).
//
// # Responses and usage
//
// A response goes back to the client as it comes, without buffering: each
// read from the provider is written and flushed before the next. A copy feeds
// a parser per wire shape (Anthropic Messages, OpenAI Chat Completions, OpenAI
// Responses; streamed and not) for the model and the token counts, which go
// to a [Sink]. A parser that fails loses the counts, never the stream.
//
// An answer that is cut is never made to look complete: the handler aborts
// the connection (or the HTTP/2 stream). That includes an answer whose read
// ends plainly after the request was cancelled (the idle timeout, the server
// stopping). A request older than HTTP/1.1 is refused (505), because without
// chunked encoding the client could not tell an aborted answer from a whole
// one.
//
// # Logs
//
// Nothing of a body, a header, a placeholder or a key is logged: one line per
// request with the route, the wire shape, the status, the bytes each way, the
// duration and the sandbox id.
package aiproxy
