package aiproxy

import (
	"fmt"
	"strings"

	"github.com/nathabonfim59/bamboo-raft/internal/credprofiles"
)

// errorShape is the form of an error body a provider's clients read best.
type errorShape int

const (
	// shapeOpenAI is {"error": {"message", "type", "param", "code"}}.
	shapeOpenAI errorShape = iota
	// shapeAnthropic is {"type": "error", "error": {"type", "message"}}.
	shapeAnthropic
)

// provider is one route prefix of the proxy. Its credential and origin come
// from credprofiles (the routes the sandbox is given), so the two cannot
// disagree.
type provider struct {
	// prefix is the route prefix, without slashes.
	prefix string
	// credential is the API key id the prefix stands for.
	credential string
	// origin is the provider's scheme and host.
	origin string
	// shape is the error shape of the provider's native API. A request on an
	// Anthropic Messages path gets the Anthropic shape whatever the provider.
	shape errorShape
	// includeUsage: the provider documents stream_options.include_usage on
	// Chat Completions, so the proxy may splice it into a stream that lacks
	// it.
	includeUsage bool
	// promptCacheKey: the proxy may splice prompt_cache_key into Chat
	// Completions and Responses requests that lack one. Only the OpenAI API
	// itself (the decided rule); another provider gets it only once its own
	// documentation says it accepts the field.
	promptCacheKey bool
	// source is the documentation the flags above were read from
	// (2026-12).
	source string
}

// providerTable lists the providers. The flags of each entry are what its
// documentation (source) says; an entry whose documentation does not mention
// stream_options gets no include_usage splice.
var providerTable = []provider{
	{prefix: "anthropic", shape: shapeAnthropic,
		source: "https://docs.anthropic.com/en/api/messages"},
	{prefix: "openai", includeUsage: true, promptCacheKey: true,
		source: "https://platform.openai.com/docs/api-reference/chat/create (stream_options); https://platform.openai.com/docs/guides/prompt-caching (prompt_cache_key)"},
	{prefix: "openrouter", includeUsage: true,
		source: "https://openrouter.ai/docs/api-reference/chat-completion (stream_options)"},
	{prefix: "llmgateway",
		source: "https://docs.llmgateway.io (stream_options not documented)"},
	{prefix: "deepseek", includeUsage: true,
		source: "https://api-docs.deepseek.com/api/create-chat-completion (stream_options)"},
	{prefix: "moonshot", includeUsage: true,
		source: "https://platform.moonshot.ai/docs/api/chat (stream_options)"},
	{prefix: "mistral",
		source: "https://docs.mistral.ai/api/endpoint/chat (no stream_options; the last chunk carries usage)"},
	{prefix: "xai", includeUsage: true,
		source: "https://docs.x.ai/docs/api-reference#chat-completions (stream_options)"},
	{prefix: "opencode",
		source: "https://opencode.ai/docs/zen (stream_options not documented)"},
}

// customPrefix is the route prefix of custom APIs: /custom/<NAME>.
const customPrefix = "custom"

// providers maps a route prefix to its provider.
var providers = buildProviders(providerTable)

// buildProviders fills each entry's credential and origin from credprofiles.
// A prefix credprofiles does not know is a programmer error.
func buildProviders(table []provider) map[string]provider {
	out := make(map[string]provider, len(table))
	for _, p := range table {
		credential, origin, ok := credprofiles.ProxyUpstream(p.prefix)
		if !ok {
			panic(fmt.Sprintf("aiproxy: route prefix %q has no upstream in credprofiles", p.prefix))
		}
		p.credential, p.origin = credential, origin
		out[p.prefix] = p
	}
	return out
}

// wire is the API shape of a request, from its path.
type wire int

const (
	// wireOther is any other path (model lists, files, ...): forwarded as is,
	// counted as a request without tokens.
	wireOther wire = iota
	// wireMessages is Anthropic Messages (POST .../messages).
	wireMessages
	// wireCountTokens is Anthropic's .../messages/count_tokens: Anthropic's
	// error shape, no usage.
	wireCountTokens
	// wireChat is OpenAI Chat Completions (POST .../chat/completions).
	wireChat
	// wireResponses is OpenAI Responses (POST .../responses).
	wireResponses
)

// String names the wire shape for logs.
func (w wire) String() string {
	switch w {
	case wireMessages:
		return "messages"
	case wireCountTokens:
		return "count_tokens"
	case wireChat:
		return "chat"
	case wireResponses:
		return "responses"
	}
	return "other"
}

// wireOf returns the wire shape of the rest of a request's path (after the
// route prefix). The suffix decides, so a provider's Anthropic-shaped
// endpoint (/openrouter/api/v1/messages, /deepseek/anthropic/v1/messages) is
// read as Anthropic Messages.
func wireOf(method, rest string) wire {
	rest = strings.TrimSuffix(rest, "/")
	switch {
	case strings.HasSuffix(rest, "/messages/count_tokens"):
		return wireCountTokens
	case method != "POST":
		return wireOther
	case strings.HasSuffix(rest, "/messages"):
		return wireMessages
	case strings.HasSuffix(rest, "/chat/completions"):
		return wireChat
	case strings.HasSuffix(rest, "/responses"):
		return wireResponses
	}
	return wireOther
}

// shapeFor is the error shape of a request: Anthropic on Anthropic paths,
// otherwise the provider's own.
func shapeFor(def errorShape, w wire) errorShape {
	if w == wireMessages || w == wireCountTokens {
		return shapeAnthropic
	}
	return def
}
