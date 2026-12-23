package credprofiles

// What a sandbox gets from a profile in real-key mode (passAgentsCredentials,
// proxy off): one set of variables for every harness, because a sandbox has
// one environment, not one per harness. The selection per harness is fixed
// (the v1 API has no field to choose):
//
//   - claude: the Anthropic key (ANTHROPIC_API_KEY); without one, the
//     OpenRouter key, else the DeepSeek key, as ANTHROPIC_BASE_URL plus
//     ANTHROPIC_AUTH_TOKEN (their Anthropic-compatible endpoints, below).
//   - codex: the OpenAI key only (OPENAI_API_KEY).
//   - pi, opencode, prime-agent: every connected multi-vendor key under its
//     standard name.
//   - kimi: MOONSHOT_API_KEY. mistral (vibe): MISTRAL_API_KEY.
//   - custom APIs: <NAME> and <NAME>_BASE_URL.
//
// Every key goes under its own name, so the harnesses' choices never collide:
// ANTHROPIC_BASE_URL is set only when there is no Anthropic key, so the
// anthropic provider that pi, opencode and prime-agent would point at it has
// no key and is not used; they read OPENROUTER_API_KEY and DEEPSEEK_API_KEY
// by themselves.
//
// The sandbox's own variables (the environment's and the per-sandbox ones)
// win: a name they set is never delivered. And when they set any variable of
// the Anthropic group (ANTHROPIC_API_KEY, ANTHROPIC_AUTH_TOKEN,
// ANTHROPIC_BASE_URL, CLAUDE_CODE_OAUTH_TOKEN), nothing of the group is
// delivered: the user's own key is never sent to another provider's endpoint,
// and Claude Code, which prefers an API key to a sign-in token, keeps the
// user's choice. pi then has no delivered Anthropic key either.
//
// Proxy mode (proxy.go) makes the same selection with placeholders instead of
// keys, each with a base URL of the proxy.
//
// Nothing here logs; the values only pass through.

import (
	"maps"
	"slices"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// keyVariables maps each API key id to the variable it is delivered as.
var keyVariables = map[string]string{
	"anthropic-api-key":  "ANTHROPIC_API_KEY",
	"openai-api-key":     "OPENAI_API_KEY",
	"openrouter-api-key": "OPENROUTER_API_KEY",
	"llmgateway-api-key": "LLMGATEWAY_API_KEY",
	"deepseek-api-key":   "DEEPSEEK_API_KEY",
	"moonshot-api-key":   "MOONSHOT_API_KEY",
	"mistral-api-key":    "MISTRAL_API_KEY",
	"xai-api-key":        "XAI_API_KEY",
	"opencode-api-key":   "OPENCODE_API_KEY",
}

// KeyVariable returns the variable an API key id is delivered as, and false
// for an id that is not an API key.
func KeyVariable(id string) (string, bool) {
	v, ok := keyVariables[id]
	return v, ok
}

// anthropicRoute is a provider that Claude Code reaches through its
// Anthropic-compatible endpoint, with the key as a bearer token.
type anthropicRoute struct {
	credential string
	baseURL    string
	// proxyPath is the path of baseURL: in proxy mode the route goes to the
	// same endpoint, through the proxy (proxy.go).
	proxyPath string
}

// anthropicRoutes are the fallbacks of claude when the profile has no
// Anthropic key, in the order they are tried. The endpoints are fixed; each
// comes from the provider's own documentation.
var anthropicRoutes = []anthropicRoute{
	// OpenRouter's guide to Claude Code (openrouter.ai/docs, "Claude Code"
	// integration, 2026-12): ANTHROPIC_BASE_URL=https://openrouter.ai/api and
	// the OpenRouter key as ANTHROPIC_AUTH_TOKEN.
	{"openrouter-api-key", "https://openrouter.ai/api", "/api"},
	// DeepSeek's Anthropic API guide (api-docs.deepseek.com, "Anthropic API",
	// 2026-12): ANTHROPIC_BASE_URL=https://api.deepseek.com/anthropic and the
	// DeepSeek key as ANTHROPIC_AUTH_TOKEN.
	{"deepseek-api-key", "https://api.deepseek.com/anthropic", "/anthropic"},
}

// anthropicGroup are the variables Claude Code reads for its credential and
// endpoint. One of them set by the sandbox itself withholds the whole group.
var anthropicGroup = []string{"ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "ANTHROPIC_BASE_URL", "CLAUDE_CODE_OAUTH_TOKEN"}

// multiVendor are the key ids pi, opencode and prime-agent use.
var multiVendor = []string{
	"anthropic-api-key", "openai-api-key", "openrouter-api-key", "llmgateway-api-key",
	"mistral-api-key", "xai-api-key", "opencode-api-key", "deepseek-api-key",
}

// harnessKeys are the key ids that configure each harness.
var harnessKeys = map[agentwire.Provider][]string{
	agentwire.ProviderClaude:     {"anthropic-api-key", "openrouter-api-key", "deepseek-api-key"},
	agentwire.ProviderCodex:      {"openai-api-key"},
	agentwire.ProviderPi:         multiVendor,
	agentwire.ProviderOpenCode:   multiVendor,
	agentwire.ProviderPrimeAgent: multiVendor,
	agentwire.ProviderKimi:       {"moonshot-api-key"},
	agentwire.ProviderMistral:    {"mistral-api-key"},
}

// ownCredentialVariables are, per harness, the variables of the sandbox's own
// that give it a credential without the profile.
var ownCredentialVariables = map[agentwire.Provider][]string{
	agentwire.ProviderClaude:     {"ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN"},
	agentwire.ProviderCodex:      {"OPENAI_API_KEY", "CODEX_API_KEY"},
	agentwire.ProviderPi:         multiVendorVariables,
	agentwire.ProviderOpenCode:   multiVendorVariables,
	agentwire.ProviderPrimeAgent: multiVendorVariables,
	agentwire.ProviderKimi:       {"MOONSHOT_API_KEY"},
	agentwire.ProviderMistral:    {"MISTRAL_API_KEY"},
}

var multiVendorVariables = []string{
	"ANTHROPIC_API_KEY", "OPENAI_API_KEY", "OPENROUTER_API_KEY", "LLMGATEWAY_API_KEY",
	"MISTRAL_API_KEY", "XAI_API_KEY", "OPENCODE_API_KEY", "DEEPSEEK_API_KEY",
	"GEMINI_API_KEY", "GOOGLE_GENERATIVE_AI_API_KEY",
}

// CustomAPIValue is a custom API with its open value, as delivery reads it.
type CustomAPIValue struct {
	Name    string
	Value   string
	BaseURL string
}

// Variables returns the variables a sandbox gets from the open values of its
// profile: keys maps an API key id to its active key, apis are the custom
// APIs. own reports whether the sandbox's own variables set a name; nil means
// none. The result never holds a name own sets.
func Variables(keys map[string]string, apis []CustomAPIValue, own func(name string) bool) map[string]string {
	ids := slices.Sorted(maps.Keys(keys))
	ids = slices.DeleteFunc(ids, func(id string) bool { return keys[id] == "" })
	values := make(map[string]string, len(apis))
	bases := make(map[string]string, len(apis))
	names := make([]string, 0, len(apis))
	for _, a := range apis {
		names = append(names, a.Name)
		values[a.Name] = a.Value
		bases[a.Name] = a.BaseURL
	}
	return compose(ids, names, own, composer{
		key:           func(id string) string { return keys[id] },
		anthropicBase: func(r anthropicRoute) string { return r.baseURL },
		api:           func(name string) (string, string) { return values[name], bases[name] },
	})
}

// composer gives [compose] the values of one mode: real keys, or placeholders
// and the proxy's URLs.
type composer struct {
	// key returns the value delivered for an API key id.
	key func(id string) string
	// keyBase, in proxy mode, returns the base URL variable's value for an API
	// key id; nil in real-key mode, where no base URL goes with a key.
	keyBase func(id string) string
	// anthropicBase returns ANTHROPIC_BASE_URL for a fallback route of claude.
	anthropicBase func(r anthropicRoute) string
	// api returns the value and the base URL of a custom API.
	api func(name string) (value, baseURL string)
}

// compose is the one selection of both modes (see the file comment). keyIDs
// are the connected API key ids, apiNames the custom APIs. A value is asked
// for only when it is delivered, so a mode that makes its values on demand
// (placeholders) makes only those.
func compose(keyIDs, apiNames []string, own func(name string) bool, c composer) map[string]string {
	if own == nil {
		own = func(string) bool { return false }
	}
	withheld := slices.ContainsFunc(anthropicGroup, own)
	free := func(names ...string) bool {
		for _, n := range names {
			if own(n) || withheld && slices.Contains(anthropicGroup, n) {
				return false
			}
		}
		return true
	}
	out := map[string]string{}
	set := func(name, value string) {
		if value != "" {
			out[name] = value
		}
	}
	proxy := c.keyBase != nil
	for _, id := range keyIDs {
		name, ok := keyVariables[id]
		if !ok {
			continue
		}
		if !proxy {
			if free(name) {
				set(name, c.key(id))
			}
			continue
		}
		// In proxy mode a placeholder goes only with its base URL: a
		// placeholder sent to an endpoint the sandbox chose would only fail.
		base := keyBaseVariables[id]
		if free(name, base) {
			set(name, c.key(id))
			set(base, c.keyBase(id))
		}
	}
	if !slices.Contains(keyIDs, "anthropic-api-key") && free("ANTHROPIC_BASE_URL", "ANTHROPIC_AUTH_TOKEN") {
		for _, r := range anthropicRoutes {
			if slices.Contains(keyIDs, r.credential) {
				set("ANTHROPIC_BASE_URL", c.anthropicBase(r))
				set("ANTHROPIC_AUTH_TOKEN", c.key(r.credential))
				break
			}
		}
	}
	for _, name := range apiNames {
		if proxy {
			if free(name, name+"_BASE_URL") {
				value, base := c.api(name)
				set(name, value)
				set(name+"_BASE_URL", base)
			}
			continue
		}
		value, base := c.api(name)
		if free(name) {
			set(name, value)
		}
		if free(name + "_BASE_URL") {
			set(name+"_BASE_URL", base)
		}
	}
	return out
}

// Configured reports whether harness p has a credential in a sandbox:
// connected are the API key ids the profile delivers (nil when it delivers
// none), own reports whether the sandbox's own variables set a name (nil:
// none). A local sign-in is the caller's to add. A harness this package does
// not know has none.
func Configured(p agentwire.Provider, connected []string, own func(name string) bool) bool {
	if own != nil && slices.ContainsFunc(ownCredentialVariables[p], own) {
		return true
	}
	if own != nil && p == agentwire.ProviderClaude && slices.ContainsFunc(anthropicGroup, own) {
		// The group is withheld: only the sandbox's own credential counts,
		// and it has none (above).
		return false
	}
	for _, id := range harnessKeys[p] {
		if slices.Contains(connected, id) {
			return true
		}
	}
	return false
}

// harnessNames are the names the 409 message uses.
var harnessNames = map[agentwire.Provider]string{
	agentwire.ProviderClaude:      "Claude Code",
	agentwire.ProviderCodex:       "Codex",
	agentwire.ProviderPi:          "pi",
	agentwire.ProviderOpenCode:    "OpenCode",
	agentwire.ProviderPrimeAgent:  "Prime Agent",
	agentwire.ProviderKimi:        "Kimi Code",
	agentwire.ProviderMistral:     "Mistral Vibe",
	agentwire.ProviderAntigravity: "Antigravity",
}

// NotConfiguredMessage is the message of 409 provider_not_configured, and of
// a prompt that fails for the same reason after it was accepted.
func NotConfiguredMessage(p agentwire.Provider) string {
	name, ok := harnessNames[p]
	if !ok {
		name = string(p)
	}
	return "Prompting is locked until " + name + " is configured: add its API key to the sandbox's credential profile " +
		"(bbraft ai profile set-key), pass one in the sandbox's environment, or sign in inside the sandbox."
}
