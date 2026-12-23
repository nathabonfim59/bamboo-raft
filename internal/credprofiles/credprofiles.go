// Package credprofiles holds the pure rules of AI credential profiles: which
// credential ids exist and what kind each is, what a key value, a profile name
// and a custom API may look like, and how a key is labelled without showing it.
// Storage is in internal/db (it owns the sealing), the routes in internal/api.
//
// Nothing here logs or returns a value: errors name the rule, never the input.
package credprofiles

import (
	"errors"
	"net/netip"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/outbound"
)

// Kind says what a credential id stands for.
type Kind int

const (
	// KindUnknown is an id that is not in the v1 enum.
	KindUnknown Kind = iota
	// KindAPIKey is an API key: a token the server stores, sealed.
	KindAPIKey
	// KindSignIn is a subscription login (`*-subscription`). The server never
	// holds one: it cannot be set, added or shown as connected.
	KindSignIn
	// KindBedrock is a Bedrock credential (`*-bedrock`); like a sign-in it is
	// in the enum for compatibility and never stored.
	KindBedrock
)

// apiKeys are the credential ids that hold an API key.
var apiKeys = []string{
	"anthropic-api-key",
	"openai-api-key",
	"openrouter-api-key",
	"llmgateway-api-key",
	"deepseek-api-key",
	"moonshot-api-key",
	"mistral-api-key",
	"xai-api-key",
	"opencode-api-key",
}

// signIns are the sign-in ids.
var signIns = []string{
	"claude-subscription",
	"chatgpt-subscription",
	"kimi-subscription",
	"mistral-vibe-subscription",
	"grok-subscription",
}

// bedrocks are the Bedrock ids.
var bedrocks = []string{"claude-bedrock", "codex-bedrock"}

// IDs returns every credential id of the v1 enum, in its order. Each call
// returns a new slice.
func IDs() []string {
	return slices.Concat(apiKeys, signIns, bedrocks)
}

// APIKeyIDs returns the ids that hold an API key, in the order of the enum.
func APIKeyIDs() []string { return slices.Clone(apiKeys) }

// KindOf says what the credential id is; KindUnknown for an id that is not in
// the enum.
func KindOf(id string) Kind {
	switch {
	case slices.Contains(apiKeys, id):
		return KindAPIKey
	case slices.Contains(signIns, id):
		return KindSignIn
	case slices.Contains(bedrocks, id):
		return KindBedrock
	}
	return KindUnknown
}

// Limits.
const (
	// MaxValueLen is the longest key or custom API value, in characters.
	MaxValueLen = 8192
	// MaxProfileNameLen is the longest profile name.
	MaxProfileNameLen = 64
	// MaxAccountsPerCredential is the most accounts one credential of a profile
	// holds.
	MaxAccountsPerCredential = 20
	// MaxCustomAPIsPerProfile is the most custom APIs a profile holds.
	MaxCustomAPIsPerProfile = 50
	// MaxProfilesPerOwner is the most profiles an account has.
	MaxProfilesPerOwner = 50
	// MinLabelledKeyLen is the shortest key whose last characters are shown in
	// its label: a shorter key's label is the ellipsis alone.
	MinLabelledKeyLen = 12
	// LabelTail is how many trailing characters a label shows.
	LabelTail = 4
)

// The refusals. Their texts name the rule and never the value.
var (
	ErrValueEmpty    = errors.New("value must not be empty")
	ErrValueTooLong  = errors.New("value must be at most 8192 characters")
	ErrValueSpaces   = errors.New("value must be one token without spaces")
	ErrValueNotPrint = errors.New("value must be printable characters only")

	ErrProfileName = errors.New("name must be 1 to 64 characters of letters, digits, '.', '_' and '-'")

	ErrCustomName     = errors.New("name must match ^[A-Z_][A-Z0-9_]{0,63}$")
	ErrCustomReserved = errors.New("name is reserved: provider names and names ending in _BASE_URL cannot be custom APIs")

	ErrBaseURL = errors.New("baseUrl must be a public https URL with a DNS name on the default port")
)

// ValidateValue checks a key or a custom API value: one token of at most
// [MaxValueLen] printable characters, no space of any kind. The error never
// quotes it.
func ValidateValue(v string) error {
	switch {
	case v == "":
		return ErrValueEmpty
	case utf8.RuneCountInString(v) > MaxValueLen:
		return ErrValueTooLong
	case !utf8.ValidString(v):
		return ErrValueNotPrint
	}
	for _, r := range v {
		switch {
		case unicode.IsSpace(r):
			return ErrValueSpaces
		case !unicode.IsPrint(r):
			return ErrValueNotPrint
		}
	}
	return nil
}

// Label is what lists show for a key: an ellipsis and its last [LabelTail]
// characters. A key shorter than [MinLabelledKeyLen] has the ellipsis alone, so
// a short key is never shown in part.
func Label(key string) string {
	runes := []rune(key)
	if len(runes) < MinLabelledKeyLen {
		return "…"
	}
	return "…" + string(runes[len(runes)-LabelTail:])
}

var (
	profileNameRE = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,64}$`)
	customNameRE  = regexp.MustCompile(`^[A-Z_][A-Z0-9_]{0,63}$`)
)

// ValidateProfileName checks a profile name.
func ValidateProfileName(name string) error {
	if !profileNameRE.MatchString(name) {
		return ErrProfileName
	}
	return nil
}

// reservedPrefixes are the variable name prefixes a custom API cannot use: the
// providers' own names (the sandbox gets those from the profile's credentials)
// and this server's.
var reservedPrefixes = []string{
	"ANTHROPIC_", "OPENAI_", "AWS_", "OPENROUTER_", "DEEPSEEK_", "MOONSHOT_",
	"MISTRAL_", "XAI_", "GEMINI_", "GOOGLE_", "LLMGATEWAY_", "OPENCODE_",
	"CLAUDE_", "CODEX_", "BBRAFT_",
}

// ReservedPrefixes returns the reserved prefixes of custom API names.
func ReservedPrefixes() []string { return slices.Clone(reservedPrefixes) }

// ValidateCustomAPIName checks the name of a custom API, which is also the
// variable the sandbox gets. Names that end in _BASE_URL are the second
// variable of another API and are reserved; so are the provider prefixes.
func ValidateCustomAPIName(name string) error {
	if !customNameRE.MatchString(name) {
		return ErrCustomName
	}
	if strings.HasSuffix(name, "_BASE_URL") {
		return ErrCustomReserved
	}
	for _, p := range reservedPrefixes {
		if strings.HasPrefix(name, p) {
			return ErrCustomReserved
		}
	}
	return nil
}

// NormalizeBaseURL checks the base URL of a custom API and returns the form to
// store: https, a public DNS name (no IP literal), the default port, no user
// information, no fragment. It uses the rules of internal/outbound; the dial
// is checked again by them when the proxy connects. The error never quotes the
// URL.
func NormalizeBaseURL(raw string) (string, error) {
	return NormalizeBaseURLFor(raw, false)
}

// NormalizeBaseURLFor is [NormalizeBaseURL] with the server's LAN rule
// (-aiproxy.allow-private-custom-apis): with allowPrivateNetworks the URL may
// be http or https, use any port and name a host on a private network (an
// RFC 1918, unique-local or carrier-grade NAT address, or a name). Loopback,
// link-local, metadata, unspecified and multicast literals, user information,
// a query and a fragment are refused either way. Registration rejects only
// what is plainly wrong: the proxy checks the address it dials, so a name that
// resolves to loopback is refused then.
func NormalizeBaseURLFor(raw string, allowPrivateNetworks bool) (string, error) {
	norm, err := outbound.Rules{AllowPrivateNetworks: allowPrivateNetworks}.NormalizeURL(raw)
	if err != nil {
		return "", errors.New("baseUrl: " + err.Error())
	}
	u, err := url.Parse(norm)
	if err != nil {
		return "", ErrBaseURL
	}
	if _, err := netip.ParseAddr(u.Hostname()); err == nil && !allowPrivateNetworks {
		return "", errors.New("baseUrl: the host must be a DNS name, not an IP address")
	}
	if u.RawQuery != "" || u.ForceQuery {
		return "", errors.New("baseUrl: must not have a query")
	}
	return norm, nil
}

// CanManage is the one answer to "may the caller change this profile". Today a
// profile belongs to an account and its owner manages it; organization profiles
// (Phase 7) extend this function and nothing else.
func CanManage(caller, profileOwner uuid.UUID) bool {
	return caller != uuid.Nil() && caller == profileOwner
}
