package credprofiles

// Proxy mode: what a sandbox gets when its AI credentials go through the AI
// credentials proxy. The same selection as real-key mode (delivery.go), with
// two differences: every key and custom API value is a placeholder, and each
// goes with a base URL that points at the proxy, never at the provider.
//
// # Placeholders
//
// A placeholder is "bbraft_ai_" and the base64url (unpadded) of
// HMAC-SHA256(placeholder key, message), where the placeholder key is a server
// secret of its own (-aiproxy.placeholder-key-file, never the data key and
// never in the database) and the message binds the owner, the sandbox, the
// boot, the credential and a random nonce. The server stores the nonce and the
// placeholder's SHA-256, never the value, and derives the value again for
// every apply within the boot. A new boot, or a credential removed and added
// again, has a new nonce and so a new value; another placeholder key gives
// other values for the same rows.
//
// # Routes
//
// The proxy (the aiproxy role) serves one route prefix per provider. A prefix
// stands for the provider's scheme and host only; the rest of the path is the
// provider's own, so a base URL here is the guest URL, the prefix and the path
// the provider documents (for example <guest>/openai/v1). A custom API's
// prefix, /custom/<NAME>, stands for its whole registered base URL.

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"uuid"
)

// PlaceholderPrefix starts every placeholder.
const PlaceholderPrefix = "bbraft_ai_"

// PlaceholderKeySize is the size of the placeholder key in bytes.
const PlaceholderKeySize = 32

// PlaceholderNonceSize is the size of a placeholder's nonce in bytes.
const PlaceholderNonceSize = 16

// placeholderLen is the length of a placeholder: the prefix and 32 bytes in
// unpadded base64url.
var placeholderLen = len(PlaceholderPrefix) + base64.RawURLEncoding.EncodedLen(sha256.Size)

// CustomCredentialPrefix starts the credential id of a custom API in the
// proxy's rows: custom:<NAME>.
const CustomCredentialPrefix = "custom:"

// CustomCredential returns the credential id of the custom API name.
func CustomCredential(name string) string { return CustomCredentialPrefix + name }

// ErrPlaceholderKey means a placeholder key of the wrong size.
var ErrPlaceholderKey = errors.New("credprofiles: the placeholder key must be 32 bytes")

// NewPlaceholderNonce returns a random nonce for a new placeholder row.
func NewPlaceholderNonce() ([]byte, error) {
	nonce := make([]byte, PlaceholderNonceSize)
	if _, err := rand.Read(nonce); err != nil {
		return nil, fmt.Errorf("credprofiles: placeholder nonce: %w", err)
	}
	return nonce, nil
}

// placeholderMessage is what the HMAC binds: JSON with fixed keys, then the
// nonce, which has a fixed size. The JSON ends at its closing brace, so no two
// different inputs give one message.
func placeholderMessage(owner uuid.UUID, sandbox string, boot int64, credential string, nonce []byte) []byte {
	m := fmt.Appendf(nil, `{"boot":%d,"credential":%q,"field":"ai_placeholder","owner":%q,"sandbox":%q}`,
		boot, credential, owner.String(), sandbox)
	return append(m, nonce...)
}

// Placeholder derives the placeholder of one row. key is the placeholder key.
// The value is a secret: it goes into the sandbox's environment and nowhere
// else.
func Placeholder(key []byte, owner uuid.UUID, sandbox string, boot int64, credential string, nonce []byte) (string, error) {
	if len(key) != PlaceholderKeySize {
		return "", ErrPlaceholderKey
	}
	if len(nonce) != PlaceholderNonceSize {
		return "", errors.New("credprofiles: a placeholder nonce must be 16 bytes")
	}
	mac := hmac.New(sha256.New, key)
	mac.Write(placeholderMessage(owner, sandbox, boot, credential, nonce))
	return PlaceholderPrefix + base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}

// PlaceholderHash is what the server stores of a placeholder and looks it up
// by.
func PlaceholderHash(placeholder string) [sha256.Size]byte {
	return sha256.Sum256([]byte(placeholder))
}

// LooksLikePlaceholder reports whether s has the shape of a placeholder: the
// prefix and 43 base64url characters. Anything else is not looked up.
func LooksLikePlaceholder(s string) bool {
	rest, ok := strings.CutPrefix(s, PlaceholderPrefix)
	if !ok || len(s) != placeholderLen {
		return false
	}
	_, err := base64.RawURLEncoding.Strict().DecodeString(rest)
	return err == nil
}

// proxyRoute is the proxy's route of one API key id.
type proxyRoute struct {
	// prefix is the route prefix, without slashes.
	prefix string
	// origin is the provider's scheme and host, which the prefix stands for.
	origin string
	// path is the path of the base URL the harnesses use.
	path string
}

// proxyRoutes are the routes of the API key ids. The origins and paths are the
// providers' documented API base URLs (2026-12).
var proxyRoutes = map[string]proxyRoute{
	"anthropic-api-key":  {"anthropic", "https://api.anthropic.com", ""},
	"openai-api-key":     {"openai", "https://api.openai.com", "/v1"},
	"openrouter-api-key": {"openrouter", "https://openrouter.ai", "/api/v1"},
	"llmgateway-api-key": {"llmgateway", "https://api.llmgateway.io", "/v1"},
	"deepseek-api-key":   {"deepseek", "https://api.deepseek.com", ""},
	"moonshot-api-key":   {"moonshot", "https://api.moonshot.ai", "/v1"},
	"mistral-api-key":    {"mistral", "https://api.mistral.ai", "/v1"},
	"xai-api-key":        {"xai", "https://api.x.ai", "/v1"},
	"opencode-api-key":   {"opencode", "https://opencode.ai", "/zen/v1"},
}

// keyBaseVariables maps each API key id to the base URL variable that goes
// with it in proxy mode.
var keyBaseVariables = map[string]string{
	"anthropic-api-key":  "ANTHROPIC_BASE_URL",
	"openai-api-key":     "OPENAI_BASE_URL",
	"openrouter-api-key": "OPENROUTER_BASE_URL",
	"llmgateway-api-key": "LLMGATEWAY_BASE_URL",
	"deepseek-api-key":   "DEEPSEEK_BASE_URL",
	"moonshot-api-key":   "MOONSHOT_BASE_URL",
	"mistral-api-key":    "MISTRAL_BASE_URL",
	"xai-api-key":        "XAI_BASE_URL",
	"opencode-api-key":   "OPENCODE_BASE_URL",
}

// ProxyUpstream returns the credential and the provider origin (scheme and
// host) of a route prefix of the proxy, and false for a prefix that is not one
// (custom APIs have /custom/<NAME>, whose upstream is the registered base URL).
func ProxyUpstream(prefix string) (credential, origin string, ok bool) {
	for id, r := range proxyRoutes {
		if r.prefix == prefix {
			return id, r.origin, true
		}
	}
	return "", "", false
}

// ValidateProxyGuestURL checks the URL guests reach the proxy at
// (-aiproxy.guest-url): absolute http or https, with a host, and without user
// information, query or fragment. A trailing slash is allowed.
func ValidateProxyGuestURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return errors.New("credprofiles: the proxy guest URL does not parse")
	}
	switch {
	case u.Scheme != "http" && u.Scheme != "https":
		return errors.New("credprofiles: the proxy guest URL must be http or https")
	case u.Host == "" || u.Hostname() == "":
		return errors.New("credprofiles: the proxy guest URL has no host")
	case u.User != nil:
		return errors.New("credprofiles: the proxy guest URL must not hold user information")
	case u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.RawFragment != "":
		return errors.New("credprofiles: the proxy guest URL must not have a query or a fragment")
	}
	return nil
}

// ProxyVariables returns the variables a sandbox gets in proxy mode. guestURL
// is the proxy's URL as guests reach it; keyIDs are the connected API key ids
// of the profile and apiNames its custom APIs. placeholder returns the
// placeholder of a credential id (an API key id, or [CustomCredential] of a
// name); it is called only for the credentials that are delivered, and may be
// called more than once for one. own is as for [Variables]. No real key is
// ever an input, so none can be an output.
func ProxyVariables(guestURL string, keyIDs, apiNames []string, own func(name string) bool, placeholder func(credential string) string) map[string]string {
	base := strings.TrimSuffix(guestURL, "/")
	return compose(keyIDs, apiNames, own, composer{
		key: placeholder,
		keyBase: func(id string) string {
			r := proxyRoutes[id]
			return base + "/" + r.prefix + r.path
		},
		anthropicBase: func(r anthropicRoute) string {
			return base + "/" + proxyRoutes[r.credential].prefix + r.proxyPath
		},
		api: func(name string) (string, string) {
			return placeholder(CustomCredential(name)), base + "/custom/" + name
		},
	})
}
