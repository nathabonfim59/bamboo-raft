package credprofiles

import (
	"bytes"
	"maps"
	"slices"
	"strings"
	"testing"

	"uuid"
)

// proxyTestKey is a placeholder key of the tests.
func proxyTestKey(b byte) []byte { return bytes.Repeat([]byte{b}, PlaceholderKeySize) }

func proxyTestNonce(b byte) []byte { return bytes.Repeat([]byte{b}, PlaceholderNonceSize) }

func TestPlaceholderDerivation(t *testing.T) {
	owner, other := uuid.NewV7(), uuid.NewV7()
	base, err := Placeholder(proxyTestKey(1), owner, "bx_a", 3, "openai-api-key", proxyTestNonce(9))
	if err != nil {
		t.Fatal(err)
	}
	if !LooksLikePlaceholder(base) || !strings.HasPrefix(base, PlaceholderPrefix) {
		t.Fatalf("not a placeholder's shape (length %d)", len(base))
	}
	again, _ := Placeholder(proxyTestKey(1), owner, "bx_a", 3, "openai-api-key", proxyTestNonce(9))
	if again != base {
		t.Fatal("the same row derived another value")
	}
	// Every input changes the value.
	variants := map[string]func() (string, error){
		"key": func() (string, error) {
			return Placeholder(proxyTestKey(2), owner, "bx_a", 3, "openai-api-key", proxyTestNonce(9))
		},
		"owner": func() (string, error) {
			return Placeholder(proxyTestKey(1), other, "bx_a", 3, "openai-api-key", proxyTestNonce(9))
		},
		"sandbox": func() (string, error) {
			return Placeholder(proxyTestKey(1), owner, "bx_b", 3, "openai-api-key", proxyTestNonce(9))
		},
		"boot": func() (string, error) {
			return Placeholder(proxyTestKey(1), owner, "bx_a", 4, "openai-api-key", proxyTestNonce(9))
		},
		"credential": func() (string, error) {
			return Placeholder(proxyTestKey(1), owner, "bx_a", 3, "xai-api-key", proxyTestNonce(9))
		},
		"nonce": func() (string, error) {
			return Placeholder(proxyTestKey(1), owner, "bx_a", 3, "openai-api-key", proxyTestNonce(8))
		},
	}
	for name, fn := range variants {
		v, err := fn()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if v == base {
			t.Errorf("another %s derived the same value", name)
		}
	}
	if _, err := Placeholder([]byte("short"), owner, "bx_a", 3, "openai-api-key", proxyTestNonce(9)); err == nil {
		t.Error("a short key derived a value")
	}
	if _, err := Placeholder(proxyTestKey(1), owner, "bx_a", 3, "openai-api-key", []byte{1}); err == nil {
		t.Error("a short nonce derived a value")
	}
	a, _ := NewPlaceholderNonce()
	b, _ := NewPlaceholderNonce()
	if len(a) != PlaceholderNonceSize || bytes.Equal(a, b) {
		t.Error("nonces are not random 16 bytes")
	}
}

func TestLooksLikePlaceholder(t *testing.T) {
	good, _ := Placeholder(proxyTestKey(1), uuid.NewV7(), "bx_a", 0, "openai-api-key", proxyTestNonce(1))
	for _, s := range []string{"", "bbraft_ai_", "sk-ant-api03-xyz", good + "A", good[:len(good)-1], strings.Replace(good, "bbraft_ai_", "bbraft_xx_", 1),
		PlaceholderPrefix + strings.Repeat("*", 43)} {
		if LooksLikePlaceholder(s) {
			t.Errorf("%q has the shape", s)
		}
	}
}

func TestValidateProxyGuestURL(t *testing.T) {
	for raw, ok := range map[string]bool{
		"http://192.0.2.1:7710":             true,
		"https://proxy.example.test/":       true,
		"https://proxy.example.test/base/":  true,
		"ftp://proxy.example.test":          false,
		"proxy.example.test":                false,
		"http://user:pw@proxy.example.test": false,
		"http://proxy.example.test/?a=1":    false,
		"http://proxy.example.test/#f":      false,
		"http://":                           false,
	} {
		if err := ValidateProxyGuestURL(raw); (err == nil) != ok {
			t.Errorf("%s: %v, want ok %v", raw, err, ok)
		}
	}
}

// proxyPlaceholderOf is a placeholder function that names its credential.
func proxyPlaceholderOf(asked *[]string) func(string) string {
	return func(c string) string {
		if !slices.Contains(*asked, c) {
			*asked = append(*asked, c)
		}
		return "ph:" + c
	}
}

func TestProxyVariables(t *testing.T) {
	const guest = "http://192.0.2.1:7710/"
	cases := []struct {
		name  string
		keys  []string
		apis  []string
		own   []string
		want  map[string]string
		asked []string
	}{
		{"anthropic and openai", []string{"anthropic-api-key", "openai-api-key"}, nil, nil, map[string]string{
			"ANTHROPIC_API_KEY": "ph:anthropic-api-key", "ANTHROPIC_BASE_URL": "http://192.0.2.1:7710/anthropic",
			"OPENAI_API_KEY": "ph:openai-api-key", "OPENAI_BASE_URL": "http://192.0.2.1:7710/openai/v1",
		}, []string{"anthropic-api-key", "openai-api-key"}},
		{"openrouter routes claude through the proxy", []string{"openrouter-api-key"}, nil, nil, map[string]string{
			"OPENROUTER_API_KEY": "ph:openrouter-api-key", "OPENROUTER_BASE_URL": "http://192.0.2.1:7710/openrouter/api/v1",
			"ANTHROPIC_AUTH_TOKEN": "ph:openrouter-api-key", "ANTHROPIC_BASE_URL": "http://192.0.2.1:7710/openrouter/api",
		}, []string{"openrouter-api-key"}},
		{"deepseek routes claude through the proxy", []string{"deepseek-api-key"}, nil, nil, map[string]string{
			"DEEPSEEK_API_KEY": "ph:deepseek-api-key", "DEEPSEEK_BASE_URL": "http://192.0.2.1:7710/deepseek",
			"ANTHROPIC_AUTH_TOKEN": "ph:deepseek-api-key", "ANTHROPIC_BASE_URL": "http://192.0.2.1:7710/deepseek/anthropic",
		}, []string{"deepseek-api-key"}},
		{"every provider", []string{"llmgateway-api-key", "moonshot-api-key", "mistral-api-key", "xai-api-key", "opencode-api-key"}, nil, nil,
			map[string]string{
				"LLMGATEWAY_API_KEY": "ph:llmgateway-api-key", "LLMGATEWAY_BASE_URL": "http://192.0.2.1:7710/llmgateway/v1",
				"MOONSHOT_API_KEY": "ph:moonshot-api-key", "MOONSHOT_BASE_URL": "http://192.0.2.1:7710/moonshot/v1",
				"MISTRAL_API_KEY": "ph:mistral-api-key", "MISTRAL_BASE_URL": "http://192.0.2.1:7710/mistral/v1",
				"XAI_API_KEY": "ph:xai-api-key", "XAI_BASE_URL": "http://192.0.2.1:7710/xai/v1",
				"OPENCODE_API_KEY": "ph:opencode-api-key", "OPENCODE_BASE_URL": "http://192.0.2.1:7710/opencode/zen/v1",
			}, []string{"llmgateway-api-key", "mistral-api-key", "moonshot-api-key", "opencode-api-key", "xai-api-key"}},
		{"custom api", nil, []string{"ACME_TOKEN"}, nil, map[string]string{
			"ACME_TOKEN": "ph:custom:ACME_TOKEN", "ACME_TOKEN_BASE_URL": "http://192.0.2.1:7710/custom/ACME_TOKEN",
		}, []string{"custom:ACME_TOKEN"}},
		{"an own key withholds the pair", []string{"openai-api-key"}, nil, []string{"OPENAI_API_KEY"}, map[string]string{}, nil},
		{"an own base URL withholds the pair", []string{"openai-api-key"}, nil, []string{"OPENAI_BASE_URL"}, map[string]string{}, nil},
		{"an own custom base URL withholds the pair", nil, []string{"ACME_TOKEN"}, []string{"ACME_TOKEN_BASE_URL"}, map[string]string{}, nil},
		{"an own sign-in withholds the anthropic group", []string{"anthropic-api-key", "openrouter-api-key"}, nil,
			[]string{"CLAUDE_CODE_OAUTH_TOKEN"}, map[string]string{
				"OPENROUTER_API_KEY": "ph:openrouter-api-key", "OPENROUTER_BASE_URL": "http://192.0.2.1:7710/openrouter/api/v1",
			}, []string{"openrouter-api-key"}},
		{"a sign-in id is never delivered", []string{"claude-subscription"}, nil, nil, map[string]string{}, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var asked []string
			got := ProxyVariables(guest, tc.keys, tc.apis, deliveryOwn(tc.own...), proxyPlaceholderOf(&asked))
			if !maps.Equal(got, tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
			slices.Sort(asked)
			if !slices.Equal(asked, tc.asked) {
				t.Fatalf("placeholders asked for %v, want %v (only what is delivered)", asked, tc.asked)
			}
		})
	}
}

// TestProxyUpstream: every key id has one route, and the route of a prefix
// names it back.
func TestProxyUpstream(t *testing.T) {
	for id := range keyVariables {
		r, ok := proxyRoutes[id]
		if !ok || keyBaseVariables[id] == "" {
			t.Fatalf("%s has no route or base URL variable", id)
		}
		cred, origin, ok := ProxyUpstream(r.prefix)
		if !ok || cred != id || !strings.HasPrefix(origin, "https://") || strings.Count(origin, "/") != 2 {
			t.Errorf("prefix %s: %s %s %v", r.prefix, cred, origin, ok)
		}
	}
	if _, _, ok := ProxyUpstream("custom"); ok {
		t.Error("custom is not a provider prefix")
	}
}
