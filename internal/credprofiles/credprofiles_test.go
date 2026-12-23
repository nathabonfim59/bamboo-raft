package credprofiles

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"uuid"
)

func TestKindOf(t *testing.T) {
	for _, id := range APIKeyIDs() {
		if KindOf(id) != KindAPIKey {
			t.Errorf("%s is not an API key", id)
		}
	}
	for _, id := range []string{"claude-subscription", "chatgpt-subscription", "kimi-subscription", "mistral-vibe-subscription", "grok-subscription"} {
		if KindOf(id) != KindSignIn {
			t.Errorf("%s is not a sign-in", id)
		}
	}
	for _, id := range []string{"claude-bedrock", "codex-bedrock"} {
		if KindOf(id) != KindBedrock {
			t.Errorf("%s is not Bedrock", id)
		}
	}
	for _, id := range []string{"", "gemini-api-key", "Anthropic-API-Key", "anthropic-api-key "} {
		if KindOf(id) != KindUnknown {
			t.Errorf("%q is known", id)
		}
	}
	if got := len(IDs()); got != 16 {
		t.Errorf("the enum has %d ids, want 16", got)
	}
	ids := IDs()
	ids[0] = "changed"
	if IDs()[0] == "changed" {
		t.Error("IDs shares its slice")
	}
}

func TestValidateValue(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  error
	}{
		{"key", "sk-ant-api03-AbC_123-xyz", nil},
		{"unicode printable", "clé-secrète", nil},
		{"limit", strings.Repeat("k", MaxValueLen), nil},
		{"empty", "", ErrValueEmpty},
		{"over the limit", strings.Repeat("k", MaxValueLen+1), ErrValueTooLong},
		{"space", "a b", ErrValueSpaces},
		{"tab", "a\tb", ErrValueSpaces},
		{"newline", "a\nb", ErrValueSpaces},
		{"nbsp", "a\u00a0b", ErrValueSpaces},
		{"control", "a\x01b", ErrValueNotPrint},
		{"nul", "a\x00b", ErrValueNotPrint},
		{"bad utf-8", "a\xffb", ErrValueNotPrint},
	}
	for _, tc := range tests {
		err := ValidateValue(tc.value)
		if !errors.Is(err, tc.want) {
			t.Errorf("%s: %v, want %v", tc.name, err, tc.want)
		}
		if err != nil && tc.value != "" && strings.Contains(err.Error(), tc.value) {
			t.Errorf("%s: the error holds the value", tc.name)
		}
	}
}

func TestLabel(t *testing.T) {
	tests := []struct{ key, want string }{
		{"sk-ant-api03-abcdWXYZ", "…WXYZ"},
		{"123456789012", "…9012"},
		{"12345678901", "…"},
		{"short", "…"},
		{"", "…"},
		{"clé-secrète-0123", "…0123"},
	}
	for _, tc := range tests {
		if got := Label(tc.key); got != tc.want {
			t.Errorf("Label(%q) = %q, want %q", tc.key, got, tc.want)
		}
	}
}

func TestValidateProfileName(t *testing.T) {
	for _, ok := range []string{"default", "work", "a", "My.Profile_1-x", strings.Repeat("a", MaxProfileNameLen)} {
		if err := ValidateProfileName(ok); err != nil {
			t.Errorf("%q: %v", ok, err)
		}
	}
	for _, bad := range []string{"", "a b", "a/b", "é", strings.Repeat("a", MaxProfileNameLen+1), "a\n"} {
		if err := ValidateProfileName(bad); !errors.Is(err, ErrProfileName) {
			t.Errorf("%q: %v", bad, err)
		}
	}
}

func TestValidateCustomAPIName(t *testing.T) {
	for _, ok := range []string{"STRIPE_KEY", "_X", "A", "API_TOKEN_2", strings.Repeat("A", 64), "ANTHROPICX"} {
		if err := ValidateCustomAPIName(ok); err != nil {
			t.Errorf("%q: %v", ok, err)
		}
	}
	for _, bad := range []string{"", "lower", "1ABC", "A-B", strings.Repeat("A", 65), "A B"} {
		if err := ValidateCustomAPIName(bad); !errors.Is(err, ErrCustomName) {
			t.Errorf("%q: %v, want ErrCustomName", bad, err)
		}
	}
	reserved := []string{"FOO_BASE_URL", "_BASE_URL", "STRIPE_KEY_BASE_URL"}
	for _, p := range ReservedPrefixes() {
		reserved = append(reserved, p+"KEY")
	}
	for _, p := range []string{"ANTHROPIC_", "OPENAI_", "AWS_"} {
		if !slices.Contains(ReservedPrefixes(), p) {
			t.Errorf("%s is not reserved", p)
		}
	}
	for _, name := range reserved {
		if err := ValidateCustomAPIName(name); !errors.Is(err, ErrCustomReserved) {
			t.Errorf("%q: %v, want ErrCustomReserved", name, err)
		}
	}
}

func TestNormalizeBaseURL(t *testing.T) {
	good := map[string]string{
		"https://api.example.com/v1":      "https://api.example.com/v1",
		"https://API.Example.com:443/v1":  "https://api.example.com/v1",
		"https://api.example.com":         "https://api.example.com",
		"https://api.example.com/a/b/":    "https://api.example.com/a/b/",
		"https://sub.api.example.co.uk/x": "https://sub.api.example.co.uk/x",
	}
	for in, want := range good {
		got, err := NormalizeBaseURL(in)
		if err != nil || got != want {
			t.Errorf("%q = %q, %v; want %q", in, got, err, want)
		}
	}
	for _, bad := range []string{
		"", "api.example.com", "http://api.example.com/v1", "ftp://api.example.com", "https://api.example.com:8443/v1",
		"https://127.0.0.1/v1", "https://[::1]/v1", "https://203.0.113.7/v1", "https://10.0.0.1/", "https://8.8.8.8/",
		"https://localhost/v1", "https://svc.internal/v1", "https://u:p@api.example.com/", "https://api.example.com/#x",
		"https://api.example.com/v1?key=1", "https://api.example.com/v1?", "https://exämple.com/", "https://2130706433/",
		"https://" + strings.Repeat("a", 2100) + ".com/",
	} {
		got, err := NormalizeBaseURL(bad)
		if err == nil {
			t.Errorf("%q accepted as %q", bad, got)
			continue
		}
		if !strings.HasPrefix(err.Error(), "baseUrl") {
			t.Errorf("%q: error %q does not start with baseUrl", bad, err)
		}
		if strings.Contains(err.Error(), "example.com") || strings.Contains(err.Error(), "203.0.113.7") {
			t.Errorf("%q: the error quotes the URL: %v", bad, err)
		}
	}
}

// TestNormalizeBaseURLPrivateNetworks: with the LAN rule a base URL may be
// http, use any port and name a private network or a name; loopback,
// link-local, metadata, unspecified, multicast, user info, query and fragment
// stay refused. Without the rule the same URLs are refused.
func TestNormalizeBaseURLPrivateNetworks(t *testing.T) {
	good := map[string]string{
		"http://10.0.0.5:8080/v1":          "http://10.0.0.5:8080/v1",
		"http://192.168.1.20/v1":           "http://192.168.1.20/v1",
		"http://172.16.0.9:80/v1":          "http://172.16.0.9/v1",
		"https://100.64.1.2:8443/v1":       "https://100.64.1.2:8443/v1",
		"http://[fd12:3456::1]:11434/v1":   "http://[fd12:3456::1]:11434/v1",
		"http://llm.lan:11434/v1":          "http://llm.lan:11434/v1",
		"https://API.Example.com:443/v1":   "https://api.example.com/v1",
		"http://svc.internal:9000/openai/": "http://svc.internal:9000/openai/",
	}
	for in, want := range good {
		got, err := NormalizeBaseURLFor(in, true)
		if err != nil || got != want {
			t.Errorf("on: %q = %q, %v; want %q", in, got, err, want)
		}
		if _, err := NormalizeBaseURLFor(in, false); err == nil && in != "https://API.Example.com:443/v1" {
			t.Errorf("off: %q accepted", in)
		}
	}
	for _, bad := range []string{
		"http://127.0.0.1:8080/v1", "http://[::1]/v1", "http://[::ffff:127.0.0.1]/v1", "http://localhost:8080/v1",
		"http://a.localhost/v1", "http://169.254.169.254/latest", "http://[fe80::1]/v1", "http://[fd00:ec2::254]/",
		"http://0.0.0.0/v1", "http://[::]/v1", "http://224.0.0.1/v1", "http://255.255.255.255/v1", "http://2130706433/",
		"http://u:p@10.0.0.5/", "http://10.0.0.5/v1?key=1", "http://10.0.0.5/v1#x", "ftp://10.0.0.5/v1", "http://10.0.0.5:0/v1",
	} {
		got, err := NormalizeBaseURLFor(bad, true)
		if err == nil {
			t.Errorf("on: %q accepted as %q", bad, got)
			continue
		}
		if !strings.HasPrefix(err.Error(), "baseUrl") || strings.Contains(err.Error(), "10.0.0.5") {
			t.Errorf("on: %q: bad error %q", bad, err)
		}
	}
}

func TestCanManage(t *testing.T) {
	a, b := uuid.NewV7(), uuid.NewV7()
	if !CanManage(a, a) || CanManage(a, b) || CanManage(uuid.Nil(), uuid.Nil()) {
		t.Fatal("CanManage is not the owner rule")
	}
}
