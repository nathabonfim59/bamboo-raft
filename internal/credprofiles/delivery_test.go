package credprofiles

import (
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// deliveryOwn is the own-variable function of a set of names.
func deliveryOwn(names ...string) func(string) bool {
	return func(n string) bool { return slices.Contains(names, n) }
}

func TestVariablesSelection(t *testing.T) {
	const (
		ant = "sk-ant-test-0001"
		oai = "sk-oai-test-0002"
		or  = "sk-or-test-0003"
		ds  = "sk-ds-test-0004"
		ms  = "sk-moon-test-0005"
		mi  = "sk-mis-test-0006"
	)
	cases := []struct {
		name string
		keys map[string]string
		apis []CustomAPIValue
		own  []string
		want map[string]string
	}{
		{"nothing", nil, nil, nil, map[string]string{}},
		{"anthropic and openai", map[string]string{"anthropic-api-key": ant, "openai-api-key": oai}, nil, nil,
			map[string]string{"ANTHROPIC_API_KEY": ant, "OPENAI_API_KEY": oai}},
		{"openrouter routes claude", map[string]string{"openrouter-api-key": or}, nil, nil,
			map[string]string{"OPENROUTER_API_KEY": or, "ANTHROPIC_BASE_URL": "https://openrouter.ai/api", "ANTHROPIC_AUTH_TOKEN": or}},
		{"deepseek routes claude", map[string]string{"deepseek-api-key": ds}, nil, nil,
			map[string]string{"DEEPSEEK_API_KEY": ds, "ANTHROPIC_BASE_URL": "https://api.deepseek.com/anthropic", "ANTHROPIC_AUTH_TOKEN": ds}},
		{"openrouter before deepseek", map[string]string{"openrouter-api-key": or, "deepseek-api-key": ds}, nil, nil,
			map[string]string{"OPENROUTER_API_KEY": or, "DEEPSEEK_API_KEY": ds, "ANTHROPIC_BASE_URL": "https://openrouter.ai/api", "ANTHROPIC_AUTH_TOKEN": or}},
		{"an anthropic key means no route", map[string]string{"anthropic-api-key": ant, "openrouter-api-key": or}, nil, nil,
			map[string]string{"ANTHROPIC_API_KEY": ant, "OPENROUTER_API_KEY": or}},
		{"kimi and vibe", map[string]string{"moonshot-api-key": ms, "mistral-api-key": mi}, nil, nil,
			map[string]string{"MOONSHOT_API_KEY": ms, "MISTRAL_API_KEY": mi}},
		{"every key under its name", map[string]string{
			"llmgateway-api-key": "l", "xai-api-key": "x", "opencode-api-key": "o"}, nil, nil,
			map[string]string{"LLMGATEWAY_API_KEY": "l", "XAI_API_KEY": "x", "OPENCODE_API_KEY": "o"}},
		{"a sign-in id is never delivered", map[string]string{"claude-subscription": "tok"}, nil, nil, map[string]string{}},
		{"own name wins", map[string]string{"openai-api-key": oai}, nil, []string{"OPENAI_API_KEY"}, map[string]string{}},
		{"own base URL keeps the key", map[string]string{"openai-api-key": oai}, nil, []string{"OPENAI_BASE_URL"},
			map[string]string{"OPENAI_API_KEY": oai}},
		{"own oauth token withholds the anthropic group", map[string]string{"anthropic-api-key": ant, "openai-api-key": oai}, nil,
			[]string{"CLAUDE_CODE_OAUTH_TOKEN"}, map[string]string{"OPENAI_API_KEY": oai}},
		{"own anthropic base URL withholds the route", map[string]string{"openrouter-api-key": or}, nil,
			[]string{"ANTHROPIC_BASE_URL"}, map[string]string{"OPENROUTER_API_KEY": or}},
		{"own anthropic key withholds the route", map[string]string{"deepseek-api-key": ds}, nil,
			[]string{"ANTHROPIC_API_KEY"}, map[string]string{"DEEPSEEK_API_KEY": ds}},
		{"custom apis", nil, []CustomAPIValue{{Name: "ACME_TOKEN", Value: "v1", BaseURL: "https://api.acme.example"}}, nil,
			map[string]string{"ACME_TOKEN": "v1", "ACME_TOKEN_BASE_URL": "https://api.acme.example"}},
		{"own name wins over a custom api", nil, []CustomAPIValue{{Name: "ACME_TOKEN", Value: "v1", BaseURL: "https://api.acme.example"}},
			[]string{"ACME_TOKEN"}, map[string]string{"ACME_TOKEN_BASE_URL": "https://api.acme.example"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := Variables(tc.keys, tc.apis, deliveryOwn(tc.own...))
			if !maps.Equal(got, tc.want) {
				t.Fatalf("names %v, want %v", slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(tc.want)))
			}
		})
	}
}

// TestVariablesNilOwn: no own variables is the same as none set.
func TestVariablesNilOwn(t *testing.T) {
	got := Variables(map[string]string{"openai-api-key": "k"}, nil, nil)
	if got["OPENAI_API_KEY"] != "k" || len(got) != 1 {
		t.Fatalf("got %d variables", len(got))
	}
}

// TestKeyVariablesCoverEveryAPIKey: every storable key has a variable.
func TestKeyVariablesCoverEveryAPIKey(t *testing.T) {
	for _, id := range APIKeyIDs() {
		if _, ok := KeyVariable(id); !ok {
			t.Errorf("%s has no variable", id)
		}
	}
	for _, id := range []string{"claude-subscription", "codex-bedrock", "nope"} {
		if _, ok := KeyVariable(id); ok {
			t.Errorf("%s has a variable", id)
		}
	}
}

func TestConfigured(t *testing.T) {
	cases := []struct {
		name      string
		p         agentwire.Provider
		connected []string
		own       []string
		want      bool
	}{
		{"claude anthropic", agentwire.ProviderClaude, []string{"anthropic-api-key"}, nil, true},
		{"claude openrouter", agentwire.ProviderClaude, []string{"openrouter-api-key"}, nil, true},
		{"claude deepseek", agentwire.ProviderClaude, []string{"deepseek-api-key"}, nil, true},
		{"claude openai only", agentwire.ProviderClaude, []string{"openai-api-key"}, nil, false},
		{"claude own oauth", agentwire.ProviderClaude, nil, []string{"CLAUDE_CODE_OAUTH_TOKEN"}, true},
		{"claude own base url alone withholds the profile", agentwire.ProviderClaude, []string{"anthropic-api-key"}, []string{"ANTHROPIC_BASE_URL"}, false},
		{"codex openai", agentwire.ProviderCodex, []string{"openai-api-key"}, nil, true},
		{"codex openrouter is not enough", agentwire.ProviderCodex, []string{"openrouter-api-key", "deepseek-api-key"}, nil, false},
		{"codex own key", agentwire.ProviderCodex, nil, []string{"OPENAI_API_KEY"}, true},
		{"pi any multi-vendor", agentwire.ProviderPi, []string{"xai-api-key"}, nil, true},
		{"pi own gemini", agentwire.ProviderPi, nil, []string{"GEMINI_API_KEY"}, true},
		{"opencode moonshot is not one", agentwire.ProviderOpenCode, []string{"moonshot-api-key"}, nil, false},
		{"prime openrouter", agentwire.ProviderPrimeAgent, []string{"openrouter-api-key"}, nil, true},
		{"kimi moonshot", agentwire.ProviderKimi, []string{"moonshot-api-key"}, nil, true},
		{"kimi nothing", agentwire.ProviderKimi, []string{"openai-api-key"}, []string{"OPENAI_API_KEY"}, false},
		{"vibe mistral", agentwire.ProviderMistral, []string{"mistral-api-key"}, nil, true},
		{"antigravity never", agentwire.ProviderAntigravity, []string{"anthropic-api-key"}, nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var own func(string) bool
			if tc.own != nil {
				own = deliveryOwn(tc.own...)
			}
			if got := Configured(tc.p, tc.connected, own); got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

// TestConfiguredMatchesVariables: a harness that Configured calls configured
// from the profile alone gets a variable it reads from Variables.
func TestConfiguredMatchesVariables(t *testing.T) {
	reads := map[agentwire.Provider][]string{
		agentwire.ProviderClaude:  {"ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN"},
		agentwire.ProviderCodex:   {"OPENAI_API_KEY"},
		agentwire.ProviderKimi:    {"MOONSHOT_API_KEY"},
		agentwire.ProviderMistral: {"MISTRAL_API_KEY"},
		agentwire.ProviderPi: {"ANTHROPIC_API_KEY", "OPENAI_API_KEY", "OPENROUTER_API_KEY", "LLMGATEWAY_API_KEY",
			"MISTRAL_API_KEY", "XAI_API_KEY", "OPENCODE_API_KEY", "DEEPSEEK_API_KEY"},
	}
	for _, id := range APIKeyIDs() {
		vars := Variables(map[string]string{id: "k"}, nil, nil)
		for p, names := range reads {
			has := slices.ContainsFunc(names, func(n string) bool { return vars[n] != "" })
			if got := Configured(p, []string{id}, nil); got != has {
				t.Errorf("%s with only %s: configured %v, a variable it reads %v", p, id, got, has)
			}
		}
	}
}

func TestNotConfiguredMessage(t *testing.T) {
	for _, p := range agentwire.Providers() {
		m := NotConfiguredMessage(p)
		if !strings.HasPrefix(m, "Prompting is locked until ") || !strings.Contains(m, "is configured") {
			t.Errorf("%s: %q", p, m)
		}
	}
	if m := NotConfiguredMessage(agentwire.ProviderCodex); !strings.Contains(m, "Codex") {
		t.Errorf("codex: %q", m)
	}
}
