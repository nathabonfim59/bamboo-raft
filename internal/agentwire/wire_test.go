package agentwire

import (
	"os"
	"slices"
	"strings"
	"testing"
)

func TestParseProvider(t *testing.T) {
	t.Parallel()
	tests := []struct {
		in   string
		want Provider
		ok   bool
	}{
		{"claude", ProviderClaude, true},
		{"codex", ProviderCodex, true},
		{"pi", ProviderPi, true},
		{"opencode", ProviderOpenCode, true},
		{"prime-agent", ProviderPrimeAgent, true},
		{"kimi", ProviderKimi, true},
		{"mistral", ProviderMistral, true},
		{"antigravity", ProviderAntigravity, true},
		{"claude-code", ProviderClaude, true},
		{"prime", ProviderPrimeAgent, true},
		{"kimi-code", ProviderKimi, true},
		{"agy", ProviderAntigravity, true},
		{"", "", false},
		{"Claude", "Claude", false},
		{"gemini", "gemini", false},
		{" claude", " claude", false},
	}
	for _, tt := range tests {
		got, ok := ParseProvider(tt.in)
		if ok != tt.ok {
			t.Errorf("ParseProvider(%q) ok = %v, want %v", tt.in, ok, tt.ok)
			continue
		}
		if ok && got != tt.want {
			t.Errorf("ParseProvider(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

func TestProvidersAreCanonical(t *testing.T) {
	t.Parallel()
	want := []Provider{"claude", "codex", "pi", "opencode", "prime-agent", "kimi", "mistral", "antigravity"}
	if got := Providers(); !slices.Equal(got, want) {
		t.Fatalf("Providers() = %v, want %v", got, want)
	}
	for _, p := range Providers() {
		got, ok := ParseProvider(string(p))
		if !ok || got != p {
			t.Errorf("ParseProvider(%q) = %q, %v; canonical names must parse to themselves", p, got, ok)
		}
	}
}

// TestEnumLists checks that every enum lists exactly its documented values,
// that each listed value is valid, and that unknown values are not.
func TestEnumLists(t *testing.T) {
	t.Parallel()
	check := func(t *testing.T, name string, got []string, want []string, valid func(string) bool) {
		t.Helper()
		if !slices.Equal(got, want) {
			t.Errorf("%s list = %v, want %v", name, got, want)
		}
		for _, v := range want {
			if !valid(v) {
				t.Errorf("%s %q must be valid", name, v)
			}
		}
		for _, v := range []string{"", "bogus", "CLAUDE", " "} {
			if valid(v) {
				t.Errorf("%s %q must not be valid", name, v)
			}
		}
	}
	strs := func(n int, at func(int) string) []string {
		out := make([]string, n)
		for i := range n {
			out[i] = at(i)
		}
		return out
	}
	t.Run("Provider", func(t *testing.T) {
		l := Providers()
		check(t, "Provider", strs(len(l), func(i int) string { return string(l[i]) }),
			[]string{"claude", "codex", "pi", "opencode", "prime-agent", "kimi", "mistral", "antigravity"},
			func(s string) bool { return Provider(s).Valid() })
	})
	t.Run("PromptStatus", func(t *testing.T) {
		l := PromptStatuses()
		check(t, "PromptStatus", strs(len(l), func(i int) string { return string(l[i]) }),
			[]string{"sending", "queued", "running", "finished", "failed", "interrupted"},
			func(s string) bool { return PromptStatus(s).Valid() })
	})
	t.Run("SteerMode", func(t *testing.T) {
		l := SteerModes()
		check(t, "SteerMode", strs(len(l), func(i int) string { return string(l[i]) }),
			[]string{"native", "native-continued", "fallback", "late"},
			func(s string) bool { return SteerMode(s).Valid() })
	})
	t.Run("SteerRefusal", func(t *testing.T) {
		l := SteerRefusals()
		check(t, "SteerRefusal", strs(len(l), func(i int) string { return string(l[i]) }),
			[]string{"turn_ended", "turn_not_started", "no_turn", "not_running", "delivery_failed"},
			func(s string) bool { return SteerRefusal(s).Valid() })
	})
	t.Run("Speed", func(t *testing.T) {
		l := Speeds()
		check(t, "Speed", strs(len(l), func(i int) string { return string(l[i]) }),
			[]string{"standard", "fast", "ultrafast"},
			func(s string) bool { return Speed(s).Valid() })
	})
	t.Run("CommandKind", func(t *testing.T) {
		l := CommandKinds()
		check(t, "CommandKind", strs(len(l), func(i int) string { return string(l[i]) }),
			[]string{"prompt", "steer", "interrupt", "install"},
			func(s string) bool { return CommandKind(s).Valid() })
	})
	t.Run("ItemKind", func(t *testing.T) {
		l := ItemKinds()
		check(t, "ItemKind", strs(len(l), func(i int) string { return string(l[i]) }),
			[]string{"event", "delta", "run", "steer_result", "conversation"},
			func(s string) bool { return ItemKind(s).Valid() })
	})
	t.Run("EventType", func(t *testing.T) {
		l := EventTypes()
		check(t, "EventType", strs(len(l), func(i int) string { return string(l[i]) }),
			[]string{"prompt", "response", "steer", "usage_limit", "compaction_complete"},
			func(s string) bool { return EventType(s).Valid() })
	})
}

func TestPromptStatusDone(t *testing.T) {
	t.Parallel()
	tests := []struct {
		s    PromptStatus
		want bool
	}{
		{PromptSending, false},
		{PromptQueued, false},
		{PromptRunning, false},
		{PromptFinished, true},
		{PromptFailed, true},
		{PromptInterrupted, true},
		{"", false},
		{"bogus", false},
	}
	for _, tt := range tests {
		if got := tt.s.Done(); got != tt.want {
			t.Errorf("PromptStatus(%q).Done() = %v, want %v", tt.s, got, tt.want)
		}
	}
}

func TestSteerModeNative(t *testing.T) {
	t.Parallel()
	tests := []struct {
		m    SteerMode
		want bool
	}{
		{SteerNative, true},
		{SteerNativeContinued, true},
		{SteerFallback, false},
		{SteerLate, false},
		{"", false},
		{"bogus", false},
	}
	for _, tt := range tests {
		if got := tt.m.Native(); got != tt.want {
			t.Errorf("SteerMode(%q).Native() = %v, want %v", tt.m, got, tt.want)
		}
	}
}

func TestBearer(t *testing.T) {
	t.Parallel()
	const tok = "abcdefghijklmnopqrstuvwxyz012345"
	if got := BearerHeader(tok); got != "Bearer "+tok {
		t.Fatalf("BearerHeader = %q", got)
	}
	tests := []struct {
		name   string
		header string
		want   string
		ok     bool
	}{
		{"canonical", "Bearer " + tok, tok, true},
		{"lowercase scheme", "bearer " + tok, tok, true},
		{"upper scheme", "BEARER " + tok, tok, true},
		{"empty", "", "", false},
		{"scheme only", "Bearer", "", false},
		{"scheme and space", "Bearer ", "", false},
		{"other scheme", "Basic " + tok, "", false},
		{"no space", "Bearer" + tok, "", false},
		{"token with space", "Bearer " + tok + " extra", "", false},
		{"token with tab", "Bearer a\tb", "", false},
		{"bare token", tok, "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := ParseBearer(tt.header)
			if ok != tt.ok || got != tt.want {
				t.Errorf("ParseBearer(%q) = %q, %v; want %q, %v", tt.header, got, ok, tt.want, tt.ok)
			}
		})
	}
}

// TestRoutePatterns checks that the server's patterns and the agent server's
// paths are the same route: the pattern with {sandboxId} filled in with "self".
func TestRoutePatterns(t *testing.T) {
	t.Parallel()
	tests := []struct{ name, path, pattern string }{
		{"hello", PathHello, PatternHello},
		{"events", PathEvents, PatternEvents},
	}
	for _, tt := range tests {
		if got := strings.Replace(tt.pattern, "{sandboxId}", "self", 1); got != tt.path {
			t.Errorf("%s: pattern with self = %q, want the path %q", tt.name, got, tt.path)
		}
		if strings.Contains(tt.path, "{") {
			t.Errorf("%s: path %q must be concrete", tt.name, tt.path)
		}
		if !strings.HasPrefix(tt.pattern, "/api/bbraft/sandboxes/{sandboxId}/agent/") {
			t.Errorf("%s: pattern %q is not under the sandbox's agent routes", tt.name, tt.pattern)
		}
	}
}

// TestLimits pins the constants the protocol documents, so that a change is a
// decision and not an accident.
func TestLimits(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		got, want int
	}{
		{"RunnerPort", RunnerPort, 7999},
		{"MaxCallBody", MaxCallBody, 1 << 20},
		{"MaxBatchBytes", MaxBatchBytes, 960 << 10},
		{"MaxEventBytes", MaxEventBytes, 900 << 10},
		{"MaxToolResultBytes", MaxToolResultBytes, 256 << 10},
		{"MaxImageBytes", MaxImageBytes, 256 << 10},
		{"MaxItemsPerBatch", MaxItemsPerBatch, 512},
		{"MaxPromptBytes", MaxPromptBytes, 256 << 10},
		{"MaxSteerBytes", MaxSteerBytes, 64 << 10},
		{"MaxIDLen", MaxIDLen, 128},
		{"MaxConversationsInHello", MaxConversationsInHello, 1000},
		{"PreviewChars", PreviewChars, 80},
	}
	for _, tt := range tests {
		if tt.got != tt.want {
			t.Errorf("%s = %d, want %d", tt.name, tt.got, tt.want)
		}
	}
	if MaxBatchBytes >= MaxCallBody || MaxEventBytes >= MaxBatchBytes {
		t.Error("limits must nest: event < batch < call body")
	}
	routes := []struct{ name, got, want string }{
		{"PathCommands", PathCommands, "/v1/commands"},
		{"PathHealth", PathHealth, "/v1/health"},
		{"PathHello", PathHello, "/api/bbraft/sandboxes/self/agent/hello"},
		{"PathEvents", PathEvents, "/api/bbraft/sandboxes/self/agent/events"},
		{"PatternHello", PatternHello, "/api/bbraft/sandboxes/{sandboxId}/agent/hello"},
		{"PatternEvents", PatternEvents, "/api/bbraft/sandboxes/{sandboxId}/agent/events"},
		{"TypeAgentHello", TypeAgentHello, "agent.hello"},
		{"TypeAgentEvents", TypeAgentEvents, "agent.events"},
		{"TokenHeader", TokenHeader, "Authorization"},
		{"TokenScheme", TokenScheme, "Bearer"},
	}
	for _, tt := range routes {
		if tt.got != tt.want {
			t.Errorf("%s = %q, want %q", tt.name, tt.got, tt.want)
		}
	}
}

func TestParseProviderList(t *testing.T) {
	t.Parallel()
	tests := []struct {
		in      string
		want    []Provider
		unknown []string
	}{
		{in: ""},
		{in: " , ,"},
		{in: "pi", want: []Provider{ProviderPi}},
		{in: " Claude-Code , PRIME,pi,pi", want: []Provider{ProviderClaude, ProviderPrimeAgent, ProviderPi}},
		{in: "opencode,nope,Other", want: []Provider{ProviderOpenCode}, unknown: []string{"nope", "Other"}},
	}
	for _, tt := range tests {
		got, unknown := ParseProviderList(tt.in)
		if !slices.Equal(got, tt.want) || !slices.Equal(unknown, tt.unknown) {
			t.Errorf("ParseProviderList(%q) = %v, %v; want %v, %v", tt.in, got, unknown, tt.want, tt.unknown)
		}
	}
}

// TestInstallers: every provider with an installer maps to a script in
// images/agents, every script there is some provider's, and a provider with
// none (antigravity) is refused for a pool's set. Without the table the warm
// pool asked bbraft-agents to install "prime-agent", which has no script.
func TestInstallers(t *testing.T) {
	t.Parallel()
	entries, err := os.ReadDir("../../images/agents")
	if err != nil {
		t.Fatal(err)
	}
	scripts := map[string]bool{}
	for _, e := range entries {
		if name, ok := strings.CutSuffix(e.Name(), ".sh"); ok {
			scripts[name] = true
		}
	}
	used := map[string]bool{}
	for _, p := range Providers() {
		name, ok := p.Installer()
		if !ok {
			if p != ProviderAntigravity {
				t.Errorf("%s has no installer", p)
			}
			continue
		}
		if !scripts[name] {
			t.Errorf("%s installs as %q: there is no images/agents/%s.sh", p, name, name)
		}
		used[name] = true
		if got := p.InstallerName(); got != name {
			t.Errorf("%s: InstallerName = %q, want %q", p, got, name)
		}
	}
	for name := range scripts {
		if !used[name] {
			t.Errorf("images/agents/%s.sh belongs to no provider", name)
		}
	}
	if name, _ := ProviderPrimeAgent.Installer(); name != "prime" {
		t.Errorf("prime-agent installs as %q, want prime", name)
	}
	if _, err := PoolAgentSet([]string{"pi", "antigravity"}); err == nil {
		t.Error("PoolAgentSet accepted antigravity, which has no installer")
	}
	if _, err := PoolAgentSet([]string{"nope"}); err == nil {
		t.Error("PoolAgentSet accepted an unknown provider")
	}
	set, err := PoolAgentSet([]string{"prime", "PI", "pi", "claude-code"})
	if err != nil || PoolAgentKey(set) != "claude,pi,prime-agent" {
		t.Errorf("PoolAgentSet = %v, %v, want claude,pi,prime-agent", set, err)
	}
}
