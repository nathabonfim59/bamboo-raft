package agentcatalog

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

func TestDefaultIsValidAndSourced(t *testing.T) {
	c := Default()
	got := map[agentwire.Provider]bool{}
	for _, p := range c.Providers() {
		got[p.Provider] = true
		if len(p.Models) > 0 && len(p.Sources) == 0 {
			t.Errorf("%s lists models and names no source", p.Provider)
		}
		for _, m := range p.Models {
			if len(m.ReasoningEfforts) != 0 {
				t.Errorf("%s/%s: reasoning efforts are listed with no source", p.Provider, m.ID)
			}
		}
	}
	// Every harness that can be installed has an entry (possibly with no
	// models), and the file lists no harness the product does not know.
	for _, p := range agentwire.Providers() {
		if _, installable := p.Installer(); installable && !got[p] {
			t.Errorf("the embedded catalog has no entry for %s", p)
		}
		delete(got, p)
	}
	for p := range got {
		t.Errorf("the embedded catalog lists %s, which agentwire does not know", p)
	}
	if !c.Supports(agentwire.ProviderCodex, "gpt-6.2-sol", TierUltrafast) {
		t.Error("gpt-6.2-sol should have ultrafast under codex")
	}
	if !c.Supports(agentwire.ProviderCodex, "gpt-6.1-sol", TierFast) {
		t.Error("gpt-6.1-sol should have fast mode under codex")
	}
}

func TestParse(t *testing.T) {
	const ok = `{"providers":[{"provider":"codex","defaultModel":"a","models":[
		{"id":"a","name":"A","reasoningEfforts":["low"],"fastMode":true,"ultrafastMode":false}]}]}`
	tests := []struct {
		name string
		in   string
		want string // substring of the error; empty: valid
	}{
		{"valid", ok, ""},
		{"empty catalog", `{"providers":[]}`, ""},
		{"not json", `nope`, "not a catalog document"},
		{"unknown member", `{"providers":[],"extra":1}`, "not a catalog document"},
		{"alias refused", `{"providers":[{"provider":"claude-code","defaultModel":"","models":[]}]}`, "not canonical"},
		{"unknown provider", `{"providers":[{"provider":"zed","defaultModel":"","models":[]}]}`, "not canonical"},
		{"duplicate provider", `{"providers":[{"provider":"pi","defaultModel":"","models":[]},{"provider":"pi","defaultModel":"","models":[]}]}`, "listed twice"},
		{"duplicate model", `{"providers":[{"provider":"pi","defaultModel":"a","models":[
			{"id":"a","name":"A","reasoningEfforts":[]},{"id":"a","name":"B","reasoningEfforts":[]}]}]}`, "listed twice"},
		{"empty id", `{"providers":[{"provider":"pi","defaultModel":"","models":[{"id":"","name":"A","reasoningEfforts":[]}]}]}`, "empty"},
		{"control char in name", `{"providers":[{"provider":"pi","defaultModel":"a","models":[{"id":"a","name":"A\u0007","reasoningEfforts":[]}]}]}`, "control"},
		{"bad effort", `{"providers":[{"provider":"pi","defaultModel":"a","models":[{"id":"a","name":"A","reasoningEfforts":["turbo"]}]}]}`, "reasoning effort"},
		{"repeated effort", `{"providers":[{"provider":"pi","defaultModel":"a","models":[{"id":"a","name":"A","reasoningEfforts":["low","low"]}]}]}`, "twice"},
		{"default not a model", `{"providers":[{"provider":"pi","defaultModel":"b","models":[{"id":"a","name":"A","reasoningEfforts":[]}]}]}`, "defaultModel"},
		{"default without models", `{"providers":[{"provider":"pi","defaultModel":"b","models":[]}]}`, "defaultModel"},
		{"empty default and sources", `{"providers":[{"provider":"pi","defaultModel":"","sources":["x"],"models":[{"id":"a","name":"A","reasoningEfforts":[]}]}]}`, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse([]byte(tt.in))
			switch {
			case tt.want == "" && err != nil:
				t.Fatalf("Parse: %v", err)
			case tt.want != "" && (err == nil || !strings.Contains(err.Error(), tt.want)):
				t.Fatalf("Parse error = %v, want it to contain %q", err, tt.want)
			}
		})
	}
}

func TestLoad(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "good.json")
	if err := os.WriteFile(good, []byte(`{"providers":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(good); err != nil {
		t.Fatalf("Load good: %v", err)
	}
	bad := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(bad, []byte(`{"providers":[{"provider":"x"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(bad); err == nil || !strings.Contains(err.Error(), bad) {
		t.Fatalf("Load bad = %v, want an error naming the file", err)
	}
	big := filepath.Join(dir, "big.json")
	if err := os.WriteFile(big, make([]byte, MaxFileBytes+1), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(big); err == nil {
		t.Fatal("Load of an oversized file succeeded")
	}
	for _, p := range []string{filepath.Join(dir, "missing.json"), dir} {
		if _, err := Load(p); err == nil {
			t.Fatalf("Load(%s) succeeded", p)
		}
	}
}

func TestTiers(t *testing.T) {
	c, err := Parse([]byte(`{"providers":[
		{"provider":"codex","defaultModel":"s","models":[
			{"id":"s","name":"S","reasoningEfforts":[],"fastMode":true,"ultrafastMode":true},
			{"id":"p","name":"P","reasoningEfforts":[],"fastMode":false,"ultrafastMode":false}]},
		{"provider":"pi","defaultModel":"s","models":[
			{"id":"s","name":"S","reasoningEfforts":[],"fastMode":false,"ultrafastMode":false},
			{"id":"f","name":"F","reasoningEfforts":[],"fastMode":true,"ultrafastMode":false}]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		provider agentwire.Provider
		id       string
		tier     Tier
		want     bool
	}{
		{agentwire.ProviderCodex, "s", TierFast, true},
		{agentwire.ProviderCodex, "s", TierUltrafast, true},
		{agentwire.ProviderCodex, "p", TierFast, false},
		{agentwire.ProviderPi, "s", TierFast, false},
		{agentwire.ProviderPi, "f", TierFast, true},
		{agentwire.ProviderPi, "f", TierUltrafast, false},
		{agentwire.ProviderPi, "unknown", TierFast, false},
		{agentwire.ProviderKimi, "s", TierFast, false},
	}
	for _, tt := range tests {
		if got := c.Supports(tt.provider, tt.id, tt.tier); got != tt.want {
			t.Errorf("Supports(%s, %s, %d) = %v, want %v", tt.provider, tt.id, tt.tier, got, tt.want)
		}
	}
	if !c.SupportsAny("f", TierFast) || c.SupportsAny("p", TierFast) || c.SupportsAny("zz", TierFast) {
		t.Error("SupportsAny wrong")
	}
	if got := c.WithTier(agentwire.ProviderCodex, TierFast); !slices.Equal(got, []string{"s"}) {
		t.Errorf("WithTier = %v", got)
	}
	if got := c.AnyWithTier(TierFast); !slices.Equal(got, []string{"f", "s"}) {
		t.Errorf("AnyWithTier = %v", got)
	}
}

func TestReturnedCopiesAreIndependent(t *testing.T) {
	c, err := Parse([]byte(`{"providers":[{"provider":"codex","defaultModel":"a","models":[
		{"id":"a","name":"A","reasoningEfforts":["low","high"],"fastMode":true,"ultrafastMode":false}]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	ps := c.Providers()
	ps[0].Models[0].ID = "changed"
	ps[0].Models[0].ReasoningEfforts[0] = "changed"
	again := c.Providers()
	if again[0].Models[0].ID != "a" || again[0].Models[0].ReasoningEfforts[0] != "low" {
		t.Fatal("a change to a returned copy reached the catalog")
	}
	m, _ := c.Model(agentwire.ProviderCodex, "a")
	m.ReasoningEfforts[1] = "changed"
	if got, _ := c.Model(agentwire.ProviderCodex, "a"); got.ReasoningEfforts[1] != "high" {
		t.Fatal("a change to a model returned by Model reached the catalog")
	}
}

func TestAliasesAndActivityNames(t *testing.T) {
	for _, p := range agentwire.Providers() {
		for _, a := range Aliases(p) {
			if got, ok := agentwire.ParseProvider(a); !ok || got != p {
				t.Errorf("alias %q of %s parses to %q, %v", a, p, got, ok)
			}
		}
		want := string(p)
		if p == agentwire.ProviderClaude {
			want = "claude-code"
		}
		if got := ActivityName(p); got != want {
			t.Errorf("ActivityName(%s) = %q, want %q", p, got, want)
		}
	}
	// Every alias the parser knows is listed.
	for _, a := range []string{"claude-code", "prime", "kimi-code", "agy"} {
		p, _ := agentwire.ParseProvider(a)
		if !slices.Contains(Aliases(p), a) {
			t.Errorf("alias %q missing from Aliases(%s)", a, p)
		}
	}
}
