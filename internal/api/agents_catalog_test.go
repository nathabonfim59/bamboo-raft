package api

import (
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/agentcatalog"
	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TestPromptSpeed is the speed matrix without a database: each rule of
// promptSpeed on the embedded catalog.
func TestPromptSpeed(t *testing.T) {
	h := &AgentHandlers{catalog: agentcatalog.Default()}
	yes, no := new(true), new(false)
	str := func(s string) *string { return &s }
	saved := db.AgentSettings{Fast: map[string]bool{"gpt-6.1-sol": true, "gpt-5.6-terra": true, "claude-opus-5-5": false}}
	tests := []struct {
		name     string
		provider agentwire.Provider
		model    string
		fast     *bool
		speed    *string
		want     agentwire.Speed
		code     string
		msg      string // a substring of the refusal's message
	}{
		{"nothing", agentwire.ProviderCodex, "gpt-6.2-sol", nil, nil, "", "", ""},
		{"saved true applies", agentwire.ProviderCodex, "gpt-6.1-sol", nil, nil, agentwire.SpeedFast, "", ""},
		{"saved true without the tier is ignored", agentwire.ProviderCodex, "gpt-5.6-terra", nil, nil, "", "", ""},
		{"saved false applies", agentwire.ProviderClaude, "claude-opus-5-5", nil, nil, agentwire.SpeedStandard, "", ""},
		{"fast false beats saved", agentwire.ProviderCodex, "gpt-6.1-sol", no, nil, agentwire.SpeedStandard, "", ""},
		{"speed standard beats saved", agentwire.ProviderCodex, "gpt-6.1-sol", nil, str("standard"), agentwire.SpeedStandard, "", ""},
		{"fast", agentwire.ProviderCodex, "gpt-6.1-sol", yes, nil, agentwire.SpeedFast, "", ""},
		{"ultrafast", agentwire.ProviderCodex, "gpt-6.2-sol", nil, str("ultrafast"), agentwire.SpeedUltrafast, "", ""},
		{"fast with ultrafast agree", agentwire.ProviderCodex, "gpt-6.1-sol", yes, str("ultrafast"), agentwire.SpeedUltrafast, "", ""},
		{"fast with standard", agentwire.ProviderCodex, "gpt-6.1-sol", yes, str("standard"), "", apierr.CodeInvalidSpeed, ""},
		{"no fast with fast", agentwire.ProviderCodex, "gpt-6.1-sol", no, str("fast"), "", apierr.CodeInvalidSpeed, ""},
		{"bad speed", agentwire.ProviderCodex, "gpt-6.1-sol", nil, str("warp"), "", apierr.CodeInvalidSpeed, ""},
		{"fast without the tier", agentwire.ProviderCodex, "gpt-5.6-terra", yes, nil, "", apierr.CodeFastModeNotSupported, ""},
		{"fast on an unknown model", agentwire.ProviderCodex, "nope", yes, nil, "", apierr.CodeFastModeNotSupported, ""},
		{"fast with no model", agentwire.ProviderCodex, "", yes, nil, "", apierr.CodeFastModeNotSupported, "name a model in the prompt"},
		{"ultrafast with no model", agentwire.ProviderCodex, "", nil, str("ultrafast"), "", apierr.CodeUltrafastNotSupported, "defaultModel for this harness"},
		{"standard with no model", agentwire.ProviderCodex, "", nil, str("standard"), agentwire.SpeedStandard, "", ""},
		{"ultrafast without the tier", agentwire.ProviderClaude, "claude-opus-5-5", nil, str("ultrafast"), "", apierr.CodeUltrafastNotSupported, ""},
		{"ultrafast on an unknown model", agentwire.ProviderCodex, "nope", nil, str("ultrafast"), "", apierr.CodeUltrafastNotSupported, ""},
		{"standard on an unknown model", agentwire.ProviderCodex, "nope", nil, str("standard"), agentwire.SpeedStandard, "", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, apiErr := h.promptSpeed(saved, tt.provider, tt.model, tt.fast, tt.speed)
			if tt.code != "" {
				if apiErr == nil || apiErr.Code != tt.code || apiErr.Status != 400 || !strings.Contains(apiErr.Message, tt.msg) {
					t.Fatalf("promptSpeed error = %+v, want 400 %s mentioning %q", apiErr, tt.code, tt.msg)
				}
				return
			}
			if apiErr != nil || got != tt.want {
				t.Fatalf("promptSpeed = %q, %+v, want %q", got, apiErr, tt.want)
			}
		})
	}
}
