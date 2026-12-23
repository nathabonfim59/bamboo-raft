package api

// POST /prompt never decides from the agent server's hello whether a harness
// has a credential (agents.go): the hello's answer may be a recheck old (a
// config written a second before the prompt), so every prompt is accepted and
// the agent server fails the run at its start when the harness still has
// none. Through the real handlers on a real store, every answer validated
// against its API document. It needs a Postgres database (dbtest.Open skips
// without BBRAFT_TEST_DATABASE_URL).

import (
	"net/http"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

func TestAgentAPIPromptNotDecidedFromTheHello(t *testing.T) {
	h := agentAPISetup(t, AgentOptions{})

	// Before the agent server's hello nothing is known of sign-ins.
	h.prompt(t, `{"prompt":"before the hello","provider":"kimi"}`)

	// A hello that says kimi has nothing, and does not list mistral.
	hello := agentAPIHello("boot-cred")
	hello.Harnesses = []agentwire.HarnessState{
		{Provider: agentwire.ProviderKimi, Installed: true},
		{Provider: agentwire.ProviderCodex, Installed: true, LocalLogin: true},
	}
	if rec := h.guest(t, "bbraftAgentHello", h.path(PathSandboxAgentHello), hello); rec.Code != http.StatusOK {
		t.Fatalf("hello = %d %s", rec.Code, rec.Body.String())
	}

	cases := []struct{ name, body string }{
		{"kimi: the hello says not configured", `{"prompt":"p","provider":"kimi"}`},
		{"an alias names the same harness", `{"prompt":"p","provider":"kimi-code"}`},
		{"mistral: not in the hello at all", `{"prompt":"p","provider":"mistral"}`},
		{"codex: signed in inside the sandbox", `{"prompt":"p","provider":"codex"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if rec := h.user(t, "prompt", http.MethodPost, h.path(PathSandboxPrompt), tc.body); rec.Code != http.StatusAccepted {
				t.Fatalf("prompt = %d %s, want 202", rec.Code, rec.Body.String())
			}
		})
	}

	// Every prompt has its run: the one before the hello and the four after.
	runs, err := h.store.ActiveAgentRuns(t.Context(), h.owner, h.sandbox)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 5 {
		t.Fatalf("%d active runs, want 5", len(runs))
	}
}
