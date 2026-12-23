package agents_test

// The dispatcher never fails a prompt from the hello's word on a harness's
// credential: that answer may be a recheck old, and the agent server looks
// again when the run starts. A prompt for a harness the hello says has no
// credential and no sign-in goes out like any other. It needs a Postgres
// database (dbtest.Open skips without BBRAFT_TEST_DATABASE_URL).

import (
	"slices"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/agents"
	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

func TestDispatchSendsAPromptWhateverTheHelloSays(t *testing.T) {
	e := agentDispatchSetup(t)
	unset, err := e.store.EnqueueAgentPrompt(t.Context(), db.AgentPromptInput{
		Owner: e.owner, SandboxID: e.sandbox, Provider: agentwire.ProviderKimi,
		Prompt: "a prompt for a harness with nothing", NewConversation: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	open, err := e.store.EnqueueAgentPrompt(t.Context(), db.AgentPromptInput{
		Owner: e.owner, SandboxID: e.sandbox, Provider: agentwire.ProviderCodex,
		Prompt: "a prompt for a signed-in harness", NewConversation: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	// The hello: codex signed in inside the sandbox, kimi not.
	boot := "boot-cred"
	e.server.set(agentDispatchToken(boot), nil)
	req := &agentwire.HelloRequest{
		BootID: boot, Version: "1.0.0", Port: agentwire.RunnerPort, Token: agentDispatchToken(boot),
		Harnesses: []agentwire.HarnessState{
			{Provider: agentwire.ProviderKimi, Installed: true},
			{Provider: agentwire.ProviderCodex, Installed: true, LocalLogin: true},
		},
	}
	if err := req.Validate(); err != nil {
		t.Fatal(err)
	}
	if _, err := e.store.ApplyAgentHello(t.Context(), e.owner, e.sandbox, req, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := e.store.WakeAgentCommands(t.Context(), e.owner, e.sandbox); err != nil {
		t.Fatal(err)
	}
	e.run(t, agents.DispatcherOptions{})

	agentDispatchEventually(t, "both prompts reached the agent server", func() bool {
		ids := e.server.ids()
		return slices.Contains(ids, unset.Run.ID) && slices.Contains(ids, open.Run.ID)
	})
	if c := e.command(t, unset.Run.ID); c.State == db.AgentCommandFailed {
		t.Fatalf("the prompt the hello says is not configured failed: %q", c.Error)
	}
	run, err := e.store.AgentPromptRunOf(t.Context(), e.owner, e.sandbox, unset.Run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status == agentwire.PromptFailed {
		t.Fatalf("run %s: %q", run.Status, run.Error)
	}
}
