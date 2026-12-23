package lifecycle_test

// The agent hooks of the lifecycle (agents.go): a disk stop interrupts the
// running agent runs and keeps the queued ones. Postgres test (skips without
// BBRAFT_TEST_DATABASE_URL), on the fake node of the generation tests.

import (
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
)

func TestStopInterruptsAgentRuns(t *testing.T) {
	e, _, mem := genSetup(t, true)
	own := e.owner(t)
	w := genWorker(t, e, e.store, mem, lifecycle.Options{})
	sbx := genCreate(t, e, w, own, new(false))
	ctx := t.Context()

	hello := &agentwire.HelloRequest{
		BootID: "boot-1", Version: "1.0.0", Port: agentwire.RunnerPort,
		Token:     "tok-boot-1-0123456789abcdefghijklmnopqrstuvwxyz",
		Harnesses: lifecycleAgentsLoggedIn(),
	}
	if _, err := e.store.ApplyAgentHello(ctx, own, sbx.ID, hello, time.Now()); err != nil {
		t.Fatalf("hello: %v", err)
	}
	enqueue := func(newConv bool) string {
		q, err := e.store.EnqueueAgentPrompt(ctx, db.AgentPromptInput{
			Owner: own, SandboxID: sbx.ID, Provider: agentwire.ProviderClaude, Prompt: "work", NewConversation: newConv,
		})
		if err != nil {
			t.Fatalf("enqueue: %v", err)
		}
		return q.Run.ID
	}
	running := enqueue(true)
	if _, err := e.store.MarkAgentCommandDelivered(ctx, own, sbx.ID, running, "boot-1", nil); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	if _, err := e.store.ApplyAgentEvents(ctx, own, sbx.ID, &agentwire.EventsRequest{BootID: "boot-1", Items: []agentwire.Item{
		{Seq: 1, Kind: agentwire.ItemRun, Run: &agentwire.RunUpdate{PromptID: running, Status: agentwire.PromptRunning}},
	}}, time.Now()); err != nil {
		t.Fatalf("run: %v", err)
	}
	queued := enqueue(true)

	e.acceptStop(t, own, sbx.ID, false)
	if !mustProcess(t, w) {
		t.Fatal("stop job not claimed")
	}
	if got := e.sandbox(t, own, sbx.ID); got.State != db.StateArchived {
		t.Fatalf("state after the stop = %s", got.State)
	}
	run, err := e.store.AgentPromptRunOf(ctx, own, sbx.ID, running)
	if err != nil || run.Status != agentwire.PromptInterrupted || run.Error != lifecycle.AgentRunsStoppedReason {
		t.Fatalf("running run after the stop = %+v, %v; want interrupted, %q", run, err, lifecycle.AgentRunsStoppedReason)
	}
	run, err = e.store.AgentPromptRunOf(ctx, own, sbx.ID, queued)
	if err != nil || run.Status != agentwire.PromptQueued {
		t.Fatalf("queued run after the stop = %+v, %v; want queued", run, err)
	}
}
