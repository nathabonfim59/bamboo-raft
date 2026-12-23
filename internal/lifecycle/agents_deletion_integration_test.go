package lifecycle_test

// A sandbox deletion erases every agent row, through the real deletion worker,
// while the agent server's guest calls and the dispatcher's writes race the
// delete. Postgres test (skips without BBRAFT_TEST_DATABASE_URL), on the node
// of the deletion step tests.

import (
	"encoding/json/jsontext"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
)

// agentDelTables are the per-sandbox agent tables the records step erases.
var agentDelTables = []string{
	"agent_texts", "agent_events", "agent_event_clocks", "agent_commands",
	"prompt_runs", "agent_conversations", "agent_runners",
}

// agentDelCounts counts each agent table's rows of the sandbox.
func agentDelCounts(t *testing.T, e *lifecycleEnv, sandboxID string) map[string]int64 {
	t.Helper()
	out := make(map[string]int64, len(agentDelTables))
	for _, table := range agentDelTables {
		var n int64
		if err := e.store.Pool().QueryRow(t.Context(), `SELECT count(*) FROM `+table+` WHERE sandbox_id = $1`, sandboxID).Scan(&n); err != nil {
			t.Fatalf("count %s: %v", table, err)
		}
		out[table] = n
	}
	return out
}

// agentDelResponse is a streaming response event of a conversation, empty so
// far. It runs in the writer goroutine too: nothing in it can fail.
func agentDelResponse(id, conv string) *agentwire.SandboxEvent {
	return &agentwire.SandboxEvent{
		ID: id, Type: agentwire.EventResponse, ConversationID: conv,
		Data: jsontext.Value(`{"content":"","is_streaming":true}`),
	}
}

// agentDelWriter is the agent server and the dispatcher of one sandbox: every
// kind of agent write, with its own outbox seq.
type agentDelWriter struct {
	e       *lifecycleEnv
	own     uuid.UUID
	sandbox string
	seq     atomic.Uint64
}

func (w *agentDelWriter) hello(t *testing.T) error {
	return w.helloOf(t, "boot-1")
}

func (w *agentDelWriter) helloOf(t *testing.T, boot string) error {
	_, err := w.e.store.ApplyAgentHello(t.Context(), w.own, w.sandbox, &agentwire.HelloRequest{
		BootID: boot, Version: "1.0.0", Port: agentwire.RunnerPort,
		Token:     "tok-" + boot + "-0123456789abcdefghijklmnopqrstuvwxyz",
		Harnesses: lifecycleAgentsLoggedIn(),
	}, time.Now())
	return err
}

func (w *agentDelWriter) batch(t *testing.T, items ...agentwire.Item) error {
	for i := range items {
		items[i].Seq = w.seq.Add(1)
	}
	_, err := w.e.store.ApplyAgentEvents(t.Context(), w.own, w.sandbox, &agentwire.EventsRequest{BootID: "boot-1", Items: items}, time.Now())
	return err
}

func (w *agentDelWriter) prompt(t *testing.T, newConv bool) (db.AgentPromptQueued, error) {
	return w.e.store.EnqueueAgentPrompt(t.Context(), db.AgentPromptInput{
		Owner: w.own, SandboxID: w.sandbox, Provider: agentwire.ProviderClaude, Prompt: "work",
		NewConversation: newConv, WriteEvent: true,
	})
}

// every makes one write of each kind, whatever their answers.
func (w *agentDelWriter) every(t *testing.T, i int, conv, promptID string) {
	// The answers do not matter: the rows left do.
	ignore := func(error) {}
	// Alternate boots: each new boot's hello holds the prompts the other one
	// took, so the redelivery gate and claim race the delete too.
	ignore(w.helloOf(t, []string{"boot-1", "boot-2"}[i%2]))
	ignore(w.batch(t,
		agentwire.Item{Kind: agentwire.ItemEvent, Event: agentDelResponse("race-"+uuid.NewV7().String(), conv)},
		agentwire.Item{Kind: agentwire.ItemConversation, Conversation: &agentwire.ConversationSummary{
			ID: uuid.NewV7().String(), CreatedAt: time.Now().UTC(), Prompts: 1,
		}}))
	_, err := w.prompt(t, i%2 == 0)
	ignore(err)
	_, err = w.e.store.EnqueueAgentSteer(t.Context(), w.own, w.sandbox, conv, "steer")
	ignore(err)
	_, err = w.e.store.EnqueueAgentInterrupt(t.Context(), w.own, w.sandbox, "")
	ignore(err)
	_, err = w.e.store.MarkAgentCommandDelivered(t.Context(), w.own, w.sandbox, promptID, "boot-1", nil)
	ignore(err)
	_, err = w.e.store.MarkAgentCommandFailed(t.Context(), w.own, w.sandbox, promptID, "unreachable")
	ignore(err)
	_, err = w.e.store.WakeAgentCommands(t.Context(), w.own, w.sandbox)
	ignore(err)
	_, err = w.e.store.InterruptAgentRunsOfBoot(t.Context(), w.own, w.sandbox, "boot-1", "sandbox stopped")
	ignore(err)
	_, err = w.e.store.SyncAgentSandbox(t.Context(), w.own, w.sandbox, db.AgentSandboxSync{Activity: true})
	ignore(err)
	_, _, err = w.e.store.AgentRedeliveryWaits(t.Context(), w.own, w.sandbox)
	ignore(err)
	_, err = w.e.store.ClaimHeldAgentPrompt(t.Context(), w.own, w.sandbox, promptID, "boot-1")
	ignore(err)
}

// TestDeleteErasesAgentRows: the deletion worker's records step erases the rows
// of every agent table and proves it, with guest calls and dispatcher writes
// racing the delete; afterwards no agent write of the sandbox is accepted and
// none leaves a row.
func TestDeleteErasesAgentRows(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	e.startNode(t, "node-a")
	own := e.owner(t)
	res := e.createSandbox(t, own, "node-a", 2)
	w := &agentDelWriter{e: e, own: own, sandbox: res.Sandbox.ID}

	// Seed every table: a runner, a running run with a streaming text, a
	// queued prompt, a steer and an interrupt queued, the clock.
	if err := w.hello(t); err != nil {
		t.Fatalf("hello: %v", err)
	}
	running, err := w.prompt(t, true)
	if err != nil {
		t.Fatalf("prompt: %v", err)
	}
	conv := running.Run.ConversationID
	if _, err := e.store.MarkAgentCommandDelivered(t.Context(), own, w.sandbox, running.Run.ID, "boot-1", nil); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	if err := w.batch(t,
		agentwire.Item{Kind: agentwire.ItemRun, Run: &agentwire.RunUpdate{PromptID: running.Run.ID, Status: agentwire.PromptRunning}},
		agentwire.Item{Kind: agentwire.ItemEvent, Event: agentDelResponse("ev-1", conv)},
		agentwire.Item{Kind: agentwire.ItemDelta, Delta: &agentwire.Delta{
			EventID: "ev-1", MessageID: "ev-1", ConversationID: conv, PromptID: running.Run.ID, Offset: 0, Text: "partial",
		}},
	); err != nil {
		t.Fatalf("batch: %v", err)
	}
	queued, err := w.prompt(t, false)
	if err != nil {
		t.Fatalf("prompt: %v", err)
	}
	if _, err := e.store.EnqueueAgentSteer(t.Context(), own, w.sandbox, conv, "steer"); err != nil {
		t.Fatalf("steer: %v", err)
	}
	before := agentDelCounts(t, e, w.sandbox)
	for _, table := range agentDelTables {
		if before[table] == 0 {
			t.Fatalf("the fixture wrote no %s row: %v", table, before)
		}
	}

	// The agent server and the dispatcher keep writing while the delete is
	// accepted and runs.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			w.every(t, i, conv, queued.Run.ID)
		}
	})
	time.Sleep(50 * time.Millisecond)
	op, _, err := e.store.AcceptSandboxDeletion(t.Context(), own, w.sandbox, db.DeletionExplicit)
	if err != nil {
		close(stop)
		wg.Wait()
		t.Fatal(err)
	}
	// A sandbox deleted mid-stream: the racing hellos finalized the earlier
	// reply, and finalize is off once the delete is accepted, so this text
	// must be erased by the records step.
	if _, err := e.store.Pool().Exec(t.Context(), `
		INSERT INTO agent_events (sandbox_id, id, owner_id, type, ts, task_id, conversation_id, data)
		SELECT $1, 'ev-deleted', $2, 'response',
		       (SELECT COALESCE(max(ts), 0) + 1 FROM agent_events WHERE sandbox_id = $1),
		       $3, $4, '{"content": "", "is_streaming": true}'::jsonb`,
		w.sandbox, own, running.Run.ID, conv); err != nil {
		close(stop)
		wg.Wait()
		t.Fatalf("streaming reply after the accept: %v", err)
	}
	if _, err := e.store.Pool().Exec(t.Context(), `
		INSERT INTO agent_texts (sandbox_id, event_id, message_id, owner_id, text, utf16_len, updated_at)
		VALUES ($1, 'ev-deleted', 'ev-deleted', $2, 'partial', 7, now())`,
		w.sandbox, own); err != nil {
		close(stop)
		wg.Wait()
		t.Fatalf("its text after the accept: %v", err)
	}
	worker := e.worker(t, lifecycle.Options{ObjectStore: memstore.New()})
	if !mustProcess(t, worker) {
		close(stop)
		wg.Wait()
		t.Fatal("delete job not claimed")
	}
	lifeRunDeletion(t, e, worker, own, op.ID)
	close(stop)
	wg.Wait()

	// After the erase every kind of write comes again: none may leave a row
	// (some answer without an error and write nothing, like a wake). The
	// writers that create rows refuse a deleted sandbox.
	w.every(t, 1, conv, queued.Run.ID)
	if _, err := w.prompt(t, true); err == nil {
		t.Fatal("a prompt was accepted on a deleted sandbox")
	}
	if err := w.batch(t, agentwire.Item{Kind: agentwire.ItemEvent, Event: agentDelResponse("late", conv)}); err == nil {
		t.Fatal("an events batch was accepted on a deleted sandbox")
	}
	if err := w.helloOf(t, "boot-2"); err == nil {
		t.Fatal("a new boot's hello was accepted on a deleted sandbox")
	}
	for table, n := range agentDelCounts(t, e, w.sandbox) {
		if n != 0 {
			t.Errorf("%d rows of %s survived the deletion", n, table)
		}
	}
	left, err := e.store.SandboxRecordsLeft(t.Context(), own, w.sandbox)
	if err != nil || !left.Zero() {
		t.Fatalf("records left %+v, %v", left, err)
	}

	// The proof names every agent table, and counted what it erased.
	ev := delrunEvidence(t, delrunStep(t, e, own, op.ID, db.StepRecords))
	deleted, _ := ev["deleted"].(map[string]any)
	for _, key := range []string{"agentTexts", "agentEvents", "agentEventClocks", "agentCommands", "promptRuns", "agentConversations", "agentRunners"} {
		if n, _ := deleted[key].(float64); n < 1 {
			t.Errorf("records evidence %s = %v, want at least 1", key, deleted[key])
		}
	}
}

// lifecycleAgentsLoggedIn is the harnesses of a fixture hello: every one installed and signed
// in inside the sandbox, the hello of a sandbox ready for every harness.
func lifecycleAgentsLoggedIn() []agentwire.HarnessState {
	var out []agentwire.HarnessState
	for _, p := range agentwire.Providers() {
		out = append(out, agentwire.HarnessState{Provider: p, Installed: true, LocalLogin: true})
	}
	return out
}
