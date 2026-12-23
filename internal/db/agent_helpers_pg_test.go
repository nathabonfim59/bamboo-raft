package db_test

// Fixtures of the agent store tests (migrations 00041-00043). They need a
// Postgres database (dbtest.Open skips without BBRAFT_TEST_DATABASE_URL). Every
// helper carries the agentTest prefix.

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"slices"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// agentTestStore is a store with one node and an account.
func agentTestStore(t *testing.T) (*db.Store, uuid.UUID) {
	t.Helper()
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 64, MemoryMiB: 65536, DiskGiB: 1000})
	return s, owner(t, s)
}

// agentTestSandbox creates a sandbox of owner and returns its id.
func agentTestSandbox(t *testing.T, s *db.Store, own uuid.UUID) string {
	t.Helper()
	return create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox.ID
}

// agentTestToken is the runner token of a boot: long enough, printable.
func agentTestToken(boot string) string {
	return "tok-" + boot + "-0123456789abcdefghijklmnopqrstuvwxyz"
}

// agentTestConvSummary is a conversation found on disk by a hello.
func agentTestConvSummary(id string, prompts int) agentwire.ConversationSummary {
	at := time.Now().UTC().Truncate(time.Microsecond)
	return agentwire.ConversationSummary{
		ID: id, CreatedAt: at.Add(-time.Hour), LastPromptAt: at.Add(-30 * time.Minute), Prompts: prompts,
		LastHarness: agentwire.ProviderClaude, LastModel: "model-x", LastPromptPreview: "an earlier prompt",
	}
}

// agentTestHello applies a valid hello with an empty outbox and returns what it
// changed.
func agentTestHello(t *testing.T, s *db.Store, own uuid.UUID, sandboxID, boot string, convs ...agentwire.ConversationSummary) db.AgentHelloResult {
	t.Helper()
	return agentTestHelloOutbox(t, s, own, sandboxID, boot, agentwire.OutboxRange{}, convs...)
}

// agentTestHelloOutbox applies a valid hello that says its outbox holds the
// range outbox, and returns what it changed.
func agentTestHelloOutbox(t *testing.T, s *db.Store, own uuid.UUID, sandboxID, boot string, outbox agentwire.OutboxRange, convs ...agentwire.ConversationSummary) db.AgentHelloResult {
	t.Helper()
	req := &agentwire.HelloRequest{
		BootID: boot, Version: "1.0.0", Port: agentwire.RunnerPort, Token: agentTestToken(boot),
		Harnesses:     []agentwire.HarnessState{{Provider: agentwire.ProviderClaude, Installed: true}},
		Conversations: convs, Outbox: outbox,
	}
	if err := req.Validate(); err != nil {
		t.Fatalf("fixture hello: %v", err)
	}
	res, err := s.ApplyAgentHello(t.Context(), own, sandboxID, req, time.Now())
	if err != nil {
		t.Fatalf("hello %s: %v", boot, err)
	}
	return res
}

// agentTestApply applies a valid batch and returns what it changed.
func agentTestApply(t *testing.T, s *db.Store, own uuid.UUID, sandboxID, boot string, now time.Time, items ...agentwire.Item) db.AgentEventsResult {
	t.Helper()
	req := &agentwire.EventsRequest{BootID: boot, Items: items}
	if err := req.Validate(); err != nil {
		t.Fatalf("fixture batch: %v", err)
	}
	res, err := s.ApplyAgentEvents(t.Context(), own, sandboxID, req, now)
	if err != nil {
		t.Fatalf("apply batch: %v", err)
	}
	return res
}

func agentTestItemEvent(seq uint64, e agentwire.SandboxEvent) agentwire.Item {
	return agentwire.Item{Seq: seq, Kind: agentwire.ItemEvent, Event: &e}
}

func agentTestItemDelta(seq uint64, d agentwire.Delta) agentwire.Item {
	return agentwire.Item{Seq: seq, Kind: agentwire.ItemDelta, Delta: &d}
}

func agentTestItemRun(seq uint64, r agentwire.RunUpdate) agentwire.Item {
	return agentwire.Item{Seq: seq, Kind: agentwire.ItemRun, Run: &r}
}

func agentTestItemSteer(seq uint64, r agentwire.SteerResult) agentwire.Item {
	return agentwire.Item{Seq: seq, Kind: agentwire.ItemSteerResult, SteerResult: &r}
}

func agentTestItemConv(seq uint64, c agentwire.ConversationSummary) agentwire.Item {
	return agentwire.Item{Seq: seq, Kind: agentwire.ItemConversation, Conversation: &c}
}

// agentTestData encodes an event's data object.
func agentTestData(t *testing.T, members map[string]any) jsontext.Value {
	t.Helper()
	b, err := json.Marshal(members, json.Deterministic(true))
	if err != nil {
		t.Fatalf("encode data: %v", err)
	}
	return b
}

// agentTestResponse is a response event with its content and streaming flag.
func agentTestResponse(t *testing.T, id, conv string, streaming bool, content string) agentwire.SandboxEvent {
	t.Helper()
	return agentwire.SandboxEvent{
		ID: id, Type: agentwire.EventResponse, ConversationID: conv,
		Data: agentTestData(t, map[string]any{"content": content, "is_streaming": streaming}),
	}
}

// agentTestContent reads data.content of an event.
func agentTestContent(t *testing.T, e agentwire.SandboxEvent) string {
	t.Helper()
	var data struct {
		Content string `json:"content"`
	}
	if err := json.Unmarshal(e.Data, &data); err != nil {
		t.Fatalf("event %s data: %v", e.ID, err)
	}
	return data.Content
}

// agentTestPrompt queues a prompt of the claude harness; mutate changes the
// input first.
func agentTestPrompt(t *testing.T, s *db.Store, own uuid.UUID, sandboxID string, mutate func(*db.AgentPromptInput)) db.AgentPromptQueued {
	t.Helper()
	in := db.AgentPromptInput{
		Owner: own, SandboxID: sandboxID, Provider: agentwire.ProviderClaude, Prompt: "do the thing",
	}
	if mutate != nil {
		mutate(&in)
	}
	q, err := s.EnqueueAgentPrompt(t.Context(), in)
	if err != nil {
		t.Fatalf("enqueue prompt: %v", err)
	}
	return q
}

// agentTestRunStatus reads a run's status.
func agentTestRunStatus(t *testing.T, s *db.Store, own uuid.UUID, sandboxID, promptID string) agentwire.PromptStatus {
	t.Helper()
	r, err := s.AgentPromptRunOf(t.Context(), own, sandboxID, promptID)
	if err != nil {
		t.Fatalf("read run %s: %v", promptID, err)
	}
	return r.Status
}

// agentTestCommandState reads a command's state.
func agentTestCommandState(t *testing.T, s *db.Store, own uuid.UUID, sandboxID, id string) db.AgentCommandState {
	t.Helper()
	c, err := s.AgentCommandOf(t.Context(), own, sandboxID, id)
	if err != nil {
		t.Fatalf("read command %s: %v", id, err)
	}
	return c.State
}

// agentTestRunIDs returns the sorted prompt ids of changes.
func agentTestRunIDs(changes []db.AgentRunChange) []string {
	ids := make([]string, len(changes))
	for i, c := range changes {
		ids[i] = c.PromptID
	}
	slices.Sort(ids)
	return ids
}

// agentTestSorted returns a sorted copy of ids.
func agentTestSorted(ids ...string) []string {
	out := slices.Clone(ids)
	slices.Sort(out)
	return out
}

// agentTestEvents lists every event of a sandbox, oldest first.
func agentTestEvents(t *testing.T, s *db.Store, own uuid.UUID, sandboxID string) []agentwire.SandboxEvent {
	t.Helper()
	page, err := s.ListAgentEvents(t.Context(), own, sandboxID, db.AgentEventsQuery{Limit: db.MaxAgentEventsLimit})
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	if page.HasMore {
		t.Fatal("fixture has more events than one page")
	}
	return page.Events
}

// agentTestIgnored returns the reasons of ignored items, in order.
func agentTestIgnored(res db.AgentEventsResult) []string {
	out := make([]string, len(res.Ignored))
	for i, it := range res.Ignored {
		out[i] = it.Reason
	}
	return out
}
