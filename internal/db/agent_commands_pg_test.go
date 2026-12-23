package db_test

// Real-Postgres tests of the agent commands and prompt runs (agent_commands.go):
// queueing, order, retry, delivery, failure, the prompt text living only in its
// run, the conversation a prompt lands in, the prompt event, and the stop hook.
// Gated by BBRAFT_TEST_DATABASE_URL. Prompt text in these tests is a plain
// marker string: failures name what was checked and never print row contents.

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// agentPromptMarker is the text of the prompt whose storage the tests follow.
const agentPromptMarker = "marker-prompt-text-7f3a"

// TestAgentCommandsOrderRetryDelivery: commands come back in the order they
// were queued with a prompt's text put back; a retry holds one back without
// reordering; delivery needs the runner's boot; a prompt stays delivered until
// its run ends and the other kinds are done at once.
func TestAgentCommandsOrderRetryDelivery(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestSandbox(t, s, own)
	ctx := t.Context()
	agentTestHello(t, s, own, sbx, "boot-a")

	q := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) {
		in.NewConversation = true
		in.Prompt = agentPromptMarker
		in.Cwd = "/home/user/work"
	})
	conv := q.Run.ConversationID
	steer, err := s.EnqueueAgentSteer(ctx, own, sbx, conv, "steer message")
	if err != nil {
		t.Fatal(err)
	}
	interrupt, err := s.EnqueueAgentInterrupt(ctx, own, sbx, "")
	if err != nil {
		t.Fatal(err)
	}
	install, err := s.EnqueueAgentInstall(ctx, own, sbx, agentwire.ProviderCodex)
	if err != nil {
		t.Fatal(err)
	}
	wantIDs := []string{q.Run.ID, steer, interrupt, install}

	pending, err := s.PendingAgentCommands(ctx, own, sbx, 10)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	var kinds []agentwire.CommandKind
	for _, c := range pending {
		ids = append(ids, c.Command.ID)
		kinds = append(kinds, c.Command.Kind)
		if !c.Due || c.State != db.AgentCommandPending || c.Attempts != 0 || c.Owner != own || c.SandboxID != sbx {
			t.Fatalf("pending command %s: %+v", c.Command.ID, c)
		}
		if err := c.Command.Validate(); err != nil {
			t.Fatalf("command %s is not deliverable: %v", c.Command.ID, err)
		}
	}
	wantKinds := []agentwire.CommandKind{agentwire.CommandPrompt, agentwire.CommandSteer, agentwire.CommandInterrupt, agentwire.CommandInstall}
	if !slices.Equal(ids, wantIDs) || !slices.Equal(kinds, wantKinds) {
		t.Fatalf("pending %v %v, want %v %v", ids, kinds, wantIDs, wantKinds)
	}
	p := pending[0].Command.Prompt
	if p.Prompt != agentPromptMarker || p.ConversationID != conv || !p.NewConversation || p.Provider != agentwire.ProviderClaude || p.Cwd != "/home/user/work" {
		t.Fatalf("prompt command: conversation %s new %v provider %s", p.ConversationID, p.NewConversation, p.Provider)
	}
	if pending[1].Command.Steer.Message != "steer message" || pending[3].Command.Install.Provider != agentwire.ProviderCodex {
		t.Fatalf("steer or install payload: %+v %+v", pending[1].Command, pending[3].Command)
	}
	if two, err := s.PendingAgentCommands(ctx, own, sbx, 2); err != nil || len(two) != 2 {
		t.Fatalf("limit 2: %d %v", len(two), err)
	}
	if list, err := s.AgentSandboxesWithPending(ctx, 10); err != nil || len(list) != 1 || list[0].SandboxID != sbx || list[0].Owner != own {
		t.Fatalf("sandboxes with pending commands: %+v %v", list, err)
	}

	// The prompt text lives in the run only.
	if n := count(t, s, `SELECT count(*) FROM agent_commands WHERE payload::text LIKE '%' || $1 || '%'`, agentPromptMarker); n != 0 {
		t.Fatalf("%d command payloads hold the prompt text", n)
	}
	if n := count(t, s, `SELECT count(*) FROM prompt_runs WHERE prompt = $1`, agentPromptMarker); n != 1 {
		t.Fatalf("%d runs hold the prompt text, want 1", n)
	}
	if c, err := s.AgentCommandOf(ctx, own, sbx, q.Run.ID); err != nil || c.Command.Prompt.Prompt != "" {
		t.Fatalf("a read that is not for delivery carries the text: %v", err)
	}

	// A retry holds the command back and keeps its place.
	if err := s.MarkAgentCommandRetry(ctx, own, sbx, q.Run.ID, time.Now().Add(time.Hour), "node away"); err != nil {
		t.Fatalf("retry: %v", err)
	}
	pending, err = s.PendingAgentCommands(ctx, own, sbx, 10)
	if err != nil || len(pending) != 4 || pending[0].Command.ID != q.Run.ID || pending[0].Due || pending[0].Attempts != 1 || pending[0].Error != "node away" {
		t.Fatalf("after a retry: %d %v", len(pending), err)
	}
	if err := s.MarkAgentCommandRetry(ctx, own, sbx, "no-such-command", time.Now(), "x"); !errors.Is(err, db.ErrConflict) {
		t.Fatalf("retry of an unknown command: %v", err)
	}

	// Delivery.
	// An install delivered to an agent server that is gone stays pending: the
	// new boot gets it (a prompt would be closed, see TestAgentHelloBoots).
	if _, err := s.MarkAgentCommandDelivered(ctx, own, sbx, install, "boot-x", nil); !errors.Is(err, db.ErrConflict) {
		t.Fatalf("delivery in another boot: %v", err)
	}
	if st := agentTestCommandState(t, s, own, sbx, install); st != db.AgentCommandPending {
		t.Fatalf("install after a delivery in another boot: %s", st)
	}
	if _, err := s.MarkAgentCommandDelivered(ctx, own, sbx, "no-such-command", "boot-a", nil); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("delivery of an unknown command: %v", err)
	}
	answers := map[string]jsontext.Value{
		steer:     jsontext.Value(`{"id":"` + steer + `","mode":"fallback","native":false}`),
		interrupt: jsontext.Value(`{"conversations":["` + conv + `"]}`),
	}
	for _, id := range wantIDs {
		if _, err := s.MarkAgentCommandDelivered(ctx, own, sbx, id, "boot-a", answers[id]); err != nil {
			t.Fatalf("deliver %s: %v", id, err)
		}
		if _, err := s.MarkAgentCommandDelivered(ctx, own, sbx, id, "boot-a", nil); err != nil {
			t.Fatalf("deliver %s again: %v", id, err)
		}
	}
	if st := agentTestCommandState(t, s, own, sbx, q.Run.ID); st != db.AgentCommandDelivered {
		t.Fatalf("delivered prompt: %s", st)
	}
	for _, id := range wantIDs[1:] {
		if st := agentTestCommandState(t, s, own, sbx, id); st != db.AgentCommandDone {
			t.Fatalf("delivered %s: %s", id, st)
		}
	}
	if c, err := s.AgentCommandOf(ctx, own, sbx, steer); err != nil || !strings.Contains(string(c.Answer), "fallback") || c.DeliveredBootID != "boot-a" {
		t.Fatalf("steer answer: %v", err)
	}
	if r, err := s.AgentPromptRunOf(ctx, own, sbx, q.Run.ID); err != nil || r.BootID != "boot-a" || r.Status != agentwire.PromptQueued {
		t.Fatalf("run of a delivered prompt: boot %q status %s %v", r.BootID, r.Status, err)
	}
	if pending, err := s.PendingAgentCommands(ctx, own, sbx, 10); err != nil || len(pending) != 0 {
		t.Fatalf("pending after delivery: %d %v", len(pending), err)
	}
	if list, err := s.AgentSandboxesWithPending(ctx, 10); err != nil || len(list) != 0 {
		t.Fatalf("sandboxes with pending commands after delivery: %+v %v", list, err)
	}
	if err := s.MarkAgentCommandRetry(ctx, own, sbx, q.Run.ID, time.Now(), "x"); !errors.Is(err, db.ErrConflict) {
		t.Fatalf("retry of a delivered command: %v", err)
	}

	// The run ended before the delivery was recorded: the command is done, and
	// the run took the boot of the batch that started it.
	q2 := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) { in.ConversationID = conv })
	agentTestApply(t, s, own, sbx, "boot-a", time.Now(),
		agentTestItemRun(1, agentwire.RunUpdate{PromptID: q2.Run.ID, Status: agentwire.PromptRunning}),
		agentTestItemRun(2, agentwire.RunUpdate{PromptID: q2.Run.ID, Status: agentwire.PromptFinished}))
	if _, err := s.MarkAgentCommandDelivered(ctx, own, sbx, q2.Run.ID, "boot-a", nil); err != nil {
		t.Fatal(err)
	}
	if st := agentTestCommandState(t, s, own, sbx, q2.Run.ID); st != db.AgentCommandDone {
		t.Fatalf("command of a run that ended first: %s", st)
	}
	if r, _ := s.AgentPromptRunOf(ctx, own, sbx, q2.Run.ID); r.BootID != "boot-a" {
		t.Fatalf("a run that ended before its delivery was recorded has the boot %q", r.BootID)
	}
}

// TestAgentCommandFailed: giving a prompt command up fails its run with the
// reason; any other command just fails; one that is over stays as it is.
func TestAgentCommandFailed(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestSandbox(t, s, own)
	ctx := t.Context()

	q := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) { in.NewConversation = true })
	change, err := s.MarkAgentCommandFailed(ctx, own, sbx, q.Run.ID, "could not deliver\x00")
	if err != nil || change == nil || change.PromptID != q.Run.ID || change.From != agentwire.PromptQueued || change.To != agentwire.PromptFailed || !change.Ended() {
		t.Fatalf("fail a prompt: %+v %v", change, err)
	}
	r, err := s.AgentPromptRunOf(ctx, own, sbx, q.Run.ID)
	if err != nil || r.Status != agentwire.PromptFailed || r.Error != "could not deliver" || r.EndedAt == nil {
		t.Fatalf("run of a failed command: %+v %v", r, err)
	}
	if st := agentTestCommandState(t, s, own, sbx, q.Run.ID); st != db.AgentCommandFailed {
		t.Fatalf("failed prompt command: %s", st)
	}
	if change, err := s.MarkAgentCommandFailed(ctx, own, sbx, q.Run.ID, "again"); err != nil || change != nil {
		t.Fatalf("fail twice: %+v %v", change, err)
	}
	if r, _ := s.AgentPromptRunOf(ctx, own, sbx, q.Run.ID); r.Error != "could not deliver" {
		t.Fatalf("a second failure rewrote the error: %q", r.Error)
	}
	install, err := s.EnqueueAgentInstall(ctx, own, sbx, agentwire.ProviderPi)
	if err != nil {
		t.Fatal(err)
	}
	if change, err := s.MarkAgentCommandFailed(ctx, own, sbx, install, "gone"); err != nil || change != nil {
		t.Fatalf("fail an install: %+v %v", change, err)
	}
	if _, err := s.MarkAgentCommandFailed(ctx, own, sbx, "no-such-command", "x"); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("fail an unknown command: %v", err)
	}
	if c, err := s.AgentConversationOf(ctx, own, sbx, q.Run.ConversationID); err != nil || c.Running {
		t.Fatalf("conversation of a failed prompt is still running: %v", err)
	}
}

// TestAgentPromptChoices: which conversation a prompt lands in, what a prompt
// writes to it, and what is refused without writing anything.
func TestAgentPromptChoices(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestSandbox(t, s, own)
	ctx := t.Context()
	rows := func() int64 {
		return count(t, s, `SELECT (SELECT count(*) FROM prompt_runs) + (SELECT count(*) FROM agent_commands)
			+ (SELECT count(*) FROM agent_conversations)`)
	}

	both := db.AgentPromptInput{
		Owner: own, SandboxID: sbx, Provider: agentwire.ProviderClaude, Prompt: "x",
		NewConversation: true, ConversationID: uuid.NewV7().String(),
	}
	if _, err := s.EnqueueAgentPrompt(ctx, both); !errors.Is(err, db.ErrAgentConversation) {
		t.Fatalf("new and a conversation id: %v", err)
	}
	unknown := db.AgentPromptInput{
		Owner: own, SandboxID: sbx, Provider: agentwire.ProviderClaude, Prompt: "x", ConversationID: uuid.NewV7().String(),
	}
	if _, err := s.EnqueueAgentPrompt(ctx, unknown); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("unknown conversation: %v", err)
	}
	for name, in := range map[string]db.AgentPromptInput{
		"empty prompt":     {Owner: own, SandboxID: sbx, Provider: agentwire.ProviderClaude},
		"relative cwd":     {Owner: own, SandboxID: sbx, Provider: agentwire.ProviderClaude, Prompt: "x", Cwd: "work"},
		"unknown provider": {Owner: own, SandboxID: sbx, Provider: "nope", Prompt: "x"},
		"unknown speed":    {Owner: own, SandboxID: sbx, Provider: agentwire.ProviderClaude, Prompt: "x", Speed: "warp"},
	} {
		_, err := s.EnqueueAgentPrompt(ctx, in)
		if !agentTestIsFieldError(err) {
			t.Fatalf("%s: %v", name, err)
		}
	}
	if n := rows(); n != 0 {
		t.Fatalf("%d rows written by refused prompts", n)
	}

	// Nothing chosen and nothing there: a new conversation; then that one.
	first := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) {
		in.Model = "m1"
		in.Prompt = strings.Repeat("é", 100)
	})
	if !first.NewConversation || first.Run.Status != agentwire.PromptQueued || first.Run.CreatedAt.IsZero() {
		t.Fatalf("first prompt: %+v", first)
	}
	conv := first.Run.ConversationID
	if _, err := uuid.Parse(conv); err != nil {
		t.Fatalf("conversation id %q", conv)
	}
	second := agentTestPrompt(t, s, own, sbx, nil)
	if second.NewConversation || second.Run.ConversationID != conv {
		t.Fatalf("a prompt without a choice left the latest conversation: %+v", second)
	}
	c, err := s.AgentConversationOf(ctx, own, sbx, conv)
	if err != nil || c.Prompts != 2 || c.LastModel != "m1" || c.LastHarness != agentwire.ProviderClaude || !c.Running {
		t.Fatalf("conversation after two prompts: %+v %v", c, err)
	}
	if c.LastPromptPreview != "do the thing" {
		t.Fatalf("preview of %d characters", len([]rune(c.LastPromptPreview)))
	}

	// The preview is the first 80 characters, whole characters.
	long := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) {
		in.ConversationID = conv
		in.Prompt = strings.Repeat("é", 100)
		in.Provider = agentwire.ProviderCodex
		in.Model = ""
	})
	c, err = s.AgentConversationOf(ctx, own, sbx, long.Run.ConversationID)
	if err != nil || c.LastPromptPreview != strings.Repeat("é", 80) || c.LastModel != "m1" || c.LastHarness != agentwire.ProviderCodex || c.Prompts != 3 {
		t.Fatalf("after a prompt without a model: preview %d characters model %q harness %q prompts %d %v",
			len([]rune(c.LastPromptPreview)), c.LastModel, c.LastHarness, c.Prompts, err)
	}

	// New starts another; the latest one is the new one.
	third := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) { in.NewConversation = true })
	if !third.NewConversation || third.Run.ConversationID == conv {
		t.Fatalf("new conversation: %+v", third)
	}
	latest, found, err := s.LatestAgentConversation(ctx, own, sbx)
	if err != nil || !found || latest.ID != third.Run.ConversationID {
		t.Fatalf("latest conversation: %+v %v %v", latest, found, err)
	}
	list, err := s.ListAgentConversations(ctx, own, sbx)
	if err != nil || len(list) != 2 || list[0].ID != third.Run.ConversationID || list[1].ID != conv {
		t.Fatalf("conversation list: %d %v", len(list), err)
	}
	if _, found, err := s.LatestAgentConversation(ctx, own, agentTestSandbox(t, s, own)); err != nil || found {
		t.Fatalf("latest conversation of a sandbox with none: %v %v", found, err)
	}

	// A copy before its first hello: a conversation the sandbox has no row for
	// is accepted when the caller says so, and made.
	copied := uuid.NewV7().String()
	q := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) {
		in.ConversationID = copied
		in.AllowUnknownConversation = true
	})
	if q.NewConversation {
		t.Fatal("a prompt to a conversation of the disk asks the agent server to make it")
	}
	if c, err := s.AgentConversationOf(ctx, own, sbx, copied); err != nil || c.Prompts != 1 {
		t.Fatalf("conversation of a copy: %+v %v", c, err)
	}
	cmds, err := s.PendingAgentCommands(ctx, own, sbx, 20)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cmds {
		if c.Command.ID == q.Run.ID && c.Command.Prompt.NewConversation {
			t.Fatal("the command of a copy's conversation says it is new")
		}
	}

	// Steer and interrupt need a conversation of the sandbox.
	if _, err := s.EnqueueAgentSteer(ctx, own, sbx, uuid.NewV7().String(), "x"); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("steer of an unknown conversation: %v", err)
	}
	if _, err := s.EnqueueAgentInterrupt(ctx, own, sbx, uuid.NewV7().String()); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("interrupt of an unknown conversation: %v", err)
	}
	if _, err := s.EnqueueAgentSteer(ctx, own, sbx, conv, ""); !agentTestIsFieldError(err) {
		t.Fatalf("steer without a message: %v", err)
	}
}

// agentTestIsFieldError reports whether err is an agentwire validation error.
func agentTestIsFieldError(err error) bool {
	_, ok := errors.AsType[*agentwire.FieldError](err)
	return ok
}

// TestAgentPromptEvent: a prompt queued with WriteEvent shows in the events
// before any delivery, and the agent server's event of that id replaces it and
// keeps its timestamp and place.
func TestAgentPromptEvent(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestSandbox(t, s, own)
	at := time.UnixMilli(1_700_000_000_000)

	q1 := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) {
		in.NewConversation = true
		in.WriteEvent = true
		in.Now = at
		in.Prompt = agentPromptMarker
	})
	if n := count(t, s, `SELECT count(*) FROM agent_runners WHERE sandbox_id = $1`, sbx); n != 0 {
		t.Fatalf("the agent server has not said hello, yet %d runner rows", n)
	}
	q2 := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) {
		in.ConversationID = q1.Run.ConversationID
		in.WriteEvent = true
		in.Now = at.Add(-time.Hour)
	})
	if q1.Event == nil || q1.Event.ID != q1.Run.ID || q1.Event.TS != at.UnixMilli() || q2.Event == nil || q2.Event.TS != at.UnixMilli()+1 {
		t.Fatalf("prompt events: %+v %+v", q1.Event, q2.Event)
	}
	if q := agentTestPrompt(t, s, own, sbx, nil); q.Event != nil {
		t.Fatalf("an event was written without WriteEvent: %+v", q.Event)
	}
	events := agentTestEvents(t, s, own, sbx)
	if len(events) != 2 || events[0].ID != q1.Run.ID || events[1].ID != q2.Run.ID {
		t.Fatalf("events: %d", len(events))
	}
	e := events[0]
	var data map[string]any
	if err := json.Unmarshal(e.Data, &data); err != nil {
		t.Fatal(err)
	}
	if e.Type != agentwire.EventPrompt || e.TaskID != q1.Run.ID || e.ConversationID != q1.Run.ConversationID ||
		data["status"] != "queued" || data["prompt"] != agentPromptMarker {
		t.Fatalf("prompt event: type %s task %s status %v", e.Type, e.TaskID, data["status"])
	}

	// The agent server's own prompt event of the same id replaces it.
	agentTestHello(t, s, own, sbx, "boot-a")
	replacement := agentwire.SandboxEvent{
		ID: q1.Run.ID, Type: agentwire.EventPrompt, TaskID: q1.Run.ID, ConversationID: q1.Run.ConversationID,
		Data: agentTestData(t, map[string]any{"prompt": agentPromptMarker, "status": "running"}),
	}
	res := agentTestApply(t, s, own, sbx, "boot-a", at.Add(time.Hour), agentTestItemEvent(1, replacement))
	if len(res.NewEvents) != 0 || len(res.ReplacedEvents) != 1 || res.ReplacedEvents[0].TS != at.UnixMilli() {
		t.Fatalf("replace: %+v", res)
	}
	events = agentTestEvents(t, s, own, sbx)
	if len(events) != 2 || events[0].ID != q1.Run.ID || events[0].Timestamp != at.UnixMilli() || !strings.Contains(string(events[0].Data), "running") {
		t.Fatalf("events after the replace: %d", len(events))
	}
}

// TestAgentStopHook: the stop hook ends the running runs as interrupted, with
// the reason, and leaves the queued ones, delivered or not, as they are.
func TestAgentStopHook(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestSandbox(t, s, own)
	ctx := t.Context()
	agentTestHello(t, s, own, sbx, "boot-a")
	conv := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) { in.NewConversation = true })
	same := func(in *db.AgentPromptInput) { in.ConversationID = conv.Run.ConversationID }
	p1, p2, p3 := conv.Run.ID, agentTestPrompt(t, s, own, sbx, same).Run.ID, agentTestPrompt(t, s, own, sbx, same).Run.ID
	for _, id := range []string{p1, p2} {
		if _, err := s.MarkAgentCommandDelivered(ctx, own, sbx, id, "boot-a", nil); err != nil {
			t.Fatal(err)
		}
	}
	agentTestApply(t, s, own, sbx, "boot-a", time.Now(),
		agentTestItemRun(1, agentwire.RunUpdate{PromptID: p1, Status: agentwire.PromptRunning}))

	changes, err := s.InterruptRunningAgentRuns(ctx, own, sbx, "sandbox stopped")
	if err != nil || len(changes) != 1 || changes[0].PromptID != p1 || changes[0].From != agentwire.PromptRunning ||
		changes[0].To != agentwire.PromptInterrupted || changes[0].ConversationID != conv.Run.ConversationID {
		t.Fatalf("stop hook: %+v %v", changes, err)
	}
	r, err := s.AgentPromptRunOf(ctx, own, sbx, p1)
	if err != nil || r.Status != agentwire.PromptInterrupted || r.Error != "sandbox stopped" || r.EndedAt == nil {
		t.Fatalf("interrupted run: %+v %v", r, err)
	}
	if st := agentTestCommandState(t, s, own, sbx, p1); st != db.AgentCommandDone {
		t.Fatalf("command of the interrupted run: %s", st)
	}
	for _, id := range []string{p2, p3} {
		if st := agentTestRunStatus(t, s, own, sbx, id); st != agentwire.PromptQueued {
			t.Fatalf("queued run %s became %s", id, st)
		}
	}
	if st := agentTestCommandState(t, s, own, sbx, p3); st != db.AgentCommandPending {
		t.Fatalf("undelivered command: %s", st)
	}
	if again, err := s.InterruptRunningAgentRuns(ctx, own, sbx, "sandbox stopped"); err != nil || len(again) != 0 {
		t.Fatalf("stop hook again: %+v %v", again, err)
	}
	active, err := s.ActiveAgentRuns(ctx, own, sbx)
	if err != nil || len(active) != 2 || active[0].ID != p2 || active[1].ID != p3 {
		t.Fatalf("active runs: %d %v", len(active), err)
	}
}
