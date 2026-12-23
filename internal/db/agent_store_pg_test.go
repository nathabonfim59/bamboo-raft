package db_test

// Real-Postgres tests of the agent store (migrations 00041-00043): the schema,
// the account settings, the hello of the agent server, the sealed runner token,
// tenancy and the deletion of a sandbox's agent rows. Gated by
// BBRAFT_TEST_DATABASE_URL through dbtest.Open. Helpers carry the agentTest
// prefix. Tokens and prompt text are never printed: failures report names and
// counts.

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// agentTables are the tables of the three migrations.
var agentTables = []string{
	"agent_settings", "agent_runners", "agent_conversations", "prompt_runs", "agent_commands",
	"agent_event_clocks", "agent_events", "agent_texts",
}

// agentTestPGCode returns the SQLSTATE of err.
func agentTestPGCode(err error) string {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		return pgErr.Code
	}
	return ""
}

// TestAgentMigrationUpDownUp: the three migrations roll back and forward.
func TestAgentMigrationUpDownUp(t *testing.T) {
	s := dbtestOpen(t)
	provider := phase1Provider(t, s)
	have := func() int64 {
		return count(t, s, `SELECT count(*) FROM information_schema.tables
			WHERE table_schema = current_schema() AND table_name = ANY ($1)`, agentTables)
	}
	if n := have(); n != int64(len(agentTables)) {
		t.Fatalf("%d agent tables, want %d", n, len(agentTables))
	}
	if _, err := provider.DownTo(t.Context(), 40); err != nil {
		t.Fatalf("down to 40: %v", err)
	}
	if n := have(); n != 0 {
		t.Fatalf("%d agent tables survived the down migrations", n)
	}
	if _, err := provider.Up(t.Context()); err != nil {
		t.Fatalf("up: %v", err)
	}
	if n := have(); n != int64(len(agentTables)) {
		t.Fatalf("%d agent tables after up, want %d", n, len(agentTables))
	}
}

// TestAgentSchemaChecks: the CHECKs, keys and foreign keys refuse what the
// state machines never write.
func TestAgentSchemaChecks(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestSandbox(t, s, own)
	conv := uuid.NewV7().String()
	run := uuid.NewV7().String()
	insertEvent := `INSERT INTO agent_events (sandbox_id, id, owner_id, type, ts) VALUES ($1, $3, $2, $4, $5)`
	insertRun := `INSERT INTO prompt_runs (id, owner_id, sandbox_id, conversation_id, status, prompt, provider)
		VALUES ($3, $2, $1, $4, $5, 'p', 'claude')`
	if _, err := s.Pool().Exec(t.Context(), insertEvent, sbx, own, "ev-1", "response", 100); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		sql  string
		args []any
		code string
	}{
		{"run status", insertRun, []any{sbx, own, run, conv, "bogus"}, "23514"},
		{"run id not a uuid", insertRun, []any{sbx, own, "prompt_1", conv, "queued"}, "23514"},
		{"run conversation not a uuid", insertRun, []any{sbx, own, run, "c1", "queued"}, "23514"},
		{"run of an unknown sandbox", insertRun, []any{"bx_nothere1", own, run, conv, "queued"}, "23503"},
		{"event type", insertEvent, []any{sbx, own, "ev-2", "bogus", 101}, "23514"},
		{"event id characters", insertEvent, []any{sbx, own, "ev 3", "response", 102}, "23514"},
		{"event ts twice in a sandbox", insertEvent, []any{sbx, own, "ev-4", "response", 100}, "23505"},
		{"event id twice in a sandbox", insertEvent, []any{sbx, own, "ev-1", "response", 103}, "23505"},
		{"command state", `INSERT INTO agent_commands (sandbox_id, id, owner_id, kind, payload, state)
			VALUES ($1, 'c1', $2, 'prompt', '{}', 'bogus')`, []any{sbx, own}, "23514"},
		{"command kind", `INSERT INTO agent_commands (sandbox_id, id, owner_id, kind, payload)
			VALUES ($1, 'c1', $2, 'bogus', '{}')`, []any{sbx, own}, "23514"},
		{"command payload not an object", `INSERT INTO agent_commands (sandbox_id, id, owner_id, kind, payload)
			VALUES ($1, 'c1', $2, 'prompt', '[]')`, []any{sbx, own}, "23514"},
		{"runner token too short", `INSERT INTO agent_runners (sandbox_id, owner_id, boot_id, port, token_sealed)
			VALUES ($1, $2, 'b', 7999, '\x0102')`, []any{sbx, own}, "23514"},
		{"text of an unknown event", `INSERT INTO agent_texts (sandbox_id, event_id, message_id, owner_id)
			VALUES ($1, 'nope', 'm', $2)`, []any{sbx, own}, "23503"},
		{"settings provider shape", `INSERT INTO agent_settings (owner_id, default_provider) VALUES ($1, 'Not A Provider')`,
			[]any{own}, "23514"},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := s.Pool().Exec(t.Context(), c.sql, c.args...)
			if got := agentTestPGCode(err); got != c.code {
				t.Fatalf("SQLSTATE %q (%v), want %q", got, err, c.code)
			}
		})
	}
}

// TestAgentSettings: an account with no settings reads zero ones; a write
// replaces them; bad values and unknown accounts are refused.
func TestAgentSettings(t *testing.T) {
	s, own := agentTestStore(t)
	got, err := s.AgentSettingsOf(t.Context(), own)
	if err != nil || got.DefaultProvider != "" || got.DefaultModel != "" || got.Fast == nil || len(got.Fast) != 0 {
		t.Fatalf("empty settings: %+v %v", got, err)
	}
	want := db.AgentSettings{
		Owner: own, DefaultProvider: agentwire.ProviderCodex, DefaultModel: "model-a",
		Fast: map[string]bool{"model-a": true, "model-b": false},
	}
	if err := s.PutAgentSettings(t.Context(), want); err != nil {
		t.Fatalf("put: %v", err)
	}
	got, err = s.AgentSettingsOf(t.Context(), own)
	if err != nil || got.DefaultProvider != want.DefaultProvider || got.DefaultModel != want.DefaultModel ||
		len(got.Fast) != 2 || !got.Fast["model-a"] || got.Fast["model-b"] {
		t.Fatalf("read back: %+v %v", got, err)
	}
	if err := s.PutAgentSettings(t.Context(), db.AgentSettings{Owner: own}); err != nil {
		t.Fatalf("replace with empty: %v", err)
	}
	if got, _ := s.AgentSettingsOf(t.Context(), own); got.DefaultProvider != "" || len(got.Fast) != 0 {
		t.Fatalf("replaced settings: %+v", got)
	}

	tooMany := map[string]bool{}
	for i := range db.MaxAgentFastModels + 1 {
		tooMany[fmt.Sprintf("m%d", i)] = true
	}
	for _, c := range []struct {
		name string
		in   db.AgentSettings
		want error
	}{
		{"unknown provider", db.AgentSettings{Owner: own, DefaultProvider: "nope"}, db.ErrInvalidAgentSettings},
		{"model too long", db.AgentSettings{Owner: own, DefaultModel: strings.Repeat("m", db.MaxAgentModelLen+1)}, db.ErrInvalidAgentSettings},
		{"model with NUL", db.AgentSettings{Owner: own, DefaultModel: "m\x00x"}, db.ErrInvalidAgentSettings},
		{"model with a newline", db.AgentSettings{Owner: own, DefaultModel: "m\nx"}, db.ErrInvalidAgentSettings},
		{"fast model with a control character", db.AgentSettings{Owner: own, Fast: map[string]bool{"m\x1bx": true}}, db.ErrInvalidAgentSettings},
		{"model not UTF-8", db.AgentSettings{Owner: own, DefaultModel: "m\xffx"}, db.ErrInvalidAgentSettings},
		{"empty fast model", db.AgentSettings{Owner: own, Fast: map[string]bool{"": true}}, db.ErrInvalidAgentSettings},
		{"too many fast models", db.AgentSettings{Owner: own, Fast: tooMany}, db.ErrInvalidAgentSettings},
		{"unknown account", db.AgentSettings{Owner: uuid.NewV7()}, db.ErrNotFound},
	} {
		t.Run(c.name, func(t *testing.T) {
			if err := s.PutAgentSettings(t.Context(), c.in); !errors.Is(err, c.want) {
				t.Fatalf("put: %v, want %v", err, c.want)
			}
		})
	}
}

// TestAgentHelloBoots: a first hello makes the runner row; the same boot again
// changes nothing; a new boot fails the command and interrupts the run that had
// started in the old one, sends back to pending the prompt the old one took but
// never started (agent_redeliver.go), and keeps what was never delivered.
func TestAgentHelloBoots(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestSandbox(t, s, own)
	ctx := t.Context()

	first := agentTestHello(t, s, own, sbx, "boot-a")
	if !first.First || first.NewBoot || first.AckedSeq != 0 {
		t.Fatalf("first hello: %+v", first)
	}
	p1 := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) { in.NewConversation = true })
	conv := p1.Run.ConversationID
	same := func(in *db.AgentPromptInput) { in.ConversationID = conv }
	p2 := agentTestPrompt(t, s, own, sbx, same)
	p3 := agentTestPrompt(t, s, own, sbx, same)
	for _, id := range []string{p1.Run.ID, p2.Run.ID} {
		if _, err := s.MarkAgentCommandDelivered(ctx, own, sbx, id, "boot-a", nil); err != nil {
			t.Fatalf("deliver %s: %v", id, err)
		}
	}
	agentTestApply(t, s, own, sbx, "boot-a", time.Now(),
		agentTestItemRun(1, agentwire.RunUpdate{PromptID: p1.Run.ID, Status: agentwire.PromptRunning}))

	again := agentTestHello(t, s, own, sbx, "boot-a")
	if again.First || again.NewBoot || len(again.InterruptedRuns) != 0 || len(again.FailedCommands) != 0 || again.AckedSeq != 1 {
		t.Fatalf("same boot hello: %+v", again)
	}
	if st := agentTestRunStatus(t, s, own, sbx, p1.Run.ID); st != agentwire.PromptRunning {
		t.Fatalf("running run after a same-boot hello: %s", st)
	}

	next := agentTestHello(t, s, own, sbx, "boot-b")
	if next.First || !next.NewBoot || next.AckedSeq != 1 {
		t.Fatalf("new boot hello: %+v", next)
	}
	if got, want := agentTestRunIDs(next.InterruptedRuns), agentTestSorted(p1.Run.ID); !slices.Equal(got, want) {
		t.Fatalf("interrupted runs %v, want %v", got, want)
	}
	if got, want := agentTestSorted(next.FailedCommands...), agentTestSorted(p1.Run.ID); !slices.Equal(got, want) {
		t.Fatalf("failed commands %v, want %v", got, want)
	}
	if !slices.Equal(next.RequeuedCommands, []string{p2.Run.ID}) {
		t.Fatalf("requeued commands %v, want %v", next.RequeuedCommands, p2.Run.ID)
	}
	if st := agentTestRunStatus(t, s, own, sbx, p2.Run.ID); st != agentwire.PromptQueued {
		t.Fatalf("taken but never started run after the new boot: %s", st)
	}
	for _, id := range []string{p1.Run.ID} {
		r, err := s.AgentPromptRunOf(ctx, own, sbx, id)
		if err != nil || r.Status != agentwire.PromptInterrupted || r.Error != db.AgentErrRestarted || r.EndedAt == nil {
			t.Fatalf("run %s after the new boot: %+v %v", id, r, err)
		}
		if st := agentTestCommandState(t, s, own, sbx, id); st != db.AgentCommandFailed {
			t.Fatalf("command %s after the new boot: %s", id, st)
		}
	}
	if st := agentTestRunStatus(t, s, own, sbx, p3.Run.ID); st != agentwire.PromptQueued {
		t.Fatalf("undelivered run after the new boot: %s", st)
	}
	pending, err := s.PendingAgentCommands(ctx, own, sbx, 10)
	if err != nil || len(pending) != 2 || pending[0].Command.ID != p2.Run.ID || pending[1].Command.ID != p3.Run.ID {
		t.Fatalf("pending after the new boot: %d %v; want p2 then p3", len(pending), err)
	}

	// The old boot's runner is gone: its batches are refused, and a delivery
	// recorded late closes the prompt it accepted (the agent server that took it
	// is gone) instead of leaving it pending to run twice.
	req := &agentwire.EventsRequest{BootID: "boot-a"}
	if _, err := s.ApplyAgentEvents(ctx, own, sbx, req, time.Now()); !errors.Is(err, db.ErrAgentStaleBoot) {
		t.Fatalf("batch of the old boot: %v", err)
	}
	change, err := s.MarkAgentCommandDelivered(ctx, own, sbx, p3.Run.ID, "boot-a", nil)
	if !errors.Is(err, db.ErrConflict) || change == nil || change.PromptID != p3.Run.ID ||
		change.From != agentwire.PromptQueued || change.To != agentwire.PromptInterrupted || change.ConversationID != conv {
		t.Fatalf("delivery in the old boot: %+v %v", change, err)
	}
	if r, err := s.AgentPromptRunOf(ctx, own, sbx, p3.Run.ID); err != nil || r.Status != agentwire.PromptInterrupted || r.Error != db.AgentErrRestarted {
		t.Fatalf("run of a late delivery: %+v %v", r, err)
	}
	if st := agentTestCommandState(t, s, own, sbx, p3.Run.ID); st != db.AgentCommandFailed {
		t.Fatalf("command of a late delivery: %s", st)
	}
	if pending, err := s.PendingAgentCommands(ctx, own, sbx, 10); err != nil || len(pending) != 1 || pending[0].Command.ID != p2.Run.ID {
		t.Fatalf("pending after the late delivery: %d %v; want p2 only", len(pending), err)
	}
	if again, err := s.MarkAgentCommandDelivered(ctx, own, sbx, p3.Run.ID, "boot-a", nil); !errors.Is(err, db.ErrConflict) || again != nil {
		t.Fatalf("late delivery twice: %+v %v", again, err)
	}
	p4 := agentTestPrompt(t, s, own, sbx, same)
	if change, err := s.MarkAgentCommandDelivered(ctx, own, sbx, p4.Run.ID, "boot-b", nil); err != nil || change != nil {
		t.Fatalf("delivery in the new boot: %+v %v", change, err)
	}
}

// TestAgentHelloCopy: the hello of a copied sandbox makes conversation rows for
// what its disk holds; a second hello keeps them as they are.
func TestAgentHelloCopy(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestSandbox(t, s, own)
	c1, c2 := uuid.NewV7().String(), uuid.NewV7().String()
	res := agentTestHello(t, s, own, sbx, "boot-a", agentTestConvSummary(c1, 4), agentTestConvSummary(c2, 1))
	if got, want := agentTestSorted(res.CreatedConversations...), agentTestSorted(c1, c2); !slices.Equal(got, want) {
		t.Fatalf("created %v, want %v", got, want)
	}
	list, err := s.ListAgentConversations(t.Context(), own, sbx)
	if err != nil || len(list) != 2 {
		t.Fatalf("conversations: %d %v", len(list), err)
	}
	for _, c := range list {
		if c.Owner != own || c.SandboxID != sbx || c.LastHarness != agentwire.ProviderClaude || c.LastModel != "model-x" ||
			c.LastPromptPreview != "an earlier prompt" || c.LastPromptAt == nil || c.Running {
			t.Fatalf("conversation %s: %+v", c.ID, c)
		}
		if c.ID == c1 && c.Prompts != 4 {
			t.Fatalf("conversation %s counts %d prompts, want 4", c.ID, c.Prompts)
		}
	}

	// A prompt moves the counters; a later hello does not move them back.
	q := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) { in.ConversationID = c1 })
	if q.NewConversation {
		t.Fatal("a prompt to a known conversation started a new one")
	}
	again := agentTestHello(t, s, own, sbx, "boot-a", agentTestConvSummary(c1, 4), agentTestConvSummary(uuid.NewV7().String(), 0))
	if len(again.CreatedConversations) != 1 {
		t.Fatalf("second hello created %v", again.CreatedConversations)
	}
	c, err := s.AgentConversationOf(t.Context(), own, sbx, c1)
	if err != nil || c.Prompts != 5 || !c.Running {
		t.Fatalf("conversation after the second hello: %+v %v", c, err)
	}

	// Another account's sandbox is not found, whatever the hello says.
	other := owner(t, s)
	req := &agentwire.HelloRequest{BootID: "b", Version: "1", Port: 7999, Token: agentTestToken("b")}
	if _, err := s.ApplyAgentHello(t.Context(), other, sbx, req, time.Now()); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("hello of another owner: %v", err)
	}
}

// TestAgentRunnerTokenSealed: a dump of the runner row never holds the token;
// the dispatcher's read opens it; a row copied to another sandbox does not
// open; the redacting forms never print it.
func TestAgentRunnerTokenSealed(t *testing.T) {
	s, own := agentTestStore(t)
	sbx, other := agentTestSandbox(t, s, own), agentTestSandbox(t, s, own)
	agentTestHello(t, s, own, sbx, "boot-a")
	agentTestHello(t, s, own, other, "boot-b")
	token := agentTestToken("boot-a")

	var dump string
	if err := s.Pool().QueryRow(t.Context(), `SELECT r::text FROM agent_runners r WHERE sandbox_id = $1`, sbx).Scan(&dump); err != nil {
		t.Fatal(err)
	}
	for name, form := range map[string]string{
		"plain": token, "hex": hex.EncodeToString([]byte(token)),
		"base64": base64.StdEncoding.EncodeToString([]byte(token)), "raw base64": base64.RawStdEncoding.EncodeToString([]byte(token)),
	} {
		if strings.Contains(dump, form) {
			t.Fatalf("the runner row holds the token as %s", name)
		}
	}
	var sealed []byte
	if err := s.Pool().QueryRow(t.Context(), `SELECT token_sealed FROM agent_runners WHERE sandbox_id = $1`, sbx).Scan(&sealed); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(sealed, []byte(token)) {
		t.Fatal("the sealed token holds the token")
	}

	a, err := s.AgentRunnerForDelivery(t.Context(), own, sbx)
	if err != nil || a.Token() != token || a.BootID != "boot-a" || a.Port != agentwire.RunnerPort {
		t.Fatalf("delivery read: boot %q port %d %v", a.BootID, a.Port, err)
	}
	var logs bytes.Buffer
	slog.New(slog.NewTextHandler(&logs, nil)).Info("runner", "access", a)
	for name, text := range map[string]string{
		"%v": fmt.Sprintf("%v", a), "%+v": fmt.Sprintf("%+v", a), "%#v": fmt.Sprintf("%#v", a), "slog": logs.String(),
	} {
		if strings.Contains(text, token) {
			t.Fatalf("%s prints the token", name)
		}
	}
	info, found, err := s.AgentRunnerOf(t.Context(), own, sbx)
	if err != nil || !found || info.BootID != "boot-a" || len(info.Harnesses) != 1 || !info.Harnesses[0].Installed {
		t.Fatalf("runner info: %+v %v %v", info, found, err)
	}

	// Another account does not see the runner.
	if _, err := s.AgentRunnerForDelivery(t.Context(), owner(t, s), sbx); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("delivery read of another owner: %v", err)
	}

	// The same bytes in another sandbox's row do not open: the AAD names the
	// sandbox. The error names neither the token nor the bytes.
	if _, err := s.Pool().Exec(t.Context(),
		`UPDATE agent_runners SET token_sealed = $2 WHERE sandbox_id = $1`, other, sealed); err != nil {
		t.Fatal(err)
	}
	_, err = s.AgentRunnerForDelivery(t.Context(), own, other)
	if !errors.Is(err, db.ErrAgentTokenUnusable) || strings.Contains(err.Error(), token) {
		t.Fatalf("copied row: %v", err)
	}

	// A hello seals again; a new token is the one that opens.
	agentTestHello(t, s, own, other, "boot-c")
	if a, err := s.AgentRunnerForDelivery(t.Context(), own, other); err != nil || a.Token() != agentTestToken("boot-c") {
		t.Fatalf("after a new hello: %v", err)
	}
}

// agentTestSeed gives a sandbox a row in every agent table but the settings:
// a runner, a conversation, a prompt run with its command and event, an event
// of the agent server and the open text of its message. It returns the prompt
// and conversation ids.
func agentTestSeed(t *testing.T, s *db.Store, own uuid.UUID, sandboxID string) (promptID, convID string) {
	t.Helper()
	agentTestHello(t, s, own, sandboxID, "boot-a")
	q := agentTestPrompt(t, s, own, sandboxID, func(in *db.AgentPromptInput) {
		in.NewConversation = true
		in.WriteEvent = true
	})
	promptID, convID = q.Run.ID, q.Run.ConversationID
	if _, err := s.MarkAgentCommandDelivered(t.Context(), own, sandboxID, promptID, "boot-a", nil); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	ev := agentTestResponse(t, "msg-1", convID, true, "")
	ev.TaskID = promptID
	res := agentTestApply(t, s, own, sandboxID, "boot-a", time.Now(),
		agentTestItemRun(1, agentwire.RunUpdate{PromptID: promptID, Status: agentwire.PromptRunning}),
		agentTestItemEvent(2, ev),
		agentTestItemDelta(3, agentwire.Delta{
			EventID: "msg-1", MessageID: "msg-1", ConversationID: convID, PromptID: promptID, Offset: 0, Text: "hi",
		}))
	if len(res.Ignored) != 0 || len(res.Deltas) != 1 {
		t.Fatalf("seed batch: ignored %v, %d deltas", agentTestIgnored(res), len(res.Deltas))
	}
	return promptID, convID
}

// TestAgentOwnerEverywhere: every row of every agent table has the owner of
// its sandbox, and another account reads, writes and applies nothing.
func TestAgentOwnerEverywhere(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestSandbox(t, s, own)
	promptID, convID := agentTestSeed(t, s, own, sbx)
	if err := s.PutAgentSettings(t.Context(), db.AgentSettings{Owner: own, DefaultProvider: agentwire.ProviderClaude}); err != nil {
		t.Fatal(err)
	}
	for _, table := range agentTables {
		if n := count(t, s, `SELECT count(*) FROM `+table); n == 0 {
			t.Fatalf("%s has no row: the fixture misses a table", table)
		}
		if n := count(t, s, `SELECT count(*) FROM `+table+` WHERE owner_id IS DISTINCT FROM $1`, own); n != 0 {
			t.Fatalf("%d rows of %s have another owner or none", n, table)
		}
	}

	other := owner(t, s)
	ctx := t.Context()
	if page, err := s.ListAgentEvents(ctx, other, sbx, db.AgentEventsQuery{}); err != nil || len(page.Events) != 0 {
		t.Fatalf("events of another owner: %d %v", len(page.Events), err)
	}
	if _, err := s.AgentPromptRunOf(ctx, other, sbx, promptID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("run of another owner: %v", err)
	}
	if _, err := s.AgentConversationOf(ctx, other, sbx, convID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("conversation of another owner: %v", err)
	}
	if list, err := s.ListAgentConversations(ctx, other, sbx); err != nil || len(list) != 0 {
		t.Fatalf("conversations of another owner: %d %v", len(list), err)
	}
	if _, err := s.AgentCommandOf(ctx, other, sbx, promptID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("command of another owner: %v", err)
	}
	if runs, err := s.ActiveAgentRuns(ctx, other, sbx); err != nil || len(runs) != 0 {
		t.Fatalf("active runs of another owner: %d %v", len(runs), err)
	}
	_, err := s.EnqueueAgentPrompt(ctx, db.AgentPromptInput{Owner: other, SandboxID: sbx, Provider: agentwire.ProviderClaude, Prompt: "x"})
	if !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("prompt of another owner: %v", err)
	}
	if _, err := s.EnqueueAgentInstall(ctx, other, sbx, agentwire.ProviderCodex); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("install of another owner: %v", err)
	}
	if _, err := s.ApplyAgentEvents(ctx, other, sbx, &agentwire.EventsRequest{BootID: "boot-a"}, time.Now()); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("batch of another owner: %v", err)
	}
	changes, err := s.InterruptRunningAgentRuns(ctx, other, sbx, "stop")
	if !errors.Is(err, db.ErrNotFound) || len(changes) != 0 {
		t.Fatalf("stop hook of another owner: %v %v", changes, err)
	}
	if st := agentTestRunStatus(t, s, own, sbx, promptID); st != agentwire.PromptRunning {
		t.Fatalf("run after another owner's stop hook: %s", st)
	}
	ev := agentwire.SandboxEvent{ID: "x", Type: agentwire.EventSteer}
	if _, _, err := s.InsertAgentEvent(ctx, other, sbx, &ev, time.Now()); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("event of another owner: %v", err)
	}
}

// TestAgentDeletionErasesAgentRows: the records step of a sandbox deletion
// erases the agent rows of all seven tables, counts them, and a recount finds
// none; the deleted sandbox accepts nothing more.
func TestAgentDeletionErasesAgentRows(t *testing.T) {
	s := outputOpen(t)
	own := owner(t, s)
	sbx := agentTestSandbox(t, s, own)
	other := agentTestSandbox(t, s, own)
	agentTestSeed(t, s, own, sbx)
	otherPrompt, _ := agentTestSeed(t, s, own, other)

	op := acceptDelete(t, s, own, sbx)
	params := db.EraseRecordsParams{Owner: own, SandboxID: sbx, OperationID: op.ID, WebhookWait: time.Hour}
	if _, err := s.DeleteSandboxOutput(t.Context(), own, sbx, 100); err != nil {
		t.Fatal(err)
	}
	delstepsSettle(t, s, delstepsKey(op.ID, db.StepOutput, ""), db.StepOutcome{Evidence: map[string]any{"rows": 0}})

	got, err := s.EraseSandboxRecords(t.Context(), params)
	if err != nil {
		t.Fatalf("erase records: %v", err)
	}
	if got.AgentTexts != 1 || got.AgentEvents != 2 || got.AgentEventClocks != 1 || got.AgentCommands != 1 ||
		got.PromptRuns != 1 || got.AgentConversations != 1 || got.AgentRunners != 1 {
		t.Fatalf("erased %+v", got)
	}
	left, err := s.SandboxRecordsLeft(t.Context(), own, sbx)
	if err != nil || !left.Zero() {
		t.Fatalf("left %+v %v", left, err)
	}
	for _, table := range agentTables[1:] {
		if n := count(t, s, `SELECT count(*) FROM `+table+` WHERE sandbox_id = $1`, sbx); n != 0 {
			t.Fatalf("%d rows of %s are left", n, table)
		}
		if n := count(t, s, `SELECT count(*) FROM `+table+` WHERE sandbox_id = $1`, other); n == 0 {
			t.Fatalf("the other sandbox lost its rows of %s", table)
		}
	}
	if _, err := s.AgentRunnerForDelivery(t.Context(), own, sbx); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("runner of the deleted sandbox: %v", err)
	}
	req := &agentwire.HelloRequest{BootID: "boot-z", Version: "1", Port: 7999, Token: agentTestToken("z")}
	if _, err := s.ApplyAgentHello(t.Context(), own, sbx, req, time.Now()); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("hello of the deleted sandbox: %v", err)
	}
	if _, err := s.ApplyAgentEvents(t.Context(), own, sbx, &agentwire.EventsRequest{BootID: "boot-a"}, time.Now()); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("batch of the deleted sandbox: %v", err)
	}
	if _, err := s.EnqueueAgentInstall(t.Context(), own, sbx, agentwire.ProviderClaude); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("command to the deleted sandbox: %v", err)
	}
	if st := agentTestRunStatus(t, s, own, other, otherPrompt); st != agentwire.PromptRunning {
		t.Fatalf("the other sandbox's run: %s", st)
	}
}
