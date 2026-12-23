package agentwire

import (
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

// canary stands for a secret or a prompt. Every failing case that puts a string
// in the wrong place includes it, and the runner checks that no error repeats
// it.
const canary = "canary-7f3a9c"

const (
	testConv    = "0192f5a0-7c1e-7a3b-9d4e-1b2c3d4e5f61"
	testConv2   = "0192f5a0-7c1e-7a3b-9d4e-1b2c3d4e5f62"
	testPrompt  = "0192f5a0-7c1e-7a3b-9d4e-1b2c3d4e5f60"
	testToken   = "bbraft_runner_0123456789abcdefghijklmnop"
	testCreated = "2026-12-17T09:00:00Z"
)

// vcase is one row of a validation table. field is the field the error must
// name; empty means the value must be valid.
type vcase[T any] struct {
	name   string
	mutate func(*T)
	field  string
}

// validatorPtr is *T with a Validate method.
type validatorPtr[T any] interface {
	*T
	Validate() error
}

// runCases applies each row to a fresh valid value and checks the answer of
// Validate: valid, or a *FieldError naming field and not repeating the canary.
func runCases[T any, PT validatorPtr[T]](t *testing.T, base func() T, cases []vcase[T]) {
	t.Helper()
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			v := base()
			if c.mutate != nil {
				c.mutate(&v)
			}
			err := PT(&v).Validate()
			if c.field == "" {
				if err != nil {
					t.Fatalf("want valid, got %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("want an error naming %q, got none", c.field)
			}
			fe, ok := errors.AsType[*FieldError](err)
			if !ok {
				t.Fatalf("error %T is not a *FieldError: %v", err, err)
			}
			if fe.Field != c.field {
				t.Errorf("error names field %q, want %q (%v)", fe.Field, c.field, err)
			}
			if fe.Reason == "" {
				t.Error("error has no reason")
			}
			if strings.Contains(err.Error(), canary) {
				t.Errorf("error repeats the value: %v", err)
			}
		})
	}
}

func mustTime(t *testing.T) time.Time {
	t.Helper()
	ts, err := time.Parse(time.RFC3339, testCreated)
	if err != nil {
		t.Fatal(err)
	}
	return ts
}

func validEvent() SandboxEvent {
	return SandboxEvent{
		ID: "msg_01", Type: EventResponse, Timestamp: 1797501600000,
		TaskID: testPrompt, ConversationID: testConv,
		Data: jsontext.Value(`{"text":"hi"}`),
	}
}

func TestSandboxEventValidate(t *testing.T) {
	t.Parallel()
	big := jsontext.Value(`{"t":"` + strings.Repeat("a", MaxEventBytes) + `"}`)
	runCases(t, validEvent, []vcase[SandboxEvent]{
		{"valid", nil, ""},
		{"valid uuid id", func(e *SandboxEvent) { e.ID = testPrompt }, ""},
		{"valid without optional members", func(e *SandboxEvent) { e.TaskID, e.ConversationID, e.Data = "", "", nil }, ""},
		{"valid empty data object", func(e *SandboxEvent) { e.Data = jsontext.Value(`{}`) }, ""},
		{"valid zero timestamp", func(e *SandboxEvent) { e.Timestamp = 0 }, ""},
		{"id empty", func(e *SandboxEvent) { e.ID = "" }, "id"},
		{"id bad character", func(e *SandboxEvent) { e.ID = canary + "!" }, "id"},
		{"id with slash", func(e *SandboxEvent) { e.ID = "a/" + canary }, "id"},
		{"id too long", func(e *SandboxEvent) { e.ID = canary + strings.Repeat("a", MaxIDLen) }, "id"},
		{"id at the limit", func(e *SandboxEvent) { e.ID = strings.Repeat("a", MaxIDLen) }, ""},
		{"type unknown", func(e *SandboxEvent) { e.Type = EventType(canary) }, "type"},
		{"type empty", func(e *SandboxEvent) { e.Type = "" }, "type"},
		{"timestamp negative", func(e *SandboxEvent) { e.Timestamp = -1 }, "timestamp"},
		{"taskId bad", func(e *SandboxEvent) { e.TaskID = canary + " x" }, "taskId"},
		{"conversationId not a uuid", func(e *SandboxEvent) { e.ConversationID = canary }, "conversationId"},
		{"conversationId uppercase", func(e *SandboxEvent) { e.ConversationID = strings.ToUpper(testConv) }, "conversationId"},
		{"data array", func(e *SandboxEvent) { e.Data = jsontext.Value(`["` + canary + `"]`) }, "data"},
		{"data string", func(e *SandboxEvent) { e.Data = jsontext.Value(`"` + canary + `"`) }, "data"},
		{"data null", func(e *SandboxEvent) { e.Data = jsontext.Value(`null`) }, "data"},
		{"data not JSON", func(e *SandboxEvent) { e.Data = jsontext.Value(`{"a":` + canary) }, "data"},
		{"event too large", func(e *SandboxEvent) { e.Data = big }, "event"},
	})
}

func TestSandboxEventEncodedSize(t *testing.T) {
	t.Parallel()
	e := validEvent()
	n, err := e.EncodedSize()
	if err != nil {
		t.Fatal(err)
	}
	want := `{"id":"msg_01","type":"response","timestamp":1797501600000,"taskId":"` + testPrompt +
		`","conversationId":"` + testConv + `","data":{"text":"hi"}}`
	if n != len(want) {
		t.Errorf("EncodedSize = %d, want %d", n, len(want))
	}
	// The limit is on the encoding, so an event just under it passes and
	// one byte over fails.
	base := len(`{"id":"msg_01","type":"response","timestamp":0,"data":{"t":""}}`)
	pad := MaxEventBytes - base
	at := SandboxEvent{ID: "msg_01", Type: EventResponse, Data: jsontext.Value(`{"t":"` + strings.Repeat("a", pad) + `"}`)}
	if err := at.Validate(); err != nil {
		t.Errorf("event of exactly MaxEventBytes: %v", err)
	}
	over := SandboxEvent{ID: "msg_01", Type: EventResponse, Data: jsontext.Value(`{"t":"` + strings.Repeat("a", pad+1) + `"}`)}
	if err := over.Validate(); err == nil {
		t.Error("event of MaxEventBytes+1 must fail")
	}
}

func validCommandPrompt() Command {
	return Command{
		ID: testPrompt, Kind: CommandPrompt,
		Prompt: &PromptCommand{
			ConversationID: testConv, NewConversation: true, Provider: ProviderClaude,
			Model: "claude-opus-5-5", ReasoningEffort: "high", Speed: SpeedFast,
			Prompt: "Fix the test.", Cwd: "/home/user/web",
		},
	}
}

func TestCommandValidate(t *testing.T) {
	t.Parallel()
	steer := func(c *Command) {
		*c = Command{ID: "s1", Kind: CommandSteer, Steer: &SteerCommand{ConversationID: testConv, Message: "also this"}}
	}
	interrupt := func(c *Command) {
		*c = Command{ID: "i1", Kind: CommandInterrupt, Interrupt: &InterruptCommand{}}
	}
	install := func(c *Command) {
		*c = Command{ID: "n1", Kind: CommandInstall, Install: &InstallCommand{Provider: ProviderCodex}}
	}
	with := func(f func(*Command)) func(*Command) { return f }
	runCases(t, validCommandPrompt, []vcase[Command]{
		{"valid prompt", nil, ""},
		{"valid steer", steer, ""},
		{"valid interrupt of all", interrupt, ""},
		{"valid interrupt of one", with(func(c *Command) { interrupt(c); c.Interrupt.ConversationID = testConv }), ""},
		{"valid install", install, ""},
		{"valid prompt with only required members", func(c *Command) {
			c.Prompt = &PromptCommand{ConversationID: testConv, Provider: ProviderPi, Prompt: "x"}
		}, ""},
		{"id empty", func(c *Command) { c.ID = "" }, "id"},
		{"id bad character", func(c *Command) { c.ID = canary + "\n" }, "id"},
		{"id too long", func(c *Command) { c.ID = canary + strings.Repeat("a", MaxIDLen) }, "id"},
		{"kind unknown", func(c *Command) { c.Kind = CommandKind(canary) }, "kind"},
		{"kind empty", func(c *Command) { c.Kind = "" }, "kind"},
		{"payload missing", func(c *Command) { c.Prompt = nil }, "prompt"},
		{"steer payload missing", with(func(c *Command) { steer(c); c.Steer = nil }), "steer"},
		{"interrupt payload missing", with(func(c *Command) { interrupt(c); c.Interrupt = nil }), "interrupt"},
		{"install payload missing", with(func(c *Command) { install(c); c.Install = nil }), "install"},
		{"two payloads", func(c *Command) { c.Install = &InstallCommand{Provider: ProviderCodex} }, "install"},
		{"payload of another kind", func(c *Command) { c.Kind = CommandSteer }, "prompt"},
		{"prompt provider unknown", func(c *Command) { c.Prompt.Provider = Provider(canary) }, "prompt.provider"},
		{"prompt provider empty", func(c *Command) { c.Prompt.Provider = "" }, "prompt.provider"},
		{"prompt provider alias is not canonical", func(c *Command) { c.Prompt.Provider = "claude-code" }, "prompt.provider"},
		{"prompt conversation empty", func(c *Command) { c.Prompt.ConversationID = "" }, "prompt.conversationId"},
		{"prompt conversation not a uuid", func(c *Command) { c.Prompt.ConversationID = canary }, "prompt.conversationId"},
		{"prompt conversation with braces", func(c *Command) { c.Prompt.ConversationID = "{" + testConv + "}" }, "prompt.conversationId"},
		{"prompt conversation without hyphens", func(c *Command) {
			c.Prompt.ConversationID = strings.ReplaceAll(testConv, "-", "")
		}, "prompt.conversationId"},
		{"prompt model too long", func(c *Command) { c.Prompt.Model = canary + strings.Repeat("m", MaxModelLen) }, "prompt.model"},
		{"prompt model with newline", func(c *Command) { c.Prompt.Model = canary + "\n" }, "prompt.model"},
		{"prompt model with slash is fine", func(c *Command) { c.Prompt.Model = "anthropic/claude-opus-5-5" }, ""},
		{"prompt effort too long", func(c *Command) { c.Prompt.ReasoningEffort = canary + strings.Repeat("e", MaxIDLen) }, "prompt.reasoningEffort"},
		{"prompt speed unknown", func(c *Command) { c.Prompt.Speed = Speed(canary) }, "prompt.speed"},
		{"prompt speed ultrafast", func(c *Command) { c.Prompt.Speed = SpeedUltrafast }, ""},
		{"prompt text empty", func(c *Command) { c.Prompt.Prompt = "" }, "prompt.prompt"},
		{"prompt text too large", func(c *Command) { c.Prompt.Prompt = canary + strings.Repeat("p", MaxPromptBytes) }, "prompt.prompt"},
		{"prompt text at the limit", func(c *Command) { c.Prompt.Prompt = strings.Repeat("p", MaxPromptBytes) }, ""},
		{"prompt text with NUL", func(c *Command) { c.Prompt.Prompt = canary + "\x00" }, "prompt.prompt"},
		{"prompt text not UTF-8", func(c *Command) { c.Prompt.Prompt = canary + "\xff" }, "prompt.prompt"},
		{"prompt cwd relative", func(c *Command) { c.Prompt.Cwd = canary }, "prompt.cwd"},
		{"prompt cwd with newline", func(c *Command) { c.Prompt.Cwd = "/" + canary + "\n" }, "prompt.cwd"},
		{"prompt cwd too long", func(c *Command) { c.Prompt.Cwd = "/" + canary + strings.Repeat("d", MaxCwdLen) }, "prompt.cwd"},
		{"steer conversation not a uuid", with(func(c *Command) { steer(c); c.Steer.ConversationID = canary }), "steer.conversationId"},
		{"steer conversation empty", with(func(c *Command) { steer(c); c.Steer.ConversationID = "" }), "steer.conversationId"},
		{"steer message empty", with(func(c *Command) { steer(c); c.Steer.Message = "" }), "steer.message"},
		{"steer message too large", with(func(c *Command) {
			steer(c)
			c.Steer.Message = canary + strings.Repeat("m", MaxSteerBytes)
		}), "steer.message"},
		{"steer message at the limit", with(func(c *Command) { steer(c); c.Steer.Message = strings.Repeat("m", MaxSteerBytes) }), ""},
		{"interrupt conversation not a uuid", with(func(c *Command) { interrupt(c); c.Interrupt.ConversationID = canary }), "interrupt.conversationId"},
		{"install provider unknown", with(func(c *Command) { install(c); c.Install.Provider = Provider(canary) }), "install.provider"},
		{"install provider empty", with(func(c *Command) { install(c); c.Install.Provider = "" }), "install.provider"},
	})
}

func validSteerResult() SteerResult {
	return SteerResult{ID: "s1", Mode: SteerNative, Native: true}
}

func TestSteerResultValidate(t *testing.T) {
	t.Parallel()
	runCases(t, validSteerResult, []vcase[SteerResult]{
		{"valid native", nil, ""},
		{"valid native-continued", func(r *SteerResult) { r.Mode = SteerNativeContinued }, ""},
		{"valid fallback", func(r *SteerResult) { r.Mode, r.Native = SteerFallback, false }, ""},
		{"valid late", func(r *SteerResult) { r.Mode, r.Native = SteerLate, false }, ""},
		{"valid with conversation", func(r *SteerResult) { r.ConversationID = testConv }, ""},
		{"id empty", func(r *SteerResult) { r.ID = "" }, "id"},
		{"id bad", func(r *SteerResult) { r.ID = canary + "?" }, "id"},
		{"conversation not a uuid", func(r *SteerResult) { r.ConversationID = canary }, "conversationId"},
		{"mode unknown", func(r *SteerResult) { r.Mode = SteerMode(canary) }, "mode"},
		{"mode empty", func(r *SteerResult) { r.Mode = "" }, "mode"},
		{"native but mode fallback", func(r *SteerResult) { r.Mode = SteerFallback }, "native"},
		{"not native but mode native", func(r *SteerResult) { r.Native = false }, "native"},
	})
}

func validSteerRefused() SteerRefused {
	return SteerRefused{
		ID: "s1", Reason: RefusalTurnEnded,
		LastTurn: &TurnSummary{PromptID: testPrompt, Status: PromptFailed, Error: "boom"},
	}
}

func TestSteerRefusedValidate(t *testing.T) {
	t.Parallel()
	runCases(t, validSteerRefused, []vcase[SteerRefused]{
		{"valid", nil, ""},
		{"valid without last turn", func(r *SteerRefused) { r.LastTurn = nil }, ""},
		{"valid every reason", func(r *SteerRefused) { r.Reason = RefusalDeliveryFailed }, ""},
		{"id empty", func(r *SteerRefused) { r.ID = "" }, "id"},
		{"reason unknown", func(r *SteerRefused) { r.Reason = SteerRefusal(canary) }, "reason"},
		{"reason empty", func(r *SteerRefused) { r.Reason = "" }, "reason"},
		{"last turn prompt bad", func(r *SteerRefused) { r.LastTurn.PromptID = canary + "!" }, "lastTurn.promptId"},
		{"last turn still running", func(r *SteerRefused) { r.LastTurn.Status = PromptRunning }, "lastTurn.status"},
		{"last turn status unknown", func(r *SteerRefused) { r.LastTurn.Status = PromptStatus(canary) }, "lastTurn.status"},
		{"last turn error too long", func(r *SteerRefused) { r.LastTurn.Error = canary + strings.Repeat("e", MaxErrorBytes) }, "lastTurn.error"},
		{"last turn error not UTF-8", func(r *SteerRefused) { r.LastTurn.Error = canary + "\xff" }, "lastTurn.error"},
		{"last turn error with NUL", func(r *SteerRefused) { r.LastTurn.Error = canary + "\x00" }, "lastTurn.error"},
	})
}

func TestSmallAnswersValidate(t *testing.T) {
	t.Parallel()
	t.Run("CommandAccepted", func(t *testing.T) {
		runCases(t, func() CommandAccepted { return CommandAccepted{ID: testPrompt} }, []vcase[CommandAccepted]{
			{"valid", nil, ""},
			{"id empty", func(a *CommandAccepted) { a.ID = "" }, "id"},
			{"id bad", func(a *CommandAccepted) { a.ID = canary + "!" }, "id"},
		})
	})
	t.Run("InterruptResult", func(t *testing.T) {
		runCases(t, func() InterruptResult { return InterruptResult{Conversations: []string{testConv}} }, []vcase[InterruptResult]{
			{"valid", nil, ""},
			{"valid none", func(r *InterruptResult) { r.Conversations = nil }, ""},
			{"conversation not a uuid", func(r *InterruptResult) { r.Conversations = []string{testConv, canary} }, "conversations[1]"},
			{"too many", func(r *InterruptResult) {
				r.Conversations = make([]string, MaxConversationsInHello+1)
			}, "conversations"},
		})
	})
	t.Run("Health", func(t *testing.T) {
		runCases(t, func() Health { return Health{Version: "0.6.0", BootID: "boot-1"} }, []vcase[Health]{
			{"valid", nil, ""},
			{"version empty", func(h *Health) { h.Version = "" }, "version"},
			{"version with control character", func(h *Health) { h.Version = canary + "\x1b" }, "version"},
			{"boot id empty", func(h *Health) { h.BootID = "" }, "bootId"},
			{"boot id bad", func(h *Health) { h.BootID = canary + " " }, "bootId"},
		})
	})
	t.Run("HelloResponse", func(t *testing.T) {
		runCases(t, func() HelloResponse {
			return HelloResponse{OK: true, Type: TypeAgentHello, SandboxID: "bx_2k7m9p4q", AckedSeq: 0, MaxParallel: 24}
		}, []vcase[HelloResponse]{
			{"valid", nil, ""},
			{"not ok", func(r *HelloResponse) { r.OK = false }, "ok"},
			{"type empty", func(r *HelloResponse) { r.Type = "" }, "type"},
			{"type of the events answer", func(r *HelloResponse) { r.Type = TypeAgentEvents }, "type"},
			{"type unknown", func(r *HelloResponse) { r.Type = canary }, "type"},
			{"valid acked seq", func(r *HelloResponse) { r.AckedSeq = 1 << 40 }, ""},
			{"sandbox id empty", func(r *HelloResponse) { r.SandboxID = "" }, "sandboxId"},
			{"sandbox id bad", func(r *HelloResponse) { r.SandboxID = canary + "/" }, "sandboxId"},
			{"max parallel zero", func(r *HelloResponse) { r.MaxParallel = 0 }, "maxParallel"},
			{"max parallel negative", func(r *HelloResponse) { r.MaxParallel = -3 }, "maxParallel"},
		})
	})
}

func TestEventsResponseValidate(t *testing.T) {
	t.Parallel()
	runCases(t, func() EventsResponse { return EventsResponse{OK: true, Type: TypeAgentEvents, AckedSeq: 57} }, []vcase[EventsResponse]{
		{"valid", nil, ""},
		{"valid zero acked seq", func(r *EventsResponse) { r.AckedSeq = 0 }, ""},
		{"not ok", func(r *EventsResponse) { r.OK = false }, "ok"},
		{"type empty", func(r *EventsResponse) { r.Type = "" }, "type"},
		{"type of the hello answer", func(r *EventsResponse) { r.Type = TypeAgentHello }, "type"},
		{"type unknown", func(r *EventsResponse) { r.Type = canary }, "type"},
	})
}

func validSummary(t *testing.T) func() ConversationSummary {
	created := mustTime(t)
	return func() ConversationSummary {
		return ConversationSummary{
			ID: testConv, CreatedAt: created, LastPromptAt: created.Add(time.Hour), Prompts: 2,
			LastHarness: ProviderCodex, LastModel: "gpt-5", LastPromptPreview: "Fix the test.",
		}
	}
}

func TestConversationSummaryValidate(t *testing.T) {
	t.Parallel()
	runCases(t, validSummary(t), []vcase[ConversationSummary]{
		{"valid", nil, ""},
		{"valid never prompted", func(c *ConversationSummary) {
			c.LastPromptAt, c.Prompts, c.LastHarness, c.LastModel, c.LastPromptPreview = time.Time{}, 0, "", "", ""
		}, ""},
		{"valid preview of 80 characters", func(c *ConversationSummary) { c.LastPromptPreview = strings.Repeat("é", PreviewChars) }, ""},
		{"id not a uuid", func(c *ConversationSummary) { c.ID = canary }, "id"},
		{"created at missing", func(c *ConversationSummary) { c.CreatedAt = time.Time{} }, "createdAt"},
		{"prompts negative", func(c *ConversationSummary) { c.Prompts = -1 }, "prompts"},
		{"harness unknown", func(c *ConversationSummary) { c.LastHarness = Provider(canary) }, "lastHarness"},
		{"model too long", func(c *ConversationSummary) { c.LastModel = canary + strings.Repeat("m", MaxModelLen) }, "lastModel"},
		{"preview too long", func(c *ConversationSummary) { c.LastPromptPreview = canary + strings.Repeat("x", PreviewChars) }, "lastPromptPreview"},
		{"preview of 81 characters", func(c *ConversationSummary) { c.LastPromptPreview = strings.Repeat("é", PreviewChars+1) }, "lastPromptPreview"},
		{"preview not UTF-8", func(c *ConversationSummary) { c.LastPromptPreview = canary + "\xff" }, "lastPromptPreview"},
		{"preview with NUL", func(c *ConversationSummary) { c.LastPromptPreview = canary + "\x00" }, "lastPromptPreview"},
	})
}

func validHello(t *testing.T) func() HelloRequest {
	sum := validSummary(t)
	return func() HelloRequest {
		return HelloRequest{
			BootID: "boot-1", Version: "0.6.0", Port: RunnerPort, Token: testToken,
			Harnesses: []HarnessState{
				{Provider: ProviderClaude, Installed: true, Version: "2.1.0"},
				{Provider: ProviderCodex, LocalLogin: true},
			},
			Conversations: []ConversationSummary{sum()},
			Outbox:        OutboxRange{FirstSeq: 41, LastSeq: 57},
		}
	}
}

// manySummaries returns n valid summaries with distinct ids and the given
// model and preview.
func manySummaries(base func() ConversationSummary, n int, model, preview string) []ConversationSummary {
	out := make([]ConversationSummary, n)
	for i := range n {
		c := base()
		c.ID = fmt.Sprintf("0192f5a0-7c1e-7a3b-9d4e-%012d", i)
		c.LastModel, c.LastPromptPreview = model, preview
		out[i] = c
	}
	return out
}

func TestHelloRequestValidate(t *testing.T) {
	t.Parallel()
	sum := validSummary(t)
	runCases(t, validHello(t), []vcase[HelloRequest]{
		{"valid", nil, ""},
		{"valid empty lists and outbox", func(h *HelloRequest) { h.Harnesses, h.Conversations, h.Outbox = nil, nil, OutboxRange{} }, ""},
		{"valid single-item outbox", func(h *HelloRequest) { h.Outbox = OutboxRange{FirstSeq: 7, LastSeq: 7} }, ""},
		{"valid port 1", func(h *HelloRequest) { h.Port = 1 }, ""},
		{"valid port 65535", func(h *HelloRequest) { h.Port = 65535 }, ""},
		{"valid token of 32", func(h *HelloRequest) { h.Token = strings.Repeat("t", MinTokenLen) }, ""},
		{"valid token of 128", func(h *HelloRequest) { h.Token = strings.Repeat("t", MaxTokenLen) }, ""},
		{"valid every harness", func(h *HelloRequest) {
			h.Harnesses = nil
			for _, p := range Providers() {
				h.Harnesses = append(h.Harnesses, HarnessState{Provider: p})
			}
		}, ""},
		{"boot id empty", func(h *HelloRequest) { h.BootID = "" }, "bootId"},
		{"boot id bad", func(h *HelloRequest) { h.BootID = canary + "!" }, "bootId"},
		{"version empty", func(h *HelloRequest) { h.Version = "" }, "version"},
		{"version too long", func(h *HelloRequest) { h.Version = canary + strings.Repeat("v", MaxIDLen) }, "version"},
		{"port zero", func(h *HelloRequest) { h.Port = 0 }, "port"},
		{"port negative", func(h *HelloRequest) { h.Port = -1 }, "port"},
		{"port too high", func(h *HelloRequest) { h.Port = 65536 }, "port"},
		{"token empty", func(h *HelloRequest) { h.Token = "" }, "token"},
		{"token too short", func(h *HelloRequest) { h.Token = canary }, "token"},
		{"token 31", func(h *HelloRequest) { h.Token = strings.Repeat("t", MinTokenLen-1) }, "token"},
		{"token too long", func(h *HelloRequest) { h.Token = canary + strings.Repeat("t", MaxTokenLen) }, "token"},
		{"token with space", func(h *HelloRequest) { h.Token = canary + " " + strings.Repeat("t", MinTokenLen) }, "token"},
		{"token with newline", func(h *HelloRequest) { h.Token = canary + "\n" + strings.Repeat("t", MinTokenLen) }, "token"},
		{"token not ASCII", func(h *HelloRequest) { h.Token = canary + "é" + strings.Repeat("t", MinTokenLen) }, "token"},
		{"harness unknown", func(h *HelloRequest) { h.Harnesses[0].Provider = Provider(canary) }, "harnesses[0].provider"},
		{"harness listed twice", func(h *HelloRequest) { h.Harnesses[1].Provider = ProviderClaude }, "harnesses[1].provider"},
		{"harness version too long", func(h *HelloRequest) { h.Harnesses[1].Version = canary + strings.Repeat("v", MaxIDLen) }, "harnesses[1].version"},
		{"more harnesses than exist", func(h *HelloRequest) {
			h.Harnesses = make([]HarnessState, len(Providers())+1)
		}, "harnesses"},
		{"conversation invalid", func(h *HelloRequest) { h.Conversations[0].ID = canary }, "conversations[0].id"},
		{"conversation without created at", func(h *HelloRequest) { h.Conversations[0].CreatedAt = time.Time{} }, "conversations[0].createdAt"},
		{"conversation listed twice", func(h *HelloRequest) { h.Conversations = append(h.Conversations, sum()) }, "conversations[1].id"},
		{"two conversations", func(h *HelloRequest) {
			c := sum()
			c.ID = testConv2
			h.Conversations = append(h.Conversations, c)
		}, ""},
		{"too many conversations", func(h *HelloRequest) {
			h.Conversations = make([]ConversationSummary, MaxConversationsInHello+1)
		}, "conversations"},
		// Every summary passes alone: a model of quotes (escaped in JSON) and a
		// preview of 80 four-byte characters. A thousand of them are over the
		// batch size.
		{"valid thousand ordinary conversations", func(h *HelloRequest) {
			h.Conversations = manySummaries(sum, MaxConversationsInHello, "gpt-5", "Fix the test.")
		}, ""},
		{"encoded size too large", func(h *HelloRequest) {
			h.Conversations = manySummaries(sum, MaxConversationsInHello, strings.Repeat(`"`, MaxModelLen), strings.Repeat("𝄞", PreviewChars))
		}, "hello"},
		{"outbox last zero with first", func(h *HelloRequest) { h.Outbox = OutboxRange{FirstSeq: 5} }, "outbox.firstSeq"},
		{"outbox first zero with last", func(h *HelloRequest) { h.Outbox = OutboxRange{LastSeq: 5} }, "outbox.firstSeq"},
		{"outbox first above last", func(h *HelloRequest) { h.Outbox = OutboxRange{FirstSeq: 6, LastSeq: 5} }, "outbox.firstSeq"},
	})
}

func deltaItem(seq uint64) Item {
	return Item{Seq: seq, Kind: ItemDelta, Delta: &Delta{
		EventID: "msg_01", MessageID: "msg_01", ConversationID: testConv, PromptID: testPrompt,
		Offset: 12, Text: "Looking at the test.",
	}}
}

func TestItemValidate(t *testing.T) {
	t.Parallel()
	to := func(kind ItemKind, f func(*Item)) func(*Item) {
		return func(it *Item) {
			*it = Item{Seq: 1, Kind: kind}
			f(it)
		}
	}
	event := func(it *Item) { e := validEvent(); it.Event = &e }
	run := func(it *Item) {
		it.Run = &RunUpdate{PromptID: testPrompt, Status: PromptRunning, Model: "m", Speed: SpeedStandard}
	}
	steer := func(it *Item) {
		r := validSteerResult()
		r.ConversationID = testConv
		it.SteerResult = &r
	}
	conv := func(it *Item) { c := validSummary(t)(); it.Conversation = &c }
	runCases(t, func() Item { return deltaItem(1) }, []vcase[Item]{
		{"valid delta", nil, ""},
		{"valid event", to(ItemEvent, event), ""},
		{"valid run", to(ItemRun, run), ""},
		{"valid steer result", to(ItemSteerResult, steer), ""},
		{"valid conversation", to(ItemConversation, conv), ""},
		{"seq zero", func(it *Item) { it.Seq = 0 }, "seq"},
		{"kind unknown", func(it *Item) { it.Kind = ItemKind(canary) }, "kind"},
		{"kind empty", func(it *Item) { it.Kind = "" }, "kind"},
		{"payload missing", func(it *Item) { it.Delta = nil }, "delta"},
		{"event payload missing", to(ItemEvent, func(*Item) {}), "event"},
		{"run payload missing", to(ItemRun, func(*Item) {}), "run"},
		{"steer result payload missing", to(ItemSteerResult, func(*Item) {}), "steerResult"},
		{"conversation payload missing", to(ItemConversation, func(*Item) {}), "conversation"},
		{"two payloads", func(it *Item) { run(it) }, "run"},
		{"payload of another kind", func(it *Item) { it.Kind = ItemRun }, "delta"},
		{"event invalid", to(ItemEvent, func(it *Item) { event(it); it.Event.ID = canary + "!" }), "event.id"},
		{"event data not an object", to(ItemEvent, func(it *Item) { event(it); it.Event.Data = jsontext.Value(`[1]`) }), "event.data"},
		{"delta event id bad", func(it *Item) { it.Delta.EventID = canary + "!" }, "delta.eventId"},
		{"delta message id empty", func(it *Item) { it.Delta.MessageID = "" }, "delta.messageId"},
		{"delta conversation not a uuid", func(it *Item) { it.Delta.ConversationID = canary }, "delta.conversationId"},
		{"delta prompt id bad", func(it *Item) { it.Delta.PromptID = canary + "!" }, "delta.promptId"},
		{"delta offset zero", func(it *Item) { it.Delta.Offset = 0 }, ""},
		{"delta offset negative", func(it *Item) { it.Delta.Offset = -1 }, "delta.offset"},
		{"delta text empty", func(it *Item) { it.Delta.Text = "" }, "delta.text"},
		{"delta text with NUL", func(it *Item) { it.Delta.Text = canary + "\x00" }, "delta.text"},
		{"delta text too large", func(it *Item) { it.Delta.Text = canary + strings.Repeat("t", MaxEventBytes) }, "delta.text"},
		{"run status running", to(ItemRun, func(it *Item) { run(it) }), ""},
		{"run status finished", to(ItemRun, func(it *Item) { run(it); it.Run.Status = PromptFinished }), ""},
		{"run status failed with error", to(ItemRun, func(it *Item) { run(it); it.Run.Status = PromptFailed; it.Run.Error = "boom" }), ""},
		{"run status interrupted", to(ItemRun, func(it *Item) { run(it); it.Run.Status = PromptInterrupted }), ""},
		{"run status queued", to(ItemRun, func(it *Item) { run(it); it.Run.Status = PromptQueued }), "run.status"},
		{"run status sending", to(ItemRun, func(it *Item) { run(it); it.Run.Status = PromptSending }), "run.status"},
		{"run status unknown", to(ItemRun, func(it *Item) { run(it); it.Run.Status = PromptStatus(canary) }), "run.status"},
		{"run prompt id empty", to(ItemRun, func(it *Item) { run(it); it.Run.PromptID = "" }), "run.promptId"},
		{"run error too long", to(ItemRun, func(it *Item) { run(it); it.Run.Error = canary + strings.Repeat("e", MaxErrorBytes) }), "run.error"},
		{"run error with NUL", to(ItemRun, func(it *Item) { run(it); it.Run.Error = canary + "\x00" }), "run.error"},
		{"run error not UTF-8", to(ItemRun, func(it *Item) { run(it); it.Run.Error = canary + "\xff" }), "run.error"},
		{"run model with control character", to(ItemRun, func(it *Item) { run(it); it.Run.Model = canary + "\n" }), "run.model"},
		{"run speed unknown", to(ItemRun, func(it *Item) { run(it); it.Run.Speed = Speed(canary) }), "run.speed"},
		{"steer result without conversation", to(ItemSteerResult, func(it *Item) { steer(it); it.SteerResult.ConversationID = "" }), "steerResult.conversationId"},
		{"steer result conversation not a uuid", to(ItemSteerResult, func(it *Item) { steer(it); it.SteerResult.ConversationID = canary }), "steerResult.conversationId"},
		{"steer result native mismatch", to(ItemSteerResult, func(it *Item) { steer(it); it.SteerResult.Native = false }), "steerResult.native"},
		{"conversation invalid", to(ItemConversation, func(it *Item) { conv(it); it.Conversation.ID = canary }), "conversation.id"},
	})
}

func validBatch() EventsRequest {
	return EventsRequest{BootID: "boot-1", Items: []Item{deltaItem(10), deltaItem(11), deltaItem(13)}}
}

func TestEventsRequestValidate(t *testing.T) {
	t.Parallel()
	many := func(n int) []Item {
		items := make([]Item, n)
		for i := range n {
			items[i] = deltaItem(uint64(i + 1))
		}
		return items
	}
	// Two events of about 600 KiB each are valid alone and too much together.
	bigEvent := func(seq uint64, id string) Item {
		return Item{Seq: seq, Kind: ItemEvent, Event: &SandboxEvent{
			ID: id, Type: EventResponse,
			Data: jsontext.Value(`{"t":"` + strings.Repeat("a", 600<<10) + `"}`),
		}}
	}
	runCases(t, validBatch, []vcase[EventsRequest]{
		{"valid", nil, ""},
		{"valid empty batch", func(r *EventsRequest) { r.Items = nil }, ""},
		{"valid single item", func(r *EventsRequest) { r.Items = r.Items[:1] }, ""},
		{"valid gaps in seq", func(r *EventsRequest) { r.Items[2].Seq = 1 << 40 }, ""},
		{"valid full batch", func(r *EventsRequest) { r.Items = many(MaxItemsPerBatch) }, ""},
		{"valid one big event", func(r *EventsRequest) { r.Items = []Item{bigEvent(1, "e1")} }, ""},
		{"boot id empty", func(r *EventsRequest) { r.BootID = "" }, "bootId"},
		{"boot id bad", func(r *EventsRequest) { r.BootID = canary + "!" }, "bootId"},
		{"too many items", func(r *EventsRequest) { r.Items = many(MaxItemsPerBatch + 1) }, "items"},
		{"first seq zero", func(r *EventsRequest) { r.Items[0].Seq = 0 }, "items[0].seq"},
		{"seq repeated", func(r *EventsRequest) { r.Items[1].Seq = r.Items[0].Seq }, "items[1].seq"},
		{"seq falling", func(r *EventsRequest) { r.Items[2].Seq = 5 }, "items[2].seq"},
		{"item invalid", func(r *EventsRequest) { r.Items[1].Delta.Offset = -1 }, "items[1].delta.offset"},
		{"item kind unknown", func(r *EventsRequest) { r.Items[2].Kind = ItemKind(canary) }, "items[2].kind"},
		{"batch too large", func(r *EventsRequest) { r.Items = []Item{bigEvent(1, "e1"), bigEvent(2, "e2")} }, "items"},
	})
}

// TestNilReceivers checks that Validate never panics on a nil value.
func TestNilReceivers(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		err  error
	}{
		{"SandboxEvent", (*SandboxEvent)(nil).Validate()},
		{"Command", (*Command)(nil).Validate()},
		{"PromptCommand", (*PromptCommand)(nil).Validate()},
		{"SteerCommand", (*SteerCommand)(nil).Validate()},
		{"InterruptCommand", (*InterruptCommand)(nil).Validate()},
		{"InstallCommand", (*InstallCommand)(nil).Validate()},
		{"CommandAccepted", (*CommandAccepted)(nil).Validate()},
		{"SteerResult", (*SteerResult)(nil).Validate()},
		{"SteerRefused", (*SteerRefused)(nil).Validate()},
		{"TurnSummary", (*TurnSummary)(nil).Validate()},
		{"InterruptResult", (*InterruptResult)(nil).Validate()},
		{"Health", (*Health)(nil).Validate()},
		{"HarnessState", (*HarnessState)(nil).Validate()},
		{"OutboxRange", (*OutboxRange)(nil).Validate()},
		{"ConversationSummary", (*ConversationSummary)(nil).Validate()},
		{"HelloRequest", (*HelloRequest)(nil).Validate()},
		{"HelloResponse", (*HelloResponse)(nil).Validate()},
		{"EventsResponse", (*EventsResponse)(nil).Validate()},
		{"EventsRequest", (*EventsRequest)(nil).Validate()},
		{"Item", (*Item)(nil).Validate()},
		{"Delta", (*Delta)(nil).Validate()},
		{"RunUpdate", (*RunUpdate)(nil).Validate()},
	}
	for _, tt := range tests {
		if _, ok := errors.AsType[*FieldError](tt.err); !ok {
			t.Errorf("%s: nil Validate returned %v, want a *FieldError", tt.name, tt.err)
		}
	}
}

// TestErrorsNeverQuoteValues puts the canary into every free-form string a
// request can carry, at once, and checks that no error repeats it. The token
// is the case that matters most: a rejected token must not reach a log.
func TestErrorsNeverQuoteValues(t *testing.T) {
	t.Parallel()
	hello := validHello(t)()
	hello.Token = canary
	cmd := validCommandPrompt()
	cmd.Prompt.Prompt = ""
	cmd.Prompt.Model = canary + "\n"
	batch := validBatch()
	batch.Items[0].Delta.Text = canary + "\x00"
	ev := validEvent()
	ev.Data = jsontext.Value(`"` + canary + `"`)
	for name, err := range map[string]error{
		"hello":   hello.Validate(),
		"command": cmd.Validate(),
		"batch":   batch.Validate(),
		"event":   ev.Validate(),
	} {
		if err == nil {
			t.Errorf("%s: want an error", name)
			continue
		}
		if strings.Contains(err.Error(), canary) {
			t.Errorf("%s: error repeats the value: %v", name, err)
		}
	}
}

func TestFieldErrorMessage(t *testing.T) {
	t.Parallel()
	err := error(&FieldError{Field: "items[2].delta.offset", Reason: "must not be negative"})
	if got, want := err.Error(), "agentwire: items[2].delta.offset: must not be negative"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	// The nested name is the path from the top value.
	r := validBatch()
	r.Items[2].Delta.Offset = -5
	fe, ok := errors.AsType[*FieldError](r.Validate())
	if !ok || fe.Field != "items[2].delta.offset" {
		t.Errorf("nested error = %+v, want field items[2].delta.offset", fe)
	}
}
