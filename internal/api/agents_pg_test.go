package api

// Tests of the agent routes (agents.go, agents_guest.go) and the agent events
// of GET /events, through the real handlers on a real store, every answer
// validated against its API document. They need a Postgres database
// (dbtest.Open skips without BBRAFT_TEST_DATABASE_URL). Every helper carries
// the agentAPI prefix.

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agents"
	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

const agentAPINode = "node-agent-api"

// agentAPIHarness serves the agent routes and the events route on a mux, for
// one account with one ready sandbox.
type agentAPIHarness struct {
	store   *db.Store
	owner   uuid.UUID
	sandbox string
	mux     *http.ServeMux
	v1      *compat.Validator
	ext     *compat.Validator
}

func agentAPISetup(t *testing.T, o AgentOptions) *agentAPIHarness {
	t.Helper()
	store := dbtest.Open(t)
	corePGNode(t, store, agentAPINode)
	owner := corePGAccount(t, store)
	h := &agentAPIHarness{
		store: store, owner: owner, mux: http.NewServeMux(),
		v1:  compat.Load(t),
		ext: compat.LoadFile(t, filepath.Join(compat.Root(t), "api", "bbraft-ext.yaml")),
	}
	h.sandbox = h.newSandbox(t, owner, db.StateReady)
	o.Store = store
	routes, err := NewAgentHandlers(o)
	if err != nil {
		t.Fatalf("NewAgentHandlers: %v", err)
	}
	RegisterAgents(h.mux, routes)
	service, err := agents.New(agents.Options{Store: store})
	if err != nil {
		t.Fatalf("agents.New: %v", err)
	}
	guest, err := NewAgentGuestHandlers(AgentGuestOptions{Service: service, Store: store})
	if err != nil {
		t.Fatalf("NewAgentGuestHandlers: %v", err)
	}
	RegisterAgentGuest(h.mux, guest)
	events, err := NewEventsHandler(EventsOptions{Store: store})
	if err != nil {
		t.Fatalf("NewEventsHandler: %v", err)
	}
	RegisterEvents(h.mux, events)
	return h
}

// newSandbox inserts a sandbox of owner in state on the test node.
func (h *agentAPIHarness) newSandbox(t *testing.T, owner uuid.UUID, state db.SandboxState) string {
	t.Helper()
	id := ids.Sandbox()
	lifecyclePGInsert(t, h.store, owner, id, state, new(agentAPINode), db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 10}, nil)
	return id
}

// setState moves a sandbox to state outside any transition.
func (h *agentAPIHarness) setState(t *testing.T, id string, state db.SandboxState) {
	t.Helper()
	if _, err := h.store.Pool().Exec(t.Context(), `UPDATE sandboxes SET state = $2 WHERE id = $1`, id, state); err != nil {
		t.Fatalf("set state: %v", err)
	}
}

// call serves one request as identity and validates the answer against
// operation's document (v1 unless the path is an extension).
func (h *agentAPIHarness) call(t *testing.T, operation, method, target, body string, identity *auth.Identity) *httptest.ResponseRecorder {
	t.Helper()
	var req *http.Request
	if body == "" {
		req = httptest.NewRequest(method, target, nil)
	} else {
		req = httptest.NewRequest(method, target, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
	}
	if identity != nil {
		req = req.WithContext(auth.WithIdentity(req.Context(), *identity))
	}
	rec := httptest.NewRecorder()
	h.mux.ServeHTTP(rec, req)
	if operation != "" && rec.Code != http.StatusNotModified {
		v := h.v1
		if strings.HasPrefix(target, "/api/bbraft/") {
			v = h.ext
		}
		if err := v.Response(operation, rec.Code, rec.Header(), rec.Body.Bytes()); err != nil {
			t.Errorf("%s %d does not validate: %v", operation, rec.Code, err)
		}
	}
	return rec
}

// user calls as the account's API key.
func (h *agentAPIHarness) user(t *testing.T, operation, method, target, body string) *httptest.ResponseRecorder {
	t.Helper()
	return h.call(t, operation, method, target, body, &auth.Identity{Owner: h.owner.String(), KeyID: "key-1"})
}

// guest calls as the sandbox's own guest call.
func (h *agentAPIHarness) guest(t *testing.T, operation, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("encode guest body: %v", err)
	}
	return h.call(t, operation, http.MethodPost, path, string(raw), &auth.Identity{Owner: h.owner.String(), KeyID: GuestCallKeyID})
}

func (h *agentAPIHarness) path(pattern string) string {
	return strings.ReplaceAll(pattern, "{sandboxId}", h.sandbox)
}

// agentAPIToken is the runner token of a boot.
func agentAPIToken(boot string) string {
	return "tok-" + boot + "-0123456789abcdefghijklmnopqrstuvwxyz"
}

// agentAPIHello is a valid hello of boot.
func agentAPIHello(boot string) agentwire.HelloRequest {
	return agentwire.HelloRequest{
		BootID: boot, Version: "1.0.0", Port: agentwire.RunnerPort, Token: agentAPIToken(boot),
		Harnesses: agentAPILoggedIn(),
	}
}

// hello says hello through the guest route.
func (h *agentAPIHarness) hello(t *testing.T, boot string) {
	t.Helper()
	rec := h.guest(t, "bbraftAgentHello", h.path(PathSandboxAgentHello), agentAPIHello(boot))
	if rec.Code != http.StatusOK {
		t.Fatalf("hello %s = %d %s", boot, rec.Code, rec.Body.String())
	}
}

// batch sends an events batch through the guest route.
func (h *agentAPIHarness) batch(t *testing.T, boot string, items ...agentwire.Item) *httptest.ResponseRecorder {
	t.Helper()
	return h.guest(t, "bbraftAgentEvents", h.path(PathSandboxAgentEvents), agentwire.EventsRequest{BootID: boot, Items: items})
}

// prompt prompts through the API and returns the answer.
func (h *agentAPIHarness) prompt(t *testing.T, body string) PromptResponse {
	t.Helper()
	rec := h.user(t, "prompt", http.MethodPost, h.path(PathSandboxPrompt), body)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("prompt = %d %s", rec.Code, rec.Body.String())
	}
	return corePGReadResponse[PromptResponse](t, rec.Body.Bytes())
}

// deliver marks a command delivered to boot, as the dispatcher would.
func (h *agentAPIHarness) deliver(t *testing.T, id, boot string, answer string) {
	t.Helper()
	var a []byte
	if answer != "" {
		a = []byte(answer)
	}
	if _, err := h.store.MarkAgentCommandDelivered(t.Context(), h.owner, h.sandbox, id, boot, a); err != nil {
		t.Fatalf("deliver %s: %v", id, err)
	}
}

func (h *agentAPIHarness) state(t *testing.T) db.SandboxState {
	t.Helper()
	sbx, err := h.store.Sandbox(t.Context(), h.owner, h.sandbox)
	if err != nil {
		t.Fatalf("read sandbox: %v", err)
	}
	return sbx.State
}

// running prompts, delivers and starts a turn; it returns the prompt.
func (h *agentAPIHarness) running(t *testing.T, boot string, seq uint64) PromptResponse {
	t.Helper()
	p := h.prompt(t, `{"prompt":"work","new":true}`)
	h.deliver(t, p.PromptID, boot, "")
	rec := h.batch(t, boot, agentwire.Item{Seq: seq, Kind: agentwire.ItemRun, Run: &agentwire.RunUpdate{PromptID: p.PromptID, Status: agentwire.PromptRunning}})
	if rec.Code != http.StatusOK {
		t.Fatalf("run batch = %d %s", rec.Code, rec.Body.String())
	}
	return p
}

func TestAgentAPIPromptAndReads(t *testing.T) {
	h := agentAPISetup(t, AgentOptions{})

	first := h.prompt(t, `{"prompt":"hello there"}`)
	if first.Status != "queued" || first.Provider != string(agentwire.ProviderClaude) || first.ConversationID == nil || first.PromptRun.Status != "queued" {
		t.Fatalf("first prompt = %+v", first)
	}
	// Without new or conversationId: the current conversation.
	second := h.prompt(t, `{"prompt":"go on","provider":"codex","model":"gpt-6.1-sol","fast":true}`)
	if *second.ConversationID != *first.ConversationID || second.Provider != string(agentwire.ProviderCodex) || !second.Fast {
		t.Fatalf("second prompt = %+v; want the same conversation, codex, fast", second)
	}
	third := h.prompt(t, `{"prompt":"another","new":true}`)
	if *third.ConversationID == *first.ConversationID {
		t.Fatalf("new: true continued a conversation")
	}
	named := h.prompt(t, `{"prompt":"back","conversationId":"`+*first.ConversationID+`"}`)
	if *named.ConversationID != *first.ConversationID {
		t.Fatalf("conversationId not continued")
	}

	rec := h.user(t, "promptRunStatus", http.MethodGet, strings.ReplaceAll(h.path(PathSandboxPromptRun), "{promptId}", first.PromptID), "")
	if run := corePGReadResponse[PromptRunResponse](t, rec.Body.Bytes()); rec.Code != http.StatusOK || run.PromptRun.ID != first.PromptID {
		t.Fatalf("prompt run = %d %s", rec.Code, rec.Body.String())
	}
	rec = h.user(t, "promptRunStatus", http.MethodGet, strings.ReplaceAll(h.path(PathSandboxPromptRun), "{promptId}", "nope"), "")
	coreAssertError(t, rec, http.StatusNotFound, "not_found")

	rec = h.user(t, "conversations", http.MethodGet, h.path(PathSandboxConversations), "")
	convs := corePGReadResponse[ConversationsResponse](t, rec.Body.Bytes())
	if rec.Code != http.StatusOK || len(convs.Conversations) != 2 || !convs.Conversations[0].Current || convs.Conversations[1].Current {
		t.Fatalf("conversations = %d %s", rec.Code, rec.Body.String())
	}
	if convs.Conversations[0].ID != *first.ConversationID || convs.Conversations[0].Prompts != 3 || !convs.Conversations[0].Running {
		t.Fatalf("current conversation = %+v", convs.Conversations[0])
	}

	// Refusals.
	for _, tc := range []struct {
		name, body string
		status     int
		code       string
	}{
		{"new with conversationId", `{"prompt":"x","new":true,"conversationId":"0190c3a4-1b2c-7d3e-8f40-0000000000ee"}`, 400, "invalid_request"},
		{"empty prompt", `{"prompt":""}`, 400, "invalid_request"},
		{"no prompt", `{}`, 400, "invalid_request"},
		{"unknown provider", `{"prompt":"x","provider":"nobody"}`, 400, "invalid_request"},
		{"unknown member", `{"prompt":"x","colour":"red"}`, 400, "invalid_json"},
		{"not json", `{"prompt":`, 400, "invalid_json"},
		{"unknown conversation", `{"prompt":"x","conversationId":"0190c3a4-1b2c-7d3e-8f40-0000000000ee"}`, 404, "not_found"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := h.user(t, "prompt", http.MethodPost, h.path(PathSandboxPrompt), tc.body)
			coreAssertError(t, rec, tc.status, tc.code)
		})
	}

	// Stopping, stopped, foreign.
	h.setState(t, h.sandbox, db.StateArchiving)
	coreAssertError(t, h.user(t, "prompt", http.MethodPost, h.path(PathSandboxPrompt), `{"prompt":"x"}`), http.StatusConflict, "sandbox_stopping")
	h.setState(t, h.sandbox, db.StateArchived)
	coreAssertError(t, h.user(t, "prompt", http.MethodPost, h.path(PathSandboxPrompt), `{"prompt":"x"}`), http.StatusBadRequest, "machine_not_running")
	h.setState(t, h.sandbox, db.StateReady)
	other := corePGAccount(t, h.store)
	rec = h.call(t, "prompt", http.MethodPost, h.path(PathSandboxPrompt), `{"prompt":"x"}`, &auth.Identity{Owner: other.String(), KeyID: "key-2"})
	coreAssertError(t, rec, http.StatusNotFound, "not_found")
	rec = h.call(t, "conversations", http.MethodGet, h.path(PathSandboxConversations), "", &auth.Identity{Owner: other.String(), KeyID: "key-2"})
	coreAssertError(t, rec, http.StatusNotFound, "not_found")
}

// TestAgentAPICopiedSandboxConversation: a sandbox made from another one's
// disk accepts a conversation id it has no row for until its first hello.
// TestAgentAPIPromptUsesThePersonsDefaults: in a sandbox of an org a prompt
// without a provider takes the defaults of the person who sends it, not those of
// the wallet the access step makes the request's owner.
func TestAgentAPIPromptUsesThePersonsDefaults(t *testing.T) {
	h := agentAPISetup(t, AgentOptions{})
	person := corePGAccount(t, h.store)
	for _, s := range []db.AgentSettings{
		{Owner: person, DefaultProvider: agentwire.ProviderCodex, DefaultModel: "person-model"},
		{Owner: h.owner, DefaultProvider: agentwire.ProviderClaude, DefaultModel: "wallet-model"},
	} {
		if err := h.store.PutAgentSettings(t.Context(), s); err != nil {
			t.Fatalf("put agent settings: %v", err)
		}
	}
	req := httptest.NewRequest(http.MethodPost, h.path(PathSandboxPrompt), strings.NewReader(`{"prompt":"work"}`))
	req.Header.Set("Content-Type", "application/json")
	req = req.WithContext(auth.WithIdentity(req.Context(), auth.Identity{Owner: person.String(), KeyID: "key-1"}))
	rec := httptest.NewRecorder()
	h.mux.ServeHTTP(rec, withEffectiveOwner(req, person, h.owner, nil))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("prompt = %d %s", rec.Code, rec.Body.String())
	}
	got := corePGReadResponse[PromptResponse](t, rec.Body.Bytes())
	if got.Provider != string(agentwire.ProviderCodex) || got.Model == nil || *got.Model != "person-model" {
		t.Fatalf("prompt runs %s with model %v, want the person's codex and person-model", got.Provider, got.Model)
	}
}

func TestAgentAPICopiedSandboxConversation(t *testing.T) {
	h := agentAPISetup(t, AgentOptions{})
	if _, err := h.store.Pool().Exec(t.Context(), `UPDATE sandboxes SET from_manifest_key = 'manifests/copy-fixture' WHERE id = $1`, h.sandbox); err != nil {
		t.Fatalf("mark the sandbox as a copy: %v", err)
	}
	const onDisk = "0190c3a4-1b2c-7d3e-8f40-0000000000d1"
	p := h.prompt(t, `{"prompt":"continue","conversationId":"`+onDisk+`"}`)
	if *p.ConversationID != onDisk {
		t.Fatalf("conversation = %v", *p.ConversationID)
	}
	h.hello(t, "boot-1")
	rec := h.user(t, "prompt", http.MethodPost, h.path(PathSandboxPrompt), `{"prompt":"x","conversationId":"0190c3a4-1b2c-7d3e-8f40-0000000000d2"}`)
	coreAssertError(t, rec, http.StatusNotFound, "not_found")
}

func TestAgentAPIGuestRoutesRefuseOtherCallers(t *testing.T) {
	h := agentAPISetup(t, AgentOptions{})
	other := h.newSandbox(t, h.owner, db.StateReady)
	hello := agentAPIHello("boot-1")
	raw, _ := json.Marshal(hello)
	foreign := corePGAccount(t, h.store)
	for _, tc := range []struct {
		name     string
		path     string
		identity *auth.Identity
	}{
		{"an API key", h.path(PathSandboxAgentHello), &auth.Identity{Owner: h.owner.String(), KeyID: "key-1"}},
		{"no identity", h.path(PathSandboxAgentHello), nil},
		{"another account's guest call", h.path(PathSandboxAgentHello), &auth.Identity{Owner: foreign.String(), KeyID: GuestCallKeyID}},
		{"events by an API key", h.path(PathSandboxAgentEvents), &auth.Identity{Owner: h.owner.String(), KeyID: "key-1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			op := "bbraftAgentHello"
			if strings.HasSuffix(tc.path, "/events") {
				op = "bbraftAgentEvents"
			}
			rec := h.call(t, op, http.MethodPost, tc.path, string(raw), tc.identity)
			coreAssertError(t, rec, http.StatusNotFound, "not_found")
		})
	}
	// The pump rewrites the path to the stamped sandbox, so a guest call
	// reaches only its own: a hello for the other sandbox lands there, never
	// here.
	rec := h.call(t, "bbraftAgentHello", http.MethodPost, strings.ReplaceAll(PathSandboxAgentHello, "{sandboxId}", other), string(raw),
		&auth.Identity{Owner: h.owner.String(), KeyID: GuestCallKeyID})
	if rec.Code != http.StatusOK {
		t.Fatalf("hello of the other sandbox = %d", rec.Code)
	}
	if _, said, err := h.store.AgentRunnerOf(t.Context(), h.owner, h.sandbox); err != nil || said {
		t.Fatalf("this sandbox got a runner row from another's hello: %t, %v", said, err)
	}

	// Bad bodies, and a batch of a stale boot.
	h.hello(t, "boot-1")
	rec = h.call(t, "bbraftAgentHello", http.MethodPost, h.path(PathSandboxAgentHello), `{"bootId":`, &auth.Identity{Owner: h.owner.String(), KeyID: GuestCallKeyID})
	coreAssertError(t, rec, http.StatusBadRequest, "invalid_json")
	bad := agentAPIHello("boot-1")
	bad.Token = "short"
	rec = h.guest(t, "bbraftAgentHello", h.path(PathSandboxAgentHello), bad)
	coreAssertError(t, rec, http.StatusBadRequest, "invalid_request")
	if strings.Contains(rec.Body.String(), "short") {
		t.Fatalf("the answer echoes the token")
	}
	rec = h.batch(t, "boot-0", agentwire.Item{Seq: 1, Kind: agentwire.ItemRun, Run: &agentwire.RunUpdate{PromptID: "p-1", Status: agentwire.PromptRunning}})
	coreAssertError(t, rec, http.StatusConflict, "conflict")
}

// TestAgentAPIStatesAndNewBoot: a running run makes the sandbox running, its
// end idle; a new boot interrupts what the old one held and keeps what it
// never got.
func TestAgentAPIStatesAndNewBoot(t *testing.T) {
	h := agentAPISetup(t, AgentOptions{})
	h.hello(t, "boot-1")
	held := h.running(t, "boot-1", 1)
	if s := h.state(t); s != db.StateRunning {
		t.Fatalf("state with a running run = %s", s)
	}
	h.batch(t, "boot-1", agentwire.Item{Seq: 2, Kind: agentwire.ItemRun, Run: &agentwire.RunUpdate{PromptID: held.PromptID, Status: agentwire.PromptFinished}})
	if s := h.state(t); s != db.StateIdle {
		t.Fatalf("state after the run = %s", s)
	}

	running := h.running(t, "boot-1", 3)
	never := h.prompt(t, `{"prompt":"later","new":true}`)
	h.hello(t, "boot-2")
	run, err := h.store.AgentPromptRunOf(t.Context(), h.owner, h.sandbox, running.PromptID)
	if err != nil || run.Status != agentwire.PromptInterrupted {
		t.Fatalf("run held by the old boot = %+v, %v; want interrupted", run, err)
	}
	run, err = h.store.AgentPromptRunOf(t.Context(), h.owner, h.sandbox, never.PromptID)
	if err != nil || run.Status != agentwire.PromptQueued {
		t.Fatalf("never-delivered run = %+v, %v; want queued", run, err)
	}
	if s := h.state(t); s != db.StateReady {
		t.Fatalf("state after a new boot = %s", s)
	}
	var moves int
	if err := h.store.Pool().QueryRow(t.Context(), `SELECT count(*) FROM sandbox_events
		WHERE sandbox_id = $1 AND type IN ('state.running', 'state.idle', 'state.ready')`, h.sandbox).Scan(&moves); err != nil {
		t.Fatalf("count state events: %v", err)
	}
	// running, idle, running, ready
	if moves != 4 {
		t.Fatalf("%d agent state events, want 4", moves)
	}
}

func TestAgentAPISteer(t *testing.T) {
	h := agentAPISetup(t, AgentOptions{SteerWait: 400 * time.Millisecond, SteerSendWait: 3 * time.Second, SteerPoll: 20 * time.Millisecond})
	steerPath := h.path(PathSandboxSteer)

	// no_turn: nothing was ever prompted.
	rec := h.user(t, "steer", http.MethodPost, steerPath, `{"message":"left"}`)
	if body := coreAssertError(t, rec, http.StatusConflict, "no_running_turn"); body.Error.Details["reason"] != "no_turn" {
		t.Fatalf("details = %v", body.Error.Details)
	}
	h.hello(t, "boot-1")
	// turn_not_started: queued, not running.
	queued := h.prompt(t, `{"prompt":"x"}`)
	rec = h.user(t, "steer", http.MethodPost, steerPath, `{"message":"left"}`)
	if body := coreAssertError(t, rec, http.StatusConflict, "no_running_turn"); body.Error.Details["reason"] != "turn_not_started" {
		t.Fatalf("details = %v", body.Error.Details)
	}
	// turn_ended with lastTurn.
	h.deliver(t, queued.PromptID, "boot-1", "")
	h.batch(t, "boot-1",
		agentwire.Item{Seq: 1, Kind: agentwire.ItemRun, Run: &agentwire.RunUpdate{PromptID: queued.PromptID, Status: agentwire.PromptRunning}},
		agentwire.Item{Seq: 2, Kind: agentwire.ItemRun, Run: &agentwire.RunUpdate{PromptID: queued.PromptID, Status: agentwire.PromptFailed, Error: "it broke"}})
	rec = h.user(t, "steer", http.MethodPost, steerPath, `{"message":"left"}`)
	body := coreAssertError(t, rec, http.StatusConflict, "no_running_turn")
	last, _ := body.Error.Details["lastTurn"].(map[string]any)
	if body.Error.Details["reason"] != "turn_ended" || last["promptId"] != queued.PromptID || last["status"] != "failed" || last["error"] != "it broke" {
		t.Fatalf("details = %v", body.Error.Details)
	}
	// Bad requests.
	coreAssertError(t, h.user(t, "steer", http.MethodPost, steerPath, `{}`), http.StatusBadRequest, "invalid_request")
	coreAssertError(t, h.user(t, "steer", http.MethodPost, steerPath+"?conversation=a", `{"message":"m","conversation":"b"}`), http.StatusBadRequest, "invalid_request")
	coreAssertError(t, h.user(t, "steer", http.MethodPost, steerPath+"?conversation=0190c3a4-1b2c-7d3e-8f40-0000000000ee", `{"message":"m"}`), http.StatusNotFound, "not_found")

	// A running turn.
	run := h.running(t, "boot-1", 3)
	conv := *run.ConversationID

	// The steer is given up after the wait: delivery_failed, and it can
	// never be claimed afterwards.
	start := time.Now()
	rec = h.user(t, "steer", http.MethodPost, steerPath, `{"message":"left"}`)
	if body := coreAssertError(t, rec, http.StatusConflict, "no_running_turn"); body.Error.Details["reason"] != "delivery_failed" {
		t.Fatalf("details = %v", body.Error.Details)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("a steer nobody delivered took %v", took)
	}
	pending, err := h.store.PendingAgentCommands(t.Context(), h.owner, h.sandbox, 50)
	if err != nil {
		t.Fatalf("pending: %v", err)
	}
	for _, c := range pending {
		if c.Command.Kind == agentwire.CommandSteer {
			t.Fatalf("a given-up steer is still pending")
		}
	}

	// A fake dispatcher: claims each steer, waits, then stores answer.
	dispatch := func(t *testing.T, delay time.Duration, answer func(id string) string) (stop func()) {
		ctx, cancel := context.WithCancel(t.Context())
		var wg sync.WaitGroup
		wg.Go(func() {
			for ctx.Err() == nil {
				cmds, err := h.store.PendingAgentCommands(ctx, h.owner, h.sandbox, 50)
				if err == nil {
					for _, c := range cmds {
						if c.Command.Kind != agentwire.CommandSteer || c.DeliveredBootID != "" {
							continue
						}
						if ok, err := h.store.ClaimAgentSteer(ctx, h.owner, h.sandbox, c.Command.ID, "boot-1"); err != nil || !ok {
							continue
						}
						time.Sleep(delay)
						_, _ = h.store.MarkAgentCommandDelivered(ctx, h.owner, h.sandbox, c.Command.ID, "boot-1", []byte(answer(c.Command.ID)))
					}
				}
				time.Sleep(10 * time.Millisecond)
			}
		})
		return func() { cancel(); wg.Wait() }
	}

	// Delivered at once.
	stop := dispatch(t, 0, func(id string) string { return `{"id":"` + id + `","mode":"native-continued","native":true}` })
	rec = h.user(t, "steer", http.MethodPost, steerPath+"?conversation="+conv, `{"message":"left"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("steer = %d %s", rec.Code, rec.Body.String())
	}
	if got := corePGReadResponse[SteerResponse](t, rec.Body.Bytes()); got.Mode != "native" || !got.Native || got.ConversationID != conv || got.Status != "steered" {
		t.Fatalf("steer answer = %+v", got)
	}
	stop()

	// The race: the dispatcher claims before the wait ends and answers
	// after it. The caller gets the real answer, never delivery_failed.
	stop = dispatch(t, 700*time.Millisecond, func(id string) string { return `{"id":"` + id + `","mode":"fallback","native":false}` })
	rec = h.user(t, "steer", http.MethodPost, steerPath, `{"message":"right"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("steer claimed before the give-up = %d %s; want the real answer", rec.Code, rec.Body.String())
	}
	if got := corePGReadResponse[SteerResponse](t, rec.Body.Bytes()); got.Mode != "fallback" || got.Native {
		t.Fatalf("steer answer = %+v", got)
	}
	stop()

	// The agent server's own refusal.
	stop = dispatch(t, 0, func(id string) string { return `{"id":"` + id + `","reason":"no_turn"}` })
	rec = h.user(t, "steer", http.MethodPost, steerPath, `{"message":"up"}`)
	if body := coreAssertError(t, rec, http.StatusConflict, "no_running_turn"); body.Error.Details["reason"] != "no_turn" {
		t.Fatalf("details = %v", body.Error.Details)
	}
	stop()

	// not_running.
	h.setState(t, h.sandbox, db.StateArchived)
	rec = h.user(t, "steer", http.MethodPost, steerPath, `{"message":"up"}`)
	if body := coreAssertError(t, rec, http.StatusConflict, "no_running_turn"); body.Error.Details["reason"] != "not_running" {
		t.Fatalf("details = %v", body.Error.Details)
	}
}

// agentAPIInterrupts counts the interrupt commands queued for the sandbox.
func (h *agentAPIHarness) interrupts(t *testing.T) int {
	t.Helper()
	pending, err := h.store.PendingAgentCommands(t.Context(), h.owner, h.sandbox, 50)
	if err != nil {
		t.Fatalf("pending: %v", err)
	}
	n := 0
	for _, c := range pending {
		if c.Command.Kind == agentwire.CommandInterrupt {
			n++
		}
	}
	return n
}

// TestAgentAPIInterrupt: an interrupt is queued only when a run of the
// conversation (of any, without one) runs; otherwise the answer is the same
// and nothing is queued.
func TestAgentAPIInterrupt(t *testing.T) {
	h := agentAPISetup(t, AgentOptions{})
	path := h.path(PathSandboxInterrupt)
	h.hello(t, "boot-1")
	queued := h.prompt(t, `{"prompt":"x"}`)

	// Nothing runs: same answer, nothing queued.
	rec := h.user(t, "interrupt", http.MethodPost, path, "")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"status":"interrupted"`) {
		t.Fatalf("interrupt = %d %s", rec.Code, rec.Body.String())
	}
	if n := h.interrupts(t); n != 0 {
		t.Fatalf("%d interrupts queued with nothing running, want 0", n)
	}

	// A run runs in another conversation.
	running := h.running(t, "boot-1", 1)
	rec = h.user(t, "interrupt", http.MethodPost, path+"?conversation="+*queued.ConversationID, `{}`)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), *queued.ConversationID) {
		t.Fatalf("interrupt of an idle conversation = %d %s", rec.Code, rec.Body.String())
	}
	if n := h.interrupts(t); n != 0 {
		t.Fatalf("%d interrupts queued for a conversation that runs nothing, want 0", n)
	}
	if rec := h.user(t, "interrupt", http.MethodPost, path+"?conversation="+*running.ConversationID, ""); rec.Code != http.StatusOK {
		t.Fatalf("interrupt of the running conversation = %d", rec.Code)
	}
	if rec := h.user(t, "interrupt", http.MethodPost, path, ""); rec.Code != http.StatusOK {
		t.Fatalf("interrupt of all = %d", rec.Code)
	}
	if n := h.interrupts(t); n != 2 {
		t.Fatalf("%d interrupts queued, want 2", n)
	}

	coreAssertError(t, h.user(t, "interrupt", http.MethodPost, path+"?conversation=0190c3a4-1b2c-7d3e-8f40-0000000000ff", ""), http.StatusNotFound, "not_found")
	coreAssertError(t, h.user(t, "interrupt", http.MethodPost, path+"?conversation=not-an-id", ""), http.StatusNotFound, "not_found")
	coreAssertError(t, h.user(t, "interrupt", http.MethodPost, path+"?other=1", ""), http.StatusBadRequest, "invalid_query")
	coreAssertError(t, h.user(t, "interrupt", http.MethodPost, path, `{"x":1}`), http.StatusBadRequest, "invalid_json")

	// Not running: the same answer, nothing queued.
	h.setState(t, h.sandbox, db.StateArchived)
	if rec := h.user(t, "interrupt", http.MethodPost, path, ""); rec.Code != http.StatusOK {
		t.Fatalf("interrupt of a stopped sandbox = %d", rec.Code)
	}
	if n := h.interrupts(t); n != 2 {
		t.Fatalf("an interrupt was queued for a stopped sandbox")
	}
}

// TestAgentAPISteerCallerGone: a caller that goes away before the steer is
// sent gives it up all the same: it is never delivered afterwards.
func TestAgentAPISteerCallerGone(t *testing.T) {
	h := agentAPISetup(t, AgentOptions{SteerWait: 5 * time.Second, SteerPoll: 20 * time.Millisecond})
	h.hello(t, "boot-1")
	h.running(t, "boot-1", 1)
	ctx, cancel := context.WithCancel(t.Context())
	req := httptest.NewRequest(http.MethodPost, h.path(PathSandboxSteer), strings.NewReader(`{"message":"left"}`))
	req.Header.Set("Content-Type", "application/json")
	req = req.WithContext(auth.WithIdentity(ctx, auth.Identity{Owner: h.owner.String(), KeyID: "key-1"}))
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.mux.ServeHTTP(httptest.NewRecorder(), req)
	}()
	var steerID string
	deadline := time.Now().Add(5 * time.Second)
	for steerID == "" && time.Now().Before(deadline) {
		pending, err := h.store.PendingAgentCommands(t.Context(), h.owner, h.sandbox, 50)
		if err != nil {
			t.Fatalf("pending: %v", err)
		}
		for _, c := range pending {
			if c.Command.Kind == agentwire.CommandSteer {
				steerID = c.Command.ID
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if steerID == "" {
		t.Fatal("the steer was not queued")
	}
	cancel()
	<-done
	c, err := h.store.AgentCommandOf(t.Context(), h.owner, h.sandbox, steerID)
	if err != nil || c.State != db.AgentCommandFailed {
		t.Fatalf("steer after its caller left = %s, %v; want failed", c.State, err)
	}
	if ok, err := h.store.ClaimAgentSteer(t.Context(), h.owner, h.sandbox, steerID, "boot-1"); err != nil || ok {
		t.Fatalf("a given-up steer was claimable: %t, %v", ok, err)
	}
}

// TestAgentAPIIDsValidated: ids that break agentwire's rules are refused
// before any query: 404 for a path or body id, 400 for a query filter.
func TestAgentAPIIDsValidated(t *testing.T) {
	h := agentAPISetup(t, AgentOptions{})
	long := strings.Repeat("a", 200)
	for _, tc := range []struct {
		name, op, method, target, body string
		status                         int
		code                           string
	}{
		{"promptId with a space", "promptRunStatus", http.MethodGet, strings.ReplaceAll(h.path(PathSandboxPromptRun), "{promptId}", "a%20b"), "", 404, "not_found"},
		{"promptId too long", "promptRunStatus", http.MethodGet, strings.ReplaceAll(h.path(PathSandboxPromptRun), "{promptId}", long), "", 404, "not_found"},
		{"conversationId not a UUID", "prompt", http.MethodPost, h.path(PathSandboxPrompt), `{"prompt":"x","conversationId":"` + long + `"}`, 404, "not_found"},
		{"steer conversation not a UUID", "steer", http.MethodPost, h.path(PathSandboxSteer), `{"message":"m","conversation":"x y"}`, 404, "not_found"},
		{"events conversation not a UUID", "events", http.MethodGet, h.path(PathSandboxEvents) + "?conversation=" + long, "", 400, "invalid_query"},
		{"events cursor id not an id", "events", http.MethodGet, h.path(PathSandboxEvents) + "?cursor=" + EncodeEventCursor(1, "a/b"), "", 400, "invalid_query"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			coreAssertError(t, h.user(t, tc.op, tc.method, tc.target, tc.body), tc.status, tc.code)
		})
	}
	// A copy accepts an unknown conversation id, but only a valid one.
	if _, err := h.store.Pool().Exec(t.Context(), `UPDATE sandboxes SET from_manifest_key = 'manifests/copy-fixture' WHERE id = $1`, h.sandbox); err != nil {
		t.Fatalf("mark copy: %v", err)
	}
	coreAssertError(t, h.user(t, "prompt", http.MethodPost, h.path(PathSandboxPrompt), `{"prompt":"x","conversationId":"conv-on-disk"}`), 404, "not_found")
}

func TestAgentAPIEventsCursor(t *testing.T) {
	h := agentAPISetup(t, AgentOptions{})
	path := h.path(PathSandboxEvents)
	var prompts []string
	for i := range 5 {
		body := `{"prompt":"p"}`
		if i%2 == 1 {
			body = `{"prompt":"p","new":true}`
		}
		prompts = append(prompts, h.prompt(t, body).PromptID)
	}

	// Ascending pages of two, following nextCursor.
	var seen []string
	target := path + "?sort=asc&limit=2"
	for range 5 {
		rec := h.user(t, "events", http.MethodGet, target, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("events = %d %s", rec.Code, rec.Body.String())
		}
		page := corePGReadResponse[EventsResponse](t, rec.Body.Bytes())
		for _, e := range page.Events {
			seen = append(seen, e.ID)
		}
		if page.PageInfo.NextCursor == nil {
			break
		}
		if len(page.Events) == 0 {
			t.Fatalf("an empty page has a nextCursor: %s", rec.Body.String())
		}
		ts, id, ok := DecodeEventCursor(*page.PageInfo.NextCursor)
		last := page.Events[len(page.Events)-1]
		if !ok || ts != last.Timestamp || id != last.ID {
			t.Fatalf("cursor does not name the last event")
		}
		target = path + "?sort=asc&limit=2&cursor=" + *page.PageInfo.NextCursor
	}
	if strings.Join(seen, ",") != strings.Join(prompts, ",") {
		t.Fatalf("events = %v, want the prompts in order %v", seen, prompts)
	}

	// Descending by default; a padded cursor is accepted.
	rec := h.user(t, "events", http.MethodGet, path, "")
	page := corePGReadResponse[EventsResponse](t, rec.Body.Bytes())
	if len(page.Events) != 5 || page.Events[0].ID != prompts[4] || page.PageInfo.NextCursor != nil {
		t.Fatalf("default page = %s", rec.Body.String())
	}
	padded := EncodeEventCursor(page.Events[3].Timestamp, page.Events[3].ID)
	for len(padded)%4 != 0 {
		padded += "="
	}
	rec = h.user(t, "events", http.MethodGet, path+"?cursor="+padded, "")
	if page := corePGReadResponse[EventsResponse](t, rec.Body.Bytes()); rec.Code != http.StatusOK || len(page.Events) != 1 || page.Events[0].ID != prompts[0] {
		t.Fatalf("after a padded cursor = %s", rec.Body.String())
	}

	// type and conversation filters.
	rec = h.user(t, "events", http.MethodGet, path+"?type=response", "")
	if page := corePGReadResponse[EventsResponse](t, rec.Body.Bytes()); len(page.Events) != 0 {
		t.Fatalf("type=response = %s", rec.Body.String())
	}
	run, err := h.store.AgentPromptRunOf(t.Context(), h.owner, h.sandbox, prompts[1])
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	rec = h.user(t, "events", http.MethodGet, path+"?type=prompt&conversation="+run.ConversationID, "")
	if page := corePGReadResponse[EventsResponse](t, rec.Body.Bytes()); len(page.Events) != 2 {
		t.Fatalf("conversation filter = %s", rec.Body.String())
	}

	// ETag.
	rec = h.user(t, "events", http.MethodGet, path, "")
	etag := rec.Header().Get("ETag")
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.Header.Set("If-None-Match", etag)
	req = req.WithContext(auth.WithIdentity(req.Context(), auth.Identity{Owner: h.owner.String(), KeyID: "key-1"}))
	nm := httptest.NewRecorder()
	h.mux.ServeHTTP(nm, req)
	if etag == "" || nm.Code != http.StatusNotModified {
		t.Fatalf("If-None-Match = %d", nm.Code)
	}

	// Not base64url; no colon ("no-colon"); a valid cursor with junk after
	// it; an empty event id.
	for _, bad := range []string{"abc!", "bm8tY29sb24", EncodeEventCursor(1, "ev-1") + "@@", EncodeEventCursor(1, "")} {
		coreAssertError(t, h.user(t, "events", http.MethodGet, path+"?cursor="+bad, ""), http.StatusBadRequest, "invalid_query")
	}
}
