package api

// The v1 agent routes: POST /prompt, GET /prompts/{promptId}, GET
// /conversations, POST /steer and POST /interrupt of a sandbox (GET /events is
// in events.go).
//
// The api role never reaches a node for them: a prompt, a steer or an
// interrupt is a command row the lifecycle role's dispatcher delivers to the
// agent server in the sandbox (internal/agents). A steer is synchronous: the
// handler waits up to [DefaultSteerWait] for the command's answer through the
// store, and gives the steer up when it was not sent by then, in one statement
// that the dispatcher's claim of the steer also takes: a steer is never sent
// after its caller was told delivery_failed.
//
// Prompt text and steer messages are never logged.

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentcatalog"
	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// Paths of the v1 agent routes.
const (
	PathSandboxPrompt        = "/api/v1/sandboxes/{sandboxId}/prompt"
	PathSandboxPromptRun     = "/api/v1/sandboxes/{sandboxId}/prompts/{promptId}"
	PathSandboxConversations = "/api/v1/sandboxes/{sandboxId}/conversations"
	PathSandboxSteer         = "/api/v1/sandboxes/{sandboxId}/steer"
	PathSandboxInterrupt     = "/api/v1/sandboxes/{sandboxId}/interrupt"

	// ParamPromptID is the prompt id path segment.
	ParamPromptID = "promptId"
)

// Types of the agent routes' answers.
const (
	TypePromptQueued       = "prompt.queued"
	TypePromptRun          = "prompt.run"
	TypeConversationList   = "conversation.list"
	TypePromptSteered      = "prompt.steered"
	TypeSandboxInterrupted = "sandbox.interrupted"
)

// Steer waits.
const (
	// DefaultSteerWait is how long a steer waits for its command's answer
	// before it is given up (delivery_failed).
	DefaultSteerWait = 10 * time.Second
	// DefaultSteerSendWait is how much longer a steer waits once the
	// dispatcher claimed it for sending: it may have reached the agent
	// server, so it is not given up, and the dispatcher records the outcome
	// within its request timeout.
	DefaultSteerSendWait = 20 * time.Second
	// DefaultSteerPoll is how often the answer is read meanwhile.
	DefaultSteerPoll = 100 * time.Millisecond
)

// The reasons in error.details.reason of a 409 no_running_turn.
const (
	steerReasonNotRunning     = string(agentwire.RefusalNotRunning)
	steerReasonNoTurn         = string(agentwire.RefusalNoTurn)
	steerReasonTurnEnded      = string(agentwire.RefusalTurnEnded)
	steerReasonTurnNotStarted = string(agentwire.RefusalTurnNotStarted)
	steerReasonDeliveryFailed = string(agentwire.RefusalDeliveryFailed)
)

// AgentStore is the persistence of the agent routes. *db.Store implements it.
type AgentStore interface {
	Sandbox(ctx context.Context, owner uuid.UUID, id string) (db.Sandbox, error)
	AgentSettingsOf(ctx context.Context, owner uuid.UUID) (db.AgentSettings, error)
	AgentRunnerOf(ctx context.Context, owner uuid.UUID, sandboxID string) (db.AgentRunner, bool, error)
	EnqueueAgentPrompt(ctx context.Context, in db.AgentPromptInput) (db.AgentPromptQueued, error)
	AgentPromptRunOf(ctx context.Context, owner uuid.UUID, sandboxID, promptID string) (db.AgentPromptRun, error)
	ListAgentConversations(ctx context.Context, owner uuid.UUID, sandboxID string) ([]db.AgentConversation, error)
	AgentConversationOf(ctx context.Context, owner uuid.UUID, sandboxID, id string) (db.AgentConversation, error)
	LatestAgentConversation(ctx context.Context, owner uuid.UUID, sandboxID string) (db.AgentConversation, bool, error)
	ActiveAgentRuns(ctx context.Context, owner uuid.UUID, sandboxID string) ([]db.AgentPromptRun, error)
	LatestAgentRunOf(ctx context.Context, owner uuid.UUID, sandboxID, conversationID string) (db.AgentPromptRun, bool, error)
	EnqueueAgentSteer(ctx context.Context, owner uuid.UUID, sandboxID, conversationID, message string) (string, error)
	AgentCommandOf(ctx context.Context, owner uuid.UUID, sandboxID, id string) (db.AgentCommand, error)
	FailAgentSteerIfUnsent(ctx context.Context, owner uuid.UUID, sandboxID, id, reason string) (bool, error)
	AgentSandboxIsCopy(ctx context.Context, owner uuid.UUID, sandboxID string) (bool, error)
	EnqueueAgentInterrupt(ctx context.Context, owner uuid.UUID, sandboxID, conversationID string) (string, error)
	PutAgentSettings(ctx context.Context, in db.AgentSettings) error
	AgentActivityOf(ctx context.Context, owner uuid.UUID, scope db.SandboxScope, now time.Time) (db.AgentActivity, error)
}

var _ AgentStore = (*db.Store)(nil)

// AgentOptions configures the agent routes.
type AgentOptions struct {
	// Store is the persistence. Required.
	Store AgentStore
	// Logger receives failures; never prompt text. Nil discards.
	Logger *slog.Logger
	// Catalog is the model catalog the speed checks and GET /provider-models
	// use. Nil is the embedded one.
	Catalog *agentcatalog.Catalog
	// Now replaces the clock of GET /agents/activity. Test seam.
	Now func() time.Time
	// SteerWait, SteerSendWait and SteerPoll replace the defaults when
	// positive. Test seams.
	SteerWait     time.Duration
	SteerSendWait time.Duration
	SteerPoll     time.Duration
}

// AgentHandlers serves the agent routes.
type AgentHandlers struct {
	store                         AgentStore
	logger                        *slog.Logger
	catalog                       *agentcatalog.Catalog
	now                           func() time.Time
	steerWait, steerSend, pollGap time.Duration
}

// NewAgentHandlers validates options.
func NewAgentHandlers(o AgentOptions) (*AgentHandlers, error) {
	if o.Store == nil {
		return nil, errors.New("api: the agent routes need a store")
	}
	logger := o.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	pick := func(v, def time.Duration) time.Duration {
		if v > 0 {
			return v
		}
		return def
	}
	catalog := o.Catalog
	if catalog == nil {
		catalog = agentcatalog.Default()
	}
	now := o.Now
	if now == nil {
		now = time.Now
	}
	return &AgentHandlers{
		store: o.Store, logger: logger, catalog: catalog, now: now,
		steerWait: pick(o.SteerWait, DefaultSteerWait),
		steerSend: pick(o.SteerSendWait, DefaultSteerSendWait),
		pollGap:   pick(o.SteerPoll, DefaultSteerPoll),
	}, nil
}

// RegisterAgents adds the agent routes to mux.
func RegisterAgents(mux authz.Mux, h *AgentHandlers) {
	mux.HandleFunc("POST "+PathSandboxPrompt, h.prompt)
	mux.HandleFunc("GET "+PathSandboxPromptRun, h.promptRun)
	mux.HandleFunc("GET "+PathSandboxConversations, h.conversations)
	mux.HandleFunc("POST "+PathSandboxSteer, h.steer)
	mux.HandleFunc("POST "+PathSandboxInterrupt, h.interrupt)
	mux.HandleFunc("GET "+PathProviderModels, h.providerModels)
	mux.HandleFunc("GET "+PathAgentsActivity, h.activity)
	mux.HandleFunc("GET "+PathAgentSettings, h.getSettings)
	mux.HandleFunc("PUT "+PathAgentSettings, h.putSettings)
}

// PromptRun is a prompt run as the v1 API shows it.
type PromptRun struct {
	ID              string  `json:"id"`
	PromptID        string  `json:"promptId"`
	SandboxID       string  `json:"sandboxId"`
	Status          string  `json:"status"`
	Done            bool    `json:"done"`
	CreatedAt       *string `json:"createdAt"`
	Model           *string `json:"model"`
	ReasoningEffort *string `json:"reasoningEffort"`
	// Fast is null while no speed is set.
	Fast *bool `json:"fast"`
	// Speed is standard, fast or ultrafast; null while no speed is set.
	Speed          *string `json:"speed"`
	ConversationID *string `json:"conversationId"`
}

// PromptResponse is the 202 answer of POST /prompt.
type PromptResponse struct {
	SuccessBase
	ID              string    `json:"id"`
	PromptID        string    `json:"promptId"`
	ConversationID  *string   `json:"conversationId"`
	PromptRun       PromptRun `json:"promptRun"`
	Status          string    `json:"status"`
	Provider        string    `json:"provider"`
	Model           *string   `json:"model"`
	ReasoningEffort *string   `json:"reasoningEffort"`
	Fast            bool      `json:"fast"`
	// Speed is null while no speed is set.
	Speed *string `json:"speed"`
}

// PromptRunResponse answers GET /prompts/{promptId}.
type PromptRunResponse struct {
	SuccessBase
	ID        string    `json:"id"`
	PromptRun PromptRun `json:"promptRun"`
}

// Conversation is one conversation of a sandbox.
type Conversation struct {
	ID                string  `json:"id"`
	CreatedAt         *string `json:"createdAt"`
	LastPromptAt      *string `json:"lastPromptAt"`
	Prompts           int     `json:"prompts"`
	Running           bool    `json:"running"`
	LastHarness       *string `json:"lastHarness"`
	LastModel         *string `json:"lastModel"`
	LastPromptPreview *string `json:"lastPromptPreview"`
	Current           bool    `json:"current"`
}

// ConversationsResponse answers GET /conversations.
type ConversationsResponse struct {
	SuccessBase
	ID            string         `json:"id"`
	Conversations []Conversation `json:"conversations"`
}

// SteerResponse is the 200 answer of POST /steer.
type SteerResponse struct {
	SuccessBase
	ID             string `json:"id"`
	ConversationID string `json:"conversationId"`
	PromptID       string `json:"promptId"`
	Native         bool   `json:"native"`
	Mode           string `json:"mode"`
	Status         string `json:"status"`
}

// InterruptResponse is the 200 answer of POST /interrupt.
type InterruptResponse struct {
	SuccessBase
	ID             string `json:"id"`
	Status         string `json:"status"`
	ConversationID string `json:"conversationId,omitempty"`
}

// agentTime formats a time as the API does, in UTC with milliseconds.
func agentTime(t time.Time) *string {
	if t.IsZero() {
		return nil
	}
	s := t.UTC().Format("2006-01-02T15:04:05.000Z07:00")
	return &s
}

// agentNullable is nil for an empty string.
func agentNullable(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// agentFast is the fast flag of a speed: null when no speed is set.
func agentFast(s agentwire.Speed) *bool {
	if s == "" {
		return nil
	}
	return new(s == agentwire.SpeedFast || s == agentwire.SpeedUltrafast)
}

func promptRunView(r db.AgentPromptRun) PromptRun {
	return PromptRun{
		ID: r.ID, PromptID: r.ID, SandboxID: r.SandboxID, Status: string(r.Status), Done: r.Status.Done(),
		CreatedAt: agentTime(r.CreatedAt), Model: agentNullable(r.Model),
		ReasoningEffort: agentNullable(r.ReasoningEffort), Fast: agentFast(r.Speed), Speed: agentNullable(string(r.Speed)),
		ConversationID: agentNullable(r.ConversationID),
	}
}

// agentFail maps a store error: a canceled request gets no answer, a missing
// or foreign row is 404, a broken agentwire rule 400 invalid_request, the rest
// 500 (logged by name only).
func (h *AgentHandlers) agentFail(w http.ResponseWriter, r *http.Request, op string, err error) {
	ctx := r.Context()
	if ctx.Err() != nil {
		return
	}
	if fe, ok := errors.AsType[*agentwire.FieldError](err); ok {
		apierr.WriteError(w, r, agentInvalidRequest(fe.Error()))
		return
	}
	if errors.Is(err, db.ErrNotFound) {
		apierr.WriteError(w, r, coreNotFound())
		return
	}
	h.logger.ErrorContext(ctx, "api: agent route failed", "op", op, "error", coreErrorName(err))
	apierr.WriteError(w, r, coreInternal())
}

// agentSandbox reads the owner and the owner's live sandbox of the request.
func (h *AgentHandlers) agentSandbox(w http.ResponseWriter, r *http.Request) (uuid.UUID, db.Sandbox, bool) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return uuid.Nil(), db.Sandbox{}, false
	}
	sbx, err := h.store.Sandbox(r.Context(), owner, r.PathValue(ParamSandboxID))
	if err != nil {
		h.agentFail(w, r, "read sandbox", err)
		return uuid.Nil(), db.Sandbox{}, false
	}
	return owner, sbx, true
}

// agentLive reports whether the sandbox's VM runs.
func agentLive(s db.SandboxState) bool {
	return s == db.StateReady || s == db.StateIdle || s == db.StateRunning
}

// agentValidID reports whether s follows agentwire's rule for an id (a
// prompt, command or event id): 1 to agentwire.MaxIDLen bytes of A-Z a-z 0-9
// _ . : -. An id that breaks it names nothing, and is refused before any query.
func agentValidID(s string) bool {
	if s == "" || len(s) > agentwire.MaxIDLen {
		return false
	}
	return strings.IndexFunc(s, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '.' || r == ':' || r == '-')
	}) < 0
}

// agentValidConversation reports whether s is a conversation id: a lowercase
// hyphenated UUID, agentwire's rule.
func agentValidConversation(s string) bool {
	u, err := uuid.Parse(s)
	return err == nil && u.String() == s
}

// agentReadBody reads a JSON object body strictly into v: no unknown member,
// no trailing data. A missing body is an empty object when allowEmpty.
func agentReadBody(r *http.Request, v any, allowEmpty bool) *apierr.Error {
	if apiErr := coreRequireJSONMedia(r); apiErr != nil {
		return apiErr
	}
	raw, present, err := coreReadCreateBody(r)
	if errors.Is(err, ErrBodyTooLarge) {
		return coreInvalidJSON("request body is over 1 MiB")
	}
	if err != nil {
		return coreInvalidJSON("request body could not be read")
	}
	if !present {
		if allowEmpty {
			return nil
		}
		return coreInvalidJSON("request body must be a JSON object")
	}
	if !coreJSONObject(jsontext.Value(raw)) {
		return coreInvalidJSON("request body must be a JSON object")
	}
	if err := json.Unmarshal(raw, v, json.RejectUnknownMembers(true)); err != nil {
		return coreInvalidJSON("request body is not valid JSON of this request")
	}
	return nil
}

// promptRequest is the body of POST /prompt.
type promptRequest struct {
	Provider        *string `json:"provider"`
	Model           *string `json:"model"`
	ReasoningEffort *string `json:"reasoningEffort"`
	Fast            *bool   `json:"fast"`
	Speed           *string `json:"speed"`
	New             *bool   `json:"new"`
	ConversationID  *string `json:"conversationId"`
	Prompt          *string `json:"prompt"`
}

func (h *AgentHandlers) prompt(w http.ResponseWriter, r *http.Request) {
	owner, sbx, ok := h.agentSandbox(w, r)
	if !ok {
		return
	}
	var req promptRequest
	if apiErr := agentReadBody(r, &req, false); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if req.Prompt == nil || *req.Prompt == "" {
		apierr.WriteError(w, r, agentInvalidRequest("prompt is required and must not be empty"))
		return
	}
	newConv := req.New != nil && *req.New
	convID := ""
	if req.ConversationID != nil {
		convID = *req.ConversationID
	}
	if newConv && convID != "" {
		apierr.WriteError(w, r, agentInvalidRequest("new and conversationId exclude each other"))
		return
	}
	if convID != "" && !agentValidConversation(convID) {
		apierr.WriteError(w, r, coreNotFound()) // no conversation has that id
		return
	}
	switch sbx.State {
	case db.StateArchiving:
		apierr.WriteError(w, r, sandboxStopping(sbx))
		return
	case db.StateArchived, db.StateError, db.StateCancelled:
		apierr.WriteError(w, r, apierr.New(http.StatusBadRequest, apierr.CodeMachineNotRunning,
			"the sandbox is not running; resume it before prompting"))
		return
	}

	ctx := r.Context()
	// The defaults are the person's who prompts, also in an org's sandbox: an
	// org has none.
	person, apiErr := corePerson(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	settings, err := h.store.AgentSettingsOf(ctx, person)
	if err != nil {
		h.agentFail(w, r, "read agent settings", err)
		return
	}
	provider := settings.DefaultProvider
	if provider == "" {
		provider = agentwire.ProviderClaude
	}
	if req.Provider != nil && *req.Provider != "" {
		p, ok := agentwire.ParseProvider(*req.Provider)
		if !ok {
			apierr.WriteError(w, r, agentInvalidRequest("provider is not a known harness"))
			return
		}
		provider = p
	}
	model := ""
	if req.Model != nil {
		model = *req.Model
	}
	if model == "" && provider == settings.DefaultProvider {
		model = settings.DefaultModel
	}
	effort := ""
	if req.ReasoningEffort != nil {
		effort = *req.ReasoningEffort
	}
	speed, apiErr := h.promptSpeed(settings, provider, model, req.Fast, req.Speed)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	// Whether the harness has a credential is not decided here: the hello's
	// answer may be up to a recheck old (a config written a second ago), so
	// the agent server looks again when the run starts and fails the run
	// with the provider_not_configured message when it still has none.

	// A conversation id the sandbox has no row for is accepted only on a copy
	// whose agent server has not said hello yet: its conversations are on its
	// disk, and the agent server fails the prompt at delivery on a miss.
	allowUnknown := false
	if convID != "" {
		copied, err := h.store.AgentSandboxIsCopy(ctx, owner, sbx.ID)
		if err != nil {
			h.agentFail(w, r, "read sandbox origin", err)
			return
		}
		if copied {
			_, said, err := h.store.AgentRunnerOf(ctx, owner, sbx.ID)
			if err != nil {
				h.agentFail(w, r, "read agent runner", err)
				return
			}
			allowUnknown = !said
		}
	}
	queued, err := h.store.EnqueueAgentPrompt(ctx, db.AgentPromptInput{
		Owner: owner, SandboxID: sbx.ID,
		ConversationID: convID, NewConversation: newConv, AllowUnknownConversation: allowUnknown,
		Provider: provider, Model: model, ReasoningEffort: effort, Speed: speed,
		Prompt: *req.Prompt, WriteEvent: true,
	})
	if errors.Is(err, db.ErrAgentConversation) {
		apierr.WriteError(w, r, agentInvalidRequest("new and conversationId exclude each other"))
		return
	}
	if err != nil {
		h.agentFail(w, r, "enqueue prompt", err)
		return
	}
	run := queued.Run
	apierr.Write(w, http.StatusAccepted, TypePromptQueued, PromptResponse{
		ID: sbx.ID, PromptID: run.ID, ConversationID: agentNullable(run.ConversationID),
		PromptRun: promptRunView(run), Status: string(agentwire.PromptQueued), Provider: string(provider),
		Model: agentNullable(model), ReasoningEffort: agentNullable(effort),
		Fast:  speed == agentwire.SpeedFast || speed == agentwire.SpeedUltrafast,
		Speed: agentNullable(string(speed)),
	})
}

func (h *AgentHandlers) promptRun(w http.ResponseWriter, r *http.Request) {
	owner, sbx, ok := h.agentSandbox(w, r)
	if !ok {
		return
	}
	promptID := r.PathValue(ParamPromptID)
	if !agentValidID(promptID) {
		apierr.WriteError(w, r, coreNotFound())
		return
	}
	run, err := h.store.AgentPromptRunOf(r.Context(), owner, sbx.ID, promptID)
	if err != nil {
		h.agentFail(w, r, "read prompt run", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypePromptRun, PromptRunResponse{ID: sbx.ID, PromptRun: promptRunView(run)})
}

func (h *AgentHandlers) conversations(w http.ResponseWriter, r *http.Request) {
	owner, sbx, ok := h.agentSandbox(w, r)
	if !ok {
		return
	}
	list, err := h.store.ListAgentConversations(r.Context(), owner, sbx.ID)
	if err != nil {
		h.agentFail(w, r, "list conversations", err)
		return
	}
	out := make([]Conversation, len(list))
	for i, c := range list {
		var last *string
		if c.LastPromptAt != nil {
			last = agentTime(*c.LastPromptAt)
		}
		out[i] = Conversation{
			ID: c.ID, CreatedAt: agentTime(c.CreatedAt), LastPromptAt: last, Prompts: c.Prompts,
			Running: c.Running, LastHarness: agentNullable(string(c.LastHarness)),
			LastModel: agentNullable(c.LastModel), LastPromptPreview: agentNullable(c.LastPromptPreview),
			// The list is most recently prompted first: the first is the
			// one a prompt without a choice continues.
			Current: i == 0,
		}
	}
	apierr.Write(w, http.StatusOK, TypeConversationList, ConversationsResponse{ID: sbx.ID, Conversations: out})
}

// steerRequest is the body of POST /steer.
type steerRequest struct {
	Message      *string `json:"message"`
	Conversation *string `json:"conversation"`
}

// noRunningTurn is the 409 of a steer that found no turn to take it.
func noRunningTurn(reason string, last *agentwire.TurnSummary) *apierr.Error {
	e := apierr.New(http.StatusConflict, apierr.CodeNoRunningTurn,
		"no turn is running in the conversation; queue work with POST /prompt").WithDetail("reason", reason)
	if last != nil {
		turn := map[string]any{"promptId": last.PromptID, "status": string(last.Status)}
		if last.Error != "" {
			turn["error"] = last.Error
		}
		e.WithDetail("lastTurn", turn)
	}
	return e
}

// agentConversationParam reads the conversation query parameter: absent, or
// exactly one value.
func agentConversationParam(r *http.Request) (string, *apierr.Error) {
	values, apiErr := coreParseQuery(r)
	if apiErr != nil {
		return "", apiErr
	}
	for name := range values {
		if name != "conversation" {
			return "", coreInvalidQuery(name, "unsupported query parameter")
		}
	}
	conv, _, err := singleValue(values, "conversation")
	if err != nil {
		return "", queryFailure(err)
	}
	return conv, nil
}

func (h *AgentHandlers) steer(w http.ResponseWriter, r *http.Request) {
	owner, sbx, ok := h.agentSandbox(w, r)
	if !ok {
		return
	}
	conv, apiErr := agentConversationParam(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	var req steerRequest
	if apiErr := agentReadBody(r, &req, false); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if req.Message == nil || *req.Message == "" {
		apierr.WriteError(w, r, agentInvalidRequest("message is required and must not be empty"))
		return
	}
	if req.Conversation != nil && *req.Conversation != "" {
		if conv != "" && conv != *req.Conversation {
			apierr.WriteError(w, r, agentInvalidRequest("the conversation in the query and in the body differ"))
			return
		}
		conv = *req.Conversation
	}
	if conv != "" && !agentValidConversation(conv) {
		apierr.WriteError(w, r, coreNotFound()) // no conversation has that id
		return
	}
	if !agentLive(sbx.State) {
		apierr.WriteError(w, r, noRunningTurn(steerReasonNotRunning, nil))
		return
	}
	ctx := r.Context()
	if conv == "" {
		latest, found, err := h.store.LatestAgentConversation(ctx, owner, sbx.ID)
		if err != nil {
			h.agentFail(w, r, "latest conversation", err)
			return
		}
		if !found {
			apierr.WriteError(w, r, noRunningTurn(steerReasonNoTurn, nil))
			return
		}
		conv = latest.ID
	} else if _, err := h.store.AgentConversationOf(ctx, owner, sbx.ID, conv); err != nil {
		h.agentFail(w, r, "read conversation", err)
		return
	}
	if refusal, err := h.steerTarget(ctx, owner, sbx.ID, conv); err != nil {
		h.agentFail(w, r, "steer target", err)
		return
	} else if refusal != nil {
		apierr.WriteError(w, r, refusal)
		return
	}
	steerID, err := h.store.EnqueueAgentSteer(ctx, owner, sbx.ID, conv, *req.Message)
	if err != nil {
		h.agentFail(w, r, "enqueue steer", err)
		return
	}
	cmd, err := h.awaitSteer(ctx, owner, sbx.ID, steerID)
	if err != nil {
		h.agentFail(w, r, "await steer", err)
		return
	}
	if cmd.State != db.AgentCommandDone {
		apierr.WriteError(w, r, noRunningTurn(steerReasonDeliveryFailed, nil))
		return
	}
	result, refused := steerAnswer(cmd.Answer)
	if refused != nil {
		reason := string(refused.Reason)
		if !refused.Reason.Valid() || refused.Reason == agentwire.RefusalNotRunning {
			reason = steerReasonDeliveryFailed
		}
		apierr.WriteError(w, r, noRunningTurn(reason, refused.LastTurn))
		return
	}
	if result == nil {
		apierr.WriteError(w, r, noRunningTurn(steerReasonDeliveryFailed, nil))
		return
	}
	mode := result.Mode
	if mode == agentwire.SteerNativeContinued {
		// The answer's enum has no native-continued: the steer event
		// carries the settled mode.
		mode = agentwire.SteerNative
	}
	apierr.Write(w, http.StatusOK, TypePromptSteered, SteerResponse{
		ID: sbx.ID, ConversationID: conv, PromptID: steerID,
		Native: mode.Native(), Mode: string(mode), Status: "steered",
	})
}

// steerTarget checks that a turn runs in the conversation, and returns the
// refusal when none does: one queued but not running is turn_not_started, an
// ended one turn_ended with it, none at all no_turn.
func (h *AgentHandlers) steerTarget(ctx context.Context, owner uuid.UUID, sandboxID, conv string) (*apierr.Error, error) {
	active, err := h.store.ActiveAgentRuns(ctx, owner, sandboxID)
	if err != nil {
		return nil, err
	}
	queued := false
	for _, run := range active {
		if run.ConversationID != conv {
			continue
		}
		if run.Status == agentwire.PromptRunning {
			return nil, nil
		}
		queued = true
	}
	if queued {
		return noRunningTurn(steerReasonTurnNotStarted, nil), nil
	}
	last, found, err := h.store.LatestAgentRunOf(ctx, owner, sandboxID, conv)
	if err != nil {
		return nil, err
	}
	if !found {
		return noRunningTurn(steerReasonNoTurn, nil), nil
	}
	summary := &agentwire.TurnSummary{PromptID: last.ID, Status: last.Status}
	if last.Status == agentwire.PromptFailed {
		summary.Error = last.Error
	}
	return noRunningTurn(steerReasonTurnEnded, summary), nil
}

// awaitSteer waits for the steer command's outcome. After the steer wait it
// gives the steer up unless the dispatcher claimed it; a claimed steer may have
// reached the agent server, so its real outcome is awaited for the send wait
// more. The command is returned as last read: done (with the answer), failed,
// or still pending when even the send wait ran out.
func (h *AgentHandlers) awaitSteer(ctx context.Context, owner uuid.UUID, sandboxID, id string) (db.AgentCommand, error) {
	read := func() (db.AgentCommand, bool, error) {
		c, err := h.store.AgentCommandOf(ctx, owner, sandboxID, id)
		if err != nil {
			return db.AgentCommand{}, false, err
		}
		return c, c.State == db.AgentCommandDone || c.State == db.AgentCommandFailed, nil
	}
	wait := func(until time.Time) (db.AgentCommand, bool, error) {
		for {
			c, settled, err := read()
			if err != nil || settled || !time.Now().Before(until) {
				return c, settled, err
			}
			t := time.NewTimer(min(h.pollGap, time.Until(until)))
			select {
			case <-ctx.Done():
				t.Stop()
				return db.AgentCommand{}, false, ctx.Err()
			case <-t.C:
			}
		}
	}
	start := time.Now()
	c, settled, err := wait(start.Add(h.steerWait))
	if ctx.Err() != nil {
		// The caller went away: the steer is given up all the same unless
		// it was claimed, so that it never reaches the agent server after
		// nobody waits for it.
		_, _ = h.store.FailAgentSteerIfUnsent(context.WithoutCancel(ctx), owner, sandboxID, id, "the caller went away before the steer was sent")
		return db.AgentCommand{}, ctx.Err()
	}
	if err != nil || settled {
		return c, err
	}
	// Given up in one statement unless claimed for sending; the
	// dispatcher's claim takes the same row, so exactly one of the two wins.
	gaveUp, err := h.store.FailAgentSteerIfUnsent(context.WithoutCancel(ctx), owner, sandboxID, id, "the steer was not delivered within 10 seconds")
	if err != nil {
		return db.AgentCommand{}, err
	}
	if gaveUp {
		c.State = db.AgentCommandFailed
		return c, nil
	}
	c, _, err = wait(time.Now().Add(h.steerSend))
	return c, err
}

// steerAnswer decodes the stored answer of a steer: a result, or a refusal
// (it has a reason). Neither for an answer that is not one of them.
func steerAnswer(answer jsontext.Value) (*agentwire.SteerResult, *agentwire.SteerRefused) {
	if len(answer) == 0 {
		return nil, nil
	}
	var probe map[string]jsontext.Value
	if json.Unmarshal(answer, &probe) != nil {
		return nil, nil
	}
	if _, ok := probe["reason"]; ok {
		var refused agentwire.SteerRefused
		if json.Unmarshal(answer, &refused) != nil {
			return nil, nil
		}
		return nil, &refused
	}
	var result agentwire.SteerResult
	if json.Unmarshal(answer, &result) != nil || !result.Mode.Valid() {
		return nil, nil
	}
	return &result, nil
}

func (h *AgentHandlers) interrupt(w http.ResponseWriter, r *http.Request) {
	owner, sbx, ok := h.agentSandbox(w, r)
	if !ok {
		return
	}
	conv, apiErr := agentConversationParam(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	// The operation takes no body; an empty object is accepted too.
	var empty struct{}
	if apiErr := agentReadBody(r, &empty, true); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	ctx := r.Context()
	if conv != "" {
		if !agentValidConversation(conv) {
			apierr.WriteError(w, r, coreNotFound()) // no conversation has that id
			return
		}
		if _, err := h.store.AgentConversationOf(ctx, owner, sbx.ID, conv); err != nil {
			h.agentFail(w, r, "read conversation", err)
			return
		}
	}
	// An interrupt is queued only when a run of the conversation (of any,
	// without one) is running: with nothing to stop, the answer is the same
	// and no command is queued (one would reach a later turn, or the next
	// boot). Queued prompts stay queued either way.
	if agentLive(sbx.State) {
		running, err := h.agentRunning(ctx, owner, sbx.ID, conv)
		if err != nil {
			h.agentFail(w, r, "read running runs", err)
			return
		}
		if running {
			if _, err := h.store.EnqueueAgentInterrupt(ctx, owner, sbx.ID, conv); err != nil {
				h.agentFail(w, r, "enqueue interrupt", err)
				return
			}
		}
	}
	apierr.Write(w, http.StatusOK, TypeSandboxInterrupted, InterruptResponse{
		ID: sbx.ID, Status: "interrupted", ConversationID: conv,
	})
}

// agentRunning reports whether a prompt run of the conversation conv (of any
// conversation when conv is empty) is running in the sandbox.
func (h *AgentHandlers) agentRunning(ctx context.Context, owner uuid.UUID, sandboxID, conv string) (bool, error) {
	active, err := h.store.ActiveAgentRuns(ctx, owner, sandboxID)
	if err != nil {
		return false, err
	}
	for _, run := range active {
		if run.Status == agentwire.PromptRunning && (conv == "" || run.ConversationID == conv) {
			return true, nil
		}
	}
	return false, nil
}
