package api

// POST /api/bbraft/sandboxes/{sandboxId}/agent/hello and .../agent/events: the
// agent server inside a sandbox says hello at every start and sends its event
// batches (package agentwire). Like the git credential route, both are reached
// only through the guest-call channel: the identity is the owner of the sandbox
// the node stamped on the call, with key id [GuestCallKeyID], and the pump has
// already replaced "self" by that sandbox's id. Any other caller, an API key of
// the same owner included, gets 404, and the routes are not mounted on the
// bearer stack.
//
// The handlers stay thin: they decode the body and let package agents validate
// and apply it; the store sets the sandbox's state and auto-stop deadline from
// what changed (running while a run runs, idle after) in the same transaction.
// After a hello they wake the commands that waited for it. Neither the runner token nor prompt text is ever
// logged; an error names a field and a rule, never a value.

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agents"
	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// Paths of the agent server's guest calls, as the server registers them.
const (
	PathSandboxAgentHello  = agentwire.PatternHello
	PathSandboxAgentEvents = agentwire.PatternEvents
)

// AgentGuestStore is what the guest routes need besides the agents service.
// *db.Store implements it.
type AgentGuestStore interface {
	// Sandbox returns the owner's live sandbox (its memory sets the cap on
	// parallel turns).
	Sandbox(ctx context.Context, owner uuid.UUID, id string) (db.Sandbox, error)
	// WakeAgentCommands makes the pending commands due and announces them.
	WakeAgentCommands(ctx context.Context, owner uuid.UUID, sandboxID string) (bool, error)
}

var _ AgentGuestStore = (*db.Store)(nil)

// AgentGuestOptions configures the guest routes.
type AgentGuestOptions struct {
	// Service applies hellos and batches. Required.
	Service *agents.Service
	// Store reads the sandbox and wakes its commands. The sandbox's state and
	// deadline follow a hello or a batch in its own transaction. Required.
	Store AgentGuestStore
	// MaxParallel overrides the cap on parallel turns per sandbox when
	// positive; zero derives it from the sandbox's memory.
	MaxParallel int
	// Logger receives failures; never a token or a prompt. Nil discards.
	Logger *slog.Logger
}

// AgentGuestHandlers serves the two guest routes.
type AgentGuestHandlers struct {
	service     *agents.Service
	store       AgentGuestStore
	maxParallel int
	logger      *slog.Logger
}

// NewAgentGuestHandlers validates options.
func NewAgentGuestHandlers(o AgentGuestOptions) (*AgentGuestHandlers, error) {
	if o.Service == nil || o.Store == nil {
		return nil, errors.New("api: the agent guest routes need a service and a store")
	}
	if o.MaxParallel < 0 {
		return nil, errors.New("api: negative agent max parallel")
	}
	logger := o.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &AgentGuestHandlers{service: o.Service, store: o.Store, maxParallel: o.MaxParallel, logger: logger}, nil
}

// RegisterAgentGuest adds the two routes to mux. They are guest-only: the
// server mounts no bearer entry for them.
func RegisterAgentGuest(mux authz.Mux, h *AgentGuestHandlers) {
	mux.HandleFunc("POST "+PathSandboxAgentHello, h.hello)
	mux.HandleFunc("POST "+PathSandboxAgentEvents, h.events)
}

// agentGuestCaller returns the owner and sandbox id of a guest call, or false
// for any other caller.
func agentGuestCaller(r *http.Request) (uuid.UUID, string, bool) {
	identity, ok := auth.IdentityFrom(r.Context())
	if !ok || identity.KeyID != GuestCallKeyID {
		return uuid.Nil(), "", false
	}
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		return uuid.Nil(), "", false
	}
	return owner, r.PathValue(ParamSandboxID), true
}

// agentGuestBody reads and decodes the body into v. The decoder's message may
// quote the body, so the answer says nothing of it.
func agentGuestBody(r *http.Request, v any) *apierr.Error {
	raw, err := io.ReadAll(io.LimitReader(r.Body, agentwire.MaxCallBody+1))
	if err != nil {
		return coreInvalidJSON("the body could not be read")
	}
	if len(raw) > agentwire.MaxCallBody {
		return coreInvalidJSON("the body is over 1 MiB")
	}
	if err := json.Unmarshal(raw, v); err != nil {
		return coreInvalidJSON("the body is not valid JSON of this request")
	}
	return nil
}

// agentFailure maps an error of the agents service.
func (h *AgentGuestHandlers) agentFailure(w http.ResponseWriter, r *http.Request, op string, err error) {
	ctx := r.Context()
	switch {
	case ctx.Err() != nil:
		return
	case agents.IsInvalid(err):
		// A *agentwire.FieldError names a field and a rule, never a value.
		apierr.WriteError(w, r, agentInvalidRequest(err.Error()))
	case agents.IsBootConflict(err):
		apierr.WriteError(w, r, coreConflict("the batch is not from the agent server of the last hello; say hello again"))
	case errors.Is(err, db.ErrNotFound):
		apierr.WriteError(w, r, coreNotFound())
	case db.IsLockTimeout(err), db.IsStatementTimeout(err):
		// The sandbox's row is held by other work on it (a start, a stop, an
		// environment being applied): nothing was written, and the agent
		// server tries again after Retry-After.
		apierr.WriteError(w, r, sandboxBusy(ctx, h.logger, "agent "+op))
	default:
		h.logger.ErrorContext(ctx, "api: agent guest call failed", "op", op, "error", coreErrorName(err))
		apierr.WriteError(w, r, coreInternal())
	}
}

func (h *AgentGuestHandlers) hello(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	owner, sandboxID, ok := agentGuestCaller(r)
	if !ok {
		apierr.WriteError(w, r, coreNotFound())
		return
	}
	ctx := r.Context()
	sbx, err := h.store.Sandbox(ctx, owner, sandboxID)
	if err != nil {
		h.agentFailure(w, r, "hello sandbox", err)
		return
	}
	var req agentwire.HelloRequest
	if apiErr := agentGuestBody(r, &req); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	// The memory is stored unsigned; MaxParallelFor takes a signed count.
	memory := int64(min(sbx.Desired.MemoryMiB, uint64(math.MaxInt64)))
	out, err := h.service.ApplyHello(ctx, owner, sandboxID, &req, agents.MaxParallelFor(memory, h.maxParallel))
	if err != nil {
		h.agentFailure(w, r, "hello", err)
		return
	}
	// Best effort after the commit: the dispatcher's poll finds the commands
	// anyway.
	if _, err := h.store.WakeAgentCommands(ctx, owner, sandboxID); err != nil && ctx.Err() == nil {
		h.logger.WarnContext(ctx, "api: agent commands not woken after a hello", "sandbox_id", sandboxID, "error", coreErrorName(err))
	}
	apierr.Write(w, http.StatusOK, agentwire.TypeAgentHello, out.Response)
}

func (h *AgentGuestHandlers) events(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	owner, sandboxID, ok := agentGuestCaller(r)
	if !ok {
		apierr.WriteError(w, r, coreNotFound())
		return
	}
	var req agentwire.EventsRequest
	if apiErr := agentGuestBody(r, &req); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	ctx := r.Context()
	out, err := h.service.ApplyEvents(ctx, owner, sandboxID, &req)
	if err != nil {
		h.agentFailure(w, r, "events", err)
		return
	}
	apierr.Write(w, http.StatusOK, agentwire.TypeAgentEvents, out.Response)
}

// agentInvalidRequest is the 400 of a request that breaks a rule.
func agentInvalidRequest(message string) *apierr.Error {
	return apierr.New(http.StatusBadRequest, apierr.CodeInvalidRequest, message)
}
