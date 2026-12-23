// Package agents is the control plane's side of the agent server protocol of
// package agentwire: what the server does with the hello and the event batches
// the agent server of a sandbox sends. The handlers of the guest-only routes
// stay thin: they decode the body, take the owner and sandbox id from the
// guest-call identity, call [Service.ApplyHello] or [Service.ApplyEvents] and
// write the answer.
//
// The sandbox writes everything it sends, so [Service] validates every request
// with the agentwire Validate methods first, and the store (internal/db)
// enforces the state machines and the tenant rules again. Nothing here derives
// a bill, a usage figure or a permission from an event.
//
// Errors map to answers as follows:
//
//   - [IsInvalid]: the request breaks a rule of agentwire, or carries an outbox
//     seq above 2^63-1 that the store cannot hold; 400. Sending it again
//     unchanged never succeeds.
//   - [IsBootConflict] ([ErrStaleBoot] or [ErrNoRunner]): the batch is not
//     from the boot of the last hello, or there was no hello; 409. The agent
//     server says hello again.
//   - db.ErrNotFound: the sandbox is not the owner's, or is deleted; 404.
//   - anything else: 500.
//
// # Restarts
//
// A new boot id at hello means the agent server started again, with nothing in
// memory. Every command delivered in an earlier boot and not done goes failed,
// and every prompt run delivered in an earlier boot that has not ended, queued
// in the agent server or running, goes interrupted with the error "sandbox
// restarted". Runs and commands that were never delivered stay queued and go
// out in the new boot. A delivered run is never queued again: the old boot's
// outbox may still hold its "running", and sending the prompt twice would run
// it twice. A same-boot hello (the agent server repeating itself after a failed
// call) changes nothing.
//
// The agent server's outbox outlives its restarts, so a run a restart
// interrupted may still be corrected: an item of the old boot (seq up to the
// new hello's outbox.lastSeq) that says the run finished or failed moves it to
// that end, once. A prompt run goes running in the boot that batch came from,
// and a delivery recorded after its boot was replaced closes the prompt the
// same way (command failed, run interrupted) instead of leaving it to be sent
// again.
//
// Neither the token of a hello nor prompt text is ever logged.
package agents

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// Errors of the service, the store's sentinels under shorter names.
var (
	// ErrStaleBoot means an events batch names a boot id that is not the one of
	// the sandbox's last hello.
	ErrStaleBoot = db.ErrAgentStaleBoot
	// ErrNoRunner means the sandbox's agent server has not said hello.
	ErrNoRunner = db.ErrAgentNoRunner
)

// IsInvalid reports whether err says the request broke an agentwire rule.
func IsInvalid(err error) bool {
	_, ok := errors.AsType[*agentwire.FieldError](err)
	return ok
}

// IsBootConflict reports whether err says the agent server must say hello
// again.
func IsBootConflict(err error) bool {
	return errors.Is(err, ErrStaleBoot) || errors.Is(err, ErrNoRunner)
}

// Store is what the service needs of the database. *db.Store implements it.
type Store interface {
	ApplyAgentHello(ctx context.Context, owner uuid.UUID, sandboxID string, req *agentwire.HelloRequest, now time.Time) (db.AgentHelloResult, error)
	ApplyAgentEvents(ctx context.Context, owner uuid.UUID, sandboxID string, req *agentwire.EventsRequest, now time.Time) (db.AgentEventsResult, error)
}

var _ Store = (*db.Store)(nil)

// Options configures a [Service].
type Options struct {
	// Store is the persistence. Required.
	Store Store
	// Now is the clock; nil is time.Now.
	Now func() time.Time
	// Logger receives debug lines about ignored items. Nil discards them.
	Logger *slog.Logger
}

// Service applies what the agent servers report.
type Service struct {
	store  Store
	now    func() time.Time
	logger *slog.Logger
}

// New returns a service, or an error when the options are incomplete.
func New(o Options) (*Service, error) {
	if o.Store == nil {
		return nil, errors.New("agents: a store is required")
	}
	s := &Service{store: o.Store, now: o.Now, logger: o.Logger}
	if s.now == nil {
		s.now = time.Now
	}
	if s.logger == nil {
		s.logger = slog.New(slog.DiscardHandler)
	}
	return s, nil
}

// MaxParallelFor is the cap on turns that run at once in a sandbox with
// memoryMiB of RAM: override when it is positive (the configured value), else
// max(2, 3 per GiB).
func MaxParallelFor(memoryMiB int64, override int) int {
	if override > 0 {
		return override
	}
	return int(max(2, 3*(memoryMiB/1024)))
}

// HelloOutcome is the result of a hello: the answer for the agent server, and
// what the hello changed, for the caller to set sandbox states from and to
// announce.
type HelloOutcome struct {
	Response agentwire.HelloResponse
	Changes  db.AgentHelloResult
}

// ApplyHello records a hello of the agent server of a sandbox. maxParallel is
// the cap on parallel turns the answer states (see [MaxParallelFor]); it must
// be at least 1. See [Store.ApplyAgentHello] for what it changes.
func (s *Service) ApplyHello(ctx context.Context, owner uuid.UUID, sandboxID string, req *agentwire.HelloRequest, maxParallel int) (HelloOutcome, error) {
	if err := req.Validate(); err != nil {
		return HelloOutcome{}, err
	}
	maxParallel = max(maxParallel, 1)
	changes, err := s.store.ApplyAgentHello(ctx, owner, sandboxID, req, s.now())
	if err != nil {
		return HelloOutcome{}, err
	}
	s.logger.DebugContext(ctx, "agents: hello applied", "sandbox", sandboxID, "first", changes.First,
		"new_boot", changes.NewBoot, "interrupted_runs", len(changes.InterruptedRuns),
		"failed_commands", len(changes.FailedCommands), "conversations_created", len(changes.CreatedConversations))
	return HelloOutcome{
		Response: agentwire.HelloResponse{
			OK:          true,
			Type:        agentwire.TypeAgentHello,
			SandboxID:   sandboxID,
			AckedSeq:    changes.AckedSeq,
			MaxParallel: maxParallel,
		},
		Changes: changes,
	}, nil
}

// EventsOutcome is the result of an events batch: the answer for the agent
// server, and what the batch changed.
type EventsOutcome struct {
	Response agentwire.EventsResponse
	Changes  db.AgentEventsResult
}

// ApplyEvents applies a batch of the agent server of a sandbox. See
// [Store.ApplyAgentEvents] for the rules; a batch with a stale boot id is
// [ErrStaleBoot].
func (s *Service) ApplyEvents(ctx context.Context, owner uuid.UUID, sandboxID string, req *agentwire.EventsRequest) (EventsOutcome, error) {
	if err := req.Validate(); err != nil {
		return EventsOutcome{}, err
	}
	changes, err := s.store.ApplyAgentEvents(ctx, owner, sandboxID, req, s.now())
	if err != nil {
		return EventsOutcome{}, err
	}
	if len(changes.Ignored) > 0 {
		reasons := make(map[string]int, len(changes.Ignored))
		for _, it := range changes.Ignored {
			reasons[it.Reason]++
		}
		// Reasons and counts only: never a value of an item.
		s.logger.DebugContext(ctx, "agents: items ignored", "sandbox", sandboxID,
			"ignored", len(changes.Ignored), "reasons", reasons)
	}
	return EventsOutcome{
		Response: agentwire.EventsResponse{OK: true, Type: agentwire.TypeAgentEvents, AckedSeq: changes.AckedSeq},
		Changes:  changes,
	}, nil
}
