package api

// The process list (operation processes): the processes of a sandbox. A running
// sandbox answers from the guest now (live: true); every other one, and a
// running one that cannot answer (the node has no such feature, the guest is
// too old, nobody answers in time), from the last sample the poller kept
// (live: false, at most 7 days old, the 12 busiest, without the fields only a
// live list has). A sandbox with monitoring off answers 409 monitoring_off
// before anything is read. Nothing is stored here. Command lines can hold
// secrets: they are in the answer and nowhere else, never in a log or an error.

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"regexp"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/procsample"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// PathSandboxProcesses is the route of the process list.
const PathSandboxProcesses = "/api/v1/sandboxes/{sandboxId}/processes"

// TypeProcessList is the type of the process list envelope.
const TypeProcessList = "process.list"

// DefaultProcessesLiveTimeout is how long the live read may take before the
// answer falls back to the last sample.
const DefaultProcessesLiveTimeout = 10 * time.Second

// bytesPerMB is the size of the megabyte of memoryMB: 1024 * 1024 bytes (a MiB),
// as the machine types and free -m count.
const bytesPerMB = 1 << 20

var processCommandIDPattern = regexp.MustCompile(`^cmd_[23456789abcdefghjkmnpqrstuvwxyz]{12}$`)

// SandboxProcess is one process of the list. The fields the stored list does
// not have are absent there: ParentPID, User, StartedAt, and CommandID (a live
// list has it as null when the process holds no history record).
type SandboxProcess struct {
	PID        int32      `json:"pid"`
	ParentPID  *int32     `json:"parentPid,omitzero"`
	User       *string    `json:"user,omitzero"`
	CPUPercent float64    `json:"cpuPercent"`
	MemoryMB   float64    `json:"memoryMB"`
	StartedAt  *time.Time `json:"startedAt,omitzero"`
	Command    string     `json:"command"`
	// CommandID is the history record holding the process's output.
	CommandID Optional[string] `json:"commandId,omitzero"`
}

// ProcessListResponse is the 200 envelope of the process list.
type ProcessListResponse struct {
	SuccessBase
	// Live is true when the list was read from the running sandbox now.
	Live bool `json:"live"`
	// SampledAt is when the list was taken; null when there is no sample.
	SampledAt *time.Time `json:"sampledAt"`
	// Total is the number of processes on the sandbox; the list holds at most
	// 500 (live) or 12 (stored), busiest first.
	Total     int              `json:"total"`
	Processes []SandboxProcess `json:"processes"`
}

// ProcessesStore is the part of the database the process list uses.
type ProcessesStore interface {
	// SandboxMonitoring answers db.ErrNotFound for an unknown, foreign or
	// deleted sandbox.
	SandboxMonitoring(ctx context.Context, owner uuid.UUID, sandboxID string) (bool, error)
	// LastProcessSample answers db.ErrNotFound for no sample or one taken
	// before notBefore.
	LastProcessSample(ctx context.Context, owner uuid.UUID, sandboxID string, notBefore time.Time) (db.ProcessSample, error)
	// CommandIDsOf returns which of the ids are history records of the sandbox.
	CommandIDsOf(ctx context.Context, owner uuid.UUID, sandboxID string, commandIDs []string) (map[string]struct{}, error)
}

var _ ProcessesStore = (*db.Store)(nil)

// ProcessesOptions are the dependencies of the process list handler.
type ProcessesOptions struct {
	// Store is required.
	Store ProcessesStore
	// Lookup resolves the owner-scoped sandbox: its state and node. Required.
	Lookup CommandTargetLookup
	// Clients returns a client for a node. Required.
	Clients NodeClientFactory
	// Logger receives operational failures, never a command line. Nil discards.
	Logger *slog.Logger
	// LiveTimeout bounds the live read; zero means
	// [DefaultProcessesLiveTimeout].
	LiveTimeout time.Duration
	// Now replaces time.Now. A test seam.
	Now func() time.Time
}

type processesHandler struct {
	store   ProcessesStore
	lookup  CommandTargetLookup
	clients NodeClientFactory
	logger  *slog.Logger
	timeout time.Duration
	now     func() time.Time
}

// NewProcessesHandler returns the handler of [PathSandboxProcesses].
func NewProcessesHandler(opts ProcessesOptions) (http.HandlerFunc, error) {
	if opts.Store == nil || opts.Lookup == nil || opts.Clients == nil {
		return nil, errors.New("api: the process list needs a store, a lookup and clients")
	}
	h := &processesHandler{
		store: opts.Store, lookup: opts.Lookup, clients: opts.Clients, logger: opts.Logger,
		timeout: opts.LiveTimeout, now: opts.Now,
	}
	if h.logger == nil {
		h.logger = slog.New(slog.DiscardHandler)
	}
	if h.timeout <= 0 {
		h.timeout = DefaultProcessesLiveTimeout
	}
	if h.now == nil {
		h.now = time.Now
	}
	return h.serve, nil
}

// RegisterProcesses adds the process list route to mux. A nil handler leaves it
// unregistered.
func RegisterProcesses(mux authz.Mux, h http.HandlerFunc) {
	if h != nil {
		mux.HandleFunc("GET "+PathSandboxProcesses, h)
	}
}

func (h *processesHandler) serve(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	identity, has := auth.IdentityFrom(r.Context())
	if !has || identity.Owner == "" {
		apierr.WriteError(w, r, apierr.New(http.StatusUnauthorized, apierr.CodeUnauthorized, "unauthorized"))
		return
	}
	owner, err := uuid.Parse(identity.Owner)
	if err != nil || owner == uuid.Nil() {
		apierr.WriteError(w, r, apierr.New(http.StatusUnauthorized, apierr.CodeUnauthorized, "unauthorized"))
		return
	}
	sandboxID := r.PathValue(ParamSandboxID)
	if !historyIDPattern.MatchString(sandboxID) {
		apierr.WriteError(w, r, commandNotFound()) // as an unknown id; nothing is looked up
		return
	}

	// 404 and 409 come before anything else is read.
	on, err := h.store.SandboxMonitoring(r.Context(), owner, sandboxID)
	switch {
	case errors.Is(err, db.ErrNotFound):
		apierr.WriteError(w, r, commandNotFound())
		return
	case err != nil:
		h.fail(w, r, "monitoring", err)
		return
	case !on:
		apierr.WriteError(w, r, apierr.New(http.StatusConflict, apierr.CodeMonitoringOff,
			"monitoring is off for this sandbox").Retryable(false))
		return
	}
	target, err := h.lookup.TargetLookup(r.Context(), identity.Owner, sandboxID)
	switch {
	case errors.Is(err, ErrCommandTargetNotFound):
		apierr.WriteError(w, r, commandNotFound())
		return
	case err != nil:
		h.fail(w, r, "target", err)
		return
	}

	if sandboxIsUp(target.State) && target.NodeID != "" {
		if live, ok := h.live(r.Context(), owner, sandboxID, target.NodeID); ok {
			apierr.Write(w, http.StatusOK, TypeProcessList, live)
			return
		}
		if r.Context().Err() != nil {
			return
		}
	}
	stored, err := h.stored(r.Context(), owner, sandboxID)
	if err != nil {
		h.fail(w, r, "sample", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeProcessList, stored)
}

// sandboxIsUp reports whether the state has a VM that can be asked.
func sandboxIsUp(state SandboxState) bool {
	return state == StateReady || state == StateIdle || state == StateRunning
}

// fail answers an internal fault (or nothing, when the client went away).
func (h *processesHandler) fail(w http.ResponseWriter, r *http.Request, step string, err error) {
	if r.Context().Err() != nil {
		return
	}
	h.logger.ErrorContext(r.Context(), "api: process list failed", "step", step, "error", commandErrorName(err))
	apierr.WriteError(w, r, commandInternal())
}

// live reads the processes from the guest. It reports false, and the caller
// answers from the last sample, when the node or the guest cannot: no client,
// an old node or guest, a VM that is not ready, a timeout.
func (h *processesHandler) live(ctx context.Context, owner uuid.UUID, sandboxID, nodeID string) (ProcessListResponse, bool) {
	client, closeClient, err := h.clients(nodeID)
	if err != nil || client == nil {
		h.logger.DebugContext(ctx, "api: process list has no node client", "node_id", nodeID)
		return ProcessListResponse{}, false
	}
	if closeClient != nil {
		defer func() { _ = closeClient() }()
	}
	callCtx, cancel := context.WithTimeout(ctx, h.timeout)
	defer cancel()
	list, err := client.ListProcesses(callCtx, &nodev1.ListProcessesRequest{
		SandboxId: sandboxID, Limit: procsample.MaxLiveProcesses,
	})
	if err != nil || list == nil {
		if err != nil {
			h.logger.DebugContext(ctx, "api: live process list failed", "node_id", nodeID, "error", commandErrorName(err))
		}
		return ProcessListResponse{}, false
	}

	now := h.now()
	in := list.GetProcesses()
	in = in[:min(len(in), procsample.MaxLiveProcesses)]
	out := make([]SandboxProcess, 0, len(in))
	var wanted []string
	for _, p := range in {
		if p.GetPid() <= 0 {
			continue
		}
		wire := SandboxProcess{
			PID:        p.GetPid(),
			CPUPercent: procsample.Number(p.GetCpuPercent(), procsample.CPULimitMax),
			MemoryMB:   float64(procsample.Bytes(p.GetMemoryBytes())) / bytesPerMB,
			Command:    procsample.Text(p.GetCommand(), procsample.LiveCommandChars),
			User:       new(procsample.Text(p.GetUser(), procsample.MaxUserChars)),
			CommandID:  Null[string](),
		}
		if p.GetParentPid() >= 0 {
			wire.ParentPID = new(p.GetParentPid())
		}
		if started := time.UnixMilli(p.GetStartedAtUnixMs()).UTC(); p.GetStartedAtUnixMs() > 0 && !started.After(now.Add(time.Minute)) {
			wire.StartedAt = &started
		}
		if id := p.GetCommandId(); processCommandIDPattern.MatchString(id) {
			wanted = append(wanted, id)
			wire.CommandID = Some(id)
		}
		out = append(out, wire)
	}
	// One query says which of the ids the node gave are records of this
	// sandbox; the others, and all of them when the query fails, are null.
	if len(wanted) > 0 {
		known, err := h.store.CommandIDsOf(ctx, owner, sandboxID, wanted)
		if err != nil {
			h.logger.WarnContext(ctx, "api: process list could not check command ids", "error", commandErrorName(err))
			known = nil
		}
		for i := range out {
			if out[i].CommandID.Value == nil {
				continue
			}
			if _, ok := known[*out[i].CommandID.Value]; !ok {
				out[i].CommandID = Null[string]()
			}
		}
	}
	sampledAt := time.UnixMilli(list.GetSampledAtUnixMs()).UTC()
	if list.GetSampledAtUnixMs() <= 0 || sampledAt.After(now.Add(time.Minute)) {
		sampledAt = now.UTC()
	}
	return ProcessListResponse{
		SuccessBase: success(TypeProcessList),
		Live:        true,
		SampledAt:   &sampledAt,
		Total:       int(max(min(list.GetTotal(), 1<<22), uint32(len(out)))),
		Processes:   out,
	}, true
}

// stored answers from the last sample. No sample, or one older than 7 days (it
// may not have been deleted yet), is an empty list.
func (h *processesHandler) stored(ctx context.Context, owner uuid.UUID, sandboxID string) (ProcessListResponse, error) {
	empty := ProcessListResponse{SuccessBase: success(TypeProcessList), Processes: []SandboxProcess{}}
	sample, err := h.store.LastProcessSample(ctx, owner, sandboxID, h.now().Add(-db.ProcessSampleKeep))
	if errors.Is(err, db.ErrNotFound) {
		return empty, nil
	}
	if err != nil {
		return ProcessListResponse{}, err
	}
	out := make([]SandboxProcess, 0, len(sample.Processes))
	for _, p := range sample.Processes[:min(len(sample.Processes), procsample.MaxProcesses)] {
		out = append(out, SandboxProcess{
			PID:        p.PID,
			CPUPercent: procsample.Number(p.CPUPercent, procsample.CPULimitMax),
			MemoryMB:   float64(max(p.MemoryBytes, 0)) / bytesPerMB,
			Command:    procsample.Text(p.Command, procsample.StoredCommandChars),
		})
	}
	at := sample.SampledAt.UTC()
	return ProcessListResponse{
		SuccessBase: success(TypeProcessList),
		SampledAt:   &at,
		Total:       max(sample.ProcessesTotal, len(out)),
		Processes:   out,
	}, nil
}
