package api

// Memory snapshot extension: GET and DELETE /api/bbraft/sandboxes/{id}/memory.
// Nothing here ever carries the snapshot's key, its sealed form, the node's key
// id or the node id.

import (
	"context"
	"net/http"
	"slices"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TypeSandboxMemory is the type of the memory answers.
const TypeSandboxMemory = "sandbox.memory"

// MemorySnapshot is a sandbox's snapshot row on the wire. SizeBytes and
// KeptAt are null until the node kept it.
type MemorySnapshot struct {
	MemoryID  string     `json:"memoryId"`
	State     string     `json:"state"`
	SizeBytes *int64     `json:"sizeBytes"`
	CreatedAt time.Time  `json:"createdAt"`
	KeptAt    *time.Time `json:"keptAt"`
	ExpiresAt time.Time  `json:"expiresAt"`
}

// MemoryResume says how the sandbox's last resume started: "memory" or "disk".
type MemoryResume struct {
	RestoredFrom string `json:"restoredFrom"`
}

// MemoryRefusal is the last reason a snapshot was not kept or not used.
type MemoryRefusal struct {
	Reason string     `json:"reason"`
	During string     `json:"during"`
	At     *time.Time `json:"at"`
}

// SuspendedCommand is an open command of a suspended sandbox: it shows as
// running in the v1 history. Command is the recorded text the history shows,
// never the environment.
type SuspendedCommand struct {
	CommandID string    `json:"commandId"`
	Command   string    `json:"command"`
	StartedAt time.Time `json:"startedAt"`
}

// SandboxMemoryResponse is the answer of GET and DELETE .../memory. Every
// member is always present; SuspendedCommands is always an array: the open
// commands of the sandbox while it has a snapshot, empty otherwise. Those that
// began while only the sandbox's creator could use it show to the creator alone.
type SandboxMemoryResponse struct {
	SuccessBase
	SandboxID         string             `json:"sandboxId"`
	Memory            *MemorySnapshot    `json:"memory"`
	LastResume        *MemoryResume      `json:"lastResume"`
	Refused           *MemoryRefusal     `json:"refused"`
	SuspendedCommands []SuspendedCommand `json:"suspendedCommands"`
}

// newSandboxMemoryResponse converts the store's view.
func newSandboxMemoryResponse(sandboxID string, v db.SandboxMemory) SandboxMemoryResponse {
	out := SandboxMemoryResponse{
		SuccessBase:       success(TypeSandboxMemory),
		SandboxID:         sandboxID,
		SuspendedCommands: []SuspendedCommand{},
	}
	if m := v.Snapshot; m != nil {
		out.Memory = &MemorySnapshot{
			MemoryID: m.MemoryID, State: string(m.State), SizeBytes: m.SizeBytes,
			CreatedAt: m.CreatedAt.UTC(), ExpiresAt: m.ExpiresAt.UTC(),
		}
		if m.KeptAt != nil {
			out.Memory.KeptAt = new(m.KeptAt.UTC())
		}
	}
	for _, c := range v.SuspendedCommands {
		out.SuspendedCommands = append(out.SuspendedCommands, SuspendedCommand{
			CommandID: c.CommandID, Command: c.Command, StartedAt: c.StartedAt.UTC(),
		})
	}
	if v.RestoredFrom != "" {
		out.LastResume = &MemoryResume{RestoredFrom: v.RestoredFrom}
	}
	if v.Refused != "" {
		out.Refused = &MemoryRefusal{Reason: v.Refused, During: v.RefusedDuring}
		if v.RefusedAt != nil {
			out.Refused.At = new(v.RefusedAt.UTC())
		}
	}
	return out
}

// getSandboxMemory serves GET /api/bbraft/sandboxes/{sandboxId}/memory.
func (h *lifecycleHandlers) getSandboxMemory(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	h.memoryAnswer(w, r, h.store.SandboxMemory, "read sandbox memory")
}

// deleteSandboxMemory serves DELETE /api/bbraft/sandboxes/{sandboxId}/memory:
// the snapshot is erased in any state (a resuming one too: the node erases its
// file at that StartVM anyway); no snapshot is 200 as well.
func (h *lifecycleHandlers) deleteSandboxMemory(w http.ResponseWriter, r *http.Request) {
	h.memoryAnswer(w, r, h.store.EraseSandboxMemory, "erase sandbox memory")
}

// memoryAnswer runs one memory operation and writes its 200 or its error.
func (h *lifecycleHandlers) memoryAnswer(w http.ResponseWriter, r *http.Request, op func(ctx context.Context, owner uuid.UUID, sandboxID string) (db.SandboxMemory, error), name string) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	sandboxID := r.PathValue(ParamSandboxID)
	if sandboxID == "" {
		apierr.WriteError(w, r, coreNotFound())
		return
	}
	view, err := op(r.Context(), owner, sandboxID)
	if err != nil {
		if r.Context().Err() != nil {
			return
		}
		if db.IsLockTimeout(err) {
			apierr.WriteError(w, r, sandboxBusy(r.Context(), h.logger, name))
			return
		}
		if apiErr := stopReadFailure(r.Context(), h.logger, err); apiErr != nil {
			apierr.WriteError(w, r, apiErr)
		}
		return
	}
	if !readsPrivate(r.Context()) {
		view.SuspendedCommands = slices.DeleteFunc(view.SuspendedCommands, func(c db.SuspendedCommand) bool { return c.Private })
	}
	apierr.Write(w, http.StatusOK, TypeSandboxMemory, newSandboxMemoryResponse(sandboxID, view))
}
