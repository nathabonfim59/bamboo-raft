package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// PathSnapshot is one snapshot generation (DELETE: deleteSnapshot); its
// path parameter is [ParamSnapshotID].
const PathSnapshot = "/api/v1/snapshots/{snapshotId}"

// TypeSnapshotDeleting is the envelope type of an accepted snapshot
// deletion, one operation or a list of them.
const TypeSnapshotDeleting = "snapshot.deleting"

// DeletionOperationListResponse is the 202 envelope of DELETE
// /api/v1/sandboxes/{sandboxId}/snapshots: one operation per snapshot.
type DeletionOperationListResponse struct {
	SuccessBase
	Operations []DeletionOperation `json:"operations"`
}

// SnapshotDeletionStore accepts snapshot deletions; *db.Store implements it.
type SnapshotDeletionStore interface {
	AcceptSnapshotDeletion(ctx context.Context, owner, generationID uuid.UUID, reason db.DeletionReason) (db.DeletionOperation, error)
	AcceptSandboxSnapshotsDeletion(ctx context.Context, owner uuid.UUID, sandboxID string, reason db.DeletionReason) ([]db.DeletionOperation, error)
}

var _ SnapshotDeletionStore = (*db.Store)(nil)

// SnapshotDeletionOptions configures the snapshot deletion handlers. Store is
// required; a nil Logger discards failures.
type SnapshotDeletionOptions struct {
	Store  SnapshotDeletionStore
	Logger *slog.Logger
}

// SnapshotDeletionHandlers serves DELETE /api/v1/snapshots/{snapshotId} and
// DELETE /api/v1/sandboxes/{sandboxId}/snapshots.
type SnapshotDeletionHandlers struct {
	core *coreHandlers
	del  SnapshotDeletionStore
}

// NewSnapshotDeletionHandlers builds the handlers without registering them.
func NewSnapshotDeletionHandlers(options SnapshotDeletionOptions) (*SnapshotDeletionHandlers, error) {
	if options.Store == nil {
		return nil, errors.New("api: snapshot deletion handlers need a store")
	}
	logger := options.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &SnapshotDeletionHandlers{core: &coreHandlers{logger: logger}, del: options.Store}, nil
}

// RegisterSnapshotDeletions adds both routes to mux. The server owns the
// middleware stack (bearer).
func RegisterSnapshotDeletions(mux authz.Mux, h *SnapshotDeletionHandlers) {
	mux.HandleFunc("DELETE "+PathSnapshot, h.deleteSnapshot)
	mux.HandleFunc("DELETE "+PathSandboxSnapshots, h.deleteSandboxSnapshots)
}

// confirmFailure is the 409 of a missing or wrong confirmation header,
// checked before the target is looked up.
func confirmFailure(r *http.Request, target, what string) *apierr.Error {
	err := RequireConfirmDelete(r, target)
	if err == nil {
		return nil
	}
	message := "deletion confirmation is required"
	if confirmErr, ok := errors.AsType[*ConfirmDeleteError](err); ok && confirmErr.Reason == ConfirmDeleteMismatch {
		message = "deletion confirmation does not match the " + what + " id"
	}
	return coreConflict(message)
}

// deleteSnapshot serves DELETE /api/v1/snapshots/{snapshotId}: the exact
// confirmation header first (409), then the owner's completed snapshot
// (404 for an unknown, foreign or purged one). The snapshot is hidden from
// lists, restores and forks at once; its data goes in the background once
// nothing reads it. A repeated request answers the same operation.
func (h *SnapshotDeletionHandlers) deleteSnapshot(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	raw := r.PathValue(ParamSnapshotID)
	if raw == "" {
		apierr.WriteError(w, r, coreNotFound())
		return
	}
	if apiErr := confirmFailure(r, raw, "snapshot"); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	id, err := uuid.Parse(raw)
	if err != nil || id == uuid.Nil() {
		apierr.WriteError(w, r, coreNotFound())
		return
	}
	op, err := h.del.AcceptSnapshotDeletion(r.Context(), owner, id, db.DeletionExplicit)
	if err != nil {
		h.fail(w, r, "delete snapshot", err)
		return
	}
	apierr.Write(w, http.StatusAccepted, TypeSnapshotDeleting,
		DeletionOperationResponse{SuccessBase: success(TypeSnapshotDeleting), Operation: deletionOperationFromRow(op)})
}

// deleteSandboxSnapshots serves DELETE /api/v1/sandboxes/{sandboxId}/snapshots:
// the confirmation header must equal the sandbox id; every completed snapshot
// of the owner's live sandbox is deleted, one operation each (an empty list
// when it has none). The sandbox and its saved snapshots stay.
func (h *SnapshotDeletionHandlers) deleteSandboxSnapshots(w http.ResponseWriter, r *http.Request) {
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
	if apiErr := confirmFailure(r, sandboxID, "sandbox"); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	ops, err := h.del.AcceptSandboxSnapshotsDeletion(r.Context(), owner, sandboxID, db.DeletionExplicit)
	if err != nil {
		h.fail(w, r, "delete sandbox snapshots", err)
		return
	}
	out := DeletionOperationListResponse{SuccessBase: success(TypeSnapshotDeleting), Operations: make([]DeletionOperation, 0, len(ops))}
	for _, op := range ops {
		out.Operations = append(out.Operations, deletionOperationFromRow(op))
	}
	apierr.Write(w, http.StatusAccepted, TypeSnapshotDeleting, out)
}

// fail maps an acceptance failure: a lock wait that ran out is the busy 503
// (nothing changed), a missing row 404, anything else 500.
func (h *SnapshotDeletionHandlers) fail(w http.ResponseWriter, r *http.Request, operation string, err error) {
	if db.IsLockTimeout(err) && r.Context().Err() == nil {
		apierr.WriteError(w, r, sandboxBusy(r.Context(), h.core.logger, operation))
		return
	}
	if apiErr := h.core.storeFailure(r.Context(), operation, err); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
	}
}
