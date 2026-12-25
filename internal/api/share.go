package api

import (
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// Success envelope discriminators of share and unshare.
const (
	// TypeSandboxShared is the type of the share's answer.
	TypeSandboxShared = "sandbox.shared"
	// TypeSandboxUnshared is the type of the unshare's answer.
	TypeSandboxUnshared = "sandbox.unshared"
)

// ShareResponse is the 200 envelope of POST /api/v1/sandboxes/{sandboxId}/share.
type ShareResponse struct {
	SuccessBase
	Sandbox Sandbox `json:"sandbox"`
	// RestartRequired: what runs in the sandbox still has its creator's logins,
	// so the organization can only view it until it is stopped and resumed.
	RestartRequired bool   `json:"restartRequired"`
	Message         string `json:"message"`
}

// UnshareResponse is the 200 envelope of POST
// /api/v1/sandboxes/{sandboxId}/unshare.
type UnshareResponse struct {
	SuccessBase
	Sandbox Sandbox `json:"sandbox"`
	Message string  `json:"message"`
}

// ShareOptionsRequest is the optional body of POST
// /api/bbraft/sandboxes/{sandboxId}/share.
type ShareOptionsRequest struct {
	// Wipe makes the next start wipe the logins it finds, also when the server
	// delivered none: it does not know of those the creator typed in.
	Wipe bool `json:"wipe,omitzero"`
}

// ShareStore is the persistence of share and unshare. [*db.Store] implements it.
type ShareStore interface {
	StopReader
	ShareSandbox(ctx context.Context, owner uuid.UUID, sandboxID string, wipe bool) (db.ShareResult, error)
	UnshareSandbox(ctx context.Context, owner uuid.UUID, sandboxID string) (db.Sandbox, error)
}

var _ ShareStore = (*db.Store)(nil)

type shareHandlers struct {
	store  ShareStore
	logger *slog.Logger
}

// NewShareHandlers returns the share and unshare routes for [Register]. That only
// the sandbox's creator calls them is the access step's check. A nil logger
// discards failures.
func NewShareHandlers(store ShareStore, logger *slog.Logger) (Handlers, error) {
	if store == nil {
		return Handlers{}, errors.New("api: share handlers need a store")
	}
	h := &shareHandlers{store: store, logger: cmpLogger(logger)}
	return Handlers{ShareSandbox: h.shareV1, ShareSandboxOptions: h.shareOptions, UnshareSandbox: h.unshare}, nil
}

// shareV1 serves POST /api/v1/sandboxes/{sandboxId}/share.
func (h *shareHandlers) shareV1(w http.ResponseWriter, r *http.Request) {
	h.share(w, r, false)
}

// shareOptions serves POST /api/bbraft/sandboxes/{sandboxId}/share: the v1 share
// with the options it has no place for, and its answer.
func (h *shareHandlers) shareOptions(w http.ResponseWriter, r *http.Request) {
	var request ShareOptionsRequest
	raw, present, apiErr := lifecycleReadBody(r)
	if apiErr == nil && present {
		if err := json.Unmarshal(raw, &request, json.RejectUnknownMembers(true)); err != nil {
			apiErr = coreInvalidJSON("the body may only have wipe, a boolean")
		}
	}
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	h.share(w, r, request.Wipe)
}

// share is both shares: one code, so the two answers can't differ.
func (h *shareHandlers) share(w http.ResponseWriter, r *http.Request, wipe bool) {
	owner, sandboxID, ok := shareTarget(w, r)
	if !ok {
		return
	}
	result, err := h.store.ShareSandbox(r.Context(), owner, sandboxID, wipe)
	view, ok := h.view(w, r, owner, result.Sandbox, err, "share sandbox")
	if !ok {
		return
	}
	message := "Every member of the organization can use the sandbox. This share wiped no logins: they can read any login that you typed in by hand. " +
		"To wipe the usual places, share it again with the wipe option (bbraft share ID --wipe), then stop and resume it."
	switch {
	case result.RestartRequired:
		message = "The sandbox still holds your logins. Stop and resume it: they are wiped, and then every member of the organization can use it. Until then its visibility reads private."
	case result.Sandbox.WipePending:
		message = "The sandbox's next start wipes your logins. From then on every member of the organization can use it. Until then its visibility reads private."
	}
	apierr.Write(w, http.StatusOK, TypeSandboxShared, ShareResponse{
		SuccessBase: success(TypeSandboxShared), Sandbox: view, RestartRequired: result.RestartRequired, Message: message,
	})
}

// unshare serves POST /api/v1/sandboxes/{sandboxId}/unshare.
func (h *shareHandlers) unshare(w http.ResponseWriter, r *http.Request) {
	owner, sandboxID, ok := shareTarget(w, r)
	if !ok {
		return
	}
	row, err := h.store.UnshareSandbox(r.Context(), owner, sandboxID)
	view, ok := h.view(w, r, owner, row, err, "unshare sandbox")
	if !ok {
		return
	}
	apierr.Write(w, http.StatusOK, TypeSandboxUnshared, UnshareResponse{
		SuccessBase: success(TypeSandboxUnshared), Sandbox: view, Message: "Only you can use the sandbox now.",
	})
}

// shareTarget reads whose sandbox the request is about; false means that the
// error is written.
func shareTarget(w http.ResponseWriter, r *http.Request) (uuid.UUID, string, bool) {
	owner, apiErr := coreOwner(r)
	sandboxID := r.PathValue(ParamSandboxID)
	if apiErr == nil && sandboxID == "" {
		apiErr = coreNotFound()
	}
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return uuid.UUID{}, "", false
	}
	return owner, sandboxID, true
}

// view is the sandbox after a change that ended with err; false means that the
// answer is written, or that nobody waits for one.
func (h *shareHandlers) view(w http.ResponseWriter, r *http.Request, owner uuid.UUID, row db.Sandbox, err error, operation string) (Sandbox, bool) {
	var view Sandbox
	if err == nil {
		view, err = sandboxView(r.Context(), h.store, owner, row)
	}
	if err != nil {
		if apiErr := h.failure(r.Context(), err, operation); apiErr != nil {
			apierr.WriteError(w, r, apiErr)
		}
		return Sandbox{}, false
	}
	newDesktopFeatureProbe(h.store, h.logger).mark(r.Context(), &view, row)
	views := []Sandbox{view}
	labelAccepted(r.Context(), h.store, h.logger, owner, views, []db.Sandbox{row})
	return views[0], true
}

func (h *shareHandlers) failure(ctx context.Context, err error, operation string) *apierr.Error {
	switch {
	case ctx.Err() != nil:
		return nil
	case db.IsLockTimeout(err):
		return sandboxBusy(ctx, h.logger, operation)
	case errors.Is(err, db.ErrNotFound):
		return coreNotFound()
	case errors.Is(err, db.ErrNotOrgSandbox):
		return apierr.New(http.StatusBadRequest, apierr.CodeNotOrgSandbox, "only a sandbox of an organization can be shared or made private")
	}
	return lifecycleInternal(ctx, h.logger, operation, err)
}
