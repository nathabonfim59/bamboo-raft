package api

// The account's data retention (/api/v1/account/data-retention): zero data
// retention (a sandbox that stops is deleted; no snapshot is saved), and the
// account-wide snapshots-off and monitoring-off defaults. The store decides
// under locks (internal/db/account_retention*.go); these handlers parse, ask
// for the exact confirmation phrase, and answer. Every answer is no-store.

import (
	"context"
	"crypto/subtle"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// PathDataRetention is the route of the account's retention settings.
const PathDataRetention = "/api/v1/account/data-retention"

// Data retention response types.
const (
	TypeDataRetentionInfo    = "data_retention.info"
	TypeDataRetentionUpdated = "data_retention.updated"
)

// DataRetentionConfirmation is the phrase that enabling zero data retention
// must carry, compared byte for byte.
const DataRetentionConfirmation = "delete archived sandbox data"

// dataRetentionQueueBudget is how many archived sandboxes and saved snapshots
// one enabling deletes before it answers; the sweep takes the rest.
const dataRetentionQueueBudget = 1000

// dataRetentionQueueTimeout bounds the pass of one enabling; the sweep takes
// what it did not reach.
const dataRetentionQueueTimeout = 30 * time.Second

// DataRetentionStore is what the routes need of the database. *db.Store
// implements it.
type DataRetentionStore interface {
	AccountRetention(ctx context.Context, owner uuid.UUID) (db.AccountRetention, error)
	SetRetention(ctx context.Context, owner uuid.UUID, setting db.RetentionSetting, on bool) (db.AccountRetention, error)
	QueueZDR(ctx context.Context, owner uuid.UUID, budget int) (db.ZDRQueue, error)
	RetentionImpact(ctx context.Context, owner uuid.UUID) (db.RetentionImpact, error)
	ZDROperations(ctx context.Context, owner uuid.UUID, scope db.SandboxScope, after *db.ZDRCursor, limit int) ([]db.DeletionOperation, *db.ZDRCursor, error)
}

var _ DataRetentionStore = (*db.Store)(nil)

// DataRetentionOptions configures the handlers.
type DataRetentionOptions struct {
	// Store is required.
	Store DataRetentionStore
	// Logger receives failures and the audit records. Nil discards them.
	Logger *slog.Logger
}

// DataRetentionHandlers serves the retention routes.
type DataRetentionHandlers struct {
	store  DataRetentionStore
	logger *slog.Logger
}

// NewDataRetentionHandlers validates options. Register the routes with
// [RegisterDataRetention].
func NewDataRetentionHandlers(options DataRetentionOptions) (*DataRetentionHandlers, error) {
	if options.Store == nil {
		return nil, errors.New("api: data retention needs a store")
	}
	logger := options.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &DataRetentionHandlers{store: options.Store, logger: logger}, nil
}

// RegisterDataRetention adds the v1 routes and the two extensions to mux; the
// server owns the middleware stack.
func RegisterDataRetention(mux authz.Mux, h *DataRetentionHandlers) {
	mux.HandleFunc("GET "+PathDataRetention, h.get)
	mux.HandleFunc("PATCH "+PathDataRetention, h.patch)
	mux.HandleFunc("GET "+PathDataRetentionImpact, h.impact)
	mux.HandleFunc("GET "+PathDataRetentionOperations, h.operations)
}

// DataRetentionResponse answers GET and PATCH. QueuedSandboxes and
// AcceptedDeletionOperationsIrreversible are set on updates only.
type DataRetentionResponse struct {
	SuccessBase
	Enabled         bool       `json:"enabled"`
	EnabledAt       *time.Time `json:"enabledAt"`
	SnapshotsOff    bool       `json:"snapshotsOff"`
	SnapshotsOffAt  *time.Time `json:"snapshotsOffAt"`
	MonitoringOff   bool       `json:"monitoringOff"`
	MonitoringOffAt *time.Time `json:"monitoringOffAt"`

	QueuedSandboxes                        *int  `json:"queuedSandboxes,omitzero"`
	AcceptedDeletionOperationsIrreversible *bool `json:"acceptedDeletionOperationsIrreversible,omitzero"`
}

func dataRetentionResponse(typ string, r db.AccountRetention) DataRetentionResponse {
	return DataRetentionResponse{
		SuccessBase:     success(typ),
		Enabled:         r.ZDR(),
		EnabledAt:       utcPtr(r.ZDREnabledAt),
		SnapshotsOff:    r.SnapshotsOff(),
		SnapshotsOffAt:  utcPtr(r.SnapshotsOffAt),
		MonitoringOff:   r.MonitoringOff(),
		MonitoringOffAt: utcPtr(r.MonitoringOffAt),
	}
}

func utcPtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	return new(t.UTC())
}

// retentionOwner reads the owner and refuses a call from inside a sandbox:
// only an API key may change what the account keeps.
func retentionOwner(r *http.Request) (uuid.UUID, *apierr.Error) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		return uuid.Nil(), apiErr
	}
	if identity, ok := auth.IdentityFrom(r.Context()); ok && identity.KeyID == GuestCallKeyID {
		return uuid.Nil(), apierr.New(http.StatusForbidden, apierr.CodeForbidden, "not allowed from inside a sandbox")
	}
	return owner, nil
}

// get serves GET /api/v1/account/data-retention.
func (h *DataRetentionHandlers) get(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	owner, apiErr := retentionOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	policy, err := h.store.AccountRetention(r.Context(), owner)
	if err != nil {
		h.fail(w, r, "get data retention", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeDataRetentionInfo, dataRetentionResponse(TypeDataRetentionInfo, policy))
}

// retentionChange is one parsed PATCH.
type retentionChange struct {
	setting db.RetentionSetting
	on      bool
}

// retentionBody holds the members of a PATCH body, undecoded so that absent and
// null differ.
type retentionBody struct {
	Enabled       jsontext.Value `json:"enabled,omitzero"`
	SnapshotsOff  jsontext.Value `json:"snapshotsOff,omitzero"`
	MonitoringOff jsontext.Value `json:"monitoringOff,omitzero"`
	Confirmation  jsontext.Value `json:"confirmation,omitzero"`
}

// parseRetention reads a PATCH body: exactly one setting, strict JSON. A shape
// error is 400 invalid_json. A missing, wrong or padded confirmation phrase is
// 409 conflict; the phrase is never echoed.
func parseRetention(r *http.Request) (retentionChange, *apierr.Error) {
	raw, present, apiErr := lifecycleReadBody(r)
	if apiErr != nil {
		return retentionChange{}, apiErr
	}
	if !present {
		return retentionChange{}, coreInvalidJSON("request body must be a JSON object")
	}
	var body retentionBody
	if err := json.Unmarshal(raw, &body, json.RejectUnknownMembers(true)); err != nil {
		return retentionChange{}, coreInvalidJSON("request body is not valid JSON or has unknown members")
	}
	type setting struct {
		name  db.RetentionSetting
		field string
		value jsontext.Value
	}
	var given []setting
	for _, s := range []setting{
		{db.RetentionZDR, "enabled", body.Enabled},
		{db.RetentionSnapshotsOff, "snapshotsOff", body.SnapshotsOff},
		{db.RetentionMonitoringOff, "monitoringOff", body.MonitoringOff},
	} {
		if coreJSONAbsent(s.value) {
			continue
		}
		if !coreJSONBool(s.value) {
			return retentionChange{}, coreInvalidJSON(s.field + " must be a boolean")
		}
		given = append(given, s)
	}
	if len(given) != 1 {
		return retentionChange{}, coreInvalidJSON("pass exactly one of enabled, snapshotsOff and monitoringOff")
	}
	var on bool
	if err := json.Unmarshal(given[0].value, &on); err != nil {
		return retentionChange{}, coreInvalidJSON(given[0].field + " must be a boolean")
	}
	change := retentionChange{setting: given[0].name, on: on}

	hasPhrase := !coreJSONAbsent(body.Confirmation)
	if hasPhrase && !coreJSONString(body.Confirmation) {
		return retentionChange{}, coreInvalidJSON("confirmation must be a string")
	}
	if change.setting != db.RetentionZDR || !on {
		if hasPhrase {
			return retentionChange{}, coreInvalidJSON("confirmation is only for enabling zero data retention")
		}
		return change, nil
	}
	var phrase string
	if hasPhrase {
		if err := json.Unmarshal(body.Confirmation, &phrase); err != nil {
			return retentionChange{}, coreInvalidJSON("confirmation must be a string")
		}
	}
	if subtle.ConstantTimeCompare([]byte(phrase), []byte(DataRetentionConfirmation)) != 1 {
		return retentionChange{}, coreConflict("enabling zero data retention needs the exact confirmation phrase")
	}
	return change, nil
}

// patch serves PATCH /api/v1/account/data-retention.
func (h *DataRetentionHandlers) patch(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	owner, apiErr := retentionOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	change, apiErr := parseRetention(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	ctx := r.Context()
	policy, err := h.store.SetRetention(ctx, owner, change.setting, change.on)
	if err != nil {
		h.fail(w, r, "set data retention", err)
		return
	}
	queued := 0
	if change.setting == db.RetentionZDR && change.on {
		// After the setting committed: every sandbox that archives from now on
		// is deleted by its own transaction, so what is archived now is a finite
		// set. A page that is busy, or past the budget, is the sweep's.
		qctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), dataRetentionQueueTimeout)
		res, err := h.store.QueueZDR(qctx, owner, dataRetentionQueueBudget)
		cancel()
		if err != nil {
			h.logger.WarnContext(ctx, "api: zero data retention queue incomplete", "owner", owner.String(), "error", coreErrorName(err))
		}
		queued = res.Sandboxes
	}
	h.logger.InfoContext(ctx, "api: data retention changed", "audit", true, "owner", owner.String(),
		"setting", string(change.setting), "on", change.on, "queued", queued)
	resp := dataRetentionResponse(TypeDataRetentionUpdated, policy)
	resp.QueuedSandboxes = &queued
	resp.AcceptedDeletionOperationsIrreversible = new(true)
	apierr.Write(w, http.StatusOK, TypeDataRetentionUpdated, resp)
}

// fail writes the answer for a store error. A canceled request gets none.
func (h *DataRetentionHandlers) fail(w http.ResponseWriter, r *http.Request, operation string, err error) {
	ctx := r.Context()
	if ctx.Err() != nil {
		return
	}
	var apiErr *apierr.Error
	switch {
	case db.IsLockTimeout(err):
		h.logger.WarnContext(ctx, "api: data retention busy", "operation", operation)
		apiErr = apierr.New(http.StatusServiceUnavailable, apierr.CodeSandboxBusy,
			"another request is changing the account's retention; try again").
			Retryable(true).RetryAfterSeconds(sandboxBusyRetrySeconds)
		apiErr.RetryAfter = sandboxBusyRetrySeconds
	case errors.Is(err, db.ErrNotFound), errors.Is(err, db.ErrNoOwner):
		apiErr = coreNotFound()
	default:
		h.logger.ErrorContext(ctx, "api: "+operation+" failed", "error", coreErrorName(err))
		apiErr = coreInternal()
	}
	apierr.WriteError(w, r, apiErr)
}

// retentionFailure maps the refusals of the account's settings at a create, a
// fork or a save; nil when err is none of them.
func retentionFailure(err error) *apierr.Error {
	switch {
	case errors.Is(err, db.ErrSnapshotsOffForAccount):
		return apierr.New(http.StatusConflict, apierr.CodeSnapshotsOffForAccount,
			"snapshots are off for this account; snapshots true is refused")
	case errors.Is(err, db.ErrMonitoringOffForAccount):
		return apierr.New(http.StatusConflict, apierr.CodeMonitoringOffForAccount,
			"monitoring is off for this account; monitoring true is refused")
	case errors.Is(err, db.ErrZeroDataRetention):
		return apierr.New(http.StatusConflict, apierr.CodeZeroDataRetention,
			"this account has zero data retention on; nothing is saved")
	}
	return nil
}
