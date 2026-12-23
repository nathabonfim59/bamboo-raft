package api

// The account's OpenTelemetry export (/api/v1/telemetry). The header values the
// owner sets are secrets: they are validated, sealed by the store and sent with
// the test export, and no answer, log line or error carries one. The receiver's
// own text is never kept or returned either: a failed export is a fixed text for
// its class and the HTTP status (internal/telemetry).

import (
	"context"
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
	"github.com/nathabonfim59/bamboo-raft/internal/telemetry"
)

// PathTelemetry is the one route of the export.
const PathTelemetry = "/api/v1/telemetry"

// Telemetry response types.
const (
	TypeTelemetryInfo    = "telemetry.info"
	TypeTelemetryUpdated = "telemetry.updated"
)

// TelemetryStore is the persistence the telemetry handlers consume. *db.Store
// implements it.
type TelemetryStore interface {
	Telemetry(ctx context.Context, owner uuid.UUID) (db.TelemetryTarget, error)
	SetTelemetry(ctx context.Context, owner uuid.UUID, endpoint string, headers []db.TelemetryHeader) (db.TelemetryTarget, error)
	DeleteTelemetry(ctx context.Context, owner uuid.UUID) error
	RecordTelemetryTest(ctx context.Context, owner uuid.UUID, generation int64, failure *db.TelemetryFailure) error
}

var _ TelemetryStore = (*db.Store)(nil)

// TelemetryTester makes the test export of a PUT; *telemetry.Tester is the real
// one.
type TelemetryTester interface {
	Test(ctx context.Context, owner uuid.UUID, endpoint string, auth db.TelemetryAuth) telemetry.Result
}

// TelemetryOptions configures the telemetry handlers.
type TelemetryOptions struct {
	// Store is the persistence. Required.
	Store TelemetryStore
	// Tester makes the test export. Required.
	Tester TelemetryTester
	// AllowPrivateTargets accepts endpoints on private addresses and any port
	// (tests and private networks only).
	AllowPrivateTargets bool
	// Logger receives operational failures and the audit records. Nil discards
	// them.
	Logger *slog.Logger
}

// TelemetryHandlers serves the telemetry route.
type TelemetryHandlers struct {
	store        TelemetryStore
	tester       TelemetryTester
	allowPrivate bool
	logger       *slog.Logger
}

// NewTelemetryHandlers validates options and returns the handlers. Register
// their routes with [RegisterTelemetry].
func NewTelemetryHandlers(options TelemetryOptions) (*TelemetryHandlers, error) {
	if options.Store == nil || options.Tester == nil {
		return nil, errors.New("api: telemetry needs a store and a tester")
	}
	logger := options.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &TelemetryHandlers{store: options.Store, tester: options.Tester, allowPrivate: options.AllowPrivateTargets, logger: logger}, nil
}

// RegisterTelemetry adds the telemetry routes to mux; the server owns the
// middleware stack.
func RegisterTelemetry(mux authz.Mux, h *TelemetryHandlers) {
	mux.HandleFunc("GET "+PathTelemetry, h.get)
	mux.HandleFunc("PUT "+PathTelemetry, h.put)
	mux.HandleFunc("DELETE "+PathTelemetry, h.delete)
}

// TelemetryLastError is the last failure of an export, on the wire.
type TelemetryLastError struct {
	Message string    `json:"message"`
	Status  *int      `json:"status"`
	At      time.Time `json:"at"`
}

// TelemetryConfig is the destination on the wire: header names, never values.
type TelemetryConfig struct {
	Endpoint     string              `json:"endpoint"`
	Headers      []string            `json:"headers"`
	LastExportAt *time.Time          `json:"lastExportAt"`
	LastError    *TelemetryLastError `json:"lastError"`
	CreatedAt    time.Time           `json:"createdAt"`
}

// TelemetryResponse answers GET and DELETE; Telemetry is null when none is set.
type TelemetryResponse struct {
	SuccessBase
	Telemetry *TelemetryConfig `json:"telemetry"`
}

// TelemetryTestResult is the result of the test export of a PUT.
type TelemetryTestResult struct {
	OK      bool    `json:"ok"`
	Status  *int    `json:"status"`
	Message *string `json:"message"`
}

// TelemetrySetResponse answers PUT.
type TelemetrySetResponse struct {
	SuccessBase
	Telemetry *TelemetryConfig    `json:"telemetry"`
	Test      TelemetryTestResult `json:"test"`
}

func telemetryWire(t db.TelemetryTarget) *TelemetryConfig {
	out := &TelemetryConfig{
		Endpoint: t.Endpoint, Headers: t.HeaderNames, CreatedAt: t.CreatedAt.UTC(),
	}
	if t.LastExportAt != nil {
		out.LastExportAt = new(t.LastExportAt.UTC())
	}
	if t.LastError != nil {
		out.LastError = &TelemetryLastError{Message: t.LastError.Message, Status: t.LastError.Status, At: t.LastError.At.UTC()}
	}
	return out
}

// telemetryOwner reads the owner and refuses a call from inside a sandbox: only
// an API key may configure where the account's data goes.
func telemetryOwner(r *http.Request) (uuid.UUID, *apierr.Error) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		return uuid.Nil(), apiErr
	}
	if identity, ok := auth.IdentityFrom(r.Context()); ok && identity.KeyID == GuestCallKeyID {
		return uuid.Nil(), apierr.New(http.StatusForbidden, apierr.CodeForbidden, "not allowed from inside a sandbox")
	}
	return owner, nil
}

// get serves GET /api/v1/telemetry.
func (h *TelemetryHandlers) get(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	owner, apiErr := telemetryOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	t, err := h.store.Telemetry(r.Context(), owner)
	switch {
	case errors.Is(err, db.ErrNotFound):
		apierr.Write(w, http.StatusOK, TypeTelemetryInfo, TelemetryResponse{SuccessBase: success(TypeTelemetryInfo)})
	case err != nil:
		h.fail(w, r, "get telemetry", err)
	default:
		apierr.Write(w, http.StatusOK, TypeTelemetryInfo,
			TelemetryResponse{SuccessBase: success(TypeTelemetryInfo), Telemetry: telemetryWire(t)})
	}
}

// telemetryBody holds the members of a PUT body, undecoded so that absent and
// null differ.
type telemetryBody struct {
	Endpoint jsontext.Value `json:"endpoint,omitzero"`
	Headers  jsontext.Value `json:"headers,omitzero"`
}

// put serves PUT /api/v1/telemetry.
func (h *TelemetryHandlers) put(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	owner, apiErr := telemetryOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	endpoint, headers, apiErr := h.parsePut(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	ctx := r.Context()
	target, err := h.store.SetTelemetry(ctx, owner, endpoint, headers)
	if err != nil {
		h.fail(w, r, "set telemetry", err)
		return
	}
	// The audit line names the account and how many headers: not the endpoint
	// (a receiver may keep a key in its path) and no value.
	h.logger.InfoContext(ctx, "api: telemetry changed", "audit", true, "owner", owner.String(), "change", "set", "headers", len(headers))

	res := h.tester.Test(ctx, owner, endpoint, db.NewTelemetryAuth(headers))
	if res.Class != telemetry.ClassBusy && res.Class != telemetry.ClassCanceled {
		// On a context of its own: the answer is not lost to a client that left.
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), telemetry.ResultTimeout)
		if err := h.store.RecordTelemetryTest(rctx, owner, target.Generation, res.Failure()); err != nil {
			h.logger.WarnContext(ctx, "api: telemetry test result not recorded", "error", coreErrorName(err))
		}
		cancel()
		if fresh, err := h.store.Telemetry(ctx, owner); err == nil {
			target = fresh
		}
	}
	test := TelemetryTestResult{OK: res.Accepted()}
	if res.Status != 0 {
		test.Status = &res.Status
	}
	if msg := res.Message(); msg != "" {
		test.Message = &msg
	}
	apierr.Write(w, http.StatusOK, TypeTelemetryUpdated,
		TelemetrySetResponse{SuccessBase: success(TypeTelemetryUpdated), Telemetry: telemetryWire(target), Test: test})
}

// parsePut reads and checks the body of a PUT.
func (h *TelemetryHandlers) parsePut(r *http.Request) (string, []db.TelemetryHeader, *apierr.Error) {
	raw, present, apiErr := lifecycleReadBody(r)
	if apiErr != nil {
		return "", nil, apiErr
	}
	if !present {
		return "", nil, coreInvalidJSON("request body must be a JSON object")
	}
	var body telemetryBody
	if err := json.Unmarshal(raw, &body, json.RejectUnknownMembers(true)); err != nil {
		return "", nil, coreInvalidJSON("request body is not valid JSON or has unknown members")
	}
	var endpoint string
	if coreJSONAbsent(body.Endpoint) || !coreJSONString(body.Endpoint) || json.Unmarshal(body.Endpoint, &endpoint) != nil {
		return "", nil, apierr.New(http.StatusBadRequest, apierr.CodeInvalidURL, "endpoint must be a string")
	}
	normalized, err := telemetry.NormalizeEndpoint(endpoint, h.allowPrivate)
	if err != nil {
		return "", nil, apierr.New(http.StatusBadRequest, apierr.CodeInvalidURL, err.Error())
	}
	var given map[string]string
	if !coreJSONAbsent(body.Headers) {
		if err := json.Unmarshal(body.Headers, &given); err != nil {
			return "", nil, coreInvalidJSON("headers must be an object of strings")
		}
	}
	headers, err := telemetry.ValidateHeaders(given)
	if err != nil {
		return "", nil, coreInvalidJSON(err.Error())
	}
	return normalized, headers, nil
}

// delete serves DELETE /api/v1/telemetry.
func (h *TelemetryHandlers) delete(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	owner, apiErr := telemetryOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if err := h.store.DeleteTelemetry(r.Context(), owner); err != nil {
		h.fail(w, r, "delete telemetry", err)
		return
	}
	h.logger.InfoContext(r.Context(), "api: telemetry changed", "audit", true, "owner", owner.String(), "change", "delete")
	apierr.Write(w, http.StatusOK, TypeTelemetryInfo, TelemetryResponse{SuccessBase: success(TypeTelemetryInfo)})
}

// fail writes the answer for a store error. A canceled request gets none.
func (h *TelemetryHandlers) fail(w http.ResponseWriter, r *http.Request, operation string, err error) {
	ctx := r.Context()
	if ctx.Err() != nil {
		return
	}
	var apiErr *apierr.Error
	switch {
	case errors.Is(err, db.ErrNotFound):
		apiErr = coreNotFound()
	case db.IsLockTimeout(err):
		// Another request changing the same destination held it for too long;
		// nothing was written.
		h.logger.WarnContext(ctx, "api: telemetry busy", "operation", operation)
		apiErr = apierr.New(http.StatusServiceUnavailable, apierr.CodeSandboxBusy,
			"another request is changing the telemetry destination; try again").
			Retryable(true).RetryAfterSeconds(sandboxBusyRetrySeconds)
		apiErr.RetryAfter = sandboxBusyRetrySeconds
	default:
		h.logger.ErrorContext(ctx, "api: "+operation+" failed", "error", coreErrorName(err))
		apiErr = coreInternal()
	}
	apierr.WriteError(w, r, apiErr)
}
