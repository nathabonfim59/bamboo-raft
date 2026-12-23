package api_test

// The 503 sandbox_busy answer of stop, resume and delete when the store gave
// up waiting for the sandbox lock (SQLSTATE 55P03). No database: the stores
// are fakes that return a wrapped pgconn.PgError.

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// sandboxBusyPgError is a store error as the database layer wraps it. Its text
// holds SQL-looking details that must never reach a log line or a response.
func sandboxBusyPgError(code string) error {
	return fmt.Errorf("db: accept sandbox: %w", &pgconn.PgError{
		Code: code, Message: "canceling statement due to lock timeout",
		Detail: "SELECT secret_column FROM sandboxes",
	})
}

// sandboxBusyCase is one operation under test: a request, and the handler built
// over a store that fails with err.
type sandboxBusyCase struct {
	name        string
	operationID string
	// handler builds the handler whose store returns err on every call.
	handler func(t *testing.T, logger *slog.Logger, err error) http.HandlerFunc
	request func() *http.Request
}

func sandboxBusyCases() []sandboxBusyCase {
	return []sandboxBusyCase{
		{
			name: "stop", operationID: "stop",
			handler: func(t *testing.T, logger *slog.Logger, err error) http.HandlerFunc {
				store := &lifecycleCompatStore{stop: func(context.Context, uuid.UUID, string, bool) (db.StopOperation, db.Sandbox, db.Job, bool, error) {
					return db.StopOperation{}, db.Sandbox{}, db.Job{}, false, err
				}}
				handlers, herr := api.NewLifecycleHandlers(api.LifecycleOptions{Store: store, Resume: lifecycleCompatResume{}, Logger: logger})
				if herr != nil {
					t.Fatal(herr)
				}
				return handlers.StopSandbox
			},
			request: func() *http.Request {
				return lifecycleCompatPath(coreCompatRequest(http.MethodPost, api.PathSandboxStop, `{}`, coreCompatOwner), "bx_23456789", "")
			},
		},
		{
			name: "resume", operationID: "resume",
			handler: func(t *testing.T, logger *slog.Logger, err error) http.HandlerFunc {
				store := &lifecycleCompatStore{sandbox: func(context.Context, uuid.UUID, string) (db.Sandbox, error) {
					return lifecycleCompatSandbox(), nil
				}}
				handlers, herr := api.NewLifecycleHandlers(api.LifecycleOptions{Store: store, Resume: lifecycleCompatResume{err: err}, Logger: logger})
				if herr != nil {
					t.Fatal(herr)
				}
				return handlers.ResumeSandbox
			},
			request: func() *http.Request {
				return lifecycleCompatPath(coreCompatRequest(http.MethodPost, api.PathSandboxResume, `{}`, coreCompatOwner), "bx_23456789", "")
			},
		},
		{
			name: "delete", operationID: "deleteSandbox",
			handler: func(t *testing.T, logger *slog.Logger, err error) http.HandlerFunc {
				store := &coreCompatStore{del: func(context.Context, uuid.UUID, string, db.DeletionReason) (db.DeletionOperation, db.Sandbox, error) {
					return db.DeletionOperation{}, db.Sandbox{}, err
				}}
				return sandboxBusyCoreHandlers(t, store, logger).DeleteSandbox
			},
			request: sandboxBusyDeleteRequest,
		},
	}
}

func sandboxBusyCoreHandlers(t *testing.T, store api.CoreStore, logger *slog.Logger) api.Handlers {
	t.Helper()
	handlers, err := api.NewCoreHandlers(api.CoreOptions{
		Store: store, Admission: coreCompatAdmission{}, Logger: logger,
		Now: func() time.Time { return coreCompatTime },
	})
	if err != nil {
		t.Fatalf("NewCoreHandlers: %v", err)
	}
	return handlers
}

func sandboxBusyDeleteRequest() *http.Request {
	request := coreCompatRequest(http.MethodDelete, api.PathSandbox, "", coreCompatOwner)
	request.SetPathValue(api.ParamSandboxID, "bx_23456789")
	request.Header.Set(api.ConfirmDeleteHeader, "bx_23456789")
	return request
}

// sandboxBusyBody is what the tests read from an error answer.
type sandboxBusyBody struct {
	Code  string `json:"code"`
	Error struct {
		Message string         `json:"message"`
		Details map[string]any `json:"details"`
	} `json:"error"`
}

func TestSandboxBusyAnswers(t *testing.T) {
	validators := coreCompatValidators(t)
	for _, tc := range sandboxBusyCases() {
		t.Run(tc.name+" lock timeout", func(t *testing.T) {
			var logs bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logs, nil))
			handler := tc.handler(t, logger, sandboxBusyPgError("55P03"))
			recorder := coreCompatServe(handler, tc.request())
			coreCompatAssert(t, validators, tc.operationID, http.StatusServiceUnavailable, recorder)
			if got := recorder.Header().Get("Retry-After"); got != "2" {
				t.Errorf("Retry-After = %q, want 2", got)
			}
			var body sandboxBusyBody
			if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if body.Code != "sandbox_busy" || body.Error.Message != "other work on the sandbox is still running; try again" {
				t.Errorf("code %q message %q", body.Code, body.Error.Message)
			}
			if body.Error.Details["retryable"] != true || body.Error.Details["retryAfterSeconds"] != float64(2) {
				t.Errorf("details = %v, want retryable true and retryAfterSeconds 2", body.Error.Details)
			}
			// A warning that names the operation and no SQL.
			logged := logs.String()
			if !strings.Contains(logged, "level=WARN") || !strings.Contains(logged, "operation=") {
				t.Errorf("log = %q, want a warning with the operation", logged)
			}
			for _, leak := range []string{"SELECT", "secret_column", "lock timeout", "55P03"} {
				if strings.Contains(logged, leak) || strings.Contains(recorder.Body.String(), leak) {
					t.Errorf("%q leaked into the log or the answer", leak)
				}
			}
		})
		// Every other database error stays the 500 it was, a deadlock and a
		// serialization failure included.
		for _, code := range []string{"40P01", "40001", "23505"} {
			t.Run(tc.name+" "+code, func(t *testing.T) {
				handler := tc.handler(t, slog.New(slog.DiscardHandler), sandboxBusyPgError(code))
				recorder := coreCompatServe(handler, tc.request())
				coreCompatAssert(t, validators, tc.operationID, http.StatusInternalServerError, recorder)
				var body sandboxBusyBody
				if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
					t.Fatal(err)
				}
				if body.Code != "http_500" {
					t.Errorf("code = %q, want http_500", body.Code)
				}
				if recorder.Header().Get("Retry-After") != "" {
					t.Errorf("Retry-After on a 500: %q", recorder.Header().Get("Retry-After"))
				}
			})
		}
	}
}

// TestSandboxBusyDeleteRetrySucceeds sends the same delete with the same
// Idempotency-Key twice: the first finds the sandbox busy and nothing is
// remembered of it, the second is accepted.
func TestSandboxBusyDeleteRetrySucceeds(t *testing.T) {
	validators := coreCompatValidators(t)
	calls := 0
	store := &coreCompatStore{del: func(context.Context, uuid.UUID, string, db.DeletionReason) (db.DeletionOperation, db.Sandbox, error) {
		calls++
		if calls == 1 {
			return db.DeletionOperation{}, db.Sandbox{}, sandboxBusyPgError("55P03")
		}
		return coreCompatOperation(), db.Sandbox{}, nil
	}}
	handler := sandboxBusyCoreHandlers(t, store, slog.New(slog.DiscardHandler)).DeleteSandbox
	send := func() *httptest.ResponseRecorder {
		request := sandboxBusyDeleteRequest()
		request.Header.Set("Idempotency-Key", "delete-attempt-1")
		return coreCompatServe(handler, request)
	}
	coreCompatAssert(t, validators, "deleteSandbox", http.StatusServiceUnavailable, send())
	coreCompatAssert(t, validators, "deleteSandbox", http.StatusAccepted, send())
	if calls != 2 {
		t.Fatalf("store calls = %d, want 2", calls)
	}
}
