package api

// The refusals the account's retention settings cause at a create, a fork and a
// save, and the `me` members: each is a 409 with its own code, the cause text
// is not on the wire, and the answer is valid against the document.

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

func TestRetentionRefusalsAtCreateForkAndSave(t *testing.T) {
	validator := compat.Load(t)
	for _, test := range []struct {
		name string
		err  error
		code string
	}{
		{"snapshots off", db.ErrSnapshotsOffForAccount, apierr.CodeSnapshotsOffForAccount},
		{"monitoring off", db.ErrMonitoringOffForAccount, apierr.CodeMonitoringOffForAccount},
	} {
		t.Run("create "+test.name, func(t *testing.T) {
			admission := &coreFakeAdmission{err: test.err}
			handlers := coreTestHandlers(t, &coreFakeStore{}, admission)
			request := coreTestRequest(http.MethodPost, PathSandboxes, strings.NewReader(`{"monitoring":true}`), coreTestOwner)
			request.Header.Set("Content-Type", "application/json")
			recorder := coreServe(handlers.CreateSandbox, request)
			retentionAssert(t, validator, "create", recorder, test.code)
		})
		t.Run("fork "+test.name, func(t *testing.T) {
			source := forkReadySource(coreTestOwner)
			handler := forkTestHandler(t, &forkFakeStore{row: source}, &forkFakeAdmission{err: test.err}, true)
			recorder := coreServe(handler, forkRequestBody(source.ID, `{"monitoring":true}`))
			retentionAssert(t, validator, "fork", recorder, test.code)
		})
	}
	t.Run("save", func(t *testing.T) {
		store := &savedSnapshotFakeStore{accept: func(context.Context, db.AcceptSnapshotSaveParams) (db.SavedSnapshot, error) {
			return db.SavedSnapshot{}, db.ErrZeroDataRetention
		}}
		recorder := httptest.NewRecorder()
		savedSnapshotMux(t, store).ServeHTTP(recorder,
			savedSnapshotRequest(uuid.NewV7(), http.MethodPost, PathSavedSnapshots, `{"sandboxId":"bx_23456789","name":"web"}`))
		retentionAssert(t, validator, "saveSavedSnapshot", recorder, apierr.CodeZeroDataRetention)
	})
}

func retentionAssert(t *testing.T, validator *compat.Validator, operation string, recorder *httptest.ResponseRecorder, code string) {
	t.Helper()
	if recorder.Code != http.StatusConflict {
		t.Fatalf("status %d: %s", recorder.Code, recorder.Body.String())
	}
	var got struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &got); err != nil || got.Code != code {
		t.Fatalf("code %q (%v), want %q: %s", got.Code, err, code, recorder.Body.String())
	}
	if err := validator.Response(operation, recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
		t.Fatalf("answer fails the spec: %v", err)
	}
}

// retentionMeStore is the core store that can say the retention too.
type retentionMeStore struct {
	coreFakeStore
	policy db.AccountRetention
	err    error
}

func (s *retentionMeStore) AccountRetention(context.Context, uuid.UUID) (db.AccountRetention, error) {
	return s.policy, s.err
}

func TestMeCarriesZeroDataRetention(t *testing.T) {
	at := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	for _, test := range []struct {
		name     string
		store    CoreStore
		want     *bool
		wantTime bool
	}{
		{"off", &retentionMeStore{}, new(false), false},
		{"on", &retentionMeStore{policy: db.AccountRetention{ZDREnabledAt: &at}}, new(true), true},
		{"unreadable leaves the members out", &retentionMeStore{err: context.DeadlineExceeded}, nil, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			handlers := coreTestHandlers(t, test.store, &coreFakeAdmission{})
			recorder := coreServe(handlers.Me, coreTestRequest(http.MethodGet, "/api/v1/me", nil, coreTestOwner))
			if recorder.Code != http.StatusOK {
				t.Fatalf("status %d: %s", recorder.Code, recorder.Body.String())
			}
			var got struct {
				User struct {
					ZDR   *bool      `json:"zeroDataRetention"`
					ZDRAt *time.Time `json:"zeroDataRetentionEnabledAt"`
				} `json:"user"`
			}
			if err := json.Unmarshal(recorder.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if (got.User.ZDR == nil) != (test.want == nil) || (test.want != nil && *got.User.ZDR != *test.want) ||
				(got.User.ZDRAt != nil) != test.wantTime {
				t.Fatalf("user: %+v, want %v %v: %s", got.User, test.want, test.wantTime, recorder.Body.String())
			}
		})
	}
}
