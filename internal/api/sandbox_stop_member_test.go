package api_test

// The sandbox object always carries a `stop` member: the latest stop
// operation, or an explicit null for a sandbox that never had one. The v1
// schema requires it, so every compat test of an operation that returns a
// sandbox fails when it is left out; this test names the operations and checks
// the value.

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// stopMemberSandboxes returns the sandbox objects of one recorded answer: the
// `sandbox` member, or the items of `sandboxes`.
func stopMemberSandboxes(t *testing.T, body []byte) []map[string]any {
	t.Helper()
	var answer map[string]any
	if err := json.Unmarshal(body, &answer); err != nil {
		t.Fatalf("answer is not JSON: %v", err)
	}
	if one, ok := answer["sandbox"].(map[string]any); ok {
		return []map[string]any{one}
	}
	var many []map[string]any
	if items, ok := answer["sandboxes"].([]any); ok {
		for _, item := range items {
			if object, ok := item.(map[string]any); ok {
				many = append(many, object)
			}
		}
	}
	return many
}

// TestSandboxStopMemberIsNullWithoutAStop covers every operation that returns
// a sandbox: create, get, list, resume, fork, patch and stop.
func TestSandboxStopMemberIsNullWithoutAStop(t *testing.T) {
	validators := coreCompatValidators(t)

	// A row that was never stopped: no stop operation id.
	never := lifecycleCompatSandbox()
	never.State = db.StateReady
	never.StoppedAt = nil
	never.StopOperationID = nil

	coreStore := &coreCompatStore{
		sandbox: func(context.Context, uuid.UUID, string) (db.Sandbox, error) { return never, nil },
		list: func(context.Context, db.SandboxListQuery) ([]db.Sandbox, *db.PageCursor, error) {
			return []db.Sandbox{never}, nil, nil
		},
	}
	core := coreCompatHandlers(t, coreStore, coreCompatAdmission{result: api.AdmissionResult{Sandbox: never}})

	resumed := never
	resumed.State = db.StateProvisioning
	lifecycleStore := &lifecycleCompatStore{
		patch:   func(context.Context, db.PatchSandboxParams) (db.Sandbox, error) { return never, nil },
		sandbox: func(context.Context, uuid.UUID, string) (db.Sandbox, error) { return never, nil },
	}
	lifecycle := lifecycleCompatHandlers(t, lifecycleStore, lifecycleCompatResume{result: api.ResumeResult{Sandbox: resumed}})

	fork, err := api.NewForkHandler(api.ForkOptions{Store: forkCompatStore{}, Admission: forkCompatAdmission{}, ObjectStore: true})
	if err != nil {
		t.Fatal(err)
	}

	withBody := func(method, path, body string) *http.Request {
		request := coreCompatRequest(method, path, body, coreCompatOwner)
		request.Header.Set("Content-Type", "application/json")
		return lifecycleCompatPath(request, "bx_23456789", "")
	}

	tests := []struct {
		name        string
		operationID string
		status      int
		handler     http.HandlerFunc
		request     *http.Request
	}{
		{"create", "create", http.StatusAccepted, core.CreateSandbox, withBody(http.MethodPost, api.PathSandboxes, `{}`)},
		{"get", "get", http.StatusOK, core.GetSandbox, withBody(http.MethodGet, api.PathSandbox, "")},
		{"list", "sandboxes", http.StatusOK, core.ListSandboxes, withBody(http.MethodGet, api.PathSandboxes, "")},
		{"resume", "resume", http.StatusAccepted, lifecycle.ResumeSandbox, withBody(http.MethodPost, api.PathSandboxResume, `{}`)},
		{"fork", "fork", http.StatusAccepted, fork, forkCompatRequest(forkTestOwner)},
		{"update", "update", http.StatusOK, lifecycle.UpdateSandbox, withBody(http.MethodPatch, api.PathSandbox, `{"name":"x"}`)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			test.handler(recorder, test.request)
			coreCompatAssert(t, validators, test.operationID, test.status, recorder)
			sandboxes := stopMemberSandboxes(t, recorder.Body.Bytes())
			if len(sandboxes) == 0 {
				t.Fatalf("no sandbox in the answer: %s", recorder.Body.String())
			}
			for _, sandbox := range sandboxes {
				value, present := sandbox["stop"]
				if !present || value != nil {
					t.Errorf("stop = %v, present = %t; want an explicit null", value, present)
				}
			}
		})
	}

	// A stop answers with the operation it accepted, never null.
	completed := lifecycleCompatStop()
	stopped := lifecycleCompatSandbox()
	stopStore := &lifecycleCompatStore{
		stop: func(context.Context, uuid.UUID, string, bool) (db.StopOperation, db.Sandbox, db.Job, bool, error) {
			return completed, stopped, db.Job{}, false, nil
		},
	}
	stopHandlers := lifecycleCompatHandlers(t, stopStore, lifecycleCompatResume{})
	recorder := httptest.NewRecorder()
	stopHandlers.StopSandbox(recorder, withBody(http.MethodPost, api.PathSandboxStop, `{}`))
	coreCompatAssert(t, validators, "stop", http.StatusOK, recorder)
	for _, sandbox := range stopMemberSandboxes(t, recorder.Body.Bytes()) {
		if object, ok := sandbox["stop"].(map[string]any); !ok || object["id"] != completed.ID {
			t.Errorf("stop answer: sandbox.stop = %v, want the accepted operation %s", sandbox["stop"], completed.ID)
		}
	}
}
