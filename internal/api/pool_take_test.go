package api

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// TestPoolTakeCreateAnswersTheAdmittedID: a create that took a warm pool VM
// gets the pool VM's id from admission, not the one the handler minted; the
// response names the admitted sandbox, on a replay too.
func TestPoolTakeCreateAnswersTheAdmittedID(t *testing.T) {
	poolID := ids.Sandbox()
	var minted []string
	admission := AdmissionFunc(func(_ context.Context, request AdmissionRequest) (AdmissionResult, error) {
		minted = append(minted, request.SandboxID)
		sandbox := coreSandboxFromRequest(request, db.StateProvisioning)
		sandbox.ID = poolID
		return AdmissionResult{Sandbox: sandbox, Replayed: len(minted) > 1}, nil
	})
	handlers, err := NewCoreHandlers(CoreOptions{Store: &coreFakeStore{}, Admission: admission})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		request := coreTestRequest(http.MethodPost, PathSandboxes, strings.NewReader(`{}`), coreTestOwner)
		request.Header.Set("Idempotency-Key", "pool-take")
		recorder := coreServe(handlers.CreateSandbox, request)
		if recorder.Code != http.StatusAccepted && recorder.Code != http.StatusOK {
			t.Fatalf("create %d: status %d", i, recorder.Code)
		}
		var response CreateSandboxResponse
		if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
			t.Fatal(err)
		}
		if response.Sandbox.ID != poolID || response.Sandbox.ID == minted[i] {
			t.Fatalf("create %d answered %s, want the admitted %s (minted %s)", i, response.Sandbox.ID, poolID, minted[i])
		}
	}
}
