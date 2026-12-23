package api

// The monitoring member of create and fork: it reaches admission as the
// request has it (nil when omitted), the sandbox answer shows what the row
// holds, and a fork without it keeps its source's setting. The account's
// monitoring-off setting is held against the member in the admission
// transaction (internal/db), not here.

import (
	"encoding/json/v2"
	"net/http"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// monitoringAnswer is the part of a sandbox answer these tests read.
type monitoringAnswer struct {
	Sandbox struct {
		Monitoring *bool `json:"monitoring"`
	} `json:"sandbox"`
}

func decodeMonitoring(t *testing.T, body []byte) monitoringAnswer {
	t.Helper()
	var answer monitoringAnswer
	if err := json.Unmarshal(body, &answer); err != nil {
		t.Fatalf("decode: %v: %s", err, body)
	}
	return answer
}

func TestCreateCarriesTheMonitoringMember(t *testing.T) {
	validator := compat.Load(t)
	for _, test := range []struct {
		name string
		body string
		want *bool
		show bool
	}{
		{"omitted", `{}`, nil, true},
		{"false", `{"monitoring":false}`, new(false), false},
		{"true", `{"monitoring":true}`, new(true), true},
	} {
		t.Run(test.name, func(t *testing.T) {
			admission := &coreFakeAdmission{}
			admission.onAdmit = func(request AdmissionRequest) {
				admission.result = AdmissionResult{Sandbox: coreSandboxFromRequest(request, db.StateProvisioning)}
			}
			handlers := coreTestHandlers(t, &coreFakeStore{}, admission)
			request := coreTestRequest(http.MethodPost, PathSandboxes, strings.NewReader(test.body), coreTestOwner)
			request.Header.Set("Content-Type", "application/json")
			recorder := coreServe(handlers.CreateSandbox, request)
			if recorder.Code != http.StatusAccepted {
				t.Fatalf("status %d: %s", recorder.Code, recorder.Body.String())
			}
			if err := validator.Response("create", recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
				t.Fatalf("answer fails the spec: %v", err)
			}
			got := admission.calls[0].Monitoring
			if (got == nil) != (test.want == nil) || (got != nil && *got != *test.want) {
				t.Fatalf("admission got monitoring %v, want %v", got, test.want)
			}
			shown := decodeMonitoring(t, recorder.Body.Bytes()).Sandbox.Monitoring
			if shown == nil || *shown != test.show {
				t.Fatalf("the answer shows monitoring %v, want %v", shown, test.show)
			}
		})
	}
}

func TestForkCarriesTheMonitoringMember(t *testing.T) {
	validator := compat.Load(t)
	for _, test := range []struct {
		name   string
		body   string
		source bool
		want   *bool
		show   bool
	}{
		{"omitted keeps an on source", `{}`, true, nil, true},
		{"omitted keeps an off source", `{}`, false, nil, false},
		{"false on an on source", `{"monitoring":false}`, true, new(false), false},
		{"true on an off source", `{"monitoring":true}`, false, new(true), true},
	} {
		t.Run(test.name, func(t *testing.T) {
			source := forkReadySource(coreTestOwner)
			source.Monitoring = test.source
			admission := &forkFakeAdmission{}
			handler := forkTestHandler(t, &forkFakeStore{row: source}, admission, true)
			recorder := coreServe(handler, forkRequestBody(source.ID, test.body))
			if recorder.Code != http.StatusAccepted {
				t.Fatalf("status %d: %s", recorder.Code, recorder.Body.String())
			}
			if err := validator.Response("fork", recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
				t.Fatalf("answer fails the spec: %v", err)
			}
			got := admission.calls[0].Monitoring
			if (got == nil) != (test.want == nil) || (got != nil && *got != *test.want) {
				t.Fatalf("admission got monitoring %v, want %v", got, test.want)
			}
			shown := decodeMonitoring(t, recorder.Body.Bytes()).Sandbox.Monitoring
			if shown == nil || *shown != test.show {
				t.Fatalf("the answer shows monitoring %v, want %v", shown, test.show)
			}
		})
	}
}
