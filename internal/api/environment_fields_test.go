package api

import (
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// envFieldsChoices are the request members every start takes.
var envFieldsChoices = []struct {
	name, body string
	want       db.EnvironmentChoice
}{
	{"nothing", `{}`, db.EnvironmentChoice{}},
	{"a name", `{"environment":"staging"}`, db.EnvironmentChoice{Name: "staging"}},
	{"no environment", `{"noEnv":true}`, db.EnvironmentChoice{NoEnv: true}},
	{"both", `{"environment":"staging","noEnv":true}`, db.EnvironmentChoice{Name: "staging", NoEnv: true}},
	{"noEnv false is nothing", `{"noEnv":false}`, db.EnvironmentChoice{}},
}

// envFieldsFailures are what each admission may refuse about the environment.
var envFieldsFailures = []struct {
	name string
	err  error
	code string
	text string
}{
	{"unknown name", fmt.Errorf("admit: %w", db.ErrUnknownEnvironment), apierr.CodeUnknownEnvironment, "no environment with this name"},
	{"merged variables", fmt.Errorf("admit: %w", &environments.ValidationError{Field: "env", Variable: "BIG_ONE", Rule: "too large"}), apierr.CodeInvalidEnv, "variable BIG_ONE: too large"},
}

// envFieldsServe runs one start request, with the environment the access step
// resolved for it (the zero id: none), and returns its answer and the choice the
// admission got, nil when it was not reached.
type envFieldsServe func(t *testing.T, body string, resolved uuid.UUID, refuse error) (*httptest.ResponseRecorder, *db.EnvironmentChoice)

// envFieldsStarts are the three v1 requests that start a sandbox.
func envFieldsStarts() map[string]envFieldsServe {
	return map[string]envFieldsServe{
		"create": func(t *testing.T, body string, resolved uuid.UUID, refuse error) (*httptest.ResponseRecorder, *db.EnvironmentChoice) {
			admission := &coreFakeAdmission{err: refuse}
			if refuse == nil {
				admission.result = AdmissionResult{Sandbox: db.Sandbox{ID: "bx_23456789", OwnerID: coreTestOwner, State: db.StateProvisioning, MachineType: "default"}}
			}
			request := coreTestRequest(http.MethodPost, PathSandboxes, strings.NewReader(body), coreTestOwner)
			request.Header.Set("Content-Type", "application/json")
			recorder := coreServe(coreTestHandlers(t, &coreFakeStore{}, admission).CreateSandbox, withEnvironment(request, resolved))
			if len(admission.calls) == 0 {
				return recorder, nil
			}
			return recorder, new(admission.calls[0].Environment)
		},
		"resume": func(t *testing.T, body string, resolved uuid.UUID, refuse error) (*httptest.ResponseRecorder, *db.EnvironmentChoice) {
			row := lifecycleSandbox(coreTestOwner)
			store := &lifecycleFakeStore{sandbox: func(context.Context, uuid.UUID, string) (db.Sandbox, error) { return row, nil }}
			started := row
			started.State = db.StateProvisioning
			admission := &lifecycleFakeResume{err: refuse, result: ResumeResult{Sandbox: started}}
			request := lifecycleSetPath(coreTestRequest(http.MethodPost, PathSandboxResume, strings.NewReader(body), coreTestOwner), row.ID, "")
			recorder := coreServe(lifecycleTestHandlers(t, store, admission).ResumeSandbox, withEnvironment(request, resolved))
			if len(admission.calls) == 0 {
				return recorder, nil
			}
			return recorder, new(admission.calls[0].Environment)
		},
		"fork": func(t *testing.T, body string, resolved uuid.UUID, refuse error) (*httptest.ResponseRecorder, *db.EnvironmentChoice) {
			source := forkReadySource(coreTestOwner)
			admission := &forkFakeAdmission{err: refuse}
			recorder := coreServe(forkTestHandler(t, &forkFakeStore{row: source}, admission, true), withEnvironment(forkRequestBody(source.ID, body), resolved))
			if len(admission.calls) == 0 {
				return recorder, nil
			}
			return recorder, new(admission.calls[0].Environment)
		},
	}
}

// TestEnvironmentChoiceReachesTheAdmission: each request that starts a sandbox
// hands environment and noEnv on as they were sent, with the environment the
// access step resolved.
func TestEnvironmentChoiceReachesTheAdmission(t *testing.T) {
	validator := compat.Load(t)
	for operation, serve := range envFieldsStarts() {
		t.Run(operation+"/resolved", func(t *testing.T) {
			want := db.EnvironmentChoice{ID: uuid.NewV7(), Name: "staging"}
			recorder, got := serve(t, `{"environment":"staging"}`, want.ID, nil)
			if recorder.Code != http.StatusAccepted || got == nil || *got != want {
				t.Fatalf("status %d, choice %+v, want 202 and %+v", recorder.Code, got, want)
			}
		})
		for _, tc := range envFieldsChoices {
			t.Run(operation+"/"+tc.name, func(t *testing.T) {
				recorder, got := serve(t, tc.body, uuid.Nil(), nil)
				if recorder.Code != http.StatusAccepted || got == nil || *got != tc.want {
					t.Fatalf("status %d, choice %+v, want 202 and %+v", recorder.Code, got, tc.want)
				}
				if err := validator.Response(operation, recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

// TestEnvironmentRefusals: what the admission refuses about the environment is a
// 400 of the v1 document on every start, and the answer names no value.
func TestEnvironmentRefusals(t *testing.T) {
	validator := compat.Load(t)
	for operation, serve := range envFieldsStarts() {
		for _, tc := range envFieldsFailures {
			t.Run(operation+"/"+tc.name, func(t *testing.T) {
				recorder, _ := serve(t, `{"env":{"PLANTED":"planted-value"}}`, uuid.Nil(), tc.err)
				body := coreAssertError(t, recorder, http.StatusBadRequest, tc.code)
				if !strings.Contains(body.Message, tc.text) || strings.Contains(recorder.Body.String(), "planted-value") {
					t.Fatalf("message = %q, want it to say %q and no value", body.Message, tc.text)
				}
				if err := validator.Response(operation, recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

// TestCreateSetupReachesTheAdmission: paths are resolved, contents decoded, and
// null members ask for nothing.
func TestCreateSetupReachesTheAdmission(t *testing.T) {
	binary := []byte{0xff, 0x00, 0xfe}
	body := `{"setupScript":"echo hi","files":[
		{"path":"notes/a.txt","content":"olá"},
		{"path":"/tmp/../tmp/b.bin","content":"` + base64.StdEncoding.EncodeToString(binary) + `","encoding":"base64"},
		{"path":"/home/user/c","content":"","encoding":"utf8"}]}`
	admission := &coreFakeAdmission{result: AdmissionResult{Sandbox: db.Sandbox{ID: "bx_23456789", OwnerID: coreTestOwner, State: db.StateProvisioning, MachineType: "default"}}}
	request := coreTestRequest(http.MethodPost, PathSandboxes, strings.NewReader(body), coreTestOwner)
	request.Header.Set("Content-Type", "application/json")
	recorder := coreServe(coreTestHandlers(t, &coreFakeStore{}, admission).CreateSandbox, request)
	if recorder.Code != http.StatusAccepted || len(admission.calls) != 1 {
		t.Fatalf("status %d, %d admissions", recorder.Code, len(admission.calls))
	}
	got := admission.calls[0].Setup
	want := []db.SetupFile{
		{Path: "/home/user/notes/a.txt", Content: []byte("olá")},
		{Path: "/tmp/b.bin", Content: binary},
		{Path: "/home/user/c", Content: []byte{}},
	}
	if got.Script != "echo hi" || !slices.EqualFunc(got.Files, want, func(a, b db.SetupFile) bool {
		return a.Path == b.Path && string(a.Content) == string(b.Content)
	}) {
		t.Fatalf("setup = %+v", got)
	}
}

// envFieldsFiles is a files member with n files of size bytes each.
func envFieldsFiles(n, size int, encoding string) string {
	content := strings.Repeat("x", size)
	if encoding == "base64" {
		content = base64.StdEncoding.EncodeToString([]byte(content))
	}
	files := make([]CreateSandboxFile, n)
	for i := range files {
		files[i] = CreateSandboxFile{Path: fmt.Sprintf("/tmp/f%d", i), Content: content, Encoding: encoding}
	}
	raw, err := json.Marshal(map[string]any{"files": files})
	if err != nil {
		panic(err) // plain strings
	}
	return string(raw)
}

// TestCreateSetupLimits: exactly at each limit passes and one over is refused,
// and a message never repeats a path or a content.
func TestCreateSetupLimits(t *testing.T) {
	script := func(n int) string { return `{"setupScript":"` + strings.Repeat("s", n) + `"}` }
	file := func(members string) string { return `{"files":[{` + members + `}]}` }
	tests := []struct {
		name, body, code string // an empty code is accepted
	}{
		{"script at the limit", script(MaxSetupScriptBytes), ""},
		{"script over the limit", script(MaxSetupScriptBytes + 1), apierr.CodeInvalidSetupScript},
		{"script null", `{"setupScript":null}`, apierr.CodeInvalidSetupScript},
		{"script object", `{"setupScript":{}}`, apierr.CodeInvalidSetupScript},
		{"no files", `{"files":[]}`, ""},
		{"32 files", envFieldsFiles(MaxCreateFiles, 1, ""), ""},
		{"33 files", envFieldsFiles(MaxCreateFiles+1, 1, ""), apierr.CodeInvalidFiles},
		{"bytes at the limit", envFieldsFiles(4, MaxCreateFilesBytes/4, ""), ""},
		{"decoded bytes at the limit", envFieldsFiles(4, MaxCreateFilesBytes/4, "base64"), ""},
		{"bytes over the limit", envFieldsFiles(1, MaxCreateFilesBytes+1, ""), apierr.CodeInvalidFiles},
		{"together over the limit", envFieldsFiles(5, MaxCreateFilesBytes/4, "base64"), apierr.CodeInvalidFiles},
		{"outside the roots", file(`"path":"/etc/planted","content":"planted"`), apierr.CodeInvalidFiles},
		{"climbing out", file(`"path":"../../etc/planted","content":"planted"`), apierr.CodeInvalidFiles},
		{"a root itself", file(`"path":"/home/user/","content":"planted"`), apierr.CodeInvalidFiles},
		{"empty path", file(`"path":"","content":"planted"`), apierr.CodeInvalidFiles},
		{"no path", file(`"content":"planted"`), apierr.CodeInvalidFiles},
		{"no content", file(`"path":"/tmp/planted"`), apierr.CodeInvalidFiles},
		{"unknown member", file(`"path":"/tmp/planted","content":"planted","mode":"0600"`), apierr.CodeInvalidFiles},
		{"unknown encoding", file(`"path":"/tmp/planted","content":"planted","encoding":"hex"`), apierr.CodeInvalidFiles},
		{"bad base64", file(`"path":"/tmp/planted","content":"planted!","encoding":"base64"`), apierr.CodeInvalidFiles},
		{"entry not an object", `{"files":["planted"]}`, apierr.CodeInvalidFiles},
		{"one path twice", `{"files":[{"path":"planted","content":"a"},{"path":"/home/user/x/../planted","content":"b"}]}`, apierr.CodeInvalidFiles},
	}
	validator := compat.Load(t)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			admission := &coreFakeAdmission{result: AdmissionResult{Sandbox: db.Sandbox{ID: "bx_23456789", OwnerID: coreTestOwner, State: db.StateProvisioning, MachineType: "default"}}}
			request := coreTestRequest(http.MethodPost, PathSandboxes, strings.NewReader(tc.body), coreTestOwner)
			request.Header.Set("Content-Type", "application/json")
			recorder := coreServe(coreTestHandlers(t, &coreFakeStore{}, admission).CreateSandbox, request)
			if err := validator.Response("create", recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
				t.Fatal(err)
			}
			if tc.code == "" {
				if recorder.Code != http.StatusAccepted {
					t.Fatalf("status = %d, want 202", recorder.Code)
				}
				return
			}
			body := coreAssertError(t, recorder, http.StatusBadRequest, tc.code)
			if len(admission.calls) != 0 || strings.Contains(body.Message, "planted") {
				t.Fatalf("admissions = %d, message = %q", len(admission.calls), body.Message)
			}
		})
	}
}

// envLabelStore adds the labels to a store.
type envLabelStore struct {
	*coreFakeStore
	labels map[uuid.UUID]db.EnvironmentLabel
	err    error
	asked  [][]uuid.UUID
	owners []uuid.UUID
}

func (s *envLabelStore) EnvironmentLabels(_ context.Context, owner uuid.UUID, versions []uuid.UUID) (map[uuid.UUID]db.EnvironmentLabel, error) {
	s.asked, s.owners = append(s.asked, versions), append(s.owners, owner)
	return s.labels, s.err
}

// TestAnswersNameTheEnvironment: a list reads the names of all its sandboxes at
// once, and null stands for no environment and for a deleted one.
func TestAnswersNameTheEnvironment(t *testing.T) {
	staging, deleted := uuid.NewV7(), uuid.NewV7()
	row := func(id string, version *uuid.UUID) db.Sandbox {
		sbx := forkReadySource(coreTestOwner)
		sbx.ID, sbx.EnvironmentVersionID = id, version
		return sbx
	}
	rows := []db.Sandbox{row("bx_23456782", &staging), row("bx_23456783", nil), row("bx_23456784", &deleted), row("bx_23456785", &staging)}
	store := &envLabelStore{
		coreFakeStore: &coreFakeStore{
			list: func(context.Context, db.SandboxListQuery) ([]db.Sandbox, *db.PageCursor, error) {
				return rows, nil, nil
			},
			sandbox: func(_ context.Context, _ uuid.UUID, id string) (db.Sandbox, error) {
				return rows[slices.IndexFunc(rows, func(r db.Sandbox) bool { return r.ID == id })], nil
			},
		},
		labels: map[uuid.UUID]db.EnvironmentLabel{staging: {Name: "staging", Number: 7}},
	}
	handlers := coreTestHandlers(t, store, &coreFakeAdmission{})
	validator := compat.Load(t)

	recorder := coreServe(handlers.ListSandboxes, coreTestRequest(http.MethodGet, PathSandboxes, nil, coreTestOwner))
	if err := validator.Response("sandboxes", recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
		t.Fatal(err)
	}
	var list struct {
		Sandboxes []map[string]any `json:"sandboxes"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &list); err != nil || len(list.Sandboxes) != len(rows) {
		t.Fatalf("list = %d %v", recorder.Code, err)
	}
	for i, named := range []bool{true, false, false, true} {
		name, hasName := list.Sandboxes[i]["environment"]
		number, hasNumber := list.Sandboxes[i]["environmentVersion"]
		if !hasName || !hasNumber || (named && (name != "staging" || number != 7.0)) || (!named && (name != nil || number != nil)) {
			t.Errorf("sandbox %d: environment %v, version %v", i, name, number)
		}
	}
	if len(store.asked) != 1 || !slices.Equal(store.asked[0], []uuid.UUID{staging, deleted}) || store.owners[0] != coreTestOwner {
		t.Errorf("label reads = %v for %v, want one of both versions for the caller", store.asked, store.owners)
	}

	get := func(id string) *httptest.ResponseRecorder {
		request := coreTestRequest(http.MethodGet, PathSandbox, nil, coreTestOwner)
		request.SetPathValue(ParamSandboxID, id)
		return coreServe(handlers.GetSandbox, request)
	}
	if body := get("bx_23456782").Body.String(); !strings.Contains(body, `"environment":"staging","environmentVersion":7`) {
		t.Errorf("get = %s", body)
	}
	before := len(store.asked)
	if code := get("bx_23456783").Code; code != http.StatusOK || len(store.asked) != before {
		t.Errorf("get without a pin = %d with %d label reads, want 200 with none", code, len(store.asked)-before)
	}

	// A read that fails is a failed read; the answer of a committed create is not.
	store.err = errors.New("planted store text")
	failed := get("bx_23456782")
	coreAssertError(t, failed, http.StatusInternalServerError, apierr.CodeInternal)
	if strings.Contains(failed.Body.String(), "planted") {
		t.Error("the answer repeats the store's text")
	}
	created := coreTestHandlers(t, store, &coreFakeAdmission{result: AdmissionResult{Sandbox: rows[0]}})
	request := coreTestRequest(http.MethodPost, PathSandboxes, strings.NewReader(`{}`), coreTestOwner)
	request.Header.Set("Content-Type", "application/json")
	if recorder := coreServe(created.CreateSandbox, request); recorder.Code != http.StatusAccepted {
		t.Errorf("create with unreadable labels = %d, want 202", recorder.Code)
	}
}

// TestResumeOfAStartingSandbox: every starting state answers sandbox_resuming.
func TestResumeOfAStartingSandbox(t *testing.T) {
	for _, state := range []db.SandboxState{db.StateProvisioning, db.StateProvisioned, db.StateCloning} {
		row := lifecycleSandbox(coreTestOwner)
		row.State = state
		store := &lifecycleFakeStore{sandbox: func(context.Context, uuid.UUID, string) (db.Sandbox, error) { return row, nil }}
		handlers := lifecycleTestHandlers(t, store, &lifecycleFakeResume{err: db.ErrInvalidState})
		request := lifecycleSetPath(coreTestRequest(http.MethodPost, PathSandboxResume, strings.NewReader(`{}`), coreTestOwner), row.ID, "")
		coreAssertError(t, coreServe(handlers.ResumeSandbox, request), http.StatusConflict, apierr.CodeSandboxResuming)
	}
}
