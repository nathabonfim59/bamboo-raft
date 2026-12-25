package api

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// setupFakeReader answers for one sandbox of coreTestOwner.
type setupFakeReader struct {
	view     db.SetupView
	outcomes map[string]db.SetupOutcome
	err      error
}

func (f *setupFakeReader) SetupOutcomes(_ context.Context, owner uuid.UUID, ids []string) (map[string]db.SetupOutcome, error) {
	if f.err != nil {
		return nil, f.err
	}
	out := map[string]db.SetupOutcome{}
	for _, id := range ids {
		if o, ok := f.outcomes[id]; ok && owner == coreTestOwner {
			out[id] = o
		}
	}
	return out, nil
}

func (f *setupFakeReader) SandboxSetupView(_ context.Context, owner uuid.UUID, id string) (db.SetupView, error) {
	if f.err != nil {
		return db.SetupView{}, f.err
	}
	if owner != coreTestOwner || id != "bx_2k7m9p4q" {
		return db.SetupView{}, db.ErrNotFound
	}
	return f.view, nil
}

// getSetup serves the route and validates the answer against the extension
// document.
func getSetup(t *testing.T, reader SetupReader, sandboxID string) *httptest.ResponseRecorder {
	t.Helper()
	h, err := NewSetupHandlers(SetupOptions{Store: reader})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	RegisterSetup(mux, h)
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, coreTestRequest(http.MethodGet, "/api/bbraft/sandboxes/"+sandboxID+"/setup", nil, coreTestOwner))
	if recorder.Code != http.StatusInternalServerError {
		ext := compat.LoadFile(t, filepath.Join(compat.Root(t), "api", "bbraft-ext.yaml"))
		if err := ext.Response("bbraftSandboxSetup", recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
			t.Errorf("compat: %v", err)
		}
	}
	return recorder
}

// TestSandboxSetupRoute: the answer has every part, reasons this build does not
// know are unknown, and a moving clone is running.
func TestSandboxSetupRoute(t *testing.T) {
	web, api := uuid.NewV7(), uuid.NewV7()
	reader := &setupFakeReader{view: db.SetupView{
		Step:        db.SetupDone,
		Create:      db.SetupOutcome{Status: db.SetupStatusFailed, ExitCode: new(int32(2)), Text: "make: no rule"},
		SecretFiles: []db.SetupResult{{Path: "api/.env", Reason: "not_cloned"}, {Path: ".x", Reason: "a_new_reason"}, {Path: ".y"}},
		Repositories: []db.SetupRepositoryView{
			{RepositoryID: web, FullName: "acme/web", Directory: "web", CloneStatus: db.CloneCloned,
				Script: &db.SetupScriptView{Status: db.SetupStatusDone, ExitCode: new(int32(0)), CommandID: "cmd_4k8m2p9q7r3s"}},
			{RepositoryID: api, Directory: "api", CloneStatus: db.CloneMoving},
			{RepositoryID: uuid.NewV7(), Directory: "docs", CloneStatus: db.CloneFailed, CloneReason: "something_new",
				Script: &db.SetupScriptView{Status: db.SetupStatusFailed, Reason: "not_cloned"}},
		},
	}}
	recorder := getSetup(t, reader, "bx_2k7m9p4q")
	if recorder.Code != http.StatusOK || recorder.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("status %d, cache %q", recorder.Code, recorder.Header().Get("Cache-Control"))
	}
	var got SandboxSetupResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if *got.Step != "done" || *got.SetupStatus != "failed" || *got.SetupError != "exit code 2\nmake: no rule" {
		t.Errorf("top %v %v %q", *got.Step, *got.SetupStatus, *got.SetupError)
	}
	if len(got.SecretFiles) != 3 || got.SecretFiles[1].Reason != "unknown" || got.SecretFiles[0].Reason != "not_cloned" ||
		got.SecretFiles[2].Reason != "unknown" {
		t.Errorf("files %+v", got.SecretFiles)
	}
	r := got.Repositories
	if len(r) != 3 || r[0].Directory != "/home/user/web" || *r[0].FullName != "acme/web" || *r[0].Script.CommandID != "cmd_4k8m2p9q7r3s" {
		t.Fatalf("repositories %+v", r)
	}
	if r[1].FullName != nil || r[1].Clone.Status != "running" || r[1].Script != nil {
		t.Errorf("a moving clone: %+v", r[1])
	}
	if *r[2].Clone.Reason != "unknown" || *r[2].Script.Reason != "not_cloned" || r[2].Script.Error != nil {
		t.Errorf("a failed clone: %+v %+v", r[2].Clone, r[2].Script)
	}
	if !strings.Contains(recorder.Body.String(), `"script":null`) {
		t.Error("a repository without a script has no explicit null")
	}
}

// TestSandboxSetupRouteRefusals: another account's sandbox is 404, a failing
// store is 500 without its text, and a sandbox that never started answers nulls
// and empty lists.
func TestSandboxSetupRouteRefusals(t *testing.T) {
	if got := getSetup(t, &setupFakeReader{}, "bx_other22"); got.Code != http.StatusNotFound {
		t.Errorf("another sandbox: %d", got.Code)
	}
	failed := getSetup(t, &setupFakeReader{err: errors.New("planted-store-text")}, "bx_2k7m9p4q")
	if failed.Code != http.StatusInternalServerError || strings.Contains(failed.Body.String(), "planted") {
		t.Errorf("a store failure: %d %s", failed.Code, failed.Body.String())
	}
	empty := getSetup(t, &setupFakeReader{}, "bx_2k7m9p4q")
	var got, want map[string]any
	if err := json.Unmarshal(empty.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(`{"ok":true,"type":"sandbox.setup","sandboxId":"bx_2k7m9p4q","step":null,
		"setupStatus":null,"setupError":null,"secretFiles":[],"repositories":[]}`), &want); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("never started: %s", empty.Body.String())
	}
}

// TestSetupErrorText: what setupError says for each end.
func TestSetupErrorText(t *testing.T) {
	for _, tc := range []struct {
		in   db.SetupOutcome
		want string // "" is null
	}{
		{db.SetupOutcome{Status: db.SetupStatusDone, ExitCode: new(int32(0))}, ""},
		{db.SetupOutcome{Status: db.SetupStatusPending}, ""},
		{db.SetupOutcome{Status: db.SetupStatusFailed, ExitCode: new(int32(3))}, "exit code 3"},
		{db.SetupOutcome{Status: db.SetupStatusFailed, ExitCode: new(int32(3)), Text: "tail"}, "exit code 3\ntail"},
		{db.SetupOutcome{Status: db.SetupStatusFailed, Reason: "files", Text: "/home/user/a: exists"}, "/home/user/a: exists"},
		{db.SetupOutcome{Status: db.SetupStatusFailed, Reason: db.ScriptReasonTimedOut, Text: "tail"},
			"timed out: the script ran longer than the server allows and was killed\ntail"},
		{db.SetupOutcome{Status: db.SetupStatusFailed, Reason: db.ScriptReasonTooLarge},
			"too large with the environment's variables: the script did not run"},
		{db.SetupOutcome{Status: db.SetupStatusFailed, Reason: "from_a_later_build"}, "unknown"},
		{db.SetupOutcome{Status: db.SetupStatusFailed, Text: "tail"}, "killed by a signal\ntail"},
	} {
		got := setupErrorText(tc.in)
		if tc.want == "" && got != nil || tc.want != "" && (got == nil || *got != tc.want) {
			t.Errorf("%+v: %v, want %q", tc.in, got, tc.want)
		}
	}
}

// TestLabelSetup: the v1 fields of a list, with one read, and nulls for a
// sandbox whose create gave neither. A teammate's sandbox shows no error text.
func TestLabelSetup(t *testing.T) {
	reader := &setupFakeReader{outcomes: map[string]db.SetupOutcome{
		"bx_aaaaaaaa": {Status: db.SetupStatusRunning},
		"bx_bbbbbbbb": {Status: db.SetupStatusFailed, ExitCode: new(int32(1))},
		"bx_dddddddd": {Status: db.SetupStatusFailed, ExitCode: new(int32(1))},
	}}
	rows := []db.Sandbox{
		{ID: "bx_aaaaaaaa", OwnerID: coreTestOwner},
		{ID: "bx_bbbbbbbb", OwnerID: coreTestOwner},
		{ID: "bx_cccccccc", OwnerID: coreTestOwner},
		{ID: "bx_dddddddd", OwnerID: uuid.NewV7(), CreatedBy: uuid.NewV7(), Visibility: db.VisibilityShared},
	}
	views := make([]Sandbox, len(rows))
	if err := labelSetup(t.Context(), reader, coreTestOwner, views, rows); err != nil {
		t.Fatal(err)
	}
	if *views[0].SetupStatus != "running" || views[0].SetupError != nil ||
		*views[1].SetupStatus != "failed" || *views[1].SetupError != "exit code 1" ||
		views[2].SetupStatus != nil || views[2].SetupError != nil {
		t.Errorf("views %+v", views)
	}
	if *views[3].SetupStatus != "failed" || views[3].SetupError != nil {
		t.Errorf("a teammate's sandbox shows its setup's text: %+v", views[3])
	}
	body, err := json.Marshal(views[2])
	if err != nil || !strings.Contains(string(body), `"setupStatus":null,"setupError":null`) {
		t.Errorf("nulls: %s %v", body, err)
	}
}
