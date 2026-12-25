package api_test

// The named-snapshot routes are the saved-snapshot handlers under another path
// and type. Each case runs one named operation and its saved twin on the same
// store and requires the same status and the same body, except for the request
// id (random per answer) and the success type (snapshot.named.* for the named
// route). Every named answer is also validated against the v1 API document.

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// namedSnapshotTwinMux registers the saved and the named routes on one mux,
// both over store.
func namedSnapshotTwinMux(t *testing.T, store api.SavedSnapshotStore) *http.ServeMux {
	t.Helper()
	options := api.SavedSnapshotOptions{Store: store}
	saved, err := api.NewSavedSnapshotHandlers(options)
	if err != nil {
		t.Fatalf("NewSavedSnapshotHandlers: %v", err)
	}
	named, err := api.NewNamedSnapshotHandlers(options)
	if err != nil {
		t.Fatalf("NewNamedSnapshotHandlers: %v", err)
	}
	mux := http.NewServeMux()
	api.RegisterSavedSnapshots(mux, saved)
	api.RegisterNamedSnapshots(mux, named)
	return mux
}

// namedSnapshotBody decodes an answer for comparison: the request id is
// dropped, and with named set the saved type prefix is spelled as the named
// one.
func namedSnapshotBody(t *testing.T, recorder *httptest.ResponseRecorder, named bool) map[string]any {
	t.Helper()
	var body map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatalf("body is not a JSON object: %v (%s)", err, recorder.Body)
	}
	delete(body, "requestId")
	if inner, ok := body["error"].(map[string]any); ok {
		delete(inner, "requestId")
	}
	if kind, ok := body["type"].(string); ok && named {
		body["type"] = strings.Replace(kind, "snapshot.saved.", "snapshot.named.", 1)
	}
	return body
}

func TestNamedSnapshotTwins(t *testing.T) {
	validators := coreCompatValidators(t)
	owner := uuid.MustParse(coreCompatOwner)
	ready := snapshotCompatRow(owner, db.SnapshotReady)
	failed := ready
	failed.Status = db.SnapshotFailed
	failed.ErrorReason = "save interrupted"
	driver := errors.New("driver")

	saveBody := `{"sandboxId":"bx_23456789","name":"web"}`
	acceptSaving := func(_ context.Context, p db.AcceptSnapshotSaveParams) (db.SavedSnapshot, error) {
		row := snapshotCompatRow(owner, db.SnapshotSaving)
		row.Name = p.Name
		row.SandboxID = p.SandboxID
		return row, nil
	}
	acceptErr := func(err error) func(context.Context, db.AcceptSnapshotSaveParams) (db.SavedSnapshot, error) {
		return func(context.Context, db.AcceptSnapshotSaveParams) (db.SavedSnapshot, error) {
			return db.SavedSnapshot{}, err
		}
	}
	byName := func(row db.SavedSnapshot, err error) func(context.Context, uuid.UUID, string) (db.SavedSnapshot, error) {
		return func(context.Context, uuid.UUID, string) (db.SavedSnapshot, error) { return row, err }
	}
	removeErr := func(row db.SavedSnapshot, err error) func(context.Context, db.AcceptSnapshotDeleteParams) (db.SavedSnapshot, error) {
		return func(context.Context, db.AcceptSnapshotDeleteParams) (db.SavedSnapshot, error) { return row, err }
	}
	rows := func(rows ...db.SavedSnapshot) func(context.Context, db.SnapshotListQuery) ([]db.SavedSnapshot, error) {
		return func(context.Context, db.SnapshotListQuery) ([]db.SavedSnapshot, error) { return rows, nil }
	}

	const (
		saved = "/saved-snapshots"
		named = "/named-snapshots"
	)
	tests := []struct {
		name      string
		store     *snapshotCompatStore
		method    string
		suffix    string // after the collection path
		body      string
		owner     string
		status    int
		operation string // the named operation id
		wantType  string // empty for an error
	}{
		{"save 202", &snapshotCompatStore{accept: acceptSaving}, http.MethodPost, "", saveBody, coreCompatOwner, http.StatusAccepted, "saveNamedSnapshot", api.TypeNamedSnapshotSaving},
		{"save 400 missing sandbox", &snapshotCompatStore{}, http.MethodPost, "", `{"name":"web"}`, coreCompatOwner, http.StatusBadRequest, "saveNamedSnapshot", ""},
		{"save 400 invalid name", &snapshotCompatStore{}, http.MethodPost, "", `{"sandboxId":"bx_23456789","name":"Bad_Name"}`, coreCompatOwner, http.StatusBadRequest, "saveNamedSnapshot", ""},
		{"save 400 reserved name", &snapshotCompatStore{}, http.MethodPost, "", `{"sandboxId":"bx_23456789","name":"latest"}`, coreCompatOwner, http.StatusBadRequest, "saveNamedSnapshot", ""},
		{"save 400 exact", &snapshotCompatStore{}, http.MethodPost, "", `{"sandboxId":"bx_23456789","name":"web","exact":true}`, coreCompatOwner, http.StatusBadRequest, "saveNamedSnapshot", ""},
		{"save 404", &snapshotCompatStore{accept: acceptErr(db.ErrNotFound)}, http.MethodPost, "", saveBody, coreCompatOwner, http.StatusNotFound, "saveNamedSnapshot", ""},
		{"save 409 in progress", &snapshotCompatStore{accept: acceptErr(db.ErrSnapshotSaveInProgress)}, http.MethodPost, "", saveBody, coreCompatOwner, http.StatusConflict, "saveNamedSnapshot", ""},
		{"save 409 not ready", &snapshotCompatStore{accept: acceptErr(db.ErrSnapshotSourceNotReady)}, http.MethodPost, "", saveBody, coreCompatOwner, http.StatusConflict, "saveNamedSnapshot", ""},
		{"save 409 name of a teammate", &snapshotCompatStore{accept: acceptErr(db.ErrNameTaken)}, http.MethodPost, "", saveBody, coreCompatOwner, http.StatusConflict, "saveNamedSnapshot", ""},
		{"save 500", &snapshotCompatStore{accept: acceptErr(driver)}, http.MethodPost, "", saveBody, coreCompatOwner, http.StatusInternalServerError, "saveNamedSnapshot", ""},
		{"save 401", &snapshotCompatStore{}, http.MethodPost, "", saveBody, "", http.StatusUnauthorized, "saveNamedSnapshot", ""},

		{"get 200 ready", &snapshotCompatStore{byName: byName(ready, nil)}, http.MethodGet, "/web", "", coreCompatOwner, http.StatusOK, "getNamedSnapshot", api.TypeNamedSnapshotInfo},
		{"get 200 failed", &snapshotCompatStore{byName: byName(failed, nil)}, http.MethodGet, "/web", "", coreCompatOwner, http.StatusOK, "getNamedSnapshot", api.TypeNamedSnapshotInfo},
		{"get 404", &snapshotCompatStore{}, http.MethodGet, "/web", "", coreCompatOwner, http.StatusNotFound, "getNamedSnapshot", ""},
		{"get 500", &snapshotCompatStore{byName: byName(db.SavedSnapshot{}, driver)}, http.MethodGet, "/web", "", coreCompatOwner, http.StatusInternalServerError, "getNamedSnapshot", ""},
		{"get 401", &snapshotCompatStore{}, http.MethodGet, "/web", "", "", http.StatusUnauthorized, "getNamedSnapshot", ""},

		{"list 200 empty", &snapshotCompatStore{}, http.MethodGet, "", "", coreCompatOwner, http.StatusOK, "listNamedSnapshots", api.TypeNamedSnapshotList},
		{"list 200 rows", &snapshotCompatStore{all: rows(ready, failed)}, http.MethodGet, "?namePrefix=w", "", coreCompatOwner, http.StatusOK, "listNamedSnapshots", api.TypeNamedSnapshotList},
		{"list 200 empty name", &snapshotCompatStore{all: rows(ready)}, http.MethodGet, "?name=", "", coreCompatOwner, http.StatusOK, "listNamedSnapshots", api.TypeNamedSnapshotList},
		{"list 400 query", &snapshotCompatStore{}, http.MethodGet, "?limit=1", "", coreCompatOwner, http.StatusBadRequest, "listNamedSnapshots", ""},
		{"list 500", &snapshotCompatStore{all: func(context.Context, db.SnapshotListQuery) ([]db.SavedSnapshot, error) {
			return nil, driver
		}}, http.MethodGet, "", "", coreCompatOwner, http.StatusInternalServerError, "listNamedSnapshots", ""},
		{"list 401", &snapshotCompatStore{}, http.MethodGet, "", "", "", http.StatusUnauthorized, "listNamedSnapshots", ""},

		{"delete 200", &snapshotCompatStore{remove: removeErr(ready, nil)}, http.MethodDelete, "/web", "", coreCompatOwner, http.StatusOK, "deleteNamedSnapshot", api.TypeNamedSnapshotDeleted},
		{"delete 404", &snapshotCompatStore{}, http.MethodDelete, "/web", "", coreCompatOwner, http.StatusNotFound, "deleteNamedSnapshot", ""},
		{"delete 409", &snapshotCompatStore{remove: removeErr(db.SavedSnapshot{}, db.ErrSnapshotSaveInProgress)}, http.MethodDelete, "/web", "", coreCompatOwner, http.StatusConflict, "deleteNamedSnapshot", ""},
		{"delete 500", &snapshotCompatStore{remove: removeErr(db.SavedSnapshot{}, driver)}, http.MethodDelete, "/web", "", coreCompatOwner, http.StatusInternalServerError, "deleteNamedSnapshot", ""},
		{"delete 401", &snapshotCompatStore{}, http.MethodDelete, "/web", "", "", http.StatusUnauthorized, "deleteNamedSnapshot", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mux := namedSnapshotTwinMux(t, tt.store)
			serve := func(collection string) *httptest.ResponseRecorder {
				request := coreCompatRequest(tt.method, "/api/v1"+collection+tt.suffix, tt.body, tt.owner)
				request.Header.Set("Content-Type", "application/json")
				return snapshotCompatServe(mux, request)
			}
			twin, alias := serve(saved), serve(named)
			if twin.Code != tt.status || alias.Code != tt.status {
				t.Fatalf("status: saved %d, named %d, want %d (named body %s)", twin.Code, alias.Code, tt.status, alias.Body)
			}
			coreCompatAssert(t, validators, tt.operation, tt.status, alias)
			want, got := namedSnapshotBody(t, twin, true), namedSnapshotBody(t, alias, false)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("named body differs from the saved twin's:\n named: %v\n saved: %v", got, want)
			}
			if gotType, _ := got["type"].(string); tt.wantType != "" && gotType != tt.wantType {
				t.Fatalf("named type = %q, want %q", gotType, tt.wantType)
			}
			if tt.wantType != "" {
				if savedType, _ := namedSnapshotBody(t, twin, false)["type"].(string); !strings.HasPrefix(savedType, "snapshot.saved.") {
					t.Fatalf("saved twin type = %q, want snapshot.saved.*", savedType)
				}
			}
		})
	}
}

// TestNamedSnapshotSharesRows: a snapshot the named route saves is the one the
// saved route reads, and the other way round, because both go through one
// store and one owner.
func TestNamedSnapshotSharesRows(t *testing.T) {
	owner := uuid.MustParse(coreCompatOwner)
	var stored db.SavedSnapshot
	store := &snapshotCompatStore{
		accept: func(_ context.Context, p db.AcceptSnapshotSaveParams) (db.SavedSnapshot, error) {
			stored = snapshotCompatRow(owner, db.SnapshotSaving)
			stored.Name, stored.SandboxID = p.Name, p.SandboxID
			return stored, nil
		},
		byName: func(_ context.Context, got uuid.UUID, name string) (db.SavedSnapshot, error) {
			if got != owner || name != stored.Name {
				return db.SavedSnapshot{}, db.ErrNotFound
			}
			return stored, nil
		},
	}
	mux := namedSnapshotTwinMux(t, store)
	save := coreCompatRequest(http.MethodPost, api.PathNamedSnapshots, `{"sandboxId":"bx_23456789","name":"web"}`, coreCompatOwner)
	save.Header.Set("Content-Type", "application/json")
	if recorder := snapshotCompatServe(mux, save); recorder.Code != http.StatusAccepted {
		t.Fatalf("named save = %d (%s)", recorder.Code, recorder.Body)
	}
	for _, path := range []string{api.PathSavedSnapshots, api.PathNamedSnapshots} {
		recorder := snapshotCompatServe(mux, coreCompatRequest(http.MethodGet, path+"/web", "", coreCompatOwner))
		if recorder.Code != http.StatusOK {
			t.Fatalf("GET %s/web = %d (%s)", path, recorder.Code, recorder.Body)
		}
	}
	// Another account sees neither spelling.
	other := uuid.NewV7().String()
	for _, path := range []string{api.PathSavedSnapshots, api.PathNamedSnapshots} {
		recorder := snapshotCompatServe(mux, coreCompatRequest(http.MethodGet, path+"/web", "", other))
		if recorder.Code != http.StatusNotFound {
			t.Fatalf("GET %s/web as another account = %d, want 404", path, recorder.Code)
		}
	}
}
