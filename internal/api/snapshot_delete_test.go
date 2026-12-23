package api_test

// DELETE /api/v1/snapshots/{snapshotId} and DELETE
// /api/v1/sandboxes/{sandboxId}/snapshots over a scripted store, validated
// against api/bbraft-v1.yaml. No database: snapshot_deletion_test.go in
// package db has the acceptance itself.

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// snapdelStore scripts api.SnapshotDeletionStore and records its calls.
type snapdelStore struct {
	mu    sync.Mutex
	calls []string
	one   func(owner, id uuid.UUID) (db.DeletionOperation, error)
	all   func(owner uuid.UUID, sandboxID string) ([]db.DeletionOperation, error)
}

func (s *snapdelStore) AcceptSnapshotDeletion(_ context.Context, owner, id uuid.UUID, reason db.DeletionReason) (db.DeletionOperation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, "one:"+string(reason))
	return s.one(owner, id)
}

func (s *snapdelStore) AcceptSandboxSnapshotsDeletion(_ context.Context, owner uuid.UUID, sandboxID string, reason db.DeletionReason) ([]db.DeletionOperation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, "all:"+string(reason))
	return s.all(owner, sandboxID)
}

func (s *snapdelStore) called() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.calls)
}

func snapdelOperation(target string) db.DeletionOperation {
	return db.DeletionOperation{
		ID: "bdop_" + strings.Repeat("ab", 16), Kind: db.DeletionSnapshot, TargetID: target,
		Reason: db.DeletionExplicit, Status: db.DeletionPending, Stage: db.StageRemoving,
		RequestedAt: coreCompatTime, ExpectedBy: new(coreCompatTime.Add(30 * time.Hour)),
	}
}

// snapdelServe routes one request through a mux with both routes.
func snapdelServe(t *testing.T, store *snapdelStore, method, target, confirm, owner string) *httptest.ResponseRecorder {
	t.Helper()
	h, err := api.NewSnapshotDeletionHandlers(api.SnapshotDeletionOptions{Store: store})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	api.RegisterSnapshotDeletions(mux, h)
	r := coreCompatRequest(method, target, "", owner)
	if confirm != "" {
		r.Header.Set(api.ConfirmDeleteHeader, confirm)
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, r)
	return rec
}

// TestDeleteSnapshot: the confirmation header is checked before the
// snapshot is looked up (409 without a store call), an unknown, foreign or
// malformed id is 404, and an accepted deletion is 202 snapshot.deleting
// with the operation, valid against the v1 API document.
func TestDeleteSnapshot(t *testing.T) {
	validators := coreCompatValidators(t)
	own := uuid.MustParse(coreCompatOwner)
	snap := uuid.NewV7()
	store := &snapdelStore{one: func(owner, id uuid.UUID) (db.DeletionOperation, error) {
		if owner != own || id != snap {
			return db.DeletionOperation{}, db.ErrNotFound
		}
		return snapdelOperation(id.String()), nil
	}}
	path := "/api/v1/snapshots/" + snap.String()
	unknown := uuid.NewV7().String()

	for _, tc := range []struct {
		name, target, confirm string
		status                int
		code                  string
		storeCall             bool
	}{
		{"missing header", path, "", http.StatusConflict, "conflict", false},
		{"wrong header", path, uuid.NewV7().String(), http.StatusConflict, "conflict", false},
		// The header comes first: an unknown snapshot without it is still 409.
		{"unknown without header", "/api/v1/snapshots/" + uuid.NewV7().String(), "", http.StatusConflict, "conflict", false},
		{"unknown", "/api/v1/snapshots/" + unknown, unknown, http.StatusNotFound, "not_found", true},
		{"malformed", "/api/v1/snapshots/not-a-snapshot", "not-a-snapshot", http.StatusNotFound, "not_found", false},
		{"accepted", path, snap.String(), http.StatusAccepted, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := len(store.called())
			rec := snapdelServe(t, store, http.MethodDelete, tc.target, tc.confirm, coreCompatOwner)
			coreCompatAssert(t, validators, "deleteSnapshot", tc.status, rec)
			if tc.code != "" && !strings.Contains(rec.Body.String(), `"code":"`+tc.code+`"`) {
				t.Errorf("body %s, want code %s", rec.Body.String(), tc.code)
			}
			if called := len(store.called()) > before; called != tc.storeCall {
				t.Errorf("store called %v, want %v", called, tc.storeCall)
			}
		})
	}
	rec := snapdelServe(t, store, http.MethodDelete, path, snap.String(), coreCompatOwner)
	var body struct {
		Type      string `json:"type"`
		Operation struct {
			Kind     string `json:"kind"`
			TargetID string `json:"targetId"`
		} `json:"operation"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || body.Type != api.TypeSnapshotDeleting ||
		body.Operation.Kind != "snapshot" || body.Operation.TargetID != snap.String() {
		t.Fatalf("202 body %s (%v)", rec.Body.String(), err)
	}
	if got := store.called(); got[len(got)-1] != "one:explicit" {
		t.Fatalf("calls %v", got)
	}
	// Another owner's request for the same id is the same 404.
	other := snapdelServe(t, store, http.MethodDelete, path, snap.String(), uuid.NewV7().String())
	coreCompatAssert(t, validators, "deleteSnapshot", http.StatusNotFound, other)
}

// TestDeleteSandboxSnapshots: the header must equal the sandbox id; a
// missing sandbox is 404; zero, one and three snapshots answer a list of as
// many operations.
func TestDeleteSandboxSnapshots(t *testing.T) {
	validators := coreCompatValidators(t)
	own := uuid.MustParse(coreCompatOwner)
	counts := map[string]int{"bx_none0000": 0, "bx_one00000": 1, "bx_three000": 3}
	store := &snapdelStore{all: func(owner uuid.UUID, sandboxID string) ([]db.DeletionOperation, error) {
		n, ok := counts[sandboxID]
		if owner != own || !ok {
			return nil, db.ErrNotFound
		}
		var ops []db.DeletionOperation
		for range n {
			ops = append(ops, snapdelOperation(uuid.NewV7().String()))
		}
		return ops, nil
	}}
	for id, n := range counts {
		t.Run(id, func(t *testing.T) {
			rec := snapdelServe(t, store, http.MethodDelete, "/api/v1/sandboxes/"+id+"/snapshots", id, coreCompatOwner)
			coreCompatAssert(t, validators, "deleteSandboxSnapshots", http.StatusAccepted, rec)
			var body struct {
				Type       string           `json:"type"`
				Operations []map[string]any `json:"operations"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || body.Type != api.TypeSnapshotDeleting ||
				body.Operations == nil || len(body.Operations) != n {
				t.Fatalf("body %s (%v), want %d operations", rec.Body.String(), err, n)
			}
		})
	}
	before := len(store.called())
	rec := snapdelServe(t, store, http.MethodDelete, "/api/v1/sandboxes/bx_one00000/snapshots", "bx_three000", coreCompatOwner)
	coreCompatAssert(t, validators, "deleteSandboxSnapshots", http.StatusConflict, rec)
	if len(store.called()) != before {
		t.Fatal("the store was called without the confirmation")
	}
	rec = snapdelServe(t, store, http.MethodDelete, "/api/v1/sandboxes/bx_gone0000/snapshots", "bx_gone0000", coreCompatOwner)
	coreCompatAssert(t, validators, "deleteSandboxSnapshots", http.StatusNotFound, rec)
}

// TestSnapshotDeleteBusy: a lock wait that ran out is 503 sandbox_busy with
// Retry-After, and the database's text never reaches the answer.
func TestSnapshotDeleteBusy(t *testing.T) {
	validators := coreCompatValidators(t)
	busy := sandboxBusyPgError("55P03")
	store := &snapdelStore{
		one: func(uuid.UUID, uuid.UUID) (db.DeletionOperation, error) { return db.DeletionOperation{}, busy },
		all: func(uuid.UUID, string) ([]db.DeletionOperation, error) { return nil, busy },
	}
	snap := uuid.NewV7().String()
	for _, tc := range []struct{ op, target, confirm string }{
		{"deleteSnapshot", "/api/v1/snapshots/" + snap, snap},
		{"deleteSandboxSnapshots", "/api/v1/sandboxes/bx_busy0000/snapshots", "bx_busy0000"},
	} {
		rec := snapdelServe(t, store, http.MethodDelete, tc.target, tc.confirm, coreCompatOwner)
		coreCompatAssert(t, validators, tc.op, http.StatusServiceUnavailable, rec)
		if rec.Header().Get("Retry-After") == "" || strings.Contains(rec.Body.String(), "secret_column") {
			t.Errorf("%s: busy answer %v %s", tc.op, rec.Header(), rec.Body.String())
		}
	}
}
