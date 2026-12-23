package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// savedSnapshotGenerationMux registers the saved-snapshot routes with the
// given object store setting.
func savedSnapshotGenerationMux(t *testing.T, store SavedSnapshotStore, objectStore bool) *http.ServeMux {
	t.Helper()
	handlers, err := NewSavedSnapshotHandlers(SavedSnapshotOptions{Store: store, ObjectStore: objectStore})
	if err != nil {
		t.Fatalf("NewSavedSnapshotHandlers: %v", err)
	}
	mux := http.NewServeMux()
	RegisterSavedSnapshots(mux, handlers)
	return mux
}

// TestSavedSnapshotSaveGenerationBacked: with an object store every save asks
// the store for a generation-backed save (a stopped source may then be
// saved, and the row records no node); without one it stays a node-local
// save.
func TestSavedSnapshotSaveGenerationBacked(t *testing.T) {
	owner := uuid.NewV7()
	created := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	tests := []struct {
		name        string
		objectStore bool
	}{
		{"without object store", false},
		{"with object store", true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var got []db.AcceptSnapshotSaveParams
			store := &savedSnapshotFakeStore{
				accept: func(_ context.Context, p db.AcceptSnapshotSaveParams) (db.SavedSnapshot, error) {
					got = append(got, p)
					return db.SavedSnapshot{
						OwnerID: owner, Name: p.Name, SandboxID: p.SandboxID,
						Status: db.SnapshotSaving, ArtifactID: "snap-" + strings.Repeat("a", 32),
						MachineType: "default", CreatedAt: created,
					}, nil
				},
			}
			rec := httptest.NewRecorder()
			savedSnapshotGenerationMux(t, store, tc.objectStore).ServeHTTP(rec,
				savedSnapshotRequest(owner, http.MethodPost, PathSavedSnapshots,
					`{"sandboxId":"bx_23456789","name":"web"}`))
			if rec.Code != http.StatusAccepted {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusAccepted)
			}
			if len(got) != 1 {
				t.Fatalf("store saw %d saves, want 1", len(got))
			}
			if got[0].GenerationBacked != tc.objectStore {
				t.Fatalf("GenerationBacked = %v, want %v", got[0].GenerationBacked, tc.objectStore)
			}
		})
	}
}

// TestSavedSnapshotSaveStoppedRefusals: the store's admission refusals of a
// stopped source's generation-backed save reach the wire as the documented
// 409s: nothing to pin is sandbox_not_ready, a newest generation its owner
// deleted is snapshot_data_expired.
func TestSavedSnapshotSaveStoppedRefusals(t *testing.T) {
	owner := uuid.NewV7()
	tests := []struct {
		name     string
		err      error
		wantCode string
	}{
		{"no completed generation", db.ErrSnapshotSourceNotReady, apierr.CodeSandboxNotReady},
		{"newest generation deleted", db.ErrNewestSnapshotDeleted, apierr.CodeSnapshotDataExpired},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := &savedSnapshotFakeStore{
				accept: func(context.Context, db.AcceptSnapshotSaveParams) (db.SavedSnapshot, error) {
					return db.SavedSnapshot{}, tc.err
				},
			}
			rec := httptest.NewRecorder()
			savedSnapshotGenerationMux(t, store, true).ServeHTTP(rec,
				savedSnapshotRequest(owner, http.MethodPost, PathSavedSnapshots,
					`{"sandboxId":"bx_23456789","name":"web"}`))
			if rec.Code != http.StatusConflict {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusConflict)
			}
			body := snapshotBody(t, rec)
			if body["code"] != tc.wantCode || body["ok"] != false || body["type"] != "sandbox.error" {
				t.Fatalf("error ok=%v type=%v code=%v, want code %s", body["ok"], body["type"], body["code"], tc.wantCode)
			}
		})
	}
}
