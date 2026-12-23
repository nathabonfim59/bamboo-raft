package api

import (
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// delstepsStore holds one owner's operation and its steps.
type delstepsStore struct {
	owner uuid.UUID
	op    db.DeletionOperation
	steps []db.DeletionStep
	fail  error
}

func (s *delstepsStore) DeletionOperation(_ context.Context, owner uuid.UUID, id string) (db.DeletionOperation, error) {
	if s.fail != nil {
		return db.DeletionOperation{}, s.fail
	}
	if owner != s.owner || id != s.op.ID {
		return db.DeletionOperation{}, db.ErrNotFound
	}
	return s.op, nil
}

func (s *delstepsStore) DeletionSteps(_ context.Context, owner uuid.UUID, id string) ([]db.DeletionStep, error) {
	if owner != s.owner || id != s.op.ID {
		return nil, db.ErrNotFound
	}
	return s.steps, nil
}

// delstepsNodeID is a node id that must never reach the answer.
const delstepsNodeID = "node-host-7f3a.on.example.test"

func delstepsFixture() *delstepsStore {
	at := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	opID := "bdop_0123456789abcdef0123456789abcdef"
	key := func(kind db.DeletionStepKind, target string) db.DeletionStepKey {
		return db.DeletionStepKey{OperationID: opID, Kind: kind, Target: target}
	}
	return &delstepsStore{
		owner: coreTestOwner,
		op: db.DeletionOperation{
			ID: opID, OwnerID: coreTestOwner, Kind: db.DeletionSandbox, TargetID: "bx_23456789",
			Reason: db.DeletionExplicit, Status: db.DeletionProcessing, Stage: db.StageRetrying,
			AttemptCount: 3, RequestedAt: at, ExpectedBy: new(at.Add(50 * time.Second)),
		},
		steps: []db.DeletionStep{
			{DeletionStepKey: key(db.StepNode, delstepsNodeID), Done: true, Attempts: 1,
				Evidence: []byte(`{"kind": "erase", "remaining": 0, "at": "2026-12-14T10:00:01Z"}`), DoneAt: new(at.Add(time.Second))},
			{DeletionStepKey: key(db.StepNode, "node-zz"), Wait: db.WaitOffline, Attempts: 4},
			{DeletionStepKey: key(db.StepOutput, ""), Wait: db.WaitTime, Attempts: 1},
			{DeletionStepKey: key(db.StepRecords, ""), Wait: db.WaitDependency},
			{DeletionStepKey: key(db.StepCaches, "node-zz"), Wait: db.WaitDue},
			{DeletionStepKey: key(db.StepCaches, "node-other"), Wait: db.WaitDue},
		},
	}
}

func delstepsServe(t *testing.T, store DeletionStepsStore, id string, owner uuid.UUID) *httptest.ResponseRecorder {
	t.Helper()
	h, err := NewDeletionStepsHandler(DeletionStepsOptions{Store: store, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	RegisterDeletionSteps(mux, h)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, coreTestRequest("GET", "/api/bbraft/deletion-operations/"+id, nil, owner))
	if got := rec.Header().Get("Cache-Control"); got != "no-store" {
		t.Errorf("Cache-Control = %q, want no-store", got)
	}
	ext := compat.LoadFile(t, filepath.Join(compat.Root(t), "api", "bbraft-ext.yaml"))
	if err := ext.Response("bbraftGetDeletionSteps", rec.Code, rec.Header(), rec.Body.Bytes()); err != nil {
		t.Errorf("compat: %v", err)
	}
	return rec
}

// TestDeletionStepsAnswer: the operation with its steps validates against
// api/bbraft-ext.yaml, says no-store, and names nodes by ordinals only.
func TestDeletionStepsAnswer(t *testing.T) {
	store := delstepsFixture()
	rec := delstepsServe(t, store, store.op.ID, coreTestOwner)
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	if body := rec.Body.String(); strings.Contains(body, delstepsNodeID) || strings.Contains(body, "node-zz") || strings.Contains(body, "node-other") {
		t.Fatalf("the answer names a node id: %s", rec.Body)
	}
	var got DeletionStepsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Type != TypeDeletionSteps || got.Operation.ID != store.op.ID || got.Operation.Status != DeletionProcessing {
		t.Fatalf("answer: %+v", got)
	}
	want := []struct{ step, target, status, wait string }{
		{"node", "node-1", "done", ""},
		{"node", "node-2", "pending", "offline"},
		{"output", "", "pending", "time"},
		{"records", "", "pending", "dependency"},
		{"caches", "node-2", "pending", "due"}, // the same node as the second node step
		{"caches", "node-3", "pending", "due"},
	}
	if len(got.Steps) != len(want) {
		t.Fatalf("%d steps, want %d", len(got.Steps), len(want))
	}
	for i, w := range want {
		s := got.Steps[i]
		if s.Step != w.step || s.Target != w.target || s.Status != w.status || s.Wait != w.wait {
			t.Errorf("step %d = %+v, want %+v", i, s, w)
		}
	}
	if string(got.Steps[0].Evidence) == "null" || got.Steps[0].DoneAt == nil {
		t.Errorf("done step without evidence: %+v", got.Steps[0])
	}
	if string(got.Steps[1].Evidence) != "null" || got.Steps[1].DoneAt != nil {
		t.Errorf("pending step with evidence: %+v", got.Steps[1])
	}
}

// TestDeletionStepsRefusals: another owner's operation and an unknown one are
// 404, a storage fault is 500 without its text; every answer says no-store.
func TestDeletionStepsRefusals(t *testing.T) {
	other := uuid.MustParse("018f4b1c-7e2d-7a3b-9c4d-0000000000ff")
	for _, tc := range []struct {
		name  string
		id    string
		owner uuid.UUID
		fail  error
		want  int
	}{
		{"foreign", "bdop_0123456789abcdef0123456789abcdef", other, nil, http.StatusNotFound},
		{"unknown", "bdop_ffffffffffffffffffffffffffffffff", coreTestOwner, nil, http.StatusNotFound},
		{"storage", "bdop_0123456789abcdef0123456789abcdef", coreTestOwner, errors.New("disk on fire at /var/lib"), http.StatusInternalServerError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := delstepsFixture()
			store.fail = tc.fail
			rec := delstepsServe(t, store, tc.id, tc.owner)
			if rec.Code != tc.want {
				t.Fatalf("status %d, want %d: %s", rec.Code, tc.want, rec.Body)
			}
			if strings.Contains(rec.Body.String(), "/var/lib") {
				t.Fatalf("the answer shows the fault: %s", rec.Body)
			}
		})
	}
}
