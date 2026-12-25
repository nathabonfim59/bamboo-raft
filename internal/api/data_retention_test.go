package api_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

const retOwner = "0191f3a0-0000-7000-8000-0000000000a1"

// retStore is the retention persistence of the handlers in memory.
type retStore struct {
	mu     sync.Mutex
	policy db.AccountRetention
	sets   int
	queued int
	// queue is what QueueZDR reports.
	queue db.ZDRQueue
	fail  error
	ops   []db.DeletionOperation
	// asked counts the reads of the operations list.
	asked int
}

func (s *retStore) AccountRetention(context.Context, uuid.UUID) (db.AccountRetention, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.policy, s.fail
}

func (s *retStore) SetRetention(_ context.Context, _ uuid.UUID, setting db.RetentionSetting, on bool) (db.AccountRetention, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail != nil {
		return db.AccountRetention{}, s.fail
	}
	s.sets++
	at := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	var col **time.Time
	switch setting {
	case db.RetentionZDR:
		col = &s.policy.ZDREnabledAt
	case db.RetentionSnapshotsOff:
		col = &s.policy.SnapshotsOffAt
	case db.RetentionMonitoringOff:
		col = &s.policy.MonitoringOffAt
	}
	switch {
	case !on:
		*col = nil
	case *col == nil:
		*col = &at
	}
	return s.policy, nil
}

func (s *retStore) QueueZDR(context.Context, uuid.UUID, int) (db.ZDRQueue, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.queued++
	return s.queue, nil
}

func (s *retStore) RetentionImpact(context.Context, uuid.UUID) (db.RetentionImpact, error) {
	return db.RetentionImpact{ArchivedSandboxes: 4, SavedSnapshots: 2}, s.fail
}

func (s *retStore) ZDROperations(_ context.Context, _ uuid.UUID, _ db.SandboxScope, after *db.ZDRCursor, limit int) ([]db.DeletionOperation, *db.ZDRCursor, error) {
	s.mu.Lock()
	s.asked++
	s.mu.Unlock()
	if s.fail != nil {
		return nil, nil, s.fail
	}
	ops := s.ops
	if after != nil {
		for i, op := range ops {
			if op.ID == after.ID {
				ops = ops[i+1:]
				break
			}
		}
	}
	if len(ops) > limit {
		last := ops[limit-1]
		return ops[:limit], &db.ZDRCursor{RequestedAt: last.RequestedAt, ID: last.ID}, nil
	}
	return ops, nil, nil
}

type retAPI struct {
	mux   *http.ServeMux
	store *retStore
	logs  *bytes.Buffer
}

func retNew(t *testing.T) retAPI {
	t.Helper()
	logs := &bytes.Buffer{}
	store := &retStore{}
	handlers, err := api.NewDataRetentionHandlers(api.DataRetentionOptions{
		Store: store, Logger: slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	api.RegisterDataRetention(mux, handlers)
	return retAPI{mux: mux, store: store, logs: logs}
}

func (a retAPI) call(t *testing.T, operation, method, path, body string, status int, identity auth.Identity) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(method, path, strings.NewReader(body))
	request = request.WithContext(auth.WithIdentity(request.Context(), identity))
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	recorder := httptest.NewRecorder()
	a.mux.ServeHTTP(recorder, request)
	if recorder.Code != status {
		t.Fatalf("%s %s: status %d, want %d: %s", method, body, recorder.Code, status, recorder.Body.String())
	}
	if got := recorder.Header().Get("Cache-Control"); got != "no-store" {
		t.Errorf("%s: Cache-Control = %q", method, got)
	}
	if operation != "" {
		coreCompatAssert(t, coreCompatValidators(t), operation, status, recorder)
	}
	return recorder
}

func retKey() auth.Identity { return auth.Identity{Owner: retOwner, KeyID: "key-1"} }

const retPhrase = "delete archived sandbox data"

// TestDataRetentionAPI is the table of the PATCH body: the exact phrase (409 conflict for every
// other one, never echoed), the shape (400 invalid_json), one setting per call, and what each
// accepted body did to the store.
func TestDataRetentionAPI(t *testing.T) {
	for _, test := range []struct {
		name       string
		body       string
		status     int
		code       string
		wantSets   int
		wantQueued int
	}{
		{"enable", `{"enabled":true,"confirmation":"` + retPhrase + `"}`, 200, "", 1, 1},
		{"enable missing phrase", `{"enabled":true}`, 409, apierr.CodeConflict, 0, 0},
		{"enable null phrase", `{"enabled":true,"confirmation":null}`, 400, apierr.CodeInvalidJSON, 0, 0},
		{"enable empty phrase", `{"enabled":true,"confirmation":""}`, 409, apierr.CodeConflict, 0, 0},
		{"enable wrong phrase", `{"enabled":true,"confirmation":"delete everything"}`, 409, apierr.CodeConflict, 0, 0},
		{"enable upper case", `{"enabled":true,"confirmation":"DELETE ARCHIVED SANDBOX DATA"}`, 409, apierr.CodeConflict, 0, 0},
		{"enable leading space", `{"enabled":true,"confirmation":" ` + retPhrase + `"}`, 409, apierr.CodeConflict, 0, 0},
		{"enable trailing space", `{"enabled":true,"confirmation":"` + retPhrase + ` "}`, 409, apierr.CodeConflict, 0, 0},
		{"enable trailing newline", `{"enabled":true,"confirmation":"` + retPhrase + `\n"}`, 409, apierr.CodeConflict, 0, 0},
		{"enable phrase as number", `{"enabled":true,"confirmation":1}`, 400, apierr.CodeInvalidJSON, 0, 0},
		{"disable", `{"enabled":false}`, 200, "", 1, 0},
		{"disable with a phrase", `{"enabled":false,"confirmation":"` + retPhrase + `"}`, 400, apierr.CodeInvalidJSON, 0, 0},
		{"snapshots off", `{"snapshotsOff":true}`, 200, "", 1, 0},
		{"snapshots on", `{"snapshotsOff":false}`, 200, "", 1, 0},
		{"monitoring off", `{"monitoringOff":true}`, 200, "", 1, 0},
		{"setting with a phrase", `{"snapshotsOff":true,"confirmation":"` + retPhrase + `"}`, 400, apierr.CodeInvalidJSON, 0, 0},
		{"two settings", `{"snapshotsOff":true,"monitoringOff":true}`, 400, apierr.CodeInvalidJSON, 0, 0},
		{"enabled and a setting", `{"enabled":false,"snapshotsOff":true}`, 400, apierr.CodeInvalidJSON, 0, 0},
		{"none", `{}`, 400, apierr.CodeInvalidJSON, 0, 0},
		{"unknown member", `{"enabled":false,"extra":1}`, 400, apierr.CodeInvalidJSON, 0, 0},
		{"enabled as string", `{"enabled":"true","confirmation":"` + retPhrase + `"}`, 400, apierr.CodeInvalidJSON, 0, 0},
		{"enabled null", `{"enabled":null}`, 400, apierr.CodeInvalidJSON, 0, 0},
		{"not an object", `[]`, 400, apierr.CodeInvalidJSON, 0, 0},
		{"not json", `{"enabled":`, 400, apierr.CodeInvalidJSON, 0, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			a := retNew(t)
			rec := a.call(t, "updateDataRetention", http.MethodPatch, api.PathDataRetention, test.body, test.status, retKey())
			if a.store.sets != test.wantSets || a.store.queued != test.wantQueued {
				t.Fatalf("sets %d queued %d, want %d and %d", a.store.sets, a.store.queued, test.wantSets, test.wantQueued)
			}
			if test.status != 200 {
				var got struct {
					Code string `json:"code"`
				}
				if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || got.Code != test.code {
					t.Fatalf("code %q (%v), want %q: %s", got.Code, err, test.code, rec.Body)
				}
				if strings.Contains(rec.Body.String(), "sandbox data") || strings.Contains(a.logs.String(), "sandbox data") {
					t.Errorf("the phrase is echoed: %s / %s", rec.Body, a.logs)
				}
			}
		})
	}
}

// TestDataRetentionAnswers: GET and PATCH carry every member, the update adds the queue count and
// irreversibility, enabling twice keeps enabledAt, disabling clears it, and `me` is untouched.
func TestDataRetentionAnswers(t *testing.T) {
	a := retNew(t)
	a.store.queue = db.ZDRQueue{Sandboxes: 3, Snapshots: 1}
	type answer struct {
		Type         string     `json:"type"`
		Enabled      bool       `json:"enabled"`
		EnabledAt    *time.Time `json:"enabledAt"`
		SnapshotsOff bool       `json:"snapshotsOff"`
		Queued       *int       `json:"queuedSandboxes"`
		Irreversible *bool      `json:"acceptedDeletionOperationsIrreversible"`
	}
	read := func(rec *httptest.ResponseRecorder) answer {
		var got answer
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		return got
	}
	got := read(a.call(t, "getDataRetention", http.MethodGet, api.PathDataRetention, "", 200, retKey()))
	if got.Type != "data_retention.info" || got.Enabled || got.EnabledAt != nil || got.Queued != nil || got.Irreversible != nil {
		t.Fatalf("get: %+v", got)
	}
	enable := `{"enabled":true,"confirmation":"` + retPhrase + `"}`
	first := read(a.call(t, "updateDataRetention", http.MethodPatch, api.PathDataRetention, enable, 200, retKey()))
	if first.Type != "data_retention.updated" || !first.Enabled || first.EnabledAt == nil ||
		first.Queued == nil || *first.Queued != 3 || first.Irreversible == nil || !*first.Irreversible {
		t.Fatalf("enable: %+v", first)
	}
	again := read(a.call(t, "updateDataRetention", http.MethodPatch, api.PathDataRetention, enable, 200, retKey()))
	if !again.EnabledAt.Equal(*first.EnabledAt) {
		t.Fatalf("enabling twice moved enabledAt: %v then %v", first.EnabledAt, again.EnabledAt)
	}
	off := read(a.call(t, "updateDataRetention", http.MethodPatch, api.PathDataRetention, `{"enabled":false}`, 200, retKey()))
	if off.Enabled || off.EnabledAt != nil || off.Irreversible == nil || !*off.Irreversible || off.Queued == nil || *off.Queued != 0 {
		t.Fatalf("disable: %+v", off)
	}
	if !strings.Contains(a.logs.String(), "api: data retention changed") {
		t.Errorf("no audit line: %s", a.logs)
	}
}

// TestDataRetentionNotFromInsideASandbox: the guest-call identity is refused with 403 forbidden on
// every route, and nothing is read or changed. A call without an identity is 401.
func TestDataRetentionNotFromInsideASandbox(t *testing.T) {
	a := retNew(t)
	guest := auth.Identity{Owner: retOwner, KeyID: api.GuestCallKeyID}
	a.call(t, "getDataRetention", http.MethodGet, api.PathDataRetention, "", 403, guest)
	a.call(t, "updateDataRetention", http.MethodPatch, api.PathDataRetention,
		`{"enabled":true,"confirmation":"`+retPhrase+`"}`, 403, guest)
	a.call(t, "", http.MethodGet, api.PathDataRetentionImpact, "", 403, guest)
	a.call(t, "", http.MethodGet, api.PathDataRetentionOperations, "", 403, guest)
	if a.store.sets != 0 || a.store.queued != 0 {
		t.Fatal("a guest call changed something")
	}
	request := httptest.NewRequest(http.MethodGet, api.PathDataRetention, nil)
	recorder := httptest.NewRecorder()
	a.mux.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusUnauthorized {
		t.Fatalf("no identity: status %d", recorder.Code)
	}
}

// TestDataRetentionBusy: a lock timeout is a retryable 503 with the hint; another fault is 500
// and its text is in no answer.
func TestDataRetentionBusy(t *testing.T) {
	a := retNew(t)
	a.store.fail = &pgconn.PgError{Code: "55P03"}
	rec503 := a.call(t, "updateDataRetention", http.MethodPatch, api.PathDataRetention, `{"enabled":false}`, http.StatusServiceUnavailable, retKey())
	if rec503.Header().Get("Retry-After") == "" {
		t.Errorf("no Retry-After on the busy answer")
	}
	a.store.fail = errors.New("PLANTED-SQL-TEXT-91c")
	rec := a.call(t, "updateDataRetention", http.MethodPatch, api.PathDataRetention, `{"enabled":false}`, 500, retKey())
	if strings.Contains(rec.Body.String(), "PLANTED") || strings.Contains(a.logs.String(), "PLANTED") {
		t.Errorf("the fault text escaped: %s / %s", rec.Body, a.logs)
	}
}

// TestDataRetentionExtensions: the impact counts and the operations page, with its cursor.
func TestDataRetentionExtensions(t *testing.T) {
	a := retNew(t)
	ext := compat.LoadFile(t, filepath.Join(compat.Root(t), "api", "bbraft-ext.yaml"))
	check := func(operation string, rec *httptest.ResponseRecorder) {
		t.Helper()
		if err := ext.Response(operation, rec.Code, rec.Header(), rec.Body.Bytes()); err != nil {
			t.Fatalf("%s fails the extension document: %v", operation, err)
		}
	}
	rec := a.call(t, "", http.MethodGet, api.PathDataRetentionImpact, "", 200, retKey())
	check("bbraftDataRetentionImpact", rec)
	var impact api.DataRetentionImpactResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &impact); err != nil || impact.ArchivedSandboxes != 4 || impact.SavedSnapshots != 2 {
		t.Fatalf("impact: %v %s", err, rec.Body)
	}
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	for i := range 3 {
		id := "bdop_" + strings.Repeat(string(rune('a'+i)), 32)
		a.store.ops = append(a.store.ops, db.DeletionOperation{
			ID: id, TargetID: "bx_2345678" + string(rune('2'+i)), Kind: db.DeletionSandbox, Reason: db.DeletionZDR,
			Status: db.DeletionPending, RequestedAt: base.Add(-time.Duration(i) * time.Minute),
		})
	}
	rec = a.call(t, "", http.MethodGet, api.PathDataRetentionOperations+"?limit=2", "", 200, retKey())
	check("bbraftDataRetentionOperations", rec)
	var page api.DataRetentionOperationsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil || len(page.Operations) != 2 || page.NextCursor == nil {
		t.Fatalf("page 1: %v %s", err, rec.Body)
	}
	rec = a.call(t, "", http.MethodGet, api.PathDataRetentionOperations+"?limit=2&cursor="+*page.NextCursor, "", 200, retKey())
	check("bbraftDataRetentionOperations", rec)
	var next api.DataRetentionOperationsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &next); err != nil || len(next.Operations) != 1 || next.NextCursor != nil {
		t.Fatalf("page 2: %v %s", err, rec.Body)
	}
	for _, bad := range []string{"?limit=0", "?limit=201", "?limit=x", "?cursor=!!"} {
		check("bbraftDataRetentionOperations", a.call(t, "", http.MethodGet, api.PathDataRetentionOperations+bad, "", 400, retKey()))
	}
}

// TestDataRetentionOperationsRefuseBadCursorID: a cursor whose id is not an
// operation id (bdop_ and 32 lowercase hex digits) is a 400 before the store is
// asked.
func TestDataRetentionOperationsRefuseBadCursorID(t *testing.T) {
	cursor := func(id string) string {
		return base64.RawURLEncoding.EncodeToString([]byte("1765800000000000|" + id))
	}
	for _, id := range []string{
		"bdop_", "bdop_abc", "bdop_" + strings.Repeat("a", 31), "bdop_" + strings.Repeat("a", 33),
		"bdop_" + strings.Repeat("A", 32), "bdop_" + strings.Repeat("g", 32), "bx_23456789",
	} {
		a := retNew(t)
		a.call(t, "", http.MethodGet, api.PathDataRetentionOperations+"?cursor="+cursor(id), "", 400, retKey())
		if a.store.asked != 0 {
			t.Fatalf("cursor id %q: the store was asked %d times, want 0", id, a.store.asked)
		}
	}
	a := retNew(t)
	a.call(t, "", http.MethodGet, api.PathDataRetentionOperations+"?cursor="+cursor("bdop_"+strings.Repeat("a", 32)), "", 200, retKey())
	if a.store.asked != 1 {
		t.Fatalf("a well formed cursor id: the store was asked %d times, want 1", a.store.asked)
	}
}

func TestValidDeletionOperationID(t *testing.T) {
	for id, want := range map[string]bool{
		"bdop_0123456789abcdef0123456789abcdef":  true,
		"bdop_0123456789abcdef0123456789abcde":   false,
		"bdop_0123456789abcdef0123456789abcdeff": false,
		"bdop_0123456789ABCDEF0123456789abcdef":  false,
		"bdop_0123456789abcdef0123456789abcdeg":  false,
		"op_0123456789abcdef0123456789abcdef":    false,
		"":                                       false,
	} {
		if got := api.ValidDeletionOperationID(id); got != want {
			t.Errorf("ValidDeletionOperationID(%q) = %v, want %v", id, got, want)
		}
	}
}
