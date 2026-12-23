package api_test

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/telemetry"
)

const (
	telOwner     = "0191f3a0-0000-7000-8000-000000000001"
	telSecretKey = "PLANTED-TELEMETRY-KEY-3d1"
	telSecretTok = "PLANTED-TELEMETRY-TOKEN-8b2"
)

// telStore is the persistence of the handlers in memory.
type telStore struct {
	mu      sync.Mutex
	targets map[uuid.UUID]*db.TelemetryTarget
	// values holds what a store would seal: the handlers never ask for it.
	values   map[uuid.UUID][]db.TelemetryHeader
	recorded []*db.TelemetryFailure
	records  int
	// fail, when set, is what Set and Delete answer with.
	fail error
}

func newTelStore() *telStore {
	return &telStore{targets: map[uuid.UUID]*db.TelemetryTarget{}, values: map[uuid.UUID][]db.TelemetryHeader{}}
}

func (s *telStore) Telemetry(_ context.Context, owner uuid.UUID) (db.TelemetryTarget, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.targets[owner]
	if !ok {
		return db.TelemetryTarget{}, db.ErrNotFound
	}
	return *t, nil
}

func (s *telStore) SetTelemetry(_ context.Context, owner uuid.UUID, endpoint string, headers []db.TelemetryHeader) (db.TelemetryTarget, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail != nil {
		return db.TelemetryTarget{}, s.fail
	}
	names := []string{}
	for _, h := range headers {
		names = append(names, h.Name)
	}
	gen := int64(1)
	created := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	if old, ok := s.targets[owner]; ok {
		gen, created = old.Generation+1, old.CreatedAt
	}
	s.targets[owner] = &db.TelemetryTarget{Owner: owner, Endpoint: endpoint, HeaderNames: names, Generation: gen, CreatedAt: created}
	s.values[owner] = headers
	return *s.targets[owner], nil
}

func (s *telStore) DeleteTelemetry(_ context.Context, owner uuid.UUID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail != nil {
		return s.fail
	}
	if _, ok := s.targets[owner]; !ok {
		return db.ErrNotFound
	}
	delete(s.targets, owner)
	delete(s.values, owner)
	return nil
}

func (s *telStore) RecordTelemetryTest(_ context.Context, owner uuid.UUID, generation int64, failure *db.TelemetryFailure) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records++
	t, ok := s.targets[owner]
	if !ok || t.Generation != generation {
		return nil
	}
	s.recorded = append(s.recorded, failure)
	now := time.Date(2026, 12, 15, 12, 0, 5, 0, time.UTC)
	if failure == nil {
		t.LastExportAt = &now
		return nil
	}
	t.LastError = &db.TelemetryError{Kind: db.TelemetryMetrics, Message: failure.Message, Status: failure.Status, At: now}
	return nil
}

// telTester answers a test export as told and keeps what it was given.
type telTester struct {
	result   telemetry.Result
	endpoint string
	headers  map[string]string
	calls    int
}

func (t *telTester) Test(_ context.Context, _ uuid.UUID, endpoint string, a db.TelemetryAuth) telemetry.Result {
	t.calls++
	t.endpoint = endpoint
	t.headers = map[string]string{}
	a.Each(func(n, v string) { t.headers[n] = v })
	return t.result
}

type telAPI struct {
	mux    *http.ServeMux
	store  *telStore
	tester *telTester
	logs   *bytes.Buffer
}

func telNew(t *testing.T) telAPI {
	t.Helper()
	logs := &bytes.Buffer{}
	store, tester := newTelStore(), &telTester{result: telemetry.Result{Class: telemetry.ClassOK, Status: 202}}
	handlers, err := api.NewTelemetryHandlers(api.TelemetryOptions{
		Store: store, Tester: tester, Logger: slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	api.RegisterTelemetry(mux, handlers)
	return telAPI{mux: mux, store: store, tester: tester, logs: logs}
}

// call serves a request as the owner's API key, checks the status, no-store and the
// answer against the document's operation.
func (a telAPI) call(t *testing.T, operation, method, body string, status int) *httptest.ResponseRecorder {
	t.Helper()
	return a.callAs(t, operation, method, body, status, auth.Identity{Owner: telOwner, KeyID: "key-1"})
}

func (a telAPI) callAs(t *testing.T, operation, method, body string, status int, identity auth.Identity) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(method, api.PathTelemetry, strings.NewReader(body))
	request = request.WithContext(auth.WithIdentity(request.Context(), identity))
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	recorder := httptest.NewRecorder()
	a.mux.ServeHTTP(recorder, request)
	if recorder.Code != status {
		t.Fatalf("%s: status %d, want %d: %s", method, recorder.Code, status, recorder.Body.String())
	}
	if got := recorder.Header().Get("Cache-Control"); got != "no-store" {
		t.Errorf("%s: Cache-Control = %q", method, got)
	}
	coreCompatAssert(t, coreCompatValidators(t), operation, status, recorder)
	return recorder
}

func members(t *testing.T, rec *httptest.ResponseRecorder) map[string]jsontext.Value {
	t.Helper()
	var m map[string]jsontext.Value
	if err := json.Unmarshal(rec.Body.Bytes(), &m); err != nil {
		t.Fatal(err)
	}
	return m
}

// TestTelemetryFlow: none is null; a PUT saves, runs the test export with the headers it got, and
// answers with the names only; GET shows the same; a DELETE removes it and a second one is 404. The
// header values are in no answer and no log line.
func TestTelemetryFlow(t *testing.T) {
	a := telNew(t)
	rec := a.call(t, "getTelemetry", http.MethodGet, "", http.StatusOK)
	if got := members(t, rec); string(got["telemetry"]) != "null" || string(got["type"]) != `"telemetry.info"` {
		t.Fatalf("none: %s", rec.Body)
	}

	body := fmt.Sprintf(`{"endpoint":"https://otlp.example.com/v1/metrics","headers":{"X-Api-Key":%q,"Authorization":"Bearer %s"}}`, telSecretKey, telSecretTok)
	rec = a.call(t, "setTelemetry", http.MethodPut, body, http.StatusOK)
	var set api.TelemetrySetResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &set); err != nil {
		t.Fatal(err)
	}
	if set.Type != api.TypeTelemetryUpdated || set.Telemetry == nil || set.Telemetry.Endpoint != "https://otlp.example.com" ||
		strings.Join(set.Telemetry.Headers, ",") != "authorization,x-api-key" || set.Telemetry.LastError != nil {
		t.Fatalf("set: %+v", set)
	}
	if !set.Test.OK || set.Test.Status == nil || *set.Test.Status != 202 || set.Test.Message != nil {
		t.Fatalf("test: %+v", set.Test)
	}
	if a.tester.endpoint != "https://otlp.example.com" || a.tester.headers["x-api-key"] != telSecretKey ||
		a.tester.headers["authorization"] != "Bearer "+telSecretTok {
		t.Fatalf("the test export got %q %v", a.tester.endpoint, a.tester.headers)
	}
	rec2 := a.call(t, "getTelemetry", http.MethodGet, "", http.StatusOK)
	var got api.TelemetryResponse
	if err := json.Unmarshal(rec2.Body.Bytes(), &got); err != nil || got.Telemetry == nil || got.Telemetry.LastExportAt == nil {
		t.Fatalf("get: %v %s", err, rec2.Body)
	}
	for name, text := range map[string]string{"put answer": rec.Body.String(), "get answer": rec2.Body.String(), "log": a.logs.String()} {
		if strings.Contains(text, telSecretKey) || strings.Contains(text, telSecretTok) {
			t.Errorf("a header value is in the %s: %s", name, text)
		}
	}
	if !strings.Contains(a.logs.String(), "api: telemetry changed") || strings.Contains(a.logs.String(), "otlp.example.com") {
		t.Errorf("audit line: %s", a.logs)
	}

	rec = a.call(t, "deleteTelemetry", http.MethodDelete, "", http.StatusOK)
	if got := members(t, rec); string(got["telemetry"]) != "null" {
		t.Fatalf("delete: %s", rec.Body)
	}
	a.call(t, "deleteTelemetry", http.MethodDelete, "", http.StatusNotFound)
	if len(a.store.targets) != 0 {
		t.Fatal("the destination is still stored")
	}
}

// TestTelemetryPutReplaces: a second PUT replaces the first, headers included: one that is left
// out is gone.
func TestTelemetryPutReplaces(t *testing.T) {
	a := telNew(t)
	a.call(t, "setTelemetry", http.MethodPut, `{"endpoint":"https://otlp.example.com","headers":{"a":"1","b":"2"}}`, http.StatusOK)
	a.call(t, "setTelemetry", http.MethodPut, `{"endpoint":"https://other.example.com:4318"}`, http.StatusOK)
	rec := a.call(t, "getTelemetry", http.MethodGet, "", http.StatusOK)
	var got api.TelemetryResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Telemetry.Endpoint != "https://other.example.com:4318" || len(got.Telemetry.Headers) != 0 || got.Telemetry.Headers == nil {
		t.Fatalf("%+v", got.Telemetry)
	}
	if len(a.store.values[uuid.MustParse(telOwner)]) != 0 {
		t.Fatal("old headers survived")
	}
}

// TestTelemetryFailedTestStillSaves: a receiver that refuses the test is a saved destination with
// test.ok false, the status, and a fixed text; the last error is recorded for GET. A busy tester
// records nothing.
func TestTelemetryFailedTestStillSaves(t *testing.T) {
	a := telNew(t)
	a.tester.result = telemetry.Result{Class: telemetry.ClassAuth, Status: 401}
	rec := a.call(t, "setTelemetry", http.MethodPut, `{"endpoint":"https://otlp.example.com","headers":{"x":"y"}}`, http.StatusOK)
	var set api.TelemetrySetResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &set); err != nil {
		t.Fatal(err)
	}
	if set.Test.OK || *set.Test.Status != 401 || *set.Test.Message != "the receiver refused the credentials" {
		t.Fatalf("test %+v", set.Test)
	}
	if set.Telemetry.LastError == nil || set.Telemetry.LastError.Message != *set.Test.Message || *set.Telemetry.LastError.Status != 401 {
		t.Fatalf("last error %+v", set.Telemetry.LastError)
	}
	if _, err := a.store.Telemetry(t.Context(), uuid.MustParse(telOwner)); err != nil {
		t.Fatalf("not saved: %v", err)
	}

	// No answer at all: status null.
	a.tester.result = telemetry.Result{Class: telemetry.ClassTimeout}
	rec = a.call(t, "setTelemetry", http.MethodPut, `{"endpoint":"https://otlp.example.com"}`, http.StatusOK)
	if got := members(t, rec); !strings.Contains(string(got["test"]), `"status":null`) {
		t.Fatalf("test %s", got["test"])
	}

	// Busy: saved, said so, nothing recorded.
	records := a.store.records
	a.tester.result = telemetry.Result{Class: telemetry.ClassBusy}
	rec = a.call(t, "setTelemetry", http.MethodPut, `{"endpoint":"https://otlp.example.com"}`, http.StatusOK)
	if err := json.Unmarshal(rec.Body.Bytes(), &set); err != nil || set.Test.OK || set.Test.Message == nil {
		t.Fatalf("busy: %v %+v", err, set.Test)
	}
	if a.store.records != records {
		t.Fatal("a test that did not run was recorded")
	}

	// Rejected records: accepted, with the number in the fixed text.
	a.tester.result = telemetry.Result{Class: telemetry.ClassRejected, Status: 200, Rejected: 3}
	rec = a.call(t, "setTelemetry", http.MethodPut, `{"endpoint":"https://otlp.example.com"}`, http.StatusOK)
	if err := json.Unmarshal(rec.Body.Bytes(), &set); err != nil || !set.Test.OK || *set.Test.Message != "the receiver rejected 3 records" {
		t.Fatalf("rejected: %v %+v", err, set.Test)
	}
}

// TestTelemetryBadPut: every refusal is a 400 that saves nothing, runs no test and shows no value.
func TestTelemetryBadPut(t *testing.T) {
	manyHeaders := map[string]string{}
	for i := range 21 {
		manyHeaders[fmt.Sprintf("h%d", i)] = "v"
	}
	many, _ := json.Marshal(map[string]any{"endpoint": "https://otlp.example.com", "headers": manyHeaders})
	tests := []struct {
		name, body, code string
	}{
		{"not an object", `[]`, "invalid_json"},
		{"no body", ``, "invalid_json"},
		{"unknown member", `{"endpoint":"https://otlp.example.com","x":1}`, "invalid_json"},
		{"no endpoint", `{}`, "invalid_url"},
		{"null endpoint", `{"endpoint":null}`, "invalid_url"},
		{"number endpoint", `{"endpoint":5}`, "invalid_url"},
		{"http", `{"endpoint":"http://otlp.example.com"}`, "invalid_url"},
		{"port 80", `{"endpoint":"https://otlp.example.com:80"}`, "invalid_url"},
		{"port 4317", `{"endpoint":"https://otlp.example.com:4317"}`, "invalid_url"},
		{"private", `{"endpoint":"https://10.0.0.1"}`, "invalid_url"},
		{"loopback name", `{"endpoint":"https://localhost"}`, "invalid_url"},
		{"query", `{"endpoint":"https://otlp.example.com/?k=` + telSecretKey + `"}`, "invalid_url"},
		{"user info", `{"endpoint":"https://u:` + telSecretKey + `@otlp.example.com"}`, "invalid_url"},
		{"headers not an object", `{"endpoint":"https://otlp.example.com","headers":["` + telSecretKey + `"]}`, "invalid_json"},
		{"header value not a string", `{"endpoint":"https://otlp.example.com","headers":{"x":5}}`, "invalid_json"},
		{"21 headers", string(many), "invalid_json"},
		{"bad header name", `{"endpoint":"https://otlp.example.com","headers":{"x y":"` + telSecretKey + `"}}`, "invalid_json"},
		{"own header", `{"endpoint":"https://otlp.example.com","headers":{"Host":"` + telSecretKey + `"}}`, "invalid_json"},
		{"line break in a value", `{"endpoint":"https://otlp.example.com","headers":{"x":"a\r\nX-Evil: ` + telSecretKey + `"}}`, "invalid_json"},
		{"empty value", `{"endpoint":"https://otlp.example.com","headers":{"x":""}}`, "invalid_json"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := telNew(t)
			rec := a.call(t, "setTelemetry", http.MethodPut, tt.body, http.StatusBadRequest)
			var env struct {
				Code string `json:"code"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil || env.Code != tt.code {
				t.Fatalf("code %q (%v), want %q: %s", env.Code, err, tt.code, rec.Body)
			}
			if strings.Contains(rec.Body.String()+a.logs.String(), telSecretKey) {
				t.Fatalf("a value is in the answer or the log: %s", rec.Body)
			}
			if len(a.store.targets) != 0 || a.tester.calls != 0 {
				t.Fatalf("a refused request saved %d or tested %d", len(a.store.targets), a.tester.calls)
			}
		})
	}
}

// TestTelemetryNotFromInsideASandbox: the guest-call identity is refused on all three operations,
// with 403 forbidden, and nothing is read or changed.
func TestTelemetryNotFromInsideASandbox(t *testing.T) {
	a := telNew(t)
	guest := auth.Identity{Owner: telOwner, KeyID: api.GuestCallKeyID}
	a.callAs(t, "getTelemetry", http.MethodGet, "", http.StatusForbidden, guest)
	a.callAs(t, "setTelemetry", http.MethodPut, `{"endpoint":"https://otlp.example.com"}`, http.StatusForbidden, guest)
	a.callAs(t, "deleteTelemetry", http.MethodDelete, "", http.StatusForbidden, guest)
	if len(a.store.targets) != 0 || a.tester.calls != 0 {
		t.Fatal("a guest call changed something")
	}
	// Another account's key sees nothing of this one's.
	a.call(t, "setTelemetry", http.MethodPut, `{"endpoint":"https://otlp.example.com"}`, http.StatusOK)
	request := httptest.NewRequest(http.MethodGet, api.PathTelemetry, nil)
	request = request.WithContext(auth.WithIdentity(request.Context(), auth.Identity{Owner: "0191f3a0-0000-7000-8000-000000000002", KeyID: "k"}))
	rec := httptest.NewRecorder()
	a.mux.ServeHTTP(rec, request)
	if got := members(t, rec); string(got["telemetry"]) != "null" {
		t.Fatalf("another account sees %s", rec.Body)
	}
}

// TestTelemetryNeedsAnIdentity: no identity, no answer from the store.
func TestTelemetryNeedsAnIdentity(t *testing.T) {
	a := telNew(t)
	for _, m := range []string{http.MethodGet, http.MethodPut, http.MethodDelete} {
		rec := httptest.NewRecorder()
		a.mux.ServeHTTP(rec, httptest.NewRequest(m, api.PathTelemetry, strings.NewReader(`{"endpoint":"https://otlp.example.com"}`)))
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("%s: %d", m, rec.Code)
		}
	}
}

// TestTelemetryLockTimeout: a wait for the destination's lock that ran out (SQLSTATE 55P03) is a 503
// sandbox_busy with the retry hint, nothing is tested or saved, and the answer carries no text of the
// database error.
func TestTelemetryLockTimeout(t *testing.T) {
	a := telNew(t)
	a.store.fail = fmt.Errorf("db: set telemetry: %w", &pgconn.PgError{
		Code: "55P03", Message: "canceling statement due to lock timeout", Detail: "PLANTED-DB-DETAIL"})
	for _, tt := range []struct{ operation, method, body string }{
		{"setTelemetry", http.MethodPut, `{"endpoint":"https://otlp.example.com"}`},
		{"deleteTelemetry", http.MethodDelete, ""},
	} {
		rec := a.call(t, tt.operation, tt.method, tt.body, http.StatusServiceUnavailable)
		if rec.Header().Get("Retry-After") == "" || strings.Contains(rec.Body.String(), "PLANTED-DB-DETAIL") ||
			!strings.Contains(rec.Body.String(), `"sandbox_busy"`) {
			t.Errorf("%s: %v %s", tt.operation, rec.Header(), rec.Body)
		}
	}
	if a.tester.calls != 0 {
		t.Fatal("a test export ran after a failed save")
	}
}
