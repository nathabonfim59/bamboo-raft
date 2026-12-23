package api_test

// The events listing over an in-memory store, with every response that has a
// body checked against the v1 API document.

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

const (
	eventsTestSandbox      = "bx_23456789"
	eventsTestOtherSandbox = "bx_98765432"
)

// eventsTestStore has two sandboxes of the compat owner.
type eventsTestStore struct {
	// err, when set, fails every call.
	err error
}

func (s eventsTestStore) Sandbox(_ context.Context, owner uuid.UUID, id string) (db.Sandbox, error) {
	if s.err != nil {
		return db.Sandbox{}, s.err
	}
	if owner.String() != coreCompatOwner || (id != eventsTestSandbox && id != eventsTestOtherSandbox) {
		return db.Sandbox{}, db.ErrNotFound
	}
	return db.Sandbox{ID: id, OwnerID: owner}, nil
}

// ListAgentEventsIn answers an empty page: the agent events themselves are
// tested over Postgres (agents_pg_test.go).
func (s eventsTestStore) ListAgentEventsIn(context.Context, uuid.UUID, string, db.AgentEventsQuery, []string) (db.AgentEventsPage, error) {
	if s.err != nil {
		return db.AgentEventsPage{}, s.err
	}
	return db.AgentEventsPage{}, nil
}

func eventsTestMux(t *testing.T, store api.EventStore, logs *bytes.Buffer) *http.ServeMux {
	t.Helper()
	options := api.EventsOptions{Store: store}
	if logs != nil {
		options.Logger = slog.New(slog.NewTextHandler(logs, nil))
	}
	handler, err := api.NewEventsHandler(options)
	if err != nil {
		t.Fatalf("NewEventsHandler: %v", err)
	}
	mux := http.NewServeMux()
	api.RegisterEvents(mux, handler)
	return mux
}

// eventsTestGet requests target as owner, with ifNoneMatch when not empty.
func eventsTestGet(mux *http.ServeMux, owner, target, ifNoneMatch string) *httptest.ResponseRecorder {
	request := coreCompatRequest(http.MethodGet, target, "", owner)
	if ifNoneMatch != "" {
		request.Header.Set("If-None-Match", ifNoneMatch)
	}
	return snapshotCompatServe(mux, request)
}

func eventsTestTarget(id, query string) string {
	return "/api/v1/sandboxes/" + id + "/events" + query
}

func TestEventsListEmptyAndValid(t *testing.T) {
	mux := eventsTestMux(t, eventsTestStore{}, nil)
	for _, tc := range []struct {
		query string
		limit int
	}{
		{"", 100},
		{"?limit=1", 1},
		{"?limit=200&sort=asc", 200},
		{"?sort=desc&type=prompt,response", 100},
		{"?conversation=0190c3a4-1b2c-7d3e-8f40-000000000001&conversation=0190c3a4-1b2c-7d3e-8f40-000000000002,0190c3a4-1b2c-7d3e-8f40-000000000003", 100},
		// A cursor of the "<timestamp>:<id>" form, without and with padding.
		{"?cursor=" + api.EncodeEventCursor(1700000000000, "ev-1"), 100},
		{"?cursor=" + api.EncodeEventCursor(1700000000000, "ev-12") + "=", 100},
	} {
		recorder := eventsTestGet(mux, coreCompatOwner, eventsTestTarget(eventsTestSandbox, tc.query), "")
		coreCompatAssert(t, coreCompatValidators(t), "events", http.StatusOK, recorder)
		var out api.EventsResponse
		if err := json.Unmarshal(recorder.Body.Bytes(), &out); err != nil {
			t.Fatalf("%q: decode: %v", tc.query, err)
		}
		if !out.OK || out.Type != api.TypeEventsList || out.ID != eventsTestSandbox ||
			out.PageInfo.Limit != tc.limit || out.PageInfo.HasMore || out.PageInfo.NextCursor != nil {
			t.Errorf("%q: response = %+v", tc.query, out)
		}
		// An empty list, not null.
		if !strings.Contains(recorder.Body.String(), `"events":[]`) {
			t.Errorf("%q: body has no empty events array: %s", tc.query, recorder.Body)
		}
	}
}

func TestEventsETagAndNotModified(t *testing.T) {
	mux := eventsTestMux(t, eventsTestStore{}, nil)
	target := eventsTestTarget(eventsTestSandbox, "")
	first := eventsTestGet(mux, coreCompatOwner, target, "")
	etag := first.Header().Get("ETag")
	if first.Code != http.StatusOK || len(etag) < 3 || etag[0] != '"' || etag[len(etag)-1] != '"' {
		t.Fatalf("first: status %d, ETag %q", first.Code, etag)
	}
	// The tag and the bytes are stable across requests.
	for range 20 {
		again := eventsTestGet(mux, coreCompatOwner, target, "")
		if again.Header().Get("ETag") != etag || again.Body.String() != first.Body.String() {
			t.Fatalf("an unchanged page changed: ETag %q then %q", etag, again.Header().Get("ETag"))
		}
	}
	// Another page has another tag.
	other := eventsTestGet(mux, coreCompatOwner, eventsTestTarget(eventsTestOtherSandbox, ""), "")
	if other.Header().Get("ETag") == etag {
		t.Error("two different bodies share an ETag")
	}

	for _, tc := range []struct {
		name, ifNoneMatch string
		status            int
	}{
		{"same tag", etag, http.StatusNotModified},
		{"weak form", "W/" + etag, http.StatusNotModified},
		{"in a list", `"nope", ` + etag, http.StatusNotModified},
		{"any", "*", http.StatusNotModified},
		{"stale tag", `"nope"`, http.StatusOK},
		{"unquoted", strings.Trim(etag, `"`), http.StatusOK},
		{"other page's tag", other.Header().Get("ETag"), http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := eventsTestGet(mux, coreCompatOwner, target, tc.ifNoneMatch)
			if recorder.Code != tc.status {
				t.Fatalf("status = %d, want %d", recorder.Code, tc.status)
			}
			if got := recorder.Header().Get("ETag"); got != etag {
				t.Errorf("ETag = %q, want %q", got, etag)
			}
			if tc.status == http.StatusNotModified && recorder.Body.Len() != 0 {
				t.Errorf("304 has a body: %s", recorder.Body)
			}
		})
	}
}

func TestEventsQueryValidation(t *testing.T) {
	mux := eventsTestMux(t, eventsTestStore{}, nil)
	for _, query := range []string{
		"?cursor=abc",
		"?cursor=",
		// "no-colon"
		"?cursor=bm8tY29sb24",
		// "x:ev-1": not a timestamp
		"?cursor=eDpldi0x",
		// not base64url
		"?cursor=" + api.EncodeEventCursor(1, "a") + "!",
		// an id with a character ids never have
		"?cursor=" + api.EncodeEventCursor(1, "a b"),
		"?conversation=not-a-conversation",
		"?limit=0",
		"?limit=201",
		"?limit=ten",
		"?limit=1&limit=2",
		"?sort=up",
		"?sort=asc&sort=desc",
		"?type=a&type=b",
		"?unknown=1",
		"?limit=%zz",
	} {
		t.Run(query, func(t *testing.T) {
			recorder := eventsTestGet(mux, coreCompatOwner, eventsTestTarget(eventsTestSandbox, query), "")
			coreCompatAssert(t, coreCompatValidators(t), "events", http.StatusBadRequest, recorder)
			webhookTestWantCode(t, recorder, "invalid_query")
			if recorder.Header().Get("ETag") != "" {
				t.Error("a refusal carries an ETag")
			}
		})
	}
}

func TestEventsOwnerScopeAndFailures(t *testing.T) {
	mux := eventsTestMux(t, eventsTestStore{}, nil)
	for name, tc := range map[string]struct {
		owner, id string
		status    int
		code      string
	}{
		"another account": {webhookTestOtherOwner, eventsTestSandbox, http.StatusNotFound, "not_found"},
		"unknown sandbox": {coreCompatOwner, "bx_22222222", http.StatusNotFound, "not_found"},
		"no identity":     {"", eventsTestSandbox, http.StatusUnauthorized, "unauthorized"},
	} {
		t.Run(name, func(t *testing.T) {
			// If-None-Match must not turn a refusal into a 304.
			recorder := eventsTestGet(mux, tc.owner, eventsTestTarget(tc.id, ""), "*")
			coreCompatAssert(t, coreCompatValidators(t), "events", tc.status, recorder)
			webhookTestWantCode(t, recorder, tc.code)
		})
	}

	t.Run("store failure", func(t *testing.T) {
		var logs bytes.Buffer
		failing := eventsTestMux(t, eventsTestStore{err: errors.New("database detail")}, &logs)
		recorder := eventsTestGet(failing, coreCompatOwner, eventsTestTarget(eventsTestSandbox, ""), "")
		coreCompatAssert(t, coreCompatValidators(t), "events", http.StatusInternalServerError, recorder)
		if strings.Contains(recorder.Body.String(), "database detail") {
			t.Error("the response carries the store's error")
		}
		if !strings.Contains(logs.String(), "list events failed") {
			t.Errorf("the failure was not logged: %s", logs.String())
		}
	})
}
