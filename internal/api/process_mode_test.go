package api_test

import (
	"bytes"
	"encoding/json/v2"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// processModeTestLog is a logger whose lines the test reads.
type processModeTestLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *processModeTestLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *processModeTestLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// processModeTestServe sends one request to the pattern's handler.
func processModeTestServe(handler http.Handler, pattern, method, target string) *httptest.ResponseRecorder {
	mux := http.NewServeMux()
	mux.Handle(pattern, handler)
	request := httptest.NewRequest(method, target, nil)
	request = request.WithContext(auth.WithIdentity(request.Context(), auth.Identity{Owner: processTestOwner, KeyID: "key_test"}))
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, request)
	return recorder
}

// processModeTestBody is the answer without its request id.
func processModeTestBody(t *testing.T, recorder *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var body map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatalf("body %q: %v", recorder.Body.String(), err)
	}
	delete(body, "requestId")
	if inner, ok := body["error"].(map[string]any); ok {
		delete(inner, "requestId")
	}
	return body
}

// TestProcessRoutesOnlyDetached: the process routes serve detached commands
// only. The process id of a setup script (mode process) or of an exec command
// (sync, stream) answers what an unknown id answers, logs no error and asks no
// node.
func TestProcessRoutesOnlyDetached(t *testing.T) {
	routes := []struct {
		name    string
		pattern string
		method  string
		suffix  string
		handler func(*testing.T, api.CommandStore, *processTestClient, *slog.Logger) http.Handler
	}{
		{"status", "GET " + api.ProcessStatusPath, http.MethodGet, "", func(t *testing.T, s api.CommandStore, c *processTestClient, l *slog.Logger) http.Handler {
			return processTestStatusHandler(t, s, c, func(o *api.CommandsOptions) { o.Logger = l })
		}},
		{"stop", "DELETE " + api.ProcessStatusPath, http.MethodDelete, "", func(t *testing.T, s api.CommandStore, c *processTestClient, l *slog.Logger) http.Handler {
			return processAttachTestStopHandler(t, s, c, func(o *api.CommandsOptions) { o.Logger = l })
		}},
		{"attach", "GET " + api.CommandAttachPath, http.MethodGet, "/stream", func(t *testing.T, s api.CommandStore, c *processTestClient, l *slog.Logger) http.Handler {
			return processAttachTestHandler(t, s, c, func(o *api.CommandAttachOptions) { o.Logger = l })
		}},
	}
	for _, route := range routes {
		for _, mode := range []db.CommandMode{db.CommandModeProcess, db.CommandModeSync, db.CommandModeStream} {
			t.Run(route.name+"/"+string(mode), func(t *testing.T) {
				store := newProcessTestStore()
				record := processTestRecord(7, db.CommandRunning)
				record.Mode = mode
				store.seed(record)
				client := &processTestClient{}
				log := &processModeTestLog{}
				handler := route.handler(t, store, client, slog.New(slog.NewTextHandler(log, nil)))
				base := "/api/v1/sandboxes/" + processTestSandboxID + "/commands/"
				got := processModeTestServe(handler, route.pattern, route.method, base+"7"+route.suffix)
				unknown := processModeTestServe(handler, route.pattern, route.method, base+"8"+route.suffix)
				if got.Code != http.StatusNotFound || unknown.Code != http.StatusNotFound {
					t.Fatalf("status %d, unknown id %d: %s", got.Code, unknown.Code, got.Body.String())
				}
				if a, b := processModeTestBody(t, got), processModeTestBody(t, unknown); !reflect.DeepEqual(a, b) {
					t.Errorf("answer %v differs from an unknown id's %v", a, b)
				}
				if text := log.String(); strings.Contains(text, "level=ERROR") {
					t.Errorf("error logged: %s", text)
				}
				if start, get := client.counts(); start != 0 || get != 0 {
					t.Errorf("node asked: start %d, get %d", start, get)
				}
			})
		}
	}
}
