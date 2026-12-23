package cli

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// eventsTestPath is the events path of the test sandbox.
const eventsTestPath = "/api/v1/sandboxes/" + cliTestSandboxID + "/events"

// eventsTestPage is a events.list body holding events, newest first.
func eventsTestPage(events ...map[string]any) map[string]any {
	if events == nil {
		events = []map[string]any{}
	}
	return map[string]any{"ok": true, "type": api.TypeEventsList, "id": cliTestSandboxID, "events": events}
}

var (
	eventsTestPrompt = map[string]any{
		"id": "prompt_1", "type": "prompt", "timestamp": 1780347055370,
		"data": map[string]any{"prompt": "Run the tests.\nThen \x1b[31msummarize.", "status": "running"},
	}
	eventsTestResponse = map[string]any{
		"id": "response_1", "type": "response", "timestamp": 1780347063427, "extra": "kept",
		"data": map[string]any{"content": "All pass."},
	}
)

const (
	eventsTestPromptLine   = "2026-06-01T20:50:55Z  prompt  Run the tests. Then [31msummarize."
	eventsTestResponseLine = "2026-06-01T20:51:03Z  response  All pass."
)

func eventsTestTTY(opts *Options) { opts.IsTTY = func(io.Writer) bool { return true } }

func TestEventsPrintsOldestFirst(t *testing.T) {
	handler := func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != eventsTestPath || r.URL.RawQuery != "limit=200&sort=desc" {
			t.Errorf("request = %s %s?%s", r.Method, r.URL.Path, r.URL.RawQuery)
		}
		if got := r.Header.Get("If-None-Match"); got != "" {
			t.Errorf("first read sent If-None-Match %q", got)
		}
		cliTestWriteJSON(t, w, http.StatusOK, eventsTestPage(eventsTestResponse, eventsTestPrompt))
	}

	t.Run("human", func(t *testing.T) {
		env := cliTestNew(t, handler, eventsTestTTY)
		if status := env.run(t, "events", cliTestSandboxID); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		want := eventsTestPromptLine + "\n" + eventsTestResponseLine + "\n"
		if got := env.stdout.String(); got != want {
			t.Fatalf("stdout = %q, want %q", got, want)
		}
	})

	t.Run("json", func(t *testing.T) {
		env := cliTestNew(t, handler, eventsTestTTY)
		if status := env.run(t, "events", cliTestSandboxID, "--json"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		lines := cliTestJSONLines(t, env.stdout)
		if len(lines) != 2 || lines[0]["id"] != "prompt_1" || lines[1]["id"] != "response_1" ||
			lines[1]["extra"] != "kept" {
			t.Fatalf("lines = %v", lines)
		}
	})
}

func TestEventsEmptyList(t *testing.T) {
	for _, tc := range []struct {
		name       string
		args       []string
		wantStderr string
	}{
		{"human", []string{"events", cliTestSandboxID}, "no events\n"},
		{"json", []string{"events", cliTestSandboxID, "--json"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
				cliTestWriteJSON(t, w, http.StatusOK, eventsTestPage())
			}, eventsTestTTY)
			if status := env.run(t, tc.args...); status != 0 {
				t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
			}
			if env.stdout.Len() != 0 || env.stderr.String() != tc.wantStderr {
				t.Fatalf("stdout = %q, stderr = %q", env.stdout, env.stderr)
			}
		})
	}
}

// TestEventsFollowPrintsOnlyNewEvents: against a server without the event
// stream, each poll sends the last ETag, a 304 prints nothing, a changed page
// prints only what was not printed, and an interrupt ends the command with
// status 0.
func TestEventsFollowPrintsOnlyNewEvents(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var polls, streams atomic.Int64
	env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == eventsTestPath+"/stream" {
			streams.Add(1)
			http.NotFound(w, r)
			return
		}
		tag := r.Header.Get("If-None-Match")
		page := func(etag string, events ...map[string]any) {
			w.Header().Set("ETag", etag)
			cliTestWriteJSON(t, w, http.StatusOK, eventsTestPage(events...))
		}
		switch n := polls.Add(1); n {
		case 1:
			page(`"one"`, eventsTestPrompt)
		case 2, 3:
			if tag != `"one"` {
				t.Errorf("poll %d sent If-None-Match %q, want %q", n, tag, `"one"`)
			}
			if n == 2 {
				w.WriteHeader(http.StatusNotModified)
				return
			}
			page(`"two"`, eventsTestResponse, eventsTestPrompt)
		default:
			if tag != `"two"` {
				t.Errorf("poll %d sent If-None-Match %q, want %q", n, tag, `"two"`)
			}
			w.WriteHeader(http.StatusNotModified)
			if n == 5 {
				cancel()
			}
		}
	}, eventsTestTTY)

	env.app.SetArgs([]string{"events", cliTestSandboxID, "--follow"})
	if status := env.app.Run(ctx); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	want := eventsTestPromptLine + "\n" + eventsTestResponseLine + "\n"
	if got := env.stdout.String(); got != want {
		t.Fatalf("stdout = %q, want %q", got, want)
	}
	if env.stderr.Len() != 0 {
		t.Errorf("stderr = %q", env.stderr)
	}
	if polls.Load() < 5 {
		t.Errorf("%d polls, want at least 5", polls.Load())
	}
	if streams.Load() != 1 {
		t.Errorf("the stream was tried %d times, want once", streams.Load())
	}
}

// TestEventsFollowInterruptedMidRequest: an interrupt while a poll is waiting
// for the server is a clean exit too.
func TestEventsFollowInterruptedMidRequest(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	env := cliTestNew(t, func(_ http.ResponseWriter, r *http.Request) {
		cancel()
		<-r.Context().Done()
	}, eventsTestTTY)
	if status := env.runContext(ctx, "events", cliTestSandboxID, "-f"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	if env.stdout.Len() != 0 || env.stderr.Len() != 0 {
		t.Errorf("stdout = %q, stderr = %q", env.stdout, env.stderr)
	}
}

func TestEventsFailures(t *testing.T) {
	for _, tc := range []struct {
		name   string
		args   []string
		status int
		body   any
		want   string
	}{
		{"missing sandbox", []string{"events", cliTestSandboxID}, http.StatusNotFound,
			cliTestErrorEnvelope(http.StatusNotFound, "not_found", "not found"), "not_found"},
		{"missing sandbox while following", []string{"events", cliTestSandboxID, "--follow"}, http.StatusNotFound,
			cliTestErrorEnvelope(http.StatusNotFound, "not_found", "not found"), "not_found"},
		{"304 without a tag", []string{"events", cliTestSandboxID}, http.StatusNotModified, nil, "304"},
		{"foreign envelope", []string{"events", cliTestSandboxID}, http.StatusOK,
			map[string]any{"ok": true, "type": "sandbox.list"}, "unexpected response envelope"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
				if tc.body == nil {
					w.WriteHeader(tc.status)
					return
				}
				cliTestWriteJSON(t, w, tc.status, tc.body)
			}, eventsTestTTY)
			if status := env.run(t, tc.args...); status != 1 {
				t.Fatalf("exit status = %d, want 1", status)
			}
			if !strings.Contains(env.stderr.String(), tc.want) {
				t.Errorf("stderr = %q, want it to mention %q", env.stderr, tc.want)
			}
		})
	}
}
