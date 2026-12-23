package cli

// `bbraft events --follow` over the event stream: frames printed as events,
// each event once, reconnect from the last cursor, done, and the polling
// fallback for --prompt against a server without the stream.

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"maps"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// eventsStreamTestLines writes frames as NDJSON.
func eventsStreamTestLines(t *testing.T, w http.ResponseWriter, frames ...map[string]any) {
	t.Helper()
	w.Header().Set("Content-Type", "application/x-ndjson")
	for _, f := range frames {
		line, err := json.Marshal(f)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(append(line, '\n')); err != nil {
			t.Error(err)
		}
	}
}

// eventsStreamTestCursor is the cursor of a test event.
func eventsStreamTestCursor(event map[string]any) string {
	raw, err := json.Marshal(event)
	if err != nil {
		panic(err)
	}
	return parseAgentEvent(raw).cursor()
}

// TestEventsFollowStream: the newest page, then a stream after its newest
// event; deltas and heartbeats print nothing, an event comes once even when
// sent again, and a reconnect frame opens the stream again from its cursor.
func TestEventsFollowStream(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var mu sync.Mutex
	var streamQueries []string
	env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != eventsTestPath+"/stream" {
			cliTestWriteJSON(t, w, http.StatusOK, eventsTestPage(eventsTestPrompt))
			return
		}
		mu.Lock()
		streamQueries = append(streamQueries, r.URL.RawQuery)
		n := len(streamQueries)
		mu.Unlock()
		switch n {
		case 1:
			eventsStreamTestLines(t, w,
				map[string]any{"type": "heartbeat"},
				map[string]any{"type": "text_delta", "conversationId": "c", "promptId": "prompt_1", "messageId": "response_1", "offset": 0, "text": "All"},
				map[string]any{"type": "event", "event": eventsTestResponse, "cursor": "c-response", "streamedMessageIds": []string{"response_1"}},
				map[string]any{"type": "reconnect", "cursor": "c-reconnect"},
			)
		case 2:
			// The prompt again (replaced): printed already.
			eventsStreamTestLines(t, w, map[string]any{"type": "event", "event": eventsTestPrompt, "cursor": "c-again"})
		default:
			cancel()
			<-r.Context().Done()
		}
	}, eventsTestTTY)
	if status := env.runContext(ctx, "events", cliTestSandboxID, "--follow", "--convo", "0190c3a4-1b2c-7d3e-8f40-000000000001"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	want := eventsTestPromptLine + "\n" + eventsTestResponseLine + "\n"
	if got := env.stdout.String(); got != want {
		t.Fatalf("stdout = %q, want %q", got, want)
	}
	mu.Lock()
	defer mu.Unlock()
	conv := "conversation=0190c3a4-1b2c-7d3e-8f40-000000000001"
	wantQueries := []string{
		conv + "&cursor=" + eventsStreamTestCursor(eventsTestPrompt),
		conv + "&cursor=c-reconnect",
		conv + "&cursor=c-again",
	}
	if len(streamQueries) != 3 {
		t.Fatalf("stream queries = %q", streamQueries)
	}
	for i, q := range wantQueries {
		if streamQueries[i] != q {
			t.Errorf("stream %d query = %q, want %q", i+1, streamQueries[i], q)
		}
	}
}

// TestEventsFollowStreamEmptySandbox: with no event yet, the stream starts
// before every event, so nothing written after the page is missed.
func TestEventsFollowStreamEmptySandbox(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var query string
	env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != eventsTestPath+"/stream" {
			cliTestWriteJSON(t, w, http.StatusOK, eventsTestPage())
			return
		}
		query = r.URL.RawQuery
		cancel()
		<-r.Context().Done()
	}, eventsTestTTY)
	if status := env.runContext(ctx, "events", cliTestSandboxID, "--follow"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	if want := "cursor=" + api.EncodeEventCursor(0, "0"); query != want {
		t.Fatalf("stream query = %q, want %q", query, want)
	}
}

// TestEventsFollowPrompt: --prompt streams that prompt from its start and
// exits at done; --json prints the events as the server sent them.
func TestEventsFollowPrompt(t *testing.T) {
	env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != eventsTestPath+"/stream" || r.URL.RawQuery != "promptId=prompt_1" {
			t.Errorf("request = %s?%s", r.URL.Path, r.URL.RawQuery)
			w.WriteHeader(http.StatusTeapot)
			return
		}
		eventsStreamTestLines(t, w,
			map[string]any{"type": "event", "event": eventsTestPrompt, "cursor": "c1"},
			map[string]any{"type": "event", "event": eventsTestResponse, "cursor": "c2"},
			map[string]any{"type": "done", "promptId": "prompt_1", "promptRun": map[string]any{"id": "prompt_1", "status": "finished", "done": true}},
		)
	}, eventsTestTTY)
	if status := env.run(t, "events", cliTestSandboxID, "--follow", "--prompt", "prompt_1", "--json"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	lines := cliTestJSONLines(t, env.stdout)
	if len(lines) != 2 || lines[0]["id"] != "prompt_1" || lines[1]["extra"] != "kept" {
		t.Fatalf("lines = %v", lines)
	}
}

// TestEventsFollowPromptPolling: against a server without the stream,
// --prompt polls the run and the events, prints only that prompt's events and
// exits when the run is done.
func TestEventsFollowPromptPolling(t *testing.T) {
	var mu sync.Mutex
	runReads := 0
	other := map[string]any{"id": "steer_1", "type": "steer", "timestamp": 1780347060000, "taskId": "prompt_2", "data": map[string]any{}}
	prompt := map[string]any{"id": "prompt_1", "type": "prompt", "timestamp": 1780347055370, "taskId": "prompt_1",
		"data": map[string]any{"prompt": "Run the tests.", "status": "running"}}
	response := map[string]any{"id": "response_1", "type": "response", "timestamp": 1780347063427, "taskId": "prompt_1",
		"data": map[string]any{"content": "All pass."}}
	env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case eventsTestPath + "/stream":
			http.NotFound(w, r)
		case "/api/v1/sandboxes/" + cliTestSandboxID + "/prompts/prompt_1":
			mu.Lock()
			runReads++
			done := runReads >= 2
			mu.Unlock()
			cliTestWriteJSON(t, w, http.StatusOK, map[string]any{"ok": true, "type": agentTypePromptRun,
				"promptRun": map[string]any{"id": "prompt_1", "status": map[bool]string{false: "running", true: "finished"}[done], "done": done}})
		case eventsTestPath:
			mu.Lock()
			reads := runReads
			mu.Unlock()
			events := []map[string]any{prompt, other}
			if reads >= 2 {
				events = append(events, response)
			}
			if c := r.URL.Query().Get("cursor"); c != "" {
				for len(events) > 0 && eventsStreamTestCursor(events[0]) != c {
					events = events[1:]
				}
				if len(events) > 0 {
					events = events[1:]
				}
			}
			cliTestWriteJSON(t, w, http.StatusOK, map[string]any{"ok": true, "type": api.TypeEventsList, "id": cliTestSandboxID,
				"events": events, "pageInfo": map[string]any{"nextCursor": nil}})
		default:
			t.Errorf("request = %s", r.URL.Path)
			w.WriteHeader(http.StatusTeapot)
		}
	}, eventsTestTTY)
	if status := env.run(t, "events", cliTestSandboxID, "--follow", "--prompt", "prompt_1"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	got := strings.Split(strings.TrimSpace(env.stdout.String()), "\n")
	if len(got) != 2 || !strings.Contains(got[0], "prompt  Run the tests.") || !strings.Contains(got[1], "response  All pass.") {
		t.Fatalf("stdout = %q", env.stdout)
	}
}

// TestEventsFollowStreamFailures: a stream error frame, an unknown prompt, a
// refusal and --prompt without --follow fail the command.
func TestEventsFollowStreamFailures(t *testing.T) {
	for _, tc := range []struct {
		name    string
		args    []string
		handler http.HandlerFunc
		want    string
	}{
		{"error frame", []string{"events", cliTestSandboxID, "--follow", "--prompt", "prompt_1"}, func(w http.ResponseWriter, _ *http.Request) {
			eventsStreamTestLines(t, w, map[string]any{"type": "error", "error": "http_500", "message": "internal error"})
		}, "internal error"},
		{"unknown prompt", []string{"events", cliTestSandboxID, "--follow", "--prompt", "prompt_9"}, func(w http.ResponseWriter, _ *http.Request) {
			cliTestWriteJSON(t, w, http.StatusNotFound, cliTestErrorEnvelope(http.StatusNotFound, "not_found", "prompt not found"))
		}, "prompt not found"},
		{"prompt without follow", []string{"events", cliTestSandboxID, "--prompt", "prompt_1"}, func(w http.ResponseWriter, r *http.Request) {
			t.Errorf("request %s", r.URL.Path)
		}, "--prompt needs --follow"},
		{"refused", []string{"events", cliTestSandboxID, "--follow", "--prompt", "prompt_1"}, func(w http.ResponseWriter, _ *http.Request) {
			cliTestWriteJSON(t, w, http.StatusForbidden, cliTestErrorEnvelope(http.StatusForbidden, "forbidden", "not allowed here"))
		}, "not allowed here"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := cliTestNew(t, tc.handler, eventsTestTTY)
			if status := env.run(t, tc.args...); status != 1 {
				t.Fatalf("exit status = %d, want 1", status)
			}
			if !strings.Contains(env.stderr.String(), tc.want) {
				t.Errorf("stderr = %q, want it to mention %q", env.stderr, tc.want)
			}
		})
	}
}

// TestEventsFollowStreamRetries: too many open streams (429) waits for the
// server's Retry-After, and a server error is retried with backoff; the
// command goes on and ends at done.
func TestEventsFollowStreamRetries(t *testing.T) {
	var mu sync.Mutex
	var at []time.Time
	env := cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		at = append(at, time.Now())
		n := len(at)
		mu.Unlock()
		switch n {
		case 1:
			w.Header().Set("Retry-After", "1")
			cliTestWriteJSON(t, w, http.StatusTooManyRequests, cliTestErrorEnvelope(http.StatusTooManyRequests, "rate_limited", "too many event streams"))
		case 2:
			cliTestWriteJSON(t, w, http.StatusServiceUnavailable, cliTestErrorEnvelope(http.StatusServiceUnavailable, "http_503", "unavailable"))
		default:
			eventsStreamTestLines(t, w,
				map[string]any{"type": "event", "event": eventsTestPrompt, "cursor": "c1"},
				map[string]any{"type": "done", "promptRun": map[string]any{"id": "prompt_1", "status": "finished", "done": true}},
			)
		}
	}, eventsTestTTY)
	if status := env.run(t, "events", cliTestSandboxID, "--follow", "--prompt", "prompt_1"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	if env.stdout.String() != eventsTestPromptLine+"\n" {
		t.Fatalf("stdout = %q", env.stdout)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(at) != 3 {
		t.Fatalf("%d requests, want 3", len(at))
	}
	if wait := at[1].Sub(at[0]); wait < time.Second {
		t.Errorf("retried after %v, before the Retry-After of 1 s", wait)
	}
}

// TestEventsFollowStreamAfterStreamingReply: a reply still being written on
// the first page is not taken as printed, and the stream starts before it, so
// its final form is printed when it comes.
func TestEventsFollowStreamAfterStreamingReply(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	streaming := map[string]any{
		"id": "response_1", "type": "response", "timestamp": 1780347063427,
		"data": map[string]any{"content": "All", "is_streaming": true},
	}
	var query string
	env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != eventsTestPath+"/stream" {
			cliTestWriteJSON(t, w, http.StatusOK, eventsTestPage(streaming, eventsTestPrompt))
			return
		}
		if query != "" {
			cancel()
			<-r.Context().Done()
			return
		}
		query = r.URL.RawQuery
		eventsStreamTestLines(t, w,
			map[string]any{"type": "event", "event": eventsTestPrompt, "cursor": "c1"},
			map[string]any{"type": "event", "event": eventsTestResponse, "cursor": "c2", "streamedMessageIds": []string{"response_1"}},
		)
	}, eventsTestTTY)
	if status := env.runContext(ctx, "events", cliTestSandboxID, "--follow"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	lines := strings.Split(strings.TrimSpace(env.stdout.String()), "\n")
	// The page printed the prompt and the reply so far; the stream adds the
	// final reply once, not the prompt again.
	if len(lines) != 3 || lines[0] != eventsTestPromptLine || lines[2] != eventsTestResponseLine {
		t.Fatalf("stdout = %q", env.stdout)
	}
	if want := "cursor=" + api.EncodeEventCursor(1780347063426, "0"); query != want {
		t.Errorf("stream query = %q, want %q (before the streaming reply)", query, want)
	}
}

// TestEventStreamPrintedBounded: the printed set remembers each event once and
// the last eventStreamPrintedMax of them, forgetting the oldest first.
func TestEventStreamPrintedBounded(t *testing.T) {
	printed := newEventStreamPrinted()
	printed.add("a")
	printed.add("a")
	if len(printed.order) != 1 {
		t.Fatalf("an event added twice is kept twice: %v", printed.order)
	}
	for i := range eventStreamPrintedMax {
		printed.add(fmt.Sprint(i))
	}
	if printed.has("a") || !printed.has("0") || !printed.has(fmt.Sprint(eventStreamPrintedMax-1)) {
		t.Fatal("the oldest event is not the one forgotten")
	}
	if len(printed.seen) != eventStreamPrintedMax || len(printed.order) != eventStreamPrintedMax {
		t.Fatalf("remembers %d/%d events, want %d", len(printed.seen), len(printed.order), eventStreamPrintedMax)
	}
}

// TestEventsFollowStreamReplacementsOnce: an event is printed once, as the
// listing without the stream prints it: its replacement is not printed, the
// first frame of the stream or a later one, after the cursor passed it.
func TestEventsFollowStreamReplacementsOnce(t *testing.T) {
	replaced := maps.Clone(eventsTestPrompt)
	replaced["data"] = map[string]any{"prompt": "Run the tests.", "status": "finished"}
	for _, tc := range []struct {
		name   string
		frames []map[string]any
	}{
		{"first frame", []map[string]any{
			{"type": "event", "event": replaced, "cursor": eventsStreamTestCursor(eventsTestPrompt)},
			{"type": "event", "event": eventsTestResponse, "cursor": eventsStreamTestCursor(eventsTestResponse)},
		}},
		{"after the cursor passed it", []map[string]any{
			{"type": "event", "event": eventsTestResponse, "cursor": eventsStreamTestCursor(eventsTestResponse)},
			{"type": "event", "event": replaced, "cursor": eventsStreamTestCursor(eventsTestResponse)},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var once sync.Once
			env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != eventsTestPath+"/stream" {
					cliTestWriteJSON(t, w, http.StatusOK, eventsTestPage(eventsTestPrompt))
					return
				}
				first := false
				once.Do(func() { first = true })
				if !first {
					cancel()
					<-r.Context().Done()
					return
				}
				eventsStreamTestLines(t, w, tc.frames...)
			}, eventsTestTTY)
			if status := env.runContext(ctx, "events", cliTestSandboxID, "--follow"); status != 0 {
				t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
			}
			want := eventsTestPromptLine + "\n" + eventsTestResponseLine + "\n"
			if got := env.stdout.String(); got != want {
				t.Fatalf("stdout = %q, want %q", got, want)
			}
		})
	}
}
