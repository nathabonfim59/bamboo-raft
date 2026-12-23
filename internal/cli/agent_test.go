package cli

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
)

// agentCLIPromptText is the text the tests prompt with; no output or error may
// ever repeat it.
const agentCLIPromptText = "SECRET-PROMPT-TEXT fix the tests"

// agentCLIFake is a fake of the agent routes of the v1 API: an ordered list of
// events a hook may change between polls, the status of one prompt run, and
// recorders for what the commands sent.
type agentCLIFake struct {
	t  *testing.T
	mu sync.Mutex

	// events are in position order.
	events []map[string]any
	// convID is the conversation the next prompt answer names.
	convID string
	// statuses are the successive statuses GET /prompts/p1 answers; the last repeats.
	statuses []string
	// onStatus runs under the lock before the n-th (1-based) status answer.
	onStatus func(f *agentCLIFake, n int)

	statusCalls   int
	promptBodies  []map[string]any
	eventQueries  []url.Values
	steerBodies   []map[string]any
	interrupts    []url.Values
	promptCount   int
	promptFailure func(w http.ResponseWriter) bool

	steerStatus int
	steerBody   any

	conversations []map[string]any
}

// agentCLIEvent builds an event.
func agentCLIEvent(id string, ts int64, typ, conv string, data map[string]any) map[string]any {
	return map[string]any{"id": id, "type": typ, "timestamp": ts, "conversationId": conv, "taskId": "p1", "data": data}
}

// agentCLIText builds a response event holding text.
func agentCLIText(id string, ts int64, conv, content string, streaming bool) map[string]any {
	return agentCLIEvent(id, ts, "response", conv, map[string]any{"content": content, "is_streaming": streaming})
}

// agentCLICursor is the cursor of an event map.
func agentCLICursor(e map[string]any) string {
	id, _ := e["id"].(string)
	ts, _ := e["timestamp"].(int64)
	return agentEvent{id: id, timestamp: ts}.cursor()
}

// agentCLINew builds a CLI environment on f. configDir, when not empty, is
// shared between environments so the remembered conversation persists.
func agentCLINew(t *testing.T, f *agentCLIFake, configDir string, mutate func(*Options)) *cliTestEnv {
	t.Helper()
	f.t = t
	return cliTestNew(t, f.handler, func(o *Options) {
		eventsTestTTY(o)
		if configDir != "" {
			o.ConfigDir = configDir
		}
		if mutate != nil {
			mutate(o)
		}
	})
}

func (f *agentCLIFake) handler(w http.ResponseWriter, r *http.Request) {
	base := "/api/v1/sandboxes/" + cliTestSandboxID
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case r.Method == http.MethodGet && r.URL.Path == base+"/events":
		f.serveEvents(w, r)
	case r.Method == http.MethodPost && r.URL.Path == base+"/prompt":
		f.promptCount++
		if f.promptFailure != nil && f.promptFailure(w) {
			return
		}
		var body map[string]any
		if err := json.UnmarshalRead(r.Body, &body); err != nil {
			f.t.Errorf("prompt body: %v", err)
		}
		f.promptBodies = append(f.promptBodies, body)
		cliTestWriteJSON(f.t, w, http.StatusAccepted, map[string]any{
			"ok": true, "type": "prompt.queued", "id": cliTestSandboxID, "promptId": "p1",
			"conversationId": f.convID, "status": "queued", "provider": "opencode", "model": nil,
			"promptRun": map[string]any{"id": "p1", "promptId": "p1", "sandboxId": cliTestSandboxID, "status": "queued", "done": false},
		})
	case r.Method == http.MethodGet && r.URL.Path == base+"/prompts/p1":
		f.statusCalls++
		if f.onStatus != nil {
			f.onStatus(f, f.statusCalls)
		}
		status := f.statuses[min(f.statusCalls, len(f.statuses))-1]
		done := status == "finished" || status == "failed" || status == "interrupted"
		cliTestWriteJSON(f.t, w, http.StatusOK, map[string]any{
			"ok": true, "type": "prompt.run", "id": cliTestSandboxID,
			"promptRun": map[string]any{"id": "p1", "promptId": "p1", "sandboxId": cliTestSandboxID, "status": status, "done": done},
		})
	case r.Method == http.MethodPost && r.URL.Path == base+"/steer":
		var body map[string]any
		if err := json.UnmarshalRead(r.Body, &body); err != nil {
			f.t.Errorf("steer body: %v", err)
		}
		f.steerBodies = append(f.steerBodies, body)
		status := f.steerStatus
		if status == 0 {
			status = http.StatusOK
		}
		cliTestWriteJSON(f.t, w, status, f.steerBody)
	case r.Method == http.MethodPost && r.URL.Path == base+"/interrupt":
		f.interrupts = append(f.interrupts, r.URL.Query())
		cliTestWriteJSON(f.t, w, http.StatusOK, map[string]any{
			"ok": true, "type": "sandbox.interrupted", "id": cliTestSandboxID, "status": "interrupted",
		})
	case r.Method == http.MethodGet && r.URL.Path == base+"/conversations":
		list := f.conversations
		if list == nil {
			list = []map[string]any{}
		}
		cliTestWriteJSON(f.t, w, http.StatusOK, map[string]any{
			"ok": true, "type": "conversation.list", "id": cliTestSandboxID, "conversations": list,
		})
	default:
		f.t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	}
}

// serveEvents answers GET /events from f.events with the filters the CLI uses.
func (f *agentCLIFake) serveEvents(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f.eventQueries = append(f.eventQueries, q)
	list := slices.Clone(f.events)
	if q.Get("sort") != "desc" {
		if cursor := q.Get("cursor"); cursor != "" {
			at := slices.IndexFunc(list, func(e map[string]any) bool { return agentCLICursor(e) == cursor })
			if at < 0 {
				cliTestWriteJSON(f.t, w, http.StatusBadRequest, cliTestErrorEnvelope(http.StatusBadRequest, "invalid_query", "bad cursor"))
				return
			}
			list = list[at+1:]
		}
	}
	list = slices.DeleteFunc(list, func(e map[string]any) bool {
		if typ := q.Get("type"); typ != "" && e["type"] != typ {
			return true
		}
		convs := q["conversation"]
		return len(convs) > 0 && !slices.Contains(convs, e["conversationId"].(string))
	})
	if q.Get("sort") == "desc" {
		slices.Reverse(list)
	}
	if q.Get("limit") == "1" && len(list) > 1 {
		list = list[:1]
	}
	if list == nil {
		list = []map[string]any{}
	}
	cliTestWriteJSON(f.t, w, http.StatusOK, map[string]any{
		"ok": true, "type": "events.list", "id": cliTestSandboxID, "events": list,
	})
}

// agentCLIStatusIs sets the statuses and the old event every follow starts after.
func agentCLIBaseline() []map[string]any {
	return []map[string]any{agentCLIText("old1", 100, "c0", "old text", false)}
}

// agentCLIStreamScript is the turn of TestPromptFollowsToFinished: a reply that
// grows while streaming, is replaced by its whole text, and a tool call.
func agentCLIStreamScript(f *agentCLIFake) {
	f.events = agentCLIBaseline()
	f.convID = "c1"
	f.statuses = []string{"running", "running", "running", "finished"}
	f.onStatus = func(f *agentCLIFake, n int) {
		switch n {
		case 1:
			f.events = append(f.events,
				agentCLIEvent("p1", 200, "prompt", "c1", map[string]any{"prompt": agentCLIPromptText, "status": "running"}),
				agentCLIText("m1", 201, "c1", "Hel", true))
		case 2:
			f.events[2] = agentCLIText("m1", 201, "c1", "Hello wor", true)
		case 3:
			f.events[2] = agentCLIText("m1", 201, "c1", "Hello world", false)
			f.events = append(f.events, agentCLIEvent("m1-tools", 202, "response", "c1", map[string]any{
				"content": "", "tools": []any{map[string]any{"id": "t1", "name": "bash", "input": "ls -la"}},
			}))
		}
	}
}

// TestPromptFollowsToFinished: the reply is printed once although its event is
// replaced twice, the cursor starts after the event before the prompt and
// advances only past finished events, and the command ends with status 0.
func TestPromptFollowsToFinished(t *testing.T) {
	f := &agentCLIFake{}
	agentCLIStreamScript(f)
	env := agentCLINew(t, f, "", nil)
	if status := env.run(t, "prompt", cliTestSandboxID, "--new", agentCLIPromptText); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	want := "queued: p1\nconversation: c1 (new)\nHello world\ntool: bash ls -la\n"
	if got := env.stdout.String(); got != want {
		t.Fatalf("stdout = %q, want %q", got, want)
	}
	if env.stderr.Len() != 0 {
		t.Errorf("stderr = %q", env.stderr)
	}
	queries := f.eventQueries
	if len(queries) != 5 {
		t.Fatalf("%d event reads, want 5: %v", len(queries), queries)
	}
	if queries[0].Get("sort") != "desc" || queries[0].Get("limit") != "1" {
		t.Errorf("baseline read = %v", queries[0])
	}
	old, p1, tools := agentCLICursor(f.events[0]), agentCLICursor(f.events[1]), agentCLICursor(f.events[3])
	for i, wantCursor := range []string{old, p1, p1, tools} {
		q := queries[i+1]
		if q.Get("cursor") != wantCursor || q.Get("sort") != "asc" || !slices.Equal(q["conversation"], []string{"c1"}) {
			t.Errorf("read %d = %v, want cursor %q", i+1, q, wantCursor)
		}
	}
}

func TestPromptFollowsJSON(t *testing.T) {
	f := &agentCLIFake{}
	agentCLIStreamScript(f)
	env := agentCLINew(t, f, "", nil)
	if status := env.run(t, "prompt", cliTestSandboxID, "--json", agentCLIPromptText); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	lines := cliTestJSONLines(t, env.stdout)
	var ids []any
	for _, line := range lines[1:] {
		ids = append(ids, line["id"])
	}
	if len(lines) != 4 || lines[0]["event"] != "queued" || lines[0]["promptId"] != "p1" || lines[0]["conversationId"] != "c1" ||
		!slices.Equal(ids, []any{"p1", "m1", "m1-tools"}) {
		t.Fatalf("lines = %v", lines)
	}
	data, _ := lines[2]["data"].(map[string]any)
	if data["content"] != "Hello world" || data["is_streaming"] != false {
		t.Errorf("reply event = %v", lines[2])
	}
}

// TestPromptEnds: the exit status and the message of each way a prompt ends.
func TestPromptEnds(t *testing.T) {
	for _, tc := range []struct {
		name       string
		final      string
		wantStatus int
		wantErr    string
	}{
		{"finished", "finished", 0, ""},
		{"failed", "failed", 1, "prompt failed: usage exhausted"},
		{"interrupted", "interrupted", 1, "prompt was interrupted"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &agentCLIFake{convID: "c1", events: agentCLIBaseline(), statuses: []string{"running", tc.final}}
			f.onStatus = func(f *agentCLIFake, n int) {
				switch n {
				case 1:
					f.events = append(f.events, agentCLIEvent("p1", 200, "prompt", "c1", map[string]any{"prompt": agentCLIPromptText, "status": "running"}))
				case 2:
					f.events[1] = agentCLIEvent("p1", 200, "prompt", "c1", map[string]any{"prompt": agentCLIPromptText, "status": tc.final, "error": "usage exhausted"})
				}
			}
			env := agentCLINew(t, f, "", nil)
			status := env.run(t, "prompt", cliTestSandboxID, agentCLIPromptText)
			if status != tc.wantStatus {
				t.Fatalf("exit status = %d, want %d, stderr = %s", status, tc.wantStatus, env.stderr)
			}
			if tc.wantErr != "" && !strings.Contains(env.stderr.String(), tc.wantErr) {
				t.Errorf("stderr = %q, want %q", env.stderr, tc.wantErr)
			}
			if strings.Contains(env.stdout.String()+env.stderr.String(), "SECRET-PROMPT-TEXT") {
				t.Errorf("the prompt text was printed: %q %q", env.stdout, env.stderr)
			}
		})
	}
}

func TestPromptDetach(t *testing.T) {
	f := &agentCLIFake{convID: "c1"}
	env := agentCLINew(t, f, "", nil)
	if status := env.run(t, "prompt", cliTestSandboxID, "--detach", "--new", agentCLIPromptText); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	if got, want := env.stdout.String(), "queued: p1\nconversation: c1 (new)\n"; got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}
	if len(f.eventQueries) != 0 || f.statusCalls != 0 {
		t.Errorf("a detached prompt read events (%d) or the run (%d)", len(f.eventQueries), f.statusCalls)
	}
}

func TestPromptRequestBody(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want map[string]any
	}{
		{"text only", []string{agentCLIPromptText}, map[string]any{"prompt": agentCLIPromptText}},
		{"all flags", []string{"--provider", "codex", "--model", "m1", "--reasoning-effort", "high", "--fast", "--new", agentCLIPromptText},
			map[string]any{"prompt": agentCLIPromptText, "provider": "codex", "model": "m1", "reasoningEffort": "high", "fast": true, "new": true}},
		{"fast off", []string{"--fast=false", agentCLIPromptText}, map[string]any{"prompt": agentCLIPromptText, "fast": false}},
		{"ultrafast", []string{"--ultrafast", agentCLIPromptText}, map[string]any{"prompt": agentCLIPromptText, "speed": "ultrafast"}},
		{"speed", []string{"--speed", "standard", agentCLIPromptText}, map[string]any{"prompt": agentCLIPromptText, "speed": "standard"}},
		{"fast with ultrafast", []string{"--fast", "--ultrafast", agentCLIPromptText}, map[string]any{"prompt": agentCLIPromptText, "fast": true, "speed": "ultrafast"}},
		{"resume an id", []string{"--resume", "c9", agentCLIPromptText}, map[string]any{"prompt": agentCLIPromptText, "conversationId": "c9"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &agentCLIFake{convID: "c1"}
			env := agentCLINew(t, f, "", nil)
			args := append([]string{"prompt", cliTestSandboxID, "--detach"}, tc.args...)
			if status := env.run(t, args...); status != 0 {
				t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
			}
			if len(f.promptBodies) != 1 || !mapsEqualJSON(f.promptBodies[0], tc.want) {
				t.Errorf("body = %v, want %v", f.promptBodies, tc.want)
			}
		})
	}
}

// mapsEqualJSON compares two decoded JSON objects.
func mapsEqualJSON(a, b map[string]any) bool {
	left, _ := json.Marshal(a, json.Deterministic(true))
	right, _ := json.Marshal(b, json.Deterministic(true))
	return string(left) == string(right)
}

func TestPromptFromStdin(t *testing.T) {
	f := &agentCLIFake{convID: "c1"}
	env := agentCLINew(t, f, "", func(o *Options) { o.Stdin = strings.NewReader("line one\nline two\n") })
	if status := env.run(t, "prompt", cliTestSandboxID, "--detach", "-"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	if len(f.promptBodies) != 1 || f.promptBodies[0]["prompt"] != "line one\nline two" {
		t.Errorf("body = %v", f.promptBodies)
	}
}

func TestPromptUsageErrors(t *testing.T) {
	for _, tc := range []struct {
		name  string
		args  []string
		stdin string
	}{
		{"new and resume", []string{"prompt", cliTestSandboxID, "--new", "--resume", "c1", "x"}, ""},
		{"ultrafast and speed", []string{"prompt", cliTestSandboxID, "--ultrafast", "--speed", "fast", "x"}, ""},
		{"empty text", []string{"prompt", cliTestSandboxID, "  "}, ""},
		{"empty stdin", []string{"prompt", cliTestSandboxID, "-"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &agentCLIFake{}
			env := agentCLINew(t, f, "", func(o *Options) { o.Stdin = strings.NewReader(tc.stdin) })
			if status := env.run(t, tc.args...); status != 2 {
				t.Fatalf("exit status = %d, want 2, stderr = %s", status, env.stderr)
			}
			if f.promptCount != 0 {
				t.Errorf("a prompt was sent")
			}
		})
	}
}

// TestConversationRemembered: prompt remembers the conversation per sandbox in
// a 0600 file, --resume current and --convo current read it, --new replaces it,
// and "current" without one fails without sending anything.
func TestConversationRemembered(t *testing.T) {
	dir := t.TempDir()
	statePath := filepath.Join(dir, agentStateFile)

	// Nothing remembered yet: current is refused before any request.
	f := &agentCLIFake{convID: "c1"}
	env := agentCLINew(t, f, dir, nil)
	if status := env.run(t, "prompt", cliTestSandboxID, "--detach", "--resume", "current", "x"); status != 1 {
		t.Fatalf("exit status = %d, want 1", status)
	}
	if !strings.Contains(env.stderr.String(), "no conversation is remembered") || f.promptCount != 0 {
		t.Errorf("stderr = %q, prompts = %d", env.stderr, f.promptCount)
	}

	run := func(args ...string) *cliTestEnv {
		t.Helper()
		e := agentCLINew(t, f, dir, nil)
		if status := e.run(t, args...); status != 0 {
			t.Fatalf("%v: exit status = %d, stderr = %s", args, status, e.stderr)
		}
		return e
	}
	run("prompt", cliTestSandboxID, "--detach", "first")
	info, err := os.Stat(statePath)
	if err != nil {
		t.Fatalf("state file: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("state file mode = %v, want 0600", info.Mode().Perm())
	}
	if matches, _ := filepath.Glob(filepath.Join(dir, ".tmp-*")); len(matches) != 0 {
		t.Errorf("temporary files left: %v", matches)
	}
	raw, _ := os.ReadFile(statePath)
	if !strings.Contains(string(raw), `"c1"`) || strings.Contains(string(raw), "first") {
		t.Errorf("state = %s", raw)
	}

	run("prompt", cliTestSandboxID, "--detach", "--resume", "current", "second")
	if got := f.promptBodies[len(f.promptBodies)-1]["conversationId"]; got != "c1" {
		t.Errorf("--resume current sent conversationId %v, want c1", got)
	}

	f.convID = "c2"
	run("prompt", cliTestSandboxID, "--detach", "--new", "third")
	if raw, _ := os.ReadFile(statePath); !strings.Contains(string(raw), `"c2"`) || strings.Contains(string(raw), `"c1"`) {
		t.Errorf("--new did not replace the conversation: %s", raw)
	}

	f.steerBody = agentCLISteered("native")
	run("steer", cliTestSandboxID, "--convo", "current", "go left")
	if got := f.steerBodies[len(f.steerBodies)-1]["conversation"]; got != "c2" {
		t.Errorf("steer --convo current sent %v, want c2", got)
	}
	run("steer", cliTestSandboxID, "go right")
	if got := f.steerBodies[len(f.steerBodies)-1]["conversation"]; got != "c2" {
		t.Errorf("steer without --convo sent %v, want the remembered c2", got)
	}
	run("interrupt", cliTestSandboxID, "--convo", "current")
	if got := f.interrupts[len(f.interrupts)-1].Get("conversation"); got != "c2" {
		t.Errorf("interrupt --convo current sent %q, want c2", got)
	}
	// Another sandbox remembers nothing.
	e := agentCLINew(t, f, dir, nil)
	if status := e.run(t, "events", cliTestSandboxID2, "--convo", "current"); status != 1 ||
		!strings.Contains(e.stderr.String(), "no conversation is remembered") {
		t.Errorf("events on another sandbox: status %d, stderr %q", status, e.stderr)
	}
}

// agentCLISteered is the 200 answer of a steer.
func agentCLISteered(mode string) map[string]any {
	return map[string]any{
		"ok": true, "type": "prompt.steered", "id": cliTestSandboxID, "conversationId": "c2",
		"promptId": "s1", "native": mode == "native", "mode": mode, "status": "steered",
	}
}

func TestSteer(t *testing.T) {
	f := &agentCLIFake{steerBody: agentCLISteered("native")}
	env := agentCLINew(t, f, "", nil)
	if status := env.run(t, "steer", cliTestSandboxID, "--convo", "c2", "go left"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	if got, want := env.stdout.String(), "steered conversation c2: native (native: true)\n"; got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}
	if len(f.steerBodies) != 1 || !mapsEqualJSON(f.steerBodies[0], map[string]any{"message": "go left", "conversation": "c2"}) {
		t.Errorf("body = %v", f.steerBodies)
	}
}

// TestSteerRefusals: each reason of a 409 in words, and no prompt text.
func TestSteerRefusals(t *testing.T) {
	for _, tc := range []struct {
		reason  string
		details map[string]any
		want    string
	}{
		{"turn_ended", map[string]any{"reason": "turn_ended", "lastTurn": map[string]any{"promptId": "p1", "status": "failed"}}, "the turn already ended (failed)"},
		{"turn_not_started", map[string]any{"reason": "turn_not_started"}, "has not started"},
		{"no_turn", map[string]any{"reason": "no_turn"}, "no turn is running in that conversation"},
		{"not_running", map[string]any{"reason": "not_running"}, "the sandbox is not running"},
		{"delivery_failed", map[string]any{"reason": "delivery_failed"}, "was not delivered"},
		{"unknown reason", map[string]any{"reason": "something_new"}, "no turn is running"},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			f := &agentCLIFake{
				steerStatus: http.StatusConflict,
				steerBody:   cliTestErrorEnvelopeWithDetails(http.StatusConflict, "no_running_turn", "no running turn", tc.details),
			}
			env := agentCLINew(t, f, "", nil)
			if status := env.run(t, "steer", cliTestSandboxID, agentCLIPromptText); status != 1 {
				t.Fatalf("exit status = %d, want 1", status)
			}
			if got := env.stderr.String(); !strings.Contains(got, "cannot steer: ") || !strings.Contains(got, tc.want) ||
				strings.Contains(got, "SECRET-PROMPT-TEXT") {
				t.Errorf("stderr = %q, want it to say %q", got, tc.want)
			}
		})
	}
}

func TestInterrupt(t *testing.T) {
	for _, tc := range []struct {
		name      string
		args      []string
		wantQuery string
		wantOut   string
		wantExit  int
	}{
		{"all by default", []string{"interrupt", cliTestSandboxID}, "", "interrupt requested for all conversations\n", 0},
		{"all named", []string{"interrupt", cliTestSandboxID, "--all"}, "", "interrupt requested for all conversations\n", 0},
		{"one conversation", []string{"interrupt", cliTestSandboxID, "--convo", "c7"}, "c7", "interrupt requested for conversation c7\n", 0},
		{"all and convo", []string{"interrupt", cliTestSandboxID, "--all", "--convo", "c7"}, "", "", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &agentCLIFake{}
			env := agentCLINew(t, f, "", nil)
			if status := env.run(t, tc.args...); status != tc.wantExit {
				t.Fatalf("exit status = %d, want %d, stderr = %s", status, tc.wantExit, env.stderr)
			}
			if tc.wantExit != 0 {
				if len(f.interrupts) != 0 {
					t.Errorf("an interrupt was sent")
				}
				return
			}
			if len(f.interrupts) != 1 || f.interrupts[0].Get("conversation") != tc.wantQuery {
				t.Errorf("interrupts = %v, want conversation %q", f.interrupts, tc.wantQuery)
			}
			if env.stdout.String() != tc.wantOut {
				t.Errorf("stdout = %q, want %q", env.stdout, tc.wantOut)
			}
		})
	}
}

func TestConversations(t *testing.T) {
	f := &agentCLIFake{conversations: []map[string]any{
		{"id": "c2", "createdAt": "2026-12-17T10:00:00Z", "lastPromptAt": "2026-12-17T10:05:00Z", "prompts": 3, "running": true,
			"lastHarness": "opencode", "lastModel": "m1", "lastPromptPreview": "Investigate the flaky job", "current": true},
		{"id": "c1", "createdAt": "2026-12-17T09:00:00Z", "lastPromptAt": nil, "prompts": 1, "running": false,
			"lastHarness": nil, "lastModel": nil, "lastPromptPreview": nil, "current": false},
	}}
	dir := t.TempDir()
	if err := (&App{opts: Options{ConfigDir: dir}}).rememberConversation(context.Background(), cliTestSandboxID, "c1"); err != nil {
		t.Fatal(err)
	}

	t.Run("human", func(t *testing.T) {
		env := agentCLINew(t, f, dir, nil)
		if status := env.run(t, "conversations", cliTestSandboxID); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		lines := strings.Split(strings.TrimRight(env.stdout.String(), "\n"), "\n")
		if len(lines) != 3 || !strings.HasPrefix(lines[0], "ID") ||
			!strings.Contains(lines[1], "c2") || !strings.Contains(lines[1], "2026-12-17 10:05") || !strings.Contains(lines[1], "yes") ||
			!strings.Contains(lines[1], "opencode/m1") || !strings.HasSuffix(lines[1], "Investigate the flaky job  [sandbox current]") ||
			!strings.Contains(lines[2], "c1") || !strings.HasSuffix(lines[2], "[remembered]") {
			t.Errorf("stdout = %q", env.stdout)
		}
	})
	t.Run("json", func(t *testing.T) {
		env := agentCLINew(t, f, dir, nil)
		if status := env.run(t, "convos", cliTestSandboxID, "--json"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		lines := cliTestJSONLines(t, env.stdout)
		if len(lines) != 2 || lines[0]["id"] != "c2" || lines[1]["id"] != "c1" || lines[0]["running"] != true {
			t.Errorf("lines = %v", lines)
		}
	})
	t.Run("empty", func(t *testing.T) {
		env := agentCLINew(t, &agentCLIFake{}, "", nil)
		if status := env.run(t, "conversations", cliTestSandboxID); status != 0 || env.stdout.String() != "no conversations\n" {
			t.Errorf("status %d, stdout %q", status, env.stdout)
		}
	})
}

// TestPromptCtrlC: cancelling the context while following stops following,
// says the agent keeps working and how to follow or stop it, and never sends
// an interrupt.
func TestPromptCtrlC(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f := &agentCLIFake{convID: "c1", events: agentCLIBaseline(), statuses: []string{"running"}}
	f.onStatus = func(_ *agentCLIFake, n int) {
		if n == 2 {
			cancel()
		}
	}
	env := agentCLINew(t, f, "", nil)
	if status := env.runContext(ctx, "prompt", cliTestSandboxID, agentCLIPromptText); status != 130 {
		t.Fatalf("exit status = %d, want 130, stderr = %s", status, env.stderr)
	}
	got := env.stderr.String()
	for _, want := range []string{"the agent keeps working", "bbraft events " + cliTestSandboxID + " --follow --convo c1", "bbraft interrupt " + cliTestSandboxID + " --convo c1"} {
		if !strings.Contains(got, want) {
			t.Errorf("stderr = %q, want %q", got, want)
		}
	}
	if len(f.interrupts) != 0 {
		t.Errorf("an interrupt was sent")
	}
}

// TestAgentErrorsNeverHoldTheText: whatever fails, the prompt text stays out of
// stderr, in human and JSON mode.
func TestAgentErrorsNeverHoldTheText(t *testing.T) {
	for _, mode := range []string{"", "--json"} {
		for _, command := range []string{"prompt", "steer"} {
			t.Run(command+mode, func(t *testing.T) {
				f := &agentCLIFake{
					steerStatus: http.StatusBadRequest,
					steerBody:   cliTestErrorEnvelope(http.StatusBadRequest, "invalid_request", "bad request"),
					promptFailure: func(w http.ResponseWriter) bool {
						cliTestWriteJSON(t, w, http.StatusBadRequest, cliTestErrorEnvelope(http.StatusBadRequest, "invalid_request", "bad request"))
						return true
					},
				}
				env := agentCLINew(t, f, "", nil)
				args := []string{command, cliTestSandboxID, agentCLIPromptText}
				if mode != "" {
					args = append(args, mode)
				}
				if status := env.run(t, args...); status != 1 {
					t.Fatalf("exit status = %d, want 1", status)
				}
				if all := env.stdout.String() + env.stderr.String(); strings.Contains(all, "SECRET-PROMPT-TEXT") || !strings.Contains(all, "invalid_request") && !strings.Contains(all, "bad request") {
					t.Errorf("output = %q", all)
				}
			})
		}
	}
}

// TestEventsConvoAndSince: --convo filters the read, and --since prints what
// follows a cursor oldest first.
func TestEventsConvoAndSince(t *testing.T) {
	f := &agentCLIFake{events: []map[string]any{
		agentCLIText("a", 100, "c1", "first", false),
		agentCLIText("b", 101, "c2", "other conversation", false),
		agentCLIText("c", 102, "c1", "second", false),
		agentCLIText("d", 103, "c1", "third", false),
	}}
	t.Run("convo", func(t *testing.T) {
		env := agentCLINew(t, f, "", nil)
		if status := env.run(t, "events", cliTestSandboxID, "--convo", "c2"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		if got := env.stdout.String(); !strings.Contains(got, "other conversation") || strings.Contains(got, "first") {
			t.Errorf("stdout = %q", got)
		}
	})
	t.Run("since", func(t *testing.T) {
		env := agentCLINew(t, f, "", nil)
		if status := env.run(t, "events", cliTestSandboxID, "--since", agentCLICursor(f.events[1]), "--convo", "c1"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		got := env.stdout.String()
		if strings.Contains(got, "first") || strings.Contains(got, "other") ||
			!strings.Contains(got, "second") || strings.Index(got, "second") > strings.Index(got, "third") {
			t.Errorf("stdout = %q", got)
		}
	})
}

// TestAgentStateFileFailuresAreHarmless: a corrupt state file is an empty one.
func TestAgentStateFileFailuresAreHarmless(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, agentStateFile), []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	f := &agentCLIFake{convID: "c1"}
	env := agentCLINew(t, f, dir, nil)
	if status := env.run(t, "prompt", cliTestSandboxID, "--detach", "x"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	if raw, _ := os.ReadFile(filepath.Join(dir, agentStateFile)); !strings.Contains(string(raw), `"c1"`) {
		t.Errorf("state = %s", raw)
	}
}

// TestPromptContinuesRemembered: with no flag a prompt sends the sandbox's
// remembered conversation, --new and --resume send their own, and a 404 for
// the remembered one is reported with the way out, without a retry.
func TestPromptContinuesRemembered(t *testing.T) {
	dir := t.TempDir()
	f := &agentCLIFake{convID: "c1"}
	prompt := func(args ...string) {
		t.Helper()
		e := agentCLINew(t, f, dir, nil)
		if status := e.run(t, append([]string{"prompt", cliTestSandboxID, "--detach"}, args...)...); status != 0 {
			t.Fatalf("%v: exit status = %d, stderr = %s", args, status, e.stderr)
		}
	}
	lastConversation := func() any { return f.promptBodies[len(f.promptBodies)-1]["conversationId"] }

	prompt("one")
	if got := lastConversation(); got != nil {
		t.Errorf("first prompt sent conversationId %v, want none", got)
	}
	prompt("two")
	if got := lastConversation(); got != "c1" {
		t.Errorf("second prompt sent conversationId %v, want the remembered c1", got)
	}
	f.convID = "c2"
	prompt("--new", "three")
	if got := lastConversation(); got != nil {
		t.Errorf("--new sent conversationId %v, want none", got)
	}
	prompt("four")
	if got := lastConversation(); got != "c2" {
		t.Errorf("prompt after --new sent conversationId %v, want c2", got)
	}
	prompt("--resume", "c9", "five")
	if got := lastConversation(); got != "c9" {
		t.Errorf("--resume sent conversationId %v, want c9", got)
	}

	// The server no longer knows the remembered conversation.
	sent := f.promptCount
	f.promptFailure = func(w http.ResponseWriter) bool {
		cliTestWriteJSON(t, w, http.StatusNotFound, cliTestErrorEnvelope(http.StatusNotFound, "not_found", "conversation not found"))
		return true
	}
	env := agentCLINew(t, f, dir, nil)
	if status := env.run(t, "prompt", cliTestSandboxID, "--detach", agentCLIPromptText); status != 1 {
		t.Fatalf("exit status = %d, want 1", status)
	}
	for _, want := range []string{"the remembered conversation c2", "use --new"} {
		if !strings.Contains(env.stderr.String(), want) {
			t.Errorf("stderr = %q, want %q", env.stderr, want)
		}
	}
	if strings.Contains(env.stderr.String(), "SECRET-PROMPT-TEXT") {
		t.Errorf("the prompt text was printed: %q", env.stderr)
	}
	if f.promptCount != sent+1 {
		t.Errorf("%d prompt requests, want exactly one (no silent retry)", f.promptCount-sent)
	}

	// A 404 with nothing remembered is the plain API error.
	f2 := &agentCLIFake{promptFailure: f.promptFailure}
	env = agentCLINew(t, f2, t.TempDir(), nil)
	if status := env.run(t, "prompt", cliTestSandboxID, "--detach", "x"); status != 1 ||
		strings.Contains(env.stderr.String(), "use --new") || !strings.Contains(env.stderr.String(), "not_found") {
		t.Errorf("status %d, stderr = %q", status, env.stderr)
	}
}
