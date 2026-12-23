package agentrunner

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// coreEnv is a runner with a fake control plane, started inside the
// current synctest bubble without a listener: commands go to its handler.
type coreEnv struct {
	t    *testing.T
	r    *Runner
	cp   *fakeControlPlane
	dir  string
	logs *coreLogBuffer
	stop func()
}

// coreLogBuffer is a log destination safe for concurrent writes.
type coreLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *coreLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *coreLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// coreStart starts a runner on dir (a fresh temporary directory when
// empty). opts.StateDir, Home, Caller (the control plane), LoadEnv and Log
// are filled in when not set. Every harness counts as configured at the start
// of a run: see [coreStartChecked] for the check.
func coreStart(t *testing.T, cp *fakeControlPlane, dir string, opts Options) *coreEnv {
	t.Helper()
	return coreStartWith(t, cp, dir, opts, false)
}

// coreStartChecked is [coreStart] with the check of a harness's credential at
// the start of a run in force, as in the agent server.
func coreStartChecked(t *testing.T, cp *fakeControlPlane, dir string, opts Options) *coreEnv {
	t.Helper()
	return coreStartWith(t, cp, dir, opts, true)
}

func coreStartWith(t *testing.T, cp *fakeControlPlane, dir string, opts Options, checkConfig bool) *coreEnv {
	t.Helper()
	if dir == "" {
		dir = t.TempDir()
	}
	logs := &coreLogBuffer{}
	opts.StateDir, opts.Home = dir, dir
	if opts.Caller == nil {
		opts.Caller = cp
	}
	if opts.LoadEnv == nil {
		opts.LoadEnv = func() ([]string, error) { return []string{"PATH=/usr/bin", "SECRET_KEY=s3cr3t-value"}, nil }
	}
	if opts.ProcessEnv == nil {
		opts.ProcessEnv = func() []string { return []string{"PATH=/usr/bin"} }
	}
	if opts.Log == nil {
		opts.Log = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	r, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	r.skipConfigCheck = !checkConfig
	ctx, cancel := context.WithCancel(t.Context())
	sent := r.start(ctx)
	var once sync.Once
	e := &coreEnv{t: t, r: r, cp: cp, dir: dir, logs: logs}
	e.stop = func() { once.Do(func() { r.shutdown(cancel, sent) }) }
	t.Cleanup(e.stop)
	synctest.Wait()
	return e
}

// coreSettle lets the sender deliver everything queued so far.
func coreSettle() {
	time.Sleep(2 * time.Second)
	synctest.Wait()
}

// command sends a command with the runner's token.
func (e *coreEnv) command(cmd agentwire.Command) (int, []byte) {
	e.t.Helper()
	body, err := json.Marshal(&cmd)
	if err != nil {
		e.t.Fatal(err)
	}
	return e.raw(http.MethodPost, agentwire.PathCommands, body, agentwire.BearerHeader(e.r.token))
}

// raw sends a request to the runner's handler.
func (e *coreEnv) raw(method, path string, body []byte, auth string) (int, []byte) {
	req := httptest.NewRequest(method, path, bytes.NewReader(body))
	if auth != "" {
		req.Header.Set(agentwire.TokenHeader, auth)
	}
	rec := httptest.NewRecorder()
	e.r.Handler().ServeHTTP(rec, req)
	return rec.Code, rec.Body.Bytes()
}

// prompt sends a prompt command and expects 202.
func (e *coreEnv) prompt(id, conv string, newConv bool, text string, p agentwire.Provider) {
	e.t.Helper()
	status, body := e.command(corePromptCmd(id, conv, newConv, text, p))
	if status != http.StatusAccepted {
		e.t.Fatalf("prompt %s: status %d %s", id, status, body)
	}
	synctest.Wait()
}

// steer sends a steer command and decodes the answer.
func (e *coreEnv) steer(id, conv, msg string) (int, agentwire.SteerResult, agentwire.SteerRefused) {
	e.t.Helper()
	status, body := e.command(agentwire.Command{ID: id, Kind: agentwire.CommandSteer,
		Steer: &agentwire.SteerCommand{ConversationID: conv, Message: msg}})
	var ok agentwire.SteerResult
	var refused agentwire.SteerRefused
	if status == http.StatusOK {
		mustUnmarshal(e.t, body, &ok)
	} else {
		mustUnmarshal(e.t, body, &refused)
	}
	synctest.Wait()
	return status, ok, refused
}

func mustUnmarshal(t *testing.T, data []byte, v any) {
	t.Helper()
	if err := json.Unmarshal(data, v); err != nil {
		t.Fatalf("decode %s: %v", data, err)
	}
}

func corePromptCmd(id, conv string, newConv bool, text string, p agentwire.Provider) agentwire.Command {
	return agentwire.Command{ID: id, Kind: agentwire.CommandPrompt, Prompt: &agentwire.PromptCommand{
		ConversationID: conv, NewConversation: newConv, Provider: p, Prompt: text,
	}}
}

func coreConv() string { return uuid.NewV7().String() }

// TestPromptRun runs one prompt through a turn with text, tools and a
// session id, and checks every item, the conversation on disk and the
// session handed to the next turn.
func TestPromptRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cp := newFakeControlPlane()
		h := newFakeHarness(agentwire.ProviderClaude, true)
		e := coreStart(t, cp, "", Options{Harnesses: []Harness{h}})
		if cp.helloCount() != 1 {
			t.Fatalf("hellos = %d, want 1", cp.helloCount())
		}
		conv := coreConv()
		e.prompt("p1", conv, true, "Fix the failing test.", agentwire.ProviderClaude)
		tr := coreNextTurn(t, h)
		if tr.spec.Prompt != "Fix the failing test." || tr.spec.SessionID != "" || tr.spec.Cwd != e.dir || tr.spec.Continuation {
			t.Fatalf("first spec = %+v", tr.spec)
		}
		if !slices.Contains(tr.spec.Env, "SECRET_KEY=s3cr3t-value") {
			t.Fatal("the turn did not get the sandbox environment")
		}
		tr.emit(
			TurnStarted{Model: "model-x"},
			SessionLearned{ID: "sess-1"},
			TextDelta{MessageID: "msg_1", Text: "Hé"},
			TextDelta{MessageID: "msg_1", Text: "😀x"},
			TextDelta{MessageID: "msg_1", Text: "!"},
			ToolCall{MessageID: "msg_1", CallID: "call_1", Name: "Bash", Input: []byte(`{"command":"ls"}`)},
			ToolResult{CallID: "call_1", Content: "ok"},
			MessageDone{MessageID: "msg_1", Text: "Hé😀x!"},
		)
		tr.finish()
		coreSettle()

		_, _, items := cp.snapshot()
		if got := coreRuns(items, "p1"); !slices.Equal(got, []string{"running", "finished"}) {
			t.Fatalf("runs = %q", got)
		}
		var offsets []int64
		for _, it := range coreItems(items, agentwire.ItemDelta) {
			if it.Delta.MessageID != "msg_1" || it.Delta.EventID != "msg_1" || it.Delta.PromptID != "p1" || it.Delta.ConversationID != conv {
				t.Fatalf("delta = %+v", it.Delta)
			}
			offsets = append(offsets, it.Delta.Offset)
		}
		if !slices.Equal(offsets, []int64{0, 2, 5}) {
			t.Fatalf("delta offsets = %v, want [0 2 5] (UTF-16 units)", offsets)
		}
		// The store takes a delta only onto a response event stored with
		// is_streaming true: the message's event opens streaming and empty
		// before its first delta, and closes with the whole text.
		var versions []responseData
		firstDelta, firstOpen := -1, -1
		for i, it := range items {
			switch {
			case it.Delta != nil && firstDelta < 0:
				firstDelta = i
			case it.Event != nil && it.Event.ID == "msg_1":
				var d responseData
				mustUnmarshal(t, it.Event.Data, &d)
				versions = append(versions, d)
				if firstOpen < 0 {
					firstOpen = i
				}
			}
		}
		if len(versions) != 2 || !versions[0].IsStreaming || versions[0].Content != "" || versions[1].IsStreaming || firstOpen > firstDelta {
			t.Fatalf("text event versions %+v (open at %d, first delta at %d)", versions, firstOpen, firstDelta)
		}
		// The prompt event's id is the prompt id, so it replaces the queued
		// one the control plane wrote; it goes out running, then ended.
		var statuses []agentwire.PromptStatus
		for _, it := range coreItems(items, agentwire.ItemEvent) {
			if it.Event.Type != agentwire.EventPrompt {
				continue
			}
			var d promptData
			mustUnmarshal(t, it.Event.Data, &d)
			if it.Event.ID != "p1" || it.Event.TaskID != "p1" || it.Event.ConversationID != conv {
				t.Fatalf("prompt event %+v", it.Event)
			}
			statuses = append(statuses, d.Status)
		}
		if !slices.Equal(statuses, []agentwire.PromptStatus{agentwire.PromptRunning, agentwire.PromptFinished}) {
			t.Fatalf("prompt event statuses = %v", statuses)
		}
		var text responseData
		ev := coreLastEvent(items, "msg_1")
		mustUnmarshal(t, ev.Data, &text)
		if text.Content != "Hé😀x!" || text.IsStreaming || text.Model != "model-x" || ev.TaskID != "p1" || ev.ConversationID != conv {
			t.Fatalf("final text event = %+v %+v", ev, text)
		}
		var tools struct {
			Tools []struct {
				Use    toolUse `json:"use"`
				Result struct {
					ToolUseID string `json:"tool_use_id"`
					Content   string `json:"content"`
				} `json:"result"`
			} `json:"tools"`
		}
		mustUnmarshal(t, coreLastEvent(items, "msg_1-tools").Data, &tools)
		if len(tools.Tools) != 1 || tools.Tools[0].Use.Name != "Bash" || tools.Tools[0].Result.Content != "ok" || tools.Tools[0].Result.ToolUseID != "call_1" {
			t.Fatalf("tools event = %+v", tools)
		}
		var prompt promptData
		mustUnmarshal(t, coreLastEvent(items, "p1").Data, &prompt)
		if prompt.Status != agentwire.PromptFinished || prompt.Prompt != "Fix the failing test." {
			t.Fatalf("prompt event = %+v", prompt)
		}
		convs := coreItems(items, agentwire.ItemConversation)
		if len(convs) != 1 || convs[0].Conversation.Prompts != 1 || convs[0].Conversation.LastModel != "model-x" ||
			convs[0].Conversation.LastPromptPreview != "Fix the failing test." {
			t.Fatalf("conversation items = %+v", convs)
		}

		e.prompt("p2", conv, false, "Now add tests", agentwire.ProviderClaude)
		tr = coreNextTurn(t, h)
		if tr.spec.SessionID != "sess-1" {
			t.Fatalf("second turn session = %q, want sess-1", tr.spec.SessionID)
		}
		tr.finish()
		coreSettle()
		m, err := e.r.store.load(conv)
		if err != nil || m.Prompts != 2 || m.LastTurn == nil || m.LastTurn.PromptID != "p2" {
			t.Fatalf("meta = %+v, %v", m, err)
		}
		e.stop()
		coreNoSecrets(t, e, "Fix the failing test.", "Now add tests", "s3cr3t-value")
	})
}

// coreNoSecrets checks that the log holds neither the token nor any of the
// texts.
func coreNoSecrets(t *testing.T, e *coreEnv, texts ...string) {
	t.Helper()
	logs := e.logs.String()
	for _, s := range append(texts, e.r.token) {
		if strings.Contains(logs, s) {
			t.Fatal("the log holds a secret or a prompt text")
		}
	}
}

// TestPromptUnknownConversation fails a prompt for a conversation that is
// not on disk without the new-conversation flag.
func TestPromptUnknownConversation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cp := newFakeControlPlane()
		h := newFakeHarness(agentwire.ProviderClaude, true)
		e := coreStart(t, cp, "", Options{Harnesses: []Harness{h}})
		e.prompt("p1", coreConv(), false, "hello", agentwire.ProviderClaude)
		coreSettle()
		coreNoTurn(t, h)
		_, _, items := cp.snapshot()
		got := coreRuns(items, "p1")
		if len(got) != 1 || !strings.HasPrefix(got[0], "failed:") || !strings.Contains(got[0], "unknown") {
			t.Fatalf("runs = %q, want one failed run saying the conversation is unknown", got)
		}
	})
}

// TestPromptMissingHarness fails a prompt for a provider without adapter,
// and installs a missing harness before its first turn.
func TestPromptMissingHarness(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cp := newFakeControlPlane()
		h := newFakeHarness(agentwire.ProviderClaude, true)
		h.installed, h.installOut = false, "fetching\ninstalled 1.0.0\n"
		e := coreStart(t, cp, "", Options{Harnesses: []Harness{h}})
		e.prompt("p1", coreConv(), true, "hello", agentwire.ProviderCodex)
		e.prompt("p2", coreConv(), true, "hello", agentwire.ProviderClaude)
		coreNextTurn(t, h).finish()
		coreSettle()
		_, _, items := cp.snapshot()
		if got := coreRuns(items, "p1"); len(got) != 1 || !strings.Contains(got[0], "not available") {
			t.Fatalf("runs of p1 = %q", got)
		}
		if got := coreRuns(items, "p2"); !slices.Equal(got, []string{"running", "finished"}) {
			t.Fatalf("runs of p2 = %q", got)
		}
		installs := 0
		for _, it := range coreItems(items, agentwire.ItemEvent) {
			if it.Event.TaskID == "p2" && strings.HasSuffix(it.Event.ID, toolsSuffix) &&
				bytes.Contains(it.Event.Data, []byte("bbraft-agents install claude")) &&
				bytes.Contains(it.Event.Data, []byte("installed 1.0.0")) {
				installs++
			}
		}
		h.mu.Lock()
		n := h.installs
		h.mu.Unlock()
		if installs == 0 || n != 1 {
			t.Fatalf("install events = %d, installs = %d", installs, n)
		}
	})
}

// TestQueueOrderAndCap runs one turn at a time per conversation, in arrival
// order, and at most the cap at once.
func TestQueueOrderAndCap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cp := newFakeControlPlane()
		cp.maxParallel = 2
		h := newFakeHarness(agentwire.ProviderClaude, true)
		e := coreStart(t, cp, "", Options{Harnesses: []Harness{h}})
		a, b, c := coreConv(), coreConv(), coreConv()
		e.prompt("a1", a, true, "a1", agentwire.ProviderClaude)
		e.prompt("a2", a, false, "a2", agentwire.ProviderClaude)
		e.prompt("b1", b, true, "b1", agentwire.ProviderClaude)
		e.prompt("c1", c, true, "c1", agentwire.ProviderClaude)
		turns := map[string]*fakeTurn{}
		for range 2 {
			tr := coreNextTurn(t, h)
			turns[tr.spec.Prompt] = tr
		}
		synctest.Wait()
		coreNoTurn(t, h)
		if turns["a1"] == nil || turns["b1"] == nil {
			t.Fatalf("first turns = %v, want a1 and b1", slices.Collect(maps.Keys(turns)))
		}
		turns["a1"].finish()
		synctest.Wait()
		if tr := coreNextTurn(t, h); tr.spec.Prompt != "a2" {
			t.Fatalf("after a1 started %q, want a2 (its conversation's next, oldest waiting)", tr.spec.Prompt)
		} else {
			turns["a2"] = tr
		}
		synctest.Wait()
		coreNoTurn(t, h)
		turns["b1"].finish()
		synctest.Wait()
		if tr := coreNextTurn(t, h); tr.spec.Prompt != "c1" {
			t.Fatalf("after b1 started %q, want c1", tr.spec.Prompt)
		} else {
			tr.finish()
		}
		turns["a2"].finish()
		coreSettle()
	})
}

// TestCapFromEnvironment lets the sandbox environment's variable override
// the control plane's cap.
func TestCapFromEnvironment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cp := newFakeControlPlane()
		cp.maxParallel = 4
		h := newFakeHarness(agentwire.ProviderClaude, true)
		e := coreStart(t, cp, "", Options{Harnesses: []Harness{h}, LoadEnv: func() ([]string, error) {
			return []string{ParallelEnv + "=1"}, nil
		}})
		e.prompt("a1", coreConv(), true, "a1", agentwire.ProviderClaude)
		e.prompt("b1", coreConv(), true, "b1", agentwire.ProviderClaude)
		first := coreNextTurn(t, h)
		synctest.Wait()
		coreNoTurn(t, h)
		first.finish()
		coreNextTurn(t, h).finish()
		coreSettle()
	})
}

func TestParallelFromEnv(t *testing.T) {
	tests := []struct {
		env   []string
		alias string
		want  int
	}{
		{nil, "", 0},
		{[]string{ParallelEnv + "=3"}, "", 3},
		{[]string{ParallelEnv + "= 7 "}, "", 7},
		{[]string{ParallelEnv + "=0"}, "", 0},
		{[]string{ParallelEnv + "=-2"}, "", 0},
		{[]string{ParallelEnv + "=many"}, "", 0},
		{[]string{ParallelEnv + "=3", ParallelEnv + "=5"}, "", 5},
		{[]string{"OTHER_PARALLEL=6"}, "", 0},
		{[]string{"OTHER_PARALLEL=6"}, "OTHER_PARALLEL", 6},
		{[]string{"OTHER_PARALLEL=6", ParallelEnv + "=2"}, "OTHER_PARALLEL", 2},
		{[]string{"OTHER_PARALLEL=6", ParallelEnv + "=x"}, "OTHER_PARALLEL", 6},
	}
	for _, tt := range tests {
		if got := parallelFromEnv(tt.env, tt.alias); got != tt.want {
			t.Errorf("parallelFromEnv(%q, %q) = %d, want %d", tt.env, tt.alias, got, tt.want)
		}
	}
}

// TestIdempotentCommands answers a repeated id with the first answer and
// runs nothing again.
func TestIdempotentCommands(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cp := newFakeControlPlane()
		h := newFakeHarness(agentwire.ProviderClaude, true)
		e := coreStart(t, cp, "", Options{Harnesses: []Harness{h}})
		conv := coreConv()
		cmd := corePromptCmd("p1", conv, true, "once", agentwire.ProviderClaude)
		s1, b1 := e.command(cmd)
		s2, b2 := e.command(cmd)
		if s1 != http.StatusAccepted || s1 != s2 || !bytes.Equal(b1, b2) {
			t.Fatalf("answers %d %s / %d %s", s1, b1, s2, b2)
		}
		tr := coreNextTurn(t, h)
		synctest.Wait()
		coreNoTurn(t, h)

		steer := agentwire.Command{ID: "s1", Kind: agentwire.CommandSteer,
			Steer: &agentwire.SteerCommand{ConversationID: conv, Message: "go"}}
		s1, b1 = e.command(steer)
		s2, b2 = e.command(steer)
		if s1 != http.StatusOK || s1 != s2 || !bytes.Equal(b1, b2) {
			t.Fatalf("steer answers %d %s / %d %s", s1, b1, s2, b2)
		}
		if len(tr.steers) != 1 {
			t.Fatalf("steers delivered = %d, want 1", len(tr.steers))
		}
		tr.finish()
		coreSettle()
	})
}

// TestToken refuses requests without the token or with a wrong one, before
// reading the body, and never says the token.
func TestToken(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cp := newFakeControlPlane()
		h := newFakeHarness(agentwire.ProviderClaude, true)
		e := coreStart(t, cp, "", Options{Harnesses: []Harness{h}})
		body, _ := json.Marshal(corePromptCmd("p1", coreConv(), true, "x", agentwire.ProviderClaude))
		wrong := e.r.token[:len(e.r.token)-1] + "A"
		if wrong == e.r.token {
			wrong = e.r.token[:len(e.r.token)-1] + "B"
		}
		tests := []struct {
			name   string
			method string
			path   string
			auth   string
		}{
			{"commands without token", http.MethodPost, agentwire.PathCommands, ""},
			{"commands with a wrong token", http.MethodPost, agentwire.PathCommands, agentwire.BearerHeader(wrong)},
			{"commands with another scheme", http.MethodPost, agentwire.PathCommands, "Basic " + e.r.token},
			{"commands with a token prefix", http.MethodPost, agentwire.PathCommands, agentwire.BearerHeader(e.r.token[:20])},
			{"health without token", http.MethodGet, agentwire.PathHealth, ""},
			{"health with a wrong token", http.MethodGet, agentwire.PathHealth, agentwire.BearerHeader(wrong)},
		}
		for _, tt := range tests {
			status, out := e.raw(tt.method, tt.path, body, tt.auth)
			if status != http.StatusUnauthorized {
				t.Errorf("%s: status %d, want 401", tt.name, status)
			}
			if bytes.Contains(out, []byte(e.r.token)) || bytes.Contains(out, []byte(wrong)) {
				t.Errorf("%s: the answer holds a token", tt.name)
			}
		}
		synctest.Wait()
		coreNoTurn(t, h)

		status, out := e.raw(http.MethodGet, agentwire.PathHealth, nil, agentwire.BearerHeader(e.r.token))
		var health healthAnswer
		mustUnmarshal(t, out, &health)
		if status != http.StatusOK || health.BootID != e.r.bootID || health.Version == "" || health.Validate() != nil {
			t.Fatalf("health = %d %+v", status, health)
		}
		if !bytes.Contains(out, []byte(`"droppedItems":0`)) {
			t.Fatalf("health does not count dropped items: %s", out)
		}
		if l := len(e.r.token); l < agentwire.MinTokenLen || l > agentwire.MaxTokenLen {
			t.Fatalf("token length %d", l)
		}
		hellos, _, _ := cp.snapshot()
		if hellos[0].Token != e.r.token || hellos[0].BootID != e.r.bootID {
			t.Fatal("the hello does not carry this start's token and boot id")
		}
		coreNoSecrets(t, e)
	})
}

// TestCommandValidation answers 400 naming the field, 413 over the size
// limit, and never quotes the body.
func TestCommandValidation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cp := newFakeControlPlane()
		e := coreStart(t, cp, "", Options{})
		auth := agentwire.BearerHeader(e.r.token)
		tests := []struct {
			name   string
			body   []byte
			status int
			want   string
		}{
			{"not JSON", []byte(`{"id": "secret-text`), http.StatusBadRequest, "not valid JSON"},
			{"bad conversation", []byte(`{"id":"p1","kind":"prompt","prompt":{"conversationId":"secret-text","provider":"claude","prompt":"x"}}`),
				http.StatusBadRequest, "prompt.conversationId"},
			{"no payload", []byte(`{"id":"p1","kind":"steer"}`), http.StatusBadRequest, "steer"},
			{"unknown kind", []byte(`{"id":"p1","kind":"secret-text"}`), http.StatusBadRequest, "kind"},
			{"too large", append([]byte(`{"id":"p1","kind":"prompt","pad":"`), bytes.Repeat([]byte("a"), agentwire.MaxCallBody)...),
				http.StatusRequestEntityTooLarge, "size limit"},
		}
		for _, tt := range tests {
			status, out := e.raw(http.MethodPost, agentwire.PathCommands, tt.body, auth)
			if status != tt.status || !bytes.Contains(out, []byte(tt.want)) {
				t.Errorf("%s: %d %s, want %d with %q", tt.name, status, out, tt.status, tt.want)
			}
			if bytes.Contains(out, []byte("secret-text")) {
				t.Errorf("%s: the answer quotes the body", tt.name)
			}
		}
	})
}

// coreRunning starts a runner with harness h and one prompt run in
// progress on a new conversation; it returns the env, the conversation and
// the live turn.
func coreRunning(t *testing.T, h *fakeHarness) (*coreEnv, *fakeControlPlane, string, *fakeTurn) {
	t.Helper()
	cp := newFakeControlPlane()
	e := coreStart(t, cp, "", Options{Harnesses: []Harness{h}})
	conv := coreConv()
	e.prompt("p1", conv, true, "do the work", h.provider)
	return e, cp, conv, coreNextTurn(t, h)
}

// TestSteerNative delivers a steer into the running turn.
func TestSteerNative(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newFakeHarness(agentwire.ProviderClaude, true)
		e, cp, conv, tr := coreRunning(t, h)
		status, res, _ := e.steer("s1", conv, "skip the slow tests")
		if status != http.StatusOK || res.Mode != agentwire.SteerNative || !res.Native || res.ID != "s1" {
			t.Fatalf("steer = %d %+v", status, res)
		}
		if got := <-tr.steers; got != (heldSteer{"s1", "skip the slow tests"}) {
			t.Fatalf("delivered %+v", got)
		}
		tr.finish()
		coreSettle()
		coreNoTurn(t, h)
		_, _, items := cp.snapshot()
		if got := coreSteerModes(items, "s1"); !slices.Equal(got, []agentwire.SteerMode{agentwire.SteerNative}) {
			t.Fatalf("steer results = %v", got)
		}
		var d steerData
		ev := coreLastEvent(items, "s1")
		mustUnmarshal(t, ev.Data, &d)
		if ev.Type != agentwire.EventSteer || ev.TaskID != "s1" || ev.ConversationID != conv || d.Message != "skip the slow tests" || !d.Native {
			t.Fatalf("steer event = %+v %+v", ev, d)
		}
		if got := coreRuns(items, "p1"); !slices.Equal(got, []string{"running", "finished"}) {
			t.Fatalf("runs = %q", got)
		}
		coreNoSecrets(t, e, "skip the slow tests")
	})
}

// TestSteerNativeContinued runs a steer the harness did not act on as a
// turn of the same run, and settles it as native-continued.
func TestSteerNativeContinued(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newFakeHarness(agentwire.ProviderClaude, true)
		e, cp, conv, tr := coreRunning(t, h)
		if status, res, _ := e.steer("s1", conv, "also the changelog"); status != http.StatusOK || res.Mode != agentwire.SteerNative {
			t.Fatalf("steer = %d %+v", status, res)
		}
		tr.end(TurnEnded{Status: agentwire.PromptFinished, Unacted: []string{"s1"}})
		next := coreNextTurn(t, h)
		if next.spec.Prompt != "also the changelog" || !next.spec.Continuation || next.spec.ConversationID != conv {
			t.Fatalf("continuation spec = %+v", next.spec)
		}
		coreSettle()
		_, _, items := cp.snapshot()
		if got := coreRuns(items, "p1"); !slices.Equal(got, []string{"running"}) {
			t.Fatalf("runs before the continuation ended = %q", got)
		}
		next.finish()
		coreSettle()
		_, _, items = cp.snapshot()
		if got := coreRuns(items, "p1"); !slices.Equal(got, []string{"running", "finished"}) {
			t.Fatalf("runs = %q", got)
		}
		want := []agentwire.SteerMode{agentwire.SteerNative, agentwire.SteerNativeContinued}
		if got := coreSteerModes(items, "s1"); !slices.Equal(got, want) {
			t.Fatalf("steer results = %v, want %v", got, want)
		}
	})
}

// TestSteerFallback interrupts a turn of a harness without native steer and
// continues the same run with the message.
func TestSteerFallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newFakeHarness(agentwire.ProviderOpenCode, false)
		e, cp, conv, tr := coreRunning(t, h)
		tr.emit(SessionLearned{ID: "ses_1"}) // the turn began: its session has the prompt
		coreSettle()
		status, res, _ := e.steer("s1", conv, "use the other API")
		if status != http.StatusOK || res.Mode != agentwire.SteerFallback || res.Native {
			t.Fatalf("steer = %d %+v", status, res)
		}
		if len(tr.interrupts) != 1 {
			t.Fatalf("interrupts = %d, want 1", len(tr.interrupts))
		}
		next := coreNextTurn(t, h)
		if next.spec.Prompt != continuePrefix+"\n\nuse the other API" || !next.spec.Continuation {
			t.Fatalf("continuation prompt = %q", next.spec.Prompt)
		}
		next.finish()
		coreSettle()
		_, _, items := cp.snapshot()
		if got := coreRuns(items, "p1"); !slices.Equal(got, []string{"running", "finished"}) {
			t.Fatalf("runs = %q, want the run to finish, not end interrupted", got)
		}
		if got := coreSteerModes(items, "s1"); !slices.Equal(got, []agentwire.SteerMode{agentwire.SteerFallback}) {
			t.Fatalf("steer results = %v", got)
		}
	})
}

// TestSteerFallbackBeforeFirstEvent gives the continuation of a turn that
// learned no session (the steer came before its first event) the original
// prompt and then the steer: the new session has not seen the prompt.
func TestSteerFallbackBeforeFirstEvent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newFakeHarness(agentwire.ProviderOpenCode, false)
		e, cp, conv, tr := coreRunning(t, h)
		status, res, _ := e.steer("s1", conv, "use the other API")
		if status != http.StatusOK || res.Mode != agentwire.SteerFallback {
			t.Fatalf("steer = %d %+v", status, res)
		}
		if len(tr.interrupts) != 1 {
			t.Fatalf("interrupts = %d, want 1", len(tr.interrupts))
		}
		next := coreNextTurn(t, h)
		if want := "do the work\n\nuse the other API"; next.spec.Prompt != want || !next.spec.Continuation || next.spec.SessionID != "" {
			t.Fatalf("continuation spec = %+v, want the prompt then the steer", next.spec)
		}
		next.finish()
		coreSettle()
		_, _, items := cp.snapshot()
		if got := coreRuns(items, "p1"); !slices.Equal(got, []string{"running", "finished"}) {
			t.Fatalf("runs = %q", got)
		}
	})
}

// TestSteerHeld holds a steer while the run has no live turn (here: while
// the harness installs) and delivers it when the turn starts: through Steer
// for a native harness, folded into the input otherwise.
func TestSteerHeld(t *testing.T) {
	for _, native := range []bool{true, false} {
		name := map[bool]string{true: "native", false: "fallback"}[native]
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newFakeHarness(agentwire.ProviderClaude, native)
				h.installed = false
				gate := make(chan struct{})
				installer := &gatedHarness{fakeHarness: h, gate: gate}
				cp := newFakeControlPlane()
				e := coreStart(t, cp, "", Options{Harnesses: []Harness{installer}})
				conv := coreConv()
				e.prompt("p1", conv, true, "build it", agentwire.ProviderClaude)
				status, res, _ := e.steer("s1", conv, "with tests")
				wantMode := map[bool]agentwire.SteerMode{true: agentwire.SteerNative, false: agentwire.SteerFallback}[native]
				if status != http.StatusOK || res.Mode != wantMode {
					t.Fatalf("steer while installing = %d %+v, want %s", status, res, wantMode)
				}
				close(gate)
				tr := coreNextTurn(t, h)
				synctest.Wait()
				if native {
					if tr.spec.Prompt != "build it" || len(tr.steers) != 1 {
						t.Fatalf("native: prompt %q, steers %d", tr.spec.Prompt, len(tr.steers))
					}
				} else if tr.spec.Prompt != "build it\n\nwith tests" || len(tr.interrupts) != 0 {
					t.Fatalf("fallback: prompt %q, interrupts %d", tr.spec.Prompt, len(tr.interrupts))
				}
				tr.finish()
				coreSettle()
				coreNoTurn(t, h)
				_, _, items := cp.snapshot()
				if got := coreRuns(items, "p1"); !slices.Equal(got, []string{"running", "finished"}) {
					t.Fatalf("runs = %q", got)
				}
			})
		})
	}
}

// gatedHarness is a fakeHarness whose Install waits for gate.
type gatedHarness struct {
	*fakeHarness
	gate chan struct{}
}

func (g *gatedHarness) Install(ctx context.Context, out io.Writer) error {
	select {
	case <-g.gate:
	case <-ctx.Done():
		return ctx.Err()
	}
	return g.fakeHarness.Install(ctx, out)
}

// TestSteerLate makes a steer that arrives less than five seconds after the
// last run ended a turn of its own, which is not a prompt run.
func TestSteerLate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newFakeHarness(agentwire.ProviderClaude, true)
		e, cp, conv, tr := coreRunning(t, h)
		tr.finish()
		synctest.Wait()
		time.Sleep(3 * time.Second)
		status, res, _ := e.steer("s1", conv, "one more thing")
		if status != http.StatusOK || res.Mode != agentwire.SteerLate || res.Native {
			t.Fatalf("steer = %d %+v", status, res)
		}
		late := coreNextTurn(t, h)
		if late.spec.Prompt != "one more thing" || late.spec.Continuation {
			t.Fatalf("late spec = %+v", late.spec)
		}
		late.emit(MessageDone{MessageID: "msg_late", Text: "done"})
		late.finish()
		coreSettle()
		_, _, items := cp.snapshot()
		if got := coreRuns(items, "s1"); len(got) != 0 {
			t.Fatalf("a late turn sent run items: %q", got)
		}
		if ev := coreLastEvent(items, "msg_late"); ev == nil || ev.TaskID != "s1" {
			t.Fatalf("late response event = %+v, want taskId s1", ev)
		}
		if got := coreSteerModes(items, "s1"); !slices.Equal(got, []agentwire.SteerMode{agentwire.SteerLate}) {
			t.Fatalf("steer results = %v", got)
		}
		if n := len(coreItems(items, agentwire.ItemConversation)); n != 2 {
			t.Fatalf("conversation items = %d, want one per run (2)", n)
		}
		m, err := e.r.store.load(conv)
		if err != nil || m.LastTurn == nil || m.LastTurn.PromptID != "p1" {
			t.Fatalf("last turn = %+v, %v (want the last prompt run)", m, err)
		}
	})
}

// TestSteerRefusals covers turn_ended, no_turn, turn_not_started and
// delivery_failed.
func TestSteerRefusals(t *testing.T) {
	t.Run("turn_ended", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newFakeHarness(agentwire.ProviderClaude, true)
			e, _, conv, tr := coreRunning(t, h)
			tr.end(TurnEnded{Status: agentwire.PromptFailed, Error: "model refused"})
			synctest.Wait()
			time.Sleep(6 * time.Second)
			status, _, refused := e.steer("s1", conv, "more")
			want := agentwire.TurnSummary{PromptID: "p1", Status: agentwire.PromptFailed, Error: "model refused"}
			if status != http.StatusConflict || refused.Reason != agentwire.RefusalTurnEnded || refused.LastTurn == nil || *refused.LastTurn != want {
				t.Fatalf("steer = %d %+v", status, refused)
			}
			coreNoTurn(t, h)
		})
	})
	t.Run("no_turn", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			e := coreStart(t, newFakeControlPlane(), "", Options{})
			status, _, refused := e.steer("s1", coreConv(), "more")
			if status != http.StatusConflict || refused.Reason != agentwire.RefusalNoTurn || refused.LastTurn != nil {
				t.Fatalf("steer = %d %+v", status, refused)
			}
		})
	})
	t.Run("turn_not_started", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			cp := newFakeControlPlane()
			cp.maxParallel = 1
			h := newFakeHarness(agentwire.ProviderClaude, true)
			e := coreStart(t, cp, "", Options{Harnesses: []Harness{h}})
			a, b := coreConv(), coreConv()
			e.prompt("a1", a, true, "a", agentwire.ProviderClaude)
			e.prompt("b1", b, true, "b", agentwire.ProviderClaude)
			tr := coreNextTurn(t, h)
			status, _, refused := e.steer("s1", b, "more")
			if status != http.StatusConflict || refused.Reason != agentwire.RefusalTurnNotStarted {
				t.Fatalf("steer = %d %+v", status, refused)
			}
			tr.finish()
			coreNextTurn(t, h).finish()
			coreSettle()
		})
	})
	t.Run("delivery_failed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newFakeHarness(agentwire.ProviderClaude, true)
			e, cp, conv, tr := coreRunning(t, h)
			tr.mu.Lock()
			tr.steerErr = errors.New("stdin closed")
			tr.mu.Unlock()
			status, _, refused := e.steer("s1", conv, "more")
			if status != http.StatusConflict || refused.Reason != agentwire.RefusalDeliveryFailed {
				t.Fatalf("steer = %d %+v", status, refused)
			}
			tr.finish()
			coreSettle()
			_, _, items := cp.snapshot()
			if got := coreSteerModes(items, "s1"); len(got) != 0 {
				t.Fatalf("a refused steer sent results: %v", got)
			}
		})
	})
}

// TestInterrupt stops the running turn of one conversation or of all, and
// keeps queued runs.
func TestInterrupt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cp := newFakeControlPlane()
		h := newFakeHarness(agentwire.ProviderClaude, true)
		e := coreStart(t, cp, "", Options{Harnesses: []Harness{h}})
		a, b := coreConv(), coreConv()
		e.prompt("a1", a, true, "a1", agentwire.ProviderClaude)
		e.prompt("a2", a, false, "a2", agentwire.ProviderClaude)
		e.prompt("b1", b, true, "b1", agentwire.ProviderClaude)
		turns := map[string]*fakeTurn{}
		for range 2 {
			tr := coreNextTurn(t, h)
			turns[tr.spec.Prompt] = tr
		}

		calls := 0
		interrupt := func(conv string) []string {
			calls++
			status, body := e.command(agentwire.Command{ID: fmt.Sprintf("interrupt-%d", calls), Kind: agentwire.CommandInterrupt,
				Interrupt: &agentwire.InterruptCommand{ConversationID: conv}})
			var res agentwire.InterruptResult
			mustUnmarshal(t, body, &res)
			if status != http.StatusOK {
				t.Fatalf("interrupt: %d", status)
			}
			synctest.Wait()
			return res.Conversations
		}
		if got := interrupt(a); !slices.Equal(got, []string{a}) {
			t.Fatalf("interrupted %v, want [a]", got)
		}
		if len(turns["a1"].interrupts) != 1 || len(turns["b1"].interrupts) != 0 {
			t.Fatal("interrupt reached the wrong turns")
		}
		a2 := coreNextTurn(t, h) // the queued prompt was kept
		if a2.spec.Prompt != "a2" {
			t.Fatalf("after the interrupt started %q, want a2", a2.spec.Prompt)
		}
		turns["a2"] = a2
		want := []string{a, b}
		slices.Sort(want)
		if got := interrupt(""); !slices.Equal(got, want) {
			t.Fatalf("interrupt all = %v, want %v", got, want)
		}
		coreSettle()
		_, _, items := cp.snapshot()
		for _, p := range []string{"a1", "a2", "b1"} {
			if got := coreRuns(items, p); !slices.Equal(got, []string{"running", "interrupted"}) {
				t.Fatalf("runs of %s = %q", p, got)
			}
		}
		if got := interrupt(""); len(got) != 0 {
			t.Fatalf("interrupt with nothing running = %v", got)
		}
	})
}

// coreStartedTurn returns the turn the harness started, failing when it
// started none (call after synctest.Wait).
func coreStartedTurn(t *testing.T, h *fakeHarness, what string) *fakeTurn {
	t.Helper()
	select {
	case tr := <-h.turns:
		return tr
	default:
		t.Fatalf("no turn started for %s", what)
		return nil
	}
}

// TestSteerWhileRunEnds makes a steer that comes after a run decided to end
// (its last turn ended, or it failed before any turn) a late turn. Held, it
// would be answered and never delivered.
func TestSteerWhileRunEnds(t *testing.T) {
	for _, tc := range []struct {
		name          string
		installFails  bool
		wantLateStart bool
	}{
		{"after the last turn", false, true},
		{"after a failed install", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newFakeHarness(agentwire.ProviderClaude, true)
				if tc.installFails {
					h.installed, h.installErr = false, errors.New("exit status 1")
				}
				cp := newFakeControlPlane()
				e := coreStart(t, cp, "", Options{Harnesses: []Harness{h}})
				conv := coreConv()
				type answer struct {
					status int
					body   []byte
				}
				answers := make(chan answer, 1)
				e.r.testHookEnding = func(runID string) {
					if runID != "p1" {
						return
					}
					status, body := e.command(agentwire.Command{ID: "s1", Kind: agentwire.CommandSteer,
						Steer: &agentwire.SteerCommand{ConversationID: conv, Message: "one more thing"}})
					answers <- answer{status, body}
				}
				e.prompt("p1", conv, true, "do the work", agentwire.ProviderClaude)
				if !tc.installFails {
					coreNextTurn(t, h).finish()
				}
				a := <-answers
				var res agentwire.SteerResult
				if a.status != http.StatusOK {
					t.Fatalf("steer = %d %s", a.status, a.body)
				}
				mustUnmarshal(t, a.body, &res)
				if res.Mode != agentwire.SteerLate {
					t.Fatalf("steer mode = %s, want late (the run had decided to end)", res.Mode)
				}
				synctest.Wait()
				if tc.wantLateStart {
					late := coreStartedTurn(t, h, "the late steer")
					if late.spec.Prompt != "one more thing" || late.spec.Continuation {
						t.Fatalf("late spec = %+v", late.spec)
					}
					late.finish()
				}
				coreSettle()
				_, _, items := cp.snapshot()
				if got := coreSteerModes(items, "s1"); !slices.Equal(got, []agentwire.SteerMode{agentwire.SteerLate}) {
					t.Fatalf("steer results = %v", got)
				}
			})
		})
	}
}

// TestHeldSteerBlockingAdapter delivers held steers while the turn's
// happenings are read: an adapter whose Steer waits for that does not stall
// the turn, and a Steer that never returns gives up after the steer timeout
// and runs as native-continued.
func TestHeldSteerBlockingAdapter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newFakeHarness(agentwire.ProviderClaude, true)
		h.installed = false
		h.steerGate = make(chan struct{}) // never opens
		gate := make(chan struct{})
		cp := newFakeControlPlane()
		e := coreStart(t, cp, "", Options{Harnesses: []Harness{&gatedHarness{fakeHarness: h, gate: gate}}})
		conv := coreConv()
		e.prompt("p1", conv, true, "build it", agentwire.ProviderClaude)
		if status, res, _ := e.steer("s1", conv, "with tests"); status != http.StatusOK || res.Mode != agentwire.SteerNative {
			t.Fatalf("steer while installing = %d %+v", status, res)
		}
		close(gate)
		tr := coreNextTurn(t, h)
		tr.emit(MessageDone{MessageID: "msg_1", Text: "built"})
		tr.finish()
		coreSettle() // 2 s: the held steer is still in delivery
		_, _, items := cp.snapshot()
		if coreLastEvent(items, "msg_1") == nil {
			t.Fatal("the turn's happenings were not read while a held steer was in delivery")
		}
		if got := coreRuns(items, "p1"); !slices.Equal(got, []string{"running"}) {
			t.Fatalf("runs while the steer is in delivery = %q", got)
		}
		time.Sleep(steerTimeout)
		synctest.Wait()
		next := coreStartedTurn(t, h, "the steer that was not delivered")
		if next.spec.Prompt != "with tests" || !next.spec.Continuation {
			t.Fatalf("continuation spec = %+v", next.spec)
		}
		next.finish()
		coreSettle()
		_, _, items = cp.snapshot()
		if got := coreRuns(items, "p1"); !slices.Equal(got, []string{"running", "finished"}) {
			t.Fatalf("runs = %q", got)
		}
		want := []agentwire.SteerMode{agentwire.SteerNative, agentwire.SteerNativeContinued}
		if got := coreSteerModes(items, "s1"); !slices.Equal(got, want) {
			t.Fatalf("steer results = %v, want %v", got, want)
		}
	})
}

// TestInterruptWhileInstalling ends a run whose install hangs, and frees
// its slot for the next run.
func TestInterruptWhileInstalling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		claude := newFakeHarness(agentwire.ProviderClaude, true)
		claude.installed = false
		other := newFakeHarness(agentwire.ProviderOpenCode, false)
		cp := newFakeControlPlane()
		cp.maxParallel = 1
		e := coreStart(t, cp, "", Options{Harnesses: []Harness{&gatedHarness{fakeHarness: claude, gate: make(chan struct{})}, other}})
		a, b := coreConv(), coreConv()
		e.prompt("p1", a, true, "a", agentwire.ProviderClaude)
		e.prompt("p2", b, true, "b", agentwire.ProviderOpenCode)
		coreNoTurn(t, other)
		status, body := e.command(agentwire.Command{ID: "i1", Kind: agentwire.CommandInterrupt,
			Interrupt: &agentwire.InterruptCommand{ConversationID: a}})
		if status != http.StatusOK {
			t.Fatalf("interrupt = %d %s", status, body)
		}
		synctest.Wait()
		coreStartedTurn(t, other, "the run waiting behind the hung install").finish()
		coreSettle()
		_, _, items := cp.snapshot()
		if got := coreRuns(items, "p1"); !slices.Equal(got, []string{"running", "interrupted"}) {
			t.Fatalf("runs of p1 = %q", got)
		}
		if got := coreRuns(items, "p2"); !slices.Equal(got, []string{"running", "finished"}) {
			t.Fatalf("runs of p2 = %q", got)
		}
	})
}

// TestInstallTimeLimit fails a run whose install takes over the limit.
func TestInstallTimeLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newFakeHarness(agentwire.ProviderClaude, true)
		h.installed = false
		cp := newFakeControlPlane()
		e := coreStart(t, cp, "", Options{Harnesses: []Harness{&gatedHarness{fakeHarness: h, gate: make(chan struct{})}}})
		e.prompt("p1", coreConv(), true, "a", agentwire.ProviderClaude)
		time.Sleep(installTimeout + time.Second)
		coreSettle()
		coreNoTurn(t, h)
		_, _, items := cp.snapshot()
		got := coreRuns(items, "p1")
		if len(got) != 2 || !strings.HasPrefix(got[1], "failed:") || !strings.Contains(got[1], "took over") {
			t.Fatalf("runs = %q, want failed for the time limit", got)
		}
	})
}

// TestInstallDoesNotHoldOtherHarnesses keeps runs of a harness being
// installed out of the cap, so another harness's run goes first.
func TestInstallDoesNotHoldOtherHarnesses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		claude := newFakeHarness(agentwire.ProviderClaude, true)
		claude.installed = false
		gate := make(chan struct{})
		other := newFakeHarness(agentwire.ProviderOpenCode, false)
		cp := newFakeControlPlane()
		cp.maxParallel = 2
		e := coreStart(t, cp, "", Options{Harnesses: []Harness{&gatedHarness{fakeHarness: claude, gate: gate}, other}})
		e.prompt("c1", coreConv(), true, "c1", agentwire.ProviderClaude)
		e.prompt("c2", coreConv(), true, "c2", agentwire.ProviderClaude)
		e.prompt("o1", coreConv(), true, "o1", agentwire.ProviderOpenCode)
		o1 := coreStartedTurn(t, other, "o1 while claude installs")
		close(gate)
		synctest.Wait()
		c1 := coreStartedTurn(t, claude, "c1")
		if c1.spec.Prompt != "c1" {
			t.Fatalf("first claude turn = %q, want c1", c1.spec.Prompt)
		}
		coreNoTurn(t, claude) // c2 waits for a slot
		o1.finish()
		synctest.Wait()
		c2 := coreStartedTurn(t, claude, "c2")
		c1.finish()
		c2.finish()
		coreSettle()
		_, _, items := cp.snapshot()
		for _, p := range []string{"c1", "c2", "o1"} {
			if got := coreRuns(items, p); !slices.Equal(got, []string{"running", "finished"}) {
				t.Fatalf("runs of %s = %q", p, got)
			}
		}
	})
}

// TestStoppingRefusesCommands answers 503 once shutdown began, and keeps
// the shutdown grace longer than a steer.
func TestStoppingRefusesCommands(t *testing.T) {
	if grace, steer := shutdownGrace, steerTimeout; grace <= steer {
		t.Fatalf("shutdown grace %v is not longer than a steer (%v)", grace, steer)
	}
	synctest.Test(t, func(t *testing.T) {
		h := newFakeHarness(agentwire.ProviderClaude, true)
		e := coreStart(t, newFakeControlPlane(), "", Options{Harnesses: []Harness{h}})
		e.stop()
		status, body := e.command(corePromptCmd("p1", coreConv(), true, "late prompt", agentwire.ProviderClaude))
		if status != http.StatusServiceUnavailable {
			t.Fatalf("prompt after shutdown = %d %s, want 503", status, body)
		}
		if strings.Contains(string(body), "late prompt") {
			t.Fatalf("503 body quotes the prompt: %s", body)
		}
	})
}

// TestRunErrorFirstLine keeps only the first line of a turn's error, cut to
// 512 bytes, in the run item and the conversation.
func TestRunErrorFirstLine(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newFakeHarness(agentwire.ProviderClaude, true)
		e, cp, conv, tr := coreRunning(t, h)
		tr.end(TurnEnded{Status: agentwire.PromptFailed,
			Error: "the claude process exited with status 1\nSECRET_KEY=s3cr3t-value\n" + strings.Repeat("x", 1000)})
		coreSettle()
		_, _, items := cp.snapshot()
		want := []string{"running", "failed:the claude process exited with status 1"}
		if got := coreRuns(items, "p1"); !slices.Equal(got, want) {
			t.Fatalf("runs = %q, want %q", got, want)
		}
		m, err := e.r.store.load(conv)
		if err != nil || m.LastTurn == nil || m.LastTurn.Error != "the claude process exited with status 1" {
			t.Fatalf("last turn = %+v, %v", m, err)
		}
		coreNoSecrets(t, e, "s3cr3t-value")
	})
}
