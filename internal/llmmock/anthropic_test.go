package llmmock

import (
	"net/http"
	"slices"
	"strings"
	"testing"
)

const anthropicMessages = "/anthropic/v1/messages"

func TestAnthropicText(t *testing.T) {
	sc := mockScript(t, `{"steps":[{"text":"Hello, world","chunks":3,"chunkDelayMs":1}]}`)
	_, base := mockStart(t, sc, Options{})

	t.Run("non-stream", func(t *testing.T) {
		resp := mockPost(t, base+anthropicMessages, mockAnthropicKey, mockAnthropicRequest(false, 0))
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d", resp.StatusCode)
		}
		got := mockObject(t, resp)
		if v := digStr(t, got, "content", 0, "text"); v != "Hello, world" {
			t.Errorf("text = %q", v)
		}
		for path, want := range map[string]string{"type": "message", "role": "assistant", "model": "claude-test", "stop_reason": "end_turn"} {
			if v := digStr(t, got, path); v != want {
				t.Errorf("%s = %q, want %q", path, v, want)
			}
		}
		for field, want := range map[string]int{"input_tokens": 100, "output_tokens": 20, "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0} {
			if v := digInt(t, got, "usage", field); v != want {
				t.Errorf("usage.%s = %d, want %d", field, v, want)
			}
		}
	})

	t.Run("stream", func(t *testing.T) {
		resp := mockPost(t, base+anthropicMessages, mockAnthropicKey, mockAnthropicRequest(true, 0))
		events := mockSSE(t, resp)
		want := []string{
			"message_start", "ping", "content_block_start",
			"content_block_delta", "content_block_delta", "content_block_delta",
			"content_block_stop", "message_delta", "message_stop",
		}
		if got := mockNames(events); !slices.Equal(got, want) {
			t.Fatalf("events = %v, want %v", got, want)
		}
		for _, e := range events {
			if typ := digStr(t, e.object(t), "type"); typ != e.name {
				t.Errorf("event %q has type %q", e.name, typ)
			}
		}
		if got := mockJoin(t, events, "content_block_delta", "delta", "text"); got != "Hello, world" {
			t.Errorf("reassembled text = %q", got)
		}
		start := events[0].object(t)
		if v := digInt(t, start, "message", "usage", "input_tokens"); v != 100 {
			t.Errorf("message_start input_tokens = %d", v)
		}
		if v := digStr(t, start, "message", "model"); v != "claude-test" {
			t.Errorf("message_start model = %q", v)
		}
		last := events[len(events)-2].object(t)
		if v := digInt(t, last, "usage", "output_tokens"); v != 20 {
			t.Errorf("message_delta output_tokens = %d, want the cumulative 20", v)
		}
		if v := digInt(t, last, "usage", "input_tokens"); v != 100 {
			t.Errorf("message_delta input_tokens = %d", v)
		}
		if v := digStr(t, last, "delta", "stop_reason"); v != "end_turn" {
			t.Errorf("stop_reason = %q", v)
		}
	})
}

func TestAnthropicToolUse(t *testing.T) {
	sc := mockScript(t, `{"steps":[{"tool":"shell","command":"echo hi > ~/f.txt","chunks":4}]}`)
	_, base := mockStart(t, sc, Options{})
	tools := []any{mockAnthropicTool("Read", false), mockAnthropicTool("Bash", false)}

	t.Run("non-stream", func(t *testing.T) {
		got := mockObject(t, mockPost(t, base+anthropicMessages, mockAnthropicKey, mockAnthropicRequest(false, 0, tools...)))
		if v := digStr(t, got, "stop_reason"); v != "tool_use" {
			t.Errorf("stop_reason = %q", v)
		}
		if v := digStr(t, got, "content", 0, "type"); v != "tool_use" {
			t.Fatalf("content type = %q", v)
		}
		if v := digStr(t, got, "content", 0, "name"); v != "Bash" {
			t.Errorf("tool name = %q, want the shell tool, not Read", v)
		}
		if v := digStr(t, got, "content", 0, "input", "command"); v != "echo hi > ~/f.txt" {
			t.Errorf("command = %q", v)
		}
		if digStr(t, got, "content", 0, "id") == "" {
			t.Error("tool_use has no id")
		}
	})

	t.Run("stream", func(t *testing.T) {
		events := mockSSE(t, mockPost(t, base+anthropicMessages, mockAnthropicKey, mockAnthropicRequest(true, 0, tools...)))
		start := events[2].object(t)
		if v := digStr(t, start, "content_block", "type"); v != "tool_use" {
			t.Fatalf("content_block type = %q", v)
		}
		if v := digStr(t, start, "content_block", "name"); v != "Bash" {
			t.Errorf("tool name = %q", v)
		}
		deltas := 0
		for _, e := range events {
			if e.name == "content_block_delta" {
				deltas++
				if v := digStr(t, e.object(t), "delta", "type"); v != "input_json_delta" {
					t.Errorf("delta type = %q", v)
				}
			}
		}
		if deltas != 4 {
			t.Errorf("deltas = %d, want 4", deltas)
		}
		args := mockJoin(t, events, "content_block_delta", "delta", "partial_json")
		mockEqual(t, "arguments", mockDecode(t, args), obj{"command": "echo hi > ~/f.txt"})
		last := events[len(events)-2].object(t)
		if v := digStr(t, last, "delta", "stop_reason"); v != "tool_use" {
			t.Errorf("stop_reason = %q", v)
		}
	})
}

func TestAnthropicStepSelection(t *testing.T) {
	sc := mockScript(t, `{"steps":[
		{"tool":"shell","command":"one"},
		{"tool":"shell","command":"two"},
		{"text":"final"}]}`)
	s, base := mockStart(t, sc, Options{})
	tools := []any{mockAnthropicTool("Bash", false)}
	tests := []struct {
		results  int
		wantStep int
		wantText string // empty: a tool call
		wantCmd  string
	}{
		{0, 0, "", "one"},
		{1, 1, "", "two"},
		{2, 2, "final", ""},
		{7, 2, "final", ""},
	}
	for _, tc := range tests {
		got := mockObject(t, mockPost(t, base+anthropicMessages, mockAnthropicKey, mockAnthropicRequest(false, tc.results, tools...)))
		if tc.wantText != "" {
			if v := digStr(t, got, "content", 0, "text"); v != tc.wantText {
				t.Errorf("%d results: text = %q, want %q", tc.results, v, tc.wantText)
			}
		} else if v := digStr(t, got, "content", 0, "input", "command"); v != tc.wantCmd {
			t.Errorf("%d results: command = %q, want %q", tc.results, v, tc.wantCmd)
		}
		recs := s.Requests()
		last := recs[len(recs)-1]
		if last.Step != tc.wantStep || last.ToolResults != tc.results {
			t.Errorf("%d results: recorded step %d, toolResults %d; want step %d", tc.results, last.Step, last.ToolResults, tc.wantStep)
		}
	}
}

// Claude Code sends requests without tools next to the conversation (a title,
// a one-token quota probe). They count no tool results, so they get the first
// step; when that is a tool call the fallback text answers, quickly and not as
// an error.
func TestAnthropicSideRequestWithoutTools(t *testing.T) {
	sc := mockScript(t, `{"steps":[{"tool":"shell","command":"echo hi"},{"text":"done"}]}`)
	_, base := mockStart(t, sc, Options{})
	for _, stream := range []bool{false, true} {
		rq := mockAnthropicRequest(stream, 0)
		rq["max_tokens"] = 1
		delete(rq, "tools")
		resp := mockPost(t, base+anthropicMessages, mockAnthropicKey, rq)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("stream=%v: status = %d, want 200", stream, resp.StatusCode)
		}
		if stream {
			events := mockSSE(t, resp)
			if got := mockJoin(t, events, "content_block_delta", "delta", "text"); got != "no shell tool offered" {
				t.Errorf("stream text = %q", got)
			}
			continue
		}
		got := mockObject(t, resp)
		if v := digStr(t, got, "content", 0, "text"); v != "no shell tool offered" {
			t.Errorf("text = %q", v)
		}
		if v := digStr(t, got, "stop_reason"); v != "end_turn" {
			t.Errorf("stop_reason = %q", v)
		}
	}
}

func TestAnthropicKeyAndErrors(t *testing.T) {
	sc := mockScript(t, `{"scripts":[
		{"match":"rate","steps":[{"status":429,"text":"slow down"}]},
		{"match":"boom","steps":[{"status":500}]},
		{"match":"unauth","steps":[{"status":401}]},
		{"steps":[{"text":"ok"}]}]}`)
	_, base := mockStart(t, sc, Options{})
	withPrompt := func(prompt string) obj {
		rq := mockAnthropicRequest(false, 0)
		rq["messages"] = []any{obj{"role": "user", "content": []any{obj{"type": "text", "text": prompt}}}}
		return rq
	}

	keyTests := []struct {
		name       string
		hdr        map[string]string
		wantStatus int
	}{
		{"x-api-key", mockAnthropicKey, 200},
		{"bearer", mockBearerKey, 200},
		{"no key", nil, 401},
		{"empty x-api-key", map[string]string{"X-Api-Key": " "}, 401},
		{"basic auth", map[string]string{"Authorization": "Basic abc"}, 401},
		{"empty bearer", map[string]string{"Authorization": "Bearer "}, 401},
	}
	for _, tc := range keyTests {
		t.Run(tc.name, func(t *testing.T) {
			resp := mockPost(t, base+anthropicMessages, tc.hdr, withPrompt("hello"))
			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("status = %d, want %d", resp.StatusCode, tc.wantStatus)
			}
			if tc.wantStatus == 401 {
				got := mockObject(t, resp)
				if digStr(t, got, "type") != "error" || digStr(t, got, "error", "type") != "authentication_error" {
					t.Errorf("401 body = %v, want Anthropic's authentication_error", got)
				}
			}
		})
	}

	errTests := []struct {
		prompt, wantType, wantMsg string
		wantStatus                int
	}{
		{"rate", "rate_limit_error", "slow down", 429},
		{"boom", "api_error", "Internal Server Error", 500},
		{"unauth", "authentication_error", "Unauthorized", 401},
	}
	for _, tc := range errTests {
		t.Run(tc.prompt, func(t *testing.T) {
			resp := mockPost(t, base+anthropicMessages, mockAnthropicKey, withPrompt(tc.prompt))
			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("status = %d, want %d", resp.StatusCode, tc.wantStatus)
			}
			got := mockObject(t, resp)
			if v := digStr(t, got, "type"); v != "error" {
				t.Errorf("type = %q", v)
			}
			if v := digStr(t, got, "error", "type"); v != tc.wantType {
				t.Errorf("error.type = %q, want %q", v, tc.wantType)
			}
			if v := digStr(t, got, "error", "message"); v != tc.wantMsg {
				t.Errorf("error.message = %q, want %q", v, tc.wantMsg)
			}
		})
	}
}

func TestAnthropicBadBody(t *testing.T) {
	s, base := mockStart(t, Script{}, Options{})
	resp := mockPost(t, base+anthropicMessages, mockAnthropicKey, "a secret prompt, not an object")
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}
	got := mockObject(t, resp)
	if v := digStr(t, got, "error", "type"); v != "invalid_request_error" {
		t.Errorf("error.type = %q", v)
	}
	if msg := digStr(t, got, "error", "message"); msg == "" || strings.Contains(msg, "secret prompt") {
		t.Errorf("error.message = %q: empty, or it quotes the body", msg)
	}
	if recs := s.Requests(); len(recs) != 1 || recs[0].Status != 400 {
		t.Errorf("recorded = %+v", recs)
	}
}

func TestAnthropicUsageFromScript(t *testing.T) {
	sc := mockScript(t, `{"usage":{"input":7,"output":9,"cacheRead":3,"cacheWrite":4},
		"steps":[{"text":"a"},{"text":"b","usage":{"output":50}}]}`)
	_, base := mockStart(t, sc, Options{})
	tests := []struct {
		results                 int
		in, out, cacheR, cacheW int
	}{
		{0, 7, 9, 3, 4},
		{1, 7, 50, 3, 4},
	}
	for _, tc := range tests {
		got := mockObject(t, mockPost(t, base+anthropicMessages, mockAnthropicKey, mockAnthropicRequest(false, tc.results)))
		for field, want := range map[string]int{
			"input_tokens": tc.in, "output_tokens": tc.out,
			"cache_read_input_tokens": tc.cacheR, "cache_creation_input_tokens": tc.cacheW,
		} {
			if v := digInt(t, got, "usage", field); v != want {
				t.Errorf("%d results: usage.%s = %d, want %d", tc.results, field, v, want)
			}
		}
	}
}

func TestAnthropicCountTokensAndModels(t *testing.T) {
	sc := mockScript(t, `{"usage":{"input":42},"steps":[{"text":"x"}]}`)
	s, base := mockStart(t, sc, Options{})

	got := mockObject(t, mockPost(t, base+anthropicMessages+"/count_tokens", mockBearerKey, mockAnthropicRequest(false, 0)))
	if v := digInt(t, got, "input_tokens"); v != 42 {
		t.Errorf("input_tokens = %d, want 42", v)
	}
	if resp := mockPost(t, base+anthropicMessages+"/count_tokens", nil, mockAnthropicRequest(false, 0)); resp.StatusCode != 401 {
		t.Errorf("count_tokens without key: status %d, want 401", resp.StatusCode)
	}

	list := mockObject(t, mockDo(t, http.MethodGet, base+"/anthropic/v1/models", mockAnthropicKey, nil))
	if n := len(dig(t, list, "data").([]any)); n == 0 {
		t.Error("models list is empty")
	}
	if v := digStr(t, list, "data", 0, "type"); v != "model" {
		t.Errorf("model type = %q", v)
	}
	if resp := mockDo(t, http.MethodGet, base+"/anthropic/v1/models", nil, nil); resp.StatusCode != 401 {
		t.Errorf("models without key: status %d, want 401", resp.StatusCode)
	}

	paths := []string{}
	for _, r := range s.Requests() {
		paths = append(paths, r.Method+" "+r.Path)
	}
	want := []string{
		"POST /anthropic/v1/messages/count_tokens", "POST /anthropic/v1/messages/count_tokens",
		"GET /anthropic/v1/models", "GET /anthropic/v1/models",
	}
	if !slices.Equal(paths, want) {
		t.Errorf("recorded = %v, want %v", paths, want)
	}
}
