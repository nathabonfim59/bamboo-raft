package llmmock

import (
	"bufio"
	"bytes"
	"encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// mockStart serves a new Server and returns it with its base URL.
func mockStart(t *testing.T, sc Script, opts Options) (*Server, string) {
	t.Helper()
	s := New(sc, opts)
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	return s, ts.URL
}

// mockScript parses a script and fails the test when it is invalid.
func mockScript(t *testing.T, text string) Script {
	t.Helper()
	sc, err := ParseScript([]byte(text))
	if err != nil {
		t.Fatalf("ParseScript(%s): %v", text, err)
	}
	return sc
}

func mockDo(t *testing.T, method, url string, hdr map[string]string, body any) *http.Response {
	t.Helper()
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(marshal(body))
	}
	req, err := http.NewRequestWithContext(t.Context(), method, url, rd)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func mockPost(t *testing.T, url string, hdr map[string]string, body any) *http.Response {
	t.Helper()
	return mockDo(t, http.MethodPost, url, hdr, body)
}

// mockObject decodes a JSON response body.
func mockObject(t *testing.T, resp *http.Response) map[string]any {
	t.Helper()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("response is not a JSON object: %v\n%s", err, raw)
	}
	return out
}

// sseEvent is one server-sent event.
type sseEvent struct {
	name string
	data string
}

// object decodes the event's data.
func (e sseEvent) object(t *testing.T) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal([]byte(e.data), &out); err != nil {
		t.Fatalf("event %q data is not a JSON object: %v\n%s", e.name, err, e.data)
	}
	return out
}

// mockSSE reads a whole event stream.
func mockSSE(t *testing.T, resp *http.Response) []sseEvent {
	t.Helper()
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("Content-Type = %q, want text/event-stream (status %d)", ct, resp.StatusCode)
	}
	var out []sseEvent
	var cur sseEvent
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(nil, 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if line == "" {
			if cur != (sseEvent{}) {
				out = append(out, cur)
				cur = sseEvent{}
			}
			continue
		}
		if v, ok := strings.CutPrefix(line, "event: "); ok {
			cur.name = v
		} else if v, ok := strings.CutPrefix(line, "data: "); ok {
			cur.data = v
		} else {
			t.Fatalf("unexpected line in event stream: %q", line)
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	if cur != (sseEvent{}) {
		t.Fatalf("event stream ends inside an event: %+v", cur)
	}
	return out
}

// mockNames lists event names in order.
func mockNames(events []sseEvent) []string {
	names := make([]string, len(events))
	for i, e := range events {
		names[i] = e.name
	}
	return names
}

// dig follows keys (strings) and indexes (ints) into decoded JSON.
func dig(t *testing.T, v any, path ...any) any {
	t.Helper()
	for _, step := range path {
		switch k := step.(type) {
		case string:
			m, ok := v.(map[string]any)
			if !ok {
				t.Fatalf("dig %v: %T is not an object at %q", path, v, k)
			}
			v = m[k]
		case int:
			a, ok := v.([]any)
			if !ok || k >= len(a) {
				t.Fatalf("dig %v: no element %d in %T", path, k, v)
			}
			v = a[k]
		default:
			t.Fatalf("dig: bad path element %T", step)
		}
	}
	return v
}

// digStr is dig for a string; it fails the test on any other type.
func digStr(t *testing.T, v any, path ...any) string {
	t.Helper()
	s, ok := dig(t, v, path...).(string)
	if !ok {
		t.Fatalf("dig %v: not a string", path)
	}
	return s
}

// digInt is dig for a number.
func digInt(t *testing.T, v any, path ...any) int {
	t.Helper()
	f, ok := dig(t, v, path...).(float64)
	if !ok {
		t.Fatalf("dig %v: not a number", path)
	}
	return int(f)
}

// mockEqual fails the test when two values differ, comparing their JSON.
func mockEqual(t *testing.T, what string, got, want any) {
	t.Helper()
	if g, w := string(marshal(got)), string(marshal(want)); g != w {
		t.Errorf("%s = %s, want %s", what, g, w)
	}
}

// mockDecode decodes JSON text.
func mockDecode(t *testing.T, text string) any {
	t.Helper()
	var v any
	if err := json.Unmarshal([]byte(text), &v); err != nil {
		t.Fatalf("not JSON: %v\n%s", err, text)
	}
	return v
}

// mockJoin concatenates the strings at path in every event of the named kind.
func mockJoin(t *testing.T, events []sseEvent, name string, path ...any) string {
	t.Helper()
	var sb strings.Builder
	for _, e := range events {
		if e.name == name {
			sb.WriteString(digStr(t, e.object(t), path...))
		}
	}
	return sb.String()
}

// Request builders. n is the number of tool results in the conversation.

func mockAnthropicRequest(stream bool, n int, tools ...any) obj {
	msgs := []any{obj{"role": "user", "content": "do the task"}}
	for i := range n {
		id := fmt.Sprintf("toolu_%d", i)
		msgs = append(msgs,
			obj{"role": "assistant", "content": []any{obj{"type": "tool_use", "id": id, "name": "Bash", "input": obj{}}}},
			obj{"role": "user", "content": []any{obj{"type": "tool_result", "tool_use_id": id, "content": "ok"}}})
	}
	return obj{"model": "claude-test", "max_tokens": 64, "stream": stream, "messages": msgs, "tools": tools}
}

func mockChatRequest(stream, includeUsage bool, n int, tools ...any) obj {
	msgs := []any{obj{"role": "system", "content": "be brief"}, obj{"role": "user", "content": "do the task"}}
	for i := range n {
		id := fmt.Sprintf("call_%d", i)
		msgs = append(msgs,
			obj{"role": "assistant", "content": nil, "tool_calls": []any{obj{"id": id, "type": "function", "function": obj{"name": "shell", "arguments": "{}"}}}},
			obj{"role": "tool", "tool_call_id": id, "content": "ok"})
	}
	rq := obj{"model": "gpt-test", "stream": stream, "messages": msgs, "tools": tools}
	if stream {
		rq["stream_options"] = obj{"include_usage": includeUsage}
	}
	return rq
}

func mockResponsesRequest(stream bool, n int, tools ...any) obj {
	items := []any{obj{"type": "message", "role": "user", "content": []any{obj{"type": "input_text", "text": "do the task"}}}}
	for i := range n {
		id := fmt.Sprintf("call_%d", i)
		items = append(items,
			obj{"type": "function_call", "call_id": id, "name": "shell", "arguments": "{}"},
			obj{"type": "function_call_output", "call_id": id, "output": "ok"})
	}
	return obj{"model": "gpt-test", "stream": stream, "input": items, "tools": tools}
}

// Tool definitions in each family's shape. The command is a string unless
// array is set.

func mockCommandSchema(array bool) obj {
	prop := obj{"type": "string"}
	if array {
		prop = obj{"type": "array", "items": obj{"type": "string"}}
	}
	return obj{"type": "object", "properties": obj{"command": prop}, "required": []any{"command"}}
}

func mockAnthropicTool(name string, array bool) obj {
	return obj{"name": name, "description": "run a command", "input_schema": mockCommandSchema(array)}
}

func mockChatTool(name string, array bool) obj {
	return obj{"type": "function", "function": obj{"name": name, "description": "run a command", "parameters": mockCommandSchema(array)}}
}

func mockResponsesTool(name string, array bool) obj {
	return obj{"type": "function", "name": name, "description": "run a command", "parameters": mockCommandSchema(array), "strict": false}
}

var (
	mockAnthropicKey = map[string]string{"X-Api-Key": "sk-test-key"}
	mockBearerKey    = map[string]string{"Authorization": "Bearer sk-test-key"}
)
