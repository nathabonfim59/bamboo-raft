package llmmock

import (
	"net/http"
	"slices"
	"strings"
	"testing"
)

const chatCompletions = "/openai/v1/chat/completions"

func TestChatNonStream(t *testing.T) {
	sc := mockScript(t, `{"usage":{"input":100,"output":20,"cacheRead":30},"steps":[{"text":"Hello, world"}]}`)
	_, base := mockStart(t, sc, Options{})
	got := mockObject(t, mockPost(t, base+chatCompletions, mockBearerKey, mockChatRequest(false, false, 0)))

	if v := digStr(t, got, "object"); v != "chat.completion" {
		t.Errorf("object = %q", v)
	}
	if v := digStr(t, got, "model"); v != "gpt-test" {
		t.Errorf("model = %q", v)
	}
	if v := digStr(t, got, "choices", 0, "message", "content"); v != "Hello, world" {
		t.Errorf("content = %q", v)
	}
	if v := digStr(t, got, "choices", 0, "finish_reason"); v != "stop" {
		t.Errorf("finish_reason = %q", v)
	}
	for path, want := range map[string]int{"prompt_tokens": 130, "completion_tokens": 20, "total_tokens": 150} {
		if v := digInt(t, got, "usage", path); v != want {
			t.Errorf("usage.%s = %d, want %d", path, v, want)
		}
	}
	if v := digInt(t, got, "usage", "prompt_tokens_details", "cached_tokens"); v != 30 {
		t.Errorf("cached_tokens = %d, want 30", v)
	}
}

func TestChatStreamUsage(t *testing.T) {
	sc := mockScript(t, `{"steps":[{"text":"Hello, world","chunks":3,"chunkDelayMs":1}]}`)
	_, base := mockStart(t, sc, Options{})

	for _, include := range []bool{false, true} {
		t.Run(map[bool]string{false: "usage off", true: "usage on"}[include], func(t *testing.T) {
			events := mockSSE(t, mockPost(t, base+chatCompletions, mockBearerKey, mockChatRequest(true, include, 0)))
			if last := events[len(events)-1]; last.name != "" || last.data != "[DONE]" {
				t.Fatalf("last event = %+v, want data: [DONE]", last)
			}
			chunks := events[:len(events)-1]
			var text strings.Builder
			var usageChunks, finish int
			for i, e := range chunks {
				c := e.object(t)
				if v := digStr(t, c, "object"); v != "chat.completion.chunk" {
					t.Errorf("chunk %d object = %q", i, v)
				}
				u, has := c["usage"]
				if include {
					if !has {
						t.Errorf("chunk %d: usage member missing, want null or counts", i)
					}
				} else if has {
					t.Errorf("chunk %d: usage member present without include_usage", i)
				}
				if u != nil {
					usageChunks++
					if n := len(dig(t, c, "choices").([]any)); n != 0 {
						t.Errorf("usage chunk has %d choices, want none", n)
					}
					for path, want := range map[string]int{"prompt_tokens": 100, "completion_tokens": 20, "total_tokens": 120} {
						if v := digInt(t, c, "usage", path); v != want {
							t.Errorf("usage.%s = %d, want %d", path, v, want)
						}
					}
					continue
				}
				if i == 0 {
					if v := digStr(t, c, "choices", 0, "delta", "role"); v != "assistant" {
						t.Errorf("first delta role = %q", v)
					}
				}
				if s, ok := dig(t, c, "choices", 0, "delta", "content").(string); ok {
					text.WriteString(s)
				}
				if dig(t, c, "choices", 0, "finish_reason") != nil {
					finish++
					if v := digStr(t, c, "choices", 0, "finish_reason"); v != "stop" {
						t.Errorf("finish_reason = %q", v)
					}
				}
			}
			if text.String() != "Hello, world" {
				t.Errorf("reassembled text = %q", text.String())
			}
			if finish != 1 {
				t.Errorf("finish chunks = %d, want 1", finish)
			}
			wantUsage := 0
			if include {
				wantUsage = 1
				// The usage chunk is the one right before [DONE].
				if chunks[len(chunks)-1].object(t)["usage"] == nil {
					t.Error("the chunk before [DONE] is not the usage chunk")
				}
			}
			if usageChunks != wantUsage {
				t.Errorf("usage chunks = %d, want %d", usageChunks, wantUsage)
			}
		})
	}
}

func TestChatToolCall(t *testing.T) {
	sc := mockScript(t, `{"steps":[{"tool":"shell","command":"echo hi","chunks":3}]}`)
	_, base := mockStart(t, sc, Options{})
	tests := []struct {
		name  string
		tool  string
		array bool
		want  any
	}{
		{"string command", "bash", false, obj{"command": "echo hi"}},
		{"array command", "shell", true, obj{"command": []any{"bash", "-lc", "echo hi"}}},
	}
	for _, tc := range tests {
		for _, stream := range []bool{false, true} {
			t.Run(tc.name+map[bool]string{false: "", true: " stream"}[stream], func(t *testing.T) {
				tools := []any{mockChatTool("read_file", false), mockChatTool(tc.tool, tc.array)}
				resp := mockPost(t, base+chatCompletions, mockBearerKey, mockChatRequest(stream, false, 0, tools...))
				var args string
				if !stream {
					got := mockObject(t, resp)
					if v := digStr(t, got, "choices", 0, "finish_reason"); v != "tool_calls" {
						t.Errorf("finish_reason = %q", v)
					}
					if dig(t, got, "choices", 0, "message", "content") != nil {
						t.Error("content is not null on a tool call")
					}
					if v := digStr(t, got, "choices", 0, "message", "tool_calls", 0, "function", "name"); v != tc.tool {
						t.Errorf("tool name = %q, want %q", v, tc.tool)
					}
					args = digStr(t, got, "choices", 0, "message", "tool_calls", 0, "function", "arguments")
				} else {
					events := mockSSE(t, resp)
					var name, id, finish string
					for _, e := range events {
						if e.data == "[DONE]" {
							continue
						}
						c := e.object(t)
						delta, _ := dig(t, c, "choices", 0, "delta").(map[string]any)
						calls, _ := delta["tool_calls"].([]any)
						if r, ok := dig(t, c, "choices", 0, "finish_reason").(string); ok {
							finish = r
						}
						for i := range calls {
							if n, ok := dig(t, calls, i, "function", "name").(string); ok {
								name = n
								id = digStr(t, calls, i, "id")
							}
							args += digStr(t, calls, i, "function", "arguments")
						}
					}
					if name != tc.tool || id == "" {
						t.Errorf("first tool_calls delta: name %q id %q, want name %q and an id", name, id, tc.tool)
					}
					if finish != "tool_calls" {
						t.Errorf("finish_reason = %q", finish)
					}
				}
				mockEqual(t, "arguments", mockDecode(t, args), tc.want)
			})
		}
	}
}

func TestChatStepSelection(t *testing.T) {
	sc := mockScript(t, `{"steps":[{"tool":"shell","command":"one"},{"text":"final"}]}`)
	s, base := mockStart(t, sc, Options{})
	tools := []any{mockChatTool("shell", false)}
	for _, n := range []int{0, 1, 4} {
		got := mockObject(t, mockPost(t, base+chatCompletions, mockBearerKey, mockChatRequest(false, false, n, tools...)))
		finish := digStr(t, got, "choices", 0, "finish_reason")
		if want := map[bool]string{true: "tool_calls", false: "stop"}[n == 0]; finish != want {
			t.Errorf("%d tool messages: finish_reason = %q, want %q", n, finish, want)
		}
		recs := s.Requests()
		if last := recs[len(recs)-1]; last.ToolResults != n || last.Step != min(n, 1) {
			t.Errorf("%d tool messages: recorded %+v", n, last)
		}
	}
}

func TestChatFallbackAndErrors(t *testing.T) {
	sc := mockScript(t, `{"scripts":[
		{"match":"limit","steps":[{"status":429,"text":"too many"}]},
		{"match":"crash","steps":[{"status":500}]},
		{"steps":[{"tool":"shell","command":"x","fallbackText":"cannot run"}]}]}`)
	_, base := mockStart(t, sc, Options{})
	withPrompt := func(prompt string) obj {
		rq := mockChatRequest(false, false, 0)
		rq["messages"] = []any{obj{"role": "user", "content": prompt}}
		return rq
	}

	// A tool-less request gets the fallback text, not an error.
	got := mockObject(t, mockPost(t, base+chatCompletions, mockBearerKey, withPrompt("title please")))
	if v := digStr(t, got, "choices", 0, "message", "content"); v != "cannot run" {
		t.Errorf("fallback content = %q", v)
	}

	tests := []struct {
		prompt, wantType, wantMsg string
		wantStatus                int
		wantCode                  any
	}{
		{"limit", "rate_limit_error", "too many", 429, "rate_limit_exceeded"},
		{"crash", "server_error", "Internal Server Error", 500, nil},
	}
	for _, tc := range tests {
		resp := mockPost(t, base+chatCompletions, mockBearerKey, withPrompt(tc.prompt))
		if resp.StatusCode != tc.wantStatus {
			t.Fatalf("%s: status = %d, want %d", tc.prompt, resp.StatusCode, tc.wantStatus)
		}
		e := mockObject(t, resp)
		if v := digStr(t, e, "error", "type"); v != tc.wantType {
			t.Errorf("%s: error.type = %q, want %q", tc.prompt, v, tc.wantType)
		}
		if v := digStr(t, e, "error", "message"); v != tc.wantMsg {
			t.Errorf("%s: error.message = %q, want %q", tc.prompt, v, tc.wantMsg)
		}
		mockEqual(t, tc.prompt+" error.code", dig(t, e, "error", "code"), tc.wantCode)
	}

	for name, hdr := range map[string]map[string]string{"none": nil, "blank": {"Authorization": "Bearer  "}} {
		resp := mockPost(t, base+chatCompletions, hdr, withPrompt("hi"))
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("%s key: status = %d, want 401", name, resp.StatusCode)
		}
		e := mockObject(t, resp)
		if v := digStr(t, e, "error", "code"); v != "invalid_api_key" {
			t.Errorf("%s key: error.code = %q", name, v)
		}
		if _, has := e["type"]; has {
			t.Errorf("%s key: 401 uses the Anthropic shape: %v", name, e)
		}
	}
}

func TestChatModels(t *testing.T) {
	_, base := mockStart(t, Script{}, Options{OpenAIModels: []string{"m1", "m2"}})
	got := mockObject(t, mockDo(t, http.MethodGet, base+"/openai/v1/models", mockBearerKey, nil))
	var ids []string
	for i := range dig(t, got, "data").([]any) {
		ids = append(ids, digStr(t, got, "data", i, "id"))
	}
	if !slices.Equal(ids, []string{"m1", "m2"}) {
		t.Errorf("model ids = %v", ids)
	}
	if v := digStr(t, got, "object"); v != "list" {
		t.Errorf("object = %q", v)
	}
	if resp := mockDo(t, http.MethodGet, base+"/openai/v1/models", nil, nil); resp.StatusCode != 401 {
		t.Errorf("models without key: status %d", resp.StatusCode)
	}
}
