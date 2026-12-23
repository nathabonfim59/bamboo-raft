package llmmock

import (
	"net/http"
	"slices"
	"strings"
	"testing"
)

const responsesPath = "/openai/v1/responses"

func TestResponsesNonStream(t *testing.T) {
	sc := mockScript(t, `{"usage":{"input":100,"output":20,"cacheRead":30},"steps":[{"text":"Hello, world"}]}`)
	_, base := mockStart(t, sc, Options{})
	got := mockObject(t, mockPost(t, base+responsesPath, mockBearerKey, mockResponsesRequest(false, 0)))

	if v := digStr(t, got, "object"); v != "response" {
		t.Errorf("object = %q", v)
	}
	if v := digStr(t, got, "status"); v != "completed" {
		t.Errorf("status = %q", v)
	}
	if v := digStr(t, got, "output", 0, "type"); v != "message" {
		t.Errorf("output type = %q", v)
	}
	if v := digStr(t, got, "output", 0, "content", 0, "text"); v != "Hello, world" {
		t.Errorf("text = %q", v)
	}
	for path, want := range map[string]int{"input_tokens": 130, "output_tokens": 20, "total_tokens": 150} {
		if v := digInt(t, got, "usage", path); v != want {
			t.Errorf("usage.%s = %d, want %d", path, v, want)
		}
	}
	if v := digInt(t, got, "usage", "input_tokens_details", "cached_tokens"); v != 30 {
		t.Errorf("cached_tokens = %d", v)
	}
}

func TestResponsesStreamText(t *testing.T) {
	sc := mockScript(t, `{"steps":[{"text":"Hello, world","chunks":3,"chunkDelayMs":1}]}`)
	_, base := mockStart(t, sc, Options{})
	events := mockSSE(t, mockPost(t, base+responsesPath, mockBearerKey, mockResponsesRequest(true, 0)))

	want := []string{
		"response.created", "response.in_progress", "response.output_item.added", "response.content_part.added",
		"response.output_text.delta", "response.output_text.delta", "response.output_text.delta",
		"response.output_text.done", "response.content_part.done", "response.output_item.done", "response.completed",
	}
	if got := mockNames(events); !slices.Equal(got, want) {
		t.Fatalf("events = %v\nwant     %v", got, want)
	}
	for i, e := range events {
		o := e.object(t)
		if v := digStr(t, o, "type"); v != e.name {
			t.Errorf("event %d %q has type %q", i, e.name, v)
		}
		if v := digInt(t, o, "sequence_number"); v != i {
			t.Errorf("event %d has sequence_number %d", i, v)
		}
	}
	if got := mockJoin(t, events, "response.output_text.delta", "delta"); got != "Hello, world" {
		t.Errorf("reassembled text = %q", got)
	}
	if got := mockJoin(t, events, "response.output_text.done", "text"); got != "Hello, world" {
		t.Errorf("done text = %q", got)
	}
	created := events[0].object(t)
	if v := digStr(t, created, "response", "status"); v != "in_progress" {
		t.Errorf("created status = %q", v)
	}
	done := events[len(events)-1].object(t)
	if v := digStr(t, done, "response", "status"); v != "completed" {
		t.Errorf("completed status = %q", v)
	}
	if v := digStr(t, done, "response", "output", 0, "content", 0, "text"); v != "Hello, world" {
		t.Errorf("completed output text = %q", v)
	}
	for path, want := range map[string]int{"input_tokens": 100, "output_tokens": 20, "total_tokens": 120} {
		if v := digInt(t, done, "response", "usage", path); v != want {
			t.Errorf("response.usage.%s = %d, want %d", path, v, want)
		}
	}
	if digStr(t, done, "response", "id") != digStr(t, created, "response", "id") {
		t.Error("response id changes between created and completed")
	}
}

func TestResponsesToolCall(t *testing.T) {
	sc := mockScript(t, `{"steps":[{"tool":"shell","command":"echo hi","chunks":3}]}`)
	_, base := mockStart(t, sc, Options{})
	tools := []any{mockResponsesTool("shell", true)}
	wantArgs := obj{"command": []any{"bash", "-lc", "echo hi"}}

	t.Run("non-stream", func(t *testing.T) {
		got := mockObject(t, mockPost(t, base+responsesPath, mockBearerKey, mockResponsesRequest(false, 0, tools...)))
		if v := digStr(t, got, "output", 0, "type"); v != "function_call" {
			t.Fatalf("output type = %q", v)
		}
		if v := digStr(t, got, "output", 0, "name"); v != "shell" {
			t.Errorf("name = %q", v)
		}
		if digStr(t, got, "output", 0, "call_id") == "" {
			t.Error("no call_id")
		}
		mockEqual(t, "arguments", mockDecode(t, digStr(t, got, "output", 0, "arguments")), wantArgs)
	})

	t.Run("stream", func(t *testing.T) {
		events := mockSSE(t, mockPost(t, base+responsesPath, mockBearerKey, mockResponsesRequest(true, 0, tools...)))
		want := []string{
			"response.created", "response.in_progress", "response.output_item.added",
			"response.function_call_arguments.delta", "response.function_call_arguments.delta", "response.function_call_arguments.delta",
			"response.function_call_arguments.done", "response.output_item.done", "response.completed",
		}
		if got := mockNames(events); !slices.Equal(got, want) {
			t.Fatalf("events = %v\nwant     %v", got, want)
		}
		added := events[2].object(t)
		if v := digStr(t, added, "item", "type"); v != "function_call" {
			t.Errorf("added item type = %q", v)
		}
		if v := digStr(t, added, "item", "arguments"); v != "" {
			t.Errorf("added item arguments = %q, want none yet", v)
		}
		args := mockJoin(t, events, "response.function_call_arguments.delta", "delta")
		mockEqual(t, "streamed arguments", mockDecode(t, args), wantArgs)
		if got := mockJoin(t, events, "response.function_call_arguments.done", "arguments"); got != args {
			t.Errorf("done arguments = %q, want %q", got, args)
		}
		itemDone := events[len(events)-2].object(t)
		if v := digStr(t, itemDone, "item", "arguments"); v != args {
			t.Errorf("item.done arguments = %q", v)
		}
		if digStr(t, itemDone, "item", "call_id") == "" || digStr(t, itemDone, "item", "name") != "shell" {
			t.Errorf("item.done = %v", itemDone["item"])
		}
		done := events[len(events)-1].object(t)
		if v := digStr(t, done, "response", "output", 0, "type"); v != "function_call" {
			t.Errorf("completed output type = %q", v)
		}
		if v := digInt(t, done, "response", "usage", "output_tokens"); v != 20 {
			t.Errorf("completed output_tokens = %d", v)
		}
	})
}

func TestResponsesStepSelection(t *testing.T) {
	sc := mockScript(t, `{"steps":[{"tool":"shell","command":"one"},{"text":"final"}]}`)
	s, base := mockStart(t, sc, Options{})
	tools := []any{mockResponsesTool("shell", false)}
	for _, n := range []int{0, 1, 5} {
		got := mockObject(t, mockPost(t, base+responsesPath, mockBearerKey, mockResponsesRequest(false, n, tools...)))
		wantType := map[bool]string{true: "function_call", false: "message"}[n == 0]
		if v := digStr(t, got, "output", 0, "type"); v != wantType {
			t.Errorf("%d outputs: type = %q, want %q", n, v, wantType)
		}
		recs := s.Requests()
		if last := recs[len(recs)-1]; last.ToolResults != n || last.Step != min(n, 1) {
			t.Errorf("%d outputs: recorded %+v", n, last)
		}
	}

	// Every *_call_output item is a tool result, and a plain string input is
	// a user message.
	rq := obj{"model": "gpt-test", "input": []any{
		obj{"role": "user", "content": "go"},
		obj{"type": "custom_tool_call_output", "call_id": "a", "output": "ok"},
		obj{"type": "local_shell_call_output", "call_id": "b", "output": "ok"},
		obj{"type": "function_call_output", "call_id": "c", "output": "ok"},
	}}
	mockPost(t, base+responsesPath, mockBearerKey, rq)
	if recs := s.Requests(); recs[len(recs)-1].ToolResults != 3 {
		t.Errorf("toolResults = %d, want 3", recs[len(recs)-1].ToolResults)
	}
	got := mockObject(t, mockPost(t, base+responsesPath, mockBearerKey, obj{"model": "m", "input": "just a string"}))
	if v := digStr(t, got, "output", 0, "type"); v != "function_call" && v != "message" {
		t.Errorf("string input: output type = %q", v)
	}
}

func TestResponsesFallbackAndMatch(t *testing.T) {
	sc := mockScript(t, `{"scripts":[
		{"match":"second","steps":[{"text":"two"}]},
		{"steps":[{"tool":"shell","command":"x"}]}]}`)
	_, base := mockStart(t, sc, Options{})

	// Only a local_shell tool is offered: it is not called, the fallback text answers.
	rq := mockResponsesRequest(false, 0, obj{"type": "local_shell"})
	got := mockObject(t, mockPost(t, base+responsesPath, mockBearerKey, rq))
	if v := digStr(t, got, "output", 0, "content", 0, "text"); v != "no shell tool offered" {
		t.Errorf("fallback = %q", v)
	}

	// match is read from the last user message with text, as a string input and as parts.
	for _, input := range []any{
		"do the second thing",
		[]any{obj{"role": "user", "content": []any{obj{"type": "input_text", "text": "do the second thing"}}}},
	} {
		got := mockObject(t, mockPost(t, base+responsesPath, mockBearerKey, obj{"model": "m", "input": input}))
		if v := digStr(t, got, "output", 0, "content", 0, "text"); v != "two" {
			t.Errorf("match on %v: text = %q, want two", input, v)
		}
	}
}

func TestResponsesErrors(t *testing.T) {
	sc := mockScript(t, `{"steps":[{"status":429,"text":"slow down"}]}`)
	_, base := mockStart(t, sc, Options{})

	resp := mockPost(t, base+responsesPath, mockBearerKey, mockResponsesRequest(true, 0))
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429 even for a stream", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Errorf("Content-Type = %q", ct)
	}
	got := mockObject(t, resp)
	if v := digStr(t, got, "error", "type"); v != "rate_limit_error" {
		t.Errorf("error.type = %q", v)
	}

	resp = mockPost(t, base+responsesPath, nil, mockResponsesRequest(false, 0))
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("no key: status = %d", resp.StatusCode)
	}
	if v := digStr(t, mockObject(t, resp), "error", "code"); v != "invalid_api_key" {
		t.Errorf("no key: error.code = %q", v)
	}
}
