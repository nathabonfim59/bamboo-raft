package llmmock

import (
	"slices"
	"testing"
)

// computerNamespaceTool is an MCP server's tools as the Responses API carries
// them in a namespace tool.
func computerNamespaceTool(namespace string, functions ...string) obj {
	var inner []any
	for _, name := range functions {
		inner = append(inner, obj{"type": "function", "name": name, "description": "d", "parameters": obj{"type": "object", "properties": obj{}}})
	}
	return obj{"type": "namespace", "name": namespace, "description": "the computer server", "tools": inner}
}

func TestResponsesNamespaceFunction(t *testing.T) {
	for _, ns := range []string{"mcp__computer", "mcp__computer__"} {
		t.Run(ns, func(t *testing.T) {
			sc := mockScript(t, `{"steps":[{"computer":"get_screen_size","fallbackText":"not offered"},{"text":"done"}]}`)
			srv, base := mockStart(t, sc, Options{})
			rq := mockResponsesRequest(false, 0, mockResponsesTool("shell", false), computerNamespaceTool(ns, "click", "get_screen_size"))
			got := mockObject(t, mockPost(t, base+responsesPath, mockBearerKey, rq))

			if v := digStr(t, got, "output", 0, "type"); v != "function_call" {
				t.Fatalf("output type = %q, want function_call (a namespace function must be called)", v)
			}
			if v := digStr(t, got, "output", 0, "name"); v != "get_screen_size" {
				t.Errorf("name = %q", v)
			}
			if v := digStr(t, got, "output", 0, "namespace"); v != ns {
				t.Errorf("namespace = %q, want %q", v, ns)
			}
			recs := srv.Requests()
			want := []string{"shell", ns, ns + ".click", ns + ".get_screen_size"}
			if len(recs) != 1 || !slices.Equal(recs[0].Tools, want) {
				t.Errorf("recorded tools = %v, want %v", recs[0].Tools, want)
			}
		})
	}
}

func TestResponsesNamespaceStream(t *testing.T) {
	sc := mockScript(t, `{"steps":[{"computer":"click","input":{"x":1}}]}`)
	_, base := mockStart(t, sc, Options{})
	rq := mockResponsesRequest(true, 0, computerNamespaceTool("mcp__computer", "click"))
	events := mockSSE(t, mockPost(t, base+responsesPath, mockBearerKey, rq))
	var added, done bool
	for _, e := range events {
		o := e.object(t)
		switch e.name {
		case "response.output_item.added":
			added = digStr(t, o, "item", "namespace") == "mcp__computer"
		case "response.function_call_arguments.done":
			done = digStr(t, o, "namespace") == "mcp__computer" && digStr(t, o, "name") == "click"
		}
	}
	if !added || !done {
		t.Errorf("namespace on the added item: %v, on the arguments done event: %v", added, done)
	}
}

func TestResponsesNamespaceNotOffered(t *testing.T) {
	sc := mockScript(t, `{"steps":[{"computer":"get_screen_size","fallbackText":"not offered"}]}`)
	_, base := mockStart(t, sc, Options{})
	rq := mockResponsesRequest(false, 0, computerNamespaceTool("mcp__other", "get_screen_size"))
	got := mockObject(t, mockPost(t, base+responsesPath, mockBearerKey, rq))
	if v := digStr(t, got, "output", 0, "content", 0, "text"); v != "not offered" {
		t.Errorf("answer = %q, want the fallback text: another namespace is not the computer server", v)
	}
}

func TestMatchAnyUser(t *testing.T) {
	const steps = `"scripts":[{"match":"MARK-A","steps":[{"text":"matched"}]},{"steps":[{"text":"default"}]}]`
	chat := func(users ...string) obj {
		msgs := []any{obj{"role": "system", "content": "be brief"}}
		for _, u := range users {
			msgs = append(msgs, obj{"role": "user", "content": []any{obj{"type": "text", "text": u}}})
		}
		return obj{"model": "m", "stream": false, "messages": msgs}
	}
	tests := []struct {
		name  string
		flag  string
		users []string
		want  string
	}{
		{"the last message matches", "", []string{"MARK-A hello"}, "matched"},
		{"a later message of the harness hides the prompt", "", []string{"MARK-A hello", "<reminder>today</reminder>"}, "default"},
		{"matchAnyUser finds it", `"matchAnyUser":true,`, []string{"MARK-A hello", "<reminder>today</reminder>"}, "matched"},
		{"matchAnyUser, nothing matches", `"matchAnyUser":true,`, []string{"other", "<reminder>"}, "default"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, base := mockStart(t, mockScript(t, "{"+tc.flag+steps+"}"), Options{})
			got := mockObject(t, mockPost(t, base+"/openai/v1/chat/completions", mockBearerKey, chat(tc.users...)))
			if v := digStr(t, got, "choices", 0, "message", "content"); v != tc.want {
				t.Errorf("answer = %q, want %q", v, tc.want)
			}
		})
	}
}
