package llmmock

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"
)

// responsesWire is the OpenAI Responses format.
type responsesWire struct{}

func (responsesWire) name() string { return "responses" }

type responsesRequest struct {
	Model  string          `json:"model"`
	Stream bool            `json:"stream"`
	Input  any             `json:"input"`
	Tools  []responsesTool `json:"tools"`
}

// responsesTool is a tool of a Responses request. A "namespace" tool (an MCP
// server's tools, as Codex sends them) holds its functions in Tools (or
// Functions): each is called by its own name together with the namespace.
type responsesTool struct {
	Type       string          `json:"type"`
	Name       string          `json:"name"`
	Parameters map[string]any  `json:"parameters"`
	Tools      []responsesTool `json:"tools"`
	Functions  []responsesTool `json:"functions"`
}

func (responsesWire) decode(body []byte) (parsed, error) {
	var rq responsesRequest
	if err := json.Unmarshal(body, &rq); err != nil {
		return parsed{}, err
	}
	p := parsed{model: rq.Model, stream: rq.Stream}
	for _, t := range rq.Tools {
		name := t.Name
		if name == "" && t.Type != "function" {
			name = t.Type // a built-in tool such as local_shell has no name
		}
		inner := append(slices.Clone(t.Tools), t.Functions...)
		if len(inner) > 0 {
			// A namespace: its functions are offered, each with the namespace; the
			// namespace itself is not callable.
			p.tools = append(p.tools, offered{name: name, kind: cmp.Or(t.Type, "namespace")})
			for _, f := range inner {
				p.tools = append(p.tools, offered{name: f.Name, namespace: name, kind: "function", schema: f.Parameters})
			}
			continue
		}
		p.tools = append(p.tools, offered{name: name, kind: cmp.Or(t.Type, "function"), schema: t.Parameters})
	}
	switch in := rq.Input.(type) {
	case string:
		p.lastUser = in
		p.userTexts = []string{in}
	case []any:
		for _, it := range in {
			item, _ := it.(map[string]any)
			typ, _ := item["type"].(string)
			role, _ := item["role"].(string)
			switch {
			case strings.HasSuffix(typ, "_call_output"):
				p.toolResults++
			case role == "user" && (typ == "" || typ == "message"):
				if text := textOf(item["content"]); text != "" {
					p.lastUser = text
					p.userTexts = append(p.userTexts, text)
				}
			}
		}
	}
	return p, nil
}

func (responsesWire) fail(w http.ResponseWriter, status int, msg string) {
	openaiFail(w, status, msg)
}

func (responsesWire) models(w http.ResponseWriter, ids []string) { openaiModels(w, ids) }

func responsesUsage(t tokens) obj {
	return obj{
		"input_tokens":          t.openaiPrompt(),
		"input_tokens_details":  obj{"cached_tokens": t.cacheRead},
		"output_tokens":         t.output,
		"output_tokens_details": obj{"reasoning_tokens": 0},
		"total_tokens":          t.openaiPrompt() + t.output,
	}
}

// responseObject is the response document, with output and usage as given.
func responseObject(id, model, status string, created int64, output []any, usage any) obj {
	return obj{
		"id": id, "object": "response", "created_at": created, "status": status, "model": model,
		"output": output, "usage": usage, "error": nil, "incomplete_details": nil,
		"parallel_tool_calls": true, "tool_choice": "auto", "tools": []any{}, "metadata": obj{},
	}
}

func (responsesWire) answer(ctx context.Context, w http.ResponseWriter, p parsed, rp reply, id uint64) {
	model := cmp.Or(p.model, defaultOpenAIModel)
	respID := fmt.Sprintf("resp_mock_%06d", id)
	itemID := fmt.Sprintf("msg_mock_%06d", id)
	callID := fmt.Sprintf("call_mock_%06d", id)
	created := time.Now().Unix()
	isTool := rp.toolName != ""
	if isTool {
		itemID = fmt.Sprintf("fc_mock_%06d", id)
	}
	// item renders the output item, as in progress (no content) or done.
	item := func(done bool) obj {
		status := "in_progress"
		if done {
			status = "completed"
		}
		if isTool {
			args := ""
			if done {
				args = rp.toolArgs
			}
			call := obj{"id": itemID, "type": "function_call", "status": status, "call_id": callID,
				"name": rp.toolName, "arguments": args}
			if rp.toolNamespace != "" {
				call["namespace"] = rp.toolNamespace
			}
			return call
		}
		content := []any{}
		if done {
			content = []any{obj{"type": "output_text", "text": rp.text, "annotations": []any{}}}
		}
		return obj{"id": itemID, "type": "message", "status": status, "role": "assistant", "content": content}
	}
	if !p.stream {
		writeJSON(w, http.StatusOK, responseObject(respID, model, "completed", created, []any{item(true)}, responsesUsage(rp.usage)))
		return
	}

	sse := newSSE(w)
	seq := 0
	emit := func(name string, o obj) {
		o["type"] = name
		o["sequence_number"] = seq
		seq++
		sse.event(name, o)
	}
	emit("response.created", obj{"response": responseObject(respID, model, "in_progress", created, []any{}, nil)})
	emit("response.in_progress", obj{"response": responseObject(respID, model, "in_progress", created, []any{}, nil)})
	emit("response.output_item.added", obj{"output_index": 0, "item": item(false)})
	pc := &pacer{ctx: ctx, delay: rp.chunkDelay}
	if isTool {
		for _, piece := range split(rp.toolArgs, rp.chunks) {
			if sse.err != nil || !pc.wait() {
				return
			}
			emit("response.function_call_arguments.delta", obj{"item_id": itemID, "output_index": 0, "delta": piece})
		}
		done := obj{"item_id": itemID, "output_index": 0, "name": rp.toolName, "arguments": rp.toolArgs}
		if rp.toolNamespace != "" {
			done["namespace"] = rp.toolNamespace
		}
		emit("response.function_call_arguments.done", done)
	} else {
		emit("response.content_part.added", obj{"item_id": itemID, "output_index": 0, "content_index": 0,
			"part": obj{"type": "output_text", "text": "", "annotations": []any{}}})
		for _, piece := range split(rp.text, rp.chunks) {
			if sse.err != nil || !pc.wait() {
				return
			}
			emit("response.output_text.delta", obj{"item_id": itemID, "output_index": 0, "content_index": 0, "delta": piece})
		}
		emit("response.output_text.done", obj{"item_id": itemID, "output_index": 0, "content_index": 0, "text": rp.text})
		emit("response.content_part.done", obj{"item_id": itemID, "output_index": 0, "content_index": 0,
			"part": obj{"type": "output_text", "text": rp.text, "annotations": []any{}}})
	}
	emit("response.output_item.done", obj{"output_index": 0, "item": item(true)})
	emit("response.completed", obj{"response": responseObject(respID, model, "completed", created, []any{item(true)}, responsesUsage(rp.usage))})
}
