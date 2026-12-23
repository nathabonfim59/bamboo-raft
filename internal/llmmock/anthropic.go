package llmmock

import (
	"cmp"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"net/http"
)

// anthropicWire is the Anthropic Messages format.
type anthropicWire struct{}

func (anthropicWire) name() string { return "anthropic" }

const defaultAnthropicModel = "claude-sonnet-5-5"

type anthropicRequest struct {
	Model    string `json:"model"`
	Stream   bool   `json:"stream"`
	Messages []struct {
		Role    string `json:"role"`
		Content any    `json:"content"`
	} `json:"messages"`
	Tools []struct {
		Name        string         `json:"name"`
		InputSchema map[string]any `json:"input_schema"`
	} `json:"tools"`
}

func (anthropicWire) decode(body []byte) (parsed, error) {
	var rq anthropicRequest
	if err := json.Unmarshal(body, &rq); err != nil {
		return parsed{}, err
	}
	p := parsed{model: rq.Model, stream: rq.Stream}
	for _, t := range rq.Tools {
		p.tools = append(p.tools, offered{name: t.Name, schema: t.InputSchema})
	}
	for _, m := range rq.Messages {
		if m.Role != "user" {
			continue
		}
		if parts, ok := m.Content.([]any); ok {
			for _, part := range parts {
				if typeOf(part) == "tool_result" {
					p.toolResults++
				}
			}
		}
		if text := textOf(m.Content); text != "" {
			p.lastUser = text
			p.userTexts = append(p.userTexts, text)
		}
	}
	return p, nil
}

// anthropicErrorType is the error.type Anthropic uses for a status.
func anthropicErrorType(status int) string {
	switch status {
	case http.StatusBadRequest:
		return "invalid_request_error"
	case http.StatusUnauthorized:
		return "authentication_error"
	case http.StatusForbidden:
		return "permission_error"
	case http.StatusNotFound:
		return "not_found_error"
	case http.StatusRequestEntityTooLarge:
		return "request_too_large"
	case http.StatusTooManyRequests:
		return "rate_limit_error"
	case 529:
		return "overloaded_error"
	}
	return "api_error"
}

func (anthropicWire) fail(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, obj{
		"type":       "error",
		"error":      obj{"type": anthropicErrorType(status), "message": msg},
		"request_id": "req_mock",
	})
}

func (anthropicWire) models(w http.ResponseWriter, ids []string) {
	if len(ids) == 0 {
		ids = []string{"claude-opus-5-5", "claude-sonnet-5-5", "claude-haiku-5-5"}
	}
	data := make([]any, 0, len(ids))
	for _, id := range ids {
		data = append(data, obj{"type": "model", "id": id, "display_name": id, "created_at": "2026-01-01T00:00:00Z"})
	}
	writeJSON(w, http.StatusOK, obj{"data": data, "has_more": false, "first_id": ids[0], "last_id": ids[len(ids)-1]})
}

// anthropicUsage renders counts in Anthropic's fields.
func anthropicUsage(t tokens, output int) obj {
	return obj{
		"input_tokens":                t.input,
		"output_tokens":               output,
		"cache_creation_input_tokens": t.cacheWrite,
		"cache_read_input_tokens":     t.cacheRead,
	}
}

func (anthropicWire) answer(ctx context.Context, w http.ResponseWriter, p parsed, rp reply, id uint64) {
	model := cmp.Or(p.model, defaultAnthropicModel)
	msgID := fmt.Sprintf("msg_mock_%06d", id)
	toolID := fmt.Sprintf("toolu_mock_%06d", id)
	stop := "end_turn"
	if rp.toolName != "" {
		stop = "tool_use"
	}
	if !p.stream {
		block := obj{"type": "text", "text": rp.text}
		if rp.toolName != "" {
			block = obj{"type": "tool_use", "id": toolID, "name": rp.toolName, "input": jsontext.Value(rp.toolArgs)}
		}
		writeJSON(w, http.StatusOK, obj{
			"id": msgID, "type": "message", "role": "assistant", "model": model,
			"content": []any{block}, "stop_reason": stop, "stop_sequence": nil,
			"usage": anthropicUsage(rp.usage, rp.usage.output),
		})
		return
	}

	sse := newSSE(w)
	sse.event("message_start", obj{"type": "message_start", "message": obj{
		"id": msgID, "type": "message", "role": "assistant", "model": model,
		"content": []any{}, "stop_reason": nil, "stop_sequence": nil,
		"usage": anthropicUsage(rp.usage, min(1, rp.usage.output)),
	}})
	sse.event("ping", obj{"type": "ping"})
	pc := &pacer{ctx: ctx, delay: rp.chunkDelay}
	if rp.toolName != "" {
		sse.event("content_block_start", obj{"type": "content_block_start", "index": 0,
			"content_block": obj{"type": "tool_use", "id": toolID, "name": rp.toolName, "input": obj{}}})
		for _, piece := range split(rp.toolArgs, rp.chunks) {
			if sse.err != nil || !pc.wait() {
				return
			}
			sse.event("content_block_delta", obj{"type": "content_block_delta", "index": 0,
				"delta": obj{"type": "input_json_delta", "partial_json": piece}})
		}
	} else {
		sse.event("content_block_start", obj{"type": "content_block_start", "index": 0,
			"content_block": obj{"type": "text", "text": ""}})
		for _, piece := range split(rp.text, rp.chunks) {
			if sse.err != nil || !pc.wait() {
				return
			}
			sse.event("content_block_delta", obj{"type": "content_block_delta", "index": 0,
				"delta": obj{"type": "text_delta", "text": piece}})
		}
	}
	sse.event("content_block_stop", obj{"type": "content_block_stop", "index": 0})
	sse.event("message_delta", obj{"type": "message_delta",
		"delta": obj{"stop_reason": stop, "stop_sequence": nil},
		"usage": anthropicUsage(rp.usage, rp.usage.output)})
	sse.event("message_stop", obj{"type": "message_stop"})
}
