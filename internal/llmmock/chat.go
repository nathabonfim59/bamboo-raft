package llmmock

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"time"
)

// chatWire is the OpenAI Chat Completions format.
type chatWire struct{}

func (chatWire) name() string { return "chat" }

const defaultOpenAIModel = "gpt-5-mock"

type chatRequest struct {
	Model         string `json:"model"`
	Stream        bool   `json:"stream"`
	StreamOptions struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options"`
	Messages []struct {
		Role    string `json:"role"`
		Content any    `json:"content"`
	} `json:"messages"`
	Tools []struct {
		Type     string `json:"type"`
		Function struct {
			Name       string         `json:"name"`
			Parameters map[string]any `json:"parameters"`
		} `json:"function"`
	} `json:"tools"`
}

func (chatWire) decode(body []byte) (parsed, error) {
	var rq chatRequest
	if err := json.Unmarshal(body, &rq); err != nil {
		return parsed{}, err
	}
	p := parsed{model: rq.Model, stream: rq.Stream, includeUsage: rq.StreamOptions.IncludeUsage}
	for _, t := range rq.Tools {
		p.tools = append(p.tools, offered{name: t.Function.Name, schema: t.Function.Parameters})
	}
	for _, m := range rq.Messages {
		switch m.Role {
		case "tool":
			p.toolResults++
		case "user":
			if text := textOf(m.Content); text != "" {
				p.lastUser = text
				p.userTexts = append(p.userTexts, text)
			}
		}
	}
	return p, nil
}

// openaiErrorType and openaiErrorCode are the type and code OpenAI uses for
// a status. A code of nil is JSON null.
func openaiErrorType(status int) string {
	switch status {
	case http.StatusTooManyRequests:
		return "rate_limit_error"
	case http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable:
		return "server_error"
	}
	return "invalid_request_error"
}

func openaiErrorCode(status int) any {
	switch status {
	case http.StatusUnauthorized:
		return "invalid_api_key"
	case http.StatusTooManyRequests:
		return "rate_limit_exceeded"
	}
	return nil
}

// openaiFail answers an error in OpenAI's shape, shared by Chat and
// Responses.
func openaiFail(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, obj{"error": obj{
		"message": msg, "type": openaiErrorType(status), "param": nil, "code": openaiErrorCode(status),
	}})
}

func (chatWire) fail(w http.ResponseWriter, status int, msg string) {
	openaiFail(w, status, msg)
}

// openaiModels answers OpenAI's models list, shared by Chat and Responses.
func openaiModels(w http.ResponseWriter, ids []string) {
	if len(ids) == 0 {
		ids = []string{defaultOpenAIModel, "gpt-5-mock-mini"}
	}
	data := make([]any, 0, len(ids))
	for _, id := range ids {
		data = append(data, obj{"id": id, "object": "model", "created": 1767225600, "owned_by": "mock"})
	}
	writeJSON(w, http.StatusOK, obj{"object": "list", "data": data})
}

func (chatWire) models(w http.ResponseWriter, ids []string) { openaiModels(w, ids) }

// openaiPrompt is the prompt token count OpenAI reports: it includes the
// cached tokens.
func (t tokens) openaiPrompt() int { return t.input + t.cacheRead + t.cacheWrite }

func chatUsage(t tokens) obj {
	details := obj{"cached_tokens": t.cacheRead, "audio_tokens": 0}
	if t.cacheWrite > 0 {
		details["cache_write_tokens"] = t.cacheWrite
	}
	return obj{
		"prompt_tokens":             t.openaiPrompt(),
		"completion_tokens":         t.output,
		"total_tokens":              t.openaiPrompt() + t.output,
		"prompt_tokens_details":     details,
		"completion_tokens_details": obj{"reasoning_tokens": 0},
	}
}

func (chatWire) answer(ctx context.Context, w http.ResponseWriter, p parsed, rp reply, id uint64) {
	model := cmp.Or(p.model, defaultOpenAIModel)
	chatID := fmt.Sprintf("chatcmpl-mock-%06d", id)
	callID := fmt.Sprintf("call_mock_%06d", id)
	created := time.Now().Unix()
	finish := "stop"
	if rp.toolName != "" {
		finish = "tool_calls"
	}
	if !p.stream {
		msg := obj{"role": "assistant", "content": rp.text, "refusal": nil}
		if rp.toolName != "" {
			msg["content"] = nil
			msg["tool_calls"] = []any{obj{"id": callID, "type": "function",
				"function": obj{"name": rp.toolName, "arguments": rp.toolArgs}}}
		}
		writeJSON(w, http.StatusOK, obj{
			"id": chatID, "object": "chat.completion", "created": created, "model": model,
			"choices": []any{obj{"index": 0, "message": msg, "finish_reason": finish}},
			"usage":   chatUsage(rp.usage),
		})
		return
	}

	sse := newSSE(w)
	chunk := func(delta obj, finishReason any) {
		c := obj{
			"id": chatID, "object": "chat.completion.chunk", "created": created, "model": model,
			"choices": []any{obj{"index": 0, "delta": delta, "finish_reason": finishReason}},
		}
		if p.includeUsage {
			c["usage"] = nil
		}
		sse.event("", c)
	}
	chunk(obj{"role": "assistant", "content": ""}, nil)
	pc := &pacer{ctx: ctx, delay: rp.chunkDelay}
	if rp.toolName != "" {
		chunk(obj{"tool_calls": []any{obj{"index": 0, "id": callID, "type": "function",
			"function": obj{"name": rp.toolName, "arguments": ""}}}}, nil)
		for _, piece := range split(rp.toolArgs, rp.chunks) {
			if sse.err != nil || !pc.wait() {
				return
			}
			chunk(obj{"tool_calls": []any{obj{"index": 0, "function": obj{"arguments": piece}}}}, nil)
		}
	} else {
		for _, piece := range split(rp.text, rp.chunks) {
			if sse.err != nil || !pc.wait() {
				return
			}
			chunk(obj{"content": piece}, nil)
		}
	}
	chunk(obj{}, finish)
	if p.includeUsage {
		sse.event("", obj{
			"id": chatID, "object": "chat.completion.chunk", "created": created, "model": model,
			"choices": []any{}, "usage": chatUsage(rp.usage),
		})
	}
	sse.done()
}
