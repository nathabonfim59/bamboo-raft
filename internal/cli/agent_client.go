package cli

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"
)

// The agent commands (prompt, conversations, steer, interrupt) talk to the
// routes of the v1 API for the agents inside a sandbox. Their request and
// answer types are defined here from api/bbraft-v1.yaml: the CLI imports
// neither internal/api's server side nor internal/db. They go through the raw
// NewRequest/Do of the client, so APIClient itself does not grow.

// Success discriminators of the agent routes.
const (
	agentTypePromptQueued  = "prompt.queued"
	agentTypePromptRun     = "prompt.run"
	agentTypeConversations = "conversation.list"
	agentTypePromptSteered = "prompt.steered"
	agentTypeInterrupted   = "sandbox.interrupted"
	agentEventsPageLimit   = 200
	agentRequestTimeout    = 60 * time.Second
	// agentMaxPromptBytes bounds a prompt or steer text read from standard input.
	agentMaxPromptBytes = 1 << 20
)

// agentPromptRequest is the body of POST /sandboxes/{id}/prompt.
type agentPromptRequest struct {
	Provider        string `json:"provider,omitzero"`
	Model           string `json:"model,omitzero"`
	ReasoningEffort string `json:"reasoningEffort,omitzero"`
	Fast            *bool  `json:"fast,omitzero"`
	Speed           string `json:"speed,omitzero"`
	New             bool   `json:"new,omitzero"`
	ConversationID  string `json:"conversationId,omitzero"`
	Prompt          string `json:"prompt"`
}

// agentPromptRun is the PromptRun of the spec.
type agentPromptRun struct {
	ID             string  `json:"id"`
	PromptID       string  `json:"promptId"`
	SandboxID      string  `json:"sandboxId"`
	Status         string  `json:"status"`
	Done           bool    `json:"done"`
	ConversationID string  `json:"conversationId"`
	Speed          *string `json:"speed"`
}

// agentPromptResponse is the answer of POST /prompt.
type agentPromptResponse struct {
	OK             bool           `json:"ok"`
	Type           string         `json:"type"`
	ID             string         `json:"id"`
	PromptID       string         `json:"promptId"`
	ConversationID string         `json:"conversationId"`
	PromptRun      agentPromptRun `json:"promptRun"`
	Status         string         `json:"status"`
	Provider       string         `json:"provider"`
	Model          *string        `json:"model"`
}

// agentPromptRunResponse is the answer of GET /prompts/{promptId}.
type agentPromptRunResponse struct {
	OK        bool           `json:"ok"`
	Type      string         `json:"type"`
	PromptRun agentPromptRun `json:"promptRun"`
}

// agentConversation is the Conversation of the spec.
type agentConversation struct {
	ID                string  `json:"id"`
	CreatedAt         *string `json:"createdAt"`
	LastPromptAt      *string `json:"lastPromptAt"`
	Prompts           int     `json:"prompts"`
	Running           bool    `json:"running"`
	LastHarness       *string `json:"lastHarness"`
	LastModel         *string `json:"lastModel"`
	LastPromptPreview *string `json:"lastPromptPreview"`
	Current           bool    `json:"current"`
}

// agentConversationsResponse is the answer of GET /conversations.
type agentConversationsResponse struct {
	OK            bool                `json:"ok"`
	Type          string              `json:"type"`
	ID            string              `json:"id"`
	Conversations []agentConversation `json:"conversations"`
}

// agentSteerRequest is the body of POST /steer.
type agentSteerRequest struct {
	Message      string `json:"message"`
	Conversation string `json:"conversation,omitzero"`
}

// agentSteerResponse is the answer of POST /steer.
type agentSteerResponse struct {
	OK             bool   `json:"ok"`
	Type           string `json:"type"`
	ID             string `json:"id"`
	ConversationID string `json:"conversationId"`
	PromptID       string `json:"promptId"`
	Native         bool   `json:"native"`
	Mode           string `json:"mode"`
	Status         string `json:"status"`
}

// agentInterruptResponse is the answer of POST /interrupt.
type agentInterruptResponse struct {
	OK             bool   `json:"ok"`
	Type           string `json:"type"`
	ID             string `json:"id"`
	Status         string `json:"status"`
	ConversationID string `json:"conversationId"`
}

// agentAPIError is an API error that also keeps the two details a steer
// refusal carries: error.details.reason and error.details.lastTurn.status.
type agentAPIError struct {
	*APIError
	// Reason is error.details.reason, empty when absent.
	Reason string
	// LastTurnStatus is error.details.lastTurn.status, empty when absent.
	LastTurnStatus string
}

// Unwrap exposes the plain API error, so output and status rendering see it.
func (e *agentAPIError) Unwrap() error { return e.APIError }

// agentErrorDetails reads the details a steer refusal carries.
func agentErrorDetails(raw []byte) (reason, lastStatus string) {
	var env struct {
		Error struct {
			Details struct {
				Reason   string `json:"reason"`
				LastTurn struct {
					Status string `json:"status"`
				} `json:"lastTurn"`
			} `json:"details"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return "", ""
	}
	return env.Error.Details.Reason, env.Error.Details.LastTurn.Status
}

// agentCall performs one JSON call on an agent route. body may be nil. out
// receives a 2xx answer whose ok is true and whose type is one of wantTypes.
// Failures never carry the request body: it can hold the prompt text.
func agentCall(ctx context.Context, client APIClient, method, path string, query url.Values, body, out any, wantTypes ...string) error {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, agentRequestTimeout)
		defer cancel()
	}
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("%s %s: encode request", method, path)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := client.NewRequest(ctx, method, path, reader)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if query != nil {
		req.URL.RawQuery = query.Encode()
	}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("%s %s: request failed: %w", method, path, err)
	}
	defer resp.Body.Close()
	raw, err := readBounded(resp.Body)
	if err != nil {
		return fmt.Errorf("%s %s: read response: %w", method, path, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		err := decodeAPIError(resp.StatusCode, raw)
		if apiErr, ok := errors.AsType[*APIError](err); ok && apiErr.Envelope {
			reason, last := agentErrorDetails(raw)
			return &agentAPIError{APIError: apiErr, Reason: reason, LastTurnStatus: last}
		}
		return err
	}
	var head struct {
		OK   bool   `json:"ok"`
		Type string `json:"type"`
	}
	if err := json.Unmarshal(raw, &head); err != nil {
		return fmt.Errorf("%s %s: invalid response", method, path)
	}
	if !head.OK || !slices.Contains(wantTypes, head.Type) {
		return &CLIError{Code: "invalid_response", Message: fmt.Sprintf("%s %s: unexpected response envelope", method, path)}
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("%s %s: invalid response", method, path)
	}
	return nil
}

// agentEvent is one event read from GET /events: the raw bytes (for --json)
// and the members the commands use. Members of unexpected types are left out.
type agentEvent struct {
	raw       jsontext.Value
	id        string
	typ       string
	timestamp int64
	taskID    string
	convID    string
	data      map[string]any
}

// parseAgentEvent reads one event leniently: event shapes are extensible.
func parseAgentEvent(raw jsontext.Value) agentEvent {
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		m = nil
	}
	ev := agentEvent{raw: raw}
	ev.id, _ = m["id"].(string)
	ev.typ, _ = m["type"].(string)
	if ms, ok := m["timestamp"].(float64); ok {
		ev.timestamp = int64(ms)
	}
	ev.taskID, _ = m["taskId"].(string)
	ev.convID, _ = m["conversationId"].(string)
	ev.data, _ = m["data"].(map[string]any)
	return ev
}

// cursor is the position of the event: base64url of "<timestamp>:<id>".
func (e agentEvent) cursor() string {
	return base64.RawURLEncoding.EncodeToString([]byte(strconv.FormatInt(e.timestamp, 10) + ":" + e.id))
}

// str returns a string member of the event's data.
func (e agentEvent) str(member string) string {
	s, _ := e.data[member].(string)
	return s
}

// streaming reports data.is_streaming.
func (e agentEvent) streaming() bool {
	b, _ := e.data["is_streaming"].(bool)
	return b
}

// agentReadEvents reads one page of events (sandbox events route) and returns
// the events and the next cursor, empty on the last page.
func agentReadEvents(ctx context.Context, client APIClient, sandbox string, query url.Values) ([]agentEvent, string, error) {
	var page struct {
		OK       bool             `json:"ok"`
		Type     string           `json:"type"`
		Events   []jsontext.Value `json:"events"`
		PageInfo struct {
			NextCursor *string `json:"nextCursor"`
		} `json:"pageInfo"`
	}
	if err := agentCall(ctx, client, http.MethodGet, hostingSandboxPath(sandbox)+"/events", query, nil, &page, "events.list"); err != nil {
		return nil, "", err
	}
	events := make([]agentEvent, 0, len(page.Events))
	for _, raw := range page.Events {
		events = append(events, parseAgentEvent(raw))
	}
	next := ""
	if page.PageInfo.NextCursor != nil {
		next = *page.PageInfo.NextCursor
	}
	return events, next, nil
}

// agentReadEventsFrom reads every event after cursor, oldest first, following
// the pages. conversations filters when non-empty.
func agentReadEventsFrom(ctx context.Context, client APIClient, sandbox, cursor string, conversations []string) ([]agentEvent, error) {
	var all []agentEvent
	for {
		query := url.Values{"sort": {"asc"}, "limit": {strconv.Itoa(agentEventsPageLimit)}}
		if cursor != "" {
			query.Set("cursor", cursor)
		}
		for _, id := range conversations {
			query.Add("conversation", id)
		}
		events, next, err := agentReadEvents(ctx, client, sandbox, query)
		if err != nil {
			return all, err
		}
		all = append(all, events...)
		if next == "" || len(events) == 0 {
			return all, nil
		}
		cursor = next
	}
}
