package api

// Sandbox events: GET /api/v1/sandboxes/{sandboxId}/events.
//
// The list is the agent's work on a sandbox (prompts, responses, steers), not
// the sandbox's lifecycle: the sandbox_events table is a different thing and is
// reported through webhooks. A sandbox that was never prompted has an empty
// list. Every event has a timestamp that rises strictly per sandbox, so the
// position (timestamp, id) orders the list exactly, and the cursor is that
// position: base64url of "<timestamp>:<id>", which a client may also compute
// from the last event it read. A page carries pageInfo.nextCursor only when
// more events follow it; a poller in ascending order keeps the cursor of the
// last event it saw. The response carries an ETag of its body for
// If-None-Match.

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// PathSandboxEvents is the events route pattern.
const PathSandboxEvents = "/api/v1/sandboxes/{sandboxId}/events"

// TypeEventsList is the type of the events response.
const TypeEventsList = "events.list"

// EventStore is the owner-scoped persistence the events handler consumes.
// *db.Store implements it.
type EventStore interface {
	// Sandbox returns one live sandbox owned by owner.
	Sandbox(ctx context.Context, owner uuid.UUID, id string) (db.Sandbox, error)
	// ListAgentEventsIn returns a page of the sandbox's agent events, of the
	// given conversations when there are any.
	ListAgentEventsIn(ctx context.Context, owner uuid.UUID, sandboxID string, q db.AgentEventsQuery, conversations []string) (db.AgentEventsPage, error)
}

var _ EventStore = (*db.Store)(nil)

// EventsOptions configures the events handler.
type EventsOptions struct {
	// Store is the persistence. Required.
	Store EventStore
	// Logger receives operational failures. Nil discards them.
	Logger *slog.Logger
}

// EventsHandler serves the events route.
type EventsHandler struct {
	store  EventStore
	logger *slog.Logger
}

// NewEventsHandler validates options and returns the events handler. Register
// its route with [RegisterEvents].
func NewEventsHandler(options EventsOptions) (*EventsHandler, error) {
	if options.Store == nil {
		return nil, errors.New("api: events need a store")
	}
	logger := options.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &EventsHandler{store: options.Store, logger: logger}, nil
}

// RegisterEvents adds the events route to mux. The server owns the middleware
// stack; the route needs a bearer identity.
func RegisterEvents(mux authz.Mux, h *EventsHandler) {
	mux.Handle("GET "+PathSandboxEvents, h)
}

// AgentEvent is one event of an agent's work on a sandbox. Data is the
// event's own JSON object, as stored.
type AgentEvent struct {
	ID             string         `json:"id"`
	Type           string         `json:"type"`
	Timestamp      int64          `json:"timestamp"`
	TaskID         *string        `json:"taskId,omitzero"`
	ConversationID *string        `json:"conversationId,omitzero"`
	Data           jsontext.Value `json:"data,omitzero"`
}

// EventsResponse is the 200 envelope of the events listing. ID is the
// sandbox's.
type EventsResponse struct {
	SuccessBase
	ID       string       `json:"id"`
	Events   []AgentEvent `json:"events"`
	PageInfo PageInfo     `json:"pageInfo"`
}

// ServeHTTP serves GET /api/v1/sandboxes/{sandboxId}/events. The response
// carries an ETag of its body; a request whose If-None-Match names it answers
// 304 with no body.
func (h *EventsHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	values, apiErr := coreParseQuery(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	q, err := parseEventsQuery(values)
	if err != nil {
		apierr.WriteError(w, r, queryFailure(err))
		return
	}
	sandboxID := r.PathValue(ParamSandboxID)
	ctx := r.Context()
	if _, err := h.store.Sandbox(ctx, owner, sandboxID); err != nil {
		h.fail(w, r, err)
		return
	}
	page, err := h.store.ListAgentEventsIn(ctx, owner, sandboxID, q.store, q.conversations)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	events := make([]AgentEvent, len(page.Events))
	for i, e := range page.Events {
		events[i] = AgentEvent{
			ID: e.ID, Type: string(e.Type), Timestamp: e.Timestamp,
			TaskID: agentNullable(e.TaskID), ConversationID: agentNullable(e.ConversationID), Data: e.Data,
		}
	}
	var next *string
	if page.HasMore && len(events) > 0 {
		last := events[len(events)-1]
		next = new(EncodeEventCursor(last.Timestamp, last.ID))
	}
	// Marshaled here, not by apierr.Write: the tag is a hash of the bytes
	// sent, so they must come out the same every time, and a struct's member
	// order is fixed.
	body, err := json.Marshal(EventsResponse{
		SuccessBase: success(TypeEventsList),
		ID:          sandboxID,
		Events:      events,
		PageInfo:    NewPageInfo(next, q.limit),
	}, json.Deterministic(true))
	if err != nil {
		h.fail(w, r, err)
		return
	}
	sum := sha256.Sum256(body)
	etag := `"` + hex.EncodeToString(sum[:16]) + `"`
	w.Header().Set("ETag", etag)
	if etagMatches(r.Header.Values("If-None-Match"), etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body) // the client is gone; nothing to do
}

// EncodeEventCursor returns the cursor of the position (timestamp, id):
// base64url, without padding, of "<timestamp>:<id>".
func EncodeEventCursor(ts int64, id string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(strconv.FormatInt(ts, 10) + ":" + id))
}

// DecodeEventCursor reads a cursor of [EncodeEventCursor], with or without
// padding. ok is false for anything else.
func DecodeEventCursor(cursor string) (ts int64, id string, ok bool) {
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(cursor, "="))
	if err != nil {
		return 0, "", false
	}
	tsText, id, found := strings.Cut(string(raw), ":")
	if !found || !agentValidID(id) || tsText == "" {
		return 0, "", false
	}
	ts, err = strconv.ParseInt(tsText, 10, 64)
	if err != nil || ts < 0 {
		return 0, "", false
	}
	return ts, id, true
}

// fail writes the answer for a failed request. A canceled one gets none.
func (h *EventsHandler) fail(w http.ResponseWriter, r *http.Request, err error) {
	ctx := r.Context()
	if ctx.Err() != nil {
		return
	}
	if errors.Is(err, db.ErrNotFound) {
		apierr.WriteError(w, r, coreNotFound())
		return
	}
	h.logger.ErrorContext(ctx, "api: list events failed", "error", coreErrorName(err))
	apierr.WriteError(w, r, coreInternal())
}

// eventsQuery is a parsed events query.
type eventsQuery struct {
	limit         int
	store         db.AgentEventsQuery
	conversations []string
}

// parseEventsQuery validates the listing's query. type is one comma-separated
// list; conversation may repeat and each value may be a comma-separated list.
// Errors are QueryErrors naming the parameter, never its value.
func parseEventsQuery(values url.Values) (eventsQuery, error) {
	// Sorted so that the parameter reported is always the same one.
	for _, name := range slices.Sorted(maps.Keys(values)) {
		switch name {
		case "limit", "cursor", "sort", "type", "conversation":
		default:
			return eventsQuery{}, &QueryError{Param: name, Reason: "unsupported query parameter"}
		}
	}
	q := eventsQuery{limit: DefaultListLimit}
	if raw, ok, err := singleValue(values, "limit"); err != nil {
		return eventsQuery{}, err
	} else if ok {
		n, convErr := strconv.Atoi(raw)
		if convErr != nil || n < MinListLimit || n > MaxListLimit {
			return eventsQuery{}, &QueryError{Param: "limit", Reason: "must be an integer from 1 to 200"}
		}
		q.limit = n
	}
	q.store.Limit = q.limit
	q.store.Descending = true
	if raw, ok, err := singleValue(values, "sort"); err != nil {
		return eventsQuery{}, err
	} else if ok {
		switch SortOrder(raw) {
		case SortAscending:
			q.store.Descending = false
		case SortDescending:
		default:
			return eventsQuery{}, &QueryError{Param: "sort", Reason: "must be asc or desc"}
		}
	}
	types, err := eventTypesParam(values)
	if err != nil {
		return eventsQuery{}, err
	}
	q.store.Types = types
	if q.conversations, err = eventConversationsParam(values); err != nil {
		return eventsQuery{}, err
	}
	if q.store.After, err = eventCursorParam(values); err != nil {
		return eventsQuery{}, err
	}
	return q, nil
}

// eventTypesParam reads the type parameter: one comma-separated list.
func eventTypesParam(values url.Values) ([]agentwire.EventType, error) {
	raw, ok, err := singleValue(values, "type")
	if err != nil || !ok {
		return nil, err
	}
	var types []agentwire.EventType
	for t := range strings.SplitSeq(raw, ",") {
		if t = strings.TrimSpace(t); t != "" && !slices.Contains(types, agentwire.EventType(t)) {
			types = append(types, agentwire.EventType(t))
		}
	}
	return types, nil
}

// eventConversationsParam reads the conversation parameter: it may repeat and
// each value may be a comma-separated list of conversation ids.
func eventConversationsParam(values url.Values) ([]string, error) {
	var conversations []string
	for _, value := range values["conversation"] {
		for c := range strings.SplitSeq(value, ",") {
			c = strings.TrimSpace(c)
			if c == "" || slices.Contains(conversations, c) {
				continue
			}
			if !agentValidConversation(c) {
				return nil, &QueryError{Param: "conversation", Reason: "must be a conversation id"}
			}
			conversations = append(conversations, c)
		}
	}
	return conversations, nil
}

// eventCursorParam reads the cursor parameter; nil when it is absent.
func eventCursorParam(values url.Values) (*db.AgentEventCursor, error) {
	raw, ok, err := singleValue(values, "cursor")
	if err != nil || !ok {
		return nil, err
	}
	ts, id, valid := DecodeEventCursor(raw)
	if !valid {
		return nil, &QueryError{Param: "cursor", Reason: "cursor is not valid"}
	}
	return &db.AgentEventCursor{TS: ts, ID: id}, nil
}

// etagMatches reports whether the If-None-Match header values name etag. The
// comparison is the weak one If-None-Match uses, and "*" matches any tag.
func etagMatches(values []string, etag string) bool {
	for _, value := range values {
		for candidate := range strings.SplitSeq(value, ",") {
			candidate = strings.TrimPrefix(strings.TrimSpace(candidate), "W/")
			if candidate == "*" || candidate == etag {
				return true
			}
		}
	}
	return false
}
