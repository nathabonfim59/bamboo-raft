package api

// GET /api/v1/sandboxes/{sandboxId}/events/stream: the agent's work as it
// happens, one EventStreamFrame per line (application/x-ndjson).
//
// Where it starts:
//
//   - no cursor and no promptId: now. No history is sent; the text of a
//     message being written when the stream opens is sent at offset 0;
//   - cursor: every event after it, in cursor order, then live;
//   - promptId without a cursor: the events of that prompt from its start.
//     The stream ends with done once the prompt ended and everything it wrote
//     was sent.
//
// What it sends: an event frame for each event when it is stored and again
// when it is replaced (a replaced event keeps its position; the frame carries
// the stream's cursor), never an event whose message is still being written;
// text_delta frames for that message's text instead, each one starting where
// the last one ended. When the final event of a streamed message comes, the
// text it holds beyond what was sent goes out as one more delta first, and the
// event names the message in streamedMessageIds: nothing is lost or doubled
// across the joint.
//
// How it reads: the stream subscribes to the api instance's hub
// (agents.StreamHub) before it reads where it starts, then reads on every wake
// what changed after the revision it last read and what each open text holds
// after the offset it last sent (internal/db agent_stream.go). A lost
// notification, a dropped LISTEN connection or a burst only delays a read; the
// store is the truth.
//
// Bounds: a heartbeat after 15 s without a frame, a reconnect frame (with the
// cursor to go on from) after 10 minutes, after a frame the client took longer
// than [DefaultEventStreamSlowWrite] to accept, and when more than
// [DefaultEventStreamMaxBehind] changes wait (a client that far behind reads
// them in cursor order from a new stream). Open streams are limited per account
// and per api instance; a stream over a limit answers 429 rate_limited with
// Retry-After before it starts.
//
// The API key: like the command stream and process attach, an open event stream
// reads its key again every few seconds ([auth.WatchKey]). Once the key is
// revoked or expires the stream ends with one error frame, api_key_revoked or
// api_key_expired, and nothing after it: the sandbox's events are not sent to a
// key that may no longer read them.

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"hash"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"time"
	"unicode/utf8"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// PathSandboxEventsStream is the event stream route pattern.
const PathSandboxEventsStream = "/api/v1/sandboxes/{sandboxId}/events/stream"

// Event stream defaults.
const (
	// DefaultEventStreamHeartbeat is the quiet time after which a heartbeat
	// frame is sent.
	DefaultEventStreamHeartbeat = 15 * time.Second
	// DefaultEventStreamReconnect is the lifetime of a stream.
	DefaultEventStreamReconnect = 10 * time.Minute
	// DefaultEventStreamWriteTimeout bounds the write of one frame.
	DefaultEventStreamWriteTimeout = 30 * time.Second
	// DefaultEventStreamSlowWrite is how long a client may take to accept one
	// frame before the stream ends with reconnect.
	DefaultEventStreamSlowWrite = 5 * time.Second
	// DefaultEventStreamMaxBehind is the most changes one read takes; more
	// waiting means the client is too far behind, and the stream ends with
	// reconnect.
	DefaultEventStreamMaxBehind = 2000
	// DefaultEventStreamsPerAccount is the open streams one account may have
	// on one api instance.
	DefaultEventStreamsPerAccount = 16
	// DefaultEventStreamsPerInstance is the open streams of one api instance.
	DefaultEventStreamsPerInstance = 1000
	// eventStreamRetryAfter is the Retry-After of a stream over a limit.
	eventStreamRetryAfter = 5
	// eventStreamPage is how many events one catch-up read takes, and how
	// many changed events one read of their data takes.
	eventStreamPage = 50
	// eventStreamTextChunk is the most bytes of text one text_delta frame
	// carries.
	eventStreamTextChunk = 16 << 10
)

// Types of the event stream's frames.
const (
	EventFrameTextDelta = "text_delta"
	EventFrameEvent     = "event"
	EventFrameHeartbeat = "heartbeat"
	EventFrameDone      = "done"
	EventFrameReconnect = "reconnect"
	EventFrameError     = "error"
)

// EventStreamFrame is one line of the event stream. Type says which members
// it has.
type EventStreamFrame struct {
	Type           string  `json:"type"`
	ConversationID string  `json:"conversationId,omitempty"`
	PromptID       *string `json:"promptId,omitzero"`
	MessageID      string  `json:"messageId,omitempty"`
	// Offset is set on text_delta only: UTF-16 code units of the message
	// sent before this frame.
	Offset             *int64      `json:"offset,omitzero"`
	Text               *string     `json:"text,omitzero"`
	Event              *AgentEvent `json:"event,omitzero"`
	Cursor             *string     `json:"cursor,omitzero"`
	StreamedMessageIDs []string    `json:"streamedMessageIds,omitempty"`
	PromptRun          *PromptRun  `json:"promptRun,omitzero"`
	Error              string      `json:"error,omitempty"`
	Message            string      `json:"message,omitempty"`
}

// EventStreamStore is what the stream reads. *db.Store implements it.
type EventStreamStore interface {
	Sandbox(ctx context.Context, owner uuid.UUID, id string) (db.Sandbox, error)
	AgentPromptRunOf(ctx context.Context, owner uuid.UUID, sandboxID, promptID string) (db.AgentPromptRun, error)
	AgentStreamStartOf(ctx context.Context, owner uuid.UUID, sandboxID string) (db.AgentStreamStart, error)
	AgentStreamEventsAfter(ctx context.Context, owner uuid.UUID, sandboxID string, after *db.AgentEventCursor, scope db.AgentStreamScope, limit int) ([]db.AgentStreamEvent, bool, error)
	AgentStreamChanges(ctx context.Context, owner uuid.UUID, sandboxID string, afterRev int64, scope db.AgentStreamScope, held []string, limit int) ([]db.AgentStreamKey, int64, bool, error)
	AgentStreamOldestChange(ctx context.Context, owner uuid.UUID, sandboxID string, afterRev int64, scope db.AgentStreamScope) (*db.AgentEventCursor, error)
	AgentStreamStreaming(ctx context.Context, owner uuid.UUID, sandboxID string, scope db.AgentStreamScope) ([]db.AgentStreamKey, error)
	AgentStreamEventsByID(ctx context.Context, owner uuid.UUID, sandboxID string, ids []string, scope db.AgentStreamScope) ([]db.AgentStreamEvent, error)
	AgentStreamTexts(ctx context.Context, owner uuid.UUID, sandboxID string, marks []db.AgentTextMark, scope db.AgentStreamScope) ([]db.AgentStreamText, error)
}

var _ EventStreamStore = (*db.Store)(nil)

// EventStreamHub wakes the streams of a sandbox after its agent work changed.
// *agents.StreamHub implements it.
type EventStreamHub interface {
	Subscribe(sandboxID string) (wake <-chan struct{}, cancel func())
}

// EventStreamClock is the stream's time: heartbeats, the reconnect and the
// slow-client measure. A test seam.
type EventStreamClock interface {
	Now() time.Time
	After(d time.Duration) <-chan time.Time
}

// realStreamClock is the wall clock.
type realStreamClock struct{}

func (realStreamClock) Now() time.Time                         { return time.Now() }
func (realStreamClock) After(d time.Duration) <-chan time.Time { return time.After(d) }

// EventStreamOptions configures the event stream.
type EventStreamOptions struct {
	// Store and Hub are required.
	Store EventStreamStore
	Hub   EventStreamHub
	// Logger receives failures. Nil discards.
	Logger *slog.Logger
	// PerAccount and PerInstance are the limits of open streams; zero takes
	// the defaults.
	PerAccount  int
	PerInstance int
	// Heartbeat, Reconnect, WriteTimeout, SlowWrite and MaxBehind replace the
	// defaults when positive.
	Heartbeat    time.Duration
	Reconnect    time.Duration
	WriteTimeout time.Duration
	SlowWrite    time.Duration
	MaxBehind    int
	// Clock is a test seam; nil is the wall clock.
	Clock EventStreamClock
}

// EventStreamHandler serves the event stream.
type EventStreamHandler struct {
	store                                    EventStreamStore
	hub                                      EventStreamHub
	logger                                   *slog.Logger
	heartbeat, reconnect, writeTimeout, slow time.Duration
	maxBehind                                int
	clock                                    EventStreamClock
	limits                                   *streamLimits
}

// NewEventStreamHandler validates options.
func NewEventStreamHandler(o EventStreamOptions) (*EventStreamHandler, error) {
	if o.Store == nil || o.Hub == nil {
		return nil, errors.New("api: the event stream needs a store and a hub")
	}
	if o.PerAccount < 0 || o.PerInstance < 0 {
		return nil, errors.New("api: negative event stream limit")
	}
	pick := func(v, def time.Duration) time.Duration {
		if v > 0 {
			return v
		}
		return def
	}
	h := &EventStreamHandler{
		store: o.Store, hub: o.Hub, logger: o.Logger, clock: o.Clock,
		heartbeat:    pick(o.Heartbeat, DefaultEventStreamHeartbeat),
		reconnect:    pick(o.Reconnect, DefaultEventStreamReconnect),
		writeTimeout: pick(o.WriteTimeout, DefaultEventStreamWriteTimeout),
		slow:         pick(o.SlowWrite, DefaultEventStreamSlowWrite),
		maxBehind:    cmp.Or(max(o.MaxBehind, 0), DefaultEventStreamMaxBehind),
		limits: newStreamLimits(cmp.Or(o.PerAccount, DefaultEventStreamsPerAccount),
			cmp.Or(o.PerInstance, DefaultEventStreamsPerInstance)),
	}
	if h.logger == nil {
		h.logger = slog.New(slog.DiscardHandler)
	}
	if h.clock == nil {
		h.clock = realStreamClock{}
	}
	return h, nil
}

// RegisterEventStream adds the route to mux.
func RegisterEventStream(mux authz.Mux, h *EventStreamHandler) {
	mux.Handle("GET "+PathSandboxEventsStream, h)
}

// streamLimits counts the open streams of an api instance.
type streamLimits struct {
	perAccount, total int

	mu      sync.Mutex
	used    int
	byOwner map[uuid.UUID]int
}

func newStreamLimits(perAccount, total int) *streamLimits {
	return &streamLimits{perAccount: perAccount, total: total, byOwner: map[uuid.UUID]int{}}
}

// acquire takes a place for owner and returns the function that gives it back
// (safe to call more than once), or false when a limit is reached.
func (l *streamLimits) acquire(owner uuid.UUID) (func(), bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.used >= l.total || l.byOwner[owner] >= l.perAccount {
		return nil, false
	}
	l.used++
	l.byOwner[owner]++
	return sync.OnceFunc(func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.used--
		if l.byOwner[owner]--; l.byOwner[owner] <= 0 {
			delete(l.byOwner, owner)
		}
	}), true
}

// eventStreamBusy is the answer of a stream over a limit.
func eventStreamBusy() *apierr.Error {
	out := apierr.New(http.StatusTooManyRequests, apierr.CodeRateLimited,
		"too many event streams are open; close one or retry shortly").RetryAfterSeconds(eventStreamRetryAfter)
	out.RetryAfter = eventStreamRetryAfter
	return out
}

// eventStreamQuery is a parsed stream query.
type eventStreamQuery struct {
	scope    db.AgentStreamScope
	cursor   *db.AgentEventCursor
	promptID string
}

// parseEventStreamQuery validates the query: cursor, type and conversation as
// GET /events reads them, and promptId. Errors are QueryErrors naming the
// parameter, never its value.
func parseEventStreamQuery(values url.Values) (eventStreamQuery, error) {
	for _, name := range slices.Sorted(maps.Keys(values)) {
		switch name {
		case "cursor", "type", "conversation", "promptId":
		default:
			return eventStreamQuery{}, &QueryError{Param: name, Reason: "unsupported query parameter"}
		}
	}
	var (
		q   eventStreamQuery
		err error
	)
	if q.scope.Types, err = eventTypesParam(values); err != nil {
		return eventStreamQuery{}, err
	}
	if q.scope.Conversations, err = eventConversationsParam(values); err != nil {
		return eventStreamQuery{}, err
	}
	if q.cursor, err = eventCursorParam(values); err != nil {
		return eventStreamQuery{}, err
	}
	raw, ok, err := singleValue(values, "promptId")
	if err != nil {
		return eventStreamQuery{}, err
	}
	if ok {
		q.promptID = raw
	}
	return q, nil
}

// ServeHTTP serves the stream. Errors before the first frame are normal JSON
// error answers; after it, one error frame ends the stream. The request's API
// key is read again while the stream is open, as for the command stream
// ([auth.WatchKey]): once it is revoked or expires the stream ends with an
// api_key_revoked or api_key_expired error frame.
func (h *EventStreamHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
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
	q, err := parseEventStreamQuery(values)
	if err != nil {
		apierr.WriteError(w, r, queryFailure(err))
		return
	}
	ctx := r.Context()
	sandboxID := r.PathValue(ParamSandboxID)
	if _, err := h.store.Sandbox(ctx, owner, sandboxID); err != nil {
		h.fail(w, r, "read sandbox", err)
		return
	}
	if q.promptID != "" {
		if !agentValidID(q.promptID) {
			apierr.WriteError(w, r, coreNotFound())
			return
		}
		if _, err := h.store.AgentPromptRunOf(ctx, owner, sandboxID, q.promptID); err != nil {
			h.fail(w, r, "read prompt run", err)
			return
		}
		q.scope.TaskID = q.promptID
	}
	release, ok := h.limits.acquire(owner)
	if !ok {
		apierr.WriteError(w, r, eventStreamBusy())
		return
	}
	defer release()

	// Subscribed before the start is read: a change committed after the read
	// wakes the stream.
	wake, cancel := h.hub.Subscribe(sandboxID)
	defer cancel()
	s := &eventStream{
		h: h, ctx: ctx, request: ctx, owner: owner, sandboxID: sandboxID, q: q,
		marks: map[textKey]*streamMark{}, sentRev: map[string]int64{}, held: map[string]db.AgentEventCursor{},
	}
	start, err := h.store.AgentStreamStartOf(ctx, owner, sandboxID)
	if err != nil {
		h.fail(w, r, "read stream start", err)
		return
	}
	// The messages being written now: the cursor stays before them until
	// their final event is sent.
	streaming, err := h.store.AgentStreamStreaming(ctx, owner, sandboxID, q.scope)
	if err != nil {
		h.fail(w, r, "read streaming events", err)
		return
	}
	for _, k := range streaming {
		s.held[k.ID] = db.AgentEventCursor{TS: k.TS, ID: k.ID}
	}
	s.rev = start.Rev
	switch {
	case q.cursor != nil:
		s.after, s.catchUp = q.cursor, true
	case q.promptID != "":
		s.catchUp = true
	default:
		s.after = start.After
	}

	// From here on the stream runs on a context that also ends with its key.
	keyCtx, stopKeyWatch := auth.WatchKey(ctx)
	defer stopKeyWatch()
	s.ctx = keyCtx

	w.Header().Set("Content-Type", commandNDJSONMediaType)
	w.WriteHeader(http.StatusOK)
	s.encoder = jsontext.NewEncoder(w)
	s.control = http.NewResponseController(w)
	_ = s.control.Flush() // the headers go out now; a writer without Flush is fine
	s.run(keyCtx, wake)
}

// fail answers a failure before the stream started. A canceled request gets
// none.
func (h *EventStreamHandler) fail(w http.ResponseWriter, r *http.Request, op string, err error) {
	ctx := r.Context()
	if ctx.Err() != nil {
		return
	}
	if errors.Is(err, db.ErrNotFound) {
		apierr.WriteError(w, r, coreNotFound())
		return
	}
	h.logger.ErrorContext(ctx, "api: event stream failed", "op", op, "error", coreErrorName(err))
	apierr.WriteError(w, r, coreInternal())
}

// textKey names one open text.
type textKey struct{ event, message string }

// streamMark is what a stream sent of one open text: how much (the store's
// mark) and a hash of it, to check the final event's content against.
type streamMark struct {
	db.AgentTextMark
	sum hash.Hash
}

// eventStream is one open stream.
//
// Its cursor is safe: a stream opened again from any cursor it handed out
// misses nothing. Every in-scope event at or before the cursor was sent as it
// is now, so the cursor never passes an event the stream holds back (a message
// still being written: held) or one it read as changed and has not sent yet
// (pending). The reconnect frame's cursor also stays before every change the
// stream has not read yet (unread). Clients drop the events they get twice by
// id.
type eventStream struct {
	h         *EventStreamHandler
	request   context.Context // the request's own context
	ctx       context.Context // the stream's: the request's, and ended with the API key too
	owner     uuid.UUID
	sandboxID string
	q         eventStreamQuery

	encoder *jsontext.Encoder
	control *http.ResponseController

	// after is the position of the newest event sent (or where the stream
	// started).
	after *db.AgentEventCursor
	// catchUp is true until the events after the start were read in cursor
	// order.
	catchUp bool
	// rev is the revision up to which every change was read.
	rev int64
	// sentRev holds the revision sent for an event whose sent data is newer
	// than rev: the change is not sent again when it is read.
	sentRev map[string]int64
	// marks are what was sent of each open text.
	marks map[textKey]*streamMark
	// held are the events in scope whose message is still being written, by
	// id: not sent until final.
	held map[string]db.AgentEventCursor
	// pending are the positions of the changes being sent, in cursor order;
	// those before pendingAt were sent.
	pending   []db.AgentEventCursor
	pendingAt int
	// unread is the position of the first change after rev, as the stream
	// ends with reconnect.
	unread *db.AgentEventCursor

	lastFrame   time.Time
	reconnectAt time.Time
	// ended is set once a last frame was written (or the client is gone).
	ended bool
}

// errStreamEnd ends the stream: a last frame was written, or a write failed.
var errStreamEnd = errors.New("api: event stream ended")

// run sends what is there, then reads again on every wake and every
// heartbeat (a lost wake costs one heartbeat at most), until the end.
func (s *eventStream) run(ctx context.Context, wake <-chan struct{}) {
	now := s.h.clock.Now()
	s.lastFrame, s.reconnectAt = now, now.Add(s.h.reconnect)
	for {
		if ctx.Err() != nil {
			s.endOnContext(ctx)
			return
		}
		if err := s.read(ctx); err != nil {
			switch {
			case ctx.Err() != nil:
				// The request ended or the key did: a failed read is no failure.
				s.endOnContext(ctx)
			case !errors.Is(err, errStreamEnd):
				s.h.logger.WarnContext(ctx, "api: event stream read failed", "error", coreErrorName(err))
				internal := coreInternal()
				_ = s.write(EventStreamFrame{Type: EventFrameError, Error: internal.Code, Message: internal.Message})
			}
			return
		}
		if s.ended {
			return
		}
		now := s.h.clock.Now()
		if !now.Before(s.reconnectAt) {
			_ = s.writeReconnect()
			return
		}
		beat := s.lastFrame.Add(s.h.heartbeat)
		if !now.Before(beat) {
			if s.write(EventStreamFrame{Type: EventFrameHeartbeat}) != nil {
				return
			}
			beat = s.lastFrame.Add(s.h.heartbeat)
		}
		due := beat
		if s.reconnectAt.Before(due) {
			due = s.reconnectAt
		}
		select {
		case <-ctx.Done():
			s.endOnContext(ctx)
			return
		case <-wake:
		case <-s.h.clock.After(due.Sub(now)):
		}
	}
}

// endOnContext ends the stream once ctx is done. When the API key ended and
// the request is still alive, the last frame is the key's error frame
// (api_key_revoked or api_key_expired, as the other streams give it); a request
// that ended gets no frame.
func (s *eventStream) endOnContext(ctx context.Context) {
	keyErr := auth.KeyEnded(ctx)
	if keyErr == nil || s.request.Err() != nil {
		return
	}
	ended := auth.KeyEndedError(keyErr, true)
	_ = s.write(EventStreamFrame{Type: EventFrameError, Error: ended.Code, Message: ended.Message})
}

// read sends everything that changed since the last read: with a prompt, its
// run is read first, so that once it ended everything it wrote is read after
// and sent before done.
func (s *eventStream) read(ctx context.Context) error {
	var run *db.AgentPromptRun
	if s.q.promptID != "" {
		r, err := s.h.store.AgentPromptRunOf(ctx, s.owner, s.sandboxID, s.q.promptID)
		if err != nil {
			return err
		}
		if r.Status.Done() {
			run = &r
		}
	}
	if s.catchUp {
		if err := s.readCatchUp(ctx); err != nil {
			return err
		}
		s.catchUp = false
	}
	if err := s.readTexts(ctx); err != nil {
		return err
	}
	if err := s.readChanges(ctx); err != nil {
		return err
	}
	if run != nil {
		view := promptRunView(*run)
		_ = s.write(EventStreamFrame{Type: EventFrameDone, PromptRun: &view})
		s.ended = true
	}
	return nil
}

// readCatchUp sends the events after the start in cursor order.
func (s *eventStream) readCatchUp(ctx context.Context) error {
	for {
		if err := s.checkLifetime(); err != nil {
			return err
		}
		events, more, err := s.h.store.AgentStreamEventsAfter(ctx, s.owner, s.sandboxID, s.after, s.q.scope, eventStreamPage)
		if err != nil {
			return err
		}
		for i := range events {
			e := &events[i]
			if e.Rev > s.rev {
				s.sentRev[e.ID] = e.Rev
			}
			if err := s.sendEvent(e); err != nil {
				return err
			}
			// A held event is not sent, but the next page starts after it.
			if s.after == nil || cursorLess(*s.after, eventPosition(e)) {
				s.after = new(eventPosition(e))
			}
		}
		if !more {
			return nil
		}
	}
}

// readTexts sends what each open text holds after what was sent of it.
func (s *eventStream) readTexts(ctx context.Context) error {
	marks := make([]db.AgentTextMark, 0, len(s.marks))
	for _, m := range s.marks {
		marks = append(marks, m.AgentTextMark)
	}
	texts, err := s.h.store.AgentStreamTexts(ctx, s.owner, s.sandboxID, marks, s.q.scope)
	if err != nil {
		return err
	}
	for _, t := range texts {
		if _, ok := s.held[t.EventID]; !ok {
			s.held[t.EventID] = db.AgentEventCursor{TS: t.TS, ID: t.EventID}
		}
		key := textKey{t.EventID, t.MessageID}
		m := s.marks[key]
		if m == nil {
			m = &streamMark{AgentTextMark: db.AgentTextMark{EventID: t.EventID, MessageID: t.MessageID}, sum: sha256.New()}
			s.marks[key] = m
		}
		if err := s.sendDelta(t.ConversationID, t.TaskID, t.MessageID, m.Units, t.Text); err != nil {
			return err
		}
		m.Units += db.AgentUTF16Len(t.Text)
		m.Chars += int64(utf8.RuneCountInString(t.Text))
		m.sum.Write([]byte(t.Text))
	}
	return nil
}

// readChanges sends the events written after the last revision read, in
// cursor order.
func (s *eventStream) readChanges(ctx context.Context) error {
	if err := s.checkLifetime(); err != nil {
		return err
	}
	// The held events are listed out of scope too: a replacement that took
	// one out of the scope ends its hold.
	held := slices.Sorted(maps.Keys(s.held))
	keys, upTo, more, err := s.h.store.AgentStreamChanges(ctx, s.owner, s.sandboxID, s.rev, s.q.scope, held, s.h.maxBehind)
	if err != nil {
		return err
	}
	if more {
		// Too far behind: a new stream reads the backlog in cursor order, page
		// by page, from before the first event that changed (a replacement of
		// an event before the cursor included): the reconnect cursor stays
		// before every change not read.
		_ = s.writeReconnect()
		return errStreamEnd
	}
	// Read up to upTo: what is after it is unread, what is up to it pending
	// until sent.
	s.rev = max(s.rev, upTo)
	keys = slices.DeleteFunc(keys, func(k db.AgentStreamKey) bool { return s.sentRev[k.ID] >= k.Rev })
	// Sent in cursor order; until each is sent, the cursor stays before it.
	slices.SortFunc(keys, func(a, b db.AgentStreamKey) int {
		return cmp.Or(cmp.Compare(a.TS, b.TS), cmp.Compare(a.ID, b.ID))
	})
	s.pending, s.pendingAt = make([]db.AgentEventCursor, len(keys)), 0
	for i, k := range keys {
		s.pending[i] = db.AgentEventCursor{TS: k.TS, ID: k.ID}
	}
	for chunk := range slices.Chunk(keys, eventStreamPage) {
		if err := s.checkLifetime(); err != nil {
			return err
		}
		ids := make([]string, len(chunk))
		for i, k := range chunk {
			ids[i] = k.ID
		}
		events, err := s.h.store.AgentStreamEventsByID(ctx, s.owner, s.sandboxID, ids, s.q.scope)
		if err != nil {
			return err
		}
		byID := make(map[string]*db.AgentStreamEvent, len(events))
		for i := range events {
			byID[events[i].ID] = &events[i]
		}
		// In the keys' order, which is cursor order: an event keeps its ts.
		for _, k := range chunk {
			e := byID[k.ID]
			if e == nil {
				// Out of the scope now (or gone): nothing to send, and
				// nothing to hold the cursor for.
				s.drop(k.ID)
				s.passPending(db.AgentEventCursor{TS: k.TS, ID: k.ID})
				continue
			}
			if e.Rev > upTo {
				s.sentRev[e.ID] = e.Rev
			}
			if err := s.sendEvent(e); err != nil {
				return err
			}
		}
	}
	s.pending, s.pendingAt = nil, 0
	maps.DeleteFunc(s.sentRev, func(_ string, rev int64) bool { return rev <= s.rev })
	return nil
}

// checkLifetime ends the stream with reconnect once its lifetime is over.
func (s *eventStream) checkLifetime() error {
	if s.h.clock.Now().Before(s.reconnectAt) {
		return nil
	}
	_ = s.writeReconnect()
	return errStreamEnd
}

// sendEvent sends one event, unless its message is still being written: that
// one is held until its final event comes. A final event of a message whose
// text was streamed first gets the rest of its text as deltas, then names the
// message in streamedMessageIds; when its content does not start with what
// was streamed, it goes whole, without the name.
func (s *eventStream) sendEvent(e *db.AgentStreamEvent) error {
	pos := eventPosition(e)
	if e.Streaming() {
		s.held[e.ID] = pos
		s.passPending(pos)
		return nil
	}
	var streamed []string
	var open []*streamMark
	for k, m := range s.marks {
		if k.event == e.ID {
			open = append(open, m)
		}
	}
	if len(open) > 0 {
		m := open[0]
		for _, o := range open {
			if o.MessageID == e.ID {
				m = o
			}
		}
		if content, ok := eventContent(e.Data); ok && (len(open) == 1 || m.MessageID == e.ID) {
			if head, tail, ok := utf16Split(content, m.Units); ok && sameSum(head, m.sum) {
				if err := s.sendDelta(e.ConversationID, e.TaskID, m.MessageID, m.Units, tail); err != nil {
					return err
				}
				streamed = []string{m.MessageID}
			}
		}
	}
	// The event goes now: its text and the cursor no longer wait for it.
	s.drop(e.ID)
	s.passPending(pos)
	if s.after == nil || cursorLess(*s.after, pos) {
		s.after = &pos
	}
	view := agentEventView(e.SandboxEvent)
	return s.write(EventStreamFrame{
		Type: EventFrameEvent, Event: &view, Cursor: new(s.cursor()), StreamedMessageIDs: streamed,
	})
}

// drop forgets an event the stream no longer sends: it is not held, and
// what was sent of its text is forgotten.
func (s *eventStream) drop(id string) {
	delete(s.held, id)
	for k := range s.marks {
		if k.event == id {
			delete(s.marks, k)
		}
	}
}

// passPending marks the pending changes up to pos as dealt with.
func (s *eventStream) passPending(pos db.AgentEventCursor) {
	for s.pendingAt < len(s.pending) && !cursorLess(pos, s.pending[s.pendingAt]) {
		s.pendingAt++
	}
}

// sendDelta sends text as text_delta frames from offset, in pieces of at most
// eventStreamTextChunk bytes, so that a long text (the whole of a reply, for a
// stream that joins late) never makes one frame too long for the slow-client
// rule.
func (s *eventStream) sendDelta(conversationID, taskID, messageID string, offset int64, text string) error {
	for text != "" {
		piece := text
		if len(piece) > eventStreamTextChunk {
			cut := eventStreamTextChunk
			for !utf8.RuneStart(text[cut]) {
				cut--
			}
			piece = text[:cut]
		}
		if err := s.write(EventStreamFrame{
			Type: EventFrameTextDelta, ConversationID: conversationID, PromptID: agentNullable(taskID),
			MessageID: messageID, Offset: new(offset), Text: new(piece),
		}); err != nil {
			return err
		}
		offset += db.AgentUTF16Len(piece)
		text = text[len(piece):]
	}
	return nil
}

// cursor is the stream's cursor: the position of the newest event sent, or of
// the start, unless an event at or before it is held or pending: then a
// position just before the first of those. A stream that never had a position
// gives the position before every event, so that going on from it misses
// nothing.
func (s *eventStream) cursor() string {
	var hold *db.AgentEventCursor
	for _, p := range s.held {
		if hold == nil || cursorLess(p, *hold) {
			hold = &p
		}
	}
	if s.pendingAt < len(s.pending) {
		if p := s.pending[s.pendingAt]; hold == nil || cursorLess(p, *hold) {
			hold = &p
		}
	}
	if p := s.unread; p != nil && (hold == nil || cursorLess(*p, *hold)) {
		hold = p
	}
	if hold != nil && (s.after == nil || !cursorLess(*s.after, *hold)) {
		// Every event of an earlier millisecond comes before the hold; those
		// of its own millisecond are sent again.
		if hold.TS == 0 {
			return EncodeEventCursor(0, "0")
		}
		return EncodeEventCursor(hold.TS-1, "0")
	}
	if s.after == nil {
		return EncodeEventCursor(0, "0")
	}
	return EncodeEventCursor(s.after.TS, s.after.ID)
}

// writeReconnect writes the last frame of a stream that should be opened
// again. Its cursor stays before the first change committed after the last
// read too (a replacement of an event already sent included): a new stream
// from it sends that change. When that cannot be read, the stream ends with
// an error frame instead, and the client goes on from the last event's
// cursor.
func (s *eventStream) writeReconnect() error {
	if s.ended {
		return errStreamEnd
	}
	unread, err := s.h.store.AgentStreamOldestChange(s.ctx, s.owner, s.sandboxID, s.rev, s.q.scope)
	if err != nil {
		if s.ctx.Err() != nil {
			s.endOnContext(s.ctx)
		} else {
			s.h.logger.WarnContext(s.ctx, "api: event stream read failed", "error", coreErrorName(err))
			internal := coreInternal()
			_ = s.write(EventStreamFrame{Type: EventFrameError, Error: internal.Code, Message: internal.Message})
		}
		s.ended = true
		return errStreamEnd
	}
	s.unread = unread
	err = s.write(EventStreamFrame{Type: EventFrameReconnect, Cursor: new(s.cursor())})
	s.ended = true
	return err
}

// write sends one frame under the frame deadline. A frame the client took
// longer than the slow-write bound to accept ends the stream with reconnect.
func (s *eventStream) write(frame EventStreamFrame) error {
	if s.ended {
		return errStreamEnd
	}
	start := s.h.clock.Now()
	if err := writeFrameDeadline(s.encoder, s.control, s.h.writeTimeout, frame); err != nil {
		s.ended = true
		return errStreamEnd
	}
	s.lastFrame = s.h.clock.Now()
	if frame.Type != EventFrameReconnect && frame.Type != EventFrameError && s.lastFrame.Sub(start) > s.h.slow {
		_ = s.writeReconnect()
		return errStreamEnd
	}
	return nil
}

// eventPosition is the place of an event in cursor order.
func eventPosition(e *db.AgentStreamEvent) db.AgentEventCursor {
	return db.AgentEventCursor{TS: e.Timestamp, ID: e.ID}
}

// cursorLess reports whether position a comes before b.
func cursorLess(a, b db.AgentEventCursor) bool {
	return a.TS < b.TS || a.TS == b.TS && a.ID < b.ID
}

// agentEventView is an event as the v1 API shows it.
func agentEventView(e agentwire.SandboxEvent) AgentEvent {
	return AgentEvent{
		ID: e.ID, Type: string(e.Type), Timestamp: e.Timestamp,
		TaskID: agentNullable(e.TaskID), ConversationID: agentNullable(e.ConversationID), Data: e.Data,
	}
}

// eventContent reads data.content of an event; false when it has none.
func eventContent(data jsontext.Value) (string, bool) {
	var v struct {
		Content *string `json:"content"`
	}
	if len(data) == 0 || json.Unmarshal(data, &v) != nil || v.Content == nil {
		return "", false
	}
	return *v.Content, true
}

// sameSum reports whether s hashes to what sum holds.
func sameSum(s string, sum hash.Hash) bool {
	want := sha256.Sum256([]byte(s))
	return bytes.Equal(want[:], sum.Sum(nil))
}

// utf16Split cuts s after its first units UTF-16 code units; false when s is
// shorter or the cut falls inside a character.
func utf16Split(s string, units int64) (head, tail string, ok bool) {
	var n int64
	for i, r := range s {
		if n == units {
			return s[:i], s[i:], true
		}
		if n > units {
			return "", "", false
		}
		if r >= 0x10000 {
			n += 2
		} else {
			n++
		}
	}
	if n == units {
		return s, "", true
	}
	return "", "", false
}
