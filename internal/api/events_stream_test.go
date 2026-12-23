package api_test

// GET /events/stream over an in-memory store, a hub the test drives and a
// clock the test moves. Every frame is checked against the EventStreamFrame
// schema of the v1 API document, and every answer before the stream starts
// against the operation's responses. The store queries themselves are tested
// over Postgres (internal/db agent_stream_pg_test.go).

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf16"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

const (
	streamTestSandbox      = "bx_23456789"
	streamTestOtherSandbox = "bx_98765432"
	streamTestOtherOwner   = "018f4b1c-7e2d-7a3b-9c4d-cba987654321"
	streamTestConv         = "0190c3a4-1b2c-7d3e-8f40-000000000001"
)

// streamTestEvent is one stored event with its revision.
type streamTestEvent struct {
	ev  agentwire.SandboxEvent
	rev int64
}

// streamTestStore is the stream's store in memory: one sandbox of the compat
// owner holds the events; another owner has streamTestOtherSandbox.
type streamTestStore struct {
	mu      sync.Mutex
	events  map[string]*streamTestEvent
	texts   map[[2]string]string
	runs    map[string]db.AgentPromptRun
	clock   int64
	lastRev int64
	// changes counts the reads of changes; failChanges fails them.
	changes     int
	failChanges bool
}

func newStreamTestStore() *streamTestStore {
	return &streamTestStore{
		events: map[string]*streamTestEvent{}, texts: map[[2]string]string{},
		runs: map[string]db.AgentPromptRun{}, clock: 1_700_000_000_000,
	}
}

func streamTestStreaming(e agentwire.SandboxEvent) bool {
	var data struct {
		Streaming bool `json:"is_streaming"`
	}
	return e.Type == agentwire.EventResponse && len(e.Data) > 0 && json.Unmarshal(e.Data, &data) == nil && data.Streaming
}

// put stores an event as the agent server sends it: a new id takes the next
// timestamp, a known one keeps its own; both take the next revision. A final
// event drops its open texts.
func (s *streamTestStore) put(e agentwire.SandboxEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastRev++
	if old, ok := s.events[e.ID]; ok {
		e.Timestamp = old.ev.Timestamp
	} else {
		s.clock++
		e.Timestamp = s.clock
	}
	s.events[e.ID] = &streamTestEvent{ev: e, rev: s.lastRev}
	if !streamTestStreaming(e) {
		for k := range s.texts {
			if k[0] == e.ID {
				delete(s.texts, k)
			}
		}
	}
}

// appendText appends to the open text of a message.
func (s *streamTestStore) appendText(eventID, messageID, text string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.texts[[2]string{eventID, messageID}] += text
}

func (s *streamTestStore) setRun(r db.AgentPromptRun) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.CreatedAt.IsZero() {
		r.CreatedAt = time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	}
	s.runs[r.ID] = r
}

func (s *streamTestStore) changeReads() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.changes
}

func (s *streamTestStore) owns(owner uuid.UUID, sandboxID string) bool {
	return owner.String() == coreCompatOwner && sandboxID == streamTestSandbox
}

func (s *streamTestStore) Sandbox(_ context.Context, owner uuid.UUID, id string) (db.Sandbox, error) {
	if s.owns(owner, id) || owner.String() == streamTestOtherOwner && id == streamTestOtherSandbox {
		return db.Sandbox{ID: id, OwnerID: owner}, nil
	}
	return db.Sandbox{}, db.ErrNotFound
}

func (s *streamTestStore) AgentPromptRunOf(_ context.Context, owner uuid.UUID, sandboxID, id string) (db.AgentPromptRun, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[id]
	if !ok || !s.owns(owner, sandboxID) {
		return db.AgentPromptRun{}, db.ErrNotFound
	}
	return r, nil
}

func streamTestInScope(e agentwire.SandboxEvent, sc db.AgentStreamScope) bool {
	return (len(sc.Conversations) == 0 || slices.Contains(sc.Conversations, e.ConversationID)) &&
		(len(sc.Types) == 0 || slices.Contains(sc.Types, e.Type)) &&
		(sc.TaskID == "" || e.TaskID == sc.TaskID)
}

func streamTestPosLess(a, b agentwire.SandboxEvent) int {
	return cmp.Or(cmp.Compare(a.Timestamp, b.Timestamp), cmp.Compare(a.ID, b.ID))
}

func (s *streamTestStore) AgentStreamStartOf(_ context.Context, owner uuid.UUID, sandboxID string) (db.AgentStreamStart, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.owns(owner, sandboxID) {
		return db.AgentStreamStart{}, nil
	}
	out := db.AgentStreamStart{Rev: s.lastRev}
	for _, e := range s.events {
		if out.After == nil || e.ev.Timestamp > out.After.TS {
			out.After = &db.AgentEventCursor{TS: e.ev.Timestamp, ID: e.ev.ID}
		}
	}
	return out, nil
}

func (s *streamTestStore) AgentStreamEventsAfter(_ context.Context, owner uuid.UUID, sandboxID string, after *db.AgentEventCursor, sc db.AgentStreamScope, limit int) ([]db.AgentStreamEvent, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.owns(owner, sandboxID) {
		return nil, false, nil
	}
	var out []db.AgentStreamEvent
	for _, e := range s.events {
		if after != nil && (e.ev.Timestamp < after.TS || e.ev.Timestamp == after.TS && e.ev.ID <= after.ID) {
			continue
		}
		if streamTestInScope(e.ev, sc) {
			out = append(out, db.AgentStreamEvent{SandboxEvent: e.ev, Rev: e.rev})
		}
	}
	slices.SortFunc(out, func(a, b db.AgentStreamEvent) int { return streamTestPosLess(a.SandboxEvent, b.SandboxEvent) })
	if len(out) > limit {
		return out[:limit], true, nil
	}
	return out, false, nil
}

func (s *streamTestStore) AgentStreamChanges(_ context.Context, owner uuid.UUID, sandboxID string, afterRev int64, sc db.AgentStreamScope, held []string, limit int) ([]db.AgentStreamKey, int64, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.changes++
	if s.failChanges {
		return nil, 0, false, errors.New("store down")
	}
	if !s.owns(owner, sandboxID) {
		return nil, afterRev, false, nil
	}
	var keys []db.AgentStreamKey
	for _, e := range s.events {
		if e.rev > afterRev && (streamTestInScope(e.ev, sc) || slices.Contains(held, e.ev.ID)) {
			keys = append(keys, db.AgentStreamKey{ID: e.ev.ID, TS: e.ev.Timestamp, Rev: e.rev})
		}
	}
	slices.SortFunc(keys, func(a, b db.AgentStreamKey) int { return cmp.Compare(a.Rev, b.Rev) })
	if len(keys) > limit {
		return keys[:limit], keys[limit-1].Rev, true, nil
	}
	return keys, max(afterRev, s.lastRev), false, nil
}

func (s *streamTestStore) AgentStreamOldestChange(_ context.Context, owner uuid.UUID, sandboxID string, afterRev int64, sc db.AgentStreamScope) (*db.AgentEventCursor, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out *db.AgentEventCursor
	for _, e := range s.events {
		if !s.owns(owner, sandboxID) || e.rev <= afterRev || !streamTestInScope(e.ev, sc) {
			continue
		}
		if out == nil || e.ev.Timestamp < out.TS || e.ev.Timestamp == out.TS && e.ev.ID < out.ID {
			out = &db.AgentEventCursor{TS: e.ev.Timestamp, ID: e.ev.ID}
		}
	}
	return out, nil
}

func (s *streamTestStore) AgentStreamStreaming(_ context.Context, owner uuid.UUID, sandboxID string, sc db.AgentStreamScope) ([]db.AgentStreamKey, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []db.AgentStreamKey
	for _, e := range s.events {
		if s.owns(owner, sandboxID) && streamTestStreaming(e.ev) && streamTestInScope(e.ev, sc) {
			out = append(out, db.AgentStreamKey{ID: e.ev.ID, TS: e.ev.Timestamp, Rev: e.rev})
		}
	}
	return out, nil
}

func (s *streamTestStore) AgentStreamEventsByID(_ context.Context, owner uuid.UUID, sandboxID string, ids []string, sc db.AgentStreamScope) ([]db.AgentStreamEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []db.AgentStreamEvent
	for _, id := range ids {
		if e, ok := s.events[id]; ok && s.owns(owner, sandboxID) && streamTestInScope(e.ev, sc) {
			out = append(out, db.AgentStreamEvent{SandboxEvent: e.ev, Rev: e.rev})
		}
	}
	return out, nil
}

func (s *streamTestStore) AgentStreamTexts(_ context.Context, owner uuid.UUID, sandboxID string, marks []db.AgentTextMark, sc db.AgentStreamScope) ([]db.AgentStreamText, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.owns(owner, sandboxID) {
		return nil, nil
	}
	var out []db.AgentStreamText
	for k, text := range s.texts {
		e, ok := s.events[k[0]]
		if !ok || !streamTestStreaming(e.ev) || !streamTestInScope(e.ev, sc) {
			continue
		}
		var mark db.AgentTextMark
		for _, m := range marks {
			if m.EventID == k[0] && m.MessageID == k[1] {
				mark = m
			}
		}
		runes := []rune(text)
		if int64(len(utf16.Encode(runes))) <= mark.Units || int64(len(runes)) < mark.Chars {
			continue
		}
		out = append(out, db.AgentStreamText{
			EventID: k[0], TS: e.ev.Timestamp, MessageID: k[1], ConversationID: e.ev.ConversationID, TaskID: e.ev.TaskID,
			Offset: mark.Units, Text: string(runes[mark.Chars:]),
		})
	}
	return out, nil
}

// streamTestHub is the hub: notify wakes every stream of the sandbox.
type streamTestHub struct {
	mu   sync.Mutex
	subs map[chan struct{}]string
}

func (h *streamTestHub) Subscribe(sandboxID string) (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.subs == nil {
		h.subs = map[chan struct{}]string{}
	}
	h.subs[ch] = sandboxID
	return ch, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		delete(h.subs, ch)
	}
}

func (h *streamTestHub) notify() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for ch := range h.subs {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (h *streamTestHub) open() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.subs)
}

// streamTestClock is time the test moves. regs counts the waits taken.
type streamTestClock struct {
	mu      sync.Mutex
	now     time.Time
	regs    int
	waiters []streamTestWaiter
}

type streamTestWaiter struct {
	at time.Time
	ch chan time.Time
}

func (c *streamTestClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *streamTestClock) After(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := make(chan time.Time, 1)
	c.regs++
	if d <= 0 {
		ch <- c.now
		return ch
	}
	c.waiters = append(c.waiters, streamTestWaiter{at: c.now.Add(d), ch: ch})
	return ch
}

func (c *streamTestClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	c.waiters = slices.DeleteFunc(c.waiters, func(w streamTestWaiter) bool {
		if w.at.After(c.now) {
			return false
		}
		w.ch <- c.now
		return true
	})
}

// awaitWaits waits until the stream took at least n waits: it is blocked.
func (c *streamTestClock) awaitWaits(t *testing.T, n int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		c.mu.Lock()
		regs := c.regs
		c.mu.Unlock()
		if regs >= n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the stream took %d waits, want %d", regs, n)
		}
		time.Sleep(time.Millisecond)
	}
}

// streamTestWriter is the client: every line written goes to lines.
// onFlush runs at each flush with the number of lines written so far and the
// length of the last one.
type streamTestWriter struct {
	header  http.Header
	mu      sync.Mutex
	code    int
	partial []byte
	written int
	last    int
	lines   chan string
	onFlush func(lines, lastLen int)
}

func (w *streamTestWriter) Header() http.Header { return w.header }

func (w *streamTestWriter) WriteHeader(code int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.code == 0 {
		w.code = code
	}
}

func (w *streamTestWriter) Write(p []byte) (int, error) {
	w.WriteHeader(http.StatusOK)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.partial = append(w.partial, p...)
	for {
		line, rest, found := strings.Cut(string(w.partial), "\n")
		if !found {
			break
		}
		w.partial = []byte(rest)
		w.written++
		w.last = len(line)
		w.lines <- line
	}
	return len(p), nil
}

func (w *streamTestWriter) Flush() {
	w.mu.Lock()
	n, last := w.written, w.last
	hook := w.onFlush
	w.mu.Unlock()
	if hook != nil {
		hook(n, last)
	}
}

// streamTestRun is one open stream.
type streamTestRun struct {
	w      *streamTestWriter
	cancel context.CancelFunc
	done   chan struct{}
	v      *compat.Validator
}

// streamTestEnv is a handler with its store, hub and clock.
type streamTestEnv struct {
	store *streamTestStore
	hub   *streamTestHub
	clock *streamTestClock
	h     *api.EventStreamHandler
	mux   *http.ServeMux
	v     *compat.Validator
}

func newStreamTestEnv(t *testing.T, mutate func(*api.EventStreamOptions)) *streamTestEnv {
	t.Helper()
	env := &streamTestEnv{
		store: newStreamTestStore(), hub: &streamTestHub{},
		clock: &streamTestClock{now: time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)},
		v:     compat.Load(t),
	}
	o := api.EventStreamOptions{Store: env.store, Hub: env.hub, Clock: env.clock}
	if mutate != nil {
		mutate(&o)
	}
	h, err := api.NewEventStreamHandler(o)
	if err != nil {
		t.Fatal(err)
	}
	env.h = h
	env.mux = http.NewServeMux()
	api.RegisterEventStream(env.mux, h)
	return env
}

func streamTestTarget(sandboxID, query string) string {
	return "/api/v1/sandboxes/" + sandboxID + "/events/stream" + query
}

// open starts a stream of owner; it runs until the handler returns or the
// test ends.
func (env *streamTestEnv) open(t *testing.T, owner, sandboxID, query string, onFlush func(lines, lastLen int)) *streamTestRun {
	t.Helper()
	request := coreCompatRequest(http.MethodGet, streamTestTarget(sandboxID, query), "", owner)
	ctx, cancel := context.WithCancel(request.Context())
	request = request.WithContext(ctx)
	run := &streamTestRun{
		w:      &streamTestWriter{header: http.Header{}, lines: make(chan string, 4096), onFlush: onFlush},
		cancel: cancel, done: make(chan struct{}), v: env.v,
	}
	go func() {
		defer close(run.done)
		env.mux.ServeHTTP(run.w, request)
	}()
	t.Cleanup(func() {
		cancel()
		<-run.done
	})
	return run
}

// next reads one frame, checks it against the schema and decodes it.
func (r *streamTestRun) next(t *testing.T) api.EventStreamFrame {
	t.Helper()
	select {
	case line := <-r.lines():
		return r.decode(t, line)
	case <-time.After(10 * time.Second):
		t.Fatal("no frame came")
	}
	return api.EventStreamFrame{}
}

// decode checks one frame against the schema and decodes it.
func (r *streamTestRun) decode(t *testing.T, line string) api.EventStreamFrame {
	t.Helper()
	header := http.Header{"Content-Type": {"application/x-ndjson"}}
	if err := r.v.NDJSON("eventsStream", http.StatusOK, header, []byte(line+"\n")); err != nil {
		t.Fatalf("frame %.200s does not validate: %v", line, err)
	}
	var f api.EventStreamFrame
	if err := json.Unmarshal([]byte(line), &f); err != nil {
		t.Fatalf("frame %.200s: %v", line, err)
	}
	return f
}

func (r *streamTestRun) lines() <-chan string { return r.w.lines }

// rest reads the frames that come until none comes for a moment.
func (r *streamTestRun) rest(t *testing.T) []api.EventStreamFrame {
	t.Helper()
	var out []api.EventStreamFrame
	for {
		select {
		case line := <-r.lines():
			out = append(out, r.decode(t, line))
		case <-time.After(100 * time.Millisecond):
			return out
		}
	}
}

// quiet checks that no frame comes for a moment.
func (r *streamTestRun) quiet(t *testing.T) {
	t.Helper()
	select {
	case line := <-r.lines():
		t.Fatalf("unexpected frame %s", line)
	case <-time.After(50 * time.Millisecond):
	}
}

// ended waits for the handler to return.
func (r *streamTestRun) ended(t *testing.T) {
	t.Helper()
	select {
	case <-r.done:
	case <-time.After(10 * time.Second):
		t.Fatal("the stream did not end")
	}
}

func streamTestSteer(id string) agentwire.SandboxEvent {
	return agentwire.SandboxEvent{ID: id, Type: agentwire.EventSteer, ConversationID: streamTestConv, Data: []byte(`{"message":"skip the slow tests"}`)}
}

func streamTestResponse(t *testing.T, id, task string, streaming bool, content string) agentwire.SandboxEvent {
	t.Helper()
	data, err := json.Marshal(map[string]any{"content": content, "is_streaming": streaming}, json.Deterministic(true))
	if err != nil {
		t.Fatal(err)
	}
	return agentwire.SandboxEvent{ID: id, Type: agentwire.EventResponse, TaskID: task, ConversationID: streamTestConv, Data: data}
}

func streamTestPrompt(t *testing.T, id string, status agentwire.PromptStatus) agentwire.SandboxEvent {
	t.Helper()
	data, err := json.Marshal(map[string]any{"prompt": "run the tests", "status": string(status)}, json.Deterministic(true))
	if err != nil {
		t.Fatal(err)
	}
	return agentwire.SandboxEvent{ID: id, Type: agentwire.EventPrompt, TaskID: id, ConversationID: streamTestConv, Data: data}
}

// cursorOf is the cursor of a stored event.
func (env *streamTestEnv) cursorOf(id string) string {
	env.store.mu.Lock()
	defer env.store.mu.Unlock()
	e := env.store.events[id]
	return api.EncodeEventCursor(e.ev.Timestamp, e.ev.ID)
}

func streamTestExpectEvent(t *testing.T, f api.EventStreamFrame, id, cursor string) {
	t.Helper()
	if f.Type != api.EventFrameEvent || f.Event == nil || f.Event.ID != id {
		t.Fatalf("frame = %+v, want the event %s", f, id)
	}
	if cursor != "" && (f.Cursor == nil || *f.Cursor != cursor) {
		t.Fatalf("event %s cursor = %v, want %s", id, f.Cursor, cursor)
	}
}

func TestEventStreamDefaults(t *testing.T) {
	if api.DefaultEventStreamHeartbeat != 15*time.Second || api.DefaultEventStreamReconnect != 10*time.Minute ||
		api.DefaultEventStreamsPerAccount != 16 || api.DefaultEventStreamsPerInstance != 1000 {
		t.Fatal("the stream's defaults moved")
	}
	rule, ok := api.AuthzRoutes()["GET "+api.PathSandboxEventsStream]
	if !ok || rule.Action != authz.SandboxRead || rule.Level != authz.SandboxView {
		t.Fatalf("authz rule = %+v, %v", rule, ok)
	}
}

// TestEventStreamStarts: from now (no history), from a cursor (every later
// event in cursor order, then live), and a prompt from its start to done.
func TestEventStreamStarts(t *testing.T) {
	t.Run("from now", func(t *testing.T) {
		env := newStreamTestEnv(t, nil)
		env.store.put(streamTestSteer("old"))
		s := env.open(t, coreCompatOwner, streamTestSandbox, "", nil)
		env.clock.awaitWaits(t, 1)
		s.quiet(t)
		if got := s.w.header.Get("Content-Type"); got != "application/x-ndjson" {
			t.Errorf("Content-Type = %q", got)
		}
		env.store.put(streamTestSteer("new"))
		env.hub.notify()
		streamTestExpectEvent(t, s.next(t), "new", env.cursorOf("new"))
		s.quiet(t)
	})
	t.Run("from a cursor", func(t *testing.T) {
		env := newStreamTestEnv(t, nil)
		for _, id := range []string{"e1", "e2", "e3"} {
			env.store.put(streamTestSteer(id))
		}
		s := env.open(t, coreCompatOwner, streamTestSandbox, "?cursor="+env.cursorOf("e1"), nil)
		streamTestExpectEvent(t, s.next(t), "e2", env.cursorOf("e2"))
		streamTestExpectEvent(t, s.next(t), "e3", env.cursorOf("e3"))
		env.clock.awaitWaits(t, 1)
		s.quiet(t)
		env.store.put(streamTestSteer("e4"))
		env.hub.notify()
		streamTestExpectEvent(t, s.next(t), "e4", env.cursorOf("e4"))
	})
	t.Run("a prompt to done", func(t *testing.T) {
		env := newStreamTestEnv(t, nil)
		env.store.setRun(db.AgentPromptRun{ID: "p1", SandboxID: streamTestSandbox, ConversationID: streamTestConv, Status: agentwire.PromptRunning})
		env.store.put(streamTestPrompt(t, "p1", agentwire.PromptRunning))
		env.store.put(streamTestPrompt(t, "p2", agentwire.PromptRunning))
		env.store.put(streamTestResponse(t, "r1", "p1", false, "first reply"))
		s := env.open(t, coreCompatOwner, streamTestSandbox, "?promptId=p1", nil)
		streamTestExpectEvent(t, s.next(t), "p1", env.cursorOf("p1"))
		streamTestExpectEvent(t, s.next(t), "r1", env.cursorOf("r1"))
		env.clock.awaitWaits(t, 1)
		s.quiet(t)
		// The run ends with its final prompt event in the same change.
		env.store.put(streamTestPrompt(t, "p1", agentwire.PromptFinished))
		env.store.setRun(db.AgentPromptRun{ID: "p1", SandboxID: streamTestSandbox, ConversationID: streamTestConv, Status: agentwire.PromptFinished})
		env.hub.notify()
		streamTestExpectEvent(t, s.next(t), "p1", env.cursorOf("r1"))
		done := s.next(t)
		if done.Type != api.EventFrameDone || done.PromptRun == nil || done.PromptRun.Status != "finished" || !done.PromptRun.Done {
			t.Fatalf("last frame = %+v, want done", done)
		}
		s.ended(t)
	})
}

// streamTestAssembly is what a client makes of the text frames.
type streamTestAssembly struct {
	text map[string]string
}

// apply applies a text_delta: its offset must be the UTF-16 length of what
// the client has, or the stream lost or doubled text.
func (a *streamTestAssembly) apply(t *testing.T, f api.EventStreamFrame) {
	t.Helper()
	if a.text == nil {
		a.text = map[string]string{}
	}
	have := a.text[f.MessageID]
	if f.Offset == nil || f.Text == nil || *f.Offset != int64(len(utf16.Encode([]rune(have)))) {
		t.Fatalf("delta %+v does not start where the text %q ends", f, have)
	}
	a.text[f.MessageID] = have + *f.Text
}

// TestEventStreamMidMessageJoin: a stream that opens while a message is
// written gets the text so far at offset 0, then deltas from there; the final
// event names the message in streamedMessageIds, after any text it holds
// beyond what was sent. The reassembled text equals the final content, with
// nothing lost or doubled. A message never streamed has no streamedMessageIds.
func TestEventStreamMidMessageJoin(t *testing.T) {
	cases := []struct {
		name string
		// before is the text stored before the stream opens; live are the
		// appends the stream reads, each after its own wake; unsent is
		// appended just before the final event, in the same change, so the
		// stream never reads it as an open text; final is the final content.
		before string
		live   []string
		unsent string
		final  string
	}{
		{name: "every delta sent before the final event", before: "Hello, ", live: []string{"world"}, final: "Hello, world"},
		{name: "text not yet sent when the final event comes", before: "Hello, ", unsent: "wor", final: "Hello, world!"},
		{name: "characters outside the BMP", before: "a😀", live: []string{"b", "😀"}, unsent: "c", final: "a😀b😀c"},
		{name: "joined with everything already written", before: "all of it", final: "all of it"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newStreamTestEnv(t, nil)
			env.store.put(streamTestResponse(t, "r1", "p1", true, ""))
			env.store.appendText("r1", "r1", tc.before)
			s := env.open(t, coreCompatOwner, streamTestSandbox, "", nil)
			var a streamTestAssembly
			first := s.next(t)
			if first.Type != api.EventFrameTextDelta || *first.Offset != 0 || *first.Text != tc.before {
				t.Fatalf("first frame = %+v, want the text so far at offset 0", first)
			}
			a.apply(t, first)
			for _, part := range tc.live {
				env.store.appendText("r1", "r1", part)
				env.hub.notify()
				f := s.next(t)
				if f.Type != api.EventFrameTextDelta || *f.Text != part {
					t.Fatalf("frame = %+v, want the delta %q", f, part)
				}
				a.apply(t, f)
			}
			env.store.appendText("r1", "r1", tc.unsent)
			env.store.put(streamTestResponse(t, "r1", "p1", false, tc.final))
			env.hub.notify()
			for {
				f := s.next(t)
				if f.Type == api.EventFrameTextDelta {
					a.apply(t, f)
					continue
				}
				streamTestExpectEvent(t, f, "r1", "")
				if !slices.Equal(f.StreamedMessageIDs, []string{"r1"}) {
					t.Fatalf("streamedMessageIds = %v, want [r1]", f.StreamedMessageIDs)
				}
				break
			}
			if a.text["r1"] != tc.final {
				t.Fatalf("reassembled %q, want %q", a.text["r1"], tc.final)
			}
			s.quiet(t)
		})
	}
	t.Run("final content that differs from what was streamed", func(t *testing.T) {
		env := newStreamTestEnv(t, nil)
		env.store.put(streamTestResponse(t, "r1", "p1", true, ""))
		env.store.appendText("r1", "r1", "Hello, ")
		s := env.open(t, coreCompatOwner, streamTestSandbox, "", nil)
		if f := s.next(t); f.Type != api.EventFrameTextDelta {
			t.Fatalf("frame = %+v, want text", f)
		}
		env.store.put(streamTestResponse(t, "r1", "p1", false, "Goodbye, world"))
		env.hub.notify()
		f := s.next(t)
		streamTestExpectEvent(t, f, "r1", "")
		if f.StreamedMessageIDs != nil {
			t.Fatalf("streamedMessageIds = %v for a content that does not start with the streamed text", f.StreamedMessageIDs)
		}
		s.quiet(t)
	})
	t.Run("a message never streamed", func(t *testing.T) {
		env := newStreamTestEnv(t, nil)
		s := env.open(t, coreCompatOwner, streamTestSandbox, "", nil)
		env.clock.awaitWaits(t, 1)
		env.store.put(streamTestResponse(t, "r2", "p1", true, ""))
		env.store.appendText("r2", "r2", "quick")
		env.store.put(streamTestResponse(t, "r2", "p1", false, "quick"))
		env.hub.notify()
		f := s.next(t)
		streamTestExpectEvent(t, f, "r2", "")
		if f.StreamedMessageIDs != nil {
			t.Fatalf("streamedMessageIds = %v, want none", f.StreamedMessageIDs)
		}
	})
	t.Run("a type filter without response sends no text", func(t *testing.T) {
		env := newStreamTestEnv(t, nil)
		env.store.put(streamTestResponse(t, "r1", "p1", true, ""))
		env.store.appendText("r1", "r1", "hidden")
		s := env.open(t, coreCompatOwner, streamTestSandbox, "?type=steer", nil)
		env.clock.awaitWaits(t, 1)
		s.quiet(t)
	})
}

// TestEventStreamReplacedEvent: an event replaced with the same id is sent
// again; the frame's cursor never moves back.
func TestEventStreamReplacedEvent(t *testing.T) {
	env := newStreamTestEnv(t, nil)
	s := env.open(t, coreCompatOwner, streamTestSandbox, "", nil)
	env.clock.awaitWaits(t, 1)
	env.store.put(streamTestPrompt(t, "p1", agentwire.PromptQueued))
	env.hub.notify()
	streamTestExpectEvent(t, s.next(t), "p1", env.cursorOf("p1"))
	env.store.put(streamTestSteer("e2"))
	env.hub.notify()
	streamTestExpectEvent(t, s.next(t), "e2", env.cursorOf("e2"))
	env.store.put(streamTestPrompt(t, "p1", agentwire.PromptRunning))
	env.hub.notify()
	f := s.next(t)
	streamTestExpectEvent(t, f, "p1", env.cursorOf("e2"))
	if !strings.Contains(string(f.Event.Data), `"running"`) {
		t.Fatalf("replaced event data = %s", f.Event.Data)
	}
	s.quiet(t)
}

// TestEventStreamHeartbeatAndReconnect: a heartbeat after 15 s without a
// frame (not before), and reconnect with the cursor after 10 minutes.
func TestEventStreamHeartbeatAndReconnect(t *testing.T) {
	t.Run("heartbeat", func(t *testing.T) {
		env := newStreamTestEnv(t, nil)
		s := env.open(t, coreCompatOwner, streamTestSandbox, "", nil)
		env.clock.awaitWaits(t, 1)
		env.clock.Advance(15*time.Second - time.Millisecond)
		s.quiet(t)
		env.clock.Advance(time.Millisecond)
		if f := s.next(t); f.Type != api.EventFrameHeartbeat {
			t.Fatalf("frame = %+v, want heartbeat", f)
		}
		env.clock.awaitWaits(t, 2) // the wait after the heartbeat
		env.clock.Advance(15 * time.Second)
		if f := s.next(t); f.Type != api.EventFrameHeartbeat {
			t.Fatalf("frame = %+v, want a second heartbeat", f)
		}
	})
	t.Run("reconnect", func(t *testing.T) {
		env := newStreamTestEnv(t, func(o *api.EventStreamOptions) { o.Heartbeat = time.Hour })
		env.store.put(streamTestSteer("e1"))
		s := env.open(t, coreCompatOwner, streamTestSandbox, "", nil)
		env.clock.awaitWaits(t, 1)
		env.clock.Advance(10*time.Minute - time.Second)
		s.quiet(t)
		env.clock.Advance(time.Second)
		f := s.next(t)
		if f.Type != api.EventFrameReconnect || f.Cursor == nil || *f.Cursor != env.cursorOf("e1") {
			t.Fatalf("frame = %+v, want reconnect at e1", f)
		}
		s.ended(t)
		if env.hub.open() != 0 {
			t.Error("the subscription outlived the stream")
		}
	})
}

// TestEventStreamSlowAndBehind: a client that took too long to accept a frame
// is cut with reconnect; a stream with more changes waiting than it reads at
// once ends with reconnect at its cursor, and a new stream from that cursor
// gets every event in order.
func TestEventStreamSlowAndBehind(t *testing.T) {
	t.Run("slow client", func(t *testing.T) {
		env := newStreamTestEnv(t, nil)
		s := env.open(t, coreCompatOwner, streamTestSandbox, "", func(lines, _ int) {
			if lines == 1 {
				env.clock.Advance(api.DefaultEventStreamSlowWrite + time.Second)
			}
		})
		env.clock.awaitWaits(t, 1)
		env.store.put(streamTestSteer("e1"))
		env.store.put(streamTestSteer("e2"))
		env.hub.notify()
		streamTestExpectEvent(t, s.next(t), "e1", env.cursorOf("e1"))
		f := s.next(t)
		if f.Type != api.EventFrameReconnect || *f.Cursor != env.cursorOf("e1") {
			t.Fatalf("frame = %+v, want reconnect at e1", f)
		}
		s.ended(t)
	})
	t.Run("too far behind", func(t *testing.T) {
		env := newStreamTestEnv(t, func(o *api.EventStreamOptions) { o.MaxBehind = 3 })
		env.store.put(streamTestSteer("e0"))
		s := env.open(t, coreCompatOwner, streamTestSandbox, "", nil)
		env.clock.awaitWaits(t, 1)
		ids := []string{"e1", "e2", "e3", "e4", "e5"}
		for _, id := range ids {
			env.store.put(streamTestSteer(id))
		}
		env.hub.notify()
		f := s.next(t)
		if f.Type != api.EventFrameReconnect || *f.Cursor != env.cursorOf("e0") {
			t.Fatalf("frame = %+v, want reconnect at e0", f)
		}
		s.ended(t)
		again := env.open(t, coreCompatOwner, streamTestSandbox, "?cursor="+*f.Cursor, nil)
		for _, id := range ids {
			streamTestExpectEvent(t, again.next(t), id, env.cursorOf(id))
		}
		env.clock.awaitWaits(t, 2)
		again.quiet(t)
	})
}

// TestEventStreamFloodCoalesced: a thousand wakes while the stream writes are
// one more read, and every event still arrives once, in order.
func TestEventStreamFloodCoalesced(t *testing.T) {
	env := newStreamTestEnv(t, nil)
	entered := make(chan struct{})
	gate := make(chan struct{})
	var once sync.Once
	s := env.open(t, coreCompatOwner, streamTestSandbox, "", func(lines, _ int) {
		if lines == 1 {
			once.Do(func() { close(entered) })
			<-gate
		}
	})
	env.clock.awaitWaits(t, 1)
	env.store.put(streamTestSteer("e0"))
	env.hub.notify()
	<-entered
	reads := env.store.changeReads()
	ids := make([]string, 0, 100)
	for i := range 100 {
		id := "f" + string(rune('a'+i/26)) + string(rune('a'+i%26))
		ids = append(ids, id)
		env.store.put(streamTestSteer(id))
		for range 10 {
			env.hub.notify()
		}
	}
	close(gate)
	streamTestExpectEvent(t, s.next(t), "e0", "")
	for _, id := range ids {
		streamTestExpectEvent(t, s.next(t), id, env.cursorOf(id))
	}
	env.clock.awaitWaits(t, 2)
	s.quiet(t)
	if got := env.store.changeReads(); got != reads+1 {
		t.Fatalf("1000 wakes made %d reads, want 1", got-reads)
	}
}

// TestEventStreamErrorFrame: a store failure after the stream started is one
// error frame, and the stream ends.
func TestEventStreamErrorFrame(t *testing.T) {
	env := newStreamTestEnv(t, nil)
	s := env.open(t, coreCompatOwner, streamTestSandbox, "", nil)
	env.clock.awaitWaits(t, 1)
	env.store.mu.Lock()
	env.store.failChanges = true
	env.store.mu.Unlock()
	env.hub.notify()
	f := s.next(t)
	if f.Type != api.EventFrameError || f.Error != "http_500" {
		t.Fatalf("frame = %+v, want an http_500 error", f)
	}
	s.ended(t)
}

// TestEventStreamAnswersBeforeStart: the answers before the stream starts are
// those of GET /events, and the limits answer 429 rate_limited with
// Retry-After.
func TestEventStreamAnswersBeforeStart(t *testing.T) {
	env := newStreamTestEnv(t, func(o *api.EventStreamOptions) { o.PerAccount, o.PerInstance = 2, 3 })
	env.store.setRun(db.AgentPromptRun{ID: "p1", SandboxID: streamTestSandbox, Status: agentwire.PromptRunning})
	get := func(owner, sandboxID, query string) *streamTestRecorder {
		rec := newStreamTestRecorder()
		env.mux.ServeHTTP(rec, coreCompatRequest(http.MethodGet, streamTestTarget(sandboxID, query), "", owner))
		return rec
	}
	for _, tc := range []struct {
		name, owner, sandbox, query string
		status                      int
		code                        string
	}{
		{"another account's sandbox", streamTestOtherOwner, streamTestSandbox, "", 404, "not_found"},
		{"unknown sandbox", coreCompatOwner, "bx_unknown1", "", 404, "not_found"},
		{"unknown prompt", coreCompatOwner, streamTestSandbox, "?promptId=p9", 404, "not_found"},
		{"invalid prompt id", coreCompatOwner, streamTestSandbox, "?promptId=a%2Fb", 404, "not_found"},
		{"bad cursor", coreCompatOwner, streamTestSandbox, "?cursor=%25%25", 400, "invalid_query"},
		{"tools", coreCompatOwner, streamTestSandbox, "?tools=names", 400, "invalid_query"},
		{"limit", coreCompatOwner, streamTestSandbox, "?limit=5", 400, "invalid_query"},
		{"two prompt ids", coreCompatOwner, streamTestSandbox, "?promptId=p1&promptId=p1", 400, "invalid_query"},
		{"bad conversation", coreCompatOwner, streamTestSandbox, "?conversation=nope", 400, "invalid_query"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := get(tc.owner, tc.sandbox, tc.query)
			rec.assertError(t, env.v, tc.status, tc.code)
		})
	}

	t.Run("limits", func(t *testing.T) {
		a1 := env.open(t, coreCompatOwner, streamTestSandbox, "", nil)
		env.open(t, coreCompatOwner, streamTestSandbox, "", nil)
		env.clock.awaitWaits(t, 2)
		rec := get(coreCompatOwner, streamTestSandbox, "")
		rec.assertError(t, env.v, http.StatusTooManyRequests, "rate_limited")
		if rec.header.Get("Retry-After") != "5" {
			t.Errorf("Retry-After = %q", rec.header.Get("Retry-After"))
		}
		// The other account has room of its own, until the instance is full.
		env.open(t, streamTestOtherOwner, streamTestOtherSandbox, "", nil)
		env.clock.awaitWaits(t, 3)
		get(streamTestOtherOwner, streamTestOtherSandbox, "").assertError(t, env.v, http.StatusTooManyRequests, "rate_limited")
		// A closed stream gives its place back.
		a1.cancel()
		a1.ended(t)
		env.open(t, streamTestOtherOwner, streamTestOtherSandbox, "", nil)
		env.clock.awaitWaits(t, 4)
	})
}

// streamTestRecorder records a synchronous answer.
type streamTestRecorder struct {
	header http.Header
	code   int
	body   strings.Builder
}

func newStreamTestRecorder() *streamTestRecorder { return &streamTestRecorder{header: http.Header{}} }

func (r *streamTestRecorder) Header() http.Header { return r.header }
func (r *streamTestRecorder) WriteHeader(code int) {
	if r.code == 0 {
		r.code = code
	}
}
func (r *streamTestRecorder) Write(p []byte) (int, error) {
	r.WriteHeader(http.StatusOK)
	return r.body.Write(p)
}

func (r *streamTestRecorder) assertError(t *testing.T, v *compat.Validator, status int, code string) {
	t.Helper()
	if r.code != status {
		t.Fatalf("status = %d, want %d: %s", r.code, status, r.body.String())
	}
	if err := v.Response("eventsStream", status, r.header, []byte(r.body.String())); err != nil {
		t.Errorf("answer does not validate: %v", err)
	}
	var env struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal([]byte(r.body.String()), &env); err != nil || env.Code != code {
		t.Errorf("code = %q, %v; want %s", env.Code, err, code)
	}
}

// streamTestBefore reports whether cursor comes before the position of the
// stored event id.
func (env *streamTestEnv) streamTestBefore(t *testing.T, cursor *string, id string) bool {
	t.Helper()
	if cursor == nil {
		t.Fatal("frame without a cursor")
	}
	ts, cid, ok := api.DecodeEventCursor(*cursor)
	if !ok {
		t.Fatalf("cursor %q does not decode", *cursor)
	}
	env.store.mu.Lock()
	defer env.store.mu.Unlock()
	e := env.store.events[id].ev
	return ts < e.Timestamp || ts == e.Timestamp && cid < e.ID
}

// streamTestFind returns the event frame of id among frames.
func streamTestFind(frames []api.EventStreamFrame, id string) (api.EventStreamFrame, bool) {
	for _, f := range frames {
		if f.Type == api.EventFrameEvent && f.Event != nil && f.Event.ID == id {
			return f, true
		}
	}
	return api.EventStreamFrame{}, false
}

// TestEventStreamLosslessResume: a reply R is being written while a later
// event S is sent. The cursor of S's frame, and of the reconnect that ends the
// stream, stays before R; R ends before a new stream from that cursor reads
// its start, and the new stream sends R's final event. R is being written when
// the stream starts, or starts after it.
func TestEventStreamLosslessResume(t *testing.T) {
	for _, atStart := range []bool{true, false} {
		t.Run(map[bool]string{true: "streaming at the start", false: "streaming after the start"}[atStart], func(t *testing.T) {
			env := newStreamTestEnv(t, func(o *api.EventStreamOptions) { o.Heartbeat = time.Hour })
			env.store.put(streamTestSteer("e0"))
			if atStart {
				env.store.put(streamTestResponse(t, "r1", "p1", true, ""))
				env.store.appendText("r1", "r1", "Hel")
			}
			s := env.open(t, coreCompatOwner, streamTestSandbox, "", nil)
			if !atStart {
				env.clock.awaitWaits(t, 1)
				env.store.put(streamTestResponse(t, "r1", "p1", true, ""))
				env.store.appendText("r1", "r1", "Hel")
				env.hub.notify()
			}
			if f := s.next(t); f.Type != api.EventFrameTextDelta || *f.Text != "Hel" {
				t.Fatalf("frame = %+v, want the text so far", f)
			}
			env.store.put(streamTestSteer("s1"))
			env.hub.notify()
			f := s.next(t)
			streamTestExpectEvent(t, f, "s1", "")
			if !env.streamTestBefore(t, f.Cursor, "r1") {
				t.Fatalf("the cursor of s1's frame passed r1, still being written")
			}
			env.clock.awaitWaits(t, 2)
			env.clock.Advance(api.DefaultEventStreamReconnect)
			last := s.next(t)
			if last.Type != api.EventFrameReconnect || !env.streamTestBefore(t, last.Cursor, "r1") {
				t.Fatalf("last frame = %+v, want reconnect before r1", last)
			}
			s.ended(t)

			// R ends between the two streams.
			env.store.put(streamTestResponse(t, "r1", "p1", false, "Hello"))
			again := env.open(t, coreCompatOwner, streamTestSandbox, "?cursor="+*last.Cursor, nil)
			frames := again.rest(t)
			got, ok := streamTestFind(frames, "r1")
			if !ok {
				t.Fatalf("the new stream never sent r1's final event: %+v", frames)
			}
			if content, _ := streamTestContent(got); content != "Hello" {
				t.Fatalf("r1 = %s", got.Event.Data)
			}
		})
	}
}

// TestEventStreamBehindKeepsReplacements: a stream too far behind ends with
// a cursor before the first event that changed, a replacement of an event
// before its cursor included, and the new stream sends that replacement.
func TestEventStreamBehindKeepsReplacements(t *testing.T) {
	env := newStreamTestEnv(t, func(o *api.EventStreamOptions) { o.MaxBehind = 3; o.Heartbeat = time.Hour })
	env.store.put(streamTestPrompt(t, "p1", agentwire.PromptRunning))
	env.store.put(streamTestSteer("e0"))
	s := env.open(t, coreCompatOwner, streamTestSandbox, "", nil)
	env.clock.awaitWaits(t, 1)
	env.store.put(streamTestPrompt(t, "p1", agentwire.PromptFinished))
	for _, id := range []string{"e1", "e2", "e3", "e4"} {
		env.store.put(streamTestSteer(id))
	}
	env.hub.notify()
	f := s.next(t)
	if f.Type != api.EventFrameReconnect || !env.streamTestBefore(t, f.Cursor, "p1") {
		t.Fatalf("frame = %+v, want reconnect before p1", f)
	}
	s.ended(t)
	again := env.open(t, coreCompatOwner, streamTestSandbox, "?cursor="+*f.Cursor, nil)
	frames := again.rest(t)
	p1, ok := streamTestFind(frames, "p1")
	if !ok || !strings.Contains(string(p1.Event.Data), `"finished"`) {
		t.Fatalf("the replacement of p1 was lost: %+v", frames)
	}
	for _, id := range []string{"e1", "e2", "e3", "e4"} {
		if _, ok := streamTestFind(frames, id); !ok {
			t.Errorf("%s missing", id)
		}
	}
}

// TestEventStreamLongTextChunked: a stream that joins a 300 KB reply gets it
// in frames small enough for a client reading 50 KB/s to keep up (each well
// under the slow-frame bound), never a reconnect.
func TestEventStreamLongTextChunked(t *testing.T) {
	env := newStreamTestEnv(t, nil)
	text := strings.Repeat("ab😀", 50_000) // 300 000 bytes
	env.store.put(streamTestResponse(t, "r1", "p1", true, ""))
	env.store.appendText("r1", "r1", text)
	s := env.open(t, coreCompatOwner, streamTestSandbox, "", func(_, lastLen int) {
		env.clock.Advance(time.Duration(lastLen) * 20 * time.Microsecond)
	})
	var a streamTestAssembly
	for a.text["r1"] != text {
		f := s.next(t)
		if f.Type != api.EventFrameTextDelta {
			t.Fatalf("frame %s after %d bytes, want text", f.Type, len(a.text["r1"]))
		}
		a.apply(t, f)
	}
	s.quiet(t)
}

// streamTestContent reads data.content of an event frame.
func streamTestContent(f api.EventStreamFrame) (string, bool) {
	var v struct {
		Content *string `json:"content"`
	}
	if f.Event == nil || json.Unmarshal(f.Event.Data, &v) != nil || v.Content == nil {
		return "", false
	}
	return *v.Content, true
}

// TestEventStreamReadsAtHeartbeat: a change whose wake was lost is sent at
// the next heartbeat, not later.
func TestEventStreamReadsAtHeartbeat(t *testing.T) {
	env := newStreamTestEnv(t, nil)
	s := env.open(t, coreCompatOwner, streamTestSandbox, "", nil)
	env.clock.awaitWaits(t, 1)
	env.store.put(streamTestSteer("e1")) // no wake
	s.quiet(t)
	env.clock.Advance(api.DefaultEventStreamHeartbeat)
	streamTestExpectEvent(t, s.next(t), "e1", env.cursorOf("e1"))
}

// TestEventStreamReconnectBeforeUnread: an event the stream sent is replaced,
// and the stream ends with reconnect before it read the replacement: at the
// end of its lifetime, or cut as a slow client in the middle of other
// changes. The reconnect cursor stays before the event, and a new stream from
// it sends the replacement.
func TestEventStreamReconnectBeforeUnread(t *testing.T) {
	for _, slow := range []bool{false, true} {
		t.Run(map[bool]string{false: "lifetime", true: "slow client"}[slow], func(t *testing.T) {
			env := newStreamTestEnv(t, func(o *api.EventStreamOptions) { o.Heartbeat = time.Hour })
			var once sync.Once
			s := env.open(t, coreCompatOwner, streamTestSandbox, "", func(lines, _ int) {
				if slow && lines == 2 {
					once.Do(func() {
						env.store.put(streamTestPrompt(t, "p1", agentwire.PromptRunning))
						env.clock.Advance(api.DefaultEventStreamSlowWrite + time.Second)
					})
				}
			})
			env.clock.awaitWaits(t, 1)
			env.store.put(streamTestPrompt(t, "p1", agentwire.PromptQueued))
			env.hub.notify()
			streamTestExpectEvent(t, s.next(t), "p1", env.cursorOf("p1"))
			env.clock.awaitWaits(t, 2)
			if slow {
				env.store.put(streamTestSteer("e1"))
				env.store.put(streamTestSteer("e2"))
				env.hub.notify()
				streamTestExpectEvent(t, s.next(t), "e1", "")
			} else {
				// Replaced without a wake: the stream reads it only when its
				// lifetime is over.
				env.store.put(streamTestPrompt(t, "p1", agentwire.PromptRunning))
				env.clock.Advance(api.DefaultEventStreamReconnect)
			}
			last := s.next(t)
			if last.Type != api.EventFrameReconnect || !env.streamTestBefore(t, last.Cursor, "p1") {
				t.Fatalf("last frame = %+v, want reconnect before p1", last)
			}
			s.ended(t)
			again := env.open(t, coreCompatOwner, streamTestSandbox, "?cursor="+*last.Cursor, nil)
			frames := again.rest(t)
			p1, ok := streamTestFind(frames, "p1")
			if !ok || !strings.Contains(string(p1.Event.Data), `"running"`) {
				t.Fatalf("the replacement of p1 was lost: %+v", frames)
			}
		})
	}
}

// TestEventStreamHeldLeavesScope: a reply the stream holds is replaced into
// another conversation, out of the stream's scope: it is not sent, and the
// cursor no longer waits for it.
func TestEventStreamHeldLeavesScope(t *testing.T) {
	env := newStreamTestEnv(t, func(o *api.EventStreamOptions) { o.Heartbeat = time.Hour })
	env.store.put(streamTestResponse(t, "r1", "p1", true, ""))
	env.store.appendText("r1", "r1", "Hel")
	s := env.open(t, coreCompatOwner, streamTestSandbox, "?conversation="+streamTestConv, nil)
	if f := s.next(t); f.Type != api.EventFrameTextDelta || *f.Text != "Hel" {
		t.Fatalf("frame = %+v, want the text so far", f)
	}
	moved := streamTestResponse(t, "r1", "p1", false, "Hello")
	moved.ConversationID = "0190c3a4-1b2c-7d3e-8f40-000000000002"
	env.store.put(moved)
	env.store.put(streamTestSteer("s1"))
	env.hub.notify()
	streamTestExpectEvent(t, s.next(t), "s1", env.cursorOf("s1"))
	s.quiet(t)
}
