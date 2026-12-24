package server

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog/collector"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/logsink"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

// sinkStart runs a real logsink.Sink against url until the test ends.
func sinkStart(t *testing.T, url string) *logsink.Sink {
	t.Helper()
	s, err := logsink.New(logsink.Config{URL: url, Timeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = s.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	return s
}

// sinkFlush waits for everything pushed so far to be sent.
func sinkFlush(t *testing.T, s *logsink.Sink) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := s.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
}

// TestNewLogSinkOff: without a URL there is no sink, and the store opener is
// left alone without a retention.
func TestNewLogSinkOff(t *testing.T) {
	s, err := newLogSink(config.LogSink{Retention: time.Hour}, slog.New(slog.DiscardHandler))
	if err != nil || s != nil {
		t.Fatalf("newLogSink without a URL = %v, %v; want nil, nil", s, err)
	}
	calls := 0
	open := StoreOpener(func(context.Context, config.Role) (*db.Store, error) { calls++; return nil, nil })
	if _, err := withSinkRetention(open, 0)(t.Context(), config.RoleAPI); err != nil || calls != 1 {
		t.Fatalf("opener without retention: %v, %d calls", err, calls)
	}
	s, err = newLogSink(config.LogSink{URL: "http://logs.example.test:3100", Tenant: "t"}, slog.New(slog.DiscardHandler))
	if err != nil || s == nil || s.sink == nil {
		t.Fatalf("newLogSink with a URL = %v, %v", s, err)
	}
}

// sinkJSONLines is a JSON handler without times, so two loggers' output can be
// compared.
func sinkJSONLines(buf *bytes.Buffer) slog.Handler {
	return slog.NewJSONHandler(buf, &slog.HandlerOptions{ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
		if len(groups) == 0 && a.Key == slog.TimeKey {
			return slog.Attr{}
		}
		return a
	}})
}

// TestAuditSinkHandler: audit records reach the store with labels and ids in
// metadata; other records do not; the normal log output is unchanged.
func TestAuditSinkHandler(t *testing.T) {
	recv := newSinkReceiver(t)
	sink := sinkStart(t, recv.url())
	var wrapped, plain bytes.Buffer
	logs := []*slog.Logger{
		slog.New(newAuditSinkHandler(sinkJSONLines(&wrapped), sink, "api,logs")),
		slog.New(sinkJSONLines(&plain)),
	}
	owner := uuid.NewV7().String()
	for _, l := range logs {
		l.Info("api: data retention changed", "audit", true, "owner", owner, "setting", "zdr", "on", true)
		l.Info("an ordinary line plantedNonAuditText42", "owner", owner, "sandbox_id", "bx_plain")
		l.Debug("below the level", "audit", true, "plantedDebugText42", 1)
		withAudit := l.With("audit", true, "sandbox_id", "bx_scoped")
		withAudit.Warn("api: telemetry changed", "change", "delete")
		l.WithGroup("req").Info("grouped audit", "audit", true, "owner", "not-an-id-in-a-group")
		l.Info("audit false", "audit", false, "plantedFalseText42", 1)
	}
	sinkFlush(t, sink)
	if wrapped.String() != plain.String() {
		t.Fatalf("the wrapped log output differs:\n%s\nwant:\n%s", wrapped.String(), plain.String())
	}
	rows := recv.snapshot()
	if len(rows) != 3 {
		t.Fatalf("%d rows in the store, want 3: %+v", len(rows), rows)
	}
	for _, text := range []string{"plantedNonAuditText42", "plantedDebugText42", "plantedFalseText42"} {
		if recv.saw(text) {
			t.Errorf("a record that is not an audit line reached the store (%s)", text)
		}
	}
	slices.SortFunc(rows, func(a, b sinkRow) int { return strings.Compare(a.line, b.line) })
	byMsg := map[string]sinkRow{}
	for _, r := range rows {
		var m map[string]any
		if err := json.Unmarshal([]byte(r.line), &m); err != nil {
			t.Fatalf("line is not JSON: %q", r.line)
		}
		if _, ok := m["time"]; ok {
			t.Errorf("line carries the time: %q", r.line)
		}
		if r.labels["service_name"] != "bbraft-server" || r.labels["kind"] != "audit" || r.labels["role"] != "api,logs" || len(r.labels) != 3 {
			t.Errorf("labels %v", r.labels)
		}
		byMsg[m["msg"].(string)] = r
	}
	first := byMsg["api: data retention changed"]
	if first.meta["owner_id"] != owner || !strings.Contains(first.line, `"setting":"zdr"`) || !strings.Contains(first.line, `"level":"INFO"`) {
		t.Errorf("first audit row: %+v", first)
	}
	if r := byMsg["api: telemetry changed"]; r.meta["sandbox_id"] != "bx_scoped" || !strings.Contains(r.line, `"change":"delete"`) {
		t.Errorf("logger-scoped audit row: %+v", r)
	}
	if r := byMsg["grouped audit"]; r.meta["owner_id"] != "" || !strings.Contains(r.line, `"req":{`) {
		t.Errorf("grouped audit row: %+v", r)
	}
	if first.ts.IsZero() {
		t.Error("the row has no time")
	}
}

// sinkRecorder records what is pushed.
type sinkRecorder struct {
	mu      sync.Mutex
	entries []logsink.Entry
}

func (r *sinkRecorder) Push(entries ...logsink.Entry) {
	r.mu.Lock()
	r.entries = append(r.entries, entries...)
	r.mu.Unlock()
}

func (r *sinkRecorder) all() []logsink.Entry {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.entries)
}

// TestSinkOutputEntries: stored output becomes one entry per line with the
// kind of its mode, the ids as metadata, and the tracker hears of it.
func TestSinkOutputEntries(t *testing.T) {
	for _, tc := range []struct {
		mode db.CommandMode
		kind string
	}{
		{db.CommandModeSync, "command"},
		{db.CommandModeDetached, "command"},
		{db.CommandModeProcess, "setup"},
	} {
		rec := &sinkRecorder{}
		tr := newSinkTracker(nil, nil, time.Minute, slog.New(slog.DiscardHandler))
		owner := uuid.NewV7()
		at := time.Unix(1700000000, 0)
		sinkOutput{sink: rec, tracker: tr}.PushOutput(collector.StoredOutput{
			SandboxID: "bx_one", CommandID: "cmd_one", Owner: owner, Mode: tc.mode,
			Stream: db.StreamStderr, Offset: 100, Data: []byte("alpha\n\nbeta"), At: at,
		})
		got := rec.all()
		if len(got) != 3 {
			t.Fatalf("%s: %d entries, want 3", tc.mode, len(got))
		}
		for i, want := range []struct{ line, offset string }{{"alpha", "100"}, {"", "106"}, {"beta", "107"}} {
			e := got[i]
			if e.Line != want.line || e.Meta["offset"] != want.offset || e.Meta["stream"] != "stderr" ||
				e.Meta["command_id"] != "cmd_one" || e.Meta["sandbox_id"] != "bx_one" || e.Meta["owner_id"] != owner.String() ||
				e.Labels["kind"] != tc.kind || e.Labels["service_name"] != "bbraft-server" || len(e.Labels) != 2 || !e.Time.Equal(at) {
				t.Errorf("%s entry %d: %+v", tc.mode, i, e)
			}
		}
		if ids := tr.tracked(); !slices.Equal(ids, []string{"bx_one"}) {
			t.Errorf("tracked %v", ids)
		}
	}
}

// TestEventEntry: an event's line is its type and data; ids are metadata.
func TestEventEntry(t *testing.T) {
	owner := uuid.NewV7()
	at := time.Unix(1700000000, 5000)
	e := eventEntry(db.SandboxEvent{ID: 42, SandboxID: "bx_ev", OwnerID: owner, Type: "sandbox.ready",
		Data: `{"a": 1}`, CreatedAt: at})
	if e.Line != `{"type":"sandbox.ready","data":{"a":1}}` || !e.Time.Equal(at) ||
		e.Labels["kind"] != "event" || e.Labels["service_name"] != "bbraft-server" || len(e.Labels) != 2 ||
		e.Meta["sandbox_id"] != "bx_ev" || e.Meta["owner_id"] != owner.String() || e.Meta["event_id"] != "42" ||
		e.Meta["event_type"] != "sandbox.ready" {
		t.Fatalf("entry %+v", e)
	}
	if bad := eventEntry(db.SandboxEvent{Type: "x", Data: "{"}); bad.Line != `{"type":"x","data":{}}` {
		t.Fatalf("invalid data: %q", bad.Line)
	}
}

// sinkEventsFake hands out batches.
type sinkEventsFake struct {
	res []db.ShipEventsResult
	err error
}

func (f *sinkEventsFake) ShipSandboxEvents(_ context.Context, limit int, replayAge time.Duration) (db.ShipEventsResult, error) {
	if limit != sinkEventBatch || replayAge != sinkEventReplayAge {
		return db.ShipEventsResult{}, errors.New("unexpected arguments")
	}
	if f.err != nil {
		return db.ShipEventsResult{}, f.err
	}
	if len(f.res) == 0 {
		return db.ShipEventsResult{}, nil
	}
	r := f.res[0]
	f.res = f.res[1:]
	return r, nil
}

// TestShipEventsOnce: only the events the store returns are pushed; the
// count is what it marked.
func TestShipEventsOnce(t *testing.T) {
	rec := &sinkRecorder{}
	f := &sinkEventsFake{res: []db.ShipEventsResult{{Marked: 3, Events: []db.SandboxEvent{
		{ID: 1, SandboxID: "bx_a", Type: "sandbox.ready", Data: "{}"},
	}}}}
	n, err := shipEventsOnce(t.Context(), f, rec)
	if err != nil || n != 3 || len(rec.all()) != 1 || rec.all()[0].Meta["event_id"] != "1" {
		t.Fatalf("shipEventsOnce = %d, %v; pushed %+v", n, err, rec.all())
	}
	f.err = errors.New("down")
	if _, err := shipEventsOnce(t.Context(), f, rec); err == nil || len(rec.all()) != 1 {
		t.Fatalf("a failed batch: %v, %d pushed", err, len(rec.all()))
	}
}

// sinkFlushGate is a flusher whose Flush returns when the test opens it.
type sinkFlushGate struct {
	mu      sync.Mutex
	open    bool
	opened  chan struct{}
	started int
	// begun is closed by the first Flush call: the cycle starts a flush in a
	// goroutine, so a test that needs it running waits here, not on a sleep.
	begun chan struct{}
}

func newSinkFlushGate() *sinkFlushGate {
	return &sinkFlushGate{opened: make(chan struct{}), begun: make(chan struct{})}
}

func (g *sinkFlushGate) Flush(ctx context.Context) error {
	g.mu.Lock()
	if g.started == 0 {
		close(g.begun)
	}
	g.started++
	ch := g.opened
	g.mu.Unlock()
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (g *sinkFlushGate) release() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.open {
		g.open = true
		close(g.opened)
	}
}

// sinkBoundsLog records the bounds written.
type sinkBoundsLog struct {
	mu    sync.Mutex
	until map[string]time.Time
	calls int
	fail  bool
}

func (b *sinkBoundsLog) ExtendSinkOutput(_ context.Context, ids []string, until time.Time) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.calls++
	if b.fail {
		return errors.New("lock timeout")
	}
	if b.until == nil {
		b.until = map[string]time.Time{}
	}
	for _, id := range ids {
		if until.After(b.until[id]) {
			b.until[id] = until
		}
	}
	return nil
}

func (b *sinkBoundsLog) get(id string) time.Time {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.until[id]
}

func (b *sinkBoundsLog) callCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.calls
}

// TestSinkTrackerStoreDown runs in fake time: output pushed while the store is
// down keeps its bound moving for as long as the store is down (longer than
// the retention plus the margin), so a deletion's sink step keeps waiting;
// once the store takes it, the bound gets one more write, at or after the
// delivery, and then stops. The step completes one window plus the retention
// plus the margin after the delivery.
func TestSinkTrackerStoreDown(t *testing.T) {
	const window = 2 * time.Minute
	retention := time.Hour
	gate := newSinkFlushGate()
	bounds := &sinkBoundsLog{}
	tr := newSinkTracker(gate, bounds, window, slog.New(slog.DiscardHandler))
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	tr.now = func() time.Time { return now }
	ctx, cancel := context.WithCancel(t.Context())
	defer func() { cancel(); tr.wg.Wait() }()

	push := now
	tr.note("bx_down")
	// The store stays down for five hours: retention + margin is three.
	for range 5 * 60 {
		now = now.Add(window / 2)
		tr.cycle(ctx)
		agedAt := bounds.get("bx_down").Add(retention + db.SinkAgeMargin)
		if !agedAt.After(now) {
			t.Fatalf("at %s the step could complete (aged at %s) while the output is undelivered", now.Sub(push), agedAt)
		}
	}
	// The flush runs in a goroutine the first cycle started: wait until it has
	// begun before counting. No second one can start while it is held.
	select {
	case <-gate.begun:
	case <-time.After(10 * time.Second):
		t.Fatal("the first flush never started")
	}
	gate.mu.Lock()
	started := gate.started
	gate.mu.Unlock()
	if started != 1 {
		t.Fatalf("%d flushes started while one never returned, want 1", started)
	}

	// The store is back: the queue is delivered now.
	delivered := now.Add(10 * time.Second)
	now = delivered
	gate.release()
	sinkWaitFor(t, "the flush to settle", func() bool {
		tr.mu.Lock()
		defer tr.mu.Unlock()
		return tr.settled > 0 && !tr.flushing
	})
	now = now.Add(window / 2)
	tr.cycle(ctx)
	last := bounds.get("bx_down")
	if last.Before(delivered) {
		t.Fatalf("the last bound %s is before the delivery %s", last, delivered)
	}
	if ids := tr.tracked(); len(ids) != 0 {
		t.Fatalf("still tracked after the settled write: %v", ids)
	}
	calls := bounds.callCount()
	for range 3 {
		now = now.Add(window / 2)
		tr.cycle(ctx)
	}
	if bounds.callCount() != calls || !bounds.get("bx_down").Equal(last) {
		t.Fatal("the bound moved after the output was delivered")
	}
	if agedAt := last.Add(retention + db.SinkAgeMargin); agedAt.After(delivered.Add(window + window/2 + retention + db.SinkAgeMargin)) {
		t.Fatalf("aged at %s, more than a window and a half after the delivery plus retention and margin", agedAt.Sub(delivered))
	}
}

// TestSinkTrackerPushDuringFlush: a push after a Flush began is not settled by
// that Flush, and a failed bound write keeps the sandbox.
func TestSinkTrackerPushDuringFlush(t *testing.T) {
	gate := newSinkFlushGate()
	bounds := &sinkBoundsLog{}
	tr := newSinkTracker(gate, bounds, time.Minute, slog.New(slog.DiscardHandler))
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	tr.now = func() time.Time { return now }
	ctx, cancel := context.WithCancel(t.Context())
	defer func() { cancel(); tr.wg.Wait() }()

	tr.note("bx_a")
	tr.cycle(ctx) // flush 1 starts, covering bx_a
	tr.note("bx_b")
	tr.cycle(ctx) // bx_b is cycle 2: flush 1 does not cover it
	gate.release()
	sinkWaitFor(t, "flush 1", func() bool { tr.mu.Lock(); defer tr.mu.Unlock(); return tr.settled == 1 && !tr.flushing })
	bounds.mu.Lock()
	bounds.fail = true
	bounds.mu.Unlock()
	tr.cycle(ctx) // the write fails: nothing leaves
	if ids := tr.tracked(); !slices.Equal(ids, []string{"bx_a", "bx_b"}) {
		t.Fatalf("after a failed write: %v", ids)
	}
	sinkWaitFor(t, "flush 3", func() bool { tr.mu.Lock(); defer tr.mu.Unlock(); return tr.settled == 3 && !tr.flushing })
	bounds.mu.Lock()
	bounds.fail = false
	bounds.mu.Unlock()
	tr.cycle(ctx)
	if ids := tr.tracked(); len(ids) != 0 {
		t.Fatalf("after flush 3 and a write: %v", ids)
	}
}

// sinkWaitFor polls cond for up to 10 s.
func sinkWaitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("%s: not within 10 s", what)
		}
		time.Sleep(time.Millisecond)
	}
}
