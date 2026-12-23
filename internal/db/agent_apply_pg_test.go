package db_test

// Real-Postgres tests of applying an agent server's event batches
// (agent_apply.go, agent_event_write.go): seq and boot rules, strictly rising
// timestamps, deltas in UTF-16 units, the run state machine, tenancy of the
// items, and the reads that go with them. Gated by BBRAFT_TEST_DATABASE_URL.

import (
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// agentTestSteerEvent is a steer event without data: the plainest valid event.
func agentTestSteerEvent(id string) agentwire.SandboxEvent {
	return agentwire.SandboxEvent{ID: id, Type: agentwire.EventSteer}
}

// agentTestCountEvents counts a sandbox's event rows.
func agentTestCountEvents(t *testing.T, s *db.Store, sandboxID string) int64 {
	t.Helper()
	return count(t, s, `SELECT count(*) FROM agent_events WHERE sandbox_id = $1`, sandboxID)
}

// TestAgentEventsSeqAndBoot: items at or below the acknowledged seq are
// skipped, gaps in seqs are fine, an empty batch reports the acknowledged seq,
// a stale boot or a missing hello is refused and changes nothing, and the
// acknowledged seq survives a new boot.
func TestAgentEventsSeqAndBoot(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestSandbox(t, s, own)
	ctx := t.Context()
	now := time.UnixMilli(1_700_000_000_000)

	if _, err := s.ApplyAgentEvents(ctx, own, sbx, &agentwire.EventsRequest{BootID: "boot-a"}, now); !errors.Is(err, db.ErrAgentNoRunner) {
		t.Fatalf("batch before hello: %v", err)
	}
	agentTestHello(t, s, own, sbx, "boot-a")

	r1 := agentTestApply(t, s, own, sbx, "boot-a", now,
		agentTestItemEvent(1, agentTestSteerEvent("e1")),
		agentTestItemEvent(2, agentTestSteerEvent("e2")),
		agentTestItemEvent(3, agentTestSteerEvent("e3")))
	if r1.AckedSeq != 3 || len(r1.NewEvents) != 3 || r1.Skipped != 0 || len(r1.Ignored) != 0 {
		t.Fatalf("first batch: %+v", r1)
	}

	// The agent server sends 1..3 again with other ids: nothing of them lands.
	r2 := agentTestApply(t, s, own, sbx, "boot-a", now,
		agentTestItemEvent(1, agentTestSteerEvent("x1")),
		agentTestItemEvent(2, agentTestSteerEvent("x2")),
		agentTestItemEvent(3, agentTestSteerEvent("x3")),
		agentTestItemEvent(4, agentTestSteerEvent("e4")))
	if r2.AckedSeq != 4 || r2.Skipped != 3 || len(r2.NewEvents) != 1 || r2.NewEvents[0].ID != "e4" {
		t.Fatalf("repeated batch: %+v", r2)
	}
	if n := count(t, s, `SELECT count(*) FROM agent_events WHERE sandbox_id = $1 AND id LIKE 'x%'`, sbx); n != 0 {
		t.Fatalf("%d events of skipped items landed", n)
	}

	if r3 := agentTestApply(t, s, own, sbx, "boot-a", now); r3.AckedSeq != 4 || r3.Skipped != 0 {
		t.Fatalf("empty batch: %+v", r3)
	}

	req := &agentwire.EventsRequest{BootID: "boot-z", Items: []agentwire.Item{agentTestItemEvent(5, agentTestSteerEvent("e5"))}}
	if _, err := s.ApplyAgentEvents(ctx, own, sbx, req, now); !errors.Is(err, db.ErrAgentStaleBoot) {
		t.Fatalf("stale boot: %v", err)
	}
	if n := agentTestCountEvents(t, s, sbx); n != 4 {
		t.Fatalf("%d events after a refused batch, want 4", n)
	}

	// Seqs need not be contiguous.
	if r := agentTestApply(t, s, own, sbx, "boot-a", now,
		agentTestItemEvent(10, agentTestSteerEvent("e10")), agentTestItemEvent(20, agentTestSteerEvent("e20"))); r.AckedSeq != 20 {
		t.Fatalf("gapped batch: %+v", r)
	}

	// The agent server restarts: its outbox, and so the acknowledged seq, stay.
	if hello := agentTestHello(t, s, own, sbx, "boot-b"); hello.AckedSeq != 20 {
		t.Fatalf("hello after restart: %+v", hello)
	}
	r4 := agentTestApply(t, s, own, sbx, "boot-b", now,
		agentTestItemEvent(15, agentTestSteerEvent("old")), agentTestItemEvent(21, agentTestSteerEvent("e21")))
	if r4.AckedSeq != 21 || r4.Skipped != 1 || len(r4.NewEvents) != 1 {
		t.Fatalf("batch of the new boot: %+v", r4)
	}
}

// TestAgentEventTimestamps: a new event gets max(now, last + 1), a clock that
// is behind never gives the same timestamp twice, a replaced event keeps its
// timestamp and place, and an item the database rejects is ignored without
// costing the batch or a timestamp.
func TestAgentEventTimestamps(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestSandbox(t, s, own)
	agentTestHello(t, s, own, sbx, "boot-a")
	base := time.UnixMilli(1_700_000_000_000)
	seq := uint64(0)
	item := func(e agentwire.SandboxEvent) agentwire.Item {
		seq++
		return agentTestItemEvent(seq, e)
	}

	r := agentTestApply(t, s, own, sbx, "boot-a", base,
		item(agentTestSteerEvent("e1")), item(agentTestSteerEvent("e2")), item(agentTestSteerEvent("e3")))
	for i, ref := range r.NewEvents {
		if want := base.UnixMilli() + int64(i); ref.TS != want {
			t.Fatalf("event %s has ts %d, want %d", ref.ID, ref.TS, want)
		}
	}
	// The clock of the arrival is behind the last timestamp: last + 1 wins.
	r = agentTestApply(t, s, own, sbx, "boot-a", base.Add(-time.Hour), item(agentTestSteerEvent("e4")))
	if want := base.UnixMilli() + 3; r.NewEvents[0].TS != want {
		t.Fatalf("event behind the clock has ts %d, want %d", r.NewEvents[0].TS, want)
	}
	// A clock far ahead wins over last + 1.
	r = agentTestApply(t, s, own, sbx, "boot-a", base.Add(time.Hour), item(agentTestSteerEvent("e5")))
	hourLater := base.Add(time.Hour).UnixMilli()
	if r.NewEvents[0].TS != hourLater {
		t.Fatalf("event ahead has ts %d, want %d", r.NewEvents[0].TS, hourLater)
	}

	// The same id again replaces the event and keeps its ts and its place.
	changed := agentTestSteerEvent("e1")
	changed.Data = jsontext.Value(`{"message":"changed"}`)
	r = agentTestApply(t, s, own, sbx, "boot-a", base.Add(2*time.Hour), item(changed))
	if len(r.NewEvents) != 0 || len(r.ReplacedEvents) != 1 || r.ReplacedEvents[0].TS != base.UnixMilli() {
		t.Fatalf("replace: %+v", r)
	}
	events := agentTestEvents(t, s, own, sbx)
	var ids []string
	for _, e := range events {
		ids = append(ids, e.ID)
	}
	if !slices.Equal(ids, []string{"e1", "e2", "e3", "e4", "e5"}) {
		t.Fatalf("events after the replace: %v", ids)
	}
	if events[0].Timestamp != base.UnixMilli() || !strings.Contains(string(events[0].Data), "changed") {
		t.Fatalf("replaced event: ts %d data %s", events[0].Timestamp, events[0].Data)
	}

	// A JSON NUL is not storable: that item is ignored, the next one lands
	// with the very next timestamp, and the seq moves past both.
	bad := agentTestSteerEvent("bad")
	bad.Data = jsontext.Value(`{"message":"a\u0000b"}`)
	r = agentTestApply(t, s, own, sbx, "boot-a", base.Add(-time.Hour), item(bad), item(agentTestSteerEvent("e6")))
	if got := agentTestIgnored(r); !slices.Equal(got, []string{db.AgentIgnoredRejected}) {
		t.Fatalf("ignored %v", got)
	}
	if len(r.NewEvents) != 1 || r.NewEvents[0].ID != "e6" || r.NewEvents[0].TS != hourLater+1 || r.AckedSeq != seq {
		t.Fatalf("batch with a rejected item: %+v", r)
	}
	if n := agentTestCountEvents(t, s, sbx); n != 6 {
		t.Fatalf("%d events, want 6", n)
	}
}

// TestAgentEventTimestampsConcurrent: batches of two sandboxes at once, and
// batches and server-written events of one sandbox at once, give every event
// of a sandbox its own timestamp, rising in the order the events were
// committed. With a frozen clock the timestamps are consecutive.
func TestAgentEventTimestampsConcurrent(t *testing.T) {
	s, own := agentTestStore(t)
	ctx := t.Context()
	now := time.UnixMilli(1_700_000_000_000)
	const rounds = 20

	t.Run("two sandboxes", func(t *testing.T) {
		boxes := []string{agentTestSandbox(t, s, own), agentTestSandbox(t, s, own)}
		for _, sbx := range boxes {
			agentTestHello(t, s, own, sbx, "boot-a")
		}
		var wg sync.WaitGroup
		for _, sbx := range boxes {
			wg.Go(func() {
				seq := uint64(0)
				for round := range rounds {
					var items []agentwire.Item
					for k := range 3 {
						seq++
						items = append(items, agentTestItemEvent(seq, agentTestSteerEvent(fmt.Sprintf("e-%d-%d", round, k))))
					}
					req := &agentwire.EventsRequest{BootID: "boot-a", Items: items}
					if _, err := s.ApplyAgentEvents(ctx, own, sbx, req, now); err != nil {
						t.Errorf("batch: %v", err)
						return
					}
				}
			})
		}
		wg.Wait()
		for _, sbx := range boxes {
			events := agentTestEvents(t, s, own, sbx)
			if len(events) != rounds*3 {
				t.Fatalf("%d events, want %d", len(events), rounds*3)
			}
			for i, e := range events {
				if want := now.UnixMilli() + int64(i); e.Timestamp != want {
					t.Fatalf("event %d has ts %d, want %d", i, e.Timestamp, want)
				}
			}
		}
	})

	t.Run("one sandbox", func(t *testing.T) {
		sbx := agentTestSandbox(t, s, own)
		agentTestHello(t, s, own, sbx, "boot-a")
		var wg sync.WaitGroup
		wg.Go(func() {
			seq := uint64(0)
			last := int64(-1)
			for round := range rounds {
				var items []agentwire.Item
				for k := range 3 {
					seq++
					items = append(items, agentTestItemEvent(seq, agentTestSteerEvent(fmt.Sprintf("a-%d-%d", round, k))))
				}
				res, err := s.ApplyAgentEvents(ctx, own, sbx, &agentwire.EventsRequest{BootID: "boot-a", Items: items}, now)
				if err != nil {
					t.Errorf("batch: %v", err)
					return
				}
				for _, ref := range res.NewEvents {
					if ref.TS <= last {
						t.Errorf("batch event %s has ts %d after %d", ref.ID, ref.TS, last)
					}
					last = ref.TS
				}
			}
		})
		for g := range 2 {
			wg.Go(func() {
				last := int64(-1)
				for round := range rounds {
					e := agentTestSteerEvent(fmt.Sprintf("s%d-%d", g, round))
					ref, replaced, err := s.InsertAgentEvent(ctx, own, sbx, &e, now)
					if err != nil || replaced {
						t.Errorf("insert: %v (replaced %v)", err, replaced)
						return
					}
					if ref.TS <= last {
						t.Errorf("inserted event %s has ts %d after %d", ref.ID, ref.TS, last)
					}
					last = ref.TS
				}
			})
		}
		wg.Wait()
		events := agentTestEvents(t, s, own, sbx)
		if len(events) != rounds*3+rounds*2 {
			t.Fatalf("%d events, want %d", len(events), rounds*5)
		}
		for i, e := range events {
			if want := now.UnixMilli() + int64(i); e.Timestamp != want {
				t.Fatalf("event %d has ts %d, want %d", i, e.Timestamp, want)
			}
		}
	})
}

// TestAgentDeltas: a delta lands only at the end of the text stored, counted in
// UTF-16 code units; a repeat or a gap changes nothing; a reader sees the open
// text in the event's content while it streams; the final event drops it.
func TestAgentDeltas(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestSandbox(t, s, own)
	conv := uuid.NewV7().String()
	agentTestHello(t, s, own, sbx, "boot-a", agentTestConvSummary(conv, 1))
	now := time.Now()
	seq := uint64(0)
	deltaIn := func(event, convID string, offset int64, text string) agentwire.Item {
		seq++
		return agentTestItemDelta(seq, agentwire.Delta{
			EventID: event, MessageID: event, ConversationID: convID, PromptID: "p1", Offset: offset, Text: text,
		})
	}
	delta := func(event string, offset int64, text string) agentwire.Item {
		return deltaIn(event, conv, offset, text)
	}
	event := func(e agentwire.SandboxEvent) agentwire.Item {
		seq++
		return agentTestItemEvent(seq, e)
	}
	content := func(id string) string {
		t.Helper()
		for _, e := range agentTestEvents(t, s, own, sbx) {
			if e.ID == id {
				return agentTestContent(t, e)
			}
		}
		t.Fatalf("event %s not found", id)
		return ""
	}

	// "😀" is one character, 4 bytes and 2 UTF-16 code units.
	r := agentTestApply(t, s, own, sbx, "boot-a", now,
		event(agentTestResponse(t, "m1", conv, true, "")),
		delta("m1", 0, "Hé"), delta("m1", 2, "😀"), delta("m1", 4, "x"),
		delta("m1", 2, "ZZ"), // a repeat
		delta("m1", 3, "q"),  // inside the surrogate pair
		delta("m1", 9, "r"))  // a gap
	if len(r.Deltas) != 3 {
		t.Fatalf("%d deltas applied, want 3", len(r.Deltas))
	}
	for i, want := range []struct{ offset, length int64 }{{0, 2}, {2, 2}, {4, 1}} {
		if r.Deltas[i].Offset != want.offset || r.Deltas[i].Length != want.length || r.Deltas[i].EventID != "m1" {
			t.Fatalf("delta %d: %+v, want %+v", i, r.Deltas[i], want)
		}
	}
	if got := agentTestIgnored(r); !slices.Equal(got, []string{db.AgentIgnoredRepeat, db.AgentIgnoredRepeat, db.AgentIgnoredRepeat}) {
		t.Fatalf("ignored %v", got)
	}
	var (
		text   string
		length int64
	)
	if err := s.Pool().QueryRow(t.Context(),
		`SELECT text, utf16_len FROM agent_texts WHERE sandbox_id = $1 AND event_id = 'm1'`, sbx).Scan(&text, &length); err != nil {
		t.Fatal(err)
	}
	if text != "Hé😀x" || length != 5 {
		t.Fatalf("stored %q (%d units), want %q (5)", text, length, "Hé😀x")
	}
	if got := content("m1"); got != "Hé😀x" {
		t.Fatalf("streaming content %q", got)
	}

	// More text, then the final event: the open text goes, the event's own
	// content is what a reader sees.
	agentTestApply(t, s, own, sbx, "boot-a", now, delta("m1", 5, "y"))
	if got := content("m1"); got != "Hé😀xy" {
		t.Fatalf("content after one more delta %q", got)
	}
	agentTestApply(t, s, own, sbx, "boot-a", now, event(agentTestResponse(t, "m1", conv, false, "Hé😀xy, final")))
	if n := count(t, s, `SELECT count(*) FROM agent_texts WHERE sandbox_id = $1`, sbx); n != 0 {
		t.Fatalf("%d open texts after the final event", n)
	}
	if got := content("m1"); got != "Hé😀xy, final" {
		t.Fatalf("final content %q", got)
	}
	late := agentTestApply(t, s, own, sbx, "boot-a", now, delta("m1", 0, "late"))
	if got := agentTestIgnored(late); !slices.Equal(got, []string{db.AgentIgnoredNotStreaming}) {
		t.Fatalf("a late delta: %v", got)
	}

	// What a delta may name.
	otherConv := uuid.NewV7().String()
	steer := agentTestSteerEvent("st1")
	bad := agentTestApply(t, s, own, sbx, "boot-a", now,
		delta("nope", 0, "a"),
		event(steer), delta("st1", 0, "a"),
		event(agentTestResponse(t, "m2", conv, true, "")),
		deltaIn("m2", otherConv, 0, "a"))
	want := []string{db.AgentIgnoredUnknownEvent, db.AgentIgnoredNotResponse, db.AgentIgnoredWrongConversation}
	if got := agentTestIgnored(bad); !slices.Equal(got, want) {
		t.Fatalf("ignored %v, want %v", got, want)
	}

	// A text stops at the size of an event.
	big := strings.Repeat("a", 600<<10)
	agentTestApply(t, s, own, sbx, "boot-a", now, event(agentTestResponse(t, "m3", conv, true, "")), delta("m3", 0, big))
	over := agentTestApply(t, s, own, sbx, "boot-a", now, delta("m3", int64(len(big)), big))
	if got := agentTestIgnored(over); !slices.Equal(got, []string{db.AgentIgnoredTextTooLong}) {
		t.Fatalf("a text past the limit: %v", got)
	}

	// An event that already carries more than the open text keeps its content.
	agentTestApply(t, s, own, sbx, "boot-a", now,
		event(agentTestResponse(t, "m4", conv, true, "abcdef")), delta("m4", 0, "ab"))
	if got := content("m4"); got != "abcdef" {
		t.Fatalf("content longer than the text: %q", got)
	}
	agentTestApply(t, s, own, sbx, "boot-a", now, delta("m4", 2, "cdefgh"))
	if got := content("m4"); got != "abcdefgh" {
		t.Fatalf("content after the text outgrew it: %q", got)
	}
}

// TestAgentRunMoves: a run moves only along queued → running → an end, or from
// queued to failed or interrupted; every other move is ignored and counted;
// an end closes the prompt's command.
func TestAgentRunMoves(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestSandbox(t, s, own)
	agentTestHello(t, s, own, sbx, "boot-a")
	seq := uint64(0)
	const (
		running     = agentwire.PromptRunning
		finished    = agentwire.PromptFinished
		failed      = agentwire.PromptFailed
		interrupted = agentwire.PromptInterrupted
		queued      = agentwire.PromptQueued
		illegal     = db.AgentIgnoredIllegalMove
	)
	for _, c := range []struct {
		name    string
		steps   []agentwire.PromptStatus
		ignored []string // per step: the reason it was ignored, or ""
		final   agentwire.PromptStatus
	}{
		{"start and finish", []agentwire.PromptStatus{running, finished}, []string{"", ""}, finished},
		{"start and fail", []agentwire.PromptStatus{running, failed}, []string{"", ""}, failed},
		{"start and interrupt", []agentwire.PromptStatus{running, interrupted}, []string{"", ""}, interrupted},
		{"queued fails", []agentwire.PromptStatus{failed}, []string{""}, failed},
		{"queued interrupted", []agentwire.PromptStatus{interrupted}, []string{""}, interrupted},
		{"queued cannot finish", []agentwire.PromptStatus{finished}, []string{illegal}, queued},
		{"running twice", []agentwire.PromptStatus{running, running}, []string{"", illegal}, running},
		{"running back to queued", []agentwire.PromptStatus{running, queued}, []string{"", illegal}, running},
		{"an end is final", []agentwire.PromptStatus{running, failed, running, finished, interrupted},
			[]string{"", "", illegal, illegal, illegal}, failed},
	} {
		t.Run(c.name, func(t *testing.T) {
			q := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) { in.NewConversation = true })
			id := q.Run.ID
			if _, err := s.MarkAgentCommandDelivered(t.Context(), own, sbx, id, "boot-a", nil); err != nil {
				t.Fatal(err)
			}
			for i, to := range c.steps {
				seq++
				u := agentwire.RunUpdate{PromptID: id, Status: to, Model: "m-real", Speed: agentwire.SpeedFast}
				if to == failed {
					u.Error = "it broke"
				}
				// Not Validate'd: the store refuses a move to queued on its own.
				res, err := s.ApplyAgentEvents(t.Context(), own, sbx,
					&agentwire.EventsRequest{BootID: "boot-a", Items: []agentwire.Item{agentTestItemRun(seq, u)}}, time.Now())
				if err != nil {
					t.Fatalf("step %d: %v", i, err)
				}
				got := ""
				if len(res.Ignored) == 1 {
					got = res.Ignored[0].Reason
				}
				if got != c.ignored[i] || (got == "") != (len(res.Runs) == 1) {
					t.Fatalf("step %d to %s: ignored %q (changes %d), want %q", i, to, got, len(res.Runs), c.ignored[i])
				}
			}
			r, err := s.AgentPromptRunOf(t.Context(), own, sbx, id)
			if err != nil || r.Status != c.final {
				t.Fatalf("final status %s (%v), want %s", r.Status, err, c.final)
			}
			if r.Status.Done() != (r.EndedAt != nil) || (r.StartedAt != nil) != slices.Contains(c.steps, running) {
				t.Fatalf("times of a %s run: started %v ended %v", r.Status, r.StartedAt, r.EndedAt)
			}
			if r.Status == running || r.Status == finished {
				if r.Model != "m-real" || r.Speed != agentwire.SpeedFast {
					t.Fatalf("model %q speed %q not stored", r.Model, r.Speed)
				}
			}
			if r.Status == failed && r.Error != "it broke" {
				t.Fatalf("error %q", r.Error)
			}
			wantCmd := db.AgentCommandDelivered
			if r.Status.Done() {
				wantCmd = db.AgentCommandDone
			}
			if st := agentTestCommandState(t, s, own, sbx, id); st != wantCmd {
				t.Fatalf("command %s, want %s", st, wantCmd)
			}
		})
	}
}

// TestAgentItemsOfAnotherSandbox: items of one sandbox naming a conversation,
// run, steer or event of another are ignored; the other sandbox's rows are
// untouched, and the same event id may live in both.
func TestAgentItemsOfAnotherSandbox(t *testing.T) {
	s, own := agentTestStore(t)
	boxA, boxB := agentTestSandbox(t, s, own), agentTestSandbox(t, s, own)
	agentTestHello(t, s, own, boxA, "boot-a")
	agentTestHello(t, s, own, boxB, "boot-b")
	qa := agentTestPrompt(t, s, own, boxA, func(in *db.AgentPromptInput) { in.NewConversation = true })
	convA, runA := qa.Run.ConversationID, qa.Run.ID
	steerA, err := s.EnqueueAgentSteer(t.Context(), own, boxA, convA, "go left")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()

	forged := agentwire.SandboxEvent{ID: "ev", Type: agentwire.EventResponse, ConversationID: convA}
	task := agentTestSteerEvent("task")
	task.TaskID = runA
	res := agentTestApply(t, s, own, boxB, "boot-b", now,
		agentTestItemEvent(1, forged),
		agentTestItemEvent(2, task),
		agentTestItemRun(3, agentwire.RunUpdate{PromptID: runA, Status: agentwire.PromptRunning}),
		agentTestItemSteer(4, agentwire.SteerResult{ID: steerA, ConversationID: convA, Mode: agentwire.SteerNative, Native: true}),
		agentTestItemDelta(5, agentwire.Delta{EventID: "ev", MessageID: "ev", ConversationID: convA, PromptID: runA, Text: "a"}))
	want := []string{
		db.AgentIgnoredUnknownConversation, db.AgentIgnoredForeignTask, db.AgentIgnoredUnknownRun,
		db.AgentIgnoredUnknownSteer, db.AgentIgnoredUnknownEvent,
	}
	if got := agentTestIgnored(res); !slices.Equal(got, want) {
		t.Fatalf("ignored %v, want %v", got, want)
	}
	if res.AckedSeq != 5 || len(res.NewEvents) != 0 || len(res.Runs) != 0 || len(res.Steers) != 0 {
		t.Fatalf("batch of the other sandbox changed something: %+v", res)
	}
	if st := agentTestRunStatus(t, s, own, boxA, runA); st != agentwire.PromptQueued {
		t.Fatalf("run of the first sandbox: %s", st)
	}
	if st := agentTestCommandState(t, s, own, boxA, steerA); st != db.AgentCommandPending {
		t.Fatalf("steer of the first sandbox: %s", st)
	}
	if n := agentTestCountEvents(t, s, boxB); n != 0 {
		t.Fatalf("%d events of the other sandbox's batch landed", n)
	}

	// Ids are per sandbox: the same event id is two events.
	agentTestApply(t, s, own, boxA, "boot-a", now, agentTestItemEvent(1, agentTestSteerEvent("same")))
	agentTestApply(t, s, own, boxB, "boot-b", now, agentTestItemEvent(6, agentTestSteerEvent("same")))
	if a, b := agentTestCountEvents(t, s, boxA), agentTestCountEvents(t, s, boxB); a != 1 || b != 1 {
		t.Fatalf("events %d and %d, want 1 and 1", a, b)
	}

	// A conversation item makes the sandbox's own row, never touches the other.
	res = agentTestApply(t, s, own, boxB, "boot-b", now, agentTestItemConv(7, agentTestConvSummary(convA, 9)))
	if len(res.Conversations) != 1 {
		t.Fatalf("conversation item: %+v", res)
	}
	a, err := s.AgentConversationOf(t.Context(), own, boxA, convA)
	if err != nil || a.Prompts != 1 {
		t.Fatalf("conversation of the first sandbox: %+v %v", a, err)
	}
	if b, err := s.AgentConversationOf(t.Context(), own, boxB, convA); err != nil || b.Prompts != 9 {
		t.Fatalf("conversation of the second sandbox: %+v %v", b, err)
	}
}

// TestAgentConversationItems: counters of a conversation item only rise, the
// harness, model and preview follow only a report that is not older, and an
// event of a conversation the sandbox has no row for is ignored.
func TestAgentConversationItems(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestSandbox(t, s, own)
	conv := uuid.NewV7().String()
	agentTestHello(t, s, own, sbx, "boot-a", agentTestConvSummary(conv, 2))
	now := time.Now()

	newer := agentTestConvSummary(conv, 5)
	newer.LastPromptAt = time.Now().UTC().Truncate(time.Microsecond)
	newer.LastHarness, newer.LastModel, newer.LastPromptPreview = agentwire.ProviderCodex, "model-y", "newer"
	agentTestApply(t, s, own, sbx, "boot-a", now, agentTestItemConv(1, newer))
	c, err := s.AgentConversationOf(t.Context(), own, sbx, conv)
	if err != nil || c.Prompts != 5 || c.LastHarness != agentwire.ProviderCodex || c.LastModel != "model-y" || c.LastPromptPreview != "newer" {
		t.Fatalf("after a newer report: %+v %v", c, err)
	}

	older := agentTestConvSummary(conv, 3)
	agentTestApply(t, s, own, sbx, "boot-a", now, agentTestItemConv(2, older))
	c, err = s.AgentConversationOf(t.Context(), own, sbx, conv)
	if err != nil || c.Prompts != 5 || c.LastHarness != agentwire.ProviderCodex || c.LastPromptPreview != "newer" {
		t.Fatalf("after an older report: %+v %v", c, err)
	}

	unknown := uuid.NewV7().String()
	res := agentTestApply(t, s, own, sbx, "boot-a", now,
		agentTestItemEvent(3, agentwire.SandboxEvent{ID: "ev", Type: agentwire.EventResponse, ConversationID: unknown}))
	if got := agentTestIgnored(res); !slices.Equal(got, []string{db.AgentIgnoredUnknownConversation}) {
		t.Fatalf("event of an unknown conversation: %v", got)
	}
	res = agentTestApply(t, s, own, sbx, "boot-a", now, agentTestItemConv(4, agentTestConvSummary(unknown, 1)))
	if len(res.Conversations) != 1 {
		t.Fatalf("conversation item for a missing row: %+v", res)
	}
	res = agentTestApply(t, s, own, sbx, "boot-a", now,
		agentTestItemEvent(5, agentwire.SandboxEvent{ID: "ev", Type: agentwire.EventResponse, ConversationID: unknown}))
	if len(res.NewEvents) != 1 {
		t.Fatalf("event after the conversation was made: %+v", res)
	}
}

// TestAgentListEvents: the cursor is exclusive and exact, in both orders, with
// the conversation and type filters.
func TestAgentListEvents(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestSandbox(t, s, own)
	c1, c2 := uuid.NewV7().String(), uuid.NewV7().String()
	agentTestHello(t, s, own, sbx, "boot-a", agentTestConvSummary(c1, 1), agentTestConvSummary(c2, 1))
	var items []agentwire.Item
	for i := 1; i <= 9; i++ {
		e := agentwire.SandboxEvent{ID: fmt.Sprintf("e%d", i), Type: agentwire.EventResponse, ConversationID: c1}
		if i%2 == 0 {
			e.ConversationID = c2
		}
		if i >= 7 {
			e.Type = agentwire.EventSteer
		}
		items = append(items, agentTestItemEvent(uint64(i), e))
	}
	agentTestApply(t, s, own, sbx, "boot-a", time.UnixMilli(1_700_000_000_000), items...)
	ctx := t.Context()
	ids := func(p db.AgentEventsPage) []string {
		var out []string
		for _, e := range p.Events {
			out = append(out, e.ID)
		}
		return out
	}

	page, err := s.ListAgentEvents(ctx, own, sbx, db.AgentEventsQuery{Limit: 4})
	if err != nil || !page.HasMore || !slices.Equal(ids(page), []string{"e1", "e2", "e3", "e4"}) {
		t.Fatalf("first page: %v more=%v %v", ids(page), page.HasMore, err)
	}
	last := page.Events[len(page.Events)-1]
	page, err = s.ListAgentEvents(ctx, own, sbx, db.AgentEventsQuery{Limit: 4, After: &db.AgentEventCursor{TS: last.Timestamp, ID: last.ID}})
	if err != nil || !page.HasMore || !slices.Equal(ids(page), []string{"e5", "e6", "e7", "e8"}) {
		t.Fatalf("second page: %v more=%v %v", ids(page), page.HasMore, err)
	}
	last = page.Events[len(page.Events)-1]
	page, err = s.ListAgentEvents(ctx, own, sbx, db.AgentEventsQuery{Limit: 4, After: &db.AgentEventCursor{TS: last.Timestamp, ID: last.ID}})
	if err != nil || page.HasMore || !slices.Equal(ids(page), []string{"e9"}) {
		t.Fatalf("last page: %v more=%v %v", ids(page), page.HasMore, err)
	}

	page, err = s.ListAgentEvents(ctx, own, sbx, db.AgentEventsQuery{Limit: 3, Descending: true})
	if err != nil || !page.HasMore || !slices.Equal(ids(page), []string{"e9", "e8", "e7"}) {
		t.Fatalf("descending: %v more=%v %v", ids(page), page.HasMore, err)
	}
	last = page.Events[2]
	page, err = s.ListAgentEvents(ctx, own, sbx, db.AgentEventsQuery{Limit: 3, Descending: true, After: &db.AgentEventCursor{TS: last.Timestamp, ID: last.ID}})
	if err != nil || !slices.Equal(ids(page), []string{"e6", "e5", "e4"}) {
		t.Fatalf("descending after a cursor: %v %v", ids(page), err)
	}

	page, err = s.ListAgentEvents(ctx, own, sbx, db.AgentEventsQuery{ConversationID: c2})
	if err != nil || !slices.Equal(ids(page), []string{"e2", "e4", "e6", "e8"}) {
		t.Fatalf("conversation filter: %v %v", ids(page), err)
	}
	page, err = s.ListAgentEvents(ctx, own, sbx, db.AgentEventsQuery{Types: []agentwire.EventType{agentwire.EventSteer}})
	if err != nil || !slices.Equal(ids(page), []string{"e7", "e8", "e9"}) {
		t.Fatalf("type filter: %v %v", ids(page), err)
	}
	page, err = s.ListAgentEvents(ctx, own, sbx, db.AgentEventsQuery{
		ConversationID: c2, Types: []agentwire.EventType{agentwire.EventResponse},
	})
	if err != nil || !slices.Equal(ids(page), []string{"e2", "e4", "e6"}) {
		t.Fatalf("both filters: %v %v", ids(page), err)
	}
}

// TestAgentSteerResult: a steer is done when the agent server answered; a
// later steer_result replaces its answer; one that names another conversation
// or a failed command is ignored.
func TestAgentSteerResult(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestSandbox(t, s, own)
	agentTestHello(t, s, own, sbx, "boot-a")
	q := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) { in.NewConversation = true })
	conv := q.Run.ConversationID
	id, err := s.EnqueueAgentSteer(t.Context(), own, sbx, conv, "go left")
	if err != nil {
		t.Fatal(err)
	}
	first := jsontext.Value(`{"id":"` + id + `","mode":"native","native":true}`)
	if _, err := s.MarkAgentCommandDelivered(t.Context(), own, sbx, id, "boot-a", first); err != nil {
		t.Fatal(err)
	}
	c, err := s.AgentCommandOf(t.Context(), own, sbx, id)
	if err != nil || c.State != db.AgentCommandDone || !strings.Contains(string(c.Answer), `"native"`) {
		t.Fatalf("delivered steer: %+v %v", c, err)
	}

	res := agentTestApply(t, s, own, sbx, "boot-a", time.Now(),
		agentTestItemSteer(1, agentwire.SteerResult{ID: id, ConversationID: uuid.NewV7().String(), Mode: agentwire.SteerLate}),
		agentTestItemSteer(2, agentwire.SteerResult{ID: id, ConversationID: conv, Mode: agentwire.SteerNativeContinued, Native: true}))
	if got := agentTestIgnored(res); !slices.Equal(got, []string{db.AgentIgnoredWrongConversation}) || !slices.Equal(res.Steers, []string{id}) {
		t.Fatalf("steer results: ignored %v steers %v", got, res.Steers)
	}
	c, err = s.AgentCommandOf(t.Context(), own, sbx, id)
	if err != nil || c.State != db.AgentCommandDone || !strings.Contains(string(c.Answer), "native-continued") {
		t.Fatalf("steer after its result: %+v %v", c, err)
	}
	if c.Command.Steer == nil || c.Command.Steer.ConversationID != conv {
		t.Fatalf("steer payload: %+v", c.Command)
	}

	// A steer that failed (the sandbox restarted) stays failed.
	id2, err := s.EnqueueAgentSteer(t.Context(), own, sbx, conv, "go right")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.MarkAgentCommandFailed(t.Context(), own, sbx, id2, "gave up"); err != nil {
		t.Fatal(err)
	}
	res = agentTestApply(t, s, own, sbx, "boot-a", time.Now(),
		agentTestItemSteer(3, agentwire.SteerResult{ID: id2, ConversationID: conv, Mode: agentwire.SteerNative, Native: true}))
	if got := agentTestIgnored(res); !slices.Equal(got, []string{db.AgentIgnoredClosedCommand}) {
		t.Fatalf("result of a failed steer: %v", got)
	}
	if st := agentTestCommandState(t, s, own, sbx, id2); st != db.AgentCommandFailed {
		t.Fatalf("failed steer became %s", st)
	}
}
