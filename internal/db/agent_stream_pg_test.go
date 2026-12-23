package db_test

// Real-Postgres tests of what GET /events/stream reads (agent_stream.go,
// migration 00045): revisions in commit order, replaced events found by
// revision, open texts read by offset in UTF-16 units, scopes, tenancy, and one
// notification per writing transaction. Gated by BBRAFT_TEST_DATABASE_URL.

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// agentStreamTestKeyIDs returns the ids of keys, in their order.
func agentStreamTestKeyIDs(keys []db.AgentStreamKey) []string {
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = k.ID
	}
	return out
}

// TestAgentStreamRevisions: every write takes the next revision, a replaced
// event keeps its ts and gets a new revision, the changes after a revision
// are listed in revision order with the newest revision, scopes filter them,
// and another account sees nothing.
func TestAgentStreamRevisions(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestSandbox(t, s, own)
	ctx := t.Context()
	now := time.UnixMilli(1_700_000_000_000)

	empty, err := s.AgentStreamStartOf(ctx, own, sbx)
	if err != nil || empty.Rev != 0 || empty.After != nil {
		t.Fatalf("start of a sandbox without events = %+v, %v", empty, err)
	}
	agentTestHello(t, s, own, sbx, "boot-a")
	q := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) { in.WriteEvent = true })
	start, err := s.AgentStreamStartOf(ctx, own, sbx)
	if err != nil || start.Rev != 1 || start.After == nil || start.After.ID != q.Run.ID {
		t.Fatalf("start after the prompt = %+v, %v", start, err)
	}

	agentTestApply(t, s, own, sbx, "boot-a", now,
		agentTestItemEvent(1, agentTestSteerEvent("e1")),
		agentTestItemEvent(2, agentTestSteerEvent("e2")))
	keys, upTo, more, err := s.AgentStreamChanges(ctx, own, sbx, start.Rev, db.AgentStreamScope{}, nil, 10)
	if err != nil || more || upTo != 3 || !slices.Equal(agentStreamTestKeyIDs(keys), []string{"e1", "e2"}) {
		t.Fatalf("changes after the start = %+v, %d, %v, %v", keys, upTo, more, err)
	}

	// The agent server sends the prompt event again: same ts, new revision.
	before, err := s.AgentStreamEventsByID(ctx, own, sbx, []string{q.Run.ID}, db.AgentStreamScope{})
	if err != nil || len(before) != 1 {
		t.Fatalf("prompt event = %+v, %v", before, err)
	}
	replaced := agentwire.SandboxEvent{
		ID: q.Run.ID, Type: agentwire.EventPrompt, TaskID: q.Run.ID, ConversationID: q.Run.ConversationID,
		Data: agentTestData(t, map[string]any{"prompt": "do the thing", "status": "running"}),
	}
	agentTestApply(t, s, own, sbx, "boot-a", now.Add(time.Minute), agentTestItemEvent(3, replaced))
	keys, upTo2, _, err := s.AgentStreamChanges(ctx, own, sbx, upTo, db.AgentStreamScope{}, nil, 10)
	if err != nil || len(keys) != 1 || keys[0].ID != q.Run.ID || keys[0].TS != before[0].Timestamp || keys[0].Rev != 4 || upTo2 != 4 {
		t.Fatalf("changes after the replacement = %+v, %d, %v", keys, upTo2, err)
	}

	// The limit: more is set and upTo is the last key's revision.
	keys, upTo, more, err = s.AgentStreamChanges(ctx, own, sbx, 0, db.AgentStreamScope{}, nil, 2)
	if err != nil || !more || upTo != keys[len(keys)-1].Rev || !slices.Equal(agentStreamTestKeyIDs(keys), []string{"e1", "e2"}) {
		t.Fatalf("limited changes = %+v, %d, %v, %v", keys, upTo, more, err)
	}

	// Scopes: one prompt, one type, one conversation.
	for _, tc := range []struct {
		name  string
		scope db.AgentStreamScope
		want  []string
	}{
		{"prompt", db.AgentStreamScope{TaskID: q.Run.ID}, []string{q.Run.ID}},
		{"type", db.AgentStreamScope{Types: []agentwire.EventType{agentwire.EventSteer}}, []string{"e1", "e2"}},
		{"conversation", db.AgentStreamScope{Conversations: []string{q.Run.ConversationID}}, []string{q.Run.ID}},
		{"other conversation", db.AgentStreamScope{Conversations: []string{uuid.NewV7().String()}}, nil},
	} {
		keys, _, _, err := s.AgentStreamChanges(ctx, own, sbx, 0, tc.scope, nil, 10)
		if err != nil || !slices.Equal(agentStreamTestKeyIDs(keys), tc.want) {
			t.Errorf("%s: changes = %v, %v; want %v", tc.name, agentStreamTestKeyIDs(keys), err, tc.want)
		}
	}

	// An event out of scope is not read by id; a held one's changes are
	// listed out of scope too.
	steers := db.AgentStreamScope{Types: []agentwire.EventType{agentwire.EventSteer}}
	if events, err := s.AgentStreamEventsByID(ctx, own, sbx, []string{q.Run.ID, "e1"}, steers); err != nil || len(events) != 1 || events[0].ID != "e1" {
		t.Errorf("by id in the steer scope = %+v, %v; want e1 only", events, err)
	}
	keys, _, _, err = s.AgentStreamChanges(ctx, own, sbx, 0, steers, []string{q.Run.ID}, 10)
	if err != nil || !slices.Equal(agentStreamTestKeyIDs(keys), []string{"e1", "e2", q.Run.ID}) {
		t.Errorf("changes in the steer scope holding the prompt = %v, %v", agentStreamTestKeyIDs(keys), err)
	}

	// Cursor order from the start, and after a position.
	events, more, err := s.AgentStreamEventsAfter(ctx, own, sbx, nil, db.AgentStreamScope{}, 10)
	if err != nil || more || len(events) != 3 || events[0].ID != q.Run.ID || events[1].ID != "e1" || events[2].ID != "e2" {
		t.Fatalf("events from the start = %+v, %v, %v", events, more, err)
	}
	events, _, err = s.AgentStreamEventsAfter(ctx, own, sbx, &db.AgentEventCursor{TS: events[1].Timestamp, ID: "e1"}, db.AgentStreamScope{}, 10)
	if err != nil || len(events) != 1 || events[0].ID != "e2" || events[0].Rev != 3 {
		t.Fatalf("events after e1 = %+v, %v", events, err)
	}

	// Another account sees nothing of the sandbox.
	other := owner(t, s)
	if st, err := s.AgentStreamStartOf(ctx, other, sbx); err != nil || st.Rev != 0 || st.After != nil {
		t.Errorf("foreign start = %+v, %v", st, err)
	}
	if keys, _, _, err := s.AgentStreamChanges(ctx, other, sbx, 0, db.AgentStreamScope{}, nil, 10); err != nil || len(keys) != 0 {
		t.Errorf("foreign changes = %+v, %v", keys, err)
	}
	if events, err := s.AgentStreamEventsByID(ctx, other, sbx, []string{"e1"}, db.AgentStreamScope{}); err != nil || len(events) != 0 {
		t.Errorf("foreign events = %+v, %v", events, err)
	}
}

// TestAgentStreamTextsByOffset: an open text is read from a mark in UTF-16
// units and characters (a character outside the BMP counts 2 units and 1
// character), all of it without a mark, nothing at its end, nothing out of
// scope, and nothing once the final event dropped it.
func TestAgentStreamTextsByOffset(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestSandbox(t, s, own)
	ctx := t.Context()
	now := time.UnixMilli(1_700_000_000_000)
	agentTestHello(t, s, own, sbx, "boot-a")
	q := agentTestPrompt(t, s, own, sbx, nil)
	conv := q.Run.ConversationID
	open := agentTestResponse(t, "r1", conv, true, "")
	open.TaskID = q.Run.ID
	delta := func(offset int64, text string) agentwire.Delta {
		return agentwire.Delta{EventID: "r1", MessageID: "r1", ConversationID: conv, PromptID: q.Run.ID, Offset: offset, Text: text}
	}
	agentTestApply(t, s, own, sbx, "boot-a", now,
		agentTestItemEvent(1, open),
		agentTestItemDelta(2, delta(0, "héllo ")),
		agentTestItemDelta(3, delta(6, "😀x")))

	for _, tc := range []struct {
		name   string
		marks  []db.AgentTextMark
		scope  db.AgentStreamScope
		offset int64
		text   string
	}{
		{name: "no mark", offset: 0, text: "héllo 😀x"},
		{name: "after the first delta", marks: []db.AgentTextMark{{EventID: "r1", MessageID: "r1", Units: 6, Chars: 6}}, offset: 6, text: "😀x"},
		{name: "after the emoji", marks: []db.AgentTextMark{{EventID: "r1", MessageID: "r1", Units: 8, Chars: 7}}, offset: 8, text: "x"},
		{name: "at the end", marks: []db.AgentTextMark{{EventID: "r1", MessageID: "r1", Units: 9, Chars: 8}}},
		{name: "prompt scope", scope: db.AgentStreamScope{TaskID: q.Run.ID}, offset: 0, text: "héllo 😀x"},
		{name: "other prompt", scope: db.AgentStreamScope{TaskID: "other"}},
		{name: "type without response", scope: db.AgentStreamScope{Types: []agentwire.EventType{agentwire.EventPrompt}}},
	} {
		texts, err := s.AgentStreamTexts(ctx, own, sbx, tc.marks, tc.scope)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if tc.text == "" {
			if len(texts) != 0 {
				t.Errorf("%s: texts = %+v, want none", tc.name, texts)
			}
			continue
		}
		if len(texts) != 1 || texts[0].Offset != tc.offset || texts[0].Text != tc.text ||
			texts[0].ConversationID != conv || texts[0].TaskID != q.Run.ID || texts[0].MessageID != "r1" {
			t.Errorf("%s: texts = %+v, want offset %d text %q", tc.name, texts, tc.offset, tc.text)
		}
	}
	if texts, err := s.AgentStreamTexts(ctx, owner(t, s), sbx, nil, db.AgentStreamScope{}); err != nil || len(texts) != 0 {
		t.Errorf("foreign texts = %+v, %v", texts, err)
	}

	final := agentTestResponse(t, "r1", conv, false, "héllo 😀x!")
	final.TaskID = q.Run.ID
	agentTestApply(t, s, own, sbx, "boot-a", now, agentTestItemEvent(4, final))
	if texts, err := s.AgentStreamTexts(ctx, own, sbx, nil, db.AgentStreamScope{}); err != nil || len(texts) != 0 {
		t.Errorf("texts after the final event = %+v, %v", texts, err)
	}
}

// TestAgentStreamNotifyOncePerTransaction: a batch of many items, a
// server-written event and an interrupt each announce the sandbox exactly once
// on the stream channel; a batch that changes nothing announces nothing.
// Notifications arrive in commit order, so a sentinel sent after each step
// closes its count.
func TestAgentStreamNotifyOncePerTransaction(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestSandbox(t, s, own)
	ctx, cancel := context.WithCancel(t.Context())
	now := time.UnixMilli(1_700_000_000_000)
	agentTestHello(t, s, own, sbx, "boot-a")
	q := agentTestPrompt(t, s, own, sbx, nil)
	conv := q.Run.ConversationID

	payloads := make(chan string, 64)
	listening := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		_ = s.ListenAgentStream(ctx, func() { close(listening) }, func(p string) { payloads <- p })
	})
	t.Cleanup(func() { cancel(); wg.Wait() })
	select {
	case <-listening:
	case <-time.After(10 * time.Second):
		t.Fatal("LISTEN never subscribed")
	}
	// count returns how many notifications came before the sentinel.
	count := func(step string) int {
		t.Helper()
		if _, err := s.Pool().Exec(t.Context(), `SELECT pg_notify($1, 'sentinel')`, db.AgentStreamChannel); err != nil {
			t.Fatalf("%s: sentinel: %v", step, err)
		}
		n := 0
		for {
			select {
			case p := <-payloads:
				if p == "sentinel" {
					return n
				}
				if p != sbx {
					t.Errorf("%s: payload %q, want the sandbox id", step, p)
				}
				n++
			case <-time.After(10 * time.Second):
				t.Fatalf("%s: the sentinel never came", step)
			}
		}
	}

	open := agentTestResponse(t, "r1", conv, true, "")
	items := []agentwire.Item{agentTestItemEvent(1, open)}
	var offset int64
	for i := range 20 {
		text := "word "
		items = append(items, agentTestItemDelta(uint64(i+2), agentwire.Delta{
			EventID: "r1", MessageID: "r1", ConversationID: conv, PromptID: q.Run.ID, Offset: offset, Text: text,
		}))
		offset += int64(len(text))
	}
	items = append(items, agentTestItemRun(22, agentwire.RunUpdate{PromptID: q.Run.ID, Status: agentwire.PromptRunning}))
	agentTestApply(t, s, own, sbx, "boot-a", now, items...)
	if n := count("batch of 22 items"); n != 1 {
		t.Errorf("a batch of 22 items notified %d times, want 1", n)
	}

	agentTestApply(t, s, own, sbx, "boot-a", now) // nothing new
	if n := count("empty batch"); n != 0 {
		t.Errorf("an empty batch notified %d times, want 0", n)
	}

	// A batch whose items change nothing: the same event again and a delta
	// at an offset already written. No notification, no revision.
	before, err := s.AgentStreamStartOf(t.Context(), own, sbx)
	if err != nil {
		t.Fatal(err)
	}
	agentTestApply(t, s, own, sbx, "boot-a", now,
		agentTestItemEvent(23, open),
		agentTestItemDelta(24, agentwire.Delta{
			EventID: "r1", MessageID: "r1", ConversationID: conv, PromptID: q.Run.ID, Offset: 0, Text: "word ",
		}))
	if n := count("unchanging batch"); n != 0 {
		t.Errorf("a batch that changed nothing notified %d times, want 0", n)
	}
	if after, err := s.AgentStreamStartOf(t.Context(), own, sbx); err != nil || after.Rev != before.Rev {
		t.Errorf("a batch that changed nothing moved the revision from %d to %d (%v)", before.Rev, after.Rev, err)
	}

	if _, _, err := s.InsertAgentEvent(t.Context(), own, sbx, &agentwire.SandboxEvent{ID: "srv-1", Type: agentwire.EventSteer}, now); err != nil {
		t.Fatalf("insert event: %v", err)
	}
	if n := count("server event"); n != 1 {
		t.Errorf("a server-written event notified %d times, want 1", n)
	}

	changes, err := s.InterruptAgentRunsOfBoot(t.Context(), own, sbx, "", "sandbox stopped")
	if err != nil || len(changes) != 1 {
		t.Fatalf("interrupt = %+v, %v", changes, err)
	}
	if n := count("interrupt"); n != 1 {
		t.Errorf("an interrupt notified %d times, want 1", n)
	}
}

// TestAgentStreamRevisionsInCommitOrder: writers on one sandbox commit in some
// order, and a reader polling the changes meanwhile never sees a revision
// before a lower one: every read lists all the revisions up to the newest it
// reports, so a stream that goes on from that revision misses nothing.
func TestAgentStreamRevisionsInCommitOrder(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestSandbox(t, s, own)
	ctx := t.Context()
	agentTestHello(t, s, own, sbx, "boot-a")
	const writers, each = 4, 15
	var wg sync.WaitGroup
	errs := make(chan error, writers*each)
	for w := range writers {
		wg.Go(func() {
			for i := range each {
				id := "w" + string(rune('a'+w)) + "-" + string(rune('a'+i))
				if _, _, err := s.InsertAgentEvent(ctx, own, sbx, &agentwire.SandboxEvent{ID: id, Type: agentwire.EventSteer}, time.Now()); err != nil {
					errs <- err
				}
			}
		})
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()

	var watermark int64
	seen := map[int64]bool{}
	for finished := false; ; {
		select {
		case <-done:
			finished = true
		default:
		}
		keys, upTo, more, err := s.AgentStreamChanges(ctx, own, sbx, watermark, db.AgentStreamScope{}, nil, 1000)
		if err != nil || more {
			t.Fatalf("changes = %v, more %v", err, more)
		}
		got := map[int64]bool{}
		for _, k := range keys {
			got[k.Rev] = true
		}
		for rev := watermark + 1; rev <= upTo; rev++ {
			if !got[rev] {
				t.Fatalf("a read up to revision %d lacks revision %d: a later commit was seen before it", upTo, rev)
			}
			seen[rev] = true
		}
		watermark = upTo
		if finished {
			break
		}
	}
	close(errs)
	for err := range errs {
		t.Fatalf("insert: %v", err)
	}
	if len(seen) != writers*each {
		t.Fatalf("saw %d revisions, want %d", len(seen), writers*each)
	}
	// Revisions and timestamps rise together: both are given under the
	// clock row's lock.
	events, _, err := s.AgentStreamEventsAfter(ctx, own, sbx, nil, db.AgentStreamScope{}, 1000)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i < len(events); i++ {
		if events[i].Rev <= events[i-1].Rev {
			t.Fatalf("event %s at ts %d has rev %d, after rev %d", events[i].ID, events[i].Timestamp, events[i].Rev, events[i-1].Rev)
		}
	}
}

// TestAgentStreamRevisionsOfOldWriters: a binary older than migration 00045
// writes events without a revision; the trigger gives one all the same, so a
// rolling deploy neither collides on the unique index nor drops a write, and
// a replacement takes a new revision.
func TestAgentStreamRevisionsOfOldWriters(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestSandbox(t, s, own)
	ctx := t.Context()
	for i, id := range []string{"old-1", "old-2"} {
		if _, err := s.Pool().Exec(ctx, `INSERT INTO agent_events (sandbox_id, id, owner_id, type, ts) VALUES ($1, $2, $3, 'steer', $4)`,
			sbx, id, own, 1_700_000_000_000+int64(i)); err != nil {
			t.Fatalf("old insert %s: %v", id, err)
		}
	}
	if _, err := s.Pool().Exec(ctx, `UPDATE agent_events SET data = '{"message":"again"}'::jsonb, updated_at = now() WHERE sandbox_id = $1 AND id = 'old-1'`, sbx); err != nil {
		t.Fatalf("old replace: %v", err)
	}
	keys, upTo, _, err := s.AgentStreamChanges(ctx, own, sbx, 0, db.AgentStreamScope{}, nil, 10)
	if err != nil || upTo != 3 || len(keys) != 2 || keys[0].ID != "old-2" || keys[0].Rev != 2 || keys[1].ID != "old-1" || keys[1].Rev != 3 {
		t.Fatalf("changes = %+v, %d, %v; want old-2 at 2, old-1 at 3", keys, upTo, err)
	}
}

// TestAgentStreamOrphanedReply: a reply being written when its agent server's
// boot ends is written final, with the text received so far, by the new boot's
// hello or by the lifecycle's interrupt of the boot's runs: it takes a new
// revision, no stream holds it any more, and a later delta of the old boot is
// refused. A reply of a run that goes on is left alone.
func TestAgentStreamOrphanedReply(t *testing.T) {
	for _, tc := range []string{"new boot", "interrupt of a boot", "interrupt of the running runs"} {
		t.Run(tc, func(t *testing.T) {
			s, own := agentTestStore(t)
			sbx := agentTestSandbox(t, s, own)
			ctx := t.Context()
			now := time.UnixMilli(1_700_000_000_000)
			agentTestHello(t, s, own, sbx, "boot-a")
			run := agentTestRunning(t, s, own, sbx, "boot-a", "", 1)
			conv := run.ConversationID
			open := agentTestResponse(t, "r1", conv, true, "")
			open.TaskID = run.ID
			delta := func(offset int64, text string) agentwire.Delta {
				return agentwire.Delta{EventID: "r1", MessageID: "r1", ConversationID: conv, PromptID: run.ID, Offset: offset, Text: text}
			}
			agentTestApply(t, s, own, sbx, "boot-a", now,
				agentTestItemEvent(2, open),
				agentTestItemDelta(3, delta(0, "Hel")),
				agentTestItemDelta(4, delta(3, "lo")))
			before, err := s.AgentStreamStartOf(ctx, own, sbx)
			if err != nil {
				t.Fatal(err)
			}
			if keys, err := s.AgentStreamStreaming(ctx, own, sbx, db.AgentStreamScope{}); err != nil || len(keys) != 1 {
				t.Fatalf("streaming before = %+v, %v", keys, err)
			}

			switch tc {
			case "new boot":
				agentTestHello(t, s, own, sbx, "boot-b")
			case "interrupt of a boot":
				if _, err := s.InterruptAgentRunsOfBoot(ctx, own, sbx, "boot-a", "the sandbox stopped"); err != nil {
					t.Fatal(err)
				}
			default:
				if _, err := s.InterruptRunningAgentRuns(ctx, own, sbx, "the sandbox stopped"); err != nil {
					t.Fatal(err)
				}
			}

			if keys, err := s.AgentStreamStreaming(ctx, own, sbx, db.AgentStreamScope{}); err != nil || len(keys) != 0 {
				t.Fatalf("streaming after = %+v, %v", keys, err)
			}
			keys, _, _, err := s.AgentStreamChanges(ctx, own, sbx, before.Rev, db.AgentStreamScope{}, nil, 10)
			if err != nil || !slices.Contains(agentStreamTestKeyIDs(keys), "r1") {
				t.Fatalf("changes after = %+v, %v; want r1", keys, err)
			}
			events, err := s.AgentStreamEventsByID(ctx, own, sbx, []string{"r1"}, db.AgentStreamScope{})
			if err != nil || len(events) != 1 || events[0].Streaming() {
				t.Fatalf("r1 = %+v, %v; want it final", events, err)
			}
			if got := agentTestContent(t, events[0].SandboxEvent); got != "Hello" {
				t.Fatalf("r1 content = %q, want the text received", got)
			}
			if texts, err := s.AgentStreamTexts(ctx, own, sbx, nil, db.AgentStreamScope{}); err != nil || len(texts) != 0 {
				t.Errorf("open texts after = %+v, %v", texts, err)
			}
			if tc == "new boot" {
				return
			}
			// A late delta of the old boot changes nothing.
			res := agentTestApply(t, s, own, sbx, "boot-a", now, agentTestItemDelta(5, delta(5, "!")))
			if got := agentTestIgnored(res); !slices.Equal(got, []string{db.AgentIgnoredNotStreaming}) {
				t.Errorf("late delta ignored = %v", got)
			}
		})
	}

	t.Run("a deleted sandbox", func(t *testing.T) {
		// Its deletion erases the reply and its text: nothing is rewritten
		// before, so that the records step finds what it erases.
		s, own := agentTestStore(t)
		sbx := agentTestSandbox(t, s, own)
		ctx := t.Context()
		agentTestHello(t, s, own, sbx, "boot-a")
		run := agentTestRunning(t, s, own, sbx, "boot-a", "", 1)
		open := agentTestResponse(t, "r1", run.ConversationID, true, "")
		open.TaskID = run.ID
		agentTestApply(t, s, own, sbx, "boot-a", time.UnixMilli(1_700_000_000_000),
			agentTestItemEvent(2, open),
			agentTestItemDelta(3, agentwire.Delta{EventID: "r1", MessageID: "r1", ConversationID: run.ConversationID, PromptID: run.ID, Text: "Hel"}))
		acceptDelete(t, s, own, sbx)
		if _, err := s.InterruptAgentRunsOfBoot(ctx, own, sbx, "", "the sandbox was deleted"); err != nil {
			t.Fatal(err)
		}
		if n := count(t, s, `SELECT count(*) FROM agent_texts WHERE sandbox_id = $1`, sbx); n != 1 {
			t.Fatalf("texts after the delete hook = %d, want 1", n)
		}
		if n := count(t, s, `SELECT count(*) FROM agent_events WHERE sandbox_id = $1 AND data ->> 'is_streaming' = 'true'`, sbx); n != 1 {
			t.Fatalf("streaming replies after the delete hook = %d, want 1", n)
		}
	})

	t.Run("a run that goes on", func(t *testing.T) {
		s, own := agentTestStore(t)
		sbx := agentTestSandbox(t, s, own)
		ctx := t.Context()
		agentTestHello(t, s, own, sbx, "boot-a")
		run := agentTestRunning(t, s, own, sbx, "boot-a", "", 1)
		open := agentTestResponse(t, "r1", run.ConversationID, true, "")
		open.TaskID = run.ID
		agentTestApply(t, s, own, sbx, "boot-a", time.UnixMilli(1_700_000_000_000), agentTestItemEvent(2, open))
		// The same boot says hello again (a reconnect), and another boot's
		// runs end.
		agentTestHello(t, s, own, sbx, "boot-a")
		if _, err := s.InterruptAgentRunsOfBoot(ctx, own, sbx, "boot-z", "the sandbox stopped"); err != nil {
			t.Fatal(err)
		}
		if keys, err := s.AgentStreamStreaming(ctx, own, sbx, db.AgentStreamScope{}); err != nil || len(keys) != 1 {
			t.Fatalf("streaming = %+v, %v; want r1 still", keys, err)
		}
	})
}

// TestAgentStreamMigrationClocks: migration 00045 numbers the events of each
// sandbox in cursor order and sets every clock to its sandbox's highest
// revision, a sandbox with events and no clock row included, so the next write
// takes the revision after it; it rolls back and forth.
func TestAgentStreamMigrationClocks(t *testing.T) {
	s, own := agentTestStore(t)
	withClock := agentTestSandbox(t, s, own)
	withoutClock := agentTestSandbox(t, s, own)
	ctx := t.Context()
	provider := phase1Provider(t, s)
	if _, err := provider.DownTo(ctx, 44); err != nil {
		t.Fatalf("down to 44: %v", err)
	}
	for _, sbx := range []string{withClock, withoutClock} {
		for i, id := range []string{"e1", "e2"} {
			if _, err := s.Pool().Exec(ctx, `
				INSERT INTO agent_events (sandbox_id, id, owner_id, type, ts) VALUES ($1, $2, $3, 'steer', $4)`,
				sbx, id, own, 1_700_000_000_000+int64(i)); err != nil {
				t.Fatalf("insert %s: %v", id, err)
			}
		}
	}
	if _, err := s.Pool().Exec(ctx, `
		INSERT INTO agent_event_clocks (sandbox_id, owner_id, last_event_ts) VALUES ($1, $2, 1700000000001)`,
		withClock, own); err != nil {
		t.Fatal(err)
	}
	if _, err := provider.Up(ctx); err != nil {
		t.Fatalf("up: %v", err)
	}
	for _, sbx := range []string{withClock, withoutClock} {
		var lastRev, lastTS int64
		if err := s.Pool().QueryRow(ctx,
			`SELECT last_rev, last_event_ts FROM agent_event_clocks WHERE sandbox_id = $1`, sbx).Scan(&lastRev, &lastTS); err != nil {
			t.Fatalf("clock of %s: %v", sbx, err)
		}
		if lastRev != 2 || lastTS != 1_700_000_000_001 {
			t.Errorf("clock of %s = rev %d ts %d, want rev 2 ts 1700000000001", sbx, lastRev, lastTS)
		}
		if _, err := s.Pool().Exec(ctx, `
			INSERT INTO agent_events (sandbox_id, id, owner_id, type, ts) VALUES ($1, 'e3', $2, 'steer', 1700000000002)`,
			sbx, own); err != nil {
			t.Fatalf("write after the migration in %s: %v", sbx, err)
		}
		var rev int64
		if err := s.Pool().QueryRow(ctx,
			`SELECT rev FROM agent_events WHERE sandbox_id = $1 AND id = 'e3'`, sbx).Scan(&rev); err != nil || rev != 3 {
			t.Errorf("rev of the next write in %s = %d, %v; want 3", sbx, rev, err)
		}
	}
	if _, err := provider.DownTo(ctx, 44); err != nil {
		t.Fatalf("populated down to 44: %v", err)
	}
	if _, err := provider.Up(ctx); err != nil {
		t.Fatalf("up again: %v", err)
	}
}
