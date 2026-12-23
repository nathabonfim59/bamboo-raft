package db_test

// Real-Postgres tests of the agent retention jobs (agent_retention.go,
// migration 00047): the sweep of tool results over 1024 bytes after the
// retention period without a new event, and the erasure of the agent rows of a
// sandbox whose stored data expired. Gated by BBRAFT_TEST_DATABASE_URL.
// Helpers carry the agentRetTest prefix. Event content is never printed.

import (
	"encoding/json/v2"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

const agentRetTestAge = 7 * 24 * time.Hour

// agentRetTestTools is a response event with one tool call whose result
// content is content.
func agentRetTestTools(t *testing.T, id, content string) agentwire.SandboxEvent {
	t.Helper()
	tool := map[string]any{
		"use":    map[string]any{"id": "call_1", "type": "tool_use", "name": "Bash", "input": map[string]any{"command": "ls"}},
		"result": map[string]any{"type": "tool_result", "tool_use_id": "call_1", "is_error": false, "content": content},
	}
	return agentwire.SandboxEvent{
		ID: id, Type: agentwire.EventResponse,
		Data: agentTestData(t, map[string]any{"content": "", "tools": []any{tool}}),
	}
}

// agentRetTestResult reads the first tool's result content of an event, and the
// event's ts and rev.
func agentRetTestResult(t *testing.T, s *db.Store, sbx, id string) (content string, ts, rev int64) {
	t.Helper()
	var raw []byte
	err := s.Pool().QueryRow(t.Context(), `
		SELECT data->'tools'->0->'result'->'content', ts, rev FROM agent_events
		WHERE sandbox_id = $1 AND id = $2`, sbx, id).Scan(&raw, &ts, &rev)
	if err != nil {
		t.Fatalf("read event %s: %v", id, err)
	}
	if err := json.Unmarshal(raw, &content); err != nil {
		t.Fatalf("decode content of %s: %v", id, err)
	}
	return content, ts, rev
}

// agentRetTestLast is the sandbox's newest event ts (the clock): events written
// at one time get that time, then one millisecond more each, so a sweep that
// must reach them is given its Now from here.
func agentRetTestLast(t *testing.T, s *db.Store, sbx string) time.Time {
	t.Helper()
	return time.UnixMilli(count(t, s, `SELECT last_event_ts FROM agent_event_clocks WHERE sandbox_id = $1`, sbx))
}

// agentRetTestSandbox gives a sandbox its runner (a hello).
func agentRetTestSandbox(t *testing.T) (*db.Store, uuid.UUID, string) {
	t.Helper()
	s, own := agentTestStore(t)
	sbx := agentTestSandbox(t, s, own)
	agentTestHello(t, s, own, sbx, "boot-a")
	return s, own, sbx
}

// TestAgentSweepToolResults: only a result over 1024 bytes (its jsonb text) is
// replaced, by the marker; the event keeps its id, ts and the rest of its
// data; it takes a new revision; the second pass changes nothing.
func TestAgentSweepToolResults(t *testing.T) {
	s, own, sbx := agentRetTestSandbox(t)
	base := time.UnixMilli(1_700_000_000_000)
	agentTestApply(t, s, own, sbx, "boot-a", base, agentTestItemEvent(1, agentRetTestTools(t, "probe", "")))
	var overhead int
	if err := s.Pool().QueryRow(t.Context(), `
		SELECT octet_length((data->'tools'->0->'result')::text) FROM agent_events WHERE sandbox_id = $1 AND id = 'probe'`,
		sbx).Scan(&overhead); err != nil {
		t.Fatal(err)
	}
	atEdge := strings.Repeat("x", db.AgentToolResultMaxBytes-overhead)
	over := atEdge + "x"
	agentTestApply(t, s, own, sbx, "boot-a", base,
		agentTestItemEvent(2, agentRetTestTools(t, "edge", atEdge)),
		agentTestItemEvent(3, agentRetTestTools(t, "over", over)))
	_, tsOver, revOver := agentRetTestResult(t, s, sbx, "over")
	_, _, revEdge := agentRetTestResult(t, s, sbx, "edge")

	last := agentRetTestLast(t, s, sbx)
	res, err := s.SweepAgentToolResults(t.Context(), db.AgentSweepParams{Now: last.Add(agentRetTestAge), Age: agentRetTestAge})
	if err != nil || res.Events != 1 || res.Sandboxes != 1 || res.More {
		t.Fatalf("sweep = %+v, %v; want one event, one sandbox", res, err)
	}
	if got, ts, rev := agentRetTestResult(t, s, sbx, "over"); got != db.AgentToolResultMarker || ts != tsOver || rev <= revOver {
		t.Errorf("over: content is the marker %v, ts kept %v, rev moved %v",
			got == db.AgentToolResultMarker, ts == tsOver, rev > revOver)
	}
	if got, _, rev := agentRetTestResult(t, s, sbx, "edge"); got != atEdge || rev != revEdge {
		t.Errorf("edge: kept %v, rev unchanged %v", got == atEdge, rev == revEdge)
	}
	var name, kept string
	if err := s.Pool().QueryRow(t.Context(), `
		SELECT data->'tools'->0->'use'->>'name', data->'tools'->0->'result'->>'tool_use_id'
		FROM agent_events WHERE sandbox_id = $1 AND id = 'over'`, sbx).Scan(&name, &kept); err != nil || name != "Bash" || kept != "call_1" {
		t.Errorf("tool call fields after the sweep: %q, %q, %v", name, kept, err)
	}

	// The stream announces it: the changed event is listed after its old revision.
	keys, _, _, err := s.AgentStreamChanges(t.Context(), own, sbx, revOver, db.AgentStreamScope{}, nil, 10)
	if err != nil || len(keys) != 1 || keys[0].ID != "over" {
		t.Errorf("stream changes after the old revision = %v, %v; want over", agentStreamTestKeyIDs(keys), err)
	}

	_, _, revAfter := agentRetTestResult(t, s, sbx, "over")
	res, err = s.SweepAgentToolResults(t.Context(), db.AgentSweepParams{Now: last.Add(2 * agentRetTestAge), Age: agentRetTestAge})
	if err != nil || res.Events != 0 {
		t.Fatalf("second sweep = %+v, %v; want nothing", res, err)
	}
	if _, _, rev := agentRetTestResult(t, s, sbx, "over"); rev != revAfter {
		t.Error("the second sweep took a new revision")
	}
	if n := count(t, s, `SELECT count(*) FROM agent_events WHERE sandbox_id = $1 AND id = 'over' AND updated_at > created_at`, sbx); n != 1 {
		t.Error("the sweep did not set updated_at")
	}
}

// TestAgentSweepActivityEdge: a sandbox is swept when its newest new event is
// at least the retention old, not a millisecond before; a new event makes it a
// candidate again later, and a replacement of an old event is not activity.
func TestAgentSweepActivityEdge(t *testing.T) {
	s, own, sbx := agentRetTestSandbox(t)
	base := time.UnixMilli(1_700_000_000_000)
	big := strings.Repeat("y", 4000)
	agentTestApply(t, s, own, sbx, "boot-a", base, agentTestItemEvent(1, agentRetTestTools(t, "a", big)))
	sweep := func(now time.Time) db.AgentSweepResult {
		t.Helper()
		res, err := s.SweepAgentToolResults(t.Context(), db.AgentSweepParams{Now: now, Age: agentRetTestAge})
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	if res := sweep(base.Add(agentRetTestAge - time.Millisecond)); res.Events != 0 {
		t.Fatalf("a millisecond early: %+v", res)
	}
	if got, _, _ := agentRetTestResult(t, s, sbx, "a"); got != big {
		t.Fatal("the result changed before its time")
	}

	// A replacement of an old event does not move the activity.
	agentTestApply(t, s, own, sbx, "boot-a", base.Add(3*24*time.Hour), agentTestItemEvent(2, agentRetTestTools(t, "a", big+"z")))
	if res := sweep(base.Add(agentRetTestAge)); res.Events != 1 {
		t.Fatalf("at the edge: %+v, want the event swept", res)
	}

	// A new event 8 days in: the sandbox is a candidate again 7 days later.
	later := base.Add(8 * 24 * time.Hour)
	agentTestApply(t, s, own, sbx, "boot-a", later, agentTestItemEvent(3, agentRetTestTools(t, "b", big)))
	if res := sweep(later.Add(agentRetTestAge - time.Millisecond)); res.Events != 0 {
		t.Fatalf("new event, a millisecond early: %+v", res)
	}
	if res := sweep(later.Add(agentRetTestAge)); res.Events != 1 {
		t.Fatalf("new event, at the edge: %+v", res)
	}
	if got, _, _ := agentRetTestResult(t, s, sbx, "b"); got != db.AgentToolResultMarker {
		t.Error("the new event's result was not replaced")
	}
}

// TestAgentSweepSkipsQueuedPrompt: a prompt queued or running keeps the
// sandbox out of the sweep until it ends.
func TestAgentSweepSkipsQueuedPrompt(t *testing.T) {
	s, own, sbx := agentRetTestSandbox(t)
	base := time.UnixMilli(1_700_000_000_000)
	big := strings.Repeat("y", 4000)
	agentTestApply(t, s, own, sbx, "boot-a", base, agentTestItemEvent(1, agentRetTestTools(t, "a", big)))
	q := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) { in.NewConversation = true })
	p := db.AgentSweepParams{Now: base.Add(agentRetTestAge), Age: agentRetTestAge}
	if res, err := s.SweepAgentToolResults(t.Context(), p); err != nil || res.Events != 0 {
		t.Fatalf("sweep with a queued prompt = %+v, %v", res, err)
	}
	if got, _, _ := agentRetTestResult(t, s, sbx, "a"); got != big {
		t.Fatal("a result was replaced while a prompt was queued")
	}
	if _, err := s.Pool().Exec(t.Context(), `UPDATE prompt_runs SET status = 'finished' WHERE id = $1`, q.Run.ID); err != nil {
		t.Fatal(err)
	}
	if res, err := s.SweepAgentToolResults(t.Context(), p); err != nil || res.Events != 1 {
		t.Fatalf("sweep after the prompt ended = %+v, %v", res, err)
	}
}

// agentRetTestBlocked waits until n sessions wait for a lock.
func agentRetTestBlocked(t *testing.T, s *db.Store, n int64) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for count(t, s, `SELECT count(*) FROM pg_stat_activity
		WHERE datname = current_database() AND wait_event_type = 'Lock'`) < n {
		if time.Now().After(deadline) {
			t.Fatalf("fewer than %d sessions waiting for a lock", n)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// agentRetTestWaiterOf waits until exactly one session of the database waits
// on the transaction of backend pid (a row lock held by it) and returns that
// session's pid.
func agentRetTestWaiterOf(t *testing.T, s *db.Store, pid int64) int64 {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		var waiters []int64
		rows, err := s.Pool().Query(t.Context(), `SELECT pid::bigint FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock' AND $1::int = ANY(pg_blocking_pids(pid))`, pid)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var w int64
			if err := rows.Scan(&w); err != nil {
				t.Fatal(err)
			}
			waiters = append(waiters, w)
		}
		rows.Close()
		if len(waiters) == 1 {
			return waiters[0]
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d sessions wait on backend %d, want 1", len(waiters), pid)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestAgentSweepBatchesAndConcurrentWrite: more events than a batch are swept
// over several transactions, and an event the agent server writes between two
// batches is never lost or swept: it makes the sandbox active again, so the
// sweep stops there, and it is swept once it is old itself. The write is queued
// behind the sweep's first batch on the clock row's lock. How many batches the
// sweep gets in before the write wakes is not promised (a batch that starts at
// once can overtake the woken write, and it is right to: the sandbox had no
// newer activity then), so the test proves the rule, not a count: the sweep
// replaces whole batches, at least the first one, never the write's event, and
// once the write has committed it stops (a second run with the same time
// replaces nothing, and so no batch after the write could have).
func TestAgentSweepBatchesAndConcurrentWrite(t *testing.T) {
	s, own, sbx := agentRetTestSandbox(t)
	base := time.UnixMilli(1_700_000_000_000)
	big := strings.Repeat("y", 3000)
	const n, batch = 25, 4
	var items []agentwire.Item
	for i := range n {
		items = append(items, agentTestItemEvent(uint64(i+1), agentRetTestTools(t, "old-"+string(rune('a'+i)), big)))
	}
	agentTestApply(t, s, own, sbx, "boot-a", base, items...)
	oldLast := agentRetTestLast(t, s, sbx)
	fresh := oldLast.Add(agentRetTestAge + time.Hour)

	// Hold the clock row so that both queue behind it, the sweep first.
	hold, err := s.Pool().Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Rollback(t.Context()) //nolint:errcheck // after the commit below it is a no-op
	if _, err := hold.Exec(t.Context(), `SELECT 1 FROM agent_event_clocks WHERE sandbox_id = $1 FOR UPDATE`, sbx); err != nil {
		t.Fatal(err)
	}
	var holdPID int64
	if err := hold.QueryRow(t.Context(), `SELECT pg_backend_pid()`).Scan(&holdPID); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var res db.AgentSweepResult
	var sweepErr, applyErr error
	wg.Go(func() {
		res, sweepErr = s.SweepAgentToolResults(t.Context(), db.AgentSweepParams{
			Now: oldLast.Add(agentRetTestAge), Age: agentRetTestAge, Batch: batch})
	})
	// The session that waits on the held row is the sweep's: nothing else runs.
	sweepPID := agentRetTestWaiterOf(t, s, holdPID)
	wg.Go(func() {
		ev := agentRetTestTools(t, "fresh", big)
		_, applyErr = s.ApplyAgentEvents(t.Context(), own, sbx, &agentwire.EventsRequest{
			BootID: "boot-a", Items: []agentwire.Item{agentTestItemEvent(100, ev)}}, fresh)
	})
	// The write queues for the row behind the sweep, which holds the row's
	// tuple lock while it waits: a session that waits on the sweep's backend is
	// the write, and it is behind the sweep's first batch for sure.
	agentRetTestWaiterOf(t, s, sweepPID)
	if err := hold.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if sweepErr != nil || applyErr != nil {
		t.Fatalf("sweep: %v, write: %v", sweepErr, applyErr)
	}
	if res.Events < batch || (res.Events%batch != 0 && res.Events != n) || res.More {
		t.Fatalf("the sweep replaced %d events (more: %v), want whole batches of %d (the last one may be short), the first at least", res.Events, res.More, batch)
	}
	if got, _, _ := agentRetTestResult(t, s, sbx, "fresh"); got != big {
		t.Error("the event written between two batches was changed")
	}
	if left := count(t, s, `SELECT count(*) FROM agent_events WHERE sandbox_id = $1 AND id <> 'fresh'
		AND octet_length((data->'tools'->0->'result')::text) > $2`, sbx, db.AgentToolResultMaxBytes); left != int64(n-res.Events) {
		t.Errorf("%d old results over 1 KB are left, want %d", left, n-res.Events)
	}
	first := res.Events
	// The write has committed: the clock is past the sweep's cutoff, so the
	// same run again finds nothing to do.
	again, err := s.SweepAgentToolResults(t.Context(), db.AgentSweepParams{
		Now: oldLast.Add(agentRetTestAge), Age: agentRetTestAge, Batch: batch})
	if err != nil || again.Events != 0 || again.More {
		t.Fatalf("a sweep after the write = %+v, %v; want nothing replaced", again, err)
	}

	// Once the new event is old, the rest goes, over several batches, and the
	// new event with it.
	res, err = s.SweepAgentToolResults(t.Context(), db.AgentSweepParams{
		Now: agentRetTestLast(t, s, sbx).Add(agentRetTestAge), Age: agentRetTestAge, Batch: batch})
	if err != nil || res.More || res.Events != n-first+1 {
		t.Fatalf("sweep alone = %+v, %v; want %d events", res, err, n-first+1)
	}
	if left := count(t, s, `SELECT count(*) FROM agent_events WHERE sandbox_id = $1
		AND octet_length((data->'tools'->0->'result')::text) > $2`, sbx, db.AgentToolResultMaxBytes); left != 0 {
		t.Errorf("%d results over 1 KB are left", left)
	}
}

// TestAgentSweepBound: a run with a bound stops with More set and the next run
// finishes.
func TestAgentSweepBound(t *testing.T) {
	s, own, sbx := agentRetTestSandbox(t)
	base := time.UnixMilli(1_700_000_000_000)
	big := strings.Repeat("y", 3000)
	var items []agentwire.Item
	for i := range 6 {
		items = append(items, agentTestItemEvent(uint64(i+1), agentRetTestTools(t, "e"+string(rune('a'+i)), big)))
	}
	agentTestApply(t, s, own, sbx, "boot-a", base, items...)
	p := db.AgentSweepParams{Now: agentRetTestLast(t, s, sbx).Add(agentRetTestAge), Age: agentRetTestAge, Batch: 2, MaxBatches: 2}
	res, err := s.SweepAgentToolResults(t.Context(), p)
	if err != nil || !res.More || res.Events != 4 {
		t.Fatalf("bounded sweep = %+v, %v; want 4 events and More", res, err)
	}
	p.MaxBatches = 0
	if res, err = s.SweepAgentToolResults(t.Context(), p); err != nil || res.More || res.Events != 2 {
		t.Fatalf("resumed sweep = %+v, %v; want the last 2", res, err)
	}
}

// TestAgentEraseExpiredData: the agent rows of a sandbox whose stored data
// expired are erased in batches of one table, resumed by the next run; a live
// sandbox and a sandbox whose data has not expired keep theirs.
func TestAgentEraseExpiredData(t *testing.T) {
	s, own := agentTestStore(t)
	expired := agentTestSandbox(t, s, own)
	live := agentTestSandbox(t, s, own)
	agentTestSeed(t, s, own, expired)
	agentTestSeed(t, s, own, live)
	var items []agentwire.Item
	for i := range 250 {
		items = append(items, agentTestItemEvent(uint64(10+i), agentTestSteerEvent("s"+uuid.NewV7().String())))
	}
	agentTestApply(t, s, own, expired, "boot-a", time.Now(), items...)
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET data_expired_at = now() WHERE id = $1`, expired); err != nil {
		t.Fatal(err)
	}
	rows := func(sbx string) int64 {
		var n int64
		for _, table := range agentTables[1:] { // not the account settings
			n += count(t, s, `SELECT count(*) FROM `+table+` WHERE sandbox_id = $1`, sbx)
		}
		return n
	}
	liveRows := rows(live)
	if rows(expired) < 250 || liveRows == 0 {
		t.Fatalf("fixture: %d expired rows, %d live rows", rows(expired), liveRows)
	}

	// A run that stops after two batches (a crash is the same): the open texts
	// and every event go, the small tables are left for the next run.
	res, err := s.EraseExpiredAgentData(t.Context(), 1000, 2)
	if err != nil || !res.More || res.Rows == 0 {
		t.Fatalf("bounded erase = %+v, %v; want some rows and More", res, err)
	}
	if n := count(t, s, `SELECT count(*) FROM agent_events WHERE sandbox_id = $1`, expired); n != 0 {
		t.Fatalf("%d events are left after the batch that takes them", n)
	}
	if left := rows(expired); left == 0 {
		t.Fatal("everything went in two batches")
	}
	res, err = s.EraseExpiredAgentData(t.Context(), 1000, 0)
	if err != nil || res.More || res.Sandboxes != 1 {
		t.Fatalf("resumed erase = %+v, %v", res, err)
	}
	if left := rows(expired); left != 0 {
		t.Errorf("%d agent rows of the expired sandbox are left", left)
	}
	if got := rows(live); got != liveRows {
		t.Errorf("the live sandbox has %d agent rows, had %d", got, liveRows)
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE id = $1 AND deleted_at IS NULL`, expired); n != 1 {
		t.Error("the sandbox row itself must stay")
	}
	if res, err = s.EraseExpiredAgentData(t.Context(), 100, 0); err != nil || res.Rows != 0 {
		t.Errorf("third erase = %+v, %v; want nothing", res, err)
	}
}

// TestAgentEraseLeavesDeletedSandbox: a sandbox deleted while the job waits for
// its row, between two batches, is no longer the job's: it erases nothing more
// and leaves the rows to the deletion's records step (it would deadlock with it
// otherwise).
func TestAgentEraseLeavesDeletedSandbox(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestSandbox(t, s, own)
	agentTestSeed(t, s, own, sbx)
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET data_expired_at = now() WHERE id = $1`, sbx); err != nil {
		t.Fatal(err)
	}
	rows := func() int64 {
		return count(t, s, `SELECT (SELECT count(*) FROM agent_events WHERE sandbox_id = $1)
			+ (SELECT count(*) FROM agent_texts WHERE sandbox_id = $1)
			+ (SELECT count(*) FROM prompt_runs WHERE sandbox_id = $1)`, sbx)
	}
	before := rows()

	// The deletion holds the sandbox row; the job's batch waits for it.
	del, err := s.Pool().Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer del.Rollback(t.Context()) //nolint:errcheck // after the commit below it is a no-op
	if _, err := del.Exec(t.Context(), `UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, sbx); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var res db.AgentEraseResult
	var eraseErr error
	wg.Go(func() { res, eraseErr = s.EraseExpiredAgentData(t.Context(), 1000, 0) })
	agentRetTestBlocked(t, s, 1)
	if err := del.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if eraseErr != nil || res.Rows != 0 || res.Sandboxes != 0 {
		t.Fatalf("erase of a sandbox deleted meanwhile = %+v, %v; want nothing", res, eraseErr)
	}
	if after := rows(); after != before {
		t.Errorf("agent rows %d -> %d: the job erased a deleted sandbox", before, after)
	}
}
