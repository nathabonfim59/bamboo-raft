package db_test

// Regression tests of the review of the agent store: the boot a running run
// takes, the end a restart-interrupted run may still be corrected to, the
// sandbox row lock every writer takes first, seqs the database cannot hold, and
// a prompt event that does not fit. Gated by BBRAFT_TEST_DATABASE_URL.

import (
	"context"
	"encoding/json/v2"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TestAgentRunningTakesBoot: a run that went running before its delivery was
// recorded belongs to the boot that ran it, so the next boot interrupts it and
// closes its command instead of sending the prompt a second time.
func TestAgentRunningTakesBoot(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestSandbox(t, s, own)
	ctx := t.Context()
	agentTestHello(t, s, own, sbx, "boot-a")
	q := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) { in.NewConversation = true })
	id := q.Run.ID

	// The agent server runs it and reports before the dispatcher's mark commits.
	agentTestApply(t, s, own, sbx, "boot-a", time.Now(),
		agentTestItemRun(1, agentwire.RunUpdate{PromptID: id, Status: agentwire.PromptRunning}))
	r, err := s.AgentPromptRunOf(ctx, own, sbx, id)
	if err != nil || r.Status != agentwire.PromptRunning || r.BootID != "boot-a" {
		t.Fatalf("running run: status %s boot %q %v", r.Status, r.BootID, err)
	}
	if st := agentTestCommandState(t, s, own, sbx, id); st != db.AgentCommandPending {
		t.Fatalf("command of a running run whose delivery is not recorded: %s", st)
	}

	hello := agentTestHello(t, s, own, sbx, "boot-b")
	if len(hello.InterruptedRuns) != 1 || hello.InterruptedRuns[0].PromptID != id || hello.InterruptedRuns[0].From != agentwire.PromptRunning {
		t.Fatalf("interrupted by the new boot: %+v", hello.InterruptedRuns)
	}
	if st := agentTestCommandState(t, s, own, sbx, id); st != db.AgentCommandDone {
		t.Fatalf("command after the new boot: %s", st)
	}
	if pending, err := s.PendingAgentCommands(ctx, own, sbx, 10); err != nil || len(pending) != 0 {
		t.Fatalf("the prompt would be sent again: %d pending %v", len(pending), err)
	}

	// The late mark of the old boot closes nothing more: the run has its end.
	change, err := s.MarkAgentCommandDelivered(ctx, own, sbx, id, "boot-a", nil)
	if !errors.Is(err, db.ErrConflict) || change != nil {
		t.Fatalf("late delivery of an interrupted run: %+v %v", change, err)
	}
	if st := agentTestCommandState(t, s, own, sbx, id); st != db.AgentCommandDone {
		t.Fatalf("command after the late delivery: %s", st)
	}
}

// TestAgentLateDeliveryDone: a delivery recorded after the boot changed closes
// the command as done when its run is no longer queued.
func TestAgentLateDeliveryDone(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestSandbox(t, s, own)
	ctx := t.Context()
	agentTestHello(t, s, own, sbx, "boot-a")
	q := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) { in.NewConversation = true })
	id := q.Run.ID
	// Ended in the old boot; the dispatcher's mark and the next hello come after.
	agentTestApply(t, s, own, sbx, "boot-a", time.Now(),
		agentTestItemRun(1, agentwire.RunUpdate{PromptID: id, Status: agentwire.PromptFailed, Error: "no login"}))
	// The run's end already closed its command; build the open case by hand: a
	// pending command of a run that is not queued.
	if _, err := s.Pool().Exec(ctx, `UPDATE agent_commands SET state = 'pending' WHERE sandbox_id = $1 AND id = $2`, sbx, id); err != nil {
		t.Fatal(err)
	}
	agentTestHello(t, s, own, sbx, "boot-b")
	change, err := s.MarkAgentCommandDelivered(ctx, own, sbx, id, "boot-a", nil)
	if !errors.Is(err, db.ErrConflict) || change != nil {
		t.Fatalf("late delivery: %+v %v", change, err)
	}
	if st := agentTestCommandState(t, s, own, sbx, id); st != db.AgentCommandDone {
		t.Fatalf("command of a run that ended: %s", st)
	}
	if st := agentTestRunStatus(t, s, own, sbx, id); st != agentwire.PromptFailed {
		t.Fatalf("the late delivery changed the run: %s", st)
	}
}

// agentTestRunning queues a prompt in conv (a new conversation when empty),
// marks it delivered in boot and reports it running as outbox item seq.
func agentTestRunning(t *testing.T, s *db.Store, own uuid.UUID, sbx, boot, conv string, seq uint64) db.AgentPromptRun {
	t.Helper()
	q := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) {
		in.ConversationID, in.NewConversation = conv, conv == ""
	})
	if _, err := s.MarkAgentCommandDelivered(t.Context(), own, sbx, q.Run.ID, boot, nil); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	agentTestApply(t, s, own, sbx, boot, time.Now(),
		agentTestItemRun(seq, agentwire.RunUpdate{PromptID: q.Run.ID, Status: agentwire.PromptRunning}))
	return q.Run
}

// TestAgentRestartCorrection: the outbox outlives a restart of the agent
// server. A run the restart interrupted may still be moved to the end the old
// boot reached, by an item of the old boot (seq up to the new hello's
// outbox.lastSeq) saying finished or failed, once; no other run and no other
// item can.
func TestAgentRestartCorrection(t *testing.T) {
	ctx := t.Context()

	t.Run("finished in the old boot", func(t *testing.T) {
		s, own := agentTestStore(t)
		sbx := agentTestSandbox(t, s, own)
		agentTestHello(t, s, own, sbx, "boot-a")
		p1 := agentTestRunning(t, s, own, sbx, "boot-a", "", 1)
		p2 := agentTestRunning(t, s, own, sbx, "boot-a", p1.ConversationID, 2)

		// The old boot's outbox holds seqs 3 (p1 finished); 1 and 2 were applied.
		hello := agentTestHelloOutbox(t, s, own, sbx, "boot-b", agentwire.OutboxRange{FirstSeq: 3, LastSeq: 3})
		if len(hello.InterruptedRuns) != 2 {
			t.Fatalf("interrupted %d runs, want 2", len(hello.InterruptedRuns))
		}
		res := agentTestApply(t, s, own, sbx, "boot-b", time.Now(),
			agentTestItemRun(3, agentwire.RunUpdate{PromptID: p1.ID, Status: agentwire.PromptFinished, Model: "m-real"}),
			// A new boot's item: its seq is past what the old boot held.
			agentTestItemRun(4, agentwire.RunUpdate{PromptID: p2.ID, Status: agentwire.PromptFinished}))
		if got := agentTestIgnored(res); !slices.Equal(got, []string{db.AgentIgnoredIllegalMove}) {
			t.Fatalf("ignored %v", got)
		}
		if len(res.Runs) != 1 || res.Runs[0].PromptID != p1.ID || res.Runs[0].From != agentwire.PromptInterrupted ||
			res.Runs[0].To != agentwire.PromptFinished || !res.Runs[0].Ended() {
			t.Fatalf("changes: %+v", res.Runs)
		}
		r1, err := s.AgentPromptRunOf(ctx, own, sbx, p1.ID)
		if err != nil || r1.Status != agentwire.PromptFinished || r1.Error != "" || r1.Model != "m-real" || r1.EndedAt == nil {
			t.Fatalf("corrected run: %+v %v", r1, err)
		}
		r2, err := s.AgentPromptRunOf(ctx, own, sbx, p2.ID)
		if err != nil || r2.Status != agentwire.PromptInterrupted || r2.Error != db.AgentErrRestarted {
			t.Fatalf("run past the old outbox: %+v %v", r2, err)
		}
		// Once: the run is final now.
		res = agentTestApply(t, s, own, sbx, "boot-b", time.Now(),
			agentTestItemRun(5, agentwire.RunUpdate{PromptID: p1.ID, Status: agentwire.PromptFailed, Error: "again"}))
		if got := agentTestIgnored(res); !slices.Equal(got, []string{db.AgentIgnoredIllegalMove}) {
			t.Fatalf("a second correction: %v", got)
		}
		if st := agentTestRunStatus(t, s, own, sbx, p1.ID); st != agentwire.PromptFinished {
			t.Fatalf("after a second correction: %s", st)
		}
	})

	t.Run("failed in the old boot", func(t *testing.T) {
		s, own := agentTestStore(t)
		sbx := agentTestSandbox(t, s, own)
		agentTestHello(t, s, own, sbx, "boot-a")
		p := agentTestRunning(t, s, own, sbx, "boot-a", "", 1)
		agentTestHelloOutbox(t, s, own, sbx, "boot-b", agentwire.OutboxRange{FirstSeq: 2, LastSeq: 2})
		agentTestApply(t, s, own, sbx, "boot-b", time.Now(),
			agentTestItemRun(2, agentwire.RunUpdate{PromptID: p.ID, Status: agentwire.PromptFailed, Error: "model error"}))
		r, err := s.AgentPromptRunOf(ctx, own, sbx, p.ID)
		if err != nil || r.Status != agentwire.PromptFailed || r.Error != "model error" {
			t.Fatalf("corrected to failed: %+v %v", r, err)
		}
	})

	t.Run("only an end corrects", func(t *testing.T) {
		s, own := agentTestStore(t)
		sbx := agentTestSandbox(t, s, own)
		agentTestHello(t, s, own, sbx, "boot-a")
		p := agentTestRunning(t, s, own, sbx, "boot-a", "", 1)
		agentTestHelloOutbox(t, s, own, sbx, "boot-b", agentwire.OutboxRange{FirstSeq: 2, LastSeq: 3})
		res := agentTestApply(t, s, own, sbx, "boot-b", time.Now(),
			agentTestItemRun(2, agentwire.RunUpdate{PromptID: p.ID, Status: agentwire.PromptRunning}),
			agentTestItemRun(3, agentwire.RunUpdate{PromptID: p.ID, Status: agentwire.PromptInterrupted}))
		if got := agentTestIgnored(res); !slices.Equal(got, []string{db.AgentIgnoredIllegalMove, db.AgentIgnoredIllegalMove}) {
			t.Fatalf("ignored %v", got)
		}
		if st := agentTestRunStatus(t, s, own, sbx, p.ID); st != agentwire.PromptInterrupted {
			t.Fatalf("run: %s", st)
		}
	})

	t.Run("a stop is not a restart", func(t *testing.T) {
		s, own := agentTestStore(t)
		sbx := agentTestSandbox(t, s, own)
		agentTestHello(t, s, own, sbx, "boot-a")
		p := agentTestRunning(t, s, own, sbx, "boot-a", "", 1)
		if changes, err := s.InterruptRunningAgentRuns(ctx, own, sbx, "sandbox stopped"); err != nil || len(changes) != 1 {
			t.Fatalf("stop hook: %+v %v", changes, err)
		}
		res := agentTestApply(t, s, own, sbx, "boot-a", time.Now(),
			agentTestItemRun(2, agentwire.RunUpdate{PromptID: p.ID, Status: agentwire.PromptFinished}))
		if got := agentTestIgnored(res); !slices.Equal(got, []string{db.AgentIgnoredIllegalMove}) {
			t.Fatalf("ignored %v", got)
		}
		if r, _ := s.AgentPromptRunOf(ctx, own, sbx, p.ID); r.Status != agentwire.PromptInterrupted || r.Error != "sandbox stopped" {
			t.Fatalf("run after a stop: %+v", r)
		}
	})

	t.Run("a delivery recorded late", func(t *testing.T) {
		s, own := agentTestStore(t)
		sbx := agentTestSandbox(t, s, own)
		agentTestHello(t, s, own, sbx, "boot-a")
		q := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) { in.NewConversation = true })
		// The old boot took it and ran it (seq 1 running, 2 finished, still in
		// its outbox) while the dispatcher's mark waited.
		agentTestHelloOutbox(t, s, own, sbx, "boot-b", agentwire.OutboxRange{FirstSeq: 1, LastSeq: 2})
		change, err := s.MarkAgentCommandDelivered(ctx, own, sbx, q.Run.ID, "boot-a", nil)
		if !errors.Is(err, db.ErrConflict) || change == nil || change.To != agentwire.PromptInterrupted {
			t.Fatalf("late delivery: %+v %v", change, err)
		}
		res := agentTestApply(t, s, own, sbx, "boot-b", time.Now(),
			agentTestItemRun(1, agentwire.RunUpdate{PromptID: q.Run.ID, Status: agentwire.PromptRunning}),
			agentTestItemRun(2, agentwire.RunUpdate{PromptID: q.Run.ID, Status: agentwire.PromptFinished}))
		if got := agentTestIgnored(res); !slices.Equal(got, []string{db.AgentIgnoredIllegalMove}) {
			t.Fatalf("ignored %v", got)
		}
		if st := agentTestRunStatus(t, s, own, sbx, q.Run.ID); st != agentwire.PromptFinished {
			t.Fatalf("run the old boot finished: %s", st)
		}
		if st := agentTestCommandState(t, s, own, sbx, q.Run.ID); st != db.AgentCommandFailed {
			t.Fatalf("command: %s", st)
		}
	})
}

// agentTestHold takes the sandbox row FOR UPDATE in a transaction of its own,
// starts write in a goroutine, waits until the database says it waits for a
// lock, then ends the transaction (deleting the sandbox when del) and returns
// what write returned. It fails when write finishes before the lock is released.
func agentTestHold(t *testing.T, s *db.Store, sbx string, del bool, write func(ctx context.Context) error) error {
	t.Helper()
	ctx := t.Context()
	tx, err := s.Pool().Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx)) //nolint:errcheck // a no-op after the commit
	if _, err := tx.Exec(ctx, `SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE`, sbx); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- write(ctx) }()
	deadline := time.Now().Add(10 * time.Second)
	for count(t, s, `SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'`) == 0 {
		select {
		case err := <-done:
			t.Fatalf("the writer did not wait for the sandbox row lock (returned %v)", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("the writer never waited for a lock")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if del {
		if _, err := tx.Exec(ctx, `UPDATE sandboxes SET deleted_at = now(), updated_at = now() WHERE id = $1`, sbx); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("the writer did not finish after the lock was released")
		return nil
	}
}

// TestAgentWritersLockSandboxFirst: every writer of agent state takes the
// sandbox row before its own rows, like the stored command output, so a
// deletion committed while it waited leaves no agent row behind (the writer
// answers not found), and the writers that must work on a sandbox being deleted
// wait for the lock and then do their work.
func TestAgentWritersLockSandboxFirst(t *testing.T) {
	agentRows := `SELECT (SELECT count(*) FROM agent_events WHERE sandbox_id = $1)
		+ (SELECT count(*) FROM agent_commands WHERE sandbox_id = $1)
		+ (SELECT count(*) FROM prompt_runs WHERE sandbox_id = $1)`
	type fixture struct {
		sbx, conv string
		own       uuid.UUID
		s         *db.Store
	}
	steer := agentwire.SandboxEvent{ID: "e1", Type: agentwire.EventSteer}
	for _, c := range []struct {
		name  string
		write func(ctx context.Context, f fixture) error
	}{
		{"events", func(ctx context.Context, f fixture) error {
			req := &agentwire.EventsRequest{BootID: "boot-a", Items: []agentwire.Item{agentTestItemEvent(1, steer)}}
			_, err := f.s.ApplyAgentEvents(ctx, f.own, f.sbx, req, time.Now())
			return err
		}},
		{"insert event", func(ctx context.Context, f fixture) error {
			_, _, err := f.s.InsertAgentEvent(ctx, f.own, f.sbx, &steer, time.Now())
			return err
		}},
		{"hello", func(ctx context.Context, f fixture) error {
			req := &agentwire.HelloRequest{BootID: "boot-b", Version: "1.0.0", Port: agentwire.RunnerPort, Token: agentTestToken("b")}
			_, err := f.s.ApplyAgentHello(ctx, f.own, f.sbx, req, time.Now())
			return err
		}},
		{"prompt", func(ctx context.Context, f fixture) error {
			_, err := f.s.EnqueueAgentPrompt(ctx, db.AgentPromptInput{
				Owner: f.own, SandboxID: f.sbx, Provider: agentwire.ProviderClaude, Prompt: "x", ConversationID: f.conv, WriteEvent: true,
			})
			return err
		}},
		{"steer", func(ctx context.Context, f fixture) error {
			_, err := f.s.EnqueueAgentSteer(ctx, f.own, f.sbx, f.conv, "x")
			return err
		}},
		{"interrupt", func(ctx context.Context, f fixture) error {
			_, err := f.s.EnqueueAgentInterrupt(ctx, f.own, f.sbx, "")
			return err
		}},
		{"install", func(ctx context.Context, f fixture) error {
			_, err := f.s.EnqueueAgentInstall(ctx, f.own, f.sbx, agentwire.ProviderCodex)
			return err
		}},
	} {
		t.Run("deleted while waiting: "+c.name, func(t *testing.T) {
			s, own := agentTestStore(t)
			sbx := agentTestSandbox(t, s, own)
			conv := uuid.NewV7().String()
			agentTestHello(t, s, own, sbx, "boot-a", agentTestConvSummary(conv, 1))
			f := fixture{sbx: sbx, conv: conv, own: own, s: s}
			err := agentTestHold(t, s, sbx, true, func(ctx context.Context) error { return c.write(ctx, f) })
			if !errors.Is(err, db.ErrNotFound) {
				t.Fatalf("write after the sandbox was deleted: %v", err)
			}
			if n := count(t, s, agentRows, sbx); n != 0 {
				t.Fatalf("%d agent rows written for a deleted sandbox", n)
			}
			if c.name == "hello" {
				if r, ok, err := s.AgentRunnerOf(t.Context(), own, sbx); err != nil || !ok || r.BootID != "boot-a" {
					t.Fatalf("runner after a refused hello: %+v %v %v", r, ok, err)
				}
			}
		})
	}

	// What closes or ends the rest of a sandbox still works while it is deleted:
	// it waits for the lock and then does its work.
	t.Run("kept while waiting", func(t *testing.T) {
		s, own := agentTestStore(t)
		sbx := agentTestSandbox(t, s, own)
		agentTestHello(t, s, own, sbx, "boot-a")
		p1 := agentTestRunning(t, s, own, sbx, "boot-a", "", 1)
		q2 := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) { in.ConversationID = p1.ConversationID })
		q3 := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) { in.ConversationID = p1.ConversationID })
		if err := agentTestHold(t, s, sbx, false, func(ctx context.Context) error {
			_, err := s.MarkAgentCommandDelivered(ctx, own, sbx, q2.Run.ID, "boot-a", nil)
			return err
		}); err != nil {
			t.Fatalf("delivery: %v", err)
		}
		if st := agentTestCommandState(t, s, own, sbx, q2.Run.ID); st != db.AgentCommandDelivered {
			t.Fatalf("delivered command: %s", st)
		}
		var change *db.AgentRunChange
		if err := agentTestHold(t, s, sbx, false, func(ctx context.Context) error {
			var err error
			change, err = s.MarkAgentCommandFailed(ctx, own, sbx, q3.Run.ID, "gave up")
			return err
		}); err != nil || change == nil || change.To != agentwire.PromptFailed {
			t.Fatalf("fail: %+v %v", change, err)
		}
		var changes []db.AgentRunChange
		if err := agentTestHold(t, s, sbx, false, func(ctx context.Context) error {
			var err error
			changes, err = s.InterruptRunningAgentRuns(ctx, own, sbx, "sandbox stopped")
			return err
		}); err != nil || len(changes) != 1 || changes[0].PromptID != p1.ID {
			t.Fatalf("stop hook: %+v %v", changes, err)
		}
	})
}

// TestAgentSeqBeyondInt64: a seq the database cannot hold (acked_seq is a
// bigint) makes the whole batch invalid before anything is written; it must not
// make the stored seq negative and jam the batches that follow.
func TestAgentSeqBeyondInt64(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestSandbox(t, s, own)
	ctx := t.Context()
	agentTestHello(t, s, own, sbx, "boot-a")
	big := uint64(math.MaxInt64) + 1

	req := &agentwire.EventsRequest{BootID: "boot-a", Items: []agentwire.Item{
		agentTestItemEvent(1, agentwire.SandboxEvent{ID: "e1", Type: agentwire.EventSteer}),
		agentTestItemEvent(big, agentwire.SandboxEvent{ID: "e2", Type: agentwire.EventSteer}),
	}}
	_, err := s.ApplyAgentEvents(ctx, own, sbx, req, time.Now())
	if fe, ok := errors.AsType[*agentwire.FieldError](err); !ok || fe.Field != "items[1].seq" {
		t.Fatalf("a seq past int64: %v", err)
	}
	if n := agentTestCountEvents(t, s, sbx); n != 0 {
		t.Fatalf("%d events written by an invalid batch", n)
	}
	if r, ok, err := s.AgentRunnerOf(ctx, own, sbx); err != nil || !ok || r.AckedSeq != 0 {
		t.Fatalf("runner after an invalid batch: %+v %v %v", r, ok, err)
	}
	// Not jammed: a valid batch goes through.
	if res := agentTestApply(t, s, own, sbx, "boot-a", time.Now(),
		agentTestItemEvent(1, agentwire.SandboxEvent{ID: "e1", Type: agentwire.EventSteer})); res.AckedSeq != 1 {
		t.Fatalf("batch after the refused one: %+v", res)
	}

	// The same for the outbox range of a hello.
	other := agentTestSandbox(t, s, own)
	hello := &agentwire.HelloRequest{
		BootID: "boot-a", Version: "1.0.0", Port: agentwire.RunnerPort, Token: agentTestToken("a"),
		Outbox: agentwire.OutboxRange{FirstSeq: 1, LastSeq: big},
	}
	_, err = s.ApplyAgentHello(ctx, own, other, hello, time.Now())
	if fe, ok := errors.AsType[*agentwire.FieldError](err); !ok || fe.Field != "outbox.lastSeq" {
		t.Fatalf("an outbox past int64: %v", err)
	}
	if _, ok, err := s.AgentRunnerOf(ctx, own, other); err != nil || ok {
		t.Fatalf("a runner row was made by an invalid hello: %v %v", ok, err)
	}
}

// TestAgentPromptEventFits: a valid prompt whose JSON escapes pass the event
// size limit is queued, with the prompt event cut to fit (whole characters,
// marked); the run keeps the prompt whole.
func TestAgentPromptEventFits(t *testing.T) {
	s, own := agentTestStore(t)
	for name, prompt := range map[string]string{
		// each control character escapes to six bytes: 1.2 MB in the event
		"control characters": strings.Repeat("\x01", 200_000),
		// the cut lands among four-byte characters
		"multibyte": strings.Repeat("\x01", 140_000) + strings.Repeat("😀", 30_000),
	} {
		t.Run(name, func(t *testing.T) {
			sbx := agentTestSandbox(t, s, own)
			q := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) {
				in.NewConversation, in.WriteEvent, in.Prompt = true, true, prompt
			})
			if q.Event == nil {
				t.Fatal("no prompt event")
			}
			events := agentTestEvents(t, s, own, sbx)
			if len(events) != 1 || events[0].ID != q.Run.ID {
				t.Fatalf("%d events", len(events))
			}
			if n, err := events[0].EncodedSize(); err != nil || n > agentwire.MaxEventBytes {
				t.Fatalf("event of %d bytes (%v)", n, err)
			}
			var data struct {
				Prompt string `json:"prompt"`
				Status string `json:"status"`
			}
			if err := json.Unmarshal(events[0].Data, &data); err != nil {
				t.Fatal(err)
			}
			if !strings.HasSuffix(data.Prompt, "… [prompt cut]") || len(data.Prompt) >= len(prompt) ||
				!strings.HasPrefix(prompt, strings.TrimSuffix(data.Prompt, "… [prompt cut]")) || data.Status != "queued" {
				t.Fatalf("event prompt of %d bytes, status %q", len(data.Prompt), data.Status)
			}
			if n := count(t, s, `SELECT octet_length(prompt) FROM prompt_runs WHERE id = $1`, q.Run.ID); n != int64(len(prompt)) {
				t.Fatalf("the run holds %d bytes of the prompt, want %d", n, len(prompt))
			}
		})
	}
}
