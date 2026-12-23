package db_test

// Re-delivery of the prompts an earlier boot of the agent server took but never
// started (agent_redeliver.go). Postgres tests (skip without
// BBRAFT_TEST_DATABASE_URL).

import (
	"errors"
	"slices"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// agentRedeliverSetup is the KVM end-to-end case: p1 runs in boot-a, p2 of the
// same conversation was delivered behind it (the agent server queued it), then
// the boot ended. The new boot's hello states the old outbox: seq 1 (p1
// running) was applied, 2 and 3 were not.
func agentRedeliverSetup(t *testing.T) (s *db.Store, own uuid.UUID, sbx string, p1, p2 db.AgentPromptRun, hello db.AgentHelloResult) {
	t.Helper()
	s, own = agentTestStore(t)
	sbx = agentTestLiveSandbox(t, s, own)
	agentTestHello(t, s, own, sbx, "boot-a")
	p1 = agentTestRunning(t, s, own, sbx, "boot-a", "", 1)
	q := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) { in.ConversationID = p1.ConversationID })
	if _, err := s.MarkAgentCommandDelivered(t.Context(), own, sbx, q.Run.ID, "boot-a", nil); err != nil {
		t.Fatalf("deliver p2: %v", err)
	}
	p2 = q.Run
	hello = agentTestHelloOutbox(t, s, own, sbx, "boot-b", agentwire.OutboxRange{FirstSeq: 2, LastSeq: 3})
	return s, own, sbx, p1, p2, hello
}

// agentRedeliverWaits reads the gate.
func agentRedeliverWaits(t *testing.T, s *db.Store, own uuid.UUID, sbx string) bool {
	t.Helper()
	waits, expired, err := s.AgentRedeliveryWaits(t.Context(), own, sbx)
	if err != nil || len(expired) != 0 {
		t.Fatalf("AgentRedeliveryWaits: expired %v, %v", expired, err)
	}
	return waits
}

// agentRedeliverPending lists the pending command ids in order.
func agentRedeliverPending(t *testing.T, s *db.Store, own uuid.UUID, sbx string) []string {
	t.Helper()
	pending, err := s.PendingAgentCommands(t.Context(), own, sbx, 50)
	if err != nil {
		t.Fatalf("pending: %v", err)
	}
	var ids []string
	for _, c := range pending {
		ids = append(ids, c.Command.ID)
	}
	return ids
}

// TestAgentRedeliverAfterOutboxDrains: the prompt the old boot took but never
// started is pending again after the new boot's hello, waits while the old
// outbox is not applied, then goes first, and runs in the new boot.
func TestAgentRedeliverAfterOutboxDrains(t *testing.T) {
	s, own, sbx, p1, p2, hello := agentRedeliverSetup(t)
	if !slices.Equal(hello.RequeuedCommands, []string{p2.ID}) {
		t.Fatalf("requeued %v, want [%s]", hello.RequeuedCommands, p2.ID)
	}
	if got := agentTestRunIDs(hello.InterruptedRuns); !slices.Equal(got, []string{p1.ID}) {
		t.Fatalf("interrupted %v, want only p1", got)
	}
	if st := agentTestRunStatus(t, s, own, sbx, p2.ID); st != agentwire.PromptQueued {
		t.Fatalf("p2 after the new boot = %s, want queued", st)
	}
	if st := agentTestCommandState(t, s, own, sbx, p2.ID); st != db.AgentCommandPending {
		t.Fatalf("p2's command after the new boot = %s, want pending", st)
	}
	p3 := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) { in.ConversationID = p1.ConversationID })
	if got := agentRedeliverPending(t, s, own, sbx); !slices.Equal(got, []string{p2.ID, p3.Run.ID}) {
		t.Fatalf("pending %v, want p2 then p3", got)
	}

	// The old outbox is not applied: nothing goes, p3 waits behind p2.
	if !agentRedeliverWaits(t, s, own, sbx) {
		t.Fatal("the gate is open before the old outbox was applied")
	}
	if agentTestCandidates(t, s)[sbx] {
		t.Fatal("the dispatcher may serve the sandbox before the old outbox was applied")
	}
	agentTestApply(t, s, own, sbx, "boot-b", time.Now(),
		agentTestItemEvent(2, agentTestResponse(t, "ev-old", p1.ConversationID, false, "done")))
	if !agentRedeliverWaits(t, s, own, sbx) {
		t.Fatal("the gate opened at seq 2 of 3")
	}
	if ok, err := s.ClaimHeldAgentPrompt(t.Context(), own, sbx, p2.ID, "boot-b"); err != nil || ok {
		t.Fatalf("claim before the drain: %t %v; want refused", ok, err)
	}
	// The last item of the old outbox: p1 finished (a correction).
	agentTestApply(t, s, own, sbx, "boot-b", time.Now(),
		agentTestItemRun(3, agentwire.RunUpdate{PromptID: p1.ID, Status: agentwire.PromptFinished}))
	if agentRedeliverWaits(t, s, own, sbx) {
		t.Fatal("the gate is still closed after the old outbox was applied")
	}
	if !agentTestCandidates(t, s)[sbx] {
		t.Fatal("the drained sandbox is not a dispatch candidate")
	}
	if got := agentRedeliverPending(t, s, own, sbx); !slices.Equal(got, []string{p2.ID, p3.Run.ID}) {
		t.Fatalf("pending after the drain %v, want p2 then p3", got)
	}

	// Claimed for the new boot (only by its runner's boot), then sent under
	// the same id. The agent server starts the run before it answers, so its
	// own running item can land before the delivery is recorded: it is the
	// new boot's, the run runs.
	if ok, err := s.ClaimHeldAgentPrompt(t.Context(), own, sbx, p2.ID, "boot-a"); err != nil || ok {
		t.Fatalf("claim for the old boot: %t %v; want refused", ok, err)
	}
	if ok, err := s.ClaimHeldAgentPrompt(t.Context(), own, sbx, p2.ID, "boot-b"); err != nil || !ok {
		t.Fatalf("claim for the new boot: %t %v", ok, err)
	}
	res := agentTestApply(t, s, own, sbx, "boot-b", time.Now(),
		agentTestItemRun(4, agentwire.RunUpdate{PromptID: p2.ID, Status: agentwire.PromptRunning}))
	if len(res.Runs) != 1 || res.Runs[0].To != agentwire.PromptRunning {
		t.Fatalf("changes %+v, want p2 running", res.Runs)
	}
	if st := agentTestSandboxState(t, s, own, sbx); st != db.StateRunning {
		t.Fatalf("sandbox while p2 runs = %s, want running", st)
	}
	if _, err := s.MarkAgentCommandDelivered(t.Context(), own, sbx, p2.ID, "boot-b", nil); err != nil {
		t.Fatalf("redeliver p2: %v", err)
	}
	r, err := s.AgentPromptRunOf(t.Context(), own, sbx, p2.ID)
	if err != nil || r.Status != agentwire.PromptRunning || r.BootID != "boot-b" {
		t.Fatalf("p2 in the new boot: %+v %v", r, err)
	}
	agentTestApply(t, s, own, sbx, "boot-b", time.Now(),
		agentTestItemRun(5, agentwire.RunUpdate{PromptID: p2.ID, Status: agentwire.PromptFinished}))
	if st := agentTestRunStatus(t, s, own, sbx, p2.ID); st != agentwire.PromptFinished {
		t.Fatalf("p2 after the new boot's end = %s, want finished", st)
	}
	if agentRedeliverWaits(t, s, own, sbx) {
		t.Fatal("the gate closed again")
	}
}

// TestAgentRedeliverNotWhenOldBootReported: when the old outbox says the held
// prompt started or ended, it is never sent again and never runs twice.
func TestAgentRedeliverNotWhenOldBootReported(t *testing.T) {
	t.Run("started then finished", func(t *testing.T) {
		s, own, sbx, _, p2, _ := agentRedeliverSetup(t)
		res := agentTestApply(t, s, own, sbx, "boot-b", time.Now(),
			agentTestItemRun(2, agentwire.RunUpdate{PromptID: p2.ID, Status: agentwire.PromptRunning}))
		if len(res.Runs) != 1 || res.Runs[0].To != agentwire.PromptInterrupted {
			t.Fatalf("changes %+v, want p2 interrupted", res.Runs)
		}
		r, err := s.AgentPromptRunOf(t.Context(), own, sbx, p2.ID)
		if err != nil || r.Status != agentwire.PromptInterrupted || r.Error != db.AgentErrRestarted {
			t.Fatalf("p2 that started in the old boot: %+v %v", r, err)
		}
		if st := agentTestCommandState(t, s, own, sbx, p2.ID); st != db.AgentCommandDone {
			t.Fatalf("p2's command = %s, want done", st)
		}
		if got := agentRedeliverPending(t, s, own, sbx); len(got) != 0 {
			t.Fatalf("pending %v: p2 would run twice", got)
		}
		// The old boot's end corrects it.
		agentTestApply(t, s, own, sbx, "boot-b", time.Now(),
			agentTestItemRun(3, agentwire.RunUpdate{PromptID: p2.ID, Status: agentwire.PromptFinished}))
		if st := agentTestRunStatus(t, s, own, sbx, p2.ID); st != agentwire.PromptFinished {
			t.Fatalf("p2 after the old boot's end = %s, want finished", st)
		}
		if agentRedeliverWaits(t, s, own, sbx) || agentTestCandidates(t, s)[sbx] {
			t.Fatal("something is still held")
		}
	})
	for _, end := range []agentwire.PromptStatus{agentwire.PromptFinished, agentwire.PromptFailed} {
		t.Run(string(end), func(t *testing.T) {
			s, own, sbx, _, p2, _ := agentRedeliverSetup(t)
			agentTestApply(t, s, own, sbx, "boot-b", time.Now(),
				agentTestItemRun(2, agentwire.RunUpdate{PromptID: p2.ID, Status: end, Error: "e"}))
			if st := agentTestRunStatus(t, s, own, sbx, p2.ID); st != end {
				t.Fatalf("p2 = %s, want %s", st, end)
			}
			if st := agentTestCommandState(t, s, own, sbx, p2.ID); st != db.AgentCommandDone {
				t.Fatalf("p2's command = %s, want done", st)
			}
			if got := agentRedeliverPending(t, s, own, sbx); len(got) != 0 {
				t.Fatalf("pending %v: p2 would be sent again", got)
			}
		})
	}
}

// TestAgentRedeliverSteersAndInterrupts: steers and interrupts are never sent
// twice. Delivered ones were answered at delivery and stay done; ones still
// pending at a new boot's hello close (an interrupt done, a steer failed). A
// same-boot hello leaves them pending.
func TestAgentRedeliverSteersAndInterrupts(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestLiveSandbox(t, s, own)
	ctx := t.Context()
	agentTestHello(t, s, own, sbx, "boot-a")
	p1 := agentTestRunning(t, s, own, sbx, "boot-a", "", 1)
	conv := p1.ConversationID

	sent, err := s.EnqueueAgentSteer(ctx, own, sbx, conv, "delivered")
	if err != nil {
		t.Fatalf("steer: %v", err)
	}
	if ok, err := s.ClaimAgentSteer(ctx, own, sbx, sent, "boot-a"); err != nil || !ok {
		t.Fatalf("claim: %t %v", ok, err)
	}
	if _, err := s.MarkAgentCommandDelivered(ctx, own, sbx, sent, "boot-a",
		[]byte(`{"id":"`+sent+`","conversationId":"`+conv+`","mode":"native","native":true}`)); err != nil {
		t.Fatalf("deliver steer: %v", err)
	}
	interrupt, err := s.EnqueueAgentInterrupt(ctx, own, sbx, "")
	if err != nil {
		t.Fatalf("interrupt: %v", err)
	}
	steer, err := s.EnqueueAgentSteer(ctx, own, sbx, conv, "pending")
	if err != nil {
		t.Fatalf("steer: %v", err)
	}

	agentTestHello(t, s, own, sbx, "boot-a")
	if got := agentRedeliverPending(t, s, own, sbx); !slices.Equal(got, []string{interrupt, steer}) {
		t.Fatalf("pending after a same-boot hello %v, want the interrupt and the steer", got)
	}

	agentTestHello(t, s, own, sbx, "boot-b")
	if st := agentTestCommandState(t, s, own, sbx, sent); st != db.AgentCommandDone {
		t.Fatalf("delivered steer = %s, want done", st)
	}
	if st := agentTestCommandState(t, s, own, sbx, interrupt); st != db.AgentCommandDone {
		t.Fatalf("pending interrupt = %s, want done", st)
	}
	c, err := s.AgentCommandOf(ctx, own, sbx, steer)
	if err != nil || c.State != db.AgentCommandFailed || c.Error != db.AgentErrSteerRestarted {
		t.Fatalf("pending steer = %s %q %v, want failed", c.State, c.Error, err)
	}
	if got := agentRedeliverPending(t, s, own, sbx); len(got) != 0 {
		t.Fatalf("pending after the new boot %v, want none", got)
	}
	// Given up already: the API's give-up finds nothing to do.
	if gaveUp, err := s.FailAgentSteerIfUnsent(ctx, own, sbx, steer, "late"); err != nil || gaveUp {
		t.Fatalf("give-up of a closed steer: %t %v", gaveUp, err)
	}
}

// agentRedeliverAge moves a held prompt's hold clock back by d.
func agentRedeliverAge(t *testing.T, s *db.Store, sbx, id string, d time.Duration) {
	t.Helper()
	if _, err := s.Pool().Exec(t.Context(), `
		UPDATE agent_commands SET held_at = held_at - $3 * interval '1 second'
		WHERE sandbox_id = $1 AND id = $2 AND held_at IS NOT NULL`, sbx, id, int64(d/time.Second)); err != nil {
		t.Fatalf("age the hold: %v", err)
	}
}

// TestAgentRedeliverHoldBounded: a held prompt whose old outbox does not drain
// within AgentRedeliveryHold of the hello that held it ends failed with a fixed
// reason, its command done; it is never sent, and the commands after it go.
// Within the hold it still waits; a retry's updated_at and a same-boot hello do
// not move the clock.
func TestAgentRedeliverHoldBounded(t *testing.T) {
	s, own, sbx, p1, p2, _ := agentRedeliverSetup(t)
	p3 := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) { in.ConversationID = p1.ConversationID })

	// Just inside the hold: still held, the sandbox is not served.
	agentRedeliverAge(t, s, sbx, p2.ID, db.AgentRedeliveryHold-10*time.Second)
	if !agentRedeliverWaits(t, s, own, sbx) || agentTestCandidates(t, s)[sbx] {
		t.Fatal("a held prompt inside the hold does not wait")
	}
	// Past it; then a retry bumps updated_at and the same boot says hello
	// again: neither restarts the clock.
	agentRedeliverAge(t, s, sbx, p2.ID, 20*time.Second)
	if _, err := s.Pool().Exec(t.Context(), `UPDATE agent_commands SET updated_at = now() WHERE sandbox_id = $1 AND id = $2`, sbx, p2.ID); err != nil {
		t.Fatal(err)
	}
	agentTestHelloOutbox(t, s, own, sbx, "boot-b", agentwire.OutboxRange{FirstSeq: 2, LastSeq: 3})
	if !agentTestCandidates(t, s)[sbx] {
		t.Fatal("a sandbox whose hold passed is not a dispatch candidate")
	}
	waits, expired, err := s.AgentRedeliveryWaits(t.Context(), own, sbx)
	if err != nil || waits || !slices.Equal(expired, []string{p2.ID}) {
		t.Fatalf("gate past the hold: waits %t expired %v %v; want open, p2 expired", waits, expired, err)
	}
	r, err := s.AgentPromptRunOf(t.Context(), own, sbx, p2.ID)
	if err != nil || r.Status != agentwire.PromptFailed || r.Error != db.AgentErrRedeliveryExpired || r.EndedAt == nil {
		t.Fatalf("p2 past the hold: %+v %v", r, err)
	}
	if st := agentTestCommandState(t, s, own, sbx, p2.ID); st != db.AgentCommandDone {
		t.Fatalf("p2's command = %s, want done", st)
	}
	if got := agentRedeliverPending(t, s, own, sbx); !slices.Equal(got, []string{p3.Run.ID}) {
		t.Fatalf("pending %v, want p3 only", got)
	}
	if agentRedeliverWaits(t, s, own, sbx) {
		t.Fatal("the gate closed again")
	}
	// The old outbox arriving late changes nothing: p2 does not run.
	agentTestApply(t, s, own, sbx, "boot-b", time.Now(),
		agentTestItemRun(2, agentwire.RunUpdate{PromptID: p2.ID, Status: agentwire.PromptRunning}))
	if st := agentTestRunStatus(t, s, own, sbx, p2.ID); st != agentwire.PromptFailed {
		t.Fatalf("p2 after a late old item = %s, want failed", st)
	}
}

// TestAgentRedeliverHoldRestarts: a new boot's hello while a prompt is held
// holds it again and restarts the clock: a sandbox stopped inside the hold and
// booted long after does not fail the prompt at once.
func TestAgentRedeliverHoldRestarts(t *testing.T) {
	s, own, sbx, p1, p2, _ := agentRedeliverSetup(t)
	// boot-b ran for a minute, then the sandbox stayed stopped for 10 more.
	agentRedeliverAge(t, s, sbx, p2.ID, 11*time.Minute)
	hello := agentTestHelloOutbox(t, s, own, sbx, "boot-c", agentwire.OutboxRange{FirstSeq: 2, LastSeq: 4})
	if !slices.Equal(hello.RequeuedCommands, []string{p2.ID}) {
		t.Fatalf("held again %v, want [%s]", hello.RequeuedCommands, p2.ID)
	}
	if !agentRedeliverWaits(t, s, own, sbx) {
		t.Fatal("the restarted hold does not wait")
	}
	if st := agentTestRunStatus(t, s, own, sbx, p2.ID); st != agentwire.PromptQueued {
		t.Fatalf("p2 = %s, want queued", st)
	}
	// The outbox drains: the prompt goes to the newest boot.
	agentTestApply(t, s, own, sbx, "boot-c", time.Now(),
		agentTestItemEvent(2, agentTestResponse(t, "ev-a", p1.ConversationID, false, "x")),
		agentTestItemEvent(3, agentTestResponse(t, "ev-b", p1.ConversationID, false, "y")),
		agentTestItemEvent(4, agentTestResponse(t, "ev-c", p1.ConversationID, false, "z")))
	if agentRedeliverWaits(t, s, own, sbx) {
		t.Fatal("the gate is closed after the drain")
	}
	if ok, err := s.ClaimHeldAgentPrompt(t.Context(), own, sbx, p2.ID, "boot-c"); err != nil || !ok {
		t.Fatalf("claim for boot-c: %t %v", ok, err)
	}
}

// agentRedeliverHold reads a command's hold: held_at set, and held_seq.
func agentRedeliverHold(t *testing.T, s *db.Store, sbx, id string) (held bool, seq *int64) {
	t.Helper()
	if err := s.Pool().QueryRow(t.Context(), `
		SELECT held_at IS NOT NULL, held_seq FROM agent_commands WHERE sandbox_id = $1 AND id = $2`, sbx, id).Scan(&held, &seq); err != nil {
		t.Fatalf("read hold: %v", err)
	}
	return held, seq
}

// TestAgentRedeliverClaimAfterLateDrain: an old outbox applied after the hold's
// 5 minutes still lets the prompt go: once applied, the prompt is known not
// started, and the age no longer matters (nothing expires it, nothing blocks).
func TestAgentRedeliverClaimAfterLateDrain(t *testing.T) {
	s, own, sbx, p1, p2, _ := agentRedeliverSetup(t)
	agentRedeliverAge(t, s, sbx, p2.ID, db.AgentRedeliveryHold+time.Minute)
	agentTestApply(t, s, own, sbx, "boot-b", time.Now(),
		agentTestItemEvent(2, agentTestResponse(t, "ev-x", p1.ConversationID, false, "x")),
		agentTestItemRun(3, agentwire.RunUpdate{PromptID: p1.ID, Status: agentwire.PromptFinished}))
	if agentRedeliverWaits(t, s, own, sbx) {
		t.Fatal("the gate is closed after the late drain")
	}
	if ok, err := s.ClaimHeldAgentPrompt(t.Context(), own, sbx, p2.ID, "boot-b"); err != nil || !ok {
		t.Fatalf("claim after a late drain: %t %v; want claimed", ok, err)
	}
	if st := agentTestRunStatus(t, s, own, sbx, p2.ID); st != agentwire.PromptQueued {
		t.Fatalf("p2 = %s, want queued (about to be sent)", st)
	}
}

// TestAgentRedeliverClaimUnderLocks: the claim checks the runner's boot under
// its lock: a claim for a boot that a hello replaced is refused and leaves the
// prompt held. A pending prompt claimed for an earlier boot whose delivery was
// not recorded, and not held, is held again by the claim for the runner's boot
// (with the runner's outbox), and goes once that outbox is applied. That second
// case cannot happen through the store's writers (a new-boot hello holds such a
// prompt itself): it is set up by SQL, to test the claim's defensive path.
func TestAgentRedeliverClaimUnderLocks(t *testing.T) {
	s, own, sbx, p1, p2, _ := agentRedeliverSetup(t)
	agentTestApply(t, s, own, sbx, "boot-b", time.Now(),
		agentTestItemEvent(2, agentTestResponse(t, "ev-x", p1.ConversationID, false, "x")),
		agentTestItemEvent(3, agentTestResponse(t, "ev-y", p1.ConversationID, false, "y")))
	// boot-c says hello first; the dispatcher's claim for boot-b comes after.
	agentTestHelloOutbox(t, s, own, sbx, "boot-c", agentwire.OutboxRange{})
	if ok, err := s.ClaimHeldAgentPrompt(t.Context(), own, sbx, p2.ID, "boot-b"); err != nil || ok {
		t.Fatalf("claim for a replaced boot: %t %v; want refused", ok, err)
	}
	if held, _ := agentRedeliverHold(t, s, sbx, p2.ID); !held {
		t.Fatal("a refused claim ended the hold")
	}
	if ok, err := s.ClaimHeldAgentPrompt(t.Context(), own, sbx, p2.ID, "boot-c"); err != nil || !ok {
		t.Fatalf("claim for the runner's boot: %t %v", ok, err)
	}

	// Claimed for boot-c, not recorded; the runner moved on without a hold
	// (as if a hello had missed it): the next claim holds it again.
	if _, err := s.Pool().Exec(t.Context(), `
		UPDATE agent_runners SET boot_id = 'boot-d', outbox_last_seq = 7 WHERE sandbox_id = $1`, sbx); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.ClaimHeldAgentPrompt(t.Context(), own, sbx, p2.ID, "boot-d"); err != nil || ok {
		t.Fatalf("claim of a prompt claimed for another boot: %t %v; want refused", ok, err)
	}
	held, seq := agentRedeliverHold(t, s, sbx, p2.ID)
	if !held || seq == nil || *seq != 7 {
		t.Fatalf("hold after the stale claim = %t %v; want held up to seq 7", held, seq)
	}
	if !agentRedeliverWaits(t, s, own, sbx) {
		t.Fatal("the held-again prompt does not wait for the outbox")
	}
}

// TestAgentRedeliverStaleMarkLeavesHold: a delivery of an earlier boot recorded
// after a newer hello held the prompt leaves it to the hold (it is not failed),
// and every way out of pending clears the hold.
func TestAgentRedeliverStaleMarkLeavesHold(t *testing.T) {
	s, own, sbx, p1, p2, _ := agentRedeliverSetup(t)
	agentTestApply(t, s, own, sbx, "boot-b", time.Now(),
		agentTestItemEvent(2, agentTestResponse(t, "ev-x", p1.ConversationID, false, "x")),
		agentTestItemEvent(3, agentTestResponse(t, "ev-y", p1.ConversationID, false, "y")))
	if ok, err := s.ClaimHeldAgentPrompt(t.Context(), own, sbx, p2.ID, "boot-b"); err != nil || !ok {
		t.Fatalf("claim: %t %v", ok, err)
	}
	// boot-c says hello before boot-b's delivery is recorded: held again.
	hello := agentTestHelloOutbox(t, s, own, sbx, "boot-c", agentwire.OutboxRange{FirstSeq: 4, LastSeq: 4})
	if !slices.Equal(hello.RequeuedCommands, []string{p2.ID}) {
		t.Fatalf("held again %v, want p2", hello.RequeuedCommands)
	}
	change, err := s.MarkAgentCommandDelivered(t.Context(), own, sbx, p2.ID, "boot-b", nil)
	if !errors.Is(err, db.ErrConflict) || change != nil {
		t.Fatalf("stale mark of a held prompt: %+v %v; want conflict, no change", change, err)
	}
	if st := agentTestCommandState(t, s, own, sbx, p2.ID); st != db.AgentCommandPending {
		t.Fatalf("p2's command = %s, want pending (held)", st)
	}
	if held, seq := agentRedeliverHold(t, s, sbx, p2.ID); !held || seq == nil || *seq != 4 {
		t.Fatalf("hold = %t %v; want held up to seq 4", held, seq)
	}
	if st := agentTestRunStatus(t, s, own, sbx, p2.ID); st != agentwire.PromptQueued {
		t.Fatalf("p2 = %s, want queued", st)
	}
	// Failed by the dispatcher: the hold goes with it.
	if _, err := s.MarkAgentCommandFailed(t.Context(), own, sbx, p2.ID, "refused"); err != nil {
		t.Fatalf("fail: %v", err)
	}
	if held, seq := agentRedeliverHold(t, s, sbx, p2.ID); held || seq != nil {
		t.Fatalf("hold after the failure = %t %v; want none", held, seq)
	}
}

// TestAgentRedeliverSameBootHelloKeepsGate: a same-boot hello that states a
// longer outbox does not close the gate again: the prompt waits for the old
// boot's outbox as the holding hello stated it, not for the new boot's items.
func TestAgentRedeliverSameBootHelloKeepsGate(t *testing.T) {
	s, own, sbx, p1, p2, _ := agentRedeliverSetup(t)
	agentTestApply(t, s, own, sbx, "boot-b", time.Now(),
		agentTestItemEvent(2, agentTestResponse(t, "ev-x", p1.ConversationID, false, "x")),
		agentTestItemEvent(3, agentTestResponse(t, "ev-y", p1.ConversationID, false, "y")))
	agentTestHelloOutbox(t, s, own, sbx, "boot-b", agentwire.OutboxRange{FirstSeq: 4, LastSeq: 9})
	if agentRedeliverWaits(t, s, own, sbx) {
		t.Fatal("a same-boot hello closed the gate again")
	}
	// Even past the hold: nothing expires it.
	agentRedeliverAge(t, s, sbx, p2.ID, db.AgentRedeliveryHold+time.Minute)
	if _, expired, err := s.AgentRedeliveryWaits(t.Context(), own, sbx); err != nil || len(expired) != 0 {
		t.Fatalf("expired %v %v; want none", expired, err)
	}
	if ok, err := s.ClaimHeldAgentPrompt(t.Context(), own, sbx, p2.ID, "boot-b"); err != nil || !ok {
		t.Fatalf("claim: %t %v", ok, err)
	}
}
