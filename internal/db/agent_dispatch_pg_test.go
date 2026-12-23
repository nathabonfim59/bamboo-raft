package db_test

// Tests of the dispatcher's and the API's store helpers added by B2
// (agent_dispatch.go, agent_state.go) and of the reaper skipping running
// sandboxes. They need a Postgres database (dbtest.Open skips without
// BBRAFT_TEST_DATABASE_URL).

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// agentTestSetState moves a sandbox to state, outside any transition.
func agentTestSetState(t *testing.T, s *db.Store, sandboxID string, state db.SandboxState) {
	t.Helper()
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET state = $2 WHERE id = $1`, sandboxID, state); err != nil {
		t.Fatalf("set state %s: %v", state, err)
	}
}

// agentTestLiveSandbox is a ready sandbox of own on node-a.
func agentTestLiveSandbox(t *testing.T, s *db.Store, own uuid.UUID) string {
	t.Helper()
	id := agentTestSandbox(t, s, own)
	agentTestSetState(t, s, id, db.StateReady)
	return id
}

// agentTestCandidates lists the dispatch candidates' sandbox ids.
func agentTestCandidates(t *testing.T, s *db.Store) map[string]bool {
	t.Helper()
	list, err := s.AgentDispatchCandidates(t.Context(), 100)
	if err != nil {
		t.Fatalf("AgentDispatchCandidates: %v", err)
	}
	out := map[string]bool{}
	for _, p := range list {
		out[p.SandboxID] = true
	}
	return out
}

func TestAgentDispatchCandidates(t *testing.T) {
	s, own := agentTestStore(t)

	noHello := agentTestLiveSandbox(t, s, own)
	agentTestPrompt(t, s, own, noHello, nil)

	live := agentTestLiveSandbox(t, s, own)
	agentTestPrompt(t, s, own, live, nil)
	agentTestHello(t, s, own, live, "boot-1")

	stopped := agentTestLiveSandbox(t, s, own)
	q := agentTestPrompt(t, s, own, stopped, nil)
	agentTestHello(t, s, own, stopped, "boot-1")
	agentTestSetState(t, s, stopped, db.StateArchived)

	later := agentTestLiveSandbox(t, s, own)
	ql := agentTestPrompt(t, s, own, later, nil)
	agentTestHello(t, s, own, later, "boot-1")
	if err := s.MarkAgentCommandRetry(t.Context(), own, later, ql.Run.ID, time.Now().Add(time.Hour), "test"); err != nil {
		t.Fatalf("retry: %v", err)
	}

	got := agentTestCandidates(t, s)
	for id, want := range map[string]bool{noHello: false, live: true, stopped: false, later: false} {
		if got[id] != want {
			t.Errorf("candidate %s = %t, want %t", id, got[id], want)
		}
	}

	// The stopped sandbox's prompt keeps its attempts and its order.
	cmds, err := s.PendingAgentCommands(t.Context(), own, stopped, 10)
	if err != nil || len(cmds) != 1 || cmds[0].Command.ID != q.Run.ID || cmds[0].Attempts != 0 {
		t.Fatalf("stopped sandbox commands = %+v, %v; want its prompt with no attempt", cmds, err)
	}

	// WakeAgentCommands makes the later one due at once.
	woke, err := s.WakeAgentCommands(t.Context(), own, later)
	if err != nil || !woke {
		t.Fatalf("WakeAgentCommands = %t, %v; want true", woke, err)
	}
	if !agentTestCandidates(t, s)[later] {
		t.Fatalf("a woken sandbox is not a candidate")
	}
	empty := agentTestLiveSandbox(t, s, own)
	if woke, err := s.WakeAgentCommands(t.Context(), own, empty); err != nil || woke {
		t.Fatalf("WakeAgentCommands without commands = %t, %v; want false", woke, err)
	}
}

func TestAgentDispatchLock(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestLiveSandbox(t, s, own)

	release, locked, err := s.LockAgentDispatch(t.Context(), sbx)
	if err != nil || !locked {
		t.Fatalf("first lock = %t, %v", locked, err)
	}
	if _, again, err := s.LockAgentDispatch(t.Context(), sbx); err != nil || again {
		t.Fatalf("second lock while held = %t, %v; want false", again, err)
	}
	other, ok, err := s.LockAgentDispatch(t.Context(), sbx+"x")
	if err != nil || !ok {
		t.Fatalf("lock of another sandbox = %t, %v", ok, err)
	}
	other()
	release()
	release() // idempotent

	// Released on a canceled context too.
	ctx, cancel := context.WithCancel(t.Context())
	release, locked, err = s.LockAgentDispatch(ctx, sbx)
	if err != nil || !locked {
		t.Fatalf("lock after release = %t, %v", locked, err)
	}
	cancel()
	release()
	release, locked, err = s.LockAgentDispatch(t.Context(), sbx)
	if err != nil || !locked {
		t.Fatalf("lock after a release on a canceled context = %t, %v", locked, err)
	}
	release()
}

// TestAgentSteerClaimOrGiveUp races the dispatcher's claim against the API's
// give-up: exactly one wins, every time.
func TestAgentSteerClaimOrGiveUp(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestLiveSandbox(t, s, own)
	q := agentTestPrompt(t, s, own, sbx, nil)
	agentTestHello(t, s, own, sbx, "boot-1")
	conv := q.Run.ConversationID

	for i := range 20 {
		id, err := s.EnqueueAgentSteer(t.Context(), own, sbx, conv, "go left")
		if err != nil {
			t.Fatalf("enqueue steer: %v", err)
		}
		var claimed, gaveUp bool
		var cerr, ferr error
		var wg sync.WaitGroup
		wg.Go(func() { claimed, cerr = s.ClaimAgentSteer(t.Context(), own, sbx, id, "boot-1") })
		wg.Go(func() { gaveUp, ferr = s.FailAgentSteerIfUnsent(t.Context(), own, sbx, id, "delivery_failed") })
		wg.Wait()
		if cerr != nil || ferr != nil {
			t.Fatalf("round %d: claim %v, give up %v", i, cerr, ferr)
		}
		if claimed == gaveUp {
			t.Fatalf("round %d: claimed %t, gave up %t; want exactly one", i, claimed, gaveUp)
		}
		state := agentTestCommandState(t, s, own, sbx, id)
		if gaveUp && state != db.AgentCommandFailed {
			t.Fatalf("round %d: given-up steer state %s", i, state)
		}
		if claimed {
			if state != db.AgentCommandPending {
				t.Fatalf("round %d: claimed steer state %s", i, state)
			}
			if _, err := s.MarkAgentCommandFailed(t.Context(), own, sbx, id, "test cleanup"); err != nil {
				t.Fatalf("cleanup: %v", err)
			}
		}
	}

	// A steer older than AgentSteerMaxAge is never claimed.
	id, err := s.EnqueueAgentSteer(t.Context(), own, sbx, conv, "too late")
	if err != nil {
		t.Fatalf("enqueue steer: %v", err)
	}
	if _, err := s.Pool().Exec(t.Context(), `UPDATE agent_commands SET created_at = now() - interval '11 seconds' WHERE id = $1`, id); err != nil {
		t.Fatalf("age steer: %v", err)
	}
	if ok, err := s.ClaimAgentSteer(t.Context(), own, sbx, id, "boot-1"); err != nil || ok {
		t.Fatalf("claim of an old steer = %t, %v; want false", ok, err)
	}
	// A prompt is never claimed as a steer.
	if ok, err := s.ClaimAgentSteer(t.Context(), own, sbx, q.Run.ID, "boot-1"); err != nil || ok {
		t.Fatalf("claim of a prompt = %t, %v; want false", ok, err)
	}
}

// agentTestSandboxState reads a sandbox's state.
func agentTestSandboxState(t *testing.T, s *db.Store, own uuid.UUID, sandboxID string) db.SandboxState {
	t.Helper()
	sbx, err := s.Sandbox(t.Context(), own, sandboxID)
	if err != nil {
		t.Fatalf("read sandbox: %v", err)
	}
	return sbx.State
}

// agentTestStateEvents lists the sandbox's state.* events as "type<-previous".
func agentTestStateEvents(t *testing.T, s *db.Store, sandboxID string) []string {
	t.Helper()
	rows, err := s.Pool().Query(t.Context(), `
		SELECT type || '<-' || COALESCE(data ->> 'previousState', '') FROM sandbox_events
		WHERE sandbox_id = $1 AND type LIKE 'state.%' ORDER BY id`, sandboxID)
	if err != nil {
		t.Fatalf("read state events: %v", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var e string
		if err := rows.Scan(&e); err != nil {
			t.Fatalf("scan: %v", err)
		}
		out = append(out, e)
	}
	return out
}

// agentTestExpiring reports whether the reaper lists the sandbox.
func agentTestExpiring(t *testing.T, s *db.Store, sandboxID string) bool {
	t.Helper()
	list, err := s.SandboxesExpiring(t.Context(), time.Now(), 500)
	if err != nil {
		t.Fatalf("SandboxesExpiring: %v", err)
	}
	for _, x := range list {
		if x.ID == sandboxID {
			return true
		}
	}
	return false
}

// TestAgentStateFollowsTheBatch: the batch that starts a run makes the
// sandbox running and pushes its deadline in its own transaction, the one that
// ends it makes it idle, a new boot's hello makes it ready, and each move is a
// state event with its previous state.
func TestAgentStateFollowsTheBatch(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestLiveSandbox(t, s, own)
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET ttl_seconds = 3600, expires_at = now() + interval '10 minutes' WHERE id = $1`, sbx); err != nil {
		t.Fatalf("ttl: %v", err)
	}
	q := agentTestPrompt(t, s, own, sbx, nil)
	agentTestHello(t, s, own, sbx, "boot-1")
	if _, err := s.MarkAgentCommandDelivered(t.Context(), own, sbx, q.Run.ID, "boot-1", nil); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	before := agentTestStateEvents(t, s, sbx)
	agentTestApply(t, s, own, sbx, "boot-1", time.Now(),
		agentTestItemRun(1, agentwire.RunUpdate{PromptID: q.Run.ID, Status: agentwire.PromptRunning}))
	if st := agentTestSandboxState(t, s, own, sbx); st != db.StateRunning {
		t.Fatalf("state after the run started = %s, want running", st)
	}
	var expires time.Time
	if err := s.Pool().QueryRow(t.Context(), `SELECT expires_at FROM sandboxes WHERE id = $1`, sbx).Scan(&expires); err != nil {
		t.Fatalf("read expires_at: %v", err)
	}
	if until := time.Until(expires); until < 55*time.Minute {
		t.Fatalf("archiveAfter in %v, want about an hour", until)
	}
	agentTestApply(t, s, own, sbx, "boot-1", time.Now(),
		agentTestItemRun(2, agentwire.RunUpdate{PromptID: q.Run.ID, Status: agentwire.PromptFinished}))
	if st := agentTestSandboxState(t, s, own, sbx); st != db.StateIdle {
		t.Fatalf("state after the run ended = %s, want idle", st)
	}
	agentTestHello(t, s, own, sbx, "boot-2")
	if st := agentTestSandboxState(t, s, own, sbx); st != db.StateReady {
		t.Fatalf("state after a new boot = %s, want ready", st)
	}
	events := agentTestStateEvents(t, s, sbx)[len(before):]
	want := []string{"state.running<-ready", "state.idle<-running", "state.ready<-idle"}
	if strings.Join(events, ",") != strings.Join(want, ",") {
		t.Fatalf("state events = %v, want %v", events, want)
	}

	// Activity pushes at most once a minute.
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET expires_at = now() + interval '3599 seconds' WHERE id = $1`, sbx); err != nil {
		t.Fatalf("reset expires_at: %v", err)
	}
	if st, err := s.SyncAgentSandbox(t.Context(), own, sbx, db.AgentSandboxSync{Activity: true}); err != nil || st.DeadlinePushed {
		t.Fatalf("activity within a minute = %+v, %v; want no push", st, err)
	}
	// Not live: untouched.
	agentTestSetState(t, s, sbx, db.StateArchived)
	if st, err := s.SyncAgentSandbox(t.Context(), own, sbx, db.AgentSandboxSync{RunStarted: true}); err != nil || st.Changed || st.State != db.StateArchived {
		t.Fatalf("sync of a stopped sandbox = %+v, %v; want archived, unchanged", st, err)
	}
}

// TestAgentReaperSparesOnlyActiveRuns: past its deadline, a sandbox with a
// running run is spared while its agent was active in the last 10 minutes,
// and reaped once it went silent.
func TestAgentReaperSparesOnlyActiveRuns(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestLiveSandbox(t, s, own)
	q := agentTestPrompt(t, s, own, sbx, nil)
	agentTestHello(t, s, own, sbx, "boot-1")
	if _, err := s.MarkAgentCommandDelivered(t.Context(), own, sbx, q.Run.ID, "boot-1", nil); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	agentTestApply(t, s, own, sbx, "boot-1", time.Now(),
		agentTestItemRun(1, agentwire.RunUpdate{PromptID: q.Run.ID, Status: agentwire.PromptRunning}))
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET ttl_seconds = 60, expires_at = now() - interval '1 minute' WHERE id = $1`, sbx); err != nil {
		t.Fatalf("expire: %v", err)
	}
	if agentTestExpiring(t, s, sbx) {
		t.Fatalf("a sandbox whose run started just now is listed for auto-stop")
	}
	// Silent for 11 minutes: the run started long ago, no event, no text.
	for _, stmt := range []string{
		`UPDATE prompt_runs SET started_at = now() - interval '11 minutes' WHERE sandbox_id = $1`,
		`UPDATE agent_events SET updated_at = now() - interval '11 minutes' WHERE sandbox_id = $1`,
		`UPDATE agent_texts SET updated_at = now() - interval '11 minutes' WHERE sandbox_id = $1`,
	} {
		if _, err := s.Pool().Exec(t.Context(), stmt, sbx); err != nil {
			t.Fatalf("age: %v", err)
		}
	}
	if !agentTestExpiring(t, s, sbx) {
		t.Fatalf("a sandbox whose running run went silent is not listed for auto-stop")
	}
	// An event now: spared again.
	agentTestApply(t, s, own, sbx, "boot-1", time.Now(),
		agentTestItemEvent(2, agentTestResponse(t, "ev-1", q.Run.ConversationID, true, "working")))
	if agentTestExpiring(t, s, sbx) {
		t.Fatalf("a sandbox with recent agent activity is listed for auto-stop")
	}
	// No run running: listed, whatever the activity.
	agentTestApply(t, s, own, sbx, "boot-1", time.Now(),
		agentTestItemRun(3, agentwire.RunUpdate{PromptID: q.Run.ID, Status: agentwire.PromptFinished}))
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET expires_at = now() - interval '1 minute' WHERE id = $1`, sbx); err != nil {
		t.Fatalf("expire: %v", err)
	}
	if !agentTestExpiring(t, s, sbx) {
		t.Fatalf("an idle sandbox past its deadline is not listed")
	}
}

// TestAgentInterruptOfBoot: the lifecycle's interrupt ends only the runs of the
// boot it names, and the state follows in the same transaction.
func TestAgentInterruptOfBoot(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestLiveSandbox(t, s, own)
	agentTestHello(t, s, own, sbx, "boot-1")
	if boot, err := s.AgentBootOf(t.Context(), own, sbx); err != nil || boot != "boot-1" {
		t.Fatalf("AgentBootOf = %q, %v", boot, err)
	}
	// A reset: the new boot says hello and takes a run before the lifecycle
	// interrupts the old boot's.
	agentTestHello(t, s, own, sbx, "boot-2")
	q := agentTestPrompt(t, s, own, sbx, nil)
	if _, err := s.MarkAgentCommandDelivered(t.Context(), own, sbx, q.Run.ID, "boot-2", nil); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	agentTestApply(t, s, own, sbx, "boot-2", time.Now(),
		agentTestItemRun(1, agentwire.RunUpdate{PromptID: q.Run.ID, Status: agentwire.PromptRunning}))
	changes, err := s.InterruptAgentRunsOfBoot(t.Context(), own, sbx, "boot-1", "sandbox stopped")
	if err != nil || len(changes) != 0 {
		t.Fatalf("interrupt of the old boot = %v, %v; want nothing", changes, err)
	}
	if st := agentTestRunStatus(t, s, own, sbx, q.Run.ID); st != agentwire.PromptRunning {
		t.Fatalf("the new boot's run = %s, want running", st)
	}
	changes, err = s.InterruptAgentRunsOfBoot(t.Context(), own, sbx, "boot-2", "sandbox stopped")
	if err != nil || len(changes) != 1 {
		t.Fatalf("interrupt of the current boot = %v, %v", changes, err)
	}
	if st := agentTestSandboxState(t, s, own, sbx); st != db.StateIdle {
		t.Fatalf("state after the interrupt = %s, want idle", st)
	}
	if boot, err := s.AgentBootOf(t.Context(), own, agentTestLiveSandbox(t, s, own)); err != nil || boot != "" {
		t.Fatalf("AgentBootOf without a hello = %q, %v", boot, err)
	}
}

// TestAgentUnknownConversationDropped: a prompt to a conversation a copy did
// not have fails without running; the row its enqueue made goes, unless
// something else knows the conversation.
func TestAgentUnknownConversationDropped(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestLiveSandbox(t, s, own)
	known := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) { in.NewConversation = true })
	const missing = "0190c3a4-1b2c-7d3e-8f40-0000000000aa"
	q := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) {
		in.ConversationID, in.AllowUnknownConversation = missing, true
	})
	agentTestHello(t, s, own, sbx, "boot-1")
	for _, id := range []string{known.Run.ID, q.Run.ID} {
		if _, err := s.MarkAgentCommandDelivered(t.Context(), own, sbx, id, "boot-1", nil); err != nil {
			t.Fatalf("deliver: %v", err)
		}
	}
	agentTestApply(t, s, own, sbx, "boot-1", time.Now(),
		agentTestItemRun(1, agentwire.RunUpdate{PromptID: q.Run.ID, Status: agentwire.PromptFailed,
			Error: "conversation " + missing + " is unknown in this sandbox"}))
	if _, err := s.AgentConversationOf(t.Context(), own, sbx, missing); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("the unknown conversation's row = %v, want gone", err)
	}
	latest, found, err := s.LatestAgentConversation(t.Context(), own, sbx)
	if err != nil || !found || latest.ID != known.Run.ConversationID {
		t.Fatalf("latest conversation = %+v, %t, %v; want the known one", latest, found, err)
	}
	// A new conversation's prompt that fails before running keeps its row.
	fresh := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) { in.NewConversation = true })
	if _, err := s.MarkAgentCommandDelivered(t.Context(), own, sbx, fresh.Run.ID, "boot-1", nil); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	agentTestApply(t, s, own, sbx, "boot-1", time.Now(),
		agentTestItemRun(2, agentwire.RunUpdate{PromptID: fresh.Run.ID, Status: agentwire.PromptFailed, Error: "no harness"}))
	if _, err := s.AgentConversationOf(t.Context(), own, sbx, fresh.Run.ConversationID); err != nil {
		t.Fatalf("a new conversation's row = %v, want kept", err)
	}
}

// TestAgentSandboxIsCopy: a fork is a copy from its admission on, before its
// first boot; a sandbox restored from its own generation is not.
func TestAgentSandboxIsCopy(t *testing.T) {
	s, own := agentTestStore(t)
	source, gen := forkSourceReady(t, s, own)
	if copied, err := s.AgentSandboxIsCopy(t.Context(), own, source.ID); err != nil || copied {
		t.Fatalf("a fresh sandbox = %t, %v", copied, err)
	}
	// A resume or a move of its own disk sets restore_source_generation_id
	// too: that sandbox is no copy.
	genExec(t, s, `UPDATE sandboxes SET restore_source_generation_id = $2 WHERE id = $1`, source.ID, gen.ID)
	if copied, err := s.AgentSandboxIsCopy(t.Context(), own, source.ID); err != nil || copied {
		t.Fatalf("a sandbox restored from its own generation = %t, %v; want no copy", copied, err)
	}
	result, err := s.AdmitFork(t.Context(), forkAdmitParams(own, source.ID))
	if err != nil {
		t.Fatalf("admit fork: %v", err)
	}
	if copied, err := s.AgentSandboxIsCopy(t.Context(), own, result.Sandbox.ID); err != nil || !copied {
		t.Fatalf("a fork just admitted = %t, %v; want a copy", copied, err)
	}
	if _, err := s.AgentSandboxIsCopy(t.Context(), own, "bx_missing0"); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("a missing sandbox = %v, want not found", err)
	}
}

func TestAgentListEventsIn(t *testing.T) {
	s, own := agentTestStore(t)
	sbx := agentTestLiveSandbox(t, s, own)
	a := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) { in.WriteEvent = true; in.NewConversation = true })
	b := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) { in.WriteEvent = true; in.NewConversation = true })
	c := agentTestPrompt(t, s, own, sbx, func(in *db.AgentPromptInput) { in.WriteEvent = true; in.NewConversation = true })

	page, err := s.ListAgentEventsIn(t.Context(), own, sbx, db.AgentEventsQuery{Limit: 10},
		[]string{a.Run.ConversationID, c.Run.ConversationID})
	if err != nil {
		t.Fatalf("ListAgentEventsIn: %v", err)
	}
	got := map[string]bool{}
	for _, e := range page.Events {
		got[e.ConversationID] = true
	}
	if len(page.Events) != 2 || !got[a.Run.ConversationID] || !got[c.Run.ConversationID] || got[b.Run.ConversationID] {
		t.Fatalf("events of two conversations = %+v", page.Events)
	}
	one, err := s.ListAgentEventsIn(t.Context(), own, sbx, db.AgentEventsQuery{Limit: 1}, []string{b.Run.ConversationID})
	if err != nil || len(one.Events) != 1 || one.Events[0].ConversationID != b.Run.ConversationID {
		t.Fatalf("events of one conversation = %+v, %v", one.Events, err)
	}
}
