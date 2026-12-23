package agentrunner

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// handoffTurn sends a prompt, waits for the harness's turn, emits a session
// (when not empty), the happenings and a final message, finishes the turn
// and returns the spec the turn started with.
func handoffTurn(t *testing.T, e *coreEnv, h *fakeHarness, id, conv string, newConv bool, prompt, session, answer string, hs ...Happening) TurnSpec {
	t.Helper()
	e.prompt(id, conv, newConv, prompt, h.provider)
	tr := coreNextTurn(t, h)
	if session != "" {
		tr.emit(SessionLearned{ID: session})
	}
	tr.emit(hs...)
	tr.emit(MessageDone{MessageID: id + "-msg", Text: answer})
	tr.finish()
	synctest.Wait()
	return tr.spec
}

// handoffMeta loads a conversation's meta.
func handoffMeta(t *testing.T, e *coreEnv, conv string) *convMeta {
	t.Helper()
	m, err := e.r.store.load(conv)
	if err != nil {
		t.Fatalf("load meta: %v", err)
	}
	return m
}

// handoffMust checks that s holds every one of want and none of not.
func handoffMust(t *testing.T, what, s string, want, not []string) {
	t.Helper()
	for _, w := range want {
		if !strings.Contains(s, w) {
			t.Errorf("%s lacks %q:\n%s", what, w, s)
		}
	}
	for _, n := range not {
		if strings.Contains(s, n) {
			t.Errorf("%s holds %q:\n%s", what, n, s)
		}
	}
}

// TestHandoffSwitch switches a conversation between two harnesses: A->B
// hands B every turn of A and the new prompt, B again resumes B as before,
// B->A resumes A's session with only B's turns, the meta records what each
// session saw, and a restart of the agent server keeps it all.
func TestHandoffSwitch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		a := newFakeHarness(agentwire.ProviderClaude, true)
		b := newFakeHarness(agentwire.ProviderCodex, false)
		e := coreStart(t, newFakeControlPlane(), dir, Options{Harnesses: []Harness{a, b}})
		conv := coreConv()

		var result []string
		for i := range 10 {
			result = append(result, fmt.Sprintf("result line %d", i))
		}
		spec := handoffTurn(t, e, a, "p1", conv, true, "first prompt", "a-1", "A answers one",
			ToolCall{MessageID: "p1-msg", CallID: "c1", Name: "Bash", Input: []byte(`{"command": "ls -la"}`)},
			ToolResult{CallID: "c1", Content: strings.Join(result, "\n")},
			ToolCall{MessageID: "p1-msg", CallID: "c2", Name: "Read", Input: []byte(`{"path":"x"}`)},
			ToolResult{CallID: "c2", Content: "no such file", IsError: true},
			ToolCall{MessageID: "p1-msg", CallID: "c3", Name: "Shot"},
			ToolResult{CallID: "c3", Images: []Image{{MediaType: "image/png", Data: []byte("png-bytes-here")}}},
		)
		if spec.SessionID != "" || spec.Prompt != "first prompt" {
			t.Fatalf("first turn: session %q prompt %q", spec.SessionID, spec.Prompt)
		}

		// A -> B: B has no session; it gets A's turn and the prompt.
		spec = handoffTurn(t, e, b, "p2", conv, false, "second prompt", "b-1", "B answers two")
		if spec.SessionID != "" {
			t.Fatalf("switch to B: session %q, want a new one", spec.SessionID)
		}
		handoffMust(t, "handoff to B", spec.Prompt, []string{
			handoffHeader, "User: first prompt", "Assistant: A answers one",
			`Tool: Bash {"command":"ls -la"} -> ok`, "result line 0", "result line 2", "[result cut: 7 more lines]",
			`Tool: Read {"path":"x"} -> error`, "no such file", "Tool: Shot -> ok", "[image]",
			handoffSeparator + "\n\nsecond prompt",
		}, []string{"result line 3", "result line 9", "png-bytes-here", "cG5nLWJ5dGVz", "Earlier turns left out"})
		if !strings.HasSuffix(spec.Prompt, "\n\nsecond prompt") {
			t.Fatalf("handoff to B does not end with the prompt:\n%s", spec.Prompt)
		}

		// B again: its session saw every turn; it resumes as before.
		spec = handoffTurn(t, e, b, "p3", conv, false, "third prompt", "", "B answers three")
		if spec.SessionID != "b-1" || spec.Prompt != "third prompt" {
			t.Fatalf("B again: session %q prompt %q", spec.SessionID, spec.Prompt)
		}

		// B -> A: A's session is stale; it is resumed with B's turns only.
		spec = handoffTurn(t, e, a, "p4", conv, false, "fourth prompt", "", "A answers four")
		if spec.SessionID != "a-1" {
			t.Fatalf("back to A: session %q, want a-1", spec.SessionID)
		}
		handoffMust(t, "handoff back to A", spec.Prompt, []string{
			"User: second prompt", "Assistant: B answers two", "User: third prompt", "Assistant: B answers three",
			handoffSeparator + "\n\nfourth prompt",
		}, []string{"first prompt", "A answers one", "Bash"})
		if strings.Index(spec.Prompt, "second prompt") > strings.Index(spec.Prompt, "third prompt") {
			t.Fatal("handoff back to A: turns not oldest first")
		}
		// Should the resume be refused, a new session gets every turn.
		handoffMust(t, "fresh prompt back to A", spec.FreshPrompt, []string{
			"User: first prompt", "User: second prompt", "User: third prompt", handoffSeparator + "\n\nfourth prompt",
		}, nil)

		m := handoffMeta(t, e, conv)
		if got := m.Seen[agentwire.ProviderClaude]; got != (sessionMark{Session: "a-1", Turn: "p4"}) {
			t.Errorf("seen by A = %+v", got)
		}
		if got := m.Seen[agentwire.ProviderCodex]; got != (sessionMark{Session: "b-1", Turn: "p3"}) {
			t.Errorf("seen by B = %+v", got)
		}
		want := []handoffRecord{
			{RunID: "p2", ToHarness: agentwire.ProviderCodex, handoffMark: handoffMark{FromHarness: agentwire.ProviderClaude, Turns: 1}},
			{RunID: "p4", ToHarness: agentwire.ProviderClaude, Resumed: true, handoffMark: handoffMark{FromHarness: agentwire.ProviderCodex, Turns: 2}},
		}
		if fmt.Sprint(m.Handoffs) != fmt.Sprint(want) {
			t.Errorf("handoffs = %+v, want %+v", m.Handoffs, want)
		}
		if logs := e.logs.String(); !strings.Contains(logs, "agent handoff") || strings.Contains(logs, "second prompt") {
			t.Errorf("log of the handoff: has the line %v, holds prompt text %v",
				strings.Contains(logs, "agent handoff"), strings.Contains(logs, "second prompt"))
		}
		e.stop()

		// After a restart: B's session is stale by A's p4 only.
		e2 := coreStart(t, newFakeControlPlane(), dir, Options{Harnesses: []Harness{a, b}})
		spec = handoffTurn(t, e2, b, "p5", conv, false, "fifth prompt", "", "B answers five")
		if spec.SessionID != "b-1" {
			t.Fatalf("after restart: session %q, want b-1", spec.SessionID)
		}
		handoffMust(t, "handoff after restart", spec.Prompt,
			[]string{"User: fourth prompt", "Assistant: A answers four", "fifth prompt"},
			[]string{"third prompt", "second prompt", "first prompt"})
	})
}

// TestHandoffBudget cuts the oldest turns to the budget and says how many.
func TestHandoffBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newFakeHarness(agentwire.ProviderClaude, true)
		b := newFakeHarness(agentwire.ProviderCodex, false)
		e := coreStart(t, newFakeControlPlane(), "", Options{Harnesses: []Harness{a, b}})
		// The frame, two turns of 189 bytes (and a newline each), not three.
		e.r.handoffTokens = (len(handoffHeader) + len(handoffSeparator) + 480) / bytesPerToken
		conv := coreConv()
		pad := strings.Repeat("x", 150)
		for i := range 3 {
			handoffTurn(t, e, a, fmt.Sprintf("p%d", i), conv, i == 0, fmt.Sprintf("turn-%d %s", i, pad), "a-1", fmt.Sprintf("ans-%d", i))
		}
		spec := handoffTurn(t, e, b, "pb", conv, false, "switch", "", "ok")
		handoffMust(t, "handoff", spec.Prompt,
			[]string{"Earlier turns left out: 1.", "turn-1 ", "ans-1", "turn-2 ", "ans-2", "\n\nswitch"},
			[]string{"turn-0", "ans-0"})
		if strings.Index(spec.Prompt, "turn-1") > strings.Index(spec.Prompt, "turn-2") {
			t.Fatal("kept turns not oldest first")
		}
		if n := len(strings.TrimSuffix(spec.Prompt, "switch")); n > e.r.handoffTokens*bytesPerToken {
			t.Fatalf("the handoff is %d bytes, over the budget", n)
		}
		hs := handoffMeta(t, e, conv).Handoffs
		if len(hs) != 1 || hs[0].Turns != 2 || hs[0].CutTurns != 1 {
			t.Fatalf("handoffs = %+v", hs)
		}
	})
}

// TestHandoffBigTurn cuts the middle of a single turn over the budget.
func TestHandoffBigTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newFakeHarness(agentwire.ProviderClaude, true)
		b := newFakeHarness(agentwire.ProviderCodex, false)
		e := coreStart(t, newFakeControlPlane(), "", Options{Harnesses: []Harness{a, b}})
		e.r.handoffTokens = (len(handoffHeader) + len(handoffSeparator) + 400) / bytesPerToken
		conv := coreConv()
		handoffTurn(t, e, a, "p1", conv, true, "HEAD-OF-PROMPT "+strings.Repeat("m", 4000)+" TAIL-OF-PROMPT", "a-1", "fine")
		spec := handoffTurn(t, e, b, "p2", conv, false, "next", "", "ok")
		handoffMust(t, "handoff", spec.Prompt,
			[]string{"HEAD-OF-PROMPT", "TAIL-OF-PROMPT", "bytes of this turn left out", "\n\nnext"},
			[]string{"Earlier turns left out"})
		if n := len(strings.TrimSuffix(spec.Prompt, "next")); n > e.r.handoffTokens*bytesPerToken {
			t.Fatalf("the handoff is %d bytes, over the budget", n)
		}
		if hs := handoffMeta(t, e, conv).Handoffs; len(hs) != 1 || hs[0].Turns != 1 || hs[0].CutTurns != 0 {
			t.Fatalf("handoffs = %+v", hs)
		}
	})
}

// TestHandoffFailedRunKeepsSession: a run that never reached its harness
// does not make the session stale, so the next prompt on that harness
// resumes it as before.
func TestHandoffFailedRunKeepsSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newFakeHarness(agentwire.ProviderClaude, true)
		e := coreStart(t, newFakeControlPlane(), "", Options{Harnesses: []Harness{a}})
		conv := coreConv()
		handoffTurn(t, e, a, "p1", conv, true, "one", "a-1", "fine")
		a.mu.Lock()
		a.startErr = fmt.Errorf("no start")
		a.mu.Unlock()
		e.prompt("p2", conv, false, "two", agentwire.ProviderClaude)
		coreSettle()
		a.mu.Lock()
		a.startErr = nil
		a.mu.Unlock()
		spec := handoffTurn(t, e, a, "p3", conv, false, "three", "", "fine")
		if spec.SessionID != "a-1" || spec.Prompt != "three" {
			t.Fatalf("after a failed run: session %q prompt %q", spec.SessionID, spec.Prompt)
		}
	})
}

// handoffFreshMark stands for the full handoff an adapter's new session
// gets when a resume is refused.
const handoffFreshMark = "FRESH-FULL-HISTORY"

// handoffSentFresh checks that a fake harness was sent handoffFreshMark.
func handoffSentFresh(t *testing.T, stdin []string) {
	t.Helper()
	if !slices.ContainsFunc(stdin, func(l string) bool { return strings.Contains(l, handoffFreshMark) }) {
		t.Fatalf("the new session did not get the fresh prompt: stdin %q", stdin)
	}
}

// TestHandoffSameHarnessNoSession: turns that ran only on the run's own
// harness, without a session, are not handed over (the four runner tests'
// case); once another harness ran, every turn is, the harness's own failed
// one included.
func TestHandoffSameHarnessNoSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newFakeHarness(agentwire.ProviderClaude, true)
		b := newFakeHarness(agentwire.ProviderCodex, false)
		e := coreStart(t, newFakeControlPlane(), "", Options{Harnesses: []Harness{a, b}})
		conv := coreConv()
		e.prompt("p1", conv, true, "one", agentwire.ProviderClaude)
		coreNextTurn(t, a).end(TurnEnded{Status: agentwire.PromptFailed, Error: "boom"})
		synctest.Wait()
		if spec := handoffTurn(t, e, a, "p2", conv, false, "two", "", "fine"); spec.Prompt != "two" || spec.SessionID != "" {
			t.Fatalf("same harness, no session: prompt %q session %q", spec.Prompt, spec.SessionID)
		}
		spec := handoffTurn(t, e, b, "p3", conv, false, "three", "", "ok")
		handoffMust(t, "handoff to B", spec.Prompt, []string{"User: one", "(The turn failed: boom)", "User: two", "\n\nthree"}, nil)
		spec = handoffTurn(t, e, a, "p4", conv, false, "four", "", "ok")
		handoffMust(t, "handoff back to A", spec.Prompt,
			[]string{"User: one", "(The turn failed: boom)", "User: two", "User: three", "\n\nfour"}, nil)
		for _, h := range handoffMeta(t, e, conv).Handoffs {
			if h.FromHarness == h.ToHarness || h.FromHarness == "" {
				t.Fatalf("handoff %+v: from must be another harness", h)
			}
		}
		if hs := handoffMeta(t, e, conv).Handoffs; len(hs) != 2 {
			t.Fatalf("handoffs = %+v, want p3 and p4", hs)
		}
	})
}

// TestHandoffResumeRefused: a stale session resumed with part of the
// conversation also gets the full handoff, for a new session should the
// resume be refused; the new session the harness reports is then the one
// that saw the run.
func TestHandoffResumeRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newFakeHarness(agentwire.ProviderClaude, true)
		b := newFakeHarness(agentwire.ProviderCodex, false)
		e := coreStart(t, newFakeControlPlane(), "", Options{Harnesses: []Harness{a, b}})
		conv := coreConv()
		handoffTurn(t, e, a, "p1", conv, true, "first", "a-1", "one")
		handoffTurn(t, e, b, "p2", conv, false, "second", "b-1", "two")
		// The fake's resume is refused: it reports a new session.
		spec := handoffTurn(t, e, a, "p3", conv, false, "third", "a-2", "three")
		if spec.SessionID != "a-1" {
			t.Fatalf("session = %q, want a-1 resumed", spec.SessionID)
		}
		handoffMust(t, "partial handoff", spec.Prompt, []string{"User: second", "\n\nthird"}, []string{"User: first"})
		handoffMust(t, "fresh prompt", spec.FreshPrompt, []string{"User: first", "User: second", handoffSeparator + "\n\nthird"}, nil)
		if got := handoffMeta(t, e, conv).Seen[agentwire.ProviderClaude]; got != (sessionMark{Session: "a-2", Turn: "p3"}) {
			t.Fatalf("seen by A = %+v", got)
		}
		// A turn without a handoff carries no fresh prompt.
		if spec := handoffTurn(t, e, a, "p4", conv, false, "fourth", "", "four"); spec.FreshPrompt != "" || spec.Prompt != "fourth" || spec.SessionID != "a-2" {
			t.Fatalf("next turn on A: %+v", spec)
		}
	})
}

// TestHandoffSteersGrouped: every steer goes with the run it steered: one
// held during the install, a native one before the run's first message, and
// one of the run after a late turn; a late steer is a turn of its own.
func TestHandoffSteersGrouped(t *testing.T) {
	t.Run("held during install", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			a := newFakeHarness(agentwire.ProviderClaude, false)
			a.installed, a.installGate = false, make(chan struct{})
			b := newFakeHarness(agentwire.ProviderCodex, false)
			e := coreStart(t, newFakeControlPlane(), "", Options{Harnesses: []Harness{a, b}})
			conv := coreConv()
			e.prompt("p1", conv, true, "first", agentwire.ProviderClaude)
			if status, _, _ := e.steer("s1", conv, "STEER-ONE"); status != 200 {
				t.Fatalf("steer: %d", status)
			}
			close(a.installGate)
			synctest.Wait()
			tr := coreNextTurn(t, a)
			tr.emit(MessageDone{MessageID: "m1", Text: "one"})
			tr.finish()
			synctest.Wait()
			spec := handoffTurn(t, e, b, "p2", conv, false, "second", "", "ok")
			handoffSteersCheck(t, e, conv, spec.Prompt, 1, "User: first", "STEER-ONE")
		})
	})
	t.Run("native before the first message", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			a := newFakeHarness(agentwire.ProviderClaude, true)
			b := newFakeHarness(agentwire.ProviderCodex, false)
			e := coreStart(t, newFakeControlPlane(), "", Options{Harnesses: []Harness{a, b}})
			conv := coreConv()
			e.prompt("p1", conv, true, "first", agentwire.ProviderClaude)
			tr := coreNextTurn(t, a)
			if status, _, _ := e.steer("s1", conv, "STEER-ONE"); status != 200 {
				t.Fatalf("steer: %d", status)
			}
			tr.emit(MessageDone{MessageID: "m1", Text: "one"})
			tr.finish()
			synctest.Wait()
			spec := handoffTurn(t, e, b, "p2", conv, false, "second", "", "ok")
			handoffSteersCheck(t, e, conv, spec.Prompt, 1, "User: first", "STEER-ONE")
		})
	})
	t.Run("late, then the next run's", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			a := newFakeHarness(agentwire.ProviderClaude, true)
			b := newFakeHarness(agentwire.ProviderCodex, false)
			e := coreStart(t, newFakeControlPlane(), "", Options{Harnesses: []Harness{a, b}})
			conv := coreConv()
			handoffTurn(t, e, a, "p1", conv, true, "first", "", "one")
			status, res, _ := e.steer("s1", conv, "LATE-STEER")
			if status != 200 || res.Mode != agentwire.SteerLate {
				t.Fatalf("late steer: %d %+v", status, res)
			}
			tr := coreNextTurn(t, a)
			tr.emit(MessageDone{MessageID: "m-late", Text: "late answer"})
			tr.finish()
			synctest.Wait()
			e.prompt("p2", conv, false, "second", agentwire.ProviderClaude)
			tr = coreNextTurn(t, a)
			if status, _, _ := e.steer("s2", conv, "STEER-TWO"); status != 200 {
				t.Fatalf("steer: %d", status)
			}
			tr.emit(MessageDone{MessageID: "m2", Text: "two"})
			tr.finish()
			synctest.Wait()
			spec := handoffTurn(t, e, b, "p3", conv, false, "third", "", "ok")
			handoffSteersCheck(t, e, conv, spec.Prompt, 3, "User: second", "STEER-TWO")
			handoffMust(t, "handoff", spec.Prompt, []string{"## Turn\nUser: LATE-STEER\nAssistant: late answer\n"}, nil)
			if i, j := strings.Index(spec.Prompt, "User: first"), strings.Index(spec.Prompt, "User: LATE-STEER"); i < 0 || j < i {
				t.Fatalf("the late turn is not after the first:\n%s", spec.Prompt)
			}
		})
	})
}

// handoffSteersCheck checks that a handoff has turns turns, and that steer
// is in the turn that starts with prompt (before that turn's end).
func handoffSteersCheck(t *testing.T, e *coreEnv, conv, handoff string, turns int, prompt, steer string) {
	t.Helper()
	at := strings.Index(handoff, prompt)
	if at < 0 {
		t.Fatalf("handoff lacks %q:\n%s", prompt, handoff)
	}
	block := handoff[at:]
	if end := strings.Index(block, "## Turn"); end >= 0 {
		block = block[:end]
	}
	if !strings.Contains(block, "User (during the turn): "+steer) {
		t.Fatalf("the steer %q is not in the turn of %q:\n%s", steer, prompt, handoff)
	}
	hs := handoffMeta(t, e, conv).Handoffs
	if len(hs) == 0 || hs[len(hs)-1].Turns != turns {
		t.Fatalf("handoffs = %+v, want %d turns in the last", hs, turns)
	}
}

// TestHandoffSeenUnknownRun: a session whose Seen turn is not among the
// runs (the agent server stopped before it was listed) is dropped and a new
// session gets every turn, never a resume with all of them.
func TestHandoffSeenUnknownRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newFakeHarness(agentwire.ProviderClaude, true)
		b := newFakeHarness(agentwire.ProviderCodex, false)
		e := coreStart(t, newFakeControlPlane(), "", Options{Harnesses: []Harness{a, b}})
		conv := coreConv()
		handoffTurn(t, e, a, "p1", conv, true, "first", "a-1", "one")
		handoffTurn(t, e, b, "p2", conv, false, "second", "b-1", "two")
		m := handoffMeta(t, e, conv)
		m.Seen[agentwire.ProviderClaude] = sessionMark{Session: "a-1", Turn: "run-gone"}
		if err := e.r.store.save(m); err != nil {
			t.Fatal(err)
		}
		spec := handoffTurn(t, e, a, "p3", conv, false, "third", "a-3", "three")
		if spec.SessionID != "" || spec.FreshPrompt != "" {
			t.Fatalf("session %q fresh %q: want a new session", spec.SessionID, spec.FreshPrompt)
		}
		handoffMust(t, "handoff", spec.Prompt, []string{"User: first", "User: second", "\n\nthird"}, nil)
		if got := handoffMeta(t, e, conv).Seen[agentwire.ProviderClaude]; got != (sessionMark{Session: "a-3", Turn: "p3"}) {
			t.Fatalf("seen by A = %+v", got)
		}
	})
}

// TestHandoffSeenWhenAccepted: a run's turn is seen by its session as soon
// as the harness produced an event for it, before the run ends, so that a
// restart in the middle of the run hands nothing over twice.
func TestHandoffSeenWhenAccepted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newFakeHarness(agentwire.ProviderClaude, true)
		b := newFakeHarness(agentwire.ProviderCodex, false)
		e := coreStart(t, newFakeControlPlane(), "", Options{Harnesses: []Harness{a, b}})
		conv := coreConv()
		handoffTurn(t, e, a, "p1", conv, true, "first", "a-1", "one")
		handoffTurn(t, e, b, "p2", conv, false, "second", "b-1", "two")
		e.prompt("p3", conv, false, "third", agentwire.ProviderClaude)
		tr := coreNextTurn(t, a)
		tr.emit(TurnStarted{})
		synctest.Wait()
		if got := handoffMeta(t, e, conv).Seen[agentwire.ProviderClaude]; got.Turn != "p1" {
			t.Fatalf("seen by A after TurnStarted alone = %+v, want p1", got)
		}
		tr.emit(TextDelta{MessageID: "m3", Text: "thr"})
		synctest.Wait()
		if got := handoffMeta(t, e, conv).Seen[agentwire.ProviderClaude]; got != (sessionMark{Session: "a-1", Turn: "p3"}) {
			t.Fatalf("seen by A after the first event = %+v", got)
		}
		tr.finish()
		synctest.Wait()
	})
}

// TestHandoffFailedTurnNotSeen: a turn that carried a handoff and failed
// before the harness produced any event does not count as seen: the next
// run hands the turns over again.
func TestHandoffFailedTurnNotSeen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newFakeHarness(agentwire.ProviderClaude, true)
		b := newFakeHarness(agentwire.ProviderCodex, false)
		e := coreStart(t, newFakeControlPlane(), "", Options{Harnesses: []Harness{a, b}})
		conv := coreConv()
		handoffTurn(t, e, a, "p1", conv, true, "first", "a-1", "one")
		handoffTurn(t, e, b, "p2", conv, false, "second", "b-1", "two")
		e.prompt("p3", conv, false, "third", agentwire.ProviderClaude)
		tr := coreNextTurn(t, a)
		tr.emit(TurnStarted{})
		tr.end(TurnEnded{Status: agentwire.PromptFailed, Error: "not logged in"})
		synctest.Wait()
		if got := handoffMeta(t, e, conv).Seen[agentwire.ProviderClaude]; got != (sessionMark{Session: "a-1", Turn: "p1"}) {
			t.Fatalf("seen by A after a failed turn = %+v, want p1", got)
		}
		spec := handoffTurn(t, e, a, "p4", conv, false, "fourth", "", "four")
		handoffMust(t, "handoff after the failed turn", spec.Prompt,
			[]string{"User: second", "User: third", "(The turn failed: not logged in)", "\n\nfourth"}, []string{"User: first"})
	})
}

// TestHandoffCutMiddle: a cut turn fits its room and its marker says
// exactly how many bytes were left out.
func TestHandoffCutMiddle(t *testing.T) {
	s := "HEAD" + strings.Repeat("é", 2000) + "TAIL"
	for _, n := range []int{100, 300, 1000} {
		out := cutMiddle(s, n)
		if len(out) > n {
			t.Fatalf("cutMiddle(%d) is %d bytes", n, len(out))
		}
		m := regexp.MustCompile(`\n\[… (\d+) bytes of this turn left out …\]\n`).FindStringSubmatchIndex(out)
		if m == nil {
			t.Fatalf("cutMiddle(%d) has no marker: %q", n, out)
		}
		left, _ := strconv.Atoi(out[m[2]:m[3]])
		if kept := len(out) - (m[1] - m[0]); kept+left != len(s) {
			t.Fatalf("cutMiddle(%d): kept %d + left out %d != %d", n, kept, left, len(s))
		}
	}
}
