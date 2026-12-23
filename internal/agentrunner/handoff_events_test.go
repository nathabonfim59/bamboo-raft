package agentrunner

import (
	"encoding/json/v2"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// TestHandoffStaysOutOfEvents checks that a handoff goes into the harness's
// prompt only: after a switch, the events of the run that got the handoff hold
// neither its text nor the full content of a tool result of the turn before
// (the server sweeps old tool results from its records after 7 days, so a
// handoff must not write them back).
func TestHandoffStaysOutOfEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cp := newFakeControlPlane()
		a := newFakeHarness(agentwire.ProviderClaude, true)
		b := newFakeHarness(agentwire.ProviderCodex, false)
		e := coreStart(t, cp, t.TempDir(), Options{Harnesses: []Harness{a, b}})
		conv := coreConv()

		var lines []string
		for i := range 40 {
			lines = append(lines, "BIG-RESULT-LINE-"+strings.Repeat("x", 40)+"-"+string(rune('a'+i%26)))
		}
		big := strings.Join(lines, "\n")
		if len(big) <= 1024 {
			t.Fatalf("the tool result is %d bytes, want over 1 KB", len(big))
		}
		handoffTurn(t, e, a, "p1", conv, true, "first prompt", "a-1", "A answers one",
			ToolCall{MessageID: "p1-msg", CallID: "c1", Name: "Bash", Input: []byte(`{"command":"ls"}`)},
			ToolResult{CallID: "c1", Content: big},
		)
		spec := handoffTurn(t, e, b, "p2", conv, false, "second prompt", "b-1", "B answers two",
			ToolCall{MessageID: "p2-msg", CallID: "c9", Name: "Bash", Input: []byte(`{"command":"pwd"}`)},
			ToolResult{CallID: "c9", Content: "B-OWN-OUTPUT"},
		)
		coreSettle() // the outbox goes to the control plane

		// The handoff exists, and holds the result only cut short.
		handoffMust(t, "handoff to B", spec.Prompt,
			[]string{handoffHeader, "User: first prompt", "BIG-RESULT-LINE-"}, []string{big})

		_, _, applied := cp.snapshot()
		var p2 []agentwire.SandboxEvent
		for _, it := range coreItems(applied, agentwire.ItemEvent) {
			if it.Event.TaskID == "p2" {
				p2 = append(p2, *it.Event)
			}
		}
		if len(p2) == 0 {
			t.Fatal("the run p2 wrote no event")
		}
		// Real events: its prompt, and a response event with its own tool result.
		var gotPrompt, gotTool bool
		for _, ev := range p2 {
			gotPrompt = gotPrompt || ev.Type == agentwire.EventPrompt
			gotTool = gotTool || (ev.Type == agentwire.EventResponse && strings.Contains(string(ev.Data), "B-OWN-OUTPUT"))
		}
		if !gotPrompt || !gotTool {
			t.Fatalf("events of p2: prompt %v, response with a tool result %v; want both", gotPrompt, gotTool)
		}
		for _, ev := range p2 {
			raw, err := json.Marshal(ev)
			if err != nil {
				t.Fatalf("encode event %s: %v", ev.ID, err)
			}
			handoffMust(t, "event "+ev.ID, string(raw), nil,
				[]string{handoffHeader, handoffSeparator, "User: first prompt", lines[len(lines)-1]})
		}
		if ev := coreLastEvent(applied, "p2"); ev == nil || !strings.Contains(string(ev.Data), "second prompt") {
			t.Fatalf("prompt event of p2 = %+v, want the user's prompt", ev)
		}
	})
}
