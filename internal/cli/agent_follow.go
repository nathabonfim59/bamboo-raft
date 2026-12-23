package cli

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode"
)

// Polling of a turn backs off from agentPollMin to agentPollMax (both capped
// by Options.PollInterval, which tests make short).
const (
	agentPollMin = 250 * time.Millisecond
	agentPollMax = 2 * time.Second
)

// agentFollower prints one prompt's work as it appears, by polling the events
// of its conversation after a cursor.
//
// An event the agent server replaces (the same id again) keeps its position,
// so a cursor that moved past it never sees the change. The follower therefore
// keeps its anchor in front of the oldest event that is still streaming, reads
// from there every round, and prints each event's text only once: what it has
// not printed yet is the part after what it printed before.
type agentFollower struct {
	a        *App
	client   APIClient
	sandbox  string
	promptID string
	// conversations filters the reads; empty reads every conversation.
	conversations []string
	// anchor is the cursor the next read starts after.
	anchor string

	// texts is the content printed so far of each response event (human mode).
	texts map[string]string
	// seen holds the events and tool calls already printed once.
	seen map[string]bool
	// atLineStart is whether the last byte written to stdout ended a line.
	atLineStart bool
	// lastText is the id of the response whose text was printed last.
	lastText string
}

// newAgentFollower starts a follower after cursor.
func newAgentFollower(a *App, client APIClient, sandbox, promptID, cursor string, conversations []string) *agentFollower {
	return &agentFollower{
		a: a, client: client, sandbox: sandbox, promptID: promptID,
		conversations: conversations, anchor: cursor,
		texts: map[string]string{}, seen: map[string]bool{}, atLineStart: true,
	}
}

// agentLatestCursor returns the cursor of the newest event of the sandbox, or
// "" when it has none.
func agentLatestCursor(ctx context.Context, client APIClient, sandbox string) (string, error) {
	events, _, err := agentReadEvents(ctx, client, sandbox, url.Values{"sort": {"desc"}, "limit": {"1"}})
	if err != nil || len(events) == 0 {
		return "", err
	}
	return events[0].cursor(), nil
}

// run follows the prompt until its run is done and returns its final status.
func (f *agentFollower) run(ctx context.Context) (string, error) {
	maxDelay := min(agentPollMax, f.a.opts.PollInterval)
	minDelay := min(agentPollMin, maxDelay)
	delay := minDelay
	for {
		// The run's status first: every event it wrote before it ended is then
		// in the read that follows.
		var run agentPromptRunResponse
		path := hostingSandboxPath(f.sandbox) + "/prompts/" + url.PathEscape(f.promptID)
		if err := agentCall(ctx, f.client, http.MethodGet, path, nil, nil, &run, agentTypePromptRun); err != nil {
			return "", err
		}
		events, err := agentReadEventsFrom(ctx, f.client, f.sandbox, f.anchor, f.conversations)
		if err != nil {
			return "", err
		}
		progressed, err := f.show(events)
		if err != nil {
			return "", err
		}
		if run.PromptRun.Done {
			return run.PromptRun.Status, f.endLine()
		}
		if progressed {
			delay = minDelay
		} else {
			delay = min(delay*2, maxDelay)
		}
		if err := sleepCtx(ctx, delay); err != nil {
			return "", err
		}
	}
}

// show prints what is new in events (oldest first, from the anchor) and moves
// the anchor in front of the oldest event that is still streaming, or after the
// last one. It reports whether anything was printed.
func (f *agentFollower) show(events []agentEvent) (bool, error) {
	progressed := false
	prev := f.anchor
	anchor := ""
	open := false
	for _, ev := range events {
		printed, err := f.showEvent(ev)
		if err != nil {
			return progressed, err
		}
		progressed = progressed || printed
		if ev.typ == "response" && ev.streaming() && !open {
			open = true
			anchor = prev
		}
		prev = ev.cursor()
	}
	switch {
	case open:
		f.anchor = anchor
	case len(events) > 0:
		f.anchor = prev
	}
	return progressed, nil
}

// showEvent prints one event and reports whether it printed anything.
func (f *agentFollower) showEvent(ev agentEvent) (bool, error) {
	if f.a.out.JSON {
		// A machine reader gets each event once, when it is whole: a streaming
		// partial is skipped, and the replaced event comes later with its text.
		if ev.streaming() || f.seen[ev.id] {
			return false, nil
		}
		f.seen[ev.id] = true
		return true, f.a.out.JSONLine(ev.raw)
	}
	switch ev.typ {
	case "response":
		return f.showResponse(ev)
	case "prompt":
		return false, nil
	case "steer":
		if f.seen[ev.id] {
			return false, nil
		}
		f.seen[ev.id] = true
		line := "steer: " + eventText(ev.str("message"))
		if mode := ev.str("mode"); mode != "" {
			line += " (" + eventText(mode) + ")"
		}
		return true, f.line(line)
	default:
		if f.seen[ev.id] {
			return false, nil
		}
		f.seen[ev.id] = true
		line := eventText(ev.typ)
		for _, member := range []string{"message", "content", "status"} {
			if text := ev.str(member); text != "" {
				line += ": " + eventText(text)
				break
			}
		}
		return true, f.line(line)
	}
}

// showResponse prints the text of a response event that was not printed yet,
// then its tool calls once each.
func (f *agentFollower) showResponse(ev agentEvent) (bool, error) {
	printed := false
	if content := ev.str("content"); content != "" {
		before := f.texts[ev.id]
		add := ""
		switch {
		case content == before:
		case strings.HasPrefix(content, before):
			add = content[len(before):]
		default:
			// The text was replaced by something that does not continue what
			// was printed: it cannot be taken back, so it follows on its own line.
			if err := f.ensureNewline(); err != nil {
				return false, err
			}
			add = content
		}
		f.texts[ev.id] = content
		if add != "" {
			if f.lastText != ev.id {
				if err := f.ensureNewline(); err != nil {
					return false, err
				}
			}
			f.lastText = ev.id
			if err := f.write(agentSafeText(add)); err != nil {
				return false, err
			}
			printed = true
		}
	}
	tools, _ := ev.data["tools"].([]any)
	for i, item := range tools {
		tool, _ := item.(map[string]any)
		key := ev.id + "#" + fmt.Sprint(i)
		for _, member := range []string{"id", "toolCallId", "tool_use_id", "callId"} {
			if id, _ := tool[member].(string); id != "" {
				key = ev.id + "#" + id
				break
			}
		}
		if f.seen[key] {
			continue
		}
		f.seen[key] = true
		if err := f.line(agentToolLine(tool)); err != nil {
			return printed, err
		}
		printed = true
	}
	return printed, nil
}

// agentToolLine is the one line a tool call shows: its name and the start of
// its input.
func agentToolLine(tool map[string]any) string {
	name := ""
	for _, member := range []string{"name", "tool", "toolName", "title"} {
		if s, _ := tool[member].(string); s != "" {
			name = s
			break
		}
	}
	if name == "" {
		name = "tool"
	}
	line := "tool: " + eventText(name)
	for _, member := range []string{"input", "arguments", "args", "command"} {
		value, ok := tool[member]
		if !ok || value == nil {
			continue
		}
		text, isString := value.(string)
		if !isString {
			raw, err := json.Marshal(value)
			if err != nil {
				break
			}
			text = string(raw)
		}
		if text = eventText(text); text != "" {
			line += " " + text
		}
		break
	}
	return line
}

// agentSafeText keeps text and newlines and drops every other control
// character, so agent output cannot drive the terminal.
func agentSafeText(s string) string {
	return strings.Map(func(r rune) rune {
		if r == '\n' || r == '\t' || !unicode.IsControl(r) {
			return r
		}
		return -1
	}, s)
}

// write writes text to stdout and tracks whether it ended a line.
func (f *agentFollower) write(text string) error {
	if text == "" {
		return nil
	}
	if _, err := fmt.Fprint(f.a.out.Stdout, text); err != nil {
		return fmt.Errorf("write output: %w", err)
	}
	f.atLineStart = strings.HasSuffix(text, "\n")
	return nil
}

// ensureNewline ends an unfinished line.
func (f *agentFollower) ensureNewline() error {
	if f.atLineStart {
		return nil
	}
	return f.write("\n")
}

// line writes one whole line, ending an unfinished one first.
func (f *agentFollower) line(text string) error {
	if err := f.ensureNewline(); err != nil {
		return err
	}
	f.lastText = ""
	return f.write(text + "\n")
}

// endLine ends the output with a newline in human mode.
func (f *agentFollower) endLine() error {
	if f.a.out.JSON {
		return nil
	}
	return f.ensureNewline()
}

// failureReason reads why a prompt failed from its prompt event: the event
// the agent server replaced keeps its place, so it is looked up by type. A
// failed lookup gives "".
func (f *agentFollower) failureReason(ctx context.Context) string {
	query := url.Values{"sort": {"desc"}, "limit": {"50"}, "type": {"prompt"}}
	for _, id := range f.conversations {
		query.Add("conversation", id)
	}
	events, _, err := agentReadEvents(ctx, f.client, f.sandbox, query)
	if err != nil {
		return ""
	}
	for _, ev := range events {
		if ev.id == f.promptID {
			return eventText(ev.str("error"))
		}
	}
	return ""
}
