package agentrunner

import (
	"bufio"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// A harness switch. The transcript is the conversation; a harness's native
// session is only a cache of it per (conversation, harness). A run whose
// harness has not seen turns that ran on another harness starts with a
// handoff: the turns it missed, as plain text, before the prompt.
//
// runs.jsonl, beside the transcript, lists the conversation's runs in the
// order they started, each with its harness, and which run each steer
// belongs to; it orders the transcript's events into turns exactly.
// convMeta.Seen records, per harness, its session and the last run (turn)
// that session saw: it is set once the harness accepted a run's prompt
// (the run produced an event) and the session is known.
//
// When a run starts on harness P:
//
//   - The turns P's session has not seen are those after its Seen turn; all
//     of them when P has no session, or when what its session saw is
//     unknown (no Seen for it, or a Seen turn that is not among the runs:
//     the agent server stopped before the run was recorded).
//   - If none of those ran on another harness, nothing is handed over: the
//     run resumes P's session (or starts one) with its prompt alone, as
//     before. Turns that ran on P only, without leaving a session (a first
//     prompt that failed), are not handed over.
//   - Otherwise the run starts with a handoff. A session whose Seen turn is
//     known is resumed with the turns after it: it keeps what the harness
//     has natively (tool results in full, its context cache) and reads only
//     what is new. Its turn also carries the full handoff
//     ([TurnSpec].FreshPrompt), which the adapter sends instead when the
//     resume is refused and it starts a new session. A session whose Seen
//     turn is unknown is dropped and a new one gets every turn, as resuming
//     it with every turn could repeat what it saw.
//
// A switch never drops another harness's session; a session of P itself is
// dropped only when what it saw is unknown and a handoff is due.

// Handoff limits.
const (
	// defaultHandoffTokens is the budget of a handoff (header, turns and
	// separator; not the new prompt). Our smallest default context window
	// is 128k tokens; 24k leaves the room a harness needs for its system
	// prompt and tool definitions (often 20k to 40k) and for the turn's
	// own work, while keeping several turns.
	defaultHandoffTokens = 24_000
	// bytesPerToken estimates tokens from bytes.
	bytesPerToken = 4
	// handoffArgBytes bounds a tool call's argument summary.
	handoffArgBytes = 160
	// handoffResultLines and handoffLineBytes bound what a tool result
	// shows: its first lines, each cut.
	handoffResultLines = 3
	handoffLineBytes   = 200
	// minTurnBytes is the least room a handoff's newest turn gets, however
	// small the budget.
	minTurnBytes = 256
	// maxHandoffRecords bounds convMeta.Handoffs.
	maxHandoffRecords = 32
)

// handoffHeader starts a handoff.
const handoffHeader = "This conversation started on other agent harnesses. " +
	"What follows is its history that you have not seen, oldest turn first: " +
	"the user's prompts, the assistant's final text and its tool calls " +
	"(tool results are shortened)."

// handoffCutLine says how many earlier turns a handoff left out.
const handoffCutLine = "Earlier turns left out: %d.\n"

// handoffSeparator ends a handoff's history; the new prompt follows.
const handoffSeparator = "--- End of the history. The new prompt follows. ---"

// runsName is the conversation's list of runs and steers.
const runsName = "runs.jsonl"

// runRef is a line of runs.jsonl: a run that started (Run, Harness), or the
// run a steer belongs to (Steer, Run).
type runRef struct {
	Run     string             `json:"run"`
	Harness agentwire.Provider `json:"harness,omitempty"`
	Steer   string             `json:"steer,omitempty"`
}

// appendRun adds a line to a conversation's runs.jsonl.
func (t *transcripts) appendRun(convID string, ref runRef) error {
	if !validConvID(convID) {
		return errors.New("runs: not a conversation id")
	}
	line, err := json.Marshal(&ref)
	if err != nil {
		return fmt.Errorf("runs: encode: %w", err)
	}
	if err := appendLine(t.root, convID+"/"+runsName, line); err != nil {
		return fmt.Errorf("runs: %w", err)
	}
	return nil
}

// convRuns is what runs.jsonl says: the runs in the order they started,
// the harness of each and the run of each steer.
type convRuns struct {
	order   []string
	harness map[string]agentwire.Provider
	steer   map[string]string
}

// readRuns reads a conversation's runs.jsonl; a missing file (a
// conversation from before it was kept) is empty.
func (t *transcripts) readRuns(convID string) (*convRuns, error) {
	out := &convRuns{harness: make(map[string]agentwire.Provider), steer: make(map[string]string)}
	err := t.scanLines(convID, runsName, func(line []byte) {
		var ref runRef
		if json.Unmarshal(line, &ref) != nil || ref.Run == "" {
			return
		}
		if ref.Steer != "" {
			out.steer[ref.Steer] = ref.Run
			return
		}
		if _, ok := out.harness[ref.Run]; !ok {
			out.order = append(out.order, ref.Run)
		}
		out.harness[ref.Run] = ref.Harness
	})
	return out, err
}

// scanLines calls f with every line of a file of a conversation; a missing
// file has none.
func (t *transcripts) scanLines(convID, name string, f func([]byte)) error {
	if !validConvID(convID) {
		return errors.New("conversation: not a conversation id")
	}
	file, err := t.root.Open(convID + "/" + name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("conversation: %w", err)
	}
	defer file.Close()
	sc := bufio.NewScanner(file)
	sc.Buffer(nil, 4*agentwire.MaxEventBytes)
	for sc.Scan() {
		f(sc.Bytes())
	}
	if err := sc.Err(); err != nil {
		return fmt.Errorf("conversation: %s: %w", name, err)
	}
	return nil
}

// readEvents reads a conversation's transcript: every event once, at the
// position of its first line, in the form of its last line. A line that is
// not an event is skipped. A missing transcript is empty.
func (t *transcripts) readEvents(convID string) ([]agentwire.SandboxEvent, error) {
	var out []agentwire.SandboxEvent
	at := make(map[string]int)
	err := t.scanLines(convID, transcriptName, func(line []byte) {
		var ev agentwire.SandboxEvent
		if json.Unmarshal(line, &ev) != nil || ev.ID == "" {
			return
		}
		if i, ok := at[ev.ID]; ok {
			out[i] = ev
			return
		}
		at[ev.ID] = len(out)
		out = append(out, ev)
	})
	return out, err
}

// sessionMark is what a harness's native session of a conversation has seen:
// every turn up to and including Turn (a run id: a prompt id, or the steer
// id of a late turn).
type sessionMark struct {
	Session string `json:"session"`
	Turn    string `json:"turn"`
}

// handoffPlan is what the runner knows of a run's harness when the run
// starts (startRun), and what it decided (handoffInput).
type handoffPlan struct {
	// From startRun: whether the conversation had runs before, whether
	// they predate runs.jsonl (legacy), the harness of the last one, and
	// the run's harness's session and Seen.
	earlier     bool
	legacy      bool
	prevHarness agentwire.Provider
	session     string
	mark        sessionMark
	marked      bool

	// resumed is the session resumed with a partial handoff, for the
	// record.
	resumed bool
}

// planRunLocked notes what a starting run's handoff depends on, records the
// run as the conversation's last one (m is saved by the caller) and lists
// it in runs.jsonl. For a prompt run it is called before m records the
// run's harness.
func (r *Runner) planRunLocked(ru *run, m *convMeta) {
	p := ru.cmd.Provider
	mark, marked := m.Seen[p]
	ru.handoff = handoffPlan{
		earlier:     m.LastRun != "" || m.Prompts > 0,
		legacy:      m.LastRun == "" && m.Prompts > 0,
		prevHarness: m.LastHarness,
		session:     m.Sessions[p],
		mark:        mark,
		marked:      marked,
	}
	m.LastRun = ru.id
	if err := r.store.appendRun(m.ID, runRef{Run: ru.id, Harness: p}); err != nil {
		r.log.Warn("agent conversation: run not listed", "conversation", m.ID, "err", err)
	}
}

// noteSteerLocked lists in runs.jsonl the run a steer belongs to (a late
// steer is its own run).
func (r *Runner) noteSteerLocked(convID, steerID, runID string) {
	if err := r.store.appendRun(convID, runRef{Run: runID, Steer: steerID}); err != nil {
		r.log.Warn("agent conversation: steer not listed", "conversation", convID, "err", err)
	}
}

// acceptedLocked records that the run's harness accepted its prompt (the
// run produced an event): from now on its session has seen the run. Called
// again when the session becomes known.
func (r *Runner) acceptedLocked(ru *run) {
	ru.accepted = true
	m, err := r.store.load(ru.cmd.ConversationID)
	if err != nil {
		return
	}
	p := ru.cmd.Provider
	sess := m.Sessions[p]
	mark := sessionMark{Session: sess, Turn: ru.id}
	if sess == "" || m.Seen[p] == mark {
		return
	}
	if m.Seen == nil {
		m.Seen = make(map[agentwire.Provider]sessionMark)
	}
	m.Seen[p] = mark
	if err := r.store.save(m); err != nil {
		r.log.Warn("agent conversation: session not saved", "conversation", m.ID, "err", err)
	}
}

// eventful reports whether a happening becomes an event: the harness took
// the prompt and worked on it.
func eventful(h Happening) bool {
	switch h.(type) {
	case TextDelta, MessageDone, ToolCall, ToolResult, UsageLimit, Compaction:
		return true
	}
	return false
}

// handoffMark is what a run that started with a handoff records: the
// harness the conversation came from, the turns handed over and the earlier
// ones the budget left out. It stays with the agent server (convMeta); it is
// never part of an event's data.
type handoffMark struct {
	FromHarness agentwire.Provider `json:"fromHarness,omitempty"`
	Turns       int                `json:"turns"`
	CutTurns    int                `json:"cutTurns"`
}

// handoffRecord is a handoff of one run, in convMeta.Handoffs.
type handoffRecord struct {
	RunID     string             `json:"runId"`
	ToHarness agentwire.Provider `json:"toHarness"`
	Resumed   bool               `json:"resumed,omitzero"`
	handoffMark
}

// recordHandoff keeps a run's handoff in its conversation's meta: the one
// place the marker is set.
func (r *Runner) recordHandoff(ru *run, mark *handoffMark) {
	r.mu.Lock()
	defer r.mu.Unlock()
	m, err := r.store.load(ru.cmd.ConversationID)
	if err != nil {
		return
	}
	m.Handoffs = append(m.Handoffs, handoffRecord{
		RunID: ru.id, ToHarness: ru.cmd.Provider, Resumed: ru.handoff.resumed, handoffMark: *mark,
	})
	if over := len(m.Handoffs) - maxHandoffRecords; over > 0 {
		m.Handoffs = slices.Delete(m.Handoffs, 0, over)
	}
	if err := r.store.save(m); err != nil {
		r.log.Warn("agent conversation: handoff not saved", "conversation", m.ID, "err", err)
	}
}

// dropSession forgets the run's harness's session when it is still sess,
// so that the run starts a new one.
func (r *Runner) dropSession(ru *run, sess string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	m, err := r.store.load(ru.cmd.ConversationID)
	if err != nil {
		return
	}
	p := ru.cmd.Provider
	if m.Sessions[p] != sess {
		return
	}
	delete(m.Sessions, p)
	delete(m.Seen, p)
	if err := r.store.save(m); err != nil {
		r.log.Warn("agent conversation: session not saved", "conversation", m.ID, "err", err)
	}
}

// hoTurn is one turn of the transcript as a handoff shows it: a run (a
// prompt run, or a late steer's turn).
type hoTurn struct {
	id      string
	harness agentwire.Provider // empty when unknown (a legacy turn)
	prompt  string
	status  agentwire.PromptStatus
	errText string
	steers  []string
	tools   []string
	text    string // the last text the assistant wrote
	events  int    // events of the turn in the transcript
	closed  bool   // its prompt event was read
}

// hoResponse is the part of a response event's data a handoff reads.
type hoResponse struct {
	Content string `json:"content"`
	Tools   []struct {
		Use struct {
			Name  string         `json:"name"`
			Input jsontext.Value `json:"input"`
		} `json:"use"`
		Result *hoResult `json:"result"`
	} `json:"tools"`
}

// hoResult is the part of a tool result a handoff reads.
type hoResult struct {
	IsError bool           `json:"is_error"`
	Content jsontext.Value `json:"content"`
}

// handoffTurns groups a transcript's events into turns: by run, a steer
// with the run runs.jsonl names for it. The turns are in the order the runs
// started. Turns of runs that runs.jsonl does not list (from before it was
// kept) come first, in the order of their first event; a steer of such a run
// joins the latest of them while no prompt event closed it, unless it is
// late (then it is a turn of its own). Runs listed without any event are
// turns too (empty), so that a session's Seen turn is found. Events of the
// runs in skip, and the events in skip, are left out.
func handoffTurns(events []agentwire.SandboxEvent, runs *convRuns, skip map[string]bool) []*hoTurn {
	var legacy []*hoTurn
	byID := make(map[string]*hoTurn)
	get := func(id string) *hoTurn {
		if tr := byID[id]; tr != nil {
			return tr
		}
		tr := &hoTurn{id: id}
		byID[id] = tr
		if _, listed := runs.harness[id]; !listed {
			legacy = append(legacy, tr)
		}
		return tr
	}
	for _, ev := range events {
		runID, steerListed := ev.TaskID, false
		if ev.Type == agentwire.EventSteer {
			if id, ok := runs.steer[ev.ID]; ok {
				runID, steerListed = id, true
			}
		}
		if runID == "" || skip[runID] || skip[ev.ID] {
			continue
		}
		switch ev.Type {
		case agentwire.EventPrompt:
			var d promptData
			if json.Unmarshal(ev.Data, &d) != nil {
				continue
			}
			tr := get(runID)
			tr.prompt, tr.status, tr.errText, tr.closed = d.Prompt, d.Status, d.Error, true
			tr.events++
		case agentwire.EventSteer:
			var d steerData
			if json.Unmarshal(ev.Data, &d) != nil {
				continue
			}
			var tr *hoTurn
			switch {
			case steerListed && runID != ev.ID:
				// A steer of a run: part of that run's turn.
				tr = get(runID)
				tr.steers = append(tr.steers, d.Message)
			case !steerListed && d.Mode != agentwire.SteerLate && len(legacy) > 0 && !legacy[len(legacy)-1].closed:
				tr = legacy[len(legacy)-1]
				tr.steers = append(tr.steers, d.Message)
			default:
				// A late steer: the prompt of its own turn.
				tr = get(runID)
				tr.prompt = d.Message
			}
			tr.events++
		case agentwire.EventResponse:
			var d hoResponse
			if json.Unmarshal(ev.Data, &d) != nil {
				continue
			}
			tr := get(runID)
			tr.events++
			if strings.TrimSpace(d.Content) != "" {
				tr.text = d.Content
			}
			for _, tool := range d.Tools {
				tr.tools = append(tr.tools, toolLine(tool.Use.Name, tool.Use.Input, tool.Result))
			}
		}
	}
	turns := legacy
	for _, id := range runs.order {
		if skip[id] {
			continue
		}
		tr := byID[id]
		if tr == nil {
			tr = &hoTurn{id: id}
		}
		tr.harness = runs.harness[id]
		turns = append(turns, tr)
	}
	return turns
}

// toolLine is a tool call as one line (name, a short argument summary and
// ok or error), then at most a few lines of its result and a marker of what
// was left out. Images become a marker.
func toolLine(name string, input jsontext.Value, result *hoResult) string {
	args := ""
	if len(input) > 0 {
		v := input.Clone()
		if v.Compact() == nil {
			args = " " + cutEllipsis(string(v), handoffArgBytes)
		}
	}
	status := "no result"
	if result != nil {
		status = "ok"
		if result.IsError {
			status = "error"
		}
	}
	line := fmt.Sprintf("Tool: %s%s -> %s", toolName(name), args, status)
	if result == nil {
		return line
	}
	return line + resultLines(resultText(result.Content))
}

// toolName is a tool name, or "tool" when it has none.
func toolName(name string) string {
	if name = strings.TrimSpace(name); name == "" {
		return "tool"
	}
	return name
}

// resultText is a tool result's content as text: a string, or its blocks
// with every image as a marker.
func resultText(content jsontext.Value) string {
	var s string
	if json.Unmarshal(content, &s) == nil {
		return s
	}
	var blocks []contentBlock
	if json.Unmarshal(content, &blocks) != nil {
		return ""
	}
	var parts []string
	for _, b := range blocks {
		if b.Source != nil || b.Type == "image" {
			parts = append(parts, "[image]")
			continue
		}
		parts = append(parts, b.Text)
	}
	return strings.Join(parts, "\n")
}

// resultLines is the start of a tool result, indented: at most
// handoffResultLines lines of at most handoffLineBytes each, and a marker
// saying how many lines were left out.
func resultLines(s string) string {
	s = strings.TrimRight(s, "\n")
	if strings.TrimSpace(s) == "" {
		return ""
	}
	lines := strings.Split(s, "\n")
	var b strings.Builder
	for i, l := range lines {
		if i == handoffResultLines {
			fmt.Fprintf(&b, "\n    [result cut: %d more lines]", len(lines)-i)
			break
		}
		b.WriteString("\n    ")
		b.WriteString(cutEllipsis(l, handoffLineBytes))
	}
	return b.String()
}

// cutEllipsis cuts s to at most n bytes, ending with "…" when cut.
func cutEllipsis(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return cutBytes(s, n-len("…")) + "…"
}

// render is a turn as a handoff shows it; empty for a turn with nothing to
// show.
func (tr *hoTurn) render() string {
	if tr.events == 0 {
		return ""
	}
	var b strings.Builder
	b.WriteString("## Turn\n")
	fmt.Fprintf(&b, "User: %s\n", tr.prompt)
	for _, s := range tr.steers {
		fmt.Fprintf(&b, "User (during the turn): %s\n", s)
	}
	for _, l := range tr.tools {
		b.WriteString(l)
		b.WriteByte('\n')
	}
	if tr.text != "" {
		fmt.Fprintf(&b, "Assistant: %s\n", tr.text)
	}
	switch tr.status {
	case agentwire.PromptFailed:
		fmt.Fprintf(&b, "(The turn failed: %s)\n", orText(tr.errText, "no reason given"))
	case agentwire.PromptInterrupted:
		b.WriteString("(The turn was interrupted.)\n")
	}
	return b.String()
}

// orText is s, or def when s is blank.
func orText(s, def string) string {
	if strings.TrimSpace(s) == "" {
		return def
	}
	return s
}

// cutMiddle cuts s to at most n bytes by leaving out its middle, with a
// marker in its place that says how many bytes were left out.
func cutMiddle(s string, n int) string {
	if len(s) <= n {
		return s
	}
	const format = "\n[… %d bytes of this turn left out …]\n"
	// The marker is at most as long as with len(s) left out.
	keep := max(n-len(fmt.Sprintf(format, len(s))), 0)
	head := cutBytes(s, keep/2)
	tail := s[len(s)-(keep-len(head)):]
	for tail != "" && !utf8.RuneStart(tail[0]) {
		tail = tail[1:]
	}
	return head + fmt.Sprintf(format, len(s)-len(head)-len(tail)) + tail
}

// buildHandoff renders turns (oldest first) within budget bytes, all told:
// the header, the line of left-out turns, the turns, the separator and the
// newlines between them. The newest turns are kept first; a newest turn
// alone over the budget loses its middle. It returns an empty text when no
// turn has anything to show.
func buildHandoff(turns []*hoTurn, budget int, from agentwire.Provider) (string, *handoffMark) {
	var blocks []string // newest first
	for _, tr := range slices.Backward(turns) {
		if b := tr.render(); b != "" {
			blocks = append(blocks, b)
		}
	}
	if len(blocks) == 0 {
		return "", nil
	}
	// The frame: header and newline, the cut line (its longest), a newline
	// before the separator, the separator and the blank line before the
	// prompt; each turn adds a newline before it.
	frame := len(handoffHeader) + 1 + len(fmt.Sprintf(handoffCutLine, len(blocks))) + 1 + len(handoffSeparator) + 2
	room := budget - frame
	var kept []string
	used := 0
	for _, b := range blocks {
		if used+1+len(b) > room {
			if len(kept) == 0 {
				// The newest turn alone is over the budget: its middle goes.
				kept = append(kept, cutMiddle(b, max(room-1, minTurnBytes)))
			}
			break
		}
		kept = append(kept, b)
		used += 1 + len(b)
	}
	mark := &handoffMark{FromHarness: from, Turns: len(kept), CutTurns: len(blocks) - len(kept)}
	var b strings.Builder
	b.WriteString(handoffHeader)
	b.WriteString("\n")
	if mark.CutTurns > 0 {
		fmt.Fprintf(&b, handoffCutLine, mark.CutTurns)
	}
	for _, k := range slices.Backward(kept) {
		b.WriteString("\n")
		b.WriteString(k)
	}
	b.WriteString("\n")
	b.WriteString(handoffSeparator)
	b.WriteString("\n\n")
	return b.String(), mark
}

// handoffInput decides a run's handoff (see the top of this file) and
// returns the input of its first turn and, for a resumed session, the
// input a new session gets instead (TurnSpec.FreshPrompt). It reads the
// transcript and runs.jsonl without the run's own events, nor those of its
// steers. A conversation whose files cannot be read gives the prompt alone,
// logged.
func (r *Runner) handoffInput(ru *run, prompt string) (input, fresh string) {
	plan := ru.handoff
	p := ru.cmd.Provider
	if !plan.earlier || (plan.legacy && plan.prevHarness == p) {
		// A new conversation; or one from before runs were listed, which
		// ran last on this harness: as before.
		return prompt, ""
	}
	convID := ru.cmd.ConversationID
	events, err := r.store.readEvents(convID)
	var runs *convRuns
	if err == nil {
		runs, err = r.store.readRuns(convID)
	}
	if err != nil {
		r.log.Warn("agent handoff: conversation not read", "conversation", convID, "err", err)
		return prompt, ""
	}
	// After the reads: a steer of this run in the files is already among
	// the run's steers.
	r.mu.Lock()
	skip := map[string]bool{ru.id: true}
	for _, s := range runSteerIDs(ru) {
		skip[s] = true
	}
	r.mu.Unlock()
	turns := handoffTurns(events, runs, skip)

	// The turns the session has not seen.
	unseen, partial := turns, false
	if plan.session != "" && plan.marked && plan.mark.Session == plan.session {
		if i := slices.IndexFunc(turns, func(tr *hoTurn) bool { return tr.id == plan.mark.Turn }); i >= 0 {
			unseen, partial = turns[i+1:], true
		}
	}
	// Only turns that ran on another harness call for a handoff; the
	// newest of them says where the conversation comes from.
	var other *hoTurn
	for _, tr := range slices.Backward(unseen) {
		if tr.harness != p && tr.events > 0 {
			other = tr
			break
		}
	}
	if other == nil {
		return prompt, ""
	}
	from := cmpProvider(other.harness, plan.prevHarness, p)
	budget := r.handoffTokens * bytesPerToken
	full, fullMark := buildHandoff(turns, budget, from)
	if fullMark == nil {
		return prompt, ""
	}
	text, mark := full, fullMark
	if partial {
		if text, mark = buildHandoff(unseen, budget, from); mark == nil {
			return prompt, ""
		}
		ru.handoff.resumed = true
		fresh = full + prompt
	} else if plan.session != "" {
		// What the session saw is unknown: a new session gets every turn.
		r.dropSession(ru, plan.session)
	}
	r.log.Info("agent handoff", "conversation", convID, "provider", p,
		"from", mark.FromHarness, "turns", mark.Turns, "cutTurns", mark.CutTurns, "resumed", partial)
	r.recordHandoff(ru, mark)
	return text + prompt, fresh
}

// cmpProvider is the harness a handoff comes from: h when known, else the
// previous run's harness, and none when that is to itself.
func cmpProvider(h, prev, to agentwire.Provider) agentwire.Provider {
	for _, c := range []agentwire.Provider{h, prev} {
		if c != "" && c != to {
			return c
		}
	}
	return ""
}

// runSteerIDs lists the ids of every steer a run holds or took.
// Runner.mu is held.
func runSteerIDs(ru *run) []string {
	var ids []string
	for _, s := range ru.held {
		ids = append(ids, s.id)
	}
	for _, s := range ru.fallback {
		ids = append(ids, s.id)
	}
	for _, s := range ru.continued {
		ids = append(ids, s.id)
	}
	for id := range ru.steers {
		ids = append(ids, id)
	}
	return ids
}
