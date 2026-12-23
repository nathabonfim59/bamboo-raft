package agentrunner

import (
	"bytes"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// Text limits of the events the core makes.
const (
	// maxDeltaBytes is the most text in one delta item; longer text goes
	// out as several deltas.
	maxDeltaBytes = 64 << 10
	// maxStreamBytes is the most text of one message that is streamed as
	// deltas; past it the message's text comes only with its final event.
	maxStreamBytes = 512 << 10
	// maxKeptBytes is the most text of one message the core keeps; the
	// final event is cut to fit anyway.
	maxKeptBytes = 2 * agentwire.MaxEventBytes
	// cutMargin is room left for a cut marker when a part is cut.
	cutMargin = 128
	// maxCutRounds bounds the cutting of an event's parts.
	maxCutRounds = 64
	// toolsSuffix makes the id of a message's tool event.
	toolsSuffix = "-tools"
)

// cleanText makes s valid UTF-8 without NUL, as every text that leaves the
// sandbox must be: invalid bytes and NUL become U+FFFD.
func cleanText(s string) string {
	s = strings.ToValidUTF8(s, "\uFFFD")
	if strings.IndexByte(s, 0) >= 0 {
		s = strings.ReplaceAll(s, "\x00", "\uFFFD")
	}
	return s
}

// cleanLabel makes s a single-line label (a model name, a version) of at
// most limit bytes: clean text without control characters.
func cleanLabel(s string, limit int) string {
	s = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return -1
		}
		return r
	}, cleanText(s))
	return cutBytes(s, limit)
}

// cutBytes cuts s to at most n bytes at a character boundary.
func cutBytes(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// cutText cuts s to about keep bytes and says how much was cut.
func cutText(s string, keep int) string {
	if len(s) <= keep {
		return s
	}
	head := cutBytes(s, max(keep, 0))
	return head + fmt.Sprintf("\n[cut: %d bytes not shown]", len(s)-len(head))
}

// maxRunErrorBytes bounds the error text of a run: the first line of the
// error only, as later lines tend to carry output a harness printed.
const maxRunErrorBytes = 512

// cleanError is a run or turn error as it leaves the sandbox: its first
// non-empty line, cut to maxRunErrorBytes.
func cleanError(s string) string {
	s = strings.TrimSpace(s)
	line, _, _ := strings.Cut(s, "\n")
	return cutBytes(strings.TrimSpace(cleanText(line)), maxRunErrorBytes)
}

// utf16Len is the length of s in UTF-16 code units, as JavaScript counts a
// string's length.
func utf16Len(s string) int64 {
	var n int64
	for _, r := range s {
		n += int64(utf16.RuneLen(r))
	}
	return n
}

// idChar reports whether r may appear in a wire id.
func idChar(r rune) bool {
	switch {
	case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		return true
	}
	return r == '_' || r == '.' || r == ':' || r == '-'
}

// usableID reports whether s can be used as an id of at most limit bytes.
func usableID(s string, limit int) bool {
	return s != "" && len(s) <= limit && strings.IndexFunc(s, func(r rune) bool { return !idChar(r) }) < 0
}

// newID is a fresh event id.
func newID() string { return uuid.NewV7().String() }

// cleanJSON returns v when it is valid JSON without NUL, a cleaned copy when
// its strings hold NUL, and nil when it is not JSON at all.
func cleanJSON(v jsontext.Value) jsontext.Value {
	if len(v) == 0 || !v.IsValid() {
		return nil
	}
	if !bytes.Contains(v, []byte(`\u0000`)) {
		return v
	}
	var x any
	if json.Unmarshal(v, &x) != nil {
		return nil
	}
	out, err := json.Marshal(cleanAny(x))
	if err != nil {
		return nil
	}
	return out
}

// cleanAny cleans every string and key of a decoded JSON value.
func cleanAny(x any) any {
	switch x := x.(type) {
	case string:
		return cleanText(x)
	case []any:
		for i := range x {
			x[i] = cleanAny(x[i])
		}
		return x
	case map[string]any:
		m := make(map[string]any, len(x))
		for k, v := range x {
			m[cleanText(k)] = cleanAny(v)
		}
		return m
	}
	return x
}

// objectData returns v when it is a JSON object (cleaned), else {}.
func objectData(v jsontext.Value) jsontext.Value {
	v = cleanJSON(v)
	if v == nil || v.Kind() != '{' {
		return jsontext.Value(`{}`)
	}
	return v
}

// promptData is the data of a prompt event.
type promptData struct {
	Prompt     string                 `json:"prompt"`
	Status     agentwire.PromptStatus `json:"status"`
	IsReverted bool                   `json:"is_reverted"`
	Error      string                 `json:"error,omitempty"`
}

// steerData is the data of a steer event.
type steerData struct {
	Message string              `json:"message"`
	Native  bool                `json:"native"`
	Mode    agentwire.SteerMode `json:"mode"`
}

// responseData is the data of a response event: a message's text, or (in
// the "-tools" event) its tool calls and results.
type responseData struct {
	Content     string      `json:"content"`
	Model       string      `json:"model,omitempty"`
	Tools       []toolEntry `json:"tools,omitempty"`
	IsStreaming bool        `json:"is_streaming"`
	IsReverted  bool        `json:"is_reverted"`
}

// toolEntry is one tool call and, once known, its result.
type toolEntry struct {
	Use    toolUse         `json:"use"`
	Result *toolResultJSON `json:"result,omitzero"`
}

// toolUse is the call part of a tool entry.
type toolUse struct {
	ID    string         `json:"id"`
	Type  string         `json:"type"`
	Name  string         `json:"name"`
	Input jsontext.Value `json:"input,omitzero"`
}

// toolResultJSON is the result part of a tool entry. Content is Text, or
// Blocks when the result has images; prepare sets it before encoding.
type toolResultJSON struct {
	Type      string         `json:"type"`
	ToolUseID string         `json:"tool_use_id"`
	IsError   bool           `json:"is_error"`
	Content   any            `json:"content"`
	Text      string         `json:"-"`
	Blocks    []contentBlock `json:"-"`
}

// contentBlock is a text or image block of a tool result.
type contentBlock struct {
	Type   string       `json:"type"`
	Text   string       `json:"text,omitempty"`
	Source *imageSource `json:"source,omitzero"`
}

// imageSource is the image of an image block, base64.
type imageSource struct {
	Type      string `json:"type"`
	MediaType string `json:"media_type"`
	Data      string `json:"data"`
}

// prepare sets the Content of every tool result from its Text or Blocks.
func (d *responseData) prepare() {
	for i := range d.Tools {
		if r := d.Tools[i].Result; r != nil {
			if r.Blocks != nil {
				r.Content = r.Blocks
			} else {
				r.Content = r.Text
			}
		}
	}
}

// toolResultOf builds the result part of a tool entry, with the text cut at
// [agentwire.MaxToolResultBytes] and images over [agentwire.MaxImageBytes]
// replaced by a marker that states their size.
func toolResultOf(callID string, res *ToolResult) *toolResultJSON {
	text := cleanText(res.Content)
	if len(text) > agentwire.MaxToolResultBytes {
		text = cutText(text, agentwire.MaxToolResultBytes)
	}
	out := &toolResultJSON{Type: "tool_result", ToolUseID: callID, IsError: res.IsError, Text: text}
	if len(res.Images) == 0 {
		return out
	}
	out.Blocks = make([]contentBlock, 0, len(res.Images)+1)
	if text != "" {
		out.Blocks = append(out.Blocks, contentBlock{Type: "text", Text: text})
	}
	for _, img := range res.Images {
		if len(img.Data) > agentwire.MaxImageBytes {
			out.Blocks = append(out.Blocks, imageMarker(len(img.Data)))
			continue
		}
		out.Blocks = append(out.Blocks, contentBlock{Type: "image", Source: &imageSource{
			Type:      "base64",
			MediaType: cleanLabel(img.MediaType, agentwire.MaxIDLen),
			Data:      base64.StdEncoding.EncodeToString(img.Data),
		}})
	}
	return out
}

// imageMarker stands for an image of n bytes that was left out.
func imageMarker(n int) contentBlock {
	return contentBlock{Type: "text", Text: fmt.Sprintf("[image omitted: %d bytes]", n)}
}

// newEvent makes an event with data encoded as its data.
func newEvent(id string, typ agentwire.EventType, taskID, convID string, ts int64, data any) agentwire.SandboxEvent {
	ev := agentwire.SandboxEvent{ID: id, Type: typ, Timestamp: ts, TaskID: taskID, ConversationID: convID}
	raw, err := json.Marshal(data)
	if err != nil {
		raw = []byte(`{}`) // only our own types are encoded here
	}
	ev.Data = raw
	return ev
}

// promptEvent makes the prompt event of a prompt run, its prompt cut when
// the event would be too big.
func promptEvent(promptID, convID string, ts int64, prompt string, status agentwire.PromptStatus, errText string) agentwire.SandboxEvent {
	d := promptData{Prompt: cleanText(prompt), Status: status, Error: cleanError(errText)}
	ev := newEvent(promptID, agentwire.EventPrompt, promptID, convID, ts, &d)
	for range maxCutRounds {
		n, err := ev.EncodedSize()
		if err != nil || n <= agentwire.MaxEventBytes {
			break
		}
		d.Prompt = cutText(d.Prompt, cutKeep(len(d.Prompt), n-agentwire.MaxEventBytes))
		ev = newEvent(promptID, agentwire.EventPrompt, promptID, convID, ts, &d)
	}
	return ev
}

// steerEvent makes the steer event of a steer; its id and task id are the
// steer id.
func steerEvent(steerID, convID string, ts int64, message string, mode agentwire.SteerMode) agentwire.SandboxEvent {
	return newEvent(steerID, agentwire.EventSteer, steerID, convID, ts,
		&steerData{Message: cleanText(message), Native: mode.Native(), Mode: mode})
}

// responseEvent makes a response event of d, cutting its biggest parts until
// it encodes to at most [agentwire.MaxEventBytes].
func responseEvent(id, taskID, convID string, ts int64, d *responseData) agentwire.SandboxEvent {
	encode := func() agentwire.SandboxEvent {
		d.prepare()
		return newEvent(id, agentwire.EventResponse, taskID, convID, ts, d)
	}
	ev := encode()
	for range maxCutRounds {
		n, err := ev.EncodedSize()
		if err != nil || n <= agentwire.MaxEventBytes {
			return ev
		}
		cutBiggest(d, n-agentwire.MaxEventBytes)
		ev = encode()
	}
	if n, err := ev.EncodedSize(); err == nil && n <= agentwire.MaxEventBytes {
		return ev
	}
	// Too many parts to cut one by one: keep the start of the text and
	// say how many tool entries were left out.
	if len(d.Tools) > 0 {
		d.Content = cutBytes(d.Content, 64<<10) + fmt.Sprintf("\n[%d tool calls not shown]", len(d.Tools))
	} else {
		d.Content = cutText(d.Content, 64<<10)
	}
	d.Tools = nil
	return encode()
}

// cutBiggest cuts the biggest part of d (the text, a tool input, a tool
// result's text or one of its blocks); see cutKeep.
func cutBiggest(d *responseData, over int) {
	size, cut := len(d.Content), func(keep int) { d.Content = cutText(d.Content, keep) }
	consider := func(n int, f func(keep int)) {
		if n > size {
			size, cut = n, f
		}
	}
	for i := range d.Tools {
		t := &d.Tools[i]
		consider(len(t.Use.Input), func(int) {
			t.Use.Input = jsontext.Value(fmt.Sprintf(`"[input cut: %d bytes not shown]"`, len(t.Use.Input)))
		})
		r := t.Result
		if r == nil {
			continue
		}
		if r.Blocks == nil {
			consider(len(r.Text), func(keep int) { r.Text = cutText(r.Text, keep) })
			continue
		}
		for j := range r.Blocks {
			b := &r.Blocks[j]
			if b.Source != nil {
				consider(len(b.Source.Data), func(int) { *b = imageMarker(base64.StdEncoding.DecodedLen(len(b.Source.Data))) })
			} else {
				consider(len(b.Text), func(keep int) { b.Text = cutText(b.Text, keep) })
			}
		}
	}
	cut(cutKeep(size, over))
}

// cutKeep is how many bytes of a part of size bytes to keep when the event
// is over bytes too big: enough to fit if the part encodes byte for byte,
// but at least half of it, since escaping can make a part encode to several
// times its size and a single cut would then take far too much.
func cutKeep(size, over int) int { return max(size-over-cutMargin, size/2) }

// message is one message of a turn as the core builds its events.
type message struct {
	id      string // the event id of its text; "<id>-tools" for its tools
	text    []byte
	u16     int64 // UTF-16 length of the text streamed so far
	open    bool  // its text event went out as streaming
	stopped bool  // streaming stopped at maxStreamBytes
	done    bool  // its final text event went out
	model   string
	tools   []toolEntry
}

// turnEvents turns the happenings of one harness turn into items. Its
// methods run with the runner's lock held.
type turnEvents struct {
	r      *Runner
	convID string
	taskID string // the prompt id, or the steer id of a late turn
	model  string
	msgs   map[string]*message // by the adapter's message id
	order  []*message
	calls  map[string]*message // tool call id to its message
	last   *message
}

func newTurnEvents(r *Runner, convID, taskID, model string) *turnEvents {
	return &turnEvents{
		r:      r,
		convID: convID,
		taskID: taskID,
		model:  model,
		msgs:   make(map[string]*message),
		calls:  make(map[string]*message),
	}
}

// message returns the message of the adapter's id, making it at first use.
// An empty id means the last message while it is open, or a new one: text
// after a message's final event must not go to it, where it would be lost.
func (te *turnEvents) message(adapterID string) *message {
	if adapterID == "" {
		if te.last != nil && !te.last.done {
			return te.last
		}
		return te.newMessage("", newID())
	}
	if m, ok := te.msgs[adapterID]; ok {
		te.last = m
		return m
	}
	id := adapterID
	if !usableID(id, agentwire.MaxIDLen-len(toolsSuffix)) {
		id = newID()
	}
	return te.newMessage(adapterID, id)
}

// newMessage makes a message with event id id; an adapter id, when not
// empty, finds it again.
func (te *turnEvents) newMessage(adapterID, id string) *message {
	m := &message{id: id, model: te.model}
	if adapterID != "" {
		te.msgs[adapterID] = m
	}
	te.order = append(te.order, m)
	te.last = m
	return m
}

// handle applies one happening. TurnStarted, SessionLearned and TurnEnded
// belong to the run and are only noted here.
func (te *turnEvents) handle(h Happening) {
	switch h := h.(type) {
	case TurnStarted:
		if m := cleanLabel(h.Model, agentwire.MaxModelLen); m != "" {
			te.model = m
		}
	case TextDelta:
		te.delta(te.message(h.MessageID), h.Text)
	case MessageDone:
		m := te.message(h.MessageID)
		if model := cleanLabel(h.Model, agentwire.MaxModelLen); model != "" {
			m.model = model
		}
		m.text = []byte(cutBytes(cleanText(h.Text), maxKeptBytes))
		te.finishText(m)
	case ToolCall:
		m := te.message(h.MessageID)
		callID := cleanLabel(h.CallID, agentwire.MaxIDLen)
		m.tools = append(m.tools, toolEntry{Use: toolUse{
			ID: callID, Type: "tool_use", Name: cleanLabel(h.Name, agentwire.MaxIDLen), Input: cleanJSON(h.Input),
		}})
		te.calls[callID] = m
		te.sendTools(m, false)
	case ToolResult:
		callID := cleanLabel(h.CallID, agentwire.MaxIDLen)
		m := te.calls[callID]
		if m == nil {
			// A result without its call: show it under a call of its own.
			m = te.message("")
			m.tools = append(m.tools, toolEntry{Use: toolUse{ID: callID, Type: "tool_use"}})
			te.calls[callID] = m
		}
		for i := len(m.tools) - 1; i >= 0; i-- {
			if m.tools[i].Use.ID == callID {
				m.tools[i].Result = toolResultOf(callID, &h)
				break
			}
		}
		te.sendTools(m, false)
	case UsageLimit:
		te.r.emitEvent(newEvent(newID(), agentwire.EventUsageLimit, te.taskID, te.convID, te.r.nowMs(), objectData(h.Data)), true)
	case Compaction:
		te.r.emitEvent(newEvent(newID(), agentwire.EventCompactionComplete, te.taskID, te.convID, te.r.nowMs(), objectData(h.Data)), true)
	}
}

// delta streams text of a message: the first one opens the message's event
// (empty and streaming), then each chunk is a delta at the UTF-16 offset of
// the text so far.
func (te *turnEvents) delta(m *message, text string) {
	text = cleanText(text)
	if text == "" || m.done {
		return
	}
	if len(m.text) < maxKeptBytes {
		m.text = append(m.text, cutBytes(text, maxKeptBytes-len(m.text))...)
	}
	if m.stopped {
		return
	}
	if len(m.text) > maxStreamBytes {
		m.stopped = true
		return
	}
	if !m.open {
		m.open = true
		te.sendText(m, "", true)
	}
	for text != "" {
		chunk := cutBytes(text, maxDeltaBytes) // never empty: a character is at most 4 bytes
		text = text[len(chunk):]
		te.r.emit(agentwire.Item{Kind: agentwire.ItemDelta, Delta: &agentwire.Delta{
			EventID:        m.id,
			MessageID:      m.id,
			ConversationID: te.convID,
			PromptID:       te.taskID,
			Offset:         m.u16,
			Text:           chunk,
		}})
		m.u16 += utf16Len(chunk)
	}
}

// finishText sends the final text event of a message, when it has text or
// streamed some, and keeps it in the transcript.
func (te *turnEvents) finishText(m *message) {
	if m.done {
		return
	}
	m.done = true
	if len(m.text) == 0 && !m.open {
		return
	}
	ev := te.sendText(m, string(m.text), false)
	te.r.keep(&ev)
}

// sendText sends the text event of a message.
func (te *turnEvents) sendText(m *message, content string, streaming bool) agentwire.SandboxEvent {
	d := &responseData{Content: content, Model: m.model, IsStreaming: streaming}
	ev := responseEvent(m.id, te.taskID, te.convID, te.r.nowMs(), d)
	te.r.emitEvent(ev, false)
	return ev
}

// sendTools sends the tool event of a message; final also keeps it in the
// transcript.
func (te *turnEvents) sendTools(m *message, final bool) {
	if len(m.tools) == 0 {
		return
	}
	d := &responseData{Model: m.model, Tools: cloneTools(m.tools)}
	ev := responseEvent(m.id+toolsSuffix, te.taskID, te.convID, te.r.nowMs(), d)
	if !final {
		te.r.emitEvent(ev, false)
		return
	}
	te.r.keep(&ev)
}

// cloneTools copies the entries so that cutting an event never cuts what
// the message keeps.
func cloneTools(tools []toolEntry) []toolEntry {
	out := make([]toolEntry, len(tools))
	for i, t := range tools {
		out[i] = t
		if t.Result != nil {
			r := *t.Result
			r.Blocks = append([]contentBlock(nil), t.Result.Blocks...)
			out[i].Result = &r
		}
	}
	return out
}

// close ends the turn's messages: text still streaming gets its final
// event, and every tool event goes to the transcript.
func (te *turnEvents) close() {
	for _, m := range te.order {
		te.finishText(m)
		te.sendTools(m, true)
	}
}

// emit queues items in the outbox, one by one, so that an item that breaks
// a rule costs only itself. Nothing of the item is logged.
func (r *Runner) emit(items ...agentwire.Item) {
	for _, it := range items {
		if err := r.out.append(it); err != nil {
			r.log.Error("agent outbox: item not queued", "kind", it.Kind, "err", err)
		}
	}
}

// emitEvent queues an event item; keep also adds it to its conversation's
// transcript.
func (r *Runner) emitEvent(ev agentwire.SandboxEvent, keep bool) {
	r.emit(agentwire.Item{Kind: agentwire.ItemEvent, Event: &ev})
	if keep {
		r.keep(&ev)
	}
}

// keep adds an event in its final form to its conversation's transcript.
func (r *Runner) keep(ev *agentwire.SandboxEvent) {
	if err := r.store.appendEvent(ev); err != nil {
		r.log.Warn("agent transcript: event not kept", "conversation", ev.ConversationID, "err", err)
	}
}

// nowMs is the time as an event timestamp.
func (r *Runner) nowMs() int64 { return r.now().UnixMilli() }
