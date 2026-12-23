package agentwire

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"uuid"
)

// FieldError is the error every Validate method returns: the field that
// broke a rule and the rule. Field is a path such as "items[2].delta.offset".
// Neither part ever contains a value from the checked data, because values
// may be secrets or prompts.
type FieldError struct {
	Field  string
	Reason string
}

// Error implements error.
func (e *FieldError) Error() string {
	return "agentwire: " + e.Field + ": " + e.Reason
}

func fail(field, reason string) error {
	return &FieldError{Field: field, Reason: reason}
}

// nest prefixes the field of a *FieldError with prefix (such as "items[2].").
// Any other error passes through.
func nest(prefix string, err error) error {
	if fe, ok := errors.AsType[*FieldError](err); ok {
		return &FieldError{Field: prefix + fe.Field, Reason: fe.Reason}
	}
	return err
}

// idChar reports whether r may appear in an id: A-Z a-z 0-9 _ . : -.
func idChar(r rune) bool {
	switch {
	case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		return true
	}
	return r == '_' || r == '.' || r == ':' || r == '-'
}

// checkID checks a required id: not empty, at most MaxIDLen bytes, only id
// characters.
func checkID(field, s string) error {
	switch {
	case s == "":
		return fail(field, "must not be empty")
	case len(s) > MaxIDLen:
		return fail(field, fmt.Sprintf("must be at most %d bytes", MaxIDLen))
	case strings.IndexFunc(s, func(r rune) bool { return !idChar(r) }) >= 0:
		return fail(field, "may contain only A-Z a-z 0-9 _ . : -")
	}
	return nil
}

// checkOptID is checkID for a field that may be empty.
func checkOptID(field, s string) error {
	if s == "" {
		return nil
	}
	return checkID(field, s)
}

// checkUUID checks a conversation id: a lowercase hyphenated UUID.
func checkUUID(field, s string) error {
	u, err := uuid.Parse(s)
	if err != nil || u.String() != s {
		return fail(field, "must be a lowercase hyphenated UUID")
	}
	return nil
}

// checkOptUUID is checkUUID for a field that may be empty.
func checkOptUUID(field, s string) error {
	if s == "" {
		return nil
	}
	return checkUUID(field, s)
}

// checkLabel checks a short single-line text (a model name, a version): at
// most limit bytes, valid UTF-8, no control characters. It may be empty unless
// required.
func checkLabel(field, s string, limit int, required bool) error {
	switch {
	case s == "":
		if required {
			return fail(field, "must not be empty")
		}
		return nil
	case len(s) > limit:
		return fail(field, fmt.Sprintf("must be at most %d bytes", limit))
	case !utf8.ValidString(s):
		return fail(field, "must be valid UTF-8")
	case strings.IndexFunc(s, unicode.IsControl) >= 0:
		return fail(field, "must not contain control characters")
	}
	return nil
}

// checkText checks free text (a prompt, a message): not empty, at most limit
// bytes, valid UTF-8, no NUL.
func checkText(field, s string, limit int) error {
	switch {
	case s == "":
		return fail(field, "must not be empty")
	case len(s) > limit:
		return fail(field, fmt.Sprintf("must be at most %d bytes", limit))
	case !utf8.ValidString(s):
		return fail(field, "must be valid UTF-8")
	case strings.ContainsRune(s, 0):
		return fail(field, "must not contain NUL")
	}
	return nil
}

// checkOptText is checkText for a field that may be empty.
func checkOptText(field, s string, limit int) error {
	if s == "" {
		return nil
	}
	return checkText(field, s, limit)
}

// checkSpeed accepts an empty speed or a known one.
func checkSpeed(field string, s Speed) error {
	if s != "" && !s.Valid() {
		return fail(field, "is not a known speed")
	}
	return nil
}

// Validate checks the event. The size rule encodes the event as JSON.
func (e *SandboxEvent) Validate() error {
	if e == nil {
		return fail("event", "is missing")
	}
	if err := checkID("id", e.ID); err != nil {
		return err
	}
	if !e.Type.Valid() {
		return fail("type", "is not a known event type")
	}
	if e.Timestamp < 0 {
		return fail("timestamp", "must not be negative")
	}
	if err := checkOptID("taskId", e.TaskID); err != nil {
		return err
	}
	if err := checkOptUUID("conversationId", e.ConversationID); err != nil {
		return err
	}
	if len(e.Data) > 0 && (!e.Data.IsValid() || e.Data.Kind() != '{') {
		return fail("data", "must be a JSON object when present")
	}
	n, err := e.EncodedSize()
	if err != nil {
		return fail("event", "cannot be encoded as JSON")
	}
	if n > MaxEventBytes {
		return fail("event", fmt.Sprintf("must encode to at most %d bytes", MaxEventBytes))
	}
	return nil
}

// Validate checks the command: its id, its kind, that exactly the payload of
// that kind is set, and the payload itself.
func (c *Command) Validate() error {
	if c == nil {
		return fail("command", "is missing")
	}
	if err := checkID("id", c.ID); err != nil {
		return err
	}
	if !c.Kind.Valid() {
		return fail("kind", "is not a known command kind")
	}
	for _, p := range [...]struct {
		kind  CommandKind
		field string
		set   bool
	}{
		{CommandPrompt, "prompt", c.Prompt != nil},
		{CommandSteer, "steer", c.Steer != nil},
		{CommandInterrupt, "interrupt", c.Interrupt != nil},
		{CommandInstall, "install", c.Install != nil},
	} {
		switch {
		case p.kind == c.Kind && !p.set:
			return fail(p.field, "is required for this kind")
		case p.kind != c.Kind && p.set:
			return fail(p.field, "must be empty for this kind")
		}
	}
	switch c.Kind {
	case CommandPrompt:
		return nest("prompt.", c.Prompt.Validate())
	case CommandSteer:
		return nest("steer.", c.Steer.Validate())
	case CommandInterrupt:
		return nest("interrupt.", c.Interrupt.Validate())
	default:
		return nest("install.", c.Install.Validate())
	}
}

// Validate checks the prompt command.
func (p *PromptCommand) Validate() error {
	if p == nil {
		return fail("prompt", "is missing")
	}
	if err := checkUUID("conversationId", p.ConversationID); err != nil {
		return err
	}
	if !p.Provider.Valid() {
		return fail("provider", "is not a known provider")
	}
	if err := checkLabel("model", p.Model, MaxModelLen, false); err != nil {
		return err
	}
	if err := checkLabel("reasoningEffort", p.ReasoningEffort, MaxIDLen, false); err != nil {
		return err
	}
	if err := checkSpeed("speed", p.Speed); err != nil {
		return err
	}
	if err := checkText("prompt", p.Prompt, MaxPromptBytes); err != nil {
		return err
	}
	if p.Cwd != "" {
		if err := checkLabel("cwd", p.Cwd, MaxCwdLen, false); err != nil {
			return err
		}
		if !strings.HasPrefix(p.Cwd, "/") {
			return fail("cwd", "must be an absolute path")
		}
	}
	return nil
}

// Validate checks the steer command.
func (s *SteerCommand) Validate() error {
	if s == nil {
		return fail("steer", "is missing")
	}
	if err := checkUUID("conversationId", s.ConversationID); err != nil {
		return err
	}
	return checkText("message", s.Message, MaxSteerBytes)
}

// Validate checks the interrupt command. An empty conversation id means all.
func (i *InterruptCommand) Validate() error {
	if i == nil {
		return fail("interrupt", "is missing")
	}
	return checkOptUUID("conversationId", i.ConversationID)
}

// Validate checks the install command.
func (i *InstallCommand) Validate() error {
	if i == nil {
		return fail("install", "is missing")
	}
	if !i.Provider.Valid() {
		return fail("provider", "is not a known provider")
	}
	return nil
}

// Validate checks the answer.
func (a *CommandAccepted) Validate() error {
	if a == nil {
		return fail("accepted", "is missing")
	}
	return checkID("id", a.ID)
}

// Validate checks the steer result: its mode must be known and Native must
// agree with it. ConversationID may be empty here; an item requires it.
func (r *SteerResult) Validate() error {
	if r == nil {
		return fail("steerResult", "is missing")
	}
	if err := checkID("id", r.ID); err != nil {
		return err
	}
	if err := checkOptUUID("conversationId", r.ConversationID); err != nil {
		return err
	}
	if !r.Mode.Valid() {
		return fail("mode", "is not a known steer mode")
	}
	if r.Native != r.Mode.Native() {
		return fail("native", "does not match the mode")
	}
	return nil
}

// Validate checks the refusal.
func (r *SteerRefused) Validate() error {
	if r == nil {
		return fail("refused", "is missing")
	}
	if err := checkID("id", r.ID); err != nil {
		return err
	}
	if !r.Reason.Valid() {
		return fail("reason", "is not a known steer refusal")
	}
	if r.LastTurn != nil {
		return nest("lastTurn.", r.LastTurn.Validate())
	}
	return nil
}

// Validate checks the summary: the prompt must be one that ended.
func (t *TurnSummary) Validate() error {
	if t == nil {
		return fail("turn", "is missing")
	}
	if err := checkID("promptId", t.PromptID); err != nil {
		return err
	}
	if !t.Status.Done() {
		return fail("status", "must be finished, failed or interrupted")
	}
	return checkOptText("error", t.Error, MaxErrorBytes)
}

// Validate checks the answer.
func (r *InterruptResult) Validate() error {
	if r == nil {
		return fail("interrupted", "is missing")
	}
	if len(r.Conversations) > MaxConversationsInHello {
		return fail("conversations", fmt.Sprintf("must list at most %d conversations", MaxConversationsInHello))
	}
	for i, id := range r.Conversations {
		if err := checkUUID(fmt.Sprintf("conversations[%d]", i), id); err != nil {
			return err
		}
	}
	return nil
}

// Validate checks the answer.
func (h *Health) Validate() error {
	if h == nil {
		return fail("health", "is missing")
	}
	if err := checkLabel("version", h.Version, MaxIDLen, true); err != nil {
		return err
	}
	return checkID("bootId", h.BootID)
}

// Validate checks one harness entry of a hello.
func (h *HarnessState) Validate() error {
	if h == nil {
		return fail("harness", "is missing")
	}
	if !h.Provider.Valid() {
		return fail("provider", "is not a known provider")
	}
	return checkLabel("version", h.Version, MaxIDLen, false)
}

// Validate checks the range: empty (both zero), or from 1 up to LastSeq.
func (o *OutboxRange) Validate() error {
	if o == nil {
		return fail("outbox", "is missing")
	}
	if o.LastSeq == 0 && o.FirstSeq != 0 {
		return fail("outbox.firstSeq", "must be zero when lastSeq is zero")
	}
	if o.LastSeq != 0 && (o.FirstSeq == 0 || o.FirstSeq > o.LastSeq) {
		return fail("outbox.firstSeq", "must be from 1 to lastSeq")
	}
	return nil
}

// Validate checks the summary.
func (c *ConversationSummary) Validate() error {
	if c == nil {
		return fail("conversation", "is missing")
	}
	if err := checkUUID("id", c.ID); err != nil {
		return err
	}
	if c.CreatedAt.IsZero() {
		return fail("createdAt", "must be set")
	}
	if c.Prompts < 0 {
		return fail("prompts", "must not be negative")
	}
	if c.LastHarness != "" && !c.LastHarness.Valid() {
		return fail("lastHarness", "is not a known provider")
	}
	if err := checkLabel("lastModel", c.LastModel, MaxModelLen, false); err != nil {
		return err
	}
	if utf8.RuneCountInString(c.LastPromptPreview) > PreviewChars {
		return fail("lastPromptPreview", fmt.Sprintf("must be at most %d characters", PreviewChars))
	}
	// The length is checked in characters above; here only UTF-8 and NUL.
	return checkOptText("lastPromptPreview", c.LastPromptPreview, len(c.LastPromptPreview))
}

// tokenChar reports whether b is a visible ASCII character, which is what a
// token in an Authorization header may be made of.
func tokenChar(b byte) bool { return b > 0x20 && b < 0x7f }

// EncodedSize returns the length in bytes of the hello's JSON encoding, which
// [HelloRequest.Validate] limits to [MaxBatchBytes]: a thousand conversations
// with long models and previews come close to the call body limit.
func (h *HelloRequest) EncodedSize() (int, error) {
	b, err := json.Marshal(h)
	if err != nil {
		return 0, err
	}
	return len(b), nil
}

// Validate checks the hello. The token rule never reports the token.
func (h *HelloRequest) Validate() error {
	if h == nil {
		return fail("hello", "is missing")
	}
	if err := checkID("bootId", h.BootID); err != nil {
		return err
	}
	if err := checkLabel("version", h.Version, MaxIDLen, true); err != nil {
		return err
	}
	if h.Port < 1 || h.Port > 65535 {
		return fail("port", "must be from 1 to 65535")
	}
	if len(h.Token) < MinTokenLen || len(h.Token) > MaxTokenLen {
		return fail("token", fmt.Sprintf("must be %d to %d characters", MinTokenLen, MaxTokenLen))
	}
	for i := range len(h.Token) {
		if !tokenChar(h.Token[i]) {
			return fail("token", "must be printable ASCII without spaces")
		}
	}
	if len(h.Harnesses) > len(Providers()) {
		return fail("harnesses", "lists more harnesses than exist")
	}
	seen := make(map[Provider]bool, len(h.Harnesses))
	for i := range h.Harnesses {
		hs := &h.Harnesses[i]
		if err := hs.Validate(); err != nil {
			return nest(fmt.Sprintf("harnesses[%d].", i), err)
		}
		if seen[hs.Provider] {
			return fail(fmt.Sprintf("harnesses[%d].provider", i), "is listed twice")
		}
		seen[hs.Provider] = true
	}
	if len(h.Conversations) > MaxConversationsInHello {
		return fail("conversations", fmt.Sprintf("must list at most %d conversations", MaxConversationsInHello))
	}
	ids := make(map[string]bool, len(h.Conversations))
	for i := range h.Conversations {
		c := &h.Conversations[i]
		if err := c.Validate(); err != nil {
			return nest(fmt.Sprintf("conversations[%d].", i), err)
		}
		if ids[c.ID] {
			return fail(fmt.Sprintf("conversations[%d].id", i), "is listed twice")
		}
		ids[c.ID] = true
	}
	if err := h.Outbox.Validate(); err != nil {
		return err
	}
	n, err := h.EncodedSize()
	if err != nil {
		return fail("hello", "cannot be encoded as JSON")
	}
	if n > MaxBatchBytes {
		return fail("hello", fmt.Sprintf("must encode to at most %d bytes", MaxBatchBytes))
	}
	return nil
}

// checkEnvelope checks the ok and type members of a success answer.
func checkEnvelope(ok bool, typ, want string) error {
	if !ok {
		return fail("ok", "must be true")
	}
	if typ != want {
		return fail("type", "is not the type of this answer")
	}
	return nil
}

// Validate checks the answer to an events batch: the envelope.
func (r *EventsResponse) Validate() error {
	if r == nil {
		return fail("events", "is missing")
	}
	return checkEnvelope(r.OK, r.Type, TypeAgentEvents)
}

// Validate checks the answer to a hello.
func (r *HelloResponse) Validate() error {
	if r == nil {
		return fail("hello", "is missing")
	}
	if err := checkEnvelope(r.OK, r.Type, TypeAgentHello); err != nil {
		return err
	}
	if err := checkID("sandboxId", r.SandboxID); err != nil {
		return err
	}
	if r.MaxParallel < 1 {
		return fail("maxParallel", "must be at least 1")
	}
	return nil
}

// EncodedSize returns the length in bytes of the batch's JSON encoding, the
// size that [MaxBatchBytes] limits.
func (r *EventsRequest) EncodedSize() (int, error) {
	b, err := json.Marshal(r)
	if err != nil {
		return 0, err
	}
	return len(b), nil
}

// Validate checks the batch: the boot id, at most MaxItemsPerBatch items,
// each item, seqs strictly rising, and the encoded size. An empty batch is
// valid; it asks only for the acknowledged seq.
func (r *EventsRequest) Validate() error {
	if r == nil {
		return fail("events", "is missing")
	}
	if err := checkID("bootId", r.BootID); err != nil {
		return err
	}
	if len(r.Items) > MaxItemsPerBatch {
		return fail("items", fmt.Sprintf("must hold at most %d items", MaxItemsPerBatch))
	}
	var prev uint64
	for i := range r.Items {
		it := &r.Items[i]
		if err := it.Validate(); err != nil {
			return nest(fmt.Sprintf("items[%d].", i), err)
		}
		if i > 0 && it.Seq <= prev {
			return fail(fmt.Sprintf("items[%d].seq", i), "must be above the previous seq")
		}
		prev = it.Seq
	}
	n, err := r.EncodedSize()
	if err != nil {
		return fail("items", "cannot be encoded as JSON")
	}
	if n > MaxBatchBytes {
		return fail("items", fmt.Sprintf("must encode to at most %d bytes", MaxBatchBytes))
	}
	return nil
}

// Validate checks the item: seq above zero, a known kind, exactly the payload
// of that kind, and the payload. A steer_result item must name its
// conversation.
func (it *Item) Validate() error {
	if it == nil {
		return fail("item", "is missing")
	}
	if it.Seq == 0 {
		return fail("seq", "must be above zero")
	}
	if !it.Kind.Valid() {
		return fail("kind", "is not a known item kind")
	}
	for _, p := range [...]struct {
		kind  ItemKind
		field string
		set   bool
	}{
		{ItemEvent, "event", it.Event != nil},
		{ItemDelta, "delta", it.Delta != nil},
		{ItemRun, "run", it.Run != nil},
		{ItemSteerResult, "steerResult", it.SteerResult != nil},
		{ItemConversation, "conversation", it.Conversation != nil},
	} {
		switch {
		case p.kind == it.Kind && !p.set:
			return fail(p.field, "is required for this kind")
		case p.kind != it.Kind && p.set:
			return fail(p.field, "must be empty for this kind")
		}
	}
	switch it.Kind {
	case ItemEvent:
		return nest("event.", it.Event.Validate())
	case ItemDelta:
		return nest("delta.", it.Delta.Validate())
	case ItemRun:
		return nest("run.", it.Run.Validate())
	case ItemSteerResult:
		if err := it.SteerResult.Validate(); err != nil {
			return nest("steerResult.", err)
		}
		if it.SteerResult.ConversationID == "" {
			return fail("steerResult.conversationId", "is required in an item")
		}
		return nil
	default:
		return nest("conversation.", it.Conversation.Validate())
	}
}

// Validate checks the delta.
func (d *Delta) Validate() error {
	if d == nil {
		return fail("delta", "is missing")
	}
	if err := checkID("eventId", d.EventID); err != nil {
		return err
	}
	if err := checkID("messageId", d.MessageID); err != nil {
		return err
	}
	if err := checkUUID("conversationId", d.ConversationID); err != nil {
		return err
	}
	if err := checkID("promptId", d.PromptID); err != nil {
		return err
	}
	if d.Offset < 0 {
		return fail("offset", "must not be negative")
	}
	return checkText("text", d.Text, MaxEventBytes)
}

// Validate checks the run update. The agent server reports a run as running
// or ended; queued and sending belong to the control plane.
func (u *RunUpdate) Validate() error {
	if u == nil {
		return fail("run", "is missing")
	}
	if err := checkID("promptId", u.PromptID); err != nil {
		return err
	}
	if u.Status != PromptRunning && !u.Status.Done() {
		return fail("status", "must be running, finished, failed or interrupted")
	}
	if err := checkOptText("error", u.Error, MaxErrorBytes); err != nil {
		return err
	}
	if err := checkLabel("model", u.Model, MaxModelLen, false); err != nil {
		return err
	}
	return checkSpeed("speed", u.Speed)
}
