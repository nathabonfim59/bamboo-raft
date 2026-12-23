package agentrunner

import (
	"cmp"
	"context"
	"encoding/json/jsontext"
	"errors"
	"io"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// Harness is one agent harness (Claude Code, Codex, pi, ...) as the core of
// the agent server sees it. An adapter implements it for one harness; the
// core never knows which harness it drives. This comment is the spec every
// adapter follows.
//
// # Turns
//
// The core runs one turn at a time per conversation. It calls Start with a
// [TurnSpec] and reads the [Turn]'s Happenings until the channel is closed.
// Start returns once the harness took the prompt (or failed to); it must not
// wait for the turn to end. The core may call Start again for the same
// conversation only after the previous turn's channel was closed. An adapter
// whose harness lives on between turns (a long-lived process per
// conversation) keeps that process itself, keyed by the conversation id.
//
// The happenings of a turn are, in order: at most one [TurnStarted], then any
// number of the others, then exactly one [TurnEnded], after which the channel
// is closed. A channel closed without [TurnEnded] is a failed turn. An
// adapter never blocks forever on a send: the core reads until the end.
//
// # Steer
//
// [Turn.Steer] hands a message to the running turn. An adapter with a native
// mid-turn primitive reports true from NativeSteer, delivers the message and
// returns nil once the harness accepted it; one without reports false and
// its Steer returns [ErrSteerUnsupported] and does nothing (the core then
// interrupts the turn and continues the same session with the message). The
// core may call Steer at once after Start returned, before [TurnStarted],
// and calls it while it reads the turn's Happenings, so a Steer may wait for
// the turn to take the message but returns within the call's context. Once
// the turn sent [TurnEnded], Steer returns an error and delivers nothing: a
// steer then must not count as accepted.
// The harness may accept a message and end its turn without acting on it: a
// native adapter lists, in [TurnEnded].Unacted, the steer ids it accepted
// whose delivery it cannot confirm, and the core runs them at once as
// continuation turns of the same prompt run. When in doubt, list it.
//
// # Interrupt
//
// [Turn.Interrupt] asks the turn to stop. It returns at once; the turn then
// ends with [TurnEnded] of status interrupted (or of the status it reached
// first). Files the turn changed stay, and so does the native session: the
// next Start with the same session id continues it.
//
// # Cancellation
//
// The context given to Start lives as long as the prompt run: it is
// cancelled when the run ends, when it is interrupted before its turn
// started, and when the agent server stops. When it is cancelled during a
// turn the adapter stops the turn's processes and closes the channel, and a
// Start in progress returns. A process the adapter keeps between turns is
// not bound to it: it ends when the adapter decides (an idle time, the
// process dying) or in Close. An adapter that keeps such a process
// implements [io.Closer] (optional): when the agent server stops, after
// every run has ended, the core calls Close once and the adapter ends all its
// processes; Close returns once they exited, or after a few seconds. The
// context given to
// Install is cancelled the same way, and after 15 minutes. Contexts given
// to Steer and Interrupt bound only that call.
//
// # Ids and text
//
// Message ids name the response events of the turn: the core uses the id
// as the event id of the text ("<id>") and of its tool calls ("<id>-tools"),
// so an adapter uses ids that are unique within the sandbox (the harness's
// own message ids when it has such, otherwise fresh UUIDs). The core
// replaces an id it cannot use (empty, too long or with characters outside
// A-Za-z0-9_.:-) with one of its own. Text may be any bytes; the core makes
// it valid UTF-8 without NUL before it leaves the sandbox.
//
// # Secrets
//
// The environment in [TurnSpec].Env holds the sandbox's variables, keys
// among them. An adapter passes it to the harness process and never logs it,
// nor the prompt or message text.
//
// # Errors
//
// Errors from Start, Steer, Interrupt and Install, and [TurnEnded].Error,
// reach the user and the logs: they never contain prompt or message text,
// the environment or a process's command line. Say what failed in words
// ("the claude process exited with status 1"). The core keeps the first
// line of a run's error only, cut to 512 bytes.
type Harness interface {
	// Provider is the canonical name of the harness.
	Provider() agentwire.Provider
	// Detect reports whether the harness is installed, its version and
	// whether a local login exists in the user's home. It is cheap and
	// never installs anything.
	Detect(ctx context.Context) agentwire.HarnessState
	// NativeSteer reports whether [Turn.Steer] can deliver a message into a
	// running turn. It never changes for an adapter.
	NativeSteer() bool
	// Install installs the harness, writing its progress to out (the core
	// keeps the tail). It returns nil when the harness is installed after
	// the call, also when it already was.
	Install(ctx context.Context, out io.Writer) error
	// Start begins a turn; see the type's doc.
	Start(ctx context.Context, spec TurnSpec) (Turn, error)
}

// TurnSpec is what a turn starts with.
type TurnSpec struct {
	// ConversationID is the conversation (a UUID) the turn belongs to.
	ConversationID string

	// SessionID is the harness's native session id of this conversation,
	// learned in an earlier turn ([SessionLearned]); empty for the first
	// turn of the conversation on this harness.
	SessionID string

	// Prompt is the text of the turn: the user's prompt, or for a
	// continuation the text to send (see Continuation).
	Prompt string

	// FreshPrompt, when not empty, is the text of the turn if SessionID
	// cannot be resumed and the adapter starts a new session instead: the
	// core gave the resumed session only the turns it had not seen, and a
	// new session needs them all. An adapter that falls back to a new
	// session sends FreshPrompt in place of Prompt (see freshPrompt).
	FreshPrompt string

	// Continuation is set when the turn continues the same prompt run after
	// a steer (fallback or native-continued).
	Continuation bool

	// Cwd is the working directory; never empty.
	Cwd string

	// Model, ReasoningEffort and Speed may be empty: the harness's default.
	Model           string
	ReasoningEffort string
	Speed           agentwire.Speed

	// Env is the environment of the harness process: the sandbox's
	// variables as the user's shell would get them.
	Env []string
}

// freshPrompt is the text of a turn that was to resume SessionID and starts
// a new session instead.
func (s TurnSpec) freshPrompt() string { return cmp.Or(s.FreshPrompt, s.Prompt) }

// Turn is one running turn of a harness; see [Harness].
type Turn interface {
	// Happenings is the stream of the turn, closed after [TurnEnded].
	Happenings() <-chan Happening
	// Steer delivers a message to the running turn under the steer id, or
	// returns [ErrSteerUnsupported].
	Steer(ctx context.Context, id, message string) error
	// Interrupt asks the turn to stop.
	Interrupt(ctx context.Context) error
}

// ErrSteerUnsupported is what [Turn.Steer] returns for a harness without a
// native mid-turn primitive.
var ErrSteerUnsupported = errors.New("agentrunner: the harness cannot take a message during a turn")

// Happening is one thing a turn reports: one of the types below.
type Happening interface{ happening() }

// TurnStarted says the harness began working, and on which model.
type TurnStarted struct {
	Model string
}

// SessionLearned gives the harness's native session id for the
// conversation, for the next turn's [TurnSpec].SessionID.
type SessionLearned struct {
	ID string
}

// TextDelta appends text to the message MessageID as the model writes it.
type TextDelta struct {
	MessageID string
	Text      string
}

// MessageDone is the whole text of a message once it is complete. It
// replaces whatever deltas of the same message said. Model is the model that
// wrote it, when known.
type MessageDone struct {
	MessageID string
	Text      string
	Model     string
}

// ToolCall is a tool use the model asked for, as part of message MessageID.
// Input is a JSON value (normally an object); nil means none.
type ToolCall struct {
	MessageID string
	CallID    string
	Name      string
	Input     jsontext.Value
}

// ToolResult is the result of the tool call CallID.
type ToolResult struct {
	CallID  string
	Content string
	IsError bool
	Images  []Image
}

// Image is an image a tool returned.
type Image struct {
	MediaType string
	Data      []byte
}

// UsageLimit says the harness hit a usage limit. Data is a JSON object
// (nil means {}) that becomes the event's data.
type UsageLimit struct {
	Data jsontext.Value
}

// Compaction says the harness compacted its context. Data is a JSON object
// (nil means {}) that becomes the event's data.
type Compaction struct {
	Data jsontext.Value
}

// TurnEnded is the end of the turn. Status is finished, failed or
// interrupted; Error says why a failed turn failed (no secrets in it).
// Model is the model that ran, when known. Unacted lists the ids of steers
// the harness accepted without the adapter seeing it act on them.
type TurnEnded struct {
	Status  agentwire.PromptStatus
	Error   string
	Model   string
	Unacted []string
}

func (TurnStarted) happening()    {}
func (SessionLearned) happening() {}
func (TextDelta) happening()      {}
func (MessageDone) happening()    {}
func (ToolCall) happening()       {}
func (ToolResult) happening()     {}
func (UsageLimit) happening()     {}
func (Compaction) happening()     {}
func (TurnEnded) happening()      {}
