package agentwire

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"time"
)

// SandboxEvent is one event of an agent's work on a sandbox, as the v1
// events API lists it. Its JSON is that of the API's event: id, type,
// timestamp (milliseconds since the Unix epoch), optional taskId and
// conversationId, and an optional data. Data, when present, must be a JSON
// object (Validate checks it); an empty object {} is kept, only a missing
// Data is left out of the encoding.
//
// The control plane gives every event its own timestamp when it stores it
// (strictly rising per sandbox); the agent server's value is only a hint.
type SandboxEvent struct {
	ID             string         `json:"id"`
	Type           EventType      `json:"type"`
	Timestamp      int64          `json:"timestamp"`
	TaskID         string         `json:"taskId,omitempty"`
	ConversationID string         `json:"conversationId,omitempty"`
	Data           jsontext.Value `json:"data,omitzero"`
}

// EncodedSize returns the length in bytes of the event's JSON encoding, the
// size that [MaxEventBytes] limits.
func (e *SandboxEvent) EncodedSize() (int, error) {
	b, err := json.Marshal(e)
	if err != nil {
		return 0, err
	}
	return len(b), nil
}

// Command is what the control plane sends to the runner (POST [PathCommands]).
// Exactly one of the payloads is set, the one that matches Kind. ID is the
// idempotency key: the prompt id of a prompt, the steer id of a steer.
type Command struct {
	ID        string            `json:"id"`
	Kind      CommandKind       `json:"kind"`
	Prompt    *PromptCommand    `json:"prompt,omitzero"`
	Steer     *SteerCommand     `json:"steer,omitzero"`
	Interrupt *InterruptCommand `json:"interrupt,omitzero"`
	Install   *InstallCommand   `json:"install,omitzero"`
}

// PromptCommand starts a turn. ConversationID is always set, also for a new
// conversation (NewConversation true: the agent server makes it with that
// id). Model, ReasoningEffort, Speed and Cwd may be empty, which means the
// harness's own default and the home directory.
type PromptCommand struct {
	ConversationID  string   `json:"conversationId"`
	NewConversation bool     `json:"newConversation,omitzero"`
	Provider        Provider `json:"provider"`
	Model           string   `json:"model,omitempty"`
	ReasoningEffort string   `json:"reasoningEffort,omitempty"`
	Speed           Speed    `json:"speed,omitempty"`
	Prompt          string   `json:"prompt"`
	Cwd             string   `json:"cwd,omitempty"`
}

// SteerCommand adds a message to the running turn of a conversation.
type SteerCommand struct {
	ConversationID string `json:"conversationId"`
	Message        string `json:"message"`
}

// InterruptCommand stops the running turn of a conversation, or of every
// conversation when ConversationID is empty.
type InterruptCommand struct {
	ConversationID string `json:"conversationId,omitempty"`
}

// InstallCommand installs a harness.
type InstallCommand struct {
	Provider Provider `json:"provider"`
}

// CommandAccepted is the 202 answer to a prompt or install command.
type CommandAccepted struct {
	ID string `json:"id"`
}

// SteerResult is the 200 answer to a steer command, and the payload of a
// steer_result item. ID is the steer id. ConversationID is set in an item and
// left out of the HTTP answer. Native repeats Mode.Native().
type SteerResult struct {
	ID             string    `json:"id"`
	ConversationID string    `json:"conversationId,omitempty"`
	Mode           SteerMode `json:"mode"`
	Native         bool      `json:"native"`
}

// SteerRefused is the 409 answer to a steer command. LastTurn describes the
// conversation's last turn when the reason concerns it (turn_ended).
type SteerRefused struct {
	ID       string       `json:"id"`
	Reason   SteerRefusal `json:"reason"`
	LastTurn *TurnSummary `json:"lastTurn,omitzero"`
}

// TurnSummary is the end of a conversation's last turn, as the v1 API puts it
// in error.details.lastTurn. Error is set only for a failed turn.
type TurnSummary struct {
	PromptID string       `json:"promptId"`
	Status   PromptStatus `json:"status"`
	Error    string       `json:"error,omitempty"`
}

// InterruptResult is the 200 answer to an interrupt command: the
// conversations that had a running turn and were interrupted.
type InterruptResult struct {
	Conversations []string `json:"conversations"`
}

// Health is the answer to GET [PathHealth]. BootID is the agent server's
// boot id, the one its hello stated.
type Health struct {
	Version string `json:"version"`
	BootID  string `json:"bootId"`
}

// HarnessState is what the sandbox has of one harness.
//
// LocalLogin means the harness is logged in or configured inside the sandbox:
// its login file exists, or its own config names a key variable that is set
// (or holds a key inline), or the environment has one of its standard key
// variables. Only presence is reported, never a value. The agent server says
// hello again when the answer changes.
type HarnessState struct {
	Provider   Provider `json:"provider"`
	Installed  bool     `json:"installed"`
	Version    string   `json:"version,omitempty"`
	LocalLogin bool     `json:"localLogin"`
}

// OutboxRange is the range of seqs the agent server's outbox holds. An empty
// outbox is the zero range. FirstSeq is the oldest item held (not yet
// acknowledged) and LastSeq the newest item held, as found on disk or appended
// since. It is not the newest seq ever made: items lost with a reset or in a
// quarantined segment are not covered, and seqs between the two ends may be
// missing.
type OutboxRange struct {
	FirstSeq uint64 `json:"firstSeq"`
	LastSeq  uint64 `json:"lastSeq"`
}

// ConversationSummary is what the control plane keeps of a conversation:
// its counters after a turn, or what a hello found on disk.
type ConversationSummary struct {
	ID                string    `json:"id"`
	CreatedAt         time.Time `json:"createdAt"`
	LastPromptAt      time.Time `json:"lastPromptAt,omitzero"`
	Prompts           int       `json:"prompts"`
	LastHarness       Provider  `json:"lastHarness,omitempty"`
	LastModel         string    `json:"lastModel,omitempty"`
	LastPromptPreview string    `json:"lastPromptPreview,omitempty"`
}

// HelloRequest is the body of POST [PathHello]. Token is the runner token the
// control plane must send in every command.
type HelloRequest struct {
	BootID        string                `json:"bootId"`
	Version       string                `json:"version"`
	Port          int                   `json:"port"`
	Token         string                `json:"token"`
	Harnesses     []HarnessState        `json:"harnesses"`
	Conversations []ConversationSummary `json:"conversations"`
	Outbox        OutboxRange           `json:"outbox"`
}

// HelloResponse is the answer to a hello, in the success envelope of the
// API: OK is true and Type is [TypeAgentHello]. MaxParallel is the cap on
// turns that run at once in the sandbox.
type HelloResponse struct {
	OK          bool   `json:"ok"`
	Type        string `json:"type"`
	SandboxID   string `json:"sandboxId"`
	AckedSeq    uint64 `json:"ackedSeq"`
	MaxParallel int    `json:"maxParallel"`
}

// EventsRequest is the body of POST [PathEvents].
type EventsRequest struct {
	BootID string `json:"bootId"`
	Items  []Item `json:"items"`
}

// EventsResponse is the answer to an events batch, in the success envelope of
// the API: OK is true and Type is [TypeAgentEvents]. AckedSeq is the highest
// seq the control plane has applied.
type EventsResponse struct {
	OK       bool   `json:"ok"`
	Type     string `json:"type"`
	AckedSeq uint64 `json:"ackedSeq"`
}

// Item is one entry of an events batch. Exactly one payload is set, the one
// that matches Kind.
type Item struct {
	Seq          uint64               `json:"seq"`
	Kind         ItemKind             `json:"kind"`
	Event        *SandboxEvent        `json:"event,omitzero"`
	Delta        *Delta               `json:"delta,omitzero"`
	Run          *RunUpdate           `json:"run,omitzero"`
	SteerResult  *SteerResult         `json:"steerResult,omitzero"`
	Conversation *ConversationSummary `json:"conversation,omitzero"`
}

// Delta appends Text to the text of the open message of an event. Offset is
// where the text goes, counted in UTF-16 code units from the start of the
// message text; it must equal the length of the text stored so far.
type Delta struct {
	EventID        string `json:"eventId"`
	MessageID      string `json:"messageId"`
	ConversationID string `json:"conversationId"`
	PromptID       string `json:"promptId"`
	Offset         int64  `json:"offset"`
	Text           string `json:"text"`
}

// RunUpdate moves a prompt run to running or to one of its ends. Error says
// why a failed run failed. Model and Speed are what the turn actually used.
type RunUpdate struct {
	PromptID string       `json:"promptId"`
	Status   PromptStatus `json:"status"`
	Error    string       `json:"error,omitempty"`
	Model    string       `json:"model,omitempty"`
	Speed    Speed        `json:"speed,omitempty"`
}
