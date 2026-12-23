package agentwire

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

// Routes, port and token header of the protocol.
const (
	// RunnerPort is the guest loopback port the agent server listens on.
	RunnerPort = 7999

	// TokenHeader is the request header that carries the runner token.
	TokenHeader = "Authorization"
	// TokenScheme is the scheme of [TokenHeader]: "Bearer <token>".
	TokenScheme = "Bearer"

	// PathCommands is the runner route that takes a [Command] (POST).
	PathCommands = "/v1/commands"
	// PathHealth is the runner route that answers with [Health] (GET).
	PathHealth = "/v1/health"

	// PathHello is the guest-call route of [HelloRequest] (POST), in the
	// "self" form the agent server calls.
	PathHello = "/api/bbraft/sandboxes/self/agent/hello"
	// PathEvents is the guest-call route of [EventsRequest] (POST), in the
	// "self" form the agent server calls.
	PathEvents = "/api/bbraft/sandboxes/self/agent/events"

	// PatternHello is [PathHello] as the server registers it: the sandbox id
	// segment is "self" or the sandbox's own id, as for the git credential
	// route. Any other id, and any caller that is not a guest call, gets 404.
	PatternHello = "/api/bbraft/sandboxes/{sandboxId}/agent/hello"
	// PatternEvents is [PathEvents] as the server registers it; see
	// [PatternHello].
	PatternEvents = "/api/bbraft/sandboxes/{sandboxId}/agent/events"

	// TypeAgentHello is the "type" of a [HelloResponse].
	TypeAgentHello = "agent.hello"
	// TypeAgentEvents is the "type" of an [EventsResponse].
	TypeAgentEvents = "agent.events"
)

// Size and count limits. Byte limits count bytes of the UTF-8 text or of the
// JSON encoding, as each one says.
const (
	// MaxCallBody is the largest guest call body. It is the limit of
	// guestcall.MaxBody (the nodev1 message size), repeated here so that this
	// package imports no guest code.
	MaxCallBody = 1 << 20
	// MaxBatchBytes is the largest JSON encoding of an [EventsRequest]; it
	// leaves room under [MaxCallBody] for the call's own framing.
	MaxBatchBytes = 960 << 10
	// MaxEventBytes is the largest JSON encoding of one [SandboxEvent].
	MaxEventBytes = 900 << 10
	// MaxToolResultBytes is the largest tool result the agent server keeps
	// whole in an event; it cuts longer ones with a marker. Not checked by
	// Validate (the event size is).
	MaxToolResultBytes = 256 << 10
	// MaxImageBytes is the largest image the agent server keeps in an event;
	// it replaces a larger one with a marker that states its size. Not checked
	// by Validate.
	MaxImageBytes = 256 << 10
	// MaxItemsPerBatch is the most items in one [EventsRequest].
	MaxItemsPerBatch = 512
	// MaxPromptBytes is the largest [PromptCommand].Prompt.
	MaxPromptBytes = 256 << 10
	// MaxSteerBytes is the largest [SteerCommand].Message.
	MaxSteerBytes = 64 << 10
	// MaxIDLen is the longest id (event, message, prompt, command, boot,
	// sandbox) in bytes.
	MaxIDLen = 128
	// MaxConversationsInHello is the most conversations a [HelloRequest] lists.
	MaxConversationsInHello = 1000
	// PreviewChars is the longest [ConversationSummary].LastPromptPreview, in
	// characters (Unicode code points).
	PreviewChars = 80

	// MaxErrorBytes is the longest [RunUpdate].Error in bytes.
	MaxErrorBytes = 8 << 10
	// MaxModelLen is the longest model name in bytes.
	MaxModelLen = 256
	// MaxCwdLen is the longest working directory in bytes.
	MaxCwdLen = 4096
	// MinTokenLen and MaxTokenLen bound the runner token's length.
	MinTokenLen = 32
	// MaxTokenLen is the longest runner token.
	MaxTokenLen = 128
)

// BearerHeader returns the value of [TokenHeader] for token.
func BearerHeader(token string) string { return TokenScheme + " " + token }

// ParseBearer returns the token of an Authorization header value. The scheme
// is matched without regard to case; ok is false for a missing scheme or an
// empty token.
func ParseBearer(header string) (token string, ok bool) {
	n := len(TokenScheme)
	if len(header) <= n+1 || header[n] != ' ' || !strings.EqualFold(header[:n], TokenScheme) {
		return "", false
	}
	token = header[n+1:]
	if token == "" || strings.ContainsAny(token, " \t") {
		return "", false
	}
	return token, true
}

// Provider is an agent harness, by its canonical name: what
// Conversation.lastHarness of the v1 API shows.
type Provider string

// The harnesses.
const (
	ProviderClaude      Provider = "claude"
	ProviderCodex       Provider = "codex"
	ProviderPi          Provider = "pi"
	ProviderOpenCode    Provider = "opencode"
	ProviderPrimeAgent  Provider = "prime-agent"
	ProviderKimi        Provider = "kimi"
	ProviderMistral     Provider = "mistral"
	ProviderAntigravity Provider = "antigravity"
)

// Providers lists every canonical provider, in a fixed order.
func Providers() []Provider {
	return []Provider{
		ProviderClaude, ProviderCodex, ProviderPi, ProviderOpenCode,
		ProviderPrimeAgent, ProviderKimi, ProviderMistral, ProviderAntigravity,
	}
}

// Valid reports whether p is a canonical provider name.
func (p Provider) Valid() bool { return slices.Contains(Providers(), p) }

// ParseProvider returns the provider named by s: a canonical name or one of
// the aliases claude-code (claude), prime (prime-agent), kimi-code (kimi) and
// agy (antigravity). ok is false for anything else.
func ParseProvider(s string) (Provider, bool) {
	switch s {
	case "claude-code":
		return ProviderClaude, true
	case "prime":
		return ProviderPrimeAgent, true
	case "kimi-code":
		return ProviderKimi, true
	case "agy":
		return ProviderAntigravity, true
	}
	p := Provider(s)
	return p, p.Valid()
}

// ParseProviderList reads a comma-separated list of providers, canonical
// names or aliases in any case, with blanks around each name. Names that are
// no provider are returned in unknown, as written (trimmed); the providers
// are canonical, without repeats, in the order first named.
func ParseProviderList(s string) (providers []Provider, unknown []string) {
	for name := range strings.SplitSeq(s, ",") {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		p, ok := ParseProvider(strings.ToLower(name))
		switch {
		case !ok:
			unknown = append(unknown, name)
		case !slices.Contains(providers, p):
			providers = append(providers, p)
		}
	}
	return providers, unknown
}

// DenyEnv names the environment variable that lists, separated by commas, the
// providers a machine refuses: the agent server and bbraft-agents in a sandbox,
// and the server itself for the providers of its warm pool. Names may be
// aliases and any case ([ParseProviderList]).
const DenyEnv = "BBRAFT_AGENTS_DENY"

// DefaultPoolAgentsTimeout bounds all the installs of one warm pool VM
// (-pool.agents-timeout). Each harness takes seconds to a minute on a good
// link, so ten minutes leave room for all six.
const DefaultPoolAgentsTimeout = 10 * time.Minute

// installers maps a provider to the name `bbraft-agents install` takes for it:
// the script images/agents/<name>.sh. It is the one spelling, used by the
// agent server and by the warm pool. A provider without an entry has no
// installer (antigravity, today).
var installers = map[Provider]string{
	ProviderClaude:     "claude",
	ProviderCodex:      "codex",
	ProviderPi:         "pi",
	ProviderOpenCode:   "opencode",
	ProviderPrimeAgent: "prime",
	ProviderKimi:       "kimi",
	ProviderMistral:    "mistral",
}

// Installer returns the name `bbraft-agents install` takes for p, and false
// when p has no installer.
func (p Provider) Installer() (string, bool) {
	name, ok := installers[p]
	return name, ok
}

// InstallerName is [Provider.Installer] for a caller that has already checked:
// the provider's own name when it has no installer.
func (p Provider) InstallerName() string {
	if name, ok := installers[p]; ok {
		return name
	}
	return string(p)
}

// PoolAgentSet reads the providers of a warm pool's agent set (-pool.agents):
// canonical names or aliases in any case. It answers the canonical providers,
// sorted and without repeats. An unknown name, and a provider with no
// installer, are errors that name the provider.
func PoolAgentSet(names []string) ([]Provider, error) {
	providers, unknown := ParseProviderList(strings.Join(names, ","))
	if len(unknown) > 0 {
		return nil, fmt.Errorf("unknown provider %q", unknown[0])
	}
	for _, p := range providers {
		if _, ok := p.Installer(); !ok {
			return nil, fmt.Errorf("provider %q has no installer", p)
		}
	}
	slices.Sort(providers)
	return providers, nil
}

// PoolAgentKey is the canonical text of a set from [PoolAgentSet]: the names
// joined by commas ("" for none). It is what a pool row keeps.
func PoolAgentKey(set []Provider) string {
	names := make([]string, len(set))
	for i, p := range set {
		names[i] = string(p)
	}
	return strings.Join(names, ",")
}

// PromptStatus is the state of a prompt run.
type PromptStatus string

// The prompt states. The agent server reports only running and the three ends.
const (
	PromptSending     PromptStatus = "sending"
	PromptQueued      PromptStatus = "queued"
	PromptRunning     PromptStatus = "running"
	PromptFinished    PromptStatus = "finished"
	PromptFailed      PromptStatus = "failed"
	PromptInterrupted PromptStatus = "interrupted"
)

// PromptStatuses lists every status, in life-cycle order.
func PromptStatuses() []PromptStatus {
	return []PromptStatus{
		PromptSending, PromptQueued, PromptRunning,
		PromptFinished, PromptFailed, PromptInterrupted,
	}
}

// Valid reports whether s is a known status.
func (s PromptStatus) Valid() bool { return slices.Contains(PromptStatuses(), s) }

// Done reports whether s is an end: finished, failed or interrupted.
func (s PromptStatus) Done() bool {
	return s == PromptFinished || s == PromptFailed || s == PromptInterrupted
}

// SteerMode is how a steer message reached the agent.
type SteerMode string

// The steer modes.
const (
	// SteerNative: the harness took the message into the running turn.
	SteerNative SteerMode = "native"
	// SteerNativeContinued: the harness accepted it but the turn ended without
	// acting on it, so the agent server ran it at once as its own turn.
	SteerNativeContinued SteerMode = "native-continued"
	// SteerFallback: the agent server interrupted the turn and continued the
	// same session with the message.
	SteerFallback SteerMode = "fallback"
	// SteerLate: no turn was running when it arrived; it became a new turn.
	SteerLate SteerMode = "late"
)

// SteerModes lists every mode.
func SteerModes() []SteerMode {
	return []SteerMode{SteerNative, SteerNativeContinued, SteerFallback, SteerLate}
}

// Valid reports whether m is a known mode.
func (m SteerMode) Valid() bool { return slices.Contains(SteerModes(), m) }

// Native reports whether the harness itself took the message: native and
// native-continued.
func (m SteerMode) Native() bool { return m == SteerNative || m == SteerNativeContinued }

// SteerRefusal is why a steer was refused.
type SteerRefusal string

// The refusal reasons.
const (
	RefusalTurnEnded      SteerRefusal = "turn_ended"
	RefusalTurnNotStarted SteerRefusal = "turn_not_started"
	RefusalNoTurn         SteerRefusal = "no_turn"
	// RefusalNotRunning is made by the control plane when the sandbox is not
	// up; the agent server never sends it.
	RefusalNotRunning     SteerRefusal = "not_running"
	RefusalDeliveryFailed SteerRefusal = "delivery_failed"
)

// SteerRefusals lists every reason.
func SteerRefusals() []SteerRefusal {
	return []SteerRefusal{
		RefusalTurnEnded, RefusalTurnNotStarted, RefusalNoTurn,
		RefusalNotRunning, RefusalDeliveryFailed,
	}
}

// Valid reports whether r is a known reason.
func (r SteerRefusal) Valid() bool { return slices.Contains(SteerRefusals(), r) }

// Speed is the speed tier of a prompt.
type Speed string

// The speed tiers.
const (
	SpeedStandard  Speed = "standard"
	SpeedFast      Speed = "fast"
	SpeedUltrafast Speed = "ultrafast"
)

// Speeds lists every tier.
func Speeds() []Speed { return []Speed{SpeedStandard, SpeedFast, SpeedUltrafast} }

// Valid reports whether s is a known tier.
func (s Speed) Valid() bool { return slices.Contains(Speeds(), s) }

// CommandKind is what a [Command] asks for.
type CommandKind string

// The command kinds.
const (
	CommandPrompt    CommandKind = "prompt"
	CommandSteer     CommandKind = "steer"
	CommandInterrupt CommandKind = "interrupt"
	CommandInstall   CommandKind = "install"
)

// CommandKinds lists every kind.
func CommandKinds() []CommandKind {
	return []CommandKind{CommandPrompt, CommandSteer, CommandInterrupt, CommandInstall}
}

// Valid reports whether k is a known kind.
func (k CommandKind) Valid() bool { return slices.Contains(CommandKinds(), k) }

// ItemKind is what an [Item] of an events batch carries.
type ItemKind string

// The item kinds.
const (
	ItemEvent        ItemKind = "event"
	ItemDelta        ItemKind = "delta"
	ItemRun          ItemKind = "run"
	ItemSteerResult  ItemKind = "steer_result"
	ItemConversation ItemKind = "conversation"
)

// ItemKinds lists every kind.
func ItemKinds() []ItemKind {
	return []ItemKind{ItemEvent, ItemDelta, ItemRun, ItemSteerResult, ItemConversation}
}

// Valid reports whether k is a known kind.
func (k ItemKind) Valid() bool { return slices.Contains(ItemKinds(), k) }

// EventType is the type of a [SandboxEvent], by the names of the v1 API's
// event schemas.
//
// The v1 API names the usage-limit and compaction events by their schema
// names ErrorEvent and CompletionEvent; their type values are usage_limit and
// compaction_complete. A failed turn is a prompt event with status failed,
// not a separate type.
type EventType string

// The event types.
const (
	EventPrompt             EventType = "prompt"
	EventResponse           EventType = "response"
	EventSteer              EventType = "steer"
	EventUsageLimit         EventType = "usage_limit"
	EventCompactionComplete EventType = "compaction_complete"
)

// EventTypes lists every type.
func EventTypes() []EventType {
	return []EventType{
		EventPrompt, EventResponse, EventSteer,
		EventUsageLimit, EventCompactionComplete,
	}
}

// Valid reports whether t is a known type.
func (t EventType) Valid() bool { return slices.Contains(EventTypes(), t) }
