// Package agentwire is the wire protocol between the agent server that runs
// inside every sandbox (part A of Phase 6) and the control plane (part B): the
// JSON types, the routes, the limits and the validation rules. Both sides
// import it, so neither can drift from the other. It does no I/O.
//
// # Two directions
//
// Commands go from the control plane to the agent server. The agent server
// listens on the guest loopback address, port [RunnerPort]. The control plane
// reaches it through a nodev1 OpenPort stream with localhost set, and sends
// one short HTTP/1.1 request per command:
//
//	POST [PathCommands]   body [Command]
//	GET  [PathHealth]     answer [Health]
//
// Events go from the agent server to the control plane as guest calls on the
// guest agent's unix socket (the node stamps the sandbox id on each call):
//
//	POST [PathHello]      body [HelloRequest]   answer [HelloResponse]
//	POST [PathEvents]     body [EventsRequest]  answer [EventsResponse]
//
// The two guest-call routes are guest-only: any caller that is not a guest
// call from inside the sandbox gets 404 not_found. The agent server calls
// them with "self" as the sandbox id, as above; the server registers
// [PatternHello] and [PatternEvents], where the id is "self" or the sandbox's
// own id, as for the git credential route (any other id is 404). They are
// documented in api/bbraft-ext.yaml. The runner routes live in the guest and
// are specified only here.
//
// A guest-call answer is in the success envelope of the API: the members ok
// (true) and type ([TypeAgentHello] or [TypeAgentEvents]), then its own. A
// failure is the API's error envelope.
//
// # Bearer token
//
// Every request to the runner carries "Authorization: Bearer <token>" (see
// [BearerHeader] and [ParseBearer]). The agent server makes the token at each
// start and sends it in its [HelloRequest]; the control plane keeps it sealed
// per sandbox and never logs it. The agent server compares it in constant time
// and answers 401 to a missing or wrong token before it reads the body. The
// token only matters if a user exposes [RunnerPort]; the control plane refuses
// to host that port as a second guard. Tokens are 32 to 128 printable ASCII
// characters.
//
// # Commands
//
// A [Command] has an id, a [CommandKind] and exactly one payload that matches
// the kind. The id is the idempotency key: the control plane sends a command
// again until it has an answer, and the agent server answers a repeated id
// with the result it gave the first time, without running it twice. For a
// prompt the id is the prompt id, for a steer the steer id.
//
// The answers, by kind:
//
//   - prompt and install: 202 with [CommandAccepted]. The work happens after
//     the answer; its progress comes back as events (below).
//   - steer: 200 with [SteerResult], or 409 with [SteerRefused].
//   - interrupt: 200 with [InterruptResult].
//   - a body that is not valid JSON or fails validation: 400; a body over
//     [MaxCallBody]: 413; a wrong token: 401; a kind the agent does not know:
//     400. A refusal never echoes the offending value.
//
// An interrupt with no conversation id means every conversation. A steer to a
// conversation without a turn is not an error of the transport: the agent
// answers with a [SteerMode] (native, native-continued, fallback or late)
// when it could deliver the message in some way, and with a [SteerRefusal]
// when it could not.
//
// # Events
//
// The agent server keeps an outbox on disk. Every item it wants the control
// plane to know gets a sequence number, [Item].Seq, that rises strictly for as
// long as the outbox exists. Numbers need not be contiguous (the agent server
// may drop an item that a later event of the same id replaces) but never
// repeat or fall.
//
// Delivery is at least once and idempotent:
//
//   - The agent server sends batches (an [EventsRequest]) in seq order and
//     removes items from the outbox only once an answer's AckedSeq covers
//     them. It sends them again after any failure.
//   - The control plane applies a batch's items in seq order, ignores items
//     whose seq is not above its stored acknowledged seq, and answers with the
//     new AckedSeq (the highest seq it has applied, which an empty batch also
//     reports).
//   - Within a batch the seqs are strictly increasing and above zero.
//   - A [HelloResponse] carries the control plane's AckedSeq. If it is above
//     the agent server's own last seq (the disk came back from an older
//     snapshot), the agent server numbers its next item AckedSeq+1, so
//     nothing it sends is mistaken for an item already applied.
//
// An event item is a whole [SandboxEvent]; the same event id again replaces
// the earlier one and keeps its position. A delta item appends Text to the
// open message text of an event, and is applied only when Offset equals the
// length of the text stored so far, so a repeated delta changes nothing.
// Offset counts UTF-16 code units, as the length of a JavaScript string does.
// A run item moves a prompt to running or to one of its ends; the agent server
// never reports queued or sending, which are control-plane states. A
// steer_result item reports the outcome of a steer once the agent server
// knows it; a conversation item reports a conversation's counters after a
// turn.
//
// # Hello
//
// The agent server says hello at every start, before its first events batch,
// and again after any failed call that may have lost the control plane's
// state. The hello states the boot id (new at every start of the agent
// server), the version, the runner port and token, which harnesses are
// installed and signed in, the conversations found on disk, and the range of
// seqs still in the outbox. The control plane answers with the sandbox id (the
// agent server drops its outbox when the id differs from the one it stored:
// the disk is a copy), the acknowledged seq and the cap on parallel turns.
//
// An events batch whose BootID differs from the BootID of the last hello is
// refused, and the agent server then says hello again.
//
// # Trust
//
// Everything the agent server sends is written inside the sandbox, where any
// process can reach the guest socket. The control plane validates every
// request and every answer from the sandbox with the Validate methods of this
// package, enforces the state machine itself and never derives a bill, a usage
// figure or a permission from an event. The agent server validates every
// command the same way before it acts.
//
// # Limits
//
// A guest call body is at most [MaxCallBody]. A batch is cut at
// [MaxBatchBytes] and [MaxItemsPerBatch]; one event is at most
// [MaxEventBytes] as JSON, which the agent server reaches by cutting tool
// results over [MaxToolResultBytes] and replacing images over [MaxImageBytes]
// with a marker before it sends. A prompt is at most [MaxPromptBytes] and a
// steer message [MaxSteerBytes]. Ids are at most [MaxIDLen] bytes of
// [A-Za-z0-9_.:-]; conversation ids are lowercase hyphenated UUIDs. A hello
// lists at most [MaxConversationsInHello] conversations, and a conversation's
// prompt preview is at most [PreviewChars] characters. Prompt, message and
// delta text, run and turn errors, and prompt previews must be valid UTF-8
// without NUL bytes (the control plane stores them in a database that refuses
// NUL); the sender replaces them.
//
// A 400 answer means the request itself is wrong, so sending it again
// unchanged will never succeed: the agent server drops or repairs the item
// that broke a rule instead of retrying it.
//
// # Validation errors
//
// A [HelloRequest] holds the runner token, so it prints and logs with the
// token replaced by a placeholder (String, GoString and LogValue); only its
// JSON carries the token. A hello encodes to at most [MaxBatchBytes] too.
//
// Validate methods return a *[FieldError] naming the field (for example
// "items[2].delta.offset") and the rule it broke. They never include the
// value, because values can be secrets or prompts.
package agentwire
