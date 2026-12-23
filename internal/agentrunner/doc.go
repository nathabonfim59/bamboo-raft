// Package agentrunner is the agent server that runs inside every sandbox
// (`bbraft-guest agent-server`, as the sandbox user): it takes commands from
// the control plane, runs agent harnesses through adapters (see Harness), and
// sends what they do back as events. It speaks the protocol of package
// agentwire and holds no platform credential.
//
// # Commands
//
// The command server listens on the guest loopback address, port
// agentwire.RunnerPort, and answers only requests that carry the runner
// token, a random value made at every start and stated in the hello. A
// command is validated before anything else, and its id is remembered for
// the whole boot: a repeated id gets the first answer and runs nothing. An
// answer of status 500 or more is not remembered: a retry of the id runs the
// command again.
//
// # Turns
//
// A prompt command queues a prompt run on its conversation. One run at a
// time runs per conversation, in the order the prompts came, and at most a
// cap of runs at once in the sandbox: the hello answer's maxParallel, or the
// sandbox environment's BBRAFT_MAX_PARALLEL_CONVERSATIONS when that is a
// positive integer ([Options].ParallelEnvAlias names one more variable). A
// prompt for a conversation that is not on disk, without the
// new-conversation flag, fails.
//
// A run starts the harness (installing it first when it is missing, shown as
// a response event with one tool call), then reads the turn's happenings
// into events. It may take several harness turns: a steer continues the run
// it reached, it never makes a run of its own. An install takes at most 15
// minutes, one at a time per harness; while one runs, the waiting runs of
// that harness take no slot of the cap, so other harnesses' runs go first.
// A run's error is the first line of what failed, at most 512 bytes.
//
// # Disabled harnesses
//
// The variable [DenyEnv] (BBRAFT_AGENTS_DENY) lists, separated by commas, the
// providers that are disabled in this sandbox; names may be aliases and any
// case. The list is the union of the agent server's own environment
// ([Options].ProcessEnv) and the composed environment (that plus the sandbox
// environment store), so the store cannot lift a deny made where the server
// runs. It is read at the start of every run, at every hello and for every
// install command, so a change reaches the next one. A run for a disabled
// provider fails at once with "the <provider> harness is disabled in this
// sandbox" before anything of the harness is called: no Detect, no Install,
// no Start. An install command for it is refused with 403 (harness_disabled)
// and installs nothing, and the hello reports the harness as not installed
// without detecting it. Other providers are unaffected. An environment that
// cannot be read fails the run, refuses the install command with 503, and
// makes the hello report every harness as not installed, without detecting
// any. The install helper (bbraft-agents) refuses a listed provider too.
//
// # Harnesses without a credential
//
// The control plane accepts every prompt; whether the harness has a credential
// is decided here, right after the deny check and before anything of the
// harness runs (no Install, no Start). The look is made at that moment, so a
// config written a second before the prompt counts: a key variable of the
// composed environment (delivered from the credential profile, or the
// sandbox's own) that the detector or the control plane's list
// (credprofiles.Configured) knows, a config that holds a key or names a set
// variable, or a login file. With none the run fails with
// credprofiles.NotConfiguredMessage, the provider_not_configured message.
// The hello's localLogin is the same look made earlier; it never refuses a
// prompt.
//
// # Steer
//
// A steer to a conversation with a run in progress is delivered to it:
//
//   - native: the harness takes it into its running turn. If the harness
//     ends the turn without acting on it, the run goes on with one more turn
//     whose input is the message, and the steer settles as native-continued
//     (its event and steer_result go out again with that mode). The HTTP
//     answer says native.
//   - fallback: the harness has no such primitive. The turn is interrupted
//     and the run goes on, in the same session, with "Continue what you were
//     doing." and the message.
//   - When the run has no live harness turn (installing, starting, between
//     two turns), the steer waits and is delivered when the next turn starts:
//     through the harness's steer, or folded into the next turn's input for a
//     harness without one. The answer is given at once.
//
// A steer to a conversation whose last run ended less than five seconds ago,
// or whose run decided to end (its last turn is over, it failed, or it was
// interrupted) but has not reported it yet, becomes a turn of its own
// (late). A late turn is not a prompt run: it
// sends no run items and no prompt event, and its response events carry the
// steer id as their taskId. The control plane may therefore show the sandbox
// idle while a late turn runs; its events still push the sandbox's TTL. It
// counts against the cap like a run.
//
// A steer is refused with turn_not_started when the conversation's next
// prompt is still queued (behind the cap), with turn_ended and the last
// prompt run's end when its runs are over, with no_turn when it never had
// one, and with delivery_failed when the harness refused the message. Every
// steer that is delivered makes a steer event and a steer_result item.
//
// An interrupt command stops the runs in progress of one conversation, or of
// every conversation, also while they install or start their harness;
// queued runs stay queued. Once the agent server is stopping, commands get
// 503.
//
// # Events and the outbox
//
// Every item for the control plane goes to the outbox under
// <StateDir>/outbox: append-only segment files, fsynced before an item is
// sent, removed once acknowledged, headed by a file with the sandbox id and
// the acknowledged seq. Seqs rise strictly for as long as the outbox exists.
// A hello answer that names another sandbox (the disk is a copy) drops the
// outbox but never the conversations. A segment that cannot be read three
// times in a row is renamed aside ("quarantine-<name>"), its seq range is
// logged and its items are given up, so the seqs after it go on.
// GET /v1/health counts given-up items in droppedItems.
//
// The sender says hello at start, after a 409 (stale boot), after a failed
// call that may have lost the control plane's state, and after an install;
// then it sends batches in seq order: at once (within 4 calls a second) when
// a status changes, and every 250 ms while text streams, each batch within
// agentwire.MaxBatchBytes and agentwire.MaxItemsPerBatch.
//
// Response events have stable ids: "<messageId>" for a message's text and
// "<messageId>-tools" for its tool calls and results; the same id again
// replaces the event. Text streams as delta items at UTF-16 offsets. Tool
// results over agentwire.MaxToolResultBytes are cut with a marker, images
// over agentwire.MaxImageBytes become a marker with their size, and an
// event's biggest parts are cut until it fits agentwire.MaxEventBytes.
//
// # Conversations
//
// Each conversation is a directory under <StateDir>/conversations: meta.json
// (counters, last harness and model, the preview of the last prompt, the
// native session id per harness, the end of the last prompt run, the last
// run, what each harness's session has seen and the last handoffs),
// runs.jsonl (its runs and the run of each steer; see below) and
// transcript.jsonl, the conversation's events in their final form, one per
// line; a later line with the same event id replaces an earlier one. The
// hello lists the conversations, newest first.
//
// # Harness switch
//
// The transcript is the conversation; a harness's native session is only a
// cache of it. runs.jsonl, beside it, lists the runs in the order they
// started with their harness, and the run each steer belongs to. meta.json
// records, per harness, its session and the last run that session saw: set
// once the harness produced an event for the run (it took the prompt), not
// when a run failed before that.
//
// A run gets a handoff only when a turn its harness's session has not seen
// ran on another harness; turns that ran on the same harness without
// leaving a session are not handed over. The handoff is a plain-text history
// of the turns that session has not seen (the user's prompts and steers, the
// assistant's last text, each tool call as one line with a short argument
// summary and ok or error, at most three lines of its result, images as a
// marker), oldest first, between a header and a separator, before the
// prompt. A harness without a session gets every turn in a new session. A
// stale session is resumed with only the turns after its last one; the turn
// also carries the full handoff ([TurnSpec].FreshPrompt), which an adapter
// sends instead when the resume is refused and it starts a new session. A
// session whose last seen run is unknown (no record, or a run that is not
// listed) is dropped and a new one gets every turn. The handoff, header and
// separator included, is cut to a budget of 24k tokens (bytes/4) by leaving
// out the oldest turns (it says how many); a single turn over the budget
// loses its middle. A switch never drops another harness's session; a
// harness's own session is dropped only in the unknown case above.
//
// A run that started with a handoff is recorded in meta.json ("handoffs":
// the run id, the harness it went to and came from, the turns handed over
// and those left out, whether a session was resumed; the last 32 runs) and
// in one log line with the same figures. Nothing of it is in the events.
//
// # Secrets
//
// The runner token, prompt and message text, and the sandbox environment
// never appear in a log line or an error.
package agentrunner
