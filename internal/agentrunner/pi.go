package agentrunner

// Pi is the [Harness] for the pi coding agent. It runs one long-lived
//
//	pi --mode rpc [--provider P] --model M [--thinking E] [--session ID]
//
// process per conversation, in its own process group (pi 1.10.0 as M0
// recorded it; the engine is in pirpc.go). The prompt and the steers travel
// only as JSON lines on stdin, never in the command line. The session id of
// get_state is the native session, resumed with --session. The process lives
// on between the turns of a conversation and ends when it was idle for
// IdleTimeout, on Close, when its turn's context is cancelled, or when it
// dies.
//
// A steer is the rpc steer command, taken while text streams and while a
// tool runs (pi answers with disposition "queued"). The adapter writes no
// configuration: pi reads ~/.pi/agent/models.json, where the agent server's
// config merge names the provider's base URL and key variable.
type Pi struct{ *piHarness }

// NewPi returns the pi adapter.
func NewPi(opts PiOptions) *Pi { return &Pi{newPiHarness(piPi, opts)} }
