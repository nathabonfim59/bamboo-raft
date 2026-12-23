package agentrunner

// PrimeOptions configures the Prime Agent adapter; its fields are those of
// [PiOptions].
type PrimeOptions PiOptions

// Prime is the [Harness] for Prime Agent (provider "prime-agent"). It speaks
// the rpc protocol of pi (pirpc.go) with
//
//	prime-agent --mode rpc [--provider P] --model M [--thinking E] [--resume ID]
//
// (Prime 0.10.8 as M0 recorded it). It differs from pi in these ways: a run
// ends with agent_end (pi sends agent_settled after it); a steer is answered
// with success only; M0 recorded no Prime steer while a tool runs (its mock
// had no tool to run), so the adapter holds such a steer, as a guess, and
// sends it when the tool ended (and lists it in
// TurnEnded.Unacted if the turn ends before it was echoed); --resume without
// an id opens Prime's agents view, so it is only ever passed with one; the
// process is told not to send telemetry (PRIME_AGENT_TELEMETRY=0,
// DO_NOT_TRACK=1). The adapter writes no configuration: Prime reads
// ~/.prime/agent/models.json.
type Prime struct{ *piHarness }

// NewPrime returns the Prime Agent adapter.
func NewPrime(opts PrimeOptions) *Prime {
	return &Prime{newPiHarness(piPrime, PiOptions(opts))}
}
