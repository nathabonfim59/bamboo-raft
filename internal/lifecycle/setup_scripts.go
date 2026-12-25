package lifecycle

// The setup scripts after ready: first the repositories' scripts of the latest
// start in the environment's order, then the create's own. No job waits for
// them, so a 60 minute script holds no worker, no lease and no connection. One
// loop per lifecycle process takes the sandboxes whose scripts are due
// (db.Store.DueSetupScripts) and moves each one step:
//
//	S1  claim: process id, command record and mark in one transaction, under the
//	    sandbox's guard, after GetVM said the boot is the one the row knows.
//	N   StartProcess with the two ids (idempotent), still under the guard: a late
//	    call can't reach the next boot.
//	S2  started. The guard goes; it was held for a few seconds.
//	N   GetProcess on each later look, without the guard.
//	S3  the end: exit code, the cleaned end of stderr, the command record.
//
// A claim is never taken back, so a script runs at most once. A claim of an
// earlier boot, or of a sandbox that stopped, ends as "interrupted" without
// another StartProcess. The script's text travels in the call's environment;
// the command is fixed text with the command id in it, so a process that does
// not carry it is not ours.

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	// DefaultSetupTimeout is how long one setup script may run
	// (-lifecycle.setup-timeout-seconds); MaxSetupTimeout is the most it can be
	// set to.
	DefaultSetupTimeout = 60 * time.Minute
	MaxSetupTimeout     = 2 * time.Hour

	// setupScriptVar carries the script into the guest.
	setupScriptVar = "BBRAFT_SETUP_SCRIPT"
	// setupBatch is how many sandboxes one look takes, setupGuards how many of
	// them hold their guard at once.
	setupBatch  = 32
	setupGuards = 4
	// setupHold keeps a taken sandbox from another server's look; setupIdle is
	// the next look at one that is not ready (becoming ready makes it due).
	setupHold = 30 * time.Second
	setupIdle = 10 * time.Minute
	// setupPoll is the pause of a loop that found nothing due.
	setupPoll = time.Second
	// setupCallTimeout bounds one node call of the loop, setupGuardWait the wait
	// for a guard that other work holds.
	setupCallTimeout = 30 * time.Second
	setupGuardWait   = 2 * time.Second
	// The looks at a running script: a tenth of its age, within these.
	setupCheckMin = time.Second
	setupCheckMax = 10 * time.Second
	// The contract's limits of a call's variables (node.proto ApplyEnvironment).
	maxCallVarBytes = 128<<10 - 2
	maxCallEnvBytes = 1 << 20
)

// setupScriptCommand is what bash -lc runs: the command id marks the process as
// ours, the script comes from the environment and leaves it before it runs.
func setupScriptCommand(commandID string) string {
	return ": " + commandID + "; s=$" + setupScriptVar + "; unset " + setupScriptVar + "; set -e; eval \"$s\""
}

// setupLabel is what the command history shows instead of the script.
func setupLabel(s db.SetupScript, name string) string {
	if s.Position == db.SetupScriptCreate {
		return "setup script"
	}
	return "setup script of " + name
}

// setupLoop moves the due scripts until ctx ends.
func (w *Worker) setupLoop(ctx context.Context) {
	for ctx.Err() == nil {
		n, err := w.setupRound(ctx)
		if err != nil && ctx.Err() == nil {
			w.log.Warn("setup scripts look failed", "reason", classify(err))
		}
		if n < setupBatch && !sleepCtx(ctx, setupPoll) {
			return
		}
	}
}

// setupRound looks once at the sandboxes whose scripts are due, at most
// setupGuards at a time, and reports how many it took.
func (w *Worker) setupRound(ctx context.Context) (int, error) {
	due, err := w.store.DueSetupScripts(ctx, setupBatch, setupHold)
	if err != nil {
		return 0, err
	}
	round := newSetupRound()
	places := make(chan struct{}, setupGuards)
	var wg sync.WaitGroup
	for _, d := range due {
		places <- struct{}{}
		wg.Go(func() {
			defer func() { <-places }()
			w.lookAtScripts(ctx, round, d)
		})
	}
	wg.Wait()
	return len(due), nil
}

// setupRound is one look. The first call to a node in it goes alone, and a node
// that failed it gets no further call: one failing node costs one call per
// round, whatever it holds.
type setupRound struct {
	mu    sync.Mutex
	cond  *sync.Cond
	nodes map[string]nodeState
}

type nodeState int

const (
	nodeUnknown nodeState = iota
	nodeProbing
	nodeUp
	nodeDown
)

func newSetupRound() *setupRound {
	r := &setupRound{nodes: map[string]nodeState{}}
	r.cond = sync.NewCond(&r.mu)
	return r
}

// use reports whether node may be called. The caller that makes the node's first
// call of the round reports its answer with answered; done must be called in
// every case, and wakes the others if that answer never came.
func (r *setupRound) use(node string) (done func(), ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for r.nodes[node] == nodeProbing {
		r.cond.Wait()
	}
	switch r.nodes[node] {
	case nodeDown:
		return func() {}, false
	case nodeUp:
		return func() {}, true
	}
	r.nodes[node] = nodeProbing
	return func() {
		r.mu.Lock()
		if r.nodes[node] == nodeProbing {
			r.nodes[node] = nodeUnknown
			r.cond.Broadcast()
		}
		r.mu.Unlock()
	}, true
}

// answered records how a call to node went. Answers about the sandbox or the
// request say the node is there.
func (r *setupRound) answered(node string, err error) {
	state := nodeUp
	switch status.Code(err) {
	case codes.OK, codes.NotFound, codes.FailedPrecondition, codes.AlreadyExists, codes.InvalidArgument:
	default:
		state = nodeDown
	}
	r.mu.Lock()
	if r.nodes[node] != nodeDown {
		r.nodes[node] = state
	}
	r.cond.Broadcast()
	r.mu.Unlock()
}

// lookAtScripts moves one sandbox's scripts one step.
func (w *Worker) lookAtScripts(ctx context.Context, round *setupRound, d db.DueSetup) {
	st, err := w.store.SandboxSetupScripts(ctx, d.OwnerID, d.SandboxID)
	if err != nil {
		if !errors.Is(err, db.ErrNotFound) {
			w.log.Warn("setup scripts read failed", "sandbox", d.SandboxID, "reason", classify(err))
		}
		return
	}
	next := st.Next()
	if next == nil {
		if st.Open {
			w.lookIn(ctx, st.Sandbox, setupIdle) // the create's script waits for its files
		}
		return
	}
	sbx := st.Sandbox
	switch {
	case next.Claimed && (next.Generation != sbx.LifecycleGeneration || !readyState(sbx.State)):
		// The boot it was claimed in is gone, or going; nothing is started again.
		w.endScript(ctx, sbx, *next, db.ScriptResult{Status: db.SetupStatusFailed, Reason: db.ScriptReasonInterrupted})
	case !next.Claimed && next.Position != db.SetupScriptCreate && next.Generation != sbx.LifecycleGeneration:
		// A start of a later boot did not look at repositories: its rows are old.
		w.endScript(ctx, sbx, *next, db.ScriptResult{Status: db.SetupStatusFailed, Reason: db.ScriptReasonInterrupted})
	case !next.Claimed && next.Position != db.SetupScriptCreate &&
		next.CloneStatus != db.CloneCloned && next.CloneStatus != db.ClonePresent:
		w.endScript(ctx, sbx, *next, db.ScriptResult{Status: db.SetupStatusFailed, Reason: db.ScriptReasonNotCloned})
	case !readyState(sbx.State) || sbx.NodeID == nil:
		w.lookIn(ctx, sbx, setupIdle)
	default:
		done, ok := round.use(*sbx.NodeID)
		defer done()
		switch {
		case !ok:
			// The hold brings it back in the next round.
		case next.Started:
			w.checkScript(ctx, round, sbx, *next)
		default:
			w.startScript(ctx, round, sbx, *next)
		}
	}
}

// lookIn sets the sandbox's next look.
func (w *Worker) lookIn(ctx context.Context, sbx db.Sandbox, after time.Duration) {
	if err := w.store.LookAtSetupScriptsIn(ctx, sbx.OwnerID, sbx.ID, after); err != nil && ctx.Err() == nil {
		w.log.Warn("setup script look not set", "sandbox", sbx.ID, "reason", classify(err))
	}
}

// endScript records the end of a script. Its log has the reason and the exit
// code, never the output.
func (w *Worker) endScript(ctx context.Context, sbx db.Sandbox, s db.SetupScript, r db.ScriptResult) {
	err := w.store.FinishSetupScript(ctx, sbx.OwnerID, sbx.ID, s, r)
	switch {
	case errors.Is(err, db.ErrConflict), errors.Is(err, db.ErrNotFound):
		return // another server ended it, or the sandbox is gone
	case err != nil:
		if ctx.Err() == nil {
			w.log.Warn("setup script end not recorded", "sandbox", sbx.ID, "reason", classify(err))
		}
		return
	}
	attrs := []any{"sandbox", sbx.ID, "position", s.Position, "status", string(r.Status)}
	if r.Reason != "" {
		attrs = append(attrs, "reason", r.Reason)
	}
	if r.ExitCode != nil {
		attrs = append(attrs, "exit_code", *r.ExitCode)
	}
	w.log.Info("setup script ended", attrs...)
}

// startScript claims a waiting script and starts it, or starts a claimed one
// that a crash left unstarted.
func (w *Worker) startScript(ctx context.Context, round *setupRound, sbx db.Sandbox, s db.SetupScript) {
	text, err := w.store.SetupScriptText(ctx, sbx.OwnerID, sbx.ID, s)
	if errors.Is(err, db.ErrNotFound) {
		w.endScript(ctx, sbx, s, db.ScriptResult{Status: db.SetupStatusFailed, Reason: db.ScriptReasonUnknown})
		return
	}
	if err != nil {
		w.log.Warn("setup script read failed", "sandbox", sbx.ID, "reason", classify(err))
		return
	}
	env, perCall, err := w.store.SetupScriptEnv(ctx, sbx.OwnerID, sbx.ID)
	if err != nil {
		w.log.Warn("setup script env read failed", "sandbox", sbx.ID, "reason", classify(err))
		return
	}
	if !fitsOneCall(env, text) {
		w.endScript(ctx, sbx, s, db.ScriptResult{Status: db.SetupStatusFailed, Reason: db.ScriptReasonTooLarge})
		return
	}
	node := *sbx.NodeID
	client, closer, err := w.dial(node)
	if err != nil {
		round.answered(node, status.Error(codes.Unavailable, "dial"))
		return
	}
	defer closer.Close()
	gctx, release, err := w.scriptGuard(ctx, sbx)
	if err != nil {
		return // other work holds the sandbox; the hold brings it back
	}
	defer release()
	cctx, cancel := context.WithTimeout(gctx, setupCallTimeout)
	defer cancel()
	vm, err := client.GetVM(cctx, &nodev1.GetVMRequest{SandboxId: sbx.ID})
	round.answered(node, err)
	if err != nil {
		return
	}
	if vm.GetState() != nodev1.VMState_VM_STATE_READY ||
		sbx.EnvDelivery == db.EnvDeliveryApplied && vm.GetEnvironmentRevision() != uint64(sbx.EnvironmentRevision) {
		w.lookIn(ctx, sbx, setupCheckMax) // booting, or a repair is putting the environment back
		return
	}
	captured := false
	if sbx.Monitoring {
		if captured, err = w.store.NodeHasFeature(ctx, node, db.FeatureCommandOutput); err != nil {
			return
		}
	}
	if !s.Claimed {
		claim, err := w.store.ClaimSetupScript(ctx, sbx.OwnerID, sbx.ID, db.ScriptClaim{
			Position: s.Position, Generation: sbx.LifecycleGeneration, NodeID: node,
			Label: setupLabel(s, w.repositoryName(ctx, sbx, s)), Monitoring: sbx.Monitoring, Captured: captured,
		})
		if err != nil {
			if !errors.Is(err, db.ErrConflict) && !errors.Is(err, db.ErrInvalidState) && !errors.Is(err, db.ErrSandboxMoved) {
				w.log.Warn("setup script claim failed", "sandbox", sbx.ID, "reason", classify(err))
			}
			return
		}
		s.Claimed, s.ClaimedAt, s.Status, s.Generation = true, claim.ClaimedAt, claim.Status, claim.Generation
		s.ProcessID, s.CommandID = claim.ProcessID, claim.CommandID
	}
	callEnv := map[string]string{setupScriptVar: text}
	if perCall {
		callEnv = maps.Clone(env)
		callEnv[setupScriptVar] = text
	}
	cwd := "/home/user"
	if s.Directory != "" {
		cwd += "/" + s.Directory
	}
	command := setupScriptCommand(s.CommandID)
	p, err := client.StartProcess(cctx, &nodev1.StartProcessRequest{
		SandboxId: sbx.ID, ProcessId: s.ProcessID, Command: command, Cwd: cwd, Env: callEnv,
		CommandId: s.CommandID, Capture: &nodev1.Capture{Enabled: captured},
	})
	if status.Code(err) == codes.AlreadyExists {
		// The guest has the id or the command id for something else.
		w.endScript(ctx, sbx, s, db.ScriptResult{Status: db.SetupStatusFailed, Reason: db.ScriptReasonUnknown})
		return
	}
	if err != nil {
		round.answered(node, err)
		w.log.Warn("setup script start failed", "sandbox", sbx.ID, "reason", classify(err))
		w.lookIn(ctx, sbx, setupCheckMin)
		return
	}
	if p.GetCommand() != command || p.GetProcessId() != s.ProcessID {
		// Another process holds the id: ours never began.
		w.endScript(ctx, sbx, s, db.ScriptResult{Status: db.SetupStatusFailed, Reason: db.ScriptReasonUnknown})
		return
	}
	if err := w.store.SetupScriptStarted(ctx, sbx.OwnerID, sbx.ID, s); err != nil {
		w.log.Warn("setup script start not recorded", "sandbox", sbx.ID, "reason", classify(err))
	}
	w.observeScript(ctx, sbx, s, p)
	w.lookIn(ctx, sbx, setupCheckMin)
}

// scriptGuard takes the sandbox's guard for the start of a script, waiting
// setupGuardWait at most. The context ends with the guard.
func (w *Worker) scriptGuard(ctx context.Context, sbx db.Sandbox) (context.Context, func(), error) {
	if w.scriptGuardFor != nil {
		return w.scriptGuardFor(ctx, sbx)
	}
	wctx, cancel := context.WithTimeout(ctx, setupGuardWait)
	defer cancel()
	guard, gctx, stop, err := w.acquireGuardWith(ctx, wctx, sbx.OwnerID, sbx.ID)
	if err != nil {
		return nil, nil, err
	}
	return gctx, func() {
		stop()
		guard.Release(ctx)
	}, nil
}

// repositoryName is the full name the label shows, or the directory when the
// repository is not in its owner's list any more.
func (w *Worker) repositoryName(ctx context.Context, sbx db.Sandbox, s db.SetupScript) string {
	if s.Position == db.SetupScriptCreate {
		return ""
	}
	known, err := w.store.SandboxRepositories(ctx, sbx.OwnerID, sbx.ID, []uuid.UUID{s.RepositoryID})
	if r, ok := known[s.RepositoryID]; err == nil && ok && r.FullName != "" {
		return r.FullName
	}
	return s.Directory
}

// fitsOneCall reports whether the script fits in one call with the sandbox's
// variables, within the contract's limits.
func fitsOneCall(env map[string]string, script string) bool {
	if len(setupScriptVar)+len(script) > maxCallVarBytes {
		return false
	}
	total := len(setupScriptVar) + len(script)
	for k, v := range env {
		total += len(k) + len(v)
	}
	return total <= maxCallEnvBytes
}

// checkScript looks at a running script, without the guard: its end, or its
// time.
func (w *Worker) checkScript(ctx context.Context, round *setupRound, sbx db.Sandbox, s db.SetupScript) {
	node := *sbx.NodeID
	client, closer, err := w.dial(node)
	if err != nil {
		round.answered(node, status.Error(codes.Unavailable, "dial"))
		return
	}
	defer closer.Close()
	cctx, cancel := context.WithTimeout(ctx, setupCallTimeout)
	defer cancel()
	out, err := client.GetProcess(cctx, &nodev1.GetProcessRequest{
		SandboxId: sbx.ID, ProcessId: s.ProcessID, LimitBytes: setupTailBytes,
	})
	round.answered(node, err)
	switch {
	case status.Code(err) == codes.NotFound:
		// The VM, or its record of the process, is gone: a new boot.
		w.endScript(ctx, sbx, s, db.ScriptResult{Status: db.SetupStatusFailed, Reason: db.ScriptReasonInterrupted})
		return
	case err != nil:
		return
	}
	p := out.GetProcess()
	if p.GetCommand() != setupScriptCommand(s.CommandID) {
		w.endScript(ctx, sbx, s, db.ScriptResult{Status: db.SetupStatusFailed, Reason: db.ScriptReasonUnknown})
		return
	}
	w.observeScript(ctx, sbx, s, p)
	switch p.GetState() {
	case nodev1.ProcessState_PROCESS_STATE_RUNNING:
		age := s.Age // the database's clock, read with the row
		if age < w.setupTimeout {
			w.lookIn(ctx, sbx, min(max(age/10, setupCheckMin), setupCheckMax, w.setupTimeout-age+setupCheckMin))
			return
		}
		kill, err := client.KillProcess(cctx, &nodev1.KillProcessRequest{SandboxId: sbx.ID, ProcessId: s.ProcessID})
		if err != nil {
			round.answered(node, err)
			return
		}
		if kp := kill.GetProcess(); kp != nil {
			w.observeScript(ctx, sbx, s, kp)
		}
		w.endScript(ctx, sbx, s, db.ScriptResult{
			Status: db.SetupStatusFailed, Reason: db.ScriptReasonTimedOut, Error: w.scriptError(ctx, sbx, s, out.GetStderr(), out.GetStderrTruncated()),
		})
	case nodev1.ProcessState_PROCESS_STATE_EXITED:
		r := db.ScriptResult{Status: db.SetupStatusDone, ExitCode: p.GetExit().ExitCode}
		if code := p.GetExit().ExitCode; code == nil || *code != 0 {
			r.Status = db.SetupStatusFailed
			r.Error = w.scriptError(ctx, sbx, s, out.GetStderr(), out.GetStderrTruncated())
		}
		w.endScript(ctx, sbx, s, r)
	default: // LOST: the VM stopped or died while it ran
		w.endScript(ctx, sbx, s, db.ScriptResult{Status: db.SetupStatusFailed, Reason: db.ScriptReasonInterrupted})
	}
}

// scriptError is the cleaned end of a script's stderr; nothing with monitoring
// off, where no output of the sandbox may be kept. Besides the variables' values,
// the script's own lines are cut: bash quotes them after a syntax error.
func (w *Worker) scriptError(ctx context.Context, sbx db.Sandbox, s db.SetupScript, stderr []byte, truncated bool) string {
	if !sbx.Monitoring || len(stderr) == 0 {
		return ""
	}
	env, _, err := w.store.SetupScriptEnv(ctx, sbx.OwnerID, sbx.ID)
	if err != nil {
		return "" // without the values to cut, nothing is kept
	}
	text, err := w.store.SetupScriptText(ctx, sbx.OwnerID, sbx.ID, s)
	if err != nil {
		return ""
	}
	tail := outputTail{cut: truncated}
	tail.add(stderr)
	return tail.clean(append(slices.Collect(maps.Values(env)), text))
}

// observeScript writes what the node said into the command record; there is
// none with monitoring off.
func (w *Worker) observeScript(ctx context.Context, sbx db.Sandbox, s db.SetupScript, p *nodev1.Process) {
	if !sbx.Monitoring {
		return
	}
	_, err := w.store.ObserveCommand(ctx, sbx.OwnerID, sbx.ID, s.ProcessID, processObservation(p))
	if err != nil && !errors.Is(err, db.ErrNotFound) && ctx.Err() == nil {
		w.log.Warn("setup script record not updated", "sandbox", sbx.ID, "reason", classify(err))
	}
}

// processObservation is a node process as a command observation; a signal is
// killed, as the API records it.
func processObservation(p *nodev1.Process) db.CommandObservation {
	obs := db.CommandObservation{PID: p.GetPid(), StdoutBytes: p.GetStdoutSize(), StderrBytes: p.GetStderrSize(),
		LogPath: p.GetLogPath(), ErrLogPath: p.GetErrLogPath()}
	if ms := p.GetStartedAtUnixMs(); ms > 0 {
		obs.StartedAt = new(time.UnixMilli(ms).UTC())
	}
	if ms := p.GetFinishedAtUnixMs(); ms > 0 {
		obs.FinishedAt = new(time.UnixMilli(ms).UTC())
	}
	switch p.GetState() {
	case nodev1.ProcessState_PROCESS_STATE_RUNNING:
		obs.Status = db.CommandRunning
	case nodev1.ProcessState_PROCESS_STATE_EXITED:
		obs.Status = db.CommandExited
		if sig := p.GetExit().GetSignal(); sig != "" {
			obs.Status, obs.Signal = db.CommandKilled, &sig
		}
		obs.ExitCode = p.GetExit().ExitCode
	default:
		obs.Status = db.CommandLost
	}
	return obs
}
