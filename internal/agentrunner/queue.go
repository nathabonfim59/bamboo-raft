package agentrunner

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/credprofiles"
)

// Turn scheduling.
const (
	// defaultMaxParallel is the cap on turns at once until a hello answer
	// gives one.
	defaultMaxParallel = 2
	// ParallelEnv names the variable of the sandbox environment that sets
	// the cap on turns at once, over the control plane's.
	ParallelEnv = "BBRAFT_MAX_PARALLEL_CONVERSATIONS"
	// DenyEnv names the variable of the sandbox environment that lists,
	// separated by commas, the providers disabled in this sandbox: their
	// harness is never installed, detected or started.
	DenyEnv = agentwire.DenyEnv
	// continuePrefix starts the input of a turn that continues a prompt run
	// after a steer that interrupted it.
	continuePrefix = "Continue what you were doing."
	// installTail is how much of an install's output the install event
	// shows.
	installTail = 4 << 10
	// installTimeout bounds one install of a harness.
	installTimeout = 15 * time.Minute
)

// enqueuePrompt queues a prompt run and starts what may start.
func (r *Runner) enqueuePrompt(id string, c *agentwire.PromptCommand) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.enqueueLocked(newRun(id, true, *c, r.harnesses[c.Provider]))
	r.dispatchLocked()
}

// enqueueLocked queues a run behind every run that arrived before it.
func (r *Runner) enqueueLocked(ru *run) {
	r.convLocked(ru.cmd.ConversationID).queued++
	r.waiting = append(r.waiting, ru)
}

// capLocked is the cap on runs at once: the sandbox environment's
// [ParallelEnv] when set, else the control plane's.
func (r *Runner) capLocked() int {
	if r.capOverride > 0 {
		return r.capOverride
	}
	return max(1, r.maxParallel)
}

// dispatchLocked starts waiting runs, oldest first, while the cap allows:
// a run whose conversation has one in progress waits for it, and so does a
// run whose harness is being installed.
func (r *Runner) dispatchLocked() {
	if r.runCtx == nil || r.closing {
		return
	}
	for r.running < r.capLocked() {
		i := slices.IndexFunc(r.waiting, func(ru *run) bool {
			return r.convs[ru.cmd.ConversationID].active == nil && !r.installingNow[ru.cmd.Provider]
		})
		if i < 0 {
			return
		}
		ru := r.waiting[i]
		r.waiting = slices.Delete(r.waiting, i, i+1)
		cs := r.convs[ru.cmd.ConversationID]
		cs.queued--
		cs.active = ru
		r.running++
		ru.ctx, ru.cancel = context.WithCancel(r.runCtx)
		r.runs.Go(func() { r.execute(ru) })
	}
}

// execute runs a run to its end and reports the end. Once runTurns
// returned the run is ending: a steer then becomes a late turn instead of
// waiting for a turn that will not come.
func (r *Runner) execute(ru *run) {
	defer ru.cancel()
	status, errText, model := r.runTurns(ru.ctx, ru)
	r.mu.Lock()
	ru.ending = true
	r.mu.Unlock()
	if r.testHookEnding != nil {
		r.testHookEnding(ru.id)
	}
	r.finish(ru, status, errText, model)
}

// runTurns runs the harness turns of a run: the first, then one more for
// every batch of steers that fell back or that the harness did not act on.
// It returns the run's end.
func (r *Runner) runTurns(ctx context.Context, ru *run) (agentwire.PromptStatus, string, string) {
	c := &ru.cmd
	model := c.Model
	if err := r.startRun(ru); err != nil {
		return agentwire.PromptFailed, err.Error(), model
	}
	h := ru.harness
	if h == nil {
		return agentwire.PromptFailed, fmt.Sprintf("the %s harness is not available in this sandbox", c.Provider), model
	}
	env, err := r.loadEnv()
	if err != nil {
		return agentwire.PromptFailed, "the sandbox environment is incomplete; apply it again or restart the sandbox", model
	}
	if r.denied(env)[c.Provider] {
		// Before anything of the harness runs: not Detect, Install or Start.
		return agentwire.PromptFailed, harnessDisabled(c.Provider), model
	}
	if !r.configuredNow(ctx, c.Provider, env) {
		// After the deny check (a disabled harness is told so), before
		// the harness is installed or started: the control plane accepts every
		// prompt, and this look, made now, is the one that decides. (A harness
		// that keeps its logins in a database is asked about them: see
		// loginProber.)
		return agentwire.PromptFailed, credprofiles.NotConfiguredMessage(c.Provider), model
	}
	if err := r.ensureInstalled(ctx, ru, h); err != nil {
		if r.wasInterrupted(ru) {
			return agentwire.PromptInterrupted, "", model
		}
		return agentwire.PromptFailed, err.Error(), model
	}
	r.setCapFromEnv(env)
	r.cfg.Merge(c.Provider, env) // the files name the variables this start has
	r.recheckLocal(ctx, env)     // a sign-in or config made since the last look

	input, fresh := r.handoffInput(ru, c.Prompt)
	continuation := false
	for {
		r.mu.Lock()
		if ru.interrupted || ctx.Err() != nil {
			r.mu.Unlock()
			return agentwire.PromptInterrupted, "", model
		}
		if !h.NativeSteer() && len(ru.held) > 0 {
			input = joinMessages(input, ru.held)
			ru.held = nil
		}
		spec := TurnSpec{
			ConversationID:  c.ConversationID,
			SessionID:       r.sessionLocked(c.ConversationID, h.Provider()),
			Prompt:          input,
			FreshPrompt:     fresh,
			Continuation:    continuation,
			Cwd:             cmp.Or(c.Cwd, r.home),
			Model:           c.Model,
			ReasoningEffort: c.ReasoningEffort,
			Speed:           c.Speed,
			Env:             env,
		}
		r.mu.Unlock()

		t, err := h.Start(ctx, spec)
		if err != nil {
			if r.wasInterrupted(ru) {
				return agentwire.PromptInterrupted, "", model
			}
			return agentwire.PromptFailed, "the harness did not start: " + err.Error(), model
		}
		r.mu.Lock()
		ru.turn, ru.turnDone = t, make(chan struct{})
		held := ru.held
		ru.held = nil
		stop := ru.interrupted
		r.mu.Unlock()
		if stop {
			r.interruptTurn(ctx, t)
		}
		// The steers held meanwhile go in while the turn's happenings are
		// read: an adapter's Steer may wait for them to be read.
		var delivering sync.WaitGroup
		if len(held) > 0 {
			delivering.Go(func() { r.deliverHeld(ctx, ru, t, h, held) })
		}
		ended := r.consume(ru, t, model)
		delivering.Wait() // bounded: a Steer after the turn ended fails
		if ended.Model != "" {
			model = ended.Model
		}
		r.mu.Lock()
		ru.turn = nil
		close(ru.turnDone) // a waiter takes r.mu next: it sees what is decided below
		next, more := r.continuationLocked(ru, &ended, h.NativeSteer())
		if more && !h.NativeSteer() && r.sessionLocked(c.ConversationID, h.Provider()) == "" {
			// The interrupted turn learned no session (the steer came before
			// its first event), so the continuation starts a new one that has
			// not seen the prompt: it gets the prompt, then the steers.
			next = input + "\n\n" + strings.TrimPrefix(next, continuePrefix+"\n\n")
		}
		stop = ru.interrupted
		if stop || !more || ended.Status == agentwire.PromptFailed {
			ru.ending = true // decided with the steers taken: no more come in
		}
		r.mu.Unlock()
		switch {
		case stop:
			// Before failed: cancelling a turn that was starting may fail it.
			return agentwire.PromptInterrupted, "", model
		case ended.Status == agentwire.PromptFailed:
			return agentwire.PromptFailed, ended.Error, model
		case !more:
			return ended.Status, ended.Error, model
		}
		input, fresh, continuation = next, "", true
	}
}

// joinMessages appends steer messages to a turn's input.
func joinMessages(input string, steers []heldSteer) string {
	parts := []string{input}
	for _, s := range steers {
		parts = append(parts, s.message)
	}
	return strings.Join(parts, "\n\n")
}

// wasInterrupted reports whether an interrupt reached the run.
func (r *Runner) wasInterrupted(ru *run) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return ru.interrupted
}

// interruptTurn interrupts a turn, logging a failure.
func (r *Runner) interruptTurn(ctx context.Context, t Turn) {
	if err := t.Interrupt(ctx); err != nil {
		r.log.Warn("agent turn: interrupt failed", "err", err)
	}
}

// deliverHeld delivers the steers that arrived while no turn was live. A
// native harness gets them through Steer, and one it refuses runs as its
// own turn after this one; any other harness had them folded into its
// input, except those that came during Start, which fall back.
func (r *Runner) deliverHeld(ctx context.Context, ru *run, t Turn, h Harness, held []heldSteer) {
	if len(held) == 0 {
		return
	}
	if !h.NativeSteer() {
		r.mu.Lock()
		first := len(ru.fallback) == 0
		ru.fallback = append(ru.fallback, held...)
		r.mu.Unlock()
		if first {
			r.interruptTurn(ctx, t)
		}
		return
	}
	for _, s := range held {
		sctx, cancel := context.WithTimeout(ctx, steerTimeout)
		err := t.Steer(sctx, s.id, s.message)
		cancel()
		if err != nil {
			r.mu.Lock()
			r.continueSteerLocked(ru, s.id)
			r.mu.Unlock()
		}
	}
}

// continueSteerLocked settles a native steer as native-continued: it runs
// as its own turn of the same run after the current one.
func (r *Runner) continueSteerLocked(ru *run, id string) {
	rec := ru.steers[id]
	if rec == nil || rec.continued {
		return
	}
	rec.continued = true
	ru.continued = append(ru.continued, heldSteer{id, rec.message})
	if rec.answered {
		r.emitSteerLocked(id, ru.id, ru.cmd.ConversationID, rec.message, agentwire.SteerNativeContinued)
	}
}

// continuationLocked decides whether a run goes on after a turn ended, and
// with which input: the steers that fell back (after "Continue what you
// were doing."), those the harness did not act on, and those that arrived
// after the turn ended.
func (r *Runner) continuationLocked(ru *run, ended *TurnEnded, native bool) (string, bool) {
	for _, id := range ended.Unacted {
		r.continueSteerLocked(ru, id)
	}
	if native {
		for _, s := range ru.held {
			r.continueSteerLocked(ru, s.id)
		}
		ru.held = nil
	}
	fallback := append(ru.fallback, ru.held...)
	continued := ru.continued
	ru.fallback, ru.held, ru.continued = nil, nil, nil
	if len(fallback) == 0 && len(continued) == 0 {
		return "", false
	}
	var parts []string
	if len(fallback) > 0 {
		parts = append(parts, continuePrefix)
	}
	for _, s := range slices.Concat(fallback, continued) {
		parts = append(parts, s.message)
	}
	return strings.Join(parts, "\n\n"), true
}

// consume reads a turn's happenings to the end and returns its end, made
// whole: a known status, and failed when the adapter closed without one.
func (r *Runner) consume(ru *run, t Turn, model string) TurnEnded {
	te := newTurnEvents(r, ru.cmd.ConversationID, ru.id, cleanLabel(model, agentwire.MaxModelLen))
	var ended *TurnEnded
	for h := range t.Happenings() {
		switch h := h.(type) {
		case SessionLearned:
			r.learnSession(ru, h.ID)
		case TurnEnded:
			if ended == nil {
				ended = &h
			}
		default:
			r.mu.Lock()
			te.handle(h)
			if !ru.accepted && eventful(h) {
				r.acceptedLocked(ru)
			}
			r.mu.Unlock()
		}
	}
	r.mu.Lock()
	te.close()
	r.mu.Unlock()
	if ended == nil {
		ended = &TurnEnded{Status: agentwire.PromptFailed, Error: "the harness stopped without ending its turn"}
	}
	if !ended.Status.Done() {
		ended.Status, ended.Error = agentwire.PromptFailed, "the harness ended its turn without a status"
	}
	if ended.Status != agentwire.PromptFailed {
		ended.Error = ""
	}
	ended.Error = cleanError(ended.Error)
	ended.Model = cmp.Or(cleanLabel(ended.Model, agentwire.MaxModelLen), te.model)
	return *ended
}

// startRun records the start of a run. A prompt run needs its conversation
// on disk, or the new-conversation flag to make it; it counts as a prompt
// and reports running.
func (r *Runner) startRun(ru *run) error {
	c := &ru.cmd
	r.mu.Lock()
	defer r.mu.Unlock()
	if !ru.prompt {
		m, err := r.store.load(c.ConversationID)
		if err != nil {
			return fmt.Errorf("conversation %s is unknown in this sandbox", c.ConversationID)
		}
		r.planRunLocked(ru, m)
		if err := r.store.save(m); err != nil {
			r.log.Warn("agent conversation: meta not saved", "conversation", c.ConversationID, "err", err)
		}
		return nil
	}
	if !c.NewConversation && !r.store.exists(c.ConversationID) {
		return fmt.Errorf("conversation %s is unknown in this sandbox", c.ConversationID)
	}
	now := r.now()
	m, err := r.store.create(c.ConversationID, now)
	if err != nil {
		r.log.Error("agent conversation not recorded", "conversation", c.ConversationID, "err", err)
		return fmt.Errorf("conversation %s could not be recorded", c.ConversationID)
	}
	r.planRunLocked(ru, m)
	m.Prompts++
	m.LastPromptAt = now.UTC()
	m.LastHarness = c.Provider
	if c.Model != "" {
		m.LastModel = cleanLabel(c.Model, agentwire.MaxModelLen)
	}
	m.LastPromptPreview = preview(c.Prompt)
	if err := r.store.save(m); err != nil {
		r.log.Warn("agent conversation: meta not saved", "conversation", c.ConversationID, "err", err)
	}
	if ru.harness == nil {
		// It will never run: its only update is the failed end.
		return nil
	}
	r.emitEvent(promptEvent(ru.id, c.ConversationID, r.nowMs(), c.Prompt, agentwire.PromptRunning, ""), false)
	r.emit(agentwire.Item{Kind: agentwire.ItemRun, Run: &agentwire.RunUpdate{
		PromptID: ru.id,
		Status:   agentwire.PromptRunning,
		Model:    cleanLabel(c.Model, agentwire.MaxModelLen),
		Speed:    c.Speed,
	}})
	return nil
}

// finish reports the end of a run, records it, frees its place and starts
// what may start.
func (r *Runner) finish(ru *run, status agentwire.PromptStatus, errText, model string) {
	c := &ru.cmd
	errText = cleanError(errText)
	if status != agentwire.PromptFailed {
		errText = ""
	}
	model = cleanLabel(model, agentwire.MaxModelLen)
	r.mu.Lock()
	defer r.mu.Unlock()
	if n := len(ru.held) + len(ru.fallback) + len(ru.continued); n > 0 {
		r.log.Info("agent run ended with steers not delivered", "conversation", c.ConversationID, "steers", n, "status", status)
	}
	m, merr := r.store.load(c.ConversationID)
	if ru.prompt {
		r.emitEvent(promptEvent(ru.id, c.ConversationID, r.nowMs(), c.Prompt, status, errText), true)
		r.emit(agentwire.Item{Kind: agentwire.ItemRun, Run: &agentwire.RunUpdate{
			PromptID: ru.id, Status: status, Error: errText, Model: model, Speed: c.Speed,
		}})
		if merr == nil {
			m.LastTurn = &agentwire.TurnSummary{PromptID: ru.id, Status: status, Error: errText}
			if model != "" {
				m.LastModel = model
			}
			if err := r.store.save(m); err != nil {
				r.log.Warn("agent conversation: meta not saved", "conversation", c.ConversationID, "err", err)
			}
		}
	}
	if merr == nil {
		s := m.summary()
		r.emit(agentwire.Item{Kind: agentwire.ItemConversation, Conversation: &s})
	}
	cs := r.convs[c.ConversationID]
	cs.active = nil
	cs.lastEnd = r.now()
	cs.last = nil
	if merr == nil {
		last := *c
		cs.last = &last
	}
	r.running--
	r.dispatchLocked()
}

// sessionLocked is the native session id of a conversation on a harness.
func (r *Runner) sessionLocked(convID string, p agentwire.Provider) string {
	m, err := r.store.load(convID)
	if err != nil {
		return ""
	}
	return m.Sessions[p]
}

// learnSession records the native session id a turn reported.
func (r *Runner) learnSession(ru *run, id string) {
	if id == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	m, err := r.store.load(ru.cmd.ConversationID)
	if err != nil {
		return
	}
	if m.Sessions == nil {
		m.Sessions = make(map[agentwire.Provider]string)
	}
	if m.Sessions[ru.cmd.Provider] == id {
		return
	}
	m.Sessions[ru.cmd.Provider] = id
	if err := r.store.save(m); err != nil {
		r.log.Warn("agent conversation: session not saved", "conversation", ru.cmd.ConversationID, "err", err)
	}
	if ru.accepted {
		// The harness took the run's prompt in this session.
		r.acceptedLocked(ru)
	}
}

// ensureInstalled installs a missing harness for a run, showing the install
// as a response event with one tool call and the tail of its output.
func (r *Runner) ensureInstalled(ctx context.Context, ru *run, h Harness) error {
	release, err := r.installLock(ctx, h.Provider())
	if err != nil {
		return fmt.Errorf("installing the %s harness was given up", h.Provider())
	}
	defer release()
	if h.Detect(ctx).Installed {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, installTimeout)
	defer cancel()
	callID := newID()
	input, _ := json.Marshal(map[string]string{"command": "bbraft-agents install " + h.Provider().InstallerName()})
	r.mu.Lock()
	te := newTurnEvents(r, ru.cmd.ConversationID, ru.id, "")
	te.handle(ToolCall{MessageID: callID, CallID: callID, Name: "install", Input: input})
	r.mu.Unlock()

	defer r.installing(h.Provider())()
	tail := &tailWriter{limit: installTail}
	err = h.Install(ctx, tail)

	r.mu.Lock()
	te.handle(ToolResult{CallID: callID, Content: tail.String(), IsError: err != nil})
	te.close()
	r.mu.Unlock()
	if err != nil {
		r.log.Warn("agent harness install failed", "provider", h.Provider(), "err", err)
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return fmt.Errorf("installing the %s harness took over %v and was stopped", h.Provider(), installTimeout)
		}
		return fmt.Errorf("installing the %s harness failed: %s", h.Provider(), lastLine(tail.String()))
	}
	return nil
}

// install handles an install command: it installs the harness unless it is
// there, then says hello again so the control plane learns it.
func (r *Runner) install(ctx context.Context, p agentwire.Provider) {
	h := r.harnesses[p]
	if h == nil {
		r.log.Warn("agent install: no adapter", "provider", p)
		return
	}
	ctx, cancel := context.WithTimeout(ctx, installTimeout)
	defer cancel()
	release, err := r.installLock(ctx, p)
	if err != nil {
		return
	}
	defer release()
	if h.Detect(ctx).Installed {
		return
	}
	defer r.installing(p)()
	tail := &tailWriter{limit: installTail}
	if err := h.Install(ctx, tail); err != nil {
		r.log.Warn("agent harness install failed", "provider", p, "err", err)
		return
	}
	r.snd.rehello()
}

// installing marks a harness as being installed until the returned func is
// called: meanwhile its waiting runs stay in the queue without taking a
// slot of the cap, so runs of other harnesses go first.
func (r *Runner) installing(p agentwire.Provider) (done func()) {
	r.mu.Lock()
	r.installingNow[p] = true
	r.mu.Unlock()
	return func() {
		r.mu.Lock()
		delete(r.installingNow, p)
		r.dispatchLocked()
		r.mu.Unlock()
	}
}

// installLock takes the lock that keeps installs of one harness apart
// (other harnesses never wait for it), or gives up when ctx ends. release
// frees it.
func (r *Runner) installLock(ctx context.Context, p agentwire.Provider) (release func(), err error) {
	r.mu.Lock()
	sem := r.installs[p]
	if sem == nil {
		sem = make(chan struct{}, 1)
		r.installs[p] = sem
	}
	r.mu.Unlock()
	select {
	case sem <- struct{}{}:
		return func() { <-sem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// lastLine is the last non-empty line of s, cut to 512 bytes.
func lastLine(s string) string {
	s = strings.TrimRight(s, "\n\r\t ")
	if _, after, ok := strings.CutLast(s, "\n"); ok {
		s = after
	}
	return cutBytes(cleanText(strings.TrimSpace(s)), 512)
}

// tailWriter keeps the last limit bytes written to it.
type tailWriter struct {
	mu    sync.Mutex
	limit int
	buf   []byte
}

// Write implements io.Writer.
func (w *tailWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.buf = append(w.buf, p...)
	if over := len(w.buf) - w.limit; over > 0 {
		w.buf = append(w.buf[:0], w.buf[over:]...)
	}
	return len(p), nil
}

// String returns what the writer kept.
func (w *tailWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return string(w.buf)
}

// setCapFromEnv applies [ParallelEnv] (or the alias the options name) from
// an environment: a positive integer overrides the control plane's cap.
func (r *Runner) setCapFromEnv(env []string) {
	n := parallelFromEnv(env, r.parallelAlias)
	r.mu.Lock()
	defer r.mu.Unlock()
	if n != r.capOverride {
		r.capOverride = n
		r.dispatchLocked()
	}
}

// parallelFromEnv reads the cap from env: [ParallelEnv] first, then alias
// when not empty. It returns 0 when neither is a positive integer.
func parallelFromEnv(env []string, alias string) int {
	for _, name := range []string{ParallelEnv, alias} {
		if name == "" {
			continue
		}
		v, ok := lookupEnv(env, name)
		if !ok {
			continue
		}
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && n > 0 {
			return n
		}
	}
	return 0
}

// denyFromEnv reads the providers [DenyEnv] disables from env: names
// separated by commas, canonical or aliases, in any case. Names that are no
// provider are ignored.
func denyFromEnv(env []string) map[agentwire.Provider]bool {
	v, _ := lookupEnv(env, DenyEnv)
	providers, _ := agentwire.ParseProviderList(v)
	var out map[agentwire.Provider]bool
	for _, p := range providers {
		if out == nil {
			out = make(map[agentwire.Provider]bool)
		}
		out[p] = true
	}
	return out
}

// denied is the set of providers the sandbox disables: [DenyEnv] of the
// agent server's own environment together with the one of env (that is, the
// sandbox environment store cannot lift a deny made where the server runs).
func (r *Runner) denied(env []string) map[agentwire.Provider]bool {
	out := denyFromEnv(env)
	for p := range denyFromEnv(r.processEnv()) {
		if out == nil {
			out = make(map[agentwire.Provider]bool)
		}
		out[p] = true
	}
	return out
}

// harnessDisabled is what a run or an install command for a provider listed
// in [DenyEnv] is told.
func harnessDisabled(p agentwire.Provider) string {
	return fmt.Sprintf("the %s harness is disabled in this sandbox", p)
}

// lookupEnv finds a variable in an environment list; the last one wins, as
// for exec.
func lookupEnv(env []string, name string) (string, bool) {
	for _, kv := range slices.Backward(env) {
		if k, v, ok := strings.Cut(kv, "="); ok && k == name {
			return v, true
		}
	}
	return "", false
}
