package agentrunner

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// lateWindow is how long after a turn ended a steer still becomes a new
// turn (mode late) instead of a refusal.
const lateWindow = 5 * time.Second

// steerEndWait bounds the wait, after a native Steer failed, for the core
// to read the end of the turn: an adapter refuses a steer once it decided
// the end, a little before the core reads it, and the steer then goes to
// what follows the turn instead of failing.
const steerEndWait = 2 * time.Second

// steerAttempts bounds how often a steer is placed again when the turn it
// aimed at moved on while it was being delivered.
const steerAttempts = 3

// convState is what the runner knows of a conversation in this boot. Its
// fields are guarded by Runner.mu.
type convState struct {
	id      string
	queued  int       // runs waiting to start
	active  *run      // the run in progress, nil when none
	lastEnd time.Time // when the last run ended; zero when none did

	// last holds the settings of the last run, for a late steer; nil when
	// the conversation never got to disk.
	last *agentwire.PromptCommand
}

// run is one prompt run, or the turn of a late steer. A prompt run may take
// several harness turns: steers that fall back or that the harness did not
// act on continue it.
type run struct {
	id      string // the prompt id, or the steer id of a late turn
	prompt  bool   // a prompt run; false for a late turn
	cmd     agentwire.PromptCommand
	harness Harness // nil when the sandbox has no adapter for the provider

	// ctx bounds the run; cancel ends it, which gives up an install or a
	// start in progress. Both are set when the run starts.
	ctx    context.Context
	cancel context.CancelFunc

	// handoff is noted when the run starts (startRun) and decided before
	// its first turn (handoffInput); read and written by the run only.
	handoff handoffPlan

	// Guarded by Runner.mu.
	turn        Turn                 // the live harness turn, nil between turns
	turnDone    chan struct{}        // closed once the core read the turn's end
	interrupted bool                 // an interrupt command reached the run
	ending      bool                 // the run decided to end: no more steers
	held        []heldSteer          // steers waiting for a live turn
	fallback    []heldSteer          // steers to continue with after our interrupt
	continued   []heldSteer          // native steers to run as their own turn
	steers      map[string]*steerRec // native steers of the run, by id
	accepted    bool                 // the harness took its prompt: it produced an event
}

// heldSteer is a steer message waiting to be delivered.
type heldSteer struct{ id, message string }

// steerRec is a native steer of a run.
type steerRec struct {
	message   string
	answered  bool // its native steer event went out
	continued bool // it settled as native-continued
}

func newRun(id string, prompt bool, cmd agentwire.PromptCommand, h Harness) *run {
	return &run{id: id, prompt: prompt, cmd: cmd, harness: h, steers: make(map[string]*steerRec)}
}

// convLocked returns the state of a conversation, making it at first use.
func (r *Runner) convLocked(id string) *convState {
	cs := r.convs[id]
	if cs == nil {
		cs = &convState{id: id}
		r.convs[id] = cs
	}
	return cs
}

// emitSteerLocked sends a steer's event (kept in the transcript; a later
// one of the same id replaces it) and its steer_result item, and lists the
// run it belongs to (runID; a late steer's own id) in runs.jsonl.
func (r *Runner) emitSteerLocked(id, runID, convID, message string, mode agentwire.SteerMode) {
	if mode != agentwire.SteerNativeContinued {
		r.noteSteerLocked(convID, id, runID)
	}
	r.emitEvent(steerEvent(id, convID, r.nowMs(), message, mode), true)
	r.emit(agentwire.Item{Kind: agentwire.ItemSteerResult, SteerResult: &agentwire.SteerResult{
		ID: id, ConversationID: convID, Mode: mode, Native: mode.Native(),
	}})
}

// steer handles a steer command and returns the HTTP status and answer.
func (r *Runner) steer(ctx context.Context, id string, c *agentwire.SteerCommand) (int, any) {
	for range steerAttempts {
		if status, answer, again := r.trySteer(ctx, id, c); !again {
			return status, answer
		}
	}
	return http.StatusConflict, &agentwire.SteerRefused{ID: id, Reason: agentwire.RefusalDeliveryFailed}
}

// steered is the 200 answer of a steer.
func steered(id string, mode agentwire.SteerMode) *agentwire.SteerResult {
	return &agentwire.SteerResult{ID: id, Mode: mode, Native: mode.Native()}
}

// trySteer places a steer once. again is true when the turn it aimed at
// moved on during delivery and the steer should be placed again.
func (r *Runner) trySteer(ctx context.Context, id string, c *agentwire.SteerCommand) (status int, answer any, again bool) {
	convID, msg := c.ConversationID, c.Message
	r.mu.Lock()
	cs := r.convs[convID]
	var ru *run
	if cs != nil {
		ru = cs.active
	}
	// A run that decided to end (or was interrupted) takes no more steers:
	// one held now would never be delivered.
	if ru == nil || ru.ending || ru.interrupted {
		var last *agentwire.PromptCommand
		switch {
		case ru != nil && r.store.exists(convID):
			last = &ru.cmd // ending now: it ends less than lateWindow ago
		case ru == nil && cs != nil && r.now().Sub(cs.lastEnd) < lateWindow:
			last = cs.last
		}
		switch {
		case cs != nil && cs.queued > 0:
			r.mu.Unlock()
			return http.StatusConflict, &agentwire.SteerRefused{ID: id, Reason: agentwire.RefusalTurnNotStarted}, false
		case last != nil:
			cmd := *last
			cmd.Prompt, cmd.NewConversation = msg, false
			r.enqueueLocked(newRun(id, false, cmd, r.harnesses[cmd.Provider]))
			r.emitSteerLocked(id, id, convID, msg, agentwire.SteerLate)
			r.dispatchLocked()
			r.mu.Unlock()
			return http.StatusOK, steered(id, agentwire.SteerLate), false
		}
		r.mu.Unlock()
		return http.StatusConflict, r.refusal(id, convID), false
	}
	native := ru.harness != nil && ru.harness.NativeSteer()
	t, turnDone := ru.turn, ru.turnDone
	switch {
	case t == nil:
		// Installing, starting, or between two turns: the steer waits for
		// the next turn.
		ru.held = append(ru.held, heldSteer{id, msg})
		mode := agentwire.SteerFallback
		if native {
			mode = agentwire.SteerNative
			ru.steers[id] = &steerRec{message: msg, answered: true}
		}
		r.emitSteerLocked(id, ru.id, convID, msg, mode)
		r.mu.Unlock()
		return http.StatusOK, steered(id, mode), false
	case !native:
		r.fallbackLocked(ctx, ru, t, heldSteer{id, msg})
		return http.StatusOK, steered(id, agentwire.SteerFallback), false
	}
	rec := &steerRec{message: msg}
	ru.steers[id] = rec
	r.mu.Unlock()

	err := t.Steer(ctx, id, msg)

	r.mu.Lock()
	// A steer the adapter already listed as not acted on was accepted, even
	// if the call then failed: it runs as its own turn.
	if err == nil || rec.continued {
		rec.answered = true
		r.emitSteerLocked(id, ru.id, convID, msg, agentwire.SteerNative)
		if rec.continued {
			// The turn ended without it while it was being answered.
			r.emitSteerLocked(id, ru.id, convID, msg, agentwire.SteerNativeContinued)
		}
		r.mu.Unlock()
		return http.StatusOK, steered(id, agentwire.SteerNative), false
	}
	delete(ru.steers, id)
	if errors.Is(err, ErrSteerUnsupported) && ru.turn == t {
		r.fallbackLocked(ctx, ru, t, heldSteer{id, msg})
		return http.StatusOK, steered(id, agentwire.SteerFallback), false
	}
	if ru.turn == t && cs.active == ru {
		// The adapter may have decided the turn's end before the core read
		// it: wait for that, bounded, before calling it a failure.
		r.mu.Unlock()
		wait := time.NewTimer(steerEndWait)
		select {
		case <-turnDone:
		case <-wait.C:
		case <-ctx.Done():
		}
		wait.Stop()
		r.mu.Lock()
	}
	if ru.turn != t || cs.active != ru {
		r.mu.Unlock()
		return 0, nil, true
	}
	r.mu.Unlock()
	r.log.Warn("agent steer not delivered", "conversation", convID, "err", err)
	return http.StatusConflict, &agentwire.SteerRefused{ID: id, Reason: agentwire.RefusalDeliveryFailed}, false
}

// fallbackLocked delivers a steer by interrupting the live turn: the run
// continues the same session with the message once the turn ended. Only
// the first such steer of a turn interrupts it. It unlocks Runner.mu.
func (r *Runner) fallbackLocked(ctx context.Context, ru *run, t Turn, s heldSteer) {
	ru.fallback = append(ru.fallback, s)
	first := len(ru.fallback) == 1
	r.emitSteerLocked(s.id, ru.id, ru.cmd.ConversationID, s.message, agentwire.SteerFallback)
	r.mu.Unlock()
	if first {
		if err := t.Interrupt(ctx); err != nil {
			r.log.Warn("agent steer: interrupting the turn failed", "conversation", ru.cmd.ConversationID, "err", err)
		}
	}
}

// refusal is the refusal of a steer to a conversation without a run in
// progress: turn_ended with its last prompt run when it had one, else
// no_turn.
func (r *Runner) refusal(id, convID string) *agentwire.SteerRefused {
	if m, err := r.store.load(convID); err == nil && m.LastTurn != nil && m.LastTurn.Validate() == nil {
		return &agentwire.SteerRefused{ID: id, Reason: agentwire.RefusalTurnEnded, LastTurn: m.LastTurn}
	}
	return &agentwire.SteerRefused{ID: id, Reason: agentwire.RefusalNoTurn}
}

// interrupt stops the running turns of one conversation, or of all when
// convID is empty. Queued runs stay queued.
func (r *Runner) interrupt(ctx context.Context, convID string) *agentwire.InterruptResult {
	r.mu.Lock()
	ids := []string{}
	var turns []Turn
	for id, cs := range r.convs {
		if (convID != "" && id != convID) || cs.active == nil {
			continue
		}
		ru := cs.active
		ru.interrupted = true
		if t := ru.turn; t != nil {
			turns = append(turns, t)
		} else if ru.cancel != nil {
			// Installing or starting: give that up.
			ru.cancel()
		}
		ids = append(ids, id)
	}
	r.mu.Unlock()
	for _, t := range turns {
		if err := t.Interrupt(ctx); err != nil {
			r.log.Warn("agent interrupt failed", "err", err)
		}
	}
	slices.Sort(ids)
	return &agentwire.InterruptResult{Conversations: ids}
}
