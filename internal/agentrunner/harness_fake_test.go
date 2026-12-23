package agentrunner

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// fakeHarness is a [Harness] driven by the test: every Start hands the test
// a *fakeTurn on turns, whose happenings the test scripts.
type fakeHarness struct {
	provider agentwire.Provider
	native   bool
	login    bool
	turns    chan *fakeTurn

	// steerGate, when set, makes the Steer of every turn wait for it (or
	// for the call's context), like an adapter whose Steer waits for the
	// turn's happenings to be read.
	steerGate chan struct{}

	// installGate, when set, makes Install wait for it (or for the call's
	// context) before it installs.
	installGate chan struct{}

	mu         sync.Mutex
	installed  bool
	installErr error
	installOut string
	installs   int
	detects    int
	starts     int
	startErr   error
}

func newFakeHarness(p agentwire.Provider, native bool) *fakeHarness {
	return &fakeHarness{provider: p, native: native, installed: true, turns: make(chan *fakeTurn, 64)}
}

func (h *fakeHarness) Provider() agentwire.Provider { return h.provider }

func (h *fakeHarness) NativeSteer() bool { return h.native }

func (h *fakeHarness) Detect(context.Context) agentwire.HarnessState {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.detects++
	st := agentwire.HarnessState{Provider: h.provider, Installed: h.installed, LocalLogin: h.login}
	if h.installed {
		st.Version = "1.0.0"
	}
	return st
}

func (h *fakeHarness) Install(ctx context.Context, out io.Writer) error {
	if h.installGate != nil {
		select {
		case <-h.installGate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.installs++
	io.WriteString(out, h.installOut)
	if h.installErr != nil {
		return h.installErr
	}
	h.installed = true
	return nil
}

// closeHarness is a fakeHarness that implements [io.Closer], like an adapter
// that keeps processes between turns; the plain fakeHarness does not.
type closeHarness struct {
	*fakeHarness
	mu       sync.Mutex
	closes   int
	closeErr error
	// turnOpen is, when set, asked at Close whether the turn t is still
	// open: Close must come after every run ended.
	turnOpen func() bool
	openSeen bool
}

func (h *closeHarness) Close() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closes++
	if h.turnOpen != nil && h.turnOpen() {
		h.openSeen = true
	}
	return h.closeErr
}

func (h *fakeHarness) Start(ctx context.Context, spec TurnSpec) (Turn, error) {
	h.mu.Lock()
	h.starts++
	err := h.startErr
	h.mu.Unlock()
	if err != nil {
		return nil, err
	}
	t := &fakeTurn{
		spec:       spec,
		native:     h.native,
		ch:         make(chan Happening, 1024),
		steers:     make(chan heldSteer, 64),
		interrupts: make(chan struct{}, 64),
		steerGate:  h.steerGate,
	}
	// Like a real adapter, the turn ends when the agent server stops.
	stop := context.AfterFunc(ctx, func() { t.end(TurnEnded{Status: agentwire.PromptInterrupted}) })
	t.mu.Lock()
	t.stopAfter = stop
	t.mu.Unlock()
	h.turns <- t
	return t, nil
}

// errFakeTurnOver is what Steer of a turn that ended returns.
var errFakeTurnOver = errors.New("fake turn is over")

// fakeTurn is a [Turn] of a fakeHarness. Steer records the message (or
// refuses it for a harness without native steer); Interrupt records the
// call and, unless keepOnInterrupt is set, ends the turn interrupted.
type fakeTurn struct {
	spec       TurnSpec
	native     bool
	ch         chan Happening
	steers     chan heldSteer
	interrupts chan struct{}
	stopAfter  func() bool
	steerGate  chan struct{}

	mu              sync.Mutex
	closed          bool
	steerErr        error
	keepOnInterrupt bool
}

func (t *fakeTurn) Happenings() <-chan Happening { return t.ch }

func (t *fakeTurn) Steer(ctx context.Context, id, message string) error {
	if !t.native {
		return ErrSteerUnsupported
	}
	if t.steerGate != nil {
		select {
		case <-t.steerGate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return errFakeTurnOver
	}
	if t.steerErr != nil {
		return t.steerErr
	}
	t.steers <- heldSteer{id, message}
	return nil
}

func (t *fakeTurn) Interrupt(context.Context) error {
	t.interrupts <- struct{}{}
	t.mu.Lock()
	keep := t.keepOnInterrupt
	t.mu.Unlock()
	if !keep {
		t.end(TurnEnded{Status: agentwire.PromptInterrupted})
	}
	return nil
}

// emit sends happenings, unless the turn ended.
func (t *fakeTurn) emit(hs ...Happening) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return
	}
	for _, h := range hs {
		t.ch <- h
	}
}

// end sends the turn's end and closes it; later calls do nothing.
func (t *fakeTurn) end(e TurnEnded) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return
	}
	t.closed = true
	t.ch <- e
	close(t.ch)
	if t.stopAfter != nil {
		t.stopAfter()
	}
}

// finish ends the turn finished.
func (t *fakeTurn) finish() { t.end(TurnEnded{Status: agentwire.PromptFinished}) }

// coreNextTurn waits for the next turn the harness starts.
func coreNextTurn(t *testing.T, h *fakeHarness) *fakeTurn {
	t.Helper()
	select {
	case tr := <-h.turns:
		return tr
	case <-t.Context().Done():
		t.Fatal("no turn started")
		return nil
	}
}

// coreNoTurn checks that the harness started no turn (call after
// synctest.Wait).
func coreNoTurn(t *testing.T, h *fakeHarness) {
	t.Helper()
	select {
	case tr := <-h.turns:
		t.Fatalf("a turn started for conversation %s", tr.spec.ConversationID)
	default:
	}
}
