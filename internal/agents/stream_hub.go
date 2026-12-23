package agents

// The stream hub: one LISTEN connection per api instance that wakes the open
// event streams (GET /events/stream) of a sandbox when its agent work changed.
//
// A wake is a signal, not a message: each subscription has a one-slot channel,
// and a stream that is busy when more changes come is woken once for all of
// them. It then reads what changed from the store, from the revision and text
// offsets it last sent (db.Store.AgentStreamChanges, AgentStreamTexts), so a
// notification flood costs one read per stream, and nothing is held in memory
// for a slow stream.
//
// A dropped LISTEN connection loses the notifications sent meanwhile: every
// stream is woken when the subscription is back, and every poll interval while
// it is down, and reads again from where it was.
//
// The connection is held only while a stream is open: the hub dials when the
// first subscription comes and hangs up when none was left for the linger
// time, so an api instance without streams holds no connection for them.

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"
)

// Hub defaults.
const (
	// DefaultStreamHubPoll is how often every stream is woken while the
	// LISTEN connection is down.
	DefaultStreamHubPoll = 2 * time.Second
	// StreamHubConns is the size of the pool of the api role's second store
	// handle, the one the event streams read through: their reads never take
	// a connection the other routes wait for. The LISTEN connection is not
	// part of it.
	StreamHubConns = 8
	// StreamHubConnIdle is how long a connection of that pool stays idle
	// before it is closed, so that a burst of streams does not keep its
	// connections.
	StreamHubConnIdle = time.Minute
	// DefaultStreamHubLinger is how long the LISTEN connection stays after
	// the last subscription ended.
	DefaultStreamHubLinger = time.Minute
)

// StreamHubStore is what the hub needs of the database. *db.Store implements
// it.
type StreamHubStore interface {
	ListenAgentStream(ctx context.Context, listening func(), changed func(sandboxID string)) error
}

// StreamHubOptions configures a [StreamHub].
type StreamHubOptions struct {
	// Store is required.
	Store StreamHubStore
	// Logger receives connection losses. Nil discards.
	Logger *slog.Logger
	// Poll replaces [DefaultStreamHubPoll] when positive.
	Poll time.Duration
	// Linger replaces [DefaultStreamHubLinger] when positive.
	Linger time.Duration
}

// StreamHub fans the notifications of one LISTEN connection out to the
// subscriptions of the sandboxes they name. Safe for concurrent use.
type StreamHub struct {
	store  StreamHubStore
	log    *slog.Logger
	poll   time.Duration
	linger time.Duration
	// active holds a signal after the first subscription came, idle after
	// the last one ended; a stale signal only makes Run look again.
	active chan struct{}
	idle   chan struct{}

	mu        sync.Mutex
	subs      map[string]map[*streamSubscription]struct{}
	count     int
	listening bool
}

// NewStreamHub validates options.
func NewStreamHub(o StreamHubOptions) (*StreamHub, error) {
	if o.Store == nil {
		return nil, errors.New("agents: the stream hub needs a store")
	}
	h := &StreamHub{
		store: o.Store, log: o.Logger, poll: o.Poll, linger: o.Linger,
		active: make(chan struct{}, 1), idle: make(chan struct{}, 1),
		subs: map[string]map[*streamSubscription]struct{}{},
	}
	if h.log == nil {
		h.log = slog.New(slog.DiscardHandler)
	}
	if h.poll <= 0 {
		h.poll = DefaultStreamHubPoll
	}
	if h.linger <= 0 {
		h.linger = DefaultStreamHubLinger
	}
	return h, nil
}

// streamSubscription is one stream's interest in one sandbox.
type streamSubscription struct {
	hub       *StreamHub
	sandboxID string
	wake      chan struct{}
	closeOnce sync.Once
}

// signal delivers one pending wake, never blocking.
func (s *streamSubscription) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// close ends the subscription. Safe to call more than once.
func (s *streamSubscription) close() {
	s.closeOnce.Do(func() {
		h := s.hub
		h.mu.Lock()
		defer h.mu.Unlock()
		set := h.subs[s.sandboxID]
		delete(set, s)
		if len(set) == 0 {
			delete(h.subs, s.sandboxID)
		}
		h.count--
		if h.count == 0 {
			streamHubSignal(h.idle)
		}
	})
}

// Subscribe registers interest in a sandbox. wake receives a signal after the
// sandbox's agent work may have changed; it holds one signal, so several
// changes while the stream is busy are one wake. cancel ends the subscription
// and is safe to call more than once.
//
// Subscribe before reading where the stream starts: a change committed after
// the subscription always wakes it (or it was read already).
func (h *StreamHub) Subscribe(sandboxID string) (wake <-chan struct{}, cancel func()) {
	s := &streamSubscription{hub: h, sandboxID: sandboxID, wake: make(chan struct{}, 1)}
	h.mu.Lock()
	defer h.mu.Unlock()
	set := h.subs[sandboxID]
	if set == nil {
		set = map[*streamSubscription]struct{}{}
		h.subs[sandboxID] = set
	}
	set[s] = struct{}{}
	h.count++
	if h.count == 1 {
		streamHubSignal(h.active)
	}
	return s.wake, s.close
}

// streamHubSignal leaves a signal in a one-slot channel, never blocking.
func streamHubSignal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// subscribed reports whether any subscription is open.
func (h *StreamHub) subscribed() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.count > 0
}

// Listening reports whether the LISTEN connection is subscribed now.
func (h *StreamHub) Listening() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.listening
}

// Notify wakes the subscriptions of a sandbox, as a notification naming it
// does.
func (h *StreamHub) Notify(sandboxID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.subs[sandboxID] {
		s.signal()
	}
}

// wakeAll wakes every subscription: notifications may have been lost.
func (h *StreamHub) wakeAll() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, set := range h.subs {
		for s := range set {
			s.signal()
		}
	}
}

func (h *StreamHub) setListening(on bool) {
	h.mu.Lock()
	h.listening = on
	h.mu.Unlock()
}

// Run keeps the LISTEN connection while any subscription is open, until ctx
// ends, then returns nil. While the connection is down it wakes every stream
// each poll interval and dials again with backoff; when it is back, it wakes
// every stream once, so a stream that subscribed before the hub dialed reads
// again too.
func (h *StreamHub) Run(ctx context.Context) error {
	backoff := MinDispatchBackoff
	for h.waitSubscribed(ctx) {
		listenCtx, hangUp := context.WithCancel(ctx)
		var watch sync.WaitGroup
		watch.Go(func() { h.hangUpWhenIdle(listenCtx, hangUp) })
		err := h.store.ListenAgentStream(listenCtx, func() {
			h.setListening(true)
			backoff = MinDispatchBackoff
			h.wakeAll()
		}, h.Notify)
		h.setListening(false)
		idle := listenCtx.Err() != nil
		hangUp()
		watch.Wait()
		if ctx.Err() != nil {
			return nil
		}
		if idle {
			// No stream is left: nothing was lost that anyone waits for.
			backoff = MinDispatchBackoff
			continue
		}
		h.log.WarnContext(ctx, "agents: event stream notifications lost; polling meanwhile", "error", errorName(err))
		h.wakeAll()
		if !h.pollFor(ctx, backoff) {
			return nil
		}
		backoff = min(2*backoff, MaxDispatchBackoff)
	}
	return nil
}

// waitSubscribed waits until a subscription is open. It reports whether ctx
// is still alive.
func (h *StreamHub) waitSubscribed(ctx context.Context) bool {
	for !h.subscribed() {
		select {
		case <-ctx.Done():
			return false
		case <-h.active:
		}
	}
	return ctx.Err() == nil
}

// hangUpWhenIdle calls hangUp once no subscription was open for the linger
// time, or returns when ctx ends.
func (h *StreamHub) hangUpWhenIdle(ctx context.Context, hangUp func()) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-h.idle:
		}
		linger := time.NewTimer(h.linger)
		select {
		case <-ctx.Done():
			linger.Stop()
			return
		case <-linger.C:
		}
		if !h.subscribed() {
			hangUp()
			return
		}
	}
}

// pollFor waits d, waking every stream each poll interval meanwhile. It
// reports whether ctx is still alive.
func (h *StreamHub) pollFor(ctx context.Context, d time.Duration) bool {
	deadline := time.NewTimer(d)
	defer deadline.Stop()
	tick := time.NewTicker(h.poll)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-deadline.C:
			return true
		case <-tick.C:
			h.wakeAll()
		}
	}
}
