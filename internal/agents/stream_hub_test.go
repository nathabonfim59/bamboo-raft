package agents_test

// The event stream hub over a fake LISTEN connection: fan-out by sandbox,
// coalesced wakes, cancel, and the recovery of a dropped connection.

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/agents"
)

// hubTestListen is a LISTEN connection the test drives: each call to
// ListenAgentStream takes the next session from sessions.
type hubTestListen struct {
	mu       sync.Mutex
	calls    int
	sessions chan hubTestSession
}

// hubTestSession is one connection: its notifications, then its end (an error
// drops it; nil keeps it until the hub stops).
type hubTestSession struct {
	payloads []string
	drop     error
	// listening is closed when the hub got the subscription.
	listening chan struct{}
}

func (l *hubTestListen) ListenAgentStream(ctx context.Context, listening func(), changed func(string)) error {
	l.mu.Lock()
	l.calls++
	l.mu.Unlock()
	var s hubTestSession
	select {
	case s = <-l.sessions:
	case <-ctx.Done():
		return ctx.Err()
	}
	listening()
	close(s.listening)
	for _, p := range s.payloads {
		changed(p)
	}
	if s.drop != nil {
		return s.drop
	}
	<-ctx.Done()
	return ctx.Err()
}

// hubTestWoken waits for a wake on ch.
func hubTestWoken(t *testing.T, name string, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s was not woken", name)
	}
}

// hubTestQuiet checks that ch holds no wake.
func hubTestQuiet(t *testing.T, name string, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
		t.Fatalf("%s was woken", name)
	default:
	}
}

func TestStreamHubFanOutAndRecovery(t *testing.T) {
	listen := &hubTestListen{sessions: make(chan hubTestSession, 2)}
	hub, err := agents.NewStreamHub(agents.StreamHubOptions{Store: listen, Poll: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	wakeA, cancelA := hub.Subscribe("bx_a")
	wakeA2, cancelA2 := hub.Subscribe("bx_a")
	wakeB, cancelB := hub.Subscribe("bx_b")
	defer cancelA()
	defer cancelB()

	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- hub.Run(ctx) }()

	// The first subscription wakes everyone once: notifications before it
	// may have been lost.
	first := hubTestSession{listening: make(chan struct{})}
	listen.sessions <- first
	<-first.listening
	hubTestWoken(t, "a at subscribe", wakeA)
	hubTestWoken(t, "a2 at subscribe", wakeA2)
	hubTestWoken(t, "b at subscribe", wakeB)
	if !hub.Listening() {
		t.Error("the hub does not report its subscription")
	}

	// Fan-out by sandbox, and a flood is one wake per subscription.
	for range 1000 {
		hub.Notify("bx_a")
	}
	hubTestWoken(t, "a", wakeA)
	hubTestWoken(t, "a2", wakeA2)
	hubTestQuiet(t, "a after its one wake", wakeA)
	hubTestQuiet(t, "b", wakeB)

	// A cancelled subscription is not woken; the others are.
	cancelA2()
	cancelA2() // twice is fine
	hub.Notify("bx_a")
	hubTestWoken(t, "a", wakeA)
	hubTestQuiet(t, "a2 after cancel", wakeA2)

	stop()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v", err)
	}
}

func TestStreamHubDroppedConnection(t *testing.T) {
	listen := &hubTestListen{sessions: make(chan hubTestSession, 2)}
	hub, err := agents.NewStreamHub(agents.StreamHubOptions{Store: listen, Poll: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	wakeA, cancelA := hub.Subscribe("bx_a")
	defer cancelA()
	wakeB, cancelB := hub.Subscribe("bx_b")
	defer cancelB()

	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- hub.Run(ctx) }()

	// The connection delivers one notification for a, then drops: b's
	// notifications meanwhile are lost, so b is woken all the same.
	dropped := hubTestSession{payloads: []string{"bx_a"}, drop: errors.New("connection reset"), listening: make(chan struct{})}
	listen.sessions <- dropped
	<-dropped.listening
	hubTestWoken(t, "a", wakeA)
	hubTestWoken(t, "b after the drop", wakeB)
	// While the connection is down, every stream is woken each poll.
	hubTestWoken(t, "b while down", wakeB)

	again := hubTestSession{listening: make(chan struct{})}
	listen.sessions <- again
	<-again.listening
	hubTestWoken(t, "a after the new subscription", wakeA)
	hubTestWoken(t, "b after the new subscription", wakeB)
	listen.mu.Lock()
	calls := listen.calls
	listen.mu.Unlock()
	if calls < 2 {
		t.Errorf("LISTEN dialed %d times, want 2 or more", calls)
	}

	stop()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v", err)
	}
}

// hubTestEventually waits for cond.
func hubTestEventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("%s did not happen", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// The LISTEN connection is held only while a stream is open: an api instance
// without streams holds no connection for them.
func TestStreamHubListensOnlyWhileSubscribed(t *testing.T) {
	listen := &hubTestListen{sessions: make(chan hubTestSession, 2)}
	hub, err := agents.NewStreamHub(agents.StreamHubOptions{Store: listen, Poll: time.Hour, Linger: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- hub.Run(ctx) }()
	calls := func() int {
		listen.mu.Lock()
		defer listen.mu.Unlock()
		return listen.calls
	}

	time.Sleep(50 * time.Millisecond)
	if n := calls(); n != 0 {
		t.Fatalf("LISTEN dialed %d times without a subscription", n)
	}

	wakeA, cancelA := hub.Subscribe("bx_a")
	first := hubTestSession{listening: make(chan struct{})}
	listen.sessions <- first
	<-first.listening
	hubTestWoken(t, "a at subscribe", wakeA)

	// One stream left: the connection stays past the linger time.
	_, cancelB := hub.Subscribe("bx_b")
	cancelB()
	time.Sleep(50 * time.Millisecond)
	if !hub.Listening() {
		t.Fatal("the hub hung up while a subscription was open")
	}

	// None left: it hangs up after the linger time.
	cancelA()
	hubTestEventually(t, "hang-up after the last subscription", func() bool { return !hub.Listening() })

	// A new stream dials again and is woken once it listens.
	wakeC, cancelC := hub.Subscribe("bx_c")
	defer cancelC()
	again := hubTestSession{listening: make(chan struct{})}
	listen.sessions <- again
	<-again.listening
	hubTestWoken(t, "c at subscribe", wakeC)
	if n := calls(); n != 2 {
		t.Errorf("LISTEN dialed %d times, want 2", n)
	}

	stop()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v", err)
	}
}
