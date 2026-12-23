package outjournal

import (
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// eraseSend is a stream whose Send of sbA's events blocks until release.
func eraseSend(ctx context.Context, sent chan<- string, release <-chan struct{}) *collFake {
	return &collFake{
		ctx:  ctx,
		recv: func() (*nodev1.OutputAck, error) { <-ctx.Done(); return nil, io.ErrUnexpectedEOF },
		send: func(ev *nodev1.OutputEvent) error {
			if ev.GetSandboxId() == sbA {
				<-release
			}
			sent <- ev.GetSandboxId()
			return nil
		},
	}
}

// TestEraseWaitsForSend: an event that was built before the erase is sent
// before the erase answers, or the erase fails with its caller's context. That
// holds also when the stream's handler has returned and its sender has not.
func TestEraseWaitsForSend(t *testing.T) {
	for _, gone := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			s := collStore(t)
			mustCreate(t, s, Spec{Sandbox: sbA}).Start(time.Now())
			settle()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			sent, release := make(chan string, 16), make(chan struct{})
			handler := make(chan error, 1)
			go func() { handler <- s.Collect(eraseSend(ctx, sent, release)) }()
			synctest.Wait()
			if gone {
				cancel()
				<-handler
			}
			// Another sandbox's erase does not wait for this event.
			if left, err := s.Erase(t.Context(), sbB); err != nil || left != 0 {
				t.Errorf("Erase of another sandbox = %d, %v", left, err)
			}
			short, stop := context.WithTimeout(t.Context(), time.Second)
			defer stop()
			if _, err := s.Erase(short, sbA); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Erase under a blocked Send = %v", err)
			}
			erased := make(chan error, 1)
			go func() {
				left, err := s.Erase(t.Context(), sbA)
				if left != 0 {
					t.Errorf("%d left", left)
				}
				erased <- err
			}()
			synctest.Wait()
			if len(erased) != 0 {
				t.Fatal("Erase answered before the event was sent")
			}
			close(release)
			if err := <-erased; err != nil {
				t.Fatal(err)
			}
			if len(sent) != 1 {
				t.Errorf("%d events sent when the erase answered, want 1", len(sent))
			}
			synctest.Wait()
			if len(sent) != 1 {
				t.Errorf("an event was sent after the erase")
			}
			cancel()
			synctest.Wait()
			s.collect.mu.Lock()
			defer s.collect.mu.Unlock()
			if n := len(s.collect.senders); n != 0 {
				t.Errorf("%d senders left", n)
			}
		})
	}
}

// TestEraseSeesSenderLooking: the sender's turn begins before it looks at the
// journal, else an erase could pass between that look and the Send.
func TestEraseSeesSenderLooking(t *testing.T) {
	s := mustOpen(t, testOptions(t.TempDir()))
	t.Cleanup(func() { mustClose(t, s) })
	j := mustCreate(t, s, Spec{Sandbox: sbA})
	j.Start(time.Now())
	ctx, cancel := context.WithCancel(t.Context())
	sent, release := make(chan string, 16), make(chan struct{})
	close(release)
	done := make(chan error, 1)
	go func() { done <- s.Collect(eraseSend(ctx, sent, release)) }()
	defer func() { cancel(); <-done }()
	select {
	case <-sent: // the stream is past its first pass over the journals
	case <-time.After(20 * time.Second):
		t.Fatal("the start was never sent")
	}

	looking := func() bool {
		s.collect.mu.Lock()
		defer s.collect.mu.Unlock()
		for c := range s.collect.senders {
			c.turnMu.Lock()
			busy := c.turn != nil && c.turn.sandbox == sbA
			c.turnMu.Unlock()
			if busy {
				return true
			}
		}
		return false
	}
	// The journal has news and its lock is held: the sender stops in its look.
	j.mu.Lock()
	j.notifyLocked()
	deadline := time.Now().Add(5 * time.Second)
	for !looking() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	ok := looking()
	j.mu.Unlock()
	if !ok {
		t.Fatal("the sender looks at a journal without saying so")
	}
}
