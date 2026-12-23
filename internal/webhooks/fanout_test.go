package webhooks_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/webhooks"
)

// webhooksTestRounds answers each fan-out round from a script.
type webhooksTestRounds struct {
	calls chan int
	// script holds the events claimed per round; -1 fails the round.
	script []int
	n      int
}

func (s *webhooksTestRounds) FanOutWebhookEvents(ctx context.Context, limit int, _ func(db.WebhookSourceEvent) (db.WebhookMessage, bool)) (db.FanOutResult, error) {
	claimed := 0
	if s.n < len(s.script) {
		claimed = s.script[s.n]
	}
	s.n++
	select {
	case s.calls <- limit:
	case <-ctx.Done():
	}
	if claimed < 0 {
		return db.FanOutResult{}, errors.New("database gone")
	}
	return db.FanOutResult{Events: claimed}, nil
}

func (s *webhooksTestRounds) ListenSandboxEvents(ctx context.Context, _ func()) error {
	<-ctx.Done()
	return ctx.Err()
}

// TestFanoutRunDrainsAndRetries: full batches are followed at once by another
// round, a failed round is tried again, and Run ends with its context.
func TestFanoutRunDrainsAndRetries(t *testing.T) {
	store := &webhooksTestRounds{calls: make(chan int), script: []int{100, 100, 3, -1}}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- webhooks.Fanout{Store: store, Log: slog.New(slog.DiscardHandler), Interval: time.Millisecond}.Run(ctx)
	}()
	for round := range 6 {
		select {
		case limit := <-store.calls:
			if limit != 100 {
				t.Fatalf("round %d claims %d events, want 100", round, limit)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("round %d never ran", round)
		}
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return")
	}
}
